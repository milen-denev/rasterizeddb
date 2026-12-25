//! What replication must hold under concurrency, crashes and bad links.
//!
//! `tests.rs` shows that a write on one node turns up on another. These show
//! the properties that make that trustworthy: nothing is lost, nothing is
//! applied twice, and both nodes end with the same rows whatever the order
//! their writers raced in.

use std::time::Duration;

use rclite::Arc;

use crate::core::database::Database;
use crate::core::rql::executor::execute;
use crate::core::rql::lexer_s1::recognize_query_purpose;

use super::config::{PeerConfig, ReplicationConfig};
use super::protocol::{ApplyStatus, TxnRecord};
use super::test_support::listener;

fn brisk(config: &mut ReplicationConfig) {
    config.listen_addr = "127.0.0.1".to_string();
    config.batch_linger = Duration::from_micros(200);
    config.reconnect_base = Duration::from_millis(25);
    config.reconnect_max = Duration::from_millis(200);
    config.connect_timeout = Duration::from_secs(2);
    config.request_timeout = Duration::from_secs(5);
    config.ack_timeout = Duration::from_secs(5);
}

async fn node(
    node_id: u64,
    bound: (std::net::TcpListener, u16),
    peers: Vec<PeerConfig>,
) -> Arc<Database> {
    let (socket, port) = bound;
    let database = super::test_support::in_memory_database().await;
    let mut config = ReplicationConfig {
        node_id,
        listen_port: port,
        peers,
        ..Default::default()
    };
    brisk(&mut config);
    database.replication.set_config(config).expect("a valid configuration");
    database.replication.serve_on(socket);
    Database::start_replication(database.clone()).expect("replication should start");
    database
}

async fn pair() -> (Arc<Database>, Arc<Database>) {
    let (bound_one, bound_two) = (listener(), listener());
    let (port_one, port_two) = (bound_one.1, bound_two.1);
    let one = node(1, bound_one, vec![PeerConfig::new("two", format!("127.0.0.1:{port_two}"))]).await;
    let two = node(2, bound_two, vec![PeerConfig::new("one", format!("127.0.0.1:{port_one}"))]).await;
    (one, two)
}

async fn run(database: &Arc<Database>, sql: &str) -> Vec<u8> {
    let purpose = recognize_query_purpose(sql).unwrap_or_else(|| panic!("cannot parse `{sql}`"));
    execute(purpose, database.clone()).await
}

async fn run_ok(database: &Arc<Database>, sql: &str) {
    let response = run(database, sql).await;
    assert_ne!(
        response.first(),
        Some(&3),
        "`{sql}` failed: {}",
        String::from_utf8_lossy(&response[1..])
    );
}

/// Every row of `sql`'s result as its columns' text, sorted. `None` when the
/// statement failed (the table is not there yet).
async fn rows(database: &Arc<Database>, sql: &str) -> Option<Vec<Vec<String>>> {
    let response = run(database, sql).await;
    if response.first() != Some(&2) {
        return None;
    }
    let rows = crate::core::row::row::vec_into_rows(&response[1..]).ok()?;
    let mut out: Vec<Vec<String>> = rows
        .iter()
        .map(|row| {
            row.columns
                .iter()
                .map(|column| {
                    let bytes = column.data.into_slice();
                    match bytes.len() {
                        4 if !bytes.iter().all(|b| b.is_ascii_graphic()) => {
                            i32::from_le_bytes(bytes.try_into().unwrap()).to_string()
                        }
                        _ => String::from_utf8_lossy(bytes).trim_end_matches('\0').to_string(),
                    }
                })
                .collect()
        })
        .collect();
    out.sort();
    Some(out)
}

async fn eventually<F, Fut>(what: &str, mut check: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    const LIMIT: Duration = Duration::from_secs(30);
    let deadline = tokio::time::Instant::now() + LIMIT;
    loop {
        if check().await {
            return;
        }
        if tokio::time::Instant::now() >= deadline {
            panic!("timed out after {LIMIT:?} waiting for {what}");
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

/// Both nodes have applied everything the other originated.
async fn settled(one: &Arc<Database>, two: &Arc<Database>) {
    eventually("both nodes to hold each other's whole stream", || async {
        two.replication.applied().high_water(1) == one.replication.local_seq()
            && one.replication.applied().high_water(2) == two.replication.local_seq()
    })
    .await;
}

/// Writers racing for one row on one node: whatever order they committed in
/// there is the order the other node must apply them in. The last writer's
/// value is the row's value on both.
///
/// A sequence number handed out after the row lock is released lets the
/// writer that waited publish first; the other node then applies the two in
/// the wrong order and keeps the older value, and nothing reports it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn writers_racing_for_one_row_leave_both_nodes_with_the_same_value() {
    let (one, two) = pair().await;
    run_ok(&one, "CREATE TABLE repl_race (id INTEGER, name VARCHAR)").await;
    run_ok(&one, "INSERT INTO repl_race (id, name) VALUES (1, 'start')").await;

    const WRITERS: usize = 8;
    const ROUNDS: usize = 60;
    let mut tasks = Vec::new();
    for writer in 0..WRITERS {
        let one = one.clone();
        tasks.push(tokio::spawn(async move {
            for round in 0..ROUNDS {
                let sql = format!("UPDATE repl_race SET name = 'w{writer}r{round}' WHERE id = 1");
                // A writer that loses a conflict tries again: the test is
                // about the order of the ones that commit.
                for _ in 0..50 {
                    if run(&one, &sql).await.first() != Some(&3) {
                        break;
                    }
                }
            }
        }));
    }
    for task in tasks {
        task.await.unwrap();
    }

    settled(&one, &two).await;
    let on_one = rows(&one, "SELECT name FROM repl_race WHERE id = 1").await;
    let on_two = rows(&two, "SELECT name FROM repl_race WHERE id = 1").await;
    assert_eq!(on_one, on_two, "the nodes disagree about the last write");
}

/// The window, held open: a transaction that has committed and not yet been
/// handed its place in the stream, and a second one that read its row.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_transaction_that_saw_another_is_shipped_after_it() {
    let (one, two) = pair().await;
    run_ok(&one, "CREATE TABLE repl_race (id INTEGER, name VARCHAR)").await;

    let tx = one.transactions.begin();
    let insert = recognize_query_purpose("INSERT INTO repl_race (id, name) VALUES (1, 'first')").unwrap();
    let response = crate::core::rql::executor::execute_in_txn(insert, one.clone(), tx).await;
    assert_ne!(response.first(), Some(&3));
    let family = one.commit_written_transaction(tx).expect("commit");
    one.transactions.flush().expect("flush");

    run_ok(&one, "UPDATE repl_race SET name = 'second' WHERE id = 1").await;
    one.publish_transaction(family).await.unwrap();

    settled(&one, &two).await;
    assert_eq!(
        rows(&two, "SELECT name FROM repl_race WHERE id = 1").await,
        rows(&one, "SELECT name FROM repl_race WHERE id = 1").await,
    );
}

/// One record reaching a node twice at the same moment (a link that
/// reconnected while its old request was still being served, a resync during
/// a push) is applied once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_record_arriving_twice_at_once_is_applied_once() {
    let database = super::test_support::in_memory_database().await;
    database
        .replication
        .set_config(ReplicationConfig { node_id: 1, ..Default::default() })
        .unwrap();
    database.replication.open_storage(None).unwrap();
    database.replication.set_active(true);
    run_ok(&database, "CREATE TABLE repl_twice (id INTEGER, name VARCHAR)").await;

    for seq in 1..=40u64 {
        let record = TxnRecord {
            origin: 2,
            seq,
            commit_hlc: seq * 1000,
            flags: 0,
            statements: vec![format!("INSERT INTO repl_twice (id, name) VALUES ({seq}, 'x')")],
            tables: vec!["repl_twice".to_string()],
        };
        let mut arrivals = Vec::new();
        for _ in 0..4 {
            let database = database.clone();
            let record = record.clone();
            arrivals.push(tokio::spawn(async move {
                let replication = database.replication.clone();
                super::server::apply_record(&database, &replication, record, 0).await.status
            }));
        }
        let mut applied = 0;
        for arrival in arrivals {
            if arrival.await.unwrap() == ApplyStatus::Applied {
                applied += 1;
            }
        }
        assert_eq!(applied, 1, "sequence {seq} was applied {applied} times");
    }
    let held = rows(&database, "SELECT id FROM repl_twice WHERE 1 = 1").await.unwrap();
    assert_eq!(held.len(), 40, "a record applied twice left a second row");
}

/// One transaction is one record and travels in one frame. A frame bigger
/// than the transport's default limit used to end the link on every attempt,
/// for good.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_transaction_larger_than_the_transports_default_frame_replicates() {
    let (one, two) = pair().await;
    // Incompressible enough that the frame stays large on the wire.
    one.replication
        .update_config(|config| {
            config.compression = super::config::Compression {
                mode: super::config::CompressionMode::Off,
                ..config.compression
            };
            Ok(())
        })
        .unwrap();
    run_ok(&one, "CREATE TABLE repl_big (id INTEGER, body VARCHAR)").await;
    let body = "x".repeat(9 * 1024 * 1024);
    run_ok(&one, &format!("INSERT INTO repl_big (id, body) VALUES (1, '{body}')")).await;
    run_ok(&one, "INSERT INTO repl_big (id, body) VALUES (2, 'small')").await;

    settled(&one, &two).await;
    assert_eq!(
        rows(&two, "SELECT id FROM repl_big WHERE 1 = 1").await.map(|r| r.len()),
        Some(2)
    );
}

/// A peer that refuses a transaction is offered it again, never sent what
/// follows as if it had taken it; once the cause is gone the stream carries
/// on by itself, in order, and nothing is missing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_transaction_holds_the_stream_and_is_applied_once_it_can_be() {
    let (one, two) = pair().await;
    run_ok(&one, "CREATE TABLE repl_hold (id INTEGER PRIMARY KEY, name VARCHAR)").await;
    settled(&one, &two).await;

    // Node two already holds the key node one is about to insert. Written
    // behind replication's back, so it does not travel to node one.
    two.replication.set_active(false);
    run_ok(&two, "INSERT INTO repl_hold (id, name) VALUES (1, 'in the way')").await;
    two.replication.set_active(true);

    run_ok(&one, "INSERT INTO repl_hold (id, name) VALUES (1, 'first')").await;
    run_ok(&one, "INSERT INTO repl_hold (id, name) VALUES (2, 'second')").await;

    eventually("the link to report the stall", || async {
        one.replication
            .peer("two")
            .is_some_and(|peer| peer.snapshot(0).state == super::peer::PeerState::Stalled)
    })
    .await;
    assert_eq!(
        two.replication.applied().high_water(1),
        1,
        "nothing past the refused transaction may be applied"
    );
    assert_eq!(
        rows(&two, "SELECT name FROM repl_hold WHERE id = 2").await.map(|r| r.len()),
        Some(0)
    );

    // The operator removes what was in the way.
    two.replication.set_active(false);
    run_ok(&two, "DELETE FROM repl_hold WHERE id = 1").await;
    two.replication.set_active(true);

    settled(&one, &two).await;
    assert_eq!(
        rows(&two, "SELECT name FROM repl_hold WHERE 1 = 1").await,
        rows(&one, "SELECT name FROM repl_hold WHERE 1 = 1").await,
    );
    eventually("the link to report streaming again", || async {
        one.replication
            .peer("two")
            .is_some_and(|peer| peer.snapshot(0).state == super::peer::PeerState::Streaming)
    })
    .await;
}

/// Many writers on both nodes at once, on separate keys: every row ends up
/// on both, once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_writers_on_both_nodes_converge_with_nothing_lost_or_doubled() {
    let (one, two) = pair().await;
    run_ok(&one, "CREATE TABLE repl_many (id INTEGER, who VARCHAR)").await;
    settled(&one, &two).await;

    const WRITERS: usize = 6;
    const ROWS: usize = 80;
    let mut tasks = Vec::new();
    for (node_at, node) in [one.clone(), two.clone()].into_iter().enumerate() {
        for writer in 0..WRITERS {
            let node = node.clone();
            tasks.push(tokio::spawn(async move {
                for row in 0..ROWS {
                    let id = node_at * 1_000_000 + writer * 1_000 + row;
                    run_ok(&node, &format!("INSERT INTO repl_many (id, who) VALUES ({id}, 'n{node_at}w{writer}')")).await;
                }
            }));
        }
    }
    for task in tasks {
        task.await.unwrap();
    }

    settled(&one, &two).await;
    let on_one = rows(&one, "SELECT id FROM repl_many WHERE 1 = 1").await.unwrap();
    let on_two = rows(&two, "SELECT id FROM repl_many WHERE 1 = 1").await.unwrap();
    assert_eq!(on_one.len(), 2 * WRITERS * ROWS, "node one lost or doubled a row");
    assert_eq!(on_one, on_two);
    for node in [&one, &two] {
        let stats = node.replication.stats();
        assert_eq!(stats.gaps.load(std::sync::atomic::Ordering::Relaxed), 0, "the stream is sent in order");
    }
}

/// A node on disk, started on `bound` with `peers`.
async fn disk_node(
    dir: &std::path::Path,
    node_id: u64,
    bound: (std::net::TcpListener, u16),
    peers: Vec<PeerConfig>,
) -> Arc<Database> {
    super::test_support::init_globals();
    let (socket, port) = bound;
    let database = Arc::new(
        Database::try_new_named(&dir.to_string_lossy(), false, "repl_disk")
            .await
            .expect("the database should open"),
    );
    let mut config = ReplicationConfig {
        node_id,
        listen_port: port,
        peers,
        ..Default::default()
    };
    brisk(&mut config);
    database.replication.set_config(config).expect("a valid configuration");
    database.replication.serve_on(socket);
    Database::start_replication(database.clone()).expect("replication should start");
    database
}

/// A node that stops and starts again takes up its stream where it left it,
/// sends what it committed while its peer could not hear, and applies what
/// its peer committed meanwhile exactly once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restarted_node_misses_nothing_and_repeats_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let (bound_one, bound_two) = (listener(), listener());
    let (port_one, port_two) = (bound_one.1, bound_two.1);
    let one = disk_node(
        dir.path(),
        1,
        bound_one,
        vec![PeerConfig::new("two", format!("127.0.0.1:{port_two}"))],
    )
    .await;
    let two = node(2, bound_two, vec![PeerConfig::new("one", format!("127.0.0.1:{port_one}"))]).await;

    // No unique key: anything applied twice shows as a second row.
    run_ok(&one, "CREATE TABLE repl_restart (id INTEGER, who VARCHAR)").await;
    for id in 0..20 {
        run_ok(&one, &format!("INSERT INTO repl_restart (id, who) VALUES ({id}, 'one')")).await;
    }
    settled(&one, &two).await;
    for id in 100..120 {
        run_ok(&two, &format!("INSERT INTO repl_restart (id, who) VALUES ({id}, 'two')")).await;
    }
    settled(&one, &two).await;
    let seq_before = one.replication.local_seq();
    let applied_before = one.replication.applied().high_water(2);
    assert_eq!(applied_before, 20);

    // Node one stops. Its peer cannot reach it, and keeps taking writes.
    let link = two.replication.peer("one").unwrap();
    link.set_paused(true);
    for peer in one.replication.peers() {
        peer.stop();
    }
    one.replication.set_active(false);
    one.replication.flush();
    drop(one);
    crate::core::wal::remove_for(&dir.path().to_string_lossy());
    for id in 120..140 {
        run_ok(&two, &format!("INSERT INTO repl_restart (id, who) VALUES ({id}, 'two')")).await;
    }

    // It starts again, on a new port, and takes writes before the link is up.
    let bound_again = listener();
    let port_again = bound_again.1;
    let one = disk_node(
        dir.path(),
        1,
        bound_again,
        vec![PeerConfig::new("two", format!("127.0.0.1:{port_two}"))],
    )
    .await;
    assert_eq!(one.replication.local_seq(), seq_before, "the stream resumes where it stopped");
    assert_eq!(one.replication.applied().high_water(2), applied_before);
    for id in 20..40 {
        run_ok(&one, &format!("INSERT INTO repl_restart (id, who) VALUES ({id}, 'one')")).await;
    }
    link.set_address(format!("127.0.0.1:{port_again}"));
    link.set_paused(false);

    settled(&one, &two).await;
    let on_one = rows(&one, "SELECT id FROM repl_restart WHERE 1 = 1").await.unwrap();
    let on_two = rows(&two, "SELECT id FROM repl_restart WHERE 1 = 1").await.unwrap();
    assert_eq!(on_one.len(), 80, "node one holds a row twice or not at all");
    assert_eq!(on_one, on_two);
}

/// The files an earlier build left: a log of plain records and a state file
/// of `(origin, seq)` pairs. A node running this build for the first time
/// opens them, resumes its stream and keeps its positions.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_files_of_an_earlier_build_open_and_carry_on() {
    let dir = tempfile::tempdir().unwrap();
    {
        // A record without a transaction id is framed as it always was.
        let log = super::log::ReplicationLog::open(dir.path(), 1 << 20).unwrap();
        for seq in 1..=3u64 {
            log.append(&TxnRecord {
                origin: 1,
                seq,
                commit_hlc: seq * 1000,
                flags: 0,
                statements: vec![format!("INSERT INTO old_t (id) VALUES ({seq})")],
                tables: vec!["old_t".to_string()],
            })
            .unwrap();
        }
        log.flush().unwrap();
        let mut pairs = Vec::new();
        for (origin, seq) in [(2u64, 4u64), (2, 5), (3, 9)] {
            pairs.extend_from_slice(&origin.to_le_bytes());
            pairs.extend_from_slice(&seq.to_le_bytes());
        }
        std::fs::write(dir.path().join(super::log::STATE_FILE), pairs).unwrap();
    }

    let one = disk_node(dir.path(), 1, listener(), Vec::new()).await;
    assert_eq!(one.replication.local_seq(), 3);
    assert_eq!(one.replication.released_through(), 3);
    assert_eq!(one.replication.applied().high_water(2), 5);
    assert_eq!(one.replication.applied().high_water(3), 9);
    assert!(one.replication.log().unwrap().is_logged());

    run_ok(&one, "CREATE TABLE repl_new (id INTEGER)").await;
    let (records, _) = one.replication.log().unwrap().read_after(1, 0, 10, 1 << 20).unwrap();
    assert_eq!(records.iter().map(|r| r.seq).collect::<Vec<_>>(), vec![1, 2, 3, 4]);

    for peer in one.replication.peers() {
        peer.stop();
    }
    drop(one);
    crate::core::wal::remove_for(&dir.path().to_string_lossy());
}

/// And with nothing there at all, which is how a node seeded from a restore
/// starts.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_with_no_replication_files_starts_from_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let one = disk_node(dir.path(), 1, listener(), Vec::new()).await;
    assert_eq!(one.replication.local_seq(), 0);
    run_ok(&one, "CREATE TABLE repl_new (id INTEGER)").await;
    assert_eq!(one.replication.released_through(), 1);
    drop(one);
    crate::core::wal::remove_for(&dir.path().to_string_lossy());
}

/// A peer that holds more of this node's stream than this node's own log
/// does: the node was restored to an earlier point, or lost its log. Nothing
/// is sent, because the peer would drop every new transaction numbered below
/// what it holds as one it already has. An operator who accepts the
/// difference says so, and the stream carries on above it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_peer_ahead_of_this_nodes_log_is_not_sent_to_until_an_operator_adopts_it() {
    let (one, two) = pair().await;
    run_ok(&one, "CREATE TABLE repl_ahead (id INTEGER, name VARCHAR)").await;
    run_ok(&one, "INSERT INTO repl_ahead (id, name) VALUES (1, 'before')").await;
    settled(&one, &two).await;

    // Node two comes to hold node one's stream up to 50, as it would if node
    // one had been put back to an earlier point.
    let link = one.replication.peer("two").unwrap();
    link.set_paused(true);
    eventually("the link to drop", || async { !link.snapshot(0).connected }).await;
    two.replication.applied().set(1, 50).unwrap();
    link.set_paused(false);

    eventually("the link to refuse", || async {
        link.snapshot(0).state == super::peer::PeerState::NeedsReseed && link.ahead() == 50
    })
    .await;
    run_ok(&one, "INSERT INTO repl_ahead (id, name) VALUES (2, 'not sent')").await;
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(
        rows(&two, "SELECT id FROM repl_ahead WHERE 1 = 1").await.map(|r| r.len()),
        Some(1),
        "a transaction numbered below what the peer holds must not be offered as new"
    );
    assert!(
        super::sql::execute("REPLICATION ADOPT PEER 'nobody'", &one).await.is_err(),
        "an unknown peer"
    );

    let said = super::sql::execute("REPLICATION ADOPT PEER 'two'", &one).await.unwrap();
    assert!(said[0].contains("to 50"), "{said:?}");
    assert_eq!(one.replication.local_seq(), 50);
    assert!(
        super::sql::execute("REPLICATION ADOPT PEER 'two'", &one).await.is_err(),
        "nothing left to adopt"
    );

    run_ok(&one, "INSERT INTO repl_ahead (id, name) VALUES (3, 'after')").await;
    eventually("the stream to carry on above what the peer held", || async {
        rows(&two, "SELECT id FROM repl_ahead WHERE id = 3").await.map(|r| r.len()) == Some(1)
    })
    .await;
    assert_eq!(two.replication.applied().high_water(1), 51);
    assert_eq!(link.snapshot(0).state, super::peer::PeerState::Streaming);
}

/// A node that replicated, was backed up before its log moved on to further
/// files and archived after, restores to a copy whose replication files open
/// and hold its stream up to where it was archived. Every file of the log is
/// appended through the write-ahead log from its first byte, which is what
/// lets a restore rebuild one the snapshot never saw. (Written by the review
/// of this branch, which found that a log compacted by copying came back
/// empty.)
#[cfg(feature = "s3_backup")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replicating_node_restores_with_its_whole_stream() {
    use crate::core::backup::{BackupConfig, BackupService};
    use crate::core::backup::manifest::RecoveryTarget;
    use crate::core::backup::s3::{Credentials, Endpoint};
    let dir = tempfile::tempdir().unwrap();
    let (bound_one, bound_two) = (listener(), listener());
    let (port_one, port_two) = (bound_one.1, bound_two.1);
    super::test_support::init_globals();
    let (socket, port) = bound_one;
    let one = Arc::new(
        Database::try_new_named(&dir.path().to_string_lossy(), false, "repl_bk_one")
            .await
            .expect("the database should open"),
    );
    let mut config = ReplicationConfig {
        node_id: 1,
        listen_port: port,
        peers: vec![PeerConfig::new("two", format!("127.0.0.1:{port_two}"))],
        log_retention_bytes: 16 * 1024,
        ..Default::default()
    };
    brisk(&mut config);
    one.replication.set_config(config).expect("a valid configuration");
    one.replication.serve_on(socket);
    Database::start_replication(one.clone()).expect("replication should start");
    let two = node(2, bound_two, vec![PeerConfig::new("one", format!("127.0.0.1:{port_one}"))]).await;

    run_ok(&one, "CREATE TABLE repl_bk (id INTEGER, who VARCHAR)").await;
    for id in 0..5 {
        run_ok(&one, &format!("INSERT INTO repl_bk (id, who) VALUES ({id}, 'before')")).await;
    }
    settled(&one, &two).await;

    let config = BackupConfig {
        bucket: "rdbtest".to_string(),
        prefix: format!("review-repl/{:016x}", fastrand::u64(..)),
        region: "us-east-1".to_string(),
        endpoint: Endpoint::parse(&crate::core::backup::fake_s3::shared().endpoint()).unwrap(),
        credentials: Credentials { access_key: "fake".to_string(), secret_key: "fake".to_string(), session_token: None },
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
    };
    let service = BackupService::connect(config.clone(), &dir.path().to_string_lossy()).await.expect("connect");
    service.snapshot_now().await.expect("snapshot");

    let pad = "x".repeat(400);
    for id in 5..200 {
        run_ok(&one, &format!("INSERT INTO repl_bk (id, who) VALUES ({id}, '{pad}')")).await;
    }
    settled(&one, &two).await;
    let names: Vec<String> = std::fs::read_dir(dir.path())
        .unwrap()
        .flatten()
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .filter(|n| n.starts_with("db_replication."))
        .collect();
    eprintln!("live replication files: {names:?}");
    assert!(
        names.iter().any(|n| n.starts_with("db_replication.log.")),
        "the log moved on to another file after the snapshot: {names:?}"
    );
    let seq = one.replication.local_seq();
    service.archive_wal_now().await.expect("archive");

    let target = dir.path().parent().unwrap().join(format!("restored-{:x}", fastrand::u64(..)));
    let report = crate::core::backup::restore_from(&config, &target, RecoveryTarget::Latest).await.expect("restore");
    assert_eq!(report.records_unresolved, 0);
    let restored_names: Vec<String> = std::fs::read_dir(&target)
        .unwrap()
        .flatten()
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .filter(|n| n.starts_with("db_replication."))
        .collect();
    eprintln!("restored replication files: {restored_names:?}");

    let copy = Arc::new(
        Database::try_new_named(&target.to_string_lossy(), false, "repl_restored")
            .await
            .expect("the restored copy opens"),
    );
    copy.open_replication_storage().expect("the restored replication files open");
    let log = copy.replication.log().expect("a log");
    assert_eq!(log.highest(1), seq, "the restored log holds the stream up to where it was archived");
    let n = rows(&copy, "SELECT id FROM repl_bk WHERE 1 = 1").await.unwrap().len();
    assert_eq!(n, 200);
    let _ = std::fs::remove_dir_all(&target);
}

/// The server opens replication's files at start, before the replication
/// flags have been applied, to settle what a crash left. What the log keeps
/// is still the configuration's to say: opened first with the default budget,
/// a restarted node grew one file to an eighth of 256 MiB whatever
/// `--replication-retention-mb` said.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn storage_opened_before_the_configuration_takes_its_retention_from_it() {
    let dir = tempfile::tempdir().unwrap();
    super::test_support::init_globals();
    let database = Arc::new(
        Database::try_new_named(&dir.path().to_string_lossy(), false, "repl_keep")
            .await
            .expect("the database should open"),
    );
    // As `main` does when it finds the files: open first, configure after.
    database.open_replication_storage().unwrap();
    let mut config = ReplicationConfig {
        node_id: 1,
        listen_port: listener().1,
        log_retention_bytes: 64 * 1024,
        ..Default::default()
    };
    brisk(&mut config);
    database.replication.set_config(config).unwrap();
    database.replication.serve_on(listener().0);
    database.open_replication_storage().unwrap();
    database.replication.set_active(true);
    assert_eq!(database.replication.log().unwrap().retention(), 64 * 1024);

    run_ok(&database, "CREATE TABLE repl_keep (id INTEGER, body VARCHAR)").await;
    let body = "y".repeat(1000);
    for id in 0..200 {
        run_ok(&database, &format!("INSERT INTO repl_keep (id, body) VALUES ({id}, '{body}')")).await;
    }
    let held = database.replication.log().unwrap().bytes();
    assert!(held <= 64 * 1024 + 16 * 1024, "the log holds {held} bytes against a 64 KiB budget");
    drop(database);
    crate::core::wal::remove_for(&dir.path().to_string_lossy());
}

/// The server opens every database before it settles replication's files, and
/// the vacuum of one opened early may have let the outcomes be forgotten by
/// then, which read as committed. What a crash cut off is voided all the
/// same, a position behind it does not move, and the ledger's VERIFY is told
/// the same.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_a_crash_left_is_settled_by_the_recorded_outcome() {
    use super::log::{AppliedState, ReplicationLog};
    super::test_support::init_globals();
    let dir = tempfile::tempdir().unwrap();
    let database = Arc::new(
        Database::try_new_named(&dir.path().to_string_lossy(), false, "repl_forgotten")
            .await
            .expect("the database should open"),
    );
    let (kept, lost) = (database.transactions.begin(), database.transactions.begin());
    database.transactions.commit(kept);
    database.transactions.abort(lost);
    {
        let log = ReplicationLog::open(dir.path(), 1 << 20).unwrap();
        for (seq, tx) in [(1, kept), (2, lost)] {
            let record = TxnRecord {
                origin: 1,
                seq,
                commit_hlc: seq * 1000,
                flags: 0,
                statements: vec!["INSERT INTO t (id) VALUES (1)".to_string()],
                tables: vec!["t".to_string()],
            };
            log.append_for(&record, tx).unwrap();
        }
        log.flush().unwrap();
        let applied = AppliedState::open(dir.path()).unwrap();
        applied.begin(2, 1, kept).unwrap();
        applied.advance(2, 1);
        applied.begin(2, 2, lost).unwrap();
        applied.flush().unwrap();
    }
    database.transactions.forget_all_so_far();
    assert_eq!(database.transactions.outcome(lost), crate::core::mvcc::TxOutcome::Committed, "not forgotten, so nothing is shown");

    database.open_replication_storage().unwrap();
    let (records, _) = database.replication.log().unwrap().read_after(1, 0, 10, 1 << 20).unwrap();
    assert_eq!(records.iter().map(|r| (r.seq, r.is_void())).collect::<Vec<_>>(), [(1, false), (2, true)]);
    assert_eq!(database.replication.applied().high_water(2), 1);
    let at = database.ledger_moment();
    use crate::core::ledger_hooks::Chained;
    assert_eq!((at.chained(kept), at.chained(lost)), (Ok(Chained::Committed), Ok(Chained::NotCommitted)));
    drop(database);
    crate::core::wal::remove_for(&dir.path().to_string_lossy());
}

/// `REPLICATION CHECK` says two nodes hold the same rows when they do, and
/// names the table when they do not: a row missing, a row extra, and a row
/// that is there on both with different contents, none of which the
/// sequence numbers show.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_check_finds_rows_that_differ_between_two_nodes_that_report_in_step() {
    let (one, two) = pair().await;
    run_ok(&one, "CREATE TABLE repl_same (id INTEGER, name VARCHAR)").await;
    run_ok(&one, "CREATE TABLE repl_lost (id INTEGER, name VARCHAR)").await;
    run_ok(&one, "CREATE TABLE repl_changed (id INTEGER, name VARCHAR)").await;
    for table in ["repl_same", "repl_lost", "repl_changed"] {
        for id in 0..50 {
            run_ok(&one, &format!("INSERT INTO {table} (id, name) VALUES ({id}, 'row {id}')")).await;
        }
    }
    // Node two writes into a table node one created: not before that CREATE
    // has reached it. Under load it had not, and the INSERT failed with
    // "Table not found".
    settled(&one, &two).await;
    run_ok(&two, "INSERT INTO repl_same (id, name) VALUES (1000, 'from two')").await;
    settled(&one, &two).await;

    let peer = one.replication.peer("two").unwrap();
    let (verdict, lines) = super::check::check(&one, &peer, &[]).await.unwrap();
    assert!(verdict.in_step, "{lines:?}");
    assert_eq!(verdict.compared, 3, "{lines:?}");
    assert!(verdict.different.is_empty() && verdict.missing.is_empty() && verdict.unread.is_empty(), "{lines:?}");
    assert!(lines[1].contains("the same rows on both"), "{lines:?}");

    // Behind replication's back on node two, as a divergence would be: the
    // streams still report both nodes in step.
    two.replication.set_active(false);
    run_ok(&two, "DELETE FROM repl_lost WHERE id = 7").await;
    run_ok(&two, "UPDATE repl_changed SET name = 'not the same' WHERE id = 7").await;
    run_ok(&two, "CREATE TABLE repl_only_two (id INTEGER)").await;
    two.replication.set_active(true);
    assert_eq!(two.replication.applied().high_water(1), one.replication.local_seq());

    let (verdict, lines) = super::check::check(&one, &peer, &[]).await.unwrap();
    assert!(verdict.in_step, "{lines:?}");
    assert_eq!(verdict.different.len(), 2, "{lines:?}");
    assert!(verdict.different.iter().any(|d| d.starts_with("repl_lost: 50 rows here, 49 on two")), "{lines:?}");
    assert!(
        verdict.different.iter().any(|d| d.starts_with("repl_changed: 50 rows on both, and they are not the same rows")),
        "{lines:?}"
    );
    assert_eq!(verdict.missing, vec!["repl_only_two: on two, not here".to_string()], "{lines:?}");

    // One table by name, through the statement, from the other side.
    let said = super::sql::execute("REPLICATION CHECK PEER 'one' TABLE repl_changed", &two).await.unwrap();
    assert!(said.iter().any(|line| line.starts_with("DIFFERENT  repl_changed")), "{said:?}");
    let said = super::sql::execute("REPLICATION CHECK TABLE repl_same", &two).await.unwrap();
    assert!(said.iter().any(|line| line.contains("the same rows on both")), "{said:?}");
    assert!(super::sql::execute("REPLICATION CHECK PEER 'nobody'", &one).await.is_err());
}

/// A comparison made while one node is behind is reported as not
/// comparable, not as a difference.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_check_of_nodes_that_are_not_in_step_says_so() {
    let (one, two) = pair().await;
    run_ok(&one, "CREATE TABLE repl_behind (id INTEGER, name VARCHAR)").await;
    settled(&one, &two).await;

    // Node two stops hearing node one, which carries on writing.
    let link = one.replication.peer("two").unwrap();
    link.set_paused(true);
    run_ok(&one, "INSERT INTO repl_behind (id, name) VALUES (1, 'not there yet')").await;

    let peer = two.replication.peer("one").unwrap();
    let (verdict, lines) = super::check::check(&two, &peer, &[]).await.unwrap();
    assert!(!verdict.in_step, "{lines:?}");
    assert!(lines[0].contains("NOT in step"), "{lines:?}");

    link.set_paused(false);
    settled(&one, &two).await;
    let (verdict, lines) = super::check::check(&two, &peer, &[]).await.unwrap();
    assert!(verdict.in_step && verdict.different.is_empty(), "{lines:?}");
}

/// The same rows held in different bytes are the same rows. Two nodes can
/// both be right and lay a row out differently: what lies under a `NULL` is
/// whatever the last writer left, and a column dropped on one node at a
/// different point is still in that node's layout. A check that compared
/// stored bytes would raise the alarm on a healthy pair.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_check_compares_values_and_not_how_each_node_happens_to_store_them() {
    let (one, two) = pair().await;
    // Each node builds the same tables its own way, so nothing here travels.
    one.replication.set_active(false);
    two.replication.set_active(false);

    // A NULL written as one, against a NULL that was a value first.
    run_ok(&one, "CREATE TABLE repl_nulls (id INTEGER NOT NULL, name VARCHAR)").await;
    run_ok(&one, "INSERT INTO repl_nulls (id, name) VALUES (1, NULL)").await;
    run_ok(&one, "INSERT INTO repl_nulls (id, name) VALUES (2, 'kept')").await;
    run_ok(&two, "CREATE TABLE repl_nulls (id INTEGER NOT NULL, name VARCHAR)").await;
    run_ok(&two, "INSERT INTO repl_nulls (id, name) VALUES (1, 'was here once')").await;
    run_ok(&two, "INSERT INTO repl_nulls (id, name) VALUES (2, 'kept')").await;
    run_ok(&two, "UPDATE repl_nulls SET name = NULL WHERE id = 1").await;

    // A column that one node never had and the other had and dropped.
    run_ok(&one, "CREATE TABLE repl_shape (id INTEGER NOT NULL, name VARCHAR)").await;
    run_ok(&one, "INSERT INTO repl_shape (id, name) VALUES (1, 'ada')").await;
    run_ok(&two, "CREATE TABLE repl_shape (id INTEGER NOT NULL, junk VARCHAR, name VARCHAR)").await;
    run_ok(&two, "INSERT INTO repl_shape (id, junk, name) VALUES (1, 'in the way', 'ada')").await;
    run_ok(&two, "ALTER TABLE repl_shape DROP COLUMN junk").await;

    // And a real difference under a NULL-able column, which must still show:
    // a NULL here against an empty string there.
    run_ok(&one, "CREATE TABLE repl_really (id INTEGER NOT NULL, name VARCHAR)").await;
    run_ok(&one, "INSERT INTO repl_really (id, name) VALUES (1, NULL)").await;
    run_ok(&two, "CREATE TABLE repl_really (id INTEGER NOT NULL, name VARCHAR)").await;
    run_ok(&two, "INSERT INTO repl_really (id, name) VALUES (1, '')").await;

    one.replication.set_active(true);
    two.replication.set_active(true);
    let peer = one.replication.peer("two").unwrap();
    let (verdict, lines) = super::check::check(&one, &peer, &[]).await.unwrap();
    assert!(verdict.in_step, "{lines:?}");
    assert!(verdict.unread.is_empty() && verdict.missing.is_empty(), "{lines:?}");
    assert_eq!(verdict.different.len(), 1, "{lines:?}");
    assert!(verdict.different[0].starts_with("repl_really:"), "{lines:?}");
}

/// A trailing space is part of a `text` or `varchar` value and padding in a
/// `character(n)`. One node holding `'a'` and the other `'a '` in a text
/// column have diverged, and the check must say so; the same pair in a
/// `character(3)` is the same value.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_check_treats_a_trailing_space_as_padding_only_where_it_is() {
    let (one, two) = pair().await;
    one.replication.set_active(false);
    two.replication.set_active(false);
    for (node, value) in [(&one, "a"), (&two, "a ")] {
        run_ok(node, "CREATE TABLE repl_text (id INTEGER NOT NULL, v TEXT)").await;
        run_ok(node, &format!("INSERT INTO repl_text (id, v) VALUES (1, '{value}')")).await;
        run_ok(node, "CREATE TABLE repl_varchar (id INTEGER NOT NULL, v VARCHAR(10))").await;
        run_ok(node, &format!("INSERT INTO repl_varchar (id, v) VALUES (1, '{value}')")).await;
        run_ok(node, "CREATE TABLE repl_char (id INTEGER NOT NULL, v CHAR(3))").await;
        run_ok(node, &format!("INSERT INTO repl_char (id, v) VALUES (1, '{value}')")).await;
    }
    one.replication.set_active(true);
    two.replication.set_active(true);

    let peer = one.replication.peer("two").unwrap();
    let (verdict, lines) = super::check::check(&one, &peer, &[]).await.unwrap();
    assert!(verdict.in_step && verdict.unread.is_empty() && verdict.missing.is_empty(), "{lines:?}");
    let mut different: Vec<&str> = verdict.different.iter().map(|d| d.split(':').next().unwrap()).collect();
    different.sort_unstable();
    assert_eq!(different, vec!["repl_text", "repl_varchar"], "{lines:?}");
}

/// A pair whose settings a test adjusts after the brisk defaults.
async fn pair_tuned(tune: fn(&mut ReplicationConfig)) -> (Arc<Database>, Arc<Database>) {
    async fn tuned(
        node_id: u64,
        bound: (std::net::TcpListener, u16),
        peers: Vec<PeerConfig>,
        tune: fn(&mut ReplicationConfig),
    ) -> Arc<Database> {
        let (socket, port) = bound;
        let database = super::test_support::in_memory_database().await;
        let mut config = ReplicationConfig {
            node_id,
            listen_port: port,
            peers,
            ..Default::default()
        };
        brisk(&mut config);
        tune(&mut config);
        database.replication.set_config(config).expect("a valid configuration");
        database.replication.serve_on(socket);
        Database::start_replication(database.clone()).expect("replication should start");
        database
    }

    let (bound_one, bound_two) = (listener(), listener());
    let (port_one, port_two) = (bound_one.1, bound_two.1);
    let one = tuned(
        1,
        bound_one,
        vec![PeerConfig::new("two", format!("127.0.0.1:{port_two}"))],
        tune,
    )
    .await;
    let two = tuned(
        2,
        bound_two,
        vec![PeerConfig::new("one", format!("127.0.0.1:{port_one}"))],
        tune,
    )
    .await;
    (one, two)
}

/// A link with nothing to carry is still a link.
///
/// The receiving end of a link closes a connection that has been quiet for
/// its request timeout, as any server of this transport does. A sender that
/// only speaks when it has transactions to send would then find, at the first
/// write after a quiet spell, that its link had been closed under it: the
/// send fails, the link is reported down with an error, the sender waits out
/// its reconnect delay, dials, greets the peer again, and only then sends. On
/// a node that is written to now and then that is every write.
///
/// So a quiet link is kept in use, and the write after the spell goes out on
/// the link that was there all along.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_link_that_has_been_quiet_is_still_up_for_the_next_write() {
    const REQUEST_TIMEOUT: Duration = Duration::from_millis(500);

    let (one, two) = pair_tuned(|config| {
        config.request_timeout = REQUEST_TIMEOUT;
    })
    .await;

    run_ok(&one, "CREATE TABLE repl_quiet (id INTEGER, name VARCHAR)").await;
    run_ok(&one, "INSERT INTO repl_quiet (id, name) VALUES (1, 'before')").await;
    settled(&one, &two).await;

    let to_two = one.replication.peer("two").expect("the peer is configured");
    let to_one = two.replication.peer("one").expect("the peer is configured");
    let links_before = (to_two.links_established(), to_one.links_established());

    // Four request timeouts with nothing to replicate, in either direction.
    tokio::time::sleep(REQUEST_TIMEOUT * 4).await;

    assert!(to_two.is_connected(), "the quiet link to two was reported down");
    assert!(to_one.is_connected(), "the quiet link to one was reported down");

    run_ok(&one, "INSERT INTO repl_quiet (id, name) VALUES (2, 'after')").await;
    settled(&one, &two).await;

    assert_eq!(
        rows(&two, "SELECT id, name FROM repl_quiet").await,
        Some(vec![
            vec!["1".to_string(), "before".to_string()],
            vec!["2".to_string(), "after".to_string()],
        ])
    );

    assert_eq!(
        (to_two.links_established(), to_one.links_established()),
        links_before,
        "a link was closed while it was quiet and had to be built again"
    );
    assert_eq!(to_two.snapshot(one.replication.local_seq()).last_error, None, "the link to two reported an error");
}

/// The setting that turns the keep-alive off turns it off: the link is left
/// to be closed, and the write after the quiet spell has to build another.
/// This is what every link did before, and what the test above would see if
/// the keep-alive were not what kept its link up.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn with_the_keepalive_off_a_quiet_link_is_closed_and_built_again() {
    const REQUEST_TIMEOUT: Duration = Duration::from_millis(500);

    let (one, two) = pair_tuned(|config| {
        config.request_timeout = REQUEST_TIMEOUT;
        config.keepalive = Duration::ZERO;
    })
    .await;

    run_ok(&one, "CREATE TABLE repl_unkept (id INTEGER, name VARCHAR)").await;
    run_ok(&one, "INSERT INTO repl_unkept (id, name) VALUES (1, 'before')").await;
    settled(&one, &two).await;

    let to_two = one.replication.peer("two").expect("the peer is configured");
    let links_before = to_two.links_established();

    tokio::time::sleep(REQUEST_TIMEOUT * 4).await;

    run_ok(&one, "INSERT INTO repl_unkept (id, name) VALUES (2, 'after')").await;
    settled(&one, &two).await;

    // Nothing is lost either way; the write arrives on the link built for it.
    assert_eq!(
        rows(&two, "SELECT id, name FROM repl_unkept").await.map(|rows| rows.len()),
        Some(2)
    );
    assert!(
        to_two.links_established() > links_before,
        "the link survived four request timeouts of silence with the keep-alive off"
    );
}

/// Something that stands in for a peer: it greets a caller as node 2 of the
/// default cluster, answers pings, and takes nothing it is pushed. A test can
/// count what it was asked and can take it away, neither of which a real node
/// in the same process allows.
struct StandIn {
    port: u16,
    server: std::sync::Arc<rastcp::server::TcpServer>,
    task: tokio::task::JoinHandle<()>,
    pings: std::sync::Arc<std::sync::atomic::AtomicU64>,
    pushes: std::sync::Arc<std::sync::atomic::AtomicU64>,
}

/// Starts a [`StandIn`] that closes a connection it has not heard from for
/// `request_timeout`, as a node's replication listener does.
async fn stand_in_peer(request_timeout: Duration) -> StandIn {
    use super::protocol::{self, FrameCodec, FrameKind, HelloAck, PushAck};
    use std::sync::atomic::{AtomicU64, Ordering};

    let (socket, port) = listener();
    let cluster_id = ReplicationConfig::default().cluster_id();
    let pings = std::sync::Arc::new(AtomicU64::new(0));
    let pushes = std::sync::Arc::new(AtomicU64::new(0));

    let server = std::sync::Arc::new(
        rastcp::server::TcpServerBuilder::from_listener(socket)
            .expect("a bound listener")
            .request_timeout(request_timeout)
            .build()
            .await
            .expect("the stand-in peer should build"),
    );

    let serving = server.clone();
    let (ping_count, push_count) = (pings.clone(), pushes.clone());
    let task = tokio::spawn(async move {
        let _ = serving
            .run(move |frame: Vec<u8>| {
                let (ping_count, push_count) = (ping_count.clone(), push_count.clone());
                async move {
                    let mut scratch = Vec::new();
                    let kind = FrameCodec::default()
                        .decode_frame(&frame, &mut scratch)
                        .map(|(header, _)| header.kind);

                    match kind {
                        Ok(FrameKind::Hello) => {
                            let ack = HelloAck {
                                node_id: 2,
                                cluster_id,
                                codec: super::config::Codec::None,
                                clock: 1,
                                applied: Vec::new(),
                                knows: 0,
                            };
                            let mut out = Vec::new();
                            ack.encode(&mut out);
                            // As 1.2.9 writes it: nothing after the vector.
                            out.truncate(out.len() - 4);
                            protocol::plain_frame(FrameKind::HelloAck, 0, &out)
                        }
                        Ok(FrameKind::Ping) => {
                            ping_count.fetch_add(1, Ordering::SeqCst);
                            protocol::plain_frame(FrameKind::Pong, 0, &1u64.to_le_bytes())
                        }
                        Ok(FrameKind::Push) => {
                            // Received, and none of it taken: its account of
                            // what it holds does not move.
                            push_count.fetch_add(1, Ordering::SeqCst);
                            let ack = PushAck {
                                node_id: 2,
                                clock: 1,
                                outcomes: Vec::new(),
                                applied: Vec::new(),
                            };
                            let mut out = Vec::new();
                            ack.encode(&mut out);
                            protocol::plain_frame(FrameKind::PushAck, 0, &out)
                        }
                        _ => protocol::error_frame("the stand-in peer does not answer that"),
                    }
                }
            })
            .await;
    });

    StandIn {
        port,
        server,
        task,
        pings,
        pushes,
    }
}

/// A peer that has gone is reported gone, without waiting for a transaction
/// to need it.
///
/// A sender that only speaks when it has something to send cannot tell a
/// quiet peer from a dead one: its link reads "connected" for as long as
/// nothing is written, which on a standby is for as long as it matters.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_peer_that_goes_away_is_reported_down_with_nothing_to_send_it() {
    const REQUEST_TIMEOUT: Duration = Duration::from_millis(500);

    // The other end of the link: something that greets and answers pings as a
    // node does, and that the test can take away.
    let peer = stand_in_peer(Duration::from_secs(30)).await;
    let peer_port = peer.port;

    let (socket, port) = listener();
    let one = super::test_support::in_memory_database().await;
    let mut config = ReplicationConfig {
        node_id: 1,
        listen_port: port,
        peers: vec![PeerConfig::new("two", format!("127.0.0.1:{peer_port}"))],
        ..Default::default()
    };
    brisk(&mut config);
    config.request_timeout = REQUEST_TIMEOUT;
    one.replication.set_config(config).expect("a valid configuration");
    one.replication.serve_on(socket);
    Database::start_replication(one.clone()).expect("replication should start");

    let to_two = one.replication.peer("two").expect("the peer is configured");
    eventually("the link to come up", || async { to_two.is_connected() }).await;
    let older = one.replication.peers_know_1_2_10().expect_err("a peer of 1.2.9");
    assert!(older.contains("\"two\""), "{older}");

    // Up, and staying up through several request timeouts of saying nothing.
    tokio::time::sleep(REQUEST_TIMEOUT * 3).await;
    assert!(to_two.is_connected(), "a quiet link to a live peer was reported down");
    assert_eq!(to_two.links_established(), 1, "a quiet link to a live peer was rebuilt");

    // The peer goes. Nothing is written on this node, before or after.
    peer.server.shutdown();
    let _ = tokio::time::timeout(Duration::from_secs(10), peer.task).await;
    drop(peer.server);

    let noticed = tokio::time::Instant::now();
    eventually("the lost peer to be reported down", || async { !to_two.is_connected() }).await;
    assert!(
        noticed.elapsed() < Duration::from_secs(5),
        "it took {:?} to notice a peer that had gone",
        noticed.elapsed()
    );
    assert_eq!(one.replication.local_seq(), 0, "the test wrote something; it must not");
}

/// What a peer of 1.2.9 would stop at is refused where it is asked for, and
/// is taken once no such peer is sent it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_change_that_a_peer_of_1_2_9_does_not_know_is_refused() {
    let peer = stand_in_peer(Duration::from_secs(30)).await;
    let (socket, port) = listener();
    let one = super::test_support::in_memory_database().await;
    run_ok(&one, "CREATE TABLE t (id INT GENERATED ALWAYS AS IDENTITY, v INT, g INT GENERATED ALWAYS AS (v * 2) STORED)").await;
    let mut config = ReplicationConfig {
        node_id: 1,
        listen_port: port,
        peers: vec![PeerConfig::new("two", format!("127.0.0.1:{}", peer.port))],
        ..Default::default()
    };
    brisk(&mut config);
    one.replication.set_config(config).expect("a valid configuration");
    one.replication.serve_on(socket);
    Database::start_replication(one.clone()).expect("replication should start");

    let two = one.replication.peer("two").expect("the peer is configured");
    eventually("the link to come up", || async { two.is_connected() }).await;
    assert!(one.replication.no_peer_is_older().expect_err("it has answered").contains("\"two\""));

    const CHANGE: &str = "ALTER TABLE t ALTER COLUMN id DROP IDENTITY";
    // All but the first two 1.2.9 passes over, and answers that it did them.
    for change in [
        CHANGE,
        "ALTER TABLE t ALTER COLUMN v DROP IDENTITY IF EXISTS",
        "ALTER TABLE t ALTER COLUMN g SET EXPRESSION AS (v * 3)",
        "ALTER TABLE t ALTER COLUMN id SET INCREMENT BY 2",
        "ALTER TABLE t DROP COLUMN v CASCADE",
        "ALTER TABLE t ADD CONSTRAINT x EXCLUDE (v WITH =)",
    ] {
        let answer = String::from_utf8_lossy(&run(&one, change).await).into_owned();
        assert!(answer.contains("0A000") && answer.contains("\"two\""), "{change}: {answer}");
    }
    // One that 1.2.9 knows goes on.
    run_ok(&one, "ALTER TABLE t ADD COLUMN w INT").await;

    one.replication.remove_peer("two").expect("the peer").stop();
    run_ok(&one, CHANGE).await;
    peer.server.shutdown();
    let _ = tokio::time::timeout(Duration::from_secs(10), peer.task).await;
}

#[test]
fn the_keepalive_is_never_less_often_than_a_third_of_the_request_timeout() {
    let mut config = ReplicationConfig::default();

    // The defaults: ten seconds, against a request timeout of thirty.
    assert_eq!(config.keepalive_interval(), Some(Duration::from_secs(10)));

    // A shorter request timeout pulls it in, so the link is not closed
    // between two keep-alives by a setting that never mentioned them.
    config.request_timeout = Duration::from_secs(6);
    assert_eq!(config.keepalive_interval(), Some(Duration::from_secs(2)));

    // Asked to be more frequent than that, it is.
    config.keepalive = Duration::from_millis(500);
    assert_eq!(config.keepalive_interval(), Some(Duration::from_millis(500)));

    // And zero is off, whatever the request timeout.
    config.keepalive = Duration::ZERO;
    assert_eq!(config.keepalive_interval(), None);
}

/// A stream the peer keeps refusing keeps its link.
///
/// A batch the peer takes none of is offered again after a pause, and the
/// pause grows to `reconnect_max` — as long as the other end waits before
/// closing a link it has not heard from. Waited out in silence, every offer
/// would find the link closed and have to build another, and between offers
/// the peer would read as down although it is there, answering, and saying
/// exactly what is wrong.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stream_the_peer_refuses_keeps_its_link_between_offers() {
    use std::sync::atomic::Ordering;

    const REQUEST_TIMEOUT: Duration = Duration::from_millis(500);
    // Three request timeouts between one offer and the next.
    const PAUSE: Duration = Duration::from_millis(1500);

    let peer = stand_in_peer(REQUEST_TIMEOUT).await;

    let (socket, port) = listener();
    let one = super::test_support::in_memory_database().await;
    let mut config = ReplicationConfig {
        node_id: 1,
        listen_port: port,
        peers: vec![PeerConfig::new("two", format!("127.0.0.1:{}", peer.port))],
        ..Default::default()
    };
    brisk(&mut config);
    config.request_timeout = REQUEST_TIMEOUT;
    config.reconnect_base = PAUSE;
    config.reconnect_max = PAUSE;
    one.replication.set_config(config).expect("a valid configuration");
    one.replication.serve_on(socket);
    Database::start_replication(one.clone()).expect("replication should start");

    let to_two = one.replication.peer("two").expect("the peer is configured");
    eventually("the link to come up", || async { to_two.is_connected() }).await;

    // Something to send, which the stand-in will not take.
    run_ok(&one, "CREATE TABLE repl_refused (id INTEGER, name VARCHAR)").await;

    // Offered, refused, and offered again after each pause: three offers is
    // two whole pauses waited out on the one link.
    eventually("the stream to be offered three times", || async {
        peer.pushes.load(Ordering::SeqCst) >= 3
    })
    .await;

    assert_eq!(
        to_two.links_established(),
        1,
        "the link was closed during a pause between offers and built again"
    );
    assert!(to_two.is_connected(), "a peer that was answering was reported down");
    assert!(
        peer.pings.load(Ordering::SeqCst) >= 4,
        "only {} keep-alives in two pauses of three request timeouts each",
        peer.pings.load(Ordering::SeqCst)
    );

    peer.server.shutdown();
    let _ = tokio::time::timeout(Duration::from_secs(10), peer.task).await;
}

/// A node with a cluster token, a little data in its stream, and a raw client
/// connected to its replication listener that has said nothing yet.
async fn node_with_a_token() -> (Arc<Database>, rastcp::client::TcpClient) {
    let (socket, port) = listener();
    let one = super::test_support::in_memory_database().await;
    let mut config = ReplicationConfig {
        node_id: 1,
        listen_port: port,
        token: "s3cret".to_string(),
        ..Default::default()
    };
    brisk(&mut config);
    one.replication.set_config(config).expect("a valid configuration");
    one.replication.serve_on(socket);
    Database::start_replication(one.clone()).expect("replication should start");

    run_ok(&one, "CREATE TABLE repl_private (id INTEGER, name VARCHAR)").await;
    run_ok(&one, "INSERT INTO repl_private (id, name) VALUES (1, 'private')").await;
    eventually("the log to hold the writes", || async {
        one.replication.released_through() >= 2
    })
    .await;

    let client = rastcp::client::TcpClientBuilder::new(&format!("127.0.0.1:{port}"))
        .timeout(Duration::from_secs(5))
        .build()
        .await
        .expect("a client");

    (one, client)
}

fn hello_frame(node_id: u64, token: &str) -> Vec<u8> {
    let hello = super::protocol::Hello {
        node_id,
        cluster_id: ReplicationConfig::default().cluster_id(),
        codecs: super::config::Codec::local_mask(),
        clock: 1,
        token: token.to_string(),
        advertised_addr: "127.0.0.1:1".to_string(),
        database: None,
    };
    let mut payload = Vec::new();
    hello.encode(&mut payload);
    super::protocol::plain_frame(super::protocol::FrameKind::Hello, 0, &payload)
}

fn pull_frame(as_node: u64) -> Vec<u8> {
    let pull = super::protocol::Pull {
        node_id: as_node,
        origin: 1,
        after_seq: 0,
        max_records: 100,
        max_bytes: 1 << 20,
    };
    let mut payload = Vec::new();
    pull.encode(&mut payload);
    super::protocol::plain_frame(super::protocol::FrameKind::Pull, 0, &payload)
}

/// The kind of a reply, and how much it carries.
fn reply(frame: &[u8]) -> (super::protocol::FrameKind, usize) {
    let mut scratch = Vec::new();
    let (header, body) = super::protocol::FrameCodec::default()
        .decode_frame(frame, &mut scratch)
        .expect("a readable reply");
    (header.kind, body.len())
}

/// The cluster token guards the stream, not only the greeting.
///
/// The token used to be checked when a caller presented it and at no other
/// time: each frame was answered on its own, with nothing known of the
/// connection it came in on. So a caller refused for a wrong token could ask
/// for this node's records in its very next frame and be given them, and so
/// could one that never greeted at all.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_caller_without_the_token_is_given_nothing() {
    use super::protocol::FrameKind;

    // Greets with the wrong token: told so, and then not served.
    let (_one, mut wrong) = node_with_a_token().await;
    let refused = wrong.send(hello_frame(9, "not-the-token")).await.expect("an answer");
    assert_eq!(reply(&refused).0, FrameKind::Error, "a wrong token was accepted");

    let after = wrong.send(pull_frame(9)).await;
    assert!(
        !matches!(&after, Ok(frame) if reply(frame).0 == FrameKind::PullAck),
        "a caller refused for its token was then given the stream"
    );

    // Does not greet at all: the first thing it says is a request.
    let (_one, mut silent) = node_with_a_token().await;
    let first = silent.send(pull_frame(9)).await;
    assert!(
        !matches!(&first, Ok(frame) if reply(frame).0 == FrameKind::PullAck),
        "a caller that never greeted was given the stream"
    );
    let second = silent.send(pull_frame(9)).await;
    assert!(
        !matches!(&second, Ok(frame) if reply(frame).0 == FrameKind::PullAck),
        "a caller that never greeted was given the stream on asking twice"
    );

    // And the one that has the token is served, so the above is the token's
    // doing and not a listener that serves nobody.
    let (_one, mut right) = node_with_a_token().await;
    let greeted = right.send(hello_frame(9, "s3cret")).await.expect("an answer");
    assert_eq!(reply(&greeted).0, FrameKind::HelloAck);
    let stream = right.send(pull_frame(9)).await.expect("an answer");
    let (kind, bytes) = reply(&stream);
    assert_eq!(kind, FrameKind::PullAck);
    assert!(bytes > 0, "the stream held nothing to give");
}

/// A connection belongs to the node that opened it.
///
/// Who sends a batch decides what is applied and what is taken as already
/// held, and a `PULL` says who is asking. Neither may name a node other than
/// the one whose greeting — and token — opened the connection.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_greeted_node_cannot_speak_as_another() {
    use super::protocol::{self, FrameKind};

    let (one, mut client) = node_with_a_token().await;
    let greeted = client.send(hello_frame(9, "s3cret")).await.expect("an answer");
    assert_eq!(reply(&greeted).0, FrameKind::HelloAck);

    // Asking as another node.
    let as_other = client.send(pull_frame(8)).await.expect("an answer");
    assert_eq!(reply(&as_other).0, FrameKind::Error, "a PULL made as another node was answered");

    // Pushing as another node: an empty batch, which is enough to be refused
    // for who it claims to come from before anything in it is looked at.
    let mut payload = Vec::new();
    protocol::encode_push(8, std::iter::empty(), 0, &mut payload);
    let pushed = client
        .send(protocol::plain_frame(FrameKind::Push, 0, &payload))
        .await
        .expect("an answer");
    assert_eq!(reply(&pushed).0, FrameKind::Error, "a PUSH sent as another node was accepted");

    // Greeting again as another node does not move the connection to it.
    let again = client.send(hello_frame(8, "s3cret")).await.expect("an answer");
    assert_eq!(reply(&again).0, FrameKind::Error, "a connection was taken over by a second greeting");

    // As itself it is served, on the same connection, after all of that.
    let own = client.send(pull_frame(9)).await.expect("an answer");
    assert_eq!(reply(&own).0, FrameKind::PullAck);
    let mut payload = Vec::new();
    protocol::encode_push(9, std::iter::empty(), 0, &mut payload);
    let pushed = client
        .send(protocol::plain_frame(FrameKind::Push, 0, &payload))
        .await
        .expect("an answer");
    assert_eq!(reply(&pushed).0, FrameKind::PushAck);

    assert_eq!(one.replication.applied().high_water(8), 0);
}

/// The counters that say where a link's time goes are kept, and agree with
/// each other: a batch is applied inside the round trip that carried it, so
/// the receiver cannot have spent longer applying than the sender spent
/// waiting.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_round_trip_and_apply_counters_account_for_the_same_batches() {
    use std::sync::atomic::Ordering;

    let (one, two) = pair().await;
    run_ok(&one, "CREATE TABLE repl_timed (id INTEGER, name VARCHAR)").await;
    for id in 0..20 {
        run_ok(&one, &format!("INSERT INTO repl_timed (id, name) VALUES ({id}, 'row')")).await;
    }
    settled(&one, &two).await;

    let sent = one.replication.stats();
    let received = two.replication.stats();

    // The peer's high water moves when it applies a batch; the sender counts
    // the batch (and its round trip) only once it has read the ack. So the
    // stream can read as settled before the last count lands — on a slow
    // Windows runner, before any had (run 46867490733: "nothing was sent").
    eventually("the sender to count the batches the peer applied", || async {
        let n = sent.batches_sent.load(Ordering::Relaxed);
        n > 0 && n == received.batches_applied.load(Ordering::Relaxed)
    })
    .await;

    let batches_sent = sent.batches_sent.load(Ordering::Relaxed);
    let batches_applied = received.batches_applied.load(Ordering::Relaxed);
    let round_trips = sent.push_round_trip_us.load(Ordering::Relaxed);
    let applying = received.apply_us.load(Ordering::Relaxed);

    assert!(batches_sent > 0, "nothing was sent");
    assert_eq!(batches_applied, batches_sent, "a batch was sent and not counted as applied, or the reverse");
    assert!(round_trips > 0, "the sender's round trips took no time at all");
    assert!(applying > 0, "the applies took no time at all");
    assert!(
        applying <= round_trips,
        "the peer spent {applying} us applying batches whose round trips took {round_trips} us"
    );

    // Nothing was sent the other way, and nothing is counted that way.
    assert_eq!(two.replication.stats().push_round_trip_us.load(Ordering::Relaxed), 0);
    assert_eq!(one.replication.stats().batches_applied.load(Ordering::Relaxed), 0);

    // And they are where an operator looks for them, saying the same.
    let shown = super::sql::execute_structured("SHOW REPLICATION STATS", &one)
        .expect("the structured form");
    let shown = crate::core::row::row::vec_into_rows(&shown[1..]).expect("rows");
    let metric = |name: &str| {
        shown.iter().find_map(|row| {
            let text = |index: usize| {
                String::from_utf8_lossy(row.columns[index].data.into_slice())
                    .trim_end_matches('\0')
                    .to_string()
            };
            (text(0) == name).then(|| text(1))
        })
    };
    assert_eq!(metric("push_round_trip_us"), Some(round_trips.to_string()));
    assert_eq!(metric("batches_applied"), Some("0".to_string()));
    assert_eq!(metric("apply_us"), Some("0".to_string()));
}

/// A refusal in the middle of a window of batches in flight.
///
/// With one transaction per batch and several batches sent before the first
/// answer, the peer is already holding the batches behind the one it refuses
/// when it refuses it. None of them may be applied — each would leave a hole
/// in the stream — and once the cause is gone every one of them has to arrive,
/// once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refusal_inside_a_window_applies_nothing_behind_it_and_loses_nothing() {
    let (one, two) = pair_tuned(|config| {
        config.batch_max_records = 1;
        config.batch_linger = Duration::ZERO;
        config.pipeline_depth = 8;
    })
    .await;
    run_ok(&one, "CREATE TABLE repl_window (id INTEGER PRIMARY KEY, name VARCHAR)").await;
    settled(&one, &two).await;
    let base = two.replication.applied().high_water(1);

    // Node two already holds the key of the fifth of ten.
    two.replication.set_active(false);
    run_ok(&two, "INSERT INTO repl_window (id, name) VALUES (5, 'in the way')").await;
    two.replication.set_active(true);

    for id in 1..=10 {
        run_ok(&one, &format!("INSERT INTO repl_window (id, name) VALUES ({id}, 'row {id}')")).await;
    }

    eventually("the link to report the stall", || async {
        one.replication
            .peer("two")
            .is_some_and(|peer| peer.snapshot(0).state == super::peer::PeerState::Stalled)
    })
    .await;
    assert_eq!(
        two.replication.applied().high_water(1),
        base + 4,
        "exactly the four transactions before the refused one may be applied"
    );
    assert_eq!(
        rows(&two, "SELECT id FROM repl_window WHERE id > 5").await.map(|r| r.len()),
        Some(0),
        "a transaction behind the refused one was applied"
    );

    two.replication.set_active(false);
    run_ok(&two, "DELETE FROM repl_window WHERE id = 5").await;
    two.replication.set_active(true);

    settled(&one, &two).await;
    let on_two = rows(&two, "SELECT id, name FROM repl_window").await.expect("rows");
    assert_eq!(on_two.len(), 10, "a transaction was lost or applied twice: {on_two:?}");
    assert_eq!(on_two, rows(&one, "SELECT id, name FROM repl_window").await.expect("rows"));
}

/// A TCP proxy that holds every chunk for `delay` before passing it on, in
/// each direction.
async fn delaying_proxy(target: String, delay: Duration) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    tokio::spawn(async move {
        while let Ok((client, _)) = listener.accept().await {
            let target = target.clone();
            tokio::spawn(async move {
                let Ok(server) = tokio::net::TcpStream::connect(&target).await else { return };
                let (client_read, client_write) = client.into_split();
                let (server_read, server_write) = server.into_split();
                tokio::spawn(carry(client_read, server_write, delay));
                tokio::spawn(carry(server_read, client_write, delay));
            });
        }
    });
    addr
}

async fn carry(
    mut from: tokio::net::tcp::OwnedReadHalf,
    mut to: tokio::net::tcp::OwnedWriteHalf,
    delay: Duration,
) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<(tokio::time::Instant, Vec<u8>)>();
    let delivering = tokio::spawn(async move {
        while let Some((due, chunk)) = rx.recv().await {
            tokio::time::sleep_until(due).await;
            if to.write_all(&chunk).await.is_err() {
                return;
            }
        }
    });
    let mut buf = vec![0u8; 64 * 1024];
    loop {
        match from.read(&mut buf).await {
            Ok(0) | Err(_) => break,
            Ok(n) => {
                let _ = tx.send((tokio::time::Instant::now() + delay, buf[..n].to_vec()));
            }
        }
    }
    drop(tx);
    let _ = delivering.await;
}

/// Over a long link, batches in flight together take a fraction of the time
/// batches sent one after another do — and arrive the same.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_long_link_is_not_limited_to_one_batch_per_round_trip() {
    let (bound_one, bound_two) = (listener(), listener());
    let (port_one, port_two) = (bound_one.1, bound_two.1);
    // Node one reaches node two 20 ms away each way: a 40 ms round trip.
    let far_two = delaying_proxy(format!("127.0.0.1:{port_two}"), Duration::from_millis(20)).await;

    async fn tuned(
        node_id: u64,
        bound: (std::net::TcpListener, u16),
        peers: Vec<PeerConfig>,
    ) -> Arc<Database> {
        let (socket, port) = bound;
        let database = super::test_support::in_memory_database().await;
        let mut config = ReplicationConfig {
            node_id,
            listen_port: port,
            peers,
            ..Default::default()
        };
        brisk(&mut config);
        config.batch_max_records = 1;
        config.batch_linger = Duration::ZERO;
        database.replication.set_config(config).expect("a valid configuration");
        database.replication.serve_on(socket);
        Database::start_replication(database.clone()).expect("replication should start");
        database
    }
    let one = tuned(1, bound_one, vec![PeerConfig::new("two", far_two)]).await;
    let two = tuned(2, bound_two, vec![PeerConfig::new("one", format!("127.0.0.1:{port_one}"))]).await;

    run_ok(&one, "CREATE TABLE repl_far (id INTEGER, name VARCHAR)").await;
    settled(&one, &two).await;

    // Twenty-four transactions, one batch each, sent `depth` at a time.
    let mut next_id = 0;
    let mut timed = |depth: usize| {
        let (one, two) = (one.clone(), two.clone());
        next_id += 24;
        let first = next_id - 24;
        async move {
            // Every answer in first, so nothing of the previous phase is
            // still in flight when this one starts.
            eventually("node one to have every answer", || async {
                one.replication
                    .peer("two")
                    .is_some_and(|peer| peer.acked_seq() == one.replication.local_seq())
            })
            .await;
            one.replication
                .update_config(|config| {
                    config.pipeline_depth = depth;
                    Ok(())
                })
                .unwrap();
            let started = tokio::time::Instant::now();
            for id in first..first + 24 {
                run_ok(&one, &format!("INSERT INTO repl_far (id, name) VALUES ({id}, 'x')")).await;
            }
            settled(&one, &two).await;
            started.elapsed()
        }
    };

    let one_at_a_time = timed(1).await;
    let pipelined = timed(8).await;

    assert!(
        one_at_a_time >= Duration::from_millis(24 * 40),
        "the delay is not being applied: {one_at_a_time:?}"
    );
    assert!(
        pipelined * 3 < one_at_a_time,
        "eight in flight took {pipelined:?} against {one_at_a_time:?} one at a time"
    );
    assert_eq!(
        rows(&two, "SELECT id FROM repl_far").await.map(|r| r.len()),
        Some(48)
    );
}

// -- concurrent writes to one table on both nodes ------------------------------
//
// Statement shipping orders each origin's stream, not the two streams against
// each other. These pin what two nodes writing the same table while apart end
// up holding, under each conflict policy, so docs/replication-guarantees.md
// states what the code does rather than what one would hope.

/// Cuts both directions of the link, as a network partition would: each
/// node keeps committing locally and sends nothing.
async fn partition(one: &Arc<Database>, two: &Arc<Database>, apart: bool) {
    one.replication.peer("two").unwrap().set_paused(apart);
    two.replication.peer("one").unwrap().set_paused(apart);
    if apart {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn values(database: &Arc<Database>, table: &str) -> Vec<Vec<String>> {
    rows(database, &format!("SELECT id, v FROM {table} WHERE 1 = 1")).await.unwrap()
}

/// Under the default policy (`abort`), two nodes that update one row while
/// apart each apply the other's UPDATE after their own: both statements
/// succeed, so nothing stalls, and each node ends with the *other* node's
/// value. `REPLICATION CHECK` is what finds it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_row_updated_on_both_nodes_apart_diverges_and_the_check_finds_it() {
    let (one, two) = pair().await;
    run_ok(&one, "CREATE TABLE repl_same_row (id INTEGER PRIMARY KEY, v VARCHAR)").await;
    run_ok(&one, "INSERT INTO repl_same_row (id, v) VALUES (1, 'start')").await;
    settled(&one, &two).await;

    partition(&one, &two, true).await;
    run_ok(&one, "UPDATE repl_same_row SET v = 'one' WHERE id = 1").await;
    run_ok(&two, "UPDATE repl_same_row SET v = 'two' WHERE id = 1").await;
    partition(&one, &two, false).await;
    settled(&one, &two).await;

    assert_eq!(values(&one, "repl_same_row").await, vec![vec!["1".to_string(), "two".to_string()]]);
    assert_eq!(values(&two, "repl_same_row").await, vec![vec!["1".to_string(), "one".to_string()]]);
    let peer = one.replication.peer("two").unwrap();
    let (verdict, lines) = super::check::check(&one, &peer, &[]).await.unwrap();
    assert!(verdict.in_step, "{lines:?}");
    assert!(
        verdict.different.iter().any(|d| d.starts_with("repl_same_row:")),
        "the check should report the row both nodes changed: {lines:?}"
    );
}

/// Under `last-writer-wins` the same race converges: the earlier record is
/// dropped where a later local write to its table already stands.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_row_updated_on_both_nodes_apart_converges_under_last_writer_wins() {
    let (one, two) = pair_tuned(|c| c.conflict = super::config::ConflictPolicy::LastWriterWins).await;
    run_ok(&one, "CREATE TABLE repl_lww_row (id INTEGER PRIMARY KEY, v VARCHAR)").await;
    run_ok(&one, "INSERT INTO repl_lww_row (id, v) VALUES (1, 'start')").await;
    settled(&one, &two).await;

    partition(&one, &two, true).await;
    run_ok(&one, "UPDATE repl_lww_row SET v = 'one' WHERE id = 1").await;
    tokio::time::sleep(Duration::from_millis(5)).await;
    run_ok(&two, "UPDATE repl_lww_row SET v = 'two' WHERE id = 1").await;
    partition(&one, &two, false).await;
    settled(&one, &two).await;

    let want = vec![vec!["1".to_string(), "two".to_string()]];
    assert_eq!(values(&one, "repl_lww_row").await, want);
    assert_eq!(values(&two, "repl_lww_row").await, want);
}

/// `last-writer-wins` compares when each *table* was last written, not each
/// row (the storage keeps no per-row commit stamp). So a write to another row
/// of the same table, made earlier on the other node while the two were
/// apart, is dropped as superseded: node two never gets node one's change to
/// row 1, and the nodes disagree until an operator acts on the check.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn last_writer_wins_drops_an_earlier_write_to_another_row_of_the_table() {
    let (one, two) = pair_tuned(|c| c.conflict = super::config::ConflictPolicy::LastWriterWins).await;
    run_ok(&one, "CREATE TABLE repl_lww_table (id INTEGER PRIMARY KEY, v VARCHAR)").await;
    run_ok(&one, "INSERT INTO repl_lww_table (id, v) VALUES (1, 'start'), (2, 'start')").await;
    settled(&one, &two).await;

    partition(&one, &two, true).await;
    run_ok(&one, "UPDATE repl_lww_table SET v = 'one' WHERE id = 1").await;
    tokio::time::sleep(Duration::from_millis(5)).await;
    run_ok(&two, "UPDATE repl_lww_table SET v = 'two' WHERE id = 2").await;
    partition(&one, &two, false).await;
    settled(&one, &two).await;

    let row = |id: &str, v: &str| vec![id.to_string(), v.to_string()];
    assert_eq!(values(&one, "repl_lww_table").await, vec![row("1", "one"), row("2", "two")]);
    assert_eq!(
        values(&two, "repl_lww_table").await,
        vec![row("1", "start"), row("2", "two")],
        "node two applied node one's earlier write after all: per-row resolution has arrived, update the docs"
    );
    let peer = one.replication.peer("two").unwrap();
    let (verdict, lines) = super::check::check(&one, &peer, &[]).await.unwrap();
    assert!(verdict.different.iter().any(|d| d.starts_with("repl_lww_table:")), "{lines:?}");
}
