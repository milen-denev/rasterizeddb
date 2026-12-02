//! `strict` (ReplicationConfig::strict): a synchronous mode as a guarantee.

use std::time::Duration;

use rclite::Arc;

use crate::core::database::Database;
use crate::core::rql::executor::execute;
use crate::core::rql::lexer_s1::recognize_query_purpose;

use super::config::{PeerConfig, ReplicationConfig, SyncMode};
use super::test_support::listener;

async fn run(database: &Arc<Database>, sql: &str) -> Vec<u8> {
    let purpose = recognize_query_purpose(sql).unwrap_or_else(|| panic!("cannot parse `{sql}`"));
    execute(purpose, database.clone()).await
}

async fn count(database: &Arc<Database>) -> u64 {
    let response = run(database, "SELECT COUNT(*) FROM strict_t").await;
    assert_eq!(response.first(), Some(&2), "{}", String::from_utf8_lossy(&response[1..]));
    let rows = crate::core::row::row::vec_into_rows(&response[1..]).unwrap();
    let bytes = rows[0].columns[0].data.into_slice();
    let mut word = [0u8; 8];
    word[..bytes.len().min(8)].copy_from_slice(&bytes[..bytes.len().min(8)]);
    u64::from_le_bytes(word)
}

/// A node with one peer that never answers, under `mode`, strict or not.
async fn isolated(strict: bool, mode: SyncMode) -> Arc<Database> {
    let (socket, port) = listener();
    let one = super::test_support::in_memory_database().await;
    let config = ReplicationConfig {
        node_id: 1,
        listen_port: port,
        listen_addr: "127.0.0.1".to_string(),
        sync_mode: mode,
        ack_timeout: Duration::from_millis(200),
        connect_timeout: Duration::from_millis(200),
        reconnect_base: Duration::from_millis(25),
        reconnect_max: Duration::from_millis(100),
        strict: false,
        peers: vec![PeerConfig::new("ghost", "127.0.0.1:1".to_string())],
        ..Default::default()
    };
    one.replication.set_config(config.clone()).unwrap();
    one.replication.serve_on(socket);
    Database::start_replication(one.clone()).unwrap();
    // The table first, with strict off: the refusal is about rows.
    let r = run(&one, "CREATE TABLE strict_t (id INTEGER, v VARCHAR)").await;
    assert_ne!(r.first(), Some(&3), "{}", String::from_utf8_lossy(&r[1..]));
    if strict {
        one.replication.set_config(ReplicationConfig { strict: true, ..config }).unwrap();
    }
    one
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_strict_node_without_its_peers_refuses_writes_before_committing_them() {
    let one = isolated(true, SyncMode::Quorum(1)).await;
    let response = run(&one, "INSERT INTO strict_t (id, v) VALUES (1, 'a')").await;
    assert_eq!(response.first(), Some(&3), "the write must be refused");
    let message = String::from_utf8_lossy(&response[1..]).to_string();
    assert!(message.contains("25006"), "refused as read-only (25006): {message}");
    assert_eq!(crate::pgwire::sqlstate_for(&message), "25006", "{message}");
    assert_eq!(count(&one).await, 0, "a refused write leaves nothing committed");
    assert!(
        one.replication.stats().strict_refusals.load(std::sync::atomic::Ordering::Relaxed) > 0,
        "the refusal is counted"
    );
    // Reads go on.
    assert!(super::ops_readiness_problem(&one).is_some(), "and /readyz says why");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn without_strict_the_same_node_still_commits_and_counts_a_timeout() {
    let one = isolated(false, SyncMode::Quorum(1)).await;
    let response = run(&one, "INSERT INTO strict_t (id, v) VALUES (1, 'a')").await;
    assert_ne!(response.first(), Some(&3), "{}", String::from_utf8_lossy(&response[1..]));
    assert_eq!(count(&one).await, 1);
    assert!(one.replication.stats().ack_timeouts.load(std::sync::atomic::Ordering::Relaxed) > 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn strict_under_async_changes_nothing() {
    let one = isolated(true, SyncMode::Async).await;
    let response = run(&one, "INSERT INTO strict_t (id, v) VALUES (1, 'a')").await;
    assert_ne!(response.first(), Some(&3), "{}", String::from_utf8_lossy(&response[1..]));
    assert_eq!(count(&one).await, 1);
}

#[test]
fn strict_is_a_replication_setting() {
    let mut config = ReplicationConfig::default();
    assert!(!config.strict, "off by default");
    super::sql::apply_setting_for_tests(&mut config, "strict", "on").unwrap();
    assert!(config.strict);
    super::sql::apply_setting_for_tests(&mut config, "strict", "off").unwrap();
    assert!(!config.strict);
}

#[test]
fn shortfall_and_refusal_messages_map_to_their_sqlstates_even_when_wrapped() {
    let shortfall = "08007: transaction 1:5 committed on this node, but only 0 of the 1 peer acknowledgement(s)";
    assert_eq!(crate::pgwire::sqlstate_for(shortfall), "08007");
    let wrapped = "could not commit: the rows written could not be made durable (25006: this node refuses writes: x)";
    assert_eq!(crate::pgwire::sqlstate_for(wrapped), "25006");
}

/// A node that ran `setup` before its replication started (so none of it
/// was shipped), then replicates with `peers` under `mode`, strict.
async fn started(
    node_id: u64,
    bound: (std::net::TcpListener, u16),
    peers: Vec<PeerConfig>,
    mode: SyncMode,
    setup: &[&str],
) -> Arc<Database> {
    let (socket, port) = bound;
    let db = super::test_support::in_memory_database().await;
    for sql in setup {
        let r = run(&db, sql).await;
        assert_ne!(r.first(), Some(&3), "`{sql}`: {}", String::from_utf8_lossy(&r[1..]));
    }
    let config = ReplicationConfig {
        node_id,
        listen_port: port,
        listen_addr: "127.0.0.1".to_string(),
        sync_mode: mode,
        strict: true,
        ack_timeout: Duration::from_millis(1500),
        connect_timeout: Duration::from_secs(2),
        reconnect_base: Duration::from_millis(25),
        reconnect_max: Duration::from_millis(200),
        batch_linger: Duration::from_micros(200),
        peers,
        ..Default::default()
    };
    db.replication.set_config(config).unwrap();
    db.replication.serve_on(socket);
    Database::start_replication(db.clone()).unwrap();
    db
}

async fn until(what: &str, mut ok: impl FnMut() -> bool) {
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    while !ok() {
        assert!(std::time::Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// A peer that is up and streaming but cannot apply the transaction (a
/// primary key it already holds, under the default `abort` policy) never
/// acknowledges it: under strict the commit is reported as 08007, and it
/// stands here.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_strict_commit_its_peer_never_acknowledges_is_reported_08007_and_stands_locally() {
    let (la, lb) = (listener(), listener());
    let (pa, pb) = (la.1, lb.1);
    let table = "CREATE TABLE strict_t (id INTEGER PRIMARY KEY, v VARCHAR)";
    let a = started(1, la, vec![PeerConfig::new("b", format!("127.0.0.1:{pb}"))], SyncMode::Quorum(1), &[table]).await;
    let b = started(
        2,
        lb,
        vec![PeerConfig::new("a", format!("127.0.0.1:{pa}"))],
        SyncMode::Async,
        &[table, "INSERT INTO strict_t (id, v) VALUES (1, 'b')"],
    )
    .await;
    until("a's link to b to stream", || a.replication.admit_write().is_ok()).await;

    let response = run(&a, "INSERT INTO strict_t (id, v) VALUES (1, 'a')").await;
    assert_eq!(response.first(), Some(&3), "the shortfall is an error");
    let message = String::from_utf8_lossy(&response[1..]).to_string();
    assert_eq!(crate::pgwire::sqlstate_for(&message), "08007", "{message}");
    assert!(message.contains("committed on this node"), "{message}");
    assert_eq!(count(&a).await, 1, "the commit stands here");
    drop(b);
}

/// Three strict nodes, each commit on a majority: losing one peer keeps
/// writes going, losing both makes the isolated node refuse them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn under_strict_majority_a_node_writes_through_one_lost_peer_and_refuses_when_isolated() {
    let (la, lb, lc) = (listener(), listener(), listener());
    let (pa, pb, pc) = (la.1, lb.1, lc.1);
    let table = "CREATE TABLE strict_t (id INTEGER PRIMARY KEY, v VARCHAR)";
    let peer = |name: &str, port: u16| PeerConfig::new(name, format!("127.0.0.1:{port}"));
    // `--profile high-availability` with two peers: quorum:1.
    let a = started(1, la, vec![peer("b", pb), peer("c", pc)], SyncMode::Quorum(1), &[table]).await;
    let b = started(2, lb, vec![peer("a", pa), peer("c", pc)], SyncMode::Quorum(1), &[table]).await;
    let c = started(3, lc, vec![peer("a", pa), peer("b", pb)], SyncMode::Quorum(1), &[table]).await;
    until("a to see both peers streaming", || {
        a.replication
            .peers()
            .iter()
            .filter(|p| p.is_connected() && p.state() == super::peer::PeerState::Streaming)
            .count()
            == 2
    })
    .await;

    let ok = |r: &[u8]| r.first() != Some(&3);
    let r = run(&a, "INSERT INTO strict_t (id, v) VALUES (1, 'all up')").await;
    assert!(ok(&r), "{}", String::from_utf8_lossy(&r[1..]));

    // a loses its link to c (a partition, seen from a): a and b are still
    // a majority.
    a.replication.peer("c").expect("peer c").stop();
    let r = run(&a, "INSERT INTO strict_t (id, v) VALUES (2, 'c cut off')").await;
    assert!(ok(&r), "one lost peer of two still leaves a quorum: {}", String::from_utf8_lossy(&r[1..]));

    // And its link to b: a is alone, and must not take writes nobody else
    // will see.
    a.replication.peer("b").expect("peer b").stop();
    until("a to refuse writes", || a.replication.admit_write().is_err()).await;
    let r = run(&a, "INSERT INTO strict_t (id, v) VALUES (3, 'alone')").await;
    assert_eq!(r.first(), Some(&3));
    assert_eq!(crate::pgwire::sqlstate_for(&String::from_utf8_lossy(&r[1..])), "25006");
    assert_eq!(count(&a).await, 2, "the refused write left nothing");
    drop((b, c));
}

/// What an upsert puts in the stream: the statement whole, `ON CONFLICT`
/// included, whichever way it went here. A plain `INSERT` there fails on a
/// peer that already holds the key, and stalls its stream.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_upsert_travels_with_its_conflict_clause() {
    let one = isolated(false, SyncMode::Async).await;
    let r = run(&one, "CREATE TABLE up_t (id TEXT PRIMARY KEY, v TEXT)").await;
    assert_ne!(r.first(), Some(&3), "{}", String::from_utf8_lossy(&r[1..]));
    for (round, sql) in [
        (1, "INSERT INTO up_t (id, v) VALUES ('k', 'v1') ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v"),
        (2, "INSERT INTO up_t (id, v) VALUES ('k', 'v2') ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v"),
        (3, "INSERT INTO up_t (id, v) VALUES ('n', 'v3') ON CONFLICT (id) DO NOTHING"),
        (4, "INSERT INTO up_t (id, v) VALUES ('m1', 'a'), ('m2', 'b') ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v"),
        (5, "INSERT INTO up_t (id, v) VALUES ('m1', 'c'), ('m3', 'd') ON CONFLICT DO NOTHING"),
    ] {
        let how = format!("round {round}");
        let tx = one.transactions.begin();
        let sql = sql.to_string();
        let r = crate::core::rql::executor::execute_in_txn(recognize_query_purpose(&sql).unwrap(), one.clone(), tx).await;
        assert_ne!(r.first(), Some(&3), "{}", String::from_utf8_lossy(&r[1..]));
        let record = one.replication.commit_record(tx).expect("the upsert is captured");
        let _ = one.commit_transaction(tx);
        let text = record.statements.join(" ; ");
        // Whole when it inserted; when it met the row, as the UPDATE it
        // resolved to (EXCLUDED's values as literals), which a peer holding
        // the row applies the same.
        assert!(
            text.contains("ON CONFLICT") || (round == 2 && text.starts_with("UPDATE ")),
            "the {how} upsert travels as: {text}"
        );
    }
}
