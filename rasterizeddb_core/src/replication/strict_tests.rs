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
