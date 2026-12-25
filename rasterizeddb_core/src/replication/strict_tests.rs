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
    isolate(super::test_support::in_memory_database().await, strict, mode).await
}

async fn isolate(one: Arc<Database>, strict: bool, mode: SyncMode) -> Arc<Database> {
    let (socket, port) = listener();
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

/// A fresh strict node that reaches no peer makes its roles and starts; it
/// stopped there (25006), so of a new strict cluster no node came up. Its
/// clients' writes are refused as before, roles among them, and its first role
/// is its own: no peer is sent it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fresh_strict_node_makes_its_roles_and_still_refuses_its_clients() {
    let one = isolated(true, SyncMode::Quorum(1)).await;
    // Without an end to the wait for a peer, too.
    one.replication
        .update_config(|config| {
            config.ack_timeout = Duration::ZERO;
            Ok(())
        })
        .unwrap();
    let auth = crate::native_auth::NativeAuthConfig {
        method: crate::auth::AuthMethod::ScramSha256,
        bootstrap_user: "root".to_string(),
        bootstrap_password: Some("rootpw".to_string()),
    };
    let start = crate::native_auth::seed_roles(&one, &auth);
    tokio::time::timeout(Duration::from_secs(20), start).await.expect("the start waited for a peer").expect("the roles are made");
    assert!(crate::auth::lookup_role(&one, "root").await.is_some_and(|role| role.is_superuser));
    let sent = one.replication.log().unwrap().read_after(1, 0, 1000, 1 << 20).unwrap().0;
    assert!(
        sent.iter().flat_map(|r| &r.statements).all(|s| !s.contains("SCRAM") && !s.contains(&format!("INTO {}", crate::auth::ROLE_TABLE))),
        "a peer would be sent this node's own role: {sent:?}"
    );

    let sql = "INSERT INTO strict_t (id, v) VALUES (1, 'a')";
    // Nor is one taken for being this node's alone.
    let local = crate::replication::Replication::local_only(run(&one, sql)).await;
    for response in [run(&one, sql).await, local] {
        let message = String::from_utf8_lossy(&response[1..]).to_string();
        assert!(response.first() == Some(&3) && message.contains("25006"), "{message}");
    }
    assert_eq!(count(&one).await, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn without_strict_the_same_node_still_commits_and_counts_a_timeout() {
    let one = isolated(false, SyncMode::Quorum(1)).await;
    let response = run(&one, "INSERT INTO strict_t (id, v) VALUES (1, 'a')").await;
    assert_ne!(response.first(), Some(&3), "{}", String::from_utf8_lossy(&response[1..]));
    assert_eq!(count(&one).await, 1);
    assert!(one.replication.stats().ack_timeouts.load(std::sync::atomic::Ordering::Relaxed) > 0);
}

/// Breaks when a transaction is prepared that this node may not commit, when
/// one it may not commit now is lost, or when COMMIT PREPARED answers before
/// the peers it has to wait for.
#[cfg(feature = "sharding_2pc")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_prepared_transaction_is_held_to_the_peers_as_a_commit_is() {
    use std::sync::atomic::Ordering;

    super::test_support::init_globals();
    let dir = tempfile::tempdir().unwrap();
    let on_disk = Database::try_new_named(&dir.path().to_string_lossy(), false, "strict_prepared").await;
    let one = isolate(Arc::new(on_disk.expect("the database should open")), false, SyncMode::Quorum(1)).await;
    let strict = |on: bool| {
        let config = ReplicationConfig { strict: on, ..(*one.replication.config()).clone() };
        one.replication.set_config(config).unwrap();
    };
    let prepare = async |id: u32| {
        let tx = one.transactions.begin();
        let sql = format!("INSERT INTO strict_t (id, v) VALUES ({id}, 'p')");
        let purpose = recognize_query_purpose(&sql).unwrap();
        let r = crate::core::rql::executor::execute_in_txn(purpose, one.clone(), tx).await;
        assert_ne!(r.first(), Some(&3), "{}", String::from_utf8_lossy(&r[1..]));
        let prepared = one.prepare_transaction(tx, &format!("g{id}"), || Ok(()));
        if prepared.is_err() {
            one.abort_transaction(tx);
        }
        prepared.map(drop)
    };

    prepare(1).await.unwrap();
    prepare(2).await.unwrap();
    strict(true);
    let e = prepare(3).await.unwrap_err();
    assert!(e.starts_with("25006"), "{e}");
    let e = one.end_prepared("g1", true, None, || panic!("it did not end")).unwrap_err();
    assert!(e.starts_with("25006"), "{e}");
    assert_eq!(one.prepared().unwrap().into_keys().collect::<Vec<_>>(), ["g1", "g2"]);
    assert_eq!(count(&one).await, 0);

    // Its peer does not answer: waited for, and counted.
    strict(false);
    let waits = || one.replication.stats().ack_timeouts.load(Ordering::Relaxed);
    let before = waits();
    let ended = one.end_prepared("g1", true, None, || {}).unwrap();
    assert_eq!(waits(), before);
    one.publish_ended(ended).await.unwrap();
    assert_eq!((waits(), count(&one).await), (before + 1, 1));

    // Under strict the client is told, and the commit stands. (Turned on
    // after the question whether the write is taken, as a peer lost then.)
    let ended = one.end_prepared("g2", true, None, || {}).unwrap();
    strict(true);
    let e = one.publish_ended(ended).await.unwrap_err();
    assert_eq!(crate::pgwire::sqlstate_for(&e), "08007", "{e}");
    assert_eq!(count(&one).await, 2);
    assert!(one.prepared().unwrap().is_empty());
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

/// One node of the rolling restart: on disk, strict, on a majority.
async fn restartable(dir: &std::path::Path, id: usize, ports: [u16; 3], socket: std::net::TcpListener) -> Arc<Database> {
    super::test_support::init_globals();
    let db = Arc::new(
        Database::try_new_named(&dir.to_string_lossy(), false, "strict_disk")
            .await
            .expect("the database should open"),
    );
    // Before replication starts, so that no node ships its own.
    if db.relation("strict_t").is_none() {
        let r = run(&db, "CREATE TABLE strict_t (id INTEGER, v VARCHAR)").await;
        assert_ne!(r.first(), Some(&3), "{}", String::from_utf8_lossy(&r[1..]));
    }
    let peers = (0..3)
        .filter(|&other| other != id)
        .map(|other| PeerConfig::new(format!("n{other}"), format!("127.0.0.1:{}", ports[other])))
        .collect();
    let config = ReplicationConfig {
        node_id: id as u64 + 1,
        listen_port: ports[id],
        listen_addr: "127.0.0.1".to_string(),
        sync_mode: SyncMode::Majority,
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

/// Inserts `id`, again while the node refuses writes, for at most 20 s. A
/// shortfall (08007) stands on the node, so it counts as written.
async fn write_until_taken(db: &Arc<Database>, id: u64) {
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    loop {
        let r = run(db, &format!("INSERT INTO strict_t (id, v) VALUES ({id}, 'x')")).await;
        if r.first() != Some(&3) {
            return;
        }
        let message = String::from_utf8_lossy(&r[1..]).to_string();
        match crate::pgwire::sqlstate_for(&message) {
            "08007" => return,
            "25006" => {}
            code => panic!("row {id}: {code} {message}"),
        }
        assert!(std::time::Instant::now() < deadline, "row {id} is refused for good: {message}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Three strict nodes restarted one after the other while the others take
/// writes: each takes writes again, and all end with the same rows. The
/// table has no key, so a transaction applied twice shows as a row too many.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn strict_nodes_restarted_in_turn_take_writes_again_and_hold_the_same_rows() {
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

    let dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
    let mut sockets = Vec::new();
    let mut ports = [0u16; 3];
    for port in &mut ports {
        let (socket, bound) = listener();
        *port = bound;
        sockets.push(socket);
    }
    let mut nodes: Vec<Option<Arc<Database>>> = Vec::new();
    for (id, socket) in sockets.into_iter().enumerate() {
        nodes.push(Some(restartable(dirs[id].path(), id, ports, socket).await));
    }
    let next = std::sync::Arc::new(AtomicU64::new(1));
    for db in nodes.iter().flatten() {
        write_until_taken(db, next.fetch_add(1, Ordering::Relaxed)).await;
    }

    for down in 0..3 {
        let done = std::sync::Arc::new(AtomicBool::new(false));
        let mut writers = Vec::new();
        for (id, db) in nodes.iter().enumerate() {
            let Some(db) = db.clone().filter(|_| id != down) else { continue };
            let (next, done) = (next.clone(), done.clone());
            writers.push(tokio::spawn(async move {
                while !done.load(Ordering::Relaxed) {
                    write_until_taken(&db, next.fetch_add(1, Ordering::Relaxed)).await;
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            }));
        }
        tokio::time::sleep(Duration::from_millis(200)).await;

        // The node stops: nothing reaches it, and what it was applying ends.
        let name = format!("n{down}");
        for db in nodes.iter().enumerate().filter(|(id, _)| *id != down).filter_map(|(_, db)| db.as_ref()) {
            db.replication.peer(&name).expect("the peer").set_paused(true);
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
        let stopped = nodes[down].take().expect("the node runs");
        for peer in stopped.replication.peers() {
            peer.stop();
        }
        stopped.replication.set_active(false);
        stopped.replication.flush();
        drop(stopped);
        crate::core::wal::remove_for(&dirs[down].path().to_string_lossy());
        tokio::time::sleep(Duration::from_millis(300)).await;

        // And comes back, while the others go on writing.
        let (socket, port) = listener();
        ports[down] = port;
        let back = restartable(dirs[down].path(), down, ports, socket).await;
        for db in nodes.iter().flatten() {
            let link = db.replication.peer(&name).expect("the peer");
            link.set_address(format!("127.0.0.1:{port}"));
            link.set_paused(false);
        }
        write_until_taken(&back, next.fetch_add(1, Ordering::Relaxed)).await;
        nodes[down] = Some(back);
        done.store(true, Ordering::Relaxed);
        for writer in writers {
            writer.await.expect("the writes went on");
        }
    }

    for db in nodes.iter().flatten() {
        write_until_taken(db, next.fetch_add(1, Ordering::Relaxed)).await;
    }
    let written = next.load(Ordering::Relaxed) - 1;
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    for (id, db) in nodes.iter().enumerate() {
        let db = db.as_ref().expect("every node runs");
        loop {
            let held = count(db).await;
            if held == written {
                break;
            }
            assert!(held < written, "node {id} holds {held} rows of {written}: one was applied twice");
            assert!(std::time::Instant::now() < deadline, "node {id} holds {held} rows of {written}");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let r = run(db, "SELECT DISTINCT id FROM strict_t").await;
        assert_eq!(r.first(), Some(&2), "{}", String::from_utf8_lossy(&r[1..]));
        let distinct = crate::core::row::row::vec_into_rows(&r[1..]).unwrap().len() as u64;
        assert_eq!(distinct, written, "node {id}");
    }
}
