//! `.crdb` files taken and written where something else has a say: another
//! node, another session, a constraint, a trigger, a partition's bounds, a
//! transaction that is prepared, a node that stops.

use super::columnar_settle_tests::{failed, one, paused, tag, two_nodes, until};
use super::owner_tests::{ok, session};
use super::*;

/// The two nodes have heard all the other sent: each writes a row and waits
/// for the other's. (A table to each: a write to one both write may be
/// dropped by the policy that keeps the later.)
async fn in_step(first: &Arc<Database>, second: &Arc<Database>, mark: i64) {
    let mut s = session(first);
    let mut t = session(second);
    ok(first, &mut s, &format!("INSERT INTO mark_one VALUES ({mark})")).await;
    until(second, &mut t, &format!("SELECT count(*) FROM mark_one WHERE n = {mark}"), "1").await;
    ok(second, &mut t, &format!("INSERT INTO mark_two VALUES ({mark})")).await;
    until(first, &mut s, &format!("SELECT count(*) FROM mark_two WHERE n = {mark}"), "1").await;
}

/// Two nodes that took the same file before either had heard of the other
/// had its rows twice, or stopped their streams for good.
#[tokio::test(flavor = "multi_thread")]
async fn a_file_taken_on_two_nodes_at_once_is_there_once() {
    use crate::replication::config::ConflictPolicy;
    let (first, second) = two_nodes().await;
    let mut s = session(&first);
    let mut t = session(&second);
    let columns = "id BIGINT NOT NULL, v TEXT";
    ok(&first, &mut s, "CREATE TABLE mark_one (n BIGINT)").await;
    ok(&first, &mut s, "CREATE TABLE mark_two (n BIGINT)").await;
    ok(&first, &mut s, &format!("CREATE TABLE src ({columns}) USING column_only")).await;
    ok(&first, &mut s, "INSERT INTO src SELECT i, 'it''s ' || i FROM generate_series(1, 5) i").await;
    ok(&first, &mut s, "EXPORT CRDB FROM src INTO pieces").await;
    let mut mark = 0;
    for policy in [ConflictPolicy::Abort, ConflictPolicy::Skip, ConflictPolicy::LastWriterWins] {
        for db in [&first, &second] {
            db.replication
                .update_config(|c| {
                    c.conflict = policy;
                    Ok(())
                })
                .expect("a valid configuration");
        }
        for (kind, using) in [("rows", ""), ("cols", " USING column_only")] {
            mark += 1;
            let (both, mixed) = (format!("both_{kind}_{mark}"), format!("mixed_{kind}_{mark}"));
            for name in [&both, &mixed] {
                ok(&first, &mut s, &format!("CREATE TABLE {name} ({columns}){using}")).await;
            }
            in_step(&first, &second, mark).await;
            paused(&first, &second, true).await;
            // With `ONCE` on both: one copy.
            assert_eq!(tag(&first, &mut s, &format!("IMPORT CRDB INTO {both} FROM pieces ONCE")).await, "IMPORT 5");
            assert_eq!(tag(&second, &mut t, &format!("IMPORT CRDB INTO {both} FROM pieces ONCE")).await, "IMPORT 5");
            // On one of them alone: two copies, on both.
            if policy != ConflictPolicy::LastWriterWins {
                assert_eq!(tag(&first, &mut s, &format!("IMPORT CRDB INTO {mixed} FROM pieces")).await, "IMPORT 5");
                assert_eq!(tag(&second, &mut t, &format!("IMPORT CRDB INTO {mixed} FROM pieces ONCE")).await, "IMPORT 5");
            }
            paused(&first, &second, false).await;
            in_step(&first, &second, 100 + mark).await;
            for (db, s) in [(&first, &mut s), (&second, &mut t)] {
                assert_eq!(one(db, s, &format!("SELECT count(*) FROM {both}")).await, "5", "{policy}: {both}");
                if policy != ConflictPolicy::LastWriterWins {
                    assert_eq!(one(db, s, &format!("SELECT count(*) FROM {mixed}")).await, "10", "{policy}: {mixed}");
                }
                // And no more of it later.
                assert_eq!(tag(db, s, &format!("IMPORT CRDB INTO {both} FROM pieces ONCE")).await, "IMPORT 0");
            }
        }
    }
}

/// Two files of one id that hold different rows are no repeat of each
/// other: the streams stop there, where someone sees it.
#[tokio::test(flavor = "multi_thread")]
async fn two_files_of_one_id_stop_the_stream() {
    use crate::replication::peer::PeerState;
    let (first, second) = two_nodes().await;
    let mut s = session(&first);
    let mut t = session(&second);
    for sql in [
        "CREATE TABLE mark_one (n BIGINT)",
        "CREATE TABLE mark_two (n BIGINT)",
        "CREATE TABLE a (id BIGINT NOT NULL) USING column_only",
        "CREATE TABLE b (id BIGINT NOT NULL) USING column_only",
        "CREATE TABLE got (id BIGINT NOT NULL) USING column_only",
        "INSERT INTO a SELECT i FROM generate_series(1, 5) i",
        "INSERT INTO b SELECT i FROM generate_series(11, 13) i",
        "EXPORT CRDB FROM a INTO pa FILE ID '000102030405060708090a0b0c0d0e0f'",
        "EXPORT CRDB FROM b INTO pb FILE ID '000102030405060708090a0b0c0d0e0f'",
    ] {
        ok(&first, &mut s, sql).await;
    }
    in_step(&first, &second, 1).await;
    paused(&first, &second, true).await;
    ok(&first, &mut s, "IMPORT CRDB INTO got FROM pa ONCE").await;
    ok(&second, &mut t, "IMPORT CRDB INTO got FROM pb ONCE").await;
    paused(&first, &second, false).await;
    let peers = [first.replication.peer("two").expect("a peer"), second.replication.peer("one").expect("a peer")];
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    while peers.iter().any(|p| p.state() != PeerState::Stalled) {
        assert!(std::time::Instant::now() < deadline, "a stream went on past a file that is not the one it is taken for");
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert_eq!(one(&first, &mut s, "SELECT count(*) FROM got").await, "5");
    assert_eq!(one(&second, &mut t, "SELECT count(*) FROM got").await, "3");
}

/// Two sessions take one file `ONCE` at the same time: the second waits for
/// the first. It ended in an error, for a row the client never wrote.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_second_session_waits_for_the_first_ones_import() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE src (id BIGINT NOT NULL) USING column_only").await;
    ok(&db, &mut s, "INSERT INTO src SELECT i FROM generate_series(1, 5) i").await;
    ok(&db, &mut s, "EXPORT CRDB FROM src INTO pieces").await;
    for (t, using) in [("r", ""), ("c", " USING columnar"), ("o", " USING column_only")] {
        for (end, second) in [("COMMIT", "IMPORT 0"), ("ROLLBACK", "IMPORT 5")] {
            let t = format!("{t}_{}", end.to_ascii_lowercase());
            ok(&db, &mut s, &format!("CREATE TABLE {t} (id BIGINT NOT NULL){using}")).await;
            let import = format!("IMPORT CRDB INTO {t} FROM pieces ONCE");
            ok(&db, &mut s, "BEGIN").await;
            assert_eq!(tag(&db, &mut s, &import).await, "IMPORT 5");
            let waiter = tokio::spawn({
                let (db, import) = (db.clone(), import.clone());
                async move {
                    let mut other = session(&db);
                    tag(&db, &mut other, &import).await
                }
            });
            tokio::time::sleep(std::time::Duration::from_millis(300)).await;
            assert!(!waiter.is_finished(), "{t}: the second import did not wait");
            ok(&db, &mut s, end).await;
            let got = tokio::time::timeout(std::time::Duration::from_secs(60), waiter).await.expect("the second import hangs").unwrap();
            assert_eq!(got, second, "{t}");
            assert_eq!(one(&db, &mut s, &format!("SELECT count(*) FROM {t}")).await, "5", "{t}");
        }
    }
}

/// A file taken without `ONCE` was not on the list: a client that asked
/// with it the next time had the rows twice.
#[tokio::test(flavor = "multi_thread")]
async fn once_knows_a_file_that_was_taken_without_it() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE src (id BIGINT NOT NULL) USING column_only",
        "INSERT INTO src SELECT i FROM generate_series(1, 5) i",
        "EXPORT CRDB FROM src INTO pieces",
        "CREATE TABLE t (id BIGINT NOT NULL)",
        "CREATE TABLE other (id BIGINT NOT NULL)",
        // One that was undone was not taken.
        "BEGIN",
        "IMPORT CRDB INTO t FROM pieces",
        "ROLLBACK",
    ] {
        ok(&db, &mut s, sql).await;
    }
    let import = "IMPORT CRDB INTO t FROM pieces";
    // Two without it are two copies, as they were.
    for _ in 0..2 {
        assert_eq!(tag(&db, &mut s, import).await, "IMPORT 5");
    }
    assert_eq!(tag(&db, &mut s, &format!("{import} ONCE")).await, "IMPORT 0");
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM t").await, "10");
    // Its memory is the table's, and goes where its name does.
    assert_eq!(tag(&db, &mut s, "IMPORT CRDB INTO other FROM pieces ONCE").await, "IMPORT 5");
    ok(&db, &mut s, "ALTER TABLE t RENAME TO renamed").await;
    assert_eq!(tag(&db, &mut s, "IMPORT CRDB INTO renamed FROM pieces ONCE").await, "IMPORT 0");
    ok(&db, &mut s, "DROP TABLE renamed").await;
    ok(&db, &mut s, "CREATE TABLE renamed (id BIGINT NOT NULL)").await;
    assert_eq!(tag(&db, &mut s, "IMPORT CRDB INTO renamed FROM pieces ONCE").await, "IMPORT 5");
    // An `ONCE` whose file is refused takes nothing, and is not remembered.
    ok(&db, &mut s, "CREATE TABLE narrow (id BIGINT NOT NULL, need INT NOT NULL)").await;
    assert!(failed(&db, &mut s, "IMPORT CRDB INTO narrow FROM pieces ONCE").await.contains("23502"));
    assert_eq!(tag(&db, &mut s, "IMPORT CRDB INTO narrow FROM pieces ONCE SET (need = 1)").await, "IMPORT 5");
}
