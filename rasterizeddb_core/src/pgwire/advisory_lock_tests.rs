//! Advisory locks held and waited for as PostgreSQL's are: to the end of the
//! transaction that took them (a block, a whole autocommit statement, a
//! prepared transaction), let go with an aborted block or savepoint, and a
//! wait for one ended by a deadlock, a timeout or the lock itself.
//!
//! Driven through `execute_recorded` as `owner_tests` is. The locks are the
//! process's, so each test has keys of its own.

use std::time::Duration;

use super::correlated_subquery_tests::pg_rows;
use super::owner_tests::{Session, ok, send, session};
use super::*;

/// Far past what any of these waits lasts when it ends as it should.
const BOUND: Duration = Duration::from_secs(20);

async fn db() -> Arc<Database> {
    crate::replication::test_support::in_memory_database().await
}

/// `t` with rows 1 and 2, `n` 0.
async fn counters(db: &Arc<Database>) {
    let mut s = session(db);
    ok(db, &mut s, "CREATE TABLE t (id INT PRIMARY KEY, n BIGINT)").await;
    ok(db, &mut s, "INSERT INTO t (id, n) VALUES (1, 0), (2, 0)").await;
}

async fn cell(db: &Arc<Database>, s: &mut Session, sql: &str) -> String {
    pg_rows(db, s, sql).await[0][0].clone().unwrap_or_else(|| "NULL".to_string())
}

/// Whether another session could take `key` now (it does not keep it).
async fn free(db: &Arc<Database>, key: i64) -> bool {
    let mut other = session(db);
    cell(db, &mut other, &format!("SELECT pg_try_advisory_xact_lock({key})")).await == "t"
}

/// Runs `sql` in a task of its own, giving the session back with its answer.
fn start(db: &Arc<Database>, mut s: Session, sql: &str) -> tokio::task::JoinHandle<(Session, Result<usize, String>)> {
    let (db, sql) = (db.clone(), sql.to_string());
    tokio::spawn(async move {
        let answer = send(&db, &mut s, &sql).await;
        (s, answer)
    })
}

/// Ends two waits that cross: one fails with 40P01, the other goes on. Both
/// blocks are then rolled back.
async fn one_victim(
    db: &Arc<Database>,
    what: &str,
    a: tokio::task::JoinHandle<(Session, Result<usize, String>)>,
    b: tokio::task::JoinHandle<(Session, Result<usize, String>)>,
) {
    let (mut a, mut b) = tokio::time::timeout(BOUND, async { (a.await.unwrap(), b.await.unwrap()) })
        .await
        .unwrap_or_else(|_| panic!("{what}: the crossed wait never ended"));
    let failed: Vec<&String> = [&a.1, &b.1].into_iter().filter_map(|r| r.as_ref().err()).collect();
    assert_eq!(failed.len(), 1, "{what}: {:?} {:?}", a.1, b.1);
    assert!(failed[0].contains("40P01") && failed[0].contains("deadlock detected"), "{what}: {}", failed[0]);
    ok(db, &mut a.0, "ROLLBACK").await;
    ok(db, &mut b.0, "ROLLBACK").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_wait_crossed_with_a_row_lock_or_another_key_is_a_deadlock() {
    let db = db().await;
    counters(&db).await;
    for (what, key, wait) in [
        ("a row read for update", 7_310_001, "SELECT id FROM t WHERE id = 1 FOR UPDATE"),
        ("a row written", 7_310_002, "UPDATE t SET n = n + 1 WHERE id = 1"),
    ] {
        let (mut a, mut b) = (session(&db), session(&db));
        ok(&db, &mut a, "BEGIN").await;
        ok(&db, &mut a, "UPDATE t SET n = n + 1 WHERE id = 1").await;
        ok(&db, &mut b, "BEGIN").await;
        ok(&db, &mut b, &format!("SELECT pg_advisory_xact_lock({key})")).await;
        let a = start(&db, a, &format!("SELECT pg_advisory_xact_lock({key})"));
        let b = start(&db, b, wait);
        one_victim(&db, what, a, b).await;
    }
    // Two keys in opposite order.
    let (mut a, mut b) = (session(&db), session(&db));
    for (s, key) in [(&mut a, 7_310_003), (&mut b, 7_310_004)] {
        ok(&db, s, "BEGIN").await;
        ok(&db, s, &format!("SELECT pg_advisory_xact_lock({key})")).await;
    }
    let a = start(&db, a, "SELECT pg_advisory_xact_lock(7310004)");
    let b = start(&db, b, "SELECT pg_advisory_xact_lock(7310003)");
    one_victim(&db, "two keys", a, b).await;
}

/// Session-level locks outlive the statements that took them: the cycle is
/// between what the two sessions run now. The victim keeps its session lock,
/// so the other waits on until it is unlocked.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn session_level_locks_taken_in_opposite_order_are_a_deadlock() {
    let db = db().await;
    let (mut a, mut b) = (session(&db), session(&db));
    ok(&db, &mut a, "SELECT pg_advisory_lock(7310011)").await;
    ok(&db, &mut b, "SELECT pg_advisory_lock(7310012)").await;
    let mut a = start(&db, a, "SELECT pg_advisory_lock(7310012)");
    let mut b = start(&db, b, "SELECT pg_advisory_lock(7310011)");
    let (victim, other) = tokio::time::timeout(BOUND, async {
        tokio::select! {
            r = &mut a => (r.unwrap(), b),
            r = &mut b => (r.unwrap(), a),
        }
    })
    .await
    .expect("the crossed wait never ended");
    let (mut s, answer) = victim;
    let e = answer.expect_err("the first to end is the victim");
    assert!(e.contains("40P01"), "{e}");
    ok(&db, &mut s, "SELECT pg_advisory_unlock_all()").await;
    let (_, answer) = tokio::time::timeout(BOUND, other).await.expect("never woken").unwrap();
    answer.expect("the lock let go is taken");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_wait_ends_at_lock_timeout_and_at_statement_timeout() {
    let db = db().await;
    let mut a = session(&db);
    ok(&db, &mut a, "SELECT pg_advisory_lock(7310021)").await;
    for (setting, code) in [("lock_timeout", "55P03"), ("statement_timeout", "57014")] {
        let mut b = session(&db);
        ok(&db, &mut b, &format!("SET {setting} = 200")).await;
        for sql in [
            "SELECT pg_advisory_lock(7310021)",
            "SELECT pg_advisory_xact_lock(k) FROM generate_series(7310020, 7310021) AS v(k)",
        ] {
            let answer = tokio::time::timeout(BOUND, send(&db, &mut b, sql)).await.expect("the wait never ended");
            let e = answer.expect_err(sql);
            assert!(e.contains(code), "{setting}: {sql}: {e}");
        }
        // The row form's first key went with its statement.
        assert!(free(&db, 7_310_020).await, "{setting}");
    }
}

/// `PERFORM pg_advisory_xact_lock` guards the rest of a `DO` block run
/// outside a transaction block, and is let go once it has committed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_autocommit_statement_keeps_its_lock_to_its_commit() {
    let db = db().await;
    counters(&db).await;
    let mut tasks = Vec::new();
    for _ in 0..4 {
        let db = db.clone();
        tasks.push(tokio::spawn(async move {
            let mut s = session(&db);
            for _ in 0..10 {
                ok(
                    &db,
                    &mut s,
                    "DO $$ DECLARE v bigint; BEGIN PERFORM pg_advisory_xact_lock(7310031); \
                     SELECT n INTO v FROM t WHERE id = 1; UPDATE t SET n = v + 1 WHERE id = 1; END $$",
                )
                .await;
            }
        }));
    }
    for t in tasks {
        tokio::time::timeout(BOUND, t).await.expect("a lost wake-up").unwrap();
    }
    let mut s = session(&db);
    assert_eq!(cell(&db, &mut s, "SELECT n FROM t WHERE id = 1").await, "40");
    assert!(free(&db, 7_310_031).await);
    // One statement alone: held while it runs, gone when it is answered.
    ok(&db, &mut s, "SELECT pg_advisory_xact_lock(7310032)").await;
    assert!(free(&db, 7_310_032).await);
    let e = send(&db, &mut s, "DO $$ BEGIN PERFORM pg_advisory_xact_lock(7310032); RAISE EXCEPTION 'no'; END $$").await;
    e.expect_err("raised");
    assert!(free(&db, 7_310_032).await);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_aborted_block_or_savepoint_lets_go_of_its_locks() {
    let db = db().await;
    counters(&db).await;
    let mut a = session(&db);
    ok(&db, &mut a, "BEGIN").await;
    ok(&db, &mut a, "SELECT pg_advisory_xact_lock(7310041)").await;
    send(&db, &mut a, "SELECT 1/0").await.expect_err("division by zero");
    assert!(free(&db, 7_310_041).await, "kept past the error");
    ok(&db, &mut a, "ROLLBACK").await;

    ok(&db, &mut a, "BEGIN").await;
    ok(&db, &mut a, "SELECT pg_advisory_xact_lock(7310041)").await;
    ok(&db, &mut a, "SAVEPOINT s").await;
    ok(&db, &mut a, "SELECT pg_advisory_xact_lock(7310041)").await;
    ok(&db, &mut a, "SELECT pg_advisory_xact_lock(7310042)").await;
    ok(&db, &mut a, "ROLLBACK TO SAVEPOINT s").await;
    assert!(free(&db, 7_310_042).await, "kept past ROLLBACK TO");
    assert!(!free(&db, 7_310_041).await, "taken before the savepoint too");
    // The savepoint stands again: an error under it lets go of what came after.
    ok(&db, &mut a, "SELECT pg_advisory_xact_lock(7310042)").await;
    send(&db, &mut a, "SELECT 1/0").await.expect_err("division by zero");
    assert!(free(&db, 7_310_042).await, "kept past the error");
    assert!(!free(&db, 7_310_041).await, "the block goes on");
    ok(&db, &mut a, "ROLLBACK TO SAVEPOINT s").await;
    // Released, a savepoint's locks are the block's.
    ok(&db, &mut a, "SELECT pg_advisory_xact_lock(7310042)").await;
    ok(&db, &mut a, "RELEASE SAVEPOINT s").await;
    assert!(!free(&db, 7_310_042).await);
    ok(&db, &mut a, "COMMIT").await;
    assert!(free(&db, 7_310_041).await && free(&db, 7_310_042).await);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unlock_all_leaves_the_transactions_own_locks() {
    let db = db().await;
    let mut a = session(&db);
    ok(&db, &mut a, "BEGIN").await;
    ok(&db, &mut a, "SELECT pg_advisory_xact_lock(7310051)").await;
    ok(&db, &mut a, "SELECT pg_advisory_lock(7310051)").await;
    ok(&db, &mut a, "SELECT pg_advisory_lock(7310052)").await;
    ok(&db, &mut a, "SELECT pg_advisory_unlock_all()").await;
    assert!(free(&db, 7_310_052).await);
    assert!(!free(&db, 7_310_051).await, "let go before the commit");
    assert_eq!(cell(&db, &mut a, "SELECT pg_advisory_unlock(7310051)").await, "f");
    ok(&db, &mut a, "COMMIT").await;
    assert!(free(&db, 7_310_051).await);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn commit_and_chain_of_a_failed_block_opens_the_next() {
    let db = db().await;
    counters(&db).await;
    let mut a = session(&db);
    ok(&db, &mut a, "BEGIN").await;
    send(&db, &mut a, "SELECT 1/0").await.expect_err("division by zero");
    ok(&db, &mut a, "COMMIT AND CHAIN").await;
    ok(&db, &mut a, "INSERT INTO t (id, n) VALUES (3, 0)").await;
    ok(&db, &mut a, "SELECT pg_advisory_xact_lock(7310061)").await;
    assert!(!free(&db, 7_310_061).await, "the chained block holds it");
    ok(&db, &mut a, "ROLLBACK").await;
    assert_eq!(cell(&db, &mut a, "SELECT count(*) FROM t").await, "2");
    assert!(free(&db, 7_310_061).await);
}

/// A call beside another select item is not read as the item's label: it is
/// refused, rather than answered with one column and one lock of two.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_call_is_read_whole() {
    let db = db().await;
    let mut a = session(&db);
    ok(&db, &mut a, "CREATE TABLE jobs (id BIGINT PRIMARY KEY)").await;
    ok(&db, &mut a, "INSERT INTO jobs (id) VALUES (7310071), (7310072)").await;
    ok(&db, &mut a, "BEGIN").await;
    let two = send(&db, &mut a, "SELECT pg_advisory_xact_lock(id),pg_advisory_xact_lock(id+100) FROM jobs").await;
    assert!(two.is_err() || !free(&db, 7_310_171).await, "the second lock was dropped");
    ok(&db, &mut a, "ROLLBACK").await;
    for sql in [
        "SELECT pg_try_advisory_lock(id) -- one lock per row from the queue\nFROM jobs",
        "SELECT pg_try_advisory_lock(id) /* from the pool */ FROM jobs",
    ] {
        let rows = pg_rows(&db, &mut a, sql).await;
        assert_eq!(rows, vec![vec![Some("t".to_string())]; 2], "{sql}");
        assert!(!free(&db, 7_310_071).await && !free(&db, 7_310_072).await, "{sql}");
        ok(&db, &mut a, "SELECT pg_advisory_unlock_all()").await;
    }
}

/// Several calls in one select list, and a key bound by `EXECUTE`: each
/// takes its lock.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_call_of_a_select_list_is_made() {
    let db = db().await;
    let mut a = session(&db);
    let row = pg_rows(&db, &mut a, "SELECT pg_advisory_lock(7310091), pg_try_advisory_lock(7310092) AS got, pg_try_advisory_lock(7310000 + 93)").await;
    assert_eq!(row, vec![vec![Some(String::new()), Some("t".to_string()), Some("t".to_string())]]);
    for key in [7_310_091, 7_310_092, 7_310_093] {
        assert!(!free(&db, key).await, "{key}");
    }
    let row = pg_rows(&db, &mut a, "SELECT pg_advisory_unlock(7310091), pg_advisory_unlock(7310092), pg_advisory_unlock(7310093)").await;
    assert_eq!(row, vec![vec![Some("t".to_string()); 3]]);
    assert!(free(&db, 7_310_091).await && free(&db, 7_310_092).await && free(&db, 7_310_093).await);
    ok(&db, &mut a, "PREPARE k(bigint) AS SELECT pg_advisory_lock($1)").await;
    ok(&db, &mut a, "EXECUTE k(7310094)").await;
    assert!(!free(&db, 7_310_094).await);
}

/// A prepared transaction holds its locks until its outcome, whoever gives
/// it, and across a restart.
#[cfg(feature = "sharding_2pc")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_prepared_transaction_holds_its_locks_to_its_outcome() {
    let dir = tempfile::tempdir().unwrap();
    let _ = crate::MAX_PERMITS_THREADS.set(4);
    let _ = crate::BATCH_SIZE.set(512);
    let db = Arc::new(Database::new_named(&dir.path().to_string_lossy(), false, "adv2pc").await);
    counters(&db).await;
    for (outcome, n) in [("COMMIT PREPARED 'g'", "1"), ("ROLLBACK PREPARED 'g'", "1")] {
        let mut a = session(&db);
        ok(&db, &mut a, "BEGIN").await;
        ok(&db, &mut a, "SELECT pg_advisory_xact_lock(7310081)").await;
        ok(&db, &mut a, "UPDATE t SET n = n + 1 WHERE id = 1").await;
        ok(&db, &mut a, "PREPARE TRANSACTION 'g'").await;
        drop(a);
        assert!(!free(&db, 7_310_081).await, "let go at PREPARE");
        advisory::prepared::forget(&db);
        assert!(!free(&db, 7_310_081).await, "let go by a restart");
        let mut b = session(&db);
        ok(&db, &mut b, outcome).await;
        assert!(free(&db, 7_310_081).await, "kept past {outcome}");
        assert_eq!(cell(&db, &mut b, "SELECT n FROM t WHERE id = 1").await, n, "{outcome}");
    }
    // Held at both levels, it cannot be split: refused, and rolled back.
    let mut a = session(&db);
    ok(&db, &mut a, "SELECT pg_advisory_lock(7310081)").await;
    ok(&db, &mut a, "BEGIN").await;
    ok(&db, &mut a, "SELECT pg_advisory_xact_lock(7310081)").await;
    // What the block set is undone with it: a policy may read it.
    ok(&db, &mut a, "SELECT set_config('app.tenant', 'other', false)").await;
    let e = send(&db, &mut a, "PREPARE TRANSACTION 'g'").await.expect_err("both levels");
    assert!(e.contains("55000"), "{e}");
    assert!(a.state.transaction.is_none());
    assert_eq!(cell(&db, &mut a, "SELECT coalesce(current_setting('app.tenant', true), '')").await, "");
    drop(a);
    assert!(free(&db, 7_310_081).await);
    drop(db);
    crate::core::wal::remove_for(&dir.path().to_string_lossy());
}
