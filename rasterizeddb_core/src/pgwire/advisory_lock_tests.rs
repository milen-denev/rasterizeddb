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

/// A call's answer cast to another type, as clients that cannot read a `void`
/// write it: the lock is taken, and what is cast is the call's own answer.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_calls_answer_may_be_cast() {
    let db = db().await;
    let (mut a, mut b) = (session(&db), session(&db));
    ok(&db, &mut a, "BEGIN").await;
    for (key, cast) in [(7_310_201, "::text"), (7_310_202, "::varchar"), (7_310_203, "::text AS l"), (7_310_204, "::character varying(5)")] {
        assert_eq!(cell(&db, &mut a, &format!("SELECT pg_advisory_xact_lock({key}){cast}")).await, "", "{cast}");
        assert!(!free(&db, key).await, "{cast}");
    }
    assert_eq!(cell(&db, &mut a, "SELECT CAST(pg_advisory_xact_lock(7310, 205) AS text)").await, "");
    assert_eq!(cell(&db, &mut b, "SELECT pg_try_advisory_lock(7310, 205)").await, "f");
    ok(&db, &mut a, "COMMIT").await;
    assert!(free(&db, 7_310_201).await && free(&db, 7_310_204).await);

    // Held by another session: the answer is no, whatever it is cast to.
    ok(&db, &mut a, "SELECT pg_advisory_lock_shared(7310211)::text").await;
    for (made, no, yes) in [
        ("::text", "false", "true"),
        ("::varchar(2)", "fa", "tr"),
        ("::int", "0", "1"),
        ("::int::text", "0", "1"),
        ("::boolean", "f", "t"),
        ("::bool::text", "false", "true"),
        (" = true", "f", "t"),
        ("=false", "t", "f"),
    ] {
        let sql = format!("SELECT pg_try_advisory_xact_lock(7310211){made}");
        assert_eq!(cell(&db, &mut b, &sql).await, no, "{made}, held");
        assert_eq!(cell(&db, &mut a, &sql).await, yes, "{made}, its own");
        assert_eq!(cell(&db, &mut b, &sql).await, no, "{made}, held, again");
    }
    assert_eq!(
        pg_rows(&db, &mut b, "SELECT pg_try_advisory_lock(7310211)::text, pg_try_advisory_lock(7310212)::int AS n").await,
        vec![vec![Some("false".to_string()), Some("1".to_string())]]
    );
    assert!(!free(&db, 7_310_212).await);
    assert_eq!(cell(&db, &mut b, "SELECT pg_advisory_unlock(7310211)::text").await, "false");
    assert_eq!(cell(&db, &mut b, "SELECT pg_advisory_unlock(7310212)::text").await, "true");
    assert!(free(&db, 7_310_212).await);
    assert_eq!(cell(&db, &mut a, "SELECT pg_advisory_unlock_all()::text").await, "");
    assert!(free(&db, 7_310_211).await);
    for null in ["pg_try_advisory_lock(NULL)::text", "pg_advisory_lock(NULL)::text", "pg_try_advisory_lock(NULL)::int"] {
        assert_eq!(cell(&db, &mut a, &format!("SELECT {null}")).await, "NULL", "{null}");
    }

    // One per row, and a key that is computed.
    ok(&db, &mut b, "SELECT pg_advisory_lock(7310222)").await;
    let rows = pg_rows(&db, &mut a, "SELECT pg_try_advisory_lock(k)::text FROM unnest(ARRAY[7310221, 7310222]::bigint[]) AS v(k)").await;
    assert_eq!(rows, vec![vec![Some("true".to_string())], vec![Some("false".to_string())]]);
    assert_eq!(cell(&db, &mut a, "SELECT pg_try_advisory_lock(abs(-7310223))::int").await, "1");
    assert!(!free(&db, 7_310_223).await);

    // No such cast: refused before the lock, of every call in the list.
    for (sql, why) in [
        ("SELECT pg_advisory_lock(7310231)::int", "cannot cast type void to integer"),
        ("SELECT pg_try_advisory_lock(7310231)::bigint", "cannot cast type boolean to bigint"),
        ("SELECT pg_try_advisory_lock(7310231)::int::bigint::bool", "cannot cast type bigint to boolean"),
        ("SELECT pg_try_advisory_lock(7310231), pg_advisory_lock(7310232)::boolean", "cannot cast type void to boolean"),
    ] {
        let e = send(&db, &mut a, sql).await.expect_err(sql);
        assert!(e.contains("42846") && e.contains(why), "{sql}: {e}");
        assert!(free(&db, 7_310_231).await && free(&db, 7_310_232).await, "{sql}");
    }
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

/// `COMMIT PREPARED` and `ROLLBACK PREPARED` are for the role that prepared
/// the transaction and for a superuser; one of a server that did not keep the
/// role is a superuser's.
#[cfg(feature = "sharding_2pc")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_prepared_transaction_is_ended_by_its_own_role() {
    use super::roles_tests::{act_as, refused, roles};
    let dir = tempfile::tempdir().unwrap();
    let _ = crate::MAX_PERMITS_THREADS.set(4);
    let _ = crate::BATCH_SIZE.set(512);
    let db = Arc::new(Database::new_named(&dir.path().to_string_lossy(), false, "role2pc").await);
    let mut s = session(&db);
    roles(&db, &mut s, &["ada", "bob"]).await;
    ok(&db, &mut s, "CREATE TABLE a (id INT PRIMARY KEY, v INT)").await;
    ok(&db, &mut s, "GRANT INSERT ON a TO ada").await;
    act_as(&mut s, Some("ada"));
    for (id, gid) in [(1, "mine"), (2, "admins"), (4, "old")] {
        for sql in ["BEGIN".to_string(), format!("INSERT INTO a VALUES ({id}, {id})"), format!("PREPARE TRANSACTION '{gid}'")] {
            ok(&db, &mut s, &sql).await;
        }
    }
    act_as(&mut s, Some("bob"));
    for outcome in ["COMMIT", "ROLLBACK"] {
        let e = refused(&db, &mut s, &format!("{outcome} PREPARED 'mine'")).await;
        assert!(e.contains("42501"), "{outcome}: {e}");
        let e = refused(&db, &mut s, &format!("{outcome} PREPARED 'none'")).await;
        assert!(e.contains("42704"), "{outcome}: {e}");
    }
    act_as(&mut s, Some("ada"));
    ok(&db, &mut s, "COMMIT PREPARED 'mine'").await;
    act_as(&mut s, None);
    ok(&db, &mut s, "COMMIT PREPARED 'admins'").await;
    // As 1.2.9 leaves one: its line in `rdb_prepared` alone.
    std::fs::remove_file(dir.path().join("rdb_prepared_by")).unwrap();
    act_as(&mut s, Some("ada"));
    let e = refused(&db, &mut s, "ROLLBACK PREPARED 'old'").await;
    assert!(e.contains("42501"), "{e}");
    act_as(&mut s, None);
    ok(&db, &mut s, "ROLLBACK PREPARED 'old'").await;
    assert_eq!(cell(&db, &mut s, "SELECT count(*) || '|' || sum(v) FROM a").await, "2|3");
    drop(s);
    drop(db);
    crate::core::wal::remove_for(&dir.path().to_string_lossy());
}

/// A block that dropped a column, or changed a type so that values are lost,
/// is not prepared: a ROLLBACK PREPARED has nothing to put them back from.
/// Other DDL is, as is what a savepoint undid or a table the block made.
#[cfg(feature = "sharding_2pc")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_block_whose_values_could_not_come_back_is_not_prepared() {
    let dir = tempfile::tempdir().unwrap();
    let _ = crate::MAX_PERMITS_THREADS.set(4);
    let _ = crate::BATCH_SIZE.set(512);
    let db = Arc::new(Database::new_named(&dir.path().to_string_lossy(), false, "ddl2pc").await);
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE d (id INT PRIMARY KEY, a TEXT, b NUMERIC(10,3), n INT DEFAULT 1, CONSTRAINT pos CHECK (id > 0))").await;
    ok(&db, &mut s, "INSERT INTO d VALUES (1, 'kept', 7.125, 5)").await;
    let row = "SELECT a || '|' || b || '|' || n FROM d WHERE id = 1";
    for sqls in [
        &["ALTER TABLE d DROP COLUMN a"][..],
        &["ALTER TABLE d DROP a"],
        &["alter  table\n d drop column a"],
        &["ALTER TABLE d DROP COLUMN IF EXISTS a"],
        &["ALTER TABLE d ADD COLUMN z INT, DROP COLUMN a"],
        &["ALTER TABLE d ALTER COLUMN a TYPE INT USING length(a)"],
        &["ALTER TABLE d ALTER COLUMN b SET DATA TYPE INT"],
        &["ALTER TABLE d ALTER COLUMN b TYPE NUMERIC(10,1)"],
        // What follows does not hide it.
        &["ALTER TABLE d DROP COLUMN a", "ALTER TABLE d RENAME TO e", "SAVEPOINT p", "ALTER TABLE e ADD COLUMN y INT", "ROLLBACK TO p"],
    ] {
        ok(&db, &mut s, "BEGIN").await;
        for sql in sqls {
            ok(&db, &mut s, sql).await;
        }
        let e = send(&db, &mut s, "PREPARE TRANSACTION 'g'").await.expect_err(sqls[0]);
        assert!(e.contains("0A000"), "{}: {e}", sqls[0]);
        ok(&db, &mut s, "ROLLBACK").await;
        assert_eq!(cell(&db, &mut s, row).await, "kept|7.125|5", "{}", sqls[0]);
    }
    for sqls in [
        &["ALTER TABLE d ADD COLUMN x INT"][..],
        &["ALTER TABLE d DROP COLUMN IF EXISTS nosuch"],
        &["ALTER TABLE d ALTER COLUMN n DROP DEFAULT"],
        &["ALTER TABLE d DROP CONSTRAINT pos"],
        &["ALTER TABLE d ALTER COLUMN n TYPE BIGINT"],
        &["ALTER TABLE d ALTER COLUMN b TYPE NUMERIC(12,3)"],
        &["ALTER TABLE d ALTER COLUMN a TYPE VARCHAR(40)"],
        &["SAVEPOINT p", "ALTER TABLE d DROP COLUMN a", "ROLLBACK TO p"],
        &["CREATE TABLE made (id INT PRIMARY KEY, a TEXT)", "ALTER TABLE made DROP COLUMN a"],
    ] {
        ok(&db, &mut s, "BEGIN").await;
        ok(&db, &mut s, "UPDATE d SET a = 'undone' WHERE id = 1").await;
        for sql in sqls {
            ok(&db, &mut s, sql).await;
        }
        ok(&db, &mut s, "PREPARE TRANSACTION 'g'").await;
        ok(&db, &mut s, "ROLLBACK PREPARED 'g'").await;
        assert_eq!(cell(&db, &mut s, row).await, "kept|7.125|5", "{}", sqls[0]);
    }
    // The change itself runs in a block that is committed.
    for sql in ["BEGIN", "ALTER TABLE d DROP COLUMN a", "COMMIT"] {
        ok(&db, &mut s, sql).await;
    }
    drop(s);
    drop(db);
    crate::core::wal::remove_for(&dir.path().to_string_lossy());
}

/// The role of a prepared transaction follows `ALTER ROLE … RENAME` and
/// `DROP ROLE`, in a block once it commits.
#[cfg(feature = "sharding_2pc")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_prepared_transaction_follows_its_role() {
    use super::roles_tests::{act_as, refused, roles};
    let dir = tempfile::tempdir().unwrap();
    let _ = crate::MAX_PERMITS_THREADS.set(4);
    let _ = crate::BATCH_SIZE.set(512);
    let db = Arc::new(Database::new_named(&dir.path().to_string_lossy(), false, "role2pcname").await);
    let mut s = session(&db);
    roles(&db, &mut s, &["ada", "bob"]).await;
    ok(&db, &mut s, "CREATE TABLE a (id INT PRIMARY KEY)").await;
    ok(&db, &mut s, "GRANT INSERT ON a TO ada, bob").await;
    for (id, role, gid) in [(1, "ada", "one"), (2, "ada", "two"), (3, "ada", "three"), (4, "bob", "four")] {
        act_as(&mut s, Some(role));
        for sql in ["BEGIN".to_string(), format!("INSERT INTO a VALUES ({id})"), format!("PREPARE TRANSACTION '{gid}'")] {
            ok(&db, &mut s, &sql).await;
        }
    }
    // Each step, then the role `one`, `two` and `three` are of by it.
    let steps: [(&[&str], &str, &str); 4] = [
        (&["BEGIN", "ALTER ROLE ada RENAME TO eve", "ROLLBACK"], "ada", ""),
        (&["ALTER ROLE ada RENAME TO eve", "CREATE ROLE ada LOGIN"], "eve", "one"),
        (&["BEGIN", "ALTER ROLE eve RENAME TO kim", "COMMIT", "CREATE ROLE eve LOGIN"], "kim", "two"),
        (&["BEGIN", "SAVEPOINT p", "ALTER ROLE kim RENAME TO lee", "ROLLBACK TO p", "COMMIT"], "kim", "three"),
    ];
    for (sqls, role, ended) in steps {
        act_as(&mut s, None);
        for sql in sqls {
            ok(&db, &mut s, sql).await;
        }
        for other in ["ada", "eve", "lee", "bob"].into_iter().filter(|o| *o != role) {
            act_as(&mut s, Some(other));
            let e = refused(&db, &mut s, "COMMIT PREPARED 'three'").await;
            assert!(e.contains("42501"), "{sqls:?} {other}: {e}");
        }
        if !ended.is_empty() {
            act_as(&mut s, Some(role));
            ok(&db, &mut s, &format!("COMMIT PREPARED '{ended}'")).await;
        }
    }
    act_as(&mut s, None);
    for sql in ["REVOKE INSERT ON a FROM bob", "DROP ROLE bob", "CREATE ROLE bob LOGIN"] {
        ok(&db, &mut s, sql).await;
    }
    act_as(&mut s, Some("bob"));
    let e = refused(&db, &mut s, "ROLLBACK PREPARED 'four'").await;
    assert!(e.contains("42501"), "{e}");
    act_as(&mut s, None);
    ok(&db, &mut s, "ROLLBACK PREPARED 'four'").await;
    assert_eq!(cell(&db, &mut s, "SELECT count(*) FROM a").await, "3");
    drop(s);
    drop(db);
    crate::core::wal::remove_for(&dir.path().to_string_lossy());
}
