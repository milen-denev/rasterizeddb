//! What a prepared transaction keeps until it is committed or rolled back,
//! in this run of the server and in the next: its rows, what its savepoints
//! wrote, and its locks.

use super::correlated_subquery_tests::pg_rows;
use super::owner_tests::{Session, ok, send, session};
use super::*;

async fn opened(dir: &std::path::Path, name: &str) -> Arc<Database> {
    crate::replication::test_support::init_globals();
    Arc::new(Database::new_named(&dir.to_string_lossy(), false, name).await)
}

async fn sums(db: &Arc<Database>, s: &mut Session, table: &str) -> String {
    let rows = pg_rows(db, s, &format!("SELECT count(*), sum(v) FROM {table}")).await;
    rows[0].iter().map(|c| c.clone().unwrap_or_default()).collect::<Vec<_>>().join("|")
}

/// `ALTER TABLE` waits for the prepared transaction, and so does whoever
/// wants the row it locked. A writer of other rows does not.
async fn locked(db: &Arc<Database>, tables: &[&str], when: &str) {
    let mut s = session(db);
    ok(db, &mut s, "SET lock_timeout = '200ms'").await;
    for table in tables {
        let e = send(db, &mut s, &format!("ALTER TABLE {table} ADD COLUMN x INT")).await.expect_err(table);
        assert!(e.contains("55P03"), "{when}: {table}: {e}");
        ok(db, &mut s, "BEGIN").await;
        ok(db, &mut s, &format!("INSERT INTO {table} VALUES (500, 0)")).await;
        ok(db, &mut s, "ROLLBACK").await;
    }
    let e = send(db, &mut s, "SELECT v FROM h WHERE id = 50 FOR UPDATE NOWAIT").await.expect_err("the row is locked");
    assert!(e.contains("55P03"), "{when}: {e}");
    ok(db, &mut s, "SELECT v FROM h WHERE id = 51 FOR UPDATE NOWAIT").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_prepared_transaction_keeps_its_savepoints_and_locks_across_a_restart() {
    #[cfg(feature = "columnar")]
    let tables: &[&str] = &["h", "c"];
    #[cfg(not(feature = "columnar"))]
    let tables: &[&str] = &["h"];
    for (outcome, h, c) in [("COMMIT", "96|4946", "96|4936"), ("ROLLBACK", "100|5050", "100|5050")] {
        let dir = tempfile::tempdir().unwrap();
        let name = format!("prepared_{}", outcome.to_ascii_lowercase());
        let db = opened(dir.path(), &name).await;
        let mut s = session(&db);
        ok(&db, &mut s, "CREATE TABLE h (id INT PRIMARY KEY, v INT)").await;
        #[cfg(feature = "columnar")]
        ok(&db, &mut s, "CREATE TABLE c (id INT, v INT) USING column_only").await;
        for table in tables {
            ok(&db, &mut s, &format!("INSERT INTO {table} SELECT i, i FROM generate_series(1, 100) i")).await;
        }
        ok(&db, &mut s, "BEGIN").await;
        for table in tables {
            for sql in [
                format!("INSERT INTO {table} VALUES (101, 1)"),
                "SAVEPOINT a".to_string(),
                format!("DELETE FROM {table} WHERE id BETWEEN 11 AND 20"),
                "ROLLBACK TO SAVEPOINT a".to_string(),
                "SAVEPOINT b".to_string(),
                format!("DELETE FROM {table} WHERE id BETWEEN 21 AND 25"),
                "RELEASE SAVEPOINT b".to_string(),
            ] {
                ok(&db, &mut s, &sql).await;
            }
        }
        ok(&db, &mut s, "UPDATE h SET v = v + 1 WHERE id <= 10").await;
        ok(&db, &mut s, "SELECT v FROM h WHERE id = 50 FOR UPDATE").await;
        ok(&db, &mut s, "PREPARE TRANSACTION 'p'").await;
        for table in tables {
            assert_eq!(sums(&db, &mut s, table).await, "100|5050", "{table}: not yet");
        }
        locked(&db, tables, "before the restart").await;

        drop(s);
        drop(db);
        crate::core::wal::remove_for(&dir.path().to_string_lossy());
        let db = opened(dir.path(), &name).await;
        let mut s = session(&db);
        for table in tables {
            assert_eq!(sums(&db, &mut s, table).await, "100|5050", "{table}: not yet, after the restart");
        }
        locked(&db, tables, "after the restart").await;
        ok(&db, &mut s, &format!("{outcome} PREPARED 'p'")).await;
        for (table, want) in tables.iter().zip([h, c]) {
            assert_eq!(sums(&db, &mut s, table).await, want, "{outcome}: {table}");
        }
        // Its locks are gone with it.
        ok(&db, &mut s, "SET lock_timeout = '2s'").await;
        ok(&db, &mut s, "SELECT v FROM h WHERE id = 50 FOR UPDATE NOWAIT").await;
        for table in tables {
            ok(&db, &mut s, &format!("ALTER TABLE {table} ADD COLUMN x INT")).await;
        }

        drop(s);
        drop(db);
        crate::core::wal::remove_for(&dir.path().to_string_lossy());
        let db = opened(dir.path(), &name).await;
        let mut s = session(&db);
        for (table, want) in tables.iter().zip([h, c]) {
            assert_eq!(sums(&db, &mut s, table).await, want, "{outcome}, and a restart: {table}");
        }
        drop(s);
        drop(db);
        crate::core::wal::remove_for(&dir.path().to_string_lossy());
    }
}

/// A server that stopped after the outcome was recorded prepared, and before
/// the global id was: nobody could name the transaction, so it is rolled back
/// and holds nothing.
#[tokio::test(flavor = "multi_thread")]
async fn a_transaction_no_global_id_names_is_rolled_back_at_the_next_start() {
    let dir = tempfile::tempdir().unwrap();
    let db = opened(dir.path(), "prepared_unnamed").await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE h (id INT PRIMARY KEY, v INT)").await;
    ok(&db, &mut s, "INSERT INTO h SELECT i, i FROM generate_series(1, 100) i").await;
    ok(&db, &mut s, "BEGIN").await;
    ok(&db, &mut s, "DELETE FROM h WHERE id <= 10").await;
    ok(&db, &mut s, "PREPARE TRANSACTION 'p'").await;
    drop(s);
    drop(db);
    crate::core::wal::remove_for(&dir.path().to_string_lossy());
    std::fs::remove_file(dir.path().join("rdb_prepared")).unwrap();
    let db = opened(dir.path(), "prepared_unnamed").await;
    let mut s = session(&db);
    ok(&db, &mut s, "SET lock_timeout = '2s'").await;
    assert_eq!(sums(&db, &mut s, "h").await, "100|5050");
    assert_eq!(ok(&db, &mut s, "DELETE FROM h WHERE id <= 10 RETURNING id").await, 10);
    ok(&db, &mut s, "ALTER TABLE h ADD COLUMN x INT").await;
    drop(s);
    drop(db);
    crate::core::wal::remove_for(&dir.path().to_string_lossy());
}

/// A key put off to the block's end is asked when it is prepared, as in
/// PostgreSQL: there is no asking it at `COMMIT PREPARED`.
#[tokio::test(flavor = "multi_thread")]
async fn a_deferred_key_is_asked_when_the_block_is_prepared() {
    let dir = tempfile::tempdir().unwrap();
    let db = opened(dir.path(), "prepared_deferred").await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE p (id INT PRIMARY KEY)",
        "CREATE TABLE c (v INT CONSTRAINT c_fk REFERENCES p (id) DEFERRABLE INITIALLY DEFERRED)",
        "BEGIN",
        "INSERT INTO c VALUES (1)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    let e = send(&db, &mut s, "PREPARE TRANSACTION 'g'").await.expect_err("no such parent");
    assert!(e.contains("23503") && e.contains("Key (v)=(1) is not present in table \"p\"."), "{e}");
    assert!(s.state.transaction.is_none());
    let e = send(&db, &mut s, "COMMIT PREPARED 'g'").await.expect_err("nothing was prepared");
    assert!(e.contains("42704"), "{e}");
    assert_eq!(sums(&db, &mut s, "c").await, "0|");
    // With its parent there it is prepared, and committed.
    for sql in ["BEGIN", "INSERT INTO c VALUES (1)", "INSERT INTO p VALUES (1)", "PREPARE TRANSACTION 'g'", "COMMIT PREPARED 'g'"] {
        ok(&db, &mut s, sql).await;
    }
    assert_eq!(sums(&db, &mut s, "c").await, "1|1");
}

/// A serializable block that others read and wrote around is refused when it
/// is prepared, as it is at a `COMMIT`: `COMMIT PREPARED` asks nothing.
#[tokio::test(flavor = "multi_thread")]
async fn a_serializable_block_is_asked_when_it_is_prepared() {
    let dir = tempfile::tempdir().unwrap();
    let db = opened(dir.path(), "prepared_serializable").await;
    let (mut a, mut reader, mut writer) = (session(&db), session(&db), session(&db));
    for sql in ["CREATE TABLE x (v INT)", "CREATE TABLE y (v INT)", "INSERT INTO x VALUES (1)", "INSERT INTO y VALUES (1)"] {
        ok(&db, &mut a, sql).await;
    }
    const BEGIN: &str = "BEGIN ISOLATION LEVEL SERIALIZABLE";
    for s in [&mut a, &mut reader, &mut writer] {
        ok(&db, s, BEGIN).await;
    }
    // It reads what one of them writes after, and writes what the other reads
    // as it was before.
    ok(&db, &mut a, "SELECT v FROM x").await;
    ok(&db, &mut a, "UPDATE y SET v = 2").await;
    ok(&db, &mut writer, "UPDATE x SET v = 2").await;
    ok(&db, &mut writer, "COMMIT").await;
    ok(&db, &mut reader, "SELECT v FROM y").await;
    let e = send(&db, &mut a, "PREPARE TRANSACTION 'g'").await.expect_err("a pivot");
    assert!(e.contains("40001"), "{e}");
    assert!(a.state.transaction.is_none());
    ok(&db, &mut reader, "ROLLBACK").await;
    assert_eq!(sums(&db, &mut a, "y").await, "1|1");
    // Alone it is prepared and committed, and nothing of it is left recorded.
    for sql in [BEGIN, "SELECT v FROM x", "UPDATE y SET v = 3", "PREPARE TRANSACTION 'g'", "COMMIT PREPARED 'g'"] {
        ok(&db, &mut a, sql).await;
    }
    assert_eq!(sums(&db, &mut a, "y").await, "1|3");
    assert_eq!(db.transactions.ssi.recorded(), 0);
}

/// `COMMIT PREPARED` and `ROLLBACK PREPARED` are for the role that prepared
/// the transaction and for a superuser, after a restart too; one of a server
/// that did not keep the role is a superuser's.
#[tokio::test(flavor = "multi_thread")]
async fn a_prepared_transaction_is_ended_by_its_own_role() {
    use super::roles_tests::{act_as, refused, roles};
    let dir = tempfile::tempdir().unwrap();
    let db = opened(dir.path(), "prepared_role").await;
    let mut s = session(&db);
    roles(&db, &mut s, &["ada", "bob"]).await;
    ok(&db, &mut s, "CREATE TABLE a (id INT PRIMARY KEY, v INT)").await;
    ok(&db, &mut s, "GRANT INSERT ON a TO ada").await;
    act_as(&mut s, Some("ada"));
    for (id, gid) in [(1, "mine"), (2, "kept"), (4, "admins")] {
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

    drop(s);
    drop(db);
    crate::core::wal::remove_for(&dir.path().to_string_lossy());
    let db = opened(dir.path(), "prepared_role").await;
    let mut s = session(&db);
    act_as(&mut s, Some("bob"));
    let e = refused(&db, &mut s, "ROLLBACK PREPARED 'kept'").await;
    assert!(e.contains("42501"), "{e}");
    act_as(&mut s, Some("ada"));
    ok(&db, &mut s, "COMMIT PREPARED 'kept'").await;
    act_as(&mut s, None);
    ok(&db, &mut s, "COMMIT PREPARED 'admins'").await;
    assert_eq!(sums(&db, &mut s, "a").await, "3|7");

    let tx = db.transactions.begin();
    db.prepare_transaction(tx, "old", || Ok(())).unwrap();
    act_as(&mut s, Some("ada"));
    let e = refused(&db, &mut s, "ROLLBACK PREPARED 'old'").await;
    assert!(e.contains("42501"), "{e}");
    act_as(&mut s, None);
    ok(&db, &mut s, "ROLLBACK PREPARED 'old'").await;
}

/// The role of a prepared transaction follows `ALTER ROLE … RENAME` and
/// `DROP ROLE`, in a block once it commits.
#[tokio::test(flavor = "multi_thread")]
async fn a_prepared_transaction_follows_its_role() {
    use super::roles_tests::{act_as, refused, roles};
    let dir = tempfile::tempdir().unwrap();
    let db = opened(dir.path(), "prepared_role_name").await;
    let mut s = session(&db);
    roles(&db, &mut s, &["ada", "bob"]).await;
    ok(&db, &mut s, "CREATE TABLE a (id INT PRIMARY KEY, v INT)").await;
    ok(&db, &mut s, "GRANT INSERT ON a TO ada, bob").await;
    for (id, role, gid) in [(1, "ada", "one"), (2, "ada", "two"), (3, "ada", "three"), (4, "bob", "four")] {
        act_as(&mut s, Some(role));
        for sql in ["BEGIN".to_string(), format!("INSERT INTO a VALUES ({id}, {id})"), format!("PREPARE TRANSACTION '{gid}'")] {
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
    assert_eq!(sums(&db, &mut s, "a").await, "3|6");
}
