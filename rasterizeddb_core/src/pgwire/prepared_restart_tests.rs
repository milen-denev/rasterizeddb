//! What a server does at a start and right after it while a transaction
//! prepared before holds rows of the catalogue: it starts, it answers, and
//! the transaction still ends either way. The restart is one in this process,
//! as `core::database::prepared_tests` makes it.

use super::owner_tests::{Session, ok, session};
use super::roles_tests::{act_as, first_cell, refused, roles};
use super::*;
use std::time::Duration;

/// Far more than any of it takes: the faults these tests are for waited for
/// good.
const ANSWERS: Duration = Duration::from_secs(60);

async fn open(path: &str) -> Arc<Database> {
    let _ = crate::MAX_PERMITS_THREADS.set(4);
    let _ = crate::BATCH_SIZE.set(512);
    Arc::new(Database::new_named(path, false, "prepared_restart").await)
}

async fn started(db: &Arc<Database>) {
    let start = crate::auth::ensure_role_catalogue(db, "rasterized", Some("pw"), crate::auth::AuthMethod::ScramSha256);
    tokio::time::timeout(ANSWERS, start).await.expect("the start waits for a prepared transaction").unwrap();
}

async fn prepare(db: &Arc<Database>, s: &mut Session, gid: &str, work: &[&str]) {
    ok(db, s, "BEGIN").await;
    for sql in work {
        ok(db, s, sql).await;
    }
    ok(db, s, &format!("PREPARE TRANSACTION '{gid}'")).await;
}

/// The next value of a sequence.
async fn next(db: &Arc<Database>, s: &mut Session, name: &str) -> i64 {
    first_cell(db, s, &format!("SELECT nextval('{name}')")).await.unwrap().parse().unwrap()
}

/// A relation that a prepared transaction made or renamed has its owner in
/// that transaction: the start leaves it alone, and it is the role's once
/// committed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_start_leaves_a_prepared_transactions_relations_their_owner() {
    use crate::core::rql::privileges::{self, AclRow};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_string_lossy().into_owned();
    let db = open(&path).await;
    started(&db).await;
    let mut s = session(&db);
    roles(&db, &mut s, &["ada", "bob"]).await;
    ok(&db, &mut s, "GRANT CREATE ON SCHEMA public TO ada").await;
    act_as(&mut s, Some("ada"));
    ok(&db, &mut s, "CREATE TABLE old (id INT PRIMARY KEY)").await;
    prepare(&db, &mut s, "made", &["CREATE TABLE made (id INT PRIMARY KEY)", "INSERT INTO made VALUES (1)"]).await;
    prepare(&db, &mut s, "renamed", &["ALTER TABLE old RENAME TO new"]).await;
    act_as(&mut s, None);
    prepare(&db, &mut s, "mine", &["CREATE TABLE mine (id INT PRIMARY KEY)"]).await;
    drop(s);
    drop(db);
    crate::core::wal::remove_for(&path);

    let db = open(&path).await;
    started(&db).await;
    // A write of a start that meets such a row all the same is refused.
    let row = AclRow {
        relation: "made".to_string(),
        grantee: "ada".to_string(),
        privilege: "OWNER".to_string(),
        grantor: "ada".to_string(),
        grantable: false,
    };
    let put = crate::core::cancel::locks_at_most(Duration::from_secs(2), privileges::put(&db, &row, None));
    let e = tokio::time::timeout(ANSWERS, put).await.expect("it waits").expect_err("another's row");
    assert!(e.contains("lock timeout"), "{e}");

    let mut s = session(&db);
    // (Read, and kept in memory, before the transactions end.)
    let rows = privileges::load(&db, None).await.unwrap();
    assert!(!rows.iter().any(|r| r.relation == "made"), "not committed yet");
    for gid in ["made", "renamed", "mine"] {
        ok(&db, &mut s, &format!("COMMIT PREPARED '{gid}'")).await;
    }
    let rows = privileges::load(&db, None).await.unwrap();
    for (relation, owner) in [("made", "ada"), ("new", "ada"), ("mine", "rasterized")] {
        let owners: Vec<&str> =
            rows.iter().filter(|r| r.relation == relation && r.privilege == "OWNER").map(|r| r.grantee.as_str()).collect();
        assert_eq!(owners, [owner], "{relation}");
    }
    act_as(&mut s, Some("ada"));
    assert_eq!(first_cell(&db, &mut s, "SELECT count(*) FROM made").await.as_deref(), Some("1"));
    ok(&db, &mut s, "ALTER TABLE new ADD COLUMN v INT").await;
    act_as(&mut s, Some("bob"));
    assert!(refused(&db, &mut s, "SELECT * FROM made").await.contains("42501"));
    drop(s);
    drop(db);
    crate::core::wal::remove_for(&path);
}

/// The sequences whose rows a prepared transaction holds go on counting after
/// a restart, no statement waits for the transaction, and no value comes a
/// second time, whichever way it ends.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn statements_do_not_wait_for_a_prepared_transactions_sequences() {
    use crate::core::rql::sequence_catalog;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_string_lossy().into_owned();
    let db = open(&path).await;
    let mut s = session(&db);
    for name in ["plain", "altered", "kept", "dropped", "named"] {
        ok(&db, &mut s, &format!("CREATE SEQUENCE {name}")).await;
        assert_eq!(next(&db, &mut s, name).await, 1);
    }
    ok(&db, &mut s, "CREATE TABLE unseen (id INT PRIMARY KEY)").await;
    prepare(&db, &mut s, "altered", &["ALTER SEQUENCE altered INCREMENT BY 10", "INSERT INTO unseen VALUES (1)"]).await;
    prepare(&db, &mut s, "kept", &["ALTER SEQUENCE kept INCREMENT BY 10"]).await;
    prepare(&db, &mut s, "dropped", &["DROP SEQUENCE dropped"]).await;
    prepare(&db, &mut s, "named", &["ALTER SEQUENCE named RENAME TO called"]).await;
    drop(s);
    drop(db);
    crate::core::wal::remove_for(&path);

    let db = open(&path).await;
    let mut s = session(&db);
    let work = async {
        // The first statement reads the sequences of all of them, and sees no
        // row of theirs.
        let first = "SELECT (SELECT count(*) FROM unseen) FROM (SELECT nextval('plain')) p";
        assert_eq!(first_cell(&db, &mut s, first).await.as_deref(), Some("0"));
        assert!(next(&db, &mut s, "plain").await > 1);
        // Past what its row has ahead, too.
        let mut dropped = 1;
        for _ in 0..40 {
            let value = next(&db, &mut s, "dropped").await;
            assert!(value > dropped, "{value} after {dropped}");
            dropped = value;
        }
        let altered = next(&db, &mut s, "altered").await;
        let kept = next(&db, &mut s, "kept").await;
        let named = next(&db, &mut s, "named").await;
        assert!(altered > 1 && kept > 1 && named > 1, "{altered} {kept} {named}");

        ok(&db, &mut s, "COMMIT PREPARED 'altered'").await;
        assert_eq!(next(&db, &mut s, "altered").await, altered + 10);
        ok(&db, &mut s, "ROLLBACK PREPARED 'kept'").await;
        assert_eq!(next(&db, &mut s, "kept").await, kept + 1);
        ok(&db, &mut s, "ROLLBACK PREPARED 'dropped'").await;
        assert_eq!(next(&db, &mut s, "dropped").await, dropped + 1);
        ok(&db, &mut s, "COMMIT PREPARED 'named'").await;
        assert_eq!(next(&db, &mut s, "called").await, named + 1);
        assert!(refused(&db, &mut s, "SELECT nextval('named')").await.contains("42P01"));
        // Each has its reservation written, now that its row is free.
        for (name, last) in [("altered", altered + 10), ("kept", kept + 1), ("dropped", dropped + 1), ("called", named + 1)] {
            let def = sequence_catalog::load(&db, Some(&[name.to_string()]), None).await.unwrap();
            assert!(def[0].is_called && def[0].last_value >= last, "{name}: {} of {last}", def[0].last_value);
        }
    };
    tokio::time::timeout(ANSWERS, work).await.expect("a statement waits for a prepared transaction");
    drop(s);
    drop(db);
    crate::core::wal::remove_for(&path);
}

/// A ROLLBACK PREPARED does not put a default back, so a rename that a default
/// followed is not prepared: the column would count from 1 again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_rename_that_a_default_followed_is_not_prepared() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_string_lossy().into_owned();
    let db = open(&path).await;
    let mut s = session(&db);
    for sql in [
        "CREATE SEQUENCE q",
        "CREATE TABLE t (id INT PRIMARY KEY DEFAULT nextval('q'), v INT)",
        "INSERT INTO t (v) VALUES (0)",
        "BEGIN",
        "ALTER SEQUENCE q RENAME TO r",
    ] {
        ok(&db, &mut s, sql).await;
    }
    let e = refused(&db, &mut s, "PREPARE TRANSACTION 'g'").await;
    assert!(e.contains("0A000"), "{e}");
    ok(&db, &mut s, "ROLLBACK").await;
    ok(&db, &mut s, "INSERT INTO t (v) VALUES (0)").await;
    assert_eq!(first_cell(&db, &mut s, "SELECT max(id) FROM t").await.as_deref(), Some("2"));
    // Undone by a savepoint, it is no reason.
    let work = ["SAVEPOINT p", "ALTER SEQUENCE q RENAME TO r", "ROLLBACK TO SAVEPOINT p", "INSERT INTO t (v) VALUES (0)"];
    prepare(&db, &mut s, "g", &work).await;
    ok(&db, &mut s, "COMMIT PREPARED 'g'").await;
    assert_eq!(first_cell(&db, &mut s, "SELECT max(id) FROM t").await.as_deref(), Some("3"));
    drop(s);
    drop(db);
    crate::core::wal::remove_for(&path);
}
