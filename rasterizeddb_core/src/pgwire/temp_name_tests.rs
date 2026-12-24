//! Whose table a temporary table's name means: `pg_temp.t`, and one renamed.

use super::correlated_subquery_tests::pg_rows;
use super::owner_tests::{ok, send, session, Session};
use super::*;

async fn on_disk(dir: &std::path::Path, name: &str) -> Arc<Database> {
    let _ = crate::MAX_PERMITS_THREADS.set(4);
    let _ = crate::BATCH_SIZE.set(512);
    let _ = crate::core::processor::concurrent_processor::ENABLE_CACHE.set(false);
    Arc::new(Database::new_named(&dir.to_string_lossy(), false, name).await)
}

async fn count(db: &Arc<Database>, s: &mut Session, table: &str) -> String {
    pg_rows(db, s, &format!("SELECT count(*) FROM {table}")).await[0][0].clone().unwrap_or_default()
}

/// `DROP TABLE IF EXISTS pg_temp.t` dropped the permanent `t`, and `CREATE
/// TABLE pg_temp.t` made one every session saw.
#[tokio::test(flavor = "multi_thread")]
async fn pg_temp_never_means_a_permanent_table() {
    let dir = tempfile::tempdir().unwrap();
    let db = on_disk(dir.path(), "temp_names").await;
    let (mut a, mut b) = (session(&db), session(&db));
    ok(&db, &mut a, "CREATE TABLE kept (id INT)").await;
    ok(&db, &mut a, "INSERT INTO kept VALUES (1), (2)").await;
    ok(&db, &mut a, "DROP TABLE IF EXISTS pg_temp.kept").await;
    assert!(send(&db, &mut a, "DROP TABLE pg_temp.kept").await.is_err());
    assert!(send(&db, &mut a, "TRUNCATE pg_temp.kept").await.is_err());
    assert_eq!(count(&db, &mut a, "kept").await, "2");
    ok(&db, &mut a, "CREATE TABLE pg_temp.own (id INT)").await;
    ok(&db, &mut a, "INSERT INTO own VALUES (1)").await;
    assert_eq!(count(&db, &mut a, "pg_temp.own").await, "1");
    assert!(send(&db, &mut b, "SELECT count(*) FROM own").await.is_err(), "another session sees it");
    ok(&db, &mut a, "CREATE TABLE pg_temp.kept (id INT)").await;
    ok(&db, &mut a, "DROP TABLE pg_temp.kept").await;
    assert_eq!(count(&db, &mut a, "kept").await, "2");
}

/// `DROP TABLE IF EXISTS t; CREATE TEMP TABLE t` in one block, the usual start
/// of a function that uses one: refused from its second call on (42P07).
#[tokio::test(flavor = "multi_thread")]
async fn a_temporary_table_is_made_again_in_the_block_that_drops_it() {
    let dir = tempfile::tempdir().unwrap();
    let db = on_disk(dir.path(), "temp_again").await;
    let mut a = session(&db);
    ok(
        &db,
        &mut a,
        "CREATE FUNCTION again() RETURNS INT LANGUAGE plpgsql AS $$ BEGIN DROP TABLE IF EXISTS t; CREATE TEMP TABLE t (id INT); \
         INSERT INTO t VALUES (7); RETURN (SELECT count(*) FROM t); END $$",
    )
    .await;
    for _ in 0..3 {
        assert_eq!(pg_rows(&db, &mut a, "SELECT again()").await[0][0].as_deref(), Some("1"));
    }
    ok(&db, &mut a, "BEGIN").await;
    ok(&db, &mut a, "DROP TABLE t").await;
    ok(&db, &mut a, "SAVEPOINT s").await;
    assert!(send(&db, &mut a, "SELECT count(*) FROM t").await.is_err(), "a dropped table is read");
    ok(&db, &mut a, "ROLLBACK TO s").await;
    ok(&db, &mut a, "CREATE TEMP TABLE t (id INT, w INT)").await;
    ok(&db, &mut a, "INSERT INTO t VALUES (1, 2), (2, 2)").await;
    assert_eq!(count(&db, &mut a, "t").await, "2");
    ok(&db, &mut a, "ROLLBACK").await;
    assert_eq!(pg_rows(&db, &mut a, "SELECT id FROM t").await[0][0].as_deref(), Some("7"), "the table from before the block");
}

/// Renamed, a temporary table became a permanent one.
#[tokio::test(flavor = "multi_thread")]
async fn a_renamed_temporary_table_stays_the_sessions() {
    let dir = tempfile::tempdir().unwrap();
    let db = on_disk(dir.path(), "temp_renamed").await;
    let (mut a, mut b) = (session(&db), session(&db));
    ok(&db, &mut a, "CREATE TEMP TABLE t (id INT)").await;
    ok(&db, &mut a, "INSERT INTO t VALUES (1), (2)").await;
    ok(&db, &mut a, "ALTER TABLE t RENAME TO u").await;
    assert_eq!(count(&db, &mut a, "u").await, "2");
    assert!(send(&db, &mut a, "SELECT count(*) FROM t").await.is_err(), "it has its old name");
    assert!(send(&db, &mut b, "SELECT count(*) FROM u").await.is_err(), "another session sees it");
    // Undone with its block.
    ok(&db, &mut a, "BEGIN").await;
    ok(&db, &mut a, "ALTER TABLE u RENAME TO w").await;
    ok(&db, &mut a, "INSERT INTO w VALUES (3)").await;
    ok(&db, &mut a, "ROLLBACK").await;
    assert_eq!(count(&db, &mut a, "u").await, "2");
    ok(&db, &mut a, "DO $$ BEGIN CREATE TEMP TABLE x (id INT); ALTER TABLE x RENAME TO y; INSERT INTO y VALUES (1); END $$").await;
    assert_eq!(count(&db, &mut a, "y").await, "1");
    assert!(send(&db, &mut b, "SELECT count(*) FROM y").await.is_err(), "another session sees it");
    ok(&db, &mut a, "DROP TABLE u, y").await;
}
