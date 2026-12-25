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

/// Beside a permanent `t`, a joined temporary `t` gave its columns the
/// permanent one's names, and `public.t` in the join was read as the
/// temporary one.
#[tokio::test(flavor = "multi_thread")]
async fn a_join_tells_a_temporary_table_from_the_permanent_one() {
    let dir = tempfile::tempdir().unwrap();
    let db = on_disk(dir.path(), "temp_joined").await;
    let mut a = session(&db);
    ok(&db, &mut a, "CREATE TABLE t (id INT PRIMARY KEY, n INT)").await;
    ok(&db, &mut a, "INSERT INTO t VALUES (1, 100), (2, 200)").await;
    ok(&db, &mut a, "CREATE TEMP TABLE t (id INT, n INT, w TEXT)").await;
    ok(&db, &mut a, "INSERT INTO pg_temp.t VALUES (1, 7, 'own')").await;
    for (sql, row) in [
        ("SELECT t.n, p.n FROM t JOIN public.t p USING (id)", vec!["7", "100"]),
        ("SELECT p.n, x.w FROM public.t p JOIN t x USING (id)", vec!["100", "own"]),
        ("SELECT * FROM t JOIN public.t p USING (id)", vec!["1", "7", "own", "100"]),
        ("SELECT * FROM (SELECT id FROM t) q NATURAL JOIN t", vec!["1", "7", "own"]),
    ] {
        let rows = pg_rows(&db, &mut a, sql).await;
        assert_eq!(rows, [row.into_iter().map(|c| Some(c.to_string())).collect::<Vec<_>>()], "{sql}");
    }
}

/// What a type's change does to a table's columns, for a temporary table of a
/// permanent one's name: it was done to the permanent one.
#[tokio::test(flavor = "multi_thread")]
async fn a_types_change_finds_the_temporary_table() {
    let dir = tempfile::tempdir().unwrap();
    let db = on_disk(dir.path(), "temp_enum").await;
    let mut a = session(&db);
    ok(&db, &mut a, "CREATE TYPE mood AS ENUM ('sad', 'ok')").await;
    ok(&db, &mut a, "CREATE DOMAIN small AS INT CHECK (VALUE < 10)").await;
    ok(&db, &mut a, "CREATE TABLE t (id INT, x TEXT)").await;
    ok(&db, &mut a, "INSERT INTO t VALUES (1, 'kept')").await;
    ok(&db, &mut a, "CREATE TEMP TABLE t (id INT, m mood, s small)").await;
    ok(&db, &mut a, "INSERT INTO t VALUES (1, 'sad', 1)").await;
    ok(&db, &mut a, "ALTER TYPE mood ADD VALUE 'glad'").await;
    ok(&db, &mut a, "ALTER TYPE mood RENAME VALUE 'sad' TO 'blue'").await;
    ok(&db, &mut a, "INSERT INTO t VALUES (2, 'glad', 2)").await;
    assert_eq!(pg_rows(&db, &mut a, "SELECT m FROM t WHERE id = 1").await[0][0].as_deref(), Some("blue"));
    ok(&db, &mut a, "ALTER DOMAIN small ADD CONSTRAINT above CHECK (VALUE > 0)").await;
    assert!(send(&db, &mut a, "INSERT INTO t VALUES (3, 'ok', 0)").await.is_err(), "the domain's new check is not asked");
    ok(&db, &mut a, "DROP TYPE mood CASCADE").await;
    assert!(send(&db, &mut a, "SELECT m FROM t").await.is_err(), "the column outlived its type");
    assert_eq!(pg_rows(&db, &mut a, "SELECT x FROM public.t").await[0][0].as_deref(), Some("kept"));
    // The rows a new check is held to are the domain's own, not those of the
    // temporary table that hides them.
    ok(&db, &mut a, "CREATE TABLE h (id INT, s small)").await;
    ok(&db, &mut a, "INSERT INTO h VALUES (1, NULL), (2, 9)").await;
    ok(&db, &mut a, "CREATE TEMP TABLE h (id INT, s INT)").await;
    ok(&db, &mut a, "INSERT INTO h VALUES (1, 1)").await;
    ok(&db, &mut a, "ALTER DOMAIN small ADD CONSTRAINT low CHECK (VALUE < 5) NOT VALID").await;
    for (sql, code) in [("ALTER DOMAIN small VALIDATE CONSTRAINT low", "C23514"), ("ALTER DOMAIN small SET NOT NULL", "C23502")] {
        let refused = send(&db, &mut a, sql).await.expect_err(sql);
        assert!(refused.contains(code), "{sql}: {refused}");
    }
}

/// `REFRESH` read and wrote the session's temporary tables of the names, and
/// a `CASCADE` dropped one in the materialized view's place.
#[tokio::test(flavor = "multi_thread")]
async fn a_materialized_view_is_not_the_temporary_table_of_its_name() {
    let dir = tempfile::tempdir().unwrap();
    let db = on_disk(dir.path(), "temp_materialized").await;
    let mut a = session(&db);
    ok(&db, &mut a, "CREATE TABLE b (id INT)").await;
    ok(&db, &mut a, "INSERT INTO b VALUES (1)").await;
    ok(&db, &mut a, "CREATE MATERIALIZED VIEW mv AS SELECT id FROM b").await;
    ok(&db, &mut a, "INSERT INTO b VALUES (2)").await;
    ok(&db, &mut a, "CREATE TEMP TABLE b (id INT)").await;
    ok(&db, &mut a, "CREATE TEMP TABLE mv (id INT)").await;
    ok(&db, &mut a, "INSERT INTO mv VALUES (7)").await;
    ok(&db, &mut a, "REFRESH MATERIALIZED VIEW public.mv").await;
    assert_eq!(count(&db, &mut a, "public.mv").await, "2");
    assert_eq!(count(&db, &mut a, "mv").await, "1");
    ok(&db, &mut a, "DROP TABLE public.b CASCADE").await;
    assert_eq!(count(&db, &mut a, "mv").await, "1");
    assert!(send(&db, &mut a, "SELECT id FROM public.mv").await.is_err(), "the materialized view is still there");
}

/// `mood[]`, a column's type, was taken for a quoted name with punctuation.
#[tokio::test(flavor = "multi_thread")]
async fn a_temporary_table_as_a_query_keeps_an_array_of_an_enum() {
    let dir = tempfile::tempdir().unwrap();
    let db = on_disk(dir.path(), "temp_as").await;
    let mut a = session(&db);
    ok(&db, &mut a, "CREATE TYPE mood AS ENUM ('sad', 'ok')").await;
    ok(&db, &mut a, "CREATE TABLE src (id INT, ms mood[])").await;
    ok(&db, &mut a, "INSERT INTO src VALUES (1, '{sad,ok}')").await;
    ok(&db, &mut a, "CREATE TEMP TABLE own AS SELECT id, ms FROM src").await;
    ok(&db, &mut a, "SELECT id, ms INTO TEMP own2 FROM src").await;
    for table in ["own", "own2"] {
        assert_eq!(pg_rows(&db, &mut a, &format!("SELECT ms FROM {table}")).await[0][0].as_deref(), Some("{sad,ok}"));
        assert!(send(&db, &mut a, &format!("INSERT INTO {table} VALUES (2, '{{none}}')")).await.is_err(), "{table} is no array of the enum");
    }
}
