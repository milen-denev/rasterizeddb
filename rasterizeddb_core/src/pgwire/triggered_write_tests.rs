//! Writes to a table with triggers or row-level security, which read the
//! rows first and write each by its key (`trigger_exec::fire_write`).

use rclite::Arc;

use super::correlated_subquery_tests::pg_rows;
use super::owner_tests::{ok, session};
use crate::core::database::Database;

async fn one(db: &Arc<Database>, s: &mut super::owner_tests::Session, sql: &str) -> String {
    let rows = pg_rows(db, s, sql).await;
    assert_eq!(rows.len(), 1, "{sql}: {rows:?}");
    rows[0][0].clone().unwrap_or_else(|| "NULL".into())
}

/// Sessions adding to one row each add to what the last one stored.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_increments_all_count() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE b (id int PRIMARY KEY, n int, seen int)").await;
    ok(&db, &mut s, "CREATE TABLE a (id int PRIMARY KEY, n int)").await;
    ok(&db, &mut s, "CREATE TABLE log (id bigserial PRIMARY KEY, was int, now int)").await;
    ok(&db, &mut s, "INSERT INTO b VALUES (1, 0, 0)").await;
    ok(&db, &mut s, "INSERT INTO a VALUES (1, 0)").await;
    ok(&db, &mut s, "CREATE FUNCTION fb() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.seen := OLD.n; RETURN NEW; END $$").await;
    ok(&db, &mut s, "CREATE FUNCTION fa() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO log (was, now) VALUES (OLD.n, NEW.n); RETURN NEW; END $$").await;
    ok(&db, &mut s, "CREATE TRIGGER tb BEFORE UPDATE ON b FOR EACH ROW EXECUTE FUNCTION fb()").await;
    ok(&db, &mut s, "CREATE TRIGGER ta AFTER UPDATE ON a FOR EACH ROW EXECUTE FUNCTION fa()").await;
    const SESSIONS: usize = 6;
    const EACH: usize = 15;
    let mut running = Vec::new();
    for _ in 0..SESSIONS {
        let db = db.clone();
        running.push(tokio::spawn(async move {
            let mut s = session(&db);
            for _ in 0..EACH {
                ok(&db, &mut s, "UPDATE b SET n = n + 1 WHERE id = 1").await;
                ok(&db, &mut s, "UPDATE a SET n = n + 1 WHERE id = 1").await;
            }
        }));
    }
    for r in running {
        r.await.unwrap();
    }
    let all = (SESSIONS * EACH).to_string();
    assert_eq!(one(&db, &mut s, "SELECT n FROM b").await, all);
    assert_eq!(one(&db, &mut s, "SELECT n - seen FROM b").await, "1");
    assert_eq!(one(&db, &mut s, "SELECT n FROM a").await, all);
    // Each trigger run saw the row as its own statement changed it.
    assert_eq!(one(&db, &mut s, "SELECT count(DISTINCT now) FROM log").await, all);
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM log WHERE now <> was + 1").await, "0");
}

/// A SET or a WHERE with a subquery that names the row becomes a join, which
/// takes no locks: the rows are locked by key first, and still every
/// increment counts.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_correlated_subquery_is_written_under_the_lock() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE step (id int PRIMARY KEY, by int)").await;
    ok(&db, &mut s, "INSERT INTO step VALUES (1, 1), (2, 5), (3, 0)").await;
    ok(&db, &mut s, "CREATE FUNCTION same() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN COALESCE(NEW, OLD); END $$").await;
    for (table, ddl) in [("c1", "id int PRIMARY KEY, n int"), ("c2", "id int, sub text, n int, PRIMARY KEY (id, sub)")] {
        ok(&db, &mut s, &format!("CREATE TABLE {table} ({ddl})")).await;
        let rows = if table == "c1" { "(1, 0), (2, 0), (3, 0)" } else { "(1, 'it''s', 0), (2, 'b', 0), (3, 'c', 0)" };
        ok(&db, &mut s, &format!("INSERT INTO {table} VALUES {rows}")).await;
        ok(&db, &mut s, &format!("CREATE TRIGGER t BEFORE UPDATE OR DELETE ON {table} FOR EACH ROW EXECUTE FUNCTION same()")).await;
        let mut running = Vec::new();
        for _ in 0..4 {
            let db = db.clone();
            running.push(tokio::spawn(async move {
                let mut s = session(&db);
                for _ in 0..8 {
                    let q = format!(
                        "UPDATE {table} SET n = n + (SELECT by FROM step WHERE step.id = {table}.id) \
                         WHERE EXISTS (SELECT 1 FROM step WHERE step.id = {table}.id AND step.by > 0);"
                    );
                    ok(&db, &mut s, &q).await;
                }
            }));
        }
        for r in running {
            r.await.unwrap();
        }
        assert_eq!(one(&db, &mut s, &format!("SELECT string_agg(n::text, ',' ORDER BY id) FROM {table}")).await, "32,160,0", "{table}");
        ok(&db, &mut s, &format!("DELETE FROM {table} WHERE id IN (SELECT id FROM step WHERE by = 5)")).await;
        ok(&db, &mut s, &format!("DELETE FROM {table} WHERE NOT EXISTS (SELECT 1 FROM step WHERE step.id = {table}.id AND by > 0)")).await;
        assert_eq!(one(&db, &mut s, &format!("SELECT string_agg(id::text, ',') FROM {table}")).await, "1", "{table}");
    }
}

/// The wait for another block's row is bounded by `lock_timeout` alone.
#[tokio::test(flavor = "multi_thread")]
async fn the_wait_for_a_row_is_lock_timeouts() {
    let db = crate::replication::test_support::in_memory_database().await;
    let (mut s, mut other) = (session(&db), session(&db));
    ok(&db, &mut s, "CREATE TABLE w (id int PRIMARY KEY, n int)").await;
    ok(&db, &mut s, "INSERT INTO w VALUES (1, 0)").await;
    ok(&db, &mut s, "CREATE FUNCTION same() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$").await;
    ok(&db, &mut s, "CREATE TRIGGER t BEFORE UPDATE ON w FOR EACH ROW EXECUTE FUNCTION same()").await;
    ok(&db, &mut other, "BEGIN").await;
    ok(&db, &mut other, "UPDATE w SET n = n + 1 WHERE id = 1").await;
    ok(&db, &mut s, "SET lock_timeout = '200ms'").await;
    let e = super::owner_tests::send(&db, &mut s, "UPDATE w SET n = n + 1 WHERE id = 1").await.expect_err("the row is held");
    assert!(e.contains("55P03") && e.contains("lock timeout"), "{e}");
    ok(&db, &mut s, "SET lock_timeout = 0").await;
    let waiting = {
        let db = db.clone();
        tokio::spawn(async move { ok(&db, &mut s, "UPDATE w SET n = n + 1 WHERE id = 1").await })
    };
    // Past the ten seconds the wait was once cut at.
    tokio::time::sleep(std::time::Duration::from_secs(11)).await;
    ok(&db, &mut other, "COMMIT").await;
    waiting.await.unwrap();
    assert_eq!(one(&db, &mut other, "SELECT n FROM w").await, "2");
}

/// Rows only a UNIQUE of nullable columns names cannot be locked one by one:
/// they are still written, and a routine named like a built-in is the one
/// that is called.
#[tokio::test(flavor = "multi_thread")]
async fn a_table_without_a_key_to_lock_by_is_written() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE u (a int, b int, n int, note text, UNIQUE (a, b))").await;
    ok(&db, &mut s, "INSERT INTO u VALUES (1, 1, 0, NULL), (1, 2, 0, 'x')").await;
    ok(&db, &mut s, "CREATE FUNCTION same() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$").await;
    ok(&db, &mut s, "CREATE TRIGGER t BEFORE UPDATE ON u FOR EACH ROW EXECUTE FUNCTION same()").await;
    ok(&db, &mut s, "UPDATE u SET n = n + 1, note = 'y'").await;
    ok(&db, &mut s, "UPDATE u SET n = n + 1 WHERE b = 2").await;
    assert_eq!(one(&db, &mut s, "SELECT string_agg(n::text || note, ',' ORDER BY b) FROM u").await, "1y,2y");
}
