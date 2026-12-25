//! `ENABLE` and `DISABLE TRIGGER`, `OLD` and `NEW` where there is no row, and
//! the notices of an `INSTEAD OF` trigger, on each kind of table.

use super::correlated_subquery_tests::pg_rows;
use super::owner_tests::{ok, send, session, Session};
use super::*;

fn storages() -> Vec<&'static str> {
    let mut all = vec![""];
    if cfg!(feature = "columnar") {
        all.extend([" USING columnar", " USING column_only"]);
    }
    all
}

async fn on_disk(dir: &std::path::Path, name: &str) -> Arc<Database> {
    let _ = crate::MAX_PERMITS_THREADS.set(4);
    let _ = crate::BATCH_SIZE.set(512);
    let _ = crate::core::processor::concurrent_processor::ENABLE_CACHE.set(false);
    Arc::new(Database::new_named(&dir.to_string_lossy(), false, name).await)
}

/// What `sql` raises, and `!` before an error.
async fn said(db: &Arc<Database>, s: &mut Session, sql: &str) -> Vec<String> {
    Box::pin(super::handle_simple_query(db, &mut s.state, &mut s.server, sql)).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    let message = |body: &[u8]| String::from_utf8_lossy(body).split('\0').find_map(|f| f.strip_prefix('M').map(str::to_string)).unwrap_or_default();
    super::param_type_tests::frames(s, b"Z")
        .await
        .iter()
        .filter_map(|(kind, body)| match kind {
            b'N' => Some(message(body)),
            b'E' => Some(format!("!{}", message(body))),
            _ => None,
        })
        .collect()
}

const NOTED: &str = "CREATE FUNCTION noted() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE NOTICE '% %', TG_NAME, NEW.id; RETURN NEW; END $$";

#[tokio::test(flavor = "multi_thread")]
async fn a_disabled_trigger_does_not_fire() {
    for storage in storages() {
        let dir = tempfile::tempdir().unwrap();
        {
            let db = on_disk(dir.path(), "switched").await;
            let mut s = session(&db);
            ok(&db, &mut s, &format!("CREATE TABLE t (id INT PRIMARY KEY){storage}")).await;
            ok(&db, &mut s, NOTED).await;
            for name in ["a", "b"] {
                ok(&db, &mut s, &format!("CREATE TRIGGER {name} BEFORE INSERT ON t FOR EACH ROW EXECUTE FUNCTION noted()")).await;
            }
            ok(&db, &mut s, "ALTER TABLE t DISABLE TRIGGER a").await;
            assert_eq!(said(&db, &mut s, "INSERT INTO t VALUES (1)").await, ["b 1"], "{storage}");
            let shown = "SELECT tgname, tgenabled FROM pg_trigger ORDER BY tgname";
            assert_eq!(pg_rows(&db, &mut s, shown).await.iter().map(|r| r[1].clone().unwrap()).collect::<Vec<_>>(), ["D", "O"]);
            // Undone with its block.
            ok(&db, &mut s, "BEGIN").await;
            ok(&db, &mut s, "ALTER TABLE t DISABLE TRIGGER ALL").await;
            assert_eq!(said(&db, &mut s, "INSERT INTO t VALUES (2)").await, [""; 0], "{storage}");
            ok(&db, &mut s, "ROLLBACK").await;
            assert_eq!(said(&db, &mut s, "INSERT INTO t VALUES (3)").await, ["b 3"], "{storage}");
            for (sql, code) in [
                ("ALTER TABLE t DISABLE TRIGGER none", "C42704"),
                ("ALTER TABLE missing DISABLE TRIGGER a", "C42P01"),
                ("ALTER TABLE t INHERIT t", "C0A000"),
            ] {
                let refused = send(&db, &mut s, sql).await.expect_err(sql);
                assert!(refused.contains(code), "{sql}: {refused}");
            }
        }
        let db = on_disk(dir.path(), "switched").await;
        let mut s = session(&db);
        assert_eq!(said(&db, &mut s, "INSERT INTO t VALUES (4)").await, ["b 4"], "after a restart {storage}");
        ok(&db, &mut s, "ALTER TABLE t ENABLE TRIGGER USER").await;
        assert_eq!(said(&db, &mut s, "INSERT INTO t VALUES (5)").await, ["a 5", "b 5"], "{storage}");
    }
}

/// NULL in PostgreSQL, 42703 here; and in a `DO`, which has no such rows, the
/// other way round.
#[tokio::test(flavor = "multi_thread")]
async fn old_and_new_of_a_statements_trigger_are_null() {
    for storage in storages() {
        let dir = tempfile::tempdir().unwrap();
        let db = on_disk(dir.path(), "no_row").await;
        let mut s = session(&db);
        ok(&db, &mut s, &format!("CREATE TABLE t (id INT PRIMARY KEY){storage}")).await;
        ok(
            &db,
            &mut s,
            "CREATE FUNCTION whole() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE NOTICE '% % %', TG_OP, NEW.id, OLD IS NULL; RETURN NULL; END $$",
        )
        .await;
        ok(&db, &mut s, "CREATE TRIGGER w AFTER INSERT OR TRUNCATE ON t FOR EACH STATEMENT EXECUTE FUNCTION whole()").await;
        assert_eq!(said(&db, &mut s, "INSERT INTO t VALUES (1)").await, ["INSERT <NULL> t"], "{storage}");
        assert_eq!(said(&db, &mut s, "TRUNCATE t").await, ["TRUNCATE <NULL> t"], "{storage}");
        // The rows' own name, where `REFERENCING` gives it.
        ok(
            &db,
            &mut s,
            "CREATE FUNCTION rows_new() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE NOTICE '%', (SELECT sum(new.id) FROM new); RETURN NULL; END $$",
        )
        .await;
        ok(&db, &mut s, "DROP TRIGGER w ON t").await;
        ok(&db, &mut s, "CREATE TRIGGER r AFTER INSERT ON t REFERENCING NEW TABLE AS new FOR EACH STATEMENT EXECUTE FUNCTION rows_new()").await;
        assert_eq!(said(&db, &mut s, "INSERT INTO t VALUES (2), (3)").await, ["5"], "{storage}");
        assert!(send(&db, &mut s, "DO $$ BEGIN RAISE NOTICE '%', new.id; END $$").await.is_err());
    }
}

/// Lost where the write had a `RETURNING`.
#[tokio::test(flavor = "multi_thread")]
async fn a_views_triggers_notices_come_with_the_rows() {
    for storage in storages() {
        let dir = tempfile::tempdir().unwrap();
        let db = on_disk(dir.path(), "view_notices").await;
        let mut s = session(&db);
        ok(&db, &mut s, &format!("CREATE TABLE t (id INT PRIMARY KEY){storage}")).await;
        ok(&db, &mut s, "CREATE VIEW v AS SELECT id FROM t").await;
        ok(&db, &mut s, NOTED).await;
        ok(&db, &mut s, "CREATE TRIGGER i INSTEAD OF INSERT ON v FOR EACH ROW EXECUTE FUNCTION noted()").await;
        for returning in ["", " RETURNING id"] {
            assert_eq!(said(&db, &mut s, &format!("INSERT INTO v VALUES (1), (2){returning}")).await, ["i 1", "i 2"], "{storage}{returning}");
        }
    }
}
