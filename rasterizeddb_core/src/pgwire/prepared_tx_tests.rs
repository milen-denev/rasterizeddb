//! `PREPARE TRANSACTION` as sessions see it: every row of the transaction
//! follows its outcome, over a clean stop and over a crash; its locks hold
//! off what an open block's would, until the outcome; and a block with
//! schema changes is refused.

use std::path::Path;

use super::correlated_subquery_tests::pg_rows;
use super::owner_tests::{Session, ok, send, session};
use super::*;

async fn open(dir: &Path) -> Arc<Database> {
    let _ = crate::MAX_PERMITS_THREADS.set(4);
    let _ = crate::BATCH_SIZE.set(512);
    Arc::new(Database::new_named(&dir.to_string_lossy(), false, "prepared_sql").await)
}

/// The next start: after a clean stop, or on what a crash now leaves.
async fn next_start(db: Arc<Database>, dir: tempfile::TempDir, crash: bool) -> (Arc<Database>, tempfile::TempDir) {
    fn copy(from: &Path, to: &Path) {
        std::fs::create_dir_all(to).unwrap();
        for entry in std::fs::read_dir(from).unwrap().flatten() {
            let to = to.join(entry.file_name());
            if entry.path().is_dir() {
                copy(&entry.path(), &to);
            } else {
                std::fs::copy(entry.path(), to).unwrap();
            }
        }
    }
    let dir = if crash {
        let to = tempfile::tempdir().unwrap();
        copy(dir.path(), to.path());
        close(db, &dir);
        to
    } else {
        close(db, &dir);
        dir
    };
    (open(dir.path()).await, dir)
}

fn close(db: Arc<Database>, dir: &tempfile::TempDir) {
    drop(db);
    crate::core::wal::remove_for(&dir.path().to_string_lossy());
}

async fn all(db: &Arc<Database>, s: &mut Session, script: &[&str]) {
    for sql in script {
        ok(db, s, sql).await;
    }
}

/// `sql`'s rows as `a|b;c|d`.
async fn text(db: &Arc<Database>, sql: &str) -> String {
    let mut s = session(db);
    let rows = pg_rows(db, &mut s, sql).await;
    let row = |r: Vec<Option<String>>| r.into_iter().map(|c| c.unwrap_or_else(|| "NULL".to_string())).collect::<Vec<_>>().join("|");
    rows.into_iter().map(row).collect::<Vec<_>>().join(";")
}

/// Runs `sql` in a session that waits no longer than a moment for a lock.
async fn briefly(db: &Arc<Database>, sql: &str) -> Result<usize, String> {
    let mut s = session(db);
    ok(db, &mut s, "SET lock_timeout = '300ms'").await;
    send(db, &mut s, sql).await
}

async fn waits(db: &Arc<Database>, sql: &str) {
    let e = briefly(db, sql).await.expect_err(sql);
    assert!(e.contains("55P03"), "{sql}: {e}");
}

/// How many transactions hold a writer's lock on `table`, as `pg_locks`
/// lists them.
fn writers_of(db: &Arc<Database>, table: &str) -> usize {
    let listed = db.row_locks.table_locks().listed();
    let writes = |l: &&crate::core::mvcc::table_locks::ListedLock| {
        l.granted
            && db.resolve_key(&l.table).unwrap_or_else(|| l.table.to_string()) == table
            && crate::core::database::table_for::mode_name(l.mode) == "RowExclusiveLock"
    };
    listed.iter().filter(writes).count()
}

/// What the block did, with a savepoint and without, as the tables show it
/// before and after.
struct Case {
    setup: &'static [&'static str],
    block: &'static [&'static str],
    seen: &'static str,
    before: &'static str,
    after: &'static str,
}

const CASES: &[Case] = &[
    // Explicit savepoints: one released, one rolled back, work after both.
    Case {
        setup: &["CREATE TABLE t (id INT PRIMARY KEY, n INT)", "INSERT INTO t (id, n) VALUES (1, 0), (2, 0)"],
        block: &[
            "INSERT INTO t (id, n) VALUES (10, 1)",
            "SAVEPOINT a",
            "INSERT INTO t (id, n) VALUES (11, 1)",
            "UPDATE t SET n = 5 WHERE id = 1",
            "RELEASE SAVEPOINT a",
            "SAVEPOINT b",
            "INSERT INTO t (id, n) VALUES (12, 1)",
            "ROLLBACK TO SAVEPOINT b",
            "INSERT INTO t (id, n) VALUES (13, 1)",
        ],
        seen: "SELECT id, n FROM t ORDER BY id",
        before: "1|0;2|0",
        after: "1|5;2|0;10|1;11|1;13|1",
    },
    // No SAVEPOINT in sight: an UPDATE of several rows has one of its own.
    Case {
        setup: &["CREATE TABLE t (id INT PRIMARY KEY, n INT)", "INSERT INTO t (id, n) VALUES (1, 0), (2, 0), (3, 7)"],
        block: &["UPDATE t SET n = n + 1 WHERE n < 5"],
        seen: "SELECT id, n FROM t ORDER BY id",
        before: "1|0;2|0;3|7",
        after: "1|1;2|1;3|7",
    },
    // So has the DELETE of a referenced row, with what it cascades to.
    Case {
        setup: &[
            "CREATE TABLE p (id INT PRIMARY KEY)",
            "CREATE TABLE c (id INT PRIMARY KEY, p INT REFERENCES p (id) ON DELETE CASCADE)",
            "INSERT INTO p (id) VALUES (1), (2)",
            "INSERT INTO c (id, p) VALUES (1, 1), (2, 2)",
        ],
        block: &["DELETE FROM p WHERE id = 2"],
        seen: "SELECT p.id, c.id FROM p JOIN c ON c.p = p.id ORDER BY p.id",
        before: "1|1;2|2",
        after: "1|1",
    },
];

async fn follows_its_outcome(case: &Case) {
    for commit in [true, false] {
        for crash in [false, true] {
            let what = format!("{:?}, commit {commit}, crash {crash}", case.block);
            let dir = tempfile::tempdir().unwrap();
            let db = open(dir.path()).await;
            let mut s = session(&db);
            all(&db, &mut s, case.setup).await;
            ok(&db, &mut s, "BEGIN").await;
            all(&db, &mut s, case.block).await;
            ok(&db, &mut s, "PREPARE TRANSACTION 'g'").await;
            assert_eq!(text(&db, case.seen).await, case.before, "{what}: seen before its outcome");
            drop(s);
            let (db, dir) = next_start(db, dir, crash).await;
            assert_eq!(text(&db, case.seen).await, case.before, "{what}: seen before its outcome, after the start");
            let mut s = session(&db);
            ok(&db, &mut s, if commit { "COMMIT PREPARED 'g'" } else { "ROLLBACK PREPARED 'g'" }).await;
            let end = if commit { case.after } else { case.before };
            assert_eq!(text(&db, case.seen).await, end, "{what}");
            let e = send(&db, &mut s, "COMMIT PREPARED 'g'").await.expect_err("it has ended");
            assert!(e.contains("42704"), "{what}: {e}");
            drop(s);
            let (db, dir) = next_start(db, dir, crash).await;
            assert_eq!(text(&db, case.seen).await, end, "{what}, after another start");
            close(db, &dir);
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_row_follows_the_outcome_over_a_restart() {
    for case in CASES {
        follows_its_outcome(case).await;
    }
}

#[cfg(feature = "columnar")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_column_only_tables_rows_follow_the_outcome_over_a_restart() {
    follows_its_outcome(&Case {
        setup: &["CREATE TABLE ev (id BIGINT, n INT) USING column_only", "INSERT INTO ev SELECT g, 0 FROM generate_series(1, 3000) g"],
        block: &[
            "INSERT INTO ev SELECT g, 1 FROM generate_series(3001, 4000) g",
            "SAVEPOINT a",
            "INSERT INTO ev SELECT g, 2 FROM generate_series(4001, 7000) g",
            "DELETE FROM ev WHERE id <= 1000",
            "RELEASE SAVEPOINT a",
            "SAVEPOINT b",
            "INSERT INTO ev SELECT g, 3 FROM generate_series(7001, 8000) g",
            "ROLLBACK TO SAVEPOINT b",
        ],
        seen: "SELECT count(*), min(id), max(id) FROM ev",
        before: "3000|1|3000",
        after: "6000|1001|7000",
    })
    .await;
}

/// Breaks when a write skew passes because one of its two halves was
/// prepared before a restart: that half read `x` and wrote `y`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_serializable_one_counts_for_others_after_a_restart() {
    const BEGIN: &str = "BEGIN ISOLATION LEVEL SERIALIZABLE";
    for crash in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let db = open(dir.path()).await;
        let mut s = session(&db);
        all(
            &db,
            &mut s,
            &[
                "CREATE TABLE x (v INT)",
                "CREATE TABLE y (v INT)",
                "CREATE TABLE z (v INT)",
                "INSERT INTO x VALUES (1)",
                "INSERT INTO y VALUES (1)",
                BEGIN,
                "SELECT v FROM x",
                "UPDATE y SET v = 2",
                "PREPARE TRANSACTION 'g'",
            ],
        )
        .await;
        drop(s);
        let (db, dir) = next_start(db, dir, crash).await;
        let mut s = session(&db);
        for sql in ["SELECT v FROM y", "UPDATE x SET v = 2"] {
            ok(&db, &mut s, BEGIN).await;
            let e = send(&db, &mut s, sql).await.expect_err(sql);
            assert!(e.contains("40001"), "{sql}: {e}");
            ok(&db, &mut s, "ROLLBACK").await;
        }
        // Tables it did not touch are free, and so is every lower level.
        all(&db, &mut s, &[BEGIN, "INSERT INTO z VALUES (1)", "SELECT v FROM z", "COMMIT"]).await;
        all(&db, &mut s, &["BEGIN ISOLATION LEVEL REPEATABLE READ", "SELECT v FROM y", "COMMIT"]).await;
        ok(&db, &mut s, "COMMIT PREPARED 'g'").await;
        assert_eq!(db.transactions.ssi.recorded(), 0);
        all(&db, &mut s, &[BEGIN, "SELECT v FROM y", "UPDATE x SET v = 2", "COMMIT"]).await;
        assert_eq!(text(&db, "SELECT x.v, y.v FROM x, y").await, "2|2");
        drop(s);
        close(db, &dir);
    }
}

/// What an open block's locks hold off, a prepared one's do, whichever
/// session or start gives the outcome; and nothing of them is left after.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn its_locks_hold_until_the_outcome() {
    for (restart, outcome) in [(false, "COMMIT"), (false, "ROLLBACK"), (true, "COMMIT"), (true, "ROLLBACK")] {
        let dir = tempfile::tempdir().unwrap();
        let mut db = open(dir.path()).await;
        let mut s = session(&db);
        all(
            &db,
            &mut s,
            &[
                "CREATE TABLE p (id INT PRIMARY KEY, n INT)",
                "CREATE TABLE c (id INT PRIMARY KEY, p INT REFERENCES p (id))",
                "INSERT INTO p (id, n) VALUES (1, 0), (2, 0), (3, 0), (4, 0)",
                "BEGIN",
                "INSERT INTO c (id, p) VALUES (1, 1)",
                "DELETE FROM p WHERE id = 2",
                "SELECT * FROM p WHERE id = 3 FOR UPDATE",
                "PREPARE TRANSACTION 'g'",
            ],
        )
        .await;
        // The session that prepared it is as free as any other, and its end
        // takes nothing from the transaction.
        drop(s);
        let mut dir = dir;
        if restart {
            (db, dir) = next_start(db, dir, true).await;
        }
        let what = format!("{outcome}, restart {restart}");
        waits(&db, "DELETE FROM p WHERE id = 1").await;
        waits(&db, "INSERT INTO c (id, p) VALUES (2, 2)").await;
        waits(&db, "UPDATE p SET n = 1 WHERE id = 3").await;
        waits(&db, "ALTER TABLE c ADD CONSTRAINT few CHECK (id > 1)").await;
        waits(&db, "CREATE UNIQUE INDEX one ON c (p)").await;
        waits(&db, "DROP TABLE c").await;
        briefly(&db, "UPDATE p SET n = 1 WHERE id = 4").await.expect("another row");
        assert_eq!(writers_of(&db, "c"), 1, "{what}");

        // One that waits is let go by the outcome, given in another session.
        let waiter = {
            let db = db.clone();
            tokio::spawn(async move {
                let mut s = session(&db);
                send(&db, &mut s, "UPDATE p SET n = 9 WHERE id = 3").await
            })
        };
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        assert!(!waiter.is_finished(), "{what}");
        let mut other = session(&db);
        ok(&db, &mut other, &format!("{outcome} PREPARED 'g'")).await;
        let waited = tokio::time::timeout(std::time::Duration::from_secs(20), waiter).await;
        waited.unwrap_or_else(|_| panic!("{what}: still waiting")).unwrap().unwrap();
        assert_eq!(writers_of(&db, "c"), 0, "{what}");
        let orphans = "SELECT count(*) FROM c LEFT JOIN p ON p.id = c.p WHERE p.id IS NULL";
        assert_eq!(text(&db, orphans).await, "0", "{what}");
        let gone = briefly(&db, "DELETE FROM p WHERE id = 1").await;
        assert_eq!(gone.is_ok(), outcome == "ROLLBACK", "{what}: {gone:?}");
        briefly(&db, "CREATE UNIQUE INDEX one ON c (p)").await.expect(&what);
        briefly(&db, "DROP TABLE c").await.expect(&what);
        drop(other);
        close(db, &dir);
    }
}

/// Schema changes are undone by their own block or not at all: refused, and
/// taken back. A session's temporary tables are no such change.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_block_that_changed_the_schema_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path()).await;
    let mut s = session(&db);
    all(&db, &mut s, &["CREATE TABLE y (id INT PRIMARY KEY)", "CREATE TABLE z (id INT PRIMARY KEY)"]).await;
    for (sql, table) in [
        ("CREATE TABLE x (id INT PRIMARY KEY)", "x"),
        ("ALTER TABLE y ADD COLUMN extra INT", "y"),
        ("CREATE INDEX y_id ON y (id)", "y"),
        ("ALTER TABLE y RENAME TO w", "w"),
        ("DROP TABLE z", "z"),
    ] {
        for command in ["PREPARE TRANSACTION 'g'", "PREPARE TRANSACTION 'g' OR COMMIT READ ONLY"] {
            all(&db, &mut s, &["BEGIN", "INSERT INTO y (id) VALUES (1)", sql]).await;
            let e = send(&db, &mut s, command).await.expect_err(sql);
            assert!(e.contains("0A000") && e.contains(&format!("\"{table}\"")), "{sql}: {e}");
            ok(&db, &mut s, "ROLLBACK").await;
            assert_eq!(text(&db, "SELECT * FROM y").await, "", "{sql}");
            assert_eq!(text(&db, "SELECT count(*) FROM pg_class WHERE relname IN ('x', 'w', 'y_id')").await, "0", "{sql}");
            assert_eq!(text(&db, "SELECT count(*) FROM z").await, "0", "{sql}");
        }
    }
    assert!(db.prepared().unwrap().is_empty());
    // A schema change a savepoint took back is none.
    all(
        &db,
        &mut s,
        &["BEGIN", "INSERT INTO y (id) VALUES (1)", "SAVEPOINT a", "CREATE TABLE x (id INT)", "ROLLBACK TO SAVEPOINT a", "PREPARE TRANSACTION 'g'"],
    )
    .await;
    ok(&db, &mut s, "COMMIT PREPARED 'g'").await;
    // A gateway gathers a fan-out's rows this way, in the client's block.
    all(
        &db,
        &mut s,
        &[
            "BEGIN",
            "CREATE TEMP TABLE gathered (id INT)",
            "INSERT INTO gathered (id) VALUES (1)",
            "INSERT INTO y (id) VALUES (2)",
            "DROP TABLE IF EXISTS gathered",
            "PREPARE TRANSACTION 'g'",
        ],
    )
    .await;
    ok(&db, &mut s, "COMMIT PREPARED 'g'").await;
    assert_eq!(text(&db, "SELECT id FROM y ORDER BY id").await, "1;2");
    drop(s);
    close(db, &dir);
}

/// The peers are told what a PREPARE does to the session's temporary tables
/// with the statements that wait for the outcome, not before them; and of one
/// that is gone when the outcome comes, whichever that is.
///
/// Mutation: `note_temporaries` or `temporaries_sent` answering nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_peers_drop_the_temporaries_of_a_prepared_block() {
    fn replicating(db: &Database) {
        let config = crate::replication::ReplicationConfig { node_id: 1, ..Default::default() };
        db.replication.set_config(config).unwrap();
        db.open_replication_storage().unwrap();
        db.replication.set_active(true);
    }
    // The records after `from`, each as its statements' first two words and
    // the temporary table they are about.
    fn sent(db: &Database, from: u64) -> Vec<Vec<String>> {
        let short = |sql: &String| {
            let (sql, _, _) = crate::core::session_zone::unmarked(sql);
            let words: Vec<&str> = sql.split_whitespace().take(2).collect();
            let table = ["dropped", "emptied", "short"].into_iter().find(|t| sql.contains(&format!("_{t}\"")));
            format!("{} {}", words.join(" "), table.unwrap_or("-"))
        };
        let records = db.replication.log().unwrap().read_after(1, from, 100, 1 << 20).unwrap().0;
        records.iter().map(|r| r.statements.iter().map(short).collect()).collect()
    }
    for (commit, restart) in [(true, false), (false, false), (true, true), (false, true)] {
        let dir = tempfile::tempdir().unwrap();
        let db = open(dir.path()).await;
        replicating(&db);
        let mut s = session(&db);
        all(
            &db,
            &mut s,
            &[
                "CREATE TABLE y (id INT PRIMARY KEY)",
                "CREATE TEMP TABLE dropped (id INT)",
                "CREATE TEMP TABLE emptied (id INT PRIMARY KEY) ON COMMIT DELETE ROWS",
                "BEGIN",
                "CREATE TEMP TABLE short (id INT) ON COMMIT DROP",
                "INSERT INTO y (id) VALUES (1)",
                "INSERT INTO emptied (id) VALUES (1)",
                "DROP TABLE dropped",
            ],
        )
        .await;
        let before = db.replication.local_seq();
        ok(&db, &mut s, "PREPARE TRANSACTION 'g'").await;
        let early = sent(&db, before);
        assert!(early.iter().flatten().all(|sql| !sql.contains("dropped")), "{early:?}");
        let (db, dir) = if restart {
            drop(s);
            let (db, dir) = next_start(db, dir, true).await;
            replicating(&db);
            (db, dir)
        } else {
            drop(s);
            (db, dir)
        };
        let before = db.replication.local_seq();
        let mut s = session(&db);
        ok(&db, &mut s, if commit { "COMMIT PREPARED 'g'" } else { "ROLLBACK PREPARED 'g'" }).await;
        let mut told = sent(&db, before);
        let last = told.pop().expect("the peers are told");
        assert!(last.iter().any(|sql| sql == "DROP TABLE short") && last.iter().any(|sql| sql == "DROP TABLE dropped"), "{last:?}");
        assert!(last.iter().all(|sql| sql.starts_with("DROP TABLE")), "{last:?}");
        match commit {
            true => {
                assert_eq!(told.len(), 1, "{told:?}");
                let of = |sql: &str| told[0].iter().position(|s| s == sql);
                assert!(of("DELETE FROM emptied").is_some() && of("DROP TABLE dropped").is_some(), "{told:?}");
                assert!(of("CREATE TABLE short").is_some(), "{told:?}");
            }
            false => assert!(told.is_empty(), "{told:?}"),
        }
        assert_eq!(db.replication.open_captures(), 0);
        drop(s);
        close(db, &dir);
    }
}

/// A `RESTART` of a serial column's counter is known to the server's memory
/// until its transaction ends, which a prepared one does after that is gone.
/// One that a savepoint took back is none.
///
/// Mutation: `check_before_prepare` without `placed_in`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_block_that_restarted_a_serial_column_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path()).await;
    let mut s = session(&db);
    all(&db, &mut s, &["CREATE TABLE t (id BIGSERIAL PRIMARY KEY, v INT)", "INSERT INTO t (v) VALUES (1), (2)"]).await;
    all(&db, &mut s, &["BEGIN", "ALTER SEQUENCE t_id_seq RESTART WITH 500"]).await;
    let e = send(&db, &mut s, "PREPARE TRANSACTION 'g'").await.expect_err("prepared");
    assert!(e.contains("0A000") && e.contains("\"t_id_seq\""), "{e}");
    assert!(db.prepared().unwrap().is_empty());
    drop(s);
    let mut s = session(&db);
    all(
        &db,
        &mut s,
        &[
            "INSERT INTO t (v) VALUES (3)",
            "BEGIN",
            "SAVEPOINT a",
            "ALTER SEQUENCE t_id_seq RESTART WITH 500",
            "ROLLBACK TO SAVEPOINT a",
            "INSERT INTO t (v) VALUES (4)",
            "PREPARE TRANSACTION 'g'",
            "COMMIT PREPARED 'g'",
        ],
    )
    .await;
    assert_eq!(text(&db, "SELECT id FROM t ORDER BY id").await, "1;2;3;4");
    drop(s);
    close(db, &dir);
}

/// What COMMIT would refuse, PREPARE does: after it, nothing may.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn deferred_keys_are_checked_at_prepare() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path()).await;
    let mut s = session(&db);
    all(
        &db,
        &mut s,
        &[
            "CREATE TABLE p (id INT PRIMARY KEY)",
            "CREATE TABLE c (id INT PRIMARY KEY, p INT REFERENCES p (id) DEFERRABLE INITIALLY DEFERRED)",
            "BEGIN",
            "INSERT INTO c (id, p) VALUES (1, 1)",
        ],
    )
    .await;
    let e = send(&db, &mut s, "PREPARE TRANSACTION 'g'").await.expect_err("no parent");
    assert!(e.contains("23503"), "{e}");
    assert!(s.state.transaction.is_none() && db.prepared().unwrap().is_empty());
    all(
        &db,
        &mut s,
        &["BEGIN", "INSERT INTO c (id, p) VALUES (1, 1)", "INSERT INTO p (id) VALUES (1)", "PREPARE TRANSACTION 'g'", "COMMIT PREPARED 'g'"],
    )
    .await;
    assert_eq!(text(&db, "SELECT id, p FROM c").await, "1|1");
    drop(s);
    close(db, &dir);
}

/// `pg_prepared_xacts` lists what waits for its end, after a crash too: an
/// empty list says that an update may go ahead.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_prepared_transactions_are_listed() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path()).await;
    let mut s = session(&db);
    all(&db, &mut s, &["CREATE TABLE pl (id INT PRIMARY KEY)"]).await;
    const LISTED: &str = "SELECT gid, owner IS NOT NULL, prepared <= now(), transaction > 0, database = current_database() \
                          FROM pg_prepared_xacts ORDER BY gid";
    assert_eq!(text(&db, LISTED).await, "");
    all(&db, &mut s, &["BEGIN", "INSERT INTO pl VALUES (1)", "PREPARE TRANSACTION 'b''s'"]).await;
    all(&db, &mut s, &["BEGIN", "INSERT INTO pl VALUES (2)", "PREPARE TRANSACTION 'a'"]).await;
    let both = "a|t|t|t|t;b's|t|t|t|t";
    assert_eq!(text(&db, LISTED).await, both);
    assert_eq!(text(&db, "SELECT count(*) FROM pg_catalog.pg_prepared_xacts x WHERE x.gid = 'a'").await, "1");
    drop(s);
    let (db, _dir) = next_start(db, dir, true).await;
    assert_eq!(text(&db, LISTED).await, both);
    let mut s = session(&db);
    all(&db, &mut s, &["COMMIT PREPARED 'a'", "ROLLBACK PREPARED 'b''s'"]).await;
    assert_eq!(text(&db, LISTED).await, "");
    assert_eq!(text(&db, "SELECT id FROM pl").await, "2");
}
