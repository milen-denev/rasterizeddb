//! DDL under ACCESS EXCLUSIVE on the wire (slice B4, docs/persistent-indexes.md
//! §7 "As built (B4)"): CREATE INDEX waits for a block that read the table,
//! as in PostgreSQL; DROP waits for its readers and the statements queued
//! behind it get 42P01, even with a CREATE of the name queued after them;
//! crossed RENAMEs serialise with no 40P01, and a RENAME and a CREATE of its
//! target serialise; a parent's DDL locks the FK child whose sidecar it
//! rewrites, and ADD FOREIGN KEY locks the parent against its writers but not
//! its readers (finding L11); plain VACUUM runs beside writers while VACUUM
//! FULL waits for them, and a bare VACUUM gives each table back as it goes
//! (finding L6).
//!
//! Driven through `execute_recorded` as `table_lock_tests` is.

use std::time::{Duration, Instant};

use super::owner_tests::{Session, ok, send, session};
use super::*;

const SETTLE: Duration = Duration::from_millis(400);
const BOUND: Duration = Duration::from_secs(20);

async fn db() -> Arc<Database> {
    crate::replication::test_support::in_memory_database().await
}

type Running = tokio::task::JoinHandle<(Session, Result<usize, String>, Duration)>;

fn spawn(db: &Arc<Database>, s: Session, sql: &str) -> Running {
    let (db, sql) = (db.clone(), sql.to_string());
    tokio::spawn(async move {
        let mut s = s;
        let started = Instant::now();
        let out = send(&db, &mut s, &sql).await;
        (s, out, started.elapsed())
    })
}

async fn finish(what: &str, running: Running) -> (Session, Result<usize, String>, Duration) {
    tokio::time::timeout(BOUND, running)
        .await
        .unwrap_or_else(|_| panic!("{what}: did not finish within {BOUND:?}"))
        .expect("the task panicked")
}

fn sqlstate_of(error: &str) -> &str {
    error
        .split('\0')
        .find_map(|field| field.strip_prefix('C'))
        .unwrap_or("")
}

async fn setup(db: &Arc<Database>, statements: &[&str]) -> Session {
    let mut s = session(db);
    for sql in statements {
        ok(db, &mut s, sql).await;
    }
    s
}

/// A block that has read `table`: it holds ACCESS SHARE to its end.
async fn reader(db: &Arc<Database>, table: &str) -> Session {
    let mut r = session(db);
    ok(db, &mut r, "BEGIN").await;
    ok(db, &mut r, &format!("SELECT * FROM {table}")).await;
    r
}

/// CREATE INDEX waits for a block that read the table (its ACCESS SHARE
/// lasts to the block's end, PostgreSQL's semantics) and builds once the
/// block ends; the reader's own reads go on meanwhile.
///
/// Mutations: `Database::lock_table` grants ACCESS EXCLUSIVE without asking
/// (the CREATE INDEX runs beside the reader; with the debug assertion in
/// `reload_with` it fails there instead); the declaration written before
/// the arm's `table_for` (it sits on disk while the DDL waits).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn create_index_waits_for_a_reader_holding_access_share() {
    let db = db().await;
    let _s = setup(
        &db,
        &["CREATE TABLE t (id INT PRIMARY KEY, v INT)", "INSERT INTO t (id, v) VALUES (1, 10), (2, 20)"],
    )
    .await;
    let mut r = reader(&db, "t").await;
    let ddl = spawn(&db, session(&db), "CREATE INDEX t_v ON t (v)");
    tokio::time::sleep(SETTLE).await;
    assert!(!ddl.is_finished(), "CREATE INDEX ran beside a block holding ACCESS SHARE");
    // The holder keeps reading: rule (b), it already holds the table.
    assert_eq!(ok(&db, &mut r, "SELECT id FROM t WHERE v = 20").await, 1);
    // The sidecar on disk, not the open schema: a declaration written
    // before the lock would sit there while the DDL waited (§7 step 3).
    async fn on_disk(db: &Arc<Database>) -> bool {
        let io = db.table_for_tests("t").unwrap().io_schema.clone();
        crate::core::index::decl::load(io)
            .await
            .unwrap()
            .iter()
            .any(|i| i.name == "t_v" && !i.is_deleted)
    }
    assert!(!on_disk(&db).await, "the declaration was written before the lock was held");
    ok(&db, &mut r, "COMMIT").await;
    let (_, out, _) = finish("CREATE INDEX", ddl).await;
    out.expect("CREATE INDEX after the reader");
    assert!(on_disk(&db).await, "the index is not declared after the reload");
    let open = db.schema_view("t").unwrap().schema().secondary_indexes.iter().any(|i| i.name == "t_v");
    assert!(open, "the reloaded instance does not carry the index");
}

/// DROP waits for its readers; a SELECT that arrives while it waits queues
/// behind it and gets 42P01 once the DROP is done, and a CREATE of the same
/// name that asks after that SELECT queues behind it, so the SELECT never
/// meets the new table: 42P01 by the lock order, then the CREATE succeeds.
///
/// Mutation: `lock_create_target` takes no lock (the CREATE runs at once
/// while the old table still exists and fails with 42P07).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn drop_waits_for_readers_and_its_waiters_get_42p01() {
    let db = db().await;
    let _s = setup(&db, &["CREATE TABLE t (id INT PRIMARY KEY, v TEXT)", "INSERT INTO t (id, v) VALUES (1, 'a')"]).await;
    let mut r = reader(&db, "t").await;
    let drop_t = spawn(&db, session(&db), "DROP TABLE t");
    tokio::time::sleep(SETTLE).await;
    assert!(!drop_t.is_finished(), "DROP ran beside a reader");
    let late = spawn(&db, session(&db), "SELECT id FROM t WHERE id = 1");
    tokio::time::sleep(SETTLE).await;
    let create = spawn(&db, session(&db), "CREATE TABLE t (id INT PRIMARY KEY, w TEXT)");
    tokio::time::sleep(SETTLE).await;
    assert!(!late.is_finished(), "a SELECT passed a waiting DROP");
    assert!(!create.is_finished(), "a CREATE of the name ran while its DROP waited");

    ok(&db, &mut r, "COMMIT").await;
    let (_, dropped, _) = finish("DROP", drop_t).await;
    dropped.expect("the DROP after its reader");
    let (_, read, _) = finish("the queued SELECT", late).await;
    let e = read.expect_err("the SELECT queued behind the DROP read a table");
    assert_eq!(sqlstate_of(&e), "42P01", "{e}");
    let (_, created, _) = finish("CREATE", create).await;
    created.expect("the CREATE after the DROP");
    let mut s = session(&db);
    ok(&db, &mut s, "INSERT INTO t (id, w) VALUES (5, 'new')").await;
    assert_eq!(ok(&db, &mut s, "SELECT w FROM t").await, 1);
}

/// RENAME a TO b and RENAME b TO a, concurrent: each takes both names in
/// name order, so the second queues behind the first instead of holding its
/// old name while it waits for its new one. Both succeed, one after the
/// other, with no 40P01.
///
/// Mutation: `ddl_lock_extras` returns `None` for ALTER (the statement takes
/// only its old name; the new one late): the second RENAME starts with
/// nothing to wait on and fails, its old name not existing yet.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn crossed_renames_serialise_without_a_deadlock() {
    let db = db().await;
    let _s = setup(&db, &["CREATE TABLE a (id INT PRIMARY KEY)", "INSERT INTO a (id) VALUES (1)"]).await;
    let mut r = reader(&db, "a").await;
    let first = spawn(&db, session(&db), "ALTER TABLE a RENAME TO b");
    tokio::time::sleep(SETTLE).await;
    let second = spawn(&db, session(&db), "ALTER TABLE b RENAME TO a");
    tokio::time::sleep(SETTLE).await;
    assert!(!first.is_finished() && !second.is_finished(), "a RENAME ran beside the reader");
    ok(&db, &mut r, "COMMIT").await;
    let (_, one, _) = finish("RENAME a TO b", first).await;
    let (_, two, _) = finish("RENAME b TO a", second).await;
    one.expect("RENAME a TO b");
    two.expect("RENAME b TO a, after the first");
    assert!(db.has_table("a") && !db.has_table("b"), "the renames did not run one after the other");
    let mut s = session(&db);
    assert_eq!(ok(&db, &mut s, "SELECT id FROM a").await, 1);
}

/// A RENAME holds its new name from the start (name order puts `b` before
/// `z`), so a CREATE of that name waits for it, then finds the name taken:
/// one of the two fails with 42P07, never both succeed, and the RENAME is
/// not refused for a name another statement is creating.
///
/// Mutation: `lock_create_target` takes no lock (the CREATE takes the name
/// while the RENAME waits, and the RENAME fails).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rename_and_a_create_of_its_target_serialise() {
    let db = db().await;
    let _s = setup(&db, &["CREATE TABLE z (id INT PRIMARY KEY)", "INSERT INTO z (id) VALUES (1)"]).await;
    let mut r = reader(&db, "z").await;
    let rename = spawn(&db, session(&db), "ALTER TABLE z RENAME TO b");
    tokio::time::sleep(SETTLE).await;
    let create = spawn(&db, session(&db), "CREATE TABLE b (id INT PRIMARY KEY, other TEXT)");
    tokio::time::sleep(SETTLE).await;
    assert!(!create.is_finished(), "the CREATE took a name a waiting RENAME holds");
    ok(&db, &mut r, "COMMIT").await;
    let (_, renamed, _) = finish("RENAME", rename).await;
    renamed.expect("the RENAME");
    let (_, created, _) = finish("CREATE", create).await;
    let e = created.expect_err("both the RENAME and the CREATE of its target succeeded");
    assert_eq!(sqlstate_of(&e), "42P07", "{e}");
    let mut s = session(&db);
    assert_eq!(ok(&db, &mut s, "SELECT id FROM b").await, 1, "b is not the renamed table");
}

/// Finding L11. A parent's DDL that rewrites a child's FK sidecar (RENAME
/// COLUMN of the referenced column) takes ACCESS EXCLUSIVE on the child
/// too, so it waits for the child's readers before writing anything; and
/// ADD FOREIGN KEY takes SHARE on the parent, so it waits for a parent
/// writer (a DELETE in flight) but not for a parent reader.
///
/// Mutation: `alter_lock_set` leaves the FK children out (the RENAME COLUMN
/// runs beside the child's reader; with the debug assertion in
/// `table_held` it fails there instead).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fk_ddl_locks_the_other_side() {
    let db = db().await;
    let _s = setup(
        &db,
        &[
            "CREATE TABLE p (id INT PRIMARY KEY, k INT)",
            "CREATE TABLE c (id INT PRIMARY KEY, pid INT REFERENCES p (id))",
            "CREATE TABLE c2 (id INT PRIMARY KEY, pid INT)",
            "INSERT INTO p (id, k) VALUES (1, 1), (99, 9)",
            "INSERT INTO c (id, pid) VALUES (1, 1)",
        ],
    )
    .await;

    // The child's reader holds back the parent's RENAME COLUMN.
    let mut r = reader(&db, "c").await;
    let rename = spawn(&db, session(&db), "ALTER TABLE p RENAME COLUMN id TO pk");
    tokio::time::sleep(SETTLE).await;
    assert!(!rename.is_finished(), "the parent's DDL rewrote a child another block is reading");
    ok(&db, &mut r, "COMMIT").await;
    let (_, out, _) = finish("RENAME COLUMN", rename).await;
    out.expect("RENAME COLUMN after the child's reader");
    let parent_column = db.schema_view("c").unwrap().schema().foreign_keys[0].parent_column_list();
    assert_eq!(parent_column, "pk", "the child's key does not follow the renamed column");

    // A parent reader does not hold back ADD FOREIGN KEY...
    let mut pr = reader(&db, "p").await;
    let add = spawn(&db, session(&db), "ALTER TABLE c2 ADD CONSTRAINT c2_p FOREIGN KEY (pid) REFERENCES p (pk)");
    let (_, out, took) = finish("ADD FOREIGN KEY beside a parent reader", add).await;
    out.expect("ADD FOREIGN KEY beside a parent reader");
    assert!(took < SETTLE * 5, "ADD FOREIGN KEY waited {took:?} for a parent reader");
    ok(&db, &mut pr, "COMMIT").await;
    let mut s = session(&db);
    ok(&db, &mut s, "ALTER TABLE c2 DROP CONSTRAINT c2_p").await;

    // ...but a parent writer does.
    let mut w = session(&db);
    ok(&db, &mut w, "BEGIN").await;
    ok(&db, &mut w, "DELETE FROM p WHERE pk = 99").await;
    let add = spawn(&db, session(&db), "ALTER TABLE c2 ADD CONSTRAINT c2_p FOREIGN KEY (pid) REFERENCES p (pk)");
    tokio::time::sleep(SETTLE).await;
    assert!(!add.is_finished(), "ADD FOREIGN KEY ran beside a parent DELETE in flight");
    ok(&db, &mut w, "COMMIT").await;
    let (_, out, _) = finish("ADD FOREIGN KEY after the parent writer", add).await;
    out.expect("ADD FOREIGN KEY after the parent writer");
}

/// Finding L6. Plain VACUUM takes ROW EXCLUSIVE, which a block's INSERT in
/// flight does not conflict with: it finishes beside it. VACUUM FULL takes
/// ACCESS EXCLUSIVE and waits for the block, then runs.
///
/// Mutation: `vacuum_mode` gives VACUUM FULL ROW EXCLUSIVE (it runs beside
/// the writer).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn plain_vacuum_runs_beside_a_writer_and_vacuum_full_waits() {
    let db = db().await;
    let _s = setup(&db, &["CREATE TABLE t (id INT PRIMARY KEY, v TEXT)", "INSERT INTO t (id, v) VALUES (1, 'a')"]).await;
    let mut w = session(&db);
    ok(&db, &mut w, "BEGIN").await;
    ok(&db, &mut w, "INSERT INTO t (id, v) VALUES (2, 'b')").await;

    let plain = spawn(&db, session(&db), "VACUUM t");
    let (_, out, took) = finish("VACUUM beside a writer", plain).await;
    out.expect("VACUUM beside a writer");
    assert!(took < SETTLE * 5, "plain VACUUM waited {took:?} for a writer");

    let full = spawn(&db, session(&db), "VACUUM FULL t");
    tokio::time::sleep(SETTLE).await;
    assert!(!full.is_finished(), "VACUUM FULL ran beside a writer");
    ok(&db, &mut w, "COMMIT").await;
    let (_, out, _) = finish("VACUUM FULL after the writer", full).await;
    out.expect("VACUUM FULL after the writer");
    let mut s = session(&db);
    assert_eq!(ok(&db, &mut s, "SELECT id FROM t").await, 2);
}

/// VACUUM FULL waits for a snapshot's (or a branch copy's) reading of the
/// files with the table free: rows are read and written meanwhile, and it
/// runs once the copy is done. A copy that begins while it waits for the
/// table's lock is waited for the same way.
///
/// Mutation: `vacuum_full_lock` takes the lock first and then waits for the
/// permit (the INSERT waits for the copy).
#[cfg(feature = "s3_backup")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn vacuum_full_leaves_the_table_free_while_a_copy_reads_the_files() {
    let db = db().await;
    let mut s = setup(&db, &["CREATE TABLE t (id INT PRIMARY KEY)", "INSERT INTO t (id) VALUES (1)"]).await;
    let mut w = session(&db);
    let hold = || async {
        tokio::time::timeout(BOUND, crate::core::backup::hold_compaction_gate()).await.expect("the gate is held elsewhere")
    };
    for (id, copy_first) in [(2, true), (3, false)] {
        let (copying, full) = if copy_first {
            let copying = hold().await;
            (copying, spawn(&db, session(&db), "VACUUM FULL t"))
        } else {
            // Behind a block's write first; the copy begins during that wait.
            ok(&db, &mut w, "BEGIN").await;
            ok(&db, &mut w, "INSERT INTO t (id) VALUES (100)").await;
            let full = spawn(&db, session(&db), "VACUUM FULL t");
            tokio::time::sleep(SETTLE).await;
            let copying = hold().await;
            ok(&db, &mut w, "COMMIT").await;
            (copying, full)
        };
        tokio::time::sleep(SETTLE).await;
        let written = tokio::time::timeout(BOUND, async {
            ok(&db, &mut s, &format!("INSERT INTO t (id) VALUES ({id})")).await;
            ok(&db, &mut s, "SELECT id FROM t").await
        })
        .await;
        let waited = !full.is_finished();
        drop(copying);
        assert!(written.expect("the table was stopped while a copy read the files") >= 2);
        assert!(waited, "VACUUM FULL ran beside a copy");
        let (_, out, _) = finish("VACUUM FULL after the copy", full).await;
        out.expect("VACUUM FULL after the copy");
    }
    assert_eq!(ok(&db, &mut s, "SELECT id FROM t").await, 4);
}

/// A bare VACUUM takes each table under an owner of its own and gives it
/// back when it moves on: while it waits on the last table (held by a
/// block), the tables it has done are free, so another session takes ACCESS
/// EXCLUSIVE on one at once.
///
/// Mutation: `VacuumOwner`'s drop does not release its owner (the done
/// table stays locked until the VACUUM ends; NOWAIT fails with 55P03).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bare_vacuum_gives_each_table_back() {
    let db = db().await;
    let _s = setup(
        &db,
        &["CREATE TABLE va (id INT PRIMARY KEY)", "CREATE TABLE vz (id INT PRIMARY KEY)", "INSERT INTO va (id) VALUES (1)"],
    )
    .await;
    // Tables are vacuumed in name order: `va` first, then a wait on `vz`.
    let mut h = session(&db);
    ok(&db, &mut h, "BEGIN").await;
    ok(&db, &mut h, "LOCK TABLE vz IN ACCESS EXCLUSIVE MODE").await;
    let vacuum = spawn(&db, session(&db), "VACUUM");
    tokio::time::sleep(SETTLE).await;
    assert!(!vacuum.is_finished(), "VACUUM did not wait on the locked table");
    let mut other = session(&db);
    ok(&db, &mut other, "BEGIN").await;
    let took = send(&db, &mut other, "LOCK TABLE va IN ACCESS EXCLUSIVE MODE NOWAIT").await;
    took.expect("a table the bare VACUUM had finished was still locked");
    ok(&db, &mut other, "COMMIT").await;
    ok(&db, &mut h, "COMMIT").await;
    let (_, out, _) = finish("VACUUM", vacuum).await;
    out.expect("VACUUM after the block");
}

/// A partitioned table's metadata DDL (phase 3 P1) takes ACCESS EXCLUSIVE
/// on its logical name, so it waits behind a block that read the table and
/// runs once it ends; what its arm refuses (0A000: a key column made
/// nullable, a UNIQUE without every key column) is refused at once, taking
/// no lock. DROP of it waits, and drops.
///
/// Mutations: `refused_on_a_partitioned_table` answers false (the refused
/// ALTER waits for the reader first); `relation_for` locking a partition's
/// name instead of the logical one (the CREATE INDEX runs beside the
/// reader).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn partitioned_ddl_waits_for_readers_and_its_refusals_take_no_lock() {
    let dir = tempfile::tempdir().unwrap();
    let _ = crate::MAX_PERMITS_THREADS.set(4);
    let _ = crate::BATCH_SIZE.set(512);
    let db = Arc::new(Database::new_named(&dir.path().to_string_lossy(), false, "ddl_part").await);
    let _s = setup(
        &db,
        &["CREATE TABLE pt (tenant_id BIGINT NOT NULL, id BIGINT NOT NULL, v BIGINT, PRIMARY KEY (tenant_id, id)) \
           PARTITION BY HASH (tenant_id) PARTITIONS 4",
          "INSERT INTO pt (tenant_id, id, v) VALUES (1, 1, 1), (2, 2, 2)"],
    )
    .await;
    let mut r = reader(&db, "pt").await;
    for (sql, code) in [
        ("ALTER TABLE pt ALTER COLUMN tenant_id DROP NOT NULL", "42P16"),
        ("ALTER TABLE pt ADD CONSTRAINT pt_u UNIQUE (v)", "0A000"),
    ] {
        let refused = spawn(&db, session(&db), sql);
        let (_, out, took) = finish(sql, refused).await;
        let e = out.expect_err(sql);
        assert_eq!(sqlstate_of(&e), code, "{sql}: {e}");
        assert!(took < SETTLE * 5, "{sql}: waited {took:?} before its refusal");
    }
    let index = spawn(&db, session(&db), "CREATE INDEX pt_v ON pt (v)");
    tokio::time::sleep(SETTLE).await;
    assert!(!index.is_finished(), "CREATE INDEX on a partitioned table ran beside a reader");
    ok(&db, &mut r, "COMMIT").await;
    let (_, out, _) = finish("CREATE INDEX", index).await;
    out.expect("CREATE INDEX after the block");
    ok(&db, &mut r, "BEGIN").await;
    ok(&db, &mut r, "SELECT * FROM pt WHERE v = 2").await;
    let drop_pt = spawn(&db, session(&db), "DROP TABLE pt");
    tokio::time::sleep(SETTLE).await;
    assert!(!drop_pt.is_finished(), "DROP of a partitioned table ran beside a reader");
    ok(&db, &mut r, "COMMIT").await;
    let (_, out, _) = finish("DROP", drop_pt).await;
    out.expect("DROP of the partitioned table");
    drop((r, _s));
    drop(db);
    crate::core::wal::remove_for(&dir.path().to_string_lossy());
}

/// `STORAGE REBALANCE` gives each moved table's ACCESS EXCLUSIVE back once
/// that table's move is done: while it waits on its second table (held by a
/// block), the table it already moved is free, so another session takes
/// ACCESS EXCLUSIVE on it at once (B4 follow-up).
///
/// Mutation: `MoveRelease`'s drop releases nothing (the moved table stays
/// locked to the statement's end; NOWAIT fails with 55P03).
#[cfg(feature = "storage_pools")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rebalance_gives_each_moved_table_back() {
    let dir = tempfile::tempdir().unwrap();
    let second = tempfile::tempdir().unwrap();
    let _ = crate::MAX_PERMITS_THREADS.set(4);
    let _ = crate::BATCH_SIZE.set(512);
    let db = Arc::new(Database::new_named(&dir.path().to_string_lossy(), false, "ddl_rebalance").await);
    let mut statements = Vec::new();
    for name in ["rb_a", "rb_b", "rb_c", "rb_d"] {
        statements.push(format!("CREATE TABLE {name} (id INT PRIMARY KEY)"));
        statements.push(format!("INSERT INTO {name} (id) VALUES (1)"));
    }
    let refs: Vec<&str> = statements.iter().map(String::as_str).collect();
    let _s = setup(&db, &refs).await;
    let second_path = second.path().to_string_lossy().to_string();
    crate::core::storage::sql::execute(&format!("STORAGE ADD LOCATION '{second_path}'"), &db)
        .await
        .unwrap();
    crate::core::storage::sql::execute("STORAGE SET POLICY = 'round-robin'", &db)
        .await
        .unwrap();
    // The plan's order: its lines name each table first.
    let plan = crate::core::storage::sql::execute("STORAGE REBALANCE DRY RUN", &db)
        .await
        .unwrap();
    let moves: Vec<String> = plan
        .iter()
        .filter_map(|line| line.split(' ').next())
        .filter(|t| t.starts_with("rb_"))
        .map(str::to_string)
        .collect();
    assert!(moves.len() >= 2, "the plan moves fewer than two tables: {plan:?}");
    let (first, then) = (&moves[0], &moves[1]);

    // A block holds the second table, so the REBALANCE waits there.
    let mut h = session(&db);
    ok(&db, &mut h, "BEGIN").await;
    ok(&db, &mut h, &format!("LOCK TABLE {then} IN ACCESS SHARE MODE")).await;
    let rebalance = spawn(&db, session(&db), "STORAGE REBALANCE");
    // Until the move has happened, not one settle: on the Windows ARM64
    // runner moving `first` outlasted a settle (CI, 2026-11-23). REBALANCE
    // cannot finish meanwhile, as the block holds `then`.
    let deadline = Instant::now() + Duration::from_secs(60);
    while db.storage.spec_of(first).as_deref() != Some(second_path.as_str()) {
        assert!(!rebalance.is_finished(), "REBALANCE finished while the block held {then}");
        assert!(Instant::now() < deadline, "REBALANCE has not moved {first} before waiting on {then}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    tokio::time::sleep(SETTLE).await;
    assert!(!rebalance.is_finished(), "REBALANCE did not wait on the held table");
    // Given back while REBALANCE still waits on the held table. Asked until it
    // is, not once: the move switches the placement before it releases the
    // table, and on a Windows runner the release had not come yet one settle
    // after the switch. REBALANCE cannot finish meanwhile (the block holds
    // `then`), so a lock taken here was given back before it finished.
    let mut other = session(&db);
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        ok(&db, &mut other, "BEGIN").await;
        let took = send(&db, &mut other, &format!("LOCK TABLE {first} IN ACCESS EXCLUSIVE MODE NOWAIT")).await;
        assert!(!rebalance.is_finished(), "REBALANCE finished while the block held {then}");
        match took {
            Ok(_) => break,
            Err(e) => {
                ok(&db, &mut other, "ROLLBACK").await;
                assert!(Instant::now() < deadline, "a table REBALANCE had already moved was still locked: {e:?}");
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
    }
    ok(&db, &mut other, "COMMIT").await;
    ok(&db, &mut h, "COMMIT").await;
    let (_, out, _) = finish("REBALANCE", rebalance).await;
    out.expect("REBALANCE after the block");
    drop((h, other, _s));
    drop(db);
    crate::core::wal::remove_for(&dir.path().to_string_lossy());
    crate::core::wal::remove_for(&second_path);
}
