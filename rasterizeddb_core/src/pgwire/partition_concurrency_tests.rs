//! Statements on a range-partitioned or an analytics table beside others
//! that make and drop its partitions: writers of rows that span partitions
//! never wait where neither the deadlock check nor a timeout finds them, and
//! a read has all of what another statement wrote or none of it.

use std::time::Duration;

use super::correlated_subquery_tests::pg_rows;
use super::owner_tests::{Session, ok, send, session};
use super::*;
use crate::core::mvcc::owner::{OwnerKind, StatementOwner};
use crate::core::mvcc::table_locks::{LockOwner, TableMode};

/// Long enough for a statement that does not wait to have finished.
const SETTLE: Duration = Duration::from_millis(600);
/// The bound on anything that should finish.
const BOUND: Duration = Duration::from_secs(30);

async fn db() -> Arc<Database> {
    crate::replication::test_support::in_memory_database().await
}

type Running = tokio::task::JoinHandle<(Session, Result<usize, String>)>;

fn spawn(db: &Arc<Database>, mut s: Session, sql: &str) -> Running {
    let (db, sql) = (db.clone(), sql.to_string());
    tokio::spawn(async move {
        let out = send(&db, &mut s, &sql).await;
        (s, out)
    })
}

async fn within<T>(what: &str, f: impl std::future::Future<Output = T>) -> T {
    tokio::time::timeout(BOUND, f).await.unwrap_or_else(|_| panic!("{what}: did not finish within {BOUND:?}"))
}

async fn keyed(db: &Arc<Database>, name: &str) -> Session {
    let mut s = session(db);
    ok(db, &mut s, &format!("CREATE ANALYTICS TABLE {name} (ts TIMESTAMPTZ NOT NULL, k INT, v BIGINT, PRIMARY KEY (ts, k)) WITH (partition_interval = '1 day')")).await;
    ok(db, &mut s, &format!("INSERT INTO {name} VALUES ('2026-01-01 00:00:00+00', 1, 1)")).await;
    s
}

fn upsert(name: &str, days: &[u32]) -> String {
    let rows: Vec<String> = days.iter().map(|d| format!("('2026-01-{d:02} 00:00:00+00', 1, 1)")).collect();
    format!("INSERT INTO {name} VALUES {} ON CONFLICT (ts, k) DO UPDATE SET v = {name}.v + excluded.v", rows.join(", "))
}

/// A statement that made a partition and then waits for a row of another one
/// holds nothing on the partition it made: the transaction it waits for may
/// write there. It held ACCESS EXCLUSIVE to its end, and as its row wait was
/// another node of the wait-for graph than its table locks, the two waited
/// for each other for ever.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn upserts_across_a_partition_being_made_do_not_wait_for_ever() {
    let db = db().await;
    let mut x = keyed(&db, "up").await;
    ok(&db, &mut x, "BEGIN").await;
    ok(&db, &mut x, &upsert("up", &[1])).await;
    let y = spawn(&db, session(&db), &upsert("up", &[1, 2]));
    tokio::time::sleep(SETTLE).await;
    assert!(!y.is_finished(), "the second upsert did not wait for the first one's row");
    within("a write to the partition the waiting statement made", ok(&db, &mut x, &upsert("up", &[2]))).await;
    ok(&db, &mut x, "COMMIT").await;
    let (_, out) = within("the waiting upsert", y).await.unwrap();
    out.unwrap();
    assert_eq!(pg_rows(&db, &mut x, "SELECT sum(v)::text, count(*)::text FROM up").await[0], [Some("5".into()), Some("2".into())]);
}

/// Two blocks that each hold a row the other's statement needs, one of them
/// through a statement of two partitions: 40P01 for one, and the other goes
/// on. The statement's row wait and its table locks are one node.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cycle_through_a_statement_of_several_partitions_is_found() {
    let db = db().await;
    let mut x = keyed(&db, "cy").await;
    ok(&db, &mut x, "BEGIN").await;
    ok(&db, &mut x, &upsert("cy", &[1])).await;
    // Holds ROW EXCLUSIVE on the table for its own statement, and waits for
    // the row; `x` then waits for that lock.
    let y = spawn(&db, session(&db), &upsert("cy", &[1, 2]));
    tokio::time::sleep(SETTLE).await;
    let (outcome, y) = within("the deadlock", async {
        let locked = send(&db, &mut x, "LOCK TABLE cy IN SHARE MODE").await;
        let _ = send(&db, &mut x, "ROLLBACK").await;
        (locked, y.await.unwrap().1)
    })
    .await;
    let failures = [&outcome, &y].into_iter().filter_map(|r| r.as_ref().err()).collect::<Vec<_>>();
    assert_eq!(failures.len(), 1, "{failures:?}");
    assert!(failures[0].contains("40P01"), "{failures:?}");
}

/// The wait of the session that makes a partition beside a statement, and
/// the wait of the next statement for its turn, end by `lock_timeout`, by
/// `statement_timeout` and with the lock that is waited for.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn making_a_partition_waits_as_any_lock_does() {
    let db = db().await;
    let mut s = keyed(&db, "mk").await;
    // The name of the partition to be made, taken by someone else.
    let other = StatementOwner { owner: LockOwner::autocommit(db.transactions.begin_owner()).unwrap(), kind: OwnerKind::Statement };
    db.lock_table("mk_p20260102", Some(other), TableMode::AccessExclusive).await.unwrap();
    let first = spawn(&db, session(&db), &upsert("mk", &[2]));
    tokio::time::sleep(SETTLE).await;
    assert!(!first.is_finished());
    // The next one waits for the first one's turn.
    ok(&db, &mut s, "SET lock_timeout = '300ms'").await;
    let e = within("lock_timeout", send(&db, &mut s, &upsert("mk", &[2]))).await.unwrap_err();
    assert!(e.contains("55P03"), "{e}");
    ok(&db, &mut s, "SET lock_timeout = 0").await;
    ok(&db, &mut s, "SET statement_timeout = '500ms'").await;
    let e = within("statement_timeout", send(&db, &mut s, &upsert("mk", &[2]))).await.unwrap_err();
    assert!(e.contains("57014"), "{e}");
    db.row_locks.release_owner(other.owner);
    within("the first statement", first).await.unwrap().1.unwrap();
    // The maker itself, by its statement's timeout.
    let other = StatementOwner { owner: LockOwner::autocommit(db.transactions.begin_owner()).unwrap(), kind: OwnerKind::Statement };
    db.lock_table("mk_p20260103", Some(other), TableMode::AccessExclusive).await.unwrap();
    let e = within("statement_timeout of the maker", send(&db, &mut s, &upsert("mk", &[3]))).await.unwrap_err();
    assert!(e.contains("57014"), "{e}");
    db.row_locks.release_owner(other.owner);
    ok(&db, &mut s, "SET statement_timeout = 0").await;
    within("after them", ok(&db, &mut s, &upsert("mk", &[3]))).await;
    assert_eq!(pg_rows(&db, &mut s, "SELECT count(*)::text FROM mk").await[0][0].as_deref(), Some("3"));
}

/// Many statements over the same two days while the days go by.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_upserts_over_new_partitions_all_finish() {
    let db = db().await;
    let mut s = keyed(&db, "ma").await;
    let mut tasks = Vec::new();
    for _ in 0..6 {
        let (db, mut s) = (db.clone(), session(&db));
        tasks.push(tokio::spawn(async move {
            let mut added = 0u64;
            for day in 2..12 {
                for order in [[day, day + 1], [day + 1, day]] {
                    // Each by itself: they meet in crossed orders by the
                    // dozen, and every deadlock takes a second to be found,
                    // here as in PostgreSQL.
                    match within("an upsert", send(&db, &mut s, &upsert("ma", &order))).await {
                        Ok(_) => added += 2,
                        Err(e) => assert!(e.contains("40P01") || e.contains("40001"), "{e}"),
                    }
                }
            }
            added
        }));
    }
    let mut added = 1;
    for task in tasks {
        added += task.await.unwrap();
    }
    assert_eq!(pg_rows(&db, &mut s, "SELECT sum(v)::text FROM ma").await[0][0], Some(added.to_string()));
}

/// A `DROP` that waited for the `CREATE` of a partition takes it out of its
/// parent too, in a block as well: the table went and stayed listed, and no
/// statement on the parent ran again. Under a snapshot from before, it is
/// refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dropped_partition_that_was_waited_for_is_not_listed() {
    let db = db().await;
    let mut x = session(&db);
    for (t, begin, refused) in [("da", "", false), ("dc", "BEGIN", false), ("dr", "BEGIN ISOLATION LEVEL REPEATABLE READ", true)] {
        ok(&db, &mut x, &format!("CREATE TABLE {t} (a INT, b INT) PARTITION BY RANGE (a)")).await;
        ok(&db, &mut x, &format!("CREATE TABLE {t}1 PARTITION OF {t} FOR VALUES FROM (0) TO (10)")).await;
        ok(&db, &mut x, "BEGIN").await;
        ok(&db, &mut x, &format!("CREATE TABLE {t}2 PARTITION OF {t} FOR VALUES FROM (10) TO (20)")).await;
        let mut y = session(&db);
        if !begin.is_empty() {
            ok(&db, &mut y, begin).await;
            ok(&db, &mut y, &format!("SELECT count(*) FROM {t}")).await;
        }
        let drop = spawn(&db, y, &format!("DROP TABLE IF EXISTS {t}2"));
        tokio::time::sleep(SETTLE).await;
        assert!(!drop.is_finished(), "{t}: the DROP did not wait");
        ok(&db, &mut x, "COMMIT").await;
        let (mut y, out) = within("the DROP", drop).await.unwrap();
        match refused {
            true => assert!(out.as_ref().is_err_and(|e| e.contains("40001")), "{t}: {out:?}"),
            false => assert!(out.is_ok(), "{t}: {out:?}"),
        }
        if !begin.is_empty() {
            let _ = send(&db, &mut y, if refused { "ROLLBACK" } else { "COMMIT" }).await;
        }
        assert_eq!(pg_rows(&db, &mut x, &format!("SELECT count(*)::text FROM {t}")).await[0][0].as_deref(), Some("0"), "{t}");
        let stored = send(&db, &mut x, &format!("INSERT INTO {t} VALUES (15, 1)")).await;
        assert_eq!(stored.is_ok(), refused, "{t}: {stored:?}");
    }
}

/// What a block undoes of a `CREATE TABLE` that waited for the name is its
/// own table and no other's.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_create_that_waited_undoes_its_own_table() {
    let db = db().await;
    let (mut x, mut y) = (session(&db), session(&db));
    ok(&db, &mut x, "CREATE TABLE un (a INT)").await;
    ok(&db, &mut x, "BEGIN").await;
    ok(&db, &mut x, "DROP TABLE un").await;
    ok(&db, &mut y, "BEGIN").await;
    let made = spawn(&db, y, "CREATE TABLE un (b INT)");
    tokio::time::sleep(SETTLE).await;
    ok(&db, &mut x, "COMMIT").await;
    let (mut y, out) = within("the CREATE", made).await.unwrap();
    out.unwrap();
    ok(&db, &mut y, "ROLLBACK").await;
    let e = send(&db, &mut x, "SELECT * FROM un").await.unwrap_err();
    assert!(e.contains("42P01"), "{e}");
}

/// Two blocks whose rows need the same new partition, and which each come to
/// make it themselves: the second finds the first one's. It failed on the
/// name, and its undo took the first one's table.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_blocks_that_make_one_partition_share_it() {
    let db = db().await;
    let mut s = keyed(&db, "tw").await;
    let other = StatementOwner { owner: LockOwner::autocommit(db.transactions.begin_owner()).unwrap(), kind: OwnerKind::Statement };
    db.lock_table("tw_p20260102", Some(other), TableMode::AccessExclusive).await.unwrap();
    let mut blocks = Vec::new();
    for k in 1..3 {
        let (db, mut s) = (db.clone(), session(&db));
        blocks.push(tokio::spawn(async move {
            ok(&db, &mut s, "BEGIN").await;
            let stored = send(&db, &mut s, &format!("INSERT INTO tw VALUES ('2026-01-02 00:00:00+00', {k}, 1)")).await;
            let _ = send(&db, &mut s, "COMMIT").await;
            stored
        }));
    }
    // Longer than the two of them wait beside their statements.
    tokio::time::sleep(Duration::from_millis(7_000)).await;
    db.row_locks.release_owner(other.owner);
    for block in blocks {
        within("a block", block).await.unwrap().unwrap();
    }
    assert_eq!(pg_rows(&db, &mut s, "SELECT count(*)::text FROM tw").await[0][0].as_deref(), Some("3"));
}

/// A row whose partition another block drops: 40001, and by then the parent
/// has no place for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_insert_whose_partition_is_dropped_meanwhile_may_be_run_again() {
    let db = db().await;
    let mut x = session(&db);
    ok(&db, &mut x, "CREATE TABLE gi (a INT) PARTITION BY RANGE (a)").await;
    ok(&db, &mut x, "CREATE TABLE gi1 PARTITION OF gi FOR VALUES FROM (0) TO (10)").await;
    ok(&db, &mut x, "BEGIN").await;
    ok(&db, &mut x, "DROP TABLE gi1").await;
    let stored = spawn(&db, session(&db), "INSERT INTO gi VALUES (1)");
    tokio::time::sleep(SETTLE).await;
    assert!(!stored.is_finished(), "the INSERT did not wait");
    ok(&db, &mut x, "COMMIT").await;
    let (mut y, out) = within("the INSERT", stored).await.unwrap();
    assert!(out.as_ref().is_err_and(|e| e.contains("40001")), "{out:?}");
    let again = send(&db, &mut y, "INSERT INTO gi VALUES (1)").await.unwrap_err();
    assert!(again.contains("23514"), "{again}");
}

/// A MERGE looks for the partition once it has waited, and finds none.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_merge_whose_partition_is_dropped_meanwhile_finds_no_place() {
    let db = db().await;
    let mut x = session(&db);
    ok(&db, &mut x, "CREATE TABLE gm (a INT) PARTITION BY RANGE (a)").await;
    ok(&db, &mut x, "CREATE TABLE gm1 PARTITION OF gm FOR VALUES FROM (0) TO (10)").await;
    ok(&db, &mut x, "BEGIN").await;
    ok(&db, &mut x, "DROP TABLE gm1").await;
    let merge = "MERGE INTO gm USING (VALUES (1)) AS s(a) ON gm.a = s.a WHEN NOT MATCHED THEN INSERT (a) VALUES (s.a)";
    let stored = spawn(&db, session(&db), merge);
    tokio::time::sleep(SETTLE).await;
    assert!(!stored.is_finished(), "the MERGE did not wait");
    ok(&db, &mut x, "COMMIT").await;
    let (_, out) = within("the MERGE", stored).await.unwrap();
    assert!(out.as_ref().is_err_and(|e| e.contains("23514")), "{out:?}");
}

/// A partitioned table made in a block over a name another block drops waits
/// for that block, and goes with its own ROLLBACK as a plain table does.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_partitioned_table_over_a_name_being_dropped_is_rolled_back() {
    let db = db().await;
    let mut x = session(&db);
    ok(&db, &mut x, "CREATE TABLE pn (a INT)").await;
    ok(&db, &mut x, "BEGIN").await;
    ok(&db, &mut x, "DROP TABLE pn").await;
    let mut y = session(&db);
    ok(&db, &mut y, "BEGIN").await;
    let made = spawn(&db, y, "CREATE TABLE pn (a INT) PARTITION BY RANGE (a)");
    tokio::time::sleep(SETTLE).await;
    assert!(!made.is_finished(), "the CREATE did not wait for the DROP");
    ok(&db, &mut x, "COMMIT").await;
    let (mut y, out) = within("the CREATE", made).await.unwrap();
    out.unwrap();
    ok(&db, &mut y, "ROLLBACK").await;
    let e = send(&db, &mut x, "SELECT * FROM pn").await.unwrap_err();
    assert!(e.contains("42P01"), "{e}");
}

/// `DROP TABLE IF EXISTS t; CREATE TEMP TABLE t` in blocks beside each other:
/// a name no table has is not kept locked, written in a function too. One
/// the block renamed a table from is.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_block_keeps_no_lock_on_a_name_it_found_no_table_under() {
    let db = db().await;
    let mut x = session(&db);
    ok(&db, &mut x, "CREATE TABLE was (a INT)").await;
    ok(&db, &mut x, "CREATE FUNCTION gone() RETURNS INT LANGUAGE plpgsql AS $$ BEGIN DROP TABLE IF EXISTS nn; RETURN 1; END $$").await;
    for dropped in ["DROP TABLE IF EXISTS nn", "SELECT gone()"] {
        ok(&db, &mut x, "BEGIN").await;
        ok(&db, &mut x, dropped).await;
        let (_, out) = within("a DROP beside it", spawn(&db, session(&db), "DROP TABLE IF EXISTS nn")).await.unwrap();
        out.unwrap();
        ok(&db, &mut x, "COMMIT").await;
    }
    ok(&db, &mut x, "BEGIN").await;
    ok(&db, &mut x, "ALTER TABLE was RENAME TO now_is").await;
    ok(&db, &mut x, "DROP TABLE IF EXISTS was").await;
    let made = spawn(&db, session(&db), "CREATE TABLE was (b INT)");
    tokio::time::sleep(SETTLE).await;
    assert!(!made.is_finished(), "the CREATE did not wait for the rename");
    ok(&db, &mut x, "ROLLBACK").await;
    let (_, out) = within("the CREATE", made).await.unwrap();
    assert!(out.is_err_and(|e| e.contains("42P07")));
    ok(&db, &mut x, "SELECT a FROM was").await;
}

/// `CREATE TABLE IF NOT EXISTS` of a table that is there waits for none of
/// its readers and writers and keeps nothing on it. While another block makes
/// the table, it waits for that block.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn create_if_not_exists_of_a_table_that_is_there_takes_no_lock() {
    let db = db().await;
    let mut x = session(&db);
    ok(&db, &mut x, "CREATE TABLE lk (a INT)").await;
    ok(&db, &mut x, "BEGIN").await;
    ok(&db, &mut x, "INSERT INTO lk VALUES (1)").await;
    let mut y = session(&db);
    within("in a statement of its own", ok(&db, &mut y, "CREATE TABLE IF NOT EXISTS lk (a INT)")).await;
    ok(&db, &mut y, "BEGIN").await;
    within("in a block", ok(&db, &mut y, "CREATE TABLE IF NOT EXISTS lk (a INT)")).await;
    within("a write beside it", ok(&db, &mut x, "INSERT INTO lk VALUES (2)")).await;
    ok(&db, &mut x, "COMMIT").await;
    within("a change of it beside the block", ok(&db, &mut x, "ALTER TABLE lk ADD COLUMN b INT")).await;
    ok(&db, &mut y, "COMMIT").await;
    for (end, there) in [("COMMIT", true), ("ROLLBACK", false)] {
        ok(&db, &mut x, "BEGIN").await;
        ok(&db, &mut x, "DROP TABLE IF EXISTS made").await;
        ok(&db, &mut x, "CREATE TABLE made (a INT)").await;
        ok(&db, &mut y, "BEGIN").await;
        let wait = spawn(&db, y, "CREATE TABLE IF NOT EXISTS made (b INT)");
        tokio::time::sleep(SETTLE).await;
        assert!(!wait.is_finished(), "it did not wait for the block that makes the table");
        ok(&db, &mut x, end).await;
        let (back, out) = within("the CREATE", wait).await.unwrap();
        y = back;
        out.unwrap();
        ok(&db, &mut y, if there { "SELECT a FROM made" } else { "SELECT b FROM made" }).await;
        if there {
            within("a write beside the block", ok(&db, &mut x, "INSERT INTO made VALUES (1)")).await;
        }
        ok(&db, &mut y, "COMMIT").await;
        ok(&db, &mut x, "DROP TABLE made").await;
    }
}

/// The statements that are the first to need a catalogue's table, at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_first_objects_of_a_kind_are_made_beside_each_other() {
    let db = db().await;
    let made: Vec<Running> = (0..6).map(|i| spawn(&db, session(&db), &format!("CREATE DOMAIN first{i} AS INT CHECK (VALUE > 0)"))).collect();
    for one in made {
        within("a CREATE DOMAIN", one).await.unwrap().1.unwrap();
    }
}

/// How a read is made, and how its count comes back.
#[derive(Clone, Copy)]
enum Read {
    /// The query's one value.
    Value(&'static str),
    /// Statements, and the query that counts what they stored.
    Stored(&'static [&'static str], &'static str),
}

/// A table of three rows in one partition, `{t}`, read by `read` while
/// another statement commits: the read is stopped as it first asks for the
/// partition's lock, `meanwhile` runs, and it goes on. What it counted.
async fn read_across(db: &Arc<Database>, t: &str, read: Read, meanwhile: &[&str]) -> String {
    let named = |sql: &str| sql.replace("{t}", t);
    let mut w = session(db);
    let mut r = session(db);
    let prepare: &[&str] = match read {
        Read::Value(sql) if sql.starts_with("EXECUTE") => &["PREPARE pq AS SELECT count(*)::text FROM {t} WHERE a >= $1"],
        Read::Stored(..) => &["CREATE TABLE {t}_rows (a BIGINT)", "CREATE TABLE {t}_cols (a BIGINT) USING columnar"],
        _ => &[],
    };
    for sql in prepare {
        ok(db, &mut r, &named(sql)).await;
    }
    let park = crate::core::database::table_for::test_hooks::park_next(&format!("{t}_p20260101"));
    let running = {
        let db = db.clone();
        let (sqls, count): (Vec<String>, String) = match read {
            Read::Value(sql) => (Vec::new(), named(sql)),
            Read::Stored(sqls, count) => (sqls.iter().map(|s| named(s)).collect(), named(count)),
        };
        tokio::spawn(async move {
            for sql in &sqls {
                ok(&db, &mut r, sql).await;
            }
            pg_rows(&db, &mut r, &count).await[0][0].clone().unwrap_or_default()
        })
    };
    within("the read's first lock", park.arrived()).await;
    for sql in meanwhile {
        within(sql, ok(db, &mut w, &named(sql))).await;
    }
    park.release();
    within("the read", running).await.unwrap()
}

const READS: &[Read] = &[
    Read::Value("SELECT count(*)::text FROM {t}"),
    Read::Value("SELECT count(*)::text FROM {t} WHERE a > 0"),
    Read::Value("SELECT count(*)::text FROM (SELECT a FROM {t} ORDER BY a) q"),
    Read::Value("WITH w AS (SELECT a FROM {t}) SELECT count(*)::text FROM w"),
    Read::Value("WITH one AS (SELECT 1 AS x), w AS (SELECT a, x FROM {t}, one) SELECT count(*)::text FROM w"),
    Read::Value("SELECT count(*)::text FROM {t} JOIN ones ON ones.x <= {t}.a"),
    Read::Value("EXECUTE pq(0)"),
    Read::Stored(&["INSERT INTO {t}_rows SELECT a FROM {t}"], "SELECT count(*)::text FROM {t}_rows"),
    Read::Stored(&["INSERT INTO {t}_rows SELECT a FROM {t} WHERE a > 0 ORDER BY a"], "SELECT count(*)::text FROM {t}_rows"),
    Read::Stored(&["INSERT INTO {t}_rows WITH w AS (SELECT a FROM {t}) SELECT a FROM w"], "SELECT count(*)::text FROM {t}_rows"),
    Read::Stored(&["INSERT INTO {t}_cols SELECT a FROM {t}"], "SELECT count(*)::text FROM {t}_cols"),
    Read::Stored(&["CREATE TABLE {t}_as AS SELECT a FROM {t}"], "SELECT count(*)::text FROM {t}_as"),
    Read::Stored(&["CREATE VIEW {t}_v AS SELECT a FROM {t}", "INSERT INTO {t}_cols SELECT a FROM {t}_v"], "SELECT count(*)::text FROM {t}_cols"),
    Read::Stored(
        &["EXPORT CRDB FROM {t} INTO {t}_pieces", "CREATE TABLE {t}_back (ts TIMESTAMPTZ, a BIGINT) USING columnar", "IMPORT CRDB INTO {t}_back FROM {t}_pieces"],
        "SELECT count(*)::text FROM {t}_back",
    ),
];

async fn days(db: &Arc<Database>, t: &str) {
    let mut s = session(db);
    ok(db, &mut s, &format!("CREATE ANALYTICS TABLE {t} (ts TIMESTAMPTZ NOT NULL, a BIGINT) WITH (partition_interval = '1 day')")).await;
    ok(db, &mut s, &format!("INSERT INTO {t} SELECT TIMESTAMPTZ '2026-01-01 00:00:00+00', g FROM generate_series(1, 3) g")).await;
}

/// A statement commits rows into the partition a read has listed and into
/// partitions it has not: the read has all of them or none. It had those of
/// the partition there was.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_read_beside_a_statement_that_makes_partitions_sees_all_of_it_or_none() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE ones (x INT)").await;
    ok(&db, &mut s, "INSERT INTO ones VALUES (1)").await;
    for (i, read) in READS.iter().enumerate() {
        let t = format!("al{i}");
        days(&db, &t).await;
        let load = "INSERT INTO {t} SELECT TIMESTAMPTZ '2026-01-01 00:00:00+00' + g * INTERVAL '6 hours', g + 1 FROM generate_series(0, 19) g";
        let seen = read_across(&db, &t, *read, &[load]).await;
        let sql = match read {
            Read::Value(sql) => sql,
            Read::Stored(sqls, _) => sqls[0],
        };
        assert!(seen == "3" || seen == "23", "{sql}: {seen} rows of 3 and then 23");
    }
}

/// A transaction drops the partition a read has listed and writes to
/// another: the read is of before it, or of after it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_read_beside_a_dropped_partition_sees_one_moment() {
    let db = db().await;
    for (i, read) in READS.iter().enumerate().filter(|(i, _)| [0, 1, 3, 6, 7, 10, 11].contains(i)) {
        let t = format!("dr{i}");
        days(&db, &t).await;
        let mut s = session(&db);
        ok(&db, &mut s, &format!("INSERT INTO {t} VALUES ('2026-01-02 00:00:00+00', 1), ('2026-01-02 00:00:00+00', 2)")).await;
        let meanwhile = ["BEGIN", "INSERT INTO {t} VALUES ('2026-01-02 00:00:00+00', 3), ('2026-01-05 00:00:00+00', 3)", "DROP TABLE {t}_p20260101", "COMMIT"];
        let seen = read_across(&db, &t, *read, &meanwhile).await;
        assert!(seen == "5" || seen == "4", "read {i}: {seen} rows of 5 and then 4");
    }
}

/// A read inside a block, at both levels: `READ COMMITTED` as a statement
/// of its own, `REPEATABLE READ` as of the block's first.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_read_in_a_block_sees_all_of_a_statement_or_none() {
    let db = db().await;
    for (t, level, want) in [("rc", "READ COMMITTED", "23"), ("rr", "REPEATABLE READ", "3")] {
        days(&db, t).await;
        let mut r = session(&db);
        ok(&db, &mut r, &format!("BEGIN ISOLATION LEVEL {level}")).await;
        let count = format!("SELECT count(*)::text FROM {t}");
        assert_eq!(pg_rows(&db, &mut r, &count).await[0][0].as_deref(), Some("3"));
        let mut w = session(&db);
        ok(&db, &mut w, &format!("INSERT INTO {t} SELECT TIMESTAMPTZ '2026-01-01 00:00:00+00' + g * INTERVAL '6 hours', g + 1 FROM generate_series(0, 19) g")).await;
        assert_eq!(pg_rows(&db, &mut r, &count).await[0][0].as_deref(), Some(want), "{level}");
        // Its own rows, in a partition it makes, too.
        ok(&db, &mut r, &format!("INSERT INTO {t} VALUES ('2026-03-01 00:00:00+00', 9)")).await;
        let own = (want.parse::<u32>().unwrap() + 1).to_string();
        assert_eq!(pg_rows(&db, &mut r, &count).await[0][0].as_deref(), Some(own.as_str()), "{level}");
        ok(&db, &mut r, "COMMIT").await;
    }
}

/// A write to several partitions fed by a derived table, outside a block:
/// the derived table's rows are those of the block it runs in, opened after
/// the statement's snapshot was taken, and it wrote nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_to_several_partitions_reads_its_derived_table() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE ev (id INT, d DATE, v INT) PARTITION BY RANGE (d)").await;
    ok(&db, &mut s, "CREATE TABLE ev_1 PARTITION OF ev FOR VALUES FROM ('2026-01-01') TO ('2026-02-01')").await;
    ok(&db, &mut s, "CREATE TABLE ev_2 PARTITION OF ev FOR VALUES FROM ('2026-02-01') TO ('2026-03-01')").await;
    ok(&db, &mut s, "INSERT INTO ev VALUES (1, '2026-01-05', 1), (1, '2026-02-05', 1), (2, '2026-02-06', 1)").await;
    ok(&db, &mut s, "UPDATE ev SET v = q.v FROM (SELECT 1 AS id, 9 AS v) q WHERE ev.id = q.id").await;
    assert_eq!(pg_rows(&db, &mut s, "SELECT sum(v)::text FROM ev").await[0][0].as_deref(), Some("19"));
    ok(&db, &mut s, "DELETE FROM ev USING (SELECT 1 AS id) q WHERE ev.id = q.id").await;
    assert_eq!(pg_rows(&db, &mut s, "SELECT count(*)::text FROM ev").await[0][0].as_deref(), Some("1"));
}

/// A write of a partitioned table that reads the table reads it as it was
/// before the statement, whichever partition is being written: the second
/// partition's statement read what the first had written.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_that_reads_its_own_parent_reads_it_as_it_was() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE ev (id INT, d DATE, v INT, PRIMARY KEY (id, d)) PARTITION BY RANGE (d)").await;
    ok(&db, &mut s, "CREATE TABLE ev_1 PARTITION OF ev FOR VALUES FROM ('2026-01-01') TO ('2026-02-01')").await;
    ok(&db, &mut s, "CREATE TABLE ev_2 PARTITION OF ev FOR VALUES FROM ('2026-02-01') TO ('2026-03-01')").await;
    let sum = "SELECT count(*)::text || ' ' || COALESCE(sum(v), 0)::text FROM ev";
    // As PostgreSQL 18 answers each, over (1, Jan, 1), (1, Feb, 1), (2, Feb, 1).
    let writes = [
        ("UPDATE ev SET v = v + (SELECT sum(v) FROM ev)", "3 12"),
        ("UPDATE ev SET v = 5 WHERE (SELECT sum(v) FROM ev) = 3", "3 15"),
        ("UPDATE ev SET v = ev.v + q.s FROM (SELECT sum(v) AS s, 0 AS z FROM ev) q WHERE ev.id > q.z", "3 12"),
        ("UPDATE ev SET v = 7 WHERE id IN (SELECT id FROM ev WHERE v = 1)", "3 21"),
        ("UPDATE ev SET v = 9 WHERE NOT EXISTS (SELECT 1 FROM ev o WHERE o.id = ev.id AND o.v = 9)", "3 27"),
        ("UPDATE ev SET v = (SELECT sum(o.v) FROM ev o WHERE o.id = ev.id)", "3 5"),
        ("UPDATE ev SET v = ev.v + o.v FROM ev o WHERE o.id = ev.id AND o.d = '2026-01-05'", "3 5"),
        // Its rows change partition: moved with the values just written.
        ("UPDATE ev SET d = d + 32, v = v + (SELECT sum(v) FROM ev) WHERE d < '2026-02-01'", "3 6"),
        ("DELETE FROM ev WHERE (SELECT count(*) FROM ev) = 3", "0 0"),
        ("DELETE FROM ev WHERE id IN (SELECT id FROM ev GROUP BY id HAVING count(*) = 2)", "1 1"),
        ("DELETE FROM ev USING ev o WHERE o.id = ev.id AND o.d = '2026-01-05'", "1 1"),
        // Behind a WITH.
        ("WITH q AS (SELECT sum(v) AS s FROM ev) UPDATE ev SET v = v + (SELECT s FROM q)", "3 12"),
        ("WITH q AS (SELECT id, count(*) AS n FROM ev GROUP BY id) UPDATE ev SET v = q.n FROM q WHERE q.id = ev.id", "3 5"),
        ("WITH q AS (SELECT id FROM ev WHERE v = 1), r AS (SELECT id FROM q WHERE id = 1) UPDATE ev SET v = 7 WHERE id IN (SELECT id FROM r)", "3 15"),
        ("WITH q AS (SELECT sum(v) AS s FROM ev) UPDATE ev SET d = d + 32, v = v + (SELECT s FROM q) WHERE d < '2026-02-01'", "3 6"),
        ("WITH q AS (SELECT id FROM ev GROUP BY id HAVING count(*) = 2) DELETE FROM ev USING q WHERE q.id = ev.id", "1 1"),
        ("WITH q AS (SELECT id + 5 AS id, d, v + 1 AS v FROM ev) INSERT INTO ev SELECT id, d, v FROM q", "6 9"),
        ("INSERT INTO ev (id, d, v) WITH q AS (SELECT id, d, v FROM ev) SELECT id + 5, d, 0 FROM q", "6 3"),
    ];
    for in_block in [false, true] {
        for (write, expected) in writes {
            ok(&db, &mut s, "DELETE FROM ev").await;
            if in_block {
                ok(&db, &mut s, "BEGIN").await;
            }
            // In the block, its own rows from before are among what it reads.
            ok(&db, &mut s, "INSERT INTO ev VALUES (1, '2026-01-05', 1), (1, '2026-02-05', 1), (2, '2026-02-06', 1)").await;
            ok(&db, &mut s, write).await;
            let got = pg_rows(&db, &mut s, sum).await[0][0].clone();
            assert_eq!(got.as_deref(), Some(expected), "{write} (in a block: {in_block})");
            if in_block {
                ok(&db, &mut s, "COMMIT").await;
                let got = pg_rows(&db, &mut s, sum).await[0][0].clone();
                assert_eq!(got.as_deref(), Some(expected), "{write} (committed)");
            }
        }
    }
}

/// A WITH item before a write that would give each partition's statement
/// other rows, or write more than once, is run once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_with_item_that_answers_anew_feeds_a_write_of_a_parent_once() {
    let db = db().await;
    let mut s = session(&db);
    days(&db, "wv").await;
    ok(&db, &mut s, "INSERT INTO wv VALUES (TIMESTAMPTZ '2026-01-02 00:00:00+00', 4)").await;
    ok(&db, &mut s, "CREATE TABLE wq (id INT)").await;
    ok(&db, &mut s, "INSERT INTO wq VALUES (1), (4)").await;
    let held = "SELECT count(*)::text, sum(a)::text FROM wv";
    ok(&db, &mut s, "WITH q AS (SELECT random() AS r) UPDATE wv SET a = a + 1 WHERE (SELECT r FROM q) >= 0").await;
    assert_eq!(pg_rows(&db, &mut s, held).await[0], [Some("4".to_string()), Some("14".to_string())]);
    ok(&db, &mut s, "WITH q AS (DELETE FROM wq RETURNING id) DELETE FROM wv USING q WHERE wv.a = q.id").await;
    assert_eq!(pg_rows(&db, &mut s, held).await[0], [Some("3".to_string()), Some("10".to_string())]);
    assert_eq!(pg_rows(&db, &mut s, "SELECT count(*)::text FROM wq").await[0][0].as_deref(), Some("0"));
}

/// Such a write beside another writer of its rows loses no update: replayed
/// on a conflict, or refused with 40001 and nothing written.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_that_reads_its_own_parent_loses_no_update() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE ev (id INT, d DATE, v INT) PARTITION BY RANGE (d)").await;
    ok(&db, &mut s, "CREATE TABLE ev_1 PARTITION OF ev FOR VALUES FROM ('2026-01-01') TO ('2026-02-01')").await;
    ok(&db, &mut s, "CREATE TABLE ev_2 PARTITION OF ev FOR VALUES FROM ('2026-02-01') TO ('2026-03-01')").await;
    ok(&db, &mut s, "INSERT INTO ev VALUES (1, '2026-01-05', 0), (2, '2026-02-05', 0)").await;
    let run = |sql: &'static str, tries: usize| {
        let db = db.clone();
        async move {
            let mut s = session(&db);
            let mut done = 0i64;
            for _ in 0..tries {
                match send(&db, &mut s, sql).await {
                    Ok(_) => done += 1,
                    Err(e) => assert!(e.contains("40001"), "{sql}: {e}"),
                }
            }
            done
        }
    };
    let both = "UPDATE ev SET v = v + 1 WHERE (SELECT count(*) FROM ev) = 2";
    let (a, b, c) = tokio::time::timeout(std::time::Duration::from_secs(60), async {
        tokio::join!(tokio::spawn(run(both, 60)), tokio::spawn(run(both, 60)), tokio::spawn(run("UPDATE ev SET v = v + 1", 60)))
    })
    .await
    .expect("nobody waits for ever");
    let done = a.unwrap() + b.unwrap() + c.unwrap();
    assert!(done >= 60, "only {done} of 180 went through");
    let got = pg_rows(&db, &mut s, "SELECT sum(v)::text FROM ev").await[0][0].clone();
    assert_eq!(got, Some((2 * done).to_string()));
}

/// A table with a row trigger, whose writes run a row at a time.
async fn triggered(db: &Arc<Database>, s: &mut Session) {
    ok(db, s, "CREATE TABLE totals (id INT PRIMARY KEY, n BIGINT, note TEXT)").await;
    ok(db, s, "CREATE FUNCTION keep() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$").await;
    ok(db, s, "CREATE TRIGGER k BEFORE INSERT OR UPDATE ON totals FOR EACH ROW EXECUTE FUNCTION keep()").await;
}

/// An `INSERT … SELECT` into a table with triggers stores all of what
/// another statement wrote, or none of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_triggered_insert_reads_a_parent_at_one_moment() {
    let db = db().await;
    let mut s = session(&db);
    triggered(&db, &mut s).await;
    days(&db, "ti").await;
    let read = Read::Stored(&["INSERT INTO totals SELECT a, a, 'x' FROM {t}"], "SELECT count(*)::text FROM totals");
    let load = "INSERT INTO {t} SELECT TIMESTAMPTZ '2026-01-01 00:00:00+00' + g * INTERVAL '6 hours', g + 10 FROM generate_series(0, 19) g";
    let seen = read_across(&db, "ti", read, &[load]).await;
    assert!(seen == "3" || seen == "23", "{seen} rows of 3 and then 23");
}

/// A triggered `UPDATE` that waited for its row reads the parent again,
/// with the partitions made while it waited.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_triggered_update_reads_the_partitions_made_while_it_waited() {
    let db = db().await;
    let mut x = session(&db);
    triggered(&db, &mut x).await;
    days(&db, "tu").await;
    ok(&db, &mut x, "INSERT INTO totals VALUES (1, 0, 'a')").await;
    ok(&db, &mut x, "BEGIN").await;
    ok(&db, &mut x, "UPDATE totals SET note = 'b' WHERE id = 1").await;
    let y = spawn(&db, session(&db), "UPDATE totals SET n = (SELECT count(*) FROM tu) WHERE id = 1");
    tokio::time::sleep(SETTLE).await;
    assert!(!y.is_finished(), "the second write did not wait for the row");
    ok(&db, &mut x, "INSERT INTO tu VALUES ('2026-01-01 00:00:00+00', 8), ('2026-01-07 00:00:00+00', 8)").await;
    ok(&db, &mut x, "COMMIT").await;
    let (_, out) = within("the waiting write", y).await.unwrap();
    out.unwrap();
    assert_eq!(pg_rows(&db, &mut x, "SELECT n::text, note FROM totals").await[0], [Some("5".into()), Some("b".into())]);
    // And one that waits for nothing, of a subquery in its WHERE.
    ok(&db, &mut x, "DELETE FROM totals WHERE n = (SELECT count(*) FROM tu)").await;
    assert_eq!(pg_rows(&db, &mut x, "SELECT count(*)::text FROM totals").await[0][0].as_deref(), Some("0"));
}

/// A read in a block that waits for the parent, by a role whose privileges
/// are looked up first: it reads what was committed while it waited.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_held_read_in_a_block_is_of_after_its_wait() {
    let db = db().await;
    days(&db, "hr").await;
    let mut x = session(&db);
    ok(&db, &mut x, "CREATE ROLE reader LOGIN").await;
    ok(&db, &mut x, "GRANT SELECT ON hr TO reader").await;
    ok(&db, &mut x, "BEGIN").await;
    ok(&db, &mut x, "LOCK TABLE hr IN ACCESS EXCLUSIVE MODE").await;
    let read = {
        let (db, mut r) = (db.clone(), session(&db));
        tokio::spawn(async move {
            ok(&db, &mut r, "SET ROLE reader").await;
            ok(&db, &mut r, "BEGIN").await;
            pg_rows(&db, &mut r, "SELECT count(*)::text FROM hr").await[0][0].clone()
        })
    };
    tokio::time::sleep(SETTLE).await;
    assert!(!read.is_finished(), "the read did not wait for the lock");
    ok(&db, &mut x, "INSERT INTO hr VALUES ('2026-01-01 00:00:00+00', 8), ('2026-01-07 00:00:00+00', 8)").await;
    ok(&db, &mut x, "COMMIT").await;
    assert_eq!(within("the read", read).await.unwrap().as_deref(), Some("5"));
}

/// A policy that reads a parent, in a write that stores what it reads.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_policy_may_read_a_parent() {
    let db = db().await;
    days(&db, "pp").await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE docs (id BIGINT PRIMARY KEY)",
        "INSERT INTO docs VALUES (1), (2), (50)",
        "CREATE TABLE kept (id BIGINT)",
        "ALTER TABLE docs ENABLE ROW LEVEL SECURITY",
        "CREATE POLICY p ON docs USING (id IN (SELECT a FROM pp))",
        "CREATE ROLE held LOGIN",
        "GRANT SELECT ON docs, pp TO held",
        "GRANT SELECT, INSERT ON kept TO held",
        "SET ROLE held",
    ] {
        ok(&db, &mut s, sql).await;
    }
    assert_eq!(pg_rows(&db, &mut s, "SELECT count(*)::text FROM docs").await[0][0].as_deref(), Some("2"));
    ok(&db, &mut s, "INSERT INTO kept SELECT id FROM docs").await;
    assert_eq!(pg_rows(&db, &mut s, "SELECT count(*)::text FROM kept").await[0][0].as_deref(), Some("2"));
}

/// `sql` waits for `held`, which has written to `t`; `made` makes a partition
/// meanwhile, before it or after it, and nobody waits for ever.
async fn ddl_beside_a_new_partition(db: &Arc<Database>, t: &str, sql: &str, made: &str) -> (Result<usize, String>, Result<usize, String>) {
    let mut held = session(db);
    ok(db, &mut held, "BEGIN").await;
    ok(db, &mut held, &format!("INSERT INTO {t} (ts, u) VALUES ('2025-01-01 00:00:00+00', 2)")).await;
    let ddl = spawn(db, session(db), sql);
    tokio::time::sleep(SETTLE).await;
    assert!(!ddl.is_finished(), "{sql}: did not wait for the writer");
    let made = spawn(db, session(db), made);
    tokio::time::sleep(SETTLE).await;
    ok(db, &mut held, "COMMIT").await;
    let ddl = within(sql, ddl).await.unwrap().1;
    (ddl, within("the new partition", made).await.unwrap().1)
}

/// A partition made while an `ALTER TABLE` or a `CREATE INDEX` of its parent
/// waited did not get the change: the table could not be read, or the rule
/// did not hold in that partition.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_change_of_a_parent_reaches_a_partition_made_while_it_waited() {
    let db = db().await;
    let mut s = session(&db);
    let day = "('2025-01-06 00:00:00+00', 5)";
    // The change, and a row that the changed table refuses, with its code.
    for (at, (change, refused)) in [
        ("ALTER TABLE {t} ADD COLUMN q INT", None),
        ("ALTER TABLE {t} DROP COLUMN w", None),
        ("ALTER TABLE {t} RENAME COLUMN w TO ww", None),
        ("ALTER TABLE {t} ALTER COLUMN w SET DEFAULT 3", None),
        ("ALTER TABLE {t} ALTER COLUMN u SET NOT NULL", Some(("('2025-01-06 00:00:00+00', NULL)", "23502"))),
        ("ALTER TABLE {t} ADD CONSTRAINT few CHECK (u < 7)", Some(("('2025-01-06 00:00:00+00', 9)", "23514"))),
        ("CREATE UNIQUE INDEX {t}_ti ON {t} (ts, u)", Some((day, "23505"))),
        ("ALTER TABLE {t} ADD PRIMARY KEY (ts, u)", Some((day, "23505"))),
    ]
    .into_iter()
    .enumerate()
    {
        for analytics in [true, false] {
            let t = format!("dp{at}_{}", if analytics { "a" } else { "r" });
            if analytics {
                ok(&db, &mut s, &format!("CREATE ANALYTICS TABLE {t} (ts TIMESTAMPTZ NOT NULL, u INT, w INT) WITH (partition_interval = '1 day')")).await;
            } else {
                ok(&db, &mut s, &format!("CREATE TABLE {t} (ts TIMESTAMPTZ NOT NULL, u INT, w INT) PARTITION BY RANGE (ts)")).await;
                ok(&db, &mut s, &format!("CREATE TABLE {t}_1 PARTITION OF {t} FOR VALUES FROM ('2025-01-01 00:00:00+00') TO ('2025-01-02 00:00:00+00')")).await;
            }
            ok(&db, &mut s, &format!("INSERT INTO {t} (ts, u) VALUES ('2025-01-01 00:00:00+00', 1)")).await;
            let sql = change.replace("{t}", &t);
            let insert = format!("INSERT INTO {t} (ts, u) VALUES {day}");
            let made = match analytics {
                true => insert.clone(),
                false => format!("CREATE TABLE {t}_6 PARTITION OF {t} FOR VALUES FROM ('2025-01-06 00:00:00+00') TO ('2025-01-07 00:00:00+00')"),
            };
            let (altered, made) = ddl_beside_a_new_partition(&db, &t, &sql, &made).await;
            altered.unwrap_or_else(|e| panic!("{sql}: {e}"));
            made.unwrap_or_else(|e| panic!("beside {sql}: {e}"));
            if !analytics {
                ok(&db, &mut s, &insert).await;
            }
            assert_eq!(ok(&db, &mut s, &format!("SELECT * FROM {t}")).await, 3, "{sql}");
            if let Some((row, code)) = refused {
                let e = send(&db, &mut s, &format!("INSERT INTO {t} (ts, u) VALUES {row}")).await.unwrap_err();
                assert!(e.contains(code), "{sql}: {e}");
            }
        }
    }
}

/// `DROP INDEX` of a parent's index left it on a partition made meanwhile.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dropped_index_of_a_parent_leaves_no_partition_unique() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE ANALYTICS TABLE di (ts TIMESTAMPTZ NOT NULL, u INT) WITH (partition_interval = '1 day')").await;
    ok(&db, &mut s, "INSERT INTO di VALUES ('2025-01-01 00:00:00+00', 1)").await;
    ok(&db, &mut s, "CREATE UNIQUE INDEX di_ti ON di (ts, u)").await;
    let row = "INSERT INTO di VALUES ('2025-01-06 00:00:00+00', 5)";
    let (dropped, made) = ddl_beside_a_new_partition(&db, "di", "DROP INDEX di_ti", row).await;
    dropped.unwrap();
    made.unwrap();
    ok(&db, &mut s, row).await;
    assert_eq!(ok(&db, &mut s, "SELECT * FROM di").await, 4);
}

/// A change of a parent that waits for a writer goes on when the writer is
/// done, whoever reads or writes the table meanwhile: it locked the
/// partitions before the parent, and each of them ended it by 40P01.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_change_of_a_parent_waits_beside_readers_and_writers() {
    let db = db().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE lo (id INT, v INT) PARTITION BY RANGE (id)",
        "CREATE TABLE lo1 PARTITION OF lo FOR VALUES FROM (0) TO (10)",
        "CREATE TABLE lo2 PARTITION OF lo FOR VALUES FROM (10) TO (20)",
        "INSERT INTO lo VALUES (1, 1), (11, 1)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    let changes = [
        "ALTER TABLE lo ADD COLUMN q INT",
        "CREATE INDEX lo_v ON lo (v)",
        "ALTER TABLE lo ALTER COLUMN v SET DEFAULT 3",
        "DROP INDEX lo_v",
        "ALTER TABLE lo DROP COLUMN q",
        "TRUNCATE lo",
    ];
    for change in changes {
        let mut held = session(&db);
        ok(&db, &mut held, "BEGIN").await;
        ok(&db, &mut held, "INSERT INTO lo (id, v) VALUES (3, 3)").await;
        let ddl = spawn(&db, session(&db), change);
        tokio::time::sleep(SETTLE).await;
        let reader = spawn(&db, session(&db), "SELECT count(*) FROM lo");
        let writer = spawn(&db, session(&db), "INSERT INTO lo (id, v) VALUES (2, 2), (12, 2)");
        tokio::time::sleep(SETTLE).await;
        ok(&db, &mut held, "COMMIT").await;
        for (what, run) in [("the change", ddl), ("the reader", reader), ("the writer", writer)] {
            if let Err(e) = within(what, run).await.unwrap().1 {
                panic!("{what} of {change}: {e}");
            }
        }
    }
}

/// The wait ends by `lock_timeout` and leaves nothing locked; a role that may
/// not change the table is refused without a wait; and a block whose
/// snapshot is older than a partition changes that partition too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_change_of_a_parent_waits_as_any_lock_does() {
    let db = db().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE lt (id INT, v INT) PARTITION BY RANGE (id)",
        "CREATE TABLE lt1 PARTITION OF lt FOR VALUES FROM (0) TO (10)",
        "CREATE ROLE stranger LOGIN",
        "GRANT SELECT ON lt TO stranger",
    ] {
        ok(&db, &mut s, sql).await;
    }
    let mut held = session(&db);
    ok(&db, &mut held, "BEGIN").await;
    ok(&db, &mut held, "INSERT INTO lt VALUES (3, 3)").await;
    ok(&db, &mut s, "SET lock_timeout = '300ms'").await;
    let e = within("lock_timeout", send(&db, &mut s, "ALTER TABLE lt ADD COLUMN q INT")).await.unwrap_err();
    assert!(e.contains("55P03"), "{e}");
    ok(&db, &mut s, "SET lock_timeout = 0").await;
    let mut other = session(&db);
    ok(&db, &mut other, "SET ROLE stranger").await;
    let e = within("a role without rights", send(&db, &mut other, "ALTER TABLE lt ADD COLUMN q INT")).await.unwrap_err();
    assert!(e.contains("42501"), "{e}");
    within("a reader", ok(&db, &mut s, "SELECT * FROM lt")).await;
    ok(&db, &mut held, "COMMIT").await;

    ok(&db, &mut held, "BEGIN ISOLATION LEVEL REPEATABLE READ").await;
    ok(&db, &mut held, "SELECT 1 FROM lt").await;
    ok(&db, &mut s, "CREATE TABLE lt2 PARTITION OF lt FOR VALUES FROM (10) TO (20)").await;
    within("the change", ok(&db, &mut held, "ALTER TABLE lt ADD COLUMN q INT")).await;
    ok(&db, &mut held, "COMMIT").await;
    ok(&db, &mut s, "INSERT INTO lt VALUES (11, 1, 1)").await;
    assert_eq!(pg_rows(&db, &mut s, "SELECT sum(q)::text FROM lt").await[0][0].as_deref(), Some("1"));
}

/// A reader of a view that waited for a column the view names to be renamed
/// or dropped reads the view as it is then.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reader_of_a_view_sees_the_columns_of_after_its_wait() {
    let db = db().await;
    let mut s = session(&db);
    for sql in [
        "CREATE SETTLING TABLE se (id INT PRIMARY KEY, v INT) SETTLE WHEN (v > 5)",
        "INSERT INTO se VALUES (1, 1), (2, 9)",
        "SETTLE TABLE se",
        "ALTER TABLE se ADD COLUMN q INT",
        "CREATE TABLE ro (id INT, v INT)",
        "INSERT INTO ro VALUES (2, 10)",
        "CREATE VIEW ro_v AS SELECT id, v FROM ro",
        "CREATE VIEW ro_w AS SELECT * FROM ro_v",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for (change, read) in [
        ("ALTER TABLE se RENAME COLUMN q TO qq", "SELECT count(*)::text, sum(v)::text FROM se_all"),
        ("ALTER TABLE se DROP COLUMN qq", "SELECT count(*)::text, sum(v)::text FROM se_all"),
        ("ALTER TABLE ro RENAME COLUMN v TO vv", "SELECT id::text, v::text FROM ro_v"),
        ("ALTER TABLE ro RENAME COLUMN vv TO v3", "SELECT id::text, v::text FROM ro_w"),
    ] {
        for block in ["", "BEGIN", "BEGIN ISOLATION LEVEL REPEATABLE READ"] {
            ok(&db, &mut s, "BEGIN").await;
            ok(&db, &mut s, change).await;
            let db2 = db.clone();
            let run = tokio::spawn(async move {
                let mut r = session(&db2);
                if !block.is_empty() {
                    ok(&db2, &mut r, block).await;
                    ok(&db2, &mut r, "SELECT 1").await;
                }
                pg_rows(&db2, &mut r, read).await
            });
            tokio::time::sleep(SETTLE).await;
            assert!(!run.is_finished(), "{read}: did not wait for {change}");
            // Undone but for the last time, so each round has the same change.
            let last = block.ends_with("READ");
            ok(&db, &mut s, if last { "COMMIT" } else { "ROLLBACK" }).await;
            let rows = within(read, run).await.unwrap();
            assert_eq!(rows, [[Some("2".to_string()), Some("10".to_string())]], "{read} beside {change} {block}");
        }
    }
}

/// Two renames of one table at the same time each wrote the view out from
/// the text it had before either: the second one's named a column that was
/// gone, and every read of the view failed from then on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_renames_at_once_leave_the_views_right() {
    let db = db().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE rn (a INT, b INT, c INT)",
        "INSERT INTO rn VALUES (1, 2, 3)",
        "CREATE VIEW rn_v AS SELECT a, c FROM rn",
        "CREATE TABLE rp (a INT, b INT, c INT) PARTITION BY RANGE (b)",
        "CREATE TABLE rp1 PARTITION OF rp FOR VALUES FROM (0) TO (10)",
        "INSERT INTO rp VALUES (1, 2, 3)",
        "CREATE VIEW rp_v AS SELECT a, c FROM rp",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for t in ["rn", "rp"] {
        ok(&db, &mut s, "BEGIN").await;
        ok(&db, &mut s, &format!("ALTER TABLE {t} RENAME COLUMN a TO a2")).await;
        let second = spawn(&db, session(&db), &format!("ALTER TABLE {t} RENAME COLUMN c TO c2"));
        tokio::time::sleep(SETTLE).await;
        assert!(!second.is_finished(), "{t}: the second rename did not wait");
        ok(&db, &mut s, "COMMIT").await;
        within("the second rename", second).await.unwrap().1.unwrap();
        let row = [[Some("1".to_string()), Some("3".to_string())]];
        assert_eq!(pg_rows(&db, &mut s, &format!("SELECT a::text, c::text FROM {t}_v")).await, row, "{t}");
        assert_eq!(pg_rows(&db, &mut s, &format!("SELECT a2::text, c2::text FROM {t}")).await, row, "{t}");
    }
}

/// `REFRESH` in the block that wrote the source kept the rows from before
/// the write as the view's, for good.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refresh_in_the_block_that_wrote_leaves_the_view_right() {
    let db = db().await;
    let mut s = session(&db);
    for (at, (write, want)) in [
        ("INSERT INTO {t} VALUES ('2025-01-01 00:00:00+00', 1)", Some("2")),
        ("INSERT INTO {t} VALUES ('2025-01-09 00:00:00+00', 1)", Some("2")),
        ("DELETE FROM {t}", None),
        ("TRUNCATE {t}", None),
    ]
    .into_iter()
    .enumerate()
    {
        let t = format!("rf{at}");
        for sql in [
            "CREATE ANALYTICS TABLE {t} (ts TIMESTAMPTZ NOT NULL, u INT)",
            "CREATE MATERIALIZED VIEW {t}_m WITH (refresh = 'continuous') AS SELECT u, count(*) AS c FROM {t} GROUP BY 1",
            "INSERT INTO {t} VALUES ('2025-01-01 00:00:00+00', 1)",
            "REFRESH MATERIALIZED VIEW {t}_m",
            "BEGIN",
            write,
            "REFRESH MATERIALIZED VIEW {t}_m",
        ] {
            ok(&db, &mut s, &sql.replace("{t}", &t)).await;
        }
        let want: Vec<Vec<Option<String>>> = want.into_iter().map(|n| vec![Some(n.to_string())]).collect();
        let read = format!("SELECT c::text FROM {t}_m");
        assert_eq!(pg_rows(&db, &mut s, &read).await, want, "in the block: {write}");
        ok(&db, &mut s, "COMMIT").await;
        assert_eq!(pg_rows(&db, &mut s, &read).await, want, "after it: {write}");
        ok(&db, &mut s, &format!("REFRESH MATERIALIZED VIEW {t}_m")).await;
        assert_eq!(pg_rows(&db, &mut s, &read).await, want, "refreshed again: {write}");
    }
}

/// An enum or domain column of a partition is of its type when the partition
/// is read by name, and follows `ALTER TYPE`, `ALTER DOMAIN` and a rename.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_partitions_enum_and_domain_columns_keep_their_types() {
    let db = db().await;
    let mut s = session(&db);
    async fn list(db: &Arc<Database>, s: &mut Session, sql: &str) -> String {
        let rows = pg_rows(db, s, sql).await;
        let rows: Vec<String> = rows.into_iter().map(|r| r.into_iter().map(|v| v.unwrap_or_default()).collect::<Vec<_>>().join("|")).collect();
        rows.join(",")
    }
    for sql in ["CREATE TYPE md AS ENUM ('sad', 'ok', 'happy')", "CREATE DOMAIN posi AS INT CHECK (VALUE > 0)"] {
        ok(&db, &mut s, sql).await;
    }
    for sql in [
        "CREATE TABLE ep (id INT, m md, p posi) PARTITION BY RANGE (id)",
        "CREATE TABLE ep1 PARTITION OF ep FOR VALUES FROM (0) TO (100)",
        "CREATE TABLE ep2 (id INT, m md, p posi)",
        "ALTER TABLE ep ATTACH PARTITION ep2 FOR VALUES FROM (100) TO (200)",
        "INSERT INTO ep VALUES (1, 'happy', 1), (2, 'sad', 2), (3, 'ok', 3), (101, 'happy', 1), (102, 'sad', 2)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for (sql, want) in [
        ("SELECT id FROM ep1 ORDER BY m", "2,3,1"),
        ("SELECT min(m), max(m) FROM ep1", "sad|happy"),
        ("SELECT id FROM ep1 WHERE m > 'ok'", "1"),
        ("SELECT m FROM ep1 WHERE m < 'ok'", "sad"),
        ("SELECT format_type(atttypid, atttypmod) FROM pg_attribute WHERE attrelid = 'ep1'::regclass AND attname IN ('m', 'p') ORDER BY attnum", "md,posi"),
        ("SELECT count(*) FROM pg_constraint WHERE conrelid = 'ep1'::regclass", "0"),
    ] {
        assert_eq!(list(&db, &mut s, sql).await, want, "{sql}");
    }
    ok(&db, &mut s, "ALTER TYPE md ADD VALUE 'mad' BEFORE 'sad'").await;
    ok(&db, &mut s, "INSERT INTO ep VALUES (4, 'mad', 4), (103, 'mad', 4)").await;
    assert_eq!(list(&db, &mut s, "SELECT id FROM ep1 ORDER BY m").await, "4,2,3,1");
    assert_eq!(list(&db, &mut s, "SELECT id FROM ep2 ORDER BY m").await, "103,102,101");
    ok(&db, &mut s, "ALTER TYPE md RENAME VALUE 'ok' TO 'fine'").await;
    assert_eq!(list(&db, &mut s, "SELECT m FROM ep WHERE id = 3").await, "fine");
    ok(&db, &mut s, "ALTER TYPE md RENAME TO md2").await;
    assert_eq!(list(&db, &mut s, "SELECT format_type(atttypid, atttypmod) FROM pg_attribute WHERE attrelid = 'ep2'::regclass AND attname IN ('m', 'p') ORDER BY attnum").await, "md2,posi");
    ok(&db, &mut s, "ALTER DOMAIN posi ADD CONSTRAINT small CHECK (VALUE < 50)").await;
    let e = send(&db, &mut s, "INSERT INTO ep1 VALUES (5, 'sad', 60)").await.unwrap_err();
    assert!(e.contains("23514"), "{e}");
    ok(&db, &mut s, "ALTER DOMAIN posi DROP CONSTRAINT small").await;
    ok(&db, &mut s, "INSERT INTO ep1 VALUES (5, 'sad', 60)").await;
    ok(&db, &mut s, "ALTER TABLE ep RENAME COLUMN m TO mood").await;
    ok(&db, &mut s, "ALTER TABLE ep RENAME COLUMN p TO pos").await;
    assert_eq!(list(&db, &mut s, "SELECT id FROM ep1 ORDER BY mood, id").await, "4,2,5,3,1");
    assert_eq!(list(&db, &mut s, "SELECT format_type(atttypid, atttypmod) FROM pg_attribute WHERE attrelid = 'ep1'::regclass AND attname IN ('mood', 'pos') ORDER BY attnum").await, "md2,posi");
    ok(&db, &mut s, "ALTER TYPE md2 ADD VALUE 'bad'").await;
    ok(&db, &mut s, "CREATE TABLE ep3 PARTITION OF ep FOR VALUES FROM (200) TO (300)").await;
    ok(&db, &mut s, "INSERT INTO ep VALUES (6, 'bad', 1), (201, 'bad', 1), (202, 'mad', 1)").await;
    assert_eq!(list(&db, &mut s, "SELECT id FROM ep3 ORDER BY mood").await, "202,201");
    for (row, code) in [("(7, 'none', 1)", "22P02"), ("(7, 'sad', -1)", "23514")] {
        let e = send(&db, &mut s, &format!("INSERT INTO ep VALUES {row}")).await.unwrap_err();
        assert!(e.contains(code), "{row}: {e}");
    }
    // A table of no partitions, whose renamed column was plain text since.
    ok(&db, &mut s, "CREATE TABLE pl (id INT, m md2, p posi)").await;
    ok(&db, &mut s, "INSERT INTO pl VALUES (1, 'happy', 1), (2, 'sad', 2), (3, 'fine', 3)").await;
    ok(&db, &mut s, "ALTER TABLE pl RENAME COLUMN m TO mm").await;
    ok(&db, &mut s, "ALTER TABLE pl RENAME COLUMN p TO pp").await;
    assert_eq!(list(&db, &mut s, "SELECT id FROM pl ORDER BY mm").await, "2,3,1");
    assert_eq!(list(&db, &mut s, "SELECT format_type(atttypid, atttypmod) FROM pg_attribute WHERE attrelid = 'pl'::regclass AND attname IN ('mm', 'pp') ORDER BY attnum").await, "md2,posi");
}
