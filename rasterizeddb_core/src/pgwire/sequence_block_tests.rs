//! Sequences changed inside an open transaction: whose the values are, what
//! another session waits for, and what a crash after the commit hands out.

use super::correlated_subquery_tests::pg_rows;
use super::owner_tests::{ok, send, session, Session};
use super::*;

async fn on_disk(dir: &std::path::Path, name: &str) -> Arc<Database> {
    let _ = crate::MAX_PERMITS_THREADS.set(4);
    let _ = crate::BATCH_SIZE.set(512);
    let _ = crate::core::processor::concurrent_processor::ENABLE_CACHE.set(false);
    Arc::new(Database::new_named(&dir.to_string_lossy(), false, name).await)
}

async fn one(db: &Arc<Database>, s: &mut Session, sql: &str) -> String {
    let rows = pg_rows(db, s, sql).await;
    rows.into_iter().map(|r| r[0].clone().unwrap_or_else(|| "NULL".into())).collect::<Vec<_>>().join(",")
}

/// A table with a serial column added later, and 40 rows.
async fn table(db: &Arc<Database>, s: &mut Session, name: &str) {
    ok(db, s, &format!("CREATE TABLE {name} (k int)")).await;
    ok(db, s, &format!("ALTER TABLE {name} ADD COLUMN n BIGSERIAL")).await;
    ok(db, s, &format!("INSERT INTO {name} (k) SELECT g FROM generate_series(1, 40) g")).await;
}

const SOON: std::time::Duration = std::time::Duration::from_secs(20);

/// Mutations: `needing_reserve` that keeps what an open block has changed
/// (every session waits for the block, and the block for itself); one
/// `RESTARTED` entry for a sequence (41 in place of 1).
#[tokio::test(flavor = "multi_thread")]
async fn a_restart_in_an_open_block_holds_up_nobody() {
    let dir = tempfile::tempdir().unwrap();
    let db = on_disk(dir.path(), "seq_block_open").await;
    let (mut a, mut b) = (session(&db), session(&db));
    table(&db, &mut a, "g").await;
    ok(&db, &mut a, "CREATE TABLE other (k int)").await;
    let ran = tokio::time::timeout(SOON, async {
        ok(&db, &mut a, "BEGIN").await;
        ok(&db, &mut a, "TRUNCATE g RESTART IDENTITY").await;
        ok(&db, &mut a, "SAVEPOINT s").await;
        ok(&db, &mut a, "TRUNCATE g RESTART IDENTITY").await;
        ok(&db, &mut a, "ROLLBACK TO s").await;
        ok(&db, &mut a, "INSERT INTO g (k) SELECT g FROM generate_series(1, 90) g").await;
        ok(&db, &mut b, "INSERT INTO other VALUES (1)").await;
        ok(&db, &mut a, "INSERT INTO g (k) SELECT g FROM generate_series(1, 90) g").await;
        assert_eq!(one(&db, &mut b, "SELECT count(*) FROM other").await, "1");
        ok(&db, &mut a, "COMMIT").await;
        assert_eq!(one(&db, &mut b, "SELECT count(DISTINCT n) || ' ' || min(n) || ' ' || max(n) FROM g").await, "180 1 180");
        // The same inside one statement.
        ok(
            &db,
            &mut a,
            "DO $$ BEGIN TRUNCATE g RESTART IDENTITY; BEGIN TRUNCATE g RESTART IDENTITY; RAISE EXCEPTION 'x'; \
             EXCEPTION WHEN OTHERS THEN NULL; END; FOR i IN 1..100 LOOP INSERT INTO g (k) VALUES (i); END LOOP; END $$",
        )
        .await;
        assert_eq!(one(&db, &mut b, "SELECT count(DISTINCT n) || ' ' || max(n) FROM g").await, "100 100");
    });
    ran.await.expect("a session waited for the block");
}

/// Mutations: `reserve_with` that writes nothing, or `write_ahead` that
/// counts the row of an open block as written.
#[tokio::test(flavor = "multi_thread")]
async fn ids_of_a_committed_restart_are_not_given_again_after_a_crash() {
    let dir = tempfile::tempdir().unwrap();
    {
        let db = on_disk(dir.path(), "seq_block_crash").await;
        let (mut a, mut b) = (session(&db), session(&db));
        table(&db, &mut a, "g").await;
        ok(&db, &mut a, "INSERT INTO g (k) SELECT g FROM generate_series(1, 200) g").await;
        ok(&db, &mut a, "BEGIN").await;
        ok(&db, &mut a, "TRUNCATE g RESTART IDENTITY").await;
        ok(&db, &mut a, "INSERT INTO g (k) SELECT g FROM generate_series(1, 10) g").await;
        ok(&db, &mut b, "SELECT 1").await;
        ok(&db, &mut a, "COMMIT").await;
        ok(&db, &mut a, "DELETE FROM g").await;
        // No clean stop.
    }
    let db = on_disk(dir.path(), "seq_block_crash").await;
    let mut a = session(&db);
    let next: i64 = one(&db, &mut a, "SELECT nextval('g_n_seq')").await.parse().unwrap();
    assert!(next > 10, "{next} was given before the crash");
    assert!(next < 100, "{next}: the restart was lost");
}

/// A `setval` to a value the reservation covers already, or back: known to the
/// counter in memory alone, the sequence went on after the reservation.
///
/// Mutation: `flush` without `record_set` (38 and 33 or more).
#[tokio::test(flavor = "multi_thread")]
async fn a_setval_is_there_after_a_crash() {
    let dir = tempfile::tempdir().unwrap();
    {
        let db = on_disk(dir.path(), "seq_set_crash").await;
        let mut a = session(&db);
        for name in ["back", "again"] {
            ok(&db, &mut a, &format!("CREATE SEQUENCE {name}")).await;
            assert_eq!(one(&db, &mut a, &format!("SELECT nextval('{name}') FROM generate_series(1, 5)")).await, "1,2,3,4,5");
        }
        assert_eq!(one(&db, &mut a, "SELECT setval('back', 3)").await, "3");
        assert_eq!(one(&db, &mut a, "SELECT setval('again', 7, false)").await, "7");
        // No clean stop.
    }
    {
        let db = on_disk(dir.path(), "seq_set_crash").await;
        let mut a = session(&db);
        assert_eq!(one(&db, &mut a, "SELECT nextval('back')").await, "4");
        assert_eq!(one(&db, &mut a, "SELECT nextval('again')").await, "7");
    }
    // And what was taken since is not given again.
    let db = on_disk(dir.path(), "seq_set_crash").await;
    let mut a = session(&db);
    let next: i64 = one(&db, &mut a, "SELECT nextval('back')").await.parse().unwrap();
    assert!(next > 4, "{next} was given before the crash");
}

/// The first ids after a `setval` or a `CREATE SEQUENCE` are reserved before
/// their row commits, not by the end of the statement, which a crash may
/// come before.
///
/// Mutation: `has_unseeded_sequence` that does not ask `is_used_up` (the row
/// of the sequence says 200 when that of the table has 201).
#[tokio::test(flavor = "multi_thread")]
async fn an_id_is_reserved_before_its_row_commits() {
    use crate::core::rql::{executor, lexer_s1::recognize_query_purpose, sequence_catalog};
    let dir = tempfile::tempdir().unwrap();
    let db = on_disk(dir.path(), "seq_reserve_first").await;
    let mut a = session(&db);
    ok(&db, &mut a, "CREATE SEQUENCE s").await;
    ok(&db, &mut a, "CREATE TABLE t (id bigint DEFAULT nextval('s'), k int)").await;
    for set in [100i64, 200] {
        ok(&db, &mut a, &format!("SELECT setval('s', {set})")).await;
        // The statement alone, without what a session does after it.
        let insert = recognize_query_purpose("INSERT INTO t (k) VALUES (1)").unwrap();
        let done = executor::execute_as(crate::core::mvcc::owner::OwnerKind::Statement, insert, db.clone()).await;
        assert_ne!(done.first(), Some(&3), "{}", String::from_utf8_lossy(&done));
        let row = sequence_catalog::load(&db, Some(&["s".to_string()]), None).await.unwrap().remove(0);
        assert!(row.is_called && row.last_value > set, "{} is all that is reserved", row.last_value);
        assert_eq!(one(&db, &mut a, "SELECT max(id) FROM t").await, (set + 1).to_string());
    }
}

/// `sql` as the statement alone, without what a session does after it: as far
/// as a crash right after its commit lets it come.
async fn alone(db: &Arc<Database>, sql: &str) {
    use crate::core::rql::{executor, lexer_s1::recognize_query_purpose, sequence::session};
    let scope = session::Scope {
        database: db.id,
        values: Default::default(),
        read_only: false,
        computed: Default::default(),
        asker: None,
        asked: None,
    };
    let statement = recognize_query_purpose(sql).unwrap();
    let run = executor::execute_as(crate::core::mvcc::owner::OwnerKind::Statement, statement, db.clone());
    let done = session::scoped(scope, run).await;
    assert_ne!(done.first(), Some(&3), "{sql}: {}", String::from_utf8_lossy(&done));
}

/// All ids of a statement are reserved before it commits, not the first alone:
/// of an `INSERT` of many rows, after a stop's write too, and of an `UPDATE`.
///
/// Mutations: `execute_autocommit_body` without `cover_taken` (the row says 33
/// when 100 is given), `may_commit_ahead` or the `UPDATE` arm that do not ask.
#[tokio::test(flavor = "multi_thread")]
async fn all_ids_of_a_statement_are_reserved_before_it_commits() {
    use crate::core::rql::sequence_catalog;
    let dir = tempfile::tempdir().unwrap();
    let rows = |n: usize| (1..=n).map(|k| format!("({k})")).collect::<Vec<_>>().join(", ");
    {
        let db = on_disk(dir.path(), "seq_cover_all").await;
        let mut a = session(&db);
        ok(&db, &mut a, "CREATE SEQUENCE s").await;
        ok(&db, &mut a, "CREATE TABLE t (id bigint DEFAULT nextval('s'), k int)").await;
        let mut given = 0i64;
        for (sql, takes) in [
            (format!("INSERT INTO t (k) VALUES {}", rows(100)), 100),
            ("UPDATE t SET id = nextval('s')".to_string(), 100),
            ("UPDATE t SET id = DEFAULT".to_string(), 100),
            (format!("INSERT INTO t (k) VALUES {}", rows(60)), 60),
        ] {
            sequence_catalog::record_exact(&db, tokio::time::Instant::now() + SOON).await;
            tokio::time::timeout(SOON, alone(&db, &sql)).await.expect("it waited for its own write");
            given += takes;
            let row = sequence_catalog::load(&db, Some(&["s".to_string()]), None).await.unwrap().remove(0);
            assert!(row.is_called && row.last_value >= given, "{} is reserved, {given} given", row.last_value);
        }
        assert_eq!(one(&db, &mut a, "SELECT max(id) FROM t").await, "360");
        ok(&db, &mut a, "DELETE FROM t").await;
        // No clean stop.
    }
    let db = on_disk(dir.path(), "seq_cover_all").await;
    let mut a = session(&db);
    let next: i64 = one(&db, &mut a, "INSERT INTO t (k) VALUES (1) RETURNING id").await.parse().unwrap();
    assert!(next > 360, "{next} was given before the crash");
}

/// A sequence that one block changes twice with a value taken between, makes
/// and drops, or holds under another table's name: the block commits, and so
/// does what other sessions write meanwhile.
///
/// Mutation: `to_cover` that leaves what the block itself changed (57P03).
#[tokio::test(flavor = "multi_thread")]
async fn a_block_that_takes_values_of_what_it_changes_commits() {
    let dir = tempfile::tempdir().unwrap();
    {
        let db = on_disk(dir.path(), "seq_block_twice").await;
        let (mut a, mut b) = (session(&db), session(&db));
        table(&db, &mut a, "g").await;
        table(&db, &mut a, "r").await;
        ok(&db, &mut a, "CREATE TABLE other (k int)").await;
        ok(&db, &mut a, "CREATE SEQUENCE s").await;
        let many = "INSERT INTO g (k) SELECT x FROM generate_series(1, 100) x";
        let blocks: [&[&str]; 6] = [
            &["ALTER SEQUENCE s RESTART WITH 100", "SELECT nextval('s')", "ALTER SEQUENCE s INCREMENT 5"],
            &["CREATE SEQUENCE gone", "SELECT nextval('gone')", "DROP SEQUENCE gone"],
            &["CREATE SEQUENCE made", "SELECT setval('made', 50)", "ALTER SEQUENCE made INCREMENT 2"],
            &["SAVEPOINT p", "ALTER SEQUENCE s INCREMENT 1", "SELECT nextval('s')", "ROLLBACK TO p"],
            &["TRUNCATE g RESTART IDENTITY", many, "TRUNCATE g RESTART IDENTITY", many],
            &["ALTER TABLE r RENAME TO r2", "INSERT INTO r2 (k) SELECT x FROM generate_series(1, 100) x"],
        ];
        for block in blocks {
            ok(&db, &mut a, "BEGIN").await;
            for sql in block {
                ok(&db, &mut a, sql).await;
                tokio::time::timeout(SOON, ok(&db, &mut b, "INSERT INTO other VALUES (1)")).await.expect(sql);
            }
            tokio::time::timeout(SOON, ok(&db, &mut a, "COMMIT")).await.expect("the block waited for itself");
        }
        assert_eq!(one(&db, &mut b, "SELECT nextval('s')").await, "105");
        assert_eq!(one(&db, &mut b, "SELECT nextval('made')").await, "52");
        assert_eq!(one(&db, &mut b, "SELECT max(n) FROM g").await, "100");
        assert_eq!(one(&db, &mut b, "SELECT max(n) FROM r2").await, "140");
        ok(&db, &mut a, "DELETE FROM g").await;
        ok(&db, &mut a, "DELETE FROM r2").await;
        // No clean stop.
    }
    let db = on_disk(dir.path(), "seq_block_twice").await;
    let mut a = session(&db);
    for (name, given) in [("s", 105i64), ("made", 52), ("g_n_seq", 100), ("r_n_seq", 140)] {
        let next: i64 = one(&db, &mut a, &format!("SELECT nextval('{name}')")).await.parse().unwrap();
        assert!(next > given, "{name}: {next} was given before the crash");
    }
}

/// A commit that wrote the row of a sequence it only held, and failed after:
/// the row is as it was, and the counter knows.
///
/// Mutation: `reserve_with` that counts such a row as written (ids up to 140
/// come again).
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_commit_leaves_no_reservation_behind() {
    let dir = tempfile::tempdir().unwrap();
    {
        let db = on_disk(dir.path(), "seq_block_failed").await;
        let mut a = session(&db);
        table(&db, &mut a, "g").await;
        ok(&db, &mut a, "BEGIN").await;
        ok(&db, &mut a, "ALTER TABLE g RENAME TO g2").await;
        ok(&db, &mut a, "INSERT INTO g2 (k) SELECT x FROM generate_series(1, 100) x").await;
        let block = a.state.current_tx().unwrap();
        crate::core::rql::sequence_catalog::reserve_with(&db, block).await.unwrap();
        ok(&db, &mut a, "ROLLBACK").await;
        ok(&db, &mut a, "SELECT 1").await;
        // No clean stop.
    }
    let db = on_disk(dir.path(), "seq_block_failed").await;
    let mut a = session(&db);
    let next: i64 = one(&db, &mut a, "SELECT nextval('g_n_seq')").await.parse().unwrap();
    assert!(next > 140, "{next} was given before the crash");
}

/// The values of a second round are reserved before they commit, as those of
/// the first: the row goes back with the counter.
///
/// Mutations: `next_explicit` that leaves the reservation, or `record_ahead`
/// that writes such a row only further on (1 after the crash).
#[tokio::test(flavor = "multi_thread")]
async fn a_sequence_that_came_round_goes_on_after_a_crash() {
    use crate::core::rql::sequence_catalog;
    let dir = tempfile::tempdir().unwrap();
    let rows = |n: usize| (1..=n).map(|k| format!("({k})")).collect::<Vec<_>>().join(", ");
    {
        let db = on_disk(dir.path(), "seq_round").await;
        let mut a = session(&db);
        ok(&db, &mut a, "CREATE SEQUENCE c MAXVALUE 100 CYCLE").await;
        ok(&db, &mut a, "CREATE TABLE t (id bigint DEFAULT nextval('c'), k int)").await;
        for (n, last) in [(100, 100), (60, 60)] {
            let insert = format!("INSERT INTO t (k) VALUES {}", rows(n));
            tokio::time::timeout(SOON, alone(&db, &insert)).await.expect("it waited for its own write");
            let row = sequence_catalog::load(&db, Some(&["c".to_string()]), None).await.unwrap().remove(0);
            assert!(row.is_called && row.last_value >= last, "{} is reserved, {last} given", row.last_value);
        }
        // No clean stop.
    }
    let db = on_disk(dir.path(), "seq_round").await;
    let mut a = session(&db);
    // Not above the ids of the round before, either: that is its end.
    let next: i64 = one(&db, &mut a, "INSERT INTO t (k) VALUES (1) RETURNING id").await.parse().unwrap();
    assert!((61..=100).contains(&next), "{next} after 60 of the second round");
}

/// A temporary sequence has no row to reserve in, in a second round either.
///
/// Mutation: `next_explicit` that lowers its reservation (57P03: there is no
/// table of the sequences to write it to).
#[tokio::test(flavor = "multi_thread")]
async fn a_temporary_sequence_that_came_round_commits() {
    let dir = tempfile::tempdir().unwrap();
    let db = on_disk(dir.path(), "seq_round_temp").await;
    let mut a = session(&db);
    ok(&db, &mut a, "CREATE TEMP SEQUENCE c MAXVALUE 100 CYCLE").await;
    ok(&db, &mut a, "CREATE TABLE t (id bigint)").await;
    ok(&db, &mut a, "INSERT INTO t SELECT nextval('c') FROM generate_series(1, 150) g").await;
    ok(&db, &mut a, "BEGIN").await;
    ok(&db, &mut a, "INSERT INTO t SELECT nextval('c') FROM generate_series(1, 60) g").await;
    ok(&db, &mut a, "COMMIT").await;
    assert_eq!(one(&db, &mut a, "SELECT count(*) || ' ' || max(id) FROM t").await, "210 100");
    assert_eq!(one(&db, &mut a, "SELECT nextval('c')").await, "11");
}

/// A row left behind the ids, as 1.2.9 left one at a crash: the first insert
/// goes on after them.
///
/// Mutation: `seed` that leaves every sequence with a row (6, which is given).
#[tokio::test(flavor = "multi_thread")]
async fn a_sequence_left_behind_its_ids_goes_on_after_them() {
    let dir = tempfile::tempdir().unwrap();
    {
        let db = on_disk(dir.path(), "seq_left_behind").await;
        let mut a = session(&db);
        ok(&db, &mut a, "CREATE SEQUENCE s").await;
        ok(&db, &mut a, "CREATE TABLE t (id bigint DEFAULT nextval('s'), k int)").await;
        ok(&db, &mut a, "INSERT INTO t (k) SELECT g FROM generate_series(1, 40) g").await;
        alone(&db, "UPDATE __rdb_sequences SET last_value = 5, is_called = TRUE WHERE name = 's'").await;
        // No clean stop.
    }
    let db = on_disk(dir.path(), "seq_left_behind").await;
    let mut a = session(&db);
    assert_eq!(one(&db, &mut a, "INSERT INTO t (k) VALUES (1) RETURNING id").await, "41");
}

/// Values drawn past a hash-partitioned table's reservation before a restart
/// of its counter: its rollback, and a crash then, leave them given.
///
/// Mutation: `SerialSource::restart` that only notes the restart.
#[tokio::test(flavor = "multi_thread")]
async fn a_restart_leaves_what_was_drawn_reserved() {
    let dir = tempfile::tempdir().unwrap();
    let mut last = 0i64;
    {
        let db = on_disk(dir.path(), "seq_hash_drawn").await;
        let mut a = session(&db);
        ok(&db, &mut a, "CREATE TABLE h (k int, id bigserial, PRIMARY KEY (k, id)) PARTITION BY HASH (k)").await;
        ok(&db, &mut a, "INSERT INTO h (k) VALUES (1)").await;
        // As a statement that has yet to write its rows.
        let drawn = one(&db, &mut a, "SELECT nextval('h_id_seq') FROM generate_series(1, 3000)").await;
        // (A test beside this one that restarts a counter may cost it a value.)
        last = drawn.rsplit(',').next().unwrap().parse().unwrap();
        assert!(last >= 3001, "{drawn}");
        ok(&db, &mut a, "BEGIN").await;
        ok(&db, &mut a, "ALTER SEQUENCE h_id_seq RESTART WITH 7").await;
        ok(&db, &mut a, "ROLLBACK").await;
        // No clean stop.
    }
    let db = on_disk(dir.path(), "seq_hash_drawn").await;
    let mut a = session(&db);
    let next: i64 = one(&db, &mut a, "INSERT INTO h (k) VALUES (1) RETURNING id").await.parse().unwrap();
    assert!(next > last, "{next} was given before the crash");
}

/// The exact write of a table's record, between a restart's rollback and what
/// puts the counter back.
///
/// Mutation: `exact_serials` without `changed_by` (11, which is given).
#[tokio::test(flavor = "multi_thread")]
async fn an_exact_record_is_not_of_a_restart_that_rolled_back() {
    let dir = tempfile::tempdir().unwrap();
    {
        let db = on_disk(dir.path(), "seq_exact_undone").await;
        let mut a = session(&db);
        ok(&db, &mut a, "CREATE TABLE t (id bigserial, k int)").await;
        ok(&db, &mut a, "INSERT INTO t (k) SELECT g FROM generate_series(1, 20) g").await;
        ok(&db, &mut a, "DELETE FROM t WHERE id > 10").await;
        ok(&db, &mut a, "BEGIN").await;
        ok(&db, &mut a, "ALTER SEQUENCE t_id_seq RESTART WITH 3").await;
        ok(&db, &mut a, "ROLLBACK").await;
        let Some(crate::core::database::Relation::Plain(t)) = db.relation("t") else { panic!("no plain table") };
        t.record_serials_exact().await.unwrap();
        // No clean stop.
    }
    let db = on_disk(dir.path(), "seq_exact_undone").await;
    let mut a = session(&db);
    let next: i64 = one(&db, &mut a, "INSERT INTO t (k) VALUES (1) RETURNING id").await.parse().unwrap();
    assert!(next > 20, "{next} was given before the crash");
}

/// A `setval` after a `RESTART` in the same block goes with it, as in
/// PostgreSQL 18; one by itself is not undone.
///
/// Mutation: `settle_restarts` that only raises the counter (101 for 3).
#[tokio::test(flavor = "multi_thread")]
async fn a_setval_after_a_restart_is_undone_with_it() {
    let dir = tempfile::tempdir().unwrap();
    let db = on_disk(dir.path(), "seq_set_undone").await;
    let mut a = session(&db);
    ok(&db, &mut a, "CREATE TABLE w (id bigserial, k int)").await;
    ok(&db, &mut a, "INSERT INTO w (k) VALUES (1), (2)").await;
    ok(&db, &mut a, "BEGIN").await;
    ok(&db, &mut a, "ALTER SEQUENCE w_id_seq RESTART 1").await;
    assert_eq!(one(&db, &mut a, "SELECT setval('w_id_seq', 100)").await, "100");
    ok(&db, &mut a, "ROLLBACK").await;
    assert_eq!(one(&db, &mut a, "SELECT nextval('w_id_seq')").await, "3");
    ok(&db, &mut a, "BEGIN").await;
    assert_eq!(one(&db, &mut a, "SELECT setval('w_id_seq', 100)").await, "100");
    ok(&db, &mut a, "ROLLBACK").await;
    assert_eq!(one(&db, &mut a, "SELECT nextval('w_id_seq')").await, "101");
}

/// A sequence that `setval` moved and that the same block then changed, as a
/// trigger may within the statement: the write of the first waited for the
/// block it is in. It comes after the block, when that rolls back.
///
/// Mutations: `flush` that hands `record_set` those of its own block (it
/// waits for ever), or that forgets them (9 or more in place of 4).
#[tokio::test(flavor = "multi_thread")]
async fn a_setval_does_not_wait_for_its_own_block() {
    let dir = tempfile::tempdir().unwrap();
    {
        let db = on_disk(dir.path(), "seq_set_own").await;
        let mut a = session(&db);
        ok(&db, &mut a, "CREATE SEQUENCE s").await;
        assert_eq!(one(&db, &mut a, "SELECT nextval('s') FROM generate_series(1, 5)").await, "1,2,3,4,5");
        let of = crate::core::rql::sequence::explicit(db.id, "s").unwrap();
        ok(&db, &mut a, "BEGIN").await;
        ok(&db, &mut a, "ALTER SEQUENCE s INCREMENT 2").await;
        // As the statement leaves it that set the value and then ran the ALTER.
        of.last.store(3, std::sync::atomic::Ordering::SeqCst);
        let set = std::collections::HashMap::from([(std::sync::Arc::as_ptr(&of) as usize, ("s".to_string(), of.clone()))]);
        a.state.sequence_values.lock().unwrap().put_back(set);
        tokio::time::timeout(SOON, ok(&db, &mut a, "SELECT 1")).await.expect("the block waited for itself");
        ok(&db, &mut a, "ROLLBACK").await;
        ok(&db, &mut a, "SELECT 1").await;
        // No clean stop.
    }
    let db = on_disk(dir.path(), "seq_set_own").await;
    let mut a = session(&db);
    assert_eq!(one(&db, &mut a, "SELECT nextval('s')").await, "4");
}

/// Mutations: `wait_until_free` that returns at once (values of a block that
/// rolls back are handed out by it and again after it).
#[tokio::test(flavor = "multi_thread")]
async fn a_value_waits_for_the_block_that_changes_its_sequence() {
    let dir = tempfile::tempdir().unwrap();
    let db = on_disk(dir.path(), "seq_block_wait").await;
    let (mut a, mut b) = (session(&db), session(&db));
    ok(&db, &mut a, "CREATE SEQUENCE s").await;
    assert_eq!(one(&db, &mut a, "SELECT nextval('s') FROM generate_series(1, 9)").await, "1,2,3,4,5,6,7,8,9");
    for change in ["ALTER SEQUENCE s RESTART 500", "DROP SEQUENCE s", "ALTER SEQUENCE s RENAME TO s2", "ALTER SEQUENCE s INCREMENT 7"] {
        let before: i64 = one(&db, &mut a, "SELECT nextval('s')").await.parse().unwrap();
        ok(&db, &mut a, "BEGIN").await;
        ok(&db, &mut a, change).await;
        ok(&db, &mut b, "SET lock_timeout = '200ms'").await;
        let refused = send(&db, &mut b, "SELECT nextval('s')").await.expect_err(change);
        assert!(refused.contains("lock timeout"), "{change}: {refused}");
        ok(&db, &mut b, "SET lock_timeout = 0").await;
        let waits = tokio::time::timeout(std::time::Duration::from_millis(300), async {
            one(&db, &mut b, "SELECT nextval('s')").await
        });
        // (Dropped with its wait: a client that left.)
        assert!(waits.await.is_err(), "{change}: a value was handed out");
        b = session(&db);
        ok(&db, &mut a, "ROLLBACK").await;
        let after = tokio::time::timeout(SOON, one(&db, &mut b, "SELECT nextval('s')")).await.expect(change);
        assert_eq!(after, (before + 1).to_string(), "{change}: not where it was");
    }
    // One made in a block that rolls back is gone.
    ok(&db, &mut a, "BEGIN").await;
    ok(&db, &mut a, "CREATE SEQUENCE made START 7").await;
    assert_eq!(one(&db, &mut a, "SELECT nextval('made')").await, "7");
    ok(&db, &mut a, "ROLLBACK").await;
    assert!(send(&db, &mut b, "SELECT nextval('made')").await.is_err());
}

/// Mutation: `sequence::forget` that takes every change out (1 after the
/// rollback).
#[tokio::test(flavor = "multi_thread")]
async fn a_dropped_table_leaves_the_undo_of_a_sequence_it_only_reads() {
    let dir = tempfile::tempdir().unwrap();
    let db = on_disk(dir.path(), "seq_block_drop").await;
    let (mut a, mut b) = (session(&db), session(&db));
    ok(&db, &mut a, "CREATE SEQUENCE t_id_seq").await;
    ok(&db, &mut a, "CREATE TABLE t (id bigint DEFAULT nextval('t_id_seq'), k int)").await;
    ok(&db, &mut a, "INSERT INTO t (k) SELECT g FROM generate_series(1, 9) g").await;
    ok(&db, &mut a, "BEGIN").await;
    ok(&db, &mut a, "ALTER SEQUENCE t_id_seq RESTART").await;
    tokio::time::timeout(SOON, ok(&db, &mut b, "DROP TABLE t")).await.expect("the table is not the block's");
    ok(&db, &mut a, "ROLLBACK").await;
    assert_eq!(one(&db, &mut b, "SELECT nextval('t_id_seq')").await, "10");
}

/// Two blocks alter one sequence: the second changes what the first left.
///
/// Mutation: `ALTER SEQUENCE` that keeps the row it read before `hold`.
#[tokio::test(flavor = "multi_thread")]
async fn an_alter_that_waited_keeps_what_the_other_one_did() {
    let dir = tempfile::tempdir().unwrap();
    let db = on_disk(dir.path(), "seq_block_two").await;
    let (mut a, mut b) = (session(&db), session(&db));
    ok(&db, &mut a, "CREATE SEQUENCE s").await;
    ok(&db, &mut a, "BEGIN").await;
    ok(&db, &mut a, "ALTER SEQUENCE s INCREMENT 7 RESTART 100").await;
    let both = async {
        tokio::join!(ok(&db, &mut b, "ALTER SEQUENCE s CACHE 5"), async {
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
            ok(&db, &mut a, "COMMIT").await;
        })
    };
    tokio::time::timeout(SOON, both).await.expect("the second waited for ever");
    assert_eq!(one(&db, &mut b, "SELECT nextval('s') FROM generate_series(1, 2)").await, "100,107");
}

/// Mutations: `restarted_with` that knows a sequence by its name; the
/// privilege check without `restart_refusal`.
#[tokio::test(flavor = "multi_thread")]
async fn a_restart_is_of_owned_sequences_and_their_owners() {
    let dir = tempfile::tempdir().unwrap();
    let db = on_disk(dir.path(), "seq_block_owner").await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE SEQUENCE u_n_seq").await;
    ok(&db, &mut s, "CREATE TABLE u (n bigint DEFAULT nextval('u_n_seq'), k int)").await;
    ok(&db, &mut s, "INSERT INTO u (k) VALUES (1), (2)").await;
    ok(&db, &mut s, "TRUNCATE u RESTART IDENTITY").await;
    assert_eq!(one(&db, &mut s, "SELECT nextval('u_n_seq')").await, "3", "nobody's sequence was restarted");
    // A column added over it reads it, and does not take it.
    ok(&db, &mut s, "CREATE SEQUENCE w_n_seq").await;
    ok(&db, &mut s, "CREATE TABLE w (k int)").await;
    ok(&db, &mut s, "ALTER TABLE w ADD COLUMN n BIGSERIAL").await;
    ok(&db, &mut s, "DROP TABLE w").await;
    assert_eq!(one(&db, &mut s, "SELECT nextval('w_n_seq')").await, "1");

    table(&db, &mut s, "o").await;
    ok(&db, &mut s, "CREATE TABLE m (id BIGSERIAL, k int)").await;
    ok(&db, &mut s, "INSERT INTO m (k) VALUES (1)").await;
    ok(&db, &mut s, "CREATE ROLE lim").await;
    ok(&db, &mut s, "GRANT TRUNCATE, SELECT, INSERT ON o, m TO lim").await;
    ok(&db, &mut s, "SET ROLE lim").await;
    for t in ["o", "m"] {
        let refused = send(&db, &mut s, &format!("TRUNCATE {t} RESTART IDENTITY")).await.expect_err(t);
        assert!(refused.contains("must be owner of sequence"), "{refused}");
    }
    ok(&db, &mut s, "TRUNCATE o").await;
    ok(&db, &mut s, "RESET ROLE").await;
    assert_eq!(one(&db, &mut s, "SELECT nextval('o_n_seq')").await, "41");
}

/// A serial column added later owns its sequence as one made with the table
/// does: it follows a rename and goes with the column and the table.
#[tokio::test(flavor = "multi_thread")]
async fn an_added_columns_sequence_goes_where_the_column_goes() {
    let dir = tempfile::tempdir().unwrap();
    let db = on_disk(dir.path(), "seq_block_follow").await;
    let mut s = session(&db);
    let restarted = "SELECT nextval('a_n_seq')";
    table(&db, &mut s, "a").await;
    ok(&db, &mut s, "ALTER TABLE a RENAME TO b").await;
    ok(&db, &mut s, "ALTER TABLE b RENAME COLUMN n TO m").await;
    ok(&db, &mut s, "TRUNCATE b RESTART IDENTITY").await;
    assert_eq!(one(&db, &mut s, restarted).await, "1");
    // Another change of the table leaves it.
    ok(&db, &mut s, "ALTER TABLE b ADD COLUMN x int").await;
    assert_eq!(one(&db, &mut s, restarted).await, "2");
    ok(&db, &mut s, "BEGIN").await;
    ok(&db, &mut s, "ALTER TABLE b DROP COLUMN m").await;
    ok(&db, &mut s, "ROLLBACK").await;
    assert_eq!(one(&db, &mut s, restarted).await, "3");
    ok(&db, &mut s, "ALTER TABLE b DROP COLUMN m").await;
    assert!(send(&db, &mut s, restarted).await.is_err(), "it outlived its column");
    table(&db, &mut s, "c").await;
    ok(&db, &mut s, "DROP TABLE c").await;
    assert!(send(&db, &mut s, "SELECT nextval('c_n_seq')").await.is_err(), "it outlived its table");
}

/// Mutation: `SerialSource::resume` that always seeds from the reservation.
#[tokio::test(flavor = "multi_thread")]
async fn a_hash_partitioned_tables_ids_begin_again() {
    let dir = tempfile::tempdir().unwrap();
    let db = on_disk(dir.path(), "seq_block_hash").await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE h (k int, id bigserial, PRIMARY KEY (k, id)) PARTITION BY HASH (k)").await;
    let insert = "INSERT INTO h (k) SELECT g FROM generate_series(1, 20) g";
    ok(&db, &mut s, insert).await;
    ok(&db, &mut s, "BEGIN").await;
    ok(&db, &mut s, "TRUNCATE h RESTART IDENTITY").await;
    ok(&db, &mut s, "ROLLBACK").await;
    assert_eq!(one(&db, &mut s, "INSERT INTO h (k) VALUES (1) RETURNING id").await, "21");
    ok(&db, &mut s, "TRUNCATE h RESTART IDENTITY").await;
    ok(&db, &mut s, insert).await;
    assert_eq!(one(&db, &mut s, "SELECT min(id) || ' ' || max(id) FROM h").await, "1 20");
    ok(&db, &mut s, insert).await;
    assert_eq!(one(&db, &mut s, "SELECT count(DISTINCT id) || ' ' || max(id) FROM h").await, "40 40");
}

/// It was made, owned by nothing that is there, and went with no table.
#[tokio::test(flavor = "multi_thread")]
async fn a_sequence_is_owned_by_a_column_that_is_there() {
    let dir = tempfile::tempdir().unwrap();
    let db = on_disk(dir.path(), "seq_owned").await;
    let mut a = session(&db);
    ok(&db, &mut a, "CREATE TABLE t (id INT)").await;
    ok(&db, &mut a, "CREATE VIEW v AS SELECT id FROM t").await;
    ok(&db, &mut a, "CREATE SEQUENCE s").await;
    for (column, code) in [("missing.id", "C42P01"), ("t.nope", "C42703"), ("v.id", "C42809")] {
        for sql in [format!("CREATE SEQUENCE made OWNED BY {column}"), format!("ALTER SEQUENCE s OWNED BY {column}")] {
            let refused = send(&db, &mut a, &sql).await.expect_err(&sql);
            assert!(refused.contains(code), "{sql}: {refused}");
        }
    }
    assert!(send(&db, &mut a, "SELECT nextval('made')").await.is_err(), "a refused sequence was made");
    ok(&db, &mut a, "ALTER SEQUENCE s OWNED BY public.t.id").await;
    ok(&db, &mut a, "CREATE TEMP TABLE own (n INT)").await;
    ok(&db, &mut a, "CREATE SEQUENCE of_own OWNED BY own.n").await;
}

/// The first read of the sequences after a start, while another database of
/// the process makes and drops some of its own.
///
/// Mutation: `read_rows` that takes the database for read though it stopped
/// at a change (`nextval` gives 1 again), or changes counted for all
/// databases together (the read goes on for as long as the other changes).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sequences_are_read_whole_while_another_database_changes_its_own() {
    let (dir, other_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    {
        let db = on_disk(dir.path(), "seq_first_read").await;
        let mut a = session(&db);
        for i in 0..8 {
            ok(&db, &mut a, &format!("CREATE SEQUENCE s{i}")).await;
            assert_eq!(one(&db, &mut a, &format!("SELECT nextval('s{i}') FROM generate_series(1, 5)")).await, "1,2,3,4,5");
        }
        // No clean stop.
    }
    let other = on_disk(other_dir.path(), "seq_first_read_other").await;
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let changing = tokio::spawn({
        let (other, stop) = (other.clone(), stop.clone());
        async move {
            let mut b = session(&other);
            while !stop.load(std::sync::atomic::Ordering::SeqCst) {
                ok(&other, &mut b, "CREATE SEQUENCE x").await;
                ok(&other, &mut b, "DROP SEQUENCE x").await;
            }
        }
    });
    for round in 1..=6i64 {
        let db = on_disk(dir.path(), "seq_first_read").await;
        let mut a = session(&db);
        for i in 0..8 {
            let next = tokio::time::timeout(SOON, one(&db, &mut a, &format!("SELECT nextval('s{i}')"))).await;
            let next: i64 = next.expect("the read never ended").parse().unwrap();
            assert!(next > 5, "s{i}, start {round}: {next} was given before the crash");
        }
    }
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    changing.await.unwrap();
}

/// `RESTART` of the counter behind a serial or identity column, undone by a
/// `ROLLBACK` and by one to a savepoint, below where it was and above; the
/// other sessions wait for the block. For a table of each kind.
///
/// Mutations: `restart_counter` that sets the counter as a `setval` does (the
/// ids of rows come again); `settle_restarts` without `to` (a gap after a
/// restart further on); `hold` left out (a value is handed out).
#[tokio::test(flavor = "multi_thread")]
async fn a_restart_of_a_columns_counter_is_undone() {
    let dir = tempfile::tempdir().unwrap();
    let db = on_disk(dir.path(), "seq_block_counter").await;
    let (mut a, mut b) = (session(&db), session(&db));
    for (made, alter) in [
        ("CREATE TABLE t (id bigint GENERATED BY DEFAULT AS IDENTITY, k int)", "ALTER TABLE t ALTER COLUMN id"),
        ("CREATE TABLE t (id bigserial, k int)", "ALTER SEQUENCE t_id_seq"),
        ("CREATE TABLE t (id bigserial, k int, PRIMARY KEY (k, id)) PARTITION BY HASH (k)", "ALTER SEQUENCE t_id_seq"),
    ] {
        ok(&db, &mut a, made).await;
        let next = "INSERT INTO t (k) VALUES (7) RETURNING id";
        ok(&db, &mut a, "INSERT INTO t (k) SELECT g FROM generate_series(1, 20) g").await;
        // Known to nothing but the counter afterwards.
        ok(&db, &mut a, "DELETE FROM t WHERE id > 10").await;
        let mut last = 20;
        for to in [3i64, 500] {
            ok(&db, &mut a, "BEGIN").await;
            ok(&db, &mut a, &format!("{alter} RESTART WITH {to}")).await;
            assert_eq!(one(&db, &mut a, next).await, to.to_string(), "{made}");
            ok(&db, &mut b, "SET lock_timeout = '200ms'").await;
            let refused = send(&db, &mut b, "SELECT nextval('t_id_seq')").await.expect_err(made);
            assert!(refused.contains("lock timeout"), "{made}: {refused}");
            ok(&db, &mut b, "SET lock_timeout = 0").await;
            ok(&db, &mut a, "ROLLBACK").await;
            last += 1;
            let after = tokio::time::timeout(SOON, one(&db, &mut b, next)).await.expect(made);
            assert_eq!(after, last.to_string(), "{made}: {to} was not undone");
        }
        // To a savepoint: the block's own restart stands.
        ok(&db, &mut a, "BEGIN").await;
        ok(&db, &mut a, &format!("{alter} RESTART WITH 1000")).await;
        assert_eq!(one(&db, &mut a, next).await, "1000", "{made}");
        ok(&db, &mut a, "SAVEPOINT s").await;
        ok(&db, &mut a, &format!("{alter} RESTART WITH 2")).await;
        assert_eq!(one(&db, &mut a, next).await, "2", "{made}");
        ok(&db, &mut a, "ROLLBACK TO s").await;
        assert_eq!(one(&db, &mut a, next).await, "1001", "{made}");
        ok(&db, &mut a, "COMMIT").await;
        assert_eq!(one(&db, &mut b, next).await, "1002", "{made}");
        // And the first of a block that commits.
        ok(&db, &mut a, "BEGIN").await;
        ok(&db, &mut a, "SAVEPOINT s").await;
        ok(&db, &mut a, &format!("{alter} RESTART WITH 5")).await;
        ok(&db, &mut a, "ROLLBACK TO s").await;
        ok(&db, &mut a, "COMMIT").await;
        assert_eq!(one(&db, &mut b, next).await, "1003", "{made}");
        ok(&db, &mut a, "DROP TABLE t").await;
    }
}

/// The parent of a `PARTITION BY RANGE` table numbers its partitions' rows,
/// and its restart is undone as another's.
#[tokio::test(flavor = "multi_thread")]
async fn a_restart_of_a_partitioned_parents_counter_is_undone() {
    let dir = tempfile::tempdir().unwrap();
    let db = on_disk(dir.path(), "seq_block_parent").await;
    let mut a = session(&db);
    ok(&db, &mut a, "CREATE TABLE p (id bigserial, k int NOT NULL) PARTITION BY RANGE (k)").await;
    ok(&db, &mut a, "CREATE TABLE p1 PARTITION OF p FOR VALUES FROM (0) TO (100)").await;
    ok(&db, &mut a, "INSERT INTO p (k) SELECT g FROM generate_series(1, 20) g").await;
    ok(&db, &mut a, "BEGIN").await;
    ok(&db, &mut a, "ALTER SEQUENCE p_id_seq RESTART WITH 3").await;
    assert_eq!(one(&db, &mut a, "INSERT INTO p (k) VALUES (1) RETURNING id").await, "3");
    ok(&db, &mut a, "ROLLBACK").await;
    assert_eq!(one(&db, &mut a, "INSERT INTO p (k) VALUES (1) RETURNING id").await, "21");
}

/// A crash with the block open, or after its rollback, leaves the ids of
/// before it; one after its commit leaves where the restart put the counter.
///
/// Mutation: `restart_serial` that records nothing (a small id after the commit).
#[tokio::test(flavor = "multi_thread")]
async fn a_restart_of_a_columns_counter_outlives_a_crash_with_its_block() {
    for (ended, least, most) in [("", 21, 9_999), ("ROLLBACK", 21, 9_999), ("COMMIT", 100_001, 110_000)] {
        let dir = tempfile::tempdir().unwrap();
        {
            let db = on_disk(dir.path(), "seq_counter_crash").await;
            let mut a = session(&db);
            ok(&db, &mut a, "CREATE TABLE t (id bigserial, k int)").await;
            ok(&db, &mut a, "INSERT INTO t (k) SELECT g FROM generate_series(1, 20) g").await;
            ok(&db, &mut a, "DELETE FROM t WHERE id > 10").await;
            ok(&db, &mut a, "BEGIN").await;
            ok(&db, &mut a, "ALTER SEQUENCE t_id_seq RESTART WITH 100000").await;
            assert_eq!(one(&db, &mut a, "INSERT INTO t (k) VALUES (1) RETURNING id").await, "100000");
            if !ended.is_empty() {
                ok(&db, &mut a, ended).await;
            }
            // No clean stop.
        }
        let db = on_disk(dir.path(), "seq_counter_crash").await;
        let mut a = session(&db);
        let next: i64 = one(&db, &mut a, "INSERT INTO t (k) VALUES (1) RETURNING id").await.parse().unwrap();
        assert!((least..=most).contains(&next), "{next} after a crash behind {ended:?}");
    }
}

/// The write of a clean stop leaves no gap: a sequence of any step, one put
/// before a value still to be given, one that cycled, one of each kind of
/// table. Written while the server runs, it hands nothing out twice either.
///
/// Mutations: `write_exact` that writes nothing (4 of them skip); `lowered`
/// that covers a value still to be given (that one comes twice).
#[tokio::test(flavor = "multi_thread")]
async fn a_clean_stop_leaves_no_gap_in_any_sequence() {
    let dir = tempfile::tempdir().unwrap();
    // The name, how it is made, and what follows its three values.
    let sequences = [("one", "", 4), ("five", "INCREMENT 5", 16), ("down", "INCREMENT -1", -4), ("round", "MAXVALUE 3 CYCLE", 1)];
    let next = |name: &str| format!("SELECT nextval('{name}')");
    let soon = || tokio::time::Instant::now() + SOON;
    {
        let db = on_disk(dir.path(), "seq_clean_stop").await;
        let mut a = session(&db);
        for (name, options, _) in sequences {
            ok(&db, &mut a, &format!("CREATE SEQUENCE {name} {options}")).await;
            for _ in 0..3 {
                one(&db, &mut a, &next(name)).await;
            }
        }
        ok(&db, &mut a, "CREATE SEQUENCE put").await;
        one(&db, &mut a, "SELECT setval('put', 9, false)").await;
        table(&db, &mut a, "plain").await;
        ok(&db, &mut a, "CREATE TABLE h (k int, id bigserial, PRIMARY KEY (k, id)) PARTITION BY HASH (k)").await;
        ok(&db, &mut a, "INSERT INTO h (k) SELECT g FROM generate_series(1, 40) g").await;
        // Once with the server going on: the next values are written again.
        crate::core::rql::sequence_catalog::record_exact(&db, soon()).await;
        assert_eq!(one(&db, &mut a, "SELECT nextval('put')").await, "9");
        crate::core::rql::sequence_catalog::record_exact(&db, soon()).await;
        let _ = db.seal_for_shutdown(SOON).await;
    }
    let db = on_disk(dir.path(), "seq_clean_stop").await;
    let mut a = session(&db);
    for (name, _, follows) in sequences {
        assert_eq!(one(&db, &mut a, &next(name)).await, follows.to_string(), "{name}");
    }
    assert_eq!(one(&db, &mut a, &next("put")).await, "10");
    assert_eq!(one(&db, &mut a, "INSERT INTO plain (k) VALUES (1) RETURNING n").await, "41");
    assert_eq!(one(&db, &mut a, "INSERT INTO h (k) VALUES (1) RETURNING id").await, "41");
}

/// Cut short by a crash right after it was written, with a value taken since:
/// that one is not given again.
///
/// Mutation: `exact_value` that leaves the reservation (5 comes twice).
#[tokio::test(flavor = "multi_thread")]
async fn a_value_taken_after_the_clean_stops_write_is_not_given_again() {
    let dir = tempfile::tempdir().unwrap();
    {
        let db = on_disk(dir.path(), "seq_stop_cut").await;
        let mut a = session(&db);
        ok(&db, &mut a, "CREATE SEQUENCE s").await;
        assert_eq!(one(&db, &mut a, "SELECT nextval('s') FROM generate_series(1, 4)").await, "1,2,3,4");
        crate::core::rql::sequence_catalog::record_exact(&db, tokio::time::Instant::now() + SOON).await;
        assert_eq!(one(&db, &mut a, "SELECT nextval('s')").await, "5");
        // No clean stop.
    }
    let db = on_disk(dir.path(), "seq_stop_cut").await;
    let mut a = session(&db);
    let next: i64 = one(&db, &mut a, "SELECT nextval('s')").await.parse().unwrap();
    assert!(next > 5, "{next} was given before the crash");
}
