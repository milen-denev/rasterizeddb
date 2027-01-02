//! Locks of rows beside writers and beside rows without a key, what psql and
//! the catalogue show, and what PL/pgSQL refuses. The answers are PostgreSQL
//! 18's.

use super::feature_round_tests::{Rows, column, db, ok, q};
use super::owner_tests::{Session, session};
use super::*;
use std::time::Duration;

fn code(result: &Result<Rows, String>) -> String {
    match result {
        Ok(rows) => format!("{rows:?}"),
        Err(e) => e.split('\0').find_map(|f| f.strip_prefix('C')).unwrap_or(e).to_string(),
    }
}

/// `sql` begun by a session of its own, which is given back with the answer.
fn begun(db: &Arc<Database>, mut s: Session, sql: &str) -> tokio::task::JoinHandle<(Session, Result<Rows, String>)> {
    let (db, sql) = (db.clone(), sql.to_string());
    tokio::spawn(async move {
        let answer = q(&db, &mut s, &sql).await;
        (s, answer)
    })
}

/// Longer than a wait goes on before it is looked at for a deadlock.
const LONG_ENOUGH: Duration = Duration::from_millis(1300);

/// Mutation: one lock for all rows whose key is NULL: b waits for a row it did
/// not ask for. Or the lock of a row by its key alone: none of them meet.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn each_row_whose_key_is_null_has_a_lock_of_its_own() {
    let db = db().await;
    let (mut a, mut b) = (session(&db), session(&db));
    ok(&db, &mut a, "create table t(id int unique, name text, v int, n numeric)").await;
    ok(&db, &mut a, "insert into t values (null,'x',1,1.5), (null,'y',1,1.5), (null,null,1,1.50), (null,null,1,2.5), (7,'x',1,1.5)").await;
    ok(&db, &mut a, "begin").await;
    ok(&db, &mut a, "select v from t where name = 'x' and id is null for update").await;
    ok(&db, &mut b, "begin").await;
    for free in ["name = 'y'", "name is null and n = 1.5", "n = 2.5", "id = 7"] {
        let sql = format!("select v from t where {free} for update nowait");
        assert_eq!(column(&ok(&db, &mut b, &sql).await), ["1"], "{free}");
    }
    let same = q(&db, &mut b, "select v from t where name = 'x' and id is null for update nowait").await;
    assert_eq!(code(&same), "55P03");
    ok(&db, &mut b, "rollback").await;
    let skips = "select name, n from t where id is null order by name, n for update skip locked";
    assert_eq!(ok(&db, &mut b, skips).await.len(), 3);
    // A write of the row waits, and one of another does not.
    ok(&db, &mut b, "update t set v = 5 where name = 'y'").await;
    let writes = begun(&db, b, "update t set v = v + 10 where name = 'x' and id is null");
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!writes.is_finished(), "the row was written under another's lock");
    ok(&db, &mut a, "update t set v = v + 1 where name = 'x' and id is null").await;
    ok(&db, &mut a, "commit").await;
    let (mut b, answer) = writes.await.unwrap();
    answer.unwrap();
    assert_eq!(column(&ok(&db, &mut b, "select v from t where name = 'x' and id is null").await), ["12"]);
}

/// What is read under the lock is what is written over, whoever else writes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_change_of_a_row_whose_key_is_null_is_missed() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "create table t(id int unique, name text, v int)").await;
    ok(&db, &mut s, "insert into t values (null,'x',0), (null,'y',0)").await;
    let mut all = Vec::new();
    for n in 0..4 {
        let db = db.clone();
        all.push(tokio::spawn(async move {
            let mut s = session(&db);
            let name = if n % 2 == 0 { "x" } else { "y" };
            for _ in 0..20 {
                ok(&db, &mut s, "begin").await;
                let v = column(&ok(&db, &mut s, &format!("select v from t where name = '{name}' for update")).await);
                let v: i32 = v[0].parse().unwrap();
                ok(&db, &mut s, &format!("update t set v = {} where name = '{name}'", v + 1)).await;
                ok(&db, &mut s, "commit").await;
                ok(&db, &mut s, "update t set v = v + 1").await;
            }
        }));
    }
    for one in all {
        one.await.unwrap();
    }
    assert_eq!(column(&ok(&db, &mut s, "select v from t order by name").await), ["120", "120"]);
}

/// Mutation: a reader that waits for the writer keeps the row's lock from it:
/// 40P01.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_writer_writes_a_row_again_that_another_waits_for() {
    let db = db().await;
    for (first, again) in [
        ("id = 5", "update t set v = v + 1 where id = 5"),
        ("true", "update t set v = v + 1 where id = 5"),
        ("true", "update t set v = v + 1"),
        ("id <= 10", "update t set v = v + 1"),
        ("id = 5", "select v from t where id = 5 for update"),
    ] {
        let (mut a, b) = (session(&db), session(&db));
        ok(&db, &mut a, "drop table if exists t").await;
        ok(&db, &mut a, "create table t(id int primary key, v int)").await;
        ok(&db, &mut a, "insert into t select g, 0 from generate_series(1, 3000) g").await;
        ok(&db, &mut a, "begin").await;
        ok(&db, &mut a, &format!("update t set v = v + 1 where {first}")).await;
        let reads = begun(&db, b, "select v from t where id = 5 for update");
        tokio::time::sleep(LONG_ENOUGH).await;
        assert!(!reads.is_finished(), "{first}: a row another is writing was locked");
        ok(&db, &mut a, again).await;
        // The other goes on waiting: the writer has not ended.
        tokio::time::sleep(LONG_ENOUGH).await;
        assert!(!reads.is_finished(), "{first}, {again}");
        ok(&db, &mut a, "commit").await;
        let (_, answer) = reads.await.unwrap();
        let expected = if again.starts_with("select") { "1" } else { "2" };
        assert_eq!(column(&answer.unwrap()), [expected], "{first}, {again}");
    }
}

/// Mutation: whoever asks for a row beside the writer of many waits for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rows_the_writer_of_many_has_not_written_are_free() {
    let db = db().await;
    let (mut a, mut b) = (session(&db), session(&db));
    ok(&db, &mut a, "create table t(id int primary key, v int)").await;
    ok(&db, &mut a, "insert into t select g, 0 from generate_series(1, 3000) g").await;
    ok(&db, &mut a, "begin").await;
    ok(&db, &mut a, "update t set v = 1 where id <= 2000").await;
    ok(&db, &mut a, "savepoint s").await;
    ok(&db, &mut a, "delete from t where id = 2100").await;
    ok(&db, &mut a, "rollback to s").await;
    ok(&db, &mut a, "savepoint s2").await;
    ok(&db, &mut a, "delete from t where id = 2001").await;
    ok(&db, &mut b, "begin").await;
    let next = "select id from t where id >= 1999 order by id limit 2 for update skip locked";
    assert_eq!(column(&ok(&db, &mut b, next).await), ["2002", "2003"]);
    assert_eq!(column(&ok(&db, &mut b, "select v from t where id = 2500 for update").await), ["0"]);
    assert_eq!(column(&ok(&db, &mut b, "select v from t where id = 2100 for update").await), ["0"]);
    // Each now has what the other asks for only where that is so.
    let writes = begun(&db, a, "update t set v = 7 where id in (2500, 2501)");
    tokio::time::sleep(LONG_ENOUGH).await;
    assert!(!writes.is_finished(), "a row was written under another's lock");
    assert_eq!(column(&ok(&db, &mut b, "select v from t where id = 2600 for update").await), ["0"]);
    ok(&db, &mut b, "update t set v = v + 1 where id = 2500").await;
    ok(&db, &mut b, "commit").await;
    let (mut a, answer) = writes.await.unwrap();
    answer.unwrap();
    ok(&db, &mut a, "commit").await;
    let all = "select count(*), sum(v) from t";
    assert_eq!(ok(&db, &mut a, all).await, [[Some("2999".to_string()), Some("2014".to_string())]]);
}

/// Mutation: the reader's own change of the row is taken for the writer's of
/// many: b waits for a, and a for b.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_row_of_ones_own_is_locked_beside_the_writer_of_many() {
    let db = db().await;
    let (mut a, mut b) = (session(&db), session(&db));
    ok(&db, &mut a, "create table t(id int primary key, v int)").await;
    ok(&db, &mut a, "insert into t select g, 0 from generate_series(1, 3000) g").await;
    ok(&db, &mut a, "begin").await;
    ok(&db, &mut a, "update t set v = 1 where id <= 2000").await;
    ok(&db, &mut b, "begin").await;
    ok(&db, &mut b, "update t set v = 5 where id = 2500").await;
    for how in ["", " nowait"] {
        assert_eq!(column(&ok(&db, &mut b, &format!("select v from t where id = 2500 for update{how}")).await), ["5"]);
    }
    let writes = begun(&db, a, "update t set v = v + 1 where id >= 2400");
    tokio::time::sleep(LONG_ENOUGH).await;
    assert!(!writes.is_finished());
    assert_eq!(column(&ok(&db, &mut b, "select v from t where id = 2500 for update").await), ["5"]);
    ok(&db, &mut b, "commit").await;
    let (mut a, answer) = writes.await.unwrap();
    answer.unwrap();
    ok(&db, &mut a, "commit").await;
    assert_eq!(column(&ok(&db, &mut a, "select sum(v) from t").await), ["2606"]);
}

/// Mutation: the row is asked of the writer of many while another holds it,
/// and not again once that one has gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_row_is_had_once_its_holder_goes_though_the_writer_of_many_stays() {
    let db = db().await;
    let (mut a, mut b, mut c) = (session(&db), session(&db), session(&db));
    ok(&db, &mut a, "create table t(id int primary key, v int)").await;
    ok(&db, &mut a, "insert into t select g, 0 from generate_series(1, 3000) g").await;
    ok(&db, &mut c, "begin").await;
    ok(&db, &mut c, "select v from t where id = 2500 for update").await;
    ok(&db, &mut a, "begin").await;
    ok(&db, &mut a, "update t set v = 1 where id <= 2000").await;
    ok(&db, &mut b, "set lock_timeout = '20s'").await;
    let reads = begun(&db, b, "select v from t where id = 2500 for update");
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!reads.is_finished(), "a row another holds was locked");
    ok(&db, &mut c, "commit").await;
    // (a goes on: were it waited for, b would run out of time.)
    let (_, answer) = reads.await.unwrap();
    assert_eq!(column(&answer.unwrap()), ["0"]);
    ok(&db, &mut a, "commit").await;
}

/// Mutation: the place in front of the next writers stays after the wait has
/// failed: c waits for b, which holds nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_wait_that_failed_keeps_nobody_out() {
    let db = db().await;
    let (mut a, mut b, mut c) = (session(&db), session(&db), session(&db));
    ok(&db, &mut a, "create table t(id int primary key, v int)").await;
    ok(&db, &mut a, "insert into t values (5, 0)").await;
    ok(&db, &mut a, "begin").await;
    ok(&db, &mut a, "update t set v = 1 where id = 5").await;
    ok(&db, &mut b, "begin").await;
    ok(&db, &mut b, "savepoint s").await;
    ok(&db, &mut b, "set local lock_timeout = '200ms'").await;
    let late = q(&db, &mut b, "select v from t where id = 5 for update").await;
    assert_eq!(code(&late), "55P03");
    ok(&db, &mut b, "rollback to s").await;
    ok(&db, &mut a, "commit").await;
    ok(&db, &mut c, "set lock_timeout = '5s'").await;
    ok(&db, &mut c, "update t set v = 9 where id = 5").await;
    ok(&db, &mut b, "commit").await;
    assert_eq!(column(&ok(&db, &mut c, "select v from t").await), ["9"]);
}

/// Mutation: a writer that met the place waits for its holder's transaction,
/// which has given up and goes on: c waits until b ends.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_writer_behind_a_wait_that_failed_goes_on() {
    let db = db().await;
    let (mut a, mut b, mut c) = (session(&db), session(&db), session(&db));
    ok(&db, &mut a, "create table t(id int primary key, v int)").await;
    ok(&db, &mut a, "insert into t values (5, 0)").await;
    ok(&db, &mut a, "begin").await;
    ok(&db, &mut a, "update t set v = 1 where id = 5").await;
    ok(&db, &mut b, "begin").await;
    ok(&db, &mut b, "savepoint s").await;
    ok(&db, &mut b, "set local lock_timeout = '800ms'").await;
    let reads = begun(&db, b, "select v from t where id = 5 for update");
    tokio::time::sleep(Duration::from_millis(300)).await;
    ok(&db, &mut c, "set lock_timeout = '10s'").await;
    let writes = begun(&db, c, "update t set v = v + 9 where id = 5");
    let (mut b, late) = reads.await.unwrap();
    assert_eq!(code(&late), "55P03");
    assert!(!writes.is_finished());
    ok(&db, &mut b, "rollback to s").await;
    ok(&db, &mut a, "commit").await;
    let (_, answer) = writes.await.unwrap();
    answer.unwrap();
    ok(&db, &mut b, "commit").await;
    assert_eq!(column(&ok(&db, &mut a, "select v from t").await), ["10"]);
}

/// Two writers of many rows each, none of them the row both then ask for.
///
/// Mutation: a row that was found free and not had is not asked for again:
/// 40P01 now and then.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_writers_of_many_ask_for_one_row() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "create table t(id int primary key, v int)").await;
    ok(&db, &mut s, "insert into t select g, 0 from generate_series(1, 2500) g").await;
    for _ in 0..10 {
        let both = std::sync::Arc::new(tokio::sync::Barrier::new(2));
        let mut all = Vec::new();
        for rows in ["id <= 1100", "id > 1100 and id <= 2200"] {
            let (db, both) = (db.clone(), both.clone());
            all.push(tokio::spawn(async move {
                let mut s = session(&db);
                ok(&db, &mut s, "begin").await;
                ok(&db, &mut s, &format!("update t set v = v + 1 where {rows}")).await;
                both.wait().await;
                let v = column(&ok(&db, &mut s, "select v from t where id = 2400 for update").await);
                let v: i32 = v[0].parse().unwrap();
                ok(&db, &mut s, &format!("update t set v = {} where id = 2400", v + 1)).await;
                ok(&db, &mut s, "commit").await;
            }));
        }
        for one in all {
            one.await.unwrap();
        }
    }
    assert_eq!(column(&ok(&db, &mut s, "select v from t where id in (1, 2200, 2400) order by id").await), ["10", "10", "20"]);
}

/// Its lock names the values that were read, so it is another one each time.
///
/// Mutation: the writers are never kept out: 40001 now and then.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_row_whose_key_is_null_is_locked_beside_writers_that_never_pause() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "create table t(id int unique, v int)").await;
    ok(&db, &mut s, "insert into t values (null, 0)").await;
    let done = std::sync::Arc::new(AtomicBool::new(false));
    let mut writers = Vec::new();
    for _ in 0..3 {
        let (db, done) = (db.clone(), done.clone());
        writers.push(tokio::spawn(async move {
            let mut s = session(&db);
            let mut written = 0;
            while !done.load(Ordering::Acquire) {
                ok(&db, &mut s, "update t set v = v + 1").await;
                written += 1;
            }
            written
        }));
    }
    for _ in 0..10 {
        ok(&db, &mut s, "begin").await;
        let v: i64 = column(&ok(&db, &mut s, "select v from t for update").await)[0].parse().unwrap();
        ok(&db, &mut s, &format!("update t set v = {}", v + 1)).await;
        ok(&db, &mut s, "commit").await;
    }
    done.store(true, Ordering::Release);
    let mut written = 10i64;
    for writer in writers {
        written += writer.await.unwrap();
    }
    assert_eq!(column(&ok(&db, &mut s, "select v from t").await), [written.to_string()]);
}

/// Two that lock and write a row each beside writers of the whole table.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn writers_of_many_rows_and_lockers_of_one_lose_nothing() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "create table t(id int primary key, v int)").await;
    ok(&db, &mut s, "insert into t select g, 0 from generate_series(1, 1500) g").await;
    let mut all = Vec::new();
    for n in 0..4 {
        let db = db.clone();
        all.push(tokio::spawn(async move {
            let mut s = session(&db);
            for _ in 0..10 {
                if n == 0 {
                    ok(&db, &mut s, "begin").await;
                    ok(&db, &mut s, "update t set v = v + 1").await;
                    ok(&db, &mut s, "update t set v = v + 1 where id = 1400").await;
                    ok(&db, &mut s, "commit").await;
                    continue;
                }
                ok(&db, &mut s, "begin").await;
                let v = column(&ok(&db, &mut s, "select v from t where id = 1400 for update").await);
                let v: i32 = v[0].parse().unwrap();
                ok(&db, &mut s, &format!("update t set v = {} where id = 1400", v + 1)).await;
                ok(&db, &mut s, "commit").await;
            }
        }));
    }
    for one in all {
        one.await.unwrap();
    }
    assert_eq!(column(&ok(&db, &mut s, "select v from t where id in (1, 1400) order by id").await), ["10", "50"]);
}

/// Mutation: the shape of a body is not asked about where it is written.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_end_label_of_another_block_and_an_empty_statement_are_refused() {
    let db = db().await;
    let mut s = session(&db);
    for body in ["begin perform 1;; end", "<<a>> begin null; end b", "begin loop exit; end loop m; end"] {
        assert_eq!(code(&q(&db, &mut s, &format!("do $$ {body} $$")).await), "42601", "{body}");
        let make = format!("create function x1_f() returns void language plpgsql as $$ {body} $$");
        assert_eq!(code(&q(&db, &mut s, &make).await), "42601", "{body}");
        // A restore says not to look, and what is there runs.
        ok(&db, &mut s, "set check_function_bodies = off").await;
        ok(&db, &mut s, &make).await;
        ok(&db, &mut s, "select x1_f()").await;
        ok(&db, &mut s, "drop function x1_f()").await;
        ok(&db, &mut s, "set check_function_bodies = on").await;
    }
    ok(&db, &mut s, "do $$ -- ;;\n<<a>> begin perform ';;'; <<l>> loop exit l; end loop l; end a; $$").await;
}

/// The buckets of one stretch of time go together where the rows a view keeps
/// of them do not say whose they are; a reader of one delays both. A view of
/// another owner over the same table keeps each once too.
///
/// Mutation: the bucket nobody reads goes alone: after the start the view
/// counts the other one's rows twice.
#[cfg(feature = "columnar")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_view_whose_owner_is_held_counts_each_bucket_once_after_a_start() {
    use super::declared_partition_statements::analytics::pass_now;
    let db = db().await;
    let (mut s, mut reader) = (session(&db), session(&db));
    for sql in [
        "CREATE ROLE ow",
        "CREATE ANALYTICS TABLE bv (ts TIMESTAMPTZ NOT NULL, k INT NOT NULL, v INT) \
         WITH (partition_interval = '1 day', partition_by = 'k', partitions = 2)",
        "CREATE MATERIALIZED VIEW bv_k WITH (refresh = 'continuous') AS SELECT k, count(*) AS c FROM bv GROUP BY k",
        "CREATE MATERIALIZED VIEW bv_free WITH (refresh = 'continuous') AS SELECT k, count(*) AS c FROM bv GROUP BY k",
        "INSERT INTO bv SELECT TIMESTAMPTZ '2026-01-01 05:00+00', g, 1 FROM generate_series(1, 8) g",
        "REFRESH MATERIALIZED VIEW bv_k",
        "REFRESH MATERIALIZED VIEW bv_free",
        "GRANT SELECT ON bv TO ow",
        "ALTER MATERIALIZED VIEW bv_k OWNER TO ow",
        "CREATE POLICY every_row ON bv USING (true)",
        "ALTER TABLE bv ENABLE ROW LEVEL SECURITY",
    ] {
        ok(&db, &mut s, sql).await;
    }
    let buckets = "SELECT relname FROM pg_class WHERE relname LIKE 'bv_p%' ORDER BY 1";
    let names = column(&ok(&db, &mut s, buckets).await);
    assert_eq!(names.len(), 2, "{names:?}");
    for read in [&names[1], &names[0]] {
        ok(&db, &mut reader, "BEGIN").await;
        ok(&db, &mut reader, &format!("SELECT count(*) FROM {read}")).await;
        ok(&db, &mut s, "ALTER TABLE bv SET (retention = '1 day')").await;
        pass_now(&db).await;
        // As after a start: what the stores have is not known any more.
        db.views.rollups.clear();
        for view in ["bv_k", "bv_free"] {
            assert_eq!(column(&ok(&db, &mut s, &format!("SELECT sum(c) FROM {view}")).await), ["8"], "{view} beside a reader of {read}");
        }
        assert_eq!(column(&ok(&db, &mut s, buckets).await), names);
        ok(&db, &mut reader, "COMMIT").await;
    }
    pass_now(&db).await;
    db.views.rollups.clear();
    assert!(ok(&db, &mut s, buckets).await.is_empty());
    for view in ["bv_k", "bv_free"] {
        assert_eq!(column(&ok(&db, &mut s, &format!("SELECT sum(c) FROM {view}")).await), ["8"], "{view}");
    }
}

/// A schema change in a block that is ended while it waits for its table is
/// in the statement log, as one outside a block is.
///
/// Mutation: only what reaches the statement's own run is recorded.
#[cfg(feature = "query_stats")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_schema_change_that_waits_too_long_is_in_the_statement_log() {
    // The statement log is the process's: no test that empties it runs now.
    let _log = crate::core::query_stats::TEST_SERIAL.lock();
    let db = db().await;
    let (mut a, mut b) = (session(&db), session(&db));
    ok(&db, &mut a, "create table x1_logged(id int primary key)").await;
    ok(&db, &mut a, "begin").await;
    ok(&db, &mut a, "insert into x1_logged values (1)").await;
    for (limit, expected) in [("statement_timeout", "57014"), ("lock_timeout", "55P03")] {
        ok(&db, &mut b, &format!("set {limit} = '100ms'")).await;
        for (n, block) in ["begin", "select 1"].into_iter().enumerate() {
            ok(&db, &mut b, block).await;
            let change = format!("alter table x1_logged add column {limit}_{n} int");
            assert_eq!(code(&q(&db, &mut b, &change).await), expected, "{change}");
            let kept: Vec<_> = crate::core::query_stats::recent(usize::MAX).into_iter().filter(|r| r.sql == change).collect();
            ok(&db, &mut b, "rollback").await;
            assert_eq!(kept.len(), 1, "{change}: listed {} times", kept.len());
            assert!(kept[0].error.is_some(), "{change}");
        }
        ok(&db, &mut b, &format!("set {limit} = 0")).await;
    }
    ok(&db, &mut a, "rollback").await;
}
