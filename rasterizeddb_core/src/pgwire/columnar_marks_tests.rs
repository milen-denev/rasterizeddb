//! Rows deleted from the row groups of a column-only table that keep their
//! bytes: who sees them gone, who waits for whom, and what the groups become
//! once nobody does. A session gets the answers it would from a row table.

use super::columnar_tests::{one, tag};
use super::correlated_subquery_tests::pg_rows;
use super::owner_tests::{Session, ok, send, session};
use super::*;
use crate::core::columnar::store::{self, rewrite};
use std::time::Duration;

pub(super) type Stored = Arc<crate::core::row::table::Table<crate::core::storage_providers::backend::DbStorageProvider>>;

/// A switch is the process's: the test that turns one off has it alone, and
/// those that count on it share it.
pub(super) static SWITCH: tokio::sync::RwLock<()> = tokio::sync::RwLock::const_new(());

pub(super) fn stored(db: &Arc<Database>, name: &str) -> Stored {
    let Some(crate::core::database::relation::Relation::Plain(table)) = db.relation(name) else { panic!("{name}") };
    table
}

/// The first row of an answer, its cells joined by `|`.
pub(super) async fn line(db: &Arc<Database>, s: &mut Session, sql: &str) -> String {
    let cells: Vec<String> = pg_rows(db, s, sql).await[0].iter().map(|c| c.clone().unwrap_or_else(|| "NULL".to_string())).collect();
    cells.join("|")
}

pub(super) async fn move_now(db: &Arc<Database>, name: &str) -> u64 {
    crate::pgwire::declared_partition_statements::analytics::move_waiting(db, name).await.unwrap_or_else(|(_, e)| panic!("{name}: {e}"))
}

/// `name (id INT, v INT)`, column-only, with ids 1 to `n` in one row group,
/// `v` the id.
pub(super) async fn grouped(db: &Arc<Database>, s: &mut Session, name: &str, n: u32) -> Stored {
    ok(db, s, &format!("CREATE TABLE {name} (id INT, v INT) USING column_only")).await;
    ok(db, s, &format!("INSERT INTO {name} SELECT i, i FROM generate_series(1, {n}) i")).await;
    move_now(db, name).await;
    stored(db, name)
}

async fn manifest(table: &Stored) -> crate::core::columnar::group::Manifest {
    store::manifest(&table.io_schema).await.unwrap()
}

/// The table's groups are tidied up until `done` says so of its manifest.
async fn tidied(table: &Stored, done: impl Fn(&crate::core::columnar::group::Manifest) -> bool) {
    for _ in 0..80 {
        rewrite::pass(&**table, false).await.unwrap();
        if done(&manifest(table).await) {
            return;
        }
        // (Another test's merge may be running, or a snapshot be in the way.)
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let m = manifest(table).await;
    panic!("{}: {} groups, {} with rows deleted", table.schema.name, m.live().count(), m.marks.len());
}

pub(super) async fn on_disk(dir: &std::path::Path, name: &str) -> Arc<Database> {
    crate::replication::test_support::init_globals();
    Arc::new(Database::new_named(&dir.to_string_lossy(), false, name).await)
}

/// A `DELETE` of some of a group's rows writes no group again. The rows are
/// gone for the transaction itself and, once it has committed, for every
/// snapshot since, and for no other.
#[tokio::test(flavor = "multi_thread")]
async fn rows_deleted_from_a_group_are_gone_for_who_sees_the_delete() {
    let _on = SWITCH.read().await;
    let db = crate::replication::test_support::in_memory_database().await;
    let (mut a, mut b, mut old) = (session(&db), session(&db), session(&db));
    let table = grouped(&db, &mut a, "vm", 1000).await;
    let end = store::segment_end(&*table).await;
    let sums = "SELECT count(*), count(v), sum(v), min(id), max(id) FROM vm";
    ok(&db, &mut old, "BEGIN ISOLATION LEVEL REPEATABLE READ").await;
    assert_eq!(line(&db, &mut old, sums).await, "1000|1000|500500|1|1000");
    ok(&db, &mut a, "BEGIN").await;
    assert_eq!(tag(&db, &mut a, "DELETE FROM vm WHERE id <= 10").await.unwrap(), "DELETE 10");
    assert_eq!(line(&db, &mut a, sums).await, "990|990|500445|11|1000");
    assert_eq!(line(&db, &mut b, sums).await, "1000|1000|500500|1|1000");
    // Of the rows left only.
    assert_eq!(tag(&db, &mut a, "DELETE FROM vm WHERE id <= 12").await.unwrap(), "DELETE 2");
    ok(&db, &mut a, "COMMIT").await;
    for s in [&mut a, &mut b] {
        assert_eq!(line(&db, s, sums).await, "988|988|500422|13|1000");
        assert_eq!(one(&db, s, "SELECT count(*) FROM vm WHERE id < 20").await, "7");
        assert_eq!(pg_rows(&db, s, "SELECT id FROM vm WHERE id IN (5, 12, 13)").await, [[Some("13".to_string())]]);
    }
    assert_eq!(line(&db, &mut old, sums).await, "1000|1000|500500|1|1000");
    // One rolled back is as if never.
    ok(&db, &mut b, "BEGIN").await;
    assert_eq!(tag(&db, &mut b, "DELETE FROM vm WHERE id > 500").await.unwrap(), "DELETE 500");
    assert_eq!(one(&db, &mut b, "SELECT count(*) FROM vm").await, "488");
    ok(&db, &mut b, "ROLLBACK").await;
    assert_eq!(line(&db, &mut b, sums).await, "988|988|500422|13|1000");
    let m = manifest(&table).await;
    assert!(m.marked, "a group was written again");
    assert_eq!(store::segment_end(&*table).await, end);
    // The older snapshot reads what it did, whatever is tidied up beside it.
    rewrite::pass(&*table, false).await.unwrap();
    assert_eq!(line(&db, &mut old, sums).await, "1000|1000|500500|1|1000");
    ok(&db, &mut old, "COMMIT").await;
    assert_eq!(line(&db, &mut old, sums).await, "988|988|500422|13|1000");
    assert_eq!(store::figures(&*table).await.unwrap().rows, 988);
    // All that are left, and none after that.
    assert_eq!(tag(&db, &mut a, "DELETE FROM vm").await.unwrap(), "DELETE 988");
    assert_eq!(tag(&db, &mut a, "DELETE FROM vm WHERE id > 0").await.unwrap(), "DELETE 0");
    assert_eq!(one(&db, &mut a, "SELECT count(*) FROM vm").await, "0");
}

/// Deletes undone to a savepoint, one inside the other, down to the last row
/// of the group.
#[tokio::test(flavor = "multi_thread")]
async fn deletes_are_undone_to_a_savepoint() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    grouped(&db, &mut s, "sv", 100).await;
    let left = "SELECT count(*), min(id) FROM sv";
    for (sql, want, then) in [
        ("BEGIN", "", ""),
        ("DELETE FROM sv WHERE id <= 10", "DELETE 10", "90|11"),
        ("SAVEPOINT p", "", ""),
        ("DELETE FROM sv WHERE id <= 20", "DELETE 10", "80|21"),
        ("SAVEPOINT q", "", ""),
        ("DELETE FROM sv WHERE id > 0", "DELETE 80", "0|NULL"),
        ("ROLLBACK TO SAVEPOINT q", "", "80|21"),
        ("ROLLBACK TO SAVEPOINT p", "", "90|11"),
        ("DELETE FROM sv WHERE id <= 15", "DELETE 5", "85|16"),
        ("RELEASE SAVEPOINT p", "", "85|16"),
        ("COMMIT", "", "85|16"),
    ] {
        let got = tag(&db, &mut s, sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
        if !want.is_empty() {
            assert_eq!(got, want, "{sql}");
        }
        if !then.is_empty() {
            assert_eq!(line(&db, &mut s, left).await, then, "{sql}");
        }
    }
}

/// A condition is not asked of a row that is gone: it may fail on it.
///
/// Mutation: `exec::run::matching` takes the gone rows out of its hits
/// instead.
#[tokio::test(flavor = "multi_thread")]
async fn a_condition_that_fails_on_a_deleted_row_is_not_asked_of_it() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE dz (id INT, v INT) USING column_only").await;
    ok(&db, &mut s, "INSERT INTO dz SELECT i, i % 5 FROM generate_series(1, 1000) i").await;
    move_now(&db, "dz").await;
    assert!(send(&db, &mut s, "DELETE FROM dz WHERE 1 / v < 5").await.unwrap_err().contains("22012"));
    ok(&db, &mut s, "BEGIN").await;
    assert_eq!(tag(&db, &mut s, "DELETE FROM dz WHERE v = 0").await.unwrap(), "DELETE 200");
    assert_eq!(tag(&db, &mut s, "DELETE FROM dz WHERE 4 / v = 1 AND v = 4").await.unwrap(), "DELETE 200");
    ok(&db, &mut s, "COMMIT").await;
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM dz WHERE 1 / v < 5").await, "600");
    assert_eq!(tag(&db, &mut s, "DELETE FROM dz WHERE 1 / v < 5").await.unwrap(), "DELETE 600");
}

/// Two sessions delete from one group. Of different rows neither waits; of
/// the same row the second waits for the first, and goes by how it ended.
#[tokio::test(flavor = "multi_thread")]
async fn a_delete_waits_for_another_of_the_same_row_only() {
    let _on = SWITCH.read().await;
    let db = crate::replication::test_support::in_memory_database().await;
    let (mut a, mut b) = (session(&db), session(&db));
    grouped(&db, &mut a, "tw", 1000).await;
    ok(&db, &mut a, "CREATE TABLE th (id INT, v INT)").await;
    ok(&db, &mut a, "INSERT INTO th SELECT i, i FROM generate_series(1, 1000) i").await;
    for t in ["th", "tw"] {
        // Side by side.
        ok(&db, &mut a, "BEGIN").await;
        ok(&db, &mut b, "BEGIN").await;
        assert_eq!(tag(&db, &mut a, &format!("DELETE FROM {t} WHERE id = 1")).await.unwrap(), "DELETE 1");
        assert_eq!(tag(&db, &mut b, &format!("DELETE FROM {t} WHERE id = 2")).await.unwrap(), "DELETE 1");
        ok(&db, &mut b, "COMMIT").await;
        ok(&db, &mut a, "COMMIT").await;
        for (id, end, level, want) in [
            (50, "COMMIT", "READ COMMITTED", Some("DELETE 0")),
            (51, "ROLLBACK", "READ COMMITTED", Some("DELETE 1")),
            (52, "COMMIT", "REPEATABLE READ", None),
            (53, "ROLLBACK", "REPEATABLE READ", Some("DELETE 1")),
        ] {
            ok(&db, &mut a, "BEGIN").await;
            assert_eq!(tag(&db, &mut a, &format!("DELETE FROM {t} WHERE id = {id}")).await.unwrap(), "DELETE 1");
            ok(&db, &mut b, &format!("BEGIN ISOLATION LEVEL {level}")).await;
            let begun = std::time::Instant::now();
            let same = format!("DELETE FROM {t} WHERE id = {id}");
            let (got, ()) = tokio::join!(tag(&db, &mut b, &same), async {
                tokio::time::sleep(Duration::from_millis(200)).await;
                ok(&db, &mut a, end).await;
            });
            assert!(begun.elapsed() >= Duration::from_millis(200), "{t} {id}: did not wait");
            match want {
                Some(want) => assert_eq!(got.as_deref(), Ok(want), "{t} {id}"),
                None => {
                    let e = got.expect_err("a row deleted since");
                    assert!(e.contains("40001") && e.contains("could not serialize access") && !e.contains("[retryable]"), "{t} {id}: {e}");
                }
            }
            ok(&db, &mut b, if want.is_some() { "COMMIT" } else { "ROLLBACK" }).await;
        }
        // Every row, one of them another's: by itself.
        ok(&db, &mut a, "BEGIN").await;
        ok(&db, &mut a, &format!("DELETE FROM {t} WHERE id = 60")).await;
        let all = format!("DELETE FROM {t}");
        let (got, ()) = tokio::join!(tag(&db, &mut b, &all), async {
            tokio::time::sleep(Duration::from_millis(100)).await;
            ok(&db, &mut a, "COMMIT").await;
        });
        assert_eq!(got.as_deref(), Ok("DELETE 993"), "{t}");
    }
}

/// Two sessions that each want the row the other took: one is told so.
#[tokio::test(flavor = "multi_thread")]
async fn two_deletes_crosswise_are_a_deadlock_for_one() {
    async fn second(db: &Arc<Database>, s: &mut Session, id: u32) -> Result<String, String> {
        let got = tag(db, s, &format!("DELETE FROM dx WHERE id = {id}")).await;
        ok(db, s, if got.is_ok() { "COMMIT" } else { "ROLLBACK" }).await;
        got
    }
    let db = crate::replication::test_support::in_memory_database().await;
    let (mut a, mut b) = (session(&db), session(&db));
    grouped(&db, &mut a, "dx", 100).await;
    ok(&db, &mut a, "BEGIN").await;
    ok(&db, &mut b, "BEGIN").await;
    ok(&db, &mut a, "DELETE FROM dx WHERE id = 1").await;
    ok(&db, &mut b, "DELETE FROM dx WHERE id = 2").await;
    let both = async { tokio::join!(second(&db, &mut a, 2), second(&db, &mut b, 1)) };
    let (x, y) = tokio::time::timeout(Duration::from_secs(9), both).await.expect("one of them ends");
    let told: Vec<&String> = [&x, &y].into_iter().filter_map(|r| r.as_ref().err()).collect();
    assert!(told.len() == 1 && told[0].contains("40P01"), "{x:?} {y:?}");
    assert_eq!(one(&db, &mut a, "SELECT count(*) FROM dx").await, "98");
}

/// Rows moved into row groups and a change of the table after a snapshot: a
/// `DELETE` under it finds the rows in neither place, and is told so.
#[tokio::test(flavor = "multi_thread")]
async fn a_delete_older_than_a_move_and_an_alter_is_not_answered_nothing() {
    let db = crate::replication::test_support::in_memory_database().await;
    let (mut a, mut old) = (session(&db), session(&db));
    ok(&db, &mut a, "CREATE TABLE ma (id INT, v INT) USING column_only").await;
    ok(&db, &mut a, "INSERT INTO ma VALUES (1, 1), (2, 2), (3, 3)").await;
    ok(&db, &mut a, "CREATE TABLE beside (n INT)").await;
    ok(&db, &mut old, "BEGIN ISOLATION LEVEL REPEATABLE READ").await;
    assert_eq!(one(&db, &mut old, "SELECT count(*) FROM beside").await, "0");
    assert_eq!(move_now(&db, "ma").await, 3);
    ok(&db, &mut a, "ALTER TABLE ma ADD COLUMN w INT").await;
    let e = tag(&db, &mut old, "DELETE FROM ma WHERE id = 2").await.expect_err("rows this snapshot does not see");
    assert!(e.contains("40001") && !e.contains("[retryable]"), "{e}");
    ok(&db, &mut old, "ROLLBACK").await;
    assert_eq!(tag(&db, &mut old, "DELETE FROM ma WHERE id = 2").await.unwrap(), "DELETE 1");
}

/// A delete that came to nothing is not remembered by the group once the
/// status log forgets the transaction: read as one that committed, the rows
/// would be gone. A reader of the groups does not hold that up.
///
/// Mutation: `store::sweep_only` without its `unmarked`.
#[tokio::test(flavor = "multi_thread")]
async fn a_rolled_back_delete_is_not_forgotten_as_one_that_committed() {
    let _on = SWITCH.read().await;
    let dir = tempfile::tempdir().unwrap();
    let db = on_disk(dir.path(), "marks_swept").await;
    let mut s = session(&db);
    let table = grouped(&db, &mut s, "rb", 1000).await;
    ok(&db, &mut s, "DELETE FROM rb WHERE id = 1").await;
    let tx = db.transactions.begin();
    let seen = table.visibility_for(tx);
    assert_eq!(Box::pin(store::delete_where(&table, "id <= 100", None, None, &seen, tx)).await.unwrap(), 99);
    drop(seen);
    let of_it = |m: &crate::core::columnar::group::Manifest| m.marks.values().any(|m| m.sets().iter().any(|(by, _)| *by == tx));
    assert!(of_it(&manifest(&table).await));
    db.abort_transaction(tx);
    let count = "SELECT count(*), sum(v) FROM rb";
    assert_eq!(line(&db, &mut s, count).await, "999|500499");
    let reader = store::held(&*table).await;
    let swept = table.neutralize_aborted_now().await.unwrap().advanced_to;
    assert!(swept.is_some_and(|bound| bound > tx), "{swept:?} is not past {tx}");
    drop(reader);
    assert!(!of_it(&manifest(&table).await), "forgotten and still written down");
    assert_eq!(line(&db, &mut s, count).await, "999|500499");

    drop((table, s));
    drop(db);
    crate::core::wal::remove_for(&dir.path().to_string_lossy());
    let db = on_disk(dir.path(), "marks_swept").await;
    let mut s = session(&db);
    assert_eq!(line(&db, &mut s, count).await, "999|500499");
}

/// What a transaction that rolled back, or that a crash cut off, did to the
/// row groups is not read as done once its outcome is forgotten: a group it
/// added, a drop, and rows it noted as deleted. Nor after a restart.
///
/// Mutations: `store::sweep_only` without its test of `created_tx`, its
/// `undone`, its `unmarked`.
#[tokio::test(flavor = "multi_thread")]
async fn what_was_undone_stays_so_when_its_outcome_is_forgotten() {
    let _on = SWITCH.read().await;
    for crash in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_string_lossy().to_string();
        let mut db = on_disk(dir.path(), "undone_forgotten").await;
        let mut s = session(&db);
        let mut undone = Vec::new();
        for name in ["added", "dropped", "marked"] {
            let table = grouped(&db, &mut s, name, 1000).await;
            let tx = db.transactions.begin();
            let seen = table.visibility_for(tx);
            match name {
                "added" => {
                    let (g, _) = store::seen(&*table, &seen).await.unwrap().remove(0);
                    let none = std::sync::Arc::new(vec![0u64; (g.rows as usize).div_ceil(64)]);
                    let again = rewrite::without(&*table, &g, &none).await.unwrap();
                    assert_eq!(store::append(&*table, vec![again], tx).await.unwrap(), 1000);
                }
                "dropped" => assert_eq!(store::drop_all(&*table, &seen, tx).await.unwrap(), 1000),
                _ => assert_eq!(Box::pin(store::delete_where(&table, "id <= 100", None, None, &seen, tx)).await.unwrap(), 100),
            }
            drop(seen);
            if !crash {
                db.abort_transaction(tx);
            }
            undone.push(tx);
        }
        if crash {
            db.sync_durable().unwrap();
            drop(s);
            drop(db);
            crate::core::wal::remove_for(&root);
            db = on_disk(dir.path(), "undone_forgotten").await;
            s = session(&db);
        }
        for round in ["undone", "forgotten", "opened again"] {
            for name in ["added", "dropped", "marked"] {
                let sql = format!("SELECT count(*), sum(v) FROM {name}");
                assert_eq!(line(&db, &mut s, &sql).await, "1000|500500", "{name}, {round}, crash: {crash}");
            }
            if round == "undone" {
                for _ in 0..9_000 {
                    db.transactions.commit(db.transactions.begin());
                }
                db.transactions.settle_now();
                for name in db.table_names() {
                    if let Some(t) = db.table_for_tests(&name)
                        && !t.is_shell()
                    {
                        t.neutralize_aborted_now().await.unwrap();
                    }
                }
                let mut forgotten = db.transactions.try_forget();
                // (A replaced instance of a table holds its place until its
                // vacuum task sees that it is gone.)
                for _ in 0..600 {
                    if undone.iter().all(|tx| *tx < forgotten) {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    forgotten = db.transactions.try_forget();
                }
                assert!(undone.iter().all(|tx| *tx < forgotten), "forgotten below {forgotten} only, not {undone:?}");
            } else if round == "forgotten" {
                drop(s);
                drop(db);
                crate::core::wal::remove_for(&root);
                db = on_disk(dir.path(), "undone_forgotten").await;
                s = session(&db);
            }
        }
    }
}

/// Many small loads end up in few groups, and a group that lost many of its
/// rows is written again without them.
#[tokio::test(flavor = "multi_thread")]
async fn small_and_sparse_groups_are_written_again() {
    let _on = SWITCH.read().await;
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE sm (id INT, v INT) USING column_only").await;
    for n in 0..64 {
        ok(&db, &mut s, &format!("INSERT INTO sm SELECT i, i FROM generate_series({}, {}) i", n * 300 + 1, n * 300 + 300)).await;
        move_now(&db, "sm").await;
    }
    let table = stored(&db, "sm");
    let sums = "SELECT count(*), count(DISTINCT id), sum(v) FROM sm";
    assert_eq!(line(&db, &mut s, sums).await, "19200|19200|184329600");
    tidied(&table, |m| m.live().count() <= 8).await;
    assert_eq!(line(&db, &mut s, sums).await, "19200|19200|184329600");
    assert_eq!(tag(&db, &mut s, "DELETE FROM sm WHERE id % 2 = 0").await.unwrap(), "DELETE 9600");
    assert_eq!(line(&db, &mut s, sums).await, "9600|9600|92160000");
    tidied(&table, |m| m.marks.is_empty() && m.live().map(|g| g.rows).sum::<u32>() == 9600).await;
    assert_eq!(line(&db, &mut s, sums).await, "9600|9600|92160000");
    // None left: no group either.
    ok(&db, &mut s, "DELETE FROM sm WHERE id > 0").await;
    tidied(&table, |m| m.live().count() == 0).await;
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM sm").await, "0");
}

/// Tidies `table` up in the background until the test has ended.
fn tidying(table: &Stored) -> tokio::task::JoinHandle<()> {
    let table = table.clone();
    tokio::spawn(async move {
        for _ in 0..200 {
            let _ = rewrite::pass(&*table, false).await;
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
}

/// Rows deleted while the groups they are in are being put together are gone
/// from the new group as well, for those who see the delete.
///
/// Mutation: `store::rewrite::rewrite_groups` writes the new group without
/// `carried`.
#[tokio::test(flavor = "multi_thread")]
async fn a_delete_beside_a_merge_is_carried_over() {
    let _on = SWITCH.read().await;
    let db = crate::replication::test_support::in_memory_database().await;
    let (mut s, mut old) = (session(&db), session(&db));
    let stop = rewrite::hooks::stop_at("pm");
    ok(&db, &mut s, "CREATE TABLE pm (id INT, v INT) USING column_only").await;
    for n in 0..8 {
        ok(&db, &mut s, &format!("INSERT INTO pm SELECT i, i FROM generate_series({}, {}) i", n * 100 + 1, n * 100 + 100)).await;
        move_now(&db, "pm").await;
    }
    let table = stored(&db, "pm");
    let sums = "SELECT count(*), sum(v) FROM pm";
    ok(&db, &mut old, "BEGIN ISOLATION LEVEL REPEATABLE READ").await;
    assert_eq!(line(&db, &mut old, sums).await, "800|320400");
    let task = tidying(&table);
    tokio::time::timeout(Duration::from_secs(20), stop.reached.notified()).await.expect("a merge begins");
    assert_eq!(tag(&db, &mut s, "DELETE FROM pm WHERE id IN (5, 305, 705)").await.unwrap(), "DELETE 3");
    stop.go_on.notify_one();
    for _ in 0..200 {
        if manifest(&table).await.live().count() == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    task.abort();
    let m = manifest(&table).await;
    let groups: Vec<_> = m.live().collect();
    assert_eq!(groups.len(), 1);
    assert_eq!((groups[0].rows, m.marks[&groups[0].id].sets()[0].1.len()), (800, 3));
    assert_eq!(line(&db, &mut s, sums).await, "797|319385");
    assert_eq!(line(&db, &mut old, sums).await, "800|320400");
    ok(&db, &mut old, "COMMIT").await;
    assert_eq!(line(&db, &mut old, sums).await, "797|319385");
}

/// A table is dropped or changed while its groups are being put together: the
/// statement ends, and so does the merge, without a trace.
#[tokio::test(flavor = "multi_thread")]
async fn a_table_is_changed_beside_a_merge() {
    let _on = SWITCH.read().await;
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for (at, sql) in ["DROP TABLE {t}", "ALTER TABLE {t} SET ACCESS METHOD heap", "ALTER TABLE {t} ADD COLUMN w INT"].iter().enumerate() {
        let t = format!("pc{at}");
        let stop = rewrite::hooks::stop_at(&t);
        let table = grouped(&db, &mut s, &t, 100).await;
        ok(&db, &mut s, &format!("DELETE FROM {t} WHERE id > 40")).await;
        let task = tidying(&table);
        tokio::time::timeout(Duration::from_secs(20), stop.reached.notified()).await.expect("a merge begins");
        let sql = sql.replace("{t}", &t);
        let change = async { tokio::join!(ok(&db, &mut s, &sql), async {
            tokio::time::sleep(Duration::from_millis(100)).await;
            stop.go_on.notify_one();
        }) };
        tokio::time::timeout(Duration::from_secs(9), change).await.unwrap_or_else(|_| panic!("{sql}: does not end"));
        if at > 0 {
            assert_eq!(line(&db, &mut s, &format!("SELECT count(*), sum(v) FROM {t}")).await, "40|820", "{sql}");
        }
        task.abort();
    }
}

/// An export has the rows its snapshot sees: none that was deleted from a
/// group, and those that wait in the row files, which it leaves there.
#[tokio::test(flavor = "multi_thread")]
async fn an_export_has_the_rows_that_are_left() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    let table = grouped(&db, &mut s, "ex", 3000).await;
    ok(&db, &mut s, "DELETE FROM ex WHERE id % 10 = 0").await;
    ok(&db, &mut s, "INSERT INTO ex VALUES (5001, 1), (5002, NULL), (5003, 3)").await;
    let sums = |t: &str| format!("SELECT count(*), count(v), sum(id), sum(v) FROM {t}");
    let want = line(&db, &mut s, &sums("ex")).await;
    let waits = async || {
        let seen = table.visibility_for(crate::core::mvcc::transaction::FROZEN_TX);
        store::stored::Waiting::new(&*table, &seen).await.unwrap().next_group(&*table, &seen).await.unwrap().map_or(0, |some| some.rows())
    };
    assert_eq!(tag(&db, &mut s, "EXPORT CRDB FROM ex INTO px").await.unwrap(), "EXPORT 2703");
    assert_eq!(waits().await, 3, "an export moved the rows that waited");
    ok(&db, &mut s, "CREATE TABLE back (id INT, v INT)").await;
    assert_eq!(tag(&db, &mut s, "IMPORT CRDB INTO back FROM px").await.unwrap(), "IMPORT 2703");
    assert_eq!(line(&db, &mut s, &sums("back")).await, want);
    // What the block itself wrote and deleted.
    ok(&db, &mut s, "BEGIN").await;
    ok(&db, &mut s, "INSERT INTO ex VALUES (6000, 6)").await;
    ok(&db, &mut s, "DELETE FROM ex WHERE id IN (1, 2, 5001)").await;
    assert_eq!(tag(&db, &mut s, "EXPORT CRDB FROM ex INTO pb").await.unwrap(), "EXPORT 2701");
    ok(&db, &mut s, "ROLLBACK").await;
    assert_eq!(line(&db, &mut s, &sums("ex")).await, want);
    assert_eq!(tag(&db, &mut s, "EXPORT CRDB FROM ex INTO pd DRAIN").await.unwrap(), "EXPORT 2703");
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM ex").await, "0");
    ok(&db, &mut s, "CREATE TABLE again (id INT, v INT) USING column_only").await;
    ok(&db, &mut s, "IMPORT CRDB INTO again FROM pd").await;
    assert_eq!(line(&db, &mut s, &sums("again")).await, want);
}

/// A NULL in a row that was deleted is not in the way of `SET NOT NULL`, and
/// a row that was is not in that of a `CHECK`.
#[tokio::test(flavor = "multi_thread")]
async fn a_constraint_is_not_held_against_deleted_rows() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE nn (id INT, v INT) USING column_only").await;
    ok(&db, &mut s, "INSERT INTO nn SELECT i, CASE WHEN i > 3 THEN i END FROM generate_series(1, 500) i").await;
    move_now(&db, "nn").await;
    ok(&db, &mut s, "DELETE FROM nn WHERE id <= 2").await;
    assert!(send(&db, &mut s, "ALTER TABLE nn ALTER COLUMN v SET NOT NULL").await.unwrap_err().contains("23502"));
    ok(&db, &mut s, "DELETE FROM nn WHERE id = 3").await;
    ok(&db, &mut s, "ALTER TABLE nn ALTER COLUMN v SET NOT NULL").await;
    ok(&db, &mut s, "ALTER TABLE nn ADD CONSTRAINT above CHECK (id > 3)").await;
    assert_eq!(line(&db, &mut s, "SELECT count(*), min(id) FROM nn").await, "497|4");
}

/// A `DELETE` through a partitioned table that meets another's in its second
/// partition counts each row once.
#[tokio::test(flavor = "multi_thread")]
async fn a_conflict_in_a_partition_counts_no_row_twice() {
    let db = crate::replication::test_support::in_memory_database().await;
    let (mut a, mut b) = (session(&db), session(&db));
    ok(&db, &mut a, "CREATE TABLE pt (id INT, v INT) PARTITION BY RANGE (id)").await;
    for (n, from, to) in [(1, 1, 101), (2, 101, 201)] {
        ok(&db, &mut a, &format!("CREATE TABLE pt_{n} PARTITION OF pt FOR VALUES FROM ({from}) TO ({to})")).await;
        ok(&db, &mut a, &format!("ALTER TABLE pt_{n} SET ACCESS METHOD column_only")).await;
    }
    ok(&db, &mut a, "INSERT INTO pt SELECT i, i FROM generate_series(1, 200) i").await;
    move_now(&db, "pt_1").await;
    move_now(&db, "pt_2").await;
    for (round, block) in [(0, false), (1, true)] {
        // (The ids of this round: 50 of each partition.)
        let of = format!("(id - 1) % 100 / 50 = {round}");
        ok(&db, &mut a, "BEGIN").await;
        ok(&db, &mut a, &format!("DELETE FROM pt WHERE id = {}", 150 + round * 50)).await;
        if block {
            ok(&db, &mut b, "BEGIN").await;
        }
        let sql = format!("DELETE FROM pt WHERE {of}");
        let (got, ()) = tokio::join!(tag(&db, &mut b, &sql), async {
            tokio::time::sleep(Duration::from_millis(150)).await;
            ok(&db, &mut a, "COMMIT").await;
        });
        assert_eq!(got.as_deref(), Ok("DELETE 99"), "round {round}");
        if block {
            ok(&db, &mut b, "COMMIT").await;
        }
        assert_eq!(one(&db, &mut a, &format!("SELECT count(*) FROM pt WHERE {of}")).await, "0", "round {round}");
    }
}

/// A change stream is told of each row that went, once: of none whose delete
/// was undone, and of none that only changed its place.
#[cfg(feature = "logical_replication")]
#[tokio::test(flavor = "multi_thread")]
async fn a_change_stream_is_told_of_each_deleted_row_once() {
    use super::feature_round_tests::ok as rows;
    let _on = SWITCH.read().await;
    let dir = tempfile::tempdir().unwrap();
    let db = on_disk(dir.path(), "marks_stream").await;
    let mut s = session(&db);
    let table = grouped(&db, &mut s, "cs", 100).await;
    rows(&db, &mut s, "SELECT pg_create_logical_replication_slot('marks_stream', 'test_decoding', true)").await;
    ok(&db, &mut s, "DELETE FROM cs WHERE id <= 40").await;
    ok(&db, &mut s, "BEGIN").await;
    ok(&db, &mut s, "DELETE FROM cs WHERE id <= 60").await;
    ok(&db, &mut s, "ROLLBACK").await;
    tidied(&table, |m| m.marks.is_empty()).await;
    ok(&db, &mut s, "DELETE FROM cs WHERE id <= 42").await;
    let changes = rows(&db, &mut s, "SELECT * FROM pg_logical_slot_get_changes('marks_stream', NULL, NULL)").await;
    let mut told: Vec<String> = changes.iter().filter_map(|r| r.get(2).cloned().flatten()).filter(|d| d.contains("cs: ")).collect();
    assert_eq!(told.len(), 42, "{told:?}");
    assert!(told.iter().all(|d| d.contains(": DELETE: ")), "{told:?}");
    told.sort();
    told.dedup();
    assert_eq!(told.len(), 42);
    rows(&db, &mut s, "SELECT pg_drop_replication_slot('marks_stream')").await;
}

/// With the switch off a `DELETE` writes the groups again and nothing an
/// older server does not know; rows deleted before stay deleted. `VACUUM
/// FULL` takes the records of them away, the table and its ids as they were.
#[tokio::test(flavor = "multi_thread")]
async fn the_switch_is_turned_off_and_the_files_are_an_older_servers_again() {
    let _alone = SWITCH.write().await;
    struct On;
    impl Drop for On {
        fn drop(&mut self) {
            crate::core::columnar::marks::set_enabled(true);
        }
    }
    let _on = On;
    let dir = tempfile::tempdir().unwrap();
    let db = on_disk(dir.path(), "marks_off").await;
    let mut s = session(&db);
    let table = grouped(&db, &mut s, "sw", 1000).await;
    let sums = "SELECT count(*), sum(v) FROM sw";
    crate::core::columnar::marks::set_enabled(false);
    assert_eq!(tag(&db, &mut s, "DELETE FROM sw WHERE id = 1").await.unwrap(), "DELETE 1");
    assert!(!manifest(&table).await.marked);
    crate::core::columnar::marks::set_enabled(true);
    assert_eq!(tag(&db, &mut s, "DELETE FROM sw WHERE id = 2").await.unwrap(), "DELETE 1");
    assert!(manifest(&table).await.marked);
    crate::core::columnar::marks::set_enabled(false);
    assert_eq!(line(&db, &mut s, sums).await, "998|500497");
    assert_eq!(tag(&db, &mut s, "DELETE FROM sw WHERE id <= 3").await.unwrap(), "DELETE 1");
    assert_eq!(line(&db, &mut s, sums).await, "997|500494");
    crate::core::columnar::marks::set_enabled(true);
    assert_eq!(tag(&db, &mut s, "DELETE FROM sw WHERE id = 4").await.unwrap(), "DELETE 1");
    ok(&db, &mut s, "VACUUM FULL sw").await;
    let table = stored(&db, "sw");
    let m = manifest(&table).await;
    assert!(!m.marked && m.live().count() == 1, "{} groups, marked: {}", m.live().count(), m.marked);
    assert_eq!(line(&db, &mut s, sums).await, "996|500490");

    drop((table, s));
    drop(db);
    crate::core::wal::remove_for(&dir.path().to_string_lossy());
    let db = on_disk(dir.path(), "marks_off").await;
    let mut s = session(&db);
    assert_eq!(line(&db, &mut s, sums).await, "996|500490");
    // No id is given twice: the manifest is read again.
    for id in 2001..2006 {
        ok(&db, &mut s, &format!("INSERT INTO sw VALUES ({id}, 0)")).await;
        move_now(&db, "sw").await;
    }
    ok(&db, &mut s, "DELETE FROM sw WHERE id = 2003").await;
    drop(s);
    drop(db);
    crate::core::wal::remove_for(&dir.path().to_string_lossy());
    let db = on_disk(dir.path(), "marks_off").await;
    let mut s = session(&db);
    assert_eq!(line(&db, &mut s, sums).await, "1000|500490");
}

/// Loads, deletes, blocks, savepoints, moves and merges, by a seed: the table
/// answers as a row table does, to an older snapshot too.
#[tokio::test(flavor = "multi_thread")]
async fn a_column_only_table_answers_as_a_row_table() {
    const T: [&str; 2] = ["rh", "rc"];
    async fn same(db: &Arc<Database>, s: &mut Session, what: &str) {
        let mut said = Vec::new();
        for t in T {
            said.push(line(db, s, &format!("SELECT count(*), count(DISTINCT id), sum(id), count(v), sum(v) FROM {t}")).await);
        }
        assert_eq!(said[0], said[1], "{what}");
    }
    let db = crate::replication::test_support::in_memory_database().await;
    let (mut s, mut old) = (session(&db), session(&db));
    // (A row lock asks a row table for a key.)
    ok(&db, &mut s, "CREATE TABLE rh (id INT PRIMARY KEY, v INT)").await;
    ok(&db, &mut s, "CREATE TABLE rc (id INT, v INT) USING column_only").await;
    let mut x = 0x9e37_79b9_7f4a_7c15u64;
    let mut roll = move |n: u64| {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        x % n
    };
    let (mut next, mut watching, mut log) = (1u64, false, String::new());
    for round in 0..45 {
        let block = roll(3) == 0;
        let steps = if block { 1 + roll(5) } else { 1 };
        if block {
            ok(&db, &mut s, "BEGIN").await;
            log.push_str(" BEGIN");
        }
        let mut saved = false;
        for _ in 0..steps {
            let sql = match roll(12) {
                0..3 => {
                    let n = 1 + roll(60);
                    let rows: Vec<String> =
                        (next..next + n).map(|i| if i % 9 == 0 { format!("({i}, NULL)") } else { format!("({i}, {})", i % 23) }).collect();
                    next += n;
                    format!("INSERT INTO {{t}} VALUES {}", rows.join(","))
                }
                3 | 4 => {
                    let from = roll(next);
                    format!("DELETE FROM {{t}} WHERE id BETWEEN {from} AND {}", from + roll(80))
                }
                5 => format!("DELETE FROM {{t}} WHERE v = {}", roll(23)),
                8 => {
                    let from = roll(next);
                    format!("UPDATE {{t}} SET v = v + 1 WHERE id BETWEEN {from} AND {}", from + roll(80))
                }
                9 => format!("UPDATE {{t}} SET v = CASE WHEN id % 5 > 0 THEN {} END WHERE v = {} OR v IS NULL", roll(23), roll(23)),
                10 => format!("UPDATE {{t}} AS x SET v = (SELECT max(y.v) FROM {{t}} y WHERE y.id < {}) WHERE x.id % 13 = {}", 5 + roll(50), roll(13)),
                11 => format!("SELECT id FROM {{t}} WHERE id % 7 = {} ORDER BY id LIMIT {} FOR UPDATE", roll(7), 1 + roll(9)),
                6 if block && !saved => {
                    saved = true;
                    ok(&db, &mut s, "SAVEPOINT p").await;
                    log.push_str(" SAVEPOINT");
                    continue;
                }
                _ if saved => {
                    ok(&db, &mut s, "ROLLBACK TO SAVEPOINT p").await;
                    log.push_str(" BACK");
                    continue;
                }
                _ => format!("DELETE FROM {{t}} WHERE id % 11 = {}", roll(11)),
            };
            let mut tags = Vec::new();
            for t in T {
                tags.push(tag(&db, &mut s, &sql.replace("{t}", t)).await);
            }
            log.push_str(&format!(" {}", &sql[..sql.len().min(48)]));
            assert_eq!(tags[0], tags[1], "round {round}:{log}");
            same(&db, &mut s, &log).await;
        }
        if block {
            let end = if roll(3) == 0 { "ROLLBACK" } else { "COMMIT" };
            ok(&db, &mut s, end).await;
            log.push_str(&format!(" {end}"));
        }
        match roll(4) {
            0 => {
                move_now(&db, "rc").await;
                log.push_str(" MOVE");
            }
            1 => {
                rewrite::pass(&*stored(&db, "rc"), false).await.unwrap();
                log.push_str(" PASS");
            }
            2 if watching => {
                ok(&db, &mut old, "COMMIT").await;
                watching = false;
            }
            2 => {
                ok(&db, &mut old, "BEGIN ISOLATION LEVEL REPEATABLE READ").await;
                watching = true;
            }
            _ => {}
        }
        same(&db, &mut s, &log).await;
        if watching {
            same(&db, &mut old, &format!("an older snapshot:{log}")).await;
        }
    }
}
