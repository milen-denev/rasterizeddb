//! What a column-only table's row groups and row files do beneath the
//! statements that read and write them: a `DELETE` beside the move of rows
//! that wait into row groups finds each row in one of the two.

use super::columnar_tests::{one, tag};
use super::correlated_subquery_tests::pg_rows;
use super::owner_tests::{Session, ok, send, session};
use super::*;

type Stored = Arc<crate::core::row::table::Table<crate::core::storage_providers::backend::DbStorageProvider>>;

fn stored(db: &Arc<Database>, name: &str) -> Stored {
    let Some(crate::core::database::relation::Relation::Plain(table)) = db.relation(name) else { panic!("{name}") };
    table
}

/// The first row of an answer, its cells joined by `|`.
async fn line(db: &Arc<Database>, s: &mut Session, sql: &str) -> String {
    let cells: Vec<String> = pg_rows(db, s, sql).await[0].iter().map(|c| c.clone().unwrap_or_else(|| "NULL".to_string())).collect();
    cells.join("|")
}

/// The rows that wait in `name`'s row files, moved into its row groups now.
async fn move_now(db: &Arc<Database>, name: &str) -> u64 {
    crate::pgwire::declared_partition_statements::analytics::move_waiting(db, name).await.unwrap_or_else(|(_, e)| panic!("{name}: {e}"))
}

/// Rows moved into row groups after a `DELETE` took its snapshot are in no
/// group it sees. It is told to run again, also when it found no row to
/// delete: that was answered `DELETE 0`, and every row was still there.
///
/// Mutation: `store::delete_where` without `refuse_moved` answers `Ok(0)`.
#[tokio::test(flavor = "multi_thread")]
async fn a_delete_whose_rows_were_moved_meanwhile_runs_again() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE mw (id INT, t TEXT) USING column_only").await;
    ok(&db, &mut s, "INSERT INTO mw VALUES (1, 'a'), (2, 'b'), (3, 'c')").await;
    let table = stored(&db, "mw");
    let tx = db.transactions.begin();
    let seen = table.visibility_for(tx);
    assert_eq!(move_now(&db, "mw").await, 3);
    for condition in ["id = 2", "id = 99"] {
        let answer = crate::core::columnar::store::delete_where(&table, condition, None, &seen, tx).await;
        let error = answer.expect_err(condition).to_string();
        assert!(error.starts_with("40001: could not serialize access"), "{error}");
        assert!(error.ends_with(" [retryable]"), "{error}");
    }
    let error = crate::core::columnar::store::drop_all(&*table, &seen, tx).await.expect_err("all").to_string();
    assert!(error.ends_with(" [retryable]"), "{error}");
    drop(seen);
    db.abort_transaction(tx);
    // The statement, whose snapshot sees the move; the client is told no mark.
    assert_eq!(tag(&db, &mut s, "DELETE FROM mw WHERE id = 2").await.unwrap(), "DELETE 1");
    assert_eq!(one(&db, &mut s, "SELECT string_agg(t, ',' ORDER BY id) FROM mw").await, "a,c");
    // A block that keeps its snapshot cannot run it again.
    ok(&db, &mut s, "INSERT INTO mw VALUES (4, 'd')").await;
    ok(&db, &mut s, "BEGIN ISOLATION LEVEL REPEATABLE READ").await;
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM mw").await, "3");
    assert_eq!(move_now(&db, "mw").await, 1);
    let error = tag(&db, &mut s, "DELETE FROM mw WHERE id = 4").await.expect_err("a stale snapshot");
    assert!(error.contains("40001") && !error.contains("[retryable]"), "{error}");
    ok(&db, &mut s, "ROLLBACK").await;
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM mw").await, "3");
}

/// The same with the background move left to come when it comes: a query
/// starts it, and the `DELETE` behind it takes its rows whatever it meets,
/// with rows in row files, on their way, and in row groups.
#[tokio::test(flavor = "multi_thread")]
async fn a_delete_beside_the_background_move_takes_its_rows() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for round in 0..16u64 {
        // (A name of its own: a table whose move found nothing rests a while.)
        let t = format!("bm{round}");
        // Every other time, some rows are in a row group from the start.
        let loaded = 1000 * (round % 2);
        let all = 5000 + loaded;
        let (condition, gone) = match round % 3 {
            0 => (" WHERE id <> 5", all - 1),
            1 => (" WHERE id = 5", 1),
            _ => ("", all),
        };
        ok(&db, &mut s, &format!("CREATE TABLE {t} (id INT, t TEXT) USING column_only")).await;
        for b in 0..5 {
            let rows: Vec<String> = (b * 1000 + 1..=b * 1000 + 1000).map(|i| format!("({i}, 'x')")).collect();
            ok(&db, &mut s, &format!("INSERT INTO {t} VALUES {}", rows.join(","))).await;
        }
        if loaded > 0 {
            ok(&db, &mut s, &format!("INSERT INTO {t} SELECT i, 'y' FROM generate_series(5001, 6000) i")).await;
        }
        // (More rows than may wait: this starts the move.)
        assert_eq!(one(&db, &mut s, &format!("SELECT count(*) FROM {t}")).await, all.to_string());
        tokio::time::sleep(std::time::Duration::from_millis((round * 7) % 40)).await;
        assert_eq!(tag(&db, &mut s, &format!("DELETE FROM {t}{condition}")).await, Ok(format!("DELETE {gone}")), "round {round}");
        assert_eq!(one(&db, &mut s, &format!("SELECT count(*) FROM {t}")).await, (all - gone).to_string(), "round {round}");
        ok(&db, &mut s, &format!("DROP TABLE {t}")).await;
    }
}

/// A session alone with its table deletes from it while the room its last
/// deletes left is given back: that moves a group under a new id, and a
/// `DELETE` that had found it by the old one failed with 40001.
///
/// Mutation: `store::delete_where` without its `held` fails some of them.
#[tokio::test(flavor = "multi_thread")]
async fn deletes_beside_the_room_given_back_meet_no_conflict() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE gb (id INT, t TEXT) USING column_only").await;
    let table = stored(&db, "gb");
    // Small groups, so that a delete is quick and leaves one group's room.
    crate::core::columnar::store::set_rows_most(&*table, Some(1024));
    let wide: Vec<String> = (1..=16).map(|k| format!("md5((i * 31 + {k})::text)")).collect();
    ok(&db, &mut s, &format!("INSERT INTO gb SELECT i, {} FROM generate_series(1, 12288) i", wide.join(" || "))).await;
    move_now(&db, "gb").await;
    let before = crate::core::columnar::store::segment_end(&table).await;
    let stop = std::sync::Arc::new(AtomicBool::new(false));
    let giving = {
        let (table, stop) = (table.clone(), stop.clone());
        tokio::spawn(async move {
            while !stop.load(Ordering::Relaxed) {
                crate::core::columnar::store::freeze(&*table, false).await.unwrap();
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
        })
    };
    for n in 0..60 {
        let id = n * 197 + 1;
        assert_eq!(tag(&db, &mut s, &format!("DELETE FROM gb WHERE id = {id}")).await, Ok("DELETE 1".to_string()), "{id}");
    }
    stop.store(true, Ordering::Relaxed);
    giving.await.unwrap();
    assert_eq!(line(&db, &mut s, "SELECT count(*), count(DISTINCT id), min(length(t)) FROM gb").await, "12228|12228|512");
    // Room was given back: sixty groups were written anew over twelve.
    let after = crate::core::columnar::store::segment_end(&table).await;
    assert!(after < 4 * before, "{before} -> {after}");
}

/// A row group whose drop was rolled back is written down again before the
/// status log forgets that it was, under another id. While someone reads the
/// groups that waits, and so does the forgetting: read as a drop that
/// committed, the group and every row in it would be gone. After a restart
/// the rows are there too.
///
/// Mutation: `store::sweep_only` answers `true` where it does nothing.
#[tokio::test(flavor = "multi_thread")]
async fn a_rolled_back_drop_is_not_forgotten_while_the_groups_are_read() {
    use crate::core::columnar::store;
    crate::replication::test_support::init_globals();
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().to_string_lossy().to_string();
    let db = Arc::new(Database::new_named(&root, false, "rolled_back_drop").await);
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE rs (id INT, t TEXT) USING column_only").await;
    ok(&db, &mut s, "INSERT INTO rs SELECT i, 'row ' || i::text FROM generate_series(1, 3000) i").await;
    move_now(&db, "rs").await;
    let table = stored(&db, "rs");
    let tx = db.transactions.begin();
    let seen = table.visibility_for(tx);
    assert_eq!(store::drop_all(&*table, &seen, tx).await.unwrap(), 3000);
    drop(seen);
    db.abort_transaction(tx);
    let count = "SELECT count(*), sum(id) FROM rs";
    assert_eq!(line(&db, &mut s, count).await, "3000|4501500");

    let reader = store::held(&*table).await;
    let horizon = table.forget_horizon();
    assert_eq!(table.neutralize_aborted_now().await.unwrap().advanced_to, None, "forgotten under a reader");
    assert_eq!(table.forget_horizon(), horizon);
    assert_eq!(line(&db, &mut s, count).await, "3000|4501500");
    drop(reader);
    let swept = table.neutralize_aborted_now().await.unwrap().advanced_to;
    assert!(swept.is_some_and(|bound| bound > tx), "{swept:?} is not past {tx}");
    assert_eq!(line(&db, &mut s, count).await, "3000|4501500");

    drop((table, s));
    drop(db);
    crate::core::wal::remove_for(&root);
    let db = Arc::new(Database::new_named(&root, false, "rolled_back_drop").await);
    let mut s = session(&db);
    assert_eq!(line(&db, &mut s, count).await, "3000|4501500");
}

/// Tables of one name in two databases are swept each for itself. Known by
/// the name of their pointer file, the one opened last was swept for both,
/// and the other's rolled-back drop was forgotten with nothing written down.
///
/// Mutation: `store::handle_of` answers the same for every file.
#[tokio::test(flavor = "multi_thread")]
async fn tables_of_one_name_in_two_databases_are_swept_apart() {
    use crate::core::columnar::store;
    crate::replication::test_support::init_globals();
    let dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
    let mut dropped = Vec::new();
    for (n, dir) in dirs.iter().enumerate() {
        let db = Arc::new(Database::new_named(&dir.path().to_string_lossy(), false, &format!("swept_apart_{n}")).await);
        let mut s = session(&db);
        ok(&db, &mut s, "CREATE TABLE sa (id INT) USING column_only").await;
        ok(&db, &mut s, "INSERT INTO sa SELECT i FROM generate_series(1, 100) i").await;
        move_now(&db, "sa").await;
        let table = stored(&db, "sa");
        let tx = db.transactions.begin();
        let seen = table.visibility_for(tx);
        assert_eq!(store::drop_all(&*table, &seen, tx).await.unwrap(), 100);
        drop(seen);
        db.abort_transaction(tx);
        dropped.push((db, s, table, tx));
    }
    for (db, s, table, tx) in &mut dropped {
        let still = |m: crate::core::columnar::group::Manifest, tx: u64| m.groups.iter().any(|g| g.dropped_tx == Some(tx));
        assert!(still(store::manifest(&table.io_schema).await.unwrap(), *tx));
        assert!(table.neutralize_aborted_now().await.unwrap().advanced_to.is_some_and(|bound| bound > *tx));
        assert!(!still(store::manifest(&table.io_schema).await.unwrap(), *tx), "forgotten and still written down");
        assert_eq!(one(db, s, "SELECT count(*) FROM sa").await, "100");
    }
}

/// A user's column whose name begins with `__` is a column like any other:
/// a row group has its values, whichever way its rows came, and gives them
/// back. The groups left it out, and it read 0 when the table was changed
/// back.
///
/// Mutation: `store::group_fields` leaves out every name that begins so.
#[tokio::test(flavor = "multi_thread")]
async fn a_column_named_with_two_underscores_keeps_its_values() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    let all = "SELECT string_agg(id::text || ':' || coalesce(__x::text, '-') || ':' || coalesce(\"__Note\", '-'), ' ' ORDER BY id) FROM ";
    let columns = "(id INT, __x INT, \"__Note\" TEXT, n INT NOT NULL)";
    let rows = "(1, 11, 'one', 7), (2, NULL, 'two', 8), (3, 33, NULL, 9)";
    let want = "1:11:one 2:-:two 3:33:-";

    // Row files to row groups and back.
    ok(&db, &mut s, &format!("CREATE TABLE uh {columns}")).await;
    ok(&db, &mut s, &format!("INSERT INTO uh VALUES {rows}")).await;
    ok(&db, &mut s, "ALTER TABLE uh SET ACCESS METHOD column_only").await;
    assert_eq!(one(&db, &mut s, &format!("{all} uh")).await, want);
    ok(&db, &mut s, "ALTER TABLE uh SET ACCESS METHOD heap").await;
    assert_eq!(one(&db, &mut s, &format!("{all} uh")).await, want);
    assert_eq!(line(&db, &mut s, "SELECT * FROM uh WHERE id = 1").await, "1|11|one|7");

    // Rows that wait, rows moved, and both.
    ok(&db, &mut s, &format!("CREATE TABLE uo {columns} USING column_only")).await;
    ok(&db, &mut s, &format!("INSERT INTO uo VALUES {rows}")).await;
    assert_eq!(one(&db, &mut s, &format!("{all} uo")).await, want);
    assert_eq!(move_now(&db, "uo").await, 3);
    assert_eq!(one(&db, &mut s, &format!("{all} uo")).await, want);
    ok(&db, &mut s, "INSERT INTO uo VALUES (4, 44, 'four', 10)").await;
    assert_eq!(one(&db, &mut s, &format!("{all} uo")).await, format!("{want} 4:44:four"));
    assert_eq!(line(&db, &mut s, "SELECT * FROM uo WHERE id = 1").await, "1|11|one|7");
    // A delete writes the other rows of the group anew; a column added later
    // leaves the values where they are.
    assert_eq!(tag(&db, &mut s, "DELETE FROM uo WHERE __x = 11").await, Ok("DELETE 1".to_string()));
    ok(&db, &mut s, "ALTER TABLE uo ADD COLUMN z INT").await;
    assert_eq!(one(&db, &mut s, &format!("{all} uo")).await, "2:-:two 3:33:- 4:44:four");

    // A load straight into row groups, and a table that keeps both.
    ok(&db, &mut s, &format!("CREATE TABLE ul {columns} USING column_only")).await;
    ok(&db, &mut s, "INSERT INTO ul SELECT * FROM uh").await;
    assert_eq!(one(&db, &mut s, &format!("{all} ul")).await, want);
    ok(&db, &mut s, &format!("CREATE TABLE uc {columns} USING columnar")).await;
    ok(&db, &mut s, "INSERT INTO uc SELECT * FROM uh").await;
    crate::core::columnar::store::freeze(&*stored(&db, "uc"), true).await.unwrap();
    assert_eq!(one(&db, &mut s, &format!("{all} uc")).await, want);
    assert_eq!(line(&db, &mut s, "SELECT * FROM uc WHERE id = 1").await, "1|11|one|7");
}

/// Row groups written before had such a column left out, and nothing tells
/// that from a column added since: it is refused, by name, and not read as
/// NULL. The other columns are read, and a `DELETE` keeps the refusal. (A
/// column added behind the groups stands for the old file.)
///
/// Mutation: `store::left_out` finds none.
#[tokio::test(flavor = "multi_thread")]
async fn a_column_the_row_groups_were_written_without_is_refused() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE lo (id INT, t TEXT) USING column_only").await;
    ok(&db, &mut s, "INSERT INTO lo VALUES (1, 'a'), (2, 'b'), (3, 'c')").await;
    move_now(&db, "lo").await;
    ok(&db, &mut s, "ALTER TABLE lo ADD COLUMN __y INT").await;
    ok(&db, &mut s, "INSERT INTO lo VALUES (4, 'd', 40)").await;
    for round in 0..2 {
        for sql in [
            "SELECT * FROM lo",
            "SELECT sum(__y) FROM lo",
            "SELECT id FROM lo WHERE __y IS NULL",
            "DELETE FROM lo WHERE __y = 40",
            "ALTER TABLE lo SET ACCESS METHOD heap",
        ] {
            let error = send(&db, &mut s, sql).await.expect_err(sql);
            assert!(error.contains("__y") && error.contains("not supported"), "round {round}: {sql}: {error}");
        }
        let left = if round == 0 { "1234" } else { "134" };
        assert_eq!(one(&db, &mut s, "SELECT string_agg(id::text, '' ORDER BY id) FROM lo").await, left);
        if round == 0 {
            // The group is written anew, without the column still.
            assert_eq!(tag(&db, &mut s, "DELETE FROM lo WHERE id = 2").await, Ok("DELETE 1".to_string()));
        }
    }
    ok(&db, &mut s, "ALTER TABLE lo DROP COLUMN __y").await;
    assert_eq!(line(&db, &mut s, "SELECT * FROM lo WHERE id = 4").await, "4|d");
}

/// A `USING columnar` table has the values in its row files: they are read
/// there, and the next freeze makes the row groups again with the column.
///
/// Mutation: `store::freeze` without its `unfreeze` leaves the old group.
#[tokio::test(flavor = "multi_thread")]
async fn row_groups_that_lack_a_column_are_made_again() {
    use crate::core::columnar::store;
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE lc (id INT, t TEXT) USING columnar").await;
    ok(&db, &mut s, "INSERT INTO lc SELECT i, 't' || i::text FROM generate_series(1, 3000) i").await;
    store::freeze(&*stored(&db, "lc"), true).await.unwrap();
    ok(&db, &mut s, "ALTER TABLE lc ADD COLUMN __y INT").await;
    ok(&db, &mut s, "INSERT INTO lc VALUES (3001, 'new', 7)").await;
    let sql = "SELECT count(*), count(__y), sum(__y), sum(id) FROM lc";
    assert_eq!(line(&db, &mut s, sql).await, "3001|1|7|4504501");
    let table = stored(&db, "lc");
    store::freeze(&*table, true).await.unwrap();
    let order = table.schema.fields.iter().find(|f| f.name == "__y").unwrap().write_order;
    let manifest = store::manifest(&table.io_schema).await.unwrap();
    assert!(manifest.live().count() > 0);
    assert!(manifest.live().all(|g| g.fields.contains(&order)), "a group without the column is left");
    assert_eq!(line(&db, &mut s, sql).await, "3001|1|7|4504501");
}

/// A snapshot older than a change of the table's layout cannot read the rows
/// that wait in its row files: it is told to run again, by whatever name the
/// table goes, until it ends. A change that was rolled back leaves the one
/// before it in force, and a namesake in another database is not touched.
///
/// Mutation: `store::relaid_unseen` finds none; or `restore_relaid` forgets
/// the table.
#[tokio::test(flavor = "multi_thread")]
async fn a_snapshot_older_than_a_change_of_layout_is_refused() {
    use crate::core::columnar::store;
    let db = crate::replication::test_support::in_memory_database().await;
    let (mut a, mut b) = (session(&db), session(&db));
    ok(&db, &mut b, "CREATE TABLE rl (id INT, t TEXT) USING column_only").await;
    ok(&db, &mut b, "INSERT INTO rl VALUES (1, 'a'), (2, 'b')").await;
    move_now(&db, "rl").await;
    ok(&db, &mut b, "INSERT INTO rl VALUES (3, 'c')").await;
    let table = stored(&db, "rl");
    let key = store::relaid_key(&*table);
    let count = "SELECT count(*) FROM rl";

    ok(&db, &mut a, "BEGIN ISOLATION LEVEL REPEATABLE READ").await;
    assert_eq!(one(&db, &mut a, count).await, "3");
    let first = db.transactions.begin();
    assert_eq!(store::note_relaid(&key, first), None);
    db.transactions.commit(first);
    let error = send(&db, &mut a, count).await.expect_err("an older snapshot");
    assert!(error.contains("40001") && error.contains("changed by ALTER TABLE"), "{error}");
    ok(&db, &mut a, "ROLLBACK").await;
    // A snapshot taken since is not refused.
    assert_eq!(one(&db, &mut a, count).await, "3");

    // The next change is rolled back: an old snapshot is refused for the
    // first still, one between the two is not.
    let old = db.transactions.begin();
    let before = table.visibility_for(old);
    let second = db.transactions.begin();
    let previous = store::note_relaid(&key, second);
    db.transactions.commit(second);
    let after = db.transactions.begin();
    let between = table.visibility_for(after);
    let third = db.transactions.begin();
    assert_eq!(store::note_relaid(&key, third), Some(second), "{previous:?}");
    assert!(store::seen(&*table, &between).await.is_err(), "one still running");
    // A second change by the same transaction, undone to a savepoint after
    // the first: the first still stands.
    let again = store::note_relaid(&key, third);
    assert_eq!(again, Some(third), "noted twice");
    store::restore_relaid(&key, again);
    assert!(store::seen(&*table, &between).await.is_err(), "the first change stands");
    store::restore_relaid(&key, Some(second));
    db.abort_transaction(third);
    let refused = |r: std::io::Result<Vec<std::sync::Arc<crate::core::columnar::group::GroupMeta>>>| {
        r.is_err_and(|e| e.to_string().contains("could not serialize access"))
    };
    assert!(refused(store::seen(&*table, &before).await));
    assert!(!refused(store::seen(&*table, &between).await));
    // A DELETE may run again under a snapshot that sees the change.
    let error = store::delete_where(&table, "id = 1", None, &before, old).await.expect_err("an older snapshot").to_string();
    assert!(error.starts_with("40001: ") && error.ends_with(" [retryable]"), "{error}");
    assert!(store::drop_all(&*table, &before, old).await.is_err());

    // Under another name, and back.
    let moved = format!("{key}.renamed");
    store::move_relaid(&key, &moved);
    assert!(!refused(store::seen(&*table, &before).await));
    store::move_relaid(&moved, &key);
    assert!(refused(store::seen(&*table, &before).await));

    let other = crate::replication::test_support::in_memory_database().await;
    let mut o = session(&other);
    ok(&other, &mut o, "CREATE TABLE rl (id INT, t TEXT) USING column_only").await;
    assert_ne!(store::relaid_key(&*stored(&other, "rl")), key);

    drop((before, between));
    db.abort_transaction(old);
    db.abort_transaction(after);
    assert_eq!(one(&db, &mut b, count).await, "3");
    store::restore_relaid(&key, None);
}

/// The tables an export, an import and a `COPY` make for themselves are
/// known by their whole names, not by how these begin.
#[test]
fn a_statements_own_table_is_known_by_its_whole_name() {
    use crate::core::columnar::store::is_stage;
    for name in ["crdb_stage_0123456789abcdef", "crdb_stage_p_0123456789abcdef"] {
        assert!(is_stage(name), "{name}");
    }
    for name in [
        "crdb_stage_mine",
        "crdb_stage_",
        "crdb_stage_p_",
        "crdb_stage_0123456789abcde",
        "crdb_stage_0123456789abcdef0",
        "crdb_stage_0123456789ABCDEF",
        "crdb_stage_p_p_0123456789abcdef",
        "crdb_stage_0123456789abcdef_old",
        "xcrdb_stage_0123456789abcdef",
        "crdb_stage_ä123456789abcde",
    ] {
        assert!(!is_stage(name), "{name}");
    }
}

/// A table a user calls `crdb_stage_…` is in a change stream as any other.
///
/// Mutation: `cdc::internal` asks for the prefix alone.
#[cfg(feature = "logical_replication")]
#[tokio::test(flavor = "multi_thread")]
async fn a_users_table_named_like_a_statements_own_is_streamed() {
    use super::feature_round_tests::ok as rows;
    crate::replication::test_support::init_globals();
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::new_named(&dir.path().to_string_lossy(), false, "stage_stream").await);
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE crdb_stage_mine (id INT PRIMARY KEY, t TEXT)").await;
    rows(&db, &mut s, "SELECT pg_create_logical_replication_slot('stage_stream', 'test_decoding', true)").await;
    ok(&db, &mut s, "INSERT INTO crdb_stage_mine VALUES (1, 'a')").await;
    ok(&db, &mut s, "DELETE FROM crdb_stage_mine WHERE id = 1").await;
    let changes = rows(&db, &mut s, "SELECT * FROM pg_logical_slot_get_changes('stage_stream', NULL, NULL)").await;
    let data: Vec<String> = changes.iter().filter_map(|r| r.get(2).cloned().flatten()).collect();
    for kind in ["INSERT", "DELETE"] {
        assert_eq!(data.iter().filter(|d| d.contains(&format!("crdb_stage_mine: {kind}"))).count(), 1, "{data:?}");
    }
    rows(&db, &mut s, "SELECT pg_drop_replication_slot('stage_stream')").await;
}

/// The figures of a column-only table are of the rows a reader sees: not of
/// a load that is running or was rolled back, of a group again whose drop
/// was, and of the rows that wait, not of the slots they left.
///
/// Mutation: `store::figures_of` counts every group that has no drop record.
#[tokio::test(flavor = "multi_thread")]
async fn figures_are_of_the_rows_a_reader_sees() {
    use crate::core::columnar::store;
    crate::replication::test_support::init_globals();
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().to_string_lossy().to_string();
    let db = Arc::new(Database::new_named(&root, false, "figures_seen").await);
    let (mut s, mut t) = (session(&db), session(&db));
    /// In groups, outside them.
    async fn now(db: &Arc<Database>) -> (u64, u64) {
        let table = stored(db, "fs");
        let tx = db.transactions.begin();
        let seen = table.visibility_for(tx);
        let figures = store::figures_seen(&*table, &seen).await.unwrap();
        // The one without a snapshot tells the same of the groups.
        let plain = store::figures(&*table).await.unwrap();
        assert_eq!((plain.groups, plain.rows, plain.frozen_slots), (figures.groups, figures.rows, 0));
        drop(seen);
        db.abort_transaction(tx);
        (figures.rows, figures.outside)
    }
    ok(&db, &mut s, "CREATE TABLE fs (id INT, t TEXT) USING column_only").await;
    ok(&db, &mut s, "INSERT INTO fs SELECT i, 'x' FROM generate_series(1, 20000) i").await;
    move_now(&db, "fs").await;
    ok(&db, &mut s, "INSERT INTO fs VALUES (20001, 'y'), (20002, 'y')").await;
    assert_eq!(now(&db).await, (20000, 2));
    // One deleted, and a load running beside.
    ok(&db, &mut s, "DELETE FROM fs WHERE id = 5").await;
    ok(&db, &mut t, "BEGIN").await;
    ok(&db, &mut t, "INSERT INTO fs SELECT i, 'z' FROM generate_series(30001, 32000) i").await;
    assert_eq!(now(&db).await, (19999, 2));
    ok(&db, &mut t, "ROLLBACK").await;
    assert_eq!(now(&db).await, (19999, 2));
    // A delete of every row that is rolled back.
    ok(&db, &mut t, "BEGIN").await;
    ok(&db, &mut t, "DELETE FROM fs").await;
    ok(&db, &mut t, "ROLLBACK").await;
    assert_eq!(now(&db).await, (19999, 2));
    ok(&db, &mut s, "DELETE FROM fs WHERE id > 20000").await;
    assert_eq!(now(&db).await, (19999, 0));
    ok(&db, &mut s, "INSERT INTO fs VALUES (7, 'w')").await;

    drop((s, t));
    drop(db);
    crate::core::wal::remove_for(&root);
    let db = Arc::new(Database::new_named(&root, false, "figures_seen").await);
    let mut s = session(&db);
    assert_eq!(now(&db).await, (19999, 1));
    ok(&db, &mut s, "TRUNCATE fs").await;
    assert_eq!(now(&db).await, (0, 0));
}
