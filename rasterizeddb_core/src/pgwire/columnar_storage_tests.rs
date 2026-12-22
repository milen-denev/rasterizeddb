//! What a column-only table's row groups and row files do beneath the
//! statements that read and write them: a `DELETE` beside the move of rows
//! that wait into row groups finds each row in one of the two.

use super::columnar_tests::{one, tag};
use super::owner_tests::{ok, session};
use super::*;

type Stored = Arc<crate::core::row::table::Table<crate::core::storage_providers::backend::DbStorageProvider>>;

fn stored(db: &Arc<Database>, name: &str) -> Stored {
    let Some(crate::core::database::relation::Relation::Plain(table)) = db.relation(name) else { panic!("{name}") };
    table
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
