//! Settling tables beside other tables: a row that another table's rows
//! reference, whatever its foreign key does on a DELETE.

use super::correlated_subquery_tests::pg_rows;
use super::declared_partition_statements::analytics::pass_now;
use super::owner_tests::{Session, ok, send, session};
use super::*;

async fn failed(db: &Arc<Database>, s: &mut Session, sql: &str) -> String {
    send(db, s, sql).await.expect_err(sql)
}

async fn one(db: &Arc<Database>, s: &mut Session, sql: &str) -> String {
    pg_rows(db, s, sql).await[0][0].clone().unwrap_or_default()
}

/// What the background job last said of settling table `name`.
async fn job_error(db: &Arc<Database>, s: &mut Session, name: &str) -> String {
    one(db, s, &format!("SELECT last_error FROM pg_rdb_analytics_jobs WHERE table_name = '{name}' AND job = 'settle'")).await
}

/// `o` with rows 1 to 6, the first three done, and a row of `items` and of
/// `items2` for each.
async fn with_children(db: &Arc<Database>, s: &mut Session) {
    for sql in [
        "CREATE SETTLING TABLE o (id INT PRIMARY KEY, done BOOLEAN NOT NULL) SETTLE WHEN (done)",
        "CREATE TABLE items (id INT PRIMARY KEY, o_id INT NOT NULL REFERENCES o(id) ON DELETE CASCADE)",
        "CREATE TABLE items2 (id INT PRIMARY KEY, o_id INT REFERENCES o(id) ON DELETE SET NULL)",
        "INSERT INTO o SELECT i, i <= 3 FROM generate_series(1, 6) i",
        "INSERT INTO items SELECT i, i FROM generate_series(1, 6) i",
        "INSERT INTO items2 SELECT i, i FROM generate_series(1, 6) i",
    ] {
        ok(db, s, sql).await;
    }
}

/// The move deletes what it settles: the rows of a table whose foreign key
/// is `ON DELETE CASCADE` went with it, and one that is `SET NULL` was
/// blanked.
#[tokio::test(flavor = "multi_thread")]
async fn a_move_leaves_the_rows_that_reference_its_own() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    with_children(&db, &mut s).await;
    let e = failed(&db, &mut s, "SETTLE TABLE o").await;
    assert!(e.contains("0A000") && e.contains("references it ON DELETE"), "{e}");
    pass_now(&db).await;
    assert!(job_error(&db, &mut s, "o").await.contains("are not settled"));
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM items").await, "6");
    assert_eq!(one(&db, &mut s, "SELECT count(o_id) FROM items2").await, "6");
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM o").await, "6");
}
