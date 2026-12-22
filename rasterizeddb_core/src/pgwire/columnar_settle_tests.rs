//! Settling tables beside other tables: a row that another table's rows
//! reference, whatever its foreign key does on a DELETE.

use super::correlated_subquery_tests::pg_rows;
use super::declared_partition_statements::analytics::{move_waiting, pass_now};
use super::owner_tests::{Session, ok, send, session};
use super::*;

async fn failed(db: &Arc<Database>, s: &mut Session, sql: &str) -> String {
    send(db, s, sql).await.expect_err(sql)
}

async fn one(db: &Arc<Database>, s: &mut Session, sql: &str) -> String {
    pg_rows(db, s, sql).await[0][0].clone().unwrap_or_default()
}

/// The tag `sql` is answered with.
async fn tag(db: &Arc<Database>, s: &mut Session, sql: &str) -> String {
    use tokio::io::AsyncReadExt;
    Box::pin(execute_recorded(db, &mut s.state, &mut s.server, sql, &[], false, None)).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    loop {
        let kind = s.client.read_u8().await.unwrap();
        let len = s.client.read_i32().await.unwrap() as usize;
        let mut body = vec![0u8; len - 4];
        s.client.read_exact(&mut body).await.unwrap();
        match kind {
            b'C' => return String::from_utf8_lossy(&body).trim_end_matches('\0').to_string(),
            b'E' => panic!("{sql}: {}", String::from_utf8_lossy(&body)),
            _ => {}
        }
    }
}

/// The first column of `sql`'s rows.
async fn column(db: &Arc<Database>, s: &mut Session, sql: &str) -> Vec<String> {
    pg_rows(db, s, sql).await.into_iter().map(|mut row| row.remove(0).unwrap_or_default()).collect()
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
/// blanked. A row that is referenced stays while it is.
#[tokio::test(flavor = "multi_thread")]
async fn a_move_leaves_the_rows_that_reference_its_own() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    with_children(&db, &mut s).await;
    assert_eq!(tag(&db, &mut s, "SETTLE TABLE o").await, "SETTLE 0");
    pass_now(&db).await;
    let said = job_error(&db, &mut s, "o").await;
    assert!(said.contains("3 rows of \"o\"") && said.contains("\"items\", \"items2\""), "{said}");
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM items").await, "6");
    assert_eq!(one(&db, &mut s, "SELECT count(o_id) FROM items2").await, "6");
    // One is referenced no longer, by either; another by one of the two.
    for sql in ["DELETE FROM items WHERE o_id = 1", "DELETE FROM items2 WHERE o_id IN (1, 2)"] {
        ok(&db, &mut s, sql).await;
    }
    assert_eq!(tag(&db, &mut s, "SETTLE TABLE o").await, "SETTLE 1");
    assert_eq!(column(&db, &mut s, "SELECT id FROM o_settled").await, ["1"]);
    // The settled rows in row groups, and more of them by the job's pass.
    move_waiting(&db, "o_settled").await.unwrap();
    ok(&db, &mut s, "DELETE FROM items WHERE o_id = 2").await;
    pass_now(&db).await;
    assert_eq!(column(&db, &mut s, "SELECT id FROM o_settled ORDER BY id").await, ["1", "2"]);
    assert_eq!(column(&db, &mut s, "SELECT id FROM o ORDER BY id").await, ["3", "4", "5", "6"]);
    assert_eq!(column(&db, &mut s, "SELECT id FROM o_all ORDER BY id").await, ["1", "2", "3", "4", "5", "6"]);
    assert_eq!(column(&db, &mut s, "SELECT o_id FROM items ORDER BY id").await, ["3", "4", "5", "6"]);
    assert_eq!(column(&db, &mut s, "SELECT o_id FROM items2 ORDER BY id").await, ["3", "4", "5", "6"]);
    assert!(job_error(&db, &mut s, "o").await.contains("1 rows of \"o\""));
    // A settled row is one no new row can reference.
    assert!(failed(&db, &mut s, "INSERT INTO items VALUES (10, 1)").await.contains("23503"));
}

/// A foreign key with the default action refused the whole move for one
/// row that is referenced.
#[tokio::test(flavor = "multi_thread")]
async fn one_referenced_row_does_not_hold_the_others() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for sql in [
        "CREATE SETTLING TABLE p (id BIGINT PRIMARY KEY, done BOOLEAN NOT NULL) SETTLE WHEN (done)",
        "CREATE TABLE c (id INT PRIMARY KEY, p_id BIGINT REFERENCES p(id))",
        "INSERT INTO p SELECT i, i <= 2500 FROM generate_series(1, 2600) i",
        "INSERT INTO c VALUES (1, 7), (2, NULL)",
        // Named by several columns, and referenced by them.
        "CREATE SETTLING TABLE q (a INT NOT NULL, b TEXT NOT NULL, done BOOLEAN, PRIMARY KEY (a, b)) SETTLE WHEN (done)",
        "CREATE TABLE d (a INT, b TEXT, FOREIGN KEY (a, b) REFERENCES q (a, b) ON DELETE CASCADE)",
        "INSERT INTO q SELECT i / 10, 'it''s ' || i, i % 2 = 0 FROM generate_series(1, 400) i",
        "INSERT INTO d VALUES (1, 'it''s 12'), (1, 'it''s 13'), (1, NULL)",
        // By rows of its own.
        "CREATE SETTLING TABLE tree (id INT PRIMARY KEY, up INT REFERENCES tree(id) ON DELETE CASCADE, done BOOLEAN) SETTLE WHEN (done)",
        "INSERT INTO tree VALUES (1, NULL, true), (2, 1, true), (3, 1, false), (4, 2, true)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    assert_eq!(tag(&db, &mut s, "SETTLE TABLE p").await, "SETTLE 2499");
    assert_eq!(column(&db, &mut s, "SELECT id FROM p WHERE done").await, ["7"]);
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM p_all").await, "2600");
    assert_eq!(tag(&db, &mut s, "SETTLE TABLE q").await, "SETTLE 199");
    assert_eq!(column(&db, &mut s, "SELECT b FROM q WHERE done").await, ["it's 12"]);
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM d").await, "3");
    // From the leaves up, a row to each move.
    for (left, settled) in [("1,2,3", "4"), ("1,3", "2,4")] {
        assert_eq!(tag(&db, &mut s, "SETTLE TABLE tree").await, "SETTLE 1");
        assert_eq!(column(&db, &mut s, "SELECT id FROM tree ORDER BY id").await.join(","), left);
        assert_eq!(column(&db, &mut s, "SELECT id FROM tree_settled ORDER BY id").await.join(","), settled);
    }
    assert_eq!(tag(&db, &mut s, "SETTLE TABLE tree").await, "SETTLE 0");
}

/// The table's owner may have no right to read the table that references it.
#[tokio::test(flavor = "multi_thread")]
async fn a_move_reads_what_the_tables_owner_may_not() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for sql in [
        "CREATE ROLE maker LOGIN PASSWORD 'pw'",
        "CREATE SETTLING TABLE o (id INT PRIMARY KEY, done BOOLEAN NOT NULL) SETTLE WHEN (done)",
        "CREATE TABLE hidden (id INT PRIMARY KEY, o_id INT NOT NULL REFERENCES o(id))",
        "INSERT INTO o VALUES (1, true), (2, true), (3, false)",
        "INSERT INTO hidden VALUES (1, 2)",
        "ALTER TABLE o OWNER TO maker",
    ] {
        ok(&db, &mut s, sql).await;
    }
    s.state.principal = Principal { name: "maker".to_string(), superuser: false, authenticated: true };
    assert!(failed(&db, &mut s, "SELECT * FROM hidden").await.contains("42501"));
    assert_eq!(tag(&db, &mut s, "SETTLE TABLE o").await, "SETTLE 1");
    assert_eq!(column(&db, &mut s, "SELECT id FROM o ORDER BY id").await, ["2", "3"]);
}
