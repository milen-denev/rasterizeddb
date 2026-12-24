//! A block that keeps its snapshot and changes the schema of a column-only
//! table others have written to since, and an `UPDATE` of more rows than are
//! changed at a time. PostgreSQL 18.7's answers are beside each.

use super::columnar_marks_tests::move_now;
use super::correlated_subquery_tests::pg_rows;
use super::owner_tests::{Session, ok, send, session};
use super::*;

/// The rows as `a|b;a|b`, a NULL as nothing.
async fn read(db: &Arc<Database>, s: &mut Session, sql: &str) -> String {
    let rows = pg_rows(db, s, sql).await;
    let line = |r: &Vec<Option<String>>| r.iter().map(|v| v.clone().unwrap_or_default()).collect::<Vec<_>>().join("|");
    rows.iter().map(line).collect::<Vec<_>>().join(";")
}

const OTHERS_ADD: &str = "INSERT INTO s1 VALUES (3, 30)";
const OTHERS_DELETE: &str = "DELETE FROM s1 WHERE id = 2";
const OTHERS_UPDATE: &str = "UPDATE s1 SET v = v + 1 WHERE id = 1";

/// `s1 (id, v)` with 1|10 and 2|20, in a row group when `grouped`; `a` in a
/// block whose snapshot is older than what `b` did, which is `other`.
async fn begun(db: &Arc<Database>, a: &mut Session, b: &mut Session, null: &str, grouped: bool, other: &str) {
    ok(db, b, "DROP TABLE IF EXISTS s1").await;
    ok(db, b, &format!("CREATE TABLE s1 (id INT, v INT {null}) USING column_only")).await;
    ok(db, b, "INSERT INTO s1 VALUES (1, 10), (2, 20)").await;
    if grouped {
        move_now(db, "s1").await;
    }
    ok(db, a, "BEGIN ISOLATION LEVEL REPEATABLE READ").await;
    ok(db, a, "SELECT 1").await;
    ok(db, b, other).await;
}

/// What the block reads after its change, and what is there after its COMMIT.
#[tokio::test(flavor = "multi_thread")]
async fn a_block_reads_its_snapshot_after_a_schema_change() {
    let db = crate::replication::test_support::in_memory_database().await;
    let (mut a, mut b) = (session(&db), session(&db));
    for (null, other, change, within, after) in [
        // What computes nothing leaves the block its snapshot.
        ("", OTHERS_ADD, "ADD COLUMN w INT", "1|10|;2|20|", "1|10|;2|20|;3|30|"),
        ("", OTHERS_ADD, "ADD COLUMN w INT DEFAULT 7", "1|10|7;2|20|7", "1|10|7;2|20|7;3|30|7"),
        ("", OTHERS_ADD, "DROP COLUMN v", "1;2", "1;2;3"),
        ("", OTHERS_ADD, "ALTER v SET NOT NULL", "1|10;2|20", "1|10;2|20;3|30"),
        ("NOT NULL", OTHERS_ADD, "ALTER v DROP NOT NULL", "1|10;2|20", "1|10;2|20;3|30"),
        ("", OTHERS_DELETE, "ADD COLUMN w INT", "1|10|;2|20|", "1|10|"),
        ("", OTHERS_DELETE, "ADD COLUMN w INT DEFAULT 7", "1|10|7;2|20|7", "1|10|7"),
        ("", OTHERS_DELETE, "ALTER v SET NOT NULL", "1|10;2|20", "1|10"),
        ("NOT NULL", OTHERS_DELETE, "ALTER v DROP NOT NULL", "1|10;2|20", "1|10"),
        ("", OTHERS_UPDATE, "ADD COLUMN w INT", "1|10|;2|20|", "1|11|;2|20|"),
        ("NOT NULL", OTHERS_UPDATE, "ALTER v DROP NOT NULL", "1|10;2|20", "1|11;2|20"),
        ("", "DELETE FROM s1", "ADD COLUMN w INT DEFAULT 7", "1|10|7;2|20|7", ""),
        // What writes every row again shows it the rows there are.
        ("", OTHERS_ADD, "ALTER v TYPE BIGINT", "1|10;2|20;3|30", "1|10;2|20;3|30"),
        ("", OTHERS_ADD, "ALTER v TYPE TEXT", "1|10;2|20;3|30", "1|10;2|20;3|30"),
        ("", OTHERS_ADD, "ADD COLUMN w INT DEFAULT (random() * 0)::int", "1|10|0;2|20|0;3|30|0", "1|10|0;2|20|0;3|30|0"),
        ("", OTHERS_ADD, "ADD COLUMN w BIGINT GENERATED ALWAYS AS (v * 2) STORED", "1|10|20;2|20|40;3|30|60", "1|10|20;2|20|40;3|30|60"),
        ("", OTHERS_DELETE, "ALTER v TYPE BIGINT", "1|10", "1|10"),
        ("", OTHERS_UPDATE, "ALTER v TYPE BIGINT", "1|11;2|20", "1|11;2|20"),
        ("", "DELETE FROM s1", "ALTER v TYPE BIGINT", "", ""),
        ("", "DELETE FROM s1", "ALTER v TYPE TEXT", "", ""),
    ] {
        for grouped in [false, true] {
            let case = format!("{other} / {change}, grouped: {grouped}");
            begun(&db, &mut a, &mut b, null, grouped, other).await;
            ok(&db, &mut a, &format!("ALTER TABLE s1 {change}")).await;
            assert_eq!(read(&db, &mut a, "SELECT * FROM s1 ORDER BY id").await, within, "{case}");
            let rows = within.split(';').filter(|r| !r.is_empty()).count();
            assert_eq!(read(&db, &mut a, "SELECT count(*) FROM s1").await, rows.to_string(), "{case}");
            ok(&db, &mut a, "COMMIT").await;
            assert_eq!(read(&db, &mut a, "SELECT * FROM s1 ORDER BY id").await, after, "{case}");
            assert_eq!(read(&db, &mut b, "SELECT * FROM s1 ORDER BY id").await, after, "{case}");
        }
    }
}

/// Undone, whole or to a savepoint, it leaves the rows as others wrote them.
#[tokio::test(flavor = "multi_thread")]
async fn a_schema_change_undone_brings_no_row_back() {
    let db = crate::replication::test_support::in_memory_database().await;
    let (mut a, mut b) = (session(&db), session(&db));
    for (other, after) in [(OTHERS_ADD, "1|10;2|20;3|30"), (OTHERS_DELETE, "1|10"), (OTHERS_UPDATE, "1|11;2|20"), ("DELETE FROM s1", "")] {
        for change in ["ADD COLUMN w INT", "ALTER v DROP NOT NULL", "ALTER v TYPE BIGINT"] {
            for grouped in [false, true] {
                let case = format!("{other} / {change}, grouped: {grouped}");
                begun(&db, &mut a, &mut b, "NOT NULL", grouped, other).await;
                ok(&db, &mut a, "SAVEPOINT p").await;
                ok(&db, &mut a, &format!("ALTER TABLE s1 {change}")).await;
                ok(&db, &mut a, "ROLLBACK TO p").await;
                assert_eq!(read(&db, &mut a, "SELECT * FROM s1 ORDER BY id").await, "1|10;2|20", "{case}");
                // Again, and all of it undone.
                ok(&db, &mut a, &format!("ALTER TABLE s1 {change}")).await;
                ok(&db, &mut a, "ROLLBACK").await;
                assert_eq!(read(&db, &mut a, "SELECT * FROM s1 ORDER BY id").await, after, "{case}");
                assert_eq!(read(&db, &mut b, "SELECT * FROM s1 ORDER BY id").await, after, "{case}");
            }
        }
    }
}

/// What a savepoint had the block see is out of its sight again when the
/// savepoint is undone, and what a change before it hid stays hidden.
#[tokio::test(flavor = "multi_thread")]
async fn a_change_undone_to_a_savepoint_gives_the_snapshot_back() {
    let db = crate::replication::test_support::in_memory_database().await;
    let (mut a, mut b) = (session(&db), session(&db));
    let all = "SELECT id, v FROM s1 ORDER BY id";
    for (other, there) in [(OTHERS_ADD, "1|10;2|20;3|30"), (OTHERS_DELETE, "1|10"), ("DELETE FROM s1", "")] {
        for grouped in [false, true] {
            let case = format!("{other}, grouped: {grouped}");
            begun(&db, &mut a, &mut b, "", grouped, other).await;
            ok(&db, &mut a, "ALTER TABLE s1 ADD COLUMN w INT").await;
            assert_eq!(read(&db, &mut a, all).await, "1|10;2|20", "{case}");
            ok(&db, &mut a, "SAVEPOINT p").await;
            ok(&db, &mut a, "ALTER TABLE s1 ALTER v TYPE BIGINT").await;
            assert_eq!(read(&db, &mut a, all).await, there, "{case}");
            ok(&db, &mut a, "ROLLBACK TO p").await;
            assert_eq!(read(&db, &mut a, all).await, "1|10;2|20", "{case}");
            ok(&db, &mut a, "COMMIT").await;
            assert_eq!(read(&db, &mut b, all).await, there, "{case}");
        }
    }
}

/// PostgreSQL's block goes on reading the NULL; read as a value it must not
/// be. (A NULL the block itself took away is in nobody's way.)
#[tokio::test(flavor = "multi_thread")]
async fn a_null_only_the_snapshot_sees_refuses_not_null() {
    let db = crate::replication::test_support::in_memory_database().await;
    let (mut a, mut b) = (session(&db), session(&db));
    for change in ["ALTER v SET NOT NULL", "ADD PRIMARY KEY (v)"] {
        for grouped in [false, true] {
            let case = format!("{change}, grouped: {grouped}");
            for own in [false, true] {
                ok(&db, &mut b, "DROP TABLE IF EXISTS s1").await;
                ok(&db, &mut b, "CREATE TABLE s1 (id INT, v INT) USING column_only").await;
                ok(&db, &mut b, "INSERT INTO s1 VALUES (1, 10), (2, NULL)").await;
                if grouped {
                    move_now(&db, "s1").await;
                }
                ok(&db, &mut a, "BEGIN ISOLATION LEVEL REPEATABLE READ").await;
                ok(&db, &mut a, "SELECT 1").await;
                ok(&db, if own { &mut a } else { &mut b }, OTHERS_DELETE).await;
                let alter = format!("ALTER TABLE s1 {change}");
                if own {
                    ok(&db, &mut a, &alter).await;
                    assert_eq!(read(&db, &mut a, "SELECT * FROM s1").await, "1|10", "{case}");
                } else {
                    let e = send(&db, &mut a, &alter).await.expect_err(&case);
                    assert!(e.contains("40001"), "{case}: {e}");
                }
                ok(&db, &mut a, "ROLLBACK").await;
                assert_eq!(read(&db, &mut b, "SELECT * FROM s1").await, "1|10".to_string() + if own { ";2|" } else { "" }, "{case}");
            }
        }
    }
}

/// One change after another, and the block's own writes behind them.
#[tokio::test(flavor = "multi_thread")]
async fn a_block_goes_on_after_a_schema_change() {
    let db = crate::replication::test_support::in_memory_database().await;
    let (mut a, mut b) = (session(&db), session(&db));
    for grouped in [false, true] {
        begun(&db, &mut a, &mut b, "NOT NULL", grouped, OTHERS_ADD).await;
        ok(&db, &mut a, "ALTER TABLE s1 ALTER v DROP NOT NULL").await;
        ok(&db, &mut a, "ALTER TABLE s1 ADD COLUMN w INT DEFAULT 7").await;
        ok(&db, &mut a, "SAVEPOINT p").await;
        assert_eq!(read(&db, &mut a, "SELECT * FROM s1 ORDER BY id").await, "1|10|7;2|20|7");
        ok(&db, &mut a, "INSERT INTO s1 VALUES (4, NULL, 1)").await;
        ok(&db, &mut a, "UPDATE s1 SET w = w + 1").await;
        ok(&db, &mut a, "DELETE FROM s1 WHERE id = 1").await;
        assert_eq!(read(&db, &mut a, "SELECT * FROM s1 ORDER BY id").await, "2|20|8;4||2");
        ok(&db, &mut a, "COMMIT").await;
        // (The row the block did not see kept its value.)
        assert_eq!(read(&db, &mut b, "SELECT * FROM s1 ORDER BY id").await, "2|20|8;3|30|7;4||2");

        // One that computes, after one that does not.
        begun(&db, &mut a, &mut b, "", grouped, OTHERS_ADD).await;
        ok(&db, &mut a, "ALTER TABLE s1 ADD COLUMN w INT").await;
        assert_eq!(read(&db, &mut a, "SELECT count(*) FROM s1").await, "2");
        ok(&db, &mut a, "ALTER TABLE s1 ALTER v TYPE BIGINT").await;
        assert_eq!(read(&db, &mut a, "SELECT * FROM s1 ORDER BY id").await, "1|10|;2|20|;3|30|");
        ok(&db, &mut a, "COMMIT").await;

        // A row another has deleted is the block's to read, not to change.
        for write in ["UPDATE s1 SET w = 1", "DELETE FROM s1", "DELETE FROM s1 WHERE id = 2"] {
            begun(&db, &mut a, &mut b, "", grouped, OTHERS_DELETE).await;
            ok(&db, &mut a, "ALTER TABLE s1 ADD COLUMN w INT").await;
            let e = send(&db, &mut a, write).await.expect_err(write);
            assert!(e.contains("40001"), "{write}: {e}");
            ok(&db, &mut a, "ROLLBACK").await;
            assert_eq!(read(&db, &mut b, "SELECT * FROM s1 ORDER BY id").await, "1|10", "{write}");
        }
    }
}

/// A key the block does not see is held all the same.
#[tokio::test(flavor = "multi_thread")]
async fn a_key_of_a_row_the_block_does_not_see_is_taken() {
    let db = crate::replication::test_support::in_memory_database().await;
    let (mut a, mut b) = (session(&db), session(&db));
    ok(&db, &mut b, "CREATE TABLE sk (id INT PRIMARY KEY, v INT) USING column_only").await;
    ok(&db, &mut b, "INSERT INTO sk VALUES (1, 10), (2, 20)").await;
    ok(&db, &mut a, "BEGIN ISOLATION LEVEL REPEATABLE READ").await;
    ok(&db, &mut a, "SELECT 1").await;
    ok(&db, &mut b, "INSERT INTO sk VALUES (3, 30)").await;
    ok(&db, &mut a, "ALTER TABLE sk ADD COLUMN w INT").await;
    assert_eq!(read(&db, &mut a, "SELECT count(*) FROM sk").await, "2");
    let e = send(&db, &mut a, "INSERT INTO sk VALUES (3, 31, 1)").await.expect_err("the key is there");
    assert!(e.contains("23505"), "{e}");
    ok(&db, &mut a, "ROLLBACK").await;
    assert_eq!(read(&db, &mut b, "SELECT * FROM sk ORDER BY id").await, "1|10;2|20;3|30");
}

/// An `UPDATE` in many slices changes each row once, wherever the rows lie,
/// as one of a row table does.
#[tokio::test(flavor = "multi_thread")]
async fn an_update_in_slices_changes_each_row_once() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    crate::core::columnar::store::taken_at_once_for_tests().lock().unwrap().insert("sl".into(), 300);
    ok(&db, &mut s, "CREATE TABLE sl (id INT, v INT) USING column_only").await;
    ok(&db, &mut s, "CREATE TABLE sr (id INT, v INT)").await;
    for (from, to) in [(1, 1000), (1001, 2500)] {
        for t in ["sl", "sr"] {
            ok(&db, &mut s, &format!("INSERT INTO {t} SELECT i, i FROM generate_series({from}, {to}) i")).await;
        }
        if to == 1000 {
            move_now(&db, "sl").await;
        }
    }
    let sums = |t: &str| format!("SELECT count(*), count(DISTINCT id), sum(v), min(v), max(v) FROM {t}");
    // Two in one transaction, one with a savepoint undone, and one after a
    // compaction, which gives the rows other slots.
    for round in 0..3 {
        if round == 2 {
            ok(&db, &mut s, "VACUUM FULL sl").await;
        }
        for t in ["sl", "sr"] {
            ok(&db, &mut s, "BEGIN").await;
            ok(&db, &mut s, &format!("UPDATE {t} SET v = v + 1")).await;
            ok(&db, &mut s, "SAVEPOINT p").await;
            ok(&db, &mut s, &format!("UPDATE {t} SET v = 0")).await;
            ok(&db, &mut s, "ROLLBACK TO p").await;
            ok(&db, &mut s, &format!("UPDATE {t} SET v = v + 1 WHERE id % 2 = 0")).await;
            ok(&db, &mut s, if round == 1 { "ROLLBACK" } else { "COMMIT" }).await;
        }
        let (columns, rows) = (read(&db, &mut s, &sums("sl")).await, read(&db, &mut s, &sums("sr")).await);
        assert_eq!(columns, rows, "round {round}");
        let sum = 3126250 + 3750 * if round == 2 { 2 } else { 1 };
        assert!(rows.starts_with(&format!("2500|2500|{sum}|")), "{rows}");
    }
    let given = pg_rows(&db, &mut s, "UPDATE sl SET v = v + 1 WHERE id > 100 RETURNING id").await;
    let ids: std::collections::HashSet<_> = given.iter().map(|r| r[0].clone()).collect();
    assert_eq!((given.len(), ids.len()), (2400, 2400));
    crate::core::columnar::store::taken_at_once_for_tests().lock().unwrap().remove("sl");
}
