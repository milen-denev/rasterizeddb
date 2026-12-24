//! An `UPDATE` of many rows of a column-only table, which goes from row group
//! to row group, and row locks of rows that are equal in every column.
//! PostgreSQL 18.7's answers are beside each.

use super::columnar_marks_tests::{SWITCH, line, move_now, on_disk, stored};
use super::columnar_update_tests::said;
use super::owner_tests::{Session, ok, session};
use super::*;
use crate::core::columnar::store;

/// How many `UPDATE`s of `table` went from group to group.
fn direct(table: &str) -> u64 {
    store::regroup::TAKEN.lock().unwrap().get(table).copied().unwrap_or(0)
}

/// Changes any number of `table`'s rows as many are changed, in groups of
/// 1,024 rows when `small`.
fn as_many(db: &Arc<Database>, table: &str, small: bool) {
    store::taken_at_once_for_tests().lock().unwrap().insert(table.into(), 10);
    if small {
        store::set_rows_most(&*stored(db, table), Some(1024));
    }
}

const COLUMNS: &str = "id INT NOT NULL, v INT, s VARCHAR(6), n NUMERIC(8,2), f NUMERIC, w DOUBLE PRECISION, g INT GENERATED ALWAYS AS (v * 2) STORED";
const SUMS: &str =
    "SELECT count(*), sum(id), sum(v), count(v), sum(n), round(sum(f), 4), sum(w), sum(g), count(s), max(s), min(length(s)) FROM {t}";

/// `t` with rows 1 to 3,000: the last 300 wait, when it is column-only.
async fn filled(db: &Arc<Database>, s: &mut Session, t: &str, using: &str, small: bool) {
    ok(db, s, &format!("CREATE TABLE {t} ({COLUMNS}) {using}")).await;
    if !using.is_empty() {
        as_many(db, t, small);
    }
    for (from, to) in [(1, 2700), (2701, 3000)] {
        let sql = format!(
            "INSERT INTO {t} SELECT i, CASE WHEN i % 7 <> 0 THEN i % 100 END, 's' || i % 50, i / 4.0, i / 8.0, i FROM generate_series({from}, {to}) i"
        );
        ok(db, s, &sql).await;
        if to == 2700 && !using.is_empty() {
            move_now(db, t).await;
        }
    }
}

/// Each statement, the answer to it, and the sums after it.
const CASES: &[(&str, &str, &str)] = &[
    ("UPDATE {t} SET v = v + 1", "UPDATE 3000", "3000|4501500|129830|2572|1125375.00|562687.5000|4501500|259660|3000|s9|2"),
    ("UPDATE {t} SET v = NULL, n = n * 2 WHERE id % 2 = 0", "UPDATE 1500", "3000|4501500|65614|1286|1688250.00|562687.5000|4501500|131228|3000|s9|2"),
    ("UPDATE {t} SET v = 5", "UPDATE 3000", "3000|4501500|15000|3000|1688250.00|562687.5000|4501500|30000|3000|s9|2"),
    ("UPDATE {t} SET s = 'x' || id, f = f / 3 WHERE id > 1000", "UPDATE 2000", "3000|4501500|15000|3000|1688250.00|229270.8333|4501500|30000|3000|x3000|2"),
    ("UPDATE {t} SET s = NULL WHERE id BETWEEN 500 AND 1500", "UPDATE 1001", "3000|4501500|15000|3000|1688250.00|229270.8333|4501500|30000|1999|x3000|2"),
    // Refused at a row of its own, and nothing is changed.
    ("UPDATE {t} SET s = s || 'long' WHERE id > 2000", "22001 value too long for type character varying(6)", ""),
    ("UPDATE {t} SET id = nullif(id, 2500)", "23502 null value in column \"id\" of relation \"{t}\" violates not-null constraint", ""),
    ("UPDATE {t} SET n = n * 1000000 WHERE id > 100", "22003 numeric field overflow", ""),
    ("UPDATE {t} SET v = 1 / (id - 2500)", "22012 division by zero", ""),
    ("UPDATE {t} SET v = 0 WHERE id > 9000", "UPDATE 0", ""),
    ("UPDATE {t} SET v = id, id = v", "UPDATE 3000", "3000|15000|4501500|3000|1688250.00|229270.8333|4501500|9003000|1999|x3000|2"),
];

/// What a row table answers is what groups that are made again whole, those
/// that lose some of their rows and rows that wait answer, with the switch on
/// and off.
#[tokio::test(flavor = "multi_thread")]
async fn a_large_update_answers_as_a_row_table() {
    let _alone = SWITCH.write().await;
    struct On;
    impl Drop for On {
        fn drop(&mut self) {
            store::regroup::set_enabled(true);
        }
    }
    let _on = On;
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for (t, using, small, on) in [
        ("rg_row", "", false, true),
        ("rg_large", "USING column_only", false, true),
        ("rg_small", "USING column_only", true, true),
        ("rg_off", "USING column_only", true, false),
    ] {
        store::regroup::set_enabled(on);
        filled(&db, &mut s, t, using, small).await;
        let sums = SUMS.replace("{t}", t);
        let mut now = line(&db, &mut s, &sums).await;
        assert_eq!(now, "3000|4501500|127258|2572|1125375.00|562687.5000|4501500|254516|3000|s9|2", "{t}");
        for (sql, answer, after) in CASES {
            let sql = sql.replace("{t}", t);
            assert_eq!(said(&db, &mut s, &sql).await, answer.replace("{t}", t), "{sql}");
            if !after.is_empty() {
                now = after.to_string();
            }
            assert_eq!(line(&db, &mut s, &sums).await, now, "after {sql}");
        }
        // Two of one block, the second of a savepoint that is undone too.
        for sql in ["BEGIN", "UPDATE {t} SET v = v + 1", "UPDATE {t} SET v = v + 1 WHERE id = 5", "SAVEPOINT p", "UPDATE {t} SET v = 0", "ROLLBACK TO p"] {
            ok(&db, &mut s, &sql.replace("{t}", t)).await;
        }
        let twice = "3000|15000|4507500|3000|1688250.00|229270.8333|4501500|9015000|1999|x3000|2";
        assert_eq!(line(&db, &mut s, &sums).await, twice, "{t}");
        ok(&db, &mut s, "COMMIT").await;
        assert_eq!(line(&db, &mut s, &sums).await, twice, "{t}");
        ok(&db, &mut s, "BEGIN").await;
        assert_eq!(said(&db, &mut s, &format!("UPDATE {t} SET s = 'gone', w = -w")).await, "UPDATE 3000");
        ok(&db, &mut s, "ROLLBACK").await;
        ok(&db, &mut s, &format!("VACUUM FULL {t}")).await;
        assert_eq!(line(&db, &mut s, &sums).await, twice, "{t}");
        let went = direct(t);
        assert_eq!(went > 0, on && !using.is_empty(), "{t}: {went} from group to group");
        store::taken_at_once_for_tests().lock().unwrap().remove(t);
    }
}

/// What asks something of each row, or tells somebody of it, goes through the
/// row files, and is answered all the same.
#[tokio::test(flavor = "multi_thread")]
async fn what_is_done_row_by_row_is_not_left_out() {
    let _on = SWITCH.read().await;
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE rb (id INT PRIMARY KEY, v INT, w INT CHECK (w < 1000), t TEXT) USING column_only",
        "INSERT INTO rb SELECT i, i, i, 't' || i FROM generate_series(1, 200) i",
        "CREATE TABLE rb_log (n INT)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    move_now(&db, "rb").await;
    as_many(&db, "rb", false);
    for (sql, want) in [
        ("UPDATE rb SET id = id + 1000", "UPDATE 200"),
        ("UPDATE rb SET id = id - 999", "UPDATE 200"),
        ("UPDATE rb SET id = 7 WHERE id > 5", "23505 duplicate key value violates unique constraint \"rb_pkey\""),
        ("UPDATE rb SET w = w + 900", "23514 new row for relation \"rb\" violates check constraint \"rb_w_check\""),
        ("UPDATE rb SET w = w * 2", "UPDATE 200"),
        ("UPDATE rb SET v = v + 1 WHERE id < 4 RETURNING id, v", "2,2;3,3 UPDATE 2"),
    ] {
        assert_eq!(said(&db, &mut s, sql).await, want, "{sql}");
        assert_eq!(direct("rb"), 0, "{sql}");
    }
    // One that leaves the key and the checked column alone does not.
    assert_eq!(said(&db, &mut s, "UPDATE rb SET v = v + 1, t = NULL").await, "UPDATE 200");
    assert_eq!(direct("rb"), 1);
    // PostgreSQL: 200|20300|20302|40200|0
    assert_eq!(line(&db, &mut s, "SELECT count(*), sum(id), sum(v), sum(w), count(t) FROM rb").await, "200|20300|20302|40200|0");
    // The key is held for the rows in their new groups.
    assert_eq!(
        said(&db, &mut s, "INSERT INTO rb VALUES (150, 0, 0, '')").await,
        "23505 duplicate key value violates unique constraint \"rb_pkey\""
    );
    assert_eq!(said(&db, &mut s, "INSERT INTO rb VALUES (1, 0, 0, '')").await, "INSERT 0 1");
    for sql in [
        "CREATE FUNCTION rb_noted() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO rb_log VALUES (NEW.v); RETURN NEW; END $$",
        "CREATE TRIGGER rb_t AFTER UPDATE ON rb FOR EACH ROW EXECUTE FUNCTION rb_noted()",
    ] {
        ok(&db, &mut s, sql).await;
    }
    assert_eq!(said(&db, &mut s, "UPDATE rb SET v = 1").await, "UPDATE 201");
    assert_eq!(line(&db, &mut s, "SELECT count(*), sum(n) FROM rb_log").await, "201|201");
    store::taken_at_once_for_tests().lock().unwrap().remove("rb");
}

/// An expression that compares a case-insensitive column, or reads a column
/// named as the engine names its own, reads it as on a row table.
#[tokio::test(flavor = "multi_thread")]
async fn an_expression_reads_what_it_compares() {
    let _on = SWITCH.read().await;
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for (t, using) in [("rc_row", ""), ("rc", "USING column_only")] {
        ok(&db, &mut s, &format!("CREATE TABLE {t} (id INT, n TEXT COLLATE rdb_ci, v INT, __k INT) {using}")).await;
        let fill = format!("INSERT INTO {t} SELECT i, CASE i % 3 WHEN 0 THEN 'Abc' WHEN 1 THEN 'x' END, 0, 1 FROM generate_series(1, 600) i");
        ok(&db, &mut s, &fill).await;
        if !using.is_empty() {
            move_now(&db, t).await;
            as_many(&db, t, false);
        }
        let sums = format!("SELECT count(*) FILTER (WHERE v = 1), count(*) FILTER (WHERE v = 2), sum(v), count(n), sum(__k) FROM {t}");
        let set = format!("UPDATE {t} SET v = CASE WHEN n = 'aBC' THEN 1 WHEN n IS NULL THEN 2 ELSE 3 END");
        assert_eq!(said(&db, &mut s, &set).await, "UPDATE 600");
        assert_eq!(line(&db, &mut s, &sums).await, "200|200|1200|400|600", "{t}");
        assert_eq!(said(&db, &mut s, &format!("UPDATE {t} SET v = coalesce(__k, 0) + 9 WHERE n = 'ABC'")).await, "UPDATE 200");
        assert_eq!(line(&db, &mut s, &sums).await, "0|200|3000|400|600", "{t}");
        assert_eq!(direct(t), if using.is_empty() { 0 } else { 2 }, "{t}");
    }
    store::taken_at_once_for_tests().lock().unwrap().remove("rc");
}

/// A condition that answers anew chooses each row once, one the columnar
/// engine does not compute is asked too, and an older snapshot, another
/// writer and a restart find what they should.
#[tokio::test(flavor = "multi_thread")]
async fn others_see_a_large_update_as_any_other() {
    let _on = SWITCH.read().await;
    let dir = tempfile::tempdir().unwrap();
    let sums = "SELECT count(*), count(DISTINCT id), sum(v), count(t) FROM ro";
    {
        let db = on_disk(dir.path(), "regrouped").await;
        let (mut a, mut b, mut old) = (session(&db), session(&db), session(&db));
        ok(&db, &mut a, "CREATE TABLE ro (id INT, v INT, t TEXT) USING column_only").await;
        ok(&db, &mut a, "INSERT INTO ro SELECT i, 0, 't' FROM generate_series(1, 2000) i").await;
        move_now(&db, "ro").await;
        ok(&db, &mut a, "INSERT INTO ro SELECT i, 0, 't' FROM generate_series(2001, 2050) i").await;
        as_many(&db, "ro", true);
        ok(&db, &mut old, "BEGIN ISOLATION LEVEL REPEATABLE READ").await;
        assert_eq!(line(&db, &mut old, sums).await, "2050|2050|0|2050");
        let tag = said(&db, &mut a, "UPDATE ro SET v = v + 1 WHERE random() < 0.5").await;
        let n: u64 = tag.strip_prefix("UPDATE ").unwrap().parse().unwrap();
        assert!((500..1550).contains(&n), "{tag}");
        assert_eq!(line(&db, &mut a, "SELECT sum(v), max(v) FROM ro").await, format!("{n}|1"));
        assert_eq!(said(&db, &mut a, "UPDATE ro SET v = 1").await, "UPDATE 2050");
        let e = said(&db, &mut old, "UPDATE ro SET v = 9").await;
        assert!(e.starts_with("40001"), "{e}");
        ok(&db, &mut old, "ROLLBACK").await;
        // One waits for the other, and changes the rows it left.
        ok(&db, &mut a, "BEGIN").await;
        assert_eq!(said(&db, &mut a, "UPDATE ro SET v = v + 1").await, "UPDATE 2050");
        let (second, ()) = tokio::join!(said(&db, &mut b, "UPDATE ro SET v = v * 10"), async {
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
            ok(&db, &mut a, "COMMIT").await;
        });
        assert_eq!(second, "UPDATE 2050");
        assert_eq!(line(&db, &mut b, sums).await, "2050|2050|41000|2050");
        assert!(direct("ro") >= 4, "{} from group to group", direct("ro"));
        // One left open when the server ends is undone.
        ok(&db, &mut a, "BEGIN").await;
        ok(&db, &mut a, "UPDATE ro SET v = 0, t = NULL").await;
    }
    crate::core::wal::remove_for(&dir.path().to_string_lossy());
    let db = on_disk(dir.path(), "regrouped").await;
    let mut s = session(&db);
    assert_eq!(line(&db, &mut s, sums).await, "2050|2050|41000|2050");
    store::taken_at_once_for_tests().lock().unwrap().remove("ro");
}

/// Each partition's rows go from group to group, and a new key takes a row to
/// another partition as before.
#[tokio::test(flavor = "multi_thread")]
async fn a_large_update_of_a_partitioned_table() {
    let _on = SWITCH.read().await;
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE rp (id INT, v INT) PARTITION BY RANGE (id)").await;
    for (n, from, to) in [(1, 1, 101), (2, 101, 301)] {
        ok(&db, &mut s, &format!("CREATE TABLE rp_{n} PARTITION OF rp FOR VALUES FROM ({from}) TO ({to}) USING column_only")).await;
    }
    ok(&db, &mut s, "INSERT INTO rp SELECT i, i FROM generate_series(1, 200) i").await;
    for t in ["rp_1", "rp_2"] {
        move_now(&db, t).await;
        as_many(&db, t, false);
    }
    assert_eq!(said(&db, &mut s, "UPDATE rp SET v = v + 1").await, "UPDATE 200");
    let sums = "SELECT (SELECT count(*) FROM rp_1), (SELECT count(*) FROM rp_2), sum(id), sum(v) FROM rp";
    assert_eq!(line(&db, &mut s, sums).await, "100|100|20100|20300");
    assert_eq!(said(&db, &mut s, "UPDATE rp SET id = id + 50").await, "UPDATE 200");
    assert_eq!(line(&db, &mut s, sums).await, "50|150|30100|20300");
    for t in ["rp_1", "rp_2"] {
        store::taken_at_once_for_tests().lock().unwrap().remove(t);
    }
}

/// Of rows equal in every column one session holds as many as it read: the
/// others are there for the next, alone, in a subquery, in a join, through a
/// view and through a parent.
#[tokio::test(flavor = "multi_thread")]
async fn equal_rows_are_locked_one_by_one() {
    let _on = SWITCH.read().await;
    let db = crate::replication::test_support::in_memory_database().await;
    let (mut a, mut b, mut c) = (session(&db), session(&db), session(&db));
    for sql in [
        "CREATE TABLE eo (a INT, n INT)",
        "INSERT INTO eo VALUES (1, 10), (2, 20)",
        "CREATE TABLE ep (a INT, b TEXT) PARTITION BY RANGE (a)",
        "CREATE TABLE ep_1 PARTITION OF ep FOR VALUES FROM (0) TO (100) USING column_only",
        "INSERT INTO ep VALUES (1, 'x'), (1, 'x'), (1, 'x'), (2, 'y')",
    ] {
        ok(&db, &mut a, sql).await;
    }
    // In a row group, waiting, and some of each.
    for (t, moved) in [("eg", 4), ("ew", 0), ("eb", 2)] {
        ok(&db, &mut a, &format!("CREATE TABLE {t} (a INT, b TEXT) USING column_only")).await;
        for (n, row) in ["(1, 'x')", "(1, 'x')", "(1, 'x')", "(2, 'y')"].iter().enumerate() {
            if n == moved && moved > 0 {
                move_now(&db, t).await;
            }
            ok(&db, &mut a, &format!("INSERT INTO {t} VALUES {row}")).await;
        }
        if moved == 4 {
            move_now(&db, t).await;
        }
        ok(&db, &mut a, &format!("CREATE VIEW {t}_v AS SELECT * FROM {t}")).await;
        let one = format!("SELECT * FROM {t} WHERE a = 1 LIMIT 1 FOR UPDATE");
        for (sql, want) in [
            (format!("SELECT * FROM {t} FOR UPDATE SKIP LOCKED"), "1,x;1,x;2,y SELECT 3"),
            (format!("{one} SKIP LOCKED"), "1,x SELECT 1"),
            (format!("SELECT count(*) FROM (SELECT * FROM {t} FOR UPDATE SKIP LOCKED) z"), "3 SELECT 1"),
            (format!("SELECT * FROM {t}_v FOR UPDATE SKIP LOCKED"), "1,x;1,x;2,y SELECT 3"),
            (format!("SELECT q.a, n FROM {t} q JOIN eo ON eo.a = q.a FOR UPDATE OF q SKIP LOCKED"), "1,10;1,10;2,20 SELECT 3"),
        ] {
            ok(&db, &mut a, "BEGIN").await;
            assert_eq!(said(&db, &mut a, &format!("{one} SKIP LOCKED")).await, "1,x SELECT 1");
            ok(&db, &mut b, "BEGIN").await;
            assert_eq!(said(&db, &mut b, &sql).await, want, "{sql}");
            ok(&db, &mut b, "ROLLBACK").await;
            let e = said(&db, &mut b, &format!("SELECT * FROM {t} WHERE a = 1 FOR UPDATE NOWAIT")).await;
            assert!(e.starts_with("55P03"), "{t}: {e}");
            ok(&db, &mut a, "ROLLBACK").await;
        }
        // Three sessions take one each, and a fourth finds none.
        for s in [&mut a, &mut b, &mut c] {
            ok(&db, s, "BEGIN").await;
            assert_eq!(said(&db, s, &format!("{one} SKIP LOCKED")).await, "1,x SELECT 1", "{t}");
        }
        let mut d = session(&db);
        assert_eq!(said(&db, &mut d, &format!("{one} SKIP LOCKED")).await, "SELECT 0", "{t}");
        assert_eq!(said(&db, &mut d, &format!("DELETE FROM {t} WHERE a = 2")).await, "DELETE 1", "{t}");
        for s in [&mut a, &mut b, &mut c] {
            ok(&db, s, "COMMIT").await;
        }
        assert_eq!(said(&db, &mut d, &format!("SELECT * FROM {t} FOR UPDATE")).await, "1,x;1,x;1,x SELECT 3", "{t}");
    }
    move_now(&db, "ep_1").await;
    ok(&db, &mut a, "BEGIN").await;
    assert_eq!(said(&db, &mut a, "SELECT * FROM ep_1 WHERE a = 1 LIMIT 1 FOR UPDATE").await, "1,x SELECT 1");
    assert_eq!(said(&db, &mut b, "SELECT * FROM ep FOR UPDATE SKIP LOCKED").await, "1,x;1,x;2,y SELECT 3");
    ok(&db, &mut a, "COMMIT").await;
}
