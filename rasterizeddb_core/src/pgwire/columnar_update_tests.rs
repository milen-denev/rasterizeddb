//! `UPDATE`, `DELETE` with any condition, `MERGE`, row locks, cursors, row
//! triggers and policies on column-only tables: each statement is given to a
//! row table too, and both answer as PostgreSQL 18 does. Rows lie in row
//! groups, wait in the row files, or both.

use super::columnar_marks_tests::{SWITCH, grouped, line, move_now, on_disk};
use super::columnar_tests::{one, tag};
use super::owner_tests::{Session, ok, send, session};
use super::*;
use std::time::Duration;

/// What `sql` answers: its rows, sorted, cells by `,` and rows by `;`, then
/// its command tag; or its error's code and message.
async fn said(db: &Arc<Database>, s: &mut Session, sql: &str) -> String {
    use tokio::io::AsyncReadExt;
    Box::pin(execute_recorded(db, &mut s.state, &mut s.server, sql, &[], false, None)).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    let mut rows = Vec::new();
    loop {
        let kind = s.client.read_u8().await.unwrap();
        let len = s.client.read_i32().await.unwrap() as usize;
        let mut body = vec![0u8; len - 4];
        s.client.read_exact(&mut body).await.unwrap();
        match kind {
            b'D' => {
                let mut at = 2;
                let mut cells = Vec::new();
                for _ in 0..i16::from_be_bytes([body[0], body[1]]) {
                    let len = i32::from_be_bytes(body[at..at + 4].try_into().unwrap());
                    at += 4;
                    cells.push(String::from_utf8_lossy(&body[at..at + len.max(0) as usize]).into_owned());
                    at += len.max(0) as usize;
                }
                rows.push(cells.join(","));
            }
            b'C' => {
                rows.sort();
                let tag = String::from_utf8_lossy(&body).trim_end_matches('\0').to_string();
                return if rows.is_empty() { tag } else { format!("{} {tag}", rows.join(";")) };
            }
            b'E' => {
                let text = String::from_utf8_lossy(&body).to_string();
                let field = |f: char| text.split('\0').find_map(|p| p.strip_prefix(f)).unwrap_or_default().to_string();
                return format!("{} {}", field('C'), field('M'));
            }
            _ => {}
        }
    }
}

/// Every statement of `cases` on `h`, a row table, and on `c`, `d` and `e`,
/// column-only ones with `insert`'s rows in groups, waiting, and half of
/// each; `{t}` is the table.
async fn alike(db: &Arc<Database>, s: &mut Session, columns: &str, insert: [&str; 2], cases: &[(&str, &str)]) {
    for t in ["h", "c", "d", "e"] {
        let using = if t == "h" { "" } else { " USING column_only" };
        ok(db, s, &format!("CREATE TABLE {t} ({columns}){using}")).await;
        ok(db, s, &insert[0].replace("{t}", t)).await;
        if matches!(t, "c" | "e") {
            move_now(db, t).await;
        }
        ok(db, s, &insert[1].replace("{t}", t)).await;
        if t == "c" {
            move_now(db, t).await;
        }
    }
    for t in ["h", "c", "d", "e"] {
        for (sql, want) in cases {
            let sql = sql.replace("{t}", t);
            assert_eq!(said(db, s, &sql).await, *want, "{sql}");
        }
    }
}

const COLUMNS: &str = "id INT, v INT, n NUMERIC(10,2), s TEXT, d DATE, b BOOLEAN";
const ROWS: [&str; 2] = [
    "INSERT INTO {t} SELECT i, CASE WHEN i % 7 <> 0 THEN i END, i * 1.25, 'row ' || i, DATE '2024-02-20' + i, i % 2 = 0 FROM generate_series(1, 25) i",
    "INSERT INTO {t} SELECT i, CASE WHEN i % 7 <> 0 THEN i END, i * 1.25, 'row ' || i, DATE '2024-02-20' + i, i % 2 = 0 FROM generate_series(26, 40) i",
];

#[tokio::test(flavor = "multi_thread")]
async fn rows_are_changed_and_deleted_as_a_row_tables() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE o (id INT PRIMARY KEY, w INT)").await;
    ok(&db, &mut s, "INSERT INTO o VALUES (2, 200), (12, 1200), (22, 2200), (35, 3500), (99, 1)").await;
    ok(&db, &mut s, "CREATE TABLE arch (id INT, v INT)").await;
    let cases = [
        ("UPDATE {t} SET v = v + 1 WHERE id <= 3 OR id = 34 RETURNING id, v", "1,2;2,3;3,4;34,35 UPDATE 4"),
        (
            "UPDATE {t} SET n = n * 2, s = upper(s) WHERE v IS NULL RETURNING id, n, s",
            "14,35.00,ROW 14;21,52.50,ROW 21;28,70.00,ROW 28;35,87.50,ROW 35;7,17.50,ROW 7 UPDATE 5",
        ),
        (
            "UPDATE {t} AS x SET v = o.w FROM o WHERE o.id = x.id AND o.w < 3000 RETURNING x.id, x.v, o.w",
            "12,1200,1200;2,200,200;22,2200,2200 UPDATE 3",
        ),
        ("DELETE FROM {t} USING o WHERE {t}.id = o.id AND o.w > 2000 RETURNING {t}.id, s, d", "22,row 22,2024-03-13;35,ROW 35,2024-03-26 DELETE 2"),
        ("DELETE FROM {t} WHERE id IN (SELECT id + 1 FROM o) RETURNING id", "13;23;3;36 DELETE 4"),
        (
            "UPDATE {t} SET v = (SELECT max(w) FROM o) WHERE EXISTS (SELECT 1 FROM o WHERE o.id = {t}.id) RETURNING id, v",
            "12,3500;2,3500 UPDATE 2",
        ),
        ("UPDATE {t} SET d = d + 1, b = NOT b WHERE s LIKE 'ROW _' OR s LIKE 'row 39%' RETURNING id, d, b", "39,2024-03-31,t;7,2024-02-28,t UPDATE 2"),
        ("UPDATE {t} SET v = NULL WHERE id IN (8, 33) RETURNING id, v", "33,;8, UPDATE 2"),
        ("UPDATE {t} SET v = 0 WHERE id > 1000", "UPDATE 0"),
        ("DELETE FROM {t} WHERE v = (SELECT min(v) FROM {t})", "DELETE 1"),
        ("WITH gone AS (DELETE FROM {t} WHERE id BETWEEN 29 AND 32 RETURNING id, v) INSERT INTO arch SELECT id, v FROM gone", "INSERT 0 4"),
        ("DELETE FROM arch RETURNING id, v", "29,29;30,30;31,31;32,32 DELETE 4"),
        ("UPDATE {t} SET s = s || '!', n = CASE WHEN n > 20 THEN round(n / 3, 2) ELSE n END WHERE id > 5", "UPDATE 26"),
        (
            "SELECT count(*), sum(id), count(v), sum(v), sum(n), min(lower(s)), max(lower(s)), min(d), max(d), count(*) FILTER (WHERE b) FROM {t}",
            "29,565,23,7441,357.92,row 10!,row 9!,2024-02-22,2024-03-31,18 SELECT 1",
        ),
        ("UPDATE {t} SET v = id", "UPDATE 29"),
        ("SELECT count(*), sum(v) FROM {t} WHERE length(s) > 6", "22,524 SELECT 1"),
        ("DELETE FROM {t}", "DELETE 29"),
        ("SELECT count(*) FROM {t}", "0 SELECT 1"),
    ];
    alike(&db, &mut s, COLUMNS, ROWS, &cases).await;
}

/// `MERGE`, and what a row trigger sees and changes.
#[tokio::test(flavor = "multi_thread")]
async fn merges_and_row_triggers_are_a_row_tables() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE src (id INT, w INT)").await;
    ok(&db, &mut s, "INSERT INTO src VALUES (1, 100), (4, NULL), (9, 5), (11, 7)").await;
    ok(&db, &mut s, "CREATE TABLE log (what TEXT)").await;
    ok(
        &db,
        &mut s,
        "CREATE FUNCTION f() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
         IF TG_OP = 'DELETE' THEN INSERT INTO log VALUES ('D ' || OLD.id || ' ' || OLD.v); RETURN OLD; END IF; \
         IF NEW.v < 0 THEN RETURN NULL; END IF; \
         INSERT INTO log VALUES ('U ' || OLD.id || ' ' || OLD.v || ' ' || NEW.v); NEW.s := NEW.s || '+'; RETURN NEW; END $$",
    )
    .await;
    let insert = [
        "INSERT INTO {t} SELECT i, i * 10, 'r' || i FROM generate_series(1, 5) i",
        "INSERT INTO {t} SELECT i, i * 10, 'r' || i FROM generate_series(6, 10) i",
    ];
    let cases = [
        (
            "MERGE INTO {t} USING src ON {t}.id = src.id WHEN MATCHED AND src.w IS NULL THEN DELETE WHEN MATCHED THEN UPDATE SET v = {t}.v + src.w, s = 'm' \
             WHEN NOT MATCHED THEN INSERT VALUES (src.id, src.w, 'new')",
            "MERGE 4",
        ),
        (
            "SELECT id, v, s FROM {t}",
            "1,110,m;10,100,r10;11,7,new;2,20,r2;3,30,r3;5,50,r5;6,60,r6;7,70,r7;8,80,r8;9,95,m SELECT 10",
        ),
        ("CREATE TRIGGER g_{t} BEFORE UPDATE OR DELETE ON {t} FOR EACH ROW EXECUTE FUNCTION f()", "CREATE TRIGGER"),
        ("UPDATE {t} SET v = v + 1 WHERE id IN (2, 3) RETURNING id, v, s", "2,21,r2+;3,31,r3+ UPDATE 2"),
        ("UPDATE {t} SET v = -1 WHERE id IN (5, 6)", "UPDATE 0"),
        ("DELETE FROM {t} WHERE id >= 10", "DELETE 2"),
        ("DELETE FROM log RETURNING what", "D 10 100;D 11 7;U 2 20 21;U 3 30 31 DELETE 4"),
        ("SELECT id, v, s FROM {t} WHERE id IN (2, 3, 5, 10)", "2,21,r2+;3,31,r3+;5,50,r5 SELECT 3"),
    ];
    alike(&db, &mut s, "id INT, v INT, s TEXT", insert, &cases).await;
}

/// A change is its transaction's until it commits, goes with a savepoint,
/// and is not an older snapshot's.
#[tokio::test(flavor = "multi_thread")]
async fn a_change_is_seen_by_who_should_see_it() {
    let db = crate::replication::test_support::in_memory_database().await;
    let (mut a, mut b, mut old) = (session(&db), session(&db), session(&db));
    grouped(&db, &mut a, "vu", 1000).await;
    let sums = "SELECT count(*), count(DISTINCT id), sum(v) FROM vu";
    let was = "1000|1000|500500";
    ok(&db, &mut old, "BEGIN ISOLATION LEVEL REPEATABLE READ").await;
    assert_eq!(line(&db, &mut old, sums).await, was);
    ok(&db, &mut a, "BEGIN").await;
    assert_eq!(tag(&db, &mut a, "UPDATE vu SET v = v + 1000 WHERE id <= 10").await.unwrap(), "UPDATE 10");
    assert_eq!(line(&db, &mut a, sums).await, "1000|1000|510500");
    assert_eq!(line(&db, &mut b, sums).await, was);
    ok(&db, &mut a, "SAVEPOINT p").await;
    // Rows changed before, and rows still in the group.
    assert_eq!(tag(&db, &mut a, "UPDATE vu SET v = 0 WHERE id BETWEEN 6 AND 15").await.unwrap(), "UPDATE 10");
    assert_eq!(tag(&db, &mut a, "DELETE FROM vu WHERE id = 7 OR id = 500").await.unwrap(), "DELETE 2");
    assert_eq!(one(&db, &mut a, "SELECT count(*) FROM vu WHERE v = 0").await, "9");
    ok(&db, &mut a, "ROLLBACK TO SAVEPOINT p").await;
    assert_eq!(line(&db, &mut a, sums).await, "1000|1000|510500");
    ok(&db, &mut a, "COMMIT").await;
    assert_eq!(line(&db, &mut b, sums).await, "1000|1000|510500");
    assert_eq!(line(&db, &mut old, sums).await, was);
    // Back in groups, for those too who read as of before.
    move_now(&db, "vu").await;
    assert_eq!(line(&db, &mut b, sums).await, "1000|1000|510500");
    assert_eq!(line(&db, &mut old, sums).await, was);
    let e = send(&db, &mut old, "UPDATE vu SET v = 1 WHERE id = 3").await.expect_err("changed since");
    assert!(e.contains("40001") && !e.contains("[retryable]"), "{e}");
    ok(&db, &mut old, "ROLLBACK").await;
    ok(&db, &mut a, "BEGIN").await;
    ok(&db, &mut a, "UPDATE vu SET v = 0").await;
    assert_eq!(line(&db, &mut a, sums).await, "1000|1000|0");
    ok(&db, &mut a, "ROLLBACK").await;
    assert_eq!(line(&db, &mut a, sums).await, "1000|1000|510500");
}

/// The second of two that change one row waits for the first, and goes by
/// how it ended: an increment is not lost.
#[tokio::test(flavor = "multi_thread")]
async fn an_update_waits_for_another_of_the_same_row() {
    let _on = SWITCH.read().await;
    let db = crate::replication::test_support::in_memory_database().await;
    let (mut a, mut b) = (session(&db), session(&db));
    grouped(&db, &mut a, "wu", 100).await;
    ok(&db, &mut a, "CREATE TABLE wh (id INT, v INT)").await;
    ok(&db, &mut a, "INSERT INTO wh SELECT i, i FROM generate_series(1, 100) i").await;
    for t in ["wh", "wu"] {
        // Of other rows neither waits.
        ok(&db, &mut a, "BEGIN").await;
        ok(&db, &mut a, &format!("UPDATE {t} SET v = 0 WHERE id = 1")).await;
        assert_eq!(tag(&db, &mut b, &format!("UPDATE {t} SET v = 0 WHERE id = 2")).await.unwrap(), "UPDATE 1");
        ok(&db, &mut a, "COMMIT").await;
        for (id, first, end, level, want, left) in [
            (10, "UPDATE {t} SET v = v + 1", "COMMIT", "READ COMMITTED", Some("UPDATE 1"), "21"),
            (11, "UPDATE {t} SET v = v + 1", "ROLLBACK", "READ COMMITTED", Some("UPDATE 1"), "21"),
            (12, "DELETE FROM {t}", "COMMIT", "READ COMMITTED", Some("UPDATE 0"), "NULL"),
            (13, "UPDATE {t} SET v = v + 1", "COMMIT", "REPEATABLE READ", None, "14"),
            (14, "UPDATE {t} SET v = v + 1", "ROLLBACK", "REPEATABLE READ", Some("UPDATE 1"), "24"),
            (15, "SELECT id FROM {t}", "COMMIT", "READ COMMITTED", Some("UPDATE 1"), "25"),
        ] {
            ok(&db, &mut a, "BEGIN").await;
            let lock = if first.starts_with("SELECT") { " FOR UPDATE" } else { "" };
            // (A row lock asks a row table for a key.)
            if t == "wu" || lock.is_empty() {
                ok(&db, &mut a, &format!("{} WHERE id = {id}{lock}", first.replace("{t}", t))).await;
            }
            ok(&db, &mut b, &format!("BEGIN ISOLATION LEVEL {level}")).await;
            let begun = std::time::Instant::now();
            let sql = format!("UPDATE {t} SET v = v + 10 WHERE id = {id}");
            let (got, ()) = tokio::join!(tag(&db, &mut b, &sql), async {
                tokio::time::sleep(Duration::from_millis(150)).await;
                ok(&db, &mut a, end).await;
            });
            if t == "wu" || lock.is_empty() {
                assert!(begun.elapsed() >= Duration::from_millis(150), "{t} {id}: did not wait");
            }
            match want {
                Some(want) => assert_eq!(got.as_deref(), Ok(want), "{t} {id}"),
                None => {
                    let e = got.expect_err("changed since");
                    assert!(e.contains("40001") && !e.contains("[retryable]"), "{t} {id}: {e}");
                }
            }
            ok(&db, &mut b, if want.is_some() { "COMMIT" } else { "ROLLBACK" }).await;
            assert_eq!(line(&db, &mut a, &format!("SELECT max(v) FROM {t} WHERE id = {id}")).await, left, "{t} {id}");
        }
    }
}

/// `SELECT … FOR UPDATE | SHARE`: the row is the reader's until it ends.
/// `NOWAIT` says so at once, `SKIP LOCKED` leaves it out.
#[tokio::test(flavor = "multi_thread")]
async fn rows_are_locked_by_a_reader() {
    let _on = SWITCH.read().await;
    let db = crate::replication::test_support::in_memory_database().await;
    let (mut a, mut b) = (session(&db), session(&db));
    grouped(&db, &mut a, "lk", 20).await;
    ok(&db, &mut a, "INSERT INTO lk VALUES (21, 21), (22, NULL)").await;
    ok(&db, &mut a, "BEGIN").await;
    assert_eq!(said(&db, &mut a, "SELECT id, v FROM lk WHERE id IN (3, 22) FOR UPDATE").await, "22,;3,3 SELECT 2");
    let e = said(&db, &mut b, "SELECT id FROM lk WHERE id = 3 FOR UPDATE NOWAIT").await;
    assert!(e.starts_with("55P03 could not obtain lock"), "{e}");
    let e = said(&db, &mut b, "SELECT id FROM lk WHERE id = 22 FOR SHARE NOWAIT").await;
    assert!(e.starts_with("55P03 "), "{e}");
    assert_eq!(said(&db, &mut b, "SELECT id FROM lk WHERE id = 4 FOR UPDATE NOWAIT").await, "4 SELECT 1");
    assert_eq!(said(&db, &mut b, "SELECT id FROM lk WHERE id > 19 OR id < 4 FOR UPDATE SKIP LOCKED").await, "1;2;20;21 SELECT 4");
    // A plain read waits for nobody.
    assert_eq!(line(&db, &mut b, "SELECT count(*), sum(v) FROM lk").await, "22|231");
    let (got, ()) = tokio::join!(said(&db, &mut b, "SELECT id, v FROM lk WHERE id = 3 FOR UPDATE"), async {
        ok(&db, &mut a, "UPDATE lk SET v = 30 WHERE id = 3").await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        ok(&db, &mut a, "COMMIT").await;
    });
    assert_eq!(got, "3,30 SELECT 1");
    // Two workers take the next jobs, neither the other's.
    let claim = "WITH next AS (SELECT id FROM lk WHERE v > 0 ORDER BY id LIMIT 2 FOR UPDATE SKIP LOCKED) \
                 UPDATE lk SET v = 0 FROM next WHERE lk.id = next.id RETURNING lk.id";
    ok(&db, &mut a, "BEGIN").await;
    ok(&db, &mut b, "BEGIN").await;
    assert_eq!(said(&db, &mut a, claim).await, "1;2 UPDATE 2");
    assert_eq!(said(&db, &mut b, claim).await, "3;4 UPDATE 2");
    ok(&db, &mut a, "ROLLBACK").await;
    ok(&db, &mut b, "COMMIT").await;
    assert_eq!(said(&db, &mut a, claim).await, "1;2 UPDATE 2");
    assert_eq!(line(&db, &mut b, "SELECT count(*), sum(v) FROM lk").await, "22|221");
    // What locks no row says so as PostgreSQL does, a join by itself.
    for (sql, want) in [
        ("SELECT count(*) FROM lk FOR UPDATE", "FOR UPDATE is not allowed with aggregate functions"),
        ("SELECT DISTINCT v FROM lk FOR UPDATE", "FOR UPDATE is not allowed with DISTINCT clause"),
        ("SELECT v FROM lk GROUP BY v FOR SHARE", "FOR SHARE is not allowed with GROUP BY clause"),
        ("SELECT x.id FROM lk y LEFT JOIN lk x ON x.id = y.id FOR UPDATE", "FOR UPDATE cannot be applied to the nullable side of an outer join"),
    ] {
        assert_eq!(said(&db, &mut b, sql).await, format!("0A000 {want}"), "{sql}");
    }
}

/// `SKIP LOCKED` passes over the held rows of the table it locks, and of no
/// other. The rows it passed over are there when their holder gives up.
#[tokio::test(flavor = "multi_thread")]
async fn skip_locked_passes_over_held_rows_of_its_table_only() {
    let _on = SWITCH.read().await;
    let db = crate::replication::test_support::in_memory_database().await;
    let (mut a, mut b) = (session(&db), session(&db));
    grouped(&db, &mut a, "sk", 20).await;
    for (t, using) in [("ph", ""), ("pc", " USING column_only")] {
        ok(&db, &mut a, &format!("CREATE TABLE {t} (id INT, w INT){using}")).await;
        ok(&db, &mut a, &format!("INSERT INTO {t} VALUES (1, 1), (2, 2), (3, 3)")).await;
    }
    move_now(&db, "pc").await;
    // A row of another table is read as it is, whoever is changing it.
    ok(&db, &mut a, "BEGIN").await;
    for sql in ["UPDATE ph SET w = 9 WHERE id = 2", "UPDATE pc SET w = 9 WHERE id = 2", "UPDATE sk SET v = 0 WHERE id = 1"] {
        assert_eq!(said(&db, &mut a, sql).await, "UPDATE 1", "{sql}");
    }
    for t in ["ph", "pc"] {
        ok(&db, &mut b, "BEGIN").await;
        let sql = format!("SELECT id FROM sk WHERE id IN (SELECT id FROM {t} WHERE w < 9) FOR UPDATE SKIP LOCKED");
        assert_eq!(said(&db, &mut b, &sql).await, "2;3 SELECT 2", "{sql}");
        ok(&db, &mut b, "ROLLBACK").await;
    }
    // Every other row of the group is taken, and the held one is not lost.
    ok(&db, &mut b, "BEGIN").await;
    let got = said(&db, &mut b, "SELECT id FROM sk FOR UPDATE SKIP LOCKED").await;
    assert!(got.ends_with(" SELECT 19"), "{got}");
    ok(&db, &mut b, "COMMIT").await;
    ok(&db, &mut a, "ROLLBACK").await;
    assert_eq!(line(&db, &mut b, "SELECT count(*), sum(v), min(id) FROM sk").await, "20|210|1");
    // Of two equal rows one is held: the other is there to take.
    ok(&db, &mut a, "BEGIN").await;
    assert_eq!(said(&db, &mut a, "SELECT v FROM sk WHERE id = 5 FOR UPDATE").await, "5 SELECT 1");
    ok(&db, &mut b, "INSERT INTO sk VALUES (5, 5)").await;
    assert_eq!(said(&db, &mut b, "SELECT id, v FROM sk WHERE id = 5 FOR UPDATE SKIP LOCKED").await, "5,5 SELECT 1");
    ok(&db, &mut a, "COMMIT").await;
    assert_eq!(line(&db, &mut b, "SELECT count(*), sum(v) FROM sk").await, "21|215");
    let e = said(&db, &mut b, "SELECT id FROM sk WHERE v = (SELECT min(v) FROM sk) FOR UPDATE SKIP LOCKED").await;
    // (Its subquery is answered before the lock is asked for, or it is refused.)
    assert!(e == "1 SELECT 1" || e.starts_with("0A000 FOR UPDATE") && e.contains("names the table twice"), "{e}");
    // A lock asks no check or key about the row.
    ok(&db, &mut a, "ALTER TABLE sk ADD CONSTRAINT small CHECK (id < 10) NOT VALID").await;
    assert_eq!(said(&db, &mut b, "SELECT id FROM sk WHERE id = 15 FOR UPDATE").await, "15 SELECT 1");
}

/// In a join, through a view, a derived table and a parent of several
/// column-only partitions: the rows PostgreSQL gives, each held from others.
#[tokio::test(flavor = "multi_thread")]
async fn rows_are_locked_in_a_join_a_view_and_a_parent() {
    let _on = SWITCH.read().await;
    let db = crate::replication::test_support::in_memory_database().await;
    let (mut a, mut b) = (session(&db), session(&db));
    ok(&db, &mut a, "CREATE TABLE jl (id INT, v INT, w DOUBLE PRECISION) USING column_only").await;
    ok(&db, &mut a, "INSERT INTO jl SELECT i, i % 10, i FROM generate_series(1, 40) i").await;
    move_now(&db, "jl").await;
    ok(&db, &mut a, "INSERT INTO jl VALUES (41, NULL, 1), (NULL, NULL, 2)").await;
    ok(&db, &mut a, "CREATE TABLE jr (id INT PRIMARY KEY, t TEXT)").await;
    ok(&db, &mut a, "INSERT INTO jr SELECT i, 'r' || i FROM generate_series(1, 10) i").await;
    ok(&db, &mut a, "CREATE VIEW jv AS SELECT id, v + 1 AS v1 FROM jl WHERE id < 30").await;
    let count = "SELECT count(*), sum(id), sum(v), sum(w) FROM jl";
    let was = line(&db, &mut a, count).await;
    let held = "SELECT count(*) FROM (SELECT id FROM jl FOR UPDATE SKIP LOCKED) z";
    for (sql, want, left) in [
        (
            "SELECT x.id, r.t FROM jl x JOIN jr r ON r.id = x.v WHERE x.id <= 12 ORDER BY 1 FOR UPDATE",
            "1,r1;11,r1;12,r2;2,r2;3,r3;4,r4;5,r5;6,r6;7,r7;8,r8;9,r9 SELECT 11",
            31,
        ),
        ("SELECT x.id, y.id FROM jl x, jl y WHERE x.id = y.v AND x.id < 3 FOR UPDATE OF y", "1,1;1,11;1,21;1,31;2,12;2,2;2,22;2,32 SELECT 8", 34),
        ("SELECT x.id FROM jl x LEFT JOIN jr r ON r.id = x.v WHERE x.id > 39 OR x.id IS NULL FOR UPDATE OF x", ";40;41 SELECT 3", 39),
        ("SELECT id, v1 FROM jv WHERE v1 > 9 ORDER BY id FOR UPDATE", "19,10;29,10;9,10 SELECT 3", 39),
        ("SELECT * FROM jv ORDER BY id LIMIT 2 FOR SHARE", "1,2;2,3 SELECT 2", 40),
        ("SELECT count(*) FROM (SELECT x.id FROM jl x JOIN jr r ON r.id = x.v FOR UPDATE) z", "36 SELECT 1", 6),
        // Of the row table alone, beside a column-only one.
        ("SELECT x.id FROM jl x JOIN jr r ON r.id = x.v WHERE x.id = 7 FOR UPDATE OF r", "7 SELECT 1", 42),
    ] {
        ok(&db, &mut a, "BEGIN").await;
        assert_eq!(said(&db, &mut a, sql).await, want, "{sql}");
        assert_eq!(said(&db, &mut b, held).await, format!("{left} SELECT 1"), "after {sql}");
        ok(&db, &mut a, "COMMIT").await;
        assert_eq!(line(&db, &mut b, count).await, was, "after {sql}");
    }
    ok(&db, &mut a, "BEGIN").await;
    let sql = "SELECT x.id FROM jl x JOIN jr r ON r.id = x.v WHERE x.id IN (3, 4) FOR UPDATE";
    assert_eq!(said(&db, &mut a, sql).await, "3;4 SELECT 2");
    let e = said(&db, &mut b, &format!("{sql} NOWAIT")).await;
    assert!(e.starts_with("55P03"), "{e}");
    assert_eq!(said(&db, &mut b, &format!("{sql} SKIP LOCKED")).await, "SELECT 0");
    // A row changed while its lock was waited for is given as it is now.
    let (got, ()) = tokio::join!(said(&db, &mut b, "SELECT x.id, x.w FROM jl x JOIN jr r ON r.id = x.v WHERE x.id = 3 FOR UPDATE"), async {
        ok(&db, &mut a, "UPDATE jl SET v = 5, w = 77 WHERE id = 3").await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        ok(&db, &mut a, "COMMIT").await;
    });
    assert_eq!(got, "3,77 SELECT 1");
    // Through a parent.
    ok(&db, &mut a, "CREATE TABLE jp (id INT, v INT) PARTITION BY RANGE (id)").await;
    for (n, from, to) in [(1, 1, 101), (2, 101, 201)] {
        ok(&db, &mut a, &format!("CREATE TABLE jp_{n} PARTITION OF jp FOR VALUES FROM ({from}) TO ({to})")).await;
        ok(&db, &mut a, &format!("ALTER TABLE jp_{n} SET ACCESS METHOD column_only")).await;
    }
    ok(&db, &mut a, "INSERT INTO jp SELECT i, i % 7 FROM generate_series(1, 200) i").await;
    move_now(&db, "jp_1").await;
    ok(&db, &mut a, "BEGIN").await;
    assert_eq!(said(&db, &mut a, "SELECT id, v FROM jp WHERE id IN (2, 150) FOR UPDATE").await, "150,3;2,2 SELECT 2");
    assert_eq!(said(&db, &mut b, "SELECT id FROM jp WHERE id IN (1, 2, 150, 151) FOR UPDATE SKIP LOCKED").await, "1;151 SELECT 2");
    assert_eq!(ok(&db, &mut a, "SELECT id FROM jp FOR UPDATE").await, 200);
    assert_eq!(said(&db, &mut b, "SELECT id FROM jp ORDER BY id LIMIT 3 FOR UPDATE SKIP LOCKED").await, "SELECT 0");
    ok(&db, &mut a, "COMMIT").await;
    assert_eq!(said(&db, &mut b, "SELECT id FROM jp ORDER BY id DESC LIMIT 2 FOR UPDATE SKIP LOCKED").await, "199;200 SELECT 2");
    assert_eq!(line(&db, &mut b, "SELECT count(*), sum(v), count(DISTINCT id) FROM jp").await, "200|598|200");
}

/// More rows than one condition names are found by one look at the table, in
/// its groups and waiting: a NULL, a NUMERIC and a padded text by their
/// values, equal rows together, and each is given once.
#[tokio::test(flavor = "multi_thread")]
async fn many_rows_are_locked_by_one_look() {
    let _on = SWITCH.read().await;
    let db = crate::replication::test_support::in_memory_database().await;
    let (mut a, mut b) = (session(&db), session(&db));
    crate::core::columnar::store::taken_at_once_for_tests().lock().unwrap().insert("lm".into(), 300);
    ok(&db, &mut a, "CREATE TABLE lm (id INT, n NUMERIC(10,2), c CHAR(5), t TEXT, d DATE, b BOOLEAN) USING column_only").await;
    let insert = "INSERT INTO lm SELECT i, CASE WHEN i % 5 <> 0 THEN i / 4.0 END, 'c' || i % 9, CASE WHEN i % 7 <> 0 THEN 't ' || i END, \
                  DATE '2026-01-01' + i % 90, i % 2 = 0 FROM generate_series";
    for (from, to) in [(1, 500), (501, 1000)] {
        ok(&db, &mut a, &format!("{insert}({from}, {to}) i")).await;
        move_now(&db, "lm").await;
    }
    ok(&db, &mut a, "INSERT INTO lm SELECT * FROM lm WHERE id = 10").await;
    ok(&db, &mut a, &format!("{insert}(1001, 1030) i")).await;
    let all = "SELECT count(*), count(DISTINCT id), sum(id), sum(n), count(t), min(c), max(d) FROM lm";
    let was = line(&db, &mut a, all).await;
    ok(&db, &mut a, "BEGIN").await;
    assert_eq!(ok(&db, &mut a, "SELECT id, n FROM lm WHERE id <= 700 OR id > 1000 ORDER BY id FOR UPDATE").await, 731);
    assert_eq!(line(&db, &mut a, all).await, was);
    assert_eq!(said(&db, &mut b, "SELECT count(*) FROM (SELECT id FROM lm FOR UPDATE SKIP LOCKED) z").await, "300 SELECT 1");
    for id in [1, 10, 499, 700, 1030] {
        let e = said(&db, &mut b, &format!("SELECT id FROM lm WHERE id = {id} FOR UPDATE NOWAIT")).await;
        assert!(e.starts_with("55P03"), "{id}: {e}");
    }
    assert_eq!(said(&db, &mut b, "UPDATE lm SET t = t WHERE id = 701").await, "UPDATE 1");
    // Those of them it holds it may lock again.
    assert_eq!(ok(&db, &mut a, "SELECT id FROM lm WHERE id <= 700 FOR SHARE").await, 701);
    ok(&db, &mut a, "COMMIT").await;
    assert_eq!(line(&db, &mut b, all).await, was);
    assert_eq!(ok(&db, &mut b, "SELECT id FROM lm FOR UPDATE NOWAIT").await, 1031);
    assert_eq!(line(&db, &mut b, all).await, was);
    crate::core::columnar::store::taken_at_once_for_tests().lock().unwrap().remove("lm");
}

/// `WHERE CURRENT OF` a cursor over a column-only table.
#[tokio::test(flavor = "multi_thread")]
async fn a_cursors_row_is_changed_and_deleted() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    grouped(&db, &mut s, "cu", 5).await;
    for (sql, want) in [
        ("BEGIN", "BEGIN"),
        ("DECLARE c CURSOR FOR SELECT id, v FROM cu WHERE id = 2 FOR UPDATE", "DECLARE CURSOR"),
        ("FETCH c", "2,2 FETCH 1"),
        ("UPDATE cu SET v = v + 5 WHERE CURRENT OF c RETURNING id, v", "2,7 UPDATE 1"),
        ("CLOSE c", "CLOSE CURSOR"),
        ("DECLARE d CURSOR FOR SELECT * FROM cu WHERE id > 3", "DECLARE CURSOR"),
        ("FETCH d", "4,4 FETCH 1"),
        ("DELETE FROM cu WHERE CURRENT OF d", "DELETE 1"),
        ("COMMIT", "COMMIT"),
        ("SELECT id, v FROM cu", "1,1;2,7;3,3;5,5 SELECT 4"),
    ] {
        assert_eq!(said(&db, &mut s, sql).await, want, "{sql}");
    }
}

/// A role held to a policy changes, deletes and locks the rows it may see.
#[tokio::test(flavor = "multi_thread")]
async fn a_policy_holds_for_every_write() {
    use super::roles_tests::{act_as, roles};
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["ra"]).await;
    for sql in [
        "CREATE TABLE docs (id INT, who TEXT, body TEXT) USING column_only",
        "INSERT INTO docs SELECT i, CASE WHEN i % 2 = 0 THEN 'ra' ELSE 'rb' END, 'x' FROM generate_series(1, 10) i",
        "GRANT SELECT, INSERT, UPDATE, DELETE ON docs TO ra",
        "ALTER TABLE docs ENABLE ROW LEVEL SECURITY",
        "CREATE POLICY own ON docs USING (who = current_user)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    move_now(&db, "docs").await;
    act_as(&mut s, Some("ra"));
    assert_eq!(said(&db, &mut s, "UPDATE docs SET body = 'y' WHERE id < 5 RETURNING id").await, "2;4 UPDATE 2");
    let e = said(&db, &mut s, "UPDATE docs SET who = 'rb' WHERE id = 6").await;
    assert_eq!(e, "42501 new row violates row-level security policy for table \"docs\"");
    assert_eq!(said(&db, &mut s, "SELECT id FROM docs WHERE id > 7 FOR UPDATE").await, "10;8 SELECT 2");
    assert_eq!(said(&db, &mut s, "DELETE FROM docs WHERE id > 7 RETURNING id").await, "10;8 DELETE 2");
    act_as(&mut s, None);
    assert_eq!(line(&db, &mut s, "SELECT count(*), count(*) FILTER (WHERE body = 'y'), count(*) FILTER (WHERE who = 'rb') FROM docs").await, "8|2|5");
}

/// Through a partitioned table, and from one column-only partition to the
/// other when the key changes.
#[tokio::test(flavor = "multi_thread")]
async fn a_partitioned_tables_rows_are_changed_and_moved() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for (parent, using) in [("ph", "heap"), ("pc", "column_only")] {
        ok(&db, &mut s, &format!("CREATE TABLE {parent} (id INT, v INT) PARTITION BY RANGE (id)")).await;
        for (n, from, to) in [(1, 1, 101), (2, 101, 201)] {
            ok(&db, &mut s, &format!("CREATE TABLE {parent}_{n} PARTITION OF {parent} FOR VALUES FROM ({from}) TO ({to})")).await;
            if using == "column_only" {
                ok(&db, &mut s, &format!("ALTER TABLE {parent}_{n} SET ACCESS METHOD column_only")).await;
            }
        }
        ok(&db, &mut s, &format!("INSERT INTO {parent} SELECT i, i FROM generate_series(1, 200) i")).await;
        if using == "column_only" {
            move_now(&db, "pc_1").await;
            move_now(&db, "pc_2").await;
        }
        for (sql, want) in [
            ("UPDATE {t} SET v = v + 1 WHERE id BETWEEN 99 AND 102 RETURNING id, v", "100,101;101,102;102,103;99,100 UPDATE 4"),
            ("UPDATE {t} SET id = id + 100 WHERE id <= 2 RETURNING id, v", "101,1;102,2 UPDATE 2"),
            ("SELECT count(*), sum(v) FROM {t}_1", "98,5049 SELECT 1"),
            ("SELECT count(*), sum(v) FROM {t}_2", "102,15055 SELECT 1"),
            ("UPDATE {t} SET v = 0 WHERE v IN (SELECT max(v) FROM {t})", "UPDATE 1"),
            ("DELETE FROM {t} WHERE id = 102 RETURNING v", "103;2 DELETE 2"),
            ("SELECT count(*), sum(v) FROM {t}", "198,19799 SELECT 1"),
        ] {
            let sql = sql.replace("{t}", parent);
            assert_eq!(said(&db, &mut s, &sql).await, want, "{sql}");
        }
    }
    // The rows of one partition are locked through the parent.
    assert_eq!(said(&db, &mut s, "SELECT id FROM pc WHERE id = 150 FOR UPDATE").await, "150 SELECT 1");
}

/// A change stream is told of a changed row as of a row table's, and not of
/// the rows that only changed their place, nor of a lock.
#[cfg(feature = "logical_replication")]
#[tokio::test(flavor = "multi_thread")]
async fn a_change_stream_is_told_of_each_change_once() {
    use super::feature_round_tests::ok as rows;
    let _on = SWITCH.read().await;
    let dir = tempfile::tempdir().unwrap();
    let db = on_disk(dir.path(), "update_stream").await;
    let mut s = session(&db);
    grouped(&db, &mut s, "us", 50).await;
    rows(&db, &mut s, "SELECT pg_create_logical_replication_slot('update_stream', 'test_decoding', true)").await;
    ok(&db, &mut s, "UPDATE us SET v = v + 100 WHERE id <= 5").await;
    ok(&db, &mut s, "DELETE FROM us WHERE id = 6 RETURNING id").await;
    ok(&db, &mut s, "SELECT id FROM us WHERE id > 40 FOR UPDATE").await;
    ok(&db, &mut s, "BEGIN").await;
    ok(&db, &mut s, "UPDATE us SET v = 0").await;
    ok(&db, &mut s, "ROLLBACK").await;
    move_now(&db, "us").await;
    let changes = rows(&db, &mut s, "SELECT * FROM pg_logical_slot_get_changes('update_stream', NULL, NULL)").await;
    let told: Vec<String> = changes.iter().filter_map(|r| r.get(2).cloned().flatten()).filter(|d| d.contains("us: ")).collect();
    let of = |what: &str| told.iter().filter(|d| d.contains(what)).count();
    assert_eq!((told.len(), of(": UPDATE: "), of(": DELETE: ")), (6, 5, 1), "{told:?}");
    rows(&db, &mut s, "SELECT pg_drop_replication_slot('update_stream')").await;
}

/// With delete marks switched off a group that loses a row is written again:
/// the answers are the same, and are read back after a restart.
#[tokio::test(flavor = "multi_thread")]
async fn rows_are_changed_with_delete_marks_off() {
    let _alone = SWITCH.write().await;
    struct On;
    impl Drop for On {
        fn drop(&mut self) {
            crate::core::columnar::marks::set_enabled(true);
        }
    }
    let _on = On;
    let dir = tempfile::tempdir().unwrap();
    let db = on_disk(dir.path(), "update_unmarked").await;
    let mut s = session(&db);
    grouped(&db, &mut s, "uo", 200).await;
    crate::core::columnar::marks::set_enabled(false);
    assert_eq!(tag(&db, &mut s, "UPDATE uo SET v = -1 WHERE id % 50 = 0").await.unwrap(), "UPDATE 4");
    assert_eq!(said(&db, &mut s, "SELECT id FROM uo WHERE id = 7 FOR UPDATE").await, "7 SELECT 1");
    let sums = "SELECT count(*), count(DISTINCT id), sum(v) FROM uo";
    assert_eq!(line(&db, &mut s, sums).await, "200|200|19596");
    crate::core::columnar::marks::set_enabled(true);
    assert_eq!(said(&db, &mut s, "DELETE FROM uo WHERE id = 7 RETURNING v").await, "7 DELETE 1");
    drop(s);
    drop(db);
    crate::core::wal::remove_for(&dir.path().to_string_lossy());
    let db = on_disk(dir.path(), "update_unmarked").await;
    let mut s = session(&db);
    assert_eq!(line(&db, &mut s, sums).await, "199|199|19589");
}

/// A column whose collation calls other bytes equal is compared by it in row
/// groups too, and in the row files once its rows are there again.
#[tokio::test(flavor = "multi_thread")]
async fn a_case_insensitive_column_is_compared_by_its_collation() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for (t, using) in [("h", ""), ("k", " USING columnar"), ("c", " USING column_only"), ("w", " USING column_only")] {
        ok(&db, &mut s, &format!("CREATE TABLE {t} (id INT, n TEXT COLLATE rdb_ci, m TEXT){using}")).await;
        ok(&db, &mut s, &format!("INSERT INTO {t} SELECT i, 'Name' || i % 5, 'M' || i FROM generate_series(1, 20) i")).await;
        ok(&db, &mut s, &format!("INSERT INTO {t} VALUES (21, NULL, 'x'), (22, 'NAME1', 'y'), (23, '', 'z')")).await;
        if t == "k" {
            crate::core::columnar::store::freeze(&*super::columnar_marks_tests::stored(&db, t), true).await.unwrap();
        } else if t == "c" {
            move_now(&db, t).await;
        }
        for (sql, want) in [
            ("SELECT count(*) FROM {t} WHERE n = 'NAME1'", "5 SELECT 1"),
            ("SELECT id FROM {t} WHERE n IN ('name2', 'NAME1') AND id > 15", "16;17;22 SELECT 3"),
            ("SELECT n FROM {t} WHERE id = 22", "NAME1 SELECT 1"),
            ("UPDATE {t} SET m = 'u' WHERE n = 'nAME1' RETURNING id", "1;11;16;22;6 UPDATE 5"),
            ("UPDATE {t} SET n = 'Other' WHERE id = 3", "UPDATE 1"),
            ("DELETE FROM {t} WHERE n = 'NAME2'", "DELETE 4"),
            ("SELECT count(*) FROM {t} WHERE n = 'OTHER' OR n = 'name1' OR n = 'name2'", "6 SELECT 1"),
            ("ALTER TABLE {t} SET ACCESS METHOD heap", ""),
            ("SELECT count(*) FROM {t} WHERE n = 'OTHER' OR n = 'name1' OR n = 'name2'", "6 SELECT 1"),
            ("SELECT count(*), count(n) FROM {t}", "19,18 SELECT 1"),
        ] {
            let sql = sql.replace("{t}", t);
            let got = said(&db, &mut s, &sql).await;
            assert!(if want.is_empty() { got.starts_with("ALTER") } else { got == want }, "{t}: {sql}: {got}");
        }
    }
}

/// Foreign keys from a column-only table: what is checked when it is
/// written, and what a change of the referenced table does to it.
#[tokio::test(flavor = "multi_thread")]
async fn a_foreign_key_from_a_column_only_table_is_kept() {
    let made = [
        "CREATE TABLE p (id INT PRIMARY KEY, n TEXT)",
        "CREATE TABLE q (a INT, b TEXT, PRIMARY KEY (a, b))",
        "INSERT INTO p SELECT i, 'p' || i FROM generate_series(0, 9) i",
        "INSERT INTO q SELECT i, 'q' || i FROM generate_series(1, 5) i",
    ];
    // `23503 name`: refused, and by which constraint.
    let cases = [
        ("ALTER TABLE t ADD CONSTRAINT kp FOREIGN KEY (p) REFERENCES p (id) ON DELETE CASCADE ON UPDATE CASCADE", "ALTER TABLE"),
        ("ALTER TABLE t ADD CONSTRAINT kr FOREIGN KEY (r) REFERENCES p (id)", "ALTER TABLE"),
        ("ALTER TABLE t ADD CONSTRAINT kn FOREIGN KEY (id) REFERENCES p (id)", "23503 kn"),
        ("ALTER TABLE t ADD CONSTRAINT kf FOREIGN KEY (a, b) REFERENCES q (a, b) MATCH FULL", "23503 kf"),
        ("ALTER TABLE t ADD CONSTRAINT kq FOREIGN KEY (a, b) REFERENCES q (a, b) ON DELETE SET NULL", "ALTER TABLE"),
        ("INSERT INTO t VALUES (20, 99, NULL, NULL, NULL)", "23503 kp"),
        ("INSERT INTO t SELECT 20, 9, NULL, 1, 'q2'", "23503 kq"),
        ("UPDATE t SET p = 77 WHERE id = 1", "23503 kp"),
        ("UPDATE t SET p = p + 90 WHERE id = 2", "23503 kp"),
        ("UPDATE t SET p = p + 1 WHERE id = 2 RETURNING id, p", "2,4 UPDATE 1"),
        ("UPDATE t SET b = 'q9' WHERE id = 3", "23503 kq"),
        ("DELETE FROM p WHERE id = 8", "23503 kr"),
        ("UPDATE p SET id = 80 WHERE id = 8", "23503 kr"),
        ("DELETE FROM p WHERE id = 9", "DELETE 1"),
        ("UPDATE p SET id = 60 WHERE id = 6", "UPDATE 1"),
        ("UPDATE p SET id = 20 WHERE id = 2", "UPDATE 1"),
        ("DELETE FROM p WHERE id = 1", "DELETE 1"),
        ("DELETE FROM q WHERE a = 2", "DELETE 1"),
        (
            "SELECT id, p, a, b FROM t",
            "1,20,,;12,7,1,;13,,,;14,60,,;2,4,3,q3;3,4,4,q4;4,5,5,q5;6,20,,;7,3,3,q3;8,4,4,q4;9,5,5,q5 SELECT 11",
        ),
    ];
    // One that waits for the commit, one that sets the default, and one of
    // a column added later.
    let later = [
        ("BEGIN", "BEGIN"),
        ("INSERT INTO r VALUES (13, 1, 50)", "INSERT 0 1"),
        ("UPDATE r SET d = 51 WHERE id = 1", "UPDATE 1"),
        ("COMMIT", "23503 r_d_fkey"),
        ("ROLLBACK", "ROLLBACK"),
        ("BEGIN", "BEGIN"),
        ("INSERT INTO r VALUES (13, 1, 50)", "INSERT 0 1"),
        ("UPDATE r SET d = 51 WHERE id = 1", "UPDATE 1"),
        ("INSERT INTO m VALUES (50, 'a'), (51, 'b')", "INSERT 0 2"),
        ("COMMIT", "COMMIT"),
        ("DELETE FROM m WHERE id = 4", "DELETE 1"),
        ("DELETE FROM m WHERE id = 3", "23503 r_d_fkey"),
        ("SELECT p, count(*), sum(d) FROM r GROUP BY p", "0,3,6;1,4,56;2,3,55;3,3,6 SELECT 4"),
        ("ALTER TABLE r ADD COLUMN u INT REFERENCES m (id)", "ALTER TABLE"),
        ("UPDATE r SET u = p WHERE id < 4 RETURNING id, u", "1,2;2,3;3,0 UPDATE 3"),
        ("UPDATE r SET u = 99 WHERE id = 5", "23503 r_u_fkey"),
    ];
    for (kind, using, moved) in
        [("a row table", "", 0), ("in groups", " USING column_only", 2), ("waiting", " USING column_only", 0), ("both", " USING column_only", 1)]
    {
        let db = crate::replication::test_support::in_memory_database().await;
        let mut s = session(&db);
        for sql in made {
            ok(&db, &mut s, sql).await;
        }
        ok(&db, &mut s, &format!("CREATE TABLE t (id INT, p INT DEFAULT 0, r INT, a INT, b TEXT){using}")).await;
        ok(&db, &mut s, "INSERT INTO t SELECT i, i % 5 + 1, NULL, i % 5 + 1, 'q' || (i % 5 + 1) FROM generate_series(1, 10) i").await;
        if moved > 0 {
            move_now(&db, "t").await;
        }
        ok(&db, &mut s, "INSERT INTO t VALUES (11, 1, 8, 1, 'q1'), (12, 7, 8, 1, NULL), (13, NULL, 8, NULL, NULL), (14, 6, NULL, 2, 'q2')").await;
        if moved > 1 {
            move_now(&db, "t").await;
        }
        let keys = "p INT DEFAULT 0 REFERENCES m ON DELETE SET DEFAULT, d INT REFERENCES m (id) DEFERRABLE INITIALLY DEFERRED";
        ok(&db, &mut s, "CREATE TABLE m (id INT PRIMARY KEY, n TEXT)").await;
        ok(&db, &mut s, "INSERT INTO m SELECT i, 'm' || i FROM generate_series(0, 9) i").await;
        ok(&db, &mut s, &format!("CREATE TABLE r (id INT, {keys}){using}")).await;
        ok(&db, &mut s, "INSERT INTO r SELECT i, i % 4 + 1, i % 3 + 1 FROM generate_series(1, 12) i").await;
        if moved > 0 {
            move_now(&db, "r").await;
        }
        for (sql, want) in cases.iter().chain(&later) {
            let got = said(&db, &mut s, sql).await;
            let as_wanted = match want.strip_prefix("23503 ") {
                Some(name) => got.starts_with("23503 ") && got.contains(&format!("\"{name}\"")),
                None => got == *want,
            };
            assert!(as_wanted, "{kind}: {sql}: {got}");
        }
        // Kept through a change of how the rows are stored.
        let other = if using.is_empty() { "column_only" } else { "heap" };
        ok(&db, &mut s, &format!("ALTER TABLE t SET ACCESS METHOD {other}")).await;
        for (sql, name) in [("INSERT INTO t VALUES (30, 99)", "\"kp\""), ("DELETE FROM p WHERE id = 8", "\"kr\"")] {
            let e = send(&db, &mut s, sql).await.expect_err(sql);
            assert!(e.contains("23503") && e.contains(name), "{kind}: {sql}: {e}");
        }
    }
}

/// A condition the columnar engine does not compute is asked of each row
/// where it lies: the rows it does not hold for are not written. One that
/// answers anew each time is asked once.
#[tokio::test(flavor = "multi_thread")]
async fn a_condition_asked_row_by_row_brings_out_its_rows_only() {
    use crate::core::row::row_pointer::ROW_POINTER_RECORD_LEN;
    use crate::core::storage_providers::traits::StorageIO;
    let _on = SWITCH.read().await;
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE rr (id INT, n TEXT COLLATE rdb_ci, v INT) USING column_only").await;
    ok(&db, &mut s, "INSERT INTO rr SELECT i, CASE WHEN i % 10 <> 0 THEN 'Name' || i % 100 END, i FROM generate_series(1, 500) i").await;
    move_now(&db, "rr").await;
    let table = super::columnar_marks_tests::stored(&db, "rr");
    let slots = || async { table.io_pointers().unwrap().get_len().await / ROW_POINTER_RECORD_LEN as u64 };
    let before = slots().await;
    for (sql, want) in [
        ("UPDATE rr SET v = -v WHERE n = 'NAME7' AND id < 200 RETURNING id", "107;7 UPDATE 2"),
        ("DELETE FROM rr WHERE n = 'nAME8' OR n = 'NAME9'", "DELETE 10"),
        ("DELETE FROM rr WHERE n = 'NAME11' RETURNING id", "11;111;211;311;411 DELETE 5"),
        ("UPDATE rr SET v = 0 WHERE NOT (n = 'NAME7') AND id <= 12", "UPDATE 7"),
        ("UPDATE rr SET v = 1 WHERE n = 'none'", "UPDATE 0"),
        ("SELECT count(*), sum(v) FROM rr", "485,121849 SELECT 1"),
    ] {
        assert_eq!(said(&db, &mut s, sql).await, want, "{sql}");
    }
    assert!(slots().await - before < 100, "rows the condition does not hold for were written");
    for (sql, want) in [
        ("UPDATE rr SET v = 2 WHERE random() < 0", "UPDATE 0"),
        ("UPDATE rr SET v = 2 WHERE random() >= 0", "UPDATE 485"),
        ("SELECT count(*), sum(v) FROM rr", "485,970 SELECT 1"),
    ] {
        assert_eq!(said(&db, &mut s, sql).await, want, "{sql}");
    }
}

/// A condition that may answer otherwise each time is asked once of each row,
/// in a row group or waiting, and its rows are changed some at a time: those
/// it does not choose are not brought out, and a rollback undoes it all.
#[tokio::test(flavor = "multi_thread")]
async fn a_condition_that_answers_anew_chooses_each_row_once() {
    use crate::core::row::row_pointer::ROW_POINTER_RECORD_LEN;
    use crate::core::storage_providers::traits::StorageIO;
    let _on = SWITCH.read().await;
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    crate::core::columnar::store::taken_at_once_for_tests().lock().unwrap().insert("ra".into(), 100);
    ok(&db, &mut s, "CREATE TABLE ra (id INT, v INT) USING column_only").await;
    for g in 0..4 {
        ok(&db, &mut s, &format!("INSERT INTO ra SELECT i, 0 FROM generate_series({}, {}) i", g * 200 + 1, g * 200 + 200)).await;
        move_now(&db, "ra").await;
    }
    ok(&db, &mut s, "INSERT INTO ra SELECT i, 0 FROM generate_series(801, 830) i").await;
    let table = super::columnar_marks_tests::stored(&db, "ra");
    let slots = || async { table.io_pointers().unwrap().get_len().await / ROW_POINTER_RECORD_LEN as u64 };
    let before = slots().await;
    assert_eq!(said(&db, &mut s, "UPDATE ra SET v = v + 1 WHERE random() < 0").await, "UPDATE 0");
    assert_eq!(said(&db, &mut s, "DELETE FROM ra WHERE random() < 0 RETURNING id").await, "DELETE 0");
    assert_eq!(slots().await, before, "rows it did not choose were written");
    assert_eq!(said(&db, &mut s, "UPDATE ra SET v = v + 1 WHERE random() >= 0").await, "UPDATE 830");
    let all = "SELECT count(*), count(DISTINCT id), min(v), max(v) FROM ra";
    assert_eq!(said(&db, &mut s, all).await, "830,830,1,1 SELECT 1");
    // Some of them: as many as it says.
    let done = said(&db, &mut s, "UPDATE ra SET v = v + 1 WHERE random() < 0.5").await;
    let n: u64 = done.strip_prefix("UPDATE ").unwrap().parse().unwrap();
    assert!((200..630).contains(&n), "{done}");
    assert_eq!(said(&db, &mut s, "SELECT count(*), max(v) FROM ra WHERE v <> 1").await, format!("{n},2 SELECT 1"));
    ok(&db, &mut s, "BEGIN").await;
    let gone = said(&db, &mut s, "DELETE FROM ra WHERE random() < 0.5 RETURNING id").await;
    let (ids, tag) = gone.rsplit_once(" DELETE ").unwrap();
    let ids: std::collections::HashSet<&str> = ids.split(';').collect();
    assert_eq!(ids.len().to_string(), tag, "a row was given twice");
    assert_eq!(said(&db, &mut s, "SELECT count(*) FROM ra").await, format!("{} SELECT 1", 830 - ids.len()));
    ok(&db, &mut s, "ROLLBACK").await;
    assert_eq!(said(&db, &mut s, all).await, "830,830,1,2 SELECT 1");
    crate::core::columnar::store::taken_at_once_for_tests().lock().unwrap().remove("ra");
}

/// An `UPDATE` of more rows than are changed at a time changes each once, and
/// leaves those it wrote in row groups: a rollback, a savepoint and an older
/// snapshot see what they should.
#[tokio::test(flavor = "multi_thread")]
async fn a_large_update_changes_each_row_once() {
    let _on = SWITCH.read().await;
    let db = crate::replication::test_support::in_memory_database().await;
    let (mut s, mut old) = (session(&db), session(&db));
    crate::core::columnar::store::taken_at_once_for_tests().lock().unwrap().insert("lu".into(), 100);
    ok(&db, &mut s, "CREATE TABLE lu (id INT, v INT, t TEXT) USING column_only").await;
    for g in 0..5 {
        ok(&db, &mut s, &format!("INSERT INTO lu SELECT i, i, CASE WHEN i % 5 <> 0 THEN 't' || i END FROM generate_series({}, {}) i", g * 200 + 1, g * 200 + 200)).await;
        move_now(&db, "lu").await;
    }
    ok(&db, &mut s, "INSERT INTO lu SELECT i, i, 't' || i FROM generate_series(1001, 1040) i").await;
    let sums = "SELECT count(*), count(DISTINCT id), sum(v), count(t) FROM lu";
    let (before, after) = ("1040|1040|541320|840", "1040|1040|541840|840");
    ok(&db, &mut old, "BEGIN ISOLATION LEVEL REPEATABLE READ").await;
    assert_eq!(line(&db, &mut old, sums).await, before);
    // Undone whole, and to a savepoint.
    ok(&db, &mut s, "BEGIN").await;
    assert_eq!(tag(&db, &mut s, "UPDATE lu SET v = v + 1 WHERE id % 2 = 0").await.unwrap(), "UPDATE 520");
    assert_eq!(line(&db, &mut s, sums).await, after);
    ok(&db, &mut s, "SAVEPOINT p").await;
    assert_eq!(tag(&db, &mut s, "UPDATE lu SET v = v * 2, t = 'x'").await.unwrap(), "UPDATE 1040");
    assert_eq!(line(&db, &mut s, sums).await, "1040|1040|1083680|1040");
    ok(&db, &mut s, "ROLLBACK TO SAVEPOINT p").await;
    assert_eq!(line(&db, &mut s, sums).await, after);
    ok(&db, &mut s, "ROLLBACK").await;
    assert_eq!(line(&db, &mut s, sums).await, before);
    // Its rows are in groups when it ends: the others that wait are left.
    let got = said(&db, &mut s, "UPDATE lu SET v = v + 1 WHERE id % 2 = 0 RETURNING id").await;
    assert!(got.ends_with(" UPDATE 520"), "{got}");
    let ids: std::collections::HashSet<&str> = got.trim_end_matches(" UPDATE 520").split(';').collect();
    assert_eq!(ids.len(), 520);
    assert_eq!(line(&db, &mut s, sums).await, after);
    assert_eq!(line(&db, &mut old, sums).await, before);
    ok(&db, &mut old, "COMMIT").await;
    assert_eq!(line(&db, &mut old, sums).await, after);
    move_now(&db, "lu").await;
    assert_eq!(line(&db, &mut old, sums).await, after);
    // One that fails at a late row changes none.
    let e = tag(&db, &mut s, "UPDATE lu SET v = v / (id - 900)").await.expect_err("a division by zero");
    assert!(e.contains("22012"), "{e}");
    assert_eq!(line(&db, &mut s, sums).await, after);
}
