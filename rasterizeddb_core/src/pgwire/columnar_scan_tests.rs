//! A column-only table read by the row executor (`columnar::store::scan`),
//! which it is for whatever the columnar engine does not run: a row table's
//! answers, whoever sees the rows and wherever they lie; no more groups read
//! than a condition allows; ended by a timeout and by the statement's memory;
//! and refused where the engine alone is to answer. Every answer spelled out
//! here is PostgreSQL 18's.
//!
//! (`quote_ident` is in the conditions because the engine does not compute it,
//! as it does `md5`.)

use super::columnar_marks_tests::{SWITCH, grouped, line, move_now, stored};
use super::columnar_types_tests::shown;
use super::correlated_subquery_tests::pg_rows;
use super::owner_tests::{Session, ok, send, session};
use super::*;
use crate::core::columnar::exec::fallback;
use crate::core::columnar::store::scan::for_tests::{scans_of, set_loose_most};

/// `name` is scanned by the row executor, never copied.
fn scanned(name: &str) {
    fallback::scanned_for_tests().lock().unwrap().insert(name.to_string());
}

/// Both tables, `{p}h` a row table and `{p}c` column-only: row groups of a
/// thousand rows at most, whose ids are apart, and some rows in the row files, some deleted and some changed.
async fn both(db: &Arc<Database>, s: &mut Session, p: &str) {
    let columns = "id INT NOT NULL, n INT, s TEXT, m NUMERIC(10,2), w NUMERIC, b BOOLEAN, d DATE, f FLOAT8";
    ok(db, s, &format!("CREATE TABLE {p}h ({columns})")).await;
    ok(db, s, &format!("CREATE TABLE {p}c ({columns}) USING column_only")).await;
    for t in ["h", "c"] {
        for (from, to) in [(1, 1000), (1001, 2000), (2001, 3000)] {
            ok(db, s, &format!(
                "INSERT INTO {p}{t} SELECT i, CASE WHEN i % 7 <> 0 THEN i % 100 END, CASE WHEN i % 5 = 1 THEN '' WHEN i % 5 <> 0 THEN 'name ' || i % 30 END, \
                 i / 4.0, i * 3, i % 2 = 0, DATE '2026-01-01' + i % 60, i / 8.0 FROM generate_series({from}, {to}) i"
            )).await;
            if t == "c" {
                move_now(db, &format!("{p}c")).await;
            }
        }
        ok(db, s, &format!("INSERT INTO {p}{t} SELECT i, i % 100, 'late ' || i, i, i, NULL, NULL, i FROM generate_series(3001, 3010) i")).await;
        ok(db, s, &format!("DELETE FROM {p}{t} WHERE id % 10 = 3")).await;
        ok(db, s, &format!("UPDATE {p}{t} SET n = 1000 WHERE id BETWEEN 100 AND 109")).await;
    }
    scanned(&format!("{p}c"));
}

const ANSWERS: [(&str, &str); 11] = [
    ("SELECT count(*), count(n), sum(n), sum(m) FROM {t} WHERE quote_ident(s) <> '' AND s ~ '^(name|late)'", "1509|1294|70552|589927.00"),
    (
        "SELECT id, n, s, m, w, b, d, f, md5(s) FROM {t} WHERE quote_ident(id::text) <> '' AND md5(id::text) LIKE '00%' ORDER BY id DESC LIMIT 3",
        "2184||name 24|546.00|6552|t|2026-01-25|273|2bd738103f271d0cccc29d5c021a277f / \
         2081|81||520.25|6243|f|2026-02-11|260.125|d41d8cd98f00b204e9800998ecf8427e / \
         1994|94|name 14|498.50|5982|t|2026-01-15|249.25|0c01cf07ad8b3107763990a4140a7a0e",
    ),
    ("SELECT count(*) FROM {t} x WHERE EXISTS (SELECT 1 FROM {t} y WHERE y.id = x.id + 1 AND md5(y.s) < md5(x.s))", "702"),
    (
        "SELECT string_agg(id::text, ',' ORDER BY id) FROM {t} WHERE regexp_replace(s, '[a-z ]+', '') = '29' AND id < 400",
        "29,59,89,119,149,179,209,239,269,299,329,359,389",
    ),
    ("SELECT count(*) FROM {t} WHERE quote_ident(s) <> '' AND s ~ 'name' AND id > 2990", "5"),
    ("SELECT s, count(*) FROM {t} WHERE quote_ident(md5(s)) > 'c' GROUP BY s ORDER BY 1 NULLS FIRST LIMIT 3", "|600 / late 3007|1 / late 3009|1"),
    ("SELECT count(*) FROM (SELECT id FROM {t} WHERE quote_ident(md5(s)) > 'c' LIMIT 7) z", "7"),
    ("SELECT id FROM {t} WHERE quote_ident(md5(s)) > 'c' LIMIT 0", ""),
    ("SELECT DISTINCT b FROM {t} WHERE quote_ident(md5(s)) > 'c' ORDER BY 1", "f / t / "),
    ("SELECT max(w), min(f) FROM {t} WHERE quote_ident(s) <> '' AND s ~ 'late'", "3010|3001"),
    ("SELECT count(*) FROM {t} WHERE quote_ident(s) IS NULL AND n IS NULL", "84"),
];

#[tokio::test(flavor = "multi_thread")]
async fn a_scanned_table_answers_as_a_row_table() {
    let _on = SWITCH.read().await;
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    both(&db, &mut s, "sa").await;
    let _ = scans_of("sac");
    for (q, want) in ANSWERS {
        for t in ["sah", "sac"] {
            assert_eq!(shown(&db, &mut s, &q.replace("{t}", t)).await, want, "{t}: {q}");
        }
    }
    assert!(!scans_of("sac").is_empty(), "nothing was scanned");
}

/// A group is read only where its numbers may hold a row the condition is
/// true for: all of them (`None`) for one that rules none out. (A load's first
/// rows are a group of their own, so a thousand rows may be in two.)
#[tokio::test(flavor = "multi_thread")]
async fn a_scan_skips_the_groups_its_condition_rules_out() {
    let _on = SWITCH.read().await;
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    both(&db, &mut s, "sg").await;
    let all = crate::core::columnar::store::manifest(&stored(&db, "sgc").io_schema).await.unwrap().live().count();
    assert!(all >= 3, "{all} groups");
    for (condition, groups, want) in [
        ("quote_ident(s) <> '' AND id = 1502", Some(1), "1"),
        ("quote_ident(s) <> '' AND id > 2100 AND id <= 2110", Some(1), "7"),
        ("quote_ident(s) <> '' AND (id < 5 OR id > 2999)", Some(2), "12"),
        ("quote_ident(s) <> '' AND id > 5000", Some(0), "0"),
        ("quote_ident(s) <> '' AND n >= 0", None, "1808"),
        ("quote_ident(s) <> '' AND f < 1", None, "5"),
    ] {
        let groups = groups.unwrap_or(all);
        let _ = scans_of("sgc");
        for t in ["sgh", "sgc"] {
            assert_eq!(line(&db, &mut s, &format!("SELECT count(*) FROM {t} WHERE {condition}")).await, want, "{t}: {condition}");
        }
        let read = scans_of("sgc");
        assert!(!read.is_empty() && read.iter().all(|n| *n == groups), "{condition}: {read:?} groups, not {groups}");
    }
}

/// The rows a snapshot sees, a transaction's own among them, and what a
/// savepoint gives back.
#[tokio::test(flavor = "multi_thread")]
async fn a_scan_sees_what_its_snapshot_sees() {
    let _on = SWITCH.read().await;
    let db = crate::replication::test_support::in_memory_database().await;
    let (mut a, mut old) = (session(&db), session(&db));
    grouped(&db, &mut a, "ss", 500).await;
    scanned("ss");
    let q = "SELECT count(*), sum(v) FROM ss WHERE quote_ident(id::text) <> ''";
    ok(&db, &mut old, "BEGIN ISOLATION LEVEL REPEATABLE READ").await;
    assert_eq!(line(&db, &mut old, q).await, "500|125250");
    ok(&db, &mut a, "BEGIN").await;
    ok(&db, &mut a, "DELETE FROM ss WHERE id > 490").await;
    assert_eq!(line(&db, &mut a, q).await, "490|120295");
    ok(&db, &mut a, "SAVEPOINT p").await;
    ok(&db, &mut a, "UPDATE ss SET v = 0 WHERE id <= 10").await;
    ok(&db, &mut a, "INSERT INTO ss VALUES (501, 1000)").await;
    assert_eq!(line(&db, &mut a, q).await, "491|121240");
    ok(&db, &mut a, "ROLLBACK TO SAVEPOINT p").await;
    assert_eq!(line(&db, &mut a, q).await, "490|120295");
    ok(&db, &mut a, "UPDATE ss SET v = 0 WHERE id <= 10").await;
    ok(&db, &mut a, "COMMIT").await;
    move_now(&db, "ss").await;
    assert_eq!(line(&db, &mut a, q).await, "490|120240");
    assert_eq!(line(&db, &mut old, q).await, "500|125250");
    ok(&db, &mut old, "COMMIT").await;
    assert_eq!(line(&db, &mut old, q).await, "490|120240");
}

/// A column added after the groups were written, one dropped, one whose
/// collation keeps a key, and a NUMERIC of more digits than a cell holds.
#[tokio::test(flavor = "multi_thread")]
async fn a_scan_reads_columns_of_every_age_and_kind() {
    let _on = SWITCH.read().await;
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE sk (id INT, gone TEXT, ci TEXT COLLATE rdb_ci, w NUMERIC) USING column_only").await;
    ok(&db, &mut s, "INSERT INTO sk VALUES (1, 'x', 'Ab', 1.5), (2, 'y', 'aB', 123456789012345678901234567890123456789012345), (3, NULL, NULL, NULL)").await;
    move_now(&db, "sk").await;
    ok(&db, &mut s, "ALTER TABLE sk ADD COLUMN late INT").await;
    ok(&db, &mut s, "ALTER TABLE sk DROP COLUMN gone").await;
    ok(&db, &mut s, "INSERT INTO sk VALUES (4, 'AB', 7, 9)").await;
    scanned("sk");
    assert_eq!(
        shown(&db, &mut s, "SELECT * FROM sk WHERE quote_ident(id::text) <> '' ORDER BY id").await,
        "1|Ab|1.5| / 2|aB|123456789012345678901234567890123456789012345| / 3||| / 4|AB|7|9"
    );
    assert_eq!(shown(&db, &mut s, "SELECT id FROM sk WHERE ci = 'ab' AND quote_ident(id::text) <> '' ORDER BY id").await, "1 / 2 / 4");
    assert_eq!(shown(&db, &mut s, "SELECT id FROM sk WHERE late IS NULL AND quote_ident(id::text) <> '' ORDER BY id").await, "1 / 2 / 3");
}

/// A row's error is the statement's, and so is its time and its memory.
#[tokio::test(flavor = "multi_thread")]
async fn a_scan_ends_with_its_statement() {
    let _on = SWITCH.read().await;
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    grouped(&db, &mut s, "se", 20_000).await;
    scanned("se");
    let e = send(&db, &mut s, "SELECT count(*) FROM se WHERE quote_ident(id::text) <> '' AND 1 / (v - 700) > 5").await.expect_err("a division");
    assert!(e.contains("22012"), "{e}");
    ok(&db, &mut s, "SET statement_timeout = '300ms'").await;
    let slow = "SELECT count(*) FROM se x WHERE (SELECT count(*) FROM se y WHERE md5(y.id::text) > md5(x.id::text)) = 3";
    let began = std::time::Instant::now();
    let e = send(&db, &mut s, slow).await.expect_err("its time is up");
    assert!(e.contains("57014"), "{e}");
    assert!(began.elapsed() < std::time::Duration::from_secs(10), "{:?}", began.elapsed());
    ok(&db, &mut s, "SET statement_timeout = 0").await;
    ok(&db, &mut s, "SET statement_memory = '1MB'").await;
    let e = send(&db, &mut s, "SELECT id, v, md5(id::text) FROM se WHERE quote_ident(id::text) <> ''").await.expect_err("more than a megabyte");
    assert!(e.contains("53200"), "{e}");
    ok(&db, &mut s, "RESET statement_memory").await;
    assert_eq!(line(&db, &mut s, "SELECT count(*) FROM se WHERE quote_ident(id::text) <> ''").await, "20000");
}

/// The engine alone is to answer: what it does not run is refused, wherever
/// in a statement it stands.
#[tokio::test(flavor = "multi_thread")]
async fn a_table_that_is_not_to_be_scanned_is_refused() {
    let _on = SWITCH.read().await;
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    grouped(&db, &mut s, "sr_alone", 100).await;
    fallback::refused_for_tests().lock().unwrap().insert("sr_alone".to_string());
    for q in [
        "SELECT count(*) FROM sr_alone WHERE quote_ident(id::text) <> ''",
        "SELECT md5(z.v::text) FROM (SELECT v FROM sr_alone WHERE quote_ident(id::text) <> '') z",
    ] {
        let e = send(&db, &mut s, q).await.expect_err(q);
        assert!(e.contains("0A000") && e.contains("column-only"), "{q}: {e}");
    }
    assert_eq!(line(&db, &mut s, "SELECT count(*), sum(v) FROM sr_alone").await, "100|5050");
}

/// A table that is scanned, not copied, gives a cursor the rows before one
/// that fails.
#[tokio::test(flavor = "multi_thread")]
async fn a_cursor_over_a_scanned_table_gives_the_rows_before_one_that_fails() {
    let _on = SWITCH.read().await;
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    grouped(&db, &mut s, "slf", 1000).await;
    scanned("slf");
    for read in ["SELECT id FROM slf WHERE 60 / (901 - id) >= 0", "SELECT id, 60 / (901 - id) FROM slf"] {
        ok(&db, &mut s, "BEGIN").await;
        ok(&db, &mut s, &format!("DECLARE c CURSOR FOR {read}")).await;
        assert_eq!(ok(&db, &mut s, "FETCH 900 FROM c").await, 900, "{read}");
        let e = send(&db, &mut s, "FETCH 1 FROM c").await.expect_err(read);
        assert!(e.contains("22012"), "{read}: {e}");
        ok(&db, &mut s, "ROLLBACK").await;
    }
}

/// A transaction whose own waiting rows are more than the engine reads outside
/// the groups still reads the table, its own changes with it.
#[tokio::test(flavor = "multi_thread")]
async fn a_transaction_of_many_small_updates_reads_its_table() {
    let _on = SWITCH.read().await;
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    grouped(&db, &mut s, "su", 1000).await;
    ok(&db, &mut s, "CREATE TABLE suh (id INT, v INT)").await;
    ok(&db, &mut s, "INSERT INTO suh SELECT i, i FROM generate_series(1, 1000) i").await;
    set_loose_most("su", 100);
    let sums = "SELECT count(*), sum(v), count(DISTINCT id) FROM ";
    ok(&db, &mut s, "BEGIN").await;
    for t in ["su", "suh"] {
        for from in (0..1000).step_by(100) {
            ok(&db, &mut s, &format!("UPDATE {t} SET v = v + 1 WHERE id > {from} AND id <= {}", from + 100)).await;
        }
    }
    let _ = scans_of("su");
    assert_eq!(line(&db, &mut s, &format!("{sums}su")).await, "1000|501500|1000");
    assert!(!scans_of("su").is_empty(), "the engine read them");
    for q in [
        "SELECT v % 10, count(*), min(id) FROM {t} GROUP BY 1 ORDER BY 1",
        "SELECT x.id, y.v FROM {t} x JOIN {t} y ON y.id = x.v WHERE x.id < 20 ORDER BY 1",
        "SELECT id, sum(v) OVER (ORDER BY id) FROM {t} WHERE id % 100 = 0 ORDER BY 1",
        "SELECT count(*) FROM suh WHERE id IN (SELECT v FROM {t} WHERE id > 500)",
    ] {
        let want = pg_rows(&db, &mut s, &q.replace("{t}", "suh")).await;
        assert_eq!(pg_rows(&db, &mut s, &q.replace("{t}", "su")).await, want, "{q}");
    }
    ok(&db, &mut s, "ROLLBACK").await;
    assert_eq!(line(&db, &mut s, &format!("{sums}su")).await, "1000|500500|1000");
}

/// Not only a plain query: a statement that stores what it reads, a recursive
/// one, and a derived table.
#[tokio::test(flavor = "multi_thread")]
async fn a_statement_of_any_kind_scans_its_table() {
    let _on = SWITCH.read().await;
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    grouped(&db, &mut s, "sq", 100).await;
    scanned("sq");
    ok(&db, &mut s, "CREATE TABLE sqh (id INT, t TEXT)").await;
    ok(&db, &mut s, "INSERT INTO sqh SELECT id, md5(v::text) FROM sq WHERE quote_ident(id::text) <> ''").await;
    assert_eq!(line(&db, &mut s, "SELECT count(*), min(t) FROM sqh").await, "100|02e74f10e0327ad868d138f2b4fdd6f0");
    ok(&db, &mut s, "CREATE TABLE sqm AS SELECT id, md5(v::text) AS t FROM sq WHERE id <= 10").await;
    assert_eq!(line(&db, &mut s, "SELECT count(*), min(t) FROM sqm").await, "10|1679091c5a880faf6fb5e6087eb1b2dc");
    let recursive = "WITH RECURSIVE w AS (SELECT id, v FROM sq WHERE id = 1 UNION ALL SELECT q.id, q.v FROM w JOIN sq q ON q.id = w.id * 2 WHERE w.id < 60) \
                     SELECT count(*), max(id) FROM w";
    assert_eq!(line(&db, &mut s, recursive).await, "7|64");
    assert_eq!(line(&db, &mut s, "SELECT max(t) FROM (SELECT md5(v::text) AS t FROM sq WHERE id > 90) z").await, "f899139df5e1059396431415e770c6dd");
}
