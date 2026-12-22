//! Values compared, grouped and made distinct by what they are, not by their
//! bytes: ranges with the kinds of their bounds, intervals, arrays. The
//! expected answers are PostgreSQL 18's.

use super::correlated_subquery_tests::pg_rows;
use super::owner_tests::{Session, ok, session};
use super::*;

/// The rows as `a|b;a|b`, a NULL as nothing.
async fn read(db: &Arc<Database>, s: &mut Session, sql: &str) -> String {
    let rows = pg_rows(db, s, sql).await;
    let line = |r: &Vec<Option<String>>| r.iter().map(|v| v.clone().unwrap_or_default()).collect::<Vec<_>>().join("|");
    rows.iter().map(line).collect::<Vec<_>>().join(";")
}

/// A row table, a columnar one, and column-only ones with their rows in the
/// row files, in row groups, and in both.
const KINDS: [(&str, &str, usize); 5] =
    [("heap", "", 0), ("cols", " USING columnar", 0), ("wait", " USING column_only", 0), ("grouped", " USING column_only", usize::MAX), ("both", " USING column_only", 3)];

/// Makes the five tables `<kind>_<name>` with `rows`, an `INSERT` for each.
async fn five(db: &Arc<Database>, s: &mut Session, name: &str, columns: &str, rows: &[&str]) -> Vec<String> {
    let mut made = Vec::new();
    for (kind, using, moved_at) in KINDS {
        let t = format!("{kind}_{name}");
        ok(db, s, &format!("CREATE TABLE {t} ({columns}){using}")).await;
        for (i, r) in rows.iter().enumerate() {
            ok(db, s, &format!("INSERT INTO {t} VALUES {r}")).await;
            if moved_at == i + 1 || moved_at == usize::MAX && i + 1 == rows.len() {
                declared_partition_statements::analytics::move_waiting(db, &t).await.map_err(|e| e.1.clone()).unwrap();
            }
        }
        made.push(t);
    }
    made
}

const NUM: [&str; 7] = ["[1,2)", "(1,2)", "[1,2]", "(1,2]", "empty", "[1,)", "[1.0,2.00)"];
const TS: [&str; 7] = [
    "[2026-01-01,2026-01-02)",
    "(2026-01-01,2026-01-02)",
    "[2026-01-01,2026-01-02]",
    "(2026-01-01,2026-01-02]",
    "empty",
    "[2026-01-01,)",
    "[2026-01-01 00:00,2026-01-02)",
];
/// For each of the seven, the ids equal to it and the ids below it.
const EQUAL: [&str; 7] = ["1;7", "2", "3", "4", "5", "6", "1;7"];
const BELOW: [&str; 7] = ["5", "1;3;5;6;7", "1;5;7", "1;2;3;5;6;7", "", "1;3;5;7", "5"];

fn range_rows() -> Vec<String> {
    (0..7).map(|i| format!("({}, '{}', '{}', '{}')", i + 1, NUM[i], TS[i], TS[i])).collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn ranges_compare_with_the_kinds_of_their_bounds() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    let rows = range_rows();
    let rows: Vec<&str> = rows.iter().map(String::as_str).collect();
    let tables = five(&db, &mut s, "rng", "id INT, r NUMRANGE, t TSRANGE, z TSTZRANGE", &rows).await;
    for t in &tables {
        for (column, values) in [("r", NUM), ("t", TS), ("z", TS)] {
            for (i, v) in values.iter().enumerate() {
                assert_eq!(read(&db, &mut s, &format!("SELECT id FROM {t} WHERE {column} = '{v}' ORDER BY id")).await, EQUAL[i], "{t}: {column} = {v}");
                assert_eq!(read(&db, &mut s, &format!("SELECT id FROM {t} WHERE {column} < '{v}' ORDER BY id")).await, BELOW[i], "{t}: {column} < {v}");
            }
            assert_eq!(read(&db, &mut s, &format!("SELECT id FROM {t} ORDER BY {column}, id")).await, "5;1;7;3;6;2;4", "{t}: {column}");
        }
    }
}

/// `DELETE … WHERE r = '[1,2)'` took the row that holds `(1,2)` too.
#[tokio::test(flavor = "multi_thread")]
async fn a_delete_by_a_range_takes_that_range_alone() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    let rows = range_rows();
    let rows: Vec<&str> = rows.iter().map(String::as_str).collect();
    for t in five(&db, &mut s, "del", "id INT, r NUMRANGE, t TSRANGE, z TSTZRANGE", &rows).await {
        // A column-only table may refuse such a condition, and then keeps
        // every row; it never takes another's.
        match super::owner_tests::send(&db, &mut s, &format!("DELETE FROM {t} WHERE r = '[1,2)'")).await {
            Ok(_) => assert_eq!(read(&db, &mut s, &format!("SELECT id FROM {t} ORDER BY id")).await, "2;3;4;5;6", "{t}"),
            Err(e) => {
                assert!(!t.starts_with("heap") && !t.starts_with("cols") && e.contains("C0A000"), "{t}: {e}");
                assert_eq!(read(&db, &mut s, &format!("SELECT count(*) FROM {t}")).await, "7", "{t}");
            }
        }
    }
}

const EQUALS: [&str; 6] = [
    "(1, '1 day', '{1.0,2}', '{0,1}', '{\"{\\\"a\\\":1}\"}', '{1 day}', '[1.0,2)', '{a,b}', '{1,2}')",
    "(2, '24 hours', '{1,2.00}', '{-0,1}', '{\"{\\\"a\\\":1.0}\"}', '{24:00:00}', '[1,2.00)', '{a,b}', '{1,2}')",
    "(3, '1 mon', '{1,2.5}', '{0,2}', '{\"{\\\"a\\\":2}\"}', '{1 mon}', '(1,2)', '{ab}', '{2,1}')",
    "(4, '30 days', '{}', '{}', '{}', '{30 days,NULL}', 'empty', '{}', '{}')",
    "(5, '-1 day', '{1,2,3}', '{NULL}', '{NULL}', '{NULL}', '[1,2]', '{NULL}', '{NULL}')",
    "(6, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)",
];

/// Each column: how many rows each group has, by its first row, and how many
/// values there are.
const GROUPS: [(&str, &str, &str); 8] = [
    ("iv", "1|2;3|2;5|1;6|1", "3"),
    ("na", "1|2;3|1;4|1;5|1;6|1", "4"),
    ("fa", "1|2;3|1;4|1;5|1;6|1", "4"),
    ("ja", "1|2;3|1;4|1;5|1;6|1", "4"),
    ("ia", "1|2;3|1;4|1;5|1;6|1", "4"),
    ("r", "1|2;3|1;4|1;5|1;6|1", "4"),
    ("ta", "1|2;3|1;4|1;5|1;6|1", "4"),
    ("n", "1|2;3|1;4|1;5|1;6|1", "4"),
];

#[tokio::test(flavor = "multi_thread")]
async fn equal_intervals_arrays_and_ranges_are_one_group() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    let columns = "id INT, iv INTERVAL, na NUMERIC[], fa FLOAT8[], ja JSONB[], ia INTERVAL[], r NUMRANGE, ta TEXT[], n INT[]";
    // (The column engine's own grouping is its own; these are read by the
    // row executor, from any kind of table.)
    ok(&db, &mut s, &format!("CREATE TABLE eq ({columns})")).await;
    ok(&db, &mut s, &format!("INSERT INTO eq VALUES {}", EQUALS.join(", "))).await;
    for (column, groups, values) in GROUPS {
        let by_group = format!("SELECT min(id), count(*) FROM eq GROUP BY {column} ORDER BY 1");
        assert_eq!(read(&db, &mut s, &by_group).await, groups, "GROUP BY {column}");
        assert_eq!(read(&db, &mut s, &format!("SELECT count(DISTINCT {column}) FROM eq")).await, values, "count(DISTINCT {column})");
        // NULL is one more row of a DISTINCT.
        let all = pg_rows(&db, &mut s, &format!("SELECT DISTINCT {column} FROM eq")).await.len();
        assert_eq!(all, groups.split(';').count(), "DISTINCT {column}");
        let on = pg_rows(&db, &mut s, &format!("SELECT DISTINCT ON ({column}) {column}, id FROM eq ORDER BY {column}, id")).await.len();
        assert_eq!(on, groups.split(';').count(), "DISTINCT ON ({column})");
    }
    // The group shows its first row's value.
    assert_eq!(read(&db, &mut s, "SELECT iv, count(*) FROM eq WHERE id < 3 GROUP BY iv").await, "1 day|2");
    assert_eq!(read(&db, &mut s, "SELECT na, count(*) FROM eq WHERE id < 3 GROUP BY na").await, "{1.0,2}|2");
    assert_eq!(read(&db, &mut s, "SELECT iv * 2, count(*) FROM eq WHERE id < 3 GROUP BY iv * 2").await, "2 days|2");
}

#[tokio::test(flavor = "multi_thread")]
async fn intervals_group_alike_on_every_kind_of_table() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    let rows = ["(1, '1 day')", "(2, '24 hours')", "(3, '1 mon')", "(4, '30 days')", "(5, '-1 day')", "(6, NULL)"];
    for t in five(&db, &mut s, "iv", "id INT, iv INTERVAL", &rows).await {
        let by_group = read(&db, &mut s, &format!("SELECT min(id), count(*) FROM {t} GROUP BY iv ORDER BY 1")).await;
        assert_eq!(by_group, "1|2;3|2;5|1;6|1", "{t}");
        assert_eq!(read(&db, &mut s, &format!("SELECT count(DISTINCT iv) FROM {t}")).await, "3", "{t}");
        assert_eq!(pg_rows(&db, &mut s, &format!("SELECT DISTINCT iv FROM {t}")).await.len(), 4, "{t}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn count_distinct_knows_a_document_by_its_value() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE dj (id INT, j JSONB)").await;
    ok(&db, &mut s, "INSERT INTO dj VALUES (1, '{\"a\":1}'), (2, '{\"a\":1.0}'), (3, '{\"a\":2}'), (4, '[]'), (5, '{\"a\":1}'), (6, NULL)").await;
    assert_eq!(read(&db, &mut s, "SELECT count(DISTINCT j) FROM dj").await, "3");
}

/// `CREATE TABLE … (LIKE t)` made an enum's column `text`: any label was
/// taken, and the rows came in the order of the letters.
#[tokio::test(flavor = "multi_thread")]
async fn a_table_like_another_keeps_its_enum_columns() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy')").await;
    ok(&db, &mut s, "CREATE DOMAIN small AS INT CHECK (VALUE < 10)").await;
    ok(&db, &mut s, "CREATE TABLE src (id INT, m mood, ms mood[], n small)").await;
    // The last is a copy of a copy.
    for (table, made) in [
        ("plain", "(LIKE src)"),
        ("whole", "(LIKE src INCLUDING ALL)"),
        ("cols", "(LIKE src) USING columnar"),
        ("only", "(LIKE src) USING column_only"),
        ("again", "(LIKE whole)"),
        ("thrice", "(LIKE again INCLUDING ALL)"),
    ] {
        ok(&db, &mut s, &format!("CREATE TABLE {table} {made}")).await;
        ok(&db, &mut s, &format!("INSERT INTO {table} VALUES (1, 'happy', NULL, 3), (2, 'sad', '{{ok,sad}}', 3), (3, 'ok', '{{}}', NULL)")).await;
        for moved in [false, true] {
            if moved && table != "only" {
                continue;
            }
            if moved {
                declared_partition_statements::analytics::move_waiting(&db, table).await.map_err(|e| e.1.clone()).unwrap();
            }
            assert_eq!(read(&db, &mut s, &format!("SELECT id, m FROM {table} ORDER BY m")).await, "2|sad;3|ok;1|happy", "{table}");
            for (row, code) in [("(4, 'angry', NULL, 3)", "C22P02"), ("(4, 'ok', '{angry}', 3)", "C22P02"), ("(4, 'ok', NULL, 11)", "C23514")] {
                let refused = super::owner_tests::send(&db, &mut s, &format!("INSERT INTO {table} VALUES {row}")).await;
                assert!(refused.as_ref().is_err_and(|e| e.contains(code)), "{table} {row}: {refused:?}");
            }
        }
        let types = "SELECT format_type(atttypid, atttypmod) FROM pg_attribute WHERE attrelid";
        let types = read(&db, &mut s, &format!("{types} = '{table}'::regclass AND attnum > 0 ORDER BY attnum")).await;
        assert_eq!(types, "integer;mood;mood[];small", "{table}");
    }
}
