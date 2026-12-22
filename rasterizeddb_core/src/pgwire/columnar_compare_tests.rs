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
