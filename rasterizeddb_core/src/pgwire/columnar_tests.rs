//! Columnar and column-only tables against a row table of the same rows:
//! whatever is asked, the three answer alike. And what is a column-only
//! table's own: what it refuses, a load seen when it commits, rows deleted
//! all at once, a table made one by `SET ACCESS METHOD`, key reads by index
//! or by row groups, long text by symbols, groups finished per row group.

use super::correlated_subquery_tests::pg_rows;
use super::owner_tests::{Session, ok, send, session};
use super::*;

type Rows = Vec<Vec<Option<String>>>;

const COLUMNS: &str = "id BIGINT NOT NULL, k BIGINT NOT NULL, grp INT NOT NULL, price NUMERIC(12,2) NOT NULL, qty INT NOT NULL, \
                       d DATE NOT NULL, flag CHARACTER(1) NOT NULL, name VARCHAR(40) NOT NULL, note TEXT, f DOUBLE PRECISION NOT NULL";

fn note(i: i64) -> String {
    const WORDS: [&str; 8] = ["carefully", "final", "deposits", "sleep", "quickly", "above the", "furiously", "ironic"];
    match i % 11 {
        0 => "NULL".to_string(),
        1 => "''".to_string(),
        2 => "'süß — 日本語 text'".to_string(),
        _ => {
            let mut s = String::new();
            let mut x = i.wrapping_mul(2654435761) as u64;
            for _ in 0..(i % 9 + 1) {
                s.push_str(WORDS[(x % 8) as usize]);
                s.push(' ');
                x = x / 8 + i as u64;
            }
            format!("'{s}requests {i}'")
        }
    }
}

fn row(i: i64, per_key: i64) -> String {
    format!(
        "({i}, {}, {}, {}.{:02}, {}, DATE '{}-{:02}-{:02}', '{}', 'name {}', {}, {}.5)",
        i / per_key,
        i % 17,
        (i * 37) % 9000,
        i % 100,
        i % 50 - 3,
        2024 + (i % 700) / 336,
        (i % 700) / 28 % 12 + 1,
        (i % 700) % 28 + 1,
        ["A", "N", "R"][(i % 3) as usize],
        i % 211,
        note(i),
        i % 1000,
    )
}

/// A row table `name` of `rows` rows, `per_key` of them to each `k`.
async fn fill(db: &Arc<Database>, s: &mut Session, name: &str, rows: i64, per_key: i64) {
    ok(db, s, &format!("CREATE TABLE {name} ({COLUMNS})")).await;
    let mut from = 0;
    while from < rows {
        let to = (from + 2000).min(rows);
        let values: Vec<String> = (from..to).map(|i| row(i, per_key)).collect();
        ok(db, s, &format!("INSERT INTO {name} VALUES {}", values.join(", "))).await;
        from = to;
    }
}

async fn copy_of(db: &Arc<Database>, s: &mut Session, name: &str, of: &str, using: &str) {
    ok(db, s, &format!("CREATE TABLE {name} ({COLUMNS}) USING {using}")).await;
    ok(db, s, &format!("INSERT INTO {name} SELECT * FROM {of} ORDER BY id")).await;
}

async fn failed(db: &Arc<Database>, s: &mut Session, sql: &str) -> String {
    send(db, s, sql).await.expect_err(sql)
}

async fn one(db: &Arc<Database>, s: &mut Session, sql: &str) -> String {
    pg_rows(db, s, sql).await[0][0].clone().unwrap_or_default()
}

const QUERIES: &[&str] = &[
    "SELECT count(*), sum(price), min(d), max(d), min(name), max(note), count(note), sum(qty), min(f), max(f) FROM {t}",
    "SELECT flag, grp, count(*), sum(price), avg(qty), min(price), max(price) FROM {t} WHERE d <= DATE '2025-06-01' GROUP BY flag, grp ORDER BY flag, grp",
    "SELECT grp, count(DISTINCT k), count(DISTINCT name) FROM {t} GROUP BY grp ORDER BY grp",
    "SELECT id, price, note FROM {t} WHERE price > 8500 AND qty < 5 ORDER BY id LIMIT 40",
    "SELECT id, name, note FROM {t} WHERE note LIKE '%final%requests%' ORDER BY id LIMIT 25",
    "SELECT count(*) FROM {t} WHERE note IS NULL",
    "SELECT count(*) FROM {t} WHERE note = ''",
    "SELECT count(*), min(id) FROM {t} WHERE note LIKE 'süß%'",
    "SELECT k, sum(qty), count(*) FROM {t} GROUP BY k HAVING sum(qty) > 100 ORDER BY k LIMIT 60",
    "SELECT count(*) FROM (SELECT k FROM {t} GROUP BY k HAVING count(*) > 1) x",
    "SELECT a.grp, count(*), sum(b.price) FROM {t} a JOIN {t} b ON a.id = b.k WHERE a.flag = 'A' GROUP BY a.grp ORDER BY a.grp",
    "SELECT count(*) FROM {t} a WHERE EXISTS (SELECT 1 FROM {t} b WHERE b.k = a.id AND b.qty > 40)",
    "SELECT count(*) FROM {t} WHERE k IN (SELECT k FROM {t} GROUP BY k HAVING sum(qty) > 200)",
    "SELECT sum(price) FROM {t} a WHERE qty < (SELECT 0.5 * avg(qty) FROM {t} b WHERE b.grp = a.grp) AND flag = 'R'",
    "SELECT d, count(*) FROM {t} WHERE d BETWEEN DATE '2024-03-01' AND DATE '2024-03-20' GROUP BY d ORDER BY d",
    "SELECT DISTINCT flag, grp % 3 FROM {t} ORDER BY 1, 2",
    "SELECT id, price FROM {t} ORDER BY price DESC, id LIMIT 15 OFFSET 5",
    "SELECT name, count(*) AS n FROM {t} GROUP BY name ORDER BY n DESC, name LIMIT 12",
    "SELECT grp, sum(CASE WHEN flag = 'A' THEN price ELSE 0 END), count(*) FILTER (WHERE qty > 10) FROM {t} GROUP BY grp ORDER BY grp",
    "SELECT id FROM {t} WHERE id = 4243",
    "SELECT count(*), sum(qty) FROM {t} WHERE id IN (5, 77, 4243, 99999999)",
    "SELECT count(*) FROM {t} WHERE flag <> 'A' AND (grp = 3 OR grp = 11) AND price BETWEEN 100 AND 5000",
];

async fn alike(db: &Arc<Database>, s: &mut Session, row_table: &str, others: &[&str], queries: &[&str]) {
    for q in queries {
        let want: Rows = pg_rows(db, s, &q.replace("{t}", row_table)).await;
        assert!(!want.is_empty(), "{q}: no rows to compare");
        for t in others {
            let got = pg_rows(db, s, &q.replace("{t}", t)).await;
            assert_eq!(got, want, "{t}: {q}");
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn columnar_and_column_only_tables_answer_as_a_row_table() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    fill(&db, &mut s, "cr", 20_000, 3).await;
    copy_of(&db, &mut s, "cc", "cr", "columnar").await;
    copy_of(&db, &mut s, "co", "cr", "column_only").await;
    alike(&db, &mut s, "cr", &["cc", "co"], QUERIES).await;
    // Rows written one at a time after the load are read with the others.
    for t in ["cr", "cc", "co"] {
        ok(&db, &mut s, &format!("INSERT INTO {t} VALUES {}, {}", row(30_001, 3), row(30_002, 3))).await;
    }
    alike(&db, &mut s, "cr", &["cc", "co"], QUERIES).await;
    // A columnar table takes what a row table does.
    for t in ["cr", "cc"] {
        ok(&db, &mut s, &format!("UPDATE {t} SET price = price + 1, note = 'changed' WHERE grp = 5")).await;
        ok(&db, &mut s, &format!("DELETE FROM {t} WHERE grp = 6")).await;
    }
    alike(&db, &mut s, "cr", &["cc"], QUERIES).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_column_only_table_refuses_what_changes_a_row() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    fill(&db, &mut s, "rr", 6_000, 3).await;
    copy_of(&db, &mut s, "ro", "rr", "column_only").await;
    for sql in [
        "UPDATE ro SET qty = 1 WHERE id = 5",
        "DELETE FROM ro WHERE id = 5",
        "CREATE INDEX ro_k ON ro (k)",
        "ALTER TABLE ro ADD COLUMN z INT",
        "ALTER TABLE ro SET ACCESS METHOD heap",
        "CREATE TABLE ro_bad (id BIGINT PRIMARY KEY) USING column_only",
        "CREATE TABLE ro_bad (id BIGINT UNIQUE) USING column_only",
    ] {
        let e = failed(&db, &mut s, sql).await;
        assert!(e.contains("0A000") || e.contains("not supported"), "{sql}: {e}");
    }
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM ro").await, "6000");
    // A load undone leaves nothing.
    ok(&db, &mut s, "BEGIN").await;
    ok(&db, &mut s, "INSERT INTO ro SELECT * FROM rr WHERE id < 3000").await;
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM ro").await, "9000");
    ok(&db, &mut s, "ROLLBACK").await;
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM ro").await, "6000");
    // Every row deleted, and the delete undone.
    ok(&db, &mut s, "BEGIN").await;
    ok(&db, &mut s, "DELETE FROM ro").await;
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM ro").await, "0");
    ok(&db, &mut s, "ROLLBACK").await;
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM ro").await, "6000");
    alike(&db, &mut s, "rr", &["ro"], &QUERIES[..6]).await;
    ok(&db, &mut s, "DELETE FROM ro").await;
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM ro").await, "0");
    // And loaded again.
    ok(&db, &mut s, "INSERT INTO ro SELECT * FROM rr").await;
    alike(&db, &mut s, "rr", &["ro"], &QUERIES[..6]).await;
    ok(&db, &mut s, "TRUNCATE ro").await;
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM ro").await, "0");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_load_is_seen_when_it_commits() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut a = session(&db);
    let mut b = session(&db);
    fill(&db, &mut a, "lr", 5_000, 3).await;
    ok(&db, &mut a, &format!("CREATE TABLE lo ({COLUMNS}) USING column_only")).await;
    ok(&db, &mut a, "BEGIN").await;
    ok(&db, &mut a, "INSERT INTO lo SELECT * FROM lr").await;
    assert_eq!(one(&db, &mut a, "SELECT count(*) FROM lo").await, "5000");
    assert_eq!(one(&db, &mut b, "SELECT count(*) FROM lo").await, "0");
    ok(&db, &mut a, "COMMIT").await;
    assert_eq!(one(&db, &mut b, "SELECT count(*) FROM lo").await, "5000");
    // A reader that began before a delete of every row keeps its rows.
    ok(&db, &mut b, "BEGIN ISOLATION LEVEL REPEATABLE READ").await;
    assert_eq!(one(&db, &mut b, "SELECT count(*) FROM lo").await, "5000");
    ok(&db, &mut a, "DELETE FROM lo").await;
    assert_eq!(one(&db, &mut a, "SELECT count(*) FROM lo").await, "0");
    assert_eq!(one(&db, &mut b, "SELECT count(*), sum(qty) FROM lo").await, "5000");
    ok(&db, &mut b, "COMMIT").await;
    assert_eq!(one(&db, &mut b, "SELECT count(*) FROM lo").await, "0");
}

#[tokio::test(flavor = "multi_thread")]
async fn set_access_method_column_only_keeps_every_row() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    fill(&db, &mut s, "sr", 9_000, 3).await;
    for (t, using) in [("sh", "heap"), ("sc", "columnar")] {
        copy_of(&db, &mut s, t, "sr", using).await;
    }
    for t in ["sr", "sh", "sc"] {
        ok(&db, &mut s, &format!("UPDATE {t} SET qty = qty + 2 WHERE grp = 4")).await;
        ok(&db, &mut s, &format!("DELETE FROM {t} WHERE grp = 9")).await;
    }
    for t in ["sh", "sc"] {
        ok(&db, &mut s, &format!("ALTER TABLE {t} SET ACCESS METHOD column_only")).await;
        assert_eq!(one(&db, &mut s, &format!("SELECT a.amname FROM pg_class c JOIN pg_am a ON a.oid = c.relam WHERE c.relname = '{t}'")).await, "column_only");
    }
    alike(&db, &mut s, "sr", &["sh", "sc"], QUERIES).await;
    let e = failed(&db, &mut s, "UPDATE sh SET qty = 0").await;
    assert!(e.contains("0A000"), "{e}");
    // A table with a key keeps its access method.
    ok(&db, &mut s, "CREATE TABLE sk (id BIGINT PRIMARY KEY, v INT)").await;
    let e = failed(&db, &mut s, "ALTER TABLE sk SET ACCESS METHOD column_only").await;
    assert!(e.contains("0A000"), "{e}");
    ok(&db, &mut s, "INSERT INTO sk VALUES (1, 1)").await;
    ok(&db, &mut s, "UPDATE sk SET v = 2 WHERE id = 1").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn key_reads_answer_alike_by_index_and_by_row_groups() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    fill(&db, &mut s, "kr", 12_000, 3).await;
    ok(&db, &mut s, &format!("CREATE TABLE kc ({}) USING columnar", COLUMNS.replace("id BIGINT NOT NULL", "id BIGINT PRIMARY KEY"))).await;
    ok(&db, &mut s, "INSERT INTO kc SELECT * FROM kr ORDER BY id").await;
    ok(&db, &mut s, "CREATE INDEX kc_k ON kc (k)").await;
    ok(&db, &mut s, "CREATE INDEX kc_flag ON kc (flag)").await;
    let queries = [
        "SELECT * FROM {t} WHERE id = 7001",
        "SELECT id, price, note FROM {t} WHERE id IN (3, 5, 11999, 777777) ORDER BY id",
        "SELECT count(*), sum(price) FROM {t} WHERE id = 42 AND flag <> 'Z'",
        "SELECT id, qty FROM {t} WHERE k = 1500 ORDER BY id",
        "SELECT count(*) FROM {t} WHERE k IN (1, 2, 3999) AND qty > 0",
        "SELECT count(*), sum(qty) FROM {t} WHERE flag = 'A'",
        "SELECT count(*) FROM {t} WHERE id = -1",
    ];
    for on in [true, false, true] {
        crate::core::columnar::exec::set_by_key(on);
        alike(&db, &mut s, "kr", &["kc"], &queries).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn long_text_comes_back_from_symbols() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    fill(&db, &mut s, "tr", 8_000, 3).await;
    copy_of(&db, &mut s, "tx", "tr", "column_only").await;
    let all = "SELECT id, note, name FROM {t} ORDER BY id";
    alike(&db, &mut s, "tr", &["tx"], &[all, "SELECT count(*), min(note), max(note) FROM {t} WHERE note LIKE '%sleep%'"]).await;
    let shown = pg_rows(&db, &mut s, "SELECT encodings FROM pg_rdb_columnar_columns WHERE table_name = 'tx' AND column_name = 'note'").await;
    assert!(shown.iter().any(|r| r[0].as_deref().is_some_and(|e| e.contains("symbols"))), "{shown:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn groups_by_a_stored_order_key_finish_per_row_group() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    // Three row groups and a part, seven rows to a key: keys are split
    // between row groups.
    fill(&db, &mut s, "gr", 400_000, 7).await;
    copy_of(&db, &mut s, "go", "gr", "column_only").await;
    copy_of(&db, &mut s, "gc", "gr", "columnar").await;
    let queries = [
        "SELECT k, sum(qty), count(*), min(price), max(d) FROM {t} GROUP BY k HAVING sum(qty) > 280 ORDER BY k",
        "SELECT count(*), sum(n), min(n), max(n) FROM (SELECT k, count(*) AS n FROM {t} GROUP BY k) x",
        "SELECT count(*) FROM (SELECT k FROM {t} WHERE flag = 'A' GROUP BY k HAVING count(*) = 3) x",
        "SELECT count(*), sum(price) FROM {t} WHERE k IN (SELECT k FROM {t} GROUP BY k HAVING sum(qty) > 290)",
        "SELECT d, count(*) FROM {t} GROUP BY d ORDER BY d LIMIT 30",
    ];
    alike(&db, &mut s, "gr", &["go", "gc"], &queries).await;
}
