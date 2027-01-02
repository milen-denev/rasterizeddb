//! Columnar and column-only tables against a row table of the same rows:
//! whatever is asked, the three answer alike. And what is a column-only
//! table's own: what it refuses, a load seen when it commits, rows deleted
//! all at once, a table made one by `SET ACCESS METHOD`, key reads by index
//! or by row groups, long text by symbols, groups finished per row group, a
//! nullable column added, `uuid` and `inet` columns, an analytics table
//! partitioned by tenant under time, rows carried as a `.crdb` file, and a
//! settling table's rows moved to its settled side, a file's rows reported to
//! a change stream and to a replica, and a row found by a text or uuid id.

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

/// Long texts an expression makes are charged as they are made: those only
/// measured pass a budget a part at a time, and those kept go to files or are
/// refused, with the session going on.
#[tokio::test(flavor = "multi_thread")]
async fn long_texts_are_made_in_parts_and_charged() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE few (id BIGINT NOT NULL, pad TEXT NOT NULL) USING columnar").await;
    let values: Vec<String> = (0..1000).map(|i| format!("({i}, 'x')")).collect();
    ok(&db, &mut s, &format!("INSERT INTO few (id, pad) VALUES {}", values.join(", "))).await;
    ok(&db, &mut s, "SET statement_memory = '64MB'").await;
    // 300 MB in all.
    assert_eq!(one(&db, &mut s, "SELECT sum(length(repeat(pad, 300000))) FROM few").await, "300000000");
    // 100 MB, of which the longest so far is kept.
    assert_eq!(one(&db, &mut s, "SELECT length(max(repeat(pad, 100000) || id::text)) FROM few").await, "100003");
    // An answer of 300 MB is written to a file and sent from there.
    assert_eq!(send(&db, &mut s, "SELECT id, repeat(pad, 300000) FROM few").await, Ok(1000));
    // What sorts or groups by them holds them.
    for sql in [
        "SELECT id FROM few ORDER BY repeat(pad, 300000) || id::text",
        "SELECT count(*) FROM (SELECT repeat(pad, 300000) || id::text AS p FROM few GROUP BY 1) q",
    ] {
        let err = failed(&db, &mut s, sql).await;
        assert!(err.contains("53200"), "{sql}: {err}");
    }
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM few").await, "1000");
}

pub(super) async fn one(db: &Arc<Database>, s: &mut Session, sql: &str) -> String {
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
async fn a_column_only_table_refuses_what_finds_a_row_by_its_place() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    fill(&db, &mut s, "rr", 6_000, 3).await;
    copy_of(&db, &mut s, "ro", "rr", "column_only").await;
    for sql in [
        "CREATE INDEX ro_k ON ro (k)",
        "CREATE UNIQUE INDEX ro_u ON ro (id) WHERE id > 5",
    ] {
        let e = failed(&db, &mut s, sql).await;
        assert!(e.contains("0A000") || e.contains("not supported"), "{sql}: {e}");
    }
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM ro").await, "6000");
    // A key is found by its values, one that a foreign key names too.
    ok(&db, &mut s, "CREATE TABLE ro_up (id BIGINT PRIMARY KEY, up BIGINT REFERENCES ro_up (id)) USING column_only").await;
    ok(&db, &mut s, "INSERT INTO ro_up VALUES (1, NULL), (2, 1)").await;
    for (sql, code) in [("INSERT INTO ro_up VALUES (3, 9)", "23503"), ("DELETE FROM ro_up WHERE id = 1", "23503"), ("INSERT INTO ro_up VALUES (2, 1)", "23505")] {
        let e = failed(&db, &mut s, sql).await;
        assert!(e.contains(code), "{sql}: {e}");
    }
    // Without a key no row is in conflict with another, as in PostgreSQL.
    let again = "INSERT INTO ro SELECT * FROM rr WHERE id = 5 ON CONFLICT DO NOTHING";
    ok(&db, &mut s, "BEGIN").await;
    ok(&db, &mut s, again).await;
    ok(&db, &mut s, again).await;
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM ro WHERE id = 5").await, "3");
    ok(&db, &mut s, "ROLLBACK").await;
    let e = failed(&db, &mut s, "INSERT INTO ro SELECT * FROM rr WHERE id = 5 ON CONFLICT (id) DO NOTHING").await;
    assert!(e.contains("42P10"), "{e}");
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
    let e = failed(&db, &mut s, "CREATE INDEX sh_k ON sh (k)").await;
    assert!(e.contains("0A000"), "{e}");
    let sql = |t: &str| format!("UPDATE {t} SET qty = qty + 1, note = NULL, price = price / 2 WHERE grp = 4 AND id % 3 = 0");
    let want = tag(&db, &mut s, &sql("sr")).await.unwrap();
    for t in ["sh", "sc"] {
        assert_eq!(tag(&db, &mut s, &sql(t)).await.as_ref(), Ok(&want), "{t}");
    }
    alike(&db, &mut s, "sr", &["sh", "sc"], &QUERIES[..8]).await;
    // A table with a key keeps the key.
    ok(&db, &mut s, "CREATE TABLE sk (id BIGINT PRIMARY KEY, v INT)").await;
    ok(&db, &mut s, "INSERT INTO sk VALUES (1, 1), (2, 2)").await;
    ok(&db, &mut s, "ALTER TABLE sk SET ACCESS METHOD column_only").await;
    assert_eq!(one(&db, &mut s, &AM.replace("{t}", "sk")).await, "column_only");
    let e = failed(&db, &mut s, "INSERT INTO sk VALUES (1, 3)").await;
    assert!(e.contains("23505"), "{e}");
    ok(&db, &mut s, "UPDATE sk SET v = 5 WHERE id = 1").await;
    assert_eq!(one(&db, &mut s, "SELECT string_agg(id || ':' || v, ',' ORDER BY id) FROM sk").await, "1:5,2:2");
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

const AM: &str = "SELECT a.amname FROM pg_class c JOIN pg_am a ON a.oid = c.relam WHERE c.relname = '{t}'";

#[tokio::test(flavor = "multi_thread")]
async fn a_column_only_table_takes_a_nullable_column() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    fill(&db, &mut s, "ar", 9_000, 3).await;
    copy_of(&db, &mut s, "ao", "ar", "column_only").await;
    // Rows that wait in the row files are there when the column comes.
    for t in ["ar", "ao"] {
        ok(&db, &mut s, &format!("INSERT INTO {t} VALUES {}", row(9_500, 3))).await;
        ok(&db, &mut s, &format!("ALTER TABLE {t} ADD COLUMN z BIGINT")).await;
        ok(&db, &mut s, &format!("ALTER TABLE {t} ADD COLUMN w TEXT")).await;
    }
    assert_eq!(one(&db, &mut s, &AM.replace("{t}", "ao")).await, "column_only");
    // A key that is added holds the rows there are, and goes again.
    ok(&db, &mut s, "ALTER TABLE ao ADD CONSTRAINT ao_u UNIQUE (id)").await;
    let e = failed(&db, &mut s, &format!("INSERT INTO ao (id, k, grp, price, qty, d, flag, name, note, f) VALUES {}", row(9_500, 3))).await;
    assert!(e.contains("23505"), "{e}");
    ok(&db, &mut s, "ALTER TABLE ao DROP CONSTRAINT ao_u").await;
    for t in ["ar", "ao"] {
        ok(&db, &mut s, &format!("UPDATE {t} SET z = 1 WHERE id = 5")).await;
    }
    alike(&db, &mut s, "ar", &["ao"], &["SELECT count(*), count(z), count(w), sum(id) FROM {t}"]).await;
    for t in ["ar", "ao"] {
        ok(&db, &mut s, &format!("INSERT INTO {t} SELECT id + 100000, k, grp, price, qty, d, flag, name, note, f, id * 2, 'w' || id FROM ar WHERE id BETWEEN 0 AND 3999")).await;
        ok(&db, &mut s, &format!("INSERT INTO {t} (id, k, grp, price, qty, d, flag, name, f, z) VALUES (-1, 0, 0, 1, 1, DATE '2025-01-01', 'A', 'n', 1.5, 7)")).await;
    }
    alike(
        &db,
        &mut s,
        "ar",
        &["ao"],
        &[
            "SELECT count(*), count(z), count(w), sum(z), min(w), max(w), sum(id) FROM {t}",
            "SELECT count(*) FROM {t} WHERE z IS NULL",
            "SELECT id, z, w FROM {t} WHERE z > 7000 ORDER BY id",
            "SELECT grp, count(z), sum(z) FROM {t} GROUP BY grp ORDER BY grp",
        ],
    )
    .await;
    alike(&db, &mut s, "ar", &["ao"], &QUERIES[..6]).await;
    // A columnar table rewritten for a column with a default is one still.
    ok(&db, &mut s, &format!("CREATE TABLE ac ({COLUMNS}, z BIGINT, w TEXT) USING columnar")).await;
    ok(&db, &mut s, "INSERT INTO ac SELECT * FROM ar ORDER BY id").await;
    for t in ["ar", "ac"] {
        ok(&db, &mut s, &format!("ALTER TABLE {t} ADD COLUMN n BIGINT NOT NULL DEFAULT 5")).await;
        ok(&db, &mut s, &format!("UPDATE {t} SET n = 6 WHERE grp = 2")).await;
    }
    assert_eq!(one(&db, &mut s, &AM.replace("{t}", "ac")).await, "columnar");
    alike(&db, &mut s, "ar", &["ac"], &["SELECT count(*), sum(n), count(z), sum(id) FROM {t}", "SELECT grp, sum(n) FROM {t} GROUP BY grp ORDER BY grp"]).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn uuid_and_inet_columns_answer_as_a_row_table() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    let columns = "id BIGINT NOT NULL, dev UUID, ip INET, net CIDR, mac MACADDR, empty UUID, mac8 MACADDR8";
    let rows = "SELECT i, CASE WHEN i % 7 = 0 THEN NULL ELSE ('00000000-0000-4000-8000-' || lpad((i % 300)::text, 12, '0'))::uuid END, \
                ('10.' || (i % 3) || '.' || (i % 250) || '.' || (i % 199))::inet, ('10.' || (i % 5) || '.0.0/16')::cidr, \
                ('08:00:2b:01:02:' || lpad((i % 90)::text, 2, '0'))::macaddr, NULL, \
                ('08:00:2b:01:02:03:04:' || lpad((i % 70)::text, 2, '0'))::macaddr8 FROM generate_series(1, 20000) i";
    for (t, using) in [("ur", ""), ("uc", " USING columnar"), ("uo", " USING column_only")] {
        ok(&db, &mut s, &format!("CREATE TABLE {t} ({columns}){using}")).await;
        ok(&db, &mut s, &format!("INSERT INTO {t} {rows}")).await;
    }
    alike(
        &db,
        &mut s,
        "ur",
        &["uc", "uo"],
        &[
            "SELECT count(*), count(dev), count(DISTINCT dev), count(DISTINCT ip), min(dev), max(dev), min(ip), max(ip), count(empty) FROM {t}",
            "SELECT dev, count(*) FROM {t} GROUP BY dev ORDER BY dev NULLS FIRST LIMIT 20",
            "SELECT count(*) FROM {t} WHERE dev = '00000000-0000-4000-8000-000000000017'",
            "SELECT count(*) FROM {t} WHERE dev <> '00000000-0000-4000-8000-000000000017'::uuid",
            "SELECT count(*) FROM {t} WHERE dev IN ('00000000-0000-4000-8000-000000000001', '00000000-0000-4000-8000-000000000002')",
            "SELECT count(*) FROM {t} WHERE dev IS NULL",
            "SELECT count(*) FROM {t} WHERE ip < '10.1.0.0' AND dev > '00000000-0000-4000-8000-000000000100'",
            "SELECT net, count(*), min(mac), max(mac) FROM {t} GROUP BY net ORDER BY net",
            "SELECT id, dev, ip, net, mac, empty FROM {t} WHERE id BETWEEN 100 AND 110 ORDER BY id",
            "SELECT DISTINCT ip FROM {t} WHERE id < 300 ORDER BY ip DESC LIMIT 7",
            "SELECT dev::text, count(*) FROM {t} WHERE id < 2000 GROUP BY 1 ORDER BY 1 NULLS LAST LIMIT 5",
            "SELECT a.id, b.id FROM {t} a JOIN {t} b ON a.dev = b.dev WHERE a.id < 30 AND b.id BETWEEN 300 AND 330 ORDER BY 1, 2",
            // A subquery's one value of these types, as a constant.
            "SELECT count(*) FROM {t} WHERE dev = (SELECT dev FROM {t} WHERE id = 8 LIMIT 1)",
            "SELECT count(*) FROM {t} WHERE dev = (SELECT dev FROM {t} WHERE id = 7)",
            "SELECT count(*) FROM {t} WHERE dev = (SELECT dev FROM {t} WHERE id = -1)",
            "SELECT count(*) FROM {t} WHERE ip = (SELECT ip FROM {t} WHERE id = 8) AND net = (SELECT net FROM {t} WHERE id = 8)",
            "SELECT count(*) FROM {t} WHERE mac >= (SELECT max(mac) FROM {t}) OR mac8 = (SELECT mac8 FROM {t} WHERE id = 9)",
            "SELECT (SELECT min(dev) FROM {t}), (SELECT max(ip) FROM {t}), (SELECT min(mac8) FROM {t}), (SELECT empty FROM {t} WHERE id = 3)",
            "SELECT mac8, count(*) FROM {t} WHERE mac8 < '08:00:2b:01:02:03:04:05' GROUP BY mac8 ORDER BY mac8",
        ],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_analytics_table_by_tenant_under_month_answers_as_a_row_table() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for sql in [
        "CREATE ANALYTICS TABLE bad (ts TIMESTAMPTZ NOT NULL, t INT) WITH (partitions = 4)",
        "CREATE ANALYTICS TABLE bad (ts TIMESTAMPTZ NOT NULL, t INT) WITH (partition_by = 't', partitions = 1)",
        "CREATE ANALYTICS TABLE bad (ts TIMESTAMPTZ NOT NULL, t INT) WITH (partition_by = 't', partitions = 257)",
        "CREATE ANALYTICS TABLE bad (ts TIMESTAMPTZ NOT NULL, t INT) WITH (partition_by = 'ts')",
        "CREATE ANALYTICS TABLE bad (ts TIMESTAMPTZ NOT NULL, t DOUBLE PRECISION) WITH (partition_by = 't')",
        "CREATE ANALYTICS TABLE bad (ts TIMESTAMPTZ NOT NULL, t INT) WITH (partition_by = 'nope')",
    ] {
        failed(&db, &mut s, sql).await;
    }
    let columns = "ts TIMESTAMPTZ NOT NULL, tenant_id BIGINT, kind TEXT, v BIGINT";
    ok(&db, &mut s, &format!("CREATE ANALYTICS TABLE te ({columns}) WITH (partition_by = 'tenant_id', partitions = 4, partition_interval = '1 month')")).await;
    ok(&db, &mut s, &format!("CREATE TABLE tr ({columns})")).await;
    assert!(failed(&db, &mut s, "ALTER TABLE te SET (partitions = 8)").await.contains("partitions"));
    let rows = "SELECT TIMESTAMPTZ '2026-01-01 00:00:00+00' + (i * 400 || ' seconds')::interval, CASE WHEN i % 13 = 0 THEN NULL ELSE i % 9 END, \
                'k' || (i % 4), i FROM generate_series(1, 30000) i";
    for t in ["te", "tr"] {
        ok(&db, &mut s, &format!("INSERT INTO {t} {rows}")).await;
    }
    let queries = [
        "SELECT count(*), sum(v), min(ts), max(ts), count(tenant_id) FROM {t}",
        "SELECT tenant_id, count(*), sum(v) FROM {t} GROUP BY tenant_id ORDER BY tenant_id NULLS FIRST",
        "SELECT count(*), sum(v) FROM {t} WHERE tenant_id = 3",
        "SELECT count(*), sum(v) FROM {t} WHERE tenant_id = 3 AND ts >= '2026-02-01' AND ts < '2026-03-01'",
        "SELECT count(*), sum(v) FROM {t} WHERE tenant_id IN (1, 5) AND ts < '2026-02-10'",
        "SELECT count(*), sum(v) FROM {t} WHERE tenant_id IS NULL",
        "SELECT count(*), sum(v) FROM {t} WHERE tenant_id > 6",
        "SELECT kind, count(*) FROM {t} WHERE ts >= '2026-03-01' GROUP BY kind ORDER BY kind",
        "SELECT ts, tenant_id, kind, v FROM {t} WHERE v BETWEEN 5000 AND 5010 ORDER BY v",
    ];
    alike(&db, &mut s, "tr", &["te"], &queries).await;
    // A tenant's rows are in one bucket, and every bucket has some.
    assert_eq!(one(&db, &mut s, "SELECT count(DISTINCT __rdb_bucket(tenant_id, 4)) FROM tr WHERE tenant_id = 3").await, "1");
    assert_eq!(one(&db, &mut s, "SELECT count(DISTINCT __rdb_bucket(tenant_id, 4)) FROM tr").await, "4");
    // Rows that change tenant or month move; rows deleted are gone.
    for t in ["te", "tr"] {
        ok(&db, &mut s, &format!("UPDATE {t} SET tenant_id = 8 WHERE tenant_id = 2 AND v % 2 = 0")).await;
        ok(&db, &mut s, &format!("UPDATE {t} SET ts = ts + INTERVAL '40 days' WHERE v < 500")).await;
        ok(&db, &mut s, &format!("DELETE FROM {t} WHERE tenant_id = 4 AND ts < '2026-02-01'")).await;
    }
    alike(&db, &mut s, "tr", &["te"], &queries).await;
}

/// The pieces of `from`, with `change` done to one of them, as table `to`.
async fn pieces_changed(db: &Arc<Database>, s: &mut Session, from: &str, to: &str, change: impl Fn(&mut String)) {
    let pieces = pg_rows(db, s, &format!("SELECT seq, piece FROM {from} ORDER BY seq")).await;
    ok(db, s, &format!("CREATE TABLE {to} (seq INTEGER PRIMARY KEY, piece BYTEA NOT NULL)")).await;
    let middle = pieces.len() / 2;
    for (i, row) in pieces.into_iter().enumerate() {
        let mut piece = row[1].clone().expect("a piece");
        if i == middle {
            change(&mut piece);
        }
        ok(db, s, &format!("INSERT INTO {to} VALUES ({}, '{piece}')", row[0].as_deref().expect("a seq"))).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_file_carries_rows_between_tables() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    fill(&db, &mut s, "fr", 12_000, 3).await;
    copy_of(&db, &mut s, "fo", "fr", "column_only").await;
    ok(&db, &mut s, &format!("INSERT INTO fo VALUES {}", row(12_001, 3))).await;
    ok(&db, &mut s, &format!("INSERT INTO fr VALUES {}", row(12_001, 3))).await;
    ok(&db, &mut s, "EXPORT CRDB FROM fo INTO fp META 'c0ffee' FILE ID '000102030405060708090a0b0c0d0e0f'").await;
    alike(&db, &mut s, "fr", &["fo"], &QUERIES[..4]).await;
    // Into a column-only table of the same columns: the groups as they are.
    ok(&db, &mut s, &format!("CREATE TABLE fi ({COLUMNS}) USING column_only")).await;
    ok(&db, &mut s, "IMPORT CRDB INTO fi FROM fp").await;
    alike(&db, &mut s, "fr", &["fi"], QUERIES).await;
    // Into a row table with more columns: a default, a NULL, a value set.
    ok(&db, &mut s, &format!("CREATE TABLE fh ({COLUMNS}, extra TEXT, src TEXT DEFAULT 'dflt', tenant BIGINT NOT NULL, at TIMESTAMPTZ)")).await;
    ok(&db, &mut s, "IMPORT CRDB INTO fh FROM fp SET (tenant = 9, at = now())").await;
    alike(&db, &mut s, "fr", &["fh"], QUERIES).await;
    assert_eq!(
        pg_rows(&db, &mut s, "SELECT count(*), min(tenant), max(tenant), count(extra), min(src), max(src), count(at) FROM fh").await[0],
        ["12001", "9", "9", "0", "dflt", "dflt", "12001"].map(|v| Some(v.to_string()))
    );
    // Once per table and file id, and not at all when the block is undone.
    ok(&db, &mut s, &format!("CREATE TABLE f1 ({COLUMNS}) USING column_only")).await;
    ok(&db, &mut s, "BEGIN").await;
    ok(&db, &mut s, "IMPORT CRDB INTO f1 FROM fp ONCE").await;
    ok(&db, &mut s, "ROLLBACK").await;
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM f1").await, "0");
    for _ in 0..3 {
        ok(&db, &mut s, "IMPORT CRDB INTO f1 FROM fp ONCE").await;
    }
    alike(&db, &mut s, "fr", &["f1"], &QUERIES[..4]).await;
    // A file with fewer columns, and one with a column the table lacks.
    ok(&db, &mut s, "CREATE TABLE fn (id BIGINT NOT NULL, grp INT NOT NULL, note TEXT) USING column_only").await;
    ok(&db, &mut s, "INSERT INTO fn SELECT id, grp, note FROM fr").await;
    ok(&db, &mut s, "EXPORT CRDB FROM fn INTO fnp").await;
    ok(&db, &mut s, "CREATE TABLE fw (id BIGINT NOT NULL, k BIGINT, grp INT NOT NULL, note TEXT, later UUID) USING column_only").await;
    ok(&db, &mut s, "IMPORT CRDB INTO fw FROM fnp").await;
    alike(&db, &mut s, "fr", &["fw"], &["SELECT count(*), sum(id), sum(grp), count(note), min(note), max(note) FROM {t}"]).await;
    assert_eq!(one(&db, &mut s, "SELECT count(k) + count(later) FROM fw").await, "0");
    assert!(failed(&db, &mut s, "IMPORT CRDB INTO fn FROM fp").await.contains("is not a column of"));
    assert!(failed(&db, &mut s, "IMPORT CRDB INTO fi FROM fnp").await.contains("NOT NULL"));
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM fn").await, "12001");
    // Out of a row table, through a table made for it.
    ok(&db, &mut s, "EXPORT CRDB FROM fr INTO frp").await;
    ok(&db, &mut s, &format!("CREATE TABLE f2 ({COLUMNS}) USING column_only")).await;
    ok(&db, &mut s, "IMPORT CRDB INTO f2 FROM frp").await;
    alike(&db, &mut s, "fr", &["f2"], QUERIES).await;
    // A damaged file is refused whole.
    pieces_changed(&db, &mut s, "fp", "fbad", |piece| {
        let at = piece.len() / 2;
        let was = piece.as_bytes()[at];
        piece.replace_range(at..at + 1, if was == b'0' { "1" } else { "0" });
    })
    .await;
    pieces_changed(&db, &mut s, "fp", "fcut", |piece| piece.truncate(piece.len() / 4 * 2)).await;
    ok(&db, &mut s, &format!("CREATE TABLE f3 ({COLUMNS}) USING column_only")).await;
    for bad in ["fbad", "fcut"] {
        assert!(failed(&db, &mut s, &format!("IMPORT CRDB INTO f3 FROM {bad}")).await.contains("not a .crdb file"), "{bad}");
    }
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM f3").await, "0");
    // Drained: the rows are in the file and out of the table, or neither.
    ok(&db, &mut s, "BEGIN").await;
    ok(&db, &mut s, "EXPORT CRDB FROM fi INTO fd0 DRAIN").await;
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM fi").await, "0");
    ok(&db, &mut s, "ROLLBACK").await;
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM fi").await, "12001");
    ok(&db, &mut s, "EXPORT CRDB FROM fi INTO fd1 DRAIN").await;
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM fi").await, "0");
    ok(&db, &mut s, "IMPORT CRDB INTO fi FROM fd1").await;
    alike(&db, &mut s, "fr", &["fi"], &QUERIES[..4]).await;
    ok(&db, &mut s, "EXPORT CRDB FROM fh INTO fd2 DRAIN").await;
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM fh").await, "0");
    // Nothing made for a statement outlives it.
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM pg_class WHERE relname LIKE 'crdb_stage_%'").await, "0");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_analytics_table_keeps_its_row_group_size() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    let columns = "ts TIMESTAMPTZ NOT NULL, v BIGINT, k TEXT";
    for bad in ["10", "1000000", "'many'"] {
        failed(&db, &mut s, &format!("CREATE ANALYTICS TABLE bad ({columns}) WITH (row_group_size = {bad})")).await;
    }
    ok(&db, &mut s, &format!("CREATE ANALYTICS TABLE rg ({columns}) WITH (partition_interval = '1 month', row_group_size = 2048, column_only_after = '1 day')")).await;
    ok(&db, &mut s, &format!("CREATE TABLE rr ({columns})")).await;
    for t in ["rg", "rr"] {
        ok(
            &db,
            &mut s,
            &format!("INSERT INTO {t} SELECT TIMESTAMPTZ '2026-01-05 00:00:00+00' + (i || ' seconds')::interval, i, 'k' || (i % 9) FROM generate_series(1, 20000) i"),
        )
        .await;
    }
    alike(&db, &mut s, "rr", &["rg"], &["SELECT count(*), sum(v), min(ts), max(ts), count(DISTINCT k) FROM {t}", "SELECT k, count(*) FROM {t} GROUP BY k ORDER BY k"]).await;
    // 20,000 rows in groups of at most 2,048 are ten groups or more.
    super::declared_partition_statements::analytics::pass_now(&db).await;
    alike(&db, &mut s, "rr", &["rg"], &["SELECT count(*), sum(v), min(ts), max(ts), count(DISTINCT k) FROM {t}"]).await;
    // The pass makes the old partitions column-only, and their rows are
    // moved into row groups behind it: waited for, both read at once (read
    // apart on a slow machine, the rows were counted after the move and the
    // groups before it).
    let figures = "SELECT sum(rows_in_columns) || ' ' || sum(row_groups) FROM pg_rdb_columnar_partitions WHERE table_name = 'rg'";
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    let (rows, groups) = loop {
        let both = one(&db, &mut s, figures).await;
        let (rows, groups) = both.split_once(' ').map(|(r, g)| (r.parse::<i64>().unwrap(), g.parse::<i64>().unwrap())).unwrap();
        // (The last rows wait in the row file until there are enough of them.)
        if rows >= 18_000 && groups >= 9 || std::time::Instant::now() > deadline {
            break (rows, groups);
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    };
    assert!(rows >= 18_000 && groups >= 9, "{rows} rows in {groups} row groups");
    // The catalogue lists the settings; a plain table has none.
    let listed = one(&db, &mut s, "SELECT array_to_string(reloptions, ',') FROM pg_class WHERE relname = 'rg'").await;
    for setting in ["analytics=true", "row_group_size=2048", "column_only_after=1 day"] {
        assert!(listed.contains(setting), "reloptions of rg: {listed}");
    }
    let plain = one(&db, &mut s, "SELECT count(*) FROM pg_class WHERE relname = 'rr' AND reloptions IS NULL").await;
    assert_eq!(plain, "1");
}

/// A database on disk, for what moves a table to a store.
async fn on_disk(name: &str) -> (tempfile::TempDir, Arc<Database>) {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::new_named(&dir.path().to_string_lossy(), false, name).await);
    (dir, db)
}

#[cfg(feature = "s3_backup")]
#[tokio::test(flavor = "multi_thread")]
async fn column_only_tables_and_partitions_live_on_an_s3_store() {
    let s3 = crate::core::backup::fake_s3::start();
    let (dir, db) = on_disk("colstore").await;
    let mut s = session(&db);
    crate::core::storage::sql::execute(
        &format!(
            "STORAGE ADD STORE cold S3 WITH (ENDPOINT = '{}', REGION = 'us-east-1', BUCKET = 'b', PREFIX = 'cold', \
             ADDRESSING = 'path', ACCESS_KEY_ID = 'k', SECRET_ACCESS_KEY = 's')",
            s3.endpoint()
        ),
        &db,
    )
    .await
    .unwrap();
    fill(&db, &mut s, "sr", 9_000, 3).await;
    copy_of(&db, &mut s, "so", "sr", "column_only").await;
    crate::core::storage::sql::execute("STORAGE MOVE TABLE so TO 'kv:cold'", &db).await.unwrap();
    assert!(!s3.keys("b", "cold").is_empty(), "nothing was written to the store");
    alike(&db, &mut s, "sr", &["so"], QUERIES).await;
    // Loads, a file out and a file in, on the store.
    for t in ["sr", "so"] {
        let values: Vec<String> = (9_000..11_000).map(|i| row(i, 3)).collect();
        ok(&db, &mut s, &format!("INSERT INTO {t} VALUES {}", values.join(", "))).await;
    }
    alike(&db, &mut s, "sr", &["so"], QUERIES).await;
    ok(&db, &mut s, "EXPORT CRDB FROM so INTO sp").await;
    ok(&db, &mut s, &format!("CREATE TABLE s2 ({COLUMNS}) USING column_only")).await;
    crate::core::storage::sql::execute("STORAGE MOVE TABLE s2 TO 'kv:cold'", &db).await.unwrap();
    ok(&db, &mut s, "IMPORT CRDB INTO s2 FROM sp").await;
    alike(&db, &mut s, "sr", &["s2"], QUERIES).await;
    // An analytics table's old partitions go there by its job.
    let columns = "ts TIMESTAMPTZ NOT NULL, v BIGINT, k TEXT";
    ok(&db, &mut s, &format!("CREATE ANALYTICS TABLE sa ({columns}) WITH (partition_interval = '1 month', store = 'cold', store_after = '2 months', column_only_after = '1 day')")).await;
    ok(&db, &mut s, &format!("CREATE TABLE sb ({columns})")).await;
    for t in ["sa", "sb"] {
        ok(
            &db,
            &mut s,
            &format!("INSERT INTO {t} SELECT now() - (i % 200 || ' days')::interval - (i || ' seconds')::interval, i, 'k' || (i % 9) FROM generate_series(1, 8000) i"),
        )
        .await;
    }
    let before = s3.keys("b", "cold").len();
    super::declared_partition_statements::analytics::pass_now(&db).await;
    assert!(s3.keys("b", "cold").len() > before, "no partition was moved to the store");
    alike(&db, &mut s, "sb", &["sa"], &["SELECT count(*), sum(v), count(DISTINCT k) FROM {t}", "SELECT k, count(*), min(v), max(v) FROM {t} GROUP BY k ORDER BY k"]).await;
    drop(s);
    drop(db);
    crate::core::wal::remove_for(&dir.path().to_string_lossy());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_settling_table_moves_the_rows_its_rule_names() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    let columns = "id BIGINT PRIMARY KEY, status TEXT NOT NULL, open BOOLEAN NOT NULL, total NUMERIC(12,2), created_at TIMESTAMPTZ NOT NULL, note TEXT";
    ok(
        &db,
        &mut s,
        &format!("CREATE SETTLING TABLE carts ({columns}) SETTLE WHEN (status = 'submitted' AND NOT open OR created_at < now() - INTERVAL '72 hours')"),
    )
    .await;
    ok(&db, &mut s, &format!("CREATE TABLE plain ({columns})")).await;
    for t in ["carts", "plain"] {
        ok(
            &db,
            &mut s,
            &format!(
                "INSERT INTO {t} SELECT i, CASE WHEN i % 3 = 0 THEN 'submitted' ELSE 'created' END, i % 6 <> 0, i * 1.25, \
                 TIMESTAMPTZ '2026-01-01 00:00:00+00' + (i || ' minutes')::interval, 'n' || i FROM generate_series(1, 6000) i"
            ),
        )
        .await;
    }
    // Every row is older than the rule's 72 hours but those made now.
    for t in ["carts", "plain"] {
        ok(&db, &mut s, &format!("INSERT INTO {t} SELECT 100000 + i, CASE WHEN i % 2 = 0 THEN 'submitted' ELSE 'created' END, i % 4 <> 0, i, now(), NULL FROM generate_series(1, 400) i")).await;
    }
    let whole = ["SELECT count(*), sum(id), sum(total), count(note) FROM {t}", "SELECT status, open, count(*) FROM {t} GROUP BY status, open ORDER BY 1, 2"];
    let all = |q: &str| q.replace("{t}", "carts_all");
    let want: Vec<Rows> = {
        let mut want = Vec::new();
        for q in whole {
            want.push(pg_rows(&db, &mut s, &q.replace("{t}", "plain")).await);
        }
        want
    };
    for (q, want) in whole.iter().zip(&want) {
        assert_eq!(&pg_rows(&db, &mut s, &all(q)).await, want, "before a move: {q}");
    }
    // 6,000 old rows and the 100 new ones that are submitted and closed.
    ok(&db, &mut s, "SETTLE TABLE carts").await;
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM carts_settled").await, "6100");
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM carts").await, "300");
    for (q, want) in whole.iter().zip(&want) {
        assert_eq!(&pg_rows(&db, &mut s, &all(q)).await, want, "after a move: {q}");
    }
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM (SELECT id FROM carts_all GROUP BY id HAVING count(*) > 1) x").await, "0");
    // A row that comes to match is moved by the job's pass; a settled row is not changed.
    ok(&db, &mut s, "UPDATE carts SET status = 'submitted', open = false WHERE id = 100001").await;
    super::declared_partition_statements::analytics::pass_now(&db).await;
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM carts_settled WHERE id = 100001").await, "1");
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM carts WHERE id = 100001").await, "0");
    assert!(failed(&db, &mut s, "UPDATE carts_settled SET note = 'x' WHERE id = 100001").await.contains("column-only"));
    // The rule changed, a column added, and what is refused.
    ok(&db, &mut s, "ALTER TABLE carts ADD COLUMN site TEXT").await;
    ok(&db, &mut s, "UPDATE carts SET site = 'north'").await;
    ok(&db, &mut s, "ALTER SETTLING TABLE carts SETTLE WHEN (site IS NOT NULL)").await;
    ok(&db, &mut s, "SETTLE TABLE carts").await;
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM carts").await, "0");
    assert_eq!(one(&db, &mut s, "SELECT count(site) FROM carts_all").await, "299");
    assert!(failed(&db, &mut s, "ALTER SETTLING TABLE carts SETTLE WHEN (nope)").await.contains("SETTLE WHEN"));
    assert!(failed(&db, &mut s, "CREATE SETTLING TABLE j (id INT, d JSON) SETTLE WHEN (id > 0)").await.contains("JSON"));
    assert!(failed(&db, &mut s, "SETTLE TABLE plain").await.contains("not a settling table"));
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM pg_class WHERE relname IN ('j', 'j_settled', 'j_all')").await, "0");
    ok(&db, &mut s, "DROP SETTLING TABLE carts").await;
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM pg_class WHERE relname IN ('carts', 'carts_settled', 'carts_all')").await, "0");
}

/// With a change stream attached an import's rows are written as rows, each
/// one reported, and a drain deletes by statement; the table the statement
/// makes for itself is not reported.
#[tokio::test(flavor = "multi_thread")]
async fn a_file_reaches_a_change_stream() {
    let (_dir, db) = on_disk("stream").await;
    let mut s = session(&db);
    fill(&db, &mut s, "sr", 1_500, 3).await;
    copy_of(&db, &mut s, "so", "sr", "column_only").await;
    ok(&db, &mut s, "EXPORT CRDB FROM so INTO sp").await;
    super::feature_round_tests::ok(&db, &mut s, "SELECT pg_create_logical_replication_slot('col_stream', 'test_decoding', true)").await;
    ok(&db, &mut s, &format!("CREATE TABLE si ({COLUMNS}) USING column_only")).await;
    ok(&db, &mut s, "IMPORT CRDB INTO si FROM sp").await;
    alike(&db, &mut s, "sr", &["si"], &QUERIES[..3]).await;
    // (A few hundred at a time: the test's pipe holds no more.)
    let mut data: Vec<String> = Vec::new();
    loop {
        let changes = super::feature_round_tests::ok(&db, &mut s, "SELECT * FROM pg_logical_slot_get_changes('col_stream', NULL, 200)").await;
        if changes.is_empty() {
            break;
        }
        data.extend(changes.iter().filter_map(|r| r.get(2).cloned().flatten()));
    }
    assert_eq!(data.iter().filter(|d| d.contains("si: INSERT")).count(), 1_500);
    assert!(!data.iter().any(|d| d.contains("crdb_stage")), "the statement's own table is reported");
    // Its rows moved into row groups: nothing a reader sees changed.
    ok(&db, &mut s, "SELECT count(*) FROM si").await;
    crate::pgwire::declared_partition_statements::analytics::move_waiting(&db, "si").await.unwrap();
    assert!(super::feature_round_tests::ok(&db, &mut s, "SELECT * FROM pg_logical_slot_get_changes('col_stream', NULL, NULL)").await.is_empty());
    alike(&db, &mut s, "sr", &["si"], &QUERIES[..3]).await;
    ok(&db, &mut s, "EXPORT CRDB FROM si INTO sq DRAIN").await;
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM si").await, "0");
    ok(&db, &mut s, "IMPORT CRDB INTO si FROM sq SET (note = 'back')").await;
    assert_eq!(pg_rows(&db, &mut s, "SELECT count(*), min(note), max(note) FROM si").await[0], ["1500", "back", "back"].map(|v| Some(v.to_string())));
    // A DELETE of rows that are in row groups reports each of them, as it
    // was.
    crate::pgwire::declared_partition_statements::analytics::move_waiting(&db, "si").await.unwrap();
    while !super::feature_round_tests::ok(&db, &mut s, "SELECT * FROM pg_logical_slot_get_changes('col_stream', NULL, 200)").await.is_empty() {}
    ok(&db, &mut s, "DELETE FROM si").await;
    let mut gone: Vec<String> = Vec::new();
    loop {
        let changes = super::feature_round_tests::ok(&db, &mut s, "SELECT * FROM pg_logical_slot_get_changes('col_stream', NULL, 200)").await;
        if changes.is_empty() {
            break;
        }
        gone.extend(changes.iter().filter_map(|r| r.get(2).cloned().flatten()).filter(|d| d.contains("si: DELETE")));
    }
    assert_eq!(gone.len(), 1_500);
    assert!(gone.iter().all(|d| d.contains("'back'")), "a deleted row is reported without its values: {:?}", gone.first());
    assert!(gone.iter().any(|d| d.contains("id[bigint]:1499")), "{:?}", gone.first());
    super::feature_round_tests::ok(&db, &mut s, "SELECT pg_drop_replication_slot('col_stream')").await;
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM pg_class WHERE relname LIKE 'crdb_stage_%'").await, "0");
}

/// A row looked for by an id that is a text or a uuid: found, or not, as a
/// row table finds it.
#[tokio::test(flavor = "multi_thread")]
async fn a_row_is_found_by_a_text_or_uuid_id() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    let columns = "id UUID, tid TEXT, code CHARACTER(6), v BIGINT NOT NULL";
    let rows = "SELECT CASE WHEN i % 9 = 0 THEN NULL ELSE (lpad(to_hex(i), 12, '0') || '7' || substr(md5(i::text), 1, 19))::uuid END, \
                CASE WHEN i % 13 = 0 THEN NULL ELSE 'evt_' || lpad(i::text, 9, '0') END, 'c' || (i % 50), i FROM generate_series(1, 30000) i";
    for (t, using) in [("ir", ""), ("ic", " USING columnar"), ("io", " USING column_only")] {
        ok(&db, &mut s, &format!("CREATE TABLE {t} ({columns}){using}")).await;
        ok(&db, &mut s, &format!("INSERT INTO {t} {rows}")).await;
    }
    let id = one(&db, &mut s, "SELECT id::text FROM ir WHERE v = 20001").await;
    let queries = [
        format!("SELECT v, tid FROM {{t}} WHERE id = '{id}'"),
        "SELECT count(*) FROM {t} WHERE id = 'ffffffff-ffff-7fff-bfff-ffffffffffff'".to_string(),
        "SELECT count(*) FROM {t} WHERE id = '00000000-0000-7000-8000-000000000000'".to_string(),
        "SELECT v, id FROM {t} WHERE tid = 'evt_000000007'".to_string(),
        "SELECT count(*) FROM {t} WHERE tid = 'evt_000000013'".to_string(),
        "SELECT count(*) FROM {t} WHERE tid = 'evt_00000000'".to_string(),
        "SELECT count(*) FROM {t} WHERE tid = 'zzz' OR tid = 'evt_000029999'".to_string(),
        "SELECT sum(v), count(*) FROM {t} WHERE tid IN ('evt_000000005', 'evt_000030000', 'nope')".to_string(),
        "SELECT count(*), sum(v) FROM {t} WHERE code = 'c7'".to_string(),
        "SELECT count(*), sum(v) FROM {t} WHERE code = 'c7    ' AND tid = 'evt_000000057'".to_string(),
        format!("SELECT count(*) FROM {{t}} WHERE id = '{id}' AND tid = 'evt_000020001' AND v > 5"),
        format!("SELECT count(*) FROM {{t}} WHERE id = '{id}' AND tid = 'evt_000020002'"),
    ];
    let queries: Vec<&str> = queries.iter().map(String::as_str).collect();
    alike(&db, &mut s, "ir", &["ic", "io"], &queries).await;
}

/// One node of a replicating pair, as `replication::hardening_tests` makes
/// them.
async fn replicating(node_id: u64, bound: (std::net::TcpListener, u16), peer: (&str, u16)) -> Arc<Database> {
    use crate::replication::config::{PeerConfig, ReplicationConfig};
    use std::time::Duration;
    let (socket, port) = bound;
    let database = crate::replication::test_support::in_memory_database().await;
    let config = ReplicationConfig {
        node_id,
        listen_port: port,
        peers: vec![PeerConfig::new(peer.0, format!("127.0.0.1:{}", peer.1))],
        listen_addr: "127.0.0.1".to_string(),
        batch_linger: Duration::from_micros(200),
        reconnect_base: Duration::from_millis(25),
        reconnect_max: Duration::from_millis(200),
        connect_timeout: Duration::from_secs(2),
        request_timeout: Duration::from_secs(5),
        ack_timeout: Duration::from_secs(5),
        ..Default::default()
    };
    database.replication.set_config(config).expect("a valid configuration");
    database.replication.serve_on(socket);
    Database::start_replication(database.clone()).expect("replication should start");
    database
}

/// On a replicating node a file's rows are sent on as the statements that
/// write them: the other node ends with the same rows. A drain is refused
/// for a table with no key, by which the peers would find the rows that went.
#[tokio::test(flavor = "multi_thread")]
async fn a_file_reaches_a_replica() {
    use crate::replication::test_support::listener;
    let (bound_one, bound_two) = (listener(), listener());
    let (port_one, port_two) = (bound_one.1, bound_two.1);
    let first = replicating(1, bound_one, ("two", port_two)).await;
    let second = replicating(2, bound_two, ("one", port_one)).await;
    let mut s = session(&first);
    let mut t = session(&second);
    fill(&first, &mut s, "pr", 6_000, 3).await;
    copy_of(&first, &mut s, "po", "pr", "column_only").await;
    ok(&first, &mut s, "EXPORT CRDB FROM po INTO pp").await;
    ok(&first, &mut s, &format!("CREATE TABLE pi ({COLUMNS}) USING column_only")).await;
    ok(&first, &mut s, &format!("CREATE TABLE ph ({COLUMNS}, tenant BIGINT)")).await;
    ok(&first, &mut s, "IMPORT CRDB INTO pi FROM pp").await;
    ok(&first, &mut s, "IMPORT CRDB INTO ph FROM pp SET (tenant = 4)").await;
    assert!(failed(&first, &mut s, "EXPORT CRDB FROM po INTO pq DRAIN").await.contains("0A000"));
    ok(&first, &mut s, "CREATE TABLE pdone (id BIGINT PRIMARY KEY)").await;
    alike(&first, &mut s, "pr", &["pi", "ph"], QUERIES).await;
    assert_eq!(one(&first, &mut s, "SELECT count(*) FROM po").await, "6000");
    // The last statement of the first node has arrived: so has all before it.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    while send(&second, &mut t, "SELECT count(*) FROM pdone").await.is_err() {
        assert!(std::time::Instant::now() < deadline, "the second node never got the first one's statements");
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    alike(&second, &mut t, "pr", &["pi", "ph"], QUERIES).await;
    assert_eq!(one(&second, &mut t, "SELECT count(*) FROM po").await, "6000");
    assert_eq!(pg_rows(&second, &mut t, "SELECT count(*), min(tenant), max(tenant) FROM ph").await[0], ["6000", "4", "4"].map(|v| Some(v.to_string())));
    assert_eq!(one(&second, &mut t, "SELECT count(*) FROM pg_class WHERE relname LIKE 'crdb_stage_%'").await, "0");
}

/// A `character(n)` column is shown and compared blank-padded, as a row
/// table's is: equal to a constant with spaces after it, text beside a text
/// column, and matched by `LIKE` as it is shown.
#[tokio::test(flavor = "multi_thread")]
async fn a_character_column_is_padded_as_in_a_row_table() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    let columns = "code CHARACTER(6), x TEXT, tid TEXT, v BIGINT NOT NULL";
    let rows = "SELECT CASE WHEN i % 17 = 0 THEN NULL ELSE 'c' || (i % 50) END, 'c' || (i % 50) || '    ', 'evt_' || lpad(i::text, 9, '0'), i FROM generate_series(1, 3000) i";
    for (t, using) in [("cr", ""), ("cc", " USING columnar"), ("co", " USING column_only")] {
        ok(&db, &mut s, &format!("CREATE TABLE {t} ({columns}){using}")).await;
        ok(&db, &mut s, &format!("INSERT INTO {t} {rows}")).await;
    }
    alike(
        &db,
        &mut s,
        "cr",
        &["cc", "co"],
        &[
            "SELECT code, v FROM {t} WHERE v IN (7, 17, 34) ORDER BY v",
            "SELECT count(*) FROM {t} WHERE code = 'c7    '",
            "SELECT count(*) FROM {t} WHERE code = 'c7'",
            "SELECT count(*) FROM {t} WHERE code = x",
            "SELECT count(*) FROM {t} WHERE code IN ('c7  ', 'c8')",
            "SELECT count(*) FROM {t} WHERE code LIKE 'c7'",
            "SELECT count(*) FROM {t} WHERE code LIKE 'c7%'",
            "SELECT count(*) FROM {t} WHERE code LIKE 'c7    '",
            "SELECT count(*) FROM {t} WHERE code < 'c1 '",
            "SELECT count(*) FROM {t} WHERE code <> 'c7  '",
            "SELECT max(code), min(code), count(DISTINCT code), count(code) FROM {t}",
            "SELECT code, count(*) FROM {t} GROUP BY code ORDER BY code NULLS FIRST LIMIT 5",
            "SELECT count(*), sum(v) FROM {t} WHERE code = 'c7    ' AND tid = 'evt_000000057'",
            "SELECT count(*) FROM {t} a JOIN {t} b ON a.code = b.x WHERE a.v = 7",
            "SELECT count(*) FROM {t} a JOIN {t} b ON a.code = b.code WHERE a.v = 7",
        ],
    )
    .await;
}

/// A table made and dropped inside one block is on no node afterwards.
#[tokio::test(flavor = "multi_thread")]
async fn a_table_made_and_dropped_in_one_block_reaches_no_replica() {
    use crate::replication::test_support::listener;
    let (bound_one, bound_two) = (listener(), listener());
    let (port_one, port_two) = (bound_one.1, bound_two.1);
    let first = replicating(1, bound_one, ("two", port_two)).await;
    let second = replicating(2, bound_two, ("one", port_one)).await;
    let mut s = session(&first);
    let mut t = session(&second);
    ok(&first, &mut s, "BEGIN").await;
    ok(&first, &mut s, "CREATE TABLE gone_a (id BIGINT PRIMARY KEY, v TEXT)").await;
    ok(&first, &mut s, "INSERT INTO gone_a VALUES (1, 'a')").await;
    ok(&first, &mut s, "DROP TABLE gone_a").await;
    ok(&first, &mut s, "COMMIT").await;
    ok(&first, &mut s, "CREATE TABLE gone_b (id BIGINT PRIMARY KEY)").await;
    ok(&first, &mut s, "DROP TABLE gone_b").await;
    // One that was there before the block, dropped beside a row written.
    ok(&first, &mut s, "CREATE TABLE gone_c (id BIGINT PRIMARY KEY)").await;
    ok(&first, &mut s, "CREATE TABLE kept (id BIGINT PRIMARY KEY)").await;
    ok(&first, &mut s, "BEGIN").await;
    ok(&first, &mut s, "INSERT INTO kept VALUES (1)").await;
    ok(&first, &mut s, "DROP TABLE gone_c").await;
    ok(&first, &mut s, "COMMIT").await;
    // And one dropped by a block that does nothing else.
    ok(&first, &mut s, "CREATE TABLE gone_d (id BIGINT PRIMARY KEY)").await;
    ok(&first, &mut s, "BEGIN").await;
    ok(&first, &mut s, "DROP TABLE gone_d").await;
    ok(&first, &mut s, "COMMIT").await;
    ok(&first, &mut s, "CREATE TABLE gdone (id BIGINT PRIMARY KEY)").await;
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    while send(&second, &mut t, "SELECT count(*) FROM gdone").await.is_err() {
        assert!(std::time::Instant::now() < deadline, "the second node never got the first one's statements");
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert_eq!(one(&first, &mut s, "SELECT count(*) FROM pg_class WHERE relname LIKE 'gone_%'").await, "0");
    assert_eq!(one(&second, &mut t, "SELECT string_agg(relname, ',') FROM pg_class WHERE relname LIKE 'gone_%'").await, "");
    assert_eq!(one(&second, &mut t, "SELECT count(*) FROM kept").await, "1");
}

/// A load into a column-only table on a replicating node goes into row
/// groups there, and to the other node as the statements of its rows.
#[tokio::test(flavor = "multi_thread")]
async fn a_load_on_a_replicating_node_reaches_its_groups_and_the_replica() {
    use crate::replication::test_support::listener;
    let (bound_one, bound_two) = (listener(), listener());
    let (port_one, port_two) = (bound_one.1, bound_two.1);
    let first = replicating(1, bound_one, ("two", port_two)).await;
    let second = replicating(2, bound_two, ("one", port_one)).await;
    let mut s = session(&first);
    let mut t = session(&second);
    fill(&first, &mut s, "lr", 24_000, 3).await;
    copy_of(&first, &mut s, "lo", "lr", "column_only").await;
    let in_groups: i64 =
        one(&first, &mut s, "SELECT sum(rows_in_columns) FROM pg_rdb_columnar_partitions WHERE table_name = 'lo'").await.parse().unwrap();
    assert!(in_groups > 12_000, "the load went by single rows: {in_groups} in groups");
    ok(&first, &mut s, "CREATE TABLE ldone (id BIGINT PRIMARY KEY)").await;
    alike(&first, &mut s, "lr", &["lo"], QUERIES).await;
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(90);
    while send(&second, &mut t, "SELECT count(*) FROM ldone").await.is_err() {
        assert!(std::time::Instant::now() < deadline, "the second node never got the first one's statements");
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    alike(&second, &mut t, "lr", &["lo"], QUERIES).await;
}

/// A column-only table made a row table again, or a columnar one, has the
/// rows it had, and takes what a column-only table refuses.
#[tokio::test(flavor = "multi_thread")]
async fn a_column_only_table_is_changed_back() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    fill(&db, &mut s, "br", 9_000, 3).await;
    copy_of(&db, &mut s, "bh", "br", "column_only").await;
    copy_of(&db, &mut s, "bc", "br", "column_only").await;
    copy_of(&db, &mut s, "bb", "br", "column_only").await;
    for (t, to) in [("bh", "heap"), ("bc", "columnar")] {
        // A column the groups were written without, and rows after it that
        // wait in the row files.
        ok(&db, &mut s, &format!("ALTER TABLE {t} ADD COLUMN later INT")).await;
        ok(&db, &mut s, "ALTER TABLE br ADD COLUMN IF NOT EXISTS later INT").await;
        ok(&db, &mut s, &format!("ALTER TABLE {t} SET ACCESS METHOD {to}")).await;
        assert_eq!(one(&db, &mut s, &format!("SELECT amname FROM pg_class c JOIN pg_am a ON a.oid = c.relam WHERE relname = '{t}'")).await, to);
        alike(&db, &mut s, "br", &[t], QUERIES).await;
        assert_eq!(one(&db, &mut s, &format!("SELECT count(*) FROM {t} WHERE later IS NULL")).await, "9000");
        ok(&db, &mut s, &format!("UPDATE {t} SET qty = qty + 1 WHERE id = 5")).await;
        ok(&db, &mut s, &format!("DELETE FROM {t} WHERE id = 6")).await;
        ok(&db, &mut s, &format!("CREATE INDEX {t}_k ON {t} (k)")).await;
        assert_eq!(one(&db, &mut s, &format!("SELECT count(*) FROM {t}")).await, "8999");
        assert_eq!(
            one(&db, &mut s, &format!("SELECT qty FROM {t} WHERE id = 5")).await,
            one(&db, &mut s, "SELECT qty + 1 FROM br WHERE id = 5").await
        );
    }
    // A block takes it back, and the table is the column-only one it was.
    ok(&db, &mut s, "ALTER TABLE br DROP COLUMN later").await;
    ok(&db, &mut s, "BEGIN").await;
    ok(&db, &mut s, "ALTER TABLE bb SET ACCESS METHOD heap").await;
    alike(&db, &mut s, "br", &["bb"], QUERIES).await;
    ok(&db, &mut s, "ROLLBACK").await;
    assert_eq!(one(&db, &mut s, "SELECT amname FROM pg_class c JOIN pg_am a ON a.oid = c.relam WHERE relname = 'bb'").await, "column_only");
    alike(&db, &mut s, "br", &["bb"], QUERIES).await;
}

/// An ALTER of a column-only table that its block rolls back leaves the
/// table's rows where they were.
#[tokio::test(flavor = "multi_thread")]
async fn a_rolled_back_alter_keeps_a_column_only_tables_rows() {
    for on_disk_db in [false, true] {
        let (_dir, db) = if on_disk_db {
            let (d, db) = on_disk("rbalter").await;
            (Some(d), db)
        } else {
            (None, crate::replication::test_support::in_memory_database().await)
        };
        let mut s = session(&db);
        fill(&db, &mut s, "ar", 6_000, 3).await;
        copy_of(&db, &mut s, "ao", "ar", "column_only").await;
        copy_of(&db, &mut s, "ac", "ar", "columnar").await;
        for t in ["ao", "ac"] {
            ok(&db, &mut s, "BEGIN").await;
            ok(&db, &mut s, &format!("ALTER TABLE {t} ADD COLUMN z INT")).await;
            ok(&db, &mut s, "ROLLBACK").await;
            assert_eq!(one(&db, &mut s, &format!("SELECT count(*) FROM {t}")).await, "6000", "{t}, on disk: {on_disk_db}");
            ok(&db, &mut s, "BEGIN").await;
            ok(&db, &mut s, &format!("ALTER TABLE {t} RENAME COLUMN note TO note2")).await;
            ok(&db, &mut s, "ROLLBACK").await;
        }
        alike(&db, &mut s, "ar", &["ao", "ac"], QUERIES).await;
    }
}

/// A load whose own COMMIT fails is reported failed. The session is left
/// clean by a failed COMMIT (no failed statement, no block), and the load,
/// which ran the COMMIT itself, answered `INSERT 0 n` over rows that were
/// never committed: under certified replication, every load into a
/// column-only table, which has no key to certify.
///
/// Mutation: `view_statements::run_internal` does not look for an
/// `ErrorResponse`; the load reports its rows.
#[tokio::test]
async fn a_load_whose_commit_fails_is_reported_failed() {
    let (dir, db) = on_disk("colcommit").await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE lc (id BIGINT NOT NULL, n INT) USING column_only").await;
    ok(&db, &mut s, "INSERT INTO lc VALUES (1, 1)").await;
    crate::core::wal::test_hooks::fail_log_sync(dir.path(), 5);
    let answer = send(&db, &mut s, "INSERT INTO lc SELECT g, g FROM generate_series(10, 300) g").await;
    let armed = crate::core::wal::test_hooks::disarm_log_sync();
    assert!(!armed, "the sync ran on another thread, so nothing was failed");
    let message = answer.expect_err("a load reported its rows over a COMMIT that failed");
    assert!(message.contains("could not commit"), "{message}");
}

/// `column_only_after = '0'`: every partition is a column-only table from
/// the moment it is made, in the statement that needs it or in a block's
/// own transaction.
#[tokio::test(flavor = "multi_thread")]
async fn an_analytics_tables_partitions_are_column_only_from_creation() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    let columns = "ts TIMESTAMPTZ NOT NULL, v BIGINT, k TEXT";
    // What a column-only table cannot keep is refused when the setting is
    // written, not at the first row.
    ok(&db, &mut s, &format!("CREATE ANALYTICS TABLE keyed (id BIGINT, {columns})")).await;
    ok(&db, &mut s, "CREATE INDEX keyed_v ON keyed (v)").await;
    let e = failed(&db, &mut s, "ALTER TABLE keyed SET (column_only_after = '0 days')").await;
    assert!(e.contains("column-only"), "{e}");

    ok(&db, &mut s, &format!("CREATE ANALYTICS TABLE oc ({columns}) WITH (partition_interval = '1 month', column_only_after = '0')")).await;
    ok(&db, &mut s, &format!("CREATE TABLE orr ({columns})")).await;
    let load = |t: &str, from: i64, to: i64| {
        format!("INSERT INTO {t} SELECT TIMESTAMPTZ '2026-01-05 00:00:00+00' + (i || ' minutes')::interval, i, 'k' || (i % 9) FROM generate_series({from}, {to}) i")
    };
    // Three months of rows in one statement.
    for t in ["oc", "orr"] {
        ok(&db, &mut s, &load(t, 1, 120_000)).await;
    }
    // A partition made inside a block, and one rolled back with it.
    for t in ["oc", "orr"] {
        ok(&db, &mut s, "BEGIN").await;
        ok(&db, &mut s, &load(t, 200_000, 200_500)).await;
        ok(&db, &mut s, "COMMIT").await;
        ok(&db, &mut s, "BEGIN").await;
        ok(&db, &mut s, &load(t, 400_000, 400_100)).await;
        ok(&db, &mut s, "ROLLBACK").await;
        ok(&db, &mut s, &format!("INSERT INTO {t} VALUES ('2026-01-06 00:00:00+00', -1, 'late')")).await;
    }
    let queries = ["SELECT count(*), sum(v), min(ts), max(ts), count(DISTINCT k) FROM {t}", "SELECT k, count(*), sum(v) FROM {t} GROUP BY k ORDER BY k"];
    alike(&db, &mut s, "orr", &["oc"], &queries).await;
    let (all, only) = kinds_of(&db, "oc").await;
    assert!(all == only && all >= 4, "{all} partitions of oc, {only} of them column-only");
    assert_eq!(one(&db, &mut s, "SELECT string_agg(DISTINCT storage, ',') FROM pg_rdb_columnar_partitions WHERE table_name = 'oc'").await, "column_only");
    // The rows were written into row groups by the loads themselves.
    let rows: i64 = one(&db, &mut s, "SELECT sum(rows_in_columns) FROM pg_rdb_columnar_partitions WHERE table_name = 'oc'").await.parse().unwrap();
    assert!(rows >= 120_000, "{rows} rows in row groups");
    failed(&db, &mut s, "CREATE INDEX oc_v ON oc (v)").await;
    for t in ["oc", "orr"] {
        ok(&db, &mut s, &format!("UPDATE {t} SET v = 0 WHERE v = 5")).await;
    }
    alike(&db, &mut s, "orr", &["oc"], &queries).await;

    // Written later: the partitions there are change kind at the next pass.
    ok(&db, &mut s, &format!("CREATE ANALYTICS TABLE ol ({columns}) WITH (partition_interval = '1 month')")).await;
    ok(&db, &mut s, &load("ol", 1, 120_000)).await;
    ok(&db, &mut s, "ALTER TABLE ol SET (column_only_after = '0')").await;
    super::declared_partition_statements::analytics::pass_now(&db).await;
    ok(&db, &mut s, &load("ol", 200_000, 200_500)).await;
    ok(&db, &mut s, "INSERT INTO ol VALUES ('2026-01-06 00:00:00+00', -1, 'late')").await;
    ok(&db, &mut s, "UPDATE ol SET v = 0 WHERE v = 5").await;
    alike(&db, &mut s, "orr", &["ol"], &queries).await;
    let (all, only) = kinds_of(&db, "ol").await;
    assert!(all == only && all >= 4, "{all} partitions of ol, {only} of them column-only");
}

/// How many partitions `parent` has, and how many of them are column-only.
async fn kinds_of(db: &Arc<Database>, parent: &str) -> (usize, usize) {
    let loaded = crate::core::rql::declared_partitions::load(db, parent, |_: &str| Some(crate::core::rql::declared_partitions::Kind::TimestampTz), None).await.unwrap().unwrap();
    let only = loaded
        .partitions
        .iter()
        .filter(|p| matches!(db.relation(&p.name), Some(crate::core::database::relation::Relation::Plain(t)) if t.schema.special.is_column_only()))
        .count();
    (loaded.partitions.len(), only)
}

/// What the Data Platform pages ask of a column-only analytics table split
/// by tenant (sec_direct_engine's `sec_event`): time bounds by
/// `to_timestamp`, hour buckets by `floor` of the epoch, `ILIKE`, inet
/// containment and keyset paging by a row comparison. Each was refused
/// (0A000) once a partition had rows.
#[tokio::test(flavor = "multi_thread")]
async fn the_data_platform_reads_of_a_column_only_table_answer_as_a_row_table() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    let columns = "ts TIMESTAMPTZ NOT NULL, event_id UUID NOT NULL, tenant_id TEXT NOT NULL, message TEXT, find_title TEXT, \
                   net_src_ip INET, event_count INT, sample_rate INT";
    ok(&db, &mut s, &format!("CREATE ANALYTICS TABLE se ({columns}) WITH (partition_interval = '1 month', partition_by = 'tenant_id', partitions = 16, row_group_size = 2048, column_only_after = '0')")).await;
    ok(&db, &mut s, &format!("CREATE TABLE sr ({columns})")).await;
    for t in ["se", "sr"] {
        ok(
            &db,
            &mut s,
            &format!(
                "INSERT INTO {t} SELECT TIMESTAMPTZ '2026-12-12 00:00:00+00' + (i * 97 || ' seconds')::interval, \
                 md5(i::text)::uuid, 't' || (i % 5), CASE WHEN i % 7 = 0 THEN NULL ELSE 'Alert ' || i || CASE WHEN i % 3 = 0 THEN ' SCAN' ELSE ' login' END END, \
                 'Find ' || (i % 11), ('10.' || (i % 3) * 100 || '.' || (i % 250) || '.' || (i % 200))::inet, \
                 CASE WHEN i % 4 = 0 THEN NULL ELSE i % 9 END, CASE WHEN i % 5 = 0 THEN NULL ELSE 2 END \
                 FROM generate_series(1, 6000) i"
            ),
        )
        .await;
    }
    let w = "ts >= '2026-12-12T00:00:00Z'::timestamptz AND ts < '2026-12-20T00:00:00Z'::timestamptz";
    let queries: Vec<String> = [
        "SELECT count(*) FROM {t} WHERE ts >= to_timestamp(1797000000) AND ts < to_timestamp(1797400000.5)".to_string(),
        "SELECT count(*), min(ts) FROM {t} WHERE ts = to_timestamp(1797000000 + 97 * 60)".to_string(),
        format!("SELECT (floor((extract(epoch FROM ts) - 1797000000) / 10800.0))::bigint AS b, coalesce(sum((coalesce(event_count,1)::bigint * coalesce(sample_rate,1)::bigint)),0)::double precision FROM {{t}} WHERE {w} GROUP BY 1 ORDER BY 1"),
        format!("SELECT (floor(extract(epoch FROM ts) / 3600.0))::bigint AS h, count(*) FROM {{t}} WHERE {w} GROUP BY 1 ORDER BY 1"),
        format!("SELECT (ceil(extract(epoch FROM ts) / 3600.0))::bigint AS h, count(*) FROM {{t}} WHERE {w} GROUP BY 1 ORDER BY 1"),
        format!("SELECT count(*) FROM {{t}} WHERE {w} AND (message ILIKE '%scan%' OR find_title ILIKE '%D 1%')"),
        format!("SELECT count(*) FROM {{t}} WHERE {w} AND message NOT ILIKE 'alert 1%'"),
        format!("SELECT count(*) FROM {{t}} WHERE {w} AND net_src_ip::text LIKE '10.100.%'"),
        format!("SELECT count(*) FROM {{t}} WHERE {w} AND net_src_ip <<= '10.0.0.0/8'::inet"),
        format!("SELECT count(*) FROM {{t}} WHERE {w} AND net_src_ip <<= '10.100.0.0/16'::inet"),
        format!("SELECT count(*) FROM {{t}} WHERE {w} AND net_src_ip << '10.200.7.0/24'"),
        format!("SELECT event_id::text, ts FROM {{t}} WHERE {w} AND (ts, event_id) < ('2026-12-17T14:00:00Z'::timestamptz, 'e93028bd-c1aa-cdfb-3687-181f2031765d'::uuid) ORDER BY ts DESC, event_id DESC LIMIT 5"),
        format!("SELECT event_id::text, ts FROM {{t}} WHERE {w} AND (ts, event_id) >= ('2026-12-17T14:00:00Z'::timestamptz, 'e93028bd-c1aa-cdfb-3687-181f2031765d'::uuid) ORDER BY ts, event_id LIMIT 5"),
        format!("SELECT count(*) FROM {{t}} WHERE {w} AND (ts < to_timestamp(1797500000) OR (ts = to_timestamp(1797500000) AND event_id < '45c48cce-2e2d-7fbd-ea1a-fc51c7c6ad26'::uuid))"),
    ]
    .into_iter()
    .collect();
    let queries: Vec<&str> = queries.iter().map(String::as_str).collect();
    let before = crate::core::columnar::exec::ANSWERED.load(std::sync::atomic::Ordering::Relaxed);
    alike(&db, &mut s, "sr", &["se"], &queries).await;
    // Answered by the columnar engine, not refused and not left to the row
    // executor.
    let answered = crate::core::columnar::exec::ANSWERED.load(std::sync::atomic::Ordering::Relaxed) - before;
    assert!(answered >= queries.len() as u64, "{answered} of {} answered by the columnar engine", queries.len());
    // A row of a row comparison that is no comparison is a value.
    alike(&db, &mut s, "sr", &["se"], &["SELECT (ts, event_id) FROM {t} ORDER BY ts", "SELECT (event_count, message, net_src_ip) FROM {t} WHERE event_count = 3 ORDER BY ts LIMIT 5"]).await;
}


/// A boolean, double precision, timestamptz, timestamp or date cast to text
/// on a column-only table is the row table's text (the single-record view).
#[tokio::test(flavor = "multi_thread")]
async fn casts_to_text_of_a_column_only_table_answer_as_a_row_table() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    let columns = "ts TIMESTAMPTZ NOT NULL, tenant_id TEXT NOT NULL, lt TIMESTAMP, score DOUBLE PRECISION, ok BOOLEAN, d DATE, n INT";
    ok(&db, &mut s, &format!("CREATE ANALYTICS TABLE xc ({columns}) WITH (partition_interval = '1 month', partition_by = 'tenant_id', partitions = 2, row_group_size = 1024, column_only_after = '0')")).await;
    ok(&db, &mut s, &format!("CREATE TABLE xr ({columns})")).await;
    for t in ["xc", "xr"] {
        ok(&db, &mut s, &format!(
            "INSERT INTO {t} SELECT TIMESTAMPTZ '2026-12-12 00:00:00+00' + (i * 613.25 || ' seconds')::interval, 't' || (i % 2), \
             CASE WHEN i % 6 = 0 THEN NULL ELSE TIMESTAMP '2026-12-01 10:00:00' + (i || ' minutes')::interval END, \
             CASE i % 5 WHEN 0 THEN NULL WHEN 1 THEN i / 7.0 WHEN 2 THEN i * 1e18 WHEN 3 THEN i * 1e-9 ELSE -i END, \
             CASE WHEN i % 3 = 0 THEN NULL ELSE i % 2 = 0 END, CASE WHEN i % 4 = 0 THEN NULL ELSE DATE '2026-12-01' + (i % 40) END, i \
             FROM generate_series(1, 3000) i")).await;
    }
    let queries = [
        "SELECT n, ok::text, score::text, ts::text, lt::text, d::text FROM {t} WHERE n < 40 ORDER BY n",
        "SELECT n, CAST(ok AS text), CAST(score AS varchar), CAST(ts AS text) || '|' || coalesce(d::text, '-') FROM {t} WHERE n % 97 = 1 ORDER BY n",
        "SELECT count(*) FROM {t} WHERE ok::text = 'true' AND ts::text LIKE '2026-12-1%'",
        "SELECT d::text, count(*) FROM {t} GROUP BY 1 ORDER BY 1",
    ];
    alike(&db, &mut s, "xr", &["xc"], &queries).await;
}

/// Not a test: prints which of many everyday analytics queries the columnar
/// engine refuses or answers differently from a row table. `--ignored`.
#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn zz_gap_survey() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    let columns = "ts TIMESTAMPTZ NOT NULL, event_id UUID NOT NULL, tenant_id TEXT NOT NULL, message TEXT, kind TEXT, \
                   net_src_ip INET, event_count INT, severity SMALLINT, score DOUBLE PRECISION, amount NUMERIC(12,2), ok BOOLEAN, d DATE";
    ok(&db, &mut s, &format!("CREATE ANALYTICS TABLE gc ({columns}) WITH (partition_interval = '1 month', partition_by = 'tenant_id', partitions = 4, row_group_size = 2048, column_only_after = '0')")).await;
    ok(&db, &mut s, &format!("CREATE TABLE gr ({columns})")).await;
    ok(&db, &mut s, "CREATE TABLE tenants (tenant_id TEXT PRIMARY KEY, name TEXT)").await;
    ok(&db, &mut s, "INSERT INTO tenants VALUES ('t0', 'Zero'), ('t1', 'One'), ('t2', 'Two')").await;
    for t in ["gc", "gr"] {
        ok(&db, &mut s, &format!(
            "INSERT INTO {t} SELECT TIMESTAMPTZ '2026-11-20 00:00:00+00' + (i * 613 || ' seconds')::interval, md5(i::text)::uuid, 't' || (i % 5), \
             CASE WHEN i % 7 = 0 THEN NULL ELSE 'Alert ' || i || CASE WHEN i % 3 = 0 THEN ' SCAN port' ELSE ' login ok' END END, \
             CASE i % 4 WHEN 0 THEN 'ids' WHEN 1 THEN 'fw' WHEN 2 THEN 'auth' ELSE NULL END, \
             ('10.' || (i % 3) * 100 || '.' || (i % 250) || '.' || (i % 200))::inet, CASE WHEN i % 4 = 0 THEN NULL ELSE i % 9 END, \
             (i % 5)::smallint, (i % 1000) / 7.0, ((i % 5000) / 3.0)::numeric(12,2), i % 2 = 0, DATE '2026-11-20' + (i % 40) \
             FROM generate_series(1, 8000) i")).await;
    }
    if std::env::var("SURVEY_CTE").is_ok() {
        for q in [
            "WITH x AS (SELECT * FROM gc) SELECT count(*) FROM x WHERE message ~ 'SCAN|login'",
            "WITH gc AS (SELECT * FROM gc) SELECT count(*) FROM gc WHERE message ~ 'SCAN|login'",
            "WITH x AS (SELECT message FROM gc) SELECT count(*) FROM x WHERE message ~ 'SCAN|login'",
            "SELECT count(*) FROM gr WHERE message ~ 'SCAN|login'",
            "WITH x AS MATERIALIZED (SELECT ts, tenant_id FROM gc) SELECT to_char(ts, 'YYYY-MM-DD'), count(*) FROM x GROUP BY 1 ORDER BY 1 LIMIT 3",
            "SELECT * FROM (SELECT message FROM gc) x WHERE message ~ 'SCAN|login' LIMIT 1",
        ] {
            eprintln!("CTEPROBE {q}\n    -> {:?}", rows_or_error(&db, &mut s, q).await.map(|r| r.into_iter().take(3).collect::<Vec<_>>()));
        }
        return;
    }
    let queries = [
        "SELECT date_trunc('hour', ts) AS h, count(*) FROM {t} GROUP BY 1 ORDER BY 1 LIMIT 20",
        "SELECT date_trunc('day', ts)::date, count(*) FROM {t} GROUP BY 1 ORDER BY 1",
        "SELECT date_bin('15 minutes', ts, TIMESTAMPTZ '2000-01-01') AS b, count(*) FROM {t} GROUP BY 1 ORDER BY 1 LIMIT 10",
        "SELECT time_bucket('1 hour', ts) AS b, count(*) FROM {t} GROUP BY 1 ORDER BY 1 LIMIT 10",
        "SELECT to_char(ts, 'YYYY-MM-DD') AS day, count(*) FROM {t} GROUP BY 1 ORDER BY 1",
        "SELECT ts::date, count(*) FROM {t} GROUP BY ts::date ORDER BY 1",
        "SELECT extract(hour FROM ts) AS h, extract(dow FROM ts) AS w, count(*) FROM {t} GROUP BY 1, 2 ORDER BY 1, 2 LIMIT 30",
        "SELECT date_part('hour', ts), count(*) FROM {t} GROUP BY 1 ORDER BY 1",
        "SELECT count(*) FROM {t} WHERE ts > TIMESTAMPTZ '2026-12-20 00:00:00+00' - interval '7 days'",
        "SELECT count(*) FROM {t} WHERE ts > '2026-12-20'::timestamptz - '7 days'::interval",
        "SELECT count(*) FROM {t} WHERE ts >= now() - interval '100 years'",
        "SELECT count(*) FROM {t} WHERE ts::date >= current_date - 3650",
        "SELECT (ts AT TIME ZONE 'UTC')::date, count(*) FROM {t} GROUP BY 1 ORDER BY 1 LIMIT 5",
        "SELECT kind, percentile_cont(0.95) WITHIN GROUP (ORDER BY score) FROM {t} GROUP BY kind ORDER BY kind",
        "SELECT kind, percentile_disc(0.5) WITHIN GROUP (ORDER BY event_count) FROM {t} GROUP BY kind ORDER BY kind",
        "SELECT kind, round(stddev(score)::numeric, 6), round(variance(score)::numeric, 4) FROM {t} GROUP BY kind ORDER BY kind",
        "SELECT tenant_id, string_agg(DISTINCT kind, ',' ORDER BY kind) FROM {t} GROUP BY 1 ORDER BY 1",
        "SELECT tenant_id, array_agg(DISTINCT severity ORDER BY severity) FROM {t} GROUP BY 1 ORDER BY 1",
        "SELECT tenant_id, count(*) FILTER (WHERE kind = 'ids'), count(*) FILTER (WHERE severity >= 3) FROM {t} GROUP BY 1 ORDER BY 1",
        "SELECT tenant_id, bool_or(ok), bool_and(ok), every(severity < 9) FROM {t} GROUP BY 1 ORDER BY 1",
        "SELECT count(*) FROM {t} WHERE lower(message) LIKE '%scan%'",
        "SELECT count(*) FROM {t} WHERE message ~ 'SCAN|login'",
        "SELECT count(*) FROM {t} WHERE message ~* 'scan'",
        "SELECT count(*) FROM {t} WHERE message !~ '^Alert 1'",
        "SELECT regexp_replace(message, '[0-9]+', 'N') AS m, count(*) FROM {t} GROUP BY 1 ORDER BY 1",
        "SELECT substring(message FROM 1 FOR 7), count(*) FROM {t} GROUP BY 1 ORDER BY 1",
        "SELECT split_part(message, ' ', 3) AS w, count(*) FROM {t} GROUP BY 1 ORDER BY 1",
        "SELECT position('SCAN' IN message) > 0, count(*) FROM {t} GROUP BY 1 ORDER BY 1",
        "SELECT concat_ws('/', tenant_id, kind) AS k, count(*) FROM {t} GROUP BY 1 ORDER BY 1",
        "SELECT tenant_id || ':' || coalesce(kind, '-') AS k, count(*) FROM {t} GROUP BY 1 ORDER BY 1",
        "SELECT coalesce(nullif(kind, 'fw'), 'other'), count(*) FROM {t} GROUP BY 1 ORDER BY 1",
        "SELECT CASE WHEN severity >= 3 THEN 'high' WHEN severity >= 1 THEN 'mid' ELSE 'low' END AS s, count(*) FROM {t} GROUP BY 1 ORDER BY 1",
        "SELECT count(*) FROM {t} WHERE tenant_id IN (SELECT tenant_id FROM tenants)",
        "SELECT n.name, count(*) FROM {t} e JOIN tenants n ON n.tenant_id = e.tenant_id GROUP BY 1 ORDER BY 1",
        "SELECT coalesce(n.name, '?'), count(*) FROM {t} e LEFT JOIN tenants n ON n.tenant_id = e.tenant_id GROUP BY 1 ORDER BY 1",
        "SELECT count(*) FROM {t} e WHERE EXISTS (SELECT 1 FROM tenants n WHERE n.tenant_id = e.tenant_id)",
        "SELECT count(*) FROM {t} e WHERE NOT EXISTS (SELECT 1 FROM tenants n WHERE n.tenant_id = e.tenant_id)",
        "SELECT tenant_id, ts, event_id FROM (SELECT tenant_id, ts, event_id, row_number() OVER (PARTITION BY tenant_id ORDER BY ts DESC, event_id) AS r FROM {t}) x WHERE r <= 2 ORDER BY 1, 2",
        "SELECT h, c, c - lag(c) OVER (ORDER BY h) FROM (SELECT date_trunc('day', ts) AS h, count(*) AS c FROM {t} GROUP BY 1) x ORDER BY h",
        "SELECT h, sum(c) OVER (ORDER BY h) FROM (SELECT date_trunc('day', ts) AS h, count(*) AS c FROM {t} GROUP BY 1) x ORDER BY h",
        "SELECT DISTINCT ON (tenant_id) tenant_id, ts, severity FROM {t} ORDER BY tenant_id, ts DESC",
        "SELECT kind FROM {t} WHERE severity = 4 UNION SELECT kind FROM {t} WHERE severity = 0 ORDER BY 1",
        "WITH x AS (SELECT tenant_id, count(*) AS c FROM {t} GROUP BY 1) SELECT max(c), min(c) FROM x",
        "SELECT tenant_id, kind, count(*) FROM {t} GROUP BY ROLLUP (tenant_id, kind) ORDER BY 1, 2",
        "SELECT tenant_id, count(*) FROM {t} GROUP BY 1 HAVING count(*) > 1500 ORDER BY 1",
        "SELECT message, count(*) AS c FROM {t} GROUP BY 1 ORDER BY c DESC, 1 LIMIT 5",
        "SELECT count(*) FROM {t} WHERE message LIKE 'Alert 1\\_%' ESCAPE '\\'",
        "SELECT count(*) FROM {t} WHERE kind IS DISTINCT FROM 'fw'",
        "SELECT count(*) FROM {t} WHERE kind IS NOT DISTINCT FROM NULL",
        "SELECT count(*) FROM {t} WHERE ts BETWEEN '2026-11-25' AND '2026-12-01'",
        "SELECT tenant_id, count(*), count(*) OVER () FROM {t} GROUP BY 1 ORDER BY 1",
        "SELECT g::date, count(e.ts) FROM generate_series(TIMESTAMPTZ '2026-11-20', TIMESTAMPTZ '2026-11-30', interval '1 day') g LEFT JOIN {t} e ON date_trunc('day', e.ts) = g GROUP BY 1 ORDER BY 1",
        "SELECT ts, tenant_id FROM {t} WHERE event_id = 'c4ca4238-a0b9-2382-0dcc-509a6f75849b'",
        "SELECT count(*) FROM {t} WHERE event_id IN ('c4ca4238-a0b9-2382-0dcc-509a6f75849b', 'c81e728d-9d4c-2f63-6f06-7f89cc14862c')",
        "SELECT host(net_src_ip), count(*) FROM {t} GROUP BY 1 ORDER BY 2 DESC, 1 LIMIT 5",
        "SELECT net_src_ip::text, count(*) FROM {t} GROUP BY 1 ORDER BY 2 DESC, 1 LIMIT 5",
        "SELECT network(set_masklen(net_src_ip, 16)), count(*) FROM {t} GROUP BY 1 ORDER BY 1",
        "SELECT round(avg(amount), 2), avg(amount)::numeric(10,2), round(avg(score)::numeric, 3) FROM {t}",
        "SELECT sum(event_count) / nullif(count(*), 0) FROM {t}",
        "SELECT sum(event_count)::float8 / nullif(count(*), 0) FROM {t}",
        "SELECT greatest(kind, 'b'), least(tenant_id, 't2'), count(*) FROM {t} GROUP BY 1, 2 ORDER BY 1, 2",
        "SELECT length(message), count(*) FROM {t} GROUP BY 1 ORDER BY 1 LIMIT 5",
        "SELECT md5(tenant_id), count(*) FROM {t} GROUP BY 1 ORDER BY 1",
        "SELECT ts, severity FROM {t} ORDER BY ts DESC LIMIT 5 OFFSET 100",
        "SELECT extract(epoch FROM max(ts) - min(ts)) FROM {t}",
        "SELECT max(ts) - min(ts) FROM {t}",
        "SELECT tenant_id, age(max(ts), min(ts)) FROM {t} GROUP BY 1 ORDER BY 1",
        "SELECT d, count(*) FROM {t} WHERE d > DATE '2026-12-01' GROUP BY d ORDER BY d",
        "SELECT d - DATE '2026-11-20', count(*) FROM {t} GROUP BY 1 ORDER BY 1 LIMIT 5",
        "SELECT to_char(d, 'Mon DD'), count(*) FROM {t} GROUP BY 1 ORDER BY 1",
        "SELECT count(*) FROM {t} WHERE ok",
        "SELECT count(*) FROM {t} WHERE NOT ok AND severity IN (1, 2)",
        "SELECT ok, count(*) FROM {t} GROUP BY ok ORDER BY ok",
        "SELECT severity::text || '/' || kind, count(*) FROM {t} GROUP BY 1 ORDER BY 1",
        "SELECT count(DISTINCT (tenant_id, kind)) FROM {t}",
        "SELECT count(*) FROM (SELECT DISTINCT tenant_id, kind FROM {t}) x",
        "SELECT tenant_id, mode() WITHIN GROUP (ORDER BY kind) FROM {t} GROUP BY 1 ORDER BY 1",
        "SELECT corr(score, severity), covar_pop(score, severity), regr_slope(score, severity) FROM {t}",
        "SELECT width_bucket(score, 0, 150, 10) AS b, count(*) FROM {t} GROUP BY 1 ORDER BY 1",
        "SELECT abs(score - 50)::int, count(*) FROM {t} GROUP BY 1 ORDER BY 1 LIMIT 5",
        "SELECT trunc(score), count(*) FROM {t} GROUP BY 1 ORDER BY 1 LIMIT 5",
        "SELECT (score::int / 10) * 10 AS b, count(*) FROM {t} GROUP BY 1 ORDER BY 1",
        "SELECT ln(score + 1)::numeric(10,4), count(*) FROM {t} GROUP BY 1 ORDER BY 1 LIMIT 3",
        "SELECT power(severity, 2), sqrt(severity::float8), count(*) FROM {t} GROUP BY 1, 2 ORDER BY 1",
        "SELECT ts FROM {t} WHERE ts = (SELECT max(ts) FROM {t})",
        "SELECT e.tenant_id, (SELECT count(*) FROM {t} x WHERE x.tenant_id = e.tenant_id AND x.severity = 4) FROM tenants e ORDER BY 1",
        "SELECT * FROM {t} ORDER BY ts, event_id LIMIT 3",
        "SELECT count(*) FROM {t} WHERE net_src_ip = '10.0.1.1'::inet",
        "SELECT count(*) FROM {t} WHERE upper(kind) = 'IDS'",
        "SELECT initcap(kind), count(*) FROM {t} GROUP BY 1 ORDER BY 1",
        "SELECT left(message, 5), right(message, 4), count(*) FROM {t} GROUP BY 1, 2 ORDER BY 1, 2 LIMIT 5",
        "SELECT lpad(severity::text, 3, '0'), count(*) FROM {t} GROUP BY 1 ORDER BY 1",
        "SELECT reverse(kind), count(*) FROM {t} GROUP BY 1 ORDER BY 1",
        "SELECT translate(kind, 'aeiou', 'AEIOU'), count(*) FROM {t} GROUP BY 1 ORDER BY 1",
        "SELECT count(*) FROM {t} WHERE message SIMILAR TO 'Alert 1%'",
        "SELECT count(*) FROM {t} WHERE kind = ANY (ARRAY['fw', 'ids'])",
        "SELECT count(*) FROM {t} WHERE severity <> ALL (ARRAY[1, 2])",
        "SELECT encode(sha256(tenant_id::bytea), 'hex'), count(*) FROM {t} GROUP BY 1 ORDER BY 1",
        "SELECT date_trunc('week', ts), count(*) FROM {t} GROUP BY 1 ORDER BY 1",
        "SELECT date_trunc('month', ts AT TIME ZONE 'Europe/Sofia'), count(*) FROM {t} GROUP BY 1 ORDER BY 1",
        "SELECT to_timestamp(floor(extract(epoch FROM ts) / 3600) * 3600) AS h, count(*) FROM {t} GROUP BY 1 ORDER BY 1 LIMIT 5",
        "SELECT count(*) FROM {t} WHERE ts >= to_timestamp(1795000000.0::float8)",
        "SELECT count(*) FROM {t} WHERE ts < '2026-12-01T00:00:00.000Z'",
        "SELECT (extract(epoch FROM ts) * 1000)::bigint AS ms FROM {t} ORDER BY ts LIMIT 3",
        "SELECT ts::text, ts::date::text FROM {t} ORDER BY ts LIMIT 2",
        "SELECT event_id::text FROM {t} ORDER BY event_id LIMIT 3",
        "SELECT count(*), count(kind), count(DISTINCT kind), approx_count_distinct(kind) FROM {t}",
    ];
    let (mut good, mut bad) = (0, Vec::new());
    for q in queries {
        let want = rows_or_error(&db, &mut s, &q.replace("{t}", "gr")).await;
        let got = rows_or_error(&db, &mut s, &q.replace("{t}", "gc")).await;
        match (&want, &got) {
            (Err(_), _) => eprintln!("SURVEY ROWFAIL {q}\n      {}", want.as_ref().err().unwrap().chars().take(200).collect::<String>()),
            (Ok(a), Ok(b)) if a == b => good += 1,
            (Ok(_), Ok(_)) => bad.push(format!("DIFF {q}")),
            (Ok(_), Err(e)) => bad.push(format!("FAIL {q}\n      {}", e.chars().take(220).collect::<String>())),
        }
    }
    for b in &bad {
        eprintln!("SURVEY {b}");
    }
    eprintln!("SURVEY {good} alike, {} not", bad.len());
}

/// A statement's rows as text, or its error.
async fn rows_or_error(db: &Arc<Database>, s: &mut Session, sql: &str) -> Result<Rows, String> {
    use tokio::io::AsyncReadExt;
    Box::pin(execute_recorded(db, &mut s.state, &mut s.server, sql, &[], false, None)).await.map_err(|e| e.to_string())?;
    let mut out = Vec::new();
    loop {
        let kind = s.client.read_u8().await.unwrap();
        let len = s.client.read_i32().await.unwrap() as usize;
        let mut body = vec![0u8; len - 4];
        s.client.read_exact(&mut body).await.unwrap();
        match kind {
            b'D' => {
                let n = i16::from_be_bytes([body[0], body[1]]) as usize;
                let mut at = 2;
                let mut row = Vec::with_capacity(n);
                for _ in 0..n {
                    let l = i32::from_be_bytes(body[at..at + 4].try_into().unwrap());
                    at += 4;
                    if l < 0 {
                        row.push(None);
                    } else {
                        row.push(Some(String::from_utf8_lossy(&body[at..at + l as usize]).into_owned()));
                        at += l as usize;
                    }
                }
                out.push(row);
            }
            b'C' => return Ok(out),
            b'E' => {
                let message = String::from_utf8_lossy(&body).replace('\0', " ");
                return Err(message);
            }
            _ => {}
        }
    }
}

/// A WITH item named like the table it reads reads the table, on a
/// column-only table and a row table alike.
#[tokio::test(flavor = "multi_thread")]
async fn a_with_item_named_like_its_own_table_reads_the_table() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    let columns = "ts TIMESTAMPTZ NOT NULL, tenant_id TEXT NOT NULL, n INT, message TEXT";
    ok(&db, &mut s, &format!("CREATE ANALYTICS TABLE wc ({columns}) WITH (partition_interval = '1 month', partition_by = 'tenant_id', partitions = 2, row_group_size = 1024, column_only_after = '0')")).await;
    ok(&db, &mut s, &format!("CREATE TABLE wr ({columns})")).await;
    for t in ["wc", "wr"] {
        ok(&db, &mut s, &format!(
            "INSERT INTO {t} SELECT TIMESTAMPTZ '2026-12-12 00:00:00+00' + (i || ' minutes')::interval, 't' || (i % 2), i, 'm ' || i FROM generate_series(1, 2000) i")).await;
    }
    for t in ["wr", "wc"] {
        for q in [
            format!("WITH {t} AS (SELECT * FROM {t} WHERE n < 100) SELECT count(*) FROM {t}"),
            format!("WITH {t} AS (SELECT * FROM {t}) SELECT count(*) FROM {t} WHERE message LIKE 'm 1%'"),
            format!("WITH {t} AS MATERIALIZED (SELECT n FROM {t} WHERE n % 10 = 0) SELECT sum(n) FROM {t}"),
        ] {
            let want = if q.contains("n < 100") { "99" } else if q.contains("LIKE") { "1111" } else { "201000" };
            let got = rows_or_error(&db, &mut s, &q).await;
            assert_eq!(got.as_ref().map(|r| r.iter().map(|x| x.iter().map(|c| c.clone().unwrap_or_default()).collect::<Vec<_>>().join(",")).collect::<Vec<_>>().join(";")).map_err(|e| e.clone()), Ok(want.to_string()), "{q}");
        }
    }
}

/// What the columnar engine does not run on a column-only table is run by
/// the row executor over a copy of the columns it reads, or, where the table
/// has more rows than are copied, over the table itself: the row table's
/// answers and errors.
#[tokio::test(flavor = "multi_thread")]
async fn a_statement_the_engine_declines_on_a_column_only_table_runs_over_a_copy() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    let columns = "ts TIMESTAMPTZ NOT NULL, tenant_id TEXT NOT NULL, n INT, message TEXT, score DOUBLE PRECISION, d DATE";
    ok(&db, &mut s, &format!("CREATE ANALYTICS TABLE fc ({columns}) WITH (partition_interval = '1 month', partition_by = 'tenant_id', partitions = 2, row_group_size = 1024, column_only_after = '0')")).await;
    ok(&db, &mut s, &format!("CREATE TABLE fr ({columns})")).await;
    ok(&db, &mut s, "CREATE TABLE ften (tenant_id TEXT PRIMARY KEY, name TEXT)").await;
    ok(&db, &mut s, "INSERT INTO ften VALUES ('t0', 'Zero'), ('t1', 'One')").await;
    for t in ["fc", "fr"] {
        ok(&db, &mut s, &format!(
            "INSERT INTO {t} SELECT TIMESTAMPTZ '2026-12-12 00:00:00+00' + (i * 613 || ' seconds')::interval, 't' || (i % 2), i, \
             CASE WHEN i % 7 = 0 THEN NULL ELSE 'Alert ' || i || CASE WHEN i % 3 = 0 THEN ' SCAN port' ELSE ' login ok' END END, \
             (i % 1000) / 7.0, DATE '2026-12-01' + (i % 40) FROM generate_series(1, 3000) i")).await;
    }
    let queries = [
        "SELECT to_char(ts, 'YYYY-MM-DD HH24'), count(*) FROM {t} GROUP BY 1 ORDER BY 1 LIMIT 5",
        "SELECT count(*) FROM {t} WHERE message ~ 'SCAN'",
        "SELECT md5(message) FROM {t} WHERE n < 5 ORDER BY n",
        "SELECT count(*) FROM {t} WHERE n = ANY(ARRAY[1, 2, 3, 500])",
        "SELECT x.name, (SELECT count(*) FROM {t} g WHERE g.tenant_id = x.tenant_id) FROM ften x ORDER BY 1",
        "SELECT lpad(n::text, 6, '0'), reverse(message) FROM {t} WHERE n < 4 ORDER BY n",
        "WITH w AS (SELECT n, message FROM {t} WHERE n < 50) SELECT count(*), max(n) FROM w WHERE message ~* 'scan'",
        "SELECT tenant_id, round(corr(score, n)::numeric, 8), round(covar_samp(score, n)::numeric, 4), round(regr_slope(score, n)::numeric, 8), \
         regr_count(score, n), round(regr_r2(score, n)::numeric, 8) FROM {t} GROUP BY 1 ORDER BY 1",
        "SELECT round(corr(a, b)::numeric, 8) FROM (SELECT date_trunc('hour', ts) h, count(*)::float8 a, sum(n)::float8 b FROM {t} GROUP BY 1) x",
        "SELECT tenant_id, length(string_agg(message, '|')), count(*) FROM {t} GROUP BY 1 ORDER BY 1",
        "SELECT length(string_agg(DISTINCT tenant_id, ',')), length(string_agg(DISTINCT d::text, ',')) FROM {t}",
        "SELECT power(n, 2), sqrt(score), initcap(message), translate(message, 'aeo', 'AEO'), concat_ws('-', tenant_id, n) FROM {t} WHERE n < 6 ORDER BY n",
        "SELECT count(*) FROM {t} WHERE tenant_id <> ALL(ARRAY['t0']) AND message !~ 'login'",
        "SELECT to_char(d, 'Mon DD YYYY'), to_char(ts, 'YYYY-MM-DD\"T\"HH24:MI'), count(*) FROM {t} GROUP BY 1, 2 ORDER BY 1, 2 LIMIT 20",
    ];
    // The engine's own since: date_bin, date - date, AT TIME ZONE 'UTC',
    // CURRENT_DATE.
    let own = [
        "SELECT date_bin(interval '15 minutes', ts, TIMESTAMPTZ '2026-12-01 00:07:00+00') b, count(*), sum(n) FROM {t} GROUP BY 1 ORDER BY 1 LIMIT 8",
        "SELECT date_bin('1 day', ts, TIMESTAMP '2001-01-01 06:00:00') b, count(*) FROM {t} GROUP BY 1 ORDER BY 1",
        "SELECT d - DATE '2026-12-01' AS days, count(*) FROM {t} GROUP BY 1 ORDER BY 1 LIMIT 6",
        "SELECT (ts AT TIME ZONE 'UTC')::text, ts AT TIME ZONE 'utc' FROM {t} WHERE n < 4 ORDER BY n",
        "SELECT count(*) FROM {t} WHERE d < CURRENT_DATE AND d - CURRENT_DATE < 100000",
        "SELECT bit_or(n), bit_and(n + 1024), bit_xor(n), tenant_id FROM {t} GROUP BY tenant_id ORDER BY tenant_id",
        "SELECT count(*) FROM {t} WHERE message LIKE '%5!_%' ESCAPE '!' OR message LIKE 'Alert 1#%' ESCAPE '#'",
        "SELECT tenant_id, extract(epoch FROM max(ts) - min(ts)), extract(epoch FROM max(ts) - TIMESTAMPTZ '2026-12-01 00:00:00+00') FROM {t} GROUP BY 1 ORDER BY 1",
        "SELECT count(*) FROM {t} WHERE ts - TIMESTAMPTZ '2026-12-12 00:00:00+00' > interval '2 days 3 hours' AND now() - ts < interval '400 days'",
        "SELECT count(*) FROM {t} WHERE message SIMILAR TO 'Alert (1|2)%' AND message NOT SIMILAR TO '%[0-9]{3,} SCAN%'",
        "SELECT count(*), count(*) FILTER (WHERE tenant_id SIMILAR TO 't_') FROM {t} WHERE message SIMILAR TO '%#_%' ESCAPE '#' OR message SIMILAR TO 'Alert [5-7]+ login ok'",
    ];
    alike(&db, &mut s, "fr", &["fc"], &own).await;
    let before = crate::core::columnar::exec::DECLINED.load(std::sync::atomic::Ordering::Relaxed);
    alike(&db, &mut s, "fr", &["fc"], &queries).await;
    // PostgreSQL's own error, not the engine's refusal.
    let e = failed(&db, &mut s, "SELECT count(*) FROM fc WHERE message = 5").await;
    assert!(!e.contains("column-only"), "{e}");
    // Too large to be copied: scanned.
    crate::core::columnar::exec::fallback::scanned_for_tests().lock().unwrap().insert("fc".into());
    alike(&db, &mut s, "fr", &["fc"], &own).await;
    alike(&db, &mut s, "fr", &["fc"], &queries).await;
    crate::core::columnar::exec::fallback::scanned_for_tests().lock().unwrap().remove("fc");
    assert!(crate::core::columnar::exec::DECLINED.load(std::sync::atomic::Ordering::Relaxed) > before);
}

/// A continuous materialized view over an analytics table, by time alone and
/// by a `partition_by` bucket and time: the answers of its query, before and
/// after a refresh, and after rows are added.
#[tokio::test(flavor = "multi_thread")]
async fn a_continuous_view_over_an_analytics_table_answers_as_its_query() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    let columns = "ts TIMESTAMPTZ NOT NULL, tenant_id TEXT NOT NULL, class_uid INT, n INT";
    ok(&db, &mut s, &format!("CREATE ANALYTICS TABLE rb ({columns}) WITH (partition_interval = '1 month', partition_by = 'tenant_id', partitions = 4, column_only_after = '0')")).await;
    ok(&db, &mut s, &format!("CREATE ANALYTICS TABLE rt ({columns}) WITH (partition_interval = '1 month')")).await;
    let load = |t: &str, from: i64| {
        format!(
            "INSERT INTO {t} SELECT TIMESTAMPTZ '2026-10-20 00:00:00+00' + (i * 1907 || ' seconds')::interval, 't' || (i % 7), i % 5, i \
             FROM generate_series({from}, {}) i",
            from + 2999
        )
    };
    for t in ["rb", "rt"] {
        ok(&db, &mut s, &load(t, 1)).await;
        ok(&db, &mut s, &format!(
            "CREATE MATERIALIZED VIEW {t}_h WITH (refresh = 'continuous') AS SELECT time_bucket('1 day', ts) AS d, tenant_id, class_uid, \
             count(*) AS c, sum(n) AS total, max(n) AS most FROM {t} GROUP BY 1, 2, 3")).await;
    }
    let check = |t: &'static str| {
        (
            format!("SELECT d, tenant_id, class_uid, c, total, most FROM {t}_h ORDER BY 1, 2, 3"),
            format!("SELECT time_bucket('1 day', ts), tenant_id, class_uid, count(*), sum(n), max(n) FROM {t} GROUP BY 1, 2, 3 ORDER BY 1, 2, 3"),
        )
    };
    for round in 0..3 {
        for t in ["rb", "rt"] {
            let (view, query) = check(t);
            let want = pg_rows(&db, &mut s, &query).await;
            assert!(want.len() > 100, "{t}: {}", want.len());
            assert_eq!(pg_rows(&db, &mut s, &view).await, want, "{t}, round {round}");
        }
        match round {
            0 => {
                for t in ["rb", "rt"] {
                    ok(&db, &mut s, &format!("REFRESH MATERIALIZED VIEW {t}_h")).await;
                }
            }
            _ => {
                for t in ["rb", "rt"] {
                    ok(&db, &mut s, &load(t, 3000 * round + 1)).await;
                    if round == 2 {
                        ok(&db, &mut s, &format!("REFRESH MATERIALIZED VIEW {t}_h")).await;
                    }
                }
            }
        }
    }
}

/// Two unaliased items with one label (`to_char` twice): `ORDER BY 2` sorts by
/// the second, as the same query with aliases does. It sorted by the first.
#[tokio::test(flavor = "multi_thread")]
async fn an_ordinal_names_its_item_when_two_items_share_a_label() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE op (ts TIMESTAMPTZ NOT NULL, d DATE, n INT)").await;
    ok(&db, &mut s, "INSERT INTO op SELECT TIMESTAMPTZ '2026-12-12 00:00:00+00' + (i * 613 || ' seconds')::interval, DATE '2026-12-01' + (i % 40), i FROM generate_series(1, 3000) i").await;
    let a = "to_char(d, 'Mon DD YYYY')";
    let b = "to_char(ts, 'YYYY-MM-DD\"T\"HH24:MI')";
    for (by_position, by_alias) in [
        (
            format!("SELECT {a}, {b}, count(*) FROM op GROUP BY 1, 2 ORDER BY 1, 2 LIMIT 5"),
            format!("SELECT {a} x, {b} y, count(*) FROM op GROUP BY 1, 2 ORDER BY x, y LIMIT 5"),
        ),
        (
            format!("SELECT {a}, {b}, count(*) FROM op GROUP BY 1, 2 ORDER BY 2 DESC, 1 LIMIT 5"),
            format!("SELECT {a} x, {b} y, count(*) FROM op GROUP BY 1, 2 ORDER BY y DESC, x LIMIT 5"),
        ),
        (
            format!("SELECT {a}, {b} FROM op ORDER BY 1, 2 LIMIT 5"),
            format!("SELECT {a} x, {b} y FROM op ORDER BY x, y LIMIT 5"),
        ),
    ] {
        let got = rows_or_error(&db, &mut s, &by_position).await;
        let want = rows_or_error(&db, &mut s, &by_alias).await;
        assert!(want.is_ok(), "{by_alias}: {want:?}");
        assert_eq!(got, want, "{by_position}");
    }
}

/// Over a join, a GROUP BY expression groups (`coalesce(n.name, '?')`,
/// `g::date`): it was refused, and its comma cut the key in two. And a row
/// value is counted distinct: `count(DISTINCT (a, b))`.
#[tokio::test(flavor = "multi_thread")]
async fn a_join_groups_by_an_expression_and_a_row_is_counted_distinct() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE ge (id INT, tenant_id INT, kind TEXT, ts TIMESTAMPTZ)").await;
    ok(&db, &mut s, "CREATE TABLE gn (id INT, name TEXT)").await;
    ok(&db, &mut s, "INSERT INTO ge SELECT i, i % 5, 'k' || (i % 3), TIMESTAMPTZ '2026-12-01 00:00:00+00' + (i || ' hours')::interval FROM generate_series(1, 200) i").await;
    ok(&db, &mut s, "INSERT INTO ge VALUES (201, NULL, 'null', NULL), (202, NULL, NULL, NULL), (203, NULL, NULL, NULL)").await;
    ok(&db, &mut s, "INSERT INTO gn VALUES (1, 'one'), (2, 'two')").await;
    let rows = |r: &[&[&str]]| -> Result<Rows, String> {
        Ok(r.iter().map(|row| row.iter().map(|c| Some(c.to_string())).collect()).collect())
    };
    assert_eq!(
        rows_or_error(&db, &mut s, "SELECT coalesce(n.name, '?') nm, count(*) FROM ge e LEFT JOIN gn n ON n.id = e.tenant_id GROUP BY coalesce(n.name, '?') ORDER BY 1").await,
        rows(&[&["?", "123"], &["one", "40"], &["two", "40"]])
    );
    assert_eq!(
        rows_or_error(&db, &mut s, "SELECT upper(COALESCE(n.name,'?')), count(*) FROM ge e LEFT JOIN gn n ON n.id = e.tenant_id GROUP BY 1 ORDER BY 2, 1").await,
        rows(&[&["ONE", "40"], &["TWO", "40"], &["?", "123"]])
    );
    assert_eq!(
        rows_or_error(&db, &mut s, "SELECT g::date, count(e.id) FROM generate_series(TIMESTAMPTZ '2026-12-01 00:00:00+00', TIMESTAMPTZ '2026-12-03 00:00:00+00', interval '1 day') g LEFT JOIN ge e ON e.ts >= g AND e.ts < g + interval '1 day' GROUP BY g::date ORDER BY 1").await,
        rows(&[&["2026-12-01", "23"], &["2026-12-02", "24"], &["2026-12-03", "24"]])
    );
    // 15 pairs of (i % 5, i % 3), the pair (NULL, 'null'), and (NULL, NULL)
    // once: a row of NULLs is a value, counted once.
    assert_eq!(rows_or_error(&db, &mut s, "SELECT count(DISTINCT (tenant_id, kind)) FROM ge").await, rows(&[&["17"]]));
    assert_eq!(
        rows_or_error(&db, &mut s, "SELECT kind, count(DISTINCT (tenant_id, kind)) FROM ge WHERE id <= 200 GROUP BY kind ORDER BY kind").await,
        rows(&[&["k0", "5"], &["k1", "5"], &["k2", "5"]])
    );
}

#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn zz_native_probe() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE ANALYTICS TABLE np (ts TIMESTAMPTZ NOT NULL, n INT, d DATE) WITH (partition_interval = '1 month', row_group_size = 1024, column_only_after = '0')").await;
    ok(&db, &mut s, "INSERT INTO np SELECT TIMESTAMPTZ '2026-12-12 00:00:00+00' + (i * 613 || ' seconds')::interval, i, DATE '2026-12-01' + (i % 40) FROM generate_series(1, 3000) i").await;
    ok(&db, &mut s, "CREATE TABLE npr (ts TIMESTAMPTZ NOT NULL, n INT, d DATE)").await;
    ok(&db, &mut s, "INSERT INTO npr SELECT TIMESTAMPTZ '2026-12-12 00:00:00+00' + (i * 613 || ' seconds')::interval, i, DATE '2026-12-01' + (i % 40) FROM generate_series(1, 3000) i").await;
    for q in [
        "SELECT count(*) FROM np WHERE n::text SIMILAR TO '(1|2)%'",
        "SELECT bit_or(n), bit_xor(n) FROM np",
        "SELECT extract(epoch FROM max(ts) - min(ts)) FROM np",
        "SELECT count(*) FROM np WHERE ts - TIMESTAMPTZ '2026-12-12 00:00:00+00' > interval '2 days'",
        "SELECT count(*) FROM np WHERE n::text LIKE '1!_%' ESCAPE '!'",
        "SELECT count(*) FROM np WHERE n::text SIMILAR TO '(1|2)%'",
        "SELECT greatest(n::text, 'm'), least(d::text, '2026-12-10') FROM np WHERE n < 3 ORDER BY n",
        "SELECT encode(sha256(n::text::bytea), 'hex') FROM np WHERE n < 3 ORDER BY n",
        "SELECT d, array_agg(n ORDER BY n) FROM np WHERE n < 50 GROUP BY d ORDER BY d LIMIT 3",
        "SELECT max(ts) - min(ts) FROM np",
        "SELECT extract(epoch FROM max(ts) - min(ts)) FROM np",
        "SELECT age(TIMESTAMPTZ '2027-01-01 00:00:00+00', max(ts)) FROM np",
        "SELECT n, ts - lag(ts) OVER (ORDER BY ts) FROM np WHERE n < 4 ORDER BY n",
        "SELECT count(*) FILTER (WHERE n % 2 = 0), percentile_cont(0.5) WITHIN GROUP (ORDER BY n) FROM np",
        "SELECT to_char(ts, 'Dy'), count(*) FROM np GROUP BY 1 ORDER BY 1",
        "SELECT date_part('dow', ts), count(*) FROM np GROUP BY 1 ORDER BY 1",
        "SELECT n FROM np WHERE ts::date = DATE '2026-12-13' ORDER BY n LIMIT 2",
        "SELECT generate_series(1, 2), n FROM np WHERE n < 2",
        "SELECT json_build_object('n', n, 'd', d) FROM np WHERE n < 3 ORDER BY n",
        "SELECT n, row_number() OVER (PARTITION BY d ORDER BY ts DESC) FROM np WHERE n < 6 ORDER BY n",
        "SELECT stddev_samp(n), variance(n), bool_and(n > 0), bit_or(n) FROM np",
        "SELECT mode() WITHIN GROUP (ORDER BY d) FROM np",
        "SELECT count(*) FROM np WHERE ts BETWEEN now() - interval '30 days' AND now()",
        "SELECT n::numeric / 3, round(n / 7.0, 2) FROM np WHERE n < 3 ORDER BY n",
        "SELECT nullif(n % 3, 0), n / nullif(n % 3, 0) FROM np WHERE n < 4 ORDER BY n",
        "SELECT * FROM np ORDER BY ts DESC LIMIT 2 OFFSET 1",
        "SELECT d, count(*) FROM np GROUP BY ROLLUP (d) ORDER BY d NULLS FIRST LIMIT 2",
    ] {
        let before = crate::core::columnar::exec::DECLINED.load(std::sync::atomic::Ordering::Relaxed);
        let r = rows_or_error(&db, &mut s, q).await;
        let after = crate::core::columnar::exec::DECLINED.load(std::sync::atomic::Ordering::Relaxed);
        let want = rows_or_error(&db, &mut s, &q.replace(" np", " npr")).await;
        eprintln!("NATIVE declined={} alike={} {q}\n   -> {:?}\n   row {:?}", after - before, r == want, r, want);
    }
}

/// A declined statement over a column-only table and a row table: the copy
/// is narrowed by the statement's own conditions on the column-only table,
/// and the answer is a row table's.
#[tokio::test(flavor = "multi_thread")]
async fn a_copy_is_narrowed_by_the_statements_own_conditions() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    let columns = "ts TIMESTAMPTZ NOT NULL, event_id UUID NOT NULL, score DOUBLE PRECISION, note TEXT";
    ok(&db, &mut s, &format!("CREATE TABLE nc ({columns}) USING column_only")).await;
    ok(&db, &mut s, &format!("CREATE TABLE nr ({columns})")).await;
    ok(&db, &mut s, "CREATE TABLE nl (event_id UUID, seal TEXT)").await;
    for t in ["nc", "nr"] {
        ok(&db, &mut s, &format!("INSERT INTO {t} SELECT now() - (i || ' minutes')::interval, md5(i::text)::uuid, i * 0.1, 'n' || i FROM generate_series(1, 5000) i")).await;
    }
    ok(&db, &mut s, "INSERT INTO nl SELECT md5(i::text)::uuid, 's' || i FROM generate_series(1, 4000, 7) i").await;
    let before = crate::core::columnar::exec::fallback::NARROWED.load(std::sync::atomic::Ordering::Relaxed);
    let queries = [
        // (AT TIME ZONE another zone than UTC is the row executor's.)
        "SELECT e.event_id::text, (e.ts AT TIME ZONE 'Europe/Paris')::date, l.seal FROM {t} e JOIN nl l ON l.event_id = e.event_id WHERE e.ts > now() - interval '2 days' AND e.score < 300 ORDER BY 1",
        "SELECT count(*), max(ts AT TIME ZONE 'America/New_York') IS NOT NULL FROM {t} WHERE score > 100 AND note LIKE 'n1%'",
        "SELECT e.event_id::text, l.seal FROM {t} e, nl l WHERE l.event_id = e.event_id AND e.ts > now() - interval '1 day' AND (e.ts AT TIME ZONE 'Asia/Tokyo') IS NOT NULL ORDER BY 1 LIMIT 5",
    ];
    alike(&db, &mut s, "nr", &["nc"], &queries).await;
    let narrowed = crate::core::columnar::exec::fallback::NARROWED.load(std::sync::atomic::Ordering::Relaxed) - before;
    assert!(narrowed >= 3, "{narrowed} copies narrowed");
    // The join and IN of the report: the engine's own.
    alike(&db, &mut s, "nr", &["nc"], &[
        "SELECT e.event_id::text, e.score::text, l.seal FROM {t} e JOIN nl l ON l.event_id = e.event_id WHERE e.ts > now() - interval '2 days' ORDER BY 1 LIMIT 2",
        "SELECT event_id::text, score::text FROM {t} WHERE ts > now() - interval '2 days' AND event_id IN (SELECT event_id FROM nl) ORDER BY 1",
    ]).await;
}

/// A difference of the clock and a column compared with an interval, in a
/// WHERE: `now() - ts < interval '5 days'` was refused ("unknown column or
/// unsupported keyword 'now'"), though the select list computed it.
#[tokio::test(flavor = "multi_thread")]
async fn the_clock_less_a_column_is_compared_with_an_interval() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE nm (ts TIMESTAMPTZ NOT NULL, n INT)").await;
    ok(&db, &mut s, "INSERT INTO nm SELECT now() - (i || ' days')::interval - interval '1 hour', i FROM generate_series(1, 10) i").await;
    for (q, want) in [
        ("SELECT count(*) FROM nm WHERE now() - ts < interval '5 days'", "4"),
        ("SELECT count(*) FROM nm WHERE CURRENT_TIMESTAMP - ts < interval '5 days'", "4"),
        ("SELECT count(*) FROM nm WHERE n > 0 AND (now() - ts) >= interval '5 days'", "6"),
        ("SELECT count(*) FROM nm WHERE ts - now() > interval '-5 days'", "4"),
        ("SELECT count(*) FROM nm WHERE ts > now() - interval '5 days'", "4"),
    ] {
        assert_eq!(one(&db, &mut s, q).await, want, "{q}");
    }
}

/// `generate_series` in a select list is a row source: each row of the FROM
/// once for each value. It was "function 'generate_series' is not supported
/// yet" beside anything else.
#[tokio::test(flavor = "multi_thread")]
async fn a_series_in_a_select_list_repeats_its_row() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE sr (n INT, a INT, b INT)").await;
    ok(&db, &mut s, "INSERT INTO sr VALUES (1, 1, 3), (2, 5, 6), (3, 4, 2)").await;
    let rows = |r: &[&[&str]]| -> Result<Rows, String> {
        Ok(r.iter().map(|row| row.iter().map(|c| Some(c.to_string())).collect()).collect())
    };
    assert_eq!(
        rows_or_error(&db, &mut s, "SELECT n, generate_series(a, b) FROM sr ORDER BY 1, 2").await,
        rows(&[&["1", "1"], &["1", "2"], &["1", "3"], &["2", "5"], &["2", "6"]])
    );
    assert_eq!(rows_or_error(&db, &mut s, "SELECT generate_series(1, 2) AS g, 'x'").await, rows(&[&["1", "x"], &["2", "x"]]));
    assert_eq!(
        rows_or_error(&db, &mut s, "SELECT generate_series(TIMESTAMPTZ '2026-01-01 00:00:00+00', TIMESTAMPTZ '2026-01-03 00:00:00+00', interval '1 day')::date").await,
        rows(&[&["2026-01-01"], &["2026-01-02"], &["2026-01-03"]])
    );
    assert_eq!(rows_or_error(&db, &mut s, "SELECT n, generate_series(1, n) g FROM sr WHERE n > 1 ORDER BY n, g LIMIT 3").await, rows(&[&["2", "1"], &["2", "2"], &["3", "1"]]));
    // `unnest` there, beside a column named `n` (its expansion's position
    // column was `n` too: "column 'n' is ambiguous").
    assert_eq!(
        rows_or_error(&db, &mut s, "SELECT n, unnest(ARRAY[a, b]) FROM sr ORDER BY 1, 2").await,
        rows(&[&["1", "1"], &["1", "3"], &["2", "5"], &["2", "6"], &["3", "2"], &["3", "4"]])
    );
}

/// A difference of two timestamps is an interval the engine computes itself:
/// shown, sorted, grouped, compared with an interval constant (a month thirty
/// days) and taken apart by EXTRACT(EPOCH …), as the row executor does.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_interval_between_timestamps_is_computed_by_the_engine() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    let columns = "ts TIMESTAMPTZ NOT NULL, tenant_id TEXT NOT NULL, n INT, d DATE";
    ok(&db, &mut s, &format!("CREATE ANALYTICS TABLE ivc ({columns}) WITH (partition_interval = '1 month', partition_by = 'tenant_id', partitions = 2, row_group_size = 1024, column_only_after = '0')")).await;
    ok(&db, &mut s, &format!("CREATE TABLE ivr ({columns})")).await;
    ok(&db, &mut s, &format!("CREATE TABLE ivo_alone ({columns}) USING column_only")).await;
    for t in ["ivc", "ivr", "ivo_alone"] {
        ok(&db, &mut s, &format!(
            "INSERT INTO {t} SELECT TIMESTAMPTZ '2026-12-12 00:00:00+00' + (i * 613 || ' seconds')::interval + (i % 9 || ' microseconds')::interval, \
             't' || (i % 2), i, DATE '2026-12-01' + (i % 40) FROM generate_series(1, 3000) i")).await;
    }
    let queries = [
        "SELECT tenant_id, max(ts) - min(ts), min(ts - TIMESTAMPTZ '2026-12-11 23:00:00+00') FROM {t} GROUP BY 1 ORDER BY 1",
        "SELECT n, ts - TIMESTAMPTZ '2026-12-12 05:00:00+00' AS since, (ts - TIMESTAMPTZ '2026-12-12 05:00:00+00')::text FROM {t} WHERE n < 40 ORDER BY 2 DESC, 1 LIMIT 8",
        "SELECT ts - d, count(*) FROM {t} WHERE n < 30 GROUP BY 1 ORDER BY 1 LIMIT 5",
        "SELECT tenant_id, s FROM (SELECT tenant_id, max(ts) - min(ts) s FROM {t} GROUP BY 1) x WHERE s > interval '20 days' AND s < interval '1 mon' ORDER BY 1",
        "SELECT extract(epoch FROM ts - d), extract(epoch FROM d - ts) FROM {t} WHERE n < 4 ORDER BY n",
        "SELECT count(*) FROM {t} WHERE d - ts < interval '-11 days' AND ts - TIMESTAMPTZ '2026-12-12 00:00:00+00' >= interval '1 day 2 hours'",
        "SELECT ts - TIMESTAMPTZ '2026-12-12 00:00:00+00' AS s, count(*) FROM {t} WHERE n % 500 = 0 GROUP BY 1 ORDER BY 1 DESC",
        "SELECT n, ts - lag(ts) OVER (PARTITION BY tenant_id ORDER BY ts) FROM {t} WHERE n < 12 ORDER BY n",
        "SELECT (SELECT max(ts) - min(ts) FROM {t}), n FROM {t} WHERE n < 3 ORDER BY n",
        "SELECT count(*) FROM {t} WHERE ts - TIMESTAMPTZ '2026-12-12 00:00:00+00' < (SELECT max(ts) - min(ts) FROM {t} WHERE n < 200)",
    ];
    // Of ivo, the engine answers or the statement fails.
    crate::core::columnar::exec::fallback::refused_for_tests().lock().unwrap().insert("ivo_alone".into());
    alike(&db, &mut s, "ivr", &["ivc", "ivo_alone"], &queries).await;
    // (The row executor's HAVING compares aggregates themselves, not
    // expressions of them.)
    let having = "SELECT count(*) FROM (SELECT tenant_id FROM ivc GROUP BY 1 \
                  HAVING max(ts) - min(ts) > interval '20 days' AND max(ts) - min(ts) < interval '1 mon') x";
    assert_eq!(one(&db, &mut s, having).await, "2");
    let none = "SELECT count(*) FROM (SELECT tenant_id FROM ivc GROUP BY 1 HAVING max(ts) - min(ts) >= '1 mon') x";
    assert_eq!(one(&db, &mut s, none).await, "0");
    // A sum of intervals adds days and times apart: left to the row executor.
    let sum = "SELECT tenant_id, sum(ts - TIMESTAMPTZ '2026-12-12 00:00:00+00') FROM {t} GROUP BY 1 ORDER BY 1";
    alike(&db, &mut s, "ivr", &["ivc"], &[sum]).await;
    let e = failed(&db, &mut s, &sum.replace("{t}", "ivo_alone")).await;
    assert!(e.contains("does not run it"), "{e}");
}

/// A digest is a `bytea` the engine computes itself (by the row executor's
/// functions): shown as `\x…`, encoded, grouped and sorted byte by byte.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_digest_is_computed_by_the_engine() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    let columns = "tenant_id TEXT NOT NULL, n INT, message TEXT";
    ok(&db, &mut s, &format!("CREATE TABLE dgr ({columns})")).await;
    ok(&db, &mut s, &format!("CREATE TABLE dgo_alone ({columns}) USING column_only")).await;
    for t in ["dgr", "dgo_alone"] {
        ok(&db, &mut s, &format!(
            "INSERT INTO {t} SELECT 't' || (i % 3), i, CASE WHEN i % 7 = 0 THEN NULL ELSE 'Alert ' || i || CASE WHEN i % 4 = 0 THEN ' \\\\x41' ELSE ' ok' END END \
             FROM generate_series(1, 600) i")).await;
    }
    let queries = [
        "SELECT n, sha256(message::bytea), encode(sha256(message::bytea), 'hex') FROM {t} WHERE n < 9 ORDER BY n",
        "SELECT encode(sha512(tenant_id::bytea), 'base64'), count(*) FROM {t} GROUP BY 1 ORDER BY 1",
        "SELECT count(DISTINCT md5(message)), count(DISTINCT sha224(message::bytea)), count(DISTINCT sha384(convert_to(message, 'UTF8'))) FROM {t}",
        "SELECT decode(lpad(to_hex(n), 4, '0'), 'hex') AS b, n FROM {t} WHERE n < 300 AND n % 37 = 1 ORDER BY 1 DESC",
        "SELECT sha256(tenant_id::bytea) h, count(*) FROM {t} GROUP BY 1 ORDER BY 1",
        "SELECT (sha256(message::bytea))::text FROM {t} WHERE n = 4",
        "SELECT json_build_object('n', n, 'tenant', tenant_id, 'msg', message, 'big', n > 300) FROM {t} WHERE n < 8 ORDER BY n",
        "SELECT tenant_id, json_build_array(count(*), sum(n), max(message)) FROM {t} GROUP BY 1 ORDER BY 1",
        "SELECT json_build_object('o', json_build_object('k', n), 'a', json_build_array(n, n * 2)) FROM {t} WHERE n < 3 ORDER BY n",
        "SELECT json_build_object('half', round(n / 2.0, 2), 'p', n * 1.50, 'h', sha256(tenant_id::bytea)) FROM {t} WHERE n < 4 ORDER BY n",
    ];
    crate::core::columnar::exec::fallback::refused_for_tests().lock().unwrap().insert("dgo_alone".into());
    alike(&db, &mut s, "dgr", &["dgo_alone"], &queries).await;
    // Text that is no bytea: PostgreSQL's error.
    let e = failed(&db, &mut s, "SELECT count(*) FROM dgo_alone WHERE ('\\q' || message)::bytea IS NOT NULL").await;
    assert!(e.contains("22P02") && e.contains("bytea"), "{e}");
}

/// A declined statement over a partitioned analytics table: the parent's
/// read is one branch per partition, each copy narrowed by its branch's own
/// conditions, and a product (`3 * x`) is not every column.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn each_partition_copy_is_narrowed_by_its_branch() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    let extra: String = (1..=40).map(|i| format!(", c{i} TEXT")).collect();
    let columns = format!("ts TIMESTAMPTZ NOT NULL, device_id INT, class_uid INT{extra}");
    ok(&db, &mut s, &format!("CREATE ANALYTICS TABLE pnc ({columns}) WITH (partition_interval = '1 month', row_group_size = 1024, column_only_after = '0')")).await;
    ok(&db, &mut s, &format!("CREATE TABLE pnr ({columns})")).await;
    for t in ["pnc", "pnr"] {
        ok(&db, &mut s, &format!(
            "INSERT INTO {t} (ts, device_id, class_uid, c1, c40) SELECT TIMESTAMPTZ '2026-10-01 00:00:00+00' + (i * 900 || ' seconds')::interval, \
             i % 7, 2004 + i % 3, 'a' || i, 'z' FROM generate_series(1, 9000) i")).await;
    }
    let before = crate::core::columnar::exec::fallback::NARROWED.load(std::sync::atomic::Ordering::Relaxed);
    alike(&db, &mut s, "pnr", &["pnc"], &[
        "SELECT device_id, sum(3 * exp(0.5)), sum(3 * exp((extract(epoch FROM ts) - 1796000000) / 1000000.0)) FROM {t} \
         WHERE ts >= TIMESTAMPTZ '2026-11-20 00:00:00+00' AND class_uid = 2004 GROUP BY 1 ORDER BY 1",
    ]).await;
    let narrowed = crate::core::columnar::exec::fallback::NARROWED.load(std::sync::atomic::Ordering::Relaxed) - before;
    assert!(narrowed >= 2, "{narrowed} copies narrowed");
}

/// ORDER BY and window functions over more rows than there is room for put
/// rows in order in files and merge them (`columnar::exec::runs`): the
/// answers are a row table's. The tables' statements act as if little
/// memory were left (`room::forced_for_tests`). (Results are kept small: a test's answer of
/// more than about a megabyte stalls its pipe.)
#[tokio::test(flavor = "multi_thread")]
async fn sorts_and_windows_past_the_room_answer_as_a_row_table() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    fill(&db, &mut s, "sr", 8_000, 3).await;
    copy_of(&db, &mut s, "sc", "sr", "columnar").await;
    copy_of(&db, &mut s, "so_alone", "sr", "column_only").await;
    let queries = [
        "SELECT id FROM {t} ORDER BY price DESC, note, id",
        "SELECT id, left(note, 6), right(name, 2) FROM {t} ORDER BY note NULLS FIRST, id DESC",
        "SELECT id, substr(name, 2, 3) FROM {t} WHERE flag <> 'N' ORDER BY qty * 2 + id % 7, id",
        "SELECT id, d FROM {t} ORDER BY d DESC, name, id",
        "SELECT id, grp, row_number() OVER (PARTITION BY grp ORDER BY id), sum(qty) OVER (PARTITION BY grp ORDER BY id) FROM {t} ORDER BY id",
        "SELECT id, rank() OVER (PARTITION BY flag, grp % 4 ORDER BY price DESC), lag(price) OVER (PARTITION BY flag, grp % 4 ORDER BY price DESC, id) FROM {t} ORDER BY id",
    ];
    for t in ["sc", "so_alone"] {
        crate::core::columnar::exec::room::forced_for_tests().lock().unwrap().insert(t.to_string());
    }
    // A column-only table's statement the engine declined would fail.
    crate::core::columnar::exec::fallback::refused_for_tests().lock().unwrap().insert("so_alone".to_string());
    for q in queries {
        let want: Rows = pg_rows(&db, &mut s, &q.replace("{t}", "sr")).await;
        assert_eq!(want.len() > 1000, true, "{q}");
        for t in ["sc", "so_alone"] {
            let before = crate::core::columnar::exec::room::SPILLED.load(std::sync::atomic::Ordering::Relaxed);
            let got = pg_rows(&db, &mut s, &q.replace("{t}", t)).await;
            assert_eq!(got, want, "{t}: {q}");
            let after = crate::core::columnar::exec::room::SPILLED.load(std::sync::atomic::Ordering::Relaxed);
            assert!(after > before, "{t}: nothing went to a file: {q}");
        }
    }
}

/// Runs `sql` and gives its CommandComplete tag, or the error.
pub(super) async fn tag(db: &Arc<Database>, s: &mut Session, sql: &str) -> Result<String, String> {
    use tokio::io::AsyncReadExt;
    Box::pin(execute_recorded(db, &mut s.state, &mut s.server, sql, &[], false, None)).await.unwrap();
    loop {
        let kind = s.client.read_u8().await.unwrap();
        let len = s.client.read_i32().await.unwrap() as usize;
        let mut body = vec![0u8; len - 4];
        s.client.read_exact(&mut body).await.unwrap();
        match kind {
            b'C' => return Ok(String::from_utf8_lossy(&body).trim_end_matches('\0').to_string()),
            b'E' => return Err(String::from_utf8_lossy(&body).to_string()),
            _ => {}
        }
    }
}

/// `DELETE … WHERE` on a column-only table: the rows the condition holds for
/// go, out of its row groups and out of its row files, the rest stay, the
/// count is that of a row table's, and a block that is rolled back keeps them
/// all. Over a column-only analytics table by month with a uuid tenant, a
/// continuous view of it follows.
#[tokio::test(flavor = "multi_thread")]
async fn a_delete_with_a_condition_takes_its_rows_out_of_a_column_only_table() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    fill(&db, &mut s, "dr", 9_000, 3).await;
    copy_of(&db, &mut s, "do_", "dr", "column_only").await;
    // Rows that wait in the row files too.
    for i in 9_000..9_012 {
        for t in ["dr", "do_"] {
            ok(&db, &mut s, &format!("INSERT INTO {t} VALUES {}", row(i, 3))).await;
        }
    }
    let gone = [
        "grp = 3",
        "note IS NULL AND qty > 20",
        "id = 4243",
        "id = 9005",
        "d < DATE '2024-02-01' OR name LIKE 'name 1%'",
        "price > 100000",
        "flag = 'R' AND f BETWEEN 100 AND 400",
    ];
    for (n, cond) in gone.iter().enumerate() {
        if n == 2 {
            // Undone, nothing is gone.
            ok(&db, &mut s, "BEGIN").await;
            tag(&db, &mut s, &format!("DELETE FROM do_ WHERE {cond}")).await.unwrap();
            ok(&db, &mut s, "ROLLBACK").await;
        }
        let want = tag(&db, &mut s, &format!("DELETE FROM dr WHERE {cond}")).await.unwrap();
        let got = tag(&db, &mut s, &format!("DELETE FROM do_ WHERE {cond}")).await.unwrap();
        assert_eq!(got, want, "{cond}");
        alike(&db, &mut s, "dr", &["do_"], &QUERIES[..8]).await;
    }
    // By an alias.
    let want = tag(&db, &mut s, "DELETE FROM dr AS x WHERE x.grp = 5 AND x.note IS NOT NULL").await.unwrap();
    assert_eq!(tag(&db, &mut s, "DELETE FROM do_ x WHERE x.grp = 5 AND x.note IS NOT NULL").await.unwrap(), want);
    alike(&db, &mut s, "dr", &["do_"], &QUERIES[..8]).await;
    let some = "WHERE id % 500 = 5 RETURNING id, k, price, name, note, flag, d";
    let (mut want, mut got) = (pg_rows(&db, &mut s, &format!("DELETE FROM dr {some}")).await, pg_rows(&db, &mut s, &format!("DELETE FROM do_ {some}")).await);
    (want.sort(), got.sort());
    assert!(!want.is_empty() && want == got, "{want:?} {got:?}");
    alike(&db, &mut s, "dr", &["do_"], &QUERIES[..8]).await;

    let columns = "ts TIMESTAMPTZ NOT NULL, tenant_id UUID NOT NULL, class_uid INT, n INT";
    ok(&db, &mut s, &format!("CREATE ANALYTICS TABLE eb ({columns}) WITH (partition_interval = '1 month', column_only_after = '0')")).await;
    ok(&db, &mut s, &format!("CREATE TABLE er ({columns})")).await;
    let load = "SELECT TIMESTAMPTZ '2026-10-20 00:00:00+00' + (i * 1907 || ' seconds')::interval, \
                ('00000000-0000-4000-8000-' || lpad((i % 7)::text, 12, '0'))::uuid, i % 5, i FROM generate_series(1, 6000) i";
    for t in ["eb", "er"] {
        ok(&db, &mut s, &format!("INSERT INTO {t} {load}")).await;
    }
    ok(&db, &mut s, "CREATE MATERIALIZED VIEW eb_h WITH (refresh = 'continuous') AS SELECT time_bucket('1 hour', ts) AS h, tenant_id, count(*) AS c, sum(n) AS total FROM eb GROUP BY 1, 2").await;
    ok(&db, &mut s, "REFRESH MATERIALIZED VIEW eb_h").await;
    let view = "SELECT h, tenant_id, c, total FROM eb_h ORDER BY 1, 2";
    let source = "SELECT time_bucket('1 hour', ts), tenant_id, count(*), sum(n) FROM {t} GROUP BY 1, 2 ORDER BY 1, 2";
    for tenant in ["00000000-0000-4000-8000-000000000003", "00000000-0000-4000-8000-000000000005"] {
        let want = tag(&db, &mut s, &format!("DELETE FROM er WHERE tenant_id = '{tenant}'")).await.unwrap();
        let got = tag(&db, &mut s, &format!("DELETE FROM eb WHERE tenant_id = '{tenant}'")).await.unwrap();
        assert_eq!(got, want, "{tenant}");
        assert_ne!(want, "DELETE 0");
        let rows = pg_rows(&db, &mut s, &source.replace("{t}", "er")).await;
        assert_eq!(pg_rows(&db, &mut s, &source.replace("{t}", "eb")).await, rows, "{tenant}");
        assert_eq!(pg_rows(&db, &mut s, view).await, rows, "{tenant}: the view");
        assert_eq!(one(&db, &mut s, &format!("SELECT count(*) FROM eb WHERE tenant_id = '{tenant}'")).await, "0");
    }
}

/// Row groups a `DELETE … WHERE` dropped give their room in the segment file
/// back once no snapshot reads them, without waiting for the sweep; and so do
/// those a `DELETE` of every row dropped, all of it.
#[tokio::test(flavor = "multi_thread")]
async fn deleted_rows_give_their_room_back() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE rg (id BIGINT NOT NULL, t TEXT NOT NULL) USING column_only").await;
    for c in 0..3 {
        ok(&db, &mut s, &format!(
            "INSERT INTO rg SELECT i, repeat(md5(i::text), 8) FROM generate_series({}, {}) i", c * 20_000 + 1, c * 20_000 + 20_000)).await;
    }
    let Some(crate::core::database::relation::Relation::Plain(table)) = db.relation("rg") else { panic!("rg") };
    let end = || crate::core::columnar::store::segment_end(&table);
    let before = end().await;
    assert!(before > 8 << 20, "{before}");
    assert_eq!(tag(&db, &mut s, "DELETE FROM rg WHERE id % 3 <> 0").await.unwrap(), "DELETE 40000");
    let mut after = before;
    for _ in 0..100 {
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        after = end().await;
        if after < before / 2 {
            break;
        }
    }
    assert!(after < before / 2, "{before} -> {after}");
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM rg").await, "20000");
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM rg WHERE id % 3 <> 0").await, "0");
    assert_eq!(one(&db, &mut s, "SELECT sum(length(t)) FROM rg").await, "5120000");
    ok(&db, &mut s, "DELETE FROM rg").await;
    for _ in 0..100 {
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        if end().await == 0 {
            break;
        }
    }
    assert_eq!(end().await, 0);
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM rg").await, "0");
}

async fn partitions_of(db: &Arc<Database>, parent: &str) -> Vec<String> {
    crate::core::rql::declared_partitions::partition_names(db, parent, None).await.unwrap()
}

/// What a session does to its temporary table is done to no permanent table
/// of the same name. `DROP TABLE` of one dropped every partition of the
/// analytics table it shadowed, and forgot the files a column-only one had
/// taken; an `IMPORT` went into the permanent one.
#[tokio::test(flavor = "multi_thread")]
async fn a_temporary_table_leaves_the_permanent_one_of_its_name_alone() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    let columns = "ts TIMESTAMPTZ NOT NULL, v INT";
    ok(&db, &mut s, &format!("CREATE ANALYTICS TABLE tn ({columns}) WITH (partition_interval = '1 day')")).await;
    ok(&db, &mut s, "INSERT INTO tn VALUES ('2026-01-01', 1), ('2026-01-02', 2), ('2026-01-03', 3)").await;
    ok(&db, &mut s, &format!("CREATE TABLE tc ({columns}) USING column_only")).await;
    ok(&db, &mut s, "INSERT INTO tc VALUES ('2026-01-01', 1)").await;
    ok(&db, &mut s, "EXPORT CRDB FROM tc INTO tcp").await;
    ok(&db, &mut s, "IMPORT CRDB INTO tc FROM tcp ONCE").await;
    ok(&db, &mut s, "CREATE ROLE reader LOGIN").await;
    ok(&db, &mut s, "GRANT SELECT ON tn TO reader").await;
    let partitions = partitions_of(&db, "tn").await;
    assert_eq!(partitions.len(), 3);

    let mine = "CREATE TEMP TABLE tn (a INT, v INT)";
    let scripts: &[&[&str]] = &[
        &[mine, "INSERT INTO tn VALUES (1, 1)", "ALTER TABLE tn ADD COLUMN y INT", "CREATE INDEX tnx ON tn (v)", "TRUNCATE tn", "DROP TABLE tn"],
        &[mine, "DROP TABLE IF EXISTS tn CASCADE"],
        &["BEGIN", mine, "ALTER TABLE tn ADD COLUMN y INT", "DROP TABLE tn", "COMMIT"],
        &[mine, "BEGIN", "DROP TABLE tn", "COMMIT"],
        &[mine, "BEGIN", "DROP TABLE tn", "ROLLBACK", "DROP TABLE tn"],
        &[mine, "DO $$ BEGIN DROP TABLE tn; END $$"],
        &["CREATE TEMP TABLE tc (a INT)", "DROP TABLE tc"],
        &["CREATE TEMP TABLE tc (a INT)", "BEGIN", "DROP TABLE tc", "COMMIT"],
        &[mine, "ALTER TABLE tn RENAME TO elsewhere", "DROP TABLE elsewhere"],
    ];
    for script in scripts {
        for sql in *script {
            ok(&db, &mut s, sql).await;
        }
        assert_eq!(one(&db, &mut s, "SELECT sum(v) FROM tn").await, "6", "{script:?}");
        assert_eq!(partitions_of(&db, "tn").await, partitions, "{script:?}");
        let rights = crate::core::rql::privileges::load(&db, None).await.unwrap();
        assert!(rights.iter().any(|r| r.relation == "tn" && r.grantee == "reader"), "{script:?}: the grants went");
        ok(&db, &mut s, "IMPORT CRDB INTO tc FROM tcp ONCE").await;
        assert_eq!(one(&db, &mut s, "SELECT count(*) FROM tc").await, "2", "{script:?}: the file was taken again");
    }

    // A file goes into, and comes out of, the temporary table; `public.` is
    // the permanent one.
    ok(&db, &mut s, &format!("CREATE TEMP TABLE tc ({columns})")).await;
    ok(&db, &mut s, "CREATE TEMP TABLE pieces (seq INTEGER PRIMARY KEY, piece BYTEA NOT NULL)").await;
    ok(&db, &mut s, "INSERT INTO pieces SELECT seq, piece FROM tcp").await;
    for _ in 0..2 {
        ok(&db, &mut s, "IMPORT CRDB INTO tc FROM pieces").await;
    }
    ok(&db, &mut s, "IMPORT CRDB INTO public.tc FROM pieces").await;
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM tc").await, "2");
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM public.tc").await, "3");
    ok(&db, &mut s, "EXPORT CRDB FROM tc INTO tcp2 DRAIN").await;
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM tc").await, "0");
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM public.tc").await, "3");
    ok(&db, &mut s, "EXPORT CRDB FROM public.tc INTO tcp3 DRAIN").await;
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM public.tc").await, "0");

    // A partition's name is one too: what is routed to it goes to it.
    ok(&db, &mut s, &format!("CREATE TEMP TABLE {} ({columns})", partitions[0])).await;
    ok(&db, &mut s, "INSERT INTO tn VALUES ('2026-01-01', 10), ('2026-01-02', 20)").await;
    assert_eq!(one(&db, &mut s, "SELECT sum(v) FROM tn").await, "36");
    ok(&db, &mut s, "UPDATE tn SET v = v + 1").await;
    ok(&db, &mut s, "ALTER TABLE tn ADD COLUMN w INT").await;
    assert_eq!(one(&db, &mut s, "SELECT sum(v) FROM tn").await, "41");
    assert_eq!(one(&db, &mut s, &format!("SELECT count(*) FROM {}", partitions[0])).await, "0");
    ok(&db, &mut s, "TRUNCATE tn").await;
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM tn").await, "0");

    // The permanent table, named as such, goes with its partitions alone.
    ok(&db, &mut s, mine).await;
    ok(&db, &mut s, "INSERT INTO tn VALUES (7, 7)").await;
    ok(&db, &mut s, "DROP TABLE public.tn").await;
    assert_eq!(one(&db, &mut s, "SELECT v FROM tn").await, "7");
    assert!(!db.has_table("tn") && partitions.iter().all(|p| !db.has_table(p)));
    assert_eq!(one(&db, &mut s, &format!("SELECT count(*) FROM {}", partitions[0])).await, "0");
}

/// `ONCE` knows a table by one name, however it is written, renamed or
/// named by a partition; and the names earlier versions wrote are read.
#[tokio::test(flavor = "multi_thread")]
async fn a_file_is_taken_once_whatever_the_table_is_called() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    let columns = "ts TIMESTAMPTZ NOT NULL, v INT";
    ok(&db, &mut s, &format!("CREATE TABLE src ({columns}) USING column_only")).await;
    ok(&db, &mut s, "INSERT INTO src VALUES ('2026-01-01', 1)").await;
    for pieces in ["p1", "p2", "p3", "p4"] {
        ok(&db, &mut s, &format!("EXPORT CRDB FROM src INTO {pieces}")).await;
    }
    let count = |t: &str| format!("SELECT count(*) FROM {t}");

    ok(&db, &mut s, &format!("CREATE TABLE bill ({columns}) USING column_only")).await;
    for name in ["bill", "\"BILL\"", "public.\"Bill\"", "BILL"] {
        ok(&db, &mut s, &format!("IMPORT CRDB INTO {name} FROM p1 ONCE")).await;
        assert_eq!(one(&db, &mut s, &count("bill")).await, "1", "{name}");
    }
    // As an earlier version kept it: under the name one statement wrote.
    // (The names are read once: as after a restart.)
    let as_written = |name: &str, was: &str| format!("UPDATE __rdb_crdb_files SET tbl = '{name}', id = file_id || '/{name}' WHERE tbl = '{was}'");
    crate::core::rql::declared_partitions::rows(&db, &as_written("BILL", "bill"), None).await.unwrap();
    super::declared_partition_statements::crdb::forget_old_names(&db);
    ok(&db, &mut s, "IMPORT CRDB INTO bill FROM p1 ONCE").await;
    assert_eq!(one(&db, &mut s, &count("bill")).await, "1");
    ok(&db, &mut s, "ALTER TABLE bill RENAME TO \"Ledger\"").await;
    for name in ["\"Ledger\"", "\"LEDGER\""] {
        ok(&db, &mut s, &format!("IMPORT CRDB INTO {name} FROM p1 ONCE")).await;
        assert_eq!(one(&db, &mut s, &count("\"Ledger\"")).await, "1", "{name}");
    }

    // A partition's memory is the whole table's.
    ok(&db, &mut s, &format!("CREATE ANALYTICS TABLE ev ({columns}) WITH (partition_interval = '1 day')")).await;
    ok(&db, &mut s, "IMPORT CRDB INTO ev FROM p1 ONCE").await;
    let part = partitions_of(&db, "ev").await.remove(0);
    ok(&db, &mut s, &format!("IMPORT CRDB INTO {part} FROM p1 ONCE")).await;
    assert_eq!(one(&db, &mut s, &count("ev")).await, "1");
    ok(&db, &mut s, &format!("IMPORT CRDB INTO {part} FROM p2 ONCE")).await;
    ok(&db, &mut s, "IMPORT CRDB INTO ev FROM p2 ONCE").await;
    assert_eq!(one(&db, &mut s, &count("ev")).await, "2");
    // One an earlier version kept under the partition.
    crate::core::rql::declared_partitions::rows(&db, &as_written(&part, "ev"), None).await.unwrap();
    super::declared_partition_statements::crdb::forget_old_names(&db);
    ok(&db, &mut s, "IMPORT CRDB INTO ev FROM p2 ONCE").await;
    assert_eq!(one(&db, &mut s, &count("ev")).await, "2");
    // A table brings the files it took when it is attached.
    ok(&db, &mut s, &format!("CREATE TABLE apart ({columns}) USING columnar")).await;
    ok(&db, &mut s, "IMPORT CRDB INTO apart FROM p3 ONCE").await;
    ok(&db, &mut s, "UPDATE apart SET ts = '2026-02-01'").await;
    ok(&db, &mut s, "ALTER TABLE ev ATTACH PARTITION apart FOR VALUES FROM ('2026-02-01') TO ('2026-02-02')").await;
    for name in ["ev", "apart", part.as_str()] {
        ok(&db, &mut s, &format!("IMPORT CRDB INTO {name} FROM p3 ONCE")).await;
        assert_eq!(one(&db, &mut s, &count("ev")).await, "3", "{name}");
    }
    // Gone with the table.
    ok(&db, &mut s, "IMPORT CRDB INTO ev FROM p4 ONCE").await;
    ok(&db, &mut s, "DROP TABLE ev").await;
    ok(&db, &mut s, &format!("CREATE ANALYTICS TABLE ev ({columns}) WITH (partition_interval = '1 day')")).await;
    ok(&db, &mut s, "IMPORT CRDB INTO ev FROM p4 ONCE").await;
    assert_eq!(one(&db, &mut s, &count("ev")).await, "1");
}

/// A drain takes out exactly the rows it wrote: a write that is under way
/// when it starts is waited for, and is in the file. It locked the
/// partitioned table and not its partitions, wrote the value a row had and
/// deleted the one it was given since.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_drain_of_a_keyed_analytics_table_loses_no_upsert() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE ANALYTICS TABLE ch (ts TIMESTAMPTZ NOT NULL, k INT NOT NULL, n BIGINT NOT NULL, PRIMARY KEY (k, ts)) WITH (partition_interval = '1 day')").await;
    ok(&db, &mut s, "CREATE TABLE got (ts TIMESTAMPTZ, k INT, n BIGINT)").await;
    let upsert = |k: i64| {
        format!("INSERT INTO ch AS c VALUES ('2026-01-0{}', {k}, 1) ON CONFLICT (k, ts) DO UPDATE SET n = c.n + excluded.n", k % 3 + 1)
    };
    for k in 0..9 {
        ok(&db, &mut s, &upsert(k)).await;
    }
    // One write left open while the drain starts.
    let mut writer = session(&db);
    ok(&db, &mut writer, "BEGIN").await;
    ok(&db, &mut writer, &upsert(4)).await;
    let (db2, started) = (db.clone(), std::time::Instant::now());
    let drain = tokio::spawn(async move {
        let mut d = session(&db2);
        ok(&db2, &mut d, "EXPORT CRDB FROM ch INTO d0 DRAIN").await;
        started.elapsed()
    });
    tokio::time::sleep(std::time::Duration::from_millis(700)).await;
    ok(&db, &mut writer, "COMMIT").await;
    let took = tokio::time::timeout(std::time::Duration::from_secs(60), drain).await.expect("the drain ended").unwrap();
    assert!(took.as_millis() >= 600, "the drain did not wait: {took:?}");
    ok(&db, &mut s, "IMPORT CRDB INTO got FROM d0").await;
    assert_eq!(one(&db, &mut s, "SELECT count(*) || ' ' || sum(n) FROM got").await, "9 10");
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM ch").await, "0");

    // Many at once: what the files hold and what is left is what was written.
    let writers: Vec<_> = (0..3i64)
        .map(|w| {
            let db = db.clone();
            tokio::spawn(async move {
                let mut s = session(&db);
                let mut done = 0i64;
                for i in 0..150 {
                    let k = (i * 7 + w) % 9;
                    let sql = format!(
                        "INSERT INTO ch AS c VALUES ('2026-01-0{}', {k}, 1) ON CONFLICT (k, ts) DO UPDATE SET n = c.n + excluded.n", k % 3 + 1);
                    done += send(&db, &mut s, &sql).await.is_ok() as i64;
                }
                done
            })
        })
        .collect();
    let mut drains = 0;
    while !writers.iter().all(|w| w.is_finished()) || drains == 0 {
        drains += 1;
        if let Err(e) = send(&db, &mut s, &format!("EXPORT CRDB FROM ch INTO e{drains} DRAIN")).await {
            assert!(e.contains("40001") || e.contains("40P01"), "{e}");
            continue;
        }
        ok(&db, &mut s, &format!("IMPORT CRDB INTO got FROM e{drains}")).await;
        ok(&db, &mut s, &format!("DROP TABLE e{drains}")).await;
    }
    let mut wrote = 10;
    for w in writers {
        wrote += w.await.unwrap();
    }
    let total = one(&db, &mut s, "SELECT (SELECT coalesce(sum(n), 0) FROM ch) + (SELECT sum(n) FROM got)").await;
    assert_eq!(total, wrote.to_string(), "after {drains} drains");

    // Under a snapshot older than a write: refused, and nothing is gone.
    ok(&db, &mut s, &upsert(4)).await;
    let before = one(&db, &mut s, "SELECT sum(n) FROM ch").await.parse::<i64>().unwrap();
    ok(&db, &mut s, "BEGIN ISOLATION LEVEL REPEATABLE READ").await;
    one(&db, &mut s, "SELECT count(*) FROM ch").await;
    ok(&db, &mut writer, &upsert(4)).await;
    let e = failed(&db, &mut s, "EXPORT CRDB FROM ch INTO late DRAIN").await;
    assert!(e.contains("40001"), "{e}");
    ok(&db, &mut s, "ROLLBACK").await;
    assert_eq!(one(&db, &mut s, "SELECT sum(n) FROM ch").await, (before + 1).to_string());
}

/// `column_only_after` with an age is refused where `'0'` is: no partition
/// of such a table could ever change kind, and only the job's log said so.
#[tokio::test(flavor = "multi_thread")]
async fn column_only_after_is_refused_where_no_partition_could_become_one() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    let columns = "id BIGINT NOT NULL, ts TIMESTAMPTZ NOT NULL";
    // (A JSON column is no obstacle, but in a shadow table.)
    ok(&db, &mut s, &format!("CREATE ANALYTICS TABLE js ({columns}, j JSONB) WITH (column_only_after = '1 month')")).await;
    ok(&db, &mut s, &format!("CREATE ANALYTICS TABLE kd ({columns}, PRIMARY KEY (id, ts)) WITH (columnar_after = '1 day')")).await;
    // A key is none, nor another table that references it, whichever comes
    // first.
    let child = "CREATE TABLE kd_child (id BIGINT, ts TIMESTAMPTZ, FOREIGN KEY (id, ts) REFERENCES kd (id, ts))";
    ok(&db, &mut s, child).await;
    ok(&db, &mut s, "ALTER TABLE kd SET (column_only_after = '2 days')").await;
    ok(&db, &mut s, "DROP TABLE kd_child").await;
    ok(&db, &mut s, child).await;
    ok(&db, &mut s, "INSERT INTO kd VALUES (1, now())").await;
    ok(&db, &mut s, "INSERT INTO kd_child SELECT id, ts FROM kd").await;
    let e = failed(&db, &mut s, "INSERT INTO kd_child SELECT 2, ts FROM kd").await;
    assert!(e.contains("23503"), "{e}");
    ok(&db, &mut s, "ALTER TABLE kd SET (retention = '1 year')").await;
    ok(&db, &mut s, "ALTER TABLE kd RESET (column_only_after)").await;
    // The other way round: the setting first, then the key, or the index.
    ok(&db, &mut s, &format!("CREATE ANALYTICS TABLE ag ({columns}, v INT) WITH (partition_interval = '1 day', column_only_after = '2 days')")).await;
    ok(&db, &mut s, "INSERT INTO ag VALUES (1, now(), 1)").await;
    let e = failed(&db, &mut s, "CREATE INDEX agv ON ag (v)").await;
    assert!(e.contains("0A000") && e.contains("column_only_after"), "{e}");
    ok(&db, &mut s, "ALTER TABLE ag ADD COLUMN w INT").await;
    ok(&db, &mut s, "ALTER TABLE ag RESET (column_only_after)").await;
    ok(&db, &mut s, "ALTER TABLE ag ADD PRIMARY KEY (id, ts)").await;
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM ag").await, "1");
    // A table by time needs a time.
    let e = failed(&db, &mut s, "CREATE ANALYTICS TABLE nt (ts BIGINT NOT NULL, v INT)").await;
    assert!(e.contains("42P16") && e.contains("USING columnar"), "{e}");
    assert!(!db.has_table("nt"));
}

/// Joins whose keys repeat on both sides make far more pairs than either side
/// has rows, and hand them on a lot at a time (`keys::PAIRS`): no row is lost
/// or made twice where a lot ends, of any kind of join. The tables have
/// 180,000 and more pairs.
#[tokio::test(flavor = "multi_thread")]
async fn joins_with_many_pairs_answer_as_a_row_table() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE pr (id INT NOT NULL, a INT, v TEXT)").await;
    ok(&db, &mut s, "INSERT INTO pr SELECT g, CASE WHEN g % 50 = 0 THEN NULL ELSE g % 2 END, 'v' || g % 5 FROM generate_series(1, 600) g").await;
    for (t, using) in [("pc", "columnar"), ("po_alone", "column_only")] {
        ok(&db, &mut s, &format!("CREATE TABLE {t} (id INT NOT NULL, a INT, v TEXT) USING {using}")).await;
        ok(&db, &mut s, &format!("INSERT INTO {t} SELECT * FROM pr ORDER BY id")).await;
    }
    crate::core::columnar::exec::fallback::refused_for_tests().lock().unwrap().insert("po_alone".into());
    alike(
        &db,
        &mut s,
        "pr",
        &["pc", "po_alone"],
        &[
            "SELECT count(*), sum(x.id), sum(y.id) FROM {t} x JOIN {t} y ON x.a = y.a",
            "SELECT count(*), sum(x.id + y.id) FROM {t} x JOIN {t} y ON x.a = y.a AND x.id < y.id",
            "SELECT count(*), sum(x.id), sum(y.id), count(y.id) FROM {t} x LEFT JOIN {t} y ON x.a = y.a AND x.id < y.id - 100",
            "SELECT count(*), sum(x.id), sum(y.id), count(x.id), count(y.id) FROM {t} x FULL JOIN (SELECT * FROM {t} WHERE id < 500) y ON x.a = y.a",
            "SELECT x.v, count(*), sum(y.id) FROM {t} x JOIN {t} y ON x.v = y.v GROUP BY x.v ORDER BY x.v",
            "SELECT count(*), sum(id) FROM {t} x WHERE EXISTS (SELECT 1 FROM {t} y WHERE y.a = x.a AND y.id > x.id + 400)",
            "SELECT count(*), sum(id) FROM {t} x WHERE NOT EXISTS (SELECT 1 FROM {t} y WHERE y.a = x.a AND y.id > x.id + 400)",
            "SELECT count(*), sum(id) FROM {t} x WHERE EXISTS (SELECT 1 FROM {t} y WHERE y.a = x.a AND y.id < 20)",
            "SELECT count(*) FROM {t} x WHERE a NOT IN (SELECT a FROM {t} y WHERE y.id % 2 = 1 AND y.a IS NOT NULL)",
            "SELECT count(*), sum(x.id), min(y.id) FROM {t} x, {t} y WHERE x.id < y.id",
            "SELECT count(*), sum(x.id), min(y.id) FROM {t} x JOIN {t} y ON x.id > y.id + 250",
            "SELECT count(*), sum(x.id - y.m) FROM {t} x CROSS JOIN (SELECT max(id) AS m FROM {t}) y",
            "SELECT x.id, y.id FROM {t} x JOIN {t} y ON x.a = y.a AND x.id < y.id ORDER BY 1 DESC, 2 LIMIT 30",
        ],
    )
    .await;
    // As many as asked for, of many more.
    for t in ["pc", "po_alone"] {
        assert_eq!(pg_rows(&db, &mut s, &format!("SELECT x.id FROM {t} x, {t} y LIMIT 7 OFFSET 70000")).await.len(), 7);
        assert_eq!(pg_rows(&db, &mut s, &format!("SELECT x.id FROM {t} x JOIN {t} y ON x.a = y.a LIMIT 5")).await.len(), 5);
        assert_eq!(pg_rows(&db, &mut s, &format!("SELECT id FROM {t} LIMIT 10 OFFSET 595")).await.len(), 5);
    }
    // Two thousand rows to a key: six million pairs, of which one side is
    // never whole in memory.
    ok(&db, &mut s, "CREATE TABLE pm (id INT NOT NULL, a INT) USING column_only").await;
    ok(&db, &mut s, "INSERT INTO pm SELECT g, g FROM generate_series(1, 6000) g").await;
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM pm x JOIN pm y ON x.a % 3 = y.a % 3 AND x.id < y.id").await, "5997000");
}

/// A window whose frame's start moves takes the rows that leave it out of
/// what it added up, and answers as a row table does: sums, averages, counts,
/// the least and the greatest, of whole numbers, decimals of one and of many
/// scales, and doubles, with NULLs among them.
#[tokio::test(flavor = "multi_thread")]
async fn moving_window_frames_answer_as_a_row_table() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    let columns = "id INT NOT NULL, g INT NOT NULL, a INT, p NUMERIC(10,2), n NUMERIC, f DOUBLE PRECISION, t TEXT";
    ok(&db, &mut s, &format!("CREATE TABLE wr ({columns})")).await;
    let n = |i: i64| match i % 6 {
        0 => "NULL".to_string(),
        1 => format!("{i}"),
        2 => format!("{i}.5"),
        3 => format!("-{i}.1250"),
        4 => format!("{i}.000001"),
        _ => format!("0.{i}"),
    };
    let rows: Vec<String> = (1..=700i64)
        .map(|i| {
            let or_null = |k: i64, v: String| if i % k == 0 { "NULL".to_string() } else { v };
            format!(
                "({i}, {}, {}, {}, {}, {}, {})",
                i % 3,
                or_null(7, format!("{}", (i * 7919) % 1000 - 500)),
                or_null(11, format!("{}.{:02}", (i * 31) % 97, i % 100)),
                n(i),
                or_null(13, format!("{}.1", (i * 17) % 83)),
                or_null(5, format!("'t{}'", (i * 13) % 41)),
            )
        })
        .collect();
    ok(&db, &mut s, &format!("INSERT INTO wr VALUES {}", rows.join(", "))).await;
    for (t, using) in [("wc", "columnar"), ("wo_alone", "column_only")] {
        ok(&db, &mut s, &format!("CREATE TABLE {t} ({columns}) USING {using}")).await;
        ok(&db, &mut s, &format!("INSERT INTO {t} SELECT * FROM wr ORDER BY id")).await;
    }
    crate::core::columnar::exec::fallback::refused_for_tests().lock().unwrap().insert("wo_alone".into());
    for frame in [
        "ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING",
        "ROWS BETWEEN 5 PRECEDING AND CURRENT ROW",
        "ROWS BETWEEN 2 PRECEDING AND 3 FOLLOWING",
        "ROWS BETWEEN 4 FOLLOWING AND 9 FOLLOWING",
        "ROWS BETWEEN 9 PRECEDING AND 4 PRECEDING",
        "ROWS BETWEEN 1 FOLLOWING AND UNBOUNDED FOLLOWING",
    ] {
        for over in ["ORDER BY id", "PARTITION BY g ORDER BY id"] {
            let w = format!("OVER ({over} {frame})");
            let q = format!(
                "SELECT id, count(*) {w}, count(a) {w}, sum(a) {w}, min(a) {w}, max(a) {w}, sum(p) {w}, max(p) {w}, sum(n) {w}, \
                 min(n) {w}, sum(f) {w}, avg(f) {w}, min(t) {w}, max(t) {w} FROM {{t}} ORDER BY id"
            );
            let avg = format!("SELECT id, avg(a) {w}, avg(p) {w}, avg(n) {w}, first_value(a) {w}, last_value(a) {w} FROM {{t}} ORDER BY id");
            alike(&db, &mut s, "wr", &["wc", "wo_alone"], &[q.as_str(), avg.as_str()]).await;
        }
    }
}

/// In a block that failed, a query over columnar tables is refused as any
/// other is, whichever engine would have answered it.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_block_answers_no_columnar_query() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for (t, using) in [("bc", "columnar"), ("bo", "column_only")] {
        ok(&db, &mut s, &format!("CREATE TABLE {t} (id INT NOT NULL, v INT) USING {using}")).await;
        ok(&db, &mut s, &format!("INSERT INTO {t} SELECT g, g FROM generate_series(1, 100) g")).await;
        ok(&db, &mut s, "BEGIN").await;
        failed(&db, &mut s, "SELECT 1 / 0").await;
        for q in ["SELECT count(*) FROM {t}", "SELECT * FROM {t} WHERE id = 1", "WITH x AS (SELECT * FROM {t}) SELECT sum(v) FROM x"] {
            let e = failed(&db, &mut s, &q.replace("{t}", t)).await;
            assert!(e.contains("current transaction is aborted"), "{t}: {q}: {e}");
        }
        ok(&db, &mut s, "ROLLBACK").await;
        assert_eq!(one(&db, &mut s, &format!("SELECT count(*) FROM {t}")).await, "100");
    }
}

/// How many NULLs a column holds is told to who may read the column.
#[tokio::test(flavor = "multi_thread")]
async fn the_columns_view_counts_nulls_for_who_may_read_them() {
    use super::roles_tests::{act_as, roles};
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    roles(&db, &mut s, &["none", "some", "whole"]).await;
    fill(&db, &mut s, "cnr", 8_000, 3).await;
    copy_of(&db, &mut s, "cno", "cnr", "column_only").await;
    ok(&db, &mut s, "GRANT SELECT (note) ON cno TO some").await;
    ok(&db, &mut s, "GRANT SELECT ON cno TO whole").await;
    let ask = "SELECT column_name, nulls, encodings FROM pg_rdb_columnar_columns WHERE table_name = 'cno' ORDER BY column_name";
    let all = pg_rows(&db, &mut s, ask).await;
    assert!(all.len() > 2 && all.iter().all(|r| r[1].is_some()), "{all:?}");
    let blank = |but: &str| -> Rows {
        all.iter().map(|r| if r[0].as_deref() == Some(but) { r.clone() } else { vec![r[0].clone(), None, None] }).collect()
    };
    for policies in [false, true] {
        for (role, told) in [("none", blank("")), ("some", blank("note")), ("whole", all.clone())] {
            let told = if policies { blank("") } else { told };
            act_as(&mut s, Some(role));
            let viewer = crate::core::cancel::Viewer { user: role.to_string(), superuser: false };
            let shown = crate::core::cancel::VIEWER.scope(viewer, pg_rows(&db, &mut s, ask)).await;
            assert_eq!(shown, told, "{role}, policies: {policies}");
        }
        act_as(&mut s, None);
        ok(&db, &mut s, "ALTER TABLE cno ENABLE ROW LEVEL SECURITY").await;
    }
    let viewer = crate::core::cancel::Viewer { user: "rasterized".to_string(), superuser: true };
    assert_eq!(crate::core::cancel::VIEWER.scope(viewer, pg_rows(&db, &mut s, ask)).await, all);
}

/// A column-only table that cannot be opened is reported as that, not as a
/// statement the engine does not run: a wait for its lock that ended, and a
/// role without the right to it.
#[tokio::test(flavor = "multi_thread")]
async fn a_column_only_table_that_cannot_be_opened_says_why() {
    use super::roles_tests::{act_as, roles};
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    fill(&db, &mut s, "cwr", 100, 3).await;
    copy_of(&db, &mut s, "guard_cwo", "cwr", "column_only").await;
    // Answered by the engine, and by a copy for the row executor.
    let queries = ["SELECT count(*) FROM guard_cwo", "SELECT initcap(name) FROM guard_cwo WHERE id = 1"];
    let mut holder = session(&db);
    ok(&db, &mut holder, "BEGIN").await;
    ok(&db, &mut holder, "LOCK TABLE guard_cwo IN ACCESS EXCLUSIVE MODE").await;
    ok(&db, &mut s, "SET lock_timeout = 200").await;
    for sql in queries {
        let e = failed(&db, &mut s, sql).await;
        assert!(e.contains("55P03"), "{sql}: {e}");
    }
    ok(&db, &mut holder, "COMMIT").await;
    ok(&db, &mut s, "SET lock_timeout = 0").await;
    for sql in queries {
        ok(&db, &mut s, sql).await;
    }
    // The check of the text says nothing of the table: the open refuses it.
    // (But for the mode that refuses nothing.)
    if crate::core::rights::shadowing() {
        return;
    }
    roles(&db, &mut s, &["stranger"]).await;
    crate::core::rights::test_hooks::pass_over("guard_cwo");
    act_as(&mut s, Some("stranger"));
    for sql in queries {
        let e = failed(&db, &mut s, sql).await;
        assert!(e.contains("42501") && !e.contains("0A000"), "{sql}: {e}");
    }
}
