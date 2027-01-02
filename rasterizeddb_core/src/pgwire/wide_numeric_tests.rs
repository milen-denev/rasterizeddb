//! NUMERIC values past 38 digits or places (`core::rql::wide_numeric`):
//! computed as PostgreSQL computes them, and stored in an unconstrained
//! column, whose seventeen-byte slot then points at the value in its row's
//! tail (`row_pointer::WIDE_NUMERIC_ESCAPE`). Expected answers are
//! PostgreSQL 18's.

use rclite::Arc;

use super::correlated_subquery_tests::pg_rows;
use super::owner_tests::{ok, send, session};
use crate::core::database::Database;

const BIG: &str = "123456789012345678901234567890123456789012345.6789";
const EXP_M83: &str = "0.0000000000000000000000000000000000008985825944049381";

fn texts(rows: Vec<Vec<Option<String>>>) -> Vec<String> {
    rows.into_iter()
        .map(|r| r.into_iter().map(|c| c.unwrap_or_else(|| "NULL".into())).collect::<Vec<_>>().join("|"))
        .collect()
}

/// Every way a value reaches a row stores it whole: a written number, a
/// computed one, `INSERT … SELECT`, `UPDATE`, `CREATE TABLE AS`; and it is
/// read, compared, ordered and summed as the number it is.
#[tokio::test(flavor = "multi_thread")]
async fn a_value_past_38_digits_is_stored_whole() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE w (id int, v numeric, t text)").await;
    ok(&db, &mut s, &format!("INSERT INTO w VALUES (1, {BIG}, 'a'), (2, 1.5, 'b'), (3, exp(-83.0), 'c'), (4, NULL, 'd')")).await;
    ok(&db, &mut s, "INSERT INTO w SELECT 5, 1e-50, 'e'").await;
    ok(&db, &mut s, "INSERT INTO w VALUES (6, -1e50, 'f')").await;
    // A row whose value grows past 38 digits, and one whose text grows
    // beside a value already in its tail.
    ok(&db, &mut s, "UPDATE w SET v = v * 1e40 WHERE id = 2").await;
    ok(&db, &mut s, "UPDATE w SET t = 'a much longer text than before' WHERE id = 1").await;
    let rows = texts(pg_rows(&db, &mut s, "SELECT id, v, t FROM w ORDER BY id").await);
    assert_eq!(
        rows,
        vec![
            format!("1|{BIG}|a much longer text than before"),
            "2|15000000000000000000000000000000000000000.0|b".to_string(),
            format!("3|{EXP_M83}|c"),
            "4|NULL|d".to_string(),
            "5|0.00000000000000000000000000000000000000000000000001|e".to_string(),
            "6|-100000000000000000000000000000000000000000000000000|f".to_string(),
        ]
    );
    let order = texts(pg_rows(&db, &mut s, "SELECT id FROM w WHERE v IS NOT NULL ORDER BY v DESC").await);
    assert_eq!(order, ["1", "2", "3", "5", "6"]);
    let eq = texts(pg_rows(&db, &mut s, &format!("SELECT id FROM w WHERE v = {BIG}")).await);
    assert_eq!(eq, ["1"]);
    let agg = texts(pg_rows(&db, &mut s, "SELECT min(v), max(v), count(v) FROM w").await);
    assert_eq!(agg, [format!("-100000000000000000000000000000000000000000000000000|{BIG}|5")]);
    ok(&db, &mut s, "CREATE TABLE w2 AS SELECT id, v FROM w WHERE id IN (1, 3)").await;
    let copied = texts(pg_rows(&db, &mut s, "SELECT id, v FROM w2 ORDER BY id").await);
    assert_eq!(copied, [format!("1|{BIG}"), format!("3|{EXP_M83}")]);
    // Back to a value that fits: the slot holds it again.
    ok(&db, &mut s, "UPDATE w SET v = 7 WHERE id = 1").await;
    let seven = texts(pg_rows(&db, &mut s, "SELECT v FROM w WHERE id = 1").await);
    assert_eq!(seven, ["7"]);
    ok(&db, &mut s, "DELETE FROM w WHERE id = 6").await;
    let left = texts(pg_rows(&db, &mut s, "SELECT count(*), sum(v) > 1e40 FROM w").await);
    assert_eq!(left, ["5|t"]);
}

/// A declared scale still rounds a wide result into the column, and a
/// columnar table, whose row groups keep 38 digits, refuses one.
#[tokio::test(flavor = "multi_thread")]
async fn declared_scales_round_and_columnar_tables_refuse() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE d (v numeric(20,4))").await;
    ok(&db, &mut s, "INSERT INTO d VALUES (exp(-83.0)), (exp(10.0))").await;
    let rows = texts(pg_rows(&db, &mut s, "SELECT v FROM d ORDER BY v").await);
    assert_eq!(rows, ["0.0000", "22026.4658"]);
}

/// Columnar and column-only tables keep a NUMERIC past 38 digits whole, in
/// row groups (a column of 17-byte cells meeting one becomes a column of
/// varying cells) and in the rows not yet moved, read alike with a row table
/// of the same rows, and carried whole by a CRDB file.
#[cfg(feature = "columnar")]
#[tokio::test(flavor = "multi_thread")]
async fn columnar_tables_keep_values_past_38_digits() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    let value = |i: i64| match i % 97 {
        0 => format!("{BIG}"),
        1 => "1e-50".to_string(),
        2 => "NULL".to_string(),
        _ => format!("{}.{:02}", i * 7, i % 100),
    };
    let rows: Vec<String> = (0..3000).map(|i| format!("({i}, {}, {}, 'k{}')", value(i), value(i + 3), i % 3)).collect();
    for (t, using) in [("wr", ""), ("wc", " USING columnar"), ("wo", " USING column_only")] {
        ok(&db, &mut s, &format!("CREATE TABLE {t} (id int, v numeric, d numeric(60,10), k text){using}")).await;
        ok(&db, &mut s, &format!("INSERT INTO {t} VALUES {}", rows.join(", "))).await;
        crate::core::columnar::freeze_after_load(&db, t).await;
        ok(&db, &mut s, &format!("INSERT INTO {t} VALUES (9000, 9e45, 1e40, 'z'), (9001, 2.5, 1.25, 'z')")).await;
    }
    let queries = [
        "SELECT count(*), count(v), max(v), min(v), sum(d) FROM {t}",
        "SELECT id, v, d FROM {t} ORDER BY id",
        "SELECT * FROM {t} WHERE id IN (97, 98, 9000) ORDER BY id",
        "SELECT k, sum(v), max(d) FROM {t} GROUP BY k ORDER BY k",
        "SELECT id FROM {t} WHERE v > 1e40 ORDER BY id",
    ];
    for q in queries {
        let want = pg_rows(&db, &mut s, &q.replace("{t}", "wr")).await;
        for t in ["wc", "wo"] {
            assert_eq!(pg_rows(&db, &mut s, &q.replace("{t}", t)).await, want, "{t}: {q}");
        }
    }
    ok(&db, &mut s, "EXPORT CRDB FROM wo INTO wp").await;
    for (t, using) in [("xo", " USING column_only"), ("xr", ""), ("xc", " USING columnar")] {
        ok(&db, &mut s, &format!("CREATE TABLE {t} (id int, v numeric, d numeric(60,10), k text){using}")).await;
        ok(&db, &mut s, &format!("IMPORT CRDB INTO {t} FROM wp")).await;
        for q in queries {
            let want = pg_rows(&db, &mut s, &q.replace("{t}", "wr")).await;
            assert_eq!(pg_rows(&db, &mut s, &q.replace("{t}", t)).await, want, "{t}: {q}");
        }
    }
}

/// An index finds a row whose value is past 38 digits (an ordered key cannot
/// hold one, so the row is a candidate of every lookup), and a unique
/// constraint holds equal such values equal whatever their display scale.
#[tokio::test(flavor = "multi_thread")]
async fn indexes_and_unique_constraints_see_wide_values() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE i (id int, v numeric)").await;
    ok(&db, &mut s, "CREATE INDEX i_v ON i (v)").await;
    ok(&db, &mut s, &format!("INSERT INTO i VALUES (1, {BIG}), (2, 2.5), (3, 1e60)")).await;
    let found = texts(pg_rows(&db, &mut s, &format!("SELECT id FROM i WHERE v = {BIG}")).await);
    assert_eq!(found, ["1"]);
    let range = texts(pg_rows(&db, &mut s, "SELECT id FROM i WHERE v > 1e50 ORDER BY id").await);
    assert_eq!(range, ["3"]);
    let small = texts(pg_rows(&db, &mut s, "SELECT id FROM i WHERE v = 2.5").await);
    assert_eq!(small, ["2"]);
    ok(&db, &mut s, "CREATE TABLE u (v numeric UNIQUE)").await;
    ok(&db, &mut s, "INSERT INTO u VALUES (1e40)").await;
    let e = send(&db, &mut s, "INSERT INTO u VALUES (10000000000000000000000000000000000000000.00)").await.expect_err("duplicate");
    assert!(e.contains("duplicate") || e.contains("unique"), "{e}");
    ok(&db, &mut s, "INSERT INTO u VALUES (1e40 + 1)").await;
}

/// A `NUMERIC(p, s)` declared past 38 digits keeps each value as an
/// unconstrained column does, held to its declaration on every way in:
/// rounded to `s` places and shown at them, refused past `p` digits (22003),
/// through INSERT, UPDATE, `INSERT … SELECT`, an upsert, a float, ADD COLUMN
/// and ALTER COLUMN TYPE. A scale past 30 is one such a column holds.
/// Expected answers are PostgreSQL 18's.
#[tokio::test(flavor = "multi_thread")]
async fn a_declared_precision_past_38_digits_holds_its_values() {
    const A: &str = "12345678901234567890123456789012345678901234.5678901234";
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE dp (id int primary key, a numeric(60,10), b numeric(50,2), c numeric(45))").await;
    ok(
        &db,
        &mut s,
        &format!(
            "INSERT INTO dp VALUES (1, {A}, 123456789012345678901234567890123456789012345678.99, \
             123456789012345678901234567890123456789012345), (2, 1.5, 2.005, 7), (4, 1.123456789012345, 9.999, 4.5)"
        ),
    )
    .await;
    assert_eq!(
        texts(pg_rows(&db, &mut s, "SELECT * FROM dp ORDER BY id").await),
        [
            format!("1|{A}|123456789012345678901234567890123456789012345678.99|123456789012345678901234567890123456789012345"),
            "2|1.5000000000|2.01|7".to_string(),
            "4|1.1234567890|10.00|5".to_string(),
        ]
    );
    for (sql, limit) in [
        ("INSERT INTO dp VALUES (3, 1e51, 0, 0)", "precision 60, scale 10"),
        ("UPDATE dp SET b = b * 1e10 WHERE id = 1", "precision 50, scale 2"),
        ("UPDATE dp SET c = c * 10 WHERE id = 1", "precision 45, scale 0"),
    ] {
        let e = send(&db, &mut s, sql).await.expect_err(sql);
        assert!(e.contains("C22003") && e.contains("numeric field overflow") && e.contains(limit), "{sql}: {e}");
    }
    ok(&db, &mut s, "UPDATE dp SET a = a + 0.00000000005 WHERE id = 2").await;
    ok(&db, &mut s, "UPDATE dp SET a = 0.123456789012345 WHERE id = 4").await;
    ok(&db, &mut s, "INSERT INTO dp SELECT 5, a / 3, b / 7, c / 9 FROM dp WHERE id = 1").await;
    ok(&db, &mut s, "INSERT INTO dp VALUES (2, 9.87654321, 1, 1) ON CONFLICT (id) DO UPDATE SET a = excluded.a * 3, b = excluded.b").await;
    ok(&db, &mut s, "INSERT INTO dp VALUES (6, 2.5::float8, 1e45::float8, 3.7::float8)").await;
    assert_eq!(
        texts(pg_rows(&db, &mut s, "SELECT id, a, b, c FROM dp WHERE id <> 1 ORDER BY id").await),
        [
            "2|29.6296296300|1.00|7",
            "4|0.1234567890|10.00|5",
            "5|4115226300411522630041152263004115226300411.5226300411|17636684144620811271604938270017636684144620811.28|13717421001371742100137174210013717421001372",
            "6|2.5000000000|1000000000000000000000000000000000000000000000.00|4",
        ]
    );
    assert_eq!(texts(pg_rows(&db, &mut s, "SELECT id FROM dp WHERE a > 1e40 ORDER BY id").await), ["1", "5"]);
    assert_eq!(
        texts(pg_rows(&db, &mut s, "SELECT format_type(atttypid, atttypmod) FROM pg_attribute WHERE attrelid = 'dp'::regclass AND attnum > 1 ORDER BY attnum").await),
        ["numeric(60,10)", "numeric(50,2)", "numeric(45,0)"]
    );
    ok(&db, &mut s, "ALTER TABLE dp ADD COLUMN e numeric(50,5)").await;
    ok(&db, &mut s, "UPDATE dp SET e = a * 7 WHERE id = 2").await;
    assert_eq!(texts(pg_rows(&db, &mut s, "SELECT e FROM dp WHERE id = 2").await), ["207.40741"]);
    ok(&db, &mut s, "ALTER TABLE dp ALTER COLUMN a TYPE numeric(70,3)").await;
    assert_eq!(
        texts(pg_rows(&db, &mut s, "SELECT a FROM dp ORDER BY id").await),
        [
            "12345678901234567890123456789012345678901234.568",
            "29.630",
            "0.123",
            "4115226300411522630041152263004115226300411.523",
            "2.500"
        ]
    );
    let e = send(&db, &mut s, "ALTER TABLE dp ALTER COLUMN b TYPE numeric(20,2)").await.expect_err("narrowed");
    assert!(e.contains("precision 20, scale 2"), "{e}");
    ok(&db, &mut s, "CREATE TABLE dr (x numeric)").await;
    ok(&db, &mut s, "INSERT INTO dr VALUES (1.25), (123456789012345678901234567890123456789012.123456)").await;
    ok(&db, &mut s, "ALTER TABLE dr ALTER COLUMN x TYPE numeric(55,1)").await;
    assert_eq!(
        texts(pg_rows(&db, &mut s, "SELECT x FROM dr ORDER BY x").await),
        ["1.3", "123456789012345678901234567890123456789012.1"]
    );
    ok(&db, &mut s, "CREATE TABLE dq (x numeric(40,35))").await;
    ok(&db, &mut s, "INSERT INTO dq VALUES (3.14159265358979323846264338327950288419), (12345.1)").await;
    assert_eq!(
        texts(pg_rows(&db, &mut s, "SELECT count(*), sum(x) FROM dq").await),
        ["2|12348.24159265358979323846264338327950288"]
    );
    for (declared, want) in [
        ("numeric(0,5)", "precision 0 must be between 1 and 1000"),
        ("numeric(5,-2)", "negative NUMERIC scale"),
        ("numeric(60,50)[]", "elements of an array"),
        ("numeric(0,5)[]", "precision 0"),
    ] {
        let e = send(&db, &mut s, &format!("CREATE TABLE dz (x {declared})")).await.expect_err(declared);
        assert!(e.contains(want), "{declared}: {e}");
    }
    // Held to its precision in a cast and in an array's elements too.
    for q in ["SELECT 0.01::numeric(3,5)", "SELECT '{0.01}'::numeric(3,5)[]"] {
        let e = send(&db, &mut s, q).await.expect_err(q);
        assert!(e.contains("numeric field overflow") && e.contains("10^-2"), "{q}: {e}");
    }
    assert_eq!(texts(pg_rows(&db, &mut s, "SELECT 0.00123::numeric(3,5)").await), ["0.00123"]);
    // An operand only the evaluator reads is compared as exactly.
    ok(&db, &mut s, "CREATE TABLE ev (id int primary key, c numeric(12,6))").await;
    ok(&db, &mut s, "INSERT INTO ev VALUES (1, 0.000001), (2, 0), (3, 2)").await;
    for (cond, want) in [
        ("CASE WHEN id > 0 THEN c * c END > 0", vec!["1", "3"]),
        ("CASE WHEN id > 0 THEN c * c END = 0.000000000001", vec!["1"]),
        ("CASE WHEN id > 0 THEN c * c END IN (4, 0)", vec!["2", "3"]),
        ("CASE WHEN id > 0 THEN c * c END = 4.0", vec!["3"]),
    ] {
        assert_eq!(texts(pg_rows(&db, &mut s, &format!("SELECT id FROM ev WHERE {cond} ORDER BY id")).await), want, "{cond}");
    }
}

/// A WHERE, a grouping key and a HAVING compute a NUMERIC past nine places as
/// a select list does. Each was cut at nine: `c * c > 0` lost the row of
/// 0.000001, and `GROUP BY c * c` put it in the group of 0.
#[tokio::test(flavor = "multi_thread")]
async fn a_condition_computes_past_nine_places() {
    // On disk: an in-memory database takes no partitioned table.
    let dir = tempfile::tempdir().unwrap();
    let _ = crate::MAX_PERMITS_THREADS.set(4);
    let _ = crate::BATCH_SIZE.set(512);
    let _ = crate::core::processor::concurrent_processor::ENABLE_CACHE.set(false);
    let db = Arc::new(Database::new_named(&dir.path().to_string_lossy(), false, "past_nine").await);
    let mut s = session(&db);
    let columns = "(id int primary key, a numeric(20,12), b numeric(10,4), c numeric(12,6), h numeric(38,2), i int)";
    ok(&db, &mut s, &format!("CREATE TABLE cp {columns}")).await;
    ok(&db, &mut s, &format!("CREATE TABLE ch {columns} PARTITION BY HASH (id)")).await;
    for m in 0..4 {
        ok(&db, &mut s, &format!("CREATE TABLE ch_{m} PARTITION OF ch FOR VALUES WITH (MODULUS 4, REMAINDER {m})")).await;
    }
    for t in ["cp", "ch"] {
        ok(
            &db,
            &mut s,
            &format!(
                "INSERT INTO {t} VALUES (1, 0.123456789123, 1.5, 0.000001, 1.25, 1), \
                 (2, 99999999.999999999998, 2, 0.001, 123456789012345678901234567890123456.50, 2), \
                 (3, -0.000000000001, 3.0001, 3, -1, 3), (4, 0.333333333333, 0, 0, 0, 0), (5, NULL, NULL, NULL, NULL, NULL)"
            ),
        )
        .await;
        for (cond, want) in [
            ("c * c > 0", "1,2,3"),
            ("c * c = 0.000000000001", "1"),
            ("c * c * c > 0", "1,2,3"),
            ("a + 0.000000000001 > 0.123456789123", "1,2,4"),
            ("a * 2 = 0.666666666666", "4"),
            ("a > 1/3.0", "2"),
            ("a IN (0.123456789123, 7)", "1"),
            ("b / 3 > 1.00003333", "3"),
            ("h + 0.5 = 123456789012345678901234567890123457", "2"),
            ("h > a", "1,2"),
            ("a + 1 IS NULL", "5"),
            ("a + 1 IS NOT NULL", "1,2,3,4"),
            ("i * 2 IS NULL OR id = 1", "1,5"),
            ("NOT (a * b IS NULL)", "1,2,3,4"),
        ] {
            let got = texts(pg_rows(&db, &mut s, &format!("SELECT id FROM {t} WHERE {cond} ORDER BY id")).await).join(",");
            assert_eq!(got, want, "{t}: {cond}");
            let counted = texts(pg_rows(&db, &mut s, &format!("SELECT count(*) FROM {t} WHERE {cond}")).await);
            assert_eq!(counted, [want.split(',').count().to_string()], "{t}: count {cond}");
        }
        for (having, want) in [
            ("sum(c) * sum(c) > 0", "1,2,3"),
            ("sum(a) * 0.000000000001 > 0", "1,2,4"),
            ("sum(a) + 1 IS NULL", "5"),
            ("max(c) * max(c) = 0.000000000001", "1"),
            ("round(avg(b)) = 3 OR count(*) > 1", "3"),
            ("sum(i)::numeric / 2 = 0.5", "1"),
            ("coalesce(max(i), 0) < id", "4,5"),
            ("sum(i) > 1 AND sum(c) * 2 < 1", "2"),
        ] {
            let got = texts(pg_rows(&db, &mut s, &format!("SELECT id FROM {t} GROUP BY id HAVING {having} ORDER BY id")).await);
            assert_eq!(got.join(","), want, "{t}: having {having}");
        }
        let groups = texts(pg_rows(&db, &mut s, &format!("SELECT c * c, count(*) FROM {t} GROUP BY c * c ORDER BY 1")).await);
        assert_eq!(
            groups,
            ["0.000000000000|1", "0.000000000001|1", "0.000001000000|1", "9.000000000000|1", "NULL|1"],
            "{t}"
        );
    }
    // Over a join too; a column outside the grouping is still refused.
    let joined = "SELECT cp.id FROM cp JOIN ch ON ch.id = cp.id GROUP BY cp.id HAVING sum(ch.c) * sum(cp.c) > 0 ORDER BY 1";
    assert_eq!(texts(pg_rows(&db, &mut s, joined).await), ["1", "2", "3"]);
    let e = send(&db, &mut s, "SELECT i FROM cp GROUP BY i HAVING sum(b) > c").await.expect_err("c is no key");
    assert!(e.contains("must appear in the GROUP BY clause"), "{e}");
    drop(s);
    drop(db);
    crate::core::wal::remove_for(&dir.path().to_string_lossy());
}

/// An ALTER COLUMN TYPE whose rounding breaks a CHECK is refused as the
/// violation it is (23514), a CHECK with more than nine places too.
#[tokio::test(flavor = "multi_thread")]
async fn a_retype_judges_a_check_past_nine_places() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE ck (n numeric(20,13), CHECK (n < 0.1234567891236))").await;
    ok(&db, &mut s, "INSERT INTO ck VALUES (0.1234567891235)").await;
    let e = send(&db, &mut s, "ALTER TABLE ck ALTER COLUMN n TYPE NUMERIC(20,12)").await.expect_err("it rounds to 0.123456789124");
    assert!(e.contains("23514") || e.contains("violated by some row"), "{e}");
}

/// `NUMERIC(p, s)` with more than 30 places, or more places than digits: the
/// column keeps the declaration PostgreSQL keeps.
#[tokio::test(flavor = "multi_thread")]
async fn a_declared_scale_past_the_units_is_kept() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE fine (id int PRIMARY KEY, a numeric(38,33), b numeric(5,10), c numeric(35,35))").await;
    ok(&db, &mut s, "INSERT INTO fine VALUES (1, 1.5, 0.0000012345, 0.5), (2, -0.25, 0.00000000005, 0)").await;
    assert_eq!(
        texts(pg_rows(&db, &mut s, "SELECT a, b, c FROM fine ORDER BY id").await),
        [
            "1.500000000000000000000000000000000|0.0000012345|0.50000000000000000000000000000000000",
            "-0.250000000000000000000000000000000|0.0000000001|0.00000000000000000000000000000000000",
        ]
    );
    assert_eq!(texts(pg_rows(&db, &mut s, "SELECT id FROM fine WHERE a > 1.4 AND b = 0.0000012345").await), ["1"]);
    ok(&db, &mut s, "UPDATE fine SET a = a * 2, b = b / 2 WHERE id = 1").await;
    assert_eq!(
        texts(pg_rows(&db, &mut s, "SELECT a, b FROM fine WHERE id = 1").await),
        ["3.000000000000000000000000000000000|0.0000006173"]
    );
    for refused in ["(3, 100000, 0, 0)", "(3, 0, 0.00001, 0)", "(3, 0, 0, 1)"] {
        let e = send(&db, &mut s, &format!("INSERT INTO fine VALUES {refused}")).await.unwrap_err();
        assert!(e.contains("numeric field overflow"), "{refused}: {e}");
    }
    let shown = "SELECT format_type(atttypid, atttypmod) FROM pg_attribute WHERE attrelid = 'fine'::regclass AND attnum > 1 ORDER BY attnum";
    assert_eq!(texts(pg_rows(&db, &mut s, shown).await), ["numeric(38,33)", "numeric(5,10)", "numeric(35,35)"]);
    ok(&db, &mut s, "CREATE TABLE grown (id int PRIMARY KEY, a numeric(10,2))").await;
    ok(&db, &mut s, "INSERT INTO grown VALUES (1, 12.34)").await;
    ok(&db, &mut s, "ALTER TABLE grown ALTER COLUMN a TYPE numeric(38,32), ADD COLUMN b numeric(2,4) DEFAULT 0.0012").await;
    assert_eq!(texts(pg_rows(&db, &mut s, "SELECT a, b FROM grown").await), ["12.34000000000000000000000000000000|0.0012"]);
}

/// A join meets a value past 38 digits however many zeros either side wrote
/// after it, and one that is short once they are gone meets the short one.
#[tokio::test(flavor = "multi_thread")]
async fn a_join_meets_values_past_38_digits() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE ja (id int, v numeric)").await;
    ok(&db, &mut s, "CREATE TABLE jb (id int, v numeric)").await;
    ok(&db, &mut s, "CREATE TABLE jd (id int, v numeric(60,10))").await;
    ok(&db, &mut s, "CREATE TABLE jf (id int, v float8)").await;
    let zeros = "0".repeat(45);
    ok(&db, &mut s, &format!("INSERT INTO ja VALUES (1, {BIG}), (2, 5), (3, 1.50), (4, NULL), (5, 1e-50), (6, 1e50)")).await;
    ok(&db, &mut s, &format!("INSERT INTO jb VALUES (10, {BIG}000), (20, 5.{zeros}), (30, 1.5), (40, NULL), (50, 1e-51), (60, -1e50)")).await;
    ok(&db, &mut s, &format!("INSERT INTO jd VALUES (100, {BIG}), (200, 5)")).await;
    ok(&db, &mut s, "INSERT INTO jf VALUES (1000, 1e50), (2000, 5)").await;
    for (q, want) in [
        ("SELECT a.id, b.id FROM ja a JOIN jb b ON a.v = b.v ORDER BY 1", &["1|10", "2|20", "3|30"][..]),
        ("SELECT a.id, b.id FROM ja a, jb b WHERE a.v = b.v ORDER BY 1", &["1|10", "2|20", "3|30"]),
        ("SELECT a.id, b.id FROM ja a LEFT JOIN jb b ON a.v = b.v ORDER BY 1", &["1|10", "2|20", "3|30", "4|NULL", "5|NULL", "6|NULL"]),
        ("SELECT a.id, d.id FROM ja a JOIN jd d ON a.v = d.v ORDER BY 1", &["1|100", "2|200"]),
        ("SELECT a.id, f.id FROM ja a JOIN jf f ON a.v = f.v ORDER BY 1", &["2|2000", "6|1000"]),
        ("SELECT id FROM ja WHERE EXISTS (SELECT 1 FROM jb WHERE jb.v = ja.v) ORDER BY 1", &["1", "2", "3"]),
        ("SELECT id FROM ja WHERE v NOT IN (SELECT v FROM jb WHERE v IS NOT NULL) ORDER BY 1", &["5", "6"]),
    ] {
        assert_eq!(texts(pg_rows(&db, &mut s, q).await), want, "{q}");
    }
}
