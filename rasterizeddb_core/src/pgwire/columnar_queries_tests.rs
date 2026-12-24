//! What the columnar engine answers itself, and answers as PostgreSQL 18
//! does: conditions on values it only carries, whether the rows are in row
//! groups, wait in the row files, or both.

use super::columnar_types_tests::{ALL, Lie, everywhere, placed, rows_of, shown, tag};
use super::owner_tests::{ok, send, session};
use super::*;

/// Whether the columnar engine is the one to answer `sql`: it plans it whole.
async fn engine_takes(db: &Arc<Database>, sql: &str) -> bool {
    crate::core::columnar::exec::describe(db, sql).await.is_some()
}

const CELLS: &str = "id int, ar int[], tx text[], jb jsonb, iv interval, tz timetz, r int4range, nr numrange, bt bit(4), \
                     vb bit varying, took interval, a timestamp, b timestamp, nn int[]";
const CELL_ROWS: [&str; 5] = [
    r#"(1, '{1,2}', '{a,b}', '{"a":10}', '1 day', '10:00+02', '[1,5)', '[1.0,2)', '1010', '101', '02:00:00', '2026-01-01 10:00', '2026-01-01 08:00', '{1,2}')"#,
    r#"(2, '{10}', '{b}', '{"a":10.0,"b":null}', '24 hours', '08:00+00', '[2,3)', '[1,2.0)', '1111', '1', '00:59:59', '2026-01-01 10:00', '2025-12-01 10:00', '{10,NULL}')"#,
    "(3, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)",
    "(4, '{1,2,3}', '{}', '1', '1 mon', '23:00+00', 'empty', '(,5]', '0000', '10100', '30 days', '2026-01-02', '2026-01-01', '{}')",
    r#"(5, '{}', '{"a b",c}', '[1,2]', '-01:30:00', '00:00-05', '(,10]', 'empty', '1010', '', '01:00:00.5', '2026-01-01 10:00', '2026-01-01 09:00', '{1,2}')"#,
];

/// Each condition with the ids of the rows it takes.
const CELL_CASES: [(&str, &str); 34] = [
    ("ar = '{1,2}'", "1"),
    ("ar > '{1,2}'", "2 / 4"),
    ("ar <= '{1,2}'", "1 / 5"),
    ("ar = nn", "1"),
    ("ar IN ('{1,2}', '{10}')", "1 / 2"),
    ("ar NOT IN ('{1,2}', '{10}')", "4 / 5"),
    (r#"tx = '{"a b",c}'"#, "5"),
    ("tx < '{b}'", "1 / 4 / 5"),
    (r#"jb = '{"a":10}'"#, "1"),
    ("jb > '1'", "1 / 2 / 5"),
    ("jb = '[1, 2]'::jsonb", "5"),
    ("iv = '24 hours'", "1 / 2"),
    ("iv >= INTERVAL '1 day'", "1 / 2 / 4"),
    ("INTERVAL '1 day' > iv", "5"),
    ("iv BETWEEN INTERVAL '0 days' AND INTERVAL '2 days'", "1 / 2"),
    ("took > INTERVAL '1 hour'", "1 / 4 / 5"),
    ("took > INTERVAL '01:00:00'", "1 / 4 / 5"),
    ("took = iv", "4"),
    ("a - b > INTERVAL '90 minutes'", "1 / 2 / 4"),
    ("a - b = INTERVAL '1 hour'", "5"),
    ("tz > '08:00+00'", "4"),
    ("tz = '10:00+02'", "1"),
    ("r = '[1,4]'", "1"),
    ("r < '[2,3)'", "1 / 4 / 5"),
    ("r = 'empty'", "4"),
    ("nr >= '[1,2)'", "1 / 2"),
    ("nr = '[1,2)'", "1 / 2"),
    ("bt = '1010'", "1 / 5"),
    ("bt <> '1010'", "2 / 4"),
    ("vb > '101'", "4"),
    ("ar IS DISTINCT FROM '{1,2}'", "2 / 3 / 4 / 5"),
    ("ar = '{1,2}' OR jb = '1'", "1 / 4"),
    ("NOT (iv < '1 day')", "1 / 2 / 4"),
    ("CASE WHEN ar = '{10}' THEN true ELSE jb = '1' END", "2 / 4"),
];

#[tokio::test(flavor = "multi_thread")]
async fn a_condition_on_a_carried_value_takes_postgresqls_rows() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for lie in ALL {
        placed(&db, &mut s, "t", CELLS, &rows_of(&CELL_ROWS), lie).await;
        for (cond, want) in CELL_CASES {
            let sql = format!("SELECT id FROM t WHERE {cond} ORDER BY id");
            assert_eq!(shown(&db, &mut s, &sql).await, want, "{lie:?}: {cond}");
            if lie == Lie::Groups {
                assert!(engine_takes(&db, &sql).await, "{cond}");
            }
        }
        ok(&db, &mut s, "DROP TABLE t").await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_delete_by_a_carried_value_takes_postgresqls_rows() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for lie in [Lie::Groups, Lie::Both] {
        placed(&db, &mut s, "t", CELLS, &rows_of(&CELL_ROWS), lie).await;
        for (cond, ids) in CELL_CASES {
            ok(&db, &mut s, "BEGIN").await;
            let want = ids.split(" / ").count();
            assert_eq!(tag(&db, &mut s, &format!("DELETE FROM t WHERE {cond}")).await, Ok(format!("DELETE {want}")), "{lie:?}: {cond}");
            ok(&db, &mut s, "ROLLBACK").await;
        }
        ok(&db, &mut s, "DROP TABLE t").await;
    }
}

/// Long chains of `NOT` and `~` and deep brackets over a columnar table: a
/// moderate one is answered, and one past the stack is the statement's error.
#[tokio::test(flavor = "multi_thread")]
async fn a_long_chain_over_a_columnar_table_is_answered_or_refused() {
    use futures::FutureExt;
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for (name, lie) in [("whole", Lie::Groups), ("beside", Lie::Columnar)] {
        placed(&db, &mut s, name, "id int, n int", &rows_of(&["(1, 10)", "(2, 20)", "(3, 30)"]), lie).await;
        let query = |cond: String| format!("SELECT id FROM {name} WHERE {cond}");
        // Each an even number of times, or an odd one.
        let kinds: [(&str, &dyn Fn(usize) -> String, &str); 4] = [
            ("NOT", &|n| query(format!("{}id = 1", "NOT ".repeat(n + 1))), "2 / 3"),
            ("~", &|n| query(format!("{}id = 1", "~ ".repeat(n))), "1"),
            ("brackets", &|n| query(format!("{}id = 1{}", "(".repeat(n), ")".repeat(n))), "1"),
            ("+", &|n| query(format!("id{} = 1", " + 1 - 1".repeat(n))), "1"),
        ];
        for (kind, text, want) in kinds {
            assert_eq!(shown(&db, &mut s, &format!("{} ORDER BY id", text(20))).await, want, "{name}: {kind}");
            for n in [500, 1000] {
                // (An unwound statement ends its session.)
                let mut own = session(&db);
                let refused = match std::panic::AssertUnwindSafe(send(&db, &mut own, &text(n))).catch_unwind().await {
                    Ok(Ok(rows)) => {
                        assert_eq!(rows, want.split(" / ").count(), "{name}: {kind}, {n}");
                        continue;
                    }
                    Ok(Err(e)) => e,
                    Err(why) => crate::core::stack_limit::said(&*why).unwrap_or("a panic").to_string(),
                };
                assert!(refused.contains(crate::core::stack_limit::MESSAGE), "{name}: {kind}, {n}: {refused}");
            }
        }
        assert_eq!(shown(&db, &mut s, &format!("SELECT count(*) FROM {name}")).await, "3");
    }
}

/// A constant that is no value of the column's type is PostgreSQL's error,
/// and a `DELETE` by it takes nothing.
#[tokio::test(flavor = "multi_thread")]
async fn a_constant_a_carried_type_cannot_read_is_an_error() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    placed(&db, &mut s, "t", CELLS, &rows_of(&CELL_ROWS), Lie::Groups).await;
    for (cond, code) in [("ar = '{x}'", "22P02"), ("ar = '{1'", "22P02"), ("jb = '{a'", "22P02"), ("r = '[5,1)'", "22000"), ("iv = 'abc'", "22007")] {
        let e = tag(&db, &mut s, &format!("DELETE FROM t WHERE {cond}")).await.expect_err(cond);
        assert!(e.contains(code), "{cond}: {e}");
        assert!(send(&db, &mut s, &format!("SELECT id FROM t WHERE {cond}")).await.is_err(), "{cond}");
    }
    assert_eq!(shown(&db, &mut s, "SELECT count(*) FROM t").await, "5");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_insert_of_a_select_by_an_array_writes_its_rows() {
    everywhere(
        "id int, ar int[]",
        &["(1, '{1,2}')", "(2, '{3}')", "(3, NULL)"],
        &[
            ("INSERT INTO t SELECT id + 10, ar FROM t WHERE ar = '{1,2}'", ""),
            ("SELECT id, ar FROM t ORDER BY id", "1|{1,2} / 2|{3} / 3| / 11|{1,2}"),
        ],
    )
    .await;
}

/// Values of more digits than the engine computes with, compared as they are
/// stored.
#[tokio::test(flavor = "multi_thread")]
async fn a_delete_by_a_number_past_38_digits_takes_the_right_rows() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    let rows = [
        "(1, 5, 5)",
        "(2, 1234567890123456789012345678901234567890123, 1)",
        "(3, 1000.00, 1000)",
        "(4, NULL, NULL)",
        "(5, -1234567890123456789012345678901234567890123, 2)",
        "(6, 1000.01, 7)",
    ];
    for lie in ALL {
        placed(&db, &mut s, "t", "id int, n numeric, m numeric", &rows_of(&rows), lie).await;
        for (cond, want) in [
            ("n > 1000", 2),
            ("n = 1000", 1),
            ("n < 0", 1),
            ("n <> 5", 4),
            ("n = 1234567890123456789012345678901234567890123", 1),
            ("n = m", 2),
            ("n IN (5, 1000)", 2),
            ("n BETWEEN 5 AND 1000.5 AND id < 3", 1),
        ] {
            ok(&db, &mut s, "BEGIN").await;
            assert_eq!(tag(&db, &mut s, &format!("DELETE FROM t WHERE {cond}")).await, Ok(format!("DELETE {want}")), "{lie:?}: {cond}");
            ok(&db, &mut s, "ROLLBACK").await;
        }
        ok(&db, &mut s, "DROP TABLE t").await;
    }
}

/// Two serializable transactions that each read what the other writes: one
/// of them fails, whichever executor reads.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn serializable_refuses_write_skew_over_columnar_tables() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut a = session(&db);
    let mut b = session(&db);
    ok(&db, &mut a, "CREATE TABLE parts (at timestamp, n int) PARTITION BY RANGE (at)").await;
    ok(&db, &mut a, "CREATE TABLE parts_1 PARTITION OF parts FOR VALUES FROM ('2026-01-01') TO ('2026-02-01')").await;
    ok(&db, &mut a, "ALTER TABLE parts_1 SET ACCESS METHOD column_only").await;
    ok(&db, &mut a, "INSERT INTO parts VALUES ('2026-01-05', 1)").await;
    let rows = rows_of(&["(1)", "(2)"]);
    for (x, y) in [(Lie::Groups, Lie::Groups), (Lie::Files, Lie::Files), (Lie::Columnar, Lie::Columnar)] {
        placed(&db, &mut a, "x", "n int", &rows, x).await;
        placed(&db, &mut a, "y", "n int", &rows, y).await;
        assert!(engine_takes(&db, "SELECT count(*) FROM x").await);
        // Without a savepoint, in one, and beside a partition that the other
        // makes and writes.
        let cases: [([&str; 2], [&str; 3]); 3] = [
            (["SELECT count(*) FROM x", "INSERT INTO y VALUES (3)"], ["", "SELECT count(*) FROM y", "INSERT INTO x VALUES (3)"]),
            (["SELECT count(*) FROM x", "INSERT INTO y VALUES (4)"], ["SAVEPOINT s", "SELECT count(*) FROM y", "INSERT INTO x VALUES (4)"]),
            (
                ["SELECT count(*) FROM parts", "INSERT INTO y VALUES (5)"],
                [
                    "CREATE TABLE parts_2 PARTITION OF parts FOR VALUES FROM ('2026-02-01') TO ('2026-03-01')",
                    "SELECT count(*) FROM y",
                    "INSERT INTO parts VALUES ('2026-02-05', 2)",
                ],
            ),
        ];
        for ([read_a, write_a], [first_b, read_b, write_b]) in cases {
            ok(&db, &mut a, "BEGIN ISOLATION LEVEL SERIALIZABLE").await;
            ok(&db, &mut b, "BEGIN ISOLATION LEVEL SERIALIZABLE").await;
            let mut outcomes = vec![send(&db, &mut a, "SAVEPOINT s").await, send(&db, &mut a, read_a).await];
            if !first_b.is_empty() {
                outcomes.push(send(&db, &mut b, first_b).await);
            }
            outcomes.push(send(&db, &mut b, read_b).await);
            outcomes.push(send(&db, &mut a, write_a).await);
            outcomes.push(send(&db, &mut b, write_b).await);
            // (The COMMIT of a block that failed is a rollback, told as one.)
            for (s, name) in [(&mut a, "a"), (&mut b, "b")] {
                let ended = send(&db, s, "COMMIT").await;
                assert!(ended.is_ok() || ended.as_ref().is_err_and(|e| e.contains("40001")), "{name}: {ended:?}");
                outcomes.push(ended);
                let _ = send(&db, s, "ROLLBACK").await;
            }
            let failed: Vec<&String> = outcomes.iter().filter_map(|o| o.as_ref().err()).collect();
            assert!(failed.iter().any(|e| e.contains("40001")), "{read_a}: {failed:?}");
            let _ = send(&db, &mut a, "DROP TABLE IF EXISTS parts_2").await;
        }
        ok(&db, &mut a, "DROP TABLE x").await;
        ok(&db, &mut a, "DROP TABLE y").await;
    }
}

/// A serializable transaction alone reads what it wrote, and commits.
#[tokio::test(flavor = "multi_thread")]
async fn a_serializable_block_reads_a_column_only_table() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    placed(&db, &mut s, "t", "id int, n int", &rows_of(&["(1, 10)", "(2, 20)"]), Lie::Groups).await;
    ok(&db, &mut s, "BEGIN ISOLATION LEVEL SERIALIZABLE").await;
    assert_eq!(shown(&db, &mut s, "SELECT count(*), sum(n) FROM t").await, "2|30");
    ok(&db, &mut s, "INSERT INTO t VALUES (3, 30)").await;
    assert_eq!(shown(&db, &mut s, "SELECT count(*), sum(n) FROM t").await, "3|60");
    assert_eq!(tag(&db, &mut s, "DELETE FROM t WHERE n = 10").await, Ok("DELETE 1".into()));
    assert_eq!(shown(&db, &mut s, "SELECT id FROM t ORDER BY id").await, "2 / 3");
    ok(&db, &mut s, "COMMIT").await;
    assert_eq!(shown(&db, &mut s, "SELECT count(*) FROM t").await, "2");
}

/// An enum's values are compared by the place of their labels, which the
/// statement is written with before the engine reads it.
#[tokio::test(flavor = "multi_thread")]
async fn an_enum_is_compared_by_its_labels_order() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy')").await;
    let rows = rows_of(&["(1, 'happy')", "(2, 'ok')", "(3, NULL)", "(4, 'sad')", "(5, 'happy')"]);
    for lie in ALL {
        placed(&db, &mut s, "t", "id int, m mood", &rows, lie).await;
        for (sql, want) in [
            ("SELECT id FROM t WHERE m > 'sad' ORDER BY id", "1 / 2 / 5"),
            ("SELECT id FROM t WHERE m BETWEEN 'sad' AND 'ok' ORDER BY id", "2 / 4"),
            ("SELECT id FROM t ORDER BY m DESC, id", "3 / 1 / 5 / 2 / 4"),
            ("SELECT max(m), min(m), count(m) FROM t", "happy|sad|4"),
            ("SELECT id FROM t WHERE m = (SELECT max(m) FROM t) ORDER BY id", "1 / 5"),
            ("SELECT x FROM (SELECT max(m) AS x FROM t WHERE id > 1 AND id < 5) d", "ok"),
        ] {
            assert_eq!(shown(&db, &mut s, sql).await, want, "{lie:?}: {sql}");
        }
        for (cond, want) in [("m > 'ok'", 2), ("m <= 'ok'", 2), ("m < 'sad'", 0), ("m = 'ok'", 1), ("m > 'sad' AND id > 1", 2)] {
            ok(&db, &mut s, "BEGIN").await;
            assert_eq!(tag(&db, &mut s, &format!("DELETE FROM t WHERE {cond}")).await, Ok(format!("DELETE {want}")), "{lie:?}: {cond}");
            ok(&db, &mut s, "ROLLBACK").await;
        }
        ok(&db, &mut s, "DROP TABLE t").await;
    }
}

/// [`everywhere`], and the engine is the one to answer each.
async fn by_the_engine(columns: &str, rows: &[&str], cases: &[(&str, &str)]) {
    everywhere(columns, rows, cases).await;
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    placed(&db, &mut s, "t", columns, &rows_of(rows), Lie::Groups).await;
    for (sql, _) in cases {
        assert!(engine_takes(&db, sql).await, "not the engine's: {sql}");
    }
}

const MIXED: &str = "id int, b bool, n numeric(8,3), u numeric, d float8, i2 smallint, i4 int, i8 bigint, s text, p text, c char(4), dt date, ts timestamp";
const MIXED_ROWS: [&str; 4] = [
    "(1, true, -1.299, -1.29999, -2.7, 5, 12, 4294967297, 'abc', 'a%', 'ab', '2026-03-01', '2026-03-01 10:00')",
    r"(2, false, 1.255, 123.456, 2.7, -3, -5, -9, 'b_d', 'b\_d', 'b', '2026-03-02', '2026-03-02 10:00')",
    "(3, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)",
    "(4, true, 99.999, 0.05, 1e10, 32767, 2147483647, 9223372036854775807, 'ABC', '%bc', 'ABC ', '2026-03-07', '2026-03-08 23:00')",
];

/// (Strings in the order of their bytes, as the engine has them.)
#[tokio::test(flavor = "multi_thread")]
async fn small_functions_are_the_engines_own() {
    by_the_engine(
        MIXED,
        &MIXED_ROWS,
        &[
            ("SELECT id, b::int, sum(b::int) OVER () FROM t ORDER BY id", "1|1|2 / 2|0|2 / 3||2 / 4|1|2"),
            (
                "SELECT id, trunc(n, 1), trunc(n), trunc(u, 3), trunc(u, -1), trunc(d) FROM t ORDER BY id",
                "1|-1.2|-1|-1.299|0|-2 / 2|1.2|1|123.456|120|2 / 3||||| / 4|99.9|99|0.050|0|10000000000",
            ),
            (
                "SELECT id, extract(isodow FROM dt), extract(isodow FROM ts), date_part('isodow', ts) FROM t ORDER BY id",
                "1|7|7|7 / 2|1|1|1 / 3||| / 4|6|7|7",
            ),
            ("SELECT id, concat(b, NULL, '-', b) FROM t ORDER BY id", "1|t-t / 2|f-f / 3|- / 4|t-t"),
            ("SELECT id, make_date(2024, 2, 28 + id) FROM t WHERE id < 2", "1|2024-02-29"),
            ("SELECT id, make_date(2024, 7, i2) FROM t WHERE id IN (1, 3) ORDER BY id", "1|2024-07-05 / 3|"),
            ("SELECT id, greatest(s, p), least(s, p, 'aa') FROM t ORDER BY id", "1|abc|a% / 2|b_d|aa / 3||aa / 4|ABC|%bc"),
            ("SELECT id, greatest(c, 'b') FROM t ORDER BY id", "1|b / 2|b    / 3|b / 4|b"),
            ("SELECT max(greatest(s, p)) FROM t", "b_d"),
        ],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_list_and_a_pattern_may_be_computed() {
    by_the_engine(
        MIXED,
        &MIXED_ROWS,
        &[
            ("SELECT id FROM t WHERE i4 IN (12, i2, i8) ORDER BY id", "1"),
            ("SELECT id FROM t WHERE i4 NOT IN (12, i2) ORDER BY id", "2 / 4"),
            ("SELECT id FROM t WHERE s IN (p, 'abc') ORDER BY id", "1"),
            ("SELECT id FROM t WHERE s IN (upper(s), p) ORDER BY id", "4"),
            ("SELECT id, s LIKE p, s NOT LIKE p, s ILIKE p FROM t ORDER BY id", "1|t|f|t / 2|t|f|t / 3||| / 4|f|t|t"),
            ("SELECT id FROM t WHERE c LIKE p ORDER BY id", "1"),
        ],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_bits_of_an_integer_keep_its_width() {
    by_the_engine(
        MIXED,
        &MIXED_ROWS,
        &[
            (
                "SELECT id, i4 & 6, i4 | 1, i4 # 3, ~i4, i4 << 2, i4 >> 1 FROM t ORDER BY id",
                "1|4|13|15|-13|48|6 / 2|2|-5|-8|4|-20|-3 / 3|||||| / 4|6|2147483647|2147483644|-2147483648|-4|1073741823",
            ),
            (
                "SELECT id, i2 & i2, i2 << 3, i8 >> 3, i8 & 1, i8 << 1, ~i2, i4 << 33 FROM t ORDER BY id",
                "1|5|40|536870912|1|8589934594|-6|24 / 2|-3|-24|-2|1|-18|2|-10 / 3||||||| / 4|32767|-8|1152921504606846975|1|-2|-32768|-2",
            ),
            ("SELECT id, i2 + 1 & 3 = 2 FROM t ORDER BY id", "1|t / 2|t / 3| / 4|f"),
        ],
    )
    .await;
}

/// An ORDER BY in an aggregate that cannot change its answer.
#[tokio::test(flavor = "multi_thread")]
async fn an_order_that_changes_nothing_is_dropped() {
    by_the_engine(
        MIXED,
        &MIXED_ROWS,
        &[
            (
                "SELECT count(b ORDER BY id), sum(i4 ORDER BY id DESC), avg(n ORDER BY s), min(s ORDER BY id), max(d ORDER BY id), \
                 bool_and(b ORDER BY id), bool_or(b ORDER BY id) FROM t",
                "3|2147483654|33.3183333333333333|ABC|10000000000|f|t",
            ),
            ("SELECT b, sum(i8 ORDER BY id) FROM t GROUP BY b ORDER BY b", "f|-9 / t|9223372041149743104 / |"),
            ("SELECT sum(i4 ORDER BY id) FILTER (WHERE id > 1) FROM t", "2147483642"),
        ],
    )
    .await;
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    placed(&db, &mut s, "t", MIXED, &rows_of(&MIXED_ROWS), Lie::Groups).await;
    // Of these it may.
    for sql in ["SELECT sum(d ORDER BY id) FROM t", "SELECT string_agg(s, ',' ORDER BY id) FROM t", "SELECT any_value(s ORDER BY id) FROM t"] {
        assert!(!engine_takes(&db, sql).await, "{sql}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn tables_are_joined_by_the_names_of_their_columns() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    let a = rows_of(&["(1, 10, 'p')", "(2, 20, 'q')", "(3, 30, NULL)", "(NULL, 40, 'r')"]);
    let b = rows_of(&["(1, 100, 'p')", "(2, 200, 'z')", "(2, 201, 'q')", "(5, 500, 'r')", "(NULL, 600, 'r')"]);
    for lie in ALL {
        placed(&db, &mut s, "a", "k int, x int, m text", &a, lie).await;
        placed(&db, &mut s, "b", "k int, y int, m text", &b, lie).await;
        for (sql, want) in [
            ("SELECT * FROM a NATURAL JOIN b ORDER BY k", "1|p|10|100 / 2|q|20|201"),
            ("SELECT * FROM a NATURAL LEFT JOIN b ORDER BY k, x", "1|p|10|100 / 2|q|20|201 / 3||30| / |r|40|"),
            ("SELECT k, x, y FROM a JOIN b USING (k) ORDER BY k, y", "1|10|100 / 2|20|200 / 2|20|201"),
            ("SELECT k, x, y FROM a LEFT JOIN b USING (k) ORDER BY k, y", "1|10|100 / 2|20|200 / 2|20|201 / 3|30| / |40|"),
            (
                "SELECT k, x, y, a.k, b.k FROM a RIGHT JOIN b USING (k) ORDER BY b.y",
                "1|10|100|1|1 / 2|20|200|2|2 / 2|20|201|2|2 / 5||500||5 / ||600||",
            ),
            ("SELECT k, count(*), sum(y) FROM a JOIN b USING (k) WHERE k > 1 GROUP BY k HAVING count(*) > 1 ORDER BY k", "2|2|401"),
            ("SELECT * FROM a JOIN b USING (k, m) ORDER BY y", "1|p|10|100 / 2|q|20|201"),
            ("SELECT x FROM a WHERE (k, m) IN (SELECT k, m FROM b) ORDER BY x", "10 / 20"),
            ("SELECT x FROM a WHERE (k, m) IN (SELECT k, m FROM b) OR x = 30 ORDER BY x", "10 / 20 / 30"),
            ("SELECT x FROM a WHERE (k, x * 10) IN (SELECT k, y FROM b WHERE y < 201) ORDER BY x", "10 / 20"),
        ] {
            assert_eq!(shown(&db, &mut s, sql).await, want, "{lie:?}: {sql}");
            assert!(engine_takes(&db, sql).await, "not the engine's: {sql}");
        }
        assert!(!engine_takes(&db, "SELECT x FROM a WHERE (k, m) NOT IN (SELECT k, m FROM b)").await);
        // The one column of an `int` and a `bigint` is a `bigint`: not the
        // left side's.
        ok(&db, &mut s, "CREATE TABLE c (k bigint, z int) USING columnar").await;
        for sql in ["SELECT k, z FROM a JOIN c USING (k)", "SELECT * FROM a NATURAL LEFT JOIN c"] {
            assert!(!engine_takes(&db, sql).await, "{sql}");
        }
        assert!(engine_takes(&db, "SELECT a.k, z FROM a JOIN c ON a.k = c.k").await);
        ok(&db, &mut s, "DROP TABLE c").await;
        ok(&db, &mut s, "DROP TABLE a").await;
        ok(&db, &mut s, "DROP TABLE b").await;
    }
}

/// Doubles and reals whose sum is past the range of a double: an error, as
/// in PostgreSQL, unless an infinite value was among them.
#[tokio::test(flavor = "multi_thread")]
async fn a_sum_of_doubles_past_the_range_is_an_error() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    let rows = rows_of(&[
        "(1, 1, 1e308)",
        "(2, 1, 1e308)",
        "(3, 2, 'Infinity')",
        "(4, 2, 1e308)",
        "(5, 2, 1e308)",
        "(6, 3, 1.5)",
        "(7, 3, NULL)",
        "(8, 4, 'NaN')",
        "(9, 4, 1)",
    ]);
    for lie in ALL {
        placed(&db, &mut s, "t", "id int, g int, d float8", &rows, lie).await;
        for sql in [
            "SELECT sum(d) FROM t WHERE g = 1",
            "SELECT avg(d) FROM t WHERE g = 1",
            "SELECT g, sum(d) FROM t GROUP BY g ORDER BY g",
            "SELECT g, avg(d) FROM t GROUP BY g ORDER BY g",
            "SELECT id, sum(d) OVER (ORDER BY id) FROM t WHERE g IN (1, 3) ORDER BY id",
            "SELECT id, avg(d) OVER (PARTITION BY g) FROM t WHERE g <> 2 ORDER BY id",
            "SELECT stddev(d) FROM t WHERE g = 1",
        ] {
            let answer = tag(&db, &mut s, sql).await.expect_err(sql);
            assert!(answer.contains("22003") && answer.contains("out of range: overflow"), "{lie:?}: {sql}: {answer}");
        }
        for (sql, want) in [
            ("SELECT g, sum(d), avg(d) FROM t WHERE g > 1 GROUP BY g ORDER BY g", "2|Infinity|Infinity / 3|1.5|1.5 / 4|NaN|NaN"),
            ("SELECT id, sum(d) OVER (ORDER BY id) FROM t WHERE g IN (2, 3) ORDER BY id", "3|Infinity / 4|Infinity / 5|Infinity / 6|Infinity / 7|Infinity"),
            ("SELECT stddev(d) FROM t WHERE g = 2", "NaN"),
        ] {
            assert_eq!(shown(&db, &mut s, sql).await, want, "{lie:?}: {sql}");
        }
        ok(&db, &mut s, "DROP TABLE t").await;
    }
}

/// -0 and 0 are one value to an order, a rank and a group, and every NaN
/// one that comes last.
#[tokio::test(flavor = "multi_thread")]
async fn the_two_zeros_are_one_value_to_an_order() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    let rows = rows_of(&["(1, 0)", "(2, '-0')", "(3, 'NaN')", "(4, 0)", "(5, '-0')", "(6, -1)", "(7, 1)", "(8, NULL)"]);
    for lie in ALL {
        placed(&db, &mut s, "t", "id int, d float8", &rows, lie).await;
        for (sql, want) in [
            ("SELECT id FROM t ORDER BY d, id", "6 / 1 / 2 / 4 / 5 / 7 / 3 / 8"),
            ("SELECT id FROM t ORDER BY d DESC, id DESC", "8 / 3 / 7 / 5 / 4 / 2 / 1 / 6"),
            ("SELECT id FROM t ORDER BY d, id LIMIT 3", "6 / 1 / 2"),
            ("SELECT id, dense_rank() OVER (ORDER BY d) FROM t ORDER BY id", "1|2 / 2|2 / 3|4 / 4|2 / 5|2 / 6|1 / 7|3 / 8|5"),
            ("SELECT count(*) FROM t GROUP BY d ORDER BY d", "1 / 4 / 1 / 1 / 1"),
        ] {
            assert_eq!(shown(&db, &mut s, sql).await, want, "{lie:?}: {sql}");
        }
        ok(&db, &mut s, "DROP TABLE t").await;
    }
}

/// Texts far longer than those they are made of, more of them than there is
/// room for at once: computed for fewer rows at a time.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn texts_that_grow_are_made_a_few_at_a_time() {
    use crate::core::columnar::exec::room;
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for (t, using) in [("grown_o", "column_only"), ("grown_c", "columnar")] {
        ok(&db, &mut s, &format!("CREATE TABLE {t} (id int, a int, s text) USING {using}")).await;
        ok(&db, &mut s, &format!("INSERT INTO {t} SELECT i, i % 1000, 'abcd' || (i % 10)::text FROM generate_series(1, 4990) i")).await;
        let last: Vec<String> = (4991..=5000).map(|i| format!("({i}, {}, 'abcd{}')", i % 1000, i % 10)).collect();
        ok(&db, &mut s, &format!("INSERT INTO {t} VALUES {}", last.join(", "))).await;
        // 50 MB of text and less room than that.
        room::given_for_tests().lock().unwrap().insert(t.into(), 32 << 20);
        for (sql, want) in [
            ("SELECT count(*) FROM (SELECT repeat(s, 2000) r FROM {t}) q WHERE length(r) > 1", "5000"),
            ("SELECT max(length(repeat(s, 2000))), sum(a) FROM {t}", "10000|2497500"),
            ("SELECT sum(a) FROM {t}", "2497500"),
            ("SELECT left(k, 6), length(k) FROM (SELECT repeat(s, 2000) k FROM {t} ORDER BY repeat(s, 2000) LIMIT 1) q", "abcd0a|10000"),
            ("SELECT length(string_agg(repeat(s, 20), ',')) FROM {t}", "504999"),
            ("SELECT count(*), max(n) FROM (SELECT repeat(s || id::text, 200) k, count(*) n FROM {t} GROUP BY 1) q", "5000|1"),
            ("SELECT count(DISTINCT repeat(s, 2000)) FROM {t}", "10"),
            ("SELECT count(*) FROM {t} x JOIN {t} y ON repeat(x.s || x.id::text, 20) = repeat(y.s || y.id::text, 20)", "5000"),
            ("SELECT count(*) FROM (SELECT row_number() OVER (PARTITION BY repeat(s, 20) ORDER BY id) n FROM {t}) q WHERE n = 1", "10"),
            ("SELECT length(repeat('ab', 5000)) FROM {t} WHERE id = 1", "10000"),
            ("SELECT sum(length(replace(s, 'a', repeat('xy', 1000)))) FROM {t} WHERE length(repeat(s, 2000) || s) > 10003", "10020000"),
            ("SELECT max(CASE WHEN id % 2 = 0 THEN repeat(s, 2000) ELSE 'z' END) = 'z' FROM {t}", "t"),
        ] {
            let sql = sql.replace("{t}", t);
            assert_eq!(shown(&db, &mut s, &sql).await, want, "{sql}");
        }
        let e = tag(&db, &mut s, &format!("SELECT length(repeat('x', 1100000000)) FROM {t}")).await.expect_err("a text of more than 1 GB");
        assert!(!e.contains("panicked"), "{e}");
        assert_eq!(shown(&db, &mut s, &format!("SELECT count(*) FROM {t}")).await, "5000");
    }
}

/// An answer larger than is well held goes to a file and is sent from it: the
/// same rows in the same order, also as one buffer for who takes no chunks.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_large_answer_is_sent_from_a_file() {
    use super::correlated_subquery_tests::{native_rows, pg_rows};
    use crate::core::columnar::exec::{Rows, room, try_run_described};
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    let made = "SELECT i, CASE WHEN i % 7 = 0 THEN NULL ELSE (i * 7919 % 100000)::numeric(9,2) / 100 END, 'text ' || i::text FROM generate_series";
    ok(&db, &mut s, "CREATE TABLE sent_h (id int, n numeric(12,4), s text)").await;
    ok(&db, &mut s, &format!("INSERT INTO sent_h {made}(1, 5000) i")).await;
    for (t, using) in [("sent_o", "column_only"), ("sent_c", "columnar")] {
        ok(&db, &mut s, &format!("CREATE TABLE {t} (id int, n numeric(12,4), s text) USING {using}")).await;
        ok(&db, &mut s, &format!("INSERT INTO {t} SELECT * FROM sent_h WHERE id <= 4995 ORDER BY id")).await;
        for i in 4996..=5000 {
            ok(&db, &mut s, &format!("INSERT INTO {t} SELECT * FROM sent_h WHERE id = {i}")).await;
        }
        for (sql, large) in [
            ("SELECT * FROM {t} ORDER BY id", true),
            ("SELECT n, id, s || '!' FROM {t} ORDER BY n DESC, id", true),
            ("SELECT id, sum(n) FROM {t} GROUP BY id ORDER BY id", true),
            ("SELECT x.id, y.s FROM {t} x JOIN {t} y ON x.id = y.id ORDER BY x.id DESC", true),
            ("SELECT * FROM {t} WHERE id <= 20 ORDER BY id", false),
            ("SELECT * FROM {t} WHERE id < 0", false),
        ] {
            let want = pg_rows(&db, &mut s, &sql.replace("{t}", "sent_h")).await;
            let sql = sql.replace("{t}", t);
            room::given_for_tests().lock().unwrap().insert(t.into(), 1 << 20);
            let tx = crate::core::mvcc::transaction::FROZEN_TX;
            let one = try_run_described(&db, &sql, tx, true).await.unwrap_or_else(|| panic!("{sql}")).map_err(|e| format!("{sql}: {e}"));
            assert_eq!(matches!(one.unwrap().rows, Rows::Chunks(_)), large, "{sql}");
            assert!(pg_rows(&db, &mut s, &sql).await == want, "{sql}");
            assert_eq!(native_rows(&db, &sql).await.len(), want.len(), "{sql}");
            room::given_for_tests().lock().unwrap().remove(t);
        }
    }
}

/// LEFT, FULL and EXISTS with no equality to join by, or no condition at
/// all: each row is tried with every row of the other side. (PostgreSQL
/// refuses the FULL JOIN of a comparison: its answer here is that of the
/// parts it is made of.)
#[tokio::test(flavor = "multi_thread")]
async fn tables_are_joined_without_an_equality() {
    use crate::core::columnar::exec::room;
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    let a = |i: i32| if i % 7 == 0 { "NULL".to_string() } else { (i % 50).to_string() };
    let t: Vec<String> = (1..=300).map(|i| format!("({i}, {}, 's{}')", a(i), i % 5)).collect();
    let u: Vec<String> = (1..=40).map(|i| format!("({i}, {})", i % 20)).collect();
    for (round, lie) in ALL.into_iter().chain([Lie::Both]).enumerate() {
        placed(&db, &mut s, "uneq_t", "id int, a int, s text", &t, lie).await;
        placed(&db, &mut s, "uneq_u", "id int, b int", &u, lie).await;
        // The last time as if little were left.
        if round == ALL.len() {
            room::forced_for_tests().lock().unwrap().extend(["uneq_t".to_string(), "uneq_u".to_string()]);
        }
        for (sql, want) in [
            ("SELECT count(*), count(y.id) FROM t x LEFT JOIN t y ON y.id < x.id AND y.id <= 3 WHERE x.id <= 10", "25|24"),
            ("SELECT count(*), count(y.id), sum(x.a) FROM t x LEFT JOIN u y ON x.a > y.b", "8156|8108|237480"),
            ("SELECT count(*), count(y.id) FROM t x LEFT JOIN u y ON true", "12000|12000"),
            ("SELECT count(*), count(y.id) FROM t x LEFT JOIN u y ON false", "300|0"),
            ("SELECT count(*), count(y.id) FROM t x LEFT JOIN (SELECT * FROM u WHERE id < 0) y ON x.a <> y.b", "300|0"),
            ("SELECT count(*), count(x.id) FROM u y RIGHT JOIN t x ON x.a < y.b AND x.id > 290", "337|337"),
            (
                "SELECT x.id, y.id FROM (SELECT * FROM t WHERE id <= 3) x LEFT JOIN (SELECT * FROM u WHERE id <= 3) y ON y.id > x.id ORDER BY 1, 2",
                "1|2 / 1|3 / 2|3 / 3|",
            ),
            ("SELECT count(*) FROM t x WHERE x.id <= 10 AND EXISTS (SELECT 1 FROM t y WHERE y.id <= 3 AND y.id > x.id)", "2"),
            ("SELECT count(*) FROM t x WHERE NOT EXISTS (SELECT 1 FROM u y WHERE y.b > x.a)", "201"),
            ("SELECT count(*) FROM t x WHERE EXISTS (SELECT 1 FROM u y WHERE y.id = 40)", "300"),
            ("SELECT count(*) FROM t x WHERE NOT EXISTS (SELECT 1 FROM u y WHERE y.id > 40)", "300"),
            ("SELECT count(*) FROM t x WHERE x.id < 5 OR EXISTS (SELECT 1 FROM u y WHERE y.id > 40)", "4"),
            (
                "SELECT count(*) FROM t x WHERE EXISTS (SELECT 1 FROM u y WHERE y.b > x.a) AND EXISTS (SELECT 1 FROM u y WHERE y.id < x.id - 295)",
                "1",
            ),
            ("SELECT count(*), count(x.id), count(y.id) FROM t x FULL JOIN u y ON x.a > y.b + 40", "732|710|478"),
            ("SELECT count(*), count(x.id), count(y.id) FROM t x FULL JOIN u y ON true", "12000|12000|12000"),
            ("SELECT count(*), count(x.id), count(y.id) FROM t x FULL JOIN (SELECT * FROM u WHERE id < 0) y ON true", "300|300|0"),
        ] {
            let sql = sql.replace("FROM t", "FROM uneq_t").replace("FROM u", "FROM uneq_u").replace("JOIN t", "JOIN uneq_t").replace("JOIN u", "JOIN uneq_u");
            let sql = sql.replace("uneq_uneq_", "uneq_");
            assert_eq!(shown(&db, &mut s, &sql).await, want, "{lie:?}: {sql}");
            assert!(engine_takes(&db, &sql).await, "not the engine's: {sql}");
        }
        ok(&db, &mut s, "DROP TABLE uneq_t").await;
        ok(&db, &mut s, "DROP TABLE uneq_u").await;
    }
    room::forced_for_tests().lock().unwrap().retain(|t| !t.starts_with("uneq_"));
}

/// What a table of columns alone has no answer for says so, with the code
/// PostgreSQL gives to what is not supported. A row lock it has
/// (`columnar_update_tests`).
#[tokio::test(flavor = "multi_thread")]
async fn a_column_only_table_has_no_xmin() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE gone (id INT, v TEXT) USING column_only").await;
    ok(&db, &mut s, "INSERT INTO gone VALUES (1, 'a')").await;
    let e = send(&db, &mut s, "SELECT xmin, id FROM gone").await.expect_err("xmin");
    assert!(e.contains("0A000"), "{e}");
    for sql in ["SELECT id FROM gone", "SELECT * FROM gone FOR UPDATE", "SELECT * FROM gone FOR SHARE"] {
        assert_eq!(super::correlated_subquery_tests::pg_rows(&db, &mut s, sql).await.len(), 1, "{sql}");
    }
}

/// Values that `=` calls equal are one key of a UNIQUE column, of an upsert
/// and of a set operation, whatever bytes they are stored as: 1 day is 24
/// hours. Rows that an older build let in stay, and are read.
#[tokio::test(flavor = "multi_thread")]
async fn equal_values_of_other_bytes_are_one_key() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE u1 (id INT, iv INTERVAL UNIQUE)",
        "INSERT INTO u1 VALUES (1, '1 day')",
        "CREATE TABLE u2 (id INT, r NUMRANGE, a NUMERIC[], UNIQUE (r, a))",
        "INSERT INTO u2 VALUES (1, '[1.0,2)', '{1.0}'), (3, '[1,2.0)', '{2}')",
        "CREATE TABLE u3 (id INT, iv INTERVAL)",
        "INSERT INTO u3 VALUES (1, '1 day'), (2, '24 hours')",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for sql in [
        "INSERT INTO u1 VALUES (2, '24 hours')",
        "INSERT INTO u1 VALUES (3, '1 mon'), (4, '30 days')",
        "INSERT INTO u2 VALUES (2, '[1,2.0)', '{1}')",
        "UPDATE u2 SET a = '{1.00}' WHERE id = 3",
        "ALTER TABLE u3 ADD CONSTRAINT u3_iv UNIQUE (iv)",
        "CREATE UNIQUE INDEX u3_i ON u3 (iv)",
    ] {
        let e = send(&db, &mut s, sql).await.expect_err(sql);
        assert!(e.contains("23505"), "{sql}: {e}");
    }
    // Two rows of one upsert that are one key: cardinality_violation.
    let twice = "INSERT INTO u1 VALUES (7, '2 days'), (8, '48 hours') ON CONFLICT (iv) DO UPDATE SET id = EXCLUDED.id";
    let e = send(&db, &mut s, twice).await.expect_err(twice);
    assert!(e.contains("21000"), "{e}");
    for (table, ty, values) in [
        ("u4", "FLOAT8", "(1, '0'), (2, '-0')"),
        ("u5", "REAL", "(1, 'NaN'), (2, 'nan')"),
        ("u6", "JSONB", r#"(1, '{"a":1}'), (2, '{"a":1.0}')"#),
        ("u7", "NUMERIC", "(1, 1.0), (2, 1.00)"),
    ] {
        ok(&db, &mut s, &format!("CREATE TABLE {table} (id INT, v {ty} UNIQUE)")).await;
        let e = send(&db, &mut s, &format!("INSERT INTO {table} VALUES {values}")).await.expect_err(ty);
        assert!(e.contains("23505"), "{ty}: {e}");
        let upsert = format!("INSERT INTO {table} VALUES {values} ON CONFLICT (v) DO UPDATE SET id = EXCLUDED.id");
        let e = send(&db, &mut s, &upsert).await.expect_err(ty);
        assert!(e.contains("21000"), "{ty}: {e}");
    }
    assert_eq!(tag(&db, &mut s, "INSERT INTO u1 VALUES (5, '24 hours') ON CONFLICT (iv) DO NOTHING").await.unwrap(), "INSERT 0 0");
    ok(&db, &mut s, "INSERT INTO u1 VALUES (6, '24 hours') ON CONFLICT (iv) DO UPDATE SET id = 6").await;
    ok(&db, &mut s, "INSERT INTO u1 VALUES (9, '25 hours')").await;
    for (sql, rows) in [
        ("SELECT id, iv FROM u1 ORDER BY id", "6|1 day / 9|25:00:00"),
        ("SELECT id FROM u2 ORDER BY id", "1 / 3"),
        ("SELECT count(*) FROM u3", "2"),
        ("SELECT count(*) FROM (SELECT iv FROM u1 WHERE id = 6 INTERSECT SELECT iv FROM u3) q", "1"),
        ("SELECT count(*) FROM (SELECT '1 day'::interval EXCEPT SELECT '24 hours'::interval) q", "0"),
        ("SELECT count(*) FROM (SELECT '{1.0}'::numeric[] UNION SELECT '{1}'::numeric[]) q", "1"),
        ("SELECT count(*) FROM (SELECT '1 day'::interval UNION ALL SELECT '24 hours'::interval) q", "2"),
    ] {
        assert_eq!(shown(&db, &mut s, sql).await, rows, "{sql}");
    }
}

/// A stored document's text is the engine's to work out, wherever a text may
/// be: also in what an INSERT reads, which has no copy to fall back on.
#[tokio::test(flavor = "multi_thread")]
async fn a_documents_text_is_read_by_the_engine() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE dt (id INT NOT NULL, b JSONB) USING column_only").await;
    ok(&db, &mut s, r#"INSERT INTO dt VALUES (1, '{"b": 1.50, "a": [1, null, "x"]}'), (2, NULL), (3, 'null'), (4, '"é"'), (5, '{"a": "x"}')"#).await;
    for sql in [
        "SELECT id, b::text FROM dt ORDER BY id",
        "SELECT id FROM dt WHERE b::text LIKE '%x%'",
        "SELECT b::text, count(*) FROM dt GROUP BY 1",
        "SELECT b::text || 'q' FROM dt",
    ] {
        assert!(engine_takes(&db, sql).await, "{sql}");
    }
    // A document put together with another is one, and has no LIKE: neither
    // is done to its text.
    for sql in ["SELECT b || b FROM dt", r#"SELECT b || '{"z": 1}' FROM dt"#, "SELECT id FROM dt WHERE b LIKE '%x%'"] {
        assert!(!engine_takes(&db, sql).await, "{sql}");
    }
    assert!(send(&db, &mut s, "SELECT count(*) FROM dt WHERE b LIKE '%x%'").await.is_err());
    for grouped in [false, true] {
        if grouped {
            super::declared_partition_statements::analytics::move_waiting(&db, "dt").await.unwrap();
        }
        for (sql, rows) in [
            ("SELECT b::text FROM dt ORDER BY id", r#"{"a": [1, null, "x"], "b": 1.50} /  / null / "é" / {"a": "x"}"#),
            ("SELECT id FROM dt WHERE b::text LIKE '%x%' ORDER BY id", "1 / 5"),
            ("SELECT id FROM dt WHERE b::text = 'null'", "3"),
            ("SELECT id FROM dt WHERE b::text IS NULL", "2"),
            ("SELECT max(length(b::text)) FROM dt", "32"),
            ("SELECT b::text || 'q' FROM dt ORDER BY id", r#"{"a": [1, null, "x"], "b": 1.50}q /  / nullq / "é"q / {"a": "x"}q"#),
            (r#"SELECT b || '{"z": 1}' FROM dt WHERE id IN (1, 5) ORDER BY id"#, r#"{"a": [1, null, "x"], "b": 1.50, "z": 1} / {"a": "x", "z": 1}"#),
            ("SELECT b || b FROM dt WHERE id IN (1, 4) ORDER BY id", r#"{"a": [1, null, "x"], "b": 1.50} / ["é", "é"]"#),
            (r#"SELECT id FROM dt WHERE b || '{"z": 1}' = '{"a": "x", "z": 1}'"#, "5"),
        ] {
            assert_eq!(shown(&db, &mut s, sql).await, rows, "{sql}, in groups: {grouped}");
        }
        ok(&db, &mut s, "CREATE TABLE dt_as (id INT, b TEXT) USING column_only").await;
        ok(&db, &mut s, "INSERT INTO dt_as SELECT id, b::text FROM dt").await;
        assert_eq!(shown(&db, &mut s, "SELECT b FROM dt_as WHERE id = 5").await, r#"{"a": "x"}"#);
        ok(&db, &mut s, "DROP TABLE dt_as").await;
    }
}

/// `cases` over the tables `setup` makes (`{using}` where the kind of table
/// goes), as ordinary tables, as columnar ones, and as column-only ones whose
/// rows wait in the row files and lie in row groups.
async fn of_every_kind(setup: &[&str], tables: &[&str], cases: &[(&str, &str)]) {
    for (using, grouped) in [("", false), (" USING columnar", false), (" USING column_only", false), (" USING column_only", true)] {
        let db = crate::replication::test_support::in_memory_database().await;
        let mut s = session(&db);
        for sql in setup {
            ok(&db, &mut s, &sql.replace("{using}", using)).await;
        }
        for table in tables.iter().filter(|_| grouped) {
            super::declared_partition_statements::analytics::move_waiting(&db, table).await.map_err(|e| e.1).unwrap();
        }
        for (sql, want) in cases {
            let sql = sql.replace("{using}", using);
            assert_eq!(shown(&db, &mut s, &sql).await, *want, "{using}, in groups: {grouped}: {sql}");
        }
    }
}

/// A stored cell of these types is tagged as the type it is stored as, a
/// computed one with its own: they were never one row of a set operation,
/// nor sorted among each other.
#[tokio::test(flavor = "multi_thread")]
async fn a_set_operations_stored_and_computed_values_meet() {
    of_every_kind(
        &[
            "CREATE TABLE so (id int, ta text[], ia int[], na numeric[], by bytea, bt bit(3), vb varbit(8), ir int4range, nr numrange, ts timestamp, tz timestamptz, cd cidr, tv tsvector, jb jsonb){using}",
            r#"INSERT INTO so VALUES (1,'{a,b}','{1,2}','{1.0}','\x01ff','101','1','[1,5)','[1.0,2)','2026-01-01 10:00','2026-01-01 10:00+00','10.0.0.0/8','a b','{"a":1}'),(2,'{a,c}','{10}','{1}','\x02','111','0001','[2,3)','[1,2.0)','2026-01-02 10:00','2026-01-02 10:00+00','10.1.0.0/16','b','{"a":1.0}'),(3,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL)"#,
            "CREATE TABLE sp (id int, x int){using}",
            "INSERT INTO sp VALUES (1,1),(2,2),(3,3)",
        ],
        &["so", "sp"],
        &[
            ("SELECT count(*) FROM (SELECT ta FROM so UNION SELECT coalesce(ta, ta) FROM so) q", "3"),
            ("SELECT count(*) FROM (SELECT ia FROM so UNION SELECT coalesce(ia, ia) FROM so) q", "3"),
            ("SELECT count(*) FROM (SELECT na FROM so UNION SELECT coalesce(na, na) FROM so) q", "2"),
            ("SELECT count(*) FROM (SELECT by FROM so UNION SELECT coalesce(by, by) FROM so) q", "3"),
            ("SELECT count(*) FROM (SELECT bt FROM so UNION SELECT coalesce(bt, bt) FROM so) q", "3"),
            ("SELECT count(*) FROM (SELECT vb FROM so UNION SELECT coalesce(vb, vb) FROM so) q", "3"),
            ("SELECT count(*) FROM (SELECT ir FROM so UNION SELECT coalesce(ir, ir) FROM so) q", "3"),
            ("SELECT count(*) FROM (SELECT nr FROM so UNION SELECT coalesce(nr, nr) FROM so) q", "2"),
            ("SELECT count(*) FROM (SELECT ts FROM so UNION SELECT coalesce(ts, ts) FROM so) q", "3"),
            ("SELECT count(*) FROM (SELECT tz FROM so UNION SELECT coalesce(tz, tz) FROM so) q", "3"),
            ("SELECT count(*) FROM (SELECT cd FROM so UNION SELECT coalesce(cd, cd) FROM so) q", "3"),
            ("SELECT count(*) FROM (SELECT tv FROM so UNION SELECT coalesce(tv, tv) FROM so) q", "3"),
            ("SELECT count(*) FROM (SELECT jb FROM so UNION SELECT coalesce(jb, jb) FROM so) q", "2"),
            ("SELECT count(*) FROM (SELECT ta, ia FROM so UNION SELECT ARRAY['a','b'], ARRAY[1,2]) q", "3"),
            ("SELECT count(*) FROM (SELECT ia FROM so WHERE id = 1 INTERSECT SELECT ARRAY[1, 2]) q", "1"),
            ("SELECT count(*) FROM (SELECT ts FROM so EXCEPT SELECT '2026-01-01 10:00'::timestamp) q", "2"),
            ("SELECT count(*) FROM (SELECT * FROM so UNION SELECT * FROM so) q", "3"),
            ("SELECT count(*) FROM (SELECT na, id FROM so WHERE id = 1 UNION SELECT na, 1 FROM so WHERE id = 2) q", "1"),
            ("SELECT count(*) FROM (SELECT so.* FROM so WHERE id < 3 INTERSECT SELECT so.* FROM so JOIN sp ON sp.id = so.id WHERE sp.x < 3) q", "2"),
            ("SELECT count(*) FROM (SELECT so.ts FROM so JOIN sp ON sp.id = so.id UNION SELECT ts + interval '0' FROM so) q", "3"),
            ("SELECT ia FROM so UNION SELECT ARRAY[3] ORDER BY 1", "{1,2} / {3} / {10} / "),
            ("SELECT vb FROM so WHERE id < 3 UNION ALL SELECT '01'::varbit ORDER BY 1", "0001 / 01 / 1"),
            ("SELECT ts FROM so UNION SELECT '2026-01-01 12:00'::timestamp ORDER BY 1 DESC", " / 2026-01-02 10:00:00 / 2026-01-01 12:00:00 / 2026-01-01 10:00:00"),
            ("SELECT ir FROM so UNION SELECT '(,2)'::int4range ORDER BY 1", "(,2) / [1,5) / [2,3) / "),
            // A constant is read as the column's type, and arrays of two
            // element types are one column.
            ("SELECT ir FROM so WHERE id < 3 UNION SELECT '[1,5)' ORDER BY 1", "[1,5) / [2,3)"),
            ("SELECT bt FROM so WHERE id < 3 UNION SELECT '101' ORDER BY 1", "101 / 111"),
            ("SELECT ia FROM so WHERE id < 3 UNION SELECT '{10}' ORDER BY 1", "{1,2} / {10}"),
            ("SELECT ia FROM so WHERE id < 3 UNION SELECT ARRAY[9]::bigint[] ORDER BY 1", "{1,2} / {9} / {10}"),
            // Describing a branch does not run its condition's subqueries.
            ("CREATE SEQUENCE sq", ""),
            ("SELECT count(*) FROM (SELECT so.ia FROM so JOIN sp ON sp.id = so.id WHERE so.id >= (SELECT nextval('sq')) UNION SELECT ia FROM so) q", "3"),
            ("SELECT nextval('sq')", "2"),
        ],
    )
    .await;
}

/// The engine fills a computed `character(n)` up with blanks, which a set
/// operation, an INSERT into a text column and an IN took for its value.
#[tokio::test(flavor = "multi_thread")]
async fn a_computed_characters_blanks_are_no_part_of_its_value() {
    of_every_kind(
        &[
            "CREATE TABLE ch (id int, c char(6), d char(4), v varchar(6)){using}",
            "INSERT INTO ch VALUES (1,'ab','ab','ab'),(2,'cd','cd','cd'),(3,NULL,NULL,'x')",
        ],
        &["ch"],
        &[
            ("SELECT count(*) FROM (SELECT c FROM ch UNION SELECT CASE WHEN id > 0 THEN c END FROM ch) q", "3"),
            ("SELECT count(*) FROM (SELECT c FROM ch UNION SELECT coalesce(c, 'x') FROM ch) q", "4"),
            ("SELECT count(*) FROM (SELECT c FROM ch EXCEPT SELECT CASE WHEN id = 1 THEN c END FROM ch) q", "1"),
            ("SELECT count(*) FROM (SELECT c FROM ch UNION SELECT d FROM ch) q", "3"),
            ("SELECT count(*) FROM (SELECT v FROM ch INTERSECT SELECT coalesce(c, 'x') FROM ch) q", "3"),
            ("SELECT count(*) FROM (SELECT coalesce(c, 'x') FROM ch UNION SELECT a.c FROM ch a JOIN ch b ON a.id = b.id) q", "4"),
            ("CREATE TABLE cw (t text){using}", ""),
            ("INSERT INTO cw SELECT coalesce(c, 'x') FROM ch", ""),
            ("SELECT '<' || t || '>' FROM cw ORDER BY 1", "<ab> / <cd> / <x>"),
            ("SELECT count(*) FROM cw WHERE t IN (SELECT coalesce(c, 'x') FROM ch)", "3"),
        ],
    )
    .await;
}

/// `regr_count` and `corr` beside an ordered `string_agg`, which the engine
/// declines: "function 'regr_count' is not supported yet".
#[tokio::test(flavor = "multi_thread")]
async fn an_aggregate_left_to_the_engine_runs_beside_one_it_lacks() {
    of_every_kind(
        &[
            "CREATE TABLE ra (id int, g int, x float8, y float8, t text){using}",
            "INSERT INTO ra VALUES (1,1,1,2,'b'),(2,1,2,3,'a'),(3,1,3,5,'c'),(4,2,1,NULL,'d'),(5,2,2,1,'e')",
            "CREATE TABLE rb (g int, n text){using}",
            "INSERT INTO rb VALUES (1,'one'),(3,'three')",
        ],
        &["ra", "rb"],
        &[
            ("SELECT g, regr_count(y, x), string_agg(t, ',' ORDER BY t) FROM ra GROUP BY g ORDER BY g", "1|3|a,b,c / 2|1|d,e"),
            ("SELECT rb.n, regr_count(ra.y, ra.x), string_agg(ra.t, ',' ORDER BY ra.t DESC) FROM ra RIGHT JOIN rb ON ra.g = rb.g GROUP BY rb.n ORDER BY rb.n", "one|3|c,b,a / three|0|"),
            ("SELECT round(corr(y, x)::numeric, 6), string_agg(t, '' ORDER BY id) FROM ra", "0.717137|bacde"),
            ("WITH q AS (SELECT g, regr_count(y, x) AS n, string_agg(t, ',' ORDER BY t) AS s FROM ra GROUP BY g) SELECT * FROM q ORDER BY g", "1|3|a,b,c / 2|1|d,e"),
            ("SELECT rb.n, (SELECT max(n) FROM (SELECT regr_count(y, x) AS n, string_agg(t, ',' ORDER BY t) AS s FROM ra GROUP BY g) q) FROM rb ORDER BY 1", "one|3 / three|3"),
            ("SELECT regr_count(y, x), string_agg(t, ',' ORDER BY t) FROM ra WHERE g = 1 UNION ALL SELECT regr_count(y, x), string_agg(t, ',' ORDER BY t) FROM ra WHERE g = 2 ORDER BY 1", "1|d,e / 3|a,b,c"),
            ("CREATE VIEW rv AS SELECT g, regr_count(y, x) AS n, string_agg(t, ',' ORDER BY t) AS s FROM ra GROUP BY g", ""),
            ("SELECT * FROM rv ORDER BY g", "1|3|a,b,c / 2|1|d,e"),
        ],
    )
    .await;
}

/// `inf - inf` is a NaN of another sign bit than `'NaN'`.
#[tokio::test(flavor = "multi_thread")]
async fn every_nan_is_one_value() {
    of_every_kind(
        &[
            "CREATE TABLE fn (id int, d float8){using}",
            "INSERT INTO fn VALUES (1,'NaN'),(2,'Infinity'),(3,'-Infinity'),(4,1),(5,1)",
        ],
        &["fn"],
        &[
            ("SELECT d - d, count(*) FROM fn GROUP BY 1 ORDER BY 1", "0|2 / NaN|3"),
            ("SELECT count(*) FROM (SELECT DISTINCT d - d FROM fn) q", "2"),
            ("SELECT count(*) FROM (SELECT d - d FROM fn UNION SELECT 'NaN'::float8 FROM fn) q", "2"),
            ("SELECT count(*) FROM fn a JOIN fn b ON a.d - a.d = b.d - b.d", "13"),
            ("SELECT count(DISTINCT d - d) FROM fn", "2"),
            ("SELECT id, count(*) OVER (PARTITION BY d - d) FROM fn ORDER BY id", "1|3 / 2|3 / 3|3 / 4|2 / 5|2"),
        ],
    )
    .await;
}

/// A join that kept no row gave its groups no columns: a sort, a HAVING or an
/// expression above them ended the statement in a panic.
#[tokio::test(flavor = "multi_thread")]
async fn groups_of_a_join_that_keeps_no_row() {
    of_every_kind(
        &[
            "CREATE TABLE cf (id int, k int, s int){using}",
            "INSERT INTO cf SELECT x, x % 50, x % 40 FROM generate_series(1, 6000) x",
            "CREATE TABLE cg (id int, k int, s int){using}",
            "INSERT INTO cg SELECT x, x % 40, x % 7 FROM generate_series(1, 200) x",
        ],
        &["cf", "cg"],
        &[
            ("SELECT g.s, g.k, count(*) FROM cf f JOIN cg g ON f.s = g.k WHERE f.k = 25 AND g.id < 9 GROUP BY 1, 2 ORDER BY 1", "5|5|30"),
            ("SELECT g.s, g.k, count(*) FROM cf f JOIN cg g ON f.s = g.k WHERE f.k = 25 AND g.id < 3 GROUP BY 1, 2 ORDER BY 1", ""),
            ("SELECT g.s, g.k, count(*) + 1 FROM cf f JOIN cg g ON f.s = g.k WHERE f.k = 25 AND g.id < 3 GROUP BY 1, 2", ""),
            ("SELECT g.s, g.k FROM cf f JOIN cg g ON f.s = g.k WHERE f.k = 25 AND g.id < 3 GROUP BY 1, 2 HAVING count(*) > 1", ""),
            ("SELECT max(n) FROM (SELECT g.s, g.k, count(*) AS n FROM cf f JOIN cg g ON f.s = g.k WHERE f.k = 25 AND g.id < 3 GROUP BY 1, 2) q", ""),
        ],
    )
    .await;
}

/// The same where another statement takes the rows. (A column-only table's
/// are refused there: such a statement has no copy to fall back on.)
#[tokio::test(flavor = "multi_thread")]
async fn an_aggregate_left_to_the_engine_runs_in_an_insert() {
    let query = "SELECT g, regr_count(y, x) AS n, string_agg(t, ',' ORDER BY t) AS s FROM ra GROUP BY g";
    for using in ["", " USING columnar"] {
        let db = crate::replication::test_support::in_memory_database().await;
        let mut s = session(&db);
        ok(&db, &mut s, &format!("CREATE TABLE ra (id int, g int, x float8, y float8, t text){using}")).await;
        ok(&db, &mut s, "INSERT INTO ra VALUES (1,1,1,2,'b'),(2,1,2,3,'a'),(3,1,3,5,'c'),(4,2,1,NULL,'d'),(5,2,2,1,'e')").await;
        ok(&db, &mut s, "CREATE TABLE rd (g int, n bigint, s text)").await;
        ok(&db, &mut s, &format!("INSERT INTO rd {query}")).await;
        ok(&db, &mut s, &format!("CREATE TABLE re AS {query}")).await;
        for table in ["rd", "re"] {
            assert_eq!(shown(&db, &mut s, &format!("SELECT * FROM {table} ORDER BY g")).await, "1|3|a,b,c / 2|1|d,e", "{using}: {table}");
        }
        // Alone it is the engine's still.
        ok(&db, &mut s, "INSERT INTO rd SELECT 9, regr_count(y, x), max(t) FROM ra").await;
        assert_eq!(shown(&db, &mut s, "SELECT n, s FROM rd WHERE g = 9").await, "4|e", "{using}");
    }
}

/// And is described before it runs, which a driver asks for first.
#[tokio::test(flavor = "multi_thread")]
async fn an_aggregate_left_to_the_engine_is_described() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for (table, using) in [("dr", ""), ("dc", " USING columnar"), ("dn", " USING column_only")] {
        ok(&db, &mut s, &format!("CREATE TABLE {table} (g int, x float8, y float8, t text){using}")).await;
        let sql = format!("SELECT g, regr_count(y, x), string_agg(t, ',' ORDER BY t) FROM {table} GROUP BY g");
        let described = describe_query(&db, &sql).await.unwrap_or_else(|e| panic!("{using}: {e}"));
        let types: Vec<DbType> = described.expect(using).0.into_iter().map(|(_, t)| t).collect();
        assert_eq!(types, [DbType::I32, DbType::I64, DbType::STRING], "{using}");
    }
}

/// `x IN (SELECT …)` of no row is false, and `NOT IN` true: as the list `()`
/// it was refused for a column-only table's rows in row groups.
#[tokio::test(flavor = "multi_thread")]
async fn a_delete_by_a_subquery_of_no_row() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE zd (k int, v int) USING column_only").await;
    ok(&db, &mut s, "INSERT INTO zd SELECT nullif(i, 6000), i % 7 FROM generate_series(1, 6000) i").await;
    super::declared_partition_statements::analytics::move_waiting(&db, "zd").await.map_err(|e| e.1).unwrap();
    ok(&db, &mut s, "CREATE TABLE ze (k int)").await;
    let e = tag(&db, &mut s, "DELETE FROM zd WHERE nope IN (SELECT k FROM ze)").await.expect_err("a column that is not there");
    assert!(e.contains("42703"), "{e}");
    for (cond, want) in [
        ("k IN (SELECT k FROM ze)", 0),
        ("k = ANY (SELECT k FROM ze)", 0),
        ("NOT (k NOT IN (SELECT k FROM ze))", 0),
        ("k IN (SELECT k FROM ze) OR v = 3", 857),
        ("v = 3 AND k NOT IN (SELECT k FROM ze)", 857),
        // The NULL too.
        ("k NOT IN (SELECT k FROM ze)", 6000),
    ] {
        ok(&db, &mut s, "BEGIN").await;
        assert_eq!(tag(&db, &mut s, &format!("DELETE FROM zd WHERE {cond}")).await, Ok(format!("DELETE {want}")), "{cond}");
        ok(&db, &mut s, "ROLLBACK").await;
    }
}

/// A text cast to a timestamp is a constant of the engine's in every
/// session's zone: one cast to `timestamp` is that wall clock, its own zone
/// dropped, and one cast to `timestamptz` the instant it names.
#[tokio::test(flavor = "multi_thread")]
async fn a_text_cast_to_a_timestamp_is_a_constant_in_every_zone() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE zt (id int, w timestamp, i timestamptz) USING column_only").await;
    ok(&db, &mut s, "INSERT INTO zt VALUES (1, '2026-07-01 10:00', '2026-07-01 10:00+00'), (2, '2026-07-01 07:00', '2026-07-01 07:00+00')").await;
    super::declared_partition_statements::analytics::move_waiting(&db, "zt").await.map_err(|e| e.1).unwrap();
    let cases = [
        ("w = '2026-07-01 10:00'::timestamp", 1, 1),
        ("w = CAST('2026-07-01 10:00+05' AS timestamp)", 1, 1),
        ("w IN ('2026-07-01 10:00'::timestamp, '2020-01-01'::timestamp)", 1, 1),
        // Athens is three hours east in July.
        ("i = '2026-07-01 10:00'::timestamptz", 1, 2),
        ("i = '2026-07-01 10:00'::timestamp", 1, 2),
        ("i = '2026-07-01 10:00+00'::timestamptz", 1, 1),
    ];
    crate::core::session_zone::connection(async {
        for (zone, east) in [("UTC", false), ("Europe/Athens", true)] {
            ok(&db, &mut s, &format!("SET TIME ZONE '{zone}'")).await;
            assert_eq!(crate::core::session_zone::current().is_utc(), !east, "{zone}");
            for (cond, utc, athens) in cases {
                let sql = format!("SELECT id FROM zt WHERE {cond}");
                assert!(engine_takes(&db, &sql).await, "{zone}: {cond}");
                let want = if east { athens } else { utc };
                assert_eq!(shown(&db, &mut s, &sql).await, want.to_string(), "{zone}: {cond}");
            }
        }
    })
    .await;
}
