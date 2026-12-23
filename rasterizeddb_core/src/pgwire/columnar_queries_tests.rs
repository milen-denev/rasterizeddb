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
