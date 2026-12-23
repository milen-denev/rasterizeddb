//! The types of a columnar table's columns: each is compared, sorted, joined
//! and shown as PostgreSQL has it, whether its rows are in row groups, wait
//! in the row files, or both; and a `DELETE` on a column-only table takes the
//! rows PostgreSQL's takes, or is refused and takes none. Every answer here
//! is PostgreSQL 18's.

use super::correlated_subquery_tests::pg_rows;
use super::owner_tests::{Session, ok, send, session};
use super::*;

/// Where a table's rows lie.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) enum Lie {
    /// In the row groups of a column-only table.
    Groups,
    /// In its row files: written one statement at a time.
    Files,
    /// The first half in its row groups, the rest in its row files.
    Both,
    /// In a columnar table, which keeps them in the row files too.
    Columnar,
}

pub(super) const ALL: [Lie; 4] = [Lie::Groups, Lie::Files, Lie::Both, Lie::Columnar];

/// The table `name` of `rows` (each a `VALUES` row), lying as `lie` says.
pub(super) async fn placed(db: &Arc<Database>, s: &mut Session, name: &str, columns: &str, rows: &[String], lie: Lie) {
    let first = match lie {
        Lie::Files => 0,
        Lie::Both => rows.len().div_ceil(2),
        _ => rows.len(),
    };
    // (Made so, not altered: that moves the rows behind the statement, at a
    // time of its own.)
    let method = if lie == Lie::Columnar { "columnar" } else { "column_only" };
    ok(db, s, &format!("CREATE TABLE {name} ({columns}) USING {method}")).await;
    for some in rows[..first].chunks(1500) {
        ok(db, s, &format!("INSERT INTO {name} VALUES {}", some.join(", "))).await;
    }
    if first > 0 && lie != Lie::Columnar {
        declared_partition_statements::analytics::move_waiting(db, name).await.map_err(|e| e.1).unwrap();
    }
    for some in rows[first..].chunks(1500) {
        ok(db, s, &format!("INSERT INTO {name} VALUES {}", some.join(", "))).await;
    }
    if lie != Lie::Columnar {
        let Some(crate::core::database::relation::Relation::Plain(table)) = db.relation(name) else { panic!("{name}") };
        let held = crate::core::columnar::store::figures(&table).await.unwrap().rows;
        assert_eq!(held, first as u64, "{name}: the rows in row groups");
    }
}

pub(super) fn rows_of(rows: &[&str]) -> Vec<String> {
    rows.iter().map(|r| r.to_string()).collect()
}

/// An answer as `psql -At` prints it, a row after ` / `.
pub(super) async fn shown(db: &Arc<Database>, s: &mut Session, sql: &str) -> String {
    let rows = pg_rows(db, s, sql).await;
    let line = |r: &Vec<Option<String>>| r.iter().map(|c| c.clone().unwrap_or_default()).collect::<Vec<_>>().join("|");
    rows.iter().map(line).collect::<Vec<_>>().join(" / ")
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

/// Each of `cases` over a table of `rows`, wherever they lie.
pub(super) async fn everywhere(columns: &str, rows: &[&str], cases: &[(&str, &str)]) {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for lie in ALL {
        placed(&db, &mut s, "t", columns, &rows_of(rows), lie).await;
        for (sql, want) in cases {
            assert_eq!(shown(&db, &mut s, sql).await, *want, "{lie:?}: {sql}");
        }
        ok(&db, &mut s, "DROP TABLE t").await;
    }
}

/// `DELETE FROM t WHERE …`, each in a block that is rolled back: how many
/// rows PostgreSQL takes, and whether a column-only table with row groups
/// refuses it (its rows stay).
pub(super) async fn deletes(columns: &str, rows: &[&str], cases: &[(&str, usize, bool)]) {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for lie in ALL {
        placed(&db, &mut s, "t", columns, &rows_of(rows), lie).await;
        for (cond, want, refused) in cases {
            ok(&db, &mut s, "BEGIN").await;
            let got = tag(&db, &mut s, &format!("DELETE FROM t WHERE {cond}")).await;
            if *refused && matches!(lie, Lie::Groups | Lie::Both) {
                let e = got.expect_err(cond);
                assert!(e.contains("0A000"), "{lie:?}: {cond}: {e}");
            } else {
                assert_eq!(got, Ok(format!("DELETE {want}")), "{lie:?}: {cond}");
                assert_eq!(shown(&db, &mut s, "SELECT count(*) FROM t").await, (rows.len() - want).to_string(), "{lie:?}: {cond}");
            }
            ok(&db, &mut s, "ROLLBACK").await;
            assert_eq!(shown(&db, &mut s, "SELECT count(*) FROM t").await, rows.len().to_string(), "{lie:?}: {cond}");
        }
        ok(&db, &mut s, "DROP TABLE t").await;
    }
}

const WHOLE: &str = "id int, bb bytea, a int[], jb jsonb, r int4range, bt bit(4), v text";
const WHOLE_ROWS: [&str; 4] = [
    r#"(1, '\x61', '{1,2,3}', '{"a":10}', '[1,5)', '1010', 'x')"#,
    r#"(2, '\x00ff', '{10}', '{"a":10.0}', '[2,3)', '1111', 'y')"#,
    "(3, NULL, NULL, NULL, NULL, NULL, NULL)",
    r#"(4, '\xe9', '{1,2,3}', '1', 'empty', '0000', 'z')"#,
];

#[tokio::test(flavor = "multi_thread")]
async fn bytea_is_compared_as_bytes() {
    everywhere(
        WHOLE,
        &WHOLE_ROWS,
        &[
            (r"SELECT id FROM t WHERE bb = '\x61' ORDER BY id", "1"),
            (r"SELECT id FROM t WHERE bb <> '\x61' ORDER BY id", "2 / 4"),
            (r"SELECT id FROM t WHERE bb > '\x61' ORDER BY id", "4"),
            (r"SELECT id FROM t WHERE bb IN ('\x61', '\x00ff') ORDER BY id", "1 / 2"),
            ("SELECT id, bb FROM t ORDER BY bb, id", r"2|\x00ff / 1|\x61 / 4|\xe9 / 3|"),
            ("SELECT min(bb), max(bb), count(DISTINCT bb) FROM t", r"\x00ff|\xe9|3"),
            ("SELECT id, encode(bb, 'hex'), bb::text, length(bb) FROM t ORDER BY id", r"1|61|\x61|1 / 2|00ff|\x00ff|2 / 3||| / 4|e9|\xe9|1"),
            (r"SELECT id, bb || '\x01'::bytea FROM t ORDER BY id", r"1|\x6101 / 2|\x00ff01 / 3| / 4|\xe901"),
            ("SELECT id, CASE WHEN id < 3 THEN bb END FROM t ORDER BY id", r"1|\x61 / 2|\x00ff / 3| / 4|"),
        ],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn arrays_and_documents_are_not_compared_as_their_stored_bytes() {
    everywhere(
        WHOLE,
        &WHOLE_ROWS,
        &[
            (
                "SELECT id, a, jb, r, bt FROM t ORDER BY id",
                r#"1|{1,2,3}|{"a": 10}|[1,5)|1010 / 2|{10}|{"a": 10.0}|[2,3)|1111 / 3|||| / 4|{1,2,3}|1|empty|0000"#,
            ),
            ("SELECT id FROM t WHERE a = '{1,2,3}' ORDER BY id", "1 / 4"),
            ("SELECT id FROM t WHERE a <> '{1,2,3}' ORDER BY id", "2"),
            ("SELECT id FROM t WHERE a > '{1,2,3}' ORDER BY id", "2"),
            ("SELECT id FROM t WHERE a IS NOT NULL ORDER BY id", "1 / 2 / 4"),
            (r#"SELECT id FROM t WHERE jb = '{"a":10}' ORDER BY id"#, "1 / 2"),
            (r#"SELECT id FROM t WHERE jb <> '{"a": 10}' ORDER BY id"#, "4"),
            ("SELECT id FROM t WHERE r = '[1,5)' ORDER BY id", "1"),
            ("SELECT id FROM t WHERE bt = '1010' ORDER BY id", "1"),
            ("SELECT count(a), count(jb), count(*) FROM t", "3|3|4"),
            ("SELECT id FROM t ORDER BY a, id", "1 / 4 / 2 / 3"),
            ("SELECT x.id, y.id FROM t x JOIN t y ON x.a = y.a WHERE x.id < y.id ORDER BY 1, 2", "1|4"),
            ("SELECT id, a FROM t WHERE id < 3 UNION ALL SELECT id, a FROM t WHERE id = 4 ORDER BY 1", "1|{1,2,3} / 2|{10} / 4|{1,2,3}"),
        ],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_delete_by_a_value_with_no_byte_order_takes_the_right_rows() {
    deletes(
        WHOLE,
        &WHOLE_ROWS,
        &[
            ("a <> '{1,2,3}'", 1, false),
            (r#"jb <> '{"a": 10}'"#, 1, false),
            (r"bb = '\x61'", 1, false),
            (r"bb <> '\x61'", 2, false),
            (r"bb IN ('\x61', '\x00ff')", 2, false),
            ("a IS NULL", 1, false),
            ("jb IS NOT NULL AND id > 1", 2, false),
        ],
    )
    .await;
}

/// The conditions that were a fault's own counts, over enough rows to fill
/// row groups.
#[tokio::test(flavor = "multi_thread")]
async fn conditions_on_arrays_and_documents_count_as_postgresql() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    let mut rows: Vec<String> = (1..=9000).map(|i| format!("({i}, '{{\"k\":{i}}}', '{{{i},{}}}')", i + 1)).collect();
    rows.push("(9001, NULL, NULL)".into());
    rows.push("(9002, '{\"k\":9002}', NULL)".into());
    let few: Vec<String> = (1..=100).map(|i| format!("('{{\"k\":{i}}}')")).collect();
    ok(&db, &mut s, "CREATE TABLE few (j jsonb)").await;
    ok(&db, &mut s, &format!("INSERT INTO few VALUES {}", few.join(", "))).await;
    for lie in [Lie::Groups, Lie::Columnar] {
        placed(&db, &mut s, "t", "id int, j jsonb, a int[]", &rows, lie).await;
        // (The last two: a refusal of the row executor's is no wrong answer.)
        for (cond, want, may_refuse) in [
            (r#"j <> '{"k":5}'"#, 9000, false),
            ("a <> '{26,27}'", 8999, false),
            (r#"j IS DISTINCT FROM '{"k":5}'"#, 9001, false),
            ("a NOT IN ('{26,27}', '{1,2}')", 8998, true),
            ("j NOT IN (SELECT j FROM few)", 8901, true),
        ] {
            let sql = format!("SELECT count(*) FROM t WHERE {cond}");
            if may_refuse && send(&db, &mut s, &sql).await.is_err() {
                continue;
            }
            assert_eq!(shown(&db, &mut s, &sql).await, want.to_string(), "{lie:?}: {cond}");
        }
        if lie == Lie::Groups {
            for (cond, want) in [
                (r#"j <> '{"k":5}'"#, 9000),
                ("a <> '{26,27}'", 8999),
                (r#"j IS DISTINCT FROM '{"k":5}'"#, 9001),
                ("a NOT IN ('{26,27}', '{1,2}')", 8998),
            ] {
                ok(&db, &mut s, "BEGIN").await;
                let got = tag(&db, &mut s, &format!("DELETE FROM t WHERE {cond}")).await;
                assert_eq!(got, Ok(format!("DELETE {want}")), "{cond}");
                ok(&db, &mut s, "ROLLBACK").await;
            }
            assert_eq!(shown(&db, &mut s, "SELECT count(*) FROM t").await, "9002");
        }
        ok(&db, &mut s, "DROP TABLE t").await;
    }
}

/// A partitioned table with one column-only partition: its rows and those of
/// the row partition are compared alike, and a `DELETE` takes those of both.
#[tokio::test(flavor = "multi_thread")]
async fn one_column_only_partition_answers_as_the_others() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE pp (id int, ts timestamp, a int[], jb jsonb) PARTITION BY RANGE (ts)").await;
    ok(&db, &mut s, "CREATE TABLE pp1 PARTITION OF pp FOR VALUES FROM ('2026-01-01') TO ('2026-02-01')").await;
    ok(&db, &mut s, "CREATE TABLE pp2 PARTITION OF pp FOR VALUES FROM ('2026-02-01') TO ('2026-03-01')").await;
    ok(
        &db,
        &mut s,
        r#"INSERT INTO pp VALUES (1, '2026-01-05', '{1,2,3}', '{"a":10}'), (2, '2026-02-05', '{1,2,3}', '{"a":10}'), (3, '2026-02-06', '{10}', '{"a":2}'), (4, '2026-01-07', '{7}', '1')"#,
    )
    .await;
    ok(&db, &mut s, "ALTER TABLE pp2 SET ACCESS METHOD column_only").await;
    // (Its rows are moved into row groups behind the statement.)
    let Some(crate::core::database::relation::Relation::Plain(table)) = db.relation("pp2") else { panic!("pp2") };
    for _ in 0..500 {
        if crate::core::columnar::store::figures(&table).await.unwrap().rows == 2 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    drop(table);
    for (sql, want) in [
        ("SELECT id FROM pp WHERE a = '{1,2,3}' ORDER BY id", "1 / 2"),
        ("SELECT id FROM pp2 WHERE a = '{1,2,3}' ORDER BY id", "2"),
        (r#"SELECT id FROM pp WHERE jb = '{"a":10}' ORDER BY id"#, "1 / 2"),
        ("SELECT id, a FROM pp ORDER BY id", "1|{1,2,3} / 2|{1,2,3} / 3|{10} / 4|{7}"),
        ("SELECT id FROM pp ORDER BY a, id", "1 / 2 / 4 / 3"),
    ] {
        assert_eq!(shown(&db, &mut s, sql).await, want, "{sql}");
    }
    assert_eq!(tag(&db, &mut s, "DELETE FROM pp WHERE a <> '{1,2,3}'").await, Ok("DELETE 2".into()));
    assert_eq!(shown(&db, &mut s, "SELECT id FROM pp ORDER BY id").await, "1 / 2");
}

/// A `cidr` is compared with an `inet`, and joined by one.
#[tokio::test(flavor = "multi_thread")]
async fn a_cidr_is_compared_with_an_inet() {
    let columns = "id int, k cidr, i inet";
    let rows = [
        "(1, '10.0.0.0/8', '10.0.0.0/8')",
        "(2, '10.1.0.0/16', '10.1.2.3')",
        "(3, '192.168.1.5/32', '192.168.1.5')",
        "(4, NULL, NULL)",
    ];
    everywhere(
        columns,
        &rows,
        &[
            ("SELECT id, k, i FROM t ORDER BY id", "1|10.0.0.0/8|10.0.0.0/8 / 2|10.1.0.0/16|10.1.2.3 / 3|192.168.1.5/32|192.168.1.5 / 4||"),
            ("SELECT id FROM t WHERE k = inet '10.0.0.0/8' ORDER BY id", "1"),
            ("SELECT id FROM t WHERE k = i ORDER BY id", "1 / 3"),
            ("SELECT id FROM t WHERE k <> i ORDER BY id", "2"),
            ("SELECT x.id, y.id FROM t x JOIN t y ON x.k = y.i ORDER BY 1, 2", "1|1 / 3|3"),
            ("SELECT id, k::inet FROM t ORDER BY id", "1|10.0.0.0/8 / 2|10.1.0.0/16 / 3|192.168.1.5 / 4|"),
        ],
    )
    .await;
    deletes(columns, &rows, &[("k = '10.0.0.0/8'::inet", 1, false), ("k = i", 2, false), ("k <> i", 1, false)]).await;
}

const CLOCK: &str = "id int, tm time, tz timetz, iv interval, p point, l line, s lseg, b box, c circle";
const CLOCK_ROWS: [&str; 5] = [
    "(1, '10:00', '10:00+02', '1 day', '(1,2)', '{1,2,3}', '[(0,0),(1,1)]', '((0,0),(1,1))', '<(0,0),1>')",
    "(2, '11:00', '08:00+00', '02:00:00', '(1.5,-2)', '{1,0,3}', '[(0,0),(2,1)]', '((0,0),(2,1))', '<(1,0),2>')",
    "(3, '09:00', '00:00-05', '1 mon', NULL, NULL, NULL, NULL, NULL)",
    "(4, NULL, NULL, NULL, '(0,0)', '{0,1,0}', '[(3,3),(1,1)]', '((5,5),(1,1))', '<(3,4),5>')",
    "(5, '23:59:59.5', '23:00+00', '01:30:00', NULL, NULL, NULL, NULL, NULL)",
];

#[tokio::test(flavor = "multi_thread")]
async fn times_intervals_and_shapes_are_read() {
    everywhere(
        CLOCK,
        &CLOCK_ROWS,
        &[
            ("SELECT id, tm, tz, iv FROM t ORDER BY id", "1|10:00:00|10:00:00+02|1 day / 2|11:00:00|08:00:00+00|02:00:00 / 3|09:00:00|00:00:00-05|1 mon / 4||| / 5|23:59:59.5|23:00:00+00|01:30:00"),
            (
                "SELECT id, p, l, s, b, c FROM t WHERE id < 5 ORDER BY id",
                "1|(1,2)|{1,2,3}|[(0,0),(1,1)]|(1,1),(0,0)|<(0,0),1> / 2|(1.5,-2)|{1,0,3}|[(0,0),(2,1)]|(2,1),(0,0)|<(1,0),2> / 3||||| / 4|(0,0)|{0,1,0}|[(3,3),(1,1)]|(5,5),(1,1)|<(3,4),5>",
            ),
            ("SELECT id FROM t WHERE tm > '09:30' ORDER BY id", "1 / 2 / 5"),
            ("SELECT id FROM t WHERE tm >= TIME '10:00' AND tm < '23:59:59.6'::time ORDER BY id", "1 / 2 / 5"),
            ("SELECT id FROM t WHERE tm = '11:00' OR tm IS NULL ORDER BY id", "2 / 4"),
            ("SELECT id FROM t WHERE tm IN ('10:00', '09:00:00', '12:00') ORDER BY id", "1 / 3"),
            ("SELECT id, tm FROM t ORDER BY tm, id", "3|09:00:00 / 1|10:00:00 / 2|11:00:00 / 5|23:59:59.5 / 4|"),
            ("SELECT min(tm), max(tm), count(tm), count(DISTINCT tm) FROM t", "09:00:00|23:59:59.5|4|4"),
            ("SELECT tm, count(*) FROM t GROUP BY tm ORDER BY tm DESC", "|1 / 23:59:59.5|1 / 11:00:00|1 / 10:00:00|1 / 09:00:00|1"),
            ("SELECT x.id, y.id FROM t x JOIN t y ON x.tm = y.tm ORDER BY 1", "1|1 / 2|2 / 3|3 / 5|5"),
            ("SELECT id, tm::text || 'h' FROM t WHERE id < 3 ORDER BY id", "1|10:00:00h / 2|11:00:00h"),
            ("SELECT id FROM t WHERE tm = (SELECT max(tm) FROM t)", "5"),
            ("SELECT min(iv), max(iv), min(tz), max(tz) FROM t", "01:30:00|1 mon|00:00:00-05|23:00:00+00"),
            ("SELECT id FROM t WHERE iv = '1 day' ORDER BY id", "1"),
            ("SELECT id FROM t WHERE iv > '2 days' ORDER BY id", "3"),
            ("SELECT id FROM t ORDER BY iv, id", "5 / 2 / 1 / 3 / 4"),
            ("SELECT count(iv), count(p), count(*) FROM t", "4|3|5"),
        ],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_delete_by_a_time_takes_the_rows_of_that_time() {
    deletes(
        CLOCK,
        &CLOCK_ROWS,
        &[
            ("tm > '09:30'", 3, false),
            ("tm = '11:00'", 1, false),
            ("tm <> '11:00'", 3, false),
            ("tm NOT IN ('11:00', '09:00')", 2, false),
            ("tm IS NULL", 1, false),
            ("iv > '2 days'", 1, false),
            ("iv IS NOT NULL AND id > 1", 3, false),
        ],
    )
    .await;
}

/// The view over a settling table's two sides reads both with one type.
#[tokio::test(flavor = "multi_thread")]
async fn a_settled_rows_time_and_interval_are_read_beside_the_rest() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE SETTLING TABLE st (id bigint PRIMARY KEY, done boolean NOT NULL, tm time, iv interval) SETTLE WHEN (done)").await;
    ok(&db, &mut s, "INSERT INTO st VALUES (1, true, '10:00', '1 day'), (2, false, '11:00', '02:00:00'), (3, true, '09:00', '1 mon'), (4, false, NULL, NULL)").await;
    let all = "1|10:00:00|1 day / 2|11:00:00|02:00:00 / 3|09:00:00|1 mon / 4||";
    assert_eq!(shown(&db, &mut s, "SELECT id, tm, iv FROM st_all ORDER BY id").await, all);
    ok(&db, &mut s, "SETTLE TABLE st").await;
    assert_eq!(shown(&db, &mut s, "SELECT count(*) FROM st_settled").await, "2");
    assert_eq!(shown(&db, &mut s, "SELECT id, tm, iv FROM st_all ORDER BY id").await, all);
    assert_eq!(shown(&db, &mut s, "SELECT id FROM st_all WHERE tm > '09:30' ORDER BY id").await, "1 / 2");
}

/// `"Name"` and `name` are two columns, and each is the one named.
#[tokio::test(flavor = "multi_thread")]
async fn a_quoted_name_in_mixed_case_is_the_column_it_names() {
    let columns = r#"id int, "Name" text, title text, "Order No" int"#;
    let rows = ["(1, 'A', 'x', 10)", "(2, 'B', 'y', 20)", "(3, 'A', 'y', NULL)", "(4, NULL, 'x', 40)"];
    everywhere(
        columns,
        &rows,
        &[
            (r#"SELECT id, "Name" FROM t ORDER BY id"#, "1|A / 2|B / 3|A / 4|"),
            (r#"SELECT id, title FROM t WHERE "Name" = 'A' ORDER BY id"#, "1|x / 3|y"),
            (r#"SELECT id FROM t WHERE title = 'x' ORDER BY id"#, "1 / 4"),
            (r#"SELECT "Name", count(*), sum("Order No") FROM t GROUP BY "Name" ORDER BY "Name""#, "A|2|10 / B|1|20 / |1|40"),
            (r#"SELECT TITLE, max(t."Order No") FROM t GROUP BY Title ORDER BY title"#, "x|40 / y|20"),
            (r#"SELECT x.id, y.id FROM t x JOIN t y ON x."Order No" = y."Order No" WHERE y."Name" = 'B'"#, "2|2"),
            (r#"SELECT d."Name" FROM (SELECT DISTINCT "Name" FROM t) d WHERE d."Name" IS NOT NULL ORDER BY 1"#, "A / B"),
            ("SELECT * FROM t WHERE id = 1", "1|A|x|10"),
        ],
    )
    .await;
    deletes(columns, &rows, &[(r#""Name" = 'A'"#, 2, false), ("title = 'x'", 2, false), (r#""Order No" > 15 AND "Name" IS NOT NULL"#, 1, false)]).await;
}

const NARROW: &str = "id int, c char(4), c2 char(2), vc varchar(5), tx text, f4 real, f8 float8, ts timestamp, i int";
const NARROW_ROWS: [&str; 5] = [
    "(1, 'ab', 'ab', 'ab', 'ab', 0.1, 0.1, '2026-01-05', 1)",
    "(2, 'ab', 'cd', 'ab ', 'ab ', 0.5, 0.5, '2026-01-05 10:00:00.5', 2)",
    "(3, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)",
    "(4, 'x', 'x', 'y', 'x', -2.25, 7, '1999-12-31', 0)",
    "(5, '', '', ' ', ' ', 1e30, 1e30, '2026-01-05', 4)",
];

#[tokio::test(flavor = "multi_thread")]
async fn a_real_is_shown_and_compared_as_a_real() {
    everywhere(
        NARROW,
        &NARROW_ROWS,
        &[
            ("SELECT id, f4::text, f4::float8, coalesce(f4, 0), CASE WHEN id > 0 THEN f4 END FROM t WHERE id < 4 ORDER BY id", "1|0.1|0.10000000149011612|0.1|0.1 / 2|0.5|0.5|0.5|0.5 / 3|||0|"),
            ("SELECT id, concat(f4, 'x'), f4 || 'y', -f4, abs(f4) FROM t WHERE id IN (1, 4) ORDER BY id", "1|0.1x|0.1y|-0.1|0.1 / 4|-2.25x|-2.25y|2.25|2.25"),
            ("SELECT coalesce(f4, f8), coalesce(f4, 0.5) FROM t WHERE id = 1", "0.10000000149011612|0.1"),
            ("SELECT f4::numeric FROM t WHERE id = 1", "0.1"),
            ("SELECT f4 * 2, f4 + i FROM t WHERE id = 1", "0.20000000298023224|1.1000000014901161"),
            ("SELECT sum(f4), avg(f4), min(f4), max(f4) FROM t WHERE id < 5", "-1.65|-0.5499999995032946|-2.25|0.5"),
            ("SELECT id, sum(f4) OVER (ORDER BY id) FROM t WHERE id < 3 ORDER BY id", "1|0.1 / 2|0.6"),
            ("SELECT count(*) FROM t WHERE f4 = 0.1", "0"),
            ("SELECT id FROM t WHERE f4 = '0.1'", "1"),
            ("SELECT id FROM t WHERE f4 = 0.1::real", "1"),
            ("SELECT id FROM t WHERE f4 IN (0.1, 0.5) ORDER BY id", "1 / 2"),
            ("SELECT count(*) FROM t WHERE f4 IN (0.1)", "0"),
            ("SELECT id FROM t WHERE f4 IN (0.1::float8, 0.5) ORDER BY id", "2"),
            ("SELECT id FROM t WHERE f4 = (SELECT min(f4) FROM t WHERE f4 > 0)", "1"),
            ("SELECT f4 FROM t WHERE id = 1 UNION ALL SELECT f8 FROM t WHERE id = 1", "0.10000000149011612 / 0.1"),
            ("SELECT json_build_object('f', f4, 't', ts) FROM t WHERE id = 2", r#"{"f" : 0.5, "t" : "2026-01-05T10:00:00.5"}"#),
        ],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_character_n_is_compared_and_shown_with_its_blanks_where_they_count() {
    everywhere(
        NARROW,
        &NARROW_ROWS,
        &[
            ("SELECT id FROM t WHERE c = vc ORDER BY id", "1 / 2 / 5"),
            ("SELECT id FROM t WHERE c <> vc ORDER BY id", "4"),
            ("SELECT id FROM t WHERE c = tx ORDER BY id", "1 / 4"),
            ("SELECT id FROM t WHERE c <> tx ORDER BY id", "2 / 5"),
            ("SELECT id FROM t WHERE c = c2 ORDER BY id", "1 / 4 / 5"),
            ("SELECT id FROM t WHERE c = 'ab  ' ORDER BY id", "1 / 2"),
            ("SELECT count(*) FROM t WHERE c = 'ab '::text", "0"),
            ("SELECT id FROM t WHERE c IN ('ab ', 'q') ORDER BY id", "1 / 2"),
            ("SELECT id FROM t WHERE vc IN ('ab ', 'q') ORDER BY id", "2"),
            ("SELECT a.id, b.id FROM t a JOIN t b ON a.c = b.vc ORDER BY 1, 2", "1|1 / 1|2 / 2|1 / 2|2 / 5|5"),
            ("SELECT a.id, b.id FROM t a JOIN t b ON a.c = b.tx ORDER BY 1, 2", "1|1 / 2|1 / 4|4"),
            ("SELECT id FROM t WHERE c IN (SELECT vc FROM t) ORDER BY id", "1 / 2 / 5"),
            ("SELECT id FROM t WHERE c IN (SELECT tx FROM t) ORDER BY id", "1 / 2 / 4"),
            ("SELECT id, '[' || c::text || ']', '[' || c || ']', length(c) FROM t WHERE id < 5 ORDER BY id", "1|[ab]|[ab]|2 / 2|[ab]|[ab]|2 / 3||| / 4|[x]|[x]|1"),
            ("SELECT id, coalesce(c, '-') FROM t WHERE id < 5 ORDER BY id", "1|ab   / 2|ab   / 3|- / 4|x   "),
            ("SELECT id, CASE WHEN id > 0 THEN c END FROM t WHERE id < 5 ORDER BY id", "1|ab   / 2|ab   / 3| / 4|x   "),
            ("SELECT id FROM t WHERE coalesce(c, 'zz') = 'ab' ORDER BY id", "1 / 2"),
        ],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_delete_by_a_real_or_a_character_n_takes_postgresqls_rows() {
    // Rows beside these, for a delete that takes one too many.
    deletes("id int, c char(4), vc varchar(5)", &["(1, 'ab', 'ab')", "(2, 'ab', 'ab ')", "(3, NULL, 'q')"], &[("c <> vc", 0, false), ("c = vc", 2, false)]).await;
    deletes("id int, a char(4)", &["(1, 'x')", "(2, 'y')"], &[("a = 'x '::text", 0, false), ("a = 'x '", 1, false), ("a <> 'x'", 1, false)]).await;
    deletes(
        "id int, f4 real",
        &["(1, 0.1)", "(2, 0.5)", "(3, 1)", "(4, 2)", "(5, -0.25)", "(6, NULL)"],
        &[("f4 NOT IN (0.1, 0.5)", 3, false), ("f4 IN (0.1, 0.5)", 2, false), ("f4::text = '0.1'", 1, false), ("f4 = 0.5", 1, false)],
    )
    .await;
}

const EDGES: &str = "id int, i2 smallint, i4 int, i8 bigint, d float8, b bool, s text, dt date, ts timestamp";
const EDGE_ROWS: [&str; 3] = [
    "(1, -32768, -2147483648, -9223372036854775808, 0, true, 'abc', '2026-01-10', '2026-01-05 10:00')",
    "(2, 5, 7, 9, 2.5, false, 'abcd', '2026-01-01', '2026-01-05 23:00')",
    "(3, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)",
];

#[tokio::test(flavor = "multi_thread")]
async fn a_result_past_its_types_range_is_an_error_and_not_a_number() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for lie in ALL {
        placed(&db, &mut s, "t", EDGES, &rows_of(&EDGE_ROWS), lie).await;
        for (sql, code, says) in [
            ("SELECT -i4 FROM t", "22003", "integer out of range"),
            ("SELECT -i2 FROM t", "22003", "smallint out of range"),
            ("SELECT abs(i4) FROM t", "22003", "integer out of range"),
            ("SELECT abs(i2) FROM t", "22003", "smallint out of range"),
            ("SELECT -i8 FROM t", "22003", "bigint out of range"),
            ("SELECT abs(i8) FROM t", "22003", "bigint out of range"),
            ("SELECT i8 / -1 FROM t", "22003", "bigint out of range"),
            ("SELECT i8 + (-1) FROM t", "22003", "bigint out of range"),
            ("SELECT 1 / d FROM t", "22012", "division by zero"),
            ("SELECT 0 / d FROM t", "22012", "division by zero"),
            ("SELECT d * 1e308::float8 * 10 FROM t", "22003", "value out of range: overflow"),
            ("SELECT exp(d * 1000) FROM t", "22003", "value out of range: overflow"),
            ("SELECT exp(d * -1000) FROM t", "22003", "value out of range: underflow"),
            ("SELECT substring(s, 1, -1) FROM t", "22011", "negative substring length not allowed"),
        ] {
            let e = send(&db, &mut s, sql).await.expect_err(sql);
            assert!(e.contains(code) && e.contains(says), "{lie:?}: {sql}: {e}");
        }
        ok(&db, &mut s, "DROP TABLE t").await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_error_of_a_row_that_is_left_out_is_none() {
    everywhere(
        EDGES,
        &EDGE_ROWS,
        &[
            ("SELECT id, -i4, -i2, -i8, abs(i4) FROM t WHERE id > 1 ORDER BY id", "2|-7|-5|-9|7 / 3||||"),
            ("SELECT id, CASE WHEN id > 1 THEN -i4 END FROM t ORDER BY id", "1| / 2|-7 / 3|"),
            ("SELECT id, CASE WHEN d <> 0 THEN 1 / d END FROM t ORDER BY id", "1| / 2|0.4 / 3|"),
            ("SELECT id FROM t WHERE id > 1 AND 1 / d > 0", "2"),
            ("SELECT id, i8 % -1, i4 % -1 FROM t ORDER BY id", "1|0|0 / 2|0|0 / 3||"),
            ("SELECT sum((-i4::bigint)) FROM t WHERE id = 1", "2147483648"),
            ("SELECT id, nullif(-d, 0), -d = 0, -d < 0, -d IN (0, 1) FROM t ORDER BY id", "1||t|f|t / 2|-2.5|f|t|f / 3||||"),
            ("SELECT id, dt - ts::date, ts::date - dt FROM t ORDER BY id", "1|5|-5 / 2|-4|4 / 3||"),
        ],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn infinity_and_nan_go_through_arithmetic_as_they_are() {
    everywhere(
        "id int, d float8, z float8",
        &["(1, 'Infinity', 0)", "(2, '-Infinity', 1)", "(3, 'NaN', 0)", "(4, NULL, 0)"],
        &[
            ("SELECT id, 1.7e308::float8 + d, d * 10 FROM t ORDER BY id", "1|Infinity|Infinity / 2|-Infinity|-Infinity / 3|NaN|NaN / 4||"),
            ("SELECT id, d / z FROM t WHERE id > 1 ORDER BY id", "2|-Infinity / 3|NaN / 4|"),
            ("SELECT id, 1 / d FROM t WHERE id < 3 ORDER BY id", "1|0 / 2|-0"),
            ("SELECT id FROM t WHERE d = 'NaN'", "3"),
            ("SELECT id FROM t WHERE d > 1 ORDER BY id", "1 / 3"),
        ],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_bare_null_is_a_condition() {
    everywhere(
        EDGES,
        &EDGE_ROWS,
        &[
            ("SELECT id FROM t WHERE b AND NULL", ""),
            ("SELECT id FROM t WHERE NULL", ""),
            ("SELECT id FROM t WHERE NOT NULL", ""),
            ("SELECT id FROM t WHERE id = 1 OR NULL", "1"),
            ("SELECT count(*) FROM t GROUP BY b HAVING NULL", ""),
            ("SELECT count(*) FILTER (WHERE NULL) FROM t", "0"),
            ("SELECT id, CASE WHEN NULL THEN 1 ELSE 2 END FROM t ORDER BY id", "1|2 / 2|2 / 3|2"),
            ("SELECT x.id FROM t x JOIN t y ON x.id = y.id AND NULL", ""),
            ("SELECT x.id FROM t x LEFT JOIN t y ON NULL ORDER BY 1", "1 / 2 / 3"),
        ],
    )
    .await;
    // A DELETE by one, where the engine looks for its rows.
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    placed(&db, &mut s, "t", EDGES, &rows_of(&EDGE_ROWS), Lie::Groups).await;
    assert_eq!(tag(&db, &mut s, "DELETE FROM t WHERE NULL").await, Ok("DELETE 0".into()));
    assert_eq!(tag(&db, &mut s, "DELETE FROM t WHERE b AND NULL").await, Ok("DELETE 0".into()));
    assert_eq!(tag(&db, &mut s, "DELETE FROM t WHERE id = 1 OR NULL").await, Ok("DELETE 1".into()));
    assert_eq!(shown(&db, &mut s, "SELECT id FROM t ORDER BY id").await, "2 / 3");
}
