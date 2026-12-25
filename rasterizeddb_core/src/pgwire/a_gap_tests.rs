//! Small gaps against PostgreSQL that 1.2.10 closes: a user's own text that
//! looks like the engine's, an enum's name, joins that merge columns, lateral
//! items and `pg_sleep` over rows. Every answer is PostgreSQL 18's, written as
//! in `type_round_tests`.

use super::feature_round_tests::{db, ok, q};
use super::owner_tests::{Session, session};
use super::r14_undo_tests::notices;
use super::param_type_tests::described;
use super::type_round_tests::{answers, once_in, said};
use super::*;
use std::time::{Duration, Instant};

/// The DETAIL and the HINT of the error of `sql`.
async fn detail(db: &Arc<Database>, s: &mut Session, sql: &str) -> String {
    let error = q(db, s, sql).await.expect_err(sql);
    let field = |k: char| error.split('\0').find_map(|f| f.strip_prefix(k)).unwrap_or("-").to_string();
    format!("{}|{}", field('D'), field('H'))
}

/// Breaks when a text a user wrote is shown with `_0x20_` read as the space
/// a stored name has there: in what a `RAISE` says, whose code and fields
/// went with it, a comment, a label, a literal of a definition, a key.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_user_s_text_is_not_read_as_a_stored_name() {
    let raise = "DO $$ BEGIN RAISE EXCEPTION 'x a_0x20_b' USING DETAIL = 'd_0x20_d', HINT = 'h_0x20_h', ERRCODE = '23514'; END $$";
    let label = "SELECT enumlabel FROM pg_enum WHERE enumtypid = 'lab'::regtype";
    once_in(&[""], &["CREATE TABLE u (t text PRIMARY KEY, n int CHECK (n > 0), \"a b\" text)", "CREATE TYPE lab AS ENUM ('a_0x20_b')"], &[
        (raise, "!23514 x a_0x20_b"),
        ("COMMENT ON TABLE u IS 'a_0x20_b c'", ""),
        ("COMMENT ON COLUMN u.\"a b\" IS 'a_0x20_b'", ""),
        ("SELECT obj_description('u'::regclass), col_description('u'::regclass, 3)", "a_0x20_b c|a_0x20_b"),
        ("SELECT description FROM pg_description WHERE objoid = 'u'::regclass ORDER BY objsubid", "a_0x20_b c / a_0x20_b"),
        (label, "a_0x20_b"),
        ("ALTER TABLE u ADD d text DEFAULT 'a_0x20_b'", ""),
        ("SELECT pg_get_expr(adbin, adrelid) FROM pg_attrdef WHERE adrelid = 'u'::regclass", "'a_0x20_b'::text"),
        ("INSERT INTO u VALUES ('a_0x20_b', 1) RETURNING t, d", "a_0x20_b|a_0x20_b"),
        ("SELECT * FROM \"no t\"", "!42P01 relation \"no t\" does not exist"),
    ])
    .await;
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE u (t text PRIMARY KEY, n int CHECK (n > 0))").await;
    ok(&db, &mut s, "INSERT INTO u VALUES ('a_0x20_b', 1)").await;
    for (sql, told) in [
        (raise, "d_0x20_d|h_0x20_h"),
        ("INSERT INTO u VALUES ('a_0x20_b', 1)", "Key (t)=(a_0x20_b) already exists.|-"),
        ("INSERT INTO u VALUES ('x_0x20_y', 0)", "Failing row contains (x_0x20_y, 0).|-"),
        ("SELECT 'a_0x20_b'::json", "Token \"a_0x20_b\" is invalid.|-"),
    ] {
        assert_eq!(detail(&db, &mut s, sql).await, told, "{sql}");
    }
    let said = notices(&db, &mut s, "DO $$ BEGIN RAISE NOTICE 'n a_0x20_b'; END $$").await;
    assert_eq!(said, ["NOTICE 00000 n a_0x20_b"]);
}

const NAMED: &[&str] = &[
    "CREATE TYPE mood AS ENUM ('sad', 'ok')",
    "CREATE TYPE \"Mood X\" AS ENUM ('a')",
    "CREATE TYPE \"my mood\" AS ENUM ('a')",
    "CREATE TYPE \"user\" AS ENUM ('a')",
    "CREATE DOMAIN \"my dom\" AS int CHECK (VALUE > 0)",
    "CREATE TABLE en (id int, m mood, x \"Mood X\", y \"my mood\", u \"user\"){u}",
    "INSERT INTO en VALUES (1, 'ok', 'a', 'a', 'a')",
];

/// Breaks when an enum's name that needs quotes is told without them, or a
/// value of the type is said to be a `text`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_enum_is_told_by_its_name() {
    answers(NAMED, &[
        ("SELECT 'x'::mood", "!22P02 invalid input value for enum mood: \"x\""),
        ("SELECT 'x'::\"Mood X\"", "!22P02 invalid input value for enum \"Mood X\": \"x\""),
        ("SELECT 'x'::\"my mood\"", "!22P02 invalid input value for enum \"my mood\": \"x\""),
        ("SELECT 'x'::\"user\"", "!22P02 invalid input value for enum \"user\": \"x\""),
        ("INSERT INTO en (id, y) VALUES (2, 'x')", "!22P02 invalid input value for enum \"my mood\": \"x\""),
        ("UPDATE en SET x = 'zz'", "!22P02 invalid input value for enum \"Mood X\": \"zz\""),
        ("SELECT id FROM en WHERE x = 'zz'", "!22P02 invalid input value for enum \"Mood X\": \"zz\""),
        ("SELECT 0::\"my dom\"", "!23514 value for domain \"my dom\" violates check constraint \"my dom_check\""),
        ("SELECT pg_typeof(m), pg_typeof(x), pg_typeof(y), pg_typeof(u), pg_typeof('ok'::mood), pg_typeof(m::text) FROM en",
            "mood|\"Mood X\"|\"my mood\"|\"user\"|mood|text"),
        ("SELECT pg_typeof(s.y), pg_typeof(array_agg(s.y)) FROM (SELECT y FROM en) s GROUP BY s.y", "\"my mood\"|\"my mood\"[]"),
    ])
    .await;
}

const JOINED: &[&str] = &[
    "CREATE TABLE a (id int, x int){u}",
    "CREATE TABLE b (id int, y int, x int){u}",
    "INSERT INTO a VALUES (1, 10), (2, 20), (3, NULL)",
    "INSERT INTO b VALUES (2, 5, 20), (3, 6, 1), (4, 7, 9)",
];

/// Breaks when a position, or a key that merges two columns, is read as its
/// text alone: a comparison is no term of an `ORDER BY`, `id + 1` no column.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_position_and_a_merged_key_of_a_join_are_computed() {
    answers(JOINED, &[
        ("SELECT a.x = b.x FROM a JOIN b ON a.id = b.id ORDER BY 1", "t / NULL"),
        ("SELECT a.x = b.x, count(*) FROM a JOIN b ON a.id = b.id GROUP BY 1 ORDER BY 1 DESC", "NULL|1 / t|1"),
        ("SELECT id, count(*) FROM a FULL JOIN b USING (id) GROUP BY id ORDER BY id", "1|1 / 2|1 / 3|1 / 4|1"),
        ("SELECT id + 1, count(*) FROM a FULL JOIN b USING (id) GROUP BY id ORDER BY 1", "2|1 / 3|1 / 4|1 / 5|1"),
        ("SELECT a.id FROM a FULL JOIN b USING (id) GROUP BY id",
            "!42803 column \"a.id\" must appear in the GROUP BY clause or be used in an aggregate function"),
        ("SELECT A.X FROM a JOIN b ON a.id = b.id GROUP BY a.id",
            "!42803 column \"a.x\" must appear in the GROUP BY clause or be used in an aggregate function"),
        ("SELECT \"Q r\".X AS n FROM a AS \"Q r\" JOIN b ON \"Q r\".id = b.id GROUP BY b.id",
            "!42803 column \"Q r.x\" must appear in the GROUP BY clause or be used in an aggregate function"),
    ])
    .await;
}

/// Breaks when a `*` over `USING` loses or repeats a column for the function
/// joined beside it, or a list's own name is not read.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_using_list_stands_beside_a_function_and_has_a_name() {
    answers(JOINED, &[
        ("SELECT * FROM a JOIN b USING (id) CROSS JOIN LATERAL generate_series(1, a.id) g ORDER BY 1, g",
            "2|20|5|20|1 / 2|20|5|20|2 / 3|NULL|6|1|1 / 3|NULL|6|1|2 / 3|NULL|6|1|3"),
        ("SELECT id, n FROM a FULL JOIN b USING (id) CROSS JOIN LATERAL generate_series(1, id) AS g(n) WHERE id < 3 ORDER BY 1, n",
            "1|1 / 2|1 / 2|2"),
        ("SELECT id, u.id, a.id, b.id FROM a FULL JOIN b USING (id) AS u ORDER BY 1", "1|1|1|NULL / 2|2|2|2 / 3|3|3|3 / 4|4|NULL|4"),
        ("SELECT u.* FROM a FULL JOIN b USING (id) AS u ORDER BY 1", "1 / 2 / 3 / 4"),
        ("SELECT * FROM a JOIN b USING (id) AS u WHERE u.id = 2", "2|20|5|20"),
        ("SELECT u.x FROM a FULL JOIN b USING (id) AS u", "!42703 column u.x does not exist"),
        ("SELECT * FROM a JOIN b USING (id) AS a", "!42712 table name \"a\" specified more than once"),
    ])
    .await;
}

/// Breaks when an item that reads nothing outside itself is refused for the
/// join it is in, or one that does is answered.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_right_or_full_join_takes_a_lateral_item_that_reads_nothing_outside() {
    answers(JOINED, &[
        ("SELECT * FROM a RIGHT JOIN LATERAL (SELECT 1 AS k, 2 AS m) l ON a.id = l.k", "1|10|1|2"),
        ("SELECT * FROM a RIGHT JOIN LATERAL generate_series(1, 5) l ON a.id = l ORDER BY l",
            "1|10|1 / 2|20|2 / 3|NULL|3 / NULL|NULL|4 / NULL|NULL|5"),
        ("SELECT * FROM a FULL JOIN LATERAL (SELECT 1 AS k) l ON a.id = l.k ORDER BY 1", "1|10|1 / 2|20|NULL / 3|NULL|NULL"),
    ])
    .await;
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE a (id int, x int)").await;
    let reads = "SELECT * FROM a RIGHT JOIN LATERAL (SELECT a.id AS k) l ON true";
    assert_eq!(said(q(&db, &mut s, reads).await), "!42P10 invalid reference to FROM-clause entry for table \"a\"");
    let why = "The combining JOIN type must be INNER or LEFT for a LATERAL reference.|-";
    assert_eq!(detail(&db, &mut s, reads).await, why);
}

/// Breaks when a list over a `*` of several tables names a column twice, or
/// one in a CTE's body is run but described as no columns.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_column_list_names_what_a_star_shows() {
    let nested = "WITH c AS (SELECT * FROM generate_series(1, 2) s), w AS (SELECT * FROM (SELECT * FROM c) x(k)) SELECT k FROM w ORDER BY k";
    let tables = &[
        "CREATE TABLE ua (id int, p int){u}",
        "CREATE TABLE ub (id int, q int){u}",
        "INSERT INTO ua VALUES (1, 2), (3, 4)",
        "INSERT INTO ub VALUES (1, 10), (4, 40)",
    ];
    answers(tables, &[
        ("SELECT a, b, c, d FROM (SELECT * FROM ua, ub) x(a, b, c, d) ORDER BY a, c", "1|2|1|10 / 1|2|4|40 / 3|4|1|10 / 3|4|4|40"),
        ("SELECT x.c, x.a FROM (SELECT * FROM ua JOIN ub ON ua.id = ub.id) x(a, b, c)", "1|1"),
        ("SELECT x.e FROM (SELECT *, 0 AS offset FROM ua, ub) x(a, b, c, d, e) LIMIT 1", "0"),
        (nested, "1 / 2"),
    ])
    .await;
    let db = db().await;
    let mut s = session(&db);
    assert_eq!(described(&db, &mut s, nested).await, Ok((vec![], Some(vec![("k".to_string(), 23)]))));
}

/// Breaks when a row's sleep is left out, or is not made where nobody waits.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_sleep_beside_a_from_waits_for_each_row() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE t (id int)").await;
    ok(&db, &mut s, "INSERT INTO t VALUES (1), (2), (3)").await;
    let began = Instant::now();
    assert_eq!(said(q(&db, &mut s, "SELECT pg_sleep(0.05), id FROM t ORDER BY id").await), "|1 / |2 / |3");
    assert!(began.elapsed() >= Duration::from_millis(150), "{:?}", began.elapsed());
    assert_eq!(said(q(&db, &mut s, "SELECT pg_sleep(NULL), id FROM t WHERE id = 1").await), "NULL|1");
    let got = said(q(&db, &mut s, "SELECT id FROM t WHERE pg_sleep(0.05) IS NULL").await);
    assert!(got.starts_with("!0A000") && got.contains("only in the select list of a query"), "{got}");
    // One wait for the statement, or none, is not one for each group.
    for sql in [
        "SELECT id, pg_sleep(0.05) FROM t GROUP BY id",
        "SELECT count(*), pg_sleep(0.05) FROM t",
        "SELECT a.id, pg_sleep(0.05) FROM t a JOIN t b ON a.id = b.id GROUP BY a.id",
        "SELECT a.id, pg_sleep(a.id * 0.05) FROM t a JOIN t b ON a.id = b.id GROUP BY a.id",
        "SELECT count(*), pg_sleep(0.05) FROM t a JOIN t b ON a.id = b.id WHERE a.id > 5",
    ] {
        let got = said(q(&db, &mut s, sql).await);
        assert!(got.starts_with("!0A000") && got.contains("does not group"), "{sql}: {got}");
    }
}
