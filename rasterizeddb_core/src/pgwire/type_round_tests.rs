//! Enum types, domains, `bit`, `char(n)`, documents in arrays and booleans:
//! what a value's type makes of it in a comparison, an order, a set operation
//! or a description. Every answer is PostgreSQL 18's; a row's values are
//! joined by `|`, the rows by ` / `, and an error is `!` and its code and
//! message.

use super::feature_round_tests::{Rows, db, ok, q};
use super::owner_tests::session;
use super::untyped_param_tests::{bound, kinds};

fn joined(rows: &Rows) -> String {
    let row = |r: &Vec<Option<String>>| r.iter().map(|v| v.as_deref().unwrap_or("NULL")).collect::<Vec<_>>().join("|");
    rows.iter().map(row).collect::<Vec<_>>().join(" / ")
}

pub(super) fn said(answer: Result<Rows, String>) -> String {
    match answer {
        Ok(rows) => joined(&rows),
        Err(e) => {
            let field = |k: char| e.split('\0').find_map(|f| f.strip_prefix(k)).unwrap_or("").to_string();
            format!("!{} {}", field('C'), field('M'))
        }
    }
}

/// Every storage a table of these tests is made in, and what follows its
/// columns there.
pub(super) fn storages() -> Vec<&'static str> {
    let mut out = kinds().to_vec();
    if out.len() > 1 {
        out.push(" USING column_only");
    }
    out
}

/// Runs `cases` over tables made by `setup` (`{u}` is the storage) in each of
/// `storages`, by the simple and the extended protocol. All that differ are
/// reported, not the first alone.
pub(super) async fn answers_in(storages: &[&str], setup: &[&str], cases: &[(&str, &str)]) {
    let mut wrong = Vec::new();
    for using in storages {
        let db = db().await;
        let mut s = session(&db);
        for sql in setup {
            ok(&db, &mut s, &sql.replace("{u}", using)).await;
        }
        for (sql, expected) in cases {
            let simple = said(q(&db, &mut s, sql).await);
            let extended = said(bound(&db, &mut s, sql, &[]).await);
            for (how, got) in [("simple", simple), ("extended", extended)] {
                if got != *expected {
                    wrong.push(format!("[{how}{using}] {sql}\n  expected {expected}\n  got      {got}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

pub(super) async fn answers(setup: &[&str], cases: &[(&str, &str)]) {
    answers_in(&storages(), setup, cases).await;
}

const ENUMS: &[&str] = &[
    "CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy')",
    "CREATE TABLE ta (id int, e mood, a mood[]){u}",
    "INSERT INTO ta VALUES (1, 'happy', '{happy,sad}'), (2, 'sad', '{sad,happy}'), (3, 'ok', '{ok}'), (4, NULL, NULL), (5, 'ok', '{sad}')",
];

/// Where another check of the row breaks, it is the one named: an enum
/// column's NULL is no value, and an array of labels none that is unknown.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_enum_s_null_beside_a_broken_check_is_no_value() {
    let broken = "!23514 new row for relation \"ec\" violates check constraint \"ec_n_check\"";
    answers(&["CREATE TYPE mood AS ENUM ('sad', 'ok')", "CREATE TABLE ec (id int, e mood, a mood[], n int CHECK (n > 0)){u}"], &[
        ("INSERT INTO ec (id, n) VALUES (1, 0)", broken),
        ("INSERT INTO ec VALUES (1, NULL, '{ok}', 0)", broken),
        ("INSERT INTO ec (id, a, n) SELECT 1, '{ok,sad}'::mood[], 0", broken),
        ("SELECT count(*) FROM ec", "0"),
    ])
    .await;
}

/// An array of an enum goes by its labels' declared order.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_array_of_an_enum_goes_by_the_labels_order() {
    answers(ENUMS, &[
        ("SELECT id FROM ta ORDER BY a, id", "5 / 2 / 3 / 1 / 4"),
        ("SELECT max((SELECT e FROM ta WHERE id = 1)), pg_typeof((SELECT e FROM ta WHERE id = 1))", "happy|mood"),
        ("SELECT id FROM ta ORDER BY a DESC, id", "4 / 1 / 3 / 2 / 5"),
        ("SELECT min(a), max(a) FROM ta", "{sad}|{happy,sad}"),
        ("SELECT id FROM ta WHERE a > '{ok}'", "1"),
        ("SELECT id FROM ta WHERE a > ARRAY['ok']::mood[]", "1"),
        ("SELECT id FROM ta WHERE a BETWEEN '{ok}' AND '{happy}'", "3"),
        ("SELECT id FROM ta WHERE a NOT BETWEEN '{ok}' AND '{happy}' ORDER BY id", "1 / 2 / 5"),
        ("SELECT id FROM ta WHERE a[1:1] BETWEEN '{ok}' AND '{happy}' ORDER BY id", "1 / 3"),
        ("SELECT id FROM ta WHERE array_append(a, 'ok') BETWEEN '{ok}' AND '{happy}' ORDER BY id", "3 / 4"),
        ("SELECT id FROM ta WHERE array_append(a, 'ok') NOT BETWEEN '{ok}' AND '{happy}' ORDER BY id", "1 / 2 / 5"),
        ("SELECT id FROM ta WHERE coalesce(a, '{ok}') BETWEEN ARRAY['ok']::mood[] AND '{happy}' ORDER BY id", "3 / 4"),
        ("SELECT id FROM ta WHERE 'ok' < ANY (a) ORDER BY id", "1 / 2"),
        ("SELECT id FROM ta WHERE e > ANY (a) ORDER BY id", "1 / 5"),
        ("SELECT id FROM ta WHERE a[1] < 'ok' ORDER BY id", "2 / 5"),
        ("SELECT id FROM ta WHERE a[1] < a[2]", "2"),
        ("SELECT ARRAY['ok']::mood[] < ARRAY['happy']::mood[]", "t"),
        ("SELECT '{sad}'::mood[] < '{happy}'::mood[], 'sad'::mood < ANY ('{happy}'::mood[])", "t|t"),
        ("SELECT greatest('{sad}'::mood[], '{happy}'::mood[])", "{happy}"),
        ("SELECT id FROM ta WHERE a > ARRAY[e::text]::mood[] ORDER BY id", "1 / 2"),
        ("SELECT id FROM ta WHERE 'sad' < ANY (ARRAY[e::text]::mood[]) ORDER BY id", "1 / 3 / 5"),
        // The array's cast is its elements', and gives a bare constant its type.
        ("SELECT 'sad' < ANY ('{happy}'::mood[]), 'sad' < ANY (ARRAY['happy']::mood[]), '10' < ANY ('{9}'::int[])", "t|t|f"),
        ("SELECT id FROM ta WHERE 1 = ANY (ARRAY[id * 0.6]::int[]) ORDER BY id", "1 / 2"),
        ("SELECT id FROM ta WHERE 'sad' < ALL (ARRAY[a, a]) AND id < 4", "3"),
        ("SELECT a, count(*) FROM ta GROUP BY a ORDER BY a", "{sad}|1 / {sad,happy}|1 / {ok}|1 / {happy,sad}|1 / NULL|1"),
        ("SELECT DISTINCT a FROM ta ORDER BY a", "{sad} / {sad,happy} / {ok} / {happy,sad} / NULL"),
        ("SELECT unnest(a) u FROM ta ORDER BY u", "sad / sad / sad / ok / happy / happy"),
        ("SELECT u FROM ta, unnest(a) u ORDER BY u, id", "sad / sad / sad / ok / happy / happy"),
        ("SELECT id, rank() OVER (ORDER BY a) FROM ta ORDER BY id", "1|4 / 2|2 / 3|3 / 4|5 / 5|1"),
        ("SELECT array_agg(a ORDER BY a) FROM ta WHERE id IN (3, 5)", "{{sad},{ok}}"),
        ("SELECT id FROM ta WHERE a = '{ok}' OR a @> '{happy}' ORDER BY id", "1 / 2 / 3"),
    ])
    .await;
}

/// What `DISTINCT` gathers is sorted as the type sorts.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_distinct_aggregate_of_an_enum_goes_by_its_order() {
    answers(ENUMS, &[
        ("SELECT array_agg(DISTINCT e) FROM ta", "{sad,ok,happy,NULL}"),
        ("SELECT array_agg(DISTINCT e ORDER BY e DESC) FROM ta", "{NULL,happy,ok,sad}"),
        ("SELECT array_agg(DISTINCT e) FILTER (WHERE id < 4) AS z FROM ta", "{sad,ok,happy}"),
        ("SELECT jsonb_agg(DISTINCT e ORDER BY e DESC) FROM ta WHERE id < 4", "[\"happy\", \"ok\", \"sad\"]"),
        ("SELECT json_agg(DISTINCT e) FROM ta WHERE id < 4", "[\"sad\", \"ok\", \"happy\"]"),
        ("SELECT id % 2, array_agg(DISTINCT e) FROM ta WHERE id < 4 GROUP BY 1 ORDER BY 1", "0|{sad} / 1|{ok,happy}"),
    ])
    .await;
}

/// A constant that is no label of the enum it stands for is an error, not an
/// answer of no rows; a value a column refuses is named.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_constant_that_is_no_label_is_refused() {
    const NONE: &str = "!22P02 invalid input value for enum mood: \"nosuch\"";
    answers(ENUMS, &[
        ("SELECT id FROM ta WHERE e = ANY ('{nosuch}')", NONE),
        ("SELECT id FROM ta WHERE e = ANY ('{ok,nosuch}')", NONE),
        ("SELECT id FROM ta WHERE e IN ('ok', 'nosuch')", NONE),
        ("SELECT id FROM ta WHERE e = 'nosuch'", NONE),
        ("SELECT id FROM ta WHERE a = '{nosuch}'", NONE),
        ("SELECT id FROM ta WHERE a @> '{nosuch}'", NONE),
        ("SELECT id FROM ta WHERE e IS DISTINCT FROM 'nosuch'", NONE),
        ("SELECT coalesce(e, 'nosuch') FROM ta", NONE),
        ("SELECT CASE e WHEN 'nosuch' THEN 1 END FROM ta", NONE),
        ("INSERT INTO ta VALUES (9, 'nosuch', NULL)", NONE),
        ("INSERT INTO ta VALUES (9, 'ok', '{ok,nosuch}')", NONE),
        ("SELECT id FROM ta WHERE e IN ('ok', 'sad') ORDER BY id", "2 / 3 / 5"),
        ("SELECT id FROM ta WHERE e = ANY ('{happy}')", "1"),
    ])
    .await;
}

/// The same of a bound value, once the statement runs from a learned parse
/// too, and of an `UPDATE`'s.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bound_value_that_is_no_label_is_refused() {
    const NONE: &str = "!22P02 invalid input value for enum mood: \"nosuch\"";
    let db = db().await;
    let mut s = session(&db);
    for sql in ENUMS {
        ok(&db, &mut s, &sql.replace("{u}", "")).await;
    }
    ok(&db, &mut s, "PREPARE p AS SELECT id FROM ta WHERE e = $1 ORDER BY id").await;
    for (label, ids) in [("ok", "3 / 5"), ("sad", "2"), ("happy", "1"), ("nosuch", NONE), ("ok", "3 / 5")] {
        assert_eq!(said(q(&db, &mut s, &format!("EXECUTE p('{label}')")).await), ids, "{label}");
        assert_eq!(said(bound(&db, &mut s, "SELECT id FROM ta WHERE e = $1 ORDER BY id", &[label]).await), ids, "{label}");
        assert_eq!(said(q(&db, &mut s, &format!("SELECT id FROM ta WHERE e = '{label}' ORDER BY id")).await), ids, "{label}");
    }
    let sql = "SELECT id FROM ta WHERE e = ANY ($1) ORDER BY id";
    assert_eq!(said(bound(&db, &mut s, sql, &["{ok}"]).await), "3 / 5");
    assert_eq!(said(bound(&db, &mut s, sql, &["{nosuch}"]).await), NONE);
    for sql in ["UPDATE ta SET e = $1 WHERE id = 1 RETURNING id", "INSERT INTO ta VALUES (10, $1, NULL) RETURNING id"] {
        assert_eq!(said(bound(&db, &mut s, sql, &["nosuch"]).await), NONE, "{sql}");
    }
}

/// A keyed write kept as a template asks for a label as its text does.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_repeated_write_refuses_what_is_no_label() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy')").await;
    ok(&db, &mut s, "CREATE TABLE w (id int PRIMARY KEY, n int, e mood)").await;
    ok(&db, &mut s, "INSERT INTO w VALUES (1, 0, 'ok'), (2, 0, 'sad'), (3, 0, 'happy'), (4, 0, 'ok')").await;
    let sql = "UPDATE w SET n = $1 WHERE id = $2 AND e = $3";
    for (n, id, e) in [("5", "1", "ok"), ("6", "2", "sad"), ("7", "3", "happy"), ("8", "4", "ok")] {
        bound(&db, &mut s, sql, &[n, id, e]).await.unwrap();
    }
    assert_eq!(said(bound(&db, &mut s, sql, &["9", "1", "nosuch"]).await), "!22P02 invalid input value for enum mood: \"nosuch\"");
    assert_eq!(said(q(&db, &mut s, "SELECT n FROM w ORDER BY id").await), "5 / 6 / 7 / 8");
}

const BOOLEANS: &[&str] = &[
    "CREATE TABLE bt (id int, b boolean, t text){u}",
    "INSERT INTO bt VALUES (1, true, 'yes'), (2, false, 'no'), (3, NULL, 't')",
];

/// A string constant beside a boolean, or where a condition stands, is the
/// boolean it spells, by any beginning of its word; any other is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_string_constant_beside_a_boolean_is_one() {
    const NONE: &str = "!22P02 invalid input syntax for type boolean: \"maybe\"";
    answers(BOOLEANS, &[
        ("SELECT count(*) FROM bt WHERE 'yes' = true", "3"),
        ("SELECT count(*) FROM bt WHERE true = 'ye'", "3"),
        ("SELECT count(*) FROM bt WHERE 'of' <> true", "3"),
        ("SELECT count(*) FROM bt WHERE 'off' = true", "0"),
        ("SELECT count(*) FROM bt WHERE id = 1 AND 'on' = true", "1"),
        ("SELECT count(*) FROM bt WHERE 'yes' IS TRUE", "3"),
        ("SELECT count(*) FROM bt WHERE 'no' IS NOT FALSE", "0"),
        ("SELECT count(*) FROM bt WHERE NOT 'no'", "3"),
        ("SELECT count(*) FROM bt WHERE id = 1 OR 'n'", "1"),
        ("SELECT id FROM bt WHERE b = 'of'", "2"),
        ("SELECT id FROM bt WHERE b IN ('tr', 'maybe')", NONE),
        ("SELECT 'yes' IS TRUE, 'yes' AND true, NOT 'no'", "t|t|t"),
        ("SELECT CASE WHEN 'yes' THEN 1 END", "1"),
        ("SELECT 'of'::boolean, 'ye'::boolean, 'tr'::bool, 'fals'::bool", "f|t|t|f"),
        ("SELECT count(*) FROM bt WHERE 'maybe' = true", NONE),
        ("SELECT count(*) FROM bt WHERE true <> 'maybe'", NONE),
        ("SELECT count(*) FROM bt WHERE 'maybe' IS TRUE", NONE),
        ("SELECT count(*) FROM bt WHERE NOT 'maybe'", NONE),
        ("SELECT count(*) FROM bt WHERE 'maybe'", NONE),
        ("SELECT count(*) FROM bt WHERE id = 1 OR 'maybe'", NONE),
        ("SELECT count(*) FROM bt WHERE '' = true", "!22P02 invalid input syntax for type boolean: \"\""),
        ("SELECT count(*) FROM bt WHERE 'yes'::text = true", "!42883 operator does not exist: text = boolean"),
        ("SELECT count(*) FROM bt WHERE t BETWEEN 'no' AND 'yes'", "3"),
        ("INSERT INTO bt VALUES (4, 'of', 'x') RETURNING b", "f"),
    ])
    .await;
}

const BITS: &[&str] = &[
    "CREATE TABLE bs (id int, v varbit, t text){u}",
    "INSERT INTO bs VALUES (1, '101', '110'), (2, '011', '01'), (3, NULL, NULL)",
    "CREATE FUNCTION whole(b bit) RETURNS varbit LANGUAGE sql AS 'SELECT b::varbit'",
    "CREATE FUNCTION bits(b bit(3)) RETURNS SETOF bit(3) LANGUAGE plpgsql AS $$ BEGIN RETURN QUERY SELECT b; RETURN NEXT b'11'; END $$",
    "CREATE FUNCTION bit_rows(b bit, e bit[]) RETURNS TABLE (x bit, y bit[]) LANGUAGE plpgsql AS $$ BEGIN x := b; y := e; RETURN NEXT; END $$",
    "CREATE FUNCTION letter(b text) RETURNS varbit LANGUAGE sql AS $$ SELECT CASE WHEN b = 'q' THEN b'101' END $$",
];

/// A cast to a bare `bit` is one to `bit(1)`; `"bit"` keeps every bit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bare_bit_cast_keeps_one_bit() {
    answers(BITS, &[
        ("SELECT B'101'::bit, '101'::bit, CAST('110' AS bit), CAST(B'011' AS bit)", "1|1|1|0"),
        ("SELECT id, v::bit, v::bit(2), t::bit, t::bit(2) FROM bs ORDER BY id", "1|1|10|1|11 / 2|0|01|0|01 / 3|NULL|NULL|NULL|NULL"),
        ("SELECT '{101,011}'::bit[], ARRAY['101', '011']::bit[], ARRAY[B'101']::bit(2)[]", "{1,0}|{1,0}|{10}"),
        ("SELECT '1011'::bit = B'1', '1011'::bit || '0', length('1011'::bit), 5::bit, 6::bit", "t|10|1|1|0"),
        ("SELECT id FROM bs WHERE v::bit = '1'", "1"),
        ("SELECT id FROM bs WHERE t::bit = '0'", "2"),
        ("SELECT id FROM bs WHERE v::bit(2) = '10'", "1"),
        ("SELECT id FROM bs WHERE v::varbit(2) = B'01' AND id < 3", "2"),
        ("SELECT id FROM bs WHERE v::bit = '1011'::bit", "1"),
        ("SELECT id FROM bs WHERE v = '1011'::bit", ""),
        ("SELECT v::bit, count(*) FROM bs GROUP BY v::bit ORDER BY 1", "0|1 / 1|1 / NULL|1"),
        ("SELECT bit '101', '101'::\"bit\", '{101}'::\"bit\"[]", "101|101|{101}"),
        ("SELECT x FROM (VALUES (B'101'), (B'01')) q(x)", "101 / 01"),
        ("SELECT l.b FROM bs, LATERAL (SELECT v || B'1') l(b) WHERE id = 1", "1011"),
        // The same over a query of a WITH clause, which a copy of a
        // column-only table is, and over a `*`.
        ("WITH q AS (SELECT id, v FROM bs) SELECT l.b FROM q, LATERAL (SELECT v || B'1') l(b) WHERE id = 1", "1011"),
        ("WITH q AS (SELECT * FROM bs) SELECT l.t FROM q, LATERAL (SELECT t) l WHERE id = 2", "01"),
        ("SELECT l.b FROM (SELECT * FROM bs) q, LATERAL (SELECT id + 1) l(b) ORDER BY 1", "2 / 3 / 4"),
        ("WITH q AS (SELECT id AS k FROM bs) SELECT k, (SELECT t FROM bs WHERE id = k) FROM q ORDER BY 1", "1|110 / 2|01 / 3|NULL"),
        ("SELECT whole(B'101')", "101"),
        // A function's `bit` has no length, whatever it is declared with.
        ("SELECT * FROM bits(B'101')", "101 / 11"),
        ("SELECT * FROM bit_rows(B'101', '{101,1}')", "101|{101,1}"),
        ("SELECT letter('q')", "101"),
    ])
    .await;
}

const CHARS: &[&str] = &[
    "CREATE TABLE ch (id int, c char(4), d char(6), v varchar(6), t text){u}",
    "INSERT INTO ch VALUES (1, 'x', 'ab', 'ab', 'ab'), (2, 'y', 'cd', 'cd', 'cd'), (3, NULL, NULL, NULL, NULL)",
    "CREATE TABLE ci (id int, c char(4), d char(6), v varchar(6), t text){u}",
    "INSERT INTO ci VALUES (1, 'x', 'x', 'x', 'x  ')",
];

/// A `character(n)` value keeps its blanks where the column has no length of
/// its own: beside one of another length, a text or a constant.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_char_keeps_its_blanks_beside_another_length() {
    answers(CHARS, &[
        ("SELECT c FROM ch UNION SELECT c FROM ci ORDER BY 1", "x    / y    / NULL"),
        ("SELECT c FROM ch UNION SELECT d FROM ch ORDER BY 1", "ab     / cd     / x    / y    / NULL"),
        ("SELECT c FROM ch UNION ALL SELECT d FROM ci ORDER BY 1 DESC, 1", "NULL / y    / x    / x     "),
        ("SELECT d FROM ch WHERE id = 1 UNION ALL SELECT c FROM ci", "ab     / x   "),
        ("SELECT coalesce(c, 'zz') FROM ch UNION ALL SELECT c FROM ci", "x    / y    / zz / x   "),
        ("SELECT c FROM ci UNION SELECT coalesce(c, 'zz') FROM ch ORDER BY c", "x    / y    / zz"),
        ("SELECT coalesce(c, 'zz') FROM ch ORDER BY id", "x    / y    / zz"),
        ("SELECT CASE WHEN id = 1 THEN c ELSE d END FROM ch ORDER BY id", "x    / cd     / NULL"),
        ("SELECT greatest(c, 'a') AS g FROM ch ORDER BY id", "x    / y    / a"),
        ("SELECT c FROM ci UNION ALL SELECT v FROM ci", "x    / x"),
        ("SELECT v FROM ci UNION ALL SELECT c FROM ci", "x / x"),
        ("SELECT c FROM ci UNION ALL SELECT t FROM ci", "x    / x  "),
        ("SELECT c FROM ci UNION ALL SELECT 'q'", "x    / q"),
        ("SELECT 'q' UNION ALL SELECT c FROM ci", "q / x   "),
        ("SELECT c FROM ci UNION ALL SELECT 'q'::char(2)", "x    / q "),
        ("SELECT c FROM ci INTERSECT SELECT d FROM ci", "x   "),
        ("SELECT d FROM ch EXCEPT SELECT c FROM ci ORDER BY 1", "ab     / cd     / NULL"),
        ("SELECT c FROM ci UNION ALL SELECT NULL", "x    / NULL"),
        ("SELECT octet_length(coalesce(c, 'zz')), octet_length(coalesce(c, d)) FROM ch ORDER BY id", "4|4 / 4|4 / 2|NULL"),
        ("SELECT 'ab  '::bpchar, coalesce(c, 'zz') || '|' FROM ci", "ab  |x|"),
        ("SELECT id FROM ch WHERE coalesce(c, 'zz') = 'x'", "1"),
        ("SELECT id FROM ch WHERE t IN (SELECT d FROM ch UNION SELECT c FROM ch) ORDER BY id", "1 / 2"),
    ])
    .await;
}

/// So it does as a group's value, and through a query in the `FROM` clause.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_char_keeps_its_blanks_through_groups_and_queries() {
    answers(CHARS, &[
        ("SELECT coalesce(c, 'zz') AS x, count(*) FROM ch GROUP BY x ORDER BY x", "x   |1 / y   |1 / zz|1"),
        ("SELECT coalesce(c, 'zz'), count(*) FROM ch GROUP BY 1 ORDER BY 1", "x   |1 / y   |1 / zz|1"),
        ("SELECT CASE WHEN id = 1 THEN c ELSE d END AS k, max(id) FROM ch GROUP BY CASE WHEN id = 1 THEN c ELSE d END ORDER BY 2", "x   |1 / cd    |2 / NULL|3"),
        ("SELECT DISTINCT coalesce(c, 'zz') AS x, 1 AS one FROM ch ORDER BY x DESC", "zz|1 / y   |1 / x   |1"),
        ("SELECT DISTINCT id, greatest(c, 'a') FROM ch WHERE id > 1 ORDER BY id LIMIT 1", "2|y   "),
        ("SELECT x FROM (SELECT coalesce(c, 'zz') AS x, id FROM ch) s ORDER BY id", "x    / y    / zz"),
        ("SELECT * FROM (SELECT id, coalesce(c, 'zz') AS x FROM ch) s WHERE x = 'x' OR id = 3 ORDER BY id", "1|x    / 3|zz"),
        ("SELECT s.*, s.x FROM (SELECT coalesce(c, 'zz') x FROM ci) s", "x   |x   "),
        ("SELECT x || '|', x FROM (SELECT x FROM (SELECT coalesce(c, 'zz') AS x FROM ci) q) s", "x||x   "),
        ("SELECT t.id, s.x FROM ch t LEFT JOIN (SELECT id, coalesce(d, 'zz') AS x FROM ci) s ON s.id = t.id ORDER BY 1", "1|x      / 2|NULL / 3|NULL"),
        ("WITH w AS (SELECT id, coalesce(c, 'zz') AS x FROM ch) SELECT x FROM w WHERE id < 3 ORDER BY x", "x    / y   "),
        ("WITH w AS (SELECT id, coalesce(c, 'zz') AS x FROM ch) SELECT * FROM w ORDER BY id", "1|x    / 2|y    / 3|zz"),
    ])
    .await;
}

/// So it does out of a grouping set, of a call that answers the value it is
/// given, and of a query that groups or renames it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_char_keeps_its_blanks_out_of_sets_calls_and_named_columns() {
    answers(CHARS, &[
        ("SELECT coalesce(c, 'zz') AS x, count(*) FROM ch GROUP BY ROLLUP (x) ORDER BY 1", "x   |1 / y   |1 / zz|1 / NULL|3"),
        ("SELECT coalesce(c, d), count(*) FROM ch GROUP BY CUBE (1) ORDER BY 1, 2", "x   |1 / y   |1 / NULL|1 / NULL|3"),
        ("SELECT c, v, sum(id) FROM ch WHERE id < 3 GROUP BY GROUPING SETS ((c, v), (v), ()) ORDER BY 1, 2", "x   |ab|1 / y   |cd|2 / NULL|ab|1 / NULL|cd|2 / NULL|NULL|3"),
        ("SELECT x, count(*) FROM (SELECT coalesce(c, 'zz') AS x FROM ch) s GROUP BY ROLLUP (x) ORDER BY 1", "x   |1 / y   |1 / zz|1 / NULL|3"),
        ("SELECT * FROM (SELECT c, v, count(*) AS n FROM ch WHERE id = 1 GROUP BY CUBE (c, v)) s ORDER BY 1, 2", "x   |ab|1 / x   |NULL|1 / NULL|ab|1 / NULL|NULL|1"),
        ("WITH w AS (SELECT c, count(*) AS n FROM ch GROUP BY ROLLUP (c)) SELECT c, n FROM w ORDER BY 1, 2", "x   |1 / y   |1 / NULL|1 / NULL|3"),
        ("SELECT c, count(*) FROM ch GROUP BY GROUPING SETS ((c)) ORDER BY 1", "x   |1 / y   |1 / NULL|1"),
        ("SELECT id, coalesce(max(c), 'zz') FROM ch GROUP BY id ORDER BY 1", "1|x    / 2|y    / 3|zz"),
        ("SELECT max(coalesce(c, d)), max(c), coalesce(max(c), 'zz') || '|' FROM ch", "y   |y   |y|"),
        ("SELECT CASE WHEN count(*) > 5 THEN 'q' ELSE max(d) END FROM ch", "cd    "),
        ("SELECT id, first_value(c) OVER (ORDER BY id), lag(c, 1, 'q') OVER (ORDER BY id) FROM ch ORDER BY id", "1|x   |q / 2|x   |x    / 3|x   |y   "),
        ("SELECT any_value(c), array_agg(d ORDER BY id) FROM ci", "x   |{\"x     \"}"),
        ("SELECT x, count(*) FROM (SELECT coalesce(c, 'zz') AS x FROM ch) s GROUP BY x ORDER BY x", "x   |1 / y   |1 / zz|1"),
        ("SELECT x AS y, count(*) FROM (SELECT coalesce(c, 'zz') AS x FROM ch) s GROUP BY y ORDER BY 1", "x   |1 / y   |1 / zz|1"),
        ("SELECT DISTINCT x FROM (SELECT coalesce(c, 'zz') AS x FROM ch) s ORDER BY x DESC", "zz / y    / x   "),
        ("SELECT x FROM (SELECT coalesce(c, 'zz') FROM ch) s (x) ORDER BY x", "x    / y    / zz"),
        ("SELECT * FROM (SELECT id, coalesce(c, 'zz') FROM ch) s (n, x) ORDER BY n", "1|x    / 2|y    / 3|zz"),
        ("SELECT x FROM (SELECT DISTINCT coalesce(c, 'zz') AS x FROM ch) s ORDER BY x", "x    / y    / zz"),
        ("SELECT x, n FROM (SELECT coalesce(c, 'zz') AS x, count(*) AS n FROM ch GROUP BY 1) s ORDER BY x", "x   |1 / y   |1 / zz|1"),
        ("WITH w (x) AS (SELECT coalesce(c, 'zz') FROM ch) SELECT x FROM w ORDER BY x", "x    / y    / zz"),
        ("SELECT id FROM (SELECT id, coalesce(c, 'zz') FROM ch) s (id, x) WHERE x = 'x'", "1"),
    ])
    .await;
}

/// So it does out of a prepared statement, a cursor, a `COPY` and a
/// temporary table.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_char_keeps_its_blanks_out_of_a_cursor_and_a_prepared_statement() {
    once_in(&storages(), CHARS, &[
        ("PREPARE p AS SELECT coalesce(c, 'zz') FROM ch WHERE id = $1", ""),
        ("EXECUTE p(1)", "x   "),
        ("PREPARE pg AS SELECT coalesce(c, 'zz') AS x, count(*) FROM ch GROUP BY x ORDER BY x LIMIT $1", ""),
        ("EXECUTE pg(2)", "x   |1 / y   |1"),
        ("BEGIN", ""),
        ("DECLARE cu CURSOR FOR SELECT coalesce(c, 'zz') x FROM ch ORDER BY id", ""),
        ("FETCH ALL FROM cu", "x    / y    / zz"),
        ("COMMIT", ""),
        ("CREATE TEMP TABLE te AS SELECT id, c, d FROM ch", ""),
        ("SELECT CASE WHEN id = 1 THEN c ELSE d END FROM te ORDER BY id", "x    / cd     / NULL"),
    ])
    .await;
}

const DOCUMENTS: &[&str] = &[
    "CREATE TABLE ja (id int, o text[], b jsonb[]){u}",
    "INSERT INTO ja VALUES (1, ARRAY['{\"a\":1}'], ARRAY['{\"a\":1}']::jsonb[]), (2, ARRAY['{\"a\": 1.0}'], ARRAY['{\"a\":1.0}']::jsonb[]), \
     (3, ARRAY['[2]'], ARRAY['[2]']::jsonb[])",
    "CREATE TABLE jt (id int, o text[]){u}",
    "INSERT INTO jt VALUES (1, ARRAY['{\"a\":1}']), (2, ARRAY['{\"a\": 1.0}']), (3, ARRAY['[2]'])",
    "ALTER TABLE jt ALTER COLUMN o TYPE jsonb[] USING o::jsonb[]",
];

/// A `jsonb[]` goes by its documents' values, and a `text[]` column, as one
/// declared `jsonb[]` before 1.2.10 is, is made one by `ALTER COLUMN … TYPE`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_array_of_documents_goes_by_their_values() {
    // (A table of the columnar store alone takes no such change.)
    answers_in(kinds(), DOCUMENTS, &[
        ("SELECT count(DISTINCT o), count(DISTINCT b) FROM ja", "3|2"),
        ("SELECT id FROM ja WHERE b = ARRAY['{\"a\":1.00}']::jsonb[] ORDER BY id", "1 / 2"),
        ("SELECT id FROM ja WHERE '{\"a\":1.00}' = ANY (b) ORDER BY id", "1 / 2"),
        ("SELECT x.id, y.id FROM ja x JOIN ja y ON x.b = y.b ORDER BY 1, 2", "1|1 / 1|2 / 2|1 / 2|2 / 3|3"),
        ("SELECT id FROM ja ORDER BY b DESC, id", "1 / 2 / 3"),
        ("SELECT count(*) FROM (SELECT b FROM ja UNION SELECT b FROM ja) q", "2"),
        ("SELECT pg_typeof(o) FROM jt WHERE id = 1", "jsonb[]"),
        ("SELECT count(DISTINCT o) FROM jt", "2"),
        ("SELECT id, o FROM jt ORDER BY id", "1|{\"{\\\"a\\\": 1}\"} / 2|{\"{\\\"a\\\": 1.0}\"} / 3|{[2]}"),
        ("SELECT id FROM jt WHERE o = '{\"{\\\"a\\\":1}\"}' ORDER BY id", "1 / 2"),
    ])
    .await;
}

/// Runs `setup` and then `steps` once, in order, in each of `storages`.
pub(super) async fn once_in(storages: &[&str], setup: &[&str], steps: &[(&str, &str)]) {
    let mut wrong = Vec::new();
    for using in storages {
        let db = db().await;
        let mut s = session(&db);
        for sql in setup {
            ok(&db, &mut s, &sql.replace("{u}", using)).await;
        }
        for (sql, expected) in steps {
            let got = said(q(&db, &mut s, sql).await);
            // (What depends on a type, and a hint, stand behind the message.)
            if got != *expected && !(expected.starts_with('!') && got.starts_with(expected)) {
                wrong.push(format!("[{using}] {sql}\n  expected {expected}\n  got      {got}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

const OWN_TYPES: &[&str] = &[
    "CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy')",
    "CREATE DOMAIN pos AS int CHECK (VALUE > 0)",
    "CREATE DOMAIN plain AS text",
    "CREATE TABLE tt (id int, m mood, ms mood[], p pos, f plain, t text, n int){u}",
    "INSERT INTO tt VALUES (1, 'happy', '{sad,ok}', 5, 'x', 'ok', 3), (2, 'sad', NULL, 6, 'y', 'sad', 4)",
    "CREATE VIEW tv AS SELECT id, m, p, t::mood AS tm FROM tt",
];

/// A table made of a query has the enum types and domains of its columns,
/// whatever computes them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_table_made_of_a_query_keeps_enum_types_and_domains() {
    once_in(&storages(), OWN_TYPES, &[
        ("CREATE TABLE c1 AS SELECT id, coalesce(m, 'ok') AS m, max(m) OVER () AS mx, 'ok'::mood AS k, p + 1 AS q, n::pos AS d, \
          coalesce(p, p) AS e, coalesce(p, 1) AS g, f FROM tt", ""),
        ("SELECT string_agg(format_type(atttypid, atttypmod), ',' ORDER BY attnum) FROM pg_attribute \
          WHERE attrelid = 'c1'::regclass AND attnum > 0", "integer,mood,mood,mood,integer,pos,pos,integer,plain"),
        ("CREATE TABLE c2 (a, b) AS SELECT * FROM tv", ""),
        ("SELECT string_agg(attname || ' ' || format_type(atttypid, atttypmod), ',' ORDER BY attnum) FROM pg_attribute \
          WHERE attrelid = 'c2'::regclass AND attnum > 0", "a integer,b mood,p pos,tm mood"),
        ("CREATE TABLE c3 AS SELECT m FROM tt UNION SELECT 'ok'::mood", ""),
        ("SELECT m, pg_typeof(m) FROM c3 ORDER BY m", "sad|mood / ok|mood / happy|mood"),
        ("CREATE TABLE c4 (a) AS WITH w AS (SELECT m, ms FROM tt) SELECT m, ms FROM w ORDER BY m", ""),
        ("SELECT a, ms, pg_typeof(a), pg_typeof(ms) FROM c4 ORDER BY a", "sad|NULL|mood|mood[] / happy|{sad,ok}|mood|mood[]"),
        ("CREATE TABLE c5 AS SELECT s.m, CASE WHEN id = 1 THEN m ELSE 'sad' END AS c, array_agg(m) OVER () AS l FROM (SELECT * FROM tt) s", ""),
        ("SELECT string_agg(format_type(atttypid, atttypmod), ',' ORDER BY attnum) FROM pg_attribute \
          WHERE attrelid = 'c5'::regclass AND attnum > 0", "mood,mood,mood[]"),
        ("CREATE TEMP TABLE c6 AS SELECT 'ok'::mood AS k, 4::pos AS p WITH NO DATA", ""),
        ("INSERT INTO c6 VALUES ('nosuch', 1)", "!22P02 invalid input value for enum mood: \"nosuch\""),
        ("INSERT INTO c6 VALUES ('ok', 0)", "!23514 value for domain pos violates check constraint \"pos_check\""),
        ("INSERT INTO c1 (m) VALUES ('nosuch')", "!22P02 invalid input value for enum mood: \"nosuch\""),
        ("INSERT INTO c1 (d) VALUES (-1)", "!23514 value for domain pos violates check constraint \"pos_check\""),
    ])
    .await;
}

/// `pg_typeof` names an enum and a domain.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pg_typeof_names_an_enum_and_a_domain() {
    answers(OWN_TYPES, &[
        ("SELECT pg_typeof(m), pg_typeof(ms), pg_typeof(p), pg_typeof(f), pg_typeof(p + 1), pg_typeof(m::text) FROM tt WHERE id = 1",
            "mood|mood[]|pos|plain|integer|text"),
        ("SELECT pg_typeof(5::pos), pg_typeof(CAST('a' AS plain)), pg_typeof('ok'::mood), pg_typeof(NULL::mood)", "pos|plain|mood|mood"),
        ("SELECT pg_typeof(max(m)), pg_typeof(max(p)), pg_typeof(array_agg(m)), pg_typeof(array_agg(p)) FROM tt", "mood|integer|mood[]|pos[]"),
        ("SELECT pg_typeof(coalesce(p, p)), pg_typeof(coalesce(p, NULL)), pg_typeof(coalesce(p, 1)), pg_typeof(coalesce(m, 'ok')) \
          FROM tt WHERE id = 1", "pos|integer|integer|mood"),
        ("SELECT pg_typeof(CASE WHEN true THEN p ELSE p END), pg_typeof(CASE WHEN true THEN p END) FROM tt WHERE id = 1", "pos|integer"),
        ("SELECT DISTINCT pg_typeof(x) FROM (SELECT p AS x FROM tt UNION SELECT 3::pos) s", "pos"),
        ("SELECT DISTINCT pg_typeof(x) FROM (SELECT p AS x FROM tt UNION SELECT 3) s", "integer"),
        ("SELECT pg_typeof(m) AS z, count(*) FROM tt GROUP BY 1", "mood|2"),
        ("SELECT id FROM tt WHERE pg_typeof(m) = 'mood'::regtype ORDER BY id", "1 / 2"),
        ("SELECT pg_typeof(tm), pg_typeof(p), pg_typeof(id) FROM tv LIMIT 1", "mood|pos|integer"),
    ])
    .await;
}

/// `ALTER COLUMN … TYPE` to an enum or a domain, and away from one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_column_becomes_one_of_an_enum_or_a_domain() {
    // (A table of the columnar store alone takes no such change.)
    once_in(kinds(), OWN_TYPES, &[
        ("DROP VIEW tv", ""),
        ("ALTER TABLE tt ALTER COLUMN t TYPE mood", "!42804 column \"t\" cannot be cast automatically to type mood"),
        ("ALTER TABLE tt ALTER COLUMN t TYPE mood USING t", "!42804 result of USING clause for column \"t\" cannot be cast automatically to type mood"),
        ("ALTER TABLE tt ALTER COLUMN f TYPE mood USING f::mood", "!22P02 invalid input value for enum mood: \"x\""),
        ("ALTER TABLE tt ALTER COLUMN t TYPE mood USING t::mood, ALTER t SET DEFAULT 'happy'", ""),
        ("ALTER TABLE tt ALTER n SET DATA TYPE pos", ""),
        ("INSERT INTO tt (id) VALUES (3)", ""),
        ("SELECT id, t, pg_typeof(t), pg_typeof(n) FROM tt ORDER BY t, id", "2|sad|mood|pos / 1|ok|mood|pos / 3|happy|mood|pos"),
        ("UPDATE tt SET t = 'zz'", "!22P02 invalid input value for enum mood: \"zz\""),
        ("UPDATE tt SET n = -1 WHERE id = 1", "!23514 value for domain pos violates check constraint \"pos_check\""),
        ("ALTER TABLE tt ALTER t DROP DEFAULT", ""),
        ("ALTER TABLE tt ALTER t TYPE text, ALTER n TYPE bigint", ""),
        ("UPDATE tt SET t = 'a  b', n = -3 WHERE id = 1", ""),
        ("SELECT t, n, pg_typeof(t), pg_typeof(n) FROM tt WHERE id = 1", "a  b|-3|text|bigint"),
        ("ALTER TABLE tt ALTER n TYPE pos", "!23514 value for domain pos violates check constraint \"pos_check\""),
        ("ALTER TABLE tt ALTER t TYPE text USING 'c  d'", ""),
        ("SELECT DISTINCT t, n FROM tt ORDER BY n", "c  d|-3 / c  d|4 / c  d|NULL"),
    ])
    .await;
}

/// `DROP TYPE` and `DROP DOMAIN` with `CASCADE` drop the columns of it, and
/// what reads those.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_type_is_dropped_with_its_columns() {
    once_in(&storages(), OWN_TYPES, &[
        ("DROP TYPE mood", "!2BP01 cannot drop type mood because other objects depend on it"),
        ("DROP DOMAIN pos", "!2BP01 cannot drop type pos because other objects depend on it"),
        ("DROP DOMAIN mood", "!42809 \"mood\" is not a domain"),
        ("BEGIN", ""),
        ("DROP TYPE mood CASCADE", ""),
        ("SELECT * FROM tt ORDER BY id", "1|5|x|ok|3 / 2|6|y|sad|4"),
        ("ROLLBACK", ""),
        ("SELECT m FROM tv ORDER BY m", "sad / happy"),
        ("DROP DOMAIN pos, plain CASCADE", ""),
        ("SELECT * FROM tt ORDER BY m", "2|sad|NULL|sad|4 / 1|happy|{sad,ok}|ok|3"),
        ("SELECT 5::pos", "!42704 type \"pos\" does not exist"),
        // A table's row type is one, if not one to cast to yet.
        ("CREATE TABLE row_t (a int)", ""),
        ("SELECT NULL::row_t", "!0A000 cast to 'row_t' is not supported yet"),
        ("DROP TABLE row_t", ""),
        ("DROP TYPE mood CASCADE", ""),
        ("SELECT * FROM tt ORDER BY id", "1|ok|3 / 2|sad|4"),
        ("SELECT 1 FROM tv", "!42P01 relation \"tv\" does not exist"),
    ])
    .await;
}

const JOINED_NAMES: &[&str] = &[
    "CREATE DOMAIN pos AS int CHECK (VALUE > 0)",
    "CREATE DOMAIN p__q AS int CHECK (VALUE < 9)",
    "CREATE TABLE ab (id int, a int, a__b pos, a__c p__q){u}",
    "INSERT INTO ab VALUES (1, -7, 5, 6)",
];

/// A column whose name begins with another's and `__` is itself: a domain
/// dropped, or a rename, took the other for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_column_of_a_domain_is_not_one_its_name_begins_with() {
    once_in(kinds(), JOINED_NAMES, &[
        ("SELECT pg_typeof(a), pg_typeof(a__b), pg_typeof(a__c) FROM ab", "integer|pos|p__q"),
        ("ALTER TABLE ab ALTER a TYPE bigint", ""),
        ("UPDATE ab SET a__b = -1", "!23514 value for domain pos violates check constraint \"pos_check\""),
        ("ALTER TABLE ab RENAME a__b TO a__d", ""),
        ("SELECT pg_typeof(a), pg_typeof(a__d) FROM ab", "bigint|pos"),
        ("ALTER TABLE ab ALTER a__d TYPE int", ""),
        ("UPDATE ab SET a__d = -1", ""),
        ("DROP DOMAIN pos", ""),
        ("DROP DOMAIN p__q CASCADE", ""),
        ("SELECT * FROM ab", "1|-7|-1"),
    ])
    .await;
}

/// A check added `NOT VALID` holds what is written, not what was stored.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_domains_check_may_be_validated_later() {
    once_in(kinds(), OWN_TYPES, &[
        ("ALTER DOMAIN pos ADD CONSTRAINT big CHECK (VALUE > 5)", "!23514 column \"p\" of table \"tt\" contains values that violate the new constraint"),
        ("ALTER DOMAIN pos ADD CONSTRAINT big CHECK (VALUE > 5) NOT VALID", ""),
        ("SELECT conname, convalidated, pg_get_constraintdef(oid) FROM pg_constraint WHERE conname IN ('big', 'pos_check') ORDER BY 1",
            "big|f|CHECK ((VALUE > 5)) NOT VALID / pos_check|t|CHECK ((VALUE > 0))"),
        ("SELECT 3::pos", "!23514 value for domain pos violates check constraint \"big\""),
        ("INSERT INTO tt (id, p) VALUES (9, 3)", "!23514 value for domain pos violates check constraint \"big\""),
        ("UPDATE tt SET t = 'changed' WHERE id = 1", ""),
        ("ALTER DOMAIN pos VALIDATE CONSTRAINT big", "!23514 column \"p\" of table \"tt\" contains values that violate the new constraint"),
        ("UPDATE tt SET p = 8 WHERE id = 1", ""),
        ("ALTER DOMAIN pos VALIDATE CONSTRAINT big", ""),
        ("SELECT convalidated FROM pg_constraint WHERE conname = 'big'", "t"),
        ("SELECT id, p, t FROM tt ORDER BY id", "1|8|changed / 2|6|sad"),
    ])
    .await;
}

/// A value that is another each time is read once by a cast to a domain.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_volatile_value_is_cast_to_a_domain_once() {
    answers(OWN_TYPES, &[
        ("SELECT (random() * 0 + 4)::pos", "4"),
        ("SELECT (random() * 0 - 4)::pos", "!23514 value for domain pos violates check constraint \"pos_check\""),
        ("SELECT count(*) FROM (SELECT CAST(1 + floor(random() * 3) AS pos) AS x FROM generate_series(1, 200)) s WHERE x BETWEEN 1 AND 3", "200"),
        ("SELECT id, (random() * 0 + id)::pos FROM tt ORDER BY id", "1|1 / 2|2"),
        ("SELECT pg_typeof((random() + 4)::pos)", "pos"),
    ])
    .await;
}

const COMPARED: &[&str] = &[
    "CREATE TABLE cm (id int, b boolean, js json, ja json[], n numeric, u uuid, r int4range){u}",
    "INSERT INTO cm VALUES (1, true, '{\"a\":1}', ARRAY['1'::json], 1.5, NULL, '[1,3)')",
    "CREATE TEMP TABLE tc (id int, b boolean)",
];

/// A boolean is compared with no number, and a `json` with nothing: such a
/// comparison was made of what is stored.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn what_has_no_operator_is_refused() {
    answers(COMPARED, &[
        ("SELECT 1 = true", "!42883 operator does not exist: integer = boolean"),
        ("SELECT true < 1", "!42883 operator does not exist: boolean < integer"),
        ("SELECT id FROM cm WHERE b = 1", "!42883 operator does not exist: boolean = integer"),
        ("SELECT id FROM cm WHERE 0 <> b AND id = 1", "!42883 operator does not exist: integer <> boolean"),
        ("SELECT id FROM cm x WHERE (x.b) != (1)", "!42883 operator does not exist: boolean <> integer"),
        ("SELECT id FROM cm WHERE b = 1.5", "!42883 operator does not exist: boolean = numeric"),
        ("SELECT id FROM cm WHERE b IN (1, 0)", "!42883 operator does not exist: boolean = integer"),
        ("SELECT id FROM cm WHERE b NOT IN (1, 0)", "!42883 operator does not exist: boolean <> integer"),
        ("SELECT id FROM cm WHERE b IS NOT DISTINCT FROM 1", "!42883 operator does not exist: boolean = integer"),
        ("SELECT id FROM cm WHERE b BETWEEN 0 AND 1", "!42883 operator does not exist: boolean >= integer"),
        ("SELECT id FROM cm WHERE id = true", "!42883 operator does not exist: integer = boolean"),
        ("SELECT CASE b WHEN 1 THEN 'x' END FROM cm", "!42883 operator does not exist: boolean = integer"),
        ("SELECT nullif(b, 1) FROM cm", "!42883 operator does not exist: boolean = integer"),
        ("SELECT s.b = 1 FROM (SELECT b FROM cm) s", "!42883 operator does not exist: boolean = integer"),
        ("WITH w AS (SELECT b AS k FROM cm) SELECT 1 FROM w WHERE k = 0", "!42883 operator does not exist: boolean = integer"),
        ("SELECT a.id FROM cm a JOIN cm c ON a.b = c.id", "!42883 operator does not exist: boolean = integer"),
        ("SELECT id FROM tc WHERE b = 1", "!42883 operator does not exist: boolean = integer"),
        ("DELETE FROM cm WHERE b = 1", "!42883 operator does not exist: boolean = integer"),
        ("UPDATE cm SET b = b WHERE b = 1", "!42883 operator does not exist: boolean = integer"),
        ("SELECT js = js FROM cm", "!42883 operator does not exist: json = json"),
        ("SELECT id FROM cm WHERE js = '{\"a\":1}'", "!42883 operator does not exist: json = unknown"),
        ("SELECT id FROM cm WHERE ja = ja", "!42883 could not identify an equality operator for type json"),
        ("SELECT ARRAY['1'::json] = ARRAY['1'::json]", "!42883 could not identify an equality operator for type json"),
        ("SELECT DISTINCT ja FROM cm", "!42883 could not identify an equality operator for type json[]"),
        ("SELECT ja FROM cm GROUP BY ja", "!42883 could not identify an equality operator for type json[]"),
        ("SELECT ja FROM cm UNION SELECT ja FROM cm", "!42883 could not identify an equality operator for type json[]"),
        ("SELECT id FROM cm ORDER BY ja", "!42883 could not identify an ordering operator for type json[]"),
        ("SELECT count(DISTINCT ja) FROM cm", "!42883 could not identify an equality operator for type json[]"),
        // What PostgreSQL compares is compared.
        ("SELECT id FROM cm WHERE b = 't' AND b = true AND b <> false AND b IN (true, false)", "1"),
        ("SELECT id FROM cm WHERE b = '1' AND b = (id = 1) AND js ->> 'a' = '1'", "1"),
        ("SELECT id FROM cm WHERE b::int = 1 AND (js ->> 'a')::int = 1 AND js::text <> ''", "1"),
        ("SELECT count(*) FROM (SELECT ja FROM cm UNION ALL SELECT ja FROM cm) q", "2"),
        ("SELECT b = (SELECT b FROM cm), b AND 1 = 1, NOT b = false FROM cm", "t|t|t"),
        ("SELECT CASE WHEN b THEN 1 ELSE 0 END = 1, CASE id WHEN 1 THEN true END = true FROM cm", "t|t"),
        // `IN`, `BETWEEN` and `LIKE` bind closer than `=`.
        ("SELECT id IN (1) = true, id NOT IN (1, 2) = false, id BETWEEN 1 AND 3 = true, id BETWEEN 1 AND 2 + 1 = b FROM cm", "t|t|t|t"),
        ("SELECT id BETWEEN SYMMETRIC 3 AND 1 = true, js::text LIKE '%a%' = true, js::text NOT LIKE 'q!%' ESCAPE '!' = b FROM cm", "t|t|t"),
        ("SELECT b = id IN (1, 2), b = id BETWEEN 1 AND 2, b = js::text LIKE '{%', b = id NOT IN (2) FROM cm", "t|t|t|t"),
        ("SELECT id FROM cm WHERE id IS DISTINCT FROM 2 AND b = id IN (1, 2) AND 1 = id", "1"),
        ("SELECT id FROM cm WHERE id + 1 IN (2) = true AND js ->> 'a' IN ('1') = b AND id IN (1) <> id IN (2)", "1"),
        ("SELECT id FROM cm WHERE (id + 1 IN (7)) = false AND (id + 1 NOT IN (2, 5)) <> true AND true = ((id + 1) = 2)", "1"),
        ("SELECT id IN (1) = b IS TRUE, b IS NULL = false, b IS NOT NULL = b, id IN (1) <> id IN (2) FROM cm", "t|t|t|t"),
        ("UPDATE cm SET b = id IN (1) = true WHERE id IN (1) = b RETURNING b = id IN (1) AS ok", "t"),
        ("SELECT id FROM cm WHERE id IN (1) = 1", "!42883 operator does not exist: boolean = integer"),
        ("SELECT id FROM cm WHERE id BETWEEN 1 AND 2 = 1", "!42883 operator does not exist: boolean = integer"),
        ("SELECT 1 = id IN (1) FROM cm", "!42883 operator does not exist: integer = boolean"),
        ("SELECT (id = 1) = 1 FROM cm", "!42883 operator does not exist: boolean = integer"),
        ("SELECT id FROM cm WHERE (id > 0 AND b) <> 0", "!42883 operator does not exist: boolean <> integer"),
        ("SELECT id FROM cm WHERE id = 1 AND id = true", "!42883 operator does not exist: integer = boolean"),
        // A constant beside a condition is a boolean.
        ("SELECT id FROM cm WHERE (id > 1 OR b) = 'x'", "!22P02 invalid input syntax for type boolean: \"x\""),
        ("SELECT id FROM cm WHERE 'x' <> (id > 1 OR b)", "!22P02 invalid input syntax for type boolean: \"x\""),
        ("SELECT id FROM cm WHERE (id = 1) IN ('t', 'x')", "!22P02 invalid input syntax for type boolean: \"x\""),
        ("SELECT id FROM cm WHERE (id > 1 OR b) = 'yes' AND 'off' <> (id = 1)", "1"),
    ])
    .await;
}

/// `max` and `min` of what PostgreSQL has none for: each took the greatest
/// stored value. A group still shows its column of such a type.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_extreme_of_a_type_without_one_is_refused() {
    answers(COMPARED, &[
        ("SELECT max(b) FROM cm", "!42883 function max(boolean) does not exist"),
        ("SELECT min(u) FROM cm", "!42883 function min(uuid) does not exist"),
        ("SELECT max(r) OVER () FROM cm", "!42883 function max(int4range) does not exist"),
        ("SELECT id FROM cm GROUP BY id HAVING max(b)", "!42883 function max(boolean) does not exist"),
        ("SELECT max('{}'::jsonb)", "!42883 function max(jsonb) does not exist"),
        ("SELECT max(true)", "!42883 function max(boolean) does not exist"),
        ("SELECT b, u, r, count(*) FROM cm GROUP BY b, u, r", "t|NULL|[1,3)|1"),
        ("SELECT b, max(n), min(id) FROM cm GROUP BY id, b", "t|1.5|1"),
        ("SELECT max(b::int), max(n), max(u::text) FROM cm", "1|1.5|NULL"),
        ("SELECT max(ARRAY[b]) FROM cm", "{t}"),
    ])
    .await;
}

/// A bound boolean is written into the statement as a number, and that is
/// no comparison with one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bound_boolean_is_compared() {
    for using in storages() {
        let db = db().await;
        let mut s = session(&db);
        for sql in COMPARED {
            ok(&db, &mut s, &sql.replace("{u}", using)).await;
        }
        for (value, expected) in [("t", "1"), ("1", "1"), ("f", "")] {
            assert_eq!(said(bound(&db, &mut s, "SELECT id FROM cm WHERE b = $1", &[value]).await), expected, "{using} {value}");
            assert_eq!(said(bound(&db, &mut s, "SELECT id FROM cm WHERE b = $1::boolean", &[value]).await), expected, "{using} {value}");
        }
    }
}

/// An `oid` is a number of 32 bits with no sign. It was a `bigint`, which
/// showed the sign and took any number.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_oid_has_32_bits_and_no_sign() {
    answers(&[], &[
        ("SELECT (-1)::oid, '-1'::oid, (-1)::oid = 4294967295", "4294967295|4294967295|t"),
        ("SELECT 4294967295::oid, '5'::oid, 5::oid", "4294967295|5|5"),
        ("SELECT abs (-1)::oid", "1"),
        ("SELECT -1::oid", "!42883 operator does not exist: - oid"),
        ("SELECT + 1::oid", "!42883 operator does not exist: + oid"),
        ("SELECT -(1::oid)::bigint", "-1"),
        ("SELECT 99999999999::oid", "!22003 OID out of range"),
        ("SELECT '99999999999'::oid", "!22003 value \"99999999999\" is out of range for type oid"),
        ("SELECT 'a'::oid", "!22P02 invalid input syntax for type oid: \"a\""),
        ("SELECT ''::oid", "!22P02 invalid input syntax for type oid: \"\""),
        ("SELECT CAST('x' AS oid)", "!22P02 invalid input syntax for type oid: \"x\""),
        ("SELECT 'x -- ''a''::oid'", "x -- 'a'::oid"),
    ])
    .await;
}

/// A column declared `oid` or `name` was a `bigint` or a `text`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_column_is_declared_as_a_type_of_the_catalogues() {
    const TYPES: &str = "SELECT string_agg(format_type(atttypid, atttypmod), ',' ORDER BY attnum) FROM pg_attribute \
        WHERE attrelid = 'ot'::regclass AND attnum > 0";
    once_in(&storages(), &["CREATE TABLE ot (id int, o oid, n name){u}"], &[
        ("INSERT INTO ot VALUES (1, 4294967295, 'x'), (2, -1, 'y'), (3, NULL, NULL)", ""),
        ("INSERT INTO ot VALUES (4, 4294967296, 'x')", "!22003 OID out of range"),
        ("SELECT * FROM ot ORDER BY id", "1|4294967295|x / 2|4294967295|y / 3|NULL|NULL"),
        ("SELECT id FROM ot WHERE o = 4294967295 AND n = 'y'", "2"),
        (TYPES, "integer,oid,name"),
        ("SELECT string_agg(data_type || ' ' || udt_name, ',' ORDER BY ordinal_position) FROM information_schema.columns \
          WHERE table_name = 'ot'", "integer int4,oid oid,name name"),
    ])
    .await;
    once_in(kinds(), &["CREATE TABLE ot (id int, o oid, n name){u}", "INSERT INTO ot VALUES (1, 6, 'x')"], &[
        ("UPDATE ot SET o = 7 WHERE id = 1", ""),
        ("UPDATE ot SET o = 4294967296 WHERE id = 1", "!22003 OID out of range"),
        ("ALTER TABLE ot ALTER COLUMN o TYPE bigint", ""),
        ("ALTER TABLE ot ALTER COLUMN n TYPE text", ""),
        ("ALTER TABLE ot ADD COLUMN p oid", ""),
        (TYPES, "integer,bigint,text,oid"),
        ("SELECT * FROM ot", "1|7|x|NULL"),
        ("ALTER TABLE ot ALTER COLUMN o TYPE oid", ""),
        (TYPES, "integer,oid,text,oid"),
    ])
    .await;
}

/// A table made of a query has the lengths its text gives a value: a cast's
/// was lost, and a `numeric(5,1)` became a `numeric(38,1)`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_table_made_of_a_query_keeps_lengths() {
    once_in(&storages(), &[
        "CREATE TABLE lt (v varchar(4), n numeric(5,1), c char(4), ts timestamp(0), id int, o oid){u}",
        "INSERT INTO lt VALUES ('ab', 1.25, 'x', '2020-01-01 10:00:00.6', 1, 5)",
    ], &[
        ("CREATE TABLE z2 AS SELECT v, n, c, ts, v::varchar(2) a, n::numeric(4,2) b, 'a'::char(3) d, coalesce(v, v) e, 'q'::text f, \
          'z'::varchar g, id::numeric h, o FROM lt", ""),
        ("SELECT string_agg(format_type(atttypid, atttypmod), ',' ORDER BY attnum) FROM pg_attribute WHERE attrelid = 'z2'::regclass \
          AND attnum > 0", "character varying(4),numeric(5,1),character(4),timestamp(0) without time zone,character varying(2),\
          numeric(4,2),character(3),character varying(4),text,character varying,numeric,oid"),
        ("SELECT * FROM z2", "ab|1.3|x   |2020-01-01 10:00:01|ab|1.30|a  |ab|q|z|1|5"),
        ("CREATE TABLE z3 AS SELECT q.v, q.c, q.n FROM (SELECT v, c, n FROM lt) q WHERE false", ""),
        ("SELECT string_agg(format_type(atttypid, atttypmod), ',' ORDER BY attnum) FROM pg_attribute WHERE attrelid = 'z3'::regclass \
          AND attnum > 0", "character varying(4),character(4),numeric(5,1)"),
        // Through a derived table and a CTE, each of which runs first.
        ("CREATE TABLE z4 AS SELECT * FROM (SELECT n, id::numeric(7,3) AS m, max(n) OVER () AS w FROM lt) q", ""),
        ("SELECT string_agg(format_type(atttypid, atttypmod), ',' ORDER BY attnum) FROM pg_attribute WHERE attrelid = 'z4'::regclass \
          AND attnum > 0", "numeric(5,1),numeric(7,3),numeric"),
        ("CREATE TABLE z5 AS WITH q AS (SELECT n, v FROM lt) SELECT n, v, max(n) OVER () AS w FROM q", ""),
        ("SELECT string_agg(format_type(atttypid, atttypmod), ',' ORDER BY attnum) FROM pg_attribute WHERE attrelid = 'z5'::regclass \
          AND attnum > 0", "numeric(5,1),character varying(4),numeric"),
        // A value of no declared precision gives its column none.
        ("CREATE TABLE z6 AS SELECT max(n) AS a, sum(n) AS b FROM lt", ""),
        ("SELECT string_agg(format_type(atttypid, atttypmod), ',' ORDER BY attnum) FROM pg_attribute WHERE attrelid = 'z6'::regclass \
          AND attnum > 0", "numeric,numeric"),
        ("INSERT INTO z6 VALUES (1.25, 2.375)", ""),
        ("SELECT * FROM z6 ORDER BY a", "1.25|2.375 / 1.3|1.3"),
        ("INSERT INTO z2 (a) VALUES ('abc')", "!22001 value too long for type character varying(2)"),
    ])
    .await;
}

/// A domain over a domain asks what both ask. It was refused, or took what the
/// inner one refuses.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_domain_over_a_domain_asks_what_both_ask() {
    once_in(kinds(), &[
        "CREATE DOMAIN d1 AS int DEFAULT 5 CHECK (VALUE > 0)",
        "CREATE DOMAIN d2 AS d1 CHECK (VALUE < 10)",
        "CREATE DOMAIN d3 AS d2 NOT NULL",
        "CREATE TABLE dt (id int, a d2, b d3 DEFAULT 1){u}",
    ], &[
        ("INSERT INTO dt VALUES (1, 4, 5)", ""),
        ("INSERT INTO dt (id) VALUES (2)", ""),
        ("SELECT * FROM dt ORDER BY id", "1|4|5 / 2|5|1"),
        ("INSERT INTO dt VALUES (3, 11, 1)", "!23514 value for domain d2 violates check constraint \"d2_check\""),
        ("INSERT INTO dt VALUES (3, -1, 1)", "!23514 value for domain d2 violates check constraint \"d1_check\""),
        ("INSERT INTO dt VALUES (3, 1, NULL)", "!23502 domain d3 does not allow null values"),
        ("SELECT 15::d2", "!23514 value for domain d2 violates check constraint \"d2_check\""),
        ("SELECT (-5)::d2", "!23514 value for domain d2 violates check constraint \"d1_check\""),
        ("SELECT 7::d2 + 1", "8"),
        ("SELECT NULL::d3", "!23502 domain d3 does not allow null values"),
        ("SELECT string_agg(format_type(atttypid, atttypmod), ',' ORDER BY attnum) FROM pg_attribute \
          WHERE attrelid = 'dt'::regclass AND attnum > 0", "integer,d2,d3"),
        ("SELECT pg_typeof(a) FROM dt WHERE id = 1", "d2"),
        ("DROP DOMAIN d1", "!2BP01 cannot drop type d1 because other objects depend on it"),
        ("ALTER DOMAIN d2 ADD CONSTRAINT odd CHECK (VALUE <> 7)", ""),
        ("INSERT INTO dt VALUES (4, 7, 1)", "!23514 value for domain d2 violates check constraint \"odd\""),
        ("INSERT INTO dt VALUES (4, 1, 7)", "!23514 value for domain d3 violates check constraint \"odd\""),
        ("ALTER DOMAIN d1 RENAME TO d0", ""),
        ("INSERT INTO dt VALUES (4, -1, 1)", "!23514 value for domain d2 violates check constraint \"d1_check\""),
        ("ALTER DOMAIN d2 DROP CONSTRAINT odd", ""),
        ("INSERT INTO dt VALUES (5, 7, 7)", ""),
        ("ALTER DOMAIN d0 ADD CONSTRAINT small CHECK (VALUE < 6)", "!23514 column \""),
        ("DROP DOMAIN d0 CASCADE", ""),
        ("SELECT * FROM dt ORDER BY id", "1 / 2 / 5"),
    ])
    .await;
}

/// A type whose labels take more than one record of the constraint that keeps
/// a column to them. It was refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_enum_may_have_many_long_labels() {
    let labels: Vec<String> = (0..60).map(|i| format!("'a rather long label {i:02}'")).collect();
    let made = format!("CREATE TYPE lots AS ENUM ({})", labels.join(", "));
    once_in(&storages(), &[&made, "CREATE TABLE lo (id int, e lots, a lots[]){u}"], &[
        ("INSERT INTO lo VALUES (1, 'a rather long label 59', '{a rather long label 00,a rather long label 58}'), \
          (2, 'a rather long label 07', NULL)", ""),
        ("INSERT INTO lo VALUES (3, 'a rather long label 60', NULL)", "!22P02 invalid input value for enum lots: \"a rather long label 60\""),
        ("INSERT INTO lo VALUES (3, NULL, '{b}')", "!22P02 invalid input value for enum lots: \"b\""),
        ("SELECT id FROM lo ORDER BY e", "2 / 1"),
        ("SELECT id FROM lo WHERE e > 'a rather long label 07'", "1"),
    ])
    .await;
    once_in(kinds(), &[&made, "CREATE TABLE lo (id int, e lots){u}", "INSERT INTO lo VALUES (1, 'a rather long label 59')"], &[
        ("ALTER TABLE lo RENAME COLUMN e TO quite_another_name", ""),
        ("INSERT INTO lo VALUES (2, 'x')", "!22P02 invalid input value for enum lots: \"x\""),
        ("ALTER TABLE lo ADD COLUMN f lots", ""),
        ("UPDATE lo SET f = 'a rather long label 03'", ""),
        ("UPDATE lo SET f = 'x'", "!22P02 invalid input value for enum lots: \"x\""),
        ("ALTER TABLE lo RENAME COLUMN quite_another_name TO e", ""),
        ("SELECT * FROM lo", "1|a rather long label 59|a rather long label 03"),
        ("SELECT string_agg(format_type(atttypid, atttypmod), ',' ORDER BY attnum) FROM pg_attribute \
          WHERE attrelid = 'lo'::regclass AND attnum > 0", "integer,lots,lots"),
        ("ALTER TABLE lo DROP COLUMN f", ""),
        ("INSERT INTO lo VALUES (2, 'x')", "!22P02 invalid input value for enum lots: \"x\""),
        ("INSERT INTO lo VALUES (2, 'a rather long label 10')", ""),
    ])
    .await;
}

/// A check added `NOT VALID` leaves the rows there are. It was refused for
/// one that breaks it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_check_added_not_valid_leaves_the_rows() {
    const LISTED: &str = "SELECT conname, convalidated, pg_get_constraintdef(oid) FROM pg_constraint WHERE conrelid = 'nv'::regclass ORDER BY 1";
    const BROKEN: &str = "!23514 new row for relation \"nv\" violates check constraint \"";
    once_in(&storages(), &["CREATE TABLE nv (id int, v int){u}", "INSERT INTO nv VALUES (1, 5), (2, -5)"], &[
        ("ALTER TABLE nv ADD CONSTRAINT p CHECK (v > 0)", "!23514 check constraint \"p\" of relation \"nv\" is violated by some row"),
        ("ALTER TABLE nv ADD CONSTRAINT p CHECK (v > 0) NOT VALID", ""),
        (LISTED, "p|f|CHECK ((v > 0)) NOT VALID"),
        ("INSERT INTO nv VALUES (3, -1)", BROKEN),
        ("INSERT INTO nv VALUES (3, 1)", ""),
        ("SELECT * FROM nv ORDER BY id", "1|5 / 2|-5 / 3|1"),
        ("ALTER TABLE nv VALIDATE CONSTRAINT p", "!23514 check constraint \"p\" of relation \"nv\" is violated by some row"),
        ("ALTER TABLE nv RENAME CONSTRAINT p TO q", ""),
        (LISTED, "q|f|CHECK ((v > 0)) NOT VALID"),
        ("ALTER TABLE nv ADD CHECK (v < 100) NOT VALID", ""),
        ("ALTER TABLE nv VALIDATE CONSTRAINT nv_v_check", ""),
        (LISTED, "nv_v_check|t|CHECK ((v < 100)) / q|f|CHECK ((v > 0)) NOT VALID"),
        ("ALTER TABLE nv VALIDATE CONSTRAINT nope", "!42704 constraint \"nope\" of relation \"nv\" does not exist"),
    ])
    .await;
    once_in(kinds(), &[
        "CREATE TABLE nv (id int, v int){u}",
        "INSERT INTO nv VALUES (1, 5), (2, -5)",
        "ALTER TABLE nv ADD CONSTRAINT p CHECK (v > 0) NOT VALID",
    ], &[
        ("UPDATE nv SET id = 4 WHERE id = 2", BROKEN),
        ("UPDATE nv SET id = id + 1", BROKEN),
        ("UPDATE nv SET id = 6 WHERE id = 1", ""),
        ("ALTER TABLE nv ADD CONSTRAINT never CHECK (false) NOT VALID", ""),
        ("UPDATE nv SET id = 7 WHERE id = 6", "!23514 new row for relation \"nv\" violates check constraint \"never\""),
        ("ALTER TABLE nv DROP CONSTRAINT never", ""),
        ("DELETE FROM nv WHERE id = 2", ""),
        ("ALTER TABLE nv VALIDATE CONSTRAINT p", ""),
        ("ALTER TABLE nv VALIDATE CONSTRAINT p", ""),
        (LISTED, "p|t|CHECK ((v > 0))"),
        ("INSERT INTO nv VALUES (3, -1)", BROKEN),
    ])
    .await;
}

/// How the table of `CREATE TABLE … AS` is kept: `USING` and `WITH` before
/// `AS` were a syntax error.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_table_made_of_a_query_is_kept_as_asked() {
    let setup = &["CREATE TABLE cs (id int, s text, n numeric(8,2))", "INSERT INTO cs VALUES (1, 'a', 1.5), (2, 'b', 2.5)"];
    let kept = "SELECT amname FROM pg_class c JOIN pg_am a ON a.oid = c.relam WHERE relname = 'c1'";
    for using in storages() {
        let method = using.trim().strip_prefix("USING ").unwrap_or("heap");
        let made = format!("CREATE TABLE c1 USING {method} AS SELECT id, s, n FROM cs");
        let listed = format!("CREATE TABLE c2 (z) USING {method} AS SELECT id, s FROM cs WITH NO DATA");
        once_in(&[""], setup, &[
            (&made, ""),
            ("SELECT * FROM c1 ORDER BY id", "1|a|1.50 / 2|b|2.50"),
            (kept, method),
            ("SELECT string_agg(format_type(atttypid, atttypmod), ',' ORDER BY attnum) FROM pg_attribute \
              WHERE attrelid = 'c1'::regclass AND attnum > 0", "integer,text,numeric(8,2)"),
            (&listed, ""),
            ("INSERT INTO c2 VALUES (3, 'c')", ""),
            ("SELECT z, s FROM c2", "3|c"),
        ])
        .await;
    }
    once_in(&[""], setup, &[
        ("CREATE TABLE c1 (z) WITH (fillfactor = 70) AS SELECT id, s FROM cs", ""),
        ("SELECT z, s FROM c1 ORDER BY z", "1|a / 2|b"),
        ("CREATE TABLE IF NOT EXISTS c1 USING heap AS SELECT 1", ""),
        ("CREATE TABLE c3 WITHOUT OIDS TABLESPACE pg_default AS VALUES (1, 2)", ""),
        ("SELECT * FROM c3", "1|2"),
        ("CREATE TABLE c4 WITH (nope = 5) AS SELECT id FROM cs", "!22023 unrecognized parameter \"nope\""),
        ("CREATE TABLE c4 USING nope AS SELECT id FROM cs", "!42704 access method \"nope\" does not exist"),
        ("SELECT * FROM c4", "!42P01 relation \"c4\" does not exist"),
        ("CREATE TEMP TABLE c5 USING heap AS SELECT s FROM cs", ""),
        ("SELECT * FROM c5 ORDER BY s", "a / b"),
    ])
    .await;
    if storages().len() > 1 {
        once_in(&[""], setup, &[
            ("SET default_table_access_method = columnar", ""),
            ("CREATE TABLE c1 AS SELECT id FROM cs", ""),
            (kept, "columnar"),
        ])
        .await;
    }
}

/// A text column of a table of the columnar store alone becomes one of an
/// enum, and text again: what is stored stays as it is. It was refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_column_kept_by_columns_alone_becomes_one_of_an_enum() {
    let Some(alone) = storages().into_iter().find(|using| using.ends_with("column_only")) else { return };
    once_in(&[alone], OWN_TYPES, &[
        ("DROP VIEW tv", ""),
        ("ALTER TABLE tt ALTER COLUMN t TYPE mood", "!42804 column \"t\" cannot be cast automatically to type mood"),
        ("ALTER TABLE tt ALTER COLUMN f TYPE mood USING f::mood", "!22P02 invalid input value for enum mood: \"x\""),
        ("ALTER TABLE tt ALTER COLUMN t TYPE mood USING t::mood", ""),
        ("INSERT INTO tt (id, t) VALUES (3, 'happy')", ""),
        ("INSERT INTO tt (id, t) VALUES (4, 'zz')", "!22P02 invalid input value for enum mood: \"zz\""),
        ("SELECT id, t, pg_typeof(t) FROM tt ORDER BY t, id", "2|sad|mood / 1|ok|mood / 3|happy|mood"),
        ("ALTER TABLE tt ALTER t TYPE text", ""),
        ("INSERT INTO tt (id, t) VALUES (4, 'zz')", ""),
        ("SELECT id, t, pg_typeof(t) FROM tt ORDER BY t, id", "3|happy|text / 1|ok|text / 2|sad|text / 4|zz|text"),
    ])
    .await;
}

/// A client's own collation, by its name: it was refused. It is not dropped
/// from under a column, which goes with it when the statement says so.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_collation_is_made_used_and_dropped() {
    let storages: Vec<&str> = storages().into_iter().filter(|using| !using.contains("column")).collect();
    once_in(&storages, &[], &[
        ("CREATE COLLATION cc (provider = icu, locale = 'und-u-ks-level2', deterministic = false)", ""),
        ("CREATE COLLATION cc (provider = icu, locale = 'und')", "!42710 collation \"cc\" already exists"),
        ("CREATE COLLATION IF NOT EXISTS cc (provider = icu, locale = 'und')", ""),
        ("CREATE COLLATION IF NOT EXISTS public.\"Any\" FROM cc", ""),
        ("CREATE COLLATION german (provider = icu, locale = 'de-DE')", ""),
        ("CREATE COLLATION french FROM \"C\"", ""),
        ("CREATE COLLATION c4 (LC_COLLATE = 'C', LC_CTYPE = 'C')", ""),
        ("CREATE COLLATION c5 (provider = icu)", "!42P17 parameter \"locale\" must be specified"),
        ("CREATE COLLATION c5 (provider = nope, locale = 'C')", "!42P17 unrecognized collation provider: nope"),
        ("CREATE COLLATION c5 (nope = 1)", "!42601 collation attribute \"nope\" not recognized"),
        ("CREATE COLLATION c5 (locale = 'C', locale = 'C')", "!42601 conflicting or redundant options"),
        ("CREATE COLLATION c5 FROM nope", "!42704 collation \"nope\" for encoding \"UTF8\" does not exist"),
        ("CREATE COLLATION c5 (locale = 'C', deterministic = false)", "!0A000 nondeterministic collations not supported with this provider"),
        ("CREATE TABLE ctt (id int, s text COLLATE cc){u}", ""),
        ("INSERT INTO ctt VALUES (1, 'Bob'), (2, 'bob'), (3, 'al')", ""),
        ("SELECT id FROM ctt WHERE s = 'BOB' ORDER BY id", "1 / 2"),
        ("SELECT 'a' COLLATE german = 'A'", "f"),
        ("SELECT collname, collisdeterministic FROM pg_collation WHERE collname IN ('cc', 'german') ORDER BY 1", "cc|f / german|t"),
        ("DROP COLLATION nope", "!42704 collation \"nope\" for encoding \"UTF8\" does not exist"),
        ("DROP COLLATION IF EXISTS nope, french", ""),
        ("DROP COLLATION german, \"Any\", c4", ""),
        ("SELECT 'a' COLLATE german = 'A'", "!42704 collation \"german\" for encoding \"UTF8\" does not exist"),
        ("DROP COLLATION cc", "!2BP01 cannot drop collation cc because other objects depend on it"),
        ("SELECT id FROM ctt WHERE s = 'BOB' ORDER BY id", "1 / 2"),
        ("DROP COLLATION cc CASCADE", ""),
        ("SELECT * FROM ctt ORDER BY id", "1 / 2 / 3"),
    ])
    .await;
}

/// An interval in the SQL standard's forms, a number read by the fields its
/// type names, and the same of a value written for such a column.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_interval_is_read_in_the_standards_forms() {
    answers(&["CREATE TABLE iv (id int, s interval, t text){u}", "INSERT INTO iv VALUES (1, '1-2', '1-2'), (2, '3 4:05:06', '2 1:00')"], &[
        ("SELECT id, s, t::interval FROM iv ORDER BY id", "1|1 year 2 mons|1 year 2 mons / 2|3 days 04:05:06|2 days 01:00:00"),
        ("SELECT id FROM iv WHERE s = '1-2'", "1"),
        ("SELECT id FROM iv WHERE s = INTERVAL '1-2' YEAR TO MONTH", "1"),
        ("SELECT '1 2'::interval day to hour, '1 2:03'::interval day to minute", "1 day 02:00:00|1 day 02:03:00"),
        ("SELECT INTERVAL '1 2' DAY TO HOUR AS a, INTERVAL '2:03' MINUTE TO SECOND b", "1 day 02:00:00|00:02:03"),
        ("SELECT INTERVAL '1.5' DAY, INTERVAL '1 day 2 hours' DAY, INTERVAL '3.126' SECOND(2)", "1 day|1 day|00:00:03.13"),
        ("SELECT '1-2'::interval year, '1 day 2:03'::interval hour", "1 year|1 day 02:00:00"),
        ("SELECT date '2024-01-31' + INTERVAL '1-1' YEAR TO MONTH", "2025-02-28 00:00:00"),
        ("SELECT id FROM iv WHERE s < INTERVAL '4 0' DAY TO HOUR", "2"),
        ("SELECT '1 2'::interval", "!22007 invalid input syntax for type interval: \"1 2\""),
        ("SELECT '1-13'::interval", "!22015 interval field value out of range: \"1-13\""),
        ("SELECT id FROM iv WHERE s = '1:60'", "!22015 interval field value out of range: \"1:60\""),
    ])
    .await;
    once_in(
        &storages(),
        &["CREATE TABLE ivf (h interval hour, ms interval minute to second, ym interval year to month, dh interval day to hour DEFAULT '5 6'){u}"],
        &[
            ("INSERT INTO ivf VALUES ('5', '2:03', '1-2', '1 2')", ""),
            ("INSERT INTO ivf (h) VALUES ('5'::interval), ('1 day 2:03')", ""),
            (
                "SELECT * FROM ivf ORDER BY dh, h",
                "05:00:00|00:02:03|1 year 2 mons|1 day 02:00:00 / 00:00:00|NULL|NULL|5 days 06:00:00 / 1 day 02:00:00|NULL|NULL|5 days 06:00:00",
            ),
        ],
    )
    .await;
}

const INFINITE: &[&str] = &[
    "CREATE TABLE inf (id int, d date, t timestamp, z timestamptz){u}",
    "INSERT INTO inf VALUES (1, 'infinity', 'infinity', 'infinity'), (2, '-infinity', '-infinity', '-infinity'), \
     (3, '2024-01-01', '2024-01-01', '2024-01-01'), (4, NULL, NULL, NULL)",
];

/// An infinite date or timestamp is a value like another: stored, sorted,
/// compared, cast, and itself whatever is added to it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_infinite_date_or_timestamp_is_a_value() {
    answers(INFINITE, &[
        (
            "SELECT * FROM inf ORDER BY d, id",
            "2|-infinity|-infinity|-infinity / 3|2024-01-01|2024-01-01 00:00:00|2024-01-01 00:00:00+00 / 1|infinity|infinity|infinity / \
             4|NULL|NULL|NULL",
        ),
        ("SELECT id FROM inf ORDER BY t DESC NULLS LAST", "1 / 3 / 2 / 4"),
        ("SELECT id FROM inf WHERE d = 'infinity'", "1"),
        ("SELECT id FROM inf WHERE t < 'infinity' ORDER BY id", "2 / 3"),
        ("SELECT id FROM inf WHERE z >= 'infinity'::timestamptz ORDER BY id", "1"),
        ("SELECT id FROM inf WHERE d > '-infinity'::date ORDER BY id", "1 / 3"),
        ("SELECT id FROM inf WHERE d = t ORDER BY id", "1 / 2 / 3"),
        ("SELECT id FROM inf WHERE d BETWEEN '-infinity' AND '2024-01-01' ORDER BY id", "2 / 3"),
        ("SELECT id FROM inf WHERE d IN ('infinity', '2024-01-01') ORDER BY id", "1 / 3"),
        ("SELECT id FROM inf WHERE t = 'infinity'::timestamp - interval '1 day' ORDER BY id", "1"),
        ("SELECT count(*) FROM inf WHERE d <> '-infinity'", "2"),
        ("SELECT id, isfinite(d), isfinite(t), isfinite(z) FROM inf ORDER BY id", "1|f|f|f / 2|f|f|f / 3|t|t|t / 4|NULL|NULL|NULL"),
        (
            "SELECT id, d + 1, d - 1, t + interval '1 day', z - interval '1 mon' FROM inf ORDER BY id",
            "1|infinity|infinity|infinity|infinity / 2|-infinity|-infinity|-infinity|-infinity / \
             3|2024-01-02|2023-12-31|2024-01-02 00:00:00|2023-12-01 00:00:00+00 / 4|NULL|NULL|NULL|NULL",
        ),
        ("SELECT id, d::timestamp, t::date, z::timestamp, d::text FROM inf WHERE id < 3 ORDER BY id", "1|infinity|infinity|infinity|infinity / 2|-infinity|-infinity|-infinity|-infinity"),
        ("SELECT id, date_trunc('day', t), date_part('hour', t) FROM inf ORDER BY id", "1|infinity|NULL / 2|-infinity|NULL / 3|2024-01-01 00:00:00|0 / 4|NULL|NULL"),
        ("SELECT id, extract(day from d), extract(month from t) FROM inf ORDER BY id", "1|NULL|NULL / 2|NULL|NULL / 3|1|1 / 4|NULL|NULL"),
        ("SELECT id, to_char(t, 'YYYY-MM-DD') FROM inf ORDER BY id", "1|NULL / 2|NULL / 3|2024-01-01 / 4|NULL"),
        ("SELECT min(d), max(d), min(t), max(z) FROM inf", "-infinity|infinity|-infinity|infinity"),
        ("SELECT d, count(*) FROM inf GROUP BY d ORDER BY d", "-infinity|1 / 2024-01-01|1 / infinity|1 / NULL|1"),
        ("SELECT DISTINCT t FROM inf ORDER BY t", "-infinity / 2024-01-01 00:00:00 / infinity / NULL"),
        ("SELECT a.id FROM inf a JOIN inf b ON a.d = b.t ORDER BY a.id", "1 / 2 / 3"),
        ("SELECT to_json(d), to_jsonb(t) FROM inf WHERE id = 1", "\"infinity\"|\"infinity\""),
        ("SELECT array_agg(d ORDER BY id) FROM inf", "{infinity,-infinity,2024-01-01,NULL}"),
        ("SELECT d FROM inf WHERE id = 1 UNION ALL SELECT t::date FROM inf WHERE id = 2", "infinity / -infinity"),
    ])
    .await;
}

/// The same of constants, ranges and arrays, and what has no answer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_infinite_constant_is_read_and_shown() {
    answers_in(&[""], &[], &[
        ("SELECT DATE 'infinity', TIMESTAMP '-infinity', TIMESTAMPTZ 'infinity'", "infinity|-infinity|infinity"),
        ("SELECT ' InFinity '::date, '+infinity'::timestamp, 'infinity'::timestamp(0)", "infinity|infinity|infinity"),
        ("SELECT 'infinity'::date + interval '1 day', 'infinity'::date + time '10:00'", "infinity|infinity"),
        ("SELECT 'infinity'::date = 'infinity'::timestamp, 'infinity'::timestamptz = 'infinity'::date", "t|t"),
        ("SELECT now() < 'infinity', current_date > '-infinity'", "t|t"),
        ("SELECT greatest('infinity'::date, '2024-01-01'), 'infinity'::timestamptz AT TIME ZONE 'Europe/Sofia'", "infinity|infinity"),
        ("SELECT '-infinity'::timestamptz AT TIME ZONE 'Europe/Sofia', 'infinity'::timestamp AT TIME ZONE 'Europe/Sofia'", "-infinity|infinity"),
        ("SELECT '-infinity'::timestamp AT TIME ZONE '+02', 'infinity'::timestamptz AT TIME ZONE interval '2 hours'", "-infinity|infinity"),
        ("SELECT date_bin('1 day', 'infinity'::timestamp, '2024-01-01'::timestamp)", "infinity"),
        ("SELECT daterange('2024-01-01', 'infinity')", "[2024-01-01,infinity)"),
        ("SELECT daterange('2024-01-01', 'infinity') @> 'infinity'::date, daterange('2024-01-01', 'infinity', '[]') @> 'infinity'::date", "f|t"),
        ("SELECT '{infinity,2024-01-01}'::date[], ARRAY['-infinity'::timestamp]", "{infinity,2024-01-01}|{-infinity}"),
        ("SELECT 'infinity'::date - '2024-01-01'::date", "!22008 cannot subtract infinite dates"),
        ("SELECT 'inf'::date", "!22007 invalid input syntax for type date: \"inf\""),
        ("SELECT 'infinity'::time", "!22007 invalid input syntax for type time: \"infinity\""),
    ])
    .await;
}

/// A partition whose bound is an infinite date, and an infinity bound to a
/// parameter.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_infinite_date_goes_to_its_partition() {
    let db = db().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE ip (id int, d date) PARTITION BY RANGE (d)",
        "CREATE TABLE ip_1 PARTITION OF ip FOR VALUES FROM (MINVALUE) TO ('2024-01-01')",
        "CREATE TABLE ip_2 PARTITION OF ip FOR VALUES FROM ('2024-01-01') TO ('infinity')",
        "CREATE TABLE ip_3 PARTITION OF ip FOR VALUES FROM ('infinity') TO (MAXVALUE)",
        "INSERT INTO ip VALUES (1, 'infinity'), (2, '-infinity'), (3, '2024-05-05')",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for (sql, values, expected) in [
        ("SELECT id FROM ip_1", &[][..], "2"),
        ("SELECT id FROM ip_2", &[], "3"),
        ("SELECT id FROM ip_3", &[], "1"),
        ("SELECT id FROM ip WHERE d = 'infinity'", &[], "1"),
        ("SELECT id FROM ip WHERE d < 'infinity' ORDER BY id", &[], "2 / 3"),
        ("SELECT id FROM ip WHERE d = $1", &["infinity"], "1"),
        ("SELECT id FROM ip WHERE d <= $1", &["-infinity"], "2"),
        ("SELECT max(d) FROM ip", &[], "infinity"),
    ] {
        assert_eq!(said(bound(&db, &mut s, sql, values).await), expected, "{sql}");
    }
}

const DELIMITED: &[&str] = &[
    "CREATE TABLE sa (id int, g int, s text, d text){u}",
    "INSERT INTO sa VALUES (1, 1, 'a', '-'), (2, 1, 'b', '+'), (3, 1, 'c', NULL), (4, 1, NULL, '*'), (5, 2, 'e', '/')",
];

/// `string_agg` with a delimiter each row computes: a value is written after
/// its own, the first without it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_delimiter_may_be_the_rows_own() {
    answers(DELIMITED, &[
        ("SELECT string_agg(s, d ORDER BY id) FROM sa", "a+bc/e"),
        ("SELECT string_agg(s, d) FROM sa WHERE id = 99", "NULL"),
        ("SELECT g, string_agg(s, d ORDER BY id DESC) FROM sa GROUP BY g ORDER BY g", "1|c+b-a / 2|e"),
        ("SELECT string_agg(s, d || ' ' ORDER BY id) FILTER (WHERE id > 1) FROM sa", "bc/ e"),
        ("SELECT string_agg(s, d ORDER BY id) || '!' FROM sa", "a+bc/e!"),
        ("SELECT id, string_agg(s, d) OVER (ORDER BY id) FROM sa ORDER BY id", "1|a / 2|a+b / 3|a+bc / 4|a+bc / 5|a+bc/e"),
        ("SELECT id, string_agg(s, d) OVER (PARTITION BY g ORDER BY id ROWS 1 PRECEDING) FROM sa ORDER BY id", "1|a / 2|a+b / 3|bc / 4|c / 5|e"),
        ("SELECT string_agg(DISTINCT s, d) FROM sa", "a+bc/e"),
        ("SELECT string_agg(DISTINCT s, d ORDER BY s, d) FROM sa", "a+bc/e"),
        ("SELECT string_agg(s, CASE WHEN id > 2 THEN ', ' ELSE '; ' END ORDER BY id) FROM sa", "a; b, c, e"),
        ("SELECT string_agg(s, ',' || ' ' ORDER BY id) FROM sa", "a, b, c, e"),
        ("SELECT string_agg(s, chr(44) ORDER BY id) AS x FROM sa", "a,b,c,e"),
        ("SELECT string_agg(s, ',' ORDER BY id), string_agg(s, NULL ORDER BY id) FROM sa", "a,b,c,e|abce"),
        ("SELECT string_agg(s::bytea, d::bytea ORDER BY id) FROM sa", "\\x612b62632f65"),
        ("SELECT string_agg(a.s, b.d ORDER BY a.id) FROM sa a JOIN sa b ON a.id = b.id", "a+bc/e"),
        ("SELECT id, count(DISTINCT s) OVER () FROM sa", "!0A000 DISTINCT is not implemented for window functions"),
        ("SELECT id, string_agg(DISTINCT s, ',') OVER () FROM sa", "!0A000 DISTINCT is not implemented for window functions"),
        ("SELECT id, string_agg(DISTINCT s, d) OVER () FROM sa", "!0A000 DISTINCT is not implemented for window functions"),
    ])
    .await;
}

const PLACED: &[&str] = &[
    "CREATE TABLE la (id int, a int[], m int[], t text[]){u}",
    "INSERT INTO la VALUES (1, '[2:4]={1,2,3}', '{{1,2,3},{4,5,6}}', '[0:1]={x,y}'), (2, '{1,2,3}', '[0:1][2:3]={{1,2},{3,4}}', '{z}'), (3, NULL, '{}', NULL)",
];

/// An array starts where it says it does, and is sliced in every dimension.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_array_starts_where_it_says() {
    answers(PLACED, &[
        ("SELECT id, a, t FROM la ORDER BY id", "1|[2:4]={1,2,3}|[0:1]={x,y} / 2|{1,2,3}|{z} / 3|NULL|NULL"),
        ("SELECT id, a[2], a[1], t[0], m[1][2] FROM la ORDER BY id", "1|1|NULL|x|2 / 2|2|1|NULL|3 / 3|NULL|NULL|NULL|NULL"),
        ("SELECT a[:3], a[3:], a[-5:99] FROM la WHERE id = 1", "{1,2}|{2,3}|{1,2,3}"),
        ("SELECT m[1:2][2:3], m[2:2], m[2], m[1:2][2], m[:][2:], m[1:1][1:1][1:1], m[9:] FROM la WHERE id = 1", "{{2,3},{5,6}}|{{4,5,6}}|NULL|{{1,2},{4,5}}|{{2,3},{5,6}}|{}|{}"),
        ("SELECT m[0:0], m[1:][3:] FROM la WHERE id = 2", "{{1,2}}|{{4}}"),
        ("SELECT a[NULL:2], a[1:NULL::int] FROM la WHERE id = 2", "NULL|NULL"),
        ("SELECT array_lower(a, 1), array_upper(a, 1), array_length(a, 1), array_dims(a), array_dims(m), cardinality(m) FROM la WHERE id = 1", "2|4|3|[2:4]|[1:2][1:3]|6"),
        ("SELECT array_position(a, 2), array_position(a, 2, 4), array_positions(a, 1) FROM la WHERE id = 1", "3|NULL|{2}"),
        ("SELECT a || 4, 4 || a, a || '[7:8]={8,9}'::int[], '{}'::int[] || a FROM la WHERE id = 1", "[2:5]={1,2,3,4}|[2:5]={4,1,2,3}|[2:6]={1,2,3,8,9}|[2:4]={1,2,3}"),
        ("SELECT NULL::int || a, 0 || (4 || a), (4 || a)[2], 4 || '{}'::int[] FROM la WHERE id = 1", "[2:5]={NULL,1,2,3}|[2:6]={0,4,1,2,3}|4|{4}"),
        ("SELECT array_append(a, 9), array_prepend(9, a), array_remove(a, 2), array_replace(a, 2, 5), trim_array(a, 1) FROM la WHERE id = 1", "[2:5]={1,2,3,9}|[2:5]={9,1,2,3}|[2:3]={1,3}|[2:4]={1,5,3}|{1,2}"),
        ("SELECT array_reverse(a), array_sort(a, true), a::text, a::text[], a::text::int[], array_to_string(a, ',') FROM la WHERE id = 1", "[2:4]={3,2,1}|[2:4]={3,2,1}|[2:4]={1,2,3}|[2:4]={1,2,3}|[2:4]={1,2,3}|1,2,3"),
        ("SELECT x.a = y.a, x.a > y.a, x.a @> y.a FROM la x, la y WHERE x.id = 1 AND y.id = 2", "f|t|t"),
        ("SELECT a, count(*) FROM la WHERE a IS NOT NULL GROUP BY a ORDER BY a", "{1,2,3}|1 / [2:4]={1,2,3}|1"),
        ("SELECT id, unnest(m) FROM la WHERE id = 2 ORDER BY 2", "2|1 / 2|2 / 2|3 / 2|4"),
        ("SELECT unnest(a), generate_subscripts(a, 1) FROM la WHERE id = 1", "1|2 / 2|3 / 3|4"),
        ("SELECT * FROM generate_subscripts('[2:4]={1,2,3}'::int[], 1)", "2 / 3 / 4"),
        ("SELECT * FROM generate_subscripts('[2:4]={1,2,3}'::int[], 1, true)", "4 / 3 / 2"),
        ("SELECT array_agg(a ORDER BY id) FROM la WHERE id = 1", "[1:1][2:4]={{1,2,3}}"),
        ("SELECT array_fill(7, ARRAY[2], ARRAY[3]), array_fill(7, ARRAY[2, 2]), array_fill(NULL::int, ARRAY[1])", "[3:4]={7,7}|{{7,7},{7,7}}|{NULL}"),
        ("SELECT '[3]={1,2,3}'::int[], '[-1:0]={1,2}'::int[], to_json('[2:3]={1,2}'::int[])", "{1,2,3}|[-1:0]={1,2}|[1,2]"),
        ("SELECT '[1:2]={1,2,3}'::int[]", "!22P02 malformed array literal: \"[1:2]={1,2,3}\""),
    ])
    .await;
}

const LISTED: &[&str] = &["CREATE TABLE q (id int, a int[] DEFAULT '{9,9}', m int[], t text[], j jsonb){u}"];

/// The elements of an array named in an `INSERT`'s list make it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_insert_lists_elements_of_arrays() {
    once_in(&storages(), LISTED, &[
        ("INSERT INTO q (id, a[1], a[2]) VALUES (2, 5, 6), (3, 7, '8') RETURNING id, a", "2|{5,6} / 3|{7,8}"),
        ("INSERT INTO q (id, a[1:2]) VALUES (4, '{5,6}') RETURNING a", "{5,6}"),
        ("INSERT INTO q (id, a[3]) VALUES (5, 9) RETURNING a", "[3:3]={9}"),
        ("INSERT INTO q (id, a[1]) SELECT 9, 4 RETURNING a", "{4}"),
        ("INSERT INTO q (a[2], id, a[1]) SELECT id, id + 10, a[1] FROM q WHERE id = 3 RETURNING id, a", "13|{7,3}"),
        ("INSERT INTO q (id, a[1]) VALUES (6, NULL), (7, 1 + 3) RETURNING a", "{NULL} / {4}"),
        ("INSERT INTO q (id, m[1][2], t[2]) VALUES (8, 1, 'x') RETURNING m, t", "[1:1][2:2]={{1}}|[2:2]={x}"),
        ("INSERT INTO q (id, j['a'], j['b'][1]) VALUES (9, '1', '\"x\"') RETURNING j", r#"{"a": 1, "b": [null, "x"]}"#),
        ("SELECT count(*) FROM q", "10"),
        ("INSERT INTO q (id, a[1], a) VALUES (2, 5, '{6}')", "!42701 column \"a\" specified more than once"),
        ("INSERT INTO q (id, a[1]) VALUES (2, 'q'::text)", "!42804 subscripted assignment to \"a\" requires type integer but expression is of type text"),
        ("INSERT INTO q (id, a[1]) SELECT id, id::text FROM q", "!42804 subscripted assignment to \"a\" requires type integer but expression is of type text"),
        ("INSERT INTO q (id, a[1]) VALUES (2, DEFAULT)", "!0A000 cannot set an array element to DEFAULT"),
        ("INSERT INTO q (id, a[1], a[2]) VALUES (2, 4)", "!42601 INSERT has more target columns than expressions"),
        ("INSERT INTO q (id, id[1]) VALUES (2, 4)", "!42701 column \"id\" specified more than once"),
        ("SELECT count(*) FROM q", "10"),
    ])
    .await;
}

const WIDENED: &[&str] = &[
    "CREATE TABLE q (id int, a int[], m int[], t text[]){u}",
    "INSERT INTO q VALUES (1, '{1}', '{{1,2},{3,4}}', '{x}')",
];

/// An element assigned past either end widens the array, and a slice of
/// several dimensions is assigned in its places. (A table kept by columns
/// alone takes no `UPDATE`.)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_update_assigns_where_an_array_does_not_reach() {
    let mut kinds = storages();
    kinds.retain(|u| !u.contains("column_only"));
    once_in(&kinds, WIDENED, &[
        ("UPDATE q SET a[2] = 6, a[3] = 7 RETURNING a", "{1,6,7}"),
        ("UPDATE q SET a[-1] = 5 RETURNING a", "[-1:3]={5,NULL,1,6,7}"),
        ("UPDATE q SET a[4:5] = '{8,9}' RETURNING a", "[-1:5]={5,NULL,1,6,7,8,9}"),
        ("UPDATE q SET a = NULL RETURNING a", "NULL"),
        ("UPDATE q SET a[3:4] = '{5,6,7}' RETURNING a", "[3:4]={5,6}"),
        ("UPDATE q SET a[1:2] = '{1,2}' RETURNING a", "{1,2,5,6}"),
        ("UPDATE q SET m[1:1][1:2] = '{8,9}' RETURNING m", "{{8,9},{3,4}}"),
        ("UPDATE q SET m[2:2] = '{{6,7}}' RETURNING m", "{{8,9},{6,7}}"),
        ("UPDATE q SET m[1:2][2:2] = '{0,1}' RETURNING m", "{{8,0},{6,1}}"),
        ("UPDATE q SET m[1:2][2] = '{1,2,3,4}' RETURNING m", "{{1,2},{3,4}}"),
        ("UPDATE q SET m[3][1] = 2", "!2202E array subscript out of range"),
        ("UPDATE q SET m[1] = 2", "!2202E wrong number of array subscripts"),
        ("UPDATE q SET m[2:3][1:2] = '{1,2,3,4}'", "!2202E array subscript out of range"),
        ("UPDATE q SET a[1] = 'q'::text", "!42804 subscripted assignment to \"a\" requires type integer but expression is of type text"),
        ("UPDATE q SET a[1:2] = '{1,2}'::text[]", "!42804 subscripted assignment to \"a\" requires type integer[] but expression is of type text[]"),
        ("UPDATE q SET t[1] = 5 RETURNING t", "{5}"),
    ])
    .await;
}

const DIAGNOSED: &[&str] = &[
    "CREATE TABLE gt (id int PRIMARY KEY, c varchar(3), n int CONSTRAINT pos CHECK (n > 0), nn int NOT NULL DEFAULT 1)",
    "CREATE TABLE gc (id int PRIMARY KEY, g int CONSTRAINT gfk REFERENCES gt (id))",
    "CREATE DOMAIN gd AS int CONSTRAINT small CHECK (VALUE < 10)",
    "INSERT INTO gt VALUES (1, 'a', 1)",
    "CREATE FUNCTION told(q text) RETURNS text LANGUAGE plpgsql AS $$ DECLARE a text; b text; c text; d text; e text; f text; g text; BEGIN EXECUTE q; RETURN 'none'; EXCEPTION WHEN others THEN GET STACKED DIAGNOSTICS a = CONSTRAINT_NAME, b = TABLE_NAME, c = SCHEMA_NAME, d = COLUMN_NAME, e = PG_DATATYPE_NAME, f = RETURNED_SQLSTATE, g = MESSAGE_TEXT; RETURN concat_ws('|', a, b, d, e, f, g, c <> ''); END $$",
    "CREATE FUNCTION own() RETURNS boolean LANGUAGE plpgsql AS $$ DECLARE o oid; BEGIN GET DIAGNOSTICS o = PG_ROUTINE_OID; RETURN o::text = ('own'::regproc::oid)::text; END $$",
    "CREATE FUNCTION outside() RETURNS text LANGUAGE plpgsql AS $$ DECLARE a text; BEGIN GET STACKED DIAGNOSTICS a = MESSAGE_TEXT; RETURN a; END $$",
    "CREATE FUNCTION detail() RETURNS text LANGUAGE plpgsql AS $$ DECLARE a text; BEGIN INSERT INTO gc VALUES (1, 7); RETURN ''; EXCEPTION WHEN others THEN GET STACKED DIAGNOSTICS a = PG_EXCEPTION_DETAIL; RETURN a; END $$",
    "CREATE FUNCTION keyed(q text) RETURNS text LANGUAGE plpgsql AS $$ DECLARE a text; BEGIN EXECUTE q; RETURN ''; EXCEPTION WHEN others THEN GET STACKED DIAGNOSTICS a = PG_EXCEPTION_DETAIL; RETURN a; END $$",
    "CREATE FUNCTION errm(q text) RETURNS text LANGUAGE plpgsql AS $$ BEGIN EXECUTE q; RETURN ''; EXCEPTION WHEN others THEN RETURN SQLSTATE || ' ' || SQLERRM; END $$",
    "CREATE TABLE gf (id int REFERENCES gt (id))",
    "CREATE FUNCTION said() RETURNS int LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'division by zero'; END $$",
];

/// What a handler asks of its error: the names it holds, empty where it has
/// none.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_handler_reads_what_its_error_names() {
    once_in(&[""], DIAGNOSED, &[
        ("SELECT told('INSERT INTO gt VALUES (1)')", "gt_pkey|gt|||23505|duplicate key value violates unique constraint \"gt_pkey\"|t"),
        ("SELECT told('INSERT INTO gt VALUES (2, ''a'', -1)')", "pos|gt|||23514|new row for relation \"gt\" violates check constraint \"pos\"|t"),
        ("SELECT told('INSERT INTO gt VALUES (2, ''a'', 1, NULL)')", "|gt|nn||23502|null value in column \"nn\" of relation \"gt\" violates not-null constraint|t"),
        ("SELECT told('INSERT INTO gc VALUES (1, 7)')", "gfk|gc|||23503|insert or update on table \"gc\" violates foreign key constraint \"gfk\"|t"),
        ("SELECT told('SELECT 11::gd')", "small|||gd|23514|value for domain gd violates check constraint \"small\"|t"),
        ("SELECT told('SELECT 1/0')", "||||22012|division by zero|f"),
        ("SELECT detail()", "Key (g)=(7) is not present in table \"gt\"."),
        ("SELECT own()", "t"),
        ("SELECT outside()", "!0Z002 GET STACKED DIAGNOSTICS cannot be used outside an exception handler"),
        ("CREATE FUNCTION w() RETURNS text LANGUAGE plpgsql AS $$ DECLARE a text; BEGIN GET DIAGNOSTICS a = TABLE_NAME; RETURN a; END $$", "!42601 diagnostics item TABLE_NAME is not allowed in GET CURRENT DIAGNOSTICS"),
        ("CREATE FUNCTION w() RETURNS text LANGUAGE plpgsql AS $$ DECLARE a text; BEGIN GET STACKED DIAGNOSTICS a = ROW_COUNT; RETURN a; END $$", "!42601 diagnostics item ROW_COUNT is not allowed in GET STACKED DIAGNOSTICS"),
        ("CREATE FUNCTION w() RETURNS text LANGUAGE plpgsql AS $$ DECLARE a text; BEGIN GET DIAGNOSTICS a = NOPE; RETURN a; END $$", "!42601 unrecognized GET DIAGNOSTICS item at or near \"NOPE\""),
        ("CREATE TABLE gk (id int, \"B\" text, f boolean, d date, by bytea, n numeric(6,2))", ""),
        ("CREATE UNIQUE INDEX gk_all ON gk (id, \"B\", f, d, by, n)", ""),
        ("CREATE UNIQUE INDEX gk_low ON gk (lower(\"B\"))", ""),
        ("INSERT INTO gk VALUES (1, 'it''s', true, '2024-01-02', '\\x01', 1.5)", ""),
        ("SELECT keyed('INSERT INTO gk VALUES (1, ''it''''s'', true, ''2024-01-02'', ''\\x01'', 1.5)')", "Key (id, \"B\", f, d, by, n)=(1, it's, t, 2024-01-02, \\x01, 1.50) already exists."),
        ("SELECT keyed('INSERT INTO gk (id, \"B\") VALUES (2, ''IT''''S'')')", "Key (lower(\"B\"))=(it's) already exists."),
        ("SELECT keyed('INSERT INTO gt VALUES (5), (5)')", "Key (id)=(5) already exists."),
        ("SELECT keyed('WITH w AS (INSERT INTO gt VALUES (1) RETURNING id) SELECT * FROM w')", "Key (id)=(1) already exists."),
        ("INSERT INTO gt VALUES (1)", "!23505 duplicate key value violates unique constraint \"gt_pkey\""),
        ("SELECT errm('INSERT INTO gt VALUES (1)')", "23505 duplicate key value violates unique constraint \"gt_pkey\""),
        ("SELECT errm('INSERT INTO gf VALUES (9)')", "23503 insert or update on table \"gf\" violates foreign key constraint \"gf_id_fkey\""),
        ("SELECT said()", "!P0001 division by zero"),
    ])
    .await;
}

const RETURNED: &[&str] = &[
    "CREATE TABLE rr (a int, b text, v varchar(5)){u}",
    "INSERT INTO rr VALUES (1, 'x', 'p'), (2, 'y', 'q')",
    "CREATE FUNCTION wide() RETURNS SETOF int LANGUAGE plpgsql AS $$ BEGIN RETURN QUERY SELECT a::bigint FROM rr; END $$",
    "CREATE FUNCTION narrow() RETURNS SETOF bigint LANGUAGE plpgsql AS $$ BEGIN RETURN QUERY SELECT a FROM rr; END $$",
    "CREATE FUNCTION as_text() RETURNS SETOF text LANGUAGE plpgsql AS $$ BEGIN RETURN QUERY SELECT a FROM rr; END $$",
    "CREATE FUNCTION constant() RETURNS SETOF int LANGUAGE plpgsql AS $$ BEGIN RETURN QUERY SELECT 1; RETURN QUERY VALUES (2), (3); END $$",
    "CREATE FUNCTION nothing() RETURNS SETOF int LANGUAGE plpgsql AS $$ BEGIN RETURN QUERY SELECT NULL; END $$",
    "CREATE FUNCTION scaled() RETURNS SETOF numeric(5,1) LANGUAGE plpgsql AS $$ BEGIN RETURN QUERY SELECT 1.25; END $$",
    "CREATE FUNCTION scaled_table(n numeric(5,1), v varchar(2)) RETURNS TABLE (a numeric(5,1), b varchar(2)) LANGUAGE sql AS $$ SELECT n, v $$",
    "CREATE FUNCTION scaled_value(n numeric(5,1)) RETURNS numeric(5,1) LANGUAGE plpgsql AS $$ BEGIN RETURN n; END $$",
    "CREATE FUNCTION computed() RETURNS SETOF int LANGUAGE plpgsql AS $$ BEGIN RETURN QUERY EXECUTE 'SELECT 1.5'; END $$",
    "CREATE FUNCTION tabled() RETURNS TABLE (x int, y varchar(5)) LANGUAGE plpgsql AS $$ BEGIN RETURN QUERY SELECT a, v FROM rr; END $$",
    "CREATE FUNCTION beside() RETURNS TABLE (x int, m int, l int[], n bigint) LANGUAGE plpgsql AS $$ BEGIN RETURN QUERY SELECT a, (SELECT max(a) FROM rr), ARRAY[1, 2], (SELECT count(*) FROM rr) FROM rr; END $$",
    "CREATE FUNCTION of_a_variable(k int, d date) RETURNS TABLE (x int, y date) LANGUAGE plpgsql AS $$ BEGIN RETURN QUERY SELECT k + 1, d; RETURN QUERY SELECT a, d + 1 FROM rr WHERE a = k; END $$",
    "CREATE FUNCTION too_short() RETURNS SETOF bigint LANGUAGE plpgsql AS $$ BEGIN RETURN QUERY SELECT 1 FROM rr; END $$",
    "CREATE FUNCTION long_enough() RETURNS SETOF bigint LANGUAGE plpgsql AS $$ BEGIN RETURN QUERY SELECT count(*) FROM rr WHERE a IN (1, 2); RETURN QUERY SELECT 5000000000; END $$",
    "CREATE FUNCTION no_date() RETURNS SETOF date LANGUAGE plpgsql AS $$ BEGIN RETURN QUERY SELECT b FROM rr; END $$",
    "CREATE FUNCTION one_row() RETURNS int LANGUAGE plpgsql AS $$ DECLARE r rr; BEGIN SELECT rr INTO r FROM rr ORDER BY a; RETURN r.a; END $$",
    "CREATE FUNCTION one_record() RETURNS text LANGUAGE plpgsql AS $$ DECLARE r record; BEGIN SELECT rr INTO r FROM rr ORDER BY a; RETURN r.rr; END $$",
    "CREATE FUNCTION in_a_loop() RETURNS text LANGUAGE plpgsql AS $$ DECLARE r record; o text := ''; BEGIN FOR r IN SELECT rr FROM rr ORDER BY a LOOP o := o || r.rr::text; END LOOP; RETURN o; END $$",
];

/// The rows of `RETURN QUERY` are of the types the function says, and a row
/// that is one value of a query is one value of the row it is put into.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_body_returns_the_types_it_says() {
    const OTHER: &str = "!42804 structure of query does not match function result type";
    answers(RETURNED, &[
        ("SELECT * FROM wide()", OTHER),
        ("SELECT * FROM narrow()", OTHER),
        ("SELECT * FROM as_text()", OTHER),
        ("SELECT * FROM constant()", "1 / 2 / 3"),
        ("SELECT * FROM nothing()", OTHER),
        ("SELECT * FROM scaled()", "1.25"),
        ("SELECT * FROM scaled_table(1.25, 'abc')", "1.25|abc"),
        ("SELECT scaled_value(1.25), scaled_value(a + 0.125) FROM rr WHERE a = 1", "1.25|1.125"),
        ("SELECT * FROM computed()", OTHER),
        ("SELECT * FROM tabled() ORDER BY x", "1|p / 2|q"),
        ("SELECT * FROM beside() ORDER BY x", "1|2|{1,2}|2 / 2|2|{1,2}|2"),
        ("SELECT * FROM of_a_variable(1, '2024-01-31')", "2|2024-01-31 / 1|2024-02-01"),
        ("SELECT * FROM no_date()", OTHER),
        ("SELECT * FROM too_short()", OTHER),
        ("SELECT * FROM long_enough()", "2 / 5000000000"),
        ("SELECT one_row()", "!22P02 invalid input syntax for type integer: \"(1,x,p)\""),
        ("SELECT one_record()", "(1,x,p)"),
        ("SELECT in_a_loop()", "(1,x,p)(2,y,q)"),
    ])
    .await;
}

/// A body that returns rows where its function returns none is refused where
/// it is written.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_function_of_no_set_returns_no_rows() {
    once_in(&[""], &["CREATE TABLE unused (a int)"], &[
        ("CREATE FUNCTION f() RETURNS int LANGUAGE plpgsql AS $$ BEGIN RETURN NEXT 1; END $$", "!42804 cannot use RETURN NEXT in a non-SETOF function"),
        ("CREATE FUNCTION f() RETURNS int LANGUAGE plpgsql AS $$ BEGIN IF false THEN RETURN QUERY SELECT 1; END IF; RETURN 1; END $$", "!42804 cannot use RETURN QUERY in a non-SETOF function"),
        ("SET check_function_bodies = off", ""),
        ("CREATE FUNCTION f() RETURNS int LANGUAGE plpgsql AS $$ BEGIN RETURN NEXT 1; END $$", ""),
        ("SELECT f()", "!42804 cannot use RETURN NEXT in a non-SETOF function"),
    ])
    .await;
}

/// A set-returning function of the engine's in a select list, with other items and other sets beside it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_set_is_made_in_the_select_list() {
    answers(SETS, &[
        ("SELECT generate_series(1,2), generate_series(1,3)", "1|1 / 2|2 / NULL|3"),
        (
            "SELECT id, generate_series(1,n) * 2 AS d, generate_series(1,2) FROM st ORDER BY 1,3",
            "1|2|1 / 1|4|2 / 2|NULL|1 / 2|NULL|2 / 3|2|1 / 3|NULL|2",
        ),
        ("SELECT unnest(ARRAY[1,2]) + 1", "2 / 3"),
        ("SELECT id, jsonb_object_keys(j) FROM st ORDER BY 1,2", "1|k / 1|m"),
        ("SELECT id, jsonb_each(j) FROM st ORDER BY 1,2", "1|(k,1) / 1|(m,2)"),
        ("SELECT id, (jsonb_each(j)).key FROM st ORDER BY 1,2", "1|k / 1|m"),
        ("SELECT id, (jsonb_each_text(j)).* FROM st ORDER BY 1,2", "1|k|1 / 1|m|2"),
        ("SELECT id, string_to_table(s, ',') FROM st ORDER BY 1,2", "1|a / 1|b / 2|c"),
        ("SELECT count(*), generate_series(1,2) FROM st", "3|1 / 3|2"),
        (
            "SELECT id, count(*), generate_series(1,2) FROM st GROUP BY id ORDER BY 1,3",
            "1|1|1 / 1|1|2 / 2|1|1 / 2|1|2 / 3|1|1 / 3|1|2",
        ),
        ("SELECT generate_series(1, count(*)) FROM st", "1 / 2 / 3"),
        ("SELECT DISTINCT generate_series(1,2) FROM st ORDER BY 1", "1 / 2"),
        ("SELECT generate_series(1,5) LIMIT 2", "1 / 2"),
        ("SELECT abs(generate_series(-2,0))", "2 / 1 / 0"),
        ("SELECT '2024-01-01'::date + generate_series(0,2) AS d", "2024-01-01 / 2024-01-02 / 2024-01-03"),
        ("SELECT generate_series(1,2) FROM st WHERE id = 1 ORDER BY generate_series(1,2) DESC", "2 / 1"),
        (
            "SELECT id, row_number() OVER (ORDER BY id), generate_series(1,2) FROM st WHERE id < 3 ORDER BY 1,3",
            "1|1|1 / 1|1|2 / 2|2|1 / 2|2|2",
        ),
        ("SELECT CASE WHEN true THEN generate_series(1,2) END", "!0A000 set-returning functions are not allowed in CASE"),
        ("SELECT sum(generate_series(1,2))", "!0A000 aggregate function calls cannot contain set-returning function calls"),
        ("SELECT (jsonb_each(j)).nokey FROM st", "!42703 could not identify column \"nokey\" in record data type"),
    ])
    .await;
}

/// The same of functions a client made.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_function_of_the_database_gives_its_set_in_the_select_list() {
    answers(SETS, &[
        ("SELECT sqs(1)", "x / y"),
        ("SELECT id, sqs(id) FROM st ORDER BY 1,2", "1|x / 1|y / 3|z"),
        ("SELECT id, upper(sqs(id)) AS u FROM st ORDER BY 1,2", "1|X / 1|Y / 3|Z"),
        ("SELECT sqt(1)", "(1,x) / (2,y)"),
        ("SELECT id, sqt(id) FROM st ORDER BY 1,2", "1|(1,x) / 1|(2,y) / 3|(3,z)"),
        ("SELECT (sqt(1)).q", "x / y"),
        ("SELECT (sqt(1)).*", "1|x / 2|y"),
        ("SELECT id, (SELECT sqs(id) LIMIT 1) FROM st ORDER BY 1", "1|x / 2|NULL / 3|z"),
        ("SELECT rec(1)", "(1,x) / (2,y)"),
        ("SELECT count(*) FROM (SELECT sqs(id) FROM st) q", "3"),
        ("SELECT sqs(1), sqt(1) IS NULL", "x|f / y|f"),
        // A row that is not there is NULL, and not a row of NULLs.
        ("SELECT pls(3), sqt(1)", "10|(1,x) / 20|(2,y) / 30|NULL"),
        ("SELECT pls(3), sqt(1) IS NULL AS n", "10|f / 20|f / 30|t"),
        ("SELECT f.a, f.b FROM sqt(1) AS f(a, b) WHERE f.a > 1", "2|y"),
        ("SELECT a, q FROM sqt(1) f(a) ORDER BY a DESC", "2|y / 1|x"),
        ("SELECT sqr(1)", "(1,1,x) / (2,1,y)"),
        ("SELECT (sqr(1)).v", "x / y"),
        ("SELECT id, sqr(id) FROM st ORDER BY 1,2", "1|(1,1,x) / 1|(2,1,y) / 3|(3,3,z)"),
        ("SELECT f.a, f.v FROM sqr(1) AS f(a)", "1|x / 2|y"),
        ("SELECT f.a FROM (SELECT * FROM su) AS f(a) ORDER BY 1", "1 / 2 / 3"),
        ("SELECT ROW(f.a, f.v) FROM su AS f(a) ORDER BY f.a", "(1,x) / (2,y) / (3,z)"),
        ("SELECT f.c FROM st, sqr(st.id) AS f(a, b, c) ORDER BY 1", "x / y / z"),
        ("SELECT pls(3)", "10 / 20 / 30"),
        ("SELECT id, pls(n) FROM st ORDER BY 1,2", "1|10 / 1|20 / 3|10"),
        ("SELECT id, plt(id) FROM st ORDER BY 1,2", "1|(1,x) / 1|(2,y) / 3|(3,z)"),
        ("SELECT id, (plt(id)).* FROM st ORDER BY 1,2", "1|1|x / 1|2|y / 3|3|z"),
        ("SELECT plr(1)", "(1,1,x) / (2,1,y)"),
        ("SELECT (plr(1)).v", "x / y"),
        ("SELECT sqs(1), pls(3)", "x|10 / y|20 / NULL|30"),
    ])
    .await;
}

/// A PL/pgSQL function in a FROM list whose arguments are columns.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_body_is_run_for_each_row_beside_it() {
    answers(SETS, &[
        ("SELECT st.id, f.* FROM st, pls(st.n) f ORDER BY 1,2", "1|10 / 1|20 / 3|10"),
        ("SELECT id, f FROM st, pls(n) f WHERE id < 3 AND f > 10", "1|20"),
        ("SELECT st.id, f.* FROM st CROSS JOIN LATERAL plt(st.id) f ORDER BY 1,2", "1|1|x / 1|2|y / 3|3|z"),
        ("SELECT st.id, f.q FROM st LEFT JOIN LATERAL plt(st.id) f ON true ORDER BY 1,2", "1|x / 1|y / 2|NULL / 3|z"),
        (
            "SELECT st.id, f.* FROM st LEFT JOIN plt(st.id) AS f(aa, bb) ON true ORDER BY 1,2",
            "1|1|x / 1|2|y / 2|NULL|NULL / 3|3|z",
        ),
        ("WITH w AS (SELECT id AS k FROM st WHERE id > 1) SELECT k, v FROM w, plr(w.k) ORDER BY 1", "3|z"),
        ("SELECT a.id, b, c FROM st a, pls(a.n) b, pls(a.id) c WHERE a.id = 1 ORDER BY 1,2,3", "1|10|10 / 1|20|10"),
        ("SELECT max(f) FROM st, pls(st.n) f", "20"),
        (
            "INSERT INTO su SELECT st.id + 10, f, 'n' FROM st, pls(st.n) f WHERE st.id = 1 RETURNING *",
            "11|10|n / 11|20|n",
        ),
        ("SELECT st.id, f.b FROM st, recp(st.id) AS f(a int, b text) ORDER BY 1,2", "1|x / 1|y / 3|z"),
        ("SELECT DISTINCT f.* FROM st, pls(st.n) f ORDER BY 1", "10 / 20"),
        ("SELECT f.*, st.id FROM st, plr(st.id) f WHERE f.v = 'z'", "3|3|z|3"),
        ("SELECT s.id, f.*, g.* FROM st s, plt(s.id) f, pls(s.n) g ORDER BY 1,2,3,4", "1|1|x|10 / 1|1|x|20 / 1|2|y|10 / 1|2|y|20 / 3|3|z|10"),
        // Run for the values the join gives, and for no other row of `b`.
        (
            "SELECT a.id, b.id, f.q FROM st a LEFT JOIN st b ON b.id = a.id + 1 LEFT JOIN LATERAL plt(b.id) f ON true ORDER BY 1,2,3",
            "1|2|NULL / 2|3|z / 3|NULL|NULL",
        ),
    ])
    .await;
}

/// The column of a function that returns single values has the name the call
/// goes by. It had its query's: `g` was a row, `(x)`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_value_a_function_returns_goes_by_its_alias() {
    answers(SETS, &[
        ("SELECT g FROM sqs(1) g", "x / y"),
        ("SELECT g.g, 1 FROM sqs(1) AS g", "x|1 / y|1"),
        ("SELECT sqs FROM sqs(1)", "x / y"),
        // The function's query reads a column called as its call is.
        ("SELECT id FROM backward(1) id", "y / x"),
        ("SELECT v FROM backward(1) v", "y / x"),
        ("SELECT u FROM renamed(1) u", "Y / X"),
        ("SELECT g, h FROM sqs(1) g, sqs(3) h", "x|z / y|z"),
        ("SELECT st.id, g FROM st, sqs(st.id) g ORDER BY 1, 2", "1|x / 1|y / 3|z"),
        ("SELECT upper(g) FROM sqs(1) g WHERE g > 'x'", "Y"),
        ("SELECT g.a FROM sqs(1) AS g(a)", "x / y"),
    ])
    .await;
}

/// `RETURNS SETOF record` and the list after the call.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_record_has_the_columns_its_definition_list_says() {
    answers(SETS, &[
        ("SELECT * FROM rec(1) AS r(a int, b text)", "1|x / 2|y"),
        ("SELECT r.b FROM recp(1) AS r(a int, b text)", "x / y"),
        ("SELECT * FROM recp(1) AS (a int, b text)", "1|x / 2|y"),
        ("SELECT rec.b FROM rec(1) AS (a int, b text)", "x / y"),
        ("SELECT * FROM rec1() AS r(a int, b text)", "1|a"),
        ("SELECT st.id, r.* FROM st, rec(st.id) AS r(a int, b text) ORDER BY 1,2", "1|1|x / 1|2|y / 3|3|z"),
        ("SELECT * FROM rec(1) AS r(a bigint, b varchar(5))", "1|x / 2|y"),
        ("SELECT * FROM rec(1)", "!42601 a column definition list is required for functions returning \"record\""),
        ("SELECT * FROM recp(1) r", "!42601 a column definition list is required for functions returning \"record\""),
        ("SELECT * FROM rec(1) AS r(a int)", "!42P13 return type mismatch in function declared to return record"),
        ("SELECT * FROM rec(1) AS r(a int, b int)", "!42P13 return type mismatch in function declared to return record"),
        ("SELECT * FROM recp(1) AS r(a int, b int)", "!42804 structure of query does not match function result type"),
        ("SELECT * FROM recp(1) AS r(a int)", "!42804 structure of query does not match function result type"),
        (
            "SELECT * FROM sqs(1) AS r(a text)",
            "!42601 a column definition list is only allowed for functions returning \"record\"",
        ),
        (
            "SELECT * FROM pls(1) AS r(a int, b text)",
            "!42601 a column definition list is only allowed for functions returning \"record\"",
        ),
    ])
    .await;
}

const SETS: &[&str] = &[
    "CREATE TABLE st (id int, n int, a int[], j jsonb, s text){u}",
    "INSERT INTO st VALUES (1, 2, '{5,6}', '{\"k\":1,\"m\":2}', 'a,b'), (2, 0, '{}', '{}', 'c'), (3, 1, NULL, NULL, NULL)",
    "CREATE TABLE su (id int, st_id int, v text){u}",
    "INSERT INTO su VALUES (1, 1, 'x'), (2, 1, 'y'), (3, 3, 'z')",
    "CREATE FUNCTION sqs(k int) RETURNS SETOF text LANGUAGE sql AS $$ SELECT v FROM su WHERE st_id = k ORDER BY id $$",
    "CREATE FUNCTION backward(k int) RETURNS SETOF text LANGUAGE sql AS $$ SELECT v FROM su WHERE st_id = k ORDER BY st_id - id $$",
    "CREATE FUNCTION renamed(k int) RETURNS SETOF text LANGUAGE sql AS $$ SELECT upper(v) AS w FROM su WHERE st_id = k ORDER BY w DESC $$",
    "CREATE FUNCTION sqt(k int) RETURNS TABLE (p int, q text) LANGUAGE sql AS $$ SELECT id, v FROM su WHERE st_id = k ORDER BY id $$",
    "CREATE FUNCTION sqr(k int) RETURNS SETOF su LANGUAGE sql AS $$ SELECT * FROM su WHERE st_id = k ORDER BY id $$",
    "CREATE FUNCTION pls(k int) RETURNS SETOF int LANGUAGE plpgsql AS $$ BEGIN FOR i IN 1..k LOOP RETURN NEXT i * 10; END LOOP; RETURN; END $$",
    "CREATE FUNCTION plt(k int) RETURNS TABLE (p int, q text) LANGUAGE plpgsql AS $$ BEGIN RETURN QUERY SELECT id, v FROM su WHERE st_id = k ORDER BY id; END $$",
    "CREATE FUNCTION plr(k int) RETURNS SETOF su LANGUAGE plpgsql AS $$ BEGIN RETURN QUERY SELECT * FROM su WHERE st_id = k ORDER BY id; END $$",
    "CREATE FUNCTION rec(k int) RETURNS SETOF record LANGUAGE sql AS $$ SELECT id, v FROM su WHERE st_id = k ORDER BY id $$",
    "CREATE FUNCTION recp(k int) RETURNS SETOF record LANGUAGE plpgsql AS $$ BEGIN RETURN QUERY SELECT id, v FROM su WHERE st_id = k ORDER BY id; END $$",
    "CREATE FUNCTION rec1() RETURNS record LANGUAGE sql AS $$ SELECT 1, 'a'::text $$",
    "CREATE FUNCTION plscalar(k int) RETURNS int LANGUAGE plpgsql AS $$ DECLARE x int; BEGIN SELECT count(*) INTO x FROM su WHERE st_id = k; RETURN x; END $$",
];

const WHOLE_ROWS: &[&str] = &[
    "CREATE TABLE wt (a int, b text){u}",
    "INSERT INTO wt VALUES (1, 'x'), (2, NULL)",
    "CREATE VIEW wv AS SELECT a FROM wt",
    "CREATE VIEW wr AS SELECT wt FROM wt",
];

/// The row of a table or a view has a type of its own, which the catalogues
/// list; what only looks like one is a record.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_tables_whole_row_is_described_with_the_tables_type() {
    let of = |name: &str| i32::try_from(crate::core::rql::user_types::oid_of(name)).unwrap();
    let (wt, wv) = (of("wt"), of("wv"));
    for using in storages() {
        let db = db().await;
        let mut s = session(&db);
        for sql in WHOLE_ROWS {
            ok(&db, &mut s, &sql.replace("{u}", using)).await;
        }
        for (sql, want) in [
            ("SELECT wt, a FROM wt", &[wt, 23][..]),
            ("SELECT x, x::text FROM wt AS x", &[wt, 25]),
            ("SELECT array_agg(wt), max(wt), count(wt) FROM wt", &[wt + 1, 2249, 20]),
            ("SELECT coalesce(wt, NULL), CASE WHEN a = 1 THEN wt END FROM wt", &[wt, wt]),
            ("SELECT s.wt FROM (SELECT wt FROM wt) s", &[wt]),
            ("SELECT wv FROM wv", &[wv]),
            ("SELECT * FROM wr", &[wt]),
            ("INSERT INTO wt VALUES (3, 'z') RETURNING wt", &[wt]),
            ("SELECT x FROM (SELECT a FROM wt) x", &[2249]),
            ("WITH c AS (SELECT a FROM wt) SELECT c FROM c", &[2249]),
            ("SELECT ROW(a, b), array_agg(ROW(a, b)) FROM wt GROUP BY a, b", &[2249, 2287]),
        ] {
            let (_, columns) = super::param_type_tests::described(&db, &mut s, sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
            let got: Vec<i32> = columns.unwrap_or_default().iter().map(|c| c.1).collect();
            assert_eq!(got, want, "[{using}] {sql}");
        }
    }
    answers(WHOLE_ROWS, &[
        ("SELECT wt FROM wt ORDER BY a", "(1,x) / (2,)"),
        ("SELECT * FROM wr ORDER BY 1", "(1,x) / (2,)"),
        ("SELECT array_agg(wt ORDER BY a) FROM wt", "{\"(1,x)\",\"(2,)\"}"),
        (
            "SELECT typname, typtype, typcategory, typlen, typrelid = 'wt'::regclass::oid FROM pg_type WHERE typname IN ('wt', 'wv') ORDER BY 1",
            "wt|c|C|-1|t / wv|c|C|-1|f",
        ),
        (
            "SELECT e.typname, a.typname, a.typcategory FROM pg_type e JOIN pg_type a ON a.oid = e.typarray WHERE e.typname = 'wt'",
            "wt|_wt|A",
        ),
        (
            "SELECT t.typname FROM pg_class c JOIN pg_type t ON t.oid = c.reltype WHERE c.relname IN ('wt', 'wv') ORDER BY 1",
            "wt / wv",
        ),
        ("SELECT format_type(reltype, NULL) FROM pg_class WHERE relname = 'wt'", "wt"),
    ])
    .await;
}

/// A record is no column's type, a view's neither.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_view_has_no_column_that_is_a_record() {
    once_in(&storages(), WHOLE_ROWS, &[
        ("CREATE VIEW x1 AS SELECT ROW(1, 2) AS r", "!42P16 column \"r\" has pseudo-type record"),
        ("CREATE VIEW x1 AS SELECT a, (a, b) AS r FROM wt", "!42P16 column \"r\" has pseudo-type record"),
        ("CREATE VIEW x1 AS SELECT x FROM (SELECT a FROM wt) x", "!42P16 column \"x\" has pseudo-type record"),
        ("CREATE VIEW x1 AS WITH c AS (SELECT a FROM wt) SELECT c FROM c", "!42P16 column \"c\" has pseudo-type record"),
        ("CREATE VIEW x1 AS SELECT max(wt) AS m FROM wt", "!42P16 column \"m\" has pseudo-type record"),
        ("CREATE VIEW x1 (z) AS SELECT ROW(1, 2)", "!42P16 column \"z\" has pseudo-type record"),
        ("CREATE OR REPLACE VIEW x1 AS SELECT ROW(1, 2)", "!42P16 column \"row\" has pseudo-type record"),
        ("CREATE VIEW x1 AS SELECT array_agg(ROW(a, b)) AS r FROM wt", "!42P16 column \"r\" has pseudo-type record[]"),
        ("CREATE MATERIALIZED VIEW x1 AS SELECT ROW(1, 2) AS r", "!42P16 column \"r\" has pseudo-type record"),
        ("CREATE VIEW x2 AS SELECT array_agg(wt ORDER BY a) AS x, count(wt) FROM wt", ""),
        ("SELECT * FROM x2", "{\"(1,x)\",\"(2,)\"}|2"),
        ("CREATE VIEW x3 AS SELECT wv FROM wv", ""),
        ("SELECT * FROM x3 ORDER BY 1", "(1) / (2)"),
        ("CREATE VIEW x4 AS SELECT ROW(1, 2) = ROW(1, 2) AS same, (ROW(1, 2)).f1", ""),
        ("SELECT * FROM x4", "t|1"),
    ])
    .await;
}
