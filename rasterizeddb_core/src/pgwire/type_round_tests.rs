//! Enum types, domains, `bit`, `char(n)`, documents in arrays and booleans:
//! what a value's type makes of it in a comparison, an order, a set operation
//! or a description. Every answer is PostgreSQL 18's; a row's values are
//! joined by `|`, the rows by ` / `, and an error is `!` and its code and
//! message.

use super::feature_round_tests::{Rows, db, ok, q};
use super::owner_tests::{Session, session};
use super::untyped_param_tests::{bound, kinds};
use super::*;

fn joined(rows: &Rows) -> String {
    let row = |r: &Vec<Option<String>>| r.iter().map(|v| v.as_deref().unwrap_or("NULL")).collect::<Vec<_>>().join("|");
    rows.iter().map(row).collect::<Vec<_>>().join(" / ")
}

fn said(answer: Result<Rows, String>) -> String {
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
fn storages() -> Vec<&'static str> {
    let mut out = kinds().to_vec();
    if out.len() > 1 {
        out.push(" USING column_only");
    }
    out
}

/// Runs `cases` over tables made by `setup` (`{u}` is the storage) in each of
/// `storages`, by the simple and the extended protocol. All that differ are
/// reported, not the first alone.
async fn answers_in(storages: &[&str], setup: &[&str], cases: &[(&str, &str)]) {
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

async fn answers(setup: &[&str], cases: &[(&str, &str)]) {
    answers_in(&storages(), setup, cases).await;
}

const ENUMS: &[&str] = &[
    "CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy')",
    "CREATE TABLE ta (id int, e mood, a mood[]){u}",
    "INSERT INTO ta VALUES (1, 'happy', '{happy,sad}'), (2, 'sad', '{sad,happy}'), (3, 'ok', '{ok}'), (4, NULL, NULL), (5, 'ok', '{sad}')",
];

/// An array of an enum goes by its labels' declared order.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_array_of_an_enum_goes_by_the_labels_order() {
    answers(ENUMS, &[
        ("SELECT id FROM ta ORDER BY a, id", "5 / 2 / 3 / 1 / 4"),
        ("SELECT id FROM ta ORDER BY a DESC, id", "4 / 1 / 3 / 2 / 5"),
        ("SELECT min(a), max(a) FROM ta", "{sad}|{happy,sad}"),
        ("SELECT id FROM ta WHERE a > '{ok}'", "1"),
        ("SELECT id FROM ta WHERE a > ARRAY['ok']::mood[]", "1"),
        ("SELECT id FROM ta WHERE a BETWEEN '{ok}' AND '{happy}'", "3"),
        ("SELECT id FROM ta WHERE a NOT BETWEEN '{ok}' AND '{happy}' ORDER BY id", "1 / 2 / 5"),
        ("SELECT id FROM ta WHERE 'ok' < ANY (a) ORDER BY id", "1 / 2"),
        ("SELECT id FROM ta WHERE e > ANY (a) ORDER BY id", "1 / 5"),
        ("SELECT id FROM ta WHERE a[1] < 'ok' ORDER BY id", "2 / 5"),
        ("SELECT id FROM ta WHERE a[1] < a[2]", "2"),
        ("SELECT ARRAY['ok']::mood[] < ARRAY['happy']::mood[]", "t"),
        ("SELECT '{sad}'::mood[] < '{happy}'::mood[], 'sad'::mood < ANY ('{happy}'::mood[])", "t|t"),
        ("SELECT greatest('{sad}'::mood[], '{happy}'::mood[])", "{happy}"),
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
        ("SELECT whole(B'101')", "101"),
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
