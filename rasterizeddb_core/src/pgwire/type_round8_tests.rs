//! More of what a value's type makes of it: the blanks of a `character(n)`,
//! casts of arrays, the catalogues' own types, and what is said of a type
//! that is not there. Every answer is PostgreSQL 18's, written as in
//! `type_round_tests`.

use super::type_round_tests::{answers, once_in, storages};

const PADDED: &[&str] = &[
    "CREATE TABLE ch (id int, c char(4), d char(6), v varchar(6), t text){u}",
    "INSERT INTO ch VALUES (1, 'x', 'ab', 'ab', 'ab'), (2, 'y', 'cd', 'cd', 'cd'), (3, NULL, NULL, NULL, NULL)",
    "CREATE TABLE ci (id int, c char(4), d char(6), v varchar(6), t text){u}",
    "INSERT INTO ci VALUES (1, 'x', 'x', 'x', 'x  ')",
    "CREATE VIEW cv AS SELECT id, coalesce(c, 'zz') AS q, d FROM ch",
    "CREATE VIEW cu AS SELECT c FROM ch UNION SELECT d FROM ch",
    "CREATE TABLE c2 AS SELECT t::char(6) AS v, c, 'a'::varchar(5) AS w, 1.5::numeric(6,2) AS n FROM ci",
];

/// A `character(n)` value keeps its blanks in a subquery, an array, a union in
/// FROM, a view and a WITH query, and its type in the table made of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_char_keeps_its_blanks_through_a_query() {
    answers(PADDED, &[
        ("SELECT (SELECT 'ab'::char(4))", "ab  "),
        ("SELECT (SELECT c FROM ci), (SELECT max(d) FROM ch), (SELECT v FROM ci)", "x   |cd    |x"),
        ("SELECT id, (SELECT ci.c FROM ci WHERE ci.id = ch.id) FROM ch ORDER BY id", "1|x    / 2|NULL / 3|NULL"),
        ("SELECT ARRAY['a'::char(4)], ARRAY['a'::char(4), 'b', NULL]", "{\"a   \"}|{\"a   \",b,NULL}"),
        ("SELECT ARRAY[c, d], ARRAY[c], ARRAY[ARRAY[c], ARRAY[d]] FROM ch ORDER BY id", "{\"x   \",\"ab    \"}|{\"x   \"}|{{\"x   \"},{\"ab    \"}} / {\"y   \",\"cd    \"}|{\"y   \"}|{{\"y   \"},{\"cd    \"}} / {NULL,NULL}|{NULL}|{{NULL},{NULL}}"),
        ("SELECT ARRAY[c, t], ARRAY[c]::text[] FROM ch WHERE id = 1", "{\"x   \",ab}|{x}"),
        ("SELECT ARRAY[c, 'q']::char(6)[] FROM ch ORDER BY id", "{\"x     \",\"q     \"} / {\"y     \",\"q     \"} / {NULL,\"q     \"}"),
        ("SELECT ARRAY(SELECT c FROM ch ORDER BY id), array_agg(c ORDER BY id) FROM ch", "{\"x   \",\"y   \",NULL}|{\"x   \",\"y   \",NULL}"),
        ("SELECT ARRAY[c] = ARRAY['x'::char(9)], ARRAY[c, d] = ARRAY[d, c] FROM ci", "t|t"),
        ("SELECT x FROM (SELECT c AS x FROM ch UNION SELECT d FROM ch) q ORDER BY 1", "ab     / cd     / x    / y    / NULL"),
        ("SELECT * FROM (SELECT id, c FROM ch UNION ALL SELECT id, d FROM ch) q ORDER BY id, c", "1|ab     / 1|x    / 2|cd     / 2|y    / 3|NULL / 3|NULL"),
        ("SELECT x FROM (SELECT c FROM ch UNION SELECT c FROM ci) q (x) ORDER BY 1", "x    / y    / NULL"),
        ("SELECT count(*) FROM (SELECT c FROM ci UNION SELECT d FROM ci) q", "1"),
        ("SELECT q, id FROM cv ORDER BY id", "x   |1 / y   |2 / zz|3"),
        ("SELECT * FROM cv ORDER BY id", "1|x   |ab     / 2|y   |cd     / 3|zz|NULL"),
        ("SELECT * FROM cu ORDER BY 1", "ab     / cd     / x    / y    / NULL"),
        ("SELECT count(*) FROM cv WHERE q = 'x'", "1"),
        ("WITH w AS (SELECT id, coalesce(c, 'zz') AS x FROM ch) SELECT a.x, b.x FROM w a JOIN w b ON a.id = b.id ORDER BY a.id", "x   |x    / y   |y    / zz|zz"),
        ("WITH w AS (SELECT id, coalesce(c, 'zz') AS x FROM ch) SELECT x FROM w WHERE id = (SELECT min(id) FROM w)", "x   "),
        ("SELECT *, s.x FROM (SELECT id AS k, coalesce(c, d) AS x FROM ch) s JOIN ci ON ci.id = s.k", "1|x   |1|x   |x     |x|x  |x   "),
        ("SELECT s, s.x FROM (SELECT id, coalesce(c, 'zz') AS x FROM ch) s ORDER BY id", "(1,\"x   \")|x    / (2,\"y   \")|y    / (3,zz)|zz"),
        ("SELECT id, s.x FROM (SELECT id, coalesce(c, 'zz') AS x FROM ch) s NATURAL JOIN ci", "1|x   "),
        ("SELECT pg_typeof(c), pg_typeof(v), pg_typeof(t), pg_typeof(coalesce(c, 'q')), pg_typeof('a'::char(3)) FROM ci", "character|character varying|text|character|character"),
        ("SELECT v, c, w, n, pg_typeof(v), pg_typeof(c), pg_typeof(w) FROM c2", "x     |x   |a|1.50|character|character|character varying"),
        ("SELECT attname, format_type(atttypid, atttypmod) FROM pg_attribute WHERE attrelid = 'c2'::regclass AND attnum > 0 ORDER BY attnum", "v|character(6) / c|character(4) / w|character varying(5) / n|numeric(6,2)"),
    ])
    .await;
}

const CAST_ARRAYS: &[&str] = &[
    "CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy')",
    "CREATE TABLE an (id int PRIMARY KEY, k bigint, t text, m mood, e text){u}",
    "INSERT INTO an VALUES (1, 1, '1', 'sad', 'sad'), (2, 4, '4', 'ok', 'ok'), (3, 9, 'x--y', 'happy', 'happy')",
];

/// The cast of ANY's array is made whatever the array holds: other arrays, a
/// value with two hyphens in it, one value alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn any_of_a_cast_array_compares_each_value() {
    answers(CAST_ARRAYS, &[
        ("SELECT id FROM an WHERE id = ANY (ARRAY[ARRAY[1,2],ARRAY[3,4]]::int[]) ORDER BY id", "1 / 2 / 3"),
        ("SELECT id FROM an WHERE t = ANY (ARRAY[ARRAY[1,2],ARRAY[3,4]]::text[]) ORDER BY id", "1 / 2"),
        ("SELECT id FROM an WHERE id = ANY (ARRAY[[1,2],[7,8]]::int[]) ORDER BY id", "1 / 2"),
        ("SELECT id FROM an WHERE id = ANY (ARRAY[ARRAY['1','2'],ARRAY['7','8']]::int[]) ORDER BY id", "1 / 2"),
        ("SELECT id FROM an WHERE k = ANY (ARRAY[ARRAY[id,2],ARRAY[3,4]]::bigint[]) ORDER BY id", "1 / 2"),
        ("SELECT id FROM an WHERE t = ANY (ARRAY['x--y','z']::text[]) ORDER BY id", "3"),
        ("SELECT id FROM an WHERE t = ANY (ARRAY['x--y',id::text]::varchar[]) ORDER BY id", "1 / 3"),
        ("SELECT id FROM an WHERE t <> ALL (ARRAY['x--y',id::text]::varchar[]) ORDER BY id", "2"),
        ("SELECT id FROM an WHERE t = ANY (ARRAY[1, id]::text[]) ORDER BY id", "1"),
        ("SELECT id FROM an WHERE 'nosuch' = ANY (ARRAY[e::text]::mood[])", "!22P02 invalid input value for enum mood: \"nosuch\""),
        ("SELECT id FROM an WHERE 'sad' = ANY (ARRAY[e::text]::mood[])", "1"),
        ("SELECT id FROM an WHERE m = ANY (ARRAY[e]::mood[]) ORDER BY id", "1 / 2 / 3"),
        ("SELECT id FROM an WHERE m = ANY (ARRAY[ARRAY['sad'],ARRAY['ok']]::mood[]) ORDER BY id", "1 / 2"),
        ("SELECT 'nosuch' = ANY (ARRAY[e::text]::mood[]) FROM an", "!22P02 invalid input value for enum mood: \"nosuch\""),
        ("SELECT 3 = ANY (ARRAY[ARRAY[1,2],ARRAY[3,4]]::int[]), 5 = ANY (ARRAY[ARRAY[1,2],ARRAY[3,4]]::int[])", "t|f"),
        ("SELECT ARRAY[ARRAY['1','2'],ARRAY['3','4']]::int[], ARRAY['a--b']::varchar[]", "{{1,2},{3,4}}|{a--b}"),
        ("SELECT id FROM an WHERE id = ANY (ARRAY[ARRAY[1,2],ARRAY['x','4']]::int[])", "!22P02 invalid input syntax for type integer: \"x\""),
        ("SELECT id FROM an WHERE id = ANY (ARRAY['--'::text]::int[])", "!22P02 invalid input syntax for type integer: \"--\""),
        ("SELECT id FROM an WHERE id = ANY (ARRAY[id]::int[]) ORDER BY id", "1 / 2 / 3"),
        ("SELECT a.id FROM an a JOIN an b ON a.id = ANY (ARRAY[b.id]::int[]) ORDER BY a.id", "1 / 2 / 3"),
        ("SELECT a.id, b.id FROM an a JOIN an b ON a.id = ANY (ARRAY[b.k]::int[]) ORDER BY a.id", "1|1"),
    ])
    .await;
}
