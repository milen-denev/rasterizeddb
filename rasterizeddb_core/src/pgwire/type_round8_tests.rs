//! More of what a value's type makes of it: the blanks of a `character(n)`,
//! casts of arrays, the catalogues' own types, and what is said of a type
//! that is not there. Every answer is PostgreSQL 18's, written as in
//! `type_round_tests`.

use super::feature_round_tests::{db, ok, q};
use super::owner_tests::session;
use super::type_round_tests::{answers, answers_in, once_in, storages};
use super::wire_type_tests::{binary, simple};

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
        ("WITH RECURSIVE ci AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM ci WHERE n < 2) SELECT * FROM ci JOIN (SELECT coalesce(c, 'zz') AS x FROM ch WHERE id = 3) s ON true ORDER BY n", "1|zz / 2|zz"),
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
    "CREATE TABLE an (id int, k bigint, t text, m mood, e text){u}",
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
        ("SELECT 'nosuch' = m FROM an", "!22P02 invalid input value for enum mood: \"nosuch\""),
        ("SELECT m IN ('ok', 'nosuch') FROM an", "!22P02 invalid input value for enum mood: \"nosuch\""),
        ("SELECT id, m = 'ok', m IN ('ok', 'sad') FROM an ORDER BY id", "1|f|t / 2|t|t / 3|f|f"),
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

const REG_ROWS: &[&str] = &[
    "CREATE TABLE rt (id int, b bigint){u}",
    "INSERT INTO rt VALUES (5, 5000000000), (7, -1)",
];

/// `xid`, `cid` and `xid8`, arrays of the `reg` types, and an `oid` past 32 bits.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn casts_to_the_types_of_the_catalogues() {
    answers(REG_ROWS, &[
        ("SELECT '{5}'::xid[]", "{5}"),
        ("SELECT '{5,NULL}'::cid[], '5'::xid, '5'::cid, '5'::xid8, '{7}'::xid8[]", "{5,NULL}|5|5|5|{7}"),
        ("SELECT '{rt}'::regclass[]", "{rt}"),
        ("SELECT '{rt,pg_class}'::regclass[], ARRAY['rt'::regclass], ARRAY['rt']::regclass[]", "{rt,pg_class}|{rt}|{rt}"),
        ("SELECT '{int4,text}'::regtype[], '{public}'::regnamespace[]", "{integer,text}|{public}"),
        ("SELECT '{lower(text)}'::regprocedure[], '{now}'::regproc[]", "{lower(text)}|{now}"),
        ("SELECT '{nosuch}'::regclass[]", "!42P01 relation \"nosuch\" does not exist"),
        ("SELECT '{nosuch}'::regtype[]", "!42704 type \"nosuch\" does not exist"),
        ("SELECT '{x}'::xid[]", "!22P02 invalid input syntax for type xid: \"x\""),
        ("SELECT ('{rt}'::regclass[])[1]", "rt"),
        ("SELECT count(*) FROM pg_class WHERE oid = ANY ('{rt}'::regclass[])", "1"),
        ("SELECT relname FROM pg_class WHERE oid = ANY (ARRAY['rt']::regclass[])", "rt"),
        ("SELECT ('{rt}'::regclass[])[1]::oid = 'rt'::regclass::oid", "t"),
        ("SELECT '{rt}'::regclass[]::oid[] = ARRAY['rt'::regclass::oid]", "t"),
        ("SELECT ARRAY['rt'::regclass]::oid[] = ARRAY['rt'::regclass::oid], ARRAY['rt'::regclass]::text[]", "t|{rt}"),
        ("SELECT '{23,25}'::oid[]::regtype[]", "{integer,text}"),
        ("SELECT '{0,23,4000000}'::oid[]::regtype[]", "{-,integer,4000000}"),
        ("SELECT '-'::regtype, '0'::regtype, '00'::regtype, to_regtype('0')", "-|-|-|-"),
        ("SELECT '5'::xid = '5'::xid, '{4294967295}'::xid[], '-1'::xid", "t|{4294967295}|4294967295"),
        ("SELECT b::oid FROM rt WHERE id = 5", "!22003 OID out of range"),
        ("SELECT (id + 5000000000)::oid FROM rt", "!22003 OID out of range"),
        ("SELECT (id - 8)::oid FROM rt ORDER BY id", "4294967293 / 4294967295"),
        ("SELECT CAST(b AS oid) FROM rt WHERE id = 5", "!22003 OID out of range"),
        ("SELECT (5000000000)::oid", "!22003 OID out of range"),
        ("SELECT 4294967295::oid, (4294967295 + 0)::oid, 4294967296::oid", "!22003 OID out of range"),
        ("SELECT 'public'::regnamespace", "public"),
        ("SELECT 'pg_catalog'::regnamespace::oid", "11"),
        ("SELECT 'public'::regnamespace::oid = (SELECT oid FROM pg_namespace WHERE nspname = 'public')", "t"),
        ("SELECT 'nosuch'::regnamespace", "!3F000 schema \"nosuch\" does not exist"),
        ("SELECT count(*) FROM pg_class WHERE relnamespace = 'public'::regnamespace AND relname = 'rt'", "1"),
        ("SELECT '5x'::xid", "!22P02 invalid input syntax for type xid: \"5x\""),
        ("SELECT '99999999999'::cid", "!22003 value \"99999999999\" is out of range for type cid"),
        ("SELECT 5::xid", "!42846 cannot cast type integer to xid"),
        ("SELECT 'r8t_nosuch'::regrole", "!42704 role \"r8t_nosuch\" does not exist"),
    ])
    .await;
}

/// What these are described as, and their binary form: four bytes, the oid of
/// what a `reg` type names. A row's version is read and compared as 32 bits.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_types_of_the_catalogues_are_described_and_sent_as_themselves() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE rx (id int PRIMARY KEY, b bigint)").await;
    ok(&db, &mut s, "INSERT INTO rx VALUES (1, 5000000000)").await;
    ok(&db, &mut s, "CREATE SEQUENCE rsq").await;
    ok(&db, &mut s, "CREATE TABLE ry (id serial)").await;
    let mut wrong = Vec::new();
    let table = format!("{:08x}", crate::core::rql::catalog_model::regclass_oid("rx"));
    let index = format!("{:08x}", crate::core::rql::catalog_model::index_oid("rx", "rx_pkey"));
    let of = |name: &str| format!("{:08x}", crate::core::rql::catalog_model::regclass_oid(name));
    let sequences = format!("{} {}", of("rsq"), of("ry_id_seq"));
    let array = format!("0000000100000000000008 9d0000000100000001000000 04{table}").replace(' ', "");
    for (sql, described, bytes) in [
        ("SELECT '5'::xid, '7'::cid, '9'::xid8", "xid 28, cid 29, xid8 5069", "00000005 00000007 0000000000000009".to_string()),
        ("SELECT 'rx'::regclass, 'pg_class'::regclass AS c", "regclass 2205, c 2205", format!("{table} 000004eb")),
        ("SELECT 'rx_pkey'::regclass", "regclass 2205", index),
        ("SELECT 'rsq'::regclass, 'ry_id_seq'::regclass AS o", "regclass 2205, o 2205", sequences),
        ("SELECT '{rx}'::regclass[]", "regclass 2210", array),
        ("SELECT 'public'::regnamespace", "regnamespace 4089", "00000898".to_string()),
        ("SELECT b::oid FROM rx", "ERROR", String::new()),
    ] {
        for what in [b'S', b'P'] {
            let (said, got) = binary(&db, &mut s, sql, what).await;
            let same = if described == "ERROR" { said.contains("22003") } else { said == described && got == bytes };
            if !same {
                wrong.push(format!("[{}] {sql}\n  expected {described} {bytes}\n  got      {said} {got}", what as char));
            }
        }
    }
    ok(&db, &mut s, "UPDATE rx SET b = 1").await;
    let (described, shown) = simple(&db, &mut s, "SELECT xmin FROM rx").await;
    let digits: String = shown.as_bytes().chunks(2).filter_map(|c| u8::from_str_radix(std::str::from_utf8(c).ok()?, 16).ok()).map(char::from).collect();
    if described != "xmin 28" || digits.parse::<u32>().is_err() {
        wrong.push(format!("xmin: {described} {digits}"));
    }
    for (sql, expected) in [
        (format!("SELECT id FROM rx WHERE xmin = {digits}"), "31"),
        (format!("SELECT id FROM rx WHERE xmin::text = '{digits}'"), "31"),
        (format!("SELECT id FROM rx WHERE xmin <> {digits}"), ""),
        ("SELECT a.id FROM rx a JOIN rx b ON a.xmin = b.xmin".to_string(), "31"),
    ] {
        let (_, got) = simple(&db, &mut s, &sql).await;
        if got != expected {
            wrong.push(format!("{sql}\n  expected {expected}\n  got      {got}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A subquery's value read by an expression keeps its type, whatever its
/// size: `CASE … THEN (SELECT max(b) …)` over a bigint was an integer.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_subquery_s_value_is_described_by_its_column() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE dt (id int, b bigint, s smallint)").await;
    ok(&db, &mut s, "INSERT INTO dt VALUES (1, 5, 2)").await;
    ok(&db, &mut s, "CREATE TABLE dn (b bigint)").await;
    ok(&db, &mut s, "INSERT INTO dn VALUES (-5)").await;
    let mut wrong = Vec::new();
    for (sql, described, bytes) in [
        ("SELECT CASE WHEN true THEN (SELECT max(b) FROM dt) END", "case 20", "0000000000000005"),
        ("SELECT CASE WHEN true THEN (SELECT b FROM dt) ELSE 0 END AS x", "x 20", "0000000000000005"),
        ("SELECT CASE WHEN true THEN (SELECT count(*) FROM dt) ELSE 0 END", "case 20", "0000000000000001"),
        ("SELECT CASE WHEN true THEN (SELECT s FROM dt) END", "case 21", "0002"),
        ("SELECT CASE WHEN id = 1 THEN (SELECT max(b) FROM dt) END FROM dt", "case 20", "0000000000000005"),
        ("SELECT coalesce((SELECT max(b) FROM dt), 0), greatest((SELECT max(b) FROM dt), 1)", "coalesce 20, greatest 20", "0000000000000005 0000000000000005"),
        ("SELECT (SELECT max(b) FROM dt) + 1, 7-(SELECT b FROM dn)", "?column? 20, ?column? 20", "0000000000000006 000000000000000c"),
        ("SELECT CASE WHEN true THEN (SELECT max(id) FROM dt) END", "case 23", "00000001"),
    ] {
        for what in [b'S', b'P'] {
            let got = binary(&db, &mut s, sql, what).await;
            if got != (described.to_string(), bytes.to_string()) {
                wrong.push(format!("[{}] {sql}\n  expected {described} {bytes}\n  got      {} {}", what as char, got.0, got.1));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A subquery's value written again in the GROUP BY is the same key.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_subquery_s_value_is_a_part_of_a_key() {
    answers(&["CREATE TABLE dg (id int, b bigint, s smallint){u}", "INSERT INTO dg VALUES (1, 5, 2), (1, 4, 2), (2, 5, 2)"], &[
        ("SELECT id + (SELECT max(b) FROM dg) AS x, count(*) FROM dg GROUP BY id + (SELECT max(b) FROM dg) ORDER BY 1", "6|2 / 7|1"),
        ("SELECT id + (SELECT max(s) FROM dg) AS x FROM dg GROUP BY id + (SELECT max(s) FROM dg) ORDER BY 1", "3 / 4"),
        ("SELECT b + (SELECT max(b) FROM dg) FROM dg GROUP BY id", "!42803 column \"b\" must appear in the GROUP BY clause or be used in an aggregate function"),
    ])
    .await;
}

const NAMES: &[&str] = &[
    "CREATE TABLE nt (id int, n name){u}",
];

/// What a column of the catalogues' two texts takes: as many bytes as it has room for.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_name_has_63_bytes_and_a_char_one() {
    once_in(&storages(), NAMES, &[
        ("SELECT length(repeat('x', 70)::name), 'abc'::\"char\", ''::\"char\", 'r'::\"char\" = 'r'", "63|a||t"),
        ("INSERT INTO nt VALUES (1, repeat('x', 70)) RETURNING length(n)", "63"),
        ("INSERT INTO nt VALUES (2, repeat('é', 40)) RETURNING length(n), octet_length(n::text)", "31|62"),
        ("UPDATE nt SET n = repeat('y', 80) WHERE id = 1 RETURNING length(n)", "63"),
        ("SELECT id FROM nt WHERE n = repeat('y', 63)::name", "1"),
        ("CREATE TABLE nc (id int, c \"char\", d \"char\" DEFAULT 'x')", ""),
        ("INSERT INTO nc VALUES (1, 'abc'), (2, ''), (3, NULL), (4, 'é') RETURNING id, c, d", "1|a|x / 2||x / 3|NULL|x / 4|\\303|x"),
        ("SELECT id, c, pg_typeof(c) FROM nc ORDER BY id", "1|a|\"char\" / 2||\"char\" / 3|NULL|\"char\" / 4|\\303|\"char\""),
        ("SELECT id FROM nc WHERE c = 'a'", "1"),
        ("SELECT data_type FROM information_schema.columns WHERE table_name = 'nc' ORDER BY ordinal_position", "integer / \"char\" / \"char\""),
        ("SELECT format_type(atttypid, atttypmod) FROM pg_attribute WHERE attrelid = 'nc'::regclass AND attnum > 0 ORDER BY attnum", "integer / \"char\" / \"char\""),
        ("UPDATE nc SET c = 'qq' WHERE id = 3 RETURNING c", "q"),
        ("CREATE TABLE ncp (c \"char\" PRIMARY KEY)", ""),
        ("INSERT INTO ncp VALUES ('ab')", ""),
        ("INSERT INTO ncp VALUES ('ac')", "!23505 duplicate key value violates unique constraint \"ncp_pkey\""),
        ("CREATE TABLE nca AS SELECT c, 'w'::\"char\" AS w FROM nc", ""),
        ("SELECT pg_typeof(c), pg_typeof(w), count(*) FROM nca GROUP BY 1, 2", "\"char\"|\"char\"|4"),
        ("CREATE TABLE ncn AS WITH w AS (SELECT 'w'::name AS n FROM nc) SELECT n, 5::oid AS o FROM w", ""),
        ("SELECT pg_typeof(n), pg_typeof(o), count(*) FROM ncn GROUP BY 1, 2", "name|oid|4"),
        ("CREATE TABLE nr (id int, t text)", ""),
        ("INSERT INTO nr VALUES (1, 'abc'), (2, repeat('z', 70))", ""),
        ("ALTER TABLE nr ALTER COLUMN t TYPE name", ""),
        ("SELECT id, length(t), pg_typeof(t) FROM nr ORDER BY id", "1|3|name / 2|63|name"),
    ])
    .await;
}

const MISSING_TYPES: &[&str] = &[
    "CREATE TABLE mt (id int, t text, a int[]){u}",
    "INSERT INTO mt VALUES (1, 'x', '{56,2}')",
];

/// A cast to a type there is none of names the type, or its schema, wherever it
/// is written; two strings joined are a text, which no number takes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_type_that_is_not_there_is_what_is_reported() {
    answers(MISSING_TYPES, &[
        ("SELECT id::nosuch FROM mt", "!42704 type \"nosuch\" does not exist"),
        ("SELECT id::nosuch AS x, t FROM mt", "!42704 type \"nosuch\" does not exist"),
        ("SELECT CAST(t AS nosuch) FROM mt WHERE id = 1", "!42704 type \"nosuch\" does not exist"),
        ("SELECT id::nosuch[] FROM mt", "!42704 type \"nosuch[]\" does not exist"),
        ("SELECT id::public.nosuch FROM mt", "!42704 type \"public.nosuch\" does not exist"),
        ("SELECT 'a'::pg_catalog.nosuch", "!42704 type \"pg_catalog.nosuch\" does not exist"),
        ("SELECT * FROM mt WHERE id::nosuch = 1", "!42704 type \"nosuch\" does not exist"),
        ("SELECT * FROM mt ORDER BY id::nosuch", "!42704 type \"nosuch\" does not exist"),
        ("SELECT count(*) FROM mt GROUP BY id::nosuch", "!42704 type \"nosuch\" does not exist"),
        ("UPDATE mt SET id = '1'::nosuch", "!42704 type \"nosuch\" does not exist"),
        ("INSERT INTO mt (id) VALUES (1::nosuch)", "!42704 type \"nosuch\" does not exist"),
        ("INSERT INTO mt (id) SELECT id::nosuch FROM mt", "!42704 type \"nosuch\" does not exist"),
        ("CREATE TABLE mu (x nosuch)", "!42704 type \"nosuch\" does not exist"),
        ("SELECT 1::nosuch.x", "!3F000 schema \"nosuch\" does not exist"),
        ("SELECT id::nosuch.x FROM mt", "!3F000 schema \"nosuch\" does not exist"),
        ("SELECT * FROM mt WHERE id::nosuch.x = 1", "!3F000 schema \"nosuch\" does not exist"),
        ("CREATE TABLE mu (x nosuch.y)", "!3F000 schema \"nosuch\" does not exist"),
        ("SELECT id::nosuch_column FROM mt", "!42704 type \"nosuch_column\" does not exist"),
        ("SELECT nosuch::int FROM mt", "!42703 column \"nosuch\" does not exist"),
        ("SELECT id::text FROM mt", "1"),
        ("SELECT id FROM mt WHERE a[1] = '5'||'6'", "!42883 operator does not exist: integer = text"),
        ("SELECT id FROM mt WHERE a[1] IN ('5'||'6')", "!42883 operator does not exist: integer = text"),
        ("SELECT id FROM mt WHERE a[1] = ('5'||'6')::int", "1"),
        ("UPDATE mt SET a[1] = '5'||'6'", "!42804 subscripted assignment to \"a\" requires type integer but expression is of type text"),
        ("UPDATE mt SET a[1] = '5'||'6' WHERE false", "!42804 subscripted assignment to \"a\" requires type integer but expression is of type text"),
        ("INSERT INTO mt (id, a[1]) VALUES (3, '5'||'6')", "!42804 subscripted assignment to \"a\" requires type integer but expression is of type text"),
        ("UPDATE mt SET id = '5'||'6'", "!42804 column \"id\" is of type integer but expression is of type text"),
        ("UPDATE mt SET t = '5'||'6', a[1] = '56' RETURNING t, a", "56|{56,2}"),
        ("SELECT -t FROM mt", "!42883 operator does not exist: - text"),
    ])
    .await;
}

/// What PostgreSQL says in DETAIL and HINT is in those fields, and none of it
/// in the message.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_error_s_detail_and_hint_are_sent() {
    let db = db().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE fp (id int PRIMARY KEY, t text UNIQUE)",
        "CREATE TABLE fc (x timestamptz, y varchar(9), z int[])",
        "CREATE FUNCTION rq1() RETURNS TABLE(a int, b text) LANGUAGE plpgsql AS $$ BEGIN RETURN QUERY SELECT 1, 2; END $$",
        "CREATE FUNCTION rq2() RETURNS TABLE(a int, b text) LANGUAGE plpgsql AS $$ BEGIN RETURN QUERY SELECT 1; END $$",
        "CREATE FUNCTION rq3() RETURNS SETOF int LANGUAGE plpgsql AS $$ BEGIN RETURN QUERY SELECT 'a'::text; END $$",
        "CREATE FUNCTION hinted() RETURNS text LANGUAGE plpgsql AS $$ DECLARE m text; h text; BEGIN PERFORM id FROM fp WHERE id = '5'||'6'; RETURN ''; EXCEPTION WHEN others THEN GET STACKED DIAGNOSTICS m = MESSAGE_TEXT, h = PG_EXCEPTION_HINT; RETURN m || '/' || h; END $$",
    ] {
        ok(&db, &mut s, sql).await;
    }
    let keys = |c: &str, p: &str, from: &str, to: &str| {
        format!("Key columns \"{c}\" of the referencing table and \"{p}\" of the referenced table are of incompatible types: {from} and {to}.")
    };
    let no_key = "42804 foreign key constraint \"q\" cannot be implemented";
    let no_match = "42804 structure of query does not match function result type";
    let cast_it = "You will need to rewrite or cast the expression.";
    let no_operator = "No operator matches the given name and argument types. You might need to add explicit type casts.";
    let mut wrong = Vec::new();
    for (sql, message, detail, hint) in [
        ("ALTER TABLE fc ADD CONSTRAINT q FOREIGN KEY (x) REFERENCES fp (id)", no_key, keys("x", "id", "timestamp with time zone", "integer"), ""),
        ("ALTER TABLE fc ADD CONSTRAINT q FOREIGN KEY (y) REFERENCES fp (id)", no_key, keys("y", "id", "character varying", "integer"), ""),
        ("ALTER TABLE fc ADD CONSTRAINT q FOREIGN KEY (z) REFERENCES fp (id)", no_key, keys("z", "id", "integer[]", "integer"), ""),
        ("CREATE TABLE fd (x text, CONSTRAINT q FOREIGN KEY (x) REFERENCES fp (id))", no_key, keys("x", "id", "text", "integer"), ""),
        ("SELECT * FROM rq1()", no_match, "Returned type integer does not match expected type text in column \"b\" (position 2).".to_string(), ""),
        ("SELECT * FROM rq2()", no_match, "Number of returned columns (1) does not match expected column count (2).".to_string(), ""),
        ("SELECT * FROM rq3()", no_match, "Returned type text does not match expected type integer in column \"\" (position 1).".to_string(), ""),
        ("UPDATE fp SET id = t", "42804 column \"id\" is of type integer but expression is of type text", String::new(), cast_it),
        ("UPDATE fc SET z[1] = y", "42804 subscripted assignment to \"z\" requires type integer but expression is of type character varying", String::new(), cast_it),
        ("ALTER TABLE fc ALTER y TYPE integer", "42804 column \"y\" cannot be cast automatically to type integer", String::new(), "You might need to specify \"USING y::integer\"."),
        ("SELECT id FROM fp WHERE id = '5'||'6'", "42883 operator does not exist: integer = text", String::new(), no_operator),
        ("SELECT nosuch(1)", "42883 function nosuch(integer) does not exist", String::new(), "No function matches the given name and argument types. You might need to add explicit type casts."),
        ("DROP FUNCTION nosuch()", "42883 function nosuch() does not exist", String::new(), ""),
        ("SELECT id FROM fp UNION SELECT t FROM fp", "42804 UNION types integer and text cannot be matched", String::new(), ""),
    ] {
        let error = q(&db, &mut s, sql).await.expect_err(sql);
        let field = |k: char| error.split('\0').find_map(|f| f.strip_prefix(k)).unwrap_or("").to_string();
        let got = (format!("{} {}", field('C'), field('M')), field('D'), field('H'));
        if got != (message.to_string(), detail.clone(), hint.to_string()) {
            wrong.push(format!("{sql}\n  expected {message} | {detail} | {hint}\n  got      {} | {} | {}", got.0, got.1, got.2));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    assert_eq!(ok(&db, &mut s, "SELECT hinted()").await, vec![vec![Some(format!("operator does not exist: integer = text/{no_operator}"))]]);
}

const NOT_VALID_KEYS: &[&str] = &[
    "CREATE TABLE vp (id int PRIMARY KEY, b int, UNIQUE (id, b))",
    "INSERT INTO vp VALUES (1, 1), (2, 2)",
    "CREATE TABLE vc (id int, p int, b int)",
    "INSERT INTO vc VALUES (1, 1, 1), (2, 5, 5), (3, NULL, 3)",
];

/// A key added `NOT VALID` leaves the rows there are, and is listed so until
/// `VALIDATE CONSTRAINT` finds nothing wrong with them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_foreign_key_added_not_valid_says_so_until_it_is_checked() {
    once_in(&[""], NOT_VALID_KEYS, &[
        ("ALTER TABLE vc ADD CONSTRAINT k FOREIGN KEY (p) REFERENCES vp (id)", "!23503 insert or update on table \"vc\" violates foreign key constraint \"k\""),
        ("ALTER TABLE vc ADD CONSTRAINT k FOREIGN KEY (p) REFERENCES vp (id) ON DELETE CASCADE NOT VALID", ""),
        ("ALTER TABLE vc ADD CONSTRAINT m FOREIGN KEY (p, b) REFERENCES vp (id, b) DEFERRABLE NOT VALID", ""),
        ("SELECT conname, convalidated, pg_get_constraintdef(oid) FROM pg_constraint WHERE conrelid = 'vc'::regclass ORDER BY 1", "k|f|FOREIGN KEY (p) REFERENCES vp(id) ON DELETE CASCADE NOT VALID / m|f|FOREIGN KEY (p, b) REFERENCES vp(id, b) DEFERRABLE NOT VALID"),
        ("INSERT INTO vc VALUES (4, 9, 9)", "!23503 insert or update on table \"vc\" violates foreign key constraint \"k\""),
        ("INSERT INTO vc VALUES (4, 2, 2)", ""),
        ("ALTER TABLE vc VALIDATE CONSTRAINT k", "!23503 insert or update on table \"vc\" violates foreign key constraint \"k\""),
        ("SELECT conname, convalidated FROM pg_constraint WHERE conrelid = 'vc'::regclass ORDER BY 1", "k|f / m|f"),
        ("ALTER TABLE vc RENAME CONSTRAINT k TO l", ""),
        ("SELECT conname, convalidated FROM pg_constraint WHERE conrelid = 'vc'::regclass ORDER BY 1", "l|f / m|f"),
        ("DELETE FROM vc WHERE p = 5", ""),
        ("ALTER TABLE vc VALIDATE CONSTRAINT l", ""),
        ("ALTER TABLE vc VALIDATE CONSTRAINT m", ""),
        ("ALTER TABLE vc VALIDATE CONSTRAINT l", ""),
        ("SELECT conname, convalidated, pg_get_constraintdef(oid) FROM pg_constraint WHERE conrelid = 'vc'::regclass ORDER BY 1", "l|t|FOREIGN KEY (p) REFERENCES vp(id) ON DELETE CASCADE / m|t|FOREIGN KEY (p, b) REFERENCES vp(id, b) DEFERRABLE"),
        ("ALTER TABLE vc ADD CONSTRAINT n FOREIGN KEY (p) REFERENCES vp (id)", ""),
        ("SELECT convalidated FROM pg_constraint WHERE conname = 'n'", "t"),
    ])
    .await;
}

const COLLATED: &[&str] = &[
    "CREATE COLLATION cc (provider = icu, locale = 'und-u-ks-level2', deterministic = false)",
    "CREATE COLLATION german (provider = icu, locale = 'de-DE')",
    "CREATE COLLATION bytes (LC_COLLATE = 'C', LC_CTYPE = 'C')",
    "CREATE TABLE ca (id int, s text COLLATE cc, u varchar(9) COLLATE german, v text)",
];

/// The column knows its collation by name, through each change of the table
/// and of the collation.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_column_s_collation_is_kept_by_name() {
    let used = "!2BP01 cannot drop collation cc because other objects depend on it";
    let of_ca = "SELECT attname, collname FROM pg_attribute a JOIN pg_collation c ON c.oid = a.attcollation WHERE attrelid = 'ca'::regclass AND attnum > 0 AND NOT attisdropped ORDER BY attnum";
    once_in(&[""], COLLATED, &[
        (of_ca, "s|cc / u|german / v|default"),
        ("SELECT column_name, collation_schema, collation_name FROM information_schema.columns WHERE table_name = 'ca' ORDER BY ordinal_position", "id|NULL|NULL / s|public|cc / u|public|german / v|NULL|NULL"),
        ("SELECT collname, collprovider, collisdeterministic, collcollate FROM pg_collation WHERE collname IN ('cc', 'german', 'bytes') ORDER BY 1", "bytes|c|t|C / cc|i|f|NULL / german|i|t|NULL"),
        ("CREATE TABLE IF NOT EXISTS ca (id int, v text COLLATE cc)", ""),
        (of_ca, "s|cc / u|german / v|default"),
        ("CREATE TABLE cl (LIKE ca)", ""),
        ("ALTER TABLE cl RENAME s TO z", ""),
        ("ALTER TABLE cl RENAME TO cm", ""),
        ("DROP COLLATION cc", used),
        ("DROP TABLE cm", ""),
        ("ALTER TABLE ca DROP COLUMN s", ""),
        ("ALTER TABLE ca ADD COLUMN s text", ""),
        ("BEGIN", ""),
        ("DROP COLLATION cc", ""),
        ("ROLLBACK", ""),
        ("ALTER TABLE ca ALTER v TYPE text COLLATE public.german", ""),
        ("ALTER TABLE ca ADD COLUMN w text COLLATE cc", ""),
        ("DROP COLLATION cc, german", "!2BP01 cannot drop desired object(s) because other objects depend on them"),
        ("ALTER COLLATION cc RENAME TO german", "!42710 collation \"german\" already exists in schema \"public\""),
        ("ALTER COLLATION nope RENAME TO x", "!42704 collation \"nope\" for encoding \"UTF8\" does not exist"),
        ("ALTER COLLATION cc OWNER TO nope", "!42704 role \"nope\" does not exist"),
        ("ALTER COLLATION cc OWNER TO CURRENT_USER", ""),
        ("ALTER COLLATION cc SET SCHEMA nope", "!3F000 schema \"nope\" does not exist"),
        ("ALTER COLLATION cc SET SCHEMA public", ""),
        ("ALTER COLLATION cc REFRESH VERSION", ""),
        ("ALTER COLLATION cc NOPE", "!42601 syntax error at or near \"NOPE\""),
        ("ALTER COLLATION cc RENAME TO \"Own\"", ""),
        ("SELECT 'a' COLLATE cc = 'A'", "!42704 collation \"cc\" for encoding \"UTF8\" does not exist"),
        ("SELECT 'a' COLLATE \"Own\" = 'A'", "t"),
        (of_ca, "u|german / v|german / s|default / w|Own"),
        ("DROP COLLATION \"Own\" CASCADE", ""),
        ("DROP COLLATION bytes", ""),
        (of_ca, "u|german / v|german / s|default"),
        ("SELECT collname FROM pg_collation WHERE collnamespace = 2200 ORDER BY 1", "german"),
    ])
    .await;
}

/// `pg_dump`'s own questions of a collation and of a column that has one: it
/// was told there are none, and the restored column told case apart.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_collation_is_dumped() {
    let db = db().await;
    let mut s = session(&db);
    for sql in COLLATED {
        ok(&db, &mut s, sql).await;
    }
    let one = |rows: Vec<Vec<Option<String>>>| rows[0][0].clone().unwrap();
    let collation = one(ok(&db, &mut s, "SELECT oid FROM pg_collation WHERE collname = 'cc'").await);
    let table = one(ok(&db, &mut s, "SELECT oid FROM pg_class WHERE relname = 'ca'").await);
    ok(&db, &mut s, "SET synchronize_seqscans TO off").await;
    let some = |v: &str| Some(v.to_string());
    let listed = ok(&db, &mut s, "SELECT tableoid, oid, collname, collnamespace, collowner, collencoding FROM pg_collation").await;
    let mut names: Vec<_> = listed.iter().map(|r| r[2].clone()).collect();
    names.sort();
    assert_eq!(names, [some("bytes"), some("cc"), some("german")]);
    let made_of = format!(
        "SELECT collprovider, collversion, collisdeterministic, colliculocale AS colllocale, collicurules, collcollate, collctype FROM \
         pg_catalog.pg_collation c WHERE c.oid = '{collation}'::pg_catalog.oid"
    );
    assert_eq!(ok(&db, &mut s, &made_of).await, vec![vec![some("i"), None, some("f"), some("und-u-ks-level2"), None, None, None]]);
    let columns = format!(
        "SELECT a.attrelid, a.attname, CASE WHEN a.attcollation <> t.typcollation THEN a.attcollation ELSE 0 END AS attcollation FROM \
         unnest('{{{table}}}'::pg_catalog.oid[]) AS src(tbloid) JOIN pg_catalog.pg_attribute a ON (src.tbloid = a.attrelid) LEFT JOIN \
         pg_catalog.pg_type t ON (a.atttypid = t.oid) WHERE a.attnum > 0::pg_catalog.int2 ORDER BY a.attrelid, a.attnum"
    );
    let columns = ok(&db, &mut s, &columns).await;
    let of = |at: usize| columns[at][2].clone();
    assert_eq!((of(0), of(1), of(3)), (some("0"), some(&collation), some("0")));
}

const ENDLESS: &[&str] = &[
    "CREATE TABLE ii (id int PRIMARY KEY, i interval, t timestamp, z timestamptz){u}",
    "INSERT INTO ii VALUES (1,'infinity','infinity','2024-01-01 00:00:00+00'),(2,'-infinity','2024-01-01','-infinity'),(3,'1 day','2024-01-01','2024-01-01 00:00:00+00'),(4,NULL,NULL,NULL)",
];

/// An infinite interval is stored, sorted, compared, summed and counted with,
/// as PostgreSQL 17 and later do.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_infinite_interval_is_a_value() {
    answers(ENDLESS, &[
        ("SELECT id, i FROM ii ORDER BY i, id", "2|-infinity / 3|1 day / 1|infinity / 4|NULL"),
        ("SELECT id FROM ii WHERE i = 'infinity'", "1"),
        ("SELECT id FROM ii WHERE i < 'infinity' ORDER BY id", "2 / 3"),
        ("SELECT id FROM ii WHERE i > '1 hour' ORDER BY id", "1 / 3"),
        ("SELECT max(i), min(i), count(i) FROM ii", "infinity|-infinity|3"),
        ("SELECT sum(i), avg(i) FROM ii WHERE id <> 2", "infinity|infinity"),
        ("SELECT sum(i), avg(i) FROM ii WHERE id <> 1", "-infinity|-infinity"),
        ("SELECT sum(i) FROM ii", "!22008 interval out of range"),
        ("SELECT i, count(*) FROM ii GROUP BY i ORDER BY i", "-infinity|1 / 1 day|1 / infinity|1 / NULL|1"),
        ("SELECT id, -i, i * 2, i / -2 FROM ii ORDER BY id", "1|-infinity|infinity|-infinity / 2|infinity|-infinity|infinity / 3|-1 days|2 days|-12:00:00 / 4|NULL|NULL|NULL"),
        ("SELECT id, z + i, z - i FROM ii ORDER BY id", "!22008 timestamp out of range"),
        ("SELECT id, z + i, z - i FROM ii WHERE id <> 2 ORDER BY id", "1|infinity|-infinity / 3|2024-01-02 00:00:00+00|2023-12-31 00:00:00+00 / 4|NULL|NULL"),
        ("SELECT id FROM ii WHERE '2024-01-01'::timestamp + i = 'infinity'", "1"),
        ("SELECT id, t - '2024-01-01'::timestamp, '2024-01-01'::timestamp - t FROM ii ORDER BY id", "1|infinity|-infinity / 2|00:00:00|00:00:00 / 3|00:00:00|00:00:00 / 4|NULL|NULL"),
        ("SELECT id FROM ii WHERE t - '2024-01-01'::timestamp > '1 day'::interval", "1"),
        ("SELECT id FROM ii WHERE id = 1 AND t - t > '1 day'::interval", "!22008 interval out of range"),
        ("SELECT id, age(t, '2024-01-01'::timestamp) FROM ii ORDER BY id", "1|infinity / 2|00:00:00 / 3|00:00:00 / 4|NULL"),
        ("SELECT id, isfinite(i), i::text, to_char(i, 'DD') FROM ii ORDER BY id", "1|f|infinity|NULL / 2|f|-infinity|NULL / 3|t|1 day|01 / 4|NULL|NULL|NULL"),
        ("SELECT id, date_part('epoch', i), date_part('hour', i), date_part('minute', i) FROM ii ORDER BY id", "1|Infinity|Infinity|NULL / 2|-Infinity|-Infinity|NULL / 3|86400|0|0 / 4|NULL|NULL|NULL"),
        ("SELECT array_agg(i ORDER BY id), to_json(max(i)) FROM ii", "{infinity,-infinity,\"1 day\",NULL}|\"infinity\""),
        ("SELECT id, sum(i) OVER (ORDER BY id ROWS 1 PRECEDING) FROM ii WHERE id <> 2 ORDER BY id", "1|infinity / 3|infinity / 4|1 day"),
    ])
    .await;
}

/// The same of constants, and what an infinity has no answer to.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_infinite_interval_is_computed_with() {
    answers_in(&[""], &[], &[
        ("SELECT 'infinity'::interval, '-infinity'::interval, interval '+infinity', interval ' InfinitY ', interval '- infinity'", "infinity|-infinity|infinity|infinity|-infinity"),
        ("SELECT interval 'inf'", "!22007 invalid input syntax for type interval: \"inf\""),
        ("SELECT interval 'infinity ago'", "!22007 invalid input syntax for type interval: \"infinity ago\""),
        ("SELECT interval 'infinity' day to hour, 'infinity'::interval(2)", "infinity|infinity"),
        ("SELECT interval 'infinity' + interval '1 day', interval '1 day' - interval 'infinity', interval 'infinity' - interval '-infinity'", "infinity|-infinity|infinity"),
        ("SELECT interval 'infinity' - interval 'infinity'", "!22008 interval out of range"),
        ("SELECT interval 'infinity' + interval '-infinity'", "!22008 interval out of range"),
        ("SELECT interval 'infinity' * -1, interval '1 day' * 'infinity'::float8, interval '1 day' / 'infinity'::float8", "-infinity|infinity|00:00:00"),
        ("SELECT interval 'infinity' * 0", "!22008 interval out of range"),
        ("SELECT interval 'infinity' / 0", "!22012 division by zero"),
        ("SELECT interval '1 day' * 'nan'::float8", "!22008 interval out of range"),
        ("SELECT make_interval(days => 2147483647) + interval '1 day'", "!22008 interval out of range"),
        ("SELECT timestamp '2024-01-01' - interval 'infinity', date '2024-01-01' + interval 'infinity', now() + interval '-infinity'", "-infinity|infinity|-infinity"),
        ("SELECT timestamp 'infinity' + interval '-infinity'", "!22008 timestamp out of range"),
        ("SELECT date 'infinity' + interval '-infinity'", "!22008 timestamp out of range"),
        ("SELECT date 'infinity' - interval '-infinity'", "infinity"),
        ("SELECT timestamp 'infinity' - timestamp '-infinity', timestamptz 'infinity' - now(), date 'infinity' - timestamp '2024-01-01'", "infinity|infinity|infinity"),
        ("SELECT timestamp 'infinity' - timestamp 'infinity'", "!22008 interval out of range"),
        ("SELECT age(timestamp '-infinity'), age(date 'infinity', date '-infinity'), age(now(), timestamptz 'infinity')", "infinity|infinity|-infinity"),
        ("SELECT age(timestamp 'infinity', timestamp 'infinity')", "!22008 interval out of range"),
        ("SELECT time '01:00' + interval 'infinity'", "!22008 cannot add infinite interval to time"),
        ("SELECT time '01:00' - interval 'infinity'", "!22008 cannot subtract infinite interval from time"),
        ("SELECT 'infinity'::interval::time", "!22008 cannot convert infinite interval to time"),
        ("SELECT interval '25:30'::time, '-1 hour'::interval::time", "01:30:00|23:00:00"),
        ("SELECT interval 'infinity' > interval '1000 years', interval '1 day' < 'infinity', greatest(interval '1 day', 'infinity')", "t|t|infinity"),
        ("SELECT date_part('year', timestamp 'infinity'), date_part('julian', timestamp '-infinity'), date_part('isoyear', date 'infinity'), date_part('day', date 'infinity')", "Infinity|-Infinity|Infinity|NULL"),
        ("SELECT date_part('day', interval '-infinity'), date_part('century', interval 'infinity'), date_part('month', interval 'infinity'), date_part('julian', timestamp '2024-01-01')", "-Infinity|Infinity|NULL|2460311"),
        ("SELECT extract(month FROM timestamp 'infinity'), extract(minute FROM interval 'infinity')", "NULL|NULL"),
        // PostgreSQL says Infinity, which a NUMERIC does not hold here.
        ("SELECT extract(year FROM timestamp 'infinity')", "!0A000 the year of an infinite date or timestamp is not supported"),
        ("SELECT extract(epoch FROM interval '-infinity')", "!0A000 the epoch of an infinite interval is not supported"),
        ("SELECT extract(julian FROM date 'infinity')", "!0A000 the julian of an infinite date or timestamp is not supported"),
        ("SELECT date_trunc('day', interval 'infinity'), justify_hours(interval 'infinity'), justify_days(interval '-infinity'), justify_interval(interval 'infinity')", "infinity|infinity|-infinity|infinity"),
        ("SELECT date_bin('infinity', timestamp '2024-01-01', timestamp '2024-01-01')", "!22008 timestamps cannot be binned into infinite intervals"),
        ("SELECT date_add(timestamptz '2024-01-01', interval 'infinity'), date_subtract(timestamptz '2024-01-01', interval 'infinity')", "infinity|-infinity"),
        ("SELECT date_add(timestamptz 'infinity', interval '-infinity')", "!22008 timestamp out of range"),
        ("SELECT * FROM generate_series(timestamp '2024-01-01', timestamp '2024-01-02', interval 'infinity')", "!22023 step size cannot be infinite"),
        ("SELECT now() AT TIME ZONE interval 'infinity'", "!22023 interval time zone \"infinity\" must be finite"),
        ("SELECT ARRAY['infinity'::interval], '{infinity,1 day}'::interval[]", "{infinity}|{infinity,\"1 day\"}"),
    ])
    .await;
}

const DISTINCT_PAIRS: &[&str] = &[
    "CREATE TABLE sd (id int, s text, d text, b bytea){u}",
    "INSERT INTO sd VALUES (1, 'b', '-', '\\x01'), (2, 'a', '+', '\\x02'), (3, 'b', '-', '\\x01'), (4, 'c', NULL, '\\x03'), (5, NULL, 'x', NULL)",
];

/// `string_agg(DISTINCT …)` over pairs of a value and its own delimiter.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn string_agg_distinct_takes_a_computed_delimiter() {
    answers(DISTINCT_PAIRS, &[
        ("SELECT string_agg(DISTINCT s, d ORDER BY s DESC, d) FROM sd", "c-b+a"),
        ("SELECT string_agg(DISTINCT s, d ORDER BY d, s) FROM sd WHERE id < 4", "a-b"),
        ("SELECT string_agg(DISTINCT s, d || '.' ORDER BY s, d || '.') FROM sd", "a-.bc"),
        ("SELECT string_agg(DISTINCT s, d) FROM sd WHERE id < 4", "a-b"),
        ("SELECT string_agg(DISTINCT b, decode('ff', 'hex') ORDER BY b) FROM sd", "\\x01ff02ff03"),
        ("SELECT string_agg(DISTINCT b, d::bytea ORDER BY b, d::bytea) FROM sd", "\\x012b0203"),
        ("SELECT string_agg(DISTINCT b, '\\x00'::bytea) FROM sd WHERE id < 4", "\\x010002"),
        ("SELECT string_agg(DISTINCT s, d ORDER BY id) FROM sd", "!42P10 in an aggregate with DISTINCT, ORDER BY expressions must appear in argument list"),
        ("SELECT string_agg(DISTINCT s, d ORDER BY s, d) FROM sd WHERE id > 9", "NULL"),
    ])
    .await;
}

const VIEW_COLUMNS: &[&str] = &[
    "CREATE TABLE vb (id int, s text, d text){u}",
    "INSERT INTO vb VALUES (1, 'a', 'x'), (2, 'b', 'y')",
    "CREATE VIEW vsb AS SELECT * FROM vb",
    "CREATE VIEW vtb AS SELECT id AS x, s FROM vsb WHERE id > 1",
    "CREATE VIEW vub AS SELECT * FROM vsb",
];

/// A view shows its column under the new name, and views over it what they showed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_column_of_a_view_is_renamed() {
    once_in(&storages(), VIEW_COLUMNS, &[
        ("ALTER VIEW vsb RENAME COLUMN id TO nid", ""),
        ("SELECT nid, s, d FROM vsb ORDER BY nid", "1|a|x / 2|b|y"),
        ("SELECT id FROM vsb", "!42703 column \"id\" does not exist"),
        ("SELECT x, s FROM vtb", "2|b"),
        ("SELECT id, s FROM vub ORDER BY id", "1|a / 2|b"),
        ("SELECT column_name FROM information_schema.columns WHERE table_name = 'vsb' ORDER BY ordinal_position", "nid / s / d"),
        ("ALTER VIEW vsb RENAME s TO \"S x\"", ""),
        ("ALTER TABLE vsb RENAME COLUMN d TO e", ""),
        ("SELECT \"S x\", e FROM vsb WHERE nid = 2", "b|y"),
        ("SELECT s FROM vtb", "b"),
        ("ALTER VIEW vsb RENAME COLUMN nosuch TO y", "!42703 column \"nosuch\" does not exist"),
        ("ALTER VIEW vsb RENAME COLUMN nid TO e", "!42701 column \"e\" of relation \"vsb\" already exists"),
        ("ALTER VIEW nosuch RENAME COLUMN a TO b", "!42P01 relation \"nosuch\" does not exist"),
        ("ALTER VIEW IF EXISTS nosuch RENAME COLUMN a TO b", ""),
        ("SELECT id, s, d FROM vb WHERE id = 1", "1|a|x"),
        ("CREATE ROLE r8t_b", ""),
        ("GRANT SELECT (s) ON vb TO r8t_b", ""),
        ("GRANT SELECT (e) ON vsb TO r8t_b", ""),
        ("ALTER TABLE vb RENAME COLUMN s TO s2", ""),
        ("ALTER VIEW vsb RENAME COLUMN e TO f", ""),
        ("SELECT has_column_privilege('r8t_b', 'vb', 's2', 'SELECT'), has_column_privilege('r8t_b', 'vsb', 'f', 'SELECT'), has_column_privilege('r8t_b', 'vb', 'id', 'SELECT')", "t|t|f"),
        ("SELECT \"S x\", f FROM vsb WHERE nid = 1", "a|x"),
    ])
    .await;
}

const STARS_GIVEN: &[&str] = &[
    "CREATE TABLE es (id int, a int[]){u}",
    "INSERT INTO es VALUES (1, '{1,2}'), (2, '{3,4}')",
    "CREATE TABLE ep (x int, y int){u}",
    "INSERT INTO ep VALUES (11, 12)",
];

/// Elements of an array given by the columns a `*` stands for.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn elements_are_inserted_from_a_star() {
    once_in(&storages(), STARS_GIVEN, &[
        ("INSERT INTO es (id, a[1], a[2]) SELECT * FROM (VALUES (3, 7, 8)) v", ""),
        ("INSERT INTO es (id, a[1], a[2]) SELECT 4, * FROM ep", ""),
        ("INSERT INTO es (id, a[1]) SELECT p.* FROM ep p WHERE x > 1", ""),
        ("INSERT INTO es (id, a[1]) SELECT 6, * FROM ep", "!42601 INSERT has more expressions than target columns"),
        ("INSERT INTO es (id, a[1], a[2], a[3]) SELECT 7, * FROM ep", "!42601 INSERT has more target columns than expressions"),
        ("SELECT id, a FROM es ORDER BY id", "1|{1,2} / 2|{3,4} / 3|{7,8} / 4|{11,12} / 11|{12}"),
    ])
    .await;
}

const LABEL_ARRAYS: &[&str] = &[
    "CREATE TYPE lvl AS ENUM ('sad', 'ok', 'happy')",
    "CREATE TABLE ea (id int, m lvl[]){u}",
    "INSERT INTO ea VALUES (1, '{sad,happy}'), (2, '{ok}'), (3, '{happy}'), (4, NULL)",
];

/// Arrays of an enum compare by its labels, whichever bound comes first.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn enum_arrays_are_between_two_in_either_order() {
    answers(LABEL_ARRAYS, &[
        ("SELECT id FROM ea WHERE m BETWEEN SYMMETRIC '{happy}' AND '{ok}' ORDER BY id", "2 / 3"),
        ("SELECT id FROM ea WHERE m BETWEEN SYMMETRIC '{ok}'::lvl[] AND ARRAY['sad'::lvl] ORDER BY id", "1 / 2"),
        ("SELECT id FROM ea WHERE m NOT BETWEEN SYMMETRIC '{happy}' AND '{ok}' ORDER BY id", "1"),
        ("SELECT id, m BETWEEN SYMMETRIC '{happy}' AND '{sad}' FROM ea ORDER BY id", "1|t / 2|t / 3|t / 4|NULL"),
        ("SELECT id FROM ea WHERE m BETWEEN '{happy}' AND '{ok}'", ""),
    ])
    .await;
}
