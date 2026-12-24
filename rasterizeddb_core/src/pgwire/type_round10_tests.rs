//! `character(n)` where a value is made of it, the catalogue's reference
//! types, and forms of a statement PostgreSQL answers that were refused.
//! Every answer is PostgreSQL 18's, written as in `type_round_tests`.

use super::feature_round_tests::{db, ok, q};
use super::owner_tests::{send, session};
use super::type_round_tests::{answers, answers_in, said, storages};
use super::wire_type_tests::binary;

/// [`answers`] for statements that change what they answer: each runs once,
/// by the simple protocol.
async fn answers_once(setup: &[&str], cases: &[(&str, &str)]) {
    let mut wrong = Vec::new();
    for using in storages() {
        let db = db().await;
        let mut s = session(&db);
        for sql in setup {
            ok(&db, &mut s, &sql.replace("{u}", using)).await;
        }
        for (sql, expected) in cases {
            let got = said(q(&db, &mut s, sql).await);
            if got != *expected {
                wrong.push(format!("[{using}] {sql}\n  expected {expected}\n  got      {got}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A `character(n)` with no length of its own is given whole to what makes a
/// document, a row or an array of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_character_keeps_its_blanks_in_what_is_made_of_it() {
    answers(&[
        "CREATE TABLE ch (id int, c char(4), d char(6), v text){u}",
        "INSERT INTO ch VALUES (1, 'ab', 'x', 'q'), (2, NULL, 'yy', 'r'), (3, 'abcd', 'z', 's')",
        "CREATE TABLE cj (id int, c char(4), w char(3)){u}",
        "INSERT INTO cj VALUES (1, 'ab', 'k'), (3, 'abcd', 'm')",
    ], &[
        ("SELECT to_json(coalesce(c, 'zz')), to_json(c), octet_length(coalesce(c, 'zz')) FROM ch ORDER BY id", "\"ab  \"|\"ab  \"|4 / \"zz\"|NULL|2 / \"abcd\"|\"abcd\"|4"),
        ("SELECT json_agg(coalesce(c, d) ORDER BY id), jsonb_agg(c ORDER BY id) FROM ch", "[\"ab  \", \"yy    \", \"abcd\"]|[\"ab  \", null, \"abcd\"]"),
        ("SELECT id, json_agg(coalesce(c, d)), to_json(max(coalesce(c, d))) FROM ch GROUP BY id ORDER BY id", "1|[\"ab  \"]|\"ab  \" / 2|[\"yy    \"]|\"yy    \" / 3|[\"abcd\"]|\"abcd\""),
        ("SELECT concat(c, '|', coalesce(d, 'q'), '|'), concat_ws('-', c, d, v), format('%s|%s', c, id) FROM ch ORDER BY id", "ab  |x     ||ab  -x     -q|ab  |1 / |yy    ||yy    -r||2 / abcd|z     ||abcd-z     -s|abcd|3"),
        ("SELECT lower(concat(c, 'X')), c || '|', upper(c) || '|' FROM ch ORDER BY id", "ab  x|ab||AB| / x|NULL|NULL / abcdx|abcd||ABCD|"),
        ("SELECT to_jsonb(x), jsonb_build_object('x', x, 'n', ARRAY[x]), json_build_array(x, 1) FROM (SELECT coalesce(c, 'zz') AS x, id FROM ch) s ORDER BY id", "\"ab  \"|{\"n\": [\"ab  \"], \"x\": \"ab  \"}|[\"ab  \", 1] / \"zz\"|{\"n\": [\"zz\"], \"x\": \"zz\"}|[\"zz\", 1] / \"abcd\"|{\"n\": [\"abcd\"], \"x\": \"abcd\"}|[\"abcd\", 1]"),
        ("SELECT row(x), row_to_json(row(x)), row_to_json(s) FROM (SELECT coalesce(c, 'zz') AS x, id FROM ch) s ORDER BY id", "(\"ab  \")|{\"f1\":\"ab  \"}|{\"x\":\"ab  \",\"id\":1} / (zz)|{\"f1\":\"zz\"}|{\"x\":\"zz\",\"id\":2} / (abcd)|{\"f1\":\"abcd\"}|{\"x\":\"abcd\",\"id\":3}"),
        ("SELECT to_json(array_agg(c ORDER BY id)) FROM ch", "[\"ab  \",null,\"abcd\"]"),
        ("SELECT (SELECT c FROM ch GROUP BY c ORDER BY c LIMIT 1)", "ab  "),
        ("SELECT * FROM (SELECT id, coalesce(c, 'zz') AS x FROM ch) s NATURAL JOIN cj ORDER BY id", "1|ab  |ab  |k   / 3|abcd|abcd|m  "),
        ("SELECT * FROM cj LEFT JOIN (SELECT id, coalesce(c, 'zz') AS x FROM ch) s USING (id) ORDER BY id", "1|ab  |k  |ab   / 3|abcd|m  |abcd"),
    ])
    .await;
}

/// So is one that comes through a set operation, whatever its branches are.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_character_keeps_its_blanks_through_a_set_operation() {
    answers(&[
        "CREATE TABLE ch (id int, c char(4), d char(6), v text){u}",
        "INSERT INTO ch VALUES (1, 'ab', 'x', 'q'), (2, NULL, 'yy', 'r'), (3, 'abcd', 'z', 's')",
        "CREATE TABLE cj (id int, c char(4), w char(3)){u}",
        "INSERT INTO cj VALUES (1, 'ab', 'k'), (3, 'abcd', 'm')",
    ], &[
        ("SELECT x, octet_length(x) FROM (SELECT c AS x FROM ch EXCEPT SELECT 'q') s ORDER BY 1", "ab  |4 / abcd|4 / NULL|NULL"),
        ("SELECT to_json(x) FROM (SELECT c AS x FROM ch EXCEPT SELECT d FROM ch) s WHERE x = 'ab'", "\"ab  \""),
        ("SELECT concat(x, '|') FROM (SELECT c AS x FROM ch INTERSECT SELECT c FROM cj) s ORDER BY 1", "ab  | / abcd|"),
        ("SELECT x, octet_length(x) FROM (SELECT c AS x FROM ch UNION SELECT d FROM ch UNION ALL SELECT 'q') s ORDER BY 1, 2", "ab  |4 / abcd|4 / q|1 / x     |6 / yy    |6 / z     |6 / NULL|NULL"),
        ("SELECT x, octet_length(x) FROM (SELECT c AS x FROM ch UNION ALL SELECT d FROM ch UNION SELECT 'q') s ORDER BY 1, 2", "ab  |4 / abcd|4 / q|1 / x     |6 / yy    |6 / z     |6 / NULL|NULL"),
        ("SELECT count(*), count(DISTINCT x) FROM (SELECT c AS x FROM ch UNION ALL SELECT c FROM ch UNION SELECT c FROM ch UNION ALL SELECT c FROM cj) s", "5|2"),
        ("SELECT c FROM ch UNION SELECT w FROM cj UNION ALL SELECT d FROM ch ORDER BY 1", "ab   / abcd / k   / m   / x      / yy     / z      / NULL"),
        ("SELECT c FROM ch EXCEPT SELECT d FROM ch ORDER BY 1", "ab   / abcd / NULL"),
    ])
    .await;
}

/// A `VALUES` list of `character(n)` makes a column of the type, of that length
/// where all of its values have it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_character_of_a_values_list_is_one() {
    answers_in(&[""], &[
    ], &[
        ("VALUES ('ab'::char(4)), ('c'::char(4))", "ab   / c   "),
        ("VALUES ('ab'::char(4)), ('c')", "ab   / c"),
        ("VALUES ('ab'::char(4), 1), ('c'::char(2), 2)", "ab  |1 / c |2"),
        ("SELECT x, octet_length(x), pg_typeof(x), to_json(x) FROM (VALUES ('ab'::char(4)), ('c'::char(4))) v(x)", "ab  |4|character|\"ab  \" / c   |4|character|\"c   \""),
        ("SELECT x, octet_length(x), pg_typeof(x), to_json(x) FROM (VALUES ('ab'::char(4)), ('c'::char(2)), ('d  '::text), ('e '), (NULL)) v(x)", "ab  |4|character|\"ab  \" / c |2|character|\"c \" / d  |3|character|\"d  \" / e |2|character|\"e \" / NULL|NULL|character|NULL"),
        ("SELECT x FROM (VALUES (1, 'ab'::char(4)), (2, 'c'::char(2))) v(n, x) WHERE n = 2 AND x = 'c   '", "c "),
        ("SELECT * FROM (VALUES (1, 'ab'::char(4)), (2, 'c'::char(2))) v ORDER BY column1", "1|ab   / 2|c "),
        ("SELECT json_agg(x) FROM (VALUES ('ab'::char(4)), ('c'::char(2))) v(x)", "[\"ab  \", \"c \"]"),
        ("SELECT x, count(*) FROM (VALUES ('ab'::char(4)), ('ab'::char(2))) v(x) GROUP BY x HAVING count(*) = 3", ""),
        ("SELECT pg_typeof(x) FROM (VALUES ('a'::text), ('b'::char(3))) v(x)", "text / text"),
    ])
    .await;
}

/// `regproc`, `regrole` and their kin: the name shown, the oid compared.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_oid_that_shows_a_name_is_read_and_shown_as_postgresql_does() {
    answers(&[
        // The session's own user, a role as on a server that asks for one.
        "CREATE ROLE rasterized SUPERUSER LOGIN",
        "CREATE TABLE rt (id int primary key, v text)",
        "CREATE TABLE rx (id int, o oid)",
        "INSERT INTO rx VALUES (1, 1299), (2, 0), (3, 77777)",
        "CREATE FUNCTION rf(int) RETURNS int LANGUAGE sql AS 'SELECT $1'",
    ], &[
        ("SELECT 'now'::regproc::oid, 'abs(int)'::regprocedure::oid, 'rf'::regproc::oid = 'rf(int)'::regprocedure::oid", "1299|1397|t"),
        ("SELECT 'abs(int)'::regprocedure, 'rf(int4)'::regprocedure, 'pg_catalog.now()'::regprocedure, 'current_user()'::regprocedure", "abs(integer)|rf(integer)|now()|\"current_user\"()"),
        ("SELECT 'abs'::regproc", "!42725 more than one function named \"abs\""),
        ("SELECT 'rf(text)'::regprocedure", "!42883 function \"rf(text)\" does not exist"),
        ("SELECT 'abs(nosuch)'::regprocedure", "!42704 type \"nosuch\" does not exist"),
        ("SELECT 'now'::regprocedure", "!22P02 expected a left parenthesis"),
        ("SELECT 'now()'::regproc", "!42883 function \"now()\" does not exist"),
        ("SELECT 1397::regprocedure, 99999::regprocedure, 0::regprocedure, 0::regrole, 0::regnamespace", "abs(integer)|99999|-|-|-"),
        ("SELECT to_regproc('abs'), to_regprocedure('abs(int)'), to_regprocedure('abs(text)'), to_regproc('now'), to_regproc('now')::oid, to_regprocedure('rf(int)')::text", "NULL|abs(integer)|NULL|now|1299|rf(integer)"),
        ("SELECT to_regrole('nosuch'), to_regnamespace('nosuch'), to_regnamespace('public'), to_regnamespace('pg_catalog')::oid", "NULL|NULL|public|11"),
        ("SELECT 'rt'::regclass || 'x', 'int4'::regtype || 'x', 'public'::regnamespace || 'x'", "rtx|integerx|publicx"),
        ("SELECT format('%s', 'rt'::regclass), concat('rt'::regclass, 'now'::regproc), to_json('rt'::regclass), json_build_object('a', 'rt'::regclass)", "rt|rtnow|\"rt\"|{\"a\" : \"rt\"}"),
        ("SELECT coalesce('rt'::regclass, 'pg_class'::regclass)", "rt"),
        ("SELECT id, o::regproc, o::regprocedure FROM rx ORDER BY id", "1|now|now() / 2|-|- / 3|77777|77777"),
        ("SELECT id FROM rx WHERE o::regproc = 'now'::regproc", "1"),
        ("SELECT id FROM rx WHERE o = 'now'::regproc", "1"),
        ("SELECT oid::regproc, oid::regprocedure, oid::regproc::text FROM pg_proc WHERE proname = 'rf'", "rf|rf(integer)|rf"),
        ("SELECT proname FROM pg_proc WHERE oid = 'rf(int)'::regprocedure", "rf"),
        ("SELECT id, o::regclass, o::regnamespace, o::regrole FROM rx WHERE id > 1 ORDER BY id", "2|-|-|- / 3|77777|77777|77777"),
        ("SELECT current_user::regrole::text = current_user, current_user::regrole::oid = 10", "t|t"),
        ("SELECT rolname = current_user FROM pg_roles WHERE oid = current_user::regrole", "t"),
        ("SELECT typinput, typoutput FROM pg_type WHERE typname IN ('int4', 'date', 'jsonb', 'int4range', 'money', '_int4') ORDER BY oid", "int4in|int4out / cash_in|cash_out / array_in|array_out / date_in|date_out / jsonb_in|jsonb_out / range_in|range_out"),
    ])
    .await;
}

/// They are described as themselves, and are the oid in the binary form.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_oid_that_shows_a_name_is_described_as_its_type() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE FUNCTION rf(int) RETURNS int LANGUAGE sql AS 'SELECT $1'").await;
    let own = format!("{:08x}", db.functions.oids_of("rf")[0]);
    let mut wrong = Vec::new();
    for (sql, described, bytes) in [
        ("SELECT 'now'::regproc, 'abs(int)'::regprocedure", "regproc 24, regprocedure 2202", "00000513 00000575".to_string()),
        ("SELECT 'rf'::regproc", "regproc 24", own.clone()),
        ("SELECT 'rf(int4)'::regprocedure AS f", "f 2202", own),
        ("SELECT to_regproc('now'), to_regclass('pg_class'), to_regtype('int4')", "to_regproc 24, to_regclass 2205, to_regtype 2206", "00000513 000004eb 00000017".to_string()),
        ("SELECT to_regnamespace('public'), 10::regrole", "to_regnamespace 4089, regrole 4096", "00000898 0000000a".to_string()),
        ("SELECT typinput, typoutput FROM pg_type WHERE typname = 'date'", "typinput 24, typoutput 24", "0000043c 0000043d".to_string()),
        ("SELECT 'simple'::regconfig", "regconfig 3734", "00000ea4".to_string()),
    ] {
        for what in [b'S', b'P'] {
            let got = binary(&db, &mut s, sql, what).await;
            if got != (described.to_string(), bytes.clone()) {
                wrong.push(format!("[{}] {sql}\n  expected {described} {bytes}\n  got      {} {}", what as char, got.0, got.1));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// Every branch of a set operation in a `LATERAL` body reads the items before it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lateral_set_operation_reads_bare_outer_columns() {
    answers(&[
        "CREATE TABLE lt (id int, v int, b bigint){u}",
        "INSERT INTO lt VALUES (1, 10, 100), (2, 20, 200)",
        "CREATE TABLE lu (k int, w int, b bigint){u}",
        "INSERT INTO lu VALUES (1, 5, 7), (2, 6, 8)",
    ], &[
        ("SELECT id, s.x FROM lt, LATERAL (SELECT v UNION SELECT b) s(x) ORDER BY 1, 2", "1|10 / 1|100 / 2|20 / 2|200"),
        ("SELECT id, s.x FROM lt CROSS JOIN LATERAL (SELECT w AS x FROM lu WHERE k = id INTERSECT SELECT 5) s ORDER BY 1, 2", "1|5"),
        ("SELECT id, s.x FROM lt LEFT JOIN LATERAL (SELECT w AS x FROM lu WHERE w > v EXCEPT SELECT 6) s ON true ORDER BY 1, 2", "1|NULL / 2|NULL"),
        ("SELECT id, s.n FROM lt, LATERAL (SELECT count(*) AS n FROM (SELECT v UNION SELECT id) q) s ORDER BY 1", "1|2 / 2|2"),
        ("SELECT id, s.x FROM lt, LATERAL (SELECT v AS x UNION ALL SELECT id ORDER BY 1 LIMIT 1) s ORDER BY 1, 2", "1|1 / 2|2"),
        ("SELECT id, s.v FROM lt, LATERAL (SELECT v UNION ALL SELECT id ORDER BY v LIMIT 1) s ORDER BY 1, 2", "1|1 / 2|2"),
        ("SELECT id, s.x FROM lt, LATERAL (SELECT v AS x UNION ALL (SELECT id UNION SELECT 3)) s ORDER BY 1, 2", "1|1 / 1|3 / 1|10 / 2|2 / 2|3 / 2|20"),
        ("SELECT id, s.b FROM lt, LATERAL (SELECT b FROM lu WHERE k = id UNION SELECT v) s ORDER BY 1, 2", "1|7 / 1|10 / 2|8 / 2|20"),
        ("SELECT id, s.x FROM lt, LATERAL (SELECT v AS x FROM lu UNION SELECT id) s ORDER BY 1, 2", "1|1 / 1|10 / 2|2 / 2|20"),
    ])
    .await;
}

/// A subquery's bigint keeps its type in a join's list and in a group's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_subquery_s_bigint_is_one_in_a_join_and_in_a_group() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE lt (id int)").await;
    ok(&db, &mut s, "INSERT INTO lt VALUES (1)").await;
    ok(&db, &mut s, "CREATE TABLE lu (k int, b bigint)").await;
    ok(&db, &mut s, "INSERT INTO lu VALUES (1, 7)").await;
    for (sql, described, bytes) in [
        ("SELECT CASE WHEN lt.id = 1 THEN (SELECT max(b) FROM lu) END AS c FROM lt JOIN lu ON k = id", "c 20", "0000000000000007"),
        ("SELECT CASE WHEN id = 1 THEN (SELECT max(b) FROM lu) END AS c FROM lt LEFT JOIN lu ON k = id", "c 20", "0000000000000007"),
        ("SELECT CASE WHEN id = 1 THEN (SELECT max(b) FROM lu) END AS c, count(*) FROM lt GROUP BY id", "c 20, count 20", "0000000000000007 0000000000000001"),
        ("SELECT CASE WHEN count(*) > 0 THEN (SELECT max(b) FROM lu) ELSE 0 END AS c FROM lt", "c 20", "0000000000000007"),
    ] {
        for what in [b'S', b'P'] {
            assert_eq!(binary(&db, &mut s, sql, what).await, (described.to_string(), bytes.to_string()), "[{}] {sql}", what as char);
        }
    }
}

/// The sequence options of an identity column that are not built are refused, not
/// passed over; a sequence that is an object of its own goes on under its name when
/// its table is renamed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_table_s_sequence_follows_its_name_and_its_options_are_not_passed_over() {
    answers_once(&[
        "CREATE TABLE ii (i int GENERATED ALWAYS AS IDENTITY, v int)",
        "CREATE SEQUENCE r_id_seq INCREMENT BY 5",
        "CREATE TABLE r (id int DEFAULT nextval('r_id_seq') NOT NULL, v int)",
        "ALTER SEQUENCE r_id_seq OWNED BY r.id",
        "INSERT INTO r (v) VALUES (1)",
        "ALTER TABLE r RENAME TO r2",
    ], &[
        ("ALTER TABLE ii ALTER COLUMN i SET INCREMENT BY 3", "!0A000 ALTER COLUMN … SET INCREMENT BY 3 is not supported yet"),
        ("ALTER TABLE ii ALTER COLUMN i SET START WITH 30", "!0A000 ALTER COLUMN … SET START WITH 30 is not supported yet"),
        ("ALTER TABLE ii ALTER COLUMN v SET MAXVALUE 2", "!55000 column \"v\" of relation \"ii\" is not an identity column"),
        ("INSERT INTO ii (v) VALUES (1), (2) RETURNING i", "1 / 2"),
        ("SELECT pg_get_serial_sequence('r2', 'id')", "public.r_id_seq"),
        ("INSERT INTO r2 (v) VALUES (2) RETURNING id > 1", "t"),
        ("DROP TABLE r2", ""),
        ("SELECT nextval('r_id_seq')", "!42P01 relation \"r_id_seq\" does not exist"),
    ])
    .await;
}

/// What a comment in an SQL body says is no part of the call put into a statement.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_sql_function_may_end_in_a_comment() {
    answers(&[
        "CREATE TABLE ca (a int)",
        "INSERT INTO ca VALUES (1), (2), (3)",
        "CREATE FUNCTION c1(int) RETURNS int LANGUAGE sql AS 'select $1 + 1 -- one more'",
        "CREATE FUNCTION c2(int) RETURNS int LANGUAGE sql AS $$ select $1 + 1; -- it's; done\n$$",
        "CREATE FUNCTION c3() RETURNS SETOF int LANGUAGE sql AS $$ select a from ca where a < 3 -- few$$",
        "CREATE FUNCTION c5(int) RETURNS text LANGUAGE sql AS $$ select '--' || $1 /* x */ -- c\n-- d$$",
        "CREATE PROCEDURE c6(int) LANGUAGE sql AS $$ insert into ca values ($1); -- add; it's $1\n$$",
    ], &[
        ("SELECT c1(3)", "4"),
        ("SELECT c1(a), a FROM ca ORDER BY a", "2|1 / 3|2 / 4|3"),
        ("SELECT c2(3)", "4"),
        ("SELECT a FROM ca WHERE a = c2(1)", "2"),
        ("SELECT * FROM c3() ORDER BY 1", "1 / 2"),
        ("SELECT c5(3) || '!'", "--3!"),
        ("CALL c6(11)", ""),
        ("SELECT max(a) FROM ca", "11"),
        ("SELECT prosrc FROM pg_proc WHERE proname = 'c1'", "select $1 + 1 -- one more"),
    ])
    .await;
}

/// `AT LOCAL` follows a value; a column `at` with the name `local` is none.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_column_named_at_may_be_called_local() {
    answers(&[
        "CREATE TABLE al (at int, local int){u}",
        "INSERT INTO al VALUES (5, 6)",
    ], &[
        ("SELECT at local FROM al", "5"),
        ("SELECT 1 + at local FROM al", "6"),
        ("SELECT DISTINCT at local FROM al", "5"),
        ("SELECT local, at local FROM al", "6|5"),
        ("SELECT local.at FROM al local", "5"),
        ("SELECT (timestamptz '2026-01-01 10:00+00' AT LOCAL) = (timestamptz '2026-01-01 10:00+00' AT TIME ZONE current_setting('TimeZone'))", "t"),
    ])
    .await;
}

/// A refused NULL tells the row it is in, its defaults among it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_null_that_is_refused_tells_its_row() {
    let db = db().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE nn (id int, a text NOT NULL, b int DEFAULT 5, c int GENERATED ALWAYS AS (id * 2) STORED, d serial, e char(3) DEFAULT 'q')",
        "CREATE TABLE nu (id int, a text NOT NULL, n numeric(6,2), f bool DEFAULT true, e char(3))",
        "INSERT INTO nu VALUES (1, 'x', 1.5, true, 'z')",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for (sql, row) in [
        ("INSERT INTO nn (id) VALUES (1)", "Failing row contains (1, null, 5, 2, 1, q  )."),
        ("INSERT INTO nn (id, a) VALUES (7, NULL)", "Failing row contains (7, null, 5, 14, 2, q  )."),
        ("INSERT INTO nu (id, a) VALUES (1, 'x'), (2, NULL)", "Failing row contains (2, null, null, t, null)."),
        ("INSERT INTO nn (id, a, b) SELECT 3, NULL, NULL", "Failing row contains (3, null, null, 6, 3, q  )."),
        ("INSERT INTO nu VALUES (4, nullif('a', 'a'), 2.5, NULL, 'ab')", "Failing row contains (4, null, 2.50, null, ab )."),
        ("UPDATE nu SET a = NULL", "Failing row contains (1, null, 1.50, t, z  )."),
        ("UPDATE nu SET a = NULL, id = 9, n = 3 WHERE id = 1", "Failing row contains (9, null, 3.00, t, z  )."),
        ("UPDATE nu SET a = nullif(a, 'x'), f = false WHERE id = 1", "Failing row contains (1, null, 1.50, f, z  )."),
    ] {
        let told = send(&db, &mut s, sql).await.expect_err(sql);
        assert!(told.contains(&format!("{row}\0")), "{sql}: {told}");
        assert!(told.contains("null value in column \"a\" of relation \"n"), "{sql}: {told}");
    }
}

/// A column under a collation of the engine's own is dumped with it, by a name
/// in `pg_catalog`, which a dump does not make: restored, it was another column.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_built_in_collation_is_dumped() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE cd (a text COLLATE case_insensitive, b varchar(5) COLLATE rdb_ci_ai, c text, d citext)").await;
    let one = |rows: Vec<Vec<Option<String>>>| rows[0][0].clone().unwrap();
    let table = one(ok(&db, &mut s, "SELECT oid FROM pg_class WHERE relname = 'cd'").await);
    ok(&db, &mut s, "SET synchronize_seqscans TO off").await;
    let some = |v: &str| Some(v.to_string());
    let listed = ok(&db, &mut s, "SELECT tableoid, oid, collname, collnamespace, collowner, collencoding FROM pg_collation").await;
    let named = |oid: &Option<String>| listed.iter().find(|r| r[1] == *oid).map(|r| (r[2].clone(), r[3].clone()));
    let columns = format!(
        "SELECT a.attrelid, a.attname, CASE WHEN a.attcollation <> t.typcollation THEN a.attcollation ELSE 0 END AS attcollation FROM \
         unnest('{{{table}}}'::pg_catalog.oid[]) AS src(tbloid) JOIN pg_catalog.pg_attribute a ON (src.tbloid = a.attrelid) LEFT JOIN \
         pg_catalog.pg_type t ON (a.atttypid = t.oid) WHERE a.attnum > 0::pg_catalog.int2 ORDER BY a.attrelid, a.attnum"
    );
    let columns = ok(&db, &mut s, &columns).await;
    let ci = Some((some("rdb_ci"), some("11")));
    let of: Vec<_> = columns.iter().map(|r| named(&r[2])).collect();
    assert_eq!(of, [ci.clone(), Some((some("rdb_ci_ai"), some("11"))), None, ci]);
    assert_eq!(columns[2][2], some("0"));
}

/// `SET EXPRESSION` of a column that is a side of a foreign key, or that an index
/// over an expression reads: the key is asked, and the index follows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_generated_column_with_a_key_on_it_takes_another_expression() {
    answers_once(&[
        "CREATE TABLE p (k int PRIMARY KEY)",
        "INSERT INTO p VALUES (2), (4), (6), (3)",
        "CREATE TABLE c (v int, g int GENERATED ALWAYS AS (v * 2) STORED REFERENCES p (k), t text GENERATED ALWAYS AS ('a' || v) STORED)",
        "INSERT INTO c (v) VALUES (1), (2), (3), (NULL)",
        "CREATE UNIQUE INDEX cx ON c ((g + 1))",
        "CREATE UNIQUE INDEX cl ON c ((lower(t)))",
        "CREATE TABLE p2 (id int, k int GENERATED ALWAYS AS (id * 2) STORED UNIQUE)",
        "INSERT INTO p2 (id) VALUES (1), (2)",
        "CREATE TABLE c2 (k int REFERENCES p2 (k))",
        "INSERT INTO c2 VALUES (4)",
    ], &[
        ("ALTER TABLE c ALTER COLUMN g SET EXPRESSION AS (v * 3)", "!23503 insert or update on table \"c\" violates foreign key constraint \"c_g_fkey\""),
        ("SELECT * FROM c ORDER BY v", "1|2|a1 / 2|4|a2 / 3|6|a3 / NULL|NULL|NULL"),
        ("DELETE FROM c WHERE v IN (2, 3)", ""),
        ("ALTER TABLE c ALTER COLUMN g SET EXPRESSION AS (v * 3)", ""),
        ("SELECT * FROM c ORDER BY v", "1|3|a1 / NULL|NULL|NULL"),
        ("INSERT INTO c (v) VALUES (5)", "!23503 insert or update on table \"c\" violates foreign key constraint \"c_g_fkey\""),
        ("INSERT INTO c (v) VALUES (2)", ""),
        ("SELECT v FROM c WHERE g + 1 = 4", "1"),
        ("ALTER TABLE c ALTER COLUMN t SET EXPRESSION AS ('B' || v)", ""),
        ("SELECT v, t FROM c WHERE lower(t) = 'b2'", "2|B2"),
        ("ALTER TABLE p2 ALTER COLUMN k SET EXPRESSION AS (id * 3)", "!23503 insert or update on table \"c2\" violates foreign key constraint \"c2_k_fkey\""),
        ("SELECT * FROM p2 ORDER BY id", "1|2 / 2|4"),
        ("ALTER TABLE p2 ALTER COLUMN k SET EXPRESSION AS (id * 4)", ""),
        ("SELECT * FROM p2 ORDER BY id", "1|4 / 2|8"),
        ("DELETE FROM p2 WHERE id = 2", ""),
        ("DELETE FROM p2 WHERE id = 1", "!23503 update or delete on table \"p2\" violates foreign key constraint \"c2_k_fkey\" on table \"c2\""),
    ])
    .await;
}

/// Two rows whose key in an index over an expression would be one after `SET
/// EXPRESSION` refuse it, and nothing is changed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_index_over_an_expression_is_asked_before_the_column_changes() {
    let db = db().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE c (v int, t text GENERATED ALWAYS AS ('a' || v) STORED)",
        "INSERT INTO c (v) VALUES (1), (2)",
        "CREATE UNIQUE INDEX cl ON c ((lower(t)))",
    ] {
        ok(&db, &mut s, sql).await;
    }
    let told = send(&db, &mut s, "ALTER TABLE c ALTER COLUMN t SET EXPRESSION AS (repeat('b', v - v + 1))").await.expect_err("two rows of one key");
    assert!(told.contains("23505") && !told.contains("__ux_"), "{told}");
    let rows = ok(&db, &mut s, "SELECT t FROM c ORDER BY v").await;
    assert_eq!(rows, vec![vec![Some("a1".to_string())], vec![Some("a2".to_string())]]);
}

/// `x LIKE ANY (array)`, `~ ALL` and their kin over a column, a call and a
/// subquery's rows, with PostgreSQL's three answers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_match_is_taken_over_the_array_of_a_row() {
    answers(&[
        "CREATE TABLE la (id int, s text, l text[], n int, a int[], c char(4))",
        "INSERT INTO la VALUES (1, 'abc', '{a%,z%}', 5, '{5,6}', 'ab'), (2, 'xyz', '{a%,NULL}', 7, '{5,NULL}', 'abcd'), (3, 'q', '{}', 1, '{}', NULL), (4, NULL, '{a}', NULL, '{1}', 'q'), (5, 'zz', NULL, 3, NULL, 'b')",
        "CREATE TABLE lb (p text, k int)",
        "INSERT INTO lb VALUES ('a%', 5), ('q', 1)",
    ], &[
        ("select id from la where s like any (l) order by id", "1"),
        ("select id, s like any (l) from la order by id", "1|t / 2|NULL / 3|f / 4|NULL / 5|NULL"),
        ("select id, s like all (l) from la order by id", "1|f / 2|f / 3|t / 4|NULL / 5|NULL"),
        ("select id, s not like any (l) from la order by id", "1|t / 2|t / 3|f / 4|NULL / 5|NULL"),
        ("select id, s not like all (l) from la order by id", "1|f / 2|NULL / 3|t / 4|NULL / 5|NULL"),
        ("select id, s ilike any (l) from la order by id", "1|t / 2|NULL / 3|f / 4|NULL / 5|NULL"),
        ("select id from la where s like any (array(select p from lb)) order by id", "1 / 3"),
        ("select id from la where s like any (select p from lb) order by id", "1 / 3"),
        ("select id from la where s like all (select p from lb) order by id", ""),
        ("select id from la where not s like any (l) order by id", "3"),
        ("select id from la where n = any (a) order by id", "1"),
        ("select id, n = any (a), n <> all (a) from la order by id", "1|t|f / 2|NULL|NULL / 3|f|t / 4|NULL|NULL / 5|NULL|NULL"),
        ("select id, n < any (a), n >= all (a) from la order by id", "1|t|f / 2|NULL|NULL / 3|f|t / 4|NULL|NULL / 5|NULL|NULL"),
        ("select id from la where n = any (array(select k from lb)) order by id", "1 / 3"),
        ("select id from la where n = any ((select array_agg(k) from lb)::int[]) order by id", "1 / 3"),
        ("select id from la where n = any ((select a from la where id = 1)::int[]) order by id", "1"),
        ("select id from la where s ~ any ('{^a,z$}') order by id", "1 / 2 / 5"),
        ("select id from la where s ~ any (l) order by id", ""),
        ("select id from la where s !~ all (array['^a','z$']) order by id", "3"),
        ("select id from la where s !~~ all (array['a%','z%']) order by id", "2 / 3"),
        ("select id from la where s ~~* any (array['A%','z%']) order by id", "1 / 5"),
        ("select x.id from la x join lb on x.s like any (x.l) order by 1", "1 / 1"),
        ("select x.id, lb.k from la x join lb on lb.k = any (x.a) order by 1", "1|5 / 2|5 / 4|1"),
        ("select x.id from la x left join lb on x.s like lb.p and lb.k = any(x.a) order by 1", "1 / 2 / 3 / 4 / 5"),
        ("select id from la where s like any (string_to_array('a%,q', ',')) order by id", "1 / 3"),
        ("select id from la where s like any (l || 'q'::text) order by id", "1 / 3"),
        ("select id from la where 'a%' = any (l) order by id", "1 / 2"),
        ("select 'abc' like any (array['x','a%']), 'abc' like any (null::text[]), 'abc' like all ('{}'::text[])", "t|NULL|t"),
        ("select count(*) filter (where s like any(l)) from la", "1"),
        ("select id, case when s like any (l) then 'y' else 'n' end from la order by id", "1|y / 2|n / 3|n / 4|n / 5|n"),
        ("select id from la where s like any (l) is null order by id", "2 / 4 / 5"),
        ("select id from la group by id, s, l having s like any (l) order by id", "1"),
        ("select id from la where s like any (values ('a%'), ('z%')) order by id", "1 / 5"),
        ("select id from la a where s like any (select p from lb b where b.k = a.n or b.k = a.id) order by id", "1 / 3"),
        ("select id from la a where exists (select 1 from la b where a.s like any (b.l)) order by id", "1 / 5"),
        ("select id from la where s like any ((select l from la where id = 1)::text[]) order by id", "1 / 5"),
        ("select id from la where s like any (select p from lb union all select 'zz') order by id", "1 / 3 / 5"),
        ("select id from la where s like any (select p from lb where k > 100) order by id", ""),
        ("select id from la where s not like all (select p from lb where k > 100) order by id", "1 / 2 / 3 / 4 / 5"),
        ("select id from la where s like any (select p from lb where p ~ any (l)) order by id", "1"),
        ("select id, c like any (array['ab', l[1]]), c like any (l) from la order by id", "1|t|t / 2|t|t / 3|NULL|f / 4|f|f / 5|NULL|NULL"),
        ("select id from la where c like all (array(select 'ab  '::text)) order by id", "1"),
        ("select id from la where s ~ any (l) order by id", ""),
        ("select id from la where s !~* all (string_to_array('^A,^Q', ',')) order by id", "2 / 5"),
        ("select id from la where s || 'x' ilike any (string_to_array('A%X', ',')) order by id", "1"),
        ("select id from la where s like any ('{{a%,b},{q,d}}') order by id", "1 / 3"),
        ("select x.id, lb.p from la x left join lb on lb.p like any (x.l) order by 1", "1|a% / 2|a% / 3|NULL / 4|NULL / 5|NULL"),
        ("select 'Abc' ilike any (l), l from la where id = 1", "t|{a%,z%}"),
        ("select id from la where n like any (l)", "!42883 operator does not exist: integer ~~ text"),
        ("select id from la where s like any (a)", "!42883 operator does not exist: text ~~ integer"),
        ("select id from la where s like any (n)", "!42809 op ANY/ALL (array) requires array on right side"),
        ("select id from la where s ~ any (string_to_array('[', ','))", "!2201B invalid regular expression: brackets [] not balanced"),
        ("with u as (update la set n = 9 where s like any (l) returning id) select * from u", "1"),
    ])
    .await;
    answers_once(&[
        "CREATE TABLE la (id int, s text, l text[], n int)",
        "INSERT INTO la VALUES (1, 'abc', '{a%,z%}', 5), (2, 'xyz', '{a%,NULL}', 7), (3, 'q', '{}', 1)",
        "CREATE TABLE lb (p text, k int)",
        "INSERT INTO lb VALUES ('a%', 5), ('q', 1)",
    ], &[
        ("update la set n = 9 where s like any (l) returning id", "1"),
        ("delete from la where s like any (l) returning id", "1"),
        ("delete from la where s like any (select p from lb) returning id", "3"),
    ])
    .await;
}

/// `c LIKE p` over a `character(n)` answers the same in a select list as in a
/// `WHERE`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_character_is_matched_with_its_blanks_in_a_select_list() {
    answers(&[
        "CREATE TABLE la (id int, c char(4), d char(2)){u}",
        "INSERT INTO la VALUES (1, 'ab', 'ab'), (2, 'abcd', 'a'), (3, NULL, 'x')",
    ], &[
        ("SELECT id, c LIKE 'ab', c NOT LIKE 'ab', c LIKE 'ab%', c ILIKE 'AB  ' FROM la ORDER BY id", "1|f|t|t|t / 2|f|t|t|f / 3|NULL|NULL|NULL|NULL"),
        ("SELECT id FROM la WHERE c LIKE 'ab'", ""),
        ("SELECT id FROM la WHERE c LIKE 'ab  '", "1"),
        ("SELECT id, CASE WHEN c LIKE 'ab' THEN 1 WHEN d LIKE '_' THEN 2 ELSE 3 END FROM la ORDER BY id", "1|3 / 2|3 / 3|3"),
        ("SELECT id, c LIKE '%b', c::text LIKE '%b', coalesce(c, d) LIKE 'x' FROM la ORDER BY id", "1|f|t|f / 2|f|f|f / 3|NULL|NULL|f"),
        ("SELECT count(*) FILTER (WHERE c LIKE 'ab') FROM la", "0"),
        ("SELECT id FROM la WHERE c ~ '^ab$'", ""),
        ("SELECT id FROM la WHERE c ~ '^ab  $'", "1"),
        ("SELECT id FROM la WHERE c !~ '^ab$' ORDER BY id", "1 / 2"),
        ("SELECT id, c ~ '^ab$', c !~ '^ab$', c ~* '^AB  $', c::text ~ '^ab$' FROM la ORDER BY id", "1|f|t|t|t / 2|f|t|f|f / 3|NULL|NULL|NULL|NULL"),
        ("SELECT id, c SIMILAR TO 'ab  ' FROM la ORDER BY id", "1|t / 2|f / 3|NULL"),
        ("SELECT id FROM la WHERE regexp_like(c, '^ab$')", "1"),
        ("SELECT count(*) FILTER (WHERE c ~ 'b$') FROM la", "0"),
        ("SELECT 'ab'::char(4) ~ '^ab$', 'ab'::char(4) ~ '^ab  $'", "f|t"),
    ])
    .await;
}

/// A column of another type than boolean is no condition: `WHERE n` is refused,
/// in a `DELETE` too, and not read as `n = 1`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_condition_is_a_boolean() {
    answers(&[
        "CREATE TABLE t (a int, b text, c numeric, d date, e bool, j jsonb, bb bigint, s smallint)",
        "INSERT INTO t VALUES (1, 'x', 1, '2024-01-01', true, 'true', 1, 1), (2, 't', 2.5, '2024-01-02', false, '{}', 0, 0), (0, '1', 2.5, '2024-01-02', NULL, '{}', 0, 0)",
    ], &[
        ("select a from t where e", "1"),
        ("select a from t where not e or a is null", "2"),
        ("select a from t where t.a", "!42804 argument of WHERE must be type boolean, not type integer"),
        ("select a from t where (a)", "!42804 argument of WHERE must be type boolean, not type integer"),
        ("select a from t where (a) and a > 0", "!42804 argument of AND must be type boolean, not type integer"),
        ("select a from t where a or e", "!42804 argument of OR must be type boolean, not type integer"),
        ("select a from t where a > 0 and s", "!42804 argument of AND must be type boolean, not type smallint"),
        ("select a from t where bb", "!42804 argument of WHERE must be type boolean, not type bigint"),
        ("select a from t where c", "!42804 argument of WHERE must be type boolean, not type numeric"),
        ("select a from t where d", "!42804 argument of WHERE must be type boolean, not type date"),
        ("select a from t where j", "!42804 argument of WHERE must be type boolean, not type jsonb"),
        ("select a from t where b and e", "!42804 argument of AND must be type boolean, not type text"),
        ("select a from t where not (a)", "!42804 argument of NOT must be type boolean, not type integer"),
        ("select a from t where not a and e", "!42804 argument of NOT must be type boolean, not type integer"),
        ("select x.a from t x join t y on x.a = y.a and x.s order by 1", "!42804 argument of AND must be type boolean, not type smallint"),
        ("select x.a from t x join t y on x.a = y.a where x.s order by 1", "!42804 argument of WHERE must be type boolean, not type smallint"),
        ("select x.a from t x join t y on x.s order by 1", "!42804 argument of JOIN/ON must be type boolean, not type smallint"),
        ("select x.a from t x, t y where x.a = y.a and x.s order by 1", "!42804 argument of AND must be type boolean, not type smallint"),
        ("select a from t where exists (select 1 from t y where y.a and y.a = t.a)", "!42804 argument of AND must be type boolean, not type integer"),
        ("select count(*) from t where a", "!42804 argument of WHERE must be type boolean, not type integer"),
        ("update t set b = 'q' where s", "!42804 argument of WHERE must be type boolean, not type smallint"),
        ("delete from t where bb", "!42804 argument of WHERE must be type boolean, not type bigint"),
        ("select a from t order by a", "0 / 1 / 2"),
        ("select a from t where bb is not true", "!42804 argument of IS NOT TRUE must be type boolean, not type bigint"),
        ("select a from t where e is not true order by 1", "0 / 2"),
        ("select a from t where a is true", "!42804 argument of IS TRUE must be type boolean, not type integer"),
    ])
    .await;
}

/// `x IN (a, b)` where the columns of the list are numbers of another type than
/// `x`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_list_of_columns_of_other_number_types_is_compared() {
    answers(&[
        "CREATE TABLE t (a int, c numeric, bb bigint, f float8, s smallint)",
        "INSERT INTO t VALUES (1, 1, 1, 1, 7), (2, 2.5, 0, 2.5, 7), (0, 2.5, 0, 0, 7), (NULL, 2.5, 3, NULL, 7)",
    ], &[
        ("SELECT a FROM t WHERE c IN (a) ORDER BY 1", "1"),
        ("SELECT a FROM t WHERE c IN ((a)) ORDER BY 1", "1"),
        ("SELECT a FROM t WHERE c IN (a, bb) ORDER BY 1", "1"),
        ("SELECT a FROM t WHERE c NOT IN ((a), (bb)) ORDER BY 1", "0 / 2"),
        ("SELECT a FROM t WHERE NOT (c IN (a, bb)) ORDER BY 1", "0 / 2"),
        ("SELECT a FROM t WHERE f IN ((c)) ORDER BY 1", "1 / 2"),
        ("SELECT a FROM t WHERE c IN ((a), 2.5) ORDER BY 1", "0 / 1 / 2 / NULL"),
        ("SELECT a FROM t WHERE c IN (a, -2.5) ORDER BY 1", "1"),
        ("SELECT a FROM t WHERE c IN (a, NULL) ORDER BY 1", "1"),
        ("SELECT a FROM t WHERE c NOT IN (a, 7) AND f > 0 ORDER BY 1", "2"),
        ("SELECT x.a, y.a FROM t x JOIN t y ON x.c IN (y.a, y.bb) ORDER BY 1, 2", "1|1"),
        ("SELECT a FROM t WHERE bb IN (s, a, c) ORDER BY 1", "0 / 1"),
    ])
    .await;
}

/// A dropped column's type is not that of the one added under its name.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_column_made_again_as_a_boolean_is_a_condition() {
    answers(&[
        "CREATE TABLE dz (id int, flag int, n text)",
        "INSERT INTO dz VALUES (1, 1, 'x')",
        "ALTER TABLE dz DROP COLUMN flag",
        "ALTER TABLE dz ADD COLUMN flag boolean DEFAULT true",
        "ALTER TABLE dz DROP COLUMN n",
        "ALTER TABLE dz ADD COLUMN n numeric DEFAULT 1",
    ], &[
        ("SELECT id FROM dz WHERE flag", "1"),
        ("SELECT id FROM dz WHERE NOT flag", ""),
        ("SELECT id FROM dz WHERE flag IS TRUE AND n IN (id, 7)", "1"),
    ])
    .await;
}

/// A key between an integer and a `numeric` is of numbers, not of their texts.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_computed_key_is_compared_as_a_number() {
    answers_once(&[
        "CREATE TABLE np (k numeric(6,2) PRIMARY KEY)",
        "INSERT INTO np VALUES (2), (3), (4)",
        "CREATE TABLE nc (v int, g int GENERATED ALWAYS AS (v * 2) STORED REFERENCES np (k))",
        "INSERT INTO nc (v) VALUES (1)",
    ], &[
        ("ALTER TABLE nc ALTER COLUMN g SET EXPRESSION AS (v * 3)", ""),
        ("SELECT v, g FROM nc", "1|3"),
        ("ALTER TABLE nc ALTER COLUMN g SET EXPRESSION AS (v * 5)", "!23503 insert or update on table \"nc\" violates foreign key constraint \"nc_g_fkey\""),
    ])
    .await;
}

/// `TRUNCATE … RESTART IDENTITY` tells of a sequence it leaves as it is, also
/// where the table was renamed since.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_sequence_that_is_not_restarted_is_told() {
    use tokio::io::AsyncReadExt;
    let db = db().await;
    let mut s = session(&db);
    for sql in [
        "CREATE SEQUENCE r_id_seq",
        "CREATE SEQUENCE apart",
        "CREATE TABLE r (id int DEFAULT nextval('r_id_seq') NOT NULL, a int DEFAULT nextval('apart'))",
        "ALTER SEQUENCE r_id_seq OWNED BY r.id",
        "ALTER TABLE r RENAME TO r2",
    ] {
        ok(&db, &mut s, sql).await;
    }
    Box::pin(super::handle_simple_query(&db, &mut s.state, &mut s.server, "TRUNCATE r2 RESTART IDENTITY")).await.unwrap();
    let mut told = Vec::new();
    loop {
        let kind = s.client.read_u8().await.unwrap();
        let mut body = vec![0u8; s.client.read_i32().await.unwrap() as usize - 4];
        s.client.read_exact(&mut body).await.unwrap();
        match kind {
            b'N' | b'E' => told.push(String::from_utf8_lossy(&body).into_owned()),
            b'Z' => break,
            _ => {}
        }
    }
    assert!(told.len() == 1 && told[0].contains("sequence \"r_id_seq\" was not restarted"), "{told:?}");
}

/// A `DROP TABLE` that is refused leaves what belongs to the table.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_drop_leaves_what_belongs_to_the_table() {
    answers_once(&[
        "CREATE ROLE rd_reader",
        "CREATE SEQUENCE dq INCREMENT 5",
        "CREATE TABLE dp (id int PRIMARY KEY DEFAULT nextval('dq'), v int)",
        "ALTER SEQUENCE dq OWNED BY dp.id",
        "CREATE TABLE dl (v int)",
        "GRANT SELECT ON dp TO rd_reader",
        "GRANT SELECT ON dl TO rd_reader",
        "CREATE POLICY mine ON dp USING (v > 0)",
        "CREATE FUNCTION df() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO dl VALUES (NEW.v); RETURN NEW; END $$",
        "CREATE TRIGGER dt AFTER INSERT ON dp FOR EACH ROW EXECUTE FUNCTION df()",
        "CREATE TABLE dc (a int REFERENCES dp (id))",
        "CREATE VIEW dv AS SELECT v FROM dl",
    ], &[
        ("DROP TABLE dl", "!2BP01 cannot drop table dl because other objects depend on it: view dv depends on table dl (use DROP ... CASCADE to drop the dependent objects too)"),
        ("DROP TABLE dc, nosuch", "!42P01 table \"nosuch\" does not exist"),
        ("SELECT count(*) FROM pg_class WHERE relname = 'dc'", "1"),
        ("SELECT has_table_privilege('rd_reader', 'dl', 'select')", "t"),
        ("DROP TABLE dp", "!2BP01 cannot drop table dp because other objects depend on it: constraint dc_a_fkey on table dc depends on table dp (HINT: use DROP ... CASCADE to drop the dependent objects too)"),
        ("SELECT has_table_privilege('rd_reader', 'dp', 'select')", "t"),
        ("SELECT polname FROM pg_policy", "mine"),
        ("INSERT INTO dp (v) VALUES (7), (8) RETURNING id", "1 / 6"),
        ("SELECT v FROM dl ORDER BY v", "7 / 8"),
        ("SELECT increment_by FROM pg_sequences WHERE sequencename = 'dq'", "5"),
        ("DROP TABLE dc, dp", ""),
        ("SELECT nextval('dq')", "!42P01 relation \"dq\" does not exist"),
    ])
    .await;
}

/// A sequence that a column owns follows its name, and goes with it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_sequence_goes_with_the_column_that_owns_it() {
    answers_once(&[
        "CREATE SEQUENCE s4 INCREMENT 5",
        "CREATE TABLE t4 (id int DEFAULT nextval('s4'), v int)",
        "ALTER SEQUENCE s4 OWNED BY t4.id",
        "ALTER TABLE t4 RENAME COLUMN id TO k",
        "CREATE SEQUENCE s6",
        "CREATE TABLE t6 (id int DEFAULT nextval('s6'), v int)",
        "ALTER SEQUENCE s6 OWNED BY t6.v",
    ], &[
        ("SELECT pg_get_serial_sequence('t4', 'k')", "public.s4"),
        ("BEGIN", ""),
        ("ALTER TABLE t4 DROP COLUMN k", ""),
        ("SELECT nextval('s4')", "!42P01 relation \"s4\" does not exist"),
        ("ROLLBACK", ""),
        ("INSERT INTO t4 (v) VALUES (1), (2) RETURNING k", "1 / 6"),
        ("ALTER TABLE t4 DROP COLUMN k", ""),
        ("SELECT count(*) FROM pg_sequences WHERE sequencename = 's4'", "0"),
        // Read by another column still: it stays. (PostgreSQL asks for CASCADE.)
        ("ALTER TABLE t6 DROP COLUMN v", ""),
        ("INSERT INTO t6 DEFAULT VALUES RETURNING id", "1"),
    ])
    .await;
}

/// A generated column's functions are given the type of a column that is
/// NULL: `extract(hour from ev)` refused every row without an `ev`.
/// Mutation: `generated::typed_null` answers `None`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_generated_column_reads_a_null_as_its_columns_type() {
    let read = "SELECT id, eh, dy, th, ih, al, jt, fa, bl, dn FROM gn ORDER BY id";
    answers_once(&[
        "CREATE TABLE gn (id int, ev timestamptz, d date, t time, i interval, a int[], j jsonb, ip inet, b bytea, \
         eh int GENERATED ALWAYS AS (extract(hour from ev at time zone 'UTC')) STORED, dy int GENERATED ALWAYS AS (extract(year from d)) STORED, \
         th int GENERATED ALWAYS AS (extract(hour from t)) STORED, ih int GENERATED ALWAYS AS (date_part('hour', i)) STORED, \
         al int GENERATED ALWAYS AS (coalesce(array_length(a, 1), 0)) STORED, jt text GENERATED ALWAYS AS (coalesce(jsonb_typeof(j), 'none')) STORED, \
         fa int GENERATED ALWAYS AS (family(ip)) STORED, bl int GENERATED ALWAYS AS (length(b)) STORED, dn boolean GENERATED ALWAYS AS (d IS NULL) STORED){u}",
        "INSERT INTO gn (id) VALUES (1)",
        "INSERT INTO gn (id, ev, d) VALUES (2, NULL, '2026-07-01'), (3, '2026-07-01 05:00+00', NULL)",
        "INSERT INTO gn (id, t, i, a, j, ip, b) SELECT 4, '07:30'::time, '3 hours'::interval, ARRAY[1,2], '[1]'::jsonb, '10.0.0.1'::inet, '\\x0102'::bytea",
    ], &[
        (read, "1|NULL|NULL|NULL|NULL|0|none|NULL|NULL|t / 2|NULL|2026|NULL|NULL|0|none|NULL|NULL|f / 3|5|NULL|NULL|NULL|0|none|NULL|NULL|t / 4|NULL|NULL|7|3|2|array|4|2|t"),
        ("UPDATE gn SET ev = NULL, d = NULL WHERE id IN (2, 3)", ""),
        ("UPDATE gn SET t = NULL, i = NULL, a = NULL, j = NULL, ip = NULL, b = NULL WHERE id = 4", ""),
        (read, "1|NULL|NULL|NULL|NULL|0|none|NULL|NULL|t / 2|NULL|NULL|NULL|NULL|0|none|NULL|NULL|t / 3|NULL|NULL|NULL|NULL|0|none|NULL|NULL|t / 4|NULL|NULL|NULL|NULL|0|none|NULL|NULL|t"),
        ("SET TIME ZONE 'Europe/Sofia'", ""),
        ("UPDATE gn SET d = '2025-01-01' WHERE id = 2", ""),
        ("UPDATE gn SET d = NULL, ev = NULL WHERE id = 2", ""),
        ("SELECT id, eh, dy, dn FROM gn WHERE id = 2", "2|NULL|NULL|t"),
    ])
    .await;
}

/// `MERGE INTO public.t` writes the permanent table beside a temporary one of
/// its name; it wrote the temporary one. Mutation: `target_text` gives the
/// bare name.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_merge_into_a_table_with_its_schema_passes_a_temporary_one_by() {
    let (of_public, of_temp) = ("SELECT * FROM public.bo ORDER BY id", "SELECT * FROM bo ORDER BY id");
    answers_once(&[
        "CREATE TABLE bo (id int PRIMARY KEY, v int){u}",
        "INSERT INTO bo VALUES (1, 10), (2, 20), (3, 30)",
        "CREATE TEMP TABLE bo (id int PRIMARY KEY, v int)",
        "INSERT INTO bo VALUES (1, 1), (2, 2), (9, 9)",
    ], &[
        ("MERGE INTO public.bo p USING bo s ON p.id = s.id WHEN MATCHED AND s.id = 1 THEN DELETE WHEN MATCHED THEN UPDATE SET v = s.v WHEN NOT MATCHED THEN INSERT VALUES (s.id, s.v)", ""),
        (of_public, "2|2 / 3|30 / 9|9"),
        (of_temp, "1|1 / 2|2 / 9|9"),
        ("MERGE INTO public.bo USING (VALUES (3, 5)) AS s(k, n) ON bo.id = s.k WHEN MATCHED THEN UPDATE SET v = bo.v + s.n RETURNING bo.id, bo.v", "3|35"),
        ("MERGE INTO bo USING (VALUES (9, 5)) AS s(k, n) ON bo.id = s.k WHEN MATCHED THEN UPDATE SET v = bo.v + s.n RETURNING bo.id, bo.v", "9|14"),
        ("MERGE INTO pg_temp.bo x USING (VALUES (1)) AS s(k) ON x.id = s.k WHEN MATCHED THEN DELETE", ""),
        ("WITH m AS (MERGE INTO public.bo p USING bo s ON p.id = s.id WHEN MATCHED THEN DELETE RETURNING p.id) SELECT * FROM m ORDER BY id", "2 / 9"),
        (of_public, "3|35"),
        (of_temp, "2|2 / 9|14"),
    ])
    .await;
}
