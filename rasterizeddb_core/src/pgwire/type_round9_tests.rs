//! What a function is given and gives, the values a table is filled with when
//! it gets a serial or an identity column, and the forms PostgreSQL answers
//! that were refused. Every answer is PostgreSQL 18's, written as in
//! `type_round_tests`.

use super::feature_round_tests::{db, ok, q};
use super::owner_tests::session;
use super::type_round_tests::{answers, answers_in, said, storages};
use super::untyped_param_tests::bound;

const OF_ANY_LENGTH: &[&str] = &[
    "CREATE TABLE c1 (id int, c char(5), v varchar(9), t text){u}",
    "INSERT INTO c1 VALUES (1, 'ab', 'ab', 'ab'), (2, 'abcde', 'abcdefg', 'ab '), (3, 'q', NULL, NULL)",
    "CREATE FUNCTION f1(char(3)) RETURNS text LANGUAGE sql AS $$ SELECT '['||$1||']' $$",
    "CREATE FUNCTION f2(text) RETURNS char(3) LANGUAGE sql AS $$ SELECT $1 $$",
    "CREATE FUNCTION f3(char) RETURNS int LANGUAGE sql AS $$ SELECT octet_length($1) $$",
    "CREATE FUNCTION f4(char) RETURNS char LANGUAGE sql AS $$ SELECT $1 $$",
    "CREATE FUNCTION q6(a character(3)) RETURNS bool LANGUAGE sql AS $$ SELECT a = 'ab' $$",
    "CREATE FUNCTION q7(a char(3)) RETURNS SETOF int LANGUAGE sql AS $$ SELECT id FROM c1 WHERE c = a $$",
    "CREATE FUNCTION p1(a char(3)) RETURNS text LANGUAGE plpgsql AS $$ BEGIN RETURN '['||a||']'||octet_length(a)||'/'||length(a); END $$",
    "CREATE FUNCTION p2(a text) RETURNS char(3) LANGUAGE plpgsql AS $$ BEGIN RETURN a; END $$",
    "CREATE FUNCTION p7(a char(3)) RETURNS SETOF int LANGUAGE plpgsql AS $$ BEGIN RETURN QUERY SELECT id FROM c1 WHERE c = a; END $$",
    "CREATE FUNCTION p8(a char) RETURNS int LANGUAGE plpgsql AS $$ DECLARE r int; BEGIN SELECT id INTO r FROM c1 WHERE c = a; RETURN r; END $$",
];

/// A length in a function's declaration is none: the value is kept whole, its
/// blanks are shown and count for nothing in a comparison.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_function_s_char_has_no_length() {
    answers(OF_ANY_LENGTH, &[
        ("SELECT f1('abcdef'), f1('a'), f1('a   ')", "[abcdef]|[a]|[a]"),
        ("SELECT '['||f2('abcdef')||']', octet_length(f2('a')), octet_length(f2('a   '))", "[abcdef]|1|4"),
        ("SELECT f3('abcdef'), f3('a'), f3('a   '), f3('')", "6|1|4|0"),
        ("SELECT f4('abcdef'), octet_length(f4('a   '))", "abcdef|4"),
        ("SELECT p1('abcdef'), p1('a'), p1('a   ')", "[abcdef]6/6|[a]1/1|[a]4/1"),
        ("SELECT '['||p2('abcdef')||']', octet_length(p2('a')), octet_length(p2('a   '))", "[abcdef]|1|4"),
        ("SELECT f2('ab  '), p2('ab  '), f4('ab  ')", "ab  |ab  |ab  "),
        ("SELECT id, f1(c), f3(c), octet_length(f2(c)) FROM c1 ORDER BY id", "1|[ab]|5|2 / 2|[abcde]|5|5 / 3|[q]|5|1"),
        ("SELECT f4(c) FROM c1 ORDER BY id", "ab    / abcde / q    "),
        ("SELECT q6('ab   '), q6('ab'), q6('abc')", "t|t|f"),
        ("SELECT * FROM q7('ab     ')", "1"),
        ("SELECT * FROM q7('abcde')", "2"),
        ("SELECT * FROM p7('ab     ')", "1"),
        ("SELECT * FROM p7('abcde')", "2"),
        ("SELECT p8('ab       '), p8('abcde'), p8('abcd')", "1|2|NULL"),
        ("SELECT id FROM c1 WHERE f2(v) = c ORDER BY id", "1"),
        ("SELECT id FROM c1 WHERE f2(v) = v ORDER BY id", "1 / 2"),
        ("SELECT id FROM c1 WHERE v = f2('ab  ')", "1"),
        ("SELECT f2(x), count(*) FROM (VALUES ('ab'), ('ab')) t(x) GROUP BY 1", "ab|2"),
        ("SELECT f1(NULL), p1(NULL), f3(NULL)", "NULL|NULL|NULL"),
    ])
    .await;
}

/// A constant cast to `character(n)` beside a column that is none.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_padded_constant_finds_the_rows_of_another_text_column() {
    let rows = &[
        "CREATE TABLE vt (id int, v varchar(9), t text, c char(5)){u}",
        "INSERT INTO vt VALUES (1, 'ab', 'ab', 'ab'), (2, 'ab ', 'ab ', 'ab '), (3, 'abc', 'abc', 'abc')",
    ];
    answers(rows, &[
        ("SELECT id FROM vt WHERE v = 'ab  '::bpchar ORDER BY id", "1 / 2"),
        ("SELECT id FROM vt WHERE v = 'ab'::bpchar ORDER BY id", "1 / 2"),
        ("SELECT id FROM vt WHERE v = 'abcde'::char(3) ORDER BY id", "3"),
        ("SELECT id FROM vt WHERE v <> 'ab  '::bpchar ORDER BY id", "3"),
        ("SELECT id FROM vt WHERE v < 'ab  '::bpchar ORDER BY id", ""),
        ("SELECT id FROM vt WHERE t = 'ab  '::bpchar ORDER BY id", "1"),
        ("SELECT id FROM vt WHERE 'ab  '::char(5) = v ORDER BY id", "1 / 2"),
        ("SELECT id FROM vt WHERE v = 'ab  '::char(5) ORDER BY id", "1 / 2"),
        ("SELECT id FROM vt WHERE v IN ('ab  '::char(5)) ORDER BY id", "1 / 2"),
        ("SELECT id FROM vt WHERE (v, id) = ('ab  '::char(5), 2)", "2"),
        ("SELECT id FROM vt WHERE NOT v = 'ab  '::char(5) ORDER BY id", "3"),
        ("SELECT id FROM vt WHERE t = 'ab  '::char(5) ORDER BY id", "1"),
        ("SELECT id FROM vt WHERE 'ab'::char(5) LIKE 'ab' ORDER BY id", ""),
        ("SELECT id FROM vt WHERE ('ab'::char(5)) LIKE 'ab ' || '%' ORDER BY id LIMIT 1", "1"),
        ("SELECT id FROM vt WHERE v IS DISTINCT FROM 'ab'::char(5) ORDER BY id", "3"),
        ("SELECT id FROM vt WHERE c = 'ab  '::char(5) ORDER BY id", "1 / 2"),
        ("SELECT id FROM vt WHERE c = 'ab  '::bpchar ORDER BY id", "1 / 2"),
        ("SELECT id FROM vt WHERE v = 'ab  '::varchar ORDER BY id", ""),
        ("SELECT id FROM vt WHERE v IN ('ab  '::bpchar) ORDER BY id", "1 / 2"),
        ("SELECT id FROM vt WHERE v IN ('ab  '::bpchar, 'abc'::bpchar) ORDER BY id", "1 / 3"),
        ("SELECT id FROM vt WHERE v BETWEEN 'ab  '::bpchar AND 'ab'::bpchar ORDER BY id", "1 / 2"),
    ])
    .await;
}

/// Runs each statement of `steps` once, in order, over each of `storages`,
/// and compares its answer.
async fn steps_in(storages: &[&str], steps: &[(&str, &str)]) {
    let mut wrong = Vec::new();
    for using in storages {
        let db = db().await;
        let mut s = session(&db);
        for (sql, expected) in steps {
            let got = said(q(&db, &mut s, &sql.replace("{u}", using)).await);
            if got != *expected {
                wrong.push(format!("[{using}] {sql}\n  expected {expected}\n  got      {got}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// The rows there are get their numbers, and the sequence goes on after them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_added_column_numbers_the_rows() {
    let always = "!428C9 cannot insert a non-DEFAULT value into column \"g\"";
    steps_in(&storages(), &[
        ("CREATE TABLE sr (a int, b text){u}", ""),
        ("INSERT INTO sr VALUES (1, 'x'), (2, 'y'), (3, 'z')", ""),
        ("ALTER TABLE sr ADD COLUMN s serial", ""),
        ("SELECT count(DISTINCT s), min(s), max(s) FROM sr", "3|1|3"),
        ("INSERT INTO sr (a) VALUES (4) RETURNING s", "4"),
        ("ALTER TABLE sr ADD g bigint GENERATED ALWAYS AS IDENTITY, ADD COLUMN n text DEFAULT 'n', ADD CONSTRAINT sr_c CHECK (g > 0)", ""),
        ("SELECT count(DISTINCT g), min(g), max(g), max(n) FROM sr", "4|1|4|n"),
        ("INSERT INTO sr (a) VALUES (5) RETURNING s, g", "5|5"),
        ("INSERT INTO sr (a, g) VALUES (6, 1)", always),
        ("ALTER TABLE sr ADD d smallint GENERATED BY DEFAULT AS IDENTITY", ""),
        ("INSERT INTO sr (a, d) VALUES (6, 100) RETURNING s, g, d", "6|6|100"),
        ("BEGIN", ""),
        ("ALTER TABLE sr ADD r smallserial", ""),
        ("INSERT INTO sr (a) VALUES (7) RETURNING r", "7"),
        ("ROLLBACK", ""),
        ("SELECT r FROM sr", "!42703 column \"r\" does not exist"),
        // Its sequence goes with the column, and the name is free again.
        ("ALTER TABLE sr DROP COLUMN s", ""),
        ("ALTER TABLE sr ADD s bigserial", ""),
        ("SELECT count(DISTINCT s), min(s), max(s), pg_typeof(max(s)) FROM sr", "6|1|6|bigint"),
        ("SELECT pg_get_serial_sequence('sr', 's'), pg_get_serial_sequence('sr', 'g')", "public.sr_s_seq|public.sr_g_seq"),
        // All of a statement or nothing.
        ("ALTER TABLE sr ADD q serial, ADD CONSTRAINT bad CHECK (q > 3)", "!23514 check constraint \"bad\" of relation \"sr\" is violated by some row"),
        ("SELECT q FROM sr", "!42703 column \"q\" does not exist"),
        ("SELECT nextval('sr_q_seq')", "!42P01 relation \"sr_q_seq\" does not exist"),
        ("ALTER TABLE sr ADD COLUMN IF NOT EXISTS s serial", ""),
        ("ALTER TABLE sr ADD COLUMN s serial", "!42701 column \"s\" of relation \"sr\" already exists"),
        ("ALTER TABLE sr ADD z serial DEFAULT 5", "!42601 multiple default values specified for column \"z\" of table \"sr\""),
        ("ALTER TABLE nope ADD z serial", "!42P01 relation \"nope\" does not exist"),
        ("ALTER TABLE IF EXISTS nope ADD z serial", ""),
        (
            "SELECT column_name, is_identity, identity_generation, is_nullable, data_type FROM information_schema.columns WHERE table_name = 'sr' ORDER BY 1",
            "a|NO|NULL|YES|integer / b|NO|NULL|YES|text / d|YES|BY DEFAULT|NO|smallint / g|YES|ALWAYS|NO|bigint / n|NO|NULL|YES|text / s|NO|NULL|NO|bigint",
        ),
    ])
    .await;
}

/// A partitioned table numbers the rows of all its partitions together.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_added_column_numbers_the_rows_of_every_partition() {
    steps_in(&[""], &[
        ("CREATE TABLE srp (a int, b text) PARTITION BY RANGE (a)", ""),
        ("CREATE TABLE srp1 PARTITION OF srp FOR VALUES FROM (0) TO (10)", ""),
        ("CREATE TABLE srp2 PARTITION OF srp FOR VALUES FROM (10) TO (20)", ""),
        ("INSERT INTO srp VALUES (1, 'x'), (11, 'y'), (12, 'z')", ""),
        ("ALTER TABLE srp ADD s serial, ADD g int GENERATED BY DEFAULT AS IDENTITY", ""),
        ("SELECT count(DISTINCT s), max(s), count(DISTINCT g), max(g) FROM srp", "3|3|3|3"),
        ("INSERT INTO srp (a) VALUES (2), (13)", ""),
        ("SELECT count(DISTINCT s), max(s), count(DISTINCT g), max(g) FROM srp", "5|5|5|5"),
        ("ALTER TABLE srp1 ADD z serial", "!42809 cannot add column to a partition"),
        ("CREATE TABLE pk (a int)", ""),
        ("INSERT INTO pk VALUES (7), (8)", ""),
        ("ALTER TABLE pk ADD id serial PRIMARY KEY", ""),
        ("INSERT INTO pk VALUES (9) RETURNING id", "3"),
        ("SELECT count(DISTINCT id) FROM pk", "3"),
    ])
    .await;
}

/// Nodes that run the statement again would each number the rows their own
/// way: refused before anything is written, but for a table without rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replicated_table_with_rows_is_not_numbered() {
    use crate::replication::config::{PeerConfig, ReplicationConfig, SyncMode};
    let (socket, port) = crate::replication::test_support::listener();
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE rn (a int)").await;
    ok(&db, &mut s, "CREATE TABLE re (a int)").await;
    ok(&db, &mut s, "INSERT INTO rn VALUES (1), (2)").await;
    let second = std::time::Duration::from_millis(200);
    let config = ReplicationConfig {
        node_id: 1,
        listen_port: port,
        listen_addr: "127.0.0.1".to_string(),
        sync_mode: SyncMode::Async,
        ack_timeout: second,
        connect_timeout: second,
        peers: vec![PeerConfig::new("ghost", "127.0.0.1:1".to_string())],
        ..Default::default()
    };
    db.replication.set_config(config).unwrap();
    db.replication.serve_on(socket);
    crate::core::database::Database::start_replication(db.clone()).unwrap();
    for what in ["ADD s serial", "ADD g int GENERATED ALWAYS AS IDENTITY", "ADD x int, ADD s bigserial"] {
        let got = said(q(&db, &mut s, &format!("ALTER TABLE rn {what}")).await);
        assert!(got.starts_with("!0A000 adding a serial or identity column to \"rn\""), "{what}: {got}");
        assert_eq!(said(q(&db, &mut s, "SELECT * FROM rn ORDER BY a").await), "1 / 2", "{what}");
    }
    // A block whose snapshot is older than the rows does not take it for empty.
    ok(&db, &mut s, "CREATE TABLE ro (a int)").await;
    let mut other = session(&db);
    ok(&db, &mut s, "BEGIN ISOLATION LEVEL REPEATABLE READ").await;
    ok(&db, &mut s, "SELECT count(*) FROM ro").await;
    ok(&db, &mut other, "INSERT INTO ro VALUES (1), (2)").await;
    let got = said(q(&db, &mut s, "ALTER TABLE ro ADD g int GENERATED ALWAYS AS IDENTITY").await);
    assert!(got.starts_with("!0A000 adding a serial or identity column to \"ro\""), "{got}");
    ok(&db, &mut s, "ROLLBACK").await;
    ok(&db, &mut s, "ALTER TABLE re ADD g int GENERATED ALWAYS AS IDENTITY, ADD s serial").await;
    assert_eq!(said(q(&db, &mut s, "INSERT INTO re (a) VALUES (5) RETURNING g, s").await), "1|1");
}

/// The statement is the table owner's, in these forms as in any other.
#[tokio::test(flavor = "multi_thread")]
async fn only_the_owner_numbers_a_table() {
    let db = db().await;
    let mut s = session(&db);
    for sql in ["CREATE ROLE r9t_n", "CREATE TABLE ow (a int NOT NULL)", "CREATE UNIQUE INDEX ow_i ON ow (a)", "GRANT SELECT ON ow TO r9t_n"] {
        ok(&db, &mut s, sql).await;
    }
    let owner = s.state.principal.clone();
    s.state.principal = super::Principal { name: "r9t_n".to_string(), superuser: false, authenticated: true };
    for what in [
        "ADD s serial",
        "ADD g int GENERATED ALWAYS AS IDENTITY",
        "ADD CONSTRAINT ow_k UNIQUE USING INDEX ow_i",
        "ADD CONSTRAINT ow_k PRIMARY KEY USING INDEX ow_i",
    ] {
        assert_eq!(said(q(&db, &mut s, &format!("ALTER TABLE ow {what}")).await), "!42501 must be owner of table ow", "{what}");
    }
    s.state.principal = owner;
    ok(&db, &mut s, "ALTER TABLE ow ADD s serial").await;
    ok(&db, &mut s, "ALTER TABLE ow ADD CONSTRAINT ow_k UNIQUE USING INDEX ow_i").await;
}

/// A `json` and a `jsonb` have no type in common, and arrays only where their
/// elements do.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_json_and_a_jsonb_are_no_one_column() {
    let rows = &[
        "CREATE TABLE jj (a json, b jsonb, t text){u}",
        r#"INSERT INTO jj VALUES ('{"a":1}', '{"a":2}', 'x')"#,
        "CREATE TABLE arrs (i int[], n numeric[], t text[]){u}",
        "INSERT INTO arrs VALUES ('{1}', '{2.5}', '{x}')",
    ];
    let to_json = "!42846 UNION could not convert type jsonb to json";
    let to_jsonb = "!42846 UNION could not convert type json to jsonb";
    answers(rows, &[
        ("SELECT NULL::json UNION ALL SELECT NULL::jsonb", to_json),
        ("SELECT '1'::json UNION ALL SELECT NULL::jsonb", to_json),
        ("SELECT NULL::json UNION ALL SELECT '1'::json", "NULL / 1"),
        ("SELECT a FROM jj UNION ALL SELECT b FROM jj", to_json),
        ("SELECT b FROM jj UNION ALL SELECT a FROM jj", to_jsonb),
        ("SELECT a FROM jj UNION ALL SELECT NULL::jsonb", to_json),
        ("SELECT b FROM jj UNION ALL SELECT NULL::json", to_jsonb),
        ("SELECT '{}'::json UNION ALL SELECT '{}'::jsonb", to_json),
        ("SELECT b FROM jj UNION ALL SELECT '3'::json", to_jsonb),
        ("SELECT json_agg(a) FROM jj UNION ALL SELECT jsonb_agg(b) FROM jj", to_json),
        ("SELECT a FROM jj UNION ALL SELECT (SELECT b FROM jj)", to_json),
        ("SELECT a FROM jj UNION ALL SELECT '3'", "{\"a\":1} / 3"),
        ("SELECT a FROM jj UNION ALL SELECT to_json(1)", "{\"a\":1} / 1"),
        ("SELECT b FROM jj UNION ALL SELECT b->'a' FROM jj", "{\"a\": 2} / 2"),
        ("SELECT b FROM jj UNION ALL SELECT NULL::jsonb", "{\"a\": 2} / NULL"),
        ("SELECT i FROM arrs UNION ALL SELECT t FROM arrs", "!42846 UNION could not convert type text[] to integer[]"),
        ("SELECT i FROM arrs UNION ALL SELECT NULL::text[]", "!42846 UNION could not convert type text[] to integer[]"),
        ("SELECT t FROM arrs UNION ALL SELECT '{y}'::varchar[]", "{x} / {y}"),
    ])
    .await;
}

/// A function's rows have the names it gives them, never those of its query.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_names_of_a_function_s_query_are_its_own() {
    let functions = &[
        "CREATE TABLE i5t (id int, v text){u}",
        "INSERT INTO i5t VALUES (1, 'a'), (2, 'b')",
        "CREATE TABLE one (w text){u}",
        "INSERT INTO one VALUES ('p'), ('q')",
        "CREATE FUNCTION sqs(int) RETURNS SETOF text LANGUAGE sql AS $$ SELECT v FROM i5t WHERE id = $1 $$",
        "CREATE FUNCTION sqt(a int) RETURNS TABLE (x text, y int) LANGUAGE sql AS $$ SELECT v, id FROM i5t WHERE id >= a ORDER BY id DESC $$",
        "CREATE FUNCTION sc(int) RETURNS SETOF text LANGUAGE sql AS $$ SELECT v::text FROM i5t WHERE id = $1 $$",
        "CREATE FUNCTION sst() RETURNS SETOF text LANGUAGE sql AS $$ SELECT * FROM one ORDER BY w $$",
        "CREATE FUNCTION sv() RETURNS SETOF int LANGUAGE sql AS $$ VALUES (1), (2) $$",
        "CREATE FUNCTION su() RETURNS SETOF text LANGUAGE sql AS $$ SELECT w FROM one UNION ALL SELECT v FROM i5t $$",
        "CREATE FUNCTION sq1(int) RETURNS text LANGUAGE sql AS $$ SELECT v FROM i5t WHERE id = $1 $$",
    ];
    let no_v = "!42703 column \"v\" does not exist";
    answers(functions, &[
        ("SELECT v FROM sqs(1)", no_v),
        ("SELECT sqs FROM sqs(1)", "a"),
        ("SELECT count(v) FROM sqs(1)", no_v),
        ("SELECT * FROM sqs(1) WHERE v = 'a'", no_v),
        ("SELECT * FROM sqs(1) WHERE sqs = 'a'", "a"),
        ("SELECT v FROM sqt(1)", no_v),
        ("SELECT x, y FROM sqt(1) ORDER BY y", "a|1 / b|2"),
        ("SELECT v FROM sq1(1)", no_v),
        ("SELECT v FROM sc(1)", no_v),
        ("SELECT sc FROM sc(1)", "a"),
        ("SELECT w FROM sst()", "!42703 column \"w\" does not exist"),
        ("SELECT sst FROM sst() ORDER BY 1", "p / q"),
        ("SELECT column1 FROM sv()", "!42703 column \"column1\" does not exist"),
        ("SELECT sv FROM sv() ORDER BY 1", "1 / 2"),
        ("SELECT w FROM su()", "!42703 column \"w\" does not exist"),
        ("SELECT su FROM su() ORDER BY 1", "a / b / p / q"),
        // `v` is the table's, the function has none.
        ("SELECT t.id, v FROM i5t t, sqs(t.id) ORDER BY 1", "1|a / 2|b"),
        ("SELECT t.id, x, y FROM i5t t, sqt(t.id) ORDER BY 1, 3", "1|a|1 / 1|b|2 / 2|b|2"),
        ("SELECT t.id, f.x, f.y FROM i5t t, sqt(t.id) f ORDER BY 1, 3", "1|a|1 / 1|b|2 / 2|b|2"),
        ("SELECT t.id, f.* FROM i5t t, sqt(t.id) f ORDER BY 1, 3", "1|a|1 / 1|b|2 / 2|b|2"),
    ])
    .await;
}

const ROW_FUNCTIONS: &[&str] = &[
    "CREATE TABLE t7 (id int, n int, s text){u}",
    "INSERT INTO t7 VALUES (1, 2, 'x'), (2, 1, 'y'), (3, NULL, NULL)",
    "CREATE FUNCTION rt(k int) RETURNS t7 LANGUAGE sql AS $$ SELECT * FROM t7 WHERE id = k $$",
    "CREATE FUNCTION rr(k int) RETURNS t7 LANGUAGE sql AS $$ SELECT * FROM t7 WHERE id >= k ORDER BY id $$",
    "CREATE FUNCTION prt(k int) RETURNS t7 LANGUAGE plpgsql AS $$ DECLARE r record; BEGIN SELECT * INTO r FROM t7 WHERE id = k; RETURN r; END $$",
    "CREATE FUNCTION f1(k int) RETURNS text LANGUAGE sql AS $$ SELECT s FROM t7 WHERE id >= k ORDER BY id $$",
    "CREATE FUNCTION f2(k int) RETURNS text LANGUAGE sql AS $$ SELECT s FROM t7 WHERE id = k $$",
    "CREATE FUNCTION gs(k int) RETURNS int LANGUAGE sql AS $$ SELECT generate_series(k, 4) $$",
    "CREATE FUNCTION mx(k int) RETURNS int LANGUAGE sql AS $$ SELECT (SELECT max(a.n) FROM t7 a WHERE a.id = b.id) FROM t7 b ORDER BY b.id $$",
    "CREATE FUNCTION fc() RETURNS bigint LANGUAGE sql AS $$ SELECT count(*) FROM t7 $$",
    "CREATE FUNCTION sqs(k int) RETURNS SETOF int LANGUAGE sql AS $$ SELECT id * 10 FROM t7 WHERE id <= k ORDER BY id DESC $$",
    "CREATE FUNCTION sfn(k int) RETURNS TABLE (a int, b text) LANGUAGE sql AS $$ SELECT id, s FROM t7 WHERE id <= k ORDER BY id DESC $$",
    "CREATE FUNCTION pls(k int) RETURNS SETOF int LANGUAGE plpgsql AS $$ BEGIN FOR i IN 1..coalesce(k, 0) LOOP RETURN NEXT i * 10; END LOOP; END $$",
    "CREATE FUNCTION pt(k int) RETURNS TABLE (a int, b text) LANGUAGE plpgsql AS $$ BEGIN FOR i IN 1..coalesce(k, 0) LOOP a := i; b := 'r' || i; RETURN NEXT; END LOOP; END $$",
];

/// A function that returns a table's row, in an expression and in a `FROM`
/// list.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_function_gives_the_row_of_a_table() {
    answers(ROW_FUNCTIONS, &[
        ("SELECT rt(1)", "(1,2,x)"),
        ("SELECT rt(9), rt(9) IS NULL", "NULL|t"),
        ("SELECT id, rt(id) FROM t7 ORDER BY 1", "1|(1,2,x) / 2|(2,1,y) / 3|(3,,)"),
        ("SELECT id, (rt(id)).s FROM t7 ORDER BY 1", "1|x / 2|y / 3|NULL"),
        ("SELECT id, (rt(id + 1)).* FROM t7 ORDER BY 1", "1|2|1|y / 2|3|NULL|NULL / 3|NULL|NULL|NULL"),
        ("SELECT (rt(1)).*", "1|2|x"),
        ("SELECT id FROM t7 WHERE (rt(id)).s = 'y'", "2"),
        ("SELECT (rt((rt(1)).n)).s", "y"),
        ("SELECT (rt(1)).nokey", "!42703 column \"nokey\" not found in data type t7"),
        ("SELECT prt(1), (prt(2)).s", "(1,2,x)|y"),
        ("SELECT (prt(1)).*", "1|2|x"),
        // The first of its rows, or a row of NULLs.
        ("SELECT * FROM rr(1)", "1|2|x"),
        ("SELECT rr(2)", "(2,1,y)"),
        ("SELECT * FROM rt(9)", "NULL|NULL|NULL"),
        ("SELECT f1(1), f2(9)", "x|NULL"),
        ("SELECT gs(2), mx(1)", "2|2"),
        ("SELECT * FROM gs(2)", "2"),
        ("SELECT * FROM mx(1)", "2"),
        ("SELECT id, gs(id) FROM t7 ORDER BY 1", "1|1 / 2|2 / 3|3"),
        ("SELECT id, (SELECT unnest(ARRAY[id, 4]) LIMIT 1) FROM t7 ORDER BY 1", "1|1 / 2|2 / 3|3"),
        ("SELECT * FROM f1(1)", "x"),
        ("SELECT * FROM f2(9)", "NULL"),
        ("SELECT * FROM fc()", "3"),
        ("SELECT id, f1(id) FROM t7 ORDER BY 1", "1|x / 2|y / 3|NULL"),
        ("SELECT t7.id, x FROM t7, f2(t7.id + 1) x ORDER BY 1", "1|y / 2|NULL / 3|NULL"),
        ("SELECT t7.id, x.s FROM t7, rr(t7.id + 1) x ORDER BY 1", "1|y / 2|NULL / 3|NULL"),
        ("SELECT t7.id, x.s FROM t7, prt(t7.id) x ORDER BY 1", "1|x / 2|y / 3|NULL"),
    ])
    .await;
}

/// The rows of a function with their numbers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_rows_of_a_function_are_numbered() {
    answers(ROW_FUNCTIONS, &[
        ("SELECT * FROM pls(2) WITH ORDINALITY", "10|1 / 20|2"),
        ("SELECT pls, ordinality FROM pls(2) WITH ORDINALITY WHERE ordinality > 1", "20|2"),
        ("SELECT * FROM pt(2) WITH ORDINALITY", "1|r1|1 / 2|r2|2"),
        ("SELECT * FROM sqs(2) WITH ORDINALITY AS f(v, o)", "20|1 / 10|2"),
        ("SELECT t7.id, f.* FROM t7, pls(t7.n) WITH ORDINALITY f ORDER BY 1, 3", "1|10|1 / 1|20|2 / 2|10|1"),
        ("SELECT t7.id, f.* FROM t7, pls(t7.n) WITH ORDINALITY AS f(v, o) ORDER BY 1, 3", "1|10|1 / 1|20|2 / 2|10|1"),
        ("SELECT t7.id, f.* FROM t7, LATERAL pt(t7.n) WITH ORDINALITY f ORDER BY 1, 4", "1|1|r1|1 / 1|2|r2|2 / 2|1|r1|1"),
        (
            "SELECT t7.id, f.* FROM t7 LEFT JOIN LATERAL pt(t7.n) WITH ORDINALITY AS f(x, y, o) ON true ORDER BY 1, 4",
            "1|1|r1|1 / 1|2|r2|2 / 2|1|r1|1 / 3|NULL|NULL|NULL",
        ),
        (
            "SELECT t7.id, f.* FROM t7, sfn(t7.id) WITH ORDINALITY f ORDER BY 1, 4",
            "1|1|x|1 / 2|2|y|1 / 2|1|x|2 / 3|3|NULL|1 / 3|2|y|2 / 3|1|x|3",
        ),
        ("SELECT t7.id, o FROM t7, pls(t7.n) WITH ORDINALITY AS f(v, o) WHERE o = 2", "1|2"),
    ])
    .await;
}

/// One of the engine's own sets beside one of a function of the database.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_kinds_of_sets_stand_side_by_side() {
    answers(ROW_FUNCTIONS, &[
        ("SELECT generate_series(1, 2), pls(3)", "1|10 / 2|20 / NULL|30"),
        ("SELECT unnest(ARRAY['a', 'b']), pls(1)", "a|10 / b|NULL"),
        ("SELECT sqs(2), generate_series(5, 6)", "20|5 / 10|6"),
        ("SELECT generate_series(1, 2), f1(1)", "1|x / 2|x"),
        ("SELECT generate_series(1, 2), (rt(1)).s", "1|x / 2|x"),
        // Run for each row beside them, the shorter one has no end there yet.
        (
            "SELECT id, generate_series(1, 2), pls(n) FROM t7",
            "!0A000 these set-returning functions are not supported yet in one select list; call them in the FROM list",
        ),
    ])
    .await;
}

/// `AT LOCAL`, and `date_trunc` on the wall clock of a zone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_time_is_read_and_cut_in_a_zone() {
    answers(&[
        "CREATE TABLE z (id int, ts timestamptz, tw timestamp){u}",
        "SET timezone = 'UTC'",
        "INSERT INTO z VALUES (1, '2024-01-01 12:00+00', '2024-01-01 12:00'), (2, NULL, NULL)",
        "SET timezone = 'America/New_York'",
    ], &[
        ("SELECT id, ts AT LOCAL, tw AT LOCAL FROM z ORDER BY 1", "1|2024-01-01 07:00:00|2024-01-01 12:00:00-05 / 2|NULL|NULL"),
        ("SELECT id FROM z WHERE ts AT LOCAL = '2024-01-01 07:00'", "1"),
        ("SELECT date_trunc('day', '2024-01-01 02:00+00'::timestamptz, 'Australia/Sydney')", "2023-12-31 08:00:00-05"),
        (
            "SELECT id, date_trunc('hour', ts, 'Asia/Kolkata'), date_trunc('minute', ts, '+05:30') FROM z ORDER BY 1",
            "1|2024-01-01 06:30:00-05|2024-01-01 07:00:00-05 / 2|NULL|NULL",
        ),
        ("SELECT date_trunc('day', '2024-01-01 02:00'::timestamp, 'Australia/Sydney')", "2023-12-31 08:00:00-05"),
        (
            "SELECT date_trunc('hour', '2024-11-03 06:30+00'::timestamptz, 'America/New_York'), date_trunc('hour', '2024-11-03 05:30+00'::timestamptz, 'America/New_York'), date_trunc('day', '2024-11-03 12:30+00'::timestamptz, 'America/New_York')",
            "2024-11-03 01:00:00-05|2024-11-03 01:00:00-04|2024-11-03 00:00:00-04",
        ),
        (
            "SELECT date_trunc('week', ts, 'Asia/Kolkata'), date_trunc('century', ts, 'Asia/Kolkata') FROM z WHERE id = 1",
            "2023-12-31 13:30:00-05|2000-12-31 13:30:00-05",
        ),
        (
            "SELECT date_trunc('day', 'infinity'::timestamptz, 'UTC'), date_trunc('day', NULL::timestamptz, 'UTC'), date_trunc(NULL, ts, 'UTC') FROM z WHERE id = 1",
            "infinity|NULL|NULL",
        ),
        ("SELECT date_trunc('day', ts, 'Nowhere/X') FROM z WHERE id = 1", "!22023 time zone \"Nowhere/X\" not recognized"),
        (
            "SELECT date_trunc('nope', ts, 'UTC') FROM z WHERE id = 1",
            "!22023 unit \"nope\" not recognized for type timestamp with time zone",
        ),
        (
            "SELECT date_trunc('day', '1 day'::interval, 'UTC')",
            "!42883 function date_trunc(unknown, interval, unknown) does not exist",
        ),
        (
            "SELECT date_trunc('decade', tw), date_trunc('century', '2000-05-05'::timestamp), date_trunc('millennium', '2000-05-05'::timestamp), date_trunc('decade', '0012-01-01 BC'::timestamp) FROM z WHERE id = 1",
            "2020-01-01 00:00:00|1901-01-01 00:00:00|1001-01-01 00:00:00|0021-01-01 00:00:00 BC",
        ),
    ])
    .await;
}

/// A constant beside an array is one of its type, and an oid where a
/// function's or a relation's name is meant is shown as that name.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn constants_are_arrays_and_oids() {
    answers(&[
        "CREATE TABLE r (id int, a int[], t text[], d date[]){u}",
        "INSERT INTO r VALUES (1, '{1,2}', '{x,y}', '{2024-01-01}'), (2, NULL, NULL, NULL)",
    ], &[
        (
            "SELECT id, array_cat(a, '{9}'), array_cat('{9}', a), array_cat(t, '{9}'), array_cat(d, '{2024-05-05}') FROM r ORDER BY 1",
            "1|{1,2,9}|{9,1,2}|{x,y,9}|{2024-01-01,2024-05-05} / 2|{9}|{9}|{9}|{2024-05-05}",
        ),
        ("SELECT array_cat('{1}', '{2}'), array_cat(ARRAY[1, 2], '{9}'), array_cat(NULL, '{1}')", "{1,2}|{1,2,9}|{1}"),
        (
            "SELECT id, a || '{9}', '{9}' || a, d || '{2024-05-05}' FROM r ORDER BY 1",
            "1|{1,2,9}|{9,1,2}|{2024-01-01,2024-05-05} / 2|{9}|{9}|{2024-05-05}",
        ),
        ("SELECT array_cat(a, '9') FROM r WHERE id = 1", "!22P02 malformed array literal: \"9\""),
        ("SELECT array_cat(a, '{x}') FROM r WHERE id = 1", "!22P02 invalid input syntax for type integer: \"x\""),
        ("SELECT a || '{x}' FROM r WHERE id = 1", "!22P02 invalid input syntax for type integer: \"x\""),
        (
            "SELECT cast('{1,2}' AS oid[]), CAST(a AS oid[]), CAST('{3}' AS pg_catalog.oid[ ]) FROM r WHERE id = 1",
            "{1,2}|{1,2}|{3}",
        ),
        ("SELECT '5'::regproc, 1299::regproc, '1397'::regproc::text, 5::regproc::oid", "5|now|pg_catalog.abs|5"),
        ("SELECT '1259'::regclass, 1259::regclass::oid, '-'::regclass, '999999'::regclass", "pg_class|1259|-|999999"),
        ("SELECT 'nosuch'::regproc", "!42883 function \"nosuch\" does not exist"),
        ("SELECT '99999999999'::regproc", "!22003 value \"99999999999\" is out of range for type oid"),
    ])
    .await;
}

/// `INSERT INTO t SELECT` of a set with no `FROM`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_rows_of_a_set_are_inserted() {
    answers(&[
        "CREATE TABLE ins (i int, j text){u}",
        "CREATE TABLE src (id int, a int[], t text[]){u}",
        "INSERT INTO src VALUES (1, '{1,2}', '{x,y}'), (2, NULL, NULL)",
    ], &[
        ("INSERT INTO ins SELECT generate_series(1, 3) RETURNING i", "1 / 2 / 3"),
        ("INSERT INTO ins SELECT generate_series(1, 2), 'k' RETURNING *", "1|k / 2|k"),
        ("INSERT INTO ins(i) SELECT unnest(ARRAY[7, 8]) RETURNING *", "7|NULL / 8|NULL"),
        ("INSERT INTO ins(j, i) SELECT 'z', generate_series(4, 5) RETURNING *", "4|z / 5|z"),
        ("INSERT INTO ins(j) SELECT jsonb_array_elements_text('[\"p\", \"q\"]') RETURNING j", "p / q"),
        ("INSERT INTO ins SELECT generate_series(1, 3) LIMIT 1 RETURNING i", "1"),
        ("INSERT INTO ins (SELECT generate_series(1, 2)) RETURNING i", "1 / 2"),
        ("INSERT INTO ins(i, j) SELECT id, unnest(t) FROM src RETURNING *", "1|x / 1|y"),
        ("WITH w AS (INSERT INTO ins(i) SELECT generate_series(77, 78) RETURNING i) SELECT * FROM w", "77 / 78"),
        ("INSERT INTO ins SELECT generate_series(1, 2), 'a', 3", "!42601 INSERT has more expressions than target columns"),
        ("INSERT INTO ins(i) SELECT unnest(a) FROM src RETURNING i", "1 / 2"),
    ])
    .await;
}

/// A parameter beside an `oid` is one, whether a table's column is, a
/// catalogue's, or an expression of them; arithmetic makes a number of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_parameter_beside_an_oid_is_one() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE po (id int, o oid, b bigint)").await;
    ok(&db, &mut s, "INSERT INTO po VALUES (1, 5, 5), (2, 4000000000, 4000000000)").await;
    for (sql, want) in [
        ("SELECT id FROM po WHERE o = $1", &[26][..]),
        ("SELECT id FROM po WHERE $1 < po.o", &[26]),
        ("SELECT id FROM po WHERE o IN ($1, $2)", &[26, 26]),
        ("SELECT id FROM po WHERE o = any($1)", &[1028]),
        ("SELECT id FROM po WHERE b = $1 AND id = $2", &[20, 23]),
        ("SELECT coalesce(o, $1) FROM po", &[26]),
        ("INSERT INTO po VALUES ($1, $2, $3)", &[23, 26, 20]),
        ("UPDATE po SET o = $1 WHERE id = $2", &[26, 23]),
        ("SELECT relname FROM pg_class WHERE oid = $1", &[26]),
        ("SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE c.reltype = $1", &[26]),
    ] {
        let (params, _) = super::param_type_tests::described(&db, &mut s, sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(params, want, "{sql}");
    }
    // Past 31 bits, where an `integer` ends.
    assert_eq!(said(bound(&db, &mut s, "SELECT id FROM po WHERE o = $1", &["4000000000"]).await), "2");
    assert_eq!(said(bound(&db, &mut s, "SELECT id FROM po WHERE o = $1", &["5"]).await), "1");
}

/// A key computed from a text that ignores case groups as the text does, and
/// a group shows its least spelling.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_computed_text_groups_by_its_collation() {
    answers(&[
        "CREATE TABLE ci (id int, b text COLLATE case_insensitive, c int){u}",
        "INSERT INTO ci VALUES (1, 'X', 1), (2, 'x', 2), (3, 'Y', 3), (4, NULL, 4)",
        "CREATE TABLE cj (id int, n int){u}",
        "INSERT INTO cj VALUES (1, 1), (2, 1), (3, 1), (4, 1)",
    ], &[
        ("SELECT b || 'k', count(*) FROM ci GROUP BY b || 'k' ORDER BY 1", "Xk|2 / Yk|1 / NULL|1"),
        ("SELECT b || 'k' AS v, sum(c) FROM ci GROUP BY v ORDER BY v DESC", "NULL|4 / Yk|3 / Xk|3"),
        ("SELECT count(*) FROM ci GROUP BY b || 'k' ORDER BY 1", "1 / 1 / 2"),
        ("SELECT coalesce(b, 'y'), count(*) FROM ci GROUP BY 1 ORDER BY 1", "X|2 / Y|2"),
        ("SELECT DISTINCT b || 'k' FROM ci ORDER BY 1", "Xk / Yk / NULL"),
        ("SELECT count(DISTINCT b || 'k') FROM ci", "2"),
        ("SELECT b, b || 'k', count(*) FROM ci GROUP BY b ORDER BY 1", "X|Xk|2 / Y|Yk|1 / NULL|NULL|1"),
        ("SELECT length(b || 'k'), count(*) FROM ci GROUP BY length(b || 'k') ORDER BY 1", "2|3 / NULL|1"),
        ("SELECT ci.b || 'k', sum(cj.n) FROM ci JOIN cj ON cj.id = ci.id GROUP BY ci.b || 'k' ORDER BY 1", "Xk|2 / Yk|1 / NULL|1"),
        ("SELECT ci.b, ci.b || 'k', sum(cj.n) FROM ci JOIN cj ON cj.id = ci.id GROUP BY ci.b ORDER BY 1", "X|Xk|2 / Y|Yk|1 / NULL|NULL|1"),
        // Another collation, and no text column at all: by the bytes.
        ("SELECT (b || 'k') COLLATE \"C\" AS v, count(*) FROM ci GROUP BY (b || 'k') COLLATE \"C\" ORDER BY 1", "Xk|1 / Yk|1 / xk|1 / NULL|1"),
        ("SELECT c || 'k', count(*) FROM ci GROUP BY c || 'k' ORDER BY 1", "1k|1 / 2k|1 / 3k|1 / 4k|1"),
    ])
    .await;
}

/// A temporary table's `character(n)` key keeps its blanks in grouping sets
/// too, and a table of the same name does not say how long it is.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_temporary_table_s_char_key_keeps_its_blanks() {
    answers_in(&[""], &[
        "CREATE TABLE tc (c char(2), n int)",
        "CREATE TEMP TABLE tc (c char(5), n int)",
        "INSERT INTO tc VALUES ('ab', 1), ('ab ', 2), ('q', 3), (NULL, 4)",
    ], &[
        ("SELECT c, count(*) FROM tc GROUP BY ROLLUP (c) ORDER BY 1 NULLS FIRST, 2", "NULL|1 / NULL|4 / ab   |2 / q    |1"),
        ("SELECT c, sum(n) FROM tc GROUP BY GROUPING SETS ((c), ()) ORDER BY 1, 2", "ab   |3 / q    |3 / NULL|4 / NULL|10"),
        ("SELECT c, n, count(*) FROM tc WHERE n < 3 GROUP BY CUBE (c, n) ORDER BY 1, 2", "ab   |1|1 / ab   |2|1 / ab   |NULL|2 / NULL|1|1 / NULL|2|1 / NULL|NULL|2"),
        ("SELECT c, count(*) FROM public.tc GROUP BY ROLLUP (c)", "NULL|0"),
    ])
    .await;
}

/// The portal that reads `pg_cursors` is one of its rows; a simple query's
/// own is not.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_running_portal_is_a_cursor() {
    let db = db().await;
    let mut s = session(&db);
    let sql = "SELECT name, statement, is_holdable, is_binary, is_scrollable, creation_time <= clock_timestamp() FROM pg_cursors WHERE name <> 'k'";
    let own = format!("|{}|f|f|f|t", sql);
    // Twice: the second must not be answered from what the first one read.
    assert_eq!(said(bound(&db, &mut s, sql, &[]).await), own);
    assert_eq!(said(bound(&db, &mut s, sql, &[]).await), own);
    assert_eq!(said(q(&db, &mut s, sql).await), "");
    ok(&db, &mut s, "BEGIN").await;
    ok(&db, &mut s, "DECLARE k CURSOR FOR SELECT 1").await;
    assert_eq!(said(bound(&db, &mut s, "SELECT name FROM pg_cursors ORDER BY 1", &[]).await), " / k");
    assert_eq!(said(q(&db, &mut s, "SELECT name FROM pg_cursors ORDER BY 1").await), "k");
    ok(&db, &mut s, "COMMIT").await;
    assert_eq!(said(bound(&db, &mut s, "SELECT count(*) FROM pg_cursors", &[]).await), "1");
}

/// A key of a text that ignores case is listed as the client declared it: on
/// its column, once, a constraint where it is one. A `LIKE` copies it with the
/// way the column compares.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn keys_of_a_case_insensitive_text_are_listed_as_declared() {
    let of = "('ca'::regclass, 'cp'::regclass, 'cq'::regclass)";
    let constraints = format!("SELECT conname, contype, conkey, confkey, pg_get_constraintdef(oid) FROM pg_constraint WHERE conrelid IN {of} AND contype <> 'n' ORDER BY 1");
    let indexes = format!("SELECT indexrelid::regclass::text, indkey::text, indisunique, indisprimary, pg_get_indexdef(indexrelid) FROM pg_index WHERE indrelid IN {of} ORDER BY 1");
    answers_in(&[""], &[
        "CREATE TABLE ca (id int PRIMARY KEY, a text COLLATE case_insensitive UNIQUE, b text COLLATE case_insensitive, c int, UNIQUE (b, c))",
        "CREATE INDEX ca_b ON ca (b)",
        "CREATE UNIQUE INDEX ca_u ON ca (c, b)",
        "CREATE TABLE cp (a text COLLATE case_insensitive PRIMARY KEY, r text COLLATE case_insensitive REFERENCES ca (a) ON DELETE CASCADE)",
        "CREATE TABLE cq (a text COLLATE case_insensitive, k int, PRIMARY KEY (k, a))",
        "CREATE TABLE cl (LIKE ca INCLUDING ALL)",
        "INSERT INTO cl VALUES (1, 'a', 'k', 1)",
    ], &[
        (&constraints, "ca_a_key|u|{2}|NULL|UNIQUE (a) / ca_b_c_key|u|{3,4}|NULL|UNIQUE (b, c) / ca_pkey|p|{1}|NULL|PRIMARY KEY (id) / \
            cp_pkey|p|{1}|NULL|PRIMARY KEY (a) / cp_r_fkey|f|{2}|{2}|FOREIGN KEY (r) REFERENCES ca(a) ON DELETE CASCADE / cq_pkey|p|{2,1}|NULL|PRIMARY KEY (k, a)"),
        (&indexes, "ca_a_key|2|t|f|CREATE UNIQUE INDEX ca_a_key ON public.ca USING btree (a) / ca_b|3|f|f|CREATE INDEX ca_b ON public.ca USING btree (b) / \
            ca_b_c_key|3 4|t|f|CREATE UNIQUE INDEX ca_b_c_key ON public.ca USING btree (b, c) / ca_pkey|1|t|t|CREATE UNIQUE INDEX ca_pkey ON public.ca USING btree (id) / \
            ca_u|4 3|t|f|CREATE UNIQUE INDEX ca_u ON public.ca USING btree (c, b) / cp_pkey|1|t|t|CREATE UNIQUE INDEX cp_pkey ON public.cp USING btree (a) / \
            cq_pkey|2 1|t|t|CREATE UNIQUE INDEX cq_pkey ON public.cq USING btree (k, a)"),
        ("SELECT indexname FROM pg_indexes WHERE tablename IN ('ca', 'cp', 'cq') ORDER BY 1", "ca_a_key / ca_b / ca_b_c_key / ca_pkey / ca_u / cp_pkey / cq_pkey"),
        ("SELECT constraint_name, column_name FROM information_schema.key_column_usage WHERE table_name IN ('cp', 'cq') ORDER BY 1, 2", "cp_pkey|a / cp_r_fkey|r / cq_pkey|a / cq_pkey|k"),
        ("INSERT INTO cl VALUES (2, 'A', 'j', 1)", "!23505 duplicate key value violates unique constraint \"cl_a_key\""),
        ("INSERT INTO cl VALUES (2, 'b', 'K', 1)", "!23505 duplicate key value violates unique constraint \"cl_b_c_key\""),
        ("SELECT id FROM cl WHERE a = 'A' AND b = 'K'", "1"),
        ("SELECT conname, pg_get_constraintdef(oid) FROM pg_constraint WHERE conrelid = 'cl'::regclass AND contype <> 'n' ORDER BY 1", "cl_a_key|UNIQUE (a) / cl_b_c_key|UNIQUE (b, c) / cl_pkey|PRIMARY KEY (id)"),
    ])
    .await;
}

/// An array is no element of an array: beside `any` and `all` it is refused,
/// where it was compared with each element and was never one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_array_is_no_element_of_one() {
    answers(&["CREATE TABLE aq (id int, a int[], t text[], n int){u}", "INSERT INTO aq VALUES (1, '{1,2}', '{x}', 2), (2, '{3}', '{y,z}', 9)"], &[
        ("SELECT id FROM aq WHERE a = ANY (ARRAY[1, 2])", "!42883 operator does not exist: integer[] = integer"),
        ("SELECT id FROM aq WHERE a <> ALL (ARRAY[1])", "!42883 operator does not exist: integer[] <> integer"),
        ("SELECT id FROM aq WHERE t = ANY ('{x}'::text[])", "!42883 operator does not exist: text[] = text"),
        ("SELECT id FROM aq WHERE a = ANY (a)", "!42883 operator does not exist: integer[] = integer"),
        ("SELECT id FROM aq WHERE a = ANY ('{1,2}')", "!42704 could not find array type for data type integer[]"),
        ("SELECT id FROM aq WHERE n = ANY (a)", "1"),
        ("SELECT id FROM aq WHERE a[1] = ANY (ARRAY[3, 4])", "2"),
        ("SELECT id FROM aq WHERE 'z' = ANY (t)", "2"),
        ("SELECT id FROM aq WHERE a = (SELECT a FROM aq WHERE id = 1)", "1"),
        ("SELECT id FROM aq WHERE a = '{3}' AND id = ANY ('{1,2}')", "2"),
    ])
    .await;
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE aq (id int, a int[])").await;
    assert_eq!(said(bound(&db, &mut s, "SELECT id FROM aq WHERE a = ANY ($1)", &["{1}"]).await), "!42704 could not find array type for data type integer[]");
    assert_eq!(said(bound(&db, &mut s, "SELECT id FROM aq WHERE id = ANY ($1)", &["{1}"]).await), "");
}
