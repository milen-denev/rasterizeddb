//! `RAISE` in each of its forms, `CALL` with `OUT` and `INOUT` parameters,
//! empty blocks and branches, and what a body's statements tell it
//! (`FOUND`, `GET DIAGNOSTICS`, `INTO STRICT`). Every answer is PostgreSQL
//! 18's.

use std::sync::{Arc, Mutex};

use rasterizeddb_compat::TestServer;
use tokio_postgres::{Client, NoTls, SimpleQueryMessage};

type Notices = Arc<Mutex<Vec<String>>>;

/// A client whose notices are kept, each `SEVERITY code message`, with its
/// hint after a `/`.
async fn connect(server: &TestServer) -> (Client, Notices) {
    let (client, mut connection) = tokio_postgres::connect(&server.url(), NoTls).await.expect("connect");
    let notices: Notices = Arc::default();
    let sink = notices.clone();
    tokio::spawn(async move {
        while let Some(message) = std::future::poll_fn(|cx| connection.poll_message(cx)).await {
            if let Ok(tokio_postgres::AsyncMessage::Notice(n)) = message {
                let hint = n.hint().map(|h| format!("/{h}")).unwrap_or_default();
                sink.lock().unwrap().push(format!("{} {} {}{hint}", n.severity(), n.code().code(), n.message()));
            }
        }
    });
    (client, notices)
}

/// What a statement gives: its notices, then its rows, then its error as
/// `ERROR code message` with its detail, hint, constraint, table, column,
/// type and schema where it has them.
async fn said(c: &Client, notices: &Notices, sql: &str) -> Vec<String> {
    notices.lock().unwrap().clear();
    let ran = c.simple_query(sql).await;
    let mut out = std::mem::take(&mut *notices.lock().unwrap());
    match ran {
        Ok(messages) => out.extend(messages.into_iter().filter_map(|m| match m {
            SimpleQueryMessage::Row(r) => Some((0..r.len()).map(|i| r.get(i).unwrap_or("NULL")).collect::<Vec<_>>().join("|")),
            _ => None,
        })),
        Err(e) => {
            let e = e.as_db_error().unwrap_or_else(|| panic!("{sql}: {e}")).clone();
            let mut line = format!("ERROR {} {}", e.code().code(), e.message());
            for (name, value) in [
                ("D", e.detail()),
                ("H", e.hint()),
                ("n", e.constraint()),
                ("t", e.table()),
                ("c", e.column()),
                ("d", e.datatype()),
                ("s", e.schema()),
            ] {
                if let Some(value) = value {
                    line.push_str(&format!(" {name}:{value}"));
                }
            }
            out.push(line);
        }
    }
    out
}

/// Runs each statement and compares what it gives; every wrong one is
/// reported.
async fn check(c: &Client, notices: &Notices, cases: &[(&str, &[&str])]) {
    let mut wrong = Vec::new();
    for (sql, expected) in cases {
        let got = said(c, notices, sql).await;
        if got != *expected {
            wrong.push(format!("{sql}\n  gave {got:?}\n  not  {expected:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[tokio::test(flavor = "multi_thread")]
async fn raise_in_each_of_its_forms() {
    let server = TestServer::start().await.expect("server");
    let (c, notices) = connect(&server).await;
    check(
        &c,
        &notices,
        &[
            (
                "DO $$ BEGIN RAISE DEBUG 'd'; RAISE LOG 'l'; RAISE INFO 'i %', 1; RAISE NOTICE 'n %% % %', 'a', NULL; RAISE WARNING 'w'; END $$",
                &["INFO 00000 i 1", "NOTICE 00000 n % a <NULL>", "WARNING 01000 w"],
            ),
            ("DO $$ BEGIN RAISE 'plain %', 5; END $$", &["ERROR P0001 plain 5"]),
            (
                "DO $$ BEGIN RAISE EXCEPTION 'e %', 5 USING DETAIL = 'det', HINT = 'hi', ERRCODE = '22012'; END $$",
                &["ERROR 22012 e 5 D:det H:hi"],
            ),
            ("DO $$ BEGIN RAISE EXCEPTION USING MESSAGE = 'msg ' || 1, ERRCODE = 'unique_violation'; END $$", &["ERROR 23505 msg 1"]),
            ("DO $$ BEGIN RAISE division_by_zero; END $$", &["ERROR 22012 division_by_zero"]),
            (
                "DO $$ BEGIN RAISE unique_violation USING MESSAGE = 'dup', CONSTRAINT = 'con', TABLE = 'tab', COLUMN = 'col', \
                 SCHEMA = 'sch', DATATYPE = 'dt'; END $$",
                &["ERROR 23505 dup n:con t:tab c:col d:dt s:sch"],
            ),
            ("DO $$ BEGIN RAISE SQLSTATE '22012'; END $$", &["ERROR 22012 22012"]),
            ("DO $$ BEGIN RAISE EXCEPTION SQLSTATE '45000' USING MESSAGE = 'hey'; END $$", &["ERROR 45000 hey"]),
            ("DO $$ BEGIN RAISE NOTICE USING MESSAGE = 'nn', HINT = 'hh'; END $$", &["NOTICE 00000 nn/hh"]),
            ("DO $$ BEGIN RAISE NOTICE division_by_zero; END $$", &["NOTICE 22012 division_by_zero"]),
            ("DO $$ BEGIN RAISE EXCEPTION USING ERRCODE = 'P0099'; END $$", &["ERROR P0099 P0099"]),
            ("DO $$ BEGIN RAISE EXCEPTION '%', 'cheval é'; END $$", &["ERROR P0001 cheval é"]),
            ("DO $$ BEGIN RAISE; END $$", &["ERROR 0Z002 RAISE without parameters cannot be used outside an exception handler"]),
            // The handler's error again, with all it said.
            (
                "DO $$ BEGIN BEGIN RAISE EXCEPTION 'inner' USING ERRCODE = 'P0099', DETAIL = 'dd'; \
                 EXCEPTION WHEN others THEN RAISE NOTICE 'caught % %', SQLSTATE, SQLERRM; RAISE; END; END $$",
                &["NOTICE 00000 caught P0099 inner", "ERROR P0099 inner D:dd"],
            ),
            (
                "DO $$ BEGIN PERFORM 1/0; EXCEPTION WHEN division_by_zero THEN RAISE; END $$",
                &["ERROR 22012 division by zero"],
            ),
            (
                "DO $$ BEGIN RAISE EXCEPTION 'inner'; EXCEPTION WHEN raise_exception THEN RAISE NOTICE '% %', SQLSTATE, SQLERRM; END $$",
                &["NOTICE 00000 P0001 inner"],
            ),
            // What is wrong in one is said when the body is read.
            ("DO $$ BEGIN RAISE NOTICE 'a %'; END $$", &["ERROR 42601 too few parameters specified for RAISE"]),
            ("DO $$ BEGIN RAISE NOTICE 'a', 1; END $$", &["ERROR 42601 too many parameters specified for RAISE"]),
            ("DO $$ BEGIN RAISE no_such_condition; END $$", &["ERROR 42704 unrecognized exception condition \"no_such_condition\""]),
            (
                "DO $$ BEGIN RAISE EXCEPTION 'x' USING ERRCODE = 'nosuch'; END $$",
                &["ERROR 42704 unrecognized exception condition \"nosuch\""],
            ),
            ("DO $$ BEGIN RAISE EXCEPTION 'x' USING MESSAGE = 'y'; END $$", &["ERROR 42601 RAISE option already specified: MESSAGE"]),
            (
                "DO $$ DECLARE v text; d text; h text; s text; k text; BEGIN \
                 RAISE EXCEPTION 'x' USING DETAIL = 'D', HINT = 'H', ERRCODE = 'P0077', CONSTRAINT = 'kk'; \
                 EXCEPTION WHEN others THEN GET STACKED DIAGNOSTICS v = MESSAGE_TEXT, d = PG_EXCEPTION_DETAIL, \
                 h = PG_EXCEPTION_HINT, s = RETURNED_SQLSTATE, k = CONSTRAINT_NAME; RAISE NOTICE '% % % % %', v, d, h, s, k; END $$",
                &["NOTICE 00000 x D H P0077 kk"],
            ),
            ("DO $$ BEGIN ASSERT 1 = 2, 'ass'; END $$", &["ERROR P0004 ass"]),
            ("DO $$ BEGIN ASSERT 1 = 1; ASSERT false; END $$", &["ERROR P0004 assertion failed"]),
        ],
    )
    .await;
    // A function's, from the statement that calls it, and per row.
    c.batch_execute(
        "CREATE FUNCTION se(n int) RETURNS text LANGUAGE plpgsql AS $$ BEGIN IF n = 1 THEN \
         RAISE EXCEPTION 'bad %', n USING ERRCODE = 'P0077', DETAIL = 'dt'; END IF; RETURN 'ok'; END $$",
    )
    .await
    .expect("a function");
    check(
        &c,
        &notices,
        &[
            ("SELECT se(0)", &["ok"]),
            ("SELECT se(1)", &["ERROR P0077 bad 1 D:dt"]),
            (
                "DO $$ DECLARE s text; BEGIN s := se(1); EXCEPTION WHEN SQLSTATE 'P0077' THEN RAISE NOTICE 'got % %', SQLSTATE, SQLERRM; END $$",
                &["NOTICE 00000 got P0077 bad 1"],
            ),
            (
                "DO $$ DECLARE d text; BEGIN PERFORM se(1); EXCEPTION WHEN others THEN GET STACKED DIAGNOSTICS d = PG_EXCEPTION_DETAIL; \
                 RAISE NOTICE 'got % % %', SQLSTATE, SQLERRM, d; END $$",
                &["NOTICE 00000 got P0077 bad 1 dt"],
            ),
            ("SET client_min_messages = warning", &[]),
            ("DO $$ BEGIN RAISE NOTICE 'n'; RAISE INFO 'i'; RAISE WARNING 'w'; END $$", &["INFO 00000 i", "WARNING 01000 w"]),
        ],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_procedure_answers_with_its_outputs() {
    let server = TestServer::start().await.expect("server");
    let (c, notices) = connect(&server).await;
    c.batch_execute(
        "CREATE TABLE log (id int, s text);
         CREATE TABLE t (id int PRIMARY KEY);
         CREATE PROCEDURE p_in(a int) LANGUAGE plpgsql AS $$ BEGIN INSERT INTO log VALUES (a, 'in'); END $$;
         CREATE PROCEDURE p_io(INOUT a int, INOUT b text) LANGUAGE plpgsql AS $$ BEGIN a := a * 2; b := b || '!'; END $$;
         CREATE PROCEDURE p_out(a int, OUT b int, OUT c text) LANGUAGE plpgsql AS $$ BEGIN b := a + 1; c := 'c' || a; END $$;
         CREATE PROCEDURE p_sql(a int) LANGUAGE sql AS $$ INSERT INTO log VALUES (a, 'sql') $$;
         CREATE PROCEDURE p_sqlo(a int, OUT b int, INOUT c text) LANGUAGE sql AS $$ SELECT a + 1, c || 'q' $$;
         CREATE PROCEDURE ct() LANGUAGE plpgsql AS $$ BEGIN INSERT INTO t VALUES (100); COMMIT; INSERT INTO t VALUES (101); ROLLBACK; END $$;",
    )
    .await
    .expect("the procedures");
    check(
        &c,
        &notices,
        &[
            ("CALL p_io(3, 'x')", &["6|x!"]),
            ("CALL p_out(3, NULL, NULL)", &["4|c3"]),
            ("CALL p_sqlo(3, NULL, 'z')", &["4|zq"]),
            (
                "DO $$ DECLARE x int := 5; y text := 'q'; BEGIN CALL p_in(1); CALL p_in(x + 1); CALL p_io(x, y); RAISE NOTICE 'x=% y=%', x, y; \
                 CALL p_out(x, x, y); RAISE NOTICE 'x=% y=%', x, y; CALL p_sql(9); CALL p_sqlo(1, x, y); RAISE NOTICE 'x=% y=%', x, y; END $$",
                &["NOTICE 00000 x=10 y=q!", "NOTICE 00000 x=11 y=c10", "NOTICE 00000 x=2 y=c10q"],
            ),
            ("SELECT * FROM log ORDER BY 1", &["1|in", "6|in", "9|sql"]),
            (
                "DO $$ DECLARE x int := 5; y text := 'q'; BEGIN CALL p_io(x + 1, y); END $$",
                &["ERROR 42601 procedure parameter \"a\" is an output parameter but corresponding argument is not writable"],
            ),
            (
                "DO $$ DECLARE x int := 5; y text := 'q'; BEGIN CALL p_io(b => y, a => x); RAISE NOTICE 'x=% y=%', x, y; END $$",
                &["NOTICE 00000 x=10 y=q!"],
            ),
            (
                "CREATE FUNCTION f_call(n int) RETURNS int LANGUAGE plpgsql AS $$ DECLARE t text := 'z'; BEGIN CALL p_io(n, t); RETURN n; END $$",
                &[],
            ),
            ("SELECT f_call(21)", &["42"]),
            // Its own transactions, where it has one of its own.
            ("CALL ct()", &[]),
            ("SELECT id FROM t", &["100"]),
            ("DELETE FROM t", &[]),
            ("BEGIN", &[]),
            ("CALL ct()", &["ERROR 2D000 invalid transaction termination"]),
            ("ROLLBACK", &[]),
            ("CREATE FUNCTION fct() RETURNS int LANGUAGE plpgsql AS $$ BEGIN CALL ct(); RETURN 1; END $$", &[]),
            ("SELECT fct()", &["ERROR 2D000 invalid transaction termination"]),
            ("SELECT count(*) FROM t", &["0"]),
            ("DO $$ BEGIN CALL ct(); END $$", &[]),
            ("SELECT id FROM t", &["100"]),
            // A failure takes back what the procedure wrote.
            ("CREATE PROCEDURE half() LANGUAGE sql AS $$ INSERT INTO t VALUES (7); INSERT INTO t VALUES (100) $$", &[]),
            ("SELECT count(*) FROM t", &["1"]),
            (
                "SELECT pronargs, proallargtypes, proargmodes, pg_get_function_arguments(oid) FROM pg_proc WHERE proname = 'p_sqlo'",
                &["2|{23,23,25}|{i,o,b}|IN a integer, OUT b integer, INOUT c text"],
            ),
            ("DROP PROCEDURE p_out(int)", &[]),
        ],
    )
    .await;
    let e = c.simple_query("CALL half()").await.expect_err("a second 100");
    assert_eq!(e.code().map(|s| s.code()), Some("23505"));
    assert_eq!(said(&c, &notices, "SELECT id FROM t").await, ["100"]);
    // Described and read by the extended protocol.
    let row = c.query_one("CALL p_io($1::int, 'x')", &[&4i32]).await.expect("a row");
    assert_eq!((row.get::<_, i32>("a"), row.get::<_, String>("b")), (8, "x!".to_string()));
}

#[tokio::test(flavor = "multi_thread")]
async fn empty_blocks_labels_and_what_a_statement_did() {
    let server = TestServer::start().await.expect("server");
    let (c, notices) = connect(&server).await;
    check(
        &c,
        &notices,
        &[
            ("DO $$ BEGIN END $$", &[]),
            ("DO $$ BEGIN NULL; END $$", &[]),
            ("DO $$ DECLARE BEGIN END $$", &[]),
            ("DO $$ BEGIN IF true THEN END IF; END $$", &[]),
            ("DO $$ BEGIN IF false THEN ELSE END IF; RAISE NOTICE 'ok1'; END $$", &["NOTICE 00000 ok1"]),
            ("DO $$ BEGIN IF true THEN NULL; ELSIF true THEN ELSE NULL; END IF; RAISE NOTICE 'ok2'; END $$", &["NOTICE 00000 ok2"]),
            ("DO $$ BEGIN FOR i IN 1..2 LOOP END LOOP; RAISE NOTICE 'ok3'; END $$", &["NOTICE 00000 ok3"]),
            ("DO $$ BEGIN BEGIN END; BEGIN NULL; EXCEPTION WHEN others THEN END; RAISE NOTICE 'ok4'; END $$", &["NOTICE 00000 ok4"]),
            ("DO $$ BEGIN CASE 1 WHEN 1 THEN ELSE NULL; END CASE; RAISE NOTICE 'ok5'; END $$", &["NOTICE 00000 ok5"]),
            (
                "DO $$ BEGIN CASE 3 WHEN 1, 2 THEN NULL; END CASE; END $$",
                &["ERROR 20000 case not found H:CASE statement is missing ELSE part."],
            ),
            ("DO $$ BEGIN BEGIN PERFORM 1/0; EXCEPTION WHEN others THEN END; RAISE NOTICE 'ok6'; END $$", &["NOTICE 00000 ok6"]),
            ("DO $$ <<l>> BEGIN <<k>> LOOP EXIT k; END LOOP k; RAISE NOTICE 'ok7'; END l $$", &["NOTICE 00000 ok7"]),
            (
                "DO $$ BEGIN <<a>> FOR i IN 1..3 LOOP FOR j IN 1..3 LOOP CONTINUE a WHEN j = 2; EXIT a WHEN i = 3; \
                 RAISE NOTICE '% %', i, j; END LOOP; END LOOP; END $$",
                &["NOTICE 00000 1 1", "NOTICE 00000 2 1"],
            ),
            (
                "DO $$ BEGIN <<b>> BEGIN RAISE NOTICE 'x'; EXIT b; RAISE NOTICE 'y'; END; RAISE NOTICE 'z'; END $$",
                &["NOTICE 00000 x", "NOTICE 00000 z"],
            ),
            (
                "DO $$ DECLARE x int := 1; BEGIN DECLARE x int := 2; BEGIN RAISE NOTICE '%', x; END; RAISE NOTICE '%', x; END $$",
                &["NOTICE 00000 2", "NOTICE 00000 1"],
            ),
            // The operand of a CASE is worked out once.
            ("CREATE SEQUENCE sq", &[]),
            (
                "DO $$ BEGIN CASE nextval('sq') WHEN 2 THEN RAISE NOTICE 'two'; WHEN 3 THEN RAISE NOTICE 'three'; ELSE RAISE NOTICE 'else'; END CASE; END $$",
                &["NOTICE 00000 else"],
            ),
            ("SELECT nextval('sq')", &["2"]),
            // Assignments give a value its variable's type.
            (
                "DO $$ DECLARE x int; n numeric(5,2); BEGIN x := 3.7; RAISE NOTICE '%', x; x := '12'; n := 3.777; RAISE NOTICE '% %', x, n; END $$",
                &["NOTICE 00000 4", "NOTICE 00000 12 3.78"],
            ),
            (
                "DO $$ DECLARE x varchar(2); BEGIN x := 'abc'; END $$",
                &["ERROR 22001 value too long for type character varying(2)"],
            ),
            (
                "DO $$ DECLARE x int NOT NULL := 1; BEGIN x := NULL; END $$",
                &["ERROR 22004 null value cannot be assigned to variable \"x\" declared NOT NULL"],
            ),
            ("DO $$ DECLARE x CONSTANT int := 1; BEGIN x := 2; END $$", &["ERROR 22005 variable \"x\" is declared CONSTANT"]),
            // FOUND, ROW_COUNT and STRICT.
            ("CREATE TABLE t (id int PRIMARY KEY, v text, n int)", &[]),
            ("DO $$ DECLARE id int := 1; v text := 'a'; BEGIN INSERT INTO t (id, v) VALUES (id, v); END $$", &[]),
            ("SELECT id, v FROM t", &["1|a"]),
            ("DO $$ DECLARE v text := 'b'; BEGIN UPDATE t SET v = v; END $$", &["ERROR 42702 column reference \"v\" is ambiguous D:It could refer to either a PL/pgSQL variable or a table column."]),
            (
                "DO $$ DECLARE w text := 'b'; BEGIN UPDATE t SET v = w WHERE t.id = 1; IF FOUND THEN RAISE NOTICE 'f1'; END IF; \
                 UPDATE t SET v = w WHERE t.id = 9; IF NOT FOUND THEN RAISE NOTICE 'nf'; END IF; END $$",
                &["NOTICE 00000 f1", "NOTICE 00000 nf"],
            ),
            (
                "DO $$ DECLARE c int; BEGIN INSERT INTO t VALUES (10, 'x'), (11, 'x'), (12, 'x'); GET DIAGNOSTICS c = ROW_COUNT; RAISE NOTICE '%', c; END $$",
                &["NOTICE 00000 3"],
            ),
            (
                "DO $$ BEGIN PERFORM 1 FROM t WHERE false; RAISE NOTICE '%', FOUND; PERFORM 1; RAISE NOTICE '%', FOUND; \
                 FOR i IN 1..0 LOOP NULL; END LOOP; RAISE NOTICE '%', FOUND; FOR i IN 1..2 LOOP NULL; END LOOP; RAISE NOTICE '%', FOUND; END $$",
                &["NOTICE 00000 f", "NOTICE 00000 t", "NOTICE 00000 f", "NOTICE 00000 t"],
            ),
            (
                "DO $$ DECLARE x int; BEGIN SELECT t.id INTO STRICT x FROM t WHERE false; END $$",
                &["ERROR P0002 query returned no rows"],
            ),
            (
                "DO $$ DECLARE x int; BEGIN SELECT t.id INTO STRICT x FROM t; END $$",
                &["ERROR P0003 query returned more than one row H:Make sure the query returns a single row, or use LIMIT 1."],
            ),
        ],
    )
    .await;
}

/// What a block or a loop leaves behind it: its variables, `FOUND`, and what
/// an `EXIT` may leave.
#[tokio::test(flavor = "multi_thread")]
async fn a_block_and_a_loop_when_they_end() {
    let server = TestServer::start().await.expect("server");
    let (c, notices) = connect(&server).await;
    check(
        &c,
        &notices,
        &[
            (
                "DO $$ DECLARE r record; BEGIN SELECT 1 AS a INTO r; DECLARE r record; BEGIN SELECT 2 AS a INTO r; RAISE NOTICE '%', r.a; END; \
                 RAISE NOTICE '%', r.a; END $$",
                &["NOTICE 00000 2", "NOTICE 00000 1"],
            ),
            (
                "DO $$ DECLARE r record; BEGIN SELECT 1 AS a INTO r; DECLARE r record; BEGIN RAISE NOTICE '%', r.a; END; END $$",
                &["ERROR 55000 record \"r\" is not assigned yet D:The tuple structure of a not-yet-assigned record is indeterminate."],
            ),
            (
                "DO $$ DECLARE r record; BEGIN SELECT 1 AS a INTO r; DECLARE x int := r.a + 1; r record; BEGIN SELECT 5 AS a INTO r; \
                 RAISE NOTICE '% %', x, r.a; END; END $$",
                &["NOTICE 00000 2 5"],
            ),
            // A declaration that fails leaves none of its block's variables.
            (
                "DO $$ DECLARE x int := 1; BEGIN BEGIN DECLARE x int := 2; y int := 1/0; BEGIN NULL; END; \
                 EXCEPTION WHEN others THEN RAISE NOTICE 'x=%', x; END; RAISE NOTICE 'x=%', x; END $$",
                &["NOTICE 00000 x=1", "NOTICE 00000 x=1"],
            ),
            ("DO $$ BEGIN <<a>> LOOP FOR i IN 1..2 LOOP EXIT a; END LOOP; END LOOP; RAISE NOTICE '%', FOUND; END $$", &["NOTICE 00000 t"]),
            (
                "DO $$ DECLARE r record; BEGIN PERFORM 1 WHERE false; <<a>> LOOP FOR r IN SELECT 1 AS k LOOP EXIT a; END LOOP; END LOOP; \
                 RAISE NOTICE '%', FOUND; END $$",
                &["NOTICE 00000 t"],
            ),
            // A query with no rows, and an array with no elements.
            (
                "DO $$ DECLARE x int := 7; BEGIN FOR x IN SELECT 1 WHERE false LOOP NULL; END LOOP; RAISE NOTICE '% %', x, FOUND; END $$",
                &["NOTICE 00000 <NULL> f"],
            ),
            (
                "DO $$ DECLARE x int := 7; BEGIN FOREACH x IN ARRAY '{}'::int[] LOOP NULL; END LOOP; RAISE NOTICE '% %', x, FOUND; END $$",
                &["NOTICE 00000 7 f"],
            ),
            (
                "CREATE FUNCTION f9() RETURNS int LANGUAGE plpgsql AS $$ BEGIN EXIT; END $$",
                &["ERROR 42601 EXIT cannot be used outside a loop, unless it has a label"],
            ),
            ("DO $$ BEGIN CONTINUE; END $$", &["ERROR 42601 CONTINUE cannot be used outside a loop"]),
            ("DO $$ BEGIN <<b>> BEGIN CONTINUE b; END; END $$", &["ERROR 42601 block label \"b\" cannot be used in CONTINUE"]),
            ("DO $$ <<o>> BEGIN LOOP CONTINUE o; END LOOP; END $$", &["ERROR 42601 block label \"o\" cannot be used in CONTINUE"]),
            ("DO $$ <<o>> BEGIN LOOP EXIT o; END LOOP; END $$", &[]),
            (
                "DO $$ BEGIN LOOP EXIT zz; END LOOP; END $$",
                &["ERROR 42601 there is no label \"zz\" attached to any block or loop enclosing this statement"],
            ),
            (
                "DO $$ BEGIN <<b>> BEGIN PERFORM 1/0; EXCEPTION WHEN others THEN EXIT b; END; RAISE NOTICE 'z'; END $$",
                &["NOTICE 00000 z"],
            ),
        ],
    )
    .await;
}

/// The engine's own errors in a handler: the message, and beside it what the
/// client reads as fields.
#[tokio::test(flavor = "multi_thread")]
async fn a_handler_reads_a_constraints_error_as_a_client_does() {
    let server = TestServer::start().await.expect("server");
    let (c, notices) = connect(&server).await;
    check(
        &c,
        &notices,
        &[
            ("CREATE TABLE pa (a int PRIMARY KEY)", &[]),
            ("CREATE TABLE ch (a int CONSTRAINT ch_fk REFERENCES pa (a), n numeric(5,2))", &[]),
            (
                "DO $$ DECLARE d text; t text; k text; BEGIN INSERT INTO ch VALUES (20, 1); EXCEPTION WHEN others THEN \
                 GET STACKED DIAGNOSTICS d = PG_EXCEPTION_DETAIL, t = TABLE_NAME, k = CONSTRAINT_NAME; \
                 RAISE NOTICE '% | % | % | %', SQLERRM, d, t, k; RAISE; END $$",
                &[
                    "NOTICE 00000 insert or update on table \"ch\" violates foreign key constraint \"ch_fk\" | \
                     Key (a)=(20) is not present in table \"pa\". | ch | ch_fk",
                    "ERROR 23503 insert or update on table \"ch\" violates foreign key constraint \"ch_fk\" \
                     D:Key (a)=(20) is not present in table \"pa\". n:ch_fk t:ch s:public",
                ],
            ),
            (
                "DO $$ DECLARE d text; BEGIN INSERT INTO ch VALUES (NULL, 12345); EXCEPTION WHEN others THEN \
                 GET STACKED DIAGNOSTICS d = PG_EXCEPTION_DETAIL; RAISE NOTICE '% | %', SQLERRM, d; RAISE; END $$",
                &[
                    "NOTICE 00000 numeric field overflow | \
                     A field with precision 5, scale 2 must round to an absolute value less than 10^3.",
                    "ERROR 22003 numeric field overflow D:A field with precision 5, scale 2 must round to an absolute value less than 10^3.",
                ],
            ),
        ],
    )
    .await;
}

/// The length or precision of a parameter's or a result's type is not kept.
#[tokio::test(flavor = "multi_thread")]
async fn a_routines_types_have_no_length() {
    let server = TestServer::start().await.expect("server");
    let (c, notices) = connect(&server).await;
    check(
        &c,
        &notices,
        &[
            (
                "CREATE FUNCTION l1(a varchar(2), b char, c numeric(4,1)) RETURNS TABLE (p varchar(2), q char(2), r numeric(4,1), s char(2)) \
                 LANGUAGE sql AS $$ SELECT a, b, c, 'xyz' $$",
                &[],
            ),
            ("SELECT * FROM l1('abcd', 'efgh', 1.2345)", &["abcd|efgh|1.2345|xyz"]),
            (
                "CREATE FUNCTION l2(a varchar(2)) RETURNS varchar(2) LANGUAGE plpgsql AS $$ DECLARE v int; BEGIN v := 1; RETURN a; END $$",
                &[],
            ),
            ("SELECT l2('abcd')", &["abcd"]),
            // The same types, so no other result.
            (
                "CREATE OR REPLACE FUNCTION l2(a varchar) RETURNS varchar LANGUAGE plpgsql AS $$ DECLARE v int; BEGIN v := 1; RETURN a || 'x'; END $$",
                &[],
            ),
            ("SELECT l2('abcd')", &["abcdx"]),
            (
                "CREATE PROCEDURE l3(INOUT a varchar(2), INOUT n numeric(4,1)) LANGUAGE plpgsql AS $$ BEGIN a := a || 'zz'; n := n + 0.123; END $$",
                &[],
            ),
            ("CALL l3('abcd', 1.5)", &["abcdzz|1.623"]),
        ],
    )
    .await;
}
