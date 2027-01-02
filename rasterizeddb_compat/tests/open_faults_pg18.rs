//! Statements that answered wrongly or were refused where PostgreSQL 18
//! answers. Every expected answer is PostgreSQL 18's, over the same tables.

use rasterizeddb_compat::TestServer;
use tokio_postgres::{Client, NoTls, SimpleQueryMessage};

async fn connect(server: &TestServer) -> Client {
    let (c, conn) = tokio_postgres::connect(&server.url(), NoTls).await.expect("connect");
    tokio::spawn(conn);
    c
}

async fn rows(c: &Client, sql: &str) -> Vec<String> {
    c.simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .into_iter()
        .filter_map(|m| match m {
            SimpleQueryMessage::Row(r) => {
                Some((0..r.len()).map(|i| r.get(i).unwrap_or("NULL").to_string()).collect::<Vec<_>>().join("|"))
            }
            _ => None,
        })
        .collect()
}

async fn code(c: &Client, sql: &str) -> String {
    let e = c.simple_query(sql).await.expect_err(sql);
    e.code().map(|s| s.code().to_string()).unwrap_or_else(|| panic!("{sql}: {e}"))
}

async fn run(c: &Client, sql: &str) {
    c.simple_query(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
}

/// Each statement and its rows; every wrong one is reported.
async fn answers(c: &Client, cases: &[(&str, &[&str])]) {
    let mut wrong = Vec::new();
    for (sql, expected) in cases {
        match c.simple_query(sql).await {
            Err(e) => wrong.push(format!("{sql}: {e}")),
            Ok(_) => {
                let got = rows(c, sql).await;
                if got != *expected {
                    wrong.push(format!("{sql}: {got:?}, not {expected:?}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// Each statement and the code it is refused with.
async fn refusals(c: &Client, cases: &[(&str, &str)]) {
    let mut wrong = Vec::new();
    for (sql, expected) in cases {
        match c.simple_query(sql).await {
            Ok(_) => wrong.push(format!("{sql}: answered, not {expected}")),
            Err(e) => {
                let got = e.code().map(|s| s.code().to_string()).unwrap_or_default();
                if got != *expected {
                    wrong.push(format!("{sql}: {got} ({e}), not {expected}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A DELETE or UPDATE that one foreign key refuses leaves nothing of what
/// another one's action did before it. The action overwrote the row where it
/// stood, with no old version for the abort to go back to.
#[tokio::test(flavor = "multi_thread")]
async fn a_refused_delete_undoes_the_actions_before_it() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    run(&c, "CREATE TABLE pp (id INT PRIMARY KEY); INSERT INTO pp VALUES (3), (5)").await;
    run(&c, "CREATE TABLE c1 (n TEXT, p INT REFERENCES pp ON DELETE SET NULL)").await;
    run(&c, "CREATE TABLE c3 (n TEXT, p INT REFERENCES pp)").await;
    run(&c, "INSERT INTO c1 VALUES ('sn', 5), ('s2', 5), ('s3', 3)").await;
    run(&c, "INSERT INTO c3 VALUES ('na', 5)").await;
    for sql in ["DELETE FROM pp WHERE id = 5", "DELETE FROM pp WHERE id = 5 RETURNING id", "DELETE FROM pp WHERE id > 4 AND id < 6"] {
        assert_eq!(code(&c, sql).await, "23503", "{sql}");
        assert_eq!(rows(&c, "SELECT * FROM c1 ORDER BY n").await, ["s2|5", "s3|3", "sn|5"], "{sql}");
    }
    run(&c, "DROP TABLE c1, c3").await;
    run(&c, "CREATE TABLE c1 (n TEXT, p INT REFERENCES pp ON UPDATE CASCADE, q INT REFERENCES pp)").await;
    run(&c, "INSERT INTO c1 VALUES ('u', 5, 5)").await;
    assert_eq!(code(&c, "UPDATE pp SET id = 7 WHERE id = 5").await, "23503");
    assert_eq!(rows(&c, "SELECT * FROM c1").await, ["u|5|5"]);
    assert_eq!(rows(&c, "SELECT * FROM pp ORDER BY id").await, ["3", "5"]);
    // The action still takes when nothing refuses it.
    run(&c, "UPDATE c1 SET q = 3").await;
    run(&c, "UPDATE pp SET id = 7 WHERE id = 5").await;
    assert_eq!(rows(&c, "SELECT * FROM c1").await, ["u|7|3"]);
}

/// TRUNCATE of a list empties the partitions of each table in it.
#[tokio::test(flavor = "multi_thread")]
async fn truncate_of_a_list_empties_its_partitioned_tables() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    for t in ["tm1", "tm2"] {
        run(&c, &format!("CREATE TABLE {t} (id SERIAL, k INT) PARTITION BY RANGE (k)")).await;
        run(&c, &format!("CREATE TABLE {t}_a PARTITION OF {t} FOR VALUES FROM (0) TO (10)")).await;
        run(&c, &format!("INSERT INTO {t} (k) VALUES (1), (2)")).await;
    }
    run(&c, "CREATE TABLE tm3 (id SERIAL, k INT); INSERT INTO tm3 (k) VALUES (1), (2)").await;
    run(&c, "TRUNCATE tm1, tm2 RESTART IDENTITY").await;
    assert_eq!(rows(&c, "SELECT (SELECT count(*) FROM tm1), (SELECT count(*) FROM tm2)").await, ["0|0"]);
    assert_eq!(rows(&c, "INSERT INTO tm1 (k) VALUES (1) RETURNING id").await, ["1"]);
    assert_eq!(rows(&c, "INSERT INTO tm2 (k) VALUES (1) RETURNING id").await, ["1"]);
    run(&c, "TRUNCATE TABLE tm3, tm1 RESTART IDENTITY").await;
    assert_eq!(rows(&c, "SELECT (SELECT count(*) FROM tm1), (SELECT count(*) FROM tm3)").await, ["0|0"]);
    run(&c, "CREATE TABLE tm4 (k INT) PARTITION BY RANGE (k); INSERT INTO tm1 (k) VALUES (1)").await;
    for sql in ["TRUNCATE ONLY tm1", "TRUNCATE TABLE ONLY tm1 RESTART IDENTITY", "TRUNCATE tm3, ONLY tm1", "TRUNCATE ONLY tm4", "TRUNCATE ONLY tm4, tm3"] {
        assert_eq!(code(&c, sql).await, "42809", "{sql}");
    }
    assert_eq!(rows(&c, "SELECT count(*) FROM tm1").await, ["1"]);
    run(&c, "TRUNCATE ONLY tm1_a").await;
    assert_eq!(rows(&c, "SELECT count(*) FROM tm1").await, ["0"]);
    run(&c, "CREATE TABLE pmp (id INT PRIMARY KEY)").await;
    run(&c, "CREATE TABLE pmc (id INT REFERENCES pmp ON DELETE CASCADE, k INT) PARTITION BY RANGE (k)").await;
    run(&c, "CREATE TABLE pmc_a PARTITION OF pmc FOR VALUES FROM (0) TO (10)").await;
    run(&c, "INSERT INTO pmp VALUES (1), (2); INSERT INTO pmc VALUES (1, 1), (2, 2)").await;
    run(&c, "TRUNCATE pmp, pmc").await;
    assert_eq!(rows(&c, "SELECT (SELECT count(*) FROM pmp), (SELECT count(*) FROM pmc)").await, ["0|0"]);
}

/// A partitioned table that is renamed takes its counter along: a new table
/// of the old name counts by itself. (PostgreSQL leaves the sequence its name
/// and calls the new table's `pr1_id_seq1`; the ids are the same.)
#[tokio::test(flavor = "multi_thread")]
async fn a_renamed_partitioned_table_keeps_its_counter_to_itself() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    run(&c, "CREATE TABLE pr1 (id SERIAL, k INT) PARTITION BY LIST (k)").await;
    run(&c, "CREATE TABLE pr1_a PARTITION OF pr1 FOR VALUES IN (1)").await;
    run(&c, "CREATE TABLE pr1_b PARTITION OF pr1 FOR VALUES IN (2)").await;
    assert_eq!(rows(&c, "INSERT INTO pr1 (k) VALUES (1), (2), (1) RETURNING id").await, ["1", "2", "3"]);
    run(&c, "ALTER TABLE pr1 RENAME TO pr2").await;
    run(&c, "CREATE TABLE pr1 (id SERIAL, k INT) PARTITION BY LIST (k)").await;
    run(&c, "CREATE TABLE pr1_c PARTITION OF pr1 FOR VALUES IN (1)").await;
    assert_eq!(rows(&c, "INSERT INTO pr1 (k) VALUES (1), (1) RETURNING id").await, ["1", "2"]);
    assert_eq!(rows(&c, "INSERT INTO pr2 (k) VALUES (1), (2) RETURNING id").await, ["4", "5"]);
    run(&c, "TRUNCATE pr1 RESTART IDENTITY").await;
    assert_eq!(rows(&c, "INSERT INTO pr2 (k) VALUES (1), (1) RETURNING id").await, ["6", "7"]);
    run(&c, "DROP TABLE pr2").await;
    assert_eq!(rows(&c, "INSERT INTO pr1 (k) VALUES (1) RETURNING id").await, ["1"]);
    run(&c, "ALTER TABLE pr1 RENAME TO pr3; DROP TABLE pr3").await;
    run(&c, "CREATE TABLE pr1 (id SERIAL, k INT) PARTITION BY LIST (k)").await;
    run(&c, "CREATE TABLE pr1_a PARTITION OF pr1 FOR VALUES IN (1)").await;
    assert_eq!(rows(&c, "INSERT INTO pr1 (k) VALUES (1), (1) RETURNING id").await, ["1", "2"]);
}

/// `nextval` and `setval` in a read-only transaction are refused whatever
/// the sequence's name is written as, and only where they are evaluated.
#[tokio::test(flavor = "multi_thread")]
async fn no_sequence_moves_in_a_read_only_transaction() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    run(&c, "CREATE SEQUENCE ros; CREATE TABLE rot (n TEXT); INSERT INTO rot VALUES ('ros')").await;
    for sql in [
        "SELECT nextval('ros')",
        "SELECT nextval(n) FROM rot",
        "SELECT nextval('ro'||'s')",
        "SELECT nextval((SELECT n FROM rot))",
        "SELECT nextval(n::regclass) FROM rot",
        "SELECT setval('ros', 5)",
        "SELECT setval(n, 5) FROM rot",
        "SELECT setval('ro'||'s', 5, false)",
        "WITH x AS (SELECT nextval(n) v FROM rot) SELECT * FROM x",
        "SELECT v FROM (SELECT nextval(n) v FROM rot) x",
        // Nor does a WITH write.
        "WITH x AS (INSERT INTO rot VALUES ('q') RETURNING n) SELECT * FROM x",
        "WITH x AS (DELETE FROM rot RETURNING n) SELECT 1",
        "WITH x AS (UPDATE rot SET n = 'q' RETURNING n), y AS (SELECT n FROM x) SELECT * FROM y",
    ] {
        run(&c, "BEGIN READ ONLY").await;
        assert_eq!(code(&c, sql).await, "25006", "{sql}");
        run(&c, "ROLLBACK").await;
    }
    run(&c, "BEGIN READ ONLY").await;
    assert_eq!(rows(&c, "SELECT CASE WHEN false THEN nextval('ros') ELSE 0 END").await, ["0"]);
    run(&c, "ROLLBACK; SET default_transaction_read_only = on").await;
    assert_eq!(code(&c, "SELECT nextval(n) FROM rot").await, "25006");
    run(&c, "SET default_transaction_read_only = off").await;
    // A temporary table may be written.
    run(&c, "CREATE TEMP TABLE rott (n TEXT)").await;
    run(&c, "BEGIN READ ONLY").await;
    assert_eq!(rows(&c, "WITH x AS (INSERT INTO rott VALUES ('q') RETURNING n) SELECT * FROM x").await, ["q"]);
    run(&c, "ROLLBACK").await;
    // Nothing above moved it, and the same names work outside.
    assert_eq!(rows(&c, "SELECT nextval('ros')").await, ["1"]);
    assert_eq!(rows(&c, "SELECT nextval('ro'||'s')").await, ["2"]);
    assert_eq!(rows(&c, "SELECT nextval(n::regclass) FROM rot").await, ["3"]);
    assert_eq!(rows(&c, "SELECT setval('ro'||'s', 20)").await, ["20"]);
    assert_eq!(rows(&c, "SELECT nextval(n) FROM rot").await, ["21"]);
    assert_eq!(code(&c, "SELECT nextval('no'||'ne')").await, "42P01");
}

/// A role without a right on the sequence gets none by computing its name.
#[tokio::test(flavor = "multi_thread")]
async fn a_computed_sequence_name_needs_the_same_right() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    run(&c, "CREATE SEQUENCE hid; CREATE TABLE names (n TEXT); INSERT INTO names VALUES ('hid')").await;
    run(&c, "CREATE ROLE looker; GRANT SELECT ON names TO looker").await;
    run(&c, "SET ROLE looker").await;
    for sql in ["SELECT nextval('hid')", "SELECT nextval('hi'||'d')", "SELECT nextval(n) FROM names", "SELECT setval(n, 9) FROM names"] {
        assert_eq!(code(&c, sql).await, "42501", "{sql}");
    }
    assert_eq!(code(&c, "WITH x AS (SELECT nextval(n) v FROM names) SELECT * FROM x").await, "42501");
    run(&c, "RESET ROLE").await;
    assert_eq!(rows(&c, "SELECT nextval('hid')").await, ["1"]);
}

/// `IS NULL`, `IS TRUE` and their like test the whole comparison before
/// them, brackets or not: `b BETWEEN 0 AND 5 IS NULL` is not a test of 5.
#[tokio::test(flavor = "multi_thread")]
async fn a_truth_test_takes_the_comparison_before_it() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    run(&c, "CREATE TABLE n1 (a TEXT, b INT); INSERT INTO n1 VALUES ('abc', 1), (NULL, NULL)").await;
    answers(
        &c,
        &[
            ("SELECT b BETWEEN 0 AND 5 IS NULL FROM n1", &["f", "t"]),
            ("SELECT a LIKE 'a%' IS NULL FROM n1", &["f", "t"]),
            ("SELECT b IN (1, 2) IS NULL FROM n1", &["f", "t"]),
            ("SELECT b = 1 AND a = 'abc' IS NULL FROM n1", &["f", "NULL"]),
            ("SELECT CASE WHEN a LIKE 'a%' IS NULL THEN 'n' ELSE 'y' END FROM n1", &["y", "n"]),
            ("SELECT count(*) FILTER (WHERE a LIKE 'a%' IS NULL) FROM n1", &["1"]),
            ("SELECT count(*) FROM n1 WHERE b BETWEEN 0 AND 5 IS NULL", &["1"]),
            ("SELECT count(*) FROM n1 WHERE b = 1 IS NULL", &["1"]),
            ("SELECT count(*) FROM n1 WHERE b > 0 IS UNKNOWN", &["1"]),
            ("SELECT count(*) FROM n1 WHERE EXISTS (SELECT 1 FROM n1) IS NOT NULL", &["2"]),
            ("SELECT count(*) FROM n1 WHERE a LIKE 'a%' IS NOT TRUE", &["1"]),
            ("SELECT b FROM n1 WHERE a LIKE 'a%' IS TRUE AND b BETWEEN 0 AND 3 IS TRUE", &["1"]),
            ("SELECT count(*) FROM n1 WHERE a IS NULL", &["1"]),
            ("SELECT count(*) FROM n1 WHERE CASE WHEN b = 1 THEN b = 2 ELSE a = 'x' END IS NULL", &["1"]),
            ("SELECT count(*) FROM n1 WHERE b = 1 AND a IS NOT NULL", &["1"]),
        ],
    )
    .await;
    run(&c, "UPDATE n1 SET b = 9 WHERE a LIKE 'a%' IS NULL").await;
    assert_eq!(rows(&c, "SELECT b FROM n1 ORDER BY b").await, ["1", "9"]);
    run(&c, "CREATE TABLE nchk (a TEXT, CHECK (a LIKE 'a%' IS NOT FALSE)); INSERT INTO nchk VALUES (NULL), ('ab')").await;
    assert_eq!(code(&c, "INSERT INTO nchk VALUES ('b')").await, "23514");
}

const TYPED: &str = "CREATE TABLE n2 (id INT, d DATE, ts TIMESTAMP, t TIME, i INTERVAL, u UUID, j JSONB); \
     INSERT INTO n2 VALUES (1, '2024-01-02', '2024-01-02 03:04:05', '10:00', '1 day', \
     'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', '{\"a\":1}')";

/// A quoted constant that is no value of the type it is compared with, or
/// stands beside in COALESCE and its like, is refused. It compared as text,
/// which is false, and `coalesce` sent its bytes as a date.
#[tokio::test(flavor = "multi_thread")]
async fn a_constant_the_other_side_cannot_read_is_refused() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    run(&c, TYPED).await;
    refusals(
        &c,
        &[
            ("SELECT 'nope' = d FROM n2", "22007"),
            ("SELECT d = 'nope' FROM n2", "22007"),
            ("SELECT ts = 'nope' FROM n2", "22007"),
            ("SELECT 'nope' = t FROM n2", "22007"),
            ("SELECT 'nope' = i FROM n2", "22007"),
            ("SELECT 'nope' = u FROM n2", "22P02"),
            ("SELECT 'nope' = j FROM n2", "22P02"),
            ("SELECT CASE WHEN d = 'nope' THEN 1 ELSE 0 END FROM n2", "22007"),
            ("SELECT coalesce(d, 'nope') FROM n2", "22007"),
            ("SELECT coalesce(u, 'nope') FROM n2", "22P02"),
            ("SELECT greatest(d, 'nope') FROM n2", "22007"),
            ("SELECT nullif(d, 'nope') FROM n2", "22007"),
            ("SELECT CASE WHEN id = 2 THEN 'nope' ELSE d END FROM n2", "22007"),
        ],
    )
    .await;
    answers(
        &c,
        &[
            ("SELECT '2024-01-02' = d, d < '2024-01-03', '24 hours' = i, '{\"a\": 1}' = j FROM n2", &["t|t|t|t"]),
            ("SELECT greatest(d, '2024-03-01'), coalesce(d, '2024-03-01') FROM n2", &["2024-03-01|2024-01-02"]),
        ],
    )
    .await;
}

/// A quoted constant in arithmetic takes the type PostgreSQL's operators
/// give it: a date beside a date, an interval added to a timestamp.
#[tokio::test(flavor = "multi_thread")]
async fn a_constant_in_arithmetic_takes_the_type_beside_it() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    run(&c, TYPED).await;
    answers(
        &c,
        &[
            ("SELECT '2024-01-05' - d FROM n2", &["3"]),
            ("SELECT d - '2024-01-01' FROM n2", &["1"]),
            ("SELECT ts + '1 day' FROM n2", &["2024-01-03 03:04:05"]),
            ("SELECT '1 day' + ts FROM n2", &["2024-01-03 03:04:05"]),
            ("SELECT ts - '2024-01-01' FROM n2", &["1 day 03:04:05"]),
            ("SELECT '2' * i, i * '2', i + '1 day' FROM n2", &["2 days|2 days|2 days"]),
            ("SELECT '10' - id FROM n2", &["9"]),
        ],
    )
    .await;
    refusals(&c, &[("SELECT ts - '1 day' FROM n2", "22007"), ("SELECT 'nope' - d FROM n2", "22007")]).await;
}

/// Dates in the spellings other than ISO that PostgreSQL reads.
#[tokio::test(flavor = "multi_thread")]
async fn a_date_is_read_as_it_is_written() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    run(&c, "CREATE TABLE dd (d DATE)").await;
    for text in ["Jan 2 2024", "20240102", "2 January 2024", "January 2, 2024", "1/2/2024", "2024-Jan-02", "2024-002"] {
        assert_eq!(rows(&c, &format!("SELECT '{text}'::date")).await, ["2024-01-02"], "{text}");
        run(&c, &format!("INSERT INTO dd VALUES ('{text}')")).await;
    }
    assert_eq!(rows(&c, "SELECT count(*), min(d), max(d) FROM dd").await, ["7|2024-01-02|2024-01-02"]);
    assert_eq!(rows(&c, "SELECT count(*) FROM dd WHERE d = 'Jan 2 2024'").await, ["7"]);
    assert_eq!(rows(&c, "SELECT DISTINCT d = 'Jan 2 2024', greatest(d, 'Mar 1 2024') FROM dd").await, ["t|2024-03-01"]);
    for text in ["Feb 30 2024", "13/2/2024", "Janu 2 2024", "20240230"] {
        run(&c, "SELECT 1").await;
        c.simple_query(&format!("SELECT '{text}'::date")).await.expect_err(text);
    }
}

/// An enum's or a domain's column copied by `CREATE TABLE … AS` keeps its
/// type: its order, and what it refuses.
#[tokio::test(flavor = "multi_thread")]
async fn a_copied_column_keeps_its_enum_or_domain() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    run(&c, "CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy')").await;
    run(&c, "CREATE DOMAIN posi AS INT CHECK (value > 0)").await;
    run(&c, "CREATE TABLE en (id INT, m mood, ms mood[], a posi)").await;
    run(&c, "INSERT INTO en VALUES (1, 'happy', '{sad,ok}', 1), (2, 'sad', NULL, 2)").await;
    run(&c, "CREATE TABLE en3 AS SELECT id, m AS feeling, m::text AS t FROM en").await;
    assert_eq!(rows(&c, "SELECT id FROM en3 ORDER BY feeling").await, ["2", "1"]);
    assert_eq!(rows(&c, "SELECT max(feeling) FROM en3").await, ["happy"]);
    assert_eq!(code(&c, "INSERT INTO en3 VALUES (3, 'nope', 'x')").await, "22P02");
    run(&c, "INSERT INTO en3 VALUES (3, 'ok', 'nope')").await;
    run(&c, "CREATE TABLE en2 AS SELECT * FROM en").await;
    assert_eq!(
        rows(&c, "SELECT column_name, udt_name FROM information_schema.columns WHERE table_name = 'en2' AND column_name LIKE 'm%' ORDER BY 1").await,
        ["m|mood", "ms|_mood"]
    );
    assert_eq!(code(&c, "INSERT INTO en2 (m) VALUES ('nope')").await, "22P02");
    assert_eq!(code(&c, "INSERT INTO en2 (ms) VALUES ('{sad,nope}')").await, "22P02");
    run(&c, "CREATE TABLE dm2 AS SELECT e.a AS b FROM en e JOIN en3 f ON f.id = e.id").await;
    assert_eq!(rows(&c, "SELECT b FROM dm2 ORDER BY b").await, ["1", "2"]);
    assert_eq!(code(&c, "INSERT INTO dm2 VALUES (-1)").await, "23514");
}

/// Arrays inside JSON are arrays and documents are documents, not strings of
/// them; `array_agg` over arrays is an array of a dimension more.
#[tokio::test(flavor = "multi_thread")]
async fn arrays_and_documents_stay_what_they_are_inside_json() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    run(&c, "CREATE TABLE m1 (id INT, a INT[], j JSON, jb JSONB, t TEXT[], n NUMERIC(6,2), b BOOL)").await;
    run(
        &c,
        "INSERT INTO m1 VALUES (1, '{1,2}', '{\"x\":1}', '{\"y\":2}', '{a,\"b c\"}', 1.50, true), \
         (2, '{3,4}', '[1]', 'null', '{NULL,\"null\"}', 2, false)",
    )
    .await;
    answers(
        &c,
        &[
            ("SELECT array_agg(a) FROM m1", &["{{1,2},{3,4}}"]),
            ("SELECT array_agg(a ORDER BY id DESC) FROM m1", &["{{3,4},{1,2}}"]),
            ("SELECT array_agg(t) FROM m1", &["{{a,\"b c\"},{NULL,\"null\"}}"]),
            ("SELECT (array_agg(a))[2][1] FROM m1", &["3"]),
            ("SELECT to_json(a), to_json(t) FROM m1", &["[1,2]|[\"a\",\"b c\"]", "[3,4]|[null,\"null\"]"]),
            ("SELECT jsonb_build_object('a', a) FROM m1", &["{\"a\": [1, 2]}", "{\"a\": [3, 4]}"]),
            ("SELECT jsonb_agg(a) FROM m1", &["[[1, 2], [3, 4]]"]),
            ("SELECT json_agg(a) FROM m1", &["[[1,2], \n [3,4]]"]),
            ("SELECT json_object_agg(id, j) FROM m1", &["{ \"1\" : {\"x\":1}, \"2\" : [1] }"]),
            ("SELECT jsonb_object_agg(id, jb) FROM m1", &["{\"1\": {\"y\": 2}, \"2\": null}"]),
            ("SELECT jsonb_object_agg(id, a) FROM m1", &["{\"1\": [1, 2], \"2\": [3, 4]}"]),
            ("SELECT json_object_agg(id, n), json_object_agg(id, b) FROM m1", &["{ \"1\" : 1.50, \"2\" : 2.00 }|{ \"1\" : true, \"2\" : false }"]),
            ("SELECT json_object_agg(id, b ORDER BY id DESC) FILTER (WHERE id > 0) FROM m1", &["{ \"2\" : false, \"1\" : true }"]),
            (
                "SELECT json_object_agg(id, n IS NULL), json_object_agg(id, id IN (1)), json_object_agg(id, CASE WHEN n IS NULL THEN 0 ELSE id END) FROM m1",
                &["{ \"1\" : false, \"2\" : false }|{ \"1\" : true, \"2\" : false }|{ \"1\" : 1, \"2\" : 2 }"],
            ),
            (
                "SELECT json_object_agg(id, '2024-01-02 10:00+00'::timestamptz), to_json('2024-01-02 10:00'::timestamp) FROM m1 WHERE id = 1 GROUP BY id",
                &["{ \"1\" : \"2024-01-02T10:00:00+00:00\" }|\"2024-01-02T10:00:00\""],
            ),
            ("SELECT '{{1,2}}'::int[] || '{{3,4}}'::int[], '{{1,2}}'::int[] || '{3,4}'::int[]", &["{{1,2},{3,4}}|{{1,2},{3,4}}"]),
        ],
    )
    .await;
    run(&c, "CREATE TABLE m2 (a INT[]); INSERT INTO m2 VALUES ('{1}'), ('{1,2}'), (NULL)").await;
    refusals(
        &c,
        &[
            ("SELECT array_agg(a) FROM m2 WHERE a IS NOT NULL", "2202E"),
            ("SELECT array_agg(a) FROM m2 WHERE a IS NULL", "22004"),
            ("SELECT '{{1,2}}'::int[] || '{{3}}'::int[]", "2202E"),
            ("SELECT array_append('{{1}}'::int[], 3)", "22000"),
        ],
    )
    .await;
    // Not PostgreSQL's: the value of the row with the most, an array too.
    assert_eq!(rows(&c, "SELECT max_by(a, id), max_by(n, id) FROM m1").await, ["{3,4}|2.00"]);
}

/// The words PostgreSQL reads as dates and timestamps, the infinities, and
/// timestamps written with `PM` or a zone's name. As text beside a date they
/// answered by their first bytes, or were refused.
#[tokio::test(flavor = "multi_thread")]
async fn dates_are_read_in_postgresqls_spellings() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    run(&c, "CREATE TABLE dw (id INT PRIMARY KEY, d DATE, ts TIMESTAMP, tz TIMESTAMPTZ)").await;
    run(&c, "INSERT INTO dw VALUES (1,'2024-01-02','2024-01-02 15:04:00','2024-01-02 15:04:00+00'),(2,NULL,NULL,NULL)").await;
    answers(
        &c,
        &[
            ("SELECT d<'infinity', d>'-infinity', d<'tomorrow', d<'today', d>'yesterday', d>'epoch', d<'now' FROM dw WHERE id=1", &["t|t|t|t|f|t|t"]),
            ("SELECT ts<'infinity', tz>'-infinity', ts<'today', tz<'now', tz>'epoch' FROM dw WHERE id=1", &["t|t|t|t|t"]),
            ("SELECT id, coalesce(d,'infinity') FROM dw ORDER BY id", &["1|2024-01-02", "2|infinity"]),
            ("SELECT id, coalesce(tz,'-infinity') FROM dw ORDER BY id", &["1|2024-01-02 15:04:00+00", "2|-infinity"]),
            ("SELECT coalesce(d,'infinity')>'2024-01-01', coalesce(d,'infinity')+1 FROM dw WHERE id=2", &["t|infinity"]),
            ("SELECT CASE WHEN id=1 THEN d ELSE 'infinity' END FROM dw ORDER BY id", &["2024-01-02", "infinity"]),
            ("SELECT greatest(d,'infinity'), least(d,'infinity') FROM dw WHERE id=1", &["infinity|2024-01-02"]),
            ("SELECT coalesce(d,'today')=CURRENT_DATE, coalesce(d,'tomorrow')=CURRENT_DATE+1 FROM dw WHERE id=2", &["t|t"]),
            ("SELECT 'today'::date=CURRENT_DATE, 'yesterday'::date=CURRENT_DATE-1, 'epoch'::date, 'now'::timestamptz=now()", &["t|t|1970-01-01|t"]),
            ("SELECT 'now'::timestamp=localtimestamp, timestamptz 'now'=now(), CAST('now' AS timestamptz)=now(), 'now'::text::timestamptz=now()", &["t|t|t|t"]),
            ("SELECT 'now'::time=localtime, 'now'::timetz=current_time, time 'NOW'=localtime", &["t|t|t"]),
            ("SELECT tz='Jan 2 2024 15:04', tz='2024-01-02 17:04 Europe/Athens', tz='2024-01-02 10:04 EST', ts='1/2/2024 3:04 PM', ts='1/2/2024 3:05 PM' FROM dw WHERE id=1", &["t|t|t|t|f"]),
        ],
    )
    .await;
    // (PostgreSQL's code for the unknown zone is 22023.)
    refusals(
        &c,
        &[
            ("SELECT coalesce(d,'') FROM dw", "22007"),
            ("SELECT coalesce(ts,'') FROM dw", "22007"),
            ("SELECT d='today tomorrow' FROM dw", "22007"),
            ("SELECT d<'nope' FROM dw", "22007"),
            ("SELECT tz<'2024-01-01 10:00 Nowhere/City' FROM dw", "22007"),
            ("INSERT INTO dw VALUES (3,'today tomorrow')", "22007"),
        ],
    )
    .await;
    // Stored as the day it is.
    run(&c, "INSERT INTO dw (id, d, tz) VALUES (3, 'today', 'now')").await;
    answers(&c, &[("SELECT d = CURRENT_DATE, tz <= now(), tz > now() - INTERVAL '1 hour' FROM dw WHERE id = 3", &["t|t|t"])]).await;
    // In a block `now` is the block's start, in another time zone too.
    run(&c, "SET TIME ZONE 'America/New_York'").await;
    run(&c, "BEGIN").await;
    run(&c, "SELECT pg_sleep(0.01)").await;
    answers(
        &c,
        &[(
            "SELECT 'now'::timestamptz=now(), 'now'::timestamptz<statement_timestamp(), 'now'::timestamp=localtimestamp, 'now'::timetz=current_time",
            &["t|t|t|t"],
        )],
    )
    .await;
    run(&c, "COMMIT").await;
    run(&c, "SET TIME ZONE 'UTC'").await;
    // Kept by a view or a default, it is the time that was made.
    run(&c, "CREATE VIEW nv AS SELECT 'now'::timestamptz AS made").await;
    run(&c, "CREATE TABLE nd (id INT PRIMARY KEY, t TIME DEFAULT 'now', tz TIMESTAMPTZ DEFAULT 'now'::timestamptz)").await;
    run(&c, "SELECT pg_sleep(0.01)").await;
    run(&c, "INSERT INTO nd (id) VALUES (1)").await;
    run(&c, "SELECT pg_sleep(0.01)").await;
    run(&c, "INSERT INTO nd (id) VALUES (2)").await;
    answers(
        &c,
        &[
            ("SELECT made < now() FROM nv", &["t"]),
            ("SELECT count(DISTINCT t), count(DISTINCT tz), max(tz) < now() - INTERVAL '10 ms' FROM nd", &["1|1|t"]),
        ],
    )
    .await;
    refusals(&c, &[("SELECT 'today'::time", "22007")]).await;
    // So does a trigger's WHEN, a policy, a CAST and a PREPAREd statement:
    // the rows below are made after it, and the trigger takes none.
    run(&c, "CREATE TABLE nk (id INT PRIMARY KEY, tz TIMESTAMPTZ DEFAULT CAST('now' AS timestamptz), made TIMESTAMPTZ DEFAULT now(), v INT)").await;
    run(&c, "CREATE FUNCTION nkf() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.v := -1; RETURN NEW; END $$").await;
    run(&c, "CREATE TRIGGER nkt BEFORE UPDATE ON nk FOR EACH ROW WHEN (OLD.made < 'now'::timestamptz) EXECUTE FUNCTION nkf()").await;
    run(&c, "CREATE POLICY nkp ON nk USING (made < 'now'::timestamptz)").await;
    run(&c, "PREPARE np AS SELECT 'now'::timestamptz < now()").await;
    for insert in ["INSERT INTO nk (id) VALUES (1)", "INSERT INTO nk (id) VALUES (2)", "UPDATE nk SET v = 1"] {
        run(&c, "SELECT pg_sleep(0.01)").await;
        run(&c, insert).await;
    }
    answers(
        &c,
        &[
            ("SELECT count(DISTINCT tz), min(v), max(v) FROM nk", &["1|1|1"]),
            ("SELECT pg_get_expr(polqual, polrelid) LIKE '%now%' FROM pg_policy WHERE polname = 'nkp'", &["f"]),
            ("EXECUTE np", &["t"]),
        ],
    )
    .await;
    answers(&c, &[("SELECT count(*), max(d) = CURRENT_DATE, max(tz) <= now() FROM dw", &["3|t|t"])]).await;
    // A column stores an infinity.
    run(&c, "INSERT INTO dw (id, d, tz) VALUES (4, 'infinity', '-infinity')").await;
    answers(&c, &[("SELECT d, tz, d > '2024-01-01', isfinite(d) FROM dw WHERE id = 4", &["infinity|-infinity|t|f"])]).await;
}

/// `'today'` in a DEFAULT or a CHECK is the day the table is made, as in
/// PostgreSQL. Breaks when the word is stored: the check would be another
/// one each day.
#[tokio::test(flavor = "multi_thread")]
async fn today_in_a_declaration_is_the_day_it_is_made() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    run(&c, "CREATE TABLE fz (id INT PRIMARY KEY, d DATE DEFAULT 'today', CONSTRAINT past CHECK (d < 'tomorrow'))").await;
    run(&c, "INSERT INTO fz (id) VALUES (1)").await;
    assert_eq!(rows(&c, "SELECT d = CURRENT_DATE FROM fz").await, ["t"]);
    assert_eq!(code(&c, "INSERT INTO fz VALUES (2, '2099-01-01')").await, "23514");
    let default = rows(&c, "SELECT column_default FROM information_schema.columns WHERE table_name = 'fz' AND column_name = 'd'").await;
    let check = rows(&c, "SELECT pg_get_constraintdef(oid) FROM pg_constraint WHERE conname = 'past'").await;
    assert!(default[0].contains("'20") && !default[0].contains("today"), "{default:?}");
    assert!(check[0].contains("'20") && !check[0].contains("tomorrow"), "{check:?}");
}

/// `(c) IS TRUE` and its like over a BETWEEN in brackets, in WHERE and in
/// HAVING, which refused it.
#[tokio::test(flavor = "multi_thread")]
async fn a_condition_in_brackets_has_a_truth_to_test() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    run(&c, "CREATE TABLE bb (id INT PRIMARY KEY, b INT, s TEXT); INSERT INTO bb VALUES (1,1,'x'),(2,3,'y'),(3,NULL,NULL),(4,9,'x9')").await;
    answers(
        &c,
        &[
            ("SELECT id FROM bb WHERE (b NOT BETWEEN 3 AND 4) IS TRUE ORDER BY id", &["1", "4"]),
            ("SELECT id FROM bb WHERE (b NOT BETWEEN 3 AND 4) IS NOT TRUE ORDER BY id", &["2", "3"]),
            ("SELECT id FROM bb WHERE (b NOT BETWEEN 3 AND 4) IS FALSE ORDER BY id", &["2"]),
            ("SELECT id FROM bb WHERE (b NOT BETWEEN 3 AND 4) IS UNKNOWN ORDER BY id", &["3"]),
            ("SELECT b FROM bb GROUP BY b HAVING (b NOT BETWEEN 3 AND 4) IS TRUE ORDER BY b", &["1", "9"]),
            ("SELECT b FROM bb GROUP BY b HAVING (count(*) NOT BETWEEN 3 AND 4) IS TRUE ORDER BY b", &["1", "3", "9", "NULL"]),
            ("SELECT b FROM bb GROUP BY b HAVING (max(b) BETWEEN 3 AND 4) IS NOT TRUE ORDER BY b", &["1", "9", "NULL"]),
            ("SELECT b FROM bb GROUP BY b HAVING (max(b) > 3) IS UNKNOWN ORDER BY b", &["NULL"]),
        ],
    )
    .await;
}

/// `CREATE TABLE … AS` and `SELECT INTO` of a computed enum: an aggregate, a
/// cast, a set operation's, one read through `WITH`. Mutation: the columns
/// not said to the statement that makes the table, each is `text`.
#[tokio::test(flavor = "multi_thread")]
async fn a_computed_column_of_a_new_table_keeps_its_enum() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    for sql in [
        "CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy')",
        "CREATE TABLE en (id INT, m mood)",
        "INSERT INTO en VALUES (1, 'happy'), (2, 'sad'), (3, 'ok')",
        "CREATE TABLE c1 AS SELECT 'ok'::mood AS a, max(m) AS b, m::text AS c, coalesce(min(m), 'sad') AS d FROM en GROUP BY m",
        "CREATE TABLE c2 (x, y) AS WITH w AS (SELECT id, m FROM en) SELECT id, m FROM w UNION ALL SELECT id, m FROM en",
        "SELECT max(m) AS top INTO c3 FROM en",
        "CREATE TABLE c4 AS SELECT CASE WHEN id > 1 THEN m END AS k, id FROM en WITH NO DATA",
        "CREATE TEMP TABLE c5 ON COMMIT PRESERVE ROWS AS SELECT least(m, 'ok') AS l FROM en",
        "CREATE TABLE c6 AS WITH w AS (SELECT m FROM en) SELECT max(m) AS m FROM w",
    ] {
        run(&c, sql).await;
    }
    answers(
        &c,
        &[
            (
                "SELECT table_name, column_name, udt_name FROM information_schema.columns WHERE table_name IN ('c1', 'c2', 'c3', 'c4', 'c6') ORDER BY 1, ordinal_position",
                &["c1|a|mood", "c1|b|mood", "c1|c|text", "c1|d|mood", "c2|x|int4", "c2|y|mood", "c3|top|mood", "c4|k|mood", "c4|id|int4", "c6|m|mood"],
            ),
            ("SELECT a, b, c, d FROM c1 ORDER BY b", &["ok|sad|sad|sad", "ok|ok|ok|ok", "ok|happy|happy|happy"]),
            ("SELECT y FROM c2 ORDER BY y, x", &["sad", "sad", "ok", "ok", "happy", "happy"]),
            ("SELECT top FROM c3", &["happy"]),
            ("SELECT m FROM c6", &["happy"]),
            ("SELECT l FROM c5 ORDER BY l", &["sad", "ok", "ok"]),
        ],
    )
    .await;
    assert_eq!(code(&c, "INSERT INTO c4 VALUES ('nope', 1)").await, "22P02");
}

/// The enum columns of a temporary table go by their labels' order, however
/// the table was made, and not by a permanent table of its name. Mutation:
/// `with_temporaries` left out of the statement path, each goes by its text
/// or by the hidden table's types; a view's tables looked up among the
/// session's, or one entry for both tables, the last six are wrong.
#[tokio::test(flavor = "multi_thread")]
async fn a_temporary_table_orders_its_enums() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    for sql in [
        "CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy')",
        "CREATE TABLE en (id INT, m mood)",
        "INSERT INTO en VALUES (1, 'happy'), (2, 'sad'), (3, 'ok')",
        "CREATE TEMP TABLE b1 (l mood)",
        "INSERT INTO b1 SELECT m FROM en",
        "CREATE TEMP TABLE b2 AS SELECT id, m FROM en",
        // A text column hidden by an enum, and an enum by a text.
        "CREATE TABLE sh (l TEXT)",
        "INSERT INTO sh VALUES ('zz'), ('aa'), ('ok')",
        "CREATE TEMP TABLE sh (l mood)",
        "INSERT INTO sh SELECT m FROM en",
        "CREATE TABLE sh2 (l mood)",
        "INSERT INTO sh2 SELECT m FROM en",
        "CREATE TEMP TABLE sh2 (l TEXT)",
        "INSERT INTO sh2 VALUES ('zz'), ('aa'), ('ok')",
        "CREATE TABLE made AS SELECT least(l, 'ok') AS l FROM b1",
        "PREPARE p AS SELECT l FROM b1 ORDER BY l DESC",
    ] {
        run(&c, sql).await;
    }
    answers(
        &c,
        &[
            ("SELECT l FROM b1 ORDER BY l", &["sad", "ok", "happy"]),
            ("SELECT min(l), max(l) FROM b1", &["sad|happy"]),
            ("SELECT count(*) FROM b1 WHERE l > 'sad'", &["2"]),
            ("SELECT x.l FROM b1 x ORDER BY x.l", &["sad", "ok", "happy"]),
            ("WITH w AS (SELECT l FROM b1) SELECT l FROM w ORDER BY l", &["sad", "ok", "happy"]),
            ("EXECUTE p", &["happy", "ok", "sad"]),
            ("SELECT id FROM b2 o WHERE m = (SELECT max(m) FROM b2)", &["1"]),
            ("SELECT id, row_number() OVER (ORDER BY m) FROM b2 ORDER BY m", &["2|1", "3|2", "1|3"]),
            ("SELECT l FROM made ORDER BY l", &["sad", "ok", "ok"]),
            ("SELECT l FROM sh ORDER BY l", &["sad", "ok", "happy"]),
            ("SELECT max(l) FROM pg_temp.sh", &["happy"]),
            ("SELECT l FROM public.sh ORDER BY l", &["aa", "ok", "zz"]),
            ("SELECT l FROM sh2 ORDER BY l", &["aa", "ok", "zz"]),
            ("SELECT l FROM public.sh2 ORDER BY l", &["sad", "ok", "happy"]),
        ],
    )
    .await;
    // Both tables of one name: a view reads the permanent one, and so does
    // a statement that writes `public.` beside the temporary one.
    for sql in [
        "CREATE TABLE bo (id INT PRIMARY KEY, m mood)",
        "INSERT INTO bo VALUES (1, 'happy'), (2, 'sad'), (3, 'ok')",
        "CREATE VIEW bv AS SELECT id, m FROM bo",
        "CREATE TEMP TABLE bo (id INT PRIMARY KEY, m TEXT)",
        "INSERT INTO bo VALUES (1, 'zz'), (2, 'aa')",
        "CREATE TEMP TABLE got (id INT, m TEXT)",
        "INSERT INTO got SELECT id, m::text FROM public.bo WHERE m > 'ok' AND id IN (SELECT id FROM bo)",
    ] {
        run(&c, sql).await;
    }
    answers(
        &c,
        &[
            ("SELECT m FROM bv ORDER BY m", &["sad", "ok", "happy"]),
            ("SELECT max(m), count(*) FILTER (WHERE m > 'ok') FROM bv", &["happy|1"]),
            ("SELECT v.m FROM bv v JOIN bo ON bo.id = v.id ORDER BY v.m", &["sad", "happy"]),
            ("SELECT p.m FROM public.bo p JOIN bo ON bo.id = p.id ORDER BY p.m", &["sad", "happy"]),
            ("SELECT bo.m FROM public.bo p JOIN bo ON bo.id = p.id ORDER BY bo.m", &["aa", "zz"]),
            ("SELECT * FROM got", &["1|happy"]),
        ],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_restarted_identity_does_not_follow_a_detached_partition() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    for sql in [
        "CREATE TABLE ig (id BIGINT GENERATED ALWAYS AS IDENTITY, d INT) PARTITION BY RANGE (d)",
        "CREATE TABLE ig1 PARTITION OF ig FOR VALUES FROM (0) TO (10)",
        "CREATE TABLE ig2 PARTITION OF ig FOR VALUES FROM (10) TO (20)",
        "INSERT INTO ig (d) VALUES (1), (11), (12)",
        "ALTER TABLE ig DETACH PARTITION ig2",
        // Taken back, the numbers go on.
        "BEGIN",
        "TRUNCATE ig RESTART IDENTITY",
        "ROLLBACK",
        "INSERT INTO ig (d) VALUES (3)",
    ] {
        run(&c, sql).await;
    }
    answers(&c, &[("SELECT id >= 4 FROM ig WHERE d = 3", &["t"])]).await;
    for sql in ["TRUNCATE ig RESTART IDENTITY", "INSERT INTO ig (d) VALUES (5)", "INSERT INTO ig (d) VALUES (6)"] {
        run(&c, sql).await;
    }
    answers(&c, &[("SELECT id, d FROM ig ORDER BY id", &["1|5", "2|6"]), ("SELECT id FROM ig2 ORDER BY id", &["2", "3"])]).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn small_statements_answer_as_postgresql_does() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    run(&c, "CREATE TABLE sa (id INT PRIMARY KEY, v INT, n TEXT)").await;
    run(&c, "INSERT INTO sa VALUES (1, 10, 'x'), (2, 30, 'y'), (3, 20, NULL)").await;
    answers(
        &c,
        &[
            ("SELECT 1 + CASE WHEN v > 15 THEN abs(v) ELSE abs(0) END FROM sa ORDER BY id", &["1", "31", "21"]),
            ("SELECT any_value(n ORDER BY v DESC) FROM sa", &["y"]),
            ("SELECT count(*) FROM sa GROUP BY 'k'::text", &["3"]),
            ("SELECT count(*) FROM sa WHERE false GROUP BY 'k'::text", &[]),
            ("SELECT \"n\"::\"varchar\" FROM sa ORDER BY id", &["x", "y", "NULL"]),
            // A function's column that is called as the table around it.
            ("SELECT id, (SELECT count(*) FROM generate_series(1, 5) z(sa) WHERE sa <= 2) FROM sa ORDER BY id", &["1|2", "2|2", "3|2"]),
            ("SELECT id FROM sa, LATERAL (SELECT max(sa) FROM unnest(ARRAY[1, 2]) z(sa)) q ORDER BY id", &["1", "2", "3"]),
        ],
    )
    .await;
    // A default that computes with the sequence's number.
    run(&c, "CREATE SEQUENCE q").await;
    run(&c, "CREATE TABLE dn (a INT DEFAULT nextval('q') + 100, b INT DEFAULT 100 + nextval('q'), v INT)").await;
    run(&c, "INSERT INTO dn (v) VALUES (1), (2)").await;
    answers(&c, &[("SELECT * FROM dn ORDER BY v", &["101|102|1", "103|104|2"])]).await;
    refusals(&c, &[("SELECT id FROM sa WHERE v betwen 1 AND 30", "42601")]).await;
}
