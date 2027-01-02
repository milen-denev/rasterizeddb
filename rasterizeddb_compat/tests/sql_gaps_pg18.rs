//! Statements that were refused, or answered where they are refused, beside
//! PostgreSQL 18. Every expected answer is PostgreSQL 18's.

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

/// A value cast from a document in an `IN` list or a range, on either side.
#[tokio::test(flavor = "multi_thread")]
async fn a_value_cast_from_a_document_stands_in_a_list_or_a_range() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    run(&c, "CREATE TABLE doc_t (id INT PRIMARY KEY, d DATE, n INT, v NUMERIC, doc JSONB)").await;
    run(
        &c,
        r#"INSERT INTO doc_t VALUES (1, '2024-01-01', 5, 1.5, '{"k":"2024-01-01","j":"2024-02-01","n":"5"}'),
           (2, '2024-03-01', 5, 1.5, '{"k":"2024-01-01","j":"2024-04-01","n":"7"}'),
           (3, NULL, 5, 1.5, '{"k":"2024-01-01"}'), (4, '2024-01-01', 5, 7, '{}')"#,
    )
    .await;
    let mut wrong = Vec::new();
    let cases: &[(&str, &[&str])] = &[
        ("d IN ((doc->>'k')::date)", &["1"]),
        ("d IN ((doc->>'k')::date, '2024-03-01')", &["1", "2"]),
        ("d NOT IN ((doc->>'k')::date)", &["2"]),
        ("d NOT IN ((doc->>'k')::date, NULL)", &[]),
        ("NOT (d IN ((doc->>'k')::date, '2024-05-01'))", &["2"]),
        ("(doc->>'k')::date IN (d)", &["1"]),
        ("(doc->>'k')::date IN (d, '2024-03-01')", &["1"]),
        ("(doc->>'k')::date IN ((doc->>'j')::date, (doc->>'k')::date)", &["1", "2", "3"]),
        ("d BETWEEN (doc->>'k')::date AND (doc->>'j')::date", &["1", "2"]),
        ("d BETWEEN (doc->>'k')::date AND '2024-02-01'", &["1"]),
        ("d BETWEEN '2023-01-01' AND (doc->>'k')::date", &["1"]),
        ("d NOT BETWEEN (doc->>'k')::date AND '2024-02-01'", &["2"]),
        ("d BETWEEN SYMMETRIC (doc->>'j')::date AND (doc->>'k')::date", &["1", "2"]),
        ("(doc->>'k')::date BETWEEN '2023-01-01' AND d", &["1", "2"]),
        ("(doc->>'k')::date BETWEEN d AND '2025-01-01'", &["1"]),
        ("n IN (9, (doc->>'n')::int) OR id = 3", &["1", "3"]),
        ("n BETWEEN (doc->>'n')::int AND 9 AND id < 9", &["1"]),
        ("v IN ((doc->>'n')::numeric, 7)", &["4"]),
    ];
    for (condition, expected) in cases {
        let sql = format!("SELECT id FROM doc_t WHERE {condition} ORDER BY id");
        match c.simple_query(&sql).await {
            Err(e) => wrong.push(format!("{condition}: {e}")),
            Ok(_) => {
                let got = rows(&c, &sql).await;
                if got != *expected {
                    wrong.push(format!("{condition}: {got:?}, not {expected:?}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    answers(
        &c,
        &[("SELECT a.id FROM doc_t a JOIN doc_t b ON a.id = b.id WHERE a.n IN ((b.doc->>'n')::int, 6) ORDER BY 1", &["1"])],
    )
    .await;
}

/// `FOR UPDATE` and its like write to the rows they lock: a read-only
/// transaction refuses them, except over a temporary table.
#[tokio::test(flavor = "multi_thread")]
async fn a_read_only_transaction_locks_no_rows() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    run(&c, "CREATE TABLE t (id INT PRIMARY KEY, v INT); INSERT INTO t VALUES (1, 4)").await;
    run(&c, "CREATE TABLE pp (id INT PRIMARY KEY) PARTITION BY RANGE (id)").await;
    run(&c, "CREATE TABLE pp1 PARTITION OF pp FOR VALUES FROM (0) TO (9)").await;
    run(&c, "INSERT INTO pp VALUES (1)").await;
    run(&c, "CREATE TEMP TABLE tt (id INT PRIMARY KEY)").await;
    run(&c, "INSERT INTO tt VALUES (1)").await;
    let kept = c.prepare("SELECT v FROM t WHERE id = $1 FOR UPDATE").await.expect("prepare");
    // Often enough for a plan that is kept to be used.
    for _ in 0..8 {
        assert_eq!(c.query(&kept, &[&1i32]).await.expect("locks").len(), 1);
    }
    for sql in [
        "SELECT id FROM t FOR UPDATE",
        "SELECT id FROM t FOR NO KEY UPDATE",
        "SELECT id FROM t FOR SHARE",
        "SELECT id FROM t WHERE id = 1 FOR KEY SHARE",
        "SELECT id FROM t WHERE id = 1 FOR UPDATE SKIP LOCKED",
        "DO $$ BEGIN PERFORM id FROM t FOR UPDATE; END $$",
        "SELECT t.id FROM t JOIN pp ON pp.id = t.id FOR UPDATE",
        "SELECT id FROM pp FOR UPDATE",
        "SELECT * FROM (SELECT id FROM t FOR UPDATE) x",
        "WITH x AS (SELECT id FROM t FOR UPDATE) SELECT * FROM x",
        "SELECT id FROM pp WHERE id IN (SELECT id FROM t FOR UPDATE)",
    ] {
        run(&c, "BEGIN READ ONLY").await;
        let got = code(&c, sql).await;
        run(&c, "ROLLBACK").await;
        assert_eq!(got, "25006", "{sql}");
    }
    run(&c, "BEGIN READ ONLY").await;
    let refused = c.query(&kept, &[&1i32]).await.expect_err("a kept statement");
    assert_eq!(refused.code().map(|s| s.code()), Some("25006"), "{refused}");
    run(&c, "ROLLBACK").await;
    run(&c, "BEGIN READ ONLY").await;
    run(&c, "EXPLAIN SELECT id FROM t FOR UPDATE").await;
    assert_eq!(rows(&c, "SELECT id FROM tt FOR UPDATE").await, ["1"]);
    assert_eq!(rows(&c, "SELECT id FROM t").await, ["1"]);
    run(&c, "COMMIT").await;
    run(&c, "SET default_transaction_read_only = on").await;
    assert_eq!(code(&c, "SELECT id FROM t FOR SHARE").await, "25006");
    run(&c, "SET default_transaction_read_only = off").await;
    assert_eq!(rows(&c, "SELECT id FROM t FOR SHARE").await, ["1"]);
}

/// A handler's condition that PostgreSQL does not know is refused where the
/// body is written, not passed over when it runs.
#[tokio::test(flavor = "multi_thread")]
async fn an_unknown_exception_condition_is_refused() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    let function = |condition: &str| {
        format!(
            "CREATE OR REPLACE FUNCTION f() RETURNS int LANGUAGE plpgsql AS $$ BEGIN RETURN 1 / 0; EXCEPTION WHEN {condition} THEN RETURN 7; END $$"
        )
    };
    let block = |condition: &str| format!("DO $$ BEGIN PERFORM 1; EXCEPTION WHEN {condition} THEN NULL; END $$");
    for condition in ["bogus", "no_data", "division_by_zero OR bogus"] {
        assert_eq!(code(&c, &function(condition)).await, "42704", "{condition}");
        assert_eq!(code(&c, &block(condition)).await, "42704", "{condition}");
    }
    assert_eq!(code(&c, "SELECT f()").await, "42883");
    for condition in ["division_by_zero", "fdw_error OR Division_By_Zero", "data_exception", "SQLSTATE '22012'", "others"] {
        run(&c, &function(condition)).await;
        assert_eq!(rows(&c, "SELECT f()").await, ["7"], "{condition}");
        run(&c, &block(condition)).await;
    }
    // A restore writes its functions unread.
    run(&c, "SET check_function_bodies = off").await;
    run(&c, &function("bogus")).await;
}

/// A name without `AS` after an array or an array's cast, in a derived table.
#[tokio::test(flavor = "multi_thread")]
async fn an_array_in_a_derived_table_is_named_without_as() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    run(&c, "CREATE TABLE t (id INT PRIMARY KEY, v INT[]); INSERT INTO t VALUES (1, '{4,5}')").await;
    answers(
        &c,
        &[
            ("SELECT a FROM (SELECT ARRAY[1.5] a) x", &["{1.5}"]),
            ("SELECT a FROM (SELECT '{1}'::int[] a) x", &["{1}"]),
            ("SELECT a FROM (SELECT '{1}'::int[]a) x", &["{1}"]),
            ("SELECT a, b FROM (SELECT ARRAY[1] a, 2 b) x", &["{1}|2"]),
            ("SELECT a FROM (SELECT '{1}'::numeric(5,2)[] a) x", &["{1.00}"]),
            ("SELECT a FROM (SELECT 'abcd'::character varying(3) a) x", &["abc"]),
            ("SELECT \"A b\" FROM (SELECT ARRAY[id] \"A b\" FROM t) x", &["{1}"]),
            ("SELECT a FROM (SELECT v[1] a FROM t) x", &["4"]),
            ("SELECT a FROM (SELECT v::text[] a FROM t) x", &["{4,5}"]),
            ("WITH x AS (SELECT '{1}'::int[] a) SELECT a FROM x", &["{1}"]),
        ],
    )
    .await;
}

/// The left side of an `IN` list is computed once, not once per item.
#[tokio::test(flavor = "multi_thread")]
async fn nextval_beside_a_list_is_called_once() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    run(&c, "CREATE SEQUENCE s").await;
    // Each takes the sequence's next number: 1, 2, 3, …
    for (sql, expected) in [
        ("SELECT nextval('s') IN (7, 8, 1)", "t"),
        ("SELECT nextval('s') NOT IN (1, 3, 4)", "t"),
        ("SELECT nextval('s') IN (2.5, 3.0)", "t"),
        ("SELECT nextval('s') IN (1, NULL)", "NULL"),
        ("SELECT nextval('s') + 0 IN (9, 5)", "t"),
        ("SELECT currval('s')", "5"),
    ] {
        assert_eq!(rows(&c, sql).await, [expected], "{sql}");
    }
    run(&c, "CREATE TABLE t (id INT PRIMARY KEY); INSERT INTO t VALUES (1), (2)").await;
    assert_eq!(rows(&c, "SELECT id, nextval('s') IN (7, 9) FROM t ORDER BY id").await, ["1|f", "2|t"]);
    assert_eq!(rows(&c, "SELECT currval('s')").await, ["7"]);
}

/// `ONLY t`, `ONLY (t)` and `t *` where a statement names tables to lock,
/// analyse or vacuum.
#[tokio::test(flavor = "multi_thread")]
async fn lock_and_analyze_take_only() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    run(&c, "CREATE TABLE t (id INT PRIMARY KEY)").await;
    run(&c, "CREATE TABLE \"only\" (id INT PRIMARY KEY)").await;
    run(&c, "CREATE TABLE pp (id INT PRIMARY KEY) PARTITION BY RANGE (id)").await;
    run(&c, "CREATE TABLE pp1 PARTITION OF pp FOR VALUES FROM (0) TO (9)").await;
    run(&c, "BEGIN").await;
    for sql in [
        "LOCK TABLE ONLY t",
        "LOCK ONLY t IN SHARE MODE",
        "LOCK TABLE t *, ONLY (t)",
        "LOCK TABLE \"only\"",
        "LOCK TABLE ONLY pp",
    ] {
        run(&c, sql).await;
    }
    run(&c, "COMMIT").await;
    for sql in ["ANALYZE ONLY t", "ANALYZE ONLY t (id), t", "ANALYZE \"only\"", "ANALYZE ONLY pp", "VACUUM ONLY t", "VACUUM ONLY (t)"] {
        run(&c, sql).await;
    }
    refusals(&c, &[("ANALYZE ONLY nope", "42P01")]).await;
    run(&c, "BEGIN").await;
    assert_eq!(code(&c, "LOCK TABLE ONLY nope").await, "42P01");
    run(&c, "ROLLBACK").await;
}

/// The same where the text of the item is kept or read again: a view, a table
/// made of a query, an array that a subquery gives, a prepared statement.
#[tokio::test(flavor = "multi_thread")]
async fn an_array_is_named_without_as_wherever_its_text_is_kept() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    run(&c, "CREATE TABLE ua (id INT, tx TEXT, ia INT[]); INSERT INTO ua VALUES (1, '{7}', '{1,2}')").await;
    for sql in [
        "CREATE VIEW v1 AS SELECT id, tx::int[] z FROM ua",
        "CREATE VIEW v2 AS SELECT id, (SELECT array_agg(b.id) FROM ua b) q FROM ua",
        "CREATE MATERIALIZED VIEW v3 AS SELECT id, (SELECT array_agg(b.id) FROM ua b) q FROM ua",
        "CREATE TABLE c1 AS SELECT ia::text[] x FROM ua",
        "CREATE TABLE c2 AS SELECT id, (SELECT array_agg(b.id) FROM ua b) q FROM ua",
        "CREATE TABLE c3 AS SELECT (SELECT array_agg(id) FROM ua) q",
        "CREATE TABLE c4 (id INT, q INT[]); INSERT INTO c4 SELECT id, (SELECT array_agg(b.id) FROM ua b) q FROM ua",
    ] {
        run(&c, sql).await;
    }
    answers(
        &c,
        &[
            ("SELECT * FROM v1", &["1|{7}"]),
            ("SELECT * FROM v2", &["1|{1}"]),
            ("SELECT * FROM v3", &["1|{1}"]),
            ("SELECT x FROM c1", &["{1,2}"]),
            ("SELECT * FROM c2", &["1|{1}"]),
            ("SELECT q FROM c3", &["{1}"]),
            ("SELECT * FROM c4", &["1|{1}"]),
            ("WITH w AS (SELECT tx::int[] x FROM ua) SELECT * FROM w", &["{7}"]),
            ("WITH w AS (SELECT array_agg(id)::text[] x FROM ua) SELECT * FROM w", &["{1}"]),
        ],
    )
    .await;
    // Described before it runs.
    for (sql, names) in [
        ("SELECT tx::int[] a FROM ua", &["a"][..]),
        ("SELECT ia::text[] b, id c FROM ua", &["b", "c"]),
        ("SELECT max(id) m, array_agg(id)::bigint[] x FROM ua", &["m", "x"]),
        ("SELECT tx::int[] a FROM ua ORDER BY a", &["a"]),
        ("SELECT '{1}'::int[] a", &["a"]),
        ("SELECT id, tx::int[] z FROM ua GROUP BY id, tx::int[]", &["id", "z"]),
    ] {
        let rows = c.query(sql, &[]).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(rows.len(), 1, "{sql}");
        assert_eq!(rows[0].columns().iter().map(|c| c.name()).collect::<Vec<_>>(), names, "{sql}");
    }
}
