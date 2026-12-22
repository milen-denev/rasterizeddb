//! A subquery's array, `bytea` and range values, `ANY` over them, and a
//! `WITH` inside a derived table or another `WITH`. The answers are
//! PostgreSQL 18's.

use rasterizeddb_compat::TestServer;
use tokio_postgres::{Client, SimpleQueryMessage};

async fn connect(server: &TestServer) -> Client {
    let (client, conn) = tokio_postgres::connect(&server.url(), tokio_postgres::NoTls).await.expect("connects");
    tokio::spawn(conn);
    client
}

/// The statement's rows on both protocols' own paths: run as text, and
/// prepared, whose description must be of as many columns.
async fn answers(c: &Client, sql: &str, right: &[&str]) {
    let got: Vec<String> = c
        .simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e:?}"))
        .iter()
        .filter_map(|m| match m {
            SimpleQueryMessage::Row(r) => {
                Some((0..r.len()).map(|i| r.get(i).unwrap_or("NULL").to_string()).collect::<Vec<_>>().join("|"))
            }
            _ => None,
        })
        .collect();
    assert_eq!(got, right, "{sql}");
    let prepared = c.query(sql, &[]).await.unwrap_or_else(|e| panic!("prepared: {sql}: {e:?}"));
    assert_eq!(prepared.len(), right.len(), "prepared: {sql}");
}

async fn sample(c: &Client) {
    c.batch_execute(
        "CREATE TABLE arrs (k INT PRIMARY KEY, v INT[], t TEXT[], b BYTEA, r INT4RANGE, n NUMERIC(8,2)[]);\
         INSERT INTO arrs VALUES (1, ARRAY[1,2], ARRAY['a','b c'], '\\x0102', '[1,5)', ARRAY[1.50,2.25]);\
         INSERT INTO arrs VALUES (2, ARRAY[7], NULL, NULL, NULL, NULL);\
         CREATE TABLE p (id INT PRIMARY KEY, x INT, y INT);\
         INSERT INTO p VALUES (1,1,1), (2,2,2);",
    )
    .await
    .expect("sample");
}

/// Mutation caught: `cells_as_declared` left out (the stored bytes as text),
/// or a value written without its type in a select list.
#[tokio::test(flavor = "multi_thread")]
async fn a_subquerys_array_bytea_or_range_is_its_value() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    sample(&c).await;
    for (sql, right) in [
        ("SELECT (SELECT v FROM arrs WHERE k = 1), (SELECT t FROM arrs WHERE k = 1)", &["{1,2}|{a,\"b c\"}"][..]),
        ("SELECT (SELECT b FROM arrs WHERE k = 1), (SELECT r FROM arrs WHERE k = 1), (SELECT n FROM arrs WHERE k = 1)", &["\\x0102|[1,5)|{1.50,2.25}"]),
        ("SELECT (SELECT a.v FROM arrs a JOIN p ON p.id = a.k WHERE p.id = 1), (SELECT a.b FROM arrs a JOIN p ON p.id = a.k WHERE p.id = 1)", &["{1,2}|\\x0102"]),
        ("SELECT (SELECT q.v FROM (SELECT v FROM arrs WHERE k = 1) q)", &["{1,2}"]),
        ("SELECT (SELECT t FROM arrs WHERE k = 2), (SELECT v FROM arrs WHERE k = 99) IS NULL", &["NULL|t"]),
        ("SELECT (SELECT v FROM arrs WHERE k = 1)::int[], (SELECT v FROM arrs WHERE k = 1)[1]", &["{1,2}|1"]),
        ("SELECT array_length((SELECT v FROM arrs WHERE k = 1), 1), length((SELECT b FROM arrs WHERE k = 1))", &["2|2"]),
        ("SELECT (SELECT v FROM arrs WHERE k = 1) || 9, pg_typeof((SELECT b FROM arrs WHERE k = 1))", &["{1,2,9}|bytea"]),
        ("SELECT k FROM arrs WHERE v = (SELECT v FROM arrs WHERE k = 1)", &["1"]),
        ("SELECT k FROM arrs WHERE b = (SELECT b FROM arrs WHERE k = 1)", &["1"]),
        ("SELECT k FROM arrs WHERE v IN (SELECT v FROM arrs WHERE k = 1)", &["1"]),
        ("SELECT k FROM arrs WHERE v NOT IN (SELECT v FROM arrs WHERE k = 1)", &["2"]),
        ("SELECT k FROM arrs WHERE v IN ('{1,2}'::int[], '{7}') ORDER BY k", &["1", "2"]),
        ("SELECT k FROM arrs WHERE v NOT IN ('{1,2}', NULL)", &[]),
        ("SELECT k FROM arrs WHERE t IN (SELECT t FROM arrs)", &["1"]),
        ("SELECT a.k FROM arrs a JOIN p ON p.id = a.k WHERE a.v IN (SELECT v FROM arrs WHERE k = 1)", &["1"]),
        ("SELECT k FROM arrs WHERE v @> (SELECT v FROM arrs WHERE k = 2)", &["2"]),
    ] {
        answers(&c, sql, right).await;
    }
    c.batch_execute(
        "INSERT INTO arrs (k, v, t, b) VALUES (3, (SELECT v FROM arrs WHERE k = 1), (SELECT t FROM arrs WHERE k = 1), (SELECT b FROM arrs WHERE k = 1));\
         UPDATE arrs SET v = (SELECT v FROM arrs WHERE k = 1), b = (SELECT b FROM arrs WHERE k = 1) WHERE k = 2;",
    )
    .await
    .expect("written");
    answers(&c, "SELECT k, v, t, b FROM arrs WHERE k > 1 ORDER BY k", &["2|{1,2}|NULL|\\x0102", "3|{1,2}|{a,\"b c\"}|\\x0102"]).await;
}

/// Mutation caught: a NULL element read as the text "NULL", or dropped under
/// `<> ALL`, which it makes never true.
#[tokio::test(flavor = "multi_thread")]
async fn any_and_all_over_an_array_with_nulls_and_over_a_subquerys() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    sample(&c).await;
    for (sql, right) in [
        ("SELECT id FROM p WHERE id = ANY('{1,NULL}'::int[])", &["1"][..]),
        ("SELECT id FROM p WHERE id = ANY('{NULL}'::int[])", &[]),
        ("SELECT id FROM p WHERE id = ANY(NULL::int[])", &[]),
        ("SELECT id FROM p WHERE id <> ALL('{7,NULL}'::int[])", &[]),
        ("SELECT id FROM p WHERE NOT (id = ANY('{7,NULL}'::int[]))", &[]),
        ("SELECT k FROM arrs WHERE 'NULL' = ANY('{\"NULL\"}'::text[]) ORDER BY k", &["1", "2"]),
        ("SELECT id FROM p WHERE '05' = ANY('{5,NULL}'::int[]) ORDER BY id", &["1", "2"]),
        ("SELECT id FROM p WHERE 1.5 = ANY('{1.50}'::numeric[]) AND id = 1", &["1"]),
        ("SELECT id FROM p WHERE NOT ('x' = ANY('{y,NULL}'::text[]))", &[]),
        ("SELECT id FROM p WHERE 'x' <> ALL('{y,z}'::text[]) AND id > 1", &["2"]),
        ("SELECT id FROM p WHERE NOT (id <> ALL('{1,NULL}'::int[]))", &["1"]),
        ("SELECT id FROM p WHERE NOT (id = ANY('{NULL}'::int[]))", &[]),
        ("SELECT a.id FROM p a JOIN p b ON a.id = b.id AND 5 = ANY('{5}'::int[]) ORDER BY 1", &["1", "2"]),
        ("SELECT 5 = ANY('{5,NULL}'::int[]), 'x' = ANY('{y,NULL}'::text[])", &["t|NULL"]),
        ("SELECT id FROM p WHERE id = ANY((SELECT v FROM arrs WHERE k = 1)::int[]) ORDER BY id", &["1", "2"]),
        ("SELECT id FROM p WHERE id = ANY((SELECT v FROM arrs WHERE k = 9)::int[])", &[]),
        ("SELECT id FROM p WHERE id <> ALL((SELECT v FROM arrs WHERE k = 2)::int[]) ORDER BY id", &["1", "2"]),
        ("SELECT id FROM p WHERE NOT (id = ANY((SELECT v FROM arrs WHERE k = 9)::int[]))", &[]),
        ("SELECT id FROM p WHERE id = ANY(('{1,2}')::int[]) ORDER BY id", &["1", "2"]),
    ] {
        answers(&c, sql, right).await;
    }
}

/// Mutations caught: `hoist_nested_with` left out; a definition moved under
/// its own name, over the outer one of that name; `RECURSIVE` lost.
#[tokio::test(flavor = "multi_thread")]
async fn a_with_inside_a_derived_table_or_a_with() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    sample(&c).await;
    const COUNT: &str = "WITH RECURSIVE r AS (SELECT 1 AS a UNION ALL SELECT a + 1 FROM r WHERE a < 3)";
    for (sql, right) in [
        (format!("SELECT * FROM ({COUNT} SELECT a FROM r) x ORDER BY a"), &["1", "2", "3"][..]),
        (format!("WITH q AS ({COUNT} SELECT a FROM r) SELECT a FROM q ORDER BY a"), &["1", "2", "3"]),
        (format!("SELECT ({COUNT} SELECT max(a) FROM r)"), &["3"]),
        (format!("SELECT id FROM p WHERE id IN ({COUNT} SELECT a FROM r WHERE a > 1)"), &["2"]),
        (format!("SELECT id FROM p WHERE EXISTS ({COUNT} SELECT 1 FROM r WHERE a = 3) ORDER BY id"), &["1", "2"]),
        ("SELECT * FROM (WITH q AS (SELECT 1 AS a) SELECT a FROM q) x".into(), &["1"]),
        ("WITH o AS (SELECT 5 AS v) SELECT * FROM (WITH q AS (SELECT v + 1 AS w FROM o) SELECT w FROM q) x".into(), &["6"]),
        ("WITH o AS (SELECT 5 AS v) SELECT x.v, o.v FROM (WITH o AS (SELECT 9 AS v) SELECT v FROM o) x, o".into(), &["9|5"]),
        ("WITH o AS (SELECT 5 AS v), z AS (WITH o AS (SELECT 9 AS v) SELECT v FROM o) SELECT z.v, o.v FROM z, o".into(), &["9|5"]),
        ("WITH a AS (WITH b AS (WITH c AS (SELECT 3 AS n) SELECT n + 1 AS n FROM c) SELECT n + 1 AS n FROM b) SELECT n FROM a".into(), &["5"]),
        ("SELECT p.id, x.n FROM p JOIN (WITH q AS (SELECT id, count(*) AS n FROM p GROUP BY id) SELECT * FROM q) x ON x.id = p.id ORDER BY 1".into(), &["1|1", "2|1"]),
        ("SELECT * FROM (WITH q AS (SELECT 1 AS a) SELECT a FROM q UNION ALL SELECT 2) x ORDER BY a".into(), &["1", "2"]),
    ] {
        answers(&c, &sql, right).await;
    }
    c.batch_execute(&format!("CREATE VIEW counted AS {COUNT} SELECT a FROM r")).await.expect("a view over a recursion");
    answers(&c, "SELECT sum(a) FROM counted", &["6"]).await;
}

/// Mutations caught: the term refused; read as a filter after the join, which
/// loses the left rows; the described name taken from the cast.
#[tokio::test(flavor = "multi_thread")]
async fn an_on_term_without_a_column_and_a_with_subquerys_name() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    sample(&c).await;
    for (sql, right) in [
        ("SELECT a.id, b.id FROM p a JOIN p b ON a.id = b.id AND 5 = 5 ORDER BY 1", &["1|1", "2|2"][..]),
        ("SELECT a.id, b.id FROM p a JOIN p b ON a.id = b.id AND 5 = 6", &[]),
        ("SELECT a.id, b.id FROM p a LEFT JOIN p b ON a.id = b.id AND 5 = 6 ORDER BY 1", &["1|NULL", "2|NULL"]),
        ("SELECT a.id, b.id FROM p a RIGHT JOIN p b ON a.id = b.id AND 5 = 6 ORDER BY 2", &["NULL|1", "NULL|2"]),
        ("SELECT a.id, b.id FROM p a FULL JOIN p b ON a.id = b.id AND 5 = 6 ORDER BY 1, 2", &["1|NULL", "2|NULL", "NULL|1", "NULL|2"]),
        ("SELECT a.id, b.id FROM p a LEFT JOIN p b ON a.id = b.id AND NULL::int = 5 ORDER BY 1", &["1|NULL", "2|NULL"]),
        ("SELECT a.id, b.id FROM p a LEFT JOIN p b ON a.id = b.id AND true ORDER BY 1", &["1|1", "2|2"]),
        ("SELECT count(*) FROM p a JOIN p b ON a.id = b.id AND now() > '2000-01-01'", &["2"]),
    ] {
        answers(&c, sql, right).await;
    }
    for sql in ["SELECT a.id FROM p a JOIN p b ON a.id = b.id AND zz = 5", "SELECT a.id FROM p a LEFT JOIN p b ON a.id = b.id AND b.zz = 5"] {
        assert!(c.simple_query(sql).await.is_err(), "{sql}");
    }
    for sql in [
        "WITH r AS (SELECT 1 AS a) SELECT (SELECT max(a) FROM r)",
        "SELECT (WITH RECURSIVE r AS (SELECT 1 AS a UNION ALL SELECT a + 1 FROM r WHERE a < 3) SELECT max(a) FROM r)",
    ] {
        let prepared = c.prepare(sql).await.expect(sql);
        assert_eq!(prepared.columns().iter().map(|c| c.name()).collect::<Vec<_>>(), ["max"], "{sql}");
    }
}

/// Mutation caught: `ONLY` dropped for a partitioned table, or read as a name.
#[tokio::test(flavor = "multi_thread")]
async fn only_of_a_partitioned_table_reads_no_row() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    c.batch_execute(
        "CREATE TABLE ev (id INT, d DATE) PARTITION BY RANGE (d);\
         CREATE TABLE ev_1 PARTITION OF ev FOR VALUES FROM ('2024-01-01') TO ('2025-01-01');\
         INSERT INTO ev VALUES (1, '2024-05-05');",
    )
    .await
    .expect("partitions");
    answers(&c, "SELECT id FROM ONLY ev", &[]).await;
    answers(&c, "SELECT count(*) FROM ONLY (ev)", &["0"]).await;
    answers(&c, "SELECT e.id FROM ONLY ev e JOIN ev x ON x.id = e.id", &[]).await;
    answers(&c, "SELECT id FROM ONLY ev_1", &["1"]).await;
}

/// Mutation caught: `DROP IDENTITY` reported done and the column still
/// numbered.
#[tokio::test(flavor = "multi_thread")]
async fn an_identity_is_dropped() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    c.batch_execute("CREATE TABLE d (id INT GENERATED BY DEFAULT AS IDENTITY, a INT); INSERT INTO d (a) VALUES (1); ALTER TABLE d ALTER COLUMN id DROP IDENTITY")
        .await
        .expect("dropped");
    let e = c.batch_execute("INSERT INTO d (a) VALUES (2)").await.expect_err("NOT NULL stays");
    assert_eq!(e.code().map(|c| c.code()), Some("23502"), "{e:?}");
    assert!(c.batch_execute("ALTER TABLE d ALTER COLUMN id DROP IDENTITY").await.is_err());
    c.batch_execute("ALTER TABLE d ALTER COLUMN id DROP IDENTITY IF EXISTS").await.expect("skipped");
}
