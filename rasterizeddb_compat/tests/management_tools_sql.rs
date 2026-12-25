//! Statements database management tools send (DBeaver, pgAdmin, DbGate,
//! Metabase, a dump tool), each refused, answered wrong or not stopped
//! before. The answers are PostgreSQL 17's.

use rasterizeddb_compat::TestServer;
use std::time::{Duration, Instant};
use tokio_postgres::types::Type;
use tokio_postgres::SimpleQueryMessage;

async fn connect(server: &TestServer) -> tokio_postgres::Client {
    let (client, conn) = tokio_postgres::connect(&server.url(), tokio_postgres::NoTls).await.expect("connects");
    tokio::spawn(conn);
    client
}

/// A statement's rows on the simple protocol, `|` between the columns.
async fn simple(client: &tokio_postgres::Client, sql: &str) -> Vec<String> {
    client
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
        .collect()
}

/// A one-column text statement on both protocols: the same rows.
async fn both(client: &tokio_postgres::Client, sql: &str, right: &[&str]) {
    assert_eq!(simple(client, sql).await, right, "simple: {sql}");
    let rows = client.query(sql, &[]).await.unwrap_or_else(|e| panic!("extended: {sql}: {e:?}"));
    let got: Vec<String> = rows.iter().map(|r| r.get::<_, String>(0)).collect();
    assert_eq!(got, right, "extended: {sql}");
}

async fn sample(client: &tokio_postgres::Client) {
    client
        .batch_execute(
            "CREATE TABLE customers (id INT PRIMARY KEY, name TEXT NOT NULL, state TEXT);\
             CREATE TABLE orders (id INT PRIMARY KEY, customer_id INT NOT NULL REFERENCES customers(id), at TIMESTAMP);\
             CREATE TABLE \"Mixed Case\" (\"Key One\" INT PRIMARY KEY, \"a.b\" TEXT);\
             INSERT INTO customers VALUES (1, 'Ann', 'happy'), (2, 'Bob', 'sad'), (3, 'Cid', 'happy');\
             INSERT INTO orders VALUES (10, 1, '2024-01-02 03:04:05'), (11, 1, '2024-02-02 00:00:00'), (12, 2, NULL);\
             INSERT INTO \"Mixed Case\" VALUES (1, 'dot');",
        )
        .await
        .expect("sample");
}

/// Mutation caught: `call_names_unquoted` left out of one path (select list,
/// WHERE, join, after `pg_catalog.`), or of the description.
#[tokio::test(flavor = "multi_thread")]
async fn a_function_name_in_quotes_is_the_function() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    sample(&c).await;
    both(&c, "SELECT \"substring\"('abcdef', 3)", &["cdef"]).await;
    both(&c, "SELECT pg_catalog.\"lower\"('ABC')", &["abc"]).await;
    both(&c, "SELECT \"count\"(*)::text FROM customers", &["3"]).await;
    both(&c, "SELECT name FROM customers WHERE \"lower\"(name) = 'bob'", &["Bob"]).await;
    both(
        &c,
        "SELECT \"upper\"(k.name) FROM customers k JOIN orders o ON o.customer_id = k.id WHERE \"lower\"(k.name) = 'bob'",
        &["BOB"],
    )
    .await;
}

/// DBeaver's constraint reader, as it is sent. Mutation caught: the quoted
/// `"substring"` in a CASE over a four-way catalogue join not read as a call.
#[tokio::test(flavor = "multi_thread")]
async fn dbeavers_constraint_query_answers() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    sample(&c).await;
    c.batch_execute("CREATE TABLE stock (id INT PRIMARY KEY, n INT CONSTRAINT stock_n CHECK (n > 0))").await.expect("stock");
    let oid = simple(&c, "SELECT oid FROM pg_class WHERE relname = 'stock'").await.remove(0);
    let sql = format!(
        "SELECT c.oid,c.*,t.relname as tabrelname,rt.relnamespace as refnamespace,d.description, case when c.contype='c' then \"substring\"(pg_get_constraintdef(c.oid), 7) else null end consrc_copy\n\
         FROM pg_catalog.pg_constraint c\n\
         INNER JOIN pg_catalog.pg_class t ON t.oid=c.conrelid\n\
         LEFT OUTER JOIN pg_catalog.pg_class rt ON rt.oid=c.confrelid\n\
         LEFT OUTER JOIN pg_catalog.pg_description d ON d.objoid=c.oid AND d.objsubid=0 AND d.classoid='pg_constraint'::regclass\n\
         WHERE c.conrelid={oid}\n\
         ORDER BY c.oid"
    );
    let mut found: Vec<(String, Option<String>)> = c
        .simple_query(&sql)
        .await
        .unwrap_or_else(|e| panic!("{e:?}"))
        .iter()
        .filter_map(|m| match m {
            SimpleQueryMessage::Row(r) => {
                Some((r.get("conname").expect("a name").to_string(), r.get("consrc_copy").map(str::to_string)))
            }
            _ => None,
        })
        .collect();
    found.sort();
    let names: Vec<&str> = found.iter().map(|(n, _)| n.as_str()).collect();
    assert_eq!(names, ["stock_id_not_null", "stock_n", "stock_pkey"]);
    let check = found[1].1.as_deref().expect("the check's text");
    assert!(check.contains("n > 0") && !check.contains("CHECK"), "{check}");
    assert_eq!((&found[0].1, &found[2].1), (&None, &None));
}

/// Mutation caught: a join in parentheses left unread after a WITH, as in
/// pgAdmin's column query ("missing FROM-clause entry for table cs").
#[tokio::test(flavor = "multi_thread")]
async fn a_parenthesised_join_after_a_with() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    sample(&c).await;
    assert_eq!(
        simple(
            &c,
            "WITH w AS (SELECT 12 AS n) SELECT k.name, o.id, w.n FROM customers k \
             LEFT OUTER JOIN (orders o JOIN customers c ON c.id = o.customer_id AND c.name = 'Bob') ON o.customer_id = k.id \
             LEFT OUTER JOIN w ON w.n = o.id ORDER BY k.id"
        )
        .await,
        ["Ann|NULL|NULL", "Bob|12|12", "Cid|NULL|NULL"]
    );
}

/// Mutation caught: `nested_with_queries` missing one place, or a
/// correlated body losing the outer row.
#[tokio::test(flavor = "multi_thread")]
async fn a_with_query_stands_where_a_subquery_does() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    sample(&c).await;
    assert_eq!(simple(&c, "SELECT (WITH c AS (SELECT 1 AS a, 2 AS b) SELECT a FROM c)").await, ["1"]);
    assert_eq!(simple(&c, "SELECT EXISTS (WITH v AS (SELECT 1 AS a) SELECT a FROM v)").await, ["t"]);
    assert_eq!(
        simple(&c, "SELECT ARRAY(WITH RECURSIVE r AS (SELECT 1 AS a UNION ALL SELECT a+1 FROM r WHERE a<3) SELECT a FROM r)").await,
        ["{1,2,3}"]
    );
    assert_eq!(
        simple(&c, "SELECT name FROM customers WHERE id IN (WITH v AS (SELECT customer_id AS k FROM orders) SELECT k FROM v) ORDER BY id").await,
        ["Ann", "Bob"]
    );
    assert_eq!(
        simple(
            &c,
            "SELECT k.name, (WITH v AS (SELECT o.customer_id AS w FROM orders o) SELECT count(*) FROM v WHERE v.w = k.id) FROM customers k ORDER BY k.id"
        )
        .await,
        ["Ann|2", "Bob|1", "Cid|0"]
    );
}

/// Mutation caught: the schema part kept (42P01), or a quoted name cut at a
/// dot of its own.
#[tokio::test(flavor = "multi_thread")]
async fn a_column_may_be_named_with_its_schema() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    sample(&c).await;
    both(
        &c,
        "SELECT \"public\".\"customers\".\"state\" FROM \"public\".\"customers\" LEFT JOIN orders o ON \"public\".\"customers\".\"id\" = o.customer_id WHERE o.id = 10",
        &["happy"],
    )
    .await;
    assert_eq!(
        simple(
            &c,
            "SELECT count(*), \"public\".\"customers\".\"state\" FROM \"public\".\"customers\" GROUP BY \"public\".\"customers\".\"state\" ORDER BY \"public\".\"customers\".\"state\""
        )
        .await,
        ["2|happy", "1|sad"]
    );
    both(
        &c,
        "SELECT public.customers.name FROM public.customers JOIN public.orders ON public.customers.id = public.orders.customer_id ORDER BY public.orders.id DESC",
        &["Bob", "Ann", "Ann"],
    )
    .await;
    both(&c, "SELECT \"public\".\"Mixed Case\".\"a.b\" FROM \"public\".\"Mixed Case\"", &["dot"]).await;
    both(
        &c,
        "SELECT m.\"a.b\" FROM \"Mixed Case\" m JOIN customers k ON k.id = m.\"Key One\"",
        &["dot"],
    )
    .await;
}

/// Mutation caught: the cast over the subquery's array refused again, or an
/// empty subquery failing in place of matching no row.
#[tokio::test(flavor = "multi_thread")]
async fn a_primary_key_is_read_by_its_column_numbers() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    sample(&c).await;
    let sql = |name: &str| {
        format!(
            "SELECT attname::text FROM pg_attribute WHERE attrelid = 'customers'::regclass AND attnum = \
             ANY((SELECT conkey FROM pg_constraint WHERE conname = '{name}')::int2[])"
        )
    };
    both(&c, &sql("customers_pkey"), &["id"]).await;
    both(&c, &sql("no_such_key"), &[]).await;
}

/// Mutation caught: a right side that is a derived table joined by its text
/// alone, `a.i` lost, or an implicit alias (`1 i`) not read as the column.
#[tokio::test(flavor = "multi_thread")]
async fn derived_tables_join_using_a_column() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    sample(&c).await;
    assert_eq!(
        simple(&c, "SELECT a.i FROM (SELECT 1 i) a JOIN (SELECT 1 i) b USING (i) JOIN (SELECT 1 i) d ON d.i=b.i").await,
        ["1"]
    );
    assert_eq!(
        simple(
            &c,
            "SELECT a.name, b.n FROM (SELECT id, name FROM customers) a JOIN (SELECT customer_id AS id, count(*) AS n FROM orders GROUP BY customer_id) b USING (id) ORDER BY id"
        )
        .await,
        ["Ann|2", "Bob|1"]
    );
}

/// Mutation caught: ` BC` dropped or misplaced on either protocol.
#[tokio::test(flavor = "multi_thread")]
async fn a_date_before_christ_keeps_its_era() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    both(&c, "SELECT '4713-01-01 BC'::date::text", &["4713-01-01 BC"]).await;
    both(&c, "SELECT ('0001-12-31 BC'::date + 1)::text", &["0001-01-01"]).await;
    c.batch_execute("CREATE TABLE eras (id INT PRIMARY KEY, d DATE, ts TIMESTAMP); INSERT INTO eras VALUES (1, '0044-03-15 BC', '0044-03-15 12:00:00 BC'), (2, '2024-02-29', '2024-02-29 01:02:03')")
        .await
        .expect("eras");
    assert_eq!(
        simple(&c, "SELECT d, ts FROM eras ORDER BY d").await,
        ["0044-03-15 BC|0044-03-15 12:00:00 BC", "2024-02-29|2024-02-29 01:02:03"]
    );
    assert_eq!(simple(&c, "SELECT id FROM eras WHERE d = '0044-03-15 BC'").await, ["1"]);
    assert_eq!(simple(&c, "SELECT extract(year FROM d) FROM eras WHERE id = 1").await, ["-44"]);
    // Binary, both ways: chrono's year -43 is 44 BC.
    let day = chrono::NaiveDate::from_ymd_opt(-43, 3, 15).expect("a day");
    let row = c.query_one("SELECT d FROM eras WHERE id = 1", &[]).await.expect("binary read");
    assert_eq!(row.get::<_, chrono::NaiveDate>(0), day);
    c.execute("INSERT INTO eras (id, d) VALUES (3, $1)", &[&day]).await.expect("binary write");
    assert_eq!(simple(&c, "SELECT d FROM eras WHERE id = 3").await, ["0044-03-15 BC"]);
}

/// Mutation caught: one of the spellings refused again.
#[tokio::test(flavor = "multi_thread")]
async fn spellings_the_tools_send() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    sample(&c).await;
    c.batch_execute("CREATE VIEW big AS SELECT id FROM orders WHERE id > 10").await.expect("view");
    for (sql, right) in [
        ("SELECT a FROM (SELECT at a FROM orders WHERE id = 10) x", "2024-01-02 03:04:05"),
        ("SELECT s FROM string_to_array('a,b',',') s", "{a,b}"),
        ("SELECT (SELECT(count(id) > 0) FROM customers)", "t"),
        ("SELECT \"Key One\" FROM ONLY public.\"Mixed Case\"", "1"),
        ("SELECT row_to_json(t) FROM (SELECT 1 AS a) t", "{\"a\":1}"),
        ("SELECT CAST(format('%I.%I','public','customers') AS regclass)", "customers"),
        (
            "WITH v AS (SELECT pg_get_viewdef(oid,true) AS d FROM pg_class WHERE relname='big') SELECT md5(d) IS NOT NULL FROM v",
            "t",
        ),
    ] {
        assert_eq!(simple(&c, sql).await, [right], "{sql}");
    }
}

/// Mutation caught: `ONLY` dropped from a partitioned table, whose rows are
/// all its partitions'.
#[tokio::test(flavor = "multi_thread")]
async fn only_never_reads_a_partitioned_tables_partitions() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    c.batch_execute(
        "CREATE TABLE ev (id INT, d DATE) PARTITION BY RANGE (d);\
         CREATE TABLE ev_1 PARTITION OF ev FOR VALUES FROM ('2024-01-01') TO ('2025-01-01');\
         INSERT INTO ev VALUES (1, '2024-05-05');",
    )
    .await
    .expect("partitions");
    if let Ok(answer) = c.simple_query("SELECT id FROM ONLY ev").await {
        assert!(!answer.iter().any(|m| matches!(m, SimpleQueryMessage::Row(_))), "PostgreSQL returns no row");
    }
}

/// Mutation caught: an array constructor described as `text[]`.
#[tokio::test(flavor = "multi_thread")]
async fn an_array_constructor_has_its_elements_type() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    sample(&c).await;
    for (sql, ty) in [
        ("SELECT ARRAY[1,2]", Type::INT4_ARRAY),
        ("SELECT ARRAY[id, 7] FROM customers", Type::INT4_ARRAY),
        ("SELECT ARRAY['a','b']", Type::TEXT_ARRAY),
    ] {
        let statement = c.prepare(sql).await.unwrap_or_else(|e| panic!("{sql}: {e:?}"));
        assert_eq!(*statement.columns()[0].type_(), ty, "{sql}");
    }
    let row = c.query_one("SELECT ARRAY[1,NULL,2]", &[]).await.expect("binary array");
    assert_eq!(row.get::<_, Vec<Option<i32>>>(0), vec![Some(1), None, Some(2)]);
}

/// A join whose keys are computed and whose pairs are filtered after it:
/// millions of pairs, no scan running.
const LONG_JOIN: &str =
    "SELECT count(*) FROM mid a JOIN mid b ON a.id % 20 = b.id % 20 WHERE a.v || b.v || 'q' LIKE '%z%'";

async fn mid(client: &tokio_postgres::Client) {
    client.batch_execute("CREATE TABLE mid (id INT PRIMARY KEY, v TEXT NOT NULL)").await.expect("create");
    for chunk in (0..12_000).collect::<Vec<i32>>().chunks(1_000) {
        let values = chunk.iter().map(|i| format!("({i}, 'v{i}')")).collect::<Vec<_>>().join(",");
        client.batch_execute(&format!("INSERT INTO mid VALUES {values}")).await.expect("insert");
    }
}

/// Mutation caught: the join's loops not asking whether the statement is
/// still wanted (it ran 25 s to its end).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_long_join_ends_when_it_is_told_to() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    mid(&c).await;

    c.batch_execute("SET statement_timeout = 200").await.expect("set");
    let began = Instant::now();
    let err = c.simple_query(LONG_JOIN).await.expect_err("past its timeout");
    assert_eq!(err.as_db_error().expect("a server error").code().code(), "57014");
    // Far under what the whole join takes, with room for a busy machine.
    assert!(began.elapsed() < Duration::from_secs(5), "ended {:?} after it began", began.elapsed());

    c.batch_execute("SET statement_timeout = 0").await.expect("set");
    let token = c.cancel_token();
    let running = tokio::spawn(async move { c.simple_query(LONG_JOIN).await.map(|_| ()) });
    tokio::time::sleep(Duration::from_millis(200)).await;
    let asked = Instant::now();
    token.cancel_query(tokio_postgres::NoTls).await.expect("cancel sent");
    let err = running.await.expect("task").expect_err("a cancelled join fails");
    assert_eq!(err.as_db_error().expect("a server error").code().code(), "57014");
    assert!(asked.elapsed() < Duration::from_secs(5), "ended {:?} after the cancel", asked.elapsed());
}
