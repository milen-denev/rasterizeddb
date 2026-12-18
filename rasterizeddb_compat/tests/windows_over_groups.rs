//! Windows over groups, grouping sets sorted and made distinct as a whole,
//! output names two columns share, and `INSERT … SELECT` of constants and of
//! columns the target does not take. Every expectation is PostgreSQL 18's
//! (`docker run --rm postgres:18`).

use rasterizeddb_compat::TestServer;
use tokio_postgres::{Client, SimpleQueryMessage};

async fn client(server: &TestServer) -> Client {
    let (client, conn) = tokio_postgres::connect(&server.url(), tokio_postgres::NoTls).await.expect("connect");
    tokio::spawn(conn);
    client
}

async fn run(c: &Client, sql: &str) {
    c.simple_query(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
}

/// The rows, columns by `|` and rows by a space.
async fn rows(c: &Client, sql: &str) -> String {
    let rows: Vec<String> = c
        .simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {:?}", e.as_db_error()))
        .into_iter()
        .filter_map(|m| match m {
            SimpleQueryMessage::Row(r) => {
                Some((0..r.len()).map(|i| r.get(i).unwrap_or("-").to_string()).collect::<Vec<_>>().join("|"))
            }
            _ => None,
        })
        .collect();
    rows.join(" ")
}

async fn refused(c: &Client, sql: &str) -> (String, String) {
    let e = c.simple_query(sql).await.expect_err(sql);
    let db = e.as_db_error().unwrap_or_else(|| panic!("{sql}: not a server error: {e}"));
    (db.code().code().to_string(), db.message().to_string())
}

async fn rb() -> (TestServer, Client) {
    let server = TestServer::start().await.expect("server");
    let c = client(&server).await;
    run(&c, "CREATE TABLE rb (k int, g text, v int, s text)").await;
    run(&c, "INSERT INTO rb VALUES (1,'a',10,'x'),(2,'a',20,'y'),(3,'b',5,'z'),(4,null,7,'w')").await;
    (server, c)
}

#[tokio::test(flavor = "multi_thread")]
async fn windows_read_expressions_and_aggregates_over_groups() {
    let (_server, c) = rb().await;
    for (sql, want) in [
        ("SELECT g, sum(v), rank() OVER (PARTITION BY length(g) ORDER BY sum(v)) FROM rb GROUP BY g ORDER BY 1", "a|30|2 b|5|1 -|7|1"),
        ("SELECT g, rank() OVER (ORDER BY length(g), sum(v)+1) FROM rb GROUP BY g ORDER BY 1", "a|2 b|1 -|3"),
        ("SELECT g, sum(sum(v)) OVER (PARTITION BY length(g)), sum(v)*2 FROM rb GROUP BY g ORDER BY 1", "a|35|60 b|35|10 -|7|14"),
        ("SELECT g, coalesce(lag(sum(v)) OVER (ORDER BY g), 0) + 1 FROM rb GROUP BY g ORDER BY g", "a|1 b|31 -|6"),
        ("SELECT g, count(*) FILTER (WHERE v > 5) c, rank() OVER (ORDER BY count(*) FILTER (WHERE v > 5)) FROM rb GROUP BY g ORDER BY 1", "a|2|3 b|0|1 -|1|2"),
        ("SELECT max(v), rank() OVER (ORDER BY max(v)) FROM rb", "20|1"),
        ("SELECT g, (rank() OVER (ORDER BY sum(v)::int))::text || 'x' FROM rb GROUP BY g ORDER BY 1", "a|3x b|1x -|2x"),
        ("SELECT g, rank() OVER (ORDER BY sum(v)) FROM rb GROUP BY g HAVING sum(v) > 5 ORDER BY rank() OVER (ORDER BY sum(v)) DESC", "a|2 -|1"),
        ("SELECT k, rank() OVER (ORDER BY v) FROM rb ORDER BY rank() OVER (ORDER BY v) DESC", "2|4 1|3 4|2 3|1"),
        ("SELECT k FROM rb ORDER BY rank() OVER (ORDER BY v)", "3 4 1 2"),
        ("SELECT g, t FROM (SELECT g, sum(v) t, rank() OVER (ORDER BY sum(v) DESC) r FROM rb GROUP BY g) q WHERE r = 1", "a|30"),
    ] {
        assert_eq!(rows(&c, sql).await, want, "{sql}");
    }
    let (code, message) = refused(&c, "SELECT g, rank() OVER (PARTITION BY v) FROM rb GROUP BY g").await;
    assert_eq!(code, "42803", "{message}");
    assert!(!message.contains("__"), "{message}");
}

/// Described as it answers, for a prepared statement.
#[tokio::test(flavor = "multi_thread")]
async fn a_window_over_groups_is_described() {
    let (_server, c) = rb().await;
    let s = c.prepare("SELECT g, sum(v) AS total, rank() OVER (ORDER BY sum(v)) FROM rb WHERE v > $1 GROUP BY g ORDER BY g").await.unwrap();
    let columns: Vec<(String, String)> = s.columns().iter().map(|c| (c.name().to_string(), c.type_().name().to_string())).collect();
    assert_eq!(columns, [("g", "text"), ("total", "int8"), ("rank", "int8")].map(|(a, b)| (a.to_string(), b.to_string())));
    let got: Vec<(Option<String>, i64, i64)> =
        c.query(&s, &[&6i32]).await.unwrap().iter().map(|r| (r.get(0), r.get(1), r.get(2))).collect();
    assert_eq!(got, [(Some("a".to_string()), 30, 2), (None, 7, 1)]);
}

#[tokio::test(flavor = "multi_thread")]
async fn grouping_sets_are_one_result() {
    let (_server, c) = rb().await;
    for (sql, want) in [
        ("SELECT g, sum(v), grouping(g) FROM rb GROUP BY ROLLUP(g) ORDER BY grouping(g), g", "a|30|0 b|5|0 -|7|0 -|42|1"),
        ("SELECT g, sum(v) FROM rb GROUP BY ROLLUP(g) ORDER BY grouping(g) DESC, sum(v) LIMIT 3", "-|42 b|5 -|7"),
        ("SELECT g, sum(v) FROM rb GROUP BY ROLLUP(g) ORDER BY sum(v) DESC", "-|42 a|30 -|7 b|5"),
        ("SELECT g, rank() OVER (ORDER BY sum(v)) r FROM rb GROUP BY ROLLUP(g) ORDER BY r", "b|1 -|2 a|3 -|4"),
        ("SELECT DISTINCT count(*) FROM rb GROUP BY CUBE(g, s) ORDER BY 1", "1 2 4"),
        ("SELECT grouping(g) FROM rb GROUP BY ROLLUP(g) ORDER BY 1", "0 0 0 1"),
        ("SELECT coalesce(g, 'all') x, sum(v) FROM rb GROUP BY ROLLUP(g) ORDER BY x, 2", "a|30 all|7 all|42 b|5"),
        ("SELECT upper(g) u, count(*) FROM rb GROUP BY ROLLUP(u) ORDER BY 1, 2", "A|2 B|1 -|1 -|4"),
        ("SELECT upper(g) u, count(*) FROM rb GROUP BY ROLLUP(1) ORDER BY 1, 2", "A|2 B|1 -|1 -|4"),
    ] {
        assert_eq!(rows(&c, sql).await, want, "{sql}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_output_name_two_columns_have_is_not_sorted_by() {
    let (_server, c) = rb().await;
    for (sql, message) in [
        ("SELECT k AS x, v AS x FROM rb ORDER BY x", "ORDER BY \"x\" is ambiguous"),
        ("SELECT g AS x, sum(v) AS x FROM rb GROUP BY g ORDER BY x", "ORDER BY \"x\" is ambiguous"),
        ("SELECT k AS x, v AS x FROM rb UNION SELECT 1, 2 ORDER BY x", "ORDER BY \"x\" is ambiguous"),
        ("SELECT g AS x, v AS x, count(*) FROM rb GROUP BY x, 2", "GROUP BY \"x\" is ambiguous"),
    ] {
        assert_eq!(refused(&c, sql).await, ("42702".to_string(), message.to_string()), "{sql}");
    }
    assert_eq!(rows(&c, "SELECT k AS x, rb.k AS x FROM rb ORDER BY x LIMIT 1").await, "1|1");
    assert_eq!(rows(&c, "SELECT k AS x, v AS x FROM rb ORDER BY 2 LIMIT 1").await, "3|5");
}

/// A subquery in a branch's `WHERE` hid the branch's types: the sums came out
/// ten million times too small.
#[tokio::test(flavor = "multi_thread")]
async fn a_union_read_as_a_table_keeps_its_numeric_places() {
    let (_server, c) = rb().await;
    run(&c, "CREATE TABLE s (id int, r text, p numeric(10,2), n numeric(12,4), i int, b bigint)").await;
    run(&c, "INSERT INTO s VALUES (1,'n',10.50,1.5,1,10),(2,'n',20.25,2.25,2,20),(3,'s',5.00,3,3,30)").await;
    let f = "FROM s WHERE id > (SELECT min(id) FROM s)";
    for (sql, want) in [
        (format!("SELECT r, p FROM (SELECT r, sum(p) p {f} GROUP BY r UNION ALL SELECT null, sum(p) {f}) q ORDER BY 2"), "s|5.00 n|20.25 -|25.25"),
        (format!("WITH q AS (SELECT sum(p) p {f} UNION ALL SELECT max(n) {f}) SELECT p FROM q ORDER BY 1"), "3.0000 25.25"),
        (format!("SELECT x FROM (SELECT p * 2 AS x {f} UNION SELECT p {f}) q ORDER BY 1"), "5.00 10.00 20.25 40.50"),
        (format!("SELECT x FROM (SELECT max(i) AS x {f} UNION ALL SELECT max(b) {f}) q ORDER BY 1"), "3 30"),
        (format!("SELECT r, sum(p) {f} GROUP BY ROLLUP(r) ORDER BY sum(p) DESC"), "-|25.25 n|20.25 s|5.00"),
        (format!("SELECT sum(x) FROM (SELECT sum(p) x {f} UNION ALL SELECT 1.5) q"), "26.75"),
    ] {
        assert_eq!(rows(&c, &sql).await, want, "{sql}");
    }
}

/// Everything after the first constant was stored as its text.
#[tokio::test(flavor = "multi_thread")]
async fn an_insert_of_constants_stores_the_values() {
    let (_server, c) = rb().await;
    run(&c, "CREATE TABLE rc (s text, n int)").await;
    for sql in [
        "INSERT INTO rc (s) SELECT 'a' UNION ALL SELECT 'b'",
        "INSERT INTO rc SELECT 'c', 1 UNION ALL SELECT 'd', 2",
        "INSERT INTO rc SELECT 'g''h', 1 EXCEPT SELECT 'f', 2",
        "INSERT INTO rc (s) SELECT 'zero' LIMIT 0",
        "INSERT INTO rc (s) SELECT 'i' AS x",
        "INSERT INTO rc (s) SELECT 'j' x WHERE 1 = 1",
        "INSERT INTO rc (s) SELECT true",
        "INSERT INTO rc (s) SELECT DISTINCT 'l'",
        "INSERT INTO rc (n) SELECT 1 + 2 UNION ALL SELECT 4",
    ] {
        run(&c, sql).await;
    }
    assert_eq!(rows(&c, "SELECT s, n FROM rc ORDER BY s, n").await, "a|- b|- c|1 d|2 g'h|1 i|- j|- l|- true|- -|3 -|4");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_insert_of_a_column_of_another_type_is_refused_before_it_runs() {
    let (_server, c) = rb().await;
    run(&c, "CREATE TABLE ra (d date, t timestamptz, n numeric, b bool, r text)").await;
    for (sql, message) in [
        ("INSERT INTO rb (k) SELECT s FROM rb", "column \"k\" is of type integer but expression is of type text"),
        ("INSERT INTO rb (k) SELECT s FROM rb WHERE false", "column \"k\" is of type integer but expression is of type text"),
        ("INSERT INTO rb SELECT s FROM rb", "column \"k\" is of type integer but expression is of type text"),
        ("INSERT INTO ra (d) SELECT k FROM rb", "column \"d\" is of type date but expression is of type integer"),
        ("INSERT INTO ra (t) SELECT r FROM ra", "column \"t\" is of type timestamp with time zone but expression is of type text"),
        ("INSERT INTO ra (n) SELECT b FROM ra", "column \"n\" is of type numeric but expression is of type boolean"),
    ] {
        assert_eq!(refused(&c, sql).await, ("42804".to_string(), message.to_string()), "{sql}");
    }
    for sql in [
        "INSERT INTO rb (s) SELECT k FROM rb WHERE k = 1",
        "INSERT INTO rb (k) SELECT s::int FROM rb WHERE false",
        "INSERT INTO ra (n) SELECT k FROM rb WHERE k = 2",
        "INSERT INTO ra (d) SELECT t FROM ra",
        "INSERT INTO ra (d) SELECT '2024-01-02' FROM rb WHERE k = 1",
    ] {
        run(&c, sql).await;
    }
    assert_eq!(rows(&c, "SELECT count(*) FROM rb").await, "5");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_update_or_insert_of_a_value_of_another_type_is_refused_before_it_runs() {
    let (_server, c) = rb().await;
    run(&c, "CREATE TABLE ra (d date, t timestamptz, n numeric, b bool, r text)").await;
    run(&c, "INSERT INTO ra VALUES ('2024-01-02', now(), 1.5, true, '7')").await;
    for (sql, message) in [
        ("UPDATE rb SET k = s", "column \"k\" is of type integer but expression is of type text"),
        ("UPDATE rb SET k = s WHERE false", "column \"k\" is of type integer but expression is of type text"),
        ("UPDATE rb SET s = 'q', v = rb.g WHERE k = 1 RETURNING k", "column \"v\" is of type integer but expression is of type text"),
        ("UPDATE rb x SET k = x.s", "column \"k\" is of type integer but expression is of type text"),
        ("UPDATE rb SET k = ra.r FROM ra WHERE rb.k = 1", "column \"k\" is of type integer but expression is of type text"),
        ("UPDATE ra SET d = n", "column \"d\" is of type date but expression is of type numeric"),
        ("UPDATE ra SET b = n", "column \"b\" is of type boolean but expression is of type numeric"),
        ("UPDATE rb SET k = s || ''", "column \"k\" is of type integer but expression is of type text"),
        ("UPDATE rb SET k = lower(s)", "column \"k\" is of type integer but expression is of type text"),
        ("UPDATE rb SET k = v::text", "column \"k\" is of type integer but expression is of type text"),
        ("UPDATE ra SET d = length(r)", "column \"d\" is of type date but expression is of type integer"),
        ("INSERT INTO rb (k) SELECT s || 'x' FROM rb", "column \"k\" is of type integer but expression is of type text"),
        ("INSERT INTO rb (k) SELECT '1' || '2'", "column \"k\" is of type integer but expression is of type text"),
        ("INSERT INTO rb (k) SELECT CAST(v AS text) FROM rb", "column \"k\" is of type integer but expression is of type text"),
        ("INSERT INTO ra (b) SELECT count(*) FROM rb", "column \"b\" is of type boolean but expression is of type bigint"),
        ("INSERT INTO rb (k) SELECT DISTINCT '5' FROM rb WHERE false", "column \"k\" is of type integer but expression is of type text"),
        ("INSERT INTO rb (k) SELECT '5' UNION ALL SELECT '6'", "column \"k\" is of type integer but expression is of type text"),
        ("INSERT INTO rb (k) SELECT s FROM rb UNION ALL SELECT s FROM rb LIMIT 0", "column \"k\" is of type integer but expression is of type text"),
        ("INSERT INTO ra (d, r) SELECT '2024-01-02', 'y' UNION ALL SELECT '2024-01-03', 'z'", "column \"d\" is of type date but expression is of type text"),
        ("INSERT INTO rb (k) SELECT true FROM rb WHERE false", "column \"k\" is of type integer but expression is of type boolean"),
        ("INSERT INTO ra (b) SELECT 1 FROM ra", "column \"b\" is of type boolean but expression is of type integer"),
        ("INSERT INTO ra (d) SELECT 1 FROM ra", "column \"d\" is of type date but expression is of type integer"),
        ("INSERT INTO rb (k) SELECT max(s) FROM rb WHERE false", "column \"k\" is of type integer but expression is of type text"),
        ("INSERT INTO rb (k) SELECT CASE WHEN true THEN '7' END WHERE false", "column \"k\" is of type integer but expression is of type text"),
        ("UPDATE rb SET k = (SELECT s FROM rb LIMIT 1) WHERE false", "column \"k\" is of type integer but expression is of type text"),
        ("UPDATE ra SET b = (SELECT count(*) FROM rb)", "column \"b\" is of type boolean but expression is of type bigint"),
    ] {
        assert_eq!(refused(&c, sql).await, ("42804".to_string(), message.to_string()), "{sql}");
    }
    for sql in [
        "UPDATE rb SET s = k WHERE k = 1",
        "UPDATE rb SET k = v + 100 WHERE k = 2",
        "UPDATE rb SET k = '30' WHERE k = 3",
        "UPDATE rb SET k = s::int WHERE false",
        "UPDATE ra SET n = rb.k FROM rb WHERE rb.k = 4",
        "UPDATE ra SET d = t, r = n",
        "INSERT INTO rb (k) SELECT length(s) FROM rb WHERE k = 4",
        "INSERT INTO rb (s) SELECT k || 'x' FROM rb WHERE k = 4",
        "INSERT INTO rb (k) SELECT '5' FROM rb WHERE false",
        "INSERT INTO rb (k) SELECT NULL FROM rb WHERE false",
        "INSERT INTO rb (k) SELECT 5.5 WHERE false",
        "INSERT INTO rb (k) SELECT 1 UNION ALL SELECT 2 LIMIT 0",
        "INSERT INTO rb (k, s) SELECT v, CASE WHEN v > 0 THEN 'p' ELSE s END FROM rb WHERE false",
        "INSERT INTO ra (n) SELECT max(k) FROM rb WHERE false",
        "UPDATE rb SET k = (SELECT max(v) FROM rb) WHERE false",
        "UPDATE ra SET b = true, n = 3",
    ] {
        run(&c, sql).await;
    }
    assert_eq!(rows(&c, "SELECT k, s FROM rb ORDER BY k, s").await, "1|1 1|- 4|w 30|z 120|y -|4x");
    assert_eq!(rows(&c, "SELECT n, r FROM ra ORDER BY r").await, "3|4 3|-");
    // A sort by a string sorts by nothing: refused, in an INSERT's source too.
    for sql in ["SELECT k FROM rb ORDER BY 'o'", "INSERT INTO rb (s) SELECT 'n' ORDER BY 'o'"] {
        assert_eq!(refused(&c, sql).await, ("42601".to_string(), "non-integer constant in ORDER BY".to_string()), "{sql}");
    }
    assert_eq!(
        refused(&c, "SELECT g, sum(v) FROM rb GROUP BY ROLLUP (g) ORDER BY 3").await,
        ("42P10".to_string(), "ORDER BY position 3 is not in select list".to_string())
    );
}
