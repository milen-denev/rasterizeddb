//! `x LIKE y IS NULL`, `EXISTS (…) IS TRUE` and the like without parentheses,
//! and quoted numbers beside numbers. Every expected answer is PostgreSQL
//! 18's.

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

async fn run(c: &Client, sql: &str) {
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

async fn table(c: &Client) {
    run(c, "CREATE TABLE t (id int, x text, y text, m numeric(10,2), z text)").await;
    run(c, "INSERT INTO t VALUES (1,'abc','a%',1.5,NULL),(2,'abc','b%',2.5,'b%'),(3,NULL,'a%',NULL,'q')").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_condition_is_tested_without_parentheses_in_a_where() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    table(&c).await;
    answers(
        &c,
        &[
            ("SELECT id FROM t WHERE EXISTS(SELECT 1 FROM t) IS NULL", &[]),
            ("SELECT id FROM t WHERE EXISTS(SELECT 1 FROM t) IS NOT NULL ORDER BY 1", &["1", "2", "3"]),
            ("SELECT id FROM t WHERE NOT EXISTS(SELECT 1 FROM t) IS NULL ORDER BY 1", &["1", "2", "3"]),
            ("SELECT id FROM t WHERE NOT EXISTS(SELECT 1 FROM t) IS NOT NULL", &[]),
            ("SELECT id FROM t a WHERE EXISTS(SELECT 1 FROM t b WHERE b.id = a.id+1) IS TRUE ORDER BY 1", &["1", "2"]),
            ("SELECT id FROM t a WHERE EXISTS(SELECT 1 FROM t b WHERE b.id = a.id+1) IS FALSE", &["3"]),
            ("SELECT id FROM t a WHERE NOT EXISTS(SELECT 1 FROM t b WHERE b.id = a.id+1) IS FALSE ORDER BY 1", &["1", "2"]),
            ("SELECT id FROM t WHERE x LIKE y IS NULL", &["3"]),
            ("SELECT id FROM t WHERE x LIKE y IS NOT NULL ORDER BY 1", &["1", "2"]),
            ("SELECT id FROM t WHERE x LIKE z IS NULL ORDER BY 1", &["1", "3"]),
            ("SELECT id FROM t WHERE NOT x LIKE z IS NULL", &["2"]),
            ("SELECT id FROM t WHERE x LIKE y IS TRUE", &["1"]),
            ("SELECT id FROM t WHERE x LIKE y IS NOT TRUE ORDER BY 1", &["2", "3"]),
            ("SELECT id FROM t WHERE x LIKE y IS FALSE", &["2"]),
            ("SELECT id FROM t WHERE x NOT LIKE y IS FALSE", &["1"]),
            ("SELECT id FROM t WHERE x LIKE y IS UNKNOWN", &["3"]),
            ("SELECT id FROM t WHERE id = 1 OR x LIKE y IS NULL ORDER BY 1", &["1", "3"]),
            ("SELECT id FROM t WHERE x LIKE y || '%' IS NULL", &["3"]),
            ("SELECT id FROM t WHERE x ~ 'a' IS NULL", &["3"]),
            ("SELECT id FROM t WHERE id IN (1,2) IS NULL", &[]),
            ("SELECT id FROM t WHERE m IN (1.5) IS NULL", &["3"]),
            ("SELECT id FROM t WHERE m BETWEEN 1 AND 2 IS NULL", &["3"]),
            ("SELECT id FROM t WHERE m BETWEEN 1 AND 2 IS NOT TRUE ORDER BY 1", &["2", "3"]),
            ("SELECT id FROM t WHERE m > 1 IS TRUE ORDER BY 1", &["1", "2"]),
            ("SELECT id FROM t WHERE m = 1.5 IS NOT TRUE ORDER BY 1", &["2", "3"]),
            ("SELECT id FROM t WHERE m = 1.5 IS NULL", &["3"]),
            ("SELECT id FROM t WHERE id IN (SELECT id FROM t WHERE id < 3) IS TRUE ORDER BY 1", &["1", "2"]),
            ("SELECT id FROM t WHERE m IN (SELECT m FROM t) IS NULL", &["3"]),
            ("SELECT a.id FROM t a JOIN t b ON a.id = b.id AND a.x LIKE b.y IS NULL", &["3"]),
            ("SELECT a.id FROM t a JOIN t b ON a.id = b.id WHERE a.x LIKE b.y IS NULL", &["3"]),
            ("SELECT id FROM t GROUP BY id HAVING bool_or(x LIKE y) IS NULL", &["3"]),
        ],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_condition_is_tested_without_parentheses_elsewhere() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    table(&c).await;
    answers(
        &c,
        &[
            (
                "SELECT EXISTS(SELECT 1 FROM t) IS NULL, EXISTS(SELECT 1) IS NOT NULL, EXISTS(SELECT 1) IS TRUE, EXISTS(SELECT 1) IS NOT TRUE, \
                 EXISTS(SELECT 1) IS FALSE, EXISTS (SELECT 1) IS UNKNOWN, NOT EXISTS(SELECT 1) IS TRUE",
                &["f|t|t|f|f|f|f"],
            ),
            (
                "SELECT id, x LIKE y IS NULL, x LIKE z IS NULL, x ILIKE 'A%' IS NOT NULL, x LIKE 'a%' IS TRUE FROM t ORDER BY 1",
                &["1|f|t|t|t", "2|f|f|t|t", "3|t|t|f|f"],
            ),
            (
                "SELECT 'a' LIKE 'a' IS NULL, NULL LIKE 'a' IS NULL, 'a' LIKE NULL IS NOT NULL, 'a' NOT LIKE 'b' IS TRUE, \
                 'a' SIMILAR TO 'a' IS NULL, 'a' ~ 'a' IS NULL, NULL ~ 'a' IS NULL",
                &["f|t|f|t|f|f|t"],
            ),
            (
                "SELECT 1 IN (1,2) IS NULL, NULL IN (1,2) IS NULL, 1 BETWEEN 0 AND 2 IS NULL, NULL BETWEEN 1 AND 2 IS NULL",
                &["f|t|f|t"],
            ),
            ("SELECT 1 = 1 IS NULL, 1 < 2 IS TRUE, NULL = 1 IS NULL, NOT 1 = 1 IS NULL, 1+1 = 2 IS TRUE", &["f|t|t|t|t"]),
            ("SELECT count(*) FILTER (WHERE x LIKE y IS NULL) FROM t", &["1"]),
            ("SELECT CASE WHEN x LIKE y IS NULL THEN 'n' ELSE 'v' END FROM t ORDER BY id", &["v", "v", "n"]),
        ],
    )
    .await;
    run(&c, "CREATE VIEW vv AS SELECT id, x LIKE y IS NULL AS p, EXISTS(SELECT 1) IS NULL AS q FROM t").await;
    assert_eq!(rows(&c, "SELECT * FROM vv ORDER BY 1").await, ["1|f|f", "2|f|f", "3|t|f"]);
    run(&c, "CREATE TABLE ck (a text CHECK (a LIKE 'x%' IS NOT FALSE))").await;
    run(&c, "INSERT INTO ck VALUES ('xx'), (NULL)").await;
    let e = c.simple_query("INSERT INTO ck VALUES ('b')").await.expect_err("the check");
    assert_eq!(e.code().map(|s| s.code()), Some("23514"));
    run(&c, "UPDATE t SET z = 'hit' WHERE x LIKE z IS NULL").await;
    assert_eq!(rows(&c, "SELECT id, z FROM t ORDER BY 1").await, ["1|hit", "2|b%", "3|hit"]);
    run(&c, "DELETE FROM t WHERE EXISTS(SELECT 1) IS NULL").await;
    assert_eq!(rows(&c, "SELECT count(*) FROM t").await, ["3"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_quoted_number_beside_numbers() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    table(&c).await;
    answers(
        &c,
        &[
            ("SELECT '1.50' = 1.5, 1.5 = '1.50', '1.501' > 1.5, '15' = 15.0, '1e2' = 100.0, ' 1.50 ' = 1.5", &["t|t|t|t|t|t"]),
            ("SELECT '1.5' IN (1.50, 2), 1.5 BETWEEN '1.2' AND '1.9', '1.50' IS DISTINCT FROM 1.5", &["t|t|f"]),
            ("SELECT 'NaN' = 1.5, 'NaN' > 1.5, '-Infinity' < 1.5", &["f|t|t"]),
            ("SELECT coalesce('1.50', 1.5), greatest('1.50', 1.5, 2), coalesce(NULL, '2.500', 1.5)", &["1.50|2|2.500"]),
            ("SELECT CASE WHEN true THEN '1.50' ELSE 1.5 END, greatest('10.5', 9.0) + 1", &["1.50|11.5"]),
            ("SELECT greatest('2.50', m), coalesce('3', m) FROM t WHERE id = 1", &["2.50|3"]),
            ("SELECT id FROM t WHERE '1.50' = m", &["1"]),
            ("SELECT id FROM t WHERE m = '1.500'", &["1"]),
        ],
    )
    .await;
}
