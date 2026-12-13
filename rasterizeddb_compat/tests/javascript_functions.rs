//! PREVIEW: `CREATE FUNCTION … LANGUAGE javascript` (`core::js`), a scalar
//! function run by QuickJS-ng with its arguments bound as JavaScript values.

use rasterizeddb_compat::TestServer;
use tokio_postgres::SimpleQueryMessage;

async fn rows(c: &tokio_postgres::Client, sql: &str) -> Vec<String> {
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

async fn error(c: &tokio_postgres::Client, sql: &str) -> (String, String) {
    let e = c.simple_query(sql).await.expect_err(sql);
    let db = e.as_db_error().unwrap_or_else(|| panic!("{sql}: {e}"));
    (db.code().code().to_string(), db.message().to_string())
}

async fn client(server: &TestServer) -> tokio_postgres::Client {
    let (c, conn) = tokio_postgres::connect(&server.url(), tokio_postgres::NoTls).await.expect("connect");
    tokio::spawn(conn);
    c
}

#[tokio::test(flavor = "multi_thread")]
async fn javascript_functions_run_over_rows() {
    let server = TestServer::start().await.expect("server");
    let c = client(&server).await;

    // A preview: off until asked for.
    let (code, message) = error(&c, "CREATE FUNCTION early() RETURNS int LANGUAGE javascript AS 'return 1'").await;
    assert_eq!(code, "0A000", "{message}");
    assert!(message.contains("js.enabled"), "{message}");
    c.batch_execute("SET CONFIG js.enabled = on").await.expect("enable");

    c.batch_execute(
        "CREATE TABLE jt (id INT PRIMARY KEY, name TEXT, qty INT, price NUMERIC(10,2), big BIGINT, doc JSONB, at DATE); \
         INSERT INTO jt VALUES \
           (1, 'widget', 3, 2.50, 9007199254740993, '{\"tags\":[\"a\",\"b\"],\"n\":1}', '2026-12-13'), \
           (2, 'gadget', 0, 10.00, 5, '{\"tags\":[],\"n\":2}', '2026-01-02'), \
           (3, NULL, NULL, NULL, NULL, NULL, NULL); \
         CREATE FUNCTION label(name text, qty int) RETURNS text LANGUAGE javascript AS $$ \
           if (name === null) return null; \
           return `${name.toUpperCase()} x${qty}`; $$; \
         CREATE FUNCTION total(qty int, price numeric) RETURNS numeric(12,2) LANGUAGE js AS $$ return qty * price $$; \
         CREATE FUNCTION in_stock(qty int) RETURNS boolean LANGUAGE javascript AS 'return qty > 0'; \
         CREATE FUNCTION next_big(v bigint) RETURNS bigint LANGUAGE javascript AS $$ \
           return typeof v === 'bigint' ? v + 1n : v + 1 $$; \
         CREATE FUNCTION tag_count(d jsonb) RETURNS int LANGUAGE javascript AS 'return d === null ? 0 : d.tags.length'; \
         CREATE FUNCTION bump(d jsonb) RETURNS jsonb LANGUAGE javascript AS $$ \
           if (d === null) return null; d.n += 1; d.tags.push('new'); return d $$; \
         CREATE FUNCTION year_of(d date) RETURNS int LANGUAGE javascript AS 'return d === null ? null : parseInt(d.slice(0, 4))'; \
         CREATE FUNCTION add2(int, int) RETURNS int LANGUAGE javascript AS 'return $1 + $2'; \
         CREATE FUNCTION half(x double precision) RETURNS double precision LANGUAGE javascript AS 'return x / 2'; \
         CREATE FUNCTION words(s text) RETURNS text[] LANGUAGE javascript AS $$ return '{' + s.split(' ').join(',') + '}' $$; \
         CREATE FUNCTION keys_of(d json) RETURNS text LANGUAGE javascript AS 'return Object.keys(d).sort().join()'; \
         CREATE FUNCTION tricky(s text) RETURNS text LANGUAGE javascript AS $$ \
           // select 'x' from where; -- not SQL \n \
           const q = \"it's; \\\"quoted\\\" $1 /* */\"; return s + q.length $$",
    )
    .await
    .expect("setup");

    for (sql, expected) in [
        ("SELECT id, label(name, qty) FROM jt ORDER BY id", &["1|WIDGET x3", "2|GADGET x0", "3|NULL"][..]),
        ("SELECT total(qty, price) FROM jt ORDER BY id", &["7.50", "0.00", "0.00"]),
        ("SELECT id FROM jt WHERE in_stock(qty) ORDER BY id", &["1"]),
        // Past 2^53 a bigint is a BigInt and stays exact.
        ("SELECT next_big(big) FROM jt WHERE id < 3 ORDER BY id", &["9007199254740994", "6"]),
        ("SELECT tag_count(doc) FROM jt ORDER BY id", &["2", "0", "0"]),
        ("SELECT bump(doc)->>'n', bump(doc)->'tags' FROM jt WHERE id = 1", &["2|[\"a\", \"b\", \"new\"]"]),
        ("SELECT year_of(at) FROM jt ORDER BY id", &["2026", "2026", "NULL"]),
        ("SELECT add2(2, 3), add2(qty, id) FROM jt WHERE id = 1", &["5|4"]),
        ("SELECT half(5)", &["2.5"]),
        ("SELECT label('a', 1), label(lower('B'), add2(1, 1))", &["A x1|B x2"]),
        ("SELECT words('a b c')", &["{a,b,c}"]),
        ("SELECT tricky('n')", &["n23"]),
        // A `json` argument is the parsed document too, and comes back as `json`.
        ("SELECT keys_of('{\"b\":1,\"a\":[2]}'::json), keys_of(doc::json) FROM jt WHERE id = 1", &["a,b|n,tags"]),
        ("SELECT id FROM jt ORDER BY label(name, qty) DESC NULLS LAST, id", &["1", "2", "3"]),
        ("SELECT in_stock(qty), count(*) FROM jt WHERE qty IS NOT NULL GROUP BY in_stock(qty) ORDER BY 1", &["f|1", "t|1"]),
    ] {
        assert_eq!(rows(&c, sql).await, expected, "{sql}");
    }

    // In a write, and through a prepared statement.
    c.batch_execute("UPDATE jt SET name = label(name, qty) WHERE id = 2").await.expect("update");
    assert_eq!(rows(&c, "SELECT name FROM jt WHERE id = 2").await, ["GADGET x0"]);
    let prepared = c.prepare("SELECT add2($1::int, qty) FROM jt WHERE id = 1").await.expect("prepare");
    let got: i32 = c.query_one(&prepared, &[&40i32]).await.expect("execute").get(0);
    assert_eq!(got, 43);

    // Errors are the statement's, and name the function.
    c.batch_execute(
        "CREATE FUNCTION boom(x int) RETURNS int LANGUAGE javascript AS 'throw new Error(\"no \" + x)'; \
         CREATE FUNCTION spin() RETURNS int LANGUAGE javascript AS 'for (;;) {}'; \
         CREATE FUNCTION frac() RETURNS int LANGUAGE javascript AS 'return 1.5'",
    )
    .await
    .expect("more");
    let (_, message) = error(&c, "SELECT boom(7)").await;
    assert!(message.contains("javascript function boom: Error: no 7"), "{message}");
    let (_, message) = error(&c, "SELECT frac()").await;
    assert!(message.contains("not an integer"), "{message}");
    c.batch_execute("SET CONFIG js.timeout_ms = 100").await.expect("timeout");
    let (_, message) = error(&c, "SELECT spin()").await;
    assert!(message.contains("js.timeout_ms"), "{message}");
    c.batch_execute("SET CONFIG js.timeout_ms = 5000").await.expect("timeout back");
    assert_eq!(rows(&c, "SELECT add2(1, 1)").await, ["2"]);

    // What is refused at CREATE.
    for (sql, expected) in [
        ("CREATE FUNCTION bad() RETURNS int LANGUAGE javascript AS 'return 1 +'", "42601"),
        ("CREATE FUNCTION many() RETURNS SETOF int LANGUAGE javascript AS 'return 1'", "0A000"),
        ("CREATE PROCEDURE proc() LANGUAGE javascript AS 'return 1'", "0A000"),
        ("CREATE FUNCTION trg() RETURNS trigger LANGUAGE javascript AS 'return 1'", "0A000"),
        ("CREATE FUNCTION add2(int, int) RETURNS int LANGUAGE javascript AS 'return 0'", "42723"),
    ] {
        assert_eq!(error(&c, sql).await.0, expected, "{sql}");
    }

    // Replaced and dropped as any function is.
    c.batch_execute("CREATE OR REPLACE FUNCTION add2(int, int) RETURNS int LANGUAGE javascript AS 'return $1 * $2'")
        .await
        .expect("replace");
    assert_eq!(rows(&c, "SELECT add2(3, 4)").await, ["12"]);
    c.batch_execute("DROP FUNCTION add2(int, int)").await.expect("drop");
    assert!(c.simple_query("SELECT add2(3, 4)").await.is_err());

    // Turned off, a function that exists is refused, not run.
    c.batch_execute("SET CONFIG js.enabled = off").await.expect("disable");
    let (code, message) = error(&c, "SELECT half(4)").await;
    assert_eq!(code, "0A000", "{message}");
    c.batch_execute("SET CONFIG js.enabled = on").await.expect("enable again");
    assert_eq!(rows(&c, "SELECT half(4)").await, ["2"]);
}
