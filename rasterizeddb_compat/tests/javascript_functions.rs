//! PREVIEW: `CREATE FUNCTION … LANGUAGE javascript` (`core::js`), a scalar
//! function run by QuickJS-ng with its arguments bound as JavaScript values.

use rasterizeddb_compat::TestServer;
use tokio_postgres::SimpleQueryMessage;

async fn rows(c: &tokio_postgres::Client, sql: &str) -> Vec<String> {
    c.simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {}", e.as_db_error().map_or_else(|| e.to_string(), |d| d.message().to_string())))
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
        ("CREATE FUNCTION badtrg() RETURNS trigger LANGUAGE javascript AS 'return NEW +'", "42601"),
        ("CREATE FUNCTION add2(int, int) RETURNS int LANGUAGE javascript AS 'return 0'", "42723"),
    ] {
        assert_eq!(error(&c, sql).await.0, expected, "{sql}");
    }

    // STRICT, IMMUTABLE and async bodies.
    c.batch_execute(
        "CREATE FUNCTION sfn(a text) RETURNS text LANGUAGE javascript STRICT AS 'return a === null ? \"called\" : a + \"!\"'; \
         CREATE FUNCTION nfn(a text) RETURNS text LANGUAGE javascript AS 'return a === null ? \"called\" : a + \"!\"'; \
         CREATE FUNCTION rfn(a text) RETURNS text LANGUAGE javascript RETURNS NULL ON NULL INPUT AS 'return \"called\"'; \
         CREATE FUNCTION imm(a int) RETURNS int LANGUAGE javascript IMMUTABLE AS 'return a + 1'; \
         CREATE FUNCTION asy(a int) RETURNS int LANGUAGE javascript AS 'const b = await Promise.resolve(a); return b * 2'; \
         CREATE FUNCTION asy2(a int) RETURNS int LANGUAGE javascript AS 'return (async () => a + 100)()'",
    )
    .await
    .expect("attributes");
    for (sql, expected) in [
        ("SELECT sfn(NULL), sfn('x'), nfn(NULL), rfn(NULL)", &["NULL|x!|called|NULL"][..]),
        ("SELECT sfn(name) FROM jt ORDER BY id", &["widget!", "GADGET x0!", "NULL"]),
        // Not strict: NULL is `null`, and `null + 1` is 1.
        ("SELECT imm(qty), imm(1) FROM jt ORDER BY id", &["4|2", "1|2", "1|2"]),
        ("SELECT asy(21), asy2(qty) FROM jt WHERE id = 1", &["42|103"]),
    ] {
        assert_eq!(rows(&c, sql).await, expected, "{sql}");
    }

    // Set-returning functions and calls in a FROM list.
    c.batch_execute(
        "CREATE TABLE st (id INT PRIMARY KEY, v TEXT); \
         CREATE FUNCTION nums(n int) RETURNS SETOF int LANGUAGE javascript AS \
           'return Array.from({length: n}, (_, i) => i + 1)'; \
         CREATE FUNCTION pairs(n int) RETURNS TABLE(k int, label text, extra jsonb) LANGUAGE javascript AS $$ \
           return [{k: 1, label: 'a', extra: {deep: [1]}}, {k: n, label: null}] $$; \
         CREATE FUNCTION mk(base int) RETURNS SETOF st LANGUAGE javascript AS $$ \
           return [{id: base, v: 'q'}, {id: base + 1, v: \"it's\"}] $$; \
         CREATE FUNCTION notarray() RETURNS SETOF int LANGUAGE javascript AS 'return 5'",
    )
    .await
    .expect("sets");
    for (sql, expected) in [
        ("SELECT * FROM nums(3)", &["1", "2", "3"][..]),
        ("SELECT nums FROM nums(2) ORDER BY 1 DESC", &["2", "1"]),
        ("SELECT sum(x) FROM nums(4) AS x", &["10"]),
        ("SELECT k, label, extra->'deep' FROM pairs(5) ORDER BY k", &["1|a|[1]", "5|NULL|NULL"]),
        ("SELECT id, v FROM mk(7) ORDER BY id", &["7|q", "8|it's"]),
        ("SELECT jt.id, p.label FROM jt JOIN pairs(2) p ON p.k = jt.id ORDER BY jt.id", &["1|a", "2|NULL"]),
        ("SELECT count(*) FROM nums(0)", &["0"]),
        // A function that returns a value is one row.
        ("SELECT * FROM half(8)", &["4"]),
    ] {
        assert_eq!(rows(&c, sql).await, expected, "{sql}");
    }
    c.batch_execute("INSERT INTO st SELECT id, v FROM mk(1)").await.expect("insert from a set");
    assert_eq!(rows(&c, "SELECT id, v FROM st ORDER BY id").await, ["1|q", "2|it's"]);
    let (_, message) = error(&c, "SELECT * FROM notarray()").await;
    assert!(message.contains("must return an array"), "{message}");
    let (code, _) = error(&c, "SELECT nums(2)").await;
    assert_eq!(code, "0A000");

    // Procedures.
    c.batch_execute("CREATE PROCEDURE jp(a int) LANGUAGE javascript AS 'if (a < 0) throw new Error(\"negative\")'")
        .await
        .expect("procedure");
    c.batch_execute("CALL jp(1)").await.expect("call");
    let (_, message) = error(&c, "CALL jp(-1)").await;
    assert!(message.contains("javascript function jp: Error: negative"), "{message}");

    // Trigger functions.
    c.batch_execute(
        "CREATE TABLE tt (id INT PRIMARY KEY, v TEXT, n INT, op TEXT, ok BOOLEAN, doc JSONB); \
         CREATE FUNCTION stamp() RETURNS trigger LANGUAGE javascript AS $$ \
           if (NEW.n < 0) return null; \
           NEW.v = NEW.v.toUpperCase(); \
           NEW.op = TG_OP + ':' + TG_WHEN + ':' + TG_LEVEL + ':' + TG_TABLE_NAME + ':' + TG_ARGV.length; \
           NEW.ok = NEW.n > 5; \
           NEW.doc = {n: NEW.n, was: OLD === null ? null : OLD.v}; \
           return NEW $$; \
         CREATE FUNCTION bump_n() RETURNS trigger LANGUAGE javascript AS 'NEW.n += 1'; \
         CREATE FUNCTION guard() RETURNS trigger LANGUAGE javascript AS \
           'if (OLD.id === 1) throw new Error(\"keep \" + OLD.id)'; \
         CREATE TABLE seen (what TEXT); \
         CREATE TRIGGER a_bump BEFORE INSERT ON tt FOR EACH ROW EXECUTE FUNCTION bump_n(); \
         CREATE TRIGGER b_stamp BEFORE INSERT OR UPDATE ON tt FOR EACH ROW EXECUTE FUNCTION stamp(); \
         CREATE TRIGGER c_guard BEFORE DELETE ON tt FOR EACH ROW EXECUTE FUNCTION guard()",
    )
    .await
    .expect("triggers");
    c.batch_execute("INSERT INTO tt (id, v, n) VALUES (1, 'a', 9), (2, 'b', -5), (3, 'c', 1)").await.expect("triggered insert");
    assert_eq!(
        rows(&c, "SELECT id, v, n, op, ok, doc->>'n', doc->>'was' FROM tt ORDER BY id").await,
        ["1|A|10|INSERT:BEFORE:ROW:tt:0|t|10|NULL", "3|C|2|INSERT:BEFORE:ROW:tt:0|f|2|NULL"]
    );
    c.batch_execute("UPDATE tt SET v = 'zed' WHERE id = 3").await.expect("triggered update");
    assert_eq!(rows(&c, "SELECT v, n, op, doc->>'was' FROM tt WHERE id = 3").await, ["ZED|2|UPDATE:BEFORE:ROW:tt:0|C"]);
    let (_, message) = error(&c, "DELETE FROM tt WHERE id = 1").await;
    assert!(message.contains("javascript function guard: Error: keep 1"), "{message}");
    c.batch_execute("DELETE FROM tt WHERE id = 3").await.expect("triggered delete");
    assert_eq!(rows(&c, "SELECT id FROM tt ORDER BY id").await, ["1"]);
    let (code, _) = error(&c, "SELECT stamp()").await;
    assert_eq!(code, "0A000");

    // Replaced and dropped as any function is.
    c.batch_execute("CREATE OR REPLACE FUNCTION add2(int, int) RETURNS int LANGUAGE javascript AS 'return $1 * $2'")
        .await
        .expect("replace");
    assert_eq!(rows(&c, "SELECT add2(3, 4)").await, ["12"]);
    c.batch_execute("DROP FUNCTION add2(int, int)").await.expect("drop");
    assert!(c.simple_query("SELECT add2(3, 4)").await.is_err());

    // The internal call written by hand runs nothing: only a source that a
    // function in the catalogue has is run. (`f`, no parameters,
    // `return 42`.)
    let (_, message) = error(&c, "SELECT __rdb_js('i:', '660a0a72657475726e203432')").await;
    assert!(message.contains("internal"), "{message}");
    let (_, message) = error(&c, "SELECT id FROM jt WHERE __RDB_JS('b:', '660a0a72657475726e2074727565')").await;
    assert!(message.contains("internal"), "{message}");

    // A view over a function reads through it.
    c.batch_execute("CREATE VIEW halves AS SELECT id, half(qty) AS h FROM jt").await.expect("view");
    assert_eq!(rows(&c, "SELECT h FROM halves WHERE id = 1").await, ["1.5"]);

    // Turned off, a function that exists is refused, not run.
    c.batch_execute("SET CONFIG js.enabled = off").await.expect("disable");
    let (code, message) = error(&c, "SELECT half(4)").await;
    assert_eq!(code, "0A000", "{message}");
    c.batch_execute("SET CONFIG js.enabled = on").await.expect("enable again");
    assert_eq!(rows(&c, "SELECT half(4)").await, ["2"]);
}
