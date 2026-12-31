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

/// This test binary as a worker: what the server inside it starts, as there
/// is no server executable here.
#[test]
fn js_worker_process() {
    rasterizeddb_core::core::js::worker_of_a_test();
}

/// A server whose JavaScript workers are this binary ([`js_worker_process`]).
async fn started() -> TestServer {
    rasterizeddb_core::core::js::use_program(
        std::env::current_exe().expect("this test binary"),
        ["js_worker_process", "--exact", "--nocapture", "--test-threads=1"].map(Into::into).to_vec(),
    );
    TestServer::start().await.expect("server")
}

async fn client(server: &TestServer) -> tokio_postgres::Client {
    let (c, conn) = tokio_postgres::connect(&server.url(), tokio_postgres::NoTls).await.expect("connect");
    tokio::spawn(conn);
    c
}

/// `js.enabled` is the process's: the tests here take turns.
static ONE_AT_A_TIME: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[tokio::test(flavor = "multi_thread")]
async fn javascript_functions_run_over_rows() {
    let _turn = ONE_AT_A_TIME.lock().await;
    let server = started().await;
    let c = client(&server).await;

    // A preview: off until asked for.
    c.batch_execute("SET CONFIG js.enabled = off").await.expect("as a server starts");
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
    let (code, message) = error(&c, "SELECT boom(7)").await;
    assert_eq!(code, "38000", "{message}");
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
    let (code, message) = error(&c, "SELECT __rdb_js('i:', '660a0a72657475726e203432')").await;
    assert_eq!(code, "42883", "{message}");
    assert!(message.contains("internal"), "{message}");
    let (_, message) = error(&c, "SELECT id FROM jt WHERE __RDB_JS('b:', '660a0a72657475726e2074727565')").await;
    assert!(message.contains("internal"), "{message}");

    // A view over a function reads through it.
    c.batch_execute("CREATE VIEW halves AS SELECT id, half(qty) AS h FROM jt").await.expect("view");
    assert_eq!(rows(&c, "SELECT h FROM halves WHERE id = 1").await, ["1.5"]);
    // As a function written in SQL is.
    c.batch_execute("CREATE FUNCTION twice(x int) RETURNS int LANGUAGE sql AS 'SELECT x * 2'; CREATE VIEW twices AS SELECT id, twice(qty) AS t FROM jt")
        .await
        .expect("a view over an SQL function");
    assert_eq!(rows(&c, "SELECT t FROM twices WHERE id = 1").await, ["6"]);

    // Turned off, a function that exists is refused, not run.
    c.batch_execute("SET CONFIG js.enabled = off").await.expect("disable");
    let (code, message) = error(&c, "SELECT half(4)").await;
    assert_eq!(code, "0A000", "{message}");
    c.batch_execute("SET CONFIG js.enabled = on").await.expect("enable again");
    assert_eq!(rows(&c, "SELECT half(4)").await, ["2"]);
}

/// The schema and functions of the article "JavaScript inside SQL queries":
/// every example it prints is run here, so the article shows only what the
/// server answers.
const ARTICLE_SETUP: &str = r#"
CREATE TABLE customers (id INT PRIMARY KEY, name TEXT, email TEXT, phone TEXT, country TEXT, card TEXT, iban TEXT, profile JSONB);
CREATE TABLE products (id INT PRIMARY KEY, title TEXT, price NUMERIC(10,2), weight_kg DOUBLE PRECISION, version TEXT, attrs JSONB);
CREATE TABLE orders (id INT PRIMARY KEY, customer_id INT, qty INT, unit_price NUMERIC(10,2), placed DATE, country TEXT);
CREATE TABLE places (id INT PRIMARY KEY, name TEXT, lat DOUBLE PRECISION, lon DOUBLE PRECISION);
CREATE TABLE events (id INT PRIMARY KEY, url TEXT, agent TEXT, seconds INT, payload JSONB);
INSERT INTO customers (id, name, email, phone, country, card, iban, profile) VALUES
 (1, 'Ada Lovelace', 'Ada.Lovelace+shop@Gmail.com', '(030) 1234-567', 'DE', '4111 1111 1111 1111', 'DE89370400440532013000',
  '{"first": "Ada", "last": "Lovelace", "address": {"city": "Berlin"}, "tags": ["vip", "early"], "password": "x1", "api": {"token": "t-9", "calls": 12}}'),
 (2, 'Jon Smith', 'adalovelace@gmail.com', '0049 30 99 88', 'DE', '4111 1111 1111 1112', 'GB82WEST12345698765432',
  '{"first": "Jon", "last": "Smith", "tags": []}'),
 (3, 'Ivan Petrov', 'ivan@example.bg', '0888 123 456', 'BG', '5500-0000-0000-0004', 'DE89370400440532013001',
  '{"first": "Ivan", "last": "Petrov", "address": {"city": "Sofia"}, "ssn": "123"}');
INSERT INTO products (id, title, price, weight_kg, version, attrs) VALUES
 (1, 'Crème Brûlée Torch (Pro)', 39.90, 0.4, '1.10.0', '{"rating": 4.7, "reviews": 320, "stock": 12}'),
 (2, 'Espresso  Machine -- 15 bar', 249.00, 6.5, '1.9.3', '{"rating": 4.9, "reviews": 41, "stock": 0}'),
 (3, 'Milk Frother', 19.50, 0.2, '1.9.12', '{"rating": 3.8, "reviews": 900, "stock": 150}');
INSERT INTO orders (id, customer_id, qty, unit_price, placed, country) VALUES
 (1, 1, 3, 39.90, '2026-12-07', 'DE'), (2, 1, 120, 19.50, '2026-12-11', 'DE'),
 (3, 3, 12, 249.00, '2026-12-12', 'BG'), (4, 2, 1, 19.50, '2026-12-13', 'US');
INSERT INTO places (id, name, lat, lon) VALUES
 (1, 'Berlin', 52.52, 13.405), (2, 'Hamburg', 53.551, 9.993), (3, 'Munich', 48.137, 11.575), (4, 'Sofia', 42.698, 23.322);
INSERT INTO events (id, url, agent, seconds, payload) VALUES
 (1, 'https://shop.example/p/1?utm_source=newsletter&utm_campaign=xmas%20sale', 'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 Chrome/131.0 Safari/537.36', 7505, '{"ms": [12, 15, 11, 240, 13, 14, 12, 16, 13, 12]}'),
 (2, 'https://shop.example/p/2?utm_source=ads', 'Mozilla/5.0 (Macintosh) AppleWebKit/605.1.15 Version/18.1 Safari/605.1.15', 59, '{"ms": [30, 31]}'),
 (3, 'https://shop.example/', 'Mozilla/5.0 (Windows NT 10.0; rv:133.0) Gecko/20100101 Firefox/133.0', 3600, '{"ms": []}'),
 (4, 'https://shop.example/p/1?utm_source=newsletter', 'curl/8.9.1', 86400, '{"ms": [5]}');

CREATE FUNCTION slugify(title text) RETURNS text LANGUAGE javascript IMMUTABLE STRICT AS $$
  return title.normalize('NFKD').replace(/[̀-ͯ]/g, '')
    .toLowerCase().replace(/[^a-z0-9]+/g, '-').replace(/^-|-$/g, '');
$$;
CREATE FUNCTION clean_phone(phone text, country text) RETURNS text LANGUAGE javascript STRICT AS $$
  let d = phone.replace(/[^\d+]/g, '');
  if (d.startsWith('00')) d = '+' + d.slice(2);
  const prefix = { DE: '+49', BG: '+359', US: '+1' }[country];
  if (d.startsWith('0') && prefix) d = prefix + d.slice(1);
  return d;
$$;
CREATE FUNCTION canonical_email(email text) RETURNS text LANGUAGE javascript IMMUTABLE STRICT AS $$
  let [user, domain] = email.trim().toLowerCase().split('@');
  user = user.split('+')[0];
  if (domain === 'gmail.com') user = user.replace(/\./g, '');
  return user + '@' + domain;
$$;
CREATE FUNCTION luhn(card text) RETURNS boolean LANGUAGE javascript IMMUTABLE STRICT AS $$
  const digits = card.replace(/\D/g, '');
  if (digits.length < 12) return false;
  let sum = 0;
  for (let i = 0; i < digits.length; i++) {
    let n = Number(digits[digits.length - 1 - i]);
    if (i % 2 === 1) { n *= 2; if (n > 9) n -= 9; }
    sum += n;
  }
  return sum % 10 === 0;
$$;
CREATE FUNCTION mask_card(card text) RETURNS text LANGUAGE javascript STRICT AS $$
  const digits = card.replace(/\D/g, '');
  return '**** **** **** ' + digits.slice(-4);
$$;
CREATE FUNCTION iban_ok(iban text) RETURNS boolean LANGUAGE javascript IMMUTABLE STRICT AS $$
  const s = iban.replace(/\s/g, '').toUpperCase();
  if (!/^[A-Z]{2}\d{2}[A-Z0-9]{10,30}$/.test(s)) return false;
  const moved = s.slice(4) + s.slice(0, 4);
  const digits = moved.replace(/[A-Z]/g, c => String(c.charCodeAt(0) - 55));
  return BigInt(digits) % 97n === 1n;
$$;
CREATE FUNCTION contact_card(p jsonb) RETURNS jsonb LANGUAGE javascript STRICT AS $$
  return {
    name: p.first + ' ' + p.last,
    city: p.address?.city ?? null,
    vip: (p.tags ?? []).includes('vip'),
  };
$$;
CREATE FUNCTION redact(doc jsonb) RETURNS jsonb LANGUAGE javascript STRICT AS $$
  const secret = new Set(['password', 'token', 'ssn']);
  const walk = v =>
    Array.isArray(v) ? v.map(walk)
    : v && typeof v === 'object'
      ? Object.fromEntries(Object.entries(v).map(([k, x]) => [k, secret.has(k) ? '***' : walk(x)]))
      : v;
  return walk(doc);
$$;
CREATE FUNCTION changed_keys(a jsonb, b jsonb) RETURNS jsonb LANGUAGE javascript AS $$
  a = a ?? {}; b = b ?? {};
  const keys = new Set([...Object.keys(a), ...Object.keys(b)]);
  return [...keys].filter(k => JSON.stringify(a[k]) !== JSON.stringify(b[k])).sort();
$$;
CREATE FUNCTION order_total(qty int, unit_price numeric, country text) RETURNS numeric(12,2) LANGUAGE javascript IMMUTABLE AS $$
  const cents = Math.round(Number(unit_price) * 100) * qty;
  const discount = qty >= 100 ? 0.15 : qty >= 10 ? 0.05 : 0;
  const vat = { DE: 0.19, BG: 0.20 }[country] ?? 0;
  return (Math.round(cents * (1 - discount) * (1 + vat)) / 100).toFixed(2);
$$;
CREATE FUNCTION shipping(weight_kg double precision, country text) RETURNS numeric(8,2) LANGUAGE javascript IMMUTABLE AS $$
  const zone = { DE: 1, BG: 2 }[country] ?? 3;
  const base = [0, 4.9, 9.9, 19.9][zone];
  const extra = Math.max(0, Math.ceil(weight_kg - 1)) * zone * 1.5;
  return (base + extra).toFixed(2);
$$;
CREATE FUNCTION score(attrs jsonb, price numeric) RETURNS double precision LANGUAGE javascript AS $$
  if (attrs.stock === 0) return 0;
  const confidence = attrs.reviews / (attrs.reviews + 50);
  const value = 1 / Math.log10(10 + Number(price));
  return Math.round(attrs.rating * confidence * value * 1000) / 1000;
$$;
CREATE FUNCTION km_between(lat1 double precision, lon1 double precision, lat2 double precision, lon2 double precision)
RETURNS double precision LANGUAGE javascript IMMUTABLE STRICT AS $$
  const rad = d => d * Math.PI / 180;
  const a = Math.sin(rad(lat2 - lat1) / 2) ** 2
          + Math.cos(rad(lat1)) * Math.cos(rad(lat2)) * Math.sin(rad(lon2 - lon1) / 2) ** 2;
  return Math.round(2 * 6371 * Math.asin(Math.sqrt(a)));
$$;
CREATE FUNCTION edit_distance(a text, b text) RETURNS int LANGUAGE javascript IMMUTABLE STRICT AS $$
  let row = Array.from({ length: b.length + 1 }, (_, i) => i);
  for (let i = 1; i <= a.length; i++) {
    const next = [i];
    for (let j = 1; j <= b.length; j++) {
      next[j] = Math.min(row[j] + 1, next[j - 1] + 1, row[j - 1] + (a[i - 1] === b[j - 1] ? 0 : 1));
    }
    row = next;
  }
  return row[b.length];
$$;
CREATE FUNCTION render(template text, vars jsonb) RETURNS text LANGUAGE javascript AS $$
  return template.replace(/\{(\w+)\}/g, (_, key) => vars[key] ?? '');
$$;
CREATE FUNCTION query_params(url text) RETURNS jsonb LANGUAGE javascript STRICT AS $$
  const query = url.split('?')[1] ?? '';
  const out = {};
  for (const pair of query.split('&').filter(Boolean)) {
    const [k, v = ''] = pair.split('=');
    out[decodeURIComponent(k)] = decodeURIComponent(v);
  }
  return out;
$$;
CREATE FUNCTION browser(agent text) RETURNS text LANGUAGE javascript IMMUTABLE AS $$
  if (agent === null) return 'unknown';
  if (/Firefox\//.test(agent)) return 'Firefox';
  if (/Chrome\//.test(agent)) return 'Chrome';
  if (/Safari\//.test(agent)) return 'Safari';
  return 'other';
$$;
CREATE FUNCTION bucket(key text, buckets int) RETURNS int LANGUAGE javascript IMMUTABLE STRICT AS $$
  let h = 0x811c9dc5;
  for (let i = 0; i < key.length; i++) {
    h ^= key.charCodeAt(i);
    h = Math.imul(h, 0x01000193);
  }
  return (h >>> 0) % buckets;
$$;
CREATE FUNCTION weekday(d date) RETURNS text LANGUAGE javascript IMMUTABLE STRICT AS $$
  return ['Sun', 'Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat'][new Date(d + 'T00:00:00Z').getUTCDay()];
$$;
CREATE FUNCTION add_business_days(d date, n int) RETURNS date LANGUAGE javascript IMMUTABLE STRICT AS $$
  const day = new Date(d + 'T00:00:00Z');
  while (n > 0) {
    day.setUTCDate(day.getUTCDate() + 1);
    if (day.getUTCDay() !== 0 && day.getUTCDay() !== 6) n--;
  }
  return day.toISOString().slice(0, 10);
$$;
CREATE FUNCTION money(amount numeric, currency text) RETURNS text LANGUAGE javascript STRICT AS $$
  const [whole, cents] = Number(amount).toFixed(2).split('.');
  return whole.replace(/\B(?=(\d{3})+(?!\d))/g, ',') + '.' + cents + ' ' + currency;
$$;
CREATE FUNCTION version_key(v text) RETURNS text LANGUAGE javascript IMMUTABLE STRICT AS $$
  return v.split('.').map(part => part.padStart(6, '0')).join('.');
$$;
CREATE FUNCTION human_duration(seconds int) RETURNS text LANGUAGE javascript IMMUTABLE STRICT AS $$
  const units = [['d', 86400], ['h', 3600], ['m', 60], ['s', 1]];
  const parts = [];
  for (const [name, size] of units) {
    const n = Math.floor(seconds / size);
    if (n > 0) { parts.push(n + name); seconds -= n * size; }
  }
  return parts.slice(0, 2).join(' ') || '0s';
$$;
CREATE FUNCTION latency(samples jsonb) RETURNS jsonb LANGUAGE javascript STRICT AS $$
  const ms = [...samples].sort((a, b) => a - b);
  if (ms.length === 0) return null;
  const at = p => ms[Math.min(ms.length - 1, Math.floor(p * ms.length))];
  return { n: ms.length, p50: at(0.5), p95: at(0.95), max: ms[ms.length - 1] };
$$;
CREATE FUNCTION ean13_ok(code text) RETURNS boolean LANGUAGE javascript IMMUTABLE STRICT AS $$
  if (!/^\d{13}$/.test(code)) return false;
  const sum = [...code].reduce((s, c, i) => s + Number(c) * (i % 2 ? 3 : 1), 0);
  return sum % 10 === 0;
$$;
CREATE FUNCTION split_tags(list text) RETURNS SETOF text LANGUAGE javascript AS $$
  return list.split(',').map(t => t.trim().toLowerCase()).filter(Boolean);
$$;
CREATE FUNCTION installments(total numeric, n int, first_due date)
RETURNS TABLE (no int, due date, amount numeric(12,2)) LANGUAGE javascript AS $$
  const cents = Math.round(Number(total) * 100);
  const each = Math.floor(cents / n);
  const rows = [];
  for (let i = 0; i < n; i++) {
    const due = new Date(first_due + 'T00:00:00Z');
    due.setUTCMonth(due.getUTCMonth() + i);
    const amount = i === n - 1 ? cents - each * (n - 1) : each;
    rows.push({ no: i + 1, due: due.toISOString().slice(0, 10), amount: (amount / 100).toFixed(2) });
  }
  return rows;
$$;
CREATE FUNCTION parse_csv(body text) RETURNS TABLE (id int, name text, lat double precision, lon double precision)
LANGUAGE javascript AS $$
  return body.trim().split('\n').slice(1).map(line => {
    const [id, name, lat, lon] = line.split(';').map(cell => cell.trim());
    return { id: Number(id), name, lat: Number(lat), lon: Number(lon) };
  });
$$;
CREATE FUNCTION tidy_customer() RETURNS trigger LANGUAGE javascript AS $$
  if (NEW.email) NEW.email = NEW.email.trim().toLowerCase();
  if (NEW.name) NEW.name = NEW.name.trim().replace(/\s+/g, ' ');
  if (NEW.card && NEW.card.replace(/\D/g, '').length < 12) throw new Error('card number too short for ' + NEW.name);
  return NEW;
$$;
CREATE TRIGGER customers_tidy BEFORE INSERT OR UPDATE ON customers FOR EACH ROW EXECUTE FUNCTION tidy_customer();
CREATE PROCEDURE require_iban(iban text) LANGUAGE javascript AS $$
  const s = iban.replace(/\s/g, '').toUpperCase();
  const moved = s.slice(4) + s.slice(0, 4);
  const digits = moved.replace(/[A-Z]/g, c => String(c.charCodeAt(0) - 55));
  if (BigInt(digits) % 97n !== 1n) throw new Error('not a valid IBAN: ' + iban);
$$;
CREATE FUNCTION settle_all(doc jsonb) RETURNS jsonb LANGUAGE javascript AS $$
  const double = async x => x * 2;
  return await Promise.all(doc.map(double));
$$;
"#;

#[tokio::test(flavor = "multi_thread")]
async fn the_article_examples_answer_as_printed() {
    let _turn = ONE_AT_A_TIME.lock().await;
    let server = started().await;
    let c = client(&server).await;
    c.batch_execute("SET CONFIG js.enabled = on").await.expect("enable");
    c.batch_execute(ARTICLE_SETUP).await.unwrap_or_else(|e| panic!("setup: {:?}", e.as_db_error().map(|d| d.message().to_string())));

    let cases: &[(&str, &[&str])] = &[
        ("SELECT slugify(title) FROM products ORDER BY id", &["creme-brulee-torch-pro", "espresso-machine-15-bar", "milk-frother"]),
        ("SELECT phone, clean_phone(phone, country) FROM customers ORDER BY id", &["(030) 1234-567|+49301234567", "0049 30 99 88|+49309988", "0888 123 456|+359888123456"]),
        ("SELECT canonical_email(email) AS email, count(*) FROM customers GROUP BY canonical_email(email) HAVING count(*) > 1", &["adalovelace@gmail.com|2"]),
        ("SELECT id, mask_card(card) FROM customers WHERE NOT luhn(card) ORDER BY id", &["2|**** **** **** 1112"]),
        ("SELECT id, iban_ok(iban) FROM customers ORDER BY id", &["1|t", "2|t", "3|f"]),
        ("SELECT contact_card(profile) FROM customers ORDER BY id", &[r#"{"vip": true, "city": "Berlin", "name": "Ada Lovelace"}"#, r#"{"vip": false, "city": null, "name": "Jon Smith"}"#, r#"{"vip": false, "city": "Sofia", "name": "Ivan Petrov"}"#]),
        ("SELECT redact(profile) FROM customers WHERE id = 1", &[r#"{"api": {"calls": 12, "token": "***"}, "last": "Lovelace", "tags": ["vip", "early"], "first": "Ada", "address": {"city": "Berlin"}, "password": "***"}"#]),
        ("SELECT changed_keys('{\"a\": 1, \"b\": [1, 2], \"c\": \"x\"}', '{\"a\": 1, \"b\": [1, 3], \"d\": true}')", &[r#"["b", "c", "d"]"#]),
        ("SELECT id, qty, unit_price, country, order_total(qty, unit_price, country) FROM orders ORDER BY id", &["1|3|39.90|DE|142.44", "2|120|19.50|DE|2366.91", "3|12|249.00|BG|3406.32", "4|1|19.50|US|19.50"]),
        ("SELECT id FROM orders WHERE placed = '2026-12-12' AND order_total(qty, unit_price, country) > 1000", &["3"]),
        ("SELECT p.title, shipping(p.weight_kg, 'BG') FROM products p ORDER BY p.id", &["Crème Brûlée Torch (Pro)|9.90", "Espresso  Machine -- 15 bar|27.90", "Milk Frother|9.90"]),
        ("SELECT title, score(attrs, price) FROM products ORDER BY score(attrs, price) DESC", &["Milk Frother|2.449", "Crème Brûlée Torch (Pro)|2.394", "Espresso  Machine -- 15 bar|0"]),
        ("SELECT name, km_between(52.52, 13.405, lat, lon) AS km FROM places WHERE km_between(52.52, 13.405, lat, lon) BETWEEN 1 AND 600 ORDER BY km", &["Hamburg|255", "Munich|504"]),
        ("SELECT name FROM customers WHERE edit_distance(lower(name), 'john smith') <= 2", &["Jon Smith"]),
        ("SELECT render('Hello {name} from {city}!', contact_card(profile)) FROM customers WHERE id = 3", &["Hello Ivan Petrov from Sofia!"]),
        ("SELECT id, query_params(url) FROM events ORDER BY id", &[r#"1|{"utm_source": "newsletter", "utm_campaign": "xmas sale"}"#, r#"2|{"utm_source": "ads"}"#, "3|{}", r#"4|{"utm_source": "newsletter"}"#]),
        ("SELECT id FROM events WHERE query_params(url)->>'utm_source' = 'newsletter' ORDER BY id", &["1", "4"]),
        ("SELECT browser(agent) AS browser, count(*) FROM events GROUP BY browser(agent) ORDER BY 1", &["Chrome|1", "Firefox|1", "Safari|1", "other|1"]),
        ("SELECT id, bucket(email, 2) FROM customers ORDER BY id", &["1|0", "2|1", "3|0"]),
        ("SELECT id, weekday(placed) FROM orders ORDER BY id", &["1|Mon", "2|Fri", "3|Sat", "4|Sun"]),
        ("SELECT weekday(placed) AS day, sum(qty) FROM orders GROUP BY weekday(placed) ORDER BY 2 DESC", &["Fri|120", "Sat|12", "Mon|3", "Sun|1"]),
        ("SELECT id, placed, add_business_days(placed, 3) FROM orders ORDER BY id", &["1|2026-12-07|2026-12-10", "2|2026-12-11|2026-12-16", "3|2026-12-12|2026-12-16", "4|2026-12-13|2026-12-16"]),
        ("SELECT money(order_total(qty, unit_price, country), 'EUR') FROM orders ORDER BY id", &["142.44 EUR", "2,366.91 EUR", "3,406.32 EUR", "19.50 EUR"]),
        ("SELECT version FROM products ORDER BY version", &["1.10.0", "1.9.12", "1.9.3"]),
        ("SELECT version FROM products ORDER BY version_key(version)", &["1.9.3", "1.9.12", "1.10.0"]),
        ("SELECT id, seconds, human_duration(seconds) FROM events ORDER BY id", &["1|7505|2h 5m", "2|59|59s", "3|3600|1h", "4|86400|1d"]),
        ("SELECT id, latency(payload->'ms') FROM events ORDER BY id", &[r#"1|{"n": 10, "max": 240, "p50": 13, "p95": 240}"#, r#"2|{"n": 2, "max": 31, "p50": 31, "p95": 31}"#, "3|NULL", r#"4|{"n": 1, "max": 5, "p50": 5, "p95": 5}"#]),
        ("SELECT ean13_ok('4006381333931'), ean13_ok('4006381333932')", &["t|f"]),
        ("SELECT t FROM split_tags('Coffee, kitchen ,GIFT,,') AS t", &["coffee", "kitchen", "gift"]),
        ("SELECT no, due, amount FROM installments(1000, 3, '2026-12-15')", &["1|2026-12-15|333.33", "2|2027-01-15|333.33", "3|2027-02-15|333.34"]),
        ("SELECT sum(amount) FROM installments(1000, 3, '2026-12-15')", &["1000.00"]),
        ("SELECT settle_all('[1, 2, 3]')", &["[2, 4, 6]"]),
        ("SELECT p.title, t FROM products p, split_tags('a,b') AS t WHERE p.id = 3", &["Milk Frother|a", "Milk Frother|b"]),
    ];
    let mut wrong = Vec::new();
    for (sql, expected) in cases {
        let got = match c.simple_query(sql).await {
            Ok(_) => rows(&c, sql).await,
            Err(e) => vec![format!("ERROR {}", e.as_db_error().map_or_else(|| e.to_string(), |d| d.message().to_string()))],
        };
        println!("EXAMPLE {sql}\n     => {got:?}");
        if !expected.is_empty() && got != *expected {
            wrong.push(format!("{sql}\n  got  {got:?}\n  want {expected:?}"));
        }
    }

    // Writes.
    let steps: &[&str] = &[
        "UPDATE customers SET phone = clean_phone(phone, country)",
        "INSERT INTO places SELECT id, name, lat, lon FROM parse_csv('id;name;lat;lon\n10;Varna;43.214;27.914\n11;Plovdiv;42.136;24.742')",
        "INSERT INTO customers (id, name, email, card) VALUES (4, '  Grace   Hopper ', ' Grace@Example.COM ', '4111 1111 1111 1111')",
        "CALL require_iban('DE89 3704 0044 0532 0130 00')",
        "CREATE VIEW support_customers AS SELECT id, name, redact(profile) AS profile FROM customers",
    ];
    for sql in steps {
        if let Err(e) = c.batch_execute(sql).await {
            wrong.push(format!("{sql}\n  {}", e.as_db_error().map_or_else(|| e.to_string(), |d| d.message().to_string())));
        }
    }
    for (sql, expected) in [
        ("SELECT phone FROM customers WHERE id < 4 ORDER BY id", &["+49301234567", "+49309988", "+359888123456"][..]),
        ("SELECT name, km_between(42.698, 23.322, lat, lon) FROM places WHERE id >= 10 ORDER BY id", &["Varna|378", "Plovdiv|132"]),
        ("SELECT name, email FROM customers WHERE id = 4", &["Grace Hopper|grace@example.com"]),
        ("SELECT name, profile FROM support_customers WHERE id = 3", &[r#"Ivan Petrov|{"ssn": "***", "last": "Petrov", "first": "Ivan", "address": {"city": "Sofia"}}"#]),
    ] {
        let got = rows(&c, sql).await;
        println!("EXAMPLE {sql}\n     => {got:?}");
        if !expected.is_empty() && got != expected {
            wrong.push(format!("{sql}\n  got  {got:?}\n  want {expected:?}"));
        }
    }
    for sql in ["INSERT INTO customers (id, name, card) VALUES (5, 'Bob', '1234')", "CALL require_iban('DE00 0000')"] {
        let (code, message) = error(&c, sql).await;
        println!("EXAMPLE {sql}\n     => ERROR {code} {message}");
        assert_eq!(code, "38000", "{sql}: {message}");
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n\n"));
}

/// A JavaScript trigger writes back what its body changed and nothing else,
/// and sees what a column defaults to.
#[tokio::test(flavor = "multi_thread")]
async fn a_javascript_trigger_changes_what_it_names() {
    let _turn = ONE_AT_A_TIME.lock().await;
    let server = started().await;
    let c = client(&server).await;
    c.batch_execute("SET CONFIG js.enabled = on").await.expect("enable");
    c.batch_execute(
        "CREATE TABLE k (id INT PRIMARY KEY, name TEXT, j JSON, b JSONB, m NUMERIC, f FLOAT8, \
                         total NUMERIC(12,2) GENERATED ALWAYS AS (id * 1.50) STORED); \
         CREATE FUNCTION upper_name() RETURNS trigger LANGUAGE javascript AS 'NEW.name = NEW.name.toUpperCase()'; \
         CREATE TRIGGER t BEFORE INSERT OR UPDATE ON k FOR EACH ROW EXECUTE FUNCTION upper_name()",
    )
    .await
    .expect("trigger");
    for (id, document) in [(1, "null"), (2, "\"5\""), (3, "\"{}\""), (4, "{\"id\": 12345678901234567890}"), (5, "true"), (6, "\"abc\"")] {
        c.batch_execute(&format!("INSERT INTO k VALUES ({id}, 'a', '{{\"b\":1, \"a\":1.10}}', '{document}', 1.500, 0.1)")).await.expect(document);
        c.batch_execute(&format!("UPDATE k SET name = 'b' WHERE id = {id}")).await.expect(document);
        assert_eq!(
            rows(&c, &format!("SELECT name, j::text, b::text, m, total = id * 1.5 FROM k WHERE id = {id}")).await,
            [format!("B|{{\"b\":1, \"a\":1.10}}|{document}|1.500|t")]
        );
    }
    // A document the body sets is the JSON it set; a boolean is no number.
    c.batch_execute(
        "CREATE TABLE d (id SERIAL PRIMARY KEY, qty INT DEFAULT 5, doc JSONB, bo BOOLEAN, say TEXT); \
         CREATE FUNCTION fill() RETURNS trigger LANGUAGE javascript AS \
           $$ NEW.qty += 1; NEW.doc = 'n' + NEW.id; if (NEW.say) NEW.bo = NEW.say === 'one' ? 1 : NEW.say; $$; \
         CREATE TRIGGER t BEFORE INSERT ON d FOR EACH ROW EXECUTE FUNCTION fill()",
    )
    .await
    .expect("defaults");
    assert_eq!(rows(&c, "INSERT INTO d DEFAULT VALUES RETURNING id, qty, doc").await, ["1|6|\"n1\""]);
    assert_eq!(rows(&c, "INSERT INTO d (say) VALUES ('yes') RETURNING id, bo").await, ["2|t"]);
    let (code, message) = error(&c, "INSERT INTO d (say) VALUES ('one')").await;
    assert_eq!(code, "42804", "{message}");
    let (code, message) = error(&c, "INSERT INTO d (say) VALUES ('maybe')").await;
    assert_eq!(code, "22P02", "{message}");
}

/// What JavaScript cannot hold, and what a type reads otherwise, crosses
/// whole; and a worker's end is one statement's error.
#[tokio::test(flavor = "multi_thread")]
async fn values_cross_whole_and_a_crash_is_one_statement() {
    let _turn = ONE_AT_A_TIME.lock().await;
    let server = started().await;
    let c = client(&server).await;
    c.batch_execute("SET CONFIG js.enabled = on").await.expect("enable");
    c.batch_execute(
        "CREATE FUNCTION show_time(a time) RETURNS text LANGUAGE javascript AS 'return a'; \
         CREATE FUNCTION show_inet(a inet) RETURNS text LANGUAGE javascript AS 'return a'; \
         CREATE FUNCTION millis(a timestamptz) RETURNS double precision LANGUAGE javascript AS 'return new Date(a).getTime()'; \
         CREATE FUNCTION p70() RETURNS double precision LANGUAGE javascript AS 'return 2n ** 70n'; \
         CREATE FUNCTION ints() RETURNS int[] LANGUAGE javascript AS 'return [1, null, 3]'; \
         CREATE FUNCTION empty_list() RETURNS int[] LANGUAGE javascript AS 'return []'; \
         CREATE FUNCTION bytes() RETURNS bytea LANGUAGE javascript AS 'return new Uint8Array([1, 2, 255])'; \
         CREATE FUNCTION floats() RETURNS SETOF double precision LANGUAGE javascript AS 'return [NaN, Infinity, 1]'; \
         CREATE FUNCTION bigs() RETURNS SETOF bigint LANGUAGE javascript AS 'return [2 ** 60, 9007199254740993n]'; \
         CREATE FUNCTION cols() RETURNS TABLE(orderid int, doc jsonb) LANGUAGE javascript AS 'return [{orderId: 3, doc: null}]'; \
         CREATE FUNCTION nul() RETURNS text LANGUAGE javascript AS $$ return 'a\\u0000b' $$; \
         CREATE FUNCTION spaced(\"my arg\" text) RETURNS text LANGUAGE javascript AS 'return $1'; \
         CREATE FUNCTION forever() RETURNS int LANGUAGE javascript AS 'return new Array(4294967295).indexOf(1)'",
    )
    .await
    .expect("functions");
    for (sql, expected) in [
        ("SELECT show_time('12:34:56'), show_inet('10.0.0.1/8')", &["12:34:56|10.0.0.1/8"][..]),
        ("SELECT millis('2024-02-29 10:34:56+00') = 1709202896000", &["t"]),
        ("SELECT p70() = 1180591620717411303424", &["t"]),
        ("SELECT ints(), empty_list(), bytes()", &["{1,NULL,3}|{}|\\x0102ff"]),
        ("SELECT * FROM floats()", &["NaN", "Infinity", "1"]),
        ("SELECT * FROM bigs()", &["1152921504606846976", "9007199254740993"]),
        ("SELECT orderid, doc IS NULL FROM cols()", &["3|t"]),
        ("SELECT spaced('x')", &["x"]),
    ] {
        assert_eq!(rows(&c, sql).await, expected, "{sql}");
    }
    let (code, message) = error(&c, "SELECT nul()").await;
    assert_eq!(code, "38000", "{message}");

    // A trigger's row: a column the body never touched keeps its own value,
    // digits JavaScript has no number for included.
    c.batch_execute(
        "CREATE TABLE kept (id INT PRIMARY KEY, at TIMESTAMP, n NUMERIC(30,10), v TEXT, big BIGINT); \
         CREATE FUNCTION touch() RETURNS trigger LANGUAGE javascript AS 'NEW.v = NEW.v + \"!\"; NEW.big = 2 ** 60; return NEW'; \
         CREATE TRIGGER kept_touch BEFORE INSERT ON kept FOR EACH ROW EXECUTE FUNCTION touch(); \
         INSERT INTO kept VALUES (1, '2024-01-01 00:00:00.123456', 12345678901234567890.0123456789, 'a', 1)",
    )
    .await
    .expect("trigger");
    assert_eq!(
        rows(&c, "SELECT at, n, v, big FROM kept").await,
        ["2024-01-01 00:00:00.123456|12345678901234567890.0123456789|a!|1152921504606846976"]
    );

    // Native code that asks nobody is ended, on time and with its statement.
    c.batch_execute("SET CONFIG js.timeout_ms = 200").await.expect("timeout");
    let started = std::time::Instant::now();
    let (code, message) = error(&c, "SELECT forever()").await;
    assert_eq!(code, "38000", "{message}");
    assert!(started.elapsed() < std::time::Duration::from_secs(5), "{:?}", started.elapsed());
    assert_eq!(rows(&c, "SELECT spaced('after')").await, ["after"]);
    c.batch_execute("SET CONFIG js.timeout_ms = 0; SET statement_timeout = 200").await.expect("timeouts");
    let started = std::time::Instant::now();
    let (code, message) = error(&c, "SELECT forever()").await;
    assert_eq!(code, "57014", "{message}");
    assert!(started.elapsed() < std::time::Duration::from_secs(5), "{:?}", started.elapsed());
    c.batch_execute("SET statement_timeout = 0; SET CONFIG js.timeout_ms = 5000").await.expect("timeouts back");
}

#[tokio::test(flavor = "multi_thread")]
async fn declared_types_and_names_are_the_users() {
    let _turn = ONE_AT_A_TIME.lock().await;
    let server = started().await;
    let c = client(&server).await;
    c.batch_execute("SET CONFIG js.enabled = on").await.expect("enable");
    c.batch_execute("CREATE TYPE mood AS ENUM ('sad', 'ok')").await.expect("enum");
    c.batch_execute("CREATE DOMAIN posint AS int CHECK (VALUE > 0)").await.expect("domain");
    c.batch_execute(
        r#"CREATE FUNCTION orders() RETURNS TABLE("OrderId" int, "My Col" text, plain int) LANGUAGE javascript AS
           $$ return [{OrderId: 1, 'My Col': 'a', plain: 3}] $$"#,
    )
    .await
    .expect("quoted columns");
    assert_eq!(rows(&c, r#"SELECT "OrderId", "My Col", plain FROM orders()"#).await, ["1|a|3"]);

    // An enum type and a domain, as a parameter and as the result.
    c.batch_execute("CREATE FUNCTION same_mood(m mood) RETURNS mood LANGUAGE javascript AS 'return m'").await.expect("f");
    c.batch_execute("CREATE FUNCTION any_mood(m text) RETURNS mood LANGUAGE javascript AS 'return m'").await.expect("f");
    assert_eq!(rows(&c, "SELECT same_mood('ok'), same_mood(NULL), any_mood('sad')").await, ["ok|NULL|sad"]);
    let refused = ("22P02".to_string(), "invalid input value for enum mood: \"nope\"".to_string());
    assert_eq!(error(&c, "SELECT same_mood('nope')").await, refused);
    assert_eq!(error(&c, "SELECT any_mood('nope')").await, refused);
    c.batch_execute("CREATE FUNCTION less(n posint) RETURNS posint IMMUTABLE LANGUAGE javascript AS 'return n - 1'").await.expect("f");
    assert_eq!(rows(&c, "SELECT less(5)").await, ["4"]);
    for call in ["SELECT less(1)", "SELECT less(0)"] {
        let (code, message) = error(&c, call).await;
        assert_eq!((code.as_str(), message.contains("posint_check")), ("23514", true), "{call}: {message}");
    }
    c.batch_execute("CREATE FUNCTION less_v(n posint) RETURNS posint LANGUAGE javascript AS 'return n - 1'").await.expect("f");
    assert_eq!(error(&c, "SELECT less_v(5)").await.0, "0A000");
    c.batch_execute("CREATE FUNCTION sql_mood(m mood) RETURNS mood LANGUAGE sql AS 'SELECT m'").await.expect("f");
    assert_eq!(rows(&c, "SELECT sql_mood('ok')").await, ["ok"]);
    assert_eq!(error(&c, "SELECT sql_mood('nope')").await.0, "22P02");

    // One value in a FROM list keeps what its type keeps.
    c.batch_execute("CREATE FUNCTION price() RETURNS numeric LANGUAGE javascript AS $$ return '1.500' $$").await.expect("f");
    c.batch_execute("CREATE FUNCTION long() RETURNS numeric LANGUAGE javascript AS $$ return '12345678901234567890.5' $$").await.expect("f");
    c.batch_execute("CREATE FUNCTION nan() RETURNS float8 LANGUAGE javascript AS 'return NaN'").await.expect("f");
    assert_eq!(rows(&c, "SELECT * FROM price()").await, ["1.500"]);
    assert_eq!(rows(&c, "SELECT x.price FROM price() AS x(price)").await, ["1.500"]);
    assert_eq!(rows(&c, "SELECT * FROM long()").await, ["12345678901234567890.5"]);
    assert_eq!(rows(&c, "SELECT * FROM nan()").await, ["NaN"]);

    // Rows of a table: an array column is read as one.
    c.batch_execute("CREATE TABLE tagged (id int PRIMARY KEY, tags text[], at timestamptz)").await.expect("table");
    c.batch_execute(
        "CREATE FUNCTION some_tagged() RETURNS SETOF tagged LANGUAGE javascript AS \
         $$ return [{id: 1, tags: ['a b', 'c'], at: new Date(0)}] $$",
    )
    .await
    .expect("f");
    assert_eq!(rows(&c, "SELECT * FROM some_tagged()").await, ["1|{\"a b\",c}|1970-01-01 00:00:00+00"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_call_takes_named_arguments() {
    let _turn = ONE_AT_A_TIME.lock().await;
    let server = started().await;
    let c = client(&server).await;
    c.batch_execute("CREATE TABLE said (a int, b text)").await.expect("table");
    c.batch_execute("CREATE PROCEDURE say(a int, b text) LANGUAGE sql AS 'INSERT INTO said VALUES (a, b)'").await.expect("procedure");
    for call in ["CALL say(1, 'p')", "CALL say(b => 'n', a => 2)", "CALL say(3, b := 'c')"] {
        c.batch_execute(call).await.unwrap_or_else(|e| panic!("{call}: {e}"));
    }
    assert_eq!(rows(&c, "SELECT a, b FROM said ORDER BY a").await, ["1|p", "2|n", "3|c"]);
    for (call, code, message) in [
        ("CALL say(a => 1, 'x')", "42601", "positional argument cannot follow named argument"),
        ("CALL say(a => 1, a => 2)", "42601", "argument name \"a\" used more than once"),
        ("CALL say(1, c => 'x')", "42883", "procedure say(integer, c => unknown) does not exist"),
        ("CALL say(1)", "42883", "procedure say(integer) does not exist"),
    ] {
        assert_eq!(error(&c, call).await, (code.to_string(), message.to_string()), "{call}");
    }
}

/// PostgreSQL 18's answers.
#[tokio::test(flavor = "multi_thread")]
async fn a_value_beside_text_is_its_text() {
    let server = TestServer::start().await.expect("server");
    let c = client(&server).await;
    for (sql, answer) in [
        ("SELECT 'x' || time '10:20:30'", "x10:20:30"),
        ("SELECT 'x' || interval '1 day 02:00'", "x1 day 02:00:00"),
        ("SELECT 'x' || inet '10.0.0.1'", "x10.0.0.1/32"),
        ("SELECT 'x' || inet '10.0.0.0/8'", "x10.0.0.0/8"),
        ("SELECT concat('x', inet '10.0.0.1')", "x10.0.0.1"),
        ("SELECT 'x' || macaddr '08:00:2b:01:02:03'", "x08:00:2b:01:02:03"),
        ("SELECT 'x' || point '(1,2)'", "x(1,2)"),
        ("SELECT concat('x', int4range '[1,5)')", "x[1,5)"),
    ] {
        assert_eq!(rows(&c, sql).await, [answer], "{sql}");
    }
}

/// A trigger function reads an instant as one, and what it leaves alone or
/// takes from `OLD` is the row's own value.
#[tokio::test(flavor = "multi_thread")]
async fn a_javascript_trigger_reads_instants_and_keeps_values() {
    let _turn = ONE_AT_A_TIME.lock().await;
    let server = started().await;
    let c = client(&server).await;
    c.batch_execute("SET CONFIG js.enabled = on").await.expect("enable");
    c.batch_execute("CREATE TABLE seen (id int PRIMARY KEY, at timestamptz, ms bigint, f float8, n numeric, was numeric)").await.expect("table");
    c.batch_execute(
        "CREATE FUNCTION look() RETURNS trigger LANGUAGE javascript AS $$ \
           NEW.ms = new Date(NEW.at).getTime(); NEW.f = 0 / 0; \
           if (OLD) NEW.n = OLD.n; \
           return NEW $$",
    )
    .await
    .expect("function");
    c.batch_execute("CREATE TRIGGER looks BEFORE INSERT OR UPDATE ON seen FOR EACH ROW EXECUTE FUNCTION look()").await.expect("trigger");
    c.batch_execute("INSERT INTO seen (id, at, n) VALUES (1, '1970-01-01 00:00:01.000001+00', 1.500)").await.expect("insert");
    assert_eq!(rows(&c, "SELECT at, ms, f, n FROM seen").await, ["1970-01-01 00:00:01.000001+00|1000|NaN|1.500"]);
    c.batch_execute("UPDATE seen SET n = 7 WHERE id = 1").await.expect("update");
    assert_eq!(rows(&c, "SELECT at, n FROM seen").await, ["1970-01-01 00:00:01.000001+00|1.500"]);
}
