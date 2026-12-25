//! A new database's `public` schema starts as PostgreSQL 15 makes it (only
//! a superuser, its creator or OWNER, and a grantee of CREATE may create
//! there), `pg_namespace.nspacl` says so for `pg_dump`, `GRANT`/`REVOKE …
//! ON DATABASE` take effect (CONNECT at login, TEMPORARY for temporary
//! tables), `pg_depend` lists the sequences columns own, and a PL/pgSQL
//! function with a full body is called with constant arguments.
//! Expectations are PostgreSQL's.

use rasterizeddb_compat::TestServer;
use rasterizeddb_core::auth::AuthMethod;
use rasterizeddb_core::pgwire::TlsMode;
use tokio_postgres::{Client, NoTls, SimpleQueryMessage};

async fn rows(c: &Client, sql: &str) -> Vec<String> {
    c.simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e:?}"))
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
    c.simple_query(sql).await.unwrap_or_else(|e| panic!("{sql}: {e:?}"));
}

async fn refused(c: &Client, sql: &str) -> String {
    match c.simple_query(sql).await {
        Ok(_) => panic!("accepted: {sql}"),
        Err(e) => e.code().map(|c| c.code().to_string()).unwrap_or_else(|| format!("no code: {e}")),
    }
}

async fn connect(url: &str) -> Client {
    let (c, conn) = tokio_postgres::connect(url, NoTls).await.unwrap_or_else(|e| panic!("connect {url}: {e}"));
    tokio::spawn(conn);
    c
}

async fn login_refused(url: &str) -> String {
    match tokio_postgres::connect(url, NoTls).await {
        Ok(_) => panic!("logged in: {url}"),
        Err(e) => e.code().map(|c| c.code().to_string()).unwrap_or_else(|| format!("no code: {e}")),
    }
}

const ADMIN_PW: &str = "s3cret";

#[tokio::test(flavor = "multi_thread")]
async fn a_new_database_closes_public_to_publics_create() {
    let server = TestServer::start_with(TlsMode::Disable, AuthMethod::ScramSha256, Some(ADMIN_PW)).await.expect("server");
    let admin = connect(&server.url_as("rasterized", Some(ADMIN_PW))).await;
    assert_eq!(
        rows(&admin, "SELECT nspacl::text FROM pg_namespace WHERE nspname = 'public'").await,
        vec!["{pg_database_owner=UC/pg_database_owner,=U/pg_database_owner}"]
    );
    run(&admin, "CREATE ROLE app LOGIN PASSWORD 'pw'").await;
    let app = connect(&server.url_as("app", Some("pw"))).await;
    assert_eq!(refused(&app, "CREATE TABLE mine (id INT)").await, "42501");
    run(&app, "CREATE TEMP TABLE scratch (id INT)").await;
    assert_eq!(rows(&app, "SELECT has_schema_privilege('public', 'CREATE')").await, vec!["f"]);

    run(&admin, "GRANT CREATE ON SCHEMA public TO app").await;
    run(&app, "CREATE TABLE mine (id INT)").await;
    assert_eq!(
        rows(&admin, "SELECT nspacl::text FROM pg_namespace WHERE nspname = 'public'").await,
        vec!["{pg_database_owner=UC/pg_database_owner,=U/pg_database_owner,app=C/rasterized}"]
    );
    // PUBLIC's CREATE back: every role may, and the ACL says so.
    run(&admin, "GRANT CREATE ON SCHEMA public TO PUBLIC").await;
    assert_eq!(
        rows(&admin, "SELECT nspacl::text FROM pg_namespace WHERE nspname = 'public'").await,
        vec!["{pg_database_owner=UC/pg_database_owner,=UC/pg_database_owner,app=C/rasterized}"]
    );

    // A database made by CREATE DATABASE … OWNER: its owner may create there.
    run(&admin, "CREATE ROLE boss LOGIN PASSWORD 'b'").await;
    run(&admin, "CREATE DATABASE shop OWNER boss").await;
    let boss = connect(&server.url_for("shop", "boss", Some("b"))).await;
    run(&boss, "CREATE TABLE orders (id INT)").await;

    // ...and may let another role create there, and take it back; that role
    // may not pass it on.
    run(&boss, "CREATE TABLE IF NOT EXISTS orders (id INT)").await;
    let inside = connect(&server.url_for("shop", "rasterized", Some(ADMIN_PW))).await;
    run(&inside, "CREATE ROLE clerk LOGIN PASSWORD 'c'").await;
    run(&inside, "CREATE ROLE temp LOGIN PASSWORD 't'").await;
    let clerk = connect(&server.url_for("shop", "clerk", Some("c"))).await;
    let temp = connect(&server.url_for("shop", "temp", Some("t"))).await;
    assert_eq!(refused(&clerk, "CREATE TABLE mine (id INT)").await, "42501");
    run(&clerk, "GRANT CREATE ON SCHEMA public TO clerk").await;
    assert_eq!(refused(&clerk, "CREATE TABLE mine (id INT)").await, "42501", "granted itself nothing");
    run(&boss, "GRANT CREATE ON SCHEMA public TO clerk").await;
    run(&clerk, "CREATE TABLE mine (id INT)").await;
    run(&clerk, "GRANT CREATE ON SCHEMA public TO temp").await;
    assert_eq!(refused(&temp, "CREATE TABLE his (id INT)").await, "42501", "a grantee passes nothing on");
    assert_eq!(refused(&clerk, "ALTER DATABASE shop OWNER TO clerk").await, "42501");
    assert_eq!(refused(&clerk, "ALTER SCHEMA public OWNER TO clerk").await, "42501");
    run(&boss, "REVOKE CREATE ON SCHEMA public FROM clerk").await;
    assert_eq!(refused(&clerk, "CREATE TABLE more (id INT)").await, "42501");
    run(&boss, "GRANT ALL ON SCHEMA public TO clerk").await;
    run(&clerk, "CREATE TABLE more (id INT)").await;
    run(&boss, "REVOKE ALL ON SCHEMA public FROM clerk").await;

    // The database given to another role: its grants count, boss's do not.
    assert_eq!(refused(&inside, "ALTER DATABASE other OWNER TO clerk").await, "0A000");
    run(&inside, "ALTER DATABASE shop OWNER TO clerk").await;
    run(&boss, "GRANT CREATE ON SCHEMA public TO temp").await;
    assert_eq!(refused(&temp, "CREATE TABLE his (id INT)").await, "42501");
    run(&clerk, "GRANT CREATE ON SCHEMA public TO temp").await;
    run(&temp, "CREATE TABLE his (id INT)").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn grants_on_the_database_take_effect() {
    let server = TestServer::start_with(TlsMode::Disable, AuthMethod::ScramSha256, Some(ADMIN_PW)).await.expect("server");
    let admin = connect(&server.url_as("rasterized", Some(ADMIN_PW))).await;
    run(&admin, "CREATE ROLE app LOGIN PASSWORD 'pw'").await;
    run(&admin, "CREATE ROLE other LOGIN PASSWORD 'ow'").await;
    assert_eq!(rows(&admin, "SELECT datacl IS NULL FROM pg_database WHERE datname = current_database()").await, vec!["t"]);
    let db = rows(&admin, "SELECT current_database()").await.remove(0);

    run(&admin, &format!("REVOKE CONNECT, TEMPORARY ON DATABASE {db} FROM PUBLIC")).await;
    run(&admin, &format!("GRANT CONNECT ON DATABASE {db} TO app")).await;
    assert_eq!(login_refused(&server.url_as("other", Some("ow"))).await, "42501");
    let app = connect(&server.url_as("app", Some("pw"))).await;
    assert_eq!(refused(&app, "CREATE TEMP TABLE scratch (id INT)").await, "42501");
    assert_eq!(
        rows(
            &app,
            &format!(
                "SELECT has_database_privilege('{db}', 'CONNECT'), has_database_privilege('{db}', 'TEMPORARY'), \
                        has_database_privilege('other', '{db}', 'CONNECT')"
            )
        )
        .await,
        vec!["t|f|f"]
    );
    assert_eq!(
        rows(&admin, "SELECT datacl::text FROM pg_database WHERE datname = current_database()").await,
        vec!["{rasterized=CTc/rasterized,app=c/rasterized}"]
    );

    run(&admin, &format!("GRANT TEMP ON DATABASE {db} TO app")).await;
    run(&app, "CREATE TEMP TABLE scratch (id INT)").await;
    run(&admin, &format!("GRANT CONNECT ON DATABASE {db} TO PUBLIC")).await;
    connect(&server.url_as("other", Some("ow"))).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn pg_depend_lists_the_sequences_columns_own() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server.url()).await;
    run(&c, "CREATE TABLE t (id SERIAL PRIMARY KEY, n BIGINT GENERATED ALWAYS AS IDENTITY, v TEXT)").await;
    run(&c, "CREATE SEQUENCE loose").await;
    assert_eq!(
        rows(
            &c,
            "SELECT d.objid::regclass::text, d.refobjid::regclass::text, a.attname, d.deptype FROM pg_depend d \
               JOIN pg_attribute a ON a.attrelid = d.refobjid AND a.attnum = d.refobjsubid \
              WHERE d.classid = 'pg_class'::regclass AND d.refclassid = 'pg_class'::regclass ORDER BY 1"
        )
        .await,
        vec!["t_id_seq|t|id|a", "t_n_seq|t|n|i"]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_plpgsql_function_with_a_full_body_is_called() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server.url()).await;
    run(&c, "CREATE TABLE audit (id SERIAL PRIMARY KEY, note TEXT)").await;
    run(
        &c,
        "CREATE FUNCTION fact(n INT) RETURNS BIGINT LANGUAGE plpgsql AS $$
         DECLARE acc BIGINT := 1; i INT := 1;
         BEGIN
           IF n < 0 THEN RAISE EXCEPTION 'negative: %', n; END IF;
           WHILE i <= n LOOP acc := acc * i; i := i + 1; END LOOP;
           RETURN acc;
         END $$",
    )
    .await;
    run(
        &c,
        "CREATE FUNCTION label(x INT) RETURNS TEXT LANGUAGE plpgsql AS $$
         BEGIN
           CASE WHEN x > 100 THEN RETURN 'big ' || fact(5);
                ELSE RETURN 'small ' || $1; END CASE;
         END $$",
    )
    .await;
    run(
        &c,
        "CREATE FUNCTION note(t TEXT) RETURNS INT LANGUAGE plpgsql AS $$
         DECLARE new_id INT;
         BEGIN INSERT INTO audit (note) VALUES (t) RETURNING id INTO new_id; RETURN new_id; END $$",
    )
    .await;
    run(&c, "CREATE FUNCTION nothing() RETURNS INT LANGUAGE plpgsql AS $$ BEGIN IF false THEN RETURN 1; END IF; END $$").await;
    run(&c, "CREATE FUNCTION strictly(x INT) RETURNS INT LANGUAGE plpgsql STRICT AS $$ BEGIN RAISE EXCEPTION 'ran'; END $$").await;

    assert_eq!(rows(&c, "SELECT fact(5), fact(0), label(7), label(700)").await, vec!["120|1|small 7|big 120"]);
    assert_eq!(rows(&c, "SELECT note('first'), note('second')").await, vec!["1|2"]);
    assert_eq!(rows(&c, "SELECT count(*) FROM audit").await, vec!["2"]);
    assert_eq!(rows(&c, "SELECT strictly(NULL) IS NULL").await, vec!["t"]);
    assert_eq!(refused(&c, "SELECT fact(-1)").await, "P0001");
    assert_eq!(refused(&c, "SELECT nothing()").await, "2F005");
    // Over a column: run for each value there is.
    assert_eq!(rows(&c, "SELECT fact(id) FROM audit ORDER BY id").await, vec!["1", "2"]);
}

/// A PL/pgSQL function called with a column for an argument, row by row:
/// in the select list, in WHERE, in ORDER BY and in an UPDATE, with a
/// lookup (`SELECT … INTO`) per row. Answers as PostgreSQL's.
#[tokio::test(flavor = "multi_thread")]
async fn a_plpgsql_function_is_called_row_by_row() {
    let server = TestServer::start_with(TlsMode::Disable, AuthMethod::ScramSha256, Some(ADMIN_PW)).await.expect("server");
    let c = connect(&server.url_as("rasterized", Some(ADMIN_PW))).await;
    run(&c, "CREATE TABLE items (id INT PRIMARY KEY, price NUMERIC(10,2), cat TEXT, label TEXT)").await;
    run(&c, "INSERT INTO items VALUES (1, 5.00, 'a', NULL), (2, 50.00, 'b', NULL), (3, 500.00, 'a', NULL), (4, NULL, 'z', NULL)").await;
    run(&c, "CREATE TABLE cats (cat TEXT PRIMARY KEY, name TEXT)").await;
    run(&c, "INSERT INTO cats VALUES ('a', 'Apples'), ('b', 'Bread')").await;
    run(
        &c,
        "CREATE FUNCTION band(p numeric) RETURNS text LANGUAGE plpgsql AS $$ \
         DECLARE b text; \
         BEGIN \
           IF p IS NULL THEN RETURN 'unknown'; END IF; \
           IF p < 10 THEN b := 'low'; ELSIF p < 100 THEN b := 'mid'; ELSE b := 'high'; END IF; \
           RETURN b || ':' || p::text; \
         END $$",
    )
    .await;
    run(
        &c,
        "CREATE FUNCTION cat_name(k text) RETURNS text LANGUAGE plpgsql AS $$ \
         DECLARE n text; \
         BEGIN \
           SELECT name INTO n FROM cats WHERE cat = k; \
           IF n IS NULL THEN n := 'other'; END IF; \
           RETURN upper(n); \
         END $$",
    )
    .await;
    assert_eq!(
        rows(&c, "SELECT id, band(price), cat_name(cat) FROM items ORDER BY id").await,
        vec!["1|low:5.00|APPLES", "2|mid:50.00|BREAD", "3|high:500.00|APPLES", "4|unknown|OTHER"]
    );
    assert_eq!(rows(&c, "SELECT id FROM items WHERE band(price) LIKE 'mid%' OR cat_name(cat) = 'OTHER' ORDER BY id").await, vec!["2", "4"]);
    assert_eq!(rows(&c, "SELECT id FROM items ORDER BY band(price) DESC, id").await, vec!["4", "2", "1", "3"]);
    run(&c, "UPDATE items SET label = band(price) WHERE cat = 'a'").await;
    assert_eq!(
        rows(&c, "SELECT id, coalesce(label, '-') FROM items ORDER BY id").await,
        vec!["1|low:5.00", "2|-", "3|high:500.00", "4|-"]
    );
    // An SQL body reading a table of its own is passed the row's value too.
    run(&c, "CREATE FUNCTION cat_sql(k text) RETURNS text LANGUAGE sql AS 'SELECT name FROM cats WHERE cat = k'").await;
    assert_eq!(
        rows(&c, "SELECT id, coalesce(cat_sql(cat), '-') FROM items ORDER BY id").await,
        vec!["1|Apples", "2|Bread", "3|Apples", "4|-"]
    );
    assert_eq!(
        rows(&c, "SELECT i.id FROM items i WHERE cat_sql(i.cat) = 'Bread'").await,
        vec!["2"]
    );
    // Constant arguments still run through the interpreter.
    assert_eq!(rows(&c, "SELECT band(42)").await, vec!["mid:42"]);
    // A body this cannot write as one expression is run for each value.
    run(
        &c,
        "CREATE FUNCTION looped(p int) RETURNS int LANGUAGE plpgsql AS $$ \
         DECLARE s int := 0; BEGIN FOR i IN 1..p LOOP s := s + i; END LOOP; RETURN s; END $$",
    )
    .await;
    assert_eq!(rows(&c, "SELECT looped(4)").await, vec!["10"]);
    assert_eq!(rows(&c, "SELECT looped(id) FROM items ORDER BY id").await, vec!["1", "3", "6", "10"]);
}
