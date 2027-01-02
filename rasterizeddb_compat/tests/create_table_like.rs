//! `CREATE TABLE t (LIKE s [INCLUDING … | EXCLUDING …])`. `LIKE` was read
//! as a column called `like` of a type called `s`. Every expectation is
//! PostgreSQL 18's (`docker run --rm postgres:18`).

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

async fn source() -> (TestServer, Client) {
    let server = TestServer::start().await.expect("server");
    let c = client(&server).await;
    run(
        &c,
        "CREATE TABLE src (id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, code varchar(10) NOT NULL UNIQUE, \
         price numeric(10,2) DEFAULT 1.50 CHECK (price >= 0), note text, \
         doubled bigint GENERATED ALWAYS AS (id * 2) STORED, made timestamptz DEFAULT now())",
    )
    .await;
    run(&c, "CREATE INDEX src_note_idx ON src (note)").await;
    (server, c)
}

/// The columns of `table`: name, type, nullable, whether it has a default,
/// identity, generated.
async fn columns(c: &Client, table: &str) -> String {
    rows(
        c,
        &format!(
            "SELECT column_name, data_type, is_nullable, column_default IS NOT NULL, is_identity, is_generated \
             FROM information_schema.columns WHERE table_name = '{table}' ORDER BY ordinal_position"
        ),
    )
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn like_copies_the_columns_and_what_it_includes() {
    let (_server, c) = source().await;
    run(&c, "CREATE TABLE l1 (LIKE src)").await;
    run(&c, "CREATE TABLE l2 (LIKE src INCLUDING ALL)").await;
    run(&c, "CREATE TABLE l3 (LIKE src INCLUDING DEFAULTS INCLUDING CONSTRAINTS, extra int)").await;
    run(&c, "CREATE TABLE l4 (LIKE src INCLUDING ALL EXCLUDING INDEXES)").await;

    // Names, types and NOT NULL always; nothing else.
    assert_eq!(
        columns(&c, "l1").await,
        "id|bigint|NO|f|NO|NEVER code|character varying|NO|f|NO|NEVER price|numeric|YES|f|NO|NEVER \
         note|text|YES|f|NO|NEVER doubled|bigint|YES|f|NO|NEVER made|timestamp with time zone|YES|f|NO|NEVER"
    );
    assert_eq!(
        columns(&c, "l2").await,
        "id|bigint|NO|f|YES|NEVER code|character varying|NO|f|NO|NEVER price|numeric|YES|t|NO|NEVER \
         note|text|YES|f|NO|NEVER doubled|bigint|YES|f|NO|ALWAYS made|timestamp with time zone|YES|t|NO|NEVER"
    );
    assert_eq!(
        columns(&c, "l3").await,
        "id|bigint|NO|f|NO|NEVER code|character varying|NO|f|NO|NEVER price|numeric|YES|t|NO|NEVER \
         note|text|YES|f|NO|NEVER doubled|bigint|YES|f|NO|NEVER made|timestamp with time zone|YES|t|NO|NEVER \
         extra|integer|YES|f|NO|NEVER"
    );
    assert_eq!(rows(&c, "SELECT character_maximum_length FROM information_schema.columns WHERE table_name = 'l1' AND column_name = 'code'").await, "10");

    // Indexes, named for the new table.
    assert_eq!(
        rows(&c, "SELECT tablename, indexname FROM pg_indexes WHERE tablename IN ('l1', 'l2', 'l3', 'l4') ORDER BY 1, 2").await,
        "l2|l2_code_key l2|l2_note_idx l2|l2_pkey"
    );

    // What each includes, at work.
    assert_eq!(rows(&c, "INSERT INTO l2 (code) VALUES ('a') RETURNING id, price, doubled").await, "1|1.50|2");
    assert_eq!(refused(&c, "INSERT INTO l2 (code) VALUES ('a')").await.0, "23505");
    let (code, message) = refused(&c, "INSERT INTO l3 (id, code, price, doubled) VALUES (5, 'b', -1, 3)").await;
    assert_eq!(code, "23514");
    assert!(message.contains("src_price_check"), "{message}");
    assert_eq!(rows(&c, "INSERT INTO l1 (id, code, doubled) VALUES (7, 'c', 9) RETURNING id, code, price, doubled").await, "7|c|-|9");
    run(&c, "INSERT INTO l1 (id, code) VALUES (7, 'c')").await;
    assert_eq!(rows(&c, "INSERT INTO l4 (code) VALUES ('d') RETURNING id").await, "1");
    run(&c, "INSERT INTO l4 (code) VALUES ('d')").await;
    assert_eq!(refused(&c, "INSERT INTO l1 (code) VALUES ('e')").await.0, "23502");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_like_that_names_nothing_is_refused() {
    let (_server, c) = source().await;
    assert_eq!(refused(&c, "CREATE TABLE l6 (LIKE nosuch)").await, ("42P01".to_string(), "relation \"nosuch\" does not exist".to_string()));
    assert_eq!(refused(&c, "CREATE TABLE l7 (LIKE src INCLUDING everything)").await.0, "42601");
    // A temporary table copies one too, and is one.
    run(&c, "CREATE TEMP TABLE t1 (LIKE src INCLUDING DEFAULTS)").await;
    assert_eq!(rows(&c, "INSERT INTO t1 (id, code) VALUES (1, 'x') RETURNING price").await, "1.50");
    run(&c, "CREATE TEMP TABLE t2 (LIKE t1)").await;
    assert_eq!(rows(&c, "SELECT count(*) FROM t2").await, "0");
}

/// A copied enum column was a plain text: it took `bogus`, and `m > 'zeta'`
/// went by the letters, so a DELETE took other rows than PostgreSQL's.
#[tokio::test(flavor = "multi_thread")]
async fn a_copied_column_keeps_its_enum_or_domain() {
    let server = TestServer::start().await.expect("server");
    let c = client(&server).await;
    run(&c, "CREATE TYPE md AS ENUM ('zeta', 'alpha', 'mid'); CREATE TYPE \"Odd Type\" AS ENUM ('b', 'a')").await;
    run(&c, "CREATE DOMAIN pos AS int CHECK (VALUE > 0)").await;
    run(&c, "CREATE TABLE e1 (id int, m md DEFAULT 'mid', many md[], o \"Odd Type\", p pos, plain text)").await;
    for (table, like) in [("e2", "LIKE e1"), ("e3", "LIKE e1 INCLUDING ALL"), ("e4", "LIKE e2")] {
        run(&c, &format!("CREATE TABLE {table} ({like})")).await;
        run(
            &c,
            &format!("INSERT INTO {table} VALUES (1, 'zeta', '{{mid,zeta}}', 'a', 1, 'x'), (2, 'alpha', NULL, 'b', 2, 'y'), (3, 'mid', '{{}}', NULL, 3, 'z')"),
        )
        .await;
        assert_eq!(refused(&c, &format!("INSERT INTO {table} (m) VALUES ('bogus')")).await.0, "22P02", "{table}");
        assert_eq!(refused(&c, &format!("INSERT INTO {table} (many) VALUES ('{{bogus}}')")).await.0, "22P02", "{table}");
        assert_eq!(refused(&c, &format!("INSERT INTO {table} (p) VALUES (0)")).await.0, "23514", "{table}");
        assert_eq!(rows(&c, &format!("SELECT id FROM {table} ORDER BY m DESC")).await, "3 2 1", "{table}");
        run(&c, &format!("DELETE FROM {table} WHERE m > 'zeta'")).await;
        assert_eq!(rows(&c, &format!("SELECT id, m, o FROM {table}")).await, "1|zeta|a", "{table}");
    }
}
