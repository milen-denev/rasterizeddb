//! A quoted identifier holding a double quote (`"a""b"`, the name `a"b`).
//!
//! Every identifier reader in the engine dropped the name at the first inner
//! quote: `CREATE TABLE "t"" x ""y" (…)` reported success and created a table
//! named `t`. Such a statement was refused (0A000) until a name could hold any
//! punctuation (1.2.10); now it means what it says, and never the name cut at
//! the quote. The answers are PostgreSQL 18's. A doubled quote inside a string
//! is untouched.

use rasterizeddb_compat::TestServer;
use sqlx::{AssertSqlSafe, Column, Executor, Row};

struct Root(String);

impl Root {
    fn new() -> Self {
        let r = std::env::temp_dir().join(format!("quoted_identifier_quotes_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&r);
        std::fs::create_dir_all(&r).expect("root");
        Root(r.to_string_lossy().into_owned())
    }
}

impl Drop for Root {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn code(e: &sqlx::Error) -> String {
    e.as_database_error().and_then(|d| d.code()).map(|c| c.to_string()).unwrap_or_else(|| e.to_string())
}

async fn names(pool: &sqlx::PgPool, sql: &str) -> Vec<String> {
    sqlx::query_scalar(AssertSqlSafe(sql)).fetch_all(pool).await.unwrap_or_else(|e| panic!("{sql}: {e}"))
}

/// The relations there are of the names written here and of what is left of
/// them cut at a quote.
async fn relations(pool: &sqlx::PgPool) -> Vec<String> {
    let mut found = names(
        pool,
        r#"SELECT relname::text FROM pg_class
            WHERE relname IN ('t', 'q', 'x', 'y', 't" x "y', 'keep', 'keep"', 'i', 'i"x', 'k', 'k"1')"#,
    )
    .await;
    found.sort();
    found
}

async fn columns(pool: &sqlx::PgPool, table: &str) -> Vec<String> {
    names(
        pool,
        &format!("SELECT column_name::text FROM information_schema.columns WHERE table_name = '{table}' ORDER BY ordinal_position"),
    )
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn an_identifier_holding_a_quote_is_the_whole_name() {
    let dir = Root::new();
    let relations_made = ["i\"x", "k\"1", "keep", "q", "t\" x \"y"];
    let columns_made = ["id", "e\"f", "c\"d"];
    {
        let server = TestServer::start_file_backed(&dir.0).await.expect("server");
        let pool = server.connect_sqlx().await.expect("connect");
        pool.execute(sqlx::raw_sql(
            "CREATE TABLE keep (id BIGINT PRIMARY KEY, t TEXT); INSERT INTO keep VALUES (1, 'say \"\"hi\"\"');",
        ))
        .await
        .unwrap();
        for sql in [
            r#"CREATE TABLE "t"" x ""y" (id BIGINT PRIMARY KEY, v BIGINT)"#,
            r#"CREATE TABLE q (id BIGINT PRIMARY KEY, "a""b" TEXT)"#,
            r#"INSERT INTO "t"" x ""y" VALUES (1, 1)"#,
            r#"INSERT INTO q (id, "a""b") VALUES (1, 'one')"#,
            r#"UPDATE q SET "a""b" = 'two' WHERE "a""b" = 'one'"#,
        ] {
            sqlx::query(AssertSqlSafe(sql)).execute(&pool).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
        }
        // A name that is not there is not the one it begins with.
        for (sql, expected) in [
            (r#"INSERT INTO keep (id, "t""") VALUES (2, 'x')"#, "42703"),
            (r#"SELECT "t""" FROM keep"#, "42703"),
            (r#"UPDATE keep SET "t""" = 'x'"#, "42703"),
            (r#"DROP TABLE "keep""""#, "42P01"),
            (r#"DROP TABLE "t"" x""#, "42P01"),
            (r#"SELECT * FROM t"#, "42P01"),
        ] {
            let e = sqlx::query(AssertSqlSafe(sql)).execute(&pool).await.expect_err(sql);
            assert_eq!(code(&e), expected, "{sql}: {e}");
        }
        let row = sqlx::query(r#"SELECT id AS "c""d", "a""b" FROM q"#).fetch_one(&pool).await.unwrap();
        assert_eq!(row.columns().iter().map(|c| c.name()).collect::<Vec<_>>(), ["c\"d", "a\"b"]);
        assert_eq!((row.get::<i64, _>(0), row.get::<String, _>(1)), (1, "two".to_string()));
        for sql in [
            r#"ALTER TABLE keep ADD COLUMN "c""d" BIGINT"#,
            r#"ALTER TABLE keep RENAME COLUMN t TO "e""f""#,
            r#"ALTER TABLE keep ADD CONSTRAINT "k""1" UNIQUE ("e""f")"#,
            r#"CREATE INDEX "i""x" ON keep ("c""d")"#,
        ] {
            sqlx::query(AssertSqlSafe(sql)).execute(&pool).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
        }
        assert_eq!(relations(&pool).await, relations_made);
        assert_eq!(columns(&pool, "keep").await, columns_made);
        // A doubled quote in a string is a string's business.
        let t: String = sqlx::query_scalar(r#"SELECT "e""f" FROM "keep" WHERE 'a""b' = 'a""b'"#).fetch_one(&pool).await.unwrap();
        assert_eq!(t, r#"say ""hi"""#);
    }
    let server = TestServer::start_file_backed(&dir.0).await.expect("restart");
    let pool = server.connect_sqlx().await.expect("connect");
    assert_eq!(relations(&pool).await, relations_made);
    assert_eq!(columns(&pool, "keep").await, columns_made);
    let v: i64 = sqlx::query_scalar(r#"SELECT v FROM "t"" x ""y""#).fetch_one(&pool).await.unwrap();
    assert_eq!(v, 1);
    // The constraint is the one it was, and an error's fields have its name whole.
    let e = sqlx::query(r#"INSERT INTO keep VALUES (3, 'say ""hi""')"#).execute(&pool).await.expect_err("a duplicate");
    let e = e.as_database_error().expect("the server's");
    assert_eq!((e.code().as_deref(), e.constraint()), (Some("23505"), Some("k\"1")));
    for sql in [
        r#"ALTER TABLE keep DROP CONSTRAINT "k""1""#,
        r#"DROP INDEX "i""x""#,
        r#"DROP TABLE "t"" x ""y""#,
        r#"ALTER TABLE keep DROP COLUMN "e""f""#,
    ] {
        sqlx::query(AssertSqlSafe(sql)).execute(&pool).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    assert_eq!(relations(&pool).await, ["keep", "q"]);
    assert_eq!(columns(&pool, "keep").await, ["id", "c\"d"]);
}

/// A foreign key's and a check's names, to the client and to a PL/pgSQL
/// handler: cut at the quote, or as the engine stores them.
#[tokio::test(flavor = "multi_thread")]
async fn a_violation_tells_the_whole_names() {
    let server = TestServer::start().await.expect("server");
    let pool = server.connect_sqlx().await.expect("connect");
    for sql in [
        r#"CREATE TABLE "p""1" (id INT PRIMARY KEY)"#,
        r#"CREATE TABLE "c""d" (r INT CONSTRAINT "f""k" REFERENCES "p""1", k INT CONSTRAINT "ch-1" CHECK (k > 0))"#,
        "CREATE TABLE told (a TEXT, b TEXT)",
    ] {
        sqlx::query(AssertSqlSafe(sql)).execute(&pool).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let refused = async |sql: &'static str| {
        let e = sqlx::query(AssertSqlSafe(sql)).execute(&pool).await.expect_err(sql);
        let e = e.as_database_error().unwrap_or_else(|| panic!("{sql}: {e}"));
        (e.code().unwrap_or_default().into_owned(), e.constraint().map(str::to_string), e.table().map(str::to_string))
    };
    assert_eq!(
        refused(r#"INSERT INTO "c""d" VALUES (5, 1)"#).await,
        ("23503".to_string(), Some("f\"k".to_string()), Some("c\"d".to_string()))
    );
    let (sqlstate, constraint, _) = refused(r#"INSERT INTO "c""d" VALUES (NULL, -1)"#).await;
    assert_eq!((sqlstate.as_str(), constraint.as_deref()), ("23514", Some("ch-1")));
    for values in ["(5, 1)", "(NULL, -1)"] {
        let sql = format!(
            r#"DO $$ DECLARE a text; b text; BEGIN INSERT INTO "c""d" VALUES {values};
               EXCEPTION WHEN OTHERS THEN GET STACKED DIAGNOSTICS a = CONSTRAINT_NAME, b = MESSAGE_TEXT;
               INSERT INTO told VALUES (a, b); END $$"#
        );
        sqlx::query(AssertSqlSafe(sql)).execute(&pool).await.unwrap_or_else(|e| panic!("{values}: {e}"));
    }
    assert_eq!(
        names(&pool, "SELECT a || ': ' || b FROM told ORDER BY a DESC").await,
        [
            r#"f"k: insert or update on table "c"d" violates foreign key constraint "f"k""#,
            r#"ch-1: new row for relation "c"d" violates check constraint "ch-1""#,
        ]
    );
    // A value that reads as a stored name is told as it is, to the client and
    // to a handler.
    let e = sqlx::query("SELECT 'a_0x20_b'::int").execute(&pool).await.expect_err("not a number");
    assert_eq!(e.as_database_error().expect("the server's").message(), r#"invalid input syntax for type integer: "a_0x20_b""#);
    sqlx::query(
        "DO $$ BEGIN PERFORM 'a_0x20_b'::int; EXCEPTION WHEN OTHERS THEN INSERT INTO told VALUES ('value', SQLERRM); END $$",
    )
    .execute(&pool)
    .await
    .expect("handled");
    assert_eq!(
        names(&pool, "SELECT b FROM told WHERE a = 'value'").await,
        [r#"invalid input syntax for type integer: "a_0x20_b""#]
    );
}
