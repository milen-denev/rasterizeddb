//! Quoted names that hold punctuation (`"a]b"`, `"a.b"`, `"a""b"`): a column
//! of one in a condition was "unknown identifier '__null_a'", and a table or
//! an index of one was cut at the byte. Every answer here is PostgreSQL 18's.

use rasterizeddb_compat::TestServer;
use sqlx::{AssertSqlSafe, Column, Row, ValueRef};

const NAMES: &[&str] = &[
    "a]b", "a[b", "a.b", "a-b", "a b", "a\"b", "a'b", "a,b", "a(b", "a)b", "a/*b", "a--b", "a\\b", "a:b", "a;b", "a$b", "a+b",
    "a=b", "a%b", "a{b", "a?b", "a#b", "a@b", "a|b", "9ab", "ä-b", "\"", ".",
];

fn quoted(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// The rows of `sql` as text, columns by `|` and rows by a space.
async fn rows(pool: &sqlx::PgPool, sql: &str) -> String {
    let rows = sqlx::raw_sql(AssertSqlSafe(sql.to_string())).fetch_all(pool).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    let cell = |row: &sqlx::postgres::PgRow, i: usize| {
        let value = row.try_get_raw(i).expect("a column");
        if value.is_null() { String::new() } else { value.as_str().expect("text").to_string() }
    };
    rows.iter()
        .map(|r| (0..r.columns().len()).map(|i| cell(r, i)).collect::<Vec<_>>().join("|"))
        .collect::<Vec<_>>()
        .join(" ")
}

async fn refused(pool: &sqlx::PgPool, sql: &str) -> (String, String) {
    match sqlx::raw_sql(AssertSqlSafe(sql.to_string())).execute(pool).await {
        Err(sqlx::Error::Database(e)) => (e.code().unwrap_or_default().into_owned(), e.message().to_string()),
        other => panic!("{sql}: {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_name_with_punctuation_is_a_name() {
    let server = TestServer::start().await.expect("server");
    let pool = server.connect_sqlx().await.expect("connect");
    for name in NAMES {
        let (t, c, s) = (quoted(&format!("t {name}")), quoted(name), quoted(&format!("{name} s")));
        let run = |sql: String| {
            let pool = pool.clone();
            async move { rows(&pool, &sql).await }
        };
        run(format!("CREATE TABLE {t} (id serial PRIMARY KEY, {c} int, {s} text, z int)")).await;
        assert_eq!(
            run(format!("INSERT INTO {t} ({c}, {s}, z) VALUES (1,'x',1),(2,'y',2),(null,null,3),(2,'x',null) RETURNING {c}, {s}")).await,
            "1|x 2|y | 2|x",
            "{name}"
        );
        for (condition, ids) in [
            (format!("{c} = 2"), "2 4"),
            (format!("{c} <> 2"), "1"),
            (format!("NOT ({c} = 2)"), "1"),
            (format!("{c} IS NULL OR {c} = 1"), "1 3"),
            (format!("{c} IS NOT NULL AND {s} = 'x'"), "1 4"),
            (format!("{c} IN (1, 2) AND z >= 1"), "1 2"),
            (format!("{c} NOT IN (1)"), "2 4"),
            (format!("{c} = z"), "1 2"),
            (format!("coalesce({c}, 9) = 9"), "3"),
            (format!("{t}.{c} = 2"), "2 4"),
            (format!("{c} = (SELECT max({c}) FROM {t})"), "2 4"),
        ] {
            assert_eq!(run(format!("SELECT id FROM {t} WHERE {condition} ORDER BY id")).await, ids, "{name}: {condition}");
        }
        assert_eq!(run(format!("SELECT {c}, count(*), sum({c}) FROM {t} GROUP BY {c} ORDER BY {c}")).await, "1|1|1 2|2|4 |1|", "{name}");
        assert_eq!(run(format!("SELECT * FROM {t} ORDER BY {c} DESC NULLS LAST, id")).await, "2|2|y|2 4|2|x| 1|1|x|1 3|||3", "{name}");
        assert_eq!(
            run(format!("SELECT x.{c}, y.{c} FROM {t} x JOIN {t} y ON x.{c} = y.{c} AND x.id < y.id ORDER BY x.id")).await,
            "2|2",
            "{name}"
        );
        assert_eq!(run(format!("SELECT x.id FROM {t} x JOIN {t} y USING ({c}) ORDER BY 1")).await, "1 2 2 4 4", "{name}");

        // Indexes, constraints, writes.
        let (index, check, unique) =
            (quoted(&format!("ix {name}")), quoted(&format!("ck {name}")), quoted(&format!("uq {name}")));
        run(format!("CREATE INDEX {index} ON {t} ({c})")).await;
        assert_eq!(run(format!("SELECT id FROM {t} WHERE {c} = 2 ORDER BY id")).await, "2 4", "{name}: by its index");
        run(format!("ALTER TABLE {t} ADD CONSTRAINT {check} CHECK ({c} > 0)")).await;
        run(format!("ALTER TABLE {t} ADD CONSTRAINT {unique} UNIQUE ({c}, {s})")).await;
        assert_eq!(
            refused(&pool, &format!("INSERT INTO {t} ({c}) VALUES (-1)")).await,
            ("23514".to_string(), format!("new row for relation \"t {name}\" violates check constraint \"ck {name}\""))
        );
        assert_eq!(
            refused(&pool, &format!("INSERT INTO {t} ({c}, {s}) VALUES (1, 'x')")).await,
            ("23505".to_string(), format!("duplicate key value violates unique constraint \"uq {name}\""))
        );
        run(format!("ALTER TABLE {t} DROP CONSTRAINT {check}")).await;
        assert_eq!(run(format!("UPDATE {t} SET {c} = {c} + 10 WHERE {c} = 1 RETURNING id, {c}")).await, "1|11", "{name}");
        assert_eq!(run(format!("DELETE FROM {t} WHERE {c} = 11 RETURNING {c}")).await, "11", "{name}");
        run(format!("DROP INDEX {index}")).await;

        // What the server says of it.
        let described = sqlx::query(AssertSqlSafe(format!("SELECT {c}, {s} FROM {t} WHERE {c} > $1"))).bind(1).fetch_all(&pool).await.unwrap();
        let shown: Vec<&str> = described[0].columns().iter().map(|c| c.name()).collect();
        assert_eq!(shown, [name.to_string(), format!("{name} s")]);
        let literal = |text: &str| format!("'{}'", text.replace('\'', "''"));
        assert_eq!(
            run(format!(
                "SELECT column_name FROM information_schema.columns WHERE table_name = {} ORDER BY ordinal_position",
                literal(&format!("t {name}"))
            ))
            .await,
            format!("id {name} {name} s z"),
        );
        assert_eq!(run(format!("SELECT {}::regclass::oid = (SELECT oid FROM pg_class WHERE relname = {})", literal(&t), literal(&format!("t {name}")))).await, "t");

        // Renamed, and dropped.
        run(format!("ALTER TABLE {t} RENAME COLUMN {c} TO plain")).await;
        run(format!("ALTER TABLE {t} RENAME COLUMN plain TO {c}")).await;
        assert_eq!(run(format!("SELECT count(*) FROM {t} WHERE {c} = 2")).await, "2", "{name}");
        run(format!("ALTER TABLE {t} DROP COLUMN {c}")).await;
        run(format!("DROP TABLE {t}")).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn other_objects_take_such_names() {
    let server = TestServer::start().await.expect("server");
    // One connection: `currval` is what its own session was given last.
    let pool = sqlx::postgres::PgPoolOptions::new().max_connections(1).connect(&server.url()).await.expect("connect");
    for sql in [
        r#"CREATE TABLE kt (a int, b int)"#,
        r#"INSERT INTO kt VALUES (1, 2)"#,
        r#"CREATE VIEW "v-1" AS SELECT a AS "a-1" FROM kt"#,
        r#"CREATE FUNCTION "f-x"(int) RETURNS int LANGUAGE sql AS $$ SELECT $1 + 1 $$"#,
        r#"CREATE TYPE "ty-e" AS ENUM ('a', 'b')"#,
        r#"CREATE TABLE kt2 (x "ty-e", "y-z" "ty-e" NOT NULL)"#,
        r#"INSERT INTO kt2 VALUES ('a', 'b')"#,
        r#"CREATE SEQUENCE "s-1""#,
        r#"CREATE TABLE "s.t" ("i.d" serial, v int)"#,
        r#"INSERT INTO "s.t" (v) VALUES (1), (2)"#,
    ] {
        rows(&pool, sql).await;
    }
    rows(&pool, r#"CREATE TABLE t9 ("9ab" serial UNIQUE, "x-y" int UNIQUE)"#).await;
    rows(&pool, r#"CREATE INDEX ON t9 ("9ab")"#).await;
    for (sql, expected) in [
        // A key of a document is the name as it was written.
        (r#"SELECT * FROM jsonb_to_recordset('[{"a-b":1,"c d":2}]') AS x("a-b" int, "c d" int)"#, "1|2"),
        (r#"SELECT * FROM json_table('[{"a-b":5}]', '$[*]' COLUMNS ("a-b" int)) t"#, "5"),
        // The names made of a column's.
        ("SELECT indexname FROM pg_indexes WHERE tablename = 't9' ORDER BY 1", "t9_9ab_idx t9_9ab_key t9_x-y_key"),
        ("SELECT pg_get_serial_sequence('t9', '9ab')", "public.t9_9ab_seq"),
        (r#"SELECT "a-1" FROM "v-1" WHERE "a-1" = 1"#, "1"),
        (r#"SELECT "f-x"(3)"#, "4"),
        (r#"SELECT "y-z" FROM kt2 WHERE "y-z" = 'b'"#, "b"),
        (r#"SELECT nextval('"s-1"')"#, "1"),
        (r#"SELECT nextval('s-1')"#, "2"),
        (r#"SELECT currval('public."s-1"'::regclass)"#, "2"),
        (r#"SELECT max("i.d") FROM "s.t""#, "2"),
        (r#"SELECT pg_get_serial_sequence('"s.t"', 'i.d')"#, r#"public."s.t_i.d_seq""#),
        (r#"SELECT nextval('"s.t_i.d_seq"')"#, "3"),
    ] {
        assert_eq!(rows(&pool, sql).await, expected, "{sql}");
    }
    rows(&pool, "DROP INDEX t9_9ab_idx").await;
    // A digit's stand-in within a name is no other spelling of it.
    rows(&pool, "CREATE TABLE sd1 (a int)").await;
    assert_eq!(refused(&pool, "SELECT * FROM sd_0x31_").await.0, "42P01");
    // A dollar is part of a bare name.
    rows(&pool, "CREATE TABLE d$t (a$b int, c int)").await;
    rows(&pool, "INSERT INTO d$t VALUES (1, null), (null, 2)").await;
    assert_eq!(rows(&pool, r#"SELECT "a$b" FROM d$t WHERE a$b = 1"#).await, "1");
    // Letters outside ASCII, in a join and renamed to.
    rows(&pool, r#"CREATE TABLE nä (id int, "größe" int)"#).await;
    rows(&pool, "INSERT INTO nä VALUES (1, 2)").await;
    assert_eq!(rows(&pool, r#"SELECT a.id FROM nä a JOIN nä b ON a."größe" = b."größe" WHERE a.größe > 1"#).await, "1");
    rows(&pool, "ALTER TABLE nä RENAME COLUMN id TO idé").await;
    assert_eq!(rows(&pool, "SELECT idé FROM nä WHERE idé = 1").await, "1");
}
