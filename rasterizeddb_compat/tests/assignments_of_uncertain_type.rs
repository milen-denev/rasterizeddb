//! Assignments whose type the check of `rql::assignment` cannot be certain
//! of, and once refused as another's (42804): an expression whose last
//! operand is cast, a bound value inside a `CASE` or a subquery, functions
//! that answer their argument's type. 1.2.8 and PostgreSQL 18 run them all.

use chrono::NaiveDate;
use rasterizeddb_compat::TestServer;
use tokio_postgres::types::{ToSql, Type};
use tokio_postgres::{Client, SimpleQueryMessage};

async fn connected() -> (TestServer, Client) {
    let server = TestServer::start().await.expect("server");
    let (client, conn) = tokio_postgres::connect(&server.url(), tokio_postgres::NoTls).await.expect("connect");
    tokio::spawn(conn);
    (server, client)
}

async fn run(c: &Client, sql: &str) {
    c.simple_query(sql).await.unwrap_or_else(|e| panic!("{sql}: {:?}", e.as_db_error()));
}

async fn one(c: &Client, sql: &str) -> String {
    let all = c.simple_query(sql).await.unwrap_or_else(|e| panic!("{sql}: {:?}", e.as_db_error()));
    all.into_iter()
        .filter_map(|m| match m {
            SimpleQueryMessage::Row(r) => {
                Some((0..r.len()).map(|i| r.get(i).unwrap_or("-").to_string()).collect::<Vec<_>>().join("|"))
            }
            _ => None,
        })
        .collect::<Vec<_>>()
        .join(" ")
}

const SCHEMA: &str = "CREATE TABLE a (id int PRIMARY KEY, x date, y date, u uuid, s text, j jsonb, days int, ok boolean, due date, period interval,
         ts timestamptz, r daterange, ir int4range, b bytea, h bytea, n int);
     INSERT INTO a (id, x, y, u, s, j, r, ir, b) VALUES
         (1, '2026-03-04', '2026-03-01', '01a29cb2-2774-7d82-bb9a-6c64601f34fe', 'x', '{\"k\": {\"z\": 1}}', '[2026-01-01,2026-02-01)', '[3,9)', '\\x20010220')";

/// `(assignment's column, its value, what is stored)`: each as an `UPDATE`
/// and as an `INSERT … SELECT`.
#[tokio::test(flavor = "multi_thread")]
async fn a_cast_of_the_last_operand_is_not_the_values_type() {
    let (_server, c) = connected().await;
    run(&c, SCHEMA).await;
    let mut wrong = Vec::new();
    for (n, (column, value, stored)) in [
        ("days", "x - y::date", "3"),
        ("days", "x - date '2026-03-01'", "3"),
        ("ok", "s = 'x'::text", "t"),
        ("ok", "(s = 'x'::text) AND id > 0::int", "t"),
        ("ok", "s LIKE 'x'::text", "t"),
        ("due", "x + 1::int", "2026-03-05"),
        ("j", "j -> 'k'::text", "{\"z\": 1}"),
        ("period", "'1 day'::interval * 2::int", "2 days"),
        ("due", "lower(r)", "2026-01-01"),
        ("n", "upper(ir)", "9"),
        ("h", "substr(b, 1, 2)", "\\x2001"),
        ("h", "btrim(b, '\\x20'::bytea)", "\\x0102"),
        ("j", "'{\"a\": 1}'::jsonb || '{\"b\": 2}'::jsonb", "{\"a\": 1, \"b\": 2}"),
    ]
    .into_iter()
    .enumerate()
    {
        let id = n + 10;
        run(&c, "BEGIN").await;
        for sql in [
            format!("UPDATE a SET {column} = {value} WHERE id = 1"),
            format!("INSERT INTO a (id, {column}) SELECT id + {id}, {value} FROM a WHERE id = 1"),
        ] {
            // (The INSERT reads the row the UPDATE left; so each alone.)
            run(&c, "SAVEPOINT s").await;
            match c.simple_query(&sql).await {
                Err(e) => wrong.push(format!("{sql}: {:?}", e.as_db_error().map(|d| d.message().to_string()))),
                Ok(_) => {
                    let at = if sql.starts_with("UPDATE") { 1 } else { id + 1 };
                    let got = one(&c, &format!("SELECT {column} FROM a WHERE id = {at}")).await;
                    if got != stored {
                        wrong.push(format!("{sql}: stored {got}, not {stored}"));
                    }
                }
            }
            run(&c, "ROLLBACK TO SAVEPOINT s").await;
        }
        run(&c, "ROLLBACK").await;
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
}

/// A bound value is in the statement as a constant when it runs, its type is
/// not: with a cast beside it, and with a type the client declared.
#[tokio::test(flavor = "multi_thread")]
async fn a_bound_value_in_a_case_or_a_subquery_has_its_own_type() {
    let (_server, c) = connected().await;
    run(&c, SCHEMA).await;
    run(&c, "INSERT INTO a (id) VALUES (2)").await;
    let (d1, d2) = (NaiveDate::from_ymd_opt(2026, 1, 1).unwrap(), NaiveDate::from_ymd_opt(2026, 1, 2).unwrap());
    let u = uuid::Uuid::from_u128(7);
    let j = serde_json::json!({"a": 1});
    let ts = chrono::DateTime::from_timestamp(1_767_225_600, 0).unwrap();
    let bytes: &[u8] = &[1, 2];
    let none: Option<i32> = None;
    let cases: Vec<(&str, Vec<(&(dyn ToSql + Sync), Type)>, &str, &str)> = vec![
        // The usual update of many rows at once.
        (
            "UPDATE a SET due = CASE id WHEN $1 THEN $2::date WHEN $3 THEN $4::date END WHERE id IN ($1, $3)",
            vec![(&1i32, Type::INT4), (&d1, Type::DATE), (&2i32, Type::INT4), (&d2, Type::DATE)],
            "SELECT due FROM a WHERE id < 3 ORDER BY id",
            "2026-01-01 2026-01-02",
        ),
        ("UPDATE a SET due = CASE WHEN id = 1 THEN $1 END", vec![(&d1, Type::DATE)], "SELECT due FROM a WHERE id = 1", "2026-01-01"),
        ("UPDATE a SET u = CASE WHEN id = 1 THEN $1 ELSE NULL END", vec![(&u, Type::UUID)], "SELECT u = '00000000-0000-0000-0000-000000000007' FROM a WHERE id = 1", "t"),
        ("UPDATE a SET j = (SELECT $1::jsonb) WHERE id = 1", vec![(&j, Type::JSONB)], "SELECT j FROM a WHERE id = 1", "{\"a\": 1}"),
        ("UPDATE a SET ok = CASE WHEN id = 1 THEN $1 END", vec![(&true, Type::BOOL)], "SELECT ok FROM a WHERE id = 1", "t"),
        ("UPDATE a SET h = CASE WHEN id = 1 THEN $1 END", vec![(&bytes, Type::BYTEA)], "SELECT h FROM a WHERE id = 1", "\\x0102"),
        ("UPDATE a SET n = CASE WHEN id = 1 THEN $1 END", vec![(&none, Type::INT4)], "SELECT n FROM a WHERE id = 1", "-"),
        (
            "INSERT INTO a (id, ts) SELECT id + 20, CASE WHEN id = 1 THEN $1::timestamptz END FROM a WHERE id = 1",
            vec![(&ts, Type::TIMESTAMPTZ)],
            "SELECT ts = '2026-01-01 00:00:00+00' FROM a WHERE id = 21",
            "t",
        ),
        (
            "INSERT INTO a (id, ok) SELECT id + 30, CASE WHEN id = 1 THEN $1 END FROM a WHERE id = 1",
            vec![(&true, Type::BOOL)],
            "SELECT ok FROM a WHERE id = 31",
            "t",
        ),
        ("INSERT INTO a (id, due) SELECT DISTINCT 40, $1::date", vec![(&d1, Type::DATE)], "SELECT due FROM a WHERE id = 40", "2026-01-01"),
    ];
    let mut wrong = Vec::new();
    for (sql, params, read, want) in &cases {
        if let Err(e) = c.query_typed(sql, params).await {
            wrong.push(format!("{sql}: {:?}", e.as_db_error().map(|d| d.message().to_string())));
            continue;
        }
        let got = one(&c, read).await;
        if got != *want {
            wrong.push(format!("{sql}: stored {got}, not {want}"));
        }
    }
    // The same through SQL's own PREPARE, and a PL/pgSQL variable.
    run(&c, "PREPARE p(date) AS UPDATE a SET due = CASE WHEN id = 1 THEN $1 END; EXECUTE p('2026-05-06')").await;
    assert_eq!(one(&c, "SELECT due FROM a WHERE id = 1").await, "2026-05-06");
    run(&c, "DO $$ DECLARE d date := '2026-07-08'; BEGIN UPDATE a SET due = CASE WHEN id = 1 THEN d END; END $$").await;
    assert_eq!(one(&c, "SELECT due FROM a WHERE id = 1").await, "2026-07-08");
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    // What is certain is still refused.
    let e = c.simple_query("UPDATE a SET n = CASE WHEN id = 1 THEN s ELSE 'y' END").await.expect_err("text into integer");
    assert_eq!(e.code().map(|c| c.code()), Some("42804"));
}
