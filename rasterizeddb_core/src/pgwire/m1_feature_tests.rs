//! Statements of applications that a first run on a live server answered
//! otherwise than PostgreSQL 18, whose answers these are.

use super::feature_round_tests::{db, q};
use super::k1_function_tests::agree;
use super::owner_tests::session;
use super::r14_undo_tests::notices;

/// A generated column is computed from the values the row holds, in their
/// columns' types: a 7 of a NUMERIC column is not an integer, and what
/// `nextval` gave is the number stored.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_generated_column_is_made_of_the_value_stored() {
    agree(&[
        ("create table y1(id int, n numeric, m numeric(8,2), f float8, b bigint, g numeric generated always as (n / 2) stored, h numeric generated always as (m * 2) stored, k float8 generated always as (f / 2) stored, l bigint generated always as (b * 1000000) stored)", &[]),
        ("insert into y1(id, n, m, f, b) values (1, 7, 7, 7, 300000), (2, '7.25', '7.25', '7.25', '300000'), (3, null, null, null, null)", &[]),
        ("select id, trim_scale(g), h, k, l from y1 order by id", &["1,3.5,14.00,3.5,300000000000", "2,3.625,14.50,3.625,300000000000", "3,NULL,NULL,NULL,NULL"]),
        ("update y1 set n = 9, f = 9, m = 1.005, b = 400000 where id = 1", &[]),
        ("update y1 set n = '9.5', f = '9.5', m = '9.5', b = '400000' where id = 2", &[]),
        ("update y1 set n = coalesce(n, 3), f = 3 where id = 3", &[]),
        ("select id, trim_scale(g), h, k, l from y1 order by id", &["1,4.5,2.02,4.5,400000000000", "2,4.75,19.00,4.75,400000000000", "3,1.5,NULL,1.5,NULL"]),
        ("create table y2(n numeric(50, 2), g numeric generated always as (n * 2) stored)", &[]),
        ("insert into y2(n) values (123456789012345678901234567890123456789012.55)", &[]),
        ("update y2 set n = 123456789012345678901234567890123456789012.65", &[]),
        ("select g = n * 2 from y2", &["t"]),
        ("insert into y1(id, n) values (4, 'abc')", &["!22P02"]),
        ("create sequence sq", &[]),
        ("create table y3(id int, q int, r numeric, u uuid, g int generated always as (q + 1) stored, h numeric generated always as (r * 2) stored, i text generated always as (left(u::text, 8)) stored)", &[]),
        ("insert into y3(id, q, r, u) values (1, nextval('sq'), random(), gen_random_uuid())", &[]),
        ("insert into y3(q) values (nextval('sq'))", &[]),
        ("insert into y3(id, q, r, u) select g, nextval('sq'), random(), gen_random_uuid() from generate_series(2, 4) g", &[]),
        ("select id, q, g, h = r * 2, i = left(u::text, 8) from y3 order by q", &["1,1,2,t,t", "NULL,2,3,NULL,NULL", "2,3,4,t,t", "3,4,5,t,t", "4,5,6,t,t"]),
        ("update y3 set q = nextval('sq'), r = random(), u = gen_random_uuid() where id is not null", &[]),
        ("select count(*), sum(q), sum(g), bool_and(h = r * 2), bool_and(i = left(u::text, 8)) from y3 where id is not null", &["4,30,34,t,t"]),
        ("update y3 set r = null, q = nextval('sq') + q where id = 1 returning g - q, h is null", &["1,t"]),
        ("insert into y3(id, q) values (9, nextval('sq')) on conflict do nothing returning g - q", &["1"]),
    ])
    .await;
}

/// What each run of a function raises reaches the client, whether it is run
/// for a row, for a value or before the statement, and once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_a_function_raises_is_told_for_each_run() {
    let db = db().await;
    let mut s = session(&db);
    for sql in [
        "create table t (id int)",
        "insert into t values (1), (2)",
        "create table lg (a int)",
        "create function says(i int) returns int language plpgsql as $$ begin raise notice 's%', i; return i; end $$",
        "create function writes(i int) returns int language plpgsql as $$ begin raise notice 'w%', i; insert into lg values (i); return i; end $$",
        "create function gives(i int) returns setof int language plpgsql as $$ begin raise notice 'g%', i; return next i; end $$",
    ] {
        q(&db, &mut s, sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    for (sql, told) in [
        ("select says(1), says(2)", ["s1", "s2"]),
        ("select says(1) + says(2)", ["s1", "s2"]),
        ("select says(id) from t", ["s1", "s2"]),
        ("select id from t where says(id) > 0", ["s1", "s2"]),
        ("select writes(1), writes(2)", ["w1", "w2"]),
        ("select id, writes(id) from t order by id", ["w1", "w2"]),
        ("select t.id, g from t, gives(t.id) g", ["g1", "g2"]),
    ] {
        let mut got = notices(&db, &mut s, sql).await;
        got.sort();
        assert_eq!(got.len(), told.len(), "{sql}: {got:?}");
        assert!(got.iter().zip(told).all(|(got, told)| got.ends_with(told)), "{sql}: {got:?}");
    }
}

/// An error tells the line of the body as it was written, the first after
/// `$$` counted, and the catalogue has the body with it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_body_is_kept_as_it_is_written() {
    let db = db().await;
    let mut s = session(&db);
    let body = "\n\nbegin\n  raise exception 'x';\nend\n";
    q(&db, &mut s, &format!("create function f() returns int language plpgsql strict stable as $${body}$$")).await.unwrap();
    q(&db, &mut s, &format!("create procedure p(inout a int) language plpgsql as $${body}$$")).await.unwrap();
    for sql in ["select f()", "call p(1)"] {
        let error = q(&db, &mut s, sql).await.unwrap_err();
        assert!(error.contains(" line 4 at RAISE"), "{sql}: {error}");
    }
    let sql = "select prosrc, proisstrict, provolatile from pg_proc where proname in ('f', 'p') order by proname";
    let rows = q(&db, &mut s, sql).await.unwrap();
    let of = |strict: &str, volatile: &str| vec![Some(body.to_string()), Some(strict.to_string()), Some(volatile.to_string())];
    assert_eq!(rows, [of("t", "s"), of("f", "v")]);
}
