//! Functions and procedures: the settings they run under, the bodies that
//! are run, the names in them, and what PL/pgSQL has beside. Every answer is
//! PostgreSQL 18's.

use super::feature_round_tests::{db, q};
use super::owner_tests::session;

/// Runs each statement in turn, in one session, and says every one whose
/// rows (cells with commas between, or `!` and the code) are not PostgreSQL's.
async fn agree(cases: &[(&str, &[&str])]) {
    let db = db().await;
    let mut s = session(&db);
    let mut wrong = Vec::new();
    for (sql, expected) in cases {
        let given = match q(&db, &mut s, sql).await {
            Ok(rows) => rows
                .iter()
                .map(|r| r.iter().map(|c| c.clone().unwrap_or_else(|| "NULL".into())).collect::<Vec<_>>().join(","))
                .collect::<Vec<_>>()
                .join("\n"),
            Err(e) => format!("!{}", e.split('\0').find_map(|f| f.strip_prefix('C')).unwrap_or(&e)),
        };
        if given != expected.join("\n") {
            wrong.push(format!("{sql}\n  PostgreSQL {expected:?}\n  here       {given:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}


/// A setting of the function is the body's alone, on errors too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_setting_holds_for_the_call() {
    agree(&[
        ("create table t (id int primary key, v text)", &[]),
        ("insert into t values (1, 'a'), (2, 'b')", &[]),
        ("create function z() returns text language sql set timezone = 'America/New_York' as $$ select (timestamptz '2020-01-01 00:00:00+00')::text $$", &[]),
        ("set timezone = 'UTC'", &[]),
        ("select z(), current_setting('timezone')", &["2019-12-31 19:00:00-05,UTC"]),
        ("select (timestamptz '2020-01-01 00:00:00+00')::text", &["2020-01-01 00:00:00+00"]),
        ("create function zp(at timestamptz) returns text language plpgsql set timezone to 'Asia/Tokyo' as $$ begin return at::text; end $$", &[]),
        ("select zp('2020-01-01 00:00:00+00')", &["2020-01-01 09:00:00+09"]),
        ("create function c(d int) returns text language plpgsql set my.x = 'inside' as $$ declare a int; begin a := 1 / d; return current_setting('my.x') || a; end $$", &[]),
        ("set my.x = 'outside'", &[]),
        ("select c(1), current_setting('my.x')", &["inside1,outside"]),
        ("select c(0)", &["!22012"]),
        ("select current_setting('my.x')", &["outside"]),
        ("begin", &[]),
        ("select c(1)", &["inside1"]),
        ("select current_setting('my.x')", &["outside"]),
        ("set local my.x = 'block'", &[]),
        ("select c(1), current_setting('my.x')", &["inside1,block"]),
        ("commit", &[]),
        ("select current_setting('my.x')", &["outside"]),
        ("create function kept() returns text language plpgsql set my.x = 'inside' as $$ begin perform set_config('my.x', 'by the body', false); perform set_config('my.y', 'other', false); return current_setting('my.x'); end $$", &[]),
        ("select kept()", &["by the body"]),
        ("select current_setting('my.x'), current_setting('my.y')", &["by the body,other"]),
        ("create procedure p() language plpgsql set my.x = 'p' as $$ begin insert into t values (3, current_setting('my.x')); end $$", &[]),
        ("call p()", &[]),
        ("create procedure ps() language sql set my.x = 'ps' as $$ insert into t values (4, current_setting('my.x')) $$", &[]),
        ("call ps()", &[]),
        ("select v, current_setting('my.x') from t where id > 2 order by id", &["p,by the body", "ps,by the body"]),
        ("create procedure pc() language plpgsql set my.x = 'p' as $$ begin commit; end $$", &[]),
        ("call pc()", &["!2D000"]),
        ("create function tr() returns trigger language plpgsql set my.x = 'trigger' as $$ begin new.v := current_setting('my.x'); return new; end $$", &[]),
        ("create trigger t_v before insert on t for each row execute function tr()", &[]),
        ("insert into t values (5, 'e')", &[]),
        ("select v, current_setting('my.x') from t where id = 5", &["trigger,by the body"]),
    ])
    .await;
}

/// The settings are listed, changed one at a time and written in the definition.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn settings_are_kept_and_changed() {
    agree(&[
        ("create function f(a int) returns int language sql set search_path = public, pg_temp set \"TimeZone\" to 'UTC' set my.x = 'it''s' as 'select a'", &[]),
        ("select proconfig from pg_proc where proname = 'f'", &["{\"search_path=public, pg_temp\",TimeZone=UTC,my.x=it's}"]),
        ("select pg_get_functiondef('f'::regproc)", &["CREATE OR REPLACE FUNCTION public.f(a integer)", " RETURNS integer", " LANGUAGE sql", " SET search_path TO 'public', 'pg_temp'", " SET \"TimeZone\" TO 'UTC'", " SET \"my.x\" TO 'it''s'", "AS $function$select a$function$", ""]),
        ("alter function f(int) set search_path to '', \"Foo\"", &[]),
        ("alter function f(int) reset timezone", &[]),
        ("alter function f(int) set work_mem = '1MB' set statement_timeout to 5000", &[]),
        ("select proconfig from pg_proc where proname = 'f'", &["{\"search_path=\\\"\\\", \\\"Foo\\\"\",my.x=it's,work_mem=1MB,statement_timeout=5000}"]),
        ("alter function f(int) set my.x to default", &[]),
        ("set my.y = 'now'", &[]),
        ("alter function f(int) set my.y from current", &[]),
        ("select proconfig from pg_proc where proname = 'f'", &["{\"search_path=\\\"\\\", \\\"Foo\\\"\",work_mem=1MB,statement_timeout=5000,my.y=now}"]),
        ("alter function f(int) reset all", &[]),
        ("select proconfig is null from pg_proc where proname = 'f'", &["t"]),
        ("alter function f(int) strict stable security definer set my.x = 'a'", &[]),
        ("select proisstrict, provolatile, prosecdef, proconfig from pg_proc where proname = 'f'", &["t,s,t,{my.x=a}"]),
        ("alter routine f called on null input volatile external security invoker cost 5", &[]),
        ("select proisstrict, provolatile, prosecdef from pg_proc where proname = 'f'", &["f,v,f"]),
        ("create or replace function f(a int) returns int language sql as 'select a'", &[]),
        ("select proconfig is null from pg_proc where proname = 'f'", &["t"]),
        ("create function g() returns int language sql set nosuch = 1 as 'select 1'", &["!42704"]),
        ("create function g() returns int language sql set timezone = 'Mars/x' as 'select 1'", &["!22023"]),
        ("create function g() returns int language sql set work_mem as 'select 1'", &["!42601"]),
        ("alter function f(int) set server_version = '1'", &["!55P02"]),
        ("alter function f(int) stable volatile", &["!42601"]),
        ("alter function f(int) rows 5", &["!22023"]),
        ("alter function nosuch() stable", &["!42883"]),
        ("alter function f(int)", &["!42601"]),
        ("create procedure p() language sql as 'select 1'", &[]),
        ("alter procedure p() strict", &["!42P13"]),
        ("alter procedure p() set my.x = 'q'", &[]),
        ("select proconfig from pg_proc where proname = 'p'", &["{my.x=q}"]),
    ])
    .await;
}

/// A function whose search_path names pg_temp last does not read the caller's temporary relations.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_path_that_names_pg_temp_last_reads_the_permanent() {
    agree(&[
        ("create table acc (n int)", &[]),
        ("insert into acc values (1)", &[]),
        ("create function s() returns bigint language sql security definer set search_path = public, pg_temp as 'select sum(n) from acc'", &[]),
        ("create function o() returns bigint language plpgsql security definer set search_path = public, pg_temp as 'begin return (select sum(n) from acc); end'", &[]),
        ("create function m() returns bigint language plpgsql security definer set search_path = public, pg_temp as 'declare r bigint; begin select sum(n) into r from acc; return r; end'", &[]),
        ("create function plain() returns bigint language sql as 'select sum(n) from acc'", &[]),
        ("create temp table acc (n int)", &[]),
        ("insert into acc values (100)", &[]),
        ("select s(), o(), m(), plain()", &["1,1,1,100"]),
        ("drop table acc", &[]),
        ("create temp view acc as select 1000 as n", &[]),
        ("select s(), o(), m(), plain()", &["1,1,1,1000"]),
        ("alter function plain() set search_path = public, pg_temp", &[]),
        ("select plain()", &["1"]),
        ("alter function plain() set search_path = public", &[]),
        ("select plain()", &["1000"]),
        ("select n from acc", &["1000"]),
        ("create temp table only_here (n int)", &[]),
        ("insert into only_here values (7)", &[]),
        ("create function reads_it() returns int language plpgsql set search_path = public, pg_temp as 'declare r int; begin select n into r from only_here; return r; end'", &[]),
        ("select reads_it()", &["7"]),
    ])
    .await;
}

/// A body that writes, changes the schema or has several statements is run.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_sql_body_is_more_than_one_query() {
    agree(&[
        ("create table t (id int, v int)", &[]),
        ("create function w(id int, v int) returns int language sql as $$ insert into t (id, v) values (id, v) returning v $$", &[]),
        ("select w(1, 10)", &["10"]),
        ("select * from w(2, 20)", &["20"]),
        ("create function many(n int) returns bigint language sql as $$ insert into t values (n, n); update t set v = v + 1 where id = n; select sum(v) from t $$", &[]),
        ("select many(3)", &["34"]),
        ("create function made() returns void language sql as $$ create table made_t (made_t int) $$", &[]),
        ("select made() is null", &["t"]),
        ("insert into made_t values (1) returning made_t", &["1"]),
        ("create function dropped() returns void language sql as 'drop table made_t'", &[]),
        ("select dropped() is null", &["t"]),
        ("select * from made_t", &["!42P01"]),
        ("create function rows_of() returns setof t language sql as $$ delete from t where t.id < 3 returning * $$", &[]),
        ("select * from rows_of() order by id", &["1,10", "2,20"]),
        ("select * from t", &["3,4"]),
        ("create function nothing() returns int language sql as 'insert into t values (9, 9)'", &["!42P13"]),
        ("create function calls_one() returns bigint language sql as 'select many(4) + 1'", &[]),
        ("select calls_one()", &["10"]),
        ("create function fails() returns int language sql as 'insert into t values (50, 50); select 1 / 0'", &[]),
        ("select fails()", &["!22012"]),
        ("select count(*) from t where id = 50", &["0"]),
    ])
    .await;
}

/// A strict function answers NULL, or no row, for a NULL argument.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_strict_function_is_not_asked_for_null() {
    agree(&[
        ("create table t (id int, v int)", &[]),
        ("insert into t values (1, 2), (2, null), (3, 1)", &[]),
        ("create function one(a int) returns int language sql strict as 'select 1'", &[]),
        ("select one(null), one(5), one(null::int)", &["NULL,1,NULL"]),
        ("select id, one(v) from t order by id", &["1,1", "2,NULL", "3,1"]),
        ("select id from t where one(v) is null", &["2"]),
        ("create function q(a int) returns bigint language sql returns null on null input as 'select count(*) from t where id = a'", &[]),
        ("select id, q(v) from t order by id", &["1,1", "2,NULL", "3,1"]),
        ("create function s(a int) returns setof int language sql strict as 'select 1 union all select 2'", &[]),
        ("select * from s(null)", &[]),
        ("select * from s(1) order by 1", &["1", "2"]),
        ("select t.id, x from t, s(t.v) as x order by 1, 2", &["1,1", "1,2", "3,1", "3,2"]),
        ("create function loose(a int) returns int language sql as 'select 1'", &[]),
        ("select loose(null)", &["1"]),
        ("alter function loose(int) strict", &[]),
        ("select loose(null)", &["NULL"]),
    ])
    .await;
}

/// A parameter with a column's name is told from it, and may be written with the function's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_name_in_an_sql_body_is_the_columns_first() {
    agree(&[
        ("create table t (id int, v int)", &[]),
        ("insert into t values (1, 10), (2, 20)", &[]),
        ("create function a(id int) returns bigint language sql as 'select count(*) from t where id = id'", &[]),
        ("select a(1)", &["2"]),
        ("create function b(id int) returns bigint language sql as 'select count(*) from t where t.id = b.id'", &[]),
        ("select b(1), b(7)", &["1,0"]),
        ("create function c(v int) returns int language sql as 'select v from t order by id limit 1'", &[]),
        ("select c(7)", &["10"]),
        ("create function d(v int) returns int language sql as 'select v + (select min(id) from t)'", &[]),
        ("select d(7)", &["8"]),
        ("create function e(id int, v int) returns int language sql as 'update t set v = e.v where t.id = e.id returning t.v'", &[]),
        ("select e(2, 5)", &["5"]),
        ("select * from t order by id", &["1,10", "2,5"]),
    ])
    .await;
}

/// A body holds escape strings and dollar-quoted ones.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_string_of_a_body_is_any_of_postgresqls() {
    agree(&[
        ("create function a() returns text language sql as $b$ select $q$it's$q$ || E'\\t|' $b$", &[]),
        ("select a()", &["it's	|"]),
        ("create function b() returns int language plpgsql as $b$ declare r int; begin execute $q$ select 'a;b' || ' BEGIN' = 'a;b BEGIN' $q$; execute format($f$ select %s + 1 $f$, 2) into r; return r; end $b$", &[]),
        ("select b()", &["3"]),
        ("create function c() returns text language plpgsql as $b$ begin return E'it\\'s\\n;'; end $b$", &[]),
        ("select length(c())", &["6"]),
    ])
    .await;
}
