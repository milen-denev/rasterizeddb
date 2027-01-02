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
        ("create function sw(a int) returns setof int language sql strict as 'with w as (select 3 as n) select n + 1 from w'", &[]),
        ("select * from sw(1)", &["4"]),
        ("select sw from sw(1)", &["4"]),
        ("create function sp(a int) returns setof int language sql strict as '(select 1) union all (select 2)'", &[]),
        ("select sp from sp(1) order by sp", &["1", "2"]),
        ("select t.id, x from t, sw(t.id) as x order by 1", &["1,4", "2,4", "3,4"]),
        ("create function sv() returns setof int language sql as '(values (1), (2))'", &[]),
        ("select sv + 1 from sv() order by 1", &["2", "3"]),
        ("create function loose(a int) returns int language sql as 'select 1'", &[]),
        ("select loose(null)", &["1"]),
        ("alter function loose(int) strict", &[]),
        ("select loose(null)", &["NULL"]),
    ])
    .await;
}

/// A function that another one calls sees what it wrote itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_called_function_reads_its_own_writes() {
    agree(&[
        ("create table t (id int primary key, v int)", &[]),
        ("insert into t values (1, 1)", &[]),
        ("create function adds() returns bigint language plpgsql as $$ begin update t set v = v + 1; return (select sum(v) from t); end $$", &[]),
        ("create function returns_it() returns bigint language plpgsql as $$ begin return adds(); end $$", &[]),
        ("create function selects_it() returns bigint language plpgsql as $$ declare x bigint; begin select adds() into x; return x; end $$", &[]),
        ("create function performs_it() returns bigint language plpgsql as $$ declare x bigint; begin perform adds(); select sum(v) into x from t; return x; end $$", &[]),
        ("select returns_it()", &["2"]),
        ("select selects_it()", &["3"]),
        ("select performs_it()", &["4"]),
        ("begin", &[]),
        ("select returns_it()", &["5"]),
        ("select selects_it()", &["6"]),
        ("commit", &[]),
        ("select v from t", &["6"]),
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

/// DECLARE c CURSOR, OPEN, FETCH, MOVE, CLOSE and FOR over one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cursor_of_a_body_is_opened_read_and_closed() {
    agree(&[
        ("create table t (id int, v text)", &[]),
        ("insert into t values (1,'a'),(2,'b'),(3,'c'),(4,'d')", &[]),
        ("create function f1() returns text language plpgsql as $$ declare c cursor for select id, v from t order by id; r record; o text := ''; begin open c; loop fetch c into r; exit when not found; o := o || r.id || r.v; end loop; close c; return o; end $$", &[]),
        ("select f1()", &["1a2b3c4d"]),
        ("create function f2(lo int) returns text language plpgsql as $$ declare c cursor (a int, b int) for select id from t where id between a and b order by id; o text := ''; begin for r in c(lo, 3) loop o := o || r.id || ','; end loop; for r in c(b := 4, a := 4) loop o := o || r.id; end loop; return o; end $$", &[]),
        ("select f2(2)", &["2,3,4"]),
        ("create function f3() returns text language plpgsql as $$ declare c scroll cursor for select id from t order by id; a int; b int; d int; e int; begin open c; fetch last from c into a; fetch prior from c into b; fetch absolute 1 from c into d; fetch relative 2 from c into e; return a||','||b||','||d||','||e; end $$", &[]),
        ("select f3()", &["4,3,1,3"]),
        ("create function f4() returns text language plpgsql as $$ declare c refcursor; a int; n int; begin open c for select id from t order by id; move forward 2 from c; get diagnostics n = row_count; fetch c into a; close c; return n || ',' || a || ',' || (c is null)::text; end $$", &[]),
        ("select f4()", &["2,3,false"]),
        ("create function f5(k int) returns int language plpgsql as $$ declare c refcursor; a int; begin open c for execute 'select id * 10 from t where id = $1' using k; fetch c into a; close c; return a; end $$", &[]),
        ("select f5(3)", &["30"]),
        ("create function f6() returns int language plpgsql as $$ declare c cursor for select id from t; begin open c; open c; return 1; end $$", &[]),
        ("select f6()", &["!42P03"]),
        ("create function f7() returns int language plpgsql as $$ declare c refcursor; a int; begin fetch c into a; return a; end $$", &[]),
        ("select f7()", &["!22004"]),
        ("create function f8() returns int language plpgsql as $$ declare c cursor for select id from t where id = 2 for update; r record; begin open c; fetch c into r; update t set v = 'x' where current of c; close c; return r.id; end $$", &[]),
        ("select f8()", &["2"]),
        ("select * from t order by id", &["1,a", "2,x", "3,c", "4,d"]),
        ("create function f9() returns int language plpgsql as $$ declare c cursor (a int) for select 1; begin open c; return 1; end $$", &["!42601"]),
        ("create function f9() returns int language plpgsql as $$ declare c cursor for select 1; a int; begin open c; fetch all from c into a; return a; end $$", &["!0A000"]),
        ("create function f9() returns int language plpgsql as $$ declare n int; begin close n; return 1; end $$", &["!42804"]),
        ("create function f9() returns int language plpgsql as $$ begin raise notice 'a %'; return 1; end $$", &["!42601"]),
    ])
    .await;
}

/// A cursor a function opened is the transaction's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refcursor_a_function_gives_is_read_after_it() {
    agree(&[
        ("create table t (id int)", &[]),
        ("insert into t values (1),(2),(3)", &[]),
        ("create function g(c refcursor) returns refcursor language plpgsql as $$ begin open c for select id from t order by id; return c; end $$", &[]),
        ("begin", &[]),
        ("select g('mine')", &["mine"]),
        ("fetch 2 from mine", &["1", "2"]),
        ("fetch all from mine", &["3"]),
        ("commit", &[]),
        ("begin", &[]),
        ("select g('mine')", &["mine"]),
        ("close mine", &[]),
        ("fetch 1 from mine", &["!34000"]),
        ("rollback", &[]),
    ])
    .await;
}

/// f.a, label.a and an alias name the variable they say.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_name_is_told_by_its_blocks_label() {
    agree(&[
        ("create table t (id int, a int)", &[]),
        ("insert into t values (1, 10), (2, 20)", &[]),
        ("create function f(a int) returns int language plpgsql as $$ declare r int; begin select t.a into r from t where t.id = f.a; return r; end $$", &[]),
        ("select f(2)", &["20"]),
        ("create function g(a int) returns text language plpgsql as $$ <<o>> declare b int := 1; begin declare b int := 2; begin b := b + 10; o.b := o.b + g.a; return o.b || ',' || b; end; end $$", &[]),
        ("select g(5)", &["6,12"]),
        ("create function h(int, y text) returns text language plpgsql as $$ declare x alias for $1; z alias for y; begin z := z || '!'; return x || y || z || $2; end $$", &[]),
        ("select h(4, 'q')", &["4q!q!q!"]),
        ("create function k(int) returns text language plpgsql as $$ declare x alias for nope; begin return x; end $$", &["!42704"]),
        ("create function k(int) returns text language plpgsql as $$ declare x alias for $2; begin return x; end $$", &["!42704"]),
        ("create function k(int) returns text language plpgsql as $$ declare x alias for y; y int := 1; begin return x; end $$", &["!42704"]),
        ("create function k(int) returns text language plpgsql as $$ declare y int := 1; x alias for y; z alias for x; begin return z; end $$", &[]),
        ("select k(0)", &["1"]),
        // What a trigger's function reads, and the columns it returns, are there too.
        ("create function tr() returns trigger language plpgsql as $$ declare n alias for new; op alias for tg_op; begin n.id := n.id + length(op); return n; end $$", &[]),
        ("create function tr2() returns trigger language plpgsql as $$ declare n alias for nope; begin return n; end $$", &["!42704"]),
        ("create function rt(a int) returns table (b int) language plpgsql as $$ declare x alias for b; begin x := a; return next; end $$", &[]),
        ("select * from rt(5)", &["5"]),
        ("create function f2(a int) returns int language plpgsql as $$ begin return f2.a * 2; end $$", &[]),
        ("select f2(id) from t order by id", &["2", "4"]),
    ])
    .await;
}

/// What is written through an alias or a quoted name is what is read by it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_quoted_name_is_one_variable_wherever_it_stands() {
    agree(&[
        ("create table t (id int, v text)", &[]),
        ("insert into t values (1, 'a'), (2, 'b')", &[]),
        ("create function f1(a int) returns int language plpgsql as $$ declare \"C d\" alias for a; begin \"C d\" := 7; return a; end $$", &[]),
        ("select f1(1)", &["7"]),
        ("create function f2(int) returns int language plpgsql as $$ declare \"C d\" alias for $1; \"E\" alias for \"C d\"; begin \"E\" = \"C d\" + 1; return $1 * 10 + \"E\"; end $$", &[]),
        ("select f2(1)", &["22"]),
        ("create function f3(a int, out b int, inout c int) language plpgsql as $$ declare \"B\" alias for b; \"C\" alias for c; begin \"B\" := a + \"C\"; \"C\" := 9; end $$", &[]),
        ("select * from f3(1, 2)", &["3,9"]),
        ("create function f3o(a int, out b int) language plpgsql as $$ declare \"B\" alias for $2; begin \"B\" := a + 1; end $$", &[]),
        ("select f3o(1)", &["2"]),
        // Names of other cases are other variables.
        ("create function f4() returns text language plpgsql as $$ declare \"My Var\" int := 1; \"my var\" int := 2; \"A\" int := 3; a int := 4; begin \"My Var\" := 10; \"A\" := 30; select 5 into \"my var\"; return \"My Var\" || ',' || \"my var\" || ',' || \"A\" || ',' || a || ',' || \"a\"; end $$", &[]),
        ("select f4()", &["10,5,30,4,4"]),
        ("create function f5() returns text language plpgsql as $$ declare \"X y\" int; \"Z,z\" text; \"N n\" int; begin select id, v into \"X y\", \"Z,z\" from t where id = 2; get diagnostics \"N n\" = row_count; execute 'select 5, $1' into \"X y\", \"Z,z\" using \"Z,z\" || '!'; return \"X y\" || \"Z,z\" || \"N n\"; end $$", &[]),
        ("select f5()", &["5b!1"]),
        ("create function f6() returns text language plpgsql as $$ declare \"S\" int := 0; \"I i\" int := 100; \"R r\" record; begin for \"I i\" in 1..3 loop \"S\" := \"S\" + \"I i\"; end loop; for \"R r\" in select id, v from t order by id loop \"S\" := \"S\" + \"R r\".id; end loop; for \"I i\" in select id from t order by id loop \"S\" := \"S\" + 100 * \"I i\"; end loop; \"R r\".v := 'q'; return \"S\" || ',' || \"I i\" || ',' || \"R r\".v; end $$", &[]),
        ("select f6()", &["309,2,q"]),
        ("create function f7() returns text language plpgsql as $$ declare \"C c\" cursor for select id from t order by id; \"N n\" int; \"R\" int; begin open \"C c\"; fetch \"C c\" into \"N n\"; close \"C c\"; insert into t values (3, 'c') returning id into \"R\"; return \"N n\" || ',' || \"R\"; end $$", &[]),
        ("select f7()", &["1,3"]),
        ("create function f8() returns text language plpgsql as $$ declare a int[] := '{1,2,3}'; \"A a\" alias for a; begin \"A a\"[2] := 20; return a::text || \"A a\"[2]; end $$", &[]),
        ("select f8()", &["{1,20,3}20"]),
        ("create function f9() returns text language plpgsql as $$ declare r record; \"R\" alias for r; k t; \"K\" alias for k; begin select 1 as id, 'z' as v into \"R\"; \"R\".v := 'y'; select * into \"K\" from t where id = 1; \"K\".id := 5; return r.v || k.v || k.id; end $$", &[]),
        ("select f9()", &["ya5"]),
        ("create function f10() returns text language plpgsql as $$ <<\"Bl k\">> declare \"V v\" int := 1; begin declare \"V v\" int := 2; begin \"Bl k\".\"V v\" := 9; return \"Bl k\".\"V v\" || ',' || \"V v\"; end; end $$", &[]),
        ("select f10()", &["9,2"]),
        ("create function f11(\"Aa\" int) returns int language plpgsql as $$ declare \"X x\" alias for \"Aa\"; begin \"X x\" := 3; return \"Aa\"; end $$", &[]),
        ("select f11(1)", &["3"]),
        ("create function f12(\"Aa\" int) returns int language plpgsql as $$ begin return \"Aa\" + 1; end $$", &[]),
        ("select f12(id) from t order by id", &["2", "3", "4"]),
        // Beside a table, one that no column is spelled as: put in, run and assigned.
        ("create function f18(\"ID\" int) returns text language plpgsql as $$ begin return (select t.v from t where id = \"ID\"); end $$", &[]),
        ("select f18(2), f18(null)", &["b,NULL"]),
        ("select f18(id) from t order by id", &["a", "b", "c"]),
        ("create function f19(\"ID\" int) returns text language plpgsql as $$ declare r text; begin select t.v into r from t where id = \"ID\"; return r; end $$", &[]),
        ("select f19(2)", &["b"]),
        ("create function f20(\"ID\" int) returns text language plpgsql as $$ declare r text; begin \"ID\" := \"ID\" + 1; select t.v into r from t where id = \"ID\"; return r; end $$", &[]),
        ("select f20(1)", &["b"]),
        ("create procedure p(inout \"Aa\" int, out b int) language plpgsql as $$ begin \"Aa\" := \"Aa\" + 1; b := 5; end $$", &[]),
        ("create function f13() returns text language plpgsql as $$ declare \"Va r\" int := 1; w int; \"W\" alias for w; begin call p(\"Va r\", \"W\"); return \"Va r\" || ',' || w; end $$", &[]),
        ("select f13()", &["2,5"]),
        // In a statement that reads a table, and the columns a write names.
        ("create function f14() returns int language plpgsql as $$ declare \"Q q\" int := 2; r int; begin update t set v = \"Q q\" where id = \"Q q\"; select id into r from t where v = \"Q q\"::text; return r; end $$", &[]),
        ("select f14()", &["2"]),
        ("create function f15(a int) returns int language plpgsql as $$ declare id alias for a; begin insert into t (id, v) values (id, 'ins'); return (select count(*) from t where t.id = f15.a); end $$", &[]),
        ("select f15(41)", &["1"]),
        // An alias is there for what follows it.
        ("create function f16(x int, y int) returns int language plpgsql as $$ declare k int := x; x alias for y; begin x := 5; return k * 10 + y; end $$", &[]),
        ("select f16(1, 2)", &["15"]),
        ("create function f17(a int) returns int language plpgsql as $$ declare a alias for $1; b int := 4; \"a\" alias for b; begin return a; end $$", &["!42601"]),
        ("create function f17(a int) returns int language plpgsql as $$ declare \"C d\" alias for \"A\"; begin return a; end $$", &["!42704"]),
        ("create function tr() returns trigger language plpgsql as $$ declare \"N n\" alias for new; begin \"N n\".v := \"N n\".v || '+'; select 99 into \"N n\".id; return \"N n\"; end $$", &[]),
        ("create trigger t_u before update on t for each row execute function tr()", &[]),
        ("update t set id = id where id = 1", &[]),
        ("select * from t where id = 99", &["99,a+"]),
    ])
    .await;
}

/// `"ID"` is the parameter of an SQL function beside a column `id`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_quoted_parameter_is_no_column_in_another_case() {
    agree(&[
        ("create table t (id int primary key, v int)", &[]),
        ("create table m (\"ID\" int, w int)", &[]),
        ("insert into t values (1, 10), (2, 20), (3, 30)", &[]),
        ("insert into m values (1, 1), (2, 2)", &[]),
        ("create function c1(\"ID\" int) returns bigint language sql as $$ select count(*) from t where id = \"ID\" $$", &[]),
        ("select c1(1), c1(9)", &["1,0"]),
        ("select id, c1(id) from t order by id", &["1,1", "2,1", "3,1"]),
        ("create function c2(\"ID\" int) returns bigint language sql begin atomic select count(*) from t where id = c2.\"ID\"; end", &[]),
        ("select c2(1)", &["1"]),
        ("create function c3(\"ID\" int) returns bigint language sql as $$ select count(*) from t a join t b on a.id = b.id where a.id = \"ID\" $$", &[]),
        ("select c3(1)", &["1"]),
        ("create function c4(\"a b\" int, id int) returns setof t language sql as $$ select * from t where id >= \"a b\" order by id $$", &[]),
        ("select * from c4(2, 0)", &["2,20", "3,30"]),
        ("create function c5(\"ID\" int, \"id\" int) returns bigint language sql as $$ select count(*) from t where \"id\" = \"ID\" $$", &[]),
        ("select c5(2, 7)", &["1"]),
        // A column of the very name is the column's, and one in another case is not.
        ("create function c6(\"ID\" int) returns bigint language sql as $$ select count(*) from m where \"ID\" = 1 or \"ID\" = $1 $$", &[]),
        ("select c6(2)", &["2"]),
        ("create function c7(id int) returns bigint language sql as $$ select count(*) from m where \"ID\" = id $$", &[]),
        ("select c7(1)", &["1"]),
        ("create function rows_of() returns table (id int, \"Vv\" int) language sql as $$ select id, v from t $$", &[]),
        ("create function c8(\"ID\" int, \"Vv\" int) returns bigint language sql as $$ select count(*) from rows_of() where id = \"ID\" and \"Vv\" = 10 $$", &[]),
        ("select c8(1, 0)", &["1"]),
        ("create function c9(\"Key\" text) returns text language sql as $$ select value from jsonb_each_text('{\"a\": \"1\", \"b\": \"2\"}') where key = \"Key\" $$", &[]),
        ("select c9('b')", &["2"]),
        ("create function c10(\"ID\" int) returns int language sql as $$ with q as (select \"ID\") select q.\"ID\" + 1 from q $$", &[]),
        ("select c10(4)", &["5"]),
        ("create function u1(\"ID\" int, \"V\" int) returns void language sql as $$ update t set v = \"V\" where id = \"ID\" $$", &[]),
        ("select u1(1, 11) is null", &["t"]),
        ("create function u2(\"ID\" int, \"V\" int) returns void language sql as $$ insert into t values (\"ID\", \"V\") on conflict (id) do update set v = t.v + \"V\" where t.id = \"ID\" $$", &[]),
        ("select u2(1, 100) is null", &["t"]),
        ("select u2(4, 40) is null", &["t"]),
        ("select * from t order by id", &["1,111", "2,20", "3,30", "4,40"]),
        ("create procedure p1(\"ID\" int, \"V\" int) language sql as $$ update t set v = \"V\" where id = \"ID\"; delete from t where id = \"ID\" + 1 $$", &[]),
        ("call p1(1, 7)", &[]),
        ("create function d1(\"ID\" int) returns bigint language sql as $$ delete from t where id = \"ID\"; select count(*) from t $$", &[]),
        ("select d1(3)", &["2"]),
        ("select * from t order by id", &["1,7", "4,40"]),
        // Beside a temporary table, and one of the catalogue's.
        ("create temp table own (id int, v int)", &[]),
        ("insert into own values (1, 1), (2, 2), (3, 3)", &[]),
        ("create function e1(\"ID\" int) returns bigint language sql as $$ select count(*) from own where id = \"ID\" $$", &[]),
        ("select e1(1)", &["1"]),
        ("create function e2(\"ID\" int) returns bigint language sql as $$ delete from own where id = \"ID\"; select count(*) from own $$", &[]),
        ("select e2(1)", &["2"]),
        ("create function e3(\"Relname\" text) returns bigint language sql as $$ select count(*) from pg_class where relname = \"Relname\" $$", &[]),
        ("select e3('nosuch')", &["0"]),
        ("create function e5(\"ID\" int) returns int language sql as $$ select \"ID\" from json_table('[{\"ID\": 7}]', '$[*]' columns (\"ID\" int path '$.ID')) j $$", &[]),
        ("select e5(1)", &["7"]),
        // It has its own type, not that of the column.
        ("create table n (name text)", &[]),
        ("insert into n values ('x')", &[]),
        ("create function e4(\"Name\" int) returns int language sql as $$ select \"Name\" from n $$", &[]),
        ("select e4(5)", &["5"]),
    ])
    .await;
}

/// A name that is a variable and a column is refused, or is what the option says.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn variable_conflict_says_which_a_name_is() {
    agree(&[
        ("create table t (id int, a int)", &[]),
        ("insert into t values (1, 10), (2, 20)", &[]),
        ("create function e(a int) returns int language plpgsql as $$ declare r int; begin select a into r from t where id = 1; return r; end $$", &[]),
        ("select e(7)", &["!42702"]),
        ("create function v(a int) returns int language plpgsql as $$ #variable_conflict use_variable\ndeclare r int; begin select a into r from t where id = 1; return r; end $$", &[]),
        ("select v(7)", &["7"]),
        ("create function c(a int) returns int language plpgsql as $$ #variable_conflict use_column\ndeclare r int; begin select a into r from t where id = 1; return r; end $$", &[]),
        ("select c(7)", &["10"]),
        ("create function n(a int) returns int language plpgsql as $$ #variable_conflict nope\nbegin return a; end $$", &["!42601"]),
        ("create function u(id int, a int) returns int language plpgsql as $$ #variable_conflict use_variable\nbegin update t set a = u.a where t.id = u.id; return 1; end $$", &[]),
        ("select u(1, 77)", &["1"]),
        ("select * from t order by id", &["1,77", "2,20"]),
    ])
    .await;
}

/// WHEN query_canceled takes statement_timeout, and OTHERS does not.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_handler_takes_a_cancelled_statement() {
    agree(&[
        ("create function f() returns text language plpgsql as $$ begin perform pg_sleep(5); return 'slept'; exception when query_canceled then return 'taken'; end $$", &[]),
        ("create function g() returns text language plpgsql as $$ begin perform pg_sleep(5); return 'slept'; exception when others then return 'taken'; end $$", &[]),
        ("set statement_timeout = 200", &[]),
        ("select f()", &["taken"]),
        ("select g()", &["!57014"]),
        ("reset statement_timeout", &[]),
        ("select 1", &["1"]),
    ])
    .await;
}

/// RETURN NEXT ROW(…)::t.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_written_out_is_given_as_the_tables() {
    agree(&[
        ("create table t (id int, v text)", &[]),
        ("create function f() returns setof t language plpgsql as $$ begin return next row(7, 'z')::t; return next (8, 'y')::t; return; end $$", &[]),
        ("select * from f()", &["7,z", "8,y"]),
    ])
    .await;
}

/// A key says when it is checked, however it was declared.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn deferrable_keys_are_told() {
    agree(&[
        ("create table a (id int primary key deferrable, v int)", &[]),
        ("create table b (id int, v int, constraint bk unique (id, v) deferrable initially deferred)", &[]),
        ("create table c (id int unique deferrable initially deferred, w int unique)", &[]),
        ("create table d (id int)", &[]),
        ("alter table d add constraint dk primary key (id) deferrable initially deferred", &[]),
        ("alter table d add column n int unique deferrable", &[]),
        ("create table f (like a including all)", &[]),
        ("select conname, contype, condeferrable, condeferred, pg_get_constraintdef(oid) from pg_constraint where contype in ('p','u') and conname not like 'pg%' order by 1", &["a_pkey,p,t,f,PRIMARY KEY (id) DEFERRABLE", "bk,u,t,t,UNIQUE (id, v) DEFERRABLE INITIALLY DEFERRED", "c_id_key,u,t,t,UNIQUE (id) DEFERRABLE INITIALLY DEFERRED", "c_w_key,u,f,f,UNIQUE (w)", "d_n_key,u,t,f,UNIQUE (n) DEFERRABLE", "dk,p,t,t,PRIMARY KEY (id) DEFERRABLE INITIALLY DEFERRED", "f_pkey,p,t,f,PRIMARY KEY (id) DEFERRABLE"]),
        ("select c.relname, i.indimmediate from pg_index i join pg_class c on c.oid = i.indexrelid where c.relname in ('a_pkey', 'bk', 'c_id_key', 'c_w_key', 'dk') order by 1", &["a_pkey,f", "bk,f", "c_id_key,f", "c_w_key,t", "dk,f"]),
        ("select constraint_name, is_deferrable, initially_deferred from information_schema.table_constraints where constraint_type in ('PRIMARY KEY', 'UNIQUE') and table_schema = 'public' order by 1", &["a_pkey,YES,NO", "bk,YES,YES", "c_id_key,YES,YES", "c_w_key,NO,NO", "d_n_key,YES,NO", "dk,YES,YES", "f_pkey,YES,NO"]),
        ("create table g (id int, constraint x check (id > 0) deferrable)", &["!0A000"]),
        ("create table g (id int not null deferrable)", &["!42601"]),
        ("create table g (id int primary key not deferrable initially deferred)", &["!42601"]),
        ("create table g (id int primary key deferrable deferrable)", &["!42601"]),
        ("create table g (id int primary key deferrable initially deferred initially immediate)", &["!42601"]),
        ("create unique index gi on d (id) deferrable", &["!42601"]),
        ("create index gi on d (id) with (fillfactor = 70) include (id)", &["!42601"]),
    ])
    .await;
}

/// Rows may pass each other's values within one statement.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_deferrable_key_is_checked_as_the_statement_ends() {
    agree(&[
        ("create table a (id int primary key deferrable, v int)", &[]),
        ("insert into a values (1, 1), (2, 2), (3, 3)", &[]),
        ("update a set id = id + 1", &[]),
        ("select * from a order by id", &["2,1", "3,2", "4,3"]),
        ("update a set id = case id when 2 then 3 when 3 then 2 else id end", &[]),
        ("select * from a order by id", &["2,2", "3,1", "4,3"]),
        ("insert into a values (2, 9)", &["!23505"]),
        ("insert into a values (8, 8), (8, 9)", &["!23505"]),
        ("update a set id = 5", &["!23505"]),
        ("update a set id = 4 where v = 1", &["!23505"]),
        ("select * from a order by id", &["2,2", "3,1", "4,3"]),
        ("insert into a values (2, 9) on conflict (id) do nothing", &["!55000"]),
        ("insert into a values (2, 9) on conflict do nothing", &["!55000"]),
        ("insert into a values (2, 9) on conflict on constraint a_pkey do nothing", &["!55000"]),
        ("create table e (x int references a (id))", &["!55000"]),
        ("begin", &[]),
        ("update a set id = id + 1", &[]),
        ("update a set id = 9", &["!23505"]),
        ("rollback", &[]),
        ("select * from a order by id", &["2,2", "3,1", "4,3"]),
    ])
    .await;
}

/// INITIALLY DEFERRED and SET CONSTRAINTS.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_deferred_key_is_checked_at_commit() {
    agree(&[
        ("create table b (id int, v int, constraint bk unique (id) deferrable initially deferred)", &[]),
        ("create table a (id int primary key deferrable, v int)", &[]),
        ("insert into b values (1, 1)", &[]),
        ("insert into b values (1, 2)", &["!23505"]),
        ("begin", &[]),
        ("insert into b values (1, 2)", &[]),
        ("select * from b order by v", &["1,1", "1,2"]),
        ("delete from b where v = 1", &[]),
        ("commit", &[]),
        ("select * from b order by v", &["1,2"]),
        ("begin", &[]),
        ("insert into b values (1, 3)", &[]),
        ("commit", &["!23505"]),
        ("select * from b order by v", &["1,2"]),
        ("begin", &[]),
        ("insert into b values (1, 3)", &[]),
        ("set constraints bk immediate", &["!23505"]),
        ("rollback", &[]),
        ("begin", &[]),
        ("set constraints all immediate", &[]),
        ("insert into b values (1, 3)", &["!23505"]),
        ("rollback", &[]),
        ("insert into a values (1, 1)", &[]),
        ("begin", &[]),
        ("set constraints a_pkey deferred", &[]),
        ("insert into a values (1, 2)", &[]),
        ("update a set id = 9 where v = 1", &[]),
        ("commit", &[]),
        ("select * from a order by id", &["1,2", "9,1"]),
        ("begin", &[]),
        ("savepoint s", &[]),
        ("insert into b values (1, 3)", &[]),
        ("rollback to s", &[]),
        ("commit", &[]),
        ("begin", &[]),
        ("insert into b values (1, 3)", &[]),
        ("alter table b add column w int", &["!55006"]),
        ("rollback", &[]),
        ("select * from b order by v", &["1,2"]),
    ])
    .await;
}

/// The sequence of a temporary table's column is known by its name, before a permanent one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_temporary_tables_sequence_is_found() {
    agree(&[
        ("create temp table tt (id serial, v int)", &[]),
        ("insert into tt (v) values (1), (2)", &[]),
        ("select nextval('tt_id_seq')", &["3"]),
        ("select currval('tt_id_seq'), lastval()", &["3,3"]),
        ("select nextval('pg_temp.tt_id_seq')", &["4"]),
        ("select nextval('tt_id_seq'::regclass)", &["5"]),
        ("select nextval('public.tt_id_seq')", &["!42P01"]),
        ("select setval('tt_id_seq', 50)", &["50"]),
        ("insert into tt (v) values (3) returning id", &["51"]),
        ("select last_value, is_called from tt_id_seq", &["51,t"]),
        ("select nextval(pg_get_serial_sequence('tt', 'id'))", &["52"]),
        ("select pg_get_serial_sequence('tt', 'v')", &["NULL"]),
        ("alter sequence tt_id_seq restart with 100", &[]),
        ("insert into tt (v) values (4) returning id", &["100"]),
        ("alter sequence tt_id_seq restart", &[]),
        ("select nextval('tt_id_seq')", &["1"]),
        ("drop sequence tt_id_seq", &["!2BP01"]),
        ("create temp table ti (id int generated always as identity, v int)", &[]),
        ("insert into ti (v) values (1) returning id", &["1"]),
        ("select nextval('ti_id_seq')", &["2"]),
        ("create table pt (id serial, v int)", &[]),
        ("insert into pt (v) values (1)", &[]),
        ("create temp table pt (id serial, v int)", &[]),
        ("insert into pt (v) values (1), (2), (3)", &[]),
        ("select last_value from pt_id_seq", &["3"]),
        ("select nextval('pt_id_seq')", &["4"]),
        ("select nextval('public.pt_id_seq')", &["2"]),
        ("drop table pt", &[]),
        ("select nextval('pt_id_seq')", &["3"]),
        ("drop table tt", &[]),
        ("select nextval('tt_id_seq')", &["!42P01"]),
    ])
    .await;
}

/// A function that a DEFAULT calls finds the session's temporary relations first.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_defaults_function_reads_the_temporary_relation() {
    agree(&[
        ("create table lim (n int)", &[]),
        ("insert into lim values (1)", &[]),
        ("create function fl() returns int language sql as 'select max(n) from lim'", &[]),
        ("create function fp() returns int language sql set search_path = public, pg_temp as 'select max(n) from lim'", &[]),
        ("create table dt (id int, a int default fl(), b int default fp())", &[]),
        ("insert into dt (id) values (1)", &[]),
        ("create temp view lim as select 7 as n", &[]),
        ("insert into dt (id) values (2)", &[]),
        ("drop view lim", &[]),
        ("create temp table lim (n int)", &[]),
        ("insert into lim values (9)", &[]),
        ("insert into dt (id) values (3)", &[]),
        ("update dt set a = default where id = 1", &[]),
        ("drop table lim", &[]),
        ("insert into dt (id) values (4)", &[]),
        ("select * from dt order by id", &["1,9,1", "2,7,1", "3,9,1", "4,1,1"]),
    ])
    .await;
}

/// A `SET` names columns, all of them, whatever variables there are; so do
/// the targets of an `INTO`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_name_that_is_written_is_a_columns() {
    agree(&[
        ("create table t (id int primary key, a int, b int, v text)", &[]),
        ("insert into t values (1, 1, 1, 'x')", &[]),
        ("create function sets(b int) returns int language plpgsql as $$ begin update t set a = 2, b = 3 where id = 1; update t set (a, b) = (a + 1, 5) where id = 1; return (select t.b from t where t.id = 1); end $$", &[]),
        ("select sets(7)", &["5"]),
        ("create function merges(v text) returns text language plpgsql as $$ begin merge into t using (values (2)) s(k) on t.id = s.k when matched then update set a = 1, v = 'n' when not matched then insert (id, v) values (s.k, v); return (select t.v from t where t.id = 2); end $$", &[]),
        ("select merges('new')", &["new"]),
        ("create function upserts(b int) returns int language plpgsql as $$ begin insert into t values (1, 0, b) on conflict (id) do update set a = 8, b = 9; return (select t.b from t where t.id = 1); end $$", &[]),
        ("select upserts(7)", &["9"]),
        ("create function setsql(b int) returns int language sql as $$ update t set a = 4, b = 6 where id = 1 returning t.b $$", &[]),
        ("select setsql(7)", &["6"]),
        ("create function amb(b int) returns void language plpgsql as $$ begin update t set a = b; end $$", &[]),
        ("select amb(1)", &["!42702"]),
        ("create function into2(k int) returns int language plpgsql stable as $$ declare a int; b int; begin select t.a, t.b into a, b from t where t.id = k; return a + b; end $$", &[]),
        ("select into2(t.id) from t where t.id = 1", &["10"]),
    ])
    .await;
}

/// A statement whose rows are written one by one is one statement to a
/// DEFERRABLE key.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_deferrable_key_is_asked_of_all_the_rows() {
    agree(&[
        ("create table d (id int primary key, pos int unique deferrable, v text)", &[]),
        ("insert into d values (1, 1, 'a'), (2, 2, 'b'), (3, 3, 'c')", &[]),
        ("merge into d using (values (1, 2), (2, 1)) s(i, p) on d.id = s.i when matched then update set pos = s.p", &[]),
        ("select id, pos from d order by id", &["1,2", "2,1", "3,3"]),
        ("merge into d using (values (1, 3)) s(i, p) on d.id = s.i when matched then update set pos = s.p", &["!23505"]),
        ("create function touch() returns trigger language plpgsql as $$ begin new.v := 't'; return new; end $$", &[]),
        ("create trigger tt before update on d for each row execute function touch()", &[]),
        ("update d set pos = pos + 1", &[]),
        ("select id, pos, v from d order by id", &["1,3,t", "2,2,t", "3,4,t"]),
        ("update d set pos = 4", &["!23505"]),
        ("select id, pos from d order by id", &["1,3", "2,2", "3,4"]),
        ("merge into d using (values (1, 2), (2, 3)) s(i, p) on d.id = s.i when matched then update set pos = s.p", &[]),
        ("select id, pos from d order by id", &["1,2", "2,3", "3,4"]),
        ("drop trigger tt on d", &[]),
        // A trigger's body has statements of its own.
        ("create table log (n int unique deferrable)", &[]),
        ("insert into log values (1)", &[]),
        ("create function noted() returns trigger language plpgsql as $$ begin insert into log values (2); begin update log set n = 1; exception when unique_violation then new.v := 'caught'; end; delete from log where n = 2; return new; end $$", &[]),
        ("create trigger nn before update on d for each row execute function noted()", &[]),
        ("update d set pos = 9 where id = 3", &[]),
        ("select v from d where id = 3", &["caught"]),
        ("select n from log", &["1"]),
    ])
    .await;
}

/// What a body sets for the block alone ends with the block, beside a setting
/// of the function's own; and what it calls looks where it does.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_setting_of_the_function_leaves_the_others_as_they_are() {
    agree(&[
        ("create function loc() returns text language plpgsql set my.x = 'in' as $$ begin perform set_config('my.z', 'local', true); return current_setting('my.z'); end $$", &[]),
        ("begin", &[]),
        ("select loc()", &["local"]),
        ("select current_setting('my.z')", &["local"]),
        ("commit", &[]),
        ("select current_setting('my.z') = ''", &["t"]),
        ("create table m (id int)", &[]),
        ("insert into m values (1)", &[]),
        ("create function inner_f() returns bigint language sql stable as 'select count(*) from m'", &[]),
        ("create function outer_f() returns bigint language sql stable set search_path = public, pg_temp as 'select inner_f()'", &[]),
        ("create temp table m (id int)", &[]),
        ("select inner_f()", &["0"]),
        ("select outer_f()", &["1"]),
    ])
    .await;
}
