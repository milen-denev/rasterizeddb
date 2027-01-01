//! Parameters with defaults, by name, `OUT` and `VARIADIC`, and functions that
//! are run for the rows of the statement that calls them. Every answer is
//! PostgreSQL 18's.

use super::feature_round_tests::{db, q};
use super::owner_tests::session;

/// Runs each statement in turn, in one session, and says every one whose
/// rows (cells with commas between, or `!` and the code) are not PostgreSQL's.
pub(super) async fn agree(cases: &[(&str, &[&str])]) {
    let db = db().await;
    let mut s = session(&db);
    let mut wrong = Vec::new();
    for (sql, expected) in cases {
        let mut told = String::new();
        let given = match q(&db, &mut s, sql).await {
            Ok(rows) => rows
                .iter()
                .map(|r| r.iter().map(|c| c.clone().unwrap_or_else(|| "NULL".into())).collect::<Vec<_>>().join(","))
                .collect::<Vec<_>>()
                .join("\n"),
            Err(e) => {
                told = e.replace('\0', " ");
                format!("!{}", e.split('\0').find_map(|f| f.strip_prefix('C')).unwrap_or(&e))
            }
        };
        if given != expected.join("\n") {
            wrong.push(format!("{sql}\n  PostgreSQL {expected:?}\n  here       {given:?} {told}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn arguments_are_left_out_and_given_by_name() {
    agree(&[
        ("create function d1(a int, b int default 10, c text = 'x') returns text language sql as $$ select a || ':' || b || ':' || c $$", &[]),
        ("select d1(1), d1(1,2), d1(1,2,'q')", &["1:10:x,1:2:x,1:2:q"]),
        ("select d1(1, c => 'z'), d1(a => 5), d1(c => 'k', a => 7), d1(1, c := 'z')", &["1:10:z,5:10:x,7:10:k,1:10:z"]),
        ("select d1()", &["!42883"]),
        ("select d1(1, d => 4)", &["!42883"]),
        ("select d1(b => 4)", &["!42883"]),
        ("create function d2(a int default 1, b int) returns int language sql as 'select 1'", &["!42P13"]),
        ("create function d2(a int, b int default 'x') returns int language sql as 'select 1'", &["!22P02"]),
        ("create function d2(a int, b int default (select 1)) returns int language sql as 'select 1'", &["!0A000"]),
        ("create function d2(a int, a int) returns int language sql as 'select 1'", &["!42P13"]),
        ("create function d2(a int, out b int default 5) language sql as 'select 1'", &["!42P13"]),
        ("create function d3(a int) returns int language sql as 'select 1'", &[]),
        ("create function d3(a int, b int default 2) returns int language sql as 'select 2'", &[]),
        ("select d3(1)", &["!42725"]),
        ("select d3(1,2)", &["2"]),
        ("select d3(a => 1)", &["!42725"]),
        ("create or replace function d1(a int, b int, c text = 'x') returns text language sql as $$ select '' $$", &["!42P13"]),
        ("create or replace function d1(a int, bb int default 10, c text = 'x') returns text language sql as $$ select '' $$", &["!42P13"]),
        ("create or replace function d1(a int default 0, b int default 11, c text = 'y') returns text language sql as $$ select a || ':' || b || ':' || c $$", &[]),
        ("select d1()", &["0:11:y"]),
        ("select pg_get_function_arguments(oid) from pg_proc where proname = 'd1'", &["a integer DEFAULT 0, b integer DEFAULT 11, c text DEFAULT 'y'::text"]),
        ("select pg_get_function_identity_arguments(oid), pronargs, pronargdefaults from pg_proc where proname = 'd1'", &["a integer, b integer, c text,3,3"]),
        ("create sequence sq", &[]),
        ("create function d5(a int default nextval('sq'), b timestamptz default now()) returns int language plpgsql as $$ begin return a; end $$", &[]),
        ("select d5(), d5(), d5(9)", &["1,2,9"]),
        ("create table tt(id int, v text default d5(3)::text)", &[]),
        ("insert into tt(id) values (1),(2)", &[]),
        ("select id, v from tt order by id", &["1,3", "2,3"]),
        ("drop function d1(int)", &["!42883"]),
        ("drop function d1(int, int, text)", &[]),
        ("create procedure pr2(inout a int, b int default 5) language plpgsql as $$ begin a := a + b; end $$", &[]),
        ("call pr2(1)", &["6"]),
        ("call pr2(b => 1, a => 1)", &["2"]),
    ])
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn output_parameters_are_the_columns_of_the_result() {
    agree(&[
        ("create function o1(in a int, out b int, out c text) language sql as $$ select a + 1, 'r' || a $$", &[]),
        ("select o1(1)", &["(2,r1)"]),
        ("select * from o1(1)", &["2,r1"]),
        ("select (o1(1)).b, (o1(1)).c", &["2,r1"]),
        ("select x.c from o1(2) x", &["r2"]),
        ("select * from o1(2) as t(p, q)", &["3,r2"]),
        ("create function o2(a int, out b int) language sql as $$ select a * 2 $$", &[]),
        ("select o2(4), o2(4) + 1", &["8,9"]),
        ("select b from o2(4)", &["8"]),
        ("create function o3(inout a int, inout b text) language plpgsql as $$ begin a := a + 1; b := b || '!'; end $$", &[]),
        ("select o3(1, 'x')", &["(2,x!)"]),
        ("select * from o3(1, 'x')", &["2,x!"]),
        ("create function o4(a int, out s int, out p int) returns record language plpgsql as $$ begin s := a + a; p := a * a; return; end $$", &[]),
        ("select * from o4(3)", &["6,9"]),
        ("create function o5(n int, out i int, out sq int) returns setof record language plpgsql as $$ begin for k in 1..n loop i := k; sq := k*k; return next; end loop; end $$", &[]),
        ("select * from o5(3)", &["1,1", "2,4", "3,9"]),
        ("create function o6(n int, out i int) returns setof int language plpgsql as $$ begin for k in 1..n loop i := k*10; return next; end loop; end $$", &[]),
        ("select * from o6(3)", &["10", "20", "30"]),
        ("create function o7(out a int, out b int) returns int language sql as 'select 1,2'", &["!42P13"]),
        ("create function o7(out a int) returns text language sql as $$select 'x'$$", &["!42P13"]),
        ("create function o7(out a int) language plpgsql as $$ begin a := 5; return 5; end $$", &["!42804"]),
        ("create function o7(out a int, out b int) returns table(c int) language sql as $$select 1$$", &["!42601"]),
        ("create function o7(out a int, out b int) language sql as 'select 1, 2'", &[]),
        ("create or replace function o7(out a int, out c int) language sql as 'select 1, 2'", &["!42P13"]),
        ("create or replace function o7(out a int, out b int) language sql as 'select 3, 4'", &[]),
        ("select * from o7()", &["3,4"]),
        ("create table ot(id int primary key, v int)", &[]),
        ("insert into ot values (1,10),(2,20)", &[]),
        ("select ot.id, o.* from ot, o4(ot.v) o order by 1", &["1,20,100", "2,40,400"]),
        ("select id, o1(v) from ot order by id", &["1,(11,r10)", "2,(21,r20)"]),
        // One output is a value, which the body assigns: run for each row.
        ("create function o8(a int, out b int) language plpgsql as $$ begin b := a + 1; end $$", &[]),
        ("select o8(1)", &["2"]),
        ("select id, o8(v) from ot order by id", &["1,11", "2,21"]),
        ("select proargmodes, proargnames, pronargs from pg_proc where proname = 'o4'", &["{i,o,o},{a,s,p},1"]),
        ("select pg_get_function_arguments(oid) || '|' || pg_get_function_identity_arguments(oid) || '|' || pg_get_function_result(oid) from pg_proc where proname = 'o4'", &["a integer, OUT s integer, OUT p integer|a integer, OUT s integer, OUT p integer|record"]),
        // Each has the type it is declared with, not the query's.
        ("create function o9(a int, out f float8, out n bigint, out t text) language sql as $$ select 1.10, a, a $$", &[]),
        ("select *, pg_typeof(f), pg_typeof(n), pg_typeof(t) from o9(4)", &["1.1,4,4,double precision,bigint,text"]),
        ("select id, o9(v) from ot order by id", &["1,(1.1,10,10)", "2,(1.1,20,20)"]),
        ("create function o10(a int, out x int, out y text) returns setof record language sql as $$ select g, g from generate_series(1,a) g order by 1 desc $$", &[]),
        ("select * from o10(3)", &["3,3", "2,2", "1,1"]),
        ("create function o11(out x int, out y int) language sql as $$ select 1, 2, 3 $$", &["!42P13"]),
        ("select (o9(1)).zz", &["!42703"]),
        // A table's or a view's columns after its name are no call's arguments.
        ("create function o12(a int, b int default 5) returns int language sql as 'select a + b'", &[]),
        ("create view o12(a) as select 1 as x", &[]),
        ("select * from o12", &["1"]),
        ("drop view o12", &[]),
        ("create table if not exists o12(a int)", &[]),
        ("select count(*) from o12", &["0"]),
        ("drop table o12", &[]),
        ("comment on function o4(int) is 'two'", &[]),
        ("drop function o4(int)", &[]),
    ])
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_last_arguments_are_one_array() {
    agree(&[
        ("create function v1(variadic a int[]) returns int language sql as 'select coalesce(sum(x),0)::int from unnest(a) x'", &[]),
        ("select v1(1), v1(1,2,3)", &["1,6"]),
        ("select v1(variadic array[4,5])", &["9"]),
        ("select v1()", &["!42883"]),
        ("select v1(array[1,2])", &["!42883"]),
        ("create function v2(sep text, variadic p text[] default '{}') returns text language plpgsql as $$ begin return array_to_string(p, sep); end $$", &[]),
        ("select v2(','), v2(',', 'a'), v2(',', 'a', 'b', null, 'c'), v2('-', variadic array['q','r'])", &[",a,a,b,c,q-r"]),
        ("create function v3(variadic a int[], b int) returns int language sql as 'select 1'", &["!42P13"]),
        ("create function v3(variadic a int) returns int language sql as 'select 1'", &["!42P13"]),
        ("create table vt(a int, b int)", &[]),
        ("insert into vt values (1,2),(3,4)", &[]),
        ("select v1(a, b) from vt order by a", &["3", "7"]),
        ("select v1(a, b, 1) from vt where v1(a,b) > 3", &["8"]),
        ("select pg_get_function_arguments(oid), proargmodes from pg_proc where proname = 'v1'", &["VARIADIC a integer[],{v}"]),
        ("drop function v2(text, variadic text[])", &[]),
        ("drop function v1(int[])", &[]),
    ])
    .await;
}

const RUN: &[(&str, &[&str])] = &[
    ("create table t(id int primary key, a int, b text)", &[]),
    ("insert into t values (1,1,'x'),(2,2,'y'),(3,3,'z'),(4,6,'x')", &[]),
    ("create table lg(n serial, v int)", &[]),
    ("create function lp(n int) returns int language plpgsql as $$ declare s int := 0; begin for i in 1..n loop s := s + i; end loop; return s; end $$", &[]),
    ("create function wr(n int) returns int language plpgsql as $$ begin insert into lg(v) values (n); return n*10; end $$", &[]),
    ("create function eh(n int) returns int language plpgsql as $$ begin return 10/(n-2); exception when division_by_zero then return -1; end $$", &[]),
    ("create function fact(n int) returns bigint language plpgsql as $$ begin if n <= 1 then return 1; end if; return n * fact(n-1); end $$", &[]),
    ("create function sfact(n int) returns bigint language sql as $$ select case when n <= 1 then 1 else n * sfact(n-1) end $$", &[]),
];

/// A body with loops, handlers or a call of itself, whose argument reads a
/// column, wherever a value may stand.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_function_is_run_for_the_values_there_are() {
    let cases: Vec<(&str, &[&str])> = RUN
        .iter()
        .copied()
        .chain([
            ("select id, lp(a) from t order by id", &["1,1", "2,3", "3,6", "4,21"] as &[&str]),
            ("select id, lp(a) from t where lp(a) > 1 order by id", &["2,3", "3,6", "4,21"]),
            ("select id, eh(a) from t order by lp(a) desc nulls last", &["4,2", "3,10", "2,-1", "1,-10"]),
            ("select sum(lp(a)) from t", &["31"]),
            ("select lp(lp(a)) from t where id < 4 order by id", &["1", "6", "21"]),
            ("select id, fact(a) from t order by id", &["1,1", "2,2", "3,6", "4,720"]),
            ("select id, sfact(a) from t order by id", &["1,1", "2,2", "3,6", "4,720"]),
            ("select b, max(lp(a)) from t group by b having max(lp(a)) > 0 order by b", &["x,21", "y,3", "z,6"]),
            ("select lp(a), count(*) from t group by lp(a) order by lp(a)", &["1,1", "3,1", "6,1", "21,1"]),
            ("select x, lp(x) from generate_series(1,3) x", &["1,1", "2,3", "3,6"]),
            ("select x.id, (select lp(x.a)) from t x order by 1", &["1,1", "2,3", "3,6", "4,21"]),
            ("select t.id from t join t u on lp(t.id) = u.id order by 1", &["1", "2"]),
            ("select lp(id) as q from t union all select 5 order by 1", &["1", "3", "5", "6", "10"]),
            // A branch that is not taken runs nothing.
            ("create function no(n int) returns int language plpgsql as $$ begin perform 1; raise exception 'no %', n; end $$", &[]),
            ("select case when lp(a) > 0 then id else no(a) end from t order by 1", &["1", "2", "3", "4"]),
            ("select coalesce(lp(a), no(a)) from t where id = 1", &["1"]),
            ("select no(a) from t", &["!P0001"]),
            ("insert into lg(v) select lp(a) from t order by id", &[]),
            ("select v from lg order by n", &["1", "3", "6", "21"]),
            ("update t set a = lp(a) where id = 3", &[]),
            ("update t set a = lp(a) where lp(a) = 3", &[]),
            ("delete from t where lp(a) = 21", &[]),
            ("select * from t order by id", &["1,1,x", "2,3,y"]),
            ("create view vl as select id, lp(a) as l from t", &[]),
            ("select l from vl order by id", &["1", "6"]),
        ])
        .collect();
    agree(&cases).await;
}

/// A column is named after the function, as if its call stood there.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_column_keeps_its_name() {
    let cases: Vec<(&str, &[&str])> = RUN
        .iter()
        .copied()
        .chain([
            ("create table named as select lp(a), id from t where id = 3", &[] as &[&str]),
            ("select lp, id from named", &["6,3"]),
            ("select q.lp from (select lp(a)::text from t where id = 2) q", &["3"]),
        ])
        .collect();
    agree(&cases).await;
}

/// One that writes, an item of the list by itself, is run once for each row in
/// their order, and what it writes goes with the statement.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_function_that_writes_is_run_for_each_row() {
    let cases: Vec<(&str, &[&str])> = RUN
        .iter()
        .copied()
        .chain([
            ("select id, wr(a) from t order by id desc", &["4,60", "3,30", "2,20", "1,10"] as &[&str]),
            ("select v from lg order by n", &["6", "3", "2", "1"]),
            ("select id, b, wr(1) as w, id + 1 from t where id > 2 order by 1", &["3,z,10,4", "4,x,10,5"]),
            ("select count(*) from lg", &["6"]),
            ("insert into t (id, a) select id + 10, wr(id) from t where id < 3", &[]),
            ("select id, a from t where id > 10 order by id", &["11,10", "12,20"]),
            ("select count(*) from lg", &["8"]),
            // Nothing of a statement that fails is kept.
            ("insert into t (id, a) select 3, wr(id) from t where id = 4", &["!23505"]),
            ("select count(*) from lg", &["8"]),
            ("begin", &[]),
            ("select wr(id) from t where id < 3 order by id", &["10", "20"]),
            ("rollback", &[]),
            ("select count(*) from lg", &["8"]),
            ("select wr(id) from t where id > 100", &[]),
            ("do $$ declare r record; begin for r in select id, wr(id) w from t where id < 3 order by id loop insert into lg(v) values (r.w); end loop; perform wr(id) from t where id < 3; end $$", &[]),
            ("select count(*), sum(v) from lg where n > 0", &["14,53"]),
        ])
        .collect();
    agree(&cases).await;
}

/// A body answers as many columns as its function declares, however it is
/// written.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_body_answers_the_declared_columns() {
    agree(&[
        ("create table w (a int, b int)", &[]),
        ("create function two() returns int language sql as 'select 1, 2'", &["!42P13"]),
        ("create function wide() returns table (a int, b int) language sql as 'values (1, 2, 3)'", &["!42P13"]),
        ("create function wret() returns table (a int, b int) language sql as 'insert into w values (1, 2) returning a, b, a'", &["!42P13"]),
        ("create function lst() returns setof int language sql as '((values (1), (2)))'", &[]),
        ("select * from lst()", &["1", "2"]),
        // (The row itself, given as its fields.)
        ("create function wrow() returns table (r w) language sql as 'select 1, 2'", &[]),
        ("create function rec(int default 4, int default 5) returns record language sql as 'select $1, $2'", &[]),
        ("select * from rec(1) as t(x int, y int)", &["1,5"]),
        ("select x + y from rec() as t(x int, y int)", &["9"]),
    ])
    .await;
}

/// A recursion ends by an error, and the server goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_recursion_is_bounded() {
    // (A level takes about half a megabyte of the stack without
    // optimisation; the server's own build goes to MAX_FUNCTION_DEPTH.)
    let (deep, reached): (&str, &[&str]) = match cfg!(debug_assertions) {
        true => ("select deep(40)", &["40"]),
        false => ("select deep(90)", &["90"]),
    };
    agree(&[
        ("create function sfact(n int) returns bigint language sql as $$ select case when n <= 1 then 1 else n * sfact(n-1) end $$", &[]),
        ("select sfact(5), sfact(1)", &["120,1"]),
        ("create function deep(n int) returns int language plpgsql as 'begin if n = 0 then return 0; end if; return 1+deep(n-1); end'", &[]),
        (deep, reached),
        ("create function inf(n int) returns int language sql as 'select inf(n+1)'", &[]),
        ("select inf(1)", &["!54001"]),
        ("create function inf2(n int) returns int language plpgsql as 'begin return inf2(n+1); end'", &[]),
        ("select inf2(1)", &["!54001"]),
        ("select inf2(x) from generate_series(1, 2) x", &["!54001"]),
        ("select 1", &["1"]),
    ])
    .await;
}

/// Breaks when a return type is compared as it was spelled: what the
/// catalogue shows of a function could not replace it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_function_is_replaced_by_one_whose_return_type_is_spelled_otherwise() {
    agree(&[
        ("create function w1(a int) returns int language sql as 'select a'", &[]),
        ("create or replace function w1(a integer) returns integer language sql as 'select a + 1'", &[]),
        ("select w1(1)", &["2"]),
        ("create or replace function w1(a int) returns bigint language sql as 'select 1::bigint'", &["!42P13"]),
        ("create function w2() returns setof varchar language sql as $$ select 'a'::varchar $$", &[]),
        ("create or replace function w2() returns setof character varying language sql as $$ select 'b'::varchar $$", &[]),
        ("select w2()", &["b"]),
        ("create function w3() returns table(x int, y bool) language sql as 'select 1, true'", &[]),
        ("create or replace function w3() returns table(x integer, y boolean) language sql as 'select 2, true'", &[]),
        ("select x from w3()", &["2"]),
        ("create or replace function w3() returns table(x integer, z boolean) language sql as 'select 3, true'", &["!42P13"]),
        ("create or replace function w3() returns table(x integer, y text) language sql as $$ select 3, 'a' $$", &["!42P13"]),
        ("create or replace function w3() returns table(x integer) language sql as 'select 3'", &["!42P13"]),
    ])
    .await;
}
