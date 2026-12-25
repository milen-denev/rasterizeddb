//! Functions, names and what is made under them. Every answer is PostgreSQL
//! 18's.

use super::k1_function_tests::agree;

/// Dropped in a block and made again under its name, a temporary table is the
/// first one again after a rollback, with what `ON COMMIT` said of that.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_temporary_table_is_back_after_the_block_that_replaced_it() {
    agree(&[
        ("create temp table p(a int)", &[]),
        ("insert into p values (1)", &[]),
        ("begin", &[]),
        ("drop table p", &[]),
        ("create temp table p(b int, c int) on commit drop", &[]),
        ("insert into p values (5, 6)", &[]),
        ("select * from p", &["5,6"]),
        ("rollback", &[]),
        ("select * from p", &["1"]),
        ("begin", &[]),
        ("savepoint s", &[]),
        ("drop table p", &[]),
        ("create temp table p(b int) on commit delete rows", &[]),
        ("insert into p values (7)", &[]),
        ("rollback to s", &[]),
        ("select * from p", &["1"]),
        ("commit", &[]),
        ("select * from p", &["1"]),
        ("begin", &[]),
        ("drop table p", &[]),
        ("create temp table p(b int) on commit drop", &[]),
        ("drop table p", &[]),
        ("create temp table p(d int) on commit delete rows", &[]),
        ("rollback", &[]),
        ("select * from p", &["1"]),
        ("begin", &[]),
        ("alter table p add column z int", &[]),
        ("drop table p", &[]),
        ("create temp table p(b int) on commit drop", &[]),
        ("rollback", &[]),
        ("select * from p", &["1"]),
        ("begin", &[]),
        ("drop table p", &[]),
        ("create temp table p(b int)", &[]),
        ("insert into p values (8)", &[]),
        ("commit", &[]),
        ("select * from p", &["8"]),
        ("begin", &[]),
        ("drop table p", &[]),
        ("create temp table p(b int) on commit drop", &[]),
        ("commit", &[]),
        ("select * from p", &["!42P01"]),
    ])
    .await;
}

/// ORDER BY and GROUP BY in a derived table name its own query's columns, not
/// its column list's, and a column with no name is read as "?column?".
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn names_are_those_of_the_query_that_has_them() {
    agree(&[
        ("create table t(id int, n int, a int)", &[]),
        ("insert into t values (1, 30, 7), (2, 20, 5), (3, 10, 6)", &[]),
        ("select * from (select id as a, n as b from t order by a desc limit 1) as r(b, a)", &["3,10"]),
        ("select * from (select id a from t union select 9 order by a desc limit 2) as r(b)", &["9", "3"]),
        ("select * from (select n / 20 as k, count(*) as c from t group by k order by k) as r(x, y)", &["0,1", "1,2"]),
        ("select * from (select n / 20 as k, count(*) as c from t group by k order by c, k desc) as r(k, c)", &["0,1", "1,2"]),
        ("select * from (select id from t order by n) as r(n)", &["3", "2", "1"]),
        ("select * from (select id, n from t order by n + id) as r(n, id)", &["3,10", "2,20", "1,30"]),
        ("select * from (select distinct on (a) n / 20 as a, id from t order by a, id) as r(x, y)", &["0,3", "1,1"]),
        ("select r.x, s.y from (select id as k from t order by k desc limit 2) as r(x), (select k as q from (select n as p from t order by p limit 1) as i(k) order by q) as s(y) order by 1", &["2,10", "3,10"]),
        ("select \"?column?\" from (select 1) as s", &["1"]),
        ("select \"?column?\" + 1 from (select id * 2 from t where id = 2) as s", &["5"]),
        ("select x.\"?column?\" from (select 1 union select 2) x order by 1", &["1", "2"]),
        ("create view q1(a) as select 1", &[]),
        ("select * from q1", &["1"]),
        ("select a + 1 from q1 where a = 1", &["2"]),
        ("create view q2(a) as select id + 1 from t", &[]),
        ("select sum(a) from q2", &["9"]),
        ("create view q3(a, b) as select 1, id from t union select 2, 3 order by 2, 1", &[]),
        ("select * from q3 where a = 2", &["2,3"]),
        ("alter view q1 rename column a to z", &[]),
        ("select z from q1", &["1"]),
        ("create view q4 as select 5", &[]),
        ("alter view q4 rename column \"?column?\" to v", &[]),
        ("select v from q4", &["5"]),
    ])
    .await;
}

/// Who writes a row calls the functions its CHECKs, generated columns and index
/// keys call, whoever declared them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_function_of_a_check_is_called_by_who_writes_the_row() {
    agree(&[
        ("create function pos(a int) returns boolean language sql immutable as 'select a > 0'", &[]),
        ("create function ten() returns int language sql stable as 'select 10'", &[]),
        ("create function twice(a int) returns int language sql immutable as 'select a * 2'", &[]),
        ("create function plpos(a int) returns boolean language plpgsql immutable as 'begin return a > 0; end'", &[]),
        ("revoke execute on function pos(int), ten(), twice(int), plpos(int) from public", &[]),
        ("create table c1(id int check (pos(id)))", &[]),
        ("create table c2(id int, b int default ten())", &[]),
        ("create table c3(id int, b int generated always as (twice(id)) stored)", &[]),
        ("create table c4(id int check (plpos(id)))", &[]),
        ("create table c5(id int)", &[]),
        ("create index on c5((twice(id)))", &[]),
        ("create role ro3", &[]),
        ("grant all on c1, c2, c3, c4, c5 to ro3", &[]),
        ("insert into c1 values (1)", &[]),
        ("set role ro3", &[]),
        ("insert into c1 values (1)", &["!42501"]),
        ("update c1 set id = 2", &["!42501"]),
        ("insert into c2 values (1)", &["!42501"]),
        ("insert into c2 values (1, 2)", &[]),
        ("insert into c3(id) values (1)", &["!42501"]),
        ("insert into c4 values (1)", &["!42501"]),
        ("insert into c5 values (1)", &["!42501"]),
        ("select id from c1", &["1"]),
        ("delete from c1", &[]),
        ("insert into c1 select 5", &["!42501"]),
        ("reset role", &[]),
        ("grant execute on function pos(int) to ro3", &[]),
        ("set role ro3", &[]),
        ("insert into c1 values (1)", &[]),
        ("insert into c1 values (-1)", &["!23514"]),
        ("reset role", &[]),
        ("update c3 set b = default", &[]),
        ("update c5 set id = id", &[]),
        ("set role ro3", &[]),
        ("update c3 set id = 3", &[]),
        ("reset role", &[]),
    ])
    .await;
}

/// A function of `anyelement` and the like was refused where it was called: no type
/// was found for what its parameters stand for.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_polymorphic_function_is_of_the_types_it_is_given() {
    agree(&[
        ("create table t(id int primary key, n numeric(6,2), s text, a int[])", &[]),
        ("insert into t values (1,1.5,'a','{1,2}'),(2,2.5,'b','{3}')", &[]),
        ("create function same(x anyelement) returns anyelement language sql as 'select x'", &[]),
        ("select same(1), same('a'::text), same(1.5)", &["1,a,1.5"]),
        ("select same(id), same(n), same(s) from t order by id", &["1,1.50,a", "2,2.50,b"]),
        ("select same('a')", &["!42804"]),
        ("select same(null)", &["!42804"]),
        ("create function mk(x anyelement) returns anyarray language sql as 'select array[x]'", &[]),
        ("select mk(1), mk('a'::text)", &["{1},{a}"]),
        ("select mk(id) from t order by id", &["{1}", "{2}"]),
        ("create function fst(x anyarray) returns anyelement language sql as 'select x[1]'", &[]),
        ("select fst(array[1,2]), fst(array['a','b'])", &["1,a"]),
        ("select fst(a) from t order by id", &["1", "3"]),
        ("create function app(x anyarray, y anyelement) returns anyarray language sql as 'select x || y'", &[]),
        ("select app(array[1,2],3)", &["{1,2,3}"]),
        ("select app(array[1,2],'x'::text)", &["!42883"]),
        ("create function sm(x anycompatible, y anycompatible) returns anycompatible language sql as 'select x + y'", &[]),
        ("select sm(1, 2.5), sm(1,2)", &["3.5,3"]),
        ("create function iif(c boolean, a anyelement, b anyelement) returns anyelement language sql as 'select case when c then a else b end'", &[]),
        ("select iif(true, 1, 2), iif(false,'a'::text,'b')", &["1,b"]),
        ("select iif(id=1, s, 'z') from t order by id", &["a", "z"]),
        ("select iif(true,1,'b'::text)", &["!42883"]),
        ("create function pl(x anyelement) returns anyelement language plpgsql as $$ declare y x%type; begin y := x; return y; end $$", &[]),
        ("select pl(3), pl('q'::text), pl(2.5)", &["3,q,2.5"]),
        ("select pl(id), pl(n), pl(s) from t order by id", &["1,1.50,a", "2,2.50,b"]),
        ("create function un(x anyarray) returns setof anyelement language sql as 'select unnest(x)'", &[]),
        ("select * from un(array[1,2,3])", &["1", "2", "3"]),
        ("select t.id, u from t, un(t.a) u order by 1,2", &["1,1", "1,2", "2,3"]),
        ("create function ps(x anyelement, out a anyelement, out b anyarray) language sql as 'select x, array[x]'", &[]),
        ("select * from ps(1)", &["1,{1}"]),
        ("create function va(variadic x anyarray) returns anyelement language sql as 'select x[1]'", &[]),
        ("select va(1,2,3), va('a'::text,'b')", &["1,a"]),
        ("create function dflt(x anyelement default 3) returns anyelement language sql as 'select x'", &[]),
        ("select dflt(), dflt('a'::text)", &["3,a"]),
        ("select same(id) from (select id + 1 as id from t) q order by 1", &["2", "3"]),
        ("create view v as select same(s) as s, same(id) from t", &[]),
        ("select * from v order by 1", &["a,1", "b,2"]),
    ])
    .await;
}

/// A second function of the name with as many parameters was refused, whatever
/// their types.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn functions_that_differ_by_type_are_told_apart() {
    agree(&[
        ("create table t(id int, n numeric, s text, b bigint)", &[]),
        ("insert into t values (1, 1.5, 'x', 7)", &[]),
        ("create function f(a int) returns text language sql as 'select ''int''::text'", &[]),
        ("create function f(a text) returns text language sql as 'select ''text''::text'", &[]),
        ("create function f(a numeric) returns text language plpgsql as 'begin return ''numeric''; end'", &[]),
        ("create function f(a int) returns text language sql as 'select ''again''::text'", &["!42723"]),
        ("select f(1), f('a'), f(1.5), f(null), f(1::bigint), f('a'::varchar)", &["int,text,numeric,text,numeric,text"]),
        ("select f(id), f(n), f(s), f(b) from t", &["int,numeric,text,numeric"]),
        ("select f from f('a')", &["text"]),
        ("select f(true)", &["!42883"]),
        ("create view v as select f(id) as a, f(s) as b from t", &[]),
        ("select * from v", &["int,text"]),
        ("create or replace function f(a text) returns text language sql as 'select ''other''::text'", &[]),
        ("select f(1), f('a'), b from v", &["int,other,other"]),
        ("drop function f", &["!42725"]),
        ("drop function f(date)", &["!42883"]),
        ("drop function if exists f(date)", &[]),
        ("drop function f(int)", &["!2BP01"]),
        ("drop view v", &[]),
        ("drop function f(int)", &[]),
        ("select f(1), f('a')", &["numeric,other"]),
        ("alter function f(text) rename to g", &[]),
        ("select g('a'), f(1)", &["other,numeric"]),
        ("create function g(a int) returns int language sql as 'select a + 1'", &[]),
        ("select g(1), g('a')", &["2,other"]),
        ("alter function g(int) rename to h", &[]),
        ("select h(1), g('a')", &["2,other"]),
        ("select oid::regprocedure::text from pg_proc where proname in ('f', 'g', 'h') order by 1", &["f(numeric)", "g(text)", "h(integer)"]),
        ("create function two(a int, b text) returns int language sql as 'select 1'", &[]),
        ("create function two(a text, b int) returns int language sql as 'select 2'", &[]),
        ("select two(1, 'a'), two('a', 1)", &["1,2"]),
        ("select two('1', '2')", &["!42725"]),
        ("create procedure pr(a int) language sql as 'insert into t(id) values (a)'", &[]),
        ("create procedure pr(a text) language sql as 'insert into t(s) values (a)'", &[]),
        ("call pr(5)", &[]),
        ("call pr('five')", &[]),
        ("select id, s from t order by id", &["1,x", "5,NULL", "NULL,five"]),
    ])
    .await;
}

/// A right given to one of several functions of a name was given to all of them,
/// and a second one took SECURITY DEFINER from the first.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn functions_of_one_name_have_rights_of_their_own() {
    agree(&[
        ("create role n1_a", &[]),
        ("create role n1_b", &[]),
        ("create function f(a int) returns text language sql as 'select ''int''::text'", &[]),
        ("create function f(a text) returns text language sql security definer as 'select ''text''::text'", &[]),
        ("create function g(a int) returns int language sql as 'select 1'", &[]),
        ("revoke execute on function f(int) from public", &[]),
        ("grant execute on function f(integer) to n1_a", &[]),
        ("revoke execute on function f(date) from public", &["!42883"]),
        ("select has_function_privilege('n1_a', 'f(int)', 'execute'), has_function_privilege('n1_b', 'f(int)', 'execute'), has_function_privilege('n1_b', 'f(text)', 'execute')", &["t,f,t"]),
        ("select oid::regprocedure::text, prosecdef, proacl is null from pg_proc where proname = 'f' order by 1", &["f(integer),f,f", "f(text),t,t"]),
        ("set role n1_b", &[]),
        ("select f(1)", &["!42501"]),
        ("select f('a')", &["text"]),
        ("reset role", &[]),
        ("set role n1_a", &[]),
        ("select f(1), f('a')", &["int,text"]),
        ("reset role", &[]),
        ("alter function f(int) security definer", &[]),
        ("alter function f(text) security invoker", &[]),
        ("alter function f(int) owner to n1_b", &[]),
        ("select oid::regprocedure::text, prosecdef, proowner::regrole::text from pg_proc where proname = 'f' and proowner = 'n1_b'::regrole", &["f(integer),t,n1_b"]),
        ("create or replace function f(a int) returns text language sql as 'select ''new''::text'", &[]),
        ("select oid::regprocedure::text, prosecdef from pg_proc where proname = 'f' order by 1", &["f(integer),f", "f(text),f"]),
        ("set role n1_b", &[]),
        ("drop function f(text)", &["!42501"]),
        ("drop function f(int)", &[]),
        ("reset role", &[]),
        ("drop function f(text)", &[]),
        ("create function f(a int) returns int language sql as 'select 1'", &[]),
        ("set role n1_b", &[]),
        ("select f(1)", &["1"]),
        ("reset role", &[]),
        ("drop function f(int)", &[]),
        ("drop role n1_a", &[]),
        ("drop role n1_b", &[]),
    ])
    .await;
}

/// CREATE FUNCTION refuses types that do not exist, options given twice and results
/// its last statement does not give, as PostgreSQL does.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_create_function_refuses() {
    agree(&[
        ("create function f1() returns int language sql as $$select '5'$$", &["!42P13"]),
        ("create function f2() returns int language sql as $$select null$$", &["!42P13"]),
        ("create function f3() returns date language sql as $$select '2020-01-01'$$", &["!42P13"]),
        ("create function f4() returns text language sql as $$select 5$$", &[]),
        ("create function f5() returns varchar language sql as $$select 'x'$$", &[]),
        ("create function f6() returns int[] language sql as $$select '{1}'$$", &["!42P13"]),
        ("create function f7() returns nosuch language sql as $$select 1$$", &["!42704"]),
        ("create function f8() returns nosuch[] language sql as $$select 1$$", &["!42704"]),
        ("create function f9() returns setof nosuch language plpgsql as $$begin end$$", &["!42704"]),
        ("create function g1(nosuch) returns int language sql as $$select 1$$", &["!42704"]),
        ("create function g2(a nosuch[]) returns int language sql as $$select 1$$", &["!42704"]),
        ("create function g3(out a nosuch) language sql as $$select 1$$", &["!42704"]),
        ("create function g4() returns table(a int, b nosuch) language sql as $$select 1,2$$", &["!42704"]),
        ("create function g5() returns sch.nosuch language sql as $$select 1$$", &["!3F000"]),
        ("create function g6(a public.nosuch) returns int language sql as $$select 1$$", &["!42704"]),
        ("create function g7(a numeric(3)) returns numeric(4,2) language sql as $$select 1$$", &[]),
        ("create function g8() returns table(a int, b text) language sql as $$select 1, 2$$", &[]),
        ("create function g9() returns table(a int, b int) language sql as $$select 1, 'x'$$", &["!42P13"]),
        ("create procedure h1(nosuch) language sql as $$select 1$$", &["!42704"]),
        ("create function h2(a \"NoSuch\") returns int language sql as $$select 1$$", &["!42704"]),
        ("create function h3() returns int language sql as $$select 1;select 'a'::text$$", &["!42P13"]),
        ("create function k1() returns int not leakproof language sql as $$select 1$$", &[]),
        ("select k1()", &["1"]),
        ("create function k2() returns setof int rows 5 language sql as $$select 1$$", &[]),
        ("select k2()", &["1"]),
        ("create function k3() returns int\nimmutable language sql as $$select 1$$", &[]),
        ("select k3()", &["1"]),
        ("create function k4() returns int language sql immutable stable as $$select 1$$", &["!42601"]),
        ("create function k5() returns int language sql language sql as $$select 1$$", &["!42601"]),
        ("create function k6() returns int language sql cost 0 as $$select 1$$", &["!22023"]),
        ("create function k7() returns int language sql rows 5 as $$select 1$$", &["!22023"]),
        ("create function k8() returns setof int language sql rows -1 as $$select 1$$", &["!22023"]),
        ("create function k9() returns int language sql parallel maybe as $$select 1$$", &["!42601"]),
        ("create procedure l1() strict language sql as $$select 1$$", &["!42P13"]),
        ("create function l2() returns int language sql as 'select 1', 'x'", &["!42P13"]),
        ("create function l3(setof int) returns int language sql as $$select 1$$", &["!42P13"]),
        ("create function l4() returns anyelement language sql as $$select 1$$", &["!42P13"]),
        ("create function l5() returns anycompatiblearray language sql as $$select 1$$", &["!42P13"]),
        ("create function l6() returns anyrange language sql as $$select 1$$", &["!42P13"]),
        ("create function l7(out a anyarray) language sql as $$select 1$$", &["!42P13"]),
        ("create function l8() returns trigger language sql as $$select 1$$", &["!42P13"]),
        ("create function l9(cstring) returns int language sql as $$select 1$$", &["!42P13"]),
        ("create function m1() returns internal language sql as $$select 1$$", &["!42P13"]),
        ("create function m2(internal) returns int language plpgsql as $$begin return 1; end$$", &["!0A000"]),
        ("create function m3() returns cstring language plpgsql as $$begin return 1; end$$", &["!0A000"]),
        ("create function m4() returns int language sql as $$select 1, 2$$", &["!42P13"]),
        ("create function m5() returns table(a int, b int) language sql as $$select 1$$", &["!42P13"]),
        ("create function m6() returns table(a int, b int) language sql as $$select 1, 2, 3$$", &["!42P13"]),
        ("create function m7() returns int language sql as $$create table mz(a int)$$", &["!42P13"]),
        ("create function m8() returns int language sql as $$$$", &["!42P13"]),
    ])
    .await;
}

/// An identity column's options and what stands beside them are refused with
/// PostgreSQL's codes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_an_identity_column_refuses() {
    agree(&[
        ("create table i1(a int generated always as identity (increment by 0))", &["!22023"]),
        ("create table i2(a int generated always as identity (minvalue 10 maxvalue 5))", &["!22023"]),
        ("create table i3(a int generated always as identity (start with 0))", &["!22023"]),
        ("create table i4(a int generated always as identity (cache 0))", &["!22023"]),
        ("create table i5(a smallint generated always as identity (maxvalue 100000))", &["!22023"]),
        ("create table i6(a int generated always as identity (cache 1 cache 2))", &["!42601"]),
        ("create table i7(a int generated always as identity (owned by none))", &[]),
        ("create table i8(a int generated always as identity (as bigint))", &["!42601"]),
        ("create table i8b(a int generated always as identity (as int))", &["!42601"]),
        ("create table i9(a text generated always as identity)", &["!22023"]),
        ("create table i10(a int generated always as identity default 1)", &["!42601"]),
        ("create table i11(a int generated always as identity generated by default as identity)", &["!42601"]),
        ("create table i12(a int generated always as identity (nosuch 1))", &["!42601"]),
        ("create table i13(a int generated always as identity (start with 5 maxvalue 3))", &["!22023"]),
        ("create table i15(a int generated always as identity null)", &["!42601"]),
        ("create table i16(a int generated always as identity generated always as (1) stored)", &["!42601"]),
        ("create table i17(a serial generated always as identity)", &["!42601"]),
        ("create table j(a int generated always as identity, b int not null)", &[]),
        ("alter table j alter column a set nosuch 1", &["!42601"]),
        ("alter table j alter column a type text", &["!22023"]),
        ("alter table j alter column a set maxvalue 100000000000", &["!22023"]),
        ("alter table j alter column a set cache 0", &["!22023"]),
        ("alter table j alter column a set increment by 0", &["!22023"]),
        ("alter table j alter column a set minvalue 5", &["!22023"]),
        ("alter table j alter column a set cache 1 set cache 2", &["!42601"]),
        ("alter table j alter column a drop default", &["!42601"]),
        ("alter table j alter column a set default 1", &["!42601"]),
        ("alter table j alter column b set generated always", &["!55000"]),
        ("alter table j alter column b drop identity", &["!55000"]),
        ("alter table j alter column b drop identity if exists", &[]),
        ("alter table j alter column a add generated always as identity", &["!55000"]),
        ("alter table j alter column b add generated always as identity", &[]),
        ("alter table j alter column a drop not null", &["!42601"]),
        ("alter table j alter column a restart with 0", &["!22023"]),
        ("create sequence s1 increment 0", &["!22023"]),
        ("create sequence s2 cache 0", &["!22023"]),
        ("create sequence s3 minvalue 5 start 1", &["!22023"]),
        ("create sequence s4 as smallint maxvalue 100000", &["!22023"]),
        ("create sequence s5 cache 1 cache 2", &["!42601"]),
        ("create sequence s6 minvalue 10 maxvalue 5", &["!22023"]),
        ("create sequence s7 owned by none", &[]),
        ("create sequence s8 as text", &["!22023"]),
        ("alter sequence s7 cache 0", &["!22023"]),
        ("alter sequence s7 cache 1 cache 2", &["!42601"]),
        ("create table jj(a int generated always as identity, b int not null)", &[]),
        ("alter table jj alter column b set nosuch 1", &["!42601"]),
        ("alter table jj alter column b nosuch", &["!42601"]),
        ("alter table jj alter column a set data type bigint", &[]),
        ("alter table jj alter column a type smallint", &[]),
        ("insert into jj(b) values (1) returning a", &["1"]),
        ("alter table jj alter column a set data type text", &["!22023"]),
        ("alter table jj alter column a type int, alter column a set maxvalue 100000000000", &["!22023"]),
        ("create table k(a int generated always as identity not null)", &[]),
        ("create table k2(a int not null generated always as identity)", &[]),
        ("create table k3(a int null generated always as identity)", &["!42601"]),
        ("create table k4(a int null primary key)", &["!42601"]),
        ("create table k5(a int null not null)", &["!42601"]),
        ("create table k6(a serial null)", &["!42601"]),
    ])
    .await;
}

/// What PostgreSQL works out before it runs an expression is told with the
/// expression; an SQL function tells the number of its statement.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_error_tells_the_expression_or_the_statement_it_was_in() {
    agree(&[
        ("create table t(id int primary key, a int)", &[]),
        ("create function ctx(q text) returns text language plpgsql as $$ declare c text; begin\n  execute q; return '-';\nexception when others then get stacked diagnostics c = pg_exception_context; return c; end $$", &[]),
        ("create function p1() returns int language plpgsql as $$ declare n int; begin\n  n := (select count(*) from t) / 0;\n  return n; end $$", &[]),
        ("select ctx('select p1()')", &["PL/pgSQL assignment \"n := (select count(*) from t) / 0\"\nPL/pgSQL function p1() line 2 at assignment\nSQL statement \"select p1()\"\nPL/pgSQL function ctx(text) line 2 at EXECUTE"]),
        ("create function p2(x int) returns int language plpgsql as $$ declare n int; begin\n  n := x / 0;\n  return n; end $$", &[]),
        ("select ctx('select p2(3)')", &["PL/pgSQL function p2(integer) line 2 at assignment\nSQL statement \"select p2(3)\"\nPL/pgSQL function ctx(text) line 2 at EXECUTE"]),
        ("create function p6(x int) returns int language plpgsql as $$ declare n int; begin\n  n := x;\n  return 'abc'; end $$", &[]),
        ("select ctx('select p6(3)')", &["PL/pgSQL function p6(integer) while casting return value to function's return type\nSQL statement \"select p6(3)\"\nPL/pgSQL function ctx(text) line 2 at EXECUTE"]),
        ("create function p8(x int) returns int language plpgsql as $$ declare n int; begin\n  n := x;\n  return 1 / 0; end $$", &[]),
        ("select ctx('select p8(3)')", &["PL/pgSQL expression \"1 / 0\"\nPL/pgSQL function p8(integer) line 3 at RETURN\nSQL statement \"select p8(3)\"\nPL/pgSQL function ctx(text) line 2 at EXECUTE"]),
        ("create function p9(x int) returns int language plpgsql as $$ declare n int; begin\n  n := p8(1);\n  return 1 / 0; end $$", &[]),
        ("select ctx('select p9(3)')", &["PL/pgSQL expression \"1 / 0\"\nPL/pgSQL function p8(integer) line 3 at RETURN\nPL/pgSQL function p9(integer) line 2 at assignment\nSQL statement \"select p9(3)\"\nPL/pgSQL function ctx(text) line 2 at EXECUTE"]),
        ("create function q0(x int) returns int language plpgsql as $$\ndeclare\n  m int;\n  k int := 1/0;\nbegin\n  return 1; end $$", &[]),
        ("select ctx('select q0(3)')", &["PL/pgSQL expression \"1/0\"\nPL/pgSQL function q0(integer) line 4 during statement block local variable initialization\nSQL statement \"select q0(3)\"\nPL/pgSQL function ctx(text) line 2 at EXECUTE"]),
        ("create function q1(x int) returns int language plpgsql as $$ declare n int; begin\n  declare m int; k int := 1/0; begin n := m; end;\n  return 1; end $$", &[]),
        ("select ctx('select q1(3)')", &["PL/pgSQL expression \"1/0\"\nPL/pgSQL function q1(integer) line 2 during statement block local variable initialization\nSQL statement \"select q1(3)\"\nPL/pgSQL function ctx(text) line 2 at EXECUTE"]),
        ("create function q2(x int) returns int language plpgsql as $$ declare n int;\n begin\n  while 1/0 = 1 loop n := 1; end loop;\n  return 1; end $$", &[]),
        ("select ctx('select q2(3)')", &["PL/pgSQL expression \"1/0 = 1\"\nPL/pgSQL function q2(integer) line 3 at WHILE\nSQL statement \"select q2(3)\"\nPL/pgSQL function ctx(text) line 2 at EXECUTE"]),
        ("create function q3(x int) returns int language plpgsql as $$ declare n int;\n begin\n  for i in 1..1/0 loop n := 1; end loop;\n  return 1; end $$", &[]),
        ("select ctx('select q3(3)')", &["PL/pgSQL expression \"1/0\"\nPL/pgSQL function q3(integer) line 3 at FOR with integer loop variable\nSQL statement \"select q3(3)\"\nPL/pgSQL function ctx(text) line 2 at EXECUTE"]),
        ("create function q12(x int) returns int language plpgsql as $$ declare n int; begin\n  if x = 2 then n := 1; elsif 1/0 = 1 then n := 2; end if;\n  return 1; end $$", &[]),
        ("select ctx('select q12(3)')", &["PL/pgSQL expression \"1/0 = 1\"\nPL/pgSQL function q12(integer) line 2 at IF\nSQL statement \"select q12(3)\"\nPL/pgSQL function ctx(text) line 2 at EXECUTE"]),
        ("create function s1() returns int language sql as 'insert into t values (1,1); select 1/0'", &[]),
        ("select ctx('select s1()')", &["SQL function \"s1\" statement 2\nSQL statement \"select s1()\"\nPL/pgSQL function ctx(text) line 2 at EXECUTE"]),
        ("create function s2() returns int language sql as 'insert into t values (1,1); insert into t values (1,1); select 1'", &[]),
        ("select ctx('select s2()')", &["SQL function \"s2\" statement 2\nSQL statement \"select s2()\"\nPL/pgSQL function ctx(text) line 2 at EXECUTE"]),
        ("create procedure s3() language sql as 'insert into t values (1,1); insert into t values (1,1)'", &[]),
        ("select ctx('call s3()')", &["SQL function \"s3\" statement 2\nSQL statement \"call s3()\"\nPL/pgSQL function ctx(text) line 2 at EXECUTE"]),
    ])
    .await;
}

/// RETURN with a value is refused where the function takes none.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_body_returns_no_value_where_none_is_taken() {
    agree(&[
        ("create function v1(x int) returns void language plpgsql as 'begin return x; end'", &["!42804"]),
        ("create function v2() returns setof int language plpgsql as 'begin return 1; end'", &["!42804"]),
        ("create function v3() returns setof int language plpgsql as 'begin return next 1; return; end'", &[]),
        ("create function v4() returns table(a int) language plpgsql as 'begin return 1; end'", &["!42804"]),
        ("create function v5() returns void language plpgsql as 'begin if true then return null; end if; end'", &["!42804"]),
        ("create function v6(out a int, out b int) language plpgsql as 'begin return 1; end'", &["!42804"]),
        ("create function v7() returns void language plpgsql as 'begin return; end'", &[]),
    ])
    .await;
}
