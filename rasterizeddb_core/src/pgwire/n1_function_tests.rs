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

/// The same of any index over an expression or a part of the rows; an `UPDATE`
/// asks for one's when it assigns a column of it, and for none where it finds
/// no row.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_function_of_an_index_is_called_by_who_changes_its_columns() {
    agree(&[
        ("create function pos(a int) returns boolean language sql immutable as 'select a > 0'", &[]),
        ("create function twice(a int) returns int language sql immutable as 'select a * 2'", &[]),
        ("create function plpos(a int) returns boolean language plpgsql immutable as 'begin return a > 0; end'", &[]),
        ("revoke execute on function pos(int), twice(int), plpos(int) from public", &[]),
        ("create table c1(id int check (pos(id)), o int)", &[]),
        ("create table c3(id int, b int generated always as (twice(id)) stored, o int)", &[]),
        ("create table c5(id int, o int)", &[]),
        ("create index on c5((twice(id)))", &[]),
        ("create table c6(id int, o int)", &[]),
        ("create index on c6(id) where pos(id)", &[]),
        ("create table c7(id int, o int)", &[]),
        ("create unique index on c7((twice(id)))", &[]),
        ("create table c9(id int, o int)", &[]),
        ("create index on c9((plpos(id)))", &[]),
        ("create table pr1(id int check (pos(id)), o int)", &[]),
        ("insert into pr1 values (1, 1)", &[]),
        ("alter table pr1 enable row level security", &[]),
        ("create policy pu on pr1 for update using (true)", &[]),
        ("create policy ps on pr1 for select using (false)", &[]),
        ("create role ro5", &[]),
        ("grant all on c1, c3, c5, c6, c7, c9, pr1 to ro5", &[]),
        ("set role ro5", &[]),
        ("update c1 set id = 2", &[]),
        ("update c3 set id = 2", &[]),
        ("update c5 set id = 2", &[]),
        ("insert into c5 values (1)", &["!42501"]),
        ("insert into c6 values (1)", &["!42501"]),
        ("insert into c7 values (1)", &["!42501"]),
        ("insert into c9 values (1)", &["!42501"]),
        ("reset role", &[]),
        ("insert into c1 values (1, 1)", &[]),
        ("insert into c3(id, o) values (1, 1)", &[]),
        ("insert into c5 values (1, 1)", &[]),
        ("insert into c6 values (1, 1)", &[]),
        ("insert into c7 values (1, 1)", &[]),
        ("set role ro5", &[]),
        ("update c1 set o = 2", &["!42501"]),
        ("update c1 set o = 2 where id = 77", &[]),
        ("update c1 as x set o = 2 where x.id = 77 returning x.o", &[]),
        ("update c3 set id = 2", &["!42501"]),
        ("update c3 set o = 2", &[]),
        ("update c3 set id = 3 where id = 77", &[]),
        ("update c5 set id = 2", &["!42501"]),
        ("update c5 set o = 2", &[]),
        ("update c6 set id = 2", &["!42501"]),
        ("update c6 set o = 2", &[]),
        ("update c7 set id = 2", &["!42501"]),
        ("update c7 set o = 2", &[]),
        ("insert into C5 values (99)", &["!42501"]),
        ("update pr1 set o = 2", &["!42501"]),
        ("merge into c5 using (values (99)) v(a) on c5.id = v.a when not matched then insert values (99)", &["!42501"]),
        ("delete from c5", &[]),
        ("reset role", &[]),
        ("select c1.id, c1.o, c3.o, c6.o, c7.o from c1, c3, c6, c7", &["1,1,2,2,2"]),
        ("grant execute on function twice(int) to ro5", &[]),
        ("set role ro5", &[]),
        ("insert into c5 values (4)", &[]),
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
        ("select same(q.id) from (select id + 1 as id from t) q where same(id) = 2", &["2"]),
        ("with c as (select id * 2 as x from t) select same(x + 1) from c where x > 2", &["5"]),
        ("select (select same(x)) from (select id + 1 as x from t) q order by 1", &["2", "3"]),
        ("select x from (select same(x) as x from (select id - 1 as x from t) r) q order by 1", &["0", "1"]),
        ("select a.id from t a join (select id + 1 as x from t) b on same(b.x) = a.id", &["2"]),
        ("select same(x) from (values (1+1),(2+3)) v(x) order by 1", &["2", "5"]),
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
        ("select has_function_privilege('n1_b', 'f(text)', 'execute'), has_function_privilege('n1_a', 'f(text)', 'execute')", &["t,t"]),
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
        ("create function f6a() returns int[] language sql as $$select null$$", &["!42P13"]),
        ("create function f6b() returns text[] language sql as $$select '{a}'::text$$", &["!42P13"]),
        ("create function f6c() returns int[] language sql as $$select 5$$", &["!42P13"]),
        ("create function f6d() returns int language sql as $$select '{1}'::int[]$$", &["!42P13"]),
        ("create function f6e() returns setof int[] language sql as $$select '{1}'$$", &["!42P13"]),
        ("create function f6f() returns table(a int[], b int) language sql as $$select '{1}', 2$$", &["!42P13"]),
        ("create function f6g(out a int[]) language sql as $$select '{1}'$$", &["!42P13"]),
        ("create function f6h() returns int[] language sql as $$select '{1}'::int[], 3$$", &["!42P13"]),
        ("create function f6i() returns int[] language sql as $$select '{1}'::int[]$$", &[]),
        ("create function f6j(x int[]) returns int[] language sql as $$select x || 1$$", &[]),
        ("create function f6k() returns text[] language sql as $$select string_to_array('a,b', ',')$$", &[]),
        ("create function f6l() returns int[] language sql as $$select coalesce(null, '{}'::int[])$$", &[]),
        ("select f6i(), f6j(array[7]), f6k(), f6l()", &["{1},{7,1},{a,b},{}"]),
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
        ("create function q3b(x int) returns int language plpgsql as $$ declare n int; begin\n  for i in 1..5 by 1/0 loop n := 1; end loop;\n  return 1; end $$", &[]),
        ("select ctx('select q3b(3)')", &["PL/pgSQL expression \"1/0\"\nPL/pgSQL function q3b(integer) line 2 at FOR with integer loop variable\nSQL statement \"select q3b(3)\"\nPL/pgSQL function ctx(text) line 2 at EXECUTE"]),
        ("create function q3c(x int) returns int language plpgsql as $$ begin\n  if 1 = 2 then return 1; elsif 1/0 = 1 then return 2; end if;\n  return 1; end $$", &[]),
        ("select ctx('select q3c(3)')", &["PL/pgSQL expression \"1/0 = 1\"\nPL/pgSQL function q3c(integer) line 2 at IF\nSQL statement \"select q3c(3)\"\nPL/pgSQL function ctx(text) line 2 at EXECUTE"]),
        ("create function q3d(x int) returns int language plpgsql as $$ begin\n  raise notice '% %', 1, 1/0; return 1; end $$", &[]),
        ("select ctx('select q3d(3)')", &["PL/pgSQL expression \"1/0\"\nPL/pgSQL function q3d(integer) line 2 at RAISE\nSQL statement \"select q3d(3)\"\nPL/pgSQL function ctx(text) line 2 at EXECUTE"]),
        ("create function q3e(x int) returns int language plpgsql as $$ begin\n  assert 1/0 = 1; return 1; end $$", &[]),
        ("select ctx('select q3e(3)')", &["PL/pgSQL expression \"1/0 = 1\"\nPL/pgSQL function q3e(integer) line 2 at ASSERT\nSQL statement \"select q3e(3)\"\nPL/pgSQL function ctx(text) line 2 at EXECUTE"]),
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

/// A temporary table's foreign keys and its identity columns are what a permanent
/// one's are, and neither kind references the other.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn temporary_tables_have_foreign_keys_and_counters_of_their_own() {
    agree(&[
        ("create temp table par(id int primary key)", &[]),
        ("create temp table ch(id int, pid int references par(id))", &[]),
        ("insert into par values (1)", &[]),
        ("insert into ch values (1,1)", &[]),
        ("insert into ch values (1,2)", &["!23503"]),
        ("delete from par", &["!23503"]),
        ("create table perm(id int primary key)", &[]),
        ("create temp table ch2(pid int references perm(id))", &["!42P16"]),
        ("create table permch(pid int references par(id))", &["!42P16"]),
        ("alter table perm add foreign key (id) references par", &["!42P16"]),
        ("alter table ch add foreign key (id) references perm", &["!42P16"]),
        ("create temp table ch3(pid int, foreign key (pid) references pg_temp.par)", &[]),
        ("create temp table ch4(pid int, constraint ck foreign key (pid) references par on delete cascade)", &[]),
        ("insert into ch4 values (1)", &[]),
        ("create temp table tree(id int primary key, up int references tree)", &[]),
        ("insert into tree values (1, 1), (2, 1)", &[]),
        ("insert into tree values (3, 9)", &["!23503"]),
        ("select conname, conrelid::regclass, confrelid::regclass from pg_constraint where contype = 'f' order by 1", &["ch3_pid_fkey,ch3,par", "ch_pid_fkey,ch,par", "ck,ch4,par", "tree_up_fkey,tree,tree"]),
        ("delete from ch", &[]),
        ("delete from par", &[]),
        ("select * from ch4", &[]),
        ("drop table par", &["!2BP01"]),
        ("drop table par cascade", &[]),
        ("create temp table it(id int generated always as identity (start with 10 increment by 5), x int)", &[]),
        ("insert into it(x) values (1),(2)", &[]),
        ("select * from it", &["10,1", "15,2"]),
        ("create temp table it2(id int generated by default as identity (minvalue 5 maxvalue 7 cycle), x int)", &[]),
        ("insert into it2(x) values (1),(2),(3),(4)", &[]),
        ("select * from it2", &["5,1", "6,2", "7,3", "5,4"]),
        ("alter table it alter column id set increment by 100", &[]),
        ("alter table it alter column id restart with 1000", &[]),
        ("insert into it(x) values (1),(2)", &[]),
        ("select * from it", &["10,1", "15,2", "1000,1", "1100,2"]),
        ("alter sequence it_id_seq increment by 1", &[]),
        ("insert into it(x) values (3) returning id", &["1101"]),
        ("drop sequence it_id_seq", &["!2BP01"]),
        ("drop table it", &[]),
        ("create temp table it(id int generated always as identity, x int)", &[]),
        ("insert into it(x) values (1) returning id", &["1"]),
        ("begin", &[]),
        ("drop table it2", &[]),
        ("create temp table it2(id int generated always as identity (start with 50), x int)", &[]),
        ("insert into it2(x) values (1) returning id", &["50"]),
        ("rollback", &[]),
        ("insert into it2(x) values (9) returning id", &["6"]),
        ("create table pit(x int)", &[]),
        ("insert into pit values (1),(2)", &[]),
        ("alter table pit add column id int generated always as identity (start with 7 increment by 3)", &[]),
        ("insert into pit values (3)", &[]),
        ("select * from pit order by 1", &["1,7", "2,10", "3,13"]),
        ("create table pit2(x int)", &[]),
        ("alter table pit2 add id smallint generated by default as identity (start with 5 maxvalue 6), add y int", &[]),
        ("insert into pit2(x) values (1), (2)", &[]),
        ("select id, x from pit2 order by 1", &["5,1", "6,2"]),
        ("insert into pit2(x) values (3)", &["!2200H"]),
        ("alter table pit2 add z smallint generated by default as identity (maxvalue 100000)", &["!22023"]),
        ("create temp table pit3(x int)", &[]),
        ("insert into pit3 values (1), (2)", &[]),
        ("alter table pit3 add column id int generated always as identity (start with 7 increment by 3)", &[]),
        ("insert into pit3 values (3)", &[]),
        ("select * from pit3 order by 1", &["1,7", "2,10", "3,13"]),
    ])
    .await;
}

/// An argument's cast to its parameter's type is taken off an outer column that has the type.
#[test]
fn an_outer_column_loses_the_cast_to_its_own_type() {
    let bare = |body: &str| crate::core::rql::lateral::without_casts_for_tests(body, "o");
    for (body, read) in [
        ("SELECT b FROM t WHERE a = CAST((o.a) AS integer) LIMIT 1", "SELECT b FROM t WHERE a = o.a LIMIT 1"),
        ("SELECT b FROM t WHERE (CAST( ( (o.a) ) AS BIGINT ))=a", "SELECT b FROM t WHERE (o.a)=a"),
        ("SELECT b FROM t WHERE a =(CAST( ( (o.a) ) AS BIGINT )) AND b > 0", "SELECT b FROM t WHERE a =o.a AND b > 0"),
        ("SELECT b FROM t WHERE (o.a)::integer = a AND o.b::text = 'CAST((o.a) AS integer)'", "SELECT b FROM t WHERE (o.a)::integer = a AND o.b::text = 'CAST((o.a) AS integer)'"),
        ("SELECT b FROM t WHERE a = o.a::integer", "SELECT b FROM t WHERE a = o.a"),
        ("SELECT b FROM t WHERE a = CAST((o.a + 1) AS integer) AND x.o.a = 1", "SELECT b FROM t WHERE a = CAST((o.a + 1) AS integer) AND x.o.a = 1"),
        ("SELECT b FROM t WHERE a = abs(o.a) AND c = CAST((o.a) AS numeric(4, 1))", "SELECT b FROM t WHERE a = abs(o.a) AND c = CAST((o.a) AS numeric(4, 1))"),
    ] {
        assert_eq!(bare(body), read, "{body}");
    }
}

/// A function of one value answers with the first row of its query; called for many rows, it looks theirs up together.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_function_of_one_value_gives_its_first_row() {
    agree(&[
        ("create table d(k int, v int)", &[]),
        ("create index di on d(k)", &[]),
        ("insert into d select i % 1500, i from generate_series(1,3000) i", &[]),
        ("create table o(a int, b bigint, c smallint)", &[]),
        ("insert into o select i, i, i from generate_series(1,2000) i", &[]),
        ("create table u(id int primary key, v int)", &[]),
        ("insert into u select i, i*2 from generate_series(1,2500) i", &[]),
        ("create function h(int) returns int language sql stable as 'select v from d where k=$1'", &[]),
        ("create function h2(int) returns int language sql stable as 'select v from d where k=$1 order by v desc limit 5'", &[]),
        ("create function h3(int) returns int language sql stable as 'select v from d where k=$1 order by v offset 1'", &[]),
        ("create function h4(int) returns bigint language sql stable as 'select count(*) from d where k=$1'", &[]),
        ("create function h5(int) returns setof int language sql stable as 'select v from d where k=$1'", &[]),
        ("create function h6(int) returns int language sql stable as 'with x as (select v from d where k=$1) select v from x order by v'", &[]),
        ("create function h7(int) returns int language sql stable as 'select v from u where id=$1'", &[]),
        ("create function h8(int) returns int language sql stable as 'values ($1), (2)'", &[]),
        ("select h(1) is not null, h2(1), h3(1), h4(1), h6(1), h7(1), h8(1)", &["t,1501,1501,2,1,2,1"]),
        ("select sum(h7(a)), count(h7(a)), min(h7(a)), max(h7(a)) from o", &["4002000,2000,2,4000"]),
        ("select sum(h7(c)), count(h7(c)) from o", &["4002000,2000"]),
        ("select count(h(a)), sum(h(a) % 1500) from o", &["1499,1124250"]),
        ("select sum(h2(a)), sum(h3(a)), sum(h4(a)), sum(h6(a)), sum(h8(a)) from o where a > 1300 and a < 1600", &["577100,577100,398,278600,433550"]),
        ("select count(*), sum(x) from o, lateral h5(o.a) x", &["2998,4497000"]),
        ("select count(*) from (select h5(a) from o) s", &["2998"]),
        ("select a, h7(a), h4(a), h2(a) from o where a in (1, 1499, 1500, 1999) order by a", &["1,2,2,1501", "1499,2998,2,2999", "1500,3000,0,NULL", "1999,3998,0,NULL"]),
        ("select sum((select v from u where u.id = o.a)), sum((select v from u where u.id = o.b)), sum((select v from u where u.id = o.c)) from o", &["4002000,4002000,4002000"]),
        ("select sum((select v from d where d.k = o.a)) from o", &["!21000"]),
        ("select count(*), sum(x.v) from o left join lateral (select v from d where d.k = o.a) x on true", &["3499,4497000"]),
        ("select count(*), sum(x.v) from o left join lateral (select v from d where d.k = o.a order by v desc limit 1) x on true", &["2000,3372750"]),
        ("insert into o values (null, null, null)", &[]),
        ("select count(*), count(x.v) from o left join lateral (select v from u where u.id = o.a) x on true", &["2001,2000"]),
        ("select h7(a) from o where a is null", &["NULL"]),
    ])
    .await;
}

/// `CREATE FUNCTION pg_temp.f()` makes one that is asked for as `pg_temp.f()` alone and goes with the session's temporary things.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_function_of_pg_temp_is_its_sessions_own() {
    agree(&[
        ("create function f() returns int language sql as 'select 1'", &[]),
        ("create function pg_temp.f() returns int language sql as 'select 7'", &[]),
        ("select pg_temp.f()", &["7"]),
        ("select f()", &["1"]),
        ("select pg_temp.f() + 1, public.f()", &["8,1"]),
        ("create function pg_temp.g(a int) returns int language plpgsql as $$ declare b int; begin b := a + 1; return b; end $$", &[]),
        ("select pg_temp.g(1)", &["2"]),
        ("create temp table p2(a int)", &[]),
        ("insert into p2 values (1), (5)", &[]),
        ("select a, pg_temp.g(a) from p2 order by a", &["1,2", "5,6"]),
        ("create or replace function pg_temp.g(a int) returns int language plpgsql as $$ begin return a + 100; end $$", &[]),
        ("select pg_temp.g(1)", &["101"]),
        ("create function pg_temp.s(n int) returns setof int language sql as 'select generate_series(1, n)'", &[]),
        ("select * from pg_temp.s(2)", &["1", "2"]),
        ("select count(*) from pg_proc where proname = 'f' and pronamespace = 'public'::regnamespace", &["1"]),
        ("drop function pg_temp.g(int)", &[]),
        ("select pg_temp.g(1)", &["!42883"]),
        ("drop function pg_temp.g(int)", &["!42883"]),
        ("drop function if exists pg_temp.g(int)", &[]),
        ("insert into pg_temp.p2 (a) values (9)", &[]),
        ("select max(a) from pg_temp.p2", &["9"]),
        ("discard temp", &[]),
        ("select pg_temp.f()", &["!42883"]),
        ("select * from pg_temp.f()", &["!42883"]),
        ("select 1 where pg_temp.f() = 7", &["!42883"]),
        ("select f()", &["1"]),
        ("drop function f()", &[]),
    ])
    .await;
}

/// What tells one function from another of its name: an enum type from text,
/// one of `pg_temp` from a public one; and the first row of a body of several
/// queries.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_function_is_told_by_an_enum_and_by_its_schema() {
    agree(&[
        ("create type mood as enum ('sad', 'ok')", &[]),
        ("create table tm(id int, m mood)", &[]),
        ("insert into tm values (1, 'ok')", &[]),
        ("create function f1(m mood, n int) returns text language sql as $$select 'mood,int'$$", &[]),
        ("create function f1(m mood, n text) returns text language sql as $$select 'mood,text'$$", &[]),
        ("create function f2(m mood) returns text language sql as $$select 'mood'$$", &[]),
        ("create function f2(m text) returns text language sql as $$select 'text'$$", &[]),
        ("select f1(m, 1), f1(m, 'a'::text), f2(m), f2('ok'), f2('ok'::mood), f2('x'::text) from tm", &["mood,int,mood,text,mood,text,mood,text"]),
        ("create function pt(a anyelement) returns text language sql as $$select 'public'$$", &[]),
        ("create function pg_temp.pt(a anyelement) returns anyelement language sql as 'select $1'", &[]),
        ("select pg_temp.pt(3), pt(3), pg_temp.pt('q'::text)", &["3,public,q"]),
        ("create function pg_temp.po(a int) returns text language sql as $$select 'int'$$", &[]),
        ("create function pg_temp.po(a text) returns text language sql as $$select 'text'$$", &[]),
        ("select pg_temp.po(3), pg_temp.po('q'::text)", &["int,text"]),
        ("create function u1() returns int language sql as 'select 7 union all select 8'", &[]),
        ("create function u2() returns bigint language sql as 'select count(*) from tm union all select 5'", &[]),
        ("create function u3() returns int language sql as 'select 1 except select 1'", &[]),
        ("create function u4() returns int language sql as 'select 2 union select 1 order by 1'", &[]),
        ("select u1(), u2(), u3(), u4()", &["7,1,NULL,1"]),
    ])
    .await;
}

/// A column that a query computes tells the function as one of a table does.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_function_is_told_by_a_computed_column() {
    agree(&[
        ("create table t(id int, s text)", &[]),
        ("insert into t values (1, 'a'), (2, 'b')", &[]),
        ("create function fo(int) returns text language sql as $$select 'int'$$", &[]),
        ("create function fo(text) returns text language sql as $$select 'text'$$", &[]),
        ("create function fo(numeric) returns text language sql as $$select 'numeric'$$", &[]),
        ("select fo(x) from (select id + 1.5 as x from t) q", &["numeric", "numeric"]),
        ("select fo(x), fo(y) from (select id + 1 as x, lower(s) as y from t) q", &["int,text", "int,text"]),
        ("select fo(x) from (select length(s) as x from t union all select 3) q", &["int", "int", "int"]),
        ("select fo(sum(x)) from (select id + 1 as x from t) q", &["numeric"]),
        ("select fo(null) from (select id + 1 as x from t) q", &["text", "text"]),
        ("select count(*) from (select id + 1 as x from t) q where fo(x) = 'int'", &["2"]),
        ("update t set s = fo(q.x) from (select id + 1 as x from t) q where q.x = t.id returning t.id, t.s", &["2,int"]),
        ("with q as (select id + 1.5 as y from t where id = 1) update t set s = fo(y) from q where t.id = 1 returning t.s", &["numeric"]),
        ("delete from t using (select id + 7 as x from t) q where fo(q.x) = 'text'", &[]),
        ("select id, s from t order by id", &["1,numeric", "2,int"]),
    ])
    .await;
}

/// A counter of a temporary table that steps its own way begins again with a
/// `TRUNCATE … RESTART IDENTITY`, and commits in a database that has no other
/// sequence and so no rows of any.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_temporary_tables_counter_begins_again_with_no_other_sequence_there() {
    agree(&[
        ("create temp table ic(id int generated by default as identity, x int)", &[]),
        ("alter table ic alter column id set increment by 5", &[]),
        ("insert into ic(x) values (1),(2)", &[]),
        ("select id, x from ic order by id", &["1,1", "6,2"]),
        ("begin", &[]),
        ("truncate ic restart identity", &[]),
        ("insert into ic(x) values (3),(4)", &[]),
        ("commit", &[]),
        ("insert into ic(x) values (5)", &[]),
        ("select id, x from ic order by id", &["1,3", "6,4", "11,5"]),
        ("begin", &[]),
        ("truncate ic restart identity", &[]),
        ("insert into ic(x) values (6)", &[]),
        ("rollback", &[]),
        ("insert into ic(x) values (7)", &[]),
        ("alter table ic alter column id restart with 40", &[]),
        ("insert into ic(x) values (8)", &[]),
        ("select id, x from ic order by id", &["1,3", "6,4", "11,5", "16,7", "40,8"]),
        ("create temp table ic2(id int generated always as identity (start with 10), x int)", &[]),
        ("insert into ic2(x) values (1),(2)", &[]),
        ("truncate ic2", &[]),
        ("insert into ic2(x) values (3)", &[]),
        ("truncate ic, ic2 restart identity", &[]),
        ("insert into ic2(x) values (4),(5)", &[]),
        ("insert into ic(x) values (6)", &[]),
        ("select id, x from ic2 union all select id, x from ic order by 1", &["1,6", "10,4", "11,5"]),
    ])
    .await;
}

/// The query is one of groups, whatever the function makes of its argument.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_aggregate_given_to_a_function_folds_the_rows() {
    agree(&[
        ("create table ut(a int, g int)", &[]),
        ("insert into ut values (1, 1), (2, 1), (3, 2)", &[]),
        ("create function uf(bigint) returns text language sql as $$ select 'n' $$", &[]),
        ("create function uf(bigint, int) returns text language sql as $$ select 'n' || $2 $$", &[]),
        ("create function uv(bigint) returns void language sql as $$ select 1 $$", &[]),
        ("create function up(bigint) returns text language plpgsql as $$ begin return 'p'; end $$", &[]),
        ("create function us(bigint) returns text language sql strict as $$ select 's' $$", &[]),
        ("select uf(sum(a)) from ut", &["n"]),
        ("select uf(sum(a)), uf(sum(a), 3), up(count(*)), us(sum(a)) from ut", &["n,n3,p,s"]),
        ("select uf(sum(a)), us(sum(a)) from ut where a > 9", &["n,NULL"]),
        ("select g, uf(sum(a)) from ut group by g order by g", &["1,n", "2,n"]),
        ("select g from ut group by g having uf(sum(a)) = 'n' order by g", &["1", "2"]),
        ("select uf(sum(a)) from ut union all select 'z'", &["n", "z"]),
        ("select coalesce(uf(sum(a)), 'z') || uf(max(a)) from ut", &["nn"]),
        ("select (select uf(sum(a)) from ut)", &["n"]),
        ("select count(*) from (select uf(sum(a)) from ut) q", &["1"]),
        ("select count(*) from (select uv(sum(a)) from ut) q", &["1"]),
        ("create table un(x text)", &[]),
        ("insert into un select uf(sum(a)) from ut", &[]),
        ("select * from un", &["n"]),
        ("select uf(sum(a) over ()) from ut", &["n", "n", "n"]),
        ("select uf((select sum(a) from ut)) from ut where a = 1", &["n"]),
        ("drop table un, ut", &[]),
    ])
    .await;
}
