//! Which function, constraint and right a name means, and how the catalogues
//! print what is made of them. Every answer is PostgreSQL 18's.

use super::k1_function_tests::agree;

/// `EXCLUDE … DEFERRABLE` is checked as the statement ends, and at COMMIT where it
/// is deferred.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_exclusion_constraint_waits_as_a_key_does() {
    agree(&[
        ("create table ex(id int, a int4range, constraint x exclude using gist (a with &&) deferrable initially deferred)", &[]),
        ("begin", &[]),
        ("insert into ex values (1,'[1,5)')", &[]),
        ("insert into ex values (2,'[2,6)')", &[]),
        ("commit", &["!23P01"]),
        ("select count(*) from ex", &["0"]),
        ("begin", &[]),
        ("insert into ex values (1,'[1,5)')", &[]),
        ("insert into ex values (2,'[2,6)')", &[]),
        ("delete from ex where id = 1", &[]),
        ("commit", &[]),
        ("select * from ex", &["2,[2,6)"]),
        ("begin", &[]),
        ("insert into ex values (3,'[1,4)')", &[]),
        ("set constraints x immediate", &["!23P01"]),
        ("rollback", &[]),
        ("insert into ex values (3,'[1,4)')", &["!23P01"]),
        ("begin", &[]),
        ("insert into ex values (3,'[1,4)')", &[]),
        ("update ex set a = '[10,12)' where id = 3", &[]),
        ("commit", &[]),
        ("select * from ex order by id", &["2,[2,6)", "3,[10,12)"]),
        ("insert into ex values (4, '[20,21)') on conflict do nothing", &["!55000"]),
        ("select pg_get_constraintdef(oid), condeferrable, condeferred from pg_constraint where conrelid = 'ex'::regclass", &["EXCLUDE USING gist (a WITH &&) DEFERRABLE INITIALLY DEFERRED,t,t"]),
        ("create table ey(id int, room int, a int4range, constraint y exclude using gist (room with =, a with &&) where (room > 0) deferrable)", &[]),
        ("insert into ey values (1,1,'[1,3)'), (2,1,'[3,5)'), (3,1,'[5,7)')", &[]),
        ("update ey set a = int4range(lower(a)+1, upper(a)+1)", &[]),
        ("select * from ey order by id", &["1,1,[2,4)", "2,1,[4,6)", "3,1,[6,8)"]),
        ("update ey set a = int4range(lower(a)+1, upper(a)+2)", &["!23P01"]),
        ("insert into ey values (4,1,'[1,4)')", &["!23P01"]),
        ("begin", &[]),
        ("set constraints y deferred", &[]),
        ("insert into ey values (4,1,'[1,4)')", &[]),
        ("update ey set room = 0 where id = 4", &[]),
        ("commit", &[]),
        ("select * from ey where id = 4", &["4,0,[1,4)"]),
        ("select pg_get_constraintdef(oid), condeferrable, condeferred from pg_constraint where conrelid = 'ey'::regclass", &["EXCLUDE USING gist (room WITH =, a WITH &&) WHERE ((room > 0)) DEFERRABLE,t,f"]),
        ("create table ez(a int, constraint z exclude using gist (a with <>) deferrable initially deferred)", &[]),
        ("begin", &[]),
        ("insert into ez values (1)", &[]),
        ("insert into ez values (2)", &[]),
        ("commit", &["!23P01"]),
        ("begin", &[]),
        ("insert into ez values (1)", &[]),
        ("insert into ez values (2)", &[]),
        ("delete from ez where a = 2", &[]),
        ("commit", &[]),
        ("select * from ez", &["1"]),
        ("create table e0(a int4range, exclude using gist (a with &&) not deferrable initially deferred)", &["!42601"]),
        ("alter table ex drop constraint x", &[]),
        ("alter table ex add constraint x2 exclude using gist (a with &&) deferrable", &[]),
        ("select conname, condeferrable, condeferred from pg_constraint where conrelid = 'ex'::regclass", &["x2,t,f"]),
    ])
    .await;
}

/// `GET DIAGNOSTICS … = PG_CONTEXT`: the bodies under way, the innermost first.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_body_tells_where_it_was_called() {
    agree(&[
        ("create function pc(x int) returns text language plpgsql as $$\ndeclare a text;\nbegin\n  get diagnostics a = pg_context;\n  return a;\nend $$", &[]),
        ("select pc(1)", &["PL/pgSQL function pc(integer) line 4 at GET DIAGNOSTICS"]),
        ("create function pc2(x int) returns text language plpgsql as $$\ndeclare b text;\nbegin\n  if x > 0 then\n    b := pc(x);\n  end if;\n  return b;\nend $$", &[]),
        ("select pc2(1)", &["PL/pgSQL function pc(integer) line 4 at GET DIAGNOSTICS", "PL/pgSQL function pc2(integer) line 5 at assignment"]),
        ("create function pc3() returns text language plpgsql as $$\ndeclare b text;\nbegin\n  select pc2(1) into b;\n  return b;\nend $$", &[]),
        ("select pc3()", &["PL/pgSQL function pc(integer) line 4 at GET DIAGNOSTICS", "PL/pgSQL function pc2(integer) line 5 at assignment", "SQL statement \"select pc2(1)\"", "PL/pgSQL function pc3() line 4 at SQL statement"]),
        ("select pc(1)", &["PL/pgSQL function pc(integer) line 4 at GET DIAGNOSTICS"]),
        ("create function pcs() returns text language plpgsql as $$\ndeclare a text;\nbegin\n  get stacked diagnostics a = pg_context;\n  return a;\nend $$", &[]),
    ])
    .await;
}

/// A body whose last block has no END, or more after it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_body_that_does_not_end_is_refused_where_it_is_written() {
    agree(&[
        ("create function b1() returns int language plpgsql as 'begin return 1 end'", &["!42601"]),
        ("create function b1() returns int language plpgsql as 'begin return 1 end;'", &["!42601"]),
        ("create function b1() returns int language plpgsql as 'begin return 1;'", &["!42601"]),
        ("create function b1() returns int language plpgsql as 'begin return 1; end loop;'", &["!42601"]),
        ("create function b1() returns int language plpgsql as 'begin begin return 1; end'", &["!42601"]),
        ("create function b1() returns int language plpgsql as 'begin return 1; end; return 2;'", &["!42601"]),
        ("create function b1() returns int language plpgsql as 'begin perform 1 end; return 1; end'", &[]),
        ("create function b2() returns int language plpgsql as '<<b>> begin return 1; exception when others then return 2; end b;'", &[]),
        ("create function b3() returns int language plpgsql as 'begin if true then return case when true then 1 else 2 end; end if; end'", &[]),
        ("create function b4() returns int language plpgsql as 'begin begin end; return 3; end'", &[]),
        ("select b1(), b2(), b3(), b4()", &["1,1,1,3"]),
    ])
    .await;
}

/// `ALIAS FOR $0`, which only a function of a polymorphic result has.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_result_of_a_polymorphic_function_has_a_name() {
    agree(&[
        ("create function r1(x anyelement) returns anyelement language plpgsql as $$ declare a alias for $0; begin a := x; return a; end $$", &[]),
        ("select r1(5), r1('q'::text)", &["5,q"]),
        ("create function r2(x anyelement, y anyelement) returns anyarray language plpgsql as $$ declare a alias for $0; b alias for a; begin b := array[y, x]; return a; end $$", &[]),
        ("select r2(5, 6)", &["{6,5}"]),
        ("create function r3(x int) returns int language plpgsql as $$ declare a alias for $0; begin return 1; end $$", &["!42704"]),
    ])
    .await;
}

/// A declaration, a view and a policy call the function that their call meant
/// when it was written, also where another of its name is made later.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_is_kept_calls_the_function_it_was_made_with() {
    agree(&[
        ("create type mood as enum ('sad', 'ok')", &[]),
        ("create function k(int) returns text language sql immutable as $$select 'int'$$", &[]),
        ("create function k(text) returns text language sql immutable as $$select 'text'$$", &[]),
        ("create function k(mood) returns text language sql immutable as $$select 'mood'$$", &[]),
        ("create table kt(a int, b text, m mood, ga text generated always as (k(a)) stored, gb text generated always as (k(b)) stored, gm text generated always as (k(m)) stored, da text default k(1), db text default k('x'::text), check (k(a) = 'int'), check (k(b) <> 'int'))", &[]),
        ("insert into kt(a, b, m) values (1, 'x', 'ok')", &[]),
        ("select ga, gb, gm, da, db from kt", &["int,text,mood,int,text"]),
        ("alter table kt add column gc text generated always as (k(b) || k(a)) stored", &[]),
        ("alter table kt add constraint kc check (k(b) = 'text')", &[]),
        ("create unique index ku on kt ((k(b)), a)", &[]),
        ("insert into kt(a, b) values (1, 'y')", &["!23505"]),
        ("create view kv as select k(a) as x, k(b) as y, k(m) from kt", &[]),
        ("create function k(numeric) returns text language sql immutable as $$select 'numeric'$$", &[]),
        ("create function k(varchar) returns text language sql immutable as $$select 'varchar'$$", &[]),
        ("insert into kt(a, b) values (2, 'y')", &[]),
        ("select ga, gb, gm, da, db, gc from kt where a = 2", &["int,text,mood,int,text,textint"]),
        ("select * from kv where x = 'int' order by 3", &["int,text,mood", "int,text,mood"]),
        ("select pg_get_expr(adbin, adrelid) from pg_attrdef where adrelid = 'kt'::regclass order by adnum limit 3", &["k(a)", "k(b)", "k(m)"]),
        ("drop function k(numeric)", &[]),
        ("drop function k(text)", &["!2BP01"]),
        ("drop function k(int)", &["!2BP01"]),
        ("drop function k(mood)", &["!2BP01"]),
        ("drop view kv", &[]),
        ("drop function k(mood)", &["!2BP01"]),
        ("drop function k(int) cascade", &[]),
        ("select column_name from information_schema.columns where table_name = 'kt' order by ordinal_position", &["a", "b", "m", "gb", "gm", "da", "db"]),
        ("insert into kt(a, b) values (1, 'x')", &["!23505"]),
        ("select a, b, gb, da, db from kt where a = 1 order by b", &["1,x,text,int,text"]),
    ])
    .await;
}

/// One made with the only function of its name, and another made afterwards.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_call_of_the_only_function_stays_with_it() {
    agree(&[
        ("create function s(int) returns text language sql immutable as $$select 'int'$$", &[]),
        ("create table st(a bigint, b int, v text default s(3), c text generated always as (s(b)) stored)", &[]),
        ("create view sv as select s(b) from st", &[]),
        ("create function s(bigint) returns text language sql immutable as $$select 'bigint'$$", &[]),
        ("create function s(text) returns text language sql immutable as $$select 'text'$$", &[]),
        ("insert into st(a, b) values (1, 2)", &[]),
        ("select v, c from st", &["int,int"]),
        ("select * from sv", &["int"]),
        ("create or replace function s(int) returns text language sql immutable as $$select 'int2'$$", &[]),
        ("insert into st(a, b) values (2, 2)", &[]),
        ("select v, c from st where a = 2", &["int2,int2"]),
        ("drop function s(text)", &[]),
        ("drop function s(bigint)", &[]),
        ("drop function s(int)", &["!2BP01"]),
        ("drop function s(int) cascade", &[]),
        ("select column_name, column_default from information_schema.columns where table_name = 'st'", &["a,NULL", "b,NULL", "v,NULL"]),
    ])
    .await;
}

/// GRANT, REVOKE and COMMENT name one function of several by its types, and a
/// write asks for the right to the one that is called.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_right_is_that_of_the_function_meant() {
    agree(&[
        ("create role o1_ru", &[]),
        ("create function r2(int) returns int language sql immutable as 'select $1'", &[]),
        ("create function r2(text) returns int language sql immutable as 'select 2'", &[]),
        ("grant execute on function r2 to o1_ru", &["!42725"]),
        ("revoke execute on function r2 from public", &["!42725"]),
        ("grant execute on routine r2 to o1_ru", &["!42725"]),
        ("comment on function r2 is 'x'", &["!42725"]),
        ("drop function r2", &["!42725"]),
        ("alter function r2 owner to o1_ru", &["!42725"]),
        ("revoke execute on function r2(text) from public", &[]),
        ("create table rt(a int, b text, check (r2(a) > 0))", &[]),
        ("create table rs(a int, b text, check (r2(b) > 0))", &[]),
        ("grant all on rt, rs to o1_ru", &[]),
        ("alter function r2(int) owner to o1_ru", &[]),
        ("set role o1_ru", &[]),
        ("comment on function r2(int) is 'mine'", &[]),
        ("comment on function r2(text) is 'not mine'", &["!42501"]),
        ("insert into rt values (1, 'x')", &[]),
        ("insert into rs values (1, 'x')", &["!42501"]),
        ("grant execute on function r2(text) to o1_ru", &["!42501"]),
        ("reset role", &[]),
        ("select obj_description('r2(int)'::regprocedure)", &["mine"]),
        ("drop table rt, rs", &[]),
        ("drop function r2(int)", &[]),
        ("drop function r2(text)", &[]),
        ("drop role o1_ru", &[]),
    ])
    .await;
}
