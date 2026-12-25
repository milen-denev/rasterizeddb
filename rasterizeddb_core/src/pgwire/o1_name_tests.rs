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

/// A temporary table takes a `NOT ENFORCED` constraint, a partition has its
/// parent's, and `LIKE` copies a check.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_check_that_is_not_enforced_goes_where_the_table_does() {
    agree(&[
        ("create temp table nt(a int check (a > 0) not enforced, b int)", &[]),
        ("alter table nt add check (b > 1) not enforced", &[]),
        ("select conname, pg_get_constraintdef(oid), conenforced from pg_constraint where conrelid = 'nt'::regclass order by conname collate \"C\"", &["nt_a_check,CHECK ((a > 0)) NOT ENFORCED,f", "nt_b_check,CHECK ((b > 1)) NOT ENFORCED,f"]),
        ("insert into nt values (-1, -1)", &[]),
        ("alter table nt rename column b to c", &[]),
        ("alter table nt drop constraint nt_a_check", &[]),
        ("select conname, pg_get_constraintdef(oid) from pg_constraint where conrelid = 'nt'::regclass", &["nt_b_check,CHECK ((c > 1)) NOT ENFORCED"]),
        ("create table np(a int, b int) partition by range (a)", &[]),
        ("create table np1 partition of np for values from (0) to (10)", &[]),
        ("alter table np add constraint p1 check (b > 0) not enforced", &[]),
        ("select conrelid::regclass, conname, pg_get_constraintdef(oid) from pg_constraint where contype = 'c' and conrelid in ('np'::regclass, 'np1'::regclass) order by conrelid::regclass::text collate \"C\", conname collate \"C\"", &["np,p1,CHECK ((b > 0)) NOT ENFORCED", "np1,p1,CHECK ((b > 0)) NOT ENFORCED"]),
        ("alter table np1 drop constraint p1", &["!42P16"]),
        ("alter table np1 rename constraint p1 to q", &["!42P16"]),
        ("alter table np1 add constraint p1 check (b > 1)", &["!42710"]),
        ("create table np2(a int, b int)", &[]),
        ("alter table np attach partition np2 for values from (10) to (20)", &["!42804"]),
        ("alter table np2 add constraint p1 check (b > 1) not enforced", &[]),
        ("alter table np attach partition np2 for values from (10) to (20)", &["!42804"]),
        ("alter table np2 drop constraint p1", &[]),
        ("alter table np2 add constraint p1 check (b > 0) not enforced", &[]),
        ("alter table np attach partition np2 for values from (10) to (20)", &[]),
        ("alter table np rename column b to bb", &[]),
        ("alter table np rename constraint p1 to p2", &[]),
        ("select conrelid::regclass, conname, pg_get_constraintdef(oid) from pg_constraint where contype = 'c' and conrelid in ('np'::regclass, 'np1'::regclass, 'np2'::regclass) order by conrelid::regclass::text collate \"C\", conname collate \"C\"", &["np,p2,CHECK ((bb > 0)) NOT ENFORCED", "np1,p2,CHECK ((bb > 0)) NOT ENFORCED", "np2,p2,CHECK ((bb > 0)) NOT ENFORCED"]),
        ("alter table np detach partition np1", &[]),
        ("alter table np drop constraint p2", &[]),
        ("select conrelid::regclass, conname, pg_get_constraintdef(oid) from pg_constraint where contype = 'c' and conrelid in ('np'::regclass, 'np1'::regclass, 'np2'::regclass) order by conrelid::regclass::text collate \"C\", conname collate \"C\"", &["np1,p2,CHECK ((bb > 0)) NOT ENFORCED"]),
        ("alter table np1 drop constraint p2", &[]),
        ("create table ls(a int constraint c1 check (a > 0) not enforced, b int check (b > 0))", &[]),
        ("create table l1 (like ls including constraints)", &[]),
        ("create table l2 (like ls)", &[]),
        ("create temp table l3 (like ls including all)", &[]),
        ("select conrelid::regclass, conname, pg_get_constraintdef(oid) from pg_constraint where contype = 'c' and conrelid in ('l1'::regclass, 'l2'::regclass, 'l3'::regclass) order by conrelid::regclass::text collate \"C\", conname collate \"C\"", &["l1,c1,CHECK ((a > 0)) NOT ENFORCED", "l1,ls_b_check,CHECK ((b > 0))", "l3,c1,CHECK ((a > 0)) NOT ENFORCED", "l3,ls_b_check,CHECK ((b > 0))"]),
    ])
    .await;
}

/// One given no name is called after the table the session wrote.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_constraint_of_a_temporary_table_by_its_name() {
    agree(&[
        ("create temp table x(a int check (a > 0), b int unique)", &[]),
        ("alter table x drop constraint x_a_check", &[]),
        ("insert into x values (-1, 1)", &[]),
        ("alter table x rename constraint x_b_key to y", &[]),
        ("select conname from pg_constraint where conrelid = 'x'::regclass", &["y"]),
        ("alter table x drop constraint y", &[]),
        ("alter table x drop constraint if exists y", &[]),
        ("alter table x drop constraint y", &["!42704"]),
    ])
    .await;
}

/// `a int CONSTRAINT n PRIMARY KEY`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_key_written_on_its_column_keeps_its_name() {
    agree(&[
        ("create table n1(a int constraint n1x primary key, b text constraint n1u unique not null, c int unique)", &[]),
        ("select conname, pg_get_constraintdef(oid) from pg_constraint where conrelid = 'n1'::regclass and contype <> 'n' order by conname collate \"C\"", &["n1_c_key,UNIQUE (c)", "n1u,UNIQUE (b)", "n1x,PRIMARY KEY (a)"]),
        ("insert into n1 values (1, 'x', 1)", &[]),
        ("insert into n1 values (1, 'y', 2)", &["!23505"]),
        ("insert into n1 values (1, 'y', 2) on conflict on constraint n1x do update set c = 9", &[]),
        ("select * from n1", &["1,x,9"]),
        ("create table n1c(a int references n1, b text references n1(b))", &[]),
        ("insert into n1c values (2, 'x')", &["!23503"]),
        ("alter table n1 drop constraint n1u cascade", &[]),
        ("alter table n1 drop constraint n1x cascade", &[]),
        ("insert into n1 values (1, 'x', 3)", &[]),
    ])
    .await;
}

/// `LIKE … INCLUDING INDEXES` copies `INCLUDE`, the name of an unnamed key has the
/// columns, and a dropped one takes the index along.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_an_index_includes_goes_with_it() {
    agree(&[
        ("create table j(a int, b int, c int, d int, unique (d) include (c))", &[]),
        ("create index on j (a) include (b, c)", &[]),
        ("alter table j add constraint jp primary key (a) include (c)", &[]),
        ("alter table j add unique (b) include (a)", &[]),
        ("create index j_part on j (b) include (d) where a > 0", &[]),
        ("create table k (like j including all)", &[]),
        ("select indexrelid::regclass, pg_get_indexdef(indexrelid) from pg_index where indrelid = 'k'::regclass order by indexrelid::regclass::text collate \"C\"", &["k_a_b_c_idx,CREATE INDEX k_a_b_c_idx ON public.k USING btree (a) INCLUDE (b, c)", "k_b_a_key,CREATE UNIQUE INDEX k_b_a_key ON public.k USING btree (b) INCLUDE (a)", "k_b_d_idx,CREATE INDEX k_b_d_idx ON public.k USING btree (b) INCLUDE (d) WHERE (a > 0)", "k_d_c_key,CREATE UNIQUE INDEX k_d_c_key ON public.k USING btree (d) INCLUDE (c)", "k_pkey,CREATE UNIQUE INDEX k_pkey ON public.k USING btree (a) INCLUDE (c)"]),
        ("select conname, pg_get_constraintdef(oid) from pg_constraint where conrelid = 'k'::regclass and contype <> 'n' order by conname collate \"C\"", &["k_b_a_key,UNIQUE (b) INCLUDE (a)", "k_d_c_key,UNIQUE (d) INCLUDE (c)", "k_pkey,PRIMARY KEY (a) INCLUDE (c)"]),
        ("alter table j drop column c", &[]),
        ("select indexrelid::regclass from pg_index where indrelid = 'j'::regclass order by indexrelid::regclass::text collate \"C\"", &["j_b_a_key", "j_part"]),
        ("alter table j drop column d", &[]),
        ("select indexrelid::regclass from pg_index where indrelid = 'j'::regclass order by indexrelid::regclass::text collate \"C\"", &["j_b_a_key"]),
    ])
    .await;
}

/// Under the name `ALTER INDEX … RENAME` gives it too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_constraint_keeps_its_comment() {
    agree(&[
        ("create table ci(a int constraint cik primary key, b int constraint ciu unique)", &[]),
        ("comment on constraint cik on ci is 'k'", &[]),
        ("comment on constraint ciu on ci is 'u'", &[]),
        ("alter index cik rename to cik2", &[]),
        ("alter table ci rename constraint ciu to ciu2", &[]),
        ("select conname, obj_description(oid) from pg_constraint where conrelid = 'ci'::regclass and contype <> 'n' order by conname collate \"C\"", &["cik2,k", "ciu2,u"]),
    ])
    .await;
}

/// `ALTER DEFAULT PRIVILEGES … IN SCHEMA` adds to the role's own.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_default_privilege_of_a_schema_is_kept_apart() {
    agree(&[
        ("create role o1_da", &[]),
        ("create role o1_db", &[]),
        ("alter default privileges in schema public grant select on tables to o1_da", &[]),
        ("alter default privileges grant select, insert on tables to o1_db", &[]),
        ("alter default privileges in schema public grant execute on functions to o1_da", &[]),
        ("alter default privileges in schema public revoke execute on functions from public", &[]),
        ("create function dpg() returns int language sql as 'select 1'", &[]),
        ("select has_function_privilege('o1_db', 'dpg()', 'execute')", &["t"]),
        ("alter default privileges revoke execute on functions from public", &[]),
        ("alter default privileges in schema public, public revoke select on tables from o1_db", &[]),
        ("select defaclnamespace <> 0, defaclobjtype, array_to_string(defaclacl, ',') like '%o1_da=%', array_to_string(defaclacl, ',') like '%o1_db=%', cardinality(defaclacl) from pg_default_acl order by 1, 2", &["f,f,f,f,1", "f,r,f,t,2", "t,f,t,f,1", "t,r,t,f,1"]),
        ("create table dp1(a int)", &[]),
        ("select has_table_privilege('o1_da', 'dp1', 'select'), has_table_privilege('o1_db', 'dp1', 'select'), has_table_privilege('o1_db', 'dp1', 'insert')", &["t,t,t"]),
        ("create function dpf() returns int language sql as 'select 1'", &[]),
        ("select has_function_privilege('o1_da', 'dpf()', 'execute'), has_function_privilege('o1_db', 'dpf()', 'execute')", &["t,f"]),
        ("alter default privileges in schema public grant execute on functions to public", &[]),
        ("create function dph() returns int language sql as 'select 1'", &[]),
        ("select has_function_privilege('o1_db', 'dph()', 'execute')", &["t"]),
        ("alter default privileges in schema public grant usage on schemas to o1_da", &["!0LP01"]),
        ("drop table dp1", &[]),
        ("drop owned by o1_da, o1_db", &[]),
        ("select count(*) from pg_default_acl where array_to_string(defaclacl, ',') like '%o1_d%'", &["0"]),
        ("drop role o1_da, o1_db", &[]),
        ("alter default privileges grant execute on functions to public", &[]),
        ("alter default privileges in schema public revoke execute on functions from public", &[]),
    ])
    .await;
}

/// A cast, `max`, `greatest` and a function's value, not a column alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_enum_expression_chooses_the_function_of_its_type() {
    agree(&[
        ("create type mood as enum ('sad', 'ok', 'happy')", &[]),
        ("create domain dmood as mood check (value <> 'sad')", &[]),
        ("create function fm(mood) returns text language sql as 'select ''mood'''", &[]),
        ("create function fm(text) returns text language sql as 'select ''text'''", &[]),
        ("create table em(m mood, d dmood, t text)", &[]),
        ("insert into em values ('ok', 'happy', 'x')", &[]),
        ("insert into em values ('ok', 'sad', 'x')", &["!23514"]),
        ("select fm(m), fm(d), fm(t), fm('ok'), fm('ok'::mood) from em", &["mood,mood,text,text,mood"]),
        ("select fm(coalesce(m, 'sad')), fm(case when t = 'x' then m else 'sad' end), fm(greatest(m, 'ok')), fm(nullif(m, 'sad')) from em", &["mood,mood,mood,mood"]),
        ("select fm((select m from em)), fm(max(m)), fm(min(m)) from em", &["mood,mood,mood"]),
        ("create function gm() returns mood language sql as $$select 'ok'::mood$$", &[]),
        ("select fm(gm())", &["mood"]),
        ("select fm(x) from (select m as x from em) s", &["mood"]),
        ("with c as (select max(m) as x from em) select fm(x) from c", &["mood"]),
        ("select fm(x) from (select d as x from em union all select m from em) s", &["mood", "mood"]),
        ("select t from em where fm(greatest(m, 'ok')) = 'mood'", &["x"]),
        ("create function hm(x mood) returns text language plpgsql as $$ begin return fm(x); end $$", &[]),
        ("select hm('ok')", &["mood"]),
        ("create function hs(x mood) returns text language sql as $$ select fm(x) $$", &[]),
        ("select hs('ok')", &["mood"]),
    ])
    .await;
}
