//! Statements over the schema that were accepted without acting, or refused
//! where PostgreSQL takes them. Every answer is PostgreSQL 18's; a refusal is
//! compared by its code and as much of its message as is written here.

use super::r15_tempview_tests::in_order;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_index_is_dropped_by_its_own_name() {
    let left = "A select indexname from pg_indexes where tablename = 'ix' order by 1";
    in_order(&[""], &[
        ("A create table ix (a int, b int, c text)", ""),
        ("A create table ix2 (a int)", ""),
        ("A create view iv as select a from ix", ""),
        ("A create index on ix (a)", ""),
        ("A create index on ix (a)", ""),
        ("A create unique index on ix (a)", ""),
        ("A create index on ix (a) include (b)", ""),
        ("A create index \"MyIdx\" on ix (b)", ""),
        (left, "MyIdx / ix_a_b_idx / ix_a_idx / ix_a_idx1 / ix_a_idx2"),
        ("A drop index nosuch", "!42704 index \"nosuch\" does not exist"),
        ("A drop index \"IX_A_IDX\"", "!42704 index \"IX_A_IDX\" does not exist"),
        ("A drop index \"myidx\"", "!42704 index \"myidx\" does not exist"),
        ("A drop index ix_a_idx, nosuch", "!42704 index \"nosuch\" does not exist"),
        ("A drop index ix", "!42809 \"ix\" is not an index"),
        ("A drop index if exists iv", "!42809 \"iv\" is not an index"),
        ("A drop index if exists nosuch, ix_a_idx1", ""),
        (left, "MyIdx / ix_a_b_idx / ix_a_idx / ix_a_idx2"),
        ("A create index on ix (a)", ""),
        ("A drop index \"MyIdx\", IX_A_IDX, ix_a_idx1", ""),
        (left, "ix_a_b_idx / ix_a_idx2"),
        ("A create index on iv (a)", "!42809 cannot create index on relation \"iv\""),
        ("A create index ix2 on ix (a)", "!42P07 relation \"ix2\" already exists"),
        ("A alter index ix_a_idx2 rename to ix2", "!42P07 relation \"ix2\" already exists"),
        ("A alter index ix_a_idx2 rename to ix_a_b_idx", "!42P07 relation \"ix_a_b_idx\" already exists"),
        ("A alter index ix_a_idx2 rename to ix_u", ""),
        (left, "ix_a_b_idx / ix_u"),
    ])
    .await;
}

/// Two sessions could not each name an index of their own table alike.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_index_of_a_temporary_table_is_its_sessions() {
    in_order(&[""], &[
        ("A create table p (a int)", ""),
        ("A create index i on p (a)", ""),
        ("A create temp table t (a int)", ""),
        ("B create temp table t (a int)", ""),
        ("A create index i on t (a)", ""),
        ("B create index i on t (a)", ""),
        ("B create index i on t (a)", "!42P07 relation \"i\" already exists"),
        ("A alter index i rename to j", ""),
        ("A create index i on t (a)", ""),
        ("A drop index j", ""),
        ("A drop index j", "!42704 index \"j\" does not exist"),
        // The temporary table's first, then the permanent one's.
        ("A drop index i", ""),
        ("A select tablename from pg_indexes where indexname = 'i'", "p"),
        ("A drop index i", ""),
        ("A drop index i", "!42704 index \"i\" does not exist"),
        ("B drop index i", ""),
    ])
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_views_column_list_names_columns_without_a_name() {
    in_order(&[""], &[
        ("A create view w (a, b) as select 1, 2", ""),
        ("A select b, a from w", "2|1"),
        ("A create view w3 (a) as select 1, 2", ""),
        ("A select a, \"?column?\" from w3", "1|2"),
        ("A create view w4 as select 1, 2", "!42701 column \"?column?\" specified more than once"),
        ("A create table t4 as select 1, 2", "!42701 column \"?column?\" specified more than once"),
        ("A create temp table t4 as select 1, 2", "!42701 column \"?column?\" specified more than once"),
        ("A create table t (a int, b text)", ""),
        ("A insert into t values (1, 'x'), (2, 'y')", ""),
        ("A create view tw (p, q, r) as select a, a, b from t", ""),
        ("A select r, q from tw where p = 2", "y|2"),
        ("A create view m (lo, hi) as select max(a), max(b) from t", ""),
        ("A select hi, lo from m", "y|2"),
        ("A create materialized view mv (a, b) as select 1, 2", ""),
        ("A select * from mv", "1|2"),
        ("A create unlogged view u as select 1", "!42601 views cannot be unlogged"),
        ("A create view u as select 1 into z", "!0A000 views must not contain SELECT INTO"),
    ])
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_recursive_view_reads_itself_in_its_query_alone() {
    in_order(&[""], &[
        ("A create recursive view nums (n) as values (1) union all select n + 1 from nums where n < 5", ""),
        ("A select sum(n) from nums", "15"),
        ("A create or replace recursive view nums (n) as values (1) union all select n + 1 from nums where n < 3", ""),
        ("A select sum(n) from nums", "6"),
        ("A create recursive view two (x, y) as select 1, 2", ""),
        ("A select * from two", "1|2"),
        ("A create recursive view bad as select 1", "!42601"),
        ("A create recursive view bad (n) as select 1 union all select n + 1 from bad where n < 3 with check option", "!0A000 WITH CHECK OPTION not supported"),
        ("A create temp recursive view tn (n) as values (1) union all select n + 1 from tn where n < 5", ""),
        ("A select sum(n) from tn", "15"),
        ("B select sum(n) from tn", "!42P01"),
        ("A create or replace temp recursive view tn (n) as values (1) union all select n + 1 from tn where n < 4", ""),
        ("A select sum(n) from tn", "10"),
        // One replaced by a query of itself is made, and cannot be read.
        ("A create table base (a int)", ""),
        ("A create view x as select a from base", ""),
        ("A create view y as select a from x", ""),
        ("A create or replace view x as select a from x", ""),
        ("A select * from x", "!42P17 infinite recursion detected in rules for relation \"x\""),
        ("A select count(*) from y", "!42P17"),
        ("A drop view x", "!2BP01"),
        ("A create temp view base as select a from base", ""),
        ("A create or replace temp view base as select a from base", ""),
        ("A select * from base", "!42P17 infinite recursion detected in rules for relation \"base\""),
        ("A drop view base", ""),
        ("A select count(*) from base", "0"),
        ("A create or replace view x as select a from base", ""),
        ("A select count(*) from y", "0"),
        ("A create or replace view x as select 'z' as a", "!42P16 cannot change data type of view column \"a\" from integer to text"),
        ("A drop view x cascade", ""),
        ("A create view x as select a from x", "!42P01"),
    ])
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_comment_is_on_what_it_names() {
    let on = |name: &str| format!("A select objsubid, description from pg_description where objoid = '{name}'::regclass order by 1");
    let (of_v, of_t) = (on("v"), on("tt"));
    in_order(&[""], &[
        ("A create table t (a int, b int)", ""),
        ("A create view v as select a, b from t", ""),
        ("A create materialized view mv as select a from t", ""),
        ("A comment on table v is 'x'", "!42809 \"v\" is not a table"),
        ("A comment on view t is 'x'", "!42809 \"t\" is not a view"),
        ("A comment on view mv is 'x'", "!42809 \"mv\" is not a view"),
        ("A comment on table nosuch is 'x'", "!42P01"),
        ("A comment on column v.nosuch is 'x'", "!42703 column \"nosuch\" of relation \"v\" does not exist"),
        ("A comment on view v is 'the view'", ""),
        ("A comment on column v.b is 'second'", ""),
        (&of_v, "0|the view / 2|second"),
        ("A select col_description('v'::regclass, 2)", "second"),
        ("A alter view v rename column b to c", ""),
        (&of_v, "0|the view / 2|second"),
        // Those on a temporary table go with it.
        ("A create temp table tt (a int, b int)", ""),
        ("A comment on table tt is 'mine'", ""),
        ("A comment on column tt.b is 'b of it'", ""),
        ("A comment on column tt.z is 'b of it'", "!42703 column \"z\" of relation \"tt\" does not exist"),
        (&of_t, "0|mine / 2|b of it"),
        ("A begin", ""),
        ("A comment on table tt is null", ""),
        (&of_t, "2|b of it"),
        ("A rollback", ""),
        (&of_t, "0|mine / 2|b of it"),
        ("A drop table tt", ""),
        ("A create temp table tt (a int, b int)", ""),
        (&of_t, ""),
    ])
    .await;
}

/// What was granted on a relation goes on from its next owner, and what
/// either of them held besides is the owner's own.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn grants_follow_the_new_owner() {
    let acl = "A select relacl from pg_class where relname = 'own'";
    in_order(&[""], &[
        ("A create role sa", ""),
        ("A create role sb", ""),
        ("A create role sc", ""),
        ("A create table own (a int)", ""),
        ("A alter table own owner to sa", ""),
        ("A grant select on own to sb", ""),
        ("A grant update, insert on own to sc", ""),
        // A superuser's grant is the owner's.
        (acl, "{sa=arwdDxtm/sa,sb=r/sa,sc=aw/sa}"),
        ("A alter table own owner to sb", ""),
        (acl, "{sb=arwdDxtm/sb,sc=aw/sb}"),
        ("A revoke select on own from sb", ""),
        (acl, "{sb=awdDxtm/sb,sc=aw/sb}"),
        ("A grant select on own to sc", ""),
        // Held by the new owner, it is the owner's again.
        ("A alter table own owner to sc", ""),
        (acl, "{sc=arwdDxtm/sc}"),
        ("A create sequence sq", ""),
        ("A alter sequence sq owner to sa", ""),
        ("A grant usage on sequence sq to sb", ""),
        ("A select relacl from pg_class where relname = 'sq'", "{sa=rwU/sa,sb=U/sa}"),
        ("A reassign owned by sa to sc", ""),
        ("A select relacl from pg_class where relname = 'sq'", "{sc=rwU/sc,sb=U/sc}"),
        ("A create function fo() returns int language sql as 'select 1'", ""),
        ("A alter function fo() owner to sa", ""),
        ("A grant execute on function fo() to sc", ""),
        ("A alter function fo() owner to sc", ""),
        ("A select proacl from pg_proc where proname = 'fo'", "{=X/sc,sc=X/sc}"),
        ("A drop function fo()", ""),
        ("A grant foo on own to sa", "!42601 unrecognized privilege type \"foo\""),
        ("A grant usage on own to sa", "!0LP01 invalid privilege type USAGE for table"),
        ("A revoke select on own from nosuch", "!42704 role \"nosuch\" does not exist"),
        ("A revoke sa from nosuch", "!42704 role \"nosuch\" does not exist"),
        ("A drop owned by nosuch", "!42704 role \"nosuch\" does not exist"),
        ("A drop role sb, nosuch", "!42704 role \"nosuch\" does not exist"),
        ("A drop role sa, sc", "!2BP01 role \"sc\" cannot be dropped"),
        ("A drop role if exists sa, nosuch", ""),
        ("A select rolname from pg_roles where rolname in ('sa', 'sb', 'sc') order by 1", "sb / sc"),
    ])
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copy_names_a_table_and_its_columns() {
    in_order(&[""], &[
        ("A create table cq (a int, b text)", ""),
        ("A create view cv as select * from cq", ""),
        ("A create temp view ctv as select 1 as a", ""),
        ("A create sequence cs", ""),
        ("A copy cv to stdout", "!42809 cannot copy from view \"cv\""),
        ("A copy ctv to stdout", "!42809 cannot copy from view \"ctv\""),
        ("A copy cs to stdout", "!42809 cannot copy from sequence \"cs\""),
        ("A copy cq to stdout with (format csv, force_quote (nosuch))", "!42703 column \"nosuch\" of relation \"cq\" does not exist"),
        ("A copy cq to stdout with (format csv, force_quote (a, a))", "!42701 column \"a\" specified more than once"),
        ("A copy cq (a) to stdout with (format csv, force_quote (b))", "!42P10 FORCE_QUOTE column \"b\" not referenced by COPY"),
        ("A copy (select a as x from cq) to stdout with (format csv, force_quote (a))", "!42703 column \"a\" does not exist"),
        ("A copy cq (a, a) to stdout", "!42701 column \"a\" specified more than once"),
    ])
    .await;
}

/// Each was taken with nothing said, whatever it named.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_form_of_alter_names_what_is_there() {
    in_order(&[""], &[
        ("A create table af (a int primary key, b text, n int generated by default as identity)", ""),
        ("A create table afp (id int primary key)", ""),
        ("A create index afi on af (b)", ""),
        ("A create unique index afu on af (b)", ""),
        ("A alter table af cluster on nosuch", "!42704 index \"nosuch\" for table \"af\" does not exist"),
        ("A alter table af cluster on afi", ""),
        ("A alter table af set with oids", "!42601 syntax error at or near \"with\""),
        ("A alter table af set tablespace nosuch", "!42704 tablespace \"nosuch\" does not exist"),
        ("A alter table af disable rule nosuch", "!42704 rule \"nosuch\" for relation \"af\" does not exist"),
        ("A alter table af no inherit afp", "!42P01 relation \"afp\" is not a parent of relation \"af\""),
        ("A alter table af alter b set storage nosuch", "!22023 invalid storage type \"nosuch\""),
        ("A alter table af alter b set storage external", ""),
        ("A alter table af alter a set storage external", "!0A000 column data type integer can only have storage PLAIN"),
        ("A alter table af alter b set compression nosuch", "!22023 invalid compression method \"nosuch\""),
        ("A alter table af alter b set (nosuch = 5)", "!22023 unrecognized parameter \"nosuch\""),
        ("A alter table af alter a drop not null", "!42P16 column \"a\" is in a primary key"),
        ("A alter table af alter n drop not null", "!42601 column \"n\" of relation \"af\" is an identity column"),
        ("A alter table af set (fillfactor = 7)", "!22023 value 7 out of bounds for option \"fillfactor\""),
        ("A create table af2 (a int) with (fillfactor = 7)", "!22023 value 7 out of bounds for option \"fillfactor\""),
        ("A alter table af nosuch", "!42601 syntax error at or near \"nosuch\""),
        ("A alter table af add column", "!42601 syntax error at end of input"),
        ("A alter table af * add column c int", ""),
        ("A alter table af add constraint nosuch check (a > 0) not enforced", ""),
        ("A create table af2 (a int references afp (id) not enforced)", ""),
        ("A create table af3 (enforced boolean not null, a int, check (not enforced or a > 0))", ""),
        ("A alter index afi set (fillfactor = 50)", ""),
        ("A alter index afi set (nosuch = 50)", "!22023 unrecognized parameter \"nosuch\""),
        ("A alter index afi set tablespace nosuch", "!42704 tablespace \"nosuch\" does not exist"),
        ("A alter index nosuch set (fillfactor = 50)", "!42P01 relation \"nosuch\" does not exist"),
        ("A alter index afi nosuch", "!42601 syntax error at or near \"nosuch\""),
        ("A create materialized view afm as select 1 as a", ""),
        ("A alter materialized view afm set (fillfactor = 70)", ""),
        ("A alter materialized view afm cluster on nosuch", "!42704 index \"nosuch\" for table \"afm\" does not exist"),
        ("A alter materialized view afm alter column a set statistics 5", ""),
        ("A alter materialized view afm alter column z set statistics 5", "!42703 column \"z\" of relation \"afm\" does not exist"),
        ("A alter materialized view afm nosuch", "!42601 syntax error at or near \"nosuch\""),
    ])
    .await;
}

/// They were refused, or read as a column called `constraint`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_counter_a_foreign_key_and_an_index_are_changed_in_place() {
    in_order(&[""], &[
        ("A create table afp (id int primary key)", ""),
        // (`t` is in the word `ALTER` too.)
        ("A create table t (a int not null, b text, n int generated by default as identity, c int)", ""),
        ("A alter table t alter n restart with 100", ""),
        ("A insert into t (a, b) values (1, 'x') returning n", "100"),
        ("A alter sequence t_n_seq restart with 200", ""),
        ("A insert into t (a, b) values (2, 'y') returning n", "200"),
        ("A alter sequence t_n_seq increment by 5", ""),
        ("A insert into t (a, b) values (5, 'z') returning n", "205"),
        ("A alter table t add foreign key (c) references afp (id)", ""),
        ("A alter table t alter constraint t_c_fkey deferrable initially deferred", ""),
        ("A begin", ""),
        ("A insert into t (a, c) values (3, 9)", ""),
        ("A commit", "!23503 insert or update on table \"t\" violates foreign key constraint \"t_c_fkey\""),
        ("A alter table t alter constraint t_c_fkey not deferrable", ""),
        ("A insert into t (a, c) values (3, 9)", "!23503 insert or update on table \"t\" violates foreign key constraint \"t_c_fkey\""),
        ("A alter table t alter constraint nosuch deferrable", "!42704 constraint \"nosuch\" of relation \"t\" does not exist"),
        ("A create index ti on t (b)", ""),
        ("A create unique index tu on t (b)", ""),
        ("A create unique index tp on t (b) where a > 0", ""),
        ("A alter table t add constraint u unique using index ti", "!42809 \"ti\" is not a unique index"),
        ("A alter table t add constraint u unique using index tp", "!42809 \"tp\" is a partial index"),
        ("A alter table t add constraint u unique using index nosuch", "!42704 index \"nosuch\" does not exist"),
        ("A alter table t add constraint u unique using index tu", ""),
        ("A alter table t alter constraint u deferrable", "!42809 constraint \"u\" of relation \"t\" is not a foreign key constraint"),
        // (`tp` is broken too: the older one is told of, whatever its name.)
        ("A insert into t (a, b) values (4, 'x')", "!23505 duplicate key value violates unique constraint \"u\""),
        ("A alter index u rename to u2", ""),
        ("A insert into t (a, b) values (4, 'x')", "!23505 duplicate key value violates unique constraint \"u2\""),
    ])
    .await;
}

/// What calls a function keeps it, all of it named, and goes with it by
/// `CASCADE`; a view, a policy and an index were left behind, over a function
/// that was no more.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_function_is_dropped_with_what_calls_it() {
    let there = "A select (select count(*) from pg_indexes where tablename = 't') || ' ' || (select count(*) from pg_policies) || ' ' || \
                 (select count(*) from pg_views where schemaname = 'public') || ' ' || \
                 (select count(*) from information_schema.columns where table_name = 't')";
    let used = "!2BP01 cannot drop function f(integer) because other objects depend on it";
    in_order(&[""], &[
        ("A create function f(int) returns int language sql immutable as 'select $1 + 1'", ""),
        ("A create function tf() returns trigger language plpgsql as $$ begin return new; end $$", ""),
        ("A create table t (a int, b int default f(1), g int generated always as (f(a)) stored)", ""),
        ("A create view v as select f(a) as x from t", ""),
        ("A drop function f(int)", used),
        ("A create view v2 as select x from v", ""),
        ("A create index i on t (f(a))", ""),
        ("A create unique index u on t (f(b))", ""),
        ("A create policy p on t using (f(a) > 0)", ""),
        ("A create trigger tg before insert on t for each row execute function tf()", ""),
        ("A drop function tf()", "!2BP01 cannot drop function tf() because other objects depend on it"),
        ("A drop function tf() cascade", ""),
        ("A select count(*) from pg_trigger", "0"),
        ("A drop function f(int) restrict", used),
        (there, "2 1 2 3"),
        ("A begin", ""),
        ("A drop function f(int) cascade", ""),
        (there, "0 0 0 2"),
        ("A rollback", ""),
        (there, "2 1 2 3"),
        ("A drop function f(int) cascade", ""),
        (there, "0 0 0 2"),
        ("A insert into t (a) values (1) returning a, b", "1|NULL"),
        // Each by itself keeps it.
        ("A create function f(int) returns int language sql immutable as 'select $1 + 1'", ""),
        ("A create view v as select f(a) as x from t", ""),
        ("A drop function f(int)", used),
        ("A drop view v", ""),
        ("A create index i on t (f(a))", ""),
        ("A drop function f(int)", used),
        ("A drop index i", ""),
        ("A create policy p on t using (f(a) > 0)", ""),
        ("A drop function f(int)", used),
        ("A drop policy p on t", ""),
        ("A drop function f(int)", ""),
        ("A insert into t (a) values (2) returning a, b", "2|NULL"),
        // An index made after its function changed is of what that gives now.
        ("A create function f(int) returns int language sql immutable as 'select $1 % 1'", ""),
        ("A create unique index u on t (f(a))", "!23505 could not create unique index \"u\""),
        ("A create or replace function f(int) returns int language sql immutable as 'select $1 + 1'", ""),
        ("A create unique index u on t (f(a))", ""),
        ("A insert into t (a) values (1)", "!23505 duplicate key value violates unique constraint \"u\""),
        ("A drop index u", ""),
        ("A alter function f(int) rename to f2", ""),
        ("A drop function f2(int)", ""),
        // And a type the functions that are declared with it.
        ("A create type en as enum ('x', 'y')", ""),
        ("A create function fe(en) returns int language sql as 'select 1'", ""),
        ("A create view ve as select fe('x') as x", ""),
        ("A drop type en", "!2BP01 cannot drop type en because other objects depend on it"),
        ("A drop type en cascade", ""),
        ("A select count(*) from pg_proc where proname = 'fe'", "0"),
        ("A select * from ve", "!42P01 relation \"ve\" does not exist"),
    ])
    .await;
}

/// `psql`'s `\d` of a table with a trigger was refused over the part of its
/// query about partitions.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn psql_reads_a_tables_triggers() {
    in_order(&[""], &[
        ("A create table t (a int)", ""),
        ("A create function tf() returns trigger language plpgsql as $$ begin return new; end $$", ""),
        ("A create trigger tg before insert on t for each row execute function tf()", ""),
        (
            "A SELECT t.tgname, t.tgenabled, t.tgisinternal,\n  CASE WHEN t.tgparentid != 0 THEN\n    (SELECT u.tgrelid::pg_catalog.regclass\n     \
             FROM pg_catalog.pg_trigger AS u,\n          pg_catalog.pg_partition_ancestors(t.tgrelid) WITH ORDINALITY AS a(relid, depth)\n     \
             WHERE u.tgname = t.tgname AND u.tgrelid = a.relid\n           AND u.tgparentid = 0\n     ORDER BY a.depth LIMIT 1)\n  END AS parent\n\
             FROM pg_catalog.pg_trigger t\nWHERE (NOT t.tgisinternal OR (t.tgisinternal AND t.tgenabled = 'D'))\nORDER BY 1",
            "tg|O|f|NULL",
        ),
    ])
    .await;
}

/// The actions of one `ALTER TABLE` are done in PostgreSQL's order, and a
/// partial unique index is asked only of the rows it holds.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_type_is_changed_under_what_reads_the_column() {
    let rows = "A select u from pb order by id";
    in_order(&[""], &[
        ("A create table pa (id int primary key, u int, s text)", ""),
        ("A insert into pa values (1, 5, 'a'), (2, 5, 'b'), (3, 7, 'c')", ""),
        ("A create unique index pu on pa (u) where s = 'a'", ""),
        ("A alter table pa alter u type bigint", ""),
        ("A alter table pa alter u type text using u::text", ""),
        ("A alter table pa alter u type int using u::int", ""),
        ("A insert into pa values (4, 5, 'a')", "!23505 duplicate key value violates unique constraint \"pu\""),
        ("A insert into pa values (4, 5, 'z')", ""),
        ("A insert into pa values (5, 8, 'a')", ""),
        ("A alter table pa alter u type int using 1", "!23505"),
        ("A select u from pa where id = 5", "8"),
        ("A create table pb (id int primary key, u int, s text)", ""),
        ("A insert into pb values (1, 5, 'a'), (2, 6, 'b'), (3, 7, 'c')", ""),
        ("A create function h(int) returns int language sql immutable as 'select $1 * 2'", ""),
        ("A alter table pb add constraint c2 check (h(u) < 50), alter u type int using h(u)", ""),
        (rows, "10 / 12 / 14"),
        ("A alter table pb drop constraint c2, add constraint c5 check (u > 15), alter u type int using u + 100", ""),
        (rows, "110 / 112 / 114"),
        ("A alter table pb add constraint c6 check (u > 115), alter u type int using u - 1", "!23514"),
        (rows, "110 / 112 / 114"),
        ("A alter table pb add constraint c7 check (s > 5), alter s type int using ascii(s)", ""),
        ("A select s from pb order by id", "97 / 98 / 99"),
        ("A insert into pb values (4, 116, 5)", "!23514"),
    ])
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn what_a_table_keeps_names_its_columns() {
    let missing = "!42703 column \"nosuch\" does not exist";
    in_order(&[""], &[
        ("A create table n1 (a int, check (nosuch > 0))", missing),
        ("A create table n1 (a int, b int generated always as (nosuch + 1) stored)", missing),
        ("A create table n1 (date date, text text, value int, check (value > 0), check (text <> ''), check (date > '2000-01-01'))", ""),
        ("A insert into n1 values ('2001-01-01', 'x', 1)", ""),
        ("A insert into n1 values ('2001-01-01', '', 1)", "!23514"),
        ("A insert into n1 values ('1999-01-01', 'x', 1)", "!23514"),
        ("A alter table n1 add check (nosuch > 0)", missing),
        ("A alter table n1 add column c int generated always as (nosuch + 1) stored", missing),
        ("A create index on n1 (nosuch)", missing),
        ("A create index on n1 ((nosuch + 1))", missing),
        ("A create index on n1 (value) where nosuch > 0", missing),
        ("A create index on n1 (value) where text = 'x'", ""),
    ])
    .await;
}

/// Statements that name a relation of another kind, `IF EXISTS` or not.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_statement_is_for_its_kind_of_relation() {
    in_order(&[""], &[
        ("A create table xx (a int)", ""),
        ("A create view xv as select a from xx", ""),
        ("A create materialized view xm as select 1 as a", ""),
        ("A create sequence sq", ""),
        ("A create index xi on xx (a)", ""),
        ("A drop table xv", "!42809 \"xv\" is not a table"),
        ("A drop table xm", "!42809 \"xm\" is not a table"),
        ("A drop table sq", "!42809 \"sq\" is not a table"),
        ("A drop table xi", "!42809 \"xi\" is not a table"),
        ("A drop view xx", "!42809 \"xx\" is not a view"),
        ("A drop view if exists nosuch, xx", "!42809 \"xx\" is not a view"),
        ("A drop view xm", "!42809 \"xm\" is not a view"),
        ("A drop view sq", "!42809 \"sq\" is not a view"),
        ("A drop materialized view xv", "!42809 \"xv\" is not a materialized view"),
        ("A drop sequence xx", "!42809 \"xx\" is not a sequence"),
        ("A drop sequence if exists xv", "!42809 \"xv\" is not a sequence"),
        ("A drop index xx", "!42809 \"xx\" is not an index"),
        ("A alter view if exists xx rename to y", "!42809 \"xx\" is not a view"),
        ("A alter table xv add column b int", "!42809 ALTER action ADD COLUMN cannot be performed on relation \"xv\""),
        ("A alter view xv add column b int", "!42809 ALTER action ADD COLUMN cannot be performed on relation \"xv\""),
        ("A alter table xv alter a type text", "!42809 ALTER action ALTER COLUMN ... SET DATA TYPE cannot be performed on relation \"xv\""),
        ("A alter table xv add check (a > 0)", "!42809 ALTER action ADD CONSTRAINT cannot be performed on relation \"xv\""),
        ("A alter table xm drop column a", "!42809 ALTER action DROP COLUMN cannot be performed on relation \"xm\""),
        ("A alter table sq add column b int", "!42809 ALTER action ADD COLUMN cannot be performed on relation \"sq\""),
        ("A alter table xi add column b int", "!42809 ALTER action ADD COLUMN cannot be performed on relation \"xi\""),
        ("A alter table xv alter a set default 5", ""),
        ("A create view xp as select $1::int as a", "!42P02 there is no parameter $1"),
        ("A select count(*) from pg_class where relname in ('xx', 'xv', 'xm', 'sq', 'xi')", "5"),
    ])
    .await;
}

/// Both tables of a foreign key have triggers: `psql` 16 and 17 show no key of
/// a table without.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_tables_of_a_foreign_key_have_triggers() {
    in_order(&[""], &[
        ("A create table hp (a int primary key)", ""),
        ("A create table hc (a int references hp (a))", ""),
        ("A create table hn (a int primary key)", ""),
        ("A select relname from pg_class where relname in ('hp', 'hc', 'hn') and relhastriggers order by 1", "hc / hp"),
    ])
    .await;
}

/// The counter of a serial column is a sequence by name, a temporary table's
/// too, which hides a permanent one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_columns_counter_is_a_sequence() {
    in_order(&[""], &[
        ("A create table sd (a serial, g int generated always as identity, c int)", ""),
        ("A drop sequence sd_a_seq", "!2BP01 cannot drop sequence sd_a_seq because other objects depend on it"),
        ("A drop sequence sd_g_seq", "!2BP01 cannot drop sequence sd_g_seq because column g of table sd requires it"),
        ("A drop sequence sd_g_seq cascade", "!2BP01 cannot drop sequence sd_g_seq because column g of table sd requires it"),
        ("A drop sequence sd_a_seq cascade", ""),
        ("A insert into sd (c) values (1)", "!23502"),
        ("A select relname from pg_class where relname like 'sd%' order by 1", "sd / sd_g_seq"),
        ("A create table tz (id serial, b int)", ""),
        ("A insert into tz (b) values (1), (2), (3)", ""),
        ("A create temp table tz (id serial, b int)", ""),
        ("A insert into tz (b) values (1) returning id", "1"),
        ("A select nextval('tz_id_seq')", "2"),
        ("A select currval('pg_temp.tz_id_seq')", "2"),
        ("A select nextval('public.tz_id_seq')", "4"),
        ("A select setval('tz_id_seq', 10)", "10"),
        ("A insert into tz (b) values (1) returning id", "11"),
        ("A select last_value from tz_id_seq", "11"),
        ("A select pg_get_serial_sequence('tz', 'id')", "pg_temp.tz_id_seq"),
        ("A select nextval(pg_get_serial_sequence('tz', 'id'))", "12"),
        ("A select 'pg_get_serial_sequence(''tz'', ''id'')'", "pg_get_serial_sequence('tz', 'id')"),
        ("A select 'pg_get_serial_sequence(''nosuch'', ''id'')' as a, pg_get_serial_sequence('tz', 'id')", "pg_get_serial_sequence('nosuch', 'id')|pg_temp.tz_id_seq"),
        ("A alter sequence tz_id_seq restart", ""),
        ("A insert into tz (b) values (1) returning id", "1"),
        ("B select nextval('tz_id_seq')", "5"),
        ("A select relpersistence from pg_class where relname = 'tz_id_seq' order by 1", "p / t"),
        ("B select relpersistence from pg_class where relname = 'tz_id_seq'", "p"),
        ("A drop table tz", ""),
        ("A select nextval('tz_id_seq')", "6"),
    ])
    .await;
}

/// A temporary table that its block has dropped, and one beside a permanent
/// table of its name.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_temporary_table_hides_a_permanent_one_while_it_is_there() {
    in_order(&[""], &[
        ("A create table p (a int)", ""),
        ("A insert into p values (7)", ""),
        ("A comment on table p is 'kept'", ""),
        ("A create temp table p (b int)", ""),
        ("A comment on table p is 'own'", ""),
        ("A select obj_description('public.p'::regclass, 'pg_class'), obj_description('p'::regclass, 'pg_class')", "kept|own"),
        ("A select 'public.p'::regclass::oid = 'p'::regclass::oid", "f"),
        ("A select 'public.p'::regclass, 'p'::regclass, to_regclass('public.p')", "public.p|p|public.p"),
        ("A begin", ""),
        ("A drop table p", ""),
        ("A select a from p", "7"),
        ("A savepoint s", ""),
        ("A create temp view p as select 1 as c", ""),
        ("A select c from p", "1"),
        ("A rollback to s", ""),
        ("A create temp table p (d int)", ""),
        ("A select count(d) from p", "0"),
        ("A rollback", ""),
        ("A select count(b) from p", "0"),
        ("A begin", ""),
        ("A drop table p", ""),
        ("A drop table p", ""),
        ("A select * from p", "!42P01 relation \"p\" does not exist"),
        ("A rollback", ""),
        ("A drop table p", ""),
        ("A select a from p", "7"),
        // A name its block dropped is free for a view too.
        ("A begin", ""),
        ("A drop table p", ""),
        ("A create view p as select 4 as c", ""),
        ("A select c from p", "4"),
        ("A rollback", ""),
        ("A select a from p", "7"),
        // What follows the drop is of the permanent one.
        ("A create temp table p (b int)", ""),
        ("A insert into p values (5)", ""),
        ("A begin", ""),
        ("A drop table p", ""),
        ("A truncate p", ""),
        ("A select count(*) from p", "0"),
        ("A rollback", ""),
        ("A select b from p", "5"),
        ("A select a from public.p", "7"),
    ])
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_counter_is_asked_of_a_column_that_is_there() {
    in_order(&[""], &[
        ("A create table gx (a int, b serial)", ""),
        ("A create view gv as select a from gx", ""),
        ("A select pg_get_serial_sequence('GX', 'b')", "public.gx_b_seq"),
        ("A select pg_get_serial_sequence('gx', 'a')", "NULL"),
        ("A select pg_get_serial_sequence('gv', 'a')", "NULL"),
        ("A select pg_get_serial_sequence('gx', 'nosuch')", "!42703 column \"nosuch\" of relation \"gx\" does not exist"),
        ("A select pg_get_serial_sequence('nosuch', 'a')", "!42P01 relation \"nosuch\" does not exist"),
        ("A alter table gx alter a add generated always as identity", "!55000 column \"a\" of relation \"gx\" must be declared NOT NULL"),
        ("A alter table gx alter a drop identity", "!55000 column \"a\" of relation \"gx\" is not an identity column"),
        ("A alter table gx alter a drop identity if exists", ""),
    ])
    .await;
}

/// A table is gone to its block at once, though its drop runs at the commit:
/// what its keys ask, and what is asked of keys that named it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dropped_tables_keys_are_gone_to_its_block() {
    in_order(&[""], &[
        ("A create table fa (id int primary key)", ""),
        ("A create table fb (id int, a int references fa)", ""),
        ("A insert into fa values (1)", ""),
        ("A insert into fb values (1, 1)", ""),
        ("A begin", ""),
        ("A drop table fb", ""),
        ("A update fa set id = 2", ""),
        ("A delete from fa", ""),
        ("A insert into fa values (3)", ""),
        ("A truncate fa", ""),
        ("A rollback", ""),
        ("A delete from fa", "!23503"),
        ("A begin", ""),
        ("A drop table fa cascade", ""),
        ("A insert into fb values (2, 77)", ""),
        ("A rollback", ""),
        ("A insert into fb values (2, 77)", "!23503"),
        ("A begin", ""),
        ("A drop table fa cascade", ""),
        ("A insert into fb values (2, 77)", ""),
        ("A commit", ""),
        ("A select id, a from fb order by 1", "1|1 / 2|77"),
        ("A select count(*) from pg_constraint where conname = 'fb_a_fkey'", "0"),
    ])
    .await;
}

/// A parameter there is none of, or that only the server's start sets, was
/// acknowledged and nothing set.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unknown_setting_is_refused() {
    in_order(&[""], &[
        ("A set nope = 1", "!42704"),
        ("A set session nope to 'x'", "!42704"),
        ("A reset nope", "!42704"),
        ("A select set_config('nope', '1', false)", "!42704"),
        ("A set fsync = off", "!55P02"),
        ("A reset server_version", "!55P02"),
        ("A set max_connections = 5", "!55P02"),
        ("A set seed = 0.5", "!0A000"),
        ("A set work_mem", "!42601 syntax error at end of input"),
        ("A set local work_mem to", "!42601 syntax error at end of input"),
        ("A set statement_timeout '5s'", "!42601 syntax error at or near \"'5s'\""),
        ("A set catalog 'x'", "!0A000 current database cannot be changed"),
        ("A set work_mem = '8MB'", ""),
        ("A show work_mem", "8MB"),
        ("A reset work_mem", ""),
        ("A set client_min_messages to warning", ""),
        ("A set statement_memory = '64MB'", ""),
        ("A set app.nope = '1'", ""),
        ("A show app.nope", "1"),
        ("A reset all", ""),
        ("A create role sa", ""),
        ("A set log_statement = 'none'", ""),
        ("A set role sa", ""),
        ("A set log_statement = 'all'", "!42501 permission denied to set parameter \"log_statement\""),
        ("A set enable_seqscan = off", ""),
        ("A reset role", ""),
    ])
    .await;
}

/// What is read of an expression is told from the words around it, and an
/// index of a parent takes its partitions' along whatever its case.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_index_names_columns_and_not_syntax() {
    let left = "A select indexname from pg_indexes where tablename in ('Par', 'par1') order by 1";
    in_order(&[""], &[
        ("A create table tc (a timestamptz, v text)", ""),
        ("A create index on tc ((a at time zone 'utc'))", ""),
        ("A create index on tc ((v collate \"C\"))", ""),
        ("A create index on tc ((overlay(v placing 'x' from 1)))", ""),
        ("A create index on tc ((nosuch at time zone 'utc'))", "!42703 column \"nosuch\" does not exist"),
        ("A create index on tc ((nosuch || 'x'))", "!42703 column \"nosuch\" does not exist"),
        ("A create table \"Par\" (id int, b int) partition by range (id)", ""),
        ("A create table par1 partition of \"Par\" for values from (0) to (10)", ""),
        ("A create index \"MyIdx\" on \"Par\" (id)", ""),
        ("A create index on \"Par\" (b)", ""),
        ("A select count(*) from pg_indexes where tablename = 'par1'", "2"),
        ("A drop index \"MyIdx\"", ""),
        (left, "Par_b_idx / par1_b_idx"),
        ("A drop index \"Par_b_idx\"", ""),
        (left, ""),
    ])
    .await;
}

/// The counter's name may be shorter than the function that tells it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_short_counter_is_told_at_the_end_of_a_statement() {
    in_order(&[""], &[
        ("A create temp table t (b serial)", ""),
        ("A select nextval(pg_get_serial_sequence('t', 'b'))", "1"),
        ("A select 1 where 'pg_temp.t_b_seq' = pg_get_serial_sequence('t', 'b')", "1"),
        ("A select nextval(pg_get_serial_sequence('t', 'b')), currval(pg_get_serial_sequence('t', 'b'))", "2|2"),
    ])
    .await;
}

/// A comment on a temporary table's constraint was looked for on the
/// permanent table of its name.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_comment_on_a_temporary_tables_constraint_is_refused() {
    in_order(&[""], &[
        ("A create table t (a int constraint c check (a > 0))", ""),
        ("A create temp table t (a int constraint c check (a > 0))", ""),
        ("A comment on constraint c on t is 'x'", "!0A000"),
        ("A comment on constraint c on public.t is 'x'", ""),
    ])
    .await;
}
