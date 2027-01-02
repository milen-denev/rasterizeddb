//! What clients and `pg_dump` read of the catalogues, and the codes of what is
//! refused. The answers are PostgreSQL 18's.

use super::feature_round_tests::{db, db_for, q};
use super::k1_function_tests::agree;
use super::owner_tests::session;
use super::param_type_tests::described;

/// PostgreSQL 18's `NOT ENFORCED`: declared, listed, renamed, dropped and enforced,
/// and asked of no row until it is.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_constraint_that_is_not_enforced_is_listed_and_holds_no_row() {
    agree(&[
        ("create table np(id int primary key)", &[]),
        ("create table nc(a int check (a > 0) not enforced, b int references np not enforced, c int, constraint k check (c > 1) not enforced, check (a > c) not enforced, foreign key (c) references np on delete cascade not enforced deferrable)", &[]),
        ("insert into nc values (-1, 5, 0)", &[]),
        ("select conname, contype, convalidated, conenforced, pg_get_constraintdef(oid) from pg_constraint where conrelid = 'nc'::regclass order by 1", &["k,c,f,f,CHECK ((c > 1)) NOT ENFORCED", "nc_a_check,c,f,f,CHECK ((a > 0)) NOT ENFORCED", "nc_b_fkey,f,f,f,FOREIGN KEY (b) REFERENCES np(id) NOT ENFORCED", "nc_c_fkey,f,f,f,FOREIGN KEY (c) REFERENCES np(id) ON DELETE CASCADE DEFERRABLE NOT ENFORCED", "nc_check,c,f,f,CHECK ((a > c)) NOT ENFORCED"]),
        ("select constraint_name, enforced from information_schema.table_constraints where table_name = 'nc' order by 1", &["k,NO", "nc_a_check,NO", "nc_b_fkey,NO", "nc_c_fkey,NO", "nc_check,NO"]),
        ("alter table nc validate constraint k", &["!55000"]),
        ("alter table nc alter constraint k enforced", &["!42809"]),
        ("alter table nc alter constraint k deferrable", &["!42809"]),
        ("alter table nc alter constraint nc_b_fkey enforced", &["!23503"]),
        ("delete from nc", &[]),
        ("alter table nc alter constraint nc_b_fkey enforced", &[]),
        ("insert into nc values (1, 5, 2)", &["!23503"]),
        ("alter table nc alter constraint nc_b_fkey not enforced", &[]),
        ("insert into nc values (1, 5, 2)", &[]),
        ("alter table nc alter constraint nc_b_fkey deferrable", &[]),
        ("alter table nc rename constraint k to k2", &[]),
        ("alter table nc add constraint k2 check (a > 0)", &["!42710"]),
        ("alter table nc add constraint k2 check (a > 0) not enforced", &["!42710"]),
        ("alter table nc add constraint k3 check (a > -9)", &[]),
        ("alter table nc rename constraint k3 to k2", &["!42710"]),
        ("alter table nc drop constraint k3", &[]),
        ("alter table nc add check (a > 5) not enforced", &[]),
        ("alter table nc add check (nosuch > 0) not enforced", &["!42703"]),
        ("alter table nc add foreign key (a) references nosuch not enforced", &["!42P01"]),
        ("alter table nc add constraint u unique (a) not enforced", &["!0A000"]),
        ("create table nd(a int not enforced)", &["!42601"]),
        ("alter table nc drop constraint k2", &[]),
        ("alter table nc drop constraint k2", &["!42704"]),
        ("alter table nc add column if not exists d int check (d > 0) not enforced", &[]),
        ("alter table nc add column if not exists d int check (d > 1) not enforced", &[]),
        ("alter table nc drop column c", &[]),
        ("alter table nc rename column a to z", &[]),
        ("alter table np rename to np2", &[]),
        ("select conname, pg_get_constraintdef(oid) from pg_constraint where conrelid = 'nc'::regclass order by 1", &["nc_a_check,CHECK ((z > 0)) NOT ENFORCED", "nc_a_check1,CHECK ((z > 5)) NOT ENFORCED", "nc_b_fkey,FOREIGN KEY (b) REFERENCES np2(id) DEFERRABLE NOT ENFORCED", "nc_d_check,CHECK ((d > 0)) NOT ENFORCED"]),
    ])
    .await;
}

/// A column that is not dropped keeps what is over it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_constraint_that_is_not_enforced_goes_with_its_column() {
    let names = "select conname from pg_constraint where conrelid = 'gc'::regclass and contype <> 'n' order by 1";
    agree(&[
        ("create table gp(id int primary key)", &[]),
        ("create table gc(id int primary key, c int references gp not enforced, d int, check (c > 0) not enforced, check (d > 0) not enforced)", &[]),
        ("create view gv as select c from gc", &[]),
        ("alter table gc drop column c", &["!2BP01"]),
        (names, &["gc_c_check", "gc_c_fkey", "gc_d_check", "gc_pkey"]),
        ("drop view gv", &[]),
        ("begin", &[]),
        ("alter table gc drop column c, add column e int", &[]),
        (names, &["gc_d_check", "gc_pkey"]),
        ("rollback", &[]),
        (names, &["gc_c_check", "gc_c_fkey", "gc_d_check", "gc_pkey"]),
        ("alter table gc drop column c", &[]),
        (names, &["gc_d_check", "gc_pkey"]),
        ("insert into gc values (1, -1)", &[]),
    ])
    .await;
}

/// A table that a key `NOT ENFORCED` refers to goes with `CASCADE` alone, and
/// the key with it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_key_that_is_not_enforced_depends_on_its_table() {
    agree(&[
        ("create table rp(id int primary key)", &[]),
        ("create table rc(a int references rp not enforced)", &[]),
        ("drop table rp", &["!2BP01"]),
        ("drop table rp cascade", &[]),
        ("create table rp(id int primary key)", &[]),
        ("select conname from pg_constraint where conrelid = 'rc'::regclass", &[]),
        ("alter table rc add foreign key (a) references rp not enforced", &[]),
        ("begin", &[]),
        ("drop table rc", &[]),
        ("drop table rp", &[]),
        ("commit", &[]),
        ("create table rp(id int primary key)", &[]),
        ("create table rc(a int references rp not enforced)", &[]),
        ("drop table rp, rc", &[]),
    ])
    .await;
}

/// The one parameter of a routine has its place where it has no name.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_routine_may_have_one_parameter_without_a_name() {
    agree(&[
        ("create function un(int) returns int language sql as 'select $1'", &[]),
        ("select un(x => 1)", &["!42883"]),
        ("select un(2)", &["2"]),
        ("create procedure up(out int) language plpgsql as 'begin $1 := 5; end'", &[]),
        ("call up(null)", &["5"]),
        ("create procedure up2(inout int) language plpgsql as 'begin $1 := $1 + 2; end'", &[]),
        ("call up2(3)", &["5"]),
        ("select pg_get_function_arguments('un'::regproc), pg_get_function_arguments('up2'::regproc)", &["integer,INOUT integer"]),
        ("select proname from pg_proc where proname in ('un', 'up', 'up2') and proargnames is null order by 1", &["un", "up", "up2"]),
    ])
    .await;
}

/// The codes of windows and frames that make no sense.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_window_and_its_frame_are_refused_as_postgresql_refuses_them() {
    agree(&[
        ("create table ct(id int primary key, a int, m text)", &[]),
        ("insert into ct values (1, 2, 'x')", &[]),
        ("select sum(a) over (rows between current row and 1 preceding) from ct", &["!42P20"]),
        ("select sum(a) over (rows between 1 following and current row) from ct", &["!42P20"]),
        ("select sum(a) over (rows 1 following) from ct", &["!42P20"]),
        ("select sum(a) over (order by a rows -1 preceding) from ct", &["!22013"]),
        ("select sum(a) over (order by a rows null preceding) from ct", &["!22004"]),
        ("select sum(a) over (order by a rows between 1 preceding and 2 following) from ct", &["2"]),
        ("select sum(a) over (order by a rows between 1 following and 2 following) from ct", &["NULL"]),
        ("select sum(a) over (w) from ct window w as (order by a), w as (order by id)", &["!42P20"]),
        ("select sum(a) over (w order by id) from ct window w as (order by a)", &["!42P20"]),
        ("select sum(a) over (w partition by id) from ct window w as (order by a)", &["!42P20"]),
        ("select sum(a) over (w) from ct window w as (order by a rows 1 preceding)", &["!42P20"]),
        ("select sum(a) over w from ct window w as (order by a rows 1 preceding)", &["2"]),
        ("select sum(a) over (w order by id) from ct window w as (partition by a)", &["2"]),
        ("select row_number() from ct", &["!42809"]),
        ("select abs(a) over () from ct", &["!42809"]),
        ("select ntile(0) over () from ct", &["!22014"]),
        ("select ntile(-1) over () from ct", &["!22014"]),
        ("select nth_value(a, 0) over () from ct", &["!22016"]),
    ])
    .await;
}

/// 42883 for a function there is none of, 42809 for a routine of the other kind,
/// and an identity's options before its table is made.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_function_that_is_not_there_is_named_wherever_it_is_called() {
    agree(&[
        ("create table ct(id int primary key, a int, m text)", &[]),
        ("insert into ct values (1, 2, 'x')", &[]),
        ("prepare pf(int) as select $1", &[]),
        ("execute pf(nofn(1))", &["!42883"]),
        ("select nofn(1) < 10", &["!42883"]),
        ("select * from nofn(1)", &["!42883"]),
        ("with x as (select nofn(1) a) select * from x", &["!42883"]),
        ("select a from ct order by nofn(a)", &["!42883"]),
        ("create function cf(int) returns int language sql as 'select $1'", &[]),
        ("create procedure cp(int) language sql as 'select 1'", &[]),
        ("call cf(1)", &["!42809"]),
        ("call cf(1, 2)", &["!42883"]),
        ("select cp(1)", &["!42809"]),
        ("call nop(1)", &["!42883"]),
        ("create table cid(id int generated always as identity (start 20 maxvalue 10))", &["!22023"]),
        ("create table cid(id int generated always as identity generated always as (1) stored)", &["!42601"]),
        ("create table cid(id int generated always as identity (start 5))", &[]),
        ("insert into cid default values returning id", &["5"]),
    ])
    .await;
}

/// Catalogue columns that psql, `pg_dump` and drivers read.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_the_catalogues_tell_of_tables_and_roles() {
    agree(&[
        ("create table t(id int primary key, a int, name text collate \"C\" not null, note text default 'it''s', v varchar(20) default 'x', n numeric(10,2) default 1.5, k int default -1, d date default current_date, b bool default true)", &[]),
        ("select column_name, column_default from information_schema.columns where table_name = 't' and column_default is not null order by ordinal_position", &["note,'it''s'::text", "v,'x'::character varying", "n,1.5", "k,'-1'::integer", "d,CURRENT_DATE", "b,true"]),
        ("create table tn(a bigint default '5', b float8 default '1.5', c numeric default '5', d numeric default .5, e smallint default 3, f int default '7', g numeric default '1.5', h numeric default -.5, i real default 2.5)", &[]),
        ("select column_name, column_default from information_schema.columns where table_name = 'tn' order by ordinal_position", &["a,'5'::bigint", "b,'1.5'::double precision", "c,'5'::numeric", "d,0.5", "e,3", "f,7", "g,1.5", "h,'-0.5'::numeric", "i,2.5"]),
        ("create policy pub on t using (true)", &[]),
        ("create role n1t_r", &[]),
        ("create policy one on t to n1t_r using (true)", &[]),
        ("select polname, array_length(polroles, 1) from pg_policy order by 1", &["one,1", "pub,1"]),
        ("select polroles::text from pg_policy where polname = 'pub'", &["{0}"]),
        ("select policyname, roles::text from pg_policies order by 1", &["one,{n1t_r}", "pub,{public}"]),
        ("drop policy one on t", &[]),
        ("drop role n1t_r", &[]),
        ("create index ti on t(a) include (n)", &[]),
        ("create unique index tu on t(a) include (n, k)", &[]),
        ("select indexname, indexdef from pg_indexes where tablename = 't' order by 1", &["t_pkey,CREATE UNIQUE INDEX t_pkey ON public.t USING btree (id)", "ti,CREATE INDEX ti ON public.t USING btree (a) INCLUDE (n)", "tu,CREATE UNIQUE INDEX tu ON public.t USING btree (a) INCLUDE (n, k)"]),
        ("select indnkeyatts, indnatts from pg_index where indexrelid = 'tu'::regclass", &["1,3"]),
        ("create function low2(text) returns text language sql immutable cost 7 parallel safe as 'select lower($1)'", &[]),
        ("create function many(int) returns setof int language sql stable rows 9 as 'select $1'", &[]),
        ("select proname, procost, prorows, proparallel, provolatile from pg_proc where proname in ('low2', 'many') order by 1", &["low2,7,0,s,i", "many,100,9,u,s"]),
        ("create index tl on t(low2(name))", &[]),
        ("create unique index tw on t(a) where low2(name) = 'x'", &[]),
        ("select pg_get_indexdef('tl'::regclass)", &["CREATE INDEX tl ON public.t USING btree (low2(name))"]),
        ("select replace(pg_get_indexdef('tw'::regclass), '::text', '')", &["CREATE UNIQUE INDEX tw ON public.t USING btree (a) WHERE (low2(name) = 'x')"]),
        ("alter table t add constraint c1 check (((a > 1)))", &[]),
        ("select pg_get_constraintdef(oid) from pg_constraint where conname = 'c1'", &["CHECK ((a > 1))"]),
        ("create unique index tr on t(name)", &[]),
        ("alter table t replica identity using index tr", &[]),
        ("select c.relname from pg_index i join pg_class c on c.oid = i.indexrelid where i.indisreplident", &["tr"]),
        ("create temp sequence ts increment 3", &[]),
        ("select sequencename, increment_by from pg_sequences where sequencename = 'ts'", &["ts,3"]),
        ("select sequence_name, increment from information_schema.sequences where sequence_name = 'ts'", &["ts,3"]),
        ("alter default privileges grant select on tables to public with grant option", &["!0LP01"]),
        ("alter default privileges grant select on tables to public", &[]),
    ])
    .await;
}

/// A table of no columns is made on disk as it is in memory.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_table_of_no_columns_is_made_on_disk() {
    let db = db_for("PARTITION BY HASH").await;
    let mut s = session(&db);
    for sql in ["create table sa()", "alter table sa add column x int", "insert into sa values (1)"] {
        q(&db, &mut s, sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    assert_eq!(q(&db, &mut s, "select * from sa").await.unwrap(), vec![vec![Some("1".to_string())]]);
}

/// What a statement is described with before it runs: a void function's type,
/// a parameter beside a function's result, and a function that is not there.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn functions_are_described_by_what_they_give() {
    let db = db().await;
    let mut s = session(&db);
    for sql in [
        "create function vf(int) returns void language sql as 'select 1'",
        "create function fi(int) returns int language sql as 'select $1'",
    ] {
        q(&db, &mut s, sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let (_, columns) = described(&db, &mut s, "select vf(1)").await.unwrap();
    assert_eq!(columns.unwrap(), [("vf".to_string(), 2278)]);
    let (parameters, _) = described(&db, &mut s, "select fi($1) > $2").await.unwrap();
    assert_eq!(parameters, [23, 23]);
    let (_, columns) = described(&db, &mut s, "select * from vf(1)").await.unwrap();
    assert_eq!(columns.unwrap(), [("vf".to_string(), 2278)]);
    for sql in ["select nofn(1)", "select * from nofn(1)"] {
        let refused = described(&db, &mut s, sql).await.unwrap_err();
        assert_eq!(refused, "42883 function nofn(integer) does not exist", "{sql}");
    }
}
