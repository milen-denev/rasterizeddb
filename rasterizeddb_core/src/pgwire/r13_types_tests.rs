//! Types of values: how they compare, what a declaration takes, and the keys
//! of partitions. Every answer is PostgreSQL 18's, written as in
//! `type_round_tests`.

use super::feature_round_tests::{db, q};
use super::owner_tests::session;
use super::type_round_tests::{answers, said, storages};

/// Runs `steps` one after another in one database, once for each of
/// `storages`; all that differ are reported, not the first alone.
async fn in_order(storages: &[&str], steps: &[(&str, &str)]) {
    let mut wrong = Vec::new();
    for using in storages {
        let db = db().await;
        let mut s = session(&db);
        for (sql, expected) in steps {
            let sql = sql.replace("{u}", using);
            let got = said(q(&db, &mut s, &sql).await);
            if got != *expected {
                wrong.push(format!("[{using}] {sql}\n  expected {expected}\n  got      {got}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A `character(n)` compares without its blanks beside a `character` or a
/// `character varying`, and as text beside a `text`, whatever it is made of.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn values_that_are_characters_are_compared_without_their_blanks() {
    answers(&[
        "create table t1(id int primary key, v varchar(20), c char(5), t text){u}",
        "insert into t1 values (1,'ab','ab','ab'),(2,'ab ','q','ab '),(3,'ab   ','ab','ab   '),(4,null,null,null),(5,'q','q','q')",
    ], &[
        ("select id from t1 where coalesce(v,'q') = 'ab '::char(5) order by id", "1 / 2 / 3"),
        ("select id from t1 where coalesce(t,'q') = 'ab '::char(5) order by id", "1"),
        ("select id from t1 where case when id > 0 then v end = 'ab'::char(5) order by id", "1 / 2 / 3"),
        ("select id, coalesce(v,'q') = 'ab '::char(5), least(v,'z') = c, t = c, v = c from t1 order by id", "1|t|t|t|t / 2|t|f|f|f / 3|t|t|f|t / 4|f|NULL|NULL|NULL / 5|f|t|t|t"),
        ("select id from t1 where id = 5 or coalesce(v,'q') = 'ab '::char(5) order by id", "1 / 2 / 3 / 5"),
        ("select id from t1 where v is not distinct from 'ab '::char(5) order by id", "1 / 2 / 3"),
        ("select id from t1 where t is not distinct from 'ab '::char(5) order by id", "1"),
        ("select id from t1 where coalesce(v, 'zz') is distinct from c order by id", "2 / 4"),
        ("select id from t1 where v = cast('ab ' as char(5)) order by id", "1 / 2 / 3"),
        ("select id, v::varchar = 'ab '::char(5), t::varchar = 'ab '::char(5), v::text = 'ab '::char(5) from t1 order by id", "1|t|t|t / 2|t|t|f / 3|t|t|f / 4|NULL|NULL|NULL / 5|f|f|f"),
        ("select id, nullif(c, 'ab ') is null, nullif(v, 'ab '::char(5)) is null, nullif(t, 'ab '::char(5)) is null from t1 order by id", "1|t|t|t / 2|f|t|f / 3|t|t|f / 4|t|t|t / 5|f|f|f"),
        ("select id, c = any(array['ab ','q']), 'ab '::char(5) = any(array[v]) from t1 order by id", "1|f|t / 2|t|t / 3|f|t / 4|NULL|NULL / 5|t|f"),
        ("select id from t1 where c = any(array['ab ','q']) order by id", "2 / 5"),
        ("select id, v in ('ab '::char(5), 'q'), c in ('ab ', 'q') from t1 order by id", "1|t|t / 2|f|t / 3|f|t / 4|NULL|NULL / 5|t|t"),
        ("select a.id, b.id from t1 a join t1 b on coalesce(a.v, 'q') = b.c order by 1, 2", "1|1 / 1|3 / 2|1 / 2|3 / 3|1 / 3|3 / 4|2 / 4|5 / 5|2 / 5|5"),
        ("select a.id, b.id from t1 a join t1 b on a.t = b.c order by 1, 2", "1|1 / 1|3 / 5|2 / 5|5"),
        ("select max(c) = 'ab ', max(c) = 'q ', max(v) = 'q '::char(5), octet_length(max(c)) from t1", "f|t|t|5"),
        ("select id from t1 group by id having max(c) = 'ab ' order by id", "1 / 3"),
        ("select id from t1 group by id having max(v) = 'ab '::char(5) order by id", "1"),
        ("select id, max(c) over (partition by id) = 'ab ' from t1 order by id", "1|t / 2|f / 3|t / 4|NULL / 5|f"),
        ("select id, lag(id) over (order by id) is null from t1 order by id", "1|t / 2|f / 3|f / 4|f / 5|f"),
        ("select id from t1 where v ~ 'ab'::char(5) order by id", "1 / 2 / 3"),
    ])
    .await;
}

/// The value of a subquery is of its column's type, and so are the columns
/// of a derived table and of a `WITH` query.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_query_s_character_is_compared_as_one() {
    answers(&[
        "create table t1(id int primary key, v varchar(20), c char(5), t text){u}",
        "insert into t1 values (1,'ab','ab','ab'),(2,'ab ','q','ab '),(3,'ab   ','ab','ab   '),(4,null,null,null),(5,'q','q','q')",
    ], &[
        ("select id from t1 where v = (select 'ab '::char(5)) order by id", "1 / 2 / 3"),
        ("select id from t1 where v in (select 'ab '::char(5)) order by id", "1 / 2 / 3"),
        ("select id from t1 where v in (select v from t1 where id = 2) order by id", "2"),
        ("select id from t1 where v = (select c from t1 where id = 1) order by id", "1 / 2 / 3"),
        ("select id from t1 where t = (select c from t1 where id = 1) order by id", "1"),
        ("select id from t1 where (select max(c) from t1 where id < 2) = v order by id", "1 / 2 / 3"),
        ("select id from t1 where v is not distinct from (select c from t1 where id = 1) order by id", "1 / 2 / 3"),
        ("select id from t1 where v = (select a.c from t1 a join t1 b on a.id = b.id where a.id = 1) order by id", "1 / 2 / 3"),
        ("select (select c from t1 where id = 1) = 'ab ', (select 'a'::char(3)) = 'a ', (select t from t1 where id = 1) = 'ab '", "t|t|f"),
        ("select coalesce((select 'a'::char(3)), max(c)) = 'a ' from t1", "t"),
        ("select id from t1 where coalesce((select 'q'::char(3)), c) = 'q ' and v = 'q' order by id", "5"),
        ("select id from (select id, coalesce(v,'zz') as x from t1) q where x = 'ab '::char(5) order by id", "1 / 2 / 3"),
        ("select id, x = 'ab '::char(5) from (select id, coalesce(v,'zz') as x from t1 limit 9) q order by id", "1|t / 2|t / 3|t / 4|f / 5|f"),
        ("with q as (select id, coalesce(v,'zz') as x from t1) select id from q where x = 'ab '::char(5) order by id", "1 / 2 / 3"),
        ("select id, x = c from (select id, max(v) as x, max(c) as c from t1 group by id) q order by id", "1|t / 2|f / 3|f / 4|NULL / 5|t"),
        ("select id, x = c from (select id, v::varchar(3) as x, c from t1 limit 9) q order by id", "1|t / 2|f / 3|t / 4|NULL / 5|t"),
        ("select id, x = c from (select id, t || '' as x, c from t1 limit 9) q order by id", "1|t / 2|f / 3|f / 4|NULL / 5|t"),
    ])
    .await;
}

/// Beside a subquery too, and out of a group.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_character_is_shown_with_its_blanks_out_of_a_choice() {
    answers(&[
        "create table t1(id int primary key, v varchar(20), c char(5), t text){u}",
        "insert into t1 values (1,'ab','ab','ab'),(2,'ab ','q','ab '),(3,'ab   ','ab','ab   '),(4,null,null,null),(5,'q','q','q')",
    ], &[
        ("select greatest((select 'a'::char(3)), max(c)) from t1", "q    "),
        ("select id, greatest((select 'a'::char(3)), c) from t1 order by id", "1|ab    / 2|q     / 3|ab    / 4|a   / 5|q    "),
        ("select id, least(c, (select 'zz'::char(4))) from t1 order by id", "1|ab    / 2|q     / 3|ab    / 4|zz   / 5|q    "),
        ("select id, coalesce(c, (select 'zz'::char(4))) from t1 order by id", "1|ab    / 2|q     / 3|ab    / 4|zz   / 5|q    "),
        ("select id, coalesce((select 'a'::char(3)), max(c)) from t1 group by id order by id", "1|a   / 2|a   / 3|a   / 4|a   / 5|a  "),
        ("select id, coalesce((select c from t1 where id = 9), max(c)) from t1 group by id order by id", "1|ab    / 2|q     / 3|ab    / 4|NULL / 5|q    "),
        ("select c, coalesce((select 'zz'::char(4)), c) from t1 group by c order by c", "ab   |zz   / q    |zz   / NULL|zz  "),
        ("select c, coalesce(c, (select 'zz'::char(4))) from t1 group by c order by c", "ab   |ab    / q    |q     / NULL|zz  "),
    ])
    .await;
}

/// Also inside a derived table and a `WITH` query, where the refusal is the
/// set operation's own.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn arrays_of_two_kinds_are_named_as_declared() {
    answers(&[
        "create table va(i int[], v varchar(9)[], t text[], c char(3)[], n numeric(5,2)[]){u}",
        "insert into va values ('{1}', '{a}', '{b}', '{c}', '{1.5}')",
    ], &[
        ("select v from va except select i from va", "!42846 EXCEPT could not convert type integer[] to character varying[]"),
        ("select i from va union select v from va", "!42846 UNION could not convert type character varying[] to integer[]"),
        ("select c from va union select i from va", "!42846 UNION could not convert type integer[] to character[]"),
        ("select v from va union select t from va order by 1", "{a} / {b}"),
        ("select * from (select i from va union select t from va) q", "!42846 UNION could not convert type text[] to integer[]"),
        ("with w as (select i from va union select v from va) select * from w", "!42846 UNION could not convert type character varying[] to integer[]"),
        ("select * from (select t from va union select 1 from va) q", "!42804 UNION types text[] and integer cannot be matched"),
        ("select case when true then v else i end from va", "!42846 CASE/WHEN could not convert type character varying[] to integer[]"),
        ("select coalesce(c, i) from va", "!42846 COALESCE could not convert type integer[] to character[]"),
        ("select coalesce(i, v) from va", "!42846 COALESCE could not convert type character varying[] to integer[]"),
    ])
    .await;
}

/// A variable or a record's field that is a `regclass` is compared as the
/// oid and shown, joined to a text and stored in one as the name.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_object_identifier_in_a_body_is_its_name_and_its_oid() {
    in_order(&[""], &[
        ("create table rv(a int, b int)", ""),
        ("create table rl(who text, o bigint)", ""),
        ("create type vmood as enum ('x')", ""),
        ("create function rv_name(c regclass) returns text language plpgsql as $$ begin return 'n:' || c; end $$", ""),
        ("create function rv_count(c regclass) returns bigint language plpgsql as $$ declare n bigint; begin select count(*) into n from pg_attribute where attrelid = c and attnum > 0; return n; end $$", ""),
        ("do $$ declare r record; begin for r in select 'rv'::regclass as c loop insert into rl values (r.c, 1), (r.c::text, 2), ('x' || r.c, 3), (format('%s', r.c), 4); end loop; end $$", ""),
        ("do $$ declare r record; n int; begin for r in select 'rv'::regclass as c loop select count(*) into n from pg_attribute where attrelid = r.c and attnum > 0; insert into rl values ('n', n); execute 'insert into rl select ''e'', count(*) from ' || r.c; end loop; end $$", ""),
        ("do $$ declare r record; n int; begin for r in select oid::regclass as c from pg_class where relname = 'rv' loop select count(*) into n from pg_attribute where attrelid = r.c and attnum > 0; insert into rl values (r.c, n); end loop; end $$", ""),
        ("do $$ declare c regclass; n int; begin c := 'rv'; select count(*) into n from pg_attribute where attrelid = c and attnum > 0; if c = 'rv'::regclass then insert into rl values (c, n); end if; end $$", ""),
        ("do $$ declare c regclass := 'rv'; o oid; begin select 'rl'::regclass into c; o := c; insert into rl values (c, case when o = c then 7 end); end $$", ""),
        ("do $$ declare r record; begin for r in select 'int4'::regtype as c, 'vmood'::regtype as m loop insert into rl values (r.c, case when r.c = 'int4'::regtype then 8 end), (r.m, 9); end loop; end $$", ""),
        ("do $$ declare o oid; begin o := 1259; insert into rl values (o, 10), (o::regclass, 11); end $$", ""),
        ("do $$ declare c regclass; begin c := 'nosuch'; end $$", "!42P01 relation \"nosuch\" does not exist"),
        ("select who, o from rl where who not in ('n', 'e') or o < 9", "rv|1 / rv|2 / xrv|3 / rv|4 / n|2 / e|0 / rv|2 / rv|2 / rl|7 / integer|8 / vmood|9 / 1259|10 / pg_class|11"),
        ("select rv_name('rv'), rv_count('rv')", "n:rv|2"),
        ("begin", ""),
        ("declare k cursor for select 'rv'::regclass as c, 1 as n", ""),
        ("fetch k", "rv|1"),
        ("commit", ""),
        ("insert into rl values ('rv'::regclass, 20), ('int4'::regtype, 21) returning who", "rv / integer"),
        ("update rl set who = 'rl'::regclass where o = 20 returning who", "rl"),
        ("select pg_typeof(n) from (select who::name as n from rl) q limit 1", "name"),
        ("with q as (select 'a'::name as n) select pg_typeof(n) from q", "name"),
    ])
    .await;
}

/// A `DEFAULT` or a generation expression no assignment converts to the column's type is refused as the column is declared, with its own type in the message.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_default_is_of_a_type_its_column_takes() {
    in_order(&[""], &[
        ("create table bad(k int, a int default true)", "!42804 column \"a\" is of type integer but default expression is of type boolean"),
        ("create table bad(k int, a int default (true))", "!42804 column \"a\" is of type integer but default expression is of type boolean"),
        ("create table bad(k int, a numeric(8,2) default false, b int)", "!42804 column \"a\" is of type numeric but default expression is of type boolean"),
        ("create table bad(k int, b boolean default 1)", "!42804 column \"b\" is of type boolean but default expression is of type integer"),
        ("create table bad(k int, b boolean default 1.5)", "!42804 column \"b\" is of type boolean but default expression is of type numeric"),
        ("create table bad(k int, d date default 5)", "!42804 column \"d\" is of type date but default expression is of type integer"),
        ("create table bad(k int, a int default (1 = 1))", "!42804 column \"a\" is of type integer but default expression is of type boolean"),
        ("create table bad(k int, a int default current_date)", "!42804 column \"a\" is of type integer but default expression is of type date"),
        ("create table bad(k int, g int generated always as (k > 1) stored)", "!42804 column \"g\" is of type integer but default expression is of type boolean"),
        ("create table bad(k int, u uuid default md5('a'))", "!42804 column \"u\" is of type uuid but default expression is of type text"),
        ("create table bad(k int, a int[] default 1)", "!42804 column \"a\" is of type integer[] but default expression is of type integer"),
        ("create table d1(k int, a int default 5, t text default true, n numeric default 1, w timestamp default now(), v varchar(5) default 12)", ""),
        ("insert into d1(k) values (1)", ""),
        ("select a, t, n, v from d1", "5|true|1|12"),
        ("alter table d1 add column x int default true", "!42804 column \"x\" is of type integer but default expression is of type boolean"),
        ("alter table d1 add column x boolean default 0", "!42804 column \"x\" is of type boolean but default expression is of type integer"),
        ("alter table d1 add column x int default 3, add column y smallint default false", "!42804 column \"y\" is of type smallint but default expression is of type boolean"),
        ("create temp table d1(a int default true)", "!42804 column \"a\" is of type integer but default expression is of type boolean"),
        ("alter table d1 add column a int", "!42701 column \"a\" of relation \"d1\" already exists"),
        ("alter table d1 add column if not exists a int default true", ""),
        ("alter table d1 add column if not exists a text", ""),
        ("alter table d1 rename column a to t", "!42701 column \"t\" of relation \"d1\" already exists"),
        ("alter table d1 alter column a set default true", "!42804 column \"a\" is of type integer but default expression is of type boolean"),
        ("alter table d1 alter column a set default 9", ""),
        ("insert into d1(k) values (2)", ""),
        ("select k, a from d1 order by k", "1|5 / 2|9"),
    ])
    .await;
}

/// `DEFAULT (1 = 1)`: TRUE, FALSE or NULL of a boolean column, its text of a text column.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_condition_is_a_default() {
    in_order(&storages(), &[
        ("create table c1(k int, b boolean default (1 = 1), t text default (1 = 1), n boolean default (null = 1), l boolean default ('a' like 'b%'), d boolean default 1 = 2, y boolean default (current_date > '2020-01-01'), i boolean default ('a' in ('b', 'a')) not null){u}", ""),
        ("insert into c1(k) values (1)", ""),
        ("alter table c1 alter column b set default (1 > 2)", ""),
        ("alter table c1 alter column t set default (2 is null)", ""),
        ("insert into c1(k) values (2)", ""),
        ("alter table c1 add column z boolean default (1 = 1), add column zt text default ('a' = 'b')", ""),
        ("insert into c1(k, b, z) values (3, default, default)", ""),
        ("select k, b, t, n is null, l, d, y, i, z, zt from c1 order by k", "1|t|true|t|f|f|t|t|t|false / 2|f|false|t|f|f|t|t|t|false / 3|f|false|t|f|f|t|t|t|false"),
    ])
    .await;
}

/// The value of an `INSERT` or an `UPDATE` keeps its type: TRUE and a condition go into no number.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_boolean_is_no_number_and_a_number_no_date() {
    in_order(&storages(), &[
        ("create table u1(k int, a int, n numeric(8,2), b boolean, d date, t text){u}", ""),
        ("insert into u1 values (1, 1, 1, true, '2024-01-01', 'x')", ""),
        ("update u1 set a = true", "!42804 column \"a\" is of type integer but expression is of type boolean"),
        ("update u1 set a = (true)", "!42804 column \"a\" is of type integer but expression is of type boolean"),
        ("update u1 set a = (1 = 1)", "!42804 column \"a\" is of type integer but expression is of type boolean"),
        ("update u1 set n = (k > 0)", "!42804 column \"n\" is of type numeric but expression is of type boolean"),
        ("update u1 set a = case when k = 1 then true else false end", "!42804 column \"a\" is of type integer but expression is of type boolean"),
        ("update u1 set a = b", "!42804 column \"a\" is of type integer but expression is of type boolean"),
        ("update u1 set b = (k > 0), t = (k > 0)", ""),
        ("update u1 set b = ((k > 5)), a = (k + 1)", ""),
        ("insert into u1(k, a) values (2, true)", "!42804 column \"a\" is of type integer but expression is of type boolean"),
        ("insert into u1(k, a) values (2, (true))", "!42804 column \"a\" is of type integer but expression is of type boolean"),
        ("insert into u1(k, a) values (2, (1 = 1))", "!42804 column \"a\" is of type integer but expression is of type boolean"),
        ("insert into u1(k, n) values (2, false)", "!42804 column \"n\" is of type numeric but expression is of type boolean"),
        ("insert into u1(k, d) values (2, 5)", "!42804 column \"d\" is of type date but expression is of type integer"),
        ("insert into u1(k, a) select 2, true", "!42804 column \"a\" is of type integer but expression is of type boolean"),
        ("insert into u1(k, a) select 2, k > 0 from u1", "!42804 column \"a\" is of type integer but expression is of type boolean"),
        ("insert into u1(k, a) values (2, 'true')", "!22P02 invalid input syntax for type integer: \"true\""),
        ("insert into u1(k, b, t) values (2, (1 = 1), (1 = 2)), (3, 'yes', true)", ""),
        ("insert into u1(k, b) select 4, k > 0 from u1 where k = 1", ""),
        ("select k, a, n, b, d, t from u1 order by k", "1|2|1.00|f|2024-01-01|true / 2|NULL|NULL|t|NULL|false / 3|NULL|NULL|t|NULL|true / 4|NULL|NULL|t|NULL|NULL"),
    ])
    .await;
}

/// `ALTER COLUMN … TYPE` over a `DEFAULT` that is not converted: 42804 before a row is read, a `USING` or not.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_default_keeps_a_column_from_a_type_it_is_not_of() {
    in_order(&[""], &[
        ("create table y1(k int, t text default 'x', n int default 5, j text default '{}', e numeric default 1.5, z text default null)", ""),
        ("insert into y1(k) values (1)", ""),
        ("alter table y1 alter column t type int using k", "!42804 default for column \"t\" cannot be cast automatically to type integer"),
        ("alter table y1 alter t set data type int using length(t), alter k type bigint", "!42804 default for column \"t\" cannot be cast automatically to type integer"),
        ("alter table y1 alter column n type boolean using n > 1", "!42804 default for column \"n\" cannot be cast automatically to type boolean"),
        ("alter table y1 alter column j type jsonb using j::jsonb", "!42804 default for column \"j\" cannot be cast automatically to type jsonb"),
        ("alter table y1 alter column n type bigint", ""),
        ("alter table y1 alter column e type int", ""),
        ("alter table y1 alter column z type int using z::int", ""),
        ("alter table y1 alter column t drop default, alter column t type int using length(t), alter column t set default 7", ""),
        ("insert into y1(k) values (2)", ""),
        ("select k, t, n, j, e, z from y1 order by k", "1|1|5|{}|2|NULL / 2|7|5|{}|2|NULL"),
    ])
    .await;
}

/// The rows no other partition takes, a new partition over rows the default one has, a key of two types and a partition attached.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_partition_of_every_key_type_has_a_default() {
    in_order(&[""], &[
        ("create table qn (k numeric, v int) partition by range (k)", ""),
        ("create table qn1 partition of qn for values from (1) to (2.50)", ""),
        ("create table qnd partition of qn default", ""),
        // (Above every number in PostgreSQL; no numeric here holds it.)
        ("insert into qn values ('nan', 5)", "!0A000 numeric NaN and infinity are not supported"),
        ("insert into qn values (1.0, 1), (2.49, 2), (2.5, 3), (null, 4), (99, 5), (-7, 6)", ""),
        ("select tableoid::regclass, v from qn order by v", "qn1|1 / qn1|2 / qnd|3 / qnd|4 / qnd|5 / qnd|6"),
        ("select v from qn where k = 2.500", "3"),
        ("select v from qn where k > 2 order by v", "2 / 3 / 5"),
        ("select v from qn where k is null", "4"),
        ("create table qn2 partition of qn for values from (2.5) to (3)", "!23514 updated partition constraint for default partition \"qnd\" would be violated by some row"),
        ("delete from qn where v = 3", ""),
        ("create table qn2 partition of qn for values from (2.5) to (3)", ""),
        ("update qn set k = 2.75 where v = 6", ""),
        ("select tableoid::regclass, v from qn where v = 6", "qn2|6"),
        ("create table qd (k double precision, v int) partition by list (k)", ""),
        ("create table qd1 partition of qd for values in (0.5, 1e10, null)", ""),
        ("create table qdd partition of qd default", ""),
        ("insert into qd values (0.5, 1), (10000000000, 2), (null, 3), (0.25, 4)", ""),
        ("select tableoid::regclass, v from qd order by v", "qd1|1 / qd1|2 / qd1|3 / qdd|4"),
        ("select v from qd where k in (0.5, 0.25) order by v", "1 / 4"),
        ("select v from qd where k <> 0.5 order by v", "2 / 4"),
        ("create table qt (k time, v int) partition by range (k)", ""),
        ("create table qt1 partition of qt for values from ('08:00') to ('16:30:00.5')", ""),
        ("create table qtd partition of qt default", ""),
        ("insert into qt values ('08:00', 1), ('16:30:00.499999', 2), ('16:30:00.5', 3), ('24:00', 4)", ""),
        ("select tableoid::regclass, v from qt order by v", "qt1|1 / qt1|2 / qtd|3 / qtd|4"),
        ("create table qb (k bytea, v int) partition by list (k)", ""),
        ("create table qb1 partition of qb for values in ('\\x00ff', 'abc')", ""),
        ("create table qbd partition of qb default", ""),
        ("insert into qb values ('\\x00FF', 1), ('\\x616263', 2), ('', 3)", ""),
        ("select tableoid::regclass, v from qb order by v", "qb1|1 / qb1|2 / qbd|3"),
        ("select v from qb where k = 'abc'", "2"),
        ("create table qm (a numeric(5,1), b time, v int) partition by range (a, b)", ""),
        ("create table qm1 partition of qm for values from (1, '10:00') to (2, '10:00')", ""),
        ("create table qmd partition of qm default", ""),
        ("insert into qm values (1, '09:59', 1), (1.0, '10:00', 2), (1.96, '09:00', 3), (2, '10:00', 4)", ""),
        ("select tableoid::regclass, v from qm order by v", "qmd|1 / qm1|2 / qm1|3 / qmd|4"),
        ("select v from qm where a = 1 and b >= '10:00'", "2"),
        ("create table qx (k numeric, v int)", ""),
        ("insert into qx values (3.5, 9)", ""),
        ("alter table qn attach partition qx for values from (3) to (3.5)", "!23514 partition constraint of relation \"qx\" is violated by some row"),
        ("alter table qn attach partition qx for values from (3) to (3.6)", ""),
        ("select tableoid::regclass, v from qn where k = 3.50", "qx|9"),
        ("alter table qn detach partition qx", ""),
        ("select count(*) from qn", "5"),
        ("create table qe partition of qn for values from (5) to (5.0)", "!42P17 empty range bound specified for partition \"qe\""),
        ("create table qe partition of qn for values from ('x') to (6)", "!22P02 invalid input syntax for type numeric: \"x\""),
        ("create table qe partition of qd for values in ('x')", "!22P02 invalid input syntax for type double precision: \"x\""),
    ])
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn numeric_and_time_keys_in_every_storage() {
    in_order(&storages(), &[
        ("create table wn (k numeric(8,2), v int) partition by range (k)", ""),
        ("create table wn1 partition of wn for values from (0) to (10.005){u}", ""),
        ("create table wnd partition of wn default{u}", ""),
        ("insert into wn values (0, 1), (10.004, 2), (10.005, 3), (null, 4)", ""),
        ("select tableoid::regclass, k, v from wn order by v", "wn1|0.00|1 / wn1|10.00|2 / wnd|10.01|3 / wnd|NULL|4"),
        ("select v from wn where k = 10 order by v", "2"),
        ("select sum(k), count(*) from wn where k >= 10", "20.01|2"),
        ("create table wt (k double precision, v int) partition by list (k)", ""),
        ("create table wt1 partition of wt for values in (0, 1.5){u}", ""),
        ("insert into wt values (1.5, 1), ('-0', 2)", ""),
        ("insert into wt values (2, 3)", "!23514 no partition of relation \"wt\" found for row (partition key \"k\" is '2')"),
        ("select v from wt where k = 0", "2"),
        ("select tableoid::regclass, count(*) from wt group by 1", "wt1|2"),
    ])
    .await;
}

/// As PostgreSQL's planner reads a constant pattern: that of a condition fails the statement whichever rows there are, that of an operand once a row is read, one a constant leaves out never.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_constant_that_is_no_pattern_fails_the_statement() {
    answers(&[
        "create table pe(id int, s text){u}",
        "create table pr(id int, s text){u}",
        "insert into pr values (1,'a'),(2,'('),(3,null)",
    ], &[
        ("select id from pe where not (null and s ~ '(')", "!2201B invalid regular expression: parentheses () not balanced"),
        ("select id from pe where not (null or s ~ '(')", ""),
        ("select id from pe where not (id = 1 or (null and s ~ '('))", "!2201B invalid regular expression: parentheses () not balanced"),
        ("select id from pe where (null and s ~ '(') is true", "!2201B invalid regular expression: parentheses () not balanced"),
        ("select id from pe where (null and s ~ '(') = true", ""),
        ("select id from pe where (s ~ '*') is null", ""),
        ("select id from pe where coalesce(s ~ '(', true)", ""),
        ("select id from pe where case when id > 5 then s ~ '(' else false end", ""),
        ("select id from pr where not (null and s ~ '(')", "!2201B invalid regular expression: parentheses () not balanced"),
        ("select id from pr where (s ~ '*') is null", "!2201B invalid regular expression: quantifier operand invalid"),
        ("select (s ~ '*') is null from pr", "!2201B invalid regular expression: quantifier operand invalid"),
        ("select id from pr where coalesce(s ~ '(', true)", "!2201B invalid regular expression: parentheses () not balanced"),
        ("select id from pr where case when id > 5 then s ~ '(' else false end", ""),
        ("select id from pr where case when id > 0 then s ~ '(' else false end", "!2201B invalid regular expression: parentheses () not balanced"),
        ("select a.id from pr a join pr b on a.id = b.id and coalesce(a.s ~ '(', true)", "!2201B invalid regular expression: parentheses () not balanced"),
        ("select a.id from pr a join pr b on a.id = b.id and (a.s ~ '*') is null", "!2201B invalid regular expression: quantifier operand invalid"),
        ("select a.id from pr a join pr b on a.id = b.id and not (null and b.s ~ '(')", "!2201B invalid regular expression: parentheses () not balanced"),
        ("select a.id from pr a left join pr b on a.id = b.id and case when a.id > 5 then b.s ~ '(' end order by 1", "1 / 2 / 3"),
        ("select s, count(*) from pr group by s having max(id) > 5 and max(s) ~ '('", "!2201B invalid regular expression: parentheses () not balanced"),
        ("select s, count(*) from pr where id > 50 group by s having max(s) ~ '('", "!2201B invalid regular expression: parentheses () not balanced"),
        ("select s, count(*) from pr where id > 50 group by s having coalesce(max(s) ~ '(', true)", ""),
        ("select count(*) from pr having not (max(s) ~ 'b')", "3"),
    ])
    .await;
}


/// `sql`, a COPY of `data`: its tag, or the code, the message and the CONTEXT
/// of its error.
async fn loaded(db: &rclite::Arc<crate::core::database::Database>, s: &mut super::owner_tests::Session, sql: &str, data: &[u8]) -> String {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    for piece in data.chunks(4000) {
        s.client.write_u8(b'd').await.unwrap();
        s.client.write_i32(piece.len() as i32 + 4).await.unwrap();
        s.client.write_all(piece).await.unwrap();
    }
    s.client.write_u8(b'c').await.unwrap();
    s.client.write_i32(4).await.unwrap();
    Box::pin(super::execute_recorded(db, &mut s.state, &mut s.server, sql, &[], false, None)).await.unwrap();
    loop {
        let kind = s.client.read_u8().await.unwrap();
        let len = s.client.read_i32().await.unwrap() as usize;
        let mut body = vec![0u8; len - 4];
        s.client.read_exact(&mut body).await.unwrap();
        match kind {
            b'C' => return String::from_utf8_lossy(&body).trim_end_matches('\0').to_string(),
            b'E' => {
                let text = String::from_utf8_lossy(&body).into_owned();
                let field = |f: char| text.split('\0').find_map(|part| part.strip_prefix(f)).unwrap_or("-").to_string();
                return format!("{} {} @ {}", field('C'), field('M'), field('W'));
            }
            _ => {}
        }
    }
}

/// The error of a COPY tells the line of the data, and the column whose value
/// was refused, as PostgreSQL's CONTEXT does.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copy_s_error_tells_the_line() {
    for using in storages() {
        let db = db().await;
        let mut s = session(&db);
        for sql in [
            "create table cc (a int primary key, b text, d date, n numeric(4,1), bo boolean){u}",
            "create table ck (a int check (a > 0), v varchar(3), nn int not null){u}",
        ] {
            q(&db, &mut s, &sql.replace("{u}", using)).await.unwrap_or_else(|e| panic!("[{using}] {sql}: {e}"));
        }
        let many: String = (1..=1200).map(|a| format!("{a}\tx\t2024-01-01\t1.5\t{}\n", if a == 1100 { "maybe" } else { "t" })).collect();
        let long = format!("{}\tx\t2024-01-01\t1.5\tt\n", "a".repeat(133));
        let cut = format!("22P02 invalid input syntax for type integer: \"{}\" @ COPY cc, line 1, column a: \"{}...\"", "a".repeat(133), "a".repeat(100));
        let cases: Vec<(&str, &[u8], &str)> = vec![
            ("copy cc from stdin", b"1\tx\t2024-01-01\t1.5\tt\nx\ty\t2024-01-01\t1.5\tt\n", "22P02 invalid input syntax for type integer: \"x\" @ COPY cc, line 2, column a: \"x\""),
            ("copy cc from stdin", b"1\tx\n", "22P04 missing data for column \"d\" @ COPY cc, line 1: \"1\tx\""),
            ("copy cc from stdin", b"1\tx\t2024-01-01\t1.5\tt\textra\n", "22P04 extra data after last expected column @ COPY cc, line 1: \"1\tx\t2024-01-01\t1.5\tt\textra\""),
            ("copy cc from stdin", b"1\tx\t2024-13-01\t1.5\tt\n", "22008 date/time field value out of range: \"2024-13-01\" @ COPY cc, line 1, column d: \"2024-13-01\""),
            ("copy cc from stdin", b"1\tx\t2024-01-01\t12345.5\tt\n", "22003 numeric field overflow @ COPY cc, line 1, column n: \"12345.5\""),
            ("copy cc from stdin", b"99999999999\tx\t2024-01-01\t1.5\tt\n", "22003 value \"99999999999\" is out of range for type integer @ COPY cc, line 1, column a: \"99999999999\""),
            ("copy cc from stdin", long.as_bytes(), cut.as_str()),
            ("copy cc from stdin", many.as_bytes(), "22P02 invalid input syntax for type boolean: \"maybe\" @ COPY cc, line 1100, column bo: \"maybe\""),
            ("copy cc (a, d) from stdin", b"7\t2024-02-30\n", "22008 date/time field value out of range: \"2024-02-30\" @ COPY cc, line 1, column d: \"2024-02-30\""),
            ("copy cc from stdin (format csv)", b"1,\"x\ny\",2024-01-01,1.5,t\nq,\"x\",2024-01-01,1.5,t\n", "22P02 invalid input syntax for type integer: \"q\" @ COPY cc, line 2, column a: \"q\""),
            ("copy cc from stdin (format csv)", b"1,\"x\n", "22P04 unterminated CSV quoted field @ COPY cc, line 1: \"1,\"x\n\""),
            ("copy cc from stdin (format csv, header)", b"a,b,d,n,bo\n1,x,2024-01-01,abc,t\n", "22P02 invalid input syntax for type numeric: \"abc\" @ COPY cc, line 2, column n: \"abc\""),
            ("copy cc from stdin (format csv, header match)", b"a,bb,d,n,bo\n1,x,2024-01-01,1,t\n", "22P04 column name mismatch in header line field 2: got \"bb\", expected \"b\" @ COPY cc, line 1: \"a,bb,d,n,bo\""),
            ("copy cc (b, a) from stdin (header match)", b"b\ta\nx\t7\n", "COPY 1"),
            ("copy ck from stdin", b"1\tabcd\t1\n", "22001 value too long for type character varying(3) @ COPY ck, line 1, column v: \"abcd\""),
            ("copy ck from stdin", b"1\tab\t1\n-1\tab\t1\n", "23514 new row for relation \"ck\" violates check constraint \"ck_a_check\" @ COPY ck, line 2: \"-1\tab\t1\""),
            ("copy ck from stdin", b"1\tab\t1\n1\tabc\t\\N\n", "23502 null value in column \"nn\" of relation \"ck\" violates not-null constraint @ COPY ck, line 2: \"1\tabc\t\\N\""),
            ("copy cc from stdin", b"5\tx\t2024-01-01\t1.5\tt\n6\tx\t2024-01-01\t1.5\tt\n5\tx\t2024-01-01\t1.5\tt\n", "23505 duplicate key value violates unique constraint \"cc_pkey\" @ COPY cc, line 3"),
            // Nothing of it stays with the next error.
            ("copy cc (nosuch) from stdin", b"", "42703 column \"nosuch\" of relation \"cc\" does not exist @ -"),
        ];
        let mut wrong = Vec::new();
        for (sql, data, expected) in cases {
            // (A COPY refused before its data leaves them to be read.)
            if sql.contains("nosuch") {
                let got = q(&db, &mut s, sql).await.unwrap_err();
                if !got.contains("42703") || got.contains("line") {
                    wrong.push(format!("[{using}] {sql}: {got}"));
                }
                continue;
            }
            let got = loaded(&db, &mut s, sql, data).await;
            if got != expected {
                wrong.push(format!("[{using}] {sql}\n  expected {expected}\n  got      {got}"));
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
        assert_eq!(said(q(&db, &mut s, "select a, b from cc").await), "7|x", "[{using}]");
    }
}

/// A row that no partition takes is told by its line, and a temporary table by
/// the name the session gave it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copy_s_error_names_the_client_s_table() {
    let db = db().await;
    let mut s = session(&db);
    for sql in ["create table pt (k int, v text) partition by list (k)", "create table pt1 partition of pt for values in (1)", "create temp table tt (a int, b text)"] {
        q(&db, &mut s, sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let got = loaded(&db, &mut s, "copy pt from stdin", b"1\ta\n2\tb\n").await;
    assert!(got.starts_with("23514 ") && got.ends_with(" @ COPY pt, line 2: \"2\tb\""), "{got}");
    let got = loaded(&db, &mut s, "copy tt from stdin", b"1\ta\nz\tb\n").await;
    assert_eq!(got, "22P02 invalid input syntax for type integer: \"z\" @ COPY tt, line 2, column a: \"z\"");
    let got = loaded(&db, &mut s, "copy tt from stdin", b"1\ta\n2\tb\\000c\n").await;
    assert_eq!(got, "22021 invalid byte sequence for encoding \"UTF8\": 0x00 @ COPY tt, line 2: \"2\tb\\000c\"");
    assert_eq!(said(q(&db, &mut s, "select count(*) from tt").await), "0");
}

/// The code of a COPY's query is that of the query.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copy_of_a_query_fails_as_the_query() {
    let db = db().await;
    let mut s = session(&db);
    q(&db, &mut s, "create table t (a int)").await.unwrap();
    for (sql, code) in [
        ("copy (select nosuch(a) from t) to stdout", "42883\0Mfunction nosuch(integer) does not exist"),
        ("copy (select a from t where nosuch(a)) to stdout", "42883\0Mfunction nosuch(integer) does not exist"),
        ("do $$ begin perform nosuch(a) from t; end $$", "42883\0Mfunction nosuch"),
        ("copy (select nosuch from t) to stdout", "42703"),
        ("copy (select 1 from nosuch) to stdout", "42P01"),
    ] {
        let e = q(&db, &mut s, sql).await.unwrap_err();
        assert!(e.contains(code), "{sql}: {e}");
    }
}
