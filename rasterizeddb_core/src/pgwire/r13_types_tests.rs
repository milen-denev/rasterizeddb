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
