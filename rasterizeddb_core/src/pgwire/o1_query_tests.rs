//! Queries: subqueries that read the row around them, names in a sort, windows,
//! functions in FROM and functions run for the rows of a statement. Every
//! answer is PostgreSQL 18's.

use super::k1_function_tests::agree;

/// A set operation with a branch that has no FROM reads the row around it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn branches_without_a_from_read_the_row_around_them() {
    agree(&[
        ("create table t(id int primary key, a int, b text)", &[]),
        ("insert into t values (1,10,'x'),(2,20,'y'),(3,30,null)", &[]),
        ("create table d(k int primary key, a int)", &[]),
        ("insert into d values (10,3),(20,2),(30,1)", &[]),
        ("select id, (select 7 where false union all select t.id) from t order by id", &["1,1", "2,2", "3,3"]),
        ("select id, (select 7 where false union all select a - 9) from t order by id", &["1,1", "2,11", "3,21"]),
        ("select id, (values (t.id) union select t.id) from t order by id", &["1,1", "2,2", "3,3"]),
        ("select id, (values (7) except values (t.id)) from t order by id", &["1,7", "2,7", "3,7"]),
        ("select id, (select 7 where false union all values (t.id)) from t order by id", &["1,1", "2,2", "3,3"]),
        ("select id, (select t.id intersect select 2) + 1 as z from t order by id", &["1,NULL", "2,3", "3,NULL"]),
        ("select id, (select t.id union all select 7 limit 1) from t order by t.id", &["1,1", "2,2", "3,3"]),
        ("select id, (select t.id union select t.id + 1) from t order by t.id", &["!21000"]),
        ("select id, ((select 1 where false) union all (select t.id)) from t order by id", &["1,1", "2,2", "3,3"]),
        ("select id, (select 1 where false union all select t.id order by 1 limit 1) from t order by id", &["1,1", "2,2", "3,3"]),
        ("select id from t where (select t.id intersect select 2) is null order by id", &["1", "3"]),
        ("select t.id, (select x.id union select t.id) from t join t x on x.id = t.id order by 1", &["1,1", "2,2", "3,3"]),
        ("select id, (select 7 where false union all select d.a from d where d.k = t.a) from t order by id", &["1,3", "2,2", "3,1"]),
        ("select id, (select 7 where false union all select d.a from d where k = b::int + t.a) from t where b is null", &["3,NULL"]),
        ("select id, coalesce((select 7 where t.id > 1 union all select 8 where t.id < 2), 0) from t order by id", &["1,8", "2,7", "3,7"]),
        ("select sum((select 7 where false union all select t.id)) from t", &["6"]),
        ("select sum((select d.a from d where d.k = t.a union all select 7 where false)) from t", &["6"]),
        ("select x.\"?column?\" from (select (select 7 where false union all select t.id) from t) x order by 1", &["1", "2", "3"]),
        ("create function s1(int) returns int language sql as 'select 7 where false union all select $1'", &[]),
        ("create function s2(x int) returns int language sql as 'select 7 where x > 1 union all select 8 where x < 2'", &[]),
        ("create function s3(x int) returns int language sql as 'select x union select a from d where k = x * 1000'", &[]),
        ("create function s4(x int) returns int language sql as '(select 7 where false) union all (select x)'", &[]),
        ("select id, s1(id), s2(id), s3(id), s4(id) from t order by id", &["1,1,8,1,1", "2,2,7,2,2", "3,3,7,3,3"]),
        ("select id from t where s2(id) = 7 order by id", &["2", "3"]),
        ("select sum(s1(id)) from t", &["6"]),
        ("update t set a = (select 7 where false union all select t.a + 1) where id < 3 returning id, a", &["1,11", "2,21"]),
        ("update t set a = (select 1 intersect select t.id) where id = 3 returning id, a", &["3,NULL"]),
        ("delete from t where (select t.id intersect select 2) = 2 returning id", &["2"]),
    ])
    .await;
}


/// ORDER BY (x), GROUP BY (x) and DISTINCT ON ((x)) take the name x as they do bare.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_name_in_parentheses_sorts_by_what_the_name_does() {
    agree(&[
        ("create table t(id int primary key, a int, b text)", &[]),
        ("insert into t values (1,10,'x'),(2,20,'y'),(3,30,null)", &[]),
        ("select -id as id from t order by (id)", &["-3", "-2", "-1"]),
        ("select -id as id from t order by ((id)) desc", &["-1", "-2", "-3"]),
        ("select -id as id from t order by (t.id)", &["-1", "-2", "-3"]),
        ("select -id as id from t order by (id) + 0", &["-1", "-2", "-3"]),
        ("select a as x from t order by (x) desc", &["30", "20", "10"]),
        ("select a as x from t order by (1) desc", &["30", "20", "10"]),
        ("select a as \"X y\" from t order by (\"X y\") desc", &["30", "20", "10"]),
        ("select a % 20 as x, count(*) from t group by (x) order by (x)", &["0,1", "10,2"]),
        ("select a % 20 as x, count(*) from t group by ((x)) order by (2), (1) desc", &["0,1", "10,2"]),
        ("select a % 20 as x, b, count(*) from t group by (x, b) order by 1, (b)", &["0,y,1", "10,x,1", "10,NULL,1"]),
        ("select distinct on ((x)) a % 20 as x, id from t order by (x), (id) desc", &["0,2", "10,3"]),
        ("select -id as id from t union select 5 order by (id)", &["-3", "-2", "-1", "5"]),
        ("select -id as id from t union select 5 order by (1) desc", &["5", "-1", "-2", "-3"]),
        ("select * from (select -id as id from t order by (id) limit 1) q", &["-3"]),
        ("select array(select -id as id from t order by (id))", &["{-3,-2,-1}"]),
        ("select -id as id, row_number() over (order by (id)) from t order by (id)", &["-3,3", "-2,2", "-1,1"]),
        ("select a as x, b as x from t order by (x)", &["!42702"]),
        ("select a as x from t order by (x) + 1", &["!42703"]),
        ("select a as x from t order by (y)", &["!42703"]),
        ("select -id as id from t order by (select id)", &["-1", "-2", "-3"]),
        ("select id from t order by (select id) desc", &["3", "2", "1"]),
        ("select -id as id from t order by (select -id)", &["-3", "-2", "-1"]),
    ])
    .await;
}
/// `lag` and `lead` have one type with their default, the wider of the two.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_default_of_another_type_gives_the_wider() {
    agree(&[
        ("create table t (id int primary key, a int, b text, p numeric(6,2), s smallint, d date)", &[]),
        ("insert into t values (1,10,'x',1.50,1,'2020-01-01'),(2,20,'y',2.25,2,'2020-01-02'),(3,30,null,3,3,'2020-01-03')", &[]),
        ("select id, lag(a,1,1.5) over (order by id) from t order by id", &["1,1.5", "2,10", "3,20"]),
        ("select id, lead(a,1,id+0.5) over (order by id desc) from t order by id", &["1,1.5", "2,10", "3,20"]),
        ("select id, lag(p,1,0) over (order by id), lag(p,1,null) over (order by id), lead(p,1,'7') over (order by id) from t order by id", &["1,0,NULL,2.25", "2,1.50,1.50,3.00", "3,2.25,2.25,7"]),
        ("select id, lag(p,1,0.555) over (partition by id%2 order by id) from t order by id", &["1,0.555", "2,0.555", "3,1.50"]),
        ("select id, lag(s,1,100000) over (order by id) from t order by id", &["1,100000", "2,1", "3,2"]),
        ("select id, lag(a,id,1.5) over (order by id) from t order by id", &["1,1.5", "2,1.5", "3,1.5"]),
        ("select id, lag(a,-1,1.5) over (order by id) from t order by id", &["1,20", "2,30", "3,1.5"]),
        ("select id, 1 + coalesce(lag(a,1,2.5) over (order by id), 0) as x from t order by x", &["1,3.5", "2,11", "3,21"]),
        ("select id, lag(d,1,timestamp '2021-02-03 04:05:06') over (order by id) from t order by id", &["1,2021-02-03 04:05:06", "2,2020-01-01 00:00:00", "3,2020-01-02 00:00:00"]),
        ("select pg_typeof(lag(a,1,2.5) over (order by id)), pg_typeof(lag(a,1,2::bigint) over (order by id)), pg_typeof(lag(s,1,0) over (order by id)) from t limit 1", &["numeric,bigint,integer"]),
        ("select sum(x) from (select lag(a,1,1.5) over (order by id) x from t) q", &["31.5"]),
        ("select id, lag(a,1,'x'::text) over (order by id) from t", &["!42883"]),
        ("select id, lag(b,1,5) over (order by id) from t", &["!42883"]),
        ("select id, lag(id>1,1,5) over (order by id) from t", &["!42883"]),
        ("select id, lag(b,1,b||'q') over (order by id desc) from t order by id", &["1,y", "2,NULL", "3,NULL"]),
    ])
    .await;
}

/// `ORDER BY … USING`, and frames that cannot be.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_sort_operator_sorts() {
    agree(&[
        ("create table t (id int primary key, a int, b text)", &[]),
        ("insert into t values (1,10,'x'),(2,20,'y'),(3,30,null)", &[]),
        ("select id from t order by b using > nulls last", &["2", "1", "3"]),
        ("select id, sum(a) over (order by b using >) from t order by id using >", &["3,30", "2,50", "1,60"]),
        ("select string_agg(b, ',' order by b using >) from t", &["y,x"]),
        ("select id from t order by a using operator(pg_catalog.>)", &["3", "2", "1"]),
        ("select id from t order by b using =", &["!42809"]),
        ("select id, sum(a) over (order by id rows id preceding) from t", &["!42P10"]),
        ("select id, sum(a) over (order by id rows between current row and 1 preceding) from t", &["!42P20"]),
        ("select id, sum(a) over (order by id rows 1 following) from t", &["!42P20"]),
        ("select id, sum(a) over (w order by a) from t window w as (order by b)", &["!42P20"]),
        ("select id, nth_value(a,0) over (order by id) from t", &["!22016"]),
        ("select id, ntile(0) over (order by id) from t", &["!22014"]),
    ])
    .await;
}

/// Any function of one value may stand in a `FROM`, reading the items before it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_plain_function_is_a_relation_of_one_row() {
    agree(&[
        ("create table t (id int primary key, b text)", &[]),
        ("insert into t values (1,'x'),(2,'yy'),(3,null)", &[]),
        ("select id, l from t, length(b) l order by id", &["1,1", "2,2", "3,NULL"]),
        ("select id, l from t left join lateral length(b) l on true order by id", &["1,1", "2,2", "3,NULL"]),
        ("select id, l.n from t join length(t.b) as l(n) on l.n > 1 order by id", &["2,2"]),
        ("select * from pg_sleep(0)", &[""]),
        ("select n is not null from now() n where n is not null", &["t"]),
        ("select * from to_char(date '2020-01-02', 'YYYY')", &["2020"]),
        ("select * from extract(year from date '2020-01-02')", &["2020"]),
        ("select int4 from cast('7' as int)", &["7"]),
        ("select btrim from trim(' a ')", &["a"]),
        ("select length(g::text) from gen_random_uuid() g", &["36"]),
        ("select x > 0 from txid_current() as x", &["t"]),
        ("select u is not null from current_user u", &["t"]),
        ("select count(*) from current_date where current_date is not null", &["1"]),
        ("select id from t where b is distinct from current_user order by id", &["1", "2", "3"]),
        ("select * from pg_advisory_lock(77001)", &[""]),
        ("select pg_advisory_unlock from pg_advisory_unlock(77001)", &["t"]),
        ("select got.* from pg_try_advisory_lock(77002) as got", &["t"]),
        ("select * from pg_advisory_unlock_all()", &[""]),
        ("select * from set_config('o1.b', 'c', false)", &["c"]),
        ("select * from current_setting('o1.b') s", &["c"]),
        ("select * from pg_notify('o1', 'x')", &[""]),
        ("select * from abs(-3), lower('B')", &["3,b"]),
        ("select * from rows from (abs(-1), upper('x')) as r(a, b)", &["1,X"]),
        ("select * from rows from (generate_series(1, 3), upper('x'))", &["1,X", "2,NULL", "3,NULL"]),
        ("select * from count(*)", &["!42803"]),
        ("select * from row_number()", &["!42809"]),
        ("select * from nofn(1)", &["!42883"]),
    ])
    .await;
}

/// PL/pgSQL's `void` is an empty value, SQL's a NULL.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_void_function_gives_its_one_value() {
    agree(&[
        ("create table t (id int primary key)", &[]),
        ("insert into t values (1),(2)", &[]),
        ("create function pv() returns void language plpgsql as $$ begin perform 1; end $$", &[]),
        ("create function pvr(x int) returns void language plpgsql as $$ begin if x > 1 then return; end if; end $$", &[]),
        ("create function pvs() returns void language sql as $$ select 1 $$", &[]),
        ("create function pvn(x int) returns void language plpgsql strict as $$ begin perform x; end $$", &[]),
        ("select pv()", &[""]),
        ("select pv() is null, pv()::text = '', pg_typeof(pv())", &["f,t,void"]),
        ("select * from pv()", &[""]),
        ("select id, pv() is null from t order by id", &["1,f", "2,f"]),
        ("select id, pvr(id) is null from t order by id", &["1,f", "2,f"]),
        ("select pvn(null) is null, pvn(1) is null", &["t,f"]),
        ("select pvs() is null, pg_typeof(pvs())", &["t,void"]),
        ("select id, pvs() from t order by id", &["1,NULL", "2,NULL"]),
        ("select count(*) from t where pv() is null", &["0"]),
        ("create table vt as select pvs() as v", &["!42P16"]),
        ("create view vv as select pg_sleep(0) as x", &["!42P16"]),
    ])
    .await;
}

/// `pg_prepared_statements`: what the session's `PREPARE`s made.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_prepared_statements_are_listed() {
    agree(&[
        ("create table t (id int primary key, a numeric, b text)", &[]),
        ("insert into t values (1, 1, 'x')", &[]),
        ("prepare pp (int, varchar) as select id, a, b from t where id = $1 and b = $2", &[]),
        ("prepare p2 as select id from t", &[]),
        ("prepare p3 as delete from t where id = 7", &[]),
        ("select name, parameter_types, result_types, from_sql from pg_prepared_statements order by name", &["p2,{},{integer},t", "p3,{},NULL,t", "pp,{integer,\"character varying\"},{integer,numeric,text},t"]),
        ("select name, position('select id, a, b' in statement) > 0 as here from pg_catalog.pg_prepared_statements where name = 'pp'", &["pp,t"]),
        ("execute p2", &["1"]),
        ("execute pp (1, 'x')", &["1,1,x"]),
        ("select name, generic_plans, custom_plans from pg_prepared_statements where from_sql order by name", &["p2,1,0", "p3,0,0", "pp,0,1"]),
        ("select count(*) from pg_prepared_statements where prepare_time <= clock_timestamp()", &["3"]),
        ("deallocate pp", &[]),
        ("select p.name from pg_prepared_statements p order by p.name", &["p2", "p3"]),
        ("deallocate all", &[]),
        ("select count(*) from pg_prepared_statements", &["0"]),
    ])
    .await;
}

/// A function's values are kept for as many sets of arguments as a statement comes to: they are noted some at a time (`kept_rows`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn functions_run_for_any_number_of_rows() {
    agree(&[
        ("create table t (id int primary key, a int)", &[]),
        ("insert into t select n, n % 7 from generate_series(1, 3000) n", &[]),
        ("create function g(x int) returns int language plpgsql as $$ declare r int := 0; begin for i in 1..2 loop r := r + x; end loop; return r; end $$", &[]),
        ("create function h(x text) returns text language plpgsql as $$ begin for i in 1..1 loop null; end loop; return x || x; end $$", &[]),
        ("create function rows_of(x int) returns table (n int) language plpgsql as $$ begin for i in 1..2 loop n := x + i; return next; end loop; end $$", &[]),
        ("select count(*), sum(g(id)) from t", &["3000,9003000"]),
        ("select count(*) from t where g(id) % 4 = 0 and g(a) < 5", &["643"]),
        ("select sum(length(h(repeat('x', id % 50) || id))) from t", &["168786"]),
        ("select max(g(g(id))) from t", &["12000"]),
        ("select count(*), sum(n) from t, rows_of(t.id)", &["6000,9012000"]),
        ("create table seen (n int)", &[]),
        ("create function w(x int) returns int language plpgsql as $$ begin insert into seen values (x); return x + 1; end $$", &[]),
        ("create table made (id int, v int)", &[]),
        ("insert into made select id, w(id) from t", &[]),
        ("select count(*), sum(v - id), max(v) from made", &["3000,3000,3001"]),
        ("select count(*), count(distinct n) from seen", &["3000,3000"]),
    ])
    .await;
}

/// What a function has to say is told once for each time it is run, however
/// often the statement's query is read for its arguments.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_functions_notices_come_once_for_each_run() {
    use super::feature_round_tests::db;
    use super::owner_tests::{ok, session};
    let db = db().await;
    let mut s = session(&db);
    for sql in [
        "create table t (id int primary key)",
        "insert into t select n from generate_series(1, 2000) n",
        "create function g(x int) returns int language plpgsql as $$ declare r int := 0; begin for i in 1..2 loop r := r + x; end loop; raise notice 'of %', x; return r; end $$",
    ] {
        ok(&db, &mut s, sql).await;
    }
    let mut said = super::r14_undo_tests::notices(&db, &mut s, "select sum(g(id)) from t").await;
    assert_eq!(said.len(), 2000);
    said.sort();
    said.dedup();
    assert_eq!(said.len(), 2000);
}
/// A correlated subquery over a text key, several keys or a range is asked for all outer values at once (`rql::asked_together`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn subqueries_over_texts_several_keys_and_ranges_are_asked_together() {
    agree(&[
        ("create table o (id int primary key, a int, b text, c varchar(9))", &[]),
        ("insert into o select n, n % 7, 'k' || (n % 30), 'c' || (n % 5) from generate_series(1, 60) n", &[]),
        ("insert into o values (61, null, null, null)", &[]),
        ("create table u (k text, n int, v int, c varchar(9))", &[]),
        ("insert into u select 'k' || (n % 25), n % 7, n, 'c' || (n % 5) from generate_series(1, 175) n", &[]),
        ("create table once (k text primary key, v int)", &[]),
        ("insert into once select 'k' || n, n * 10 from generate_series(0, 24) n", &[]),
        ("create table band (lo int primary key, hi int, name text)", &[]),
        ("insert into band values (0, 2, 'low'), (2, 5, 'mid'), (5, 6, 'high')", &[]),
        ("select count(*), count(v), sum(v) from (select (select once.v from once where once.k = o.b) v from o) s", &["61,50,6000"]),
        ("select id, (select once.v from once where once.k = o.b) from o where id in (24, 25, 26, 61) or id > 58 order by id", &["24,240", "25,NULL", "26,NULL", "59,NULL", "60,0", "61,NULL"]),
        ("select sum(v), count(v) from (select (select u.v from u where u.k = o.b and u.n = o.a order by u.v desc limit 1) v from o) s", &["3125,50"]),
        ("select sum(v), count(*) filter (where v = 0) from (select (select count(*) from u where u.k = o.b and u.n = o.a) v from o) s", &["50,11"]),
        ("select sum(v), count(v) from (select (select max(u.v) + o.a from u where u.k = o.b and u.c = o.c) v from o) s", &["8300,50"]),
        ("select sum(length(v)), count(v) from (select (select name from band where o.a >= lo and o.a < hi) v from o) s", &["164,52"]),
        ("select sum(v), count(*) filter (where v = 0) from (select (select count(*) from band where lo < o.a) v from o) s", &["94,9"]),
        ("select o.id, x.v from o, lateral (select u.v from u where u.k = o.b and u.c = o.c) x where o.id < 4 order by 1, 2", &["1,1", "1,26", "1,51", "1,76", "1,101", "1,126", "1,151", "2,2", "2,27", "2,52", "2,77", "2,102", "2,127", "2,152", "3,3", "3,28", "3,53", "3,78", "3,103", "3,128", "3,153"]),
        ("select count(*), sum(x.v) from o, lateral (select u.v from u where u.k = o.b and u.n < o.a) x", &["150,13183"]),
        ("create function of_text(x text) returns int language sql stable as $$ select once.v from once where once.k = x $$", &[]),
        ("create function of_two(x text, y int) returns bigint language sql stable as $$ select sum(u.v) from u where u.k = x and u.n = y $$", &[]),
        ("select sum(of_text(b)), count(of_text(b)), sum(of_two(b, a)), count(of_two(b, a)) from o", &["6000,50,3125,50"]),
        ("select count(*) from o p, o q where p.id = q.id and (select once.v from once where once.k = p.b and once.v > q.a) is not null", &["48"]),
    ])
    .await;
}

/// A subquery with `random()` or `nextval()` is run for each row, however many there are.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_item_that_answers_anew_runs_for_every_row() {
    agree(&[
        ("create table o (id int primary key, a int)", &[]),
        ("insert into o select n, n % 3 from generate_series(1, 100100) n", &[]),
        ("create table d (k int primary key, v int)", &[]),
        ("insert into d values (0, 1), (1, 2), (2, 3)", &[]),
        ("create sequence s", &[]),
        ("select count(*), count(distinct x) > 100000 from (select (select d.v + random() from d where d.k = o.a) x from o) q", &["100100,t"]),
        ("select count(distinct x), max(x) - min(x) from (select (select nextval('s') + 0 * d.v from d where d.k = o.a) x from o) q", &["100100,100099"]),
        ("select count(distinct x) from (select (select max(d.v) + random() from d where d.k > o.a + 1) x from o) q where x is not null", &["33366"]),
        ("select count(distinct x) > 100 from (select (select max(d.v) + random() from d where d.k > o.a) x from o where id < 200) q", &["t"]),
        ("select count(distinct x) from (select id, (select d.v + random() from d where d.k = o.a) x from o order by id limit 7) q", &["7"]),
        ("select count(distinct x), count(distinct y), count(distinct z) from (select (select d.v from d where d.k = o.a) z, (select d.v + random() from d where d.k = o.a) x, (select d.v + random() from d where d.k = o.a) y from o where id < 50) q", &["49,49,3"]),
    ])
    .await;
}

/// A constant on the left of `IS NULL` and `IN`, over a table.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_constant_may_stand_on_the_left_of_a_test() {
    agree(&[
        ("create table t (id int primary key, a int)", &[]),
        ("insert into t values (1, 10), (2, null), (3, 30)", &[]),
        ("select id from t where (1) is not null order by 1", &["1", "2", "3"]),
        ("select id from t where id > 1 or (1.5) is null order by 1", &["2", "3"]),
        ("select id from t where not ('a') is null and id < 3 order by 1", &["1", "2"]),
        ("select id from t where now() is not null order by 1", &["1", "2", "3"]),
        ("select id from t where 1. in (id, 2) order by 1", &["1"]),
        ("select id from t where 1. not in (id, 2) order by 1", &["2", "3"]),
        ("select id from t where a between 1 and 20 is null order by 1", &["2"]),
        ("select count(*) from t having (1) is not null", &["3"]),
        ("select * from (select 1 as x) s where (1) is not null", &["1"]),
        ("update t set a = 0 where (1) is null", &[]),
        ("select 5. in (5, 6), 5., (5.) is null", &["t,5,f"]),
        ("select id from t order by a using > nulls last", &["3", "1", "2"]),
    ])
    .await;
}

/// A derived table's unnamed column, read by the name PostgreSQL gives it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unnamed_column_is_read_in_a_condition() {
    agree(&[
        ("create table t (id int primary key, a int)", &[]),
        ("insert into t values (1, 10), (2, 20), (3, 30)", &[]),
        ("select s.\"?column?\" from (select 1) s where s.\"?column?\" = 1", &["1"]),
        ("select * from (select id + 1 from t) s where \"?column?\" > 2 order by 1", &["3", "4"]),
        ("select s.\"?column?\" from (select id + 1 from t) s where s.\"?column?\" > 2 order by s.\"?column?\" desc", &["4", "3"]),
        ("select t.id from t join (select id + 1 from t) s on s.\"?column?\" = t.id order by 1", &["2", "3"]),
        ("select s.\"?column?\", count(*) from (select id % 2 from t) s group by s.\"?column?\" order by 1", &["0,1", "1,2"]),
        ("with s as (select id + 1, a from t) select \"?column?\", a from s where \"?column?\" > 2 order by 1", &["3,20", "4,30"]),
        ("select s.\"?column?\" from (select 1 union select 2) s where s.\"?column?\" > 1", &["2"]),
        ("select s.\"?column?\" from (select 1, 2) s", &["!42702"]),
        ("select s.\"?column?\" from (values (1)) s", &["!42703"]),
        ("select x.\"?column?\" from (select 1) s, lateral (select 2) x where x.\"?column?\" = 2", &["2"]),
    ])
    .await;
}

/// `FETCH FIRST ... WITH TIES` over any query.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn with_ties_takes_the_rows_equal_to_the_last() {
    agree(&[
        ("create table t (id int primary key, a int, b text)", &[]),
        ("insert into t values (1,1,'x'),(2,1,'y'),(3,2,'x'),(4,2,'z'),(5,3,null)", &[]),
        ("select count(*) from (select * from t order by a fetch first 3 rows with ties) s", &["4"]),
        ("select * from t where id < 5 order by a desc fetch first row with ties", &["3,2,x", "4,2,z"]),
        ("select a + 1 from t order by a fetch first 1 row with ties", &["2", "2"]),
        ("select a::text from t order by a offset 1 rows fetch next 2 rows with ties", &["1", "2", "2"]),
        ("select count(*), max(n) from (select a, count(*) n from t group by a order by 2 desc fetch first 1 row with ties) s", &["2,2"]),
        ("select count(*) from (select b, sum(a) from t group by b order by count(*) desc fetch first 2 rows with ties) s", &["4"]),
        ("select distinct a from t order by a fetch first 2 rows with ties", &["1", "2"]),
        ("select a from t union all select 1 order by 1 fetch first 1 row with ties", &["1", "1", "1"]),
        ("select * from t order by a fetch first 0 rows with ties", &[]),
        ("create table kept as select * from t order by a fetch first 1 row with ties", &[]),
        ("select id from kept order by id", &["1", "2"]),
        ("select * from t fetch first 1 row with ties", &["!42601"]),
    ])
    .await;
}

/// An aggregate of a query without a FROM folds its one row.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_aggregate_needs_no_from() {
    agree(&[
        ("select sum(1), avg(2), count(*), max(3)", &["1,2.0000000000000000,1,3"]),
        ("select sum(1) + 1", &["2"]),
        ("select string_agg('a', ',')", &["a"]),
        ("select string_agg('a', ',' order by 1) where false", &["NULL"]),
        ("select array_agg(1), array_agg('x'::text), array_agg(row(1, 'a b')), array_agg('{1,2}'::int[])", &["{1},{x},{\"(1,\\\"a b\\\")\"},{{1,2}}"]),
        ("select json_agg(1), bool_and(true), stddev(1)", &["[1],t,NULL"]),
        ("select count(*) where false", &["0"]),
        ("select max(1) where false", &["NULL"]),
        ("select count(*) filter (where true)", &["1"]),
        ("select (select sum(5)) + 1", &["6"]),
        ("select sum(1) union all select 2 order by 1", &["1", "2"]),
        ("select (select sum(v.a)) from (values (1),(2)) v(a)", &["3"]),
        ("select a from (values (1),(2)) v(a) where a = (select sum(1))", &["1"]),
    ])
    .await;
}

/// An aggregate of the outer query's columns, in a subquery with no FROM, is
/// the outer query's; of a function's arguments, it is the function's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_aggregate_is_of_the_query_whose_columns_it_reads() {
    agree(&[
        ("create table af (id int primary key, g int, v int)", &[]),
        ("insert into af values (1,1,10),(2,1,20),(3,2,30),(4,2,null)", &[]),
        ("create function af_sum(x int) returns bigint language sql as 'select sum(x)'", &[]),
        ("create function af_own(x int) returns bigint language sql begin atomic select (select sum(x)) from af limit 1; end", &[]),
        ("select af_own(5)", &["5"]),
        ("select (select sum(af.v)) from af", &["60"]),
        ("select g, (select sum(af.v)) from af group by g order by 1", &["1,30", "2,30"]),
        ("select g, (select sum(v) + 1 as s) from af group by g order by 1", &["1,31", "2,31"]),
        ("select g, (select count(*) + sum(af.v)) from af group by g order by 1", &["1,31", "2,31"]),
        ("select g from af group by g having (select sum(af.v)) >= 30 order by (select max(af.v)) desc", &["2", "1"]),
        ("select (select count(*) filter (where af.v > 10)) from af", &["2"]),
        ("select (select sum(af.v) where af.g = 1) from af group by g order by 1", &["30", "NULL"]),
        ("select (select sum(1)) from af", &["1", "1", "1", "1"]),
        ("select exists (select sum(af.v)) from af", &["t"]),
        ("select array(select max(af.v)) from af", &["{30}"]),
        ("select x.s from (select (select max(af.v)) as s from af) x", &["30"]),
        ("select id, af_sum(v) from af order by id", &["1,10", "2,20", "3,30", "4,NULL"]),
        ("select af_sum(v) + 1 from af where id < 3 order by 1", &["11", "21"]),
        ("select id from af where id = (select max(af.id))", &["!42803"]),
        ("select v, (select sum(af.id)) from af", &["!42803"]),
    ])
    .await;
}

/// A constant's cast on the left of IN.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_constants_cast_may_stand_before_a_list() {
    agree(&[
        ("select a from (values (1),(3)) v(a) where 1::int in (a, 2)", &["1"]),
        ("select a from (values (1),(3)) v(a) where '1'::int not in (a, 2) and a > 0", &["3"]),
        ("select a from (values (1),(3)) v(a) where a = 3 or (1::int in (a, 2)) order by a", &["1", "3"]),
    ])
    .await;
}

/// A WITH in a WITH query hides the name of that query.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_nested_recursion_may_have_the_name_of_the_one_around_it() {
    agree(&[
        ("with recursive r as (with recursive r as (select 1 a union all select a+1 from r where a<3) select a from r union all select a+10 from r where a<20) select count(*) from r", &["6"]),
        ("with recursive r(n) as (select 1 union all select n+1 from r where n<2), q as (with recursive r(n) as (select 10 union all select n+1 from r where n<11) select n from r) select * from r, q order by 1,2", &["1,10", "1,11", "2,10", "2,11"]),
        ("select sum(a) over (w) from (values (1),(2)) v(a) window w as (order by row_number() over ())", &["!42P20"]),
    ])
    .await;
}

/// A derived table in an EXISTS or IN reads the outer row of the table it reads itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_table_reads_itself_inside_a_derived_table() {
    agree(&[
        ("create table st (id int primary key, a int)", &[]),
        ("insert into st values (1,1),(2,2),(3,1)", &[]),
        ("select id from st where exists (select * from (select 1 from st s2 where s2.id = st.id + 1) w) order by 1", &["1", "2"]),
        ("select id from st where not exists (select * from (select 1 from st as s2 where s2.id = st.id + 1) w) order by 1", &["3"]),
        ("select id from st where a in (select a from (select a from st s2 where s2.id = st.id + 1) w) order by 1", &[]),
        ("select id, exists (select * from (select 1 from only st s2 where s2.id = st.id + 1) w) from st order by 1", &["1,t", "2,t", "3,f"]),
        ("select id from st where a = any (select a from (select a from st s2 where s2.id = st.id) w) order by 1", &["1", "2", "3"]),
        ("select id from st where exists (with w as (select 1 from st s2 where s2.id = st.id + 1) select * from w) order by 1", &["1", "2"]),
        ("select id from st where exists (select * from (select 1 from st z, st s2 where s2.id = st.id + 1 and z.id = 1) w) order by 1", &["1", "2"]),
        ("delete from st where exists (select * from (select 1 from st s2 where s2.id = st.id + 1) w) returning id", &["1", "2"]),
    ])
    .await;
}

/// PostgreSQL's cast functions, by their types' names.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cast_may_be_written_as_a_call() {
    agree(&[
        ("create table t (id int primary key, a int)", &[]),
        ("insert into t values (1,1),(2,2)", &[]),
        ("select int4(3.7), int8(5), float8(2), text(3)", &["4,5,2,3"]),
        ("select id, text(a) || 'x', int4(id::text || a::text) from t where int8(a) > 1", &["2,2x,22"]),
        ("select int4(text(a)) from t order by int4(a) desc", &["2", "1"]),
        ("select s.int4 + 1, s.text from (select int4(a), text(id) from t) s order by 1", &["2,1", "3,2"]),
        ("select distinct int8(a) from t order by int8(a)", &["1", "2"]),
        ("select int4('x')", &["!22P02"]),
    ])
    .await;
}

/// A row of values beside the row a subquery gives.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_is_compared_with_a_subquerys() {
    agree(&[
        ("create table t (id int primary key, a int)", &[]),
        ("insert into t values (1,1),(2,2),(3,null)", &[]),
        ("select id from t where (id, a) = (select 1, 1)", &["1"]),
        ("select id from t where (id, a) = (select o.id, o.a from t o where o.id = t.id) order by 1", &["1", "2"]),
        ("select id from t where not (id, a) = (select 1, 1) order by 1", &["2", "3"]),
        ("select id, (id, a) <> (select 3, 1) from t order by 1", &["1,t", "2,t", "3,NULL"]),
        ("select id from t where (id, a) >= (select 2, 2) order by 1", &["2", "3"]),
        ("select id from t where (id, a) = (select id, a from t)", &["!21000"]),
        ("select id from t where (id, a) = (select 1, 1 where false)", &[]),
        ("select id from t where (id, a) = (select 1)", &["!42601"]),
        ("select id, (id, a) = (select 1, 2, 3) from t", &["!42601"]),
        ("select (1, 2) = (select 1, 2)", &["t"]),
        ("update t set a = 9 where row(id, a) = (select 2, 2) returning id", &["2"]),
        ("create table c (c0 int, c1 int)", &[]),
        ("insert into c values (1,1),(2,2)", &[]),
        ("select c0 from c where (c0, c1) = (select 2, 2)", &["2"]),
    ])
    .await;
}

/// A range beside an equality pairs a row with many outer values, and a first
/// row's `nextval()` is called for that row alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn values_alike_in_an_equality_are_asked_for_the_rows_of_each() {
    agree(&[
        ("create table ev (kind text, at int, v int)", &[]),
        ("insert into ev select 'k' || (n % 2), n, n from generate_series(1, 400) n", &[]),
        ("create table ask (id int primary key, kind text, at int)", &[]),
        ("insert into ask select n, 'k' || (n % 2), n * 3 from generate_series(1, 100) n", &[]),
        ("select sum(v), count(v) from (select (select ev.v from ev where ev.kind = ask.kind and ev.at < ask.at order by ev.at desc limit 1) v from ask) s", &["14950,100"]),
        ("select sum(v) from (select (select count(*) from ev where ev.kind = ask.kind and ev.at < ask.at) v from ask) s", &["7500"]),
        ("create table o (id int primary key, a int)", &[]),
        ("insert into o select n, n % 3 from generate_series(1, 40) n", &[]),
        ("create table d (k int primary key, v int)", &[]),
        ("insert into d values (0, 1), (1, 2), (2, 3), (3, 4)", &[]),
        ("create sequence sq", &[]),
        ("select sum(x) from (select (select nextval('sq') from d where d.k >= o.a limit 1) x from o) q", &["820"]),
        ("select nextval('sq')", &["41"]),
    ])
    .await;
}
