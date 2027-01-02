//! What queries, row comparisons and calls answer. Every answer is
//! PostgreSQL 18's.

use super::k1_function_tests::agree;

/// `WITH TIES` beside `DISTINCT ON`, a `*` and `FOR UPDATE`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ties_go_with_distinct_on_and_with_locks() {
    agree(&[
        ("create table t1(id int primary key, a int, b int, s text)", &[]),
        ("insert into t1 select g, g%4, g%3, 's'||(g%5) from generate_series(1,24) g", &[]),
        ("select distinct on (a) a,id%4 from t1 order by a fetch first 2 rows with ties", &["0,0", "1,1"]),
        ("select distinct on (a) a,b from t1 order by a,b fetch first 2 rows with ties", &["0,0", "1,0"]),
        ("select distinct on (a) id from t1 order by a,b,id fetch first 3 rows with ties", &["12", "9", "6"]),
        ("select distinct on (b) b,a,id from t1 order by b desc,a,id offset 1 fetch first 1 rows with ties", &["1,0,4"]),
        ("select distinct on (a,b) a,b,id from t1 order by a,b desc,id fetch first 5 rows with ties", &["0,2,8", "0,1,4", "0,0,12", "1,2,5", "1,1,1"]),
        ("select distinct on (a) a, count(*) from t1 group by a,b order by a fetch first 2 rows with ties", &["0,2", "1,2"]),
        ("select a from t1 order by a fetch first 2 rows with ties for update", &["0", "0", "0", "0", "0", "0"]),
        ("select * from t1 order by a,b,id offset 1 fetch first 1 rows with ties for update", &["24,0,0,s4"]),
        ("select a from t1 order by a desc fetch first 3 rows with ties for share", &["3", "3", "3", "3", "3", "3"]),
        ("select b,a from t1 where b=1 order by a fetch first 1 rows with ties for update nowait", &["1,0", "1,0"]),
        ("select id,a from t1 order by a fetch first 0 rows with ties for update", &[]),
        ("select t1.b,x.b from t1 join t1 x on x.id=t1.id order by t1.b,t1.id>12 fetch first 1 rows with ties for update of t1", &["0,0", "0,0", "0,0", "0,0"]),
        ("select count(*) from (select * from t1 order by 2 fetch first 1 rows with ties) q", &["6"]),
        ("select * from (select * from t1 order by 2 fetch first 1 rows with ties) q order by id", &["4,0,1,s4", "8,0,2,s3", "12,0,0,s2", "16,0,1,s1", "20,0,2,s0", "24,0,0,s4"]),
        ("select id,a from t1 where b=1 order by a fetch first 1 rows with ties for update skip locked", &["!42601"]),
        ("select * from (select a from t1 order by a fetch first 2 rows with ties for update) q", &["0", "0", "0", "0", "0", "0"]),
        ("update t1 set s=s where id in (select id from t1 order by a fetch first 2 rows with ties for update) returning a", &["0", "0", "0", "0", "0", "0"]),
        ("with q as (select id from t1 order by a fetch first 2 rows with ties for update) select count(*) from q", &["6"]),
        ("select id from t1 where exists (select x.a from t1 x where x.b=t1.b order by x.a fetch first 1 rows with ties for update) and id<4 order by id", &["1", "2", "3"]),
        ("select a from t1 order by a offset 1 fetch first 0 rows with ties", &[]),
        ("select a from t1 order by a offset 5 fetch first 1 rows with ties", &["0"]),
    ])
    .await;
}

/// `GROUP BY ()` is one group, of no rows too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_group_by_may_name_nothing() {
    agree(&[
        ("create table t1(id int primary key, a int, b int, s text)", &[]),
        ("insert into t1 select g, g%4, g%3, 's'||(g%5) from generate_series(1,24) g", &[]),
        ("select count(*) from t1 group by ()", &["24"]),
        ("select 1 from t1 group by ()", &["1"]),
        ("select sum(a),max(b) from t1 where id<0 group by ()", &["NULL,NULL"]),
        ("select 1 from t1 where id<0 group by ()", &["1"]),
        ("select 7 group by ()", &["7"]),
        ("select a,count(*) from t1 group by a, () order by 1", &["0,6", "1,6", "2,6", "3,6"]),
        ("select a,count(*) from t1 group by (), a order by 1", &["0,6", "1,6", "2,6", "3,6"]),
        ("select a,count(*) from t1 group by grouping sets ((),(a)) order by 1", &["0,6", "1,6", "2,6", "3,6", "NULL,24"]),
        ("select a,count(*) from t1 group by grouping sets ((a),()) order by 1", &["0,6", "1,6", "2,6", "3,6", "NULL,24"]),
        ("select count(*) from t1 group by grouping sets (())", &["24"]),
        ("select count(*) from t1 group by grouping sets ((),())", &["24", "24"]),
        ("select count(*) from t1 where false group by grouping sets ((),())", &["0", "0"]),
        ("select a,b,count(*),grouping(a,b) from t1 group by grouping sets ((a,b),(a),()) order by 1,2,4", &["0,0,2,0", "0,1,2,0", "0,2,2,0", "0,NULL,6,1", "1,0,2,0", "1,1,2,0", "1,2,2,0", "1,NULL,6,1", "2,0,2,0", "2,1,2,0", "2,2,2,0", "2,NULL,6,1", "3,0,2,0", "3,1,2,0", "3,2,2,0", "3,NULL,6,1", "NULL,NULL,24,3"]),
        ("select a,count(*) from t1 group by rollup(a), () order by 1,2", &["0,6", "1,6", "2,6", "3,6", "NULL,24"]),
        ("select a,count(*) from t1 group by grouping sets ((a),(),()) order by 1,2", &["0,6", "1,6", "2,6", "3,6", "NULL,24", "NULL,24"]),
        ("select a,count(*) from t1 group by grouping sets (a, rollup(b)) order by 1,2", &["0,6", "1,6", "2,6", "3,6", "NULL,8", "NULL,8", "NULL,8", "NULL,24"]),
        ("select a from t1 group by ()", &["!42803"]),
        ("select count(*) from t1 group by () order by 1 limit 1", &["24"]),
        ("select * from (select max(id) m from t1 group by ()) q", &["24"]),
        ("select distinct count(*) from t1 group by ()", &["24"]),
        ("select count(*) from t1 group by () union all select 5", &["24", "5"]),
        ("select a,(max(b),a)>(1,1) from t1 group by a order by 1", &["0,t", "1,t", "2,t", "3,t"]),
        ("select count(*) from t1 group by () having count(*)>100", &[]),
        ("select a, count(*) from t1 group by distinct a order by 1", &["0,6", "1,6", "2,6", "3,6"]),
        ("select a, count(*) from t1 group by all a order by 1", &["0,6", "1,6", "2,6", "3,6"]),
        ("select a, b, count(*) from t1 group by distinct rollup(a,b), rollup(a) order by 1,2,3", &["0,0,2", "0,1,2", "0,2,2", "0,NULL,6", "1,0,2", "1,1,2", "1,2,2", "1,NULL,6", "2,0,2", "2,1,2", "2,2,2", "2,NULL,6", "3,0,2", "3,1,2", "3,2,2", "3,NULL,6", "NULL,NULL,24"]),
        ("select count(*) over () from t1 group by ()", &["1"]),
        ("select max(id), count(*) over () from t1 group by ()", &["24,1"]),
        ("select sum(count(*)) over () from t1 group by ()", &["24"]),
        ("select (select max(b) from t1) from t1 group by ()", &["2"]),
        ("select (select max(b) from t1) from t1 where false having true", &["2"]),
        ("select 3 having true", &["3"]),
        ("select 3 having false", &[]),
        ("select * from t1 group by grouping sets (())", &["!42803"]),
    ])
    .await;
}

/// The subquery's `*`, and aggregates and windows in the row.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_is_compared_with_a_whole_one() {
    agree(&[
        ("create table t1(id int primary key, a int, b int, s text)", &[]),
        ("insert into t1 select g, g%4, g%3, 's'||(g%5) from generate_series(1,24) g", &[]),
        ("create table b1(x int, y int)", &[]),
        ("insert into b1 values (1,1)", &[]),
        ("select id from t1 where (a,b)=(select * from b1) order by 1", &["1", "13"]),
        ("select id from t1 where (a,b)=(select b1.* from b1) order by 1", &["1", "13"]),
        ("select id from t1 where (a,b)<(select * from b1) order by 1", &["4", "8", "9", "12", "16", "20", "21", "24"]),
        ("select id from t1 where (a,b,id)=(select * from b1) order by 1", &["!42601"]),
        ("select id from t1 where (a,b)<>(select * from b1) order by 1", &["2", "3", "4", "5", "6", "7", "8", "9", "10", "11", "12", "14", "15", "16", "17", "18", "19", "20", "21", "22", "23", "24"]),
        ("select a from t1 group by a having (max(a),1)>(2,0) order by 1", &["2", "3"]),
        ("select (max(a),1)>(3,0), (max(a),min(b))=(3,0), row(max(a),count(*))<(4,1) from t1", &["t,t,t"]),
        ("select a,(max(b),a)>(1,1) from t1 group by a order by 1", &["0,t", "1,t", "2,t", "3,t"]),
        ("select a from t1 group by a having (max(a),1)=(select 3,1) order by 1", &["3"]),
        ("select a from t1 group by a having (max(a),1)=(select * from (values(3,1)) v) order by 1", &["3"]),
        ("update t1 set s='u' where (id,a)=(select max(id),0 from t1) returning id", &["24"]),
        ("update t1 set s='u' where (id,a)=(select * from b1) returning id", &["1"]),
        ("delete from t1 where (id,a)=(select max(id),0 from t1) returning id", &["24"]),
        ("select id, (rank() over (order by a, id), 1) = (select x, y from b1) from t1 order by id limit 3", &["1,f", "2,f", "3,f"]),
        ("select a, (count(*), max(b)) > (select * from b1 where x = t1.a) from t1 group by a order by a", &["0,NULL", "1,t", "2,NULL", "3,NULL"]),
        ("select a from t1 group by a having (max(a),1) = (select * from b1 where false)", &[]),
        ("select a from t1 group by a having (max(a),1) = (select 1)", &["!42601"]),
        ("select count(*) from t1 where (a,b) = (select b1.*, 1 from b1)", &["!42601"]),
    ])
    .await;
}

/// Rows that are alike have each their own value, whatever they are joined to.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_volatile_subquery_is_asked_for_each_row() {
    agree(&[
        ("create table v1(id int primary key, k int, r float)", &[]),
        ("insert into v1 select g,1,0 from generate_series(1,20) g", &[]),
        ("create table v2(id int primary key, k int, z int)", &[]),
        ("insert into v2 select g,1,g from generate_series(1,3) g", &[]),
        ("create table nk(k int, z int)", &[]),
        ("insert into nk select 1,1 from generate_series(1,20)", &[]),
        ("create function vf(i int) returns float language sql volatile as 'select random()+i'", &[]),
        ("select count(distinct x) c1 from (select (select random() from v2 where v2.k=v1.k limit 1) x from v1) q", &["20"]),
        ("select count(distinct x) c2 from (select (select max(random()) from v2 where v2.k=v1.k) x from v1) q", &["20"]),
        ("select count(distinct x) c3 from (select (select random()+v1.k) x from v1) q", &["20"]),
        ("select count(distinct x) c4 from (select (select vf(v1.k)) x from v1) q", &["20"]),
        ("select count(distinct x) c7 from (select array(select random() from v2 where v2.k=v1.k) x from v1) q", &["20"]),
        ("select count(*) between 1 and 19 c8 from v1 where (select random() from v2 where v2.k=v1.k limit 1)<0.5", &["t"]),
        ("select count(*) between 1 and 19 c9 from v1 where 0.5>(select random()+v1.k-1)", &["t"]),
        ("update v1 set r=(select random() from v2 where v2.k=v1.k limit 1)", &[]),
        ("select count(distinct r) c13 from v1", &["20"]),
        ("update v1 set (r)=row((select random()+v1.k))", &[]),
        ("select count(distinct r) c15 from v1", &["20"]),
        ("select count(*) between 1 and 59 c17 from v1 join v2 on v1.k=v2.k and (select random()+v1.k-1+v2.k-1)<0.5", &["t"]),
        ("select count(distinct x) c19 from (select (select random() from v2 where v2.k=v1.k limit 1)+1 x from v1) q", &["20"]),
        ("select count(distinct x) c20 from (select case when id>0 then (select random() from v2 where v2.k=v1.k limit 1) end x from v1) q", &["20"]),
        ("select count(distinct x) c22 from (select coalesce((select random() from v2 b where b.k=v1.k limit 1),0) x from v1) q", &["20"]),
        ("select count(distinct x) c23 from (select (select (select random()+v1.k)) x from v1) q", &["20"]),
        ("insert into v1 select id+100,k,(select random() from v2 where v2.k=v1.k limit 1) from v1", &[]),
        ("select count(distinct r) c25 from v1 where id>100", &["20"]),
        ("select count(distinct x) c26 from (select (select random() from v2 where v2.k=v1.k limit 1) x from v1 order by id limit 10) q", &["10"]),
        ("select count(distinct x) c27 from (select (select gen_random_uuid() from v2 where v2.k=v1.k limit 1) x from v1) q", &["40"]),
        ("select count(distinct x) c32 from (select (select random()) x from v1) q", &["1"]),
        ("select count(*),count(distinct x) c39 from (select (select random() from v2 where v2.k=v1.k limit 1) x from v1,generate_series(1,30)) q", &["1200,1200"]),
        ("select count(*),count(distinct x) c40 from (select (select random() from v2 b where b.k=v1.k limit 1) x from v1,v2) q", &["120,120"]),
        ("select count(*),count(distinct x) c41 from (select (select random()+v1.k+v2.k) x from v1,v2) q", &["120,120"]),
        ("select count(*),count(distinct x) c42 from (select (select random()+v1.k+v2.id) x from v1,v2) q", &["120,120"]),
        ("select count(*),count(distinct x) c43 from (select (select random()+v1.k+v2.k) x from v1 join v2 on v1.k=v2.k) q", &["120,120"]),
        ("select count(*),count(distinct x) c44 from (select (select random()+v1.k+g) x from v1, generate_series(1,2) g) q", &["80,80"]),
        ("select count(*),count(distinct x) k1 from (select (select random() from v2 where v2.k=nk.k limit 1) x from nk) q", &["20,20"]),
        ("select count(*),count(distinct x) k2 from (select (select random() from v2 where v2.k=q.k limit 1) x from (select k from nk) q) q", &["20,20"]),
        ("select count(*),count(distinct x) k4 from (select (select random() from v2 where v2.k=g/g limit 1) x from generate_series(1,20) g) q", &["20,20"]),
        ("select count(*),count(distinct x) k5 from (select (select random()+g.k) x from (values(1),(1),(1)) g(k)) q", &["3,3"]),
        ("select count(*) between 1 and 19 k6 from nk where (select random() from v2 where v2.k=nk.k limit 1)<0.5", &["t"]),
        ("select count(*),count(distinct x) k7 from (select (select random() from v2 where v2.k=nk.k limit 1) x from nk order by 1) q", &["20,20"]),
        ("select count(*),count(distinct x) k8 from (select (select random()+nk.k) x from nk left join v2 on v2.id=nk.k+100) q", &["20,20"]),
        ("select count(*),count(distinct x) k9 from (select (select random()+v2.id) x from nk left join v2 on v2.id=nk.k+100) q", &["20,0"]),
        ("select count(distinct (select random()+nk.k)) k12 from nk", &["20"]),
        ("select sum((select 1 from v2 where v2.id=nk.k and random()<0.5)) between 1 and 19 k13 from nk", &["t"]),
        ("select count(*),count(distinct x) k14 from (select (select random()+v.k from v2 limit 1) x from v1 v join nk on nk.k=v.k) q", &["800,800"]),
        // One for each group, of a table with a key and without one.
        ("select count(*) from (select k,(select random() from v2 where v2.k=nk.k limit 1) from nk group by k) q", &["1"]),
        ("select count(*) from (select k, count(*), (select random() from v2 where v2.k=v1.k limit 1) from v1 group by k) q", &["1"]),
        ("select count(*) from (select v1.k,(select random() from v2 where v2.k=v1.k limit 1) x, count(*) from v1 join nk on nk.k=v1.k group by v1.k) q", &["1"]),
        ("select count(*) from (select k from v1 group by k having (select random() from v2 where v2.k=v1.k limit 1) >= 0) q", &["1"]),
        ("select max(c) from (select k, count(distinct (select random() from v2 where v2.k=nk.k limit 1)) c from nk group by k) q", &["20"]),
        ("delete from v1 where (select random()+v1.k-1)<0.5", &[]),
        ("select count(*) between 1 and 39 from v1", &["t"]),
    ])
    .await;
}

/// A trigger's `WHEN`, an index and a table's declarations, with another function of the name since; an `ON CONFLICT` names the index over the function that is meant now.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_is_kept_calls_the_function_it_was_made_with() {
    agree(&[
        ("create table s1(id int primary key, a int, v bigint)", &[]),
        ("create table s2(id int primary key, a int)", &[]),
        ("create function fs(n bigint) returns int immutable language sql as 'select ($1 % 10)::int'", &[]),
        ("create function trg() returns trigger language plpgsql as 'begin new.v := 77; return new; end'", &[]),
        ("create trigger tw before insert on s1 for each row when (fs(new.a) = 1) execute function trg()", &[]),
        ("create index sx on s2(fs(a))", &[]),
        ("create index sp on s2(a) where fs(a) = 1", &[]),
        ("create unique index su on s2((fs(a) + a))", &[]),
        ("insert into s1 values (1, 1, 0)", &[]),
        ("insert into s2 values (1, 1)", &[]),
        ("create function fs(n int) returns int immutable language sql as 'select 100 + $1 % 10'", &[]),
        ("insert into s1 values (2, 11, 0), (3, 2, 0)", &[]),
        ("insert into s2 values (2, 2)", &[]),
        ("select * from s1 order by 1", &["1,1,77", "2,11,77", "3,2,0"]),
        ("select fs(1), fs(1::bigint)", &["101,1"]),
        ("insert into s2 values (4, 2) on conflict ((fs(a) + a)) do nothing", &["!42P10"]),
        ("insert into s2 values (4, 2) on conflict ((fs(a::bigint) + a)) do nothing", &[]),
        ("insert into s2 values (5, 2) on conflict ((fs(a::bigint) + a)) do update set id = 50 returning id", &["50"]),
        ("drop function fs(bigint)", &["!2BP01"]),
        ("select action_condition from information_schema.triggers where trigger_name = 'tw' and action_condition like '%rdb%'", &[]),
        ("create trigger tn before insert on s1 for each row when (fs(new.a) = 105) execute function trg()", &[]),
        ("insert into s1 values (4, 5, 0), (5, 6, 0) returning id, v", &["4,77", "5,0"]),
        ("create table s3(id int primary key, a int, g int generated always as (fs(a)) stored, check (fs(a) > 100))", &[]),
        ("create unique index s3u on s3(fs(a::bigint), a)", &[]),
        ("insert into s3 values (1, 1) returning g", &["101"]),
        ("insert into s3 values (2, 1) on conflict (fs(a), a) do nothing", &["!42P10"]),
        ("insert into s3 values (2, 1) on conflict (fs(a::bigint), a) do nothing", &[]),
        ("insert into s3 values (2, 1) on conflict (fs(a::bigint), a) do update set id = 9 returning id", &["9"]),
        ("create table s4(id int primary key, a int)", &[]),
        ("create unique index s4u on s4(fs(a), a)", &[]),
        ("create index s4n on s4(fs(a))", &[]),
        ("insert into s4 values (1, 1)", &[]),
        ("insert into s4 values (2, 1) on conflict (fs(a), a) do nothing", &[]),
        ("insert into s4 values (2, 1) on conflict (fs(a::bigint), a) do nothing", &["!42P10"]),
        ("create unique index s4v on s4(fs(a::bigint), a)", &[]),
        ("insert into s4 values (2, 1) on conflict (fs(a), a) do update set id = 5 returning id", &["5"]),
        ("insert into s4 values (2, 1) on conflict (fs(a::bigint), a) do update set id = 6 returning id", &["6"]),
        ("drop trigger tn on s1", &[]),
        ("drop table s3", &[]),
        ("drop function fs(int)", &["!2BP01"]),
        ("drop table s4", &[]),
        ("drop function fs(int)", &[]),
        ("drop function fs(bigint)", &["!2BP01"]),
    ])
    .await;
}

/// An array of constants is read as a list is: by a key or an index.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_array_of_constants_is_read_as_a_list() {
    agree(&[
        ("create table ks(id int primary key, k bigint, s text, v varchar(5))", &[]),
        ("insert into ks select g, nullif(g%7,3), 's'||(g%5), 'v'||(g%4) from generate_series(1,200) g", &[]),
        ("create index ksk on ks(k)", &[]),
        ("select id from ks where id = any(array[5,7,900,-1]) order by 1", &["5", "7"]),
        ("select count(*) from ks where k = any(array[1,2])", &["58"]),
        ("select count(*) from ks where k <> all(array[1,2])", &["113"]),
        ("select count(*) from ks where not k = any(array[1,2])", &["113"]),
        ("select count(*) from ks where not (k <> all(array[1,2]))", &["58"]),
        ("select count(*) from ks where (k = any(array[1,2])) is null", &["29"]),
        ("select count(*) from ks where k = any(array[1,null])", &["29"]),
        ("select count(*) from ks where k <> all(array[1,null])", &["0"]),
        ("select count(*) from ks where s = any(array['s1','s''2','s3']) and v = some(array['v1','v2','vlonger'])", &["40"]),
        ("select count(*) from ks where id between 1 and 50 and k = any(array[1,2]::int[]) or id = any(array[60,61]::bigint[])", &["17"]),
        ("select count(*) from ks where id = any(array[1,3000000000])", &["1"]),
        ("select a.id from ks a join ks b on b.id = a.id + 1 where a.id = any(array[1,2]) and b.k = any(array[2,3]) order by 1", &["1"]),
        ("select id from ks where id = any(cast('{5,7}' as int[])) order by 1", &["5", "7"]),
        ("select count(*) from ks where id = any(cast('{}' as int[]))", &["0"]),
        ("select count(*) from ks where s = any(cast('{s1,\"s2\",null}' as text[])) and k <> all(array[1,2])", &["45"]),
        ("select count(*) from ks where s <> all(cast('{s1,null}' as text[]))", &["0"]),
        ("update ks set k = 100 where id = any(array[1,2,3])", &[]),
        ("delete from ks where id = any(array[1,4])", &[]),
        ("select id, k from ks where id < 6 order by 1", &["2,100", "3,100", "5,5"]),
    ])
    .await;
}

/// A cast to a type of two words, with no length: the whole value, wherever
/// the cast stands, and what an `INSERT … SELECT` stores.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cast_to_character_varying_keeps_the_whole_value() {
    agree(&[
        ("create table k(b text, n int)", &[]),
        ("insert into k values ('abcdef', 1)", &[]),
        ("select b::character varying from k", &["abcdef"]),
        ("select b::char varying, b::CHARACTER   VARYING, b::national character varying, b::nchar varying from k", &["abcdef,abcdef,abcdef,abcdef"]),
        ("select b::character varying as x, n from k where b::character varying = 'abcdef'", &["abcdef,1"]),
        ("select (b)::character varying, upper(b)::character varying, b::text::character varying, b::character varying||'z' from k", &["abcdef,ABCDEF,abcdef,abcdefz"]),
        ("select b::character varying(4), b::character, b::char, b::character(3) from k", &["abcd,a,a,abc"]),
        ("select v.b::character varying from unnest(array['abcdef']::text[]) as v(b)", &["abcdef"]),
        ("select max(b::character varying) from k group by b::character varying order by b::character varying", &["abcdef"]),
        ("create table s(x text)", &[]),
        ("insert into s select b::character varying from k", &[]),
        ("insert into s select v.b::char varying from unnest(array['ghijkl']::text[]) as v(b)", &[]),
        ("update s set x = x::character varying", &[]),
        ("select x from s order by x", &["abcdef", "ghijkl"]),
    ])
    .await;
}
