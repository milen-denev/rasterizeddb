//! Collations in subqueries, joins, calls and joined writes, upserts, queries
//! that write in a branch, and cursors, each with PostgreSQL 18's answer.
//! Driven as a client drives it.

use rclite::Arc;

use super::feature_round_tests::{db, db_for, ok, q};
use super::owner_tests::{Session, session};
use crate::core::database::Database;

/// The rows of `sql`, each as its cells with commas between, or `!` and the
/// code it fails with.
async fn answer(db: &Arc<Database>, s: &mut Session, sql: &str) -> Vec<String> {
    match q(db, s, sql).await {
        Ok(rows) => rows
            .iter()
            .map(|r| r.iter().map(|c| c.clone().unwrap_or_else(|| "NULL".into())).collect::<Vec<_>>().join(","))
            .collect(),
        Err(e) => vec![format!("!{}", e.split('\0').find_map(|f| f.strip_prefix('C')).unwrap_or(""))],
    }
}

/// Runs each statement in turn: `!` before one that has to run, and beside
/// any other PostgreSQL's rows. Says every one that differs.
async fn agree(cases: &[(&str, &[&str])]) {
    let written: Vec<&str> = cases.iter().map(|(sql, _)| *sql).collect();
    let db = db_for(&written.join(";")).await;
    let mut s = session(&db);
    let mut wrong = Vec::new();
    for (sql, expected) in cases {
        if let Some(sql) = sql.strip_prefix('!') {
            ok(&db, &mut s, sql).await;
            continue;
        }
        let given = answer(&db, &mut s, sql).await;
        if given != *expected {
            wrong.push(format!("{sql}\n  PostgreSQL {expected:?}\n  here       {given:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A case-insensitive outer column in a correlated subquery compares without
/// case wherever it stands.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_outer_column_compares_under_its_collation() {
    agree(&[
        ("!create table o (id int primary key, n text collate rdb_ci)", &[]),
        ("!create table b (id int primary key, t text, arr text[], n text collate rdb_ci)", &[]),
        ("!insert into o values (1,'Bob'),(2,'ann'),(3,null),(4,'zed')", &[]),
        ("!insert into b values (1,'BOB',array['bOb','x'],'bob'),(2,'Ann',array['ANN','ZED'],'ANN'),(3,'q',null,'Zed'),(4,'zed',array[null,'zeD'],null)", &[]),
        ("!create table w1 (id int primary key, n text collate rdb_ci, k int)", &[]),
        ("!insert into w1 values (1,'B',1),(2,'a',1),(3,'b',1),(4,'A',2),(5,null,2),(6,'C',2)", &[]),
        ("select o.id, (select string_agg(b.id::text, ',' order by b.id) from b where o.n = any(b.arr)) from o order by 1", &["1,1", "2,2", "3,NULL", "4,2,4"]),
        ("select o.id, (select string_agg(b.id::text, ',' order by b.id) from b where o.n <> all(b.arr)) from o order by 1", &["1,2", "2,1", "3,NULL", "4,1"]),
        ("select o.id from o where exists (select 1 from b where o.n = any(b.arr) and b.id > 1) order by 1", &["2", "4"]),
        ("select o.id, (select count(*) from b where b.t = any(array[o.n, 'Q'])) from o order by 1", &["1,2", "2,2", "3,1", "4,2"]),
        ("select o.id, (select string_agg(b.id::text, ',' order by b.id) from b where nullif(b.t, o.n) is null) from o order by 1", &["1,1", "2,2", "3,NULL", "4,4"]),
        ("select o.id, (select string_agg(b.id::text, ',' order by b.id) from b where nullif(o.n, b.t) is null) from o order by 1", &["1,1", "2,2", "3,1,2,3,4", "4,4"]),
        ("select o.id, (select string_agg(b.id::text, ',' order by b.id) from b where b.t between o.n and 'zz') from o order by 1", &["1,1,3,4", "2,1,2,3,4", "3,NULL", "4,4"]),
        ("select o.id, (select string_agg(b.id::text, ',' order by b.id) from b where b.t between symmetric o.n and 'cc') from o order by 1", &["1,1", "2,1,2", "3,NULL", "4,3,4"]),
        ("select o.id, (select string_agg(b.id::text, ',' order by b.id) from b where b.t not between symmetric 'cc' and o.n) from o order by 1", &["1,2,3,4", "2,3,4", "3,NULL", "4,1,2"]),
        ("select o.id, (select string_agg(b.id::text, ',' order by b.id) from b where o.n between b.t and 'ZZ') from o order by 1", &["1,1,2", "2,2", "3,NULL", "4,1,2,3,4"]),
        ("select o.id, (select string_agg(b.id::text, ',' order by b.id) from b where (o.n, 1) = (b.t, 1)) from o order by 1", &["1,1", "2,2", "3,NULL", "4,4"]),
        ("select o.id, (select string_agg(b.id::text, ',' order by b.id) from b where o.n > any(b.arr)) from o order by 1", &["1,2", "2,NULL", "3,NULL", "4,1,2"]),
        ("select o.id, (select string_agg(b.id::text, ',' order by b.id) from b where not (o.n = any(b.arr))) from o order by 1", &["1,2", "2,1", "3,NULL", "4,1"]),
        ("select o.id, (select string_agg(b.id::text, ',' order by b.id) from b where greatest(o.n, b.t) = 'BOB') from o order by 1", &["1,1,2", "2,1", "3,1", "4,NULL"]),
        ("select o.id, (select string_agg(b.id::text, ',' order by b.id) from b where b.n = any(array[o.n])) from o order by 1", &["1,1", "2,2", "3,NULL", "4,3"]),
        ("select o.id, (select string_agg(b.id::text, ',' order by b.id) from b where o.n = any('{BOB,ANN}')) from o order by 1", &["1,1,2,3,4", "2,1,2,3,4", "3,NULL", "4,NULL"]),
        ("select o.id, (select string_agg((o.n = any(b.arr))::text, ',' order by b.id) from b) from o order by 1", &["1,true,false", "2,false,true", "3,NULL", "4,false,true,true"]),
        ("select o.id, (select string_agg(coalesce(nullif(b.t, o.n), '-'), ',' order by b.id) from b) from o order by 1", &["1,-,Ann,q,zed", "2,BOB,-,q,zed", "3,BOB,Ann,q,zed", "4,BOB,Ann,q,-"]),
        ("select o.id, x.id from o cross join lateral (select b.id from b where o.n = any(b.arr)) x order by 1, 2", &["1,1", "2,2", "4,2", "4,4"]),
        ("select o.id, x.id from o left join lateral (select b.id from b where b.t between symmetric o.n and 'cc' order by b.id limit 1) x on true order by 1, 2", &["1,1", "2,1", "3,NULL", "4,3"]),
        ("select o.id, (select array_agg(b.id order by b.id) from b where o.n like any(array['b%', 'AN%'])) from o order by 1", &["1,{1,2,3,4}", "2,{1,2,3,4}", "3,NULL", "4,NULL"]),
        ("select o.id, (select string_agg(b.id::text, ',' order by b.id) from b where o.n = any(string_to_array('BOB,ann', ','))) from o order by 1", &["1,1,2,3,4", "2,1,2,3,4", "3,NULL", "4,NULL"]),
        ("select o.id, (select string_agg(b.id::text, ',' order by b.id) from b where o.n = any(array(select b2.t from b b2))) from o order by 1", &["1,1,2,3,4", "2,1,2,3,4", "3,NULL", "4,1,2,3,4"]),
        ("select o.id, (select string_agg(b.id::text, ',' order by b.id) from b where b.arr @> array[o.n]) from o order by 1", &["1,1", "2,2", "3,NULL", "4,2,4"]),
        ("select o.id, (select string_agg(b.id::text, ',' order by b.id) from b where position(o.n in b.t) > 0) from o order by 1", &["1,1", "2,2", "3,NULL", "4,4"]),
        ("select o.id, (select string_agg(b.id::text, ',' order by b.id) from b where b.t = any(array[lower(o.n)])) from o order by 1", &["1,1", "2,2", "3,NULL", "4,4"]),
    ])
    .await;
}

/// Joins of such a column and a binary one, rows, a `COLLATE` in a call, a
/// derived table and a view, texts made of such a column, and joined writes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_collation_is_kept_through_joins_calls_and_writes() {
    agree(&[
        ("!create table o (id int primary key, n text collate rdb_ci)", &[]),
        ("!create table b (id int primary key, t text, arr text[], n text collate rdb_ci)", &[]),
        ("!insert into o values (1,'Bob'),(2,'ann'),(3,null),(4,'zed')", &[]),
        ("!insert into b values (1,'BOB',array['bOb','x'],'bob'),(2,'Ann',array['ANN','ZED'],'ANN'),(3,'q',null,'Zed'),(4,'zed',array[null,'zeD'],null)", &[]),
        ("!create table w1 (id int primary key, n text collate rdb_ci, k int)", &[]),
        ("!insert into w1 values (1,'B',1),(2,'a',1),(3,'b',1),(4,'A',2),(5,null,2),(6,'C',2)", &[]),
        ("select o.id from o where (n, id) in (select t, id from b) order by 1", &["1", "2", "4"]),
        ("select b.id from b where (t, id) in (select n, id from o) order by 1", &["1", "2", "4"]),
        ("select b.id from b where (t, id) not in (select n, id from o where n is not null) order by 1", &["3"]),
        ("select b.id from b where (t, n) in (select n, n from o) order by 1", &["1", "2"]),
        ("select b.id from b where row(t, id) in (select n, id from o) order by 1", &["1", "2", "4"]),
        ("select o.id, b.id from o join b on o.n = any(b.arr) order by 1,2", &["1,1", "2,2", "4,2", "4,4"]),
        ("select x.id, y.id from (select id, n from o) x join b y on x.n = y.t order by 1,2", &["1,1", "2,2", "4,4"]),
        ("with x as (select id, n from o) select x.id, y.id from x join b y on x.n = y.t order by 1,2", &["1,1", "2,2", "4,4"]),
        ("select x.id, y.id from (select id, n from o) x join (select id, t from b) y on x.n = y.t order by 1,2", &["1,1", "2,2", "4,4"]),
        ("select o.id, y.id, n from o join (select id, t as n from b) y using (n) order by 1,2", &["1,1,Bob", "2,2,ann", "4,4,zed"]),
        ("with y(id2, n) as (select id, t from b) select id, id2, n from o natural join y order by 1,2", &["1,1,Bob", "2,2,ann", "4,4,zed"]),
        ("select o.id, y.id2, n from o left join (select id as id2, t as n from b) y using (n) order by 1,2", &["1,1,Bob", "2,2,ann", "3,NULL,NULL", "4,4,zed"]),
        ("select o.id, y.id2, n from o full join (select id as id2, t as n from b) y using (n) order by 1,2", &["1,1,Bob", "2,2,ann", "3,NULL,NULL", "4,4,zed", "NULL,3,q"]),
        ("select max(t collate rdb_ci) from b", &["zed"]),
        ("select upper(t collate rdb_ci) = 'bob' from b order by id", &["t", "f", "f", "f"]),
        ("select v from (select t collate rdb_ci as v from b) q where v = 'bob'", &["BOB"]),
        ("with q as (select t collate rdb_ci as v from b) select v from q where v = 'bob'", &["BOB"]),
        ("!create view vc as select id, t collate rdb_ci as v from b", &[]),
        ("select id from vc where v = 'bob'", &["1"]),
        ("!create view vd as select id from b where t collate rdb_ci = 'bob'", &[]),
        ("select * from vd", &["1"]),
        ("select b.id from b, o where b.t = o.n and b.id = o.id order by 1", &["1", "2", "4"]),
        ("select x.id, y.id from b y join (select id, n from o) x on x.n = y.t and x.id = y.id order by 1,2", &["1,1", "2,2", "4,4"]),
        ("select strpos(t collate rdb_ci, 'O') from b order by id", &["2", "0", "0", "0"]),
        ("select replace(t collate rdb_ci, 'O', '0') from b order by id", &["B0B", "Ann", "q", "zed"]),
        ("select id, count(*) over (partition by t collate rdb_ci) from b order by 1", &["1,1", "2,1", "3,1", "4,1"]),
        ("select string_agg(t, ',' order by t collate rdb_ci) from b", &["Ann,BOB,q,zed"]),
        ("!create table ct as select id, t collate rdb_ci as v from b", &[]),
        ("select id from ct where v = 'bob'", &["1"]),
        ("!drop view if exists vc, vd", &[]),
        ("select o.id, b.id from o, b where o.n = b.t order by 1,2", &["1,1", "2,2", "4,4"]),
        ("select o.id, b.id from o, (select id, t from b) b where o.n = b.t order by 1,2", &["1,1", "2,2", "4,4"]),
        ("select o.id, b.id from o join (select id, t from b) b on o.n = b.t order by 1,2", &["1,1", "2,2", "4,4"]),
        ("select * from (select o.id, b.id as oid from o join b on o.n = b.t) q order by 1,2", &["1,1", "2,2", "4,4"]),
        ("select o.id, b.id from o join b on o.id > 0 and o.n = b.t order by 1,2", &["1,1", "2,2", "4,4"]),
        ("select o.id, b.id from o left join (select id, t from b) b on b.id > 0 and lower(o.n) = b.t order by 1,2", &["1,1", "2,2", "3,NULL", "4,4"]),
        ("select lower(max(n||'')), lower(min(n||'')), count(distinct n||'') from w1", &["c,a,3"]),
        ("select lower(max(w1.n||'')), lower(min(w1.n||'')), count(distinct w1.n||'') from w1 join o on o.id >= w1.id", &["b,a,2"]),
        ("select lower(v) from (select n||'' as v from w1 order by 1) q", &["a", "a", "b", "b", "c", "NULL"]),
        ("select lower(v) from (select distinct n||'' as v from w1 order by 1) q", &["a", "b", "c", "NULL"]),
        ("select k, lower(max(n||'')) from w1 group by k order by 1", &["1,b", "2,c"]),
        ("select v from (select id, n||'' as v from w1) q where v = 'A' order by id", &["a", "A"]),
        ("select lower(v) from (select n||'' as v from w1 union select 'c' order by 1) q", &["a", "b", "c", "NULL"]),
        ("select k from w1 group by k having max(n||'') = 'b'", &["1"]),
        ("select k from w1 group by k having max(n) = 'B'", &["1"]),
        ("select v from (select upper(max(n)) as v from w1) q where v = 'c'", &["C"]),
        ("!create table w2 as select id, n||'' as v from w1", &[]),
        ("select count(*) from w2 where v = 'a'", &["2"]),
        ("!drop table w2", &[]),
        ("select id from w1 order by n||'', id", &["2", "4", "1", "3", "6", "5"]),
        ("select lower(n) from (select n from w1 union all select n from w1 where id < 0 order by n) q", &["a", "a", "b", "b", "c", "NULL"]),
        ("select id from w1 order by upper(n) desc nulls last, id", &["6", "1", "3", "2", "4", "5"]),
        ("select w1.id from w1 join o on o.id = 1 order by w1.n||'', w1.id", &["2", "4", "1", "3", "6", "5"]),
        ("select w1.id, w1.n||'' as z from w1 join o on o.id = 1 order by z, w1.id", &["2,a", "4,A", "1,B", "3,b", "6,C", "5,NULL"]),
        ("select id, rank() over (order by n) from w1 order by 1", &["1,3", "2,1", "3,3", "4,1", "5,6", "6,5"]),
        ("select k, string_agg(n, ',' order by n, id) from w1 group by k order by 1", &["1,a,B,b", "2,A,C"]),
        ("select k, string_agg(n, ',' order by n||'', id) from w1 group by k order by 1", &["1,a,B,b", "2,A,C"]),
        ("select max(w1.n||'') from w1 join o on o.id = 1", &["C"]),
        ("!create table wt (id int primary key, t text, r text)", &[]),
        ("!insert into wt values (1,'BOB',null),(2,'Ann',null),(3,'q',null),(4,'zed',null)", &[]),
        ("!update wt set r = o.n from o where wt.t = o.n", &[]),
        ("select * from wt order by id", &["1,BOB,Bob", "2,Ann,ann", "3,q,NULL", "4,zed,zed"]),
        ("!update wt set r = case when wt.t = o.n then 'same' else 'other' end from o where wt.id = o.id and o.id < 3", &[]),
        ("select * from wt order by id", &["1,BOB,same", "2,Ann,same", "3,q,NULL", "4,zed,zed"]),
        ("!merge into wt using o on wt.t = o.n when matched and o.n = 'BOB' then update set r = nullif(o.n, 'bob') when matched then update set r = 'm' when not matched then insert values (o.id + 10, o.n, 'new')", &[]),
        ("select * from wt order by id", &["1,BOB,NULL", "2,Ann,m", "3,q,NULL", "4,zed,m", "13,NULL,new"]),
        ("!delete from wt using o where wt.t = o.n and o.id > 1", &[]),
        ("select * from wt order by id", &["1,BOB,NULL", "3,q,NULL", "13,NULL,new"]),
    ])
    .await;
}

/// Upserts that return their rows, and those of a partitioned table: each row
/// in its place, as row by row.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_upsert_of_many_rows_returns_them_in_order() {
    agree(&[
        ("!create table up0 (id int, r text, v int, primary key (id))", &[]),
        ("!insert into up0 select g, 'a' || g, g from generate_series(1, 200) g", &[]),
        ("insert into up0 values (3, 'x', 1), (500, 'y', 2), (1, 'z', 3), (501, 'w', 4), (2, 'q', 5) on conflict (id) do update set v = up0.v + excluded.v, r = excluded.r returning id, r, v", &["3,x,4", "500,y,2", "1,z,4", "501,w,4", "2,q,7"]),
        ("insert into up0 as p values (4, 'x', 1), (5, 'y', 200), (502, 'n', 1), (6, 'z', 3), (7, 'q', 90) on conflict (id) do update set v = excluded.v where p.v < excluded.v returning p.id, p.v + 1 as next, r", &["5,201,a5", "502,2,n", "7,91,a7"]),
        ("insert into up0 (id, v) values (8, 1), (9, 2), (8, 3) on conflict (id) do update set v = excluded.v returning id", &["!21000"]),
        ("insert into up0 (id, v) values (8, 1), (9, 2), (10, 3) on conflict (id) do update set v = excluded.v returning *", &["8,a8,1", "9,a9,2", "10,a10,3"]),
        ("insert into up0 (id, v) values (8, 1), (9, 2), (10, 3) on conflict (id) do update set v = up0.v + 1 returning old.v, new.v, id", &["1,2,8", "2,3,9", "3,4,10"]),
        ("with w as (insert into up0 (id, r, v) select g, 'n' || g, 1 from generate_series(101, 300) g on conflict (id) do update set v = up0.v + excluded.v, r = excluded.r returning id, r, v) select count(*), sum(id), sum(v), min(r), max(r) from w", &["200,40100,15250,n101,n300"]),
        ("select count(*), sum(id), sum(v), min(r), max(r) from up0", &["303,46653,20576,a10,z"]),
        ("!create table up1 (id int, r text, v int, primary key (id)) partition by hash (id) partitions 8", &[]),
        ("!insert into up1 select g, 'a' || g, g from generate_series(1, 200) g", &[]),
        ("insert into up1 values (3, 'x', 1), (500, 'y', 2), (1, 'z', 3), (501, 'w', 4), (2, 'q', 5) on conflict (id) do update set v = up1.v + excluded.v, r = excluded.r returning id, r, v", &["3,x,4", "500,y,2", "1,z,4", "501,w,4", "2,q,7"]),
        ("insert into up1 as p values (4, 'x', 1), (5, 'y', 200), (502, 'n', 1), (6, 'z', 3), (7, 'q', 90) on conflict (id) do update set v = excluded.v where p.v < excluded.v returning p.id, p.v + 1 as next, r", &["5,201,a5", "502,2,n", "7,91,a7"]),
        ("insert into up1 (id, v) values (8, 1), (9, 2), (8, 3) on conflict (id) do update set v = excluded.v returning id", &["!21000"]),
        ("insert into up1 (id, v) values (8, 1), (9, 2), (10, 3) on conflict (id) do update set v = excluded.v returning *", &["8,a8,1", "9,a9,2", "10,a10,3"]),
        ("insert into up1 (id, v) values (8, 1), (9, 2), (10, 3) on conflict (id) do update set v = up1.v + 1 returning old.v, new.v, id", &["1,2,8", "2,3,9", "3,4,10"]),
        ("with w as (insert into up1 (id, r, v) select g, 'n' || g, 1 from generate_series(101, 300) g on conflict (id) do update set v = up1.v + excluded.v, r = excluded.r returning id, r, v) select count(*), sum(id), sum(v), min(r), max(r) from w", &["200,40100,15250,n101,n300"]),
        ("select count(*), sum(id), sum(v), min(r), max(r) from up1", &["303,46653,20576,a10,z"]),
    ])
    .await;
}

/// The same of a table kept by columns.
#[cfg(feature = "columnar")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_upsert_of_many_rows_of_a_columnar_table() {
    agree(&[
        ("!create table up2 (id int, r text, v int, primary key (id)) using columnar", &[]),
        ("!insert into up2 select g, 'a' || g, g from generate_series(1, 200) g", &[]),
        ("insert into up2 values (3, 'x', 1), (500, 'y', 2), (1, 'z', 3), (501, 'w', 4), (2, 'q', 5) on conflict (id) do update set v = up2.v + excluded.v, r = excluded.r returning id, r, v", &["3,x,4", "500,y,2", "1,z,4", "501,w,4", "2,q,7"]),
        ("insert into up2 as p values (4, 'x', 1), (5, 'y', 200), (502, 'n', 1), (6, 'z', 3), (7, 'q', 90) on conflict (id) do update set v = excluded.v where p.v < excluded.v returning p.id, p.v + 1 as next, r", &["5,201,a5", "502,2,n", "7,91,a7"]),
        ("insert into up2 (id, v) values (8, 1), (9, 2), (8, 3) on conflict (id) do update set v = excluded.v returning id", &["!21000"]),
        ("insert into up2 (id, v) values (8, 1), (9, 2), (10, 3) on conflict (id) do update set v = excluded.v returning *", &["8,a8,1", "9,a9,2", "10,a10,3"]),
        ("insert into up2 (id, v) values (8, 1), (9, 2), (10, 3) on conflict (id) do update set v = up2.v + 1 returning old.v, new.v, id", &["1,2,8", "2,3,9", "3,4,10"]),
        ("with w as (insert into up2 (id, r, v) select g, 'n' || g, 1 from generate_series(101, 300) g on conflict (id) do update set v = up2.v + excluded.v, r = excluded.r returning id, r, v) select count(*), sum(id), sum(v), min(r), max(r) from w", &["200,40100,15250,n101,n300"]),
        ("select count(*), sum(id), sum(v), min(r), max(r) from up2", &["303,46653,20576,a10,z"]),
        ("!create table up3 (id int, r text, v int, primary key (id)) using column_only", &[]),
        ("!insert into up3 select g, 'a' || g, g from generate_series(1, 200) g", &[]),
        ("insert into up3 values (3, 'x', 1), (500, 'y', 2), (1, 'z', 3), (501, 'w', 4), (2, 'q', 5) on conflict (id) do update set v = up3.v + excluded.v, r = excluded.r returning id, r, v", &["3,x,4", "500,y,2", "1,z,4", "501,w,4", "2,q,7"]),
        ("insert into up3 as p values (4, 'x', 1), (5, 'y', 200), (502, 'n', 1), (6, 'z', 3), (7, 'q', 90) on conflict (id) do update set v = excluded.v where p.v < excluded.v returning p.id, p.v + 1 as next, r", &["5,201,a5", "502,2,n", "7,91,a7"]),
        ("insert into up3 (id, v) values (8, 1), (9, 2), (8, 3) on conflict (id) do update set v = excluded.v returning id", &["!21000"]),
        ("insert into up3 (id, v) values (8, 1), (9, 2), (10, 3) on conflict (id) do update set v = excluded.v returning *", &["8,a8,1", "9,a9,2", "10,a10,3"]),
        ("insert into up3 (id, v) values (8, 1), (9, 2), (10, 3) on conflict (id) do update set v = up3.v + 1 returning old.v, new.v, id", &["1,2,8", "2,3,9", "3,4,10"]),
        ("with w as (insert into up3 (id, r, v) select g, 'n' || g, 1 from generate_series(101, 300) g on conflict (id) do update set v = up3.v + excluded.v, r = excluded.r returning id, r, v) select count(*), sum(id), sum(v), min(r), max(r) from w", &["200,40100,15250,n101,n300"]),
        ("select count(*), sum(id), sum(v), min(r), max(r) from up3", &["303,46653,20576,a10,z"]),
    ])
    .await;
}

/// A function that writes is run for the rows there are, and for none in a
/// branch, a condition or a `LIMIT 0` that gives none.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_function_is_not_run_for_no_row() {
    agree(&[
        ("!create table fl (id serial, v int)", &[]),
        ("!create table ft (id int primary key, a int)", &[]),
        ("!insert into ft values (1,1),(2,2)", &[]),
        ("!create function fw(x int) returns int language plpgsql as $$ begin insert into fl(v) values (x); return x; end $$", &[]),
        ("select fw(5) from ft where id = 9 union all select 3", &["3"]),
        ("select string_agg(v::text, ' ' order by id) from fl", &["NULL"]),
        ("select fw(6) from ft where id = 1 and a = 7 union all select 3", &["3"]),
        ("select string_agg(v::text, ' ' order by id) from fl", &["NULL"]),
        ("select fw(7) from ft where id = 1 limit 0", &[]),
        ("select fw(8) from ft where id = 1 offset 1", &[]),
        ("select fw(9) where false", &[]),
        ("select fw(10) where false union all select 1", &["1"]),
        ("select fw(11) from ft where false", &[]),
        ("select fw(12) from ft where id = 9", &[]),
        ("select fw(13) from ft where id = 1 union all select 3 limit 1", &["13"]),
        ("select fw(14) from ft where a = 7 union all select fw(15) from ft where id = 2", &["15"]),
        ("select 1 union all select fw(17) from ft where id = 9", &["1"]),
        ("select string_agg(v::text, ' ' order by id) from fl", &["8 13 15"]),
        ("select fw(18) from ft order by id limit 1", &["18"]),
        ("select fw(19) limit 0", &[]),
        ("select string_agg(v::text, ' ' order by id) from fl", &["8 13 15 18"]),
        ("with q as (select id from ft where id > 5) select fw(20) from q union all select 4", &["4"]),
        ("select fw(21), a from ft where a = 7 group by a", &[]),
        ("select count(*), fw(22) from ft where id = 9", &["0,22"]),
        ("!insert into ft select 7, fw(23) from ft where a = 9 returning fw(24)", &[]),
        ("insert into ft select 7, 1 from ft where a = 9 returning fw(24)", &[]),
        ("!create table fe (id int, a int)", &[]),
        ("insert into ft select 7, fw(24) from fe on conflict (id) do update set a = 5 where ft.a = 1 returning id", &[]),
        ("select fw(25) from ft where id = 1 union all select 3 order by 1", &["3", "25"]),
        ("(select fw(26) from ft where a = 9) union all (select fw(27) from ft where id = 2)", &["27"]),
        ("select string_agg(v::text, ' ' order by id) from fl", &["8 13 15 18 22 25 27"]),
        ("select corr(id, a), fw(28) from ft where id = 9", &["NULL,28"]),
        ("select string_agg(v::text, ' ' order by id) from fl", &["8 13 15 18 22 25 27 28"]),
        // Refused here, where PostgreSQL runs it for each row: those sorted
        // by it, and those of every part of a set operation.
        ("select fw(29) as x from ft order by x limit 1", &["!0A000"]),
        ("select fw(30) from ft order by 1 limit 1", &["!0A000"]),
        ("insert into ft select g, g from generate_series(20, 22) g union all select id, a from ft where id = 9 returning fw(31)", &["!0A000"]),
        ("select string_agg(v::text, ' ' order by id) from fl", &["8 13 15 18 22 25 27 28"]),
        ("select count(*) from ft", &["2"]),
    ])
    .await;
}

/// Declares a cursor over each query, reads `before` rows, and has the code
/// of the error the next row gives, or none where the rows end there.
async fn fetched(db: &Arc<Database>, s: &mut Session, cases: &[(&str, &[&str], &str)]) {
    let mut wrong = Vec::new();
    for (query, before, then) in cases {
        ok(db, s, "BEGIN").await;
        ok(db, s, &format!("DECLARE c CURSOR FOR {query}")).await;
        let mut given = Vec::new();
        while given.len() < before.len() {
            let row = answer(db, s, "FETCH 1 FROM c").await;
            let last = row.is_empty() || row[0].starts_with('!');
            given.extend(row);
            if last {
                break;
            }
        }
        let next = answer(db, s, "FETCH 1 FROM c").await.concat();
        ok(db, s, "ROLLBACK").await;
        if given != *before || next != *then {
            wrong.push(format!("{query}\n  PostgreSQL {before:?} then {then:?}\n  here       {given:?} then {next:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A `WITH` item or a derived table that fails at a late row fails the
/// statement at that row, where its rows are the statement's one by one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_with_item_that_fails_late_gives_the_rows_before() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE wt (id INT PRIMARY KEY, v INT NOT NULL, s TEXT)").await;
    ok(&db, &mut s, "INSERT INTO wt VALUES (1, 1, '1'), (2, 2, '2'), (3, 5, '3'), (4, 0, 'x'), (5, 3, '5')").await;
    fetched(
        &db,
        &mut s,
        &[
            ("WITH l AS (SELECT id, 10 / v AS q FROM wt) SELECT * FROM l", &["1,10", "2,5", "3,2"], "!22012"),
            ("WITH l AS MATERIALIZED (SELECT id, 10 / v AS q FROM wt) SELECT * FROM l", &["1,10", "2,5", "3,2"], "!22012"),
            ("WITH l AS (SELECT id, 10 / v AS q FROM wt) SELECT id, q FROM l WHERE q > 2", &["1,10", "2,5"], "!22012"),
            ("WITH l AS (SELECT id, 10 / v AS q FROM wt) SELECT id, q FROM l WHERE id <> 4", &["1,10", "2,5", "3,2", "5,3"], ""),
            ("WITH l AS (SELECT id, s::int AS q FROM wt) SELECT * FROM l", &["1,1", "2,2", "3,3"], "!22P02"),
            (
                "WITH l AS (SELECT id, 10 / v AS q FROM wt), m AS (SELECT id, q + 1 AS r FROM l) SELECT * FROM m",
                &["1,11", "2,6", "3,3"],
                "!22012",
            ),
            ("SELECT * FROM (SELECT id, 10 / v AS q FROM wt) l", &["1,10", "2,5", "3,2"], "!22012"),
            // The statement's own error comes first where its row does.
            ("WITH l AS (SELECT id, 10 / v AS q FROM wt) SELECT 4 / (id - 2) FROM l", &["-4"], "!22012"),
            // Not where all of its rows are needed for the first.
            ("WITH l AS (SELECT id, 10 / v AS q FROM wt) SELECT sum(q) FROM l", &[], "!22012"),
            ("WITH l AS (SELECT id, 10 / v AS q FROM wt) SELECT corr(id, q) FROM l", &[], "!22012"),
            ("WITH l AS (SELECT id, 10 / v AS q FROM wt) SELECT q FROM l ORDER BY q", &[], "!22012"),
        ],
    )
    .await;
    // Nor does another statement take them for all.
    let whole = answer(&db, &mut s, "SELECT count(*) FROM (SELECT id, 10 / v AS q FROM wt WHERE 10 / v > 0) l").await;
    assert_eq!(whole, ["!22012"]);
}

/// A cursor over a large join or a union of joins keeps the rows as they are
/// made: all of them, in their order, without its block's later writes, and
/// past the block when declared so.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_large_joins_rows_go_on_as_they_are_made() {
    use std::sync::atomic::Ordering;

    use crate::core::row::row_stream;

    let db = db().await;
    let mut s = session(&db);
    row_stream::set_threshold(1);
    ok(&db, &mut s, "CREATE TABLE ja (id INT PRIMARY KEY, pad TEXT NOT NULL)").await;
    ok(&db, &mut s, "CREATE TABLE jb (id INT PRIMARY KEY, w INT NOT NULL)").await;
    ok(&db, &mut s, "INSERT INTO ja SELECT g, repeat('x', 100) FROM generate_series(1, 20000) g").await;
    ok(&db, &mut s, "INSERT INTO jb SELECT g, 20001 - g FROM generate_series(1, 20000) g").await;
    let before = row_stream::STREAMED.load(Ordering::Relaxed);
    for (query, rows, ends) in [
        ("SELECT ja.id, w, pad FROM ja JOIN jb ON ja.id = jb.id", 20_000, None),
        ("SELECT ja.id, w, pad FROM ja JOIN jb ON ja.id = jb.id ORDER BY w", 20_000, Some("1,20000")),
        ("SELECT ja.id, w, pad FROM ja JOIN jb ON ja.id = jb.id ORDER BY w OFFSET 5", 19_995, Some("1,20000")),
        (
            "SELECT ja.id, w, pad FROM ja JOIN jb ON ja.id = jb.id UNION ALL SELECT ja.id, 0, pad FROM ja JOIN jb ON ja.id = jb.id",
            40_000,
            None,
        ),
    ] {
        for hold in ["", "WITH HOLD "] {
            ok(&db, &mut s, "BEGIN").await;
            ok(&db, &mut s, &format!("DECLARE c CURSOR {hold}FOR {query}")).await;
            ok(&db, &mut s, "INSERT INTO ja VALUES (0, 'new')").await;
            ok(&db, &mut s, "INSERT INTO jb VALUES (0, 0)").await;
            ok(&db, &mut s, "DELETE FROM jb WHERE id > 10000").await;
            if !hold.is_empty() {
                ok(&db, &mut s, "DELETE FROM jb WHERE id = 0").await;
                ok(&db, &mut s, "DELETE FROM ja WHERE id = 0").await;
                ok(&db, &mut s, "INSERT INTO jb SELECT g, 20001 - g FROM generate_series(10001, 20000) g").await;
                ok(&db, &mut s, "COMMIT").await;
            }
            ok(&db, &mut s, &format!("MOVE {} FROM c", rows - 1)).await;
            let last = answer(&db, &mut s, "FETCH ALL FROM c").await;
            assert_eq!(last.len(), 1, "{hold}{query}");
            if let Some(ends) = ends {
                assert_eq!(last[0], format!("{},{}", ends, "x".repeat(100)), "{hold}{query}");
            }
            ok(&db, &mut s, if hold.is_empty() { "ROLLBACK" } else { "CLOSE c" }).await;
        }
    }
    assert!(row_stream::STREAMED.load(Ordering::Relaxed) >= before + 8, "the rows were not handed on");
}
