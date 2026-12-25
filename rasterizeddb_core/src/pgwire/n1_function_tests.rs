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
