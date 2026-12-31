//! Functions and rows in writes: what a function called in a write sees of
//! the rows written before its own, what it writes itself, and rows without a
//! key that are alike. The expected answers are PostgreSQL 18's.

use super::feature_round_tests::{db_for, q};
use super::owner_tests::session;

/// Runs each statement and compares its rows, their cells with commas
/// between, or the code after `!` it fails with.
async fn answers(steps: &[(&str, &[&str])]) {
    let all = steps.iter().map(|(sql, _)| *sql).collect::<Vec<_>>().join(";");
    let db = db_for(&all).await;
    let mut s = session(&db);
    for (sql, expected) in steps {
        let got: Vec<String> = match q(&db, &mut s, sql).await {
            Ok(rows) => rows
                .iter()
                .map(|r| r.iter().map(|c| c.clone().unwrap_or_else(|| "NULL".into())).collect::<Vec<_>>().join(","))
                .collect(),
            Err(e) => match e.split('\0').find_map(|field| field.strip_prefix('C')) {
                Some(code) if expected.iter().any(|e| e.starts_with('!')) => vec![format!("!{code}")],
                _ => panic!("{sql}: {e}"),
            },
        };
        assert_eq!(got, *expected, "{sql}");
    }
}

/// Each arm of a `UNION ALL` that gives an `INSERT` its rows is read when its
/// turn comes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn union_all_arms_see_the_rows_written_before() {
    answers(&[
        ("create table t (id int primary key, n bigint)", &[]),
        ("create function f() returns bigint language sql as 'select count(*) from t'", &[]),
        ("create function g() returns bigint language plpgsql as $$ declare x bigint; begin select count(*) into x from t; return x; end $$", &[]),
        ("insert into t values (1,0),(2,0),(3,0)", &[]),
        ("insert into t select 21, f() union all select 22, f()", &[]),
        ("select id, n from t where id > 20 order by id", &["21,3", "22,4"]),
        ("insert into t select 31, g() union all select 32, g() union all select 33, 7", &[]),
        ("select id, n from t where id > 30 order by id", &["31,5", "32,6", "33,7"]),
        ("insert into t select 41, f() union all select 41 + 1, g() returning id, n", &["41,8", "42,9"]),
        ("insert into t select a, f() from generate_series(51, 52) a union all (select a, g() from generate_series(61, 62) a order by a desc) returning id, n", &["51,10", "52,11", "62,12", "61,13"]),
        ("insert into t (id, n) (select 71, f() union all select 72, f()) returning id, n", &["71,14", "72,15"]),
        ("insert into t select 91, f() union all select 91.6, g() + 100 returning id, n", &["91,16", "92,117"]),
        ("insert into t select 101, f() union all select 'x', 1", &["!22P02"]),
        ("insert into t select 101, f() union all select 102", &["!42601"]),
        ("select count(*) from t where id > 100", &["0"]),
    ])
    .await;
}

/// The same through the parent of partitions.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn union_all_arms_into_a_partitioned_table() {
    answers(&[
        ("create table p (id int primary key, n bigint) partition by range (id)", &[]),
        ("create table p1 partition of p for values from (0) to (10)", &[]),
        ("create table p2 partition of p for values from (10) to (20)", &[]),
        ("create function f() returns bigint language sql as 'select count(*) from p'", &[]),
        ("create function g() returns bigint language plpgsql as $$ begin return (select count(*) from p where id > 0); end $$", &[]),
        ("insert into p select 1, f() union all select 11, f() union all select 2, g()", &[]),
        ("select id, n from p order by id", &["1,0", "2,2", "11,1"]),
        ("insert into p select 12, g() union all select a, f() from generate_series(3, 4) a returning id, n", &["12,3", "3,4", "4,5"]),
    ])
    .await;
}

/// A query's fraction goes into a column of whole numbers as an assignment
/// does.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fraction_beside_a_function_is_rounded() {
    answers(&[
        ("create table t (id int, n bigint)", &[]),
        ("create table s (d numeric, r float8)", &[]),
        ("insert into s values (2.5, 1.7)", &[]),
        ("create function f() returns bigint language sql as 'select count(*) from t'", &[]),
        ("insert into t select d, f() from s", &[]),
        ("insert into t select r, f() + 1 from s", &[]),
        ("select id, n from t order by id", &["2,2", "3,0"]),
    ])
    .await;
}

/// Rows of a table without a key that are equal each take a value of a
/// sequence, whatever the write returns.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rows_alike_are_given_values_of_their_own() {
    answers(&[
        ("create sequence sq", &[]),
        ("create table k (a int, v bigint)", &[]),
        ("insert into k values (1, 0), (1, 0), (2, 0)", &[]),
        ("create function w(x bigint) returns bigint language plpgsql as $$ begin perform nextval('sq'); return currval('sq'); end $$", &[]),
        ("update k set v = w(v) returning a, v", &["1,1", "1,2", "2,3"]),
        ("update k set v = 0", &[]),
        ("update k set v = (select nextval('sq') + k.a), a = a + 1 returning a, v, old.v", &["2,5,0", "2,6,0", "3,8,0"]),
        ("select a, v from k order by 1, 2", &["2,5", "2,6", "3,8"]),
    ])
    .await;
}

/// The same in a table that is kept by column alone.
#[cfg(feature = "columnar")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rows_alike_of_a_column_only_table() {
    answers(&[
        ("create sequence sq", &[]),
        ("create table k (a int, v bigint) using column_only", &[]),
        ("insert into k values (1, 0), (1, 0), (2, 0), (2, 0), (2, 0)", &[]),
        ("create function s() returns bigint language sql as 'select sum(v) from k'", &[]),
        ("create function w(x bigint) returns bigint language plpgsql as $$ begin perform nextval('sq'); return currval('sq'); end $$", &[]),
        ("update k set v = w(v) returning a, v", &["1,1", "1,2", "2,3", "2,4", "2,5"]),
        ("update k set v = 0", &[]),
        ("update k set v = s() + 1 where a = 1 returning a, v", &["1,1", "1,2"]),
        ("update k set v = 0", &[]),
        ("update k set v = (select nextval('sq') + k.a), a = a + 1 where a = 2 returning a, v, old.v", &["3,8,0", "3,9,0", "3,10,0"]),
        ("select a, v from k order by 1, 2", &["1,0", "1,0", "3,8", "3,9", "3,10"]),
        ("delete from k where (select nextval('sq') + k.a) % 2 = 0", &[]),
        ("select a, v from k order by 1, 2", &["1,0", "3,9"]),
    ])
    .await;
}

/// A function in the condition of a write is asked of each row at its turn.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_condition_reads_the_rows_written_before() {
    answers(&[
        ("create table t (id int primary key, n bigint)", &[]),
        ("create function f() returns bigint language sql as 'select count(*) from t'", &[]),
        ("create function g() returns bigint language plpgsql as $$ declare x bigint; begin select count(*) into x from t; return x; end $$", &[]),
        ("insert into t select a, 0 from generate_series(1, 5) a", &[]),
        ("delete from t where f() > 3 returning id", &["1", "2"]),
        ("truncate t", &[]),
        ("insert into t select a, 0 from generate_series(1, 5) a", &[]),
        ("delete from t where g() > 2 returning id", &["1", "2", "3"]),
        ("truncate t", &[]),
        ("insert into t select a, 0 from generate_series(1, 6) a", &[]),
        ("delete from t where id > 1 and g() > 4 returning id", &["2", "3"]),
        ("create table u (id int primary key, n bigint)", &[]),
        ("create sequence sq", &[]),
        ("create function f2() returns bigint language sql as 'select sum(n) from u'", &[]),
        ("create function g2() returns bigint language plpgsql as $$ declare x bigint; begin select sum(n) into x from u; return x; end $$", &[]),
        ("insert into u values (1, 1), (2, 1), (3, 1), (4, 1)", &[]),
        ("update u set n = n + 1 where f2() < 6 returning id, n", &["1,2", "2,2"]),
        ("truncate u", &[]),
        ("insert into u values (1, 1), (2, 1), (3, 1), (4, 1)", &[]),
        ("update u set n = n + nextval('sq') where g2() < 7 and id < 4 returning id, n", &["1,2", "2,3"]),
        ("select nextval('sq')", &["3"]),
        ("truncate u", &[]),
        ("insert into u values (1, 1), (2, 1), (3, 1), (4, 1)", &[]),
        ("update u set n = f2() where g2() < 8 returning id, n", &["1,4", "2,7"]),
        ("update u set n = 100 / (n - n) where f2() < 0", &[]),
    ])
    .await;
}

/// The same of rows that are alike.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_condition_over_rows_without_a_key() {
    answers(&[
        ("create table k (a int, v bigint)", &[]),
        ("insert into k values (1, 1), (1, 1), (1, 1), (2, 5)", &[]),
        ("create function s() returns bigint language sql as 'select sum(v) from k'", &[]),
        ("create function s2() returns bigint language plpgsql as $$ begin return (select sum(v) from k); end $$", &[]),
        ("update k set v = v + 1 where s() < 10", &[]),
        ("select a, v from k order by 1, 2", &["1,1", "1,2", "1,2", "2,5"]),
        ("truncate k", &[]),
        ("insert into k values (1, 2), (1, 2), (1, 2), (1, 2)", &[]),
        ("delete from k where s2() > 5", &[]),
        ("select a, v from k order by 1, 2", &["1,2", "1,2"]),
    ])
    .await;
}

/// What a joined write sets, asks and returns by a function is of the rows
/// written before each.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_function_in_a_joined_write() {
    answers(&[
        ("create table t (id int primary key, n bigint)", &[]),
        ("create table s (id int primary key, c int)", &[]),
        ("create function f() returns bigint language sql as 'select sum(n) from t'", &[]),
        ("create function g() returns bigint language plpgsql as $$ declare x bigint; begin select sum(n) into x from t; return x; end $$", &[]),
        ("insert into t values (1, 1), (2, 1), (3, 1), (4, 1)", &[]),
        ("insert into s values (1, 1), (2, 1), (3, 1)", &[]),
        ("update t set n = f() + s.c from s where s.id = t.id", &[]),
        ("select id, n from t order by id", &["1,5", "2,9", "3,17", "4,1"]),
        ("truncate t", &[]),
        ("insert into t values (1, 1), (2, 1), (3, 1), (4, 1)", &[]),
        ("update t set n = g() + s.c from s where s.id = t.id returning t.id, t.n, s.c, g()", &["1,5,1,8", "2,9,1,16", "3,17,1,32"]),
        ("truncate t", &[]),
        ("insert into t values (1, 1), (2, 1), (3, 1), (4, 1)", &[]),
        ("update t set n = t.n + 1 from s where s.id = t.id and f() < 6", &[]),
        ("select id, n from t order by id", &["1,2", "2,2", "3,1", "4,1"]),
        ("truncate t", &[]),
        ("insert into t values (1, 1), (2, 1), (3, 1), (4, 1)", &[]),
        ("update t set n = t.n + c from s where s.id = t.id and g() < 5", &[]),
        ("select id, n from t order by id", &["1,2", "2,1", "3,1", "4,1"]),
        ("truncate t", &[]),
        ("insert into t values (1, 1), (2, 1), (3, 1), (4, 1)", &[]),
        ("delete from t using s where s.id = t.id and f() > 3", &[]),
        ("select id, n from t order by id", &["2,1", "3,1", "4,1"]),
        ("truncate t", &[]),
        ("insert into t values (1, 1), (2, 1), (3, 1), (4, 1)", &[]),
        ("delete from t using s where s.id = t.id and g() > 2", &[]),
        ("select id, n from t order by id", &["3,1", "4,1"]),
    ])
    .await;
}

/// A function in the condition of a write of a partitioned table, and in a
/// joined one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_condition_of_a_write_through_a_parent() {
    answers(&[
        ("create table p (id int primary key, n bigint) partition by range (id)", &[]),
        ("create table p1 partition of p for values from (0) to (10)", &[]),
        ("create table p2 partition of p for values from (10) to (20)", &[]),
        ("create table s (id int primary key, c int)", &[]),
        ("create function f() returns bigint language sql as 'select sum(n) from p'", &[]),
        ("create function g() returns bigint language plpgsql as $$ declare x bigint; begin select sum(n) into x from p; return x; end $$", &[]),
        ("insert into p values (1, 1), (2, 1), (11, 1), (12, 1)", &[]),
        ("insert into s values (1, 1), (2, 1), (11, 1)", &[]),
        ("update p set n = n + 1 where f() < 7", &[]),
        ("select id, n from p order by id", &["1,2", "2,2", "11,2", "12,1"]),
        ("truncate p", &[]),
        ("insert into p values (1, 1), (2, 1), (11, 1), (12, 1)", &[]),
        ("update p set n = p.n + 1 where g() < 6 and p.id > 1", &[]),
        ("select id, n from p order by id", &["1,1", "2,2", "11,2", "12,1"]),
        ("truncate p", &[]),
        ("insert into p values (1, 1), (2, 1), (11, 1), (12, 1)", &[]),
        ("delete from p where f() > 1", &[]),
        ("select id, n from p order by id", &["12,1"]),
        ("truncate p", &[]),
        ("insert into p values (1, 1), (2, 1), (11, 1), (12, 1)", &[]),
        ("delete from p where g() > 2", &[]),
        ("select id, n from p order by id", &["11,1", "12,1"]),
        ("truncate p", &[]),
        ("insert into p values (1, 1), (2, 1), (11, 1), (12, 1)", &[]),
        ("update p set n = f() + s.c from s where s.id = p.id", &[]),
        ("select id, n from p order by id", &["1,5", "2,9", "11,17", "12,1"]),
        ("truncate p", &[]),
        ("insert into p values (1, 1), (2, 1), (11, 1), (12, 1)", &[]),
        ("update p set n = g() + s.c from s where s.id = p.id and g() < 9", &[]),
        ("select id, n from p order by id", &["1,5", "2,9", "11,1", "12,1"]),
    ])
    .await;
}

/// What an `ON CONFLICT … DO UPDATE` sets, and asks, by a function is of the
/// rows written before each; one that writes is run once for each.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_function_in_what_a_conflict_sets() {
    answers(&[
        ("create table t (id int primary key, n bigint)", &[]),
        ("create table l (id serial primary key, x bigint)", &[]),
        ("create function f() returns bigint language sql as 'select sum(n) from t'", &[]),
        ("create function g() returns bigint language plpgsql as $$ declare x bigint; begin select sum(n) into x from t; return x; end $$", &[]),
        ("create function w(x bigint) returns bigint language plpgsql as $$ begin insert into l(x) values (x); return x; end $$", &[]),
        ("insert into t values (1, 1), (2, 1), (3, 1)", &[]),
        ("insert into t values (1, 5), (2, 5), (7, 5) on conflict (id) do update set n = f() + excluded.n returning id, n", &["1,8", "2,15", "7,5"]),
        ("truncate t", &[]),
        ("insert into t values (1, 1), (2, 1), (3, 1)", &[]),
        ("insert into t as x values (1, 5), (2, 5), (7, 5) on conflict (id) do update set n = g() + excluded.n + x.n", &[]),
        ("select id, n from t order by id", &["1,9", "2,17", "3,1", "7,5"]),
        ("insert into t values (1, 100), (9, 9), (2, 3) on conflict (id) do update set n = w(excluded.n)", &[]),
        ("select id, n from t order by id", &["1,100", "2,3", "3,1", "7,5", "9,9"]),
        ("select x from l order by id", &["100", "3"]),
        ("truncate l", &[]),
        ("insert into t values (1, 100), (9, 10) on conflict (id) do update set n = 5 where t.id > 0 and w(excluded.n + t.n) > 50", &[]),
        ("select id, n from t order by id", &["1,5", "2,3", "3,1", "7,5", "9,9"]),
        ("select x from l order by id", &["200", "19"]),
        ("truncate t", &[]),
        ("insert into t values (1, 1), (2, 1), (3, 1)", &[]),
        ("insert into t select a, a from generate_series(1, 4) a on conflict (id) do update set n = t.n + 1 where g() < 5 returning id, n", &["1,2", "2,2", "4,4"]),
        ("insert into t values (1, 1), (1, 2) on conflict (id) do update set n = w(excluded.n)", &["!21000"]),
        ("insert into t values (1, 0) on conflict (id) do update set n = w(excluded.n) / excluded.n", &["!22012"]),
        ("select count(*) from t", &["4"]),
    ])
    .await;
}

/// The same through the parent of partitions.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_function_in_a_conflict_through_a_parent() {
    answers(&[
        ("create table p (id int primary key, n bigint) partition by range (id)", &[]),
        ("create table p1 partition of p for values from (0) to (10)", &[]),
        ("create table p2 partition of p for values from (10) to (20)", &[]),
        ("create table l (id serial primary key, x bigint)", &[]),
        ("create function g() returns bigint language plpgsql as $$ declare x bigint; begin select sum(n) into x from p; return x; end $$", &[]),
        ("create function w(x bigint) returns bigint language plpgsql as $$ begin insert into l(x) values (x); return x; end $$", &[]),
        ("insert into p values (1, 1), (2, 1), (11, 1)", &[]),
        ("insert into p values (11, 5), (1, 5), (12, 5), (2, 6) on conflict (id) do update set n = g() + excluded.n + p.n", &[]),
        ("select id, n from p order by id", &["1,17", "2,39", "11,9", "12,5"]),
        ("insert into p values (12, 50), (1, 60), (3, 70) on conflict (id) do update set n = w(excluded.n)", &[]),
        ("select id, n from p order by id", &["1,60", "2,39", "3,70", "11,9", "12,50"]),
        ("insert into p select a, a from generate_series(1, 2) a on conflict (id) do update set n = 0 where w(p.n) > 60", &[]),
        ("select id, n from p order by id", &["1,60", "2,39", "3,70", "11,9", "12,50"]),
        ("select x from l order by id", &["50", "60", "60", "39"]),
    ])
    .await;
}

/// A `MERGE` gives each of several equal rows of a table without a key the
/// value worked out for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_merge_gives_rows_alike_values_of_their_own() {
    answers(&[
        ("create sequence sq", &[]),
        ("create table k (a int, v bigint)", &[]),
        ("create table src (a int, c int)", &[]),
        ("insert into k values (1, 0), (1, 0), (2, 0)", &[]),
        ("insert into src values (1, 7), (2, 8)", &[]),
        ("merge into k using src on k.a = src.a when matched then update set v = nextval('sq') returning k.a, k.v, src.c, old.v", &["1,1,7,0", "1,2,7,0", "2,3,8,0"]),
        ("select a, v from k order by 1, 2", &["1,1", "1,2", "2,3"]),
        ("update k set v = 0", &[]),
        ("merge into k using src on k.a = src.a when matched and src.c = 7 then update set v = nextval('sq'), a = 3 when matched then delete", &[]),
        ("select a, v from k order by 1, 2", &["3,4", "3,5"]),
        ("insert into k values (5, 0), (5, 0), (6, 0), (6, 0)", &[]),
        ("merge into k using src on k.a = src.a when not matched by source and k.a = 5 then update set v = nextval('sq') - 5, a = 6 when not matched by source and k.a = 6 then update set v = 9", &[]),
        ("select a, v from k order by 1, 2", &["3,4", "3,5", "6,1", "6,2", "6,9", "6,9"]),
    ])
    .await;
}

/// The same in a table that is kept by column alone.
#[cfg(feature = "columnar")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_merge_gives_rows_alike_of_a_column_only_table_values() {
    answers(&[
        ("create sequence sq", &[]),
        ("create table k (a int, v bigint) using column_only", &[]),
        ("create table src (a int, c int)", &[]),
        ("insert into k values (1, 0), (1, 0), (2, 0)", &[]),
        ("insert into src values (1, 7), (2, 8)", &[]),
        ("merge into k using src on k.a = src.a when matched then update set v = nextval('sq') returning k.a, k.v, src.c, old.v", &["1,1,7,0", "1,2,7,0", "2,3,8,0"]),
        ("select a, v from k order by 1, 2", &["1,1", "1,2", "2,3"]),
        ("update k set v = 0", &[]),
        ("merge into k using src on k.a = src.a when matched and src.c = 7 then update set v = nextval('sq'), a = 3 when matched then delete", &[]),
        ("select a, v from k order by 1, 2", &["3,4", "3,5"]),
        ("insert into k values (5, 0), (5, 0), (6, 0), (6, 0)", &[]),
        ("merge into k using src on k.a = src.a when not matched by source and k.a = 5 then update set v = nextval('sq') - 5, a = 6 when not matched by source and k.a = 6 then update set v = 9", &[]),
        ("select a, v from k order by 1, 2", &["3,4", "3,5", "6,1", "6,2", "6,9", "6,9"]),
    ])
    .await;
}

/// A `MERGE` writes several rows of a table whose key is a `character(n)`,
/// alone or beside another column: the blanks of a key do not count.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_merge_finds_rows_by_a_character_key() {
    answers(&[
        ("create table t (k char(4) primary key, v text, c char(3))", &[]),
        ("create table s (k text, v text, c char(3), del bool)", &[]),
        ("insert into t select 'k' || g, 'old', 'x' from generate_series(1, 9) g", &[]),
        ("insert into s values ('k1','a','p',false),('k2','b','q',false),('k3','c',null,false),('k5 ','d','r',true),('k6','e','r',true),('k7','f','r',true),('n1','g','s',false),('n2','h','t',false)", &[]),
        ("merge into t using s on t.k = s.k::char(4) when matched and s.del then delete when matched then update set v = s.v || t.v, c = s.c when not matched then insert values (s.k, s.v, s.c)", &[]),
        ("select k, v, c, length(k) from t order by k", &["k1  ,aold,p  ,2", "k2  ,bold,q  ,2", "k3  ,cold,NULL,2", "k4  ,old,x  ,2", "k8  ,old,x  ,2", "k9  ,old,x  ,2", "n1  ,g,s  ,2", "n2  ,h,t  ,2"]),
        ("merge into t using s on t.k = s.k::char(4) when matched then update set v = 'same'", &[]),
        ("select k, v from t order by k", &["k1  ,same", "k2  ,same", "k3  ,same", "k4  ,old", "k8  ,old", "k9  ,old", "n1  ,same", "n2  ,same"]),
    ])
    .await;
}

/// The same where the `character(n)` is one of two columns of the key.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_merge_finds_rows_by_a_character_key_of_two_columns() {
    answers(&[
        ("create table t (k char(3), j int, n int, primary key (k, j))", &[]),
        ("insert into t select 'k' || g % 2, g, g from generate_series(1, 6) g", &[]),
        ("merge into t using (values ('k1', 1, 10), ('k0', 2, 20), ('k1', 3, 30), ('zz', 4, 40)) s(k, j, n) on t.k = s.k::char(3) and t.j = s.j when matched then update set n = t.n + s.n when not matched then insert values (s.k, s.j, s.n)", &[]),
        ("merge into t using (values (5), (6)) s(j) on t.j = s.j when matched then delete", &[]),
        ("select k, j, n from t order by j", &["k1 ,1,11", "k0 ,2,22", "k1 ,3,33", "k0 ,4,4", "zz ,4,40"]),
    ])
    .await;
}

/// A row joined to several is written for the first; the function is run for
/// each of them, over the row as it was.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_function_of_a_row_joined_to_several() {
    answers(&[
        ("create table t (id int primary key, n bigint)", &[]),
        ("create table s (id int primary key, tid int, c int)", &[]),
        ("create table l (id serial primary key, x bigint)", &[]),
        ("create function w(x bigint) returns bigint language plpgsql as $$ begin insert into l(x) values (x); return x; end $$", &[]),
        ("insert into t values (1, 1), (2, 1), (3, 1)", &[]),
        ("insert into s values (1, 1, 10), (2, 1, 20), (3, 2, 30)", &[]),
        ("update t set n = 5 from s where s.tid = t.id and w(t.n + s.c) > 0", &[]),
        ("select id, n from t order by id", &["1,5", "2,5", "3,1"]),
        ("select x from l order by x", &["11", "21", "31"]),
        ("truncate l", &[]),
        ("update t set n = 1", &[]),
        ("update t set n = w(t.n + s.c) from s where s.tid = t.id", &[]),
        ("select n in (11, 21), n = 31 from t where id < 3 order by id", &["t,f", "f,t"]),
        ("select x from l order by x", &["11", "21", "31"]),
        ("truncate l", &[]),
        ("update t set n = 1", &[]),
        ("delete from t using s where s.tid = t.id and w(t.n + s.c) > 0", &[]),
        ("select id, n from t order by id", &["3,1"]),
        ("select x from l order by x", &["11", "21", "31"]),
    ])
    .await;
}

/// A column that two of the joined tables have is refused by its name alone,
/// beside a function too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_name_of_two_tables_beside_a_function() {
    answers(&[
        ("create table t (id int primary key, n bigint)", &[]),
        ("create table s (id int primary key, c int)", &[]),
        ("create function g() returns bigint language plpgsql as $$ declare x bigint; begin select sum(n) into x from t; return x; end $$", &[]),
        ("insert into t values (1, 1), (2, 1)", &[]),
        ("insert into s values (1, 1), (2, 1)", &[]),
        ("update t set n = g() + id from s where s.id = t.id", &["!42702"]),
        ("update t set n = 0 from s where s.id = t.id and g() > id", &["!42702"]),
        ("update t set n = g() + c + n from s where s.id = t.id returning t.id, n id, c", &["1,4,1", "2,7,1"]),
        ("select id, n from t order by id", &["1,4", "2,7"]),
    ])
    .await;
}

/// An `ON CONFLICT` behind arms that read nothing is the statement's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_conflict_behind_union_all_arms() {
    answers(&[
        ("create table t (id int primary key, n bigint)", &[]),
        ("create function g() returns bigint language plpgsql as $$ declare x bigint; begin select count(*) into x from t; return x; end $$", &[]),
        ("insert into t select 1, g() union all select 2, g() on conflict (id) do update set n = g() * 100 returning id, n", &["1,0", "2,1"]),
        ("insert into t select 1, g() union all select 3, g() on conflict (id) do update set n = g() * 100 returning id, n", &["1,200", "3,2"]),
        ("insert into t select 1, g() union all select 4, g() on conflict do nothing returning id, n", &["4,3"]),
        ("insert into t select 2, g() union all select 5, g() where true on conflict (id) do update set n = excluded.n + t.n where g() > 0 returning id, n", &["2,5", "5,4"]),
    ])
    .await;
}

/// Names that need their quotes, and strings that read like clauses.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_function_beside_quoted_names() {
    answers(&[
        ("create table \"T q\" (id int primary key, \"Order\" bigint, \"a b\" text)", &[]),
        ("create table s (id int primary key, c int)", &[]),
        ("create function g() returns bigint language plpgsql as $$ declare x bigint; begin select sum(\"Order\") into x from \"T q\"; return x; end $$", &[]),
        ("insert into s values (1, 10), (2, 20)", &[]),
        ("insert into \"T q\" values (1, 1, 'WHERE x'), (2, 1, 'it''s'), (3, 1, ' AND ')", &[]),
        ("update \"T q\" set \"Order\" = g() + \"Order\" where g() < 5 and \"a b\" <> ' AND ' returning *", &["1,4,WHERE x"]),
        ("update \"T q\" as \"X\" set \"Order\" = g() + \"X\".\"Order\" from s \"S 1\" where \"S 1\".id = \"X\".id and \"S 1\".c = 20 and g() < 100 and \"X\".\"a b\" <> ' AND ' returning \"X\".id, \"X\".\"Order\", \"S 1\".c", &["2,7,20"]),
        ("insert into \"T q\" as x values (1, 1, 'q'), (4, 4, 'z''z') on conflict (id) do update set \"Order\" = g() + excluded.\"Order\" + x.\"Order\", \"a b\" = excluded.\"a b\" || ' SET ' where g() < 1000 returning *", &["1,17,q SET ", "4,4,z'z"]),
        ("insert into \"T q\" as x values (1, 1, 'q'), (4, 4, 'z''z') on conflict (id) do update set \"Order\" = g() + excluded.\"Order\" + x.\"Order\", \"a b\" = excluded.\"a b\" || ' SET ' where g() < 1000 returning *", &["1,47,q SET ", "4,67,z'z SET "]),
    ])
    .await;
}

/// Rows alike in a table kept by column alone become what another row of it
/// is still, and two rows take each other's values.
#[cfg(feature = "columnar")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rows_of_a_column_only_table_become_one_another() {
    answers(&[
        ("create sequence sq", &[]),
        ("create function w(x bigint) returns bigint language plpgsql as $$ begin perform nextval('sq'); return currval('sq'); end $$", &[]),
        ("create function same() returns trigger language plpgsql as $$ begin return new; end $$", &[]),
        ("create table k (a int, v bigint) using column_only", &[]),
        ("insert into k values (1, 1), (1, 1), (1, 2)", &[]),
        ("update k set v = v + w(v)", &[]),
        ("select sum(v), count(*) from k", &["10,3"]),
        ("truncate k", &[]),
        ("insert into k values (1, 1), (1, 2)", &[]),
        ("create trigger same before update on k for each row execute function same()", &[]),
        ("update k set v = 3 - v", &[]),
        ("select a, v from k order by 1, 2", &["1,1", "1,2"]),
    ])
    .await;
}
