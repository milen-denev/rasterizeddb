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
