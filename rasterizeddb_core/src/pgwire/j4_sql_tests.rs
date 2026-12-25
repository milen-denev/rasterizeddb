//! Points left open by the rounds before: names that are computed, the parts
//! of a set operation, a query without a name, and values beside a type that
//! is not theirs. Every answer is PostgreSQL 18's.

use super::feature_round_tests::{db, q};
use super::owner_tests::session;

/// Runs each statement in turn, in one session, and says every one whose
/// rows (cells with `|` between, or `!` and the code) are not PostgreSQL's.
async fn agree(cases: &[(&str, &[&str])]) {
    let db = db().await;
    let mut s = session(&db);
    let mut wrong = Vec::new();
    for (sql, expected) in cases {
        let given = match q(&db, &mut s, sql).await {
            Ok(rows) => rows
                .iter()
                .map(|r| r.iter().map(|c| c.clone().unwrap_or_else(|| "NULL".into())).collect::<Vec<_>>().join("|"))
                .collect::<Vec<_>>()
                .join("\n"),
            Err(e) => format!("!{}", e.split('\0').find_map(|f| f.strip_prefix('C')).unwrap_or(&e)),
        };
        if given != expected.join("\n") {
            wrong.push(format!("{sql}\n  PostgreSQL {expected:?}\n  here       {given:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// to_regclass of a column, of an expression, and a name through text.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_name_that_is_computed_is_looked_up() {
    agree(&[
        ("create table t1 (id int primary key, n text)", &[]),
        ("insert into t1 values (1, 't1'), (2, 'nosuch'), (3, null)", &[]),
        ("select id, to_regclass(n) from t1 order by id", &["1|t1", "2|NULL", "3|NULL"]),
        ("select id from t1 where to_regclass(n) is null order by id", &["2", "3"]),
        ("select to_regclass('public.' || n) is not null from t1 where id = 1", &["t"]),
        ("select c.relname from t1 join pg_class c on c.oid = to_regclass(t1.n)", &["t1"]),
        ("select 't1'::text::regclass, 'int'::text::regtype", &["t1|integer"]),
        ("create table s1 (id serial primary key, v int default 5)", &[]),
        ("select column_name, column_default from information_schema.columns where table_name = 's1' order by ordinal_position", &["id|nextval('s1_id_seq'::regclass)", "v|5"]),
        ("select pg_get_expr(adbin, adrelid) from pg_attrdef where adrelid = 's1'::regclass order by adnum", &["nextval('s1_id_seq'::regclass)", "5"]),
        ("select pg_blocking_pids(pg_backend_pid())", &["{}"]),
        ("alter sequence s1_id_seq as bigint", &[]),
        ("alter sequence s1_id_seq cache 5 no cycle increment by 1 restart with 7", &[]),
        ("insert into s1 (v) values (1) returning id", &["7"]),
    ])
    .await;
}

/// Of a constant list, a table and a recursive query.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_parts_of_a_set_operation_have_as_many_columns() {
    agree(&[
        ("create table u (a int, b int)", &[]),
        ("insert into u values (1, 2)", &[]),
        ("select 1 union select 1, 2", &["!42601"]),
        ("select a from u union all select 1, 2", &["!42601"]),
        ("select * from u union select 1", &["!42601"]),
        ("select 1 intersect select a, b from u", &["!42601"]),
        ("select * from (select 1 except select 1, 2) x", &["!42601"]),
        ("values (1) union all values (1, 2)", &["!42601"]),
        ("insert into u (a) select 1 union select 1, 2", &["!42601"]),
        ("create table w as select 1 a union select 1, 2", &["!42601"]),
        ("with recursive t(n) as (select 1 union all select n + 1, 2 from t where n < 3) select * from t", &["!42601"]),
        ("select * from u union all select 3, 4 order by 1", &["1|2", "3|4"]),
        ("with recursive t(n) as (select 1 union all select n + 1 from t where n < 3) select * from t", &["1", "2", "3"]),
    ])
    .await;
}

/// As PostgreSQL has it since 16.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_query_in_from_needs_no_name() {
    agree(&[
        ("create table u (a int, b int)", &[]),
        ("insert into u values (1, 2), (3, 4)", &[]),
        ("select * from (select 1)", &["1"]),
        ("select * from (select a, b from u) where a > 1", &["3|4"]),
        ("select a, x from u, (values (7)) v(x), (select 8) order by a", &["1|7", "3|7"]),
        ("select u.a, c from u join (select a c from u where a = 3) on c = u.a", &["3|3"]),
        ("select count(*) from (select a from (select a from u) limit 1)", &["1"]),
        ("select extract(year from (select date '2020-01-01')), 1 is distinct from (select 1)", &["2020|f"]),
        ("create view q as select a from (select a from u) order by a", &[]),
        ("select * from q", &["1", "3"]),
    ])
    .await;
}

/// Neither added to one nor summed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_date_or_a_timestamp_is_no_number() {
    agree(&[
        ("create table d (d date, ts timestamp, tz timestamptz, i int, iv interval)", &[]),
        ("insert into d values ('2020-01-01', '2020-01-01 10:00', '2020-01-01 10:00+00', 5, '1 day')", &[]),
        ("select ts + 1 from d", &["!42883"]),
        ("select tz - i from d", &["!42883"]),
        ("select i + ts from d", &["!42883"]),
        ("select d + i, ts + iv, ts - ts from d", &["2020-01-06|2020-01-02 10:00:00|00:00:00"]),
        ("select sum(d) from d", &["!42883"]),
        ("select sum(ts) from d", &["!42883"]),
        ("select avg(tz) from d", &["!42883"]),
        ("select sum(d) over () from d", &["!42883"]),
        ("select sum(iv), sum(ts - d) from d", &["1 day|10:00:00"]),
        ("select max(d), min(ts) from d", &["2020-01-01|2020-01-01 10:00:00"]),
    ])
    .await;
}

/// bytea, interval, and the templates of to_char.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_plain_constant_is_of_the_type_that_is_asked_for() {
    agree(&[
        ("select encode('\\xdead', 'hex'), encode('abc', 'base64'), get_byte('\\xdead', 0)", &["dead|YWJj|222"]),
        ("select crc32('\\xdead'), encode('\\xdead'::bytea, 'base64')", &["4127532347|3q0="]),
        ("select justify_hours('30 hours'), justify_days('35 days'), justify_interval('1 mon -1 hour')", &["1 day 06:00:00|1 mon 5 days|29 days 23:00:00"]),
        ("select '[' || to_char(-5, 'S99') || '][' || to_char(1234.5, 'FM$9,999.00') || '][' || to_char(23, '99th') || '][' || to_char(4, 'FMRN') || ']'", &["[ -5][$1,234.50][ 23rd][IV]"]),
        ("select '[' || to_char(-5, '99MI') || '][' || to_char(-5, '99PR') || '][' || to_char(0.256, 'FM990.0\"%\"') || '][' || to_char(-0.5::float8, '9.9') || ']'", &["[ 5-][ <5>][0.3%][ -.5]"]),
        ("select to_char(1, '9.9.9')", &["!42601"]),
        ("select to_char(1, 'S9MI')", &["!42601"]),
    ])
    .await;
}

/// A computed numeric takes any scale; a bit string keeps its length.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_table_made_of_a_query_keeps_the_types() {
    agree(&[
        ("create table src (n numeric(5,2), b bit(3), v varbit(5))", &[]),
        ("create table made as select n * 2 as x, b, v from src", &[]),
        ("select attname, format_type(atttypid, atttypmod) from pg_attribute where attrelid = 'made'::regclass and attnum > 0 order by attnum", &["x|numeric", "b|bit(3)", "v|bit varying(5)"]),
        ("insert into made values (1.23456, b'101', b'1') returning x, b", &["1.23456|101"]),
        ("insert into made values (1, b'1', b'1')", &["!22026"]),
    ])
    .await;
}
