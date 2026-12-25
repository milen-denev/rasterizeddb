//! Statements of applications that a first run on a live server answered
//! otherwise than PostgreSQL 18, whose answers these are.

use super::feature_round_tests::{db, q};
use super::k1_function_tests::agree;
use super::owner_tests::session;
use super::param_type_tests::described;
use super::r14_undo_tests::notices;

/// A generated column is computed from the values the row holds, in their
/// columns' types: a 7 of a NUMERIC column is not an integer, and what
/// `nextval` gave is the number stored.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_generated_column_is_made_of_the_value_stored() {
    agree(&[
        ("create table y1(id int, n numeric, m numeric(8,2), f float8, b bigint, g numeric generated always as (n / 2) stored, h numeric generated always as (m * 2) stored, k float8 generated always as (f / 2) stored, l bigint generated always as (b * 1000000) stored)", &[]),
        ("insert into y1(id, n, m, f, b) values (1, 7, 7, 7, 300000), (2, '7.25', '7.25', '7.25', '300000'), (3, null, null, null, null)", &[]),
        ("select id, trim_scale(g), h, k, l from y1 order by id", &["1,3.5,14.00,3.5,300000000000", "2,3.625,14.50,3.625,300000000000", "3,NULL,NULL,NULL,NULL"]),
        ("update y1 set n = 9, f = 9, m = 1.005, b = 400000 where id = 1", &[]),
        ("update y1 set n = '9.5', f = '9.5', m = '9.5', b = '400000' where id = 2", &[]),
        ("update y1 set n = coalesce(n, 3), f = 3 where id = 3", &[]),
        ("select id, trim_scale(g), h, k, l from y1 order by id", &["1,4.5,2.02,4.5,400000000000", "2,4.75,19.00,4.75,400000000000", "3,1.5,NULL,1.5,NULL"]),
        ("create table y2(n numeric(50, 2), g numeric generated always as (n * 2) stored)", &[]),
        ("insert into y2(n) values (123456789012345678901234567890123456789012.55)", &[]),
        ("update y2 set n = 123456789012345678901234567890123456789012.65", &[]),
        ("select g = n * 2 from y2", &["t"]),
        ("insert into y1(id, n) values (4, 'abc')", &["!22P02"]),
        ("create sequence sq", &[]),
        ("create table y3(id int, q int, r numeric, u uuid, g int generated always as (q + 1) stored, h numeric generated always as (r * 2) stored, i text generated always as (left(u::text, 8)) stored)", &[]),
        ("insert into y3(id, q, r, u) values (1, nextval('sq'), random(), gen_random_uuid())", &[]),
        ("insert into y3(q) values (nextval('sq'))", &[]),
        ("insert into y3(id, q, r, u) select g, nextval('sq'), random(), gen_random_uuid() from generate_series(2, 4) g", &[]),
        ("select id, q, g, h = r * 2, i = left(u::text, 8) from y3 order by q", &["1,1,2,t,t", "NULL,2,3,NULL,NULL", "2,3,4,t,t", "3,4,5,t,t", "4,5,6,t,t"]),
        ("update y3 set q = nextval('sq'), r = random(), u = gen_random_uuid() where id is not null", &[]),
        ("select count(*), sum(q), sum(g), bool_and(h = r * 2), bool_and(i = left(u::text, 8)) from y3 where id is not null", &["4,30,34,t,t"]),
        ("update y3 set r = null, q = nextval('sq') + q where id = 1 returning g - q, h is null", &["1,t"]),
        // A foreign key's column made of such a value is held to its parent.
        ("create table y4(id int primary key)", &[]),
        ("insert into y4 values (1), (1000)", &[]),
        ("create table y5(q bigint, k bigint generated always as (q) stored references y4(id))", &[]),
        ("insert into y5(q) values (1)", &[]),
        ("update y5 set q = nextval('sq') + 500", &["!23503"]),
        ("create sequence sk start 1000", &[]),
        ("update y5 set q = nextval('sk') returning k", &["1000"]),
        ("insert into y3(id, q) values (9, nextval('sq')) on conflict do nothing returning g - q", &["1"]),
        // A float is stored as its fifteen digits, and read so.
        ("create table y6(id int, r numeric, h numeric generated always as (r * 2) stored, p numeric(20, 17) default 0.12345678901234567::float8, k numeric generated always as (p * 2) stored)", &[]),
        ("insert into y6(id, r) values (1, 0.12345678901234567::float8)", &[]),
        ("insert into y6(id, r) select g, 0.12345678901234567::float8 from generate_series(2, 3) g", &[]),
        ("insert into y6(id, r) values (4, 1)", &[]),
        ("update y6 set r = 0.12345678901234567::float8 where id = 4", &[]),
        ("select r, h, p, k, count(*) from y6 group by r, h, p, k", &["0.123456789012346,0.246913578024692,0.12345678901234600,0.24691357802469200,4"]),
        ("insert into y6(id, r) values (5, random()) returning h = r * 2, r = r::float8::numeric", &["t,t"]),
    ])
    .await;
}

/// What an `UPDATE` draws for a column, by whatever statement, is drawn once:
/// the generated columns are made of the value that is stored.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_value_an_update_draws_is_the_one_a_generated_column_reads() {
    let db = db().await;
    let mut s = session(&db);
    for sql in ["create table five(id int primary key)", "insert into five select g from generate_series(1, 5) g", "create sequence dr"] {
        q(&db, &mut s, sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let columnar = if cfg!(feature = "columnar") { " using columnar" } else { "" };
    for (t, kind) in [("dr_h", ""), ("dr_c", columnar), ("dr_p", " partition by range (id)")] {
        let columns = "id int primary key, r numeric, f float8, i int, s numeric(9, 3), hr numeric generated always as (r * 2) stored, \
                       hf float8 generated always as (f * 2) stored, hi int generated always as (i + 1) stored, \
                       hs numeric(9, 3) generated always as (s + 1) stored";
        let mut made = vec![format!("create table {t}({columns}){kind}")];
        if kind.contains("partition") {
            made.push(format!("create table {t}_1 partition of {t} for values from (0) to (3)"));
            made.push(format!("create table {t}_2 partition of {t} for values from (3) to (100)"));
        }
        made.push(format!("insert into {t}(id) select id from five"));
        for sql in &made {
            q(&db, &mut s, sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
        }
        let drawn = "r = random(), f = random(), i = nextval('dr'), s = random() * 100";
        for sql in [
            format!("update {t} set {drawn}"),
            format!("update {t} set {drawn} returning id"),
            format!("insert into {t}(id) select id from five on conflict (id) do update set {drawn}"),
            format!("update {t} set r = random() + five.id, f = random() + five.id, i = nextval('dr'), s = random() * five.id from five where five.id = {t}.id"),
            format!("merge into {t} using five on five.id = {t}.id when matched then update set {drawn}"),
        ] {
            q(&db, &mut s, &sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
            let asked = format!("select count(*), bool_and(hr = r * 2 and hf = f * 2 and hi = i + 1 and hs = s + 1), count(distinct r) > 1, max(i) - min(i) from {t}");
            let rows = q(&db, &mut s, &asked).await.unwrap_or_else(|e| panic!("{asked}: {e}"));
            let row: Vec<_> = rows[0].iter().map(|c| c.as_deref().unwrap_or("NULL")).collect();
            assert_eq!(row, ["5", "t", "t", "4"], "{sql}");
        }
    }
}

/// A `DEFAULT` of a NUMERIC column has all its places, and a cast in it is
/// made before the column takes the value.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_default_is_the_value_its_expression_has() {
    agree(&[
        ("create table z1(id int, a numeric(20, 17) default 0.12345678901234567, b numeric default 0.12345678901234567::float8, c numeric(20, 10) default '0.12345678912', d numeric default 2.5::int)", &[]),
        ("insert into z1(id) values (1)", &[]),
        ("select * from z1", &["1,0.12345678901234567,0.123456789012346,0.1234567891,3"]),
        ("alter table z1 add column e numeric(20, 15) default 0.123456789012", &[]),
        ("alter table z1 alter column c set default 0.98765432198", &[]),
        ("insert into z1(id) values (2)", &[]),
        ("select c, e from z1 order by id", &["0.1234567891,0.123456789012000", "0.9876543220,0.123456789012000"]),
        ("create table z2(id int, a numeric default 1/3.0, b float8 default 1/3.0, c int default 2.5::float8 + 0, d int default 2.5 + 0, e text default 2.50::int, f text default '2024-1-2'::date, g text default 1/3.0, h bigint default 1e10::float8)", &[]),
        ("insert into z2 values (1)", &[]),
        ("select * from z2", &["1,0.33333333333333333333,0.3333333333333333,2,3,3,2024-01-02,0.33333333333333333333,10000000000"]),
        ("create table z4(id int, a text default 't'::bool, b text default '2024-1-2'::timestamp, c text default '4:5'::time, d varchar(10) default 2.50::int, e text default ('2024-1-2'::text)::timestamp)", &[]),
        ("insert into z4 values (1)", &[]),
        ("select * from z4", &["1,true,2024-01-02 00:00:00,04:05:00,3,2024-01-02 00:00:00"]),
        ("create table z3(a numeric(5, 2) default 'abc')", &["!22P02"]),
        ("create table z3(a numeric(5, 2) default 123456)", &[]),
        ("insert into z3 default values", &["!22003"]),
    ])
    .await;
}

/// What each run of a function raises reaches the client, whether it is run
/// for a row, for a value or before the statement, and once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_a_function_raises_is_told_for_each_run() {
    let db = db().await;
    let mut s = session(&db);
    for sql in [
        "create table t (id int)",
        "insert into t values (1), (2)",
        "create table lg (a int)",
        "create function says(i int) returns int language plpgsql as $$ begin raise notice 's%', i; return i; end $$",
        "create function writes(i int) returns int language plpgsql as $$ begin raise notice 'w%', i; insert into lg values (i); return i; end $$",
        "create function gives(i int) returns setof int language plpgsql as $$ begin raise notice 'g%', i; return next i; end $$",
        "create function around(i int) returns int language sql as $$ select says(i) + 1 $$",
        "create function outer_one(i int) returns int language plpgsql as $$ begin return says(i) + 1; end $$",
    ] {
        q(&db, &mut s, sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    for (sql, told) in [
        ("select says(1), says(2)", ["s1", "s2"]),
        ("select says(1) + says(2)", ["s1", "s2"]),
        ("select says(id) from t", ["s1", "s2"]),
        ("select id from t where says(id) > 0", ["s1", "s2"]),
        ("select around(id) from t", ["s1", "s2"]),
        ("select outer_one(id) from t", ["s1", "s2"]),
        ("select writes(1), writes(2)", ["w1", "w2"]),
        ("select id, writes(id) from t order by id", ["w1", "w2"]),
        ("select t.id, g from t, gives(t.id) g", ["g1", "g2"]),
    ] {
        let mut got = notices(&db, &mut s, sql).await;
        got.sort();
        assert_eq!(got.len(), told.len(), "{sql}: {got:?}");
        assert!(got.iter().zip(told).all(|(got, told)| got.ends_with(told)), "{sql}: {got:?}");
    }
    // For more rows than a function is run for, it is put in as before.
    let rows = q(&db, &mut s, "select count(says(g)), sum(says(g)) from generate_series(1, 100002) g").await.unwrap();
    assert_eq!(rows, [[Some("100002".to_string()), Some("5000250003".to_string())]]);
}

/// An error tells the line of the body as it was written, the first after
/// `$$` counted, and the catalogue has the body with it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_body_is_kept_as_it_is_written() {
    let db = db().await;
    let mut s = session(&db);
    let body = "\n\nbegin\n  raise exception 'x';\nend\n";
    q(&db, &mut s, &format!("create function f() returns int language plpgsql strict stable as $${body}$$")).await.unwrap();
    q(&db, &mut s, &format!("create procedure p(inout a int) language plpgsql as $${body}$$")).await.unwrap();
    for sql in ["select f()", "call p(1)"] {
        let error = q(&db, &mut s, sql).await.unwrap_err();
        assert!(error.contains(" line 4 at RAISE"), "{sql}: {error}");
    }
    // One whose variables are told from columns by the function's name.
    let named = "create function n(a int) returns int language plpgsql as $$\nbegin\n  if n.a > 1 then\n    return 1 / (n.a - 5);\n  else\n    return n.a;\n  end if;\nend $$";
    q(&db, &mut s, named).await.unwrap();
    let error = q(&db, &mut s, "select n(x) from generate_series(5, 5) x").await.unwrap_err();
    assert!(error.contains(" line 4 at RETURN"), "{error}");
    let sql = "select prosrc, proisstrict, provolatile from pg_proc where proname in ('f', 'p') order by proname";
    let rows = q(&db, &mut s, sql).await.unwrap();
    let of = |strict: &str, volatile: &str| vec![Some(body.to_string()), Some(strict.to_string()), Some(volatile.to_string())];
    assert_eq!(rows, [of("t", "s"), of("f", "v")]);
}

/// An alias before a call with an argument left out is not the name of a
/// `WITH` item: each call has its default.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_default_is_given_to_calls_behind_an_alias() {
    agree(&[
        ("create function f(a int, b int default 7) returns int language sql as $$ select a * b $$", &[]),
        ("create table t (a int)", &[]),
        ("insert into t values (1), (2)", &[]),
        ("select f(3) as x union all select f(2) order by x", &["14", "21"]),
        ("select f(a) as x from t where f(a) > 7 order by f(a)", &["14"]),
        ("select f(a) as x, count(*) from t group by f(a) order by 1", &["7,1", "14,1"]),
        ("with f(a) as (select 5) select a from f", &["5"]),
        ("with f(a) as materialized (select 5) select a from f", &["5"]),
        ("with f(a) as not materialized (select 5) select a from f", &["5"]),
        // An argument that is an array with no elements has the parameter's type.
        ("create function v(variadic xs int[]) returns int language sql as $$ select sum(x)::int from unnest(xs) x $$", &[]),
        ("select v(variadic null), v(variadic '{}'), v(variadic null::int[]) is null, v(1, 2)", &["NULL,NULL,t,3"]),
        ("select sum(x) from unnest(('{}'::int[])) x", &["NULL"]),
    ])
    .await;
}

/// A parameter that is an argument of a function is described with the
/// parameter's type, by its place, its name or as one of a VARIADIC's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_functions_argument_is_described_by_its_type() {
    let db = db().await;
    let mut s = session(&db);
    for sql in [
        "create table t (id int primary key, a int)",
        "create function f(a int, b int default 7) returns int language sql as $$ select a * b $$",
        "create function g(a text, b numeric default 1.5, c date default '2020-02-02') returns text language plpgsql as $$ begin return a || b || c; end $$",
        "create function o(a int, out p int, out q text) language plpgsql as $$ begin p := a + 1; q := 'q' || a; end $$",
        "create function v(variadic xs int[]) returns int language sql as $$ select sum(x)::int from unnest(xs) x $$",
        "create function r(lo int, hi int) returns table(id int) language sql stable as $$ select id from t where id between lo and hi $$",
        "create function two(a int) returns int language sql as $$ select a $$",
        "create function two(a text, b date) returns int language sql as $$ select 1 $$",
        "create function apart(a int) returns int language sql as $$ select a $$",
        "create function apart(b date, c int default 1) returns int language sql as $$ select c $$",
        "create procedure pr(a int, inout b text) language plpgsql as $$ begin b := b || a; end $$",
    ] {
        q(&db, &mut s, sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    for (sql, want) in [
        ("select f($1)", &[23][..]),
        ("select f($1, $2)", &[23, 23]),
        ("select f(b => $1, a => $2)", &[23, 23]),
        ("select f(a := $1)", &[23]),
        ("select g($1, c => $2)", &[25, 1082]),
        ("select g($1, $2)", &[25, 1700]),
        ("select * from o($1)", &[23]),
        ("select v($1, $2, $3)", &[23, 23, 23]),
        ("select v(variadic $1)", &[1007]),
        ("select * from r($1, $2)", &[23, 23]),
        ("select two($1), two($2, $3)", &[23, 25, 1082]),
        ("select apart(b => $1)", &[1082]),
        ("call pr($1, $2)", &[23, 25]),
        ("insert into t (id, a) values ($1, f($2))", &[23, 23]),
        ("update t set a = f(a, $1) where id = $2", &[23, 23]),
        ("select f($1::int)", &[23]),
    ] {
        assert_eq!(described(&db, &mut s, sql).await.unwrap_or_else(|e| panic!("{sql}: {e}")).0, want, "{sql}");
    }
}

/// The default of a column or parameter of an enum type is shown with its
/// type: a dump that said `'ok'::text` was refused by PostgreSQL.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_label_given_as_a_default_keeps_its_type() {
    agree(&[
        ("create type mood as enum ('sad', 'ok')", &[]),
        ("create table en(b mood default 'ok'::mood, c mood default 'ok'::public.mood, d mood[] default '{ok}'::mood[], e varchar(5) default 'x'::character varying)", &[]),
        (
            "select attname, pg_get_expr(adbin, adrelid) from pg_attrdef d join pg_attribute a on attrelid = adrelid and attnum = adnum where adrelid = 'en'::regclass order by 1",
            &["b,'ok'::mood", "c,'ok'::mood", "d,'{ok}'::mood[]", "e,'x'::character varying"],
        ),
        (
            "select column_name, column_default from information_schema.columns where table_name = 'en' order by 1",
            &["b,'ok'::mood", "c,'ok'::mood", "d,'{ok}'::mood[]", "e,'x'::character varying"],
        ),
        ("insert into en default values returning b, c, d, e", &["ok,ok,{ok},x"]),
        ("create function mdd(m mood default 'ok'::mood) returns text language sql as 'select m::text'", &[]),
        ("select mdd(), pg_get_function_arguments('mdd'::regproc)", &["ok,m mood DEFAULT 'ok'::mood"]),
    ])
    .await;
}

/// An SQL function whose body is a `WITH` has the columns it declares, and is
/// called with a column of the rows beside it, whatever those are called.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_function_of_a_with_is_called_for_each_row() {
    agree(&[
        ("create table e(id int primary key, boss int, name text)", &[]),
        ("insert into e values (1,null,'a'),(2,1,'b'),(3,2,'c'),(4,2,'d')", &[]),
        ("create function sub1(r int) returns table(id int, depth int) language sql stable as $$ with recursive q as (select e.id, 0 as d from e where e.id=r union all select e.id, q.d+1 from e join q on e.boss=q.id) select q.id, q.d from q $$", &[]),
        ("select * from sub1(2) order by 1", &["2,0", "3,1", "4,1"]),
        ("select depth from sub1(2) order by 1", &["0", "1", "1"]),
        ("select s.depth, s.id from sub1(1) s order by 2", &["0,1", "1,2", "2,3", "2,4"]),
        ("select sub1(3)", &["(3,0)"]),
        ("select e.id, (select count(*) from sub1(e.id)) from e order by 1", &["1,4", "2,3", "3,1", "4,1"]),
        ("select e.id, s.* from e, sub1(e.id) s order by 1,2", &["1,1,0", "1,2,1", "1,3,2", "1,4,2", "2,2,0", "2,3,1", "2,4,1", "3,3,0", "4,4,0"]),
        ("select e.id, x.depth from e cross join lateral sub1(e.id) x where x.depth > 0 order by 1,2", &["1,1", "1,2", "1,2", "2,1", "2,1"]),
        ("create function sub2(r int) returns table(id int, depth int) language sql stable as $$ with q as (select e.id, 5 as d from e where e.id>=r) select q.id, q.d from q $$", &[]),
        ("select * from sub2(2) order by 1", &["2,5", "3,5", "4,5"]),
        ("select e.id, (select sum(depth) from sub2(e.id)) from e order by 1", &["1,20", "2,15", "3,10", "4,5"]),
        ("create function sub3(r int) returns table(id int, depth int) language sql stable as $$ select e.id, 6 as d from e where e.id>=r union all select 100, 7 order by 1 $$", &[]),
        ("select * from sub3(3)", &["3,6", "4,6", "100,7"]),
        ("select e.id, (select max(depth) from sub3(e.id)) from e order by 1", &["1,7", "2,7", "3,7", "4,7"]),
        ("create function sub4(r int) returns table(id int, depth int) language sql stable as $$ with recursive q(i, d) as (select e.id, 0 from e where e.id=r union all select e.id, q.d+1 from e join q on e.boss=q.i) cycle i set c using p select i, d from q $$", &[]),
        ("select * from sub4(2) order by 1", &["2,0", "3,1", "4,1"]),
        ("create function sub5(r int, out id int, out depth int) returns setof record language sql stable as $$ with recursive q as (select e.id, 0 as d from e where e.id=r union all select e.id, q.d+1 from e join q on e.boss=q.id) select * from q $$", &[]),
        ("select * from sub5(2) order by 1", &["2,0", "3,1", "4,1"]),
        ("create function sub6(r int) returns setof e language sql stable as $$ with recursive q as (select e.* from e where e.id=r union all select e.* from e join q on e.boss=q.id) select * from q $$", &[]),
        ("select * from sub6(2) order by 1", &["2,1,b", "3,2,c", "4,2,d"]),
        ("select e.name, (select string_agg(s.name, ',' order by s.name) from sub6(e.id) s) from e order by 1", &["a,a,b,c,d", "b,b,c,d", "c,c", "d,d"]),
        ("create function sub7() returns table(p int, q int) language sql stable as $$ with w(x) as (values (1)) (select x a, 2 b from w) union select 3, 4 $$", &[]),
        ("select p from sub7() order by 1", &["1", "3"]),
        ("select e.id, s.q from e, sub7() s where e.id = s.p order by 1", &["1,2", "3,4"]),
        // One whose items read no parameter is put in.
        ("create function sub8(r int) returns bigint language sql stable as $$ with recursive w(n) as (select 1 union all select n + 1 from w where n < 3) select count(*) from w where n > r $$", &[]),
        ("select id, sub8(id) from e order by 1", &["1,2", "2,1", "3,0", "4,0"]),
        ("create view vs as select e.id, (select count(*) from sub1(e.id)) as n from e", &[]),
        ("select * from vs order by 1", &["1,4", "2,3", "3,1", "4,1"]),
        ("create function cnt1(r int) returns bigint language sql stable as $$ with recursive q as (select e.id from e where e.id=r union all select e.id from e join q on e.boss=q.id) select count(*) from q $$", &[]),
        ("select id, cnt1(id) from e order by 1", &["1,4", "2,3", "3,1", "4,1"]),
        ("select id from e where cnt1(id) > 1 order by 1", &["1", "2"]),
    ])
    .await;
}

/// The statements of a `BEGIN ATOMIC` body are no statements of the client's:
/// its `END` left there ended the block it was sent in.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_body_that_begins_atomic_is_one_statement() {
    use super::split_statements;
    let one = "create function f(a int) returns int begin atomic select case when a > 1 then a + 1 else 0 end; select a; END";
    assert_eq!(split_statements(&format!("begin; {one}; select 1")), ["begin", one, "select 1"]);
    assert_eq!(split_statements("select atomic from t; begin; select 2; end"), ["select atomic from t", "begin", "select 2", "end"]);
    assert_eq!(split_statements("select 1 /* a /* ; */ ; */; select 2"), ["select 1 /* a /* ; */ ; */", "select 2"]);
    agree(&[
        ("begin", &[]),
        ("create function ba(a int) returns int language sql begin atomic select case when a > 1 then a + 1 else 0 end; end", &[]),
        ("create function bt(a int) returns table(x int) language sql begin atomic select 1; select a; End", &[]),
        ("select ba(4), ba(1)", &["5,0"]),
        ("select * from bt(3)", &["3"]),
        ("rollback", &[]),
        ("select ba(4)", &["!42883"]),
    ])
    .await;
}
