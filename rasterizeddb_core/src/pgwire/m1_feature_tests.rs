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

/// A float or a text cast to `numeric` in a condition is compared with all its
/// places, whatever stores the row.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_float_as_numeric_is_compared_with_its_places() {
    for storage in ["", " using columnar", " using column_only"] {
        let create = format!("create table w(id int, r numeric, f float8, t text){storage}");
        agree(&[
            (create.as_str(), &[]),
            ("insert into w values (1, 0.988347473424291, 0.988347473424291, '0.988347473424291'), (2, 0.000000000123, 0.000000000123, '1.23e-10'), (3, null, null, null)", &[]),
            ("select r = f::numeric, r <> t::numeric, cast(f as numeric) >= r, r in (f::numeric), r = coalesce(f::numeric, 0) from w order by id", &["t,f,t,t,t", "t,f,t,t,t", "NULL,NULL,NULL,NULL,NULL"]),
            ("select id, f::numeric = id, f::numeric > 0, case when r = f::numeric then 1 end from w where id < 3 order by id", &["1,f,t,1", "2,f,t,1"]),
            ("select id from w where r = f::numeric and r = t::numeric order by id", &["1", "2"]),
            ("select id from w where (f + 0)::numeric < r", &[]),
            ("select id from w where r = (t || 'x')::numeric", &["!22P02"]),
        ])
        .await;
    }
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
    // In the order of the rows.
    for sql in ["select sum(says(g)) from generate_series(1, 9) g", "select says(g * 2) from generate_series(1, 9) g"] {
        let got: Vec<u32> = notices(&db, &mut s, sql).await.iter().map(|n| n.rsplit('s').next().unwrap().parse().unwrap()).collect();
        assert!(got.len() == 9 && got.is_sorted(), "{sql}: {got:?}");
    }
    // For any number of rows.
    let rows = q(&db, &mut s, "select count(says(g)), sum(says(g)) from generate_series(1, 100002) g").await.unwrap();
    assert_eq!(rows, [[Some("100002".to_string()), Some("5000250003".to_string())]]);
}

/// A body of plain expressions gives what PostgreSQL gives, its errors and
/// where they are among it, and is ended by `statement_timeout`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_body_of_plain_expressions_is_run_for_each_row() {
    let db = db().await;
    let mut s = session(&db);
    for sql in [
        "create function pv(i int, d numeric(10,2), s text) returns text language plpgsql as $$\ndeclare n int := 0; t text := '';\nbegin\n  \
         for k in 1..i loop\n    continue when k % 2 = 0;\n    n := n + k;\n    \
         if n > 8 and s is not null then t := t || s || k; elsif d >= 1.5 then t := t || '.'; end if;\n    exit when k >= 9;\n  end loop;\n  \
         while n > 10 loop n := n - 7; end loop;\n  if i = 99 then return 1 / (n - n); end if;\n  raise notice '% %', t, d / 3;\n  \
         return t || ':' || n || ':' || coalesce(s, 'none');\nend $$",
        "create function sm(i int) returns smallint language plpgsql as $$ begin return i * 1000; end $$",
        "create function long(i int) returns int language plpgsql as $$ begin for k in 1..2000000000 loop i := i + 0; end loop; return i; end $$",
    ] {
        q(&db, &mut s, sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let of = |rows: &[&str]| -> Vec<Vec<Option<String>>> { rows.iter().map(|v| vec![Some(v.to_string())]).collect() };
    let rows = q(&db, &mut s, "select pv(g, 1.50, 'x') from generate_series(1, 12, 4) g").await.unwrap();
    assert_eq!(rows, of(&[".:1:x", "..x5:9:x", "..x5x7x9:4:x"]));
    assert_eq!(q(&db, &mut s, "select pv(3, 0, null)").await.unwrap(), of(&[":4:none"]));
    let told = notices(&db, &mut s, "select pv(1, 1.50, 'x')").await;
    assert!(told.len() == 1 && told[0].ends_with(". 0.50000000000000000000"), "{told:?}");
    assert_eq!(q(&db, &mut s, "select sm(3)").await.unwrap(), of(&["3000"]));
    for (sql, code, place) in [
        ("select pv(99, 0, null)", "22012", " line 11 at RETURN"),
        ("select sm(33)", "22003", "smallint"),
    ] {
        let error = q(&db, &mut s, sql).await.unwrap_err();
        assert!(error.contains(code) && error.contains(place), "{sql}: {error}");
    }
    q(&db, &mut s, "set statement_timeout = 300").await.unwrap();
    let error = q(&db, &mut s, "select sum(long(g)) from generate_series(1, 3) g").await.unwrap_err();
    assert!(error.contains("57014"), "{error}");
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

/// A function of a name is told by the enum type an argument is cast to, one
/// with defaults from one without, and a polymorphic one by a text cast to it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_function_is_told_by_the_type_a_cast_names() {
    agree(&[
        ("create type mood as enum ('sad', 'ok')", &[]),
        ("create table t(m mood, x text)", &[]),
        ("insert into t values ('ok', 'z')", &[]),
        ("create function f(text) returns text language sql as $$ select 'text ' || $1 $$", &[]),
        ("create function f(mood) returns text language sql as $$ select 'mood ' || $1 $$", &[]),
        ("select f('ok'::mood), f(cast('ok' as mood)), f('ok'), f(m), f(x) from t", &["mood ok,mood ok,text ok,mood ok,text z"]),
        ("select f((select 'ok'::mood)), f(coalesce(m, 'sad')), f(m::mood) from t", &["mood ok,mood ok,mood ok"]),
        ("prepare a as select f($1::mood)", &[]),
        ("execute a('ok')", &["mood ok"]),
        ("create view v as select f('ok'::mood) a, f(m) b, f(x) c from t", &[]),
        ("select * from v", &["mood ok,mood ok,text z"]),
        ("create function in_a_body() returns text language sql as $$ select f('ok'::mood) || f('ok') $$", &[]),
        ("select in_a_body()", &["mood oktext ok"]),
        ("create function of_a_parameter(a mood) returns text language sql as $$ select f(a) || f($1) $$", &[]),
        ("select of_a_parameter('ok'), of_a_parameter(m) from t", &["mood okmood ok,mood okmood ok"]),
        ("create function of_a_variable() returns text language plpgsql as $$ declare m mood := 'ok'; r text; begin r := f(m); return r || f('sad'::mood); end $$", &[]),
        ("select of_a_variable()", &["mood okmood sad"]),
        ("update t set x = f('sad'::mood)", &[]),
        ("select count(*) from t where x = f('sad'::mood)", &["1"]),
        ("create function g(a mood, b int default 1) returns text language plpgsql as $$ begin return a || ' ' || b; end $$", &[]),
        ("create function g(a text) returns text language plpgsql as $$ begin return 't ' || a; end $$", &[]),
        ("select g('ok'), g('ok'::mood), g('ok'::mood, 3), g(m), g(m, 2) from t", &["t ok,ok 1,ok 3,ok 1,ok 2"]),
        ("create function h(a int, b int default 1) returns text language sql as $$ select 'i ' || a $$", &[]),
        ("create function h(a text) returns text language sql as $$ select 't ' || a $$", &[]),
        ("select h('ok'), h(5), h(5, 6)", &["t ok,i 5,i 5"]),
        ("create function pair(anyelement, anyelement) returns anyarray language sql as $$ select array[$1, $2] $$", &[]),
        ("prepare p(text) as select pair($1, 'q'), pair($1::text, 'q')", &[]),
        ("execute p('z')", &["{z,q},{z,q}"]),
        ("select pair('q', 'ok'::mood)", &["!22P02"]),
    ])
    .await;
}

/// The columns of a session's temporary table tell a function, not those of
/// the table it hides.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_function_is_told_by_a_temporary_tables_column() {
    agree(&[
        ("create type mood as enum ('sad', 'ok')", &[]),
        ("create function f(text) returns text language sql as $$ select 'text ' || $1 $$", &[]),
        ("create function f(int) returns text language sql as $$ select 'int ' || $1 $$", &[]),
        ("create function f(mood) returns text language sql as $$ select 'mood ' || $1 $$", &[]),
        ("create table t(a text, b int)", &[]),
        ("insert into t values ('p', 7)", &[]),
        ("create temp table t(a int, b mood)", &[]),
        ("insert into t values (1, 'ok')", &[]),
        ("select f(a), f(b), f('sad'::mood) from t", &["int 1,mood ok,mood sad"]),
        ("select f(x.a), f(x.b), f('sad'::mood) from t x", &["int 1,mood ok,mood sad"]),
        ("select f(a), f(b), f('sad'::mood) from public.t", &["text p,int 7,mood sad"]),
        ("drop table pg_temp.t", &[]),
        ("select f(a), f(b), f('sad'::mood) from t", &["text p,int 7,mood sad"]),
    ])
    .await;
}

/// The enum types and domains that the body of a function names are its own:
/// their values are ordered by their labels there too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_body_uses_enum_types_and_domains() {
    agree(&[
        ("create type mood as enum ('sad', 'ok')", &[]),
        ("create domain dt as text check (value <> '')", &[]),
        ("create table t(m mood)", &[]),
        ("insert into t values ('sad'), ('ok')", &[]),
        ("create function a() returns text language sql as $$ select ('ok'::mood)::text $$", &[]),
        ("create function b() returns mood language sql as $$ select 'ok'::mood $$", &[]),
        ("create function c() returns boolean language sql as $$ select 'ok'::mood > 'sad'::mood $$", &[]),
        ("create function d() returns text language sql as $$ select 'ok'::dt $$", &[]),
        ("select a(), b(), c(), d()", &["ok,ok,t,ok"]),
        ("create function e(m mood) returns boolean language sql as $$ select m > 'sad' $$", &[]),
        ("select e('ok'), e('sad')", &["t,f"]),
        ("select m, e(m) from t order by m desc", &["ok,t", "sad,f"]),
        ("create function f() returns mood language sql as $$ select max(m) from t $$", &[]),
        ("create function g() returns setof mood language sql as $$ select m from t order by m desc $$", &[]),
        ("select f()", &["ok"]),
        ("select * from g()", &["ok", "sad"]),
        ("create function h() returns text language sql as $$ select ''::dt $$", &[]),
        ("select h()", &["!23514"]),
    ])
    .await;
}

/// A function's only parameter has no name: it is listed all the same, as a
/// dump writes it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_parameter_without_a_name_is_listed() {
    agree(&[
        ("create function add1(int) returns int language sql as 'select $1 + 1'", &[]),
        ("select pg_get_function_arguments(oid), pg_get_function_identity_arguments(oid), proargnames is null from pg_proc where proname = 'add1'", &["integer,integer,t"]),
        ("select pg_get_functiondef(oid) like '%FUNCTION public.add1(integer)%' from pg_proc where proname = 'add1'", &["t"]),
        ("select add1(1)", &["2"]),
        ("select add1(x => 2)", &["!42883"]),
        ("create function add1(text) returns text language sql as 'select $1 || 1'", &[]),
        ("select add1(1), add1('a'::text), add1(x.v) from (values (5)) x(v)", &["2,a1,6"]),
    ])
    .await;
}

/// A MERGE whose clauses take the rows by turns writes those of one clause
/// together: what is updated, deleted and inserted is the same.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_merge_writes_the_rows_of_its_clauses_by_turns() {
    agree(&[
        ("create table t(id int primary key, a int, b text, u int unique)", &[]),
        ("insert into t select g, g, 'x' || g, g from generate_series(1, 700) g", &[]),
        ("create table s(id int primary key, v int)", &[]),
        ("insert into s select g + 100, g from generate_series(1, 700) g", &[]),
        ("merge into t using s on s.id = t.id when matched and t.id % 5 = 0 then delete when matched and t.id % 5 = 1 then update set b = 'one' when matched and t.id % 5 = 2 then do nothing when matched then update set a = s.v, b = b || '!' when not matched and s.id % 2 = 0 then insert values (s.id, s.v, 'new', s.id) when not matched by source and t.id < 11 then delete", &[]),
        ("select count(*), sum(id), sum(a), count(*) filter (where b = 'one'), count(*) filter (where b like '%!'), count(*) filter (where b = 'new') from t", &["620,234545,205545,120,240,50"]),
        ("select id, a, b, u from t where id in (10, 11, 101, 102, 103, 105, 700, 702) order by id", &["11,11,x11,11", "101,101,one,101", "102,102,x102,102", "103,3,x103!,103", "702,602,new,702"]),
        // The row before leaves the value the next one takes.
        ("create table w(id int primary key, u int unique)", &[]),
        ("insert into w values (1, 10), (2, 20)", &[]),
        ("merge into w using (values (1), (2)) s(i) on s.i = w.id when matched and w.id = 1 then delete when matched then update set u = 10", &[]),
        ("select * from w", &["2,10"]),
    ])
    .await;
}

/// A subquery that looks a row up by a text is asked for many texts at a
/// time: only equal bytes are one text, but in a `character(n)`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_text_is_looked_up_for_many_rows() {
    agree(&[
        ("create table d(k text primary key, c char(4), w varchar(400), v int)", &[]),
        ("insert into d values ('a', 'a', 'a', 1), ('A', 'b', 'b', 2), ('a ', 'c', 'c', 3), ('it''s', 'd', 'd', 4), ('', 'e', 'e', 5), (repeat('z', 300), 'f', 'z', 6)", &[]),
        ("create table t(id int primary key, b text, c char(4), w varchar(400))", &[]),
        ("insert into t values (1, 'a', 'a', 'a'), (2, 'A', 'b', 'it''s'), (3, 'a ', 'c', 'a '), (4, 'it''s', 'x', ''), (5, '', null, 'q'), (6, null, 'f', null), (7, 'nosuch', 'a', 'a'), (8, 'a', 'b', 'A')", &[]),
        ("select id, (select v from d where d.k = t.b) from t order by id", &["1,1", "2,2", "3,3", "4,4", "5,5", "6,NULL", "7,NULL", "8,1"]),
        ("select id, (select v from d where d.k = t.w) from t order by id", &["1,1", "2,4", "3,3", "4,5", "5,NULL", "6,NULL", "7,1", "8,2"]),
        ("select id, (select v from d where d.c = t.c) from t order by id", &["1,1", "2,2", "3,3", "4,NULL", "5,NULL", "6,6", "7,1", "8,2"]),
        ("select id, (select v from d where d.k = t.c) from t order by id", &["1,1", "2,NULL", "3,NULL", "4,NULL", "5,NULL", "6,NULL", "7,1", "8,NULL"]),
        ("select id, (select v from d where d.k = t.c::text) from t order by id", &["1,1", "2,NULL", "3,NULL", "4,NULL", "5,NULL", "6,NULL", "7,1", "8,NULL"]),
        ("insert into t values (9, repeat('z', 300), 'a', 'a')", &[]),
        ("select id, (select v from d where d.k = t.b) from t where id > 6 order by id", &["7,NULL", "8,1", "9,6"]),
        ("create function ft(x text) returns int language sql stable as 'select v from d where k = x'", &[]),
        ("select sum(ft(b)), sum(ft(w)) from t", &["22,17"]),
        ("select id, (select k from d where d.k = t.b order by v desc limit 1) from t where id < 5 order by id", &["1,a", "2,A", "3,a ", "4,it's"]),
        ("create table m(k text, v int)", &[]),
        ("insert into m values ('a', 1), ('a', 2), ('A', 3)", &[]),
        ("select id, (select v from m where m.k = t.b) from t order by id", &["!21000"]),
        ("select id, (select v from m where m.k = t.b) from t where id in (2, 3) order by id", &["2,3", "3,NULL"]),
    ])
    .await;
}

/// A view's names are written into its query's own list, as in PostgreSQL,
/// which takes `WITH CHECK OPTION` for no view over a query in its `FROM`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_views_names_are_of_its_own_list() {
    agree(&[
        ("create table t(id int primary key, a int, b text)", &[]),
        ("insert into t values (1, 10, 'x'), (2, 20, 'y'), (3, 30, 'z')", &[]),
        ("create view v(k, n) as select id, a from t where a > 10 with check option", &[]),
        ("select pg_get_viewdef('v'::regclass) like '%(%select%'", &["f"]),
        ("select * from v order by k", &["2,20", "3,30"]),
        ("insert into v values (4, 40)", &[]),
        ("insert into v values (5, 5)", &["!44000"]),
        ("update v set n = n + 1 where k = 2", &[]),
        ("alter view v rename column n to m", &[]),
        ("delete from v where m = 30", &[]),
        ("select k, m from v order by m desc", &["4,40", "2,21"]),
        ("create view j(x, y, z) as select p.id, q.id, upper(q.b) || '!' from t p join t q on p.id < q.id where q.a > 20", &[]),
        ("select * from j order by x, y", &["1,2,Y!", "1,4,NULL", "2,4,NULL"]),
        ("create view g(b, n) as select b, count(*) from t group by b order by b limit 1", &[]),
        ("select * from g", &["x,1"]),
        ("create view s(a, id) as select id, a from t", &[]),
        ("select id, a from s where a = 1", &["10,1"]),
    ])
    .await;
}
