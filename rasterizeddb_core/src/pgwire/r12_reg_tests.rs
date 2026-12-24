//! The `reg` types as columns and values, the built-in rows of `pg_proc` and
//! `pg_operator`, and arrays and enums beside a value of another kind. Every
//! answer is PostgreSQL 18's, written as in `type_round_tests`.

use super::feature_round_tests::{db, q};
use super::owner_tests::session;
use super::type_round_tests::{said, storages};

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

/// An array beside one of another kind and an enum beside a text have no
/// operator, and no common type in a column. Each was compared as text.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn arrays_and_enums_of_two_kinds_are_not_one() {
    in_order(&storages(), &[
        ("CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy')", ""),
        ("create table x4 (id int primary key, n text, ia int[], ta text[], ma mood[], m mood, ba bigint[], va varchar(5)[]){u}", ""),
        ("insert into x4 values (1,'a','{1,2}','{a,b}','{sad,ok}','ok','{1,2}','{a}')", ""),
        ("select ia from x4 union select ta from x4", "!42846 UNION could not convert type text[] to integer[]"),
        ("select ia from x4 union select ba from x4", "{1,2}"),
        ("select ta from x4 except select ia from x4", "!42846 EXCEPT could not convert type integer[] to text[]"),
        ("select n from x4 union select ta from x4", "!42804 UNION types text and text[] cannot be matched"),
        ("select ia from x4 union select id from x4", "!42804 UNION types integer[] and integer cannot be matched"),
        ("select ia from x4 union all select '{4}'", "{1,2} / {4}"),
        ("select greatest(ia, ta) from x4", "!42846 GREATEST could not convert type text[] to integer[]"),
        ("select coalesce(ia, id) from x4", "!42804 COALESCE types integer[] and integer cannot be matched"),
        ("select coalesce(ia, ba) from x4", "{1,2}"),
        ("select array[ia, ta] from x4", "!42846 ARRAY could not convert type text[] to integer[]"),
        ("values (array[1]), (array['a'::text])", "!42846 VALUES could not convert type text[] to integer[]"),
        ("select case when true then ia else ta end from x4", "!42846 CASE/WHEN could not convert type integer[] to text[]"),
        ("select case when true then ia when false then n end from x4", "!42804 CASE types integer[] and text cannot be matched"),
        ("select case ia when ta then 1 end from x4", "!42883 operator does not exist: integer[] = text[]"),
        ("select ia = 1 from x4", "!42883 operator does not exist: integer[] = integer"),
        ("select (ia, id) = (ta, id) from x4", "!42883 operator does not exist: integer[] = text[]"),
        ("select (ia, id) in (select ta, id from x4) from x4", "!42883 operator does not exist: integer[] = text[]"),
        ("select ia in (select ta from x4) from x4", "!42883 operator does not exist: integer[] = text[]"),
        ("select 1 where array[1] = array[1.5]", "!42883 operator does not exist: integer[] = numeric[]"),
        ("select array[1] || array[1.5]", "{1,1.5}"),
        ("select array[1] || 1.5", "{1,1.5}"),
        ("select array[1] || true", "!42883 operator does not exist: integer[] || boolean"),
        ("select array[true] || 'a'::text", "!42883 operator does not exist: boolean[] || text"),
        ("select array['a'] || 1", "!42883 operator does not exist: text[] || integer"),
        ("select array['a'] || 1::text", "{a,1}"),
        ("select array['a'] || '1'", "!22P02 malformed array literal: \"1\""),
        ("select 1 || array['a']", "!42883 operator does not exist: integer || text[]"),
        ("select 'a'::text || array['a']", "{a,a}"),
        ("select 'x' || array['a']", "!22P02 malformed array literal: \"x\""),
        ("select array['a'::varchar] || 'x'::char(3)", "{a,x}"),
        ("select array[1] @> 1", "!42883 operator does not exist: integer[] @> integer"),
        ("select array[1] @> array['a']", "!42883 operator does not exist: integer[] @> text[]"),
        ("select array[1::smallint] && array[1]", "!42883 operator does not exist: smallint[] && integer[]"),
        ("select array[1] = '{1}'", "t"),
        ("select array[1] = array[1]::bigint[]", "!42883 operator does not exist: integer[] = bigint[]"),
        ("select array[1] = array[]::bigint[]", "!42883 operator does not exist: integer[] = bigint[]"),
        ("select array[1] = null::bigint[]", "!42883 operator does not exist: integer[] = bigint[]"),
        ("select ia = any(array[ia]) from x4", "!42883 operator does not exist: integer[] = integer"),
        ("select array_cat(ia, ta) from x4", "!42883 function array_cat(integer[], text[]) does not exist"),
        ("select array_append(ia, 'x'::text) from x4", "!42883 function array_append(integer[], text) does not exist"),
        ("select array_append(ia, 5::bigint) from x4", "{1,2,5}"),
        ("select array_remove(ia, 'x'::text) from x4", "!42883 function array_remove(integer[], text) does not exist"),
        ("select array_position(ia, 'x'::text) from x4", "!42883 function array_position(integer[], text) does not exist"),
        ("select array_position(ia, 1::bigint) from x4", "1"),
        ("select array_replace(ia, 1, 'x'::text) from x4", "!42883 function array_replace(integer[], integer, text) does not exist"),
        ("select array_prepend('x'::text, ia) from x4", "!42883 function array_prepend(text, integer[]) does not exist"),
        ("select array_positions(ta, 1) from x4", "!42883 function array_positions(text[], integer) does not exist"),
        ("select ma = array['ok'] from x4", "!42883 operator does not exist: mood[] = text[]"),
        ("select ma || array['ok'] from x4", "!42883 operator does not exist: mood[] || text[]"),
        ("select m = 'ok'::text from x4", "!42883 operator does not exist: mood = text"),
        ("select m in ('ok', 'sad') from x4", "t"),
        ("select m in ('ok'::text) from x4", "!42883 operator does not exist: mood = text"),
        ("select m between 'ok' and 'happy'::text from x4", "!42883 operator does not exist: mood <= text"),
        ("select m::text = n from x4", "f"),
        ("select nullif(m, n) from x4", "!42883 operator does not exist: mood = text"),
        ("select greatest(m, n) from x4", "!42804 GREATEST types mood and text cannot be matched"),
        ("select m from x4 union select n from x4", "!42804 UNION types mood and text cannot be matched"),
        ("select n from x4 union select m from x4", "!42804 UNION types text and mood cannot be matched"),
        ("select m || n from x4", "oka"),
        ("select m || 'x' from x4", "okx"),
        ("select n from x4 where n = any(ma)", "!42883 operator does not exist: text = mood"),
        ("select n from x4 where m = any(ta)", "!42883 operator does not exist: mood = text"),
        ("select m from x4 where m = any(ma)", "ok"),
        ("select lower(n) = m from x4", "!42883 operator does not exist: text = mood"),
        ("select max(m) = 'ok' from x4", "t"),
        ("select ta = regexp_split_to_array('a b', ' ') from x4", "t"),
        ("select ma @> array['ok']::mood[] from x4", "t"),
        ("select ma || 'happy'::mood from x4", "{sad,ok,happy}"),
        ("select ma || 'x'::text from x4", "!42883 operator does not exist: mood[] || text"),
        ("select 'ok'::mood = 'ok'::text", "!42883 operator does not exist: mood = text"),
        ("select ma = '{sad,ok}' from x4", "t"),
        ("select (m, id) = (n, id) from x4", "!42883 operator does not exist: mood = text"),
        ("select (m, id) in (select n, id from x4) from x4", "!42883 operator does not exist: mood = text"),
        ("select (m, id) in (select m, id from x4) from x4", "t"),
        ("select m not between 'ok' and n from x4", "!42883 operator does not exist: mood > text"),
        ("select id from x4 where ia || ba @> array[1::bigint] and m = 'ok'", "1"),
        ("select ia || ba, ba || ia, ia || 1::bigint, 1 || ia, ta || 'x', ia || null, ia || '{3}' from x4", "!22P02 malformed array literal: \"x\""),
        ("select pg_typeof(x) from (values (array[1])) v(x)", "integer[]"),
        ("select pg_typeof(x) from (select array[1] as x) q", "integer[]"),
        ("select pg_typeof(case when true then array[1] else array[2::bigint] end)", "bigint[]"),
        ("select pg_typeof(case when true then ia else ba end), pg_typeof(coalesce(ia, ba)) from x4", "bigint[]|bigint[]"),
        ("select pg_typeof(x) from (select ia as x from x4 union select ba from x4) q", "bigint[]"),
        ("create temp table x5 as select m, ma, max(m) as mm, array_agg(m) as mg from x4 group by m, ma", ""),
        ("select pg_typeof(m), pg_typeof(ma), pg_typeof(mm), pg_typeof(mg) from x5", "mood|mood[]|mood|mood[]"),
        ("select attname, format_type(atttypid, atttypmod) from pg_attribute where attrelid = 'x5'::regclass and attnum > 0 order by attnum", "m|mood / ma|mood[] / mm|mood / mg|mood[]"),
        ("create table x6 (ta text[], m mood)", ""),
        ("insert into x6 values (array['1'], 'ok'), (array['2']::text[], 'sad'::mood)", ""),
        ("select ia, id from x4 union all select x.ta, 1 from x6 x", "!42846 UNION could not convert type text[] to integer[]"),
        ("select m from x4 intersect select m from x6", "ok"),
    ])
    .await;
}
