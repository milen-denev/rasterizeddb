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

/// A `regtype` and its kin sorted in a grouped query, a `DISTINCT` one and a
/// set operation, by the oid; and the casts to an operator, a collation and a
/// text search dictionary.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reg_values_are_sorted_by_their_oids_and_named() {
    in_order(&[""], &[
        ("create table rr(id int, o oid, s text);", ""),
        ("insert into rr values (1,25,'a'),(2,23,'b'),(3,16,'c'),(4,25,'d'),(5,null,'e');", ""),
        ("select o::regtype, count(*) from rr group by o::regtype order by 1;", "boolean|1 / integer|1 / text|2 / NULL|1"),
        ("select o::regtype as n, count(*) from rr group by n order by n desc nulls last limit 2;", "text|2 / integer|1"),
        ("select o::regtype, max(s) from rr group by 1 order by count(*) desc, o::regtype;", "text|d / boolean|c / integer|b / NULL|e"),
        ("select distinct o::regtype from rr order by 1 desc;", "NULL / text / integer / boolean"),
        ("select o::regtype from rr union select 'numeric'::regtype order by 1 limit 3;", "boolean / integer / text"),
        ("select 'numeric'::regtype as a union select 'int4'::regtype order by a;", "integer / numeric"),
        ("select c from (select o::regtype as c from rr) q order by c;", "boolean / integer / text / text / NULL"),
        ("select c, count(*) from (select o::regtype as c from rr) q group by c order by c;", "boolean|1 / integer|1 / text|2 / NULL|1"),
        ("select n from (select o::regtype as n from rr order by n limit 2) q;", "boolean / integer"),
        ("select c from (select 'int4'::regtype as c union all select 'bool'::regtype) q order by c;", "boolean / integer"),
        ("select 96::regoper, 96::regoperator, '||/'::regoper, '=(int4, int4)'::regoperator, 0::regoper, 0::regoperator, 0::regcollation, 0::regdictionary;", "pg_catalog.=|=(integer,integer)|||/|=(integer,integer)|0|0|-|-"),
        ("select '=(int4,int4)'::regoperator::oid, 'simple'::regdictionary::oid, '\"C\"'::regcollation::oid;", "96|3765|950"),
        ("select '='::regoper;", "!42725 more than one operator named ="),
        ("select '!!='::regoper;", "!42883 operator does not exist: !!="),
        ("select '=(int4,json)'::regoperator;", "!42883 operator does not exist: =(int4,json)"),
        ("select '=(int4)'::regoperator;", "!42P02 missing argument"),
        ("select '='::regoperator;", "!22P02 expected a left parenthesis"),
        ("select 'nosuch'::regcollation;", "!42704 collation \"nosuch\" for encoding \"UTF8\" does not exist"),
        ("select 'nosuch'::regdictionary;", "!42704 text search dictionary \"nosuch\" does not exist"),
        ("select to_regoper('='), to_regoper('||/'), to_regoperator('=(int4,int4)'), to_regoperator('=(int4,json)'), to_regcollation('\"POSIX\"'), to_regcollation('nosuch');", "NULL|||/|=(integer,integer)|NULL|\"POSIX\"|NULL"),
        ("select pg_typeof('=(int4,int4)'::regoperator), pg_typeof('\"C\"'::regcollation), pg_typeof('simple'::regdictionary);", "regoperator|regcollation|regdictionary"),
        ("select collname from pg_collation where oid = '\"C\"'::regcollation;", "C"),
        ("select 'public'::regnamespace union select 'pg_catalog'::regnamespace order by 1;", "pg_catalog / public"),
        ("select c from (select 'public'::regnamespace as c) q;", "public"),
        ("select c from (select '||/'::regoper as c, '\"C\"'::regcollation as d) q;", "||/"),
        ("select proargtypes::regtype[], proargtypes::regtype[]::text from pg_proc where oid = 65;", "[0:1]={integer,integer}|[0:1]={integer,integer}"),
        ("select array_to_string(proargtypes::regtype[], ', ') from pg_proc where oid = 65;", "integer, integer"),
        ("select oid::regoperator, oprcode::regprocedure, oprcode from pg_operator where oid = 96;", "=(integer,integer)|int4eq(integer,integer)|int4eq"),
        ("drop table rr;", ""),
    ]).await;
}

/// PostgreSQL's own functions and operators are listed, and a type's or an
/// operator's function is told by its oid.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_built_in_functions_and_operators_are_listed() {
    in_order(&[""], &[
        ("select oid::regprocedure from pg_proc where proname = 'abs' order by oid;", "abs(real) / abs(double precision) / abs(bigint) / abs(integer) / abs(smallint) / abs(numeric)"),
        ("select p.oid, p.proname from pg_type t join pg_proc p on p.oid = t.typinput where t.typname = 'int4';", "42|int4in"),
        ("select t.typname from pg_type t join pg_proc p on p.oid = t.typreceive where p.proname = 'int4recv';", "int4"),
        ("select typinput::oid, typoutput::regproc::oid, typreceive, typsend from pg_type where typname = '_int4';", "750|751|array_recv|array_send"),
        ("select typname from pg_type where typinput = 42;", "int4"),
        ("select typname from pg_type where typinput = 'int4in'::regproc;", "int4"),
        ("select typname from pg_type where typinput::oid in (42, 38) order by oid;", "int2 / int4"),
        ("select oprname, oprleft::regtype, oprright::regtype, oprresult::regtype from pg_operator where oprcode = 'int4eq'::regproc;", "=|integer|integer|boolean"),
        ("select oid::regoperator from pg_operator where oprcode = 'int4eq(int4,int4)'::regprocedure;", "=(integer,integer)"),
        ("select oid::regoperator from pg_operator where oprcode = 65;", "=(integer,integer)"),
        ("select o.oid::regoperator, p.proname from pg_operator o join pg_proc p on p.oid = o.oprcode where o.oid in (96, 98) order by o.oid;", "=(integer,integer)|int4eq / =(text,text)|texteq"),
        ("select count(*) from pg_proc where oid in (select typinput from pg_type where typname in ('int4', 'text'));", "2"),
        ("select oprcom::regoperator, oprnegate::regoperator, oprcanhash, oprcanmerge, oprrest, oprjoin from pg_operator where oid = 97;", ">(integer,integer)|>=(integer,integer)|f|f|scalarltsel|scalarltjoinsel"),
        ("select proname, pronargs, provolatile, proisstrict, prorettype::regtype, prosrc, prokind, proretset from pg_proc where oid = 1299;", "now|0|s|t|timestamp with time zone|now|f|f"),
        ("select pg_get_function_arguments(oid), pg_get_function_result(oid), pg_get_function_identity_arguments(oid) from pg_proc where oid = 3078;", "sequence_oid oid, OUT start_value bigint, OUT minimum_value bigint, OUT maximum_value bigint, OUT increment bigint, OUT cycle_option boolean, OUT cache_size bigint, OUT data_type oid|record|sequence_oid oid, OUT start_value bigint, OUT minimum_value bigint, OUT maximum_value bigint, OUT increment bigint, OUT cycle_option boolean, OUT cache_size bigint, OUT data_type oid"),
        ("select pg_get_function_arguments(oid), pg_get_function_result(oid) from pg_proc where oid in (1067, 3972, 1371) order by oid;", "integer, integer|SETOF integer / OUT locktype text, OUT database oid, OUT relation oid, OUT page integer, OUT tuple smallint, OUT virtualxid text, OUT transactionid xid, OUT classid oid, OUT objid oid, OUT objsubid smallint, OUT virtualtransaction text, OUT pid integer, OUT mode text, OUT granted boolean, OUT fastpath boolean, OUT waitstart timestamp with time zone|SETOF record / double precision ORDER BY anyelement|anyelement"),
        ("select proargtypes, proargmodes, proargnames, proallargtypes::regtype[], pronargdefaults from pg_proc where oid = 3078;", "26|{i,o,o,o,o,o,o,o}|{sequence_oid,start_value,minimum_value,maximum_value,increment,cycle_option,cache_size,data_type}|{oid,bigint,bigint,bigint,bigint,boolean,bigint,oid}|0"),
        ("select count(*) from pg_proc p join pg_namespace n on n.oid = p.pronamespace where n.nspname = 'pg_catalog' and p.proname = 'now';", "1"),
        ("select count(*) from pg_proc where proname = 'nosuch';", "0"),
        ("select typinput::regprocedure from pg_type where typname = 'text';", "textin(cstring)"),
        ("select count(*) > 3000 from pg_proc;", "t"),
        ("select oprname, count(*) from pg_operator where oprname in ('||', '@>') group by 1 order by 1;", "@>|17 / |||11"),
        ("select q.typname from (select typname, typinput from pg_type) q where q.typinput = 42;", "int4"),
        ("create function own_add(a int, b int) returns int language sql as 'select a + b'", ""),
        ("select proname, pg_get_function_arguments(oid) from pg_proc where proname = 'own_add'", "own_add|a integer, b integer"),
        ("select count(*) from pg_proc p left join pg_namespace n on n.oid = p.pronamespace where n.nspname <> 'pg_catalog' and n.nspname <> 'information_schema'", "1"),
    ])
    .await;
}
