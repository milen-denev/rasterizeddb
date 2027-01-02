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
        ("create temp table xe (id int, m mood)", ""),
        ("insert into xe values (1, 'ok'), (2, 'happy'), (3, 'sad')", ""),
        ("select id, m from xe order by m", "3|sad / 1|ok / 2|happy"),
        ("select max(m), min(m) from xe", "happy|sad"),
        ("select id from xe where m > 'ok'", "2"),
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

/// Columns of `regclass` and its kin, in every storage: a name is read and
/// shown, the oid is compared and sorted by, and a rename is followed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_column_of_a_reg_type_holds_an_oid_and_shows_a_name() {
    in_order(&storages(), &[
        ("create table rr(id int);", ""),
        ("create role r12_who;", ""),
        ("create table s(id int primary key, c regclass, t regtype, p regproc, q regprocedure, r regrole, n regnamespace, w text, o oid){u};", ""),
        ("insert into s values (1,'rr','int4','int4in','lower(text)','r12_who','public'),(2,'pg_class','text','pg_sleep','now()','r12_who','pg_catalog'),(3,'0',23,'-','0',null,'2200');", ""),
        ("select id, c, t, p, q, r, n from s order by id;", "1|rr|integer|int4in|lower(text)|r12_who|public / 2|pg_class|text|pg_sleep|now()|r12_who|pg_catalog / 3|-|integer|-|-|NULL|public"),
        ("select * from (select id, c, t from s) q where id = 1;", "1|rr|integer"),
        ("insert into s(id,c) values (4,'nope');", "!42P01 relation \"nope\" does not exist"),
        ("insert into s(id,t) values (4,'nope');", "!42704 type \"nope\" does not exist"),
        ("insert into s(id,p) values (4,'nope');", "!42883 function \"nope\" does not exist"),
        ("insert into s(id,q) values (4,'nope()');", "!42883 function \"nope()\" does not exist"),
        ("insert into s(id,r) values (4,'nope');", "!42704 role \"nope\" does not exist"),
        ("insert into s(id,n) values (4,'nope');", "!3F000 schema \"nope\" does not exist"),
        ("insert into s(id,c) values (6,'rr'),(7,null);", ""),
        ("insert into s(id,c,w,o) select 8, 'rr'::regclass, 'int4'::regtype, 'int4'::regtype;", ""),
        ("insert into s(id,w,o) select 9, t, 23 from s where id = 1;", ""),
        ("select id, w, o from s where id > 7 order by id;", "8|integer|23 / 9|integer|23"),
        ("select id,c from s where c='rr'::regclass order by id;", "1|rr / 6|rr / 8|rr"),
        ("select id from s where c::text='rr' order by 1;", "1 / 6 / 8"),
        ("select id from s where c in ('rr','pg_class') order by 1;", "1 / 2 / 6 / 8"),
        ("select id from s where t = 23 order by 1;", "1 / 3"),
        ("select c || 'x', 'x' || t from s where id=1;", "rrx|xinteger"),
        ("select upper(c) from s where id=1;", "!42883 function upper(regclass) does not exist"),
        ("select upper(c::text) from s where id=1;", "RR"),
        ("select c + 1 from s where id=1;", "!42883 operator does not exist: regclass + integer"),
        ("select concat(c,'-',t) , format('%s %I',c,t), to_json(c), json_build_object('a',c) from s where id=1;", "rr-integer|rr \"integer\"|\"rr\"|{\"a\" : \"rr\"}"),
        ("select string_agg(c::text,',' order by id) from s where id<3;", "rr,pg_class"),
        ("select array_agg(c order by id) from s where id<3;", "{rr,pg_class}"),
        ("select array[c] from s where id=1;", "{rr}"),
        ("select min(t) from s;", "23"),
        ("select pg_typeof(max(t)), pg_typeof(coalesce(c,0)) from s where c='rr'::regclass group by c;", "oid|regclass"),
        ("select coalesce(c,'pg_class'::regclass), nullif(c,'rr'::regclass), greatest(c,'rr'::regclass), coalesce(r,'r12_who') from s where id=1;", "rr|NULL|rr|r12_who"),
        ("select case when id=1 then c else 'pg_class' end from s where id<3 order by id;", "rr / pg_class"),
        ("select count(c), count(distinct c) from s;", "5|3"),
        ("select c, count(*) from s group by c having c = 'rr'::regclass;", "rr|3"),
        ("select distinct t from s where t is not null order by t;", "integer / text"),
        ("select t from s where id < 4 union select 'bool' order by 1;", "boolean / integer / text"),
        ("select t from s where id < 4 union all select o from s where id = 8 order by 1;", "integer / integer / integer / text"),
        ("update s set c='pg_type' where id=2 returning c, id;", "pg_type|2"),
        ("update s set c='nope' where id=2;", "!42P01 relation \"nope\" does not exist"),
        ("update s set t = 25, w = c where id = 2 returning t, w;", "text|pg_type"),
        ("insert into s(id,c) values (1,'rr') on conflict (id) do update set c = excluded.c, t = 'bool' returning c, t;", "rr|boolean"),
        ("merge into s using (values (1, 'x'), (20, 'y')) v(k, x) on s.id = v.k when matched then update set t = 'int8' when not matched then insert (id, c) values (v.k, 'rr');", ""),
        ("select id, c, t from s where id in (1, 20) order by id;", "1|rr|bigint / 20|rr|NULL"),
        ("delete from s where c = 'pg_type'::regclass returning id, c;", "2|pg_type"),
        ("select attname, atttypid::regtype, attlen, format_type(atttypid,atttypmod) from pg_attribute where attrelid='s'::regclass and attnum in (2, 3, 4, 5, 6, 7) order by attnum;", "c|regclass|4|regclass / t|regtype|4|regtype / p|regproc|4|regproc / q|regprocedure|4|regprocedure / r|regrole|4|regrole / n|regnamespace|4|regnamespace"),
        ("select column_name, data_type, udt_name from information_schema.columns where table_name='s' and column_name in ('c', 'r') order by ordinal_position;", "c|regclass|regclass / r|regrole|regrole"),
        ("create table s2 as select id, c, t as ty, 'rr'::regclass as d, o::regtype as e, 'x'::text as f from s where id in (1, 8);", ""),
        ("select id, c, ty, d, e, f from s2 order by id;", "1|rr|bigint|rr|NULL|x / 8|rr|NULL|rr|integer|x"),
        ("select attname, format_type(atttypid,atttypmod) from pg_attribute where attrelid='s2'::regclass and attnum > 0 order by attnum;", "id|integer / c|regclass / ty|regtype / d|regclass / e|regtype / f|text"),
        ("alter table rr rename to rr2;", ""),
        ("select id, c from s where c is not null and id <> 3 order by id;", "1|rr2 / 6|rr2 / 8|rr2 / 20|rr2"),
        ("select id from s where c = 'rr2'::regclass order by id;", "1 / 6 / 8 / 20"),
        ("create table ix(a int primary key, b int);", ""),
        ("create index ix_b on ix(b);", ""),
        ("create index ix_e on ix((a + b));", ""),
        ("insert into s(id,c) values (30,'ix_b'),(31,'ix_pkey'),(32,'ix_e');", ""),
        ("alter index ix_b rename to ix_c;", ""),
        ("alter index ix_e rename to ix_f;", ""),
        ("alter table ix rename constraint ix_pkey to ix_key;", ""),
        ("select id, c from s where id in (30, 31, 32) order by id;", "30|ix_c / 31|ix_key / 32|ix_f"),
        ("alter table ix rename to iy;", ""),
        ("select id, c from s where id in (30, 31, 32) order by id;", "30|ix_c / 31|ix_key / 32|ix_f"),
        ("drop table iy;", ""),
        ("create table s3(a bigint){u};", ""),
        ("insert into s3 values ('rr2'::regclass::oid), (5000000000);", ""),
        ("alter table s3 alter column a type regclass;", "!22003 OID out of range"),
        ("drop table s;", ""),
        ("drop table s2;", ""),
        ("drop table s3;", ""),
        ("drop table rr2;", ""),
        ("drop role r12_who;", ""),
    ])
    .await;
}

/// What such a column does not do here: each is refused, and says so.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn what_a_column_of_a_reg_type_does_not_do_is_refused() {
    let db = db().await;
    let mut s = session(&db);
    q(&db, &mut s, "create table s (id int primary key, c regclass, w text)").await;
    q(&db, &mut s, "insert into s values (1, 'pg_class', 'a')").await;
    for sql in [
        "create table a (c regclass[])",
        "create table a (c regoper)",
        "create table a (c regclass, check (c::text <> 'x'))",
        "create table a (c regclass, t text generated always as (c::text) stored)",
        "alter table s alter column w type text using c || w",
        "insert into s (id, w) select id + 1, x.* from (select c from s) x",
    ] {
        let got = said(q(&db, &mut s, sql).await);
        assert!(got.starts_with('!'), "{sql}: {got}");
    }
    let copied = said(q(&db, &mut s, "select c, w from s").await);
    assert_eq!(copied, "pg_class|a");
}

/// A dump's `COPY` writes the names of such a column, and reads them back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_column_of_a_reg_type_is_copied_by_name() {
    for using in storages() {
        let db = db().await;
        let mut s = session(&db);
        let columns = "(id int primary key, c regclass, t regtype, p regproc)";
        q(&db, &mut s, "create table rr (id int)").await;
        q(&db, &mut s, &format!("create table s {columns}{using}")).await;
        q(&db, &mut s, &format!("create table s2 {columns}{using}")).await;
        let copied = super::engine_bug_tests::copy_in(&db, &mut s, "s", "1\trr\tint4\tnow\n2\t0\t\\N\t-\n").await;
        assert_eq!(copied.as_deref(), Ok("COPY 2"), "{using}");
        let expected = ["1\trr\tinteger\tnow", "2\t-\t\\N\t-"];
        for sql in ["copy s to stdout", "copy s (id, c, t, p) to stdout", "copy (select * from s) to stdout"] {
            let (_, mut lines, ended) = super::result_stream_tests::copy_out(&db, &mut s, sql).await;
            lines.sort();
            assert_eq!((ended.as_deref(), lines.as_slice()), (Ok("COPY 2"), &expected.map(String::from)[..]), "{using} {sql}");
        }
        let again = format!("{}\n", expected.join("\n"));
        assert_eq!(super::engine_bug_tests::copy_in(&db, &mut s, "s2", &again).await.as_deref(), Ok("COPY 2"), "{using}");
        let same = said(q(&db, &mut s, "select count(*) from s join s2 on s.id = s2.id and s.c = s2.c and s.p = s2.p").await);
        assert_eq!(same, "2", "{using}");
        let refused = super::engine_bug_tests::copy_in(&db, &mut s, "s", "3\tnope\t\\N\t\\N\n").await;
        assert!(refused.is_err(), "{using}");
    }
}
