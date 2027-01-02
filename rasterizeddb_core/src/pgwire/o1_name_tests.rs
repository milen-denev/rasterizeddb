//! Which function, constraint and right a name means, and how the catalogues
//! print what is made of them. Every answer is PostgreSQL 18's.

use super::k1_function_tests::agree;

/// `EXCLUDE … DEFERRABLE` is checked as the statement ends, and at COMMIT where it
/// is deferred.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_exclusion_constraint_waits_as_a_key_does() {
    agree(&[
        ("create table ex(id int, a int4range, constraint x exclude using gist (a with &&) deferrable initially deferred)", &[]),
        ("begin", &[]),
        ("insert into ex values (1,'[1,5)')", &[]),
        ("insert into ex values (2,'[2,6)')", &[]),
        ("commit", &["!23P01"]),
        ("select count(*) from ex", &["0"]),
        ("begin", &[]),
        ("insert into ex values (1,'[1,5)')", &[]),
        ("insert into ex values (2,'[2,6)')", &[]),
        ("delete from ex where id = 1", &[]),
        ("commit", &[]),
        ("select * from ex", &["2,[2,6)"]),
        ("begin", &[]),
        ("insert into ex values (3,'[1,4)')", &[]),
        ("set constraints x immediate", &["!23P01"]),
        ("rollback", &[]),
        ("insert into ex values (3,'[1,4)')", &["!23P01"]),
        ("begin", &[]),
        ("insert into ex values (3,'[1,4)')", &[]),
        ("update ex set a = '[10,12)' where id = 3", &[]),
        ("commit", &[]),
        ("select * from ex order by id", &["2,[2,6)", "3,[10,12)"]),
        ("insert into ex values (4, '[20,21)') on conflict do nothing", &["!55000"]),
        ("select pg_get_constraintdef(oid), condeferrable, condeferred from pg_constraint where conrelid = 'ex'::regclass", &["EXCLUDE USING gist (a WITH &&) DEFERRABLE INITIALLY DEFERRED,t,t"]),
        ("create table ey(id int, room int, a int4range, constraint y exclude using gist (room with =, a with &&) where (room > 0) deferrable)", &[]),
        ("insert into ey values (1,1,'[1,3)'), (2,1,'[3,5)'), (3,1,'[5,7)')", &[]),
        ("update ey set a = int4range(lower(a)+1, upper(a)+1)", &[]),
        ("select * from ey order by id", &["1,1,[2,4)", "2,1,[4,6)", "3,1,[6,8)"]),
        ("update ey set a = int4range(lower(a)+1, upper(a)+2)", &["!23P01"]),
        ("insert into ey values (4,1,'[1,4)')", &["!23P01"]),
        ("begin", &[]),
        ("set constraints y deferred", &[]),
        ("insert into ey values (4,1,'[1,4)')", &[]),
        ("update ey set room = 0 where id = 4", &[]),
        ("commit", &[]),
        ("select * from ey where id = 4", &["4,0,[1,4)"]),
        ("select pg_get_constraintdef(oid), condeferrable, condeferred from pg_constraint where conrelid = 'ey'::regclass", &["EXCLUDE USING gist (room WITH =, a WITH &&) WHERE ((room > 0)) DEFERRABLE,t,f"]),
        ("create table ez(a int, constraint z exclude using gist (a with <>) deferrable initially deferred)", &[]),
        ("begin", &[]),
        ("insert into ez values (1)", &[]),
        ("insert into ez values (2)", &[]),
        ("commit", &["!23P01"]),
        ("begin", &[]),
        ("insert into ez values (1)", &[]),
        ("insert into ez values (2)", &[]),
        ("delete from ez where a = 2", &[]),
        ("commit", &[]),
        ("select * from ez", &["1"]),
        ("create table e0(a int4range, exclude using gist (a with &&) not deferrable initially deferred)", &["!42601"]),
        ("alter table ex drop constraint x", &[]),
        ("alter table ex add constraint x2 exclude using gist (a with &&) deferrable", &[]),
        ("select conname, condeferrable, condeferred from pg_constraint where conrelid = 'ex'::regclass", &["x2,t,f"]),
    ])
    .await;
}

/// `GET DIAGNOSTICS … = PG_CONTEXT`: the bodies under way, the innermost first.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_body_tells_where_it_was_called() {
    agree(&[
        ("create function pc(x int) returns text language plpgsql as $$\ndeclare a text;\nbegin\n  get diagnostics a = pg_context;\n  return a;\nend $$", &[]),
        ("select pc(1)", &["PL/pgSQL function pc(integer) line 4 at GET DIAGNOSTICS"]),
        ("create function pc2(x int) returns text language plpgsql as $$\ndeclare b text;\nbegin\n  if x > 0 then\n    b := pc(x);\n  end if;\n  return b;\nend $$", &[]),
        ("select pc2(1)", &["PL/pgSQL function pc(integer) line 4 at GET DIAGNOSTICS", "PL/pgSQL function pc2(integer) line 5 at assignment"]),
        ("create function pc3() returns text language plpgsql as $$\ndeclare b text;\nbegin\n  select pc2(1) into b;\n  return b;\nend $$", &[]),
        ("select pc3()", &["PL/pgSQL function pc(integer) line 4 at GET DIAGNOSTICS", "PL/pgSQL function pc2(integer) line 5 at assignment", "SQL statement \"select pc2(1)\"", "PL/pgSQL function pc3() line 4 at SQL statement"]),
        ("select pc(1)", &["PL/pgSQL function pc(integer) line 4 at GET DIAGNOSTICS"]),
        ("create function pcs() returns text language plpgsql as $$\ndeclare a text;\nbegin\n  get stacked diagnostics a = pg_context;\n  return a;\nend $$", &[]),
    ])
    .await;
}

/// `1/0` in `x + 1/0` is worked out ahead of the row, and `x * 1/0` is not.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_division_of_constants_tells_its_expression() {
    agree(&[
        ("create function ctx(q text) returns text language plpgsql as $$ declare c text; begin\n  execute q; return '-';\nexception when others then get stacked diagnostics c = pg_exception_context; return c; end $$", &[]),
        ("create function y1(x int) returns int language plpgsql as $$ declare a int; begin a := x + 1/0; return a; end $$", &[]),
        ("create function y2(x int) returns int language plpgsql as $$ begin if x > 5 then return 1; end if; return x + 1/0; end $$", &[]),
        ("create function y3(x int) returns int language plpgsql as $$ declare a int; begin a := x * 1/0; return a; end $$", &[]),
        ("create function y4(x int) returns int language plpgsql as $$ declare a int; begin a := (4 * 2 % 0) - x; return a; end $$", &[]),
        ("select ctx('select y1(3)')", &["PL/pgSQL assignment \"a := x + 1/0\"\nPL/pgSQL function y1(integer) line 1 at assignment\nSQL statement \"select y1(3)\"\nPL/pgSQL function ctx(text) line 2 at EXECUTE"]),
        ("select ctx('select y2(3)')", &["PL/pgSQL expression \"x + 1/0\"\nPL/pgSQL function y2(integer) line 1 at RETURN\nSQL statement \"select y2(3)\"\nPL/pgSQL function ctx(text) line 2 at EXECUTE"]),
        ("select ctx('select y3(3)')", &["PL/pgSQL function y3(integer) line 1 at assignment\nSQL statement \"select y3(3)\"\nPL/pgSQL function ctx(text) line 2 at EXECUTE"]),
        ("select ctx('select y4(3)')", &["PL/pgSQL assignment \"a := (4 * 2 % 0) - x\"\nPL/pgSQL function y4(integer) line 1 at assignment\nSQL statement \"select y4(3)\"\nPL/pgSQL function ctx(text) line 2 at EXECUTE"]),
    ])
    .await;
}

/// A body whose last block has no END, or more after it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_body_that_does_not_end_is_refused_where_it_is_written() {
    agree(&[
        ("create function b1() returns int language plpgsql as 'begin return 1 end'", &["!42601"]),
        ("create function b1() returns int language plpgsql as 'begin return 1 end;'", &["!42601"]),
        ("create function b1() returns int language plpgsql as 'begin return 1;'", &["!42601"]),
        ("create function b1() returns int language plpgsql as 'begin return 1; end loop;'", &["!42601"]),
        ("create function b1() returns int language plpgsql as 'begin begin return 1; end'", &["!42601"]),
        ("create function b1() returns int language plpgsql as 'begin return 1; end; return 2;'", &["!42601"]),
        ("create function b1() returns int language plpgsql as 'begin perform 1 end; return 1; end'", &[]),
        ("create function b2() returns int language plpgsql as '<<b>> begin return 1; exception when others then return 2; end b;'", &[]),
        ("create function b3() returns int language plpgsql as 'begin if true then return case when true then 1 else 2 end; end if; end'", &[]),
        ("create function b4() returns int language plpgsql as 'begin begin end; return 3; end'", &[]),
        ("select b1(), b2(), b3(), b4()", &["1,1,1,3"]),
    ])
    .await;
}

/// `ALIAS FOR $0`, which only a function of a polymorphic result has.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_result_of_a_polymorphic_function_has_a_name() {
    agree(&[
        ("create function r1(x anyelement) returns anyelement language plpgsql as $$ declare a alias for $0; begin a := x; return a; end $$", &[]),
        ("select r1(5), r1('q'::text)", &["5,q"]),
        ("create function r2(x anyelement, y anyelement) returns anyarray language plpgsql as $$ declare a alias for $0; b alias for a; begin b := array[y, x]; return a; end $$", &[]),
        ("select r2(5, 6)", &["{6,5}"]),
        ("create function r3(x int) returns int language plpgsql as $$ declare a alias for $0; begin return 1; end $$", &["!42704"]),
    ])
    .await;
}

/// A declaration, a view and a policy call the function that their call meant
/// when it was written, also where another of its name is made later.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_is_kept_calls_the_function_it_was_made_with() {
    agree(&[
        ("create type mood as enum ('sad', 'ok')", &[]),
        ("create function k(int) returns text language sql immutable as $$select 'int'$$", &[]),
        ("create function k(text) returns text language sql immutable as $$select 'text'$$", &[]),
        ("create function k(mood) returns text language sql immutable as $$select 'mood'$$", &[]),
        ("create table kt(a int, b text, m mood, ga text generated always as (k(a)) stored, gb text generated always as (k(b)) stored, gm text generated always as (k(m)) stored, da text default k(1), db text default k('x'::text), check (k(a) = 'int'), check (k(b) <> 'int'))", &[]),
        ("insert into kt(a, b, m) values (1, 'x', 'ok')", &[]),
        ("select ga, gb, gm, da, db from kt", &["int,text,mood,int,text"]),
        ("alter table kt add column gc text generated always as (k(b) || k(a)) stored", &[]),
        ("alter table kt add constraint kc check (k(b) = 'text')", &[]),
        ("create unique index ku on kt ((k(b)), a)", &[]),
        ("insert into kt(a, b) values (1, 'y')", &["!23505"]),
        ("create view kv as select k(a) as x, k(b) as y, k(m) from kt", &[]),
        ("create function k(numeric) returns text language sql immutable as $$select 'numeric'$$", &[]),
        ("create function k(varchar) returns text language sql immutable as $$select 'varchar'$$", &[]),
        ("insert into kt(a, b) values (2, 'y')", &[]),
        ("select ga, gb, gm, da, db, gc from kt where a = 2", &["int,text,mood,int,text,textint"]),
        ("select * from kv where x = 'int' order by 3", &["int,text,mood", "int,text,mood"]),
        ("select pg_get_expr(adbin, adrelid) from pg_attrdef where adrelid = 'kt'::regclass order by adnum limit 3", &["k(a)", "k(b)", "k(m)"]),
        ("drop function k(numeric)", &[]),
        ("drop function k(text)", &["!2BP01"]),
        ("drop function k(int)", &["!2BP01"]),
        ("drop function k(mood)", &["!2BP01"]),
        ("drop view kv", &[]),
        ("drop function k(mood)", &["!2BP01"]),
        ("drop function k(int) cascade", &[]),
        ("select column_name from information_schema.columns where table_name = 'kt' order by ordinal_position", &["a", "b", "m", "gb", "gm", "da", "db"]),
        ("insert into kt(a, b) values (1, 'x')", &["!23505"]),
        ("select a, b, gb, da, db from kt where a = 1 order by b", &["1,x,text,int,text"]),
    ])
    .await;
}

/// Wherever the call stands: in a condition, a sort, a view, an index of some
/// rows, a policy, a new type's value, over a temporary table.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_function_is_told_wherever_it_is_called() {
    agree(&[
        ("create type mood as enum ('sad', 'ok')", &[]),
        ("create table wt(a int, b text, m mood, v varchar(5))", &[]),
        ("insert into wt values (1, 'x', 'ok', 'q'), (2, 'y', 'sad', 'r')", &[]),
        ("create function wf(int) returns text language sql immutable as $$select 'int'$$", &[]),
        ("create function wf(numeric) returns text language sql immutable as $$select 'numeric'$$", &[]),
        ("create function wf(text) returns text language sql immutable as $$select 'text'$$", &[]),
        ("create function wf(mood) returns text language sql immutable as $$select 'mood'$$", &[]),
        ("create function wg(mood) returns mood language sql immutable as $$select $1$$", &[]),
        ("select a from wt where wf(m) = 'mood' and wf(v) = 'text' order by wf(m), a", &["1", "2"]),
        ("select x.a from wt x join wt y on wf(x.m) = 'mood' and x.a = y.a order by 1", &["1", "2"]),
        ("select wf(m), count(*) from wt group by wf(m) having wf(max(m)) = 'mood'", &["mood,2"]),
        ("select wf(mode() within group (order by m)), wf(enum_first(null::mood)), wf(coalesce(wg('ok'), 'sad')) from wt", &["mood,mood,mood"]),
        (
            "select wf(percentile_disc(0.5) within group (order by m desc)), wf(mode() within group (order by v)), \
             wf(mode() within group (order by a)) from wt",
            &["mood,text,int"],
        ),
        ("with r as (select wg(m) from wt) select wf(wg) from r", &["mood", "mood"]),
        ("update wt set b = wf(m) where wf(m) = 'mood' and a = 2", &[]),
        ("select b from wt where a = 2", &["mood"]),
        ("create view wv as with c as (select max(m) as z, a + 1.5 as n from wt group by a) select wf(z), wf(n) as n from c", &[]),
        ("select * from wv", &["mood,numeric", "mood,numeric"]),
        ("create view ww(p, q) as select wf(m), wf(a) from wt where wf(m) = 'mood'", &[]),
        ("select * from ww", &["mood,int", "mood,int"]),
        ("create materialized view wm as select wf(m) as x, wf(a) as y from wt", &[]),
        ("select * from wm", &["mood,int", "mood,int"]),
        ("create unique index wi on wt (v) where wf(m) = 'mood' and wf(a) = 'int'", &[]),
        ("insert into wt values (3, 'x', 'ok', 'q')", &["!23505"]),
        ("alter table wt alter column b type text using wf(m) || wf(a) || array_to_string(array[wf(b), wf(v)], '-')", &[]),
        ("select b from wt order by a", &["moodinttext-text", "moodinttext-text"]),
        ("create temp table wq(id int, m mood)", &[]),
        ("insert into wq values (1, 'ok')", &[]),
        ("select wf(x), wf(m) from (select id + 1.5 as x, m from wq) q", &["numeric,mood"]),
        ("create temp view wtv as select wf(m), wf(id) as i from wq", &[]),
        ("select * from wtv", &["mood,int"]),
        ("drop view wtv", &[]),
        ("drop table wq", &[]),
        ("create role o1_wr", &[]),
        ("grant select on wt to o1_wr", &[]),
        ("alter table wt enable row level security", &[]),
        ("create policy wp on wt using (wf(a) = 'int' and wf(m) = 'mood' and wf(coalesce(m, 'ok')) = 'mood')", &[]),
        ("set role o1_wr", &[]),
        ("select a from wt order by 1", &["1", "2"]),
        ("reset role", &[]),
        ("alter policy wp on wt using (wf(a) = 'text')", &[]),
        ("set role o1_wr", &[]),
        ("select a from wt order by 1", &[]),
        ("reset role", &[]),
        ("drop materialized view wm", &[]),
        ("drop view ww, wv", &[]),
        ("drop table wt", &[]),
        ("drop role o1_wr", &[]),
    ])
    .await;
}

/// In what a write sets, in its condition and in what it gives back, with no
/// type of a client's in the database and in one with an enum.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_function_is_told_in_a_write() {
    let columnar = if cfg!(feature = "columnar") { " using columnar" } else { "" };
    let column_only = if cfg!(feature = "columnar") { " using column_only" } else { "" };
    for with_an_enum in [false, true] {
        for (t, kind) in [("sh", ""), ("sc", columnar), ("so", column_only), ("sp", " partition by range (a)"), ("st", "")] {
            let made = format!("create {}table {t}(a int, b text){kind}", if t == "st" { "temp " } else { "" });
            let sql = |text: &str| text.replace("$t", t);
            let mut cases: Vec<(String, &[&str])> = Vec::new();
            if with_an_enum {
                cases.push(("create type mood as enum ('sad', 'ok')".to_string(), &[]));
                cases.push(("create function sf(mood) returns text language sql immutable as $$select 'mood'$$".to_string(), &[]));
            }
            cases.push(("create function sf(int) returns text language sql immutable as $$select 'int'$$".to_string(), &[]));
            cases.push(("create function sf(text) returns text language sql immutable as $$select 'text'$$".to_string(), &[]));
            cases.push((made, &[]));
            if t == "sp" {
                cases.push(("create table sp1 partition of sp for values from (0) to (100)".to_string(), &[]));
            }
            let rest: &[(&str, &[&str])] = &[
                ("insert into $t values (1, 'x'), (2, 'y'), (3, 'z')", &[]),
                ("delete from $t where sf(a) = 'text'", &[]),
                ("select a, b from $t order by a", &["1,x", "2,y", "3,z"]),
                ("update $t set b = sf(a) || sf(b) where sf(a) = 'int' and a < 3", &[]),
                ("select a, b from $t order by a", &["1,inttext", "2,inttext", "3,z"]),
                ("update $t as r set b = sf(r.a + 1) where sf(r.b) = 'text' and r.a = 3", &[]),
                ("select a, b from $t order by a", &["1,inttext", "2,inttext", "3,int"]),
                ("delete from $t where sf(a) = 'int' and a > 1 returning sf(a), sf(b)", &["int,text", "int,text"]),
                ("select a from $t order by a", &["1"]),
            ];
            cases.extend(rest.iter().map(|(text, rows)| (sql(text), *rows)));
            let cases: Vec<(&str, &[&str])> = cases.iter().map(|(text, rows)| (text.as_str(), *rows)).collect();
            agree(&cases).await;
        }
    }
}

/// One made with the only function of its name, and another made afterwards.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_call_of_the_only_function_stays_with_it() {
    agree(&[
        ("create function s(int) returns text language sql immutable as $$select 'int'$$", &[]),
        ("create table st(a bigint, b int, v text default s(3), c text generated always as (s(b)) stored)", &[]),
        ("create view sv as select s(b) from st", &[]),
        ("create function s(bigint) returns text language sql immutable as $$select 'bigint'$$", &[]),
        ("create function s(text) returns text language sql immutable as $$select 'text'$$", &[]),
        ("insert into st(a, b) values (1, 2)", &[]),
        ("select v, c from st", &["int,int"]),
        ("select * from sv", &["int"]),
        ("create or replace function s(int) returns text language sql immutable as $$select 'int2'$$", &[]),
        ("insert into st(a, b) values (2, 2)", &[]),
        ("select v, c from st where a = 2", &["int2,int2"]),
        ("drop function s(text)", &[]),
        ("drop function s(bigint)", &[]),
        ("drop function s(int)", &["!2BP01"]),
        ("drop function s(int) cascade", &[]),
        ("select column_name, column_default from information_schema.columns where table_name = 'st'", &["a,NULL", "b,NULL", "v,NULL"]),
    ])
    .await;
}

/// A directory in which a call is kept by its signature is not opened by an
/// older release, which has no function of that name; one with functions told
/// apart by their number of arguments alone stays one that it opens.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_call_kept_by_its_signature_marks_the_directory() {
    use super::{feature_round_tests::ok, owner_tests::session};
    use crate::core::database::{Database, incompat};
    crate::replication::test_support::init_globals();
    for (n, kept) in [
        "create view nv as select nf(a) from nt",
        "create policy np on nt using (nf(a) = 'int')",
        "alter table nt add constraint nc check (nf(a) = 'int')",
        "create unique index ni on nt ((nf(a)))",
        "create view nw as select ng(a) from nt",
    ]
    .into_iter()
    .enumerate()
    {
        let dir = tempfile::tempdir().unwrap();
        let db = rclite::Arc::new(Database::new_named(&dir.path().to_string_lossy(), false, "calls").await);
        let marked = || incompat::flags(dir.path()).unwrap().iter().any(|f| f == incompat::NAMED_CALLS_V1);
        let mut s = session(&db);
        ok(&db, &mut s, "create table nt(a int)").await;
        ok(&db, &mut s, "create function nf(int) returns text language sql immutable as $$select 'int'$$").await;
        ok(&db, &mut s, "create function ng(int) returns text language sql immutable as $$select 'int'$$").await;
        ok(&db, &mut s, "create view plain as select nf(1)").await;
        ok(&db, &mut s, "alter table nt add constraint np check (ng(a) = 'int')").await;
        assert!(!marked(), "{kept}");
        if n < 4 {
            ok(&db, &mut s, "drop view plain").await;
            ok(&db, &mut s, "create function nf(text) returns text language sql immutable as $$select 'text'$$").await;
            assert!(!marked(), "{kept}");
        }
        ok(&db, &mut s, kept).await;
        if n == 4 {
            assert!(!marked());
            // Kept by its name alone until now.
            ok(&db, &mut s, "create function ng(text) returns text language sql immutable as $$select 'text'$$").await;
        }
        assert!(marked(), "{kept}");
    }
}

/// GRANT, REVOKE and COMMENT name one function of several by its types, and a
/// write asks for the right to the one that is called.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_right_is_that_of_the_function_meant() {
    use crate::core::cancel::{VIEWER, Viewer};
    // (`COMMENT ON` asks the role of a session a client opened.)
    let login = Viewer { user: "rasterized".to_string(), superuser: true };
    let cases: &[(&str, &[&str])] = &[
        ("create role o1_ru", &[]),
        ("create function r2(int) returns int language sql immutable as 'select $1'", &[]),
        ("create function r2(text) returns int language sql immutable as 'select 2'", &[]),
        ("grant execute on function r2 to o1_ru", &["!42725"]),
        ("revoke execute on function r2 from public", &["!42725"]),
        ("grant execute on routine r2 to o1_ru", &["!42725"]),
        ("comment on function r2 is 'x'", &["!42725"]),
        ("drop function r2", &["!42725"]),
        ("alter function r2 owner to o1_ru", &["!42725"]),
        ("revoke execute on function r2(text) from public", &[]),
        ("create table rt(a int, b text, check (r2(a) > 0))", &[]),
        ("create table rs(a int, b text, check (r2(b) > 0))", &[]),
        ("grant all on rt, rs to o1_ru", &[]),
        ("alter function r2(int) owner to o1_ru", &[]),
        ("set role o1_ru", &[]),
        ("comment on function r2(int) is 'mine'", &[]),
        ("comment on function r2(text) is 'not mine'", &["!42501"]),
        ("insert into rt values (1, 'x')", &[]),
        ("insert into rs values (1, 'x')", &["!42501"]),
        ("grant execute on function r2(text) to o1_ru", &["!42501"]),
        ("reset role", &[]),
        ("select obj_description('r2(int)'::regprocedure)", &["mine"]),
        ("select obj_description('r2(int)'::regprocedure, 'pg_proc'), obj_description('r2(text)'::regprocedure, 'pg_proc')", &["mine,NULL"]),
        ("drop table rt, rs", &[]),
        ("drop function r2(int)", &[]),
        ("drop function r2(text)", &[]),
        ("drop role o1_ru", &[]),
    ];
    VIEWER.scope(login, Box::pin(agree(cases))).await;
}

/// A temporary table takes a `NOT ENFORCED` constraint, a partition has its
/// parent's, and `LIKE` copies a check.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_check_that_is_not_enforced_goes_where_the_table_does() {
    agree(&[
        ("create temp table nt(a int check (a > 0) not enforced, b int)", &[]),
        ("alter table nt add check (b > 1) not enforced", &[]),
        ("select conname, pg_get_constraintdef(oid), conenforced from pg_constraint where conrelid = 'nt'::regclass order by conname collate \"C\"", &["nt_a_check,CHECK ((a > 0)) NOT ENFORCED,f", "nt_b_check,CHECK ((b > 1)) NOT ENFORCED,f"]),
        ("insert into nt values (-1, -1)", &[]),
        ("alter table nt rename column b to c", &[]),
        ("alter table nt drop constraint nt_a_check", &[]),
        ("select conname, pg_get_constraintdef(oid) from pg_constraint where conrelid = 'nt'::regclass", &["nt_b_check,CHECK ((c > 1)) NOT ENFORCED"]),
        ("alter table nt rename constraint nt_b_check to nb", &[]),
        ("alter table nt drop constraint if exists nt_b_check", &[]),
        ("select conname, conenforced from pg_constraint where conrelid = 'nt'::regclass", &["nb,f"]),
        ("create table np(a int, b int) partition by range (a)", &[]),
        ("create table np1 partition of np for values from (0) to (10)", &[]),
        ("alter table np add constraint p1 check (b > 0) not enforced", &[]),
        ("select conrelid::regclass, conname, pg_get_constraintdef(oid) from pg_constraint where contype = 'c' and conrelid in ('np'::regclass, 'np1'::regclass) order by conrelid::regclass::text collate \"C\", conname collate \"C\"", &["np,p1,CHECK ((b > 0)) NOT ENFORCED", "np1,p1,CHECK ((b > 0)) NOT ENFORCED"]),
        ("alter table np1 drop constraint p1", &["!42P16"]),
        ("alter table np1 rename constraint p1 to q", &["!42P16"]),
        ("alter table np1 add constraint p1 check (b > 1)", &["!42710"]),
        ("create table np2(a int, b int)", &[]),
        ("alter table np attach partition np2 for values from (10) to (20)", &["!42804"]),
        ("alter table np2 add constraint p1 check (b > 1) not enforced", &[]),
        ("alter table np attach partition np2 for values from (10) to (20)", &["!42804"]),
        ("alter table np2 drop constraint p1", &[]),
        ("alter table np2 add constraint p1 check (b > 0) not enforced", &[]),
        ("alter table np attach partition np2 for values from (10) to (20)", &[]),
        ("alter table np rename column b to bb", &[]),
        ("alter table np rename constraint p1 to p2", &[]),
        ("select conrelid::regclass, conname, pg_get_constraintdef(oid) from pg_constraint where contype = 'c' and conrelid in ('np'::regclass, 'np1'::regclass, 'np2'::regclass) order by conrelid::regclass::text collate \"C\", conname collate \"C\"", &["np,p2,CHECK ((bb > 0)) NOT ENFORCED", "np1,p2,CHECK ((bb > 0)) NOT ENFORCED", "np2,p2,CHECK ((bb > 0)) NOT ENFORCED"]),
        ("alter table np detach partition np1", &[]),
        ("alter table np drop constraint p2", &[]),
        ("select conrelid::regclass, conname, pg_get_constraintdef(oid) from pg_constraint where contype = 'c' and conrelid in ('np'::regclass, 'np1'::regclass, 'np2'::regclass) order by conrelid::regclass::text collate \"C\", conname collate \"C\"", &["np1,p2,CHECK ((bb > 0)) NOT ENFORCED"]),
        ("alter table np1 drop constraint p2", &[]),
        ("create table ls(a int constraint c1 check (a > 0) not enforced, b int check (b > 0))", &[]),
        ("create table l1 (like ls including constraints)", &[]),
        ("create table l2 (like ls)", &[]),
        ("create temp table l3 (like ls including all)", &[]),
        ("select conrelid::regclass, conname, pg_get_constraintdef(oid) from pg_constraint where contype = 'c' and conrelid in ('l1'::regclass, 'l2'::regclass, 'l3'::regclass) order by conrelid::regclass::text collate \"C\", conname collate \"C\"", &["l1,c1,CHECK ((a > 0)) NOT ENFORCED", "l1,ls_b_check,CHECK ((b > 0))", "l3,c1,CHECK ((a > 0)) NOT ENFORCED", "l3,ls_b_check,CHECK ((b > 0))"]),
    ])
    .await;
}

/// One given no name is called after the table the session wrote.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_constraint_of_a_temporary_table_by_its_name() {
    agree(&[
        ("create temp table x(a int check (a > 0), b int unique)", &[]),
        ("alter table x drop constraint x_a_check", &[]),
        ("insert into x values (-1, 1)", &[]),
        ("alter table x rename constraint x_b_key to y", &[]),
        ("select conname from pg_constraint where conrelid = 'x'::regclass", &["y"]),
        ("alter table x drop constraint y", &[]),
        ("alter table x drop constraint if exists y", &[]),
        ("alter table x drop constraint y", &["!42704"]),
    ])
    .await;
}

/// `a int CONSTRAINT n PRIMARY KEY`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_key_written_on_its_column_keeps_its_name() {
    agree(&[
        ("create table n1(a int constraint n1x primary key, b text constraint n1u unique not null, c int unique)", &[]),
        ("select conname, pg_get_constraintdef(oid) from pg_constraint where conrelid = 'n1'::regclass and contype <> 'n' order by conname collate \"C\"", &["n1_c_key,UNIQUE (c)", "n1u,UNIQUE (b)", "n1x,PRIMARY KEY (a)"]),
        ("insert into n1 values (1, 'x', 1)", &[]),
        ("insert into n1 values (1, 'y', 2)", &["!23505"]),
        ("insert into n1 values (1, 'y', 2) on conflict on constraint n1x do update set c = 9", &[]),
        ("select * from n1", &["1,x,9"]),
        ("create table n1c(a int references n1, b text references n1(b))", &[]),
        ("insert into n1c values (2, 'x')", &["!23503"]),
        ("alter table n1 drop constraint n1u cascade", &[]),
        ("alter table n1 drop constraint n1x cascade", &[]),
        ("insert into n1 values (1, 'x', 3)", &[]),
    ])
    .await;
}

/// `LIKE … INCLUDING INDEXES` copies `INCLUDE`, the name of an unnamed key has the
/// columns, and a dropped one takes the index along.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_an_index_includes_goes_with_it() {
    agree(&[
        ("create table j(a int, b int, c int, d int, unique (d) include (c))", &[]),
        ("create index on j (a) include (b, c)", &[]),
        ("alter table j add constraint jp primary key (a) include (c)", &[]),
        ("alter table j add unique (b) include (a)", &[]),
        ("create index j_part on j (b) include (d) where a > 0", &[]),
        ("create table k (like j including all)", &[]),
        ("select indexrelid::regclass, pg_get_indexdef(indexrelid) from pg_index where indrelid = 'k'::regclass order by indexrelid::regclass::text collate \"C\"", &["k_a_b_c_idx,CREATE INDEX k_a_b_c_idx ON public.k USING btree (a) INCLUDE (b, c)", "k_b_a_key,CREATE UNIQUE INDEX k_b_a_key ON public.k USING btree (b) INCLUDE (a)", "k_b_d_idx,CREATE INDEX k_b_d_idx ON public.k USING btree (b) INCLUDE (d) WHERE (a > 0)", "k_d_c_key,CREATE UNIQUE INDEX k_d_c_key ON public.k USING btree (d) INCLUDE (c)", "k_pkey,CREATE UNIQUE INDEX k_pkey ON public.k USING btree (a) INCLUDE (c)"]),
        ("select conname, pg_get_constraintdef(oid) from pg_constraint where conrelid = 'k'::regclass and contype <> 'n' order by conname collate \"C\"", &["k_b_a_key,UNIQUE (b) INCLUDE (a)", "k_d_c_key,UNIQUE (d) INCLUDE (c)", "k_pkey,PRIMARY KEY (a) INCLUDE (c)"]),
        ("alter table j drop column c", &[]),
        ("select indexrelid::regclass from pg_index where indrelid = 'j'::regclass order by indexrelid::regclass::text collate \"C\"", &["j_b_a_key", "j_part"]),
        ("alter table j drop column d", &[]),
        ("select indexrelid::regclass from pg_index where indrelid = 'j'::regclass order by indexrelid::regclass::text collate \"C\"", &["j_b_a_key"]),
        ("create table jn(a int, b int, c int, d text)", &[]),
        ("create index on jn (b) include (d) where a > 0", &[]),
        ("create index on jn (b) include (d) where a > 1", &[]),
        ("create index on jn (b, b) where a > 0", &[]),
        ("select indexname from pg_indexes where tablename = 'jn' order by indexname collate \"C\"", &["jn_b_b1_idx", "jn_b_d_idx", "jn_b_d_idx1"]),
    ])
    .await;
}

/// Under the name `ALTER INDEX … RENAME` gives it too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_constraint_keeps_its_comment() {
    agree(&[
        ("create table ci(a int constraint cik primary key, b int constraint ciu unique)", &[]),
        ("comment on constraint cik on ci is 'k'", &[]),
        ("comment on constraint ciu on ci is 'u'", &[]),
        ("alter index cik rename to cik2", &[]),
        ("alter table ci rename constraint ciu to ciu2", &[]),
        ("select conname, obj_description(oid) from pg_constraint where conrelid = 'ci'::regclass and contype <> 'n' order by conname collate \"C\"", &["cik2,k", "ciu2,u"]),
    ])
    .await;
}

/// `ALTER DEFAULT PRIVILEGES … IN SCHEMA` adds to the role's own.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_default_privilege_of_a_schema_is_kept_apart() {
    agree(&[
        ("create role o1_da", &[]),
        ("create role o1_db", &[]),
        ("alter default privileges in schema public grant select on tables to o1_da", &[]),
        ("alter default privileges grant select, insert on tables to o1_db", &[]),
        ("alter default privileges in schema public grant execute on functions to o1_da", &[]),
        ("alter default privileges in schema public revoke execute on functions from public", &[]),
        ("create function dpg() returns int language sql as 'select 1'", &[]),
        ("select has_function_privilege('o1_db', 'dpg()', 'execute')", &["t"]),
        ("alter default privileges revoke execute on functions from public", &[]),
        ("alter default privileges in schema public, public revoke select on tables from o1_db", &[]),
        ("select defaclnamespace <> 0, defaclobjtype, array_to_string(defaclacl, ',') like '%o1_da=%', array_to_string(defaclacl, ',') like '%o1_db=%', cardinality(defaclacl) from pg_default_acl order by 1, 2", &["f,f,f,f,1", "f,r,f,t,2", "t,f,t,f,1", "t,r,t,f,1"]),
        ("create table dp1(a int)", &[]),
        ("select has_table_privilege('o1_da', 'dp1', 'select'), has_table_privilege('o1_db', 'dp1', 'select'), has_table_privilege('o1_db', 'dp1', 'insert')", &["t,t,t"]),
        ("create function dpf() returns int language sql as 'select 1'", &[]),
        ("select has_function_privilege('o1_da', 'dpf()', 'execute'), has_function_privilege('o1_db', 'dpf()', 'execute')", &["t,f"]),
        ("alter default privileges in schema public grant execute on functions to public", &[]),
        ("create function dph() returns int language sql as 'select 1'", &[]),
        ("select has_function_privilege('o1_db', 'dph()', 'execute')", &["t"]),
        ("alter default privileges in schema public grant usage on schemas to o1_da", &["!0LP01"]),
        ("drop table dp1", &[]),
        ("drop owned by o1_da, o1_db", &[]),
        ("select count(*) from pg_default_acl where array_to_string(defaclacl, ',') like '%o1_d%'", &["0"]),
        ("drop role o1_da, o1_db", &[]),
        ("alter default privileges grant execute on functions to public", &[]),
        ("alter default privileges in schema public revoke execute on functions from public", &[]),
    ])
    .await;
}

/// A cast, `max`, `greatest` and a function's value, not a column alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_enum_expression_chooses_the_function_of_its_type() {
    agree(&[
        ("create type mood as enum ('sad', 'ok', 'happy')", &[]),
        ("create domain dmood as mood check (value <> 'sad')", &[]),
        ("create function fm(mood) returns text language sql as 'select ''mood'''", &[]),
        ("create function fm(text) returns text language sql as 'select ''text'''", &[]),
        ("create table em(m mood, d dmood, t text)", &[]),
        ("insert into em values ('ok', 'happy', 'x')", &[]),
        ("insert into em values ('ok', 'sad', 'x')", &["!23514"]),
        ("select fm(m), fm(d), fm(t), fm('ok'), fm('ok'::mood) from em", &["mood,mood,text,text,mood"]),
        ("select fm(coalesce(m, 'sad')), fm(case when t = 'x' then m else 'sad' end), fm(greatest(m, 'ok')), fm(nullif(m, 'sad')) from em", &["mood,mood,mood,mood"]),
        ("select fm((select m from em)), fm(max(m)), fm(min(m)) from em", &["mood,mood,mood"]),
        ("create function gm() returns mood language sql as $$select 'ok'::mood$$", &[]),
        ("select fm(gm())", &["mood"]),
        ("select fm(x) from (select m as x from em) s", &["mood"]),
        ("with c as (select max(m) as x from em) select fm(x) from c", &["mood"]),
        ("select fm(x) from (select d as x from em union all select m from em) s", &["mood", "mood"]),
        ("select t from em where fm(greatest(m, 'ok')) = 'mood'", &["x"]),
        ("create function hm(x mood) returns text language plpgsql as $$ begin return fm(x); end $$", &[]),
        ("select hm('ok')", &["mood"]),
        ("create function hs(x mood) returns text language sql as $$ select fm(x) $$", &[]),
        ("select hs('ok')", &["mood"]),
    ])
    .await;
}

/// Expressions of the catalogue: with a parenthesis for each operator, and for a person to read.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_a_table_computes_is_printed_as_postgresql_prints_it() {
    agree(&[
        ("create table pr(a int, b text, v varchar(9), n numeric, ts timestamptz, c int default 1+2, d timestamptz default now()+interval '1 day', e int default (1+2)*3, f numeric default 1e3, h timestamp default '2020-01-02', i interval default '90 minutes', j text default upper('a')||'b', k boolean default 'yes', l int[] default array[1,2], m numeric(10,2) default 5, g int generated always as (a*2) stored, constraint k1 check (a>0), constraint k2 check (a>0 and b<>'x'), constraint k3 check (v in ('p','q')), constraint k4 check ((a>0 or b='x') and (a+1)*2>5), constraint k5 check (n between 0 and 10), constraint k6 check (ts>now()-interval '1 day' or not a in (1,2)))", &[]),
        ("select column_name, column_default, generation_expression from information_schema.columns where table_name = 'pr' and ordinal_position > 5 order by ordinal_position", &["c,(1 + 2),NULL", "d,(now() + '1 day'::interval),NULL", "e,((1 + 2) * 3),NULL", "f,'1000'::numeric,NULL", "h,'2020-01-02 00:00:00'::timestamp without time zone,NULL", "i,'01:30:00'::interval,NULL", "j,(upper('a'::text) || 'b'::text),NULL", "k,true,NULL", "l,ARRAY[1, 2],NULL", "m,5,NULL", "g,NULL,(a * 2)"]),
        ("select pg_get_expr(adbin, adrelid) from pg_attrdef where adrelid = 'pr'::regclass order by adnum", &["(1 + 2)", "(now() + '1 day'::interval)", "((1 + 2) * 3)", "'1000'::numeric", "'2020-01-02 00:00:00'::timestamp without time zone", "'01:30:00'::interval", "(upper('a'::text) || 'b'::text)", "true", "ARRAY[1, 2]", "5", "(a * 2)"]),
        ("select pg_get_expr(adbin, adrelid, true) from pg_attrdef where adrelid = 'pr'::regclass order by adnum", &["1 + 2", "now() + '1 day'::interval", "(1 + 2) * 3", "'1000'::numeric", "'2020-01-02 00:00:00'::timestamp without time zone", "'01:30:00'::interval", "upper('a'::text) || 'b'::text", "true", "ARRAY[1, 2]", "5", "a * 2"]),
        ("select conname, pg_get_constraintdef(oid) from pg_constraint where conrelid = 'pr'::regclass and contype = 'c' order by conname collate \"C\"", &["k1,CHECK ((a > 0))", "k2,CHECK (((a > 0) AND (b <> 'x'::text)))", "k3,CHECK (((v)::text = ANY ((ARRAY['p'::character varying, 'q'::character varying])::text[])))", "k4,CHECK ((((a > 0) OR (b = 'x'::text)) AND (((a + 1) * 2) > 5)))", "k5,CHECK (((n >= (0)::numeric) AND (n <= (10)::numeric)))", "k6,CHECK (((ts > (now() - '1 day'::interval)) OR (NOT (a = ANY (ARRAY[1, 2])))))"]),
        ("select conname, pg_get_constraintdef(oid, true) from pg_constraint where conrelid = 'pr'::regclass and contype = 'c' order by conname collate \"C\"", &["k1,CHECK (a > 0)", "k2,CHECK (a > 0 AND b <> 'x'::text)", "k3,CHECK (v::text = ANY (ARRAY['p'::character varying, 'q'::character varying]::text[]))", "k4,CHECK ((a > 0 OR b = 'x'::text) AND ((a + 1) * 2) > 5)", "k5,CHECK (n >= 0::numeric AND n <= 10::numeric)", "k6,CHECK (ts > (now() - '1 day'::interval) OR NOT (a = ANY (ARRAY[1, 2])))"]),
        ("create index pri on pr(b) where a>0 and b is not null", &[]),
        ("select indexdef from pg_indexes where indexname = 'pri'", &["CREATE INDEX pri ON public.pr USING btree (b) WHERE ((a > 0) AND (b IS NOT NULL))"]),
        ("select pg_get_indexdef('pri'::regclass), pg_get_indexdef('pri'::regclass, 0, true)", &["CREATE INDEX pri ON public.pr USING btree (b) WHERE ((a > 0) AND (b IS NOT NULL)),CREATE INDEX pri ON pr USING btree (b) WHERE a > 0 AND b IS NOT NULL"]),
        ("select pg_get_expr(indpred, indrelid), pg_get_expr(indpred, indrelid, true) from pg_index where indexrelid = 'pri'::regclass", &["((a > 0) AND (b IS NOT NULL)),a > 0 AND b IS NOT NULL"]),
        ("create temporary table tpr(a int default 1+2 check (a>0))", &[]),
        ("select pg_get_expr(adbin, adrelid) from pg_attrdef where adrelid = 'tpr'::regclass", &["(1 + 2)"]),
        ("select pg_get_constraintdef(oid) from pg_constraint where conrelid = 'tpr'::regclass and contype = 'c'", &["CHECK ((a > 0))"]),
        ("create table pq(like pr including all)", &[]),
        ("select conname, pg_get_constraintdef(oid) from pg_constraint where conrelid = 'pq'::regclass and contype = 'c' order by conname collate \"C\"", &["k1,CHECK ((a > 0))", "k2,CHECK (((a > 0) AND (b <> 'x'::text)))", "k3,CHECK (((v)::text = ANY ((ARRAY['p'::character varying, 'q'::character varying])::text[])))", "k4,CHECK ((((a > 0) OR (b = 'x'::text)) AND (((a + 1) * 2) > 5)))", "k5,CHECK (((n >= (0)::numeric) AND (n <= (10)::numeric)))", "k6,CHECK (((ts > (now() - '1 day'::interval)) OR (NOT (a = ANY (ARRAY[1, 2])))))"]),
    ])
    .await;
}

/// A default that is computed, in a numeric column and in a text one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_numeric_default_keeps_its_places() {
    agree(&[
        ("create function f7() returns numeric language sql as 'select 20.0'", &[]),
        ("create function f9() returns numeric language plpgsql as 'begin return 20.0; end'", &[]),
        ("create table n7(i int, a numeric default (20.0), c numeric default abs(20.0), d numeric default round(20.004,2), e numeric default 10.0*2, f numeric default f7(), h numeric default f9(), k numeric default '20.0'::numeric+1, l numeric default coalesce(20.0,1), m numeric default 1.50e1, n numeric(10,3) default f7(), o text default 10.0*2)", &[]),
        ("insert into n7(i) values (1)", &[]),
        ("select * from n7", &["1,20.0,20.0,20.00,20.0,20.0,20.0,21.0,20.0,15.0,20.000,20.0"]),
        ("create table n8(i int, a int default case when true then 1 else null end not null, b int default case when false then 1 else null::integer end)", &[]),
        ("insert into n8(i) values (1)", &[]),
        ("select * from n8", &["1,1,NULL"]),
    ])
    .await;
}

/// `a=any(array[1,2])`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn any_of_an_array_in_a_check_needs_no_blank() {
    agree(&[
        ("create table ay(a int check (a=any(array[1,2]) and a<>all(array[5,6])), b text check (b=any(array['x','y'])))", &[]),
        ("insert into ay values (1,'x')", &[]),
        ("insert into ay values (3,'x')", &["!23514"]),
        ("insert into ay values (1,'z')", &["!23514"]),
        ("select * from ay", &["1,x"]),
    ])
    .await;
}

/// What `\dC`, `\dL` and `\dD` of psql 18 read.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_casts_languages_and_domains_psql_lists() {
    agree(&[
        ("select count(*), count(distinct castfunc) from pg_cast where oid < 16384", &["235,119"]),
        ("select format_type(castsource, null), format_type(casttarget, null), castcontext, castmethod, p.proname from pg_cast c left join pg_proc p on c.castfunc = p.oid where castsource = 21 or casttarget = 21 order by castsource, casttarget", &["bytea,smallint,e,f,int2", "bigint,smallint,a,f,int2", "smallint,bytea,e,f,bytea", "smallint,bigint,i,f,int8", "smallint,integer,i,f,int4", "smallint,regproc,i,f,int4", "smallint,oid,i,f,int4", "smallint,real,i,f,float4", "smallint,double precision,i,f,float8", "smallint,numeric,i,f,numeric", "smallint,regprocedure,i,f,int4", "smallint,regoper,i,f,int4", "smallint,regoperator,i,f,int4", "smallint,regclass,i,f,int4", "smallint,regtype,i,f,int4", "smallint,regconfig,i,f,int4", "smallint,regdictionary,i,f,int4", "smallint,regnamespace,i,f,int4", "smallint,regrole,i,f,int4", "smallint,regcollation,i,f,int4", "integer,smallint,a,f,int2", "real,smallint,a,f,int2", "double precision,smallint,a,f,int2", "numeric,smallint,a,f,int2", "jsonb,smallint,e,f,int2"]),
        ("select lanname, lanpltrusted, not lanispl from pg_language where lanplcallfoid <> 0 and lanname <> 'javascript'", &["plpgsql,t,f"]),
        ("create domain dd1 as int default 1+2 check (value > 0)", &[]),
        ("create domain dd2 as varchar(5) not null check (value<>'x' and length(value)<5)", &[]),
        ("select conname, pg_get_constraintdef(oid), pg_get_constraintdef(oid, true) from pg_constraint where contypid in ('dd1'::regtype, 'dd2'::regtype) and contype = 'c' order by conname", &["dd1_check,CHECK ((VALUE > 0)),CHECK (VALUE > 0)", "dd2_check,CHECK ((((VALUE)::text <> 'x'::text) AND (length((VALUE)::text) < 5))),CHECK (VALUE::text <> 'x'::text AND length(VALUE::text) < 5)"]),
        ("select typname, typdefault from pg_type where typname in ('dd1', 'dd2') order by typname", &["dd1,(1 + 2)", "dd2,NULL"]),
    ])
    .await;
}

/// A function in `pg_temp` is called from the body of another one, and `pg_proc` lists it to its session in that schema.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_function_of_pg_temp_is_called_from_a_body_and_listed() {
    agree(&[
        ("create function pg_temp.pf(a int) returns int language sql as 'select $1 + 1'", &[]),
        ("create function s1(a int) returns int language sql as 'select pg_temp.pf($1)'", &[]),
        ("create function s2() returns setof int language sql as 'select pg_temp.pf(x) from generate_series(1,2) x order by 1'", &[]),
        ("create function l1(a int) returns int language plpgsql as 'begin return pg_temp.pf(a); end'", &[]),
        ("create function l2(a int) returns int language plpgsql as 'declare b int; begin select pg_temp.pf(a) into b; return b; end'", &[]),
        ("create function pg_temp.pg(a int) returns int language sql as 'select pg_temp.pf($1) * 10'", &[]),
        ("create function pg_temp.pl(a int) returns int language plpgsql as 'begin return pg_temp.pf(a) * 100; end'", &[]),
        ("select s1(1), l1(1), l2(1), pg_temp.pg(1), pg_temp.pl(1)", &["2,2,2,20,200"]),
        ("select * from s2()", &["2", "3"]),
        ("select x.a, y.b from (values (1), (2)) x(a) join (values (2), (3)) y(b) on pg_temp.pf(x.a) = y.b order by 1", &["1,2", "2,3"]),
        ("select p.proname, n.nspname like 'pg_temp_%', pg_get_function_arguments(p.oid) from pg_proc p join pg_namespace n on n.oid = p.pronamespace where p.proname in ('pf', 'pg', 'pl') order by 1", &["pf,t,a integer", "pg,t,a integer", "pl,t,a integer"]),
        ("select prosrc from pg_proc where proname = 'pg'", &["select pg_temp.pf($1) * 10"]),
        ("select routine_name, routine_schema like 'pg_temp_%' from information_schema.routines where routine_name = 'pf'", &["pf,t"]),
        ("create role o1_t1", &[]),
        ("revoke create on schema public from public", &[]),
        ("set role o1_t1", &[]),
        ("create function public.no() returns int language sql as 'select 1'", &["!42501"]),
        ("create function pg_temp.yes() returns int language sql as 'select 5'", &[]),
        ("select pg_temp.yes()", &["5"]),
        ("reset role", &[]),
        ("drop function s1, s2, l1, l2", &[]),
    ])
    .await;
}

/// The functions in `pg_temp` of the sessions a killed server had are gone
/// when the database is opened again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_function_of_pg_temp_does_not_outlive_its_server() {
    use super::{feature_round_tests::{db, ok}, owner_tests::session};
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "create function \"__cte_tmp_00000000000000ab_left\"() returns int language sql as 'select 1'").await;
    ok(&db, &mut s, "create function stays() returns int language sql as 'select 2'").await;
    super::drop_left_routines(&db).await;
    let left = crate::core::rql::functions::load(&db, None, None).await.unwrap();
    assert_eq!(left.iter().map(|r| r.name.as_str()).collect::<Vec<_>>(), ["stays"]);
}
