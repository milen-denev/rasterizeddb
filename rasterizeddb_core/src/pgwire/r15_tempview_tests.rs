//! `CREATE TEMP VIEW`: whom it is there for, for how long, and what is done
//! with it and through it. Every answer is PostgreSQL 18's; a refusal is
//! compared by its code and as much of its message as is written here.

use super::owner_tests::{Session, session};
use super::type_round_tests::{said, storages};
use super::*;

/// Runs `steps`, each by the session its first letter names, in one database
/// for each of `storages` (`{u}` in a statement); all that differ are reported.
pub(super) async fn in_order(storages: &[&str], steps: &[(&str, &str)]) {
    let mut wrong = Vec::new();
    for using in storages {
        let db = super::feature_round_tests::db().await;
        let mut sessions: [Session; 2] = [session(&db), session(&db)];
        for (step, expected) in steps {
            let (who, sql) = step.split_once(' ').expect("whose, and what");
            let sql = sql.replace("{u}", using);
            let got = said(super::feature_round_tests::q(&db, &mut sessions[usize::from(who == "B")], &sql).await);
            let as_told = got == *expected || (expected.starts_with('!') && got.starts_with(expected));
            if !as_told {
                wrong.push(format!("[{using}] {step}\n  expected {expected}\n  got      {got}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

const TABLE: (&str, &str) = ("A create table pt (id int primary key, v text){u}", "");
const ROWS: (&str, &str) = ("A insert into pt values (1, 'a'), (2, 'b')", "");

/// Breaks when another session finds one, or its own takes the permanent
/// relation of the name for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn it_is_there_for_its_session_alone() {
    in_order(&storages(), &[
        TABLE,
        ROWS,
        ("A create temp view x as select id, upper(v) as u from pt", ""),
        ("A select * from x order by id", "1|A / 2|B"),
        ("A select * from pg_temp.x where id = 2", "2|B"),
        ("B select * from x", "!42P01 relation \"x\" does not exist"),
        ("B create temp view x as select 7 as n", ""),
        ("B select * from x", "7"),
        ("A select count(*) from x join pt on pt.id = x.id", "2"),
        ("A create temp view x as select 1", "!42P07 relation \"x\" already exists"),
        ("A create or replace temp view x as select id from pt", "!42P16 cannot drop columns from view"),
        ("A create or replace temp view x as select id, v as u, 3 as k from pt", ""),
        ("A select * from x order by id", "1|a|3 / 2|b|3"),
        // Before the permanent table of its name.
        ("A create table base (n int)", ""),
        ("A insert into base values (5)", ""),
        ("A create temp view base as select n * 10 as n from public.base", ""),
        ("A select n from base", "50"),
        ("A select n from public.base", "5"),
        ("B select n from base", "5"),
        ("A drop view base", ""),
        ("A select n from base", "5"),
        ("A drop view if exists pg_temp.base", ""),
        ("A drop view pg_temp.base", "!42P01 view \"base\" does not exist"),
        ("A select n from pg_temp.base", "!42P01 relation \"pg_temp.base\" does not exist"),
        ("A select n from base", "5"),
        ("A create temp view public.no as select 1 as a", "!42P16 cannot create temporary relation in non-temporary schema"),
        ("A create temp view rec as select * from rec", "!42P01 relation \"rec\" does not exist"),
        ("A create temp materialized view m as select 1 as a", "!42601"),
        ("A create temp view dup as select 1 as a, 2 as a", "!42701 column \"a\" specified more than once"),
    ])
    .await;
}

/// Breaks when a view over a temporary table is kept, or stays without it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_view_over_a_temporary_table_is_temporary() {
    in_order(&[""], &[
        ("A create temp table tt (a int, b text)", ""),
        ("A insert into tt values (1, 'x'), (2, 'y')", ""),
        ("A create view v as select a from tt", ""),
        ("A create view w as select a + 1 as c from v", ""),
        ("A select * from w order by c", "2 / 3"),
        ("B select * from v", "!42P01"),
        ("B create view v as select 9 as a", ""),
        ("A select * from v order by a", "1 / 2"),
        ("A create view public.p as select a from tt", "!42P16 cannot create temporary relation in non-temporary schema"),
        ("A create materialized view m as select a from v", "!0A000"),
        ("A select relpersistence, relkind from pg_class where relname = 'w'", "t|v"),
        ("A drop table tt", "!2BP01 cannot drop table tt because other objects depend on it"),
        ("A drop view v", "!2BP01 cannot drop view v because other objects depend on it"),
        ("A begin", ""),
        ("A drop table tt cascade", ""),
        ("A select * from w", "!42P01"),
        ("A rollback", ""),
        ("A select * from w order by c", "2 / 3"),
        ("A drop table v", "!42809 \"v\" is not a table"),
        ("A do $$ begin drop table tt; end $$", "!2BP01"),
        ("A drop table tt cascade", ""),
        ("A select * from w", "!42P01"),
        ("A select * from v", "9"),
        // A table that goes with its block takes its views along.
        ("A begin", ""),
        ("A create temp table od (a int) on commit drop", ""),
        ("A create view ov as select a from od", ""),
        ("A select count(*) from ov", "0"),
        ("A commit", ""),
        ("A select * from ov", "!42P01"),
    ])
    .await;
}

/// Breaks when a block's changes outlive its rollback, or a savepoint's, or
/// the views `DISCARD`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn it_is_undone_and_discarded() {
    in_order(&[""], &[
        TABLE,
        ROWS,
        ("A begin", ""),
        ("A create temp view x as select * from pt", ""),
        ("A savepoint s", ""),
        ("A create or replace temp view x as select *, 1 as k from pt", ""),
        ("A select * from x order by id", "1|a|1 / 2|b|1"),
        ("A rollback to s", ""),
        ("A select * from x order by id", "1|a / 2|b"),
        ("A rollback", ""),
        ("A select * from x", "!42P01"),
        ("A create temp view x as select * from pt", ""),
        ("A begin", ""),
        ("A drop view x", ""),
        ("A select * from x", "!42P01"),
        ("A rollback", ""),
        ("A select count(*) from x", "2"),
        ("A begin", ""),
        ("A alter view x rename to y", ""),
        ("A comment on view y is 'q'", ""),
        ("A select count(*) from y", "2"),
        ("A rollback", ""),
        ("A select count(*), max(obj_description('x'::regclass)) is null from x", "2|t"),
        ("A begin read only", ""),
        ("A drop view x", "!25006 cannot execute DROP VIEW in a read-only transaction"),
        ("A rollback", ""),
        ("A discard temp", ""),
        ("A select * from x", "!42P01"),
        ("A create temp view x as select * from pt", ""),
        ("A discard all", ""),
        ("A select * from x", "!42P01"),
        ("A do $$ begin create temp view dv as select 42 as a; end $$", ""),
        ("A select * from dv", "42"),
    ])
    .await;
}

/// Breaks when another session's `ALTER` or `DROP` of a table under one does
/// not see it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn it_follows_what_other_sessions_do_to_its_tables() {
    in_order(&storages(), &[
        TABLE,
        ROWS,
        ("A create temp view x as select id, v from pt", ""),
        ("B drop table pt", "!2BP01 cannot drop table pt because other objects depend on it"),
        ("B alter table pt drop column v", "!2BP01"),
        ("B alter table pt alter column v type varchar(5)", "!0A000 cannot alter type of a column used by a view or rule"),
        ("B alter table pt rename column v to vv", ""),
        ("A select * from x order by id", "1|a / 2|b"),
        ("B drop table pt cascade", ""),
        ("A select * from x", "!42P01"),
    ])
    .await;
}

/// A session's views end with it, and a statement prepared over one reads
/// what has the name when it runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nothing_is_left_of_a_session_that_ended() {
    let db = super::feature_round_tests::db().await;
    let q = super::feature_round_tests::q;
    let mut a = session(&db);
    for sql in ["create table pt (id int primary key)", "create temp view x as select id from pt", "comment on view x is 'c'"] {
        assert_eq!(said(q(&db, &mut a, sql).await), "", "{sql}");
    }
    // Nothing of it is in a table that is kept.
    assert!(!db.has_table(crate::core::rql::views::VIEW_TABLE));
    assert!(!db.has_table(crate::core::rql::comments::COMMENT_TABLE));
    assert!(db.views.temporary.any());
    drop(a);
    assert!(!db.views.temporary.any());
    let mut b = session(&db);
    for (sql, expected) in [
        ("drop table pt", ""),
        ("create temp view p as select 1 as one", ""),
        ("prepare r as select * from p", ""),
        ("execute r", "1"),
        ("create or replace temp view p as select 2 as one", ""),
        ("execute r", "2"),
        ("drop view p", ""),
        ("create view p as select 3 as one", ""),
        ("execute r", "3"),
    ] {
        assert_eq!(said(q(&db, &mut b, sql).await), expected, "{sql}");
    }
}

/// Breaks when a native connection reads the permanent table of the name after
/// it made a temporary view, or loses the view with one of its requests.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_native_connection_reads_its_own() {
    use super::native_session::NativeSession;
    let db = super::feature_round_tests::db().await;
    let q = super::feature_round_tests::q;
    let mut s = session(&db);
    for sql in ["create table x (id int primary key, v text)", "insert into x values (1, 'kept')"] {
        assert_eq!(said(q(&db, &mut s, sql).await), "", "{sql}");
    }
    for multiplexed in [false, true] {
        let native = NativeSession::new(db.clone(), "rasterized", true, true, multiplexed);
        let answer = native.run_alone("CREATE LOCAL TEMP VIEW x AS SELECT 1 AS id, 'own' AS v").await;
        assert_ne!(answer.first(), Some(&3), "{}", String::from_utf8_lossy(&answer));
        for sql in ["SELECT v FROM x", "SELECT v FROM x WHERE id = 1"] {
            assert!(native.needs_session_path(sql).await, "{sql}");
            let answer = native.run_alone(sql).await;
            assert!(String::from_utf8_lossy(&answer).contains("own"), "{sql}: {}", String::from_utf8_lossy(&answer));
        }
        assert_eq!(said(q(&db, &mut s, "select v from x").await), "kept");
        drop(native);
        assert!(!db.views.temporary.any());
    }
}

/// Breaks when a write through one goes elsewhere, or past its check.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn it_is_written_through() {
    in_order(&storages(), &[
        TABLE,
        ROWS,
        ("A create temp view w as select id, v from pt where id < 10 with check option", ""),
        ("A insert into w values (3, 'c') returning id, v", "3|c"),
        ("A insert into w values (11, 'z')", "!44000 new row violates check option for view \"w\""),
        ("A update w set v = 'bb' where id = 2 returning v", "bb"),
        ("A delete from pg_temp.w where id = 1", ""),
        ("A select * from pt order by id", "2|bb / 3|c"),
        ("A merge into w using (select 3 as k) s on w.id = s.k when matched then update set v = 'm'", ""),
        ("A select v from pt where id = 3", "m"),
        ("A alter view w alter column v set default 'd'", ""),
        ("A insert into w (id) values (4)", ""),
        ("A select v from w where id = 4", "d"),
        ("A begin", ""),
        ("A select id from w where id = 4 for update", "4"),
        ("A commit", ""),
        ("A truncate w", "!42809 \"w\" is not a table"),
        ("A create index on w (id)", "!42809"),
        ("A create trigger t instead of insert on w for each row execute function f()", "!0A000"),
    ])
    .await;
}

/// Breaks when an `ALTER VIEW` of one is not done, or of the wrong view.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn it_is_altered() {
    in_order(&[""], &[
        TABLE,
        ROWS,
        ("A create view w as select 'kept' as v", ""),
        ("A create temp view w as select id, v from pt", ""),
        ("A alter view w rename column v to t", ""),
        ("A select t from w where id = 1", "a"),
        ("A alter view w set (security_invoker = true)", ""),
        ("A select reloptions from pg_class where relname = 'w' and relpersistence = 't'", "{security_invoker=true}"),
        ("A alter view w reset (security_invoker)", ""),
        ("A alter view w set schema public", "!0A000 cannot move objects into or out of temporary schemas"),
        ("A alter view w rename to pt", ""),
        ("A select t from pg_temp.pt where id = 1", "a"),
        ("A select v from public.pt where id = 1", "a"),
        ("A select v from w", "kept"),
        ("A alter table pt rename to z", ""),
        ("A select t from z where id = 2", "b"),
        ("B select v from w", "kept"),
    ])
    .await;
}

/// Breaks when a statement of views is done to the permanent view that a
/// temporary table is before, or the other way round.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_relation_of_another_kind_is_not_passed_over() {
    in_order(&[""], &[
        ("A create view t as select 'kept' as v", ""),
        ("A create table x (a int)", ""),
        ("A create temp table t (a int)", ""),
        ("A create local temp view x as select 1 as a", ""),
        ("A drop view t", "!42809 \"t\" is not a view"),
        ("A drop view if exists x, t", "!42809 \"t\" is not a view"),
        ("A alter view t rename to y", "!42809 \"t\" is not a view"),
        ("A alter view if exists t rename to y", "!42809 \"t\" is not a view"),
        ("A alter view t set (security_invoker = true)", "!42809 \"t\" is not a view"),
        ("A comment on view t is 'a'", "!42809 \"t\" is not a view"),
        ("A comment on table x is 'a'", "!42809 \"x\" is not a table"),
        ("A drop table x", "!42809 \"x\" is not a table"),
        ("A drop materialized view if exists x", "!42809 \"x\" is not a materialized view"),
        ("A refresh materialized view x", "!42809 \"x\" is not a table or materialized view"),
        ("A refresh materialized view t", "!0A000 \"t\" is not a materialized view"),
        ("A select a from x", "1"),
        ("B select v from t", "kept"),
        ("A drop view public.t", ""),
        ("B select v from t", "!42P01"),
    ])
    .await;
}

/// Breaks when the catalogue does not list one, lists it to another session,
/// or shows the name the engine gave it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_catalogue_lists_it_to_its_session() {
    in_order(&[""], &[
        TABLE,
        ("A create temp table tt (a int)", ""),
        ("A create temp view x as select id, v from pt", ""),
        ("A create temp view y as select a from tt", ""),
        ("A comment on view x is 'all of them'", ""),
        ("A comment on column x.v is 'the text'", ""),
        ("A select relname, relkind, relpersistence from pg_class where relname in ('x', 'y') order by 1", "x|v|t / y|v|t"),
        ("A select viewname from pg_views where viewname in ('x', 'y') order by 1", "x / y"),
        ("A select definition like '%cte%' from pg_views where viewname = 'y'", "f"),
        ("A select pg_get_viewdef('y'::regclass) like '%cte%'", "f"),
        ("A select table_name, table_type from information_schema.tables where table_name = 'x'", "x|LOCAL TEMPORARY"),
        ("A select table_name from information_schema.views where table_name = 'x'", "x"),
        ("A select column_name, ordinal_position from information_schema.columns where table_name = 'x' order by 2", "id|1 / v|2"),
        ("A select 'x'::regclass, 'pg_temp.x'::regclass, to_regclass('x')", "x|x|x"),
        ("A select obj_description('x'::regclass), col_description('x'::regclass, 2)", "all of them|the text"),
        ("B select count(*) from pg_views where viewname like '%x'", "0"),
        ("B select count(*) from pg_class where relname like '%cte%'", "0"),
        ("B select to_regclass('x') is null", "t"),
    ])
    .await;
}

/// Breaks when a role reads through one what its owner may not, or changes
/// another's.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rights_are_asked_as_of_any_view() {
    in_order(&storages(), &[
        TABLE,
        ROWS,
        ("A create role tvo", ""),
        ("A create role tvb", ""),
        ("A grant select on pt to tvo", ""),
        ("A create temp view x as select id, v from pt", ""),
        ("A set role tvb", ""),
        ("A select * from x", "!42501 permission denied for view x"),
        ("A reset role", ""),
        ("A grant select on x to tvb", ""),
        ("A set role tvb", ""),
        ("A select count(*) from x", "2"),
        ("A select count(*) from pt", "!42501 permission denied for table pt"),
        ("A drop view x", "!42501 must be owner of view x"),
        ("A alter view x rename to q", "!42501 must be owner of view x"),
        ("A create temp view mine as select id from x", ""),
        ("A select count(*) from mine", "2"),
        ("A reset role", ""),
        ("A alter view x set (security_invoker = true)", ""),
        ("A set role tvb", ""),
        ("A select count(*) from x", "!42501 permission denied for table pt"),
        ("A reset role", ""),
        ("A alter view x reset (security_invoker)", ""),
        ("A create function fd() returns bigint language sql security definer as 'select count(*) from x'", ""),
        ("A create function fp() returns bigint language plpgsql security definer as 'begin return (select count(*) from x); end'", ""),
        ("A set role tvb", ""),
        ("A select fd(), fp()", "2|2"),
        ("A reset role", ""),
        ("A alter view x owner to tvo", ""),
        ("A select count(*) from x", "2"),
        // The function's owner reads the caller's view, by a right of its own.
        ("A create table sdx (a int)", ""),
        ("A insert into sdx values (1), (2), (3)", ""),
        ("A alter table sdx owner to tvo", ""),
        ("A create function sdf() returns bigint language sql security definer as 'select count(*) from sdx'", ""),
        ("A alter function sdf() owner to tvo", ""),
        ("A create function sdfp() returns bigint language plpgsql security definer as 'begin return (select count(*) from sdx); end'", ""),
        ("A alter function sdfp() owner to tvo", ""),
        ("A create function sdi() returns bigint language sql as 'select count(*) from sdx'", ""),
        ("A create view sdv as select sdf() as n", ""),
        ("A grant select on sdv to tvb", ""),
        ("A set role tvb", ""),
        ("A select sdf()", "3"),
        ("A create temp view sdx as select 1 as a", ""),
        ("A select sdf()", "!42501 permission denied for view sdx"),
        ("A select sdi()", "1"),
        ("A grant select on sdx to tvo", ""),
        // PostgreSQL answers 1 to each: the view's functions would run as tvo.
        ("A select sdf()", "!0A000"),
        ("A select sdfp()", "!0A000"),
        ("A select n from sdv", "!0A000"),
        ("A drop view sdx", ""),
        ("A select sdf()", "3"),
        ("A select sdfp()", "3"),
        ("B select sdf()", "3"),
        ("A reset role", ""),
        ("A drop role tvo", "!2BP01"),
    ])
    .await;
}

/// Row security holds the owner of a view, and its reader where the view says
/// so.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn row_security_is_asked_under_it() {
    in_order(&storages(), &[
        TABLE,
        ROWS,
        ("A create role tvo", ""),
        ("A grant select on pt to tvo", ""),
        ("A create policy p on pt using (id = 1)", ""),
        ("A alter table pt enable row level security", ""),
        ("A create temp view x as select id from pt", ""),
        ("A grant select on x to tvo", ""),
        ("A set role tvo", ""),
        ("A select id from x order by id", "1 / 2"),
        ("A create temp view y as select id from pt", ""),
        ("A select id from y", "1"),
        ("A reset role", ""),
        ("A select id from y", "1"),
        ("A alter view x set (security_invoker = true)", ""),
        ("A set role tvo", ""),
        ("A select id from x", "1"),
    ])
    .await;
}

/// The rows of a `WITH` are nearer than a temporary relation, and `pg_temp`
/// has only the session's own.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_name_is_the_nearest_relations() {
    in_order(&[""], &[
        ("A create temp table ct (a int)", ""),
        ("A insert into ct values (5)", ""),
        ("A with ct as (select 9 as a) select * from ct", "9"),
        ("A with ct as (select a + 1 as a from ct) select * from ct", "6"),
        ("A create table only_public (a int)", ""),
        ("A drop table if exists pg_temp.only_public", ""),
        ("A select count(*) from only_public", "0"),
        ("A select * from pg_temp.only_public", "!42P01"),
        ("A insert into pg_temp.only_public values (1)", "!42P01"),
    ])
    .await;
}
