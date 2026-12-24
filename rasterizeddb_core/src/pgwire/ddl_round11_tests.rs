//! What a declaration may hold and what its columns, keys and partitions are
//! made of. Every answer is PostgreSQL 18's, written as in `type_round_tests`.

use super::feature_round_tests::{db, db_for, q};
use super::owner_tests::session;
use super::type_round_tests::said;

/// Runs `steps` one after another in one database, once for each of
/// `storages`; all that differ are reported, not the first alone.
async fn in_order(storages: &[&str], steps: &[(&str, &str)]) {
    let mut wrong = Vec::new();
    let written: Vec<&str> = steps.iter().map(|(sql, _)| *sql).collect();
    for using in storages {
        let db = db_for(&written.join(";")).await;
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

/// A subquery, an aggregate, a window or a set-returning function in what a
/// table keeps or converts its rows with is refused, and so is a call that is
/// not immutable in an index.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn what_stands_in_a_query_only_is_not_declared() {
    in_order(&[""], &[
        ("CREATE TABLE d1 (id int, u int, n int, s text, d timestamptz)", ""),
        ("INSERT INTO d1 VALUES (1, 5, 1, 'ab', now()), (2, 6, NULL, 'AC', now())", ""),
        ("ALTER TABLE d1 ALTER u TYPE bigint USING u + (SELECT max(id) FROM d1)", "!0A000 cannot use subquery in transform expression"),
        ("ALTER TABLE d1 ALTER u TYPE bigint USING sum(u)", "!42803 aggregate functions are not allowed in transform expressions"),
        ("ALTER TABLE d1 ALTER u TYPE bigint USING rank() OVER (ORDER BY u)", "!42P20 window functions are not allowed in transform expressions"),
        ("ALTER TABLE d1 ALTER u TYPE bigint USING generate_series(1, u)", "!0A000 set-returning functions are not allowed in transform expressions"),
        ("CREATE UNIQUE INDEX d1_a ON d1 (u) WHERE u > (SELECT min(id) FROM d1)", "!0A000 cannot use subquery in index predicate"),
        ("CREATE INDEX d1_a ON d1 ((u + (SELECT 1)))", "!0A000 cannot use subquery in index expression"),
        ("CREATE INDEX d1_a ON d1 (u) WHERE d < now()", "!42P17 functions in index predicate must be marked IMMUTABLE"),
        ("CREATE UNIQUE INDEX d1_a ON d1 ((s || current_user))", "!42P17 functions in index expression must be marked IMMUTABLE"),
        ("CREATE INDEX d1_a ON d1 ((max(u)))", "!42803 aggregate functions are not allowed in index expressions"),
        ("CREATE INDEX d1_a ON d1 (u) WHERE count(*) OVER () > 1", "!42P20 window functions are not allowed in index predicates"),
        ("CREATE TABLE d2 (a int, b int GENERATED ALWAYS AS (sum(a)) STORED)", "!42803 aggregate functions are not allowed in column generation expressions"),
        ("CREATE TABLE d2 (a int, b int GENERATED ALWAYS AS (row_number() OVER ()) STORED)", "!42P20 window functions are not allowed in column generation expressions"),
        ("CREATE TABLE d2 (a int, b int GENERATED ALWAYS AS (generate_series(1, a)) STORED)", "!0A000 set-returning functions are not allowed in column generation expressions"),
        ("CREATE TABLE d2 (a int, b int GENERATED ALWAYS AS (a * 2) STORED)", ""),
        ("ALTER TABLE d2 ALTER b SET EXPRESSION AS (max(a))", "!42803 aggregate functions are not allowed in column generation expressions"),
        ("ALTER TABLE d2 ALTER b SET EXPRESSION AS (sum(a) OVER ())", "!42P20 window functions are not allowed in column generation expressions"),
        ("ALTER TABLE d2 ALTER b SET EXPRESSION AS (unnest(ARRAY[a]))", "!0A000 set-returning functions are not allowed in column generation expressions"),
        ("ALTER TABLE d2 ADD c int DEFAULT count(*)", "!42803 aggregate functions are not allowed in DEFAULT expressions"),
        ("ALTER TABLE d2 ADD CHECK (max(a) > 1)", "!42803 aggregate functions are not allowed in check constraints"),
        ("CREATE DOMAIN d3 AS int CHECK (VALUE > (SELECT 1))", "!0A000 cannot use subquery in check constraint"),
        ("SELECT id, u FROM d1 ORDER BY id", "1|5 / 2|6"),
    ])
    .await;
}

/// The predicate of a unique index is evaluated as written: calls, casts,
/// `CASE` and patterns.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_unique_index_s_predicate_calls_functions() {
    in_order(&[""], &[
        ("CREATE TABLE p1 (id int, k text, s text, n int, b boolean)", ""),
        ("INSERT INTO p1 VALUES (1, 'x', 'ab', 5, NULL), (2, 'x', 'cd', NULL, false), (3, 'y', NULL, -5, true)", ""),
        ("CREATE UNIQUE INDEX p1_k ON p1 (k) WHERE upper(s) = 'AB'", ""),
        ("INSERT INTO p1 VALUES (4, 'x', 'Ab', 1, NULL)", "!23505 duplicate key value violates unique constraint \"p1_k\""),
        ("INSERT INTO p1 VALUES (4, 'x', NULL, 1, NULL)", ""),
        ("UPDATE p1 SET s = 'aB' WHERE id = 2", "!23505 duplicate key value violates unique constraint \"p1_k\""),
        ("DROP INDEX p1_k", ""),
        ("CREATE UNIQUE INDEX p1_n ON p1 (k) WHERE coalesce(n, 0) > 0", "!23505 could not create unique index \"p1_n\""),
        ("CREATE UNIQUE INDEX p1_l ON p1 (k) WHERE s LIKE 'c%' OR abs(n) = 5", "!23505 could not create unique index \"p1_l\""),
        ("CREATE UNIQUE INDEX p1_l ON p1 (k) WHERE s LIKE 'c%' AND cast(n AS text) IS NULL", ""),
        ("INSERT INTO p1 VALUES (5, 'x', 'ce', NULL, NULL)", "!23505 duplicate key value violates unique constraint \"p1_l\""),
        ("INSERT INTO p1 VALUES (5, 'x', 'ce', -7, NULL)", ""),
        ("CREATE UNIQUE INDEX p1_c ON p1 (id) WHERE CASE WHEN b THEN n < 0 ELSE false END", ""),
        ("INSERT INTO p1 VALUES (3, 'q', NULL, -1, true)", "!23505 duplicate key value violates unique constraint \"p1_c\""),
        ("INSERT INTO p1 VALUES (3, 'q', NULL, 1, false)", ""),
        ("CREATE UNIQUE INDEX p1_r ON p1 (k) WHERE s ~ '^z'", ""),
        ("INSERT INTO p1 VALUES (6, 'z', 'za', 0, NULL), (7, 'z', 'zb', 0, NULL)", "!23505 duplicate key value violates unique constraint \"p1_r\""),
        ("SELECT id, k, s, n FROM p1 ORDER BY id, k, n", "1|x|ab|5 / 2|x|cd|NULL / 3|q|NULL|1 / 3|y|NULL|-5 / 4|x|NULL|1 / 5|x|ce|-7"),
    ])
    .await;
}

/// A `DEFAULT` that asks the session, itself or by a function, is worked out
/// for the statement that writes, and once for the rows a table has.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_default_asks_the_session_that_writes() {
    in_order(&[""], &[
        ("SET app.tenant = '7'", ""),
        ("CREATE FUNCTION tenant() RETURNS int LANGUAGE sql STABLE AS $$ SELECT current_setting('app.tenant')::int $$", ""),
        ("CREATE TABLE w1 (id int, who text DEFAULT current_user, me text DEFAULT session_user, u text DEFAULT user, db text DEFAULT current_database(), t int DEFAULT current_setting('app.tenant')::int, f int DEFAULT tenant(), n text DEFAULT coalesce(current_setting('app.none', true), 'none'), p int DEFAULT pg_backend_pid(), x bigint DEFAULT txid_current(), tag text DEFAULT upper(current_user) || '-x')", ""),
        ("INSERT INTO w1 (id) VALUES (1)", ""),
        ("SET app.tenant = '8'", ""),
        ("INSERT INTO w1 (id) VALUES (2), (3)", ""),
        ("INSERT INTO w1 (id, t) SELECT 4, 40", ""),
        ("INSERT INTO w1 VALUES (5, DEFAULT, 'other')", ""),
        ("UPDATE w1 SET t = DEFAULT, who = 'x' WHERE id = 1", ""),
        ("SELECT id, who = current_user, me = session_user, u = current_user, db = current_database(), t, f, n, p = pg_backend_pid(), x > 0, tag = upper(current_user) || '-x' FROM w1 ORDER BY id", "1|f|t|t|t|8|7|none|t|t|t / 2|t|t|t|t|8|8|none|t|t|t / 3|t|t|t|t|8|8|none|t|t|t / 4|t|t|t|t|40|8|none|t|t|t / 5|t|f|t|t|8|8|none|t|t|t"),
        ("SELECT count(DISTINCT x) FROM w1", "4"),
        ("SET app.tenant = 'word'", ""),
        ("INSERT INTO w1 (id) VALUES (6)", "!22P02 invalid input syntax for type integer: \"word\""),
        ("SET app.tenant = '9'", ""),
        ("ALTER TABLE w1 ADD g int DEFAULT current_setting('app.tenant')::int", ""),
        ("ALTER TABLE w1 ADD h text NOT NULL DEFAULT current_user", ""),
        ("ALTER TABLE w1 ALTER n SET DEFAULT current_setting('app.none')", ""),
        ("INSERT INTO w1 (id) VALUES (7)", "!42704 unrecognized configuration parameter \"app.none\""),
        ("ALTER TABLE w1 ALTER n SET DEFAULT session_user", ""),
        ("SET app.tenant = '10'", ""),
        ("INSERT INTO w1 (id) VALUES (8) RETURNING t, f, g, n = session_user", "10|10|10|t"),
        ("SELECT id, g, h = current_user FROM w1 ORDER BY id", "1|9|t / 2|9|t / 3|9|t / 4|9|t / 5|9|t / 8|10|t"),
        ("CREATE FUNCTION owner() RETURNS text LANGUAGE sql STABLE SECURITY DEFINER AS $$ SELECT 'o' $$", ""),
        ("INSERT INTO w1 (id) VALUES (9) RETURNING who = current_user", "t"),
    ])
    .await;
}

/// A `DEFAULT` may read no column, and says what is wrong with its constant.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_default_that_reads_a_column_is_refused() {
    in_order(&[""], &[
        ("CREATE TABLE q1 (id int, v int DEFAULT id)", "!0A000 cannot use column reference in DEFAULT expression"),
        ("CREATE TABLE q1 (id int, v text DEFAULT upper(id))", "!0A000 cannot use column reference in DEFAULT expression"),
        ("CREATE TABLE q1 (id int, v int DEFAULT 'zz')", "!22P02 invalid input syntax for type integer: \"zz\""),
        ("CREATE TABLE q1 (id int)", ""),
        ("ALTER TABLE q1 ADD v int DEFAULT id + 1", "!0A000 cannot use column reference in DEFAULT expression"),
        ("ALTER TABLE q1 ADD v int DEFAULT 'zz'", "!22P02 invalid input syntax for type integer: \"zz\""),
        ("ALTER TABLE q1 ALTER id SET DEFAULT id", "!0A000 cannot use column reference in DEFAULT expression"),
        ("ALTER TABLE q1 ALTER id SET DEFAULT 'zz'", "!22P02 invalid input syntax for type integer: \"zz\""),
        ("ALTER TABLE q1 ADD t text", ""),
        ("ALTER TABLE q1 ALTER id SET DEFAULT t", "!0A000 cannot use column reference in DEFAULT expression"),
        ("ALTER TABLE q1 ALTER id SET DEFAULT 'a'::text", "!42804 column \"id\" is of type integer but default expression is of type text"),
    ])
    .await;
}

/// Rows are placed, moved and found by a numeric, double precision, time or
/// bytea key as PostgreSQL has them: one zero, NaN above infinity, 1.0 and
/// 1.00 one value, a value rounded as the column keeps it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn numeric_double_time_and_bytea_place_rows() {
    in_order(&[""], &[
        ("create table pn (k numeric(6,2), v int) partition by range (k)", ""),
        ("create table pn1 partition of pn for values from (minvalue) to (0)", ""),
        ("create table pn2 partition of pn for values from (0) to (1.005)", ""),
        ("create table pn3 partition of pn for values from (1.005) to (10.5)", ""),
        ("create table pnx partition of pn for values from (10.499) to (11)", ""),
        ("insert into pn values (-0.004, 1), (-0.01, 2), (1.004, 3), (1.005, 4), ('1.00', 5), (10, 6), (10.494, 7)", ""),
        ("insert into pn values (10.495, 8)", ""),
        ("select tableoid::regclass, k, v from pn order by v", "pn2|0.00|1 / pn1|-0.01|2 / pn2|1.00|3 / pn3|1.01|4 / pn2|1.00|5 / pn3|10.00|6 / pn3|10.49|7 / pnx|10.50|8"),
        ("select v from pn where k = 1 order by v", "3 / 5"),
        ("select v from pn where k >= 1.0 and k < 1.005 order by v", "3 / 5"),
        ("select v from pn where k = '1.01'", "4"),
        ("update pn set k = -5 where v = 6", ""),
        ("select tableoid::regclass, k from pn where v = 6", "pn1|-5.00"),
        ("insert into pn2 values (7, 9)", "!23514 new row for relation \"pn2\" violates partition constraint"),
        ("create table ln (k numeric, v int) partition by list (k)", ""),
        ("create table ln1 partition of ln for values in (1.0, 2)", ""),
        ("create table lnx partition of ln for values in (1)", "!42P17 partition \"lnx\" would overlap partition \"ln1\""),
        ("create table ln2 partition of ln for values in (1.5, -0.0, null)", ""),
        ("insert into ln values (1, 1), (1.00, 2), (2.000, 3), (1.50, 4), (0, 5), (-0.0, 6), (null, 7), (1e0, 8)", ""),
        ("select tableoid::regclass, k, v from ln order by v", "ln1|1|1 / ln1|1.00|2 / ln1|2.000|3 / ln2|1.50|4 / ln2|0|5 / ln2|0.0|6 / ln2|NULL|7 / ln1|1|8"),
        ("select v from ln where k = 1.000 order by v", "1 / 2 / 8"),
        ("select v from ln where k = 0 order by v", "5 / 6"),
        ("insert into ln values (1.0001, 9)", "!23514 no partition of relation \"ln\" found for row (partition key \"k\" is '1.0001')"),
        ("create table pf (k double precision, v int) partition by range (k)", ""),
        ("create table pf1 partition of pf for values from (minvalue) to (0)", ""),
        ("create table pf2 partition of pf for values from (0) to (1.5)", ""),
        ("create table pf3 partition of pf for values from (1.5) to ('infinity')", ""),
        ("create table pf4 partition of pf for values from ('infinity') to ('nan')", ""),
        ("insert into pf values ('-infinity', 1), (-1e-300, 2), ('-0', 3), (0, 4), (1.4999999999999998, 5), (1.5, 6), (1e300, 7), ('infinity', 8)", ""),
        ("insert into pf values ('nan', 9)", "!23514 no partition of relation \"pf\" found for row (partition key \"k\" is 'NaN')"),
        ("create table pf5 partition of pf for values from ('nan') to (maxvalue)", ""),
        ("insert into pf values ('nan', 9)", ""),
        ("select tableoid::regclass, k, v from pf order by v", "pf1|-Infinity|1 / pf1|-1e-300|2 / pf2|-0|3 / pf2|0|4 / pf2|1.4999999999999998|5 / pf3|1.5|6 / pf3|1e+300|7 / pf4|Infinity|8 / pf5|NaN|9"),
        ("select v from pf where k = 0 order by v", "3 / 4"),
        ("select v from pf where k = '-0' order by v", "3 / 4"),
        ("select v from pf where k > 1.5 order by v", "7 / 8 / 9"),
        ("select v from pf where k = 'nan'", "9"),
        ("select v from pf where k < 'infinity' and k >= 1.5 order by v", "6 / 7"),
        ("create table lf (k double precision, v int) partition by list (k)", ""),
        ("create table lf1 partition of lf for values in (0, 'nan')", ""),
        ("create table lf2 partition of lf for values in (0.1, 'infinity')", ""),
        ("create table lfx partition of lf for values in ('-0')", "!42P17 partition \"lfx\" would overlap partition \"lf1\""),
        ("insert into lf values ('-0', 1), ('nan', 2), (0.1, 3), ('infinity', 4)", ""),
        ("select tableoid::regclass, v from lf order by v", "lf1|1 / lf1|2 / lf2|3 / lf2|4"),
        ("select v from lf where k = 0.1", "3"),
        ("create table pt (k time, v int) partition by range (k)", ""),
        ("create table pt1 partition of pt for values from ('00:00') to ('12:00')", ""),
        ("create table pt2 partition of pt for values from ('12:00') to (maxvalue)", ""),
        ("insert into pt values ('11:59:59.999999', 1), ('12:00', 2), ('04:05 PM', 3), ('00:00:00', 4), ('23:59:59', 5)", ""),
        ("select tableoid::regclass, k, v from pt order by v", "pt1|11:59:59.999999|1 / pt2|12:00:00|2 / pt2|16:05:00|3 / pt1|00:00:00|4 / pt2|23:59:59|5"),
        ("select v from pt where k < '12:00' order by v", "1 / 4"),
        ("select v from pt where k = '12:00:00.000'", "2"),
        ("create table pb (k bytea, v int) partition by range (k)", ""),
        ("create table pb1 partition of pb for values from ('\\x') to ('\\x80')", ""),
        ("create table pb2 partition of pb for values from ('\\x80') to ('\\xffff')", ""),
        ("insert into pb values ('\\x', 1), ('\\x7fff', 2), ('\\x80', 3), ('\\xff', 4), ('a', 5), ('\\xFFFE', 6)", ""),
        ("insert into pb values ('\\xffff', 7)", "!23514 no partition of relation \"pb\" found for row (partition key \"k\" is '\\xffff')"),
        ("select tableoid::regclass, k, v from pb order by v", "pb1|\\x|1 / pb1|\\x7fff|2 / pb2|\\x80|3 / pb2|\\xff|4 / pb1|\\x61|5 / pb2|\\xfffe|6"),
        ("select v from pb where k = '\\x7FFF'", "2"),
        ("select v from pb where k > '\\x7f' order by v", "2 / 3 / 4 / 6"),
        ("create table ts0 (k timestamp(0), v int) partition by range (k)", ""),
        ("create table ts1 partition of ts0 for values from ('2026-01-01') to ('2026-01-02')", ""),
        ("create table ts2 partition of ts0 for values from ('2026-01-02') to ('2026-01-03')", ""),
        ("insert into ts0 values ('2026-01-01 23:59:59.6', 1), ('2026-01-01 23:59:59.4', 2)", ""),
        ("select tableoid::regclass, k, v from ts0 order by v", "ts2|2026-01-02 00:00:00|1 / ts1|2026-01-01 23:59:59|2"),
    ])
    .await;
}

/// A table is attached by its columns' names, and must hold its rows to the
/// parent's NOT NULL and CHECKs; the parent's keys are made in it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_partition_may_have_its_columns_in_another_order() {
    in_order(&[""], &[
        ("create table p (a int, b text, c numeric) partition by range (a)", ""),
        ("create table q1 (b text, a int)", ""),
        ("create table q2 (b text, a int, c numeric, d int)", ""),
        ("create table q3 (b text, a bigint, c numeric)", ""),
        ("create table q4 (c numeric, b text, a int)", ""),
        ("create table q5 (a int, b text, c numeric(5,2))", ""),
        ("alter table p attach partition q1 for values from (0) to (10)", "!42804 child table is missing column \"c\""),
        ("alter table p attach partition q2 for values from (0) to (10)", "!42804 table \"q2\" contains column \"d\" not found in parent \"p\""),
        ("alter table p attach partition q3 for values from (0) to (10)", "!42804 child table \"q3\" has different type for column \"a\""),
        ("alter table p attach partition q5 for values from (0) to (10)", "!42804 child table \"q5\" has different type for column \"c\""),
        ("insert into q4 values (1.5, 'x', 1)", ""),
        ("alter table p attach partition q4 for values from (0) to (10)", ""),
        ("create table q6 partition of p for values from (10) to (20)", ""),
        ("select * from p", "1|x|1.5"),
        ("insert into p values (2, 'y', 2.5) returning *", "2|y|2.5"),
        ("insert into p values (3, 'z', 3.5), (13, 'w', 13.5) returning *", "3|z|3.5 / 13|w|13.5"),
        ("insert into p values (4)", ""),
        ("insert into p select 5, 'v', 5.5 returning p.*", "5|v|5.5"),
        ("insert into p select g, 'n' || g, g from generate_series(8, 11) g", ""),
        ("update p set c = c + 1 where a = 2 returning *", "2|y|3.5"),
        ("update p set c = c + 1 where a = 13 returning *, a + 1", "13|w|14.5|14"),
        ("update p set a = 12 where a = 4 returning a, p.*", "12|12|NULL|NULL"),
        ("delete from p where a = 3 returning *", "3|z|3.5"),
        ("delete from p where a in (13, 5) returning *", "5|v|5.5 / 13|w|14.5"),
        ("select * from p where a = 2", "2|y|3.5"),
        ("select p from p where a = 2", "(2,y,3.5)"),
        ("select * from p order by a", "1|x|1.5 / 2|y|3.5 / 8|n8|8 / 9|n9|9 / 10|n10|10 / 11|n11|11 / 12|NULL|NULL"),
        ("select * from q4 order by a", "1.5|x|1 / 3.5|y|2 / 8|n8|8 / 9|n9|9"),
        ("select count(*), sum(c) from p where a < 10", "4|22.0"),
        ("alter table p add e int default 7", ""),
        ("select * from p where a = 1", "1|x|1.5|7"),
        ("insert into p values (6, 's', 6, 6) returning *", "6|s|6|6"),
        ("select * from q4 where a = 6", "6|s|6|6"),
        ("update p set c = o.x from (values (6, 60)) o(k, x) where p.a = o.k returning p.*", "6|s|60|6"),
        ("delete from p using (values (6)) o(k) where p.a = o.k returning p.*, o.k", "6|s|60|6|6"),
        ("create table pbp (a int primary key, b int check (b > 0)) partition by range (a)", ""),
        ("create table pb1 (b int, a int)", ""),
        ("insert into pb1 values (1,1),(2,1)", ""),
        ("alter table pbp attach partition pb1 for values from (0) to (10)", "!42804 column \"a\" in child table \"pb1\" must be marked NOT NULL"),
        ("alter table pb1 alter a set not null", ""),
        ("alter table pbp attach partition pb1 for values from (0) to (10)", "!42804 child table is missing constraint \"pbp_b_check\""),
        ("alter table pb1 add constraint pbp_b_check check (b > 0)", ""),
        ("delete from pb1 where b = 2", ""),
        ("alter table pbp attach partition pb1 for values from (0) to (10)", ""),
        ("insert into pbp values (1, 3)", "!23505 duplicate key value violates unique constraint \"pb1_pkey\""),
        ("insert into pbp values (2, 3) on conflict (a) do update set b = 9", ""),
        ("insert into pbp values (2, 3) on conflict (a) do update set b = 9 returning *", "2|9"),
        ("insert into pbp values (3, 0)", "!23514 new row for relation \"pb1\" violates check constraint \"pbp_b_check\""),
        ("alter table pbp detach partition pb1", ""),
        ("alter table pbp attach partition pb1 for values from (0) to (10)", ""),
        ("select * from pbp order by a", "1|1 / 2|9"),
    ])
    .await;
}

/// An array's elements count in what CASE, COALESCE, GREATEST and UNION take
/// together, and are named in the refusal.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn arrays_of_two_kinds_are_no_one_type() {
    in_order(&[""], &[
        ("create table ar(id int, i int[], t text[], u uuid[], iv interval[], b bigint[], x int, tx text)", ""),
        ("insert into ar values (1,'{1}','{a}','{a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11}','{1 day}','{5}',7,'q')", ""),
        ("select i from ar union select x from ar", "!42804 UNION types integer[] and integer cannot be matched"),
        ("select t from ar union select x from ar", "!42804 UNION types text[] and integer cannot be matched"),
        ("select x from ar union select i from ar", "!42804 UNION types integer and integer[] cannot be matched"),
        ("select u from ar union select t from ar", "!42846 UNION could not convert type text[] to uuid[]"),
        ("select iv from ar union select t from ar", "!42846 UNION could not convert type text[] to interval[]"),
        ("select * from (select i from ar) q union select * from (select t from ar) r", "!42846 UNION could not convert type text[] to integer[]"),
        ("select * from (select t from ar) q union all select * from (select t from ar) r", "{a} / {a}"),
        ("select * from (select i from ar) q intersect select * from (select t from ar) r", "!42846 INTERSECT could not convert type text[] to integer[]"),
        ("select case when id = 1 then i else t end from ar", "!42846 CASE/WHEN could not convert type integer[] to text[]"),
        ("select case when id = 1 then t else i end from ar", "!42846 CASE/WHEN could not convert type text[] to integer[]"),
        ("select case when id = 1 then i else x end from ar", "!42804 CASE types integer and integer[] cannot be matched"),
        ("select case when id = 1 then i else b end from ar", "{1}"),
        ("select case when id = 1 then i when id = 2 then t end from ar", "!42846 CASE/WHEN could not convert type text[] to integer[]"),
        ("select case when id = 1 then x else tx end from ar", "!42804 CASE types text and integer cannot be matched"),
        ("select coalesce(i, t) from ar", "!42846 COALESCE could not convert type text[] to integer[]"),
        ("select coalesce(i, x) from ar", "!42804 COALESCE types integer[] and integer cannot be matched"),
        ("select coalesce(i, tx) from ar", "!42804 COALESCE types integer[] and text cannot be matched"),
        ("select coalesce(i, '{3}') from ar", "{1}"),
        ("select coalesce(t, array['b']), coalesce(i, array[3]) from ar", "{a}|{1}"),
        ("select coalesce(i, array['b']) from ar", "!42846 COALESCE could not convert type text[] to integer[]"),
        ("select coalesce(u, t) from ar", "!42846 COALESCE could not convert type text[] to uuid[]"),
        ("select greatest(i, t) from ar", "!42846 GREATEST could not convert type text[] to integer[]"),
        ("select least(iv, i) from ar", "!42846 LEAST could not convert type integer[] to interval[]"),
        ("select coalesce(array_positions(array[1,2], 2), i) from ar", "{2}"),
        ("select coalesce(array_positions(array[1,2], 2), t) from ar", "!42846 COALESCE could not convert type text[] to integer[]"),
        ("select pg_typeof(array_positions(array[1,2], 2))", "integer[]"),
    ])
    .await;
}

/// A session's temporary tables are in the catalogues, under the names it wrote,
/// in a schema of their own; one hides a permanent table of its name.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_temporary_table_is_in_the_catalogues() {
    in_order(&[""], &[
        ("create table tpp(a int)", ""),
        ("create temp table tp1(a int primary key, b text not null default 'x', c numeric(6,2))", ""),
        ("select relname, relkind, relpersistence from pg_class where relname = 'tp1'", "tp1|r|t"),
        ("select relname, relkind from pg_class where oid = 'tp1'::regclass", "tp1|r"),
        ("select attname from pg_attribute where attrelid = 'tp1'::regclass and attnum > 0 order by attnum", "a / b / c"),
        ("select attname from pg_attribute where attrelid = 'pg_temp.tp1'::regclass and attnum > 0 order by attnum", "a / b / c"),
        ("select a.attname, format_type(a.atttypid, a.atttypmod), a.attnotnull from pg_attribute a join pg_class c on c.oid = a.attrelid where c.relname = 'tp1' and a.attnum > 0 order by a.attnum", "a|integer|t / b|text|t / c|numeric(6,2)|f"),
        ("select 'tp1'::regclass", "tp1"),
        ("select 'pg_temp.tp1'::regclass", "tp1"),
        ("select to_regclass('pg_temp.tp1') is null, to_regclass('pg_temp.tpp') is null", "f|t"),
        ("select 'pg_temp.tpp'::regclass", "!42P01 relation \"pg_temp.tpp\" does not exist"),
        ("select i.indisprimary, c.relname from pg_index i join pg_class c on c.oid = i.indexrelid where i.indrelid = 'tp1'::regclass", "t|tp1_pkey"),
        ("select n.nspname like 'pg_temp%' from pg_class c join pg_namespace n on n.oid = c.relnamespace where c.relname = 'tp1'", "t"),
        ("select count(*) from pg_tables where schemaname = 'public' and tablename = 'tp1'", "0"),
        ("select table_name, table_type from information_schema.tables where table_name = 'tp1'", "tp1|LOCAL TEMPORARY"),
        ("select column_name, data_type, is_nullable from information_schema.columns where table_name = 'tp1' order by ordinal_position", "a|integer|NO / b|text|NO / c|numeric|YES"),
        ("select oid::regclass from pg_class where relname = 'tp1'", "tp1"),
        ("create temp table tpp(z text)", ""),
        ("select attname from pg_attribute where attrelid = 'tpp'::regclass and attnum > 0", "z"),
        ("select count(*) from pg_class where relname = 'tpp'", "2"),
        ("drop table tpp", ""),
        ("select attname from pg_attribute where attrelid = 'tpp'::regclass and attnum > 0", "a"),
        ("drop table tp1", ""),
        ("select count(*) from pg_class where relname = 'tp1'", "0"),
    ])
    .await;
}

/// A type the engine keeps as a text or a number is known to `pg_typeof` through
/// a derived table, and a `regclass` that is worked out shows its name.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn types_of_the_catalogues_through_a_query() {
    in_order(&[""], &[
        ("create table rt(id int, nm name, v text)", ""),
        ("create table ru(id int)", ""),
        ("insert into rt values (1,'b','x'),(2,'a','y')", ""),
        ("with x as (select nm from rt) select pg_typeof(nm) from x limit 1", "name"),
        ("select pg_typeof(n) from (select 'a'::name as n) q", "name"),
        ("select pg_typeof(n) from (select v::name as n from rt) q limit 1", "name"),
        ("select pg_typeof(v::name), pg_typeof(nm), pg_typeof(id) from rt limit 1", "name|name|integer"),
        ("select pg_typeof(n) from (select 5::oid as n) q", "oid"),
        ("select pg_typeof(n) from (select 'a'::varchar as n) q", "character varying"),
        ("select pg_typeof(n) from (select 'a'::\"char\" as n) q", "\"char\""),
        ("select pg_typeof(n) from (select 'rt'::regclass as n) q", "regclass"),
        ("select pg_typeof('rt'::regclass)", "regclass"),
        ("select pg_typeof(id), count(*) from rt group by pg_typeof(id)", "integer|2"),
        ("select case when true then pg_typeof(id) end from rt group by case when true then pg_typeof(id) end", "integer"),
        ("select 'rt'::regclass union select 'rt'::regclass", "rt"),
        ("select distinct 'rt'::regclass", "rt"),
        ("select distinct 'rt'::regclass, 1 from rt", "rt|1"),
        ("select c from (select 'rt'::regclass as c) q", "rt"),
        ("select * from (select 'rt'::regclass as c, 1 as k) q", "rt|1"),
        ("with q as (select 'rt'::regclass as n) select n, n as m from q", "rt|rt"),
        ("select case when true then 'rt'::regclass else 'ru'::regclass end", "rt"),
        ("select case when id = 1 then 'rt'::regclass else 'ru'::regclass end from rt order by id", "rt / ru"),
        ("select ('rt'::regclass)", "rt"),
        ("select (select 'rt'::regclass)", "rt"),
        ("select distinct 'int4'::regtype", "integer"),
        ("select case when true then 'int4'::regtype end", "integer"),
        ("select c from (select oid::regclass as c from pg_class where relname = 'rt') q", "rt"),
        ("select count(*) from (select 'rt'::regclass as c) q join pg_class p on p.oid = q.c", "1"),
        ("select count(*) from pg_class where oid = (select 'rt'::regclass from ru union all select 'rt'::regclass)", "1"),
        ("select count(*) from pg_class where oid in (select 'rt'::regclass from rt)", "1"),
        ("select count(*) from pg_class where oid = (select 'rt'::regclass from rt limit 1)", "1"),
        ("select 'pg_type'::regclass::oid = c from (select 'pg_type'::regclass as c) q", "t"),
    ])
    .await;
}

/// What a declaration may not hold is refused inside a block of PL/pgSQL too,
/// and a function that asks the clock or the session is no part of an index.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_declaration_in_a_body_and_functions_of_the_moment() {
    in_order(&[""], &[
        ("create table dd(id int, u int, d timestamptz, r text)", ""),
        ("insert into dd values (1,5), (2,6)", ""),
        ("do $$ begin alter table dd alter u type bigint using u + (select max(id) from dd); end $$", "!0A000 cannot use subquery in transform expression"),
        ("do $$ begin create unique index dd1 on dd(u) where u > (select min(id) from dd); end $$", "!0A000 cannot use subquery in index predicate"),
        ("do $$ begin execute 'create unique index dd2 on dd(u) where u > (select min(id) from dd)'; end $$", "!0A000 cannot use subquery in index predicate"),
        ("create function nowd() returns timestamptz language sql as 'select now()'", ""),
        ("create function who() returns text language sql as 'select current_user::text'", ""),
        ("create function twice(int) returns int language sql immutable as 'select $1 * 2'", ""),
        ("create unique index dd3 on dd(u) where d < nowd()", "!42P17 functions in index predicate must be marked IMMUTABLE"),
        ("create unique index dd3 on dd(u) where r like who()", "!42P17 functions in index predicate must be marked IMMUTABLE"),
        ("create index dd3 on dd(u) where r = who()", "!42P17 functions in index predicate must be marked IMMUTABLE"),
        ("create index dd3 on dd((r || who()))", "!42P17 functions in index expression must be marked IMMUTABLE"),
        ("create unique index dd3 on dd(u) where twice(id) > 2", ""),
        ("select u from dd order by id", "5 / 6"),
        ("select count(*) from pg_indexes where tablename = 'dd'", "1"),
    ])
    .await;
}

/// A partition has the parent's generated columns and no others; its own
/// expression counts.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_attached_table_has_the_generated_columns() {
    in_order(&[""], &[
        ("create table gp(a int, b int generated always as (a * 2) stored) partition by range(a)", ""),
        ("create table gc(a int, b int)", ""),
        ("alter table gp attach partition gc for values from (0) to (10)", "!42804 column \"b\" in child table must be a generated column"),
        ("create table gd(b int generated always as (a * 3) stored, a int)", ""),
        ("alter table gp attach partition gd for values from (0) to (10)", ""),
        ("insert into gp(a) values (1) returning *", "1|3"),
        ("create table gq(a int, b int) partition by range(a)", ""),
        ("create table ge(a int, b int generated always as (a * 3) stored)", ""),
        ("alter table gq attach partition ge for values from (0) to (10)", "!42804 column \"b\" in child table must not be a generated column"),
    ])
    .await;
}

/// `RETURNING WITH (OLD AS o)` over a partition with its columns in another
/// order, and a whole row of it, which has the parent's order.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rows_returned_from_another_order() {
    in_order(&[""], &[
        ("create table wp(a int, b text, c int) partition by range(a)", ""),
        ("create table wp2(c int, a int, b text)", ""),
        ("alter table wp attach partition wp2 for values from (0) to (10)", ""),
        ("insert into wp values (1, 'x', 2), (2, 'y', 3)", ""),
        ("update wp set c = 5 where a = 1 returning with (old as o, new as n) o.*, n.c", "1|x|2|5"),
        ("update wp set c = 6 where a = 1 returning with (old as o) *", "1|x|6"),
        ("update wp as p set c = 7 where a = 1 returning a as p, c", "1|7"),
        ("select row_to_json(wp) from wp where a = 1", "{\"a\":1,\"b\":\"x\",\"c\":7}"),
    ])
    .await;
    let db = db().await;
    let mut s = session(&db);
    for sql in [
        "create table wp(a int, b text, c int) partition by range(a)",
        "create table wp2(c int, a int, b text)",
        "alter table wp attach partition wp2 for values from (0) to (10)",
        "insert into wp values (1, 'x', 2)",
    ] {
        assert_eq!(said(q(&db, &mut s, sql).await), "", "{sql}");
    }
    for (sql, row) in [
        ("update wp set c = 3 returning row_to_json(wp)", "{\"a\":1,\"b\":\"x\",\"c\":3}"),
        ("update wp p set c = 3 returning a, p::text", "1|(1,x,3)"),
        ("update wp set c = 4 returning with (old as o) to_json(o)", "{\"a\":1,\"b\":\"x\",\"c\":3}"),
        ("update wp set b = wp::text returning b", "(1,x,4)"),
        ("delete from wp returning (wp).c", "4"),
        ("insert into wp values (1, 'x', 2) returning to_json(wp)", "{\"a\":1,\"b\":\"x\",\"c\":2}"),
    ] {
        assert_eq!(said(q(&db, &mut s, sql).await), row, "{sql}");
    }
    assert_eq!(said(q(&db, &mut s, "select * from wp").await), "1|x|2");
}

/// `COALESCE`, `GREATEST` and `CASE` of a `character varying` are one, and
/// compare with a `character(n)` without the blanks at the end.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_varchar_of_branches_beside_a_character() {
    in_order(&[""], &[
        ("create table vc(id int, v varchar, x text, c char(5))", ""),
        ("insert into vc values (1,'ab','ab','ab'),(2,'ab ','ab ','ab'),(3,null,null,'q')", ""),
        ("select id, coalesce(v,'q') = c, greatest(v,'a') = c, case when true then v end = c, coalesce(x,'q') = c, coalesce(v,x) = c from vc order by id", "1|t|t|t|t|t / 2|t|t|t|f|t / 3|t|f|NULL|t|NULL"),
        ("select id from vc where coalesce(v,'q') = 'ab '::char(5) order by id", "1 / 2"),
        ("select id from vc where c = coalesce(v,'q') order by id", "1 / 2 / 3"),
        ("select id from vc where greatest(v,'a') = c order by id", "1 / 2"),
        ("select id from vc where case when true then v end = c and id > 0 order by id", "1 / 2"),
        ("select count(*) from vc where c <> coalesce(v,'q')", "0"),
        ("select id from vc where c in (coalesce(v,'q')) order by id", "1 / 2 / 3"),
    ])
    .await;
}

/// A `regclass` out of a subquery is grouped by as any value.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_named_oid_is_grouped_by() {
    in_order(&[""], &[
        ("create table rt(id int)", ""),
        ("insert into rt values (1), (2)", ""),
        ("select c, count(*) from (select 'rt'::regclass as c from rt) q group by c", "rt|2"),
        ("select c, id from (select 'rt'::regclass as c, id from rt) q where c = 'rt'::regclass order by id", "rt|1 / rt|2"),
    ])
    .await;
}

/// A schema change is undone with its block wherever a comment, or more than
/// one space, stands in it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_schema_change_with_a_comment_is_undone_with_its_block() {
    let changes = [
        "-- n\nALTER TABLE co ALTER a SET DEFAULT 5",
        "/* n */ ALTER TABLE co ADD COLUMN q int",
        "ALTER /* n */ TABLE co ADD COLUMN q int, ADD COLUMN r int",
        "ALTER TABLE co -- RENAME TO cx\n ADD COLUMN q text DEFAULT '-- /* n'",
        "/* n */ ALTER TABLE co RENAME TO cn",
        "-- n\nDROP TABLE co",
        "DROP/* n */TABLE co",
        "DROP TABLE /* n */ co",
        "DROP  TABLE co",
        "DO $$ BEGIN DROP\nTABLE co; END $$",
        "/* n */ -- n\n CREATE TABLE cn (a int)",
        "CREATE TABLE -- n\n cn (a int)",
        "/* n */ CREATE INDEX co_i ON co (a)",
        "DO $$ BEGIN EXECUTE 'ALTER /* n */ TABLE co ADD COLUMN q int'; END $$",
        "DO $$ BEGIN DROP /* n */ TABLE co; END $$",
    ];
    let mut steps = vec![("CREATE TABLE co (a int)", ""), ("INSERT INTO co VALUES (1), (2)", "")];
    for change in changes {
        steps.extend([
            ("BEGIN", ""),
            (change, ""),
            ("ROLLBACK", ""),
            ("SELECT table_name, column_name, column_default FROM information_schema.columns WHERE table_name IN ('co', 'cn')", "co|a|NULL"),
            ("SELECT count(*) FROM pg_indexes WHERE tablename = 'co'", "0"),
            ("SELECT a FROM co ORDER BY a", "1 / 2"),
        ]);
    }
    // One that no block may hold is given none.
    steps.extend([
        ("CREATE TABLE rp (id int PRIMARY KEY, v int) PARTITION BY HASH (id) PARTITIONS 4", ""),
        ("-- n\nALTER TABLE rp MERGE PARTITIONS FOR (id = 1), FOR (id = 2)", ""),
    ]);
    // Kept as written where it is a value.
    steps.extend([
        ("/* n */ ALTER TABLE co -- n\n ADD COLUMN q text DEFAULT '-- /* n'", ""),
        ("SELECT DISTINCT q FROM co", "-- /* n"),
        ("ALTER TABLE co ALTER q DROP DEFAULT", ""),
        ("/* n */ ALTER TABLE co ADD COLUMN z int, ALTER COLUMN q TYPE int USING q::int", "!22P02 invalid input syntax for type integer: \"-- /* n\""),
        ("SELECT * FROM co ORDER BY a", "1|-- /* n / 2|-- /* n"),
    ]);
    in_order(&[""], &steps).await;
}
