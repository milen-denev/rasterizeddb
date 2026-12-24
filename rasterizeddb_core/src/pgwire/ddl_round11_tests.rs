//! What a declaration may hold and what its columns, keys and partitions are
//! made of. Every answer is PostgreSQL 18's, written as in `type_round_tests`.

use super::feature_round_tests::{db, q};
use super::owner_tests::session;
use super::type_round_tests::said;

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
    ])
    .await;
}
