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
