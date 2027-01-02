//! An `UPDATE`, `DELETE` or `INSERT` with words that no part of it takes is
//! refused and changes nothing (`rql::whole_clauses`), on every kind of table
//! and on every way in; and the forms beside them run. Every answer is
//! PostgreSQL 18's.

use super::feature_round_tests::{db, db_for, ok};
use super::owner_tests::{Session, session};
use super::statement_forms_tests::said;
use super::*;

/// The kinds of table: how `t` is made, and what else is needed for it.
fn kinds() -> Vec<(&'static str, &'static str)> {
    let mut kinds = vec![
        ("CREATE TABLE t (id int PRIMARY KEY, v int, s text)", ""),
        ("CREATE TEMP TABLE t (id int PRIMARY KEY, v int, s text)", ""),
        (
            "CREATE TABLE t (id int PRIMARY KEY, v int, s text) PARTITION BY RANGE (id)",
            "CREATE TABLE t1 PARTITION OF t FOR VALUES FROM (0) TO (100)",
        ),
        ("CREATE TABLE t (id int PRIMARY KEY, v int, s text) PARTITION BY HASH (id) PARTITIONS 4", ""),
        (
            "CREATE TABLE t (id int PRIMARY KEY, v int, s text)",
            "CREATE FUNCTION same() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF TG_OP = 'DELETE' THEN RETURN OLD; END IF; \
             RETURN NEW; END $$; CREATE TRIGGER each_row BEFORE UPDATE OR DELETE ON t FOR EACH ROW EXECUTE FUNCTION same()",
        ),
        (
            "CREATE TABLE base (id int PRIMARY KEY, v int, s text)",
            "CREATE VIEW t AS SELECT id, v, s FROM base",
        ),
    ];
    if cfg!(feature = "columnar") {
        kinds.push(("CREATE TABLE t (id int PRIMARY KEY, v int, s text) USING column_only", ""));
    }
    kinds
}

const REFUSED: &[(&str, &str)] = &[
    ("DELETE FROM t USING u WHER t.id = u.id", "t"),
    ("DELETE FROM t USING u x WHER t.id = x.id", "WHER"),
    ("DELETE FROM t x junk USING u WHERE x.id = u.id", "junk"),
    ("UPDATE t SET v = 0 FROM u WHER t.id = u.id", "t"),
    ("UPDATE t SET v = 0 FROM u x WHER t.id = x.id", "WHER"),
    ("UPDATE t SET s = 'x' WHRE id = 1", "WHRE"),
    ("UPDATE t SET s = 'x' LIMIT 1", "LIMIT"),
    ("UPDATE t SET (v, s) = (1, 'x' junk)", "junk"),
    ("UPDATE t SET v = 99 WHERE RETURNING id", "RETURNING"),
    ("UPDATE t WITH SET v = 0", "WITH"),
    ("UPDATE t AS a WHERE a.id = 1 SET v = (SELECT 1)", "WHERE"),
    ("DELETE FROM t WHERE id IN (SELECT id FROM u WHERE)", ")"),
    ("DELETE FROM t WHERE id IN (SELECT u.id FROM u, w x WHER u.id = 1)", "WHER"),
    ("WITH d AS (SELECT u.id FROM u, w x WHER u.id = 1) DELETE FROM t USING d WHERE t.id = d.id", "WHER"),
    ("WITH d AS (DELETE FROM t USING u x WHER t.id = 1 RETURNING t.id) SELECT count(*) FROM d", "WHER"),
    ("DELETE FROM t LIMIT", "LIMIT"),
    ("DELETE FROM t OFFSET", "OFFSET"),
    ("DELETE FROM t ORDER", "ORDER"),
    ("DELETE FROM t GROUP WHERE id = 1", "GROUP"),
    ("DELETE FROM t WHERE v > 0 LIMIT 1", "LIMIT"),
    ("DELETE FROM t WHERE v > 0 GROUP BY id", "GROUP"),
    ("DELETE FROM t RETURNING id WHERE id = 1", "WHERE"),
    ("DELETE FROM t USING u WHERE u.id = 1 LIMIT 1", "LIMIT"),
    ("UPDATE t SET v = 0 WHERE v > 0 ORDER BY id LIMIT 1", "ORDER"),
    ("UPDATE t SET s = 'x' RETURNING id WHERE id = 1", "WHERE"),
    ("INSERT INTO t (id v, s) VALUES (9, 'z')", "v"),
    ("INSERT INTO t VALUES (9, 9, 'z') WHERE id = 1", "WHERE"),
    ("INSERT INTO t (id, v, s) junk VALUES (9, 9, 'z')", "junk"),
    ("INSERT INTO t VALUES (9, 9, 'z' junk)", "junk"),
    ("INSERT INTO t VALUES (9, 9, 'z'), (10, 10,)", ")"),
    ("INSERT INTO t VALUES (1, 9, 'z') ON CONFLICT (id) WHER v = 1 DO NOTHING", "WHER"),
    ("INSERT INTO t VALUES (1, 9, 'z') ON CONFLICT (id) DO UPDATE t SET v = 9", "t"),
    ("INSERT INTO t VALUES (1, 9, 'z') ON CONFLICT (id) DO UPDATE SET s = 'x' WHRE t.id = 2", "WHRE"),
    ("INSERT INTO t VALUES (9, 9, 'z') ON CONFLICT DO NOTHING WHERE id = 1", "WHERE"),
    ("EXPLAIN ANALYZE DELETE FROM t USING u x WHER t.id = x.id", "WHER"),
    ("PREPARE never AS UPDATE t SET s = 'x' WHRE id = 1", "WHRE"),
    ("COPY (UPDATE t SET v = 0 WHERE RETURNING id) TO STDOUT", "RETURNING"),
];

async fn made(db: &Arc<Database>, table: &str, then: &str) -> Session {
    let mut s = session(db);
    ok(db, &mut s, table).await;
    if !then.is_empty() {
        ok(db, &mut s, then).await;
    }
    for sql in [
        "INSERT INTO t VALUES (1, 10, 'a'), (2, 20, 'b'), (3, 30, 'c')",
        "CREATE TABLE u (id int)",
        "CREATE TABLE w (id int)",
        "INSERT INTO u VALUES (1)",
        "INSERT INTO w VALUES (1), (2)",
    ] {
        ok(db, &mut s, sql).await;
    }
    s
}

const AS_MADE: &str = "1|10|a;2|20|b;3|30|c";
const ALL: &str = "SELECT id, v, s FROM t ORDER BY id";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_write_with_a_word_left_over_changes_nothing() {
    for (table, then) in kinds() {
        let placed = db_for(table).await;
        let db: &Arc<Database> = &placed;
        let mut s = made(db, table, then).await;
        for (sql, word) in REFUSED {
            assert_eq!(said(db, &mut s, sql).await, format!("42601 syntax error at or near \"{word}\""), "{sql} ({table} {then})");
            assert_eq!(said(db, &mut s, ALL).await, AS_MADE, "{sql} ({table} {then})");
        }
        for sql in ["UPDATE t SET v = 99 WHERE", "DELETE FROM t WHERE", "UPDATE t SET s ="] {
            assert_eq!(said(db, &mut s, sql).await, "42601 syntax error at end of input", "{sql} ({table})");
        }
        for sql in [
            "DELETE FROM t USING t WHERE true",
            "DELETE FROM t USING u t WHERE true",
            "UPDATE t SET v = 0 FROM t WHERE true",
        ] {
            assert_eq!(said(db, &mut s, sql).await, "42712 table name \"t\" specified more than once", "{sql} ({table})");
        }
        let unnamed = "INSERT INTO t VALUES (1, 9, 'z') ON CONFLICT DO UPDATE SET v = 9";
        assert_eq!(
            said(db, &mut s, unnamed).await,
            "42601 ON CONFLICT DO UPDATE requires inference specification or constraint name",
            "{table}"
        );
        assert_eq!(said(db, &mut s, ALL).await, AS_MADE, "{table} {then}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_forms_beside_them_run() {
    for (table, then) in kinds() {
        let placed = db_for(table).await;
        let db: &Arc<Database> = &placed;
        let mut s = made(db, table, then).await;
        for (sql, left) in [
            ("UPDATE t SET s = 'x'\n  'y' WHERE id = 1", "1|10|xy;2|20|b;3|30|c"),
            ("UPDATE t SET s = 'x' || s, v = -v + 1 WHERE id = 1", "1|-9|xa;2|20|b;3|30|c"),
            ("UPDATE t AS a SET v = CASE WHEN a.id = 1 THEN 5 ELSE a.v END", "1|5|a;2|20|b;3|30|c"),
            ("UPDATE t SET (v, s) = (1, 'x') WHERE id = 2", "1|10|a;2|1|x;3|30|c"),
            ("UPDATE t SET s = text 'x' WHERE id = 1", "1|10|x;2|20|b;3|30|c"),
            ("UPDATE t SET v = 0 FROM u WHERE t.id = u.id", "1|0|a;2|20|b;3|30|c"),
            ("DELETE FROM t USING u WHERE t.id = u.id", "2|20|b;3|30|c"),
            ("DELETE FROM t WHERE id = (SELECT id FROM u ORDER BY id LIMIT 1) RETURNING id, v AS after", "2|20|b;3|30|c"),
            ("DELETE FROM t USING u, w x WHERE t.id = x.id AND u.id = 1", "3|30|c"),
            ("DELETE FROM t WHERE id IN (SELECT u.id FROM u, w x WHERE u.id = x.id)", "2|20|b;3|30|c"),
            ("INSERT INTO t VALUES (9, 9, 'x'\n'y'), (8, 8, NULL)", "1|10|a;2|20|b;3|30|c;8|8|NULL;9|9|xy"),
            ("INSERT INTO t (id, v, s) SELECT 9, 9, 'z'", "1|10|a;2|20|b;3|30|c;9|9|z"),
        ] {
            ok(db, &mut s, "BEGIN").await;
            ok(db, &mut s, sql).await;
            assert_eq!(said(db, &mut s, ALL).await, left, "{sql} ({table} {then})");
            ok(db, &mut s, "ROLLBACK").await;
        }
        assert_eq!(said(db, &mut s, ALL).await, AS_MADE, "{table} {then}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_body_is_held_to_it_too() {
    let db = db().await;
    let mut s = made(&db, "CREATE TABLE t (id int PRIMARY KEY, v int, s text)", "").await;
    for sql in [
        "DO $$ BEGIN UPDATE t SET s = 'x' WHRE id = 1; END $$",
        "DO $$ BEGIN DELETE FROM t USING u x WHER t.id = x.id; END $$",
        "DO $$ DECLARE n int := 1; BEGIN UPDATE t SET v = n WHERE; END $$",
    ] {
        assert!(said(&db, &mut s, sql).await.starts_with("42601 syntax error at "), "{sql}");
        assert_eq!(said(&db, &mut s, ALL).await, AS_MADE, "{sql}");
    }
    ok(&db, &mut s, "DO $$ DECLARE n int := 1; BEGIN UPDATE t SET v = n, s = 'x' WHERE id = n; DELETE FROM t USING w WHERE t.id = w.id AND w.id = 2; END $$")
        .await;
    assert_eq!(said(&db, &mut s, ALL).await, "1|1|x;3|30|c");
}

/// The condition of a query's comma list, dropped with the word before it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_word_behind_an_alias_is_refused_in_a_query() {
    let db = db().await;
    let mut s = made(&db, "CREATE TABLE t (id int PRIMARY KEY, v int, s text)", "").await;
    for sql in ["SELECT t.id FROM t, w x WHER t.id = x.id", "SELECT q.id FROM (SELECT t.id FROM t, w x WHER t.id = x.id) q"] {
        assert!(said(&db, &mut s, sql).await.starts_with("42601 "), "{sql}");
    }
    assert_eq!(said(&db, &mut s, "SELECT t.id FROM t, w AS x WHERE t.id = x.id ORDER BY t.id").await, "1;2");
    assert_eq!(said(&db, &mut s, "SELECT t.id FROM public.t t, w x WHERE t.id = x.id ORDER BY t.id FOR UPDATE").await, "1;2");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_view_of_only_a_partitioned_table_writes_no_partition() {
    let db = db().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE p (id int PRIMARY KEY, v int) PARTITION BY RANGE (id)",
        "CREATE TABLE p1 PARTITION OF p FOR VALUES FROM (0) TO (100)",
        "INSERT INTO p VALUES (1, 1), (2, 2)",
        "CREATE VIEW own AS SELECT id, v FROM ONLY p",
        "CREATE VIEW above AS SELECT id, v FROM own WHERE v > 0",
        "CREATE VIEW whole AS SELECT id, v FROM p",
    ] {
        ok(&db, &mut s, sql).await;
    }
    let all = "SELECT id, v FROM p ORDER BY id";
    for sql in [
        "UPDATE own SET v = 7",
        "UPDATE own SET v = 7 WHERE id = 1",
        "DELETE FROM own",
        "DELETE FROM above WHERE id = 1",
    ] {
        ok(&db, &mut s, sql).await;
        assert_eq!(said(&db, &mut s, all).await, "1|1;2|2", "{sql}");
    }
    ok(&db, &mut s, "INSERT INTO own VALUES (3, 3)").await;
    ok(&db, &mut s, "UPDATE whole SET v = 7 WHERE id = 1").await;
    assert_eq!(said(&db, &mut s, all).await, "1|7;2|2;3|3");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn over_the_native_protocol() {
    let db = db().await;
    let mut s = made(&db, "CREATE TABLE t (id int PRIMARY KEY, v int, s text)", "").await;
    for (sql, word) in REFUSED.iter().filter(|(sql, _)| !sql.starts_with("COPY") && !sql.starts_with("PREPARE")) {
        let answer = crate::core::database::run_native_query_for_tests(sql, db.clone()).await;
        assert_eq!(answer.first(), Some(&3), "{sql}");
        assert_eq!(String::from_utf8_lossy(&answer[1..]), format!("syntax error at or near \"{word}\""), "{sql}");
        assert_eq!(said(&db, &mut s, ALL).await, AS_MADE, "{sql}");
    }
}
