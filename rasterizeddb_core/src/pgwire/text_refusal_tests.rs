//! Statements with words that belong to no part of them, sent as a client
//! sends them: each is refused before anything of it is run, and beside it the
//! forms that are right are answered.

use super::feature_round_tests::{Placed, column, db, db_for, ok, q};
use super::owner_tests::{Session, session};
use super::*;

const WAYS: [&str; 3] = [
    "CREATE TABLE t (id INT PRIMARY KEY, v INT)",
    "CREATE TABLE t (id INT PRIMARY KEY, v INT) PARTITION BY HASH (id) PARTITIONS 4",
    "CREATE TABLE t (id INT, v INT) PARTITION BY RANGE (id)",
];

async fn filled(create: &str) -> (Placed, Session) {
    let db = db_for(create).await;
    let mut s = session(&db);
    ok(&db, &mut s, create).await;
    if create.ends_with("RANGE (id)") {
        ok(&db, &mut s, "CREATE TABLE t1 PARTITION OF t FOR VALUES FROM (0) TO (100)").await;
    }
    ok(&db, &mut s, "INSERT INTO t VALUES (1, 10), (2, 20), (3, 30)").await;
    ok(&db, &mut s, "CREATE TABLE s (id INT PRIMARY KEY, v INT)").await;
    ok(&db, &mut s, "INSERT INTO s VALUES (1, 100), (2, 200), (4, 400)").await;
    (db, s)
}

async fn rows(db: &Arc<Database>, s: &mut Session) -> Vec<String> {
    column(&ok(db, s, "SELECT id || ':' || v FROM t ORDER BY id").await)
}

/// `sql` is refused with `code` and `t` has the rows it had.
async fn refused(db: &Arc<Database>, s: &mut Session, sql: &str, code: &str) {
    let before = rows(db, s).await;
    let error = match q(db, s, sql).await {
        Ok(rows) => panic!("{sql}: answered {rows:?}"),
        Err(error) => error,
    };
    assert!(error.split('\0').any(|field| field.strip_prefix('C') == Some(code)), "{sql}: {error}");
    assert_eq!(rows(db, s).await, before, "{sql}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_merge_with_a_word_of_no_clause_changes_nothing() {
    for create in WAYS {
        let (db, mut s) = filled(create).await;
        for tail in [
            "ON t.id = s.id WHEN MATCHED THEN DELETE WHERE t.id = 1",
            "ON t.id = s.id WHEN MATCHED THEN DELETE LIMIT 1",
            "ON t.id = s.id WHEN MATCHED THEN DELETE WHEN MATCHD AND t.id = 1 THEN DO NOTHING",
            "ON t.id = s.id WHEN MATCHED THEN DO NOTHING junk WHEN NOT MATCHED THEN INSERT VALUES (s.id, s.v)",
            "ON t.id = s.id WHEN NOT MATCHED THEN INSERT VALUES (s.id, s.v) WHERE s.id > 100",
            "ON t.id = s.id WHEN MATCHED THEN UPDATE WHERE t.id = 1 SET v = 0",
            "ON t.id = s.id WHEN MATCHED THEN UPDATE SET v = 0 WHERE t.id = 1",
            "ON WHEN MATCHED THEN DELETE",
            "ON t.id = s.id WHERE t.id = 1 WHEN MATCHED THEN DELETE",
        ] {
            refused(&db, &mut s, &format!("MERGE INTO t USING s {tail}"), "42601").await;
            refused(&db, &mut s, &format!("EXPLAIN ANALYZE MERGE INTO t USING s {tail}"), "42601").await;
        }
        refused(&db, &mut s, "MERGE INTO t AS a WHERE a.id = 1 USING s ON a.id = s.id WHEN MATCHED THEN DELETE", "42601").await;
        // One in a WITH, behind a change that is right.
        refused(
            &db,
            &mut s,
            "WITH a AS (DELETE FROM t WHERE id = 3 RETURNING id), \
             b AS (MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN DELETE LIMIT 1 RETURNING t.id) SELECT * FROM a",
            "42601",
        )
        .await;
        ok(
            &db,
            &mut s,
            "MERGE INTO t AS a USING s ON a.id = s.id WHEN MATCHED AND a.id = 1 THEN DELETE \
             WHEN MATCHED THEN UPDATE SET v = CASE WHEN s.v > 1 THEN s.v ELSE 0 END \
             WHEN NOT MATCHED THEN INSERT (id, v) VALUES (s.id, s.v)",
        )
        .await;
        assert_eq!(rows(&db, &mut s).await, ["2:200", "3:30", "4:400"], "{create}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_carriage_return_ends_a_line_comment() {
    for create in WAYS {
        let (db, mut s) = filled(create).await;
        ok(&db, &mut s, "DELETE FROM t -- of one\r WHERE id = 1").await;
        assert_eq!(rows(&db, &mut s).await, ["2:20", "3:30"], "{create}");
        ok(&db, &mut s, "UPDATE t SET v = 0 -- of one\rWHERE id = 2").await;
        ok(&db, &mut s, "DO $$ BEGIN DELETE FROM t -- of one\r WHERE id = 3; END $$").await;
        assert_eq!(rows(&db, &mut s).await, ["2:0"], "{create}");
        ok(&db, &mut s, "MERGE INTO t USING s ON t.id = s.id -- of one\r AND t.id = 7 WHEN MATCHED THEN DELETE").await;
        assert_eq!(rows(&db, &mut s).await, ["2:0"], "{create}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_comment_left_open_changes_nothing() {
    for create in WAYS {
        let (db, mut s) = filled(create).await;
        for sql in [
            "DELETE FROM t /* WHERE id = 1",
            "DELETE FROM t /* a /* b */ WHERE id = 1",
            "DELETE FROM t WHERE id = 1; DELETE FROM t /*",
            "EXPLAIN ANALYZE DELETE FROM t /* WHERE id = 1",
            "DO $$ BEGIN DELETE FROM t /* WHERE id = 1; END $$",
            "DO $$ BEGIN EXECUTE 'DELETE FROM t /* WHERE id = 1'; END $$",
            "CREATE FUNCTION away() RETURNS void LANGUAGE plpgsql AS $$ BEGIN DELETE FROM t /* WHERE id = 1; END $$",
        ] {
            refused(&db, &mut s, sql, "42601").await;
        }
        assert_eq!(column(&ok(&db, &mut s, "SELECT count(*) FROM pg_proc WHERE proname = 'away'").await), ["0"]);
        ok(&db, &mut s, "DELETE /* a /* b */ c */ FROM t /* d */ WHERE id = 1 /* e */").await;
        assert_eq!(rows(&db, &mut s).await, ["2:20", "3:30"], "{create}");
        assert_eq!(column(&ok(&db, &mut s, "SELECT '/* no comment', 1 AS \"/*\"").await), ["/* no comment"]);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_backslash_is_not_misread_with_standard_strings_off() {
    let (db, mut s) = filled(WAYS[0]).await;
    let shown = "SHOW standard_conforming_strings";
    ok(&db, &mut s, "SET standard_conforming_strings = on").await;
    assert_eq!(column(&ok(&db, &mut s, shown).await), ["on"]);
    // Read as it is written: the string ends at the second quote.
    assert_eq!(column(&ok(&db, &mut s, "SELECT 'a\\'").await), ["a\\"]);
    ok(&db, &mut s, "SET standard_conforming_strings = off").await;
    assert_eq!(column(&ok(&db, &mut s, shown).await), ["off"]);
    refused(&db, &mut s, "DELETE FROM t WHERE 'x' = 'a\\' OR true --'", "0A000").await;
    ok(&db, &mut s, "DELETE FROM t WHERE 'a''b' = E'a\\'b' AND id = 1").await;
    assert_eq!(rows(&db, &mut s).await, ["2:20", "3:30"]);
    ok(&db, &mut s, "RESET standard_conforming_strings").await;
    assert_eq!(column(&ok(&db, &mut s, shown).await), ["on"]);
    assert_eq!(column(&ok(&db, &mut s, "SELECT 'a\\'").await), ["a\\"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copy_of_what_gives_no_rows_is_not_run() {
    for create in WAYS {
        let (db, mut s) = filled(create).await;
        for (query, code) in [
            ("DELETE FROM t", "0A000"),
            ("UPDATE t SET v = 0", "0A000"),
            ("INSERT INTO t VALUES (9, 9)", "0A000"),
            ("WITH a AS (SELECT 1) DELETE FROM t", "0A000"),
            ("WITH\"a\" AS (SELECT 1) DELETE FROM t", "0A000"),
            ("(WITH a AS (SELECT 1) DELETE FROM t)", "0A000"),
            ("MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN DELETE", "0A000"),
            ("SELECT * INTO n FROM t", "0A000"),
            ("TRUNCATE t", "42601"),
            ("DROP TABLE t", "42601"),
            ("ALTER TABLE t DROP COLUMN v", "42601"),
            ("CREATE TABLE n AS SELECT 1 AS a", "42601"),
        ] {
            refused(&db, &mut s, &format!("COPY ({query}) TO STDOUT"), code).await;
        }
        assert!(!db.has_table("n"));
        ok(&db, &mut s, "PREPARE away AS DELETE FROM t").await;
        refused(&db, &mut s, "COPY (EXECUTE away) TO STDOUT", "0A000").await;
        ok(&db, &mut s, "PREPARE seen AS SELECT 1").await;
        ok(&db, &mut s, "COPY (EXECUTE seen) TO STDOUT").await;
        ok(&db, &mut s, "COPY (DELETE FROM t WHERE id = 1 RETURNING*) TO STDOUT").await;
        ok(&db, &mut s, "COPY (WITH a AS (DELETE FROM t WHERE id = 2 RETURNING id) SELECT * FROM a) TO STDOUT").await;
        for query in ["SELECT 1", "(SELECT 1)", "VALUES (1)", "TABLE t", "WITH a AS (SELECT 1 AS b) SELECT b FROM a"] {
            ok(&db, &mut s, &format!("COPY ({query}) TO STDOUT")).await;
        }
        assert_eq!(rows(&db, &mut s).await, ["3:30"], "{create}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_with_changes_rows_at_the_top_level_alone() {
    for create in WAYS {
        let (db, mut s) = filled(create).await;
        let away = "WITH d AS (DELETE FROM t RETURNING *) SELECT * FROM d";
        for sql in [
            format!("SELECT * FROM ({away}) x"),
            format!("SELECT * FROM s WHERE id IN ({away})"),
            "SELECT * FROM (WITH\"d\" AS (DELETE FROM t RETURNING *) SELECT * FROM d) x".to_string(),
            "SELECT * FROM (WITH RECURSIVE a (x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM a WHERE x < 3) SEARCH DEPTH FIRST BY x SET o, \
             d AS (DELETE FROM t RETURNING id) SELECT * FROM a) x"
                .to_string(),
            format!("EXPLAIN ANALYZE SELECT * FROM ({away}) x"),
            format!("WITH a AS ({away}) SELECT * FROM a"),
            format!("DO $$ BEGIN PERFORM * FROM ({away}) x; END $$"),
            format!("CREATE VIEW w AS SELECT * FROM ({away}) x"),
            format!("CREATE VIEW w AS {away}"),
            format!("CREATE VIEW w AS ({away})"),
            format!("CREATE MATERIALIZED VIEW w AS {away}"),
            format!("CREATE TABLE w AS SELECT * FROM ({away}) x"),
        ] {
            refused(&db, &mut s, &sql, "0A000").await;
        }
        assert!(!db.has_table("w"));
        ok(&db, &mut s, "CREATE VIEW w AS SELECT * FROM (WITH d AS (SELECT id FROM t) SELECT * FROM d) x").await;
        assert_eq!(ok(&db, &mut s, "SELECT * FROM w").await.len(), 3, "{create}");
        ok(&db, &mut s, "WITH d AS (DELETE FROM t WHERE id = 1 RETURNING *) SELECT * FROM d").await;
        // (Of a table with partitions it is not taken.)
        let made = if create.ends_with("RANGE (id)") { "" } else { "CREATE TABLE n AS " };
        ok(&db, &mut s, &format!("{made}WITH d AS (DELETE FROM t WHERE id = 2 RETURNING *) SELECT * FROM d")).await;
        assert_eq!(rows(&db, &mut s).await, ["3:30"], "{create}");
        // The body of a function is a statement of its own.
        ok(
            &db,
            &mut s,
            "CREATE FUNCTION away() RETURNS SETOF int LANGUAGE sql AS $$ WITH d AS (DELETE FROM t RETURNING id) SELECT id FROM d $$",
        )
        .await;
        assert_eq!(column(&ok(&db, &mut s, "SELECT * FROM away()").await), ["3"], "{create}");
        assert!(rows(&db, &mut s).await.is_empty(), "{create}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_comma_between_nothing_changes_nothing() {
    for create in WAYS {
        let (db, mut s) = filled(create).await;
        for sql in [
            "DELETE FROM t WHERE id = 1,",
            "DELETE FROM t WHERE , id = 1",
            "DELETE FROM t WHERE WHERE id = 1",
            "DELETE FROM t WHERE id IN (3,,1)",
            "DELETE FROM t WHERE id IN (1,)",
            "DELETE FROM t WHERE id NOT IN (,1)",
            "DELETE FROM t WHERE (id = 1,)",
            "DELETE FROM t WHERE id = 1, RETURNING id",
            "UPDATE t SET v = 0 WHERE id = 1,",
            "UPDATE t SET v = greatest(1,, 5)",
            "DELETE FROM t WHERE id IN (SELECT id FROM s WHERE id IN (1,))",
            "WITH d AS (DELETE FROM t WHERE id IN (1,) RETURNING id) SELECT * FROM d",
            "DO $$ BEGIN DELETE FROM t WHERE id IN (1,); END $$",
            "DO $$ BEGIN EXECUTE 'DELETE FROM t WHERE id IN (1,)'; END $$",
            "CREATE FUNCTION away() RETURNS void LANGUAGE sql AS 'DELETE FROM t WHERE id IN (1,)'",
            "INSERT INTO t SELECT id, v, FROM s WHERE id = 4",
        ] {
            refused(&db, &mut s, sql, "42601").await;
        }
        ok(&db, &mut s, "DELETE FROM t WHERE id IN (1, 2) AND 'a,,b' <> '(,)' -- ,)").await;
        ok(&db, &mut s, "DELETE FROM t WHERE id IN ()").await;
        assert_eq!(rows(&db, &mut s).await, ["3:30"], "{create}");
    }
}

/// The same in the extended protocol, whose text is read at Parse.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_statement_to_prepare_is_read_the_same() {
    let db = db().await;
    let mut s = session(&db);
    for (sql, code) in [
        ("DELETE FROM t WHERE id IN ($1,)", "42601"),
        ("DELETE FROM t /* WHERE id = $1", "42601"),
        ("SELECT 1 /* a */", ""),
    ] {
        s.state.error_in_batch = false;
        let message = [&b"\0"[..], sql.as_bytes(), &b"\0\0\0"[..]].concat();
        Box::pin(handle_parse(&db, &mut s.state, &mut s.server, &message)).await.unwrap();
        let kind = tokio::io::AsyncReadExt::read_u8(&mut s.client).await.unwrap();
        let length = tokio::io::AsyncReadExt::read_i32(&mut s.client).await.unwrap() as usize;
        let mut body = vec![0u8; length - 4];
        tokio::io::AsyncReadExt::read_exact(&mut s.client, &mut body).await.unwrap();
        assert_eq!(kind, if code.is_empty() { b'1' } else { b'E' }, "{sql}");
        let body = String::from_utf8_lossy(&body);
        assert!(code.is_empty() || body.split('\0').any(|field| field.strip_prefix('C') == Some(code)), "{sql}: {body}");
    }
}
