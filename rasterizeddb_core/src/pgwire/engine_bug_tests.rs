//! Engine bugs the client crate's ORM work found (2026-11-17), each checked
//! against PostgreSQL 17 and pinned here through a pgwire session.

use super::owner_tests::{Session, ok, session};
use super::*;
use tokio::io::AsyncReadExt;

async fn db() -> Arc<Database> {
    crate::replication::test_support::in_memory_database().await
}

fn sqlstate_of(error: &str) -> &str {
    error
        .split('\0')
        .find_map(|field| field.strip_prefix('C'))
        .unwrap_or("")
}

type Rows = Vec<Vec<Option<String>>>;

/// Runs `sql` and returns its rows as text (`None` for NULL), or the error.
async fn rows(db: &Arc<Database>, s: &mut Session, sql: &str) -> Result<Rows, String> {
    Box::pin(execute_recorded(
        db,
        &mut s.state,
        &mut s.server,
        sql,
        &[],
        false,
        None,
    ))
    .await
    .unwrap_or_else(|e| panic!("{sql}: {e}"));
    let mut out = Vec::new();
    loop {
        let kind = s.client.read_u8().await.unwrap();
        let len = s.client.read_i32().await.unwrap() as usize;
        let mut body = vec![0u8; len - 4];
        s.client.read_exact(&mut body).await.unwrap();
        match kind {
            b'D' => {
                let n = i16::from_be_bytes([body[0], body[1]]) as usize;
                let mut at = 2;
                let mut row = Vec::with_capacity(n);
                for _ in 0..n {
                    let l = i32::from_be_bytes(body[at..at + 4].try_into().unwrap());
                    at += 4;
                    if l < 0 {
                        row.push(None);
                    } else {
                        let l = l as usize;
                        row.push(Some(
                            String::from_utf8_lossy(&body[at..at + l]).into_owned(),
                        ));
                        at += l;
                    }
                }
                out.push(row);
            }
            b'C' => return Ok(out),
            b'E' => return Err(String::from_utf8_lossy(&body).to_string()),
            _ => {}
        }
    }
}

async fn one(db: &Arc<Database>, s: &mut Session, sql: &str) -> Rows {
    rows(db, s, sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
}

fn r(values: &[Option<&str>]) -> Vec<Option<String>> {
    values.iter().map(|v| v.map(str::to_string)).collect()
}

/// A per-row NULL assigned to a `NOT NULL` column is 23502, whatever
/// produced it. Only a constant NULL was refused; `SET n = m`, `n + m`,
/// `NULLIF` and a `CASE` that is NULL for one row stored the type's zero
/// (or `''`) and reported success.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_computed_null_into_a_not_null_column_is_refused() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE n1 (id BIGINT PRIMARY KEY, n BIGINT NOT NULL, m BIGINT, s TEXT NOT NULL, t TEXT)").await;
    ok(
        &db,
        &mut s,
        "INSERT INTO n1 VALUES (1, 5, NULL, 'a', NULL), (2, 6, 7, 'b', 'x')",
    )
    .await;

    for sql in [
        "UPDATE n1 SET n = m WHERE id = 1",
        "UPDATE n1 SET n = n + m",
        "UPDATE n1 SET n = NULLIF(n, 5)",
        "UPDATE n1 SET n = CASE WHEN id = 1 THEN NULL ELSE n END",
        "UPDATE n1 SET s = t",
        "UPDATE n1 SET s = CASE WHEN id = 1 THEN NULL ELSE s END",
    ] {
        let e = rows(&db, &mut s, sql).await.expect_err(sql);
        assert_eq!(sqlstate_of(&e), "23502", "{sql}: {e}");
    }
    // Nothing of a refused statement was written, not even the rows before
    // the one that failed.
    assert_eq!(
        one(&db, &mut s, "SELECT id, n, s FROM n1 ORDER BY id").await,
        vec![
            r(&[Some("1"), Some("5"), Some("a")]),
            r(&[Some("2"), Some("6"), Some("b")])
        ]
    );

    // ON CONFLICT … DO UPDATE goes the same way.
    let e = rows(
        &db,
        &mut s,
        "INSERT INTO n1 VALUES (1, 1, 1, 'z', NULL) ON CONFLICT (id) DO UPDATE SET n = n1.m",
    )
    .await
    .expect_err("conflict update to NULL");
    assert_eq!(sqlstate_of(&e), "23502", "{e}");

    // A nullable column still takes a computed NULL, and a NOT NULL one a
    // computed value.
    assert_eq!(
        one(&db, &mut s, "UPDATE n1 SET t = CASE WHEN id = 2 THEN NULL END, n = COALESCE(m, 0) + 1 RETURNING id, n, t").await.len(),
        2
    );
    assert_eq!(
        one(&db, &mut s, "SELECT id, n, t FROM n1 ORDER BY id").await,
        vec![
            r(&[Some("1"), Some("1"), None]),
            r(&[Some("2"), Some("8"), None])
        ]
    );
}

/// A literal reaching an UPDATE through an expression (a `CASE` branch, a
/// `COALESCE` fallback) is read by the column's type, as the same literal
/// written directly is. A bytea stored the escape's characters (`'\x0909'`
/// as six bytes) and an array column read back as NULL.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_literal_through_an_expression_is_read_as_the_column_type() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE b2 (id BIGINT PRIMARY KEY, b BYTEA, a TEXT[], ia INT[], ip INET, r INT4RANGE)").await;
    ok(&db, &mut s, "INSERT INTO b2 (id) VALUES (1), (2)").await;
    ok(
        &db,
        &mut s,
        "UPDATE b2 SET b = CASE WHEN id = 1 THEN '\\x0909' ELSE b END, a = CASE WHEN id = 1 THEN '{x,y}' ELSE a END, \
         ia = CASE WHEN id = 1 THEN '{1,2,3}' ELSE ia END, ip = CASE WHEN id = 1 THEN '10.0.0.1/8' ELSE ip END, \
         r = CASE WHEN id = 1 THEN '[1,5)' ELSE r END",
    )
    .await;
    assert_eq!(
        one(
            &db,
            &mut s,
            "SELECT id, length(b), b, a[2], ia[3], ip, r FROM b2 ORDER BY id"
        )
        .await,
        vec![
            r(&[
                Some("1"),
                Some("2"),
                Some("\\x0909"),
                Some("y"),
                Some("3"),
                Some("10.0.0.1/8"),
                Some("[1,5)")
            ]),
            r(&[Some("2"), None, None, None, None, None, None]),
        ]
    );
    ok(
        &db,
        &mut s,
        "UPDATE b2 SET b = COALESCE(b, '\\x01'), a = COALESCE(a, '{q}')",
    )
    .await;
    assert_eq!(
        one(&db, &mut s, "SELECT b, a FROM b2 WHERE id = 2").await,
        vec![r(&[Some("\\x01"), Some("{q}")])]
    );
    // What the type's input refuses is refused, and nothing is written.
    for (sql, state) in [
        (
            "UPDATE b2 SET b = CASE WHEN id = 1 THEN '\\xzz' ELSE b END",
            "22023",
        ),
        (
            "UPDATE b2 SET ia = CASE WHEN id = 1 THEN '{1,x}' ELSE ia END",
            "22P02",
        ),
    ] {
        let e = rows(&db, &mut s, sql).await.expect_err(sql);
        assert_eq!(sqlstate_of(&e), state, "{sql}: {e}");
    }
    assert_eq!(
        one(&db, &mut s, "SELECT b, ia[1] FROM b2 WHERE id = 1").await,
        vec![r(&[Some("\\x0909"), Some("1")])]
    );
}

/// `ADD CONSTRAINT IF NOT EXISTS name FOREIGN KEY …` adds the key under its
/// own name, and a second run is a no-op. `IF NOT EXISTS` was taken out only
/// for UNIQUE: a foreign key read `IF` as its name, so a live key called "if"
/// was stored and the second run failed as a duplicate of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn add_constraint_if_not_exists_names_a_foreign_key_and_a_check_properly() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE p3 (id BIGINT PRIMARY KEY)").await;
    ok(
        &db,
        &mut s,
        "CREATE TABLE c3 (id BIGINT PRIMARY KEY, p BIGINT, v BIGINT)",
    )
    .await;
    ok(&db, &mut s, "INSERT INTO p3 VALUES (1)").await;
    for _ in 0..2 {
        ok(&db, &mut s, "ALTER TABLE c3 ADD CONSTRAINT IF NOT EXISTS c3_p_fk FOREIGN KEY (p) REFERENCES p3 (id)").await;
        ok(
            &db,
            &mut s,
            "ALTER TABLE c3 ADD CONSTRAINT IF NOT EXISTS c3_v_chk CHECK (v > 0)",
        )
        .await;
    }
    // Without IF NOT EXISTS, the name is taken.
    let e = rows(
        &db,
        &mut s,
        "ALTER TABLE c3 ADD CONSTRAINT c3_p_fk FOREIGN KEY (p) REFERENCES p3 (id)",
    )
    .await
    .expect_err("a second key under the name");
    assert_eq!(sqlstate_of(&e), "42710", "{e}");

    let e = rows(&db, &mut s, "INSERT INTO c3 VALUES (1, 99, 1)")
        .await
        .expect_err("an orphan");
    assert_eq!(sqlstate_of(&e), "23503", "{e}");
    assert!(e.contains("\"c3_p_fk\""), "{e}");
    let e = rows(&db, &mut s, "INSERT INTO c3 VALUES (2, 1, -1)")
        .await
        .expect_err("a failed check");
    assert_eq!(sqlstate_of(&e), "23514", "{e}");
    assert!(e.contains("\"c3_v_chk\""), "{e}");
    ok(&db, &mut s, "INSERT INTO c3 VALUES (3, 1, 1)").await;

    // There is no constraint called "if", and each one drops by its name.
    let e = rows(&db, &mut s, "ALTER TABLE c3 DROP CONSTRAINT \"if\"")
        .await
        .expect_err("no such constraint");
    assert_eq!(sqlstate_of(&e), "42704", "{e}");
    ok(&db, &mut s, "ALTER TABLE c3 DROP CONSTRAINT c3_p_fk").await;
    ok(&db, &mut s, "ALTER TABLE c3 DROP CONSTRAINT c3_v_chk").await;
    ok(&db, &mut s, "INSERT INTO c3 VALUES (4, 99, -1)").await;
}

/// A key the block wrote itself, written again inside a savepoint, is a
/// duplicate (23505). The uniqueness check compared the row's writer with
/// the savepoint's id, took the block's own row for another transaction's
/// write in flight, and answered 40001, which a retrying caller replayed for
/// nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_duplicate_of_the_blocks_own_key_inside_a_savepoint_is_23505() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE b4 (id BIGINT PRIMARY KEY, u BIGINT UNIQUE, a BIGINT, b BIGINT, UNIQUE (a, b))").await;
    for (setup, duplicate) in [
        ("SAVEPOINT s", "INSERT INTO b4 VALUES (1, 2, 2, 2)"),
        (
            "SAVEPOINT s; INSERT INTO b4 VALUES (2, 2, 2, 2); ROLLBACK TO s",
            "INSERT INTO b4 VALUES (1, 3, 3, 3)",
        ),
        (
            "SAVEPOINT s; INSERT INTO b4 VALUES (2, 2, 2, 2); RELEASE s",
            "INSERT INTO b4 VALUES (2, 3, 3, 3)",
        ),
        (
            "SAVEPOINT s; SAVEPOINT t",
            "INSERT INTO b4 VALUES (4, 1, 4, 4)",
        ),
        ("SAVEPOINT s", "INSERT INTO b4 VALUES (3, 3, 1, 1)"),
    ] {
        ok(&db, &mut s, "BEGIN").await;
        ok(&db, &mut s, "INSERT INTO b4 VALUES (1, 1, 1, 1)").await;
        for sql in setup.split("; ") {
            ok(&db, &mut s, sql).await;
        }
        let e = rows(&db, &mut s, duplicate).await.expect_err(duplicate);
        assert_eq!(sqlstate_of(&e), "23505", "{setup}; {duplicate}: {e}");
        ok(&db, &mut s, "ROLLBACK").await;
    }

    // A key a rolled-back savepoint wrote is free again, and ON CONFLICT
    // inside a savepoint sees the block's own row.
    ok(&db, &mut s, "BEGIN").await;
    ok(&db, &mut s, "INSERT INTO b4 VALUES (1, 1, 1, 1)").await;
    ok(&db, &mut s, "SAVEPOINT s").await;
    ok(&db, &mut s, "INSERT INTO b4 VALUES (2, 2, 2, 2)").await;
    ok(&db, &mut s, "ROLLBACK TO s").await;
    ok(&db, &mut s, "INSERT INTO b4 VALUES (2, 2, 2, 2)").await;
    ok(
        &db,
        &mut s,
        "INSERT INTO b4 VALUES (1, 6, 6, 6) ON CONFLICT (id) DO UPDATE SET u = 70",
    )
    .await;
    ok(&db, &mut s, "COMMIT").await;
    assert_eq!(
        one(&db, &mut s, "SELECT id, u FROM b4 ORDER BY id").await,
        vec![r(&[Some("1"), Some("70")]), r(&[Some("2"), Some("2")])]
    );
}

/// `ROLLBACK TO` or `RELEASE` of a savepoint that does not exist fails the
/// block (3B001), as in PostgreSQL; it was answered and the block went on, so
/// its COMMIT committed. In a failed block `SAVEPOINT` and `RELEASE` are
/// refused (25P02): a RELEASE run there merged away the savepoint a ROLLBACK
/// TO would have revived the block from.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unknown_savepoint_fails_the_block() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE b5 (id BIGINT PRIMARY KEY)").await;

    for unknown in [
        "ROLLBACK TO nosuch",
        "RELEASE nosuch",
        "RELEASE SAVEPOINT nosuch",
    ] {
        ok(&db, &mut s, "BEGIN").await;
        ok(&db, &mut s, "INSERT INTO b5 VALUES (1)").await;
        let e = rows(&db, &mut s, unknown).await.expect_err(unknown);
        assert_eq!(sqlstate_of(&e), "3B001", "{unknown}: {e}");
        let e = rows(&db, &mut s, "SELECT 1")
            .await
            .expect_err("a failed block");
        assert_eq!(sqlstate_of(&e), "25P02", "{unknown}: {e}");
        ok(&db, &mut s, "COMMIT").await;
        assert_eq!(
            one(&db, &mut s, "SELECT count(*) FROM b5").await,
            vec![r(&[Some("0")])],
            "{unknown}"
        );
    }

    // Under a savepoint, ROLLBACK TO it revives the block.
    ok(&db, &mut s, "BEGIN").await;
    ok(&db, &mut s, "INSERT INTO b5 VALUES (1)").await;
    ok(&db, &mut s, "SAVEPOINT a").await;
    ok(&db, &mut s, "INSERT INTO b5 VALUES (2)").await;
    rows(&db, &mut s, "RELEASE nosuch")
        .await
        .expect_err("unknown");
    for refused in ["RELEASE a", "SAVEPOINT b"] {
        let e = rows(&db, &mut s, refused).await.expect_err(refused);
        assert_eq!(sqlstate_of(&e), "25P02", "{refused}: {e}");
    }
    ok(&db, &mut s, "ROLLBACK TO a").await;
    ok(&db, &mut s, "COMMIT").await;
    assert_eq!(
        one(&db, &mut s, "SELECT id FROM b5").await,
        vec![r(&[Some("1")])]
    );

    // Outside a block, each is 25P01.
    for sql in ["SAVEPOINT a", "ROLLBACK TO a", "RELEASE a"] {
        let e = rows(&db, &mut s, sql).await.expect_err(sql);
        assert_eq!(sqlstate_of(&e), "25P01", "{sql}: {e}");
    }
}

/// `now()` over the native protocol is the statement's start under
/// autocommit, one instant for every call: with no statement clock set,
/// each call read the wall clock, so `INSERT … VALUES (now(), now())` stored
/// two different times.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn native_now_is_one_instant_per_statement() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE t6 (id BIGINT PRIMARY KEY, a TIMESTAMPTZ, b TIMESTAMPTZ, c TIMESTAMPTZ DEFAULT now())").await;
    for id in 1..=20 {
        let out = crate::core::database::run_native_query_for_tests(
            &format!("INSERT INTO t6 (id, a, b) VALUES ({id}, now(), now())"),
            db.clone(),
        )
        .await;
        assert_ne!(out.first(), Some(&3), "{}", String::from_utf8_lossy(&out));
    }
    assert_eq!(
        one(&db, &mut s, "SELECT count(*) FROM t6 WHERE a = b AND a = c").await,
        vec![r(&[Some("20")])]
    );
}

/// A scalar subquery folded into a constant keeps its type in a select list:
/// written as quoted text, `(SELECT now()) = now()` compared a string with a
/// timestamp and was false, a date or interval could not take part in
/// arithmetic, a boolean was the number 1, and a `timestamp` was refused.
/// `CURRENT_DATE` is a `date` (it was a midnight timestamptz), and
/// `interval + timestamp` is a timestamp, as the other order was.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_folded_subquery_keeps_its_type_and_current_date_is_a_date() {
    let db = db().await;
    let mut s = session(&db);
    let t = Some("t");
    for sql in [
        "SELECT (SELECT now()) = now()",
        "SELECT (SELECT now()) - now() = interval '0 seconds'",
        "SELECT (SELECT now()::timestamp) = now()::timestamp",
        "SELECT (SELECT '2024-01-01'::date) = '2024-01-01'::date",
        "SELECT (SELECT current_date) + 1 = current_date + 1",
        "SELECT (SELECT interval '1 day') + now() > now()",
        "SELECT (SELECT true) AND true",
        "SELECT (SELECT '10:00'::time) < '11:00'::time",
        "SELECT current_date = now()::date",
        "SELECT '1 day'::interval + '2024-01-01 00:00+00'::timestamptz = '2024-01-02 00:00+00'::timestamptz",
    ] {
        assert_eq!(one(&db, &mut s, sql).await, vec![r(&[t])], "{sql}");
    }
    assert_eq!(
        one(
            &db,
            &mut s,
            "SELECT pg_typeof((SELECT now())), pg_typeof(current_date), pg_typeof((SELECT true))"
        )
        .await,
        vec![r(&[
            Some("timestamp with time zone"),
            Some("date"),
            Some("boolean")
        ])]
    );
    // A stored `timestamp` is the same eight bytes as a `timestamptz`: read
    // through a subquery it stays a `timestamp`, shown with no offset, bare,
    // under max/min, and through a join (left untyped there).
    ok(
        &db,
        &mut s,
        "CREATE TABLE tz (id BIGINT PRIMARY KEY, t TIMESTAMP, z TIMESTAMPTZ)",
    )
    .await;
    ok(
        &db,
        &mut s,
        "INSERT INTO tz VALUES (1, '2024-01-01 10:00', '2024-01-01 10:00+00')",
    )
    .await;
    assert_eq!(
        one(
            &db,
            &mut s,
            "SELECT (SELECT t FROM tz), (SELECT max(t) FROM tz), (SELECT max(z) FROM tz), \
             (SELECT a.t FROM tz a JOIN tz b ON a.id = b.id), pg_typeof((SELECT min(t) FROM tz))"
        )
        .await,
        vec![r(&[
            Some("2024-01-01 10:00:00"),
            Some("2024-01-01 10:00:00"),
            Some("2024-01-01 10:00:00+00"),
            Some("2024-01-01 10:00:00"),
            Some("timestamp without time zone"),
        ])]
    );
    // A predicate's subquery stays an untyped constant, read as the column.
    ok(
        &db,
        &mut s,
        "CREATE TABLE t9 (id BIGINT PRIMARY KEY, d DATE, ts TIMESTAMPTZ, b BOOLEAN)",
    )
    .await;
    ok(&db, &mut s, "INSERT INTO t9 VALUES (1, '2024-01-01', '2024-01-01 10:00+00', true), (2, '2024-02-01', '2024-02-01 10:00+00', false)").await;
    for (sql, want) in [
        ("SELECT id FROM t9 WHERE d = (SELECT max(d) FROM t9)", "2"),
        ("SELECT id FROM t9 WHERE ts < (SELECT max(ts) FROM t9)", "1"),
        (
            "SELECT id FROM t9 WHERE b = (SELECT b FROM t9 WHERE id = 1)",
            "1",
        ),
        (
            "SELECT (SELECT max(d) FROM t9) - d FROM t9 WHERE id = 1",
            "31",
        ),
    ] {
        assert_eq!(one(&db, &mut s, sql).await, vec![r(&[Some(want)])], "{sql}");
    }
}

/// `MIN`/`MAX` of an expression that yields a `timestamp` (without time
/// zone) is one, as of a column: `max(greatest(ts, d))` was described as
/// `timestamptz` and shown with `+00` (found against PostgreSQL 17,
/// 2026-12-03). And a date column against a single-value subquery's
/// timestamp, off midnight, is compared at its midnight.
#[tokio::test(flavor = "multi_thread")]
async fn max_of_a_timestamp_expression_is_a_timestamp() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE mx (id BIGINT PRIMARY KEY, d DATE, t TIMESTAMP, z TIMESTAMPTZ)").await;
    ok(
        &db,
        &mut s,
        "INSERT INTO mx VALUES (1, '2024-01-01', '2024-01-01 00:00', '2024-01-01 00:00+00'), \
         (2, '2024-01-03', '2024-01-02 12:00', '2024-01-02 12:00+00')",
    )
    .await;
    assert_eq!(
        one(
            &db,
            &mut s,
            "SELECT max(greatest(t, d)), min(coalesce(t, d)), max(t + interval '1 hour'), max(greatest(z, d)), \
             pg_typeof(max(greatest(t, d))), pg_typeof(max(greatest(z, d))) FROM mx"
        )
        .await,
        vec![r(&[
            Some("2024-01-03 00:00:00"),
            Some("2024-01-01 00:00:00"),
            Some("2024-01-02 13:00:00"),
            Some("2024-01-03 00:00:00+00"),
            Some("timestamp without time zone"),
            Some("timestamp with time zone"),
        ])]
    );
    for (sql, want) in [
        ("SELECT count(*) FROM mx WHERE d = (SELECT max(t) FROM mx)", "0"),
        ("SELECT count(*) FROM mx WHERE d < (SELECT max(t) FROM mx)", "1"),
        ("SELECT count(*) FROM mx WHERE d > (SELECT max(z) FROM mx)", "1"),
        ("SELECT count(*) FROM mx WHERE t = (SELECT max(t) FROM mx)", "1"),
        ("SELECT count(*) FROM mx WHERE (d > '2024-01-02') <> true", "1"),
    ] {
        assert_eq!(one(&db, &mut s, sql).await, vec![r(&[Some(want)])], "{sql}");
    }
}

/// A difference of two timestamp columns compared with an interval, and a
/// timestamp's time of day compared with a time. The scan subtracted the
/// stored integers and compared them with the interval's bytes (`tz - ts >
/// interval '1 hour'` kept every row), and read `ts::time > '06:00'` as the
/// timestamp against a timestamp (no row); both answered without an error
/// (found against PostgreSQL 17, 2026-12-03). Each expectation is its answer.
#[tokio::test(flavor = "multi_thread")]
async fn timestamp_differences_and_times_of_day_compare_as_postgresql_does() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE tdiff (id BIGINT PRIMARY KEY, ts TIMESTAMP, tz TIMESTAMPTZ, tm TIME)").await;
    ok(
        &db,
        &mut s,
        "INSERT INTO tdiff VALUES \
         (1, '2024-01-01 00:00:00', '2024-01-01 00:00:00+00', '00:00'), \
         (2, '2024-01-01 12:00:00', '2024-01-02 00:00:00+00', '12:00'), \
         (3, '2024-01-04 00:00:00', '2024-01-03 05:00:00+00', '05:00'), \
         (4, '2024-01-05 01:00:00', NULL, NULL), \
         (5, NULL, '2024-01-05 00:00:00+00', '23:59:59')",
    )
    .await;
    for (clause, want) in [
        ("tz - ts > interval '1 hour'", "2"),
        ("tz - ts > '1 hour'::interval", "2"),
        ("(tz - ts) > interval '1 hour'", "2"),
        ("interval '1 hour' < tz - ts", "2"),
        ("tz - ts = interval '12 hours'", "2"),
        ("tz - ts < interval '0'", "3"),
        ("tz - ts <= interval '0'", "1,3"),
        ("ts - tz >= interval '19 hours'", "3"),
        ("ts - ts = interval '0'", "1,2,3,4"),
        ("NOT (tz - ts > interval '1 hour')", "1,3"),
        ("id > 1 AND tz - ts < interval '13 hours'", "2,3"),
        ("ts::time > '06:00'", "2"),
        ("ts::time > '06:00'::time", "2"),
        ("ts::time = '12:00'", "2"),
        ("ts::time < '06:00'", "1,3,4"),
        ("CAST(ts AS time) >= '01:00'", "2,4"),
        ("tz::time > '04:00'", "3"),
        ("NOT (ts::time < '06:00')", "2"),
        ("ts::time BETWEEN '06:00' AND '13:00'", "2"),
        ("ts::time IN ('00:00', '01:00')", "1,3,4"),
        ("ts::time NOT IN ('00:00', '01:00')", "2"),
        ("tz - ts BETWEEN interval '0' AND interval '12 hours'", "1,2"),
        ("tz - ts IN (interval '0', interval '1 second')", "1"),
        ("tz - ts IS NOT NULL", "1,2,3"),
        ("tz - ts IS NULL", "4,5"),
        ("tm - interval '1 hour' > '05:00'", "1,2,5"),
        // A time column, with and without the cast it already has.
        ("tm > '06:00'", "2,5"),
        ("tm::time > '06:00'", "2,5"),
        ("tm = '05:00'", "3"),
        // One timestamp column beside constants, as before.
        ("ts > '2024-01-01 06:00:00'::timestamp - interval '1 hour'", "2,3,4"),
        ("ts - interval '1 day' >= '2024-01-03'", "3,4"),
        ("ts - '2024-01-01'::timestamp > interval '1 day'", "3,4"),
    ] {
        let sql = format!("SELECT string_agg(id::text, ',' ORDER BY id) FROM tdiff WHERE {clause}");
        assert_eq!(one(&db, &mut s, &sql).await, vec![r(&[Some(want)])], "{clause}");
    }
}

/// A constant NULL test or a comparison with NULL anywhere in a WHERE
/// clause answers as PostgreSQL does. The optional-filter pattern `($1 IS
/// NULL OR col = $1)`, once a parameter is inlined, was refused for a NULL
/// value (0A000 "NULL literals are not supported yet") and a syntax error at
/// `IS` for any other. Found by the MySQL/SQL Server front ends.
#[tokio::test(flavor = "multi_thread")]
async fn null_constants_in_a_where_clause_answer_as_postgresql_does() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE pn (id INT PRIMARY KEY, customer TEXT, n INT)").await;
    ok(&db, &mut s, "INSERT INTO pn VALUES (1,'a',1),(2,NULL,NULL),(3,'b',3)").await;
    // Each count checked against PostgreSQL 17's answer for these rows.
    for (condition, expected) in [
        ("(customer = NULL OR (NULL IS NULL))", "3"),
        ("NULL IS NULL", "3"),
        ("NULL IS NOT NULL", "0"),
        ("('a' IS NULL OR customer = 'a')", "1"),
        ("('a' IS NOT NULL AND customer = 'a')", "1"),
        ("(5 IS NULL OR n = 5)", "0"),
        ("(NULL IS NULL OR n = NULL)", "3"),
        ("(NULL::text IS NULL OR customer = NULL::text)", "3"),
        ("(NULL::int4 IS NULL OR n = NULL::int4)", "3"),
        ("('a'::text IS NOT NULL AND customer = 'a'::text)", "1"),
        ("customer IS NULL OR NULL IS NOT NULL", "1"),
        ("NOT (NULL IS NULL)", "0"),
        ("NOT NULL IS NULL", "0"),
        ("id = 1 AND NOT ('a' IS NULL)", "1"),
        ("(NULL IS NULL) IS TRUE", "3"),
        // Comparisons with NULL are unknown, whichever side and operator.
        ("NULL = customer", "0"),
        ("NULL = NULL", "0"),
        ("n > NULL", "0"),
        ("n >= NULL OR id = 1", "1"),
        ("customer = NULL::text", "0"),
        ("NOT (NULL = customer)", "0"),
        ("NOT (customer = NULL::text)", "0"),
        ("(customer = NULL) IS UNKNOWN", "3"),
        ("NULL", "0"),
        // NULL as a value, not a condition, is left to what reads it.
        ("customer IN (NULL)", "0"),
        ("customer IS NOT NULL", "2"),
        ("coalesce(customer, NULL) = 'a'", "1"),
        ("customer = 'x NULL IS NULL'", "0"),
    ] {
        let sql = format!("SELECT count(*) FROM pn WHERE {condition}");
        assert_eq!(one(&db, &mut s, &sql).await, vec![r(&[Some(expected)])], "{sql}");
    }
    // The same through UPDATE and DELETE.
    ok(&db, &mut s, "UPDATE pn SET n = 9 WHERE (NULL IS NULL OR customer = NULL) AND id = 3").await;
    assert_eq!(one(&db, &mut s, "SELECT n FROM pn WHERE id = 3").await, vec![r(&[Some("9")])]);
    ok(&db, &mut s, "DELETE FROM pn WHERE NULL::text IS NOT NULL OR id = 99").await;
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM pn").await, vec![r(&[Some("3")])]);
}

/// An unknown column under an alias is 42703 naming the column, as without
/// one: `nope AS "Nope"` was 42601 naming `nope AS "Nope"`.
#[tokio::test(flavor = "multi_thread")]
async fn an_unknown_column_under_an_alias_is_undefined_column() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE ua (id INT PRIMARY KEY)").await;
    for (sql, name) in [
        // In PostgreSQL's words (`error_position::pg_wording`).
        ("SELECT nope AS \"Nope\" FROM ua", "column \"nope\" does not exist"),
        ("SELECT id, nope AS x FROM ua", "column \"nope\" does not exist"),
        ("SELECT nope x FROM ua", "column \"nope\" does not exist"),
        ("SELECT ua.nope AS x FROM ua", "column ua.nope does not exist"),
        ("SELECT nope FROM ua", "column \"nope\" does not exist"),
    ] {
        let e = rows(&db, &mut s, sql).await.expect_err(sql);
        assert_eq!(sqlstate_of(&e), "42703", "{sql}: {e}");
        assert!(e.contains(name) && !e.contains(" AS ") && !e.contains("nope x"), "{sql}: {e}");
    }
}

/// An optional filter with a NULL parameter, after the first conjunct:
/// `x AND (col = NULL OR …)` failed to compile ("unexpected RPar after the
/// end of the expression", 42601). SqlClient's `GetSchema("Tables")` sends
/// exactly this shape with its NULL restrictions.
#[tokio::test(flavor = "multi_thread")]
async fn an_optional_filter_after_the_first_conjunct_compiles() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE nt (a TEXT, b TEXT)").await;
    ok(&db, &mut s, "INSERT INTO nt VALUES ('x', 'p'), ('y', NULL)").await;
    for (condition, expected) in [
        ("a = 'x' and (a = NULL or a = 'x')", "1"),
        ("(a = NULL or (1 = 1)) and (a = NULL or (1 = 1))", "2"),
        ("(a = NULL or (NULL is null)) and (a = NULL or (NULL is null))", "2"),
        ("(a = NULL or a = 'x') and a = 'x'", "1"),
        ("(a = NULL or a = 'x') and (a = NULL or a = 'x')", "1"),
        ("(a = 'x' or (NULL is null)) and (a = 'x' or (NULL is null))", "2"),
        ("(a = NULL or (NULL is null)) and (b = NULL or (NULL is null)) and (a = 'y' or ('y' is null))", "1"),
        ("(a = 'x' or ('x' is null)) and (b = NULL or (NULL is null))", "1"),
    ] {
        let sql = format!("SELECT count(*) FROM nt WHERE {condition}");
        assert_eq!(one(&db, &mut s, &sql).await, vec![r(&[Some(expected)])], "{sql}");
    }
}

/// A correlated scalar subquery inside a derived table or a CTE body is
/// evaluated per outer row, as at the top level. Its text reached the
/// select-list parser instead, which read it as an expression over the
/// outer row: `'t'` for every row, `max(ms.id)` under an aggregate, the
/// outer ids under `string_agg` — no error. Found by the SQL Server front
/// end. Each expected value is PostgreSQL 17's for these rows.
#[tokio::test(flavor = "multi_thread")]
async fn a_correlated_subquery_inside_a_derived_table_reads_each_row() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE mt (id int PRIMARY KEY, v text)").await;
    ok(&db, &mut s, "INSERT INTO mt VALUES (1,'A'),(2,'gone')").await;
    ok(&db, &mut s, "CREATE TABLE ms (id int, v text)").await;
    ok(&db, &mut s, "INSERT INTO ms VALUES (1,'A'),(3,'C')").await;
    let cases: [(&str, Rows); 9] = [
        (
            "SELECT j FROM (SELECT (SELECT max(mt.v) FROM mt WHERE mt.id = ms.id) AS j FROM ms) AS z ORDER BY j",
            vec![r(&[Some("A")]), r(&[None])],
        ),
        (
            "SELECT j FROM (SELECT max((SELECT max(mt.v) FROM mt WHERE mt.id = ms.id)) AS j FROM ms) AS z",
            vec![r(&[Some("A")])],
        ),
        (
            "SELECT j FROM (SELECT string_agg('{' || (SELECT string_agg(mt.v, ',') FROM mt WHERE mt.id = ms.id) || '}', ',') AS j FROM ms) AS z",
            vec![r(&[Some("{A}")])],
        ),
        (
            "WITH z AS (SELECT (SELECT max(mt.v) FROM mt WHERE mt.id = ms.id) AS j FROM ms) SELECT j FROM z ORDER BY j",
            vec![r(&[Some("A")]), r(&[None])],
        ),
        (
            "SELECT z.id, z.j FROM (SELECT ms.id, (SELECT count(*) FROM mt WHERE mt.id = ms.id) AS j FROM ms) z ORDER BY z.id",
            vec![r(&[Some("1"), Some("1")]), r(&[Some("3"), Some("0")])],
        ),
        (
            "SELECT * FROM (SELECT * FROM (SELECT ms.id, (SELECT max(mt.v) FROM mt WHERE mt.id = ms.id) AS j FROM ms) a) b ORDER BY id",
            vec![r(&[Some("1"), Some("A")]), r(&[Some("3"), None])],
        ),
        // A derived table inside EXISTS or IN: refused as a comparison that
        // was not `=`, or "Table not found", before.
        (
            "SELECT ms.id FROM ms WHERE EXISTS (SELECT 1 FROM (SELECT id FROM mt) AS t WHERE t.id = ms.id)",
            vec![r(&[Some("1")])],
        ),
        (
            "SELECT ms.id FROM ms WHERE NOT EXISTS (SELECT 1 FROM (VALUES (1),(2)) AS t(id) WHERE t.id = ms.id)",
            vec![r(&[Some("3")])],
        ),
        (
            "SELECT ms.id FROM ms WHERE ms.id IN (SELECT t.id FROM (SELECT id FROM mt) AS t)",
            vec![r(&[Some("1")])],
        ),
    ];
    for (sql, expected) in cases {
        assert_eq!(one(&db, &mut s, sql).await, expected, "{sql}");
    }
    // Grouped by the column it reads: one value per group (refused before).
    assert_eq!(
        one(&db, &mut s, "SELECT j FROM (SELECT (SELECT max(mt.v) FROM mt WHERE mt.id = ms.id) AS j FROM ms GROUP BY ms.id) z ORDER BY j")
            .await,
        vec![r(&[Some("A")]), r(&[None])]
    );
}

/// A correlated scalar subquery in a grouped SELECT (refused, 0A000,
/// before): once per group in the select list, `HAVING` and `ORDER BY`,
/// where it may read only the outer columns the query is grouped by;
/// once per row in the `WHERE`, an aggregate's argument and a `FILTER`.
/// Every answer is PostgreSQL 17's.
#[tokio::test(flavor = "multi_thread")]
async fn a_correlated_subquery_in_a_grouped_select_answers_as_postgresql_does() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE gt (id int PRIMARY KEY, k int, d text)").await;
    ok(&db, &mut s, "INSERT INTO gt VALUES (1,1,'a'),(2,1,'b'),(3,2,'a'),(4,3,'c'),(5,NULL,'a')").await;
    ok(&db, &mut s, "CREATE TABLE gu (k int, v int)").await;
    ok(&db, &mut s, "INSERT INTO gu VALUES (1,10),(1,20),(2,5),(4,7)").await;
    let cases: [(&str, Rows); 9] = [
        // A key-only HAVING term moves into the WHERE, beside one with OR.
        (
            "SELECT k FROM gt WHERE id > 1 OR id < 0 GROUP BY k \
             HAVING (SELECT max(v) FROM gu WHERE gu.k = gt.k) > 6 AND count(*) > 0 ORDER BY k",
            vec![r(&[Some("1")])],
        ),
        (
            "SELECT k, count(*), (SELECT max(v) FROM gu WHERE gu.k = gt.k) FROM gt GROUP BY k ORDER BY k",
            vec![
                r(&[Some("1"), Some("2"), Some("20")]),
                r(&[Some("2"), Some("1"), Some("5")]),
                r(&[Some("3"), Some("1"), None]),
                r(&[None, Some("1"), None]),
            ],
        ),
        (
            "SELECT gt.k, (SELECT sum(v) FROM gu WHERE gu.k = gt.k) AS s FROM gt GROUP BY gt.k \
             HAVING (SELECT count(*) FROM gu WHERE gu.k = gt.k) > 0 ORDER BY gt.k",
            vec![r(&[Some("1"), Some("30")]), r(&[Some("2"), Some("5")])],
        ),
        (
            "SELECT d, sum((SELECT max(v) FROM gu WHERE gu.k = gt.k)) FROM gt GROUP BY d ORDER BY d",
            vec![r(&[Some("a"), Some("25")]), r(&[Some("b"), Some("20")]), r(&[Some("c"), None])],
        ),
        (
            "SELECT d, count(*) FROM gt WHERE (SELECT max(v) FROM gu WHERE gu.k = gt.k) > 6 GROUP BY d ORDER BY d",
            vec![r(&[Some("a"), Some("1")]), r(&[Some("b"), Some("1")])],
        ),
        (
            "SELECT k, d, (SELECT count(*) FROM gu WHERE gu.k = gt.k) AS c FROM gt GROUP BY k, d ORDER BY k, d",
            vec![
                r(&[Some("1"), Some("a"), Some("2")]),
                r(&[Some("1"), Some("b"), Some("2")]),
                r(&[Some("2"), Some("a"), Some("1")]),
                r(&[Some("3"), Some("c"), Some("0")]),
                r(&[None, Some("a"), Some("0")]),
            ],
        ),
        (
            "SELECT k, (SELECT max(v) FROM gu WHERE gu.k = gt.k) AS m FROM gt GROUP BY k ORDER BY m NULLS FIRST, k",
            vec![
                r(&[Some("3"), None]),
                r(&[None, None]),
                r(&[Some("2"), Some("5")]),
                r(&[Some("1"), Some("20")]),
            ],
        ),
        (
            "SELECT k, max(id), (SELECT max(v) FROM gu WHERE gu.k = gt.k) AS m FROM gt GROUP BY k \
             HAVING count(*) >= 1 ORDER BY k",
            vec![
                r(&[Some("1"), Some("2"), Some("20")]),
                r(&[Some("2"), Some("3"), Some("5")]),
                r(&[Some("3"), Some("4"), None]),
                r(&[None, Some("5"), None]),
            ],
        ),
        (
            "SELECT d, count(*) FILTER (WHERE (SELECT max(v) FROM gu WHERE gu.k = gt.k) > 6) FROM gt GROUP BY d ORDER BY d",
            vec![r(&[Some("a"), Some("1")]), r(&[Some("b"), Some("1")]), r(&[Some("c"), Some("0")])],
        ),
    ];
    for (sql, expected) in cases {
        assert_eq!(one(&db, &mut s, sql).await, expected, "{sql}");
    }
    // Reading a column the query is not grouped by: 42803, as PostgreSQL.
    for sql in [
        "SELECT d, (SELECT max(v) FROM gu WHERE gu.k = gt.k) FROM gt GROUP BY d",
        "SELECT count(*), (SELECT max(v) FROM gu WHERE gu.k = gt.k) FROM gt",
    ] {
        let e = rows(&db, &mut s, sql).await.expect_err(sql);
        assert_eq!(sqlstate_of(&e), "42803", "{sql}: {e}");
    }
    // The value inside a select-list expression.
    assert_eq!(
        one(&db, &mut s, "SELECT k, (SELECT max(v) FROM gu WHERE gu.k = gt.k) + 1 FROM gt GROUP BY k ORDER BY k").await,
        vec![r(&[Some("1"), Some("21")]), r(&[Some("2"), Some("6")]), r(&[Some("3"), None]), r(&[None, None])]
    );
    // Ordered by the value without selecting it: computed beside the key
    // over a derived table (`distinct_on::rewrite_grouped_order`), where a
    // grouped join alone refused it. PostgreSQL's answer.
    assert_eq!(
        one(&db, &mut s, "SELECT k FROM gt GROUP BY k ORDER BY (SELECT max(v) FROM gu WHERE gu.k = gt.k) NULLS FIRST, k").await,
        vec![r(&[Some("3")]), r(&[None]), r(&[Some("2")]), r(&[Some("1")])]
    );
    // An aggregate compared with the value in one HAVING term.
    assert_eq!(
        one(
            &db,
            &mut s,
            "SELECT k, count(*) FROM gt GROUP BY k HAVING count(*) >= (SELECT count(*) FROM gu WHERE gu.k = gt.k) ORDER BY k",
        )
        .await,
        vec![r(&[Some("1"), Some("2")]), r(&[Some("2"), Some("1")]), r(&[Some("3"), Some("1")]), r(&[None, Some("1")])]
    );
}

/// A grouped query sorted by an aggregate its select list has under a cast
/// alone is answered as written, over both protocols. The Rust ORM selects
/// `CAST(SUM("amount") AS BIGINT)` (a type the native protocol decodes) and
/// sorts by the bare `SUM("amount")`; the fold always sorted that by the
/// item. The rewrite for a sort term the list does not hold
/// (`distinct_on::rewrite_grouped_order`) judged by whole expressions, made
/// the statement a derived table, and the native protocol refused the
/// engine's own text ("WITH (a CTE) and FROM (SELECT …) … are not supported
/// over the native protocol yet").
#[tokio::test(flavor = "multi_thread")]
async fn a_sort_by_an_aggregate_selected_under_a_cast_is_answered_as_written() {
    use super::correlated_subquery_tests::native_rows;
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE gsale (id BIGINT NOT NULL PRIMARY KEY, region TEXT NOT NULL, amount BIGINT NOT NULL)").await;
    ok(&db, &mut s, "INSERT INTO gsale VALUES (1, 'north', 10), (2, 'north', 20), (3, 'east', -3), (4, 'east', 2), (5, 'west', 7), (6, 'south', 1), (7, 'south', 3)")
        .await;
    let want = vec![
        r(&[Some("north"), Some("2"), Some("30")]),
        r(&[Some("south"), Some("2"), Some("4")]),
        r(&[Some("east"), Some("2"), Some("-1")]),
    ];
    for sql in [
        "SELECT \"region\", COUNT(*), CAST(SUM(\"amount\") AS BIGINT) FROM \"gsale\" GROUP BY \"region\" HAVING COUNT(*) >= 2 ORDER BY SUM(\"amount\") DESC",
        "SELECT region, count(*), sum(amount)::bigint AS total FROM gsale GROUP BY region HAVING count(*) >= 2 ORDER BY sum(amount) DESC",
    ] {
        assert_eq!(crate::core::rql::distinct_on::rewrite_grouped_order(sql), None, "{sql}");
        assert_eq!(one(&db, &mut s, sql).await, want, "{sql}");
        assert_eq!(native_rows(&db, sql).await, want, "{sql}");
    }
    // Sorted by an aggregate the list does not hold: computed beside the
    // items, over pgwire (a derived table, which native does not have).
    assert_eq!(
        one(&db, &mut s, "SELECT region FROM gsale GROUP BY region ORDER BY sum(amount) DESC").await,
        vec![r(&[Some("north")]), r(&[Some("west")]), r(&[Some("south")]), r(&[Some("east")])]
    );
}

/// `x [NOT] BETWEEN … AND …` with a constant NULL bound, and `BETWEEN
/// SYMMETRIC`, answer as PostgreSQL 17 does. A NULL bound reached the planner
/// as a column named NULL (42703 "unknown identifier 'NULL'") and SYMMETRIC
/// was a syntax error; `WHERE NOT NULL` was refused. Each expansion keeps
/// three-valued logic: `v NOT BETWEEN 5 AND NULL` holds where `v < 5`.
#[tokio::test(flavor = "multi_thread")]
async fn between_with_a_null_bound_or_symmetric_answers_as_postgresql_does() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE bt (id INT PRIMARY KEY, v INT)").await;
    ok(&db, &mut s, "INSERT INTO bt VALUES (1, 1), (2, 2), (3, NULL), (4, 7)").await;
    // The ids each keeps, PostgreSQL 17's answer for these rows.
    for (condition, expected) in [
        ("v BETWEEN 1 AND NULL", ""),
        ("v BETWEEN NULL AND 5", ""),
        ("v NOT BETWEEN 5 AND NULL", "1,2"),
        ("v NOT BETWEEN NULL AND 1", "2,4"),
        ("NOT (v BETWEEN 2 AND NULL)", "1"),
        ("NOT (v NOT BETWEEN 2 AND NULL)", ""),
        ("id = 4 OR v BETWEEN 1 AND NULL::int", "4"),
        ("v + 1 BETWEEN 2 AND NULL OR id BETWEEN 3 AND 4", "3,4"),
        ("v BETWEEN SYMMETRIC 2 AND 1", "1,2"),
        ("v NOT BETWEEN SYMMETRIC 7 AND 2", "1"),
        ("NOT (v BETWEEN SYMMETRIC 7 AND 2)", "1"),
        ("v BETWEEN 1 AND 2", "1,2"),
        ("NOT NULL", ""),
        ("NOT NULL OR id = 2", "2"),
    ] {
        let sql = format!("SELECT string_agg(id::text, ',' ORDER BY id) FROM bt WHERE {condition}");
        let want = if expected.is_empty() { None } else { Some(expected) };
        assert_eq!(one(&db, &mut s, &sql).await, vec![r(&[want])], "{sql}");
    }
    // The same through UPDATE and DELETE.
    ok(&db, &mut s, "UPDATE bt SET v = 0 WHERE v NOT BETWEEN 5 AND NULL").await;
    assert_eq!(
        one(&db, &mut s, "SELECT string_agg(id::text, ',' ORDER BY id) FROM bt WHERE v = 0").await,
        vec![r(&[Some("1,2")])]
    );
    ok(&db, &mut s, "DELETE FROM bt WHERE v BETWEEN NULL AND 100 OR id = 4").await;
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM bt").await, vec![r(&[Some("3")])]);
}

/// A statement refused with a foreign-key violation (23503).
async fn refused_23503(db: &Arc<Database>, s: &mut Session, sql: &str) {
    let e = rows(db, s, sql).await.expect_err(sql);
    assert_eq!(sqlstate_of(&e), "23503", "{sql}: {e}");
}

/// A statement refused by a `RESTRICT` action (23001).
async fn refused_23001(db: &Arc<Database>, s: &mut Session, sql: &str) {
    let e = rows(db, s, sql).await.expect_err(sql);
    assert_eq!(sqlstate_of(&e), "23001", "{sql}: {e}");
}

/// `id, p` of every row of `table`, in id order, `p` as text or "-".
async fn id_p(db: &Arc<Database>, s: &mut Session, table: &str) -> String {
    let sql = format!("SELECT id, p FROM {table} ORDER BY id");
    one(db, s, &sql)
        .await
        .iter()
        .map(|row| format!("{}:{}", row[0].as_deref().unwrap_or("-"), row[1].as_deref().unwrap_or("-")))
        .collect::<Vec<_>>()
        .join(" ")
}

/// A table's foreign key onto itself is checked at the end of the statement,
/// once every row of it is in, as PostgreSQL 17 checks a key that is not
/// deferrable: a row may be its own parent, and rows of one `INSERT` may be
/// each other's. Each row's check ran before its row was written, so `(1,
/// 1)` and `(2, 3), (3, 2)` were refused (23503). What PostgreSQL refuses
/// still is, and leaves nothing behind. Every answer is PostgreSQL 17's.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn self_referencing_foreign_key_is_checked_at_the_end_of_an_insert() {
    tokio::time::timeout(std::time::Duration::from_secs(120), async {
        let db = db().await;
        let mut s = session(&db);
        ok(&db, &mut s, "CREATE TABLE s (id int PRIMARY KEY, p int REFERENCES s (id))").await;
        ok(&db, &mut s, "INSERT INTO s VALUES (1, 1)").await;
        ok(&db, &mut s, "INSERT INTO s VALUES (2, 3), (3, 2)").await;
        refused_23503(&db, &mut s, "INSERT INTO s VALUES (4, 99)").await;
        // A row of the statement found, the other not: neither is kept.
        refused_23503(&db, &mut s, "INSERT INTO s VALUES (5, 6), (6, 98)").await;
        ok(&db, &mut s, "INSERT INTO s VALUES (7, NULL), (8, 7)").await;
        ok(&db, &mut s, "INSERT INTO s SELECT id + 10, p + 10 FROM s WHERE id IN (2, 3)").await;
        refused_23503(&db, &mut s, "INSERT INTO s SELECT id + 20, p + 50 FROM s WHERE id = 2").await;
        assert_eq!(
            one(&db, &mut s, "INSERT INTO s VALUES (40, 41), (41, 42), (42, 40) RETURNING id, p").await,
            vec![r(&[Some("40"), Some("41")]), r(&[Some("41"), Some("42")]), r(&[Some("42"), Some("40")])]
        );
        assert_eq!(id_p(&db, &mut s, "s").await, "1:1 2:3 3:2 7:- 8:7 12:13 13:12 40:41 41:42 42:40");

        // A key onto a UNIQUE column that is not the primary key.
        ok(&db, &mut s, "CREATE TABLE nd (id int PRIMARY KEY, code text UNIQUE, p text REFERENCES nd (code))").await;
        ok(&db, &mut s, "INSERT INTO nd VALUES (1, 'a', 'b'), (2, 'b', 'a')").await;
        refused_23503(&db, &mut s, "INSERT INTO nd VALUES (3, 'c', 'zz')").await;
        ok(&db, &mut s, "INSERT INTO nd VALUES (4, 'd', 'd')").await;
        assert_eq!(one(&db, &mut s, "SELECT count(*) FROM nd").await, vec![r(&[Some("3")])]);
    })
    .await
    .expect("bounded");
}

/// `ON CONFLICT`: a row the clause skips or turns into an update is not
/// checked as inserted (PostgreSQL checks inserted rows only), and the
/// update of `DO UPDATE` is checked at the end of the statement too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn self_referencing_foreign_key_under_on_conflict() {
    tokio::time::timeout(std::time::Duration::from_secs(120), async {
        let db = db().await;
        let mut s = session(&db);
        ok(&db, &mut s, "CREATE TABLE oc (id int PRIMARY KEY, p int REFERENCES oc (id))").await;
        ok(&db, &mut s, "INSERT INTO oc VALUES (1, 1) ON CONFLICT DO NOTHING").await;
        ok(&db, &mut s, "INSERT INTO oc VALUES (1, 99) ON CONFLICT (id) DO NOTHING").await;
        ok(&db, &mut s, "INSERT INTO oc VALUES (1, 99) ON CONFLICT DO NOTHING").await;
        ok(&db, &mut s, "INSERT INTO oc VALUES (2, 3), (3, 2) ON CONFLICT (id) DO NOTHING").await;
        ok(&db, &mut s, "INSERT INTO oc VALUES (1, 9), (9, 9) ON CONFLICT (id) DO UPDATE SET p = EXCLUDED.p").await;
        refused_23503(&db, &mut s, "INSERT INTO oc VALUES (1, 97) ON CONFLICT (id) DO UPDATE SET p = EXCLUDED.p").await;
        refused_23503(&db, &mut s, "INSERT INTO oc VALUES (5, 95) ON CONFLICT (id) DO UPDATE SET p = EXCLUDED.p").await;
        assert_eq!(id_p(&db, &mut s, "oc").await, "1:9 2:3 3:2 9:9");
    })
    .await
    .expect("bounded");
}

/// `UPDATE` and `DELETE` of a table that references itself: both sides of
/// the key are judged on the statement's end state. A row that is its own
/// parent may move its key with its reference; a key still referenced by a
/// row the statement does not repoint is refused; under `RESTRICT` too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn self_referencing_foreign_key_is_checked_at_the_end_of_an_update_or_delete() {
    tokio::time::timeout(std::time::Duration::from_secs(120), async {
        let db = db().await;
        let mut s = session(&db);
        ok(&db, &mut s, "CREATE TABLE u (id int PRIMARY KEY, p int REFERENCES u (id))").await;
        ok(&db, &mut s, "INSERT INTO u VALUES (1, 1)").await;
        ok(&db, &mut s, "UPDATE u SET id = 10, p = 10 WHERE id = 1").await;
        refused_23503(&db, &mut s, "UPDATE u SET p = 96 WHERE id = 10").await;
        ok(&db, &mut s, "INSERT INTO u VALUES (2, 10), (3, 2)").await;
        // Row 2 still references 10.
        refused_23503(&db, &mut s, "UPDATE u SET id = 20, p = 20 WHERE id = 10").await;
        ok(&db, &mut s, "UPDATE u SET id = id + 100, p = p + 100").await;
        ok(&db, &mut s, "UPDATE u SET p = id + 1 WHERE id = 102").await;
        ok(&db, &mut s, "UPDATE u SET p = id WHERE id = 102").await;
        assert_eq!(id_p(&db, &mut s, "u").await, "102:102 103:102 110:110");

        ok(&db, &mut s, "CREATE TABLE d (id int PRIMARY KEY, p int REFERENCES d (id))").await;
        ok(&db, &mut s, "INSERT INTO d VALUES (1, 1), (2, 3), (3, 2), (4, 1)").await;
        ok(&db, &mut s, "DELETE FROM d WHERE id IN (2, 3)").await;
        refused_23503(&db, &mut s, "DELETE FROM d WHERE id = 1").await;
        ok(&db, &mut s, "DELETE FROM d WHERE id IN (1, 4)").await;
        assert_eq!(id_p(&db, &mut s, "d").await, "");

        ok(
            &db,
            &mut s,
            "CREATE TABLE rs (id int PRIMARY KEY, p int REFERENCES rs (id) ON DELETE RESTRICT ON UPDATE RESTRICT)",
        )
        .await;
        ok(&db, &mut s, "INSERT INTO rs VALUES (1, 1), (2, 3), (3, 2), (4, 4), (5, 4)").await;
        ok(&db, &mut s, "UPDATE rs SET id = 10, p = 10 WHERE id = 1").await;
        // Row 5 still references 4.
        refused_23001(&db, &mut s, "UPDATE rs SET id = 40, p = 40 WHERE id = 4").await;
        ok(&db, &mut s, "DELETE FROM rs WHERE id IN (2, 3)").await;
        refused_23001(&db, &mut s, "DELETE FROM rs WHERE id = 4").await;
        ok(&db, &mut s, "DELETE FROM rs").await;
        assert_eq!(id_p(&db, &mut s, "rs").await, "");
    })
    .await
    .expect("bounded");
}

/// Inside a block each statement is checked at its own end: a violation
/// fails the statement, and `ROLLBACK TO SAVEPOINT` takes its rows back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn self_referencing_foreign_key_inside_a_block() {
    tokio::time::timeout(std::time::Duration::from_secs(120), async {
        let db = db().await;
        let mut s = session(&db);
        ok(&db, &mut s, "CREATE TABLE blk (id int PRIMARY KEY, p int REFERENCES blk (id))").await;
        ok(&db, &mut s, "BEGIN").await;
        ok(&db, &mut s, "INSERT INTO blk VALUES (20, 21), (21, 20)").await;
        ok(&db, &mut s, "INSERT INTO blk VALUES (22, 22)").await;
        ok(&db, &mut s, "UPDATE blk SET id = 23, p = 23 WHERE id = 22").await;
        ok(&db, &mut s, "COMMIT").await;
        ok(&db, &mut s, "BEGIN").await;
        refused_23503(&db, &mut s, "INSERT INTO blk VALUES (30, 95)").await;
        ok(&db, &mut s, "ROLLBACK").await;
        ok(&db, &mut s, "BEGIN").await;
        ok(&db, &mut s, "SAVEPOINT a").await;
        refused_23503(&db, &mut s, "INSERT INTO blk VALUES (31, 32), (32, 94)").await;
        ok(&db, &mut s, "ROLLBACK TO SAVEPOINT a").await;
        ok(&db, &mut s, "INSERT INTO blk VALUES (33, 33)").await;
        ok(&db, &mut s, "COMMIT").await;
        assert_eq!(id_p(&db, &mut s, "blk").await, "20:21 21:20 23:23 33:33");
    })
    .await
    .expect("bounded");
}

/// Runs `COPY table FROM STDIN` with `data` (text format) as the client's
/// rows, and returns its tag or its error.
pub(super) async fn copy_in(db: &Arc<Database>, s: &mut Session, table: &str, data: &str) -> Result<String, String> {
    use tokio::io::AsyncWriteExt;
    // The client's CopyData and CopyDone, ahead of the statement that reads
    // them (the duplex holds them).
    let mut frames = Vec::new();
    for chunk in data.as_bytes().chunks(8192) {
        frames.push(b'd');
        frames.extend_from_slice(&((chunk.len() + 4) as i32).to_be_bytes());
        frames.extend_from_slice(chunk);
    }
    frames.push(b'c');
    frames.extend_from_slice(&4i32.to_be_bytes());
    s.client.write_all(&frames).await.unwrap();
    let sql = format!("COPY {table} FROM STDIN");
    Box::pin(execute_recorded(db, &mut s.state, &mut s.server, &sql, &[], false, None))
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    loop {
        let kind = s.client.read_u8().await.unwrap();
        let len = s.client.read_i32().await.unwrap() as usize;
        let mut body = vec![0u8; len - 4];
        s.client.read_exact(&mut body).await.unwrap();
        match kind {
            b'C' => return Ok(String::from_utf8_lossy(&body).trim_end_matches('\0').to_string()),
            b'E' => return Err(String::from_utf8_lossy(&body).to_string()),
            _ => {}
        }
    }
}

/// A COPY whose data goes on arriving ends with the statement's time, keeps
/// nothing of a line without an end, and the session goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copy_of_a_line_without_an_end_ends_in_time() {
    use tokio::io::AsyncWriteExt;
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE cl (id int, t text)").await;
    ok(&db, &mut s, "SET statement_timeout = '300ms'").await;
    let Session { client, state, server, .. } = &mut s;
    let serve = Box::pin(execute_recorded(&db, state, server, "COPY cl FROM STDIN", &[], false, None));
    let send = async {
        let frame = |tag: u8, body: &[u8]| {
            let mut out = vec![tag];
            out.extend_from_slice(&((body.len() + 4) as i32).to_be_bytes());
            out.extend_from_slice(body);
            out
        };
        client.write_all(&frame(b'd', b"1\ta\n2\t")).await.unwrap();
        for _ in 0..100 {
            client.write_all(&frame(b'd', &[b'x'; 1000])).await.unwrap();
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        client.write_all(&frame(b'd', b"\n")).await.unwrap();
        client.write_all(&frame(b'c', b"")).await.unwrap();
        loop {
            let kind = client.read_u8().await.unwrap();
            let len = client.read_i32().await.unwrap() as usize;
            let mut body = vec![0u8; len - 4];
            client.read_exact(&mut body).await.unwrap();
            match kind {
                b'E' => return String::from_utf8_lossy(&body).to_string(),
                b'C' => panic!("the COPY outlived its time"),
                _ => {}
            }
        }
    };
    let (served, error) = tokio::join!(serve, send);
    served.unwrap();
    assert_eq!(sqlstate_of(&error), "57014", "{error}");
    ok(&db, &mut s, "SET statement_timeout = 0").await;
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM cl").await, vec![r(&[Some("0")])]);
}

/// A line of nothing but delimiters is refused at the first field too many.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copy_line_of_delimiters_is_refused() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE cd (id int, t text)").await;
    let e = copy_in(&db, &mut s, "cd", &"\t".repeat(20_000)).await.expect_err("too many fields");
    assert_eq!(sqlstate_of(&e), "22P04", "{e}");
    assert_eq!(copy_in(&db, &mut s, "cd", "1\ta\n").await.as_deref(), Ok("COPY 1"));
}

/// `COPY` is one statement: a row may reference a row of a later batch
/// (it inserts 500 rows a statement), and one missing parent anywhere
/// refuses the whole copy.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn self_referencing_foreign_key_across_a_copy() {
    tokio::time::timeout(std::time::Duration::from_secs(300), async {
        let db = db().await;
        let mut s = session(&db);
        ok(&db, &mut s, "CREATE TABLE cp (id int PRIMARY KEY, p int REFERENCES cp (id))").await;
        assert_eq!(copy_in(&db, &mut s, "cp", "1\t2\n2\t1\n3\t3\n").await.as_deref(), Ok("COPY 3"));
        let e = copy_in(&db, &mut s, "cp", "4\t93\n").await.expect_err("an orphan");
        assert_eq!(sqlstate_of(&e), "23503", "{e}");
        assert_eq!(id_p(&db, &mut s, "cp").await, "1:2 2:1 3:3");

        ok(&db, &mut s, "CREATE TABLE big (id int PRIMARY KEY, p int REFERENCES big (id))").await;
        // Row i references i + 1, the last the first: every reference but
        // the last points forward, most into a later batch.
        let rows: String = (1..=1200).map(|i| format!("{i}\t{}\n", i % 1200 + 1)).collect();
        assert_eq!(copy_in(&db, &mut s, "big", &rows).await.as_deref(), Ok("COPY 1200"));
        let rows: String =
            (1201..=2400).map(|i| format!("{i}\t{}\n", if i < 2400 { i + 1 } else { 99999 })).collect();
        let e = copy_in(&db, &mut s, "big", &rows).await.expect_err("an orphan in the last batch");
        assert_eq!(sqlstate_of(&e), "23503", "{e}");
        assert_eq!(
            one(&db, &mut s, "SELECT count(*), min(id), max(id) FROM big").await,
            vec![r(&[Some("1200"), Some("1"), Some("1200")])]
        );
    })
    .await
    .expect("bounded");
}

/// Runs `sql`: its rows as `a|b` text (`NULL` for a NULL) and its command
/// tag, or the error's SQLSTATE.
async fn answer(db: &Arc<Database>, s: &mut Session, sql: &str) -> Result<(Vec<String>, String), String> {
    Box::pin(execute_recorded(db, &mut s.state, &mut s.server, sql, &[], false, None))
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    let mut out = Vec::new();
    loop {
        let kind = s.client.read_u8().await.unwrap();
        let len = s.client.read_i32().await.unwrap() as usize;
        let mut body = vec![0u8; len - 4];
        s.client.read_exact(&mut body).await.unwrap();
        match kind {
            b'D' => {
                let n = i16::from_be_bytes([body[0], body[1]]) as usize;
                let mut at = 2;
                let mut row = Vec::with_capacity(n);
                for _ in 0..n {
                    let l = i32::from_be_bytes(body[at..at + 4].try_into().unwrap());
                    at += 4;
                    if l < 0 {
                        row.push("NULL".to_string());
                    } else {
                        row.push(String::from_utf8_lossy(&body[at..at + l as usize]).into_owned());
                        at += l as usize;
                    }
                }
                out.push(row.join("|"));
            }
            b'C' => return Ok((out, String::from_utf8_lossy(&body).trim_end_matches('\0').to_string())),
            b'E' => return Err(sqlstate_of(&String::from_utf8_lossy(&body)).to_string()),
            _ => {}
        }
    }
}

/// PostgreSQL checks a foreign key on the row it inserted, after the row is
/// in: a row `ON CONFLICT` skips, or turns into an update of the row it met,
/// never has its proposed key checked, and a CHECK or a uniqueness violation
/// is the error before a missing parent is. Each row's key was checked first
/// here, so all of these were 23503. Every answer is PostgreSQL 17's.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_foreign_key_is_checked_on_the_row_the_insert_writes() {
    tokio::time::timeout(std::time::Duration::from_secs(300), async {
        let db = db().await;
        let mut s = session(&db);
        for sql in [
            "CREATE TABLE parn (id int PRIMARY KEY)",
            "INSERT INTO parn VALUES (1), (2)",
            "CREATE TABLE chn (id int PRIMARY KEY, pn int REFERENCES parn(id), c int CHECK (c > 0))",
            "INSERT INTO chn VALUES (1, 1)",
            "CREATE TABLE ch2 (id int PRIMARY KEY, u int UNIQUE, pn int REFERENCES parn(id))",
            "INSERT INTO ch2 VALUES (1, 10, 1)",
            "CREATE SEQUENCE s1",
            "CREATE TABLE cs (id int PRIMARY KEY, k bigint DEFAULT nextval('s1'), pn int REFERENCES parn(id))",
            "INSERT INTO cs VALUES (1, 100, 1)",
            "CREATE TABLE src (id int, pn int)",
            "INSERT INTO src VALUES (1, 81), (7, 2), (8, 1)",
            "CREATE TABLE ck (a char(3), b int, pn int REFERENCES parn(id), PRIMARY KEY (a, b))",
            "INSERT INTO ck VALUES ('x', 1, 1)",
        ] {
            ok(&db, &mut s, sql).await;
        }
        let ins = |rows: &[&str], tag: &str| -> Result<(Vec<String>, String), String> {
            Ok((rows.iter().map(|r| r.to_string()).collect(), tag.to_string()))
        };
        let err = |code: &str| -> Result<(Vec<String>, String), String> { Err(code.to_string()) };
        for (sql, expected) in [
            ("INSERT INTO chn VALUES (1, 81) ON CONFLICT (id) DO UPDATE SET pn = 2 RETURNING pn", ins(&["2"], "INSERT 0 1")),
            ("INSERT INTO chn VALUES (1, 81) ON CONFLICT (id) DO NOTHING", ins(&[], "INSERT 0 0")),
            ("INSERT INTO chn VALUES (1, 81) ON CONFLICT DO NOTHING", ins(&[], "INSERT 0 0")),
            ("INSERT INTO chn VALUES (1, 81) ON CONFLICT ON CONSTRAINT chn_pkey DO NOTHING", ins(&[], "INSERT 0 0")),
            (
                "INSERT INTO chn VALUES (1, 81) ON CONFLICT ON CONSTRAINT chn_pkey DO UPDATE SET pn = 1 RETURNING id, pn",
                ins(&["1|1"], "INSERT 0 1"),
            ),
            // No conflict: the row is inserted, and its key is missing.
            ("INSERT INTO chn VALUES (20, 81) ON CONFLICT (id) DO NOTHING", err("23503")),
            ("INSERT INTO chn VALUES (20, 81) ON CONFLICT (id) DO UPDATE SET pn = 2", err("23503")),
            // The update's own key is checked.
            ("INSERT INTO chn VALUES (1, 81) ON CONFLICT (id) DO UPDATE SET pn = EXCLUDED.pn", err("23503")),
            ("INSERT INTO chn VALUES (1, 81) ON CONFLICT (id) DO UPDATE SET pn = 99", err("23503")),
            // A row of a multi-row insert.
            ("INSERT INTO chn VALUES (1, 81), (2, 1), (3, 82) ON CONFLICT (id) DO NOTHING", err("23503")),
            ("INSERT INTO chn VALUES (1, 81), (2, 1), (5, 2) ON CONFLICT (id) DO NOTHING", ins(&[], "INSERT 0 2")),
            (
                "INSERT INTO chn VALUES (1, 81), (2, 77), (6, 2) ON CONFLICT (id) DO UPDATE SET pn = 1 RETURNING id, pn",
                ins(&["1|1", "2|1", "6|2"], "INSERT 0 3"),
            ),
            ("SELECT id, pn FROM chn ORDER BY id", ins(&["1|1", "2|1", "5|2", "6|2"], "SELECT 4")),
            // Without the clause, or a clash on another key: 23505 first.
            ("INSERT INTO chn VALUES (1, 81)", err("23505")),
            ("INSERT INTO ch2 VALUES (2, 10, 81) ON CONFLICT (id) DO NOTHING", err("23505")),
            ("INSERT INTO ch2 VALUES (2, 10, 81) ON CONFLICT (u) DO NOTHING", ins(&[], "INSERT 0 0")),
            ("INSERT INTO ch2 VALUES (2, 10, 81) ON CONFLICT DO NOTHING", ins(&[], "INSERT 0 0")),
            ("INSERT INTO ch2 VALUES (1, 11, 81) ON CONFLICT (u) DO NOTHING", err("23505")),
            // A CHECK is judged before either.
            ("INSERT INTO chn VALUES (1, 81, -1) ON CONFLICT DO NOTHING", err("23514")),
            ("INSERT INTO chn VALUES (30, 81, -1)", err("23514")),
            // A default computed once per row, the skipped row's too.
            ("INSERT INTO cs (id, pn) VALUES (1, 81) ON CONFLICT DO NOTHING", ins(&[], "INSERT 0 0")),
            ("INSERT INTO cs (id, pn) VALUES (1, 81) ON CONFLICT (id) DO UPDATE SET pn = 2 RETURNING id, k, pn", ins(&["1|100|2"], "INSERT 0 1")),
            ("SELECT nextval('s1')", ins(&["3"], "SELECT 1")),
            // INSERT … SELECT.
            ("INSERT INTO chn (id, pn) SELECT id, pn FROM src ON CONFLICT DO NOTHING", ins(&[], "INSERT 0 2")),
            (
                "INSERT INTO chn (id, pn) SELECT id, pn FROM src ON CONFLICT (id) DO UPDATE SET c = 5 RETURNING id, pn, c",
                ins(&["1|1|5", "7|2|5", "8|1|5"], "INSERT 0 3"),
            ),
            // A key compared as the column stores it.
            ("INSERT INTO ck VALUES ('x  ', 1, 81) ON CONFLICT DO NOTHING", ins(&[], "INSERT 0 0")),
            ("INSERT INTO ck VALUES ('x', 1, 81) ON CONFLICT (a, b) DO UPDATE SET pn = 2 RETURNING *", ins(&["x  |1|2"], "INSERT 0 1")),
            ("INSERT INTO ck VALUES ('x', 2, 81) ON CONFLICT (a, b) DO NOTHING", err("23503")),
        ] {
            assert_eq!(answer(&db, &mut s, sql).await, expected, "{sql}");
        }
        // In a block: the skipped row does not fail it.
        ok(&db, &mut s, "BEGIN").await;
        assert_eq!(answer(&db, &mut s, "INSERT INTO chn VALUES (1, 81) ON CONFLICT DO NOTHING").await, ins(&[], "INSERT 0 0"));
        assert_eq!(
            answer(&db, &mut s, "INSERT INTO chn VALUES (1, 81) ON CONFLICT (id) DO UPDATE SET pn = 2 RETURNING pn").await,
            ins(&["2"], "INSERT 0 1")
        );
        ok(&db, &mut s, "ROLLBACK").await;
        assert_eq!(answer(&db, &mut s, "SELECT pn FROM chn WHERE id = 1").await, ins(&["1"], "SELECT 1"));
    })
    .await
    .expect("bounded");
}

/// A volatile call in a condition is evaluated for each row it judges, as
/// PostgreSQL evaluates it: `nextval` in a WHERE was folded into one value
/// for the statement (`WHERE n < nextval('q') + 100000` over four rows drew
/// one value, not four), and over a scan's workers it had no sequence to draw
/// from. `clock_timestamp()` in a WHERE was refused (0A000), and `random()`
/// or `nextval` in a join's WHERE too ("references no column"). Every answer
/// is PostgreSQL 17's.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_volatile_call_in_a_condition_is_evaluated_per_row() {
    tokio::time::timeout(std::time::Duration::from_secs(300), async {
        let db = db().await;
        let mut s = session(&db);
        ok(&db, &mut s, "CREATE TABLE t (id int PRIMARY KEY, n int)").await;
        ok(&db, &mut s, "INSERT INTO t VALUES (1, 1), (2, 2), (3, 3), (4, NULL)").await;
        ok(&db, &mut s, "CREATE SEQUENCE q START 1").await;
        let at = |rows: &[&str], tag: &str| -> Result<(Vec<String>, String), String> {
            Ok((rows.iter().map(|r| r.to_string()).collect(), tag.to_string()))
        };
        for (sql, expected) in [
            ("SELECT count(*) FROM t WHERE n < nextval('q') + 100000", at(&["3"], "SELECT 1")),
            ("SELECT nextval('q')", at(&["5"], "SELECT 1")),
            ("SELECT currval('q')", at(&["5"], "SELECT 1")),
            ("SELECT id FROM t WHERE nextval('q') < 10 ORDER BY id", at(&["1", "2", "3", "4"], "SELECT 4")),
            ("SELECT currval('q')", at(&["9"], "SELECT 1")),
            ("SELECT count(*) FROM t WHERE nextval('q') > 0", at(&["4"], "SELECT 1")),
            ("SELECT nextval('q')", at(&["14"], "SELECT 1")),
            ("UPDATE t SET n = n WHERE nextval('q') > 0", at(&[], "UPDATE 4")),
            ("SELECT nextval('q')", at(&["19"], "SELECT 1")),
            // Not a point lookup: the key is a new value for each row.
            ("UPDATE t SET n = 5 WHERE id = nextval('q') - 100", at(&[], "UPDATE 0")),
            ("DELETE FROM t WHERE id = nextval('q')", at(&[], "DELETE 0")),
            ("SELECT nextval('q')", at(&["28"], "SELECT 1")),
            ("SELECT count(*) FROM t a JOIN t b ON a.id = b.id WHERE nextval('q') > 0", at(&["4"], "SELECT 1")),
            ("SELECT nextval('q')", at(&["33"], "SELECT 1")),
            ("INSERT INTO t SELECT id + 10, n FROM t WHERE nextval('q') > 0", at(&[], "INSERT 0 4")),
            ("SELECT nextval('q')", at(&["38"], "SELECT 1")),
            // Eight values in a row: four of them even, whichever row takes which.
            ("DELETE FROM t WHERE nextval('q') % 2 = 0", at(&[], "DELETE 4")),
            ("SELECT count(*) FROM t", at(&["4"], "SELECT 1")),
            ("SELECT nextval('q')", at(&["47"], "SELECT 1")),
            ("SELECT count(*) FROM t WHERE setval('q', 100) > 0", at(&["4"], "SELECT 1")),
            ("SELECT nextval('q')", at(&["101"], "SELECT 1")),
            // The other volatile calls.
            ("SELECT count(*) FROM t WHERE clock_timestamp() > now() - interval '1 hour'", at(&["4"], "SELECT 1")),
            ("SELECT count(*) FROM t WHERE clock_timestamp() < now() - interval '1 hour'", at(&["0"], "SELECT 1")),
            ("SELECT count(*) FROM t WHERE random() >= 0 AND random() < 1", at(&["4"], "SELECT 1")),
            ("SELECT count(*) FROM t a JOIN t b ON a.id = b.id WHERE random() >= 0", at(&["4"], "SELECT 1")),
        ] {
            assert_eq!(answer(&db, &mut s, sql).await, expected, "{sql}");
        }
        // The `SET` of one conflict's update still draws once.
        ok(&db, &mut s, "INSERT INTO t VALUES (1, 0), (2, 0), (3, 0), (4, 0) ON CONFLICT DO NOTHING").await;
        ok(&db, &mut s, "INSERT INTO t VALUES (1, 0) ON CONFLICT (id) DO UPDATE SET n = nextval('q')").await;
        assert_eq!(answer(&db, &mut s, "SELECT n FROM t WHERE id = 1").await, at(&["102"], "SELECT 1"));
        assert_eq!(answer(&db, &mut s, "SELECT nextval('q')").await, at(&["103"], "SELECT 1"));
    })
    .await
    .expect("bounded");
}

/// `EXISTS` over a `SELECT` with no `FROM` is the truth of its condition (one
/// row when it holds, none otherwise). Every `EXISTS` path wanted a relation
/// (42601, "the SELECT inside EXISTS has no FROM clause"), in a select list,
/// in a `WHERE` with or without a table, and over a parameter. Every answer
/// is PostgreSQL 17's.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn exists_over_a_select_without_from_answers_as_postgresql_does() {
    tokio::time::timeout(std::time::Duration::from_secs(300), async {
        let db = db().await;
        let mut s = session(&db);
        ok(&db, &mut s, "CREATE TABLE t (id int PRIMARY KEY, n int)").await;
        ok(&db, &mut s, "INSERT INTO t VALUES (1, 1), (2, 7), (3, NULL)").await;
        let at = |rows: &[&str], tag: &str| -> Result<(Vec<String>, String), String> {
            Ok((rows.iter().map(|r| r.to_string()).collect(), tag.to_string()))
        };
        for (sql, expected) in [
            ("SELECT EXISTS (SELECT 1)", at(&["t"], "SELECT 1")),
            ("SELECT EXISTS (SELECT 1 WHERE false)", at(&["f"], "SELECT 1")),
            ("SELECT NOT EXISTS (SELECT 1)", at(&["f"], "SELECT 1")),
            ("SELECT EXISTS (SELECT 1 WHERE NULL)", at(&["f"], "SELECT 1")),
            ("SELECT NOT EXISTS (SELECT 1 WHERE NULL)", at(&["t"], "SELECT 1")),
            ("SELECT 1 WHERE EXISTS (SELECT 1)", at(&["1"], "SELECT 1")),
            ("SELECT 1 WHERE EXISTS (SELECT 1 WHERE false)", at(&[], "SELECT 0")),
            ("SELECT 1 WHERE NOT EXISTS (SELECT 1 WHERE 1 = 2)", at(&["1"], "SELECT 1")),
            ("SELECT 1 WHERE EXISTS (SELECT 1 WHERE EXISTS (SELECT 1 WHERE 1 = 1))", at(&["1"], "SELECT 1")),
            ("SELECT id FROM t WHERE EXISTS (SELECT 1) AND n IS NULL", at(&["3"], "SELECT 1")),
            ("SELECT id FROM t WHERE EXISTS (SELECT 1 WHERE false) ORDER BY id", at(&[], "SELECT 0")),
            ("SELECT id FROM t WHERE NOT EXISTS (SELECT 1) ORDER BY id", at(&[], "SELECT 0")),
            ("SELECT id FROM t WHERE NOT EXISTS (SELECT 1 WHERE false) ORDER BY id", at(&["1", "2", "3"], "SELECT 3")),
            // The outer row's columns, qualified or bare.
            ("SELECT id FROM t WHERE EXISTS (SELECT 1 WHERE t.n > 5) ORDER BY id", at(&["2"], "SELECT 1")),
            ("SELECT id FROM t WHERE NOT EXISTS (SELECT 1 WHERE t.n > 5) ORDER BY id", at(&["1", "3"], "SELECT 2")),
            ("SELECT id FROM t WHERE EXISTS (SELECT 1 WHERE n > 5) ORDER BY id", at(&["2"], "SELECT 1")),
            ("SELECT id, EXISTS (SELECT 1 WHERE t.n > 5) FROM t ORDER BY id", at(&["1|f", "2|t", "3|f"], "SELECT 3")),
            ("SELECT count(*) FROM t a JOIN t b ON a.id = b.id WHERE EXISTS (SELECT 1 WHERE a.n > 1)", at(&["1"], "SELECT 1")),
            // Aggregates yield a row whatever the condition.
            ("SELECT id FROM t WHERE EXISTS (SELECT count(*) WHERE false) ORDER BY id", at(&["1", "2", "3"], "SELECT 3")),
            ("SELECT id FROM t WHERE EXISTS (SELECT 1 LIMIT 0) ORDER BY id", at(&[], "SELECT 0")),
            (
                "SELECT 1 WHERE NOT EXISTS (SELECT 1 WHERE 1 = 2) AND EXISTS (SELECT 1 FROM t)",
                at(&["1"], "SELECT 1"),
            ),
            ("SELECT 'é' AS x WHERE EXISTS (SELECT 'ü')", at(&["é"], "SELECT 1")),
            ("DELETE FROM t WHERE NOT EXISTS (SELECT 1 WHERE false) AND id = 3 RETURNING id", at(&["3"], "DELETE 1")),
            ("UPDATE t SET n = 9 WHERE EXISTS (SELECT 1) AND id = 1 RETURNING id, n", at(&["1|9"], "UPDATE 1")),
        ] {
            assert_eq!(answer(&db, &mut s, sql).await, expected, "{sql}");
        }
        // A parameter, prepared and executed.
        ok(&db, &mut s, "PREPARE p(int) AS SELECT id FROM t WHERE NOT EXISTS (SELECT 1 WHERE $1 = 2) ORDER BY id").await;
        assert_eq!(answer(&db, &mut s, "EXECUTE p(2)").await, at(&[], "SELECT 0"));
        assert_eq!(answer(&db, &mut s, "EXECUTE p(3)").await, at(&["1", "2"], "SELECT 2"));
    })
    .await
    .expect("bounded");
}

/// `ALTER SEQUENCE … RESTART` and `DROP SEQUENCE` are undone by a ROLLBACK,
/// their counters with them: both counted from 1 again after it. As
/// PostgreSQL has it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rolled_back_sequence_change_leaves_its_counter() {
    let db = db().await;
    let mut s = session(&db);
    let one_of = |n: i64| vec![vec![Some(n.to_string())]];
    for change in [
        "ALTER SEQUENCE q RESTART",
        "ALTER SEQUENCE q INCREMENT BY 10 RESTART WITH 1000",
        "ALTER SEQUENCE q RENAME TO other",
        "DROP SEQUENCE q",
    ] {
        ok(&db, &mut s, "CREATE SEQUENCE q").await;
        for n in 1..=5 {
            assert_eq!(one(&db, &mut s, "SELECT nextval('q')").await, one_of(n), "{change}");
        }
        ok(&db, &mut s, "BEGIN").await;
        ok(&db, &mut s, change).await;
        ok(&db, &mut s, "ROLLBACK").await;
        assert_eq!(one(&db, &mut s, "SELECT last_value FROM q").await, one_of(5), "{change}");
        assert_eq!(one(&db, &mut s, "SELECT nextval('q')").await, one_of(6), "{change}");
        // To a savepoint, in a block that commits.
        ok(&db, &mut s, "BEGIN").await;
        ok(&db, &mut s, "SAVEPOINT a").await;
        ok(&db, &mut s, change).await;
        ok(&db, &mut s, "ROLLBACK TO a").await;
        ok(&db, &mut s, "COMMIT").await;
        assert_eq!(one(&db, &mut s, "SELECT nextval('q')").await, one_of(7), "{change}");
        // And kept by a COMMIT.
        ok(&db, &mut s, "BEGIN").await;
        ok(&db, &mut s, "ALTER SEQUENCE q RESTART WITH 50").await;
        ok(&db, &mut s, "COMMIT").await;
        assert_eq!(one(&db, &mut s, "SELECT nextval('q')").await, one_of(50), "{change}");
        ok(&db, &mut s, "DROP SEQUENCE q").await;
        assert!(rows(&db, &mut s, "SELECT nextval('q')").await.is_err(), "{change}");
    }
}

/// A sequence read as a relation is PostgreSQL's one row of `last_value`,
/// `log_cnt` and `is_called` (42P01 here before), for a `CREATE SEQUENCE`
/// one and a serial column's; a write to one is 42809. Every answer is
/// PostgreSQL 17's.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_sequence_reads_as_its_row() {
    tokio::time::timeout(std::time::Duration::from_secs(300), async {
        let db = db().await;
        let mut s = session(&db);
        let at = |rows: &[&str], tag: &str| -> Result<(Vec<String>, String), String> {
            Ok((rows.iter().map(|r| r.to_string()).collect(), tag.to_string()))
        };
        let err = |code: &str| -> Result<(Vec<String>, String), String> { Err(code.to_string()) };
        for (sql, expected) in [
            ("CREATE SEQUENCE sq START 1", at(&[], "CREATE SEQUENCE")),
            ("SELECT last_value, log_cnt, is_called FROM sq", at(&["1|0|f"], "SELECT 1")),
            ("SELECT * FROM sq", at(&["1|0|f"], "SELECT 1")),
            ("SELECT nextval('sq')", at(&["1"], "SELECT 1")),
            ("SELECT last_value FROM sq", at(&["1"], "SELECT 1")),
            ("SELECT * FROM sq", at(&["1|32|t"], "SELECT 1")),
            ("SELECT setval('sq', 10, false)", at(&["10"], "SELECT 1")),
            ("SELECT last_value, is_called FROM sq", at(&["10|f"], "SELECT 1")),
            ("SELECT nextval('sq')", at(&["10"], "SELECT 1")),
            ("SELECT last_value, is_called FROM sq", at(&["10|t"], "SELECT 1")),
            ("SELECT setval('sq', 20)", at(&["20"], "SELECT 1")),
            ("SELECT * FROM sq", at(&["20|0|t"], "SELECT 1")),
            ("SELECT nextval('sq'), nextval('sq')", at(&["21|22"], "SELECT 1")),
            ("SELECT * FROM \"sq\"", at(&["22|31|t"], "SELECT 1")),
            ("CREATE SEQUENCE s5 START 5 INCREMENT 3", at(&[], "CREATE SEQUENCE")),
            ("SELECT * FROM s5", at(&["5|0|f"], "SELECT 1")),
            ("SELECT nextval('s5'), nextval('s5')", at(&["5|8"], "SELECT 1")),
            ("SELECT s.last_value FROM s5 s", at(&["8"], "SELECT 1")),
            ("SELECT last_value FROM public.s5", at(&["8"], "SELECT 1")),
            ("SELECT last_value + 1 AS nx FROM s5 WHERE is_called", at(&["9"], "SELECT 1")),
            ("SELECT count(*) FROM s5", at(&["1"], "SELECT 1")),
            ("SELECT (SELECT last_value FROM s5) + 1", at(&["9"], "SELECT 1")),
            // A serial column's.
            ("CREATE TABLE ser (id serial PRIMARY KEY, v text)", at(&[], "CREATE TABLE")),
            ("SELECT last_value, is_called FROM ser_id_seq", at(&["1|f"], "SELECT 1")),
            ("INSERT INTO ser (v) VALUES ('a'), ('b')", at(&[], "INSERT 0 2")),
            ("SELECT last_value, is_called FROM ser_id_seq", at(&["2|t"], "SELECT 1")),
            // Not a table.
            ("INSERT INTO sq VALUES (1, 0, true)", err("42809")),
            ("UPDATE sq SET last_value = 5", err("42809")),
            ("DELETE FROM ser_id_seq", err("42809")),
        ] {
            assert_eq!(answer(&db, &mut s, sql).await, expected, "{sql}");
        }
        // Not transactional: a value a rolled-back block took stays taken.
        ok(&db, &mut s, "BEGIN").await;
        assert_eq!(answer(&db, &mut s, "SELECT nextval('sq')").await, at(&["23"], "SELECT 1"));
        assert_eq!(answer(&db, &mut s, "SELECT last_value FROM sq").await, at(&["23"], "SELECT 1"));
        ok(&db, &mut s, "ROLLBACK").await;
        assert_eq!(answer(&db, &mut s, "SELECT last_value FROM sq").await, at(&["23"], "SELECT 1"));
    })
    .await
    .expect("bounded");
}

/// A composite foreign key holds on the tuple, never column by column: a
/// row whose values are each some parent's but together none's is refused,
/// on every path a row is written by, and a parent's tuple is not removed or
/// moved from under a child. MATCH SIMPLE exempts a row with any key column
/// NULL. Every answer is PostgreSQL 17's (`cfk6f_pg17`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn composite_foreign_key_is_checked_on_the_tuple() {
    tokio::time::timeout(std::time::Duration::from_secs(300), async {
        let db = db().await;
        let mut s = session(&db);
        for sql in [
            "CREATE TABLE p (x int, y int, z int, PRIMARY KEY (x, y))",
            "INSERT INTO p VALUES (1, 1, 0), (1, 2, 0), (2, 1, 0)",
            "CREATE TABLE c1 (id int PRIMARY KEY, a int, b int, FOREIGN KEY (a, b) REFERENCES p (x, y))",
            "CREATE TABLE src (id int, a int, b int)",
            "INSERT INTO src VALUES (20, 1, 2), (21, 2, 2)",
        ] {
            ok(&db, &mut s, sql).await;
        }
        let ins = |rows: &[&str], tag: &str| -> Result<(Vec<String>, String), String> {
            Ok((rows.iter().map(|r| r.to_string()).collect(), tag.to_string()))
        };
        let err = |code: &str| -> Result<(Vec<String>, String), String> { Err(code.to_string()) };
        for (sql, expected) in [
            ("INSERT INTO c1 VALUES (1, 1, 1)", ins(&[], "INSERT 0 1")),
            // Both values are some parent's; the tuple is none's.
            ("INSERT INTO c1 VALUES (2, 2, 2)", err("23503")),
            // MATCH SIMPLE: any NULL exempts the row.
            ("INSERT INTO c1 VALUES (3, NULL, 7)", ins(&[], "INSERT 0 1")),
            ("INSERT INTO c1 VALUES (4, 1, NULL)", ins(&[], "INSERT 0 1")),
            // A column left out is NULL.
            ("INSERT INTO c1 (id, a) VALUES (9, 5)", ins(&[], "INSERT 0 1")),
            ("INSERT INTO c1 VALUES (5, 2, 1), (6, 1, 2)", ins(&[], "INSERT 0 2")),
            ("INSERT INTO c1 VALUES (7, 2, 1), (8, 3, 3)", err("23503")),
            ("INSERT INTO c1 (id, a, b) SELECT id, a, b FROM src WHERE id = 20", ins(&[], "INSERT 0 1")),
            ("INSERT INTO c1 (id, a, b) SELECT id, a, b FROM src WHERE id > 20", err("23503")),
            // An UPDATE of one column is checked with the other as it is.
            ("UPDATE c1 SET b = 2 WHERE id = 1", ins(&[], "UPDATE 1")),
            ("UPDATE c1 SET b = 9 WHERE id = 1", err("23503")),
            ("UPDATE c1 SET a = a + 1 WHERE id = 6", err("23503")),
            ("UPDATE c1 SET a = 2, b = 1 WHERE id = 6", ins(&[], "UPDATE 1")),
            ("UPDATE c1 SET a = NULL WHERE id = 1", ins(&[], "UPDATE 1")),
            ("UPDATE c1 SET a = 1 WHERE id = 1", ins(&[], "UPDATE 1")),
            // ON CONFLICT: a row skipped or turned into an update is not
            // checked for the key it proposed; the update's own is.
            ("INSERT INTO c1 VALUES (1, 9, 9) ON CONFLICT (id) DO NOTHING", ins(&[], "INSERT 0 0")),
            ("INSERT INTO c1 VALUES (1, 9, 9) ON CONFLICT (id) DO UPDATE SET a = excluded.a, b = excluded.b", err("23503")),
            ("INSERT INTO c1 VALUES (1, 2, 1) ON CONFLICT (id) DO UPDATE SET a = excluded.a, b = excluded.b", ins(&[], "INSERT 0 1")),
            ("INSERT INTO c1 VALUES (30, 9, 9) ON CONFLICT (id) DO NOTHING", err("23503")),
            ("SELECT id, a, b FROM c1 ORDER BY id", ins(&["1|2|1", "3|NULL|7", "4|1|NULL", "5|2|1", "6|2|1", "9|5|NULL", "20|1|2"], "SELECT 7")),
            // The parent side: a referenced tuple is not deleted or moved.
            ("DELETE FROM p WHERE x = 2 AND y = 1", err("23503")),
            ("UPDATE p SET y = 7 WHERE x = 2 AND y = 1", err("23503")),
            // Unreferenced, or a column outside the key: as before.
            ("UPDATE p SET z = 5 WHERE x = 1 AND y = 1", ins(&[], "UPDATE 1")),
            ("DELETE FROM p WHERE x = 1 AND y = 1", ins(&[], "DELETE 1")),
            ("DROP TABLE p", err("2BP01")),
        ] {
            assert_eq!(answer(&db, &mut s, sql).await, expected, "{sql}");
        }
        // COPY: each row's tuple, a NULL exempting it.
        assert_eq!(copy_in(&db, &mut s, "c1", "40\t1\t2\n41\t\\N\t5\n").await.as_deref(), Ok("COPY 2"));
        let e = copy_in(&db, &mut s, "c1", "42\t1\t9\n").await.expect_err("no parent");
        assert_eq!(sqlstate_of(&e), "23503", "{e}");
        assert!(e.contains("Key (a, b)=(1, 9)") || e.contains("key (a, b)=(1, 9)"), "{e}");
        // In a block, rolled back with it.
        ok(&db, &mut s, "BEGIN").await;
        assert_eq!(answer(&db, &mut s, "INSERT INTO c1 VALUES (50, 1, 2)").await, ins(&[], "INSERT 0 1"));
        ok(&db, &mut s, "ROLLBACK").await;
        assert_eq!(answer(&db, &mut s, "SELECT count(*) FROM c1 WHERE id = 50").await, ins(&["0"], "SELECT 1"));
    })
    .await
    .expect("bounded");
}

/// A composite key's declaration answers as PostgreSQL 17 does: a list
/// with no unique key over exactly its columns, lists of different
/// lengths, a referenced column twice (42830), a missing column (42703),
/// a pair of incompatible types (42804), MATCH PARTIAL (0A000); a list in
/// any order of a key's columns, or none (the primary key), is accepted,
/// and an unnamed key is `<table>_<a>_<b>_fkey`, numbered past a taken name.
/// `ADD` checks the rows already there unless NOT VALID.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn composite_foreign_key_declarations_answer_as_postgres() {
    tokio::time::timeout(std::time::Duration::from_secs(300), async {
        let db = db().await;
        let mut s = session(&db);
        for sql in [
            "CREATE TABLE p (x int, y int, z int, PRIMARY KEY (x, y))",
            "CREATE TABLE pu (x int, y int, UNIQUE (y, x))",
            "INSERT INTO p VALUES (1, 1, 0), (1, 2, 0), (2, 1, 0)",
        ] {
            ok(&db, &mut s, sql).await;
        }
        let done = |tag: &str| -> Result<(Vec<String>, String), String> { Ok((Vec::new(), tag.to_string())) };
        let err = |code: &str| -> Result<(Vec<String>, String), String> { Err(code.to_string()) };
        for (sql, expected) in [
            ("CREATE TABLE c3 (a int, b int, FOREIGN KEY (a, b) REFERENCES p (x))", err("42830")),
            ("CREATE TABLE c3 (a int, FOREIGN KEY (a) REFERENCES p)", err("42830")),
            ("CREATE TABLE c3 (a int, b int, c int, FOREIGN KEY (a, b, c) REFERENCES p)", err("42830")),
            ("CREATE TABLE c3 (a int REFERENCES p)", err("42830")),
            ("CREATE TABLE c3 (a int, b int, FOREIGN KEY (a) REFERENCES p (x, y))", err("42830")),
            ("CREATE TABLE c4 (a int, b int, FOREIGN KEY (a, b) REFERENCES p (x, z))", err("42830")),
            ("CREATE TABLE c4 (a int, b int, FOREIGN KEY (a, b) REFERENCES p (x, x))", err("42830")),
            ("CREATE TABLE c4 (a int, b int, FOREIGN KEY (a, q) REFERENCES p)", err("42703")),
            ("CREATE TABLE c4 (a int, b int, FOREIGN KEY (a, b) REFERENCES p (x, q))", err("42703")),
            ("CREATE TABLE c5 (a int, b text, FOREIGN KEY (a, b) REFERENCES p (x, y))", err("42804")),
            ("CREATE TABLE c7 (a int, b int, FOREIGN KEY (a, b) REFERENCES p MATCH PARTIAL)", err("0A000")),
            ("CREATE TABLE c4 (a int, b int, FOREIGN KEY (a, b) REFERENCES p (y, x))", done("CREATE TABLE")),
            ("CREATE TABLE c4b (a int, b int, FOREIGN KEY (a, b) REFERENCES pu (x, y))", done("CREATE TABLE")),
            ("CREATE TABLE c2 (a int, b int, CONSTRAINT fk2 FOREIGN KEY (a, b) REFERENCES p)", done("CREATE TABLE")),
            ("CREATE TABLE c9 (a int, b int, CONSTRAINT c9_a_b_fkey CHECK (a > 0), FOREIGN KEY (a, b) REFERENCES p)", done("CREATE TABLE")),
        ] {
            assert_eq!(answer(&db, &mut s, sql).await, expected, "{sql}");
        }
        assert_eq!(
            answer(&db, &mut s, "SELECT conname, pg_get_constraintdef(oid) FROM pg_constraint WHERE contype = 'f' ORDER BY conname")
                .await
                .unwrap()
                .0,
            [
                // PostgreSQL quotes a name only when it must; the engine's
                // definitions always quote (as its one-column keys' do).
                r#"c4_a_b_fkey|FOREIGN KEY (a, b) REFERENCES p(y, x)"#,
                r#"c4b_a_b_fkey|FOREIGN KEY (a, b) REFERENCES pu(x, y)"#,
                r#"c9_a_b_fkey1|FOREIGN KEY (a, b) REFERENCES p(x, y)"#,
                r#"fk2|FOREIGN KEY (a, b) REFERENCES p(x, y)"#,
            ]
        );
        // The reversed list pairs a with y: (1, 2) needs p (x=2, y=1).
        assert_eq!(answer(&db, &mut s, "INSERT INTO c4 VALUES (1, 2)").await, done("INSERT 0 1"));
        assert_eq!(answer(&db, &mut s, "INSERT INTO c4 VALUES (2, 2)").await, err("23503"));
        assert_eq!(
            answer(&db, &mut s, "SELECT conkey, confkey, confmatchtype FROM pg_constraint WHERE conname = 'c4_a_b_fkey'")
                .await
                .unwrap()
                .0,
            ["{1,2}|{2,1}|s"]
        );

        // ADD over rows already there; NOT VALID; VALIDATE.
        for sql in ["CREATE TABLE c8 (a int, b int)", "INSERT INTO c8 VALUES (1, 1), (5, 5), (NULL, 5)"] {
            ok(&db, &mut s, sql).await;
        }
        for (sql, expected) in [
            ("ALTER TABLE c8 ADD FOREIGN KEY (a, b) REFERENCES p", err("23503")),
            ("ALTER TABLE c8 ADD CONSTRAINT fk8 FOREIGN KEY (a, b) REFERENCES p NOT VALID", done("ALTER TABLE")),
            ("INSERT INTO c8 VALUES (6, 6)", err("23503")),
            ("ALTER TABLE c8 VALIDATE CONSTRAINT fk8", err("23503")),
            ("DELETE FROM c8 WHERE a = 5", done("DELETE 1")),
            ("ALTER TABLE c8 VALIDATE CONSTRAINT fk8", done("ALTER TABLE")),
            ("ALTER TABLE c8 ADD FOREIGN KEY (b, a) REFERENCES p (y, x)", done("ALTER TABLE")),
        ] {
            assert_eq!(answer(&db, &mut s, sql).await, expected, "{sql}");
        }
        assert_eq!(
            answer(&db, &mut s, "SELECT conname FROM pg_constraint WHERE conrelid = 'c8'::regclass ORDER BY conname")
                .await
                .unwrap()
                .0,
            ["c8_b_a_fkey", "fk8"]
        );
    })
    .await
    .expect("bounded");
}

/// MATCH FULL: a key's columns are all NULL or none is (23503 with
/// PostgreSQL's words otherwise), on insert, update and `ADD`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn composite_foreign_key_match_full() {
    tokio::time::timeout(std::time::Duration::from_secs(300), async {
        let db = db().await;
        let mut s = session(&db);
        for sql in [
            "CREATE TABLE p (x int, y int, PRIMARY KEY (x, y))",
            "INSERT INTO p VALUES (1, 1)",
            "CREATE TABLE c6 (a int, b int, FOREIGN KEY (a, b) REFERENCES p MATCH FULL)",
        ] {
            ok(&db, &mut s, sql).await;
        }
        let done = |tag: &str| -> Result<(Vec<String>, String), String> { Ok((Vec::new(), tag.to_string())) };
        let err = |code: &str| -> Result<(Vec<String>, String), String> { Err(code.to_string()) };
        for (sql, expected) in [
            ("INSERT INTO c6 VALUES (NULL, NULL)", done("INSERT 0 1")),
            ("INSERT INTO c6 VALUES (1, NULL)", err("23503")),
            ("INSERT INTO c6 VALUES (NULL, 1)", err("23503")),
            ("INSERT INTO c6 VALUES (1, 1)", done("INSERT 0 1")),
            ("INSERT INTO c6 VALUES (9, 9)", err("23503")),
            ("UPDATE c6 SET a = NULL WHERE a = 1", err("23503")),
            ("UPDATE c6 SET a = NULL, b = NULL WHERE a = 1", done("UPDATE 1")),
        ] {
            assert_eq!(answer(&db, &mut s, sql).await, expected, "{sql}");
        }
        let e = rows(&db, &mut s, "INSERT INTO c6 VALUES (1, NULL)").await.unwrap_err();
        assert!(e.contains("MATCH FULL does not allow mixing of null and nonnull key values"), "{e}");
        assert_eq!(
            answer(&db, &mut s, "SELECT confmatchtype, pg_get_constraintdef(oid) FROM pg_constraint WHERE conrelid = 'c6'::regclass")
                .await
                .unwrap()
                .0,
            [r#"f|FOREIGN KEY (a, b) REFERENCES p(x, y) MATCH FULL"#]
        );
        ok(&db, &mut s, "CREATE TABLE c8f (a int, b int)").await;
        ok(&db, &mut s, "INSERT INTO c8f VALUES (1, NULL)").await;
        assert_eq!(answer(&db, &mut s, "ALTER TABLE c8f ADD FOREIGN KEY (a, b) REFERENCES p MATCH FULL").await, err("23503"));
        assert_eq!(answer(&db, &mut s, "ALTER TABLE c8f ADD FOREIGN KEY (a, b) REFERENCES p").await, done("ALTER TABLE"));
    })
    .await
    .expect("bounded");
}

/// A composite key onto its own table is asked at the end of the
/// statement, as a one-column one is: rows that are each other's parents
/// go in together, an orphan does not, and a parent tuple deleted with
/// every row referencing it goes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn composite_self_referencing_foreign_key_is_checked_at_the_end_of_the_statement() {
    tokio::time::timeout(std::time::Duration::from_secs(300), async {
        let db = db().await;
        let mut s = session(&db);
        ok(&db, &mut s, "CREATE TABLE s (id int, k int, pid int, pk int, PRIMARY KEY (id, k), FOREIGN KEY (pid, pk) REFERENCES s)").await;
        let done = |tag: &str| -> Result<(Vec<String>, String), String> { Ok((Vec::new(), tag.to_string())) };
        let err = |code: &str| -> Result<(Vec<String>, String), String> { Err(code.to_string()) };
        for (sql, expected) in [
            ("INSERT INTO s VALUES (1, 1, 1, 1)", done("INSERT 0 1")),
            ("INSERT INTO s VALUES (2, 2, 3, 3), (3, 3, 2, 2)", done("INSERT 0 2")),
            ("INSERT INTO s VALUES (4, 4, 5, 5)", err("23503")),
            ("UPDATE s SET pid = 9 WHERE id = 2", err("23503")),
            ("DELETE FROM s WHERE id = 2", err("23503")),
            ("DELETE FROM s WHERE id IN (2, 3)", done("DELETE 2")),
        ] {
            assert_eq!(answer(&db, &mut s, sql).await, expected, "{sql}");
        }
        assert_eq!(answer(&db, &mut s, "SELECT id FROM s ORDER BY id").await.unwrap().0, ["1"]);
        assert_eq!(copy_in(&db, &mut s, "s", "5\t5\t6\t6\n6\t6\t5\t5\n").await.as_deref(), Ok("COPY 2"));
        let e = copy_in(&db, &mut s, "s", "7\t7\t8\t8\n").await.expect_err("an orphan");
        assert_eq!(sqlstate_of(&e), "23503", "{e}");
    })
    .await
    .expect("bounded");
}

/// A composite key's actions, as PostgreSQL 17 applies them on the same
/// statements: CASCADE deletes and moves the referencing tuples whole,
/// SET NULL and SET DEFAULT set every key column or the ones the action
/// lists (`ON DELETE SET NULL (b)`), a default that names no parent is
/// 23503, and RESTRICT refuses.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn composite_foreign_key_actions_match_postgres() {
    tokio::time::timeout(std::time::Duration::from_secs(300), async {
        let db = db().await;
        let mut s = session(&db);
        let at = |rows: &[&str], tag: &str| -> Result<(Vec<String>, String), String> {
            Ok((rows.iter().map(|r| r.to_string()).collect(), tag.to_string()))
        };
        let err = |code: &str| -> Result<(Vec<String>, String), String> { Err(code.to_string()) };
        for sql in [
            "CREATE TABLE p (x int, y int, PRIMARY KEY (x, y))",
            "INSERT INTO p VALUES (1, 1), (1, 2), (2, 1), (2, 2), (3, 3), (0, 0)",
            "CREATE TABLE cc (id int PRIMARY KEY, a int, b int, FOREIGN KEY (a, b) REFERENCES p ON DELETE CASCADE ON UPDATE CASCADE)",
            "INSERT INTO cc VALUES (1, 1, 1), (2, 1, 2), (3, 2, 1), (4, NULL, 1)",
        ] {
            ok(&db, &mut s, sql).await;
        }
        for (sql, expected) in [
            ("DELETE FROM p WHERE x = 1 AND y = 1", at(&[], "DELETE 1")),
            ("SELECT id, a, b FROM cc ORDER BY id", at(&["2|1|2", "3|2|1", "4|NULL|1"], "SELECT 3")),
            ("UPDATE p SET y = 9 WHERE x = 1 AND y = 2", at(&[], "UPDATE 1")),
            ("SELECT id, a, b FROM cc ORDER BY id", at(&["2|1|9", "3|2|1", "4|NULL|1"], "SELECT 3")),
            // Two parent rows moved by one statement, each child following
            // its own parent.
            ("UPDATE p SET x = x + 10 WHERE x = 2", at(&[], "UPDATE 2")),
            ("SELECT id, a, b FROM cc ORDER BY id", at(&["2|1|9", "3|12|1", "4|NULL|1"], "SELECT 3")),
            (
                "CREATE TABLE cn (id int PRIMARY KEY, a int, b int, FOREIGN KEY (a, b) REFERENCES p ON DELETE SET NULL ON UPDATE SET NULL)",
                at(&[], "CREATE TABLE"),
            ),
            ("INSERT INTO cn VALUES (1, 3, 3), (2, 12, 2)", at(&[], "INSERT 0 2")),
            ("DELETE FROM p WHERE x = 3", at(&[], "DELETE 1")),
            ("UPDATE p SET y = 5 WHERE x = 12 AND y = 2", at(&[], "UPDATE 1")),
            ("SELECT id, a, b FROM cn ORDER BY id", at(&["1|NULL|NULL", "2|NULL|NULL"], "SELECT 2")),
            (
                "CREATE TABLE cs (id int PRIMARY KEY, a int, b int, FOREIGN KEY (a, b) REFERENCES p ON DELETE SET NULL (b))",
                at(&[], "CREATE TABLE"),
            ),
            ("INSERT INTO cs VALUES (1, 12, 5), (2, 0, 0)", at(&[], "INSERT 0 2")),
            ("DELETE FROM p WHERE x = 12 AND y = 5", at(&[], "DELETE 1")),
            ("SELECT id, a, b FROM cs ORDER BY id", at(&["1|12|NULL", "2|0|0"], "SELECT 2")),
            (
                "CREATE TABLE cd (id int PRIMARY KEY, a int DEFAULT 0, b int DEFAULT 0, FOREIGN KEY (a, b) REFERENCES p ON DELETE SET DEFAULT)",
                at(&[], "CREATE TABLE"),
            ),
            ("INSERT INTO p VALUES (7, 7)", at(&[], "INSERT 0 1")),
            ("INSERT INTO cd VALUES (1, 7, 7)", at(&[], "INSERT 0 1")),
            ("DELETE FROM p WHERE x = 7", at(&[], "DELETE 1")),
            ("SELECT id, a, b FROM cd ORDER BY id", at(&["1|0|0"], "SELECT 1")),
            // The default is the tuple being deleted.
            ("DELETE FROM p WHERE x = 0", err("23503")),
            (
                "CREATE TABLE cd2 (id int PRIMARY KEY, a int DEFAULT 5, b int DEFAULT 5, FOREIGN KEY (a, b) REFERENCES p ON DELETE SET DEFAULT (b))",
                at(&[], "CREATE TABLE"),
            ),
            ("INSERT INTO p VALUES (8, 8)", at(&[], "INSERT 0 1")),
            ("INSERT INTO cd2 VALUES (1, 8, 8)", at(&[], "INSERT 0 1")),
            // (8, 5) is no parent's.
            ("DELETE FROM p WHERE x = 8", err("23503")),
            ("SELECT id, a, b FROM cd2 ORDER BY id", at(&["1|8|8"], "SELECT 1")),
            (
                "CREATE TABLE cr (id int PRIMARY KEY, a int, b int, FOREIGN KEY (a, b) REFERENCES p ON UPDATE RESTRICT ON DELETE RESTRICT)",
                at(&[], "CREATE TABLE"),
            ),
            ("INSERT INTO p VALUES (4, 4)", at(&[], "INSERT 0 1")),
            ("INSERT INTO cr VALUES (1, 4, 4)", at(&[], "INSERT 0 1")),
            // (A key of RESTRICT has a code of its own.)
            ("UPDATE p SET y = 5 WHERE x = 4", err("23001")),
            ("DELETE FROM p WHERE x = 4", err("23001")),
            // MATCH FULL with a partial SET NULL: the action's own row breaks
            // the key, as in PostgreSQL.
            (
                "CREATE TABLE cf (a int, b int, FOREIGN KEY (a, b) REFERENCES p MATCH FULL ON DELETE SET NULL (b))",
                at(&[], "CREATE TABLE"),
            ),
            ("INSERT INTO cf VALUES (1, 9)", at(&[], "INSERT 0 1")),
            ("DELETE FROM p WHERE x = 1 AND y = 9", err("23503")),
        ] {
            assert_eq!(answer(&db, &mut s, sql).await, expected, "{sql}");
        }
        assert_eq!(
            answer(
                &db,
                &mut s,
                "SELECT conname, confupdtype, confdeltype, pg_get_constraintdef(oid) FROM pg_constraint \
                 WHERE conname IN ('cs_a_b_fkey', 'cc_a_b_fkey') ORDER BY conname"
            )
            .await
            .unwrap()
            .0,
            [
                r#"cc_a_b_fkey|c|c|FOREIGN KEY (a, b) REFERENCES p(x, y) ON UPDATE CASCADE ON DELETE CASCADE"#,
                r#"cs_a_b_fkey|a|n|FOREIGN KEY (a, b) REFERENCES p(x, y) ON DELETE SET NULL (b)"#,
            ]
        );
        assert_eq!(
            answer(
                &db,
                &mut s,
                "SELECT constraint_name, column_name, ordinal_position, position_in_unique_constraint \
                 FROM information_schema.key_column_usage WHERE table_name = 'cc' ORDER BY constraint_name, ordinal_position"
            )
            .await
            .unwrap()
            .0,
            ["cc_a_b_fkey|a|1|1", "cc_a_b_fkey|b|2|2", "cc_pkey|id|1|NULL"]
        );
        assert_eq!(
            answer(
                &db,
                &mut s,
                "SELECT constraint_name, unique_constraint_name, match_option, update_rule, delete_rule \
                 FROM information_schema.referential_constraints ORDER BY constraint_name"
            )
            .await
            .unwrap()
            .0,
            [
                "cc_a_b_fkey|p_pkey|NONE|CASCADE|CASCADE",
                "cd2_a_b_fkey|p_pkey|NONE|NO ACTION|SET DEFAULT",
                "cd_a_b_fkey|p_pkey|NONE|NO ACTION|SET DEFAULT",
                "cf_a_b_fkey|p_pkey|FULL|NO ACTION|SET NULL",
                "cn_a_b_fkey|p_pkey|NONE|SET NULL|SET NULL",
                "cr_a_b_fkey|p_pkey|NONE|RESTRICT|RESTRICT",
                "cs_a_b_fkey|p_pkey|NONE|NO ACTION|SET NULL",
            ]
        );
    })
    .await
    .expect("bounded");
}

/// What depends on a composite key, as PostgreSQL 17 decides it: the unique
/// or primary key it references is not dropped without CASCADE (2BP01),
/// which drops the key; nor is a referenced column; a referencing column's
/// drop takes the key with it; a renamed column or table keeps it working;
/// `DROP TABLE … CASCADE` drops it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn composite_foreign_key_dependencies() {
    tokio::time::timeout(std::time::Duration::from_secs(300), async {
        let db = db().await;
        let mut s = session(&db);
        let at = |rows: &[&str], tag: &str| -> Result<(Vec<String>, String), String> {
            Ok((rows.iter().map(|r| r.to_string()).collect(), tag.to_string()))
        };
        let err = |code: &str| -> Result<(Vec<String>, String), String> { Err(code.to_string()) };
        for (sql, expected) in [
            ("CREATE TABLE pu (x int, y int, z int, CONSTRAINT pu_xy UNIQUE (x, y))", at(&[], "CREATE TABLE")),
            ("INSERT INTO pu VALUES (1, 1, 1)", at(&[], "INSERT 0 1")),
            ("CREATE TABLE cu (a int, b int, CONSTRAINT cu_fk FOREIGN KEY (b, a) REFERENCES pu (y, x))", at(&[], "CREATE TABLE")),
            ("INSERT INTO cu VALUES (1, 1)", at(&[], "INSERT 0 1")),
            ("ALTER TABLE pu DROP CONSTRAINT pu_xy", err("2BP01")),
            ("ALTER TABLE pu DROP CONSTRAINT pu_xy CASCADE", at(&[], "ALTER TABLE")),
            ("SELECT conname FROM pg_constraint WHERE conrelid = 'cu'::regclass", at(&[], "SELECT 0")),
            ("INSERT INTO cu VALUES (5, 5)", at(&[], "INSERT 0 1")),
            ("CREATE TABLE pk2 (x int, y int, PRIMARY KEY (x, y))", at(&[], "CREATE TABLE")),
            ("CREATE TABLE ck2 (a int, b int, FOREIGN KEY (a, b) REFERENCES pk2)", at(&[], "CREATE TABLE")),
            ("ALTER TABLE pk2 DROP CONSTRAINT pk2_pkey", err("2BP01")),
            ("ALTER TABLE pk2 DROP COLUMN y", err("2BP01")),
            // Dropping a referencing column drops the key, whole.
            ("ALTER TABLE ck2 DROP COLUMN b", at(&[], "ALTER TABLE")),
            ("SELECT conname FROM pg_constraint WHERE conrelid = 'ck2'::regclass", at(&[], "SELECT 0")),
            ("INSERT INTO ck2 VALUES (9)", at(&[], "INSERT 0 1")),
            ("ALTER TABLE pk2 DROP CONSTRAINT pk2_pkey", at(&[], "ALTER TABLE")),
            ("CREATE TABLE pr (x int, y int, PRIMARY KEY (x, y))", at(&[], "CREATE TABLE")),
            ("INSERT INTO pr VALUES (1, 1)", at(&[], "INSERT 0 1")),
            ("CREATE TABLE cr2 (a int, b int, FOREIGN KEY (a, b) REFERENCES pr)", at(&[], "CREATE TABLE")),
            ("INSERT INTO cr2 VALUES (1, 1)", at(&[], "INSERT 0 1")),
            ("ALTER TABLE pr RENAME COLUMN y TO yy", at(&[], "ALTER TABLE")),
            ("ALTER TABLE cr2 RENAME COLUMN b TO bb", at(&[], "ALTER TABLE")),
            ("ALTER TABLE pr RENAME TO pr2", at(&[], "ALTER TABLE")),
            (
                "SELECT pg_get_constraintdef(oid) FROM pg_constraint WHERE conrelid = 'cr2'::regclass",
                at(&[r#"FOREIGN KEY (a, bb) REFERENCES pr2(x, yy)"#], "SELECT 1"),
            ),
            ("INSERT INTO cr2 VALUES (1, 2)", err("23503")),
            ("INSERT INTO cr2 VALUES (1, 1)", at(&[], "INSERT 0 1")),
            ("DELETE FROM pr2", err("23503")),
            ("DROP TABLE pr2", err("2BP01")),
            ("DROP TABLE pr2 CASCADE", at(&[], "DROP TABLE")),
            ("SELECT count(*) FROM pg_constraint WHERE conrelid = 'cr2'::regclass AND contype = 'f'", at(&["0"], "SELECT 1")),
            ("INSERT INTO cr2 VALUES (9, 9)", at(&[], "INSERT 0 1")),
        ] {
            assert_eq!(answer(&db, &mut s, sql).await, expected, "{sql}");
        }
    })
    .await
    .expect("bounded");
}

/// denevcloud-df, 2026-11-26: over a join, an aggregate of a `NUMERIC(p,6)`
/// column read through a cast or an expression (`SUM(b.q)::text`,
/// `(SUM(b.q)+0)`, `MAX(b.q)::text`) came back a thousand times too small,
/// with no error: the synthetic column the expression reads was typed at the
/// engine's nine places, while the fold produced the column's six. A lone
/// `SUM(b.q)`, the same cast on one table, and the subquery form were right.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_aggregate_cast_over_a_join_keeps_the_column_scale() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE sc_o (id INT PRIMARY KEY, v NUMERIC(19,6) NOT NULL)").await;
    ok(&db, &mut s, "CREATE TABLE sc_b (id INT PRIMARY KEY, oid INT NOT NULL, q NUMERIC(19,6) NOT NULL)").await;
    ok(&db, &mut s, "INSERT INTO sc_o VALUES (1, 10), (2, 1.5)").await;
    ok(&db, &mut s, "INSERT INTO sc_b VALUES (1, 1, 2), (2, 1, 3), (3, 2, 0.25)").await;
    let num = |v: &Option<String>| v.as_deref().unwrap_or("NULL").parse::<f64>().unwrap_or(f64::NAN);
    let got = one(
        &db,
        &mut s,
        "SELECT SUM(b.q), SUM(b.q)::text, CAST(SUM(b.q) AS text), (SUM(b.q)+0)::text, MAX(b.q)::text, \
         SUM(o.v)::text, SUM(b.q)::numeric(19,6)::text FROM sc_b b INNER JOIN sc_o o ON o.id = b.oid",
    )
    .await;
    let want = [5.25, 5.25, 5.25, 5.25, 3.0, 21.5, 5.25];
    let values: Vec<f64> = got[0].iter().map(num).collect();
    assert_eq!(values, want, "{got:?}");

    let grouped = one(
        &db,
        &mut s,
        "SELECT o.id, SUM(b.q)::text, MAX(o.v)::text FROM sc_b b JOIN sc_o o ON o.id = b.oid GROUP BY o.id ORDER BY o.id",
    )
    .await;
    let grouped: Vec<Vec<f64>> = grouped.iter().map(|r| r.iter().map(num).collect()).collect();
    assert_eq!(grouped, vec![vec![1.0, 5.0, 10.0], vec![2.0, 0.25, 1.5]]);
}

/// A derived table after a comma with no space, `FROM t,(SELECT …) d`, is a
/// cross join as it is with one. go-tpc's TPC-C consistency check 3.3.2.4
/// writes it that way, and was refused as a syntax error at
/// `JOIN__cte_d_…`: the comma's rewrite to `CROSS JOIN` left no space
/// before the derived table's name.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_derived_table_right_after_a_comma_joins() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE cd_o (o_id INT PRIMARY KEY, o_d INT NOT NULL, o_cnt INT NOT NULL)").await;
    ok(&db, &mut s, "CREATE TABLE cd_ol (id INT PRIMARY KEY, ol_d INT NOT NULL)").await;
    ok(&db, &mut s, "INSERT INTO cd_o VALUES (1, 1, 2), (2, 2, 1), (3, 2, 2)").await;
    ok(&db, &mut s, "INSERT INTO cd_ol VALUES (1, 1), (2, 1), (3, 2), (4, 2), (5, 2)").await;
    let spaced = one(
        &db,
        &mut s,
        "SELECT o_d, SUM(o_cnt) sm, MAX(cn) cn FROM cd_o, (SELECT ol_d, COUNT(*) cn FROM cd_ol GROUP BY ol_d) ol \
         WHERE ol_d = o_d GROUP BY o_d ORDER BY o_d",
    )
    .await;
    assert_eq!(spaced, vec![r(&[Some("1"), Some("2"), Some("2")]), r(&[Some("2"), Some("3"), Some("3")])]);
    let tight = one(
        &db,
        &mut s,
        "SELECT o_d, SUM(o_cnt) sm, MAX(cn) cn FROM cd_o,(SELECT ol_d, COUNT(*) cn FROM cd_ol GROUP BY ol_d) ol \
         WHERE ol_d=o_d GROUP BY o_d ORDER BY o_d",
    )
    .await;
    assert_eq!(tight, spaced);
    // And nested in another derived table, as the check sends it.
    let nested = one(
        &db,
        &mut s,
        "SELECT count(*) FROM (SELECT o_d, SUM(o_cnt) sm1, MAX(cn) as cn FROM cd_o,(SELECT ol_d, COUNT(*) cn FROM cd_ol \
         GROUP BY ol_d) ol WHERE ol_d=o_d GROUP BY o_d) t1 WHERE sm1<>cn",
    )
    .await;
    assert_eq!(nested, vec![r(&[Some("0")])]);
    // Two derived tables either side of the comma (check 3.3.2.9).
    let two = |sep: &str| {
        format!(
            "SELECT COUNT(*) FROM (SELECT o_d, SUM(o_cnt) s1 FROM cd_o GROUP BY o_d) d{sep}(SELECT ol_d, COUNT(*) s2 FROM cd_ol \
             GROUP BY ol_d) h WHERE ol_d=o_d AND s1<>s2"
        )
    };
    let spaced = one(&db, &mut s, &two(", ")).await;
    assert_eq!(spaced, vec![r(&[Some("0")])]);
    assert_eq!(one(&db, &mut s, &two(",")).await, spaced);
}

/// `INTERVAL '90' DAY`, the standard's spelling with a field, is ninety days,
/// and `date_add`/`date_subtract` (PostgreSQL 16) are timestamp arithmetic.
/// TPC-H as go-tpc sends it writes both. The field was left unread: a WHERE
/// was refused, and in a select list `d - INTERVAL '90' DAY AS x` answered
/// `d` itself, the field taken for an alias. Values checked against
/// PostgreSQL 18.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_interval_with_a_field_and_date_add_move_the_calendar() {
    let db = db().await;
    let mut s = session(&db);
    let got = one(
        &db,
        &mut s,
        "SELECT date '1998-12-01' - interval '90' day AS x, ('1995-01-01'::timestamptz + interval '3' month)::text, \
         (date_add('1997-07-01', interval '3' month))::text, (date_subtract('1997-07-01'::timestamptz, interval '1 day'))::text",
    )
    .await;
    assert_eq!(
        got,
        vec![r(&[
            Some("1998-09-02 00:00:00"),
            Some("1995-04-01 00:00:00+00"),
            Some("1997-10-01 00:00:00+00"),
            Some("1997-06-30 00:00:00+00"),
        ])]
    );
    ok(&db, &mut s, "CREATE TABLE iv_l (id INT PRIMARY KEY, shipped DATE NOT NULL, price INT NOT NULL)").await;
    ok(&db, &mut s, "INSERT INTO iv_l VALUES (1, '1998-08-01', 10), (2, '1998-09-15', 20), (3, '1997-08-01', 40)").await;
    let got = one(&db, &mut s, "SELECT sum(price) FROM iv_l WHERE shipped <= date '1998-12-01' - interval '90' day").await;
    assert_eq!(got, vec![r(&[Some("50")])]);
    // A view defined with them, as go-tpc's Q15 is.
    ok(
        &db,
        &mut s,
        "CREATE OR REPLACE VIEW iv_rev (n, total) AS SELECT count(*), sum(price) FROM iv_l \
         WHERE shipped >= '1997-07-01' AND shipped < date_add('1997-07-01', interval '3' month)",
    )
    .await;
    assert_eq!(one(&db, &mut s, "SELECT n, total FROM iv_rev").await, vec![r(&[Some("1"), Some("40")])]);
}

/// `BETWEEN` bounds that are arithmetic, and `date(x)` as a cast, as
/// TPC-H's Q6, Q7 and Q10 write them: `l_discount BETWEEN 0.06 - 0.01 AND
/// 0.06 + 0.01` was refused ("BETWEEN bounds must be separated by AND"), and
/// `date('1993-10-01')` as an unknown function.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn between_takes_arithmetic_bounds_and_date_is_a_cast() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE bw_l (id INT PRIMARY KEY, discount NUMERIC(4,2) NOT NULL, shipped DATE NOT NULL)").await;
    ok(
        &db,
        &mut s,
        "INSERT INTO bw_l VALUES (1, 0.04, '1995-03-01'), (2, 0.05, '1996-12-31'), (3, 0.07, '1994-01-01'), (4, 0.08, '1995-06-01')",
    )
    .await;
    let ids = |sql: &'static str| sql;
    for (sql, want) in [
        (ids("SELECT id FROM bw_l WHERE discount BETWEEN 0.06 - 0.01 AND 0.06 + 0.01 ORDER BY id"), vec!["2", "3"]),
        (ids("SELECT id FROM bw_l WHERE discount NOT BETWEEN 0.06 - 0.01 AND 0.06 + 0.01 ORDER BY id"), vec!["1", "4"]),
        (ids("SELECT id FROM bw_l WHERE discount BETWEEN (0.06 - 0.01) AND (0.03 * 2) + 0.01 ORDER BY id"), vec!["2", "3"]),
        (ids("SELECT id FROM bw_l WHERE id BETWEEN 1 + 1 AND 4 - 1 AND discount > 0.05 ORDER BY id"), vec!["3"]),
        (ids("SELECT id FROM bw_l WHERE shipped BETWEEN date('1995-01-01') AND date('1996-12-31') ORDER BY id"), vec!["1", "2", "4"]),
        (ids("SELECT id FROM bw_l WHERE shipped >= date('1995-01-01') AND shipped < date('1995-01-01') + interval '3 month'"), vec!["1"]),
    ] {
        let got: Vec<String> = one(&db, &mut s, sql).await.into_iter().map(|r| r[0].clone().unwrap()).collect();
        assert_eq!(got, want, "{sql}");
    }
}

/// An ON condition in parentheses keeps its join keys. `LEFT JOIN n ON
/// (n.w = o.w AND o.d = n.d AND o.id = n.id)`, as go-tpc's TPC-C check 3.3.2.5
/// writes it, read the parenthesised group as one filter term: no key, so a
/// cross join under a filter, refused as too large past a few thousand rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_parenthesised_on_condition_keeps_its_keys() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE pj_o (w INT, d INT, id INT, carrier INT, PRIMARY KEY (w, d, id))").await;
    ok(&db, &mut s, "CREATE TABLE pj_n (nw INT, nd INT, nid INT, PRIMARY KEY (nw, nd, nid))").await;
    // 30,000 x 10,000 rows: past the guard as a cross join, trivial as a hash join.
    let orders: Vec<String> = (1..=30_000)
        .map(|g| format!("(1, {}, {g}, {})", g % 10, if g % 3 == 0 { "NULL".to_string() } else { "1".to_string() }))
        .collect();
    for chunk in orders.chunks(5_000) {
        ok(&db, &mut s, &format!("INSERT INTO pj_o VALUES {}", chunk.join(", "))).await;
    }
    let new: Vec<String> = (1..=30_000).filter(|g| g % 3 == 0).map(|g| format!("(1, {}, {g})", g % 10)).collect();
    for chunk in new.chunks(5_000) {
        ok(&db, &mut s, &format!("INSERT INTO pj_n VALUES {}", chunk.join(", "))).await;
    }
    for sql in [
        "SELECT count(*) FROM pj_o LEFT JOIN pj_n ON (nw=w AND d=nd AND id=nid) WHERE w = 1 \
         AND ((carrier IS NULL AND nid IS NULL) OR (carrier IS NOT NULL AND nid IS NOT NULL))",
        "SELECT count(*) FROM pj_o o LEFT JOIN pj_n n ON (n.nw = o.w) AND (o.d = n.nd) AND (o.id = n.nid) WHERE o.w = 1 \
         AND ((o.carrier IS NULL AND n.nid IS NULL) OR (o.carrier IS NOT NULL AND n.nid IS NOT NULL))",
    ] {
        // Every order without a carrier has a new_order row and every other
        // has none, so no row is inconsistent: the check counts 0.
        assert_eq!(one(&db, &mut s, sql).await, vec![r(&[Some("0")])], "{sql}");
    }
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM pj_o JOIN pj_n ON (id = nid)").await, vec![r(&[Some("10000")])]);
}

/// `ORDER BY 2` over a join is the second item, also when an earlier item has
/// the same name in the answer.
#[tokio::test]
async fn a_place_in_order_by_over_a_join_is_the_item_there() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE pl_a (id INT PRIMARY KEY)").await;
    ok(&db, &mut s, "CREATE TABLE pl_b (id INT PRIMARY KEY, aid INT)").await;
    ok(&db, &mut s, "INSERT INTO pl_a VALUES (1), (2), (3)").await;
    ok(&db, &mut s, "INSERT INTO pl_b VALUES (30, 1), (20, 2), (10, 3)").await;
    let by_place = vec![
        r(&[Some("3"), Some("10")]),
        r(&[Some("2"), Some("20")]),
        r(&[Some("1"), Some("30")]),
    ];
    for sql in [
        "SELECT a.id AS x, b.id AS x FROM pl_a a JOIN pl_b b ON b.aid = a.id ORDER BY 2",
        "SELECT a.id, b.id FROM pl_a a JOIN pl_b b ON b.aid = a.id ORDER BY 2",
        "SELECT a.id, b.id AS id FROM pl_a a JOIN pl_b b ON b.aid = a.id ORDER BY 2",
    ] {
        assert_eq!(one(&db, &mut s, sql).await, by_place, "{sql}");
    }
}

/// A `timestamp` a join groups by is a timestamp without a zone in a set
/// operation too.
#[tokio::test]
async fn a_grouped_timestamp_of_a_join_has_no_zone_in_a_union() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE gz_a (id INT PRIMARY KEY, ts TIMESTAMP)").await;
    ok(&db, &mut s, "CREATE TABLE gz_b (id INT PRIMARY KEY, aid INT)").await;
    ok(&db, &mut s, "INSERT INTO gz_a VALUES (1, '2026-03-04 05:06:07')").await;
    ok(&db, &mut s, "INSERT INTO gz_b VALUES (1, 1), (2, 1)").await;
    let sql = "SELECT date_trunc('hour', a.ts), count(*) FROM gz_a a JOIN gz_b b ON b.aid = a.id \
               GROUP BY date_trunc('hour', a.ts) \
               UNION ALL SELECT ts, 9 FROM gz_a ORDER BY 2";
    assert_eq!(
        one(&db, &mut s, sql).await,
        vec![r(&[Some("2026-03-04 05:00:00"), Some("2")]), r(&[Some("2026-03-04 05:06:07"), Some("9")])],
        "{sql}"
    );
}

/// A quoted literal is read as the other side's type, whichever side of the
/// comparison it stands on.
#[tokio::test]
async fn a_quoted_literal_on_the_left_takes_the_others_type() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE ql_t (id INT PRIMARY KEY, d DATE, n INT, s TEXT)").await;
    ok(&db, &mut s, "INSERT INTO ql_t VALUES (1, '2026-02-01', 10, 'a')").await;
    let sql = "SELECT CASE WHEN '2026-02-01' = d THEN 'y' ELSE 'n' END, \
               CASE WHEN d = '2026-02-01' THEN 'y' ELSE 'n' END, \
               CASE WHEN '9' < n THEN 'y' ELSE 'n' END, \
               CASE WHEN 'a' = s THEN 'y' ELSE 'n' END, \
               CASE WHEN 'b' = s THEN 'y' ELSE 'n' END FROM ql_t";
    assert_eq!(one(&db, &mut s, sql).await, vec![r(&[Some("y"), Some("y"), Some("y"), Some("y"), Some("n")])], "{sql}");
}

/// Arithmetic with an `interval` column in a WHERE clause is an interval's.
#[tokio::test]
async fn an_interval_column_is_added_in_a_where() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE iv_t (id INT PRIMARY KEY, ts TIMESTAMP, iv INTERVAL)").await;
    ok(&db, &mut s, "INSERT INTO iv_t VALUES (1, '2026-01-01 00:00:00', '1 day'), (2, '2026-01-01 00:00:00', '3 days')").await;
    for (sql, want) in [
        ("SELECT id FROM iv_t WHERE ts + iv > TIMESTAMP '2026-01-03 00:00:00' ORDER BY id", vec!["2"]),
        ("SELECT id FROM iv_t WHERE ts + iv < TIMESTAMP '2026-01-03 00:00:00' ORDER BY id", vec!["1"]),
        ("SELECT id FROM iv_t WHERE now() - iv < now() ORDER BY id", vec!["1", "2"]),
        ("SELECT id FROM iv_t WHERE iv > interval '2 days' ORDER BY id", vec!["2"]),
    ] {
        let want: Rows = want.into_iter().map(|v| r(&[Some(v)])).collect();
        assert_eq!(one(&db, &mut s, sql).await, want, "{sql}");
    }
}

/// A date of the joined source in an assigned expression is a date.
#[tokio::test]
async fn an_update_from_computes_with_the_sources_date() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE ud_t (id INT PRIMARY KEY, d DATE)").await;
    ok(&db, &mut s, "CREATE TABLE ud_s (id INT PRIMARY KEY, d DATE)").await;
    ok(&db, &mut s, "INSERT INTO ud_t VALUES (1, NULL), (2, NULL)").await;
    ok(&db, &mut s, "INSERT INTO ud_s VALUES (1, '2026-01-31'), (2, '2026-02-10')").await;
    ok(&db, &mut s, "UPDATE ud_t t SET d = s.d + 1 FROM ud_s s WHERE s.id = t.id").await;
    assert_eq!(
        one(&db, &mut s, "SELECT id, d FROM ud_t ORDER BY id").await,
        vec![r(&[Some("1"), Some("2026-02-01")]), r(&[Some("2"), Some("2026-02-11")])]
    );
}

/// `'20240131'` for a timestamp is that day, stored and compared.
#[tokio::test]
async fn a_compact_date_is_a_timestamps_day() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE cd_t (id INT PRIMARY KEY, ts TIMESTAMP)").await;
    ok(&db, &mut s, "INSERT INTO cd_t VALUES (1, '20240131'), (2, '2024-02-01 10:00:00')").await;
    assert_eq!(one(&db, &mut s, "SELECT ts FROM cd_t WHERE id = 1").await, vec![r(&[Some("2024-01-31 00:00:00")])]);
    assert_eq!(one(&db, &mut s, "SELECT id FROM cd_t WHERE ts >= '20240201'").await, vec![r(&[Some("2")])]);
}

/// A value kept in a layout of its own is its text beside `||`, in `concat`
/// and `format` and in a document, read from a table or from the joined
/// source of an UPDATE whose own columns have the same names.
#[tokio::test]
async fn an_address_and_a_time_are_their_text_in_a_text_and_a_document() {
    let db = db().await;
    let mut s = session(&db);
    let columns = "ip INET, net CIDR, ti TIME, iv INTERVAL, r INT4RANGE";
    ok(&db, &mut s, &format!("CREATE TABLE lt_t (id INT PRIMARY KEY, t TEXT, f TEXT, u TEXT, j JSONB, {columns})")).await;
    ok(&db, &mut s, &format!("CREATE TABLE lt_s (id INT PRIMARY KEY, {columns})")).await;
    ok(&db, &mut s, "INSERT INTO lt_t (id) VALUES (1)").await;
    ok(&db, &mut s, "INSERT INTO lt_s VALUES (1, '10.0.0.1', '10.1.0.0/16', '10:00', '1 day 02:00', '[1,5)')").await;
    let items = |s: &str| {
        [
            format!("concat({s}ti, ' ', {s}ip, ' ', {s}net, ' ', {s}r)"),
            format!("format('%s|%s', {s}ti, {s}ip)"),
            format!("'x' || {s}ti || ' ' || {s}iv || ' ' || {s}r"),
            format!("jsonb_build_object('ip', {s}ip, 'net', {s}net, 'at', {s}ti)"),
        ]
    };
    let want = vec![r(&[
        Some("10:00:00 10.0.0.1 10.1.0.0/16 [1,5)"),
        Some("10:00:00|10.0.0.1"),
        Some("x10:00:00 1 day 02:00:00 [1,5)"),
        Some("{\"at\": \"10:00:00\", \"ip\": \"10.0.0.1\", \"net\": \"10.1.0.0/16\"}"),
    ])];
    assert_eq!(one(&db, &mut s, &format!("SELECT {} FROM lt_s", items("").join(", "))).await, want);
    let [t, f, u, j] = items("x.");
    ok(&db, &mut s, &format!("UPDATE lt_t SET t = {t}, f = {f}, u = {u}, j = {j} FROM lt_s x WHERE x.id = lt_t.id")).await;
    assert_eq!(one(&db, &mut s, "SELECT t, f, u, j FROM lt_t").await, want);
}

/// An array of the joined source keeps its elements' type.
#[tokio::test]
async fn an_update_from_computes_with_the_sources_array() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE ua_t (id INT PRIMARY KEY, n INT, m INT, f TEXT, a INT[], w TEXT[])").await;
    ok(&db, &mut s, "CREATE TABLE ua_s (id INT PRIMARY KEY, a INT[], w TEXT[])").await;
    ok(&db, &mut s, "INSERT INTO ua_t (id) VALUES (1), (2)").await;
    ok(&db, &mut s, "INSERT INTO ua_s VALUES (1, '{1,2}', '{x,y z}'), (2, NULL, NULL)").await;
    ok(
        &db,
        &mut s,
        "UPDATE ua_t SET n = array_length(x.a, 1), m = x.a[2], f = CASE WHEN 2 = ANY(x.a) THEN 'in' ELSE 'out' END, \
         a = x.a || 3, w = x.w || 'q'::text FROM ua_s x WHERE x.id = ua_t.id AND x.id = 1",
    )
    .await;
    assert_eq!(
        one(&db, &mut s, "SELECT n, m, f, a, w FROM ua_t WHERE id = 1").await,
        vec![r(&[Some("2"), Some("2"), Some("in"), Some("{1,2,3}"), Some("{x,\"y z\",q}")])]
    );
    ok(&db, &mut s, "UPDATE ua_t SET n = array_length(x.a, 1) FROM ua_s x WHERE x.id = ua_t.id AND x.id = 2").await;
    assert_eq!(one(&db, &mut s, "SELECT n FROM ua_t WHERE id = 2").await, vec![r(&[None])]);
    // A NULL array beside `||` gives the other side, and is NULL elsewhere.
    ok(&db, &mut s, "UPDATE ua_t SET a = '{9}', w = '{z}' WHERE id = 2").await;
    for (list, want) in [
        ("a = x.a || 3, w = x.w || 'q'::text", ["{3}", "{q}"]),
        ("a = 4 || x.a, w = ua_t.w || x.w", ["{4}", "{q}"]),
        ("a = COALESCE(x.a, '{7}'), w = CASE WHEN x.w IS NULL THEN '{n}' ELSE x.w END", ["{7}", "{n}"]),
    ] {
        ok(&db, &mut s, &format!("UPDATE ua_t SET {list} FROM ua_s x WHERE x.id = ua_t.id AND x.id = 2")).await;
        assert_eq!(one(&db, &mut s, "SELECT a, w FROM ua_t WHERE id = 2").await, vec![r(&[Some(want[0]), Some(want[1])])], "{list}");
    }
}

/// A `numeric` of the joined source is one when it is NULL, and when it is a
/// whole number: `trunc` of it, which the SQL Server front end writes for a
/// whole-number column, keeps every digit.
#[tokio::test]
async fn an_update_from_computes_with_the_sources_numeric() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE un_t (id INT PRIMARY KEY, d BIGINT, h NUMERIC(9,2))").await;
    ok(&db, &mut s, "CREATE TABLE un_s (id INT PRIMARY KEY, d NUMERIC(18,0), h NUMERIC(9,2))").await;
    ok(&db, &mut s, "INSERT INTO un_t VALUES (1, 1, 1), (2, 2, 2), (3, 3, 3)").await;
    ok(&db, &mut s, "INSERT INTO un_s VALUES (1, 9007199254740993, 1.5), (2, NULL, NULL), (3, -7, -1.5)").await;
    ok(&db, &mut s, "UPDATE un_t SET d = trunc(s.d), h = trunc(s.h) FROM un_s s WHERE s.id = un_t.id").await;
    let sql = "SELECT id, d, h FROM un_t ORDER BY id";
    assert_eq!(
        one(&db, &mut s, sql).await,
        vec![
            r(&[Some("1"), Some("9007199254740993"), Some("1.00")]),
            r(&[Some("2"), None, None]),
            r(&[Some("3"), Some("-7"), Some("-1.00")]),
        ]
    );
    ok(&db, &mut s, "UPDATE un_t SET h = s.d / 2 FROM un_s s WHERE s.id = un_t.id AND s.id = 3").await;
    assert_eq!(one(&db, &mut s, "SELECT h FROM un_t WHERE id = 3").await, vec![r(&[Some("-3.50")])]);
    // Of a derived source, whose types are not known, all NULL.
    ok(&db, &mut s, "UPDATE un_t SET d = trunc(q.d) FROM (SELECT id, d FROM un_s WHERE id = 2) q WHERE q.id = un_t.id").await;
    assert_eq!(one(&db, &mut s, "SELECT d FROM un_t WHERE id = 2").await, vec![r(&[None])]);
}

/// `ALTER SEQUENCE` in a block waited for its own block for ever, and a
/// sequence made in one had no reservation written, so that its first values
/// were handed out again after a restart. What the row says is what a restart
/// goes on from.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_sequence_is_made_and_altered_in_a_block() {
    use crate::core::rql::sequence_catalog;
    let db = db().await;
    let mut s = session(&db);
    let mut other = session(&db);
    let next = |n: i64| vec![vec![Some(n.to_string())]];
    let kept = async |name: &str| {
        let def = sequence_catalog::load(&db, Some(&[name.to_string()]), None).await.unwrap();
        (def[0].last_value, def[0].is_called)
    };
    let work = async {
        for sql in ["CREATE SEQUENCE a", "CREATE SEQUENCE b", "CREATE TABLE t (id SERIAL PRIMARY KEY, v INT)"] {
            ok(&db, &mut s, sql).await;
        }
        assert_eq!(rows(&db, &mut s, "SELECT nextval('a')").await.unwrap(), next(1));
        ok(&db, &mut s, "BEGIN").await;
        ok(&db, &mut s, "ALTER SEQUENCE a RESTART WITH 100").await;
        assert_eq!(rows(&db, &mut s, "SELECT nextval('a')").await.unwrap(), next(100));
        // Another session goes on meanwhile, with a sequence of its own too.
        assert_eq!(rows(&db, &mut other, "SELECT 1").await.unwrap(), next(1));
        assert_eq!(rows(&db, &mut other, "SELECT nextval('b')").await.unwrap(), next(1));
        ok(&db, &mut s, "ALTER SEQUENCE a INCREMENT BY 5").await;
        assert_eq!(rows(&db, &mut s, "SELECT nextval('a')").await.unwrap(), next(105));
        for n in 1..=60 {
            assert_eq!(rows(&db, &mut s, "SELECT nextval('a')").await.unwrap(), next(105 + 5 * n));
        }
        ok(&db, &mut s, "COMMIT").await;
        let (last, called) = kept("a").await;
        assert!(called && last >= 405, "{last} {called}");
        assert_eq!(rows(&db, &mut other, "SELECT nextval('a')").await.unwrap(), next(410));

        // Rolled back, as a whole and to a savepoint, it counts as before.
        ok(&db, &mut s, "BEGIN").await;
        ok(&db, &mut s, "ALTER SEQUENCE a RESTART WITH 7 INCREMENT BY 1").await;
        assert_eq!(rows(&db, &mut s, "SELECT nextval('a')").await.unwrap(), next(7));
        ok(&db, &mut s, "SAVEPOINT p").await;
        ok(&db, &mut s, "ALTER SEQUENCE a RESTART WITH 50").await;
        assert_eq!(rows(&db, &mut s, "SELECT nextval('a')").await.unwrap(), next(50));
        ok(&db, &mut s, "ROLLBACK TO SAVEPOINT p").await;
        assert_eq!(rows(&db, &mut s, "SELECT nextval('a')").await.unwrap(), next(8));
        ok(&db, &mut s, "DROP SEQUENCE a").await;
        ok(&db, &mut s, "ROLLBACK").await;
        assert_eq!(rows(&db, &mut s, "SELECT nextval('a')").await.unwrap(), next(415));

        // One made in a block has its reservation in its row.
        ok(&db, &mut s, "BEGIN").await;
        ok(&db, &mut s, "CREATE SEQUENCE c").await;
        ok(&db, &mut s, "COMMIT").await;
        assert_eq!(rows(&db, &mut s, "SELECT nextval('c')").await.unwrap(), next(1));
        let (last, called) = kept("c").await;
        assert!(called && last > 1, "{last} {called}");
        ok(&db, &mut s, "BEGIN").await;
        ok(&db, &mut s, "ALTER SEQUENCE c RENAME TO d").await;
        assert_eq!(rows(&db, &mut s, "SELECT nextval('d')").await.unwrap(), next(2));
        ok(&db, &mut s, "ROLLBACK").await;
        // (A new name is no new counter: PostgreSQL goes on, too.)
        assert_eq!(rows(&db, &mut s, "SELECT nextval('c')").await.unwrap(), next(3));
        assert!(rows(&db, &mut s, "SELECT nextval('d')").await.is_err());
        ok(&db, &mut s, "BEGIN").await;
        ok(&db, &mut s, "CREATE SEQUENCE e").await;
        ok(&db, &mut s, "ROLLBACK").await;
        ok(&db, &mut s, "CREATE SEQUENCE e START 9").await;
        assert_eq!(rows(&db, &mut s, "SELECT nextval('e')").await.unwrap(), next(9));
    };
    tokio::time::timeout(std::time::Duration::from_secs(60), work).await.expect("a statement did not answer");
}

/// Another session's `nextval` of a sequence that a block drops, alters or
/// renames waits for the block's end, as in PostgreSQL (the locks of the two
/// conflict), and then gives the next value: none is given a second time.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_sequence_changed_in_a_block_repeats_no_value() {
    let db = db().await;
    let mut s = session(&db);
    let mut other = session(&db);
    let next = |n: i64| vec![vec![Some(n.to_string())]];
    let work = async {
        ok(&db, &mut s, "CREATE SEQUENCE f").await;
        assert_eq!(rows(&db, &mut s, "SELECT nextval('f')").await.unwrap(), next(1));
        for (n, change) in [(2, "DROP SEQUENCE f"), (4, "ALTER SEQUENCE f OWNED BY NONE"), (6, "ALTER SEQUENCE f MAXVALUE 900")] {
            ok(&db, &mut s, "BEGIN").await;
            ok(&db, &mut s, change).await;
            let ending = std::sync::atomic::AtomicBool::new(false);
            tokio::join!(
                async {
                    assert_eq!(rows(&db, &mut other, "SELECT nextval('f')").await.unwrap(), next(n), "{change}");
                    assert!(ending.load(std::sync::atomic::Ordering::SeqCst), "{change}: did not wait");
                },
                async {
                    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
                    ending.store(true, std::sync::atomic::Ordering::SeqCst);
                    ok(&db, &mut s, "ROLLBACK").await;
                }
            );
            assert_eq!(rows(&db, &mut other, "SELECT nextval('f')").await.unwrap(), next(n + 1), "{change}");
        }
        ok(&db, &mut s, "BEGIN").await;
        ok(&db, &mut s, "ALTER SEQUENCE f RENAME TO g").await;
        assert_eq!(rows(&db, &mut s, "SELECT nextval('g')").await.unwrap(), next(8));
        assert_eq!(rows(&db, &mut s, "SELECT nextval('g')").await.unwrap(), next(9));
        ok(&db, &mut s, "COMMIT").await;
        assert!(rows(&db, &mut other, "SELECT nextval('f')").await.is_err());
        assert_eq!(rows(&db, &mut other, "SELECT nextval('g')").await.unwrap(), next(10));
        // There and back again, and dropped and made again.
        for sql in ["BEGIN", "ALTER SEQUENCE g RENAME TO h", "ALTER SEQUENCE h RENAME TO g", "COMMIT"] {
            ok(&db, &mut s, sql).await;
        }
        assert_eq!(rows(&db, &mut other, "SELECT nextval('g')").await.unwrap(), next(11));
        assert!(rows(&db, &mut other, "SELECT nextval('h')").await.is_err());
        for sql in ["CREATE SEQUENCE i", "BEGIN", "DROP SEQUENCE i", "CREATE SEQUENCE i START 70", "COMMIT"] {
            ok(&db, &mut s, sql).await;
        }
        assert_eq!(rows(&db, &mut other, "SELECT nextval('i')").await.unwrap(), next(70));
        // Another's ALTER waits for the block, and goes on from what is left.
        ok(&db, &mut s, "BEGIN").await;
        ok(&db, &mut s, "ALTER SEQUENCE g RESTART WITH 500").await;
        tokio::join!(ok(&db, &mut other, "ALTER SEQUENCE g OWNED BY NONE"), async {
            tokio::time::sleep(std::time::Duration::from_millis(300)).await;
            ok(&db, &mut s, "ROLLBACK").await;
        });
        assert_eq!(rows(&db, &mut s, "SELECT nextval('g')").await.unwrap(), next(12));
    };
    tokio::time::timeout(std::time::Duration::from_secs(60), work).await.expect("a statement did not answer");
}
