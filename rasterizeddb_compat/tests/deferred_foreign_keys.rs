//! `DEFERRABLE INITIALLY DEFERRED` foreign keys, and `SET CONSTRAINTS`, over
//! a real client. Every expectation is PostgreSQL's answer to the same
//! statements.
//!
//! One test function: `foreign_keys.deferral` is process-wide, and the
//! servers of one test binary share the process.

use rasterizeddb_compat::TestServer;
use sqlx::{AssertSqlSafe, Row};

async fn run(pool: &mut sqlx::PgConnection, sql: &str) -> Result<(), (String, String)> {
    sqlx::raw_sql(AssertSqlSafe(sql.to_string())).execute(&mut *pool).await.map(|_| ()).map_err(|e| {
        let code = e.as_database_error().and_then(|d| d.code()).map(|c| c.to_string()).unwrap_or_default();
        (code, e.to_string())
    })
}

async fn ok(pool: &mut sqlx::PgConnection, sql: &str) {
    if let Err((code, e)) = run(pool, sql).await {
        panic!("`{sql}` must succeed, failed {code}: {e}");
    }
}

async fn refused(pool: &mut sqlx::PgConnection, sql: &str, code: &str) -> String {
    match run(pool, sql).await {
        Ok(()) => panic!("`{sql}` was accepted; PostgreSQL refuses it with {code}"),
        Err((got, e)) => {
            assert_eq!(got, code, "`{sql}`: {e}");
            e
        }
    }
}

async fn count(pool: &mut sqlx::PgConnection, sql: &str) -> i64 {
    sqlx::raw_sql(AssertSqlSafe(sql.to_string()))
        .fetch_one(&mut *pool)
        .await
        .unwrap_or_else(|e| panic!("`{sql}` should succeed: {e}"))
        .try_get_unchecked::<i64, _>(0)
        .expect("a count")
}

async fn text(pool: &mut sqlx::PgConnection, sql: &str) -> String {
    sqlx::raw_sql(AssertSqlSafe(sql.to_string()))
        .fetch_one(&mut *pool)
        .await
        .unwrap_or_else(|e| panic!("`{sql}` should succeed: {e}"))
        .try_get_unchecked::<String, _>(0)
        .expect("text")
}

#[tokio::test(flavor = "multi_thread")]
async fn deferred_keys_are_checked_at_commit() {
    let server = TestServer::start().await.expect("server should start");
    let pooled = server.connect_sqlx().await.expect("should connect");
    // One connection: a block a failed batch leaves open (aborted, as in
    // PostgreSQL) is ended by the next statement on the same session.
    let mut conn = pooled.acquire().await.expect("a connection");
    let pool: &mut sqlx::PgConnection = &mut conn;

    ok(pool, "CREATE TABLE p2 (id int PRIMARY KEY)").await;
    ok(
        pool,
        "CREATE TABLE c2 (id int PRIMARY KEY, pid int, \
         CONSTRAINT c2_pid_fk FOREIGN KEY (pid) REFERENCES p2 (id) DEFERRABLE INITIALLY DEFERRED)",
    )
    .await;

    // Reported as declared.
    assert_eq!(
        text(pool, "SELECT condeferrable::text || condeferred::text FROM pg_constraint WHERE conname = 'c2_pid_fk'").await,
        "truetrue"
    );
    assert_eq!(
        text(
            pool,
            "SELECT is_deferrable || initially_deferred FROM information_schema.table_constraints \
             WHERE constraint_name = 'c2_pid_fk'"
        )
        .await,
        "YESYES"
    );
    assert!(
        text(pool, "SELECT pg_get_constraintdef(oid) FROM pg_constraint WHERE conname = 'c2_pid_fk'")
            .await
            .ends_with("DEFERRABLE INITIALLY DEFERRED")
    );

    // A child before its parent, inside a block: fine at COMMIT.
    ok(pool, "BEGIN; INSERT INTO c2 VALUES (1, 10); INSERT INTO p2 VALUES (10); COMMIT").await;
    assert_eq!(count(pool, "SELECT count(*) FROM c2").await, 1);

    // A child whose parent never comes: COMMIT fails, nothing stays.
    let e = refused(pool, "BEGIN; INSERT INTO c2 VALUES (2, 20); COMMIT", "23503").await;
    assert!(e.contains("c2_pid_fk"), "{e}");
    assert_eq!(count(pool, "SELECT count(*) FROM c2").await, 1);

    // Outside a block the statement is its own transaction: checked at once.
    refused(pool, "INSERT INTO c2 VALUES (3, 30)", "23503").await;

    // A parent deleted and put back (NO ACTION) holds at COMMIT.
    ok(pool, "BEGIN; DELETE FROM p2 WHERE id = 10; INSERT INTO p2 VALUES (10); COMMIT").await;
    // Deleted for good, it does not.
    refused(pool, "BEGIN; DELETE FROM p2 WHERE id = 10; COMMIT", "23503").await;
    assert_eq!(count(pool, "SELECT count(*) FROM p2").await, 1);
    // A child removed again before COMMIT leaves nothing to fail.
    ok(pool, "BEGIN; INSERT INTO c2 VALUES (4, 40); DELETE FROM c2 WHERE id = 4; COMMIT").await;

    // SET CONSTRAINTS ... IMMEDIATE checks what was put off, then and there.
    refused(pool, "BEGIN; INSERT INTO c2 VALUES (5, 50); SET CONSTRAINTS c2_pid_fk IMMEDIATE; COMMIT", "23503").await;
    ok(pool, "ROLLBACK").await;
    // ... and makes the key immediate for the rest of the block.
    refused(pool, "BEGIN; SET CONSTRAINTS ALL IMMEDIATE; INSERT INTO c2 VALUES (6, 60); COMMIT", "23503").await;
    ok(pool, "ROLLBACK").await;

    // DEFERRABLE INITIALLY IMMEDIATE: at once, unless deferred for the block.
    ok(pool, "CREATE TABLE c3 (id int PRIMARY KEY, pid int REFERENCES p2 (id) DEFERRABLE)").await;
    assert_eq!(
        text(pool, "SELECT condeferrable::text || condeferred::text FROM pg_constraint WHERE conrelid = 'c3'::regclass AND contype = 'f'").await,
        "truefalse"
    );
    refused(pool, "BEGIN; INSERT INTO c3 VALUES (1, 70); COMMIT", "23503").await;
    ok(pool, "ROLLBACK").await;
    ok(pool, "BEGIN; SET CONSTRAINTS ALL DEFERRED; INSERT INTO c3 VALUES (1, 70); INSERT INTO p2 VALUES (70); COMMIT").await;
    assert_eq!(count(pool, "SELECT count(*) FROM c3").await, 1);

    // NOT DEFERRABLE is never put off, SET CONSTRAINTS or not.
    ok(pool, "CREATE TABLE c4 (id int PRIMARY KEY, pid int REFERENCES p2 (id))").await;
    refused(pool, "BEGIN; SET CONSTRAINTS ALL DEFERRED; INSERT INTO c4 VALUES (1, 80); COMMIT", "23503").await;
    ok(pool, "ROLLBACK").await;

    // SET CONSTRAINTS names only deferrable keys: a key that is not is
    // 42809 (and fails the block), a name nothing holds 42704, in a block or not.
    refused(pool, "BEGIN; SET CONSTRAINTS c4_pid_fkey DEFERRED", "42809").await;
    ok(pool, "ROLLBACK").await;
    refused(pool, "SET CONSTRAINTS nosuch DEFERRED", "42704").await;
    ok(pool, "BEGIN; SET CONSTRAINTS c2_pid_fk IMMEDIATE; COMMIT").await;

    // The key a COMMIT finds missing is named, and a parent deleted from
    // under a deferred key is worded as the parent's violation.
    let e = refused(pool, "BEGIN; INSERT INTO c2 VALUES (8, 88); COMMIT", "23503").await;
    assert!(e.contains("c2_pid_fk"), "{e}");
    let e = refused(pool, "BEGIN; DELETE FROM p2 WHERE id = 10; COMMIT", "23503").await;
    assert!(e.contains("update or delete on table \"p2\""), "{e}");

    // The clause PostgreSQL refuses.
    let e = run(pool, "CREATE TABLE c5 (id int, pid int REFERENCES p2 (id) NOT DEFERRABLE INITIALLY DEFERRED)")
        .await
        .expect_err("NOT DEFERRABLE INITIALLY DEFERRED is refused");
    assert!(e.1.contains("must be DEFERRABLE"), "{e:?}");

    // The off switch: every key checked at once again.
    ok(pool, "SET CONFIG foreign_keys.deferral = off").await;
    let off = run(pool, "BEGIN; INSERT INTO c2 VALUES (7, 90); INSERT INTO p2 VALUES (90); COMMIT").await;
    let _ = run(pool, "ROLLBACK").await;
    ok(pool, "SET CONFIG foreign_keys.deferral = on").await;
    assert_eq!(off.expect_err("off checks at once").0, "23503");
}
