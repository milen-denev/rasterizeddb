//! A write the server runs as several statements (on a partitioned table, a
//! `MERGE`, one with a trigger, `REFRESH`) opens a transaction of its own.
//! Stopped by `statement_timeout`, it left that transaction on the session:
//! the `ROLLBACK` meant to end it read a catalogue, which the passed deadline
//! refused, and every later statement of a client that had opened no block
//! was answered 25P02.

use rasterizeddb_compat::TestServer;
use sqlx::{AssertSqlSafe, Connection, Executor, Row};

async fn run(conn: &mut sqlx::PgConnection, sql: &str) {
    conn.execute(AssertSqlSafe(sql)).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
}

async fn number(conn: &mut sqlx::PgConnection, sql: &str) -> i64 {
    sqlx::query(AssertSqlSafe(sql)).fetch_one(&mut *conn).await.unwrap_or_else(|e| panic!("{sql}: {e}")).get(0)
}

/// Runs `write` under one limit after another, doubled until it is let
/// through. However it is stopped, the client reads 57014, nothing of it is
/// kept, and the session answers its next statement. How many were stopped.
async fn stopped_at_every_limit(conn: &mut sqlx::PgConnection, write: &str, written: &str, before: i64) -> usize {
    let mut limit = 1u64;
    let mut stopped = 0;
    loop {
        run(conn, &format!("SET statement_timeout = {limit}")).await;
        // With a bind, as a driver sends it.
        let ran = sqlx::query(AssertSqlSafe(write)).execute(&mut *conn).await;
        // The first thing asked of the session afterwards.
        let after = sqlx::query("RESET statement_timeout").execute(&mut *conn).await;
        if let Err(e) = &after {
            panic!("after {write:?} under {limit} ms ({ran:?}) the session refused its next statement: {e}");
        }
        match ran {
            Ok(_) => return stopped,
            Err(e) => {
                let e = e.as_database_error().unwrap_or_else(|| panic!("{write}: {e}"));
                assert_eq!(e.code().as_deref(), Some("57014"), "{write} under {limit} ms: {e}");
                assert!(e.message().contains("statement timeout"), "{write} under {limit} ms: {e}");
                assert_eq!(number(conn, written).await, before, "{write} under {limit} ms left some of its rows");
                stopped += 1;
            }
        }
        limit = (limit + 1).max(limit * 5 / 4);
        assert!(limit < 120_000, "{write} never finished");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_stopped_by_its_timeout_leaves_the_session_usable() {
    let server = TestServer::start().await.expect("server should start");
    let mut admin = sqlx::PgConnection::connect(&server.url()).await.expect("connect");
    for sql in [
        "CREATE TABLE src (k int, g int, v bigint) PARTITION BY RANGE (k)",
        "CREATE TABLE src1 PARTITION OF src FOR VALUES FROM (0) TO (50)",
        "CREATE TABLE src2 PARTITION OF src FOR VALUES FROM (50) TO (100)",
        "CREATE TABLE dst (k int, g int, s bigint, PRIMARY KEY (k, g)) PARTITION BY RANGE (k)",
        "CREATE TABLE dst1 PARTITION OF dst FOR VALUES FROM (0) TO (50)",
        "CREATE TABLE dst2 PARTITION OF dst FOR VALUES FROM (50) TO (100)",
        "INSERT INTO src SELECT i % 100, i, i FROM generate_series(1, 6000) AS i",
        "CREATE TABLE plain (id int PRIMARY KEY, s bigint)",
        "CREATE TABLE noted (id int PRIMARY KEY, s bigint)",
        "CREATE FUNCTION note() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.s := NEW.s + 1; RETURN NEW; END $$",
        "CREATE TRIGGER t_note BEFORE INSERT ON noted FOR EACH ROW EXECUTE FUNCTION note()",
        // The type catalogue is one of those the ROLLBACK read.
        "CREATE TYPE mood AS ENUM ('sad', 'ok')",
        "CREATE ROLE worker LOGIN PASSWORD 'pw'",
        "GRANT SELECT, INSERT, UPDATE, DELETE ON src, dst, plain, noted TO worker",
    ] {
        run(&mut admin, sql).await;
    }
    let mut conn = sqlx::PgConnection::connect(&server.url_as("worker", Some("pw"))).await.expect("connect as worker");
    let mut stopped = 0;
    stopped += stopped_at_every_limit(
        &mut conn,
        "INSERT INTO dst SELECT k, g, sum(v) FROM src GROUP BY k, g ON CONFLICT (k, g) DO UPDATE SET s = excluded.s",
        "SELECT count(*) FROM dst",
        0,
    )
    .await;
    assert_eq!(number(&mut conn, "SELECT count(*) FROM dst").await, 6000);
    stopped += stopped_at_every_limit(&mut conn, "UPDATE dst SET s = -1", "SELECT count(*) FROM dst WHERE s = -1", 0).await;
    stopped += stopped_at_every_limit(
        &mut conn,
        "MERGE INTO plain p USING (SELECT g, v FROM src WHERE g <= 1500) q ON p.id = q.g \
         WHEN MATCHED THEN UPDATE SET s = q.v WHEN NOT MATCHED THEN INSERT (id, s) VALUES (q.g, q.v)",
        "SELECT count(*) FROM plain",
        0,
    )
    .await;
    stopped += stopped_at_every_limit(
        &mut conn,
        "INSERT INTO noted SELECT g, v FROM src WHERE g <= 1500",
        "SELECT count(*) FROM noted",
        0,
    )
    .await;
    assert!(stopped >= 8, "only {stopped} writes were stopped: the limits did not reach into them");

    // The client's own block is the client's: failed, and there until it ends it.
    run(&mut conn, "BEGIN").await;
    run(&mut conn, "SET LOCAL statement_timeout = 1").await;
    let ran = conn.execute("UPDATE dst SET s = -2").await;
    assert_eq!(ran.expect_err("one millisecond is not enough").as_database_error().and_then(|e| e.code()).as_deref(), Some("57014"));
    let next = conn.execute("SELECT 1").await.expect_err("the block has failed");
    assert_eq!(next.as_database_error().and_then(|e| e.code()).as_deref(), Some("25P02"));
    run(&mut conn, "ROLLBACK").await;
    assert_eq!(number(&mut conn, "SELECT count(*) FROM dst WHERE s = -2").await, 0);
}
