//! A PostgreSQL-protocol session's learned point read by a unique key is
//! answered by the express lane (`core::rql::express`) in the executor's
//! place. The lane is only ever allowed to be faster, never different:
//! every read here runs prepared (the lane's) and as plain text with the
//! value written in, and the rows must match exactly; and the engine's
//! count of lane answers says the lane was what answered.

use rasterizeddb_compat::TestServer;
use rasterizeddb_core::core::rql::express::{left_report, set_enabled};
use rasterizeddb_core::pgwire::PGWIRE_EXPRESS;
use sqlx::{AssertSqlSafe, Connection, Executor, PgConnection, Row};
use std::sync::atomic::Ordering;

fn lane() -> u64 {
    PGWIRE_EXPRESS.load(Ordering::Relaxed)
}

fn render(row: &sqlx::postgres::PgRow) -> String {
    (0..row.len())
        .map(|i| {
            if let Ok(v) = row.try_get::<Option<i64>, _>(i) {
                return format!("{v:?}");
            }
            if let Ok(v) = row.try_get::<Option<i32>, _>(i) {
                return format!("{v:?}");
            }
            if let Ok(v) = row.try_get::<Option<f64>, _>(i) {
                return format!("{v:?}");
            }
            if let Ok(v) = row.try_get::<Option<sqlx::types::Decimal>, _>(i) {
                return format!("{v:?}");
            }
            if let Ok(v) = row.try_get::<Option<String>, _>(i) {
                return format!("{v:?}");
            }
            "?".to_string()
        })
        .collect::<Vec<_>>()
        .join("|")
}

async fn prepared(conn: &mut PgConnection, sql: &str, k: i64) -> Vec<String> {
    let rows = sqlx::query(AssertSqlSafe(sql.to_string()))
        .bind(k)
        .fetch_all(&mut *conn)
        .await
        .unwrap_or_else(|e| panic!("{sql} {k}: {e}"));
    rows.iter().map(render).collect()
}

async fn text(conn: &mut PgConnection, sql: &str, k: i64) -> Vec<String> {
    let text = sql.replace("$1", &k.to_string());
    let rows = sqlx::query(AssertSqlSafe(text.clone()))
        .persistent(false)
        .fetch_all(&mut *conn)
        .await
        .unwrap_or_else(|e| panic!("{text}: {e}"));
    rows.iter().map(render).collect()
}

#[tokio::test]
async fn a_learned_point_read_is_the_lanes_and_reads_as_the_text_does() {
    // The oracle is the plain text path.
    rasterizeddb_core::pgwire::set_text_shapes(false);
    set_enabled(true);
    let server = TestServer::start().await.expect("server should start");
    let mut conn = PgConnection::connect(&server.url()).await.expect("connect");
    conn.execute(
        "CREATE TABLE items (k BIGINT PRIMARY KEY, s TEXT NOT NULL, f DOUBLE PRECISION NOT NULL, \
         price NUMERIC(10, 2) NOT NULL, n INT)",
    )
    .await
    .unwrap();
    let mut values = Vec::new();
    for k in 0..400i64 {
        let n = if k % 7 == 0 { "NULL".to_string() } else { (k % 13).to_string() };
        values.push(format!("({k}, 'name{}', {}.5, {}.{:02}, {n})", k % 50, k % 9, k % 30, k % 100));
    }
    conn.execute(AssertSqlSafe(format!("INSERT INTO items (k, s, f, price, n) VALUES {}", values.join(", "))))
        .await
        .unwrap();

    for sql in [
        "SELECT k, s, f, n FROM items WHERE k = $1",
        "SELECT price, n, s FROM items WHERE k = $1",
        "SELECT * FROM items WHERE k = $1",
    ] {
        let before = lane();
        for k in [5i64, 17, 0, 399, 400, 77, 140, 7, 14, 263, 9000, 1] {
            assert_eq!(prepared(&mut conn, sql, k).await, text(&mut conn, sql, k).await, "{sql} with {k}");
        }
        assert!(lane() > before, "{sql}: the lane answered none ({})", left_report());
    }

    // A write is seen by the next read; a row that is gone is gone.
    let sql = "SELECT k, s, n FROM items WHERE k = $1";
    for k in [3i64, 11, 19, 27, 35, 43] {
        prepared(&mut conn, sql, k).await;
    }
    let before = lane();
    for k in 100..140i64 {
        conn.execute(AssertSqlSafe(format!("UPDATE items SET s = 'moved{k}', n = {k} WHERE k = {k}"))).await.unwrap();
        assert_eq!(prepared(&mut conn, sql, k).await, vec![format!("Some({k})|Some(\"moved{k}\")|Some({k})")]);
        conn.execute(AssertSqlSafe(format!("DELETE FROM items WHERE k = {}", k + 100))).await.unwrap();
        assert!(prepared(&mut conn, sql, k + 100).await.is_empty());
        assert_eq!(prepared(&mut conn, sql, k).await, text(&mut conn, sql, k).await);
    }
    assert!(lane() > before, "no read beside the writes took the lane ({})", left_report());

    // In a block the statement path answers: the block's own writes are
    // its to see, and the lane reads as a statement of its own.
    conn.execute("BEGIN").await.unwrap();
    conn.execute("UPDATE items SET s = 'mine' WHERE k = 5").await.unwrap();
    let before = lane();
    assert_eq!(prepared(&mut conn, sql, 5).await, vec!["Some(5)|Some(\"mine\")|Some(5)".to_string()]);
    assert_eq!(lane(), before, "the lane answered inside a block");
    conn.execute("ROLLBACK").await.unwrap();
    assert_eq!(prepared(&mut conn, sql, 5).await, vec!["Some(5)|Some(\"name5\")|Some(5)".to_string()]);

    // A reshaped table: the parse is learned again, and the answers hold.
    conn.execute("ALTER TABLE items ADD COLUMN extra BIGINT").await.unwrap();
    conn.execute("UPDATE items SET extra = k * 2 WHERE k < 50").await.unwrap();
    let sql = "SELECT k, extra, s FROM items WHERE k = $1";
    let before = lane();
    for k in [1i64, 2, 3, 4, 6, 8, 60, 61, 9, 10] {
        assert_eq!(prepared(&mut conn, sql, k).await, text(&mut conn, sql, k).await, "{sql} with {k}");
    }
    assert!(lane() > before, "after ALTER the lane answered none ({})", left_report());

    // Off, the executor answers the same.
    set_enabled(false);
    let before = lane();
    for k in [1i64, 2, 60] {
        assert_eq!(prepared(&mut conn, sql, k).await, text(&mut conn, sql, k).await);
    }
    assert_eq!(lane(), before);
    set_enabled(true);
}
