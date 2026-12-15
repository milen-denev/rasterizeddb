//! A paginator's count — `SELECT COUNT(*) FROM (SELECT * FROM t WHERE … ORDER
//! BY …) AS sub`, as SeaORM, Laravel and Rails send it — is the count of the
//! inner FROM and WHERE: nothing is materialised. It copied every row of the
//! filter (160 MB of text/jsonb for one production domain) and sorted it.
//!
//! One test: the statement log it reads is process-wide.

use rasterizeddb_compat::TestServer;
use sqlx::AssertSqlSafe;
use sqlx::{Executor, Row};

#[tokio::test(flavor = "multi_thread")]
async fn a_paginators_count_materialises_nothing() {
    let server = TestServer::start().await.expect("server should start");
    let pool = server.connect_sqlx().await.expect("should connect");
    pool.execute(sqlx::raw_sql(AssertSqlSafe(
        "CREATE TABLE req (id INT PRIMARY KEY, domain_id INT NOT NULL, created_at TIMESTAMP NOT NULL, body TEXT); \
         CREATE INDEX req_domain_created ON req (domain_id, created_at)",
    )))
    .await
    .unwrap();
    let values: Vec<String> = (1..=300)
        .map(|i| format!("({i}, {}, TIMESTAMP '2026-12-01 00:00:00' + INTERVAL '{i} minutes', 'body {i}')", i % 3))
        .collect();
    pool.execute(sqlx::raw_sql(AssertSqlSafe(format!("INSERT INTO req VALUES {}", values.join(", ")))))
        .await
        .unwrap();
    pool.execute(sqlx::raw_sql(AssertSqlSafe("RESET QUERY STATS"))).await.unwrap();

    // SeaORM's spelling, with its parameter bound.
    let count: i64 = sqlx::query_scalar(
        r#"SELECT COUNT(*) AS num_items FROM (SELECT "req"."id", "req"."body" FROM "req" WHERE "req"."domain_id" = $1 ORDER BY "req"."created_at" DESC) AS "sub_query""#,
    )
    .bind(1i32)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(count, 100);
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM (SELECT * FROM req WHERE domain_id = 2 AND id > 150 ORDER BY created_at) AS sub")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(count, 50);
    // A LIMIT shapes the rows: they are read and counted, and none is kept.
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM (SELECT * FROM req WHERE domain_id = 0 ORDER BY created_at LIMIT 7) AS sub")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(count, 7);

    let log = sqlx::query("SHOW QUERIES").fetch_all(&pool).await.unwrap();
    let materialised = |needle: &str| {
        log.iter()
            .find(|r| r.get::<String, _>("statement").contains(needle))
            .unwrap_or_else(|| panic!("{needle} is in the log"))
            .get::<i64, _>("materialised")
    };
    assert_eq!(materialised("num_items"), 0);
    assert_eq!(materialised("id > 150"), 0);
    assert_eq!(materialised("LIMIT 7"), 0);
}
