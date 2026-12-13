//! Full-text search and the array-shape functions.
//!
//! `to_tsvector` normalises a document to its stemmed lexemes and `to_tsquery`
//! normalises a boolean query the same way, which is what makes a query for
//! "runs" find a document that said "running". Both are asserted on their
//! output text rather than only on a row count, because a stemmer that did
//! nothing would still match the words that need no stemming.

use rasterizeddb_compat::{TestServer, wide_types};
use sqlx::{AssertSqlSafe, Column, Row};

async fn seeded() -> (TestServer, sqlx::PgPool) {
    let server = TestServer::start().await.expect("server should start");
    let pool = server.connect_sqlx().await.expect("should connect");
    wide_types::apply(&pool).await.expect("the wide schema should apply");
    (server, pool)
}

/// Rows of two text columns. A `tsvector` is read as `::text`, as it must
/// be from PostgreSQL: since 1.2.7 `to_tsvector` answers a `tsvector`, which
/// sqlx resolves by asking the server (`pgwire::type_resolver`) and will not
/// decode as a `String`.
async fn rows(pool: &sqlx::PgPool, sql: &str) -> Vec<(String, String)> {
    sqlx::query(AssertSqlSafe(sql.to_string()))
        .fetch_all(pool)
        .await
        .unwrap_or_else(|e| {
            panic!("{}\n  failed: {}", sql, e.to_string().lines().next().unwrap_or(""))
        })
        .iter()
        .map(|r| {
            (
                r.get::<Option<String>, _>(0).unwrap_or_default(),
                r.get::<Option<String>, _>(1).unwrap_or_default(),
            )
        })
        .collect()
}

/// Rows of a text column and an `integer` one, as `array_length` and
/// `array_ndims` answer (`int4`, as in PostgreSQL), each shown as text.
async fn text_and_int_rows(pool: &sqlx::PgPool, sql: &str) -> Vec<(String, String)> {
    sqlx::query(AssertSqlSafe(sql.to_string()))
        .fetch_all(pool)
        .await
        .unwrap_or_else(|e| panic!("{}\n  failed: {}", sql, e.to_string().lines().next().unwrap_or("")))
        .iter()
        .map(|r| {
            (
                r.get::<Option<String>, _>(0).unwrap_or_default(),
                r.get::<Option<i32>, _>(1).map(|n| n.to_string()).unwrap_or_default(),
            )
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_document_becomes_its_stemmed_lexemes() {
    let (_s, pool) = seeded().await;

    let mut out = rows(
        &pool,
        "SELECT order_number, to_tsvector('english', order_notes)::text \
         FROM test_ecommerce_orders WHERE order_notes IS NOT NULL ORDER BY order_number",
    )
    .await;
    out.sort();

    assert_eq!(
        out,
        vec![
            // "urgent delivery please" — stemmed, and positions kept.
            ("ORD-0001".to_string(), "'deliveri':2 'pleas':3 'urgent':1".to_string()),
            // "fragile handle with care" — `with` is a stop word, so `care`
            // keeps position 4 rather than moving up to 3.
            ("ORD-0002".to_string(), "'care':4 'fragil':1 'handl':2".to_string()),
        ]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn the_simple_configuration_does_not_stem() {
    let (_s, pool) = seeded().await;
    let out = rows(
        &pool,
        "SELECT order_number, to_tsvector('simple', order_notes)::text \
         FROM test_ecommerce_orders WHERE order_number = 'ORD-0001'",
    )
    .await;
    assert_eq!(out[0].1, "'delivery':2 'please':3 'urgent':1");
}

#[tokio::test(flavor = "multi_thread")]
async fn array_length_counts_elements_and_is_null_for_none() {
    let (_s, pool) = seeded().await;
    let out = text_and_int_rows(
        &pool,
        "SELECT firmware_version, array_length(sensor_readings, 1) \
         FROM test_iot_telemetry ORDER BY firmware_version",
    )
    .await;
    assert_eq!(
        out,
        vec![("1.2.3".to_string(), "3".to_string()), ("1.2.4".to_string(), "2".to_string())]
    );
}

/// `array_ndims` counts the dimensions of the value, as PostgreSQL does: both
/// seeded matrices are two-dimensional literals (`{{1.0,2.0},{3.0,4.0}}` and
/// `{{5.0,6.0}}`), so both rows answer 2.
#[tokio::test(flavor = "multi_thread")]
async fn array_ndims_counts_the_value_dimensions() {
    let (_s, pool) = seeded().await;
    let out = text_and_int_rows(
        &pool,
        "SELECT firmware_version, array_ndims(calibration_matrix) \
         FROM test_iot_telemetry ORDER BY firmware_version",
    )
    .await;
    assert_eq!(out.len(), 2);
    assert_eq!(out[0].1, "2");
    assert_eq!(out[1].1, "2");
}

/// A `tsvector` result reaches sqlx: it does not know the type by OID and
/// asks the server with a query whose record array the engine answers
/// itself (`pgwire::type_resolver`). Before, that query failed ("Column
/// '(attname, atttypid)' not found") and with it the statement.
#[tokio::test(flavor = "multi_thread")]
async fn a_tsvector_result_reaches_sqlx() {
    let (_s, pool) = seeded().await;
    let rows = sqlx::query("SELECT to_tsvector('english', order_notes) FROM test_ecommerce_orders WHERE order_notes IS NOT NULL")
        .fetch_all(&pool)
        .await
        .expect("sqlx resolves the tsvector type");
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].column(0).type_info().to_string(), "tsvector");
}
