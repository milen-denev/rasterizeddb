//! A learned statement keeps a key lookup only when its `WHERE` pins the key
//! by equality (`Table::pins_key_by_equality`).

use rasterizeddb_compat::TestServer;
use rasterizeddb_core::pgwire::set_text_shapes;
use sqlx::{AssertSqlSafe, Connection, Executor, PgConnection, Row};

fn render(row: &sqlx::postgres::PgRow) -> String {
    (0..row.len())
        .map(|i| {
            if let Ok(v) = row.try_get::<Option<i64>, _>(i) {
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

/// The statement's rows as a simple query, or its error.
async fn simple(conn: &mut PgConnection, sql: &str) -> Result<Vec<String>, String> {
    sqlx::raw_sql(AssertSqlSafe(sql.to_string()))
        .fetch_all(&mut *conn)
        .await
        .map(|rows| rows.iter().map(render).collect())
        .map_err(|e| e.to_string())
}

async fn run(conn: &mut PgConnection, sql: &str) {
    conn.execute(AssertSqlSafe(sql.to_string())).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
}

/// A statement that names a whole unique key but not by equality (`id > $1`,
/// `id >= $1`) is never answered by looking that key up, whatever its first
/// executions found.
///
/// It was, when the executions that verified its learned parse matched no
/// row: the key lookup and the clause then named the same candidates (none),
/// which was taken to mean the clause pins the key. A worker polling an empty
/// queue with `WHERE id > 0` was answered "no rows" for good, on that
/// connection, however many rows were inserted after.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_range_over_a_key_is_never_learned_as_a_lookup() {
    set_text_shapes(true);
    let server = TestServer::start().await.expect("server should start");
    let mut conn = PgConnection::connect(&server.url()).await.expect("connect");
    let mut writer = PgConnection::connect(&server.url()).await.expect("connect");

    // An empty queue polled with one value, then rows arrive.
    run(&mut conn, "CREATE TABLE queue (id BIGINT PRIMARY KEY, payload TEXT NOT NULL)").await;
    let poll = "SELECT id, payload FROM queue WHERE id > 0 ORDER BY id LIMIT 10";
    for _ in 0..4 {
        assert_eq!(simple(&mut conn, poll).await.unwrap(), Vec::<String>::new());
    }
    run(&mut writer, "INSERT INTO queue VALUES (1, 'first'), (2, 'second')").await;
    for _ in 0..3 {
        assert_eq!(simple(&mut conn, poll).await.unwrap(), ["Some(1)|Some(\"first\")", "Some(2)|Some(\"second\")"]);
    }

    // Polled with values that match nothing, then with one that does; with
    // and without an order and a limit.
    for tail in ["", " ORDER BY id", " ORDER BY id LIMIT 5", " LIMIT 5"] {
        for id in [50, 60, 70] {
            assert_eq!(simple(&mut conn, &format!("SELECT id FROM queue WHERE id > {id}{tail}")).await.unwrap(), Vec::<String>::new());
        }
        assert_eq!(simple(&mut conn, &format!("SELECT id FROM queue WHERE id > 1{tail}")).await.unwrap(), ["Some(2)"], "{tail}");
    }

    // `>=` asked at the highest key names the one row a lookup of it names,
    // each time the two were compared.
    run(&mut conn, "CREATE TABLE feed (id BIGINT PRIMARY KEY, v BIGINT NOT NULL)").await;
    run(&mut conn, "INSERT INTO feed VALUES (1, 10), (2, 20), (3, 30)").await;
    assert_eq!(simple(&mut conn, "SELECT id FROM feed WHERE id >= 3 ORDER BY id").await.unwrap(), ["Some(3)"]);
    run(&mut writer, "INSERT INTO feed VALUES (4, 40)").await;
    assert_eq!(simple(&mut conn, "SELECT id FROM feed WHERE id >= 4 ORDER BY id").await.unwrap(), ["Some(4)"]);
    run(&mut writer, "INSERT INTO feed VALUES (5, 50), (6, 60), (7, 70)").await;
    for _ in 0..3 {
        assert_eq!(simple(&mut conn, "SELECT id FROM feed WHERE id >= 5 ORDER BY id").await.unwrap(), ["Some(5)", "Some(6)", "Some(7)"]);
        assert_eq!(simple(&mut conn, "SELECT id FROM feed WHERE id <= 2 ORDER BY id").await.unwrap(), ["Some(1)", "Some(2)"]);
    }

    // A composite key: the first column by equality, the second by a range.
    run(&mut conn, "CREATE TABLE inbox (owner TEXT NOT NULL, seq BIGINT NOT NULL, body TEXT, PRIMARY KEY (owner, seq))").await;
    run(&mut conn, "INSERT INTO inbox VALUES ('ann', 1, 'a1'), ('ann', 2, 'a2'), ('bob', 1, 'b1')").await;
    for owner in ["zed", "yan", "xia"] {
        let sql = format!("SELECT seq FROM inbox WHERE owner = '{owner}' AND seq > 5 ORDER BY seq LIMIT 5");
        assert_eq!(simple(&mut conn, &sql).await.unwrap(), Vec::<String>::new());
    }
    for _ in 0..3 {
        let sql = "SELECT seq FROM inbox WHERE owner = 'ann' AND seq > 0 ORDER BY seq LIMIT 5";
        assert_eq!(simple(&mut conn, sql).await.unwrap(), ["Some(1)", "Some(2)"]);
    }

    // The same polls as a prepared statement with its value bound.
    run(&mut conn, "CREATE TABLE tasks (id BIGINT PRIMARY KEY, state TEXT NOT NULL)").await;
    let prepared = "SELECT id FROM tasks WHERE id > $1 ORDER BY id";
    for last in [0i64, 0, 7, 9] {
        let got: Vec<i64> = sqlx::query_scalar(prepared).bind(last).fetch_all(&mut conn).await.expect("poll");
        assert!(got.is_empty());
    }
    run(&mut writer, "INSERT INTO tasks VALUES (1, 'new'), (2, 'new')").await;
    for last in [0i64, 1, 0] {
        let got: Vec<i64> = sqlx::query_scalar(prepared).bind(last).fetch_all(&mut conn).await.expect("poll");
        assert_eq!(got, ((last + 1)..=2).collect::<Vec<_>>(), "after {last}");
    }

    // And a key lookup is still learned as one: equality on every column.
    for id in [1i64, 2, 1, 2, 3] {
        let got: Vec<i64> = sqlx::query_scalar("SELECT id FROM tasks WHERE id = $1").bind(id).fetch_all(&mut conn).await.expect("point");
        assert_eq!(got, if id <= 2 { vec![id] } else { vec![] });
    }
}
