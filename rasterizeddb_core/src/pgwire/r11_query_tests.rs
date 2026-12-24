//! Upserts of many rows, correlated subqueries, collations given in a
//! statement, cursors and conditions, each with PostgreSQL 18's answer.
//! Driven as a client drives it.

use rclite::Arc;

use super::feature_round_tests::{db, ok, q};
use super::owner_tests::{Session, session};
use crate::core::database::Database;

/// The rows of `sql`, each as its cells with commas between.
async fn cells(db: &Arc<Database>, s: &mut Session, sql: &str) -> Vec<String> {
    ok(db, s, sql)
        .await
        .iter()
        .map(|r| r.iter().map(|c| c.clone().unwrap_or_else(|| "NULL".into())).collect::<Vec<_>>().join(","))
        .collect()
}

/// The code `sql` fails with.
async fn refused(db: &Arc<Database>, s: &mut Session, sql: &str) -> String {
    match q(db, s, sql).await {
        Err(e) => e.split('\0').find_map(|f| f.strip_prefix('C')).unwrap_or("").to_string(),
        Ok(rows) => panic!("{sql}: answered {rows:?}"),
    }
}

/// The conflicting rows of one `INSERT` are written many to an `UPDATE`: the
/// rows, the refusal of a row met twice and a `WHERE` are as row by row.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_upsert_of_many_rows_writes_them_together() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE hu (id INT PRIMARY KEY, v INT, n INT DEFAULT 7, w VARCHAR(5), m NUMERIC(6,2))").await;
    ok(&db, &mut s, "INSERT INTO hu SELECT g, g, 0, 'a', 0 FROM generate_series(1, 200) g").await;
    ok(
        &db,
        &mut s,
        "INSERT INTO hu (id, v, w, m) SELECT g, g * 10, 'w' || g, g / 7.0 FROM generate_series(101, 300) g \
         ON CONFLICT (id) DO UPDATE SET v = hu.v + excluded.v, w = excluded.w, n = excluded.n, \"m\" = excluded.m",
    )
    .await;
    assert_eq!(cells(&db, &mut s, "SELECT count(*), sum(v), sum(n), sum(m), min(w), max(w) FROM hu").await, ["300,421100,1400,5728.57,a,w300"]);
    assert_eq!(
        cells(&db, &mut s, "SELECT * FROM hu WHERE id IN (100, 101, 200, 201) ORDER BY id").await,
        ["100,100,0,a,0.00", "101,1111,7,w101,14.43", "200,2200,7,w200,28.57", "201,2010,7,w201,28.71"]
    );
    let odd = "INSERT INTO hu (id, v) SELECT g, 5 FROM generate_series(1, 302) g \
               ON CONFLICT (id) DO UPDATE SET v = excluded.v, w = coalesce(excluded.w, 'none') WHERE hu.v % 2 = 0";
    ok(&db, &mut s, odd).await;
    assert_eq!(cells(&db, &mut s, "SELECT count(*), sum(v), count(*) FILTER (WHERE w = 'none') FROM hu").await, ["302,86010,200"]);
    let first = "SELECT string_agg(v::text, ' ' ORDER BY id) FROM hu WHERE id < 5";
    // The second row for 3, which the statement has written or has declined.
    let twice = |last: &str| format!("INSERT INTO hu (id, v) VALUES (1, 1), (2, 2), (3, {last}) ON CONFLICT (id) DO UPDATE SET v = excluded.v");
    assert_eq!(refused(&db, &mut s, &twice("3), (4, 4), (3, 5")).await, "21000");
    assert_eq!(cells(&db, &mut s, first).await, ["1 5 3 5"]);
    ok(&db, &mut s, &format!("{} WHERE hu.v < excluded.v", twice("3), (4, 4), (3, 5"))).await;
    assert_eq!(cells(&db, &mut s, first).await, ["1 5 5 5"]);
    assert_eq!(refused(&db, &mut s, &format!("{} WHERE hu.v < excluded.v", twice("6), (4, 4), (3, 7"))).await, "21000");
    assert_eq!(cells(&db, &mut s, first).await, ["1 5 5 5"]);
}

/// The same where the key is of several columns, where a later row's key is
/// one an earlier row's update gave up, and where one row breaks a CHECK.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_upsert_of_many_rows_by_other_keys() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE ht (d TEXT, at TIMESTAMPTZ, n BIGINT, PRIMARY KEY (d, at))").await;
    let rows = |from: u32, to: u32| {
        format!("INSERT INTO ht SELECT 'd''' || g % 3, '2026-01-01 00:00:00+00'::timestamptz + g * interval '1 min', g FROM generate_series({from}, {to}) g")
    };
    ok(&db, &mut s, &rows(1, 90)).await;
    ok(&db, &mut s, &format!("{} ON CONFLICT (d, at) DO UPDATE SET n = ht.n + excluded.n", rows(31, 120))).await;
    assert_eq!(cells(&db, &mut s, "SELECT count(*), sum(n), max(n) FROM ht").await, ["120,10890,180"]);
    ok(&db, &mut s, "CREATE TABLE hk (id INT PRIMARY KEY, u INT UNIQUE, n INT CHECK (n < 100))").await;
    ok(&db, &mut s, "INSERT INTO hk VALUES (1, 1, 1), (2, 2, 2), (3, 3, 3)").await;
    ok(&db, &mut s, "INSERT INTO hk VALUES (1, 11, 1), (2, 1, 2), (4, 2, 4) ON CONFLICT (id) DO UPDATE SET u = excluded.u").await;
    let all = "SELECT * FROM hk ORDER BY id";
    assert_eq!(cells(&db, &mut s, all).await, ["1,11,1", "2,1,2", "3,3,3", "4,2,4"]);
    let broken = "INSERT INTO hk VALUES (1, 0, 5), (2, 0, 6), (3, 0, 700) ON CONFLICT (id) DO UPDATE SET n = excluded.n";
    assert_eq!(refused(&db, &mut s, broken).await, "23514");
    assert_eq!(cells(&db, &mut s, all).await, ["1,11,1", "2,1,2", "3,3,3", "4,2,4"]);
}
