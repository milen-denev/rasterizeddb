//! A database's storage quota end to end (docs/sharding-plan.md T7): the
//! limit a tenancy policy gives, held in the engine. One test function:
//! the policy is installed once per process.

use std::sync::atomic::{AtomicU64, Ordering};

use rasterizeddb_core::core::policy_hooks::{TenancyPolicy, TenantLimits, install_tenancy};
use rasterizeddb_embedded::{Builder, Client};

/// 0: no limit.
static LIMIT: AtomicU64 = AtomicU64::new(0);

struct Limited;

impl TenancyPolicy for Limited {
    fn limits(&self, _database: &str) -> TenantLimits {
        let max = LIMIT.load(Ordering::SeqCst);
        TenantLimits { max_bytes: (max > 0).then_some(max), ..Default::default() }
    }
}

/// `SHOW DATABASE QUOTA`'s used, limit, state and refusals.
async fn quota(c: &Client) -> (i64, Option<i64>, String, i64) {
    let rows = c.query("SHOW DATABASE QUOTA", &[]).await.unwrap();
    let r = rows.get(0).unwrap();
    (r.get(1).unwrap(), r.get(2).ok(), r.get(3).unwrap(), r.get(4).unwrap())
}

async fn refused(c: &Client, sql: &str) {
    match c.execute(sql, &[]).await {
        Ok(n) => panic!("{sql} was not refused ({n} rows)"),
        Err(e) => assert!(e.to_string().contains("storage limit"), "{sql}: {e}"),
    }
}

async fn runs(c: &Client, sql: &str) {
    c.execute(sql, &[]).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_full_database_takes_no_writes_and_gives_space_back() {
    install_tenancy(Box::new(Limited)).unwrap();
    let root = tempfile::tempdir().unwrap();
    let db = Builder::open(root.path()).worker_threads(2).allow_unauthenticated_loopback(true).start().await.unwrap();
    let c = db.connect().await.unwrap();

    runs(&c, "CREATE TABLE t (id BIGINT PRIMARY KEY, v TEXT)").await;
    runs(&c, "CREATE TABLE keep (id BIGINT PRIMARY KEY, v TEXT)").await;
    let filler = "x".repeat(1000);
    for i in 0..200 {
        runs(&c, &format!("INSERT INTO t (id, v) VALUES ({i}, '{filler}')")).await;
    }
    runs(&c, "INSERT INTO keep (id, v) VALUES (1, 'a')").await;
    let (used, limit, state, _) = quota(&c).await;
    assert!(used > 200_000, "{used}");
    assert_eq!((limit, state.as_str()), (None, "unlimited"));

    // Room left: nothing is refused.
    LIMIT.store(used as u64 + 1_000_000, Ordering::SeqCst);
    assert_eq!(quota(&c).await.2, "ok");
    runs(&c, "INSERT INTO keep (id, v) VALUES (2, 'b')").await;

    // Full.
    LIMIT.store(used as u64 / 2, Ordering::SeqCst);
    assert_eq!(quota(&c).await.2, "full");
    refused(&c, "INSERT INTO keep (id, v) VALUES (3, 'c')").await;
    refused(&c, "INSERT INTO keep (id, v) SELECT id + 1000, v FROM t").await;
    refused(&c, "UPDATE keep SET v = 'z' WHERE id = 1").await;
    refused(&c, "CREATE TABLE more (id BIGINT PRIMARY KEY)").await;
    refused(&c, "CREATE TABLE more AS SELECT id FROM t").await;
    refused(&c, "CREATE INDEX keep_v ON keep (v)").await;
    refused(&c, "ALTER TABLE keep ADD COLUMN w BIGINT").await;
    // Prepared, with values: the same.
    for id in 10i64..14 {
        let e = c.execute("INSERT INTO keep (id, v) VALUES ($1, $2)", &[id.into(), "p".into()]).await.unwrap_err();
        assert!(e.to_string().contains("storage limit"), "{e}");
    }
    let (_, _, _, refusals) = quota(&c).await;
    assert!(refusals >= 11, "{refusals}");
    // Reads go on, over a table expression and a join too.
    let rows = c.query("WITH k AS (SELECT id FROM t) SELECT COUNT(*) FROM k JOIN keep ON keep.id = k.id", &[]).await.unwrap();
    assert_eq!(rows.get(0).unwrap().get::<i64>(0).unwrap(), 2);
    let rows = c.query("SELECT v FROM keep WHERE id = 1", &[]).await.unwrap();
    assert_eq!(rows.get(0).unwrap().get::<String>(0).unwrap(), "a");

    // A raised limit holds at once, with no round of measuring between.
    LIMIT.store(used as u64 * 10, Ordering::SeqCst);
    runs(&c, "INSERT INTO keep (id, v) VALUES (4, 'd')").await;
    LIMIT.store(used as u64 / 2, Ordering::SeqCst);
    assert_eq!(quota(&c).await.2, "full");

    // What gives space back runs, and then writes do.
    runs(&c, "DELETE FROM t WHERE id < 100").await;
    runs(&c, "VACUUM t").await;
    runs(&c, "ALTER TABLE keep DROP COLUMN v").await;
    runs(&c, "DROP TABLE t").await;
    let (now, _, state, _) = quota(&c).await;
    assert!(state == "ok", "{now} of {}: {state}", used / 2);
    runs(&c, "INSERT INTO keep (id) VALUES (5)").await;

    // DELETE and then VACUUM are enough: the file keeps its length, and
    // what is free in it for new rows does not count.
    runs(&c, "CREATE TABLE logs (id BIGINT PRIMARY KEY, v TEXT)").await;
    let fill = "INSERT INTO logs (id, v) SELECT n, repeat('x', 1000) FROM generate_series(1, 1000) AS g(n)";
    runs(&c, fill).await;
    let (used, ..) = quota(&c).await;
    assert!(used > 1_000_000, "{used}");
    LIMIT.store(used as u64 / 2, Ordering::SeqCst);
    assert_eq!(quota(&c).await.2, "full");
    refused(&c, "INSERT INTO logs (id, v) VALUES (2000, 'a')").await;
    runs(&c, "DELETE FROM logs").await;
    runs(&c, "VACUUM logs").await;
    let (now, _, state, _) = quota(&c).await;
    assert_eq!(state, "ok", "{now} of {}", used / 2);
    runs(&c, "INSERT INTO logs (id, v) VALUES (2000, 'a')").await;
    // And the room is taken again by rows, not by the file's length.
    runs(&c, fill).await;
    assert_eq!(quota(&c).await.2, "full");
    refused(&c, "INSERT INTO logs (id, v) VALUES (2001, 'a')").await;
    drop(c);
    db.shutdown().await.unwrap();
}
