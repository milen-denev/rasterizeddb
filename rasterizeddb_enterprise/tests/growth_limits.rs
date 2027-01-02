//! How long a statement may become once its shorthands are written out, with
//! a tenancy policy installed. One test function: the policy is installed
//! once per process.

use rasterizeddb_core::core::policy_hooks::{TenancyPolicy, TenantLimits, install_tenancy};
use rasterizeddb_embedded::{Builder, Client};

struct Policy;

impl TenancyPolicy for Policy {
    fn limits(&self, _database: &str) -> TenantLimits {
        TenantLimits::default()
    }
}

async fn runs(c: &Client, sql: &str) {
    c.execute(sql, &[]).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
}

async fn refused(c: &Client, sql: &str) {
    match c.query(sql, &[]).await {
        Ok(_) => panic!("{sql} was not refused"),
        Err(e) => assert!(e.to_string().contains("too long once its shorthands"), "{sql}: {e}"),
    }
}

/// Functions and views that name the one before twice each: 256 of a body of
/// 20 000 bytes are refused, a few are not, and the session goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bodies_that_double_at_each_level_are_refused() {
    install_tenancy(Box::new(Policy)).unwrap();
    let root = tempfile::tempdir().unwrap();
    let db = Builder::open(root.path()).worker_threads(2).allow_unauthenticated_loopback(true).start().await.unwrap();
    let c = db.connect().await.unwrap();

    // Short while they are made, long after: what is made of them is read once.
    let long = "x".repeat(20_000);
    let f0 = |body: &str| format!("CREATE OR REPLACE FUNCTION f0() RETURNS text LANGUAGE sql AS $$ SELECT '{body}'::text $$");
    runs(&c, &f0("x")).await;
    for n in 1..=7 {
        let below = format!("f{0}() || f{0}()", n - 1);
        runs(&c, &format!("CREATE FUNCTION f{n}() RETURNS text LANGUAGE sql AS $$ SELECT {below} $$")).await;
    }
    runs(&c, &f0(&long)).await;
    let rows = c.query("SELECT length(f1())", &[]).await.unwrap();
    assert_eq!(rows.get(0).unwrap().get::<i32>(0).unwrap(), 40_000);
    refused(&c, "SELECT length(f7() || f7())").await;

    runs(&c, &format!("CREATE VIEW v0 AS SELECT '{long}'::text AS a")).await;
    runs(&c, "CREATE VIEW v1 AS SELECT a FROM v0 UNION ALL SELECT a FROM v0").await;
    let of = |view: &str, n: usize| vec![format!("SELECT a FROM {view}"); n].join(" UNION ALL ");
    runs(&c, &format!("CREATE VIEW v2 AS {}", of("v1", 16))).await;
    refused(&c, &format!("SELECT count(*) FROM ({}) x", of("v2", 8))).await;
    let rows = c.query("SELECT count(*) FROM v1", &[]).await.unwrap();
    assert_eq!(rows.get(0).unwrap().get::<i64>(0).unwrap(), 2);
    drop(c);
    db.shutdown().await.unwrap();
}
