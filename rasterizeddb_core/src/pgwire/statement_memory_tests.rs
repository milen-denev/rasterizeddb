//! E2: a statement past its `statement_memory` budget ends with 53200
//! instead of growing until the memory guard or the kernel ends it.

use super::correlated_subquery_tests::pg_rows;
use super::owner_tests::{ok, send, session};
use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_statement_past_its_memory_budget_fails_with_53200() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    // Room for the 8 MB answers below: the harness reads a reply only after
    // the statement returns, so a reply past the pipe would never finish.
    let (server, client) = tokio::io::duplex(64 << 20);
    (s.server, s.client) = (server, client);
    ok(&db, &mut s, "CREATE TABLE wide (id BIGINT, pad TEXT)").await;
    // 40,000 rows of ~200 bytes: about 8 MB held by a full scan.
    let pad = "x".repeat(200);
    for chunk in 0..40 {
        let values: Vec<String> = (0..1000).map(|i| format!("({}, '{pad}')", chunk * 1000 + i)).collect();
        ok(&db, &mut s, &format!("INSERT INTO wide (id, pad) VALUES {}", values.join(", "))).await;
    }

    assert_eq!(pg_rows(&db, &mut s, "SHOW statement_memory").await, vec![vec![Some("0".to_string())]]);
    ok(&db, &mut s, "SET statement_memory = '1MB'").await;
    assert_eq!(pg_rows(&db, &mut s, "SHOW statement_memory").await, vec![vec![Some("1MB".to_string())]]);

    let err = send(&db, &mut s, "SELECT id, pad FROM wide").await.expect_err("an 8 MB scan under a 1 MB budget answered");
    assert!(err.contains("53200") && err.contains("statement_memory"), "{err}");
    // Grouped: every row its own group.
    let err = send(&db, &mut s, "SELECT pad || id::text, count(*) FROM wide GROUP BY 1")
        .await
        .expect_err("40,000 groups under a 1 MB budget answered");
    assert!(err.contains("53200"), "{err}");
    // Small statements still run under it.
    assert_eq!(pg_rows(&db, &mut s, "SELECT count(*) FROM wide").await, vec![vec![Some("40000".to_string())]]);
    assert_eq!(pg_rows(&db, &mut s, "SELECT id FROM wide WHERE id = 7").await.len(), 1);

    // A bare number is kilobytes, as PostgreSQL's work_mem.
    ok(&db, &mut s, "SET statement_memory = 65536").await;
    assert_eq!(pg_rows(&db, &mut s, "SHOW statement_memory").await, vec![vec![Some("64MB".to_string())]]);
    assert_eq!(pg_rows(&db, &mut s, "SELECT id, pad FROM wide").await.len(), 40_000);
    ok(&db, &mut s, "RESET statement_memory").await;
    assert_eq!(pg_rows(&db, &mut s, "SELECT id, pad FROM wide").await.len(), 40_000);
    assert!(send(&db, &mut s, "SET statement_memory = 'lots'").await.is_err());
}

/// The budget as a role's default and as a connection option, the way
/// `statement_timeout` is: `ALTER ROLE … SET statement_memory`, then a
/// session of that role starts under it; `RESET ALL` returns to it.
#[test]
fn statement_memory_is_a_role_and_startup_setting() {
    assert!(ROLE_SETTINGS.contains(&"statement_memory"));
    assert!(role_setting_valid("statement_memory", "256MB"));
    assert!(role_setting_valid("statement_memory", "0"));
    assert!(!role_setting_valid("statement_memory", "lots"));
    let mut parameters = HashMap::new();
    parameters.insert("options".to_string(), "-c statement_memory=256MB".to_string());
    assert_eq!(startup_statement_memory(&parameters), Some(256 << 20));
    let mut parameters = HashMap::new();
    parameters.insert("statement_memory".to_string(), "1024".to_string());
    assert_eq!(startup_statement_memory(&parameters), Some(1 << 20));
    assert_eq!(format_memory_setting(256 << 20), "256MB");
    assert_eq!(format_memory_setting(3 << 30), "3GB");
    assert_eq!(format_memory_setting(1536), "1536B");
}
