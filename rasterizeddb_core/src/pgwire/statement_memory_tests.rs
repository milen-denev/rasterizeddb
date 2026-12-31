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

/// What a statement computes and holds is charged to it, wherever it holds
/// it: 30 MB of long text made from a hundred short rows is refused under a
/// budget of 4 MB, and the session goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn long_computed_values_are_charged_wherever_they_are_held() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    let (server, client) = tokio::io::duplex(64 << 20);
    (s.server, s.client) = (server, client);
    ok(&db, &mut s, "CREATE TABLE few (id BIGINT, pad TEXT)").await;
    ok(&db, &mut s, "CREATE TABLE into_here (id BIGINT, pad TEXT)").await;
    let values: Vec<String> = (0..100).map(|i| format!("({i}, 'x')")).collect();
    ok(&db, &mut s, &format!("INSERT INTO few (id, pad) VALUES {}", values.join(", "))).await;
    ok(&db, &mut s, "SET statement_memory = '4MB'").await;

    const WIDE: &str = "repeat(pad, 300000) || id::text";
    for sql in [
        format!("SELECT id, {WIDE} AS p FROM few"),
        format!("SELECT id, {WIDE} AS p FROM few ORDER BY p"),
        format!("SELECT DISTINCT {WIDE} AS p FROM few"),
        format!("SELECT {WIDE} AS p, count(*) FROM few GROUP BY 1"),
        format!("SELECT {WIDE} AS p FROM few UNION SELECT {WIDE} AS p FROM few"),
        format!("SELECT id, lag({WIDE}) OVER (ORDER BY id) AS p FROM few"),
        format!("SELECT q.p FROM few f JOIN (SELECT id, {WIDE} AS p FROM few) q ON q.id = f.id"),
        format!("WITH q AS (SELECT id, {WIDE} AS p FROM few) SELECT p FROM q"),
        // Each step is small; what they leave in the result is not.
        "WITH RECURSIVE r(n, p) AS (SELECT 1, repeat('x', 100000) UNION ALL \
         SELECT n + 1, repeat('x', 100000) FROM r WHERE n < 100) SELECT count(*) FROM r"
            .to_string(),
        format!("CREATE TABLE made AS SELECT id, {WIDE} AS p FROM few"),
        format!("INSERT INTO into_here (id, pad) SELECT id, {WIDE} FROM few"),
        format!("ALTER TABLE few ALTER COLUMN pad TYPE TEXT USING {WIDE}"),
    ] {
        let err = send(&db, &mut s, &sql).await.expect_err(&sql);
        assert!(err.contains("53200"), "{sql}: {err}");
    }
    // Nothing of the refused writes is there.
    assert_eq!(pg_rows(&db, &mut s, "SELECT count(*) FROM into_here").await, vec![vec![Some("0".to_string())]]);
    assert_eq!(pg_rows(&db, &mut s, "SELECT max(length(pad)) FROM few").await, vec![vec![Some("1".to_string())]]);
    assert!(send(&db, &mut s, "SELECT count(*) FROM made").await.is_err());
    // A top-N keeps its few rows only, however long the keys.
    let top = pg_rows(&db, &mut s, &format!("SELECT id FROM few ORDER BY {WIDE} DESC LIMIT 2")).await;
    assert_eq!(top, vec![vec![Some("99".to_string())], vec![Some("98".to_string())]]);

    // Without the budget they run.
    ok(&db, &mut s, "RESET statement_memory").await;
    ok(&db, &mut s, &format!("INSERT INTO into_here (id, pad) SELECT id, {WIDE} FROM few WHERE id < 10")).await;
    assert_eq!(pg_rows(&db, &mut s, "SELECT count(*) FROM into_here").await, vec![vec![Some("10".to_string())]]);
}

/// An answer kept for a portal or a front end is charged as it comes: past
/// the budget it is let go of, and who keeps it is told why.
#[tokio::test]
async fn kept_answers_are_charged_as_they_come() {
    use crate::core::cancel::{STATEMENT_CANCEL, StatementCancel};
    let budget = || StdArc::new(StatementCancel::new(None).with_memory_budget(4 << 20));
    let part = vec![0u8; 1 << 20];

    let signal = budget();
    let (mut near, _far) = tokio::io::duplex(64);
    STATEMENT_CANCEL
        .scope(signal.clone(), async {
            let mut capture = CaptureWrites { inner: &mut near, out: Vec::new(), room: Default::default(), full: None };
            for _ in 0..3 {
                capture.write_all(&part).await.unwrap();
            }
            assert!(capture.full.is_none() && capture.out.len() == 3 << 20);
            assert!(signal.holding() >= 2 << 20, "{}", signal.holding());
            for _ in 0..3 {
                capture.write_all(&part).await.unwrap();
            }
            assert!(capture.out.is_empty());
            let why = capture.full.take().expect("6 MB under a budget of 4 were kept");
            assert_eq!(sqlstate_for(&why), "53200", "{why}");
        })
        .await;
    assert_eq!(signal.holding(), 0, "given back with the answer");

    #[cfg(any(feature = "mysql_wire", feature = "mssql_wire", feature = "sharding"))]
    STATEMENT_CANCEL.sync_scope(budget(), || {
        let mut kept = proxied::KeptRows::default();
        let refused = (0..8).find_map(|_| kept.keep(1 << 20, 3).err()).expect("8 MB under a budget of 4 were kept");
        assert_eq!(refused.code, "53200");
    });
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
