//! `DROP DATABASE` of a database nobody is connected to answers at once. It
//! waits for the dropped database's files to close before removing them, and
//! it held the database's log open itself through that wait, so every DROP
//! ran the wait to its end: five seconds.

use rasterizeddb_compat::TestServer;
use tokio_postgres::NoTls;

#[tokio::test(flavor = "multi_thread")]
async fn a_drop_of_an_idle_database_does_not_wait() {
    let root = std::env::temp_dir().join(format!("drop_database_prompt_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).expect("root");
    let server = TestServer::start_file_backed(&root.to_string_lossy()).await.expect("server");
    let (admin, conn) = tokio_postgres::connect(&server.url(), NoTls).await.expect("connect");
    tokio::spawn(conn);
    admin.simple_query("CREATE DATABASE dropme").await.expect("create");
    {
        let url = server.url_for("dropme", "rasterized", None);
        let (c, conn) = tokio_postgres::connect(&url, NoTls).await.expect("connect to the new database");
        let task = tokio::spawn(conn);
        c.simple_query("CREATE TABLE t (id INT PRIMARY KEY, v TEXT)").await.expect("table");
        c.simple_query("INSERT INTO t VALUES (1, 'a'), (2, 'b')").await.expect("rows");
        drop(c);
        let _ = task.await;
    }
    let started = std::time::Instant::now();
    admin.simple_query("DROP DATABASE dropme").await.expect("drop");
    let took = started.elapsed();
    assert!(took < std::time::Duration::from_millis(2500), "DROP DATABASE took {took:?}");
    assert!(!root.join("dropme").exists(), "its directory is gone");
    // The name is free again.
    admin.simple_query("CREATE DATABASE dropme").await.expect("create again");
    drop(server);
    let _ = std::fs::remove_dir_all(&root);
}

/// `WITH (FORCE)` was accepted and passed over: one idle session, and the
/// DROP was refused after five seconds.
#[tokio::test(flavor = "multi_thread")]
async fn a_forced_drop_ends_the_sessions_in_the_database() {
    let server = TestServer::start().await.expect("server");
    let (admin, conn) = tokio_postgres::connect(&server.url(), NoTls).await.expect("connect");
    tokio::spawn(conn);
    admin.simple_query("CREATE DATABASE doomed").await.expect("create");
    let url = server.url_for("doomed", "rasterized", None);
    let (idle, conn) = tokio_postgres::connect(&url, NoTls).await.expect("connect");
    let idle_task = tokio::spawn(conn);
    idle.simple_query("CREATE TABLE t (id INT PRIMARY KEY)").await.expect("table");
    let (blocked, conn) = tokio_postgres::connect(&url, NoTls).await.expect("connect");
    let blocked_task = tokio::spawn(conn);
    blocked.batch_execute("BEGIN; INSERT INTO t VALUES (1)").await.expect("a block left open");
    let (busy, conn) = tokio_postgres::connect(&url, NoTls).await.expect("connect");
    let busy_task = tokio::spawn(conn);
    let sleeping = tokio::spawn(async move { busy.simple_query("SELECT pg_sleep(60)").await.map(|_| ()) });
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;

    // A word that is no option is refused, and nobody is cut off for it.
    let refused = admin.simple_query("DROP DATABASE doomed WITH (QUICK)").await.expect_err("no such option");
    assert_eq!(refused.code().map(|c| c.code()), Some("42601"), "{refused}");
    idle.simple_query("SELECT 1").await.expect("still connected");
    // Never its own database.
    idle.simple_query("DROP DATABASE doomed WITH (FORCE)").await.expect_err("the current database");
    idle.simple_query("SELECT 1").await.expect("still connected");

    let started = std::time::Instant::now();
    admin.simple_query("DROP DATABASE doomed WITH (FORCE)").await.expect("the forced drop");
    assert!(started.elapsed() < std::time::Duration::from_secs(4), "it took {:?}", started.elapsed());
    sleeping.await.expect("task").expect_err("its statement was ended");
    for task in [idle_task, blocked_task, busy_task] {
        tokio::time::timeout(std::time::Duration::from_secs(5), task).await.expect("the connection is closed").expect("task").ok();
    }
    assert!(idle.is_closed() && blocked.is_closed());
    // The dropper's own session and database are untouched.
    admin.simple_query("CREATE DATABASE doomed").await.expect("the name is free");
}
