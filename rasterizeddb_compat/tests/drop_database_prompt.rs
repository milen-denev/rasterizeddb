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
