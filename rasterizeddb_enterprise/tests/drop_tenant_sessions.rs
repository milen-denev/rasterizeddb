//! `DROP TENANT` with the customer connected: its open sessions end with
//! 57P01 before its files go, and nobody else's do. (The PostgreSQL, MySQL
//! and SQL Server ports: `rasterizeddb_core/tests/tenant_front_ends.rs`,
//! `rasterizeddb_compat/tests/drop_database_prompt.rs`; the Redis port and the
//! broker's: `core::listen`.) One test function: the policy is installed once
//! per process.
#![cfg(feature = "tenant_isolation")]

use rasterizeddb_embedded::{Builder, Login, Options};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dropped_customers_sessions_end_first() {
    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("data");
    std::fs::create_dir_all(&data).unwrap();
    let conf = root.path().join("enterprise.conf");
    let tenants = root.path().join("tenants");
    std::fs::write(&conf, format!("tenant_mode strict\noperator_database postgres\ntenants_file {}\n", tenants.display())).unwrap();
    rasterizeddb_enterprise::install(&conf).unwrap();
    let db = Builder::open(&data).worker_threads(2).password("admin", "adminpw").start().await.unwrap();
    let operator = db.connect().await.unwrap().simple_session().await.unwrap();

    let login = |tenant: &str| Options {
        database: Some(tenant.into()),
        login: Login::password(format!("{tenant}_owner"), "a-long-Password-1"),
        ..db.options()
    };
    for tenant in ["acme", "globex"] {
        operator.query(&format!("CREATE TENANT {tenant} OWNER {tenant}_owner PASSWORD 'a-long-Password-1'")).await.unwrap();
    }
    let idle = db.connect_with(login("acme")).await.unwrap();
    idle.execute("CREATE TABLE t (id INT PRIMARY KEY)", &[]).await.unwrap();
    // One with a block open, and one whose statement runs.
    let blocked = db.connect_with(login("acme")).await.unwrap().simple_session().await.unwrap();
    blocked.query("BEGIN; INSERT INTO t VALUES (1)").await.unwrap();
    let busy = db.connect_with(login("acme")).await.unwrap();
    let sleeping = tokio::spawn(async move { busy.query("SELECT pg_sleep(25)", &[]).await.map(|_| ()) });
    // One that has logged in and asked for nothing yet.
    let unused = db.connect_with(login("acme")).await.unwrap();
    let other = db.connect_with(login("globex")).await.unwrap();
    other.execute("CREATE TABLE t (id INT PRIMARY KEY)", &[]).await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;

    let began = std::time::Instant::now();
    operator.query("DROP TENANT acme").await.expect("dropped, though its sessions are open");
    assert!(began.elapsed() < std::time::Duration::from_secs(4), "it took {:?}", began.elapsed());
    assert!(!data.join("acme").exists(), "its directory is gone");
    // Its files are closed, though its clients still hold their connections:
    // one left open keeps its room on the disk.
    #[cfg(target_os = "linux")]
    {
        let gone = data.canonicalize().unwrap().join("acme");
        let open = std::fs::read_dir("/proc/self/fd").unwrap().flatten().filter_map(|e| std::fs::read_link(e.path()).ok());
        let open: Vec<_> = open.filter(|to| to.starts_with(&gone)).collect();
        assert!(open.is_empty(), "{open:?}");
    }
    let e = idle.query("SELECT id FROM t", &[]).await.map(|_| ()).expect_err("its session has ended").to_string();
    assert!(e.contains("57P01"), "{e}");
    let e = blocked.query("COMMIT").await.map(|_| ()).expect_err("its block has ended").to_string();
    assert!(e.contains("57P01"), "{e}");
    sleeping.await.unwrap().expect_err("its statement was ended");
    assert!(db.connect_with(login("acme")).await.is_err(), "it does not log in again");
    // The name goes to another customer, whose data an old login does not
    // see. Their password is another: a client whose connection was closed
    // logs in again by itself.
    operator.query("CREATE TENANT acme OWNER acme_owner PASSWORD 'another-Password-2'").await.unwrap();
    let theirs = Options { login: Login::password("acme_owner", "another-Password-2"), ..login("acme") };
    let next = db.connect_with(theirs).await.unwrap();
    next.execute("CREATE TABLE theirs (id INT PRIMARY KEY)", &[]).await.unwrap();
    for old in [&unused, &idle] {
        let e = old.query("SELECT id FROM theirs", &[]).await.map(|_| ()).expect_err("a login to the database that was dropped").to_string();
        // Or its server has closed the connection, which the client first
        // learns by writing to it.
        let ended = ["57P01", "authentication failed for user", "transport: IO error"];
        assert!(ended.iter().any(|how| e.contains(how)), "{e}");
    }

    // Another customer, and the operator, go on.
    other.execute("INSERT INTO t VALUES (1)", &[]).await.unwrap();
    operator.query("SHOW TENANTS").await.unwrap();
    // A role that may no longer log in keeps what it has open, as in
    // PostgreSQL.
    let inside = db.connect_with(Options { database: Some("globex".into()), ..db.options() }).await.unwrap();
    inside.simple_session().await.unwrap().query("ALTER ROLE globex_owner NOLOGIN").await.unwrap();
    other.execute("INSERT INTO t VALUES (2)", &[]).await.unwrap();
    assert!(db.connect_with(login("globex")).await.is_err(), "but opens no other");

    drop((idle, unused, next, blocked, other, inside, operator));
    db.shutdown().await.unwrap();
}
