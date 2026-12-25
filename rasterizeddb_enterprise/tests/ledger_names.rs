//! Who may name a vault's key provider or a ledger's anchor on a server
//! without a tenancy policy: a superuser. The owner of a vault or a ledger
//! goes on with those it has. One test function: the vault's settings are
//! read from the environment once per process.

use rasterizeddb_embedded::{Builder, Client, Login, Options};

async fn run(c: &Client, sql: &str) {
    c.query(sql, &[]).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
}

async fn refused(c: &Client, sql: &str) {
    match c.query(sql, &[]).await {
        Ok(rows) => panic!("{sql} was answered ({} rows)", rows.len()),
        Err(e) => {
            let e = e.to_string();
            assert!(e.contains("42501") && e.contains("needs a superuser"), "{sql}: {e}");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_superuser_names_providers_and_anchors_and_an_owner_keeps_them() {
    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("data");
    let (first, second) = (root.path().join("first"), root.path().join("second"));
    for dir in [&data, &first, &second] {
        std::fs::create_dir_all(dir).unwrap();
    }
    // SAFETY: set before the engine starts, in the only test of this process.
    unsafe {
        std::env::set_var("RDB_VAULT_ALLOW_FILE_KEY", "1");
    }
    let key = |name: &str| {
        let path = root.path().join(name);
        std::fs::write(&path, "77".repeat(32)).unwrap();
        #[cfg(unix)]
        std::fs::set_permissions(&path, <std::fs::Permissions as std::os::unix::fs::PermissionsExt>::from_mode(0o600)).unwrap();
        format!("file:{}", path.display())
    };
    let (its_own, another) = (key("kek"), key("kek2"));
    let (kept, new) = (format!("dir:{}", first.display()), format!("dir:{}", second.display()));
    rasterizeddb_enterprise::install_always().unwrap();
    let db = Builder::open(&data).worker_threads(2).password("admin", "adminpw").start().await.unwrap();
    let admin = db.connect().await.unwrap();
    run(&admin, "CREATE ROLE keeper LOGIN PASSWORD 'keeperpw'").await;
    run(&admin, "GRANT CREATE ON SCHEMA public TO keeper").await;
    let ledger = "(id BIGINT NOT NULL) NO DELETE UNTIL 0 SECONDS AFTER INSERT";
    run(&admin, &format!("CREATE VAULT v KEY PROVIDER '{its_own}'")).await;
    run(&admin, &format!("CREATE LEDGER TABLE l {ledger} ANCHOR TO '{kept}'")).await;
    run(&admin, "ALTER TABLE v OWNER TO keeper").await;
    run(&admin, "ALTER TABLE l OWNER TO keeper").await;

    let keeper = db.connect_with(Options { login: Login::password("keeper", "keeperpw"), ..db.options() }).await.unwrap();
    // Its own tables, with nothing of the server's named.
    run(&keeper, &format!("CREATE LEDGER TABLE plain {ledger}")).await;
    // A provider or an anchor of its own choice, one that is there or not.
    for sql in [
        format!("CREATE VAULT w KEY PROVIDER '{another}'"),
        "CREATE VAULT w KEY PROVIDER 'file:/nonexistent'".to_string(),
        format!("/* a note */ CREATE VAULT w KEY PROVIDER '{another}'"),
        format!("CREATE LEDGER TABLE m {ledger} ANCHOR TO '{new}'"),
        format!("ALTER LEDGER TABLE l ADD ANCHOR '{new}'"),
        format!("ALTER LEDGER TABLE plain ADD ANCHOR '{kept}'"),
        format!("VAULT v ROTATE KEY TO '{another}'"),
    ] {
        refused(&keeper, &sql).await;
    }
    // What it has goes on, and changes that name nothing new.
    run(&keeper, "VAULT v SET SECRET 's' = 'one'").await;
    run(&keeper, "VAULT v ROTATE KEY").await;
    run(&keeper, &format!("VAULT v ROTATE KEY TO '{its_own}'")).await;
    run(&keeper, "VAULT v GET SECRET 's'").await;
    run(&keeper, "INSERT INTO l (id) VALUES (1)").await;
    run(&keeper, "ALTER LEDGER TABLE l SET RETENTION 1 SECONDS").await;
    run(&keeper, &format!("ALTER LEDGER TABLE l ADD ANCHOR '{kept}'")).await;
    // The superuser names others for it.
    run(&admin, &format!("VAULT v ROTATE KEY TO '{another}'")).await;
    run(&admin, &format!("ALTER LEDGER TABLE l ADD ANCHOR '{new}'")).await;
    run(&keeper, "VAULT v GET SECRET 's'").await;

    drop((keeper, admin));
    db.shutdown().await.unwrap();
}
