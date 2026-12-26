//! Encrypted columns where a tenancy policy is installed: a superuser's
//! routine reads and writes the values, as on any server. Naming a key or an
//! anchor is the operator's login's alone; reading a database's data is not.
//! One test function: a policy is installed once per process.

use rasterizeddb_core::core::policy_hooks::{SessionContext, TenancyPolicy, install_tenancy};
use rasterizeddb_embedded::{Builder, Client, Login, Options};

/// Holds every session to its database; `admin` is the operator's login.
struct Hosted;

impl TenancyPolicy for Hosted {
    fn is_process_admin(&self, _: &SessionContext<'_>) -> bool {
        false
    }
    fn is_operator_role(&self, role: &str) -> bool {
        role == "admin"
    }
}

async fn one(c: &Client, sql: &str) -> Option<String> {
    let rows = c.query(sql, &[]).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    let value = rows.get(0).unwrap_or_else(|| panic!("{sql}: no row")).get::<Option<String>>(0).unwrap();
    value
}

async fn run(c: &Client, sql: &str) {
    c.execute(sql, &[]).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_superusers_routine_reads_encrypted_columns_under_a_policy() {
    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("data");
    std::fs::create_dir_all(&data).unwrap();
    // SAFETY: set before the engine starts, in the only test of this process.
    unsafe {
        std::env::set_var("RDB_VAULT_ALLOW_FILE_KEY", "1");
    }
    let key = root.path().join("kek");
    std::fs::write(&key, "22".repeat(32)).unwrap();
    #[cfg(unix)]
    std::fs::set_permissions(&key, <std::fs::Permissions as std::os::unix::fs::PermissionsExt>::from_mode(0o600)).unwrap();
    rasterizeddb_enterprise::install_always().unwrap();
    install_tenancy(Box::new(Hosted)).expect("the only policy of this process");
    let db = Builder::open(&data).worker_threads(2).password("admin", "adminpw").start().await.unwrap();
    let admin = db.connect().await.unwrap();

    run(&admin, &format!("CREATE VAULT hr KEY PROVIDER 'file:{}'", key.display())).await;
    admin.query("VAULT hr CREATE KEY 'pii' TYPE 'aes256-gcm'", &[]).await.unwrap();
    run(&admin, "CREATE TABLE patients (id BIGINT, ssn VARCHAR(11) ENCRYPTED WITH VAULT hr KEY 'pii')").await;
    run(&admin, "INSERT INTO patients (id, ssn) VALUES (1, '123-45-6789')").await;
    for sql in [
        "CREATE FUNCTION ssn_of() RETURNS text LANGUAGE plpgsql SECURITY DEFINER AS $$ DECLARE v text; BEGIN SELECT ssn INTO v FROM patients WHERE id = 1; RETURN v; END $$",
        "CREATE FUNCTION add_one() RETURNS text LANGUAGE plpgsql SECURITY DEFINER AS $$ BEGIN INSERT INTO patients (id, ssn) VALUES (2, '987-65-4321'); RETURN 'added'; END $$",
        "CREATE ROLE app LOGIN PASSWORD 'apppw'",
        "GRANT SELECT ON patients TO app",
    ] {
        run(&admin, sql).await;
    }
    assert_eq!(one(&admin, "SELECT ssn_of()").await.as_deref(), Some("123-45-6789"));

    let app = db.connect_with(Options { login: Login::password("app", "apppw"), ..db.options() }).await.unwrap();
    assert_eq!(one(&app, "SELECT ssn_of()").await.as_deref(), Some("123-45-6789"));
    assert_eq!(one(&app, "SELECT add_one()").await.as_deref(), Some("added"));
    // The role itself, without the vault's SELECT, reads none.
    assert!(one(&app, "SELECT ssn FROM patients WHERE id = 1").await.is_some_and(|v| v.starts_with("rdbenc1:")));
    assert_eq!(one(&admin, "SELECT ssn FROM patients WHERE id = 2").await.as_deref(), Some("987-65-4321"));

    drop(app);
    drop(admin);
    db.shutdown().await.unwrap();
}
