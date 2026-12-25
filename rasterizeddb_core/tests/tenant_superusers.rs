//! A server many customers share (a tenancy policy is installed), over
//! pgwire: a superuser at work in a customer's database makes no other
//! superuser there, runs that customer's routines as their owner, and sees
//! that database's sessions alone; in its own database it is held to nothing.
//!
//! In a file of its own because a policy is installed once per process.

#![recursion_limit = "256"]

mod partition_wire;

use partition_wire::{Client, init_globals};
use rasterizeddb_core::auth::AuthMethod;
use rasterizeddb_core::core::database::catalog::DatabaseCatalog;
use rasterizeddb_core::core::policy_hooks::{SessionContext, Standing, TenancyPolicy, install_tenancy};
use rasterizeddb_core::pgwire::{AuthConfig, ConnectionLimits, TlsConfig, TlsMode, start_pgwire_on_listener};

/// As the strict policy of the licensed crate rules on these points. One
/// statement, `SELECT 'listed'`, stands for what it lets the operator's own
/// login alone run in a customer's database.
struct Strict;

impl TenancyPolicy for Strict {
    fn is_process_admin(&self, ctx: &SessionContext<'_>) -> bool {
        ctx.superuser && ctx.database == "postgres"
    }
    fn is_operator_role(&self, role: &str) -> bool {
        role == "rasterized"
    }
    fn checks_statements(&self) -> bool {
        true
    }
    fn check_statement_from(&self, ctx: &SessionContext<'_>, stmt: &str, standing: Standing) -> Result<(), String> {
        let operator = standing == Standing::Login && ctx.superuser && self.is_operator_role(ctx.role);
        if stmt.trim_start().starts_with("SELECT 'listed'") && !operator && !self.is_process_admin(ctx) {
            return Err("42501: listed".to_string());
        }
        Ok(())
    }
}

/// A server with the databases `postgres` and `acme`, on a thread of its own
/// for the life of the process.
fn serve() -> u16 {
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::Builder::new()
        .stack_size(32 * 1024 * 1024)
        .spawn(move || {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(4)
                .thread_stack_size(32 * 1024 * 1024)
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async move {
                let catalog = DatabaseCatalog::open(None, "postgres").await.expect("a catalogue");
                catalog.create("acme").await.unwrap();
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                tx.send(listener.local_addr().unwrap().port()).unwrap();
                let tls = TlsConfig { mode: TlsMode::Disable, cert_path: None, key_path: None };
                let auth = AuthConfig { method: AuthMethod::Trust, bootstrap_user: "rasterized".to_string(), bootstrap_password: None };
                let _ = start_pgwire_on_listener(catalog, listener, tls, auth, ConnectionLimits::default()).await;
            });
        })
        .unwrap();
    rx.recv_timeout(std::time::Duration::from_secs(120)).expect("the server started")
}

fn ok(c: &mut Client, sql: &str) -> Vec<String> {
    let reply = c.simple(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    reply.rows.into_iter().map(|r| r[0].clone().unwrap_or_default()).collect()
}

fn refused(c: &mut Client, sql: &str) {
    match c.simple(sql) {
        Ok(reply) => panic!("{sql}: not refused: {reply:?}"),
        Err(e) => assert_eq!(e.code, "42501", "{sql}: {e}"),
    }
}

#[test]
fn a_superuser_in_a_customers_database_is_held_to_it() {
    init_globals();
    install_tenancy(Box::new(Strict)).expect("the only policy of this process");
    let port = serve();
    let mut home = Client::connect(port, "postgres");
    let mut there = Client::connect(port, "acme");
    for sql in [
        "CREATE ROLE shop LOGIN CREATEROLE",
        "CREATE ROLE clerk LOGIN",
        "GRANT CREATE ON SCHEMA public TO shop",
    ] {
        ok(&mut there, sql);
    }

    // No superuser is made in it, however it is written.
    for sql in [
        "GRANT rasterized TO shop",
        "GRANT clerk, rasterized TO shop WITH ADMIN OPTION",
        "DO $$ BEGIN GRANT rasterized TO shop; END $$",
        "DO $$ BEGIN EXECUTE 'GRANT rasterized TO shop'; END $$",
        "CREATE ROLE more SUPERUSER",
        "CREATE ROLE more CREATEUSER",
        "ALTER ROLE clerk SUPERUSER",
        "ALTER ROLE clerk CREATEUSER",
        "ALTER ROLE clerk RENAME TO rasterized",
    ] {
        refused(&mut there, sql);
    }
    assert!(ok(&mut there, "SELECT rolname FROM pg_roles WHERE rolsuper AND rolname <> 'rasterized'").is_empty());

    // What the configuration API sends goes on working.
    for sql in [
        "ALTER ROLE \"clerk\" NOSUPERUSER NOCREATEROLE NOCREATEDB PASSWORD 'another-one'",
        "GRANT \"shop\" TO \"rasterized\" WITH INHERIT TRUE, SET FALSE",
        "REVOKE \"shop\" FROM \"rasterized\"",
        "ALTER ROLE shop PASSWORD 'another-one'",
        "ALTER ROLE rasterized PASSWORD 'another-one'",
        "GRANT clerk TO shop",
        "REVOKE rasterized FROM shop",
    ] {
        ok(&mut there, sql);
    }

    // The customer's routines run as the customer.
    let mut shop = Client::connect_as(port, "acme", "shop");
    for sql in [
        "CREATE TABLE seen (who text)",
        "CREATE TABLE t (id int)",
        "CREATE FUNCTION note() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO seen VALUES (current_user); RETURN NEW; END $$",
        "CREATE TRIGGER n BEFORE INSERT ON t FOR EACH ROW EXECUTE FUNCTION note()",
        "CREATE FUNCTION who() RETURNS text LANGUAGE plpgsql AS $$ DECLARE w text; BEGIN w := current_user; RETURN w; END $$",
        "CREATE PROCEDURE p() LANGUAGE sql AS $$ INSERT INTO seen VALUES (current_user) $$",
        "CREATE TABLE u (id int)",
        "CREATE FUNCTION more() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN CREATE ROLE evil; ALTER ROLE rasterized PASSWORD 'theirs'; RETURN NEW; END $$",
        "CREATE TRIGGER m BEFORE INSERT ON u FOR EACH ROW EXECUTE FUNCTION more()",
    ] {
        ok(&mut shop, sql);
    }
    ok(&mut there, "INSERT INTO t VALUES (1)");
    assert_eq!(ok(&mut there, "SELECT who()"), ["shop"]);
    ok(&mut there, "CALL p()");
    assert_eq!(ok(&mut there, "SELECT who FROM seen"), ["shop", "shop"]);
    refused(&mut there, "INSERT INTO u VALUES (1)");
    assert_eq!(ok(&mut there, "SELECT current_user"), ["rasterized"], "and the session is itself again");

    // Nor does a body put the caller's rights back.
    for sql in [
        "CREATE FUNCTION clean() RETURNS text LANGUAGE plpgsql AS $$ BEGIN EXECUTE 'DISCARD ALL'; CREATE ROLE evil; RETURN current_user; END $$",
        "CREATE FUNCTION clean_owned() RETURNS text LANGUAGE plpgsql SECURITY DEFINER AS $$ BEGIN EXECUTE 'DISCARD ALL'; CREATE ROLE evil; RETURN current_user; END $$",
    ] {
        ok(&mut shop, sql);
    }
    for sql in ["SELECT clean()", "SELECT clean_owned()"] {
        let e = there.simple(sql).expect_err(sql);
        assert!(e.to_string().contains("DISCARD ALL cannot"), "{sql}: {e}");
        assert_eq!(ok(&mut there, "SELECT current_user"), ["rasterized"], "after {sql}");
    }
    assert!(ok(&mut there, "SELECT rolname FROM pg_roles WHERE rolname = 'evil'").is_empty());
    // A client's own does, as it did.
    ok(&mut there, "SET ROLE clerk");
    ok(&mut there, "DISCARD ALL");
    assert_eq!(ok(&mut there, "SELECT current_user"), ["rasterized"]);

    // Its own login alone has the policy's exemption.
    ok(&mut there, "SELECT 'listed'");
    refused(&mut shop, "SELECT 'listed'");
    ok(&mut there, "SET ROLE clerk");
    refused(&mut there, "SELECT 'listed'");
    ok(&mut there, "RESET ROLE");
    ok(&mut there, "SELECT 'listed'");

    // It sees the sessions of the database it is in.
    let databases = |c: &mut Client, relation: &str, column: &str| {
        let mut found = ok(c, &format!("SELECT DISTINCT {column} FROM {relation}"));
        found.sort();
        found
    };
    for (relation, column) in [("pg_stat_activity", "datname"), ("rdb_sessions", "database")] {
        assert_eq!(databases(&mut there, relation, column), ["acme"], "{relation}");
        assert_eq!(databases(&mut home, relation, column), ["acme", "postgres"], "{relation}");
    }

    // In its own database the operator is held to nothing of this.
    for sql in ["CREATE ROLE helper LOGIN", "GRANT rasterized TO helper", "CREATE ROLE second SUPERUSER"] {
        ok(&mut home, sql);
    }
}
