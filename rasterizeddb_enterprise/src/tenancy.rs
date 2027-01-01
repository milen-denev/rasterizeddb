//! Strict tenant mode (sharding-plan.md §4.10, T1–T10): one database per
//! customer, and nothing process-wide reachable from a customer's database.
//!
//! - **T1, process admin.** Only a superuser of the operator's database
//!   administers the process; a customer database's superuser administers
//!   that database alone.
//! - **T2/T3/T4, introspection.** Other databases are invisible, and
//!   process-wide `SHOW`s, query statistics and other sessions' statements
//!   need process admin.
//! - **T5, session control.** Cancelling needs process admin outside one's
//!   own sessions.
//! - **T7, limits** per database, from the configuration.
//! - **T8/T9, paths and outbound connections** (`STORAGE`, `COPY` to files,
//!   `IMPORT`) need process admin.
//! - **T10, the Redis and broker ports** serve each customer its own
//!   database (`role@database` logins, docs/kv-cache.md, docs/broker.md):
//!   what is process-wide on them (the Redis port's `CONFIG SET`, …) needs
//!   process admin, which the ports check through
//!   [`TenancyPolicy::is_process_admin`].
//!
//! The security floor (roles plan R0) holds underneath in every build; this
//! only refuses more.

use std::borrow::Cow;
use std::collections::BTreeMap;

use rasterizeddb_core::core::policy_hooks::{ProcessSurface, SessionContext, Standing, TenancyPolicy, TenantLimits};

use crate::EnterpriseConfig;

pub struct StrictTenancy {
    outbound_hosts: Option<Vec<String>>,
    operator_database: String,
    operator_role: String,
    limits: BTreeMap<String, TenantLimits>,
    directory: crate::tenants::Directory,
    deny: Vec<crate::gate::DenyRule>,
    /// The shard's feature defaults (`feature` lines).
    features: u32,
}

impl StrictTenancy {
    pub fn new(cfg: &EnterpriseConfig) -> Result<Self, String> {
        Ok(StrictTenancy {
            outbound_hosts: cfg.outbound_hosts.clone(),
            operator_database: cfg.operator_database.clone(),
            operator_role: if cfg.operator_role.is_empty() { "rasterized".to_string() } else { cfg.operator_role.clone() },
            limits: cfg.limits.clone(),
            directory: crate::tenants::Directory::open(cfg.tenants_file.clone())?.with_defaults(cfg.features),
            deny: cfg.deny_statements.clone(),
            features: cfg.features,
        })
    }
}

impl TenancyPolicy for StrictTenancy {
    /// T8: a customer's database never opens a directory it did not write.
    fn may_adopt_directory(&self) -> bool {
        false
    }

    /// T9: outbound connections only to the configured hosts.
    fn may_connect(&self, host: &str, port: u16) -> Result<(), String> {
        let Some(allowed) = &self.outbound_hosts else {
            return Ok(());
        };
        let host = host.trim_end_matches('.').to_ascii_lowercase();
        let with_port = format!("{host}:{port}");
        let matches = allowed.iter().any(|a| {
            *a == host
                || *a == with_port
                || a.strip_prefix("*.").is_some_and(|suffix| host.ends_with(&format!(".{suffix}")))
        });
        if matches {
            Ok(())
        } else {
            Err(format!("connecting to {with_port} is not allowed: the server's outbound_hosts does not list it"))
        }
    }

    fn admit(&self, ctx: &SessionContext<'_>) -> Result<(), String> {
        // The lock-out (crate::privacy): no operator session in a
        // customer-controlled database, whatever let it authenticate (a
        // role left behind, a trust login, the gateway's shard role). A
        // superuser there is the operator's by construction: the tenant's
        // owner never is one.
        if ctx.database != self.operator_database
            && (ctx.superuser || ctx.role == self.operator_role)
            && self.is_customer_controlled(ctx.database)
        {
            return Err(format!(
                "database \"{}\" is customer-controlled: the operator has no access to it",
                ctx.database
            ));
        }
        Ok(())
    }

    fn may_change_encryption(&self, ctx: &SessionContext<'_>, database: &str, change: &str, customer: bool) -> Result<(), String> {
        if !self.is_process_admin(ctx) {
            return Err("42501: a database's encryption is the operator's to set".to_string());
        }
        // Handing the data back to the operator, or to a key of its choosing,
        // only as an approved ALTER TENANT armed it.
        if (customer || self.directory.privacy(database).is_customer()) && (change == "none" || change.starts_with("key ")) {
            let permit = crate::privacy::Permit::Encryption { database: database.to_string(), change: change.to_string() };
            let newly = !customer && change.starts_with("key ");
            if !newly && !self.directory.permits.spend(&permit) {
                return Err(format!(
                    "42501: database \"{database}\" is customer-controlled: this change needs the customer's approval, \
                     given through ALTER TENANT … SET MODE … APPROVAL '…'"
                ));
            }
        }
        Ok(())
    }

    fn may_set_password(&self, ctx: &SessionContext<'_>, database: &str, role: &str, password: &str, customer: bool) -> Result<(), String> {
        if !self.is_process_admin(ctx) {
            return Err("42501: this path is the operator's".to_string());
        }
        if customer || self.directory.privacy(database).is_customer() {
            let permit = crate::privacy::Permit::Password {
                database: database.to_string(),
                role: role.to_string(),
                password: password.to_string(),
            };
            if !self.directory.permits.spend(&permit) {
                return Err(format!(
                    "42501: database \"{database}\" is customer-controlled: a password is set in it only through \
                     ALTER TENANT … RESET PASSWORD with the customer's approval"
                ));
            }
        }
        Ok(())
    }

    fn may_see_database(&self, ctx: &SessionContext<'_>, name: &str) -> bool {
        name == ctx.database || self.is_process_admin(ctx)
    }

    /// Told nothing of how the statement came to run, no exemption is given.
    fn may_use(&self, ctx: &SessionContext<'_>, surface: ProcessSurface) -> Result<(), String> {
        self.may_use_from(ctx, surface, Standing::Acting)
    }

    fn is_operator_role(&self, role: &str) -> bool {
        role == self.operator_role
    }

    fn may_use_from(&self, ctx: &SessionContext<'_>, surface: ProcessSurface, standing: Standing) -> Result<(), String> {
        if self.is_process_admin(ctx) {
            return Ok(());
        }
        // The operator defines a database's stores in that database, with
        // its own login; the deny-list still refuses it BACKUP, RESTORE and
        // STANDBY there.
        if self.is_operators_login(ctx, standing) && surface == ProcessSurface::StoragePaths {
            return Ok(());
        }
        // Said to a tenant: what it may not do, never where the operator's
        // own database is.
        let what = match surface {
            ProcessSurface::SetConfig => "this server's settings are",
            ProcessSurface::StoragePaths => "this server's storage paths are",
            ProcessSurface::Import => "importing from another server is",
            ProcessSurface::CopyFile => "this server's files and programs are",
            ProcessSurface::QueryStats => "other databases' statements and statistics are",
            ProcessSurface::Cancel => "other sessions are",
            ProcessSurface::Show => "server-wide state (settings, storage, replication, shards) is",
            ProcessSurface::Databases => "other databases are",
        };
        Err(format!("42501: {what} the operator's: this login reaches its own database only"))
    }

    fn limits(&self, database: &str) -> TenantLimits {
        // The directory's (set by CREATE/ALTER TENANT) over the file's.
        self.directory
            .limits(database)
            .or_else(|| self.limits.get(database).cloned())
            .unwrap_or_default()
    }

    fn rewrite_statement(&self, ctx: &SessionContext<'_>, sql: &str) -> Option<Result<Vec<String>, String>> {
        // Who is asking, before the directory is touched: a tenant's
        // `DROP TENANT other` must not take other's record out on its way
        // to the refusal.
        if !crate::tenants::Directory::is_tenant_statement(sql) {
            return None;
        }
        if !self.is_process_admin(ctx) {
            return Some(Err("42501: tenant statements are the operator's: this login reaches its own database only".to_string()));
        }
        self.directory.rewrite(sql)
    }

    fn rewrite_finished(&self, ctx: &SessionContext<'_>, sql: &str, failed_at: Option<usize>) -> Vec<String> {
        // Only a statement this policy rewrote got here, and only the
        // operator's are rewritten.
        if !self.is_process_admin(ctx) || !crate::tenants::Directory::is_tenant_statement(sql) {
            return Vec::new();
        }
        self.directory.finished(sql, failed_at)
    }

    fn is_process_admin(&self, ctx: &SessionContext<'_>) -> bool {
        ctx.superuser && ctx.database == self.operator_database
    }

    fn checks_statements(&self) -> bool {
        crate::admission::current().locked
            || !self.deny.is_empty() || !self.features & crate::gate::IN_TENANTS_FILE != 0 || self.directory.has_feature_overrides()
    }

    /// The deny-list, then the features this database has (its tenant's
    /// own settings over the shard's defaults). The operator is held to
    /// neither.
    /// A database is in the shard's backup stream when its `backup` or its
    /// `ha` feature is on (the tenant's own setting over the shard's
    /// default): a standby follows the same archived log. The operator's is
    /// always in. Restoring a past point still needs `backup`
    /// (`RESTORE TENANT`).
    fn backs_up(&self, database: &str) -> bool {
        database == self.operator_database || self.features_of(database) & (crate::gate::BACKUP | crate::gate::HA) != 0
    }

    fn check_statement(&self, ctx: &SessionContext<'_>, stmt: &str) -> Result<(), String> {
        self.check_statement_from(ctx, stmt, Standing::Acting)
    }

    fn may_use_feature(&self, database: &str, feature: &str) -> Result<(), String> {
        match crate::gate::feature(feature) {
            Some(f) if self.features_of(database) & f.bit == 0 => {
                Err(format!("0A000: the {} feature is not enabled for this database", f.name))
            }
            _ => Ok(()),
        }
    }

    fn check_statement_from(&self, ctx: &SessionContext<'_>, stmt: &str, standing: Standing) -> Result<(), String> {
        // As the engine reads it: a comment ahead of the CREATE hid it.
        let texts = crate::gate::readings(stmt);
        // A locked shard takes no database outside its list, whoever asks:
        // the operator too (a shard deployed for one client).
        for db in texts.iter().filter_map(|text| crate::admission::database_made_by(text)) {
            if !crate::admission::current().admits(&db) {
                return Err(crate::admission::refusal(&db));
            }
        }
        if self.is_process_admin(ctx) {
            return Ok(());
        }
        let allowed = self.directory.features(ctx.database).apply(self.features);
        // The operator's login defines a database's stores in it, so its
        // STORAGE statements are held to the features only.
        let storage = |text: &Cow<'_, str>| crate::gate::statement_words(text).next().is_some_and(|w| w.eq_ignore_ascii_case("STORAGE"));
        if self.is_operators_login(ctx, standing) && texts.iter().all(storage) {
            return crate::gate::check_readings(&[], allowed, &texts);
        }
        crate::gate::check_readings(&self.deny, allowed, &texts)
    }
}

impl StrictTenancy {
    /// Whether the operator's own login sent the statement: its role by name,
    /// a superuser, not a role taken on nor a stored text run in its session.
    fn is_operators_login(&self, ctx: &SessionContext<'_>, standing: Standing) -> bool {
        standing == Standing::Login && ctx.superuser && self.is_operator_role(ctx.role)
    }

    /// Whether `database` is customer-controlled: by its tenant record, or
    /// by the database itself (a key record in the served catalogue). Either
    /// one is enough: the lock-out fails closed.
    pub fn is_customer_controlled(&self, database: &str) -> bool {
        if self.directory.privacy(database).is_customer() {
            return true;
        }
        #[cfg(feature = "customer_keys")]
        if let Some(catalog) = rasterizeddb_core::core::database::catalog::served() {
            return catalog.is_customer_controlled(database);
        }
        false
    }

    /// The tenant directory (tests).
    pub fn directory(&self) -> &crate::tenants::Directory {
        &self.directory
    }
}

impl StrictTenancy {
    /// The features on for `database` (`SHOW TENANTS`, the API).
    pub fn features_of(&self, database: &str) -> u32 {
        self.directory.features(database).apply(self.features)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn strict(config: &str) -> StrictTenancy {
        let cfg = crate::EnterpriseConfig::parse(config).unwrap();
        StrictTenancy {
            outbound_hosts: cfg.outbound_hosts.clone(),
            operator_database: cfg.operator_database.clone(),
            operator_role: cfg.operator_role.clone(),
            limits: cfg.limits.clone(),
            directory: crate::tenants::Directory::open(None).unwrap(),
            deny: cfg.deny_statements.clone(),
            features: cfg.features,
        }
    }

    #[test]
    fn t9_outbound_hosts_hold_connections_to_the_list() {
        let open = strict("tenant_mode strict");
        assert!(open.may_connect("anywhere.example", 5432).is_ok(), "no list: nothing held back");
        let held = strict("tenant_mode strict\noutbound_hosts pg.internal s3.example:9000 *.amazonaws.com");
        assert!(held.may_connect("pg.internal", 5432).is_ok());
        assert!(held.may_connect("PG.Internal.", 5432).is_ok(), "case and a trailing dot");
        assert!(held.may_connect("s3.example", 9000).is_ok());
        assert!(held.may_connect("s3.example", 443).is_err(), "the port is part of that entry");
        assert!(held.may_connect("bucket.s3.amazonaws.com", 443).is_ok());
        assert!(held.may_connect("amazonaws.com.evil.example", 443).is_err());
        assert!(held.may_connect("evilamazonaws.com", 443).is_err(), "a suffix match is per label");
        assert!(held.may_connect("10.0.0.1", 5432).is_err());
    }

    #[test]
    fn gate_strict_tenancy_holds_customers_not_the_operator() {
        let p = strict("tenant_mode strict\noperator_database postgres\ndeny_statement CREATE DATABASE\nfeature kv off");
        let ctx = |db: &'static str, su: bool| SessionContext { role: "r", database: db, protocol: "rshard", superuser: su };
        assert!(p.checks_statements());
        assert!(p.check_statement(&ctx("postgres", true), "CREATE DATABASE x").is_ok(), "the operator");
        assert!(p.check_statement(&ctx("postgres", true), "KV GET a").is_ok());
        let e = p.check_statement(&ctx("acme", true), "create database x").unwrap_err();
        assert!(e.starts_with("42501: CREATE DATABASE"), "{e}");
        assert!(p.check_statement(&ctx("postgres", false), "CREATE DATABASE x").is_err(), "not a superuser there");
        assert!(p.check_statement(&ctx("acme", false), "KV GET a").unwrap_err().starts_with("0A000: "));
        assert!(p.check_statement(&ctx("acme", false), "SELECT 1").is_ok());
        assert!(!strict("tenant_mode strict").checks_statements(), "nothing to check: off the statement path");
    }

    #[test]
    fn gate_the_operator_defines_a_tenant_s_stores_and_the_tenant_places_tables() {
        let conf = "tenant_mode strict\noperator_database postgres\ndeny_statement STORAGE ADD\ndeny_statement STORAGE DROP\ndeny_statement STORAGE ALTER\ndeny_statement BACKUP\ndeny_statement STANDBY";
        let p = strict(conf);
        let op = SessionContext { role: "rasterized", database: "acme", protocol: "rshard", superuser: true };
        let customer = SessionContext { role: "acme_admin", database: "acme", protocol: "pgwire", superuser: false };
        let add = "STORAGE ADD STORE IF NOT EXISTS kv_disk DIRECTORY WITH (PATH = '/var/lib/x', PREFIX = 'acme')";
        assert!(p.check_statement_from(&op, add, Standing::Login).is_ok(), "the operator's superuser in the tenant database");
        assert!(p.may_use_from(&op, ProcessSurface::StoragePaths, Standing::Login).is_ok());
        assert!(p.check_statement_from(&op, "BACKUP NOW", Standing::Login).is_err(), "the deny-list holds it to STORAGE");
        assert!(p.check_statement_from(&op, "STANDBY FOLLOW x", Standing::Login).is_err());
        assert!(p.check_statement_from(&op, "/* /* */ BACKUP NOW -- */ STORAGE ADD", Standing::Login).is_ok(), "one comment, and STORAGE");
        assert!(p.check_statement_from(&op, "/* /* */ BACKUP NOW -- STORAGE ADD", Standing::Login).is_err());
        assert!(p.check_statement_from(&op, "/* /* */ STORAGE ADD", Standing::Login).is_err(), "STORAGE to one reader only");
        assert!(p.may_use_from(&op, ProcessSurface::SetConfig, Standing::Login).is_err(), "nothing else process-wide");
        assert!(p.check_statement(&customer, add).unwrap_err().starts_with("42501: STORAGE ADD"));
        assert!(p.check_statement(&customer, "storage drop store kv_disk").is_err());
        assert!(p.may_use(&customer, ProcessSurface::StoragePaths).is_err());
        assert!(p.check_statement(&customer, "STORAGE PLACE TABLE events AT 'kv:kv_s3'").is_ok());
        assert!(p.check_statement(&customer, "STORAGE MOVE TABLE events TO 'disk'").is_ok());
        // A role taken on, a stored text, and another superuser of the
        // database are held to the list as any role of it.
        let other = SessionContext { role: "root", database: "acme", protocol: "pgwire", superuser: true };
        let renamed = SessionContext { role: "rasterized", database: "acme", protocol: "pgwire", superuser: false };
        for (ctx, standing) in
            [(&op, Standing::Acting), (&other, Standing::Login), (&other, Standing::Acting), (&renamed, Standing::Login)]
        {
            assert!(p.check_statement_from(ctx, add, standing).unwrap_err().starts_with("42501: STORAGE ADD"), "{ctx:?} {standing:?}");
            assert!(p.may_use_from(ctx, ProcessSurface::StoragePaths, standing).is_err(), "{ctx:?} {standing:?}");
        }
        assert!(p.check_statement(&op, add).is_err() && p.may_use(&op, ProcessSurface::StoragePaths).is_err(), "not told: none");
        assert!(p.is_operator_role("rasterized") && !p.is_operator_role("root"));
        // In its own database the operator is held to nothing, however it
        // came to run.
        let home = SessionContext { role: "root", database: "postgres", protocol: "pgwire", superuser: true };
        assert!(p.check_statement_from(&home, add, Standing::Acting).is_ok());
    }

    #[test]
    fn gate_a_tenant_statement_from_a_customer_changes_nothing() {
        let t = tempfile::tempdir().unwrap();
        let mut p = strict("tenant_mode strict\noperator_database postgres");
        p.directory = crate::tenants::Directory::open(Some(t.path().join("tenants"))).unwrap();
        let op = SessionContext { role: "rasterized", database: "postgres", protocol: "pgwire", superuser: true };
        let customer = SessionContext { role: "acme_admin", database: "acme", protocol: "pgwire", superuser: false };
        p.rewrite_statement(&op, "CREATE TENANT acme OWNER acme_admin PASSWORD 'p' LIMITS (connections = 3)").unwrap().unwrap();
        for s in ["DROP TENANT acme", "CREATE TENANT evil OWNER e PASSWORD 'p'", "ALTER TENANT acme SET LIMITS (connections = 9999)", "RESTORE TENANT acme AS stolen"] {
            let e = p.rewrite_statement(&customer, s).unwrap().unwrap_err();
            assert!(e.starts_with("42501: "), "{s}: {e}");
        }
        assert_eq!(p.limits("acme").max_connections, Some(3), "the record is as the operator left it");
        assert!(p.rewrite_statement(&op, "DROP TENANT IF EXISTS evil").unwrap().unwrap()[0].contains("does not exist"));
        assert!(p.rewrite_statement(&op, "SELECT 1").is_none(), "not a tenant statement: left to the engine");
    }

    /// A gateway answers LISTEN itself, and its shard asks this for it
    /// (`Request::Notifications`), as for a NOTIFY it runs.
    #[test]
    fn gate_a_listen_through_a_gateway_needs_the_feature() {
        let off = strict("tenant_mode strict\noperator_database postgres\nfeature listen_notify off");
        let ctx = SessionContext { role: "", database: "acme", protocol: "rshard", superuser: false };
        for sql in ["LISTEN c", "NOTIFY c"] {
            assert!(off.check_statement(&ctx, sql).unwrap_err().starts_with("0A000: the listen_notify feature"), "{sql}");
        }
        assert!(strict("tenant_mode strict\noperator_database postgres").check_statement(&ctx, "LISTEN c").is_ok());
    }

    #[test]
    fn gate_backup_is_sold_per_database() {
        let t = tempfile::tempdir().unwrap();
        let mut p = strict("tenant_mode strict\noperator_database postgres\nfeature backup off\nfeature ha off");
        p.directory = crate::tenants::Directory::open(Some(t.path().join("tenants"))).unwrap().with_defaults(p.features);
        let op = SessionContext { role: "rasterized", database: "postgres", protocol: "pgwire", superuser: true };
        p.rewrite_statement(&op, "CREATE TENANT plain OWNER o PASSWORD 'p'").unwrap().unwrap();
        p.rewrite_statement(&op, "CREATE TENANT paid OWNER o PASSWORD 'p' FEATURES (backup = on)").unwrap().unwrap();
        assert!(p.backs_up("postgres"), "the operator's database always");
        assert!(p.backs_up("paid") && !p.backs_up("plain"));
        assert!(!p.backs_up("nobody"), "a database no tenant holds follows the shard's default");
        p.rewrite_statement(&op, "ALTER TENANT plain SET FEATURES (backup = on)").unwrap().unwrap();
        assert!(p.backs_up("plain"), "switched on: in from the next cut");
        assert!(p.check_statement(&SessionContext { role: "o", database: "plain", protocol: "pgwire", superuser: false }, "SELECT 1").is_ok(), "no statement is gated by it");
        // A past point needs the add-on; a copy of now does not. The point is
        // from after the tenant was made, which is now.
        let e = p.rewrite_statement(&op, "RESTORE TENANT paid AS x AT '2099-01-01T00:00:00Z'").unwrap();
        assert!(e.is_ok(), "{e:?}");
        p.rewrite_statement(&op, "CREATE TENANT cheap OWNER o PASSWORD 'p'").unwrap().unwrap();
        let e = p.rewrite_statement(&op, "RESTORE TENANT cheap AS y AT '2026-11-28T10:00:00Z'").unwrap().unwrap_err();
        assert!(e.contains("backup"), "{e}");
        assert!(p.rewrite_statement(&op, "RESTORE TENANT cheap AS z").unwrap().is_ok());
        // High availability archives the log for a standby, but sells no
        // restore of the past.
        p.rewrite_statement(&op, "CREATE TENANT ha_only OWNER o PASSWORD 'p' FEATURES (ha = on)").unwrap().unwrap();
        assert!(p.backs_up("ha_only"), "a standby follows its archived log");
        let e = p.rewrite_statement(&op, "RESTORE TENANT ha_only AS h AT '2026-11-28T10:00:00Z'").unwrap().unwrap_err();
        assert!(e.contains("backup add-on"), "{e}");
    }

    #[test]
    fn admission_lock_holds_the_operator_too() {
        use crate::admission::{State, set_for_this_test};
        let p = strict("tenant_mode strict\noperator_database postgres");
        let op = SessionContext { role: "rasterized", database: "postgres", protocol: "pgwire", superuser: true };
        assert!(!p.checks_statements(), "open, no deny-list: off the statement path");
        set_for_this_test(Some(State::parse(&["locked", "acme"]).unwrap()));
        assert!(p.checks_statements(), "a lock puts the check on the path");
        for s in ["CREATE DATABASE globex", "/* /* */ CREATE/**/DATABASE globex", "create branch dev FROM acme", "STANDBY FOLLOW DATABASE globex FROM S3 PREFIX 'shard1/'"] {
            let e = p.check_statement(&op, s).unwrap_err();
            assert!(e.starts_with("42501: ") && e.contains("locked"), "{s}: {e}");
        }
        assert!(p.check_statement(&op, "CREATE DATABASE acme").is_ok(), "the database the shard is for");
        assert!(p.check_statement(&op, "STANDBY FOLLOW DATABASE acme FROM S3 PREFIX 'shard1/'").is_ok(), "its client's own standby");
        assert!(p.check_statement(&op, "SELECT 1").is_ok());
        set_for_this_test(None);
        assert!(p.check_statement(&op, "CREATE DATABASE globex").is_ok(), "open again");
    }

    #[test]
    fn t8_strict_mode_never_adopts_a_directory() {
        assert!(!strict("tenant_mode strict").may_adopt_directory());
    }

    // ---- customer-controlled tenants (crate::privacy) ----------------------

    #[cfg(feature = "customer_keys")]
    mod customer {
        use super::*;
        use rasterizeddb_core::core::tde::approval;

        const SEED: [u8; 32] = [42; 32];
        const VERIFIER: &str = "SCRAM-SHA-256$4096:c2FsdA==$c3RvcmVk:c2VydmVy";

        fn policy() -> (tempfile::TempDir, StrictTenancy) {
            let t = tempfile::tempdir().unwrap();
            let cfg = crate::EnterpriseConfig::parse("tenant_mode strict").unwrap();
            let p = StrictTenancy {
                outbound_hosts: None,
                operator_database: cfg.operator_database.clone(),
                operator_role: cfg.operator_role.clone(),
                limits: Default::default(),
                directory: crate::tenants::Directory::open(Some(t.path().join("tenants"))).unwrap(),
                deny: Vec::new(),
                features: cfg.features,
            };
            (t, p)
        }

        fn operator<'a>(database: &'a str) -> SessionContext<'a> {
            SessionContext { role: "rasterized", database, protocol: "pgwire", superuser: true }
        }

        fn rewrite(p: &StrictTenancy, sql: &str) -> Result<Vec<String>, String> {
            p.rewrite_statement(&operator("rasterizeddb"), sql).expect("a tenant statement")
        }

        fn create_customer(p: &StrictTenancy) {
            let approver = approval::approver_of(&SEED).unwrap();
            let made = rewrite(
                p,
                &format!(
                    "CREATE TENANT acme OWNER acme_admin PASSWORD 'longenough-pass' MODE customer \
                     KEY 'kms+https://kms.example/v1?key=k1&token-file=/run/t' APPROVER '{approver}'"
                ),
            )
            .unwrap();
            assert_eq!(
                made[1],
                "CREATE DATABASE \"acme\" OWNER \"acme_admin\" ENCRYPTION KEY 'kms+https://kms.example/v1?key=k1&token-file=/run/t'"
            );
        }

        #[test]
        fn customer_mode_is_recorded_shown_and_survives_a_reopen() {
            let (t, p) = policy();
            create_customer(&p);
            rewrite(&p, "CREATE TENANT plain OWNER plain_admin PASSWORD 'longenough-pass'").unwrap();
            let shown = rewrite(&p, "SHOW TENANTS").unwrap().join(" ");
            assert!(shown.contains("'customer' AS mode") && shown.contains("'kms+https://kms.example/v1' AS key_provider"), "{shown}");
            assert!(!shown.contains("token-file"), "the provider's query is not shown");
            let file = std::fs::read_to_string(t.path().join("tenants")).unwrap();
            let plain_line = file.lines().find(|l| l.starts_with("plain ")).unwrap();
            assert_eq!(plain_line.split_whitespace().count(), 6, "a managed tenant's line stays as older builds wrote it");
            let again = crate::tenants::Directory::open(Some(t.path().join("tenants"))).unwrap();
            assert!(again.privacy("acme").is_customer());
            assert!(!again.privacy("plain").is_customer());
            // A key URI with a secret in it is refused before anything is kept.
            let bad = rewrite(&p, "CREATE TENANT b OWNER b_admin PASSWORD 'longenough-pass' MODE customer KEY 'kms+https://k/v1?key=a&token=s3cret'");
            assert!(bad.unwrap_err().contains("secret"));
        }

        #[test]
        fn the_operator_is_locked_out_of_a_customer_database_and_only_there() {
            let (_t, p) = policy();
            create_customer(&p);
            rewrite(&p, "CREATE TENANT plain OWNER plain_admin PASSWORD 'longenough-pass'").unwrap();
            let refused = p.admit(&operator("acme")).unwrap_err();
            assert!(refused.contains("customer-controlled"), "{refused}");
            // The operator role by name, even if it were not a superuser there.
            let by_name = SessionContext { role: "rasterized", database: "acme", protocol: "rshard", superuser: false };
            assert!(p.admit(&by_name).is_err());
            // Any superuser inside it is the operator's.
            let other_super = SessionContext { role: "root2", database: "acme", protocol: "native", superuser: true };
            assert!(p.admit(&other_super).is_err());
            // Its owner gets in; the operator gets into a managed tenant and its own database.
            let owner = SessionContext { role: "acme_admin", database: "acme", protocol: "pgwire", superuser: false };
            assert!(p.admit(&owner).is_ok());
            assert!(p.admit(&operator("plain")).is_ok());
            assert!(p.admit(&operator("rasterizeddb")).is_ok());
        }

        #[test]
        fn the_owner_password_reset_takes_the_narrow_path_with_the_customers_approval() {
            let (_t, p) = policy();
            create_customer(&p);
            let admin = operator("rasterizeddb");
            // A plaintext password, or no approval: refused, nothing armed.
            assert!(rewrite(&p, "ALTER TENANT acme RESET PASSWORD 'a-plaintext-password'").unwrap_err().contains("verifier"));
            assert!(rewrite(&p, &format!("ALTER TENANT acme RESET PASSWORD '{VERIFIER}'")).unwrap_err().contains("APPROVAL"));
            // The core's narrow statement on its own: refused.
            assert!(p.may_set_password(&admin, "acme", "acme_admin", VERIFIER, true).is_err());
            // Approved: one statement, inside the database, through the server.
            let token = approval::sign(&SEED, "acme", "reset-password", VERIFIER, crate::privacy::now_unix() + 300).unwrap();
            let sql = rewrite(&p, &format!("ALTER TENANT acme RESET PASSWORD '{VERIFIER}' APPROVAL '{token}'")).unwrap();
            assert_eq!(sql, vec![format!("ALTER DATABASE \"acme\" ALTER ROLE \"acme_admin\" PASSWORD '{VERIFIER}'")]);
            assert!(p.may_set_password(&admin, "acme", "other_role", VERIFIER, true).is_err(), "the permit names its role");
            assert!(p.may_set_password(&admin, "acme", "acme_admin", "SCRAM-SHA-256$other", true).is_err(), "and its verifier");
            assert!(p.may_set_password(&admin, "acme", "acme_admin", VERIFIER, true).is_ok());
            assert!(p.may_set_password(&admin, "acme", "acme_admin", VERIFIER, true).is_err(), "spent once");
            // The same token again: its nonce is spent, durably.
            let again = rewrite(&p, &format!("ALTER TENANT acme RESET PASSWORD '{VERIFIER}' APPROVAL '{token}'"));
            assert!(again.unwrap_err().contains("already used"));
            // Another tenant's token, a token for another verifier.
            let wrong = approval::sign(&SEED, "acme", "reset-password", "SCRAM-SHA-256$x", crate::privacy::now_unix() + 300).unwrap();
            assert!(rewrite(&p, &format!("ALTER TENANT acme RESET PASSWORD '{VERIFIER}' APPROVAL '{wrong}'")).is_err());
            // A managed tenant: the narrow path without an approval.
            rewrite(&p, "CREATE TENANT plain OWNER plain_admin PASSWORD 'longenough-pass'").unwrap();
            let sql = rewrite(&p, "ALTER TENANT plain RESET PASSWORD 'another-long-pass'").unwrap();
            assert!(sql[0].starts_with("ALTER DATABASE \"plain\" ALTER ROLE \"plain_admin\""));
            assert!(p.may_set_password(&admin, "plain", "plain_admin", "another-long-pass", false).is_ok());
        }

        #[test]
        fn leaving_customer_control_needs_an_approval_and_entering_it_does_not() {
            let (_t, p) = policy();
            create_customer(&p);
            let admin = operator("rasterizeddb");
            assert!(rewrite(&p, "ALTER TENANT acme SET MODE managed").unwrap_err().contains("APPROVAL"));
            assert!(p.may_change_encryption(&admin, "acme", "none", true).is_err(), "the core statement alone is refused");
            assert!(p.may_change_encryption(&admin, "acme", "key file:/mine", true).is_err(), "so is a key of the operator's");
            assert!(p.may_change_encryption(&admin, "acme", "rotate", true).is_ok(), "a fresh data key under the customer's KEK is not");
            let token = approval::sign(&SEED, "acme", "mode-managed", "", crate::privacy::now_unix() + 300).unwrap();
            let sql = rewrite(&p, &format!("ALTER TENANT acme SET MODE managed APPROVAL '{token}'")).unwrap();
            assert_eq!(sql, vec!["ALTER DATABASE \"acme\" ENCRYPTION NONE".to_string()]);
            assert!(p.may_change_encryption(&admin, "acme", "none", true).is_ok());
            assert!(p.may_change_encryption(&admin, "acme", "none", true).is_err(), "spent");
            assert!(!p.directory().privacy("acme").is_customer());
            // Back to customer-controlled: the operator gives its access up, no approval asked.
            let sql = rewrite(&p, "ALTER TENANT acme SET MODE customer KEY 'file:/keys/acme.kek'").unwrap();
            assert_eq!(sql, vec!["ALTER DATABASE \"acme\" ENCRYPTION KEY 'file:/keys/acme.kek'".to_string()]);
            assert!(p.may_change_encryption(&admin, "acme", "key file:/keys/acme.kek", false).is_ok());
            // No approver registered now: nothing can approve leaving it.
            assert!(rewrite(&p, "ALTER TENANT acme SET MODE managed APPROVAL 'x'").unwrap_err().contains("no approver"));
            // A tenant's own session cannot run any of it.
            let tenant = SessionContext { role: "acme_admin", database: "acme", protocol: "pgwire", superuser: false };
            assert!(p.rewrite_statement(&tenant, "ALTER TENANT acme SET MODE managed").unwrap().is_err());
        }

        #[test]
        fn a_customer_tenant_is_not_restored_as_a_plaintext_branch() {
            let (_t, p) = policy();
            create_customer(&p);
            assert!(rewrite(&p, "RESTORE TENANT acme AS acme2").unwrap_err().contains("customer-controlled"));
        }
    }
}
