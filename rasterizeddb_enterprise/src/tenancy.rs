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
//! - **T10, the Redis port** is refused for customers.
//!
//! The security floor (roles plan R0) holds underneath in every build; this
//! only refuses more.

use std::collections::BTreeMap;

use rasterizeddb_core::core::policy_hooks::{ProcessSurface, SessionContext, TenancyPolicy, TenantLimits};

use crate::EnterpriseConfig;

pub struct StrictTenancy {
    outbound_hosts: Option<Vec<String>>,
    operator_database: String,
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
        if ctx.protocol == "redis" && ctx.database != self.operator_database {
            return Err("the Redis protocol is not offered to tenants in strict tenant mode".to_string());
        }
        Ok(())
    }

    fn may_see_database(&self, ctx: &SessionContext<'_>, name: &str) -> bool {
        name == ctx.database || self.is_process_admin(ctx)
    }

    fn may_use(&self, ctx: &SessionContext<'_>, surface: ProcessSurface) -> Result<(), String> {
        if self.is_process_admin(ctx) {
            return Ok(());
        }
        let what = match surface {
            ProcessSurface::SetConfig => "process-wide settings",
            ProcessSurface::StoragePaths => "server storage paths",
            ProcessSurface::Import => "importing from another server",
            ProcessSurface::CopyFile => "server files and programs",
            ProcessSurface::QueryStats => "other databases' statements and statistics",
            ProcessSurface::Cancel => "other sessions",
            ProcessSurface::Show => "process-wide state",
            ProcessSurface::Databases => "other databases",
        };
        Err(format!(
            "42501: {what} are reserved to the operator in strict tenant mode (database \"{}\")",
            self.operator_database
        ))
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
            return Some(Err(format!(
                "42501: tenant statements are the operator's (a superuser of \"{}\")",
                self.operator_database
            )));
        }
        self.directory.rewrite(sql)
    }

    fn is_process_admin(&self, ctx: &SessionContext<'_>) -> bool {
        ctx.superuser && ctx.database == self.operator_database
    }

    fn checks_statements(&self) -> bool {
        crate::admission::current().locked
            || !self.deny.is_empty() || self.features != crate::gate::ALL || self.directory.has_feature_overrides()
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
        // A locked shard takes no database outside its list, whoever asks:
        // the operator too (a shard deployed for one client).
        if let Some(db) = crate::admission::database_made_by(stmt)
            && !crate::admission::current().admits(&db)
        {
            return Err(crate::admission::refusal(&db));
        }
        if self.is_process_admin(ctx) {
            return Ok(());
        }
        let allowed = self.directory.features(ctx.database).apply(self.features);
        crate::gate::check(&self.deny, allowed, stmt)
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
        // A past point needs the add-on; a copy of now does not.
        let e = p.rewrite_statement(&op, "RESTORE TENANT paid AS x AT '2026-11-28T10:00:00Z'").unwrap();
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
        for s in ["CREATE DATABASE globex", "create branch dev FROM acme", "STANDBY FOLLOW DATABASE globex FROM S3 PREFIX 'shard1/'"] {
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
}
