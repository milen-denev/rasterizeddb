//! The hook traits the dual-licensed crates implement (sharding-plan.md
//! §10, D12): tenancy (`rasterizeddb_enterprise`'s `tenant_isolation`) and
//! placement (`segregation_policies`).
//!
//! **These are GPL and always built.** The engine calls them at fixed
//! points; the default implementations are exactly today's behaviour, so a
//! build without the licensed crates behaves as if the hooks did not exist.
//! A licensed crate installs its implementation once at start-up
//! (`rasterizeddb_server`'s `enterprise` feature); nothing else may.
//!
//! The security floor (roles plan R0) is *not* a hook: it holds in every
//! build. A hook can only refuse more, never admit what the floor refuses.

use std::sync::OnceLock;

/// Who is asking, at the points a tenancy policy is consulted.
#[derive(Clone, Debug)]
pub struct SessionContext<'a> {
    pub role: &'a str,
    pub database: &'a str,
    /// The front end the session came in on (`pgwire`, `native`, `mysql`,
    /// `tds`, `rshard`).
    pub protocol: &'a str,
    pub superuser: bool,
}

/// How a statement came to run as its session's role: what a policy that
/// lets one login do more than the others needs to know beside the role.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Standing {
    /// The role logged in, and the client sent the text.
    Login,
    /// The role was taken on (`SET ROLE`, the owner of a `SECURITY DEFINER`
    /// routine), or the text is a stored one (a routine's body, a trigger's).
    Acting,
}

/// Process-wide surfaces a tenant must not reach in strict tenant mode
/// (sharding-plan.md §4.10, T1–T10).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProcessSurface {
    /// `SET CONFIG` of a process-wide key.
    SetConfig,
    /// `STORAGE …` and other statements naming server paths.
    StoragePaths,
    /// `IMPORT … FROM POSTGRES`.
    Import,
    /// `COPY … TO/FROM` a server file or program.
    CopyFile,
    /// Query statistics and recent statements of other databases.
    QueryStats,
    /// Cancelling another session's statement.
    Cancel,
    /// `SHOW` of process-wide state (config, replication, backups).
    Show,
    /// Creating, dropping or switching databases.
    Databases,
}

/// Per-tenant resource limits; `None` fields are unlimited.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TenantLimits {
    pub max_connections: Option<u32>,
    pub max_bytes: Option<u64>,
    pub statement_timeout_ms: Option<u64>,
}

/// Tenant isolation's hook (module docs). Every method's default is today's
/// behaviour.
pub trait TenancyPolicy: Send + Sync + 'static {
    /// A session is about to open (after authentication).
    fn admit(&self, _ctx: &SessionContext<'_>) -> Result<(), String> {
        Ok(())
    }

    /// Whether `ctx` may see that database `name` exists (catalogue listings,
    /// `\l`, error messages).
    fn may_see_database(&self, _ctx: &SessionContext<'_>, _name: &str) -> bool {
        true
    }

    /// Whether `ctx` may use a process-wide surface.
    fn may_use(&self, _ctx: &SessionContext<'_>, _surface: ProcessSurface) -> Result<(), String> {
        Ok(())
    }

    /// [`TenancyPolicy::may_use`], told how the statement came to run. For a
    /// policy that has an exemption for a login of its own.
    fn may_use_from(&self, ctx: &SessionContext<'_>, surface: ProcessSurface, _standing: Standing) -> Result<(), String> {
        self.may_use(ctx, surface)
    }

    /// Whether `role` is the name the operator's own sessions run under in
    /// every database: no other role of a database may take it.
    fn is_operator_role(&self, _role: &str) -> bool {
        false
    }

    /// The limits for sessions of database `name`.
    fn limits(&self, _database: &str) -> TenantLimits {
        TenantLimits::default()
    }

    /// A statement the policy itself answers (`CREATE TENANT`, `SHOW
    /// TENANTS`, …): `Some(Ok(statements))` to run instead, in order, as the
    /// session; `Some(Err(..))` to refuse; `None` when it is not one.
    fn rewrite_statement(&self, _ctx: &SessionContext<'_>, _sql: &str) -> Option<Result<Vec<String>, String>> {
        None
    }

    /// The statements [`TenancyPolicy::rewrite_statement`] gave for `sql`
    /// have run: all of them (`failed_at` `None`), or up to the one at
    /// `failed_at`, which failed (the rest did not run). What the policy
    /// recorded before they ran is its to keep or take back: a tenant whose
    /// database was never made must not stay in its directory. Returns
    /// statements that undo what the ones before `failed_at` did, run as
    /// the session with their output discarded.
    fn rewrite_finished(&self, _ctx: &SessionContext<'_>, _sql: &str, _failed_at: Option<usize>) -> Vec<String> {
        Vec::new()
    }

    /// Whether the role is a process administrator: may administer the
    /// whole server, not only its own database. Today every superuser is;
    /// the roles plan's R1 `PROCESS ADMIN` attribute narrows it, and strict
    /// tenant mode narrows it further to the default database's.
    fn is_process_admin(&self, ctx: &SessionContext<'_>) -> bool {
        ctx.superuser
    }

    /// Whether `CREATE DATABASE` may take over a directory already on disk
    /// under its name that holds something (T8). The open default does: it
    /// can only be one the catalogue failed to notice. Strict tenant mode
    /// refuses, so a customer's database never opens data it did not write.
    fn may_adopt_directory(&self) -> bool {
        true
    }

    /// Whether the server may open an outbound connection to `host:port`
    /// (T9): a PostgreSQL import's source, an S3 endpoint. Open by default;
    /// a licensed policy holds them to an allowlist.
    fn may_connect(&self, _host: &str, _port: u16) -> Result<(), String> {
        Ok(())
    }

    /// Whether `ctx` may run `stmt` at all: the operator's deny-list and the
    /// features switched off for its database (a hosted service's plan).
    /// Consulted at every statement gate (pgwire, which MySQL, TDS and the
    /// gateway's sessions run through, and native), after the privilege
    /// checks, for every statement a session runs, function bodies
    /// included. `Err` carries `SQLSTATE: message`. Open by default.
    fn check_statement(&self, _ctx: &SessionContext<'_>, _stmt: &str) -> Result<(), String> {
        Ok(())
    }

    /// [`TenancyPolicy::check_statement`], told how the statement came to
    /// run (see [`TenancyPolicy::may_use_from`]).
    fn check_statement_from(&self, ctx: &SessionContext<'_>, stmt: &str, _standing: Standing) -> Result<(), String> {
        self.check_statement(ctx, stmt)
    }

    /// Whether `database` has `feature`, one of those that the finished
    /// definition of a table or a routine tells and a statement's words do
    /// not (`core::feature_gate`). `Err` carries `SQLSTATE: message`.
    fn may_use_feature(&self, _database: &str, _feature: &str) -> Result<(), String> {
        Ok(())
    }

    /// Whether this policy refuses any statement at all: `false` keeps
    /// [`TenancyPolicy::check_statement`] off the statement path.
    fn checks_statements(&self) -> bool {
        false
    }

    /// Whether the backup service takes `database` (a database created with
    /// `CREATE DATABASE`, by name) into its snapshots and archives its log:
    /// a hosted service sells backups per database. Every database by
    /// default; the one at the location itself is always taken.
    fn backs_up(&self, _database: &str) -> bool {
        true
    }

    /// Whether `ctx` (already the server's administrator) may make
    /// `database` customer-controlled or change how it is: `change` is
    /// `create <uri>`, `key <uri>`, `none`, `rotate` or `reopen`
    /// (docs/customer-keys.md §5). A change that would give the operator
    /// the data (back to managed, a key-encryption key of the operator's
    /// choosing) is what a policy holds back for the customer's approval.
    ///
    /// `customer` says whether `database` is customer-controlled now. Without
    /// a policy that can ask the customer, a change that would hand the
    /// operator the data of a customer-controlled database is refused.
    fn may_change_encryption(&self, _ctx: &SessionContext<'_>, _database: &str, change: &str, customer: bool) -> Result<(), String> {
        if customer && (change == "none" || change.starts_with("key ")) {
            return Err(
                "this change would give the operator a customer-controlled database's data, and needs the customer's \
                 approval, which only a tenancy policy can check"
                    .to_string(),
            );
        }
        Ok(())
    }

    /// `ALTER DATABASE database ALTER ROLE role PASSWORD …`: whether `ctx`
    /// (already the server's administrator) may set `role`'s password inside
    /// `database`. `password` is what would be stored: a policy may require
    /// a verifier (`SCRAM-SHA-256$…`) the customer computed, so the operator
    /// never holds the password. Refused for a customer-controlled database
    /// without a policy that can check the customer's approval: a password
    /// the operator sets is the operator's way in.
    fn may_set_password(
        &self,
        _ctx: &SessionContext<'_>,
        _database: &str,
        _role: &str,
        _password: &str,
        customer: bool,
    ) -> Result<(), String> {
        if customer {
            return Err(
                "the operator cannot set a password in a customer-controlled database without the customer's \
                 approval, which only a tenancy policy can check"
                    .to_string(),
            );
        }
        Ok(())
    }
}

/// [`TenancyPolicy::backs_up`]: every database when no policy is installed.
pub fn backs_up(database: &str) -> bool {
    match TENANCY.get() {
        Some(p) => p.backs_up(database),
        None => true,
    }
}

/// The statement-gate check ([`TenancyPolicy::check_statement`]); free when
/// no policy that checks statements is installed.
#[inline]
pub fn check_statement(ctx: &SessionContext<'_>, stmt: &str, standing: Standing) -> Result<(), String> {
    match TENANCY.get() {
        Some(p) if p.checks_statements() => p.check_statement_from(ctx, stmt, standing),
        _ => Ok(()),
    }
}

/// [`TenancyPolicy::may_use_feature`]; free when no policy is installed.
#[inline]
pub fn may_use_feature(database: &str, feature: &str) -> Result<(), String> {
    TENANCY.get().map_or(Ok(()), |p| p.may_use_feature(database, feature))
}

/// Splits a policy refusal `"SQLSTATE: message"` into its code and message
/// (`42501` when it names no code).
pub fn refusal_parts(e: &str) -> (&str, &str) {
    match e.split_once(": ") {
        Some((code, msg)) if code.len() == 5 && code.bytes().all(|b| b.is_ascii_alphanumeric()) => (code, msg),
        _ => ("42501", e),
    }
}

/// Placement's hook: which shards a range or a tenant may live on.
pub trait PlacementPolicy: Send + Sync + 'static {
    /// Whether level-0 blocks `[lo, hi)` may be placed on `shard`, which
    /// carries `labels` (region, hardware, compliance tier). Consulted by
    /// every map edit, move and rebalance.
    fn may_place(&self, _lo: u64, _hi: u64, _shard: u32, _labels: &[String]) -> Result<(), String> {
        Ok(())
    }

    /// Ranges a policy pins where they are: the balancer never moves them.
    fn pinned(&self) -> Vec<(u64, u64)> {
        Vec::new()
    }

    /// Whether this shard hosts per-user-shard role `role` of `database`
    /// (G11): a gateway's pinned session is admitted only then, so a stale
    /// or forged mapping lands nowhere. Nobody is hosted by default.
    fn hosts_pinned_role(&self, _database: &str, _role: &str) -> bool {
        false
    }

    /// `SHARD HOST ROLE 'db' 'role'` (`on`) / `SHARD UNHOST ROLE`: adds a
    /// per-user-shard role to this shard's list, or drops it, and keeps the
    /// list. What a provisioning API sends once it has made the role here.
    fn host_role(&self, _database: &str, _role: &str, _on: bool) -> Result<(), String> {
        Err("hosting a per-user-shard role needs the enterprise server (rasterizeddb_core_enterprise) with pinned_roles_file in its configuration".to_string())
    }
}

/// The process-wide surface an admin-only statement's verb
/// (`pgwire::privileged_statement`) reaches, or `None` for one that
/// administers only the session's own database (role management).
pub fn surface_of_verb(verb: &str) -> Option<ProcessSurface> {
    Some(match verb {
        // Role management, and a table placed on a location or store the
        // server already has (`STORAGE PLACE|MOVE TABLE`), administer only the
        // session's own database.
        // So do the settings its sessions start with.
        "CREATE ROLE" | "ALTER ROLE" | "DROP ROLE" | "STORAGE PLACE" | "ALTER DATABASE" => return None,
        "SET CONFIG" | "SET FILTER" | "KV CONFIG" | "KV SAVE" => ProcessSurface::SetConfig,
        "STORAGE" | "BACKUP" | "RESTORE" | "STANDBY" | "KV FLUSHALL" => ProcessSurface::StoragePaths,
        "IMPORT DATABASE" | "IMPORT" => ProcessSurface::Import,
        "RESET QUERY STATS" | "SHOW BRANCH DIFF" => ProcessSurface::QueryStats,
        // They change what the process replicates and which rows it owns.
        "REPLICATION" | "SHARD" => ProcessSurface::SetConfig,
        _ => ProcessSurface::Databases,
    })
}

/// The tenancy check for an admin-only statement that already passed the
/// superuser check: `Err` with the refusal when the policy reserves its
/// surface to process administrators.
pub fn check_privileged(ctx: &SessionContext<'_>, verb: &str, standing: Standing) -> Result<(), String> {
    match surface_of_verb(verb) {
        Some(surface) => tenancy().may_use_from(ctx, surface, standing),
        None => Ok(()),
    }
}

/// The process-wide surface a `SHOW` reads, when it reads one (T2, T4):
/// other sessions' statements and statistics, or the server's own state.
pub fn surface_of_show(stmt: &str) -> Option<ProcessSurface> {
    // Read as the parser reads it, which drops comments and the closing `;`:
    // `SHOW/**/BACKUPS;` lists the backups too. Only the leading words
    // decide, and no `SHOW` is long, so nothing longer is copied.
    let trimmed = stmt.trim_start_matches(|c: char| c == ';' || c.is_whitespace());
    let commented = trimmed.starts_with("--") || trimmed.starts_with("/*");
    if !commented && !trimmed.get(..4).is_some_and(|w| w.eq_ignore_ascii_case("SHOW")) {
        return None;
    }
    let clean = if trimmed.contains("--") || trimmed.contains("/*") {
        std::borrow::Cow::Owned(crate::core::rql::lexer_s1::strip_sql_comments(trimmed))
    } else {
        std::borrow::Cow::Borrowed(trimmed)
    };
    let words: Vec<String> = clean
        .split(|c: char| c == ';' || c.is_whitespace())
        .filter(|w| !w.is_empty())
        .take(3)
        .map(str::to_ascii_uppercase)
        .collect();
    let words: Vec<&str> = words.iter().map(String::as_str).collect();
    match words.as_slice() {
        // The stores of the session's own database (a tenant's, which the
        // operator defined): its to read, never its to change.
        ["SHOW", "STORAGE", "STORES"] => None,
        ["SHOW", "QUERIES", ..] | ["SHOW", "QUERY", "STATS", ..] | ["SHOW", "RECENT", ..] => Some(ProcessSurface::QueryStats),
        // The filter's settings, thread counts and hit counters are one set
        // for the process, and its reader takes any word that starts so.
        ["SHOW", word, ..] if word.starts_with("FILTER") => Some(ProcessSurface::Show),
        ["SHOW", "BACKUP", ..]
        // Every database's backups, by key; the marks of the whole server's.
        | ["SHOW", "BACKUPS", ..]
        | ["SHOW", "CLUSTER", ..]
        | ["SHOW", "STANDBY", ..]
        | ["SHOW", "REPLICATION", ..]
        | ["SHOW", "STORAGE", ..]
        | ["SHOW", "CONFIG", ..]
        | ["SHOW", "SHARDS", ..]
        | ["SHOW", "SHARD", ..]
        | ["SHOW", "BRANCHES", ..] => Some(ProcessSurface::Show),
        _ => None,
    }
}

/// The tenancy check for a process-wide `SHOW` (see [`surface_of_show`]).
pub fn check_show(ctx: &SessionContext<'_>, stmt: &str) -> Result<(), String> {
    match surface_of_show(stmt) {
        Some(surface) => tenancy().may_use(ctx, surface),
        None => Ok(()),
    }
}

/// Whether the session this statement runs for may use `surface`, for the
/// readers that answer after the front end's own checks and have only the
/// database at hand. Always, without a tenancy policy. With one, a statement
/// no session is known for (`cancel::viewer`) may not.
pub fn session_may_use(database: &str, surface: ProcessSurface) -> bool {
    !installed()
        // (The viewer is who logged in, whatever role the session acts as.)
        || viewer_may(crate::core::cancel::viewer(), database, |ctx| {
            tenancy().may_use_from(ctx, surface, Standing::Login).is_ok()
        })
}

/// Whether a tenancy policy holds `ctx` to its own database: there is one,
/// and it does not make `ctx` an administrator of the process. A superuser
/// so held administers that database's data, not who else is a superuser.
pub fn held_to_its_database(ctx: &SessionContext<'_>) -> bool {
    held_by(TENANCY.get().map(|p| p.as_ref()), ctx)
}

fn held_by(policy: Option<&dyn TenancyPolicy>, ctx: &SessionContext<'_>) -> bool {
    policy.is_some_and(|p| !p.is_process_admin(ctx))
}

/// Whether `ctx` sees and acts on the sessions and statements of every
/// database: a superuser no tenancy policy holds to its own.
pub fn sees_every_database(ctx: &SessionContext<'_>) -> bool {
    ctx.superuser && !held_to_its_database(ctx)
}

/// Whether `ctx` speaks for the server's operator where a statement asks for
/// it (a ledger's anchor, a vault's key provider, a legal hold): any
/// superuser without a tenancy policy; with one, an administrator of the
/// process, or the operator's own login in a database it holds.
pub fn speaks_for_the_operator(ctx: &SessionContext<'_>, standing: Standing) -> bool {
    speaks_under(TENANCY.get().map(|p| p.as_ref()), ctx, standing)
}

fn speaks_under(policy: Option<&dyn TenancyPolicy>, ctx: &SessionContext<'_>, standing: Standing) -> bool {
    ctx.superuser
        && policy.is_none_or(|p| p.is_process_admin(ctx) || (standing == Standing::Login && p.is_operator_role(ctx.role)))
}

/// Whether the session this statement runs for administers the process (see
/// [`session_may_use`] for the cases without a policy or a session).
pub fn session_is_process_admin(database: &str) -> bool {
    !installed() || viewer_may(crate::core::cancel::viewer(), database, |ctx| tenancy().is_process_admin(ctx))
}

fn viewer_may(
    viewer: Option<crate::core::cancel::Viewer>,
    database: &str,
    allowed: impl FnOnce(&SessionContext<'_>) -> bool,
) -> bool {
    viewer.is_some_and(|v| {
        allowed(&SessionContext { role: &v.user, database, protocol: "session", superuser: v.superuser })
    })
}

/// The databases of `names` that `ctx` may see exist (T3).
pub fn visible_databases(ctx: &SessionContext<'_>, names: Vec<String>) -> Vec<String> {
    let policy = tenancy();
    names.into_iter().filter(|n| policy.may_see_database(ctx, n)).collect()
}

/// The operator's (default) database: each catalogue's open records its
/// own. A server opens one catalogue; a process that opens several (a test
/// binary) admits each one's default, rather than whichever opened first.
static OPERATOR_DB: std::sync::RwLock<Vec<String>> = std::sync::RwLock::new(Vec::new());

pub fn set_operator_database(name: &str) {
    let mut names = OPERATOR_DB.write().unwrap_or_else(|e| e.into_inner());
    if !names.iter().any(|n| n == name) {
        names.push(name.to_string());
    }
}

fn is_operator_database(name: &str) -> bool {
    let names = OPERATOR_DB.read().unwrap_or_else(|e| e.into_inner());
    names.is_empty() || names.iter().any(|n| n == name)
}

fn operator_database_shown() -> String {
    OPERATOR_DB.read().unwrap_or_else(|e| e.into_inner()).first().cloned().unwrap_or_else(|| "default".to_string())
}

/// The GPL default: the roles plan's process-admin rule (R1). Only a
/// superuser of the operator's (default) database administers the process;
/// a superuser of any other database administers that database alone.
struct Open;
impl TenancyPolicy for Open {
    fn is_process_admin(&self, ctx: &SessionContext<'_>) -> bool {
        ctx.superuser && is_operator_database(ctx.database)
    }

    fn may_use(&self, ctx: &SessionContext<'_>, surface: ProcessSurface) -> Result<(), String> {
        // Statistics, SHOWs and cancelling stay as they are by default;
        // what changes the process is the operator's.
        let process_wide = matches!(
            surface,
            ProcessSurface::SetConfig | ProcessSurface::StoragePaths | ProcessSurface::Import | ProcessSurface::Databases
        );
        if !process_wide || self.is_process_admin(ctx) {
            return Ok(());
        }
        Err(format!(
            "42501: permission denied: administering the server needs a superuser of the \"{}\" database",
            operator_database_shown()
        ))
    }
}
impl PlacementPolicy for Open {}

static TENANCY: OnceLock<Box<dyn TenancyPolicy>> = OnceLock::new();
static PLACEMENT: OnceLock<Box<dyn PlacementPolicy>> = OnceLock::new();

/// Installs the tenancy policy; once per process, before the first session.
pub fn install_tenancy(policy: Box<dyn TenancyPolicy>) -> Result<(), String> {
    TENANCY.set(policy).map_err(|_| "a tenancy policy is already installed".to_string())
}

/// Installs the placement policy; once per process.
pub fn install_placement(policy: Box<dyn PlacementPolicy>) -> Result<(), String> {
    PLACEMENT.set(policy).map_err(|_| "a placement policy is already installed".to_string())
}

/// Whether a licensed tenancy policy is installed (strict tenant mode).
pub fn installed() -> bool {
    TENANCY.get().is_some()
}

/// The tenancy policy in force.
pub fn tenancy() -> &'static dyn TenancyPolicy {
    match TENANCY.get() {
        Some(p) => p.as_ref(),
        None => &Open,
    }
}

/// The placement policy in force.
pub fn placement() -> &'static dyn PlacementPolicy {
    match PLACEMENT.get() {
        Some(p) => p.as_ref(),
        None => &Open,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_show_of_the_process_is_known_however_it_is_written() {
        for stmt in [
            "SHOW BACKUPS",
            "show backups;",
            "SHOW BACKUPS FROM 'x'",
            "SHOW/**/BACKUPS",
            "-- mine\nSHOW BACKUPS",
            "/* a */ SHOW /* b */ FILTER",
            "SHOW FILTER",
            "SHOW FILTER STATS",
            "SHOW FILTER;",
            "SHOW FILTERS",
            "SHOW STANDBY",
            "SHOW CONFIG;",
            "SHOW BACKUP STATUS",
            "SHOW CLUSTER MARKS",
            "SHOW CLUSTER PREPARED",
            "SHOW STORAGE",
            "SHOW STORAGE LOCATIONS",
        ] {
            assert_eq!(surface_of_show(stmt), Some(ProcessSurface::Show), "{stmt}");
        }
        for stmt in ["SHOW QUERIES", "SHOW QUERIES;", "SHOW/**/QUERY/**/STATS", "SHOW RECENT QUERIES"] {
            assert_eq!(surface_of_show(stmt), Some(ProcessSurface::QueryStats), "{stmt}");
        }
        // The session's own database's.
        for stmt in [
            "SHOW STATS",
            "SHOW TABLES",
            "SHOW TABLE STATS filter",
            "SHOW COLUMNS FROM backups",
            "SHOW STORAGE STORES;",
            "SELECT 'SHOW BACKUPS'",
            "",
            "é",
        ] {
            assert_eq!(surface_of_show(stmt), None, "{stmt}");
        }
    }

    /// Says who administers the process, and the operator's role, alone.
    struct Hosted;
    impl TenancyPolicy for Hosted {
        fn is_process_admin(&self, ctx: &SessionContext<'_>) -> bool {
            ctx.superuser && ctx.database == "ops"
        }
        fn is_operator_role(&self, role: &str) -> bool {
            role == "operator"
        }
    }

    #[test]
    fn a_policy_holds_a_superuser_to_its_own_database() {
        let ctx = |role, database, superuser| SessionContext { role, database, protocol: "pgwire", superuser };
        assert!(!held_by(None, &ctx("root", "shop", true)), "no policy holds nobody");
        assert!(!held_by(Some(&Hosted), &ctx("root", "ops", true)));
        assert!(held_by(Some(&Hosted), &ctx("root", "shop", true)));
        assert!(held_by(Some(&Hosted), &ctx("operator", "shop", true)));
        assert!(held_by(Some(&Hosted), &ctx("app", "ops", false)));
    }

    #[test]
    fn only_the_operator_s_login_speaks_for_it() {
        let ctx = |role, database, superuser| SessionContext { role, database, protocol: "pgwire", superuser };
        for standing in [Standing::Login, Standing::Acting] {
            assert!(speaks_under(None, &ctx("root", "shop", true), standing), "no policy: any superuser");
            assert!(!speaks_under(None, &ctx("app", "shop", false), standing));
            assert!(speaks_under(Some(&Hosted), &ctx("root", "ops", true), standing));
            assert!(!speaks_under(Some(&Hosted), &ctx("root", "shop", true), standing));
            assert!(!speaks_under(Some(&Hosted), &ctx("operator", "shop", false), standing));
        }
        assert!(speaks_under(Some(&Hosted), &ctx("operator", "shop", true), Standing::Login));
        assert!(!speaks_under(Some(&Hosted), &ctx("operator", "shop", true), Standing::Acting));
    }

    /// A policy that knows nothing of standings answers as it did.
    #[test]
    fn a_policy_with_no_exemption_answers_every_standing_alike() {
        struct Plain;
        impl TenancyPolicy for Plain {
            fn may_use(&self, _: &SessionContext<'_>, _: ProcessSurface) -> Result<(), String> {
                Err("no".to_string())
            }
            fn check_statement(&self, _: &SessionContext<'_>, stmt: &str) -> Result<(), String> {
                if stmt == "BACKUP" { Err("no".to_string()) } else { Ok(()) }
            }
        }
        let ctx = SessionContext { role: "r", database: "d", protocol: "pgwire", superuser: true };
        for standing in [Standing::Login, Standing::Acting] {
            assert!(Plain.may_use_from(&ctx, ProcessSurface::Show, standing).is_err());
            assert!(Plain.check_statement_from(&ctx, "BACKUP", standing).is_err());
            assert!(Plain.check_statement_from(&ctx, "SELECT 1", standing).is_ok());
        }
        assert!(!Plain.is_operator_role("r"));
    }

    #[test]
    fn a_statement_with_no_session_is_nobody_special() {
        assert!(!viewer_may(None, "a", |_| true));
        let viewer = |superuser| Some(crate::core::cancel::Viewer { user: "app".into(), superuser });
        assert!(!viewer_may(viewer(false), "a", |ctx| ctx.superuser));
        assert!(viewer_may(viewer(true), "a", |ctx| ctx.superuser && ctx.database == "a"));
    }
}
