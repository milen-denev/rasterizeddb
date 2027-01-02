//! Storage quotas per database (sharding-plan.md §4.10, T7): a tenant whose
//! database holds more than its limit has its writes refused with `53100`,
//! while its reads go on and so do the statements that give space back.
//!
//! **The policy is a hook; the enforcement is here.** What a database may
//! hold is [`TenancyPolicy::limits`]'s `max_bytes`, which the licensed
//! tenancy crate answers (`CREATE TENANT … LIMITS (storage = '20GB')`).
//! A server with no such policy installed measures nothing, and a database
//! without a limit is never measured nor refused.
//!
//! **What counts** is one measure with the other limits'
//! ([`crate::core::tenant_limits::stored_bytes`]): every file of every
//! relation of the database, dead row versions and indexes included, less
//! what a VACUUM freed in them for new rows (files do not shrink, so DELETE
//! and then VACUUM would otherwise never let a tenant write again), and its
//! broker's topics. Not the write-ahead log, which the server sizes and cuts
//! itself.
//!
//! **The check on the write path is one atomic load** while no database is
//! over its limit. Sizes are sampled in the background ([`run`]), once a
//! second, or less often when a round takes long (a round is at most a
//! twentieth of the time). A tenant can therefore pass its limit by what it
//! writes in about a second, or in one statement: a statement is checked
//! before it runs, a `COPY` also at every batch. The limit is a bound on
//! growth, not an allocation.
//!
//! **What is refused, and what never is,** is the write floor's list
//! ([`crate::core::write_floor`]): INSERT, UPDATE, COPY FROM, CREATE TABLE,
//! CREATE INDEX and ADD COLUMN are refused; DELETE, DROP, TRUNCATE and
//! VACUUM run; and what a peer or the Raft log committed is applied, since
//! refusing it would fork the replica. Each member of a Raft group measures
//! its own copy, and only the leader takes the writes.
//!
//! A tenant spread over several shards has its limit on each: a shard
//! knows only what it holds.
//!
//! `--tenant-quotas off` turns enforcement and measuring off.
//!
//! [`TenancyPolicy::limits`]: crate::core::policy_hooks::TenancyPolicy::limits

use std::collections::BTreeMap;
use std::sync::RwLock;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use crate::core::database::Database;
use crate::core::database::catalog::DatabaseCatalog;

/// One limited database, as last measured.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Usage {
    pub database: String,
    pub used: u64,
    pub limit: u64,
    /// Writes refused since start.
    pub refusals: u64,
    /// The log said it is over.
    logged_over: bool,
}

impl Usage {
    pub fn over(&self) -> bool {
        self.used >= self.limit
    }
}

static ENABLED: AtomicBool = AtomicBool::new(true);
/// How many databases are over their limit: 0 keeps every write path to
/// their one load.
static OVER: AtomicU64 = AtomicU64::new(0);
static USAGE: RwLock<BTreeMap<String, Usage>> = RwLock::new(BTreeMap::new());

/// `--tenant-quotas`.
pub fn set_enabled(on: bool) {
    ENABLED.store(on, Ordering::Relaxed);
}

pub fn enabled() -> bool {
    ENABLED.load(Ordering::Relaxed)
}

/// Every limited database, by name; empty when quotas are off.
pub fn usage() -> Vec<Usage> {
    USAGE.read().unwrap().values().cloned().collect()
}

/// `database`'s last measurement; `None` when it has no limit, or has not
/// been measured since it was given one.
pub fn usage_of(database: &str) -> Option<Usage> {
    USAGE.read().unwrap().get(database).cloned()
}

/// Whether `database` is over its limit, for the running session: a
/// superuser there is the operator, who set the limit and is not held to it
/// (`tenant_limits::refused_here`). One atomic load while none is.
#[inline]
pub fn is_over(database: &Database) -> bool {
    OVER.load(Ordering::Relaxed) != 0
        && !crate::core::cancel::viewer().is_some_and(|v| v.superuser)
        && over_now(&database.name)
}

#[cold]
fn over_now(name: &str) -> bool {
    if !USAGE.read().unwrap().get(name).is_some_and(Usage::over) {
        return false;
    }
    // A limit raised since the last round holds at once.
    let limit = crate::core::policy_hooks::tenancy().limits(name).max_bytes;
    let mut usage = USAGE.write().unwrap();
    match (limit, usage.get_mut(name)) {
        (Some(limit), Some(u)) => u.limit = limit,
        (None, _) => {
            usage.remove(name);
        }
        _ => {}
    }
    let over = usage.get(name).is_some_and(Usage::over);
    recount(&usage);
    over
}

fn recount(usage: &BTreeMap<String, Usage>) {
    OVER.store(usage.values().filter(|u| u.over()).count() as u64, Ordering::Relaxed);
}

/// The refusal's text, led by `53100`; counts the refusal.
pub fn refusal(database: &Database) -> String {
    let mut usage = USAGE.write().unwrap();
    let (used, limit) = match usage.get_mut(&database.name) {
        Some(u) => {
            u.refusals += 1;
            (u.used, u.limit)
        }
        None => (0, 0),
    };
    format!(
        "53100: database \"{}\" is over its storage limit: {} of {} used; reads continue. DELETE and then VACUUM \
         make room for new rows, and DROP TABLE, TRUNCATE and VACUUM FULL give space back",
        database.name,
        crate::core::write_floor::human(used),
        crate::core::write_floor::human(limit)
    )
}

/// What the names of the MySQL and SQL Server front ends' session tables
/// begin with (`sqlcompat`, which a build may leave out).
pub(crate) const CLIENT_TEMP_PREFIX: &str = "__rdb_tmp_";

/// Whether a write to `table` goes on over the limit: the server's own
/// tables (a role's password, a privilege) and a statement's temporary
/// ones, in memory and gone with it. A session's `CREATE TEMP TABLE` is on
/// disk and counts.
pub fn exempt_table(table: &str) -> bool {
    let bare = table.trim_matches('"');
    bare == crate::auth::ROLE_TABLE
        || bare.starts_with(crate::core::rql::cte::TEMP_TABLE_PREFIX)
        || bare.starts_with(crate::core::rql::catalog_views::TEMP_PREFIX)
        || (bare.starts_with("__rdb_") && !bare.starts_with(CLIENT_TEMP_PREFIX))
}

/// [`exempt_table`] for the table an `UPDATE` statement writes.
pub fn exempt_update(sql: &str) -> bool {
    let mut words = sql.split_whitespace().skip(1);
    let target = match words.next() {
        Some(w) if w.eq_ignore_ascii_case("only") => words.next(),
        w => w,
    };
    target.is_some_and(exempt_table)
}

/// Whether the `CREATE TABLE` statement `sql` makes one of the server's own
/// tables: the first comment or function of a database makes the table that
/// keeps it. (No client's statement may name one.)
pub fn exempt_create(sql: &str) -> bool {
    use crate::core::rql::views::{TableDdl, table_ddl};
    matches!(table_ddl(sql), Some(TableDdl::Create { name, .. }) if name.starts_with("__rdb_") && !name.starts_with(CLIENT_TEMP_PREFIX))
}

/// Whether `query` writes a table that goes on over the limit
/// ([`exempt_table`]). Asked too where the other measure of the same limit
/// refuses (`tenant_limits`, through the write floor), but not below the
/// disk's floor, which holds for every table.
pub fn exempt_write(query: &crate::core::rql::lexer_s1::QueryPurpose) -> bool {
    use crate::core::rql::lexer_s1::QueryPurpose;
    match query {
        QueryPurpose::InsertRow(d) => exempt_table(&d.table_name),
        QueryPurpose::UpdateRow(sql) => exempt_update(sql),
        QueryPurpose::CreateTable(sql) => exempt_create(sql),
        _ => false,
    }
}

/// Records one measurement; returns whether the database went over or came
/// back, for the log.
pub(crate) fn record(name: &str, used: u64, limit: u64) {
    let mut usage = USAGE.write().unwrap();
    let u = usage.entry(name.to_string()).or_insert(Usage { database: name.to_string(), used: 0, limit, refusals: 0, logged_over: false });
    let was = u.logged_over;
    u.used = used;
    u.limit = limit;
    let over = u.over();
    u.logged_over = over;
    recount(&usage);
    drop(usage);
    if over != was {
        let (used, limit) = (crate::core::write_floor::human(used), crate::core::write_floor::human(limit));
        if over {
            log::warn!("database \"{name}\" holds {used} of its {limit}: its writes are refused until it gives space back");
        } else {
            log::info!("database \"{name}\" holds {used} of its {limit} again: its writes are taken");
        }
    }
}

/// One round: every database with a limit measured, every other forgotten.
pub async fn measure(catalog: &DatabaseCatalog) {
    let policy = crate::core::policy_hooks::tenancy();
    let mut limited = Vec::new();
    for name in catalog.names() {
        let Some(limit) = policy.limits(&name).max_bytes else { continue };
        // Held only while it is measured: a database being dropped must not
        // wait on this.
        let Some(database) = catalog.get(&name) else { continue };
        let used = crate::core::tenant_limits::stored_bytes(&database).await;
        drop(database);
        record(&name, used, limit);
        limited.push(name);
    }
    let mut usage = USAGE.write().unwrap();
    usage.retain(|name, _| limited.contains(name));
    recount(&usage);
}

/// Measures for as long as the process runs: the served catalogue lives that
/// long (`catalog::register_served`). Started once by the server when a
/// tenancy policy is installed.
pub async fn run(catalog: rclite::Arc<DatabaseCatalog>) {
    loop {
        let began = Instant::now();
        measure(&catalog).await;
        tokio::time::sleep((began.elapsed() * 20).max(Duration::from_secs(1))).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_measurement_puts_a_database_over_and_back() {
        // No test database has this name: the state is the process's.
        let name = "quota_unit_only";
        record(name, 10, 100);
        assert!(!usage_of(name).unwrap().over());
        record(name, 100, 100);
        assert!(usage_of(name).unwrap().over(), "at the limit is full");
        assert!(OVER.load(Ordering::Relaxed) >= 1);
        // The limit it was given is gone (no policy here): taken at once.
        assert!(!over_now(name));
        assert_eq!(usage_of(name), None);
    }

    #[test]
    fn the_servers_own_tables_are_exempt() {
        assert!(exempt_table("__rdb_privileges"));
        assert!(exempt_table(crate::auth::ROLE_TABLE));
        assert!(!exempt_table("orders"));
        assert!(!exempt_table("\"orders\""));
        assert!(exempt_update("UPDATE __rdb_privileges SET a = 1"));
        assert!(!exempt_update("UPDATE ONLY orders SET note = '__rdb_privileges'"));
        assert!(exempt_create("CREATE TABLE IF NOT EXISTS __rdb_acl (id TEXT PRIMARY KEY)"));
        for sql in ["CREATE TABLE orders (id INT)", "CREATE TABLE __rdb_tmp_my_1_t (id INT)", "CREATE TABLE __cte_tmp_1_t (id INT)"] {
            assert!(!exempt_create(sql), "{sql}");
        }
    }
}
