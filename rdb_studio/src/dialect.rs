//! The two vocabularies, behind one interface.
//!
//! Every screen asks for the same six things — database stats, table stats, a
//! table list, a column list, the schema map, the configuration — and gets back
//! the same [`crate::model`] types. What differs is the SQL sent and, for
//! PostgreSQL, quite a lot of arithmetic to make `pg_catalog` produce the same
//! columns.
//!
//! # Why the column names are identical on both sides
//!
//! The parsing below is written once and shared. The alternative — a parser per
//! dialect — means every new metric is added in two places and the screens grow
//! branches on which server they are talking to. Making the *SQL* responsible
//! for producing `(metric, value, detail)` keeps the branch at the edge, where
//! it is one string constant.
//!
//! # What PostgreSQL cannot answer
//!
//! Two figures have no equivalent and are marked rather than faked:
//!
//! - **`reclaimable_bytes`** is estimated from `n_dead_tup` against the table's
//!   average row width. PostgreSQL does not track dead bytes, only dead tuples,
//!   and an estimate labelled as one is more use than a zero.
//! - **`filters_ready`** describes RasterizedDB's own index catching up with
//!   the rows. Nothing in PostgreSQL is ever behind in that sense, so it reads
//!   `true`.
//!
//! The activity page adds a third case, and a sharper one: PostgreSQL keeps no
//! statement *history*. `pg_stat_activity` reports what each backend is
//! executing right now, which is a different question with the same shape, so
//! the page renders it under a different heading — see
//! [`recent_statements_label`] — and the columns it genuinely cannot answer
//! come back empty rather than zero.

use crate::model::{
    BrokerBinding, BrokerCreateKind, BrokerExchange, BrokerForm, BrokerPublishForm, BrokerQueue, BrokerReadForm,
    BrokerSubscription, BrokerTopic,
    BackupEntry, BackupMark, BranchDiffRow, BranchForm, BranchInfo, BranchPointKind, ColumnInfo,
    ConfigEntry, DatabaseInfo, Flavor, KvStore, Grid, IndexInfo, IndexOwner, MergePolicy, PartitionInfo,
    PeerStatus, Relationship, RestoreReport, RebalanceStep, RestoreTarget, ReplicationSlot, Publication, StartupProfile, VerifyRow, DeclaredPartition, RoleInfo, ShardInfo, ShardsSnapshot, Stat,
    DatabaseQuota, ShardClock, ShardMember, ShardSplit,
    StatementRecord, StatementShape, StorageLocation, TableInfo, TableLoad, TablePlacement,
};

// ---------------------------------------------------------------------------
// The statements
// ---------------------------------------------------------------------------

/// What to send for the whole-database statistics.
pub fn database_stats_sql(flavor: Flavor) -> &'static str {
    match flavor {
        Flavor::Rasterized => "SHOW DATABASE STATS",
        Flavor::Postgres => PG_DATABASE_STATS,
    }
}

/// What to send for the table list.
pub fn tables_sql(flavor: Flavor) -> &'static str {
    match flavor {
        Flavor::Rasterized => "SHOW TABLES",
        Flavor::Postgres => PG_TABLES,
    }
}

/// What to send for one table's statistics.
pub fn table_stats_sql(flavor: Flavor, table: &str) -> String {
    match flavor {
        Flavor::Rasterized => format!("SHOW TABLE STATS {}", quote_ident(table)),
        Flavor::Postgres => PG_TABLE_STATS.replace("$TABLE$", &quote_literal(table)),
    }
}

/// What to send for one table's columns.
pub fn columns_sql(flavor: Flavor, table: &str) -> String {
    match flavor {
        Flavor::Rasterized => format!("SHOW COLUMNS FROM {}", quote_ident(table)),
        Flavor::Postgres => PG_COLUMNS.replace("$TABLE$", &quote_literal(table)),
    }
}

/// What to send for one table's indexes.
///
/// Both engines answer `pg_indexes`, and both print each index as the
/// `CREATE INDEX` that would make it, so the list is one parser over one
/// shape. Each also says which constraint owns each index, through
/// `pg_constraint` (`constraint_type`): a `CREATE UNIQUE INDEX` is an index,
/// dropped by `DROP INDEX`, and a `UNIQUE` constraint's index goes with
/// `DROP CONSTRAINT`; each refuses the other's statement (42704, 2BP01).
/// RasterizedDB tells the two apart since its unique keys record how they
/// were made; before that, `pg_constraint` lists every unique key, which is
/// what that server's `DROP CONSTRAINT` drops.
pub fn indexes_sql(flavor: Flavor, table: &str) -> String {
    match flavor {
        Flavor::Rasterized => RDB_INDEXES.replace("$TABLE$", &quote_literal(table)),
        Flavor::Postgres => PG_INDEXES.replace("$TABLE$", &quote_literal(table)),
    }
}

/// What to send for one table's indexes when [`indexes_sql`] fails: a
/// RasterizedDB server that cannot answer the join reads `pg_indexes` alone,
/// and [`parse_indexes`] works the owner out from the definition, as it
/// always did there. `None` for PostgreSQL, whose query is its own catalogue.
pub fn indexes_fallback_sql(flavor: Flavor, table: &str) -> Option<String> {
    match flavor {
        Flavor::Rasterized => Some(format!(
            "SELECT indexname, indexdef FROM pg_indexes WHERE tablename = {}",
            quote_literal(table)
        )),
        Flavor::Postgres => None,
    }
}

/// What to send for a partitioned table's partitions. RasterizedDB only: a
/// PostgreSQL partitioned table's children are tables of their own, and are
/// listed as such.
pub fn partitions_sql(table: &str) -> String {
    format!("SHOW PARTITIONS {}", quote_ident(table))
}

/// RasterizedDB's audit of one table's indexes against its rows.
pub fn index_check_sql(table: &str) -> String {
    format!("SELECT rdb_index_check({})", quote_literal(table))
}

/// Removes an index. Only for [`IndexOwner::Declared`]: an index a constraint
/// owns goes with the constraint, and both servers refuse `DROP INDEX` of one
/// (RasterizedDB from fc3849c; before it, it answered success and kept it).
pub fn drop_index_sql(index: &str) -> String {
    format!("DROP INDEX {}", quote_ident(index))
}

/// Removes a `UNIQUE` or `PRIMARY KEY` constraint and the index it brought.
pub fn drop_constraint_sql(table: &str, constraint: &str) -> String {
    format!(
        "ALTER TABLE {} DROP CONSTRAINT {}",
        quote_ident(table),
        quote_ident(constraint)
    )
}

/// What to send for the relationship graph.
pub fn schema_map_sql(flavor: Flavor) -> &'static str {
    match flavor {
        Flavor::Rasterized => "SHOW SCHEMA MAP",
        Flavor::Postgres => PG_SCHEMA_MAP,
    }
}

// ---------------------------------------------------------------------------
// The key/value store (RasterizedDB's `KV` commands)
// ---------------------------------------------------------------------------

/// One page of the store's keys matching `pattern` (Redis glob), from
/// `cursor`.
pub fn kv_scan_sql(cursor: &str, pattern: &str, count: u32) -> String {
    let cursor = if cursor.bytes().all(|b| b.is_ascii_digit()) && !cursor.is_empty() {
        cursor
    } else {
        "0"
    };
    let pattern = if pattern.trim().is_empty() { "*" } else { pattern };
    format!("KV SCAN {} MATCH {} COUNT {}", cursor, quote_literal(pattern), count)
}

/// A SCAN page: the cursor to continue from (`None` when the scan is done)
/// and its keys. A page that matched nothing still says where to go on, as a
/// row whose key is NULL.
pub fn parse_kv_scan(grid: &Grid) -> (Option<String>, Vec<String>) {
    let cursor = grid
        .value(0, "cursor")
        .map(str::to_string)
        .filter(|c| c != "0");
    let keys = (0..grid.rows.len())
        .filter_map(|row| grid.value(row, "key").map(str::to_string))
        .collect();
    (cursor, keys)
}

/// The statement that reads a key's value, by its type; `None` for a type
/// this console does not show. Long collections are read in part.
pub fn kv_value_sql(kind: &str, key: &str) -> Option<String> {
    let key = quote_literal(key);
    Some(match kind {
        "string" => format!("KV GET {key}"),
        "hash" => format!("KV HGETALL {key}"),
        "list" => format!("KV LRANGE {key} 0 {}", KV_SHOWN - 1),
        "set" => format!("KV SMEMBERS {key}"),
        "zset" => format!("KV ZRANGE {key} 0 {} WITHSCORES", KV_SHOWN - 1),
        _ => return None,
    })
}

/// How many items of a list or sorted set are shown.
pub const KV_SHOWN: usize = 500;

/// A key's type and time to live, in one request.
pub fn kv_describe_sql(key: &str) -> String {
    let key = quote_literal(key);
    format!("KV TYPE {key}; KV TTL {key}")
}

// ---------------------------------------------------------------------------
// Roles
// ---------------------------------------------------------------------------

/// The roles, without their password hashes: a console has no use for them,
/// and a hash on screen is a hash in a screenshot.
pub fn roles_sql(flavor: Flavor) -> &'static str {
    match flavor {
        // `pg_roles`, as on PostgreSQL: the role catalogue itself is no
        // client's to read (it holds the verifiers), and `pg_roles` has
        // every attribute.
        Flavor::Rasterized => {
            "SELECT rolname AS name, rolcanlogin AS can_login, rolsuper AS is_superuser, \
             rolcreatedb AS create_db, rolcreaterole AS create_role, rolbypassrls AS bypass_rls, \
             rolconnlimit AS conn_limit, rolvaliduntil AS valid_until FROM pg_roles ORDER BY rolname"
        }
        // The predefined `pg_*` roles are PostgreSQL's own and cannot be
        // dropped or logged in as.
        Flavor::Postgres => {
            "SELECT rolname AS name, rolcanlogin AS can_login, rolsuper AS is_superuser, \
             rolcreatedb AS create_db, rolcreaterole AS create_role, rolbypassrls AS bypass_rls, \
             rolconnlimit AS conn_limit, rolvaliduntil AS valid_until \
             FROM pg_roles WHERE rolname NOT LIKE 'pg\\_%' ORDER BY rolname"
        }
    }
}

/// Every membership, `(member, role)`, on both servers.
pub fn memberships_sql() -> &'static str {
    "SELECT m.rolname AS member, g.rolname AS role FROM pg_auth_members a \
     JOIN pg_roles m ON m.oid = a.member JOIN pg_roles g ON g.oid = a.roleid"
}

/// `roles` with the memberships [`memberships_sql`] listed filled in.
pub fn add_memberships(mut roles: Vec<RoleInfo>, grid: &Grid) -> Vec<RoleInfo> {
    for row in 0..grid.rows.len() {
        let (Some(member), Some(role)) = (grid.value(row, "member"), grid.value(row, "role")) else { continue };
        if let Some(r) = roles.iter_mut().find(|r| r.name == member) {
            r.member_of.push(role.to_string());
        }
    }
    for r in &mut roles {
        r.member_of.sort();
    }
    roles
}

pub fn parse_roles(grid: &Grid) -> Vec<RoleInfo> {
    (0..grid.rows.len())
        .filter_map(|row| {
            Some(RoleInfo {
                name: grid.value(row, "name")?.to_string(),
                can_login: grid.flag(row, "can_login").unwrap_or(false),
                superuser: grid.flag(row, "is_superuser").unwrap_or(false),
                create_db: grid.flag(row, "create_db").unwrap_or(false),
                create_role: grid.flag(row, "create_role").unwrap_or(false),
                bypass_rls: grid.flag(row, "bypass_rls").unwrap_or(false),
                conn_limit: grid.value(row, "conn_limit").and_then(|v| v.trim().parse().ok()).unwrap_or(-1),
                valid_until: grid.value(row, "valid_until").map(str::to_string),
                member_of: Vec::new(),
            })
        })
        .collect()
}

/// `CREATE ROLE`, in the form both servers take. An empty password sets
/// none, which on both means the role cannot log in with one.
pub fn create_role_sql(
    name: &str,
    password: &str,
    login: bool,
    superuser: bool,
) -> Result<String, String> {
    let name = name.trim();
    if name.is_empty() {
        return Err("the role needs a name".to_string());
    }
    if login && password.is_empty() {
        return Err(
            "a role that logs in needs a password (or untick LOGIN and set one later)".to_string(),
        );
    }
    let mut sql = format!("CREATE ROLE {}", quote_ident(name));
    if superuser {
        sql.push_str(" SUPERUSER");
    }
    sql.push_str(if login { " LOGIN" } else { " NOLOGIN" });
    if !password.is_empty() {
        sql.push_str(&format!(" PASSWORD {}", quote_literal(password)));
    }
    Ok(sql)
}

pub fn role_password_sql(name: &str, password: &str) -> Result<String, String> {
    if password.is_empty() {
        return Err("type the new password".to_string());
    }
    Ok(format!(
        "ALTER ROLE {} PASSWORD {}",
        quote_ident(name),
        quote_literal(password)
    ))
}

// --- what each role may reach (the ROLES tab's detail)

/// Every grant on a table outside the catalogues: who granted what to whom.
/// A row whose grantor is its grantee is an owner's own privilege.
pub fn table_grants_sql() -> &'static str {
    "SELECT grantor, grantee, table_name, privilege_type, is_grantable FROM information_schema.role_table_grants \
     WHERE table_schema NOT IN ('pg_catalog', 'information_schema') ORDER BY grantee, table_name"
}

/// The default privileges: (owner, object kind letter, ACL text).
pub fn default_privileges_sql() -> &'static str {
    "SELECT pg_get_userbyid(defaclrole) AS owner, defaclobjtype AS kind, defaclacl::text AS acl FROM pg_default_acl"
}

/// Every row-level security policy, with its table.
pub fn policies_sql(flavor: Flavor) -> &'static str {
    match flavor {
        Flavor::Rasterized => {
            "SELECT p.polname AS name, c.relname AS table_name, p.polcmd AS cmd, p.polpermissive AS permissive, \
             s.roles::text AS roles, p.polqual AS using_expr, p.polwithcheck AS check_expr \
             FROM pg_policy p JOIN pg_class c ON c.oid = p.polrelid \
             JOIN pg_policies s ON s.tablename = c.relname AND s.policyname = p.polname ORDER BY c.relname, p.polname"
        }
        Flavor::Postgres => {
            "SELECT policyname AS name, tablename AS table_name, cmd, permissive = 'PERMISSIVE' AS permissive, \
             roles::text AS roles, qual AS using_expr, with_check AS check_expr FROM pg_policies \
             ORDER BY tablename, policyname"
        }
    }
}

/// The tables with row-level security on.
pub fn rls_tables_sql() -> &'static str {
    "SELECT relname AS name FROM pg_class WHERE relkind = 'r' AND relrowsecurity ORDER BY relname"
}

/// The grants, grouped per (grantee, table), and what each role owns.
pub fn parse_table_grants(grid: &Grid) -> (Vec<crate::model::TableGrant>, Vec<(String, String)>) {
    let mut grants: Vec<crate::model::TableGrant> = Vec::new();
    let mut owned: Vec<(String, String)> = Vec::new();
    for row in 0..grid.rows.len() {
        let (Some(grantor), Some(grantee), Some(table), Some(privilege)) = (
            grid.value(row, "grantor"),
            grid.value(row, "grantee"),
            grid.value(row, "table_name"),
            grid.value(row, "privilege_type"),
        ) else {
            continue;
        };
        if grantor == grantee {
            if !owned.iter().any(|(o, t)| o == grantee && t == table) {
                owned.push((grantee.to_string(), table.to_string()));
            }
            continue;
        }
        let grantable = grid.value(row, "is_grantable").is_some_and(|v| v.eq_ignore_ascii_case("YES"));
        let at = match grants.iter().position(|g| g.grantee == grantee && g.table == table) {
            Some(i) => i,
            None => {
                grants.push(crate::model::TableGrant { grantee: grantee.to_string(), table: table.to_string(), ..Default::default() });
                grants.len() - 1
            }
        };
        let g = &mut grants[at];
        if !g.privileges.iter().any(|p| p == privilege) {
            g.privileges.push(privilege.to_string());
        }
        if grantable && !g.grantable.iter().any(|p| p == privilege) {
            g.grantable.push(privilege.to_string());
        }
    }
    (grants, owned)
}

/// The privilege an ACL letter stands for, as `aclitem` writes them.
fn acl_privilege(letter: char) -> Option<&'static str> {
    Some(match letter {
        'r' => "SELECT",
        'a' => "INSERT",
        'w' => "UPDATE",
        'd' => "DELETE",
        'D' => "TRUNCATE",
        'x' => "REFERENCES",
        't' => "TRIGGER",
        'm' => "MAINTAIN",
        'X' => "EXECUTE",
        'U' => "USAGE",
        'C' => "CREATE",
        _ => return None,
    })
}

fn default_kind(letter: &str) -> &'static str {
    match letter {
        "S" => "SEQUENCES",
        "f" => "FUNCTIONS",
        "T" => "TYPES",
        "n" => "SCHEMAS",
        _ => "TABLES",
    }
}

/// One entry per (owner, kind, grantee) of `pg_default_acl`.
pub fn parse_default_privileges(grid: &Grid) -> Vec<crate::model::DefaultPrivilege> {
    let mut out = Vec::new();
    for row in 0..grid.rows.len() {
        let owner = grid.value(row, "owner").unwrap_or("").to_string();
        let kind = default_kind(grid.value(row, "kind").unwrap_or("r"));
        let acl = grid.value(row, "acl").unwrap_or("").trim_matches(|c| c == '{' || c == '}');
        for item in acl.split(',').filter(|i| !i.is_empty()) {
            let item = item.trim_matches('"');
            let Some((grantee, rest)) = item.split_once('=') else { continue };
            let letters = rest.split('/').next().unwrap_or("");
            let privileges: Vec<String> = letters.chars().filter_map(acl_privilege).map(str::to_string).collect();
            out.push(crate::model::DefaultPrivilege {
                owner: owner.clone(),
                kind: kind.to_string(),
                grantee: if grantee.is_empty() { "public".to_string() } else { grantee.to_string() },
                privileges,
            });
        }
    }
    out
}

pub fn parse_policies(grid: &Grid) -> Vec<crate::model::PolicyInfo> {
    (0..grid.rows.len())
        .filter_map(|row| {
            let command = match grid.value(row, "cmd").unwrap_or("*") {
                "r" | "SELECT" => "SELECT",
                "a" | "INSERT" => "INSERT",
                "w" | "UPDATE" => "UPDATE",
                "d" | "DELETE" => "DELETE",
                _ => "ALL",
            };
            Some(crate::model::PolicyInfo {
                name: grid.value(row, "name")?.to_string(),
                table: grid.value(row, "table_name")?.to_string(),
                command: command.to_string(),
                permissive: grid.flag(row, "permissive").unwrap_or(true),
                roles: grid
                    .value(row, "roles")
                    .unwrap_or("{public}")
                    .trim_matches(|c| c == '{' || c == '}')
                    .split(',')
                    .map(|r| r.trim_matches('"').to_string())
                    .filter(|r| !r.is_empty())
                    .collect(),
                using: grid.value(row, "using_expr").unwrap_or("").to_string(),
                check: grid.value(row, "check_expr").unwrap_or("").to_string(),
            })
        })
        .collect()
}

/// The privileges a table grant can name, in the order PostgreSQL lists them.
pub const TABLE_PRIVILEGES: [&str; 7] = ["SELECT", "INSERT", "UPDATE", "DELETE", "TRUNCATE", "REFERENCES", "TRIGGER"];

/// `ALTER ROLE` for what changed between `role` and the wanted attributes;
/// `Err` when nothing did or a value is not one.
pub fn alter_role_sql(
    role: &RoleInfo,
    login: bool,
    superuser: bool,
    create_db: bool,
    create_role: bool,
    bypass_rls: bool,
    conn_limit: &str,
    valid_until: &str,
) -> Result<String, String> {
    let mut parts = Vec::new();
    let mut flag = |now: bool, want: bool, on: &str, off: &str| {
        if now != want {
            parts.push(if want { on.to_string() } else { off.to_string() });
        }
    };
    flag(role.can_login, login, "LOGIN", "NOLOGIN");
    flag(role.superuser, superuser, "SUPERUSER", "NOSUPERUSER");
    flag(role.create_db, create_db, "CREATEDB", "NOCREATEDB");
    flag(role.create_role, create_role, "CREATEROLE", "NOCREATEROLE");
    flag(role.bypass_rls, bypass_rls, "BYPASSRLS", "NOBYPASSRLS");
    let limit = conn_limit.trim();
    let limit: i64 = if limit.is_empty() { -1 } else { limit.parse().map_err(|_| "a connection limit is a whole number (empty: none)".to_string())? };
    if limit < -1 {
        return Err("a connection limit is -1 (none) or more".to_string());
    }
    if limit != role.conn_limit {
        parts.push(format!("CONNECTION LIMIT {limit}"));
    }
    let until = valid_until.trim();
    if let Some(p) = date_problem(until) {
        return Err(format!("valid until: {p}"));
    }
    if until != role.valid_until.as_deref().unwrap_or("").trim() {
        parts.push(format!("VALID UNTIL {}", quote_literal(if until.is_empty() { "infinity" } else { until })));
    }
    if parts.is_empty() {
        return Err("nothing changed".to_string());
    }
    Ok(format!("ALTER ROLE {} {}", quote_ident(&role.name), parts.join(" ")))
}

/// What is wrong with `s` as a date (`YYYY-MM-DD`, optionally ` HH:MM[:SS]`
/// and a zone); `None` when it is one, or empty.
pub fn date_problem(s: &str) -> Option<String> {
    let s = s.trim();
    if s.is_empty() || s.eq_ignore_ascii_case("infinity") {
        return None;
    }
    let bad = || Some("Write a date as YYYY-MM-DD, or YYYY-MM-DD HH:MM.".to_string());
    let (date, time) = match s.split_once([' ', 'T']) {
        Some((d, t)) => (d, Some(t)),
        None => (s, None),
    };
    let parts: Vec<&str> = date.split('-').collect();
    let [y, m, d] = parts.as_slice() else { return bad() };
    if y.len() != 4 {
        return bad();
    }
    let (Ok(y), Ok(m), Ok(d)) = (y.parse::<i32>(), m.parse::<u32>(), d.parse::<u32>()) else { return bad() };
    let leap = y % 4 == 0 && (y % 100 != 0 || y % 400 == 0);
    let days = match m {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if leap => 29,
        2 => 28,
        _ => return Some(format!("There is no month {m}.")),
    };
    if d == 0 || d > days {
        return Some(format!("{date} has no day {d}."));
    }
    if let Some(t) = time {
        let t = t.trim_end_matches('Z');
        let t = t.split(['+']).next().unwrap_or(t);
        let hms: Vec<&str> = t.split(':').collect();
        let ok = matches!(hms.len(), 2 | 3)
            && hms[0].parse::<u32>().is_ok_and(|h| h < 24)
            && hms[1].parse::<u32>().is_ok_and(|m| m < 60)
            && hms.get(2).is_none_or(|s| s.split('.').next().unwrap_or("").parse::<u32>().is_ok_and(|s| s < 60));
        if !ok {
            return Some("Write a time as HH:MM or HH:MM:SS (24-hour).".to_string());
        }
    }
    None
}

/// `GRANT <privileges> ON <table> TO <role>`.
pub fn grant_table_sql(table: &str, privileges: &[&str], role: &str, with_grant: bool) -> Result<String, String> {
    if table.trim().is_empty() {
        return Err("choose a table".to_string());
    }
    if privileges.is_empty() {
        return Err("tick at least one privilege".to_string());
    }
    Ok(format!(
        "GRANT {} ON {} TO {}{}",
        privileges.join(", "),
        quote_ident(table.trim()),
        quote_ident(role),
        if with_grant { " WITH GRANT OPTION" } else { "" }
    ))
}

pub fn revoke_table_sql(table: &str, privileges: &[String], role: &str) -> String {
    format!("REVOKE {} ON {} FROM {}", privileges.join(", "), quote_ident(table), quote_ident(role))
}

/// `ALTER DEFAULT PRIVILEGES GRANT … ON TABLES TO role`: what tables the
/// session's role creates from now on give `role`.
pub fn grant_default_sql(privileges: &[&str], role: &str) -> Result<String, String> {
    if privileges.is_empty() {
        return Err("tick at least one privilege".to_string());
    }
    Ok(format!("ALTER DEFAULT PRIVILEGES GRANT {} ON TABLES TO {}", privileges.join(", "), quote_ident(role)))
}

pub fn revoke_default_sql(d: &crate::model::DefaultPrivilege, current_user: &str) -> String {
    let owner = if d.owner.is_empty() || d.owner == current_user { String::new() } else { format!("FOR ROLE {} ", quote_ident(&d.owner)) };
    format!(
        "ALTER DEFAULT PRIVILEGES {owner}REVOKE {} ON {} FROM {}",
        d.privileges.join(", "),
        d.kind,
        if d.grantee == "public" { "PUBLIC".to_string() } else { quote_ident(&d.grantee) }
    )
}

/// `CREATE POLICY name ON table FOR command TO role USING (…) WITH CHECK (…)`.
pub fn create_policy_sql(name: &str, table: &str, command: &str, role: &str, using: &str, check: &str) -> Result<String, String> {
    let name = name.trim();
    if name.is_empty() {
        return Err("name the policy".to_string());
    }
    if table.trim().is_empty() {
        return Err("choose its table".to_string());
    }
    let (using, check) = (using.trim(), check.trim());
    if using.is_empty() && check.is_empty() {
        return Err("give it a USING condition (rows it may see) or a WITH CHECK (rows it may write)".to_string());
    }
    if matches!(command, "SELECT" | "DELETE") && !check.is_empty() {
        return Err(format!("a {command} policy takes USING only"));
    }
    if command == "INSERT" && !using.is_empty() {
        return Err("an INSERT policy takes WITH CHECK only".to_string());
    }
    let mut sql = format!("CREATE POLICY {} ON {} FOR {command} TO {}", quote_ident(name), quote_ident(table.trim()), quote_ident(role));
    if !using.is_empty() {
        sql.push_str(&format!(" USING ({using})"));
    }
    if !check.is_empty() {
        sql.push_str(&format!(" WITH CHECK ({check})"));
    }
    Ok(sql)
}

/// A statement as it may be kept and shown: every string literal after
/// `PASSWORD` replaced, so the history, its export and the status bar never
/// hold a password the console sent (or one typed in the editor).
pub fn redact_passwords(sql: &str) -> String {
    let lexed = crate::sqllex::lex(sql);
    let mut cuts: Vec<(usize, usize, usize)> = Vec::new();
    // From a `PASSWORD` to the first token that is not part of a string: a
    // literal over several lines lexes as one string token per line.
    let mut redacting = false;
    for token in &lexed.tokens {
        match token.token.kind {
            crate::sqllex::Kind::Comment => continue,
            crate::sqllex::Kind::String if redacting => {
                cuts.push((token.line, token.token.start, token.token.end));
                continue;
            }
            _ => {}
        }
        redacting = token.token.kind == crate::sqllex::Kind::Word
            && lexed.text(token).eq_ignore_ascii_case("password");
    }
    if cuts.is_empty() {
        return sql.to_string();
    }
    let mut lines: Vec<String> = crate::sqllex::lines(sql).iter().map(|l| l.to_string()).collect();
    for (line, start, end) in cuts.into_iter().rev() {
        lines[line].replace_range(start..end, "'********'");
    }
    lines.join("\n")
}

/// [`redact_passwords`], and every other secret a statement is likely to
/// hold: for what is written to a file and stays there.
///
/// A string given to a name that says it is one (`s3.secret_key = '…'`), a
/// `password=…` within a connection string, and the password of a URL.
pub fn redact_secrets(sql: &str) -> String {
    const NAMES: [&str; 7] =
        ["secret", "password", "passphrase", "token", "private_key", "access_key", "api_key"];
    let sql = redact_passwords(sql);
    let lexed = crate::sqllex::lex(&sql);
    let mut cuts: Vec<(usize, usize, usize, String)> = Vec::new();
    let mut named = false;
    for token in &lexed.tokens {
        let text = lexed.text(token);
        match token.token.kind {
            crate::sqllex::Kind::Comment => continue,
            crate::sqllex::Kind::String => {
                let masked = if named { "'********'".to_string() } else { mask_within(text) };
                if masked != text {
                    cuts.push((token.line, token.token.start, token.token.end, masked));
                }
                // The next line of a literal is a string of its own.
                continue;
            }
            crate::sqllex::Kind::Word if text.eq_ignore_ascii_case("to") => continue,
            crate::sqllex::Kind::Operator => continue,
            crate::sqllex::Kind::Word | crate::sqllex::Kind::Quoted => {
                let name = text.to_ascii_lowercase();
                named = NAMES.iter().any(|secret| name.contains(secret));
            }
            _ => named = false,
        }
    }
    if cuts.is_empty() {
        return sql;
    }
    let mut lines: Vec<String> = crate::sqllex::lines(&sql).iter().map(|l| l.to_string()).collect();
    for (line, start, end, masked) in cuts.into_iter().rev() {
        lines[line].replace_range(start..end, &masked);
    }
    lines.join("\n")
}

/// A string literal without the password of a connection string or URL in it.
fn mask_within(literal: &str) -> String {
    let mut out = literal.to_string();
    if let Some(at) = out.to_ascii_lowercase().find("password=") {
        let from = at + "password=".len();
        let to = out[from..].find([' ', '\'', '&', ';']).map_or(out.len(), |n| from + n);
        out.replace_range(from..to, "********");
    }
    if let Some(scheme) = out.find("://") {
        let from = scheme + 3;
        let host = out[from..].find(['/', '?', ' ']).map_or(out.len(), |n| from + n);
        if let Some(at) = out[from..host].rfind('@')
            && let Some(colon) = out[from..from + at].find(':')
        {
            out.replace_range(from + colon + 1..from + at, "********");
        }
    }
    out
}

/// What to send for the runtime configuration.
pub fn config_sql(flavor: Flavor) -> &'static str {
    match flavor {
        Flavor::Rasterized => "SHOW CONFIG",
        Flavor::Postgres => PG_CONFIG,
    }
}

/// What to send for the database list.
pub fn databases_sql(flavor: Flavor) -> &'static str {
    match flavor {
        Flavor::Rasterized => "SHOW DATABASES",
        Flavor::Postgres => PG_DATABASES,
    }
}

// ---------------------------------------------------------------------------
// Activity
// ---------------------------------------------------------------------------

/// What to send for the statements the server has answered most recently.
///
/// The two servers answer two different questions here and the page says which
/// — see [`recent_statements_label`]. RasterizedDB keeps a ring of finished
/// statements; PostgreSQL keeps none, and the closest thing it has is the list
/// of what its backends are executing at this instant.
pub fn recent_statements_sql(flavor: Flavor, limit: usize) -> String {
    match flavor {
        Flavor::Rasterized => format!("SHOW QUERIES {}", limit),
        Flavor::Postgres => PG_RECENT_STATEMENTS.replace("$LIMIT$", &limit.to_string()),
    }
}

/// What the recent pane is a list *of*, which is not the same on both servers.
pub fn recent_statements_label(flavor: Flavor) -> &'static str {
    match flavor {
        Flavor::Rasterized => "RECENT · NEWEST FIRST",
        Flavor::Postgres => "RUNNING NOW · THIS INSTANT, NOT A HISTORY",
    }
}

/// The caveat under that heading, or nothing when there is none.
pub fn recent_statements_caveat(flavor: Flavor) -> Option<&'static str> {
    match flavor {
        Flavor::Rasterized => None,
        Flavor::Postgres => Some(
            "PostgreSQL keeps no history of finished statements. This is pg_stat_activity: what \
             each backend is executing right now. A statement that has already returned is not \
             here, and neither figure beside it — rows returned, rows scanned — exists for a \
             statement that has not finished.",
        ),
    }
}

/// What to send for the per-shape totals.
pub fn statement_shapes_sql(flavor: Flavor) -> &'static str {
    match flavor {
        Flavor::Rasterized => "SHOW QUERY STATS",
        Flavor::Postgres => PG_STATEMENT_SHAPES,
    }
}

/// What to send to forget both.
///
/// RasterizedDB answers PostgreSQL's spelling too, but the console sends each
/// server its own: the native one is what an operator would type, and it is
/// what the confirmation dialog shows them before they agree to it.
pub fn reset_statement_stats_sql(flavor: Flavor) -> &'static str {
    match flavor {
        Flavor::Rasterized => "RESET QUERY STATS",
        Flavor::Postgres => "SELECT pg_stat_statements_reset()",
    }
}

/// Why the recent list is missing, which is a different thing from why the
/// aggregate is.
///
/// Worth its own message rather than reusing the aggregate's: on PostgreSQL the
/// two panes come from different places, and `pg_stat_activity` is present on
/// every server — so telling someone to install `pg_stat_statements` when the
/// *recent* pane is empty would send them after the wrong thing entirely.
pub fn recent_statements_missing(flavor: Flavor) -> &'static str {
    match flavor {
        Flavor::Rasterized => {
            "This server does not record what it runs. It answered SHOW QUERIES as if it were a \
             runtime parameter, which is what a build without the query_stats feature — or from \
             before it existed — does. Rebuild with --features query_stats."
        }
        Flavor::Postgres => {
            "This server did not answer the pg_stat_activity query. That view exists on every \
             PostgreSQL server, so this is usually privileges rather than absence: a role without \
             pg_read_all_stats (or membership of the monitoring role) sees other sessions with \
             their query text hidden, and an older server may not have every column this uses."
        }
    }
}

/// Why the aggregate is missing, which is a different thing on each server.
pub fn statement_shapes_missing(flavor: Flavor) -> &'static str {
    match flavor {
        Flavor::Rasterized => {
            "This server does not record what it runs. It answered SHOW QUERY STATS as if it \
             were a runtime parameter, which is what a build without the query_stats feature — \
             or from before it existed — does. Rebuild with --features query_stats."
        }
        Flavor::Postgres => {
            "pg_stat_statements is not loaded. It ships with PostgreSQL but is off until it is \
             both listed in shared_preload_libraries (which needs a restart) and installed with \
             CREATE EXTENSION pg_stat_statements."
        }
    }
}

pub fn parse_statement_records(grid: &Grid) -> Vec<StatementRecord> {
    (0..grid.rows.len())
        .map(|row| StatementRecord {
            started_at: grid.value(row, "started_at").unwrap_or_default().trim().to_string(),
            duration_ms: grid.real(row, "duration_ms").unwrap_or(0.0),
            rows: grid.number(row, "rows"),
            rows_scanned: grid.number(row, "rows_scanned"),
            materialised: grid.number(row, "materialised"),
            materialised_ms: grid.real(row, "materialised_ms"),
            status: grid.value(row, "status").unwrap_or_default().trim().to_string(),
            database: grid.value(row, "database").unwrap_or_default().to_string(),
            username: grid.value(row, "username").unwrap_or_default().to_string(),
            statement: grid.value(row, "statement").unwrap_or_default().to_string(),
            error: grid.value(row, "error").unwrap_or_default().to_string(),
            own: false,
        })
        .collect()
}

pub fn parse_statement_shapes(grid: &Grid) -> Vec<StatementShape> {
    // A server from before 1.2.10 has neither column.
    let kept = |row, column: &str| {
        grid.column_index(column)?;
        Some(grid.value(row, column).unwrap_or_default().trim().to_string())
    };
    (0..grid.rows.len())
        .map(|row| StatementShape {
            queryid: grid.value(row, "queryid").unwrap_or_default().trim().to_string(),
            calls: grid.number(row, "calls").unwrap_or(0),
            total_ms: grid.real(row, "total_ms").unwrap_or(0.0),
            mean_ms: grid.real(row, "mean_ms").unwrap_or(0.0),
            min_ms: grid.real(row, "min_ms").unwrap_or(0.0),
            max_ms: grid.real(row, "max_ms").unwrap_or(0.0),
            stddev_ms: grid.real(row, "stddev_ms").unwrap_or(0.0),
            rows: grid.number(row, "rows"),
            rows_scanned: grid.number(row, "rows_scanned"),
            materialised: grid.number(row, "materialised"),
            materialised_ms: grid.real(row, "materialised_ms"),
            errors: grid.number(row, "errors"),
            last_sqlstate: kept(row, "last_sqlstate"),
            last_error: kept(row, "last_error"),
            last_seen: grid.value(row, "last_seen").unwrap_or_default().trim().to_string(),
            own: false,
            statement: grid.value(row, "statement").unwrap_or_default().to_string(),
        })
        .collect()
}

/// PostgreSQL's nearest thing to a recent-statement list.
///
/// Every column the RasterizedDB form has, so one parser reads both. The two it
/// cannot fill come back as the empty string rather than as `0`: the page
/// renders that as a dash, where a zero would say the statement scanned nothing.
///
/// The console's own connection is excluded, because its query would otherwise
/// always be the most recent thing running and a page whose top row is always
/// itself says nothing.
const PG_RECENT_STATEMENTS: &str = "\
SELECT
  coalesce(to_char(query_start, 'YYYY-MM-DD HH24:MI:SS.US'), '')                 AS started_at,
  coalesce(round(
    extract(epoch FROM (clock_timestamp() - query_start))::numeric * 1000, 3)::text,
    '0')                                                                         AS duration_ms,
  ''                                                                             AS rows,
  ''                                                                             AS rows_scanned,
  coalesce(state, '')                                                            AS status,
  coalesce(datname, '')                                                          AS database,
  coalesce(usename, '')                                                          AS username,
  coalesce(query, '')                                                            AS statement,
  ''                                                                             AS error
FROM pg_stat_activity
WHERE pid <> pg_backend_pid() AND coalesce(query, '') <> ''
ORDER BY query_start DESC NULLS LAST
LIMIT $LIMIT$";

/// PostgreSQL's own per-shape aggregate, named to match the RasterizedDB form.
///
/// The extension already normalises literals to `$1`, so `statement` means the
/// same thing on both sides. `rows_scanned` has no counterpart at all: the
/// nearest figure, `shared_blks_read`, counts eight-kilobyte blocks fetched
/// through a buffer cache, which is neither rows nor comparable between two
/// engines that store rows differently. Left empty rather than converted into a
/// row count nobody could defend.
const PG_STATEMENT_SHAPES: &str = "\
SELECT
  s.queryid::text                             AS queryid,
  s.calls::text                               AS calls,
  round(s.total_exec_time::numeric, 3)::text  AS total_ms,
  round(s.mean_exec_time::numeric, 3)::text   AS mean_ms,
  round(s.min_exec_time::numeric, 3)::text    AS min_ms,
  round(s.max_exec_time::numeric, 3)::text    AS max_ms,
  round(s.stddev_exec_time::numeric, 3)::text AS stddev_ms,
  s.rows::text                                AS rows,
  ''                                          AS rows_scanned,
  ''                                          AS errors,
  ''                                          AS last_seen,
  s.query                                     AS statement
FROM pg_stat_statements s
ORDER BY s.total_exec_time DESC
LIMIT 200";

/// The statement that changes one knob, or an explanation of why there is none.
///
/// PostgreSQL splits this in two and the split matters: `SET` lasts for the
/// session and `ALTER SYSTEM SET` is written to `postgresql.auto.conf` and
/// survives a restart but needs a reload to take effect. A console that sent
/// the first while showing the second would report a change that vanishes when
/// the tab is closed, so the persistent form is used and the reload is chained
/// onto it.
pub fn set_config_sql(flavor: Flavor, entry: &ConfigEntry, value: &str) -> Result<String, String> {
    // A restart-only setting goes through the same statement: RasterizedDB's
    // `SET CONFIG` saves one for the next start, and `ALTER SYSTEM` is how
    // PostgreSQL always saves; the reload is then what sets its
    // `pending_restart`, which is how the screen learns the change is waiting.
    if !entry.editable() {
        return Err(format!(
            "{} is fixed at start-up on this server. Set it with: {}",
            entry.qualified(),
            entry.set_with
        ));
    }
    Ok(match flavor {
        Flavor::Rasterized => {
            format!("SET CONFIG {} = '{}'", entry.qualified(), escape_literal(value))
        }
        Flavor::Postgres => format!(
            "ALTER SYSTEM SET {} = '{}'; SELECT pg_reload_conf()",
            entry.key,
            escape_literal(value)
        ),
    })
}

/// A page of a table's rows, ordered so that paging is stable.
///
/// Ordering matters more than it looks. Without an `ORDER BY` neither engine
/// promises the same order twice, so page 2 can repeat a row from page 1 and
/// skip another — and an editor that then writes back by row position would
/// write to the wrong row. The key is the primary key where there is one; where
/// there is not, the console says so rather than paging on nothing.
///
/// `sort` is the column a header was clicked on, and whether it was clicked
/// twice. It goes *in front of* the key rather than replacing it: sorting by a
/// column with a thousand equal values would otherwise leave those thousand
/// rows in no defined order, which is the unstable paging this function exists
/// to avoid — the key behind it breaks every tie the same way each time.
pub fn page_sql(
    table: &str,
    filter: Option<&RowFilter>,
    order_by: Option<&str>,
    sort: Option<(&str, bool)>,
    limit: usize,
    offset: usize,
) -> String {
    let mut sql = format!("SELECT * FROM {}", quote_ident(table));
    if let Some(filter) = filter {
        sql.push_str(&filter.where_clause());
    }

    let mut terms: Vec<String> = Vec::new();
    if let Some((column, descending)) = sort {
        terms.push(format!(
            "{}{}",
            quote_ident(column),
            if descending { " DESC" } else { "" }
        ));
    }
    if let Some(key) = order_by {
        // Not twice: `ORDER BY "id" DESC, "id"` is not what the second term
        // means, and some servers reject it.
        if sort.map(|(column, _)| column) != Some(key) {
            terms.push(quote_ident(key));
        }
    }
    if !terms.is_empty() {
        sql.push_str(&format!(" ORDER BY {}", terms.join(", ")));
    }

    sql.push_str(&format!(" LIMIT {} OFFSET {}", limit, offset));
    sql
}

/// A page that starts after a key rather than at an offset: the rows whose
/// `key` is past `after` (the key of the previous page's last row, as a
/// literal from [`key_literal`]), in key order, `limit` of them.
///
/// The same rows as `page_sql` ordered by the key alone gives at the
/// matching offset, without the server producing and skipping every row
/// before them: `OFFSET 90000` is ninety thousand rows read, sorted and
/// thrown away for each page that deep.
pub fn page_after_sql(
    table: &str,
    filter: Option<&RowFilter>,
    key: &str,
    descending: bool,
    after: &str,
    limit: usize,
) -> String {
    let past = format!(
        "{} {} {}",
        quote_ident(key),
        if descending { "<" } else { ">" },
        after
    );
    let condition = match filter {
        Some(filter) => format!("{} AND {}", filter.where_clause(), past),
        None => format!(" WHERE {}", past),
    };
    format!(
        "SELECT * FROM {}{} ORDER BY {}{} LIMIT {}",
        quote_ident(table),
        condition,
        quote_ident(key),
        if descending { " DESC" } else { "" },
        limit
    )
}

/// How a key column's values are written back as a literal, when a page can
/// start after one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeysetKind {
    /// An integer, written as its digits.
    Integer,
    /// Text, written as a quoted string.
    Text,
}

impl KeysetKind {
    /// The kind of a column declared `data_type`, or `None` for a type whose
    /// order and literal this does not vouch for (a float, a timestamp, a
    /// UUID, NUMERIC): those pages stay at an offset.
    pub fn of(data_type: &str) -> Option<KeysetKind> {
        let upper = data_type.trim().to_ascii_uppercase();
        let base = upper.split('(').next().unwrap_or("").trim();
        match base {
            "SMALLINT" | "INTEGER" | "INT" | "BIGINT" | "INT2" | "INT4" | "INT8" | "TINYINT"
            | "UTINYINT" | "USMALLINT" | "UINTEGER" | "UINT" | "UBIGINT" | "HUGEINT"
            | "UHUGEINT" | "SMALLSERIAL" | "SERIAL" | "BIGSERIAL" => Some(KeysetKind::Integer),
            "TEXT" | "VARCHAR" | "CHARACTER VARYING" => Some(KeysetKind::Text),
            _ => None,
        }
    }
}

/// A key's value, as the grid shows it, as a literal to page after; `None`
/// when it cannot be written exactly (an integer cell that is not one).
pub fn key_literal(value: &str, kind: KeysetKind) -> Option<String> {
    match kind {
        KeysetKind::Integer => {
            let digits = value.strip_prefix('-').unwrap_or(value);
            (!digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()))
                .then(|| value.to_string())
        }
        KeysetKind::Text => Some(quote_literal(value)),
    }
}

/// The exact row count, which both engines answer by scanning.
pub fn count_sql(table: &str, filter: Option<&RowFilter>) -> String {
    format!(
        "SELECT COUNT(*) AS n FROM {}{}",
        quote_ident(table),
        filter.map(RowFilter::where_clause).unwrap_or_default()
    )
}

/// A condition typed into the data browser, checked to be one condition.
///
/// It is the user's own SQL, and they can run any SQL in the editor, so this
/// is not a defence against them. It keeps the browser's own statement
/// intact around it: a `;` would make the page two statements (and the
/// second would run), an unbalanced `)` would close the `WHERE` early and let
/// the rest change what the `ORDER BY` and `LIMIT` apply to, and a `--`
/// comment would swallow them; it ends at the line break placed after it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowFilter(String);

impl RowFilter {
    /// The condition, or why it cannot be one; `None` for an empty one.
    pub fn parse(text: &str) -> Result<Option<RowFilter>, String> {
        let text = text.trim();
        if text.is_empty() {
            return Ok(None);
        }
        let lexed = crate::sqllex::lex(text);
        if lexed.open.is_some() {
            return Err(
                "the filter ends inside a string, a quoted name or a comment".to_string(),
            );
        }
        let mut depth = 0i32;
        for token in &lexed.tokens {
            if token.token.kind != crate::sqllex::Kind::Punct {
                continue;
            }
            match lexed.text(token) {
                ";" => {
                    return Err(
                        "the filter is one condition, as written after WHERE; it may not hold a ';'"
                            .to_string(),
                    );
                }
                "(" => depth += 1,
                ")" => {
                    depth -= 1;
                    if depth < 0 {
                        return Err("the filter closes a parenthesis it did not open".to_string());
                    }
                }
                _ => {}
            }
        }
        if depth != 0 {
            return Err("the filter leaves a parenthesis open".to_string());
        }
        Ok(Some(RowFilter(text.to_string())))
    }

    pub fn text(&self) -> &str {
        &self.0
    }

    fn where_clause(&self) -> String {
        format!(" WHERE (\n{}\n)", self.0)
    }
}

// ---------------------------------------------------------------------------
// Backups
// ---------------------------------------------------------------------------

/// Whether this dialect can *manage* backups, as opposed to describe them.
///
/// RasterizedDB backs up to S3 from SQL. PostgreSQL does not, and no amount of
/// catalogue reading changes that: `pg_basebackup`, WAL archiving and whatever
/// tool wraps them live outside the server's SQL surface. The console shows
/// PostgreSQL what it *can* see — whether archiving is on and whether it is
/// working — and disables the buttons rather than offering actions that would
/// fail.
pub fn backups_are_manageable(flavor: Flavor) -> bool {
    matches!(flavor, Flavor::Rasterized)
}

/// The state of the backup destination, as `(metric, value, detail)`.
pub fn backup_status_sql(flavor: Flavor) -> &'static str {
    match flavor {
        Flavor::Rasterized => "SHOW BACKUP STATUS",
        Flavor::Postgres => PG_BACKUP_STATUS,
    }
}

/// The catalogue of stored backups, or `None` where there is not one.
pub fn backups_sql(flavor: Flavor) -> Option<&'static str> {
    match flavor {
        Flavor::Rasterized => Some("SHOW BACKUPS"),
        // `pg_stat_archiver` counts archived files; it does not enumerate them,
        // and nothing in the server knows what a base backup is. There is no
        // list to show, so none is invented.
        Flavor::Postgres => None,
    }
}

/// Take a full snapshot now.
pub fn backup_now_sql() -> &'static str {
    "BACKUP DATABASE"
}

/// Cut the log and upload it — the point-in-time barrier.
pub fn archive_wal_sql() -> &'static str {
    "BACKUP WAL"
}

/// Apply the retention policy. **Deletes objects.**
pub fn prune_sql() -> &'static str {
    "BACKUP PRUNE"
}

/// Take a fresh full snapshot and delete every earlier generation.
/// **Deletes objects**, but only after the new snapshot has landed.
pub fn rollover_sql() -> &'static str {
    "BACKUP ROLLOVER"
}

/// The named points of the archive (RasterizedDB 1.2.10). An older server
/// answers it as a parameter it does not know; see [`parse_backup_marks`].
pub const BACKUP_MARKS_SQL: &str = "SHOW CLUSTER MARKS";

/// `SHOW CLUSTER MARKS`, or `None` when that is not what answered.
pub fn parse_backup_marks(grid: &Grid) -> Option<Vec<BackupMark>> {
    grid.column_index("restorable")?;
    let text = |row: usize, name: &str| grid.value(row, name).unwrap_or_default().to_string();
    Some(
        (0..grid.rows.len())
            .map(|row| BackupMark {
                name: text(row, "name"),
                taken_at: text(row, "taken_at"),
                archived: grid.value(row, "state") == Some("archived"),
                restorable: grid.flag(row, "restorable").unwrap_or(false),
                shard: grid.number(row, "shard"),
                map_epoch: grid.number(row, "map_epoch"),
                map_digest: grid.value(row, "map_digest").map(str::to_string),
                prepared: grid.number(row, "prepared").unwrap_or(0),
                points: text(row, "points"),
            })
            .collect(),
    )
}

/// A mark's name as the server takes it: 1 to 100 bytes, printable.
fn mark_name(name: &str) -> Result<String, String> {
    let name = name.trim();
    if name.is_empty() {
        return Err("a mark needs a name".to_string());
    }
    if name.len() > 100 || name.chars().any(char::is_control) {
        return Err("a mark's name is 1 to 100 printable characters".to_string());
    }
    Ok(quote_literal(name))
}

/// Names this point of the archive, and returns once the log is archived up
/// to it.
pub fn take_mark_sql(name: &str) -> Result<String, String> {
    Ok(format!("CLUSTER BACKUP MARK {}", mark_name(name)?))
}

/// Forgets a mark. Retention may then delete what it kept.
pub fn drop_mark_sql(name: &str) -> Result<String, String> {
    Ok(format!("CLUSTER BACKUP DROP MARK {}", mark_name(name)?))
}

/// What the database holds and what it may (RasterizedDB 1.2.10); `None`
/// where there is no such statement.
pub fn database_quota_sql(flavor: Flavor) -> Option<&'static str> {
    matches!(flavor, Flavor::Rasterized).then_some("SHOW DATABASE QUOTA")
}

/// `SHOW DATABASE QUOTA`, or `None` when that is not what answered.
pub fn parse_database_quota(grid: &Grid) -> Option<Vec<DatabaseQuota>> {
    grid.column_index("used_bytes")?;
    grid.column_index("limit_bytes")?;
    Some(
        (0..grid.rows.len())
            .map(|row| DatabaseQuota {
                database: grid.value(row, "database").unwrap_or_default().to_string(),
                used: grid.number(row, "used_bytes").unwrap_or(0),
                limit: grid.number(row, "limit_bytes"),
                state: grid.value(row, "state").unwrap_or_default().to_string(),
                refused: grid.number(row, "refused_writes").unwrap_or(0),
            })
            .collect(),
    )
}

/// Rebuild the database into `target_dir`, stopping where `target` says.
///
/// The directory is a string literal rather than an identifier: it is a path,
/// and quoting it as an identifier would make `"/var/lib/x"` a relation name.
pub fn restore_sql(target_dir: &str, target: &RestoreTarget) -> Result<String, String> {
    let dir = target_dir.trim();
    if dir.is_empty() {
        return Err("a restore needs a destination directory".to_string());
    }

    let mut sql = match target {
        RestoreTarget::Snapshot(id) if id.trim().is_empty() => {
            return Err("choose a snapshot, or pick a different recovery target".to_string());
        }
        RestoreTarget::Snapshot(id) => {
            format!("RESTORE DATABASE FROM SNAPSHOT {}", quote_literal(id.trim()))
        }
        _ => "RESTORE DATABASE FROM S3".to_string(),
    };

    sql.push_str(&format!(" TO {}", quote_literal(dir)));

    match target {
        RestoreTarget::Latest | RestoreTarget::Snapshot(_) => {}
        RestoreTarget::Lsn(lsn) => sql.push_str(&format!(" AT LSN {}", lsn)),
        RestoreTarget::Time(instant) if instant.trim().is_empty() => {
            return Err("a point-in-time restore needs an instant, as in 2026-08-20T10:00:00Z"
                .to_string());
        }
        RestoreTarget::Time(instant) => {
            sql.push_str(&format!(" AT TIME {}", quote_literal(instant.trim())))
        }
        RestoreTarget::Mark(name) => sql.push_str(&format!(" AT MARK {}", mark_name(name)?)),
    }

    Ok(sql)
}

/// The command that replaces the *live* database, which no statement can do.
///
/// Shown rather than run: swapping the files under a server that has tables
/// open leaves every reader looking at storage that no longer describes what it
/// thinks it does, so the engine refuses it from SQL and the operation belongs
/// to start-up. A console that only said "not supported" would leave the
/// operator to find this in the documentation during an incident.
pub fn in_place_restore_command(status: &[Stat], target: &RestoreTarget) -> String {
    let value = |metric: &str| {
        status
            .iter()
            .find(|s| s.metric == metric)
            .map(|s| s.value.clone())
            .unwrap_or_default()
    };

    let mut command = format!(
        "rasterizeddb_core --location {}",
        shell_quote(&value("source_directory"))
    );
    if !value("bucket").is_empty() {
        command.push_str(&format!(" \\\n  --s3-bucket {}", shell_quote(&value("bucket"))));
    }
    let prefix = value("prefix");
    if !prefix.is_empty() {
        command.push_str(&format!(" --s3-prefix {}", shell_quote(prefix.trim_end_matches('/'))));
    }
    if !value("region").is_empty() {
        command.push_str(&format!(" --s3-region {}", shell_quote(&value("region"))));
    }
    command.push_str(" \\\n  --restore-from-s3 --restore-replace");
    match target {
        RestoreTarget::Latest => {}
        RestoreTarget::Snapshot(id) if !id.trim().is_empty() => {
            command.push_str(&format!(" --restore-snapshot {}", shell_quote(id.trim())));
        }
        RestoreTarget::Snapshot(_) => {}
        RestoreTarget::Lsn(lsn) => command.push_str(&format!(" --restore-at-lsn {}", lsn)),
        RestoreTarget::Time(instant) if !instant.trim().is_empty() => {
            command.push_str(&format!(" --restore-at-time {}", shell_quote(instant.trim())));
        }
        RestoreTarget::Time(_) => {}
        RestoreTarget::Mark(name) if !name.trim().is_empty() => {
            command.push_str(&format!(" --restore-at-mark {}", shell_quote(name.trim())));
        }
        RestoreTarget::Mark(_) => {}
    }
    command
}

/// Single-quotes a value for a shell, doubling nothing and escaping the one
/// character that matters.
fn shell_quote(value: &str) -> String {
    if !value.is_empty()
        && value
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || "._-/:".contains(c))
    {
        return value.to_string();
    }
    format!("'{}'", value.replace('\'', "'\\''"))
}

pub fn parse_backups(grid: &Grid) -> Vec<BackupEntry> {
    (0..grid.rows.len())
        .map(|row| BackupEntry {
            kind: grid.value(row, "kind").unwrap_or_default().to_string(),
            id: grid.value(row, "id").unwrap_or_default().to_string(),
            created_at: grid.value(row, "created_at").unwrap_or_default().to_string(),
            start_lsn: grid.number(row, "start_lsn").unwrap_or(0),
            end_lsn: grid.number(row, "end_lsn").unwrap_or(0),
            uncompressed_bytes: grid.number(row, "uncompressed_bytes").unwrap_or(0),
            compressed_bytes: grid.number(row, "compressed_bytes").unwrap_or(0),
            detail: grid.value(row, "detail").unwrap_or_default().to_string(),
        })
        .collect()
}

/// `VERIFY BACKUP` (RasterizedDB): restores `target` into a scratch directory
/// beside the data directory, checks every table of the copy, and removes it.
///
/// No `TO`: the server's own scratch place is beside the data directory, and
/// one inside it is refused, so a directory typed for a restore is not reused.
pub fn verify_backup_sql(target: &RestoreTarget) -> Result<String, String> {
    let mut sql = "VERIFY BACKUP".to_string();
    match target {
        RestoreTarget::Latest => {}
        RestoreTarget::Snapshot(id) if id.trim().is_empty() => {
            return Err("choose a snapshot, or pick a different recovery target".to_string());
        }
        RestoreTarget::Snapshot(id) => {
            sql.push_str(&format!(" FROM SNAPSHOT {}", quote_literal(id.trim())))
        }
        RestoreTarget::Lsn(lsn) => sql.push_str(&format!(" AT LSN {}", lsn)),
        RestoreTarget::Time(instant) if instant.trim().is_empty() => {
            return Err("a point-in-time check needs an instant, as in 2026-08-20T10:00:00Z"
                .to_string());
        }
        RestoreTarget::Time(instant) => {
            sql.push_str(&format!(" AT TIME {}", quote_literal(instant.trim())))
        }
        RestoreTarget::Mark(name) => sql.push_str(&format!(" AT MARK {}", mark_name(name)?)),
    }
    Ok(sql)
}

/// `rdb_verify_table` (RasterizedDB): every value of every visible row read
/// back, the indexes and filter checked against the rows, and the row
/// checksums where the table keeps them. Superuser only.
pub fn verify_table_sql(table: &str) -> String {
    format!("SELECT rdb_verify_table({})", quote_literal(table))
}

/// The rows of a verify, in the order the server sent them.
pub fn parse_verify_rows(grid: &Grid) -> Vec<VerifyRow> {
    (0..grid.rows.len())
        .map(|row| {
            let field = |name: &str| grid.value(row, name).unwrap_or_default().to_string();
            VerifyRow {
                table: field("table"),
                rows_decoded: field("rows_decoded"),
                columns: field("columns"),
                indexes: field("indexes"),
                checksums: field("checksums"),
                result: field("result"),
            }
        })
        .collect()
}

/// One verify row, as a status line.
pub fn verify_summary(row: &VerifyRow) -> String {
    format!(
        "{}: {} rows decoded over {} columns · indexes: {} · checksums: {} — {}",
        row.table, row.rows_decoded, row.columns, row.indexes, row.checksums, row.result
    )
}

/// `SHOW PROFILES`' rows, one per setting, folded into one entry a profile
/// in the order the server lists them. A server from before profiles answers
/// an unknown `SHOW` as a runtime parameter: no `profile` column, no entries.
pub fn parse_profiles(grid: &Grid) -> Vec<StartupProfile> {
    if grid.column_index("profile").is_none() {
        return Vec::new();
    }
    let truthy = |v: Option<&str>| matches!(v.map(str::trim), Some("t" | "true" | "1" | "on"));
    let mut out: Vec<StartupProfile> = Vec::new();
    for row in 0..grid.rows.len() {
        let name = grid.value(row, "profile").unwrap_or_default().to_string();
        if out.last().map(|p| p.name != name).unwrap_or(true) {
            out.push(StartupProfile {
                name: name.clone(),
                title: grid.value(row, "title").unwrap_or_default().to_string(),
                active: truthy(grid.value(row, "active")),
                summary: grid.value(row, "summary").unwrap_or_default().to_string(),
                tradeoff: grid.value(row, "tradeoff").unwrap_or_default().to_string(),
                settings: Vec::new(),
            });
        }
        if let Some(profile) = out.last_mut() {
            let setting = grid.value(row, "setting").unwrap_or_default().to_string();
            if !setting.is_empty() {
                profile.settings.push((
                    setting,
                    grid.value(row, "value").unwrap_or_default().to_string(),
                    truthy(grid.value(row, "required")),
                    grid.value(row, "why").unwrap_or_default().to_string(),
                ));
            }
        }
    }
    out
}

/// Every `PARTITION BY RANGE | LIST` parent and partition (RasterizedDB).
/// The catalogue behind it is a protected table, so this statement is the
/// way in; an older server refuses it, which reads as none.
pub const DECLARED_PARTITIONS_SQL: &str = "SHOW DECLARED PARTITIONS";

pub fn parse_declared_partitions(grid: &Grid) -> Vec<DeclaredPartition> {
    if grid.column_index("parent").is_none() {
        return Vec::new();
    }
    (0..grid.rows.len())
        .map(|row| {
            let field = |name: &str| grid.value(row, name).unwrap_or_default().trim().to_string();
            DeclaredPartition {
                parent: field("parent"),
                partition: field("partition"),
                strategy: field("strategy"),
                key_columns: field("key_columns"),
                bound: field("bound"),
            }
        })
        .filter(|p| !p.parent.is_empty())
        .collect()
}

/// A bound's one value as SQL: `MINVALUE`, `MAXVALUE` and `NULL` as words, a
/// number bare, anything else a string literal (a date, a timestamp, text).
/// A value typed with its quotes keeps them as its delimiters, not as text.
pub fn bound_value(value: &str) -> Result<String, String> {
    let v = value.trim();
    if v.is_empty() {
        return Err("a bound needs a value for every key column".to_string());
    }
    let upper = v.to_ascii_uppercase();
    if matches!(upper.as_str(), "MINVALUE" | "MAXVALUE" | "NULL") {
        return Ok(upper);
    }
    let digits = v.strip_prefix('-').unwrap_or(v);
    let numeric = !digits.is_empty()
        && digits.chars().all(|c| c.is_ascii_digit() || c == '.')
        && digits.chars().filter(|c| *c == '.').count() <= 1
        && !digits.starts_with('.')
        && !digits.ends_with('.');
    if numeric {
        return Ok(v.to_string());
    }
    let inner = if v.len() >= 2 && v.starts_with('\'') && v.ends_with('\'') {
        v[1..v.len() - 1].replace("''", "'")
    } else {
        v.to_string()
    };
    Ok(quote_literal(&inner))
}

/// Splits a LIST bound's values at commas outside quotes: `'de', 'fr'` and
/// `de, fr` are both two values.
pub fn split_list_values(text: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut current = String::new();
    let mut quoted = false;
    let mut chars = text.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '\'' if quoted && chars.peek() == Some(&'\'') => {
                current.push_str("''");
                chars.next();
            }
            '\'' => {
                quoted = !quoted;
                current.push(c);
            }
            ',' if !quoted => {
                out.push(std::mem::take(&mut current));
            }
            _ => current.push(c),
        }
    }
    out.push(current);
    out.into_iter().map(|v| v.trim().to_string()).filter(|v| !v.is_empty()).collect()
}

/// One table's comment and its columns', from `pg_description`, which both
/// servers keep: `objsubid` 0 is the table's own.
pub fn comments_sql(table: &str) -> String {
    format!(
        "SELECT d.objsubid AS sub, coalesce(a.attname::text, '') AS column_name, \
         d.description AS comment \
         FROM pg_description d \
         JOIN pg_class c ON c.oid = d.objoid \
         LEFT JOIN pg_attribute a ON a.attrelid = d.objoid AND a.attnum = d.objsubid \
         WHERE c.relname = {} AND d.classoid = 1259",
        quote_literal(table)
    )
}

/// The table's comment, and each commented column's by name.
pub fn parse_comments(grid: &Grid) -> (Option<String>, std::collections::HashMap<String, String>) {
    let mut table = None;
    let mut columns = std::collections::HashMap::new();
    for row in 0..grid.rows.len() {
        let Some(body) = grid.value(row, "comment").map(str::to_string) else { continue };
        match grid.number(row, "sub").unwrap_or(0) {
            0 => table = Some(body),
            _ => {
                let name = grid.value(row, "column_name").unwrap_or_default().to_string();
                if !name.is_empty() {
                    columns.insert(name, body);
                }
            }
        }
    }
    (table, columns)
}

/// `COMMENT ON TABLE | COLUMN … IS …`; an empty comment removes it (`IS
/// NULL`), as PostgreSQL's does.
pub fn comment_sql(table: &str, column: Option<&str>, body: &str) -> String {
    let target = match column {
        Some(column) => format!("COLUMN {}.{}", quote_ident(table), quote_ident(column)),
        None => format!("TABLE {}", quote_ident(table)),
    };
    let body = if body.trim().is_empty() { "NULL".to_string() } else { quote_literal(body) };
    format!("COMMENT ON {} IS {}", target, body)
}

/// Every logical replication slot. The same view and columns on both
/// servers; RasterizedDB lists its CDC slots there.
pub fn replication_slots_sql() -> &'static str {
    "SELECT slot_name, plugin, database, temporary, active, restart_lsn, confirmed_flush_lsn \
     FROM pg_replication_slots ORDER BY slot_name"
}

pub fn parse_replication_slots(grid: &Grid) -> Vec<ReplicationSlot> {
    let truthy = |v: Option<&str>| matches!(v.map(str::trim), Some("t" | "true" | "TRUE" | "1" | "on"));
    (0..grid.rows.len())
        .map(|row| ReplicationSlot {
            name: grid.value(row, "slot_name").unwrap_or_default().to_string(),
            plugin: grid.value(row, "plugin").unwrap_or_default().to_string(),
            database: grid.value(row, "database").unwrap_or_default().to_string(),
            temporary: truthy(grid.value(row, "temporary")),
            active: truthy(grid.value(row, "active")),
            restart_lsn: grid.value(row, "restart_lsn").unwrap_or_default().to_string(),
            confirmed_flush_lsn: grid.value(row, "confirmed_flush_lsn").unwrap_or_default().to_string(),
        })
        .filter(|slot| !slot.name.is_empty())
        .collect()
}

/// Drops a slot. Refused by both servers while a consumer is attached.
pub fn drop_replication_slot_sql(name: &str) -> String {
    format!("SELECT pg_drop_replication_slot({})", quote_literal(name))
}

/// Every publication. The columns both servers have.
pub fn publications_sql() -> &'static str {
    "SELECT pubname, puballtables FROM pg_publication ORDER BY pubname"
}

/// The tables of every publication, one row each.
pub fn publication_tables_sql() -> &'static str {
    "SELECT pubname, tablename FROM pg_publication_tables ORDER BY pubname, tablename"
}

pub fn parse_publications(publications: &Grid, tables: &Grid) -> Vec<Publication> {
    (0..publications.rows.len())
        .filter_map(|row| {
            let name = publications.value(row, "pubname")?.to_string();
            let all_tables = matches!(publications.value(row, "puballtables"), Some("t" | "true"));
            let tables = (0..tables.rows.len())
                .filter(|_| !all_tables)
                .filter(|r| tables.value(*r, "pubname") == Some(name.as_str()))
                .filter_map(|r| tables.value(r, "tablename").map(str::to_string))
                .collect();
            Some(Publication { name, all_tables, tables })
        })
        .collect()
}

/// `CREATE PUBLICATION` over a comma-separated list of tables, or over every
/// table when the list is empty.
pub fn create_publication_sql(name: &str, tables: &str) -> Result<String, String> {
    let name = name.trim();
    if name.is_empty() {
        return Err("a publication needs a name".to_string());
    }
    let tables: Vec<String> =
        tables.split(',').map(str::trim).filter(|t| !t.is_empty()).map(quote_ident).collect();
    Ok(if tables.is_empty() {
        format!("CREATE PUBLICATION {} FOR ALL TABLES", quote_ident(name))
    } else {
        format!("CREATE PUBLICATION {} FOR TABLE {}", quote_ident(name), tables.join(", "))
    })
}

pub fn drop_publication_sql(name: &str) -> String {
    format!("DROP PUBLICATION {}", quote_ident(name))
}

pub fn parse_restore_report(grid: &Grid) -> Option<RestoreReport> {
    if grid.rows.is_empty() {
        return None;
    }
    Some(RestoreReport {
        snapshot_id: grid.value(0, "snapshot_id").unwrap_or_default().to_string(),
        target_dir: grid.value(0, "target_dir").unwrap_or_default().to_string(),
        recovered_to_lsn: grid.value(0, "recovered_to_lsn").unwrap_or_default().to_string(),
        files_restored: grid.number(0, "files_restored").unwrap_or(0),
        bytes_restored: grid.number(0, "bytes_restored").unwrap_or(0),
        segments_replayed: grid.number(0, "segments_replayed").unwrap_or(0),
        records_applied: grid.number(0, "records_applied").unwrap_or(0),
        records_discarded: grid.number(0, "records_discarded").unwrap_or(0),
    })
}

/// What PostgreSQL can say about its own archiving.
///
/// Shaped as `(metric, value, detail)` so the same panel renders it, and named
/// so the console's health checks — `configured`, `archiving_suspended` — find
/// something meaningful on both sides. `archiving_suspended` is derived: an
/// archiver whose last *failure* is more recent than its last success is not
/// archiving, which is the same silent loss of point-in-time coverage the
/// RasterizedDB flag reports.
const PG_BACKUP_STATUS: &str = "\
SELECT metric, value, detail FROM (
  SELECT 1 AS ord, 'feature_compiled' AS metric, 'true' AS value,
         'PostgreSQL always has WAL archiving; whether it is on is the next row' AS detail
  UNION ALL SELECT 2, 'configured',
    (current_setting('archive_mode') NOT IN ('off'))::text,
    'archive_mode; backups themselves are taken outside the server'
  UNION ALL SELECT 3, 'archive_mode', current_setting('archive_mode'), ''
  UNION ALL SELECT 4, 'archive_command', coalesce(nullif(current_setting('archive_command'), ''), '(unset)'),
    'where archived WAL is sent'
  UNION ALL SELECT 5, 'archive_timeout', current_setting('archive_timeout'),
    'how long a partly-filled segment waits before being archived'
  UNION ALL SELECT 6, 'wal_level', current_setting('wal_level'), ''
  UNION ALL SELECT 7, 'source_directory', current_setting('data_directory'), ''
  UNION ALL SELECT 10, 'archived_count',
    (SELECT archived_count::text FROM pg_stat_archiver), 'WAL files archived successfully'
  UNION ALL SELECT 11, 'last_archived_wal',
    (SELECT coalesce(last_archived_wal, '(none)') FROM pg_stat_archiver), ''
  UNION ALL SELECT 12, 'last_archived_time',
    (SELECT coalesce(last_archived_time::text, '(never)') FROM pg_stat_archiver), ''
  UNION ALL SELECT 13, 'failed_count',
    (SELECT failed_count::text FROM pg_stat_archiver), 'archive_command failures'
  UNION ALL SELECT 14, 'last_failed_wal',
    (SELECT coalesce(last_failed_wal, '(none)') FROM pg_stat_archiver), ''
  UNION ALL SELECT 15, 'last_failed_time',
    (SELECT coalesce(last_failed_time::text, '(never)') FROM pg_stat_archiver), ''
  UNION ALL SELECT 16, 'archiving_suspended',
    (SELECT (last_failed_time IS NOT NULL
             AND (last_archived_time IS NULL OR last_failed_time > last_archived_time))::text
       FROM pg_stat_archiver),
    'the last archive attempt failed, so point-in-time coverage stops there'
  UNION ALL SELECT 20, 'in_recovery', pg_is_in_recovery()::text,
    'this server is a standby or is replaying a restore'
  UNION ALL SELECT 21, 'current_wal_lsn',
    CASE WHEN pg_is_in_recovery() THEN pg_last_wal_replay_lsn()::text
         ELSE pg_current_wal_lsn()::text END, ''
) s ORDER BY ord";

// ---------------------------------------------------------------------------
// Importing another database
// ---------------------------------------------------------------------------

/// Where an import reads from, and what it should leave out.
#[derive(Debug, Clone, PartialEq)]
pub struct ImportRequest {
    pub host: String,
    pub port: String,
    pub database: String,
    pub user: String,
    pub password: String,
    pub sslmode: SslMode,
    pub schema: String,
    /// Comma-separated. Empty means every table.
    pub exclude: String,
    pub target: String,
    /// Work out what would happen and report it, creating nothing.
    pub dry_run: bool,
    /// Leave primary keys, unique constraints and foreign keys off the target.
    pub skip_constraints: bool,
}

impl Default for ImportRequest {
    fn default() -> Self {
        Self {
            host: "127.0.0.1".to_string(),
            port: "5432".to_string(),
            database: String::new(),
            user: String::new(),
            password: String::new(),
            sslmode: SslMode::Prefer,
            schema: "public".to_string(),
            exclude: String::new(),
            target: String::new(),
            // On by default. An import creates a database and streams every
            // row of another one into it; the first thing anyone should do is
            // find out what it plans to do, and making them opt *out* of that
            // is the wrong way round.
            dry_run: true,
            skip_constraints: false,
        }
    }
}

/// What the source server does about TLS.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SslMode {
    Disable,
    #[default]
    Prefer,
    Require,
    VerifyFull,
}

impl SslMode {
    pub const ALL: [SslMode; 4] =
        [SslMode::Disable, SslMode::Prefer, SslMode::Require, SslMode::VerifyFull];

    pub fn label(&self) -> &'static str {
        match self {
            SslMode::Disable => "disable",
            SslMode::Prefer => "prefer",
            SslMode::Require => "require",
            SslMode::VerifyFull => "verify-full",
        }
    }

    /// What it does and does not protect, for the line under the picker.
    ///
    /// `require` is worth being explicit about: it is libpq's meaning, which
    /// stops a passive eavesdropper and nothing else. An import sends a
    /// password and then every row of a database, so the difference between
    /// `require` and `verify-full` across an untrusted network is the whole
    /// database.
    pub fn caveat(&self) -> &'static str {
        match self {
            SslMode::Disable => {
                "The password and every row cross the network in cleartext."
            }
            SslMode::Prefer => {
                "Encrypts if the source offers it, otherwise cleartext. Nothing is verified."
            }
            SslMode::Require => {
                "Encrypted, but the source is not identified — anyone able to intercept the \
                 connection can present their own certificate and read the password and every \
                 row. Use verify-full across a network you do not trust."
            }
            SslMode::VerifyFull => "Encrypted, and the source's certificate is checked.",
        }
    }
}

impl std::fmt::Display for SslMode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.label())
    }
}

/// Whether this server can import from PostgreSQL at all.
pub fn import_is_supported(flavor: Flavor) -> bool {
    matches!(flavor, Flavor::Rasterized)
}

/// Builds the `IMPORT DATABASE` statement.
///
/// Every value goes in as a quoted literal, so a password with a quote in it
/// survives and cannot end the statement early.
pub fn import_sql(request: &ImportRequest) -> Result<String, String> {
    let host = request.host.trim();
    let database = request.database.trim();
    let user = request.user.trim();
    let target = request.target.trim();

    if host.is_empty() {
        return Err("the source needs a host".to_string());
    }
    if database.is_empty() {
        return Err("the source needs a database name".to_string());
    }
    if user.is_empty() {
        return Err("the source needs a user".to_string());
    }
    if target.is_empty() {
        return Err("name the database to import into".to_string());
    }
    let port: u16 = request
        .port
        .trim()
        .parse()
        .map_err(|_| format!("{:?} is not a port", request.port.trim()))?;

    let mut sql = format!(
        "IMPORT DATABASE FROM POSTGRES HOST {} PORT {} DATABASE {} USER {} PASSWORD {} SSLMODE {}",
        quote_literal(host),
        port,
        quote_literal(database),
        quote_literal(user),
        quote_literal(&request.password),
        quote_literal(request.sslmode.label()),
    );

    let schema = request.schema.trim();
    if !schema.is_empty() {
        sql.push_str(&format!(" SCHEMA {}", quote_literal(schema)));
    }

    let excluded: Vec<&str> = request
        .exclude
        .split(',')
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .collect();
    if !excluded.is_empty() {
        sql.push_str(&format!(" EXCLUDE TABLES ({})", excluded.join(", ")));
    }

    if request.skip_constraints {
        sql.push_str(" WITHOUT CONSTRAINTS");
    }
    if request.dry_run {
        sql.push_str(" DRY RUN");
    }

    sql.push_str(&format!(" INTO {}", target));
    Ok(sql)
}

/// The report an import returns, one line per row of its result.
/// Reads a result whose rows are lines of prose rather than fields.
///
/// The first column, whatever it is called. Several surfaces answer this way —
/// a rebalance plan, a filter tuning statement — and each names its one column
/// after itself, so matching on the name would need a list of them.
pub fn parse_report_lines(grid: &Grid) -> Vec<String> {
    (0..grid.rows.len())
        .filter_map(|row| grid.rows[row].first().and_then(|value| value.clone()))
        .map(|line| line.trim().to_string())
        .filter(|line| !line.is_empty())
        .collect()
}

pub fn parse_import_report(grid: &Grid) -> Vec<String> {
    (0..grid.rows.len())
        .map(|row| {
            grid.value(row, "import")
                .or_else(|| grid.rows[row].first().and_then(|v| v.as_deref()))
                .unwrap_or_default()
                .to_string()
        })
        .collect()
}

// ---------------------------------------------------------------------------
// Replication
// ---------------------------------------------------------------------------

/// Node state and counters, as `(metric, value, detail)`.
pub fn replication_stats_sql(flavor: Flavor) -> &'static str {
    match flavor {
        Flavor::Rasterized => "SHOW REPLICATION STATS",
        Flavor::Postgres => PG_REPLICATION_STATS,
    }
}

/// The cluster map as the connected node serves it: a shard answers from
/// its map, a gateway passes it to its home shard. PostgreSQL has no such
/// statement, and the page says so instead of sending one.
pub fn shards_sql(flavor: Flavor) -> Option<&'static str> {
    match flavor {
        Flavor::Rasterized => Some("SHOW SHARDS"),
        Flavor::Postgres => None,
    }
}

/// The gateway's own rows (a shard refuses the statement).
pub const SHOW_GATEWAY_SQL: &str = "SHOW GATEWAY";

/// A refusal for this login (SQLSTATE 42501, insufficient privilege), as a
/// cloud database's login gets for the server's own state: not "this server
/// lacks the statement".
pub fn refused_to_login(error: &str) -> bool {
    error.contains("42501")
}

/// What the settings page says once the server refused them to this login.
pub const RESTRICTED_CONFIG: &str = "42501: this login reaches its own database only: the server's settings are the operator's \
     (a RasterizedDB Cloud database, or any login in strict tenant mode)";

/// What a server-wide page says to such a login.
pub const RESTRICTED_BODY: &str = "This login reaches its own database only: a RasterizedDB Cloud database, or any login on a \
     server in strict tenant mode. The server's settings, storage, replication and cluster map are the operator's. Your \
     database's tables, statements, key/value store, broker and roles are on the other pages.";
/// Per-partition load on the shard reached.
pub const SHOW_SHARD_LOAD_SQL: &str = "SHOW SHARD LOAD";
/// Two-phase parts prepared on the shard reached.
pub const SHOW_PREPARED_SQL: &str = "SHOW PREPARED TRANSACTIONS";
/// The reached shard's Raft group, the clone split it is a side of, and its
/// commit clock (1.2.10). Read only: `rdb-shard` changes members and splits.
pub const SHOW_SHARD_MEMBERS_SQL: &str = "SHOW SHARD MEMBERS";
pub const SHOW_SHARD_SPLIT_SQL: &str = "SHOW SHARD SPLIT";
pub const SHOW_SHARD_CLOCK_SQL: &str = "SHOW SHARD CLOCK";

pub fn parse_shard_members(grid: &Grid) -> Vec<ShardMember> {
    if grid.column_index("matched").is_none() || grid.column_index("role").is_none() {
        return Vec::new();
    }
    (0..grid.rows.len())
        .map(|row| ShardMember {
            id: grid.number(row, "id").unwrap_or(0),
            role: grid.value(row, "role").unwrap_or_default().to_string(),
            own: grid.flag(row, "self").unwrap_or(false),
            address: grid.value(row, "address").map(str::to_string),
            matched: grid.number(row, "matched"),
            last_index: grid.number(row, "last_index").unwrap_or(0),
        })
        .collect()
}

pub fn parse_shard_split(grid: &Grid) -> Vec<ShardSplit> {
    if grid.column_index("side").is_none() {
        return Vec::new();
    }
    let v = |row: usize, c: &str| grid.value(row, c).unwrap_or_default().to_string();
    (0..grid.rows.len())
        .map(|row| ShardSplit {
            side: v(row, "side"),
            state: v(row, "state"),
            shard: grid.number(row, "shard").unwrap_or(0),
            lo: v(row, "lo"),
            hi: v(row, "hi"),
            id: v(row, "id"),
        })
        .collect()
}

pub fn parse_shard_clock(grid: &Grid) -> Option<ShardClock> {
    let stamping = grid.value(0, "stamping")?.to_string();
    Some(ShardClock {
        stamping,
        clock_ms: grid.number(0, "clock_ms"),
        prepared: grid.number(0, "prepared").unwrap_or(0),
        open_snapshots: grid.number(0, "open_snapshots").unwrap_or(0),
    })
}

/// A gateway's rebalance: the planner's moves, a run, and the run's state.
pub const SHOW_REBALANCE_PLAN_SQL: &str = "SHOW REBALANCE PLAN";
pub const REBALANCE_SQL: &str = "REBALANCE CLUSTER";
pub const SHOW_REBALANCE_STATUS_SQL: &str = "SHOW REBALANCE STATUS";

/// `SHOW REBALANCE PLAN`'s rows; empty for anything else.
pub fn parse_rebalance_plan(grid: &Grid) -> Vec<RebalanceStep> {
    if grid.column_index("kind").is_none() {
        return Vec::new();
    }
    let v = |row: usize, c: &str| grid.value(row, c).unwrap_or_default().to_string();
    (0..grid.rows.len())
        .map(|row| RebalanceStep {
            kind: v(row, "kind"),
            shard: v(row, "shard"),
            to_shard: v(row, "to_shard"),
            lo: v(row, "lo_block"),
            hi: v(row, "hi_block"),
            bytes: v(row, "bytes"),
            before: v(row, "load_before"),
            after: v(row, "load_after"),
        })
        .collect()
}

/// `SHOW SHARDS` into the page's shards and map identity.
pub fn parse_shards(grid: &Grid, into: &mut ShardsSnapshot) {
    into.supported = grid.column_index("shard_id").is_some();
    into.shards = (0..grid.rows.len())
        .map(|row| ShardInfo {
            id: grid.number(row, "shard_id").unwrap_or(0),
            this: grid.flag(row, "this_shard").unwrap_or(false),
            address: grid.value(row, "address").unwrap_or_default().to_string(),
            standbys: grid
                .value(row, "standbys")
                .unwrap_or_default()
                .split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(String::from)
                .collect(),
            ranges: grid.number(row, "ranges").unwrap_or(0),
            blocks: grid.number(row, "blocks").unwrap_or(0),
        })
        .collect();
    if !grid.rows.is_empty() {
        into.map_epoch = grid.number(0, "map_epoch");
        into.cluster_id = grid.value(0, "cluster_id").unwrap_or_default().to_string();
        into.map_digest = grid.value(0, "map_digest").unwrap_or_default().to_string();
    }
}

/// `SHOW GATEWAY`'s `(name, value)` rows; empty for anything else.
pub fn parse_gateway(grid: &Grid) -> Vec<(String, String)> {
    if grid.column_index("name").is_none() || grid.column_index("value").is_none() {
        return Vec::new();
    }
    (0..grid.rows.len())
        .map(|row| (grid.value(row, "name").unwrap_or_default().to_string(), grid.value(row, "value").unwrap_or_default().to_string()))
        .collect()
}

/// `SHOW SHARD LOAD` summed per table, the biggest first.
pub fn parse_shard_load(grid: &Grid) -> Vec<TableLoad> {
    if grid.column_index("table_name").is_none() {
        return Vec::new();
    }
    let mut by_table: Vec<TableLoad> = Vec::new();
    for row in 0..grid.rows.len() {
        let table = grid.value(row, "table_name").unwrap_or_default();
        let at = match by_table.iter().position(|t| t.table == table) {
            Some(i) => i,
            None => {
                by_table.push(TableLoad { table: table.to_string(), partitions: 0, row_slots: 0, bytes: 0 });
                by_table.len() - 1
            }
        };
        let t = &mut by_table[at];
        t.partitions += 1;
        t.row_slots += grid.number(row, "row_slots").unwrap_or(0);
        t.bytes += grid.number(row, "total_bytes").unwrap_or(0);
    }
    by_table.sort_by(|a, b| b.bytes.cmp(&a.bytes).then_with(|| a.table.cmp(&b.table)));
    by_table
}

/// `SHOW PREPARED TRANSACTIONS`' global ids.
pub fn parse_prepared(grid: &Grid) -> Vec<String> {
    if grid.column_index("gid").is_none() {
        return Vec::new();
    }
    (0..grid.rows.len()).filter_map(|row| grid.value(row, "gid").map(String::from)).collect()
}

/// A row per peer.
///
/// The two servers replicate in opposite directions and the page says so.
/// RasterizedDB is multi-master: every node accepts writes and ships them to
/// the others, so a "peer" is somewhere this node sends to. PostgreSQL streams
/// from a primary to standbys, so a row of `pg_stat_replication` is a standby
/// *receiving* from here. The columns are the same because the questions are —
/// who is it, is it connected, how far behind — but the direction is not, which
/// is why the page labels it rather than leaving it implied.
pub fn replication_peers_sql(flavor: Flavor) -> &'static str {
    match flavor {
        Flavor::Rasterized => "SHOW REPLICATION PEER STATUS",
        Flavor::Postgres => PG_REPLICATION_PEERS,
    }
}

/// Whether this dialect lets the console change replication from here.
pub fn replication_is_manageable(flavor: Flavor) -> bool {
    matches!(flavor, Flavor::Rasterized)
}

pub fn replication_enable_sql(enable: bool) -> &'static str {
    if enable { "REPLICATION ENABLE" } else { "REPLICATION DISABLE" }
}

pub fn peer_pause_sql(peer: &str, pause: bool) -> String {
    format!(
        "REPLICATION {} PEER {}",
        if pause { "PAUSE" } else { "RESUME" },
        quote_literal(peer)
    )
}

/// Re-sends a peer's whole stream from the beginning of what is retained.
pub fn peer_resync_sql(peer: &str) -> String {
    format!("REPLICATION RESYNC PEER {}", quote_literal(peer))
}

pub fn peer_drop_sql(peer: &str) -> String {
    format!("REPLICATION DROP PEER {}", quote_literal(peer))
}

pub fn peer_add_sql(peer: &str, address: &str) -> Result<String, String> {
    if peer.trim().is_empty() {
        return Err("a peer needs a name".to_string());
    }
    if address.trim().is_empty() {
        return Err("a peer needs an address, as in 10.0.0.2:61171".to_string());
    }
    Ok(format!(
        "REPLICATION ADD PEER {} ADDRESS {}",
        quote_literal(peer.trim()),
        quote_literal(address.trim())
    ))
}

// ---------------------------------------------------------------------------
// Storage placement
// ---------------------------------------------------------------------------
//
// RasterizedDB's storage pool and PostgreSQL's tablespaces answer the same
// question — which directory does this table's data live in, and how much room
// is left there — so the page renders both with the same columns. What differs
// is who decides: RasterizedDB has a placement *policy* that picks a directory
// per `CREATE TABLE` and a rebalance that moves tables afterwards, while
// PostgreSQL places a table where the statement or `default_tablespace` says
// and never moves one on its own. So the panel is read-write against one and
// read-only against the other, which the page says rather than leaving the
// buttons there and failing.

/// Pool-wide state, as `(metric, value, detail)`.
pub fn storage_stats_sql(flavor: Flavor) -> &'static str {
    match flavor {
        Flavor::Rasterized => "SHOW STORAGE STATS",
        Flavor::Postgres => PG_STORAGE_STATS,
    }
}

/// A row per directory.
pub fn storage_locations_sql(flavor: Flavor) -> &'static str {
    match flavor {
        Flavor::Rasterized => "SHOW STORAGE LOCATIONS",
        Flavor::Postgres => PG_STORAGE_LOCATIONS,
    }
}

/// A row per table, saying which directory holds it.
pub fn storage_placements_sql(flavor: Flavor) -> &'static str {
    match flavor {
        Flavor::Rasterized => "SHOW STORAGE PLACEMENTS",
        Flavor::Postgres => PG_STORAGE_PLACEMENTS,
    }
}

/// A row per key/value store. PostgreSQL has nothing that matches.
pub fn storage_stores_sql(flavor: Flavor) -> Option<&'static str> {
    match flavor {
        Flavor::Rasterized => Some("SHOW STORAGE STORES"),
        Flavor::Postgres => None,
    }
}

/// Whether this dialect lets the console change placement from here.
pub fn storage_is_manageable(flavor: Flavor) -> bool {
    matches!(flavor, Flavor::Rasterized)
}

pub fn storage_add_location_sql(
    path: &str,
    role: &str,
    weight: &str,
) -> Result<String, String> {
    let path = path.trim();
    if path.is_empty() {
        return Err("a location needs a path".to_string());
    }
    // Checked here as well as by the server, because the server's refusal
    // arrives as a failed statement and this arrives as the user types.
    if !path.starts_with('/') && !path.contains(":\\") {
        return Err(format!(
            "{} is relative; a storage location must be an absolute path",
            path
        ));
    }

    let weight = weight.trim();
    let weight: u32 = if weight.is_empty() {
        1
    } else {
        weight.parse().map_err(|_| "weight must be a whole number".to_string())?
    };
    if weight == 0 {
        return Err("weight must be at least 1; disable a location to take it out".to_string());
    }

    Ok(format!(
        "STORAGE ADD LOCATION {} WITH (ROLE = {}, WEIGHT = {})",
        quote_literal(path),
        quote_literal(role),
        weight
    ))
}

pub fn storage_drop_location_sql(path: &str) -> String {
    format!("STORAGE DROP LOCATION {}", quote_literal(path))
}

pub fn storage_enable_location_sql(path: &str, enable: bool) -> String {
    format!(
        "STORAGE {} LOCATION {}",
        if enable { "ENABLE" } else { "DISABLE" },
        quote_literal(path)
    )
}

pub fn storage_set_role_sql(path: &str, role: &str) -> String {
    format!(
        "STORAGE ALTER LOCATION {} SET ROLE = {}",
        quote_literal(path),
        quote_literal(role)
    )
}

pub fn storage_set_weight_sql(path: &str, weight: u32) -> String {
    format!("STORAGE ALTER LOCATION {} SET WEIGHT = {}", quote_literal(path), weight)
}

pub fn storage_set_policy_sql(policy: &str) -> String {
    format!("STORAGE SET POLICY = {}", quote_literal(policy))
}

pub fn storage_set_min_free_sql(size: &str) -> Result<String, String> {
    let size = size.trim();
    if size.is_empty() {
        return Err("a floor needs a size, as in 2GiB".to_string());
    }
    Ok(format!("STORAGE SET MIN_FREE = {}", quote_literal(size)))
}

pub fn storage_move_table_sql(table: &str, path: &str) -> String {
    format!("STORAGE MOVE TABLE {} TO {}", quote_ident(table), quote_literal(path))
}

pub fn storage_rebalance_sql(dry_run: bool) -> &'static str {
    if dry_run { "STORAGE REBALANCE DRY RUN" } else { "STORAGE REBALANCE" }
}

pub fn parse_storage_locations(grid: &Grid) -> Vec<StorageLocation> {
    (0..grid.rows.len())
        .map(|row| StorageLocation {
            path: grid.value(row, "location").unwrap_or_default().to_string(),
            role: grid.value(row, "role").unwrap_or_default().to_string(),
            weight: grid.number(row, "weight").unwrap_or(1),
            enabled: grid.flag(row, "enabled").unwrap_or(true),
            is_root: grid.flag(row, "is_database_directory").unwrap_or(false),
            tables: grid.number(row, "tables").unwrap_or(0),
            available_bytes: grid.number(row, "available_bytes").unwrap_or(0),
            total_bytes: grid.number(row, "total_bytes").unwrap_or(0),
        })
        .collect()
}

pub fn parse_storage_stores(grid: &Grid) -> Vec<KvStore> {
    let text = |row: usize, column: &str| grid.value(row, column).unwrap_or_default().to_string();
    (0..grid.rows.len())
        .map(|row| KvStore {
            name: text(row, "store"),
            kind: text(row, "kind"),
            endpoint: text(row, "endpoint"),
            region: text(row, "region"),
            bucket: text(row, "bucket"),
            prefix: text(row, "prefix"),
            addressing: text(row, "addressing"),
            settings: text(row, "settings"),
            credentials: text(row, "credentials"),
            tables: grid.number(row, "tables").unwrap_or(0),
            opened: grid.flag(row, "opened").unwrap_or(false),
            supported: grid.flag(row, "supported").unwrap_or(true),
        })
        .collect()
}

pub fn parse_storage_placements(grid: &Grid) -> Vec<TablePlacement> {
    (0..grid.rows.len())
        .map(|row| TablePlacement {
            table: grid.value(row, "table_name").unwrap_or_default().to_string(),
            location: grid.value(row, "location").unwrap_or_default().to_string(),
            mirrored: grid.flag(row, "mirrored").unwrap_or(false),
        })
        .collect()
}

/// PostgreSQL's tablespaces, named to match so the same panel renders them.
///
/// `policy` is reported as the `default_tablespace` setting, because that is
/// genuinely what decides where a `CREATE TABLE` with no `TABLESPACE` clause
/// puts its data — the same role the placement policy plays. An empty setting
/// means `pg_default`, which is what the `COALESCE` says rather than leaving
/// the field blank.
const PG_STORAGE_STATS: &str = "\
SELECT metric, value, detail FROM (
  SELECT 1 AS ord, 'policy' AS metric,
    COALESCE(NULLIF(current_setting('default_tablespace'), ''), 'pg_default') AS value,
    'where a CREATE TABLE with no TABLESPACE clause puts its data' AS detail
  UNION ALL SELECT 2, 'min_free_bytes', '0',
    'PostgreSQL has no free-space floor; it writes until the filesystem refuses'
  UNION ALL SELECT 3, 'root',
    COALESCE((SELECT setting FROM pg_settings WHERE name = 'data_directory'), ''),
    'the data directory'
  UNION ALL SELECT 4, 'locations', (SELECT count(*)::text FROM pg_tablespace),
    'tablespaces on this server'
  UNION ALL SELECT 5, 'primaries', (SELECT count(*)::text FROM pg_tablespace),
    'every tablespace can hold tables'
  UNION ALL SELECT 6, 'backups', '0',
    'PostgreSQL does not mirror a tablespace; that is what replication is for'
  UNION ALL SELECT 7, 'disabled', '0', 'a tablespace is never taken out of service'
  UNION ALL SELECT 8, 'tables',
    (SELECT count(*)::text FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
     WHERE c.relkind IN ('r','p') AND n.nspname NOT IN ('pg_catalog','information_schema')),
    'ordinary tables in this database'
  UNION ALL SELECT 9, 'next_placement',
    COALESCE(NULLIF(current_setting('default_tablespace'), ''), 'pg_default'),
    'where a table created now would go'
) s ORDER BY ord";

/// One row per tablespace.
///
/// Free space is not reported: PostgreSQL exposes no per-tablespace figure, and
/// working one out would mean resolving each location to a filesystem from
/// inside the server. Zero here is what the page reads as "not known", which is
/// the honest answer rather than a wrong number.
const PG_STORAGE_LOCATIONS: &str = "\
SELECT
  COALESCE(NULLIF(pg_catalog.pg_tablespace_location(t.oid), ''),
           (SELECT setting FROM pg_settings WHERE name = 'data_directory'),
           t.spcname) AS location,
  'primary'::text AS role,
  1::bigint AS weight,
  true AS enabled,
  (t.spcname = 'pg_default') AS is_database_directory,
  (SELECT count(*) FROM pg_class c
     WHERE c.relkind IN ('r','p')
       AND COALESCE(NULLIF(c.reltablespace, 0), (SELECT dattablespace FROM pg_database
                                                 WHERE datname = current_database())) = t.oid
  )::bigint AS tables,
  0::bigint AS available_bytes,
  0::bigint AS total_bytes
FROM pg_tablespace t
ORDER BY (t.spcname = 'pg_default') DESC, t.spcname";

/// One row per table, resolving the tablespace a table inherits when its own is
/// unset — which is how PostgreSQL records "the database's default" and reads
/// as no tablespace at all if taken literally.
const PG_STORAGE_PLACEMENTS: &str = "\
SELECT
  c.relname AS table_name,
  COALESCE(NULLIF(pg_catalog.pg_tablespace_location(
             COALESCE(NULLIF(c.reltablespace, 0),
                      (SELECT dattablespace FROM pg_database WHERE datname = current_database()))
           ), ''),
           (SELECT setting FROM pg_settings WHERE name = 'data_directory')) AS location,
  false AS mirrored
FROM pg_class c
JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE c.relkind IN ('r','p')
  AND n.nspname NOT IN ('pg_catalog', 'information_schema')
ORDER BY c.relname";

pub fn parse_peers(grid: &Grid) -> Vec<PeerStatus> {
    (0..grid.rows.len())
        .map(|row| PeerStatus {
            name: grid.value(row, "peer").unwrap_or_default().to_string(),
            address: grid.value(row, "address").unwrap_or_default().to_string(),
            remote_node: grid.number(row, "remote_node").unwrap_or(0),
            connected: grid.flag(row, "connected").unwrap_or(false),
            paused: grid.flag(row, "paused").unwrap_or(false),
            acked_seq: grid.number(row, "acked_seq").unwrap_or(0),
            lag: grid.number(row, "lag").unwrap_or(0),
            queued: grid.number(row, "queued").unwrap_or(0),
            records_sent: grid.number(row, "records_sent").unwrap_or(0),
            batches_sent: grid.number(row, "batches_sent").unwrap_or(0),
            dropped: grid.number(row, "dropped").unwrap_or(0),
            codec: grid.value(row, "codec").unwrap_or_default().to_string(),
            last_ratio: grid.value(row, "last_ratio").unwrap_or_default().to_string(),
            last_error: grid.value(row, "last_error").unwrap_or_default().to_string(),
        })
        .collect()
}

/// PostgreSQL's side, named to match so the same panel renders it.
///
/// `active` means something different here and the detail says so: a
/// PostgreSQL primary is "replicating" when a standby is streaming from it,
/// which is a property of who connected rather than a switch on this server.
const PG_REPLICATION_STATS: &str = "\
SELECT metric, value, detail FROM (
  SELECT 1 AS ord, 'active' AS metric,
    (EXISTS (SELECT 1 FROM pg_stat_replication) OR pg_is_in_recovery())::text AS value,
    'a standby is streaming from here, or this server is one' AS detail
  UNION ALL SELECT 2, 'role', CASE WHEN pg_is_in_recovery() THEN 'standby' ELSE 'primary' END, ''
  UNION ALL SELECT 3, 'node_id', (SELECT system_identifier::text FROM pg_control_system()),
    'the cluster identifier this server was initialised with'
  UNION ALL SELECT 4, 'cluster', coalesce(nullif(current_setting('cluster_name'), ''), '(unset)'), ''
  UNION ALL SELECT 5, 'listen',
    current_setting('listen_addresses') || ':' || current_setting('port'), ''
  UNION ALL SELECT 6, 'mode', current_setting('synchronous_commit'),
    'how long a commit waits for its standbys'
  UNION ALL SELECT 7, 'synchronous_standby_names',
    coalesce(nullif(current_setting('synchronous_standby_names'), ''), '(none)'), ''
  UNION ALL SELECT 8, 'wal_level', current_setting('wal_level'), ''
  UNION ALL SELECT 10, 'peers', (SELECT count(*)::text FROM pg_stat_replication),
    'standbys streaming from this server'
  UNION ALL SELECT 11, 'peers_connected',
    (SELECT count(*) FILTER (WHERE state = 'streaming')::text FROM pg_stat_replication), ''
  UNION ALL SELECT 12, 'replication_slots',
    (SELECT count(*)::text FROM pg_replication_slots), ''
  UNION ALL SELECT 13, 'inactive_slots',
    (SELECT count(*) FILTER (WHERE NOT active)::text FROM pg_replication_slots),
    'a slot nobody is using still holds WAL, and will fill the disk'
  UNION ALL SELECT 20, 'local_sequence',
    CASE WHEN pg_is_in_recovery() THEN pg_last_wal_replay_lsn()::text
         ELSE pg_current_wal_lsn()::text END, ''
  UNION ALL SELECT 21, 'max_peer_lag',
    coalesce((SELECT max(pg_wal_lsn_diff(sent_lsn, replay_lsn))::bigint::text
                FROM pg_stat_replication), '0'),
    'bytes the furthest-behind standby has not replayed'
  UNION ALL SELECT 30, 'max_wal_senders', current_setting('max_wal_senders'), ''
  UNION ALL SELECT 31, 'wal_keep_size', current_setting('wal_keep_size'),
    'history kept for a standby that falls behind'
) s ORDER BY ord";

/// One row per streaming standby. Column names match the RasterizedDB form.
///
/// `lag` is in **bytes of WAL** here and in **transactions** there — the same
/// question with different units, which the page labels rather than silently
/// mixing.
const PG_REPLICATION_PEERS: &str = "\
SELECT
  coalesce(nullif(application_name, ''), client_addr::text, 'standby')::text AS peer,
  coalesce(client_addr::text || ':' || client_port::text, '(local)')         AS address,
  pid::text                                                                  AS remote_node,
  (state = 'streaming')::text                                                AS connected,
  (state = 'backup' OR state = 'startup')::text                              AS paused,
  coalesce(pg_wal_lsn_diff(replay_lsn, '0/0')::bigint, 0)::text              AS acked_seq,
  coalesce(pg_wal_lsn_diff(sent_lsn, replay_lsn)::bigint, 0)::text           AS lag,
  coalesce(pg_wal_lsn_diff(sent_lsn, flush_lsn)::bigint, 0)::text            AS queued,
  coalesce(pg_wal_lsn_diff(sent_lsn, '0/0')::bigint, 0)::text                AS records_sent,
  '0'                                                                        AS batches_sent,
  '0'                                                                        AS dropped,
  coalesce(state, '')                                                        AS codec,
  coalesce(sync_state, '')                                                   AS last_ratio,
  coalesce(reply_time::text, '')                                             AS last_error
FROM pg_stat_replication
ORDER BY peer";

// ---------------------------------------------------------------------------
// Parsing — one implementation, because the column names agree
// ---------------------------------------------------------------------------

pub fn parse_stats(grid: &Grid) -> Vec<Stat> {
    (0..grid.rows.len())
        .map(|row| Stat {
            metric: grid.value(row, "metric").unwrap_or_default().to_string(),
            value: grid.value(row, "value").unwrap_or_default().to_string(),
            detail: grid.value(row, "detail").unwrap_or_default().to_string(),
        })
        .collect()
}

pub fn parse_tables(grid: &Grid) -> Vec<TableInfo> {
    (0..grid.rows.len())
        .map(|row| TableInfo {
            name: grid.value(row, "table_name").unwrap_or_default().to_string(),
            // Empty from a server that does not report it, which the badge
            // reads as "nothing to say" rather than as a kind of storage.
            storage: grid.value(row, "storage").unwrap_or_default().trim().to_string(),
            row_slots: grid.number(row, "row_slots").unwrap_or(0),
            columns: grid.number(row, "columns").unwrap_or(0),
            data_bytes: grid.number(row, "data_bytes").unwrap_or(0),
            index_bytes: grid.number(row, "index_bytes").unwrap_or(0),
            total_bytes: grid.number(row, "total_bytes").unwrap_or(0),
            reclaimable_bytes: grid.number(row, "reclaimable_bytes").unwrap_or(0),
            primary_key: grid.value(row, "primary_key").unwrap_or_default().to_string(),
            immutable: grid.flag(row, "immutable").unwrap_or(false),
            indexed: grid.flag(row, "filters_ready").unwrap_or(true),
        })
        .collect()
}

pub fn parse_columns(grid: &Grid) -> Vec<ColumnInfo> {
    (0..grid.rows.len())
        .filter(|row| !grid.flag(*row, "is_dropped").unwrap_or(false))
        .map(|row| ColumnInfo {
            position: grid.number(row, "position").unwrap_or(0),
            name: grid.value(row, "column_name").unwrap_or_default().to_string(),
            data_type: grid.value(row, "data_type").unwrap_or_default().to_string(),
            nullable: grid.flag(row, "nullable").unwrap_or(true),
            unique: grid.flag(row, "is_unique").unwrap_or(false),
            primary_key: grid.flag(row, "is_primary_key").unwrap_or(false),
            default: grid.value(row, "default_expression").unwrap_or_default().to_string(),
            indexed: grid.flag(row, "is_indexed").unwrap_or(false),
            json_table: grid.value(row, "json_table").unwrap_or_default().to_string(),
        })
        .collect()
}

/// One table's indexes, from [`indexes_sql`].
///
/// `primary_columns` is the table's primary key as `SHOW COLUMNS` flags it,
/// used only when the grid has no `constraint_type` (RasterizedDB's
/// [`indexes_fallback_sql`]), which does not say which index is the key's. There a unique index is the primary key's when it is
/// named `<table>_pkey`, as the engine names it, or covers exactly the flagged
/// columns. Erring towards "primary" only hides a button; erring the other way
/// offers one the server answers with success and ignores.
pub fn parse_indexes(grid: &Grid, primary_columns: &[&str]) -> Vec<IndexInfo> {
    let says_owner = grid.column_index("constraint_type").is_some();
    (0..grid.rows.len())
        .map(|row| {
            let name = grid.value(row, "indexname").unwrap_or_default().to_string();
            let definition = grid.value(row, "indexdef").unwrap_or_default().to_string();
            let (unique, method, columns) = parse_index_def(&definition)
                .unwrap_or_else(|| (false, String::new(), String::new()));
            let owner = if says_owner {
                match grid.value(row, "constraint_type").unwrap_or_default() {
                    "primary" => IndexOwner::Primary,
                    "unique" => IndexOwner::Unique,
                    _ => IndexOwner::Declared,
                }
            } else if !unique {
                IndexOwner::Declared
            } else if name.ends_with("_pkey") || same_columns(&columns, primary_columns) {
                IndexOwner::Primary
            } else {
                IndexOwner::Unique
            };
            IndexInfo { name, method, columns, unique, owner, definition }
        })
        .collect()
}

/// Whether an index's column list is exactly `wanted`, in any order.
fn same_columns(columns: &str, wanted: &[&str]) -> bool {
    if wanted.is_empty() {
        return false;
    }
    let mut have: Vec<String> = columns
        .split(',')
        .map(|c| c.trim().trim_matches('"').to_ascii_lowercase())
        .collect();
    let mut want: Vec<String> = wanted.iter().map(|c| c.to_ascii_lowercase()).collect();
    have.sort();
    want.sort();
    have == want
}

/// Reads `CREATE [UNIQUE] INDEX <name> ON <table> USING <method> (<columns>) …`
/// into whether it is unique, the method, and what is inside the parentheses.
///
/// A scan rather than a split, because every part of this can hold the words
/// and characters a split would cut on: a quoted name containing ` USING `, a
/// path `((doc->>'a(b'))` with a bracket inside a literal, an operator class
/// after the column. Quotes are skipped whole and brackets counted, so only a
/// top-level `USING` and its own closing bracket end anything. `None` for a
/// definition not in this shape.
pub fn parse_index_def(definition: &str) -> Option<(bool, String, String)> {
    let unique = definition
        .trim_start()
        .get(..19)
        .is_some_and(|head| head.eq_ignore_ascii_case("CREATE UNIQUE INDEX"));

    let bytes = definition.as_bytes();
    let mut i = 0;
    let mut using = None;
    while i < bytes.len() {
        match bytes[i] {
            quote @ (b'"' | b'\'') => i = skip_quoted(bytes, i, quote),
            b'(' => return None,
            _ if is_word_at(bytes, i, b"USING") => {
                using = Some(i + 5);
                break;
            }
            _ => i += 1,
        }
    }
    let mut i = using?;

    while i < bytes.len() && bytes[i].is_ascii_whitespace() {
        i += 1;
    }
    let method_start = i;
    while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
        i += 1;
    }
    let method = definition[method_start..i].to_ascii_lowercase();
    while i < bytes.len() && bytes[i].is_ascii_whitespace() {
        i += 1;
    }
    if bytes.get(i) != Some(&b'(') {
        return None;
    }

    let open = i;
    let mut depth = 0usize;
    while i < bytes.len() {
        match bytes[i] {
            quote @ (b'"' | b'\'') => {
                i = skip_quoted(bytes, i, quote);
                continue;
            }
            b'(' => depth += 1,
            b')' => {
                depth -= 1;
                if depth == 0 {
                    let columns = definition[open + 1..i].trim().to_string();
                    return Some((unique, method, columns));
                }
            }
            _ => {}
        }
        i += 1;
    }
    None
}

/// The index just past the quote that closes the one opening at `start`. A
/// doubled quote is an escaped one, in both quote styles.
fn skip_quoted(bytes: &[u8], start: usize, quote: u8) -> usize {
    let mut i = start + 1;
    while i < bytes.len() {
        if bytes[i] == quote {
            if bytes.get(i + 1) == Some(&quote) {
                i += 2;
                continue;
            }
            return i + 1;
        }
        i += 1;
    }
    bytes.len()
}

/// Whether `word` stands alone at `at`, case-insensitively: `USING`, but not
/// the tail of `REUSING` or the head of `USINGS`.
fn is_word_at(bytes: &[u8], at: usize, word: &[u8]) -> bool {
    let boundary = |b: Option<&u8>| b.is_none_or(|b| !(b.is_ascii_alphanumeric() || *b == b'_'));
    bytes.get(at..at + word.len()).is_some_and(|w| w.eq_ignore_ascii_case(word))
        && boundary(at.checked_sub(1).and_then(|p| bytes.get(p)))
        && boundary(bytes.get(at + word.len()))
}

/// A partitioned table's partitions, from [`partitions_sql`].
pub fn parse_partitions(grid: &Grid) -> Vec<PartitionInfo> {
    (0..grid.rows.len())
        .map(|row| PartitionInfo {
            pid: grid.number(row, "pid").unwrap_or(0),
            lo: grid.value(row, "lo").unwrap_or_default().to_string(),
            hi: grid.value(row, "hi").unwrap_or_default().to_string(),
            location: grid.value(row, "location").unwrap_or_default().to_string(),
            state: grid.value(row, "state").unwrap_or_default().to_string(),
            row_slots: grid.number(row, "row_slots").unwrap_or(0),
            total_bytes: grid.number(row, "total_bytes").unwrap_or(0),
        })
        .collect()
}

/// `rdb_index_check`'s one row, as a status line.
///
/// The `result` column is the verdict and already says what was not compared;
/// the counts in front of it are what makes "clean" mean something.
pub fn index_check_summary(grid: &Grid) -> String {
    if grid.rows.is_empty() {
        return "the index check returned nothing".to_string();
    }
    let field = |name: &str| grid.value(0, name).unwrap_or("?").to_string();
    format!(
        "{}: {} rows checked against {} index entries, {} missing, {} filter misses — {}",
        field("relation"),
        field("rows_checked"),
        field("index_entries"),
        field("missing_entries"),
        field("filter_misses"),
        field("result"),
    )
}

pub fn parse_relationships(grid: &Grid) -> Vec<Relationship> {
    (0..grid.rows.len())
        .map(|row| Relationship {
            kind: grid.value(row, "kind").unwrap_or("fk").to_string(),
            from_table: grid.value(row, "from_table").unwrap_or_default().to_string(),
            from_column: grid.value(row, "from_column").unwrap_or_default().to_string(),
            to_table: grid.value(row, "to_table").unwrap_or_default().to_string(),
            to_column: grid.value(row, "to_column").unwrap_or_default().to_string(),
            constraint: grid.value(row, "constraint_name").unwrap_or_default().to_string(),
            on_delete: grid.value(row, "on_delete").unwrap_or_default().to_string(),
            deferral: grid.value(row, "deferral").unwrap_or_default().trim().to_string(),
        })
        .collect()
}

/// The configuration, from either server.
///
/// `options`, `pending` and `source` are read when present and empty when
/// not, so a server that predates them still lists everything. A RasterizedDB
/// server that reports `pending` can save a restart-only setting for its next
/// start; one that does not cannot, and its restart-only rows stay read-only.
pub fn parse_config(grid: &Grid) -> Vec<ConfigEntry> {
    let saves_for_restart = grid.column_index("pending").is_some();
    (0..grid.rows.len())
        .map(|row| {
            // One possible value is a fixed setting, whatever else the server
            // can save: `wal.enabled` reads `fixed: always on` with options
            // `true`, and a SAVE button there would offer a choice of one.
            let fixed = grid
                .value(row, "options")
                .is_some_and(|o| !o.trim().is_empty() && !o.contains('|'));
            let section = grid.value(row, "section").unwrap_or_default().to_string();
            let key = grid.value(row, "key").unwrap_or_default().to_string();
            let value = config_value(&section, &key, grid.value(row, "value").unwrap_or_default());
            let hot = grid.flag(row, "hot_reload").unwrap_or(false);
            let pending = grid.value(row, "pending").unwrap_or_default().to_string();
            ConfigEntry {
                hot,
                restart_settable: !hot
                    && !fixed
                    && grid.flag(row, "restart_settable").unwrap_or(saves_for_restart),
                set_with: grid.value(row, "set_with").unwrap_or_default().to_string(),
                help: grid.value(row, "help").unwrap_or_default().to_string(),
                options: grid.value(row, "options").unwrap_or_default().to_string(),
                pending_restart: grid.flag(row, "pending_restart").unwrap_or(!pending.is_empty()),
                pending,
                source: grid.value(row, "source").unwrap_or_default().to_string(),
                section,
                key,
                value,
            }
        })
        .collect()
}

/// A setting's value in the syntax `SET CONFIG` takes it in.
///
/// Today's RasterizedDB prints `replication.compression`, `.mode` and
/// `.conflict` with Rust's debug formatting — `Compression { mode: Auto,
/// codec: Zstd, level: 1, … }`, `Quorum(2)`, `LastWriterWins` — which no
/// statement accepts back. The server side is being fixed to print them
/// properly; until then this reads the debug form back into the one a
/// dropdown can match. Anything already in the right form passes through.
pub fn config_value(section: &str, key: &str, value: &str) -> String {
    let value = value.trim();
    if section != "replication" || !value.starts_with(|c: char| c.is_ascii_uppercase()) {
        return value.to_string();
    }
    match key {
        "compression" => {
            let field = |name: &str| {
                value
                    .split(['{', ',', '}'])
                    .filter_map(|part| part.split_once(':'))
                    .find(|(k, _)| k.trim() == name)
                    .map(|(_, v)| v.trim().to_ascii_lowercase())
            };
            match (field("mode"), field("codec"), field("level")) {
                (Some(mode), Some(codec), level) => {
                    let level = level.map(|l| format!(":{}", l)).unwrap_or_default();
                    match (mode.as_str(), codec.as_str()) {
                        ("off", _) | (_, "none") => "none".to_string(),
                        ("auto", codec) => format!("auto:{}{}", codec, level),
                        (_, codec) => format!("{}{}", codec, level),
                    }
                }
                _ => value.to_string(),
            }
        }
        "mode" => match value.strip_prefix("Quorum(").and_then(|r| r.strip_suffix(')')) {
            Some(n) => format!("quorum:{}", n),
            None => value.to_ascii_lowercase(),
        },
        "conflict" => match value {
            "LastWriterWins" => "last-writer-wins".to_string(),
            other => other.to_ascii_lowercase(),
        },
        _ => value.to_string(),
    }
}

pub fn parse_databases(grid: &Grid) -> Vec<DatabaseInfo> {
    (0..grid.rows.len())
        .map(|row| DatabaseInfo {
            name: grid.value(row, "database_name").unwrap_or_default().to_string(),
            location: grid.value(row, "location").unwrap_or_default().to_string(),
            tables: grid.number(row, "tables").unwrap_or(0),
            sessions: grid.number(row, "sessions").unwrap_or(0),
            is_current: grid.flag(row, "is_current").unwrap_or(false),
        })
        .collect()
}

// ---------------------------------------------------------------------------
// Quoting
// ---------------------------------------------------------------------------

/// Quotes an identifier for either dialect.
///
/// Everything a console builds around a name a *server* gave it still goes
/// through here. The name came back from the catalogue, so it is not attacker
/// input in the usual sense — but a table called `orders"; DROP TABLE users; --`
/// is a legal PostgreSQL identifier, and a console that concatenates one
/// unquoted turns a listing into an execution.
pub fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// Quotes a value as a SQL string literal.
pub fn quote_literal(value: &str) -> String {
    format!("'{}'", escape_literal(value))
}

/// Doubles every quote, which is how both dialects escape one.
///
/// Backslash escapes are deliberately not used: PostgreSQL only honours them
/// under `standard_conforming_strings = off`, which has been off by default
/// since 9.1, so a `\'` would be two characters rather than an escape and the
/// literal would run on into the rest of the statement.
pub fn escape_literal(value: &str) -> String {
    value.replace('\'', "''")
}

/// A value as it should be written into an `INSERT` or `UPDATE`.
///
/// `None` is a genuine `NULL` and must be written unquoted; everything else is
/// a quoted literal, whatever the column's type, because both engines cast a
/// string literal to the column type and neither accepts a bare `12` for a
/// `TEXT` column.
pub fn sql_value(value: Option<&str>) -> String {
    match value {
        None => "NULL".to_string(),
        Some(text) => quote_literal(text),
    }
}

// ---------------------------------------------------------------------------
// The PostgreSQL side
// ---------------------------------------------------------------------------

/// Whole-database statistics, shaped as `(metric, value, detail)`.
///
/// `ord` keeps the sections together; without it the `UNION ALL` order is not
/// guaranteed and the overview reshuffles between refreshes.
const PG_DATABASE_STATS: &str = "\
SELECT metric, value, detail FROM (
  SELECT 1 AS ord, 'name' AS metric, current_database()::text AS value,
         'database this session is attached to' AS detail
  UNION ALL SELECT 2, 'server_version', current_setting('server_version'), ''
  UNION ALL SELECT 3, 'location', current_setting('data_directory'), 'data directory'
  UNION ALL SELECT 4, 'tables',
         (SELECT count(*)::text FROM pg_stat_user_tables), 'user tables'
  UNION ALL SELECT 5, 'columns',
         (SELECT count(*)::text FROM information_schema.columns
          WHERE table_schema NOT IN ('pg_catalog','information_schema')), ''
  UNION ALL SELECT 6, 'row_slots',
         (SELECT coalesce(sum(n_live_tup + n_dead_tup),0)::text FROM pg_stat_user_tables),
         'live plus dead tuples; an upper bound on live rows'
  UNION ALL SELECT 7, 'total_bytes',
         pg_database_size(current_database())::text, 'everything this database occupies'
  UNION ALL SELECT 8, 'data_bytes',
         (SELECT coalesce(sum(pg_table_size(relid)),0)::text FROM pg_stat_user_tables), ''
  UNION ALL SELECT 9, 'index_bytes',
         (SELECT coalesce(sum(pg_indexes_size(relid)),0)::text FROM pg_stat_user_tables), ''
  UNION ALL SELECT 10, 'reclaimable_bytes',
         (SELECT coalesce(sum(
             n_dead_tup * (pg_table_size(relid) / greatest(n_live_tup + n_dead_tup, 1))
          ),0)::text FROM pg_stat_user_tables),
         'estimated from dead tuples; PostgreSQL does not track dead bytes'
  UNION ALL SELECT 11, 'foreign_keys',
         (SELECT count(*)::text FROM pg_constraint WHERE contype = 'f'), ''
  UNION ALL SELECT 12, 'unique_constraints',
         (SELECT count(*)::text FROM pg_constraint WHERE contype IN ('u','p')), ''
  UNION ALL SELECT 20, 'transaction_next_xid', txid_current()::text, ''
  UNION ALL SELECT 21, 'connection_backends',
         (SELECT count(*)::text FROM pg_stat_activity
          WHERE datname = current_database()), 'sessions on this database'
  UNION ALL SELECT 22, 'connection_max', current_setting('max_connections'), ''
  UNION ALL SELECT 30, 'cache_hit_ratio',
         (SELECT coalesce(round(100.0 * blks_hit / greatest(blks_hit + blks_read, 1), 2), 0)::text
          FROM pg_stat_database WHERE datname = current_database()),
         'percent of block reads served from shared buffers'
  UNION ALL SELECT 31, 'cache_shared_buffers', current_setting('shared_buffers'), ''
  UNION ALL SELECT 40, 'query_commits',
         (SELECT xact_commit::text FROM pg_stat_database WHERE datname = current_database()), ''
  UNION ALL SELECT 41, 'query_rollbacks',
         (SELECT xact_rollback::text FROM pg_stat_database WHERE datname = current_database()), ''
  UNION ALL SELECT 42, 'query_tuples_returned',
         (SELECT tup_returned::text FROM pg_stat_database WHERE datname = current_database()), ''
  UNION ALL SELECT 50, 'wal_level', current_setting('wal_level'), ''
  UNION ALL SELECT 51, 'checkpoint_timeout', current_setting('checkpoint_timeout'), ''
  UNION ALL SELECT 60, 'autovacuum_enabled', current_setting('autovacuum'), ''
  UNION ALL SELECT 70, 'server_uptime',
         (SELECT date_trunc('second', now() - pg_postmaster_start_time())::text), ''
) s ORDER BY ord";

/// The table list. Column names match `SHOW TABLES` exactly.
///
/// `storage` is nearly constant here and that is the truth rather than a gap:
/// every PostgreSQL relation is files in a tablespace. The two exceptions it
/// does have are worth reporting, because both are emptied by a crash —
/// `relpersistence` separates an `UNLOGGED` table and a temporary one from an
/// ordinary one, which is the same distinction the RasterizedDB side draws
/// between a file-backed table and an in-memory one.
const PG_TABLES: &str = "\
SELECT
  t.relname::text                                        AS table_name,
  CASE t.relpersistence
    WHEN 'u' THEN 'file-unlogged'
    WHEN 't' THEN 'temporary'
    ELSE 'file'
  END                                                    AS storage,
  (s.n_live_tup + s.n_dead_tup)::text                    AS row_slots,
  (SELECT count(*) FROM pg_attribute a
    WHERE a.attrelid = t.oid AND a.attnum > 0 AND NOT a.attisdropped)::text AS columns,
  pg_table_size(t.oid)::text                             AS data_bytes,
  (pg_total_relation_size(t.oid)
     - pg_table_size(t.oid) - pg_indexes_size(t.oid))::text AS pointer_bytes,
  pg_indexes_size(t.oid)::text                           AS index_bytes,
  pg_total_relation_size(t.oid)::text                    AS total_bytes,
  (s.n_dead_tup * (pg_table_size(t.oid)
     / greatest(s.n_live_tup + s.n_dead_tup, 1)))::text   AS reclaimable_bytes,
  'true'                                                 AS filters_ready,
  'false'                                                AS immutable,
  coalesce((SELECT string_agg(a.attname, ', ' ORDER BY k.ord)
     FROM pg_constraint c
     CROSS JOIN LATERAL unnest(c.conkey) WITH ORDINALITY AS k(attnum, ord)
     JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = k.attnum
    WHERE c.conrelid = t.oid AND c.contype = 'p'), '')   AS primary_key
FROM pg_class t
JOIN pg_namespace n ON n.oid = t.relnamespace
LEFT JOIN pg_stat_user_tables s ON s.relid = t.oid
WHERE t.relkind IN ('r','p')
  AND n.nspname NOT IN ('pg_catalog','information_schema')
ORDER BY t.relname";

/// One table's statistics, as `(metric, value, detail)`.
const PG_TABLE_STATS: &str = "\
SELECT metric, value, detail FROM (
  SELECT 1 AS ord, 'table' AS metric, c.relname::text AS value, '' AS detail
  FROM pg_class c WHERE c.oid = $TABLE$::regclass
  UNION ALL SELECT 2, 'columns',
    (SELECT count(*)::text FROM pg_attribute
      WHERE attrelid = $TABLE$::regclass AND attnum > 0 AND NOT attisdropped), ''
  UNION ALL SELECT 3, 'dropped_columns',
    (SELECT count(*)::text FROM pg_attribute
      WHERE attrelid = $TABLE$::regclass AND attnum > 0 AND attisdropped), ''
  UNION ALL SELECT 10, 'row_slots',
    (SELECT (n_live_tup + n_dead_tup)::text FROM pg_stat_user_tables
      WHERE relid = $TABLE$::regclass), 'live plus dead tuples'
  UNION ALL SELECT 11, 'live_tuples',
    (SELECT n_live_tup::text FROM pg_stat_user_tables WHERE relid = $TABLE$::regclass), ''
  UNION ALL SELECT 12, 'dead_tuples',
    (SELECT n_dead_tup::text FROM pg_stat_user_tables WHERE relid = $TABLE$::regclass), ''
  UNION ALL SELECT 20, 'data_bytes', pg_table_size($TABLE$::regclass)::text, ''
  UNION ALL SELECT 21, 'index_bytes', pg_indexes_size($TABLE$::regclass)::text, ''
  UNION ALL SELECT 22, 'total_bytes', pg_total_relation_size($TABLE$::regclass)::text, ''
  UNION ALL SELECT 23, 'reclaimable_bytes',
    (SELECT (n_dead_tup * (pg_table_size(relid) / greatest(n_live_tup + n_dead_tup, 1)))::text
       FROM pg_stat_user_tables WHERE relid = $TABLE$::regclass),
    'estimated from dead tuples'
  UNION ALL SELECT 30, 'index_scans',
    (SELECT coalesce(idx_scan,0)::text FROM pg_stat_user_tables WHERE relid = $TABLE$::regclass), ''
  UNION ALL SELECT 31, 'sequential_scans',
    (SELECT coalesce(seq_scan,0)::text FROM pg_stat_user_tables WHERE relid = $TABLE$::regclass), ''
  UNION ALL SELECT 32, 'rows_inserted',
    (SELECT n_tup_ins::text FROM pg_stat_user_tables WHERE relid = $TABLE$::regclass), ''
  UNION ALL SELECT 33, 'rows_updated',
    (SELECT n_tup_upd::text FROM pg_stat_user_tables WHERE relid = $TABLE$::regclass), ''
  UNION ALL SELECT 34, 'rows_deleted',
    (SELECT n_tup_del::text FROM pg_stat_user_tables WHERE relid = $TABLE$::regclass), ''
  UNION ALL SELECT 35, 'hot_updates',
    (SELECT n_tup_hot_upd::text FROM pg_stat_user_tables WHERE relid = $TABLE$::regclass),
    'updates that stayed on the same page'
  UNION ALL SELECT 40, 'vacuum_runs',
    (SELECT (coalesce(vacuum_count,0) + coalesce(autovacuum_count,0))::text
       FROM pg_stat_user_tables WHERE relid = $TABLE$::regclass), 'manual plus autovacuum'
  UNION ALL SELECT 41, 'vacuum_last',
    (SELECT coalesce(greatest(last_vacuum, last_autovacuum)::text, 'never')
       FROM pg_stat_user_tables WHERE relid = $TABLE$::regclass), ''
  UNION ALL SELECT 42, 'vacuum_last_analyze',
    (SELECT coalesce(greatest(last_analyze, last_autoanalyze)::text, 'never')
       FROM pg_stat_user_tables WHERE relid = $TABLE$::regclass), ''
  UNION ALL SELECT 50, 'primary_key',
    coalesce((SELECT string_agg(a.attname, ', ' ORDER BY k.ord)
       FROM pg_constraint c
       CROSS JOIN LATERAL unnest(c.conkey) WITH ORDINALITY AS k(attnum, ord)
       JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = k.attnum
      WHERE c.conrelid = $TABLE$::regclass AND c.contype = 'p'), ''), ''
  UNION ALL SELECT 51, 'indexes',
    (SELECT count(*)::text FROM pg_index WHERE indrelid = $TABLE$::regclass), ''
) s ORDER BY ord";

/// One table's columns. Column names match `SHOW COLUMNS FROM`.
///
/// `is_unique` is a unique index over that column alone and the whole table:
/// a member of a composite key, or a column unique only `WHERE deleted_at IS
/// NULL`, is not unique by itself, and the data browser addresses rows by it.
const PG_COLUMNS: &str = "\
SELECT
  a.attnum::text                                              AS position,
  a.attname::text                                             AS column_name,
  format_type(a.atttypid, a.atttypmod)                        AS data_type,
  greatest(a.attlen, 0)::text                                 AS size,
  '0'                                                         AS offset,
  (NOT a.attnotnull)::text                                    AS nullable,
  EXISTS (SELECT 1 FROM pg_index i WHERE i.indrelid = a.attrelid
            AND i.indisunique AND i.indpred IS NULL AND i.indnatts = 1
            AND i.indkey[0] = a.attnum)::text                 AS is_unique,
  EXISTS (SELECT 1 FROM pg_index i WHERE i.indrelid = a.attrelid
            AND i.indisprimary AND a.attnum = ANY (i.indkey))::text AS is_primary_key,
  coalesce(pg_get_expr(d.adbin, d.adrelid), '')               AS default_expression,
  EXISTS (SELECT 1 FROM pg_index i WHERE i.indrelid = a.attrelid
            AND a.attnum = ANY (i.indkey))::text              AS is_indexed,
  'false'                                                     AS zone_bounds,
  ''                                                          AS json_table,
  a.attisdropped::text                                        AS is_dropped
FROM pg_attribute a
LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
WHERE a.attrelid = $TABLE$::regclass AND a.attnum > 0
ORDER BY a.attnum";

/// One table's indexes. Column names match the RasterizedDB `pg_indexes`
/// query, plus `constraint_type`, which that side cannot answer.
///
/// The constraint is matched on both its index and its own table: a foreign
/// key records the *referenced* table's index in `conindid`, so without the
/// `contype` filter a self-referencing table would list its primary key twice.
/// RasterizedDB's indexes with their owners: `pg_indexes`, which prints its
/// definitions as the engine stores them, beside the `pg_constraint` row of
/// the same name, if any.
const RDB_INDEXES: &str = "\
SELECT
  i.indexname,
  i.indexdef,
  CASE c.contype WHEN 'p' THEN 'primary' WHEN 'u' THEN 'unique' ELSE '' END AS constraint_type
FROM pg_indexes i
LEFT JOIN pg_constraint c
  ON c.conname = i.indexname AND c.conrelid = $TABLE$::regclass AND c.contype IN ('p', 'u')
WHERE i.tablename = $TABLE$
ORDER BY i.indexname";

const PG_INDEXES: &str = "\
SELECT
  ic.relname::text                                AS indexname,
  pg_get_indexdef(ix.indexrelid)                  AS indexdef,
  CASE con.contype
    WHEN 'p' THEN 'primary' WHEN 'u' THEN 'unique' WHEN 'x' THEN 'exclusion'
    ELSE '' END                                   AS constraint_type
FROM pg_index ix
JOIN pg_class ic ON ic.oid = ix.indexrelid
LEFT JOIN pg_constraint con
  ON con.conindid = ix.indexrelid AND con.conrelid = ix.indrelid
 AND con.contype IN ('p', 'u', 'x')
WHERE ix.indrelid = $TABLE$::regclass
ORDER BY ic.relname";

/// The relationship graph. `json` edges have no PostgreSQL equivalent — a
/// `jsonb` column is one value, not a reference — so only `fk` edges appear.
const PG_SCHEMA_MAP: &str = "\
SELECT
  'fk'                                    AS kind,
  child.relname::text                     AS from_table,
  ca.attname::text                        AS from_column,
  parent.relname::text                    AS to_table,
  pa.attname::text                        AS to_column,
  c.conname::text                         AS constraint_name,
  CASE c.confdeltype
    WHEN 'a' THEN 'NO ACTION' WHEN 'r' THEN 'RESTRICT' WHEN 'c' THEN 'CASCADE'
    WHEN 'n' THEN 'SET NULL'  WHEN 'd' THEN 'SET DEFAULT' ELSE '' END AS on_delete,
  CASE c.confupdtype
    WHEN 'a' THEN 'NO ACTION' WHEN 'r' THEN 'RESTRICT' WHEN 'c' THEN 'CASCADE'
    WHEN 'n' THEN 'SET NULL'  WHEN 'd' THEN 'SET DEFAULT' ELSE '' END AS on_update,
  CASE WHEN c.condeferred THEN 'DEFERRABLE INITIALLY DEFERRED'
       WHEN c.condeferrable THEN 'DEFERRABLE' ELSE '' END AS deferral
FROM pg_constraint c
JOIN pg_class child  ON child.oid  = c.conrelid
JOIN pg_class parent ON parent.oid = c.confrelid
CROSS JOIN LATERAL unnest(c.conkey)  WITH ORDINALITY AS ck(attnum, ord)
CROSS JOIN LATERAL unnest(c.confkey) WITH ORDINALITY AS pk(attnum, ord)
JOIN pg_attribute ca ON ca.attrelid = c.conrelid  AND ca.attnum = ck.attnum
JOIN pg_attribute pa ON pa.attrelid = c.confrelid AND pa.attnum = pk.attnum
WHERE c.contype = 'f' AND ck.ord = pk.ord
ORDER BY child.relname, c.conname, ck.ord";

/// The runtime configuration.
///
/// `hot_reload` is derived from `pg_settings.context`, which is exactly the
/// question being asked: `internal` and `postmaster` need a restart, everything
/// else does not.
const PG_CONFIG: &str = "\
SELECT
  coalesce(category, 'general')                    AS section,
  name                                             AS key,
  coalesce(setting, '') || coalesce(' ' || unit, '') AS value,
  (context NOT IN ('internal','postmaster'))::text AS hot_reload,
  CASE context
    WHEN 'internal'   THEN 'compiled in; not settable'
    WHEN 'postmaster' THEN 'ALTER SYSTEM SET, then restart'
    WHEN 'sighup'     THEN 'ALTER SYSTEM SET, then pg_reload_conf()'
    ELSE 'ALTER SYSTEM SET, then pg_reload_conf()'
  END                                              AS set_with,
  coalesce(short_desc, '')                         AS help,
  CASE vartype
    WHEN 'bool' THEN 'on|off'
    WHEN 'enum' THEN array_to_string(enumvals, '|')
    ELSE '' END                                    AS options,
  (context = 'postmaster')::text                   AS restart_settable,
  pending_restart::text                            AS pending_restart,
  coalesce(source, '')                             AS source
FROM pg_settings
ORDER BY category, name";

const PG_DATABASES: &str = "\
SELECT
  d.datname::text                                  AS database_name,
  coalesce(t.spcname::text, 'default tablespace')  AS location,
  (SELECT count(*) FROM pg_class c
     JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE c.relkind IN ('r','p')
      AND n.nspname NOT IN ('pg_catalog','information_schema'))::text AS tables,
  (SELECT count(*) FROM pg_stat_activity a WHERE a.datname = d.datname)::text AS sessions,
  (d.datname = 'postgres')::text                   AS is_default,
  (d.datname = current_database())::text           AS is_current
FROM pg_database d
LEFT JOIN pg_tablespace t ON t.oid = d.dattablespace
WHERE NOT d.datistemplate
ORDER BY d.datname";

/// A statement with its values and layout taken out, so that one the console
/// sent is known again in the server's lists, which write `$1` for a value
/// and may cut a long text short.
pub fn statement_key(sql: &str) -> String {
    use crate::sqllex::{self, Kind};
    const LONG: usize = 240;
    let lexed = sqllex::lex(sql);
    let mut key = String::new();
    for token in &lexed.tokens {
        let text = lexed.text(token);
        let part = match token.token.kind {
            Kind::Comment => continue,
            Kind::Number | Kind::String | Kind::Param => "?".to_string(),
            Kind::Word => text.to_ascii_uppercase(),
            _ if text.trim().is_empty() || text == ";" => continue,
            _ => text.to_string(),
        };
        key.push_str(&part);
        key.push(' ');
        if key.len() >= LONG {
            break;
        }
    }
    match key.char_indices().nth(LONG) {
        Some((at, _)) => key[..at].to_string(),
        None => key,
    }
}

/// The name of the button that sends `sql`: what it does, in the statement's
/// own words.
pub fn statement_verb(sql: &str) -> String {
    let upper = sql.trim_start().to_ascii_uppercase();
    let words: Vec<&str> = upper.split(|c: char| !(c.is_ascii_alphanumeric() || c == '_')).filter(|w| !w.is_empty()).collect();
    let word = |at: usize| words.get(at).copied().unwrap_or_default();
    match word(0) {
        "DROP" if word(1) == "MATERIALIZED" => "DROP VIEW".to_string(),
        "DROP" | "TRUNCATE" if matches!(word(1), "TABLE" | "INDEX" | "VIEW" | "DATABASE" | "ROLE" | "USER" | "FUNCTION" | "TRIGGER" | "PUBLICATION" | "SUBSCRIPTION" | "TOPIC" | "BRANCH") => {
            format!("{} {}", word(0), word(1))
        }
        "DROP" => "DROP".to_string(),
        "TRUNCATE" => "TRUNCATE".to_string(),
        "DELETE" => "DELETE ROW".to_string(),
        "VACUUM" if word(1) == "FULL" => "VACUUM FULL".to_string(),
        "VACUUM" => "VACUUM".to_string(),
        "ALTER" => match words.iter().position(|w| *w == "DROP") {
            Some(at) if matches!(word(at + 1), "COLUMN" | "CONSTRAINT" | "PARTITION") => format!("DROP {}", word(at + 1)),
            Some(_) => "DROP".to_string(),
            None => format!("ALTER {}", word(1)).trim_end().to_string(),
        },
        "SELECT" if word(1) == "PG_TERMINATE_BACKEND" => "END SESSION".to_string(),
        "SELECT" | "" => "RUN".to_string(),
        verb => verb.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;


    #[test]
    fn a_statement_is_known_by_its_shape() {
        let sent = statement_key("SELECT * FROM \"t\" WHERE \"id\" > 5 ORDER BY \"id\" LIMIT 200;");
        assert_eq!(sent, statement_key("select *\n FROM \"t\" where \"id\" > $1 order by \"id\" limit $2"));
        assert_ne!(sent, statement_key("SELECT * FROM \"u\" WHERE \"id\" > 5 ORDER BY \"id\" LIMIT 200"));
        assert_eq!(statement_key("SHOW TABLES"), statement_key("show tables -- mine"));
    }

    #[test]
    fn a_dialogs_button_says_what_it_does() {
        for (sql, verb) in [
            ("DROP TABLE \"t\"", "DROP TABLE"),
            ("DELETE FROM \"t\" WHERE \"id\" = '1'", "DELETE ROW"),
            ("VACUUM FULL \"t\"", "VACUUM FULL"),
            ("ALTER TABLE \"t\" DROP COLUMN \"c\"", "DROP COLUMN"),
            ("ALTER TABLE \"t\" SET ACCESS METHOD columnar", "ALTER TABLE"),
            ("SELECT pg_terminate_backend(7)", "END SESSION"),
            ("REFRESH MATERIALIZED VIEW v", "REFRESH"),
        ] {
            assert_eq!(statement_verb(sql), verb, "{sql}");
        }
    }

    #[test]
    fn a_refusal_to_this_login_is_not_a_missing_feature() {
        assert!(refused_to_login("42501: server-wide state (settings, storage, replication, shards) is the operator's: this login reaches its own database only"));
        assert!(refused_to_login("ERROR: 42501: SHOW GATEWAY is the operator's: this role is locked to its shard"));
        assert!(!refused_to_login("unrecognized configuration parameter \"gateway\""), "an older server, not a refusal");
        assert!(!refused_to_login("08006: connection lost"));
        assert!(refused_to_login(RESTRICTED_CONFIG));
    }

    // -- indexes ------------------------------------------------------------

    fn index_grid(columns: &[&str], rows: &[&[&str]]) -> Grid {
        Grid {
            total: None,
            columns: columns.iter().map(|c| c.to_string()).collect(),
            rows: rows
                .iter()
                .map(|r| r.iter().map(|v| Some(v.to_string())).collect())
                .collect(),
            ..Grid::default()
        }
    }

    /// Both servers' definitions, as each prints them, including the shapes a
    /// split on spaces or brackets gets wrong.
    #[test]
    fn an_index_definition_is_read_past_quotes_and_brackets() {
        let read = |d: &str| parse_index_def(d).unwrap();
        assert_eq!(
            read("CREATE INDEX orders_cs ON public.orders USING btree (customer_id, placed_at)"),
            (false, "btree".into(), "customer_id, placed_at".into())
        );
        assert_eq!(
            read("CREATE UNIQUE INDEX orders_pkey ON public.orders USING btree (id)"),
            (true, "btree".into(), "id".into())
        );
        assert_eq!(
            read("CREATE INDEX o ON public.orders USING btree (((doc->>'status')))"),
            (false, "btree".into(), "((doc->>'status'))".into())
        );
        assert_eq!(
            read("CREATE INDEX g ON public.orders USING gin (doc jsonb_path_ops)"),
            (false, "gin".into(), "doc jsonb_path_ops".into())
        );
        // A bracket inside a literal does not close anything.
        assert_eq!(
            read("CREATE INDEX p ON t USING btree (((doc->>'a)(b')))"),
            (false, "btree".into(), "((doc->>'a)(b'))".into())
        );
        // ` USING ` inside a quoted name is part of the name.
        assert_eq!(
            read(r#"CREATE INDEX "x USING hash (y)" ON public.t USING btree ("a b")"#),
            (false, "btree".into(), r#""a b""#.into())
        );
        // A trailing WHERE stays out of the columns.
        assert_eq!(
            read("CREATE UNIQUE INDEX u ON public.t USING btree (email) WHERE (deleted_at IS NULL)").2,
            "email"
        );
        assert!(parse_index_def("CREATE INDEX reusing_idx ON t (a)").is_none());
        assert!(parse_index_def("").is_none());
    }

    /// RasterizedDB's `pg_indexes` does not say which index is the key's; the
    /// parser must, because offering DROP CONSTRAINT on it reports success and
    /// keeps the key.
    #[test]
    fn a_rasterized_primary_key_index_is_told_from_a_unique_one() {
        let grid = index_grid(
            &["indexname", "indexdef"],
            &[
                &["orders_pkey", "CREATE UNIQUE INDEX orders_pkey ON public.orders USING btree (id)"],
                &["orders_email_key", "CREATE UNIQUE INDEX orders_email_key ON public.orders USING btree (email)"],
                &["by_customer", "CREATE INDEX by_customer ON public.orders USING hash (customer_id)"],
                &["k", "CREATE UNIQUE INDEX k ON public.assets USING btree (tenant_id, asset_id)"],
            ],
        );
        let owners: Vec<IndexOwner> = parse_indexes(&grid, &["id"]).iter().map(|i| i.owner).collect();
        assert_eq!(
            owners,
            [IndexOwner::Primary, IndexOwner::Unique, IndexOwner::Declared, IndexOwner::Unique]
        );
        // Covering exactly the flagged key columns, under any name.
        let flagged = parse_indexes(&grid, &["asset_id", "tenant_id"]);
        assert_eq!(flagged[3].owner, IndexOwner::Primary);
        assert_eq!(flagged[2].kind(), "hash");
    }

    /// RasterizedDB's index query says who owns each index, as PostgreSQL's
    /// does, so a `CREATE UNIQUE INDEX` is offered `DROP INDEX` and a UNIQUE
    /// constraint `DROP CONSTRAINT`: each refuses the other (42704, 2BP01).
    /// The plain `pg_indexes` read stays as the fallback for a server that
    /// cannot answer the join.
    #[test]
    fn a_rasterized_unique_index_is_told_from_a_unique_constraint() {
        let sql = indexes_sql(Flavor::Rasterized, "o'k");
        assert!(sql.contains("FROM pg_indexes i") && sql.contains("LEFT JOIN pg_constraint c"), "{sql}");
        assert!(sql.contains("AS constraint_type") && sql.contains("WHERE i.tablename = 'o''k'"), "{sql}");
        assert!(sql.contains("c.conrelid = 'o''k'::regclass") && !sql.contains("$TABLE$"), "{sql}");
        assert_eq!(
            indexes_fallback_sql(Flavor::Rasterized, "t").as_deref(),
            Some("SELECT indexname, indexdef FROM pg_indexes WHERE tablename = 't'")
        );
        assert!(indexes_fallback_sql(Flavor::Postgres, "t").is_none());
        // What a RasterizedDB server answers it with (as of the index mark).
        let grid = index_grid(
            &["indexname", "indexdef", "constraint_type"],
            &[
                &["s_a_ix", "CREATE UNIQUE INDEX s_a_ix ON public.s USING btree (a)", ""],
                &["s_b_con", "CREATE UNIQUE INDEX s_b_con ON public.s USING btree (b)", "unique"],
                &["s_pkey", "CREATE UNIQUE INDEX s_pkey ON public.s USING btree (id)", "primary"],
            ],
        );
        let indexes = parse_indexes(&grid, &["id"]);
        let owners: Vec<IndexOwner> = indexes.iter().map(|i| i.owner).collect();
        assert_eq!(owners, [IndexOwner::Declared, IndexOwner::Unique, IndexOwner::Primary]);
        assert!(indexes[0].unique);
        assert_eq!(drop_index_sql(&indexes[0].name), "DROP INDEX \"s_a_ix\"");
        assert_eq!(drop_constraint_sql("s", &indexes[1].name), "ALTER TABLE \"s\" DROP CONSTRAINT \"s_b_con\"");
    }

    /// PostgreSQL says who owns each index, and that is believed over the
    /// name: a `CREATE UNIQUE INDEX` there is an index, not a constraint.
    #[test]
    fn a_postgres_index_owner_comes_from_its_constraint() {
        let grid = index_grid(
            &["indexname", "indexdef", "constraint_type"],
            &[
                &["t_pkey", "CREATE UNIQUE INDEX t_pkey ON public.t USING btree (id)", "primary"],
                &["t_u", "CREATE UNIQUE INDEX t_u ON public.t USING btree (a)", ""],
                &["t_c", "CREATE UNIQUE INDEX t_c ON public.t USING btree (b)", "unique"],
                &["t_p", "CREATE INDEX t_p ON public.t USING btree (((doc ->> 'k'::text)))", ""],
            ],
        );
        let indexes = parse_indexes(&grid, &[]);
        let owners: Vec<IndexOwner> = indexes.iter().map(|i| i.owner).collect();
        assert_eq!(owners, [IndexOwner::Primary, IndexOwner::Declared, IndexOwner::Unique, IndexOwner::Declared]);
        assert_eq!(indexes[3].kind(), "path");
    }

    #[test]
    fn a_partition_share_reads_the_whole_hash_space() {
        let p = |lo: &str, hi: &str| PartitionInfo {
            pid: 0,
            lo: lo.into(),
            hi: hi.into(),
            location: String::new(),
            state: "unmaterialized".into(),
            row_slots: 0,
            total_bytes: 0,
        };
        // The last partition's `hi` is 2^64, which no u64 holds.
        assert_eq!(p("0xe000000000000000", "0x10000000000000000").share(), Some(0.125));
        assert_eq!(p("0x0000000000000000", "0x10000000000000000").share(), Some(1.0));
        assert_eq!(p("junk", "0x1").share(), None);
    }

    // -- storage placement -----------------------------------------------

    /// A directory path is user input that reaches the server inside a literal,
    /// and a path is one of the few places a quote legitimately appears.
    #[test]
    fn a_quote_in_a_directory_path_cannot_end_the_statement() {
        let sql = storage_add_location_sql("/mnt/it's here", "primary", "1").unwrap();
        assert_eq!(
            sql,
            "STORAGE ADD LOCATION '/mnt/it''s here' WITH (ROLE = 'primary', WEIGHT = 1)"
        );

        let sql = storage_drop_location_sql("/mnt/x'; DROP TABLE users; --");
        assert_eq!(sql, "STORAGE DROP LOCATION '/mnt/x''; DROP TABLE users; --'");

        // The table name is an identifier, not a literal, and takes the other
        // quoting.
        assert_eq!(
            storage_move_table_sql("orders", "/mnt/b"),
            "STORAGE MOVE TABLE \"orders\" TO '/mnt/b'"
        );
    }

    #[test]
    fn a_location_form_refuses_what_the_server_would_refuse() {
        assert!(storage_add_location_sql("", "primary", "1").is_err());
        assert!(storage_add_location_sql("   ", "primary", "1").is_err());
        // Relative: the server's working directory is not part of its
        // configuration, and the console says so before the round trip.
        assert!(storage_add_location_sql("data/second", "primary", "1").is_err());
        assert!(storage_add_location_sql("/mnt/b", "primary", "0").is_err());
        assert!(storage_add_location_sql("/mnt/b", "primary", "plenty").is_err());
        // A blank weight is the field's default rather than an error.
        assert!(storage_add_location_sql("/mnt/b", "backup", "").unwrap().contains("WEIGHT = 1"));
        // Windows paths are absolute too.
        assert!(storage_add_location_sql("D:\\data", "primary", "1").is_ok());
    }

    #[test]
    fn a_floor_needs_a_size() {
        assert!(storage_set_min_free_sql("").is_err());
        assert_eq!(storage_set_min_free_sql(" 2GiB ").unwrap(), "STORAGE SET MIN_FREE = '2GiB'");
    }

    // -- activity ---------------------------------------------------------

    /// The two servers' answers are read by one parser, so what they name the
    /// columns is the whole contract between them. Both grids are written out
    /// here as each server produces them.
    #[test]
    fn the_statement_grids_are_read_the_same_from_either_server() {
        // RasterizedDB: `SHOW QUERIES`, which answers every column.
        let rdb = Grid {
            total: None,
            columns: vec![
                "started_at".into(),
                "duration_ms".into(),
                "rows".into(),
                "rows_scanned".into(),
                "status".into(),
                "database".into(),
                "username".into(),
                "statement".into(),
                "error".into(),
            ],
            rows: vec![vec![
                Some("2026-09-01 09:14:02.7103".into()),
                Some("0.718".into()),
                Some("2".into()),
                Some("3".into()),
                Some("ok".into()),
                Some("postgres".into()),
                Some("rasterized".into()),
                Some("SELECT id FROM t WHERE v > 15".into()),
                Some("".into()),
            ]],
            ..Grid::default()
        };

        // PostgreSQL: `pg_stat_activity`, which cannot answer two of them and
        // says so with an empty string rather than a zero.
        let pg = Grid {
            total: None,
            columns: rdb.columns.clone(),
            rows: vec![vec![
                Some("2026-09-01 09:14:02.710300".into()),
                Some("12.500".into()),
                Some("".into()),
                Some("".into()),
                Some("active".into()),
                Some("shop".into()),
                Some("app".into()),
                Some("SELECT id FROM t WHERE v > $1".into()),
                Some("".into()),
            ]],
            ..Grid::default()
        };

        let mine = &parse_statement_records(&rdb)[0];
        assert_eq!(mine.rows, Some(2));
        assert_eq!(mine.rows_scanned, Some(3));
        assert_eq!(mine.duration_ms, 0.718);
        assert!(!mine.failed());

        let theirs = &parse_statement_records(&pg)[0];
        // The distinction the whole page rests on: a figure the server cannot
        // produce is absent, not zero. Rendering it as `0` would say the
        // statement scanned nothing.
        assert_eq!(theirs.rows, None);
        assert_eq!(theirs.rows_scanned, None);
        assert_eq!(theirs.status, "active");
        assert!(!theirs.failed());
    }

    /// A statement the server refused is a statement that ran, and the page
    /// separates it by the reason rather than by the word in `status`.
    #[test]
    fn a_refused_statement_reads_as_failed() {
        let grid = Grid {
            total: None,
            columns: vec!["status".into(), "error".into(), "statement".into()],
            rows: vec![
                vec![Some("error".into()), Some("relation does not exist".into()), Some("SELECT 1".into())],
                vec![Some("ok".into()), Some("".into()), Some("SELECT 1".into())],
                // A server that reported a reason but no status word is still
                // reporting a failure.
                vec![Some("".into()), Some("write conflict".into()), Some("UPDATE t SET a = 1".into())],
            ],
            ..Grid::default()
        };
        let parsed = parse_statement_records(&grid);
        assert!(parsed[0].failed());
        assert!(!parsed[1].failed());
        assert!(parsed[2].failed());
    }

    #[test]
    fn the_shape_grids_are_read_the_same_from_either_server() {
        let columns: Vec<String> = vec![
            "queryid".into(),
            "calls".into(),
            "total_ms".into(),
            "mean_ms".into(),
            "min_ms".into(),
            "max_ms".into(),
            "stddev_ms".into(),
            "rows".into(),
            "rows_scanned".into(),
            "errors".into(),
            "last_seen".into(),
            "statement".into(),
        ];

        let rdb = Grid {
            total: None,
            columns: columns.clone(),
            rows: vec![vec![
                Some("2537360768813479364".into()),
                Some("3".into()),
                Some("1.705".into()),
                Some("0.568".into()),
                Some("0.373".into()),
                Some("0.718".into()),
                Some("0.144".into()),
                Some("6".into()),
                Some("9".into()),
                Some("0".into()),
                Some("2026-09-01 09:14:46.422114".into()),
                Some("SELECT id FROM t WHERE v > $1".into()),
            ]],
            ..Grid::default()
        };

        let pg = Grid {
            total: None,
            columns,
            rows: vec![vec![
                // PostgreSQL's queryid is signed, and half of them are
                // negative. Kept as text for exactly that reason.
                Some("-4718895680489935218".into()),
                Some("3".into()),
                Some("1.705".into()),
                Some("0.568".into()),
                Some("0.373".into()),
                Some("0.718".into()),
                Some("0.144".into()),
                Some("6".into()),
                Some("".into()),
                Some("".into()),
                Some("".into()),
                Some("SELECT id FROM t WHERE v > $1".into()),
            ]],
            ..Grid::default()
        };

        let mine = &parse_statement_shapes(&rdb)[0];
        assert_eq!(mine.calls, 3);
        assert_eq!(mine.rows_scanned, Some(9));
        assert_eq!(mine.errors, Some(0));
        assert_eq!(mine.mean_ms, 0.568);

        let theirs = &parse_statement_shapes(&pg)[0];
        assert_eq!(theirs.calls, 3);
        assert_eq!(theirs.queryid, "-4718895680489935218");
        // Neither has a counterpart in pg_stat_statements, and `errors` in
        // particular must not read as "none failed".
        assert_eq!(theirs.rows_scanned, None);
        assert_eq!(theirs.errors, None);
        assert!(theirs.last_seen.is_empty());
        assert_eq!((theirs.last_sqlstate.clone(), theirs.last_error.clone()), (None, None));
    }

    #[test]
    fn what_goes_to_a_file_holds_no_secret() {
        for (sql, kept) in [
            ("SET CONFIG s3.secret_key = 'abc'", "SET CONFIG s3.secret_key = '********'"),
            ("ALTER SYSTEM SET x.api_key TO 'abc'", "ALTER SYSTEM SET x.api_key TO '********'"),
            (
                "CREATE SUBSCRIPTION s CONNECTION 'host=h password=pw user=u' PUBLICATION p",
                "CREATE SUBSCRIPTION s CONNECTION 'host=h password=******** user=u' PUBLICATION p",
            ),
            (
                "IMPORT DATABASE FROM 'postgresql://u:p@ss@h:5432/db'",
                "IMPORT DATABASE FROM 'postgresql://u:********@h:5432/db'",
            ),
            ("CREATE ROLE a PASSWORD 'x'", "CREATE ROLE a PASSWORD '********'"),
        ] {
            assert_eq!(redact_secrets(sql), kept);
        }
        for plain in ["SELECT 'https://example.com/a:b@c'", "SELECT token FROM t WHERE name = 'x'", "SELECT 'a'"] {
            assert_eq!(redact_secrets(plain), plain);
        }
    }

    /// A server that keeps the last failure says so per shape; one without
    /// the columns must not read as "never failed".
    #[test]
    fn a_shape_s_last_failure_is_read_where_the_server_keeps_it() {
        let row = |state: Option<&str>, error: Option<&str>| {
            vec![Some("1".to_string()), state.map(str::to_string), error.map(str::to_string)]
        };
        let grid = Grid {
            columns: ["queryid", "last_sqlstate", "last_error"].map(str::to_string).to_vec(),
            rows: vec![row(Some("42P01"), Some("relation \"x\" does not exist")), row(None, None)],
            ..Grid::default()
        };
        let shapes = parse_statement_shapes(&grid);
        assert_eq!(shapes[0].last_sqlstate.as_deref(), Some("42P01"));
        assert_eq!(shapes[1].last_error.as_deref(), Some(""));
    }

    /// The console sends each server its own spelling, even though
    /// RasterizedDB accepts PostgreSQL's too: the dialog shows the operator the
    /// statement before they agree to it, and it should be one they recognise.
    #[test]
    fn each_server_is_asked_in_its_own_words() {
        assert_eq!(recent_statements_sql(Flavor::Rasterized, 50), "SHOW QUERIES 50");
        assert!(recent_statements_sql(Flavor::Postgres, 50).contains("FROM pg_stat_activity"));
        assert!(recent_statements_sql(Flavor::Postgres, 50).ends_with("LIMIT 50"));
        assert_eq!(statement_shapes_sql(Flavor::Rasterized), "SHOW QUERY STATS");
        assert!(statement_shapes_sql(Flavor::Postgres).contains("FROM pg_stat_statements"));
        assert_eq!(reset_statement_stats_sql(Flavor::Rasterized), "RESET QUERY STATS");
        assert_eq!(
            reset_statement_stats_sql(Flavor::Postgres),
            "SELECT pg_stat_statements_reset()"
        );
        // The heading is not shared: one pane is a history and the other is an
        // instant, and a page that called both "recent" would be lying about
        // one of them.
        assert_ne!(
            recent_statements_label(Flavor::Rasterized),
            recent_statements_label(Flavor::Postgres)
        );
        assert!(recent_statements_caveat(Flavor::Rasterized).is_none());
        assert!(recent_statements_caveat(Flavor::Postgres).is_some());
    }

    /// A table list from a server too old to report `storage` must still read,
    /// and must not invent a kind for it.
    #[test]
    fn a_table_list_without_a_storage_column_still_parses() {
        let grid = Grid {
            total: None,
            columns: vec!["table_name".into(), "row_slots".into(), "primary_key".into()],
            rows: vec![vec![Some("orders".into()), Some("12".into()), Some("id".into())]],
            ..Grid::default()
        };
        let parsed = parse_tables(&grid);
        assert_eq!(parsed[0].name, "orders");
        assert!(parsed[0].storage.is_empty());
        assert!(parsed[0].durable(), "an unanswered question is not a warning");
    }

    #[test]
    fn the_storage_kind_is_read_from_either_server() {
        let grid = Grid {
            total: None,
            columns: vec!["table_name".into(), "storage".into()],
            rows: vec![
                vec![Some("a".into()), Some("file".into())],
                vec![Some("b".into()), Some("memory".into())],
                vec![Some("c".into()), Some("s3".into())],
                // PostgreSQL's two ephemeral kinds.
                vec![Some("d".into()), Some("file-unlogged".into())],
                vec![Some("e".into()), Some("temporary".into())],
            ],
            ..Grid::default()
        };
        let parsed = parse_tables(&grid);
        assert_eq!(
            parsed.iter().map(|t| t.durable()).collect::<Vec<_>>(),
            vec![true, false, true, false, false]
        );
    }

    #[test]
    fn the_locations_grid_is_read_the_same_from_either_server() {
        let grid = Grid {
            total: None,
            columns: vec![
                "location".into(),
                "role".into(),
                "weight".into(),
                "enabled".into(),
                "is_database_directory".into(),
                "tables".into(),
                "available_bytes".into(),
                "total_bytes".into(),
            ],
            rows: vec![
                vec![
                    Some("/var/lib/rdb".into()),
                    Some("primary".into()),
                    Some("1".into()),
                    Some("t".into()),
                    Some("t".into()),
                    Some("4".into()),
                    Some("1024".into()),
                    Some("4096".into()),
                ],
                vec![
                    Some("/mnt/backup".into()),
                    Some("backup".into()),
                    Some("1".into()),
                    Some("f".into()),
                    Some("f".into()),
                    Some("0".into()),
                    Some("0".into()),
                    Some("0".into()),
                ],
            ],
            ..Grid::default()
        };

        let parsed = parse_storage_locations(&grid);
        assert_eq!(parsed.len(), 2);
        assert!(parsed[0].is_root);
        assert!(parsed[0].enabled);
        assert_eq!(parsed[0].tables, 4);
        assert!(parsed[0].space_known());
        assert!(parsed[1].is_backup());
        assert!(!parsed[1].enabled);
        // Zero total is the server saying it does not know, not a full disk.
        assert!(!parsed[1].space_known());
        assert_eq!(parsed[1].used_fraction(), None);
    }

    /// A report is prose in whatever column the surface named after itself, so
    /// it is read positionally. Reading it by name would need a list of every
    /// statement that answers this way.
    #[test]
    fn a_report_is_read_from_the_first_column_whatever_it_is_called() {
        let grid = Grid {
            total: None,
            columns: vec!["storage".into()],
            rows: vec![
                vec![Some("2 table(s), 4.4 KiB would move:".into())],
                vec![Some("  ".into())],
                vec![None],
                vec![Some("orders (3.5 KiB) /a -> /b: its location no longer takes tables".into())],
            ],
            ..Grid::default()
        };
        let lines = parse_report_lines(&grid);
        assert_eq!(lines.len(), 2, "blank and null rows are not plan lines: {lines:?}");
        assert!(lines[1].starts_with("orders"));
    }

    /// An identifier from the catalogue is still concatenated into SQL, and a
    /// legal PostgreSQL name can contain a quote.
    #[test]
    fn a_quote_in_an_identifier_cannot_end_the_identifier() {
        assert_eq!(quote_ident("users"), "\"users\"");
        assert_eq!(
            quote_ident("orders\"; DROP TABLE users; --"),
            "\"orders\"\"; DROP TABLE users; --\""
        );
    }

    /// Backslashes are not escapes under `standard_conforming_strings`, so a
    /// value containing one must come through unchanged while the quote is
    /// doubled.
    #[test]
    fn a_literal_doubles_quotes_and_leaves_backslashes_alone() {
        assert_eq!(quote_literal("it's"), "'it''s'");
        assert_eq!(quote_literal("C:\\data"), "'C:\\data'");
        assert_eq!(quote_literal("'; DROP TABLE users; --"), "'''; DROP TABLE users; --'");
    }

    /// A `NULL` written as `'NULL'` is the four-character string, which is a
    /// silently wrong write rather than an error.
    #[test]
    fn a_null_is_written_unquoted() {
        assert_eq!(sql_value(None), "NULL");
        assert_eq!(sql_value(Some("NULL")), "'NULL'");
        assert_eq!(sql_value(Some("")), "''");
    }

    /// Both dialects have to name their result columns identically, or the
    /// shared parsers read `None` out of every row.
    #[test]
    fn both_dialects_produce_the_same_column_names() {
        for column in ["table_name", "row_slots", "columns", "data_bytes", "total_bytes",
                       "reclaimable_bytes", "filters_ready", "immutable", "primary_key"] {
            assert!(PG_TABLES.contains(&format!("AS {}", column))
                        || PG_TABLES.contains(&format!("AS {} ", column)),
                    "PG_TABLES does not produce `{}`", column);
        }
        for column in ["position", "column_name", "data_type", "nullable", "is_unique",
                       "is_primary_key", "default_expression", "is_indexed", "json_table",
                       "is_dropped"] {
            assert!(PG_COLUMNS.contains(&format!("AS {}", column)),
                    "PG_COLUMNS does not produce `{}`", column);
        }
        for column in ["kind", "from_table", "from_column", "to_table", "to_column",
                       "constraint_name", "on_delete", "on_update"] {
            assert!(PG_SCHEMA_MAP.contains(&format!("AS {}", column)),
                    "PG_SCHEMA_MAP does not produce `{}`", column);
        }
        for column in ["section", "key", "value", "hot_reload", "set_with", "help"] {
            assert!(PG_CONFIG.contains(&format!("AS {}", column)),
                    "PG_CONFIG does not produce `{}`", column);
        }
    }

    /// The table name reaches PostgreSQL as a literal cast to `regclass`, not
    /// as an identifier, so it has to be quoted as one.
    #[test]
    fn the_postgres_table_statements_bind_the_name_as_a_literal() {
        let sql = table_stats_sql(Flavor::Postgres, "users");
        assert!(sql.contains("'users'::regclass"));
        assert!(!sql.contains("$TABLE$"), "a placeholder was left unsubstituted");

        let sql = columns_sql(Flavor::Postgres, "o'brien");
        assert!(sql.contains("'o''brien'::regclass"));
    }

    /// `js.enabled = not built` lists `on` and `off` and takes neither.
    #[test]
    fn a_setting_that_is_not_built_in_is_not_offered() {
        let entry = ConfigEntry { value: "not built".into(), hot: true, options: "on|off".into(), ..ConfigEntry::default() };
        assert!(!entry.editable());
        assert!(ConfigEntry { value: "off".into(), ..entry }.editable());
    }

    #[test]
    fn a_cold_setting_is_refused_rather_than_sent() {
        let entry = ConfigEntry {
            section: "server".into(),
            key: "batch_size".into(),
            value: "16000".into(),
            hot: false,
            set_with: "--batch-size N (restart)".into(),
            help: String::new(),
            ..ConfigEntry::default()
        };
        let error = set_config_sql(Flavor::Rasterized, &entry, "32000").unwrap_err();
        assert!(error.contains("--batch-size"), "the error must say what to do instead");

        // A server that can save it for the next start is sent the change.
        let saved = ConfigEntry { restart_settable: true, ..entry };
        assert_eq!(
            set_config_sql(Flavor::Rasterized, &saved, "32000").unwrap(),
            "SET CONFIG server.batch_size = '32000'"
        );
    }

    /// A server that saves startup settings makes its restart-only rows
    /// editable, except one with a single possible value.
    #[test]
    fn a_saving_server_makes_restart_rows_editable_but_not_fixed_ones() {
        let grid = Grid {
            total: None,
            columns: ["section", "key", "value", "hot_reload", "set_with", "help", "pending", "options", "source"]
                .iter()
                .map(|c| c.to_string())
                .collect(),
            rows: [
                ["server", "batch_size", "10000", "f", "--batch-size N (restart)", "", "20000", "", "default"],
                ["wal", "enabled", "true", "f", "fixed: always on", "", "", "true", "default"],
                ["cache", "enabled", "false", "f", "--enable-cache BOOL (restart)", "", "", "true|false", "command line"],
                ["wal", "synchronous_commit", "on", "t", "", "", "", "on|off", ""],
            ]
            .iter()
            .map(|r| r.iter().map(|v| Some(v.to_string())).collect())
            .collect(),
            ..Grid::default()
        };
        let config = parse_config(&grid);
        assert!(config[0].restart_settable && config[0].pending_restart);
        assert_eq!(config[0].pending, "20000");
        assert!(!config[1].editable(), "a choice of one is fixed");
        assert!(config[2].restart_settable && !config[2].pending_restart);
        assert_eq!(config[2].source, "command line");
        assert!(config[3].hot && !config[3].restart_settable);
        // A server without `pending` cannot save, so nothing cold is editable.
        let old = Grid { columns: grid.columns[..6].to_vec(), ..grid };
        assert!(parse_config(&old).iter().filter(|e| !e.hot).all(|e| !e.editable()));
    }

    /// Today's RasterizedDB prints three replication settings as Rust debug
    /// output. Read back as the values `SET CONFIG` takes, a dropdown can show
    /// which one is current; left alone, none of its choices would match.
    #[test]
    fn a_debug_printed_setting_is_read_as_its_set_syntax() {
        let read = |key: &str, value: &str| config_value("replication", key, value);
        assert_eq!(
            read("compression", "Compression { mode: Auto, codec: Zstd, level: 1, min_bytes: 512, min_ratio: 0.9 }"),
            "auto:zstd:1"
        );
        assert_eq!(read("compression", "Compression { mode: Always, codec: Zstd, level: 3, min_bytes: 512, min_ratio: 0.9 }"), "zstd:3");
        assert_eq!(read("compression", "Compression { mode: Off, codec: Zstd, level: 1, min_bytes: 512, min_ratio: 0.9 }"), "none");
        assert_eq!(read("mode", "Async"), "async");
        assert_eq!(read("mode", "Quorum(2)"), "quorum:2");
        assert_eq!(read("mode", "All"), "all");
        assert_eq!(read("conflict", "LastWriterWins"), "last-writer-wins");
        // Already in the right spelling, or not one of these: untouched.
        assert_eq!(read("mode", "quorum:2"), "quorum:2");
        assert_eq!(config_value("filter", "enabled", "true"), "true");
    }

    #[test]
    fn a_setting_with_fixed_values_offers_them() {
        use crate::model::choice_of;
        let entry = |key: &str, value: &str, options: &str| ConfigEntry {
            section: "replication".into(),
            key: key.into(),
            value: value.into(),
            options: options.into(),
            ..ConfigEntry::default()
        };
        let mode = entry("mode", "quorum:2", "");
        let choices = mode.choices();
        assert_eq!(choices.iter().map(|c| c.to_string()).collect::<Vec<_>>(), ["async", "sync", "all", "quorum…"]);
        assert_eq!(choice_of(&choices, "quorum:2"), Some((3, "2".to_string())));
        assert_eq!(choices[3].value("5"), "quorum:5");
        assert_eq!(choice_of(&choices, "sometimes"), None);

        let compression = entry("compression", "zstd", "");
        assert_eq!(choice_of(&compression.choices(), "zstd"), Some((1, String::new())));
        assert_eq!(choice_of(&compression.choices(), "auto:zstd:9"), Some((2, "9".to_string())));

        // Booleans, in the spelling the value already has.
        let flag = ConfigEntry { section: "wal".into(), key: "synchronous_commit".into(), value: "on".into(), ..ConfigEntry::default() };
        assert_eq!(flag.choices().iter().map(|c| c.to_string()).collect::<Vec<_>>(), ["on", "off"]);
        let flag = ConfigEntry { value: "false".into(), ..flag };
        assert_eq!(flag.choices().iter().map(|c| c.to_string()).collect::<Vec<_>>(), ["true", "false"]);
        // The server's own list wins over every fallback.
        let reported = entry("mode", "async", "async|all");
        assert_eq!(reported.choices().len(), 2);
        // RasterizedDB lists some with commas.
        let commas = entry("key_reads_by_index", "on", "on, off");
        assert_eq!(commas.choices().iter().map(|c| c.to_string()).collect::<Vec<_>>(), ["on", "off"]);
        assert_eq!(choice_of(&commas.choices(), "off"), Some((1, String::new())));
        // A range is not a choice of one.
        let bounded = entry("row_group_rows", "122880", "1024 to 122880");
        assert!(bounded.choices().is_empty());
        assert_eq!(bounded.range(), Some("1024 to 122880"));
        assert_eq!(mode.range(), None);
        // A number is a text box.
        assert!(entry("ack_timeout_ms", "5000", "").choices().is_empty());
        // PostgreSQL lists an empty value among an enum's choices.
        let tls = entry("ssl_max_protocol_version", "", "|TLSv1.2|TLSv1.3");
        assert_eq!(choice_of(&tls.choices(), ""), Some((0, String::new())));
        assert_eq!(tls.choices()[0].to_string(), "(none)");
    }

    #[test]
    fn a_restore_names_its_target_exactly() {
        assert_eq!(
            restore_sql("/tmp/copy", &RestoreTarget::Latest).unwrap(),
            "RESTORE DATABASE FROM S3 TO '/tmp/copy'"
        );
        assert_eq!(
            restore_sql("/tmp/copy", &RestoreTarget::Lsn(918273)).unwrap(),
            "RESTORE DATABASE FROM S3 TO '/tmp/copy' AT LSN 918273"
        );
        assert_eq!(
            restore_sql("/tmp/copy", &RestoreTarget::Time("2026-08-20T10:00:00Z".into())).unwrap(),
            "RESTORE DATABASE FROM S3 TO '/tmp/copy' AT TIME '2026-08-20T10:00:00Z'"
        );
        assert_eq!(
            restore_sql("/tmp/copy", &RestoreTarget::Snapshot("snap-1".into())).unwrap(),
            "RESTORE DATABASE FROM SNAPSHOT 'snap-1' TO '/tmp/copy'"
        );
        assert_eq!(
            restore_sql("/tmp/copy", &RestoreTarget::Mark(" before o'clock ".into())).unwrap(),
            "RESTORE DATABASE FROM S3 TO '/tmp/copy' AT MARK 'before o''clock'"
        );
    }

    fn grid(columns: &[&str], rows: &[&[Option<&str>]]) -> Grid {
        Grid {
            columns: columns.iter().map(|c| c.to_string()).collect(),
            rows: rows.iter().map(|r| r.iter().map(|v| v.map(str::to_string)).collect()).collect(),
            ..Grid::default()
        }
    }

    #[test]
    fn a_marks_statements_name_it_exactly() {
        assert_eq!(take_mark_sql(" a'b ").unwrap(), "CLUSTER BACKUP MARK 'a''b'");
        assert_eq!(drop_mark_sql("a'b").unwrap(), "CLUSTER BACKUP DROP MARK 'a''b'");
        let target = RestoreTarget::Mark("nightly".into());
        assert_eq!(verify_backup_sql(&target).unwrap(), "VERIFY BACKUP AT MARK 'nightly'");
        assert!(in_place_restore_command(&[], &target).ends_with("--restore-replace --restore-at-mark nightly"));
        assert!(target.discards_later_commits());
        assert!(target.label().contains("\"nightly\""), "{}", target.label());
        for bad in ["", "  ", "a\nb"] {
            assert!(take_mark_sql(bad).is_err(), "{bad:?}");
            assert!(restore_sql("/tmp/x", &RestoreTarget::Mark(bad.into())).is_err(), "{bad:?}");
        }
        assert!(take_mark_sql(&"x".repeat(101)).is_err());
    }

    /// An older server answers an unknown `SHOW` with one empty column, and
    /// that must not read as "none": the page would offer what is not there.
    #[test]
    fn a_server_without_a_statement_is_not_one_with_no_rows() {
        let unknown = grid(&["cluster marks"], &[&[Some("")]]);
        assert_eq!(parse_backup_marks(&unknown), None);
        assert_eq!(parse_database_quota(&unknown), None);
        assert_eq!(parse_shard_clock(&unknown), None);
        assert!(parse_shard_members(&unknown).is_empty());
        assert!(parse_shard_split(&unknown).is_empty());
        assert_eq!(database_quota_sql(Flavor::Postgres), None);
    }

    #[test]
    fn the_answers_of_1_2_10_are_read() {
        let columns = ["name", "taken_at", "state", "restorable", "shard", "map_epoch", "map_digest", "prepared", "points", "map"];
        let marks = parse_backup_marks(&grid(
            &columns,
            &[
                &[Some("a"), Some("t"), Some("archived"), Some("yes"), Some("2"), Some("7"), Some("00ff"), Some("1"), Some("p"), Some("m")],
                &[Some("b"), Some("t"), Some("pending"), Some("no"), None, None, None, Some("0"), Some("p"), None],
            ],
        ))
        .unwrap();
        assert!(marks[0].archived && marks[0].restorable);
        assert_eq!((marks[0].shard, marks[0].map_epoch, marks[0].map_digest.as_deref()), (Some(2), Some(7), Some("00ff")));
        assert!(!marks[1].archived && !marks[1].restorable);
        assert_eq!((marks[1].shard, marks[1].map_digest.as_deref()), (None, None));

        let quota = parse_database_quota(&grid(
            &["database", "used_bytes", "limit_bytes", "state", "refused_writes"],
            &[&[Some("app"), Some("10"), Some("10"), Some("full"), Some("3")], &[Some("own"), Some("5"), None, Some("unlimited"), Some("0")]],
        ))
        .unwrap();
        assert!(quota[0].is_full() && quota[0].refused == 3);
        assert_eq!(quota[1].limit, None);

        let members = parse_shard_members(&grid(
            &["id", "role", "self", "address", "matched", "last_index"],
            &[&[Some("1"), Some("leader"), Some("t"), None, Some("9"), Some("9")], &[Some("2"), Some("voter"), Some("f"), Some("b:7"), None, Some("9")]],
        ));
        assert!(members[0].own && members[0].address.is_none());
        assert_eq!((members[1].address.as_deref(), members[1].matched), (Some("b:7"), None));

        let split = parse_shard_split(&grid(
            &["side", "state", "shard", "lo", "hi", "id"],
            &[&[Some("clone"), Some("copying"), Some("3"), None, None, None]],
        ));
        assert_eq!((split[0].shard, split[0].lo.as_str(), split[0].running()), (3, "", true));
    }

    #[test]
    fn a_topic_is_selected_with_the_read_controls() {
        let form = |partition: &str, from: &str, limit: &str| BrokerReadForm {
            partition: partition.into(),
            from: from.into(),
            limit: limit.into(),
        };
        assert_eq!(
            broker_select_sql("o'rders", &form("", "EARLIEST", "100")).unwrap(),
            "SELECT partition, \"offset\", time, key, value, headers\nFROM broker_read('o''rders', max_rows => 100)\n\
             ORDER BY partition, \"offset\";"
        );
        assert_eq!(
            broker_select_sql("t", &form("2", "17", "")).unwrap(),
            "SELECT partition, \"offset\", time, key, value, headers\nFROM broker_read('t', partition => 2, from_offset => 17)\n\
             ORDER BY partition, \"offset\";"
        );
        // `max_rows` would keep the oldest.
        let latest = broker_select_sql("t", &form("", "latest", "5")).unwrap();
        assert!(latest.ends_with("FROM broker_read('t')\nORDER BY time DESC, \"offset\" DESC\nLIMIT 5;"), "{latest}");
        assert!(broker_select_sql("t", &form("x", "", "")).is_err());
        assert!(broker_select_sql("t", &form("", "", "1; DROP")).is_err());
        assert!(broker_select_probe_sql("t").contains("max_rows => 0"));
    }

    #[test]
    fn a_message_is_sent_in_a_block_with_its_statement_unchanged() {
        let form = BrokerPublishForm { target: "t".into(), value: "a;b".into(), ..Default::default() };
        let sql = broker_transaction_sql(&form).unwrap();
        assert!(sql.starts_with("BEGIN;\n") && sql.ends_with(";\nCOMMIT;"), "{sql}");
        assert!(sql.contains(&broker_publish_sql(&form).unwrap()), "{sql}");
        assert!(broker_transaction_sql(&BrokerPublishForm::default()).is_err());
    }

    /// A path is a literal, not an identifier. Quoting it the other way would
    /// make `/var/lib/x` a relation name, and a path containing a quote would
    /// end the statement early.
    #[test]
    fn a_restore_path_is_quoted_as_a_literal() {
        let sql = restore_sql("/tmp/o'brien", &RestoreTarget::Latest).unwrap();
        assert!(sql.contains("TO '/tmp/o''brien'"), "{sql}");
    }

    /// A half-filled form must not produce a statement that restores something
    /// other than what the dialog described.
    #[test]
    fn an_incomplete_restore_is_refused_before_it_is_sent() {
        assert!(restore_sql("", &RestoreTarget::Latest).is_err());
        assert!(restore_sql("   ", &RestoreTarget::Latest).is_err());
        assert!(restore_sql("/tmp/x", &RestoreTarget::Snapshot(String::new())).is_err());
        assert!(restore_sql("/tmp/x", &RestoreTarget::Time("  ".into())).is_err());
    }

    /// VERIFY BACKUP takes the restore form's target but never its directory.
    #[test]
    fn verify_backup_follows_the_target() {
        assert_eq!(verify_backup_sql(&RestoreTarget::Latest).unwrap(), "VERIFY BACKUP");
        assert_eq!(
            verify_backup_sql(&RestoreTarget::Snapshot("snap-1".into())).unwrap(),
            "VERIFY BACKUP FROM SNAPSHOT 'snap-1'"
        );
        assert_eq!(verify_backup_sql(&RestoreTarget::Lsn(42)).unwrap(), "VERIFY BACKUP AT LSN 42");
        assert_eq!(
            verify_backup_sql(&RestoreTarget::Time("2026-12-01T10:00:00Z".into())).unwrap(),
            "VERIFY BACKUP AT TIME '2026-12-01T10:00:00Z'"
        );
        assert!(verify_backup_sql(&RestoreTarget::Snapshot(" ".into())).is_err());
        assert!(verify_backup_sql(&RestoreTarget::Time("".into())).is_err());
        assert_eq!(verify_table_sql("it's"), "SELECT rdb_verify_table('it''s')");
    }

    #[test]
    fn verify_rows_read_their_verdict() {
        let grid = index_grid(
            &["table", "rows_decoded", "columns", "indexes", "checksums", "result", "snapshot_id"],
            &[
                &["a", "10", "3", "ok", "not kept", "ok", "snap-1"],
                &["b", "5", "2", "ok", "1 mismatch", "FAILED: checksum mismatch", "snap-1"],
            ],
        );
        let rows = parse_verify_rows(&grid);
        assert_eq!(rows.len(), 2);
        assert!(rows[0].ok());
        assert!(!rows[1].ok());
        assert!(verify_summary(&rows[1]).contains("FAILED"));
    }

    /// One entry a profile, its settings in order; an older server's answer
    /// (a runtime parameter's one column) is no profiles, not a broken one.
    #[test]
    fn profiles_fold_by_name() {
        let cols = ["profile", "title", "active", "setting", "value", "required", "why", "summary", "tradeoff"];
        let grid = index_grid(
            &cols,
            &[
                &["mission-critical", "Mission critical", "true", "--data-checksums", "on", "false", "w1", "s", "t"],
                &["mission-critical", "Mission critical", "true", "--raft-mode", "certified", "true", "w2", "s", "t"],
                &["throughput", "Throughput", "false", "--wal-sync", "group", "false", "w3", "s2", "t2"],
            ],
        );
        let profiles = parse_profiles(&grid);
        assert_eq!(profiles.len(), 2);
        assert!(profiles[0].active && !profiles[1].active);
        assert_eq!(profiles[0].settings.len(), 2);
        assert!(profiles[0].settings[1].2);
        assert!(parse_profiles(&index_grid(&["profiles"], &[&[""]])).is_empty());
    }

    #[test]
    fn declared_partitions_and_comments_parse() {
        let grid = index_grid(
            &["parent", "partition", "strategy", "key_columns", "bound"],
            &[&["ev", "", "range", "y, m", ""], &["ev", "ev_a", "range", "y, m", "FOR VALUES FROM (1) TO (2)"]],
        );
        let rows = parse_declared_partitions(&grid);
        assert_eq!(rows.len(), 2);
        assert!(rows[0].partition.is_empty() && rows[1].partition == "ev_a");
        assert!(parse_declared_partitions(&index_grid(&["declared"], &[&[""]])).is_empty());

        let grid = index_grid(
            &["sub", "column_name", "comment"],
            &[&["0", "", "orders by day"], &["2", "total", "in cents"]],
        );
        let (table, columns) = parse_comments(&grid);
        assert_eq!(table.as_deref(), Some("orders by day"));
        assert_eq!(columns.get("total").map(String::as_str), Some("in cents"));
        assert_eq!(comment_sql("t", None, ""), "COMMENT ON TABLE \"t\" IS NULL");
        assert_eq!(comment_sql("t", Some("c"), "x"), "COMMENT ON COLUMN \"t\".\"c\" IS 'x'");
    }

    #[test]
    fn bound_values_are_quoted_unless_numbers_or_words() {
        assert_eq!(bound_value("2026").unwrap(), "2026");
        assert_eq!(bound_value("-1.5").unwrap(), "-1.5");
        assert_eq!(bound_value("minvalue").unwrap(), "MINVALUE");
        assert_eq!(bound_value("2026-01-01").unwrap(), "'2026-01-01'");
        assert_eq!(bound_value("'2026-01-01'").unwrap(), "'2026-01-01'");
        assert_eq!(bound_value("1.").unwrap(), "'1.'");
        assert!(bound_value(" ").is_err());
        assert_eq!(split_list_values("'a,b', c"), ["'a,b'", "c"]);
    }

    #[test]
    fn a_deferred_key_is_read_from_the_map() {
        let grid = index_grid(
            &["kind", "from_table", "from_column", "to_table", "to_column", "constraint_name", "on_delete", "deferral"],
            &[&["fk", "kid", "p", "par", "id", "kid_p", "NO ACTION", "DEFERRABLE INITIALLY DEFERRED"]],
        );
        assert_eq!(parse_relationships(&grid)[0].deferral, "DEFERRABLE INITIALLY DEFERRED");
    }

    #[test]
    fn slots_read_both_spellings_of_true() {
        let grid = index_grid(
            &["slot_name", "plugin", "database", "temporary", "active", "restart_lsn", "confirmed_flush_lsn"],
            &[&["dbz", "pgoutput", "app", "f", "true", "0/10", "0/20"]],
        );
        let slots = parse_replication_slots(&grid);
        assert_eq!(slots.len(), 1);
        assert!(!slots[0].temporary && slots[0].active);
        assert_eq!(drop_replication_slot_sql("dbz"), "SELECT pg_drop_replication_slot('dbz')");
    }

    #[test]
    fn a_publication_lists_its_tables_or_all_of_them() {
        let publications = index_grid(&["pubname", "puballtables"], &[&["every", "t"], &["some", "false"]]);
        let tables = index_grid(
            &["pubname", "tablename"],
            &[&["every", "a"], &["some", "a"], &["some", "b"]],
        );
        let read = parse_publications(&publications, &tables);
        assert!(read[0].all_tables && read[0].tables.is_empty());
        assert_eq!((read[1].all_tables, read[1].tables.as_slice()), (false, &["a".to_string(), "b".into()][..]));

        assert_eq!(create_publication_sql("p", " ").unwrap(), "CREATE PUBLICATION \"p\" FOR ALL TABLES");
        assert_eq!(create_publication_sql("p", "a, B,").unwrap(), "CREATE PUBLICATION \"p\" FOR TABLE \"a\", \"B\"");
        assert!(create_publication_sql(" ", "a").is_err());
    }

    /// Only `Latest` replays everything; the warning hangs off this.
    #[test]
    fn every_target_but_latest_discards_commits() {
        assert!(!RestoreTarget::Latest.discards_later_commits());
        assert!(RestoreTarget::Lsn(1).discards_later_commits());
        assert!(RestoreTarget::Time("x".into()).discards_later_commits());
        assert!(RestoreTarget::Snapshot("x".into()).discards_later_commits());
    }

    /// The in-place command is copied into a shell during an incident, so it
    /// has to be correct and it has to quote what a shell would otherwise eat.
    #[test]
    fn the_in_place_command_is_built_from_the_destination() {
        let status = vec![
            Stat { metric: "source_directory".into(), value: "/var/lib/rdb".into(), detail: String::new() },
            Stat { metric: "bucket".into(), value: "my-backups".into(), detail: String::new() },
            Stat { metric: "prefix".into(), value: "prod/orders/".into(), detail: String::new() },
            Stat { metric: "region".into(), value: "eu-central-1".into(), detail: String::new() },
        ];

        let command = in_place_restore_command(&status, &RestoreTarget::Latest);
        assert!(command.contains("--location /var/lib/rdb"), "{command}");
        assert!(command.contains("--s3-bucket my-backups"), "{command}");
        // The trailing slash the status reports is not part of the flag value.
        assert!(command.contains("--s3-prefix prod/orders"), "{command}");
        assert!(!command.contains("prod/orders/ "), "{command}");
        assert!(command.contains("--restore-from-s3 --restore-replace"), "{command}");

        let at_time = in_place_restore_command(
            &status,
            &RestoreTarget::Time("2026-08-20 09:55:00".into()),
        );
        assert!(
            at_time.contains("--restore-at-time '2026-08-20 09:55:00'"),
            "a value with a space has to survive the shell: {at_time}"
        );
    }

    /// PostgreSQL has no SQL-visible backup catalogue, and inventing one would
    /// mean showing an empty list where the honest answer is "not here".
    #[test]
    fn only_rasterizeddb_has_a_catalogue_to_list() {
        assert!(backups_sql(Flavor::Rasterized).is_some());
        assert!(backups_sql(Flavor::Postgres).is_none());
        assert!(backups_are_manageable(Flavor::Rasterized));
        assert!(!backups_are_manageable(Flavor::Postgres));
    }

    /// Both dialects have to answer the health questions the page branches on,
    /// or PostgreSQL renders as "not configured" whatever its archiver says.
    #[test]
    fn both_dialects_answer_the_backup_health_questions() {
        for metric in ["feature_compiled", "configured", "archiving_suspended", "source_directory"] {
            assert!(
                PG_BACKUP_STATUS.contains(&format!("'{}'", metric)),
                "PG_BACKUP_STATUS does not report `{}`",
                metric
            );
        }
    }

    #[test]
    fn an_import_statement_quotes_every_value() {
        let request = ImportRequest {
            host: "db.internal".into(),
            port: "5432".into(),
            database: "shop".into(),
            user: "migrator".into(),
            password: "it's secret".into(),
            sslmode: SslMode::VerifyFull,
            schema: "public".into(),
            exclude: " audit_log , sessions ".into(),
            target: "shop".into(),
            dry_run: true,
            skip_constraints: false,
        };
        let sql = import_sql(&request).unwrap();

        assert!(sql.contains("HOST 'db.internal' PORT 5432"), "{sql}");
        assert!(sql.contains("PASSWORD 'it''s secret'"), "a quote must not end it: {sql}");
        assert!(sql.contains("SSLMODE 'verify-full'"), "{sql}");
        assert!(sql.contains("EXCLUDE TABLES (audit_log, sessions)"), "{sql}");
        assert!(sql.ends_with("DRY RUN INTO shop"), "{sql}");
    }

    /// The options are clauses, and each has to appear only when asked for.
    #[test]
    fn the_optional_clauses_are_optional() {
        let request = ImportRequest {
            database: "shop".into(),
            user: "u".into(),
            target: "shop".into(),
            schema: String::new(),
            dry_run: false,
            ..ImportRequest::default()
        };
        let sql = import_sql(&request).unwrap();
        assert!(!sql.contains("DRY RUN"), "{sql}");
        assert!(!sql.contains("SCHEMA"), "{sql}");
        assert!(!sql.contains("EXCLUDE"), "{sql}");
        assert!(!sql.contains("WITHOUT CONSTRAINTS"), "{sql}");
        assert!(sql.ends_with("INTO shop"), "{sql}");
    }

    /// Finding out what an import would do, before it does it, is the default.
    #[test]
    fn an_import_previews_by_default() {
        assert!(ImportRequest::default().dry_run);
    }

    #[test]
    fn an_incomplete_import_is_refused_before_it_is_sent() {
        let good = ImportRequest {
            database: "shop".into(),
            user: "u".into(),
            target: "shop".into(),
            ..ImportRequest::default()
        };
        assert!(import_sql(&good).is_ok());

        for broken in [
            ImportRequest { host: String::new(), ..good.clone() },
            ImportRequest { database: String::new(), ..good.clone() },
            ImportRequest { user: String::new(), ..good.clone() },
            ImportRequest { target: String::new(), ..good.clone() },
            ImportRequest { port: "not-a-port".into(), ..good.clone() },
        ] {
            assert!(import_sql(&broken).is_err());
        }
    }

    #[test]
    fn a_kv_scan_continues_from_its_cursor_and_quotes_its_pattern() {
        assert_eq!(kv_scan_sql("0", "user:*", 500), "KV SCAN 0 MATCH 'user:*' COUNT 500");
        assert_eq!(kv_scan_sql("17", "", 10), "KV SCAN 17 MATCH '*' COUNT 10");
        assert_eq!(kv_scan_sql("1; DROP", "it's", 10), "KV SCAN 0 MATCH 'it''s' COUNT 10");
        let page = Grid {
            columns: vec!["cursor".into(), "key".into()],
            rows: vec![vec![Some("3".into()), Some("a".into())], vec![Some("3".into()), Some("b".into())]],
            tag: String::new(),
            total: None,
        };
        assert_eq!(parse_kv_scan(&page), (Some("3".to_string()), vec!["a".into(), "b".into()]));
        let empty_done = Grid {
            columns: vec!["cursor".into(), "key".into()],
            rows: vec![vec![Some("0".into()), None]],
            tag: String::new(),
            total: None,
        };
        assert_eq!(parse_kv_scan(&empty_done), (None, vec![]));
        assert_eq!(kv_value_sql("hash", "h'1").as_deref(), Some("KV HGETALL 'h''1'"));
        assert_eq!(kv_value_sql("stream", "x"), None);
    }

    #[test]
    fn a_password_never_reaches_the_history() {
        assert_eq!(
            redact_passwords("CREATE ROLE \"a\" LOGIN PASSWORD 'it''s secret'"),
            "CREATE ROLE \"a\" LOGIN PASSWORD '********'"
        );
        assert_eq!(
            redact_passwords("alter role a password /* new */ E'x\\'y'; SELECT 'password'"),
            "alter role a password /* new */ '********'; SELECT 'password'"
        );
        assert_eq!(
            redact_passwords("ALTER ROLE a PASSWORD 'line one\nline two' LOGIN"),
            "ALTER ROLE a PASSWORD '********'\n'********' LOGIN"
        );
        assert_eq!(redact_passwords("SELECT password FROM t"), "SELECT password FROM t");
    }

    #[test]
    fn what_a_role_may_reach_is_read_and_changed() {
        let grants = index_grid(
            &["grantor", "grantee", "table_name", "privilege_type", "is_grantable"],
            &[
                &["rdb", "app", "pay", "SELECT", "NO"],
                &["rdb", "app", "pay", "INSERT", "YES"],
                &["rdb", "rdb", "pay", "SELECT", "YES"],
                &["rdb", "auditors", "sec", "SELECT", "NO"],
            ],
        );
        let (g, owned) = parse_table_grants(&grants);
        assert_eq!(owned, [("rdb".to_string(), "pay".to_string())]);
        assert_eq!(g.len(), 2);
        assert_eq!((g[0].privileges.clone(), g[0].grantable.clone()), (vec!["SELECT".to_string(), "INSERT".to_string()], vec!["INSERT".to_string()]));

        let d = parse_default_privileges(&index_grid(&["owner", "kind", "acl"], &[&["rdb", "r", "{auditors=rw/rdb,=r/rdb}"]]));
        assert_eq!(d.len(), 2);
        assert_eq!((d[0].grantee.as_str(), d[0].kind.as_str(), d[0].privileges.clone()), ("auditors", "TABLES", vec!["SELECT".to_string(), "UPDATE".to_string()]));
        assert_eq!(d[1].grantee, "public");
        assert_eq!(revoke_default_sql(&d[0], "rdb"), "ALTER DEFAULT PRIVILEGES REVOKE SELECT, UPDATE ON TABLES FROM \"auditors\"");

        let p = parse_policies(&index_grid(
            &["name", "table_name", "cmd", "permissive", "roles", "using_expr", "check_expr"],
            &[&["own", "pay", "r", "t", "{app,ops}", "id > 1", ""]],
        ));
        assert_eq!((p[0].command.as_str(), p[0].roles.clone()), ("SELECT", vec!["app".to_string(), "ops".to_string()]));

        let role = RoleInfo { name: "app".into(), can_login: true, conn_limit: -1, ..RoleInfo::default() };
        assert_eq!(alter_role_sql(&role, true, false, false, false, false, "", ""), Err("nothing changed".to_string()));
        assert_eq!(
            alter_role_sql(&role, false, false, true, false, false, "5", "2027-01-01").unwrap(),
            "ALTER ROLE \"app\" NOLOGIN CREATEDB CONNECTION LIMIT 5 VALID UNTIL '2027-01-01'"
        );
        assert!(alter_role_sql(&role, true, false, false, false, false, "x", "").is_err());
        assert!(alter_role_sql(&role, true, false, false, false, false, "", "2027-02-30").is_err());
        assert_eq!(date_problem("2027-02-30").unwrap(), "2027-02-30 has no day 30.");
        assert_eq!(date_problem("2028-02-29 23:59"), None);
        assert!(date_problem("27-1-1").is_some());
        assert!(date_problem("2027-01-01 25:00").is_some());
        assert_eq!(
            grant_table_sql("sec", &["SELECT"], "app", true).unwrap(),
            "GRANT SELECT ON \"sec\" TO \"app\" WITH GRANT OPTION"
        );
        assert!(grant_table_sql("sec", &[], "app", false).is_err());
        assert_eq!(
            create_policy_sql("mine", "pay", "SELECT", "app", "owner = current_user", "").unwrap(),
            "CREATE POLICY \"mine\" ON \"pay\" FOR SELECT TO \"app\" USING (owner = current_user)"
        );
        assert!(create_policy_sql("p", "pay", "SELECT", "app", "", "x").is_err());
        assert!(create_policy_sql("p", "pay", "INSERT", "app", "x", "").is_err());
    }

    #[test]
    fn a_role_is_created_in_the_form_both_servers_take() {
        assert_eq!(
            create_role_sql(" ops ", "pw'1", true, true).unwrap(),
            "CREATE ROLE \"ops\" SUPERUSER LOGIN PASSWORD 'pw''1'"
        );
        assert_eq!(
            create_role_sql("reader", "", false, false).unwrap(),
            "CREATE ROLE \"reader\" NOLOGIN"
        );
        assert!(create_role_sql("", "x", true, false).is_err());
        assert!(create_role_sql("a", "", true, false).is_err());
        assert_eq!(
            role_password_sql("ops", "n").unwrap(),
            "ALTER ROLE \"ops\" PASSWORD 'n'"
        );
        assert!(role_password_sql("ops", "").is_err());
    }

    /// The filter goes in whole, between the table and the order, and a line
    /// comment in it ends before the `ORDER BY` and `LIMIT`.
    #[test]
    fn a_filter_is_one_condition_inside_the_page() {
        let filter = RowFilter::parse("  status = 'a;b' -- open ones\n AND (n > 1) ")
            .unwrap()
            .unwrap();
        assert_eq!(
            page_sql("users", Some(&filter), Some("id"), None, 50, 0),
            "SELECT * FROM \"users\" WHERE (\nstatus = 'a;b' -- open ones\n AND (n > 1)\n) \
             ORDER BY \"id\" LIMIT 50 OFFSET 0"
        );
        assert_eq!(
            count_sql("users", Some(&filter)),
            "SELECT COUNT(*) AS n FROM \"users\" WHERE (\nstatus = 'a;b' -- open ones\n AND (n > 1)\n)"
        );
        assert_eq!(count_sql("users", None), "SELECT COUNT(*) AS n FROM \"users\"");
        assert_eq!(RowFilter::parse("   ").unwrap(), None);
        for bad in [
            "1 = 1; DELETE FROM users",
            "id = 1) OR (1 = 1",
            "(id = 1",
            "name = 'open",
            "id = 1 /* unfinished",
        ] {
            assert!(RowFilter::parse(bad).is_err(), "{bad}");
        }
    }

    /// Paging without an order is paging on nothing: the same row can appear on
    /// two pages and another on none.
    #[test]
    fn a_page_orders_by_the_key_when_there_is_one() {
        assert_eq!(
            page_sql("users", None, Some("id"), None, 50, 100),
            "SELECT * FROM \"users\" ORDER BY \"id\" LIMIT 50 OFFSET 100"
        );
        assert_eq!(
            page_sql("users", None, None, None, 50, 0),
            "SELECT * FROM \"users\" LIMIT 50 OFFSET 0"
        );
    }

    /// A clicked header sorts the whole table, not the page in hand — and the
    /// key stays behind it, or a column full of equal values would page
    /// unstably again.
    #[test]
    fn a_clicked_header_orders_in_front_of_the_key() {
        assert_eq!(
            page_sql("users", None, Some("id"), Some(("email", false)), 50, 0),
            "SELECT * FROM \"users\" ORDER BY \"email\", \"id\" LIMIT 50 OFFSET 0"
        );
        assert_eq!(
            page_sql("users", None, Some("id"), Some(("email", true)), 50, 0),
            "SELECT * FROM \"users\" ORDER BY \"email\" DESC, \"id\" LIMIT 50 OFFSET 0"
        );
    }

    /// Sorting by the key itself must not name it twice: `ORDER BY "id" DESC,
    /// "id"` does not mean what it looks like, and some servers refuse it.
    #[test]
    fn sorting_by_the_key_names_it_once() {
        assert_eq!(
            page_sql("users", None, Some("id"), Some(("id", true)), 50, 0),
            "SELECT * FROM \"users\" ORDER BY \"id\" DESC LIMIT 50 OFFSET 0"
        );
    }

    /// A table with nothing identifying a row can still be sorted; it just has
    /// no tie-break, which the browser already warns about.
    #[test]
    fn a_keyless_table_still_sorts() {
        assert_eq!(
            page_sql("events", None, None, Some(("at", true)), 50, 0),
            "SELECT * FROM \"events\" ORDER BY \"at\" DESC LIMIT 50 OFFSET 0"
        );
    }
}

// ---------------------------------------------------------------------------
// Branches (RasterizedDB)
// ---------------------------------------------------------------------------

pub const BRANCHES_SQL: &str = "SHOW BRANCHES";

/// `CREATE BRANCH …` from the form, or why it cannot be sent yet.
pub fn create_branch_sql(form: &BranchForm) -> Result<String, String> {
    let name = form.name.trim();
    if name.is_empty() {
        return Err("a branch needs a name".to_string());
    }
    let mut sql = format!("CREATE BRANCH {}", quote_ident(name));
    if !form.source.trim().is_empty() {
        sql.push_str(&format!(" FROM {}", quote_ident(form.source.trim())));
    }
    let value = form.value.trim();
    match form.point {
        BranchPointKind::Now => {}
        BranchPointKind::Timestamp => {
            if value.is_empty() {
                return Err("a timestamp, as in 2026-11-19 10:00:00+00".to_string());
            }
            sql.push_str(&format!(" AS OF TIMESTAMP {}", quote_literal(value)));
        }
        BranchPointKind::Lsn => {
            let lsn: u64 = value
                .parse()
                .map_err(|_| "an LSN is a whole number, as SHOW BACKUPS reports it".to_string())?;
            sql.push_str(&format!(" AS OF LSN {lsn}"));
        }
        BranchPointKind::Snapshot => {
            if value.is_empty() {
                return Err("a snapshot id, as SHOW BACKUPS lists it".to_string());
            }
            sql.push_str(&format!(" AS OF SNAPSHOT {}", quote_literal(value)));
        }
    }
    if !form.keep_base {
        sql.push_str(" WITHOUT BASE");
    }
    Ok(sql)
}

pub fn branch_diff_sql(name: &str) -> String {
    format!("SHOW BRANCH DIFF {}", quote_ident(name))
}

pub fn reset_branch_sql(name: &str) -> String {
    format!("RESET BRANCH {}", quote_ident(name))
}

pub fn promote_branch_sql(name: &str) -> String {
    format!("PROMOTE BRANCH {}", quote_ident(name))
}

pub fn drop_branch_sql(name: &str) -> String {
    format!("DROP BRANCH {}", quote_ident(name))
}

pub fn merge_branch_sql(name: &str, policy: MergePolicy, allow_drop: bool) -> String {
    let mut sql = format!("MERGE BRANCH {}", quote_ident(name));
    match policy {
        MergePolicy::Fail => {}
        MergePolicy::BranchWins => sql.push_str(" ON CONFLICT BRANCH WINS"),
        MergePolicy::ParentWins => sql.push_str(" ON CONFLICT PARENT WINS"),
    }
    if allow_drop {
        sql.push_str(" ALLOW DROP");
    }
    sql
}

pub fn parse_branches(grid: &Grid) -> Vec<BranchInfo> {
    (0..grid.rows.len())
        .map(|i| {
            let text = |c: &str| grid.value(i, c).unwrap_or("").to_string();
            let number = |c: &str| grid.number(i, c).unwrap_or(0);
            BranchInfo {
                name: text("branch"),
                parent: text("parent"),
                parent_exists: matches!(grid.value(i, "parent_exists"), Some("t" | "true" | "1")),
                point: text("point"),
                parent_lsn: number("parent_lsn"),
                method: text("method"),
                created_at: text("created_at"),
                merged_at: text("merged_at"),
                size: number("size_bytes"),
                base: number("base_bytes"),
                sessions: number("sessions"),
                depth: number("depth"),
                path: text("path"),
                children: number("children"),
                via: text("via"),
            }
        })
        .collect()
}

/// The branches as a tree, one line per database: each tree's root (the
/// ordinary database it grows from, marked when it is gone) and every
/// branch under its parent, siblings by name.
///
/// ```text
/// prod
/// ├─ dev
/// │  └─ feature
/// └─ hotfix
/// ```
pub fn branch_tree(branches: &[BranchInfo]) -> String {
    use std::collections::{BTreeMap, BTreeSet};
    let names: BTreeSet<&str> = branches.iter().map(|b| b.name.as_str()).collect();
    let mut children: BTreeMap<&str, Vec<&BranchInfo>> = BTreeMap::new();
    for b in branches {
        children.entry(b.parent.as_str()).or_default().push(b);
    }
    for list in children.values_mut() {
        list.sort_by(|a, b| a.name.cmp(&b.name));
    }
    let roots: Vec<(&str, bool)> = branches
        .iter()
        .filter(|b| !names.contains(b.parent.as_str()))
        .map(|b| (b.parent.as_str(), b.parent_exists))
        .collect::<BTreeMap<_, _>>()
        .into_iter()
        .collect();
    fn walk<'a>(
        at: &str,
        prefix: &str,
        children: &BTreeMap<&str, Vec<&'a BranchInfo>>,
        seen: &mut BTreeSet<String>,
        out: &mut String,
    ) {
        let Some(list) = children.get(at) else { return };
        for (i, b) in list.iter().enumerate() {
            let last = i + 1 == list.len();
            if !seen.insert(b.name.clone()) {
                continue;
            }
            out.push_str(prefix);
            out.push_str(if last { "└─ " } else { "├─ " });
            out.push_str(&b.name);
            if !b.via.is_empty() {
                out.push_str(&format!("  (via {})", b.via));
            }
            out.push('\n');
            let deeper = format!("{prefix}{}", if last { "   " } else { "│  " });
            walk(&b.name, &deeper, children, seen, out);
        }
    }
    let mut out = String::new();
    let mut seen = BTreeSet::new();
    for (root, exists) in roots {
        out.push_str(root);
        if !exists {
            out.push_str("  (dropped)");
        }
        out.push('\n');
        walk(root, "", &children, &mut seen, &mut out);
    }
    out.trim_end().to_string()
}

pub fn parse_branch_diff(grid: &Grid) -> Vec<BranchDiffRow> {
    (0..grid.rows.len())
        .map(|i| {
            let text = |c: &str| grid.value(i, c).unwrap_or("").to_string();
            let number = |c: &str| grid.number(i, c).unwrap_or(0);
            BranchDiffRow {
                table: text("table_name"),
                change: text("change"),
                inserts: number("inserts"),
                updates: number("updates"),
                deletes: number("deletes"),
                conflicts: number("conflicts"),
                detail: text("detail"),
            }
        })
        .collect()
}

#[cfg(test)]
mod branch_sql_tests {
    use super::*;

    fn branch(name: &str, parent: &str, exists: bool, via: &str) -> BranchInfo {
        BranchInfo {
            name: name.into(),
            parent: parent.into(),
            parent_exists: exists,
            point: "now".into(),
            parent_lsn: 0,
            method: "copy".into(),
            created_at: String::new(),
            merged_at: String::new(),
            size: 0,
            base: 1,
            sessions: 0,
            depth: 0,
            path: String::new(),
            children: 0,
            via: via.into(),
        }
    }

    #[test]
    fn branches_draw_as_a_tree_under_their_roots() {
        let list = vec![
            branch("hotfix", "prod", true, ""),
            branch("feature", "dev", true, ""),
            branch("dev", "prod", true, ""),
            branch("old", "staging", true, "mid"),
            branch("orphan", "gone", false, ""),
        ];
        assert_eq!(
            branch_tree(&list),
            "gone  (dropped)\n└─ orphan\nprod\n├─ dev\n│  └─ feature\n└─ hotfix\nstaging\n└─ old  (via mid)"
        );
    }

    #[test]
    fn the_tree_columns_are_read_by_name_and_default_when_absent() {
        let grid = Grid {
            columns: ["branch", "parent", "parent_exists", "depth", "path", "children", "via"]
                .iter()
                .map(|c| c.to_string())
                .collect(),
            rows: vec![vec![
                Some("feature".into()),
                Some("dev".into()),
                Some("t".into()),
                Some("2".into()),
                Some("prod/dev/feature".into()),
                Some("0".into()),
                Some("".into()),
            ]],
            ..Grid::default()
        };
        let parsed = parse_branches(&grid);
        assert_eq!((parsed[0].depth, parsed[0].path.as_str()), (2, "prod/dev/feature"));
        let old = Grid {
            columns: vec!["branch".into(), "parent".into()],
            rows: vec![vec![Some("dev".into()), Some("prod".into())]],
            ..Grid::default()
        };
        assert_eq!(parse_branches(&old)[0].depth, 0);
    }

    #[test]
    fn the_form_writes_the_statement_the_server_parses() {
        let mut form = BranchForm { name: "dev".into(), ..BranchForm::default() };
        assert_eq!(create_branch_sql(&form).unwrap(), "CREATE BRANCH \"dev\"");
        form.source = "prod".into();
        form.keep_base = false;
        assert_eq!(create_branch_sql(&form).unwrap(), "CREATE BRANCH \"dev\" FROM \"prod\" WITHOUT BASE");
        form.point = BranchPointKind::Timestamp;
        assert!(create_branch_sql(&form).is_err());
        form.value = "2026-11-19 10:00:00+00".into();
        assert_eq!(
            create_branch_sql(&form).unwrap(),
            "CREATE BRANCH \"dev\" FROM \"prod\" AS OF TIMESTAMP '2026-11-19 10:00:00+00' WITHOUT BASE"
        );
        form.point = BranchPointKind::Lsn;
        assert!(create_branch_sql(&form).is_err());
        form.value = "42".into();
        assert!(create_branch_sql(&form).unwrap().contains("AS OF LSN 42"));
        assert!(create_branch_sql(&BranchForm::default()).is_err());
    }

    #[test]
    fn merge_options_are_spelled_out() {
        assert_eq!(merge_branch_sql("dev", MergePolicy::Fail, false), "MERGE BRANCH \"dev\"");
        assert_eq!(
            merge_branch_sql("dev", MergePolicy::BranchWins, true),
            "MERGE BRANCH \"dev\" ON CONFLICT BRANCH WINS ALLOW DROP"
        );
    }

    #[test]
    fn a_keyset_page_starts_after_its_key_with_or_without_a_filter() {
        assert_eq!(
            page_after_sql("t", None, "id", false, "42", 100),
            "SELECT * FROM \"t\" WHERE \"id\" > 42 ORDER BY \"id\" LIMIT 100"
        );
        let filter = RowFilter::parse("a = 1 OR b = 2").unwrap().unwrap();
        assert_eq!(
            page_after_sql("t", Some(&filter), "name", true, "'o''brien'", 10),
            "SELECT * FROM \"t\" WHERE (\na = 1 OR b = 2\n) AND \"name\" < 'o''brien' ORDER BY \"name\" DESC LIMIT 10"
        );
        assert_eq!(KeysetKind::of("bigint"), Some(KeysetKind::Integer));
        assert_eq!(KeysetKind::of("VARCHAR(40)"), Some(KeysetKind::Text));
        assert_eq!(KeysetKind::of("character varying"), Some(KeysetKind::Text));
        for other in ["UUID", "NUMERIC(10,2)", "DOUBLE PRECISION", "TIMESTAMPTZ", "CHAR(3)", "INTERVAL"] {
            assert_eq!(KeysetKind::of(other), None, "{other}");
        }
        assert_eq!(key_literal("-17", KeysetKind::Integer).as_deref(), Some("-17"));
        assert_eq!(key_literal("1e3", KeysetKind::Integer), None);
        assert_eq!(key_literal("", KeysetKind::Integer), None);
        assert_eq!(key_literal("1; DROP", KeysetKind::Integer), None);
        assert_eq!(key_literal("it's", KeysetKind::Text).as_deref(), Some("'it''s'"));
    }

    #[test]
    fn rows_parse_by_column_name() {
        let grid = Grid {
            columns: ["branch", "parent", "parent_exists", "point", "parent_lsn", "method", "created_at", "merged_at", "size_bytes", "base_bytes", "sessions"]
                .iter()
                .map(|s| s.to_string())
                .collect(),
            rows: vec![
                ["dev", "prod", "t", "now", "7", "copy", "2026-11-19T10:00:00Z", "", "1024", "1024", "2"]
                    .iter()
                    .map(|s| Some(s.to_string()))
                    .collect(),
            ],
            tag: "SELECT 1".into(),
            total: None,
        };
        let parsed = parse_branches(&grid);
        assert_eq!(parsed.len(), 1);
        assert!(parsed[0].parent_exists && parsed[0].mergeable());
        assert_eq!((parsed[0].parent_lsn, parsed[0].sessions), (7, 2));
    }
}

// ---------------------------------------------------------------------------
// Broker (`BROKER …` statements, RasterizedDB's message broker)
// ---------------------------------------------------------------------------

/// A broker argument: always single-quoted (`''` for a quote), which the
/// broker reads the same as a bare word.
pub fn broker_quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

fn broker_int(what: &str, value: &str) -> Result<Option<String>, String> {
    let v = value.trim();
    if v.is_empty() {
        return Ok(None);
    }
    if v.bytes().all(|b| b.is_ascii_digit()) && v.len() <= 18 {
        Ok(Some(v.to_string()))
    } else {
        Err(format!("{what} is a whole number"))
    }
}

/// A start position: EARLIEST, LATEST or an offset.
fn broker_start(value: &str) -> Result<String, String> {
    let v = value.trim();
    if v.eq_ignore_ascii_case("earliest") || v.eq_ignore_ascii_case("latest") {
        return Ok(v.to_ascii_uppercase());
    }
    broker_int("A start", v)?.ok_or_else(|| "a start is EARLIEST, LATEST or an offset".to_string())
}

fn broker_name(what: &str, value: &str) -> Result<String, String> {
    let v = value.trim();
    if v.is_empty() {
        return Err(format!("{what} is needed"));
    }
    Ok(broker_quote(v))
}

pub const BROKER_TOPICS_SQL: &str = "BROKER SHOW TOPICS";
pub const BROKER_QUEUES_SQL: &str = "BROKER SHOW QUEUES";
pub const BROKER_SUBSCRIPTIONS_SQL: &str = "BROKER SHOW SUBSCRIPTIONS";
pub const BROKER_EXCHANGES_SQL: &str = "BROKER SHOW EXCHANGES";
pub const BROKER_BINDINGS_SQL: &str = "BROKER SHOW BINDINGS";

/// The create form's statement, or why it cannot be made yet.
pub fn broker_create_sql(form: &BrokerForm) -> Result<String, String> {
    let mut sql;
    let opt = |sql: &mut String, word: &str, value: &str| {
        if !value.trim().is_empty() {
            sql.push_str(&format!(" {word} {}", broker_quote(value.trim())));
        }
    };
    match form.kind {
        BrokerCreateKind::Topic => {
            sql = format!("BROKER CREATE TOPIC {}", broker_name("A topic name", &form.name)?);
            if let Some(n) = broker_int("Partitions", &form.partitions)? {
                sql.push_str(&format!(" PARTITIONS {n}"));
            }
            opt(&mut sql, "DURABILITY", &form.durability);
            opt(&mut sql, "RETENTION", &form.retention);
            opt(&mut sql, "RETENTION BYTES", &form.retention_bytes);
        }
        BrokerCreateKind::Queue => {
            sql = format!("BROKER CREATE QUEUE {}", broker_name("A queue name", &form.name)?);
            opt(&mut sql, "DURABILITY", &form.durability);
            opt(&mut sql, "ACK TIMEOUT", &form.ack_timeout);
            if let Some(n) = broker_int("Max deliveries", &form.max_deliveries)? {
                sql.push_str(&format!(" MAX DELIVERIES {n}"));
            }
            opt(&mut sql, "DEAD LETTER", &form.dead_letter);
            opt(&mut sql, "TTL", &form.retention);
        }
        BrokerCreateKind::Exchange => {
            sql = format!("BROKER CREATE EXCHANGE {}", broker_name("An exchange name", &form.name)?);
            opt(&mut sql, "TYPE", &form.exchange_type);
        }
        BrokerCreateKind::Subscription => {
            sql = format!(
                "BROKER CREATE SUBSCRIPTION {} ON {}",
                broker_name("A subscription name", &form.name)?,
                broker_name("Its topic", &form.target)?
            );
            opt(&mut sql, "MODE", &form.mode);
            if !form.from.trim().is_empty() {
                sql.push_str(&format!(" FROM {}", broker_start(&form.from)?));
            }
            opt(&mut sql, "ACK TIMEOUT", &form.ack_timeout);
            if let Some(n) = broker_int("Max deliveries", &form.max_deliveries)? {
                sql.push_str(&format!(" MAX DELIVERIES {n}"));
            }
            opt(&mut sql, "DEAD LETTER", &form.dead_letter);
        }
        BrokerCreateKind::Binding => {
            sql = format!(
                "BROKER BIND {} TO {}",
                broker_name("An exchange", &form.name)?,
                broker_name("A topic or queue", &form.target)?
            );
            opt(&mut sql, "KEY", &form.key);
        }
    }
    Ok(sql)
}

/// The publish form's statement, or why it cannot be made yet.
pub fn broker_publish_sql(form: &BrokerPublishForm) -> Result<String, String> {
    let mut sql = if form.via_exchange {
        format!(
            "BROKER SEND {} {} {}",
            broker_name("An exchange", &form.target)?,
            broker_quote(form.routing_key.trim()),
            broker_quote(&form.value)
        )
    } else {
        format!("BROKER PUBLISH {} {}", broker_name("A topic or queue", &form.target)?, broker_quote(&form.value))
    };
    if !form.key.is_empty() {
        sql.push_str(&format!(" KEY {}", broker_quote(&form.key)));
    }
    if !form.header_name.trim().is_empty() {
        sql.push_str(&format!(
            " HEADER {} {}",
            broker_quote(form.header_name.trim()),
            broker_quote(&form.header_value)
        ));
    }
    Ok(sql)
}

/// `BROKER READ`: a look at a topic's records that takes nothing.
pub fn broker_read_sql(topic: &str, form: &BrokerReadForm) -> Result<String, String> {
    let mut sql = format!("BROKER READ {}", broker_name("A topic", topic)?);
    if let Some(p) = broker_int("A partition", &form.partition)? {
        sql.push_str(&format!(" PARTITION {p}"));
    }
    if !form.from.trim().is_empty() {
        sql.push_str(&format!(" FROM {}", broker_start(&form.from)?));
    }
    if let Some(n) = broker_int("A limit", &form.limit)? {
        sql.push_str(&format!(" LIMIT {n}"));
    }
    Ok(sql)
}

/// Asks whether a topic can be read with `SELECT`, reading none of it.
pub fn broker_select_probe_sql(topic: &str) -> String {
    format!("SELECT count(*) FROM broker_read({}, max_rows => 0)", broker_quote(topic))
}

/// A `SELECT` of a topic's messages (RasterizedDB 1.2.10) from the read
/// controls. It takes nothing from any subscription.
pub fn broker_select_sql(topic: &str, form: &BrokerReadForm) -> Result<String, String> {
    let mut arguments = broker_name("A topic", topic)?;
    if let Some(p) = broker_int("A partition", &form.partition)? {
        arguments.push_str(&format!(", partition => {p}"));
    }
    let start = match form.from.trim() {
        "" => String::new(),
        from => broker_start(from)?,
    };
    let limit = broker_int("A limit", &form.limit)?;
    // The function reads forwards, so the newest are the end of an order.
    let tail = if start == "LATEST" {
        let newest = "ORDER BY time DESC, \"offset\" DESC".to_string();
        limit.map_or(newest.clone(), |n| format!("{newest}\nLIMIT {n}"))
    } else {
        if start.bytes().next().is_some_and(|b| b.is_ascii_digit()) {
            arguments.push_str(&format!(", from_offset => {start}"));
        }
        if let Some(n) = limit {
            arguments.push_str(&format!(", max_rows => {n}"));
        }
        "ORDER BY partition, \"offset\"".to_string()
    };
    Ok(format!(
        "SELECT partition, \"offset\", time, key, value, headers\nFROM broker_read({arguments})\n{tail};"
    ))
}

/// The publish form's statement in a block of its own, to add others to: the
/// message is sent when the block commits.
pub fn broker_transaction_sql(form: &BrokerPublishForm) -> Result<String, String> {
    Ok(format!(
        "BEGIN;\n-- The statements the message belongs with go here.\n{};\nCOMMIT;",
        broker_publish_sql(form)?
    ))
}

/// `BROKER POP`: takes messages off a queue and acknowledges them.
pub fn broker_pop_sql(queue: &str, limit: &str) -> Result<String, String> {
    let mut sql = format!("BROKER POP {}", broker_name("A queue", queue)?);
    if let Some(n) = broker_int("A limit", limit)? {
        sql.push_str(&format!(" LIMIT {n}"));
    }
    Ok(sql)
}

pub fn broker_partitions_sql(topic: &str) -> String {
    format!("BROKER SHOW PARTITIONS {}", broker_quote(topic))
}

/// `what` is TOPIC, QUEUE or EXCHANGE.
pub fn broker_drop_sql(what: &str, name: &str) -> String {
    format!("BROKER DROP {what} {}", broker_quote(name))
}

pub fn broker_drop_subscription_sql(topic: &str, name: &str) -> String {
    format!("BROKER DROP SUBSCRIPTION {} ON {}", broker_quote(name), broker_quote(topic))
}

pub fn broker_unbind_sql(b: &BrokerBinding) -> String {
    let mut sql = format!("BROKER UNBIND {} FROM {}", broker_quote(&b.exchange), broker_quote(&b.topic));
    if !b.key.is_empty() {
        sql.push_str(&format!(" KEY {}", broker_quote(&b.key)));
    }
    sql
}

fn broker_flag(grid: &Grid, row: usize, column: &str) -> bool {
    matches!(grid.value(row, column), Some("t" | "true" | "1" | "TRUE" | "True"))
}

pub fn parse_broker_topics(grid: &Grid) -> Vec<BrokerTopic> {
    (0..grid.rows.len())
        .map(|i| BrokerTopic {
            name: grid.value(i, "name").unwrap_or("").to_string(),
            partitions: grid.number(i, "partitions").unwrap_or(0),
            durability: grid.value(i, "durability").unwrap_or("").to_string(),
            queue: broker_flag(grid, i, "queue"),
            messages: grid.number(i, "messages").unwrap_or(0),
            bytes: grid.number(i, "bytes").unwrap_or(0),
            retention_ms: grid.number(i, "retention_ms").unwrap_or(0),
        })
        .collect()
}

pub fn parse_broker_queues(grid: &Grid) -> Vec<BrokerQueue> {
    (0..grid.rows.len())
        .map(|i| BrokerQueue {
            name: grid.value(i, "name").unwrap_or("").to_string(),
            messages: grid.number(i, "messages").unwrap_or(0),
            ready: grid.number(i, "ready").unwrap_or(0),
            unacked: grid.number(i, "unacked").unwrap_or(0),
            consumers: grid.number(i, "consumers").unwrap_or(0),
        })
        .collect()
}

pub fn parse_broker_subscriptions(grid: &Grid) -> Vec<BrokerSubscription> {
    (0..grid.rows.len())
        .map(|i| {
            let n = |c: &str| grid.number(i, c).unwrap_or(0);
            BrokerSubscription {
                topic: grid.value(i, "topic").unwrap_or("").to_string(),
                name: grid.value(i, "name").unwrap_or("").to_string(),
                mode: grid.value(i, "mode").unwrap_or("").to_string(),
                members: n("members"),
                backlog: n("backlog"),
                inflight: n("inflight"),
                delivered: n("delivered"),
                acked: n("acked"),
                dead: n("dead"),
            }
        })
        .collect()
}

pub fn parse_broker_exchanges(grid: &Grid) -> Vec<BrokerExchange> {
    (0..grid.rows.len())
        .map(|i| BrokerExchange {
            name: grid.value(i, "name").unwrap_or("").to_string(),
            kind: grid.value(i, "type").unwrap_or("").to_string(),
            durable: broker_flag(grid, i, "durable"),
            bindings: grid.number(i, "bindings").unwrap_or(0),
        })
        .collect()
}

pub fn parse_broker_bindings(grid: &Grid) -> Vec<BrokerBinding> {
    (0..grid.rows.len())
        .map(|i| BrokerBinding {
            exchange: grid.value(i, "exchange").unwrap_or("").to_string(),
            topic: grid.value(i, "topic").unwrap_or("").to_string(),
            key: grid.value(i, "key").unwrap_or("").to_string(),
        })
        .collect()
}

/// A retention in milliseconds as the page shows it.
pub fn broker_retention(ms: u64) -> String {
    match ms {
        0 => "—".to_string(),
        ms if ms % 86_400_000 == 0 => format!("{}d", ms / 86_400_000),
        ms if ms % 3_600_000 == 0 => format!("{}h", ms / 3_600_000),
        ms if ms % 60_000 == 0 => format!("{}m", ms / 60_000),
        ms if ms % 1000 == 0 => format!("{}s", ms / 1000),
        ms => format!("{ms}ms"),
    }
}

#[cfg(test)]
mod broker_tests {
    use super::*;

    #[test]
    fn broker_statements_quote_what_was_typed() {
        let mut form = BrokerForm { name: "orders".into(), partitions: "4".into(), durability: "sync".into(), retention: "7d".into(), ..BrokerForm::default() };
        assert_eq!(
            broker_create_sql(&form).unwrap(),
            "BROKER CREATE TOPIC 'orders' PARTITIONS 4 DURABILITY 'sync' RETENTION '7d'"
        );
        form.partitions = "four".into();
        assert!(broker_create_sql(&form).is_err());
        let q = BrokerForm { kind: BrokerCreateKind::Queue, name: "jo'bs".into(), max_deliveries: "5".into(), dead_letter: "dead".into(), ..BrokerForm::default() };
        assert_eq!(broker_create_sql(&q).unwrap(), "BROKER CREATE QUEUE 'jo''bs' MAX DELIVERIES 5 DEAD LETTER 'dead'");
        let s = BrokerForm { kind: BrokerCreateKind::Subscription, name: "s".into(), target: "orders".into(), from: "earliest".into(), ..BrokerForm::default() };
        assert_eq!(broker_create_sql(&s).unwrap(), "BROKER CREATE SUBSCRIPTION 's' ON 'orders' MODE 'shared' FROM EARLIEST");
        let b = BrokerForm { kind: BrokerCreateKind::Binding, name: "ev".into(), target: "orders".into(), key: "order.*".into(), ..BrokerForm::default() };
        assert_eq!(broker_create_sql(&b).unwrap(), "BROKER BIND 'ev' TO 'orders' KEY 'order.*'");
        let p = BrokerPublishForm { target: "orders".into(), value: "it's".into(), key: "c7".into(), ..Default::default() };
        assert_eq!(broker_publish_sql(&p).unwrap(), "BROKER PUBLISH 'orders' 'it''s' KEY 'c7'");
        let x = BrokerPublishForm { target: "ev".into(), via_exchange: true, routing_key: "order.new".into(), value: "v".into(), ..Default::default() };
        assert_eq!(broker_publish_sql(&x).unwrap(), "BROKER SEND 'ev' 'order.new' 'v'");
        assert_eq!(
            broker_read_sql("orders", &BrokerReadForm { partition: "0".into(), from: "100".into(), limit: "10".into() }).unwrap(),
            "BROKER READ 'orders' PARTITION 0 FROM 100 LIMIT 10"
        );
        assert_eq!(broker_pop_sql("jobs", "5").unwrap(), "BROKER POP 'jobs' LIMIT 5");
        assert_eq!(
            broker_unbind_sql(&BrokerBinding { exchange: "ev".into(), topic: "orders".into(), key: "k".into() }),
            "BROKER UNBIND 'ev' FROM 'orders' KEY 'k'"
        );
        assert_eq!(broker_retention(7 * 86_400_000), "7d");
    }
}

// Broker permissions (GRANT/REVOKE … ON TOPIC|QUEUE|EXCHANGE, ALTER … OWNER TO)

pub const BROKER_GRANTS_SQL: &str = "BROKER SHOW GRANTS";

/// A grantee: PUBLIC as the keyword, a role quoted.
fn broker_grantee(role: &str) -> Result<String, String> {
    let r = role.trim();
    if r.is_empty() {
        return Err("A role (or PUBLIC) is needed".to_string());
    }
    Ok(if r.eq_ignore_ascii_case("public") { "PUBLIC".to_string() } else { quote_ident(r) })
}

/// `ON TOPIC "x"`, or `ON ALL TOPICS` for an empty name.
fn broker_on(kind: crate::model::BrokerObjectKind, object: &str) -> String {
    let o = object.trim();
    if o.is_empty() {
        format!("ON ALL {}S", kind.label())
    } else {
        format!("ON {} {}", kind.label(), quote_ident(o))
    }
}

/// `GRANT …` (or `REVOKE … FROM`) for the permissions form.
pub fn broker_grant_sql(form: &crate::model::BrokerPermForm, revoke: bool) -> Result<String, String> {
    let [a, b] = form.kind.privileges();
    let privileges = match (form.first, form.second) {
        (true, true) => "ALL".to_string(),
        (true, false) => a.to_string(),
        (false, true) => b.to_string(),
        (false, false) => return Err(format!("Pick {a}, {b} or both")),
    };
    let on = broker_on(form.kind, &form.object);
    let who = broker_grantee(&form.grantee)?;
    Ok(if revoke {
        format!("REVOKE {privileges} {on} FROM {who}")
    } else {
        format!("GRANT {privileges} {on} TO {who}")
    })
}

/// One listed grant taken back.
pub fn broker_revoke_row_sql(g: &crate::model::BrokerGrant) -> String {
    let kind = g.object_type.to_ascii_uppercase();
    let who = if g.grantee.eq_ignore_ascii_case("public") { "PUBLIC".to_string() } else { quote_ident(&g.grantee) };
    format!("REVOKE {} ON {kind} {} FROM {who}", g.privilege.to_ascii_uppercase(), quote_ident(&g.object))
}

pub fn broker_owner_sql(form: &crate::model::BrokerPermForm) -> Result<String, String> {
    let o = form.object.trim();
    if o.is_empty() {
        return Err("An object is needed to change its owner".to_string());
    }
    let r = form.owner.trim();
    if r.is_empty() || r.eq_ignore_ascii_case("public") {
        return Err("A role is needed as the new owner".to_string());
    }
    Ok(format!("ALTER {} {} OWNER TO {}", form.kind.label(), quote_ident(o), quote_ident(r)))
}

pub fn parse_broker_grants(grid: &Grid) -> Vec<crate::model::BrokerGrant> {
    (0..grid.rows.len())
        .map(|i| {
            let t = |c: &str| grid.value(i, c).unwrap_or("").to_string();
            crate::model::BrokerGrant {
                object_type: t("object_type"),
                object: t("object"),
                owner: t("owner"),
                grantee: t("grantee"),
                privilege: t("privilege"),
                grantor: t("grantor"),
                grantable: broker_flag(grid, i, "grantable"),
            }
        })
        .collect()
}

#[cfg(test)]
mod broker_acl_tests {
    use super::*;
    use crate::model::{BrokerGrant, BrokerObjectKind, BrokerPermForm};

    #[test]
    fn broker_permission_statements() {
        let mut f = BrokerPermForm { object: "orders".into(), grantee: "app".into(), first: true, second: true, ..Default::default() };
        assert_eq!(broker_grant_sql(&f, false).unwrap(), "GRANT ALL ON TOPIC \"orders\" TO \"app\"");
        f.second = false;
        assert_eq!(broker_grant_sql(&f, true).unwrap(), "REVOKE PRODUCE ON TOPIC \"orders\" FROM \"app\"");
        f.first = false;
        assert!(broker_grant_sql(&f, false).is_err());
        let x = BrokerPermForm { kind: BrokerObjectKind::Exchange, grantee: "public".into(), second: true, ..Default::default() };
        assert_eq!(broker_grant_sql(&x, false).unwrap(), "GRANT BIND ON ALL EXCHANGES TO PUBLIC");
        let o = BrokerPermForm { kind: BrokerObjectKind::Queue, object: "jobs".into(), owner: "billing".into(), ..Default::default() };
        assert_eq!(broker_owner_sql(&o).unwrap(), "ALTER QUEUE \"jobs\" OWNER TO \"billing\"");
        let g = BrokerGrant { object_type: "topic".into(), object: "a.b".into(), grantee: "PUBLIC".into(), privilege: "CONSUME".into(), ..Default::default() };
        assert_eq!(broker_revoke_row_sql(&g), "REVOKE CONSUME ON TOPIC \"a.b\" FROM PUBLIC");
    }
}
