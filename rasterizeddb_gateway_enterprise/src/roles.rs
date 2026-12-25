//! A customer database's roles and their table privileges, for a hosted
//! portal ("users with specific privileges and access only to a specific set
//! of tables"):
//!
//! | method | path | does |
//! |---|---|---|
//! | GET | `/v1/shards/{id}/tenants/{name}/roles` | the database's roles, what each is granted, its tables and views, and the table privileges there are |
//! | PUT | `/v1/shards/{id}/tenants/{name}/roles/{role}` | makes the role (or changes it) and sets its table privileges to exactly the ones given; hosts it and opens its route here |
//! | DELETE | `/v1/shards/{id}/tenants/{name}/roles/{role}` | closes its route, unhosts it, revokes what it was granted and drops it |
//!
//! **What a managed role is.** A role of that one database (roles are per
//! database in the engine: it does not exist in any other), never a
//! superuser, never `CREATEROLE`, `CREATEDB` or `BYPASSRLS`, and neither the
//! database's owner nor the shards' operator role: those names are refused,
//! and so is a role that already is a superuser or may create roles (made
//! some other way; this API does not take it over). Every statement that
//! makes or changes one says `NOSUPERUSER NOCREATEROLE NOCREATEDB
//! NOBYPASSRLS`.
//!
//! **The privileges** are the engine's table privileges, [`TABLE_PRIVILEGES`]:
//! `SELECT`, `INSERT`, `UPDATE`, `DELETE`, `TRUNCATE`, `REFERENCES`,
//! `TRIGGER`, `MAINTAIN` (`ALL` is every one). A PUT's `grants` is the whole
//! set: what the role holds and the body does not list is revoked, what it
//! lists and the role lacks is granted, in one transaction. The role's
//! memberships in other roles are revoked too (it would hold their
//! privileges besides its own), except, with `"owner_member": true` (or
//! unsaid, for a role that is one already), its membership in the
//! database's owner: granted `WITH INHERIT TRUE, SET FALSE`, it may alter,
//! index and drop the owner's tables as the owner may, and cannot `SET
//! ROLE` to the owner, so it takes neither its `CREATEROLE` nor its
//! password.
//!
//! **`"table": "*"`** is every table and view the database has at the call,
//! and, through the engine's default privileges (`ALTER DEFAULT PRIVILEGES
//! FOR ROLE <owner> GRANT … ON TABLES`), every table and view **the
//! database's owner** makes afterwards. A table another role makes later is
//! not covered. A GET shows it back as a `"*"` entry beside the tables.
//!
//! **What this does not do** (the engine's limits, or left alone on
//! purpose):
//! - Any role may `CREATE TABLE` in its database (the engine enforces no
//!   `CREATE` privilege on a schema), and owns what it makes: a role's
//!   `owns` lists them. A DELETE gives them to the database's owner.
//! - What `PUBLIC` is granted every role holds (`public_grants`).
//! - Column grants, and grants on sequences, functions, topics, queues and
//!   exchanges are neither listed nor changed here. A DELETE revokes them
//!   all (`DROP OWNED BY`).
//! - A tenant whose `roles` feature is off refuses the role statements
//!   (`0A000`), the operator's too.
//! - A customer-controlled tenant admits no operator session: 403.
//!
//! **Logins and open sessions.** A gateway keeps a role's SCRAM keys for
//! `auth_cache_secs` (60): a PUT or DELETE drops this gateway's copy, so a
//! new password, `"login": false` or the role's removal holds for the next
//! login here at once, and on a gateway the call has not reached, within
//! that time. That is one more reason to repeat the call on every gateway.
//! A DELETE removes the role's own route, which ends its sessions once
//! idle; a role that logs in through its database's `*` route has no route
//! of its own, and its connections already open are not closed: they stay
//! until the client leaves, holding nothing the role was granted.
//! `valid_until` and `connection_limit` are the shard's to check, each time
//! a session is opened on it: a gateway that keeps idle shard sessions
//! (`session_pool`, off by default) hands a role one of its own back
//! without asking, so an expiry reaches such a gateway's logins once those
//! have idled out (`session_pool_idle_secs`, 30).
//!
//! **Passwords** go to the shard inside `CREATE ROLE … PASSWORD '…'` /
//! `ALTER ROLE … PASSWORD '…'`, as the password endpoint's does, over the
//! gateway's mTLS link. `PASSWORD` is the statement's last clause: the
//! engine's statement redaction (`core::redact`) cuts a statement at that
//! word on every surface that keeps text (the server log, `SHOW QUERIES`,
//! the statement log). Nothing here logs a body or a statement, and no
//! error this returns quotes one; the API's audit log keeps method, path and
//! status, never a body.

use std::collections::{BTreeMap, BTreeSet};

use rasterizeddb_gateway::api::{ApiContext, Reply, Rows, sql_text};
use rasterizeddb_gateway::hooks::Pin;
use serde_json::{Value, json};

use crate::api::{EnterpriseApi, pin_json, plain_name, route_key, shard_of_pin};

/// The engine's table privileges (`core::rql::privileges::TABLE_PRIVILEGES`;
/// this crate does not depend on the engine, so the list is kept here and
/// the shard refuses a name it does not know), in its order, each with its
/// aclitem letter.
pub const TABLE_PRIVILEGES: &[&str] = &["SELECT", "INSERT", "UPDATE", "DELETE", "TRUNCATE", "REFERENCES", "TRIGGER", "MAINTAIN"];
const PRIVILEGE_LETTERS: &[u8] = b"rawdDxtm";

/// The most `grants` entries one PUT takes.
pub const MAX_GRANTS: usize = 200;

/// A set of [`TABLE_PRIVILEGES`], bit `i` for the `i`th.
pub type Privs = u8;
const ALL: Privs = 0xff;

fn privilege_bit(name: &str) -> Option<Privs> {
    TABLE_PRIVILEGES.iter().position(|p| p.eq_ignore_ascii_case(name)).map(|i| 1 << i)
}

fn privilege_names(set: Privs) -> Vec<&'static str> {
    TABLE_PRIVILEGES.iter().enumerate().filter(|(i, _)| set & (1 << i) != 0).map(|(_, p)| *p).collect()
}

/// A name as a quoted identifier: taken as written, never folded, never a
/// keyword.
fn quoted(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// Whether a table's name can be written into a `GRANT` here: letters,
/// digits, `_`, `$` and `.`. A dot is part of the name when quoted
/// (`"denevcloud.cms.articles"`, as an app's own naming makes them): the
/// engine grants, enforces and revokes it on that table alone, never on
/// `articles` or `cms.articles`. Any other (a comma, a quote, a space) the
/// engine's privilege parser does not take even quoted (`relation "x, y"
/// does not exist`), so such a table is left out of what this API grants.
fn grantable_name(name: &str) -> bool {
    !name.is_empty() && name.len() <= 128 && name.chars().all(|c| c.is_alphanumeric() || c == '_' || c == '$' || c == '.')
}

/// Role names no managed role may have: the pseudo-roles and the words a
/// role statement reads as options or lists.
const RESERVED_ROLES: &[&str] = &[
    "public", "none", "all", "user", "role", "group", "current_user", "current_role", "session_user", "superuser", "nosuperuser",
    "createrole", "nocreaterole", "createdb", "nocreatedb", "createuser", "bypassrls", "login", "nologin", "password", "admin",
    "replication", "inherit", "with", "in", "valid", "connection", "sysid", "encrypted", "unencrypted", "null",
];

/// Why `role` cannot be a managed role of a database owned by `owner` on
/// shards run by `operator`: the status and the reason. `None` when it can.
pub fn role_name_refusal(role: &str, owner: &str, operator: &str) -> Option<(u16, String)> {
    if !plain_name(role) {
        return Some((400, "a role name is letters, digits and _, starting with a letter, at most 63 bytes".to_string()));
    }
    let lower = role.to_ascii_lowercase();
    if RESERVED_ROLES.contains(&lower.as_str()) || lower.starts_with("pg_") || lower.starts_with("rdb_") {
        return Some((400, format!("{role:?} is a reserved role name (and so is every pg_… and rdb_… name)")));
    }
    // Without case: two roles one shift key apart would be told apart by
    // quoting alone.
    if role.eq_ignore_ascii_case(operator) {
        return Some((403, "that is the shards' operator role".to_string()));
    }
    if role.eq_ignore_ascii_case(owner) {
        return Some((403, "that is the database's owner: its password is set with POST …/password, and it is removed with its tenant".to_string()));
    }
    None
}

/// A password this API sets: 12 bytes at least (as a tenant owner's), 1024
/// at most, no control character (it is written into a statement).
fn password_refusal(password: &str) -> Option<&'static str> {
    if password.len() < 12 {
        return Some("the password must be at least 12 characters");
    }
    if password.len() > 1024 {
        return Some("the password is at most 1024 bytes");
    }
    if password.chars().any(char::is_control) {
        return Some("the password must not hold control characters");
    }
    None
}

/// Whether `s` is an RFC 3339 timestamp: `2027-01-31T23:59:59Z`, with an
/// optional fraction and `Z` or a `±hh:mm` offset. Nothing else reaches the
/// statement.
fn rfc3339(s: &str) -> bool {
    let b = s.as_bytes();
    if !s.is_ascii() || b.len() < 20 || b.len() > 35 {
        return false;
    }
    let two = |i: usize| -> Option<u32> { s.get(i..i + 2).filter(|t| t.bytes().all(|c| c.is_ascii_digit())).and_then(|t| t.parse().ok()) };
    if !b[..4].iter().all(u8::is_ascii_digit) || b[4] != b'-' || b[7] != b'-' || b[10] != b'T' || b[13] != b':' || b[16] != b':' {
        return false;
    }
    let (Some(month), Some(day), Some(hour), Some(minute), Some(second)) = (two(5), two(8), two(11), two(14), two(17)) else {
        return false;
    };
    if !(1..=12).contains(&month) || !(1..=31).contains(&day) || hour > 23 || minute > 59 || second > 59 {
        return false;
    }
    let mut rest = &s[19..];
    if let Some(fraction) = rest.strip_prefix('.') {
        let digits = fraction.bytes().take_while(u8::is_ascii_digit).count();
        if digits == 0 || digits > 9 {
            return false;
        }
        rest = &fraction[digits..];
    }
    if rest == "Z" {
        return true;
    }
    let rb = rest.as_bytes();
    rb.len() == 6
        && (rb[0] == b'+' || rb[0] == b'-')
        && rb[3] == b':'
        && rest.get(1..3).and_then(|t| t.parse::<u32>().ok()).is_some_and(|h| h <= 23)
        && rest.get(4..6).and_then(|t| t.parse::<u32>().ok()).is_some_and(|m| m <= 59)
        && rb[1..3].iter().chain(&rb[4..6]).all(u8::is_ascii_digit)
}

/// `pg_roles.rolvaliduntil` (`2027-01-02 03:04:05+00`) as RFC 3339
/// (`2027-01-02T03:04:05Z`); anything in another shape as it is.
fn rfc3339_of(pg: &str) -> String {
    match (pg.strip_suffix("+00"), pg.as_bytes().get(10)) {
        (Some(head), Some(&b' ')) => format!("{}T{}Z", &head[..10], &head[11..]),
        _ => pg.to_string(),
    }
}

/// A PUT's body, checked: nothing in it has met the database yet.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct RoleRequest {
    pub password: Option<String>,
    /// `None`: `LOGIN` for a new role, as it is for one that exists.
    pub login: Option<bool>,
    /// The tables named, each with the privileges asked on it.
    pub tables: BTreeMap<String, Privs>,
    /// The `"*"` entry's privileges, when there is one.
    pub star: Option<Privs>,
    /// `None`: not in the body (left as it is); `Some(None)`: no limit.
    pub connection_limit: Option<Option<u64>>,
    /// `None`: not in the body; `Some(None)`: never expires.
    pub valid_until: Option<Option<String>>,
    /// `"owner_member"`: the role is made a member of the database's owner
    /// (`GRANT owner TO role WITH INHERIT TRUE, SET FALSE`), so it acts as
    /// the owner of the owner's tables (ALTER, DROP, CREATE INDEX, GRANT)
    /// but cannot `SET ROLE` to it, and so takes none of the owner's role
    /// attributes or its password. `None`: not in the body: a role that is
    /// a member keeps it, one that is not stays out.
    pub owner_member: Option<bool>,
}

const BODY: &str = "the body is {\"password\"?, \"login\"?: bool, \"grants\": [{\"table\": \"t\" | \"*\", \"privileges\": [\"SELECT\", …]}], \"connection_limit\"?: N | null, \"valid_until\"?: RFC 3339 | null, \"owner_member\"?: bool}";

/// Reads a PUT's body. Every key is known and every value of its type, or
/// it is refused: a body that says `"superuser": true` is not half obeyed.
pub fn parse_request(body: &Value) -> Result<RoleRequest, String> {
    let Value::Object(m) = body else { return Err(BODY.to_string()) };
    if let Some(k) = m.keys().find(|k| !matches!(k.as_str(), "password" | "login" | "grants" | "connection_limit" | "valid_until" | "owner_member")) {
        return Err(format!("unknown key {k:?}: {BODY}"));
    }
    let mut req = RoleRequest::default();
    match m.get("password") {
        None => {}
        Some(Value::String(p)) => match password_refusal(p) {
            Some(why) => return Err(why.to_string()),
            None => req.password = Some(p.clone()),
        },
        Some(_) => return Err("password is a string".to_string()),
    }
    match m.get("login") {
        None => {}
        Some(Value::Bool(b)) => req.login = Some(*b),
        Some(_) => return Err("login is true or false".to_string()),
    }
    match m.get("owner_member") {
        None => {}
        Some(Value::Bool(b)) => req.owner_member = Some(*b),
        Some(_) => return Err("owner_member is true or false".to_string()),
    }
    match m.get("connection_limit") {
        None => {}
        Some(Value::Null) => req.connection_limit = Some(None),
        Some(v) => match v.as_u64() {
            Some(n) if n <= 100_000 => req.connection_limit = Some(Some(n)),
            _ => return Err("connection_limit is a whole number from 0 to 100000, or null for no limit".to_string()),
        },
    }
    match m.get("valid_until") {
        None => {}
        Some(Value::Null) => req.valid_until = Some(None),
        Some(Value::String(t)) if rfc3339(t) => req.valid_until = Some(Some(t.clone())),
        Some(_) => return Err("valid_until is an RFC 3339 timestamp such as \"2027-01-31T23:59:59Z\", or null for never".to_string()),
    }
    let Some(Value::Array(grants)) = m.get("grants") else {
        return Err(format!("grants is missing (an empty list grants nothing): {BODY}"));
    };
    if grants.len() > MAX_GRANTS {
        return Err(format!("{} grants: at most {MAX_GRANTS} in one call (\"*\" names every table)", grants.len()));
    }
    for g in grants {
        let entry = g.as_object().filter(|o| o.keys().all(|k| k == "table" || k == "privileges"));
        let (Some(table), Some(list)) = (
            entry.and_then(|o| o.get("table")).and_then(Value::as_str),
            entry.and_then(|o| o.get("privileges")).and_then(Value::as_array),
        ) else {
            return Err("a grant is {\"table\": \"t\" | \"*\", \"privileges\": [\"SELECT\", …]}".to_string());
        };
        let mut set: Privs = 0;
        for p in list {
            let Some(name) = p.as_str() else { return Err("a privilege is a string".to_string()) };
            set |= match privilege_bit(name) {
                Some(bit) => bit,
                None if name.eq_ignore_ascii_case("ALL") => ALL,
                None => return Err(format!("unknown privilege {name:?}: {} or ALL", TABLE_PRIVILEGES.join(", "))),
            };
        }
        if table == "*" {
            req.star = Some(req.star.unwrap_or(0) | set);
        } else if table.is_empty() || table.len() > 128 {
            return Err("a grant's table is a table's name, or \"*\"".to_string());
        } else {
            *req.tables.entry(table.to_string()).or_insert(0) |= set;
        }
    }
    Ok(req)
}

/// One row of `pg_roles`.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct RoleRow {
    pub name: String,
    pub oid: String,
    pub superuser: bool,
    /// `rolcreaterole`: true for a superuser too.
    pub create_role: bool,
    pub login: bool,
    pub connection_limit: Option<u64>,
    pub valid_until: Option<String>,
}

/// What a tenant's database says of its roles and tables, read in one go.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Catalogue {
    pub roles: Vec<RoleRow>,
    /// Tables and views, the engine's own left out: (name, a view, its
    /// owner's oid).
    pub relations: Vec<(String, bool, String)>,
    /// (grantee, relation) → what it was granted. An owner's own privileges
    /// on its relation are not grants and are not here; `PUBLIC` is a
    /// grantee.
    pub grants: BTreeMap<(String, String), Privs>,
    /// (the role's oid, its member's oid).
    pub memberships: Vec<(String, String)>,
    /// Default privileges on tables: (the role whose future tables, by oid;
    /// the grantee; the privileges).
    pub defaults: Vec<(String, String, Privs)>,
}

/// The statements a [`Catalogue`] is read with, each on a session of its
/// own in the tenant's database, in [`Catalogue::read`]'s order. They call
/// nothing, and name the catalogue by its schema.
pub const CATALOGUE_QUERIES: [&str; 5] = [
    "SELECT rolname, oid, rolsuper, rolcreaterole, rolcanlogin, rolconnlimit, rolvaliduntil FROM pg_catalog.pg_roles",
    "SELECT relname, relkind, relowner FROM pg_catalog.pg_class WHERE relkind = 'r' OR relkind = 'p' OR relkind = 'v' OR relkind = 'm'",
    "SELECT grantee, grantor, table_name, privilege_type FROM information_schema.table_privileges",
    "SELECT roleid, member FROM pg_catalog.pg_auth_members",
    "SELECT defaclrole, defaclobjtype, defaclacl FROM pg_catalog.pg_default_acl",
];

/// A text array's elements (`{a,"b \"c\""}`), unquoted.
fn array_elements(text: &str) -> Vec<String> {
    let inner = text.trim().strip_prefix('{').and_then(|t| t.strip_suffix('}')).unwrap_or("");
    let mut out = Vec::new();
    let mut chars = inner.chars().peekable();
    while chars.peek().is_some() {
        let mut item = String::new();
        if chars.peek() == Some(&'"') {
            chars.next();
            while let Some(c) = chars.next() {
                match c {
                    '\\' => item.extend(chars.next()),
                    '"' => break,
                    c => item.push(c),
                }
            }
            // Up to the separator.
            for c in chars.by_ref() {
                if c == ',' {
                    break;
                }
            }
        } else {
            for c in chars.by_ref() {
                if c == ',' {
                    break;
                }
                item.push(c);
            }
        }
        out.push(item);
    }
    out
}

/// An aclitem (`alice=ra*/owner`, `"App1"=r/owner`, `=r/owner` for PUBLIC):
/// its grantee and table privileges.
fn aclitem(item: &str) -> Option<(String, Privs)> {
    let (grantee, rest) = match item.strip_prefix('"') {
        Some(q) => {
            // A quote inside is doubled.
            let mut name = String::new();
            let mut chars = q.char_indices().peekable();
            let mut end = None;
            while let Some((i, c)) = chars.next() {
                if c == '"' {
                    if chars.peek().is_some_and(|(_, n)| *n == '"') {
                        chars.next();
                        name.push('"');
                        continue;
                    }
                    end = Some(i + 1);
                    break;
                }
                name.push(c);
            }
            (name, q.get(end?..)?.strip_prefix('=')?)
        }
        None => {
            let (name, rest) = item.split_once('=')?;
            (if name.is_empty() { "PUBLIC".to_string() } else { name.to_string() }, rest)
        }
    };
    let letters = rest.split('/').next().unwrap_or("");
    let mut set: Privs = 0;
    for l in letters.bytes() {
        if let Some(i) = PRIVILEGE_LETTERS.iter().position(|p| *p == l) {
            set |= 1 << i;
        }
    }
    Some((grantee, set))
}

fn column(rows: &Rows, name: &str) -> Result<usize, String> {
    rows.0.iter().position(|c| c == name).ok_or_else(|| format!("the shard's catalogue has no column {name}"))
}

fn cell(row: &[Option<String>], i: usize) -> &str {
    row.get(i).and_then(|c| c.as_deref()).unwrap_or("")
}

fn truthy(text: &str) -> bool {
    matches!(text, "t" | "true" | "1")
}

impl Catalogue {
    /// From the results of [`CATALOGUE_QUERIES`], in that order. A result
    /// with no row has no column names either, and is read as empty.
    pub fn read(results: &[Rows; 5]) -> Result<Catalogue, String> {
        let mut cat = Catalogue::default();
        let [roles, relations, grants, memberships, defaults] = results;
        if roles.1.is_empty() {
            return Err("the database lists no roles".to_string());
        }
        let c = |n: &str| column(roles, n);
        let (name, oid, superuser, create_role, login, limit, until) =
            (c("rolname")?, c("oid")?, c("rolsuper")?, c("rolcreaterole")?, c("rolcanlogin")?, c("rolconnlimit")?, c("rolvaliduntil")?);
        for r in &roles.1 {
            cat.roles.push(RoleRow {
                name: cell(r, name).to_string(),
                oid: cell(r, oid).to_string(),
                superuser: truthy(cell(r, superuser)),
                create_role: truthy(cell(r, create_role)),
                login: truthy(cell(r, login)),
                connection_limit: cell(r, limit).parse::<u64>().ok(),
                valid_until: r.get(until).cloned().flatten().filter(|t| !t.is_empty()).map(|t| rfc3339_of(&t)),
            });
        }
        if !relations.1.is_empty() {
            let (name, kind, owner) = (column(relations, "relname")?, column(relations, "relkind")?, column(relations, "relowner")?);
            for r in &relations.1 {
                let n = cell(r, name);
                // The engine's own: its catalogues, and the role table.
                if n.starts_with("__") || n == "rdb_roles" {
                    continue;
                }
                cat.relations.push((n.to_string(), matches!(cell(r, kind), "v" | "m"), cell(r, owner).to_string()));
            }
            cat.relations.sort();
        }
        if !grants.1.is_empty() {
            let (grantee, grantor, table, privilege) =
                (column(grants, "grantee")?, column(grants, "grantor")?, column(grants, "table_name")?, column(grants, "privilege_type")?);
            for r in &grants.1 {
                // An owner's own privileges are listed as granted by itself.
                if cell(r, grantee) == cell(r, grantor) {
                    continue;
                }
                if let Some(bit) = privilege_bit(cell(r, privilege)) {
                    *cat.grants.entry((cell(r, grantee).to_string(), cell(r, table).to_string())).or_insert(0) |= bit;
                }
            }
        }
        if !memberships.1.is_empty() {
            let (role, member) = (column(memberships, "roleid")?, column(memberships, "member")?);
            cat.memberships = memberships.1.iter().map(|r| (cell(r, role).to_string(), cell(r, member).to_string())).collect();
        }
        if !defaults.1.is_empty() {
            let (role, kind, acl) = (column(defaults, "defaclrole")?, column(defaults, "defaclobjtype")?, column(defaults, "defaclacl")?);
            for r in defaults.1.iter().filter(|r| cell(r, kind) == "r") {
                for item in array_elements(cell(r, acl)) {
                    if let Some((grantee, set)) = aclitem(&item).filter(|(_, set)| *set != 0) {
                        cat.defaults.push((cell(r, role).to_string(), grantee, set));
                    }
                }
            }
        }
        Ok(cat)
    }

    pub fn role(&self, name: &str) -> Option<&RoleRow> {
        self.roles.iter().find(|r| r.name == name)
    }

    fn name_of(&self, oid: &str) -> Option<&str> {
        self.roles.iter().find(|r| r.oid == oid).map(|r| r.name.as_str())
    }

    /// The roles `role` is a member of.
    fn member_of(&self, role: &RoleRow) -> Vec<&str> {
        self.memberships.iter().filter(|(_, m)| *m == role.oid).filter_map(|(r, _)| self.name_of(r)).collect()
    }

    /// What `role` is granted, by table.
    fn grants_of(&self, role: &str) -> BTreeMap<&str, Privs> {
        self.grants.iter().filter(|((g, _), _)| g == role).map(|((_, t), p)| (t.as_str(), *p)).collect()
    }

    /// `role`'s default privileges: (whose future tables, the privileges).
    fn defaults_of(&self, role: &str) -> Vec<(&str, Privs)> {
        self.defaults.iter().filter(|(_, g, _)| g == role).filter_map(|(o, _, p)| self.name_of(o).map(|o| (o, *p))).collect()
    }

    /// One role as the API shows it.
    pub fn role_json(&self, r: &RoleRow, owner: &str, operator: &str) -> Value {
        let grant = |table: &str, set: Privs| json!({ "table": table, "privileges": privilege_names(set) });
        let mut grants: Vec<Value> = self.grants_of(&r.name).into_iter().map(|(t, p)| grant(t, p)).collect();
        let defaults = self.defaults_of(&r.name);
        if let Some((_, set)) = defaults.iter().find(|(o, _)| *o == owner) {
            grants.push(grant("*", *set));
        }
        let owns: Vec<&str> = self.relations.iter().filter(|(_, _, o)| *o == r.oid).map(|(n, _, _)| n.as_str()).collect();
        json!({
            "name": r.name,
            "login": r.login,
            "owner": r.name == owner,
            "operator": r.name == operator,
            "superuser": r.superuser,
            "create_role": r.create_role,
            "connection_limit": r.connection_limit,
            "valid_until": r.valid_until,
            "grants": grants,
            "member_of": self.member_of(r),
            "owns": owns,
            "default_privileges": defaults.iter().map(|(o, p)| json!({ "for_role": o, "privileges": privilege_names(*p) })).collect::<Vec<_>>(),
        })
    }

    /// The whole GET.
    pub fn json(&self, database: &str, owner: &str, operator: &str) -> Value {
        let names = |views: bool| -> Vec<&str> { self.relations.iter().filter(|(_, v, _)| *v == views).map(|(n, _, _)| n.as_str()).collect() };
        json!({
            "database": database,
            "owner": owner,
            "roles": self.roles.iter().map(|r| self.role_json(r, owner, operator)).collect::<Vec<_>>(),
            "tables": names(false),
            "views": names(true),
            "privileges": TABLE_PRIVILEGES,
            "public_grants": self.grants_of("PUBLIC").into_iter().map(|(t, p)| json!({ "table": t, "privileges": privilege_names(p) })).collect::<Vec<_>>(),
        })
    }
}

/// The statement that makes `role` (`exists` false) or changes it, for
/// `req`. `PASSWORD` is its last clause: the engine's redaction cuts a
/// statement's text there.
pub fn role_statement(role: &str, exists: bool, req: &RoleRequest) -> String {
    let mut sql = format!("{} ROLE {} ", if exists { "ALTER" } else { "CREATE" }, quoted(role));
    match (req.login, exists) {
        (Some(true), _) | (None, false) => sql.push_str("LOGIN "),
        (Some(false), _) => sql.push_str("NOLOGIN "),
        (None, true) => {}
    }
    sql.push_str("NOSUPERUSER NOCREATEROLE NOCREATEDB NOBYPASSRLS");
    match req.connection_limit {
        Some(Some(n)) => sql.push_str(&format!(" CONNECTION LIMIT {n}")),
        Some(None) if exists => sql.push_str(" CONNECTION LIMIT -1"),
        _ => {}
    }
    match &req.valid_until {
        Some(Some(t)) => sql.push_str(&format!(" VALID UNTIL {}", sql_text(t))),
        Some(None) if exists => sql.push_str(" VALID UNTIL 'infinity'"),
        _ => {}
    }
    if let Some(p) = &req.password {
        sql.push_str(&format!(" PASSWORD {}", sql_text(p)));
    }
    sql
}

/// The statements that take `role` from what `cat` says it holds to exactly
/// what `req` asks, `owner` being the database's owner: its memberships
/// revoked, then per table (by name) what is not asked revoked and what is
/// missing granted, then the same for the default privileges (`"*"`). `Err`
/// is the refusal: 400 with a table the database does not have, 409 when
/// the role holds something through a role whose name cannot be written
/// here (anything but a plain name, which a customer's own role may have):
/// that is left for its owner to undo rather than half-written.
pub fn grant_statements(role: &str, owner: &str, cat: &Catalogue, req: &RoleRequest) -> Result<Vec<String>, (u16, String)> {
    let known: BTreeSet<&str> = cat.relations.iter().map(|(n, _, _)| n.as_str()).filter(|n| grantable_name(n)).collect();
    let unknown: Vec<&str> = req.tables.keys().map(String::as_str).filter(|t| !known.contains(t)).collect();
    if !unknown.is_empty() {
        let shown: Vec<&str> = unknown.iter().take(10).copied().collect();
        return Err((
            400,
            format!(
                "the database has no table or view {} (GET …/roles lists them; a name with other than letters, digits, _, $ and . cannot be granted here)",
                shown.join(", ")
            ),
        ));
    }
    let mut wanted: BTreeMap<&str, Privs> = BTreeMap::new();
    if let Some(set) = req.star {
        for t in &known {
            *wanted.entry(t).or_insert(0) |= set;
        }
    }
    for (t, set) in &req.tables {
        *wanted.entry(t.as_str()).or_insert(0) |= *set;
    }
    let held: BTreeMap<&str, Privs> = cat.grants_of(role).into_iter().filter(|(t, _)| known.contains(t)).collect();
    let list = |set: Privs| privilege_names(set).join(", ");
    let me = quoted(role);
    let mut out = Vec::new();
    let mut was_owner_member = false;
    if let Some(row) = cat.role(role) {
        for group in cat.member_of(row) {
            if !plain_name(group) {
                return Err((409, format!("role {role} is a member of role {group:?}, a name this API does not write: revoke it in the database first")));
            }
            was_owner_member |= group == owner;
            out.push(format!("REVOKE {} FROM {me}", quoted(group)));
        }
    }
    // Granted afresh, so its options are always these: the owner's tables
    // are the member's to change, but SET ROLE cannot reach the owner (its
    // CREATEROLE, its password).
    if req.owner_member.unwrap_or(was_owner_member) {
        out.push(format!("GRANT {} TO {me} WITH INHERIT TRUE, SET FALSE", quoted(owner)));
    }
    let tables: BTreeSet<&str> = wanted.keys().chain(held.keys()).copied().collect();
    for t in tables {
        let (want, have) = (wanted.get(t).copied().unwrap_or(0), held.get(t).copied().unwrap_or(0));
        if have & !want != 0 {
            out.push(format!("REVOKE {} ON {} FROM {me}", list(have & !want), quoted(t)));
        }
        if want & !have != 0 {
            out.push(format!("GRANT {} ON {} TO {me}", list(want & !have), quoted(t)));
        }
    }
    let want = req.star.unwrap_or(0);
    let mut have_from_owner: Privs = 0;
    for (maker, have) in cat.defaults_of(role) {
        if !plain_name(maker) {
            return Err((409, format!("role {role} holds default privileges on the tables of role {maker:?}, a name this API does not write: revoke them in the database first")));
        }
        let keep = if maker == owner { want } else { 0 };
        if maker == owner {
            have_from_owner |= have;
        }
        if have & !keep != 0 {
            out.push(format!("ALTER DEFAULT PRIVILEGES FOR ROLE {} REVOKE {} ON TABLES FROM {me}", quoted(maker), list(have & !keep)));
        }
    }
    if want & !have_from_owner != 0 {
        out.push(format!("ALTER DEFAULT PRIVILEGES FOR ROLE {} GRANT {} ON TABLES TO {me}", quoted(owner), list(want & !have_from_owner)));
    }
    Ok(out)
}

/// The statements that remove `role` from its database: what it owns given
/// to the database's `owner`, everything it was granted revoked, the role
/// dropped.
pub fn drop_statements(role: &str, owner: &str) -> Vec<String> {
    let me = quoted(role);
    vec![format!("REASSIGN OWNED BY {me} TO {}", quoted(owner)), format!("DROP OWNED BY {me}"), format!("DROP ROLE IF EXISTS {me}")]
}

/// `statements` as one transaction.
fn in_transaction(statements: Vec<String>) -> Vec<String> {
    let mut out = vec!["BEGIN".to_string()];
    out.extend(statements);
    out.push("COMMIT".to_string());
    out
}

/// The status a shard's refusal of a role statement is answered with.
fn refusal_status(error: &str) -> u16 {
    if error.contains("customer-controlled") { 403 } else { 409 }
}

impl EnterpriseApi {
    /// The tenant `database` on `shard` for the role paths: its owner. `Err`
    /// with the reply when there is none, or it is customer-controlled (the
    /// operator has no session in it, and its roles are its own to manage).
    async fn role_tenant(&self, ctx: &ApiContext, shard: u32, database: &str) -> Result<String, Reply> {
        if !plain_name(database) {
            return Err((400, json!({ "error": "a tenant name is letters, digits and _, starting with a letter, at most 63 bytes" })));
        }
        if database == self.operator_database {
            return Err((400, json!({ "error": "that is the shards' operator database" })));
        }
        let tenant = match self.show_tenant(ctx, shard, database).await {
            Ok(Some(t)) => t,
            Ok(None) => return Err((404, json!({ "error": format!("shard {shard} has no tenant {database}") }))),
            Err(e) => return Err((502, json!({ "error": e }))),
        };
        if tenant.get("mode").and_then(Value::as_str) == Some("customer") {
            return Err((403, json!({ "error": "a customer-controlled tenant's roles are its own to manage" })));
        }
        match tenant.get("owner").and_then(Value::as_str).filter(|o| plain_name(o)) {
            Some(o) => Ok(o.to_string()),
            None => Err((502, json!({ "error": "the tenant record names no owner" }))),
        }
    }

    /// The tenant database's roles, tables and grants, as the operator in it.
    async fn role_catalogue(&self, ctx: &ApiContext, shard: u32, database: &str) -> Result<Catalogue, String> {
        let queries: Vec<_> = CATALOGUE_QUERIES
            .iter()
            .map(|q| async move { rasterizeddb_gateway::api::shard_query(&ctx.shared, shard, database, &self.shard_role, &[q.to_string()]).await })
            .collect();
        let mut results = rasterizeddb_gateway::api::join_all(queries).await.into_iter();
        let mut next = || results.next().unwrap_or_else(|| Err("a catalogue query was not run".to_string()));
        Catalogue::read(&[next()?, next()?, next()?, next()?, next()?])
    }

    /// `GET /v1/shards/{id}/tenants/{name}/roles`.
    pub(crate) async fn list_roles(&self, ctx: &ApiContext, shard: u32, database: &str) -> Reply {
        let owner = match self.role_tenant(ctx, shard, database).await {
            Ok(o) => o,
            Err(r) => return r,
        };
        match self.role_catalogue(ctx, shard, database).await {
            Ok(cat) => (200, cat.json(database, &owner, &self.shard_role)),
            Err(e) => (if e.contains("customer-controlled") { 403 } else { 502 }, json!({ "error": e })),
        }
    }

    /// The role's route on this gateway, opened unless it has one: the pin
    /// the owner's own route has (so a paused database stays paused), or
    /// nothing new when the database's `*` route already sends it here.
    async fn open_role_route(&self, ctx: &ApiContext, shard: u32, database: &str, role: &str, owner: &str) -> Value {
        if self.routes.from_file() {
            return json!({ "state": "unchanged", "reason": "routes come from the --user-routes file; edit it there" });
        }
        if ctx.shared.cfg.user_routing == rasterizeddb_gateway::config::UserRoutingMode::Off {
            return json!({ "state": "unchanged", "reason": "user_routing is off in this gateway's configuration: every login goes to the home shard" });
        }
        let entries = self.routes.entries();
        let of = |r: &str| entries.iter().find(|((d, x), _)| d == database && x == r).map(|(_, p)| p.clone());
        let here = |p: &Option<Pin>| p.as_ref().is_some_and(|p| shard_of_pin(p) == Some(shard));
        let (own, owners, star) = (of(role), of(owner), of("*"));
        let shown = |pin: &Pin, via: &str| {
            let mut v = pin_json(pin);
            if let Value::Object(m) = &mut v {
                m.insert("via".into(), via.into());
            }
            v
        };
        if here(&own) {
            return shown(own.as_ref().unwrap(), "role");
        }
        if own.is_none() && !here(&owners) && here(&star) {
            return shown(star.as_ref().unwrap(), "*");
        }
        let pin = [owners, star].into_iter().find(|p| here(p)).flatten().unwrap_or(Pin::Shard(shard));
        match self.put_route(ctx, database, role, pin.clone()).await {
            Ok(()) => shown(&pin, "role"),
            Err(e) => json!({ "state": "unchanged", "error": e }),
        }
    }

    /// `PUT /v1/shards/{id}/tenants/{name}/roles/{role}`.
    pub(crate) async fn put_role(&self, ctx: &ApiContext, shard: u32, database: &str, role: &str, body: &Value) -> Reply {
        let req = match parse_request(body) {
            Ok(r) => r,
            Err(e) => return (400, json!({ "error": e })),
        };
        let owner = match self.role_tenant(ctx, shard, database).await {
            Ok(o) => o,
            Err(r) => return r,
        };
        if let Some((status, why)) = role_name_refusal(role, &owner, &self.shard_role) {
            return (status, json!({ "error": why }));
        }
        let cat = match self.role_catalogue(ctx, shard, database).await {
            Ok(c) => c,
            Err(e) => return (if e.contains("customer-controlled") { 403 } else { 502 }, json!({ "error": e })),
        };
        let existing = cat.role(role);
        if let Some(r) = existing
            && (r.superuser || r.create_role)
        {
            return (409, json!({ "error": format!("role {role} is a superuser or may create roles: it is not one this API manages") }));
        }
        // A name one shift key from a role that is there would be a second
        // role told apart by quoting alone.
        if existing.is_none()
            && let Some(other) = cat.roles.iter().find(|r| r.name.eq_ignore_ascii_case(role))
        {
            return (409, json!({ "error": format!("the database has a role {} already: role names differing only in case are refused", other.name) }));
        }
        if existing.is_none() && req.password.is_none() {
            return (400, json!({ "error": format!("role {role} does not exist yet: a new role needs a password of at least 12 characters") }));
        }
        let grants = match grant_statements(role, &owner, &cat, &req) {
            Ok(g) => g,
            Err((status, e)) => return (status, json!({ "error": e })),
        };
        let mut statements = vec![role_statement(role, existing.is_some(), &req)];
        statements.extend(grants);
        let done = rasterizeddb_gateway::api::shard_query(&ctx.shared, shard, database, &self.shard_role, &in_transaction(statements)).await;
        // This gateway keeps a role's SCRAM keys for `auth_cache_secs`: the
        // role's next login here reads them afresh (a new password, NOLOGIN),
        // whatever became of the statements.
        ctx.shared.auth.forget(database, role);
        if let Err(e) = done {
            return (refusal_status(&e), json!({ "error": e }));
        }
        // Hosted on the shard, then routed here: in that order, so no login
        // reaches a shard that would not admit it.
        let host = format!("SHARD HOST ROLE {} {}", sql_text(database), sql_text(role));
        if let Err(e) = self.tenant_statements(ctx, shard, &[host]).await {
            return (409, json!({ "error": format!("the role is made and granted, but the shard did not host it ({e}): repeat the call") }));
        }
        let route = self.open_role_route(ctx, shard, database, role, &owner).await;
        let cat = match self.role_catalogue(ctx, shard, database).await {
            Ok(c) => c,
            Err(e) => return (502, json!({ "error": format!("the role is set, but could not be read back: {e}") })),
        };
        let Some(row) = cat.role(role) else {
            return (502, json!({ "error": "the role is set, but the database does not list it" }));
        };
        let mut out = cat.role_json(row, &owner, &self.shard_role);
        if let Value::Object(m) = &mut out {
            m.insert("database".into(), database.into());
            m.insert("shard".into(), shard.into());
            m.insert("created".into(), existing.is_none().into());
            m.insert("hosted".into(), true.into());
            m.insert("route".into(), route);
        }
        (200, out)
    }

    /// `DELETE /v1/shards/{id}/tenants/{name}/roles/{role}`.
    pub(crate) async fn delete_role(&self, ctx: &ApiContext, shard: u32, database: &str, role: &str) -> Reply {
        let owner = match self.role_tenant(ctx, shard, database).await {
            Ok(o) => o,
            Err(r) => return r,
        };
        if let Some((status, why)) = role_name_refusal(role, &owner, &self.shard_role) {
            return (status, json!({ "error": why }));
        }
        let cat = match self.role_catalogue(ctx, shard, database).await {
            Ok(c) => c,
            Err(e) => return (if e.contains("customer-controlled") { 403 } else { 502 }, json!({ "error": e })),
        };
        let existing = cat.role(role);
        if let Some(r) = existing
            && (r.superuser || r.create_role)
        {
            return (409, json!({ "error": format!("role {role} is a superuser or may create roles: it is not one this API manages") }));
        }
        // Its next login here reads its keys afresh, and finds none.
        ctx.shared.auth.forget(database, role);
        // 1. Its route here: its sessions on this gateway end once idle.
        let routed = self.routes.entries().into_iter().any(|((d, r), p)| d == database && r == role && shard_of_pin(&p) == Some(shard));
        let mut route_removed = false;
        if routed && !self.routes.from_file() {
            let sql = format!("DELETE FROM user_routes WHERE route = {}", sql_text(&route_key(database, role)));
            if let Err(e) = ctx.store.run(&sql).await {
                return (500, json!({ "error": format!("the role's route was not removed, and nothing else was done: {e}") }));
            }
            self.routes.set(database, role, None);
            route_removed = true;
        }
        // 2. No longer hosted (a database hosted as `*` keeps that).
        let unhost = format!("SHARD UNHOST ROLE {} {}", sql_text(database), sql_text(role));
        if let Err(e) = self.tenant_statements(ctx, shard, &[unhost]).await {
            return (409, json!({ "error": format!("the role's route is removed, but the shard did not unhost it ({e}): repeat the call"), "route_removed": route_removed }));
        }
        // 3. Its privileges and the role itself. Already gone (another
        //    gateway's call dropped it): this one removed its own route.
        let owned: Vec<&str> = existing.map(|r| cat.relations.iter().filter(|(_, _, o)| *o == r.oid).map(|(n, _, _)| n.as_str()).collect()).unwrap_or_default();
        if existing.is_some() {
            let done = rasterizeddb_gateway::api::shard_query(&ctx.shared, shard, database, &self.shard_role, &in_transaction(drop_statements(role, &owner))).await;
            // A login between the first forget and the drop put them back.
            ctx.shared.auth.forget(database, role);
            if let Err(e) = done {
                return (refusal_status(&e), json!({ "error": e, "route_removed": route_removed }));
            }
        }
        (200, json!({
            "database": database, "shard": shard, "role": role, "removed": true,
            "existed": existing.is_some(), "route_removed": route_removed, "reassigned_to_owner": owned,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rows(names: &[&str], data: &[&[&str]]) -> Rows {
        (
            names.iter().map(|n| n.to_string()).collect(),
            data.iter().map(|r| r.iter().map(|c| if *c == "\0" { None } else { Some(c.to_string()) }).collect()).collect(),
        )
    }

    /// The catalogue is read with plain comparisons, no parenthesis.
    #[test]
    fn the_catalogue_queries_call_nothing() {
        for q in CATALOGUE_QUERIES {
            assert!(!q.contains('('), "{q}");
            assert!(q.contains(" FROM pg_catalog.") || q.contains(" FROM information_schema."), "{q}");
        }
    }

    /// A database owned by `acme_owner` (oid 2), with tables `notes`,
    /// `orders`, `Items`, `app.cms.articles` (one name, dots and all), a view
    /// `notes_v`, and a role `app` (oid 3) holding
    /// SELECT, INSERT on notes and SELECT on orders.
    fn catalogue() -> Catalogue {
        Catalogue::read(&[
            rows(
                &["rolname", "oid", "rolsuper", "rolcreaterole", "rolcanlogin", "rolconnlimit", "rolvaliduntil"],
                &[
                    &["rasterized", "10", "t", "t", "t", "-1", "\0"],
                    &["acme_owner", "2", "f", "t", "t", "-1", "\0"],
                    &["app", "3", "f", "f", "t", "5", "2027-01-02 03:04:05+00"],
                    &["readers", "4", "f", "f", "f", "-1", "\0"],
                ],
            ),
            rows(
                &["relname", "relkind", "relowner"],
                &[&["notes", "r", "2"], &["orders", "p", "2"], &["Items", "r", "2"], &["notes_v", "v", "2"], &["scratch", "r", "3"], &["__rdb_acl", "r", "10"], &["rdb_roles", "r", "10"], &["odd name", "r", "2"], &["app.cms.articles", "r", "2"]],
            ),
            rows(
                &["grantee", "grantor", "table_name", "privilege_type"],
                &[
                    &["acme_owner", "acme_owner", "notes", "SELECT"],
                    &["app", "app", "scratch", "SELECT"],
                    &["app", "rasterized", "notes", "SELECT"],
                    &["app", "rasterized", "notes", "INSERT"],
                    &["app", "acme_owner", "orders", "SELECT"],
                    &["PUBLIC", "acme_owner", "Items", "SELECT"],
                ],
            ),
            rows(&[], &[]),
            rows(&[], &[]),
        ])
        .unwrap()
    }

    fn request(body: Value) -> RoleRequest {
        parse_request(&body).unwrap()
    }

    #[test]
    fn roles_request_is_validated() {
        let r = request(json!({ "password": "a-long-password", "grants": [
            { "table": "notes", "privileges": ["select", "INSERT"] },
            { "table": "notes", "privileges": ["DELETE"] },
            { "table": "*", "privileges": ["SELECT"] },
        ], "connection_limit": 5, "valid_until": "2027-01-31T23:59:59Z", "login": false }));
        assert_eq!(r.password.as_deref(), Some("a-long-password"));
        assert_eq!(r.tables, [("notes".to_string(), 0b1011)].into_iter().collect(), "one table named twice: both");
        assert_eq!((r.star, r.connection_limit, r.login), (Some(1), Some(Some(5)), Some(false)));
        assert_eq!(r.valid_until, Some(Some("2027-01-31T23:59:59Z".to_string())));
        let r = request(json!({ "grants": [{ "table": "t", "privileges": ["ALL"] }], "connection_limit": null, "valid_until": null }));
        assert_eq!((r.tables["t"], r.connection_limit, r.valid_until, r.password, r.login, r.star), (0xff, Some(None), Some(None), None, None, None));
        assert_eq!(request(json!({ "grants": [] })), RoleRequest::default());
        assert_eq!(request(json!({ "grants": [], "owner_member": true })).owner_member, Some(true));
        assert!(parse_request(&json!({ "grants": [], "owner_member": "yes" })).is_err());

        for (bad, why) in [
            (json!({}), "grants is missing"),
            (json!([]), "the body is"),
            (json!({ "grants": {} }), "grants is missing"),
            (json!({ "grants": [], "superuser": true }), "unknown key \"superuser\""),
            (json!({ "grants": [], "create_role": true }), "unknown key"),
            (json!({ "grants": [], "password": "short" }), "at least 12"),
            (json!({ "grants": [], "password": 123456789012u64 }), "password is a string"),
            (json!({ "grants": [], "password": "twelve chars\nand a newline" }), "control characters"),
            (json!({ "grants": [], "password": "x".repeat(1025) }), "at most 1024"),
            (json!({ "grants": [], "login": "yes" }), "login is true or false"),
            (json!({ "grants": [], "connection_limit": -1 }), "connection_limit"),
            (json!({ "grants": [], "connection_limit": 1.5 }), "connection_limit"),
            (json!({ "grants": [], "connection_limit": "5" }), "connection_limit"),
            (json!({ "grants": [], "valid_until": "tomorrow" }), "RFC 3339"),
            (json!({ "grants": [], "valid_until": "2027-01-31 23:59:59" }), "RFC 3339"),
            (json!({ "grants": [], "valid_until": "2027-01-31T23:59:59Z' SUPERUSER --" }), "RFC 3339"),
            (json!({ "grants": [], "valid_until": 5 }), "RFC 3339"),
            (json!({ "grants": ["notes"] }), "a grant is"),
            (json!({ "grants": [{ "table": "notes" }] }), "a grant is"),
            (json!({ "grants": [{ "table": "notes", "privileges": ["SELECT"], "columns": ["a"] }] }), "a grant is"),
            (json!({ "grants": [{ "table": "", "privileges": [] }] }), "a table's name"),
            (json!({ "grants": [{ "table": "notes", "privileges": ["SELECT", "OWNER"] }] }), "unknown privilege \"OWNER\""),
            (json!({ "grants": [{ "table": "notes", "privileges": ["SELECT (id)"] }] }), "unknown privilege"),
            (json!({ "grants": [{ "table": "notes", "privileges": ["USAGE"] }] }), "unknown privilege"),
            (json!({ "grants": [{ "table": "notes", "privileges": [1] }] }), "a privilege is a string"),
        ] {
            let e = parse_request(&bad).expect_err(&bad.to_string());
            assert!(e.contains(why), "{bad}: {e}");
        }
        let many: Vec<Value> = (0..=MAX_GRANTS).map(|i| json!({ "table": format!("t{i}"), "privileges": ["SELECT"] })).collect();
        assert!(parse_request(&json!({ "grants": many[..MAX_GRANTS] })).is_ok());
        assert!(parse_request(&json!({ "grants": many })).unwrap_err().contains("at most 200"));
    }

    #[test]
    fn roles_timestamps_are_rfc3339_only() {
        for good in ["2027-01-31T23:59:59Z", "2027-01-31T23:59:59.5Z", "2027-01-31T23:59:59.123456+02:00", "2027-12-01T00:00:00-11:30"] {
            assert!(rfc3339(good), "{good}");
        }
        for bad in [
            "", "2027-01-31", "2027-01-31T23:59:59", "2027-13-01T00:00:00Z", "2027-00-10T00:00:00Z", "2027-01-32T00:00:00Z", "2027-01-31T24:00:00Z",
            "2027-01-31T23:60:00Z", "2027-01-31T23:59:60Z", "2027-01-31T23:59:59.Z", "2027-01-31T23:59:59+2:00", "2027-01-31T23:59:59+0200",
            "2027-01-31T23:59:59Zx", "infinity", "2027-01-31T23:59:59Z'; DROP ROLE x", "２０２７-01-31T23:59:59Z", "2027-01-31t23:59:59z",
            "2027-01-31T23:59:59+24:00", "2027-01-31T23:59:59+-1:00",
        ] {
            assert!(!rfc3339(bad), "{bad}");
        }
        assert_eq!(rfc3339_of("2027-01-02 03:04:05+00"), "2027-01-02T03:04:05Z");
        assert_eq!(rfc3339_of("2027-01-02 01:04:05.5+00"), "2027-01-02T01:04:05.5Z");
        assert_eq!(rfc3339_of("something else"), "something else");
    }

    #[test]
    fn roles_names_refused() {
        let refusal = |role: &str| role_name_refusal(role, "acme_owner", "rasterized").map(|(s, _)| s);
        assert_eq!(refusal("app"), None);
        assert_eq!(refusal("App_2"), None);
        assert_eq!(refusal("acme_owner"), Some(403), "the owner");
        assert_eq!(refusal("ACME_OWNER"), Some(403), "the owner, by another case");
        assert_eq!(refusal("rasterized"), Some(403), "the operator");
        assert_eq!(refusal("Rasterized"), Some(403));
        for bad in ["", "1app", "app-1", "app 1", "app\"", "a'b", "*", "app;x", "ä", &"a".repeat(64)] {
            assert_eq!(refusal(bad), Some(400), "{bad:?}");
        }
        for reserved in ["public", "PUBLIC", "superuser", "SuperUser", "createrole", "pg_read_all_data", "PG_monitor", "rdb_roles", "rdb_x", "none", "current_user", "password"] {
            assert_eq!(refusal(reserved), Some(400), "{reserved}");
        }
    }

    #[test]
    fn roles_create_statement() {
        let req = request(json!({ "password": "it's a long password", "grants": [], "connection_limit": 5, "valid_until": "2027-01-31T23:59:59Z" }));
        assert_eq!(
            role_statement("App", false, &req),
            "CREATE ROLE \"App\" LOGIN NOSUPERUSER NOCREATEROLE NOCREATEDB NOBYPASSRLS CONNECTION LIMIT 5 VALID UNTIL '2027-01-31T23:59:59Z' PASSWORD 'it''s a long password'"
        );
        let req = request(json!({ "password": "a-long-password", "grants": [], "login": false, "connection_limit": null, "valid_until": null }));
        assert_eq!(role_statement("app", false, &req), "CREATE ROLE \"app\" NOLOGIN NOSUPERUSER NOCREATEROLE NOCREATEDB NOBYPASSRLS PASSWORD 'a-long-password'");
        // A role that exists: only what the body names changes, and it stays
        // what a managed role is.
        assert_eq!(role_statement("app", true, &request(json!({ "grants": [] }))), "ALTER ROLE \"app\" NOSUPERUSER NOCREATEROLE NOCREATEDB NOBYPASSRLS");
        let req = request(json!({ "password": "a-new-password", "grants": [], "login": true, "connection_limit": null, "valid_until": null }));
        assert_eq!(
            role_statement("app", true, &req),
            "ALTER ROLE \"app\" LOGIN NOSUPERUSER NOCREATEROLE NOCREATEDB NOBYPASSRLS CONNECTION LIMIT -1 VALID UNTIL 'infinity' PASSWORD 'a-new-password'"
        );
        // Whatever the body, no statement gives an attribute, and the
        // password is the last clause (the engine's redaction cuts there).
        for exists in [false, true] {
            let sql = role_statement("app", exists, &req);
            let words: Vec<&str> = sql.split_whitespace().collect();
            for never in ["SUPERUSER", "CREATEROLE", "CREATEDB", "BYPASSRLS", "CREATEUSER", "REPLICATION", "ADMIN", "IN"] {
                assert!(!words.contains(&never), "{sql}");
            }
            assert!(sql.ends_with("PASSWORD 'a-new-password'"), "{sql}");
        }
    }

    #[test]
    fn roles_grants_of_a_new_role() {
        let cat = catalogue();
        let req = request(json!({ "password": "a-long-password", "grants": [
            { "table": "orders", "privileges": ["SELECT"] },
            { "table": "Items", "privileges": ["UPDATE", "SELECT", "select"] },
            { "table": "notes_v", "privileges": ["SELECT"] },
            { "table": "notes", "privileges": [] },
        ] }));
        assert_eq!(
            grant_statements("fresh", "acme_owner", &cat, &req).unwrap(),
            ["GRANT SELECT, UPDATE ON \"Items\" TO \"fresh\"", "GRANT SELECT ON \"notes_v\" TO \"fresh\"", "GRANT SELECT ON \"orders\" TO \"fresh\""]
        );
        assert_eq!(grant_statements("fresh", "acme_owner", &cat, &request(json!({ "grants": [] }))).unwrap(), Vec::<String>::new());
        // A dotted name is one table, granted quoted, as the page ticks it.
        let dotted = request(json!({ "grants": [{ "table": "app.cms.articles", "privileges": ["SELECT", "INSERT"] }] }));
        assert_eq!(grant_statements("fresh", "acme_owner", &cat, &dotted).unwrap(), ["GRANT SELECT, INSERT ON \"app.cms.articles\" TO \"fresh\""]);
    }

    #[test]
    fn roles_regrant_is_a_diff() {
        let cat = catalogue();
        // app holds SELECT, INSERT on notes and SELECT on orders.
        let req = request(json!({ "grants": [
            { "table": "notes", "privileges": ["SELECT", "UPDATE", "DELETE"] },
            { "table": "Items", "privileges": ["SELECT"] },
        ] }));
        assert_eq!(
            grant_statements("app", "acme_owner", &cat, &req).unwrap(),
            [
                "GRANT SELECT ON \"Items\" TO \"app\"",
                "REVOKE INSERT ON \"notes\" FROM \"app\"",
                "GRANT UPDATE, DELETE ON \"notes\" TO \"app\"",
                "REVOKE SELECT ON \"orders\" FROM \"app\"",
            ]
        );
        // The same set again: nothing to do.
        let same = request(json!({ "grants": [{ "table": "notes", "privileges": ["INSERT", "SELECT"] }, { "table": "orders", "privileges": ["SELECT"] }] }));
        assert_eq!(grant_statements("app", "acme_owner", &cat, &same).unwrap(), Vec::<String>::new());
        // Nothing: all of it revoked. What it owns (scratch) is not a grant.
        assert_eq!(
            grant_statements("app", "acme_owner", &cat, &request(json!({ "grants": [] }))).unwrap(),
            ["REVOKE SELECT, INSERT ON \"notes\" FROM \"app\"", "REVOKE SELECT ON \"orders\" FROM \"app\""]
        );
    }

    #[test]
    fn roles_unknown_tables_are_refused() {
        let cat = catalogue();
        for table in ["nosuch", "NOTES", "__rdb_acl", "rdb_roles", "odd name", "notes\" TO \"acme_owner", "notes, orders", "public.notes"] {
            let req = request(json!({ "grants": [{ "table": table, "privileges": ["SELECT"] }] }));
            let (status, e) = grant_statements("app", "acme_owner", &cat, &req).unwrap_err();
            assert!(status == 400 && e.contains("has no table or view"), "{table}: {e}");
        }
    }

    #[test]
    fn roles_star_is_every_table_now_and_the_owner_s_later() {
        let cat = catalogue();
        let req = request(json!({ "grants": [{ "table": "*", "privileges": ["SELECT"] }, { "table": "notes", "privileges": ["INSERT", "UPDATE"] }] }));
        assert_eq!(
            grant_statements("app", "acme_owner", &cat, &req).unwrap(),
            [
                "GRANT SELECT ON \"Items\" TO \"app\"",
                "GRANT SELECT ON \"app.cms.articles\" TO \"app\"",
                "GRANT UPDATE ON \"notes\" TO \"app\"",
                "GRANT SELECT ON \"notes_v\" TO \"app\"",
                "GRANT SELECT ON \"scratch\" TO \"app\"",
                "ALTER DEFAULT PRIVILEGES FOR ROLE \"acme_owner\" GRANT SELECT ON TABLES TO \"app\"",
            ],
            "every table and view (the engine's own and the unwritable name left out), then the owner's later ones"
        );
        // Held already, with more, and from another role's defaults too.
        let mut cat = catalogue();
        cat.defaults = vec![("2".into(), "app".into(), 0b0011), ("4".into(), "app".into(), 0b0001), ("2".into(), "other".into(), 0xff)];
        let narrowed = request(json!({ "grants": [{ "table": "*", "privileges": ["SELECT", "DELETE"] }] }));
        let sql = grant_statements("app", "acme_owner", &cat, &narrowed).unwrap();
        assert_eq!(
            sql[sql.len() - 3..],
            [
                "ALTER DEFAULT PRIVILEGES FOR ROLE \"acme_owner\" REVOKE INSERT ON TABLES FROM \"app\"",
                "ALTER DEFAULT PRIVILEGES FOR ROLE \"readers\" REVOKE SELECT ON TABLES FROM \"app\"",
                "ALTER DEFAULT PRIVILEGES FOR ROLE \"acme_owner\" GRANT DELETE ON TABLES TO \"app\"",
            ]
        );
        // No "*" any more: the defaults go, the tables named stay.
        let named = request(json!({ "grants": [{ "table": "notes", "privileges": ["SELECT", "INSERT"] }, { "table": "orders", "privileges": ["SELECT"] }] }));
        assert_eq!(
            grant_statements("app", "acme_owner", &cat, &named).unwrap(),
            [
                "ALTER DEFAULT PRIVILEGES FOR ROLE \"acme_owner\" REVOKE SELECT, INSERT ON TABLES FROM \"app\"",
                "ALTER DEFAULT PRIVILEGES FOR ROLE \"readers\" REVOKE SELECT ON TABLES FROM \"app\"",
            ]
        );
    }

    #[test]
    fn roles_memberships_are_revoked() {
        let mut cat = catalogue();
        cat.memberships = vec![("2".into(), "3".into()), ("4".into(), "3".into()), ("4".into(), "2".into())];
        let same = request(json!({ "grants": [{ "table": "notes", "privileges": ["INSERT", "SELECT"] }, { "table": "orders", "privileges": ["SELECT"] }] }));
        let revoked = ["REVOKE \"acme_owner\" FROM \"app\"", "REVOKE \"readers\" FROM \"app\""];
        let regrant = "GRANT \"acme_owner\" TO \"app\" WITH INHERIT TRUE, SET FALSE";
        let out = |body: Value| grant_statements("app", "acme_owner", &cat, &request(body)).unwrap();
        let grants = json!([{ "table": "notes", "privileges": ["INSERT", "SELECT"] }, { "table": "orders", "privileges": ["SELECT"] }]);
        assert_eq!(out(json!({ "grants": grants })), [revoked[0], revoked[1], regrant], "unsaid: the owner's membership is kept, without SET");
        assert_eq!(out(json!({ "grants": grants, "owner_member": false })), revoked, "a member of the owner holds everything the owner does");
        assert_eq!(out(json!({ "grants": grants, "owner_member": true })), [revoked[0], revoked[1], regrant]);
        // A role that is no member: unsaid leaves it out, true makes it one.
        assert_eq!(grant_statements("fresh", "acme_owner", &cat, &request(json!({ "grants": [], "owner_member": true }))).unwrap(), ["GRANT \"acme_owner\" TO \"fresh\" WITH INHERIT TRUE, SET FALSE"]);
        assert_eq!(grant_statements("fresh", "acme_owner", &cat, &request(json!({ "grants": [] }))).unwrap(), Vec::<String>::new());
        // Through a role whose name would have to be trusted to quoting:
        // refused whole, nothing written.
        cat.roles.push(RoleRow { name: "odd\" GRANT ALL ON TABLES TO app --".into(), oid: "9".into(), ..Default::default() });
        cat.memberships = vec![("9".into(), "3".into())];
        assert_eq!(grant_statements("app", "acme_owner", &cat, &same).unwrap_err().0, 409);
        cat.memberships.clear();
        cat.defaults = vec![("9".into(), "app".into(), 1)];
        assert_eq!(grant_statements("app", "acme_owner", &cat, &same).unwrap_err().0, 409);
    }

    #[test]
    fn roles_delete_statements() {
        assert_eq!(
            drop_statements("App", "acme_owner"),
            ["REASSIGN OWNED BY \"App\" TO \"acme_owner\"", "DROP OWNED BY \"App\"", "DROP ROLE IF EXISTS \"App\""]
        );
        assert_eq!(in_transaction(vec!["X".into()]), ["BEGIN", "X", "COMMIT"]);
    }

    #[test]
    fn roles_catalogue_reads_and_shows() {
        let mut results = [
            rows(
                &["rolname", "oid", "rolsuper", "rolcreaterole", "rolcanlogin", "rolconnlimit", "rolvaliduntil"],
                &[&["rasterized", "10", "t", "t", "t", "-1", "\0"], &["acme_owner", "2", "f", "t", "t", "-1", "\0"], &["App1", "3", "f", "f", "t", "5", "2027-01-02 03:04:05+00"]],
            ),
            rows(&["relname", "relkind", "relowner"], &[&["notes", "r", "2"], &["mine", "r", "3"], &["notes_v", "v", "2"], &["__rdb_views", "r", "10"]]),
            rows(
                &["grantee", "grantor", "table_name", "privilege_type"],
                &[&["App1", "rasterized", "notes", "INSERT"], &["App1", "rasterized", "notes", "SELECT"], &["App1", "App1", "mine", "SELECT"], &["PUBLIC", "acme_owner", "notes_v", "SELECT"]],
            ),
            rows(&["roleid", "member"], &[&["2", "3"]]),
            rows(
                &["defaclrole", "defaclobjtype", "defaclacl"],
                &[&["2", "r", "{\"\\\"App1\\\"=rw*/acme_owner\",other=r/acme_owner,=r/acme_owner}"], &["2", "S", "{\"\\\"App1\\\"=U/acme_owner\"}"]],
            ),
        ];
        let cat = Catalogue::read(&results).unwrap();
        assert_eq!(cat.defaults, [("2".to_string(), "App1".to_string(), 0b0101), ("2".to_string(), "other".to_string(), 1), ("2".to_string(), "PUBLIC".to_string(), 1)]);
        let j = cat.json("acme", "acme_owner", "rasterized");
        assert_eq!(j["tables"], json!(["mine", "notes"]));
        assert_eq!(j["views"], json!(["notes_v"]));
        assert_eq!(j["privileges"], json!(["SELECT", "INSERT", "UPDATE", "DELETE", "TRUNCATE", "REFERENCES", "TRIGGER", "MAINTAIN"]));
        assert_eq!(j["public_grants"], json!([{ "table": "notes_v", "privileges": ["SELECT"] }]));
        assert_eq!((&j["database"], &j["owner"]), (&json!("acme"), &json!("acme_owner")));
        assert_eq!(
            j["roles"][2],
            json!({
                "name": "App1", "login": true, "owner": false, "operator": false, "superuser": false, "create_role": false,
                "connection_limit": 5, "valid_until": "2027-01-02T03:04:05Z",
                "grants": [{ "table": "notes", "privileges": ["SELECT", "INSERT"] }, { "table": "*", "privileges": ["SELECT", "UPDATE"] }],
                "member_of": ["acme_owner"], "owns": ["mine"],
                "default_privileges": [{ "for_role": "acme_owner", "privileges": ["SELECT", "UPDATE"] }],
            })
        );
        assert_eq!(
            j["roles"][1],
            json!({
                "name": "acme_owner", "login": true, "owner": true, "operator": false, "superuser": false, "create_role": true,
                "connection_limit": null, "valid_until": null, "grants": [], "member_of": [], "owns": ["notes", "notes_v"], "default_privileges": [],
            })
        );
        assert_eq!((&j["roles"][0]["operator"], &j["roles"][0]["superuser"]), (&json!(true), &json!(true)));
        // A database with no table, grant, membership or default: results
        // with no rows carry no column names.
        for r in &mut results[1..] {
            *r = (Vec::new(), Vec::new());
        }
        let empty = Catalogue::read(&results).unwrap();
        assert_eq!((empty.relations.len(), empty.grants.len(), empty.roles.len()), (0, 0, 3));
        results[0] = (Vec::new(), Vec::new());
        assert!(Catalogue::read(&results).is_err(), "no role at all is a failed read, not an empty database");
    }

    #[test]
    fn roles_aclitems() {
        assert_eq!(array_elements("{rep=r/acme_owner}"), ["rep=r/acme_owner"]);
        assert_eq!(array_elements("{a=r/o,\"\\\"B c\\\"=w/o\",=d/o}"), ["a=r/o", "\"B c\"=w/o", "=d/o"]);
        assert_eq!(array_elements("{}"), Vec::<String>::new());
        assert_eq!(aclitem("rep=r/acme_owner"), Some(("rep".to_string(), 1)));
        assert_eq!(aclitem("\"App1\"=arwdDxtm/o"), Some(("App1".to_string(), 0xff)));
        assert_eq!(aclitem("\"a\"\"=b\"=r*a*/o"), Some(("a\"=b".to_string(), 0b11)));
        assert_eq!(aclitem("=r/o"), Some(("PUBLIC".to_string(), 1)));
        assert_eq!(aclitem("x=XU/o"), Some(("x".to_string(), 0)), "not table privileges");
        assert_eq!(aclitem("nothing"), None);
    }
}
