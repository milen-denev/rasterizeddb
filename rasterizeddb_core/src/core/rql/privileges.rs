//! `GRANT`, `REVOKE`, `ALTER DEFAULT PRIVILEGES`, owners, and the check a
//! non-superuser's statement passes.
//!
//! Everything is a row of the system table [`ACL_TABLE`], written in the
//! statement's transaction:
//!
//! - a relation's owner: `(relation, owner, 'OWNER')`;
//! - a grant: `(relation, grantee, privilege)`, `grantee` `public` for
//!   `PUBLIC`;
//! - a role membership (`GRANT role TO member`): `('@role:<role>', member,
//!   'MEMBER')`;
//! - a default privilege (`ALTER DEFAULT PRIVILEGES [FOR ROLE r] GRANT …
//!   ON TABLES`): `('@default:<r>', grantee, privilege)`.
//!
//! A relation created from here on is owned by its creator, and other roles
//! need a grant, as in PostgreSQL. Every check fails closed: a relation with
//! no owner row is its owner's alone, which nobody else is, so only a
//! superuser reaches it, and an ACL that cannot be read refuses. A database
//! from before owners existed is given them once, when its roles are
//! prepared ([`assign_owners`]): its owner owns every relation, and PUBLIC is
//! granted on each what every role had, so it keeps working. A superuser
//! passes every check; under `trust` a session is only what its role is
//! (`pgwire::authenticate`).

use rclite::Arc;

use crate::core::database::Database;
use crate::core::mvcc::TxId;

/// The system table owners, grants, memberships and defaults are kept in.
pub const ACL_TABLE: &str = "__rdb_acl";

/// `IF NOT EXISTS`: every node makes it at its first start, and replicated,
/// a peer's create of it must find this node's in place, not fail.
const ACL_TABLE_DDL: &str = "CREATE TABLE IF NOT EXISTS __rdb_acl (id TEXT PRIMARY KEY, relation TEXT NOT NULL, \
     grantee TEXT NOT NULL, privilege TEXT NOT NULL, grantor TEXT NOT NULL, grantable BOOLEAN NOT NULL)";

pub type Refusal = (&'static str, String);

/// The table privileges PostgreSQL has, in its order.
pub const TABLE_PRIVILEGES: &[&str] = &["SELECT", "INSERT", "UPDATE", "DELETE", "TRUNCATE", "REFERENCES", "TRIGGER", "MAINTAIN"];

/// A row of [`ACL_TABLE`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AclRow {
    pub relation: String,
    pub grantee: String,
    pub privilege: String,
    pub grantor: String,
    pub grantable: bool,
}

/// What a `GRANT` or `REVOKE` is on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Target {
    Tables(Vec<String>),
    AllTablesInSchema,
    /// `SCHEMA name`: CREATE (enforced) and USAGE ([`SCHEMA_KEY`]).
    Schema,
    /// `SEQUENCE a, b` (R2): USAGE, SELECT, UPDATE.
    Sequences(Vec<String>),
    AllSequencesInSchema,
    /// `FUNCTION f(…), PROCEDURE p, ROUTINE r` (R2): EXECUTE. `kind` is
    /// `function`, `procedure` or `routine` (either). Each name with the
    /// number of arguments it is written with, which tells its overloads
    /// apart; `None`: without a list of them, every one of the name.
    Routines { kind: &'static str, names: Vec<(String, Option<usize>)> },
    AllRoutinesInSchema { kind: &'static str },
    /// `TOPIC a, b` or `QUEUE a` (a queue is a topic): PRODUCE, CONSUME.
    Topics(Vec<String>),
    /// `ALL TOPICS` / `ALL QUEUES`: every topic there is now.
    AllTopics,
    /// `EXCHANGE a, b`: PUBLISH, BIND.
    Exchanges(Vec<String>),
    /// `ALL EXCHANGES`.
    AllExchanges,
    /// `DATABASE a, b`: CONNECT, TEMPORARY (enforced, under
    /// [`DATABASE_KEY`]) and CREATE, for the database the session is in.
    Databases(Vec<String>),
    /// A type, or anything else: accepted, nothing enforced for it here.
    Other(String),
}

/// What kind of object a default privilege is for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DefaultKind {
    Tables,
    Sequences,
    Functions,
    Other,
}

impl DefaultKind {
    /// The ACL relation `role`'s defaults of this kind are kept under. Tables
    /// keep the name they always had.
    pub fn relation(self, role: &str) -> String {
        match self {
            DefaultKind::Tables | DefaultKind::Other => format!("@default:{role}"),
            DefaultKind::Sequences => format!("@default:{role}:sequences"),
            DefaultKind::Functions => format!("@default:{role}:functions"),
        }
    }

    /// The privileges an object of this kind takes.
    pub fn privileges(self) -> &'static [&'static str] {
        match self {
            DefaultKind::Tables | DefaultKind::Other => TABLE_PRIVILEGES,
            DefaultKind::Sequences => SEQUENCE_PRIVILEGES,
            DefaultKind::Functions => ROUTINE_PRIVILEGES,
        }
    }
}

/// Every ACL relation `role`'s default privileges are kept under.
pub fn default_relations(role: &str) -> [String; 3] {
    [DefaultKind::Tables.relation(role), DefaultKind::Sequences.relation(role), DefaultKind::Functions.relation(role)]
}

/// The privileges a broker topic (or queue) takes: writing records to it,
/// and reading them (fetching, subscribing, popping).
pub const TOPIC_PRIVILEGES: &[&str] = &["PRODUCE", "CONSUME"];
/// The privileges a broker exchange takes: publishing through it, and
/// binding a topic to it (receiving what it routes).
pub const EXCHANGE_PRIVILEGES: &[&str] = &["PUBLISH", "BIND"];

/// The ACL key a broker topic's owner and grants are kept under.
pub fn topic_key(name: &str) -> String {
    format!("@topic:{name}")
}

/// The ACL key a broker exchange's owner and grants are kept under.
pub fn exchange_key(name: &str) -> String {
    format!("@exchange:{name}")
}

/// The privileges a sequence takes.
pub const SEQUENCE_PRIVILEGES: &[&str] = &["USAGE", "SELECT", "UPDATE"];
/// The privilege a function or procedure takes.
pub const ROUTINE_PRIVILEGES: &[&str] = &["EXECUTE"];
/// The marker row that PUBLIC may not execute a routine: PostgreSQL grants
/// PUBLIC EXECUTE on every function it creates, so the default is no row,
/// and routines made before privileges existed keep it.
pub const NOEXECUTE: &str = "NOEXECUTE";
/// The ACL key of the schema. Schemas are one namespace here, so every
/// schema name is this one object.
pub const SCHEMA_KEY: &str = "@schema:public";
/// The privileges a schema takes. Only CREATE is enforced: every role may
/// use (name) the objects of the one namespace.
pub const SCHEMA_PRIVILEGES: &[&str] = &["CREATE", "USAGE"];
/// The marker row that PUBLIC may not create objects: the default is no
/// row, every role may create (as before privileges on the schema existed),
/// and `REVOKE CREATE ON SCHEMA public FROM PUBLIC` writes it.
pub const NOCREATE: &str = "NOCREATE";

/// The ACL key of the database the ACL belongs to (each database keeps its
/// own roles and ACL).
pub const DATABASE_KEY: &str = "@database";
/// The privileges a database takes.
pub const DATABASE_PRIVILEGES: &[&str] = &["CREATE", "CONNECT", "TEMPORARY"];
/// The marker rows that PUBLIC lost a database's CONNECT or TEMPORARY,
/// which it holds by default as in PostgreSQL: `REVOKE CONNECT ON DATABASE
/// d FROM PUBLIC` writes the first.
pub const NOCONNECT: &str = "NOCONNECT";
pub const NOTEMP: &str = "NOTEMP";

/// How the keys begin that the ACL keeps what is no relation under.
const KEY_KINDS: [&str; 13] = [
    "@schema:", "@role:", "@default:", "@function:", "@procedure:", "@type:", "@domain:", "@topic:", "@exchange:", "@upgrade:",
    // An overload's own (`routine_rights`), and a front end's procedure's.
    "@function/", "@procedure/", "@routine:",
];

/// Which of the ACL's keys `name` is written as; `None` for a name a relation
/// may have. A relation called so has no owner or grants of its own: the rows
/// under the name are the key's.
fn key_kind(name: &str) -> Option<&'static str> {
    if !name.starts_with('@') {
        return None;
    }
    [DATABASE_KEY, crate::auth::ROLE_ATTR_RELATION]
        .into_iter()
        .find(|key| name == *key)
        .or_else(|| KEY_KINDS.into_iter().find(|kind| name.starts_with(kind)))
}

/// Whether `name` is one of the ACL's own keys, and so no relation's to have.
pub fn is_key(name: &str) -> bool {
    key_kind(name).is_some()
}

/// Whether `role` (not a superuser, who is not asked) may use `privilege`
/// (CONNECT, TEMPORARY or CREATE) on the database: CONNECT and TEMPORARY
/// are PUBLIC's unless their marker is there; then, as CREATE always, a
/// grant to the role, a role it acts as, or PUBLIC.
pub fn may_use_database(rows: &[AclRow], role: &str, privilege: &str) -> bool {
    let marker = match privilege {
        "CONNECT" => Some(NOCONNECT),
        "TEMPORARY" | "TEMP" => Some(NOTEMP),
        _ => None,
    };
    let privilege = if privilege == "TEMP" { "TEMPORARY" } else { privilege };
    if let Some(marker) = marker
        && !rows.iter().any(|r| r.relation == DATABASE_KEY && r.grantee == "public" && r.privilege == marker)
    {
        return true;
    }
    let acting = roles_of(rows, role);
    rows.iter().any(|r| {
        r.relation == DATABASE_KEY
            && ((r.privilege == privilege && (r.grantee == "public" || acting.iter().any(|a| *a == r.grantee)))
                || (r.privilege == "OWNER" && acting.iter().any(|a| *a == r.grantee)))
    })
}

/// `pg_database.datacl` for the database, with `owner` its owner's name:
/// empty (NULL, PostgreSQL's default `=Tc/owner,owner=CTc/owner`) while no
/// grant or revocation was made on it.
pub fn database_acl(rows: &[AclRow], owner: &str) -> Vec<String> {
    let mine: Vec<&AclRow> = rows.iter().filter(|r| r.relation == DATABASE_KEY && r.privilege != "OWNER").collect();
    if mine.is_empty() {
        return Vec::new();
    }
    let name = |n: &str| {
        if !n.is_empty() && n.chars().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_') {
            n.to_string()
        } else {
            format!("\"{}\"", n.replace('"', "\"\""))
        }
    };
    let letter = |p: &str| match p {
        "CREATE" => Some('C'),
        "TEMPORARY" => Some('T'),
        "CONNECT" => Some('c'),
        _ => None,
    };
    let mut public = String::new();
    if mine.iter().any(|r| r.grantee == "public" && r.privilege == "CREATE") {
        public.push('C');
    }
    if !mine.iter().any(|r| r.grantee == "public" && r.privilege == NOTEMP) {
        public.push('T');
    }
    if !mine.iter().any(|r| r.grantee == "public" && r.privilege == NOCONNECT) {
        public.push('c');
    }
    let mut items = Vec::new();
    if !public.is_empty() {
        items.push(format!("={public}/{}", name(owner)));
    }
    items.push(format!("{0}=CTc/{0}", name(owner)));
    let mut grants: Vec<(String, String, String)> = Vec::new();
    for r in mine.iter().filter(|r| r.grantee != "public" && r.grantee != owner) {
        let Some(l) = letter(&r.privilege) else { continue };
        let entry = match grants.iter_mut().find(|(g, by, _)| *g == r.grantee && *by == r.grantor) {
            Some(entry) => entry,
            None => {
                grants.push((r.grantee.clone(), r.grantor.clone(), String::new()));
                grants.last_mut().expect("pushed just above")
            }
        };
        entry.2.push(l);
        if r.grantable {
            entry.2.push('*');
        }
    }
    for (grantee, grantor, mut letters) in grants {
        // PostgreSQL's order: C, T, c.
        let mut chars: Vec<char> = letters.chars().collect();
        chars.sort_by_key(|c| match c {
            'C' => 0,
            'T' => 1,
            'c' => 2,
            _ => 3,
        });
        letters = chars.into_iter().collect();
        items.push(format!("{}={letters}/{}", name(&grantee), name(&grantor)));
    }
    items
}

/// Whether `role` may create an object (a table, view, sequence, function,
/// type): PUBLIC may unless a [`NOCREATE`] marker says otherwise, and then
/// the schema's owner and a grantee of CREATE may.
pub fn may_create(rows: &[AclRow], role: &str) -> bool {
    if !rows.iter().any(|r| r.relation == SCHEMA_KEY && r.grantee == "public" && r.privilege == NOCREATE) {
        return true;
    }
    let acting = roles_of(rows, role);
    if standing_owner_of(rows, SCHEMA_KEY).is_some_and(|owner| acting.iter().any(|a| a == owner)) {
        return true;
    }
    rows.iter().any(|r| {
        r.relation == SCHEMA_KEY && (r.privilege == "CREATE" || r.privilege == "OWNER") && acting.iter().any(|a| *a == r.grantee)
    })
}

/// `privs` for an object taking `valid`: `ALL` (read as every table
/// privilege) becomes `valid`; `Err` with the first one it does not take.
pub fn privileges_for(privs: Vec<String>, valid: &[&str]) -> Result<Vec<String>, String> {
    if privs.len() == TABLE_PRIVILEGES.len() && privs.iter().zip(TABLE_PRIVILEGES).all(|(a, b)| a == b) {
        return Ok(valid.iter().map(|p| p.to_string()).collect());
    }
    let base = |p: &String| p.split('(').next().unwrap_or(p).to_string();
    match privs.iter().find(|p| !valid.contains(&base(p).as_str())) {
        Some(p) => Err(p.clone()),
        None => Ok(privs),
    }
}

/// Whether `role` may execute the routine kept under `key`
/// (`routine_rights::key_of`): its owner may, PUBLIC may unless
/// a [`NOEXECUTE`] marker says otherwise, and a grantee of EXECUTE may.
pub fn may_execute(rows: &[AclRow], role: &str, key: &str) -> bool {
    let acting = roles_of(rows, role);
    if owner_of(rows, key).is_some_and(|o| acting.iter().any(|r| r == o)) {
        return true;
    }
    if !rows.iter().any(|r| r.relation == key && r.grantee == "public" && r.privilege == NOEXECUTE) {
        return true;
    }
    rows.iter().any(|r| r.relation == key && r.privilege == "EXECUTE" && acting.contains(&r.grantee))
}

/// The grants of `privilege` on `relation` that hang off `grantor`'s, as
/// (grantee) names: made by it with its grant option, and those made from
/// them in turn.
pub fn dependent_grants(rows: &[AclRow], relation: &str, privilege: &str, grantor: &str) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    let mut from = vec![grantor.to_string()];
    while let Some(g) = from.pop() {
        for r in rows.iter().filter(|r| r.relation == relation && r.privilege == privilege && r.grantor == g && r.grantee != g) {
            if r.grantee != grantor && !out.contains(&r.grantee) {
                out.push(r.grantee.clone());
                from.push(r.grantee.clone());
            }
        }
    }
    out
}

/// The marker row that a routine is `SECURITY DEFINER`: it runs with its
/// owner's privileges.
pub const DEFINER: &str = "DEFINER";

/// Whether the routine kept under `key` is `SECURITY DEFINER`.
pub fn is_definer(rows: &[AclRow], key: &str) -> bool {
    rows.iter().any(|r| r.relation == key && r.privilege == DEFINER)
}

/// A privilege written with columns, `SELECT(a,b)`: the privilege and its
/// columns. `None` for a table-wide one.
pub fn column_privilege(privilege: &str) -> Option<(&str, Vec<&str>)> {
    let (base, rest) = privilege.split_once('(')?;
    Some((base, rest.trim_end_matches(')').split(',').collect()))
}

/// The ACL privilege of one column's grant: `SELECT:a`. Kept apart from
/// the table's own, so no table-wide check reads it as one.
pub fn column_key(privilege: &str, column: &str) -> String {
    format!("{privilege}:{column}")
}

/// The columns of `relation` on which `role` holds `privilege` by a column
/// grant (`GRANT SELECT (a) ON t`), through its roles and PUBLIC.
pub fn granted_columns(rows: &[AclRow], role: &str, relation: &str, privilege: &str) -> Vec<String> {
    let acting = roles_of(rows, role);
    let prefix = format!("{privilege}:");
    rows.iter()
        .filter(|r| r.relation == relation && (r.grantee == "public" || acting.contains(&r.grantee)))
        .filter_map(|r| r.privilege.strip_prefix(&prefix).map(str::to_string))
        .collect()
}

/// One option of a role membership.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MembershipOption {
    Admin,
    Inherit,
    Set,
}

/// The companion row that switches a membership's INHERIT off: its
/// privileges are not the member's, though SET ROLE may still reach it.
pub const NOINHERIT: &str = "NOINHERIT";
/// The companion row that switches a membership's SET off: SET ROLE may not
/// reach it, though its privileges may be inherited.
pub const NOSET: &str = "NOSET";

/// The `WITH …` options after a GRANT's grantees: (GRANT OPTION, ADMIN,
/// INHERIT, SET). PostgreSQL 16's forms and the older `WITH … OPTION`.
fn grant_with(text: &str) -> Result<(bool, bool, Option<bool>, Option<bool>), (&'static str, String)> {
    let (mut grant, mut admin, mut inherit, mut set) = (false, false, None, None);
    for part in text.split(',') {
        let words: Vec<String> = part.split_whitespace().map(str::to_ascii_uppercase).collect();
        let value = match words.get(1).map(String::as_str) {
            Some("OPTION" | "TRUE") if words.len() == 2 => true,
            Some("FALSE") if words.len() == 2 => false,
            _ => return Err(("42601", format!("syntax error in GRANT at WITH {}", part.trim()))),
        };
        match words[0].as_str() {
            "GRANT" => grant = value,
            "ADMIN" => admin = value,
            "INHERIT" => inherit = Some(value),
            "SET" => set = Some(value),
            other => return Err(("42601", format!("unrecognized role option \"{other}\""))),
        }
    }
    Ok((grant, admin, inherit, set))
}

/// A privilege statement, parsed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PrivilegeStatement {
    Grant { privileges: Vec<String>, target: Target, grantees: Vec<String>, grantable: bool },
    /// `cascade`: also revoke what the grantees granted on with their grant
    /// option; without it such dependents refuse the REVOKE (2BP01).
    Revoke { privileges: Vec<String>, target: Target, grantees: Vec<String>, grant_option_only: bool, cascade: bool },
    /// `GRANT r TO m [WITH ADMIN|INHERIT|SET {OPTION|TRUE|FALSE}, …]`
    /// (R2): `admin` the ADMIN option; `inherit`/`set` `None` where unsaid.
    GrantRole { roles: Vec<String>, members: Vec<String>, admin: bool, inherit: Option<bool>, set: Option<bool> },
    /// `REVOKE [ADMIN|INHERIT|SET OPTION FOR] r FROM m`: `option` names the
    /// one option taken back, the membership kept; `None` revokes it.
    RevokeRole { roles: Vec<String>, members: Vec<String>, option: Option<MembershipOption> },
    /// `ALTER DEFAULT PRIVILEGES [FOR ROLE r] [IN SCHEMA s] GRANT|REVOKE … ON
    /// TABLES|SEQUENCES|FUNCTIONS|ROUTINES|TYPES|SCHEMAS …`; `for_role`
    /// `None` for the current role. `grant` false for REVOKE. `kind`
    /// [`DefaultKind::Other`] for types and schemas (accepted, unenforced).
    DefaultPrivileges { for_role: Option<String>, grant: bool, privileges: Vec<String>, grantees: Vec<String>, kind: DefaultKind },
    /// `ALTER TABLE | VIEW | SEQUENCE … OWNER TO role`.
    /// `tag` is the command tag PostgreSQL answers for the form written.
    OwnerTo { relation: String, owner: String, tag: &'static str },
    /// `REASSIGN OWNED BY a [, …] TO b` (roles plan R2).
    ReassignOwned { from: Vec<String>, to: String },
    /// `DROP OWNED BY a [, …]`: the roles' grants and default privileges
    /// revoked; refused while they still own objects (REASSIGN them first).
    DropOwned { roles: Vec<String> },
}

fn ident(word: &str) -> String {
    let w = word.trim();
    if w.starts_with('"') && w.ends_with('"') && w.len() >= 2 {
        w[1..w.len() - 1].replace("\"\"", "\"")
    } else {
        w.to_ascii_lowercase()
    }
}

fn name_of(word: &str) -> String {
    ident(crate::core::sql_scan::last_name_segment(word.trim()))
}

/// A broker object's name as `BROKER` statements take it: verbatim (case
/// kept, dots kept: `orders.v1` is one name), or quoted with `"` or `'`
/// (the quote doubled inside).
fn broker_name(word: &str) -> String {
    let w = word.trim();
    for q in ['"', '\''] {
        if w.len() >= 2 && w.starts_with(q) && w.ends_with(q) {
            let doubled: String = [q, q].iter().collect();
            return w[1..w.len() - 1].replace(&doubled, &q.to_string());
        }
    }
    w.to_string()
}

fn broker_names(list: &str) -> Vec<String> {
    crate::core::sql_scan::split_top_level(list, b',').into_iter().map(broker_name).filter(|n| !n.is_empty()).collect()
}

/// The privileges a list names, `ALL [PRIVILEGES]` as every one.
fn privilege_list(text: &str) -> Result<Vec<String>, Refusal> {
    let upper = text.trim().to_ascii_uppercase();
    if upper == "ALL" || upper == "ALL PRIVILEGES" {
        return Ok(TABLE_PRIVILEGES.iter().map(|p| p.to_string()).collect());
    }
    let mut out = Vec::new();
    for piece in crate::core::sql_scan::split_top_level(text, b',') {
        let piece = piece.trim();
        // `SELECT (a, b)`: a column privilege, kept as `SELECT(a,b)` with
        // its names folded as identifiers are (R2).
        if let Some(open) = piece.find('(') {
            let base = piece[..open].split_whitespace().collect::<Vec<_>>().join(" ").to_ascii_uppercase();
            let Some(inner) = piece[open + 1..].trim_end().strip_suffix(')') else {
                return Err(("42601", format!("syntax error in the column list of {base}")));
            };
            // `ALL [PRIVILEGES] (a)`: every privilege a column has, as
            // PostgreSQL reads it.
            let bases: &[&str] = match base.as_str() {
                "ALL" | "ALL PRIVILEGES" => &["SELECT", "INSERT", "UPDATE", "REFERENCES"],
                "SELECT" => &["SELECT"],
                "INSERT" => &["INSERT"],
                "UPDATE" => &["UPDATE"],
                "REFERENCES" => &["REFERENCES"],
                _ => return Err(("0LP01", format!("invalid privilege type {base} for column"))),
            };
            let columns: Vec<String> = crate::core::sql_scan::split_top_level(inner, b',').into_iter().map(ident).collect();
            if columns.iter().any(|c| c.is_empty()) {
                return Err(("42601", format!("an empty name in the column list of {base}")));
            }
            for base in bases {
                out.push(format!("{base}({})", columns.join(",")));
            }
            continue;
        }
        let word = piece.split_whitespace().collect::<Vec<_>>().join(" ").to_ascii_uppercase();
        out.push(if word == "TEMP" { "TEMPORARY".to_string() } else { word });
    }
    Ok(out)
}

fn grantee_list(text: &str) -> Vec<String> {
    crate::core::sql_scan::split_top_level(text, b',')
        .into_iter()
        .map(|g| {
            let g = g.trim();
            let g = g.strip_prefix("GROUP ").or_else(|| g.strip_prefix("group ")).unwrap_or(g);
            ident(g)
        })
        .filter(|g| !g.is_empty())
        .collect()
}

/// Where a top-level keyword starts.
fn kw(text: &str, word: &str) -> Option<usize> {
    crate::core::rql::join::find_keyword(text, word, 0)
}

/// The target after `ON`, up to `end`.
fn target_of(text: &str) -> Target {
    // Its words a space apart: `ALL TABLES    IN SCHEMA public`, aligned in
    // a script, was read as a table of that name.
    let spaced = text.split_whitespace().collect::<Vec<_>>().join(" ");
    let t = spaced.as_str();
    let upper = t.to_ascii_uppercase();
    if upper.starts_with("ALL TABLES IN SCHEMA") {
        return Target::AllTablesInSchema;
    }
    if upper.starts_with("SCHEMA ") {
        return Target::Schema;
    }
    if upper.starts_with("DATABASE ") {
        return Target::Databases(
            crate::core::sql_scan::split_top_level(&t[9..], b',')
                .into_iter()
                .map(|n| ident(n.trim()))
                .filter(|n| !n.is_empty())
                .collect(),
        );
    }
    if upper.starts_with("ALL SEQUENCES IN SCHEMA") {
        return Target::AllSequencesInSchema;
    }
    for (prefix, kind) in [("ALL FUNCTIONS IN SCHEMA", "function"), ("ALL PROCEDURES IN SCHEMA", "procedure"), ("ALL ROUTINES IN SCHEMA", "routine")] {
        if upper.starts_with(prefix) {
            return Target::AllRoutinesInSchema { kind };
        }
    }
    let names_of = |list: &str| -> Vec<String> {
        crate::core::sql_scan::split_top_level(list, b',')
            .into_iter()
            .map(|n| name_of(n.split('(').next().unwrap_or(n).trim()))
            .filter(|n| !n.is_empty())
            .collect()
    };
    if upper.starts_with("SEQUENCE ") {
        return Target::Sequences(names_of(&t[9..]));
    }
    // Broker objects. A queue is a topic, so either word names one.
    if upper == "ALL TOPICS" || upper == "ALL QUEUES" {
        return Target::AllTopics;
    }
    if upper == "ALL EXCHANGES" {
        return Target::AllExchanges;
    }
    for prefix in ["TOPIC ", "QUEUE "] {
        if upper.starts_with(prefix) {
            return Target::Topics(broker_names(&t[prefix.len()..]));
        }
    }
    if upper.starts_with("EXCHANGE ") {
        return Target::Exchanges(broker_names(&t[9..]));
    }
    for (prefix, kind) in [("FUNCTION ", "function"), ("PROCEDURE ", "procedure"), ("ROUTINE ", "routine")] {
        if upper.starts_with(prefix) {
            // `f(integer, text)`: an overload is told by how many it takes.
            let names = crate::core::sql_scan::split_top_level(&t[prefix.len()..], b',')
                .into_iter()
                .map(crate::core::rql::functions::named_with_arguments)
                .filter(|(name, _)| !name.is_empty())
                .collect();
            return Target::Routines { kind, names };
        }
    }
    for kind in ["SEQUENCE", "ALL SEQUENCES", "FUNCTION", "ALL FUNCTIONS", "PROCEDURE", "ALL PROCEDURES", "ROUTINE", "SCHEMA", "DATABASE", "LANGUAGE", "TYPE", "DOMAIN", "FOREIGN", "LARGE OBJECT", "TABLESPACE", "PARAMETER"] {
        if upper.starts_with(kind) {
            return Target::Other(kind.to_string());
        }
    }
    let list = if upper.starts_with("TABLE ") { &t[6..] } else { t };
    Target::Tables(crate::core::sql_scan::split_top_level(list, b',').into_iter().map(name_of).collect())
}

/// Parses `GRANT`, `REVOKE`, `ALTER DEFAULT PRIVILEGES`, and `ALTER TABLE
/// … OWNER TO …`; `None` for any other statement.
pub fn parse_privilege_statement(sql: &str) -> Option<Result<PrivilegeStatement, Refusal>> {
    let text = sql.trim().trim_end_matches(';').trim_end();
    let upper = text.to_ascii_uppercase();
    let syntax = |what: &str| ("42601".to_string(), what.to_string());
    let _ = syntax;
    if upper.starts_with("REASSIGN OWNED BY ") {
        let body = &text["REASSIGN OWNED BY ".len()..];
        let Some(to) = kw(body, "TO") else {
            return Some(Err(("42601", "syntax error in REASSIGN OWNED: expected TO".to_string())));
        };
        let from = grantee_list(&body[..to]);
        let to = name_of(body[to + 2..].trim());
        if from.is_empty() || to.is_empty() {
            return Some(Err(("42601", "REASSIGN OWNED BY names roles TO a role".to_string())));
        }
        return Some(Ok(PrivilegeStatement::ReassignOwned { from, to }));
    }
    if upper.starts_with("DROP OWNED BY ") {
        let mut body = text["DROP OWNED BY ".len()..].trim();
        for suffix in [" CASCADE", " RESTRICT"] {
            if body.to_ascii_uppercase().ends_with(suffix) {
                body = body[..body.len() - suffix.len()].trim_end();
            }
        }
        let roles = grantee_list(body);
        if roles.is_empty() {
            return Some(Err(("42601", "DROP OWNED BY names roles".to_string())));
        }
        return Some(Ok(PrivilegeStatement::DropOwned { roles }));
    }
    if upper.starts_with("GRANT ") {
        let body = &text[6..];
        let Some(to) = kw(body, "TO") else {
            return Some(Err(("42601", "syntax error in GRANT: expected TO".to_string())));
        };
        let mut grantees_text = body[to + 2..].trim().to_string();
        if let Some(at) = kw(&grantees_text, "GRANTED") {
            grantees_text = grantees_text[..at].trim().to_string();
        }
        let (mut grantable, mut admin, mut inherit, mut set) = (false, false, None, None);
        if let Some(at) = kw(&grantees_text, "WITH") {
            match grant_with(&grantees_text[at + 4..]) {
                Ok(options) => (grantable, admin, inherit, set) = options,
                Err(e) => return Some(Err(e)),
            }
            grantees_text = grantees_text[..at].trim().to_string();
        }
        let grantees = grantee_list(&grantees_text);
        return Some(match kw(&body[..to], "ON") {
            Some(on) => privilege_list(&body[..on]).map(|privileges| PrivilegeStatement::Grant {
                privileges,
                target: target_of(&body[on + 2..to]),
                grantees,
                grantable,
            }),
            None => Ok(PrivilegeStatement::GrantRole { roles: grantee_list(&body[..to]), members: grantees, admin, inherit, set }),
        });
    }
    if upper.starts_with("REVOKE ") {
        let mut body = &text[7..];
        let mut grant_option_only = false;
        let mut option = None;
        let head = body.to_ascii_uppercase();
        if head.starts_with("GRANT OPTION FOR ") {
            grant_option_only = true;
            body = &body[17..];
        } else {
            // Once skipped and ignored: `REVOKE ADMIN OPTION FOR r FROM u`
            // revoked the whole membership.
            for (prefix, which) in [
                ("ADMIN OPTION FOR ", MembershipOption::Admin),
                ("INHERIT OPTION FOR ", MembershipOption::Inherit),
                ("SET OPTION FOR ", MembershipOption::Set),
            ] {
                if head.starts_with(prefix) {
                    option = Some(which);
                    body = &body[prefix.len()..];
                    break;
                }
            }
        }
        let Some(from) = kw(body, "FROM") else {
            return Some(Err(("42601", "syntax error in REVOKE: expected FROM".to_string())));
        };
        let mut grantees_text = body[from + 4..].trim().to_string();
        let mut cascade = false;
        for suffix in ["CASCADE", "RESTRICT"] {
            if grantees_text.to_ascii_uppercase().ends_with(suffix) {
                cascade |= suffix == "CASCADE";
                grantees_text.truncate(grantees_text.len() - suffix.len());
            }
        }
        if let Some(at) = kw(&grantees_text, "GRANTED") {
            grantees_text = grantees_text[..at].trim().to_string();
        }
        let grantees = grantee_list(&grantees_text);
        return Some(match kw(&body[..from], "ON") {
            Some(_) if option.is_some() => Err(("42601", "an OPTION FOR revoke names roles, not privileges ON an object".to_string())),
            Some(on) => privilege_list(&body[..on]).map(|privileges| PrivilegeStatement::Revoke {
                privileges,
                target: target_of(&body[on + 2..from]),
                grantees,
                grant_option_only,
                cascade,
            }),
            None => Ok(PrivilegeStatement::RevokeRole { roles: grantee_list(&body[..from]), members: grantees, option }),
        });
    }
    if upper.starts_with("ALTER DEFAULT PRIVILEGES") {
        let mut rest = text[24..].trim();
        let mut for_role = None;
        loop {
            let u = rest.to_ascii_uppercase();
            if u.starts_with("FOR ROLE ") || u.starts_with("FOR USER ") {
                let after = rest[9..].trim_start();
                let end = after.find(char::is_whitespace).unwrap_or(after.len());
                for_role = Some(ident(after[..end].trim_end_matches(',')));
                rest = after[end..].trim_start();
            } else if u.starts_with("IN SCHEMA ") {
                let after = rest[10..].trim_start();
                let end = after.find(char::is_whitespace).unwrap_or(after.len());
                rest = after[end..].trim_start();
            } else {
                break;
            }
        }
        let u = rest.to_ascii_uppercase();
        let grant = u.starts_with("GRANT ");
        if !grant && !u.starts_with("REVOKE ") {
            return Some(Err(("42601", "syntax error in ALTER DEFAULT PRIVILEGES".to_string())));
        }
        let body = if grant { &rest[6..] } else { &rest[7..] };
        let (on, sep) = match (kw(body, "ON"), kw(body, if grant { "TO" } else { "FROM" })) {
            (Some(on), Some(sep)) if on < sep => (on, sep),
            _ => return Some(Err(("42601", "syntax error in ALTER DEFAULT PRIVILEGES".to_string()))),
        };
        let objects = body[on + 2..sep].trim().to_ascii_uppercase();
        let kind = match objects.as_str() {
            "TABLES" => DefaultKind::Tables,
            "SEQUENCES" => DefaultKind::Sequences,
            "FUNCTIONS" | "ROUTINES" => DefaultKind::Functions,
            _ => DefaultKind::Other,
        };
        let mut grantees_text = body[sep + if grant { 2 } else { 4 }..].trim().to_string();
        for suffix in ["WITH GRANT OPTION", "CASCADE", "RESTRICT"] {
            if let Some(at) = grantees_text.to_ascii_uppercase().find(suffix) {
                grantees_text.truncate(at);
            }
        }
        let privileges = if kind != DefaultKind::Other {
            match privilege_list(&body[..on]).map(|p| privileges_for(p, kind.privileges())) {
                Ok(Ok(p)) => p,
                Ok(Err(p)) => return Some(Err(("0LP01", format!("invalid privilege type {p} for {}", objects.to_ascii_lowercase())))),
                Err(e) => return Some(Err(e)),
            }
        } else {
            Vec::new()
        };
        return Some(Ok(PrivilegeStatement::DefaultPrivileges {
            for_role,
            grant,
            privileges,
            grantees: grantee_list(&grantees_text),
            kind,
        }));
    }
    if upper.starts_with("ALTER ") {
        // `ALTER TABLE|VIEW|MATERIALIZED VIEW|SEQUENCE name OWNER TO role`,
        // and a broker object's: `ALTER TOPIC|QUEUE|EXCHANGE name OWNER TO
        // role`, kept under its ACL key.
        let owner_at = upper.find(" OWNER TO ")?;
        let head = text[..owner_at].split_whitespace().collect::<Vec<_>>();
        let relation = match head.get(1).map(|w| w.to_ascii_uppercase()).as_deref() {
            Some("SCHEMA") if head.len() == 3 => SCHEMA_KEY.to_string(),
            // With its name, which only the statement's runner can check.
            Some("DATABASE") if head.len() == 3 => format!("{DATABASE_KEY}:{}", ident(head[2])),
            Some("TOPIC" | "QUEUE") if head.len() == 3 => topic_key(&broker_name(head[2])),
            Some("EXCHANGE") if head.len() == 3 => exchange_key(&broker_name(head[2])),
            _ => name_of(head.last()?),
        };
        let owner = ident(text[owner_at + 10..].trim());
        let tag = match head.get(1).map(|w| w.to_ascii_uppercase()).as_deref() {
            Some("DATABASE") => "ALTER DATABASE",
            Some("SEQUENCE") => "ALTER SEQUENCE",
            Some("VIEW") => "ALTER VIEW",
            Some("MATERIALIZED") => "ALTER MATERIALIZED VIEW",
            Some("FOREIGN") => "ALTER FOREIGN TABLE",
            _ => "ALTER TABLE",
        };
        return Some(Ok(PrivilegeStatement::OwnerTo { relation, owner, tag }));
    }
    None
}

// ---------------------------------------------------------------------------
// The catalogue guard
// ---------------------------------------------------------------------------

/// Names in the catalogue's namespace that are not relations: the alias an
/// enum sort's rewrite gives its derived table (`user_types`), and the
/// functions the collation and domain rewrites call.
const NOT_CATALOGUES: &[&str] = &[
    "__rdb_o",
    "__rdb_ci_key",
    "__rdb_ci_ai_key",
    "__rdb_domain_value",
    // A uniqueidentifier's SQL Server-order key, and the 100 ns digit of a
    // datetime2(7) (`pg_functions`): the SQL Server front end writes them
    // into its translated statements.
    "__rdb_guid_key",
    "__rdb_t7_digit",
    "__rdb_t7_text",
    "__rdb_t7_floor",
    // SQL Server's ROUND, which keeps its argument's type (`expr`).
    "__rdb_round_kept",
    "__rdb_trunc_kept",
    // The bucket of an analytics table's `partition_by` value (`analytics`).
    "__rdb_bucket",
    // What `search::sql` writes a `search_text` statement with.
    "__rdb_search_terms",
    "__rdb_search_terms_simple",
    "__rdb_search_vector",
    "__rdb_search_vector_later",
    "__rdb_search_store",
    "__rdb_search_match",
    "__rdb_search_score",
    "__rdb_search_highlight",
    "__rdb_search_snippet",
    // A call of a `LANGUAGE javascript` function, as `functions` writes it.
    "__rdb_js",
    // `ROWS FROM (…)` and `JSON_TABLE(…)`, as `more_syntax` writes them.
    "__rdb_rows_from",
    "__rdb_json_table",
];

/// The prefix of the tables the MySQL and SQL Server front ends make for a
/// client's temporary tables (`sqlcompat::TEMP_PREFIX`): the client's own
/// relations, written into its translated statements, not a catalogue.
const FRONT_END_TEMP_PREFIX: &str = "__rdb_tmp_";

/// The projection of `rdb_roles` a client may read, as PostgreSQL's
/// `pg_roles` is readable: every column but the verifier.
pub const ROLE_CATALOG_MASK: &str = "SELECT name, can_login, is_superuser FROM rdb_roles";

/// Whether `name` is one of the engine's catalogues, which no client
/// statement may read or write (memory: rdb-roles-writable-escalation): the
/// role catalogue, and every `__rdb_*` table (ACL, views, sequences,
/// functions, triggers, types, domains, the front ends' routines, the merge
/// key map). A prefix, not a list, so a catalogue added later is covered
/// before anyone remembers to list it. Compared without case: a quoted
/// `"RDB_ROLES"` is refused too rather than argued about.
pub fn is_protected_catalog(name: &str) -> bool {
    let name = name.to_ascii_lowercase();
    if name == crate::auth::ROLE_TABLE {
        return true;
    }
    name.starts_with("__rdb_") && !name.starts_with(FRONT_END_TEMP_PREFIX) && !NOT_CATALOGUES.contains(&name.as_str())
        // The functions `more_syntax` writes PostgreSQL's syntax as. Not the
        // executor's own: `key_set`'s reads a list of another statement's.
        && (name == crate::core::rql::key_set::FUNCTION
            || !crate::core::rql::pg_functions::more::MORE.iter().any(|m| m.name.eq_ignore_ascii_case(&name)))
}

/// What `search::sql` writes a client's `search(…)` as: their first argument
/// names lexicons by their ids.
const SEARCH_CALLS: [&str; 4] = ["__rdb_search_match", "__rdb_search_score", "__rdb_search_highlight", "__rdb_search_snippet"];

/// The refusal for a statement, as the client sent it, that calls one of
/// [`SEARCH_CALLS`] by hand, where customers share the server. Asked where a
/// statement arrives and nowhere after: from there on the engine writes them
/// itself, for lexicons it looked up in the statement's own database
/// (`search::sql::rewrite_query`).
pub fn hand_written_search(sql: &str) -> Option<Refusal> {
    if crate::core::policy_hooks::installed() { calls_search_by_hand(sql).map(catalog_denied) } else { None }
}

/// A dump restores a view as it is stored, with the calls in it: a `CREATE`
/// is let through, and an id of another run or server finds nothing.
fn calls_search_by_hand(sql: &str) -> Option<&'static str> {
    use crate::core::rql::lock_set::Tok;
    let has = |name: &str| crate::core::sql_scan::contains_ignore_ascii_case(sql, name.as_bytes());
    if !has("__rdb_search_") {
        return None;
    }
    let (toks, _) = crate::core::rql::lock_set::tokens_spanned(sql);
    toks.split(|t| *t == Tok::Punct(';')).find_map(|stmt| match stmt.first() {
        Some(Tok::Word { text, .. }) if text.eq_ignore_ascii_case("CREATE") => None,
        // Its body is one string to the tokens.
        Some(Tok::Word { text, .. }) if text.eq_ignore_ascii_case("DO") => SEARCH_CALLS.into_iter().find(|n| has(n)),
        _ => stmt.windows(2).find_map(|w| match w {
            [Tok::Word { text, .. }, Tok::Punct('(')] => SEARCH_CALLS.into_iter().find(|n| text.eq_ignore_ascii_case(n)),
            _ => None,
        }),
    })
}

/// The cheap first test of [`catalog_refusal`]: a statement without the
/// bytes `__rdb_` or `rdb_roles` names no catalogue, and is not scanned.
pub fn may_name_catalog(sql: &str) -> bool {
    crate::core::sql_scan::contains_ignore_ascii_case(sql, b"__rdb_")
        || crate::core::sql_scan::contains_ignore_ascii_case(sql, crate::auth::ROLE_TABLE.as_bytes())
}

fn catalog_denied(name: &str) -> Refusal {
    ("42501", format!("permission denied: \"{name}\" is a system catalog"))
}

/// The refusal for a client's statement that names an engine catalogue
/// ([`is_protected_catalog`]); `None` when it names none, or only reads
/// `rdb_roles` where [`mask_role_catalog`] then hides its verifiers.
///
/// Read by tokens, every identifier wherever it stands, so `COPY`,
/// `TRUNCATE`, `LOCK`, `GRANT … ON`, `ALTER … RENAME TO`, `CREATE INDEX …
/// ON` and DDL meet it as a `SELECT` does: a guard taught each clause would
/// miss the next one. A column qualifier (`t.c`) and an alias (`AS x`) are
/// not relations. `rdb_roles` may be read, and only where every mention of
/// it is a relation read from a `FROM` list, which is exactly where the mask
/// reaches; a statement that writes it, locks it, or names it anywhere else
/// is refused. Fails closed: a form this does not understand is a refusal.
///
/// The engine's own statements on its catalogues never come through here
/// (they run on the executor directly, or in a session marked as the
/// engine's: `SessionState::system_catalog`, `system_statement`).
pub fn catalog_refusal(sql: &str) -> Option<Refusal> {
    use crate::core::mvcc::table_locks::TableMode;
    if !may_name_catalog(sql) {
        return None;
    }
    let words = crate::core::rql::lock_set::named_words(sql);
    let head = words.first().map(|w| w.name.to_ascii_uppercase()).unwrap_or_default();
    let mut role_mentions = 0usize;
    for word in &words {
        if word.qualifier || word.alias || !is_protected_catalog(&word.name) {
            continue;
        }
        if word.name.eq_ignore_ascii_case(crate::auth::ROLE_TABLE) {
            role_mentions += 1;
            continue;
        }
        return Some(catalog_denied(&word.name));
    }
    if role_mentions == 0 {
        return None;
    }
    let role = crate::auth::ROLE_TABLE;
    // Its columns, which `SHOW COLUMNS` lists (Studio's table view) and
    // which say nothing a client could use.
    if head == "SHOW" && words.get(1).is_some_and(|w| w.name.eq_ignore_ascii_case("COLUMNS")) {
        return None;
    }
    // The statements that reach the mask: everything else that could read a
    // relation (`COPY`, `EXPLAIN`, `MERGE`, `CREATE … AS`, `DO`) is answered
    // before it, so it would read the verifiers.
    if !matches!(head.as_str(), "SELECT" | "WITH" | "VALUES" | "INSERT" | "UPDATE" | "DELETE") {
        return Some(catalog_denied(role));
    }
    let reads: Vec<_> = crate::core::rql::lock_set::relation_references(sql)
        .into_iter()
        .filter(|r| r.name.rsplit('.').next().unwrap_or(&r.name).eq_ignore_ascii_case(role))
        .collect();
    if reads.len() != role_mentions || reads.iter().any(|r| r.mode != TableMode::AccessShare) {
        return Some(catalog_denied(role));
    }
    None
}

/// Whether the read of `rdb_roles` at `span` is the mask's own: the whole
/// of `(SELECT name, can_login, is_superuser FROM rdb_roles)`, or a
/// statement that is exactly that. Nothing can be added to either (no
/// `WHERE`, no other column), so a client writing it reads what the mask
/// would give.
fn is_masked_read(sql: &str, span: &std::ops::Range<usize>) -> bool {
    const HEAD: &str = "SELECT name, can_login, is_superuser FROM";
    let (Some(before), Some(after)) = (sql.get(..span.start), sql.get(span.end..)) else {
        return false;
    };
    let before = before.trim_end();
    let Some(cut) = before.len().checked_sub(HEAD.len()) else {
        return false;
    };
    let (Some(rest), Some(tail)) = (before.get(..cut), before.get(cut..)) else {
        return false;
    };
    if !tail.eq_ignore_ascii_case(HEAD) {
        return false;
    }
    let rest = rest.trim_end();
    let after = after.trim_start();
    (rest.ends_with('(') && after.starts_with(')')) || (rest.is_empty() && after.trim_end_matches(';').trim().is_empty())
}

/// Whether `sql` reads `rdb_roles`, and by the mask's own query alone.
pub(crate) fn reads_masked_roles(sql: &str) -> bool {
    let role = crate::auth::ROLE_TABLE;
    if !crate::core::sql_scan::contains_ignore_ascii_case(sql, role.as_bytes()) {
        return false;
    }
    let reads: Vec<_> = crate::core::rql::lock_set::relation_references(sql)
        .into_iter()
        .filter(|r| r.name.rsplit('.').next().unwrap_or(&r.name).eq_ignore_ascii_case(role))
        .collect();
    if reads.is_empty() || !reads.iter().all(|r| is_masked_read(sql, &r.span)) {
        return false;
    }
    let mut rest = sql.to_string();
    for r in reads.iter().rev() {
        rest.replace_range(r.span.clone(), "masked");
    }
    !crate::core::rql::lock_set::stands_as_a_relation(&rest, &[role.to_string()])
}

/// `sql` with every read of `rdb_roles` replaced by [`ROLE_CATALOG_MASK`]
/// as a derived table under the same name (or the alias it had), so no
/// statement a client wrote, a view expanded or a function inlined reads a
/// verifier; `None` when it reads none. Run after [`catalog_refusal`] has
/// let the statement through, as the last rewrite before it is planned.
pub fn mask_role_catalog(sql: &str) -> Option<String> {
    use crate::core::mvcc::table_locks::TableMode;
    let role = crate::auth::ROLE_TABLE;
    if !crate::core::sql_scan::contains_ignore_ascii_case(sql, role.as_bytes()) {
        return None;
    }
    // `SHOW COLUMNS FROM rdb_roles` and its kin read the catalogue's shape,
    // not its rows: a derived table there is not a relation the statement
    // can name ("SHOW COLUMNS FROM __cte_rdb_roles_… rdb_roles").
    if sql.trim_start().get(..5).is_some_and(|w| w.eq_ignore_ascii_case("SHOW ")) {
        return None;
    }
    let reads: Vec<_> = crate::core::rql::lock_set::relation_references(sql)
        .into_iter()
        .filter(|r| r.mode == TableMode::AccessShare)
        .filter(|r| r.name.rsplit('.').next().unwrap_or(&r.name).eq_ignore_ascii_case(role))
        .filter(|r| !is_masked_read(sql, &r.span))
        .collect();
    if reads.is_empty() {
        return None;
    }
    let mut out = sql.to_string();
    for r in reads.iter().rev() {
        let replacement =
            if r.aliased { format!("({ROLE_CATALOG_MASK})") } else { format!("({ROLE_CATALOG_MASK}) AS {role}") };
        out.replace_range(r.span.clone(), &replacement);
    }
    Some(out)
}

// ---------------------------------------------------------------------------
// Storage
// ---------------------------------------------------------------------------

/// The permission rows cached per database (roles plan R1, §6): a check no
/// longer runs a `SELECT` of the whole catalogue in a spawned task for every
/// statement of a non-superuser.
///
/// Correct across transactions: a write inside a transaction marks its
/// database *pending* with that transaction; while any pending writer is
/// still running, loads bypass the cache (what a new snapshot sees may
/// change at its commit), and once every pending writer has finished the
/// cache is dropped and refilled. A write outside a transaction drops it at
/// once.
mod cache {
    use std::sync::Arc as StdArc;

    use dashmap::DashMap;

    use super::AclRow;
    use crate::core::mvcc::{TxId, TxOutcome};

    static ROWS: std::sync::LazyLock<DashMap<u64, StdArc<Vec<AclRow>>>> = std::sync::LazyLock::new(DashMap::new);
    static PENDING: std::sync::LazyLock<DashMap<u64, Vec<TxId>>> = std::sync::LazyLock::new(DashMap::new);
    /// Bumped by every write, so a load that raced one does not fill the
    /// cache with what it read before the write.
    static GEN: std::sync::LazyLock<DashMap<u64, u64>> = std::sync::LazyLock::new(DashMap::new);

    pub(super) fn generation(db: u64) -> u64 {
        GEN.get(&db).map_or(0, |g| *g)
    }

    /// The generation, once no writer is pending: what a cache of decisions
    /// made from the rows may be keyed on. `None` while a transaction that
    /// wrote the rows is still running (what is committed may change at its
    /// end); the writers found finished are cleared, and bump the
    /// generation, since what they wrote is now what every load sees.
    pub(super) fn settled(db: &crate::core::database::Database) -> Option<u64> {
        if let Some(mut p) = PENDING.get_mut(&db.id) {
            let before = p.len();
            p.retain(|t| db.transactions.outcome(*t) == TxOutcome::InProgress);
            if p.len() != before {
                ROWS.remove(&db.id);
                *GEN.entry(db.id).or_insert(0) += 1;
            }
            if !p.is_empty() {
                return None;
            }
        }
        Some(generation(db.id))
    }

    pub(super) fn wrote(db: u64, tx: Option<TxId>) {
        *GEN.entry(db).or_insert(0) += 1;
        match tx {
            Some(t) => {
                let mut p = PENDING.entry(db).or_default();
                if !p.contains(&t) {
                    p.push(t);
                }
                ROWS.remove(&db);
            }
            None => {
                ROWS.remove(&db);
            }
        }
    }

    /// The cached rows, if they may be served: no pending writer is still
    /// running. Finished writers are cleared (and the cache dropped).
    pub(super) fn get(db: &crate::core::database::Database) -> Option<StdArc<Vec<AclRow>>> {
        settled(db)?;
        ROWS.get(&db.id).map(|r| r.clone())
    }

    pub(super) fn put(db: &crate::core::database::Database, rows: &[AclRow], seen: u64) {
        if PENDING.get(&db.id).is_some_and(|p| !p.is_empty()) || generation(db.id) != seen {
            return;
        }
        ROWS.insert(db.id, StdArc::new(rows.to_vec()));
    }
}

/// The permission catalogue's generation, once the writers found finished
/// have been counted (see `cache::settled`): equal across two calls, the
/// committed rows have not changed between them, so a decision made from
/// them still holds. An uncommitted write bumps it too (harmless: a reload
/// of the committed rows), and its commit bumps it again when the next call
/// sees it finished. The broker keys its per-connection decisions on this.
pub fn settled_generation(database: &Database) -> u64 {
    let _ = cache::settled(database);
    cache::generation(database.id)
}

/// A write to the permission catalogue made outside this module (a
/// replicated statement): the cache treats it as its own.
pub fn note_catalogue_write(database: u64, tx: TxId) {
    cache::wrote(database, Some(tx));
}

/// [`note_catalogue_write`] for `tx`, about to commit, when one of `tables`,
/// whose rows it wrote, is the permission catalogue.
pub fn note_applied<'a>(database: &Database, mut tables: impl Iterator<Item = &'a str>, tx: TxId) {
    if tables.any(|t| t == ACL_TABLE) {
        note_catalogue_write(database.id, tx);
    }
}

fn run(
    database: &Arc<Database>,
    sql: &str,
    tx: Option<TxId>,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<u8>, String>> + Send>> {
    use crate::core::rql::{executor, lexer_s1::recognize_query_purpose};
    let database = database.clone();
    let sql = sql.to_string();
    if !sql.trim_start().get(..6).is_some_and(|w| w.eq_ignore_ascii_case("SELECT")) {
        cache::wrote(database.id, tx);
    }
    // A spawned task does not inherit the caller's task-local scopes, so the
    // ones that keep a write on this node (statement replication's
    // local-only, certified replication's uncaptured) are taken along.
    let local_only = crate::replication::Replication::is_local_only();
    #[cfg(feature = "sharding_raft")]
    let uncaptured = crate::core::shard::certified::is_uncaptured();
    // (And how long it may wait for a lock.)
    let most = crate::core::cancel::locks_most();
    Box::pin(async move {
        let purpose = recognize_query_purpose(&sql).ok_or_else(|| format!("could not parse: {sql}"))?;
        let response = match tx {
            Some(tx) => crate::core::rights::engine_step(crate::core::rights::Step::Catalogue, executor::execute_in_txn(purpose, database, tx)).await,
            None => {
                let work = executor::execute_as(crate::core::mvcc::owner::OwnerKind::Statement, purpose, database);
                #[cfg(feature = "sharding_raft")]
                let work: std::pin::Pin<Box<dyn std::future::Future<Output = Vec<u8>> + Send>> = if uncaptured {
                    Box::pin(crate::core::shard::certified::uncaptured(work))
                } else {
                    Box::pin(work)
                };
                let work: std::pin::Pin<Box<dyn std::future::Future<Output = Vec<u8>> + Send>> = if local_only {
                    Box::pin(crate::replication::Replication::local_only(work))
                } else {
                    Box::pin(work)
                };
                let work: std::pin::Pin<Box<dyn std::future::Future<Output = Vec<u8>> + Send>> = match most {
                    Some(most) => Box::pin(crate::core::cancel::locks_at_most(most, work)),
                    None => work,
                };
                tokio::spawn(work).await.map_err(|e| format!("the privilege catalogue statement did not finish: {e}"))?
            }
        };
        if response.first() == Some(&3) {
            return Err(String::from_utf8_lossy(&response[1..]).to_string());
        }
        Ok(response)
    })
}

fn id_of(row: &AclRow) -> String {
    format!("{}\u{1}{}\u{1}{}", row.relation, row.grantee, row.privilege)
}

/// [`load`] without the copy: the cached rows themselves on a hit. What a
/// check that only reads them takes. Every statement of a role that is no
/// superuser reads the ACL, and [`load`] copied all of it each time.
pub async fn load_shared(database: &Arc<Database>, tx: Option<TxId>) -> Result<std::sync::Arc<Vec<AclRow>>, String> {
    if !database.has_table(ACL_TABLE) {
        return Ok(std::sync::Arc::new(Vec::new()));
    }
    if tx.is_none()
        && let Some(rows) = cache::get(database)
    {
        return Ok(rows);
    }
    let seen = cache::generation(database.id);
    let rows = load_uncached(database, tx).await?;
    if tx.is_none() {
        cache::put(database, &rows, seen);
    }
    Ok(std::sync::Arc::new(rows))
}

/// The committed rows, when they are cached: for what cannot wait for them.
pub(crate) fn cached(database: &Arc<Database>) -> Option<std::sync::Arc<Vec<AclRow>>> {
    cache::get(database)
}

/// [`load_shared`] for what is asked again and again in one transaction (a
/// trigger's function, for each row): while no transaction is writing the
/// rows, the committed ones, cached, are what `tx` sees too.
pub async fn load_settled(database: &Arc<Database>, tx: Option<TxId>) -> Result<std::sync::Arc<Vec<AclRow>>, String> {
    let tx = if cache::settled(database).is_some() { None } else { tx };
    load_shared(database, tx).await
}

/// Every row `tx` sees.
pub async fn load(database: &Arc<Database>, tx: Option<TxId>) -> Result<Vec<AclRow>, String> {
    if !database.has_table(ACL_TABLE) {
        return Ok(Vec::new());
    }
    // A statement's own transaction may hold uncommitted grants: it reads
    // them itself. Only the committed view is cached.
    if tx.is_none()
        && let Some(rows) = cache::get(database)
    {
        return Ok((*rows).clone());
    }
    let seen = cache::generation(database.id);
    let rows = load_uncached(database, tx).await?;
    if tx.is_none() {
        cache::put(database, &rows, seen);
    }
    Ok(rows)
}

async fn load_uncached(database: &Arc<Database>, tx: Option<TxId>) -> Result<Vec<AclRow>, String> {
    let response = run(database, &format!("SELECT relation, grantee, privilege, grantor, grantable FROM {ACL_TABLE}"), tx).await?;
    if response.first() != Some(&2) {
        return Ok(Vec::new());
    }
    let rows = crate::core::row::row::vec_into_rows(&response[1..]).map_err(|e| e.to_string())?;
    Ok(rows
        .into_iter()
        .map(|row| {
            let text = |i: usize| {
                row.columns.get(i).map(|c| String::from_utf8_lossy(c.data.into_slice()).into_owned()).unwrap_or_default()
            };
            AclRow {
                relation: text(0),
                grantee: text(1),
                privilege: text(2),
                grantor: text(3),
                grantable: row.columns.get(4).is_some_and(|c| c.data.into_slice().first().copied().unwrap_or(0) != 0),
            }
        })
        .collect())
}

/// Writes `row`, replacing one with its relation, grantee and privilege.
pub async fn put(database: &Arc<Database>, row: &AclRow, tx: Option<TxId>) -> Result<(), String> {
    use crate::auth::quote;
    if !database.has_table(ACL_TABLE) {
        run(database, ACL_TABLE_DDL, None).await?;
    }
    // One statement, an upsert: two nodes that each write the same row (as
    // every node does for its owners at its first start) converge in any
    // order their streams apply in. A DELETE and an INSERT apiece could
    // interleave with a peer's pair and fail on the key.
    let sql = format!(
        "INSERT INTO {ACL_TABLE} (id, relation, grantee, privilege, grantor, grantable) VALUES ({}, {}, {}, {}, {}, {}) \
         ON CONFLICT (id) DO UPDATE SET relation = EXCLUDED.relation, grantee = EXCLUDED.grantee, \
         privilege = EXCLUDED.privilege, grantor = EXCLUDED.grantor, grantable = EXCLUDED.grantable",
        quote(&id_of(row)),
        quote(&row.relation),
        quote(&row.grantee),
        quote(&row.privilege),
        quote(&row.grantor),
        row.grantable
    );
    run(database, &sql, tx).await.map(|_| ())
}

/// Deletes the rows `filter` (an SQL condition over the table) picks.
pub async fn delete_where(database: &Arc<Database>, filter: &str, tx: Option<TxId>) -> Result<(), String> {
    if !database.has_table(ACL_TABLE) {
        return Ok(());
    }
    run(database, &format!("DELETE FROM {ACL_TABLE} WHERE {filter}"), tx).await.map(|_| ())
}

/// Deletes every row of the relation `name`, which is gone; none for a name
/// that is a key ([`is_key`]).
pub async fn forget_relation(database: &Arc<Database>, name: &str, tx: Option<TxId>) -> Result<(), String> {
    if is_key(name) {
        return Ok(());
    }
    delete_where(database, &format!("relation = {}", crate::auth::quote(name)), tx).await
}

/// Held while the rows of a relation called `name` are cleared before it is
/// made, or its owner is written after: two sessions that make it at once,
/// each statement by itself, do not take each other's. Not for a statement in
/// a block, which keeps row locks between the two.
pub(crate) async fn naming(database: &Database, name: &str) -> tokio::sync::MutexGuard<'static, ()> {
    NAMING[naming_slot(database, name)].lock().await
}

static NAMING: [tokio::sync::Mutex<()>; 64] = [const { tokio::sync::Mutex::const_new(()) }; 64];

fn naming_slot(database: &Database, name: &str) -> usize {
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    (database.id, name).hash(&mut hasher);
    (hasher.finish() % 64) as usize
}

/// [`naming`] of several names, held together: each lock once, and all in one
/// order, whoever takes them.
pub(crate) async fn naming_all(database: &Database, names: &[String]) -> Vec<tokio::sync::MutexGuard<'static, ()>> {
    let mut slots: Vec<usize> = names.iter().map(|name| naming_slot(database, name)).collect();
    slots.sort_unstable();
    slots.dedup();
    let mut held = Vec::with_capacity(slots.len());
    for slot in slots {
        held.push(NAMING[slot].lock().await);
    }
    held
}

/// Sets role attribute `attr` of `role` to `value`, or clears it for
/// `None` (`auth::ROLE_ATTR_RELATION`).
pub async fn set_role_attr(database: &Arc<Database>, role: &str, attr: &str, value: Option<String>, tx: Option<TxId>) -> Result<(), String> {
    use crate::auth::{ROLE_ATTR_RELATION, quote};
    match value {
        Some(value) => {
            let row = AclRow {
                relation: ROLE_ATTR_RELATION.to_string(),
                grantee: role.to_string(),
                privilege: attr.to_string(),
                grantor: value,
                grantable: false,
            };
            put(database, &row, tx).await
        }
        None => {
            let filter =
                format!("relation = {} AND grantee = {} AND privilege = {}", quote(ROLE_ATTR_RELATION), quote(role), quote(attr));
            delete_where(database, &filter, tx).await
        }
    }
}

/// Every row naming role `from`, as grantee, grantor, member list or
/// default-privilege owner, rewritten to name `to` (`ALTER ROLE … RENAME`).
pub async fn rename_role(database: &Arc<Database>, from: &str, to: &str, tx: Option<TxId>) -> Result<(), String> {
    use crate::auth::{ROLE_ATTR_RELATION, quote};
    let member = format!("@role:{from}");
    let defaults = default_relations(from);
    let renamed_defaults = default_relations(to);
    let rows: Vec<AclRow> = load(database, tx)
        .await?
        .into_iter()
        .filter(|r| r.grantee == from || r.grantor == from || r.relation == member || defaults.contains(&r.relation))
        .collect();
    if rows.is_empty() {
        return Ok(());
    }
    let filter = format!(
        "grantee = {f} OR relation = {m} OR relation = {d0} OR relation = {d1} OR relation = {d2} OR (grantor = {f} AND relation <> {a})",
        f = quote(from),
        m = quote(&member),
        d0 = quote(&defaults[0]),
        d1 = quote(&defaults[1]),
        d2 = quote(&defaults[2]),
        a = quote(ROLE_ATTR_RELATION),
    );
    delete_where(database, &filter, tx).await?;
    let swap = |name: &str| if name == from { to.to_string() } else { name.to_string() };
    for mut r in rows {
        if r.relation == member {
            r.relation = format!("@role:{to}");
        } else if let Some(i) = defaults.iter().position(|d| *d == r.relation) {
            r.relation = renamed_defaults[i].clone();
        }
        r.grantee = swap(&r.grantee);
        // An attribute row's grantor is its value, not a role.
        if r.relation != ROLE_ATTR_RELATION {
            r.grantor = swap(&r.grantor);
        }
        put(database, &r, tx).await?;
    }
    Ok(())
}

/// Every row of `relation`, renamed to `to` (a renamed table keeps its
/// owner and grants).
pub async fn rename(database: &Arc<Database>, relation: &str, to: &str, tx: Option<TxId>) -> Result<(), String> {
    if !database.has_table(ACL_TABLE) {
        return Ok(());
    }
    // (A type's or a domain's is renamed under its key.)
    match (key_kind(relation), key_kind(to)) {
        (None, None) | (Some("@type:"), Some("@type:")) | (Some("@domain:"), Some("@domain:")) => {}
        _ => return forget_relation(database, relation, tx).await,
    }
    let all = load(database, tx).await?;
    // What a table left behind is still told by its name.
    let by = left_by(relation);
    let left: Vec<AclRow> = all.iter().filter(|r| r.privilege == LEFT && r.grantor == by).cloned().collect();
    for row in left {
        put(database, &AclRow { grantor: left_by(to), ..row }, tx).await?;
    }
    // One that was asked about is under a name with `__` too.
    let mark = to.starts_with("__") && !to.starts_with("__rdb_") && !open_to_all(&all, relation);
    let marked = |name: &str| all.iter().any(|r| r.relation == name && r.privilege == ASKED);
    let (was_marked, is_marked) = (marked(relation), marked(to));
    let mut rows: Vec<AclRow> = all.into_iter().filter(|r| r.relation == relation && r.privilege != ASKED).collect();
    // None: one without an owner, or one whose rows are under the new name
    // already (a materialized view's, moved with its table). What is there
    // stays.
    if rows.is_empty() {
        if mark && !is_marked {
            put(database, &asked_row(to, "public"), tx).await?;
        }
        if was_marked {
            delete_where(database, &format!("relation = {}", crate::auth::quote(relation)), tx).await?;
        }
        return Ok(());
    }
    if mark {
        let by = owner_of(&rows, relation).unwrap_or("public").to_string();
        rows.push(asked_row(relation, &by));
    }
    // (And whatever an object gone by now left under the new name.)
    for name in [relation, to] {
        delete_where(database, &format!("relation = {}", crate::auth::quote(name)), tx).await?;
    }
    for mut row in rows {
        row.relation = to.to_string();
        put(database, &row, tx).await?;
    }
    Ok(())
}

/// The grants on columns of `relation` that are one of `dropped` or that it
/// has not: each by its privilege.
pub async fn grants_without_column(
    database: &Arc<Database>,
    relation: &str,
    dropped: &[String],
    tx: Option<TxId>,
) -> Result<Vec<String>, String> {
    let mut out = Vec::new();
    for row in load(database, tx).await?.into_iter().filter(|r| r.relation == relation) {
        let Some((_, column)) = row.privilege.split_once(':') else { continue };
        let Some(view) = database.schema_view(relation) else { continue };
        // The column a name is of: one's own before one in another case.
        let live = || view.schema().fields.iter().filter(|f| !f.is_deleted).map(|f| f.name.as_str());
        let of = |name: &str| live().find(|f| *f == name).or_else(|| live().find(|f| f.eq_ignore_ascii_case(name)));
        let kept = of(column);
        if kept.is_none() || dropped.iter().any(|d| of(d) == kept) {
            out.push(row.privilege);
        }
    }
    out.sort();
    out.dedup();
    Ok(out)
}

/// Deletes the `grants` on `relation`, as [`grants_without_column`] found
/// them.
pub async fn forget_grants(database: &Arc<Database>, relation: &str, grants: &[String], tx: Option<TxId>) -> Result<(), String> {
    for privilege in grants {
        let filter = format!("relation = {} AND privilege = {}", crate::auth::quote(relation), crate::auth::quote(privilege));
        delete_where(database, &filter, tx).await?;
    }
    Ok(())
}

/// The grants on column `from` of `relation`, once that is called `to`.
pub async fn rename_column(database: &Arc<Database>, relation: &str, from: &str, to: &str, tx: Option<TxId>) -> Result<(), String> {
    // (Not those on a column that differs from it in case alone.)
    let there: Vec<String> = database.schema_view(relation).map_or_else(Vec::new, |view| {
        view.schema().fields.iter().filter(|f| !f.is_deleted).map(|f| f.name.clone()).collect()
    });
    let on = |r: &AclRow| {
        r.privilege
            .split_once(':')
            .is_some_and(|(_, column)| column == from || (column.eq_ignore_ascii_case(from) && !there.iter().any(|f| f == column)))
    };
    let rows: Vec<AclRow> = load(database, tx).await?.into_iter().filter(|r| r.relation == relation && on(r)).collect();
    for row in &rows {
        let filter = format!("relation = {} AND privilege = {}", crate::auth::quote(relation), crate::auth::quote(&row.privilege));
        delete_where(database, &filter, tx).await?;
    }
    for mut row in rows {
        if let Some((privilege, _)) = row.privilege.split_once(':') {
            row.privilege = column_key(privilege, to);
        }
        put(database, &row, tx).await?;
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Owners for a database from before them
// ---------------------------------------------------------------------------

/// The row that says a database was given owners ([`assign_owners`]): from
/// then on a relation with no owner is a new one some path did not record,
/// and is given an owner but no grants.
const UPGRADE_MARKER: &str = "@upgrade:r0";

/// Whether `name` begins as the relations the engine makes for itself do: its
/// catalogues, a statement's temporaries, JSON shadow tables, and the copies
/// a block's DDL, a rewrite and a hash partition keep.
pub(crate) fn engine_relation(name: &str) -> bool {
    ["__rdb_", "__cte_", "__cat_", "__json_", "__txddl_", "__txb_", "__txd_", "__rwb_", "__rewrite_", "__create_", "__pt_"]
        .iter()
        .any(|prefix| name.starts_with(prefix))
}

/// The marker row that a client's relation whose name begins with `__`
/// (`__EFMigrationsHistory`) is asked about as any other. Releases before
/// 1.2.10 asked no role for a right to read or write one and left it out of
/// `GRANT … ON ALL TABLES`; one they made has no marker and stays as it was
/// ([`open_to_all`]). They pass over the marker as a privilege they do not
/// know.
pub const ASKED: &str = "ASKED";

/// What [`open_to_all`] lets every role do.
const OPEN: [&str; 4] = ["SELECT", "INSERT", "UPDATE", "DELETE"];

/// Whether every role may read and write `name`: a client's relation whose
/// name begins with `__`, made by a release before 1.2.10 and not closed
/// since ([`close_to_public`]). Told by what is not in the catalogue, so a
/// member of a group writes no rows for it that the others have not.
pub fn open_to_all(rows: &[AclRow], name: &str) -> bool {
    name.starts_with("__")
        && !["__rdb_", "__cte_", "__cat_"].iter().any(|prefix| name.starts_with(prefix))
        && (!engine_relation(name) || owner_of(rows, name).is_some())
        && !rows.iter().any(|r| r.privilege == ASKED && r.relation == name)
}

/// Writes the [`ASKED`] marker of `relation`, which `by` made; nothing for a
/// name that needs none, or has it.
pub async fn mark_asked(database: &Arc<Database>, relation: &str, by: &str, tx: Option<TxId>) -> Result<(), String> {
    if !takes_mark(relation) || load_shared(database, tx).await?.iter().any(|r| r.privilege == ASKED && r.relation == relation) {
        return Ok(());
    }
    put(database, &asked_row(relation, by), tx).await
}

/// Whether a relation called `name` is asked about only with the [`ASKED`]
/// marker.
pub(crate) fn takes_mark(name: &str) -> bool {
    name.starts_with("__") && !name.starts_with("__rdb_")
}

/// The marker row that a sequence `ADD COLUMN … SERIAL` made is still its
/// table's owner's (the grantee) to alter and to drop, once the column or the
/// table that read it is gone or renamed ([`left_to`]). Not an owner: the role may be
/// dropped with the sequence there. Its grantor is the table ([`left_by`]).
/// It goes when the sequence is given an owner, and to the table's new one
/// when that is given away. Earlier releases pass over it.
pub const LEFT: &str = "LEFT";

/// The grantor of a [`LEFT`] row of `table`'s: no role.
pub fn left_by(table: &str) -> String {
    format!("@table:{table}")
}

/// The marker row of a sequence that was there, with an owner, before a column
/// of another's table came to read it by the name such a column's has: it is
/// none that `ADD COLUMN … SERIAL` made for that table, whoever is given it.
/// The declaration writes it, as nothing tells the two apart afterwards. It
/// goes with the sequence. Earlier releases pass over it.
pub const APART: &str = "APART";

/// Whether sequence `name` has the [`APART`] marker.
pub fn is_apart(rows: &[AclRow], name: &str) -> bool {
    rows.iter().any(|r| r.privilege == APART && r.relation == name)
}

/// Writes the [`APART`] marker of `sequence`.
pub async fn set_apart(database: &Arc<Database>, sequence: &str, tx: Option<TxId>) -> Result<(), String> {
    put(database, &AclRow { privilege: APART.to_string(), ..asked_row(sequence, "public") }, tx).await
}

/// Before relation `name` is given an owner: who had it, as its owner or as
/// one it was left to.
pub async fn forget_owner(database: &Arc<Database>, name: &str, tx: Option<TxId>) -> Result<(), String> {
    delete_where(database, &format!("relation = {} AND (privilege = 'OWNER' OR privilege = '{LEFT}')", crate::auth::quote(name)), tx).await
}

/// The [`LEFT`] rows of `rows` that `which` picks and are not `to`'s.
pub fn left_rows(rows: &[AclRow], to: &str, which: impl Fn(&AclRow) -> bool) -> Vec<AclRow> {
    rows.iter().filter(|r| r.privilege == LEFT && r.grantee != to && which(r)).cloned().collect()
}

/// Gives `to` the rows of [`left_rows`].
pub async fn hand_over_left(database: &Arc<Database>, left: Vec<AclRow>, to: &str, tx: Option<TxId>) -> Result<(), String> {
    for row in left {
        let filter = format!(
            "relation = {} AND grantee = {} AND privilege = '{LEFT}'",
            crate::auth::quote(&row.relation),
            crate::auth::quote(&row.grantee)
        );
        delete_where(database, &filter, tx).await?;
        put(database, &AclRow { grantee: to.to_string(), ..row }, tx).await?;
    }
    Ok(())
}

/// Whether sequence `name`, which no column of another's reads, was left to
/// `role`.
pub fn left_to(rows: &[AclRow], role: &str, name: &str) -> bool {
    let acting = roles_of(rows, role);
    rows.iter().any(|r| r.privilege == LEFT && r.relation == name && acting.contains(&r.grantee))
}

fn asked_row(relation: &str, by: &str) -> AclRow {
    AclRow {
        relation: relation.to_string(),
        grantee: "public".to_string(),
        privilege: ASKED.to_string(),
        grantor: by.to_string(),
        grantable: false,
    }
}

/// `REVOKE revoked ON relation FROM PUBLIC` of a relation that is
/// [`open_to_all`]: PUBLIC keeps the rest of what every role could do, as
/// grants, and the relation is asked about from now on. One without an owner
/// (what an import of an earlier release made) becomes `by`'s, a superuser's:
/// no grant on a relation counts without an owner ([`allows`]).
pub async fn close_to_public(database: &Arc<Database>, relation: &str, revoked: &[String], by: &str, tx: Option<TxId>) -> Result<(), String> {
    if owner_of(&load_shared(database, tx).await?, relation).is_none() {
        put(database, &AclRow { grantee: by.to_string(), privilege: "OWNER".to_string(), ..asked_row(relation, by) }, tx).await?;
    }
    for privilege in OPEN.iter().filter(|p| !revoked.iter().any(|r| r == *p)) {
        put(database, &AclRow { privilege: privilege.to_string(), ..asked_row(relation, by) }, tx).await?;
    }
    put(database, &asked_row(relation, by), tx).await
}

/// The relations a client names and owners are kept for: tables, views and
/// sequences, not the engine's own (`__…`) nor the role catalogue. A client's
/// table may begin with `__` too: it is given no owner here, as no release
/// before gave it one, since every member of a group must derive the same rows
/// ([`open_to_all`]). But one with the [`ASKED`] marker among `rows` is: this
/// release made it, by an import or a `CREATE` cut off before its owner was
/// written.
async fn owned_relation_names(database: &Arc<Database>, rows: &[AclRow]) -> Vec<String> {
    let asked = |name: &str| takes_mark(name) && rows.iter().any(|r| r.privilege == ASKED && r.relation == name);
    let mut names: Vec<String> = database
        .relation_names()
        .into_iter()
        .filter(|n| (!n.starts_with("__") || asked(n)) && n != crate::auth::ROLE_TABLE)
        .collect();
    names.extend(crate::core::rql::views::load(database, None, None).await.unwrap_or_default().into_iter().map(|v| v.name));
    names.extend(
        crate::core::rql::sequence_catalog::load(database, None, None).await.unwrap_or_default().into_iter().map(|s| s.name),
    );
    names.sort();
    names.dedup();
    names
}

/// Starts a database made from here on with PostgreSQL 15's `public`
/// schema: PUBLIC may use it but not create in it (the [`NOCREATE`] marker),
/// and each of `creators` (its creator and `OWNER`, the roles PostgreSQL
/// gives the schema through `pg_database_owner`) may. A superuser needs no
/// grant and gets none. A database from before this keeps PUBLIC's CREATE:
/// nothing writes the marker for it, so its roles may create as they did.
///
/// `pg_dump` 15 and later assumes exactly this ACL for `public` and writes
/// only what differs from it, so a database whose PUBLIC may create dumps a
/// `GRANT CREATE … TO PUBLIC` and one whose PUBLIC may not dumps nothing,
/// which a restore into a database made here reproduces.
pub async fn start_public_schema_closed(database: &Arc<Database>, creators: &[String], grantor: &str) -> Result<(), String> {
    let marker = AclRow {
        relation: SCHEMA_KEY.to_string(),
        grantee: "public".to_string(),
        privilege: NOCREATE.to_string(),
        grantor: grantor.to_string(),
        grantable: false,
    };
    put(database, &marker, None).await?;
    let superusers: Vec<String> =
        crate::auth::all_roles(database).await.into_iter().filter(|r| r.is_superuser).map(|r| r.name).collect();
    for creator in creators {
        if creator.is_empty() || creator == "public" || superusers.contains(creator) {
            continue;
        }
        let grant = AclRow {
            relation: SCHEMA_KEY.to_string(),
            grantee: creator.clone(),
            privilege: "CREATE".to_string(),
            grantor: grantor.to_string(),
            grantable: false,
        };
        put(database, &grant, None).await?;
    }
    Ok(())
}

/// The aclitems `pg_namespace.nspacl` lists for `public`, with its owner's
/// name: the owner's own item, PUBLIC's (`=U` or, while PUBLIC may create,
/// `=UC`), then each role's grant.
pub fn public_schema_acl(rows: &[AclRow]) -> (String, Vec<String>) {
    let owner = owner_of(rows, SCHEMA_KEY).unwrap_or("pg_database_owner").to_string();
    let name = |n: &str| {
        if !n.is_empty() && n.chars().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_') {
            n.to_string()
        } else {
            format!("\"{}\"", n.replace('"', "\"\""))
        }
    };
    let closed = rows.iter().any(|r| r.relation == SCHEMA_KEY && r.grantee == "public" && r.privilege == NOCREATE);
    let mut items = vec![
        format!("{0}=UC/{0}", name(&owner)),
        format!("={}/{}", if closed { "U" } else { "UC" }, name(&owner)),
    ];
    let mut grants: Vec<(String, String, String)> = Vec::new();
    for r in rows.iter().filter(|r| r.relation == SCHEMA_KEY && r.grantee != "public" && r.grantee != owner) {
        let letter = match r.privilege.as_str() {
            "USAGE" => 'U',
            "CREATE" => 'C',
            _ => continue,
        };
        let entry = match grants.iter_mut().find(|(g, by, _)| *g == r.grantee && *by == r.grantor) {
            Some(entry) => entry,
            None => {
                grants.push((r.grantee.clone(), r.grantor.clone(), String::new()));
                grants.last_mut().expect("pushed just above")
            }
        };
        // PostgreSQL's order: U before C.
        if letter == 'U' {
            entry.2.insert(0, 'U');
        } else {
            entry.2.push('C');
        }
        if r.grantable {
            entry.2.push('*');
        }
    }
    for (grantee, grantor, letters) in grants {
        items.push(format!("{}={letters}/{}", name(&grantee), name(&grantor)));
    }
    (owner, items)
}

/// Records that `database` needs no legacy upgrade: one made from here on
/// (`CREATE DATABASE`, an import's target), whose relations are owned as
/// they are made.
pub async fn mark_current(database: &Arc<Database>, owner: &str) -> Result<(), String> {
    let marker = AclRow {
        relation: UPGRADE_MARKER.to_string(),
        grantee: owner.to_string(),
        privilege: "UPGRADED".to_string(),
        grantor: owner.to_string(),
        grantable: false,
    };
    put(database, &marker, None).await
}

/// Gives every relation of `database` without an owner one: `owner`, the
/// database's owner (its first superuser, or the bootstrap role). Once per
/// database, the first time this runs (no marker yet), each such relation is
/// also granted to PUBLIC with every table privilege: before owners existed
/// an unowned relation was open to every role, and the grant keeps that, now
/// as rows an owner can `REVOKE`, rather than as a rule that let any role
/// take the relation over (`OWNER TO`) or read it when the ACL failed to
/// load. After the marker a relation found without an owner gets the owner
/// alone, closed to the other roles until granted.
///
/// One that a transaction prepared before the start gives an owner is left to
/// it ([`given_by_prepared`]).
///
/// Returns how many relations it gave an owner. Run where a database's roles
/// are prepared (`auth::ensure_role_catalogue`, pgwire's `seed_roles`).
pub async fn assign_owners(database: &Arc<Database>, owner: &str) -> Result<usize, String> {
    #[cfg(feature = "sharding_2pc")]
    let given = given_by_prepared(database).await?;
    #[cfg(not(feature = "sharding_2pc"))]
    let given: std::collections::HashSet<String> = std::collections::HashSet::new();
    // (After those: one committed meanwhile has its rows here.)
    let rows = load(database, None).await?;
    let legacy = !rows.iter().any(|r| r.relation == UPGRADE_MARKER);
    let mut assigned = 0usize;
    let names = owned_relation_names(database, &rows).await;
    // An earlier release left a renamed sequence's owner under its old name.
    // Which sequence was called that is not kept, so none is matched to it.
    let read = crate::core::rql::sequence_catalog::implicit_sequences(database);
    let gone: Vec<&AclRow> = rows
        .iter()
        .filter(|r| r.privilege == "OWNER" && !r.relation.starts_with(['@', '_']) && !names.contains(&r.relation))
        .filter(|r| !read.iter().any(|(sequence, _, _)| *sequence == r.relation))
        .collect();
    if let Some(row) = gone.first() {
        log::warn!(
            "Database \"{}\": \"{}\", owned by \"{}\", is not there{}. A sequence that an earlier release renamed has no \
             owner under its new name: ALTER SEQUENCE <name> OWNER TO <role>, as a superuser, gives it back",
            database.name,
            row.relation,
            row.grantee,
            if gone.len() > 1 { format!(", nor are {} more", gone.len() - 1) } else { String::new() }
        );
    }
    for name in names {
        if owner_of(&rows, &name).is_some() || given.contains(&name) {
            continue;
        }
        let row = AclRow {
            relation: name.clone(),
            grantee: owner.to_string(),
            privilege: "OWNER".to_string(),
            grantor: owner.to_string(),
            grantable: false,
        };
        put(database, &row, None).await?;
        if legacy && !rows.iter().any(|r| r.privilege == ASKED && r.relation == name) {
            for privilege in TABLE_PRIVILEGES {
                let grant = AclRow {
                    relation: name.clone(),
                    grantee: "public".to_string(),
                    privilege: privilege.to_string(),
                    grantor: owner.to_string(),
                    grantable: false,
                };
                put(database, &grant, None).await?;
            }
        }
        assigned += 1;
    }
    if legacy {
        mark_current(database, owner).await?;
        if assigned > 0 {
            log::warn!(
                "Database \"{}\": {} relation{} from before owners existed now belong to \"{}\", and PUBLIC keeps \
                 every privilege on them it had; REVOKE ALL ON <table> FROM PUBLIC to close one",
                database.name,
                assigned,
                if assigned == 1 { "" } else { "s" },
                owner
            );
        }
    } else if assigned > 0 {
        log::info!("Database \"{}\": {} relation{} without an owner now belong to \"{}\"", database.name, assigned, if assigned == 1 { "" } else { "s" }, owner);
    }
    Ok(assigned)
}

/// The relations a prepared transaction gives an owner: those it made or
/// renamed, whose DDL stands from the PREPARE on. Their rows are its own until
/// it ends. Another OWNER row written for one waited for it, and at a start
/// nothing could end it; where it did not wait, the relation had two owners
/// after the COMMIT PREPARED. After a ROLLBACK PREPARED the next start gives
/// them one.
#[cfg(feature = "sharding_2pc")]
async fn given_by_prepared(database: &Arc<Database>) -> Result<std::collections::HashSet<String>, String> {
    use crate::core::mvcc::owner::{OwnerKind, statement};
    let mut given = std::collections::HashSet::new();
    if database.location.is_none() {
        return Ok(given);
    }
    let prepared: Vec<TxId> = database.prepared()?.into_values().collect();
    for tx in prepared {
        // An owner of this read alone: it would leave the transaction with a
        // table lock more, kept to its end. And a snapshot of its own.
        let read = statement(&database.transactions, &database.row_locks, OwnerKind::Statement, load(database, Some(tx)));
        let read = crate::core::rql::statement_snapshot::apart(read);
        given.extend(read.await?.into_iter().filter(|r| r.privilege == "OWNER").map(|r| r.relation));
    }
    Ok(given)
}

// ---------------------------------------------------------------------------
// Checking
// ---------------------------------------------------------------------------

/// The roles `role` acts as: itself, and every role it is a member of,
/// through memberships of memberships.
pub fn roles_of(rows: &[AclRow], role: &str) -> Vec<String> {
    reachable(rows, role, NOINHERIT)
}

/// The roles `role` may `SET ROLE` to, itself first: every membership on
/// the way has SET (R2). Who acts as a role (REASSIGN OWNED, DROP OWNED)
/// asks this too, as PostgreSQL does.
pub fn settable_roles(rows: &[AclRow], role: &str) -> Vec<String> {
    reachable(rows, role, NOSET)
}

/// The roles reached from `role` through memberships that carry no `skip`
/// companion row.
fn reachable(rows: &[AclRow], role: &str, skip: &str) -> Vec<String> {
    // Rare: collected once, so a walk with none checks nothing per edge.
    let off: Vec<(&str, &str)> =
        rows.iter().filter(|r| r.privilege == skip).map(|r| (r.relation.as_str(), r.grantee.as_str())).collect();
    let mut out = vec![role.to_string()];
    let mut at = 0;
    while at < out.len() {
        let member = out[at].clone();
        for row in rows.iter().filter(|r| r.privilege == "MEMBER" && r.grantee == member) {
            if off.iter().any(|(rel, g)| *rel == row.relation && *g == row.grantee) {
                continue;
            }
            if let Some(granted) = row.relation.strip_prefix("@role:") {
                if !out.iter().any(|o| o == granted) {
                    out.push(granted.to_string());
                }
            }
        }
        at += 1;
    }
    out
}

/// Whether `actor` holds ADMIN OPTION on `role`: a membership of its own,
/// or of a role it inherits, granted WITH ADMIN.
pub fn has_admin_option(rows: &[AclRow], actor: &str, role: &str) -> bool {
    let relation = format!("@role:{role}");
    let mine = roles_of(rows, actor);
    rows.iter().any(|r| r.privilege == "MEMBER" && r.grantable && r.relation == relation && mine.contains(&r.grantee))
}

/// `relation`'s owner, `None` for one created before owners were recorded,
/// and for a routine two are recorded for: two roles made an overload each of
/// one name at once, neither seeing the other's, and whose either is is not
/// known.
pub fn owner_of<'a>(rows: &'a [AclRow], relation: &str) -> Option<&'a str> {
    let mut owners = rows.iter().filter(|r| r.privilege == "OWNER" && r.relation == relation).map(|r| r.grantee.as_str());
    let first = owners.next()?;
    let routine = relation.starts_with("@function") || relation.starts_with("@procedure");
    if routine && owners.any(|other| other != first) { None } else { Some(first) }
}

/// [`owner_of`], and for the schema while no `ALTER SCHEMA … OWNER TO` gave
/// it one, the database's owner: PostgreSQL's `public` is
/// `pg_database_owner`'s, the role whose one member that is.
fn standing_owner_of<'a>(rows: &'a [AclRow], relation: &str) -> Option<&'a str> {
    owner_of(rows, relation).or_else(|| if relation == SCHEMA_KEY { owner_of(rows, DATABASE_KEY) } else { None })
}

/// Records `owner` as the database's owner (`CREATE DATABASE … OWNER`, or
/// the role that made it): it may grant on the database and on `public`.
pub async fn own_database(database: &Arc<Database>, owner: &str, grantor: &str) -> Result<(), String> {
    let row = AclRow {
        relation: DATABASE_KEY.to_string(),
        grantee: owner.to_string(),
        privilege: "OWNER".to_string(),
        grantor: grantor.to_string(),
        grantable: false,
    };
    put(database, &row, None).await
}

/// Whether `role` may use `privilege` on `relation` (its owner may do all).
/// A relation with no owner is nobody's to use but a superuser's, who is not
/// asked: fails closed.
pub fn allows(rows: &[AclRow], role: &str, relation: &str, privilege: &str) -> bool {
    let Some(owner) = owner_of(rows, relation) else {
        return false;
    };
    let acting = roles_of(rows, role);
    acting.iter().any(|r| r == owner) || granted_to(rows, &acting, relation, privilege)
}

/// Whether `role`, a role it acts as or PUBLIC was granted `privilege` on
/// `relation`, whoever owns it: a SERIAL column's sequence has no owner of
/// its own, and is granted by name all the same.
pub fn granted(rows: &[AclRow], role: &str, relation: &str, privilege: &str) -> bool {
    granted_to(rows, &roles_of(rows, role), relation, privilege)
}

fn granted_to(rows: &[AclRow], acting: &[String], relation: &str, privilege: &str) -> bool {
    rows.iter().any(|r| {
        r.relation == relation
            && r.privilege == privilege
            && (r.grantee == "public" || acting.iter().any(|a| *a == r.grantee))
    })
}

/// Whether `role` acts as `relation`'s owner. No owner: nobody does.
pub fn owns(rows: &[AclRow], role: &str, relation: &str) -> bool {
    standing_owner_of(rows, relation).is_some_and(|owner| roles_of(rows, role).iter().any(|r| r == owner))
}

/// Whether `role` may grant `privilege` on `relation`: its owner, or a
/// holder of it `WITH GRANT OPTION`. An unowned relation's privileges are
/// only a superuser's to give.
pub fn may_grant(rows: &[AclRow], role: &str, relation: &str, privilege: &str) -> bool {
    let acting = roles_of(rows, role);
    match standing_owner_of(rows, relation) {
        None => false,
        Some(owner) if acting.iter().any(|r| r == owner) => true,
        Some(_) => rows.iter().any(|r| {
            r.relation == relation && r.privilege == privilege && r.grantable && acting.iter().any(|a| *a == r.grantee)
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_search_call_written_by_hand_is_found() {
        for sql in [
            "SELECT __rdb_search_match('k|1|1|1|0.5|100|e:-:11', 'x', body, NULL) FROM t",
            "select id from t where \"__rdb_search_score\" ('k', 'x', body) > 0",
            "CREATE TABLE a (id int); SELECT __RDB_SEARCH_SNIPPET('k', 'x', 0, body, 5, '<', '>') FROM t",
            "DO 'BEGIN PERFORM __rdb_search_highlight(''k'', ''x'', 0, ''a'', , ); END'",
        ] {
            assert!(calls_search_by_hand(sql).is_some(), "{sql}");
        }
        for sql in [
            "SELECT search(body, 'x') FROM t",
            "SELECT '__rdb_search_match(' FROM t",
            // A dump's: a view as it is stored, a companion column.
            "CREATE VIEW v AS SELECT id FROM t WHERE __rdb_search_match('k', 'x', body, __st_body) = TRUE",
            "ALTER TABLE t ADD COLUMN __st_body bytea GENERATED ALWAYS AS (__rdb_search_terms(body)) STORED",
        ] {
            assert_eq!(calls_search_by_hand(sql), None, "{sql}");
        }
        // Asked only where customers share the server.
        if !crate::core::policy_hooks::installed() {
            assert_eq!(hand_written_search("SELECT __rdb_search_match('k', 'x', body)"), None);
        }
    }

    #[test]
    fn the_role_mask_leaves_show_columns_alone() {
        // The studio's Roles page asked this and the shard was sent
        // `SHOW COLUMNS FROM __cte_rdb_roles_… rdb_roles`.
        assert_eq!(mask_role_catalog("SHOW COLUMNS FROM rdb_roles"), None);
        assert_eq!(mask_role_catalog("  show columns from \"rdb_roles\""), None);
        assert!(mask_role_catalog("SELECT * FROM rdb_roles").is_some());
    }

    #[test]
    fn broker_objects_are_read_verbatim() {
        // A topic's name is the broker's: case and dots kept, not folded
        // and cut to its last segment as a table's would be.
        let grant = |sql: &str| match parse_privilege_statement(sql).unwrap().unwrap() {
            PrivilegeStatement::Grant { privileges, target, grantees, .. } => (privileges, target, grantees),
            other => panic!("{other:?}"),
        };
        assert_eq!(
            grant("GRANT PRODUCE, CONSUME ON TOPIC Orders.v1, \"a b\" TO app"),
            (vec!["PRODUCE".into(), "CONSUME".into()], Target::Topics(vec!["Orders.v1".into(), "a b".into()]), vec!["app".into()])
        );
        assert_eq!(grant("GRANT CONSUME ON QUEUE 'jobs''x' TO w").1, Target::Topics(vec!["jobs'x".into()]));
        assert_eq!(grant("GRANT PUBLISH ON EXCHANGE amq.topic TO PUBLIC").1, Target::Exchanges(vec!["amq.topic".into()]));
        assert_eq!(grant("GRANT ALL ON ALL TOPICS TO app").1, Target::AllTopics);
        assert_eq!(grant("GRANT ALL ON ALL QUEUES TO app").1, Target::AllTopics);
        assert_eq!(grant("GRANT BIND ON ALL EXCHANGES TO app").1, Target::AllExchanges);
        // ALL is every table privilege until the target's kind maps it.
        assert_eq!(privileges_for(grant("GRANT ALL ON TOPIC t TO app").0, TOPIC_PRIVILEGES).unwrap(), vec!["PRODUCE", "CONSUME"]);
        assert_eq!(privileges_for(vec!["SELECT".into()], TOPIC_PRIVILEGES).unwrap_err(), "SELECT");
        let owner = |sql: &str| match parse_privilege_statement(sql).unwrap().unwrap() {
            PrivilegeStatement::OwnerTo { relation, owner, .. } => (relation, owner),
            other => panic!("{other:?}"),
        };
        assert_eq!(owner("ALTER TOPIC Orders.v1 OWNER TO Billing"), ("@topic:Orders.v1".into(), "billing".into()));
        assert_eq!(owner("ALTER QUEUE \"j\" OWNER TO b"), ("@topic:j".into(), "b".into()));
        assert_eq!(owner("ALTER EXCHANGE events OWNER TO b"), ("@exchange:events".into(), "b".into()));
        assert_eq!(owner("ALTER TABLE public.T OWNER TO b"), ("t".into(), "b".into()), "tables keep their folding");
    }

    #[test]
    fn privilege_statements_are_read() {
        assert_eq!(
            parse_privilege_statement("GRANT SELECT, INSERT ON TABLE public.a, b TO app, PUBLIC WITH GRANT OPTION").unwrap().unwrap(),
            PrivilegeStatement::Grant {
                privileges: vec!["SELECT".into(), "INSERT".into()],
                target: Target::Tables(vec!["a".into(), "b".into()]),
                grantees: vec!["app".into(), "public".into()],
                grantable: true,
            }
        );
        assert_eq!(
            parse_privilege_statement("REVOKE ALL PRIVILEGES ON t FROM app CASCADE").unwrap().unwrap(),
            PrivilegeStatement::Revoke {
                privileges: TABLE_PRIVILEGES.iter().map(|p| p.to_string()).collect(),
                target: Target::Tables(vec!["t".into()]),
                grantees: vec!["app".into()],
                grant_option_only: false,
                cascade: true,
            }
        );
        assert_eq!(
            parse_privilege_statement("GRANT readers TO alice, bob").unwrap().unwrap(),
            PrivilegeStatement::GrantRole {
                roles: vec!["readers".into()],
                members: vec!["alice".into(), "bob".into()],
                admin: false,
                inherit: None,
                set: None,
            }
        );
        assert_eq!(
            parse_privilege_statement("ALTER DEFAULT PRIVILEGES FOR ROLE owner IN SCHEMA public GRANT SELECT ON TABLES TO app").unwrap().unwrap(),
            PrivilegeStatement::DefaultPrivileges {
                for_role: Some("owner".into()),
                grant: true,
                privileges: vec!["SELECT".into()],
                grantees: vec!["app".into()],
                kind: DefaultKind::Tables,
            }
        );
        assert_eq!(
            parse_privilege_statement("GRANT USAGE ON SCHEMA public TO app").unwrap().unwrap(),
            PrivilegeStatement::Grant { privileges: vec!["USAGE".into()], target: Target::Schema, grantees: vec!["app".into()], grantable: false }
        );
        assert_eq!(
            parse_privilege_statement("ALTER TABLE t OWNER TO app").unwrap().unwrap(),
            PrivilegeStatement::OwnerTo { relation: "t".into(), owner: "app".into(), tag: "ALTER TABLE" }
        );
        assert!(parse_privilege_statement("ALTER TABLE t ADD COLUMN x INT").is_none());
        // Column privileges are read now (R2), not refused.
        assert!(matches!(
            parse_privilege_statement("GRANT SELECT (a) ON t TO app").unwrap().unwrap(),
            PrivilegeStatement::Grant { ref privileges, .. } if privileges == &vec!["SELECT(a)".to_string()]
        ));
    }

    #[test]
    fn owners_grants_and_memberships_decide() {
        let row = |relation: &str, grantee: &str, privilege: &str| AclRow {
            relation: relation.into(),
            grantee: grantee.into(),
            privilege: privilege.into(),
            grantor: "o".into(),
            grantable: false,
        };
        let rows = vec![
            row("t", "o", "OWNER"),
            row("t", "readers", "SELECT"),
            row("@role:readers", "alice", "MEMBER"),
            row("u", "o", "OWNER"),
            row("u", "public", "INSERT"),
        ];
        assert!(allows(&rows, "o", "t", "DELETE"));
        assert!(allows(&rows, "alice", "t", "SELECT"));
        assert!(!allows(&rows, "alice", "t", "INSERT"));
        assert!(!allows(&rows, "bob", "t", "SELECT"));
        assert!(allows(&rows, "bob", "u", "INSERT"));
        // Unowned: nobody's but a superuser's (fails closed).
        assert!(!allows(&rows, "bob", "legacy", "DELETE"));
        assert!(!may_grant(&rows, "bob", "legacy", "SELECT"));
        assert!(!may_grant(&rows, "alice", "t", "SELECT"));
    }
}

#[cfg(test)]
mod r2r3_tests {
    use super::*;

    fn row(relation: &str, grantee: &str, privilege: &str, grantor: &str, grantable: bool) -> AclRow {
        AclRow { relation: relation.into(), grantee: grantee.into(), privilege: privilege.into(), grantor: grantor.into(), grantable }
    }

    #[test]
    fn r2r3_inherit_and_set_follow_their_own_edges() {
        let rows = vec![
            row("@role:g", "u", "MEMBER", "x", false),
            row("@role:g", "u", NOINHERIT, "x", false),
            row("@role:h", "u", "MEMBER", "x", false),
            row("@role:h", "u", NOSET, "x", false),
        ];
        assert_eq!(roles_of(&rows, "u"), vec!["u".to_string(), "h".to_string()]);
        assert_eq!(settable_roles(&rows, "u"), vec!["u".to_string(), "g".to_string()]);
    }

    /// What was read of the grants is read again after applied rows of them,
    /// and only after those.
    #[tokio::test(flavor = "multi_thread")]
    async fn applied_rows_of_grants_are_read_again() {
        let db = crate::replication::test_support::in_memory_database().await;
        let seen = settled_generation(&db);
        let tx = db.transactions.begin();
        note_applied(&db, ["t", "u"].into_iter(), tx);
        assert_eq!(settled_generation(&db), seen, "neither holds grants");
        note_applied(&db, ["t", ACL_TABLE].into_iter(), tx);
        let running = settled_generation(&db);
        assert_ne!(running, seen);
        db.transactions.abort(tx);
        assert_ne!(settled_generation(&db), running, "its end shows what it wrote");
    }

    #[test]
    fn r2r3_dependent_grants_follow_the_chain() {
        let rows = vec![
            row("t", "a", "SELECT", "owner", true),
            row("t", "b", "SELECT", "a", true),
            row("t", "c", "SELECT", "b", false),
            row("t", "d", "INSERT", "a", false),
        ];
        let mut d = dependent_grants(&rows, "t", "SELECT", "a");
        d.sort();
        assert_eq!(d, vec!["b".to_string(), "c".to_string()]);
        assert!(dependent_grants(&rows, "t", "SELECT", "c").is_empty());
    }

    #[test]
    fn r2r3_column_privileges_parse_and_execute_defaults_to_public() {
        let Some(Ok(PrivilegeStatement::Grant { privileges, .. })) = parse_privilege_statement("GRANT SELECT (a, \"B\"), UPDATE (c) ON t TO u") else {
            panic!()
        };
        assert_eq!(privileges, vec!["SELECT(a,B)".to_string(), "UPDATE(c)".to_string()]);
        assert_eq!(column_privilege("SELECT(a,B)"), Some(("SELECT", vec!["a", "B"])));
        let rows = vec![row("@function:f", "owner", "OWNER", "owner", false)];
        assert!(may_execute(&rows, "anyone", "@function:f"), "PUBLIC holds EXECUTE by default");
        let mut rows = rows;
        rows.push(row("@function:f", "public", NOEXECUTE, "owner", false));
        assert!(!may_execute(&rows, "anyone", "@function:f"));
        assert!(may_execute(&rows, "owner", "@function:f"));
    }

    #[test]
    fn r2r3_targets_parse_by_kind() {
        assert_eq!(target_of("SEQUENCE s1, public.s2"), Target::Sequences(vec!["s1".into(), "s2".into()]));
        assert_eq!(target_of("FUNCTION f(integer), g"), Target::Routines { kind: "function", names: vec![("f".into(), Some(1)), ("g".into(), None)] });
        assert_eq!(target_of("ALL SEQUENCES IN SCHEMA public"), Target::AllSequencesInSchema);
        assert!(matches!(parse_privilege_statement("REVOKE SELECT ON t FROM u CASCADE"), Some(Ok(PrivilegeStatement::Revoke { cascade: true, .. }))));
        assert!(matches!(
            parse_privilege_statement("REVOKE ADMIN OPTION FOR g FROM u"),
            Some(Ok(PrivilegeStatement::RevokeRole { option: Some(MembershipOption::Admin), .. }))
        ));
        assert!(matches!(
            parse_privilege_statement("GRANT g TO u WITH INHERIT FALSE, SET TRUE"),
            Some(Ok(PrivilegeStatement::GrantRole { inherit: Some(false), set: Some(true), admin: false, .. }))
        ));
    }
}

/// Relations from before owners were recorded (roles plan R0): the first
/// time a database is prepared they get its owner and, so nothing that
/// worked before stops working, every table privilege for PUBLIC; once it
/// has been prepared, a relation found without an owner gets the owner
/// alone and is closed to the other roles until granted. (The compat suite
/// could not make such a relation over SQL once user SQL could not write
/// `__rdb_acl`; this is where it is made now.)
#[cfg(test)]
mod legacy_owner_tests {
    use super::*;
    use crate::core::rql::{executor, lexer_s1::recognize_query_purpose};

    async fn run(db: &Arc<Database>, sql: &str) {
        let out = executor::execute(recognize_query_purpose(sql).unwrap(), db.clone()).await;
        assert!(out.first().is_some_and(|b| *b != 3), "{sql}: {}", String::from_utf8_lossy(&out));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_relation_without_an_owner_keeps_its_old_access_once_then_is_closed() {
        let dir = tempfile::tempdir().unwrap();
        let _ = crate::MAX_PERMITS_THREADS.set(4);
        let _ = crate::BATCH_SIZE.set(512);
        let db = Arc::new(Database::new_named(&dir.path().to_string_lossy(), false, "legacy").await);
        // Made before the database had roles: no owner row.
        run(&db, "CREATE TABLE legacy_free (a INT)").await;
        assert!(load(&db, None).await.unwrap_or_default().iter().all(|r| r.relation != "legacy_free"));

        // The first preparation: its owner, and PUBLIC keeps what it had.
        crate::auth::ensure_role_catalogue(&db, "boss", Some("pw"), crate::auth::AuthMethod::ScramSha256).await.unwrap();
        crate::auth::prepare_owners(&db, "boss").await;
        let rows = load(&db, None).await.unwrap();
        assert_eq!(owner_of(&rows, "legacy_free"), Some("boss"));
        for privilege in ["SELECT", "INSERT", "UPDATE", "DELETE"] {
            assert!(allows(&rows, "app", "legacy_free", privilege), "a legacy relation lost {privilege} for other roles");
        }
        assert!(!owns(&rows, "app", "legacy_free"), "PUBLIC's grant is not ownership: no ALTER, DROP or GRANT");

        // After it: a relation found without an owner is the owner's alone.
        run(&db, "CREATE TABLE later (a INT)").await;
        delete_where(&db, "relation = 'later'", None).await.unwrap();
        assert_eq!(assign_owners(&db, "boss").await.unwrap(), 1);
        let rows = load(&db, None).await.unwrap();
        assert_eq!(owner_of(&rows, "later"), Some("boss"));
        assert!(!allows(&rows, "app", "later", "SELECT"), "an ownerless relation after the upgrade must be closed");
        // And the legacy one keeps its grants: the upgrade ran once.
        assert!(allows(&rows, "app", "legacy_free", "SELECT"));
        // One whose name begins with two underscores had no owner in releases
        // before 1.2.10, which let every role use it. It keeps that, and no
        // row is written for it that another member of a group has not.
        run(&db, "CREATE TABLE __history (a INT)").await;
        delete_where(&db, "relation = '__history'", None).await.unwrap();
        let before = load(&db, None).await.unwrap().len();
        assert_eq!(assign_owners(&db, "boss").await.unwrap(), 0);
        let rows = load(&db, None).await.unwrap();
        assert_eq!(rows.len(), before);
        assert!(open_to_all(&rows, "__history") && !owns(&rows, "app", "__history"));
        // What is taken from PUBLIC is gone, and the rest stays.
        close_to_public(&db, "__history", &["INSERT".to_string()], "boss", None).await.unwrap();
        let rows = load(&db, None).await.unwrap();
        assert!(!open_to_all(&rows, "__history"));
        assert!(rows.iter().any(|r| r.relation == "__history" && r.privilege == "SELECT" && r.grantee == "public"));
        assert!(!rows.iter().any(|r| r.relation == "__history" && r.privilege == "INSERT"));
        assert_eq!(owner_of(&rows, "__history"), Some("boss"));
        assert!(allows(&rows, "app", "__history", "SELECT") && !allows(&rows, "app", "__history", "INSERT"));
        // One this release made has the marker, and gets an owner as any.
        run(&db, "CREATE TABLE __made (a INT)").await;
        delete_where(&db, "relation = '__made'", None).await.unwrap();
        mark_asked(&db, "__made", "public", None).await.unwrap();
        assert_eq!(assign_owners(&db, "boss").await.unwrap(), 1);
        let rows = load(&db, None).await.unwrap();
        assert_eq!(owner_of(&rows, "__made"), Some("boss"));
        assert!(!open_to_all(&rows, "__made") && !allows(&rows, "app", "__made", "SELECT"));
        // A second rename of the same object takes nothing away.
        for _ in 0..2 {
            rename(&db, "legacy_free", "__free", None).await.unwrap();
            let rows = load(&db, None).await.unwrap();
            assert_eq!(owner_of(&rows, "__free"), Some("boss"));
            assert!(allows(&rows, "app", "__free", "SELECT") && !open_to_all(&rows, "__free"));
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_rows_of_a_key_are_no_relations() {
        let db = crate::replication::test_support::in_memory_database().await;
        let row = |relation: &str, privilege: &str| AclRow {
            relation: relation.into(),
            grantee: "o".into(),
            privilege: privilege.into(),
            grantor: "o".into(),
            grantable: false,
        };
        let keys = [DATABASE_KEY, SCHEMA_KEY, crate::auth::ROLE_ATTR_RELATION, "@role:r", "@function:f"];
        for key in keys {
            assert!(is_key(key), "{key}");
            put(&db, &row(key, "KEPT"), None).await.unwrap();
        }
        for name in ["@", "@t", "@attribute", "@databases", "a@role:x", "t"] {
            assert!(!is_key(name), "{name}");
        }
        for key in keys {
            put(&db, &row("t", "OWNER"), None).await.unwrap();
            rename(&db, "t", key, None).await.unwrap();
            rename(&db, key, "u", None).await.unwrap();
            forget_relation(&db, key, None).await.unwrap();
        }
        let mut left: Vec<(String, String)> =
            load(&db, None).await.unwrap().into_iter().filter(|r| r.grantee == "o").map(|r| (r.relation, r.privilege)).collect();
        left.sort();
        let mut kept = keys.map(|key| (key.to_string(), "KEPT".to_string()));
        kept.sort();
        assert_eq!(left, kept);
        // A type keeps its owner under its new name.
        put(&db, &row("@type:a", "OWNER"), None).await.unwrap();
        rename(&db, "@type:a", "@type:b", None).await.unwrap();
        assert_eq!(owner_of(&load(&db, None).await.unwrap(), "@type:b"), Some("o"));
    }

    #[test]
    fn a_client_relation_with_two_underscores_is_open_until_it_is_marked() {
        let row = |relation: &str, privilege: &str| AclRow {
            relation: relation.into(),
            grantee: "o".into(),
            privilege: privilege.into(),
            grantor: "o".into(),
            grantable: false,
        };
        let mut rows = vec![row("__h", "OWNER"), row("__json_mine", "OWNER"), row("t", "OWNER"), row("__rdb_x", "OWNER")];
        for (name, open) in [
            ("__h", true),
            ("__no_owner", true),
            ("__txn_log", true),
            ("__json_mine", true),
            ("__json_users_ab", false),
            ("__pt_00000000000000ab", false),
            ("__rdb_x", false),
            ("__rdb_acl", false),
            ("t", false),
            ("none", false),
        ] {
            assert_eq!(open_to_all(&rows, name), open, "{name}");
        }
        rows.push(row("__h", ASKED));
        assert!(!open_to_all(&rows, "__h"));
    }
}
