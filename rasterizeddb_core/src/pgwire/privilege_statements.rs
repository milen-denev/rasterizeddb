//! `GRANT`, `REVOKE`, `ALTER DEFAULT PRIVILEGES`, `ALTER … OWNER TO`, the
//! check a non-superuser's statement passes, and the owner a new relation
//! is given (`core::rql::privileges` keeps the rows and decides).

use super::*;
use crate::core::rql::privileges::{self, AclRow, PrivilegeStatement, Target};
use crate::core::rql::routine_rights;

/// Whether `name` is a relation: a table, a view or a sequence.
async fn relation_exists(database: &Arc<Database>, name: &str, tx: Option<TxId>) -> bool {
    database.has_table(name)
        || database.is_unopened(name)
        || matches!(crate::core::rql::views::lookup(database, name, tx).await, Ok(Some(_)))
        // A SERIAL or identity column's sequence is a relation too: `pg_class`
        // lists it, so an ownership loop over `pg_class` names it.
        || crate::core::rql::sequence_catalog::exists(database, name, tx).await
}

/// What a GRANT or REVOKE acts on: each object's ACL key with the name to
/// show for it, the privileges it takes, and the word for its kind.
struct Resolved {
    keys: Vec<(String, String)>,
    valid: &'static [&'static str],
    label: &'static str,
}

/// `target`'s objects, each checked to exist; `None` for one nothing is
/// enforced on (a schema, a database, a type).
async fn resolve_target(database: &Arc<Database>, target: Target, tx: Option<TxId>) -> Result<Option<Resolved>, (&'static str, String)> {
    use crate::core::rql::functions::{self, RoutineKind};
    let pair = |n: String| (n.clone(), n);
    Ok(Some(match target {
        Target::Other(_) => return Ok(None),
        Target::Schema => Resolved {
            keys: vec![(privileges::SCHEMA_KEY.to_string(), "public".to_string())],
            valid: privileges::SCHEMA_PRIVILEGES,
            label: "schema",
        },
        // The session's own database is kept in its own ACL; another one's
        // roles and ACL are that database's, so a grant on it is accepted
        // and changes nothing here (run it connected to that database).
        Target::Databases(names) => {
            if names.iter().any(|n| *n != database.name) {
                return Ok(None);
            }
            Resolved {
                keys: vec![(privileges::DATABASE_KEY.to_string(), database.name.clone())],
                valid: privileges::DATABASE_PRIVILEGES,
                label: "database",
            }
        }
        Target::Topics(names) => broker_target(database, false, Some(names))?,
        Target::AllTopics => broker_target(database, false, None)?,
        Target::Exchanges(names) => broker_target(database, true, Some(names))?,
        Target::AllExchanges => broker_target(database, true, None)?,
        Target::AllTablesInSchema => {
            // Not the engine's own, which are no tables of the schema: the
            // owner of every table was refused for one of them, and a
            // superuser's grant gave it away.
            let mut all: Vec<String> =
                database.relation_names().into_iter().filter(|n| !crate::core::rql::catalog_views::is_internal(n)).collect();
            all.extend(crate::core::rql::views::load(database, None, tx).await.unwrap_or_default().into_iter().map(|v| v.name));
            Resolved { keys: all.into_iter().map(pair).collect(), valid: privileges::TABLE_PRIVILEGES, label: "table" }
        }
        Target::Tables(names) => {
            for table in &names {
                if !relation_exists(database, table, tx).await {
                    return Err(("42P01", format!("relation \"{table}\" does not exist")));
                }
            }
            Resolved { keys: names.into_iter().map(pair).collect(), valid: privileges::TABLE_PRIVILEGES, label: "table" }
        }
        Target::Sequences(names) => {
            for name in &names {
                if !crate::core::rql::sequence_catalog::exists(database, name, tx).await {
                    return Err(("42P01", format!("relation \"{name}\" does not exist")));
                }
            }
            Resolved { keys: names.into_iter().map(pair).collect(), valid: privileges::SEQUENCE_PRIVILEGES, label: "sequence" }
        }
        Target::AllSequencesInSchema => {
            use crate::core::rql::sequence_catalog;
            let all = sequence_catalog::load(database, None, tx).await.map_err(|e| ("XX000", e))?;
            // The columns' too, as in PostgreSQL.
            let mut names: Vec<String> = all.into_iter().map(|s| s.name).collect();
            names.extend(sequence_catalog::owned_sequences(database).into_iter().map(|(name, _, _)| name));
            names.sort();
            names.dedup();
            Resolved { keys: names.into_iter().map(pair).collect(), valid: privileges::SEQUENCE_PRIVILEGES, label: "sequence" }
        }
        Target::Routines { kind, names } => {
            let mut keys = Vec::new();
            for written in names {
                let name = privileges::name_of(written.split('(').next().unwrap_or(&written));
                let of_procedures = (kind == "procedure").then_some(RoutineKind::Procedure);
                let types = match written.find('(').and_then(|open| Some((open, crate::core::sql_scan::matching_close(&written, open)?))) {
                    Some((open, close)) => Some(functions::signature_types(of_procedures, &written[open + 1..close])?),
                    None => None,
                };
                let found = functions::load(database, Some(&name), tx).await.map_err(|e| ("XX000", e))?;
                let of_the_kind = found.iter().filter(|r| kind == "routine" || r.kind.noun() == kind);
                let mut matching: Vec<&functions::Routine> = of_the_kind.filter(|r| types.as_ref().is_none_or(|types| r.is_of(types))).collect();
                // (A function before a procedure of the name.)
                matching.sort_by_key(|r| r.kind == RoutineKind::Procedure);
                let Some(first) = matching.first() else {
                    let (noun, types) = (if kind == "routine" { "function" } else { kind }, types.map(|types| format!("({})", types.join(", "))));
                    return Err(("42883", format!("{noun} {name}{} does not exist", types.unwrap_or_default())));
                };
                if types.is_none() && matching.len() > 1 {
                    return Err(("42725", format!("{kind} name \"{name}\" is not unique")));
                }
                let noun = first.kind.noun();
                // One of several has rights of its own from here on.
                let apart = match types.is_some() {
                    true => routine_rights::apart(database, noun, &name, None, tx).await,
                    false => routine_rights::are_apart(database, noun, &name, tx).await,
                };
                if apart.map_err(|e| ("XX000", e))? {
                    keys.extend(matching.iter().filter(|r| r.kind == first.kind).map(|r| (routine_rights::key(r), name.clone())));
                }
                if types.is_none() || keys.last().is_none_or(|(_, last)| *last != name) {
                    keys.push((format!("@{noun}:{name}"), name));
                }
            }
            Resolved { keys, valid: privileges::ROUTINE_PRIVILEGES, label: "function" }
        }
        Target::AllRoutinesInSchema { kind } => {
            let all = functions::load(database, None, tx).await.map_err(|e| ("XX000", e))?;
            let rows = privileges::load_shared(database, tx).await.map_err(|e| ("XX000", e))?;
            let mut keys = Vec::new();
            for r in all.into_iter().filter(|r| kind == "routine" || r.kind.noun() == kind) {
                let own = routine_rights::key(&r);
                if matches!(routine_rights::kept_under(&rows, &own), std::borrow::Cow::Borrowed(under) if under == own) {
                    keys.push((own, r.name.clone()));
                }
                keys.push((format!("@{}:{}", r.kind.noun(), r.name), r.name));
            }
            Resolved { keys, valid: privileges::ROUTINE_PRIVILEGES, label: "function" }
        }
    }))
}

/// A GRANT's or REVOKE's broker objects (`TOPIC`, `QUEUE`, `EXCHANGE`, `ALL
/// TOPICS`, `ALL EXCHANGES`), each checked to exist. `ALL TOPICS` leaves out
/// the hidden ones (`$…`, the MQTT front end's sessions and retained
/// messages), which are granted by name if at all.
fn broker_target(database: &Arc<Database>, exchange: bool, names: Option<Vec<String>>) -> Result<Resolved, (&'static str, String)> {
    let (valid, label) = if exchange {
        (privileges::EXCHANGE_PRIVILEGES, "exchange")
    } else {
        (privileges::TOPIC_PRIVILEGES, "topic")
    };
    #[cfg(feature = "broker")]
    {
        let broker = database.broker.get().map_err(|e| ("XX000", e.message))?;
        let names = match names {
            Some(names) => {
                for n in &names {
                    let there = if exchange { broker.exchange_kind(n).is_some() } else { broker.topic(n).is_some() };
                    if !there {
                        return Err(("42704", format!("{label} \"{n}\" does not exist")));
                    }
                }
                names
            }
            None if exchange => broker.exchanges().into_iter().map(|x| x.0).collect(),
            None => broker.topics().iter().map(|t| t.name.clone()).filter(|n| !n.starts_with('$')).collect(),
        };
        let keys = names
            .into_iter()
            .map(|n| (if exchange { privileges::exchange_key(&n) } else { privileges::topic_key(&n) }, n))
            .collect();
        Ok(Resolved { keys, valid, label })
    }
    #[cfg(not(feature = "broker"))]
    {
        let _ = (database, valid);
        match names.and_then(|n| n.into_iter().next()) {
            Some(n) => Err(("42704", format!("{label} \"{n}\" does not exist"))),
            None => Ok(Resolved { keys: Vec::new(), valid, label }),
        }
    }
}

/// Whether the broker object an ACL key names (`@topic:x`, `@exchange:x`)
/// exists; `None` for a key that names no broker object.
fn broker_object_exists(database: &Arc<Database>, key: &str) -> Option<bool> {
    let (exchange, name) = if let Some(n) = key.strip_prefix("@topic:") {
        (false, n)
    } else {
        (true, key.strip_prefix("@exchange:")?)
    };
    #[cfg(feature = "broker")]
    {
        let Ok(broker) = database.broker.get() else { return Some(false) };
        Some(if exchange { broker.exchange_kind(name).is_some() } else { broker.topic(name).is_some() })
    }
    #[cfg(not(feature = "broker"))]
    {
        let _ = (database, exchange, name);
        Some(false)
    }
}

/// What this session's role may do with the broker's topics and exchanges.
#[cfg(feature = "broker")]
pub(super) async fn broker_access(database: &Arc<Database>, state: &SessionState) -> Result<crate::core::broker::acl::Access, String> {
    use crate::core::broker::acl::Access;
    let me = state.principal.name.clone();
    // A superuser is asked nothing, but is given the rows too:
    // `BROKER SHOW GRANTS` lists them.
    let mut access = if state.principal.may_administer() { Access::unrestricted(&me) } else { Access::new(&me, false) };
    match privileges::load_shared(database, state.current_tx()).await {
        Ok(rows) => access.set_rows(rows, None),
        Err(e) => return Err(format!("permission denied: the privilege catalogue could not be read ({e})")),
    }
    Ok(access)
}

/// A `BROKER` statement run as this session's role (`broker::acl`): each
/// topic and exchange it touches is checked, and what it creates is owned
/// by the role, recorded before the statement's reply. The owner rows are
/// written outside the session's transaction: a broker object is not
/// transactional, and a rollback that took its owner row would leave it
/// to superusers.
#[cfg(feature = "broker")]
pub(super) async fn broker_statement(database: &Arc<Database>, state: &SessionState, sql: &str) -> Vec<u8> {
    use crate::core::broker::acl;
    let me = state.principal.name.clone();
    let mut access = match broker_access(database, state).await {
        Ok(access) => access,
        Err(e) => return crate::core::introspect::failure(&e),
    };
    let (out, effects) = crate::core::broker::sql::execute_as(sql, &database.broker, &mut access);
    for (kind, name, created) in effects {
        if created {
            acl::record_created(database, kind, &name, &me).await;
        } else {
            acl::record_removed(database, kind, &name).await;
        }
    }
    out
}

/// Whether `me` may grant or revoke membership in `roles` (R2): a
/// superuser; a CREATEROLE role, for roles that are not superusers; or a
/// holder of ADMIN OPTION on each.
async fn may_manage_membership(
    database: &Arc<Database>,
    rows: &[AclRow],
    me: &str,
    superuser: bool,
    roles: &[String],
    verb: &str,
    tx: Option<TxId>,
) -> Result<(), (&'static str, String)> {
    if superuser {
        return Ok(());
    }
    let create_role = crate::auth::role_attrs(database, me, tx).await.create_role;
    for role in roles {
        if crate::auth::lookup_role_in(database, role, tx).await.is_some_and(|r| r.is_superuser) {
            return Err(("42501", format!("permission denied to {verb} role \"{role}\": only a superuser can {verb} a superuser role")));
        }
        if !create_role && !privileges::has_admin_option(rows, me, role) {
            return Err(("42501", format!("permission denied to {verb} role \"{role}\": it needs ADMIN OPTION on it, or CREATEROLE")));
        }
    }
    Ok(())
}

/// Writes (`on`) or removes a membership's companion row (`NOINHERIT`,
/// `NOSET`).
async fn set_companion(
    database: &Arc<Database>,
    relation: &str,
    member: &str,
    companion: &str,
    on: bool,
    me: &str,
    tx: Option<TxId>,
) -> Result<(), (&'static str, String)> {
    if on {
        let row = AclRow { relation: relation.into(), grantee: member.into(), privilege: companion.into(), grantor: me.into(), grantable: false };
        privileges::put(database, &row, tx).await.map_err(|e| ("XX000", e))
    } else {
        let filter = format!(
            "relation = {} AND grantee = {} AND privilege = {}",
            crate::auth::quote(relation),
            crate::auth::quote(member),
            crate::auth::quote(companion)
        );
        privileges::delete_where(database, &filter, tx).await.map_err(|e| ("XX000", e))
    }
}

/// [`privileges::may_grant`], and for a column's sequence, which has no owner
/// of its own here, what its table's owner may.
fn may_grant(database: &Arc<Database>, rows: &[AclRow], me: &str, key: &str, label: &str, privilege: &str) -> bool {
    use crate::core::rql::{sequence, sequence_catalog};
    privileges::may_grant(rows, me, key, privilege)
        || label == "sequence"
            && sequence::explicit(database.id, key).is_none()
            && sequence_catalog::table_of(&sequence_catalog::implicit_sequences(database), key)
                .is_some_and(|table| privileges::owns(rows, me, table))
}

/// Whether `who` may read the sequence `name`; `None` when it is none.
async fn may_read_sequence(database: &Arc<Database>, rows: &[AclRow], who: &str, name: &str) -> Option<bool> {
    use crate::core::rql::{sequence, sequence_catalog};
    if database.has_table(name) || database.views.contains(name) {
        return None;
    }
    if Box::pin(sequence_catalog::ensure_loaded(database)).await.is_err() {
        return Some(false);
    }
    let all = sequence_catalog::implicit_sequences(database);
    (sequence::explicit(database.id, name).is_some() || sequence_catalog::table_of(&all, name).is_some())
        .then(|| sequence_catalog::allowed(database, rows, who, "select", name, &all))
}

/// `role` as a statement names it, `CURRENT_USER`, `CURRENT_ROLE` and
/// `SESSION_USER` as the roles they are.
fn named_role(state: &SessionState, role: String) -> String {
    match role.as_str() {
        "current_user" | "current_role" => state.principal.name.clone(),
        "session_user" => state.session_user.as_ref().unwrap_or(&state.principal).name.clone(),
        _ => role,
    }
}

async fn role_exists(database: &Arc<Database>, name: &str, tx: Option<TxId>) -> bool {
    name == "public" || crate::auth::lookup_role_in(database, name, tx).await.is_some()
}

/// 42704 for a role that is not there. A grant left under a role's name can
/// still be taken away, and the session's own role is there though the
/// catalogue may not list it (a database without roles).
async fn must_be_role(database: &Arc<Database>, rows: &[AclRow], me: &str, name: &str, tx: Option<TxId>) -> Result<(), (&'static str, String)> {
    if name == me || rows.iter().any(|r| r.grantee == name) || role_exists(database, name, tx).await {
        return Ok(());
    }
    Err(("42704", format!("role \"{name}\" does not exist")))
}

/// The ACL to read for `objects`: a function has been given rows of its own
/// since `rows` were read (`resolve_target`).
async fn of_the_objects(
    database: &Arc<Database>,
    rows: std::sync::Arc<Vec<AclRow>>,
    objects: &[(String, String)],
    tx: Option<TxId>,
) -> Result<std::sync::Arc<Vec<AclRow>>, (&'static str, String)> {
    match objects.iter().any(|(key, _)| key.ends_with(')')) {
        true => privileges::load_shared(database, tx).await.map_err(|e| ("XX000", e)),
        false => Ok(rows),
    }
}

/// `routine_rights::settle` for the functions among `objects`.
async fn settle_routines(database: &Arc<Database>, objects: &[(String, String)], tx: Option<TxId>) -> Result<(), (&'static str, String)> {
    let mut settled: Vec<&str> = Vec::new();
    for (key, name) in objects.iter().filter(|(key, _)| key.ends_with(')')) {
        if !settled.contains(&name.as_str()) {
            routine_rights::settle_key(database, key, tx).await.map_err(|e| ("XX000", e))?;
            settled.push(name);
        }
    }
    Ok(())
}

/// Whose grant one on `key` is: the owner's, where its owner, a member of it
/// or a superuser makes it, as in PostgreSQL.
fn grantor_of(rows: &[AclRow], me: &str, admin: bool, key: &str) -> String {
    match privileges::owner_of(rows, key) {
        Some(owner) if admin || privileges::owns(rows, me, key) => owner.to_string(),
        _ => me.to_string(),
    }
}

/// Whether `me`, who does not administer, may call each of the functions
/// `objects` and may grant none: PostgreSQL warns it then, and refuses only
/// who has no right at all.
fn may_only_call(rows: &[AclRow], me: &str, objects: &[(String, String)]) -> bool {
    let only = |key: &str| !privileges::may_grant(rows, me, key, "EXECUTE") && privileges::may_execute(rows, me, key);
    !objects.is_empty() && objects.iter().all(|(key, _)| only(key))
}

/// Warns that nothing was done for `objects`, once for each name.
fn warn_of_none(code: &'static str, what: &str, objects: &[(String, String)]) {
    let mut names: Vec<&str> = objects.iter().map(|(_, shown)| shown.as_str()).collect();
    names.dedup();
    for shown in names {
        crate::core::notice::push("WARNING", code, format!("{what} for \"{shown}\""));
    }
}

/// `CREATE/ALTER/DROP POLICY` and `ALTER TABLE … ROW LEVEL SECURITY`
/// (R3): the table's owner's, or a superuser's.
pub(super) async fn handle_policy_statement<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    parsed: Result<crate::core::rql::policies::PolicyStatement, crate::core::rql::policies::Refusal>,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    use crate::core::rql::policies::{self, PolicyStatement};
    let statement = match parsed {
        Ok(statement) => statement,
        Err((code, message)) => return fail_statement(state, stream, code, &message).await,
    };
    let tx = state.current_tx();
    let table = match &statement {
        PolicyStatement::Create(p) => p.table.clone(),
        PolicyStatement::Alter { table, .. } | PolicyStatement::Drop { table, .. } | PolicyStatement::Toggle { table, .. } => table.clone(),
    };
    for locked in [false, true] {
        if !relation_exists(database, &table, tx).await {
            // Only a policy of its own may be missing with its table.
            if matches!(&statement, PolicyStatement::Drop { if_exists: true, .. }) {
                crate::core::notice::push("NOTICE", "00000", format!("relation \"{table}\" does not exist, skipping"));
                return send_command_complete(stream, "DROP POLICY").await;
            }
            return fail_statement(state, stream, "42P01", &format!("relation \"{table}\" does not exist")).await;
        }
        if crate::core::rql::views::lookup(database, &table, tx).await.ok().flatten().is_some() {
            return fail_statement(state, stream, "42809", &format!("\"{table}\" is not a table")).await;
        }
        if !state.principal.may_administer() {
            let owns =
                privileges::load_shared(database, tx).await.is_ok_and(|rows| privileges::owns(&rows, &state.principal.name, &table));
            if !owns {
                return fail_statement(state, stream, "42501", &format!("must be owner of table {table}")).await;
            }
        }
        if locked {
            break;
        }
        // Those who read or write it, or a partition of it, are done with it
        // first, and the next find the policies as this statement leaves
        // them. It may be another's, or gone, once it has been waited for.
        if let Err(e) = rights_in_force::change_table(database, state, &table).await {
            return fail_statement(state, stream, sqlstate_for(&e), &e).await;
        }
    }
    let existing = match policies::load(database, Some(&table), tx).await {
        Ok(p) => p,
        Err(e) => return fail_statement(state, stream, "XX000", &e).await,
    };
    let result: Result<&'static str, String> = async {
        match statement {
            PolicyStatement::Create(policy) => {
                if existing.iter().any(|p| p.name == policy.name) {
                    return Err(format!("policy \"{}\" for table \"{table}\" already exists", policy.name));
                }
                for role in policy.roles.iter().filter(|r| *r != "public") {
                    if !role_exists(database, role, tx).await {
                        return Err(format!("role \"{role}\" does not exist"));
                    }
                }
                policies::store(database, &policy, tx).await?;
                Ok("CREATE POLICY")
            }
            PolicyStatement::Alter { name, rename, roles, using, check, .. } => {
                let Some(mut policy) = existing.iter().find(|p| p.name == name).cloned() else {
                    return Err(format!("policy \"{name}\" for table \"{table}\" does not exist"));
                };
                if let Some(roles) = roles {
                    for role in roles.iter().filter(|r| *r != "public") {
                        if !role_exists(database, role, tx).await {
                            return Err(format!("role \"{role}\" does not exist"));
                        }
                    }
                    policy.roles = roles;
                }
                if using.is_some() {
                    policy.using = using;
                }
                if check.is_some() {
                    policy.check = check;
                }
                if let Some(new) = rename {
                    if existing.iter().any(|p| p.name == new) {
                        return Err(format!("policy \"{new}\" for table \"{table}\" already exists"));
                    }
                    policies::remove(database, &table, Some(&name), tx).await?;
                    policy.name = new;
                }
                policies::store(database, &policy, tx).await?;
                Ok("ALTER POLICY")
            }
            PolicyStatement::Drop { name, if_exists, .. } => {
                if !existing.iter().any(|p| p.name == name) {
                    if !if_exists {
                        return Err(format!("policy \"{name}\" for table \"{table}\" does not exist"));
                    }
                    let message = format!("policy \"{name}\" for relation \"{table}\" does not exist, skipping");
                    crate::core::notice::push("NOTICE", "00000", message);
                    return Ok("DROP POLICY");
                }
                policies::remove(database, &table, Some(&name), tx).await?;
                Ok("DROP POLICY")
            }
            PolicyStatement::Toggle { marker, on, .. } => {
                let me = state.principal.name.clone();
                set_companion(database, &table, "-", marker, on, &me, tx).await.map_err(|(_, e)| e)?;
                Ok("ALTER TABLE")
            }
        }
    }
    .await;
    match result {
        Ok(tag) => send_command_complete(stream, tag).await,
        Err(e) => fail_statement(state, stream, sqlstate_for(&e), &e).await,
    }
}

pub(super) async fn handle_privilege_statement<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    parsed: Result<PrivilegeStatement, privileges::Refusal>,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let statement = match parsed {
        Ok(statement) => statement,
        Err((code, message)) => return fail_statement(state, stream, code, &message).await,
    };
    let tx = state.current_tx();
    let me = state.principal.name.clone();
    let admin = state.principal.may_administer();
    let rows = match privileges::load_shared(database, tx).await {
        Ok(rows) => rows,
        Err(e) => return fail_statement(state, stream, "XX000", &e).await,
    };
    let fail = |code: &'static str, message: String| (code, message);
    let result: Result<&'static str, (&'static str, String)> = async {
        match statement {
            PrivilegeStatement::Grant { privileges: privs, target, grantees, grantable } => {
                let grantees: Vec<String> = grantees.into_iter().map(|g| named_role(state, g)).collect();
                let Some(Resolved { keys: tables, valid, label }) = resolve_target(database, target, tx).await? else {
                    return Ok("GRANT");
                };
                let rows = of_the_objects(database, rows.clone(), &tables, tx).await?;
                let privs = privileges::privileges_for(privs, valid)
                    .map_err(|p| privileges::not_taken(&p, label))?;
                for grantee in &grantees {
                    if !role_exists(database, grantee, tx).await {
                        return Err(fail("42704", format!("role \"{grantee}\" does not exist")));
                    }
                }
                if grantable && grantees.iter().any(|g| g == "public") {
                    return Err(fail("0LP01", "grant options can only be granted to roles".to_string()));
                }
                // PostgreSQL answers a role that holds no grant option on the
                // schema with a warning and changes nothing; so does this.
                if matches!(label, "schema" | "database")
                    && !admin
                    && tables.iter().any(|(key, _)| privs.iter().any(|p| !privileges::may_grant(&rows, &me, key, p)))
                {
                    warn_of_none("01007", "no privileges were granted", &tables);
                    return Ok("GRANT");
                }
                if label == "function" && !admin && may_only_call(&rows, &me, &tables) {
                    warn_of_none("01007", "no privileges were granted", &tables);
                    return Ok("GRANT");
                }
                for (table, shown) in &tables {
                    let grantor = grantor_of(&rows, &me, admin, table);
                    for p in &privs {
                        if !admin && !may_grant(database, &rows, &me, table, label, privileges::column_privilege(p).map_or(p.as_str(), |(base, _)| base)) {
                            return Err(fail("42501", format!("permission denied for {label} {shown}")));
                        }
                        if let Some((base, columns)) = privileges::column_privilege(p) {
                            if label != "table" {
                                return Err(fail("0LP01", format!("column privileges are for tables, not a {label}")));
                            }
                            if !admin && !privileges::may_grant(&rows, &me, table, base) {
                                return Err(fail("42501", format!("permission denied for {label} {shown}")));
                            }
                            for column in columns {
                                if !column_exists(database, table, column, tx).await {
                                    return Err(fail("42703", format!("column \"{column}\" of relation \"{shown}\" does not exist")));
                                }
                                for grantee in &grantees {
                                    let row = AclRow { relation: table.clone(), grantee: grantee.clone(), privilege: privileges::column_key(base, column), grantor: grantor.clone(), grantable };
                                    privileges::put(database, &row, tx).await.map_err(|e| fail("XX000", e))?;
                                }
                            }
                            continue;
                        }
                        for grantee in &grantees {
                            // PUBLIC's EXECUTE is the default: granting it
                            // back takes the marker away.
                            if p == "EXECUTE" && grantee == "public" {
                                set_companion(database, table, "public", privileges::NOEXECUTE, false, &me, tx).await?;
                                continue;
                            }
                            // PUBLIC's CREATE on the schema is the default
                            // too: granting it back takes the marker away.
                            if label == "schema" && grantee == "public" {
                                if p == "CREATE" {
                                    set_companion(database, table, "public", privileges::NOCREATE, false, &me, tx).await?;
                                }
                                continue;
                            }
                            // PUBLIC's CONNECT and TEMPORARY on the database
                            // are its default: granting one back takes its
                            // marker away.
                            if label == "database" && grantee == "public" && p != "CREATE" {
                                let marker = if p == "CONNECT" { privileges::NOCONNECT } else { privileges::NOTEMP };
                                set_companion(database, table, "public", marker, false, &me, tx).await?;
                                continue;
                            }
                            // Given back to the owner: the marker goes.
                            if label == "table" && privileges::owner_of(&rows, table) == Some(grantee.as_str()) {
                                set_companion(database, table, "public", &privileges::given_up(p), false, &me, tx).await?;
                                continue;
                            }
                            let row = AclRow { relation: table.clone(), grantee: grantee.clone(), privilege: p.clone(), grantor: grantor.clone(), grantable };
                            privileges::put(database, &row, tx).await.map_err(|e| fail("XX000", e))?;
                        }
                    }
                }
                settle_routines(database, &tables, tx).await?;
                Ok("GRANT")
            }
            PrivilegeStatement::Revoke { privileges: privs, target, grantees, grant_option_only, cascade } => {
                let grantees: Vec<String> = grantees.into_iter().map(|g| named_role(state, g)).collect();
                let Some(Resolved { keys: tables, valid, label }) = resolve_target(database, target, tx).await? else {
                    return Ok("REVOKE");
                };
                let rows = of_the_objects(database, rows.clone(), &tables, tx).await?;
                let privs = privileges::privileges_for(privs, valid)
                    .map_err(|p| privileges::not_taken(&p, label))?;
                for grantee in &grantees {
                    must_be_role(database, &rows, &me, grantee, tx).await?;
                }
                // PostgreSQL answers a role that holds no grant option on the
                // schema with a warning and changes nothing; so does this.
                if matches!(label, "schema" | "database")
                    && !admin
                    && tables.iter().any(|(key, _)| privs.iter().any(|p| !privileges::may_grant(&rows, &me, key, p)))
                {
                    warn_of_none("01006", "no privileges could be revoked", &tables);
                    return Ok("REVOKE");
                }
                if label == "function" && !admin && may_only_call(&rows, &me, &tables) {
                    warn_of_none("01006", "no privileges could be revoked", &tables);
                    return Ok("REVOKE");
                }
                for (table, shown) in &tables {
                    for p in &privs {
                        if !admin && !may_grant(database, &rows, &me, table, label, privileges::column_privilege(p).map_or(p.as_str(), |(base, _)| base)) {
                            return Err(fail("42501", format!("permission denied for {label} {shown}")));
                        }
                        if let Some((base, columns)) = privileges::column_privilege(p) {
                            for column in columns {
                                for grantee in &grantees {
                                    let filter = format!(
                                        "relation = {} AND grantee = {} AND privilege = {}",
                                        crate::auth::quote(table),
                                        crate::auth::quote(grantee),
                                        crate::auth::quote(&privileges::column_key(base, column))
                                    );
                                    privileges::delete_where(database, &filter, tx).await.map_err(|e| fail("XX000", e))?;
                                }
                            }
                            continue;
                        }
                        for grantee in &grantees {
                            if p == "EXECUTE" && grantee == "public" && !grant_option_only {
                                set_companion(database, table, "public", privileges::NOEXECUTE, true, &me, tx).await?;
                                continue;
                            }
                            if label == "schema" && grantee == "public" {
                                if p == "CREATE" && !grant_option_only {
                                    set_companion(database, table, "public", privileges::NOCREATE, true, &me, tx).await?;
                                }
                                continue;
                            }
                            if label == "database" && grantee == "public" && p != "CREATE" {
                                if !grant_option_only {
                                    let marker = if p == "CONNECT" { privileges::NOCONNECT } else { privileges::NOTEMP };
                                    set_companion(database, table, "public", marker, true, &me, tx).await?;
                                }
                                continue;
                            }
                            // The owner's needs no row: a marker takes it
                            // away. It may still grant it, so what it granted
                            // to others stays.
                            if label == "table" && privileges::owner_of(&rows, table) == Some(grantee.as_str()) {
                                if !grant_option_only {
                                    set_companion(database, table, grantee, p, false, &me, tx).await?;
                                    set_companion(database, table, "public", &privileges::given_up(p), true, &me, tx).await?;
                                }
                                continue;
                            }
                            let existing = rows.iter().find(|r| r.relation == *table && r.grantee == *grantee && r.privilege == *p);
                            // What the grantee passed on with its grant
                            // option goes with it, or stops the REVOKE.
                            let dependents = privileges::dependent_grants(&rows, table, p, grantee);
                            if existing.is_some() && !dependents.is_empty() {
                                if !cascade {
                                    return Err(fail(
                                        "2BP01",
                                        format!(
                                            "dependent privileges exist: {grantee} granted {p} on {shown} to {}; use CASCADE to revoke them too",
                                            dependents.join(", ")
                                        ),
                                    ));
                                }
                                for d in &dependents {
                                    let filter = format!(
                                        "relation = {} AND grantee = {} AND privilege = {}",
                                        crate::auth::quote(table),
                                        crate::auth::quote(d),
                                        crate::auth::quote(p)
                                    );
                                    privileges::delete_where(database, &filter, tx).await.map_err(|e| fail("XX000", e))?;
                                }
                            }
                            match (existing, grant_option_only) {
                                (Some(row), true) => {
                                    let mut row = row.clone();
                                    row.grantable = false;
                                    privileges::put(database, &row, tx).await.map_err(|e| fail("XX000", e))?;
                                }
                                (Some(_), false) => {
                                    let filter = format!(
                                        "relation = {} AND grantee = {} AND privilege = {}",
                                        crate::auth::quote(table),
                                        crate::auth::quote(grantee),
                                        crate::auth::quote(p)
                                    );
                                    privileges::delete_where(database, &filter, tx).await.map_err(|e| fail("XX000", e))?;
                                }
                                (None, _) => {}
                            }
                        }
                    }
                }
                settle_routines(database, &tables, tx).await?;
                Ok("REVOKE")
            }
            PrivilegeStatement::GrantRole { roles, members, admin: with_admin, inherit, set } => {
                for name in roles.iter().chain(&members) {
                    if name == "public" || !role_exists(database, name, tx).await {
                        return Err(fail("42704", format!("role \"{name}\" does not exist")));
                    }
                }
                may_manage_membership(database, &rows, &me, admin, &roles, "grant", tx).await?;
                for role in &roles {
                    let relation = format!("@role:{role}");
                    for member in &members {
                        if privileges::roles_of(&rows, role).contains(member) || privileges::settable_roles(&rows, role).contains(member) {
                            return Err(fail("0LP01", format!("role \"{member}\" is a member of role \"{role}\"")));
                        }
                        // Granted again without ADMIN, a membership keeps the
                        // ADMIN option it had, as in PostgreSQL.
                        let had_admin = rows.iter().any(|r| r.privilege == "MEMBER" && r.relation == relation && r.grantee == *member && r.grantable);
                        let row = AclRow { relation: relation.clone(), grantee: member.clone(), privilege: "MEMBER".into(), grantor: me.clone(), grantable: with_admin || had_admin };
                        privileges::put(database, &row, tx).await.map_err(|e| fail("XX000", e))?;
                        for (option, companion) in [(inherit, privileges::NOINHERIT), (set, privileges::NOSET)] {
                            if let Some(on) = option {
                                set_companion(database, &relation, member, companion, !on, &me, tx).await?;
                            }
                        }
                    }
                }
                Ok("GRANT ROLE")
            }
            PrivilegeStatement::RevokeRole { roles, members, option } => {
                for name in roles.iter().chain(&members) {
                    must_be_role(database, &rows, &me, name, tx).await?;
                }
                may_manage_membership(database, &rows, &me, admin, &roles, "revoke", tx).await?;
                for role in &roles {
                    let relation = format!("@role:{role}");
                    for member in &members {
                        match option {
                            None => {
                                let filter = format!(
                                    "relation = {} AND grantee = {} AND (privilege = 'MEMBER' OR privilege = {} OR privilege = {})",
                                    crate::auth::quote(&relation),
                                    crate::auth::quote(member),
                                    crate::auth::quote(privileges::NOINHERIT),
                                    crate::auth::quote(privileges::NOSET),
                                );
                                privileges::delete_where(database, &filter, tx).await.map_err(|e| fail("XX000", e))?;
                            }
                            Some(privileges::MembershipOption::Admin) => {
                                if let Some(r) = rows.iter().find(|r| r.privilege == "MEMBER" && r.relation == relation && r.grantee == *member) {
                                    let row = AclRow { grantable: false, ..r.clone() };
                                    privileges::put(database, &row, tx).await.map_err(|e| fail("XX000", e))?;
                                }
                            }
                            Some(privileges::MembershipOption::Inherit) => {
                                set_companion(database, &relation, member, privileges::NOINHERIT, true, &me, tx).await?;
                            }
                            Some(privileges::MembershipOption::Set) => {
                                set_companion(database, &relation, member, privileges::NOSET, true, &me, tx).await?;
                            }
                        }
                    }
                }
                Ok("REVOKE ROLE")
            }
            PrivilegeStatement::DefaultPrivileges { for_role, in_schema, grant, privileges: privs, grantees, kind, grant_option } => {
                let role = for_role.unwrap_or_else(|| me.clone());
                if !admin && role != me {
                    return Err(fail("42501", "permission denied to change default privileges".to_string()));
                }
                if kind == privileges::DefaultKind::Other {
                    return Ok("ALTER DEFAULT PRIVILEGES");
                }
                let relation = if in_schema { kind.relation_in_schema(&role) } else { kind.relation(&role) };
                for grantee in grantees.iter().chain(std::iter::once(&role)) {
                    must_be_role(database, &rows, &me, grantee, tx).await?;
                }
                for grantee in &grantees {
                    for p in &privs {
                        // PUBLIC's EXECUTE: the default is to have it, so
                        // a REVOKE is a marker the creation copies. (One in a
                        // schema takes back what was granted there.)
                        if p == "EXECUTE" && grantee == "public" && !in_schema {
                            if grant_option {
                                if grant {
                                    return Err(fail("0LP01", "grant options can only be granted to roles".to_string()));
                                }
                                continue;
                            }
                            set_companion(database, &relation, "public", privileges::NOEXECUTE, !grant, &role, tx).await?;
                            continue;
                        }
                        let held = rows.iter().find(|r| r.relation == relation && r.grantee == *grantee && r.privilege == *p);
                        if grant && grant_option && grantee == "public" {
                            return Err(fail("0LP01", "grant options can only be granted to roles".to_string()));
                        }
                        // Taking back the option alone leaves the privilege.
                        if !grant && grant_option && held.is_none() {
                            continue;
                        }
                        if grant || grant_option {
                            let grantable = grant && (grant_option || held.is_some_and(|r| r.grantable));
                            let row = AclRow { relation: relation.clone(), grantee: grantee.clone(), privilege: p.clone(), grantor: role.clone(), grantable };
                            privileges::put(database, &row, tx).await.map_err(|e| fail("XX000", e))?;
                        } else {
                            let filter = format!(
                                "relation = {} AND grantee = {} AND privilege = {}",
                                crate::auth::quote(&relation),
                                crate::auth::quote(grantee),
                                crate::auth::quote(p)
                            );
                            privileges::delete_where(database, &filter, tx).await.map_err(|e| fail("XX000", e))?;
                        }
                    }
                }
                Ok("ALTER DEFAULT PRIVILEGES")
            }
            PrivilegeStatement::OwnerTo { mut relation, owner, tag } => {
                let owner = named_role(state, owner);
                // A database keeps its owner in its own ACL.
                let of_database = match relation.strip_prefix(privileges::DATABASE_KEY).and_then(|r| r.strip_prefix(':')) {
                    Some(name) if name != database.name => {
                        return Err(fail("0A000", format!("the owner of database \"{name}\" is changed connected to it")));
                    }
                    Some(_) => true,
                    None => false,
                };
                if of_database {
                    relation = privileges::DATABASE_KEY.to_string();
                }
                let broker_object = broker_object_exists(database, &relation);
                // `topic orders`, `exchange events`, or `table t`.
                let schema = relation == privileges::SCHEMA_KEY;
                // Found by `alter_objects`, or among the collations, which
                // send it here.
                let routine = matches!(tag, "ALTER FUNCTION" | "ALTER PROCEDURE" | "ALTER ROUTINE" | "ALTER COLLATION");
                let shown = match relation.strip_prefix('@').and_then(|k| k.split_once(':')) {
                    Some((kind, name)) if broker_object.is_some() || schema || routine => format!("{kind} {name}"),
                    _ if of_database => format!("database {}", database.name),
                    _ => format!("table {relation}"),
                };
                if broker_object == Some(false) {
                    return Err(fail("42704", format!("{shown} does not exist")));
                }
                if broker_object.is_none() && !schema && !of_database && !routine && !relation_exists(database, &relation, tx).await {
                    return Err(fail("42P01", format!("relation \"{relation}\" does not exist")));
                }
                // The session's own role is there, though the catalogue may
                // not list it (a database without roles).
                if (owner != me && !role_exists(database, &owner, tx).await) || owner == "public" {
                    return Err(fail("42704", format!("role \"{owner}\" does not exist")));
                }
                // The owner's, or a superuser's: a relation with no owner
                // is nobody's to give away. And, as PostgreSQL asks, only to a
                // role the giver acts as.
                if !admin {
                    if !privileges::owns(&rows, &me, &relation) {
                        return Err(fail("42501", format!("must be owner of {shown}")));
                    }
                    if !privileges::roles_of(&rows, &me).iter().any(|r| *r == owner) {
                        return Err(fail("42501", format!("must be able to SET ROLE \"{owner}\"")));
                    }
                }
                let filter = format!("relation = {} AND privilege = 'OWNER'", crate::auth::quote(&relation));
                privileges::delete_where(database, &filter, tx).await.map_err(|e| fail("XX000", e))?;
                privileges::follow_owner(database, &rows, &relation, &owner, tx).await.map_err(|e| fail("XX000", e))?;
                let row = AclRow { relation, grantee: owner, privilege: "OWNER".into(), grantor: me.clone(), grantable: false };
                let moved = row.relation.clone();
                privileges::put(database, &row, tx).await.map_err(|e| fail("XX000", e))?;
                routine_rights::settle_key(database, &moved, tx).await.map_err(|e| fail("XX000", e))?;
                // A table's owned sequences go with it, as in PostgreSQL: a
                // serial column's, and any `OWNED BY` one of its columns.
                if broker_object.is_none() && !schema && tag == "ALTER TABLE" {
                    use crate::core::rql::sequence_catalog;
                    let of_table = |t: &str| t.rsplit('.').next().unwrap_or(t).trim_matches('"').eq_ignore_ascii_case(&moved);
                    let explicit = Box::pin(sequence_catalog::load(database, None, tx)).await.unwrap_or_default();
                    let mut sequences: Vec<String> = explicit
                        .iter()
                        .filter(|d| d.owned_by.rsplit_once('.').is_some_and(|(t, _)| of_table(t)))
                        .map(|d| d.name.clone())
                        .collect();
                    // A serial column's has no catalogue row: it is known by
                    // its name, `<table>_<column>_seq`. One a default merely
                    // names (`DEFAULT nextval('s')`) is not owned and stays.
                    let prefix = format!("{}_", moved.to_lowercase());
                    sequences.extend(
                        sequence_catalog::implicit_sequences(database)
                            .into_iter()
                            .filter(|(s, t, _)| {
                                of_table(t)
                                    && s.starts_with(&prefix)
                                    && s.ends_with("_seq")
                                    && !explicit.iter().any(|d| d.name.eq_ignore_ascii_case(s))
                            })
                            .map(|(s, _, _)| s),
                    );
                    sequences.sort();
                    sequences.dedup();
                    for sequence in sequences {
                        let sequence = sequence.to_lowercase();
                        let filter = format!("relation = {} AND privilege = 'OWNER'", crate::auth::quote(&sequence));
                        privileges::delete_where(database, &filter, tx).await.map_err(|e| fail("XX000", e))?;
                        privileges::follow_owner(database, &rows, &sequence, &row.grantee, tx).await.map_err(|e| fail("XX000", e))?;
                        let row = AclRow {
                            relation: sequence,
                            grantee: row.grantee.clone(),
                            privilege: "OWNER".into(),
                            grantor: me.clone(),
                            grantable: false,
                        };
                        privileges::put(database, &row, tx).await.map_err(|e| fail("XX000", e))?;
                    }
                }
                Ok(match broker_object {
                    None if schema => "ALTER SCHEMA",
                    Some(_) if shown.starts_with("exchange") => "ALTER EXCHANGE",
                    Some(_) => "ALTER TOPIC",
                    None => tag,
                })
            }
            PrivilegeStatement::ReassignOwned { from, to } => {
                let (from, to) = (from.into_iter().map(|r| named_role(state, r)).collect::<Vec<_>>(), named_role(state, to));
                for role in from.iter().chain(std::iter::once(&to)) {
                    must_be_role(database, &rows, &me, role, tx).await?;
                }
                // As PostgreSQL asks: the giver acts as every role named.
                let mine = privileges::settable_roles(&rows, &me);
                for r in from.iter().chain(std::iter::once(&to)) {
                    if !admin && !mine.iter().any(|m| m == r) {
                        return Err(fail("42501", format!("permission denied to reassign objects: must be able to SET ROLE \"{r}\"")));
                    }
                }
                let owned: Vec<AclRow> =
                    rows.iter().filter(|r| r.privilege == "OWNER" && from.contains(&r.grantee)).cloned().collect();
                for r in owned {
                    let filter = format!("relation = {} AND privilege = 'OWNER'", crate::auth::quote(&r.relation));
                    privileges::delete_where(database, &filter, tx).await.map_err(|e| fail("XX000", e))?;
                    privileges::follow_owner(database, &rows, &r.relation, &to, tx).await.map_err(|e| fail("XX000", e))?;
                    let row = AclRow { relation: r.relation, grantee: to.clone(), privilege: "OWNER".into(), grantor: me.clone(), grantable: false };
                    privileges::put(database, &row, tx).await.map_err(|e| fail("XX000", e))?;
                }
                Ok("REASSIGN OWNED")
            }
            PrivilegeStatement::DropOwned { roles } => {
                for role in &roles {
                    must_be_role(database, &rows, &me, role, tx).await?;
                }
                let mine = privileges::settable_roles(&rows, &me);
                for r in &roles {
                    if !admin && !mine.iter().any(|m| m == r) {
                        return Err(fail("42501", format!("permission denied to drop objects: must be able to SET ROLE \"{r}\"")));
                    }
                }
                let owned: Vec<&str> = rows
                    .iter()
                    .filter(|r| r.privilege == "OWNER" && roles.contains(&r.grantee))
                    .map(|r| r.relation.as_str())
                    .take(10)
                    .collect();
                if !owned.is_empty() {
                    return Err(fail(
                        "2BP01",
                        format!(
                            "DROP OWNED here revokes privileges only, and {} still own {}: REASSIGN OWNED or drop them first",
                            roles.join(", "),
                            owned.join(", ")
                        ),
                    ));
                }
                for r in &roles {
                    let filter = format!(
                        "grantee = {} AND privilege <> 'OWNER' AND relation <> {}",
                        crate::auth::quote(r),
                        crate::auth::quote(crate::auth::ROLE_ATTR_RELATION)
                    );
                    privileges::delete_where(database, &filter, tx).await.map_err(|e| fail("XX000", e))?;
                    for relation in privileges::default_relations(r) {
                        let defaults = format!("relation = {}", crate::auth::quote(&relation));
                        privileges::delete_where(database, &defaults, tx).await.map_err(|e| fail("XX000", e))?;
                    }
                    // Out of the policies that name it, as PostgreSQL does.
                    crate::core::rql::policies::forget_role(database, r, tx).await.map_err(|e| fail("XX000", e))?;
                }
                Ok("DROP OWNED")
            }
        }
    }
    .await;
    match result {
        Ok(tag) => send_command_complete(stream, tag).await,
        Err((code, message)) => fail_statement(state, stream, code, &message).await,
    }
}

/// The refusal for a non-superuser's statement that names a relation it
/// holds no privilege on; `None` when it may run. Read off the statement as
/// written, views unexpanded, so a view's own privileges decide (its query
/// runs with its owner's, as in PostgreSQL).
///
/// Fails closed: an ACL that cannot be read refuses, and a relation with no
/// owner is nobody's but a superuser's (`privileges::allows`). A name that is
/// no relation (a CTE's, an alias) needs nothing, and the engine's own
/// relations are not asked about (`privileges::engine_relation`): the
/// catalogue guard keeps clients off its catalogues before this.
pub(super) async fn check(database: &Arc<Database>, state: &SessionState, stmt: &str) -> Option<(&'static str, String)> {
    // A drop that will be refused takes nothing of the table's with it, and
    // this is asked before its grants and policies go.
    let not_open = || {
        let refusal = database.unopened_drop_refusal(stmt, state.transaction.is_some())?;
        Some(("55000", refusal))
    };
    if state.principal.may_administer() {
        return not_open();
    }
    // What this session made for itself is its own, though the catalogue has
    // no owner for it.
    let own: Vec<&str> = state.own_tables.iter().chain(state.temp_tables.iter().filter(|t| !t.view).map(|t| &t.real)).map(String::as_str).collect();
    let merged = state.merge_target.as_deref();
    let asks = Asks { asked: &state.policy_reads, own: &own, engines: !state.role_rights(), reader: None, merged };
    let refused = check_reading(database, state.principal.name.as_str(), state.current_tx(), stmt, &asks).await;
    refused.or_else(not_open)
}

/// The refusal of a `CREATE` or an `ALTER` with a foreign key to a table of
/// which `me` has no `REFERENCES`: on the table, or on each column the key
/// names. A table that is not there is the engine's to report, and one the
/// statement makes is its maker's. (A foreign key tells who writes the row
/// whether the other table has it, and holds that table's rows.)
async fn references_refusal(database: &Arc<Database>, rows: &[AclRow], me: &str, stmt: &str, tx: Option<TxId>) -> Option<(&'static str, String)> {
    use crate::core::rql::lock_set::{Tok, column_key, is_kw, tokens_spanned};
    use crate::core::sql_scan::{contains_ignore_ascii_case, starts_with_keyword};
    if !["CREATE", "ALTER"].iter().any(|verb| starts_with_keyword(stmt.trim_start(), verb)) || !contains_ignore_ascii_case(stmt, b"REFERENCES") {
        return None;
    }
    if makes_nothing(database, stmt) {
        return None;
    }
    let toks = tokens_spanned(stmt).0;
    let word = |i: usize| match toks.get(i) {
        Some(Tok::Word { text, quoted }) => Some((*text, *quoted)),
        _ => None,
    };
    for at in (0..toks.len()).filter(|at| is_kw(&toks[*at], "REFERENCES")) {
        let mut i = at + 1;
        while toks.get(i + 1) == Some(&Tok::Punct('.')) {
            i += 2;
        }
        let Some((text, quoted)) = word(i) else { continue };
        // As the engine finds it: as written, else folded.
        let folded = column_key(text, quoted);
        let written = if quoted { folded.clone() } else { text.to_string() };
        let name = if relation_exists(database, &written, tx).await {
            written
        } else if relation_exists(database, &folded, tx).await {
            folded
        } else {
            continue;
        };
        if privileges::engine_relation(rows, &name) || privileges::allows(rows, me, &name, "REFERENCES") {
            continue;
        }
        let mut columns = Vec::new();
        if toks.get(i + 1) == Some(&Tok::Punct('(')) {
            columns.extend(((i + 2)..toks.len()).take_while(|n| toks[*n] != Tok::Punct(')')).filter_map(word).map(|(c, q)| column_key(c, q)));
        } else if let Some(view) = database.schema_view(&name) {
            columns.extend(crate::core::rql::unique_key::primary_key_of(view.schema()).into_iter().flat_map(|key| key.columns));
        }
        let granted = privileges::granted_columns(rows, me, &name, "REFERENCES");
        if columns.is_empty() || !columns.iter().all(|c| granted.iter().any(|g| g.eq_ignore_ascii_case(c))) {
            return Some(("42501", format!("permission denied for table {name}")));
        }
    }
    None
}

/// What [`check_reading`] is told of a statement besides its text.
struct Asks<'a> {
    /// The relations a row security policy put in the statement, whose reads
    /// were asked for when it did.
    asked: &'a std::collections::HashSet<String>,
    /// Tables that are the role's besides those the catalogue says are.
    own: &'a [&'a str],
    /// The text is the engine's own: what a write of it reads is not the
    /// role's to be asked.
    engines: bool,
    /// Who reads what its views `WITH (security_invoker = true)` read, where
    /// that is not the role asked; in it `None` for a superuser.
    reader: Option<Option<&'a str>>,
    /// The target of a `MERGE` the text is a step of: what is done with it was
    /// asked by [`merge_refusal`].
    merged: Option<&'a str>,
}

/// What a `MERGE` does with its target, for [`merge_refusal`].
pub(super) struct MergeUse {
    /// Each privilege its clauses need, and the columns they write; an
    /// `INSERT` or `UPDATE` of no named column needs it on one of them.
    pub(super) writes: Vec<(&'static str, Vec<String>)>,
    /// Queries that read together what its expressions read. The first names
    /// the target once more than the `MERGE` reads it.
    pub(super) queries: Vec<String>,
}

/// The refusal of a `MERGE` into `target` by the session's role, asked before
/// a row of it is read: each privilege its clauses need, whether or not a row
/// comes to them, and SELECT on the columns it reads, as in PostgreSQL. Else
/// whether it may read those columns and not the whole: its steps, which read
/// whole rows, are then not to be asked ([`Asks::merged`]).
pub(super) async fn merge_refusal(
    database: &Arc<Database>,
    state: &SessionState,
    target: &str,
    of: &MergeUse,
) -> Result<bool, (&'static str, String)> {
    let me = state.principal.name.as_str();
    if state.principal.may_administer() || !state.role_rights() || state.own_tables.iter().any(|t| t == target) || state.temp_tables.iter().any(|t| !t.view && t.real == target) {
        return Ok(false);
    }
    let tx = state.current_tx();
    let rows = privileges::load_shared(database, tx).await.map_err(|e| privileges::unreadable("privilege", &e))?;
    let denied = || {
        let noun = if database.schema_view(target).is_some() { "table" } else { "view" };
        ("42501", format!("permission denied for {noun} {target}"))
    };
    for (privilege, columns) in &of.writes {
        if privileges::allows(&rows, me, target, privilege) {
            continue;
        }
        let granted = privileges::granted_columns(&rows, me, target, privilege);
        if *privilege == "DELETE" || granted.is_empty() || !columns.iter().all(|c| granted.contains(c)) {
            return Err(denied());
        }
    }
    if privileges::allows(&rows, me, target, "SELECT") {
        return Ok(false);
    }
    let granted = privileges::granted_columns(&rows, me, target, "SELECT");
    for (at, query) in of.queries.iter().enumerate() {
        let spaced = crate::core::sql_scan::spaced_identifiers(query);
        let query = spaced.as_deref().unwrap_or(query);
        let named = crate::core::rql::lock_set::relation_references(query).iter().filter(|r| r.name == target).count();
        if named == 0 {
            continue;
        }
        let Some(read) = reads_of(database, tx, target, query).await else { return Err(denied()) };
        // One that is read for no column needs a right to any; so does the
        // target of a MERGE that writes nothing.
        let any = named > usize::from(at == 0) || of.writes.is_empty();
        if (any && granted.is_empty()) || !read.iter().all(|c| granted.contains(c)) {
            return Err(denied());
        }
    }
    Ok(true)
}

/// [`check`] of the client's table DDL that is run as statements the engine
/// writes for it, which are asked for nothing: before the first of them.
pub(super) async fn rewritten_ddl_refusal(database: &Arc<Database>, state: &SessionState, stmt: &str) -> Option<(&'static str, String)> {
    if state.principal.may_administer() || !state.role_rights() {
        return None;
    }
    let renamed = temp_tables::rewrite_ddl(&state.temp_tables, stmt);
    check(database, state, renamed.as_deref().unwrap_or(stmt)).await
}

/// The refusal of a `LOCK TABLE` of a table the role may not lock, as
/// PostgreSQL asks it: every mode is for the table's owner and a role that
/// may MAINTAIN, UPDATE, DELETE or TRUNCATE it, those an INSERT takes and weaker ones
/// for one that may INSERT too, and the one a SELECT takes for one that may
/// SELECT. A table that is not there is the engine's to report.
pub(super) async fn lock_refusal(database: &Arc<Database>, state: &SessionState, stmt: &str) -> Option<(&'static str, String)> {
    use crate::core::mvcc::table_locks::PgLockMode;
    let stmt = crate::core::sql_scan::after_leading_comments(stmt);
    let Some(Ok(lock)) = crate::core::rql::row_lock::parse_lock_table(stmt) else {
        return None;
    };
    let rows = match privileges::load_shared(database, state.current_tx()).await {
        Ok(rows) => rows,
        Err(e) => return Some(crate::core::rql::privileges::unreadable("privilege", &e.to_string())),
    };
    let me = state.principal.name.as_str();
    let mut enough = vec!["MAINTAIN", "UPDATE", "DELETE", "TRUNCATE"];
    if matches!(lock.mode, PgLockMode::AccessShare | PgLockMode::RowShare | PgLockMode::RowExclusive) {
        enough.push("INSERT");
    }
    if matches!(lock.mode, PgLockMode::AccessShare) {
        enough.push("SELECT");
    }
    for name in &lock.tables {
        // What this session made for itself is its own, though the catalogue
        // has no owner for it.
        let own = state.own_tables.iter().any(|t| t == name) || state.temp_tables.iter().any(|t| !t.view && t.real == *name);
        if own {
            continue;
        }
        // As the engine finds it: as written, else folded.
        let folded = name.to_lowercase();
        let name = if relation_exists(database, name, state.current_tx()).await {
            name.as_str()
        } else if relation_exists(database, &folded, state.current_tx()).await {
            folded.as_str()
        } else {
            continue;
        };
        if !enough.iter().any(|privilege| privileges::allows(&rows, me, name, privilege)) {
            return Some(("42501", format!("permission denied for table {name}")));
        }
    }
    None
}

/// The refusal of a `CREATE` of a schema object by a role that may not
/// create one ([`privileges::may_create`]); `None` for any other statement.
pub(super) async fn schema_create_gate(database: &Arc<Database>, state: &SessionState, stmt: &str) -> Option<(&'static str, String)> {
    let stmt = crate::core::sql_scan::after_leading_comments(stmt);
    if state.principal.may_administer() || state.view_internal || !(creates_schema_object(stmt) || creates_temp_object(stmt)) {
        return None;
    }
    let rows = match privileges::load_shared(database, state.current_tx()).await {
        Ok(rows) => rows,
        Err(e) => return Some(crate::core::rql::privileges::unreadable("privilege", &e.to_string())),
    };
    create_refusal(database, &rows, &state.principal.name, stmt)
}

/// The refusal of `stmt` when it creates what `me` may not: a schema object
/// without CREATE on `public` ([`privileges::may_create`]), a temporary one
/// without TEMPORARY on the database ([`privileges::may_use_database`]).
fn create_refusal(database: &Arc<Database>, rows: &[AclRow], me: &str, stmt: &str) -> Option<(&'static str, String)> {
    if creates_schema_object(stmt) && !privileges::may_create(rows, me) {
        return Some(("42501", "permission denied for schema public".to_string()));
    }
    if creates_temp_object(stmt) && !privileges::may_use_database(rows, me, "TEMPORARY") {
        return Some(("42501", format!("permission denied to create temporary tables in database \"{}\"", database.name)));
    }
    None
}

/// Whether `words`, a statement's in capitals, make a temporary view, which
/// has the name the engine gave it by now.
fn makes_temp_view(words: &[String]) -> bool {
    let name = words.iter().position(|w| w == "VIEW").and_then(|at| words.get(at + 1));
    // (The whole form of it: a view that is kept may begin the same way. The
    // rest of the name may be behind a space.)
    name.and_then(|name| name.strip_prefix('"'))
        .is_some_and(|name| crate::core::rql::temp_views::shown_name(&format!("{}_", name.to_ascii_lowercase())).is_some())
}

/// Whether `words`, as [`makes_temp_view`] has them, make a routine in
/// `pg_temp`, which has the name the engine gave it by now.
fn makes_temp_routine(words: &[String]) -> bool {
    let name = match words {
        [kind, name, ..] if matches!(kind.as_str(), "FUNCTION" | "PROCEDURE") => name.strip_prefix('"'),
        _ => None,
    };
    name.is_some_and(|name| crate::core::rql::temp_views::shown_name(&format!("{}_", name.to_ascii_lowercase())).is_some())
}

/// Whether `stmt` creates a temporary table, view, sequence or routine.
fn creates_temp_object(stmt: &str) -> bool {
    let words: Vec<String> = stmt.split_whitespace().take(6).map(str::to_ascii_uppercase).collect();
    if words.first().map(String::as_str) != Some("CREATE") {
        return false;
    }
    let mut rest = &words[1..];
    if rest.first().map(String::as_str) == Some("OR") {
        rest = rest.get(2..).unwrap_or(&[]);
    }
    if matches!(rest.first().map(String::as_str), Some("GLOBAL" | "LOCAL")) {
        rest = &rest[1..];
    }
    matches!(rest.first().map(String::as_str), Some("TEMP" | "TEMPORARY")) || makes_temp_view(rest) || makes_temp_routine(rest)
}

/// Whether `stmt` creates an object of the schema: a table (not a temporary
/// one), a view, a sequence, a function, a procedure, a type or a domain.
/// An index or a trigger is its table's owner's to make, and is not asked
/// about here.
fn creates_schema_object(stmt: &str) -> bool {
    let words: Vec<String> = stmt.split_whitespace().take(6).map(str::to_ascii_uppercase).collect();
    if words.first().map(String::as_str) != Some("CREATE") {
        return false;
    }
    let mut rest = &words[1..];
    if rest.first().map(String::as_str) == Some("OR") {
        rest = rest.get(2..).unwrap_or(&[]);
    }
    if matches!(rest.first().map(String::as_str), Some("TEMP" | "TEMPORARY")) || makes_temp_view(rest) || makes_temp_routine(rest) {
        return false;
    }
    while matches!(rest.first().map(String::as_str), Some("UNLOGGED" | "GLOBAL" | "LOCAL" | "RECURSIVE" | "MATERIALIZED" | "LEDGER" | "FOREIGN")) {
        rest = &rest[1..];
    }
    matches!(
        rest.first().map(String::as_str),
        Some("TABLE" | "VIEW" | "SEQUENCE" | "FUNCTION" | "PROCEDURE" | "TYPE" | "DOMAIN" | "VAULT" | "AGGREGATE" | "COLLATION")
    )
}

/// [`check`] for `me`, a role that does not administer, in `tx`: the
/// refusal its privileges give `stmt`, or `None` when they allow it. What a
/// native connection asks before it runs a non-superuser's statement on its
/// own path (`NativeSession::checked_on_native_path`).
/// Whether `me` owns the table a `STORAGE MOVE|PLACE TABLE` statement names:
/// a table's owner moves it between the locations and stores its database
/// was given, as a CREATEROLE role does any table.
pub(crate) async fn owns_placed_table(
    database: &Arc<Database>,
    me: &str,
    tx: Option<crate::core::mvcc::transaction::TxId>,
    stmt: &str,
) -> bool {
    // Without storage pools no statement places a table, so nobody owns
    // one such a statement names.
    #[cfg(not(feature = "storage_pools"))]
    {
        let _ = (database, me, tx, stmt);
        false
    }
    #[cfg(feature = "storage_pools")]
    {
        let Some(table) = crate::core::storage::sql::placed_table(stmt) else {
            return false;
        };
        match privileges::load_shared(database, tx).await {
            Ok(rows) => privileges::owns(&rows, me, &table),
            Err(_) => false,
        }
    }
}

pub(crate) async fn check_role(
    database: &Arc<Database>,
    me: &str,
    tx: Option<crate::core::mvcc::transaction::TxId>,
    stmt: &str,
) -> Option<(&'static str, String)> {
    let none = std::collections::HashSet::new();
    check_reading(database, me, tx, stmt, &Asks { asked: &none, own: &[], engines: false, reader: None, merged: None }).await
}

/// [`check_role`] of `stmt`, which `me` reads inside the statement of
/// `reader`, `None` for a superuser.
pub(crate) async fn check_role_read_by(
    database: &Arc<Database>,
    me: &str,
    reader: Option<&str>,
    tx: Option<crate::core::mvcc::transaction::TxId>,
    stmt: &str,
) -> Option<(&'static str, String)> {
    let none = std::collections::HashSet::new();
    check_reading(database, me, tx, stmt, &Asks { asked: &none, own: &[], engines: false, reader: Some(reader), merged: None }).await
}

/// Whether `stmt` is a `CREATE TABLE IF NOT EXISTS` of a table that is there:
/// it takes nothing from another's, and as in PostgreSQL is asked for nothing
/// on it. An application that runs its schema at every start sends these.
pub(super) fn makes_nothing(database: &Database, stmt: &str) -> bool {
    use crate::core::rql::views::{TableDdl, table_ddl};
    let stmt = crate::core::sql_scan::after_leading_comments(stmt);
    !creates_temp_object(stmt)
        && matches!(table_ddl(stmt), Some(TableDdl::Create { name, if_not_exists: true }) if database.has_table(&name))
}

/// [`check_role`], as `asks` says.
async fn check_reading(
    database: &Arc<Database>,
    me: &str,
    tx: Option<crate::core::mvcc::transaction::TxId>,
    stmt: &str,
    asks: &Asks<'_>,
) -> Option<(&'static str, String)> {
    let Asks { asked, own, engines, reader, merged } = *asks;
    // A name the scan below reads otherwise than the parsers do (a space
    // that is not ASCII) would be asked about as no relation at all.
    if !stmt.is_ascii()
        && let Some(problem) = crate::core::rql::lock_set::unclosed(stmt, false)
    {
        return Some(("42601", problem));
    }
    // Its first words decide what is checked below, so a leading note must
    // not hide them.
    let stmt = crate::core::sql_scan::after_leading_comments(stmt);
    // Its quoted names as the catalogue spells them: a statement is asked
    // about as its client wrote it too.
    let spaced = crate::core::sql_scan::spaced_identifiers(stmt);
    let stmt = spaced.as_deref().unwrap_or(stmt);
    // `pg_authid`, as in PostgreSQL, is a superuser's to read.
    if crate::core::sql_scan::contains_ignore_ascii_case(stmt, b"pg_authid")
        && crate::core::rql::lock_set::named_words(stmt)
            .iter()
            .any(|w| !w.alias && w.name.rsplit('.').next().unwrap_or(&w.name).eq_ignore_ascii_case("pg_authid"))
    {
        return Some(("42501", "permission denied for table pg_authid".to_string()));
    }
    let rows = match privileges::load_shared(database, tx).await {
        Ok(rows) => rows,
        Err(e) => return Some(crate::core::rql::privileges::unreadable("privilege", &e.to_string())),
    };
    let with_own: Vec<AclRow>;
    let rows: &[AclRow] = if own.is_empty() {
        &rows
    } else {
        let owned = own.iter().map(|name| AclRow {
            relation: name.to_string(),
            grantee: me.to_string(),
            privilege: "OWNER".into(),
            grantor: me.to_string(),
            grantable: false,
        });
        with_own = rows.iter().cloned().chain(owned).collect();
        &with_own
    };
    // Indexes, triggers and the non-relation objects (roles plan R1).
    if let Some(refusal) = object_ddl_refusal(database, &rows, me, stmt, tx).await {
        return Some(refusal);
    }
    // Creating an object needs CREATE on the schema, which every role has
    // until it is revoked from PUBLIC (`privileges::may_create`).
    if let Some(refusal) = create_refusal(database, &rows, me, stmt) {
        return Some(refusal);
    }
    // DDL in a routine's body, and a view's anywhere, comes as it was written:
    // a name without quotes is asked about as it is kept. (The engine's own
    // text has names as they are stored.)
    let folded = match engines {
        false if ["CREATE", "ALTER", "DROP"].iter().any(|verb| crate::core::sql_scan::starts_with_keyword(stmt.trim_start(), verb)) => {
            crate::core::sql_scan::fold_unquoted_identifiers(stmt)
        }
        _ => std::borrow::Cow::Borrowed(stmt),
    };
    let stmt: &str = &folded;
    // `WITH … CREATE TABLE n AS …`, the form a CREATE TABLE AS with a WITH of
    // its own is moved to: the CREATE stands behind the WITH.
    if let Ok(Some((_, rest))) = crate::core::rql::cte::split_with(stmt)
        && let Some(refusal) = create_refusal(database, &rows, me, crate::core::sql_scan::after_leading_comments(&rest))
    {
        return Some(refusal);
    }
    // Table DDL: the owner's alone. A `CREATE TABLE … AS` reads its query,
    // which is checked below as any read.
    if let Some(ddl) = crate::core::rql::views::table_ddl(stmt) {
        use crate::core::rql::views::TableDdl;
        let names: Vec<String> = match ddl {
            TableDdl::Drop { names, .. } => names,
            TableDdl::Alter { name, .. } => vec![name],
            TableDdl::Create { .. } => Vec::new(),
        };
        let creating = names.is_empty();
        for name in names {
            // One that is not there is the engine's to report (42P01, or
            // nothing for `IF EXISTS`).
            if !relation_exists(database, &name, tx).await {
                continue;
            }
            if !privileges::owns(&rows, me, &name) {
                return Some(("42501", format!("must be owner of table {name}")));
            }
        }
        if !creating {
            return if engines { None } else { references_refusal(database, rows, me, stmt, tx).await };
        }
    }
    if !engines && let Some(refusal) = references_refusal(database, rows, me, stmt, tx).await {
        return Some(refusal);
    }
    let head = stmt.trim_start().split(|c: char| c.is_whitespace()).next().unwrap_or("").to_ascii_uppercase();
    let write = match head.as_str() {
        "INSERT" => "INSERT",
        "UPDATE" => "UPDATE",
        "DELETE" => "DELETE",
        "MERGE" => "UPDATE",
        _ => "SELECT",
    };
    if stmt.get(..8).is_some_and(|w| w.eq_ignore_ascii_case("TRUNCATE")) {
        // Every table it empties, those CASCADE reaches too, as PostgreSQL
        // asks. Read as the statement that runs reads it, comments out; one
        // that does not parse is refused by who runs it.
        let plain = crate::core::rql::lexer_s1::strip_sql_comments(stmt);
        let Some(Ok(truncate)) = crate::core::rql::truncate::parse(&plain) else {
            return None;
        };
        if let Err(e) = crate::core::rql::declared_partitions::know_partitions(database).await {
            return Some(privileges::unreadable("partition", &e));
        }
        let emptied = crate::core::rql::truncate::emptied(database, &truncate);
        for name in &emptied {
            if relation_exists(database, name, tx).await && !privileges::allows(&rows, me, name, "TRUNCATE") {
                return Some(("42501", format!("permission denied for table {name}")));
            }
        }
        if truncate.restart_identity {
            return Box::pin(restart_refusal(database, rows, me, &emptied, tx)).await;
        }
        return None;
    }
    let locked = if locking_read(stmt) { crate::core::rql::lock_set::locked_starts(stmt) } else { Vec::new() };
    for r in crate::core::rql::lock_set::relation_references(stmt) {
        if privileges::engine_relation(rows, &r.name) || !relation_exists(database, &r.name, tx).await {
            continue;
        }
        // What this reference does, from the keyword written before it, so
        // a data-modifying CTE (`WITH d AS (DELETE FROM t …) SELECT …`)
        // needs DELETE on t, not SELECT (roles plan R1).
        let privilege = if !r.is_written() {
            "SELECT"
        } else {
            match written_as(stmt, r.span.start) {
                Some(privilege) => privilege,
                None if write != "SELECT" => write,
                // Written, by words this does not know: every right to
                // write it is asked for.
                None => {
                    if ["INSERT", "UPDATE"].iter().any(|p| !privileges::allows(&rows, me, &r.name, p)) {
                        return Some(("42501", format!("permission denied for table {}", r.name)));
                    }
                    "DELETE"
                }
            }
        };
        if privilege == "SELECT" && asked.contains(&r.name) {
            continue;
        }
        if let Some(allowed) = may_read_sequence(database, rows, me, &r.name).await {
            if !allowed {
                return Some(("42501", format!("permission denied for sequence {}", r.name)));
            }
            continue;
        }
        let merged = merged == Some(r.name.as_str());
        let view = match crate::core::rql::views::lookup(database, &r.name, tx).await {
            Ok(view) => view,
            Err(e) => return Some(crate::core::rql::privileges::unreadable("view", &e.to_string())),
        };
        let noun = if view.is_some() { "view" } else { "table" };
        // A locking read needs UPDATE besides SELECT, as in PostgreSQL: on
        // one column is enough.
        if privilege == "SELECT"
            && !merged
            && locked.contains(&r.span.start)
            && !privileges::allows(&rows, me, &r.name, "UPDATE")
            && privileges::granted_columns(&rows, me, &r.name, "UPDATE").is_empty()
        {
            return Some(("42501", format!("permission denied for {noun} {}", r.name)));
        }
        let reads_asked = !engines && !asked.contains(&r.name);
        // Another front end's INSERT reads back the id its row was given, for
        // what that server tells its client (the last id): the role's own
        // row, so a client that passed for one learns nothing by it. Anything
        // else a write reads is asked of every client, and the id too where
        // it may be that of a row that was there (`DO UPDATE`).
        let own_id = match privilege == "INSERT"
            && crate::core::statement_clock::front_end()
            && set_on_conflict(stmt.get(r.span.end..).unwrap_or("")).is_none()
        {
            true => drawn_column(database, &r.name),
            false => None,
        };
        let refused = if merged {
            false
        } else if privileges::allows(&rows, me, &r.name, privilege) {
            privilege != "SELECT" && reads_asked && {
                let after = stmt.get(r.span.end..).unwrap_or("");
                (privilege == "INSERT" && !may_update_on_conflict(&rows, me, &r.name, after))
                    || (!privileges::allows(&rows, me, &r.name, "SELECT")
                        && !reads_suffice(database, &rows, tx, me, &r.name, stmt, privilege, own_id.as_deref()).await)
            }
        } else {
            !columns_suffice(database, &rows, tx, me, &r, privilege, stmt, reads_asked, own_id.as_deref()).await
        };
        if refused {
            return Some(("42501", format!("permission denied for {noun} {}", r.name)));
        }
        // The functions its `DEFAULT`s call are called by who writes the row.
        if matches!(privilege, "INSERT" | "UPDATE") {
            let taken = defaults_taken(database, &r.name, privilege, stmt.get(r.span.end..).unwrap_or(""));
            if !taken.is_empty()
                && let Some(refusal) = Box::pin(default_refusal(database, me, tx, &taken)).await
            {
                return Some(refusal);
            }
            let rest = stmt.get(r.span.end..).unwrap_or("");
            if let Some(refusal) = expression_refusal(database, rows, me, &r.name, privilege, rest) {
                return Some(refusal);
            }
            if let Some(refusal) = Box::pin(computed_index_refusal(database, rows, me, tx, &r.name, privilege, rest)).await {
                return Some(refusal);
            }
        }
        // What a view reads is read with its owner's rights (PostgreSQL's):
        // the owner must hold them on every relation under it, so revoking
        // them from the owner closes the view too. (Written, it is asked as
        // the write of what is under it: `view_writes`.)
        if let Some(view) = view
            && (privilege == "SELECT" || view.kind != crate::core::rql::views::ViewKind::View)
            && let Some(refusal) = Box::pin(view_owner_refusal(database, &rows, tx, reader.unwrap_or(Some(me)), &view, privilege, 0)).await
        {
            return Some(refusal);
        }
    }
    None
}

/// The refusal of the write `stmt` for a function that a `DEFAULT` of its
/// table calls and `me` may not.
pub(super) async fn defaults_refusal(database: &Arc<Database>, me: &str, tx: Option<TxId>, stmt: &str) -> Option<(&'static str, String)> {
    for r in crate::core::rql::lock_set::relation_references(stmt).into_iter().filter(|r| r.is_written()) {
        let Some(privilege) = written_as(stmt, r.span.start).filter(|p| *p != "DELETE") else { continue };
        let taken = defaults_taken(database, &r.name, privilege, stmt.get(r.span.end..).unwrap_or(""));
        if !taken.is_empty()
            && let Some(refusal) = default_refusal(database, me, tx, &taken).await
        {
            return Some(refusal);
        }
        if crate::core::rql::functions::has_functions(database) {
            let rest = stmt.get(r.span.end..).unwrap_or("");
            let rows = match privileges::load_shared(database, tx).await {
                Ok(rows) => rows,
                Err(e) => return Some(privileges::unreadable("privilege", &e)),
            };
            if let Some(refusal) = expression_refusal(database, &rows, me, &r.name, privilege, rest) {
                return Some(refusal);
            }
            if let Some(refusal) = Box::pin(computed_index_refusal(database, &rows, me, tx, &r.name, privilege, rest)).await {
                return Some(refusal);
            }
        }
    }
    None
}

/// Whether `me` may not call a function that a `CHECK`, a generated column or
/// a unique index of `table` calls for the rows a write gives it: asked of the role
/// that writes, as for a `DEFAULT`, and before a row is there.
fn expression_refusal(database: &Arc<Database>, rows: &[AclRow], me: &str, table: &str, privilege: &str, rest: &str) -> Option<(&'static str, String)> {
    functions_of_expressions(database, table, privilege, rest)
        .into_iter()
        .find(|name| !privileges::may_execute(rows, me, &format!("@function:{name}")))
        .map(|name| ("42501", format!("permission denied for function {}", crate::core::rql::overloads::shown(&name))))
}

/// The `CREATE FUNCTION` functions of [`expression_refusal`]. An `UPDATE`
/// computes a generated column or an index's key when it assigns a column of
/// it; each `CHECK` is tested by any write.
fn functions_of_expressions(database: &Arc<Database>, table: &str, privilege: &str, rest: &str) -> Vec<String> {
    use crate::core::rql::{functions, stored_calls};
    if !functions::has_functions(database) || privilege == "UPDATE" && finds_no_row(rest) {
        return Vec::new();
    }
    let Some(view) = database.schema_view(table) else { return Vec::new() };
    let schema = view.schema();
    let checks = schema.checks.iter().filter(|c| !c.is_deleted).filter_map(|c| c.written.as_deref());
    let computed: Vec<&str> = schema.generated.iter().filter(|g| !g.is_deleted).filter_map(|g| g.written.as_deref()).collect();
    // (Each with the types of the function a call of it means, where several
    // have the name.)
    let called = |text: &str| functions::called_routines(database, &stored_calls::as_meant(database.id, text));
    let mut out: Vec<String> = checks.flat_map(called).collect();
    if !computed.is_empty() {
        let assigned = (privilege == "UPDATE").then(|| assigned_columns(to_its_end(rest)));
        let changed = computed.into_iter().filter(|text| assigned.as_ref().is_none_or(|assigned| names_one_of(text, assigned)));
        out.extend(changed.flat_map(called));
    }
    out
}

/// Whether `text` names one of the columns `assigned`.
fn names_one_of(text: &str, assigned: &[String]) -> bool {
    crate::core::rql::lock_set::named_words(text).iter().any(|w| assigned.iter().any(|a| a.eq_ignore_ascii_case(&w.name)))
}

/// [`expression_refusal`] for the indexes over an expression or a part of the
/// rows, which the table's schema does not have (`rql::declared_indexes`).
async fn computed_index_refusal(
    database: &Arc<Database>,
    rows: &[AclRow],
    me: &str,
    tx: Option<TxId>,
    table: &str,
    privilege: &str,
    rest: &str,
) -> Option<(&'static str, String)> {
    use crate::core::rql::{declared_indexes, functions, overloads, stored_calls};
    if !functions::has_functions(database) || !database.has_table(declared_indexes::DECL_TABLE) || privilege == "UPDATE" && finds_no_row(rest) {
        return None;
    }
    // They are read for each write, so only where some function is kept from `me`.
    let kept_from_me = |r: &AclRow| r.privilege == privileges::NOEXECUTE && r.relation.starts_with("@function:") && !privileges::may_execute(rows, me, &r.relation);
    if !rows.iter().any(kept_from_me) {
        return None;
    }
    let indexes = match declared_indexes::try_load(database, tx).await {
        Ok(indexes) => indexes,
        Err(e) => return Some(privileges::unreadable("index", &e)),
    };
    let assigned = (privilege == "UPDATE").then(|| assigned_columns(to_its_end(rest)));
    // They are kept under the table's own name, whatever its spelling here.
    let kept_as = database.schema_view(table).map(|view| view.schema().name.clone());
    for index in indexes.iter().filter(|index| index.table == table || Some(&index.table) == kept_as.as_ref()) {
        let text = format!("({}) ({})", index.items, index.predicate.as_deref().unwrap_or(""));
        if assigned.as_ref().is_some_and(|assigned| !names_one_of(&text, assigned)) {
            continue;
        }
        if let Some(name) = functions::called_routines(database, &stored_calls::as_meant(database.id, &text)).into_iter().find(|name| !privileges::may_execute(rows, me, &format!("@function:{name}"))) {
            return Some(("42501", format!("permission denied for function {}", overloads::shown(&name))));
        }
    }
    None
}

/// Whether the `UPDATE` that goes on with `rest` says itself that it finds no
/// row ([`update_of_no_row`]).
fn finds_no_row(rest: &str) -> bool {
    use crate::core::rql::join::find_keyword;
    let rest = to_its_end(rest);
    let Some(at) = find_keyword(rest, "WHERE", 0) else { return false };
    let end = find_keyword(rest, "RETURNING", at).unwrap_or(rest.len());
    rest[at + "WHERE".len()..end].trim().trim_end_matches(';').trim_end().eq_ignore_ascii_case("FALSE")
}

/// `stmt`, an `UPDATE` of one table, as one of no row where it finds none and
/// would be refused for a function its rows are judged or computed by:
/// PostgreSQL asks for EXECUTE as the first of them is written. The refusal
/// stands where the rows cannot be looked for (`FROM`, no right to read), and
/// under row-level security, whose policies may show a read fewer rows than an
/// `UPDATE` finds.
pub(super) async fn update_of_no_row(database: &Arc<Database>, state: &mut SessionState, stmt: &str) -> io::Result<Option<String>> {
    use crate::core::rql::join::find_keyword;
    use crate::core::sql_scan::{after_leading_comments, starts_with_keyword};
    if state.principal.may_administer()
        || !state.role_rights()
        || !crate::core::rql::functions::has_functions(database)
        || !starts_with_keyword(after_leading_comments(stmt).trim_start(), "UPDATE")
    {
        return Ok(None);
    }
    let named = crate::core::rql::lock_set::relation_references(stmt);
    let [target] = named.as_slice() else { return Ok(None) };
    let (start, after) = (target.span.start, target.span.end);
    let rest = &stmt[after..];
    let Some(set) = find_keyword(rest, "SET", 0).filter(|_| target.is_written()) else { return Ok(None) };
    let tx = state.current_tx();
    let Ok(rows) = privileges::load_shared(database, tx).await else { return Ok(None) };
    let me = state.principal.name.as_str();
    if expression_refusal(database, &rows, me, &target.name, "UPDATE", rest).is_none()
        && Box::pin(computed_index_refusal(database, &rows, me, tx, &target.name, "UPDATE", rest)).await.is_none()
    {
        return Ok(None);
    }
    if Box::pin(crate::core::rql::policies::governed(database, &rows, &target.name, tx)).await {
        return Ok(None);
    }
    let end = find_keyword(rest, "RETURNING", set).unwrap_or_else(|| rest.trim_end().trim_end_matches(';').len());
    let condition = find_keyword(rest, "WHERE", set).filter(|at| *at < end);
    if find_keyword(rest, "FROM", set).is_some_and(|at| at < condition.unwrap_or(end)) {
        return Ok(None);
    }
    let only = if stmt[..start].trim_end().to_ascii_uppercase().ends_with("ONLY") { "ONLY " } else { "" };
    let from = &stmt[start..after + set];
    let probe = match condition.map(|at| &rest[at + "WHERE".len()..end]) {
        Some(condition) => format!("SELECT 1 FROM {only}{from} WHERE ({condition}\n) LIMIT 1"),
        None => format!("SELECT 1 FROM {only}{from} LIMIT 1"),
    };
    match Box::pin(trigger_exec::query_as_caller(database, state, &probe, &[])).await? {
        Ok(found) if found.rows.is_empty() => {
            Ok(Some(format!("{}\nWHERE FALSE {}", &stmt[..after + condition.unwrap_or(end)], &rest[end..])))
        }
        _ => Ok(None),
    }
}

/// The columns the `SET` list in `rest` assigns.
fn assigned_columns(rest: &str) -> Vec<String> {
    use crate::core::sql_scan::{after_leading_comments, split_top_level};
    let Some(at) = crate::core::rql::join::find_keyword(rest, "SET", 0) else { return Vec::new() };
    let mut out = Vec::new();
    for assignment in split_top_level(&rest[at + "SET".len()..], b',') {
        let Some((target, _)) = assignment.split_once('=') else { continue };
        let target = after_leading_comments(target).trim().trim_start_matches('(').trim_end_matches(')');
        out.extend(target.split(',').map(|t| object_name(t.trim())));
    }
    out
}

/// Whether `me` may not call a function of `taken`, the `DEFAULT`s a write
/// leaves columns to: PostgreSQL asks EXECUTE of the role that writes, not of
/// the one that declared the default.
///
/// The functions of a `CHECK`, a generated column and an expression index are
/// [`expression_refusal`]'s.
async fn default_refusal(
    database: &Arc<Database>,
    me: &str,
    tx: Option<crate::core::mvcc::transaction::TxId>,
    taken: &[String],
) -> Option<(&'static str, String)> {
    for text in taken {
        // Any other error is the write's own to give, as it evaluates it.
        if let Err(("42501", message)) = crate::core::rql::functions::inline_calls(database, text, tx, Some(me), true).await {
            return Some(("42501", message));
        }
        if let Some(refusal) = Box::pin(definer_refusal_of(database, Some(me), tx, text, crate::core::rql::read_as::Temporaries::Unseen)).await {
            return Some(refusal);
        }
    }
    None
}

/// The `DEFAULT`s of `table` that call a `CREATE FUNCTION` function and that
/// a write leaves a column to: `rest` is the statement from the table's name
/// on, `privilege` what it does to it. Empty at once for a table with no such
/// default, whose statement is not read. A `MERGE` is asked by the `INSERT`s
/// and `UPDATE`s its rows are written with (`merge_exec`).
///
/// What cannot be counted (`INSERT INTO t SELECT * …` without a column list)
/// leaves every column to its default: refused where PostgreSQL may allow
/// it, never the other way.
fn defaults_taken(database: &Arc<Database>, table: &str, privilege: &str, rest: &str) -> Vec<String> {
    let Some(view) = database.schema_view(table) else {
        return Vec::new();
    };
    let calling: Vec<(&str, &str)> = view
        .schema()
        .defaults
        .iter()
        .filter(|d| !d.is_deleted)
        .filter_map(|d| d.written.as_deref().map(|written| (d.column.as_str(), written)))
        .collect();
    if calling.is_empty() {
        return Vec::new();
    }
    let columns: Vec<String> = trigger_exec::visible_fields(view.schema()).into_iter().map(|f| f.name).collect();
    let left = columns_left_to_default(privilege, rest, &columns);
    calling.into_iter().filter(|(column, _)| left.iter().any(|l| l == column)).map(|(_, written)| written.to_string()).collect()
}

/// The columns of a table of `columns` a write leaves to their `DEFAULT`, by
/// leaving them out or by the word ([`defaults_taken`]).
fn columns_left_to_default(privilege: &str, rest: &str, columns: &[String]) -> Vec<String> {
    use crate::core::rql::join::find_keyword;
    let rest = to_its_end(rest);
    let mut left = Vec::new();
    if privilege == "INSERT" {
        left_by_insert(rest, columns, &mut left);
    }
    // An UPDATE's, or that of an `ON CONFLICT … DO UPDATE`.
    if let Some(at) = find_keyword(rest, "SET", 0) {
        left_by_set(&rest[at + "SET".len()..], &mut left);
    }
    left
}

/// `rest` up to the parenthesis that closes the `WITH` part it is in.
fn to_its_end(rest: &str) -> &str {
    use crate::core::sql_scan::{skip_comment, skip_quoted};
    let bytes = rest.as_bytes();
    let (mut depth, mut i) = (0usize, 0usize);
    while i < bytes.len() {
        if let Some(end) = skip_comment(bytes, i).or_else(|| skip_quoted(bytes, i)) {
            i = end.max(i + 1);
            continue;
        }
        match bytes[i] {
            b'(' => depth += 1,
            b')' if depth == 0 => return &rest[..i],
            b')' => depth -= 1,
            _ => {}
        }
        i += 1;
    }
    rest
}

/// [`columns_left_to_default`] of `INSERT INTO t` followed by `rest`.
fn left_by_insert(rest: &str, columns: &[String], left: &mut Vec<String>) {
    use crate::core::sql_scan::{after_leading_comments, matching_close, split_top_level, starts_with_keyword};
    let is_query = |text: &str| ["SELECT", "WITH", "VALUES", "TABLE"].iter().any(|k| starts_with_keyword(text, k));
    // Past the first word of `text`.
    let past_word = |text: &str| -> usize { text.find(|c: char| c.is_whitespace() || c == '(').unwrap_or(text.len()) };
    let mut rest = after_leading_comments(rest);
    if starts_with_keyword(rest, "AS") {
        rest = after_leading_comments(&rest["AS".len()..]);
        rest = after_leading_comments(&rest[past_word(rest)..]);
    }
    // The columns it names, or all of them.
    let mut targets = columns.to_vec();
    let mut named = false;
    if rest.starts_with('(')
        && let Some(close) = matching_close(rest, 0)
        && !is_query(after_leading_comments(&rest[1..close]))
    {
        targets = split_top_level(&rest[1..close], b',').into_iter().map(|c| object_name(c.trim())).collect();
        named = true;
        rest = after_leading_comments(&rest[close + 1..]);
    }
    left.extend(columns.iter().filter(|c| !targets.contains(c)).cloned());
    if starts_with_keyword(rest, "OVERRIDING") {
        for _ in 0..3 {
            rest = after_leading_comments(&rest[past_word(rest)..]);
        }
    }
    while rest.starts_with('(') && matching_close(rest, 0).is_some_and(|close| is_query(after_leading_comments(&rest[1..close]))) {
        rest = after_leading_comments(&rest[1..]);
    }
    if starts_with_keyword(rest, "VALUES") {
        rest = after_leading_comments(&rest["VALUES".len()..]);
        while rest.starts_with('(')
            && let Some(close) = matching_close(rest, 0)
        {
            let values = split_top_level(&rest[1..close], b',');
            for (i, target) in targets.iter().enumerate() {
                if values.get(i).is_none_or(|v| after_leading_comments(v).trim_end().eq_ignore_ascii_case("DEFAULT")) && !left.contains(target) {
                    left.push(target.clone());
                }
            }
            rest = after_leading_comments(&rest[close + 1..]);
            let Some(next) = rest.strip_prefix(',') else { break };
            rest = after_leading_comments(next);
        }
        return;
    }
    if named && !starts_with_keyword(rest, "DEFAULT") {
        return;
    }
    // `DEFAULT VALUES`, or a query whose first columns are the table's.
    let given = crate::core::rql::cte::select_list_of(rest)
        .map(|list| split_top_level(list, b','))
        .filter(|list| !list.iter().any(|item| item.trim_end().ends_with('*')))
        .map_or(0, |list| list.len());
    left.extend(targets.into_iter().skip(given));
}

/// The columns the `SET` list that `list` starts with gives `DEFAULT` by the
/// word. What follows the list assigns nothing that way, so its end, which a
/// `CASE WHEN` or `IS DISTINCT FROM` looks like, is not looked for.
fn left_by_set(list: &str, left: &mut Vec<String>) {
    use crate::core::sql_scan::{after_leading_comments, matching_close, split_top_level, starts_with_keyword};
    let is_default = |value: &str| starts_with_keyword(after_leading_comments(value), "DEFAULT");
    for assignment in split_top_level(list, b',') {
        let Some((target, value)) = assignment.split_once('=') else { continue };
        let target = after_leading_comments(target).trim_end();
        // `(a, b) = (1, DEFAULT)`, `(a, b) = ROW(1, DEFAULT)`.
        if let Some(targets) = target.strip_prefix('(') {
            let Some(open) = value.find('(') else { continue };
            let Some(close) = matching_close(value, open) else { continue };
            let values = split_top_level(&value[open + 1..close], b',');
            let targets = targets.trim_end_matches(')').split(',');
            left.extend(targets.zip(values).filter(|(_, v)| is_default(*v)).map(|(t, _)| object_name(t.trim())));
        } else if is_default(value) {
            left.push(object_name(target));
        }
    }
}

/// Whether the table or view `table` has a live column `column`.
async fn column_exists(database: &Arc<Database>, table: &str, column: &str, tx: Option<TxId>) -> bool {
    let of_a_table =
        database.schema_view(table).map(|v| v.schema().fields.iter().any(|f| !f.is_deleted && f.name == column));
    if let Some(found) = of_a_table {
        return found;
    }
    match crate::core::rql::views::lookup(database, table, tx).await {
        Ok(Some(view)) => view.columns.iter().any(|c| stored_name(c) == column),
        _ => false,
    }
}

/// A view's column, whose name the catalogue keeps as it was written, as a
/// table's would be stored (`sql_scan::spaced_identifiers`).
pub(super) fn stored_name(column: &str) -> String {
    crate::core::sql_scan::shown_capitals(column).replace(' ', crate::core::sql_scan::SPACE_IN_NAME)
}

/// Whether `role`'s column grants on the table `r` names cover what `stmt`
/// does with it (R2), for a role without the table-wide `privilege`: a read
/// needs SELECT on each column it reads, and on one of them at least; an
/// INSERT names its columns; an UPDATE's SET targets need UPDATE on each;
/// DELETE has no column form. What a write reads needs SELECT too; where
/// that is not asked (`reads_asked`), UPDATE or INSERT on a column is enough
/// to read it.
#[allow(clippy::too_many_arguments)]
async fn columns_suffice(
    database: &Arc<Database>,
    rows: &[AclRow],
    tx: Option<TxId>,
    role: &str,
    r: &crate::core::rql::lock_set::RelationRef,
    privilege: &str,
    stmt: &str,
    reads_asked: bool,
    own_id: Option<&str>,
) -> bool {
    let table = r.name.as_str();
    let granted = privileges::granted_columns(rows, role, table, privilege);
    if granted.is_empty() || privilege == "DELETE" {
        return false;
    }
    let after = stmt.get(r.span.end..).unwrap_or("");
    // A view's, in the order an INSERT without a list fills them.
    let of_view = match privilege == "INSERT" && database.schema_view(table).is_none() {
        true => crate::core::rql::views::lookup(database, table, tx).await.ok().flatten().map(|view| view.columns),
        false => None,
    };
    let written = match privilege {
        "SELECT" => Some(Vec::new()),
        "INSERT" => insert_targets(database, table, after, of_view),
        "UPDATE" => set_targets(to_its_end(after)),
        _ => None,
    };
    if !written.is_some_and(|w| w.iter().all(|c| granted.contains(c) || crate::core::rql::nullable::is_hidden(c))) {
        return false;
    }
    if privilege == "INSERT" && reads_asked && !may_update_on_conflict(rows, role, table, after) {
        return false;
    }
    if privileges::allows(rows, role, table, "SELECT") {
        return true;
    }
    match reads_of(database, tx, table, stmt).await {
        Some(read) => {
            let selectable = privileges::granted_columns(rows, role, table, "SELECT");
            read.iter().all(|c| {
                selectable.contains(c)
                    || own_id == Some(c.as_str())
                    || (privilege != "SELECT" && (crate::core::rql::nullable::is_hidden(c) || (!reads_asked && granted.contains(c))))
            })
        }
        None => false,
    }
}

/// The column of `table` that a sequence numbers, which a MySQL or SQL Server
/// client is told of after an INSERT (`auto_increment_column`,
/// `identity_column`).
fn drawn_column(database: &Database, table: &str) -> Option<String> {
    let view = database.schema_view(table)?;
    let drawn = |d: &&crate::core::rql::column_default::ColumnDefault| {
        !d.is_deleted && d.expression.trim_start().get(..8).is_some_and(|w| w.eq_ignore_ascii_case("nextval("))
    };
    view.schema().defaults.iter().find(drawn).map(|d| d.column.clone())
}

/// Whether `role`, without SELECT on the whole of `table`, may read what
/// `stmt` reads of it: every column by a grant of its own. A write that
/// reads nothing of its table needs none; the hidden columns the engine
/// keeps in it are not the role's to be asked.
async fn reads_suffice(
    database: &Arc<Database>,
    rows: &[AclRow],
    tx: Option<TxId>,
    role: &str,
    table: &str,
    stmt: &str,
    privilege: &str,
    own_id: Option<&str>,
) -> bool {
    let Some(read) = reads_of(database, tx, table, stmt).await else {
        return false;
    };
    if read.is_empty() && privilege != "SELECT" {
        return true;
    }
    let granted = privileges::granted_columns(rows, role, table, "SELECT");
    !(granted.is_empty() && privilege == "SELECT")
        && read.iter().all(|c| {
            granted.contains(c)
                || own_id == Some(c.as_str())
                || (privilege != "SELECT" && crate::core::rql::nullable::is_hidden(c))
        })
}

/// The columns `stmt` reads of `table` (`rql::column_reads`), every one of
/// them where it names a whole row; `None` where the table's columns are not
/// known.
async fn reads_of(database: &Arc<Database>, tx: Option<TxId>, table: &str, stmt: &str) -> Option<Vec<String>> {
    use crate::core::rql::column_reads::{Reads, reads};
    use crate::core::rql::whole_rows::Column;
    // Names that differ only by case are written with stand-ins by now
    // (`rql::case_marks`); a view's columns are kept as they were written.
    let stmt = &*crate::core::sql_scan::shown_capitals(stmt);
    // A view's columns, which the catalogue keeps with its query.
    let mut views: std::collections::HashMap<String, Vec<String>> = std::collections::HashMap::new();
    if crate::core::rql::views::has_any(database) {
        for r in crate::core::rql::lock_set::relation_references(stmt) {
            if !database.has_table(&r.name)
                && !views.contains_key(&r.name)
                && let Ok(Some(view)) = crate::core::rql::views::lookup(database, &r.name, tx).await
            {
                views.insert(r.name, view.columns);
            }
        }
    }
    let columns_of = |name: &str| -> Option<Vec<Column>> {
        if let Some(view) = database.schema_view(name) {
            return Some(view.schema().fields.iter().filter(|f| !f.is_deleted).map(|f| Column::new(&f.name, false)).collect());
        }
        // (A name's spaces as the statement has them.)
        views.get(name).map(|columns| columns.iter().map(|c| Column::new(&stored_name(c), false)).collect())
    };
    match reads(stmt, table, &columns_of) {
        Reads::Columns(columns) => Some(columns.into_iter().collect()),
        Reads::All => {
            if let Some(view) = database.schema_view(table) {
                let fields = &view.schema().fields;
                return Some(crate::core::rql::nullable::visible_fields(fields).into_iter().map(|f| f.name).collect());
            }
            views.remove(table).map(|columns| columns.iter().map(|c| stored_name(c)).collect())
        }
    }
}

/// The columns the `ON CONFLICT … DO UPDATE` of an INSERT sets, `after` being
/// what follows its table; `None` without one (`DO NOTHING` has no SET).
fn set_on_conflict(after: &str) -> Option<Vec<String>> {
    if !crate::core::sql_scan::contains_ignore_ascii_case(after, b"conflict") {
        return None;
    }
    let after = to_its_end(after);
    let conflict = crate::core::rql::join::find_keyword(after, "CONFLICT", 0)?;
    set_targets(&after[conflict..])
}

/// Whether `role` may do what an `ON CONFLICT … DO UPDATE` in the INSERT
/// into `table`, followed by `after`, does to a row that is there: UPDATE on
/// the table, or on each column it sets.
fn may_update_on_conflict(rows: &[AclRow], role: &str, table: &str, after: &str) -> bool {
    let Some(targets) = set_on_conflict(after) else {
        return true;
    };
    privileges::allows(rows, role, table, "UPDATE") || {
        let granted = privileges::granted_columns(rows, role, table, "UPDATE");
        targets.iter().all(|c| granted.contains(c) || crate::core::rql::nullable::is_hidden(c))
    }
}

/// The columns an `INSERT INTO table` followed by `after` writes: those it
/// names, or as many of the table's as its first `VALUES` row has. `None`
/// when they cannot be told. `of_view` are the columns of a view.
fn insert_targets(database: &Arc<Database>, table: &str, after: &str, of_view: Option<Vec<String>>) -> Option<Vec<String>> {
    use crate::core::sql_scan::{after_leading_comments, matching_close, split_top_level, starts_with_keyword};
    let mut rest = after_leading_comments(after);
    if starts_with_keyword(rest, "AS") {
        rest = after_leading_comments(&rest["AS".len()..]);
        rest = after_leading_comments(&rest[rest.find(|c: char| c.is_whitespace() || c == '(')?..]);
    }
    if rest.starts_with('(') {
        let list = &rest[1..matching_close(rest, 0)?];
        return Some(split_top_level(list, b',').into_iter().map(|c| object_name(c.trim())).collect());
    }
    if !starts_with_keyword(rest, "VALUES") {
        return None;
    }
    let row = after_leading_comments(&rest["VALUES".len()..]);
    if !row.starts_with('(') {
        return None;
    }
    let width = split_top_level(&row[1..matching_close(row, 0)?], b',').len();
    if let Some(columns) = of_view {
        return Some(columns.iter().take(width).map(|c| stored_name(c)).collect());
    }
    let view = database.schema_view(table)?;
    let fields = &view.schema().fields;
    Some(crate::core::rql::nullable::visible_fields(fields).into_iter().map(|f| f.name).take(width).collect())
}

/// The columns of `table` that `stmt` writes, in its one `INSERT` or `UPDATE`
/// of it or in one of its `WITH`; none where that cannot be told.
pub(super) fn written_columns(database: &Arc<Database>, stmt: &str, table: &str) -> Vec<String> {
    let refs = crate::core::rql::lock_set::relation_references(stmt);
    let mut written = refs.iter().filter(|r| r.is_written() && r.name.eq_ignore_ascii_case(table));
    let (Some(r), None) = (written.next(), written.next()) else { return Vec::new() };
    let after = stmt.get(r.span.end..).unwrap_or("");
    let columns = match written_as(stmt, r.span.start) {
        Some("INSERT") => {
            let changed = set_on_conflict(after).unwrap_or_default();
            insert_targets(database, table, after, None).map(|to| to.into_iter().chain(changed).collect())
        }
        // (A `MERGE` writes each row by a statement of its own.)
        Some("UPDATE") if !crate::core::rql::merge::is_merge(crate::core::sql_scan::after_leading_comments(stmt)) => set_targets(to_its_end(after)),
        _ => None,
    };
    columns.unwrap_or_default()
}

/// The columns an UPDATE's SET assigns, `None` when they cannot be read.
fn set_targets(stmt: &str) -> Option<Vec<String>> {
    let at = crate::core::rql::join::find_keyword(stmt, "SET", 0)?;
    let rest = &stmt[at + 3..];
    let end = ["WHERE", "FROM", "RETURNING"]
        .iter()
        .filter_map(|k| crate::core::rql::join::find_keyword(rest, k, 0))
        .min()
        .unwrap_or(rest.len());
    let mut out = Vec::new();
    for assignment in crate::core::sql_scan::split_top_level(&rest[..end], b',') {
        let target = assignment.split('=').next()?.trim();
        // `(a, b) = (…)`.
        if let Some(list) = target.strip_prefix('(') {
            out.extend(list.trim_end_matches(')').split(',').map(|c| object_name(c.trim())));
        } else {
            out.push(object_name(target));
        }
    }
    Some(out)
}

/// The name a DDL word names: unquoted folded, quoted kept, schema and an
/// argument list dropped.
fn object_name(word: &str) -> String {
    let w = word.split('(').next().unwrap_or(word);
    let w = crate::core::sql_scan::last_name_segment(w.trim_end_matches([',', ';']));
    if w.starts_with('"') { w.trim_matches('"').to_string() } else { w.to_ascii_lowercase() }
}

/// Ownership of the objects that are not relations, and of what is built on
/// a table (roles plan R1):
/// - `CREATE INDEX … ON t` and `DROP INDEX`: the table's owner;
/// - `CREATE TRIGGER … ON t`: the table's owner or its TRIGGER privilege;
///   `DROP TRIGGER … ON t`: the owner;
/// - functions, procedures, domains and types: their creator is recorded as
///   owner (`@function:name`, …); only the owner may replace, alter or drop
///   one. One with no owner recorded (made before owners existed) is a
///   superuser's to change, never the first comer's.
/// The ownership gate of a function, procedure, type, domain or trigger
/// statement, which is answered before [`check`] runs (R1): a role that is
/// not a superuser is refused another's object. Without it those statements
/// skipped the check entirely: any role could replace or drop any function.
/// A CREATE records its creator once it has made the object ([`own_new`]).
pub(super) async fn object_ddl_gate(database: &Arc<Database>, state: &SessionState, stmt: &str) -> Option<(&'static str, String)> {
    let stmt = crate::core::sql_scan::after_leading_comments(stmt);
    let head: Vec<String> = stmt.split_whitespace().take(4).map(str::to_ascii_uppercase).collect();
    let kind_at = if head.get(1).is_some_and(|w| w == "OR") { 3 } else { 1 };
    let names_one = matches!(head.first().map(String::as_str), Some("CREATE" | "ALTER" | "DROP"))
        && matches!(head.get(kind_at).map(String::as_str), Some("FUNCTION" | "PROCEDURE" | "TYPE" | "DOMAIN" | "TRIGGER"));
    if !names_one || !state.role_rights() || state.principal.may_administer() {
        return None;
    }
    let tx = state.current_tx();
    let rows = match privileges::load_shared(database, tx).await {
        Ok(rows) => rows,
        Err(e) => return Some(crate::core::rql::privileges::unreadable("privilege", &e.to_string())),
    };
    let refusal = object_ddl_refusal(database, &rows, &state.principal.name, stmt, tx).await;
    // Making one needs CREATE on the schema (`privileges::may_create`).
    refusal.or_else(|| create_refusal(database, &rows, &state.principal.name, stmt))
}

/// The table index `name` is on: a parent's for one made on it, whatever its
/// partitions call theirs, then the table that has it, then one only declared
/// (`declared_indexes`). `None` when there is none, the engine's to report.
pub(super) async fn table_of_index(database: &Arc<Database>, name: &str, tx: Option<TxId>) -> Result<Option<String>, String> {
    use crate::core::rql::{declared_indexes, declared_partitions as dp};
    if database.has_table(dp::PART_TABLE) {
        for row in dp::rows(database, &format!("SELECT name, recipe FROM {} WHERE parent = ''", dp::PART_TABLE), tx).await? {
            let [table, recipe] = row.as_slice() else { continue };
            let made: Vec<String> = serde_json::from_str(recipe).unwrap_or_default();
            if made.iter().any(|step| dp::created_index(step).is_some_and(|i| i.eq_ignore_ascii_case(name))) {
                return Ok(Some(table.clone()));
            }
        }
    }
    if let Some(table) = alter_objects::table_of_index(database, name) {
        return Ok(Some(table));
    }
    let declared = declared_indexes::try_load(database, tx).await?;
    Ok(declared_indexes::resolve(&declared, name).map(|d| d.table.clone()))
}

/// The refusal of a `DROP INDEX` or an `ALTER INDEX` of one on a table that
/// is not `me`'s, as PostgreSQL gives it.
async fn index_refusal(
    database: &Arc<Database>,
    rows: &[AclRow],
    me: &str,
    names: Vec<String>,
    tx: Option<TxId>,
) -> Option<(&'static str, String)> {
    for name in names {
        match table_of_index(database, &name, tx).await {
            Ok(Some(table)) if !privileges::owns(rows, me, &table) => {
                return Some(("42501", format!("must be owner of index {name}")));
            }
            Ok(_) => {}
            Err(e) => return Some(crate::core::rql::privileges::unreadable("index", &e)),
        }
    }
    None
}

/// The refusal of a `TRUNCATE … RESTART IDENTITY` of `tables` by a role that
/// does not own every sequence it restarts: the right to empty a table is
/// none to hand out its ids again.
async fn restart_refusal(
    database: &Arc<Database>,
    rows: &[AclRow],
    me: &str,
    tables: &[String],
    tx: Option<TxId>,
) -> Option<(&'static str, String)> {
    use crate::core::rql::sequence_catalog::{self, owner_table, same_table};
    let explicit = match sequence_catalog::load(database, None, tx).await {
        Ok(defs) => defs,
        Err(e) => return Some(privileges::unreadable("sequence", &e)),
    };
    for table in tables {
        let (table, temporary) = (table.as_str(), !relation_exists(database, table, tx).await);
        if temporary || privileges::engine_relation(rows, table) {
            continue;
        }
        let refused = |name: &str| Some(("42501", format!("must be owner of sequence {name}")));
        for def in &explicit {
            // One with no owner written is its table's owner's.
            let of = if privileges::owner_of(rows, &def.name).is_some() { def.name.as_str() } else { table };
            if owner_table(&def.owned_by).is_some_and(|owner| same_table(owner, table)) && !privileges::owns(rows, me, of) {
                return refused(&def.name);
            }
        }
        // A serial column's own is its table's owner's.
        if !privileges::owns(rows, me, table)
            && let Some(name) = sequence_catalog::of_table(database, table).first()
        {
            return refused(name);
        }
    }
    None
}

/// Makes `sequence`, which the engine made for a column of `table`, that
/// table's owner's.
pub(super) async fn own_with_table(database: &Arc<Database>, state: &SessionState, sequence: &str, table: &str) {
    let tx = state.current_tx();
    let rows = privileges::load_shared(database, tx).await.unwrap_or_default();
    let me = state.principal.name.clone();
    // (A session's temporary table hides another's of its name.)
    let temporary = state.temp_tables.iter().any(|t| t.name == table || t.real == table);
    let owner = privileges::owner_of(&rows, table).filter(|_| !temporary).unwrap_or(&me).to_string();
    let row = AclRow { relation: sequence.to_string(), grantee: owner, privilege: "OWNER".into(), grantor: me, grantable: false };
    if let Err(e) = privileges::put(database, &row, tx).await {
        log::warn!("the owner of \"{sequence}\" could not be recorded: {e}");
    }
}

async fn object_ddl_refusal(
    database: &Arc<Database>,
    rows: &[privileges::AclRow],
    me: &str,
    stmt: &str,
    tx: Option<TxId>,
) -> Option<(&'static str, String)> {
    // Asked of every statement, whose words may be millions.
    let verb = stmt.split_whitespace().next()?;
    if !["CREATE", "ALTER", "DROP"].iter().any(|w| verb.eq_ignore_ascii_case(w)) {
        return None;
    }
    let words: Vec<&str> = stmt.split_whitespace().collect();
    let up: Vec<String> = words.iter().map(|w| w.to_ascii_uppercase()).collect();
    let on_table = || {
        up.iter().position(|w| w == "ON").and_then(|i| {
            let mut j = i + 1;
            if up.get(j).is_some_and(|w| w == "ONLY") {
                j += 1;
            }
            words.get(j).map(|w| object_name(w))
        })
    };
    let first = up.first().map(String::as_str).unwrap_or("");
    let second = up.get(1).map(String::as_str).unwrap_or("");
    let third = up.get(2).map(String::as_str).unwrap_or("");
    let is_index = second == "INDEX" || (second == "UNIQUE" && third == "INDEX");
    if first == "CREATE" && is_index {
        if let Some(t) = on_table()
            && relation_exists(database, &t, tx).await
            && !privileges::owns(rows, me, &t)
        {
            return Some(("42501", format!("must be owner of table {t}")));
        }
        return None;
    }
    if first == "DROP" && second == "INDEX" {
        let names = crate::core::rql::declared_partitions::dropped_indexes(stmt).unwrap_or_default();
        return Box::pin(index_refusal(database, rows, me, names, tx)).await;
    }
    if first == "ALTER" && second == "INDEX" {
        let at = if third == "IF" { 4 } else { 2 };
        let names = words.get(at).map(|w| object_name(w)).into_iter().collect();
        return Box::pin(index_refusal(database, rows, me, names, tx)).await;
    }
    let trigger = second == "TRIGGER" || (second == "OR" && third == "REPLACE" && up.get(3).is_some_and(|w| w == "TRIGGER"));
    if first == "CREATE" && trigger {
        if let Some(t) = on_table()
            && relation_exists(database, &t, tx).await
            && !privileges::owns(rows, me, &t)
            && !privileges::allows(rows, me, &t, "TRIGGER")
        {
            return Some(("42501", format!("permission denied for table {t}")));
        }
        return None;
    }
    if first == "DROP" && second == "TRIGGER" {
        if let Some(t) = on_table()
            && relation_exists(database, &t, tx).await
            && !privileges::owns(rows, me, &t)
        {
            return Some(("42501", format!("must be owner of table {t}")));
        }
        return None;
    }
    // Functions, procedures, domains, types.
    let replace = second == "OR" && third == "REPLACE";
    let kind_at = if replace { 3 } else { 1 };
    let kind = up.get(kind_at).map(String::as_str).unwrap_or("");
    let kind = match kind {
        "FUNCTION" | "PROCEDURE" | "DOMAIN" | "TYPE" => kind.to_ascii_lowercase(),
        _ => return None,
    };
    let is_routine = matches!(kind.as_str(), "function" | "procedure");
    if !matches!(first, "CREATE" | "ALTER" | "DROP") {
        return None;
    }
    let mut at = kind_at + 1;
    if first == "DROP" && up.get(at).is_some_and(|w| w == "IF") && up.get(at + 1).is_some_and(|w| w == "EXISTS") {
        at += 2;
    }
    if first == "DROP" {
        // Every name of the list: each is dropped.
        let list = &stmt[words.get(at)?.as_ptr() as usize - stmt.as_ptr() as usize..];
        return crate::core::sql_scan::split_top_level(list, b',').into_iter().find_map(|item| {
            let item = crate::core::sql_scan::after_leading_comments(item);
            let name = object_name(item.split_whitespace().next().unwrap_or(""));
            let key = if is_routine { routine_rights::key_of(&kind, item) } else { format!("@{kind}:{name}") };
            match privileges::owner_of(rows, &key) {
                Some(_) if privileges::owns(rows, me, &key) => None,
                Some(owner) => Some(("42501", format!("must be owner of {kind} {name} (owned by {owner})"))),
                None => Some(("42501", format!("must be owner of {kind} {name}"))),
            }
        });
    }
    let name = object_name(words.get(at)?);
    let key = match is_routine {
        true => routine_rights::key_of(&kind, &stmt[words.get(at)?.as_ptr() as usize - stmt.as_ptr() as usize..]),
        false => format!("@{kind}:{name}"),
    };
    // A new one is its creator's once it is made ([`own_new`]). Recorded
    // here, a CREATE that failed left the role the owner of a name nobody
    // had, and of what a superuser made under it later.
    if first == "CREATE" {
        let is_type = matches!(kind.as_str(), "type" | "domain");
        // (A type is never replaced: `already exists` is the statement's to say.)
        if is_type || !routine_exists(database, &kind, &name, tx).await {
            return None;
        }
    }
    match privileges::owner_of(rows, &key) {
        Some(_) if privileges::owns(rows, me, &key) => None,
        Some(owner) => Some(("42501", format!("must be owner of {kind} {name} (owned by {owner})"))),
        // One made before owners existed is a superuser's to change.
        None => Some(("42501", format!("must be owner of {kind} {name}"))),
    }
}

/// Whether a function or procedure named `name` exists.
async fn routine_exists(database: &Arc<Database>, kind: &str, name: &str, tx: Option<TxId>) -> bool {
    use crate::core::rql::functions::RoutineKind;
    let wanted = if kind == "procedure" { RoutineKind::Procedure } else { RoutineKind::Function };
    crate::core::rql::functions::load(database, Some(name), tx)
        .await
        .map(|found| found.iter().any(|r| r.kind == wanted))
        // Unreadable: treat as existing, so it is not taken over.
        .unwrap_or(true)
}

/// Makes the session's role the owner of the `kind` (`function`, `type`, …)
/// `name`, which it has just made: whatever was kept under the name is of
/// one that is gone, or of a CREATE that failed on an older release.
pub(super) async fn own_new(database: &Arc<Database>, state: &SessionState, kind: &str, name: &str) -> Result<(), String> {
    if !state.role_rights() {
        return Ok(());
    }
    let tx = state.current_tx();
    let me = &state.principal.name;
    let relation = format!("@{kind}:{name}");
    // (Not the mark of a function that has rows of its own.)
    let of_it = format!("relation = {} AND privilege <> {}", crate::auth::quote(&relation), crate::auth::quote(routine_rights::SIGNED));
    privileges::delete_where(database, &of_it, tx).await?;
    let owner = AclRow {
        relation: relation.clone(),
        grantee: me.clone(),
        privilege: "OWNER".to_string(),
        grantor: me.clone(),
        grantable: false,
    };
    privileges::put(database, &owner, tx).await?;
    // A function or procedure takes its creator's default privileges for
    // functions (R2), PUBLIC's EXECUTE marker among them.
    if kind == "function" || kind == "procedure" {
        let rows = privileges::load_shared(database, tx).await?;
        for d in privileges::DefaultKind::Functions.given_by(me, &rows) {
            let row = AclRow { relation: relation.clone(), grantor: me.clone(), ..d.clone() };
            privileges::put(database, &row, tx).await?;
        }
    }
    Ok(())
}

/// The privilege a write target needs, from the keyword written right
/// before it at byte `at`: `INSERT INTO`, `UPDATE [ONLY]`, `DELETE FROM`,
/// `MERGE INTO`.
fn written_as(stmt: &str, at: usize) -> Option<&'static str> {
    use crate::core::rql::lock_set::{Tok, is_kw, tokens_spanned};
    // By tokens, as the scan that found the target reads them: `(DELETE
    // FROM`, `)UPDATE` and a comment between two words are the keywords too.
    let (tokens, _) = tokens_spanned(stmt.get(..at)?);
    let mut words = tokens.iter().rev().skip_while(|t| **t == Tok::Punct('(') || is_kw(t, "ONLY"));
    let (last, before) = (words.next()?, words.next());
    let after = |keyword: &str| before.is_some_and(|t| is_kw(t, keyword));
    if is_kw(last, "UPDATE") {
        Some("UPDATE")
    } else if is_kw(last, "INTO") && after("INSERT") {
        Some("INSERT")
    } else if is_kw(last, "INTO") && after("MERGE") {
        Some("UPDATE")
    } else if is_kw(last, "FROM") && after("DELETE") {
        Some("DELETE")
    } else {
        None
    }
}

/// Whether `stmt` takes row locks outside quotes and comments: of any
/// strength, as a share lock holds up the table's writers too.
fn locking_read(stmt: &str) -> bool {
    use crate::core::sql_scan::{skip_comment, skip_quoted};
    // Most statements have no `for` at all: no copy, no scan.
    if !crate::core::sql_scan::contains_ignore_ascii_case(stmt, b"for") {
        return false;
    }
    let b = stmt.as_bytes();
    let mut plain = String::with_capacity(stmt.len());
    let mut i = 0;
    while i < b.len() {
        if let Some(end) = skip_comment(b, i).or_else(|| skip_quoted(b, i)) {
            plain.push(' ');
            i = end.max(i + 1);
            continue;
        }
        plain.push(b[i] as char);
        i += 1;
    }
    let up = plain.to_ascii_uppercase();
    let word = |c: char| c.is_alphanumeric() || c == '_';
    // Whether each open parenthesis begins a query: `substring(a FOR share)`
    // is no lock. (A second parenthesis may begin one.)
    let mut queries: Vec<bool> = Vec::new();
    let mut rest = up.as_str();
    while let Some(c) = rest.chars().next() {
        if !word(c) {
            rest = &rest[c.len_utf8()..];
            match c {
                '(' => {
                    let inner = rest.trim_start();
                    let first = &inner[..inner.find(|c| !word(c)).unwrap_or(inner.len())];
                    queries.push(inner.starts_with('(') || matches!(first, "SELECT" | "WITH" | "TABLE" | "VALUES"));
                }
                ')' => _ = queries.pop(),
                _ => {}
            }
            continue;
        }
        let end = rest.find(|c| !word(c)).unwrap_or(rest.len());
        let this = &rest[..end];
        rest = &rest[end..];
        if this == "FOR" && queries.last().copied().unwrap_or(true) {
            let mut next = rest.split(|c: char| !word(c)).filter(|t| !t.is_empty());
            match next.next() {
                Some("UPDATE" | "SHARE") => return true,
                Some("KEY") if next.next() == Some("SHARE") => return true,
                Some("NO") if next.next() == Some("KEY") => return true,
                _ => {}
            }
        }
    }
    false
}

/// The refusal where an owner may not read `relation`, as PostgreSQL words it:
/// whose right is missing is not the reader's to know.
async fn denied(database: &Arc<Database>, relation: &str, tx: Option<TxId>) -> (&'static str, String) {
    let noun = match crate::core::rql::views::lookup(database, relation, tx).await {
        Ok(Some(_)) => "view",
        _ if !database.has_table(relation) && crate::core::rql::sequence_catalog::exists(database, relation, tx).await => "sequence",
        _ => "table",
    };
    ("42501", format!("permission denied for {noun} {relation}"))
}

/// How deep views over views are followed before the check gives up and
/// refuses: further than any schema writes them, short of a stack.
const VIEW_DEPTH: usize = 32;

/// The refusal when `view`'s owner lacks `privilege` on a relation its query
/// reads, following views under it with their own owners' rights; `None`
/// when the owner holds every one. `reader`'s rights are asked for what a view
/// `WITH (security_invoker = true)` reads, `None` for a superuser's. An unowned
/// view, a view nested past [`VIEW_DEPTH`], or a catalogue that cannot be read
/// refuses. For a superuser only an owner with a role of its own is asked:
/// what no role owns was made without one, and is read as before.
fn view_owner_refusal<'a>(
    database: &'a Arc<Database>,
    rows: &'a [AclRow],
    tx: Option<TxId>,
    reader: Option<&'a str>,
    view: &'a crate::core::rql::views::ViewDef,
    privilege: &'a str,
    depth: usize,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Option<(&'static str, String)>> + Send + 'a>> {
    Box::pin(async move {
        if depth >= VIEW_DEPTH {
            return Some(("42501", format!("permission denied for view {}: views nest too deeply to check", view.name)));
        }
        // What is kept in a materialized view is read as it is, and a REFRESH
        // writes nothing but that: its query is asked as the query it is.
        if view.kind != crate::core::rql::views::ViewKind::View && (reader.is_none() || matches!(privilege, "INSERT" | "DELETE")) {
            return None;
        }
        let Some(owner) = privileges::owner_of(rows, &view.name) else {
            if reader.is_none() {
                return None;
            }
            return Some(("42501", format!("permission denied for view {}: it has no owner", view.name)));
        };
        // One `WITH (security_invoker = true)` is read with its reader's
        // rights, also through a view that is not, as in PostgreSQL.
        let (owner, superuser) = match (view.invoker, reader) {
            (true, None) => (owner, true),
            (true, Some(reader)) => (reader, crate::auth::is_superuser(database, reader, tx).await),
            (false, Some(_)) => (owner, crate::auth::is_superuser(database, owner, tx).await),
            (false, None) => (owner, !is_ordinary_role(database, owner, tx).await),
        };
        // (A view under a superuser's may be one of those.)
        if superuser && (view.invoker || !crate::core::rql::views::may_name_a_view(database, &view.definition).await) {
            return None;
        }
        let spaced = crate::core::sql_scan::spaced_identifiers(&view.definition);
        // (Kept as it was written: a table named with a capital was nobody's.)
        let folded = crate::core::sql_scan::fold_unquoted_identifiers(spaced.as_deref().unwrap_or(&view.definition));
        let definition: &str = &folded;
        // Whose rows the view's own clause locks: UPDATE besides, on one
        // column at least, as for a statement that locks them.
        let locked = match privilege == "SELECT" && locking_read(definition) {
            true => crate::core::rql::lock_set::locked_starts(definition),
            false => Vec::new(),
        };
        let read = crate::core::rql::lock_set::relation_references(definition);
        // A `WITH` item is no relation of its name, the view's own among them
        // (`CREATE RECURSIVE VIEW`).
        let items = crate::core::rql::views::cte_names(definition);
        let scopes = (!items.is_empty()).then(|| crate::core::rql::call_scope::Text::new(definition));
        for r in &read {
            // (A view of a session's temporary table was made by who had it;
            // a temporary view has an owner. One that reads itself is
            // refused where it is read.)
            if r.name == view.name && view.deps.contains(&view.name.to_ascii_lowercase())
                || scopes.as_ref().is_some_and(|t| t.only_items(&r.name, read.iter().filter(|o| o.name == r.name).count()))
                || privileges::engine_relation(rows, &r.name)
                || (r.name.starts_with(crate::core::rql::cte::SESSION_TABLE_PREFIX) && !database.views.temporary.holds(&r.name))
                || !relation_exists(database, &r.name, tx).await
            {
                continue;
            }
            if let Some(allowed) = may_read_sequence(database, rows, owner, &r.name).await {
                if !superuser && !allowed {
                    return Some(denied(database, &r.name, tx).await);
                }
                continue;
            }
            if !superuser
                && locked.contains(&r.span.start)
                && !privileges::allows(rows, owner, &r.name, "UPDATE")
                && privileges::granted_columns(rows, owner, &r.name, "UPDATE").is_empty()
            {
                return Some(denied(database, &r.name, tx).await);
            }
            if !superuser
                && !privileges::allows(rows, owner, &r.name, privilege)
                && !(privilege == "SELECT" && reads_suffice(database, rows, tx, owner, &r.name, definition, privilege, None).await)
            {
                return Some(denied(database, &r.name, tx).await);
            }
            match crate::core::rql::views::lookup(database, &r.name, tx).await {
                Ok(Some(inner)) => {
                    if let Some(refusal) = view_owner_refusal(database, rows, tx, reader, &inner, privilege, depth + 1).await {
                        return Some(refusal);
                    }
                }
                Ok(None) => {}
                Err(e) => return Some(crate::core::rql::privileges::unreadable("view", &e.to_string())),
            }
        }
        None
    })
}

/// Whether `name` is a role, and no superuser.
pub(crate) async fn is_ordinary_role(database: &Arc<Database>, name: &str, tx: Option<TxId>) -> bool {
    crate::auth::lookup_role_in(database, name, tx).await.is_some_and(|role| !role.is_superuser)
}

/// The refusal of a write of `view` that its triggers do, whose rows are read
/// from it: with its owner's rights, as they are read by a query.
pub(super) async fn view_read_refusal(
    database: &Arc<Database>,
    state: &SessionState,
    view: &crate::core::rql::views::ViewDef,
) -> Option<(&'static str, String)> {
    if !state.role_rights() || state.system_catalog || state.system_statement {
        return None;
    }
    let tx = state.current_tx();
    let rows = match privileges::load_shared(database, tx).await {
        Ok(rows) => rows,
        Err(e) => return Some(privileges::unreadable("privilege", &e)),
    };
    let reader = (!state.principal.may_administer()).then_some(state.principal.name.as_str());
    view_owner_refusal(database, &rows, tx, reader, view, "SELECT", 0).await
}

/// The refusal of a superuser's statement that reads a view whose owner may
/// not read what the view does: a view is read with its owner's privileges,
/// whoever reads it. Nothing is asked of the engine's own statements.
pub(super) async fn view_owners_refusal(database: &Arc<Database>, state: &SessionState, stmt: &str) -> Option<(&'static str, String)> {
    use crate::core::rql::views;
    if !state.principal.may_administer()
        || !state.role_rights()
        || state.system_catalog
        || state.system_statement
        || !views::may_name_a_view(database, stmt).await
    {
        return None;
    }
    let tx = state.current_tx();
    let rows = privileges::load_shared(database, tx).await.ok()?;
    let mut asked: Vec<String> = Vec::new();
    for r in crate::core::rql::lock_set::relation_references(stmt) {
        // (What is written is asked as the write of what is under it.)
        if r.is_written() || asked.contains(&r.name) || privileges::owner_of(&rows, &r.name).is_none() {
            continue;
        }
        let own = privileges::owner_of(&rows, &r.name) == Some(state.principal.name.as_str());
        // The session's own views are read as it reads, but not the views of
        // others that they read.
        if let Ok(Some(view)) = views::lookup(database, &r.name, tx).await
            && (!own || views::may_name_a_view(database, &view.definition).await)
            && let Some(refusal) = view_owner_refusal(database, &rows, tx, None, &view, "SELECT", 0).await
        {
            return Some(refusal);
        }
        asked.push(r.name);
    }
    None
}

/// The refusal of a lock on the rows of `names` by the session's role, which
/// needs UPDATE on each, on one column at least; and the owner of a view needs
/// it on what the view reads, whoever reads it.
pub(super) async fn row_lock_refusal(database: &Arc<Database>, state: &SessionState, names: &[String]) -> Option<(&'static str, String)> {
    let tx = state.current_tx();
    let rows = match privileges::load_shared(database, tx).await {
        Ok(rows) => rows,
        Err(e) => return Some(privileges::unreadable("privilege", &e)),
    };
    let me = (!state.principal.may_administer()).then_some(state.principal.name.as_str());
    for name in names {
        // (A temporary table is its session's own, and has no owner written.)
        if state.temp_tables.iter().any(|t| !t.view && t.real == *name) {
            continue;
        }
        if privileges::engine_relation(&rows, name) || !relation_exists(database, name, tx).await {
            continue;
        }
        let view = match crate::core::rql::views::lookup(database, name, tx).await {
            Ok(view) => view,
            Err(e) => return Some(privileges::unreadable("view", &e)),
        };
        if let Some(me) = me
            && !privileges::allows(&rows, me, name, "UPDATE")
            && privileges::granted_columns(&rows, me, name, "UPDATE").is_empty()
        {
            let noun = if view.is_some() { "view" } else { "table" };
            return Some(("42501", format!("permission denied for {noun} {name}")));
        }
        if let Some(view) = view
            && let Some(refusal) = view_owner_refusal(database, &rows, tx, me, &view, "UPDATE", 0).await
        {
            return Some(refusal);
        }
    }
    None
}

/// The refusal for the `SECURITY DEFINER` functions `stmt` calls, which
/// run with their owners' privileges (R2): the caller needs EXECUTE; each
/// body, its own calls put in as the owner may make them, is read with the
/// owner's SELECT, and a view in it with its own owner's, as a view is
/// (`view_owner_refusal`). A definer function it calls in turn is asked for
/// when that is put in (`rql::read_as`). Run after the caller's check, which did not see
/// these bodies (`functions::inline_calls` with `invokers_only`).
pub(super) async fn definer_refusal(database: &Arc<Database>, state: &SessionState, stmt: &str) -> Option<(&'static str, String)> {
    if state.principal.may_administer() {
        return None;
    }
    definer_refusal_of(database, Some(state.principal.name.as_str()), state.current_tx(), stmt, temporaries_of(state)).await
}

/// [`definer_refusal`] for `me`, a role that does not administer, or `None`
/// for a superuser, who may call any: what a policy's expression is asked as
/// well (`policies::context`). `temporaries` as of `rql::read_as::Bodies`.
pub(crate) async fn definer_refusal_of(
    database: &Arc<Database>,
    me: Option<&str>,
    tx: Option<crate::core::mvcc::transaction::TxId>,
    stmt: &str,
    temporaries: crate::core::rql::read_as::Temporaries,
) -> Option<(&'static str, String)> {
    use crate::core::rql::functions;
    if !functions::may_call_a_routine(database, stmt).await {
        return None;
    }
    let rows = match privileges::load_shared(database, tx).await {
        Ok(rows) => rows,
        Err(e) => return Some(crate::core::rql::privileges::unreadable("privilege", &e.to_string())),
    };
    if !rows.iter().any(|r| r.privilege == privileges::DEFINER) {
        return None;
    }
    let called = match functions::functions_called(database, stmt, tx).await {
        Ok(called) => called,
        Err(e) => return Some(crate::core::rql::privileges::unreadable("routine", &e)),
    };
    for routine in called {
        let (key, name) = (routine_rights::key(&routine), &routine.name);
        if !privileges::is_definer(&rows, &key) {
            continue;
        }
        if me.is_some_and(|me| !privileges::may_execute(&rows, me, &key)) {
            return Some(("42501", format!("permission denied for function {name}")));
        }
        let Some(owner) = privileges::owner_of(&rows, &key) else {
            if me.is_none() {
                continue;
            }
            return Some(("42501", format!("permission denied for function {name}: a SECURITY DEFINER function with no owner")));
        };
        if crate::auth::is_superuser(database, owner, tx).await || (me.is_none() && !is_ordinary_role(database, owner, tx).await) {
            continue;
        }
        {
            let body = match functions::body_to_read(database, &routine.body, tx, Some(owner)).await {
                Ok(text) => text.unwrap_or(routine.body.clone()),
                Err((code, message)) => return Some((code, message)),
            };
            // (`TABLE t` as the SELECT it is, or it named no relation.)
            let body = crate::core::sql_scan::statement_shorthands(&body);
            // One whose `search_path` names `pg_temp` last reads the permanent.
            let last = if routine.temporaries_last() { permanent_first(database, &body) } else { None };
            let body = last.map_or(body, std::borrow::Cow::Owned);
            let spaced = crate::core::sql_scan::spaced_identifiers(&body);
            let body: &str = spaced.as_deref().unwrap_or(&body);
            let own = match temporaries {
                crate::core::rql::read_as::Temporaries::Unseen => None,
                _ => temp_views::in_a_body(database, body),
            };
            let body: &str = own.as_deref().unwrap_or(body);
            for r in crate::core::rql::lock_set::relation_references(body) {
                if privileges::engine_relation(&rows, &r.name) || !relation_exists(database, &r.name, tx).await {
                    continue;
                }
                if let Some(allowed) = may_read_sequence(database, &rows, owner, &r.name).await {
                    if !allowed {
                        return Some(denied(database, &r.name, tx).await);
                    }
                    continue;
                }
                if !privileges::allows(&rows, owner, &r.name, "SELECT")
                    && !reads_suffice(database, &rows, tx, owner, &r.name, body, "SELECT", None).await
                {
                    return Some(denied(database, &r.name, tx).await);
                }
                match crate::core::rql::views::lookup(database, &r.name, tx).await {
                    Ok(Some(view)) => {
                        if let Some(refusal) = view_owner_refusal(database, &rows, tx, Some(owner), &view, "SELECT", 0).await {
                            return Some(refusal);
                        }
                    }
                    Ok(None) => {}
                    Err(e) => return Some(crate::core::rql::privileges::unreadable("view", &e.to_string())),
                }
            }
        }
    }
    None
}

/// The refusal for a non-superuser's statement on views it does not own:
/// `names` that are views, each its owner's alone to drop, rename, refresh
/// or replace. A name that is no view is the statement's to report.
pub(super) async fn require_view_owner(database: &Arc<Database>, state: &SessionState, names: &[String]) -> Option<(&'static str, String)> {
    if names.is_empty() || state.principal.may_administer() {
        return None;
    }
    let tx = state.current_tx();
    let rows = match privileges::load_shared(database, tx).await {
        Ok(rows) => rows,
        Err(e) => return Some(crate::core::rql::privileges::unreadable("privilege", &e.to_string())),
    };
    for name in names {
        match crate::core::rql::views::lookup(database, name, tx).await {
            Ok(Some(_)) if !privileges::owns(&rows, &state.principal.name, name) => {
                return Some(("42501", format!("must be owner of view {name}")));
            }
            Ok(_) => {}
            Err(e) => return Some(crate::core::rql::privileges::unreadable("view", &e.to_string())),
        }
    }
    None
}

/// The relation a `CREATE` statement makes, when it does not exist yet: a
/// table (not a temporary one), a view, a materialized view or a sequence.
pub(super) async fn about_to_create(database: &Arc<Database>, state: &SessionState, stmt: &str) -> Option<String> {
    // Read past a leading note: behind one, the CREATE went unseen and its
    // creator was not recorded as the owner.
    let stmt = crate::core::sql_scan::after_leading_comments(stmt).trim_start();
    // By its first words: a column named `temp` made its table one without
    // an owner, and so refused to its creator.
    if !stmt.get(..6).is_some_and(|w| w.eq_ignore_ascii_case("CREATE")) || creates_temp_object(stmt) {
        return None;
    }
    // Under the name it is kept by, as every later statement is checked
    // (`rewrite_statement_text`): `"My Table"` was looked for with its space,
    // not found, and had no owner.
    let spaced = crate::core::sql_scan::spaced_identifiers(stmt);
    let stmt = spaced.as_deref().unwrap_or(stmt);
    let tx = state.current_tx();
    let name = if let Some(crate::core::rql::views::TableDdl::Create { name, .. }) = crate::core::rql::views::table_ddl(stmt) {
        name
    } else if let Some(Ok(crate::core::rql::views::ViewStatement::Create { name, .. })) = crate::core::rql::views::parse_view_statement(stmt) {
        name
    } else if let Some(Ok(crate::core::rql::sequence_catalog::SequenceStatement::Create { name, .. })) =
        crate::core::rql::sequence_catalog::parse_sequence_statement(stmt)
    {
        name
    } else if let Some(Ok(special)) = crate::core::rql::ledger_ddl::split(stmt) {
        // `CREATE LEDGER TABLE` and `CREATE VAULT`: a table like any other to
        // own. Without an owner every grant on it is ignored
        // (`privileges::allows`), so no role but a superuser could read it.
        crate::core::rql::lexer_ct::create_table_with_partition(&crate::core::rql::lexer_s1::QueryPurpose::CreateTable(
            special.create_sql,
        ))
        .0
        .map(|ct| ct.table_name)
        .unwrap_or(special.name)
    } else {
        return None;
    };
    (!relation_exists(database, &name, tx).await).then_some(name)
}

/// Whether [`ungranted_by`] has anything to look for.
pub(super) fn may_ungrant(database: &Database, stmt: &str) -> bool {
    use crate::core::sql_scan::{after_leading_comments, contains_ignore_ascii_case, starts_with_keyword};
    starts_with_keyword(after_leading_comments(stmt), "ALTER")
        && database.has_table(privileges::ACL_TABLE)
        && [&b"DROP"[..], b"ADD", b"RENAME"].iter().any(|word| contains_ignore_ascii_case(stmt, word))
}

/// The column grants that go when `stmt`, an `ALTER TABLE`, has run: those on
/// a column it drops, and those on one the table has not, which a column it
/// adds or renames may be called.
pub(super) async fn ungranted_by(database: &Arc<Database>, state: &SessionState, stmt: &str) -> Vec<(String, String)> {
    use crate::core::rql::lexer_alter::{AlterAction, parse_alter_table_actions};
    let text = crate::core::rql::lexer_s1::strip_sql_comments(stmt);
    // (What does not parse is the engine's to refuse.)
    let Ok(actions) = parse_alter_table_actions(&crate::core::sql_scan::fold_core_statement(&text)) else { return Vec::new() };
    let Some(table) = actions.first().map(|a| a.table_name.clone()) else { return Vec::new() };
    if state.temp_tables.iter().any(|t| t.name == table) {
        return Vec::new();
    }
    let dropped: Vec<String> = actions
        .into_iter()
        .filter_map(|a| match a.action {
            AlterAction::DropColumn { name, .. } => Some(name),
            _ => None,
        })
        .collect();
    match privileges::grants_without_column(database, &table, &dropped, state.current_tx()).await {
        Ok(grants) => grants,
        Err(e) => {
            log::error!("the grants on the columns of {table} could not be read: {e}");
            Vec::new()
        }
    }
}

/// After a `CREATE` made `name`: its creator owns it, and the creator's
/// default privileges are granted on it.
pub(super) async fn record_owner(database: &Arc<Database>, state: &SessionState, name: &str) {
    let tx = state.current_tx();
    if !relation_exists(database, name, tx).await {
        return;
    }
    let me = state.principal.name.clone();
    let owner = AclRow { relation: name.to_string(), grantee: me.clone(), privilege: "OWNER".into(), grantor: me.clone(), grantable: false };
    if let Err(e) = privileges::put(database, &owner, tx).await {
        log::warn!("the owner of \"{name}\" could not be recorded: {e}");
        return;
    }
    // A sequence takes its own kind's defaults; a table, a view or a
    // materialized view the tables' (R2).
    let is_sequence = crate::core::rql::sequence_catalog::load(database, Some(&[name.to_string()]), tx)
        .await
        .is_ok_and(|s| !s.is_empty());
    let kind = if is_sequence { privileges::DefaultKind::Sequences } else { privileges::DefaultKind::Tables };
    let rows = privileges::load(database, tx).await.unwrap_or_default();
    // (An option given by one of the two is not taken by the other.)
    let mut defaults = kind.given_by(&me, &rows);
    defaults.sort_by_key(|d| d.grantable);
    for d in defaults {
        let row = AclRow { relation: name.to_string(), grantor: me.clone(), ..d.clone() };
        let _ = privileges::put(database, &row, tx).await;
    }
}

#[cfg(test)]
mod default_tests {
    use super::columns_left_to_default;

    fn left(privilege: &str, rest: &str) -> String {
        let columns: Vec<String> = ["id", "v", "w"].iter().map(|c| c.to_string()).collect();
        let mut left = columns_left_to_default(privilege, rest, &columns);
        left.sort();
        left.dedup();
        left.join(",")
    }

    /// The columns of `t (id, v, w)` each write takes the `DEFAULT` of.
    #[test]
    fn what_a_write_leaves_to_its_default() {
        for (rest, expected) in [
            (" (id) VALUES (1)", "v,w"),
            (" (id, v, w) VALUES (1, 2, 3)", ""),
            (" (id, V, w) VALUES (1, 2, 3), (2, /* its own */ default, 'DEFAULT')", "v"),
            (" VALUES (1, 2, 3)", ""),
            (" VALUES (1, f(2, 3))", "w"),
            (" AS x (id, v) OVERRIDING SYSTEM VALUE VALUES (1, 2)", "w"),
            (" DEFAULT VALUES", "id,v,w"),
            (" (id) SELECT a, 'x' FROM s", "v,w"),
            (" SELECT 1, 2 FROM s", "w"),
            (" (SELECT 1, 2, 3)", ""),
            (" SELECT * FROM s", "id,v,w"),
            (" (id, v, w) VALUES (1, 2, 3) ON CONFLICT (id) DO UPDATE SET v = DEFAULT WHERE t.id = 1", "v"),
            // In a WITH: what is written after it is another statement's.
            (" VALUES (1, 2, 3) RETURNING id), b AS (INSERT INTO u VALUES (default)) SELECT 1", ""),
        ] {
            assert_eq!(left("INSERT", rest), expected, "INSERT INTO t{rest}");
        }
        for (rest, expected) in [
            (" SET v = 3 WHERE id = 1", ""),
            (" SET id = CASE WHEN w = 1 THEN 2 END, v = default WHERE id = 1", "v"),
            (" SET (v, w) = ROW(1, DEFAULT)", "w"),
            (" SET v = w IS DISTINCT FROM 1, w = DEFAULT FROM s WHERE t.id = s.id", "w"),
        ] {
            assert_eq!(left("UPDATE", rest), expected, "{rest}");
        }
    }
}

#[cfg(test)]
mod locking_read_tests {
    use super::locking_read;

    #[test]
    fn every_strength_is_a_lock_and_a_substring_is_none() {
        for sql in [
            "SELECT * FROM t FOR UPDATE",
            "SELECT * FROM t FOR NO KEY UPDATE NOWAIT",
            "select * from t for share",
            "SELECT * FROM t FOR KEY SHARE SKIP LOCKED;",
            "SELECT * FROM t FOR SHARE OF t",
            "SELECT 1 WHERE EXISTS (SELECT 1 FROM t FOR SHARE)",
            "SELECT * FROM u WHERE a IN (SELECT a FROM t FOR UPDATE)",
            "WITH w AS (SELECT * FROM t FOR UPDATE) SELECT * FROM w",
            "(SELECT * FROM t FOR UPDATE)",
            "SELECT * FROM t WHERE f(a) = 1 FOR/* */SHARE",
            "SELECT 1 WHERE (SELECT true FROM t FOR SHARE)",
            "SELECT (SELECT a FROM t FOR UPDATE)",
            "SELECT * FROM u WHERE a = ((SELECT a FROM t FOR KEY SHARE))",
        ] {
            assert!(locking_read(sql), "{sql}");
        }
        for sql in [
            "SELECT * FROM t",
            "SELECT substring(a FOR share) FROM t",
            "SELECT substring (a FROM 1 FOR update) FROM t",
            "SELECT 'x FOR UPDATE' FROM t",
            "SELECT \"for\" FROM t -- FOR SHARE",
            "SELECT * FROM share",
        ] {
            assert!(!locking_read(sql), "{sql}");
        }
    }
}
