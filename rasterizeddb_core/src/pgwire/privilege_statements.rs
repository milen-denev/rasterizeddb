//! `GRANT`, `REVOKE`, `ALTER DEFAULT PRIVILEGES`, `ALTER … OWNER TO`, the
//! check a non-superuser's statement passes, and the owner a new relation
//! is given (`core::rql::privileges` keeps the rows and decides).

use super::*;
use crate::core::rql::privileges::{self, AclRow, PrivilegeStatement, Target};
use crate::core::rql::routine_rights;

/// Whether `name` is a relation: a table, a view or a sequence.
pub(super) async fn relation_exists(database: &Arc<Database>, name: &str, tx: Option<TxId>) -> bool {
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
        // (Their keys are [`routines_apart`]'s to give.)
        Target::Routines { .. } | Target::AllRoutinesInSchema { .. } => {
            Resolved { keys: Vec::new(), valid: privileges::ROUTINE_PRIVILEGES, label: "function" }
        }
    }))
}

/// A function or a procedure that a GRANT or a REVOKE is on.
struct RoutineNamed {
    kind: &'static str,
    name: String,
    /// `routine_rights::key` of it.
    own: String,
    /// It is told from the others of its name by its types.
    one: bool,
}

/// The routines `target` names, each checked to exist: of a name with its
/// argument types that one, of one without them the only one there is.
async fn routines_named(database: &Arc<Database>, target: &Target, tx: Option<TxId>) -> Result<Vec<RoutineNamed>, (&'static str, String)> {
    use crate::core::rql::functions::{self, RoutineKind};
    let named = |r: &functions::Routine, one: bool| RoutineNamed { kind: r.kind.noun(), name: r.name.clone(), own: routine_rights::key(r), one };
    match target {
        Target::Routines { kind, names } => {
            let mut out: Vec<RoutineNamed> = Vec::new();
            for written in names {
                let name = privileges::name_of(written.split('(').next().unwrap_or(written));
                let of_procedures = (*kind == "procedure").then_some(RoutineKind::Procedure);
                let types = match written.find('(').and_then(|open| Some((open, crate::core::sql_scan::matching_close(written, open)?))) {
                    Some((open, close)) => Some(functions::signature_types(of_procedures, &written[open + 1..close])?),
                    None => None,
                };
                let found = functions::load(database, Some(&name), tx).await.map_err(|e| ("XX000", e))?;
                let of_the_kind = found.iter().filter(|r| *kind == "routine" || r.kind.noun() == *kind);
                let mut matching: Vec<&functions::Routine> = of_the_kind.filter(|r| types.as_ref().is_none_or(|types| r.is_of(types))).collect();
                // (A function before a procedure of the name.)
                matching.sort_by_key(|r| r.kind == RoutineKind::Procedure);
                let Some(first) = matching.first() else {
                    let (noun, types) = (if *kind == "routine" { "function" } else { *kind }, types.map(|types| format!("({})", types.join(", "))));
                    return Err(("42883", format!("{noun} {name}{} does not exist", types.unwrap_or_default())));
                };
                if types.is_none() && matching.len() > 1 {
                    return Err(("42725", format!("{kind} name \"{name}\" is not unique")));
                }
                out.push(named(first, types.is_some()));
            }
            Ok(out)
        }
        Target::AllRoutinesInSchema { kind } => {
            let all = functions::load(database, None, tx).await.map_err(|e| ("XX000", e))?;
            Ok(all.iter().filter(|r| *kind == "routine" || r.kind.noun() == *kind).map(|r| named(r, false)).collect())
        }
        _ => Ok(Vec::new()),
    }
}

/// The keys of the `routines` whose grants of `privs` a statement changes,
/// each with its name, and the ACL as it is then; refused where `me` (`None`:
/// a superuser) may not. One told from others of its name has rows of its own
/// from here on, and its name is put into `apart`: `routine_rights::settle` is
/// due when the statement has ended, and `held` is let go after that.
async fn routines_apart(
    database: &Arc<Database>,
    rows: &std::sync::Arc<Vec<AclRow>>,
    routines: Vec<RoutineNamed>,
    privs: &[String],
    me: Option<&str>,
    apart: &mut Vec<(&'static str, String)>,
    held: &mut Vec<tokio::sync::MutexGuard<'static, ()>>,
    tx: Option<TxId>,
) -> Result<(Vec<(String, String)>, std::sync::Arc<Vec<AclRow>>), (&'static str, String)> {
    use crate::core::rql::routine_rights::{are_apart, kept_under, name_key};
    let keys_by = |rows: &[AclRow]| {
        let mut keys: Vec<(String, String)> = Vec::new();
        for r in &routines {
            let key = kept_under(rows, &r.own).into_owned();
            if !keys.iter().any(|(k, _)| *k == key) {
                keys.push((key, r.name.clone()));
            }
        }
        keys
    };
    if routines.is_empty() {
        return Ok((Vec::new(), rows.clone()));
    }
    let mut names: Vec<(&'static str, String)> = routines.iter().map(|r| (r.kind, r.name.clone())).collect();
    names.sort();
    names.dedup();
    // (A block keeps row locks.) The rows as they are once no other
    // statement changes them.
    let fresh = match tx {
        None => {
            let keys: Vec<String> = names.iter().map(|(kind, name)| name_key(kind, name)).collect();
            held.extend(privileges::naming_all(database, &keys).await);
            privileges::load_shared(database, tx).await.map_err(|e| ("XX000", e))?
        }
        Some(_) => rows.clone(),
    };
    let rows = &fresh;
    if let Some(me) = me {
        let keys = keys_by(rows);
        // (Who may only call them all is warned, and nothing is written.)
        if may_only_call(rows, me, &keys) {
            return Ok((keys, rows.clone()));
        }
        for (key, name) in &keys {
            if privs.iter().any(|p| !privileges::may_grant(rows, me, key, p)) {
                return Err(("42501", format!("permission denied for function {name}")));
            }
        }
    }
    for (kind, name) in names {
        // One of several has rights of its own from here on.
        let told = are_apart(rows, kind, &name) || routines.iter().any(|r| r.one && r.kind == kind && r.name == name);
        if told && routine_rights::apart(database, kind, &name, None, tx).await.map_err(|e| (sqlstate_for(&e), e))? {
            apart.push((kind, name));
        }
    }
    let rows = match apart.is_empty() {
        true => rows.clone(),
        false => privileges::load_shared(database, tx).await.map_err(|e| ("XX000", e))?,
    };
    let keys = keys_by(&rows);
    Ok((keys, rows))
}

/// Of the tables `GRANT` or `REVOKE … ON ALL TABLES` names, leaves out those
/// whose name begins with `__` and that are not `me`'s: earlier releases left
/// out every such table, and the statement of a role that owns all the others
/// ran.
fn leave_out_others(tables: &mut Vec<(String, String)>, rows: &[AclRow], me: &str) {
    tables.retain(|(name, _)| !name.starts_with("__") || privileges::owns(rows, me, name));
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
        privileges::put(database, &row, tx).await.map_err(|e| (sqlstate_for(&e), e))
    } else {
        let filter = format!(
            "relation = {} AND grantee = {} AND privilege = {}",
            crate::auth::quote(relation),
            crate::auth::quote(member),
            crate::auth::quote(companion)
        );
        privileges::delete_where(database, &filter, tx).await.map_err(|e| (sqlstate_for(&e), e))
    }
}

/// [`privileges::may_grant`], and for a column's sequence, which has no owner
/// of its own here, what its table's owner may: the owner of every one, where
/// the columns of two tables have it.
fn may_grant(database: &Arc<Database>, rows: &[AclRow], me: &str, key: &str, label: &str, privilege: &str) -> bool {
    use crate::core::rql::{sequence, sequence_catalog, sequence_rights};
    privileges::may_grant(rows, me, key, privilege)
        || label == "sequence"
            && sequence::explicit(database.id, key).is_none()
            && {
                let tables = sequence_rights::tables_of(&sequence_catalog::implicit_sequences(database), key);
                !tables.is_empty() && tables.iter().all(|table| privileges::owns(rows, me, table))
            }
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
    if let Some((code, message)) = Box::pin(super::superuser_changes::of_privileges(database, state, &rows, &statement)).await {
        return fail_statement(state, stream, code, &message).await;
    }
    let fail = |code: &'static str, message: String| (code, message);
    // The names of the functions whose overloads were told apart for this.
    let mut apart: Vec<(&'static str, String)> = Vec::new();
    // No other statement writes their rights until this one has ended.
    let mut held = Vec::new();
    let mut result: Result<&'static str, (&'static str, String)> = async {
        match statement {
            PrivilegeStatement::Grant { privileges: privs, target, grantees, grantable } => {
                let grantees: Vec<String> = grantees.into_iter().map(|g| named_role(state, g)).collect();
                let all = target == Target::AllTablesInSchema;
                let routines = Box::pin(routines_named(database, &target, tx)).await?;
                let Some(Resolved { keys: mut tables, valid, label }) = resolve_target(database, target, tx).await? else {
                    return Ok("GRANT");
                };
                if all && !admin {
                    leave_out_others(&mut tables, &rows, &me);
                }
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
                let asked = (!admin).then_some(me.as_str());
                let (of_routines, rows) = Box::pin(routines_apart(database, &rows, routines, &privs, asked, &mut apart, &mut held, tx)).await?;
                tables.extend(of_routines);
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
                                    privileges::put(database, &row, tx).await.map_err(|e| fail(sqlstate_for(&e), e))?;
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
                            privileges::put(database, &row, tx).await.map_err(|e| fail(sqlstate_for(&e), e))?;
                        }
                    }
                }
                Ok("GRANT")
            }
            PrivilegeStatement::Revoke { privileges: privs, target, grantees, grant_option_only, cascade } => {
                let grantees: Vec<String> = grantees.into_iter().map(|g| named_role(state, g)).collect();
                let all = target == Target::AllTablesInSchema;
                let routines = Box::pin(routines_named(database, &target, tx)).await?;
                let Some(Resolved { keys: mut tables, valid, label }) = resolve_target(database, target, tx).await? else {
                    return Ok("REVOKE");
                };
                if all && !admin {
                    leave_out_others(&mut tables, &rows, &me);
                }
                let privs = privileges::privileges_for(privs, valid)
                    .map_err(|p| privileges::not_taken(&p, label))?;
                for grantee in &grantees {
                    must_be_role(database, &rows, &me, grantee, tx).await?;
                }
                let asked = (!admin).then_some(me.as_str());
                let (of_routines, rows) = Box::pin(routines_apart(database, &rows, routines, &privs, asked, &mut apart, &mut held, tx)).await?;
                tables.extend(of_routines);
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
                                    privileges::delete_where(database, &filter, tx).await.map_err(|e| fail(sqlstate_for(&e), e))?;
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
                            // The grant on the table, and the grantee's own on
                            // its columns, which go with it as in PostgreSQL.
                            // What it passed on of each with that one's grant
                            // option goes with it, or stops the REVOKE; what
                            // was granted on a column otherwise stays.
                            let mut held: Vec<(&AclRow, Vec<String>)> = Vec::new();
                            for row in rows.iter().filter(|r| r.relation == *table && r.grantee == *grantee) {
                                let column = row.privilege.split_once(':').filter(|(base, _)| label == "table" && base == p);
                                if row.privilege != *p && column.is_none() {
                                    continue;
                                }
                                let dependents = match column {
                                    Some(_) if !row.grantable => Vec::new(),
                                    _ => privileges::dependent_grants(&rows, table, &row.privilege, grantee),
                                };
                                if !dependents.is_empty() && !cascade {
                                    let of = column.map_or_else(String::new, |(_, column)| format!(" ({column})"));
                                    return Err(fail(
                                        "2BP01",
                                        format!(
                                            "dependent privileges exist: {grantee} granted {p}{of} on {shown} to {}; use CASCADE to revoke them too",
                                            dependents.join(", ")
                                        ),
                                    ));
                                }
                                held.push((row, dependents));
                            }
                            for (row, mut gone) in held {
                                if !grant_option_only {
                                    gone.push(grantee.clone());
                                } else if row.grantable {
                                    let row = AclRow { grantable: false, ..row.clone() };
                                    privileges::put(database, &row, tx).await.map_err(|e| fail(sqlstate_for(&e), e))?;
                                }
                                for role in &gone {
                                    let filter = format!(
                                        "relation = {} AND grantee = {} AND privilege = {}",
                                        crate::auth::quote(table),
                                        crate::auth::quote(role),
                                        crate::auth::quote(&row.privilege)
                                    );
                                    privileges::delete_where(database, &filter, tx).await.map_err(|e| fail(sqlstate_for(&e), e))?;
                                }
                            }
                        }
                    }
                    // One every role could use, taken from PUBLIC by its name.
                    if label == "table"
                        && !all
                        && !grant_option_only
                        && grantees.iter().any(|g| g == "public")
                        && privs.iter().any(|p| matches!(p.as_str(), "SELECT" | "INSERT" | "UPDATE" | "DELETE"))
                        && privileges::open_to_all(&rows, table)
                    {
                        privileges::close_to_public(database, table, &privs, &me, tx).await.map_err(|e| fail(sqlstate_for(&e), e))?;
                    }
                }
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
                        privileges::put(database, &row, tx).await.map_err(|e| fail(sqlstate_for(&e), e))?;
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
                                privileges::delete_where(database, &filter, tx).await.map_err(|e| fail(sqlstate_for(&e), e))?;
                            }
                            Some(privileges::MembershipOption::Admin) => {
                                if let Some(r) = rows.iter().find(|r| r.privilege == "MEMBER" && r.relation == relation && r.grantee == *member) {
                                    let row = AclRow { grantable: false, ..r.clone() };
                                    privileges::put(database, &row, tx).await.map_err(|e| fail(sqlstate_for(&e), e))?;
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
                            privileges::put(database, &row, tx).await.map_err(|e| fail(sqlstate_for(&e), e))?;
                        } else {
                            let filter = format!(
                                "relation = {} AND grantee = {} AND privilege = {}",
                                crate::auth::quote(&relation),
                                crate::auth::quote(grantee),
                                crate::auth::quote(p)
                            );
                            privileges::delete_where(database, &filter, tx).await.map_err(|e| fail(sqlstate_for(&e), e))?;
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
                // (A block keeps row locks.)
                let rows = match tx.is_none() && routine {
                    true => {
                        let of_name = routine_rights::name_of_key(&relation);
                        held.extend(privileges::naming_all(database, &[of_name]).await);
                        privileges::load_shared(database, tx).await.map_err(|e| fail("XX000", e))?
                    }
                    false => rows.clone(),
                };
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
                privileges::forget_owner(database, &relation, tx).await.map_err(|e| fail(sqlstate_for(&e), e))?;
                privileges::follow_owner(database, &rows, &relation, &owner, tx).await.map_err(|e| fail(sqlstate_for(&e), e))?;
                let row = AclRow { relation, grantee: owner, privilege: "OWNER".into(), grantor: me.clone(), grantable: false };
                let moved = row.relation.clone();
                privileges::put(database, &row, tx).await.map_err(|e| fail(sqlstate_for(&e), e))?;
                routine_rights::settle_key(database, &moved, tx).await.map_err(|e| fail(sqlstate_for(&e), e))?;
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
                    // names (`DEFAULT nextval('s')`) is not owned and stays;
                    // so does one that is a column's of a table with another
                    // owner too (`sequence_rights::tables_of`), but for one
                    // that is the giver's own already.
                    let prefix = format!("{}_", moved.to_lowercase());
                    let columns = sequence_catalog::implicit_sequences(database);
                    let giver = privileges::owner_of(&rows, &moved);
                    let anothers = |s: &str| {
                        crate::core::rql::sequence_rights::tables_of(&columns, s)
                            .iter()
                            .any(|t| !of_table(t) && privileges::owner_of(&rows, t) != Some(row.grantee.as_str()))
                    };
                    let givers = |s: &str| giver.is_some() && privileges::owner_of(&rows, s) == giver;
                    let mut serials: Vec<String> = columns
                        .iter()
                        .filter(|(s, t, _)| {
                            of_table(t)
                                && s.starts_with(&prefix)
                                && s.ends_with("_seq")
                                && !explicit.iter().any(|d| d.name == *s)
                                && (givers(s) || !anothers(s))
                        })
                        .map(|(s, _, _)| s.clone())
                        .collect();
                    // (Nor is a table or a view of the name.)
                    let others = Box::pin(by_themselves(database, &serials, tx)).await.map_err(|e| fail("XX000", e))?;
                    serials.retain(|s| !others.contains(s));
                    sequences.extend(serials);
                    sequences.sort();
                    sequences.dedup();
                    // (By the name each has: `"T_ID_SEQ"` is not `t_id_seq`.)
                    for sequence in sequences {
                        privileges::forget_owner(database, &sequence, tx).await.map_err(|e| fail(sqlstate_for(&e), e))?;
                        privileges::follow_owner(database, &rows, &sequence, &row.grantee, tx).await.map_err(|e| fail(sqlstate_for(&e), e))?;
                        let row = AclRow {
                            relation: sequence,
                            grantee: row.grantee.clone(),
                            privilege: "OWNER".into(),
                            grantor: me.clone(),
                            grantable: false,
                        };
                        privileges::put(database, &row, tx).await.map_err(|e| fail(sqlstate_for(&e), e))?;
                    }
                    // What it left behind and its owner kept, too.
                    if let Some(giver) = privileges::owner_of(&rows, &moved) {
                        let by = privileges::left_by(&moved);
                        let left = privileges::left_rows(&rows, &row.grantee, |r| r.grantor == by && r.grantee == giver);
                        privileges::hand_over_left(database, left, &row.grantee, tx).await.map_err(|e| fail(sqlstate_for(&e), e))?;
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
                // The names of these functions have the owner they share,
                // which may be another now.
                apart = routine_rights::names_told_apart(&rows);
                let rows = match apart.is_empty() {
                    true => rows.clone(),
                    false => {
                        if tx.is_none() {
                            let keys: Vec<String> = apart.iter().map(|(kind, name)| routine_rights::name_key(kind, name)).collect();
                            held.extend(privileges::naming_all(database, &keys).await);
                        }
                        for (kind, name) in &apart {
                            routine_rights::apart(database, kind, name, None, tx).await.map_err(|e| fail(sqlstate_for(&e), e))?;
                        }
                        privileges::load_shared(database, tx).await.map_err(|e| fail("XX000", e))?
                    }
                };
                let owned: Vec<AclRow> =
                    rows.iter().filter(|r| r.privilege == "OWNER" && from.contains(&r.grantee)).cloned().collect();
                // What they were left, but for what is given an owner here.
                let left = privileges::left_rows(&rows, &to, |r| {
                    from.contains(&r.grantee) && !owned.iter().any(|o| o.relation == r.relation)
                });
                privileges::hand_over_left(database, left, &to, tx).await.map_err(|e| fail(sqlstate_for(&e), e))?;
                for r in owned {
                    privileges::forget_owner(database, &r.relation, tx).await.map_err(|e| fail(sqlstate_for(&e), e))?;
                    privileges::follow_owner(database, &rows, &r.relation, &to, tx).await.map_err(|e| fail(sqlstate_for(&e), e))?;
                    let row = AclRow { relation: r.relation, grantee: to.clone(), privilege: "OWNER".into(), grantor: me.clone(), grantable: false };
                    privileges::put(database, &row, tx).await.map_err(|e| fail(sqlstate_for(&e), e))?;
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
                let named = routine_rights::by_name(&rows);
                let owned: Vec<&str> = named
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
                    privileges::delete_where(database, &filter, tx).await.map_err(|e| fail(sqlstate_for(&e), e))?;
                    for relation in privileges::default_relations(r) {
                        let defaults = format!("relation = {}", crate::auth::quote(&relation));
                        privileges::delete_where(database, &defaults, tx).await.map_err(|e| fail(sqlstate_for(&e), e))?;
                    }
                    // Out of the policies that name it, as PostgreSQL does.
                    crate::core::rql::policies::forget_role(database, r, tx).await.map_err(|e| fail(sqlstate_for(&e), e))?;
                }
                Ok("DROP OWNED")
            }
        }
    }
    .await;
    for (kind, name) in apart {
        if let Err(e) = Box::pin(routine_rights::settle(database, kind, &name, tx)).await
            && result.is_ok()
        {
            result = Err((sqlstate_for(&e), e));
        }
    }
    drop(held);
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
    check_run(database, state, stmt, true).await
}

/// [`check`] of the query of a view being made, which is not run: what the
/// functions of the views it reads need is asked of whoever reads it, when
/// they do.
pub(super) async fn check_of_a_view(database: &Arc<Database>, state: &SessionState, query: &str) -> Option<(&'static str, String)> {
    check_run(database, state, query, false).await
}

/// [`check`]; `run`: the statement is run now, and so are the functions the
/// views in it call.
async fn check_run(database: &Arc<Database>, state: &SessionState, stmt: &str, run: bool) -> Option<(&'static str, String)> {
    // A drop that will be refused takes nothing of the table's with it, and
    // this is asked before its grants and policies go.
    let not_open = || {
        let refusal = database.unopened_drop_refusal(stmt, state.transaction.is_some())?;
        Some(("55000", refusal))
    };
    if state.principal.may_administer() {
        return not_open();
    }
    // What another front end reads for itself, never a client's text: what it
    // moves an AUTO_INCREMENT counter past is not told to a login that may
    // not read the column. Nor is CREATE on the schema asked for the tables it
    // keeps for itself.
    if state.system_statement && ["SELECT", "CREATE"].iter().any(|w| crate::core::sql_scan::starts_with_keyword(stmt.trim_start(), w)) {
        return None;
    }
    // What this session made for itself is its own, though the catalogue has
    // no owner for it.
    let own = own_relations(state);
    let asks = Asks {
        asked: &state.policy_reads,
        own: &own,
        session: Some(state.temp_session),
        engines: !state.role_rights(),
        notes: state.rights.as_deref(),
        reader: None,
        merged: state.merge_target.as_deref(),
    };
    let answered = Answered::default();
    let walk = Walk { run, ..Walk::of(&answered, state) };
    let refused = Box::pin(check_reading_within(database, state.principal.name.as_str(), state.current_tx(), stmt, &asks, walk)).await;
    refused.or_else(not_open)
}

/// The refusal of what the DDL `stmt` reads in the queries it holds
/// (`lock_set::ddl_queries`), the bodies of the functions it calls among
/// them, by the rights of the session's role: those queries are run as the
/// statement is, and their answers become a part of what it makes. A table
/// whose policies hold the role is refused too: such a query is not held to
/// them. (A `CREATE TABLE … AS` is asked as a query is.)
pub(super) async fn ddl_reads_refusal(
    database: &Arc<Database>,
    state: &SessionState,
    resolved: bool,
    stmt: &str,
) -> Option<(&'static str, String)> {
    declaration_refusal(database, state, resolved, stmt).await
}

/// [`declared_reads_refusal`] of a declaration as the client wrote it: of its
/// own queries, and of the functions it calls.
pub(super) async fn declaration_refusal(
    database: &Arc<Database>,
    state: &SessionState,
    resolved: bool,
    stmt: &str,
) -> Option<(&'static str, String)> {
    if state.principal.may_administer() {
        return None;
    }
    // (As they are before it runs; a body's are put in after that.)
    let written = session_values::relations_written_out(stmt);
    let stmt = written.as_deref().unwrap_or(stmt);
    if let Some(refusal) = declared_reads_refusal(database, state, resolved, None, stmt).await {
        return Some(refusal);
    }
    let me = state.principal.name.as_str();
    match crate::core::rql::functions::inline_calls(database, stmt, state.current_tx(), Some(me), true, &state.writers()).await {
        Ok(Some(text)) => declared_reads_refusal(database, state, resolved, Some(stmt), &text).await,
        Err(refusal) if refusal.0 == "42501" => Some(refusal),
        // (Another is the statement's to report, where its calls are run.)
        Ok(None) | Err(_) => None,
    }
}

/// `query` with the rewrites every statement's text gets before it runs, where
/// they can be made of it alone; else with its shorthands written out.
pub(crate) fn as_it_runs(database: &Database, query: &str) -> String {
    match rewrite_statement_text(database, query) {
        Ok(text) => text.into_owned(),
        Err(_) => {
            let kept = crate::core::sql_scan::spaced_identifiers(query);
            crate::core::sql_scan::statement_shorthands(kept.as_deref().unwrap_or(query)).into_owned()
        }
    }
}

/// The refusal of `query`, one a declaration holds, by the rights of `me`, no
/// superuser; `named_before` are relations not asked for. With `policies`, a
/// table whose policies hold `me` is refused too.
async fn declared_query_refusal(
    database: &Arc<Database>,
    state: &SessionState,
    me: &str,
    resolved: bool,
    named_before: &std::collections::HashSet<String>,
    query: &str,
    policies: bool,
) -> Option<(&'static str, String)> {
    let own = own_relations(state);
    let tx = state.current_tx();
    let kept = crate::core::sql_scan::spaced_identifiers(query);
    let query = kept.as_deref().unwrap_or(query);
    let named = if resolved { None } else { temp_tables::rewrite(&state.temp_tables, query) };
    let query = as_it_runs(database, named.as_deref().unwrap_or(query));
    let asks = Asks {
        asked: named_before,
        own: &own,
        session: Some(state.temp_session),
        engines: false,
        notes: state.rights.as_deref(),
        reader: None,
        merged: None,
    };
    if let Some(refusal) = Box::pin(check_reading(database, me, tx, &query, &asks)).await {
        return Some(refusal);
    }
    if !policies {
        return None;
    }
    let message = "an expression that reads a table with row-level security is not supported in a declaration";
    match me == state.principal.name {
        true => Box::pin(super::policy_paths::held_refusal(database, state, &[query], message)).await,
        false => Box::pin(held_as(database, me, tx, &query, message)).await,
    }
}

/// The refusal of what the functions `query` calls read, by the rights of
/// the session's role, which was asked for `query` itself, or of the owner of
/// a `SECURITY DEFINER` one.
pub(super) async fn called_reads_refusal(database: &Arc<Database>, state: &SessionState, query: &str) -> Option<(&'static str, String)> {
    if state.principal.may_administer() {
        return None;
    }
    let me = state.principal.name.as_str();
    let refusal = match crate::core::rql::functions::inline_calls(database, query, state.current_tx(), Some(me), true, &state.writers()).await {
        Ok(Some(text)) => match rewrite_statement_text(database, &text) {
            Ok(text) => check(database, state, &text).await,
            Err(refusal) => Some(refusal),
        },
        Err(refusal) if refusal.0 == "42501" => Some(refusal),
        Ok(None) | Err(_) => None,
    };
    match refusal {
        Some(refusal) => Some(refusal),
        None => definer_refusal(database, state, query).await,
    }
}

/// The refusal of what the declaration `stmt`, or any other DDL, reads in its
/// expressions (`lock_set::declared_queries`), by the rights of the session's
/// role: those queries are run as the statement is, and their answers become a
/// part of what it declares. A table whose policies hold the role is refused too,
/// where such a query is not held to them.
///
/// `before` is the statement before the bodies of the functions it calls
/// were put in: what it reads was asked then, and only what they brought is
/// asked now, whoever wrote the statement out.
pub(super) async fn declared_reads_refusal(
    database: &Arc<Database>,
    state: &SessionState,
    resolved: bool,
    before: Option<&str>,
    stmt: &str,
) -> Option<(&'static str, String)> {
    use crate::core::rql::lock_set::declared_queries;
    if state.principal.may_administer() {
        return None;
    }
    let (queries, source) = declared_queries(stmt);
    // (A `CREATE TABLE … AS` was asked as a query is, but for the bodies.)
    if queries.is_empty() || (source && before.is_none()) {
        return None;
    }
    let mut asked = before.map(|before| declared_queries(before).0).unwrap_or_default();
    // What a function reads for a value a table keeps (a DEFAULT, a CHECK, a
    // generated column, USING) is held to the policies as it is worked out.
    let kept = before.is_some() && crate::core::rql::views::table_ddl(stmt).is_some();
    let temporaries = |query: &str| if resolved { None } else { temp_tables::rewrite(&state.temp_tables, query) };
    let own = own_relations(state);
    let none = std::collections::HashSet::new();
    let (me, tx) = (state.principal.name.as_str(), state.current_tx());
    // The query of a `CREATE TABLE … AS` may hold what is not the role's to
    // be asked: a view written out, a policy's own reads. What it names is
    // left at that then, and what the bodies name is asked.
    let mut named_before = std::collections::HashSet::new();
    if source && let Some(query) = asked.first() {
        let named = temporaries(query);
        let query = named.as_deref().unwrap_or(query);
        let asks = Asks {
            asked: &none,
            own: &own,
            session: Some(state.temp_session),
            engines: false,
            notes: state.rights.as_deref(),
            reader: None,
            merged: None,
        };
        if Box::pin(check_reading(database, me, tx, query, &asks)).await.is_some() {
            named_before.extend(crate::core::rql::lock_set::relation_references(query).into_iter().map(|r| r.name));
        }
    }
    for query in queries {
        if let Some(at) = asked.iter().position(|q| *q == query) {
            asked.swap_remove(at);
            continue;
        }
        // (Of a `CREATE TABLE … AS` the policies are put in the query.)
        if let Some(refusal) = Box::pin(declared_query_refusal(database, state, me, resolved, &named_before, &query, !source && !kept)).await {
            return Some(refusal);
        }
    }
    None
}

/// The tables `stmt` reads `xmin` of that would be given its column
/// (`rql::row_version`) and that the session's role may not read whole: the
/// statement changes none of them.
pub(super) async fn unread_versions(database: &Arc<Database>, state: &SessionState, stmt: &str) -> Vec<String> {
    if state.principal.may_administer() || state.system_statement || state.partition_internal || !state.role_rights() {
        return Vec::new();
    }
    let own = own_relations(state);
    unread_versions_of(database, state.principal.name.as_str(), state.current_tx(), &own, state.temp_session, stmt).await
}

/// [`unread_versions`] for `me`, a role that does not administer, with the
/// tables in `own` its own.
pub(super) async fn unread_versions_of(
    database: &Arc<Database>,
    me: &str,
    tx: Option<TxId>,
    own: &[&str],
    temp_session: u64,
    stmt: &str,
) -> Vec<String> {
    let unversioned = crate::core::rql::row_version::unversioned(database, stmt);
    if unversioned.is_empty() {
        return unversioned;
    }
    let none = std::collections::HashSet::new();
    let mut out = Vec::new();
    for table in unversioned {
        // The right to all of it: `xmin` is none of the columns a grant on
        // some of them names.
        let read = format!("SELECT * FROM {}", crate::core::rql::views::quote_ident(&table));
        let asks = Asks { asked: &none, own, session: Some(temp_session), engines: false, notes: None, reader: None, merged: None };
        if Box::pin(check_reading(database, me, tx, &read, &asks)).await.is_some() {
            out.push(table);
        }
    }
    out
}

/// The tables the session of `state` made for itself, by the names they are
/// kept under.
fn own_relations(state: &SessionState) -> Vec<&str> {
    state.own_tables.iter().chain(state.temp_tables.iter().filter(|t| !t.view).map(|t| &t.real)).map(String::as_str).collect()
}

/// `rows`, and `me` the owner of each of `own`.
fn rows_with_own(rows: &[AclRow], me: &str, own: &[&str]) -> Vec<AclRow> {
    let owned = own.iter().map(|name| AclRow {
        relation: name.to_string(),
        grantee: me.to_string(),
        privilege: "OWNER".into(),
        grantor: me.to_string(),
        grantable: false,
    });
    rows.iter().cloned().chain(owned).collect()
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
    if made_already(database, stmt, tx).await {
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
        if privileges::engine_relation(rows, &name) || privileges::open_to_all(rows, &name) || privileges::allows(rows, me, &name, "REFERENCES") {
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
            let stored = database.schema_view(&name).map_or(name, |view| view.schema().name.clone());
            return Some(("42501", format!("permission denied for table {stored}")));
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
    /// What the statement's session names its temporary tables by, where one
    /// is known: another's are refused ([`anothers_temporary`]).
    session: Option<u64>,
    /// The text is the engine's own, a step of a statement that was asked:
    /// what a write in it reads, and what it does to an index, is not the
    /// role's to be asked.
    engines: bool,
    /// Where what is allowed is noted, for the check made as a relation is
    /// opened (`core::rights`); `None` for a question no statement runs on.
    notes: Option<&'a crate::core::rights::Rights>,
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
    // (A front end makes its own tables for whoever needs them first: what is
    // recorded there was asked for with the statement it is recorded of.)
    if state.principal.may_administer() || state.view_internal || state.system_catalog || state.system_statement {
        return None;
    }
    if let Some(refusal) = unread_ddl(stmt).or_else(|| key_name_refusal(stmt)) {
        return Some(refusal);
    }
    if !(creates_schema_object(stmt) || creates_temp_object(stmt)) {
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

/// The refusal of a statement that gives a relation a name the ACL keeps
/// something else under ([`privileges::is_key`]).
fn key_name_refusal(stmt: &str) -> Option<(&'static str, String)> {
    // (Written with quotes, or it is no name. It may come as it is stored.)
    if !(stmt.contains("\"@") || stmt.contains("_0x40_")) || creates_temp_object(stmt) {
        return None;
    }
    let name = crate::core::sql_scan::shown_spaces(&new_relation_name(stmt)?).into_owned();
    if !privileges::is_key(&name) {
        return None;
    }
    Some(("42939", format!("relation name \"{name}\" is reserved for the privilege catalogue")))
}

/// The name a `CREATE` of a table, a view or a sequence gives it, or an
/// `ALTER … RENAME TO` of one, without its schema.
fn new_relation_name(stmt: &str) -> Option<String> {
    use crate::core::rql::lock_set::{Tok, column_key, is_kw, tokens_spanned};
    let words = ddl_words(stmt);
    let object = words.iter().position(|w| matches!(w.as_str(), "TABLE" | "VIEW" | "SEQUENCE" | "VAULT"))?;
    let (toks, _) = tokens_spanned(stmt);
    let kw = |i: usize, w: &str| toks.get(i).is_some_and(|t| is_kw(t, w));
    let mut at = object + 1;
    match words[0].as_str() {
        "CREATE" if kw(at, "IF") && kw(at + 1, "NOT") && kw(at + 2, "EXISTS") => at += 3,
        "CREATE" => {}
        "ALTER" => at = (at..toks.len()).find(|&i| kw(i, "RENAME") && kw(i + 1, "TO"))? + 2,
        _ => return None,
    }
    let mut name = None;
    while let Some(Tok::Word { text, quoted }) = toks.get(at) {
        name = Some(column_key(text, *quoted));
        if toks.get(at + 1) != Some(&Tok::Punct('.')) {
            break;
        }
        at += 2;
    }
    name
}

/// Whether `stmt` begins as a `CREATE`, `ALTER` or `DROP` does, whatever
/// follows those letters.
fn begins_as_ddl(stmt: &str) -> bool {
    let bytes = stmt.trim_start().as_bytes();
    ["CREATE", "ALTER", "DROP"].iter().any(|verb| bytes.get(..verb.len()).is_some_and(|w| w.eq_ignore_ascii_case(verb.as_bytes())))
}

/// The refusal of a DDL statement whose words [`ddl_words`] and the parsers
/// could cut at different places: a space in it is not an ASCII one.
fn unread_ddl(stmt: &str) -> Option<(&'static str, String)> {
    if stmt.is_ascii() || !begins_as_ddl(stmt) {
        return None;
    }
    crate::core::rql::lock_set::unclosed(stmt.trim_start(), false).map(|problem| ("42601", problem))
}

/// The first words of a `CREATE`, `ALTER` or `DROP`, in capitals, read as the
/// parsers read them: a comment is no word, and a word ends where a quote
/// begins (`TABLE"x"`). A quoted name has a `"` before it, and a sign is an
/// empty word. No word for any other statement.
fn ddl_words(stmt: &str) -> Vec<String> {
    use crate::core::rql::lock_set::{Tok, tokens_spanned};
    let stmt = crate::core::sql_scan::after_leading_comments(stmt).trim_start();
    if !["CREATE", "ALTER", "DROP"].iter().any(|verb| crate::core::sql_scan::starts_with_keyword(stmt, verb)) {
        return Vec::new();
    }
    let word = |t: &Tok<'_>| match t {
        Tok::Word { text, quoted: false } => text.to_ascii_uppercase(),
        Tok::Word { text, quoted: true } => format!("\"{}", text.to_ascii_uppercase()),
        _ => String::new(),
    };
    tokens_spanned(stmt).0.iter().take(8).map(word).collect()
}

/// `stmt` with a space for each of its comments.
fn uncommented(stmt: &str) -> std::borrow::Cow<'_, str> {
    use crate::core::sql_scan::{skip_comment, skip_quoted};
    if !(stmt.contains("--") || stmt.contains("/*")) {
        return std::borrow::Cow::Borrowed(stmt);
    }
    let bytes = stmt.as_bytes();
    let mut out = String::with_capacity(stmt.len());
    let (mut copied, mut i) = (0, 0);
    while i < bytes.len() {
        if let Some(end) = skip_comment(bytes, i) {
            out.push_str(&stmt[copied..i]);
            out.push(' ');
            i = end.max(i + 1).min(bytes.len());
            copied = i;
        } else {
            i = skip_quoted(bytes, i).map_or(i + 1, |end| end.max(i + 1));
        }
    }
    out.push_str(&stmt[copied..]);
    std::borrow::Cow::Owned(out)
}

/// Whether `words`, a statement's in capitals, make a temporary view,
/// function or procedure, which has the name the engine gave it by now.
fn makes_temp_named(words: &[String]) -> bool {
    // (The kind of what is made, not one of these words further on.)
    let kind = words.iter().position(|w| w != "RECURSIVE").filter(|&at| matches!(words[at].as_str(), "VIEW" | "FUNCTION" | "PROCEDURE"));
    // (The whole form of it: a view that is kept may begin the same way. A
    // function's has lost its quotes by the time a statement is asked about,
    // as any name before a parenthesis has: `sql_scan::catalog_syntax`.)
    kind.and_then(|at| words.get(at + 1))
        .map(|name| name.strip_prefix('"').unwrap_or(name))
        .is_some_and(|name| crate::core::rql::temp_views::shown_name(&format!("{}_", name.to_ascii_lowercase())).is_some())
}

/// Whether `stmt` creates a temporary table, view, sequence or function.
fn creates_temp_object(stmt: &str) -> bool {
    let words = ddl_words(stmt);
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
    matches!(rest.first().map(String::as_str), Some("TEMP" | "TEMPORARY")) || makes_temp_named(rest)
}

/// Whether `stmt` creates an object of the schema: a table (not a temporary
/// one), a view, a sequence, a function, a procedure, a type or a domain.
/// An index or a trigger is its table's owner's to make, and is not asked
/// about here.
fn creates_schema_object(stmt: &str) -> bool {
    let words = ddl_words(stmt);
    if words.first().map(String::as_str) != Some("CREATE") {
        return false;
    }
    let mut rest = &words[1..];
    if rest.first().map(String::as_str) == Some("OR") {
        rest = rest.get(2..).unwrap_or(&[]);
    }
    // What stands before the kind of the object.
    const BEFORE: &[&str] = &["UNLOGGED", "GLOBAL", "LOCAL", "RECURSIVE", "MATERIALIZED", "LEDGER", "FOREIGN", "ANALYTICS", "SETTLING"];
    while rest.first().is_some_and(|w| BEFORE.contains(&w.as_str())) {
        rest = &rest[1..];
    }
    if matches!(rest.first().map(String::as_str), Some("TEMP" | "TEMPORARY")) || makes_temp_named(rest) {
        return false;
    }
    matches!(
        rest.first().map(String::as_str),
        Some("TABLE" | "VIEW" | "SEQUENCE" | "FUNCTION" | "PROCEDURE" | "TYPE" | "DOMAIN" | "VAULT" | "AGGREGATE" | "COLLATION")
    )
}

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

/// [`check`] for `me`, a role that does not administer, in `tx`: the
/// refusal its privileges give `stmt`, or `None` when they allow it.
pub(crate) async fn check_role(
    database: &Arc<Database>,
    me: &str,
    tx: Option<crate::core::mvcc::transaction::TxId>,
    stmt: &str,
) -> Option<(&'static str, String)> {
    check_role_noted(database, me, tx, stmt, None).await
}

/// [`check_role`], what it allows noted in `notes`. What a native connection
/// asks before it runs a non-superuser's statement on its own path
/// (`NativeSession::checked_on_native_path`).
pub(crate) async fn check_role_noted(
    database: &Arc<Database>,
    me: &str,
    tx: Option<crate::core::mvcc::transaction::TxId>,
    stmt: &str,
    notes: Option<&crate::core::rights::Rights>,
) -> Option<(&'static str, String)> {
    let none = std::collections::HashSet::new();
    let asks = Asks { asked: &none, own: &[], session: running_session(), engines: false, notes, reader: None, merged: None };
    check_reading(database, me, tx, stmt, &asks).await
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
    let asks = Asks { asked: &none, own: &[], session: running_session(), engines: false, notes: None, reader: Some(reader), merged: None };
    check_reading(database, me, tx, stmt, &asks).await
}

/// What the session that runs this statement names its temporary tables by,
/// where it has any.
fn running_session() -> Option<u64> {
    crate::core::rql::own_temporaries::all()?.iter().find_map(|(_, real)| crate::core::rql::cte::temporary_session(real))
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

/// [`makes_nothing`], of a view's or a sequence's name too.
async fn made_already(database: &Arc<Database>, stmt: &str, tx: Option<TxId>) -> bool {
    // (A temporary one is made beside the table of its name.)
    match crate::core::rql::views::table_ddl(stmt) {
        Some(crate::core::rql::views::TableDdl::Create { name, if_not_exists: true }) if !creates_temp_object(stmt) => {
            relation_exists(database, &name, tx).await
        }
        _ => false,
    }
}

/// [`check_role`], as `asks` says.
async fn check_reading(
    database: &Arc<Database>,
    me: &str,
    tx: Option<crate::core::mvcc::transaction::TxId>,
    stmt: &str,
    asks: &Asks<'_>,
) -> Option<(&'static str, String)> {
    let answered = Answered::default();
    Box::pin(check_reading_within(database, me, tx, stmt, asks, Walk::new(&answered))).await
}

/// [`check_reading`] of a statement, or of a function's body `walk` came to.
async fn check_reading_within(
    database: &Arc<Database>,
    me: &str,
    tx: Option<crate::core::mvcc::transaction::TxId>,
    stmt: &str,
    asks: &Asks<'_>,
    walk: Walk<'_>,
) -> Option<(&'static str, String)> {
    use crate::core::rights;
    let Asks { asked, own, session, engines, notes, reader, merged } = *asks;
    let walk = Walk { session: session.or(walk.session), ..walk };
    let session = walk.session;
    let note = |name: &str, bits: u8| {
        if let Some(notes) = notes {
            notes.note(name, bits);
        }
    };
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
    let truncates = stmt.get(..8).is_some_and(|w| w.eq_ignore_ascii_case("TRUNCATE"));
    // DDL is read below by its words, as those that run it read it: with no
    // comment between them.
    let words = ddl_words(stmt);
    let plain = if truncates || !words.is_empty() { uncommented(stmt) } else { std::borrow::Cow::Borrowed(stmt) };
    let stmt = plain.trim_start();
    // Its quoted names as the catalogue spells them: a statement is asked
    // about as its client wrote it too.
    let spaced = crate::core::sql_scan::spaced_identifiers(stmt);
    let stmt = spaced.as_deref().unwrap_or(stmt);
    // A quoted name is one word here, whatever it holds. A space in one is
    // written out by now; another blank is not. (A column or an alias is
    // looked up nowhere, and may have one.)
    if let Some(name) = object_with_a_blank(stmt) {
        return Some(("0A000", format!("a name with a tab or a line break in it is not supported: {name:?}")));
    }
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
        Err(e) => return Some(privileges::unreadable("privilege", &e)),
    };
    let with_own: Vec<AclRow>;
    let rows: &[AclRow] = if own.is_empty() {
        &rows
    } else {
        with_own = rows_with_own(&rows, me, own);
        &with_own
    };
    if let Some(refusal) = Box::pin(called_table_refusal(database, stmt, tx)).await {
        return Some(refusal);
    }
    // Indexes, triggers and the non-relation objects (roles plan R1).
    let engines_drop = engines && matches!(words.as_slice(), [verb, object, ..] if verb == "DROP" && object == "INDEX");
    if !words.is_empty()
        && !engines_drop
        && let Some(refusal) = Box::pin(object_ddl_refusal(database, rows, me, stmt, tx)).await
    {
        return Some(refusal);
    }
    // Creating an object needs CREATE on the schema, which every role has
    // until it is revoked from PUBLIC (`privileges::may_create`).
    if let Some(refusal) = create_refusal(database, rows, me, stmt) {
        return Some(refusal);
    }
    // `WITH … CREATE TABLE n AS …`, the form a CREATE TABLE AS with a WITH of
    // its own is moved to: the CREATE stands behind the WITH. (A temporary
    // table's, under the name the engine gave it, was asked for as one:
    // `cte::reserved_name_refusal` keeps a client's CREATE off such names.)
    if crate::core::sql_scan::starts_with_keyword(stmt, "WITH")
        && let Ok(Some((_, rest))) = crate::core::rql::cte::split_with(stmt)
    {
        let rest = crate::core::sql_scan::after_leading_comments(&rest);
        let temporary = crate::core::rql::ctas::parse(rest)
            .is_some_and(|made| object_name(&made.name).starts_with(crate::core::rql::cte::TEMP_TABLE_PREFIX));
        if !temporary && let Some(refusal) = create_refusal(database, rows, me, rest) {
            return Some(refusal);
        }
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
    // Table DDL: the owner's alone. A `CREATE TABLE … AS` reads its query,
    // which is checked below as any read.
    if let [verb, object, ..] = words.as_slice()
        && matches!(verb.as_str(), "ALTER" | "DROP")
        && object == "TABLE"
    {
        let Some(names) = changed_tables(stmt) else {
            return Some(("42601", format!("syntax error: the table of this {verb} TABLE could not be read")));
        };
        for name in names {
            #[cfg(any(test, feature = "test_tokens"))]
            if rights::test_hooks::passed_over(&name) {
                continue;
            }
            if let Some(refusal) = table_owner_refusal(database, rows, me, &name, tx).await {
                return Some(refusal);
            }
            // (A dropped one's owner is forgotten before it goes.)
            note(&name, rights::CHANGE);
        }
        return if engines { None } else { references_refusal(database, rows, me, stmt, tx).await };
    }
    if !engines && let Some(refusal) = references_refusal(database, rows, me, stmt, tx).await {
        return Some(refusal);
    }
    if !engines && let Some(refusal) = Box::pin(maintenance_refusal(database, rows, me, stmt, tx, notes)).await {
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
    if truncates {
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
            if anothers_temporary(rows, session, name) && relation_exists(database, name, tx).await {
                return Some(("42501", format!("permission denied for table {name}")));
            }
            if relation_exists(database, name, tx).await && !privileges::allows(rows, me, name, "TRUNCATE") {
                return Some(("42501", format!("permission denied for table {name}")));
            }
            note(name, rights::CHANGE);
        }
        if truncate.restart_identity {
            return Box::pin(restart_refusal(database, rows, me, &emptied, tx)).await;
        }
        return None;
    }
    // Where the relations stand whose rows it locks. (MySQL's LOCK IN SHARE
    // MODE and SQL Server's HOLDLOCK are written `FOR SHARE` too, and need no
    // more than SELECT there.)
    let (for_update, for_share) = row_locks(stmt);
    let locked = match for_update || for_share && !engines && !crate::core::statement_clock::front_end() {
        true => crate::core::rql::lock_set::locked_starts(stmt),
        false => Vec::new(),
    };
    for r in crate::core::rql::lock_set::relation_references(stmt) {
        #[cfg(any(test, feature = "test_tokens"))]
        if rights::test_hooks::passed_over(&r.name) {
            continue;
        }
        if anothers_temporary(rows, session, &r.name) && relation_exists(database, &r.name, tx).await {
            return Some(("42501", format!("permission denied for table {}", r.name)));
        }
        if not_asked(rows, &r.name)
            || !r.is_written() && crate::core::rql::catalog_views::is_the_catalogues(&stmt[r.span.clone()])
            || !relation_exists(database, &r.name, tx).await
        {
            continue;
        }
        // (Noted already, as far as that step goes.)
        if engines && notes.is_some_and(|notes| notes.steps_on(&r.name)) && is_engines_own(stmt, r.span.start) {
            continue;
        }
        let merged = merged == Some(r.name.as_str());
        // A right to write is noted as one to read only for a role that may
        // read some of the table: which columns is weighed here.
        let readable = !r.is_written()
            || merged
            || privileges::allows(rows, me, &r.name, "SELECT")
            || !privileges::granted_columns(rows, me, &r.name, "SELECT").is_empty();
        let mut allowed = if readable { rights::READ } else { 0 };
        // What this reference does, from the keyword written before it, so
        // a data-modifying CTE (`WITH d AS (DELETE FROM t …) SELECT …`)
        // needs DELETE on t, not SELECT (roles plan R1).
        let privilege = if !r.is_written() {
            "SELECT"
        } else {
            match written_as(stmt, r.span.start) {
                Some(privilege) => privilege,
                None if write != "SELECT" => write,
                // Written, by words this does not know: every right to write
                // it is asked for.
                None => {
                    if ["INSERT", "UPDATE"].iter().any(|p| !privileges::allows(rows, me, &r.name, p)) {
                        return Some(("42501", format!("permission denied for table {}", r.name)));
                    }
                    allowed |= rights::WRITES;
                    "DELETE"
                }
            }
        };
        if privilege == "SELECT" && asked.contains(&r.name) {
            note(&r.name, allowed);
            continue;
        }
        if let Some(may) = may_read_sequence(database, rows, me, &r.name).await {
            if !may {
                return Some(("42501", format!("permission denied for sequence {}", r.name)));
            }
            note(&r.name, rights::READ);
            continue;
        }
        let view = match crate::core::rql::views::lookup(database, &r.name, tx).await {
            Ok(view) => view,
            Err(e) => return Some(privileges::unreadable("view", &e.to_string())),
        };
        let noun = if view.is_some() { "view" } else { "table" };
        // A locking read needs UPDATE besides SELECT, as in PostgreSQL: on
        // one column is enough.
        if privilege == "SELECT"
            && !merged
            && locked.contains(&r.span.start)
            && !privileges::allows(rows, me, &r.name, "UPDATE")
            && privileges::granted_columns(rows, me, &r.name, "UPDATE").is_empty()
        {
            return Some(("42501", format!("permission denied for {noun} {}", r.name)));
        }
        let rest = stmt.get(r.span.end..).unwrap_or("");
        let on_conflict = privilege == "INSERT" && set_on_conflict(rest).is_some();
        let reads_asked = !engines && !asked.contains(&r.name);
        // Another front end's INSERT reads back the id its row was given, for
        // what that server tells its client (the last id): the role's own
        // row, so a client that passed for one learns nothing by it. Anything
        // else a write reads is asked of every client, and the id too where
        // it may be that of a row that was there (`DO UPDATE`).
        let own_id = match privilege == "INSERT" && crate::core::statement_clock::front_end() && !on_conflict {
            true => drawn_column(database, &r.name),
            false => None,
        };
        let refused = if merged {
            false
        } else if privileges::allows(rows, me, &r.name, privilege) {
            privilege != "SELECT" && reads_asked && {
                (privilege == "INSERT" && !may_update_on_conflict(database, rows, me, &r.name, rest))
                    || (!privileges::allows(rows, me, &r.name, "SELECT")
                        && !reads_suffice(database, rows, tx, me, &r.name, stmt, privilege, own_id.as_deref()).await)
            }
        } else {
            !columns_suffice(database, rows, tx, me, &r, privilege, stmt, reads_asked, own_id.as_deref()).await
        };
        if refused {
            return Some(("42501", format!("permission denied for {noun} {}", r.name)));
        }
        allowed |= match privilege {
            "INSERT" if on_conflict => rights::INSERT | rights::UPDATE,
            "INSERT" => rights::INSERT,
            "UPDATE" => rights::UPDATE,
            "DELETE" => rights::DELETE,
            _ if for_update || for_share || r.locking => rights::LOCK,
            _ => 0,
        };
        // The functions its `DEFAULT`s call are called by who writes the row.
        if matches!(privilege, "INSERT" | "UPDATE") {
            let taken = defaults_taken(database, &r.name, privilege, rest);
            if !taken.is_empty()
                && let Some(refusal) = Box::pin(default_refusal(database, me, tx, &taken)).await
            {
                return Some(refusal);
            }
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
        let read_view = view.is_some();
        if let Some(view) = view
            && (privilege == "SELECT" || view.kind != crate::core::rql::views::ViewKind::View)
            && let Some(refusal) = view_owner_refusal(database, rows, tx, &view, reader.unwrap_or(Some(me)), privilege, false, walk).await
        {
            return Some(refusal);
        }
        note(&r.name, allowed);
        if read_view && let Some(notes) = notes {
            notes.lend(stmt);
        }
    }
    None
}

/// Whether the relation at `at` of `stmt`, a `SELECT … FROM t WHERE (…)` or an
/// `UPDATE t SET …` the engine wrote, is the one it is a statement on: what a
/// client's expression or a function's body in it reads is in parentheses.
fn is_engines_own(stmt: &str, at: usize) -> bool {
    use crate::core::sql_scan::starts_with_keyword;
    stmt.get(..at).is_some_and(|before| {
        !before.contains('(') && ["SELECT", "UPDATE"].iter().any(|verb| starts_with_keyword(before.trim_start(), verb))
    })
}

/// The refusal of `stmt` where it names a relation as no name is written, or
/// calls a table (`FROM t()`), which PostgreSQL looks up as a function. The
/// calls that read the session are written out of a statement before it is
/// asked for (`session_values::relations_written_out`): one that is in `stmt`
/// is read as any other.
async fn called_table_refusal(
    database: &Arc<Database>,
    stmt: &str,
    tx: Option<crate::core::mvcc::transaction::TxId>,
) -> Option<(&'static str, String)> {
    use crate::core::rql::functions::{self, RoutineKind};
    let calls = match crate::core::rql::lock_set::called_in_lists(stmt) {
        Ok(calls) => calls,
        Err(problem) => return Some(("42601", problem)),
    };
    for call in calls {
        if !database.has_table(&call.name)
            || crate::core::rql::catalog_views::is_catalog_view(&call.name)
            || (call.plain
                && crate::core::rql::table_functions::is_row_function(&call.name)
                && crate::core::rql::table_functions::computes(&call.text))
        {
            continue;
        }
        // A routine's, where the call is one its body is put in for
        // (`functions::inline_calls`).
        let is_routine = functions::may_call_a_routine(database, &call.head).await
            && functions::called_routines(database, &call.head).contains(&call.routine)
            && functions::load(database, Some(&call.routine), tx)
                .await
                .is_ok_and(|routines| routines.iter().any(|r| r.kind == RoutineKind::Function));
        if !is_routine {
            return Some(("42883", format!("function {}() does not exist", call.name)));
        }
    }
    None
}

/// [`called_table_refusal`] of `stmt` with the bodies of its SECURITY DEFINER
/// functions, or the queries of its views, put in, which the check before
/// that did not see; of the queries in its expressions, if it is a
/// declaration.
pub(super) async fn bodies_refusal(
    database: &Arc<Database>,
    tx: Option<crate::core::mvcc::transaction::TxId>,
    stmt: &str,
) -> Option<(&'static str, String)> {
    if !crate::core::rql::lock_set::is_declaration(stmt) {
        return called_table_refusal(database, stmt, tx).await;
    }
    for query in crate::core::rql::lock_set::declared_queries(stmt).0 {
        if let Some(refusal) = called_table_refusal(database, &query, tx).await {
            return Some(refusal);
        }
    }
    None
}

/// [`called_table_refusal`] of `text`, a policy's expression in a statement,
/// into which the session's values are put after this.
pub(crate) async fn policy_calls_refusal(
    database: &Arc<Database>,
    tx: Option<crate::core::mvcc::transaction::TxId>,
    text: &str,
) -> Option<(&'static str, String)> {
    let written = session_values::relations_written_out(text);
    called_table_refusal(database, written.as_deref().unwrap_or(text), tx).await
}

/// The first name in `stmt` that holds a blank other than a space and may be
/// a relation's, a `WITH` query's, a function's or, in a statement that is no
/// query, that of an object it makes or changes.
fn object_with_a_blank(stmt: &str) -> Option<String> {
    use crate::core::rql::lock_set::{Tok, cte_items, function_references, is_kw, relation_references, tokens_spanned};
    let blank = |c: char| c.is_whitespace() && c != ' ';
    if !stmt.contains('"') || !stmt.contains(blank) {
        return None;
    }
    let (toks, spans) = tokens_spanned(stmt);
    let kw = |i: usize, w: &str| toks.get(i).is_some_and(|t| is_kw(t, w));
    let any = |i: usize, words: &[&str]| words.iter().any(|w| kw(i, w));
    let holds = |i: usize| matches!(toks.get(i), Some(Tok::Word { text, quoted: true }) if text.contains(blank));
    if !(0..toks.len()).any(&holds) {
        return None;
    }
    let mut named = vec![false; toks.len()];
    for item in cte_items(&toks) {
        named[item.name_at] = true;
    }
    for r in relation_references(stmt).into_iter().chain(function_references(stmt)) {
        // (A function's reaches to its closing parenthesis.)
        let first = spans.partition_point(|s| s.start < r.span.start);
        let mut i = first;
        while i < toks.len() && spans[i].start < r.span.end && (i == first || toks[i] == Tok::Punct('.') || toks[i - 1] == Tok::Punct('.')) {
            named[i] = true;
            i += 1;
        }
    }
    let queries = ["SELECT", "INSERT", "UPDATE", "DELETE", "MERGE", "WITH", "VALUES", "EXPLAIN"];
    let query = any(0, &queries) || toks.first() == Some(&Tok::Punct('('));
    let of_a_table = kw(0, "ALTER") && kw(1, "TABLE");
    // Its function comes after the `AS` of a transition table.
    let trigger = kw(0, "CREATE") && (1..4).any(|i| kw(i, "TRIGGER"));
    // `UPDATE OF a, b ON t` of a trigger, `INHERITS (a, b)`.
    let (mut columns, mut depth, mut parents) = (false, 0usize, None);
    for i in 0..toks.len() {
        match &toks[i] {
            Tok::Punct('(') => {
                depth += 1;
                if i > 0 && kw(i - 1, "INHERITS") {
                    parents = Some(depth);
                }
            }
            Tok::Punct(')') => {
                if parents == Some(depth) {
                    parents = None;
                }
                depth = depth.saturating_sub(1);
            }
            _ => {}
        }
        // The query or the condition a statement ends with.
        if !query && !trigger && depth == 0 && any(i, &["AS", "WHERE"]) {
            break;
        }
        if kw(i, "OF") && i > 0 && kw(i - 1, "UPDATE") {
            columns = true;
        } else if kw(i, "ON") {
            columns = false;
        }
        if !holds(i) {
            continue;
        }
        // Where the name begins that this is a part of, and what is before
        // it.
        let mut start = i;
        while start >= 2 && toks[start - 1] == Tok::Punct('.') && matches!(toks[start - 2], Tok::Word { .. }) {
            start -= 2;
        }
        let mut before = start.checked_sub(1);
        while let Some(at) = before.filter(|at| any(*at, &["IF", "NOT", "EXISTS", "ONLY"])) {
            before = at.checked_sub(1);
        }
        let after = |words: &[&str]| before.is_some_and(|at| any(at, words));
        let qualifies = toks.get(i + 1) == Some(&Tok::Punct('.'));
        let called = toks.get(i + 1) == Some(&Tok::Punct('('));
        named[i] |= if query {
            // (`FROM (…) AS "q"(a)`, `FROM (…) "q"(a)`: an alias.)
            let alias = after(&["AS"]) || before.is_some_and(|at| toks[at] == Tok::Punct(')'));
            (called && !alias) || after(&["INTO", "TABLE"])
        } else if depth == 0 || parents == Some(depth) {
            // `RENAME a TO b`, not `RENAME TO b` or `OWNER TO b`.
            let new_column = after(&["TO"]) && !before.and_then(|at| at.checked_sub(1)).is_some_and(|at| any(at, &["RENAME", "OWNER"]));
            let column = columns
                || (after(&["COLUMN"]) && !qualifies)
                || (of_a_table && (after(&["ADD", "ALTER", "DROP", "RENAME"]) || new_column));
            !column
        } else {
            called || after(&["REFERENCES", "LIKE", "FROM", "JOIN", "INTO", "TABLE"])
        };
    }
    let at = (0..toks.len()).find(|&i| named[i] && holds(i))?;
    match toks[at] {
        Tok::Word { text, quoted } => Some(crate::core::rql::lock_set::word_text(text, quoted)),
        _ => None,
    }
}

/// The tables the MySQL and SQL Server front ends keep for every role, written
/// by their own statements alone (`PgBridge::system_query`). Releases before
/// 1.2.10 recorded the role whose statement came first as the owner.
const FRONT_ENDS_OWN: [&str; 4] = ["__rdb_routines", "__rdb_mysql_on_update", "__rdb_mysql_names", "__rdb_tds_names"];

/// Whether `name` is a relation the engine keeps for itself and names in the
/// statements it writes: a catalogue, which the catalogue guard keeps clients
/// off, or a statement's own temporary. A table a client made under such a
/// name has an owner, and is asked about as any, but for SQL Server's `##t`,
/// which is every session's (`mssql::conn`, `temp_name`), and one an earlier
/// release made (`privileges::open_to_all`).
pub(crate) fn not_asked(rows: &[AclRow], name: &str) -> bool {
    if name.starts_with("__rdb_tmp_tds_global_") || FRONT_ENDS_OWN.contains(&name) || privileges::open_to_all(rows, name) {
        return true;
    }
    ["__rdb_", crate::core::rql::cte::TEMP_TABLE_PREFIX, crate::core::rql::catalog_views::TEMP_PREFIX]
        .iter()
        .any(|prefix| name.starts_with(prefix))
        && privileges::owner_of(rows, name).is_none()
}

/// Whether `name` is the real name of a session's temporary table, and not
/// of `session`'s, nor of one `rows` say is the role's own (`rows_with_own`):
/// the catalogue has no owner for one, so that a text that names it is
/// refused here. With no `session` known, any session's is. So is a relation
/// another statement running now made for itself (a `WITH` item's).
fn anothers_temporary(rows: &[AclRow], session: Option<u64>, name: &str) -> bool {
    let anothers = match crate::core::rql::cte::temporary_session(name) {
        Some(of) => Some(of) != session,
        None => crate::core::database::is_statement_scoped(name) && crate::core::cancel::is_temporary_of_another(name),
    };
    anothers && privileges::owner_of(rows, name).is_none()
}

/// The refusal of what only the owner of table `name` may do; `None` for its
/// owner, and for a name that is no relation, which is the statement's to
/// report (42P01, or nothing for `IF EXISTS`).
async fn table_owner_refusal(
    database: &Arc<Database>,
    rows: &[AclRow],
    me: &str,
    name: &str,
    tx: Option<TxId>,
) -> Option<(&'static str, String)> {
    // The name it is kept by: the engine finds a table in another case too.
    let name = database.resolve_key(name).unwrap_or_else(|| name.to_string());
    if !relation_exists(database, &name, tx).await || privileges::owns(rows, me, &name) {
        return None;
    }
    Some(("42501", format!("must be owner of table {name}")))
}

/// The tables an `ALTER TABLE` or a `DROP TABLE` changes, as the catalogue
/// guards read them and as those that run it do: a name either finds is one.
/// `None` when it cannot be read.
fn changed_tables(stmt: &str) -> Option<Vec<String>> {
    use crate::core::rql::lexer_alter::{expand_multi_drop, parse_alter_table_actions, parse_drop_table};
    use crate::core::rql::views::TableDdl;
    let mut names = match crate::core::rql::views::table_ddl(stmt)? {
        TableDdl::Drop { names, .. } => names,
        TableDdl::Alter { name, .. } => vec![name],
        TableDdl::Create { .. } => return None,
    };
    if let Ok(actions) = parse_alter_table_actions(stmt) {
        names.extend(actions.into_iter().map(|a| a.table_name));
    }
    let trimmed = stmt.trim().trim_end_matches(';').trim_end();
    for one in expand_multi_drop(trimmed).unwrap_or_else(|| vec![trimmed.to_string()]) {
        if let Ok((name, _)) = parse_drop_table(&one) {
            names.push(name);
        }
    }
    names.dedup();
    Some(names)
}

/// The refusal of a statement that is for a table's owner, or for a role it
/// gave a right to, and names it in words no scan of what a statement reads
/// finds: a `COMMENT ON` a relation or its column, a `LOCK TABLE`, a `VACUUM`.
/// (What other objects a comment is on is asked where it is stored:
/// `comments::store`.) A `VACUUM` that names no table and only frees rows is
/// anyone's; one that rewrites every table is the database's owner's. (A
/// session's is not refused: [`vacuum_share`].)
async fn maintenance_refusal(
    database: &Arc<Database>,
    rows: &[AclRow],
    me: &str,
    stmt: &str,
    tx: Option<TxId>,
    notes: Option<&crate::core::rights::Rights>,
) -> Option<(&'static str, String)> {
    use crate::core::mvcc::table_locks::PgLockMode;
    use crate::core::sql_scan::starts_with_keyword;
    let stmt = stmt.trim_start();
    if starts_with_keyword(stmt, "COMMENT") {
        use crate::core::rql::comments::{self, Target};
        return match comments::parse(stmt) {
            Some(Ok(comments::Comment { target: Target::Relation(name) | Target::Column { table: name, .. }, .. })) => {
                table_owner_refusal(database, rows, me, &name, tx).await
            }
            _ => None,
        };
    }
    if starts_with_keyword(stmt, "LOCK") {
        let Some(Ok(lock)) = crate::core::rql::row_lock::parse_lock_table(stmt) else {
            return None;
        };
        let enough: &[&str] = match lock.mode {
            PgLockMode::AccessShare => &["SELECT", "INSERT", "UPDATE", "DELETE", "TRUNCATE", "MAINTAIN"],
            PgLockMode::RowShare | PgLockMode::RowExclusive => &["INSERT", "UPDATE", "DELETE", "TRUNCATE", "MAINTAIN"],
            _ => &["UPDATE", "DELETE", "TRUNCATE", "MAINTAIN"],
        };
        for name in lock.tables {
            let name = database.resolve_key(&name).unwrap_or(name);
            #[cfg(any(test, feature = "test_tokens"))]
            if crate::core::rights::test_hooks::passed_over(&name) {
                continue;
            }
            if !privileges::open_to_all(rows, &name)
                && relation_exists(database, &name, tx).await
                && !enough.iter().any(|p| privileges::allows(rows, me, &name, p))
            {
                return Some(("42501", format!("permission denied for table {name}")));
            }
            if let Some(notes) = notes {
                notes.note(&name, crate::core::rights::LOCK);
            }
        }
        return None;
    }
    if !starts_with_keyword(stmt, "VACUUM") {
        return None;
    }
    let Some(crate::core::rql::lexer_s1::QueryPurpose::Vacuum(vacuum)) = recognize_query_purpose(stmt) else {
        return None;
    };
    match vacuum.table_name {
        Some(name) => {
            let name = database.resolve_key(&name).unwrap_or(name);
            if privileges::allows(rows, me, &name, "MAINTAIN") {
                return None;
            }
            table_owner_refusal(database, rows, me, &name, tx).await
        }
        None if (vacuum.full || vacuum.recompress) && !privileges::owns(rows, me, privileges::DATABASE_KEY) => {
            Some(("42501", format!("must be owner of database {} to rewrite all its tables", database.name)))
        }
        None => None,
    }
}

/// What a role's `VACUUM` does when it may not do all it says.
pub(super) struct VacuumShare {
    /// One statement for each table it may vacuum.
    pub(super) run: Vec<String>,
    /// The tables it may not, which are passed over with a warning.
    pub(super) skipped: Vec<String>,
}

/// The share of `VACUUM t`, or of one that rewrites every table, the session's
/// role may run: PostgreSQL warns of a table that is another's and goes on.
/// `None` when the statement runs as written, or is refused ([`check`]).
pub(super) async fn vacuum_share(database: &Arc<Database>, state: &SessionState, stmt: &str) -> Option<VacuumShare> {
    if !crate::core::sql_scan::starts_with_keyword(stmt.trim_start(), "VACUUM") {
        return None;
    }
    let Some(crate::core::rql::lexer_s1::QueryPurpose::Vacuum(vacuum)) = recognize_query_purpose(stmt) else {
        return None;
    };
    let rows = privileges::load_shared(database, state.current_tx()).await.ok()?;
    let me = state.principal.name.as_str();
    let rows = rows_with_own(&rows, me, &own_relations(state));
    let may = |table: &str| privileges::allows(&rows, me, table, "MAINTAIN") || privileges::owns(&rows, me, table);
    let there = |table: &str| database.has_table(table) || database.is_partitioned(table);
    if let Some(name) = vacuum.table_name {
        let kept = database.resolve_key(&name).unwrap_or(name);
        return (there(&kept) && !may(&kept)).then(|| VacuumShare { run: Vec::new(), skipped: vec![kept] });
    }
    if !(vacuum.full || vacuum.recompress) || privileges::owns(&rows, me, privileges::DATABASE_KEY) {
        return None;
    }
    let options = [(vacuum.full, "FULL"), (vacuum.recompress, "RECOMPRESS")];
    let options: Vec<&str> = options.into_iter().filter(|(on, _)| *on).map(|(_, option)| option).collect();
    let mut names = database.table_names();
    names.extend(database.partitioned_tables_all().iter().map(|t| t.name().to_string()));
    names.sort();
    names.dedup();
    let (mine, others): (Vec<String>, Vec<String>) = names.into_iter().partition(|name| may(name));
    Some(VacuumShare {
        run: mine
            .iter()
            .map(|name| format!("VACUUM ({}) {}", options.join(", "), crate::core::value_codec::double_quoted(name)))
            .collect(),
        // (Not the engine's own, which no client named.)
        skipped: others.into_iter().filter(|name| !name.starts_with("__") && name != crate::auth::ROLE_TABLE).collect(),
    })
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
        // `None` for one whose list cannot be read, which may assign any.
        let assigned = assigned_by(privilege, rest);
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
    let assigned = assigned_by(privilege, rest);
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

/// Whether `stmt` has a `*` outside quotes and comments that is not
/// `count(*)`'s.
pub(crate) fn star_outside_count(stmt: &str) -> bool {
    use crate::core::sql_scan::{skip_comment, skip_quoted};
    let b = stmt.as_bytes();
    let mut i = 0;
    while i < b.len() {
        if let Some(end) = skip_comment(b, i).or_else(|| skip_quoted(b, i)) {
            i = end.max(i + 1);
            continue;
        }
        if b[i] == b'*' {
            let before = stmt[..i].trim_end();
            let after = stmt[i + 1..].trim_start();
            let counted = before.ends_with('(') && after.starts_with(')') && {
                let head = before[..before.len() - 1].trim_end();
                head.len() >= 5 && head[head.len() - 5..].eq_ignore_ascii_case("count")
            };
            // Multiplication, `a * b`, is no column list: a value on both
            // sides, neither a keyword (`DISTINCT *`, `ON (a) * FROM`).
            let last_word = before.rsplit(|c: char| !(c.is_ascii_alphanumeric() || c == '_')).next().unwrap_or("").to_ascii_uppercase();
            let next_word = after.split(|c: char| !(c.is_ascii_alphanumeric() || c == '_')).next().unwrap_or("").to_ascii_uppercase();
            let value_before = before.ends_with(|c: char| c.is_ascii_alphanumeric() || c == '_' || c == ')' || c == '"')
                && !matches!(last_word.as_str(), "SELECT" | "DISTINCT" | "ALL" | "RETURNING" | "BY" | "ON");
            let value_after = after.starts_with(|c: char| c.is_ascii_alphanumeric() || c == '_' || c == '(' || c == '"' || c == '\'')
                && !matches!(next_word.as_str(), "FROM" | "WHERE" | "RETURNING" | "INTO" | "EXCEPT" | "UNION" | "INTERSECT");
            let arithmetic = value_before && value_after && !before.ends_with(')') || (value_before && value_after && after.starts_with(|c: char| c.is_ascii_digit()));
            if !counted && !arithmetic {
                return true;
            }
        }
        i += 1;
    }
    false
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

/// The columns a write of `privilege` that goes on with `rest` assigns: `None`
/// for any, which an `UPDATE` whose list cannot be read may.
fn assigned_by(privilege: &str, rest: &str) -> Option<Vec<String>> {
    match privilege {
        "UPDATE" => after_set(to_its_end(rest)).map_or(Some(Vec::new()), listed_targets),
        _ => None,
    }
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
        if let Err(("42501", message)) = crate::core::rql::functions::inline_calls(database, text, tx, Some(me), true, &[]).await {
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
    let rest = to_its_end(rest);
    let mut left = Vec::new();
    if privilege == "INSERT" {
        left_by_insert(rest, columns, &mut left);
    }
    // An UPDATE's, or that of an `ON CONFLICT … DO UPDATE`.
    if let Some(list) = after_set(rest) {
        left_by_set(list, &mut left);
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
    rest = past_alias(rest);
    // The columns it names, or all of them.
    let mut targets = columns.to_vec();
    let mut named = false;
    if rest.starts_with('(')
        && let Some(close) = matching_close(rest, 0)
        && !is_query(after_leading_comments(&rest[1..close]))
    {
        targets = split_top_level(&rest[1..close], b',').into_iter().filter_map(column_of).collect();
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
    if !written.is_some_and(|w| w.iter().all(|c| granted.contains(c) || crate::core::rql::nullable::is_hidden(c) || keeps_itself(after, c))) {
        return false;
    }
    if privilege == "INSERT" && reads_asked && !may_update_on_conflict(database, rows, role, table, after) {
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
    let own = own_row_left_out(stmt);
    let stmt = &*crate::core::sql_scan::shown_capitals(own.as_deref().unwrap_or(stmt));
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

/// `stmt`, another front end's `INSERT … ON CONFLICT … DO UPDATE`, without the
/// columns of the key it names and the values of the row it gives (`excluded.c`):
/// MySQL, whose `ON DUPLICATE KEY UPDATE c = VALUES(c)` this is, takes neither
/// for a read of the table. Nor what the time it keeps in a column is set by
/// ([`kept_times`]), in an UPDATE too. `None` for any other statement. One with
/// a query after the key keeps its values: `excluded` may be a name in it.
fn own_row_left_out(stmt: &str) -> Option<String> {
    if !crate::core::statement_clock::front_end() {
        return None;
    }
    let mut edits: Vec<_> = kept_times(stmt).into_iter().flat_map(|(_, read)| read).map(|span| (span, "NULL".to_string())).collect();
    edits.extend(proposed_row(stmt).unwrap_or_default());
    (!edits.is_empty()).then(|| crate::core::sql_scan::put_in(stmt, edits))
}

/// The columns that the `SET` list of `stmt` gives the value the MySQL front
/// end gives an `ON UPDATE CURRENT_TIMESTAMP` column no statement assigns
/// (`mysql::translate::on_update_assignments`), each with where that value
/// names stored columns: `u = CASE WHEN a IS DISTINCT FROM (new a) [OR …] THEN
/// CURRENT_TIMESTAMP ELSE u END`, each `a` a column the list assigns. MySQL
/// sets the column so for an account that has UPDATE on the others alone. What
/// stands in the parentheses is the statement's own, and is not among them.
fn kept_times(stmt: &str) -> Vec<(String, Vec<std::ops::Range<usize>>)> {
    use crate::core::rql::lock_set::{find_at_depth, is_kw, tokens_spanned};
    if !crate::core::sql_scan::contains_ignore_ascii_case(stmt, b"current_timestamp") {
        return Vec::new();
    }
    let (toks, spans) = tokens_spanned(stmt);
    let Some(set) = find_at_depth(&toks, 0..toks.len(), |i| is_kw(&toks[i], "SET")) else { return Vec::new() };
    let Some(assigned) = spans.get(set).and_then(|s| stmt.get(s.end..)).and_then(listed_targets) else { return Vec::new() };
    (set + 1..toks.len()).filter_map(|at| kept_time(&toks, &spans, at, &assigned)).collect()
}

/// [`kept_times`] of the assignment whose column is the word at `at`.
fn kept_time(
    toks: &[crate::core::rql::lock_set::Tok<'_>],
    spans: &[std::ops::Range<usize>],
    at: usize,
    assigned: &[String],
) -> Option<(String, Vec<std::ops::Range<usize>>)> {
    use crate::core::rql::lock_set::{Tok, column_key, find_at_depth, is_kw, word_text};
    let words = |i: usize, words: &[&str]| words.iter().enumerate().all(|(n, w)| toks.get(i + n).is_some_and(|t| is_kw(t, w)));
    if toks.get(at + 1) != Some(&Tok::Punct('=')) || !words(at + 2, &["CASE", "WHEN"]) {
        return None;
    }
    let Some(Tok::Word { text, quoted }) = toks.get(at) else { return None };
    let own = column_key(text, *quoted);
    // A column, qualified or not: its name, where it stands, what follows.
    let column = |i: usize| -> Option<(String, std::ops::Range<usize>, usize)> {
        let name = if toks.get(i + 1) == Some(&Tok::Punct('.')) { i + 2 } else { i };
        let Some(Tok::Word { text, quoted }) = toks.get(name) else { return None };
        let written = word_text(text, *quoted);
        let base = crate::core::rql::collation::companion_of(&written).map_or(written.clone(), |(base, _)| base.to_string());
        Some((base, spans.get(i)?.start..spans.get(name)?.end, name + 1))
    };
    let mut read = Vec::new();
    let mut i = at + 4;
    loop {
        let (compared, span, next) = column(i)?;
        if compared.eq_ignore_ascii_case(&own) || !assigned.iter().any(|c| c.eq_ignore_ascii_case(&compared)) {
            return None;
        }
        if !words(next, &["IS", "DISTINCT", "FROM"]) || toks.get(next + 3) != Some(&Tok::Punct('(')) {
            return None;
        }
        read.push(span);
        // The word after its parenthesis.
        i = find_at_depth(toks, next + 3..toks.len(), |_| true)?;
        if !words(i, &["OR"]) {
            break;
        }
        i += 1;
    }
    if !words(i, &["THEN", "CURRENT_TIMESTAMP", "ELSE"]) {
        return None;
    }
    let (kept, span, next) = column(i + 3)?;
    if !kept.eq_ignore_ascii_case(&own) || !words(next, &["END"]) {
        return None;
    }
    read.push(span);
    Some((own, read))
}

/// Whether `column`, which the `SET` list of `stmt` assigns, is another front
/// end's to set and not its client's ([`kept_times`]): no right on it is asked.
fn keeps_itself(stmt: &str, column: &str) -> bool {
    crate::core::statement_clock::front_end() && kept_times(stmt).iter().any(|(kept, _)| kept == column)
}

/// The edits that leave out the row an `INSERT … ON CONFLICT … DO UPDATE`
/// proposes ([`own_row_left_out`]).
fn proposed_row(stmt: &str) -> Option<Vec<(std::ops::Range<usize>, String)>> {
    use crate::core::rql::lock_set::{Tok, is_kw, past_parens, tokens_spanned};
    if !crate::core::sql_scan::contains_ignore_ascii_case(stmt, b"conflict") {
        return None;
    }
    let (toks, spans) = tokens_spanned(stmt);
    let kw = |i: usize, w: &str| toks.get(i).is_some_and(|t| is_kw(t, w));
    if !kw(0, "INSERT") {
        return None;
    }
    let key = (1..toks.len()).rev().find(|&i| kw(i, "ON") && kw(i + 1, "CONFLICT"))? + 2;
    let mut edits = Vec::new();
    let mut set = key;
    if toks.get(key) == Some(&Tok::Punct('(')) {
        set = past_parens(&toks, key);
        edits.push((spans.get(key)?.start..spans.get(set.checked_sub(1)?)?.end, String::new()));
    }
    if !(kw(set, "DO") && kw(set + 1, "UPDATE")) {
        return None;
    }
    if !(set..toks.len()).any(|i| ["SELECT", "TABLE", "FROM"].iter().any(|w| kw(i, w))) {
        let end = (set..toks.len()).find(|&i| kw(i, "RETURNING")).unwrap_or(toks.len());
        for i in set..end {
            let excluded = matches!(toks[i], Tok::Word { text, .. } if text.eq_ignore_ascii_case("excluded"));
            if excluded && toks.get(i + 1) == Some(&Tok::Punct('.')) && matches!(toks.get(i + 2), Some(Tok::Word { .. })) {
                edits.push((spans.get(i)?.start..spans.get(i + 2)?.end, "NULL".to_string()));
            }
        }
    }
    Some(edits)
}

/// The columns the `ON CONFLICT … DO UPDATE` of an INSERT sets, `after` being
/// what follows its table; `None` without one (`DO NOTHING`), `Some(None)`
/// for one whose columns cannot be read.
fn set_on_conflict(after: &str) -> Option<Option<Vec<String>>> {
    if !crate::core::sql_scan::contains_ignore_ascii_case(after, b"conflict") {
        return None;
    }
    let after = to_its_end(after);
    match crate::core::rql::lock_set::do_update_set(after) {
        Some(list) => Some(list.and_then(|at| listed_targets(&after[at..]))),
        // As the statement's own parser finds the clause.
        None => crate::core::rql::lexer_s1::split_on_conflict(after).2.map(|_| None),
    }
}

/// Whether `role` may do what an `ON CONFLICT … DO UPDATE` in the INSERT
/// into `table`, followed by `after`, does to a row that is there: UPDATE on
/// the table, or on each column it sets where those can be read. MySQL's
/// REPLACE, which sets every column of that row, takes it away and puts another
/// in its place: it asks for DELETE there.
fn may_update_on_conflict(database: &Database, rows: &[AclRow], role: &str, table: &str, after: &str) -> bool {
    let Some(targets) = set_on_conflict(after) else {
        return true;
    };
    privileges::allows(rows, role, table, "UPDATE")
        || targets.is_some_and(|targets| {
            let granted = privileges::granted_columns(rows, role, table, "UPDATE");
            let replaces = || {
                crate::core::statement_clock::front_end()
                    && privileges::allows(rows, role, table, "DELETE")
                    && database.schema_view(table).is_some_and(|view| {
                        let fields = crate::core::rql::nullable::visible_fields(&view.schema().fields);
                        fields.iter().all(|f| targets.contains(&f.name))
                    })
            };
            targets.iter().all(|c| granted.contains(c) || crate::core::rql::nullable::is_hidden(c) || keeps_itself(after, c)) || replaces()
        })
}

/// The columns an `INSERT INTO table` followed by `after` writes: those it
/// names, or as many of the table's as its first `VALUES` row has. `None`
/// when they cannot be told. `of_view` are the columns of a view.
fn insert_targets(database: &Arc<Database>, table: &str, after: &str, of_view: Option<Vec<String>>) -> Option<Vec<String>> {
    use crate::core::sql_scan::{after_leading_comments, matching_close, split_top_level, starts_with_keyword};
    let rest = past_alias(after_leading_comments(after));
    if rest.starts_with('(') {
        let list = &rest[1..matching_close(rest, 0)?];
        return split_top_level(list, b',').into_iter().map(column_of).collect();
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
            let changed = set_on_conflict(after).flatten().unwrap_or_default();
            insert_targets(database, table, after, None).map(|to| to.into_iter().chain(changed).collect())
        }
        // (A `MERGE` writes each row by a statement of its own.)
        Some("UPDATE") if !crate::core::rql::merge::is_merge(crate::core::sql_scan::after_leading_comments(stmt)) => set_targets(to_its_end(after)),
        _ => None,
    };
    columns.unwrap_or_default()
}

/// `rest`, what follows the table of an INSERT, past the alias it begins with.
fn past_alias(rest: &str) -> &str {
    use crate::core::sql_scan::{after_leading_comments, skip_quoted, starts_with_keyword};
    if !starts_with_keyword(rest, "AS") {
        return rest;
    }
    let rest = after_leading_comments(&rest["AS".len()..]);
    let word = || rest.find(|c: char| c.is_whitespace() || c == '(').unwrap_or(rest.len());
    let quoted = if rest.starts_with('"') { skip_quoted(rest.as_bytes(), 0) } else { None };
    let end = quoted.unwrap_or_else(word);
    after_leading_comments(rest.get(end..).unwrap_or(""))
}

/// What follows the first `SET` of `text` outside parentheses, read by words
/// as the parsers read it: a quote ends one (`SET"a" = 1`).
fn after_set(text: &str) -> Option<&str> {
    use crate::core::rql::lock_set::{find_at_depth, is_kw, tokens_spanned};
    if !crate::core::sql_scan::contains_ignore_ascii_case(text, b"set") {
        return None;
    }
    let (toks, spans) = tokens_spanned(text);
    let at = find_at_depth(&toks, 0..toks.len(), |i| is_kw(&toks[i], "SET"))?;
    text.get(spans.get(at)?.end..)
}

/// The columns an UPDATE's SET assigns, `None` when they cannot be read.
fn set_targets(stmt: &str) -> Option<Vec<String>> {
    listed_targets(after_set(stmt)?)
}

/// The columns assigned in the `SET` list that `list` begins with; `None`
/// when one cannot be read.
fn listed_targets(list: &str) -> Option<Vec<String>> {
    use crate::core::rql::lock_set::{Tok, find_at_depth, is_kw, tokens_spanned};
    use crate::core::sql_scan::{after_leading_comments, split_top_level};
    let (toks, spans) = tokens_spanned(list);
    let kw = |i: usize, w: &str| toks.get(i).is_some_and(|t| is_kw(t, w));
    let ends = |i: usize| {
        kw(i, "WHERE") || kw(i, "RETURNING") || (kw(i, "FROM") && !i.checked_sub(1).is_some_and(|before| kw(before, "DISTINCT")))
    };
    let end = find_at_depth(&toks, 0..toks.len(), ends).and_then(|i| spans.get(i)).map_or(list.len(), |span| span.start);
    let mut out = Vec::new();
    for assignment in split_top_level(&list[..end], b',') {
        let (toks, spans) = tokens_spanned(assignment);
        let equals = toks.iter().position(|t| *t == Tok::Punct('='))?;
        let target = after_leading_comments(&assignment[..spans.get(equals)?.start]).trim();
        // `(a, b) = (…)`.
        match target.strip_prefix('(') {
            Some(several) => {
                for column in split_top_level(several.trim_end_matches(')'), b',') {
                    out.push(column_of(column)?);
                }
            }
            None => out.push(column_of(target)?),
        }
    }
    Some(out)
}

/// The column a list of them or an assignment names: `a`, `"A"`, `t.a`,
/// `a[1]`.
fn column_of(target: &str) -> Option<String> {
    use crate::core::rql::lock_set::{Tok, column_key, tokens_spanned};
    let toks = tokens_spanned(target).0;
    let mut at = 0;
    while toks.get(at + 1) == Some(&Tok::Punct('.')) && matches!(toks.get(at + 2), Some(Tok::Word { .. })) {
        at += 2;
    }
    match toks.get(at)? {
        Tok::Word { text, quoted } => Some(column_key(text, *quoted)),
        _ => None,
    }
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
    if !begins_as_ddl(stmt) || !state.role_rights() || state.principal.may_administer() {
        return None;
    }
    if let Some(refusal) = unread_ddl(stmt) {
        return Some(refusal);
    }
    let head = ddl_words(stmt);
    let kind_at = if head.get(1).is_some_and(|w| w == "OR") { 3 } else { 1 };
    let names_one = matches!(head.get(kind_at).map(String::as_str), Some("FUNCTION" | "PROCEDURE" | "TYPE" | "DOMAIN" | "TRIGGER"));
    if !names_one {
        // One its own parser would run all the same is not run unasked.
        let run = named_objects(stmt).is_some() || matches!(crate::core::rql::triggers::parse_trigger_statement(stmt), Some(Ok(_)));
        return run.then(|| ("42601", "syntax error: the object of this statement could not be read".to_string()));
    }
    let plain = uncommented(stmt);
    let stmt = plain.trim_start();
    let tx = state.current_tx();
    let rows = match privileges::load_shared(database, tx).await {
        Ok(rows) => rows,
        Err(e) => return Some(crate::core::rql::privileges::unreadable("privilege", &e.to_string())),
    };
    // (A temporary table's trigger is asked of the session's own table.)
    let with_own = rows_with_own(&rows, &state.principal.name, &own_relations(state));
    let refusal = Box::pin(object_ddl_refusal(database, &with_own, &state.principal.name, stmt, tx)).await;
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
async fn index_owner_refusal(
    database: &Arc<Database>,
    rows: &[AclRow],
    me: &str,
    names: Vec<String>,
    tx: Option<TxId>,
) -> Option<(&'static str, String)> {
    use crate::core::database::block_ddl::{ASIDE_PREFIX, is_temporary};
    let gone = sequence_statements::dropped_in_block(database, tx);
    for name in names {
        let mut tables = index_holders(database, rows, me, &name, tx).await;
        // The session's own temporary table's is the one it takes.
        let mine = database.own_index_table(&name, |table| privileges::owns(rows, me, table)).is_some();
        match table_of_index(database, &name, tx).await {
            // (Not one a block has dropped, nor another session's.)
            Ok(Some(table))
                if !mine
                    && !table.starts_with(ASIDE_PREFIX)
                    && !is_temporary(&table)
                    && !gone.iter().any(|g| g.eq_ignore_ascii_case(&table)) =>
            {
                tables.push(table);
            }
            Ok(_) => {}
            Err(e) => return Some(privileges::unreadable("index", &e)),
        }
        if tables.iter().any(|table| !privileges::owns(rows, me, table)) {
            return Some(("42501", format!("must be owner of index {name}")));
        }
    }
    None
}

/// Every table with an index a `DROP INDEX` of `name` may take: it finds one
/// whatever the case, and two tables may each have one (over a path of a
/// document). Not what a block has set aside of a table for its ROLLBACK.
/// Nor of one the block has dropped, nor another session's temporary table;
/// the session's own temporary table that has one is the one it is of
/// (`Database::index_table`, which the DROP asks too).
async fn index_holders(database: &Arc<Database>, rows: &[AclRow], me: &str, name: &str, tx: Option<TxId>) -> Vec<String> {
    use crate::core::database::block_ddl::{ASIDE_PREFIX, COPY_PREFIX, is_temporary};
    let is = |index: &str| name.eq_ignore_ascii_case(index);
    let own = |table: &str| privileges::owns(rows, me, table);
    let mut held: Vec<String> = Vec::new();
    let mine = database.own_index_table(name, own);
    database.each_schema(|table, schema| {
        if table.starts_with(ASIDE_PREFIX) || table.starts_with(COPY_PREFIX) || mine.is_some() || is_temporary(table) {
            return;
        }
        if schema.secondary_indexes.iter().any(|i| !i.is_deleted && is(&i.name))
            || schema.unique_keys.iter().any(|k| !k.is_deleted && k.is_index() && is(&k.name))
            || schema.path_indexes.iter().any(|p| !p.is_deleted && is(&p.name))
        {
            held.push(table.to_string());
        }
    });
    let declared = Box::pin(crate::core::rql::declared_indexes::load(database, tx)).await;
    held.extend(declared.into_iter().filter(|d| is(&d.name)).map(|d| d.table));
    let gone = sequence_statements::dropped_in_block(database, tx);
    held.retain(|table| !gone.iter().any(|g| g.eq_ignore_ascii_case(table)));
    held
}

/// The refusal of a `CREATE INDEX` or a `DROP INDEX` by a role that does not
/// own the table, asked before a block locks the table for it; [`check`]
/// asks again as the statement runs. `None` for any other statement.
pub(super) async fn index_refusal(database: &Arc<Database>, state: &SessionState, stmt: &str) -> Option<(&'static str, String)> {
    if state.view_internal || state.partition_internal || state.principal.may_administer() {
        return None;
    }
    let stmt = crate::core::sql_scan::after_leading_comments(stmt);
    let words = ddl_words(stmt);
    let word = |i: usize| words.get(i).map(String::as_str).unwrap_or("");
    if !matches!((word(0), word(1)), ("CREATE" | "DROP", "INDEX")) && !matches!((word(0), word(1), word(2)), ("CREATE", "UNIQUE", "INDEX")) {
        return None;
    }
    let tx = state.current_tx();
    let me = state.principal.name.as_str();
    let rows = match privileges::load_shared(database, tx).await {
        Ok(rows) => rows,
        Err(e) => return Some(privileges::unreadable("privilege", &e)),
    };
    // A temporary table is the session's own.
    let own = own_relations(state);
    object_ddl_refusal(database, &rows_with_own(&rows, me, &own), me, stmt, tx).await
}

/// The refusal of an `ALTER TABLE … RENAME TO` the name of a table that is
/// there and that the role does not own: told before the new name is locked,
/// or the role would wait for that table and hold up all who come after. (Its
/// own it may wait for: another session may be dropping it.) Not of a table
/// the block has dropped, whose name is free to it.
pub(super) async fn taken_name_refusal(
    database: &Arc<Database>,
    state: &SessionState,
    ddl: &crate::core::rql::views::TableDdl,
) -> Option<(&'static str, String)> {
    let crate::core::rql::views::TableDdl::Alter { name, rename_to: Some(to) } = ddl else {
        return None;
    };
    if state.principal.may_administer() || !database.has_table(name) {
        return None;
    }
    let taken = database.resolve_key(to)?;
    let tx = state.current_tx();
    if taken == *name || sequence_statements::dropped_in_block(database, tx).iter().any(|gone| gone.eq_ignore_ascii_case(&taken)) {
        return None;
    }
    let rows = match privileges::load_shared(database, tx).await {
        Ok(rows) => rows,
        Err(e) => return Some(privileges::unreadable("privilege", &e)),
    };
    let own = own_relations(state);
    let rows = rows_with_own(&rows, state.principal.name.as_str(), &own);
    (!privileges::owns(&rows, state.principal.name.as_str(), &taken))
        .then(|| ("42P07", format!("relation \"{taken}\" already exists")))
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

/// Ownership of the objects that are not relations, and of what is built on
/// a table (roles plan R1):
/// - `CREATE INDEX … ON t`, `ALTER INDEX` and `DROP INDEX`: the table's owner;
/// - `CREATE TRIGGER … ON t`: the table's owner or its TRIGGER privilege;
///   `DROP TRIGGER … ON t`: the owner;
/// - functions, procedures, domains and types: their creator is recorded as
///   owner (`@function:name`, …); only the owner may replace, alter or drop
///   one, each of a list. One with no owner recorded (made before owners
///   existed) is a superuser's to change, never the first comer's.
async fn object_ddl_refusal(
    database: &Arc<Database>,
    rows: &[privileges::AclRow],
    me: &str,
    stmt: &str,
    tx: Option<TxId>,
) -> Option<(&'static str, String)> {
    use crate::core::rql::lock_set::tokens_spanned;
    use crate::core::rql::triggers::{TriggerStatement, parse_trigger_statement};
    // Asked of every statement, whose words may be millions.
    let words = ddl_words(stmt);
    let word = |i: usize| words.get(i).map(String::as_str).unwrap_or("");
    if words.is_empty() || word(1) == "TABLE" {
        return None;
    }
    let unread = |what: &str| Some(("42601", format!("syntax error: the {what} of this statement could not be read")));
    if word(0) == "CREATE" && (word(1) == "INDEX" || (word(1) == "UNIQUE" && word(2) == "INDEX")) {
        let Some(table) = indexed_table(&tokens_spanned(stmt).0) else {
            return unread("table");
        };
        return table_owner_refusal(database, rows, me, &table, tx).await;
    }
    if word(1) == "INDEX" {
        let read = if word(0) == "DROP" { dropped_indexes(&tokens_spanned(stmt).0) } else { altered_index(&tokens_spanned(stmt).0) };
        let Some(names) = read else {
            return unread("index");
        };
        return Box::pin(index_owner_refusal(database, rows, me, names, tx)).await;
    }
    // The table the statement's own parser reads: a trigger may be named `on`.
    if let Some(parsed) = parse_trigger_statement(stmt) {
        // (One that parser refuses is refused by who runs it.)
        return match parsed.ok()? {
            TriggerStatement::Create { trigger, .. } => {
                let table = database.resolve_key(&trigger.table).unwrap_or(trigger.table);
                if !relation_exists(database, &table, tx).await
                    || privileges::owns(rows, me, &table)
                    || privileges::allows(rows, me, &table, "TRIGGER")
                {
                    return None;
                }
                Some(("42501", format!("permission denied for table {table}")))
            }
            TriggerStatement::Drop { table, .. } => table_owner_refusal(database, rows, me, &table, tx).await,
        };
    }
    // Functions, procedures, domains, types.
    let at = if word(0) == "CREATE" && word(1) == "OR" { 3 } else { 1 };
    if !matches!(word(at), "FUNCTION" | "PROCEDURE" | "DOMAIN" | "TYPE") {
        return None;
    }
    let Some(named) = named_objects(stmt).or_else(|| named_by_words(stmt, at)) else {
        return unread("name");
    };
    let kind = named.kind;
    for (name, key) in named.names {
        // Another function beside those of the name is made by who owns one
        // of them; one that is there is its owner's to replace. (Asked again
        // as it is written, `routine_statements`.)
        if named.creates && matches!(kind, "function" | "procedure") {
            let mut there = match crate::core::rql::functions::load(database, Some(&name), tx).await {
                Ok(found) => found,
                Err(e) => return Some(privileges::unreadable("routine", &e)),
            };
            there.retain(|r| r.kind.noun() == kind);
            let replaces = there.iter().any(|r| routine_rights::key(r) == key);
            let may = match replaces {
                true => privileges::owns(rows, me, &key),
                false => there.is_empty() || there.iter().any(|r| privileges::owns(rows, me, &routine_rights::key(r))),
            };
            if !may {
                return Some(("42501", format!("must be owner of {kind} {name}")));
            }
            continue;
        }
        // (A type is never replaced: `already exists` is the statement's to say.)
        let made = named.creates && matches!(kind, "type" | "domain");
        // A new one is its creator's once it is made ([`own_new`]). Recorded
        // here, a CREATE that failed left the role the owner of a name nobody
        // had, and of what a superuser made under it later. One that is not
        // there is the statement's to report.
        if made || privileges::owns(rows, me, &key) || !object_exists(database, kind, &name, tx).await {
            continue;
        }
        return Some(match privileges::owner_of(rows, &key) {
            Some(owner) => ("42501", format!("must be owner of {kind} {name} (owned by {owner})")),
            // One made before owners existed is a superuser's to change.
            None => ("42501", format!("must be owner of {kind} {name}")),
        });
    }
    None
}

/// The functions, procedures, types or domains a statement makes or changes.
struct Named {
    kind: &'static str,
    /// Each with the key its rights are asked for by.
    names: Vec<(String, String)>,
    creates: bool,
}

/// What `stmt` names, as the handler that runs it reads it; `None` for any
/// other statement, and for one that handler refuses.
fn named_objects(stmt: &str) -> Option<Named> {
    use crate::core::rql::domains::{DomainStatement, parse_domain_statement};
    use crate::core::rql::functions::{RoutineStatement, parse_routine_statement};
    use crate::core::rql::user_types::{TypeStatement, parse_type_statement};
    let keyed = |kind: &'static str, names: Vec<String>, creates: bool| {
        let names = names.into_iter().map(|name| (name.clone(), format!("@{kind}:{name}"))).collect();
        Some(Named { kind, names, creates })
    };
    if let Some(parsed) = parse_type_statement(stmt) {
        return match parsed.ok()? {
            TypeStatement::Create { name, .. } => keyed("type", vec![name], true),
            TypeStatement::Drop { names, .. } => keyed("type", names, false),
            TypeStatement::AddValue { name, .. }
            | TypeStatement::Rename { name, .. }
            | TypeStatement::RenameValue { name, .. }
            | TypeStatement::Owner { name } => keyed("type", vec![name], false),
        };
    }
    if let Some(parsed) = parse_domain_statement(stmt) {
        return match parsed.ok()? {
            DomainStatement::Create(domain) => keyed("domain", vec![domain.name], true),
            DomainStatement::Drop { names, .. } => keyed("domain", names, false),
            DomainStatement::Alter { name, .. } => keyed("domain", vec![name], false),
        };
    }
    match parse_routine_statement(stmt)?.ok()? {
        RoutineStatement::Create { routine, .. } => {
            let key = routine_rights::key(&routine);
            Some(Named { kind: routine.kind.noun(), names: vec![(routine.name, key)], creates: true })
        }
        RoutineStatement::Drop { kind, targets, .. } => {
            let kind = kind.noun();
            let key = |name: &str, types: Option<Vec<String>>| match types {
                Some(types) => routine_rights::signed(kind, name, &types),
                None => format!("@{kind}:{name}"),
            };
            let names = targets
                .into_iter()
                .map(|(name, types)| {
                    let key = key(&name, types);
                    (name, key)
                })
                .collect();
            Some(Named { kind, names, creates: false })
        }
        RoutineStatement::Call { .. } => None,
    }
}

/// The object a `CREATE`, `ALTER` or `DROP` names after its kind, the word at
/// `at`: of an `ALTER FUNCTION`, and of a statement that its own parser
/// refuses.
fn named_by_words(stmt: &str, at: usize) -> Option<Named> {
    use crate::core::rql::lock_set::{Tok, is_kw, past_parens, relation_span_at, tokens_spanned};
    let (toks, spans) = tokens_spanned(stmt);
    let kw = |i: usize, w: &str| toks.get(i).is_some_and(|t| is_kw(t, w));
    let (_, kind) = [("FUNCTION", "function"), ("PROCEDURE", "procedure"), ("DOMAIN", "domain"), ("TYPE", "type")]
        .into_iter()
        .find(|(word, _)| kw(at, word))?;
    let from = if kw(at + 1, "IF") && kw(at + 2, "EXISTS") { at + 3 } else { at + 1 };
    let (name, _, next) = relation_span_at(&toks, from)?;
    let quoted = matches!(toks.get(next.checked_sub(1)?), Some(Tok::Word { quoted: true, .. }));
    let name = if quoted { name } else { name.to_ascii_lowercase() };
    let key = if matches!(kind, "function" | "procedure") && toks.get(next) == Some(&Tok::Punct('(')) {
        let last = past_parens(&toks, next).checked_sub(1)?;
        routine_rights::key_of(kind, stmt.get(spans.get(from)?.start..spans.get(last)?.end)?)
    } else {
        format!("@{kind}:{name}")
    };
    Some(Named { kind, names: vec![(name, key)], creates: kw(0, "CREATE") })
}

/// The table a `CREATE [UNIQUE] INDEX` is on, by the name it is kept under
/// (`sql_scan::SPACE_IN_NAME`); `None` when it cannot be read. What a block
/// locks for the statement (`block_ddl::targets`) is read here too: read
/// another way, it locked a table nobody had been asked about.
pub(crate) fn indexed_table(toks: &[crate::core::rql::lock_set::Tok<'_>]) -> Option<String> {
    use crate::core::rql::lock_set::{Tok, is_kw, name_at};
    let kw = |i: usize, w: &str| toks.get(i).is_some_and(|t| is_kw(t, w));
    let word = |i: usize| matches!(toks.get(i), Some(Tok::Word { .. }));
    let mut at = if kw(1, "UNIQUE") { 3 } else { 2 };
    if kw(at, "CONCURRENTLY") {
        at += 1;
    }
    if kw(at, "IF") && kw(at + 1, "NOT") && kw(at + 2, "EXISTS") {
        at += 3;
    }
    // Its name, which may be left out, and may be `on`.
    if !kw(at, "ON") || kw(at + 1, "ON") {
        if !word(at) {
            return None;
        }
        at += 1;
        while toks.get(at) == Some(&Tok::Punct('.')) && word(at + 1) {
            at += 2;
        }
    }
    if !kw(at, "ON") {
        return None;
    }
    let (name, _, next, _) = name_at(toks, at + 1)?;
    (toks.get(next) == Some(&Tok::Punct('(')) || kw(next, "USING")).then(|| name.replace(' ', crate::core::sql_scan::SPACE_IN_NAME))
}

/// The indexes a `DROP INDEX` names, as [`indexed_table`] names a table;
/// `None` when it cannot be read.
pub(crate) fn dropped_indexes(toks: &[crate::core::rql::lock_set::Tok<'_>]) -> Option<Vec<String>> {
    use crate::core::rql::lock_set::{Tok, is_kw, name_at};
    let kw = |i: usize, w: &str| toks.get(i).is_some_and(|t| is_kw(t, w));
    let mut at = 2;
    if kw(at, "CONCURRENTLY") {
        at += 1;
    }
    if kw(at, "IF") && kw(at + 1, "EXISTS") {
        at += 2;
    }
    let mut names = Vec::new();
    loop {
        let (name, _, next, _) = name_at(toks, at)?;
        names.push(name.replace(' ', crate::core::sql_scan::SPACE_IN_NAME));
        at = next;
        if toks.get(at) != Some(&Tok::Punct(',')) {
            break;
        }
        at += 1;
    }
    if kw(at, "CASCADE") || kw(at, "RESTRICT") {
        at += 1;
    }
    toks.get(at..).unwrap_or(&[]).iter().all(|t| *t == Tok::Punct(';')).then_some(names)
}

/// The index an `ALTER INDEX` names, as a list of the one.
fn altered_index(toks: &[crate::core::rql::lock_set::Tok<'_>]) -> Option<Vec<String>> {
    use crate::core::rql::lock_set::{is_kw, relation_span_at};
    let kw = |i: usize, w: &str| toks.get(i).is_some_and(|t| is_kw(t, w));
    let at = if kw(2, "IF") && kw(3, "EXISTS") { 4 } else { 2 };
    relation_span_at(toks, at).map(|(name, _, _)| vec![name.replace(' ', crate::core::sql_scan::SPACE_IN_NAME)])
}

/// Whether a function, procedure, domain or type named `name` exists.
async fn object_exists(database: &Arc<Database>, kind: &str, name: &str, tx: Option<TxId>) -> bool {
    let only = [name.to_string()];
    let found = match kind {
        "function" | "procedure" => {
            crate::core::rql::functions::load(database, Some(name), tx).await.map(|found| found.iter().any(|r| r.kind.noun() == kind))
        }
        "domain" => crate::core::rql::domains::load_own(database, Some(&only), tx).await.map(|found| !found.is_empty()),
        _ => crate::core::rql::user_types::load(database, Some(&only), tx).await.map(|found| !found.is_empty()),
    };
    // Unreadable: treated as existing, so it is not taken over.
    found.unwrap_or(true)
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
    let (update, share) = row_locks(stmt);
    update || share
}

/// Whether `stmt` takes row locks for update outside quotes and comments, and
/// whether it takes any for share.
fn row_locks(stmt: &str) -> (bool, bool) {
    use crate::core::sql_scan::{skip_comment, skip_quoted};
    // Most statements have no `for` at all: no copy, no scan.
    if !crate::core::sql_scan::contains_ignore_ascii_case(stmt, b"for") {
        return (false, false);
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
    let (mut update, mut share) = (false, false);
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
                Some("UPDATE") => update = true,
                Some("SHARE") => share = true,
                Some("KEY") if next.next() == Some("SHARE") => share = true,
                Some("NO") if next.next() == Some("KEY") => update = true,
                _ => {}
            }
        }
    }
    (update, share)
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

/// How deep views over views, and functions called by functions, are followed
/// before the check gives up and refuses: further than any schema writes them,
/// short of a stack.
const VIEW_DEPTH: usize = 32;

/// Why a statement is refused: its code and its message.
type Refusal = (&'static str, String);

/// The refusal a step of a check found, which may lead back to the check.
type Refused<'a> = std::pin::Pin<Box<dyn std::future::Future<Output = Option<Refusal>> + Send + 'a>>;

/// What one check has answered so far, by what was asked: each view and each
/// function is read once for each role. One being asked is taken as allowed
/// where it comes up again: its own answer is still to come, and a statement
/// that puts it inside itself is refused as it is expanded.
type Answered = std::sync::Mutex<std::collections::HashMap<String, Option<Refusal>>>;

/// Where a check stands among the views and the functions it follows.
#[derive(Clone, Copy)]
struct Walk<'a> {
    answered: &'a Answered,
    views: usize,
    calls: usize,
    /// Whether the functions of the views are followed: not for a query that
    /// is only stored.
    run: bool,
    /// The session of the statement ([`Asks::session`]).
    session: Option<u64>,
    /// Which of its temporary views the functions' bodies read.
    temporaries: crate::core::rql::read_as::Temporaries,
}

impl<'a> Walk<'a> {
    fn new(answered: &'a Answered) -> Self {
        Walk { answered, views: 0, calls: 0, run: true, session: None, temporaries: crate::core::rql::read_as::Temporaries::Seen }
    }

    /// Of a statement of `state`'s session.
    fn of(answered: &'a Answered, state: &SessionState) -> Self {
        Walk { session: Some(state.temp_session), temporaries: temporaries_of(state), ..Walk::new(answered) }
    }

    /// The answer to `key` when there is one; else it is being asked now.
    fn answer(&self, key: &str) -> Option<Option<Refusal>> {
        let mut answered = self.answered.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(known) = answered.get(key) {
            return Some(known.clone());
        }
        answered.insert(key.to_string(), None);
        None
    }

    fn settle(&self, key: String, refusal: Option<Refusal>) -> Option<Refusal> {
        self.answered.lock().unwrap_or_else(|e| e.into_inner()).insert(key, refusal.clone());
        refusal
    }
}

/// Whether `name` is a superuser; `None` where it is no role on record.
async fn role_on_record(database: &Arc<Database>, name: &str, tx: Option<TxId>) -> Option<bool> {
    crate::auth::lookup_role_in(database, name, tx).await.map(|role| role.is_superuser)
}

/// The refusal when `view`'s owner lacks `privilege` on a relation its query
/// reads, following views under it with their own owners' rights; `None`
/// when the owner holds every one. `reader`'s rights are asked for what a view
/// `WITH (security_invoker = true)` reads, and for what the functions it calls
/// do, as in PostgreSQL ([`called_refusal`]); `None` for a superuser. An
/// unowned view, a view nested past [`VIEW_DEPTH`], or a catalogue that cannot
/// be read refuses. `lent`: it is read under a superuser's view or function,
/// where one with no owner is a superuser's; so it is for a superuser, for
/// what no role owns was made without one, and is read as before.
#[allow(clippy::too_many_arguments)]
fn view_owner_refusal<'a>(
    database: &'a Arc<Database>,
    rows: &'a [AclRow],
    tx: Option<TxId>,
    view: &'a crate::core::rql::views::ViewDef,
    reader: Option<&'a str>,
    privilege: &'a str,
    lent: bool,
    walk: Walk<'a>,
) -> Refused<'a> {
    Box::pin(async move {
        use crate::core::rql::views::ViewKind;
        if walk.views >= VIEW_DEPTH {
            return Some(("42501", format!("permission denied for view {}: views nest too deeply to check", view.name)));
        }
        let lent = lent || reader.is_none();
        // What is kept in a materialized view is read as it is, and a REFRESH
        // writes nothing but that: its query is asked as the query it is.
        if lent && view.kind == ViewKind::Materialized || view.kind != ViewKind::View && matches!(privilege, "INSERT" | "DELETE") {
            return None;
        }
        let key = format!("view {}\0{privilege}\0{reader:?}\0{lent}", view.name);
        if let Some(known) = walk.answer(&key) {
            return known;
        }
        let walk = Walk { views: walk.views + 1, ..walk };
        let refusal = view_refusal(database, rows, tx, view, reader, privilege, lent, walk).await;
        walk.settle(key, refusal)
    })
}

/// [`view_owner_refusal`] of a view it has not answered for yet.
#[allow(clippy::too_many_arguments)]
async fn view_refusal(
    database: &Arc<Database>,
    rows: &[AclRow],
    tx: Option<TxId>,
    view: &crate::core::rql::views::ViewDef,
    reader: Option<&str>,
    privilege: &str,
    lent: bool,
    walk: Walk<'_>,
) -> Option<Refusal> {
    use crate::core::rql::views::{self, ViewKind};
    let on_record = privileges::owner_of(rows, &view.name);
    let standing = match on_record {
        Some(owner) => role_on_record(database, owner, tx).await,
        None if lent => None,
        None => return Some(("42501", format!("permission denied for view {}: it has no owner", view.name))),
    };
    // One `WITH (security_invoker = true)` is read with its reader's rights,
    // also through a view that is not, as in PostgreSQL. `None`: with a
    // superuser's.
    let owner = match (view.invoker, reader) {
        (true, None) => None,
        (true, Some(reader)) => (!crate::auth::is_superuser(database, reader, tx).await).then_some(reader),
        (false, _) => on_record.filter(|_| !standing.unwrap_or(lent)),
    };
    // (A view under a superuser's may be one of those.)
    if owner.is_some() || views::may_name_a_view(database, &view.definition).await {
        let refusal = view_reads_refusal(database, rows, tx, view, owner, reader, privilege, walk).await;
        if refusal.is_some() {
            return refusal;
        }
    }
    if !walk.run {
        return None;
    }
    // Its functions: called by who reads it. One that keeps its rows called
    // them when they were stored, and a continuous one has them called for its
    // owner.
    let caller = match view.kind {
        ViewKind::Materialized => return None,
        ViewKind::Rollup => owner,
        ViewKind::View => reader,
    };
    // (A superuser's, or one of a name that is no role's, reads the source as a
    // superuser, for whoever asks, as its refresh does.)
    if view.kind == ViewKind::Rollup && standing != Some(false) {
        let refusal = owners_bodies_refusal(database, rows, tx, &view.definition, walk).await;
        if refusal.is_some() {
            return refusal;
        }
    }
    let lenders: Vec<String> = owner.map(str::to_string).into_iter().collect();
    let definition = match crate::core::rql::functions::marked_for_owner_of(database, view.definition.clone(), rows, &view.name, tx).await {
        Ok(definition) => definition,
        Err(e) => return Some(privileges::unreadable("routine", &e)),
    };
    called_refusal(database, rows, tx, &definition, caller, Some(&lenders), walk).await
}

/// The refusal of what the query of `view` reads by the rights of `owner`, or
/// of a superuser where it is `None`, and of the views under it.
#[allow(clippy::too_many_arguments)]
async fn view_reads_refusal(
    database: &Arc<Database>,
    rows: &[AclRow],
    tx: Option<TxId>,
    view: &crate::core::rql::views::ViewDef,
    owner: Option<&str>,
    reader: Option<&str>,
    privilege: &str,
    walk: Walk<'_>,
) -> Option<Refusal> {
    use crate::core::rql::{lock_set, views};
    let spaced = crate::core::sql_scan::spaced_identifiers(&view.definition);
    // (Kept as it was written: a table named with a capital was nobody's.)
    let folded = crate::core::sql_scan::fold_unquoted_identifiers(spaced.as_deref().unwrap_or(&view.definition));
    let definition: &str = &folded;
    // Whose rows the view's own clause locks: UPDATE besides, on one column at
    // least, as for a statement that locks them.
    let locked = match privilege == "SELECT" && locking_read(definition) {
        true => lock_set::locked_starts(definition),
        false => Vec::new(),
    };
    let read = lock_set::relation_references(definition);
    // A `WITH` item is no relation of its name, the view's own among them
    // (`CREATE RECURSIVE VIEW`).
    let items = views::cte_names(definition);
    let scopes = (!items.is_empty()).then(|| crate::core::rql::call_scope::Text::new(definition));
    for r in &read {
        // (One that reads itself is refused where it is read.)
        if r.name == view.name && view.deps.contains(&view.name.to_ascii_lowercase())
            || scopes.as_ref().is_some_and(|t| t.only_items(&r.name, read.iter().filter(|o| o.name == r.name).count()))
        {
            continue;
        }
        if owner.is_some() && anothers_temporary(rows, walk.session, &r.name) && relation_exists(database, &r.name, tx).await {
            return Some(("42501", format!("permission denied for table {}", r.name)));
        }
        // (A view of a session's temporary table was made by who had it; a
        // temporary view has an owner.)
        if not_asked(rows, &r.name)
            || (r.name.starts_with(crate::core::rql::cte::SESSION_TABLE_PREFIX) && !database.views.temporary.holds(&r.name))
            || crate::core::rql::catalog_views::is_the_catalogues(&definition[r.span.clone()])
            || !relation_exists(database, &r.name, tx).await
        {
            continue;
        }
        if let Some(owner) = owner {
            if let Some(allowed) = may_read_sequence(database, rows, owner, &r.name).await {
                if !allowed {
                    return Some(denied(database, &r.name, tx).await);
                }
                continue;
            }
            if locked.contains(&r.span.start)
                && !privileges::allows(rows, owner, &r.name, "UPDATE")
                && privileges::granted_columns(rows, owner, &r.name, "UPDATE").is_empty()
            {
                return Some(denied(database, &r.name, tx).await);
            }
            if !privileges::allows(rows, owner, &r.name, privilege)
                && !(privilege == "SELECT" && reads_suffice(database, rows, tx, owner, &r.name, definition, privilege, None).await)
            {
                return Some(denied(database, &r.name, tx).await);
            }
        }
        let refusal = match views::lookup(database, &r.name, tx).await {
            Ok(Some(inner)) => view_owner_refusal(database, rows, tx, &inner, reader, privilege, owner.is_none(), walk).await,
            Ok(None) => None,
            Err(e) => Some(privileges::unreadable("view", &e)),
        };
        if refusal.is_some() {
            return refusal;
        }
    }
    None
}

/// The refusal of the functions `text` calls, by the rights of `caller`
/// (`None`: a superuser): EXECUTE on each, and what its body reads and calls
/// in turn, which is the caller's to read, or the function owner's when it is
/// `SECURITY DEFINER`.
///
/// `lenders` for a view's query: what the caller may not read, a function
/// there may still, as it always could, when the view's owner may and so may
/// the function's. The roles named are those to be asked; a superuser is not
/// among them.
fn called_refusal<'a>(
    database: &'a Arc<Database>,
    rows: &'a [AclRow],
    tx: Option<TxId>,
    text: &'a str,
    caller: Option<&'a str>,
    lenders: Option<&'a [String]>,
    walk: Walk<'a>,
) -> Refused<'a> {
    use crate::core::rql::functions;
    Box::pin(async move {
        if !functions::may_call_a_routine(database, text).await {
            return None;
        }
        // (Of several by the name, those the call may be of.)
        let called = match functions::functions_called(database, text, tx).await {
            Ok(called) => called,
            Err(e) => return Some(privileges::unreadable("routine", &e)),
        };
        for routine in &called {
            let name = &routine.name;
            let key = routine_rights::key_for(rows, routine);
            if let Some(caller) = caller
                && !privileges::may_execute(rows, caller, &key)
            {
                return Some(("42501", format!("permission denied for function {name}")));
            }
            if walk.calls >= VIEW_DEPTH {
                return Some(("54001", format!("stack depth limit exceeded: function {name} is called too deeply to check")));
            }
            let owner = privileges::owner_of(rows, &key);
            let standing = match owner {
                Some(owner) => role_on_record(database, owner, tx).await,
                None => None,
            };
            let definer = privileges::is_definer(rows, &key);
            let mut lent_by = None;
            let reader = if definer {
                match owner {
                    None if caller.is_some() => {
                        return Some((
                            "42501",
                            format!("permission denied for function {name}: a SECURITY DEFINER function with no owner"),
                        ));
                    }
                    // (For a superuser, one of a name that is no role's was
                    // made where there were none.)
                    owner => owner.filter(|_| standing == Some(false) || standing.is_none() && caller.is_some()),
                }
            } else {
                lent_by = lenders.map(|lenders| {
                    let mut all = lenders.to_vec();
                    // (No role on record can have given it this body since.)
                    if let Some(owner) = owner.filter(|owner| standing == Some(false) && !lenders.iter().any(|l| l == owner)) {
                        all.push(owner.to_string());
                    }
                    all
                });
                caller
            };
            let asked = format!("function {name}({})\0{reader:?}\0{lent_by:?}", routine.arg_types.join(","));
            if let Some(known) = walk.answer(&asked) {
                if known.is_some() {
                    return known;
                }
                continue;
            }
            let walk = Walk { calls: walk.calls + 1, ..walk };
            // One that cannot be put in is refused where it is called, or run;
            // what a `SECURITY DEFINER` one names is asked of its owner first.
            let Some(body) = functions::query_put_in(routine) else {
                if definer
                    && let Some(owner) = reader
                    && routine.language != crate::core::js::LANGUAGE
                {
                    let refusal = unread_body_refusal(database, rows, tx, routine, owner, walk).await;
                    if refusal.is_some() {
                        return walk.settle(asked, refusal);
                    }
                }
                continue;
            };
            let body = match functions::marked_for_owner_of(database, body, rows, &key, tx).await {
                Ok(body) => body,
                Err(e) => return Some(privileges::unreadable("routine", &e)),
            };
            let body = with_temporaries(database, routine, body, walk.temporaries);
            // What one calls whose `search_path` names `pg_temp` last looks
            // where it does.
            let walk = match routine.temporaries_last() {
                true => Walk { temporaries: crate::core::rql::read_as::Temporaries::Unseen, ..walk },
                false => walk,
            };
            let refusal = body_refusal(database, rows, tx, name, &body, reader, lent_by.as_deref(), walk).await;
            if refusal.is_some() {
                return walk.settle(asked, refusal);
            }
        }
        None
    })
}

/// `body`, what a call of `routine` puts in, with the session's temporary
/// views it reads by their real names. One whose `search_path` names `pg_temp`
/// last reads the permanent.
pub(crate) fn with_temporaries(
    database: &Arc<Database>,
    routine: &crate::core::rql::functions::Routine,
    body: String,
    temporaries: crate::core::rql::read_as::Temporaries,
) -> String {
    let last = if routine.temporaries_last() { permanent_first(database, &body) } else { None };
    let body = last.unwrap_or(body);
    match temporaries {
        crate::core::rql::read_as::Temporaries::Unseen => body,
        _ => temp_views::in_a_body(database, &body).unwrap_or(body),
    }
}

/// The refusal of what the body of `routine`, a `SECURITY DEFINER` function
/// that no call can put in, names and `owner` may not read.
async fn unread_body_refusal(
    database: &Arc<Database>,
    rows: &[AclRow],
    tx: Option<TxId>,
    routine: &crate::core::rql::functions::Routine,
    owner: &str,
    walk: Walk<'_>,
) -> Option<Refusal> {
    let body = match crate::core::rql::functions::body_to_read(database, &routine.body, tx, Some(owner)).await {
        Ok(text) => text.unwrap_or_else(|| routine.body.clone()),
        Err(refusal) => return Some(refusal),
    };
    // (`TABLE t` as the SELECT it is, or it named no relation.)
    let body = crate::core::sql_scan::statement_shorthands(&body).into_owned();
    let body = with_temporaries(database, routine, body, walk.temporaries);
    let spaced = crate::core::sql_scan::spaced_identifiers(&body);
    let body: &str = spaced.as_deref().unwrap_or(&body);
    for r in crate::core::rql::lock_set::relation_references(body) {
        if anothers_temporary(rows, walk.session, &r.name) && relation_exists(database, &r.name, tx).await {
            return Some(("42501", format!("permission denied for table {}", r.name)));
        }
        if not_asked(rows, &r.name)
            || crate::core::rql::catalog_views::is_the_catalogues(&body[r.span.clone()])
            || !relation_exists(database, &r.name, tx).await
        {
            continue;
        }
        if let Some(allowed) = may_read_sequence(database, rows, owner, &r.name).await {
            if !allowed {
                return Some(denied(database, &r.name, tx).await);
            }
            continue;
        }
        if !privileges::allows(rows, owner, &r.name, "SELECT") && !reads_suffice(database, rows, tx, owner, &r.name, body, "SELECT", None).await {
            return Some(denied(database, &r.name, tx).await);
        }
        let refusal = match crate::core::rql::views::lookup(database, &r.name, tx).await {
            Ok(Some(view)) => view_owner_refusal(database, rows, tx, &view, Some(owner), "SELECT", false, walk).await,
            Ok(None) => None,
            Err(e) => Some(privileges::unreadable("view", &e)),
        };
        if refusal.is_some() {
            return refusal;
        }
    }
    None
}

/// Whether `name` is a role, and no superuser.
pub(crate) async fn is_ordinary_role(database: &Arc<Database>, name: &str, tx: Option<TxId>) -> bool {
    role_on_record(database, name, tx).await == Some(false)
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
    let answered = Answered::default();
    view_owner_refusal(database, &rows, tx, view, reader, "SELECT", false, Walk::of(&answered, state)).await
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
    let rows = match privileges::load_shared(database, tx).await {
        Ok(rows) => rows,
        Err(e) => return Some(privileges::unreadable("privilege", &e)),
    };
    let answered = Answered::default();
    let mut asked: Vec<String> = Vec::new();
    for r in crate::core::rql::lock_set::relation_references(stmt) {
        // (What is written is asked as the write of what is under it.)
        if r.is_written() || asked.contains(&r.name) || privileges::owner_of(&rows, &r.name).is_none() {
            continue;
        }
        let own = privileges::owner_of(&rows, &r.name) == Some(state.principal.name.as_str());
        // The session's own views are read as it reads, but not the views of
        // others that they read. (A continuous one keeps its rows.)
        if let Ok(Some(view)) = views::lookup(database, &r.name, tx).await
            && view.kind == views::ViewKind::View
            && (!own || views::may_name_a_view(database, &view.definition).await)
            && let Some(refusal) = view_owner_refusal(database, &rows, tx, &view, None, "SELECT", true, Walk::of(&answered, state)).await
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
    let answered = Answered::default();
    for name in names {
        // (A temporary table is its session's own, and has no owner written.)
        if state.temp_tables.iter().any(|t| !t.view && t.real == *name) {
            continue;
        }
        if me.is_some() && anothers_temporary(&rows, Some(state.temp_session), name) && relation_exists(database, name, tx).await {
            return Some(("42501", format!("permission denied for table {name}")));
        }
        if not_asked(&rows, name) || !relation_exists(database, name, tx).await {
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
            && let Some(refusal) = view_owner_refusal(database, &rows, tx, &view, me, "UPDATE", false, Walk::of(&answered, state)).await
        {
            return Some(refusal);
        }
        if let Some(notes) = &state.rights {
            notes.note(name, crate::core::rights::LOCK);
        }
    }
    None
}

/// The refusal of `body`, the query of function `name`, by the rights of
/// `reader` and of `lenders` ([`called_refusal`]). It is read as it is run:
/// after the rewrites every statement's text gets, before which it may name
/// a table otherwise, or where none is looked for.
#[allow(clippy::too_many_arguments)]
fn body_refusal<'a>(
    database: &'a Arc<Database>,
    rows: &'a [AclRow],
    tx: Option<TxId>,
    name: &'a str,
    body: &'a str,
    reader: Option<&'a str>,
    lenders: Option<&'a [String]>,
    walk: Walk<'a>,
) -> Refused<'a> {
    Box::pin(async move {
        let plain = crate::core::rql::lexer_s1::strip_sql_comments(body);
        // It is put inside other text, so it has to be whole.
        if let Some(problem) = crate::core::rql::lock_set::unclosed(&plain, true) {
            return Some(("42601", format!("{problem} in the body of function {name}")));
        }
        let (text, unread) = match rewrite_statement_text(database, &plain).map(std::borrow::Cow::into_owned) {
            Ok(text) => (text, None),
            Err(refusal) => (plain.clone(), Some(refusal)),
        };
        if let Some(reader) = reader {
            let mut refusal = reads_refusal(database, rows, tx, reader, &text, unread.as_ref(), walk).await;
            if refusal.is_some()
                && let Some(lenders) = lenders
            {
                let mut lent = true;
                for lender in lenders {
                    if reads_refusal(database, rows, tx, lender, &text, unread.as_ref(), walk).await.is_some() {
                        lent = false;
                        break;
                    }
                }
                if lent {
                    refusal = views_refusal(database, rows, tx, &text, Some(reader), walk).await;
                }
            }
            if refusal.is_some() {
                return refusal;
            }
        } else if let Some(refusal) = views_refusal(database, rows, tx, &text, None, walk).await {
            return Some(refusal);
        }
        // Its calls are put in before those rewrites, and what they leave of
        // it is read for calls again.
        let refusal = called_refusal(database, rows, tx, &plain, reader, lenders, walk).await;
        if refusal.is_some() || text == plain {
            return refusal;
        }
        called_refusal(database, rows, tx, &text, reader, lenders, walk).await
    })
}

/// The refusal of what the functions `query` calls read, for a background job
/// that runs it as a superuser ([`owners_bodies_refusal`]).
pub(super) async fn bodies_of_owners_refusal(database: &Arc<Database>, tx: Option<TxId>, query: &str) -> Option<Refusal> {
    let rows = match privileges::load_shared(database, tx).await {
        Ok(rows) => rows,
        Err(e) => return Some(privileges::unreadable("privilege", &e)),
    };
    let answered = Answered::default();
    owners_bodies_refusal(database, &rows, tx, query, Walk::new(&answered)).await
}

/// The refusal of what the functions `query` calls read where it runs as a
/// superuser that did not ask for it now: each body by the rights of its
/// function's owner, who may have replaced it since, and by the policies that
/// hold that role. A superuser's may read anything, and so may one with no
/// owner on record; what those call, and what the views in them do, is asked
/// in turn. (A domain's functions are called where it is used.)
fn owners_bodies_refusal<'a>(
    database: &'a Arc<Database>,
    rows: &'a [AclRow],
    tx: Option<TxId>,
    query: &'a str,
    walk: Walk<'a>,
) -> Refused<'a> {
    use crate::core::rql::functions;
    use crate::core::rql::views::{self, ViewKind};
    Box::pin(async move {
        let mut seen = std::collections::HashSet::new();
        let mut texts = vec![query.to_string()];
        while let Some(text) = texts.pop() {
            let plain = crate::core::rql::lexer_s1::strip_sql_comments(&text);
            let with_domains = crate::core::rql::domains::rewrite(database, &plain, tx).await.ok().flatten();
            let text = with_domains.unwrap_or(plain);
            if views::may_name_a_view(database, &text).await {
                for r in crate::core::rql::lock_set::relation_references(&text) {
                    let view = match views::lookup(database, &r.name, tx).await {
                        Ok(Some(view)) => view,
                        Ok(None) => continue,
                        Err(e) => return Some(privileges::unreadable("view", &e)),
                    };
                    if !seen.insert(format!("view {}", view.name)) {
                        continue;
                    }
                    let refusal = view_owner_refusal(database, rows, tx, &view, None, "SELECT", true, walk).await;
                    if refusal.is_some() {
                        return refusal;
                    }
                    // (Its functions are called by who reads it.)
                    if view.kind == ViewKind::View {
                        match functions::marked_for_owner_of(database, view.definition, rows, &view.name, tx).await {
                            Ok(text) => texts.push(text),
                            Err(e) => return Some(privileges::unreadable("routine", &e)),
                        }
                    }
                }
            }
            if !functions::may_call_a_routine(database, &text).await {
                continue;
            }
            let called = match functions::functions_called(database, &text, tx).await {
                Ok(called) => called,
                Err(e) => return Some(privileges::unreadable("routine", &e)),
            };
            for routine in &called {
                let name = &routine.name;
                let key = routine_rights::key_for(rows, routine);
                if !seen.insert(format!("{key}/{}", routine.arg_types.join(","))) {
                    continue;
                }
                let Some(body) = functions::query_put_in(routine) else { continue };
                // (Its calls are its owner's, as they are where it is put in.)
                let body = match functions::marked_for_owner_of(database, body, rows, &key, tx).await {
                    Ok(body) => body,
                    Err(e) => return Some(privileges::unreadable("routine", &e)),
                };
                let owner = match privileges::owner_of(rows, &key) {
                    Some(owner) if role_on_record(database, owner, tx).await == Some(false) => owner,
                    _ => {
                        texts.push(body);
                        continue;
                    }
                };
                let refusal = body_refusal(database, rows, tx, name, &body, Some(owner), None, walk).await;
                if refusal.is_some() {
                    return refusal;
                }
                let message = format!("permission denied for function {name}: row-level security holds its owner on what it reads");
                if let Some((_, message)) = Box::pin(held_as(database, owner, tx, &body, &message)).await {
                    return Some(("42501", message));
                }
            }
        }
        None
    })
}

/// The refusal of the query `text` by the rights of `me`, no superuser.
/// `unread` is why it could not be rewritten, as it may be once it has its
/// arguments: any word of it may be a relation then.
fn reads_refusal<'a>(
    database: &'a Arc<Database>,
    rows: &'a [AclRow],
    tx: Option<TxId>,
    me: &'a str,
    text: &'a str,
    unread: Option<&'a Refusal>,
    walk: Walk<'a>,
) -> Refused<'a> {
    Box::pin(async move {
        if let Some(unread) = unread {
            let spaced = crate::core::sql_scan::spaced_identifiers(text);
            for word in crate::core::rql::lock_set::named_words(spaced.as_deref().unwrap_or(text)) {
                for name in [word.name.to_lowercase(), word.name] {
                    if (anothers_temporary(rows, walk.session, &name) || !not_asked(rows, &name))
                        && relation_exists(database, &name, tx).await
                        && !privileges::allows(rows, me, &name, "SELECT")
                    {
                        return Some(unread.clone());
                    }
                }
            }
        }
        let none = std::collections::HashSet::new();
        // (What a body reads is no right of the statement's role: it is lent
        // as it is opened, `rights::Rights::lend`.)
        let asks = Asks { asked: &none, own: &[], session: walk.session, engines: false, notes: None, reader: None, merged: None };
        check_reading_within(database, me, tx, text, &asks, walk).await
    })
}

/// The refusal of the views `text` reads with a superuser's rights, or with
/// those lent to `reader`: each is read with its own owner's all the same.
fn views_refusal<'a>(
    database: &'a Arc<Database>,
    rows: &'a [AclRow],
    tx: Option<TxId>,
    text: &'a str,
    reader: Option<&'a str>,
    walk: Walk<'a>,
) -> Refused<'a> {
    use crate::core::rql::views;
    Box::pin(async move {
        if !views::may_name_a_view(database, text).await {
            return None;
        }
        for r in crate::core::rql::lock_set::relation_references(text) {
            if crate::core::rql::catalog_views::is_the_catalogues(&text[r.span.clone()]) {
                continue;
            }
            let refusal = match views::lookup(database, &r.name, tx).await {
                Ok(Some(view)) => view_owner_refusal(database, rows, tx, &view, reader, "SELECT", true, walk).await,
                Ok(None) => None,
                Err(e) => Some(privileges::unreadable("view", &e)),
            };
            if refusal.is_some() {
                return refusal;
            }
        }
        None
    })
}

/// What `query` is held to as it is described for the role `me`: the notes
/// of the checks its run would make. A describe answers some subqueries to
/// learn their types; those the role may not read, or that policies hold it
/// on, are typed unread. `own` are the tables its session made.
pub(super) async fn described_as(
    database: &Arc<Database>,
    me: &str,
    tx: Option<TxId>,
    own: &[&str],
    temp_session: u64,
    query: &str,
) -> crate::core::rights::Runs {
    use crate::core::rights::{CHANGE, Opens, Rights, Runs};
    use crate::core::rql::{functions, policies, views};
    let begun = || {
        let rights = Rights::of(me, temp_session);
        own.iter().for_each(|name| rights.note(name, CHANGE));
        rights
    };
    let mut rights = begun();
    // As its run reads it: with what reads the session written out, and its
    // names as they are kept.
    let folded = crate::core::sql_scan::fold_core_statement(query);
    let written = session_values::relations_written_out(&folded);
    let text = as_it_runs(database, written.as_deref().unwrap_or(&folded));
    let text = functions::marked_for(database, &text, &[me.to_string()], tx).await.ok().flatten().unwrap_or(text);
    // (Nothing is opened for a statement with no subquery in it.)
    if text.contains('(') || views::may_name_a_view(database, &text).await {
        let none = std::collections::HashSet::new();
        let asks = Asks { asked: &none, own, session: Some(temp_session), engines: false, notes: Some(&rights), reader: None, merged: None };
        let refused = check_reading(database, me, tx, &text, &asks).await.is_some()
            || definer_refusal_of(database, Some(me), tx, &text, crate::core::rql::read_as::Temporaries::Seen).await.is_some();
        if refused {
            rights = begun();
        } else {
            if functions::may_call_a_routine(database, &text).await {
                rights.lend(&text);
            }
            let actor = policies::Actor { role: me, superuser: false };
            let _ = policies::context_noted(database, &text, &actor, tx, Some(&rights)).await;
        }
    }
    Runs::Asked(Opens::new(rights, database, tx, false, true, &text)).describing()
}

/// [`described_as`] for the role of `state`'s session.
pub(super) async fn described_for(database: &Arc<Database>, state: &SessionState, query: &str) -> crate::core::rights::Runs {
    use crate::core::rights::{Runs, Step};
    if state.principal.may_administer() {
        return Runs::Unasked(Step::Administrator);
    }
    if state.system_catalog || state.system_statement {
        return Runs::Unasked(Step::FrontEnd);
    }
    let own = own_relations(state);
    described_as(database, &state.principal.name, state.current_tx(), &own, state.temp_session, query).await
}

/// The refusal for the `SECURITY DEFINER` functions `stmt` calls, which
/// run with their owners' privileges (R2): the caller needs EXECUTE; each
/// body is read with its owner's rights ([`called_refusal`]), and a view in it
/// with its own owner's. Run after the caller's check, which did not see
/// these bodies (`functions::inline_calls` with `invokers_only`).
pub(super) async fn definer_refusal(database: &Arc<Database>, state: &SessionState, stmt: &str) -> Option<(&'static str, String)> {
    if state.principal.may_administer() {
        return None;
    }
    let me = state.principal.name.as_str();
    let answered = Answered::default();
    let refusal = definers_refusal(database, Some(me), state.current_tx(), stmt, Walk::of(&answered, state)).await;
    if refusal.is_none()
        && let Some(notes) = &state.rights
        && crate::core::rql::functions::may_call_a_routine(database, stmt).await
    {
        notes.lend(stmt);
    }
    refusal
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
    let answered = Answered::default();
    definers_refusal(database, me, tx, stmt, Walk { session: running_session(), temporaries, ..Walk::new(&answered) }).await
}

/// [`definer_refusal_of`], where `walk` stands.
async fn definers_refusal(
    database: &Arc<Database>,
    me: Option<&str>,
    tx: Option<TxId>,
    stmt: &str,
    walk: Walk<'_>,
) -> Option<(&'static str, String)> {
    if !crate::core::rql::functions::may_call_a_routine(database, stmt).await {
        return None;
    }
    let rows = match privileges::load_shared(database, tx).await {
        Ok(rows) => rows,
        Err(e) => return Some(crate::core::rql::privileges::unreadable("privilege", &e.to_string())),
    };
    if !rows.iter().any(|r| r.privilege == privileges::DEFINER) {
        return None;
    }
    called_refusal(database, &rows, tx, stmt, me, None, walk).await
}

/// `message` as a 0A000 where the policies of a table that `query` reads,
/// through a view or a function's body too, hold `role`, no superuser and not
/// the session's own (`policy_paths::held_refusal`). It is only read for its
/// relations, never run.
async fn held_as(database: &Arc<Database>, role: &str, tx: Option<TxId>, query: &str, message: &str) -> Option<(&'static str, String)> {
    use crate::core::rql::{functions, policies, read_as, view_marks, views};
    let rows = match privileges::load_settled(database, tx).await {
        Ok(rows) => rows,
        Err(e) => return Some(privileges::unreadable("privilege", &e)),
    };
    if !rows.iter().any(|r| r.privilege == policies::RLS) {
        return None;
    }
    let marks = view_marks::Marks::new(database);
    let reader = read_as::Reader { who: view_marks::Who { role: role.to_string(), superuser: false }, apart: false };
    let read = std::sync::atomic::AtomicUsize::new(0);
    let writers = [role.to_string()];
    let bodies = read_as::Bodies {
        marks: &marks,
        reader: &reader,
        callers: false,
        ask: read_as::Ask::Deeper,
        temporaries: read_as::Temporaries::Unseen,
        within: &[],
        read: &read,
        writers: &writers,
        asked: None,
    };
    // A body that cannot be put in is run instead, and held as it runs.
    let inlined = functions::inline_calls_as(database, query, tx, None, &bodies).await.ok().flatten();
    let mut grown = inlined.is_some();
    let text = inlined.unwrap_or_else(|| query.to_string());
    let mut text = crate::core::sql_scan::spaced_identifiers(&text).unwrap_or(text);
    match views::expand(database, &text, tx, views::ExpandOptions { marks: Some(&marks), ..Default::default() }).await {
        Ok(None) => {}
        Ok(Some(expanded)) => {
            grown = true;
            // (What the views call has its marks by now.)
            let bodies = read_as::Bodies { writers: &[], ..bodies };
            text = functions::inline_calls_as(database, &expanded, tx, None, &bodies).await.ok().flatten().unwrap_or(expanded);
        }
        Err(refusal) => return Some(refusal),
    }
    // A body names its tables as it is run: after the rewrites every
    // statement's text gets.
    let rewritten = rewrite_statement_text(database, &text).map(std::borrow::Cow::into_owned);
    let text = match rewritten {
        Ok(rewritten) => rewritten,
        Err(refusal) if grown => return Some(refusal),
        Err(_) => {
            let kept = crate::core::sql_scan::spaced_identifiers(&text).unwrap_or(text);
            crate::core::sql_scan::statement_shorthands(&kept).into_owned()
        }
    };
    match policies::context(database, &text, &policies::Actor { role, superuser: false }, tx).await {
        Ok(None) => None,
        Ok(Some(_)) => Some(("0A000", message.to_string())),
        Err(refusal) => Some(refusal),
    }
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

/// `SELECT … INTO t …` as the `CREATE TABLE t AS SELECT …` it is run as
/// (`sql_scan::select_into`); `None` for any other statement.
pub(super) fn select_into(stmt: &str) -> Option<String> {
    // Names as they are kept, first, as `rewrite_statement_text` has them.
    let plain = uncommented(crate::core::sql_scan::after_leading_comments(stmt));
    let spaced = crate::core::sql_scan::spaced_identifiers(&plain);
    crate::core::sql_scan::select_into(spaced.as_deref().unwrap_or(&plain))
}

/// The answer to `stmt` when it makes a table, a ledger table or a vault too,
/// under a name that is a view's or a sequence's
/// (`sequence_statements::taken_for_a_table`): the refusal, or `Ok` where `IF
/// NOT EXISTS` leaves it at a notice. `None` for any other statement, and for
/// a temporary table's, which hides what has its name.
pub(super) async fn made_over(database: &Arc<Database>, state: &SessionState, stmt: &str) -> Option<Result<(), (&'static str, String)>> {
    use crate::core::rql::views::{TableDdl, table_ddl};
    let into = select_into(stmt);
    let stmt = crate::core::sql_scan::after_leading_comments(into.as_deref().unwrap_or(stmt)).trim_start();
    if !stmt.get(..6).is_some_and(|w| w.eq_ignore_ascii_case("CREATE")) || creates_temp_object(stmt) {
        return None;
    }
    let special = match crate::core::rql::ledger_ddl::split(stmt) {
        Some(special) => Some(special.ok()?.create_sql),
        None => None,
    };
    // The name as it is kept (a body's text comes as it was written).
    let folded = crate::core::sql_scan::fold_core_statement(special.as_deref().unwrap_or(stmt));
    let spaced = crate::core::sql_scan::spaced_identifiers(&folded);
    let TableDdl::Create { name, if_not_exists } = table_ddl(spaced.as_deref().unwrap_or(&folded))? else {
        return None;
    };
    match Box::pin(sequence_statements::taken_for_a_table(database, state, &name)).await {
        Ok(false) => None,
        Ok(true) if if_not_exists => {
            crate::core::notice::push("NOTICE", "42P07", format!("relation \"{name}\" already exists, skipping"));
            Some(Ok(()))
        }
        Ok(true) => Some(Err(("42P07", format!("relation \"{name}\" already exists")))),
        Err(e) => Some(Err(("XX000", e))),
    }
}

/// The relation a `CREATE` statement makes, when it does not exist yet: a
/// table (not a temporary one), a view, a materialized view or a sequence.
pub(super) async fn about_to_create(database: &Arc<Database>, state: &SessionState, stmt: &str) -> Option<String> {
    let into = select_into(stmt);
    let stmt = into.as_deref().unwrap_or(stmt);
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
    // `CREATE ANALYTICS TABLE`, as a routine's body has it.
    let analytics = crate::core::rql::analytics::expand(stmt).and_then(Result::ok);
    let stmt = analytics.as_deref().unwrap_or(stmt);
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

/// Before `stmt` makes `name`, which [`about_to_create`] found missing: what a
/// relation gone by now left under the name goes, or its owner and grants
/// would be the new one's; and a name that takes the marker
/// (`privileges::mark_asked`) has it before there is a relation to ask about.
/// Whether the marker was written: [`not_made`] takes it back. `None` when the
/// statement makes nothing whose owner is to be written. An error is the
/// statement's.
pub(super) async fn before_create(
    database: &Arc<Database>,
    state: &SessionState,
    stmt: &str,
    name: &str,
) -> Result<Option<bool>, String> {
    // The rows under a key are not this relation's; and a failed block runs
    // nothing more.
    if privileges::is_key(name) || state.transaction.as_ref().is_some_and(|t| t.failed) {
        return Ok(None);
    }
    let read_only = state.transaction.as_ref().map_or(state.default_read_only, |t| t.read_only);
    let mark = privileges::takes_mark(name);
    if read_only || !(mark || database.has_table(privileges::ACL_TABLE)) {
        return Ok(Some(false));
    }
    // One that is refused changes nothing.
    let into = select_into(stmt);
    let made = into.as_deref().unwrap_or(stmt);
    if refused_elsewhere(database, state, stmt, made).await || schema_create_gate(database, state, made).await.is_some() {
        return Ok(Some(false));
    }
    let tx = state.current_tx();
    let _naming = match tx {
        None => Some(privileges::naming(database, name).await),
        Some(_) => None,
    };
    // Another session may have made it since: the rows are that one's.
    if relation_exists(database, name, tx).await {
        return Ok(None);
    }
    let rows = privileges::load_shared(database, tx).await?;
    // Certified replication: a row may be on this member alone (each derives
    // the first owners for itself), and its DDL never left one.
    #[cfg(feature = "sharding_raft")]
    let certified = crate::core::shard::certified::enabled();
    #[cfg(not(feature = "sharding_raft"))]
    let certified = false;
    // (Each by itself: only what was there when the relation was not.)
    for left in rows.iter().filter(|r| !certified && r.relation == name && r.privilege != privileges::ASKED) {
        use crate::auth::quote;
        let left = format!("relation = {} AND grantee = {} AND privilege = {}", quote(name), quote(&left.grantee), quote(&left.privilege));
        privileges::delete_where(database, &left, tx).await?;
    }
    if !mark || rows.iter().any(|r| r.relation == name && r.privilege == privileges::ASKED) {
        return Ok(Some(false));
    }
    privileges::mark_asked(database, name, &state.principal.name, tx).await?;
    Ok(Some(true))
}

/// Whether the statement path refuses `stmt`, a `CREATE` written out as
/// `made`, before it asks for privileges: by the operator's deny-list, or on
/// a follower of the shard's Raft group, whose refusal names the leader.
async fn refused_elsewhere(database: &Arc<Database>, state: &SessionState, stmt: &str, made: &str) -> bool {
    use crate::core::policy_hooks;
    if state.role_rights() && !state.system_catalog && !state.system_statement {
        let ctx = policy_hooks::SessionContext {
            role: &state.principal.name,
            database: &database.name,
            protocol: "pgwire",
            superuser: state.principal.superuser,
        };
        if policy_hooks::check_statement(&ctx, stmt, state.standing()).is_err() {
            return true;
        }
    }
    #[cfg(feature = "sharding_raft")]
    if crate::core::shard::raft_apply::statement_barrier(crate::core::sql_scan::after_leading_comments(made)).await.is_err() {
        return true;
    }
    #[cfg(not(feature = "sharding_raft"))]
    let _ = made;
    false
}

/// After a `CREATE` of `name` that failed: the marker [`before_create`] wrote
/// goes. (In a block it goes with the block.)
pub(super) async fn not_made(database: &Arc<Database>, state: &SessionState, name: &str) {
    if state.transaction.is_some() {
        return;
    }
    let _naming = privileges::naming(database, name).await;
    if relation_exists(database, name, None).await {
        return;
    }
    let mark = format!("relation = {} AND privilege = {}", crate::auth::quote(name), crate::auth::quote(privileges::ASKED));
    if let Err(e) = privileges::delete_where(database, &mark, None).await {
        log::warn!("the marker of \"{name}\", which was not made, stays: {e}");
    }
}

/// Whether [`ungranted_by`] has anything to look for.
pub(super) fn may_ungrant(database: &Database, stmt: &str) -> bool {
    use crate::core::sql_scan::{after_leading_comments, contains_ignore_ascii_case, starts_with_keyword};
    starts_with_keyword(after_leading_comments(stmt), "ALTER")
        && database.has_table(privileges::ACL_TABLE)
        && [&b"DROP"[..], b"ADD", b"RENAME"].iter().any(|word| contains_ignore_ascii_case(stmt, word))
}

/// The columns `stmt`, an `ALTER TABLE`, drops, renames or gives another
/// default or none: what their defaults read may be read by none after it, or
/// by a column of another name.
pub(super) fn columns_letting_go(stmt: &str) -> Vec<String> {
    use crate::core::rql::lexer_alter::{AlterAction, parse_alter_table_actions};
    if ![&b"DROP"[..], b"RENAME", b"DEFAULT"].iter().any(|word| crate::core::sql_scan::contains_ignore_ascii_case(stmt, word)) {
        return Vec::new();
    }
    let text = crate::core::rql::lexer_s1::strip_sql_comments(stmt);
    let text = crate::core::sql_scan::spaced_identifiers(&text).unwrap_or(text);
    let actions = parse_alter_table_actions(&crate::core::sql_scan::fold_core_statement(&text)).unwrap_or_default();
    actions
        .into_iter()
        .filter_map(|a| match a.action {
            AlterAction::DropColumn { name, .. } | AlterAction::SetDefault { name, .. } => Some(name),
            AlterAction::RenameColumn { from, .. } => Some(from),
            _ => None,
        })
        .collect()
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
    // The name it is kept by: the engine finds a table in another case too.
    let table = database.resolve_key(&table).unwrap_or(table);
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

/// Those of `names`, the names of columns' sequences, that are there by
/// themselves: a sequence of the catalogue, a table or a view. What is written
/// of the owner and the grants under such a name is that one's.
async fn by_themselves(database: &Arc<Database>, names: &[String], tx: Option<TxId>) -> Result<Vec<String>, String> {
    use crate::core::rql::{sequence_catalog, views};
    let mut found: Vec<String> = sequence_catalog::load(database, Some(names), tx).await?.into_iter().map(|d| d.name).collect();
    found.extend(views::views_among(database, names, tx).await?.into_iter().map(|v| v.name));
    found.extend(names.iter().filter(|n| database.resolve_key(n).as_ref() == Some(*n)).cloned());
    Ok(found)
}

/// The sequences the columns of `table` read by the names their own have.
pub(super) fn numbered_by(database: &Database, table: &str) -> Vec<String> {
    use crate::core::rql::{sequence, sequence_catalog};
    if !database.has_table(sequence_catalog::SEQUENCE_TABLE) {
        return Vec::new();
    }
    let mut read = sequence_catalog::implicit_sequences(database);
    read.retain(|(s, t, c)| t == table && sequence::sequence_name(t, c) == *s);
    read.into_iter().map(|(s, _, _)| s).collect()
}

/// A role that is no superuser gave `table` columns that read sequences by the
/// names their own have, but for those of `before`: one of them that was there
/// as another's stays that one's alone ([`privileges::APART`]). One without an
/// owner, or left to the table's, `ADD COLUMN … SERIAL` made.
pub(super) async fn tell_apart(database: &Arc<Database>, before: &[String], table: &str, tx: Option<TxId>) -> Result<(), String> {
    let mut read = numbered_by(database, table);
    read.retain(|s| !before.contains(s));
    let there = crate::core::rql::sequence_catalog::load(database, Some(&read), tx).await?;
    if there.is_empty() {
        return Ok(());
    }
    let rows = privileges::load_shared(database, tx).await?;
    let owner = privileges::owner_of(&rows, table);
    for def in there {
        let its = privileges::owner_of(&rows, &def.name);
        let left = owner.is_some_and(|owner| privileges::left_to(&rows, owner, &def.name));
        if its.is_some() && its != owner && !left && !privileges::is_apart(&rows, &def.name) {
            privileges::set_apart(database, &def.name, tx).await?;
        }
    }
    Ok(())
}

/// What was granted on the sequence of a SERIAL column of a table called
/// `name` that is gone is not granted on the new one's: a column's sequence
/// went with its table, and its rows stayed. Of one that another's table reads
/// too, what [`forget_one_sided`] says.
async fn forget_earlier_sequences(database: &Arc<Database>, name: &str, rows: &[AclRow], tx: Option<TxId>) -> Result<(), String> {
    use crate::core::rql::sequence::{sequence_name, serial_column_of};
    use crate::core::rql::sequence_catalog;
    let small = name.to_ascii_lowercase();
    let mut named: Vec<String> = rows
        .iter()
        .map(|r| &r.relation)
        .filter(|r| r.ends_with("_seq") && r.strip_prefix(&small).is_some_and(|rest| rest.starts_with('_')))
        .cloned()
        .collect();
    if named.is_empty() {
        return Ok(());
    }
    named.sort();
    named.dedup();
    // Its columns' own, by their names, and no other table's too (one whose
    // column was renamed since has it still).
    let mut columns = sequence_catalog::implicit_sequences(database);
    let own = |t: &str| t.eq_ignore_ascii_case(name);
    let numbered: Vec<String> =
        columns.iter().filter(|(s, t, c)| own(t) && sequence_name(t, c) == *s && named.contains(s)).map(|(s, _, _)| s.clone()).collect();
    Box::pin(forget_one_sided(database, name, numbered, rows, tx)).await?;
    columns.retain(|(s, t, _)| serial_column_of(t, s).is_some());
    named.retain(|n| columns.iter().any(|(s, _, _)| s == n) && columns.iter().all(|(s, t, _)| s != n || own(t)));
    let kept = by_themselves(database, &named, tx).await?;
    for sequence in named.iter().filter(|s| !kept.contains(s)) {
        privileges::forget_relation(database, sequence, tx).await?;
    }
    Ok(())
}

/// A statement gave table `name` the columns' sequences `sequences`: of each
/// that a table of another owner reads too, the owner and the grants from
/// before go. They were given for that one's rows alone, and the right to both
/// is asked for from here on (`sequence_rights::tables_of`). What a superuser
/// granted stays, and what is there by itself ([`by_themselves`]) what it is.
async fn forget_one_sided(
    database: &Arc<Database>,
    name: &str,
    mut sequences: Vec<String>,
    rows: &[AclRow],
    tx: Option<TxId>,
) -> Result<(), String> {
    use crate::auth::quote;
    use crate::core::rql::{sequence_catalog, sequence_rights};
    sequences.retain(|s| rows.iter().any(|r| r.relation == *s));
    if sequences.is_empty() {
        return Ok(());
    }
    let columns = sequence_catalog::implicit_sequences(database);
    let owner = privileges::owner_of(rows, name);
    let anothers = |t: &String| !t.eq_ignore_ascii_case(name) && privileges::owner_of(rows, t) != owner;
    sequences.retain(|s| sequence_rights::tables_of(&columns, s).iter().any(anothers));
    if sequences.is_empty() {
        return Ok(());
    }
    let kept = by_themselves(database, &sequences, tx).await?;
    sequences.retain(|s| !kept.contains(s));
    for row in rows.iter().filter(|r| sequences.contains(&r.relation)) {
        let stays = match row.privilege.as_str() {
            "OWNER" => false,
            privileges::LEFT | privileges::ASKED => true,
            _ => crate::auth::lookup_role_in(database, &row.grantor, tx).await.is_none_or(|role| role.is_superuser),
        };
        if !stays {
            let gone = format!(
                "relation = {} AND grantee = {} AND privilege = {}",
                quote(&row.relation),
                quote(&row.grantee),
                quote(&row.privilege)
            );
            privileges::delete_where(database, &gone, tx).await?;
        }
    }
    Ok(())
}

/// The sequences read before `stmt`, an `ALTER TABLE` that may give its table
/// one of another name, each with the table that reads it: by a new name of
/// the table, an identity or a SERIAL column ([`settle_sequences`]).
pub(super) fn sequences_before(database: &Database, stmt: &str) -> Option<std::collections::HashSet<(String, String)>> {
    use crate::core::sql_scan::contains_ignore_ascii_case;
    let may = database.has_table(privileges::ACL_TABLE)
        && [&b"RENAME"[..], b"IDENTITY", b"SERIAL"].iter().any(|word| contains_ignore_ascii_case(stmt, word));
    may.then(|| crate::core::rql::sequence_catalog::implicit_sequences(database).into_iter().map(|(s, t, _)| (s, t)).collect())
}

/// After an `ALTER TABLE` of `was`, called `name` now: what was granted on a
/// sequence that is gone is not granted on one the table has now and none
/// read before; one that followed its table to a new name keeps its own. One
/// that another's table read before is as [`forget_one_sided`] says.
pub(super) async fn settle_sequences(
    database: &Arc<Database>,
    before: &std::collections::HashSet<(String, String)>,
    was: &str,
    name: &str,
    tx: Option<TxId>,
) -> Result<(), String> {
    use crate::core::rql::{sequence, sequence_catalog};
    let mut read = sequence_catalog::implicit_sequences(database);
    read.retain(|(_, t, _)| t == name);
    let read_before = |s: &str| before.iter().any(|(b, _)| b == s);
    let its_before = |s: &str| before.iter().any(|(b, t)| b == s && (t == was || t == name));
    let joined: Vec<String> = read
        .iter()
        .filter(|(s, t, c)| sequence::sequence_name(t, c) == *s && read_before(s) && !its_before(s))
        .map(|(s, _, _)| s.clone())
        .collect();
    if !joined.is_empty() {
        let rows = privileges::load_shared(database, tx).await?;
        Box::pin(forget_one_sided(database, name, joined, &rows, tx)).await?;
    }
    let mut made: Vec<(String, Option<String>)> = read
        .into_iter()
        .filter(|(s, _, _)| !read_before(s))
        .map(|(s, _, _)| {
            let column = sequence::serial_column_of(name, &s).filter(|_| was != name);
            let from = column.map(|column| sequence::sequence_name(was, column));
            (s, from)
        })
        .collect();
    if made.is_empty() {
        return Ok(());
    }
    made.sort();
    made.dedup();
    // (One that is there by itself stays what it is.)
    let names: Vec<String> = made.iter().flat_map(|(s, from)| std::iter::once(s).chain(from)).cloned().collect();
    let kept = by_themselves(database, &names, tx).await?;
    let stays = |name: &String| kept.contains(name);
    for (sequence, from) in made.iter().filter(|(s, _)| !stays(s)) {
        privileges::forget_relation(database, sequence, tx).await?;
        if let Some(from) = from.as_ref().filter(|from| !stays(from)) {
            privileges::rename(database, from, sequence, tx).await?;
        }
    }
    Ok(())
}

/// After a `CREATE` made `name`: its creator owns it, and the creator's
/// default privileges are granted on it.
pub(super) async fn record_owner(database: &Arc<Database>, state: &SessionState, name: &str) {
    let tx = state.current_tx();
    if privileges::is_key(name) || !relation_exists(database, name, tx).await {
        return;
    }
    let _naming = match tx {
        None => Some(privileges::naming(database, name).await),
        Some(_) => None,
    };
    let me = state.principal.name.clone();
    let owner = AclRow { relation: name.to_string(), grantee: me.clone(), privilege: "OWNER".into(), grantor: me.clone(), grantable: false };
    if let Err(e) = privileges::put(database, &owner, tx).await {
        log::warn!("the owner of \"{name}\" could not be recorded: {e}");
        return;
    }
    if let Err(e) = privileges::mark_asked(database, name, &me, tx).await {
        log::warn!("\"{name}\" could not be marked as one whose rights are asked: {e}");
    }
    let rows = privileges::load(database, tx).await.unwrap_or_default();
    if let Err(e) = Box::pin(forget_earlier_sequences(database, name, &rows, tx)).await {
        log::warn!("what was granted on earlier sequences of \"{name}\" was not forgotten: {e}");
    }
    if !state.principal.may_administer()
        && let Err(e) = Box::pin(tell_apart(database, &[], name, tx)).await
    {
        log::error!("the sequences of others that \"{name}\" reads were not told apart: {e}");
    }
    // A sequence takes its own kind's defaults; a table, a view or a
    // materialized view the tables' (R2).
    let is_sequence = crate::core::rql::sequence_catalog::load(database, Some(&[name.to_string()]), tx)
        .await
        .is_ok_and(|s| !s.is_empty());
    let kind = if is_sequence { privileges::DefaultKind::Sequences } else { privileges::DefaultKind::Tables };
    // (An option given by one of the two is not taken by the other.)
    let mut defaults = kind.given_by(&me, &rows);
    defaults.sort_by_key(|d| d.grantable);
    for d in defaults {
        let row = AclRow { relation: name.to_string(), grantor: me.clone(), ..d.clone() };
        let _ = privileges::put(database, &row, tx).await;
    }
}

#[cfg(test)]
mod kept_time_tests {
    use super::kept_times;

    /// What the MySQL front end writes for an ON UPDATE CURRENT_TIMESTAMP
    /// column names no column of the client's; the client's own values do.
    #[test]
    fn the_time_a_front_end_keeps_is_no_read() {
        let kept = "CASE WHEN v IS DISTINCT FROM (1) THEN CURRENT_TIMESTAMP ELSE u END";
        let cases: &[(String, &[&str])] = &[
            (format!("UPDATE sec SET v = 1, u = {kept}"), &["v", "u"]),
            (format!("UPDATE sec SET v = 1, u = {kept} WHERE id = 3"), &["v", "u"]),
            ("UPDATE sec SET v = id + 1, u = CASE WHEN v IS DISTINCT FROM (id + 1) THEN CURRENT_TIMESTAMP ELSE u END".into(), &["v", "u"]),
            (
                "UPDATE sec SET v = 1, id = 2, u = CASE WHEN \"v\" IS DISTINCT FROM ((1)) OR \"id\" IS DISTINCT FROM (2) \
                 THEN CURRENT_TIMESTAMP ELSE \"u\" END"
                    .into(),
                &["\"v\"", "\"id\"", "\"u\""],
            ),
            (
                "INSERT INTO sec (id, v) VALUES (1, 2) ON CONFLICT (id) DO UPDATE SET v = 1, \
                 u = CASE WHEN \"sec\".\"v\" IS DISTINCT FROM (1) THEN CURRENT_TIMESTAMP ELSE \"sec\".\"u\" END"
                    .into(),
                &["\"sec\".\"v\"", "\"sec\".\"u\""],
            ),
        ];
        for (sql, read) in cases {
            let found = kept_times(sql);
            let [(column, spans)] = found.as_slice() else { panic!("{sql}: {found:?}") };
            assert_eq!(column, "u", "{sql}");
            assert_eq!(spans.iter().map(|s| &sql[s.clone()]).collect::<Vec<_>>(), *read, "{sql}");
        }
        // Not that value: a column that is not assigned, more in it.
        for sql in [
            "UPDATE sec SET v = 1, u = CASE WHEN id IS DISTINCT FROM (1) THEN CURRENT_TIMESTAMP ELSE u END",
            "UPDATE sec SET v = 1, u = CASE WHEN v IS DISTINCT FROM (1) THEN id ELSE u END",
            "UPDATE sec SET v = 1, u = CURRENT_TIMESTAMP",
        ] {
            assert!(kept_times(sql).is_empty(), "{sql}");
        }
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

#[cfg(test)]
mod ddl_reading_tests {
    use super::*;
    use crate::core::rql::lock_set::tokens_spanned;

    #[test]
    fn the_words_of_ddl_end_where_a_quote_begins() {
        assert_eq!(ddl_words("CREATE TABLE\"x\" (a int)")[..3], ["CREATE", "TABLE", "\"X"]);
        assert_eq!(ddl_words("/* n */ DROP/**/TABLE t"), ["DROP", "TABLE", "T"]);
        assert!(ddl_words("SELECT 1").is_empty());
        for sql in [
            "CREATE TABLE\"x\" (a int)",
            "CREATE/**/VIEW v AS SELECT 1",
            "CREATE OR REPLACE FUNCTION f() RETURNS int LANGUAGE js AS 'return 1'",
            "CREATE ANALYTICS TABLE a (ts timestamptz)",
            "CREATE SETTLING TABLE s (a int) SETTLE WHEN (a > 1)",
            "CREATE MATERIALIZED VIEW m AS SELECT 1",
            "CREATE COLLATION c FROM \"C\"",
        ] {
            assert!(creates_schema_object(sql) && !creates_temp_object(sql), "{sql}");
        }
        let kept = crate::core::rql::views::quote_ident(&crate::core::rql::temp_views::real_name(7, "f"));
        for sql in [
            "CREATE TEMP TABLE\"x\" (a int)".to_string(),
            "CREATE LOCAL TEMPORARY TABLE x (a int)".to_string(),
            format!("CREATE FUNCTION {kept}() RETURNS int LANGUAGE sql AS 'SELECT 1'"),
            format!("CREATE OR REPLACE VIEW {kept} AS SELECT 1"),
            // As the rewrites leave a function's name.
            crate::core::sql_scan::catalog_syntax(&format!("CREATE FUNCTION {kept}() RETURNS int LANGUAGE sql AS 'SELECT 1'")).into_owned(),
        ] {
            assert!(!creates_schema_object(&sql) && creates_temp_object(&sql), "{sql}");
        }
        // Such a name further on is not what the statement makes.
        let bare = crate::core::rql::temp_views::real_name(7, "f");
        for sql in [format!("CREATE TABLE t AS SELECT view {kept}"), format!("CREATE TABLE t AS SELECT view {bare}")] {
            assert!(creates_schema_object(&sql) && !creates_temp_object(&sql), "{sql}");
        }
        assert!(creates_temp_object(&format!("CREATE RECURSIVE VIEW {kept} (a) AS SELECT 1")));
    }

    #[test]
    fn the_table_of_a_select_into_is_read_with_its_spaces() {
        let made = |sql: &str| select_into(sql).and_then(|text| new_relation_name(&text));
        assert_eq!(made("SELECT a INTO \"__my pay\" FROM pay").as_deref(), Some("__my_0x20_pay"));
        assert_eq!(made("/* a */ SELECT a INTO TABLE public.\"My  Pay\" FROM pay").as_deref(), Some("My_0x20__0x20_Pay"));
        assert_eq!(made("SELECT a INTO pay2 FROM pay").as_deref(), Some("pay2"));
        assert_eq!(made("SELECT a AS \"into x\" FROM pay"), None);
    }

    #[test]
    fn a_lock_of_each_strength_is_told_and_a_substring_is_none() {
        let (update, share, none) = ((true, false), (false, true), (false, false));
        for (sql, found) in [
            ("SELECT * FROM t FOR UPDATE", update),
            ("SELECT * FROM t FOR NO KEY UPDATE NOWAIT", update),
            ("(SELECT * FROM t FOR UPDATE)", update),
            ("SELECT * FROM u WHERE a IN (SELECT a FROM t FOR UPDATE)", update),
            ("WITH w AS (SELECT * FROM t FOR UPDATE) SELECT * FROM w FOR SHARE", (true, true)),
            ("select * from t for share", share),
            ("SELECT * FROM t FOR KEY SHARE SKIP LOCKED;", share),
            ("SELECT 1 WHERE EXISTS (SELECT 1 FROM t FOR SHARE OF t)", share),
            ("SELECT * FROM t WHERE f(a) = 1 FOR/* */SHARE", share),
            ("SELECT * FROM t", none),
            ("SELECT substring(a FOR share) FROM t", none),
            ("SELECT substring (a FROM 1 FOR update) FROM t", none),
            ("SELECT 'x FOR UPDATE' FROM t", none),
            ("SELECT \"for\" FROM t -- FOR SHARE", none),
        ] {
            assert_eq!(row_locks(sql), found, "{sql}");
        }
    }

    #[test]
    fn an_object_with_a_blank_in_its_name_is_told_from_a_column() {
        for sql in [
            "SELECT a AS \"x\ny\", sum(b) FROM t GROUP BY a ORDER BY \"x\ny\"",
            "SELECT q.\"a\tb\" FROM (SELECT v AS \"a\tb\" FROM t) q",
            "SELECT \"a\u{a0}b\" FROM t WHERE \"a\u{a0}b\" > 1",
            "SELECT * FROM (VALUES (1)) AS \"v\tw\"(a)",
            "INSERT INTO t (\"a\tb\") VALUES (1)",
            "UPDATE t SET \"a\tb\" = 1",
            "CREATE TABLE t (\"a\tb\" int CHECK (\"a\tb\" > 1))",
            "CREATE INDEX i ON t (\"a\tb\") WHERE \"a\tb\" > 1",
            "CREATE VIEW v AS SELECT a AS \"x\ny\" FROM t ORDER BY \"x\ny\"",
            "CREATE TRIGGER g AFTER UPDATE OF \"a\tb\" ON t FOR EACH ROW EXECUTE FUNCTION f()",
            "ALTER TABLE t ADD \"a\tb\" int",
            "ALTER TABLE t RENAME COLUMN \"a\tb\" TO \"c\td\"",
            "COMMENT ON COLUMN t.\"a\tb\" IS 'x'",
            "SELECT 's\tt' FROM \"t\"",
        ] {
            assert_eq!(object_with_a_blank(sql), None, "{sql}");
        }
        for sql in [
            "SELECT * FROM \"s\tt\"",
            "SELECT * FROM \"s\tt\".t",
            "SELECT 1 FROM a JOIN \"s\tt\" ON true",
            "SELECT \"s\tt\"(1)",
            "WITH \"s\tt\" AS (SELECT 1) SELECT 1",
            "INSERT INTO \"s\tt\" VALUES (1)",
            "UPDATE \"s\tt\" SET a = 1",
            "MERGE INTO \"s\tt\" USING u ON true WHEN MATCHED THEN DELETE",
            "DROP TABLE a, \"s\tt\"",
            "ALTER TABLE \"s\tt\" ADD a int",
            "ALTER TABLE t RENAME TO \"s\tt\"",
            "CREATE TABLE c (a int) INHERITS (p, \"s\tt\")",
            "CREATE TABLE c (a int REFERENCES \"s\tt\" (id))",
            "CREATE INDEX i ON \"s\tt\" (a)",
            "CREATE TRIGGER g AFTER INSERT ON t REFERENCING NEW TABLE AS n FOR EACH STATEMENT EXECUTE FUNCTION \"s\tt\"()",
            "LOCK TABLE \"s\tt\"",
            "VACUUM \"s\tt\"",
            "TRUNCATE t, \"s\tt\"",
            "COMMENT ON COLUMN \"s\tt\".a IS 'x'",
        ] {
            assert_eq!(object_with_a_blank(sql).as_deref(), Some("s\tt"), "{sql}");
        }
    }

    #[test]
    fn the_columns_a_conflict_updates_are_read_by_words() {
        let set = |tail: &str| set_on_conflict(&format!(" (id, a) VALUES (1, 'x'){tail}"));
        let columns = |names: &[&str]| Some(Some(names.iter().map(|n| n.to_string()).collect::<Vec<_>>()));
        assert_eq!(set(""), None);
        assert_eq!(set(" ON CONFLICT (id) DO NOTHING"), None);
        assert_eq!(set(" ON CONFLICT (id) DO UPDATE SET\"a\" = 'x'"), columns(&["a"]));
        assert_eq!(set("ON CONFLICT(id)DO UPDATE SET/**/(\"A\", b) = (1, 2), c[1] = 3 WHERE t.d = 1 RETURNING e"), columns(&["A", "b", "c"]));
        assert_eq!(set(" ON CONFLICT (id) DO UPDATE SET a = b IS DISTINCT FROM 1, \"c=d\" = 2"), columns(&["a", "c=d"]));
        // There, and not read: asked for as an UPDATE of the whole table.
        assert_eq!(set(" ON CONFLICT (id) DO UPDATE x SET a = 1"), Some(None));
        assert_eq!(set(" ON CONFLICT (id) DO UPDATE SET a"), Some(None));
        // Another query's, behind the parenthesis this one ends with.
        assert_eq!(set(" RETURNING id), b AS (INSERT INTO u VALUES (1) ON CONFLICT (id) DO UPDATE SET a = 1) SELECT 1"), None);
        assert_eq!(past_alias("AS \"x(v)\"(secret) VALUES (1)"), "(secret) VALUES (1)");
        assert_eq!(past_alias("AS x (v) VALUES (1)"), "(v) VALUES (1)");
        assert_eq!(past_alias("AS"), "");
    }

    #[test]
    fn a_comment_is_a_space_and_a_quoted_one_is_none() {
        assert_eq!(uncommented("DROP/* a /* b */ c */TABLE t -- x"), "DROP TABLE t  ");
        assert_eq!(uncommented("CREATE FUNCTION f() AS $$ -- it's $$"), "CREATE FUNCTION f() AS $$ -- it's $$");
        assert_eq!(uncommented("DROP TABLE \"--é\", '/*'"), "DROP TABLE \"--é\", '/*'");
    }

    #[test]
    fn the_table_of_an_index_and_the_indexes_of_a_drop_are_read() {
        let on = |sql: &str| indexed_table(&tokens_spanned(sql).0);
        for sql in [
            "CREATE INDEX\"i\" ON sec (v)",
            "CREATE UNIQUE INDEX\"i\" ON sec (v)",
            "CREATE INDEX ON sec (v)",
            "CREATE INDEX on ON sec (v)",
            "CREATE INDEX CONCURRENTLY IF NOT EXISTS public.i ON ONLY public.sec USING btree (v)",
        ] {
            assert_eq!(on(sql).as_deref(), Some("sec"), "{sql}");
        }
        assert_eq!(on("CREATE INDEX i sec (v)"), None);
        assert_eq!(on("CREATE INDEX i /* ON a */ ON sec (v) -- ON b").as_deref(), Some("sec"));
        assert_eq!(on("CREATE INDEX \"x ON a y\" ON sec (v)").as_deref(), Some("sec"));
        assert_eq!(on("CREATE INDEX i ON \"my sec\" (v)").as_deref(), Some("my_0x20_sec"));
        assert_eq!(on("CREATE INDEX i ON values (v)").as_deref(), Some("values"));
        let dropped = |sql: &str| dropped_indexes(&tokens_spanned(sql).0);
        assert_eq!(dropped("DROP INDEX CONCURRENTLY IF EXISTS a, public.\"B\" CASCADE;").unwrap(), ["a", "B"]);
        assert_eq!(dropped("DROP INDEX\"a\"").unwrap(), ["a"]);
        assert_eq!(dropped("DROP INDEX a /* , b */, \"c,d,e f\"").unwrap(), ["a", "c,d,e_0x20_f"]);
        assert_eq!(dropped("DROP INDEX a b"), None);
        assert_eq!(altered_index(&tokens_spanned("ALTER INDEX IF EXISTS public.a RENAME TO b").0).unwrap(), ["a"]);
    }

    #[test]
    fn every_table_an_alter_or_a_drop_may_reach_is_named() {
        let names = |sql: &str| changed_tables(sql).unwrap_or_default();
        assert!(names("DROP TABLE a CASCADE, sec").contains(&"sec".to_string()));
        assert!(names("ALTER TABLE IF x sec DROP COLUMN v").contains(&"sec".to_string()));
        assert_eq!(names("ALTER TABLE ONLY sec ADD COLUMN z INT"), ["sec"]);
        assert_eq!(changed_tables("ALTER TABLE"), None);
    }

    #[test]
    fn an_object_is_named_as_its_statement_names_it() {
        let names = |sql: &str| {
            let named = named_objects(sql).or_else(|| named_by_words(sql, if sql.contains(" OR REPLACE ") { 3 } else { 1 }))?;
            let shown = |(name, key): (String, String)| format!("{name} {key}");
            Some((named.kind, named.names.into_iter().map(shown).collect::<Vec<_>>().join(", "), named.creates))
        };
        for (sql, expected) in [
            ("CREATE OR REPLACE FUNCTION public.f() RETURNS int LANGUAGE sql AS 'SELECT 1'", ("function", "f @function:f()", true)),
            ("CREATE FUNCTION f(a int) RETURNS int LANGUAGE nosuch AS 'x'", ("function", "f @function:f(integer)", true)),
            ("DROP FUNCTION mine(), theirs", ("function", "mine @function:mine(), theirs @function:theirs", false)),
            ("ALTER FUNCTION \"F\" OWNER TO x", ("function", "F @function:F", false)),
            ("DROP TYPE a, b", ("type", "a @type:a, b @type:b", false)),
            ("ALTER TYPE a RENAME TO b", ("type", "a @type:a", false)),
            ("DROP DOMAIN a, b", ("domain", "a @domain:a, b @domain:b", false)),
        ] {
            assert_eq!(names(sql), Some((expected.0, expected.1.to_string(), expected.2)), "{sql}");
        }
        assert!(named_objects("SELECT 1").is_none());
    }

    #[test]
    fn a_write_is_known_by_the_words_before_its_target() {
        for (sql, expected) in [
            ("INSERT INTO sec", Some("INSERT")),
            ("WITH d AS (DELETE/**/FROM ONLY sec", Some("DELETE")),
            ("WITH q AS (SELECT 1)UPDATE sec", Some("UPDATE")),
            ("UPDATE ONLY (sec", Some("UPDATE")),
            ("MERGE INTO sec", Some("UPDATE")),
            ("SELECT * FROM sec", None),
        ] {
            assert_eq!(written_as(sql, sql.len() - "sec".len()), expected, "{sql}");
        }
    }

    #[test]
    fn a_relation_is_not_named_as_a_key_of_the_catalogue() {
        for sql in [
            "CREATE TABLE \"@attr\" (a int)",
            "CREATE UNLOGGED TABLE IF NOT EXISTS public . \"@database\" (a int)",
            "CREATE/**/TABLE\"@schema:public\"(a int)",
            "CREATE OR REPLACE VIEW \"@role:x\" AS SELECT 1",
            "CREATE MATERIALIZED VIEW \"@function:f\" AS SELECT 1",
            "CREATE SEQUENCE \"@default:x\"",
            "ALTER TABLE IF EXISTS ONLY t RENAME TO \"@attr\"",
            "ALTER MATERIALIZED VIEW v RENAME TO \"@topic:x\"",
            "ALTER SEQUENCE s RENAME /* a */ TO \"@attr\"",
            // As the engine stores them.
            "CREATE TABLE \"_0x40_database\" (a int)",
            "CREATE VIEW _0x40_schema_0x3a_public AS SELECT 1",
        ] {
            assert_eq!(key_name_refusal(sql).map(|r| r.0), Some("42939"), "{sql}");
        }
        for sql in [
            "CREATE TABLE \"@mine\" (\"@attr\" int)",
            "CREATE TEMP TABLE \"@attr\" (a int)",
            "ALTER TABLE t RENAME COLUMN a TO \"@attr\"",
            "ALTER TABLE t ADD COLUMN \"@attr\" int",
            "ALTER TABLE \"@attr\" RENAME TO t",
            "DROP TABLE \"@attr\"",
            "CREATE INDEX \"@attr\" ON t (a)",
            "SELECT 1 AS \"@attr\"",
        ] {
            assert_eq!(key_name_refusal(sql), None, "{sql}");
        }
    }
}
