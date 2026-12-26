//! What a statement that runs others for a client asks before it does: row
//! security held where it can be, and the statement refused where it cannot
//! (`COPY FROM`, `MERGE`); a routine body's table DDL; and the owner a
//! `SECURITY DEFINER` body runs as.

use super::*;
use crate::core::rql::{functions, policies, privileges, views};

type Refusal = (&'static str, String);

/// Whether what runs now is held to a role that row security may hold: not a
/// superuser's, and not the engine's own text.
pub(super) fn held_role(state: &SessionState) -> bool {
    !state.principal.may_administer() && state.role_rights()
}

/// `message` as a 0A000 when the session's role is held to the policies of a
/// table one of `reads` names, through a view or an inlined function too.
/// Each of `reads` is only read for its relations, never run.
pub(super) async fn held_refusal(database: &Arc<Database>, state: &SessionState, reads: &[String], message: &str) -> Option<Refusal> {
    if !held_role(state) {
        return None;
    }
    held_refusal_of(database, &state.principal.name, state.current_tx(), reads, message).await
}

/// [`held_refusal`] for `role`, no superuser.
pub(super) async fn held_refusal_of(
    database: &Arc<Database>,
    role: &str,
    tx: Option<crate::core::mvcc::transaction::TxId>,
    reads: &[String],
    message: &str,
) -> Option<Refusal> {
    let rows = match privileges::load_settled(database, tx).await {
        Ok(rows) => rows,
        Err(e) => return Some(("42501", format!("permission denied: the privilege catalogue could not be read ({e})"))),
    };
    if !rows.iter().any(|r| r.privilege == policies::RLS) {
        return None;
    }
    let actor = policies::Actor { role, superuser: false };
    for read in reads {
        let mut text = read.clone();
        let mut grown = false;
        // A body that cannot be put in is run instead, and held as it runs.
        if let Ok(Some(inlined)) = functions::inline_as_owners(database, &text, tx, Some(role), None, &[role.to_string()]).await {
            text = inlined;
            grown = true;
        }
        text = crate::core::sql_scan::spaced_identifiers(&text).unwrap_or(text);
        match views::expand(database, &text, tx, views::ExpandOptions { writing_materialized: None }).await {
            Ok(None) => {}
            Ok(Some(expanded)) => {
                grown = true;
                text = match functions::inline_in_views(database, &expanded, tx, Some(role), None).await {
                    Ok(Some(inlined)) => inlined,
                    _ => expanded,
                };
            }
            Err(refusal) => return Some(refusal),
        }
        // A body names its tables as it is run: after the rewrites every
        // statement's text gets.
        let rewritten = rewrite_statement_text(database, &text).map(std::borrow::Cow::into_owned);
        text = match rewritten {
            Ok(rewritten) => rewritten,
            Err(refusal) if grown => return Some(refusal),
            Err(_) => {
                let kept = crate::core::sql_scan::spaced_identifiers(&text).unwrap_or(text);
                crate::core::sql_scan::statement_shorthands(&kept).into_owned()
            }
        };
        match policies::context(database, &text, &actor, tx).await {
            Ok(None) => {}
            Ok(Some(_)) => return Some(("0A000", message.to_string())),
            Err(refusal) => return Some(refusal),
        }
    }
    None
}

/// Whether the expression `expr` holds a query of its own.
pub(super) fn holds_a_query(expr: &str) -> bool {
    use crate::core::rql::lock_set;
    lock_set::tokens_spanned(expr).0.iter().any(|t| ["SELECT", "TABLE", "WITH"].iter().any(|w| lock_set::is_kw(t, w)))
}

/// Whether `text` calls a `CREATE FUNCTION` function (the names are read
/// first, when nothing has yet).
pub(super) async fn calls_a_routine(database: &Arc<Database>, text: &str) -> bool {
    functions::may_call_a_routine(database, text).await && !functions::called_routines(database, text).is_empty()
}

/// Whether the owner of `relation` is a role held on what `read` reads
/// ([`role_is_held`]): for work the engine does for that owner as a
/// superuser. Nothing is asked in a database without row security.
#[cfg_attr(not(feature = "columnar"), allow(dead_code))]
pub(super) async fn owner_is_held(database: &Arc<Database>, relation: &str, read: &str) -> Result<bool, Refusal> {
    let rows = privileges::load_shared(database, None)
        .await
        .map_err(|e| ("42501", format!("permission denied: the privilege catalogue could not be read ({e})")))?;
    if !rows.iter().any(|r| r.privilege == policies::RLS) {
        return Ok(false);
    }
    let Some(owner) = privileges::owner_of(&rows, relation) else { return Ok(false) };
    if crate::auth::lookup_role_in(database, owner, None).await.is_some_and(|r| r.is_superuser) {
        return Ok(false);
    }
    role_is_held(database, owner, read, None).await
}

/// Whether the policies of what `read` names hold `role`, no superuser; and,
/// in a database with row security, whether `read` calls a `CREATE FUNCTION`
/// function: its body can be replaced after this was asked.
pub(super) async fn role_is_held(
    database: &Arc<Database>,
    role: &str,
    read: &str,
    tx: Option<crate::core::mvcc::transaction::TxId>,
) -> Result<bool, Refusal> {
    let rows = privileges::load_shared(database, tx)
        .await
        .map_err(|e| ("42501", format!("permission denied: the privilege catalogue could not be read ({e})")))?;
    if !rows.iter().any(|r| r.privilege == policies::RLS) {
        return Ok(false);
    }
    if calls_a_routine(database, read).await {
        return Ok(true);
    }
    let actor = policies::Actor { role, superuser: false };
    Ok(policies::context(database, read, &actor, tx).await?.is_some())
}

/// Whether `sql` is a `DROP TABLE` or an `ALTER TABLE` in text a client
/// wrote that another statement runs: guarded as the client's own is, or
/// the table's owner, grants and policies outlived it for the next table of
/// its name. Not of the session's own temporary tables, which have none.
pub(super) fn body_table_ddl(state: &SessionState, sql: &str) -> bool {
    state.view_internal
        && state.client_text
        && matches!(views::table_ddl(sql), Some(views::TableDdl::Drop { .. } | views::TableDdl::Alter { .. }))
        && !of_own_temporaries(state, sql)
}

/// Whether the table DDL `sql` names only the session's temporary tables,
/// by their real names.
fn of_own_temporaries(state: &SessionState, sql: &str) -> bool {
    let names = match views::table_ddl(sql) {
        Some(views::TableDdl::Drop { names, .. }) => names,
        Some(views::TableDdl::Alter { name, .. }) => vec![name],
        _ => return false,
    };
    !names.is_empty() && names.iter().all(|n| state.temp_tables.iter().any(|t| t.real == *n))
}

/// The refusal of a statement another one runs for the client (a routine's
/// body, `CALL`, `EXPLAIN ANALYZE`) when it is DDL the role may not run: the
/// statement path asks this of a client's own statement only.
pub(super) async fn ddl_refusal(database: &Arc<Database>, state: &mut SessionState, sql: &str) -> Option<Refusal> {
    if !held_role(state) {
        return None;
    }
    // (`SELECT … INTO t` is the `CREATE TABLE t AS` it is run as.)
    let into = privilege_statements::select_into(sql);
    let sql = crate::core::sql_scan::after_leading_comments(into.as_deref().unwrap_or(sql));
    if !["CREATE", "DROP", "ALTER"].iter().any(|w| crate::core::sql_scan::starts_with_keyword(sql, w)) {
        return None;
    }
    let plain = super::uncommented_ddl(sql);
    let sql = plain.as_deref().unwrap_or(sql);
    // A temporary table is not the table whose name it hides.
    let renamed = temp_tables::rewrite(&state.temp_tables, sql);
    let sql = renamed.as_deref().unwrap_or(sql);
    if of_own_temporaries(state, sql) {
        return None;
    }
    // Asked as of the client's own statement.
    let was_internal = std::mem::replace(&mut state.view_internal, false);
    let mut refusal = privilege_statements::schema_create_gate(database, state, sql).await;
    if refusal.is_none()
        && (views::table_ddl(sql).is_some() || crate::core::rql::declared_partitions::parse_statement(sql).is_some())
    {
        let written = session_values::relations_written_out(sql);
        refusal = privilege_statements::check(database, state, written.as_deref().unwrap_or(sql)).await;
    }
    state.view_internal = was_internal;
    refusal
}

/// [`view_statements::run_as_caller`] with [`ddl_refusal`] asked first, and
/// what the statement creates owned by the role that ran it, as a statement
/// the client sent itself is.
pub(super) async fn run_client_statement(
    database: &Arc<Database>,
    state: &mut SessionState,
    sql: &str,
) -> io::Result<Result<String, String>> {
    if held_role(state)
        && let Some((_, message)) = Box::pin(ddl_refusal(database, state, sql)).await
    {
        return Ok(Err(message));
    }
    // The guards ask no `CREATE TABLE` of a body (`body_table_ddl`): one under
    // a view's or a sequence's name was made, with that one's owner and grants.
    if held_role(state)
        && let Some(answer) = Box::pin(privilege_statements::made_over(database, state, sql)).await
    {
        return Ok(answer.map(|()| "CREATE TABLE".to_string()).map_err(|(_, message)| message));
    }
    // (A superuser's too: a table without an owner is closed to every role it
    // is granted to, or open to all, by its name.)
    let mut creating = match state.role_rights() {
        true => Box::pin(privilege_statements::about_to_create(database, state, sql)).await,
        false => None,
    };
    let mut marked = false;
    if let Some(name) = &creating {
        match Box::pin(privilege_statements::before_create(database, state, sql, name)).await {
            Ok(Some(written)) => marked = written,
            Ok(None) => creating = None,
            Err(e) => return Ok(Err(e)),
        }
    }
    let ran = view_statements::run_as_caller(database, state, sql).await?;
    if let Some(name) = creating {
        if ran.is_ok() {
            Box::pin(privilege_statements::record_owner(database, state, &name)).await;
        } else if marked {
            Box::pin(privilege_statements::not_made(database, state, &name)).await;
        }
    }
    Ok(ran)
}

/// Who the session was before a `SECURITY DEFINER` body made it the
/// routine's owner.
pub(super) struct BeforeDefiner {
    principal: Principal,
    session_user: Option<Principal>,
    caller: Option<(Principal, Option<Principal>)>,
    body_writers: Option<Vec<String>>,
}

/// Marks the session as in a body run as its owner
/// (`SessionState::definer_caller`), the outermost of them kept.
fn begin_definer(state: &mut SessionState) -> BeforeDefiner {
    let (principal, session_user) = (state.principal.clone(), state.session_user.clone());
    let caller = state.definer_caller.clone();
    if caller.is_none() {
        state.definer_caller = Some((principal.clone(), session_user.clone()));
    }
    BeforeDefiner { principal, session_user, caller, body_writers: state.body_writers.take() }
}

/// Makes the session the owner of the routine `name` (`kind` a `function` or
/// a `procedure`) that takes `args` arguments when it is `SECURITY DEFINER`,
/// for as long as its body runs: `None` when it is not, and the body runs as
/// its caller. A superuser a tenancy policy holds to its database (the
/// operator, at work in a customer's) runs any routine as its owner, who is
/// the customer: never with the operator's rights. So does a background job
/// of the engine's, on any server. The caller of this gives the answer back
/// to [`leave_definer`], however the body ends.
pub(super) async fn enter_definer(
    database: &Arc<Database>,
    state: &mut SessionState,
    kind: &str,
    name: &str,
    args: usize,
) -> Result<Option<BeforeDefiner>, Refusal> {
    let tx = state.current_tx();
    let rows = privileges::load_settled(database, tx)
        .await
        .map_err(|e| ("42501", format!("permission denied: the privilege catalogue could not be read ({e})")))?;
    let key = crate::core::rql::routine_rights::key_of(&rows, kind, name, args);
    if !privileges::is_definer(&rows, &key) {
        if !runs_as_owner(state, database) {
            return Ok(None);
        }
        let held = held_superuser(state, database);
        let Some(owner) = privileges::owner_of(&rows, &key) else {
            // (Of a job's on a server of one owner: made before owners were
            // recorded.)
            if !held {
                return Ok(None);
            }
            return Err(("42501", format!("permission denied for {kind} {name}: it has no recorded owner to run as")));
        };
        // (One of a superuser's is the operator's own; so is one of a name
        // that is no role's, where every login is a superuser until the
        // first role is made.)
        if crate::auth::lookup_role_in(database, owner, tx).await.map_or(!held, |r| r.is_superuser) {
            return Ok(None);
        }
        return Ok(Some(become_role(database, state, owner).await));
    }
    let Some(owner) = privileges::owner_of(&rows, &key) else {
        if state.principal.may_administer() {
            return Ok(Some(begin_definer(state)));
        }
        return Err(("42501", format!("permission denied for {kind} {name}: a SECURITY DEFINER function with no owner")));
    };
    Ok(Some(become_role(database, state, owner).await))
}

/// Whether the session runs a routine that is not `SECURITY DEFINER` as its
/// owner all the same (see [`enter_definer`]).
pub(super) fn runs_as_owner(state: &SessionState, database: &Database) -> bool {
    held_superuser(state, database) || (state.engines_job && engines_own(state))
}

/// Whether the session is the engine's own superuser, in no routine's body: a
/// background job's too while it reads for a view it keeps, declares a
/// partition or settles rows.
fn engines_own(state: &SessionState) -> bool {
    state.principal.superuser && (state.system_catalog || state.fills.is_some())
}

/// Whether the session is a superuser's that a tenancy policy holds to its
/// database.
fn held_superuser(state: &SessionState, database: &Database) -> bool {
    state.principal.superuser && crate::core::policy_hooks::held_to_its_database(&state.policy_context(&database.name))
}

/// [`held_superuser`], of who logged in too: a text that runs as the session
/// may end its `SET ROLE`.
pub(super) fn held_login(state: &SessionState, database: &Database) -> bool {
    use crate::core::policy_hooks::{SessionContext, held_to_its_database};
    held_superuser(state, database)
        || state.session_user.as_ref().is_some_and(|login| {
            let ctx = SessionContext { role: &login.name, database: &database.name, protocol: "pgwire", superuser: login.superuser };
            login.superuser && held_to_its_database(&ctx)
        })
}

/// Makes the session the owner of `relation` (a materialized view being
/// refreshed), as [`enter_definer`] does a routine's; `None` when none is
/// recorded.
pub(super) async fn enter_owner(
    database: &Arc<Database>,
    state: &mut SessionState,
    relation: &str,
) -> Result<Option<BeforeDefiner>, Refusal> {
    let rows = privileges::load_settled(database, state.current_tx())
        .await
        .map_err(|e| ("42501", format!("permission denied: the privilege catalogue could not be read ({e})")))?;
    match privileges::owner_of(&rows, relation) {
        Some(owner) => Ok(Some(become_role(database, state, owner).await)),
        None => Ok(None),
    }
}

async fn become_role(database: &Arc<Database>, state: &mut SessionState, owner: &str) -> BeforeDefiner {
    // A session of the engine's own is a superuser under whatever name it
    // bears (`analytics::Own`): that role is asked about all the same.
    let same = owner == state.principal.name;
    if same && !engines_own(state) {
        return begin_definer(state);
    }
    let tx = state.current_tx();
    let superuser = match crate::auth::lookup_role_in(database, owner, tx).await {
        Some(role) => role.is_superuser,
        // (No role is made yet, where every login is a superuser.)
        None => same && !held_superuser(state, database),
    };
    if same && superuser {
        return begin_definer(state);
    }
    let as_owner = Principal { name: owner.to_string(), superuser, authenticated: state.principal.authenticated };
    let before = begin_definer(state);
    state.principal = as_owner;
    if state.session_user.is_none() {
        state.session_user = Some(before.principal.clone());
    }
    before
}

/// Gives the session back to who it was.
pub(super) fn leave_definer(state: &mut SessionState, before: Option<BeforeDefiner>) {
    if let Some(before) = before {
        state.principal = before.principal;
        state.session_user = before.session_user;
        state.definer_caller = before.caller;
        state.body_writers = before.body_writers;
    }
}

/// The roles whose text the body about to run is (`SessionState::writers`):
/// the owner of the routine or the table `key` names, and who calls a routine
/// that runs as its caller (`called`), whose arguments are in it.
pub(super) async fn body_writers(database: &Arc<Database>, state: &SessionState, key: &BodyOf<'_>, called: bool) -> Result<Vec<String>, Refusal> {
    let rows = privileges::load_settled(database, state.current_tx())
        .await
        .map_err(|e| ("42501", format!("permission denied: the privilege catalogue could not be read ({e})")))?;
    let owner = match *key {
        BodyOf::Routine(kind, name, args) => {
            privileges::owner_of(&rows, &crate::core::rql::routine_rights::key_of(&rows, kind, name, args))
        }
        BodyOf::Table(name) => privileges::owner_of(&rows, name),
    };
    let mut writers: Vec<String> = owner.map(str::to_string).into_iter().collect();
    if called {
        writers.extend(state.body_writers.clone().unwrap_or_else(|| vec![state.principal.name.clone()]));
    }
    Ok(writers)
}

/// What a body is of ([`body_writers`]): a routine (its kind, name and number
/// of arguments), or a table (a trigger's `WHEN`).
pub(super) enum BodyOf<'a> {
    Routine(&'a str, &'a str, usize),
    Table(&'a str),
}

/// Who and what a background job's session was before it read for a view.
pub(super) struct BeforeOwner {
    before: BeforeDefiner,
    around: AroundBody,
}

/// Makes a background job's session the owner of `view`, whose query it reads
/// next, with nothing of the engine's own session: the text, and what the
/// functions it calls read, are a client's. A view with no owner on record, or
/// one of a name that is no role's (every login is a superuser until the
/// first role is made), is read as a superuser still. For [`leave_owner`] to
/// end.
pub(super) async fn enter_view_owner(
    database: &Arc<Database>,
    state: &mut SessionState,
    view: &str,
) -> Result<BeforeOwner, Refusal> {
    let tx = state.current_tx();
    let rows = privileges::load_settled(database, tx)
        .await
        .map_err(|e| ("42501", format!("permission denied: the privilege catalogue could not be read ({e})")))?;
    let owner = privileges::owner_of(&rows, view);
    // Whose text the query is ([`body_writers`]).
    let writers = Some(owner.map(str::to_string).into_iter().collect());
    let before = match owner {
        Some(owner) if crate::auth::lookup_role_in(database, owner, tx).await.is_some() => become_role(database, state, owner).await,
        _ => begin_definer(state),
    };
    Ok(BeforeOwner { before, around: enter_body(state, writers) })
}

/// Gives the job its session back.
pub(super) fn leave_owner(state: &mut SessionState, was: BeforeOwner) {
    leave_body(state, was.around);
    leave_definer(state, Some(was.before));
}

/// What the statement around a routine's body had set, kept while it runs.
pub(super) struct AroundBody {
    client_text: bool,
    /// (`run_do` puts it back at once: its body is the client's own.)
    pub(super) stored_text: bool,
    partition_internal: bool,
    policy_reads: std::collections::HashSet<String>,
    body_writers: Option<Vec<String>>,
    system_catalog: bool,
    system_statement: bool,
    fills: Option<String>,
}

/// Makes what runs next a routine's body: a client's text, whatever runs it.
/// One fired by a write the engine carried to a partition is no part of that
/// write, whose privileges were asked of the parent: its own are asked. Nor
/// does it read with the leave the write's policies had, nor reach what the
/// engine's own session, or a front end's own statement, may. `writers` are
/// the roles whose text it is ([`body_writers`]).
pub(super) fn enter_body(state: &mut SessionState, writers: Option<Vec<String>>) -> AroundBody {
    AroundBody {
        client_text: std::mem::replace(&mut state.client_text, true),
        stored_text: std::mem::replace(&mut state.stored_text, true),
        partition_internal: std::mem::replace(&mut state.partition_internal, false),
        policy_reads: std::mem::take(&mut state.policy_reads),
        body_writers: std::mem::replace(&mut state.body_writers, writers),
        system_catalog: std::mem::replace(&mut state.system_catalog, false),
        system_statement: std::mem::replace(&mut state.system_statement, false),
        fills: state.fills.take(),
    }
}

pub(super) fn leave_body(state: &mut SessionState, around: AroundBody) {
    state.client_text = around.client_text;
    state.stored_text = around.stored_text;
    state.partition_internal = around.partition_internal;
    state.policy_reads = around.policy_reads;
    state.body_writers = around.body_writers;
    state.system_catalog = around.system_catalog;
    state.system_statement = around.system_statement;
    state.fills = around.fills;
}
