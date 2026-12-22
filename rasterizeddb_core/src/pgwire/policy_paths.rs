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
    let tx = state.current_tx();
    let rows = match privileges::load_settled(database, tx).await {
        Ok(rows) => rows,
        Err(e) => return Some(("42501", format!("permission denied: the privilege catalogue could not be read ({e})"))),
    };
    if !rows.iter().any(|r| r.privilege == policies::RLS) {
        return None;
    }
    let actor = policies::Actor { role: &state.principal.name, superuser: false };
    for read in reads {
        let mut text = read.clone();
        // A body that cannot be put in is run instead, and held as it runs.
        if let Ok(Some(inlined)) = functions::inline_calls(database, &text, tx, None, false).await {
            text = inlined;
        }
        match views::expand(database, &text, tx, views::ExpandOptions { writing_materialized: None }).await {
            Ok(None) => {}
            Ok(Some(expanded)) => {
                text = match functions::inline_calls(database, &expanded, tx, None, false).await {
                    Ok(Some(inlined)) => inlined,
                    _ => expanded,
                };
            }
            Err(refusal) => return Some(refusal),
        }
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

/// Whether the owner of `relation` is a role the policies of what `read`
/// names hold: for work the engine does for that owner as a superuser.
/// Nothing is asked in a database without row security.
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
    let actor = policies::Actor { role: owner, superuser: false };
    Ok(policies::context(database, read, &actor, None).await?.is_some())
}

/// The refusal of a statement another one runs for the client (a routine's
/// body, `CALL`, `EXPLAIN ANALYZE`) when it is DDL the role may not run: the
/// statement path asks this of a client's own statement only.
pub(super) async fn ddl_refusal(database: &Arc<Database>, state: &mut SessionState, sql: &str) -> Option<Refusal> {
    if !held_role(state) {
        return None;
    }
    // Asked as of the client's own statement.
    let was_internal = std::mem::replace(&mut state.view_internal, false);
    let mut refusal = privilege_statements::schema_create_gate(database, state, sql).await;
    if refusal.is_none()
        && (views::table_ddl(sql).is_some() || crate::core::rql::declared_partitions::parse_statement(sql).is_some())
    {
        refusal = privilege_statements::check(database, state, sql).await;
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
    let mut creating = None;
    if held_role(state) {
        if let Some((_, message)) = Box::pin(ddl_refusal(database, state, sql)).await {
            return Ok(Err(message));
        }
        creating = privilege_statements::about_to_create(database, state, sql).await;
    }
    let ran = view_statements::run_as_caller(database, state, sql).await?;
    if let Some(name) = creating
        && ran.is_ok()
    {
        privilege_statements::record_owner(database, state, &name).await;
    }
    Ok(ran)
}

/// Who the session was before a `SECURITY DEFINER` body made it the
/// routine's owner.
pub(super) struct BeforeDefiner {
    principal: Principal,
    session_user: Option<Principal>,
}

/// Makes the session the owner of the routine `key` (`@function:f`,
/// `@procedure:p`) when it is `SECURITY DEFINER`, for as long as its body
/// runs: `None` when it is not, and the body runs as its caller. The caller
/// of this gives the answer back to [`leave_definer`], however the body ends.
pub(super) async fn enter_definer(
    database: &Arc<Database>,
    state: &mut SessionState,
    key: &str,
) -> Result<Option<BeforeDefiner>, Refusal> {
    let tx = state.current_tx();
    let rows = privileges::load_settled(database, tx)
        .await
        .map_err(|e| ("42501", format!("permission denied: the privilege catalogue could not be read ({e})")))?;
    if !privileges::is_definer(&rows, key) {
        return Ok(None);
    }
    let Some(owner) = privileges::owner_of(&rows, key) else {
        if state.principal.may_administer() {
            return Ok(None);
        }
        let name = key.rsplit(':').next().unwrap_or(key);
        return Err(("42501", format!("permission denied for function {name}: a SECURITY DEFINER function with no owner")));
    };
    Ok(become_role(database, state, owner).await)
}

/// Makes the session the owner of `relation` (a materialized view being
/// refreshed), as [`enter_definer`] does a routine's; `None` when it is
/// that already, or none is recorded.
pub(super) async fn enter_owner(
    database: &Arc<Database>,
    state: &mut SessionState,
    relation: &str,
) -> Result<Option<BeforeDefiner>, Refusal> {
    let rows = privileges::load_settled(database, state.current_tx())
        .await
        .map_err(|e| ("42501", format!("permission denied: the privilege catalogue could not be read ({e})")))?;
    match privileges::owner_of(&rows, relation) {
        Some(owner) => Ok(become_role(database, state, owner).await),
        None => Ok(None),
    }
}

async fn become_role(database: &Arc<Database>, state: &mut SessionState, owner: &str) -> Option<BeforeDefiner> {
    if owner == state.principal.name {
        return None;
    }
    let tx = state.current_tx();
    let superuser = crate::auth::lookup_role_in(database, owner, tx).await.is_some_and(|r| r.is_superuser);
    let as_owner = Principal { name: owner.to_string(), superuser, authenticated: state.principal.authenticated };
    let principal = std::mem::replace(&mut state.principal, as_owner);
    let session_user = state.session_user.clone();
    state.session_user = Some(session_user.clone().unwrap_or_else(|| principal.clone()));
    Some(BeforeDefiner { principal, session_user })
}

/// Gives the session back to who it was.
pub(super) fn leave_definer(state: &mut SessionState, before: Option<BeforeDefiner>) {
    if let Some(before) = before {
        state.principal = before.principal;
        state.session_user = before.session_user;
    }
}

/// What the statement around a routine's body had set, kept while it runs.
pub(super) struct AroundBody {
    client_text: bool,
    partition_internal: bool,
}

/// Makes what runs next a routine's body: a client's text, whatever runs it.
/// One fired by a write the engine carried to a partition is no part of that
/// write, whose privileges were asked of the parent: its own are asked.
pub(super) fn enter_body(state: &mut SessionState) -> AroundBody {
    AroundBody {
        client_text: std::mem::replace(&mut state.client_text, true),
        partition_internal: std::mem::replace(&mut state.partition_internal, false),
    }
}

pub(super) fn leave_body(state: &mut SessionState, around: AroundBody) {
    state.client_text = around.client_text;
    state.partition_internal = around.partition_internal;
}
