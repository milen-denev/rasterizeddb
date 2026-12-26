//! `CREATE FUNCTION`/`PROCEDURE`, `DROP FUNCTION`/`PROCEDURE` and `CALL`,
//! answered above the engine (`core::rql::functions`).

use super::*;
use crate::core::rql::functions::{self, RoutineKind, RoutineStatement};

/// What a front end asks of a procedure of its own (`routine_rights::
/// front_end`), answered as the statement it is sent as.
pub(super) async fn answer_front_end<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    asked: crate::core::rql::routine_rights::FrontEnd,
    key: &str,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    match front_end_answer(database, state, asked, key).await {
        Ok(tag) => send_command_complete(stream, tag).await?,
        Err((code, message)) => {
            fail_statement(state, stream, code, &message).await?;
            state.error_in_batch = false;
        }
    }
    let status = state.ready_status();
    send_ready_for_query(stream, status).await
}

async fn front_end_answer(
    database: &Arc<Database>,
    state: &SessionState,
    asked: crate::core::rql::routine_rights::FrontEnd,
    key: &str,
) -> Result<&'static str, (&'static str, String)> {
    use crate::core::rql::privileges::{self, AclRow};
    use crate::core::rql::routine_rights::{ANSWERED, FrontEnd, NO_TABLE, may_change_front_ends};
    let tx = state.current_tx();
    let me = state.principal.name.as_str();
    let rows_of_it = format!("relation = {}", crate::auth::quote(key));
    match asked {
        FrontEnd::Make | FrontEnd::Change | FrontEnd::Table => {
            if state.principal.may_administer() {
                return Ok(ANSWERED);
            }
            let rows = privileges::load_shared(database, tx)
                .await
                .map_err(|e| ("42501", format!("permission denied: the privilege catalogue could not be read ({e})")))?;
            if asked == FrontEnd::Table {
                // (By the name it is kept by.)
                let table = database.resolve_key(key).unwrap_or_else(|| key.to_string());
                return match privilege_statements::relation_exists(database, &table, tx).await {
                    false => Ok(NO_TABLE),
                    true if privileges::owns(&rows, me, &table) => Ok(ANSWERED),
                    true => Err(("42501", format!("must be owner of table {table}"))),
                };
            }
            if asked == FrontEnd::Make {
                return match privileges::may_create(&rows, me) {
                    true => Ok(ANSWERED),
                    false => Err(("42501", "permission denied for schema public".to_string())),
                };
            }
            match may_change_front_ends(&rows, me, key) {
                true => Ok(ANSWERED),
                false => Err(("42501", format!("must be owner of procedure {}", key.splitn(3, ':').last().unwrap_or(key)))),
            }
        }
        FrontEnd::Own => {
            // (An earlier release drops one and leaves its owner.)
            privileges::delete_where(database, &rows_of_it, tx).await.map_err(|e| ("XX000", e))?;
            let owner = AclRow {
                relation: key.to_string(),
                grantee: me.to_string(),
                privilege: "OWNER".to_string(),
                grantor: me.to_string(),
                grantable: false,
            };
            privileges::put(database, &owner, tx).await.map(|_| ANSWERED).map_err(|e| ("XX000", e))
        }
        // Its statements run one by one as the session, not as its owner: a
        // superuser held to a customer's database runs a superuser's alone.
        FrontEnd::Run => {
            if !policy_paths::held_login(state, database) {
                return Ok(ANSWERED);
            }
            let rows = privileges::load_settled(database, tx)
                .await
                .map_err(|e| ("42501", format!("permission denied: the privilege catalogue could not be read ({e})")))?;
            let name = key.splitn(3, ':').last().unwrap_or(key);
            let Some(owner) = privileges::owner_of(&rows, key) else {
                return Err(("42501", format!("permission denied for procedure {name}: it has no recorded owner; drop it and create it again")));
            };
            match crate::auth::lookup_role_in(database, owner, tx).await.is_some_and(|r| r.is_superuser) {
                true => Ok(ANSWERED),
                false => Err((
                    "42501",
                    format!("permission denied for procedure {name}: it would run with a superuser's rights; log in as its owner to call it"),
                )),
            }
        }
        FrontEnd::Forget => privileges::delete_where(database, &rows_of_it, tx).await.map(|_| ANSWERED).map_err(|e| ("XX000", e)),
    }
}

/// Writes `routine` and its rights, in one transaction: with no owner on
/// record yet, or none after a stop between the two, one with a name of the
/// engine's was taken for one of an earlier release, which every role calls
/// (`functions::is_everyones`).
async fn write_routine(
    database: &Arc<Database>,
    state: &mut SessionState,
    routine: &functions::Routine,
    replaced: bool,
    security_definer: bool,
) -> io::Result<Result<(), String>> {
    use crate::core::rql::routine_rights;
    use super::view_statements::run_internal;
    let own_block = state.transaction.is_none();
    // (`routine_rights::stored` holds it for a statement in no block. Taken
    // before the block begins, which then sees what the last holder wrote.)
    let _naming = match own_block {
        true => Some(crate::core::rql::privileges::naming(database, &routine_rights::name_key(routine.kind.noun(), &routine.name)).await),
        false => None,
    };
    // The role this is run for, before the statements of the engine's own.
    let me = state.principal.name.clone();
    let maker = state.role_rights().then_some(me.as_str());
    if own_block && let Err(e) = run_internal(database, state, "BEGIN ISOLATION LEVEL READ COMMITTED").await? {
        return Ok(Err(e));
    }
    let tx = state.current_tx();
    let mut written = functions::store(database, routine, replaced, tx).await;
    if written.is_ok() {
        // Its owner, and SECURITY DEFINER as a marker beside it; a
        // replacement without it runs as its callers again.
        let definer = security_definer.then_some(me.as_str());
        written = Box::pin(routine_rights::stored(database, routine, replaced, maker, definer, tx)).await;
    }
    if own_block {
        let ended = run_internal(database, state, if written.is_ok() { "COMMIT" } else { "ROLLBACK" }).await?;
        written = written.and(ended.map(|_| ()));
    }
    Ok(written)
}

pub(super) async fn handle_routine_statement<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    parsed: Result<RoutineStatement, functions::Refusal>,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let statement = match parsed {
        Ok(statement) => statement,
        Err((code, message)) => return fail_statement(state, stream, code, &message).await,
    };
    let read_only = state.transaction.as_ref().map(|t| t.read_only).unwrap_or(state.default_read_only);
    let tx = state.current_tx();
    match statement {
        RoutineStatement::Create { routine, or_replace, security_definer } => {
            let verb = if routine.kind == RoutineKind::Function { "CREATE FUNCTION" } else { "CREATE PROCEDURE" };
            if read_only {
                return fail_statement(state, stream, "25006", &read_only_message(verb)).await;
            }
            let found = match functions::load(database, Some(&routine.name), tx).await {
                Ok(found) => found,
                Err(e) => return fail_statement(state, stream, "XX000", &e).await,
            };
            // (A function and a procedure of one name have an owner each.)
            let there: Vec<usize> = found.iter().filter(|r| r.kind == routine.kind).map(|r| r.arg_types.len()).collect();
            let existing = found.into_iter().find(|r| r.arg_types.len() == routine.arg_types.len());
            if let Some(existing) = &existing {
                if !or_replace {
                    return fail_statement(
                        state,
                        stream,
                        "42723",
                        &format!("{} \"{}\" already exists with same argument types", routine.kind.noun(), routine.name),
                    )
                    .await;
                }
                if existing.kind != routine.kind {
                    return fail_statement(
                        state,
                        stream,
                        "42809",
                        &format!("\"{}\" is a {}", routine.name, existing.kind.noun()),
                    )
                    .await;
                }
                if existing.return_type != routine.return_type {
                    return fail_statement(state, stream, "42P13", "cannot change return type of existing function").await;
                }
            }
            let (kind, args) = (routine.kind.noun(), routine.arg_types.len());
            if !there.is_empty()
                && let Some((code, message)) =
                    Box::pin(privilege_statements::found_routine_refusal(database, state, kind, &routine.name, args, &there)).await
            {
                return fail_statement(state, stream, code, &message).await;
            }
            // PREVIEW: a JavaScript body is compiled here, so a syntax error
            // is its creator's.
            if routine.language == crate::core::js::LANGUAGE {
                if let Some((code, message)) = crate::core::js::refusal() {
                    return fail_statement(state, stream, code, &message).await;
                }
                let checked = if routine.return_type == "trigger" {
                    crate::core::js::check_trigger(&routine.name, &routine.body)
                } else {
                    crate::core::js::check(&routine.name, &routine.arg_names, &routine.body)
                };
                if let Err(e) = checked {
                    return fail_statement(state, stream, "42601", &e).await;
                }
            }
            match Box::pin(write_routine(database, state, &routine, existing.is_some(), security_definer)).await? {
                Ok(()) => {
                    // Said after the write: the write is a transaction of its
                    // own, whose completion takes what was said before it.
                    if routine.language == crate::core::js::LANGUAGE {
                        crate::core::notice::push("NOTICE", "00000", crate::core::js::PREVIEW_NOTICE.to_string());
                    }
                    send_command_complete(stream, verb).await
                }
                Err(e) => fail_statement(state, stream, sqlstate_for(&e), &e).await,
            }
        }
        RoutineStatement::Drop { kind, targets, if_exists } => {
            let verb = if kind == RoutineKind::Function { "DROP FUNCTION" } else { "DROP PROCEDURE" };
            if read_only {
                return fail_statement(state, stream, "25006", &read_only_message(verb)).await;
            }
            for (name, arity) in targets {
                let found = functions::load(database, Some(&name), tx).await.unwrap_or_default();
                let matching: Vec<_> = found
                    .into_iter()
                    .filter(|r| r.kind == kind && arity.is_none_or(|n| r.arg_types.len() == n))
                    .collect();
                if matching.is_empty() {
                    if if_exists {
                        crate::core::notice::push(
                            "NOTICE",
                            "00000",
                            format!("{} {}() does not exist, skipping", kind.noun(), name),
                        );
                        continue;
                    }
                    return fail_statement(state, stream, "42883", &format!("{} {}() does not exist", kind.noun(), name)).await;
                }
                if arity.is_none() && matching.len() > 1 {
                    return fail_statement(
                        state,
                        stream,
                        "42725",
                        &format!("{} name \"{name}\" is not unique (name its argument types)", kind.noun()),
                    )
                    .await;
                }
                for routine in &matching {
                    // A trigger that runs it: PostgreSQL's dependency.
                    if let Some(trigger) = crate::core::rql::triggers::users_of(database, &routine.name, tx).await.first() {
                        return fail_statement(
                            state,
                            stream,
                            "2BP01",
                            &format!(
                                "cannot drop function {}() because other objects depend on it: trigger {} on table {} \
                                 depends on function {}()",
                                routine.name, trigger.name, trigger.table, routine.name
                            ),
                        )
                        .await;
                    }
                    if let Err(e) = functions::remove(database, routine, tx).await {
                        return fail_statement(state, stream, sqlstate_for(&e), &e).await;
                    }
                    // Its owner, grants and PUBLIC marker go with it, and
                    // those of its other overloads stay.
                    let dropped = crate::core::rql::routine_rights::dropped(database, routine.kind.noun(), &routine.name, tx);
                    if let Err(e) = Box::pin(dropped).await {
                        return fail_statement(state, stream, sqlstate_for(&e), &e).await;
                    }
                }
            }
            send_command_complete(stream, verb).await
        }
        RoutineStatement::Call { name, args } => {
            let found = functions::load(database, Some(&name), tx).await.unwrap_or_default();
            let Some(routine) = found.into_iter().find(|r| r.kind == RoutineKind::Procedure && r.arg_types.len() == args.len())
            else {
                return fail_statement(state, stream, "42883", &format!("procedure {name}() does not exist")).await;
            };
            if !state.principal.may_administer() && state.role_rights() {
                // Unreadable, refused: no checks are skipped (R0).
                let allowed = crate::core::rql::privileges::load_shared(database, tx).await.is_ok_and(|rows| {
                    crate::core::rql::privileges::may_execute(&rows, &state.principal.name, &crate::core::rql::routine_rights::key_for(&rows, &routine))
                });
                if !allowed {
                    return fail_statement(state, stream, "42501", &format!("permission denied for procedure {}", routine.name)).await;
                }
            }
            // A procedure's body that runs as its owner (`enter_definer`): its
            // arguments are the caller's: computed first, or a query written
            // as one would read with the owner's rights.
            let definer = match crate::core::rql::privileges::load_settled(database, tx).await {
                Ok(rows) => {
                    crate::core::rql::privileges::is_definer(&rows, &crate::core::rql::routine_rights::key_for(&rows, &routine))
                        || policy_paths::runs_as_owner(state, database)
                }
                Err(e) => return fail_statement(state, stream, sqlstate_for(&e), &e).await,
            };
            let mut args = args;
            if definer {
                for (n, arg) in args.iter_mut().enumerate() {
                    let ty = routine.arg_types.get(n).map(String::as_str).filter(|t| !t.is_empty()).unwrap_or("text");
                    match Box::pin(super::trigger_exec::value_of(database, state, &format!("CAST(({arg}) AS {ty})"))).await? {
                        Ok(value) => *arg = super::trigger_exec::literal(&value, None),
                        Err((code, message)) => return fail_statement(state, stream, &code, &message).await,
                    }
                }
            }
            let statements = match functions::procedure_statements(&routine, &args) {
                Ok(statements) => statements,
                Err((code, message)) => return fail_statement(state, stream, code, &message).await,
            };
            let before = match policy_paths::enter_definer(database, state, "procedure", &routine.name, routine.arg_types.len()).await {
                Ok(before) => before,
                Err((code, message)) => return fail_statement(state, stream, code, &message).await,
            };
            // In the caller's transaction, one statement after another; the
            // first failure is the CALL's. The body is a client's text.
            let of = policy_paths::BodyOf::Routine("procedure", &routine.name, routine.arg_types.len());
            let writers = match Box::pin(policy_paths::body_writers(database, state, &of, before.is_none())).await {
                Ok(writers) => writers,
                Err((code, message)) => {
                    policy_paths::leave_definer(state, before);
                    return fail_statement(state, stream, code, &message).await;
                }
            };
            let around = policy_paths::enter_body(state, Some(writers));
            let mut ran = Ok(Ok(String::new()));
            for sql in statements {
                let scope = super::sequence_statements::body_scope(database, state);
                let run = Box::pin(policy_paths::run_client_statement(database, state, &sql));
                ran = crate::core::rql::sequence::session::scoped(scope, run).await;
                if !matches!(ran, Ok(Ok(_))) {
                    break;
                }
            }
            policy_paths::leave_body(state, around);
            policy_paths::leave_definer(state, before);
            // (A refusal made before a statement ran has failed no block yet.)
            if let Err(e) = ran? {
                return fail_statement(state, stream, sqlstate_for(&e), &e).await;
            }
            send_command_complete(stream, "CALL").await
        }
    }
}
