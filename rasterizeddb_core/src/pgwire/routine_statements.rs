//! `CREATE FUNCTION`/`PROCEDURE`, `DROP FUNCTION`/`PROCEDURE` and `CALL`,
//! answered above the engine (`core::rql::functions`).

use super::*;
use crate::core::rql::functions::{self, RoutineKind, RoutineStatement};

/// Runs a routine statement. A `CREATE` and a `DROP` write several rows (the
/// function, its marker, its grants), each of which committed on its own:
/// between the old function's row and the new one's, another session's call
/// found no function, and a failure there left none. Outside a block they
/// run in one of their own, so everyone else sees the old function until the
/// new one is whole.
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
    let own_block = state.transaction.is_none() && !matches!(statement, RoutineStatement::Call { .. });
    if own_block {
        // The catalogue's own table is no part of the statement.
        if matches!(statement, RoutineStatement::Create { .. })
            && let Err(e) = functions::ensure_catalogue(database).await
        {
            return fail_statement(state, stream, sqlstate_for(&e), &e).await;
        }
        open_implicit_block(database, state);
    }
    let ran = Box::pin(run_routine_statement(database, state, stream, statement)).await;
    if own_block {
        let done = matches!(ran, Ok(Some(_)));
        let ended = Box::pin(end_own_block(database, state, done)).await;
        if done {
            // 08007 has committed here too.
            functions::committed(database).await;
            if let Err((code, message)) = ended {
                return fail_statement(state, stream, code, &message).await;
            }
        }
    }
    match ran? {
        Some(verb) => send_command_complete(stream, verb).await,
        None => Ok(()),
    }
}

/// [`handle_routine_statement`]'s statement: what it is answered with, or
/// `None` when it failed and the client has been told.
async fn run_routine_statement<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    statement: RoutineStatement,
) -> io::Result<Option<&'static str>>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let read_only = state.transaction.as_ref().map(|t| t.read_only).unwrap_or(state.default_read_only);
    let tx = state.current_tx();
    match statement {
        RoutineStatement::Create { routine, or_replace, security_definer } => {
            let verb = if routine.kind == RoutineKind::Function { "CREATE FUNCTION" } else { "CREATE PROCEDURE" };
            if read_only {
                return fail_statement(state, stream, "25006", &read_only_message(verb)).await.map(|()| None);
            }
            let is_new;
            let existing = match functions::load(database, Some(&routine.name), tx).await {
                Ok(found) => {
                    // The owner and the grants are those of the name.
                    is_new = !found.iter().any(|r| r.kind == routine.kind);
                    found.into_iter().find(|r| r.arg_types.len() == routine.arg_types.len())
                }
                Err(e) => return fail_statement(state, stream, "XX000", &e).await.map(|()| None),
            };
            if let Some(existing) = &existing {
                if !or_replace {
                    return fail_statement(
                        state,
                        stream,
                        "42723",
                        &format!("{} \"{}\" already exists with same argument types", routine.kind.noun(), routine.name),
                    )
                    .await
                    .map(|()| None);
                }
                if existing.kind != routine.kind {
                    return fail_statement(
                        state,
                        stream,
                        "42809",
                        &format!("\"{}\" is a {}", routine.name, existing.kind.noun()),
                    )
                    .await
                    .map(|()| None);
                }
                // Without the case: 1.2.9 kept a quoted name in lowercase.
                if !existing.return_type.eq_ignore_ascii_case(&routine.return_type) {
                    return fail_statement(state, stream, "42P13", "cannot change return type of existing function").await.map(|()| None);
                }
            }
            // The internal call of a JavaScript function, written by hand in a
            // body that is run as SQL, would run a source with no EXECUTE
            // asked (`stored_calls::client_text`).
            if routine.language != crate::core::js::LANGUAGE
                && let Some((code, message)) = crate::core::rql::stored_calls::body_refusal(&routine.body)
            {
                return fail_statement(state, stream, code, &message).await.map(|()| None);
            }
            // As PostgreSQL reads a body where it is written, unless told not
            // to (a restore says so).
            if routine.language == "plpgsql"
                && state.settings.get("check_function_bodies").and_then(|v| parse_bool_setting(v)) != Some(false)
                && let Ok(block) = crate::core::rql::triggers::parse_plpgsql(&routine.body)
                && let Some((code, message)) = crate::core::rql::plpgsql_conditions::unknown_condition(&block.body).or_else(|| {
                    (!routine.returns_set).then(|| crate::core::rql::plpgsql_conditions::set_returned(&block.body)).flatten()
                })
            {
                return fail_statement(state, stream, code, &message).await.map(|()| None);
            }
            // So are the items its GET DIAGNOSTICS names. (Any other body
            // that does not parse is kept: what the reader here calls a syntax
            // error may be one it does not know, and is said when it is run.)
            if routine.language == "plpgsql"
                && state.settings.get("check_function_bodies").and_then(|v| parse_bool_setting(v)) != Some(false)
                && let Err((code, message)) = crate::core::rql::triggers::parse_plpgsql(&routine.body)
                && (message.starts_with("diagnostics item ") || message.starts_with("unrecognized GET DIAGNOSTICS item "))
            {
                return fail_statement(state, stream, code, &message).await.map(|()| None);
            }
            // So are the types it takes from a table or a column.
            if routine.language == "plpgsql"
                && routine.body.contains('%')
                && state.settings.get("check_function_bodies").and_then(|v| parse_bool_setting(v)) != Some(false)
                && let Ok(block) = crate::core::rql::triggers::parse_plpgsql(&routine.body)
            {
                let arguments = routine.arg_names.iter().cloned().zip(routine.arg_types.iter().cloned()).collect();
                if let Some((code, message)) = Box::pin(trigger_exec::unknown_type(database, state, &block, arguments)).await? {
                    return fail_statement(state, stream, &code, &message).await.map(|()| None);
                }
            }
            // PREVIEW: a JavaScript body is compiled here, so a syntax error
            // is its creator's, and the client is told what it is using.
            if routine.language == crate::core::js::LANGUAGE {
                if let Some((code, message)) = crate::core::js::refusal() {
                    return fail_statement(state, stream, code, &message).await.map(|()| None);
                }
                let checked = if routine.return_type == "trigger" {
                    crate::core::js::check_trigger(&routine.name, &routine.body)
                } else {
                    crate::core::js::check(&routine.name, &routine.arg_names, &routine.body)
                };
                if let Err(e) = checked {
                    // A full pool or a stopped statement is no syntax error.
                    let code = if e.contains(": SyntaxError") { "42601" } else { sqlstate_for(&e) };
                    return fail_statement(state, stream, code, &e).await.map(|()| None);
                }
                crate::core::notice::push("NOTICE", "00000", crate::core::js::PREVIEW_NOTICE.to_string());
            }
            if let Err(e) = functions::store(database, &routine, existing.is_some(), tx).await {
                return fail_statement(state, stream, sqlstate_for(&e), &e).await.map(|()| None);
            }
            // SECURITY DEFINER as a marker beside its owner; a replacement
            // without it runs as its callers again.
            let kind = if routine.kind == RoutineKind::Procedure { "procedure" } else { "function" };
            let key = format!("@{kind}:{}", routine.name);
            if is_new && let Err(e) = super::privilege_statements::own_new(database, state, kind, &routine.name).await {
                return fail_statement(state, stream, sqlstate_for(&e), &e).await.map(|()| None);
            }
            // Held by no role (`-`): a role's DROP or DROP OWNED would
            // otherwise take it away and change what the function does.
            let marker = crate::core::rql::privileges::AclRow {
                relation: key.clone(),
                grantee: "-".to_string(),
                privilege: crate::core::rql::privileges::DEFINER.to_string(),
                grantor: state.principal.name.clone(),
                grantable: false,
            };
            let filter = format!(
                "relation = {} AND privilege = {}",
                crate::auth::quote(&key),
                crate::auth::quote(crate::core::rql::privileges::DEFINER)
            );
            let mut written = crate::core::rql::privileges::delete_where(database, &filter, tx).await;
            if security_definer && written.is_ok() {
                written = crate::core::rql::privileges::put(database, &marker, tx).await;
            }
            if let Err(e) = written {
                return fail_statement(state, stream, sqlstate_for(&e), &e).await.map(|()| None);
            }
            Ok(Some(verb))
        }
        RoutineStatement::Drop { kind, targets, if_exists } => {
            let verb = if kind == RoutineKind::Function { "DROP FUNCTION" } else { "DROP PROCEDURE" };
            if read_only {
                return fail_statement(state, stream, "25006", &read_only_message(verb)).await.map(|()| None);
            }
            for (name, arity) in targets {
                let found = functions::load(database, Some(&name), tx).await.unwrap_or_default();
                let overloads = found.len();
                let of_the_kind = found.iter().filter(|r| r.kind == kind).count();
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
                    return fail_statement(state, stream, "42883", &format!("{} {}() does not exist", kind.noun(), name)).await.map(|()| None);
                }
                if arity.is_none() && matching.len() > 1 {
                    return fail_statement(
                        state,
                        stream,
                        "42725",
                        &format!("{} name \"{name}\" is not unique (name its argument types)", kind.noun()),
                    )
                    .await
                    .map(|()| None);
                }
                // A table that calls it in a DEFAULT, a CHECK, a generated
                // column or an index: by its number of arguments, which is
                // how a call picks one of several, or as the last of the name.
                if kind == RoutineKind::Function {
                    let last = matching.len() == overloads;
                    let called = |args: usize| last || matching.iter().any(|r| r.arg_types.len() == args);
                    let going = state.transaction.as_ref().map(|t| database.block_drops_pending(t.id)).unwrap_or_default();
                    let user = crate::core::rql::stored_calls::user_of(database, &name, &called, &going);
                    if let Some(user) = user {
                        return fail_statement(
                            state,
                            stream,
                            "2BP01",
                            &format!(
                                "cannot drop function {name}() because other objects depend on it: {user} depends on \
                                 function {name}()"
                            ),
                        )
                        .await
                        .map(|()| None);
                    }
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
                        .await
                        .map(|()| None);
                    }
                    if let Err(e) = functions::remove(database, routine, tx).await {
                        return fail_statement(state, stream, sqlstate_for(&e), &e).await.map(|()| None);
                    }
                    // Its owner, grants and PUBLIC marker go with the last of
                    // the name: kept, a routine made later under it had them
                    // all, and gone too early, PUBLIC might call the others.
                    if matching.len() < of_the_kind {
                        continue;
                    }
                    let kind = if routine.kind == RoutineKind::Procedure { "procedure" } else { "function" };
                    let filter = format!("relation = {}", crate::auth::quote(&format!("@{kind}:{}", routine.name)));
                    if let Err(e) = crate::core::rql::privileges::delete_where(database, &filter, tx).await {
                        return fail_statement(state, stream, sqlstate_for(&e), &e).await.map(|()| None);
                    }
                }
            }
            Ok(Some(verb))
        }
        RoutineStatement::Call { name, args } => {
            let found = functions::load_to_call(database, &name, tx).await.unwrap_or_default();
            let (routine, mut args) = match functions::called_procedure(&name, &found, &args) {
                Ok(called) => called,
                Err((code, message)) => return fail_statement(state, stream, code, &message).await.map(|()| None),
            };
            if !state.principal.may_administer() && state.role_rights() {
                // Unreadable, refused: no checks are skipped (R0).
                let allowed = crate::core::rql::privileges::load_shared(database, tx).await.is_ok_and(|rows| {
                    crate::core::rql::privileges::may_execute(&rows, &state.principal.name, &format!("@procedure:{}", routine.name))
                });
                if !allowed {
                    return fail_statement(state, stream, "42501", &format!("permission denied for procedure {}", routine.name)).await.map(|()| None);
                }
            }
            // A SECURITY DEFINER procedure's body runs as its owner, but its
            // arguments are the caller's: computed first, or a query written
            // as one would read with the owner's rights.
            let key = format!("@procedure:{}", routine.name);
            let definer = match crate::core::rql::privileges::load_settled(database, tx).await {
                Ok(rows) => crate::core::rql::privileges::is_definer(&rows, &key),
                Err(e) => return fail_statement(state, stream, sqlstate_for(&e), &e).await.map(|()| None),
            };
            // So is any procedure's argument that holds a query: put in the
            // body, it read the rows the body writes.
            for (n, arg) in args.iter_mut().enumerate() {
                if !definer && !crate::core::rql::call_scope::holds_a_query(arg) {
                    continue;
                }
                let ty = routine.arg_types.get(n).map(String::as_str).filter(|t| !t.is_empty()).unwrap_or("text");
                let cast = match functions::cast_as(&routine, arg, ty) {
                    Ok(cast) => cast,
                    Err((code, message)) => return fail_statement(state, stream, code, &message).await.map(|()| None),
                };
                match Box::pin(super::trigger_exec::value_of(database, state, &cast)).await? {
                    Ok(value) => *arg = super::trigger_exec::literal(&value, None),
                    Err((code, message)) => return fail_statement(state, stream, &code, &message).await.map(|()| None),
                }
            }
            let statements = match functions::procedure_statements(&routine, &args) {
                Ok(statements) => statements,
                Err((code, message)) => return fail_statement(state, stream, code, &message).await.map(|()| None),
            };
            let before = match policy_paths::enter_definer(database, state, &key).await {
                Ok(before) => before,
                Err((code, message)) => return fail_statement(state, stream, code, &message).await.map(|()| None),
            };
            // In the caller's transaction, one statement after another; the
            // first failure is the CALL's. The body is a client's text.
            let around = policy_paths::enter_body(state);
            let mut ran = Ok(Ok(String::new()));
            for sql in statements {
                ran = Box::pin(policy_paths::run_client_statement(database, state, &sql)).await;
                if !matches!(ran, Ok(Ok(_))) {
                    break;
                }
            }
            policy_paths::leave_body(state, around);
            policy_paths::leave_definer(state, before);
            // (A refusal made before a statement ran has failed no block yet.)
            if let Err(e) = ran? {
                return fail_statement(state, stream, sqlstate_for(&e), &e).await.map(|()| None);
            }
            Ok(Some("CALL"))
        }
    }
}
