//! `CREATE FUNCTION`/`PROCEDURE`, `DROP FUNCTION`/`PROCEDURE` and `CALL`,
//! answered above the engine (`core::rql::functions`).

use super::*;
use crate::core::rql::functions::{self, RoutineKind, RoutineStatement};

pub(super) async fn handle_routine_statement<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    parsed: Result<RoutineStatement, functions::Refusal>,
    // What a CREATE makes, for its owner to be recorded; none left when it
    // replaces one ([`privilege_statements::found_routine_refusal`]).
    made: &mut Option<privilege_statements::Object>,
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
            let named = found.iter().any(|r| r.kind == routine.kind);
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
            if named
                && let Some((code, message)) =
                    Box::pin(privilege_statements::found_routine_refusal(database, state, routine.kind.noun(), &routine.name, made)).await
            {
                return fail_statement(state, stream, code, &message).await;
            }
            // PREVIEW: a JavaScript body is compiled here, so a syntax error
            // is its creator's, and the client is told what it is using.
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
                crate::core::notice::push("NOTICE", "00000", crate::core::js::PREVIEW_NOTICE.to_string());
            }
            if let Err(e) = functions::store(database, &routine, existing.is_some(), tx).await {
                return fail_statement(state, stream, sqlstate_for(&e), &e).await;
            }
            // SECURITY DEFINER as a marker beside its owner; a replacement
            // without it runs as its callers again.
            let kind = if routine.kind == RoutineKind::Procedure { "procedure" } else { "function" };
            let key = format!("@{kind}:{}", routine.name);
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
                return fail_statement(state, stream, sqlstate_for(&e), &e).await;
            }
            send_command_complete(stream, verb).await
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
                    // Its owner, grants and PUBLIC marker go with it: kept, a
                    // routine made later under the name had them all.
                    let kind = if routine.kind == RoutineKind::Procedure { "procedure" } else { "function" };
                    let filter = format!("relation = {}", crate::auth::quote(&format!("@{kind}:{}", routine.name)));
                    if let Err(e) = crate::core::rql::privileges::delete_where(database, &filter, tx).await {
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
                    crate::core::rql::privileges::may_execute(&rows, &state.principal.name, &format!("@procedure:{}", routine.name))
                });
                if !allowed {
                    return fail_statement(state, stream, "42501", &format!("permission denied for procedure {}", routine.name)).await;
                }
            }
            // A SECURITY DEFINER procedure's body runs as its owner, but its
            // arguments are the caller's: computed first, or a query written
            // as one would read with the owner's rights.
            let key = format!("@procedure:{}", routine.name);
            let definer = match crate::core::rql::privileges::load_settled(database, tx).await {
                Ok(rows) => crate::core::rql::privileges::is_definer(&rows, &key),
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
            let before = match policy_paths::enter_definer(database, state, &key).await {
                Ok(before) => before,
                Err((code, message)) => return fail_statement(state, stream, code, &message).await,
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
                return fail_statement(state, stream, sqlstate_for(&e), &e).await;
            }
            send_command_complete(stream, "CALL").await
        }
    }
}
