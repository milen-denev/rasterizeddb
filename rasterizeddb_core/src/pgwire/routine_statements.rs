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
    result_formats: &[i16],
    omit_description: bool,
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
    let ran = Box::pin(run_routine_statement(database, state, stream, statement, result_formats, omit_description)).await;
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
    result_formats: &[i16],
    omit_description: bool,
) -> io::Result<Option<&'static str>>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let read_only = state.transaction.as_ref().map(|t| t.read_only).unwrap_or(state.default_read_only);
    let tx = state.current_tx();
    match statement {
        RoutineStatement::Create { mut routine, or_replace, security_definer } => {
            let verb = if routine.kind == RoutineKind::Function { "CREATE FUNCTION" } else { "CREATE PROCEDURE" };
            if read_only {
                return fail_statement(state, stream, "25006", &read_only_message(verb)).await.map(|()| None);
            }
            let named = match functions::load(database, Some(&routine.name), tx).await {
                Ok(named) => named,
                Err(e) => return fail_statement(state, stream, "XX000", &e).await.map(|()| None),
            };
            // The owner and the grants are those of the name.
            let is_new = !named.iter().any(|r| r.kind == routine.kind);
            let existing = named.iter().find(|r| r.same_types(&routine)).cloned();
            match &existing {
                Some(existing) => routine.row = existing.row.clone(),
                None => routine.key_beside(&named),
            }
            routine.several = named.iter().any(|r| r.arg_types.len() == routine.arg_types.len() && !r.same_types(&routine));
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
                if let Some((code, message)) = functions::not_a_replacement(existing, &routine) {
                    return fail_statement(state, stream, code, &message).await.map(|()| None);
                }
            }
            // (A declaration's call that leaves arguments out has no more of
            // its function than the name.)
            if existing.is_none()
                && let Some(user) = declared_with_fewer(database, state, &routine, &named)
            {
                let message = format!(
                    "a second function {} that takes the arguments {user} gives the first, which has more, is not supported",
                    routine.name
                );
                return fail_statement(state, stream, "0A000", &message).await.map(|()| None);
            }
            if let Some((code, message)) = Box::pin(refused_parameters(database, state, &routine)).await? {
                return fail_statement(state, stream, &code, &message).await.map(|()| None);
            }
            // Each setting with its value, and one the session would not take
            // refused here.
            if !routine.settings.is_empty() {
                match super::function_settings::checked(database, state, &routine.settings).await? {
                    Ok(settings) => routine.settings = settings,
                    Err((code, message)) => return fail_statement(state, stream, &code, &message).await.map(|()| None),
                }
            }
            if state.settings.get("check_function_bodies").and_then(|v| parse_bool_setting(v)) != Some(false)
                && let Some((code, message)) = crate::core::rql::run_form::mismatch(database, &routine, true)
            {
                state.raised_in.push(format!("SQL function \"{}\"", routine.name));
                return fail_statement(state, stream, code, &message).await.map(|()| None);
            }
            // A comment left open in the body, or a comma between nothing.
            if routine.language != crate::core::js::LANGUAGE
                && state.settings.get("check_function_bodies").and_then(|v| parse_bool_setting(v)) != Some(false)
                && let Some((code, message)) = crate::core::sql_scan::settled_comments(&routine.body)
                    .err()
                    .map(|e| ("42601", e))
                    .or_else(|| crate::core::sql_scan::out_of_place(&routine.body))
            {
                return fail_statement(state, stream, code, &message).await.map(|()| None);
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
                && let Some((code, message)) = crate::core::rql::plpgsql_conditions::refused_body(&block.body).or_else(|| {
                    (!routine.returns_set).then(|| crate::core::rql::plpgsql_conditions::set_returned(&block.body)).flatten()
                }).or_else(|| {
                    let takes_none = routine.returns_set || routine.return_type.eq_ignore_ascii_case("void");
                    let refused = || crate::core::rql::plpgsql_conditions::value_not_taken(&block.body, routine.returns_set);
                    (routine.kind == RoutineKind::Function && takes_none).then(refused).flatten()
                }).or_else(|| {
                    let outputs = !routine.out_variables().is_empty();
                    outputs.then(|| crate::core::rql::plpgsql_conditions::value_returned(&block.body)).flatten()
                })
            {
                return fail_statement(state, stream, code, &message).await.map(|()| None);
            }
            // So are its options, its cursors' arguments and the like. (Any
            // other body that does not parse is kept: what the reader here
            // calls a syntax error may be one it does not know, and is said
            // when it is run.)
            if routine.language == "plpgsql"
                && state.settings.get("check_function_bodies").and_then(|v| parse_bool_setting(v)) != Some(false)
                && let Some((code, message)) = crate::core::rql::triggers::refused_where_written(&routine)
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
            if existing.is_some()
                && routine.kind == RoutineKind::Function
                && let Err((code, message)) = super::routine_users::drop_left(database, state, &routine).await?
            {
                return fail_statement(state, stream, &code, &message).await.map(|()| None);
            }
            if existing.is_none()
                && !named.is_empty()
                && let Err((code, message)) = Box::pin(super::routine_users::pin(database, &routine.name, tx)).await
            {
                return fail_statement(state, stream, &code, &message).await.map(|()| None);
            }
            // Asked when it was read, too (`privilege_statements::check`): it
            // may have been committed by another session since.
            if let Some(existing) = &existing
                && let Some((code, message)) = Box::pin(replaced_refusal(database, state, existing)).await
            {
                return fail_statement(state, stream, code, &message).await.map(|()| None);
            }
            let stored = match functions::store(database, &routine, existing.is_some(), tx).await {
                Ok(()) if routine.several => functions::note_several(database, &routine.name, tx).await,
                stored => stored,
            };
            if let Err(e) = stored {
                return fail_statement(state, stream, sqlstate_for(&e), &e).await.map(|()| None);
            }
            // SECURITY DEFINER as a marker beside its owner; a replacement
            // without it runs as its callers again.
            let kind = if routine.kind == RoutineKind::Procedure { "procedure" } else { "function" };
            // (Another session may have made one of the name meanwhile.)
            let is_new = match is_new {
                false => false,
                true => match functions::load(database, Some(&routine.name), tx).await {
                    Ok(now) => !now.iter().any(|r| r.kind == routine.kind && !r.same_types(&routine)),
                    Err(e) => return fail_statement(state, stream, "XX000", &e).await.map(|()| None),
                },
            };
            // A second one of the name has rights of its own.
            let beside = existing.is_none() && !is_new;
            let rights = async {
                if beside {
                    crate::core::rql::routine_rights::apart(database, kind, &routine.name, Some(&routine), tx).await?;
                }
                let key = crate::core::rql::routine_rights::standing(database, &routine, tx).await?;
                if is_new || beside {
                    let name = key.split_once(':').map_or(routine.name.as_str(), |(_, name)| name);
                    super::privilege_statements::own_new(database, state, kind, name).await?;
                }
                mark_definer(database, state, &key, security_definer, tx).await?;
                crate::core::rql::routine_rights::settle(database, kind, &routine.name, tx).await
            };
            if let Err(e) = rights.await {
                return fail_statement(state, stream, sqlstate_for(&e), &e).await.map(|()| None);
            }
            Ok(Some(verb))
        }
        RoutineStatement::Drop { kind, targets, if_exists, cascade } => {
            let verb = if kind == RoutineKind::Function { "DROP FUNCTION" } else { "DROP PROCEDURE" };
            if read_only {
                return fail_statement(state, stream, "25006", &read_only_message(verb)).await.map(|()| None);
            }
            for (name, types) in targets {
                let found = functions::load(database, Some(&name), tx).await.unwrap_or_default();
                let of_the_kind = found.iter().filter(|r| r.kind == kind).count();
                let matching: Vec<_> = found
                    .into_iter()
                    .filter(|r| r.kind == kind && types.as_ref().is_none_or(|types| r.is_of(types)))
                    .collect();
                let shown = types.as_ref().map_or_else(String::new, |types| types.join(", "));
                if matching.is_empty() {
                    if if_exists {
                        crate::core::notice::push(
                            "NOTICE",
                            "00000",
                            format!("{} {name}({shown}) does not exist, skipping", kind.noun()),
                        );
                        continue;
                    }
                    return fail_statement(state, stream, "42883", &format!("{} {name}({shown}) does not exist", kind.noun())).await.map(|()| None);
                }
                if types.is_none() && matching.len() > 1 {
                    return fail_statement(state, stream, "42725", &format!("{} name \"{name}\" is not unique", kind.noun())).await.map(|()| None);
                }
                for routine in &matching {
                    if kind == RoutineKind::Function
                        && let Err((code, message)) = super::routine_users::let_go(database, state, routine, cascade).await?
                    {
                        return fail_statement(state, stream, &code, &message).await.map(|()| None);
                    }
                    let removed = match functions::remove(database, routine, tx).await {
                        Ok(()) if routine.several => functions::note_several(database, &routine.name, tx).await,
                        removed => removed,
                    };
                    if let Err(e) = removed {
                        return fail_statement(state, stream, sqlstate_for(&e), &e).await.map(|()| None);
                    }
                    // Its owner, grants and PUBLIC marker go with the last of
                    // the name: kept, a routine made later under it had them
                    // all, and gone too early, PUBLIC might call the others.
                    if let Err(e) = crate::core::rql::routine_rights::forget(database, routine, matching.len() == of_the_kind, tx).await {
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
            if let Err((code, message)) = may_call(database, state, &routine).await {
                return fail_statement(state, stream, code, &message).await.map(|()| None);
            }
            // What it answers with: one row, when it has `OUT` parameters.
            let outputs: Vec<Option<String>> = if routine.language == "plpgsql" {
                match super::trigger_exec::run_procedure(database, state, &routine, &args).await? {
                    Ok(outputs) => outputs.into_iter().map(|(_, _, value)| value).collect(),
                    Err((code, message)) => return fail_statement(state, stream, &code, &message).await.map(|()| None),
                }
            } else {
                match run_sql_procedure(database, state, &routine, &mut args).await? {
                    Ok(outputs) => outputs,
                    Err((code, message)) => return fail_statement(state, stream, &code, &message).await.map(|()| None),
                }
            };
            if !routine.arg_modes.is_empty() {
                let value = |n: usize| super::trigger_exec::literal(outputs.get(n).unwrap_or(&None), None);
                let row = routine.output_row(&value);
                let row = match row {
                    Ok(row) => row,
                    Err((code, message)) => return fail_statement(state, stream, code, &message).await.map(|()| None),
                };
                if let Err(e) = super::trigger_exec::answer_row(database, state, stream, &row, result_formats, omit_description).await? {
                    return fail_statement(state, stream, sqlstate_for(&e), &e).await.map(|()| None);
                }
            }
            Ok(Some("CALL"))
        }
    }
}

/// The refusal of a `CREATE OR REPLACE` of `existing`, which is another role's.
async fn replaced_refusal(database: &Arc<Database>, state: &SessionState, existing: &functions::Routine) -> Option<(&'static str, String)> {
    use crate::core::rql::{privileges, routine_rights};
    if !state.role_rights() || state.principal.may_administer() {
        return None;
    }
    let rows = match privileges::load_shared(database, state.current_tx()).await {
        Ok(rows) => rows,
        Err(e) => return Some(privileges::unreadable("privilege", &e)),
    };
    let owned = privileges::owns(&rows, &state.principal.name, &routine_rights::key(existing));
    (!owned).then(|| ("42501", format!("must be owner of {} {}", existing.kind.noun(), existing.name)))
}

/// What PostgreSQL finds in the parameters of `routine` by its types: a
/// default that is no value of its parameter's. And an `OUT` parameter that is
/// a row beside others, which this engine has no column for.
async fn refused_parameters(
    database: &Arc<Database>,
    state: &mut SessionState,
    routine: &functions::Routine,
) -> io::Result<Option<super::trigger_exec::Failure>> {
    let tx = state.current_tx();
    let columns = routine.table_columns().ok().flatten().unwrap_or_default();
    let of_columns = columns.iter().map(|(_, ty)| ty.as_str());
    let given = routine.arg_types.iter().map(String::as_str).chain(routine.declared.iter().map(|d| d.ty.as_str())).chain(of_columns);
    // (A procedure returns none, a function of `OUT` parameters theirs.)
    let returned = Some(routine.return_type.as_str()).filter(|ty| !ty.is_empty() && !ty.starts_with("table(") && routine.declared.is_empty());
    for (ty, returned) in given.map(|ty| (ty, false)).chain(returned.map(|ty| (ty, true))) {
        match Box::pin(crate::core::rql::reg_casts::no_type_of_a_routine(database, ty, returned, tx)).await {
            Ok(None) => {}
            Ok(Some((code, message))) => return Ok(Some((code.into(), message))),
            Err(e) => return Ok(Some(("XX000".into(), e))),
        }
    }
    let is_a_row = |ty: &str| ty == "record" || crate::core::rql::expr::cast_target(ty).is_none() && database.schema_view(ty).is_some();
    let outputs = routine.out_columns();
    let of_a_row = outputs.iter().find(|(mode, _, ty)| is_a_row(ty) && (outputs.len() > 1 || *mode == 'b' || ty == "record"));
    if let Some((_, name, _)) = of_a_row {
        return Ok(Some(("0A000".into(), format!("OUT parameter \"{name}\": a row is supported as the one OUT parameter of a table's type alone"))));
    }
    let first = routine.arg_types.len().saturating_sub(routine.arg_defaults.len());
    for (default, ty) in routine.arg_defaults.iter().zip(routine.arg_types.iter().skip(first)) {
        // (A constant alone: anything else is worked out by each call.)
        let bytes = default.as_bytes();
        if bytes.first() != Some(&b'\'') || crate::core::sql_scan::string_literal_end(bytes, 0, false) != bytes.len() {
            continue;
        }
        let cast = match functions::cast_as(routine, default, ty) {
            Ok(cast) => cast,
            Err((code, message)) => return Ok(Some((code.to_string(), message))),
        };
        if let Err(e) = Box::pin(super::trigger_exec::value_of(database, state, &cast)).await? {
            return Ok(Some(e));
        }
    }
    Ok(None)
}

/// Writes that the routine kept under `key` in the ACL is `SECURITY DEFINER`,
/// or takes the mark away.
pub(super) async fn mark_definer(
    database: &Arc<Database>,
    state: &SessionState,
    key: &str,
    on: bool,
    tx: Option<crate::core::mvcc::transaction::TxId>,
) -> Result<(), String> {
    use crate::core::rql::privileges::{self, DEFINER};
    let filter = format!("relation = {} AND privilege = {}", crate::auth::quote(key), crate::auth::quote(DEFINER));
    privileges::delete_where(database, &filter, tx).await?;
    if on {
        // Held by no role (`-`): a role's DROP or DROP OWNED would otherwise
        // take it away and change what the function does.
        let marker = privileges::AclRow {
            relation: key.to_string(),
            grantee: "-".to_string(),
            privilege: DEFINER.to_string(),
            grantor: state.principal.name.clone(),
            grantable: false,
        };
        privileges::put(database, &marker, tx).await?;
    }
    Ok(())
}

/// Whether the session's role may call `routine`.
pub(super) async fn may_call(
    database: &Arc<Database>,
    state: &SessionState,
    routine: &functions::Routine,
) -> Result<(), functions::Refusal> {
    if state.principal.may_administer() || !state.role_rights() {
        return Ok(());
    }
    // Unreadable, refused: no checks are skipped (R0).
    let allowed = crate::core::rql::privileges::load_shared(database, state.current_tx()).await.is_ok_and(|rows| {
        crate::core::rql::privileges::may_execute(&rows, &state.principal.name, &crate::core::rql::routine_rights::key(routine))
    });
    if allowed { Ok(()) } else { Err(("42501", format!("permission denied for procedure {}", routine.name))) }
}

/// Runs a procedure in SQL, or a JavaScript one, one statement after another:
/// the first failure is the `CALL`'s. Outside a transaction its statements
/// are one, as in PostgreSQL: one that failed takes back those before it.
/// What its last statement answers is its `OUT` parameters' values.
async fn run_sql_procedure(
    database: &Arc<Database>,
    state: &mut SessionState,
    routine: &functions::Routine,
    args: &mut [String],
) -> io::Result<Result<Vec<Option<String>>, super::trigger_exec::Failure>> {
    let owned = |(code, message): functions::Refusal| (code.to_string(), message);
    // A SECURITY DEFINER procedure's body runs as its owner, but its
    // arguments are the caller's: computed first, or a query written as one
    // would read with the owner's rights.
    let key = crate::core::rql::routine_rights::key(routine);
    let definer = match crate::core::rql::privileges::load_settled(database, state.current_tx()).await {
        Ok(rows) => crate::core::rql::privileges::is_definer(&rows, &key),
        Err(e) => return Ok(Err((sqlstate_for(&e).to_string(), e))),
    };
    // So is any procedure's argument that holds a query: put in the body, it
    // read the rows the body writes. And one that computes, for a body that
    // may read it twice.
    for (n, arg) in args.iter_mut().enumerate() {
        if routine.is_out(n) {
            *arg = "NULL".to_string();
            continue;
        }
        let volatile = crate::core::rql::generated::is_volatile(arg);
        if !definer && !volatile && !crate::core::rql::call_scope::holds_a_query(arg) {
            continue;
        }
        let ty = routine.arg_types.get(n).map(String::as_str).filter(|t| !t.is_empty()).unwrap_or("text");
        let cast = match functions::cast_as(routine, arg, ty) {
            Ok(cast) => cast,
            Err(e) => return Ok(Err(owned(e))),
        };
        match Box::pin(super::trigger_exec::value_of(database, state, &cast)).await? {
            Ok(value) => *arg = super::trigger_exec::literal(&value, None),
            Err(e) => return Ok(Err(e)),
        }
    }
    let statements = match functions::procedure_statements(routine, args) {
        Ok(statements) => statements,
        Err(e) => return Ok(Err(owned(e))),
    };
    // Its transaction is its caller's, and so is the end of it.
    let ends = |sql: &String| {
        let first = crate::core::sql_scan::after_leading_comments(sql).split(|c: char| !c.is_ascii_alphabetic()).next().unwrap_or("");
        ["BEGIN", "START", "COMMIT", "ROLLBACK", "END", "ABORT", "SAVEPOINT", "RELEASE"].iter().find(|w| first.eq_ignore_ascii_case(w)).copied()
    };
    if let Some(word) = statements.iter().find_map(ends) {
        return Ok(Err(("0A000".into(), format!("{word} is not allowed in an SQL function"))));
    }
    let own_block = state.transaction.is_none() && (statements.len() > 1 || !routine.settings.is_empty()) && statements.iter().all(|sql| opens_an_implicit_block(sql));
    if own_block && let Err(e) = Box::pin(view_statements::open_own_block(database, state)).await? {
        return Ok(Err(super::trigger_exec::failure(e)));
    }
    let before = match policy_paths::enter_definer(database, state, &key).await {
        Ok(before) => before,
        Err(e) => {
            if own_block {
                let _ = Box::pin(end_own_block(database, state, false)).await;
            }
            return Ok(Err(owned(e)));
        }
    };
    let settings = match super::function_settings::enter(database, state, &routine.settings).await {
        Ok(Ok(settings)) => settings,
        refused => {
            policy_paths::leave_definer(state, before);
            if own_block {
                let _ = Box::pin(end_own_block(database, state, false)).await;
            }
            return refused.map(|refused| refused.map(|_| Vec::new()));
        }
    };
    // The body is a client's text.
    let around = policy_paths::enter_body(state);
    let outputs = routine.outputs().len();
    let last = statements.len();
    let mut ran = Ok(Ok(Vec::new()));
    let mut refused: Option<super::trigger_exec::Failure> = None;
    let mut failed = 0;
    // Each of its statements reads a replication slot for itself.
    #[cfg(feature = "logical_replication")]
    let slots = crate::core::rql::slot_changes::Body::begin();
    for (n, sql) in statements.iter().enumerate() {
        #[cfg(feature = "logical_replication")]
        slots.settle();
        #[cfg(feature = "sharding")]
        if let Some((code, message)) = super::one_shard::refusal(database, state, sql).await {
            refused = Some((code.to_string(), message));
            ran = Ok(Err(String::new()));
            break;
        }
        ran = if outputs > 0 && n + 1 == last {
            Box::pin(super::trigger_exec::query_as_caller(database, state, sql, &[]))
                .await
                .map(|ran| ran.map(|found| found.rows.into_iter().next().unwrap_or_else(|| vec![None; outputs])))
        } else {
            Box::pin(policy_paths::run_client_statement(database, state, sql)).await.map(|ran| ran.map(|_| Vec::new()))
        };
        if !matches!(ran, Ok(Ok(_))) {
            failed = n + 1;
            break;
        }
    }
    let mut raised_in = std::mem::take(&mut state.raised_in);
    policy_paths::leave_body(state, around);
    super::function_settings::leave(state, settings);
    policy_paths::leave_definer(state, before);
    if own_block {
        let done = matches!(ran, Ok(Ok(_)));
        let ended = Box::pin(end_own_block(database, state, done)).await;
        if done && let Err(e) = ended {
            return Ok(Err(owned(e)));
        }
    }
    if failed > 0 && routine.language == "sql" {
        raised_in.push(format!("SQL function \"{}\" statement {failed}", routine.name));
        state.raised_in = raised_in;
    }
    // (A refusal made before a statement ran has failed no block yet.)
    Ok(match ran? {
        Ok(row) if row.len() != outputs => {
            Err(("42P13".into(), format!("return type mismatch in function declared to return record: {} of {outputs} columns", row.len())))
        }
        Ok(row) => Ok(row),
        Err(e) => Err(refused.unwrap_or_else(|| super::trigger_exec::failure(e))),
    })
}

/// A declaration of a table with a call that leaves arguments out of one of
/// `named`, the functions of the name of `routine`, and that `routine`, which
/// is about to be made, would take as it is (`stored_calls::settled`).
pub(super) fn declared_with_fewer(database: &Database, state: &SessionState, routine: &functions::Routine, named: &[functions::Routine]) -> Option<String> {
    use crate::core::rql::stored_calls::{User, users};
    let functions = || named.iter().filter(|r| r.kind == RoutineKind::Function);
    let given = routine.arg_types.len();
    if routine.kind != RoutineKind::Function || functions().next().is_none() || functions().any(|r| r.arg_types.len() == given) {
        return None;
    }
    let going = state.transaction.as_ref().map(|t| database.block_drops_pending(t.id)).unwrap_or_default();
    let fewer = |args: usize| args == given && functions().any(|r| r.takes(args));
    let calls = |text: &str| functions::calls_function(text, &routine.name, &fewer);
    users(database, &calls, &going).iter().find(|user| !matches!(user, User::Unused { .. })).map(User::told)
}
