//! The settings a function or a procedure runs under (`CREATE FUNCTION … SET`,
//! `rql::routine_settings`): taken for the call, and what the session had put
//! back after it, however the call ends.
//!
//! A `search_path` that names `pg_temp` after `public` also takes away the
//! session's temporary relations that a permanent one has the name of: how a
//! `SECURITY DEFINER` function reads its own tables, whoever calls it.

use super::set_config::Settings;
use super::*;
use crate::core::rql::routine_settings;

type Failure = (String, String);

/// What the session had before a call.
pub(super) struct Before {
    settings: Settings,
    /// What the block (or statement) keeps of them when it commits.
    kept: Settings,
    names: Vec<String>,
    /// No setting was changed in the block yet.
    unset: bool,
    /// Outside a statement of the session's there is nothing a `SET LOCAL`
    /// lasts in.
    scoped: bool,
    hidden: HiddenTemporaries,
}

/// Gives the session `settings`, those of the routine about to run. The answer
/// goes to [`leave`], however the body ends.
///
/// Its future hides its type: a setting is made by the statement path, which
/// calls functions.
pub(super) fn enter<'a>(
    database: &'a Arc<Database>,
    state: &'a mut SessionState,
    settings: &'a [String],
) -> std::pin::Pin<Box<dyn std::future::Future<Output = io::Result<Result<Option<Before>, Failure>>> + Send + 'a>> {
    Box::pin(async move {
        if settings.is_empty() {
            return Ok(Ok(None));
        }
        let scoped = !state.settings_scope && state.transaction.is_none();
        if scoped {
            state.begin_statement_settings();
        }
        let now = Settings::of(state);
        let mut before = Before {
            unset: state.settings_kept().is_none(),
            kept: state.settings_kept().cloned().unwrap_or_else(|| now.clone()),
            settings: now,
            names: Vec::with_capacity(settings.len()),
            scoped,
            hidden: HiddenTemporaries { tables: Vec::new(), were: state.temp_hidden.len() },
        };
        for entry in settings {
            before.names.push(routine_settings::parts(entry).0.to_ascii_lowercase());
            let set = routine_settings::as_statement(entry);
            let mut replies: Vec<u8> = Vec::new();
            let handled = internal_run(Box::pin(handle_builtin_query(state, &mut replies, &set, true))).await;
            let failed = match handled {
                Ok(handled) => match view_statements::error_in(&replies) {
                    None if !handled => {
                        let name = routine_settings::parts(entry).0;
                        Some(Ok(("0A000".to_string(), format!("SET {name} is not supported for a function"))))
                    }
                    failure => failure.map(Ok),
                },
                Err(e) => Some(Err(e)),
            };
            if let Some(failed) = failed {
                leave(state, Some(before));
                return failed.map(Err);
            }
        }
        if routine_settings::temporaries_last(settings) {
            let names = state.temp_tables.iter().filter(|t| temp_tables::hides_a_permanent(database, t)).map(|t| t.name.to_ascii_lowercase()).collect();
            before.hidden = take_temporaries(state, &names);
        }
        Ok(Ok(Some(before)))
    })
}

/// Gives the session back what it had. A setting the body made for the session
/// (a plain `SET`) stays, as in PostgreSQL.
pub(super) fn leave(state: &mut SessionState, before: Option<Before>) {
    let Some(before) = before else { return };
    put_temporaries_back(state, before.hidden);
    let kept = state.settings_kept().cloned();
    let mut to = Settings::of(state);
    for name in &before.names {
        if kept.as_ref().is_none_or(|kept| kept.agrees(&before.kept, name)) {
            to.take(before.settings.clone(), name);
        }
    }
    // Nothing the body set outlives it: no trace is left for the statement
    // around it, which would be a write's. (A `SET LOCAL` of another setting
    // does, until the block ends.)
    let untouched = before.unset && kept.as_ref().is_none_or(|kept| kept.same_as(&before.kept)) && to.same_as(&before.settings);
    state.put_back_settings(to);
    if untouched {
        match state.transaction.as_mut() {
            Some(t) => t.settings = None,
            None => state.settings_undo = None,
        }
    }
    if before.scoped {
        state.settings_scope = false;
        state.settings_undo = None;
    }
}

/// `run`, a statement of a body, under `zone`, the session's as it is now: one
/// that the body or its routine set is not the statement's around it.
pub(super) async fn in_zone<F: std::future::Future>(zone: crate::core::session_zone::SessionZone, run: F) -> F::Output {
    use crate::core::statement_clock::{self, StatementClock};
    let run = std::pin::pin!(run);
    match statement_clock::current().filter(|clock| clock.zone != zone) {
        Some(clock) => statement_clock::scope(StatementClock { zone, ..clock }, run).await,
        None => run.await,
    }
}

/// `settings` as a routine is to keep them: each with its value, that of the
/// session for `FROM CURRENT`, and refused where the session could not take it.
pub(super) async fn checked(
    database: &Arc<Database>,
    state: &mut SessionState,
    settings: &[String],
) -> io::Result<Result<Vec<String>, Failure>> {
    let mut out = Vec::with_capacity(settings.len());
    for entry in settings {
        let name = routine_settings::parts(entry).0;
        if let Some((code, message)) = routine_settings::refused(name) {
            return Ok(Err((code.to_string(), message)));
        }
        let key = name.to_ascii_lowercase();
        let now = show_parameter(state, &key);
        // (One of a name with a dot is the user's own.)
        if now.is_none() && (!key.contains('.') || !entry.contains('=')) {
            return Ok(Err(("42704".to_string(), format!("unrecognized configuration parameter \"{name}\""))));
        }
        out.push(match entry.contains('=') {
            true => entry.clone(),
            false => format!("{name}={}", now.unwrap_or_default()),
        });
    }
    Ok(match enter(database, state, &out).await? {
        Ok(before) => {
            leave(state, before);
            Ok(out)
        }
        Err(e) => Err(e),
    })
}
