//! Where in PL/pgSQL an error was raised: the CONTEXT of the error a client
//! reads, and `PG_EXCEPTION_CONTEXT` in a handler.
//!
//! PostgreSQL asks each function around an error as it raises it. Here an
//! error is a value handed out through them, and each adds its line on the
//! way (`SessionState::raised_in`). A function whose body was put in the
//! statement as an expression (`rql::plpgsql_inline`) has none to add.

use super::*;
use crate::core::rql::catalog_views::pg_ident;
use std::sync::atomic::Ordering;

/// What a body does before its first statement.
pub(super) const DECLARING: &str = " during statement block local variable initialization";

/// `f(integer,text)`, as PostgreSQL names what it runs.
fn called(ctx: &Context<'_>) -> String {
    match ctx.routine {
        Some(routine) => crate::pgwire::routine_users::signature(routine).replace(", ", ","),
        None if ctx.trigger.function == "inline_code_block" => ctx.trigger.function.clone(),
        None => format!("{}()", pg_ident(&ctx.trigger.function)),
    }
}

/// The line that tells of the function of `ctx`, `doing` what.
pub(super) fn place(ctx: &Context<'_>, doing: &str) -> String {
    format!("PL/pgSQL function {}{doing}", called(ctx))
}

/// Adds the function of `ctx`, whose error was in no statement of it: `doing`
/// what, with a space before it, or nothing.
pub(super) fn of_body(state: &mut SessionState, ctx: &Context<'_>, doing: &str) {
    if !ctx.placed.swap(true, Ordering::Relaxed) {
        state.raised_in.push(place(ctx, doing));
    }
}

/// Adds the place of `stmts[at]`, which failed with `code`. Not of one that
/// has no line: an `EXECUTE` runs what it computed, and that one has it.
pub(super) fn of_statement(
    state: &mut SessionState,
    ctx: &Context<'_>,
    stmts: &[PlStmt],
    at: usize,
    code: &str,
    vars: &[(String, String, Option<String>)],
) {
    let Some(stmt) = stmts.get(at) else { return };
    if ctx.placed.load(Ordering::Relaxed) {
        return;
    }
    match stmt {
        PlStmt::Sql(text) if dynamic_execute(text).is_some() || transaction_end(text).is_some() => {}
        // (No row, or too many, is the body's own error.)
        PlStmt::SelectInto { query, .. } if !matches!(code, "P0002" | "P0003") => of_text(state, code, query),
        PlStmt::Perform(text)
        | PlStmt::Sql(text)
        | PlStmt::Computed(text)
        | PlStmt::Call(text)
        | PlStmt::ReturnQuery { query: text, dynamic: false } => of_text(state, code, text),
        _ => {}
    }
    let line = at.checked_sub(1).and_then(|before| match stmts[before] {
        PlStmt::Line(line, case) => Some((line, case)),
        _ => None,
    });
    if let Some((line, case)) = line {
        of_body(state, ctx, &format!(" line {line} at {}", if case { "CASE" } else { kind(stmt, vars) }));
    }
}

/// Adds the statement `text` that failed with `code` as it ran. One that
/// could not be read has no such line in PostgreSQL either.
pub(super) fn of_text(state: &mut SessionState, code: &str, text: &str) {
    let unread = match code {
        "42601" => true,
        "42P01" | "42703" | "42702" | "42883" | "42803" | "42804" | "42846" | "42809" | "42704" | "42P10" | "42P18" | "42P20" => {
            ["SELECT", "WITH", "INSERT", "UPDATE", "DELETE", "MERGE", "VALUES"].iter().any(|w| first_word(text).eq_ignore_ascii_case(w))
        }
        _ => false,
    };
    if !unread {
        state.raised_in.push(format!("SQL statement \"{}\"", text.trim()));
    }
}

/// What PostgreSQL calls a statement (`plpgsql_stmt_typename`).
fn kind(stmt: &PlStmt, vars: &[(String, String, Option<String>)]) -> &'static str {
    match stmt {
        PlStmt::Assign { .. } => "assignment",
        PlStmt::If { .. } => "IF",
        PlStmt::Case { .. } => "CASE",
        PlStmt::Return(_) => "RETURN",
        PlStmt::ReturnNext(_) => "RETURN NEXT",
        PlStmt::ReturnQuery { .. } => "RETURN QUERY",
        PlStmt::Raise { .. } | PlStmt::Reraise => "RAISE",
        PlStmt::Call(_) => "CALL",
        PlStmt::Open { .. } => "OPEN",
        PlStmt::Fetch { moving, .. } => if *moving { "MOVE" } else { "FETCH" },
        PlStmt::Close(_) => "CLOSE",
        PlStmt::Assert { .. } => "ASSERT",
        PlStmt::Diagnostics { stacked, .. } => if *stacked { "GET STACKED DIAGNOSTICS" } else { "GET DIAGNOSTICS" },
        PlStmt::Perform(_) => "PERFORM",
        PlStmt::Sql(text) | PlStmt::Computed(text) => match transaction_end(text) {
            _ if dynamic_execute(text).is_some() => "EXECUTE",
            Some(true) => "COMMIT",
            Some(false) => "ROLLBACK",
            None => "SQL statement",
        },
        PlStmt::SelectInto { .. } => "SQL statement",
        PlStmt::ForQuery { array: Some(_), .. } => "FOREACH over array",
        PlStmt::ForQuery { query, .. } if query.starts_with(triggers::SLICES) => "FOREACH over array",
        PlStmt::ForQuery { dynamic: true, .. } => "FOR over EXECUTE statement",
        PlStmt::ForQuery { query, .. } if vars.iter().any(|(name, _, _)| name.eq_ignore_ascii_case(query.trim())) => "FOR over cursor",
        PlStmt::ForQuery { .. } => "FOR over SELECT rows",
        PlStmt::ForRange { .. } => "FOR with integer loop variable",
        PlStmt::While { cond: Some(_), .. } => "WHILE",
        PlStmt::While { cond: None, .. } => "LOOP",
        PlStmt::Leave { exit, .. } => if *exit { "EXIT" } else { "CONTINUE" },
        _ => "statement block",
    }
}

/// `RAISE` alone gives the error again with the place it was raised at.
pub(super) fn again(state: &mut SessionState, ctx: &Context<'_>, vars: &Vec<(String, String, Option<String>)>) {
    let context = plpgsql_statements::context_taken(vars);
    if !context.is_empty() {
        state.raised_in = vec![context.to_string()];
        ctx.placed.store(true, Ordering::Relaxed);
    }
}
