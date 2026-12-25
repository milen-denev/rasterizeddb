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

/// Keeps where the body of `ctx` is, for a function that `stmts[at]` calls to
/// tell with its own (`GET DIAGNOSTICS … = PG_CONTEXT`).
pub(super) fn enter(state: &mut SessionState, ctx: &Context<'_>, stmts: &[PlStmt], at: usize, vars: &[(String, String, Option<String>)]) {
    if !crate::core::rql::plpgsql_statements::ASKS_CONTEXT.load(Ordering::Relaxed) {
        return;
    }
    let raised = std::mem::take(&mut state.raised_in);
    let placed = ctx.placed.swap(false, Ordering::Relaxed);
    of_statement(state, ctx, stmts, at, "00000", vars);
    ctx.placed.store(placed, Ordering::Relaxed);
    let here = std::mem::replace(&mut state.raised_in, raised);
    // One for each body: a branch's statement stands for the `IF` it is in.
    let body = std::ptr::from_ref(ctx) as usize;
    match state.called_in.last_mut().filter(|(of, _)| *of == body) {
        Some((_, lines)) => *lines = here,
        None => state.called_in.push((body, here)),
    }
}

/// `PG_CONTEXT`: where each body under way is, the innermost first.
pub(super) fn now(state: &SessionState) -> String {
    state.called_in.iter().rev().flat_map(|(_, lines)| lines.iter().map(String::as_str)).collect::<Vec<_>>().join("\n")
}

/// Whether the body is that of an SQL function (`rql::run_form`), whose
/// CONTEXT tells the number of its statement.
pub(super) fn is_sql(ctx: &Context<'_>) -> bool {
    ctx.routine.is_some_and(|routine| routine.around.1 == crate::core::rql::run_form::OF_SQL)
}

/// Adds the declaration of a block that failed: its first value, and the
/// line it is on.
pub(super) fn of_declaration(
    state: &mut SessionState,
    ctx: &Context<'_>,
    declared: &(String, String, Option<String>),
    code: &str,
    vars: &[(String, String, Option<String>)],
) {
    if ctx.placed.load(Ordering::Relaxed) {
        return;
    }
    let (name, _, first) = declared;
    if let Some(first) = first {
        of_expression(state, ctx, code, first, None, vars);
    }
    let line = ctx.routine.and_then(|routine| crate::core::rql::triggers::line_of_declaration(&routine.source(), name));
    of_body(state, ctx, &line.map(|line| format!(" line {line}{DECLARING}")).unwrap_or_else(|| DECLARING.to_string()));
}

/// Whether PostgreSQL finds an error of `text` before the expression is
/// worked out as one alone: it holds a query, or no variable and no function
/// that is run. Only then has the error a line that tells the expression.
fn is_planned(ctx: &Context<'_>, text: &str, vars: &[(String, String, Option<String>)]) -> bool {
    let (toks, _) = crate::core::rql::lock_set::tokens_spanned(text);
    if toks.iter().any(|t| crate::core::rql::lock_set::is_kw(t, "SELECT")) || divides_constants_by_zero(text) {
        return true;
    }
    let is_variable = |word: &str| {
        ["new", "old"].iter().any(|row| word.eq_ignore_ascii_case(row)) || vars.iter().any(|(name, _, _)| name.eq_ignore_ascii_case(word))
    };
    let reads = toks.iter().any(|t| matches!(t, crate::core::rql::lock_set::Tok::Word { text, .. } if is_variable(text)));
    !reads && !text.contains('$') && crate::core::rql::functions::called_routines(ctx.database, text).is_empty()
}

/// Whether a part of `text` that is of numbers alone divides by zero: `1/0`
/// in `x + 1/0`, which the planner works out first, and not in `x * 1/0`.
fn divides_constants_by_zero(text: &str) -> bool {
    use crate::core::rql::lock_set::Tok;
    let (toks, spans) = crate::core::rql::lock_set::tokens_spanned(text);
    let number = |i: usize| {
        let word = spans.get(i).and_then(|span| text.get(span.clone()))?;
        (toks.get(i) == Some(&Tok::Other) && word.starts_with(|c: char| c.is_ascii_digit() || c == '.')).then(|| word.trim().parse::<f64>().ok())?
    };
    let divides = |i: usize| matches!(toks[i], Tok::Punct('/' | '%'));
    (1..toks.len()).filter(|i| divides(*i) && number(i + 1) == Some(0.0)).any(|sign| {
        let mut at = sign - 1;
        loop {
            if number(at).is_none() {
                return false;
            }
            match at.checked_sub(1).map(|before| &toks[before]) {
                Some(Tok::Punct('*' | '/' | '%')) if at >= 2 => at -= 2,
                Some(Tok::Punct('*' | '/' | '%' | '^' | '.' | ':' | '$' | '@' | '~')) => return false,
                _ => return true,
            }
        }
    })
}

/// Adds the expression `text`, or the assignment `whole`, that failed with
/// `code` where [`is_planned`] says so. One that could not be read, a constant
/// its type does not take among them, has no such line.
fn of_expression(
    state: &mut SessionState,
    ctx: &Context<'_>,
    code: &str,
    text: &str,
    whole: Option<String>,
    vars: &[(String, String, Option<String>)],
) {
    if code.starts_with("42") || matches!(code, "0A000" | "20000" | "22004" | "22P02" | "22007" | "22008" | "57014") || !is_planned(ctx, text, vars) {
        return;
    }
    state.raised_in.push(match whole {
        Some(whole) => format!("PL/pgSQL assignment \"{whole}\""),
        None => format!("PL/pgSQL expression \"{}\"", text.trim()),
    });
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
    if is_sql(ctx) {
        // (A `NULL` is before them.)
        let nth = stmts[..=at].iter().filter(|s| !matches!(s, PlStmt::Line(..) | PlStmt::Null)).count();
        // (What an `EXECUTE` computed is run apart, and is its statement's.)
        if !matches!(stmt, PlStmt::Computed(_)) && !ctx.placed.swap(true, Ordering::Relaxed) {
            state.raised_in.push(format!("SQL function \"{}\" statement {nth}", ctx.routine.map_or("", |r| r.name.as_str())));
        }
        return;
    }
    let first_of = |texts: &[&String]| texts.iter().find(|text| is_planned(ctx, text, vars)).map(|text| text.to_string());
    let expression = match stmt {
        PlStmt::Assign { expr, .. } => Some(expr.clone()),
        PlStmt::Return(Some(expr)) | PlStmt::ReturnNext(Some(expr)) => Some(expr.clone()),
        PlStmt::While { cond: Some(cond), .. } => Some(cond.clone()),
        PlStmt::Leave { when: Some(when), .. } => Some(when.clone()),
        PlStmt::Case { operand, .. } => Some(operand.clone()),
        PlStmt::If { branches, .. } => first_of(&branches.iter().map(|(cond, _)| cond).collect::<Vec<_>>()),
        PlStmt::ForRange { from, to, step, .. } => first_of(&[from, to].into_iter().chain(step).collect::<Vec<_>>()),
        // (The error it raises is its own.)
        PlStmt::Raise { args, .. } if code == "22012" => first_of(&args.iter().collect::<Vec<_>>()),
        _ => None,
    };
    if let Some(expression) = expression {
        let whole = match stmt {
            PlStmt::Assign { target, expr } => Some(format!("{target} := {expr}")),
            _ => None,
        };
        of_expression(state, ctx, code, &expression, whole, vars);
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
