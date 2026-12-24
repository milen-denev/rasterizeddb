//! A PL/pgSQL function that gives rows, called in a `FROM` list with arguments
//! that read the items before it: `SELECT … FROM t, f(t.x)`.
//!
//! The session runs a body, and the engine the statement around it. So the
//! different arguments there are are read first, by a query over the items
//! before the call; the function is run for each, and the statement reads the
//! rows of its own (`rql::kept_rows`). The body may only read: PostgreSQL runs
//! it once for each row, and a write would be made another number of times.

use super::*;
use crate::core::rql::functions::{self, CallByRow, RowsOf};
use crate::core::rql::kept_rows::{self, Kept};
use std::collections::HashMap;

type Answers = HashMap<String, Option<String>>;

/// The most different arguments one call is run for, and the most their rows
/// may take.
const MOST_RUNS: usize = 100_000;
const MOST_BYTES: usize = 256 << 20;

/// `stmt` with such calls run and their rows in their places, which are kept
/// until the second part of the answer is dropped; `None` when it has none.
pub(in crate::pgwire) async fn run_by_row(
    database: &Arc<Database>,
    state: &mut SessionState,
    stmt: &str,
) -> io::Result<Result<Option<(String, Vec<Kept>)>, Failure>> {
    let head = crate::core::sql_scan::after_leading_comments(stmt).trim_start_matches(|c: char| c.is_whitespace() || c == '(');
    // (A `CREATE TABLE … AS`: any other declaration is not asked here.)
    let makes_table = || crate::core::rql::ctas::parse(head).is_some();
    if !["SELECT", "WITH", "INSERT"].iter().any(|w| crate::core::sql_scan::starts_with_keyword(head, w)) && !makes_table() {
        return Ok(Ok(None));
    }
    let role = (!state.principal.may_administer() && state.role_rights()).then(|| state.principal.name.clone());
    let mut text: Option<String> = None;
    let mut kept: Vec<Kept> = Vec::new();
    let mut named = false;
    for _ in 0..=functions::MOST_CALLS_BY_ROW {
        let current = text.as_deref().unwrap_or(stmt);
        let call = match functions::call_by_row(database, current, state.current_tx(), role.as_deref()).await {
            Ok(Some(call)) => call,
            Ok(None) => break,
            Err((code, message)) => return Ok(Err((code.to_string(), message))),
        };
        // A column named bare beside the call, or in a query around it, by
        // its relation: what the call is run for is read by a query over
        // them all.
        if !std::mem::replace(&mut named, true)
            && let Some(rows) = call.rows()
        {
            let columns: Vec<String> = rows.columns.iter().map(|(name, _)| name.to_ascii_lowercase()).collect();
            if let Some(qualified) = crate::core::rql::outer_columns::qualify_conditions_in(database, current, &columns) {
                text = Some(qualified);
                continue;
            }
        }
        let rows = match Box::pin(answers_of(database, state, current, &call)).await? {
            Ok(answers) => Kept::new(answers),
            Err(e) => return Ok(Err(e)),
        };
        let next = match call.put_in(current, &rows.key) {
            Ok(next) => next,
            Err((code, message)) => return Ok(Err((code.to_string(), message))),
        };
        kept.push(rows);
        text = Some(next);
    }
    Ok(Ok(text.filter(|_| !kept.is_empty()).map(|text| (text, kept))))
}

fn refused(call: &CallByRow, why: &str) -> Failure {
    let name = &call.call.routine.name;
    ("0A000".to_string(), format!("PL/pgSQL function {name}: a call whose arguments read a column is not supported here: {why}"))
}

/// The rows of `call`, one of `sql`'s, by its arguments.
async fn answers_of(database: &Arc<Database>, state: &mut SessionState, sql: &str, call: &CallByRow) -> io::Result<Result<Answers, Failure>> {
    let Some(rows) = call.rows() else { return Ok(Ok(Answers::new())) };
    if functions::unsteady(database, &call.call.routine.body, state.current_tx()).await {
        return Ok(Err(refused(call, "its body gives another answer each time it is run")));
    }
    // Text by its bytes, as the rows are found again: of a case-insensitive
    // column's `x` and `X` only one was run for. (`rql::lateral::distinct_key`)
    const NO_TEXT: [&str; 14] = [
        "int", "bigint", "smallint", "numeric", "decimal", "real", "double", "float", "bool", "date", "time", "uuid", "json", "bytea",
    ];
    let arguments: Vec<String> = call
        .arguments()
        .into_iter()
        .zip(&call.call.routine.arg_types)
        .map(|(argument, arg_type)| {
            let arg_type = arg_type.trim().to_ascii_lowercase();
            match NO_TEXT.iter().any(|t| arg_type.starts_with(t)) {
                true => argument,
                false => format!("(CASE WHEN TRUE THEN {argument} END)"),
            }
        })
        .collect();
    // (`ordinality` is one where the rows are numbered.)
    let columns: Vec<String> =
        rows.columns.iter().map(|(name, _)| name.clone()).chain(["ordinality".to_string()]).collect();
    let Some((query, outermost)) =
        crate::core::rql::select_sets::arguments_query(sql, &call.call.span, &arguments, &columns, MOST_RUNS + 1)
    else {
        return Ok(Err(refused(call, "what it is beside cannot be read by itself")));
    };
    if functions::unsteady(database, &query, state.current_tx()).await {
        return Ok(Err(refused(call, "what it is beside gives another answer each time it is read")));
    }
    let own_block = state.transaction.is_none();
    if own_block && let Err(e) = Box::pin(crate::pgwire::view_statements::open_own_block(database, state)).await? {
        return Ok(Err(failure(e)));
    }
    // As the statement that calls it fixes its block's level.
    let was = state.transaction.as_mut().map(|t| {
        t.queried = true;
        std::mem::replace(&mut t.read_only, true)
    });
    let ran = Box::pin(run_each(database, state, call, rows, &query, outermost)).await;
    if let (Some(t), Some(was)) = (state.transaction.as_mut(), was) {
        t.read_only = was;
    }
    if own_block {
        let done = matches!(ran, Ok(Ok(_)));
        let ended = Box::pin(crate::pgwire::end_own_block(database, state, done)).await;
        if done && let Err((code, message)) = ended {
            return Ok(Err((code.to_string(), message)));
        }
    }
    Ok(match ran? {
        Err((code, _)) if code == "25006" && was != Some(true) => Err(refused(call, "its body writes")),
        ran => ran,
    })
}

async fn run_each(
    database: &Arc<Database>,
    state: &mut SessionState,
    call: &CallByRow,
    rows: &RowsOf,
    query: &str,
    outermost: bool,
) -> io::Result<Result<Answers, Failure>> {
    let found = match Box::pin(query_resolved_as_caller(database, state, query, &[])).await? {
        Ok(found) => found,
        Err(message) => {
            let e = failure(message);
            // In a query of the statement's own, it may read what is around it.
            let around = !outermost && matches!(e.0.as_str(), "42703" | "42P01" | "42702" | "42712" | "0A000");
            return Ok(Err(if around { refused(call, "what it is beside cannot be read by itself") } else { e }));
        }
    };
    if found.rows.len() > MOST_RUNS {
        let message = format!("function {} would be run for more than {MOST_RUNS} different arguments", call.call.routine.name);
        return Ok(Err(("54000".to_string(), message)));
    }
    let mut answers = Answers::with_capacity(found.rows.len());
    let mut bytes = 0usize;
    for row in &found.rows {
        if let Err(e) = crate::core::cancel::step().await {
            return Ok(Err(stopped(e)));
        }
        let arguments: Vec<String> = row.iter().map(|value| literal(value, None)).collect();
        let answer = match Box::pin(run_function(database, state, &call.call.routine, &arguments, Some(rows))).await? {
            Ok(answer) => answer,
            Err(e) => return Ok(Err(e)),
        };
        let key = kept_rows::arguments(row.iter().map(Option::as_deref));
        bytes += key.len() + answer.as_ref().map_or(0, String::len);
        if bytes > MOST_BYTES {
            return Ok(Err(("54000".to_string(), "the rows a PL/pgSQL function returns take too much memory".to_string())));
        }
        answers.insert(key, answer);
    }
    Ok(Ok(answers))
}
