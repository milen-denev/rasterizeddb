//! `set_config(name, value, is_local)` in a `SELECT` that reads no
//! relation: beside other items, under an alias, and with any expression or
//! bound parameter as an argument (`SELECT set_config('app.org', $1,
//! true)`, which is how a pool gives a transaction the value a row-level
//! security policy reads: `SET LOCAL` takes no parameter).
//!
//! Each call is run in the order written, as the `SET` it is, and the
//! statement goes on with the value it answered in its place. The arguments
//! are computed by the session's own statement path, with its rights.

use super::*;
use crate::core::rql::lock_set::{self, Tok};

type Failure = (String, String);

/// The calls of `stmt`, in the order written: each one's whole text, and
/// its arguments' within the parentheses.
fn calls(stmt: &str) -> Vec<(std::ops::Range<usize>, std::ops::Range<usize>)> {
    if !crate::core::sql_scan::contains_ignore_ascii_case(stmt, b"set_config") {
        return Vec::new();
    }
    let (toks, spans) = lock_set::tokens_spanned(stmt);
    let mut out = Vec::new();
    let mut i = 0;
    while i < toks.len() {
        let named = lock_set::is_kw(&toks[i], "set_config") && matches!(toks.get(i + 1), Some(Tok::Punct('(')));
        if !named {
            i += 1;
            continue;
        }
        let past = lock_set::past_parens(&toks, i + 1);
        if past < i + 3 || !matches!(toks[past - 1], Tok::Punct(')')) {
            break;
        }
        let qualified = i >= 2 && matches!(toks[i - 1], Tok::Punct('.')) && lock_set::is_kw(&toks[i - 2], "pg_catalog");
        let start = spans[if qualified { i - 2 } else { i }].start;
        out.push((start..spans[past - 1].end, spans[i + 1].end..spans[past - 1].start));
        i = past;
    }
    out
}

/// Whether `stmt` is a `SELECT` whose calls are answered here: one that
/// reads no relation, so each call is run once.
fn answers(stmt: &str) -> bool {
    stmt.trim_start().get(..6).is_some_and(|w| w.eq_ignore_ascii_case("SELECT"))
        && lock_set::relation_references(stmt).is_empty()
}

/// `stmt` with the call at `span` replaced by `value`; a call that is a
/// whole select item keeps the name it gives its column.
fn put(stmt: &str, span: &std::ops::Range<usize>, value: &str) -> String {
    let before = stmt[..span.start].trim_end();
    let after = stmt[span.end..].trim_start();
    let whole = (before.ends_with(',') || before.eq_ignore_ascii_case("SELECT"))
        && (after.is_empty() || after.starts_with([',', ';']));
    let name = if whole { " AS set_config" } else { "" };
    format!("{}{value}{name}{}", &stmt[..span.start], &stmt[span.end..])
}

/// The statement to describe for one with these calls: each as the text it
/// answers, nothing run.
pub(super) fn described(stmt: &str) -> Option<String> {
    let found = calls(stmt);
    if found.is_empty() || !answers(stmt) {
        return None;
    }
    Some(found.iter().rev().fold(stmt.to_string(), |text, (span, _)| put(&text, span, "NULL::text")))
}

/// Runs the calls of `stmt`; the statement with their values in it, or
/// `None` when it has none this answers.
pub(super) async fn run(database: &Arc<Database>, state: &mut SessionState, stmt: &str) -> io::Result<Result<Option<String>, Failure>> {
    let found = calls(stmt);
    if found.is_empty() || !answers(stmt) {
        return Ok(Ok(None));
    }
    let mut values = Vec::with_capacity(found.len());
    for (_, args) in &found {
        let list = crate::core::sql_scan::split_top_level(&stmt[args.clone()], b',');
        let [name, value, local] = list.as_slice() else {
            return Ok(Err(("42883".into(), "function set_config takes a name, a value and is_local".into())));
        };
        let asked = format!("SELECT ({name})::text, ({value})::text, ({local})::boolean");
        let row = match trigger_exec::query_as_session(database, state, &asked).await? {
            Ok(rows) => rows.rows.into_iter().next().unwrap_or_default(),
            Err(e) => return Ok(Err((sqlstate_for(&e).to_string(), e))),
        };
        let mut cells = row.into_iter();
        let (Some(name), value, local) = (cells.next().flatten(), cells.next().flatten(), cells.next().flatten()) else {
            return Ok(Err(("22004".into(), "SET requires parameter name".into())));
        };
        let key = name.to_ascii_lowercase();
        if !is_plain_setting_name(&key) {
            return Ok(Err(("42602".into(), format!("invalid configuration parameter name \"{name}\""))));
        }
        let local = local.is_some_and(|v| v.starts_with(['t', 'T']));
        // A NULL value is the parameter's default; a custom one's is empty.
        let written = match &value {
            None if !key.contains('.') => "DEFAULT".to_string(),
            value => format!("'{}'", value.as_deref().unwrap_or("").replace('\'', "''")),
        };
        let set = format!("SET {}{name} = {written}", if local { "LOCAL " } else { "" });
        let mut replies: Vec<u8> = Vec::new();
        let handled = internal_run(Box::pin(handle_builtin_query(state, &mut replies, &set, true))).await?;
        if let Some(failure) = view_statements::error_in(&replies) {
            return Ok(Err(failure));
        }
        if !handled {
            return Ok(Err(("0A000".into(), format!("set_config of \"{name}\" is not supported"))));
        }
        // A local one outside a block lasts only this statement, but is
        // still what it answers.
        let now = match (local && state.transaction.is_none(), value) {
            (true, Some(value)) => value,
            (_, value) => show_parameter(state, &key).or(value).unwrap_or_default(),
        };
        values.push(format!("'{}'::text", now.replace('\'', "''")));
    }
    let text = found.iter().zip(&values).rev().fold(stmt.to_string(), |text, ((span, _), value)| put(&text, span, value));
    Ok(Ok(Some(text)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn calls_are_found_and_described_in_place() {
        assert_eq!(described("SELECT set_config('a.b', $1, true)").as_deref(), Some("SELECT NULL::text AS set_config"));
        assert_eq!(
            described("select pg_catalog.set_config('a.b', f(1, 2), true) as x, 1, set_config('c', 'é', false);").as_deref(),
            Some("select NULL::text as x, 1, NULL::text AS set_config;")
        );
        // Not a call, and one a relation's rows would each run.
        assert!(described("SELECT 'set_config(1,2,3)'").is_none());
        assert!(described("SELECT set_config('a.b', name, true) FROM t").is_none());
    }
}
