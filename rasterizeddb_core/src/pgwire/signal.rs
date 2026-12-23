//! `pg_cancel_backend(pid)` and `pg_terminate_backend(pid [, timeout])`: how
//! an operator's tool stops another session's statement, or the session.
//!
//! The calls stand in the select list of a `SELECT`, alone or over a
//! relation's rows (`SELECT pg_terminate_backend(pid) FROM pg_stat_activity
//! WHERE …`, how every tool ends a database's sessions). What the statement
//! reads of the sessions is read first, once, and the pids computed from it:
//! ending a session takes it out of `pg_stat_activity`, and the statement
//! would then give no row for it.
//!
//! Who may signal whom is PostgreSQL's rule: a role its own sessions and
//! those of a role it is a member of, and a superuser's sessions only a
//! superuser. Roles belong to a database here, so a role of one says nothing
//! of a session of another: those are the server's administrator's alone.

use super::*;
use crate::core::cancel::{self, CancelReason};
use crate::core::rql::lock_set::{self, Tok};
use std::ops::Range;

type Failure = (String, String);

/// Where a call is written, and its arguments' text.
struct Call {
    whole: Range<usize>,
    pid: String,
    timeout: Option<String>,
    terminate: bool,
}

/// A `SELECT` with calls in its select list.
struct Select {
    calls: Vec<Call>,
    /// Its `FROM` up to where its rows are decided; empty without one.
    rows: Range<usize>,
}

fn names_a_call(stmt: &str) -> bool {
    crate::core::sql_scan::contains_ignore_ascii_case(stmt, b"_backend")
        && (crate::core::sql_scan::contains_ignore_ascii_case(stmt, b"pg_cancel_backend")
            || crate::core::sql_scan::contains_ignore_ascii_case(stmt, b"pg_terminate_backend"))
}

fn refusal(why: &str) -> Failure {
    ("0A000".to_string(), format!("pg_cancel_backend and pg_terminate_backend are not supported {why}: write the call as a select item of its own"))
}

/// `stmt`'s calls; `None` when it makes none, or is not a query.
fn read(stmt: &str) -> Option<Result<Select, Failure>> {
    if !names_a_call(stmt) {
        return None;
    }
    let (toks, spans) = lock_set::tokens_spanned(stmt);
    let is = |i: usize, kw: &str| toks.get(i).is_some_and(|t| lock_set::is_kw(t, kw));
    if !is(0, "SELECT") && !is(0, "WITH") {
        return None;
    }
    let mut calls = Vec::new();
    let mut ends = Vec::new();
    let mut i = 0;
    while i < toks.len() {
        let terminate = is(i, "pg_terminate_backend");
        if !(terminate || is(i, "pg_cancel_backend")) || !matches!(toks.get(i + 1), Some(Tok::Punct('('))) {
            i += 1;
            continue;
        }
        let past = lock_set::past_parens(&toks, i + 1);
        if past < i + 3 || !matches!(toks[past - 1], Tok::Punct(')')) {
            break;
        }
        let qualified = i >= 2 && matches!(toks[i - 1], Tok::Punct('.')) && lock_set::is_kw(&toks[i - 2], "pg_catalog");
        let first = if qualified { i - 2 } else { i };
        let args = &stmt[spans[i + 1].end..spans[past - 1].start];
        let parts = crate::core::sql_scan::split_top_level(args, b',');
        let (pid, timeout) = match parts.as_slice() {
            [pid] => (pid.to_string(), None),
            [pid, timeout] if terminate => (pid.to_string(), Some(timeout.to_string())),
            _ => {
                let name = if terminate { "pg_terminate_backend" } else { "pg_cancel_backend" };
                return Some(Err(("42883".to_string(), format!("function {name} does not take {} arguments", parts.len()))));
            }
        };
        calls.push(Call { whole: spans[first].start..spans[past - 1].end, pid, timeout, terminate });
        ends.push(first);
        i = past;
    }
    if calls.is_empty() {
        return None;
    }
    if !is(0, "SELECT") {
        return Some(Err(refusal("in a WITH query")));
    }
    // Each is evaluated once per row: outside every parenthesis but its own,
    // under no word that may leave it out, and before the FROM.
    let from = lock_set::find_at_depth(&toks, 1..toks.len(), |i| is(i, "FROM") && !is(i - 1, "DISTINCT"));
    let list_end = from.unwrap_or(toks.len());
    for &at in &ends {
        if at >= list_end {
            return Some(Err(refusal("in a FROM or WHERE")));
        }
        if lock_set::depth_at(&toks, at) != 0 && !counted(&toks, at) {
            return Some(Err(refusal("inside another expression")));
        }
    }
    if (1..list_end).any(|i| ["CASE", "COALESCE", "AND", "OR", "SELECT", "FILTER"].iter().any(|w| is(i, w))) {
        return Some(Err(refusal("where they may not be evaluated (CASE, COALESCE, AND, OR, a subquery)")));
    }
    let mut end = stmt.trim_end().trim_end_matches(';').len();
    let after = from.map_or(1, |f| f + 1);
    let clause = |words: &'static [&'static str]| {
        lock_set::find_at_depth(&toks, after..toks.len(), |i| words.iter().any(|w| is(i, w)) && !(is(i, "FROM") && is(i - 1, "DISTINCT")))
    };
    if clause(&["GROUP", "HAVING", "WINDOW", "UNION", "INTERSECT", "EXCEPT", "INTO", "FOR", "FETCH"]).is_some() {
        return Some(Err(refusal("beside another clause of its SELECT")));
    }
    // The order says nothing of which rows there are, unless some are left
    // out by it.
    if clause(&["LIMIT", "OFFSET"]).is_none()
        && let Some(order) = clause(&["ORDER"])
    {
        end = spans[order].start;
    }
    let start = match from {
        Some(f) => spans[f].start,
        None => clause(&["WHERE", "LIMIT", "OFFSET"]).map_or(end, |i| spans[i].start.min(end)),
    };
    Some(Ok(Select { calls, rows: start..end }))
}

/// Whether the call at `toks[at]` is all that a `count(…)` counts, a
/// `bool_and` or a `bool_or` reads: evaluated once per row, as alone.
fn counted(toks: &[Tok<'_>], at: usize) -> bool {
    at >= 2
        && lock_set::depth_at(toks, at) == 1
        && matches!(toks[at - 1], Tok::Punct('('))
        && ["count", "bool_and", "bool_or", "every"].iter().any(|f| lock_set::is_kw(&toks[at - 2], f))
}

/// Whether the call is a whole select item without a name of its own, which
/// then has the function's.
fn unnamed_item(stmt: &str, call: &Call) -> bool {
    called_values::unnamed_item(stmt, call.whole.start, call.whole.end)
}

/// `stmt` with each of its calls replaced by what `with` gives, under the
/// call's name where it is a whole select item.
fn replaced(stmt: &str, calls: &[Call], with: impl Fn(&Call) -> String) -> String {
    let mut out = String::with_capacity(stmt.len() + 64);
    let mut copied = 0;
    for call in calls {
        out.push_str(&stmt[copied..call.whole.start]);
        out.push_str(&with(call));
        if unnamed_item(stmt, call) {
            out.push_str(if call.terminate { " AS pg_terminate_backend" } else { " AS pg_cancel_backend" });
        }
        copied = call.whole.end;
    }
    out.push_str(&stmt[copied..]);
    out
}

/// The statement to describe for one with these calls: each a boolean,
/// nothing signalled.
pub(super) fn described(stmt: &str) -> Option<String> {
    let select = read(stmt)?.ok()?;
    Some(replaced(stmt, &select.calls, |_| "NULL::boolean".to_string()))
}

/// Runs `stmt`'s calls, one per row; the statement with their answers in
/// it, or `None` when it makes none.
pub(super) async fn run(database: &Arc<Database>, state: &mut SessionState, stmt: &str) -> io::Result<Option<Result<String, Failure>>> {
    if !names_a_call(stmt) || state.transaction.as_ref().is_some_and(|t| t.failed) {
        return Ok(None);
    }
    let plain = crate::core::rql::lexer_s1::strip_sql_comments(stmt);
    match read(&plain) {
        None => return Ok(None),
        Some(Err(e)) => return Ok(Some(Err(e))),
        Some(Ok(_)) => {}
    }
    // The sessions as they are before any is signalled.
    let acl = crate::core::rql::privileges::load_shared(database, state.current_tx()).await.unwrap_or_default();
    let frozen = match session_rewrite(state, &plain, Some(acl.as_slice()), database) {
        Ok(text) => text.unwrap_or(plain),
        Err((code, message)) => return Ok(Some(Err((code.to_string(), message)))),
    };
    let select = match read(&frozen) {
        Some(Ok(select)) => select,
        Some(Err(e)) => return Ok(Some(Err(e))),
        None => return Ok(None),
    };
    let mut asked: Vec<String> = Vec::new();
    for call in &select.calls {
        asked.push(format!("({})::bigint", call.pid));
        asked.push(call.timeout.as_ref().map_or_else(|| "0::bigint".to_string(), |t| format!("({t})::bigint")));
    }
    let probe = format!("SELECT {} {}", asked.join(", "), &frozen[select.rows.clone()]);
    let rows = match trigger_exec::query_as_session(database, state, &probe).await? {
        Ok(rows) => rows.rows,
        Err(e) => return Ok(Some(Err((sqlstate_for(&e).to_string(), e)))),
    };
    let mut answers: Vec<std::collections::BTreeMap<i64, bool>> = select.calls.iter().map(|_| Default::default()).collect();
    for row in rows {
        for (n, call) in select.calls.iter().enumerate() {
            let cell = |i: usize| row.get(i).and_then(|c| c.as_deref()).and_then(|v| v.parse::<i64>().ok());
            // A strict function: a NULL argument signals nothing.
            let (Some(pid), Some(timeout)) = (cell(2 * n), cell(2 * n + 1)) else { continue };
            if timeout < 0 {
                return Ok(Some(Err(("22023".to_string(), "\"timeout\" must not be negative".to_string()))));
            }
            if answers[n].contains_key(&pid) {
                continue;
            }
            match signal(database, state, &acl, pid, call.terminate, timeout as u64).await {
                Ok(sent) => answers[n].insert(pid, sent),
                Err(e) => return Ok(Some(Err(e))),
            };
        }
    }
    let over_rows = crate::core::sql_scan::starts_with_keyword(&frozen[select.rows.clone()], "FROM");
    // Which call each is, by where it starts.
    let answer = |call: &Call| -> String {
        let n = select.calls.iter().position(|c| c.whole.start == call.whole.start).unwrap_or(0);
        if !over_rows {
            return match answers[n].values().next() {
                Some(true) => "TRUE".to_string(),
                Some(false) => "FALSE".to_string(),
                None => "NULL::boolean".to_string(),
            };
        }
        let arms: String = answers[n].iter().map(|(pid, sent)| format!(" WHEN {pid} THEN {}", if *sent { "TRUE" } else { "FALSE" })).collect();
        match arms.is_empty() {
            true => "NULL::boolean".to_string(),
            false => format!("(CASE {}{arms} END)", call.pid),
        }
    };
    Ok(Some(Ok(replaced(&frozen, &select.calls, answer))))
}

/// Signals the session `pid`: whether there was one to signal.
async fn signal(
    database: &Arc<Database>,
    state: &SessionState,
    acl: &[crate::core::rql::privileges::AclRow],
    pid: i64,
    terminate: bool,
    timeout: u64,
) -> Result<bool, Failure> {
    let target = i32::try_from(pid).ok().and_then(cancel::session_by_pid).filter(|s| !s.is_terminated());
    let Some(target) = target else {
        crate::core::notice::push("WARNING", "01000", format!("PID {pid} is not a PostgreSQL server process"));
        return Ok(false);
    };
    let (user, of) = {
        let a = target.activity.lock().unwrap_or_else(|e| e.into_inner());
        (a.user.clone(), a.database.clone())
    };
    let me = &state.principal;
    let allowed = if of != database.name {
        crate::core::policy_hooks::tenancy().is_process_admin(&crate::core::policy_hooks::SessionContext {
            role: &me.name,
            database: &database.name,
            protocol: "pgwire",
            superuser: me.may_administer(),
        })
    } else if me.may_administer() {
        true
    } else {
        // A role the catalogue does not have (a database without roles, a
        // peer login) administers: only an administrator ends its session.
        let superuser = crate::auth::lookup_role(database, &user).await.is_none_or(|r| r.is_superuser);
        !superuser && {
            let mine = crate::core::rql::privileges::roles_of(acl, &me.name);
            user == me.name || mine.iter().any(|r| *r == user || r == "pg_signal_backend")
        }
    };
    if !allowed {
        // Another customer's session is not there for this one: a refusal
        // would tell its pid.
        if of != database.name && crate::core::policy_hooks::installed() {
            crate::core::notice::push("WARNING", "01000", format!("PID {pid} is not a PostgreSQL server process"));
            return Ok(false);
        }
        let what = if terminate { "terminate process" } else { "cancel query" };
        return Err(("42501".to_string(), format!("permission denied to {what}")));
    }
    if !terminate {
        target.flag_current(CancelReason::UserRequest);
        return Ok(true);
    }
    log::info!("session {pid} ({user}@{of}) ended by {}@{}", me.name, database.name);
    target.terminate();
    // A native connection has nothing left once it is ended; another is
    // waited for as long as the caller asked.
    let native = target.activity.lock().unwrap_or_else(|e| e.into_inner()).protocol == "native";
    let own = target.pid() == state.backend_pid;
    if timeout > 0 && !native && !own {
        let until = std::time::Instant::now() + Duration::from_millis(timeout);
        while cancel::session_by_pid(target.pid()).is_some_and(|s| StdArc::ptr_eq(&s, &target)) {
            if std::time::Instant::now() >= until {
                crate::core::notice::push("WARNING", "01000", format!("backend with PID {pid} did not terminate within {timeout} milliseconds"));
                return Ok(false);
            }
            if let Err(e) = cancel::sleep(Duration::from_millis(5)).await {
                return Err(("57014".to_string(), e.as_str().to_string()));
            }
        }
    }
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Catches a call that is not found, or that would describe as nothing.
    #[test]
    fn calls_are_read_and_described_in_place() {
        for (sql, want) in [
            ("SELECT pg_cancel_backend(7)", "SELECT NULL::boolean AS pg_cancel_backend"),
            ("select pg_catalog.pg_terminate_backend(7, 100) as x", "select NULL::boolean as x"),
            (
                "SELECT pg_terminate_backend(pid), pid FROM pg_stat_activity WHERE pid <> 1 ORDER BY 2",
                "SELECT NULL::boolean AS pg_terminate_backend, pid FROM pg_stat_activity WHERE pid <> 1 ORDER BY 2",
            ),
            ("SELECT pg_cancel_backend(7) WHERE true", "SELECT NULL::boolean AS pg_cancel_backend WHERE true"),
            ("SELECT count(pg_terminate_backend(pid)) FROM a", "SELECT count(NULL::boolean) FROM a"),
        ] {
            assert_eq!(described(sql).as_deref(), Some(want), "{sql}");
        }
        let sql = "SELECT pg_terminate_backend(pid) FROM a WHERE b ORDER BY c;";
        let Some(Ok(select)) = read(sql) else { panic!("{sql}") };
        assert_eq!(sql[select.rows.clone()].trim(), "FROM a WHERE b");
        let sql = "SELECT pg_terminate_backend(7) WHERE 1 = 1";
        let Some(Ok(select)) = read(sql) else { panic!("{sql}") };
        assert_eq!(&sql[select.rows.clone()], "WHERE 1 = 1");
        for sql in ["SELECT 'pg_cancel_backend(7)'", "SELECT pg_cancel_backend", "DELETE FROM a WHERE b = 'pg_cancel_backend(1)'"] {
            assert!(read(sql).is_none(), "{sql}");
        }
    }

    /// Catches a call signalled though PostgreSQL might not have evaluated
    /// it.
    #[test]
    fn a_call_that_may_not_be_evaluated_is_refused() {
        for sql in [
            "SELECT CASE WHEN true THEN pg_cancel_backend(7) END",
            "SELECT 1 FROM a WHERE pg_cancel_backend(pid)",
            "SELECT false AND pg_cancel_backend(7)",
            "SELECT (SELECT pg_cancel_backend(7))",
            "SELECT pg_cancel_backend(7) UNION SELECT true",
            "SELECT pg_cancel_backend(1, 2)",
            "SELECT pg_cancel_backend()",
            "WITH a AS (SELECT 1) SELECT pg_cancel_backend(7) FROM a",
        ] {
            assert!(matches!(read(sql), Some(Err(_))), "{sql}");
        }
    }
}
