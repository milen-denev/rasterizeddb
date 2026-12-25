//! `pg_cancel_backend(pid)` and `pg_terminate_backend(pid [, timeout])`: how
//! an operator's tool stops another session's statement, or the session.
//!
//! A call stands in a select list or among the conditions of a `WHERE`, alone
//! or over a relation's rows (`SELECT pg_terminate_backend(pid) FROM
//! pg_stat_activity WHERE …`, how every tool ends a database's sessions), or
//! as the one thing a `FROM` reads. What the statement reads of the sessions
//! is read first, once, and the pids computed from it: ending a session takes
//! it out of `pg_stat_activity`, and the statement would then give no row for
//! it. That is for a call where it is known which rows it is evaluated for.
//! Anywhere else the engine evaluates it as it runs the statement
//! (`signal_rows`), or the statement is refused, and nobody is signalled.
//!
//! Who may signal whom is PostgreSQL's rule: a role its own sessions and
//! those of a role it is a member of, and a superuser's sessions only a
//! superuser. Roles belong to a database here, so a role of one says nothing
//! of a session of another: those are the server's administrator's alone.

use super::*;
use crate::core::cancel::{self, CancelReason};
use crate::core::rql::lock_set::{self, Tok};
use crate::core::rql::session_calls::Held;
use std::ops::Range;

pub(super) type Failure = (String, String);

/// What a call is in its `SELECT`.
#[derive(Clone, PartialEq)]
pub(super) enum Place {
    /// A select item, or part of one.
    Item,
    /// A condition of its `WHERE`, or part of one.
    Condition,
    /// All its `FROM` reads, with the name of its column; whether it has an
    /// alias.
    Table(String, bool),
}

/// Where a call is written, and its arguments' text.
pub(super) struct Call {
    whole: Range<usize>,
    pid: String,
    timeout: Option<String>,
    terminate: bool,
    place: Place,
}

impl Call {
    pub(super) fn name(&self) -> &'static str {
        if self.terminate { "pg_terminate_backend" } else { "pg_cancel_backend" }
    }
}

/// A `SELECT` with calls.
struct Select {
    calls: Vec<Call>,
    /// The `WITH` its relations may be named by, a space after it, or "".
    with: String,
    /// Its `FROM` and what decides its rows, without the conditions that make
    /// a call; empty for one row.
    rows: String,
    over_rows: bool,
}

fn names_a_call(stmt: &str) -> bool {
    crate::core::sql_scan::contains_ignore_ascii_case(stmt, b"_backend")
        && (crate::core::sql_scan::contains_ignore_ascii_case(stmt, b"pg_cancel_backend")
            || crate::core::sql_scan::contains_ignore_ascii_case(stmt, b"pg_terminate_backend"))
}

pub(super) fn refusal(why: &str) -> Failure {
    ("0A000".to_string(), format!("pg_cancel_backend and pg_terminate_backend are not supported {why}: write the call as a select item of its own"))
}

/// Words after which a part of an expression may not be evaluated.
pub(super) const MAYBE: &[&str] = &["CASE", "COALESCE", "AND", "OR", "SELECT", "FILTER"];

/// The aggregates that read every row, whatever a value is.
pub(super) const AGGREGATES: &[&str] = &[
    "count", "bool_and", "bool_or", "every", "array_agg", "string_agg", "json_agg", "jsonb_agg", "sum", "avg", "min", "max",
];

/// `stmt`'s calls, by the `SELECT` each is in; `None` when it makes none, or
/// is not a query.
fn read(stmt: &str) -> Option<Result<Vec<Select>, Failure>> {
    let (toks, spans, calls) = match calls_of(stmt)? {
        Ok(found) => found,
        Err(e) => return Some(Err(e)),
    };
    Some(selects(stmt, &toks, &spans, calls))
}

/// `stmt`'s tokens, and the calls it makes.
type Calls<'a> = (Vec<Tok<'a>>, Vec<Range<usize>>, Vec<(Range<usize>, Call)>);

/// [`Calls`] of `stmt`; `None` when it makes none, or is not a query.
fn calls_of(stmt: &str) -> Option<Result<Calls<'_>, Failure>> {
    if !names_a_call(stmt) {
        return None;
    }
    let (toks, spans) = lock_set::tokens_spanned(stmt);
    let is = |i: usize, kw: &str| toks.get(i).is_some_and(|t| lock_set::is_kw(t, kw));
    if !is(0, "SELECT") && !is(0, "WITH") {
        return None;
    }
    let mut calls: Vec<(Range<usize>, Call)> = Vec::new();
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
        let whole = spans[first].start..spans[past - 1].end;
        calls.push((first..past, Call { whole, pid, timeout, terminate, place: Place::Item }));
        i = past;
    }
    if calls.is_empty() {
        return None;
    }
    Some(Ok((toks, spans, calls)))
}

/// The most calls of a statement the engine evaluates as it runs.
const MOST_EVALUATED: usize = 64;

/// `stmt`, which [`read`] refuses, for the engine to evaluate its calls as
/// it runs, each written as `with` gives it (`signal_rows::rewritten`).
fn evaluated(stmt: &str, partitioned: bool, with: &dyn Fn(usize, &Call) -> String) -> Result<String, Failure> {
    let (toks, spans, calls) = match calls_of(stmt) {
        Some(Ok(found)) => found,
        Some(Err(e)) => return Err(e),
        None => return Err(refusal("here")),
    };
    // It is not waited for inside the statement, whose thread the session to
    // end may need.
    if calls.iter().any(|(_, call)| call.timeout.as_ref().is_some_and(|t| t.trim() != "0")) {
        return Err(refusal("with a timeout where the statement decides whether they are evaluated"));
    }
    // The statement is read once more for each.
    if calls.len() > MOST_EVALUATED {
        return Err(refusal("so many times where the statement decides whether they are evaluated"));
    }
    signal_rows::rewritten(stmt, &toks, &spans, &calls, partitioned, &|n| with(n, &calls[n].1))
}

/// The `SELECT`s `calls` are in, each call with its place in one.
fn selects(stmt: &str, toks: &[Tok<'_>], spans: &[Range<usize>], calls: Vec<(Range<usize>, Call)>) -> Result<Vec<Select>, Failure> {
    let is = |i: usize, kw: &str| toks.get(i).is_some_and(|t| lock_set::is_kw(t, kw));
    let mut end = toks.len();
    while end > 0 && matches!(toks[end - 1], Tok::Punct(';')) {
        end -= 1;
    }
    let main = if is(0, "SELECT") { 0 } else { lock_set::find_at_depth(toks, 1..end, |i| is(i, "SELECT")).unwrap_or(end) };
    let around = |at: usize| {
        let query = lock_set::query_around(toks, at);
        if query.start == 0 { main..end } else { query }
    };
    // What is read for the calls is read again with the statement, and would
    // be written twice.
    if (1..main).any(|i| toks[i - 1] == Tok::Punct('(') && ["INSERT", "UPDATE", "DELETE", "MERGE"].iter().any(|w| is(i, w))) {
        return Err(refusal("beside a WITH that writes"));
    }
    let query = around(calls[0].0.start);
    if calls.iter().any(|(at, _)| around(at.start) != query || at.start < query.start) {
        return Err(refusal("in more than one query of a statement"));
    }
    let mut with = &stmt[..spans.get(main).map_or(0, |s| s.start)];
    if query.start != main {
        // One of a WITH, or the one table of the main query: every row of it
        // is made, if that query reads it whole.
        let item = lock_set::cte_items(toks)
            .into_iter()
            .filter(|c| c.name_at < main && c.name_at < query.start && lock_set::depth_at(toks, c.name_at) == 0)
            .max_by_key(|c| c.name_at)
            .filter(|_| query.start <= main && lock_set::depth_at(toks, query.start) == 1);
        let from = lock_set::find_at_depth(toks, main..end, |i| is(i, "FROM") && !is(i - 1, "DISTINCT"));
        let past = match (&item, from) {
            (Some(item), Some(from)) => {
                with = stmt[..spans[item.name_at].start].trim_end().trim_end_matches(',');
                // `WITH` alone, before the first.
                if with.rsplit(char::is_whitespace).next().is_some_and(|w| ["WITH", "RECURSIVE"].iter().any(|k| w.eq_ignore_ascii_case(k))) {
                    with = "";
                }
                lock_set::relation_span_at(toks, from + 1).filter(|(name, start, next)| *start == from + 1 && *next == from + 2 && *name == item.name).map(|r| r.2)
            }
            (None, Some(from)) if query.start == from + 2 => Some(lock_set::past_parens(toks, from + 1)),
            _ => None,
        };
        let alone = past.map(|past| lock_set::skip_alias(toks, past)).is_some_and(|after| {
            let narrows = |i: usize| {
                ["LIMIT", "OFFSET", "FETCH", "FOR", "UNION", "INTERSECT", "EXCEPT", "INTO", "JOIN"].iter().any(|w| is(i, w))
                    // A condition may be asked of the rows before they are made,
                    // but not of a WITH's.
                    || (is(i, "WHERE") && item.is_none())
            };
            (after >= end || ["WHERE", "GROUP", "HAVING", "ORDER", "WINDOW"].iter().any(|w| is(after, w)))
                && lock_set::find_at_depth(toks, main..end, narrows).is_none()
        });
        if !alone {
            return Err(refusal("in a subquery whose rows may not all be read"));
        }
    }
    // Each part of a UNION is run for itself.
    let mut parts = Vec::new();
    let mut start = query.start;
    while let Some(at) = lock_set::find_at_depth(toks, start..query.end, |i| ["UNION", "INTERSECT", "EXCEPT"].iter().any(|w| is(i, w))) {
        parts.push(start..at);
        start = at + if is(at + 1, "ALL") || is(at + 1, "DISTINCT") { 2 } else { 1 };
    }
    let combined = !parts.is_empty();
    parts.push(start..query.end);
    if combined && lock_set::find_at_depth(toks, start..query.end, |i| ["LIMIT", "OFFSET", "FETCH"].iter().any(|w| is(i, w))).is_some() {
        return Err(refusal("beside the LIMIT of a UNION"));
    }
    let mut calls = calls.into_iter().peekable();
    let mut out = Vec::new();
    for part in parts {
        let mut own = Vec::new();
        while let Some(call) = calls.next_if(|(at, _)| at.start < part.end) {
            own.push(call);
        }
        if !own.is_empty() {
            out.push(select(stmt, toks, spans, part, own, with)?);
        }
    }
    Ok(out)
}

/// The `SELECT` in the tokens `part`, which has the calls `own`.
fn select(
    stmt: &str,
    toks: &[Tok<'_>],
    spans: &[Range<usize>],
    part: Range<usize>,
    own: Vec<(Range<usize>, Call)>,
    with: &str,
) -> Result<Select, Failure> {
    let is = |i: usize, kw: &str| toks.get(i).is_some_and(|t| lock_set::is_kw(t, kw));
    if !is(part.start, "SELECT") {
        return Err(refusal("in a VALUES or a WITH of its own"));
    }
    let end = part.end;
    let list = part.start + 1;
    let clause = |from: usize, words: &'static [&'static str]| {
        lock_set::find_at_depth(toks, from..end, |i| words.iter().any(|w| is(i, w)) && !(is(i, "FROM") && is(i - 1, "DISTINCT")))
    };
    let from = clause(list, &["FROM"]);
    let after_from = from.map_or(list, |f| f + 1);
    if clause(after_from, &["INTO", "FOR"]).is_some() {
        return Err(refusal("beside another clause of its SELECT"));
    }
    let condition = clause(after_from, &["WHERE"]);
    let rest = clause(condition.map_or(after_from, |w| w + 1), &["GROUP", "HAVING", "WINDOW", "ORDER", "LIMIT", "OFFSET", "FETCH"]).unwrap_or(end);
    let grouped = clause(after_from, &["GROUP", "HAVING"]).is_some();
    let cut = clause(after_from, &["LIMIT", "OFFSET", "FETCH"]).is_some();
    let list_end = from.or(condition).unwrap_or(rest);
    let text = |range: Range<usize>| -> &str {
        if range.is_empty() { "" } else { &stmt[spans[range.start].start..spans[range.end - 1].end] }
    };
    let maybe = |range: Range<usize>, but: &[(Range<usize>, Call)]| {
        range.into_iter().any(|i| MAYBE.iter().any(|w| is(i, w)) && !but.iter().any(|(at, _)| at.contains(&i)))
    };
    let with = if with.trim().is_empty() { String::new() } else { format!("{} ", with.trim_end()) };

    // `FROM pg_cancel_backend(7) [AS x]`: one row, however it is read.
    if let (Some(from), [(at, _)]) = (from, own.as_slice())
        && at.start == from + 1
    {
        let after = lock_set::skip_alias(toks, at.end);
        if !(after >= end || ["WHERE", "GROUP", "HAVING", "ORDER", "LIMIT", "OFFSET", "FETCH", "WINDOW"].iter().any(|w| is(after, w))) {
            return Err(refusal("beside another table of a FROM"));
        }
        let aliased = after > at.end;
        let label = if aliased { lock_set::label_of(toks, at.end, "") } else { String::new() };
        let calls = own.into_iter().map(|(_, mut call)| {
            call.place = Place::Table(if aliased { label.clone() } else { call.name().to_string() }, aliased);
            call
        });
        return Ok(Select { calls: calls.collect(), with, rows: String::new(), over_rows: false });
    }

    if own.iter().all(|(at, _)| at.start < list_end) {
        // Each is evaluated once per row: under no word that may leave it
        // out.
        let mut item = list;
        while item < list_end {
            let next = item_end(toks, item, list_end);
            if own.iter().any(|(at, _)| (item..next).contains(&at.start)) && maybe(item..next, &own) {
                return Err(refusal("where they may not be evaluated (CASE, COALESCE, AND, OR, a subquery)"));
            }
            item = next + 1;
        }
        let aggregate = |i: usize| AGGREGATES.iter().any(|f| is(i, f)) && matches!(toks.get(i + 1), Some(Tok::Punct('(')));
        let aggregated = |at: usize| (list..at).any(|i| aggregate(i) && lock_set::past_parens(toks, i + 1) > at);
        let within = own.iter().filter(|(at, _)| aggregated(at.start)).count();
        if within < own.len() && (grouped || within > 0 || (list..list_end).any(|i| aggregate(i) && !is(lock_set::past_parens(toks, i + 1), "OVER"))) {
            return Err(refusal("outside the aggregates of a grouped SELECT"));
        }
        if cut && is(list, "DISTINCT") {
            return Err(refusal("beside DISTINCT and LIMIT"));
        }
        // The pids are read by another list, where a place or an item's name
        // is another thing, and other rows would be the first.
        if cut
            && within == 0
            && let Some(order) = clause(after_from, &["ORDER"])
        {
            let labelled = |name: &str| {
                (list + 1..list_end).any(|i| is(i - 1, "AS") && matches!(&toks[i], Tok::Word { text, .. } if text.eq_ignore_ascii_case(name)))
            };
            for i in order + 1..end {
                let named = matches!(&toks[i], Tok::Word { text, .. } if labelled(text));
                if named || (!is(i - 1, "LIMIT") && !is(i - 1, "OFFSET") && stmt[spans[i].clone()].starts_with(|c: char| c.is_ascii_digit())) {
                    return Err(refusal("beside a LIMIT ordered by the place or the name of a select item"));
                }
            }
        }
        // An aggregate reads every row. Elsewhere the order says nothing of
        // which rows there are, unless some are left out by it.
        let last = if cut && within == 0 { end } else { rest };
        let first = from.or(condition).unwrap_or(rest);
        let calls = own.into_iter().map(|(_, call)| call).collect();
        return Ok(Select { calls, with, rows: text(first..last.max(first)).to_string(), over_rows: from.is_some() });
    }

    let Some(condition) = condition.filter(|w| own.iter().all(|(at, _)| (w + 1..rest).contains(&at.start))) else {
        return Err(refusal("both in a select list and after it, or in another clause than WHERE"));
    };
    if cut {
        return Err(refusal("in a WHERE beside a LIMIT"));
    }
    // Asked of the rows the other conditions take.
    let mut others: Vec<&str> = Vec::new();
    for part in conditions(toks, condition + 1..rest) {
        if !own.iter().any(|(at, _)| part.contains(&at.start)) {
            others.push(text(part));
        } else if maybe(part, &own) {
            return Err(refusal("where they may not be evaluated (CASE, COALESCE, AND, OR, a subquery)"));
        }
    }
    let mut rows = from.map_or(String::new(), |f| text(f..condition).to_string());
    if !others.is_empty() {
        rows.push_str(" WHERE ");
        rows.push_str(&others.join(" AND "));
    }
    let calls = own.into_iter().map(|(_, mut call)| {
        call.place = Place::Condition;
        call
    });
    Ok(Select { calls: calls.collect(), with, rows, over_rows: from.is_some() })
}

/// The comma that ends the select item at `item`, or `end`.
pub(super) fn item_end(toks: &[Tok<'_>], item: usize, end: usize) -> usize {
    let mut depth = 0usize;
    for i in item..end {
        match toks[i] {
            Tok::Punct('(' | '[') => depth += 1,
            Tok::Punct(')' | ']') => depth = depth.saturating_sub(1),
            Tok::Punct(',') if depth == 0 => return i,
            _ => {}
        }
    }
    end
}

/// The conditions the `AND`s of a `WHERE` join, outside parentheses, a `CASE`
/// and a `BETWEEN`.
pub(super) fn conditions(toks: &[Tok<'_>], all: Range<usize>) -> Vec<Range<usize>> {
    let is = |i: usize, kw: &str| lock_set::is_kw(&toks[i], kw);
    let (mut depth, mut cases, mut between) = (0usize, 0usize, 0usize);
    let mut out = Vec::new();
    let mut start = all.start;
    for i in all.clone() {
        match toks[i] {
            Tok::Punct('(' | '[') => depth += 1,
            Tok::Punct(')' | ']') => depth = depth.saturating_sub(1),
            _ if depth > 0 => {}
            _ if is(i, "CASE") => cases += 1,
            _ if is(i, "END") => cases = cases.saturating_sub(1),
            _ if cases > 0 => {}
            // Its AND binds closer, and that of `a OR b AND c` too.
            _ if is(i, "OR") => return vec![all],
            _ if is(i, "BETWEEN") => between += 1,
            _ if is(i, "AND") && between > 0 => between -= 1,
            _ if is(i, "AND") => {
                out.push(start..i);
                start = i + 1;
            }
            _ => {}
        }
    }
    out.push(start..all.end);
    out
}

/// Whether the call is a whole select item without a name of its own, which
/// then has the function's.
fn unnamed_item(stmt: &str, call: &Call) -> bool {
    call.place == Place::Item && called_values::unnamed_item(stmt, call.whole.start, call.whole.end)
}

/// `stmt` with each of its calls replaced by what `with` gives for it (its
/// select and its place there), under the call's name where it is a whole
/// select item.
fn replaced(stmt: &str, selects: &[Select], with: impl Fn(usize, usize) -> String) -> String {
    let mut out = String::with_capacity(stmt.len() + 64);
    let mut copied = 0;
    for (s, select) in selects.iter().enumerate() {
        for (n, call) in select.calls.iter().enumerate() {
            out.push_str(&stmt[copied..call.whole.start]);
            let value = with(s, n);
            match &call.place {
                Place::Table(label, aliased) => {
                    let label = crate::core::rql::views::quote_ident(label);
                    out.push_str(&format!("(SELECT {value} AS {label})"));
                    if !aliased {
                        out.push_str(&format!(" AS {label}"));
                    }
                }
                _ => out.push_str(&value),
            }
            if unnamed_item(stmt, call) {
                out.push_str(&format!(" AS {}", call.name()));
            }
            copied = call.whole.end;
        }
    }
    out.push_str(&stmt[copied..]);
    out
}

/// The statement to describe for one with these calls: each a boolean,
/// nothing signalled.
pub(super) fn described(stmt: &str) -> Option<String> {
    let selects = match read(stmt)? {
        Ok(selects) => selects,
        Err(_) => return evaluated(stmt, false, &|_, _| "NULL::boolean".to_string()).ok(),
    };
    Some(replaced(stmt, &selects, |_, _| "NULL::boolean".to_string()))
}

/// Runs `stmt`'s calls, one per row; the statement with their answers in
/// it, or `None` when it makes none. With it comes what its calls do where
/// the engine evaluates them, to be kept until the statement has run.
pub(super) async fn run(
    database: &Arc<Database>,
    state: &mut SessionState,
    stmt: &str,
) -> io::Result<Option<Result<(String, Option<Held>), Failure>>> {
    if !names_a_call(stmt) || state.transaction.as_ref().is_some_and(|t| t.failed) {
        return Ok(None);
    }
    let plain = crate::core::rql::lexer_s1::strip_sql_comments(stmt);
    match read(&plain) {
        None => return Ok(None),
        Some(Err(e)) if e.0 == "0A000" => return Ok(Some(engine_evaluates(database, state, &plain).await)),
        Some(Err(e)) => return Ok(Some(Err(e))),
        Some(Ok(_)) => {}
    }
    // The sessions as they are before any is signalled.
    let acl = crate::core::rql::privileges::load_shared(database, state.current_tx()).await.unwrap_or_default();
    let roles = super::roles_asked_of(database, state.current_tx(), &plain, &acl).await;
    let rights = super::session_values::Rights { acl: acl.clone(), roles };
    let frozen = match session_rewrite(state, &plain, Some(&rights), database) {
        Ok(text) => text.unwrap_or(plain),
        Err((code, message)) => return Ok(Some(Err((code.to_string(), message)))),
    };
    let selects = match read(&frozen) {
        Some(Ok(selects)) => selects,
        Some(Err(e)) => return Ok(Some(Err(e))),
        None => return Ok(None),
    };
    // Every pid is known before the first is signalled.
    let mut asked: Vec<Vec<Vec<Option<String>>>> = Vec::with_capacity(selects.len());
    for select in &selects {
        let mut values: Vec<String> = Vec::new();
        for call in &select.calls {
            values.push(format!("({})::bigint", call.pid));
            values.push(call.timeout.as_ref().map_or_else(|| "0::bigint".to_string(), |t| format!("({t})::bigint")));
        }
        let probe = format!("{}SELECT {} {}", select.with, values.join(", "), select.rows);
        // It would be asked of itself without end.
        if read(&probe).is_some() {
            return Ok(Some(Err(refusal("here"))));
        }
        match trigger_exec::query_as_session(database, state, &probe).await? {
            Ok(rows) => asked.push(rows.rows),
            Err(e) => return Ok(Some(Err((sqlstate_for(&e).to_string(), e)))),
        }
    }
    let mut answers: Vec<Vec<std::collections::BTreeMap<i64, bool>>> =
        selects.iter().map(|select| select.calls.iter().map(|_| Default::default()).collect()).collect();
    for (s, rows) in asked.into_iter().enumerate() {
        for row in rows {
            for (n, call) in selects[s].calls.iter().enumerate() {
                let cell = |i: usize| row.get(i).and_then(|c| c.as_deref()).and_then(|v| v.parse::<i64>().ok());
                // A strict function: a NULL argument signals nothing.
                let (Some(pid), Some(timeout)) = (cell(2 * n), cell(2 * n + 1)) else { continue };
                if timeout < 0 {
                    return Ok(Some(Err(("22003".to_string(), "\"timeout\" must not be negative".to_string()))));
                }
                if answers[s][n].contains_key(&pid) {
                    continue;
                }
                match signal(database, state, &acl, pid, call.terminate, timeout as u64).await {
                    Ok(sent) => answers[s][n].insert(pid, sent),
                    Err(e) => return Ok(Some(Err(e))),
                };
                // Its own pid was among them.
                if let Err(e) = cancel::go_on() {
                    return Ok(Some(Err((sqlstate_for(&e).to_string(), e))));
                }
            }
        }
    }
    let answer = |s: usize, n: usize| -> String {
        let word = |sent: bool| if sent { "TRUE" } else { "FALSE" };
        let sent = &answers[s][n];
        if sent.is_empty() {
            return "NULL::boolean".to_string();
        }
        if !selects[s].over_rows {
            return sent.values().next().map_or("NULL::boolean", |sent| word(*sent)).to_string();
        }
        let arms: String = sent.iter().map(|(pid, sent)| format!(" WHEN {pid} THEN {}", word(*sent))).collect();
        format!("(CASE ({})::bigint{arms} END)", selects[s].calls[n].pid)
    };
    Ok(Some(Ok((replaced(&frozen, &selects, answer), None))))
}

/// `stmt` with calls the engine evaluates, and what they do: each session
/// there was when the statement began is signalled, by each call, the first
/// time a row it is evaluated for names it.
async fn engine_evaluates(database: &Arc<Database>, state: &SessionState, stmt: &str) -> Result<(String, Option<Held>), Failure> {
    let partitioned = crate::core::rql::declared_partitions::may_name_a_parent(database, stmt).await;
    // Refused before anything is asked.
    evaluated(stmt, partitioned, &|_, _| "NULL::boolean".to_string())?;
    let mut ends: Vec<bool> = Vec::new();
    if let Some(Ok((_, _, calls))) = calls_of(stmt) {
        ends.extend(calls.iter().map(|(_, call)| call.terminate));
    }
    let acl = crate::core::rql::privileges::load_shared(database, state.current_tx()).await.unwrap_or_default();
    // Who may be signalled is asked here: the engine's evaluation cannot wait.
    let mut roles: std::collections::HashMap<(String, String), Verdict> = Default::default();
    let mut sessions: std::collections::HashMap<i64, (StdArc<cancel::SessionCancel>, Verdict)> = Default::default();
    for (pid, activity) in cancel::activities() {
        let Some(session) = cancel::session_by_pid(pid) else { continue };
        let of = (activity.user, activity.database);
        let verdict = match roles.get(&of) {
            Some(verdict) => *verdict,
            None => {
                let verdict = may_signal(database, state, &acl, &of.0, &of.1).await;
                roles.insert(of, verdict);
                verdict
            }
        };
        sessions.insert(i64::from(pid), (session, verdict));
    }
    let own = i64::from(state.backend_pid);
    let by = format!("{}@{}", state.principal.name, database.name);
    let sent: parking_lot::Mutex<std::collections::HashMap<(usize, i64), bool>> = Default::default();
    let held = crate::core::rql::session_calls::hold(Box::new(move |n: usize, pid: i64| {
        // Two threads may be at rows that name one session.
        let mut sent = sent.lock();
        if let Some(sent) = sent.get(&(n, pid)) {
            return Ok(*sent);
        }
        let terminate = ends.get(n).copied().unwrap_or(false);
        let there = sessions.get(&pid).filter(|(session, _)| !session.is_terminated());
        let answer = match there {
            Some((session, Verdict::Allowed)) if terminate => {
                log::info!("session {pid} ended by {by}");
                session.terminate();
                true
            }
            Some((session, Verdict::Allowed)) => {
                session.flag_current(CancelReason::UserRequest);
                true
            }
            Some((_, Verdict::Denied { administrator })) => return Err(denied(terminate, *administrator)),
            Some((_, Verdict::Hidden)) | None => {
                crate::core::notice::push("WARNING", "01000", format!("PID {pid} is not a PostgreSQL backend process"));
                false
            }
        };
        sent.insert((n, pid), answer);
        if pid == own {
            cancel::go_on()?;
        }
        Ok(answer)
    }));
    let text = evaluated(stmt, partitioned, &|n, call| held.call(n, &call.pid))?;
    Ok((text, Some(held)))
}

/// Whether a role may signal a session.
#[derive(Clone, Copy)]
enum Verdict {
    Allowed,
    /// Another customer's, which is not there for this one: a refusal would
    /// tell its pid.
    Hidden,
    /// `administrator`: because its role is one.
    Denied { administrator: bool },
}

/// Whether the session's role may signal one of the role `user` in the
/// database `of`.
async fn may_signal(
    database: &Arc<Database>,
    state: &SessionState,
    acl: &[crate::core::rql::privileges::AclRow],
    user: &str,
    of: &str,
) -> Verdict {
    let me = &state.principal;
    let mut administrator = false;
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
        let superuser = crate::auth::lookup_role(database, user).await.is_none_or(|r| r.is_superuser);
        administrator = superuser;
        !superuser && {
            let mine = crate::core::rql::privileges::roles_of(acl, &me.name);
            user == me.name || mine.iter().any(|r| r == user || r == "pg_signal_backend")
        }
    };
    match allowed {
        true => Verdict::Allowed,
        false if of != database.name && crate::core::policy_hooks::installed() => Verdict::Hidden,
        false => Verdict::Denied { administrator },
    }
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
        crate::core::notice::push("WARNING", "01000", format!("PID {pid} is not a PostgreSQL backend process"));
        return Ok(false);
    };
    let (user, of) = {
        let a = target.activity.lock().unwrap_or_else(|e| e.into_inner());
        (a.user.clone(), a.database.clone())
    };
    match may_signal(database, state, acl, &user, &of).await {
        Verdict::Allowed => {}
        Verdict::Hidden => {
            crate::core::notice::push("WARNING", "01000", format!("PID {pid} is not a PostgreSQL backend process"));
            return Ok(false);
        }
        Verdict::Denied { administrator } => return Err(("42501".to_string(), denied(terminate, administrator))),
    }
    if !terminate {
        target.flag_current(CancelReason::UserRequest);
        return Ok(true);
    }
    log::info!("session {pid} ({user}@{of}) ended by {}@{}", state.principal.name, database.name);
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

/// PostgreSQL's refusal, its DETAIL after a colon ([`detail`]).
fn denied(terminate: bool, administrator: bool) -> String {
    let (what, act, whose) = match terminate {
        true => ("terminate process", "terminate processes of", "process is being terminated"),
        false => ("cancel query", "cancel queries of", "query is being canceled"),
    };
    let one = if terminate { "terminate this process" } else { "cancel this query" };
    match administrator {
        true => format!("permission denied to {what}: Only roles with the SUPERUSER attribute may {act} roles with the SUPERUSER attribute."),
        false => format!(
            "permission denied to {what}: Only roles with privileges of the role whose {whose} or with privileges of the \"pg_signal_backend\" role may {one}."
        ),
    }
}

/// A [`denied`] message as its message and its DETAIL.
pub(super) fn detail(message: &str) -> Option<(&str, &str)> {
    let at = message.find(": Only roles with ")?;
    let what = message[..at].strip_prefix("permission denied to ")?;
    matches!(what, "terminate process" | "cancel query").then_some((&message[..at], &message[at + 2..]))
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
            ("SELECT * FROM pg_cancel_backend(7)", "SELECT * FROM (SELECT NULL::boolean AS \"pg_cancel_backend\") AS \"pg_cancel_backend\""),
            ("SELECT x.ok FROM pg_cancel_backend(7) AS x(ok)", "SELECT x.ok FROM (SELECT NULL::boolean AS \"x\") AS x(ok)"),
        ] {
            assert_eq!(described(sql).as_deref(), Some(want), "{sql}");
        }
        for (sql, with, rows) in [
            ("SELECT pg_terminate_backend(pid) FROM a WHERE b ORDER BY c;", "", "FROM a WHERE b"),
            ("SELECT pg_terminate_backend(pid) FROM a ORDER BY c LIMIT 1", "", "FROM a ORDER BY c LIMIT 1"),
            ("SELECT pg_terminate_backend(7) WHERE 1 = 1", "", "WHERE 1 = 1"),
            ("SELECT 1 WHERE pg_terminate_backend(7)", "", ""),
            ("SELECT pid FROM a WHERE x BETWEEN 1 AND 2 AND NOT pg_cancel_backend(pid) AND y ORDER BY 1", "", "FROM a WHERE x BETWEEN 1 AND 2 AND y"),
            ("SELECT u, bool_or(pg_cancel_backend(pid)) FROM a GROUP BY u LIMIT 1", "", "FROM a"),
            ("WITH v AS (SELECT 1 AS p) SELECT pg_cancel_backend(p) FROM v", "WITH v AS (SELECT 1 AS p) ", "FROM v"),
            ("WITH v AS (SELECT pg_cancel_backend(p) AS ok FROM a) SELECT count(*) FROM v WHERE ok", "", "FROM a"),
            ("WITH a AS (SELECT 1 AS p), v AS (SELECT pg_cancel_backend(p) AS ok FROM a) SELECT ok FROM v", "WITH a AS (SELECT 1 AS p) ", "FROM a"),
            ("SELECT count(*) FROM (SELECT pg_cancel_backend(p) AS ok FROM a) x", "", "FROM a"),
        ] {
            let Some(Ok(selects)) = read(sql) else { panic!("{sql}") };
            assert_eq!((selects.len(), selects[0].with.as_str(), selects[0].rows.trim()), (1, with, rows), "{sql}");
        }
        let Some(Ok(selects)) = read("SELECT pg_cancel_backend(1) UNION ALL SELECT pg_cancel_backend(2) ORDER BY 1") else { panic!() };
        assert_eq!(selects.len(), 2);
        for sql in ["SELECT 'pg_cancel_backend(7)'", "SELECT pg_cancel_backend", "DELETE FROM a WHERE b = 'pg_cancel_backend(1)'"] {
            assert!(read(sql).is_none(), "{sql}");
        }
    }

    /// Catches a call the engine would evaluate for a row PostgreSQL does
    /// not reach, and one left where it is evaluated for each it does.
    #[test]
    fn a_call_is_written_where_its_rows_are_reached() {
        let written = |sql: &str| evaluated(sql, false, &|n, _| format!("f{n}"));
        let many = |n: usize| written(&format!("SELECT CASE WHEN a THEN {} END FROM t", vec!["pg_cancel_backend(1)"; n].join(" AND ")));
        assert!(many(64).is_ok());
        assert_eq!(many(65).unwrap_err().0, "0A000");
        for (sql, want) in [
            ("SELECT CASE WHEN a THEN pg_cancel_backend(7) END FROM t", "SELECT CASE WHEN a THEN f0 END FROM t"),
            (
                "SELECT 1 FROM t WHERE pg_cancel_backend(p) AND a > 1;",
                "SELECT 1 FROM t WHERE a > 1 AND CASE WHEN (a > 1) AND (f0) THEN true ELSE false END;",
            ),
            (
                "SELECT 1 FROM t WHERE a = 1 OR pg_cancel_backend(p) LIMIT 1",
                "SELECT 1 FROM t WHERE CASE WHEN ((a = 1 OR f0)) THEN true ELSE false END LIMIT 1",
            ),
            (
                "SELECT a, count(*) FROM t GROUP BY a HAVING a > 1 AND pg_cancel_backend(a)",
                "SELECT a, count(*) FROM t GROUP BY a HAVING a > 1 AND CASE WHEN a > 1 THEN CASE WHEN f0 THEN true ELSE false END ELSE false END",
            ),
            (
                "SELECT count(*) FILTER (WHERE a AND pg_cancel_backend(p)) FROM t",
                "SELECT count(*) FILTER (WHERE a AND CASE WHEN (a) AND (f0) THEN true ELSE false END) FROM t",
            ),
            (
                "SELECT a, (SELECT pg_cancel_backend(p) WHERE a > 1) FROM t",
                "SELECT a, (CASE WHEN a > 1 THEN (f0) END) AS pg_cancel_backend FROM t",
            ),
            ("SELECT EXISTS (SELECT pg_cancel_backend(p) FROM t)", "SELECT EXISTS (SELECT NULL::boolean AS pg_cancel_backend FROM t)"),
            (
                "SELECT * FROM (SELECT p, pg_cancel_backend(p) AS ok FROM t) x WHERE x.p = 2 AND ok",
                "SELECT * FROM (SELECT p, f0 AS ok FROM t WHERE (p) = 2) x WHERE x.p = 2 AND ok",
            ),
            (
                "WITH v AS (SELECT pg_cancel_backend(p) FROM t) SELECT 1",
                "WITH v AS (SELECT NULL::boolean AS pg_cancel_backend FROM t) SELECT 1",
            ),
            (
                "SELECT 1 FROM t JOIN u ON u.a = t.a AND pg_cancel_backend(t.p)",
                "SELECT 1 FROM t JOIN u ON u.a = t.a AND CASE WHEN (u.a = t.a) AND (f0) THEN true ELSE false END",
            ),
            ("SELECT * FROM t, pg_cancel_backend(t.p) AS k", "SELECT * FROM t, LATERAL (SELECT f0 AS \"k\") AS k"),
            ("SELECT 1 FROM t ORDER BY pg_cancel_backend(p), pg_terminate_backend(q)", "SELECT 1 FROM t ORDER BY f0, f1"),
            ("SELECT (SELECT count(pg_cancel_backend(p)) FROM t)", "SELECT (SELECT count(f0) FROM t)"),
            (
                "SELECT (SELECT count(pg_cancel_backend(u.p)) FROM u WHERE u.a = t.a) FROM t",
                "SELECT (SELECT count(f0) FROM u WHERE u.a = t.a) FROM t",
            ),
        ] {
            match written(sql) {
                Ok(text) => assert_eq!(text, want, "{sql}"),
                Err((_, e)) => panic!("{sql}: {e}"),
            }
        }
        for sql in [
            "SELECT 1 FROM a, b WHERE a.x = b.x AND pg_cancel_backend(p) LIMIT 1",
            "SELECT count(*), pg_cancel_backend(7) FROM a",
            "SELECT CASE WHEN x THEN (SELECT count(pg_cancel_backend(p)) FROM b) END FROM a",
            "SELECT (SELECT count(pg_cancel_backend(p)) FROM b) FROM a",
            "SELECT 1 FROM a WHERE EXISTS (SELECT 1 FROM b WHERE pg_cancel_backend(b.p))",
            "SELECT 1 FROM a JOIN b ON true, LATERAL (SELECT pg_cancel_backend(a.p)) x",
            "SELECT CASE WHEN x THEN pg_terminate_backend(p, 100) END FROM a",
            "SELECT * FROM (SELECT count(pg_cancel_backend(p)) AS n, q FROM a GROUP BY q) x WHERE q = 5",
            "SELECT p FROM (SELECT pg_cancel_backend(p), q FROM a) x(q, p) WHERE p = 5",
            "WITH v AS (SELECT pg_cancel_backend(p) FROM a) SELECT * FROM v LIMIT 1",
            "INSERT INTO b SELECT pg_cancel_backend(p) FROM a",
        ] {
            assert!(written(sql).is_err(), "{sql}");
        }
    }

    /// Catches a call signalled though PostgreSQL might not have evaluated
    /// it.
    #[test]
    fn a_call_that_may_not_be_evaluated_is_refused() {
        for sql in [
            "SELECT CASE WHEN true THEN pg_cancel_backend(7) END",
            "SELECT 1 FROM a WHERE pg_cancel_backend(pid) LIMIT 1",
            "SELECT 1 FROM a WHERE x OR pg_cancel_backend(pid)",
            "SELECT 1 FROM a WHERE x AND (y OR pg_cancel_backend(pid))",
            "SELECT 1 FROM a ORDER BY pg_cancel_backend(pid)",
            "SELECT 1 FROM a JOIN b ON pg_cancel_backend(a.pid)",
            "SELECT 1 FROM a, pg_cancel_backend(a.pid)",
            "SELECT false AND pg_cancel_backend(7)",
            "SELECT (SELECT pg_cancel_backend(7))",
            "SELECT count(*), pg_cancel_backend(7) FROM a",
            "SELECT pg_cancel_backend(p), p FROM a ORDER BY 2 LIMIT 1",
            "SELECT pg_cancel_backend(p), -p AS n FROM a ORDER BY n LIMIT 1",
            "SELECT pg_cancel_backend(7) UNION SELECT true LIMIT 1",
            "SELECT pg_cancel_backend(1, 2)",
            "SELECT pg_cancel_backend()",
            "SELECT * FROM (SELECT pid, pg_cancel_backend(pid) FROM a) x WHERE pid = 5",
            "SELECT * FROM (SELECT pg_cancel_backend(pid) FROM a) x, b",
            "WITH v AS (SELECT pg_cancel_backend(pid) FROM a) SELECT 1",
            "WITH d AS (DELETE FROM a RETURNING pid) SELECT pg_cancel_backend(pid) FROM d",
            "WITH d AS (DELETE FROM a), v AS (SELECT pg_cancel_backend(pid) FROM b) SELECT * FROM v",
            "WITH v AS (SELECT pg_cancel_backend(pid) FROM a) SELECT * FROM v LIMIT 1",
        ] {
            assert!(matches!(read(sql), Some(Err(_))), "{sql}");
        }
    }
}
