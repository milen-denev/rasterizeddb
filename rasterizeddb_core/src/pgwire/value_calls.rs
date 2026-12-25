//! A function that gives one value and that cannot be put into the statement
//! that calls it: loops, writes, handlers, recursion. The session runs a body,
//! and the engine the statement around it.
//!
//! [`run_by_item`]: a function that writes, or answers anew each time, is run
//! once for each row, as in PostgreSQL. Its call is a whole item of the select
//! list: the query is read first without it, the function is run for each row
//! in turn, and the statement gives the rows that were read with its values.
//!
//! [`run_by_value`]: any other gives the same for the same arguments while the
//! statement runs, wherever it is called. The statement's own query is read
//! with NULL for each value that is not known yet, and says which arguments it
//! came to; the function is run for those, and the query read again until it
//! comes to no others. A branch it does not take runs nothing.

use super::*;
use super::set_calls::{OfViews, read_of_views};
use crate::core::rql::functions::{self, RunByValue};
use crate::core::rql::kept_rows::{self, Kept};
use crate::core::rql::lock_set::{Tok, is_kw, tokens_spanned, word_text};
use crate::core::rql::run_once;
use crate::core::sql_scan::{after_leading_comments, starts_with_keyword};
use std::ops::Range;

/// The most the kept values of a statement may take.
const MOST_BYTES: usize = 256 << 20;

/// How often a statement's query is read for the arguments it comes to.
const MOST_READS: usize = 100;

fn role_of(state: &SessionState) -> Option<String> {
    (!state.principal.may_administer() && state.role_rights()).then(|| state.principal.name.clone())
}

fn refusal((code, message): (&'static str, String)) -> Failure {
    (code.to_string(), message)
}

fn too_many(name: &str) -> Failure {
    ("54000".to_string(), format!("function {name} would be run for more than {} rows of one statement", kept_rows::MOST_ASKED))
}

fn too_large() -> Failure {
    ("54000".to_string(), "the values the functions of a statement return take too much memory".to_string())
}

/// Whether `failure`, a limit of this file, leaves the statement to be done
/// with its functions put in: they are run only for what they tell the client,
/// and it is told what they said so far.
fn left_to_put_in(failure: &Failure, runs: &[RunByValue]) -> bool {
    failure.0 == "54000" && runs.iter().all(|run| run.may_be_put_in)
}

/// Whether the function of `call` is run for its value by [`run_by_item`]
/// alone: how often shows.
async fn acts(database: &Arc<Database>, run: &RunByValue, tx: Option<crate::core::mvcc::transaction::TxId>) -> bool {
    functions::unsteady(database, &run.body, tx).await || run_once::may_act(database, &run.body, tx).await
}

/// The tokens of a statement, and those of them in no parentheses.
struct Words<'a> {
    text: &'a str,
    toks: Vec<Tok<'a>>,
    spans: Vec<Range<usize>>,
    top: Vec<usize>,
}

impl<'a> Words<'a> {
    fn of(text: &'a str) -> Self {
        let (toks, spans) = tokens_spanned(text);
        let mut depth = 0usize;
        let mut top = Vec::new();
        for (i, tok) in toks.iter().enumerate() {
            match tok {
                Tok::Punct('(') => {
                    if depth == 0 {
                        top.push(i);
                    }
                    depth += 1;
                }
                Tok::Punct(')') => depth = depth.saturating_sub(1),
                _ if depth == 0 => top.push(i),
                _ => {}
            }
        }
        Words { text, toks, spans, top }
    }

    fn is(&self, i: usize, words: &[&str]) -> bool {
        self.toks.get(i).is_some_and(|t| words.iter().any(|w| is_kw(t, w)))
    }

    fn holds(&self, words: &[&str]) -> bool {
        (0..self.toks.len()).any(|i| self.is(i, words))
    }

    /// The first of `words` from the token `from` on, outside parentheses.
    fn find(&self, from: usize, words: &[&str]) -> Option<usize> {
        self.top.iter().copied().find(|&i| i >= from && self.is(i, words))
    }

    /// The `FROM` of a list, and not that of `IS DISTINCT FROM`.
    fn from_list(&self, from: usize) -> Option<usize> {
        self.top.iter().copied().find(|&i| i >= from && self.is(i, &["FROM"]) && !(i > 0 && self.is(i - 1, &["DISTINCT"])))
    }

    /// Where the token `i` begins, or the text ends.
    fn at(&self, i: Option<usize>) -> usize {
        i.and_then(|i| self.spans.get(i)).map_or(self.text.len(), |span| span.start)
    }

    /// The `ON CONFLICT` or the `RETURNING` after the query of an INSERT.
    fn after_query(&self, from: usize) -> Option<usize> {
        self.top
            .iter()
            .copied()
            .find(|&i| i >= from && (self.is(i, &["RETURNING"]) || self.is(i, &["ON"]) && self.is(i + 1, &["CONFLICT"])))
    }
}

/// `stmt` without the comments before it and the `;` after it.
fn bare(stmt: &str) -> &str {
    after_leading_comments(stmt).trim().trim_end_matches(';').trim_end()
}

// ---------------------------------------------------------------------------
// Once for each row
// ---------------------------------------------------------------------------

/// A query whose list has calls to run for each of its rows.
struct ByItem {
    /// What the statement begins with and ends with around the query.
    before: String,
    after: String,
    /// The query with a NULL for each call, and the arguments of all of them
    /// after its own columns.
    read: String,
    /// Of each call in the order of the list: its function, and what its
    /// column is named.
    calls: Vec<(usize, String)>,
}

/// The name of the column that stands for the call `n`.
fn stand_in(n: usize) -> String {
    format!("rdb_ran__{n}")
}

/// How `stmt` is read for the calls of `runs`; `None` where one is anything
/// but a whole item of its list, or the query is of another shape.
fn by_item(stmt: &str, runs: &[RunByValue]) -> Result<Option<ByItem>, Failure> {
    let stmt = bare(stmt);
    let w = Words::of(stmt);
    let inserts = w.is(0, &["INSERT"]);
    // (The first two words are `INSERT INTO`.)
    if !inserts && !w.is(0, &["SELECT", "WITH"]) || w.find(2, &["UNION", "INTERSECT", "EXCEPT", "INTO"]).is_some() {
        return Ok(None);
    }
    if inserts && w.holds(&["WITH"]) || !inserts && !crate::core::rql::run_form::is_query(stmt) {
        return Ok(None);
    }
    let Some(verb) = w.find(0, &["SELECT"]) else { return Ok(None) };
    if w.is(verb + 1, &["DISTINCT", "ALL"]) {
        return Ok(None);
    }
    let Some(from) = w.from_list(verb) else { return Ok(None) };
    let end = if inserts { w.after_query(from) } else { None };
    let within = |i: &usize| *i > from && end.is_none_or(|end| *i < end);
    if w.top.iter().filter(|i| within(i)).any(|&i| w.is(i, &["OFFSET"])) {
        return Ok(None);
    }
    // The items, each from its first token to past its last.
    let mut items: Vec<Range<usize>> = Vec::new();
    let mut first = verb + 1;
    for &i in w.top.iter().filter(|&&i| i > verb && i <= from) {
        if i == from || w.toks[i] == Tok::Punct(',') {
            if i == first {
                return Ok(None);
            }
            items.push(first..i);
            first = i + 1;
        }
    }
    let found = functions::calls_of(stmt, runs).map_err(refusal)?;
    if found.is_empty() {
        return Ok(None);
    }
    let mut calls = Vec::with_capacity(found.len());
    let mut of_item: Vec<Option<usize>> = vec![None; items.len()];
    let mut asked = String::new();
    for (n, (span, run, _, shown)) in found.iter().enumerate() {
        let Some(item) = items.iter().position(|item| w.spans[item.start].start == span.start) else { return Ok(None) };
        let past = w.spans.partition_point(|s| s.start < span.end);
        let named = match items[item].end.checked_sub(past) {
            Some(0) => None,
            Some(1) => Some(past),
            Some(2) if w.is(past, &["AS"]) => Some(past + 1),
            _ => return Ok(None),
        };
        let name = match named.map(|i| &w.toks[i]) {
            None => runs[*run].routine.name.clone(),
            Some(Tok::Word { text, quoted: true }) => word_text(text, true),
            Some(Tok::Word { text, quoted: false }) => text.to_ascii_lowercase(),
            Some(_) => return Ok(None),
        };
        of_item[item] = Some(n);
        calls.push((*run, name));
        for (k, argument) in shown.iter().enumerate() {
            asked.push_str(&format!(", {argument} AS \"{}__{k}\"", stand_in(n)));
        }
    }
    // What the rows are grouped or sorted by is no such call.
    let star = items.iter().any(|item| w.top.iter().any(|&i| item.contains(&i) && w.toks[i] == Tok::Punct('*') && (i == item.start || w.toks[i - 1] == Tok::Punct('.'))));
    let keys = w.find(from, &["GROUP", "ORDER"]).filter(|i| within(i));
    if let Some(keys) = keys {
        for i in keys..end.unwrap_or(w.toks.len()) {
            match &w.toks[i] {
                Tok::Word { text, .. } if calls.iter().any(|(_, name)| name.eq_ignore_ascii_case(text)) => return Ok(None),
                Tok::Other if w.is(i - 1, &["BY"]) || w.toks[i - 1] == Tok::Punct(',') => {
                    let place = stmt[w.spans[i].clone()].parse::<usize>().ok().and_then(|n| n.checked_sub(1));
                    if star || place.is_some_and(|n| of_item.get(n).is_some_and(Option::is_some)) {
                        return Ok(None);
                    }
                }
                _ => {}
            }
        }
    }
    let list: Vec<String> = items
        .iter()
        .zip(&of_item)
        .map(|(item, call)| match call {
            Some(n) => format!("CAST(NULL AS text) AS \"{}\"", stand_in(*n)),
            None => stmt[w.spans[item.start].start..w.spans[item.end - 1].end].to_string(),
        })
        .collect();
    let (from, end) = (w.at(Some(from)), w.at(end));
    // What a `WITH` defines is for the query that is read alone.
    let head = &stmt[..w.spans[verb].start];
    let (before, with) = if inserts { (head, "") } else { ("", head) };
    let read = format!("{with}SELECT {}{asked} {}", list.join(", "), &stmt[from..end]);
    Ok(Some(ByItem { before: before.to_string(), after: stmt[end..].to_string(), read, calls }))
}

/// The type a column of a read query is written with again; `None` for one
/// that has no name here.
fn written_type(oid: u32) -> Option<&'static str> {
    Some(match oid {
        1043 => "varchar",
        1000 => "boolean[]",
        1005 => "smallint[]",
        1007 => "integer[]",
        1016 => "bigint[]",
        1009 => "text[]",
        1015 => "varchar[]",
        1021 => "real[]",
        1022 => "double precision[]",
        1231 => "numeric[]",
        1182 => "date[]",
        1115 => "timestamp[]",
        1185 => "timestamptz[]",
        2951 => "uuid[]",
        3807 => "jsonb[]",
        1266 => "timetz",
        _ => return cast_of_oid(oid),
    })
}

/// `stmt` with the rows its query gives, a function in its list run for each,
/// what is kept for it, and whether it is in a transaction opened for it here
/// and still open; `None` when no such function is called that way.
pub(in crate::pgwire) async fn run_by_item(
    database: &Arc<Database>,
    state: &mut SessionState,
    stmt: &str,
) -> io::Result<Result<Option<(String, Kept, bool)>, Failure>> {
    // (One whose functions have run is in the middle of its own.)
    let head = after_leading_comments(stmt).trim_start();
    // (Nor is there a row to run it for without a FROM: no rights are read.)
    if state.plpgsql_values.is_some()
        || !["SELECT", "WITH", "INSERT"].iter().any(|word| starts_with_keyword(head, word))
        || !crate::core::sql_scan::contains_ignore_ascii_case(head, b"from")
    {
        return Ok(Ok(None));
    }
    let role = role_of(state);
    let runs = match functions::runs_by_value(database, stmt, state.current_tx(), role.as_deref()).await {
        Ok(runs) if runs.is_empty() => return Ok(Ok(None)),
        Ok(runs) => runs,
        Err(e) => return Ok(Err(refusal(e))),
    };
    // (Said with the statement's answer: `notice::hold`.)
    let _notices = crate::core::notice::hold();
    let query = match by_item(stmt, &runs) {
        Ok(Some(query)) => query,
        Ok(None) => return Ok(Ok(None)),
        Err(e) => return Ok(Err(e)),
    };
    let calls = match functions::calls_of(stmt, &runs) {
        Ok(calls) => calls,
        Err(e) => return Ok(Err(refusal(e))),
    };
    // With constants alone it is run before the statement, but where each row
    // would have a run of its own.
    let mut wanted = false;
    for (span, run, args, _) in &calls {
        let run = &runs[*run];
        let constant = args.iter().all(|arg| functions::is_constant(arg));
        if constant && !(run.routine.volatility == 'v' && run_once::for_each_row(database, stmt, span.start)) {
            continue;
        }
        wanted = wanted || acts(database, run, state.current_tx()).await;
    }
    // Nor can the query be read twice where it gives others each time.
    let varies = functions::unsteady(database, &query.read, state.current_tx()).await
        && calls.iter().any(|(_, _, args, _)| !args.iter().all(|arg| functions::is_constant(arg)));
    if !wanted && !varies {
        return Ok(Ok(None));
    }
    let fits = |run: &RunByValue| triggers::parse_plpgsql(&run.routine.body).is_ok_and(|block| fits_a_block(&block.body));
    if !runs.iter().all(fits) {
        return Ok(Ok(None));
    }
    let own_block = state.transaction.is_none();
    if own_block && let Err(e) = Box::pin(crate::pgwire::view_statements::open_own_block(database, state)).await? {
        return Ok(Err(failure(e)));
    }
    if let Some(t) = state.transaction.as_mut() {
        t.queried = true;
    }
    let ran = Box::pin(rows_of_items(database, state, &query, &runs)).await;
    if own_block && !matches!(ran, Ok(Ok(Some(_)))) {
        let _ = Box::pin(crate::pgwire::end_own_block(database, state, false)).await;
    }
    let ran = match ran? {
        Err(e) if left_to_put_in(&e, &runs) => return Ok(Ok(None)),
        ran => ran,
    };
    Ok(ran.map(|ran| ran.map(|(text, kept)| (text, kept, own_block))))
}

/// `None` where a column's type cannot be written again.
async fn rows_of_items(
    database: &Arc<Database>,
    state: &mut SessionState,
    query: &ByItem,
    runs: &[RunByValue],
) -> io::Result<Result<Option<(String, Kept)>, Failure>> {
    let read = match Box::pin(query_resolved_as_caller(database, state, &query.read, &[])).await? {
        Ok(read) => read,
        Err(message) => return Ok(Err(failure(message))),
    };
    let arguments: usize = query.calls.iter().map(|(run, _)| runs[*run].routine.arg_types.len()).sum();
    let Some(own) = read.names.len().checked_sub(arguments) else { return Ok(Ok(None)) };
    let call_of = |column: usize| (0..query.calls.len()).find(|&n| read.names[column] == stand_in(n));
    let of_columns: Vec<Option<usize>> = (0..own).map(call_of).collect();
    let mut types = Vec::with_capacity(own);
    for (column, call) in of_columns.iter().enumerate() {
        match written_type(read.types[column]) {
            Some(ty) => types.push(ty),
            None if call.is_some() => types.push("text"),
            None => return Ok(Ok(None)),
        }
    }
    if read.rows.len() > kept_rows::MOST_ASKED {
        return Ok(Err(too_many(&runs[query.calls[0].0].routine.name)));
    }
    let mut values = std::collections::HashMap::with_capacity(read.rows.len() * own);
    let mut bytes = 0usize;
    for (n, mut row) in read.rows.into_iter().enumerate() {
        if let Err(e) = crate::core::cancel::step().await {
            return Ok(Err(stopped(e)));
        }
        let mut next = own;
        let mut given: Vec<Option<String>> = Vec::with_capacity(query.calls.len());
        for (run, _) in &query.calls {
            let routine = &runs[*run].routine;
            let past = next + routine.arg_types.len();
            let arguments: Vec<String> = row[next..past].iter().map(|value| literal(value, None)).collect();
            next = past;
            match Box::pin(run_function(database, state, routine, &arguments, None)).await? {
                Ok(value) => given.push(value),
                Err(e) => return Ok(Err(e)),
            }
        }
        for (column, call) in of_columns.iter().enumerate() {
            let value = match call {
                Some(call) => given[*call].clone(),
                None => row[column].take(),
            };
            bytes += 64 + value.as_ref().map_or(0, String::len);
            let place = [(n + 1).to_string(), column.to_string()];
            values.insert(kept_rows::arguments(place.iter().map(|at| Some(at.as_str()))), value);
        }
        if bytes > MOST_BYTES {
            return Ok(Err(too_large()));
        }
    }
    let count = values.len().checked_div(own).unwrap_or(0);
    let kept = Kept::new(values);
    // A node that replicates sends the text of a write, which has to have the
    // values in it.
    let sent = !query.before.is_empty() && database.replication.is_active();
    let mut rows: Vec<String> = Vec::new();
    let written = if sent { count.max(1) } else { 1 };
    for row in 0..written {
        let mut list = Vec::with_capacity(own);
        for (column, call) in of_columns.iter().enumerate() {
            let value = match sent {
                false => format!("__rdb_kept_rows('{}', rdb_rows__.n, {column})", kept.key),
                true => {
                    let place = [(row + 1).to_string(), column.to_string()];
                    literal(&kept.answered(&place.map(Some)), None)
                }
            };
            let (value, name) = match call {
                None => (format!("CAST({value} AS {})", types[column]), read.names[column].clone()),
                Some(call) => {
                    let (run, name) = &query.calls[*call];
                    let routine = &runs[*run].routine;
                    let value = match routine.return_type.eq_ignore_ascii_case("void") {
                        true => format!("CAST({value} AS text)"),
                        false => match functions::returned_as(routine, &value, &routine.return_type) {
                            Ok(value) => value,
                            Err(e) => return Ok(Err(refusal(e))),
                        },
                    };
                    (value, name.clone())
                }
            };
            list.push(format!("{value} AS {}", quote_ident(&name)));
        }
        rows.push(format!("SELECT {}", list.join(", ")));
    }
    let text = match sent {
        false => format!("{} FROM generate_series(1, {count}) AS rdb_rows__(n) ORDER BY rdb_rows__.n", rows[0]),
        true if count == 0 => format!("{} WHERE FALSE", rows[0]),
        true => rows.join(" UNION ALL "),
    };
    Ok(Ok(Some((format!("{}{text} {}", query.before, query.after).trim_end().to_string(), kept))))
}

// ---------------------------------------------------------------------------
// Once for each value
// ---------------------------------------------------------------------------

/// The query that comes to every call of what is kept that `stmt` does;
/// `None` where this cannot write it.
fn reading(stmt: &str) -> Option<String> {
    let stmt = bare(stmt);
    let w = Words::of(stmt);
    let asks = |range: Range<usize>| kept_rows::asks(&stmt[range]);
    if w.holds(&["RECURSIVE"]) {
        return None;
    }
    if w.is(0, &["INSERT"]) {
        let query = w.find(1, &["SELECT", "WITH", "VALUES"])?;
        let end = w.at(w.after_query(query));
        if asks(end..stmt.len()) || w.is(query, &["VALUES"]) && w.holds(&["DEFAULT"]) {
            return None;
        }
        return reading(&stmt[w.at(Some(query))..end]);
    }
    if w.is(0, &["CREATE"]) {
        return reading(&crate::core::rql::ctas::parse(stmt)?.query);
    }
    let returning = w.find(1, &["RETURNING"]);
    let end = w.at(returning);
    if w.is(0, &["UPDATE"]) {
        let set = w.find(1, &["SET"])?;
        let from = w.from_list(set);
        let condition = w.find(set, &["WHERE"]);
        if asks(end..stmt.len()) || condition.is_some_and(|i| w.is(i + 1, &["CURRENT"])) {
            return None;
        }
        let past = w.at(from.or(condition).or(returning));
        let mut values = Vec::new();
        for one in crate::core::sql_scan::split_top_level(&stmt[w.spans[set].end..past], b',') {
            let one = one.trim();
            if !kept_rows::asks(one) {
                continue;
            }
            // The column is before the first `=`.
            let named = if one.starts_with('"') { crate::core::sql_scan::quoted_end(one.as_bytes(), 0, b'"') } else { 0 };
            let at = named + one[named..].find('=')?;
            if one.starts_with('(') || kept_rows::asks(&one[..at]) {
                return None;
            }
            values.push(one[at + 1..].trim());
        }
        let list = if values.is_empty() { "1".to_string() } else { values.join(", ") };
        let target = stmt[w.spans[0].end..w.spans[set].start].trim();
        let others = from.map(|i| format!(", {}", &stmt[w.spans[i].end..w.at(condition.or(returning))])).unwrap_or_default();
        let condition = condition.map(|i| &stmt[w.spans[i].start..end]).unwrap_or_default();
        return Some(format!("SELECT {list} FROM {target}{others} {condition}"));
    }
    if w.is(0, &["DELETE"]) {
        let from = w.from_list(1)?;
        let using = w.find(from, &["USING"]);
        let condition = w.find(from, &["WHERE"]);
        if asks(end..stmt.len()) || condition.is_some_and(|i| w.is(i + 1, &["CURRENT"])) {
            return None;
        }
        let target = &stmt[w.spans[from].end..w.at(using.or(condition).or(returning))];
        let others = using.map(|i| format!(", {}", &stmt[w.spans[i].end..w.at(condition.or(returning))])).unwrap_or_default();
        let condition = condition.map(|i| &stmt[w.spans[i].start..end]).unwrap_or_default();
        return Some(format!("SELECT 1 FROM {}{others} {condition}", target.trim()));
    }
    if !crate::core::rql::run_form::is_query(stmt) {
        return None;
    }
    // Of rows that are filtered by a call, a query that stops after some may
    // look at others the next time.
    let limit = w.find(1, &["LIMIT", "OFFSET", "FETCH"]);
    match limit.filter(|_| w.from_list(1).is_some_and(|from| asks(w.at(Some(from))..w.at(limit)))) {
        Some(_) => Some(stmt[..w.at(limit)].to_string()),
        None => Some(stmt.to_string()),
    }
}

/// A function of a statement at one depth of its calls in each other.
struct Standing {
    run: usize,
    depth: usize,
    kept: Kept,
}

/// `stmt` with the values kept that its calls of such functions give; `None`
/// when it has none, or none this can run: those are refused where a call is
/// put in. `of_views` as for [`run_by_row`].
pub(in crate::pgwire) async fn run_by_value(
    database: &Arc<Database>,
    state: &mut SessionState,
    stmt: &str,
    of_views: Option<&OfViews<'_>>,
) -> io::Result<Result<Option<(String, Vec<Kept>)>, Failure>> {
    let head = after_leading_comments(stmt).trim_start_matches(|c: char| c.is_whitespace() || c == '(');
    const VERBS: [&str; 7] = ["SELECT", "WITH", "VALUES", "INSERT", "UPDATE", "DELETE", "CREATE"];
    if !VERBS.iter().any(|word| starts_with_keyword(head, word)) {
        return Ok(Ok(None));
    }
    if starts_with_keyword(head, "CREATE") && crate::core::rql::ctas::parse(head).is_none() {
        return Ok(Ok(None));
    }
    let role = role_of(state);
    let runs = match functions::runs_by_value(database, stmt, state.current_tx(), role.as_deref()).await {
        Ok(runs) if runs.is_empty() => return Ok(Ok(None)),
        Ok(runs) => runs,
        Err(e) => return Ok(Err(refusal(e))),
    };
    // (Said with the statement's answer: `notice::hold`.)
    let _notices = crate::core::notice::hold();
    for run in &runs {
        // (What its text does not tell to write is held from it when it runs.)
        if functions::unsteady(database, &run.body, state.current_tx()).await
            || run_once::may_hide_a_write(database, &run.body, state.current_tx()).await
        {
            return Ok(Ok(None));
        }
    }
    let mut standing: Vec<Standing> = Vec::new();
    let text = match with_kept(stmt, &runs, &mut standing) {
        Ok(text) => text,
        Err(e) => return Ok(Err(e)),
    };
    let Some(query) = reading(&text).filter(|_| !standing.is_empty()) else { return Ok(Ok(None)) };
    if functions::unsteady(database, &query, state.current_tx()).await {
        return Ok(Ok(None));
    }
    let own_block = state.transaction.is_none();
    if own_block && let Err(e) = Box::pin(crate::pgwire::view_statements::open_own_block(database, state)).await? {
        return Ok(Err(failure(e)));
    }
    if let Some(t) = state.transaction.as_mut() {
        t.queried = true;
    }
    let found = Box::pin(find_values(database, state, stmt, query, &runs, &mut standing, of_views)).await;
    if own_block {
        let done = matches!(found, Ok(Ok(())));
        let ended = Box::pin(crate::pgwire::end_own_block(database, state, done)).await;
        if done && let Err(e) = ended {
            return Ok(Err(refusal(e)));
        }
    }
    match found? {
        Err(e) if left_to_put_in(&e, &runs) => return Ok(Ok(None)),
        Err(e) => return Ok(Err(e)),
        Ok(()) => {}
    }
    for one in &mut standing {
        one.kept.again(true);
    }
    Ok(with_kept(stmt, &runs, &mut standing).map(|text| Some((text, standing.into_iter().map(|one| one.kept).collect()))))
}

/// `stmt` asking `standing` for the values, which gets one for each function
/// and depth that is not in it yet.
fn with_kept(stmt: &str, runs: &[RunByValue], standing: &mut Vec<Standing>) -> Result<String, Failure> {
    let mut given = |run: usize, depth: usize, arguments: &[String]| {
        let at = standing.iter().position(|one| one.run == run && one.depth == depth).unwrap_or_else(|| {
            standing.push(Standing { run, depth, kept: Kept::asking() });
            standing.len() - 1
        });
        let arguments: String = arguments.iter().map(|argument| format!(", {argument}")).collect();
        format!("__rdb_kept_rows('{}'{arguments})", standing[at].kept.key)
    };
    functions::with_values_of(stmt, runs, &mut given).map(|(text, _)| text).map_err(refusal)
}

/// Runs the functions for every set of arguments the statement comes to.
async fn find_values(
    database: &Arc<Database>,
    state: &mut SessionState,
    stmt: &str,
    mut query: String,
    runs: &[RunByValue],
    standing: &mut Vec<Standing>,
    of_views: Option<&OfViews<'_>>,
) -> io::Result<Result<(), Failure>> {
    let mut bytes = 0usize;
    let mut done = 0usize;
    for _ in 0..MOST_READS {
        // What the query itself has to say, the statement says.
        let said = crate::core::notice::kept();
        let read = match of_views {
            Some(views) => match Box::pin(read_of_views(database, state, &query, views)).await? {
                Ok(read) => read.map(|_| ()),
                Err(e) => return Ok(Err(e)),
            },
            None => {
                // Its rows are read by nobody.
                let (to, mut from) = tokio::io::duplex(64 << 10);
                let ran = Box::pin(wire_onward_as_caller(database, state, &query, &[], to));
                let mut nowhere = tokio::io::sink();
                let (ran, _) = tokio::join!(ran, tokio::io::copy(&mut from, &mut nowhere));
                ran?
            }
        };
        crate::core::notice::forget_since(said);
        // One in another's arguments first, and then as they are written: what
        // the others are asked for may turn on it, as in a CASE.
        let asked = standing.iter().map(|one| one.kept.asked()).enumerate().filter(|(_, sets)| !sets.is_empty());
        let Some((at, sets)) = asked.min_by_key(|(at, _)| (standing[*at].depth, *at)) else {
            return Ok(read.map_err(failure));
        };
        // (An error of the query may come of what is not known: it is read
        // again.)
        if read.is_err() {
            state.statement_failed = false;
            state.statement_error = None;
            if state.transaction.as_ref().is_some_and(|t| t.failed) {
                return Ok(read.map_err(failure));
            }
        }
        done += sets.len();
        let run = &runs[standing[at].run];
        if done > kept_rows::MOST_ASKED {
            return Ok(Err(too_many(&run.routine.name)));
        }
        if let Err(e) = Box::pin(answer_all(database, state, run, &standing[at].kept, sets, &mut bytes)).await? {
            return Ok(Err(e));
        }
        for one in standing.iter_mut() {
            one.kept.again(false);
        }
        query = match with_kept(stmt, runs, standing) {
            Ok(text) => match reading(&text) {
                Some(query) => query,
                None => return Ok(Err(("XX000".into(), "a statement's query was not found again".into()))),
            },
            Err(e) => return Ok(Err(e)),
        };
    }
    Ok(Err(("54001".into(), "the calls of a statement's functions depend on each other too deep".into())))
}

/// Runs a function for each of `sets`, which may only read.
async fn answer_all(
    database: &Arc<Database>,
    state: &mut SessionState,
    run: &RunByValue,
    kept: &Kept,
    sets: Vec<Vec<Option<String>>>,
    bytes: &mut usize,
) -> io::Result<Result<(), Failure>> {
    for set in sets {
        if let Err(e) = crate::core::cancel::step().await {
            return Ok(Err(stopped(e)));
        }
        let arguments: Vec<String> = set.iter().map(|value| literal(value, None)).collect();
        let was = state.transaction.as_mut().map(|t| std::mem::replace(&mut t.read_only, true));
        let ran = Box::pin(run_function(database, state, &run.routine, &arguments, None)).await;
        if let (Some(t), Some(was)) = (state.transaction.as_mut(), was) {
            t.read_only = was;
        }
        let value = match ran? {
            Ok(value) => value,
            Err((code, _)) if code == "25006" && was == Some(false) => {
                let message = format!(
                    "function {}: one that writes is run for each row where its call is a whole item of the select list of a \
                     SELECT or an INSERT … SELECT, and nowhere else",
                    run.routine.name
                );
                return Ok(Err(("0A000".into(), message)));
            }
            Err(e) => return Ok(Err(e)),
        };
        *bytes += 64 + set.iter().chain([&value]).map(|text| text.as_ref().map_or(0, String::len)).sum::<usize>();
        if *bytes > MOST_BYTES {
            return Ok(Err(too_large()));
        }
        kept.answer(&set, value);
    }
    Ok(Ok(()))
}

#[cfg(test)]
mod tests {
    use super::reading;

    #[test]
    fn a_statement_is_read_for_the_calls_it_comes_to() {
        const F: &str = "__rdb_kept_rows('k', a)";
        let read = |sql: &str| reading(&sql.replace("F()", F)).map(|text| text.replace(F, "F()").split_whitespace().collect::<Vec<_>>().join(" "));
        for (sql, query) in [
            ("SELECT F() FROM t LIMIT 3;", Some("SELECT F() FROM t LIMIT 3")),
            ("SELECT a FROM t WHERE F() > 1 ORDER BY a LIMIT 3", Some("SELECT a FROM t WHERE F() > 1 ORDER BY a")),
            ("INSERT INTO t (a) SELECT F() FROM u ON CONFLICT DO NOTHING", Some("SELECT F() FROM u")),
            ("INSERT INTO t (a) SELECT 1 FROM u RETURNING F()", None),
            (
                "UPDATE t AS x SET b = 1, a = F() + 1 FROM u WHERE x.id = u.id AND F() IS DISTINCT FROM 2 RETURNING a",
                Some("SELECT F() + 1 FROM t AS x, u WHERE x.id = u.id AND F() IS DISTINCT FROM 2"),
            ),
            ("UPDATE t SET a = 1 WHERE F() = 2", Some("SELECT 1 FROM t WHERE F() = 2")),
            ("UPDATE t SET a = b IS DISTINCT FROM F()", Some("SELECT b IS DISTINCT FROM F() FROM t")),
            ("DELETE FROM t USING u WHERE F() = u.a", Some("SELECT 1 FROM t, u WHERE F() = u.a")),
            ("WITH RECURSIVE r AS (SELECT F()) SELECT * FROM r", None),
            ("WITH d AS (DELETE FROM t RETURNING a) SELECT F() FROM d", None),
        ] {
            assert_eq!(read(sql).as_deref(), query, "{sql}");
        }
    }
}
