//! A PL/pgSQL function with constant arguments is run ahead of its statement,
//! once (`pgwire::trigger_exec::run_plpgsql_calls`). PostgreSQL runs a volatile
//! one for each row the query around the call goes through: what tells the
//! calls for which the two differ.

use super::lock_set::{Tok, Wrapper, find_at_depth, is_kw, single_relation, tokens_spanned};
use crate::core::database::Database;
use crate::core::mvcc::transaction::TxId;
use rclite::Arc;

const QUERIES: [&str; 7] = ["SELECT", "WITH", "VALUES", "INSERT", "UPDATE", "DELETE", "MERGE"];
const SETS: [&str; 3] = ["UNION", "INTERSECT", "EXCEPT"];

/// Whether the call at byte `at` of `sql`, which stands for a value, may be
/// evaluated for more rows than one: the innermost query around it reads a
/// `FROM` list, or is a write of the rows it finds. Not one that a key pins to
/// a row, nor `(SELECT f(1))`, which is worked out once wherever it stands.
pub(crate) fn for_each_row(database: &Database, sql: &str, at: usize) -> bool {
    let (toks, spans) = tokens_spanned(sql);
    let is = |i: usize, words: &[&str]| toks.get(i).is_some_and(|t| words.iter().any(|w| is_kw(t, w)));
    let punct = |i: usize, c: char| toks.get(i) == Some(&Tok::Punct(c));
    let Level { level, own, end } = level_around(&toks, &spans, at);
    let Some(main) = level.iter().copied().find(|&i| is(i, &["SELECT", "VALUES", "INSERT", "UPDATE", "DELETE", "MERGE"])) else { return false };
    if is(main, &["MERGE"]) {
        return true;
    }
    let before = |i: &&usize| **i < own;
    let Some(verb) = verb_of(&toks, &level, main, own) else { return false };
    let between = |words: &[&str]| level.iter().take_while(before).any(|&i| i > verb && is(i, words));
    let pinned = || {
        let query = spans[verb].start..spans[end - 1].end;
        !toks.iter().any(|t| is_kw(t, "WITH")) && one_by_key(database, &sql[query])
    };
    if is(verb, &["UPDATE", "DELETE"]) {
        return !pinned();
    }
    let returned = between(&["RETURNING"]);
    if is(verb, &["VALUES"]) {
        // Of several rows, the list of what is returned is asked for each.
        return returned && level.iter().take_while(|&&i| !is(i, &["RETURNING"])).any(|&i| i > verb && punct(i, ','));
    }
    let arm = level.iter().copied().find(|&i| i > verb && is(i, &SETS)).unwrap_or(end);
    let from = level.iter().copied().find(|&i| i > verb && i < arm && is(i, &["FROM"]) && !is(i - 1, &["DISTINCT"]));
    let Some(from) = from else { return false };
    if !returned && between(&["LIMIT", "OFFSET", "FETCH"]) {
        return false;
    }
    !of_one_row(&toks, &level, from, arm) && !pinned()
}

/// The innermost query around a call: its tokens but those in parentheses,
/// where the call stands among them, and where the query ends.
struct Level {
    level: Vec<usize>,
    own: usize,
    end: usize,
}

fn level_around(toks: &[Tok<'_>], spans: &[std::ops::Range<usize>], at: usize) -> Level {
    let is = |i: usize, words: &[&str]| toks.get(i).is_some_and(|t| words.iter().any(|w| is_kw(t, w)));
    let punct = |i: usize, c: char| toks.get(i) == Some(&Tok::Punct(c));
    // Out of the parentheses around the call, to those of a query.
    let (mut begin, mut own) = (0, spans.partition_point(|s| s.start < at));
    let mut depth = 0usize;
    for i in (0..own).rev() {
        if punct(i, ')') {
            depth += 1;
        } else if punct(i, '(') && depth > 0 {
            depth -= 1;
        } else if punct(i, '(') {
            if is(i + 1, &QUERIES) {
                begin = i + 1;
                break;
            }
            own = i;
        }
    }
    // The query's own tokens, without what stands in parentheses.
    let mut level: Vec<usize> = Vec::new();
    let mut end = toks.len();
    let mut depth = 0usize;
    for i in begin..toks.len() {
        if punct(i, '(') {
            depth += 1;
        } else if depth == 0 && (punct(i, ')') || punct(i, ';')) {
            end = i;
            break;
        } else if punct(i, ')') {
            depth -= 1;
        } else if depth == 0 {
            level.push(i);
        }
    }
    Level { level, own, end }
}

/// The word that begins the part of the query the call at `own` stands in,
/// whose first is at `main`.
fn verb_of(toks: &[Tok<'_>], level: &[usize], main: usize, own: usize) -> Option<usize> {
    let is = |i: usize, words: &[&str]| toks.get(i).is_some_and(|t| words.iter().any(|w| is_kw(t, w)));
    // (`FOR UPDATE` and `ON DELETE` begin no write.)
    level
        .iter()
        .copied()
        .take_while(|i| *i < own)
        .filter(|&i| is(i, &["SELECT", "VALUES"]) || is(i, &["UPDATE", "DELETE"]) && (i == main || i > 0 && is(i - 1, &["DO"])))
        .last()
}

/// A query that a key pins to one row, which may not be there: PostgreSQL
/// then calls nothing for it.
pub(crate) struct OneRow {
    /// Reads whether the row is there.
    pub(crate) asked: String,
    /// The bytes of the query's condition.
    pub(crate) condition: std::ops::Range<usize>,
}

/// The one row the call at byte `at` of `sql` is run for, where the query
/// around it gives none without it; `calls` are the statement's calls, which
/// are not run to ask.
pub(crate) fn one_row(database: &Arc<Database>, sql: &str, at: usize, calls: &[std::ops::Range<usize>]) -> Option<OneRow> {
    let (toks, spans) = tokens_spanned(sql);
    let Level { level, own, end } = level_around(&toks, &spans, at);
    let main = level.iter().copied().find(|&i| ["SELECT", "INSERT", "UPDATE", "DELETE"].iter().any(|w| is_kw(&toks[i], w)))?;
    let verb = verb_of(&toks, &level, main, own)?;
    // (`ON CONFLICT` is no end of a condition to `single_relation`.)
    if toks.iter().any(|t| is_kw(t, "WITH")) || toks[verb..end].iter().any(|t| ["ON", "HAVING"].iter().any(|w| is_kw(t, w))) {
        return None;
    }
    let start = spans[verb].start;
    let query = &sql[start..spans[end - 1].end];
    // An aggregate without a GROUP BY gives a row over none.
    if super::distinct_on::calls_an_aggregate(query) || !one_by_key(database, query) {
        return None;
    }
    let one = single_relation(query)?;
    let within = one.condition.clone()?;
    let condition = start + within.start..start + within.end;
    let text = &query[within];
    let whole = !calls.iter().any(|c| c.start < condition.end && condition.start < c.end)
        && super::functions::called_routines(database, text).is_empty()
        && !super::replicated_values::calls_volatile(text);
    let asked_for = if whole {
        text.trim().to_string()
    } else {
        let keys: Option<Vec<String>> = one.conjuncts.iter().filter(|c| c.op == "=").map(|c| {
            let literal = format!("{}{}", if c.negative { "-" } else { "" }, c.literal);
            let value = match &c.wrapper {
                Wrapper::None => literal,
                Wrapper::Cast(ty) => format!("CAST({literal} AS {ty})"),
                Wrapper::ToTimestamp => return None,
            };
            Some(format!("{} = {value}", super::views::quote_ident(&c.column)))
        }).collect();
        keys?.join(" AND ")
    };
    let alias = one.alias.as_deref().map(|alias| format!(" AS {alias}")).unwrap_or_default();
    let asked = format!("SELECT 1 FROM {}{alias} WHERE {asked_for}\n", &query[one.name_span.clone()]);
    Some(OneRow { asked, condition })
}

/// Whether the `FROM` at `from` reads one query without a `FROM` of its own,
/// which is one row: the values of a row, as a condition is asked of them.
fn of_one_row(toks: &[Tok<'_>], level: &[usize], from: usize, arm: usize) -> bool {
    let is = |i: usize, words: &[&str]| toks.get(i).is_some_and(|t| words.iter().any(|w| is_kw(t, w)));
    if toks.get(from + 1) != Some(&Tok::Punct('(')) || !is(from + 2, &["SELECT"]) {
        return false;
    }
    let close = super::lock_set::past_parens(toks, from + 1);
    let more = |i: usize| is(i, &["FROM"]) || is(i, &SETS);
    find_at_depth(toks, from + 2..close.saturating_sub(1), more).is_none()
        && !level
            .iter()
            .filter(|&&i| i >= close && i < arm)
            .take_while(|&&i| !is(i, &["WHERE", "GROUP", "HAVING", "ORDER", "RETURNING"]))
            .any(|&i| toks[i] == Tok::Punct(',') || is(i, &["JOIN"]))
}

/// Whether `query` reads one table, by every column of its primary key.
fn one_by_key(database: &Database, query: &str) -> bool {
    let Some(one) = single_relation(query) else { return false };
    let Some(view) = database.schema_view(&one.name) else { return false };
    super::unique_key::primary_key_of(view.schema())
        .is_some_and(|key| key.columns.iter().all(|column| one.conjuncts.iter().any(|c| c.op == "=" && c.column.eq_ignore_ascii_case(column))))
}

/// Whether `body`, or what it calls, both writes and catches errors: that a
/// write was refused could then not be told from outside.
pub(crate) async fn may_hide_a_write(database: &Arc<Database>, body: &str, tx: Option<TxId>) -> bool {
    const WRITES: [&str; 11] =
        ["INSERT", "UPDATE", "DELETE", "MERGE", "EXECUTE", "TRUNCATE", "CREATE", "DROP", "ALTER", "CALL", "COPY"];
    let (mut catches, mut writes) = (false, false);
    let mut read: Vec<String> = Vec::new();
    let mut bodies = vec![body.to_string()];
    while let Some(body) = bodies.pop() {
        {
            let (toks, _) = tokens_spanned(&body);
            catches |= toks.windows(2).any(|t| is_kw(&t[0], "EXCEPTION") && is_kw(&t[1], "WHEN"));
            writes |= toks.iter().any(|t| WRITES.iter().any(|w| is_kw(t, w)));
        }
        if catches && writes || read.len() > 64 {
            return true;
        }
        for name in super::functions::called_routines(database, &body) {
            if read.contains(&name) {
                continue;
            }
            match super::functions::load(database, Some(&name), tx).await {
                Ok(found) => bodies.extend(found.into_iter().map(|r| r.body)),
                Err(_) => return true,
            }
            read.push(name);
        }
    }
    false
}
