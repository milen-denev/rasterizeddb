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
        let query = spans[verb].start..spans[arm_end(&toks, &level, verb, end) - 1].end;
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
    // What a set operation returns is of all its parts, not of the last.
    if returned && level.iter().any(|&i| is(i, &SETS)) {
        return true;
    }
    let arm = level.iter().copied().find(|&i| i > verb && is(i, &SETS)).unwrap_or(end);
    let from = level.iter().copied().find(|&i| i > verb && i < arm && is(i, &["FROM"]) && !is(i - 1, &["DISTINCT"]));
    let Some(from) = from else { return false };
    if !returned && between(&["LIMIT", "OFFSET", "FETCH"]) {
        return false;
    }
    // `SELECT f(1) FROM t LIMIT 1`: a list is worked out for the rows given,
    // unless they are sorted by it. Not in a subquery, which may be run for
    // each row of another.
    const MORE: [&str; 8] = ["OFFSET", "DISTINCT", "GROUP", "HAVING", "UNION", "INTERSECT", "EXCEPT", "INSERT"];
    let of_the_first = own < from
        && level.first() == Some(&0)
        && !sorted_by_item(&toks, &spans, sql, &level, verb, own, from)
        && !level.iter().any(|&i| is(i, &MORE))
        && level.iter().any(|&i| i > from && is(i, &["LIMIT"]) && whole_count(&toks, &spans, sql, i) == Some("1"));
    if of_the_first {
        return false;
    }
    !of_one_row(&toks, &level, from, arm) && !pinned()
}

/// Whether the `ORDER BY` of the query whose `SELECT` is at `verb` may name the
/// item of its list the call at `own` stands in: by its place, by its name or
/// by a word of it.
fn sorted_by_item(
    toks: &[Tok<'_>],
    spans: &[std::ops::Range<usize>],
    sql: &str,
    level: &[usize],
    verb: usize,
    own: usize,
    from: usize,
) -> bool {
    let Some(order) = level.iter().copied().find(|&i| i > from && is_kw(&toks[i], "ORDER")) else { return false };
    let comma = |i: &usize| toks[*i] == Tok::Punct(',');
    let first = level.iter().copied().filter(|&i| i > verb && i < own).filter(comma).last().unwrap_or(verb) + 1;
    let last = level.iter().copied().filter(|&i| i > own && i < from).find(comma).unwrap_or(from);
    let word = |i: usize| sql[spans[i].clone()].trim_matches('"');
    (order + 2..toks.len()).take_while(|&i| !is_kw(&toks[i], "LIMIT")).any(|i| match toks[i] {
        Tok::Punct(_) => false,
        Tok::Other => true,
        _ => (first..last).any(|n| word(n).eq_ignore_ascii_case(word(i))),
    })
}

/// The number after the `LIMIT` at `at`, where it is that alone.
fn whole_count<'a>(toks: &[Tok<'_>], spans: &[std::ops::Range<usize>], sql: &'a str, at: usize) -> Option<&'a str> {
    let ends = match toks.get(at + 2) {
        None | Some(Tok::Punct(')' | ';')) => true,
        Some(next) => ["OFFSET", "FOR", "ON", "RETURNING"].iter().any(|w| is_kw(next, w)),
    };
    (ends && toks.get(at + 1) == Some(&Tok::Other)).then(|| &sql[spans[at + 1].clone()])
}

/// Where the part of a query that begins at `verb` ends: before the next one
/// of a set operation, and before the `ORDER BY` of all of them.
fn arm_end(toks: &[Tok<'_>], level: &[usize], verb: usize, end: usize) -> usize {
    let is = |i: usize, words: &[&str]| words.iter().any(|w| is_kw(&toks[i], w));
    if !level.iter().any(|&i| is(i, &SETS)) {
        return end;
    }
    const AFTER: [&str; 8] = ["UNION", "INTERSECT", "EXCEPT", "ORDER", "LIMIT", "OFFSET", "FETCH", "RETURNING"];
    level.iter().copied().find(|&i| i > verb && is(i, &AFTER)).unwrap_or(end)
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

/// A query that may have no row to run a call for: PostgreSQL then calls
/// nothing.
pub(crate) struct ForNoRow {
    /// Reads whether there is one; `None` where there is none by the text.
    pub(crate) asked: Option<String>,
    /// What makes the query find none, whatever is written meanwhile: texts
    /// to put in at a byte of the statement.
    pub(crate) edits: Vec<(usize, String)>,
}

/// How to tell whether there is a row to run the call at byte `at` of `sql`
/// for; `calls` are the statement's calls, which are not run to ask. `None`
/// where this cannot tell, or where there always is one.
pub(crate) fn for_no_row(
    database: &Arc<Database>,
    sql: &str,
    at: usize,
    calls: &[std::ops::Range<usize>],
    volatile: bool,
) -> Option<ForNoRow> {
    if beside_the_rows(sql, at) {
        return None;
    }
    let listed = if volatile { rows_of_list(database, sql, at, calls) } else { None };
    listed.or_else(|| one_row(database, sql, at, calls)).or_else(|| {
        // `(SELECT f(1))` in the list of another query: worked out when that
        // one gives its first row, if it gives any.
        let mut at = at;
        while volatile && let Some(open) = subquery_around(sql, at) {
            if beside_the_rows(sql, open) {
                return None;
            }
            if let Some(found) = rows_of_list(database, sql, open, calls) {
                return Some(found);
            }
            at = open;
        }
        None
    })
}

/// Where the parenthesis opens of the query that the call at byte `at` of
/// `sql` stands in, when another query is around it.
fn subquery_around(sql: &str, at: usize) -> Option<usize> {
    let (toks, spans) = tokens_spanned(sql);
    let mut depth = 0usize;
    for i in (0..spans.partition_point(|s| s.start < at)).rev() {
        match toks[i] {
            Tok::Punct(')') => depth += 1,
            Tok::Punct('(') if depth > 0 => depth -= 1,
            Tok::Punct('(') if toks.get(i + 1).is_some_and(|t| ["SELECT", "WITH", "VALUES"].iter().any(|w| is_kw(t, w))) => {
                return Some(spans[i].start);
            }
            _ => {}
        }
    }
    None
}

/// Whether the call at byte `at` is run whatever the part of the query before
/// it gives: in a `LIMIT`, or in the `RETURNING` of a set operation.
fn beside_the_rows(sql: &str, at: usize) -> bool {
    let (toks, spans) = tokens_spanned(sql);
    let Level { level, own, .. } = level_around(&toks, &spans, at);
    let before = |words: &[&str]| level.iter().any(|&i| i < own && words.iter().any(|w| is_kw(&toks[i], w)));
    match before(&["RETURNING"]) {
        true => before(&SETS),
        false => before(&["LIMIT", "OFFSET", "FETCH"]),
    }
}

/// [`for_no_row`] of a call in the list of a `SELECT` that no other query is
/// around, a set operation's among them, whose `FROM` and `WHERE` call
/// nothing: they are asked for a row alone. For one in its `WHERE` the `FROM`
/// is asked.
fn rows_of_list(database: &Arc<Database>, sql: &str, at: usize, calls: &[std::ops::Range<usize>]) -> Option<ForNoRow> {
    let (toks, spans) = tokens_spanned(sql);
    let is = |i: usize, words: &[&str]| toks.get(i).is_some_and(|t| words.iter().any(|w| is_kw(t, w)));
    let Level { level, own, end } = level_around(&toks, &spans, at);
    let main = level.iter().copied().find(|&i| is(i, &["SELECT", "VALUES", "INSERT", "UPDATE", "DELETE", "MERGE"]))?;
    let verb = verb_of(&toks, &level, main, own).filter(|&v| is(v, &["SELECT"]))?;
    // Only parentheses that group the parts of a set operation stand around.
    let mut open: Vec<usize> = Vec::new();
    for i in 0..verb {
        match toks[i] {
            Tok::Punct('(') => open.push(i),
            Tok::Punct(')') => {
                open.pop();
            }
            _ => {}
        }
    }
    let groups = |i: &usize| {
        let Some(before) = i.checked_sub(1) else { return true };
        toks[before] == Tok::Punct('(')
            || is(before, &SETS)
            || is(before, &["ALL", "DISTINCT"]) && before > 0 && is(before - 1, &SETS)
    };
    if !open.iter().all(groups) {
        return None;
    }
    // What a `WITH` before it defines is defined for the question too.
    let with = match is(0, &["WITH"]) {
        false => "",
        true if open.is_empty() => {
            let with = &sql[..spans[main].start];
            let writes = (0..main).any(|i| is(i, &["INSERT", "UPDATE", "DELETE", "MERGE"]));
            if writes || !super::functions::called_routines(database, with).is_empty() || super::replicated_values::calls_volatile(with) {
                return None;
            }
            with
        }
        true => return None,
    };
    if level.iter().any(|&i| i > verb && is(i, &["LIMIT"]) && whole_count(&toks, &spans, sql, i) == Some("0")) {
        return Some(ForNoRow { asked: None, edits: Vec::new() });
    }
    let arm = arm_end(&toks, &level, verb, end);
    let own_words = || level.iter().copied().filter(|&i| i > verb && i < arm);
    // An aggregate gives a row over none, and so does a group of everything.
    let everything = match own_words().find(|&i| is(i, &["GROUP"])) {
        Some(group) => {
            (group..arm).any(|i| is(i, &["GROUPING", "ROLLUP", "CUBE"]) || toks[i] == Tok::Punct('(') && toks.get(i + 1) == Some(&Tok::Punct(')')))
        }
        None => {
            own_words().any(|i| is(i, &["HAVING"]))
                || super::distinct_on::may_call_an_aggregate(&sql[spans[verb].start..spans[arm - 1].end])
        }
    };
    let from = own_words().find(|&i| is(i, &["FROM"]) && !is(i - 1, &["DISTINCT"]));
    let ends = |i: usize| {
        is(i, &["GROUP", "HAVING", "WINDOW", "ORDER", "LIMIT", "OFFSET", "FETCH", "FOR", "RETURNING"]) || is(i, &["ON"]) && is(i + 1, &["CONFLICT"])
    };
    let last = own_words().find(|&i| i > from.unwrap_or(verb) && ends(i)).unwrap_or(arm);
    // (The `WHERE` of an `ON CONFLICT` is not the query's.)
    let within = own_words().find(|&i| i > from.unwrap_or(verb) && i < last && is(i, &["WHERE"]));
    // A call in the condition is run for no row where the `FROM` has none.
    // (One in the `RETURNING` stands after it, and is run for what it gives.)
    let returned = own_words().any(|i| i < own && is(i, &["RETURNING"]));
    let in_condition = !returned && within.is_some_and(|w| own > w);
    if everything && !in_condition {
        return None;
    }
    let after = from.or(within)?;
    // (One that a key pins is asked for by the key: [`one_row`].)
    if in_condition && (own >= last || one_by_key(database, &sql[spans[verb].start..spans[arm - 1].end])) {
        return None;
    }
    let condition_end = spans[last - 1].end;
    let read = match within.filter(|_| in_condition) {
        Some(within) => spans[from?].start..spans[within - 1].end,
        None => spans[after].start..condition_end,
    };
    let text = &sql[read.clone()];
    if calls.iter().any(|c| c.start < read.end && read.start < c.end)
        || !super::functions::called_routines(database, text).is_empty()
        || super::replicated_values::calls_volatile(text)
    {
        return None;
    }
    let edits = match within {
        Some(within) => vec![(spans[within].end, " (".to_string()), (condition_end, "\n) AND FALSE ".to_string())],
        None => vec![(read.end, " WHERE FALSE ".to_string())],
    };
    Some(ForNoRow { asked: Some(format!("{with}SELECT 1 {text}\nLIMIT 1")), edits })
}

/// [`for_no_row`] of a query that a key pins to one row, which may not be
/// there.
fn one_row(database: &Arc<Database>, sql: &str, at: usize, calls: &[std::ops::Range<usize>]) -> Option<ForNoRow> {
    let (toks, spans) = tokens_spanned(sql);
    let Level { level, own, end } = level_around(&toks, &spans, at);
    let main = level.iter().copied().find(|&i| ["SELECT", "INSERT", "UPDATE", "DELETE"].iter().any(|w| is_kw(&toks[i], w)))?;
    let verb = verb_of(&toks, &level, main, own)?;
    let end = arm_end(&toks, &level, verb, end);
    // (`ON CONFLICT` is no end of a condition to `single_relation`.)
    if toks.iter().any(|t| is_kw(t, "WITH")) || toks[verb..end].iter().any(|t| ["ON", "HAVING"].iter().any(|w| is_kw(t, w))) {
        return None;
    }
    let start = spans[verb].start;
    let query = &sql[start..spans[end - 1].end];
    // An aggregate without a GROUP BY gives a row over none.
    if super::distinct_on::may_call_an_aggregate(query) || !one_by_key(database, query) {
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
    // (On a line of its own: a comment may end the condition.)
    let edits = vec![(condition.start, " (".to_string()), (condition.end, "\n) AND FALSE ".to_string())];
    Some(ForNoRow { asked: Some(asked), edits })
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
    let (catches, writes, _) = what_it_does(database, body, tx).await;
    catches && writes
}

/// Whether `body`, or what it calls, may do more than give a value: write, or
/// tell the client something. How often it is run then shows.
pub(crate) async fn may_act(database: &Arc<Database>, body: &str, tx: Option<TxId>) -> bool {
    let (_, writes, tells) = what_it_does(database, body, tx).await;
    writes || tells
}

/// Whether `body`, or what it calls, catches errors, writes, and tells.
async fn what_it_does(database: &Arc<Database>, body: &str, tx: Option<TxId>) -> (bool, bool, bool) {
    const WRITES: [&str; 11] =
        ["INSERT", "UPDATE", "DELETE", "MERGE", "EXECUTE", "TRUNCATE", "CREATE", "DROP", "ALTER", "CALL", "COPY"];
    const TELLS: [&str; 5] = ["NOTICE", "INFO", "WARNING", "LOG", "DEBUG"];
    let (mut catches, mut writes, mut tells) = (false, false, false);
    let mut read: Vec<String> = Vec::new();
    let mut bodies = vec![body.to_string()];
    while let Some(body) = bodies.pop() {
        {
            let (toks, _) = tokens_spanned(&body);
            catches |= toks.windows(2).any(|t| is_kw(&t[0], "EXCEPTION") && is_kw(&t[1], "WHEN"));
            writes |= toks.iter().any(|t| WRITES.iter().any(|w| is_kw(t, w)));
            tells |= toks.iter().any(|t| is_kw(t, "pg_notify") || is_kw(t, "NOTIFY"))
                || toks.windows(2).any(|t| is_kw(&t[0], "RAISE") && TELLS.iter().any(|w| is_kw(&t[1], w)));
        }
        if catches && writes && tells || read.len() > 64 {
            return (true, true, true);
        }
        for name in super::functions::called_routines(database, &body) {
            if read.contains(&name) {
                continue;
            }
            match super::functions::load(database, Some(&name), tx).await {
                Ok(found) => bodies.extend(found.into_iter().map(|r| r.body)),
                Err(_) => return (true, true, true),
            }
            read.push(name);
        }
    }
    (catches, writes, tells)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_query_around_a_call_is_found() {
        let sql = "SELECT (SELECT coalesce(f(1), 0)) FROM t LIMIT 0";
        let at = sql.find("f(1)").unwrap();
        assert_eq!(subquery_around(sql, at), sql.find("(SELECT"));
        assert_eq!(subquery_around(sql, sql.find("(SELECT").unwrap()), None);
        assert_eq!(subquery_around("SELECT (f(1)) LIMIT 0", 8), None);
    }
}
