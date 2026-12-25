//! `CREATE TEMP VIEW`, and a `CREATE VIEW` over a temporary table, which is
//! one too: a view only its session sees, gone when the session ends.
//!
//! The view itself is held in memory (`rql::temp_views`) under a real name
//! like a temporary table's, and the session lists it among its temporary
//! relations ([`sync`]), so its statements name it by that. Its `CREATE` is
//! the `CREATE VIEW` of that name from [`as_meant`] on: the paths of a view
//! know nothing of temporary ones.

use super::temp_tables::{self, OnCommit, TempTable};
use super::*;
use crate::core::rql::lock_set::{self, Tok, is_kw};
use crate::core::rql::temp_views;
use crate::core::sql_scan::{after_leading_comments, contains_ignore_ascii_case, starts_with_keyword};

type Refusal = (&'static str, String);

/// A notice's severity, code and message.
pub(super) type Notice = (&'static str, &'static str, String);

/// What a statement is, read for the session's temporary relations.
#[derive(Debug, PartialEq)]
pub(super) enum Meant {
    /// What it says.
    Itself,
    /// This text.
    Text(String),
    Refused(&'static str, String),
    /// Nothing is left to do, and this is the answer.
    Done(&'static str),
}

/// Lists the session's temporary views anew when one has changed since: by a
/// statement of its own, a `ROLLBACK`, or another session (a table under one
/// dropped with `CASCADE`). All that a session without any pays is one look.
pub(super) fn sync(database: &Database, state: &mut SessionState) {
    // (A table dropped by the statement before is told from the permanent one.)
    temp_tables::settle(database, state);
    let Some(hold) = state.temp_views.as_ref() else { return };
    // (They are of the database they were made in.)
    let here = hold.is_of(&database.views.temporary);
    let now = here.then(|| hold.changed());
    if state.temp_views_seen == Some(now) {
        return;
    }
    let real = if here { hold.listed(database, state.current_tx()) } else { Vec::new() };
    state.temp_tables.retain(|t| !t.view);
    let hidden = &state.temp_hidden;
    state.temp_tables.extend(real.into_iter().filter_map(|real| {
        let name = temp_views::shown_name(&real)?.to_string();
        if hidden.contains(&name.to_ascii_lowercase()) {
            return None;
        }
        Some(TempTable { name, real, on_commit: OnCommit::PreserveRows, view: true })
    }));
    state.temp_views_seen = Some(now);
    // What a statement was described with, when a name in it was another's.
    for info in state.statements.values_mut() {
        info.describe_cache.clear();
        info.text_slots = None;
        if let Some(told) = info.described.as_mut() {
            told.epoch = u64::MAX;
        }
    }
}

/// `sql`, a query or a write, with the session's temporary relations by their
/// real names, when it names a temporary view: the steps that look for views
/// come before the one that writes those of tables. `None` for any other.
pub(super) fn named(temps: &[TempTable], sql: &str) -> Option<String> {
    if !temps.iter().any(|t| t.view) {
        return None;
    }
    // (The statement in one of these is read when it runs.)
    let head = after_leading_comments(sql).trim_start();
    if ["PREPARE", "EXECUTE", "DEALLOCATE", "DECLARE", "FETCH", "MOVE", "CLOSE", "DO", "SET", "RESET", "SHOW"].iter().any(|w| starts_with_keyword(head, w)) {
        return None;
    }
    let spaced = match temps.iter().any(|t| t.view && t.name.contains(crate::core::sql_scan::SPACE_IN_NAME)) {
        true => crate::core::sql_scan::spaced_identifiers(sql),
        false => None,
    };
    let sql = spaced.as_deref().unwrap_or(sql);
    if !temps.iter().any(|t| t.view && contains_ignore_ascii_case(sql, t.name.as_bytes())) {
        return None;
    }
    temp_tables::rewrite(temps, sql)
}

/// `sql`, a query or a write, with the session's temporary tables that have a
/// permanent relation's name by their real ones: the steps before the one that
/// writes all of them look a relation's columns up by its name, and found the
/// permanent one's. `None` for any other.
pub(super) fn before_permanent(database: &Database, temps: &[TempTable], sql: &str) -> Option<String> {
    if temps.is_empty() {
        return None;
    }
    let head = after_leading_comments(sql).trim_start();
    if !head.starts_with('(') && !["SELECT", "WITH", "INSERT", "UPDATE", "DELETE", "MERGE"].iter().any(|w| starts_with_keyword(head, w)) {
        return None;
    }
    let hiding: Vec<TempTable> = temps
        .iter()
        .filter(|t| !t.view && contains_ignore_ascii_case(sql, t.name.as_bytes()))
        .filter(|t| temp_tables::hides_a_permanent(database, t))
        .cloned()
        .collect();
    temp_tables::rewrite(&hiding, sql)
}

/// `body`, a function's that a statement of the session calls, with the
/// session's temporary views by their real names; `None` when it names none.
/// They are before the permanent relations of their names there too, as in
/// PostgreSQL.
pub(crate) fn in_a_body(database: &Database, body: &str) -> Option<String> {
    let held = &database.views.temporary;
    if !held.any() {
        return None;
    }
    let own = crate::core::rql::own_temporaries::all()?;
    let views = own.iter().filter(|(_, real)| held.holds(real));
    let views: Vec<TempTable> = views
        .map(|(name, real)| TempTable { name: name.clone(), real: real.clone(), on_commit: OnCommit::PreserveRows, view: true })
        .collect();
    named(&views, body)
}

/// `text`, the query of a column's default or a `CHECK` with the bodies of the
/// functions it calls in it, with the session's temporary relations by their
/// real names, and whether a view is among them; `None` when it names none.
pub(crate) fn in_a_default(database: &Database, text: &str) -> Option<(String, bool)> {
    let own = crate::core::rql::own_temporaries::all().filter(|own| !own.is_empty())?;
    let held = &database.views.temporary;
    let temps: Vec<TempTable> = own
        .iter()
        .map(|(name, real)| TempTable { name: name.clone(), real: real.clone(), on_commit: OnCommit::PreserveRows, view: held.holds(real) })
        .collect();
    let named = temp_tables::rewrite(&temps, text)?;
    let views = temps.iter().any(|t| t.view && named.contains(&t.real));
    Some((named, views))
}

/// The refusal of `text`, of a `SECURITY DEFINER` body that runs as `role`,
/// for a temporary view it reads that neither that role nor a superuser made.
///
/// PostgreSQL reads it, and runs the functions its query calls as the owner of
/// the body: whoever may call the function chooses them. Its functions are
/// told apart from that by `SET search_path = public, pg_temp`, which reads
/// the permanent relation first (`rql::routine_settings::temporaries_last`).
pub(crate) async fn of_a_caller(
    database: &Arc<Database>,
    text: &str,
    role: &str,
    tx: Option<crate::core::mvcc::transaction::TxId>,
) -> Option<Refusal> {
    let held = &database.views.temporary;
    if !held.mentioned_in(text) {
        return None;
    }
    let rows = match crate::core::rql::privileges::load_shared(database, tx).await {
        Ok(rows) => rows,
        Err(e) => return Some(crate::core::rql::privileges::unreadable("privilege", &e.to_string())),
    };
    let own: Vec<String> = lock_set::named_words(text).into_iter().map(|w| w.name).filter(|name| held.holds(name)).collect();
    for real in own {
        let owner = crate::core::rql::privileges::owner_of(&rows, &real);
        let trusted = match owner {
            Some(owner) => owner == role || crate::auth::is_superuser(database, owner, tx).await,
            None => false,
        };
        if !trusted {
            let name = temp_views::shown_name(&real).unwrap_or(&real);
            return Some((
                "0A000",
                format!(
                    "a SECURITY DEFINER function does not read the temporary view \"{name}\" of its caller: \
                     drop the view, name the relation with its schema in the function, or give the function \
                     SET search_path = public, pg_temp"
                ),
            ));
        }
    }
    None
}

/// Holds the session's place among the temporary relations of `database`.
pub(super) fn make_room(database: &Database, state: &mut SessionState) {
    let hold = state.temp_views.take().filter(|hold| hold.is_of(&database.views.temporary));
    state.temp_views = Some(hold.unwrap_or_else(|| database.views.temporary.open(state.temp_session)));
    state.temp_views_seen = None;
}

/// What `stmt` means in this session: a view that is a temporary one, a
/// statement of an object `pg_temp` has none of, one that is not supported of
/// a temporary relation.
pub(super) fn as_meant(database: &Database, state: &mut SessionState, stmt: &str) -> Meant {
    state.temp_view_notices.clear();
    // (A block that failed answers nothing.)
    if state.transaction.as_ref().is_some_and(|t| t.failed) {
        return Meant::Itself;
    }
    let head = after_leading_comments(stmt).trim_start();
    if starts_with_keyword(head, "CREATE") {
        match create_of(&state.temp_tables, head) {
            None => {}
            Some(Err((code, message))) => return Meant::Refused(code, message),
            Some(Ok(create)) => {
                make_room(database, state);
                state.temp_view_notices = create.notices;
                let real = temp_views::real_name(state.temp_session, &create.name);
                return Meant::Text(create.before + &crate::core::rql::views::quote_ident(&real) + &create.after);
            }
        }
    }
    let mut notices = Vec::new();
    if let Some(meant) = of_none_made(&state.temp_tables, head, &mut notices) {
        state.temp_view_notices = notices;
        return meant;
    }
    if let Some((code, message)) = refusal(&state.temp_tables, head) {
        return Meant::Refused(code, message);
    }
    let meant = of_no_one(&state.temp_tables, head, &mut notices);
    state.temp_view_notices = notices;
    meant
}

/// Says what [`as_meant`] had to say of the statement that runs now.
pub(super) fn say(state: &mut SessionState) {
    for (severity, code, message) in std::mem::take(&mut state.temp_view_notices) {
        crate::core::notice::push(severity, code, message);
    }
}

/// The parts of a `CREATE VIEW` that makes a temporary one: its text before
/// and after the name.
#[derive(Debug, PartialEq)]
struct Create {
    name: String,
    before: String,
    after: String,
    notices: Vec<Notice>,
}

/// Whether `word` is the schema of the session's temporary relations.
fn is_own_schema(word: &str) -> bool {
    word == "pg_temp" || word == crate::core::rql::own_temporaries::SCHEMA
}

/// The temporary view that `stmt` makes; `None` when it makes none.
fn create_of(temps: &[TempTable], stmt: &str) -> Option<Result<Create, Refusal>> {
    if !stmt.split(|c: char| c.is_whitespace() || c == '"').filter(|w| !w.is_empty()).take(8).any(|w| w.eq_ignore_ascii_case("VIEW")) {
        return None;
    }
    let spaced = crate::core::sql_scan::spaced_identifiers(stmt);
    let stmt = spaced.as_deref().unwrap_or(stmt);
    let (toks, spans) = lock_set::tokens_spanned(stmt);
    let kw = |i: usize, w: &str| toks.get(i).is_some_and(|t| is_kw(t, w));
    let mut at = 1;
    let or_replace = kw(at, "OR") && kw(at + 1, "REPLACE");
    if or_replace {
        at += 2;
    }
    let mut notices = Vec::new();
    let mut temporary = false;
    let global = kw(at, "GLOBAL");
    if global || kw(at, "LOCAL") {
        if !(kw(at + 1, "TEMP") || kw(at + 1, "TEMPORARY")) {
            return None;
        }
        at += 1;
    }
    if kw(at, "TEMP") || kw(at, "TEMPORARY") {
        temporary = true;
        at += 1;
    }
    if temporary && kw(at, "MATERIALIZED") {
        return Some(Err(("42601", format!("syntax error at or near \"{}\"", &stmt[spans[at].clone()]))));
    }
    let recursive = kw(at, "RECURSIVE");
    if recursive {
        at += 1;
    }
    if !kw(at, "VIEW") {
        return None;
    }
    if global {
        notices.push(("WARNING", "01000", "GLOBAL is deprecated in temporary table creation".to_string()));
    }
    let word = |i: usize| match toks.get(i) {
        Some(Tok::Word { text, quoted }) => Some(lock_set::column_key(text, *quoted)),
        _ => None,
    };
    at += 1;
    let mut name = word(at)?;
    let mut schema = None;
    while toks.get(at + 1) == Some(&Tok::Punct('.')) {
        schema = Some(std::mem::replace(&mut name, word(at + 2)?));
        at += 2;
    }
    let own = schema.as_deref().is_some_and(is_own_schema);
    let rest = as_select(&toks, &spans, stmt, at + 1);
    let mut after = rest.clone();
    // (A recursive view's own name in its query is the query's.)
    let read: Vec<TempTable> = lasting(temps).into_iter().filter(|t| !(recursive && t.name == name)).collect();
    if let Some(read) = temp_tables::rewrite(&read, &rest) {
        if !temporary && !own {
            notices.push(("NOTICE", "00000", format!("view \"{name}\" will be a temporary view")));
        }
        temporary = true;
        after = read;
    }
    if !(temporary || own) {
        return None;
    }
    if schema.is_some() && !own {
        return Some(Err(("42P16", "cannot create temporary relation in non-temporary schema".to_string())));
    }
    let before = format!("CREATE {}{}VIEW ", if or_replace { "OR REPLACE " } else { "" }, if recursive { "RECURSIVE " } else { "" });
    Some(Ok(Create { name, before, after, notices }))
}

/// The text of `stmt` from the token `from` on, its query written as a
/// `SELECT` when it is a `TABLE t`, in which no relation would be read.
fn as_select(toks: &[Tok<'_>], spans: &[std::ops::Range<usize>], stmt: &str, from: usize) -> String {
    let Some(first) = spans.get(from) else { return String::new() };
    let query = lock_set::find_at_depth(toks, from..toks.len(), |i| is_kw(&toks[i], "AS")).map(|i| i + 1);
    match query.filter(|&i| toks.get(i).is_some_and(|t| is_kw(t, "TABLE"))) {
        Some(i) => format!(" {}SELECT * FROM{}", &stmt[first.start..spans[i].start], &stmt[spans[i].end..]),
        None => format!(" {}", &stmt[first.start..]),
    }
}

/// `temps` but the rows of a trigger, which no relation is kept over.
fn lasting(temps: &[TempTable]) -> Vec<TempTable> {
    temps.iter().filter(|t| t.on_commit != OnCommit::Transition).cloned().collect()
}

/// What a statement that drops, alters, switches or comments on a trigger or a
/// policy of a temporary relation is answered: none is made on one here, and
/// one that the permanent relation of the name has is not meant.
fn of_none_made(temps: &[TempTable], stmt: &str, notices: &mut Vec<Notice>) -> Option<Meant> {
    if temps.is_empty() || !["DROP", "ALTER", "COMMENT"].iter().any(|w| starts_with_keyword(stmt, w)) {
        return None;
    }
    let (toks, spans) = lock_set::tokens_spanned(stmt);
    let kw = |i: usize, w: &str| toks.get(i).is_some_and(|t| is_kw(t, w));
    let of = |at: usize| {
        let (_, first, next) = lock_set::relation_span_at(&toks, at)?;
        let one = temp_tables::meant_by(temps, &stmt[spans.get(first)?.start..spans.get(next.checked_sub(1)?)?.end])?;
        Some((one, next))
    };
    if kw(0, "ALTER") && kw(1, "TABLE") {
        let (one, next) = of(if kw(2, "IF") && kw(3, "EXISTS") { 4 } else { 2 })?;
        let next = if toks.get(next) == Some(&Tok::Punct('*')) { next + 1 } else { next };
        let at = match () {
            () if kw(next, "ENABLE") && (kw(next + 1, "ALWAYS") || kw(next + 1, "REPLICA")) => next + 2,
            () if kw(next, "ENABLE") || kw(next, "DISABLE") => next + 1,
            () => return None,
        };
        // (`ALL` and `USER` are those there are: none.)
        return match toks.get(at + 1) {
            Some(Tok::Word { text, quoted }) if kw(at, "TRIGGER") && !one.view && !kw(at + 1, "ALL") && !kw(at + 1, "USER") => {
                let name = lock_set::column_key(text, *quoted);
                Some(Meant::Refused("42704", format!("trigger \"{name}\" for table \"{}\" does not exist", one.name)))
            }
            _ => None,
        };
    }
    let at = if kw(0, "COMMENT") && kw(1, "ON") { 2 } else { 1 };
    let (noun, tag) = match () {
        () if kw(at, "TRIGGER") => ("trigger", "DROP TRIGGER"),
        () if kw(at, "POLICY") => ("policy", "DROP POLICY"),
        () => return None,
    };
    let if_exists = kw(0, "DROP") && kw(at + 1, "IF") && kw(at + 2, "EXISTS");
    let at = if if_exists { at + 3 } else { at + 1 };
    let Some(Tok::Word { text, quoted }) = toks.get(at) else { return None };
    if !kw(at + 1, "ON") {
        return None;
    }
    let (one, _) = of(at + 2)?;
    // (PostgreSQL asks this one for a table first: `refusal`.)
    if noun == "policy" && kw(0, "ALTER") && one.view {
        return None;
    }
    let (name, of) = (lock_set::column_key(text, *quoted), &one.name);
    if if_exists {
        notices.push(("NOTICE", "00000", format!("{noun} \"{name}\" for relation \"{of}\" does not exist, skipping")));
        return Some(Meant::Done(tag));
    }
    Some(Meant::Refused("42704", format!("{noun} \"{name}\" for table \"{of}\" does not exist")))
}

/// Why `stmt` cannot be run of the temporary relation it names. Of one that
/// is not known here by its own name, it was run of the permanent relation
/// that has it.
fn refusal(temps: &[TempTable], stmt: &str) -> Option<Refusal> {
    if temps.is_empty()
        || !["CREATE", "ALTER", "DROP", "REFRESH", "COMMENT", "GRANT", "REVOKE"].iter().any(|w| starts_with_keyword(stmt, w))
        || !temps.iter().any(|t| contains_ignore_ascii_case(stmt, t.name.as_bytes()))
    {
        return None;
    }
    let (toks, spans) = lock_set::tokens_spanned(stmt);
    let kw = |i: usize, w: &str| toks.get(i).is_some_and(|t| is_kw(t, w));
    let of = |span: &std::ops::Range<usize>| temp_tables::meant_by(temps, &stmt[span.clone()]);
    if let Some(refusal) = of_another_kind(temps, stmt, &toks, &spans) {
        return Some(refusal);
    }
    let altered = kw(0, "ALTER") && (kw(1, "TABLE") || kw(1, "VIEW"));
    if altered {
        let at = if kw(2, "IF") && kw(3, "EXISTS") { 4 } else { 2 };
        let (_, first, next) = lock_set::relation_span_at(&toks, at)?;
        of(&(spans.get(first)?.start..spans.get(next - 1)?.end))?;
        if kw(next, "SET") && kw(next + 1, "SCHEMA") {
            return Some(("0A000", "cannot move objects into or out of temporary schemas".to_string()));
        }
        return None;
    }
    if kw(0, "CREATE") && (kw(1, "INDEX") || (kw(1, "UNIQUE") && kw(2, "INDEX"))) {
        let (_, first, next) = lock_set::relation_span_at(&toks, *temp_tables::placed(&toks)?.first()?)?;
        let one = of(&(spans.get(first)?.start..spans.get(next - 1)?.end))?;
        return one.view.then(|| ("42809", format!("cannot create index on relation \"{}\"", one.name)));
    }
    let named = temp_tables::places_of_objects(&toks)?;
    let one = named.iter().find_map(|r| of(&(spans.get(r.start)?.start..spans.get(r.end.checked_sub(1)?)?.end)))?;
    let of_what = |w: &str| (1..6).any(|i| kw(i, w));
    let on = |what: &str| ("0A000", format!("{what} the temporary {} \"{}\" is not supported yet", if one.view { "view" } else { "table" }, one.name));
    if !(kw(0, "COMMENT") || kw(0, "GRANT") || kw(0, "REVOKE")) {
        if of_what("TRIGGER") {
            return Some(on("a trigger on"));
        }
        if of_what("POLICY") {
            return Some(if one.view { ("42809", format!("\"{}\" is not a table", one.name)) } else { on("a policy on") });
        }
        return None;
    }
    let what = if kw(0, "GRANT") { "GRANT on" } else { "REVOKE on" };
    (!one.view && !kw(0, "COMMENT")).then(|| on(what))
}

/// The refusal of a statement of views, or of tables, that names a temporary
/// relation of the other kind. A permanent one of its name is not meant.
fn of_another_kind(temps: &[TempTable], stmt: &str, toks: &[Tok<'_>], spans: &[std::ops::Range<usize>]) -> Option<Refusal> {
    let kw = |i: usize, w: &str| toks.get(i).is_some_and(|t| is_kw(t, w));
    let past_if_exists = |at: usize| if kw(at, "IF") && kw(at + 1, "EXISTS") { at + 2 } else { at };
    let materialized = |at: usize| kw(at, "MATERIALIZED") && kw(at + 1, "VIEW");
    let refreshed = kw(0, "REFRESH") && materialized(1);
    let (mut at, noun) = if kw(0, "DROP") || kw(0, "ALTER") {
        match () {
            () if kw(1, "VIEW") => (past_if_exists(2), "view"),
            () if materialized(1) => (past_if_exists(3), "materialized view"),
            () => return None,
        }
    } else if refreshed {
        (if kw(3, "CONCURRENTLY") { 4 } else { 3 }, "materialized view")
    } else if kw(0, "COMMENT") && kw(1, "ON") {
        match () {
            () if kw(2, "VIEW") => (3, "view"),
            () if kw(2, "TABLE") => (3, "table"),
            () if materialized(2) => (4, "materialized view"),
            () => return None,
        }
    } else {
        return None;
    };
    while let Some((_, first, next)) = lock_set::relation_span_at(toks, at) {
        let written = &stmt[spans.get(first)?.start..spans.get(next.checked_sub(1)?)?.end];
        // (The rows of a trigger are no relation of the catalogue.)
        if let Some(one) = temp_tables::meant_by(temps, written).filter(|t| t.on_commit != OnCommit::Transition)
            && noun != if one.view { "view" } else { "table" }
        {
            return Some(match (refreshed, one.view) {
                (true, true) => ("42809", format!("\"{}\" is not a table or materialized view", one.name)),
                (true, false) => ("0A000", format!("\"{}\" is not a materialized view", one.name)),
                _ => ("42809", format!("\"{}\" is not a {noun}", one.name)),
            });
        }
        if toks.get(next) != Some(&Tok::Punct(',')) {
            break;
        }
        at = next + 1;
    }
    None
}

/// `stmt` where it names a relation of `pg_temp` that is not there. Read
/// without its schema, it was the permanent one of the name: `DROP TABLE IF
/// EXISTS pg_temp.t` dropped `public.t`.
fn of_no_one(temps: &[TempTable], stmt: &str, notices: &mut Vec<Notice>) -> Meant {
    if !contains_ignore_ascii_case(stmt, b"pg_temp") {
        return Meant::Itself;
    }
    let (toks, spans) = lock_set::tokens_spanned(stmt);
    let kw = |i: usize, w: &str| toks.get(i).is_some_and(|t| is_kw(t, w));
    let missing = |first: usize, next: usize| -> Option<String> {
        let [Tok::Word { text, quoted }, Tok::Punct('.'), Tok::Word { text: name, quoted: name_quoted }] = toks.get(first..next)? else { return None };
        let name = lock_set::column_key(name, *name_quoted);
        let known = temps.iter().any(|t| t.name == name) || name.starts_with(crate::core::rql::cte::SESSION_TABLE_PREFIX);
        (is_own_schema(&lock_set::column_key(text, *quoted)) && !known).then_some(name)
    };
    if kw(0, "DROP") && (kw(1, "TABLE") || kw(1, "VIEW")) {
        let (tag, noun) = if kw(1, "TABLE") { ("DROP TABLE", "table") } else { ("DROP VIEW", "view") };
        let if_exists = kw(2, "IF") && kw(3, "EXISTS");
        let from = if if_exists { 4 } else { 2 };
        let mut kept: Vec<&str> = Vec::new();
        let mut gone = Vec::new();
        let mut at = from;
        let mut end = from;
        while let Some((_, first, next)) = lock_set::relation_span_at(&toks, at) {
            match missing(first, next) {
                Some(name) => gone.push(name),
                None => kept.push(&stmt[spans[first].start..spans[next - 1].end]),
            }
            end = next;
            if toks.get(next) != Some(&Tok::Punct(',')) {
                break;
            }
            at = next + 1;
        }
        let Some(first) = gone.first() else { return Meant::Itself };
        if !if_exists {
            return Meant::Refused("42P01", format!("{noun} \"{first}\" does not exist"));
        }
        for name in &gone {
            notices.push(("NOTICE", "00000", format!("{noun} \"{name}\" does not exist, skipping")));
        }
        if kept.is_empty() {
            return Meant::Done(tag);
        }
        let rest = spans.get(end).map_or("", |s| &stmt[s.start..]);
        return Meant::Text(format!("{tag} IF EXISTS {} {rest}", kept.join(", ")));
    }
    let mut places: Vec<(usize, usize)> = Vec::new();
    let mut name_at = |at: usize| places.extend(lock_set::relation_span_at(&toks, at).map(|(_, first, next)| (first, next)));
    if kw(0, "TRUNCATE") || kw(0, "LOCK") {
        name_at(if kw(1, "TABLE") { 2 } else { 1 });
    }
    if let Some(at) = temp_tables::placed(&toks) {
        at.into_iter().for_each(&mut name_at);
    }
    places.extend(temp_tables::places_of_objects(&toks).into_iter().flatten().map(|r| (r.start, r.end)));
    let mut missed = places.into_iter().find_map(|(first, next)| missing(first, next));
    if missed.is_none() {
        let read = lock_set::relation_references(stmt);
        missed = read.iter().find_map(|r| {
            let first = spans.iter().position(|s| s.start == r.span.start)?;
            let next = spans.iter().rposition(|s| s.end == r.span.end)? + 1;
            missing(first, next)
        });
    }
    match missed {
        // (`ALTER … IF EXISTS` says so and goes on.)
        Some(name) if kw(0, "ALTER") && kw(2, "IF") && kw(3, "EXISTS") => {
            notices.push(("NOTICE", "00000", format!("relation \"{name}\" does not exist, skipping")));
            Meant::Done(if kw(1, "VIEW") { "ALTER VIEW" } else { "ALTER TABLE" })
        }
        Some(name) => Meant::Refused("42P01", format!("relation \"pg_temp.{name}\" does not exist")),
        None => Meant::Itself,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temps() -> Vec<TempTable> {
        let one = |name: &str, view: bool| TempTable { name: name.into(), real: format!("__cte_tmp_1_{name}"), on_commit: OnCommit::PreserveRows, view };
        vec![one("t", false), one("v", true)]
    }

    #[test]
    fn a_view_that_is_temporary_is_told_from_one_that_is_kept() {
        let of = |sql: &str| {
            create_of(&temps(), sql).map(|made| made.map(|c| (c.name, format!("{}_{}", c.before, c.after), c.notices.len())).map_err(|(code, _)| code))
        };
        let made = |name: &str, text: &str, notices: usize| Some(Ok((name.to_string(), text.to_string(), notices)));
        for (sql, expected) in [
            ("CREATE VIEW x AS SELECT 1", None),
            ("CREATE VIEW x AS SELECT * FROM public.t", None),
            ("CREATE MATERIALIZED VIEW x AS SELECT * FROM t", None),
            ("CREATE TABLE view (a INT)", None),
            ("CREATE TEMP VIEW x AS SELECT 1", made("x", "CREATE VIEW _ AS SELECT 1", 0)),
            ("create or replace local temporary view X (a) as select 1", made("x", "CREATE OR REPLACE VIEW _ (a) as select 1", 0)),
            ("CREATE GLOBAL TEMP VIEW x AS SELECT 1", made("x", "CREATE VIEW _ AS SELECT 1", 1)),
            ("CREATE VIEW pg_temp.x AS SELECT 1", made("x", "CREATE VIEW _ AS SELECT 1", 0)),
            ("CREATE VIEW x AS SELECT a FROM t", made("x", "CREATE VIEW _ AS SELECT a FROM \"__cte_tmp_1_t\" AS t", 1)),
            ("CREATE VIEW x AS SELECT a FROM v WITH CHECK OPTION", made("x", "CREATE VIEW _ AS SELECT a FROM \"__cte_tmp_1_v\" AS v WITH CHECK OPTION", 1)),
            ("CREATE TEMP VIEW public.x AS SELECT 1", Some(Err("42P16"))),
            ("CREATE VIEW public.x AS SELECT a FROM t", Some(Err("42P16"))),
            ("CREATE TEMP MATERIALIZED VIEW x AS SELECT 1", Some(Err("42601"))),
        ] {
            assert_eq!(of(sql), expected, "{sql}");
        }
    }

    #[test]
    fn what_is_not_done_to_a_temporary_relation_is_refused() {
        for (sql, code) in [
            ("ALTER VIEW v SET SCHEMA public", Some("0A000")),
            ("ALTER VIEW v RENAME TO w", None),
            ("ALTER TABLE t RENAME TO w", None),
            ("ALTER TABLE public.t RENAME TO w", None),
            ("ALTER TABLE t RENAME COLUMN a TO b", None),
            ("GRANT SELECT ON t TO r", Some("0A000")),
            ("GRANT SELECT ON v TO r", None),
            ("REVOKE SELECT ON t FROM r", Some("0A000")),
            ("COMMENT ON TABLE t IS 'x'", None),
            ("COMMENT ON COLUMN t.a IS 'x'", None),
            ("COMMENT ON VIEW v IS 't'", None),
            ("COMMENT ON TABLE v IS 't'", Some("42809")),
            ("COMMENT ON VIEW t IS 'x'", Some("42809")),
            ("DROP VIEW t", Some("42809")),
            ("DROP VIEW IF EXISTS u, v, pg_temp.t CASCADE", Some("42809")),
            ("DROP VIEW v, public.t", None),
            ("DROP TABLE t", None),
            ("ALTER VIEW IF EXISTS t RENAME TO w", Some("42809")),
            ("ALTER VIEW public.t RENAME TO w", None),
            ("DROP MATERIALIZED VIEW IF EXISTS v", Some("42809")),
            ("REFRESH MATERIALIZED VIEW v", Some("42809")),
            ("REFRESH MATERIALIZED VIEW CONCURRENTLY t", Some("0A000")),
            ("REFRESH MATERIALIZED VIEW public.t", None),
            ("CREATE TRIGGER g INSTEAD OF INSERT ON v FOR EACH ROW EXECUTE FUNCTION f()", Some("0A000")),
            ("CREATE POLICY p ON v", Some("42809")),
            ("CREATE INDEX i ON v (a)", Some("42809")),
            ("CREATE INDEX i ON t (a)", None),
            ("CREATE TABLE u (t INT)", None),
        ] {
            assert_eq!(refusal(&temps(), sql).map(|(code, _)| code), code, "{sql}");
        }
    }

    #[test]
    fn a_temporary_relation_has_no_trigger_to_drop() {
        let of = |sql: &str| {
            let mut notices = Vec::new();
            let meant = of_none_made(&temps(), sql, &mut notices);
            (meant, notices.len())
        };
        for sql in [
            "DROP TRIGGER g ON t",
            "DROP TRIGGER g ON pg_temp.v CASCADE",
            "DROP POLICY p ON t",
            "ALTER TRIGGER g ON t RENAME TO h",
            "ALTER POLICY p ON t USING (true)",
            "COMMENT ON TRIGGER g ON t IS 'x'",
            "DROP TRIGGER g ON T",
            "ALTER TABLE t DISABLE TRIGGER g",
            "ALTER TABLE IF EXISTS ONLY t ENABLE ALWAYS TRIGGER g",
        ] {
            assert!(matches!(of(sql), (Some(Meant::Refused("42704", _)), 0)), "{sql}");
        }
        assert_eq!(of("DROP TRIGGER IF EXISTS g ON t"), (Some(Meant::Done("DROP TRIGGER")), 1));
        assert_eq!(of("DROP POLICY IF EXISTS p ON v"), (Some(Meant::Done("DROP POLICY")), 1));
        for sql in ["DROP TRIGGER g ON public.t", "DROP TRIGGER t ON x", "CREATE POLICY p ON t", "COMMENT ON TABLE t IS 'x'", "ALTER TABLE t RENAME TO g", "ALTER TABLE t DISABLE TRIGGER ALL", "ALTER POLICY p ON v USING (true)"] {
            assert_eq!(of(sql), (None, 0), "{sql}");
        }
    }

    #[test]
    fn a_relation_that_pg_temp_has_not_is_no_other() {
        let of = |sql: &str| {
            let mut notices = Vec::new();
            let meant = of_no_one(&temps(), sql, &mut notices);
            (meant, notices.len())
        };
        for sql in ["DROP TABLE pg_temp.t", "SELECT * FROM pg_temp.v", "SELECT 'pg_temp.x'", "SELECT * FROM x", "DROP VIEW x"] {
            assert_eq!(of(sql), (Meant::Itself, 0), "{sql}");
        }
        for sql in ["DROP TABLE pg_temp.x", "SELECT * FROM pg_temp.x", "INSERT INTO pg_temp.x VALUES (1)", "TRUNCATE pg_temp.x"] {
            assert!(matches!(of(sql), (Meant::Refused("42P01", _), 0)), "{sql}");
        }
        assert_eq!(of("DROP TABLE IF EXISTS pg_temp.x"), (Meant::Done("DROP TABLE"), 1));
        assert_eq!(of("DROP VIEW IF EXISTS pg_temp.x, y CASCADE"), (Meant::Text("DROP VIEW IF EXISTS y CASCADE".to_string()), 1));
    }

    #[test]
    fn only_what_names_a_view_is_written_anew() {
        let of = |sql: &str| named(&temps(), sql);
        assert_eq!(of("SELECT a FROM v").as_deref(), Some("SELECT a FROM \"__cte_tmp_1_v\" AS v"));
        assert_eq!(of("SELECT a FROM t"), None);
        assert_eq!(of("PREPARE q AS SELECT a FROM v"), None);
        assert_eq!(named(&temps()[..1], "SELECT a FROM v"), None);
    }
}
