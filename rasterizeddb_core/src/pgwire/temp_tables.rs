//! `CREATE TEMP TABLE`: a table only its session sees, gone when the session
//! ends.
//!
//! The table is a real one under a name of the statement temporaries'
//! prefix (`__cte_tmp_<session>_<name>`), which gives it memory-backed
//! storage, no placement, and reaping at a restart (`cte::TEMP_TABLE_PREFIX`).
//! The session keeps the names it made ([`TempTable`]) and writes each
//! reference to one as the real name before anything plans the statement: a
//! temporary table shadows a permanent one of its name, as `pg_temp` comes
//! first on PostgreSQL's search path. `ON COMMIT DELETE ROWS` and `ON COMMIT
//! DROP` act when the transaction that holds them ends; `DISCARD TEMP` and
//! `DISCARD ALL` drop them all.
//!
//! The session's temporary views are named here too (`temp_views`): what is
//! written of a reference to a table is written of one to a view.

use super::*;
use crate::core::rql::lock_set::{self, Tok};

/// What happens to a temporary table at the end of each transaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum OnCommit {
    PreserveRows,
    DeleteRows,
    Drop,
    /// None of the session's: the rows a trigger's `REFERENCING` names, while
    /// its function's body runs (`trigger_exec::transition_tables`).
    Transition,
}

/// One of the session's temporary tables.
#[derive(Debug, Clone)]
pub(crate) struct TempTable {
    /// The name the session writes (lowercased unless it was quoted).
    pub(super) name: String,
    /// The table's real name.
    pub(super) real: String,
    pub(super) on_commit: OnCommit,
    /// A view, which no table has the real name of (`temp_views`).
    pub(super) view: bool,
    /// Those of its name the open block dropped before it was made, oldest
    /// first: a rollback brings one of them back under the same real name.
    pub(super) before: Vec<Before>,
}

/// A temporary table whose name another was made under in the same block.
#[derive(Debug, Clone)]
pub(super) struct Before {
    /// Which it is of those under its real name (`Database::incarnation_of`).
    incarnation: u128,
    on_commit: OnCommit,
    /// The block that made the next one.
    block: TxId,
}

fn ident(word: &str) -> String {
    let w = word.trim();
    if w.starts_with('"') && w.ends_with('"') && w.len() >= 2 {
        w[1..w.len() - 1].replace("\"\"", "\"")
    } else {
        w.to_ascii_lowercase()
    }
}

/// An alias a reference can be written with that names `name` again: bare
/// when it is a plain lowercase identifier (this engine holds a quoted alias
/// to its quotes).
fn alias_of(name: &str) -> String {
    let plain = name.bytes().next().is_some_and(|b| b.is_ascii_lowercase() || b == b'_')
        && name.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_');
    if plain { name.to_string() } else { crate::core::rql::views::quote_ident(name) }
}

/// A parsed `CREATE TEMP TABLE`: its name, `IF NOT EXISTS`, `ON COMMIT`,
/// and the statement with `TEMP` and `ON COMMIT` taken out and `{}` where
/// the real name goes.
struct CreateTemp {
    name: String,
    if_not_exists: bool,
    on_commit: OnCommit,
    template: String,
}

/// `CREATE TABLE pg_temp.t` as the `CREATE TEMP TABLE t` it is: the schema
/// makes a table temporary without the word. (It made a permanent `t`.)
/// `None` for any other statement (a view's is `temp_views::as_meant`, a
/// sequence's `temp_sequences::rewrite`); an `UNLOGGED` one is refused.
pub(super) fn as_temporary(stmt: &str) -> Option<Result<String, (&'static str, String)>> {
    if !crate::core::sql_scan::starts_with_keyword(stmt.trim_start(), "CREATE")
        || !crate::core::sql_scan::contains_ignore_ascii_case(stmt, b"pg_temp")
    {
        return None;
    }
    let (toks, spans) = lock_set::tokens_spanned(stmt);
    let kw = |i: usize, w: &str| toks.get(i).is_some_and(|t| lock_set::is_kw(t, w));
    let mut at = 1;
    if kw(at, "GLOBAL") || kw(at, "LOCAL") {
        at += 1;
    }
    let temporary = kw(at, "TEMP") || kw(at, "TEMPORARY");
    let unlogged = kw(at, "UNLOGGED");
    if temporary || unlogged {
        at += 1;
    }
    if kw(at, "OR") && kw(at + 1, "REPLACE") {
        at += 2;
    }
    if !kw(at, "TABLE") {
        return None;
    }
    let table = at;
    at += 1;
    if kw(at, "IF") && kw(at + 1, "NOT") && kw(at + 2, "EXISTS") {
        at += 3;
    }
    let theirs = match toks.get(at)? {
        Tok::Word { text, quoted: true } => matches!(*text, "pg_temp" | crate::core::rql::own_temporaries::SCHEMA),
        Tok::Word { text, quoted: false } => {
            text.eq_ignore_ascii_case("pg_temp") || text.eq_ignore_ascii_case(crate::core::rql::own_temporaries::SCHEMA)
        }
        _ => false,
    };
    if !theirs || toks.get(at + 1) != Some(&Tok::Punct('.')) {
        return None;
    }
    if unlogged {
        return Some(Err(("42P16", "only temporary relations may be created in temporary schemas".to_string())));
    }
    let name = spans.get(at + 2)?.start;
    let (table, schema) = (spans[table].start, spans[at].start);
    let word = if temporary { "" } else { "TEMP " };
    Some(Ok(format!("{}{word}{}{}", &stmt[..table], &stmt[table..schema], &stmt[name..])))
}

fn parse_create_temp(stmt: &str) -> Option<Result<CreateTemp, (&'static str, String)>> {
    let text = stmt.trim().trim_end_matches(';').trim_end();
    if !crate::core::sql_scan::starts_with_keyword(text, "CREATE") {
        return None;
    }
    let words: Vec<&str> = text.split_whitespace().collect();
    let is = |i: usize, kw: &str| words.get(i).is_some_and(|w| w.eq_ignore_ascii_case(kw));
    if !is(0, "CREATE") {
        return None;
    }
    let mut i = 1;
    if is(i, "GLOBAL") || is(i, "LOCAL") {
        i += 1;
    }
    if !(is(i, "TEMP") || is(i, "TEMPORARY")) || !is(i + 1, "TABLE") {
        return None;
    }
    // The text after TABLE.
    let mut at = 0;
    for _ in 0..=(i + 1) {
        let rest = &text[at..];
        let start = rest.len() - rest.trim_start().len();
        let end = rest[start..].find(char::is_whitespace).map_or(rest.len(), |e| start + e);
        at += end;
    }
    let mut rest = text[at..].trim_start();
    let mut if_not_exists = false;
    if rest.len() >= 13 && rest[..13].eq_ignore_ascii_case("IF NOT EXISTS") {
        if_not_exists = true;
        rest = rest[13..].trim_start();
    }
    let name_end = if rest.starts_with('"') {
        crate::core::sql_scan::quoted_end(rest.as_bytes(), 0, b'"')
    } else {
        rest.find(|c: char| c.is_whitespace() || c == '(').unwrap_or(rest.len())
    };
    let written = &rest[..name_end];
    if written.contains('.') && !written.to_ascii_lowercase().starts_with("pg_temp.") {
        return Some(Err(("42P16", "cannot create temporary relation in non-temporary schema".to_string())));
    }
    let name = ident(crate::core::sql_scan::last_name_segment(written));
    let mut body = rest[name_end..].to_string();
    let mut on_commit = OnCommit::PreserveRows;
    if let Some(on) = crate::core::rql::join::find_keyword(&body, "ON", 0) {
        let after = body[on + 2..].trim_start();
        if after.len() >= 6 && after[..6].eq_ignore_ascii_case("COMMIT") {
            let tail = after[6..].trim_start();
            let upper = tail.to_ascii_uppercase();
            let (mode, len) = if upper.starts_with("PRESERVE ROWS") {
                (OnCommit::PreserveRows, 13)
            } else if upper.starts_with("DELETE ROWS") {
                (OnCommit::DeleteRows, 11)
            } else if upper.starts_with("DROP") {
                (OnCommit::Drop, 4)
            } else {
                return Some(Err(("42601", "ON COMMIT takes PRESERVE ROWS, DELETE ROWS or DROP".to_string())));
            };
            on_commit = mode;
            let clause_end = body.len() - tail.len() + len;
            body = format!("{} {}", body[..on].trim_end(), body[clause_end..].trim_start());
        }
    }
    let template = format!("CREATE TABLE {{}} {}", body.trim());
    Some(Ok(CreateTemp { name, if_not_exists, on_commit, template }))
}

/// The temporary table `stmt` names that the block has dropped: it is there
/// until the commit, and its rows were still read.
pub(super) fn names_dropped(temps: &[TempTable], stmt: &str, dropped: &[String]) -> Option<String> {
    let gone: Vec<&TempTable> = temps.iter().filter(|t| dropped.contains(&t.real)).collect();
    if gone.is_empty() {
        return None;
    }
    let written = rewrite(temps, stmt)?;
    let named = super::names_a_dropped_relation(&written, dropped)?;
    gone.iter().find(|t| t.real.eq_ignore_ascii_case(&named)).map(|t| t.name.clone())
}

/// Whether `temp` stands before a permanent relation of its name.
pub(super) fn hides_a_permanent(database: &Database, temp: &TempTable) -> bool {
    temp.on_commit != OnCommit::Transition && is_permanent(database, &temp.name)
}

fn is_permanent(database: &Database, name: &str) -> bool {
    database.schema_view(name).is_some() || database.names_a_view(name)
}

/// `text`, a query of a function whose `search_path` names `pg_temp` after
/// `public`, with each permanent relation it names by its schema: no temporary
/// one of the caller's is read for it then. `None` where it names none so.
pub(crate) fn permanent_first(database: &Database, text: &str) -> Option<String> {
    let (toks, spans) = lock_set::tokens_spanned(text);
    let items = with_items(text, &toks, &spans);
    let edits: Vec<(std::ops::Range<usize>, String)> = lock_set::relation_references(text)
        .into_iter()
        .filter(|r| lock_set::tokens_spanned(&text[r.span.clone()]).0.len() == 1)
        .filter(|r| !items.iter().any(|(name, within)| *name == r.name && within.contains(&r.span.start)))
        .filter(|r| is_permanent(database, &r.name))
        .map(|r| (r.span.start..r.span.start, "public.".to_string()))
        .collect();
    (!edits.is_empty()).then(|| crate::core::sql_scan::put_in(text, edits))
}

/// Forgets the temporary tables whose real table is gone (a rolled-back
/// create, a committed drop).
fn prune(database: &Database, state: &mut SessionState) {
    state.temp_tables.retain(|t| {
        let there = t.view || database.has_table(&t.real);
        if !there {
            crate::core::rql::sequence_catalog::forget_temporaries_of(database.id, &t.real);
        }
        there
    });
}

/// The session's temporary tables and sequences, for the catalogues `stmt`
/// may read (`rql::own_temporaries`); `None` where it can ask for none of
/// them. One that casts to `regclass` is told there are none, so another
/// session's is not taken for a table of its own.
pub(super) fn listed_to(database: &Database, state: &SessionState, stmt: &str) -> Option<crate::core::rql::own_temporaries::Own> {
    let sequences = super::temp_sequences::made(database, state.temp_session);
    // (Hidden from the body that runs, they are told to be none.)
    if state.temp_tables.is_empty()
        && sequences.is_empty()
        && state.temp_hidden.is_empty()
        && with_routines(database, state).is_none()
        && !crate::core::sql_scan::contains_ignore_ascii_case(stmt, b"regclass")
    {
        return None;
    }
    let own = state.temp_tables.iter().filter(|t| t.on_commit != OnCommit::Transition).chain(&sequences);
    Some(own.map(|t| (t.name.clone(), t.real.clone())).collect())
}

/// The session's temporary tables, each as the session writes it and by its
/// own name.
pub(super) fn names(temps: &[TempTable]) -> Vec<(String, String)> {
    temps.iter().map(|t| (t.name.clone(), t.real.clone())).collect()
}

/// [`rewrite`] of `sql` for the temporary tables `own`, each by the name its
/// session writes and its real one.
pub(crate) fn by_real_names(own: Vec<(String, String)>, sql: &str) -> Option<String> {
    let table = |(name, real): (String, String)| TempTable { name, real, on_commit: OnCommit::PreserveRows, view: false, before: Vec::new() };
    let temps: Vec<TempTable> = own.into_iter().map(table).collect();
    rewrite(&temps, sql)
}

/// `sql` with what `pg_temp.` says written so that the rest of the engine, for
/// which every schema is one, reads it: `CREATE TABLE pg_temp.t` as `CREATE
/// TEMP TABLE t`, and a `pg_temp.t` the session does not have as a name no
/// table has. It was the permanent table `t`: a `DROP TABLE IF EXISTS
/// pg_temp.t` ahead of a `CREATE TEMP TABLE t` dropped it.
pub(super) fn of_pg_temp(database: &Database, state: &SessionState, sql: &str) -> Option<String> {
    if !crate::core::sql_scan::contains_ignore_ascii_case(sql, b"pg_temp") {
        return None;
    }
    if let Some((table, schema)) = lock_set::pg_temp_create(sql) {
        let verb = sql[..table].len() - "TABLE".len();
        return Some(format!("{}TEMP {}{}{}", &sql[..verb], &sql[verb..table], &sql[table..schema.start], &sql[schema.end..]));
    }
    let named = with_temporary_routines(database, state, sql);
    let sql = named.as_deref().unwrap_or(sql);
    let (toks, spans) = lock_set::tokens_spanned(sql);
    let mut edits = Vec::new();
    for (i, tok) in toks.iter().enumerate() {
        if !lock_set::is_kw(tok, "pg_temp") || toks.get(i + 1) != Some(&Tok::Punct('.')) || !matches!(toks.get(i + 2), Some(Tok::Word { .. })) {
            continue;
        }
        // A function's name, but for the table of an `INSERT INTO t (…)`.
        if toks.get(i + 3) == Some(&Tok::Punct('(')) && !(i > 0 && lock_set::is_kw(&toks[i - 1], "INTO")) {
            continue;
        }
        // What a `CREATE TEMP TABLE pg_temp.t` makes.
        if lock_set::is_kw(&toks[0], "CREATE") && ["TABLE", "VIEW", "EXISTS"].iter().any(|w| i > 0 && lock_set::is_kw(&toks[i - 1], w)) {
            continue;
        }
        let name = ident(&sql[spans[i + 2].clone()]);
        if state.temp_tables.iter().any(|t| t.name == name) || database.relation(&name).is_none() {
            continue;
        }
        let none = format!("{}{:016x}_{name}", crate::core::rql::cte::SESSION_TABLE_PREFIX, state.temp_session);
        edits.push((spans[i].start..spans[i + 2].end, crate::core::rql::views::quote_ident(&none)));
    }
    written_with(sql, edits).or(named)
}

/// `sql` with each routine of `pg_temp` by the name it is kept under, which no
/// other session's is: `CREATE FUNCTION pg_temp.f()` made one that every
/// session called and that stayed. A bare `f()` does not find it, as
/// PostgreSQL looks for no function there.
pub(super) fn with_temporary_routines(database: &Database, state: &SessionState, sql: &str) -> Option<String> {
    routines_named(database, state.temp_session, sql, false)
}

/// The session's number, when it has functions in `pg_temp`.
pub(super) fn with_routines(database: &Database, state: &SessionState) -> Option<u64> {
    database.functions.any_of_session(state.temp_session).then_some(state.temp_session)
}

/// [`with_temporary_routines`] of the body of the routine `of`: the functions
/// are its own session's when it is in `pg_temp` itself, else those of the
/// session that calls it. Without any, a name no function has.
pub(crate) fn with_own_routines(database: &Database, of: &str, body: &str) -> Option<String> {
    use crate::core::rql::{own_temporaries, temp_views};
    let session = temp_views::session_of(of).or_else(own_temporaries::session).unwrap_or_default();
    routines_named(database, session, body, true)
}

/// `every`: one that is not there too.
fn routines_named(database: &Database, session: u64, sql: &str, every: bool) -> Option<String> {
    if !crate::core::sql_scan::contains_ignore_ascii_case(sql, b"pg_temp") {
        return None;
    }
    let (toks, spans) = lock_set::tokens_spanned(sql);
    let kw = |i: usize, words: &[&str]| toks.get(i).is_some_and(|t| words.iter().any(|w| lock_set::is_kw(t, w)));
    const KINDS: &[&str] = &["FUNCTION", "PROCEDURE", "ROUTINE"];
    const TABLES: &[&str] = &["INTO", "TABLE", "VIEW", "EXISTS", "REFERENCES", "COPY", "ANALYZE", "VACUUM"];
    let mut edits = Vec::new();
    for i in 0..toks.len() {
        if !kw(i, &["pg_temp"]) || toks.get(i + 1) != Some(&Tok::Punct('.')) || !matches!(toks.get(i + 2), Some(Tok::Word { .. })) {
            continue;
        }
        let name = ident(&sql[spans[i + 2].clone()]);
        let real = crate::core::rql::temp_views::real_name(session, &name);
        let of_a_routine = i > 0 && kw(i - 1, KINDS) || i > 2 && kw(i - 1, &["EXISTS"]) && kw(i - 3, KINDS);
        // (`INSERT INTO pg_temp.t (a)` calls nothing; and one that is not there
        // is not the permanent one.)
        let of_an_index = i > 0 && kw(i - 1, &["ON"]) && (0..i).any(|k| kw(k, &["INDEX"]));
        let called = toks.get(i + 3) == Some(&Tok::Punct('('))
            && !(i > 0 && kw(i - 1, TABLES) || of_an_index)
            && (every || database.functions.may_hold(&real) || database.functions.may_hold(&name));
        if of_a_routine || called {
            edits.push((spans[i].start..spans[i + 2].end, crate::core::rql::views::quote_ident(&real)));
        }
    }
    (!edits.is_empty()).then(|| crate::core::sql_scan::put_in(sql, edits))
}

/// The routines `session` made in `pg_temp`, gone with it.
pub(super) async fn drop_routines(database: &Arc<Database>, session: u64) {
    drop_named(database, database.functions.beginning_with(&crate::core::rql::temp_views::real_name(session, ""))).await;
}

/// Those of the sessions a server that was killed had: this one has none yet.
/// Left where other nodes have this one's writes, whose sessions they may be
/// of.
pub(crate) async fn drop_left_routines(database: &Arc<Database>) {
    use crate::core::rql::{functions, temp_views};
    #[cfg(feature = "sharding_raft")]
    if crate::core::shard::capture::active() {
        return;
    }
    if !database.has_table(functions::FUNCTION_TABLE) || database.replication.is_active() {
        return;
    }
    let mut left: Vec<String> = functions::load(database, None, None).await.unwrap_or_default().into_iter().map(|r| r.name).collect();
    left.retain(|name| temp_views::session_of(name).is_some());
    left.sort();
    left.dedup();
    drop_named(database, left).await;
}

async fn drop_named(database: &Arc<Database>, names: Vec<String>) {
    use crate::core::rql::{functions, routine_rights};
    for name in names {
        let found = functions::load(database, Some(&name), None).await.unwrap_or_default();
        for (n, routine) in found.iter().enumerate() {
            let gone = match functions::remove(database, routine, None).await {
                Ok(()) => routine_rights::forget(database, routine, n + 1 == found.len(), None).await,
                Err(e) => Err(e),
            };
            if let Err(e) = gone {
                log::warn!("a temporary function of a session that ended is still there: {e}");
            }
        }
    }
}

/// Whether `stmt` is a `CREATE TEMP TABLE`, or one the schema makes temporary
/// ([`handle_create`]).
pub(super) fn is_create(stmt: &str) -> bool {
    parse_create_temp(stmt).is_some() || as_temporary(stmt).is_some()
}

/// Handles `CREATE TEMP TABLE`; `Ok(false)` for any other statement.
pub(super) fn handle_create<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    stmt: &str,
) -> super::OnTheHeap<impl std::future::Future<Output = io::Result<bool>>>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    Box::pin(run_create(database, state, stream, stmt))
}

/// [`handle_create`]'s work.
async fn run_create<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    stmt: &str,
) -> io::Result<bool>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    // (Read already where a client wrote it; a body's statement was not.)
    let named = match as_temporary(stmt) {
        Some(Err((code, message))) => {
            fail_statement(state, stream, code, &message).await?;
            return Ok(true);
        }
        Some(Ok(text)) => Some(text),
        None => None,
    };
    let Some(parsed) = parse_create_temp(named.as_deref().unwrap_or(stmt)) else {
        return Ok(false);
    };
    let create = match parsed {
        Ok(create) => create,
        Err((code, message)) => {
            fail_statement(state, stream, code, &message).await?;
            return Ok(true);
        }
    };
    let read_only = state.transaction.as_ref().map(|t| t.read_only).unwrap_or(state.default_read_only);
    if read_only {
        // PostgreSQL lets a read-only transaction create a temporary table.
    }
    // (In a block, what is not there may be back at its rollback.)
    if state.transaction.is_none() {
        prune(database, state);
    }
    // (One this block has dropped is there until its commit.)
    let dropped = state.transaction.as_ref().map_or_else(Vec::new, |t| database.block_drops_pending(t.id));
    let sequences = super::temp_sequences::made(database, state.temp_session);
    if sequences.iter().any(|s| s.name == create.name) || state.temp_tables.iter().any(|t| t.name == create.name && t.on_commit != OnCommit::Transition && database.has_table(&t.real) && !dropped.contains(&t.real)) {
        if create.if_not_exists {
            crate::core::notice::push("NOTICE", "42P07", format!("relation \"{}\" already exists, skipping", create.name));
            send_command_complete(stream, "CREATE TABLE").await?;
        } else {
            fail_statement(state, stream, "42P07", &format!("relation \"{}\" already exists", create.name)).await?;
        }
        return Ok(true);
    }
    let real = format!("{}{:016x}_{}", crate::core::rql::cte::SESSION_TABLE_PREFIX, state.temp_session, create.name);
    let sql = create.template.replacen("{}", &crate::core::rql::views::quote_ident(&real), 1);
    // A `… AS` reads its query's relations: with the role's privileges, asked
    // here since the statement path asks no internal DDL for them.
    let over_bodies = with_bodies_over(database, state, &sql).await;
    let sql = over_bodies.unwrap_or(sql);
    let sql = match with_references(database, &state.temp_tables, &create.name, &real, &sql) {
        Ok(named) => named.unwrap_or(sql),
        Err((code, message)) => {
            fail_statement(state, stream, code, &message).await?;
            return Ok(true);
        }
    };
    if super::policy_paths::held_role(state)
        && let Some(ctas) = crate::core::rql::ctas::parse(&sql)
    {
        let query = rewrite(&state.temp_tables, &ctas.query).unwrap_or(ctas.query);
        if let Some((code, message)) = super::privilege_statements::check(database, state, &query).await {
            fail_statement(state, stream, code, &message).await?;
            return Ok(true);
        }
    }
    let before = match state.transaction.as_ref().map(|t| t.id) {
        Some(block) => state.temp_dropped.iter().chain(&state.temp_tables).find(|t| t.real == real && dropped.contains(&t.real)).map(|was| {
            let one = Before { incarnation: database.incarnation_of(&real), on_commit: was.on_commit, block };
            was.before.iter().cloned().chain([one]).collect()
        }),
        None => None,
    };
    // What numbered the one this block has dropped is there again with it.
    if let Some(tx) = state.current_tx() {
        for name in crate::core::rql::sequence_catalog::temporaries_of(database.id, &real) {
            if let Err(e) = crate::core::rql::sequence_catalog::drop_in(database, &name, tx).await {
                fail_statement(state, stream, sqlstate_for(&e), &e).await?;
                return Ok(true);
            }
        }
    }
    let ran = crate::core::rql::cte::allowing_temporaries(super::view_statements::run_ddl_as_caller(database, state, &sql)).await?;
    match ran {
        Ok(tag) => {
            state.temp_tables.retain(|t| t.real != real);
            state.temp_dropped.retain(|t| t.real != real);
            // (What was said of one of the name before is not of this one.)
            database.views.temporary.forget_table(database, &real, state.current_tx());
            state.temp_tables.push(TempTable { name: create.name, real, on_commit: create.on_commit, view: false, before: before.unwrap_or_default() });
            let tag = if tag.starts_with("SELECT") { tag } else { "CREATE TABLE".to_string() };
            send_command_complete(stream, &tag).await?;
        }
        Err(e) => {
            let e = e.replace(&format!("\"{real}\""), &format!("\"{}\"", "<temporary>"));
            fail_statement(state, stream, sqlstate_for(&e), &e).await?;
        }
    }
    Ok(true)
}

const TEMPORARY_TO_PERMANENT: &str = "constraints on temporary tables may reference only temporary tables";

/// Each relation a `REFERENCES` of `sql` names, and where.
fn referenced(sql: &str) -> Vec<(String, std::ops::Range<usize>)> {
    if !crate::core::sql_scan::contains_ignore_ascii_case(sql, b"references") {
        return Vec::new();
    }
    let (toks, spans) = lock_set::tokens_spanned(sql);
    let places = (0..toks.len()).filter(|&i| lock_set::is_kw(&toks[i], "REFERENCES")).filter_map(|i| lock_set::relation_span_at(&toks, i + 1));
    places.map(|(name, first, next)| (name, spans[first].start..spans[next - 1].end)).collect()
}

/// `sql`, which makes the temporary table `name` as `real`, with the tables
/// its foreign keys reference by their real names; the refusal of one to a
/// permanent table.
fn with_references(database: &Database, temps: &[TempTable], name: &str, real: &str, sql: &str) -> Result<Option<String>, (&'static str, String)> {
    let mut edits = Vec::new();
    for (to, place) in referenced(sql) {
        let written = &sql[place.clone()];
        let own = to == name && !written.contains('.');
        let meant = if own { Some(real) } else { meant_by(temps, written).map(|t| t.real.as_str()) };
        match meant {
            Some(meant) => edits.push((place, crate::core::rql::views::quote_ident(meant))),
            None if to != real && database.has_table(&to) => return Err(("42P16", TEMPORARY_TO_PERMANENT.to_string())),
            None => {}
        }
    }
    Ok(written_with(sql, edits))
}

/// The refusal of a foreign key between a temporary table and a permanent one
/// in a `CREATE TABLE` or an `ALTER TABLE`.
pub(super) fn mixed_reference(database: &Database, temps: &[TempTable], sql: &str) -> Option<&'static str> {
    if temps.is_empty() {
        return None;
    }
    let referenced = referenced(sql);
    if referenced.is_empty() {
        return None;
    }
    let (toks, spans) = lock_set::tokens_spanned(sql);
    let kw = |i: usize, w: &str| toks.get(i).is_some_and(|t| lock_set::is_kw(t, w));
    let temporary = if kw(0, "ALTER") && kw(1, "TABLE") {
        let (_, first, next) = lock_set::relation_span_at(&toks, if kw(2, "IF") { 4 } else { 2 })?;
        meant_by(temps, &sql[spans[first].start..spans[next - 1].end]).is_some()
    } else if kw(0, "CREATE") && (kw(1, "TABLE") || kw(1, "UNLOGGED")) {
        false
    } else {
        return None;
    };
    referenced.iter().find_map(|(name, place)| match meant_by(temps, &sql[place.clone()]) {
        Some(_) if !temporary => Some("constraints on permanent tables may reference only permanent tables"),
        None if temporary && database.has_table(name) => Some(TEMPORARY_TO_PERMANENT),
        _ => None,
    })
}

/// The place among the tokens of `sql` of each relation the statements that
/// name theirs by position name: `COPY t`, `EXPORT CRDB FROM t INTO p`,
/// `IMPORT CRDB INTO t FROM p`, `ALTER TABLE t`, `CREATE INDEX … ON t`, and
/// what a foreign key of those two `REFERENCES` or an `ALTER` attaches.
/// `None` for any other.
pub(super) fn placed(toks: &[Tok<'_>]) -> Option<Vec<usize>> {
    let kw = |i: usize, w: &str| toks.get(i).is_some_and(|t| lock_set::is_kw(t, w));
    let after = |w: &str, from: usize| (from..toks.len()).find(|&i| kw(i, w)).map(|i| i + 1);
    let first = if kw(0, "COPY") {
        // `COPY (query) TO` reads its relations as any query does.
        return (toks.get(1) != Some(&Tok::Punct('('))).then(|| vec![1]);
    } else if (kw(0, "EXPORT") || kw(0, "IMPORT")) && kw(1, "CRDB") {
        let (from, to) = if kw(0, "EXPORT") { ("FROM", "INTO") } else { ("INTO", "FROM") };
        let target = kw(2, from).then_some(3)?;
        let (_, _, next) = lock_set::relation_span_at(toks, target)?;
        return Some(if kw(next, to) { vec![target, next + 1] } else { vec![target] });
    } else if kw(0, "ALTER") && kw(1, "TABLE") {
        if kw(2, "IF") && kw(3, "EXISTS") { 4 } else { 2 }
    } else if kw(0, "CREATE") && (kw(1, "INDEX") || (kw(1, "UNIQUE") && kw(2, "INDEX"))) {
        after("ON", 2)?
    } else {
        return None;
    };
    let mut out = vec![first];
    let mut from = first;
    while let Some(at) = after("REFERENCES", from) {
        out.push(at);
        from = at;
    }
    // `ATTACH PARTITION t`, `DETACH PARTITION t`.
    if let Some((_, _, next)) = lock_set::relation_span_at(toks, first)
        && (kw(next, "ATTACH") || kw(next, "DETACH"))
        && kw(next + 1, "PARTITION")
    {
        out.push(next + 2);
    }
    Some(out)
}

/// The new name of an `ALTER TABLE t RENAME TO u` whose `RENAME` is the token
/// `at`, and where it is written.
fn renamed_to(sql: &str, toks: &[Tok<'_>], spans: &[std::ops::Range<usize>], at: usize) -> Option<(std::ops::Range<usize>, String)> {
    let kw = |i: usize, w: &str| toks.get(i).is_some_and(|t| lock_set::is_kw(t, w));
    if !(kw(0, "ALTER") && kw(at, "RENAME") && kw(at + 1, "TO")) || !matches!(toks.get(at + 2), Some(Tok::Word { .. })) {
        return None;
    }
    let span = spans.get(at + 2)?.clone();
    let name = ident(&sql[span.clone()]);
    Some((span, name))
}

/// The real name `new` has in the session whose table `name` is `real`.
fn beside(real: &str, name: &str, new: &str) -> Option<String> {
    real.strip_suffix(name).map(|session| format!("{session}{new}"))
}

/// A temporary table renamed is known by its new name. The old name is kept
/// until the block ends: its rollback brings the table back under it.
pub(super) fn follow_rename(database: &Database, state: &mut SessionState, ddl: &crate::core::rql::views::TableDdl) {
    let crate::core::rql::views::TableDdl::Alter { name, rename_to: Some(to) } = ddl else { return };
    let Some(was) = state.temp_tables.iter().find(|t| t.real == *name) else { return };
    let Some(new) = was.real.strip_suffix(was.name.as_str()).and_then(|session| to.strip_prefix(session)) else { return };
    if !database.has_table(to) || state.temp_tables.iter().any(|t| t.real == *to) {
        return;
    }
    let renamed = TempTable { name: new.to_string(), real: to.clone(), on_commit: was.on_commit, view: was.view, before: was.before.clone() };
    database.views.temporary.rename_table(database, name, to, state.current_tx());
    state.temp_tables.push(renamed);
}

/// The tokens that name each relation in a statement about relations as
/// objects: `DROP VIEW v, w`, `ALTER VIEW v`, `COMMENT ON VIEW v`, `COMMENT ON
/// COLUMN v.c`, `GRANT … ON v, w TO …`, `REVOKE`, and a trigger's or a
/// policy's `… ON v`. `None` for any other.
pub(super) fn places_of_objects(toks: &[Tok<'_>]) -> Option<Vec<std::ops::Range<usize>>> {
    let kw = |i: usize, w: &str| toks.get(i).is_some_and(|t| lock_set::is_kw(t, w));
    let one = |at: usize| lock_set::relation_span_at(toks, at).map(|(_, first, next)| first..next);
    let list = |mut at: usize| {
        let mut out = Vec::new();
        while let Some(name) = one(at) {
            at = name.end + 1;
            out.push(name);
            if toks.get(at - 1) != Some(&Tok::Punct(',')) {
                break;
            }
        }
        out
    };
    let on = |from: usize| (from..toks.len()).find(|&i| kw(i, "ON")).map(|i| i + 1);
    if (kw(0, "DROP") || kw(0, "ALTER")) && kw(1, "VIEW") {
        let at = if kw(2, "IF") && kw(3, "EXISTS") { 4 } else { 2 };
        return Some(if kw(0, "DROP") { list(at) } else { one(at).into_iter().collect() });
    }
    if kw(0, "COMMENT") && kw(1, "ON") {
        if kw(2, "VIEW") || kw(2, "TABLE") {
            return Some(one(3).into_iter().collect());
        }
        if kw(2, "CONSTRAINT") || kw(2, "TRIGGER") || kw(2, "POLICY") {
            // `ON DOMAIN d` has one name more, and no table.
            let at = on(3)?;
            let domain = kw(at, "DOMAIN") && !kw(at + 1, "IS");
            return (!domain).then(|| one(at).into_iter().collect());
        }
        // (The last of the names is the column's.)
        let named = if kw(2, "COLUMN") { one(3)? } else { return None };
        return (named.len() >= 3).then(|| vec![named.start..named.end - 2]);
    }
    if kw(0, "GRANT") || kw(0, "REVOKE") {
        let mut at = on(1)?;
        if kw(at, "TABLE") {
            at += 1;
        } else if toks.get(at + 1).is_some_and(|t| matches!(t, Tok::Word { .. }) && !(lock_set::is_kw(t, "TO") || lock_set::is_kw(t, "FROM"))) {
            // `ON SCHEMA s`, `ON ALL TABLES IN SCHEMA s`.
            return None;
        }
        return Some(list(at));
    }
    let what = (1..5).find(|&i| kw(i, "TRIGGER") || kw(i, "POLICY"))?;
    let made = kw(0, "CREATE") && (what == 1 || kw(1, "OR") || kw(1, "CONSTRAINT"));
    let changed = (kw(0, "DROP") || kw(0, "ALTER")) && what == 1;
    if !(made || changed) {
        return None;
    }
    one(on(what + 1)?).map(|name| vec![name])
}

/// The one of `temps` that `written`, a relation's name in a statement,
/// means: by its name, or as `pg_temp`'s. `public.t` is the permanent table.
pub(super) fn meant_by<'t>(temps: &'t [TempTable], written: &str) -> Option<&'t TempTable> {
    // (`DROP VIEW V` comes as it was written.)
    let written = crate::core::sql_scan::fold_unquoted_identifiers(written);
    let (toks, _) = lock_set::tokens_spanned(&written);
    let (name, first, next) = lock_set::relation_span_at(&toks, 0)?;
    if next - first > 1 && !is_own_schema(toks.get(first)?) {
        return None;
    }
    temps.iter().find(|t| t.name == name)
}

/// Whether `word` is the schema of the session's own.
pub(super) fn is_own_schema(word: &Tok<'_>) -> bool {
    let Tok::Word { text, quoted } = word else { return false };
    let name = lock_set::column_key(text, *quoted);
    name == "pg_temp" || name == crate::core::rql::own_temporaries::SCHEMA
}

/// The queries of a `WITH` in `sql`: each its name, and where in `sql` a
/// relation of that name is it, and no table. In `WITH t AS (SELECT * FROM t)
/// SELECT * FROM t` the first is the table.
fn with_items(sql: &str, toks: &[Tok<'_>], spans: &[std::ops::Range<usize>]) -> Vec<(String, std::ops::Range<usize>)> {
    let mut out = Vec::new();
    let kw = |i: usize, w: &str| toks.get(i).is_some_and(|t| lock_set::is_kw(t, w));
    // `CREATE RECURSIVE VIEW v (a) AS q`: `v` in `q` is `q`. (The view may have
    // the name it is kept under by now.)
    if kw(0, "CREATE")
        && let Some(view) = (1..toks.len().min(6)).find(|&i| kw(i, "RECURSIVE") && kw(i + 1, "VIEW")).map(|i| i + 2)
        && let Some((_, _, next)) = lock_set::relation_span_at(toks, view)
        && let Some(Tok::Word { text, quoted }) = toks.get(next - 1)
        && let Some(after) = spans.get(next)
    {
        let name = lock_set::column_key(text, *quoted);
        let name = crate::core::rql::temp_views::shown_name(&name).map(str::to_string).unwrap_or(name);
        out.push((name, after.start..sql.len()));
    }
    if !crate::core::sql_scan::contains_ignore_ascii_case(sql, b"with") {
        return out;
    }
    let punct = |i: usize, c: char| toks.get(i) == Some(&Tok::Punct(c));
    // The name of the item at `at` and where its query's parentheses open.
    let item = |mut at: usize| {
        let Some(Tok::Word { text, quoted }) = toks.get(at) else { return None };
        let name = lock_set::column_key(text, *quoted);
        at += 1;
        if punct(at, '(') {
            at = lock_set::past_parens(toks, at);
        }
        if !kw(at, "AS") {
            return None;
        }
        at += 1;
        while kw(at, "NOT") || kw(at, "MATERIALIZED") {
            at += 1;
        }
        punct(at, '(').then_some((name, at))
    };
    for with in (0..toks.len()).filter(|&i| kw(i, "WITH")) {
        let recursive = kw(with + 1, "RECURSIVE");
        let mut next = item(if recursive { with + 2 } else { with + 1 });
        if next.is_none() {
            continue;
        }
        // The statement ends with the parentheses it stands in.
        let mut depth = 0usize;
        let end = (with..toks.len()).find(|&i| {
            match toks[i] {
                Tok::Punct('(') => depth += 1,
                Tok::Punct(')') if depth == 0 => return true,
                Tok::Punct(')') => depth -= 1,
                _ => {}
            }
            false
        });
        let end = end.map_or(sql.len(), |i| spans.get(i).map_or(sql.len(), |s| s.start));
        while let Some((name, open)) = next {
            let past = lock_set::past_parens(toks, open);
            let from = if recursive { with } else { past };
            out.push((name, spans.get(from).map_or(end, |s| s.start)..end));
            // (`SEARCH … SET a`, `CYCLE …` may stand between two of them.)
            next = (past..toks.len())
                .take_while(|&i| !(punct(i, '(') || ["SELECT", "INSERT", "UPDATE", "DELETE", "MERGE", "VALUES", "TABLE"].iter().any(|w| kw(i, w))))
                .filter(|&i| punct(i, ','))
                .find_map(|i| item(i + 1));
        }
    }
    out
}

/// [`rewrite`] of a statement that changes or drops a table; `None` for any
/// other. What a table's DDL is read by before the statement path reaches
/// [`rewrite`]: the catalogues a `DROP` takes along with the table, a
/// block's undo.
pub(super) fn rewrite_ddl(temps: &[TempTable], sql: &str) -> Option<String> {
    if temps.is_empty() {
        return None;
    }
    let sql_words = crate::core::sql_scan::after_leading_comments(sql);
    let mut words = sql_words.split_whitespace();
    let first = words.next()?.to_ascii_uppercase();
    let second = words.next().unwrap_or_default().to_ascii_uppercase();
    let ddl = match first.as_str() {
        "DROP" | "ALTER" => matches!(second.as_str(), "TABLE" | "VIEW"),
        "CREATE" => matches!(second.as_str(), "INDEX" | "UNIQUE"),
        "COMMENT" | "GRANT" | "REVOKE" => true,
        "TRUNCATE" => true,
        _ => false,
    };
    if ddl { rewrite(temps, sql) } else { None }
}

/// `sql`, an `ALTER TABLE` of a temporary table by its real name, with each
/// constraint it names by the name the catalogue shows written as the one it
/// is stored under: one the client gave none is called after the real name.
pub(super) async fn with_constraints(
    database: &Arc<Database>,
    temps: &[TempTable],
    tx: Option<crate::core::mvcc::TxId>,
    sql: &str,
) -> Option<String> {
    use crate::core::rql::{catalog_model, own_temporaries, unenforced, views::quote_ident};
    if temps.is_empty() || !crate::core::sql_scan::contains_ignore_ascii_case(sql, b"constraint") {
        return None;
    }
    let (toks, spans) = lock_set::tokens_spanned(sql);
    let kw = |i: usize, w: &str| toks.get(i).is_some_and(|t| lock_set::is_kw(t, w));
    if !kw(0, "ALTER") || !kw(1, "TABLE") {
        return None;
    }
    let mut at = if kw(2, "IF") && kw(3, "EXISTS") { 4 } else { 2 };
    at += usize::from(kw(at, "ONLY"));
    let (table, _, _) = lock_set::relation_span_at(&toks, at)?;
    let temp = temps.iter().find(|t| t.real == table && !t.view)?;
    let (_, _, constraints) = catalog_model::table_parts(database, &temp.real)?;
    let mut constraints: Vec<String> = constraints.into_iter().map(|c| c.name).collect();
    // (One that is not enforced is kept beside the table.)
    constraints.extend(Box::pin(unenforced::of_table(database, &temp.real, tx)).await.into_iter().map(|kept| kept.name));
    let mut edits = Vec::new();
    for i in at + 1..toks.len() {
        if !kw(i, "CONSTRAINT") || !["DROP", "RENAME", "ALTER", "VALIDATE"].iter().any(|w| kw(i - 1, w)) {
            continue;
        }
        let named = if kw(i + 1, "IF") && kw(i + 2, "EXISTS") { i + 3 } else { i + 1 };
        let Some(Tok::Word { text, quoted }) = toks.get(named) else { continue };
        let written = lock_set::word_text(text, *quoted);
        if constraints.iter().any(|c| *c == written) {
            continue;
        }
        if let Some(meant) = constraints.iter().find(|c| own_temporaries::as_written(c, &temp.name, &temp.real) == written) {
            edits.push((spans[named].clone(), quote_ident(meant)));
        }
    }
    written_with(sql, edits)
}

/// Those of `temps` that the body of a function called where they are known
/// reads: the rows of a trigger are named in the trigger function's own.
pub(super) fn of_a_called_body(temps: &[TempTable]) -> std::borrow::Cow<'_, [TempTable]> {
    match temps.iter().any(|t| t.on_commit == OnCommit::Transition) {
        true => temps.iter().filter(|t| t.on_commit != OnCommit::Transition).cloned().collect::<Vec<_>>().into(),
        false => temps.into(),
    }
}

/// `sql`, a `CREATE TABLE … AS`, with the bodies of the functions its query
/// calls put in, where one of them reads a temporary table: the role is asked
/// for what they read then, and not for the permanent table of the name.
/// `None` where none does, or the role may not read all of it.
pub(super) async fn with_bodies_over(database: &Arc<Database>, state: &SessionState, sql: &str) -> Option<String> {
    use crate::core::rql::functions;
    if state.temp_tables.is_empty()
        || !super::policy_paths::held_role(state)
        || !functions::has_functions(database)
        || state.temp_tables.iter().any(|t| t.on_commit == OnCommit::Transition)
    {
        return None;
    }
    let query = crate::core::rql::ctas::parse(sql)?.query;
    let at = sql.rfind(&query)?;
    let role = Some(state.principal.name.as_str());
    let inlined = Box::pin(functions::inline_calls(database, &query, state.current_tx(), role, true, &state.writers())).await.ok()??;
    let text = rewrite(&state.temp_tables, &inlined)?;
    // The bodies are in the text by now: no later step reads their `current_user`.
    let text = Box::pin(super::with_values_of_bodies(database, state, text)).await.ok()?;
    if Box::pin(super::privilege_statements::check(database, state, &text)).await.is_some() {
        return None;
    }
    Some(format!("{}{text}{}", &sql[..at], &sql[at + query.len()..]))
}

/// Before `stmt`, written with the real names, gives a temporary table of the
/// session a trigger, a policy, row security or a grant: its owner is
/// recorded, by whom these go. A table with none of them has no row in the
/// catalogue, and is every role's its session takes.
pub(super) async fn owned_from_here(database: &Arc<Database>, state: &SessionState, stmt: &str) -> Result<(), String> {
    use crate::core::rql::{own_temporaries, privileges};
    if state.temp_tables.is_empty()
        || !["CREATE", "ALTER", "GRANT", "REVOKE"].iter().any(|verb| crate::core::sql_scan::starts_with_keyword(stmt.trim_start(), verb))
        || !stmt.contains(crate::core::rql::cte::SESSION_TABLE_PREFIX)
    {
        return Ok(());
    }
    let (toks, _) = lock_set::tokens_spanned(stmt);
    let kw = |i: usize, w: &str| toks.get(i).is_some_and(|t| lock_set::is_kw(t, w));
    let secured = kw(0, "ALTER") && kw(1, "TABLE") && (2..toks.len()).any(|i| kw(i, "ROW") && kw(i + 1, "LEVEL") && kw(i + 2, "SECURITY"));
    let places: Vec<usize> = match secured {
        true => placed(&toks).into_iter().flatten().take(1).collect(),
        false => places_of_objects(&toks).into_iter().flatten().map(|at| at.start).collect(),
    };
    for at in places {
        let Some((name, _, _)) = lock_set::relation_span_at(&toks, at) else { continue };
        let Some(own) = state.temp_tables.iter().find(|t| t.real == name && !t.view) else { continue };
        let tx = state.current_tx();
        let rows = privileges::load_shared(database, tx).await?;
        own_temporaries::note_rows(database.id, &own.real);
        if privileges::owner_of(&rows, &own.real).is_none() {
            let me = state.principal.name.clone();
            let row = privileges::AclRow { relation: own.real.clone(), grantee: me.clone(), privilege: "OWNER".into(), grantor: me, grantable: false };
            privileges::put(database, &row, tx).await?;
        }
    }
    Ok(())
}

/// `sql` with each reference to one of the session's temporary tables
/// written as its real name; `None` when it names none.
pub(super) fn rewrite(temps: &[TempTable], sql: &str) -> Option<String> {
    if temps.is_empty() || !temps.iter().any(|t| crate::core::sql_scan::contains_ignore_ascii_case(sql, t.name.as_bytes())) {
        return None;
    }
    // `COPY T` and a view's query come as they were written, and named the
    // permanent table with a capital. (Folding moves no byte.)
    let given = sql;
    let folded = crate::core::sql_scan::fold_unquoted_identifiers(sql);
    let sql: &str = &folded;
    // The rows of a trigger are no relation of the catalogue, which DDL names.
    let of_the_catalogue: Vec<TempTable>;
    let temps: &[TempTable] = if temps.iter().any(|t| t.on_commit == OnCommit::Transition) && names_the_catalogue(sql) {
        of_the_catalogue = temps.iter().filter(|t| t.on_commit != OnCommit::Transition).cloned().collect();
        &of_the_catalogue
    } else {
        temps
    };
    let real_of = |name: &str| temps.iter().find(|t| t.name == name).map(|t| t.real.as_str());
    let mut edits: Vec<(std::ops::Range<usize>, String)> = Vec::new();
    // Names by position, none with an alias: read as a query's these had
    // one written after them, or were missed and the permanent table taken.
    let (toks, spans) = lock_set::tokens_spanned(sql);
    if let Some(places) = places_of_objects(&toks) {
        for at in places {
            let (Some(first), Some(last)) = (spans.get(at.start), spans.get(at.end - 1)) else { continue };
            let span = first.start..last.end;
            if let Some(own) = meant_by(temps, &sql[span.clone()]).filter(|t| t.on_commit != OnCommit::Transition) {
                edits.push((span, crate::core::rql::views::quote_ident(&own.real)));
            }
        }
        if !edits.is_empty() || !lock_set::is_kw(&toks[0], "CREATE") {
            return written_with(given, edits);
        }
    }
    if let Some(places) = placed(&toks) {
        for at in places {
            let Some((name, start, next)) = lock_set::relation_span_at(&toks, at) else { continue };
            let (Some(first), Some(last), Some(real)) = (spans.get(start), spans.get(next - 1), real_of(&name)) else { continue };
            let span = first.start..last.end;
            if next - start > 1 && !is_own_schema(&toks[start]) {
                continue;
            }
            edits.push((span, crate::core::rql::views::quote_ident(real)));
            // Renamed, a table stays the session's own (`follow_rename`); a
            // view is given its new real name where it is renamed.
            if !temps.iter().any(|t| t.view && t.real == real)
                && let Some((to, new)) = renamed_to(sql, &toks, &spans, next)
                && let Some(new) = beside(real, &name, &new)
            {
                edits.push((to, crate::core::rql::views::quote_ident(&new)));
            }
        }
        return written_with(given, edits);
    }
    let words = std::cell::OnceCell::new();
    let qualified = |name: &str| {
        words
            .get_or_init(|| crate::core::rql::lock_set::named_words(sql))
            .iter()
            .any(|w| w.qualifier && w.name == name)
    };
    let items = with_items(sql, &toks, &spans);
    for r in crate::core::rql::lock_set::relation_references(sql) {
        let Some(real) = real_of(&r.name) else { continue };
        // `public.t` names the permanent table; `pg_temp.t` or `t` the
        // temporary one.
        let written = &sql[r.span.clone()];
        if written.contains('.') && meant_by(temps, written).is_none() {
            continue;
        }
        // The rows of a WITH, which is nearer than any table.
        if !r.is_written() && !written.contains('.') && items.iter().any(|(name, of)| *name == r.name && of.contains(&r.span.start)) {
            continue;
        }
        let quoted = crate::core::rql::views::quote_ident(real);
        // What a write names as its target takes the name as an alias only
        // when the statement qualifies a column with it (`UPDATE t SET a =
        // v.a FROM … WHERE t.id = v.id`, `RETURNING t.id`, `DO UPDATE SET n
        // = t.n + 1`): without it those named no relation of the statement.
        let target = is_write_target(&sql[..r.span.start]);
        let text = if !r.aliased && (!target || qualified(&r.name)) {
            format!("{quoted} AS {}", alias_of(&r.name))
        } else {
            quoted
        };
        edits.push((r.span, text));
    }
    // `MERGE INTO t [AS x] USING …`, whose target no relation list holds.
    for (span, name, aliased) in merge_targets(sql) {
        if let Some(real) = real_of(&name).filter(|_| !edits.iter().any(|(e, _)| e.start == span.start)) {
            let quoted = crate::core::rql::views::quote_ident(real);
            let text = if aliased { quoted } else { format!("{quoted} AS {}", alias_of(&name)) };
            edits.push((span, text));
        }
    }
    // Table DDL names its table where no relation list does.
    if edits.is_empty() {
        let upper = sql.trim_start().to_ascii_uppercase();
        // `ANALYZE t` and `VACUUM t` too: a bulk load's `CREATE TEMP TABLE;
        // COPY; ANALYZE` was refused at its last step ("does not exist"),
        // and `VACUUM` of a temporary table said "Table t not found".
        let ddl = [
            "DROP TABLE", "TRUNCATE", "LOCK TABLE", "LOCK ", "ANALYZE", "ANALYSE", "VACUUM",
        ]
        .iter()
        .any(|p| upper.starts_with(p));
        if ddl {
            let bytes = sql.as_bytes();
            let mut i = 0;
            while i < bytes.len() {
                let b = bytes[i];
                if b == b'\'' {
                    i = crate::core::sql_scan::string_literal_end(bytes, i, false);
                    continue;
                }
                if b == b'"' || b.is_ascii_alphabetic() || b == b'_' {
                    let start = i;
                    let end = if b == b'"' {
                        crate::core::sql_scan::quoted_end(bytes, i, b'"')
                    } else {
                        let mut j = i;
                        while j < bytes.len() && (bytes[j].is_ascii_alphanumeric() || bytes[j] == b'_') {
                            j += 1;
                        }
                        j
                    };
                    let mut span_start = start;
                    // `pg_temp.t`.
                    for schema in ["pg_temp.", "pg_temp_3."] {
                        if start >= schema.len() && sql.get(start - schema.len()..start).is_some_and(|s| s.eq_ignore_ascii_case(schema)) {
                            span_start = start - schema.len();
                        }
                    }
                    let after_dot = span_start == start && start > 0 && bytes[start - 1] == b'.';
                    if !after_dot && bytes.get(end) != Some(&b'.') {
                        if let Some(real) = real_of(&ident(&sql[start..end])) {
                            edits.push((span_start..end, crate::core::rql::views::quote_ident(real)));
                        }
                    }
                    i = end;
                    continue;
                }
                i += 1;
            }
        }
    }
    written_with(given, edits)
}

/// `stmt` with the counters of the session's temporary tables by the names
/// they are kept under: in `nextval`, `currval` and `setval`, read as a
/// relation, altered or dropped, and as `pg_get_serial_sequence` tells them.
pub(super) fn with_counters(database: &Database, temps: &[TempTable], stmt: &str) -> Option<String> {
    use crate::core::rql::{sequence, sequence_catalog, temp_views};
    use crate::core::sql_scan::{contains_ignore_ascii_case, matching_close, split_top_level, whole_select_item};
    const TOLD: &str = "pg_get_serial_sequence";
    let asks = contains_ignore_ascii_case(stmt, TOLD.as_bytes());
    if temps.is_empty() || !(asks || contains_ignore_ascii_case(stmt, b"_seq")) {
        return None;
    }
    let mut counters: Vec<TempTable> = Vec::new();
    for table in temps.iter().filter(|t| !t.view && t.on_commit != OnCommit::Transition) {
        for (real, _) in sequence_catalog::temporary_counters(database, &table.real) {
            let Some(name) = temp_views::shown_name(&real).map(str::to_string) else { continue };
            counters.push(TempTable { name, real, on_commit: OnCommit::PreserveRows, view: false, before: Vec::new() });
        }
    }
    let mut text = stmt.to_string();
    // (Answered first: a `setval` may name what it tells.)
    let mut from = 0;
    while asks && let Some(at) = text[from..].to_ascii_lowercase().find(TOLD).map(|at| at + from) {
        from = at + TOLD.len();
        let open = from + text[from..].len() - text[from..].trim_start().len();
        let Some(close) = text[open..].starts_with('(').then(|| matching_close(&text, open)).flatten() else { continue };
        let literal = |argument: &str| {
            let inner = argument.trim().strip_prefix('\'')?;
            let inner = &inner[..inner.rfind('\'')?];
            Some(inner.replace("''", "'"))
        };
        let answer = match split_top_level(&text[open + 1..close], b',').as_slice() {
            [table, column] => (|| {
                let table = meant_by(temps, &literal(table)?)?;
                let column = literal(column)?;
                let column = crate::core::sql_scan::stored_identifier(column.trim()).into_owned();
                sequence_catalog::temporary_counters(database, &table.real).into_iter().find(|(_, c)| c.eq_ignore_ascii_case(&column))
            })(),
            _ => None,
        };
        let Some(name) = answer.as_ref().and_then(|(real, _)| temp_views::shown_name(real)) else { continue };
        let name = crate::core::rql::reg_casts::regclass_text(name).replace('\'', "''");
        let named = if whole_select_item(&text, at, close + 1) { format!(" AS {TOLD}") } else { String::new() };
        let told = format!("'pg_temp.{name}'{named}");
        text.replace_range(at..close + 1, &told);
        // (It may be shorter than the function's name.)
        from = at + told.len();
    }
    let calls: Vec<std::ops::Range<usize>> = sequence_catalog::call_arguments(&text).into_iter().map(|(_, argument)| argument).collect();
    let mut edits: Vec<(std::ops::Range<usize>, String)> = Vec::new();
    for argument in calls {
        if !text[argument.clone()].starts_with('\'') {
            continue;
        }
        let end = crate::core::sql_scan::quoted_end(text.as_bytes(), argument.start, b'\'');
        let Some(written) = text.get(argument.start + 1..end.saturating_sub(1)) else { continue };
        let written = written.replace("''", "'");
        let own = written.split_once('.').is_none_or(|(schema, _)| matches!(schema, "pg_temp" | "pg_temp_3"));
        let name = sequence::sequence_name_of(&written);
        if own && let Some(counter) = counters.iter().find(|c| c.name == name) {
            edits.push((argument.start..end, format!("'{}'", crate::core::rql::views::quote_ident(&counter.real).replace('\'', "''"))));
        }
    }
    text = written_with(&text, edits).unwrap_or(text);
    // `ALTER SEQUENCE [IF EXISTS] s …`, `DROP SEQUENCE [IF EXISTS] s, …`.
    let (toks, spans) = lock_set::tokens_spanned(&text);
    let kw = |i: usize, w: &str| toks.get(i).is_some_and(|t| lock_set::is_kw(t, w));
    let changed = if (kw(0, "ALTER") || kw(0, "DROP")) && kw(1, "SEQUENCE") {
        let mut edits = Vec::new();
        let mut at = if kw(2, "IF") { 4 } else { 2 };
        while let Some((_, first, next)) = lock_set::relation_span_at(&toks, at) {
            let (Some(start), Some(end)) = (spans.get(first), spans.get(next - 1)) else { break };
            if let Some(counter) = meant_by(&counters, &text[start.start..end.end]) {
                edits.push((start.start..end.end, crate::core::rql::views::quote_ident(&counter.real)));
            }
            if kw(0, "ALTER") || toks.get(next) != Some(&Tok::Punct(',')) {
                break;
            }
            at = next + 1;
        }
        written_with(&text, edits)
    } else if lock_set::is_kw(toks.first()?, "SELECT") || kw(0, "WITH") {
        rewrite(&counters, &text)
    } else {
        None
    };
    let text = changed.unwrap_or(text);
    (text != stmt).then_some(text)
}

/// Whether `sql` is DDL or one of the statements that name tables as it does.
fn names_the_catalogue(sql: &str) -> bool {
    let sql = crate::core::sql_scan::after_leading_comments(sql).trim_start();
    let mut words = sql.split_whitespace();
    let is = |word: Option<&str>, any: &[&str]| word.is_some_and(|w| any.iter().any(|k| w.eq_ignore_ascii_case(k)));
    let first = words.next();
    is(first, &["ALTER", "DROP", "TRUNCATE", "LOCK", "ANALYZE", "ANALYSE", "VACUUM", "COMMENT"])
        || (is(first, &["CREATE"]) && is(words.next(), &["INDEX", "UNIQUE", "TRIGGER"]))
}

/// The refusal of `sql` when it writes the rows a trigger's `REFERENCING`
/// names, which are only read.
pub(super) fn written_transition(temps: &[TempTable], sql: &str) -> Option<String> {
    if !temps.iter().any(|t| t.on_commit == OnCommit::Transition) {
        return None;
    }
    // The first of the name is the one meant.
    let is_one = |name: &str| temps.iter().find(|t| t.name == name).is_some_and(|t| t.on_commit == OnCommit::Transition);
    let written = crate::core::rql::lock_set::relation_references(sql)
        .into_iter()
        .find(|r| r.is_written() && !sql[r.span.clone()].contains('.') && is_one(&r.name))
        .map(|r| r.name)
        .or_else(|| merge_targets(sql).into_iter().map(|(_, name, _)| name).find(|name| is_one(name)))?;
    Some(format!("relation \"{written}\" cannot be the target of a modifying statement"))
}

/// `sql` with `edits` made in it; `None` when there is none.
fn written_with(sql: &str, mut edits: Vec<(std::ops::Range<usize>, String)>) -> Option<String> {
    if edits.is_empty() {
        return None;
    }
    edits.sort_by_key(|(span, _)| std::cmp::Reverse(span.start));
    let mut out = sql.to_string();
    for (span, text) in edits {
        out.replace_range(span, &text);
    }
    Some(out)
}

/// Whether the relation written after `before` is the one its statement
/// writes: `INSERT INTO`, `UPDATE`, `DELETE FROM`, each with `ONLY` or not.
fn is_write_target(before: &str) -> bool {
    let mut words = before.split_ascii_whitespace().rev().filter(|w| !w.eq_ignore_ascii_case("ONLY"));
    let last = words.next().unwrap_or_default();
    // `WITH u AS (UPDATE t …`.
    let is = |w: &str, k: &str| w.rsplit('(').next().is_some_and(|w| w.eq_ignore_ascii_case(k));
    is(last, "UPDATE") || is(last, "INTO") || (is(last, "FROM") && words.next().is_some_and(|w| is(w, "DELETE")))
}

/// The [`merge_target`] of a `MERGE`, and of each in or after a `WITH`.
fn merge_targets(sql: &str) -> Vec<(std::ops::Range<usize>, String, bool)> {
    use crate::core::rql::lock_set::{Tok, is_kw, tokens_spanned};
    if !crate::core::rql::cte::has_with_clause(sql) || !crate::core::sql_scan::contains_ignore_ascii_case(sql, b"merge") {
        return merge_target(sql, 0).into_iter().collect();
    }
    let (toks, spans) = tokens_spanned(sql);
    (1..toks.len())
        .filter(|&i| {
            is_kw(&toks[i], "MERGE")
                && matches!(toks[i - 1], Tok::Punct('(' | ')'))
                && toks.get(i + 1).is_some_and(|t| is_kw(t, "INTO"))
        })
        .filter_map(|i| merge_target(sql, spans[i].start))
        .collect()
}

/// The target of the `MERGE` at `at`: where it is written, its name, and
/// whether it has an alias. `None` for any other statement, and for a target
/// in a schema that is not `pg_temp`.
fn merge_target(sql: &str, at: usize) -> Option<(std::ops::Range<usize>, String, bool)> {
    let word = |from: usize| -> Option<(usize, usize)> {
        let start = from + sql[from..].len() - sql[from..].trim_start().len();
        let bytes = sql.as_bytes();
        if bytes.get(start) == Some(&b'"') {
            return Some((start, crate::core::sql_scan::quoted_end(bytes, start, b'"')));
        }
        let len = bytes[start..].iter().take_while(|b| b.is_ascii_alphanumeric() || **b == b'_' || !b.is_ascii()).count();
        (len > 0).then_some((start, start + len))
    };
    let is = |(s, e): (usize, usize), k: &str| sql[s..e].eq_ignore_ascii_case(k);
    let merge = word(at).filter(|w| is(*w, "MERGE"))?;
    let mut name = word(merge.1)?;
    if is(name, "INTO") {
        name = word(name.1)?;
    }
    if is(name, "ONLY") {
        name = word(name.1)?;
    }
    let start = name.0;
    if sql.as_bytes().get(name.1) == Some(&b'.') {
        if !is(name, "pg_temp") {
            return None;
        }
        name = word(name.1 + 1)?;
    }
    let aliased = !is(word(name.1)?, "USING");
    Some((start..name.1, ident(&sql[name.0..name.1]), aliased))
}

/// Drops the session's temporary tables (all of them, or those `which`
/// keeps), outside any block.
async fn drop_where(database: &Arc<Database>, state: &mut SessionState, which: impl Fn(&TempTable) -> bool) {
    let (dropped, kept): (Vec<TempTable>, Vec<TempTable>) = std::mem::take(&mut state.temp_tables).into_iter().partition(|t| which(t));
    state.temp_tables = kept;
    // The views over them first. (No transaction holds either.)
    let gone: Vec<String> = dropped.iter().filter(|t| !t.view).map(|t| t.real.clone()).collect();
    if !gone.is_empty() {
        database.views.temporary.drop_readers(&gone);
    }
    let mut left: Vec<TempTable> = dropped.into_iter().filter(|t| !t.view).collect();
    // For the peers, which made them too and would keep them.
    let mut ran = Vec::new();
    // Again for one that another's foreign key held, which is dropped now.
    let mut last = false;
    while !left.is_empty() {
        let mut held = Vec::new();
        let before = left.len();
        for t in left {
            // (Held by one that is kept, or two by each other.)
            let cascade = if last { " CASCADE" } else { "" };
            let sql = format!("DROP TABLE IF EXISTS {}{cascade}", crate::core::rql::views::quote_ident(&t.real));
            match crate::core::rql::executor::run_statement(&sql, database, crate::core::mvcc::transaction::FROZEN_TX).await {
                Err(_) if !last => {
                    held.push(t);
                    continue;
                }
                Err(e) => log::warn!("temporary table {} could not be dropped: {e}", t.name),
                Ok(_) if t.real.starts_with(crate::core::rql::cte::SESSION_TABLE_PREFIX) => ran.push(sql),
                Ok(_) => {}
            }
            crate::core::rql::own_temporaries::delete_rows(database, &t.real).await;
            crate::core::rql::sequence_catalog::forget_temporaries_of(database.id, &t.real);
        }
        last = held.len() == before;
        left = held;
    }
    database.tell_peers(&ran);
}

/// Every one of the session's temporary tables, dropped: at its end, and for
/// `DISCARD TEMP` and `DISCARD ALL`.
pub(super) async fn drop_all(database: &Arc<Database>, state: &mut SessionState) {
    super::temp_sequences::forget(database, state.temp_session);
    Box::pin(drop_routines(database, state.temp_session)).await;
    if let Some(hold) = state.temp_views.take() {
        hold.clear();
        state.temp_views_seen = None;
        state.temp_tables.retain(|t| !t.view);
    }
    state.temp_tables.append(&mut state.temp_dropped);
    if !state.temp_tables.is_empty() {
        drop_where(database, state, |_| true).await;
    }
}

/// `table` as the one of its name that is there since a rollback, if one is:
/// taken for the later one, it was dropped as `ON COMMIT DROP` said of that.
fn back_again(database: &Database, table: &mut TempTable, open: bool) {
    let there = database.incarnation_of(&table.real);
    let at = table.before.iter().position(|b| b.incarnation == there).or_else(|| {
        // (An `ALTER TABLE` of the block gave it another.)
        let undone = |b: &Before| database.transactions.outcome(b.block) == crate::core::mvcc::transaction::TxOutcome::Aborted;
        (!open && table.before.first().is_some_and(undone)).then_some(0)
    });
    if let Some(at) = at {
        table.on_commit = table.before[at].on_commit;
        table.before.truncate(at);
    } else if !open {
        table.before.clear();
    }
}

/// Sets aside the temporary tables the open block has dropped, for the
/// permanent ones of their names to be found; one is back when the block has
/// taken its drop back.
pub(super) fn settle(database: &Database, state: &mut SessionState) {
    if state.temp_tables.is_empty() && state.temp_dropped.is_empty() {
        return;
    }
    let open = state.transaction.is_some();
    for table in state.temp_tables.iter_mut().chain(&mut state.temp_dropped).filter(|t| !t.before.is_empty()) {
        back_again(database, table, open);
    }
    let pending = state.transaction.as_ref().map_or_else(Vec::new, |t| database.block_drops_pending(t.id));
    if pending.is_empty() && state.temp_dropped.is_empty() {
        return;
    }
    let mut all = std::mem::take(&mut state.temp_tables);
    for table in std::mem::take(&mut state.temp_dropped) {
        if !all.iter().any(|t| t.real == table.real) {
            all.push(table);
        }
    }
    // (One dropped whose name was taken since is not there under it.)
    let in_a_block = state.transaction.is_some();
    let gone = |t: &TempTable| pending.contains(&t.real) || in_a_block && t.on_commit != OnCommit::Transition && !database.has_table(&t.real);
    (state.temp_dropped, state.temp_tables) = all.into_iter().partition(|t| !t.view && gone(t));
}

/// After a statement, with no transaction left open: `ON COMMIT DROP`
/// tables dropped, `ON COMMIT DELETE ROWS` ones emptied.
pub(super) async fn end_of_transaction(database: &Arc<Database>, state: &mut SessionState) {
    settle(database, state);
    if state.temp_tables.is_empty() || state.transaction.is_some() {
        return;
    }
    prune(database, state);
    drop_where(database, state, |t| t.on_commit == OnCommit::Drop).await;
    let emptied: Vec<String> = state.temp_tables.iter().filter(|t| t.on_commit == OnCommit::DeleteRows).map(|t| t.real.clone()).collect();
    let mut left = emptied;
    let mut ran = Vec::new();
    loop {
        let before = left.len();
        let mut held = Vec::new();
        for real in left {
            let sql = format!("DELETE FROM {}", crate::core::rql::views::quote_ident(&real));
            // (Its rows may be held by a table that is emptied after it.)
            match crate::core::rql::executor::run_statement_affected(&sql, database, crate::core::mvcc::transaction::FROZEN_TX).await {
                Err(_) => held.push(real),
                // (The peers have the rows too.)
                Ok(rows) if rows > 0 => ran.push(sql),
                Ok(_) => {}
            }
        }
        if held.is_empty() || held.len() == before {
            break;
        }
        left = held;
    }
    database.tell_peers(&ran);
}

/// The tables a transaction's end empties.
#[cfg(feature = "sharding_2pc")]
pub(super) fn emptied_at_the_end(state: &SessionState) -> Vec<String> {
    state.temp_tables.iter().filter(|t| t.on_commit == OnCommit::DeleteRows).map(|t| t.real.clone()).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_rows_of_a_trigger_are_read_and_not_written() {
        let temps = vec![TempTable { name: "n".into(), real: "__cte_n".into(), on_commit: OnCommit::Transition, view: false, before: Vec::new() }];
        assert_eq!(rewrite(&temps, "INSERT INTO log SELECT id FROM n").as_deref(), Some("INSERT INTO log SELECT id FROM \"__cte_n\" AS n"));
        for ddl in ["DROP TABLE n", "TRUNCATE n", "ALTER TABLE n ADD COLUMN a int", "CREATE INDEX i ON n (id)"] {
            assert_eq!(rewrite(&temps, ddl), None, "{ddl}");
        }
        for write in ["DELETE FROM n", "UPDATE n SET id = 1", "INSERT INTO n VALUES (1)", "MERGE INTO n USING s ON true WHEN MATCHED THEN DELETE"] {
            let refused = written_transition(&temps, write);
            assert_eq!(refused.as_deref(), Some("relation \"n\" cannot be the target of a modifying statement"), "{write}");
        }
        for other in ["INSERT INTO log SELECT id FROM n", "DELETE FROM public.n", "DELETE FROM t USING n WHERE t.id = n.id", "SELECT 1"] {
            assert_eq!(written_transition(&temps, other), None, "{other}");
        }
        assert!(of_a_called_body(&temps).is_empty());
    }

    #[test]
    fn the_schema_makes_a_table_temporary() {
        let of = |sql: &str| as_temporary(sql).map(|r| r.map_err(|(code, _)| code));
        for (sql, expected) in [
            ("CREATE TABLE pg_temp.t (a INT)", "CREATE TEMP TABLE t (a INT)"),
            ("create table if not exists \"pg_temp\" . \"T\"(a int)", "create TEMP table if not exists \"T\"(a int)"),
            ("CREATE LOCAL TEMP TABLE PG_TEMP.t AS SELECT 1", "CREATE LOCAL TEMP TABLE t AS SELECT 1"),
        ] {
            assert_eq!(of(sql), Some(Ok(expected.to_string())), "{sql}");
        }
        assert_eq!(of("CREATE UNLOGGED TABLE pg_temp.t (a INT)"), Some(Err("42P16")));
        for sql in ["CREATE SEQUENCE pg_temp.s", "CREATE OR REPLACE VIEW pg_temp.v AS SELECT 1", "CREATE TABLE pg_temp (a INT)", "CREATE TABLE t (a text DEFAULT 'pg_temp.t')", "SELECT 1 FROM pg_temp.t"] {
            assert_eq!(of(sql), None, "{sql}");
        }
    }

    #[test]
    fn a_temp_create_is_read() {
        let c = parse_create_temp("CREATE TEMP TABLE IF NOT EXISTS Foo (a INT) ON COMMIT DROP").unwrap().unwrap();
        assert_eq!((c.name.as_str(), c.if_not_exists, c.on_commit), ("foo", true, OnCommit::Drop));
        assert_eq!(c.template, "CREATE TABLE {} (a INT)");
        let c = parse_create_temp("create local temporary table t ON COMMIT DELETE ROWS AS SELECT 1 AS a").unwrap().unwrap();
        assert_eq!((c.on_commit, c.template.as_str()), (OnCommit::DeleteRows, "CREATE TABLE {} AS SELECT 1 AS a"));
        assert!(parse_create_temp("CREATE TABLE t (a INT)").is_none());
        assert!(parse_create_temp("CREATE TEMP TABLE public.t (a INT)").unwrap().is_err());
    }

    #[test]
    fn references_are_written_as_the_real_name() {
        let temps = vec![TempTable { name: "t".into(), real: "__cte_tmp_1_t".into(), on_commit: OnCommit::PreserveRows, view: false, before: Vec::new() }];
        assert_eq!(
            rewrite(&temps, "SELECT t.a FROM t JOIN u ON u.a = t.a").as_deref(),
            Some("SELECT t.a FROM \"__cte_tmp_1_t\" AS t JOIN u ON u.a = t.a")
        );
        assert_eq!(rewrite(&temps, "INSERT INTO t VALUES (1)").as_deref(), Some("INSERT INTO \"__cte_tmp_1_t\" VALUES (1)"));
        assert_eq!(rewrite(&temps, "SELECT * FROM public.t"), None);
        // A write's target is named by its own name where the statement is.
        for (sql, expected) in [
            ("UPDATE t SET a = 1 WHERE b = 2", "UPDATE \"__cte_tmp_1_t\" SET a = 1 WHERE b = 2"),
            ("UPDATE t SET a = v.a FROM v WHERE t.b = v.b", "UPDATE \"__cte_tmp_1_t\" AS t SET a = v.a FROM v WHERE t.b = v.b"),
            ("UPDATE t AS x SET a = 1 WHERE x.b = 2", "UPDATE \"__cte_tmp_1_t\" AS x SET a = 1 WHERE x.b = 2"),
            ("DELETE FROM t USING v WHERE t.b = v.b", "DELETE FROM \"__cte_tmp_1_t\" AS t USING v WHERE t.b = v.b"),
            ("INSERT INTO t (a) VALUES (1) RETURNING t.a", "INSERT INTO \"__cte_tmp_1_t\" AS t (a) VALUES (1) RETURNING t.a"),
            ("INSERT INTO t (a) SELECT a FROM t", "INSERT INTO \"__cte_tmp_1_t\" (a) SELECT a FROM \"__cte_tmp_1_t\" AS t"),
            ("SELECT t.a FROM t FOR UPDATE", "SELECT t.a FROM \"__cte_tmp_1_t\" AS t FOR UPDATE"),
            (
                "MERGE INTO t USING v ON t.b = v.b WHEN MATCHED THEN DELETE",
                "MERGE INTO \"__cte_tmp_1_t\" AS t USING v ON t.b = v.b WHEN MATCHED THEN DELETE",
            ),
            (
                "MERGE INTO u x USING t ON x.b = t.b WHEN MATCHED THEN DELETE",
                "MERGE INTO u x USING \"__cte_tmp_1_t\" AS t ON x.b = t.b WHEN MATCHED THEN DELETE",
            ),
            (
                "WITH v AS (SELECT 1 AS b) MERGE INTO t USING v ON t.b = v.b WHEN MATCHED THEN DELETE",
                "WITH v AS (SELECT 1 AS b) MERGE INTO \"__cte_tmp_1_t\" AS t USING v ON t.b = v.b WHEN MATCHED THEN DELETE",
            ),
        ] {
            assert_eq!(rewrite(&temps, sql).as_deref(), Some(expected), "{sql}");
        }
        assert_eq!(rewrite(&temps, "DROP TABLE pg_temp.t").as_deref(), Some("DROP TABLE \"__cte_tmp_1_t\""));
        assert_eq!(rewrite(&temps, "TRUNCATE t").as_deref(), Some("TRUNCATE \"__cte_tmp_1_t\""));
        assert_eq!(rewrite(&temps, "SELECT 't' FROM x"), None);
        // Statements that name a table by position, with no alias, and a
        // column of the table's name left alone.
        let real = "\"__cte_tmp_1_t\"";
        for (sql, expected) in [
            ("COPY t (a) FROM STDIN", format!("COPY {real} (a) FROM STDIN")),
            ("copy t to stdout", format!("copy {real} to stdout")),
            ("COPY (SELECT a FROM t) TO STDOUT", format!("COPY (SELECT a FROM {real} AS t) TO STDOUT")),
            ("EXPORT CRDB FROM t INTO p DRAIN", format!("EXPORT CRDB FROM {real} INTO p DRAIN")),
            ("IMPORT CRDB INTO p FROM t ONCE", format!("IMPORT CRDB INTO p FROM {real} ONCE")),
            ("IMPORT CRDB INTO t FROM p SET (t = 1)", format!("IMPORT CRDB INTO {real} FROM p SET (t = 1)")),
            ("ALTER TABLE IF EXISTS t ADD COLUMN t INT", format!("ALTER TABLE IF EXISTS {real} ADD COLUMN t INT")),
            ("ALTER TABLE u ADD FOREIGN KEY (t) REFERENCES t (a)", format!("ALTER TABLE u ADD FOREIGN KEY (t) REFERENCES {real} (a)")),
            ("CREATE INDEX t ON t (t)", format!("CREATE INDEX t ON {real} (t)")),
        ] {
            assert_eq!(rewrite(&temps, sql).as_deref(), Some(expected.as_str()), "{sql}");
        }
        for sql in ["COPY public.t FROM STDIN", "IMPORT CRDB INTO public.t FROM p", "ALTER TABLE u ADD COLUMN t INT", "DROP TABLE public.t"] {
            assert_eq!(rewrite(&temps, sql), None, "{sql}");
        }
        assert_eq!(rewrite_ddl(&temps, "DROP TABLE u, t"), Some(format!("DROP TABLE u, {real}")));
        assert_eq!(rewrite_ddl(&temps, "SELECT a FROM t"), None);
        // Renamed, it is still the session's.
        for (sql, expected) in [
            ("ALTER TABLE t RENAME TO t9", "ALTER TABLE \"__cte_tmp_1_t\" RENAME TO \"__cte_tmp_1_t9\""),
            ("alter table if exists pg_temp.t rename to \"T 9\"", "alter table if exists \"__cte_tmp_1_t\" rename to \"__cte_tmp_1_T 9\""),
            ("ALTER TABLE t RENAME COLUMN a TO b", "ALTER TABLE \"__cte_tmp_1_t\" RENAME COLUMN a TO b"),
            ("ALTER TABLE t RENAME a TO b", "ALTER TABLE \"__cte_tmp_1_t\" RENAME a TO b"),
        ] {
            assert_eq!(rewrite(&temps, sql).as_deref(), Some(expected), "{sql}");
        }
        // The rows of a WITH are nearer than a table.
        for (sql, expected) in [
            ("WITH t AS (SELECT 9 AS a) SELECT * FROM t", None),
            ("WITH t AS (SELECT a FROM t) SELECT * FROM t", Some(format!("WITH t AS (SELECT a FROM {real} AS t) SELECT * FROM t"))),
            ("WITH RECURSIVE t AS (SELECT 1 AS a UNION SELECT a + 1 FROM t WHERE a < 3) SELECT * FROM t", None),
            ("SELECT * FROM (WITH t AS (SELECT 1 AS a) SELECT * FROM t) x, t", Some(format!("SELECT * FROM (WITH t AS (SELECT 1 AS a) SELECT * FROM t) x, {real} AS t"))),
            ("WITH t AS (SELECT 1 AS a), u AS (SELECT * FROM t) SELECT * FROM u", None),
            ("CREATE OR REPLACE RECURSIVE VIEW \"__cte_tmp_0000000000000001_t\" (a) AS SELECT 1 UNION SELECT a + 1 FROM t WHERE a < 3", None),
            ("WITH t AS (SELECT 1 AS a) INSERT INTO t SELECT a FROM t", Some(format!("WITH t AS (SELECT 1 AS a) INSERT INTO {real} SELECT a FROM t"))),
            ("SELECT * FROM pg_temp_3.t", Some(format!("SELECT * FROM {real} AS t"))),
        ] {
            assert_eq!(rewrite(&temps, sql), expected, "{sql}");
        }
        // Statements about a view, which a table's name is not taken for.
        let view = |name: &str| TempTable { name: name.into(), real: format!("__cte_tmp_1_{name}"), on_commit: OnCommit::PreserveRows, view: true, before: Vec::new() };
        let both = vec![temps[0].clone(), view("v"), view("w")];
        let (v, w) = ("\"__cte_tmp_1_v\"", "\"__cte_tmp_1_w\"");
        for (sql, expected) in [
            ("DROP VIEW IF EXISTS v, u, pg_temp.w CASCADE", Some(format!("DROP VIEW IF EXISTS {v}, u, {w} CASCADE"))),
            ("ALTER VIEW v RENAME TO w", Some(format!("ALTER VIEW {v} RENAME TO w"))),
            ("ALTER TABLE v RENAME COLUMN v TO w", Some(format!("ALTER TABLE {v} RENAME COLUMN v TO w"))),
            ("COMMENT ON VIEW v IS 'w'", Some(format!("COMMENT ON VIEW {v} IS 'w'"))),
            ("COMMENT ON COLUMN pg_temp.v.w IS 'v'", Some(format!("COMMENT ON COLUMN {v}.w IS 'v'"))),
            ("COMMENT ON COLUMN u.v IS 'v'", None),
            ("COMMENT ON TABLE t IS 't'", Some(format!("COMMENT ON TABLE {real} IS 't'"))),
            ("COMMENT ON TABLE public.t IS 't'", None),
            ("COMMENT ON COLUMN t.t IS 't'", Some(format!("COMMENT ON COLUMN {real}.t IS 't'"))),
            ("COMMENT ON CONSTRAINT t ON t IS 't'", Some(format!("COMMENT ON CONSTRAINT t ON {real} IS 't'"))),
            ("COMMENT ON CONSTRAINT t ON DOMAIN t IS 't'", None),
            ("GRANT SELECT (v) ON TABLE v, w TO v", Some(format!("GRANT SELECT (v) ON TABLE {v}, {w} TO v"))),
            ("REVOKE ALL ON v FROM w", Some(format!("REVOKE ALL ON {v} FROM w"))),
            ("GRANT USAGE ON SCHEMA v TO w", None),
            ("DROP VIEW public.v", None),
            // With capitals: folded to be read, and left as they are.
            ("DROP VIEW V", Some(format!("DROP VIEW {v}"))),
            ("DROP VIEW \"V\"", None),
            ("COPY V TO STDOUT", Some(format!("COPY {v} TO STDOUT"))),
            ("SELECT A FROM V", Some(format!("SELECT A FROM {v} AS v"))),
            ("DROP TABLE v", Some(format!("DROP TABLE {v}"))),
            ("SELECT * FROM v FOR UPDATE", Some(format!("SELECT * FROM {v} AS v FOR UPDATE"))),
        ] {
            assert_eq!(rewrite(&both, sql), expected, "{sql}");
        }
    }
}
