//! What a write works out for one of its rows when that row's turn comes, and
//! not before the first is written: a call of a `VOLATILE` function in a `SET`
//! list, a `RETURNING` list or the rows of an `INSERT` sees the rows the
//! statement has written by then, and writes rows of its own.
//!
//! A function that is put into the statement is told by
//! [`AsItGoes`](super::trigger_whole::AsItGoes). One that has to be run is
//! taken out of the text before the others are put in, [`LaterCalls`], or it
//! would be run once, ahead of the statement.

use super::*;
use crate::core::row::schema::SchemaField;
use crate::core::rql::functions::Routine;
use crate::core::rql::join::find_keyword;
use crate::core::sql_scan::{contains_ignore_ascii_case, split_top_level, starts_with_keyword};

/// The expressions taken out of a write, whose text has `NULL` where each
/// was, or `*` for its `RETURNING` list.
#[derive(Clone, Default)]
pub(in crate::pgwire) struct LaterCalls {
    /// What an `UPDATE` sets a column to.
    pub(in crate::pgwire) set: Vec<(String, String)>,
    pub(in crate::pgwire) returning: Option<String>,
    /// Values of an `INSERT`: which tuple of its `VALUES`, or which arm of its
    /// query ([`arms_of`]), and which value of that.
    pub(in crate::pgwire) values: Vec<((usize, usize), String)>,
    /// What of the condition of an `UPDATE` or a `DELETE` is asked of a row
    /// once it meets the rest, in this order.
    pub(in crate::pgwire) condition: Vec<String>,
    /// How often a function in `condition` is run shows.
    pub(in crate::pgwire) condition_acts: bool,
    /// What an `ON CONFLICT … DO UPDATE` sets, and what of its condition is
    /// asked once the row there meets the rest.
    pub(in crate::pgwire) conflict_set: Vec<(String, String)>,
    pub(in crate::pgwire) conflict_condition: Vec<String>,
}

/// [`LaterCalls`] of the parts of a `WITH`, by the names of their definitions
/// ("" for the statement after them).
pub(in crate::pgwire) type PartsLater = Vec<(String, std::sync::Arc<LaterCalls>)>;

/// Whether `text` holds a query.
pub(super) fn asks(text: &str) -> bool {
    contains_ignore_ascii_case(text, b"select")
}

/// Whether a call of `routine` is written as its body.
pub(super) fn is_put_in(routine: &Routine) -> bool {
    use crate::core::rql::{functions, run_form};
    match routine.language.as_str() {
        "sql" => run_form::is_one_query(&routine.body),
        "plpgsql" => functions::plpgsql_return_expression(&routine.body).is_some(),
        _ => false,
    }
}

/// Whether `body`, as its client wrote it, has the name of `table`, which is
/// kept with stand-ins for its spaces.
fn names_table(body: &str, table: &str) -> bool {
    contains_ignore_ascii_case(body, table.as_bytes())
        || contains_ignore_ascii_case(body, crate::core::sql_scan::shown_spaces(table).as_bytes())
}

/// Whether `routine` may read `written`: by its name or that of the table it
/// is a partition of, through a view, or by a function it calls in turn.
pub(super) fn may_read(database: &Arc<Database>, routine: &Routine, written: Option<&str>) -> bool {
    use crate::core::rql::{call_scope, declared_partitions, functions};
    let names = |table: &str| names_table(&routine.body, table);
    written.is_none_or(|table| names(table) || declared_partitions::noted_parent(database, table).is_some_and(|parent| names(&parent)))
        || !functions::called_routines(database, &routine.body).is_empty()
        || call_scope::Text::new(&routine.body).relations().iter().any(|n| database.names_a_view(n))
}

/// Whether `text` calls a function that has to be run for each row of a write
/// of `written`, at the row's turn: it reads the table, or where `acting` it
/// shows how often it is run ([`shows_how_often`]). Not beside what is to read as of the statement's start.
async fn to_be_run(database: &Arc<Database>, state: &SessionState, text: &str, written: &str, acting: bool) -> bool {
    use crate::core::rql::functions;
    if asks(text) {
        return false;
    }
    let mut found = false;
    for name in functions::called_routines(database, text) {
        let loaded = Box::pin(functions::load(database, Some(&name), state.current_tx())).await.unwrap_or_default();
        for routine in &loaded {
            let reads = contains_ignore_ascii_case(&routine.body, b"from");
            if routine.returns_set || !matches!(routine.language.as_str(), "sql" | "plpgsql") || (routine.volatility != 'v' && reads) {
                return false;
            }
            if routine.volatility == 'v' && !is_put_in(routine) {
                found |= (reads && may_read(database, routine, Some(written)))
                    || (acting && Box::pin(shows_how_often(database, routine, state)).await);
            }
        }
    }
    found
}

/// When an expression of a write is worked out for a row.
#[derive(Clone, Copy, PartialEq, PartialOrd)]
enum Turn {
    /// With the rows, as of the statement's start.
    Start,
    /// At the row's turn: it may read what the statement writes.
    Reads,
    /// So too, and how often it is run shows.
    Acts,
}

/// The [`Turn`] of `text`, part of a write of `written`, as [`to_be_run`]
/// tells it, but of the functions that are put into it as well.
async fn turn_of(database: &Arc<Database>, state: &SessionState, text: &str, written: &str) -> Turn {
    use crate::core::rql::{functions, run_once};
    let mut turn = Turn::Start;
    if asks(text) {
        return turn;
    }
    let tx = state.current_tx();
    for name in functions::called_routines(database, text) {
        let loaded = Box::pin(functions::load(database, Some(&name), tx)).await.unwrap_or_default();
        for routine in &loaded {
            let reads = contains_ignore_ascii_case(&routine.body, b"from");
            if routine.returns_set || !matches!(routine.language.as_str(), "sql" | "plpgsql") || (routine.volatility != 'v' && reads) {
                return Turn::Start;
            }
            if routine.volatility != 'v' {
                continue;
            }
            let of = if Box::pin(run_once::may_act(database, &routine.body, tx)).await {
                Turn::Acts
            } else if Box::pin(functions::unsteady(database, &routine.body, tx)).await {
                if is_put_in(routine) { Turn::Reads } else { Turn::Acts }
            } else if Box::pin(reaches(database, routine, written, tx)).await {
                Turn::Reads
            } else {
                Turn::Start
            };
            if of > turn {
                turn = of;
            }
        }
    }
    turn
}

/// Whether `routine`, or what it calls, reads `written`, by its name or that
/// of the table it is a partition of, or through a view.
async fn reaches(database: &Arc<Database>, routine: &Routine, written: &str, tx: Option<TxId>) -> bool {
    use crate::core::rql::{call_scope, declared_partitions, functions};
    let parent = declared_partitions::noted_parent(database, written);
    let mut read: Vec<String> = Vec::new();
    let mut bodies = vec![routine.body.clone()];
    while let Some(body) = bodies.pop() {
        let names = |table: &str| names_table(&body, table);
        if names(written)
            || parent.as_ref().is_some_and(|parent| names(parent))
            || names("execute")
            || call_scope::Text::new(&body).relations().iter().any(|n| database.names_a_view(n))
            || read.len() > 64
        {
            return true;
        }
        for name in functions::called_routines(database, &body) {
            if read.contains(&name) {
                continue;
            }
            match Box::pin(functions::load(database, Some(&name), tx)).await {
                Ok(found) if found.iter().all(|r| matches!(r.language.as_str(), "sql" | "plpgsql")) => {
                    bodies.extend(found.into_iter().map(|r| r.body));
                }
                _ => return true,
            }
            read.push(name);
        }
    }
    false
}

/// The terms of `condition` (what follows `WHERE`), all of which have to hold.
fn terms_of(condition: &str) -> Vec<String> {
    let mut whole = condition.trim();
    while whole.starts_with('(') && crate::core::sql_scan::matching_close(whole, 0) == Some(whole.len() - 1) {
        whole = whole[1..whole.len() - 1].trim();
    }
    match find_keyword(whole, "OR", 0) {
        Some(_) => vec![whole.to_string()],
        None => crate::core::rql::lateral::conjuncts(whole),
    }
}

/// Whether PostgreSQL may leave a call in `term` out, for what stands beside
/// it: what is run ahead of the term would be run all the same.
fn may_skip_a_call(term: &str) -> bool {
    use crate::core::rql::lock_set::{is_kw, tokens_spanned};
    tokens_spanned(term).0.iter().any(|t| ["AND", "OR", "CASE", "COALESCE", "NULLIF", "GREATEST", "LEAST"].iter().any(|w| is_kw(t, w)))
}

/// How `text` names the relations `labels`: whether each has a column in it
/// by its name, and whether one is there as a whole row.
fn names_of(text: &str, labels: &[String]) -> (Vec<bool>, bool) {
    use crate::core::rql::lock_set::{Tok, column_key, tokens_spanned};
    let toks = tokens_spanned(text).0;
    let (mut named, mut whole) = (vec![false; labels.len()], false);
    for (i, tok) in toks.iter().enumerate() {
        let Tok::Word { text, quoted } = tok else { continue };
        let Some(at) = labels.iter().position(|l| *l == column_key(text, *quoted)) else { continue };
        if i > 0 && toks[i - 1] == Tok::Punct('.') {
            continue;
        }
        match (toks.get(i + 1), toks.get(i + 2)) {
            (Some(Tok::Punct('.')), Some(Tok::Word { .. })) => named[at] = true,
            _ => whole = true,
        }
    }
    (named, whole)
}

/// The columns among `fields` that `texts` name with no relation before them,
/// as they are written in a query.
pub(super) fn named_bare<'t>(texts: impl Iterator<Item = &'t String>, fields: &[SchemaField]) -> Vec<String> {
    use crate::core::rql::lock_set::{Tok, column_key, is_kw, tokens_spanned};
    let mut found: Vec<String> = Vec::new();
    for text in texts {
        let toks = tokens_spanned(text).0;
        for (i, tok) in toks.iter().enumerate() {
            let Tok::Word { text, quoted } = tok else { continue };
            // (Nor a call, a constant's or a cast's type, or a label, which
            // follows a value.)
            let before = i.checked_sub(1).map(|at| &toks[at]);
            let qualified = i > 2 && toks[i - 2] == Tok::Punct('.');
            if before.is_some_and(|t| matches!(t, Tok::Punct('.' | ':' | ')' | ']') | Tok::Other | Tok::Word { quoted: true, .. }) || is_kw(t, "AS"))
                || (qualified && matches!(before, Some(Tok::Word { .. })))
                || matches!(toks.get(i + 1), Some(Tok::Punct('.' | '(') | Tok::Other))
            {
                continue;
            }
            let name = column_key(text, *quoted);
            if let Some(f) = fields.iter().find(|f| !f.is_deleted && f.name == name) {
                let name = quote_ident(&f.name);
                if !found.contains(&name) {
                    found.push(name);
                }
            }
        }
    }
    found
}

/// Whether it shows how often `routine` is run: it writes, tells the client
/// something, or gives another answer each time.
async fn shows_how_often(database: &Arc<Database>, routine: &Routine, state: &SessionState) -> bool {
    use crate::core::rql::{functions, run_once};
    let tx = state.current_tx();
    functions::unsteady(database, &routine.body, tx).await || run_once::may_act(database, &routine.body, tx).await
}

/// The parts of a plain query: its list, what it reads, and all from its
/// `FROM` on. `None` where its rows are not the list worked out for each row
/// it reads.
fn plain_query(source: &str) -> Option<(&str, &str, &str)> {
    if !starts_with_keyword(source, "SELECT") {
        return None;
    }
    let list_at = "SELECT".len();
    if ["DISTINCT", "ALL"].iter().any(|w| starts_with_keyword(source[list_at..].trim_start(), w))
        || ["UNION", "INTERSECT", "EXCEPT", "GROUP", "HAVING", "WINDOW"].iter().any(|w| find_keyword(source, w, 0).is_some())
    {
        return None;
    }
    // (Not the FROM of `IS DISTINCT FROM`.)
    let mut from = find_keyword(source, "FROM", list_at)?;
    while source[..from].trim_end().to_ascii_uppercase().ends_with("DISTINCT") {
        from = find_keyword(source, "FROM", from + "FROM".len())?;
    }
    let reads_at = from + "FROM".len();
    let end = ["WHERE", "ORDER", "LIMIT", "OFFSET", "FETCH", "FOR"]
        .iter()
        .filter_map(|w| find_keyword(source, w, reads_at))
        .min()
        .unwrap_or(source.len());
    Some((&source[list_at..from], source[reads_at..end].trim(), &source[from..]))
}

/// The queries whose rows `source`, that of an `INSERT`, gives one after
/// another: itself, or the arms of its `UNION ALL`s. `None` where all of the
/// rows are there before the first is given: those of a set operation that
/// compares them, or of one that is sorted.
fn arms_of(source: &str) -> Option<Vec<&str>> {
    let mut source = source.trim();
    while source.starts_with('(') && crate::core::sql_scan::matching_close(source, 0) == Some(source.len() - 1) {
        source = source[1..source.len() - 1].trim();
    }
    if find_keyword(source, "UNION", 0).is_none() {
        return Some(vec![source]);
    }
    if !(source.starts_with('(') || starts_with_keyword(source, "SELECT"))
        || ["INTERSECT", "EXCEPT"].iter().any(|w| find_keyword(source, w, 0).is_some())
    {
        return None;
    }
    let (mut arms, mut rest) = (Vec::new(), source);
    while let Some(at) = find_keyword(rest, "UNION", 0) {
        let after = rest[at + "UNION".len()..].trim_start();
        if !starts_with_keyword(after, "ALL") {
            return None;
        }
        arms.extend(arms_of(&rest[..at])?);
        rest = &after["ALL".len()..];
    }
    // What sorts or cuts the rows of all, behind the last.
    let last = rest.trim();
    if ["ORDER", "LIMIT", "OFFSET", "FETCH", "FOR"].iter().any(|w| find_keyword(last, w, 0).is_some()) {
        return None;
    }
    arms.extend(arms_of(last)?);
    Some(arms)
}

/// [`plain_query`] of one of `arms`, which beside others may read nothing.
fn plain_arm<'a>(arm: &'a str, arms: usize) -> Option<(&'a str, &'a str, &'a str)> {
    if arms < 2 || !starts_with_keyword(arm, "SELECT") || find_keyword(arm, "FROM", 0).is_some() {
        return plain_query(arm);
    }
    let list_at = "SELECT".len();
    if ["DISTINCT", "ALL"].iter().any(|w| starts_with_keyword(arm[list_at..].trim_start(), w))
        || ["GROUP", "HAVING", "WINDOW", "ORDER", "LIMIT", "OFFSET", "FETCH", "FOR"].iter().any(|w| find_keyword(arm, w, 0).is_some())
    {
        return None;
    }
    let end = find_keyword(arm, "WHERE", list_at).unwrap_or(arm.len());
    Some((&arm[list_at..end], "", &arm[end..]))
}

/// `source`, the query of an `INSERT`, without the `ON CONFLICT` behind it,
/// which would be of the last item of a list that has no `FROM`.
fn before_conflict(source: &str) -> &str {
    let mut from = 0;
    while let Some(at) = crate::core::rql::join::find_phrase(source, &["ON", "CONFLICT"], from) {
        let word = at + find_keyword(&source[at..], "CONFLICT", 0).unwrap_or(0) + "CONFLICT".len();
        let after = source[word..].trim_start();
        // (Not a column of that name in a join's `ON`.)
        if after.starts_with('(') || ["DO", "ON"].iter().any(|word| starts_with_keyword(after, word)) {
            return source[..at].trim_end();
        }
        from = word;
    }
    source
}

/// The list of each query that gives rows of the `INSERT` `head`, where those
/// are plain ones with no aggregate, which makes one row of all.
pub(super) fn lists_of_insert(head: &str) -> Option<Vec<&str>> {
    let (_, source) = crate::core::rql::lexer_ir::insert_select_source(head)?;
    let arms = arms_of(before_conflict(source))?;
    let mut lists = Vec::with_capacity(arms.len());
    for &arm in &arms {
        let (list, ..) = plain_arm(arm, arms.len())?;
        if split_top_level(list, b',').iter().any(|item| of_one_row(item)) {
            return None;
        }
        lists.push(list);
    }
    Some(lists)
}

/// `item` without the queries it asks, whose aggregates are their own.
fn without_queries(item: &str) -> String {
    let (mut own, mut rest) = (String::new(), item);
    while let Some(at) = rest.find('(') {
        let within = rest[at + 1..].trim_start();
        let query = starts_with_keyword(within, "SELECT") || starts_with_keyword(within, "WITH");
        match crate::core::sql_scan::matching_close(rest, at).filter(|_| query) {
            Some(close) => {
                own.push_str(&rest[..at]);
                own.push_str(" NULL ");
                rest = &rest[close + 1..];
            }
            None => {
                own.push_str(&rest[..=at]);
                rest = &rest[at + 1..];
            }
        }
    }
    own.push_str(rest);
    own
}

/// Whether `item` holds an aggregate, of which a query without groups makes
/// one row.
fn of_one_row(item: &str) -> bool {
    crate::core::sql_scan::contains_aggregate_call(&without_queries(item))
}

/// Whether `item` may hold a window function, which is worked out over all
/// the rows there are.
fn asks_a_window(item: &str) -> bool {
    without_queries(item).split(|c: char| !(c.is_alphanumeric() || c == '_')).any(|word| word.eq_ignore_ascii_case("OVER"))
}

/// `text` with another in each of the places `taken`, which are in order.
fn with_taken(text: &str, taken: &[(std::ops::Range<usize>, String)]) -> String {
    let (mut out, mut copied) = (String::with_capacity(text.len()), 0usize);
    for (range, stands) in taken {
        out.push_str(&text[copied..range.start]);
        out.push_str(stands);
        copied = range.end;
    }
    out.push_str(&text[copied..]);
    out
}

impl LaterCalls {
    fn is_empty(&self) -> bool {
        self.set.is_empty()
            && self.returning.is_none()
            && self.values.is_empty()
            && self.condition.is_empty()
            && self.conflict_set.is_empty()
            && self.conflict_condition.is_empty()
    }

    /// What is left of it for the statements of a partitioned table's
    /// `INSERT`, whose values are in them again.
    pub(in crate::pgwire) fn but_values(self) -> Option<LaterCalls> {
        let left = LaterCalls { values: Vec::new(), ..self };
        (!left.is_empty()).then_some(left)
    }

    /// Whether what an `INSERT` does to a row that is there waits for it.
    pub(in crate::pgwire) fn of_conflicts(&self) -> bool {
        !self.conflict_set.is_empty() || !self.conflict_condition.is_empty()
    }

    /// The write `stmt` without the calls that wait for a row's turn, and
    /// those; `None` for one that has none. Not what is written through a
    /// view, which is another statement by the time its rows are.
    pub(in crate::pgwire) async fn of(
        database: &Arc<Database>,
        state: &mut SessionState,
        stmt: &str,
    ) -> io::Result<Option<(String, LaterCalls)>> {
        Self::of_write(database, state, stmt, false).await
    }

    /// The same of each part of the `WITH` `stmt` that writes, which `goes`
    /// is told of. (What a part returns is worked out as it was: its columns
    /// are read by the others.)
    pub(in crate::pgwire) async fn of_parts(
        database: &Arc<Database>,
        state: &mut SessionState,
        stmt: &str,
        goes: &mut Vec<(String, super::trigger_whole::AsItGoes)>,
    ) -> io::Result<Option<(String, PartsLater)>> {
        use crate::core::rql::{functions, lock_set};
        if functions::called_routines(database, stmt).is_empty() {
            return Ok(None);
        }
        let Some((defs, rest)) = super::trigger_whole::written_with(stmt) else { return Ok(None) };
        let bodies: Vec<(&str, &str)> =
            defs.iter().map(|d| (d.name.as_str(), d.body.as_str())).chain(std::iter::once(("", rest.as_str()))).collect();
        // Beside one of these the parts are run another way.
        let otherwise = |body: &str| {
            starts_with_keyword(crate::core::sql_scan::after_leading_comments(body).trim_start(), "MERGE")
                || lock_set::relation_references(body)
                    .iter()
                    .any(|r| r.is_written() && (database.names_a_view(&r.name) || database.declared_partitions.contains(&r.name)))
        };
        if bodies.iter().any(|(_, body)| otherwise(body)) {
            return Ok(None);
        }
        let (mut out, mut at, mut parts) = (String::with_capacity(stmt.len()), 0usize, PartsLater::new());
        for (name, body) in bodies {
            let Some(found) = stmt[at..].find(body) else { return Ok(None) };
            out.push_str(&stmt[at..at + found]);
            at += found + body.len();
            match Box::pin(Self::of_write(database, state, body, true)).await? {
                Some((text, later)) => {
                    out.push_str(&text);
                    parts.push((name.to_string(), std::sync::Arc::new(later)));
                }
                None => out.push_str(body),
            }
        }
        out.push_str(&stmt[at..]);
        if parts.is_empty() {
            return Ok(None);
        }
        Self::parts_by_row(&parts, goes);
        Ok(Some((out, parts)))
    }

    /// Has each of `parts` made a row at a time.
    pub(in crate::pgwire) fn parts_by_row(parts: &PartsLater, goes: &mut Vec<(String, super::trigger_whole::AsItGoes)>) {
        for (name, _) in parts {
            match goes.iter().position(|(of, _)| of == name) {
                Some(at) => goes[at].1.by_row = true,
                None => goes.push((name.clone(), super::trigger_whole::AsItGoes { by_row: true, ..Default::default() })),
            }
        }
    }

    /// [`of`](Self::of); `part`: it is one of a `WITH`.
    async fn of_write(
        database: &Arc<Database>,
        state: &mut SessionState,
        stmt: &str,
        part: bool,
    ) -> io::Result<Option<(String, LaterCalls)>> {
        use crate::core::rql::{functions, lexer_ir, lexer_ur, lock_set, policies};
        let from = stmt.len() - crate::core::sql_scan::after_leading_comments(stmt).trim_start().len();
        let text = stmt[from..].trim_end().trim_end_matches(';').trim_end();
        let is = |verb: &str| starts_with_keyword(text, verb);
        if !["INSERT", "UPDATE", "DELETE"].iter().any(|verb| is(verb)) || functions::called_routines(database, text).is_empty() {
            return Ok(None);
        }
        let Some(table) = lock_set::relation_references(text).into_iter().find(|r| r.is_written()).map(|r| r.name) else {
            return Ok(None);
        };
        if database.names_a_view(&table) || database.schema_view(&table).is_none() {
            return Ok(None);
        }
        // The statements of its partitions are given what was taken out, but
        // for what gives its key.
        let parent = database.declared_partitions.contains(&table);
        if parent && (part || policy_paths::held_role(state)) {
            return Ok(None);
        }
        let keys = match parent {
            true => crate::core::rql::declared_partitions::key_columns_of(database, &table, state.current_tx()).await.unwrap_or_default(),
            false => Vec::new(),
        };
        if parent && keys.is_empty() {
            return Ok(None);
        }
        // `text` as they can read it, not all of which know the table by its
        // name; `None` where it names the row whole.
        let without_its_name = |text: &str| -> Option<String> {
            if !parent {
                return Some(text.to_string());
            }
            let bare = crate::core::sql_scan::respell_qualifier(text, &table, "\u{1}").replace("\u{1}.", "");
            let named = bare.split(|c: char| !(c.is_alphanumeric() || c == '_')).any(|word| word.eq_ignore_ascii_case(&table));
            (!named).then_some(bare)
        };
        let (head, list) = lexer_ir::returning_split(text).unwrap_or((text, ""));
        let mut later = LaterCalls::default();
        let mut made = head.trim_end().to_string();
        let joins = policies::write_target(head).is_some_and(|target| target.joined.is_some());
        // The columns a value of which is written without its type, and so
        // may be taken for another.
        let untyped: Vec<String> = database.schema_view(&table).map_or_else(Vec::new, |view| {
            let of = view.schema().fields.iter().filter(|f| !f.is_deleted && read_cast_of(f).is_none());
            of.map(|f| f.name.clone()).collect()
        });
        let typed = |text: &str| {
            untyped.is_empty()
                || !crate::core::rql::generated::words_of(text).iter().any(|(word, _)| untyped.iter().any(|c| c.eq_ignore_ascii_case(word)))
        };
        if is("INSERT") {
            // (What only acts is run for each row by `run_by_item`; and what a
            // role may read of the row's source is not asked here.)
            let mut of_values = !policy_paths::held_role(state);
            loop {
                if of_values {
                    made = Self::of_insert(database, state, head, &table, part, &mut later).await;
                }
                // What its `DO UPDATE` sets, and asks, of the row there.
                if let Some(at) = find_keyword(&made, "CONFLICT", 0)
                    && !functions::called_routines(database, &made[at..]).is_empty()
                    && let (_, _, Some(update), _) = crate::core::rql::lexer_s1::split_on_conflict(&made)
                    && let Some(mut at) = made[at..].find(&update.assignments).map(|set| at + set)
                {
                    let name = known_as(head, &table);
                    let labels = [name.to_ascii_lowercase(), name, "excluded".to_string()];
                    let waits = |turn: Turn, text: &str| {
                        turn != Turn::Start && typed(text) && !names_of(text, &labels).1 && !(turn == Turn::Acts && may_skip_a_call(text))
                    };
                    let mut taken: Vec<(std::ops::Range<usize>, String)> = Vec::new();
                    let set_end = at + update.assignments.len();
                    let assignments = lexer_ur::assignments_of_update(&format!("UPDATE t SET {}", update.assignments)).unwrap_or_default();
                    let by_row = assignments.iter().any(|(column, _)| column.starts_with('('));
                    for (column, value) in assignments.into_iter().filter(|_| !by_row) {
                        let Some(found) = made[at..].find(&value).map(|n| at + n) else { break };
                        at = found + value.len();
                        if !keys.iter().any(|key| key.eq_ignore_ascii_case(&column))
                            && waits(turn_of(database, state, &value, &table).await, &value)
                            && let Some(own) = without_its_name(&value)
                        {
                            taken.push((found..at, "NULL".to_string()));
                            later.conflict_set.push((column, own));
                        }
                    }
                    if let Some(condition) = &update.where_clause
                        && !condition.contains("--")
                        && !condition.contains("/*")
                        && let Some(found) = made[set_end..].find(condition.as_str()).map(|n| set_end + n)
                    {
                        let mut stay: Vec<String> = Vec::new();
                        for term in terms_of(condition) {
                            let turn = turn_of(database, state, &term, &table).await;
                            match without_its_name(&term).filter(|_| waits(turn, &term)) {
                                Some(own) => later.conflict_condition.push(own),
                                None => stay.push(term),
                            }
                        }
                        if !later.conflict_condition.is_empty() {
                            let stays = if stay.is_empty() { "TRUE".to_string() } else { stay.join(" AND ") };
                            taken.push((found..found + condition.len(), stays));
                        }
                    }
                    made = with_taken(&made, &taken);
                }
                // (Each row of `VALUES` is a statement to a partition, where the
                // rest is to read as of this one's start.)
                if parent
                    && !later.values.is_empty()
                    && lists_of_insert(head).is_none()
                    && (asks(&made) || !functions::called_routines(database, &made).is_empty())
                {
                    made = head.trim_end().to_string();
                    later = LaterCalls::default();
                    of_values = false;
                    continue;
                }
                break;
            }
        } else {
            let Some(target) = policies::write_target(head) else { return Ok(None) };
            let known_as = match target.qualifier.trim().starts_with('"') {
                true => crate::core::sql_scan::bare_name(&target.qualifier),
                false => target.qualifier.trim().to_ascii_lowercase(),
            };
            let mut labels = vec![known_as.clone()];
            if let Some(joined) = target.joined {
                // Each row of the join is one of the target's by its key, and
                // what it reads of the others is told by their names.
                let keyed = database.schema_view(&table).is_some_and(|view| key_columns(view.schema()).is_some());
                let Some(others) = joined_labels(joined).filter(|_| keyed && !part && merged_by(joined) == Merged::None) else {
                    return Ok(None);
                };
                if others.iter().any(|l| *l == known_as || l == "old" || l == "new") {
                    return Ok(None);
                }
                labels.extend(others);
            }
            // What stands in `head` for what is taken out of it.
            let mut taken: Vec<(std::ops::Range<usize>, String)> = Vec::new();
            let mut moves = false;
            // One that acts is run as often as PostgreSQL runs it, for each
            // row there is of a join of two relations it names.
            let runs_for_each = |turn: Turn, text: &str| {
                let (named, whole) = names_of(text, &labels);
                !whole && (turn != Turn::Acts || labels.len() == 1 || (labels.len() == 2 && named.iter().all(|named| *named)))
            };
            if is("UPDATE") {
                // (Without what it joins, which would be of the last value.)
                let Some(assignments) = lexer_ur::assignments_of_update(&format!("UPDATE t SET {}", target.set)) else { return Ok(None) };
                let start = target.set.as_ptr() as usize - head.as_ptr() as usize;
                let mut at = start;
                for (column, value) in assignments {
                    // `(a, b) = (…)`, or a value that is not there as it reads.
                    let found = head[at..].find(&value).map(|n| at + n);
                    let (Some(found), false) = (found, column.starts_with('(')) else { return Ok(None) };
                    at = found + value.len();
                    let of_key = keys.iter().any(|key| key.eq_ignore_ascii_case(&column));
                    moves |= of_key;
                    // (Beside a join those that are put in wait here too:
                    // their queries would be joined.)
                    let (own, waits) = match target.joined {
                        None => (without_its_name(&value), to_be_run(database, state, &value, &table, true).await),
                        Some(_) => {
                            let turn = turn_of(database, state, &value, &table).await;
                            // (Worked out for each row of the join, as an
                            // item of its list.)
                            (Some(value.clone()).filter(|_| !names_of(&value, &labels).1 && typed(&value)), turn != Turn::Start)
                        }
                    };
                    if !of_key
                        && waits
                        && let Some(own) = own
                    {
                        taken.push((found..at, "NULL".to_string()));
                        later.set.push((column, own));
                    }
                }
            }
            if moves && joins {
                return Ok(None);
            }
            let where_at = find_keyword(head, "WHERE", 0);
            let condition = where_at.map_or("", |at| &head[at + "WHERE".len()..]);
            // (A row that is to move is found again by it. A comment would take
            // what is written behind a term.)
            if !moves
                && !condition.contains("--")
                && !condition.contains("/*")
                && let Some(where_at) = where_at
                && !starts_with_keyword(condition.trim_start(), "CURRENT")
                && !functions::called_routines(database, condition).is_empty()
            {
                let mut stay: Vec<String> = Vec::new();
                for term in terms_of(condition) {
                    let turn = match contains_ignore_ascii_case(&term, b"tableoid") {
                        true => Turn::Start,
                        false => turn_of(database, state, &term, &table).await,
                    };
                    let own = match target.joined {
                        None => without_its_name(&term),
                        Some(_) => Some(term.clone()),
                    };
                    match own.filter(|_| turn != Turn::Start && typed(&term) && runs_for_each(turn, &term) && !(turn == Turn::Acts && may_skip_a_call(&term))) {
                        Some(own) => {
                            later.condition_acts |= turn == Turn::Acts;
                            later.condition.push(own);
                        }
                        None => stay.push(term),
                    }
                }
                // (An error of what it sets is of the rows it holds for.)
                let may_fail = target.joined.is_some() && target.set.contains(['/', '%', ':']) && !later.condition_acts;
                if may_fail {
                    later.condition.clear();
                } else if !later.condition.is_empty() {
                    let stays = if stay.is_empty() { "TRUE".to_string() } else { stay.join(" AND ") };
                    taken.push((where_at..head.len(), format!("WHERE {stays}")));
                }
            }
            made = with_taken(head, &taken).trim_end().to_string();
        }
        if !list.is_empty() {
            // (A partition may have its columns in another order, and is not
            // the table a row says it is of.)
            let by_partition = parent && (list.contains('*') || contains_ignore_ascii_case(list, b"tableoid"));
            let own = if joins { Some(list.trim().to_string()) } else { without_its_name(list.trim()) };
            let own = own.filter(|_| !part && !by_partition);
            let waits = own.is_some() && to_be_run(database, state, list, &table, true).await;
            made.push_str(" RETURNING ");
            made.push_str(if waits { "*" } else { list.trim() });
            later.returning = own.filter(|_| waits);
        }
        if later.is_empty() {
            return Ok(None);
        }
        // Its partitions go by its name, which what was taken out reads.
        if parent && joins {
            let Some(r) = lock_set::relation_references(&made).into_iter().find(|r| r.is_written()) else { return Ok(None) };
            if !r.aliased {
                made.insert_str(r.span.end, &format!(" AS {}", quote_ident(&table)));
            }
        }
        // The columns such an expression names are asked for no more.
        if policy_paths::held_role(state) {
            let read = lock_set::relation_references(text).into_iter().filter(|r| joins && !r.is_written()).map(|r| r.name);
            for name in std::iter::once(table.clone()).chain(read) {
                let may = format!("SELECT has_table_privilege({}, 'SELECT')", literal(&Some(quote_ident(&name)), None));
                match query(database, state, &may).await? {
                    Ok(rows) if rows.rows.first().and_then(|r| r.first()).cloned().flatten().as_deref() == Some("t") => {}
                    _ => return Ok(None),
                }
            }
        }
        Ok(Some((format!("{}{made}", &stmt[..from]), later)))
    }

    /// The `INSERT` `head` without those of its values.
    async fn of_insert(
        database: &Arc<Database>,
        state: &SessionState,
        head: &str,
        table: &str,
        part: bool,
        later: &mut LaterCalls,
    ) -> String {
        let plain = || head.trim_end().to_string();
        // Where each list of values stands in `head`.
        let lists: Vec<&str> = match lists_of_insert(head) {
            Some(lists) => lists,
            None => {
                let Some(at) = find_keyword(head, "VALUES", 0) else { return plain() };
                let mut lists = Vec::new();
                let mut rest = head[at + "VALUES".len()..].trim_start();
                while rest.starts_with('(') {
                    let Some(close) = crate::core::sql_scan::matching_close(rest, 0) else { return plain() };
                    lists.push(&rest[1..close]);
                    rest = rest[close + 1..].trim_start();
                    rest = rest.strip_prefix(',').map_or("", str::trim_start);
                }
                // (The only row sees none before it, but for another part's.)
                if lists.len() < 2 && !part {
                    return plain();
                }
                lists
            }
        };
        let (mut out, mut copied) = (String::new(), 0usize);
        for (tuple, list) in lists.iter().enumerate() {
            for (at, item) in split_top_level(list, b',').into_iter().enumerate() {
                let (value, _) = crate::core::rql::lexer_query::split_alias(item.trim());
                if to_be_run(database, state, value, table, false).await {
                    // (Its alias stays, which the query may be sorted by.)
                    let start = value.as_ptr() as usize - head.as_ptr() as usize;
                    out.push_str(&head[copied..start]);
                    out.push_str("NULL");
                    copied = start + value.len();
                    later.values.push(((tuple, at), value.to_string()));
                }
            }
        }
        out.push_str(head[copied..].trim_end());
        out
    }

    /// The value at `place` that was taken out.
    pub(in crate::pgwire) fn value(&self, place: (usize, usize)) -> Option<&str> {
        self.values.iter().find(|(at, _)| *at == place).map(|(_, text)| text.as_str())
    }

    /// The query `source` of an `INSERT` with what was taken out of its list,
    /// for one that is read as it is after all.
    pub(in crate::pgwire) fn put_back(&self, source: &str) -> Option<String> {
        if self.values.is_empty() {
            return None;
        }
        let arms = arms_of(source)?;
        let (mut out, mut copied) = (String::new(), 0usize);
        for (number, arm) in arms.iter().enumerate() {
            if !self.values.iter().any(|((of, _), _)| *of == number) {
                continue;
            }
            let (list, ..) = plain_arm(arm, arms.len())?;
            for (at, item) in split_top_level(list, b',').into_iter().enumerate() {
                let Some(value) = self.value((number, at)) else { continue };
                let (null, _) = crate::core::rql::lexer_query::split_alias(item.trim());
                let start = null.as_ptr() as usize - source.as_ptr() as usize;
                out.push_str(&source[copied..start]);
                out.push_str(value);
                copied = start + null.len();
            }
        }
        out.push_str(&source[copied..]);
        Some(out)
    }
}

/// The rows of `source`, the query of an `INSERT`, as the values of tuples:
/// those that call a function put into the statement (where `asked`, all the
/// queries in its list), or taken out of it (`later`), as expressions still,
/// over the row they are of. `piece` writes any other of its place, its value
/// and its type. `None` for a query that is to be read as it is.
#[allow(clippy::too_many_arguments)]
pub(in crate::pgwire) async fn rows_with_calls(
    database: &Arc<Database>,
    state: &mut SessionState,
    with: &str,
    source: &str,
    later: Option<&LaterCalls>,
    asked: bool,
    as_caller: bool,
    piece: &(dyn Fn(usize, &Option<String>, u32) -> String + Send + Sync),
) -> io::Result<Result<Option<Vec<Vec<String>>>, Failure>> {
    let source = source.trim().trim_end_matches(';').trim_end();
    let Some(arms) = arms_of(source) else { return Ok(Ok(None)) };
    let several = arms.len();
    // (Its clause is read for each of them.)
    if several > 1 && crate::core::sql_scan::may_answer_anew(with) {
        return Ok(Ok(None));
    }
    let read = Box::pin(async {
        let mut all: Vec<OfArm> = Vec::with_capacity(several);
        for (number, arm) in arms.into_iter().enumerate() {
            match Box::pin(rows_of_arm(database, &mut *state, with, arm, (number, several), later, asked, as_caller, piece)).await? {
                Ok(Some(rows)) => all.push(rows),
                Ok(None) => return Ok(Ok(None)),
                Err(e) => return Ok(Err(e)),
            }
        }
        Ok::<_, io::Error>(Ok(Some(all)))
    });
    // All of them at one moment.
    use crate::core::rql::statement_snapshot as snapshot;
    let read = match several > 1 && with.is_empty() && !snapshot::in_scope() {
        true => snapshot::scope(read).await?,
        false => read.await?,
    };
    let all = match read {
        Ok(Some(all)) => all,
        Ok(None) => return Ok(Ok(None)),
        Err(e) => return Ok(Err(e)),
    };
    if several > 1 {
        // Each is written as its own arm gives it, which is what the query
        // gives while a column is of one type in all of them, or a whole
        // number or a decimal in each.
        let width = all.first().map_or(0, |arm| arm.types.len());
        let called = all.iter().any(|arm| arm.types.iter().any(Result::is_err));
        if !called || all.iter().any(|arm| arm.types.len() != width) {
            return Ok(Ok(None));
        }
        for at in 0..width {
            let of = |arm: &OfArm| arm.types.get(at).and_then(|told| told.as_ref().ok()).copied();
            let first = all.first().and_then(of);
            if all.iter().all(|arm| of(arm) == first) {
                continue;
            }
            for arm in &all {
                let decimal = match arm.types.get(at) {
                    Some(Ok(oid)) => is_decimal(*oid),
                    Some(Err(call)) => gives_a_decimal(database, state, with, call).await?,
                    None => false,
                };
                if !decimal {
                    return Ok(Ok(None));
                }
            }
        }
    }
    Ok(Ok(Some(all.into_iter().flat_map(|arm| arm.rows).collect())))
}

/// The rows of one query of an `INSERT`, and the type of each column, or what
/// is worked out for it at each row's turn, with the `FROM` it is over.
struct OfArm {
    rows: Vec<Vec<String>>,
    types: Vec<Result<u32, String>>,
}

fn is_decimal(oid: u32) -> bool {
    matches!(oid, 20 | 21 | 23 | 1700)
}

/// Whether `call`, a value with its `FROM`, is a whole number or a decimal.
/// It is not run to be asked: a function says what it returns.
async fn gives_a_decimal(database: &Arc<Database>, state: &mut SessionState, with: &str, call: &str) -> io::Result<bool> {
    use crate::core::rql::functions;
    let names = functions::called_routines(database, call);
    if names.is_empty() {
        let told = Box::pin(query_resolved(database, state, &format!("{with}SELECT {call} WHERE FALSE"))).await?;
        return Ok(told.is_ok_and(|told| told.types.first().is_some_and(|oid| is_decimal(*oid))));
    }
    if call.contains(['\'', '|', ':']) || contains_ignore_ascii_case(call, b"cast") {
        return Ok(false);
    }
    for name in names {
        let loaded = Box::pin(functions::load(database, Some(&name), state.current_tx())).await.unwrap_or_default();
        let whole = |of: &str| ["smallint", "integer", "int", "bigint", "numeric", "int2", "int4", "int8"].iter().any(|t| of.trim().eq_ignore_ascii_case(t));
        if loaded.is_empty() || !loaded.iter().all(|routine| whole(&routine.return_type)) {
            return Ok(false);
        }
    }
    Ok(true)
}

/// [`rows_with_calls`] of `source`, which is the arm `number` of `several`.
#[allow(clippy::too_many_arguments)]
async fn rows_of_arm(
    database: &Arc<Database>,
    state: &mut SessionState,
    with: &str,
    source: &str,
    (number, several): (usize, usize),
    later: Option<&LaterCalls>,
    asked: bool,
    as_caller: bool,
    piece: &(dyn Fn(usize, &Option<String>, u32) -> String + Send + Sync),
) -> io::Result<Result<Option<OfArm>, Failure>> {
    let Some((list, joined, rest)) = plain_arm(source, several) else { return Ok(Ok(None)) };
    let written: Vec<&str> = split_top_level(list, b',').into_iter().map(str::trim).collect();
    let items: Vec<(&str, Option<String>)> = written.iter().map(|item| crate::core::rql::lexer_query::split_alias(item)).collect();
    let calls: Vec<Option<&str>> = items
        .iter()
        .enumerate()
        .map(|(at, (item, _))| later.and_then(|l| l.value((number, at))).or_else(|| (asked && asks(item)).then_some(*item)))
        .collect();
    let stars: Vec<usize> = items.iter().enumerate().filter(|(_, (item, _))| *item == "*" || item.ends_with(".*")).map(|(at, _)| at).collect();
    if (several < 2 && calls.iter().all(Option::is_none))
        || stars.len() > 1
        || calls.iter().flatten().any(|call| asks_a_window(call) || of_one_row(call))
        || items.iter().any(|(item, _)| of_one_row(item))
    {
        return Ok(Ok(None));
    }
    // Rows in the order of such a value have it worked out first.
    if let Some(order) = find_keyword(rest, "ORDER", 0) {
        let sorted = split_top_level(rest[order + "ORDER".len()..].trim_start().get("BY".len()..).unwrap_or(""), b',');
        for term in sorted {
            let word = term.split_whitespace().next().unwrap_or("").trim_matches('"');
            let by = |at: usize| calls.get(at).is_some_and(Option::is_some);
            let named = items.iter().position(|(_, alias)| alias.as_deref().is_some_and(|a| a.eq_ignore_ascii_case(word)));
            let itself = asks(term) || calls.iter().flatten().any(|call| term.trim_start().starts_with(call));
            // (Beside a `*` a number counts its columns too.)
            if itself || word.parse::<usize>().is_ok_and(|n| !stars.is_empty() || n > 0 && by(n - 1)) || named.is_some_and(by) {
                return Ok(Ok(None));
            }
        }
    }
    let called = calls.iter().flatten().copied().collect::<Vec<_>>().join(", ");
    let beside = match joined.is_empty() || called.is_empty() {
        true => Vec::new(),
        false => match Box::pin(returned_beside(database, state, with, joined, joined, &called, "", &[])).await? {
            Ok(Some(beside)) => beside,
            Ok(None) => return Ok(Ok(None)),
            Err(e) => return Ok(Err(e)),
        },
    };
    // (A column a join has once is not one of either side.)
    if !beside.is_empty() && merged_by(joined) != Merged::None {
        return Ok(Ok(None));
    }
    // (With their aliases, which the query may be sorted by; what is read
    // beside them has names of its own, so that it is not.)
    let mut read: Vec<String> =
        written.iter().zip(&calls).map(|(item, call)| if call.is_some() { "NULL".to_string() } else { item.to_string() }).collect();
    for (at, (label, column)) in beside.iter().flat_map(|b| b.columns.iter().map(move |(c, _)| (&b.label, c))).enumerate() {
        read.push(format!("{}.{} AS beside_{at}_", quote_ident(label), quote_ident(column)));
    }
    let text = format!("{with}SELECT {} {rest}", read.join(", "));
    let found = match as_caller {
        true => Box::pin(query_resolved_as_caller(database, state, &text, &[])).await?,
        false => Box::pin(query_resolved(database, state, &text)).await?,
    };
    let found = match found {
        Ok(found) => found,
        Err(e) => return Ok(Err(failure(e))),
    };
    let beside_at = found.types.len().saturating_sub(beside.iter().map(|b| b.columns.len()).sum::<usize>());
    // How many columns the `*` has.
    let starred = (beside_at + 1).saturating_sub(items.len());
    let from = if joined.is_empty() { String::new() } else { format!(" FROM {joined}") };
    let mut types: Vec<Result<u32, String>> = Vec::with_capacity(beside_at);
    for (item, call) in calls.iter().enumerate() {
        for _ in 0..if stars.contains(&item) { starred } else { 1 } {
            types.push(match call {
                Some(call) => Err(format!("({call}){from}")),
                None => Ok(found.types.get(types.len()).copied().unwrap_or(0)),
            });
        }
    }
    let mut rows = Vec::with_capacity(found.rows.len());
    for row in found.rows {
        let mut tuple: Vec<String> = Vec::with_capacity(beside_at);
        let mut at = 0usize;
        for (item, call) in calls.iter().enumerate() {
            let width = if stars.contains(&item) { starred } else { 1 };
            for at in at..at + width {
                let text = match call {
                    Some(call) => format!("(SELECT ({call}){})", beside_row(&beside, row.get(beside_at..).unwrap_or_default())),
                    None => piece(tuple.len(), row.get(at).unwrap_or(&None), found.types.get(at).copied().unwrap_or(0)),
                };
                tuple.push(text);
            }
            at += width;
        }
        let bytes = tuple.iter().map(|text| (std::mem::size_of::<String>() + text.len()) as u64).sum();
        if let Err(e) = crate::core::cancel::charge(bytes) {
            return Ok(Err(failure(e.as_str().to_string())));
        }
        rows.push(tuple);
    }
    Ok(Ok(Some(OfArm { rows, types })))
}

/// A value of an `UPDATE`'s `SET` list, or its condition, worked out for each
/// row by itself.
pub(super) struct Own<'a> {
    /// The column it is for.
    pub(super) column: String,
    /// What is asked; for one of `SET (a, b) = (SELECT …)` the whole of the
    /// row's query.
    expression: String,
    /// Which column of that row it is, the first being 1.
    of_row: Option<usize>,
    /// The client's text still, held to its rights.
    as_caller: bool,
    read: ReadInReturning<'a>,
}

/// The rows such queries gave for the row being written, each by its query
/// with the types of its columns: one is run once, whatever columns take
/// their values of it.
pub(super) type RowsGiven = Vec<(String, Vec<u32>, Vec<Option<String>>)>;

impl<'a> Own<'a> {
    pub(super) async fn new(
        database: &'a Arc<Database>,
        state: &SessionState,
        with: &str,
        column: &str,
        expression: &str,
        as_caller: bool,
    ) -> Own<'a> {
        let expression = expression.trim();
        let whole = expression.starts_with('(') && crate::core::sql_scan::matching_close(expression, 0) == Some(expression.len() - 1);
        let row = whole.then(|| crate::core::sql_scan::row_value_at(&expression[1..expression.len() - 1])).flatten();
        let (of_row, expression) = match row {
            Some((column, row)) => (Some(column), format!("({row})")),
            None => (None, expression.to_string()),
        };
        let read = ReadInReturning::of(database, with, &expression, state.current_tx()).await;
        Own { column: column.to_string(), expression, of_row, as_caller, read }
    }

    /// Its type and its value for the row `old`, which goes by `known_as`,
    /// and the row it is joined to; read under `began`, or as of now. `given` is what this row's others
    /// have asked.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn value(
        &self,
        database: &Arc<Database>,
        state: &mut SessionState,
        with: &str,
        known_as: &str,
        old: &Values,
        fields: &[SchemaField],
        (beside, joined_row): (&[Beside], &[Option<String>]),
        began: Option<crate::core::mvcc::Visibility>,
        given: &mut RowsGiven,
    ) -> io::Result<Result<(u32, Option<String>), Failure>> {
        let of = |types: &[u32], row: &[Option<String>], column: usize| {
            (types.get(column - 1).copied().unwrap_or(0), row.get(column - 1).cloned().flatten())
        };
        if let Some(column) = self.of_row
            && let Some((_, types, row)) = given.iter().find(|(asked, ..)| *asked == self.expression)
        {
            return Ok(Ok(of(types, row, column)));
        }
        let row = ReturningRow { target: known_as, event: Event::Update, old: Some(old), new: Some(old), beside };
        let written = match project(&self.read, &self.expression, &row, fields) {
            Ok(written) => written,
            Err(e) => return Ok(Err(e)),
        };
        // A function that writes is run for a call given values alone.
        let given_values = match self.as_caller && self.of_row.is_none() {
            true => with_values(&written, beside, joined_row),
            false => None,
        };
        let (written, beside) = match given_values {
            Some(text) => (text, &[][..]),
            None => (written, beside),
        };
        let query = written.trim().strip_prefix('(').and_then(|q| q.strip_suffix(')')).filter(|_| self.of_row.is_some());
        let text = match query {
            Some(query) => format!("{with}{query}"),
            None if self.column.is_empty() => {
                format!("{with}SELECT CASE WHEN {written} THEN TRUE ELSE FALSE END{}", beside_row(beside, joined_row))
            }
            None => format!("{with}SELECT {written}{}", beside_row(beside, joined_row)),
        };
        let run = async {
            match self.as_caller {
                true => query_resolved_as_caller(database, state, &text, &[]).await,
                false => query_resolved(database, state, &text).await,
            }
        };
        let found = match began {
            Some(began) => crate::core::rql::statement_snapshot::under(Some(began), Box::pin(run)).await?,
            None => fresh(Box::pin(run)).await?,
        };
        Ok(match found {
            Ok(found) if query.is_some() => {
                if found.rows.len() > 1 {
                    return Ok(Err(failure(crate::core::rql::subquery::MORE_THAN_ONE_ROW.to_string())));
                }
                let row = found.rows.into_iter().next().unwrap_or_default();
                let value = of(&found.types, &row, self.of_row.unwrap_or(1));
                given.push((self.expression.clone(), found.types, row));
                Ok(value)
            }
            Ok(found) => {
                let value = found.rows.into_iter().next().and_then(|row| row.into_iter().next()).flatten();
                Ok((found.types.first().copied().unwrap_or(0), value))
            }
            Err(e) => Err(failure(e)),
        })
    }
}

/// `text`, which asks no query, with the columns of the relations `beside` as
/// their `values`; `None` where it names none of them, or one whose type is
/// not known.
fn with_values(text: &str, beside: &[Beside], values: &[Option<String>]) -> Option<String> {
    use crate::core::rql::lock_set::{Tok, column_key, is_kw, tokens_spanned};
    let mut left = values.iter();
    let columns: Vec<(&str, &str, Option<&str>, &Option<String>)> = beside
        .iter()
        .flat_map(|b| b.columns.iter().map(move |(c, cast)| (b.label.as_str(), c.as_str(), cast.as_deref())))
        .map(|(label, column, cast)| Some((label, column, cast, left.next()?)))
        .collect::<Option<_>>()?;
    let (toks, spans) = tokens_spanned(text);
    let mut taken: Vec<(std::ops::Range<usize>, String)> = Vec::new();
    let mut i = 0;
    while i < toks.len() {
        let at = i;
        i += 1;
        let Tok::Word { text: word, quoted } = &toks[at] else { continue };
        let name = column_key(word, *quoted);
        if at > 0 && toks[at - 1] == Tok::Punct('.') {
            continue;
        }
        let found = match (toks.get(at + 1), toks.get(at + 2)) {
            (Some(Tok::Punct('.')), Some(Tok::Word { text: column, quoted })) => {
                let column = column_key(column, *quoted);
                i = at + 3;
                columns.iter().find(|(label, of, ..)| *label == name && *of == column)
            }
            // (Not a call, or the type of a cast or a constant.)
            (Some(Tok::Punct('.' | '(') | Tok::Other), _) => continue,
            _ if at > 0 && (is_kw(&toks[at - 1], "AS") || matches!(toks[at - 1], Tok::Punct(':'))) => continue,
            _ => columns.iter().find(|(_, of, ..)| *of == name),
        };
        let Some((_, _, cast, value)) = found else { continue };
        taken.push((spans[at].start..spans[i - 1].end, literal(value, Some((*cast)?))));
    }
    (!taken.is_empty()).then(|| with_taken(text, &taken))
}

/// Whether `text`, part of a write of `target`, holds a query of its own that
/// reads the row and may answer otherwise each time it is asked.
pub(super) fn differs_by_row(text: &str, target: &str) -> bool {
    use crate::core::rql::subquery::find_correlated_scalar_subquery;
    crate::core::sql_scan::may_answer_anew(text) && find_correlated_scalar_subquery(&format!("SELECT 1 FROM {target} WHERE {text}")).is_some()
}

/// Whether the `UPDATE` or `DELETE` `stmt` of a table without a key asks such
/// a query where the engine, which names the rows by all their values, does
/// not run it for each: in its condition, within an expression it sets, or
/// where two rows of the table are alike, which it gives one answer.
pub(in crate::pgwire) async fn of_rows_alike(database: &Arc<Database>, state: &mut SessionState, stmt: &str) -> io::Result<bool> {
    use crate::core::rql::correlated::RowKey;
    let text = crate::core::sql_scan::after_leading_comments(stmt).trim_start();
    if !["UPDATE", "DELETE"].iter().any(|verb| starts_with_keyword(text, verb)) || !asks(text) || !crate::core::sql_scan::may_answer_anew(text) {
        return Ok(false);
    }
    // With the row's columns that a query names bare told from its own.
    let qualified = crate::core::rql::outer_columns::qualify_in(database, text);
    let text = qualified.as_deref().unwrap_or(text);
    let head = crate::core::rql::lexer_ir::returning_split(text).map_or(text, |(head, _)| head);
    let Some(target) = crate::core::rql::policies::write_target(head) else { return Ok(false) };
    if target.joined.is_some() {
        return Ok(false);
    }
    let condition = find_keyword(head, "WHERE", 0).map_or("", |at| &head[at + "WHERE".len()..]);
    let set = crate::core::rql::lexer_ur::assignments_of_update(head).unwrap_or_default();
    let asked: Vec<&str> = set.iter().map(|(_, value)| value.trim()).filter(|value| differs_by_row(value, &target.text)).collect();
    let in_condition = differs_by_row(condition, &target.text);
    if asked.is_empty() && !in_condition {
        return Ok(false);
    }
    let table = crate::core::sql_scan::bare_name(target.text.split_whitespace().next().unwrap_or(""));
    let (key, fields, column_only) = match database.schema_view(&table) {
        Some(view) => (key_columns(view.schema()), view.schema().fields.clone(), view.schema().special.is_column_only()),
        None => return Ok(false),
    };
    if key.is_some() {
        return Ok(false);
    }
    let whole = |value: &&str| value.starts_with('(') && crate::core::sql_scan::matching_close(value, 0) == Some(value.len() - 1);
    if in_condition || !asked.iter().all(whole) {
        return Ok(true);
    }
    // (Those of a column-only table are the engine's to refuse.)
    if column_only {
        return Ok(false);
    }
    let Some(alike) = RowKey::of(&fields, None).alike(&table, text) else { return Ok(false) };
    let found = crate::core::rql::statement_snapshot::apart(Box::pin(query_resolved(database, state, &format!("{alike} LIMIT 1")))).await?;
    Ok(found.is_ok_and(|found| !found.rows.is_empty()))
}
