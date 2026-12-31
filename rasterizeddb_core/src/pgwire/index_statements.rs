//! What a `CREATE INDEX` and a `DROP INDEX` name, looked up before the engine
//! is handed either: an index written without a name is given the first free
//! one PostgreSQL would (`t_a_idx`, `t_a_idx1`), a view takes no index, and an
//! index to drop has to be there, under the case it is written in.

use super::*;
use crate::core::rql::lock_set::{self, Tok};
use crate::core::rql::{temp_views, unique_key};
use crate::core::rql::views::{ViewKind, quote_ident};

type Failure = (&'static str, String);

/// Whether `stmt` is a `CREATE [UNIQUE] INDEX`.
pub(super) fn is_create(stmt: &str) -> bool {
    let text = crate::core::sql_scan::after_leading_comments(stmt).trim_start();
    crate::core::sql_scan::starts_with_keyword(text, "CREATE") && {
        let rest = text["CREATE".len()..].trim_start();
        ["INDEX", "UNIQUE"].iter().any(|w| crate::core::sql_scan::starts_with_keyword(rest, w))
    }
}

/// The `CREATE INDEX` `stmt` with a name where it gives none; `None` where it
/// is to run as written.
pub(super) async fn as_meant(database: &Arc<Database>, state: &SessionState, stmt: &str) -> Result<Option<String>, Failure> {
    let text = crate::core::sql_scan::after_leading_comments(stmt).trim_start();
    let (toks, spans) = lock_set::tokens_spanned(text);
    let kw = |i: usize, w: &str| toks.get(i).is_some_and(|t| lock_set::is_kw(t, w));
    let mut at = if kw(1, "UNIQUE") { 2 } else { 1 };
    if !kw(0, "CREATE") || !kw(at, "INDEX") {
        return Ok(None);
    }
    at += 1;
    if kw(at, "CONCURRENTLY") {
        at += 1;
    }
    let if_not_exists = kw(at, "IF") && kw(at + 1, "NOT") && kw(at + 2, "EXISTS");
    if if_not_exists {
        at += 3;
    }
    let unnamed = kw(at, "ON");
    let Some(on) = (at..toks.len()).find(|&i| kw(i, "ON")) else { return Ok(None) };
    let Some((table, _, _)) = lock_set::relation_span_at(&toks, on + 1) else { return Ok(None) };
    let tx = state.current_tx();
    if !database.has_table(&table)
        && let Some(kind) = kind_of(database, &table, tx).await
    {
        let message = format!(
            "cannot create index on relation \"{}\" (DETAIL: This operation is not supported for {kind}s)",
            crate::core::sql_scan::shown_spaces(&table)
        );
        return Err(("42809", message));
    }
    if let Some(message) = missing_column(database, &table, text, &toks, &spans, on) {
        return Err(("42703", message));
    }
    if !unnamed {
        let Some((name, first, next)) = lock_set::relation_span_at(&toks, at) else { return Ok(None) };
        // An index of a temporary table is its session's, as the table is:
        // two sessions could not each make `i` on their own.
        if temp_views::as_shown(&name).is_none()
            && state.temp_tables.iter().any(|t| t.real == table)
            && let Some(own) = temp_views::beside(&table, &name)
            && let (Some(from), Some(to)) = (spans.get(first), spans.get(next - 1))
        {
            return Ok(Some(format!("{}{}{}", &text[..from.start], quote_ident(&own), &text[to.end..])));
        }
        if !if_not_exists && kind_of(database, &name, tx).await.is_some() {
            return Err(("42P07", format!("relation \"{}\" already exists", crate::core::sql_scan::shown_spaces(&name))));
        }
        return Ok(None);
    }
    let Some(mut keys) = keys_of(text) else { return Ok(None) };
    // The columns an INCLUDE carries are in the name too.
    if let Some(include) = lock_set::find_at_depth(&toks, on + 1..toks.len(), |i| kw(i, "INCLUDE"))
        && toks.get(include + 1) == Some(&Tok::Punct('('))
    {
        let end = lock_set::past_parens(&toks, include + 1);
        keys.extend(toks[include + 2..end.min(toks.len())].iter().filter_map(|t| match t {
            Tok::Word { text, quoted } => Some(lock_set::column_key(text, *quoted)),
            _ => None,
        }));
    }
    let table = database.resolve_key(&table).unwrap_or(table);
    let stem = format!("{table}_{}", numbered(keys).join("_"));
    let taken = every(database, state).await;
    let mut n = 0usize;
    let name = loop {
        let label = if n == 0 { "_idx".to_string() } else { format!("_idx{n}") };
        let name = unique_key::name_with_label(&stem, &label);
        if !taken.iter().any(|i| i.stored.eq_ignore_ascii_case(&name))
            && !super::sequence_statements::relation_taken(database, &name, tx).await
        {
            break name;
        }
        n += 1;
    };
    let Some(before) = spans.get(on).map(|s| s.start) else { return Ok(None) };
    Ok(Some(format!("{}{} {}", &text[..before], quote_ident(&name), &text[before..])))
}

/// PostgreSQL's refusal of the `CREATE INDEX` `text` for a column its keys or
/// its predicate name that `table` has not: an index over an expression that
/// is only recorded was made over anything.
fn missing_column(
    database: &Database,
    table: &str,
    text: &str,
    toks: &[Tok<'_>],
    spans: &[std::ops::Range<usize>],
    on: usize,
) -> Option<String> {
    use crate::core::rql::{executor::unknown_column, expr, generated};
    use crate::core::sql_scan::{matching_close, shown_spaces, split_top_level};
    let view = database.schema_view(table)?;
    let fields: Vec<crate::core::row::schema::SchemaField> = view.schema().fields.iter().filter(|f| !f.is_deleted).cloned().collect();
    let list = (on..toks.len()).find(|&i| toks[i] == Tok::Punct('('))?;
    let open = spans.get(list)?.start;
    let close = matching_close(text, open)?;
    for item in split_top_level(&text[open + 1..close], b',') {
        let item = item.trim();
        let (words, _) = lock_set::tokens_spanned(item);
        let Some(first) = words.first() else { continue };
        // An expression to the end of its parentheses: what follows is how
        // it is ordered.
        if (*first == Tok::Punct('(') || words.get(1) == Some(&Tok::Punct('(')))
            && let Some(end) = item.find('(').and_then(|at| matching_close(item, at))
        {
            let expression = &item[..=end];
            if generated::parse_expression(expression, &fields).is_err()
                && let Some(missing) = unknown_column(expression, &fields)
            {
                return Some(missing);
            }
        } else if let Tok::Word { text: word, quoted } = first
            && matches!(words.get(1), None | Some(Tok::Word { .. }))
        {
            let name = lock_set::column_key(word, *quoted);
            let same = |f: &str| f.eq_ignore_ascii_case(&name) || shown_spaces(f).eq_ignore_ascii_case(&name);
            // (A dump's index over what a `search_text` column keeps beside it
            // comes before the column has it.)
            let of_a_search = crate::core::search::companion_of(&name).is_some_and(|(base, _)| fields.iter().any(|f| f.name.eq_ignore_ascii_case(base)));
            if !of_a_search && !fields.iter().any(|f| same(&f.name)) {
                return Some(format!("column \"{}\" does not exist", shown_spaces(&name)));
            }
        }
    }
    let after = lock_set::past_parens(toks, list);
    let at = lock_set::find_at_depth(toks, after..toks.len(), |i| lock_set::is_kw(&toks[i], "WHERE"))?;
    let predicate = text[spans.get(at)?.end..].trim().trim_end_matches(';');
    match expr::parse_cond(predicate, &fields) {
        Ok(_) => None,
        Err(_) => unknown_column(predicate, &fields),
    }
}

/// The keys an unnamed index is named after, those of one that is only
/// recorded (`declared_indexes`) too.
fn keys_of(text: &str) -> Option<Vec<String>> {
    if let Some(keys) = crate::core::rql::expression_key::labels(text) {
        return Some(keys);
    }
    let Some(index) = crate::core::index::ddl::parse_create(text) else {
        let recorded = crate::core::rql::declared_indexes::parse_create(text)?;
        return Some(crate::core::rql::declared_indexes::key_names(&recorded.items));
    };
    let index = index.ok()?;
    Some(index.label.map_or(index.columns, |label| vec![label]))
}

/// `keys` with a name that comes again numbered: `a`, `a1`.
fn numbered(keys: Vec<String>) -> Vec<String> {
    let mut out: Vec<String> = Vec::with_capacity(keys.len());
    for key in keys {
        let mut name = key.clone();
        let mut n = 0;
        while out.contains(&name) {
            n += 1;
            name = format!("{key}{n}");
        }
        out.push(name);
    }
    out
}

/// An index there is: the name it is stored under, and the one its session
/// knows it by, another for one of a temporary table named after it.
struct Index {
    stored: String,
    shown: String,
}

/// Every index the session may name, a constraint's among them.
async fn every(database: &Arc<Database>, state: &SessionState) -> Vec<Index> {
    use crate::core::rql::{cte::SESSION_TABLE_PREFIX, declared_indexes};
    let gone = state.transaction.as_ref().map(|t| database.block_drops_pending(t.id)).unwrap_or_default();
    let mut out: Vec<Index> = Vec::new();
    let of = |table: &str| state.temp_tables.iter().any(|t| t.real == table);
    let shown = |own: bool, stored: &str| match own {
        true => temp_views::as_shown(stored).unwrap_or_else(|| stored.to_string()),
        false => stored.to_string(),
    };
    database.each_schema(|table, schema| {
        let own = of(table);
        if table.starts_with(crate::core::database::block_ddl::ASIDE_PREFIX)
            || (!own && table.starts_with(SESSION_TABLE_PREFIX))
            || gone.iter().any(|t| t == table)
        {
            return;
        }
        let secondary = schema.secondary_indexes.iter().filter(|i| !i.is_deleted).map(|i| i.name.clone());
        let paths = schema.path_indexes.iter().filter(|i| !i.is_deleted).map(|i| i.name.clone());
        let keys = schema.unique_keys.iter().filter(|k| !k.is_deleted).map(|k| k.name.clone());
        let primary = unique_key::primary_key_of_named(schema, table).map(|k| k.name);
        let inline = schema.fields.iter().filter(|f| !f.is_deleted && f.is_unique).map(|f| unique_key::implicit_key_name(table, &f.name));
        for stored in secondary.chain(paths).chain(keys).chain(primary).chain(inline) {
            out.push(Index { shown: shown(own, &stored), stored });
        }
    });
    for declared in declared_indexes::load(database, state.current_tx()).await {
        let own = of(&declared.table);
        if (!own && declared.table.starts_with(SESSION_TABLE_PREFIX)) || gone.contains(&declared.table) {
            continue;
        }
        out.push(Index { shown: shown(own, &declared.name), stored: declared.name });
    }
    out
}

/// The names every index the session may name is stored under.
pub(super) async fn stored_names(database: &Arc<Database>, state: &SessionState) -> Vec<String> {
    every(database, state).await.into_iter().map(|i| i.stored).collect()
}

/// Whether the session may name an index `name`.
pub(super) async fn is_there(database: &Arc<Database>, state: &SessionState, name: &str) -> bool {
    every(database, state).await.iter().any(|i| i.stored.eq_ignore_ascii_case(name) || i.shown.eq_ignore_ascii_case(name))
}

/// The index of a temporary table that the session calls `name`; `None` for
/// any other index.
pub(super) async fn of_a_temporary(database: &Arc<Database>, state: &SessionState, name: &str) -> Option<String> {
    if state.temp_tables.is_empty() {
        return None;
    }
    let there = every(database, state).await;
    there.into_iter().find(|i| i.shown == name && i.stored != i.shown).map(|i| i.stored)
}

/// The two names of an `ALTER INDEX from RENAME TO to` as they are stored,
/// and whether the index is of a temporary table; refused where `to` is the
/// name of another relation.
pub(super) async fn renamed(database: &Arc<Database>, state: &SessionState, from: String, to: String) -> Result<(String, String, bool), Failure> {
    let shown_to = to.clone();
    let (from, to, temporary) = match of_a_temporary(database, state, &from).await {
        Some(real) => {
            let to = temp_views::beside(&real, &to).unwrap_or(to);
            (real, to, true)
        }
        None => (from, to, false),
    };
    let tx = state.current_tx();
    let there = every(database, state).await;
    let is = |name: &str| there.iter().any(|i| i.stored.eq_ignore_ascii_case(name));
    if is(&from) && (is(&to) || (!temporary && super::sequence_statements::relation_taken(database, &to, tx).await)) {
        return Err(("42P07", format!("relation \"{}\" already exists", crate::core::sql_scan::shown_spaces(&shown_to))));
    }
    Ok((from, to, temporary))
}

/// The noun of the relation `name` that is no index, if there is one.
async fn kind_of(database: &Arc<Database>, name: &str, tx: Option<TxId>) -> Option<&'static str> {
    use crate::core::rql::{sequence_catalog, views};
    match views::lookup(database, name, tx).await {
        Ok(Some(view)) if view.kind == ViewKind::View => Some("view"),
        Ok(Some(_)) => Some("materialized view"),
        _ if database.has_table(name) => Some("table"),
        _ if sequence_catalog::exists(database, name, tx).await => Some("sequence"),
        _ => None,
    }
}

/// The refusal of a statement that drops the `said` kind of relation, when
/// `name` is one of another.
pub(super) async fn wrong_kind(database: &Arc<Database>, name: &str, said: &str, tx: Option<TxId>) -> Option<Failure> {
    let kind = match kind_of(database, name, tx).await {
        Some(kind) => kind,
        None if database.index_owner(name).is_some() => "index",
        None => return None,
    };
    if kind == said {
        return None;
    }
    let article = |noun: &str| if noun == "index" { "an" } else { "a" };
    let message = format!(
        "\"{}\" is not {} {said} (HINT: Use DROP {} to remove {} {kind}.)",
        crate::core::sql_scan::shown_spaces(name),
        article(said),
        kind.to_ascii_uppercase(),
        article(kind)
    );
    Some(("42809", message))
}

/// The names a `DROP INDEX` gives, each with whether it is in quotes, and
/// whether it says `IF EXISTS`; `None` for any other statement.
pub(super) fn dropped(stmt: &str) -> Option<(Vec<(String, bool)>, bool)> {
    let (toks, _) = lock_set::tokens_spanned(stmt);
    let kw = |i: usize, w: &str| toks.get(i).is_some_and(|t| lock_set::is_kw(t, w));
    if !(kw(0, "DROP") && kw(1, "INDEX")) {
        return None;
    }
    let mut at = if kw(2, "CONCURRENTLY") && toks.len() > 3 { 3 } else { 2 };
    let if_exists = kw(at, "IF") && kw(at + 1, "EXISTS");
    if if_exists {
        at += 2;
    }
    let mut names = Vec::new();
    loop {
        let (name, _, next) = lock_set::relation_span_at(&toks, at)?;
        let quoted = matches!(toks.get(next - 1), Some(Tok::Word { quoted: true, .. }));
        names.push((if quoted { name } else { name.to_ascii_lowercase() }, quoted));
        if toks.get(next) != Some(&Tok::Punct(',')) {
            return Some((names, if_exists));
        }
        at = next + 1;
    }
}

/// The names the indexes `names` are stored under, without those that
/// `IF EXISTS` passes over.
pub(super) async fn found(
    database: &Arc<Database>,
    state: &SessionState,
    names: &[(String, bool)],
    if_exists: bool,
) -> Result<Vec<String>, Failure> {
    let tx = state.current_tx();
    let there = every(database, state).await;
    let gone = super::sequence_statements::dropped_in_block(database, tx);
    let mut out: Vec<String> = Vec::new();
    for (name, quoted) in names {
        // (A temporary table's is before any other.)
        let exact = there.iter().find(|i| i.shown == *name && i.stored != i.shown).or_else(|| there.iter().find(|i| i.stored == *name));
        // One that 1.2.9 kept with the capitals it was written with.
        let mut folded = there.iter().filter(|i| i.shown.eq_ignore_ascii_case(name));
        let one = folded.next().filter(|_| folded.next().is_none());
        let index = match exact.or(one.filter(|_| !quoted)) {
            Some(index) => Some(index.stored.clone()),
            // A `search_text` column's, which is told of where it is dropped.
            None if name.starts_with("rdb_search") => Some(name.clone()),
            None if one.is_some() => None,
            // One that only a parent's statements know.
            None => match super::privilege_statements::table_of_index(database, name, tx).await {
                // (Nor one of a table that this block has dropped.)
                Ok(table) => table
                    .filter(|t| !t.starts_with(crate::core::rql::cte::SESSION_TABLE_PREFIX) && !gone.iter().any(|g| g.eq_ignore_ascii_case(t)))
                    .map(|_| name.clone()),
                Err(e) => return Err((sqlstate_for(&e), e)),
            },
        };
        if let Some(index) = index {
            if !out.contains(&index) {
                out.push(index);
            }
            continue;
        }
        let shown = crate::core::sql_scan::shown_spaces(name);
        let real = state.temp_tables.iter().find(|t| t.name == *name).map_or(name.as_str(), |t| t.real.as_str());
        if let Some(refusal) = wrong_kind(database, real, "index", tx).await {
            return Err(refusal);
        }
        if !if_exists {
            return Err(("42704", format!("index \"{shown}\" does not exist")));
        }
        crate::core::notice::push("NOTICE", "00000", format!("index \"{shown}\" does not exist, skipping"));
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_names_of_a_drop_keep_their_case_in_quotes_alone() {
        let of = |sql: &str| dropped(sql).map(|(names, if_exists)| (names.into_iter().map(|(n, q)| format!("{n}{}", if q { "!" } else { "" })).collect::<Vec<_>>().join(" "), if_exists));
        for (sql, expected) in [
            ("DROP INDEX A", Some(("a", false))),
            ("drop index if exists public.\"A\", b cascade", Some(("A! b", true))),
            ("DROP INDEX CONCURRENTLY i", Some(("i", false))),
            ("DROP INDEX concurrently", Some(("concurrently", false))),
            ("DROP TABLE a", None),
        ] {
            assert_eq!(of(sql), expected.map(|(names, if_exists)| (names.to_string(), if_exists)), "{sql}");
        }
    }

    #[test]
    fn a_key_named_twice_is_numbered() {
        let of = |keys: &[&str]| numbered(keys.iter().map(|k| k.to_string()).collect()).join("_");
        assert_eq!(of(&["a", "b"]), "a_b");
        assert_eq!(of(&["expr", "a", "expr", "expr"]), "expr_a_expr1_expr2");
    }
}
