//! Writes through views: which table a write of a view reaches, whose rights
//! and policies it is held to there, and what its new rows are checked
//! against.
//!
//! [`rewrite`] turns the statement into one of the table, a view at a time
//! (`rql::view_targets`), and the statement is run again as that. The role
//! that writes was asked for its rights on the view it named; each view's
//! owner is asked here for his on what the view reads, or the role itself
//! where the view is `security_invoker`. What the statement is held to at the
//! table goes with it as [`Through`].

use super::*;
use crate::core::rql::cte::CteDef;
use crate::core::rql::lock_set::relation_references;
use crate::core::rql::policies::{self, RowChecks};
use crate::core::rql::view_marks::{Marks, Who};
use crate::core::rql::view_settings::CheckOption;
use crate::core::rql::view_targets::{self, Target, Template, Verb, ViewCheck};
use crate::core::rql::views::{self, ViewDef, ViewKind, quote_ident};
use crate::core::rql::triggers::{self, Event, Timing};
use crate::core::rql::whole_rows::Column;
use crate::core::rql::{call_scope, privileges};
use std::collections::HashMap;

type Refusal = (&'static str, String);

/// The condition of a view that is written, until its table is known.
struct Pending {
    view: String,
    /// Over what the last view of the chain reads.
    condition: Template,
    /// New rows must pass it, or the row an `ON CONFLICT DO UPDATE` changes.
    checked: bool,
    shown: bool,
    /// The rows an `UPDATE` or a `DELETE` works on must pass it first.
    ahead: bool,
}

/// Views over views are followed no further than reads of them are.
const DEEPEST: usize = 64;

/// What the writes of a statement that came through views are held to at
/// their tables: each that is held to something.
#[derive(Debug, Clone, Default)]
pub(super) struct Through {
    parts: Vec<Held>,
}

/// What one write that came through a view is held to at its table.
#[derive(Debug, Clone, Default)]
struct Held {
    /// Which write of the statement, as in [`RowChecks::part`].
    part: Option<usize>,
    /// Whose policies hold the rows: the view's owner's. `None` where they
    /// are the session's own.
    writer: Option<policies::Writer>,
    /// The conditions its new rows must pass, those of the innermost view
    /// first.
    checks: Vec<ViewCheck>,
    /// The conditions the row an `ON CONFLICT DO UPDATE` changes must pass,
    /// in the same order.
    shown: Vec<ViewCheck>,
    /// Those the rows of an `UPDATE` or a `DELETE` must pass before the rest
    /// is asked of them, in the same order (`rql::held_rows`).
    rows: Vec<ViewCheck>,
}

impl Through {
    /// Whom each write is done as, where that is not the session.
    pub(super) fn writers(&self) -> Vec<policies::Writer> {
        self.parts.iter().filter_map(|held| held.writer.clone()).collect()
    }

    /// The conditions the new rows of the statement itself must pass.
    pub(super) fn checks(&self) -> &[ViewCheck] {
        self.parts.iter().find(|held| held.part.is_none()).map_or(&[], |held| &held.checks)
    }
}

/// One write of a statement, on its way from its view to its table.
struct Writing {
    /// Which write it is; `None` for one that stands deeper than a `WITH` item
    /// of the statement, which nothing holds row by row.
    place: Option<Option<usize>>,
    /// The views and tables it was written to, the last one so far last.
    tables: Vec<String>,
    writer: Option<policies::Writer>,
    /// Whether it reads the relation under its view.
    reads: bool,
    pending: Vec<Pending>,
    cascades: bool,
    ahead: bool,
}

impl Held {
    fn holds_nothing(&self) -> bool {
        self.writer.is_none() && self.checks.is_empty() && self.shown.is_empty() && self.rows.is_empty()
    }
}

/// A write of a view as one of its table.
pub(super) struct Rewritten {
    pub text: String,
    pub through: Option<StdArc<Through>>,
    /// The view `text` writes still, whose `INSTEAD OF` triggers do it.
    pub instead: Option<(Verb, String)>,
    /// `text`, a `WITH`, as its definitions and the statement after them,
    /// where one of these parts is a write that such triggers do.
    pub parts: Option<(Vec<CteDef>, String)>,
}

/// Whether `stmt` may write a view: all that a statement which writes none
/// pays.
pub(super) fn may_be(database: &Database, stmt: &str) -> bool {
    let head = crate::core::sql_scan::after_leading_comments(stmt).trim_start();
    ["INSERT", "UPDATE", "DELETE", "WITH"].iter().any(|verb| crate::core::sql_scan::starts_with_keyword(head, verb))
        && views::names_a_known_view(database, stmt)
}

/// The view `name`, out of `loaded` where every view was read already.
async fn view_named(database: &Arc<Database>, name: &str, loaded: Option<&[ViewDef]>, tx: Option<TxId>) -> Result<Option<ViewDef>, Refusal> {
    match loaded {
        Some(all) => Ok(all.iter().find(|v| v.name == name).cloned()),
        None => views::lookup(database, name, tx).await.map_err(|e| ("XX000", e)),
    }
}

/// The columns of the tables and views some texts name.
struct Known<'d> {
    database: &'d Arc<Database>,
    views: HashMap<String, Vec<String>>,
}

impl<'d> Known<'d> {
    async fn of(database: &'d Arc<Database>, texts: &[&str], loaded: Option<&[ViewDef]>, tx: Option<TxId>) -> Result<Known<'d>, Refusal> {
        let mut views = HashMap::new();
        for r in texts.iter().flat_map(|text| relation_references(text)) {
            if !database.has_table(&r.name)
                && !views.contains_key(&r.name)
                && let Some(view) = view_named(database, &r.name, loaded, tx).await?
            {
                let columns = view.columns.iter().map(|c| privilege_statements::stored_name(c)).collect();
                views.insert(r.name, columns);
            }
        }
        Ok(Known { database, views })
    }

    fn names(&self, relation: &str) -> Option<Vec<String>> {
        match self.database.schema_view(relation) {
            Some(view) => Some(trigger_exec::visible_fields(view.schema()).into_iter().map(|f| f.name).collect()),
            None => self.views.get(relation).cloned(),
        }
    }

    fn columns(&self, relation: &str) -> Option<Vec<Column>> {
        Some(self.names(relation)?.iter().map(|name| Column::new(name, false)).collect())
    }
}

/// What `view` is written through to, or why it is not (`Ok(Err)`), with its
/// query as this session reads it. `loaded` is every view, where they were
/// read already.
pub(super) async fn target(
    database: &Arc<Database>,
    view: &ViewDef,
    loaded: Option<&[ViewDef]>,
    tx: Option<TxId>,
) -> Result<Result<(Target, String), &'static str>, Refusal> {
    let query = views::as_read(database, &view.definition, tx).await?;
    let query = crate::core::sql_scan::spaced_identifiers(&query).unwrap_or(query);
    let columns: Vec<String> = view.columns.iter().map(|c| privilege_statements::stored_name(c)).collect();
    let known = Known::of(database, &[&query], loaded, tx).await?;
    let found = view_targets::target_of(&query, &columns, &|name| known.columns(name));
    if view.settings.had_with {
        return Ok(Err(view_targets::behind_with(found)));
    }
    let target = match found {
        Ok(target) => target,
        Err(why) => return Ok(Err(why)),
    };
    // A materialized view is no table to write, nor is a sequence.
    let under = view_named(database, &target.relation, loaded, tx).await?;
    let written = match &under {
        Some(under) => under.kind == ViewKind::View,
        None => database.schema_view(&target.relation).is_some() && !target.relation.starts_with("__"),
    };
    if !written {
        return Ok(Err(view_targets::MANY));
    }
    // A function of the database that returns a set, in its list.
    if crate::core::rql::functions::has_functions(database) {
        for name in crate::core::rql::functions::called_routines(database, &query) {
            let found = crate::core::rql::functions::load(database, Some(&name), tx).await.map_err(|e| ("XX000", e.to_string()))?;
            if found.iter().any(|f| f.returns_set) {
                return Ok(Err(view_targets::RETURNS_SETS));
            }
        }
    }
    Ok(Ok((target, query)))
}

/// The view that `text` writes; `None` when it writes none.
fn written_view(database: &Database, text: &str) -> Option<String> {
    relation_references(text).into_iter().find(|r| r.is_written() && database.views.contains(&r.name)).map(|r| r.name)
}

/// What [`target_text`] and what it calls are asked for one view of a write.
struct Layer {
    view: ViewDef,
    verb: Verb,
    target: Target,
    query: String,
}

/// What the write of a view comes to.
enum Found {
    Through(Box<Layer>),
    /// The view's triggers do it.
    Instead(Verb, String),
}

/// What a trigger fires on for `verb`.
pub(super) fn event_of(verb: Verb) -> Event {
    match verb {
        Verb::Insert => Event::Insert,
        Verb::Update => Event::Update,
        Verb::Delete => Event::Delete,
    }
}

/// Which writes the triggers of `view` do in its place.
pub(super) async fn done_instead(database: &Arc<Database>, view: &str, tx: Option<TxId>) -> Result<Vec<Event>, String> {
    if !triggers::may_have_triggers(database, view).await {
        return Ok(Vec::new());
    }
    let all = triggers::load(database, Some(view), tx).await?;
    Ok(all.into_iter().filter(|t| t.timing == Timing::Instead).flat_map(|t| t.events).collect())
}

/// The view whose triggers do the write `text`, a statement or a part of a
/// `WITH`: the one it names, or one under it that this one is written through
/// to. `None` for a write that comes to a table.
pub(super) async fn written_instead(database: &Arc<Database>, text: &str, tx: Option<TxId>) -> Result<Option<String>, Refusal> {
    let Some(mut name) = written_view(database, text) else { return Ok(None) };
    let Some((verb, _)) = view_targets::written_at(text, &name) else { return Ok(None) };
    for _ in 0..DEEPEST {
        let Some(view) = views::lookup(database, &name, tx).await.map_err(|e| ("XX000", e))? else { return Ok(None) };
        if done_instead(database, &name, tx).await.map_err(|e| ("XX000", e))?.contains(&event_of(verb)) {
            return Ok(Some(name));
        }
        let Ok((target, _)) = target(database, &view, None, tx).await? else { return Ok(None) };
        name = target.relation;
    }
    Ok(None)
}

/// The view `text` writes, and what it is written through to; `None` when it
/// writes no view, or one that the views' expansion refuses.
async fn layer(database: &Arc<Database>, text: &str, tx: Option<TxId>) -> Result<Option<Found>, Refusal> {
    let Some(name) = written_view(database, text) else { return Ok(None) };
    let view = match views::lookup(database, &name, tx).await.map_err(|e| ("XX000", e))? {
        Some(view) if view.kind == ViewKind::View => view,
        _ => return Ok(None),
    };
    let Some((verb, _)) = view_targets::written_at(text, &name) else {
        return Err(("0A000", format!("this write of view \"{name}\" cannot be read; write it as a statement of its own")));
    };
    if done_instead(database, &name, tx).await.map_err(|e| ("XX000", e))?.contains(&event_of(verb)) {
        return Ok(Some(Found::Instead(verb, name)));
    }
    let (mut target, query) = match target(database, &view, None, tx).await? {
        Ok(found) => found,
        Err(why) => return Err(view_targets::not_updatable(verb, &name, why, false)),
    };
    // (A new row still goes to its partition.)
    if target.only
        && verb != Verb::Insert
        && crate::core::rql::declared_partitions::may_name_a_parent(database, &quote_ident(&target.relation)).await
        && database.declared_partitions.contains(&target.relation)
    {
        target.without_rows();
    }
    if verb != Verb::Delete && !target.takes_values() {
        return Err(view_targets::not_updatable(verb, &name, view_targets::NO_COLUMNS, false));
    }
    Ok(Some(Found::Through(Box::new(Layer { view, verb, target, query }))))
}

/// `text` as a write of what the layer's view reads.
async fn target_text(database: &Arc<Database>, text: &str, layer: &Layer, reads: Option<bool>, tx: Option<TxId>) -> Result<view_targets::Written, Refusal> {
    let known = Known::of(database, &[text, &layer.query], None, tx).await?;
    let columns = |name: &str| known.columns(name);
    let whole = crate::core::rql::whole_rows::rewrite(text, &columns);
    let text = whole.as_deref().unwrap_or(text);
    let base = known.names(&layer.target.relation).unwrap_or_default();
    let defaults: Vec<(String, String)> =
        layer.view.settings.defaults.iter().map(|(column, value)| (privilege_statements::stored_name(column), value.clone())).collect();
    // (An INSERT's are for its DO UPDATE.)
    let of_types = match layer.verb != Verb::Delete && crate::core::sql_scan::contains_ignore_ascii_case(text, b"DEFAULT") {
        true => domain_defaults(database, layer, tx).await?,
        false => Vec::new(),
    };
    view_targets::rewrite(text, &layer.view.name, &layer.target, &base, &defaults, &of_types, reads, &|name| known.columns(name))
}

/// What a domain gives the layer's columns that are of one.
async fn domain_defaults(database: &Arc<Database>, layer: &Layer, tx: Option<TxId>) -> Result<Vec<(String, String)>, Refusal> {
    use crate::core::rql::domains;
    let with_default: Vec<domains::Domain> =
        domains::load(database, None, tx).await.map_err(|e| ("XX000", e))?.into_iter().filter(|d| d.default.is_some()).collect();
    let mut out = Vec::new();
    if with_default.is_empty() {
        return Ok(out);
    }
    let of_domains = domains::domain_columns(database);
    for output in &layer.target.outputs {
        if output.column().is_none() {
            continue;
        }
        let (table, columns) = table_under(database, &layer.view, std::slice::from_ref(&output.name), tx).await?;
        let Some(column) = columns.first() else { continue };
        let domain = of_domains.iter().find(|(t, c, _)| t.eq_ignore_ascii_case(&table) && c.eq_ignore_ascii_case(column)).map(|(_, _, d)| d);
        if let Some(value) = domain.and_then(|name| with_default.iter().find(|d| d.name == *name)).and_then(|d| d.default.clone()) {
            out.push((output.name.clone(), value));
        }
    }
    Ok(out)
}

/// `text` with each row of a view it names whole (`RETURNING v`) as a record of
/// the view's columns.
async fn whole_rows_of(database: &Arc<Database>, text: &str, tx: Option<TxId>) -> Result<Option<String>, Refusal> {
    let known = Known::of(database, &[text], None, tx).await?;
    let columns = |name: &str| known.columns(name);
    Ok(crate::core::rql::whole_rows::rewrite(text, &columns))
}

/// `text` with another name for each of its `WITH` items that would be read
/// in place of a relation the layer's view reads.
fn items_apart(text: &str, layer: &Layer) -> Option<String> {
    let at = relation_references(text).into_iter().find(|r| r.is_written() && r.name == layer.view.name)?.span.start;
    call_scope::without_hiding(&call_scope::Text::new(text), at, &layer.query)
}

/// How often the views are read again before a write takes them as they are.
const TURNS: usize = 5;

/// The write `stmt` of a view as one of the table under it, its rights
/// asked. `reader` is the session's role where it does not administer.
/// `None` when it writes no view that is written through.
///
/// The table is locked before the views are taken as read, as a query's are
/// (`view_statements::expand_locked`): a wait for an `ALTER TABLE` that gives
/// a column another name changes the view too.
pub(super) async fn rewrite(
    database: &Arc<Database>,
    state: &SessionState,
    stmt: &str,
    reader: Option<&str>,
    marks: &Marks,
) -> Result<Option<Rewritten>, Refusal> {
    use crate::core::mvcc::Visibility;
    use crate::core::rql::declared_partitions::Settled;
    use crate::core::rql::statement_snapshot;
    if state.refreshing_materialized.is_some() || !views::may_name_a_view(database, stmt).await {
        return Ok(None);
    }
    // The views as they are now, whatever snapshot a block has.
    let written = || {
        let manager = &database.transactions;
        let now = state.current_tx().map(|tx| Visibility::for_snapshot(manager.snapshot_now(tx), manager.clone()));
        statement_snapshot::under(now, Box::pin(through_views(database, state, stmt, reader, marks)))
    };
    let mut read_at = Settled::mark_of(database, views::VIEW_TABLE);
    let mut temporary_at = database.views.temporary.generation();
    let mut found = written().await?;
    // (A block that failed waits for nobody.)
    if state.transaction.as_ref().is_some_and(|t| t.failed) {
        return Ok(found);
    }
    for _ in 0..TURNS {
        let Some(write) = &found else { break };
        let tables = crate::core::rql::lock_set::statement_lock_set(&write.text);
        let locked = database.tables_for(&tables, crate::core::mvcc::owner::ensure()).await;
        locked.map_err(|e| (sqlstate_for(&e), e))?;
        if read_at.still(database) && database.views.temporary.generation() == temporary_at {
            break;
        }
        read_at = Settled::mark_of(database, views::VIEW_TABLE);
        temporary_at = database.views.temporary.generation();
        let again = written().await?;
        let same = again.as_ref().map(|w| &w.text) == Some(&write.text);
        found = again;
        if same {
            break;
        }
    }
    Ok(found)
}

async fn through_views(
    database: &Arc<Database>,
    state: &SessionState,
    stmt: &str,
    reader: Option<&str>,
    marks: &Marks,
) -> Result<Option<Rewritten>, Refusal> {
    let tx = state.current_tx();
    let session = Who { role: state.principal.name.clone(), superuser: !policy_paths::held_role(state) };
    // Whether this statement's rights are asked at all: not one of the
    // engine's own.
    let asks = state.role_rights() && !state.system_catalog && !state.system_statement;
    let several = relation_references(stmt).iter().filter(|r| r.is_written()).count() > 1;
    // Its definitions and the statement after them, each to be run as a
    // statement of its own (`view_parts`), unless this is one of them.
    let taken_apart = || {
        let parts = match trigger_exec::is_a_part() {
            true => None,
            false => trigger_exec::written_with(crate::core::sql_scan::after_leading_comments(stmt).trim_start()),
        };
        parts.map(|parts| Rewritten { text: stmt.to_string(), through: None, instead: None, parts: Some(parts) })
    };
    let mut text = stmt.to_string();
    let mut writes: Vec<Writing> = Vec::new();
    let (mut inside, mut depth) = (false, 0);
    let mut instead = None;
    while let Some(found) = layer(database, &text, tx).await? {
        let mut layer = match found {
            Found::Through(layer) => *layer,
            Found::Instead(verb, name) => {
                inside |= view_targets::written_at(&text, &name).is_some_and(|(_, inside)| inside);
                if let Some(rows) = whole_rows_of(database, &text, tx).await? {
                    text = rows;
                }
                instead = Some((verb, name));
                break;
            }
        };
        depth += 1;
        if depth > DEEPEST {
            return Err(("54001", format!("view \"{}\" is too many views away from its table", layer.view.name)));
        }
        if let Some(apart) = items_apart(&text, &layer) {
            text = apart;
        }
        // Another write of the statement: its table has nothing of the last
        // one's.
        let place = policies::write_part(&text, &layer.view.name);
        let under = writes.last().is_some_and(|w| w.place == place && w.tables.last() == Some(&layer.view.name));
        if !under {
            writes.push(Writing {
                place,
                tables: Vec::new(),
                writer: None,
                reads: false,
                pending: Vec::new(),
                cascades: false,
                ahead: false,
            });
        }
        let Some(writing) = writes.last_mut() else { break };
        // Behind a view with `security_barrier` are its own condition and
        // those of the views under it.
        writing.ahead |= layer.view.settings.barrier && layer.verb != Verb::Insert;
        inside |= view_targets::written_at(&text, &layer.view.name).is_some_and(|(_, inside)| inside);
        let who = reads_as(database, &layer.view, &session, tx).await?;
        for template in layer.target.templates_mut() {
            let Some(probe) = template.probe() else { continue };
            let by = format!("view {}", layer.view.name);
            let reads = views::Reads { owner: &who, user: None, bare_for: Some(&session), by: &by };
            let marked = views::with_marks(database, probe, &reads, marks, tx).await?;
            if !template.read_back(&marked) {
                return Err(("0A000", format!("what view \"{}\" reads cannot be held to row-level security policies in a write", layer.view.name)));
            }
        }
        // The rows are asked as the table has them, not as this view shows
        // them.
        if under {
            for held in &mut writing.pending {
                held.condition = held.condition.over(&layer.target).ok_or_else(|| {
                    let message = format!("the condition of view \"{}\" cannot be asked of a row of what view \"{}\" reads", held.view, layer.view.name);
                    ("0A000", message)
                })?;
            }
        }
        // (A view under the last one.)
        let over = under.then_some(writing.reads);
        let written = target_text(database, &text, &layer, over, tx).await?;
        writing.reads = written.reads;
        if asks
            && !who.superuser
            && let Some(refusal) = Box::pin(privilege_statements::check_role(database, &who.role, tx, &written.asked)).await
        {
            return Err(refusal);
        }
        if asks
            && !session.superuser
            && let Some(refusal) = Box::pin(privilege_statements::defaults_refusal(database, &session.role, tx, &written.text)).await
        {
            return Err(refusal);
        }
        let option = layer.view.settings.check;
        let checked = layer.verb != Verb::Delete && (option.is_some() || writing.cascades);
        if checked || written.upserts || writing.ahead {
            writing.cascades |= checked && option == Some(CheckOption::Cascaded);
            if let Some(condition) = &layer.target.condition {
                if (checked || written.upserts)
                    && asks
                    && !who.superuser
                    && condition.queries
                    && let Some(refusal) = Box::pin(privilege_statements::check_role(
                        database,
                        &who.role,
                        tx,
                        &format!("SELECT 1 WHERE {}", condition.written(Some(&quote_ident(&condition.free_label())))),
                    ))
                    .await
                {
                    return Err(refusal);
                }
                // The innermost view's first.
                let (view, condition) = (layer.view.name.clone(), condition.clone());
                writing.pending.insert(0, Pending { view, condition, checked, shown: written.upserts, ahead: writing.ahead });
            }
        }
        let part = place.flatten();
        writing.writer = (!layer.view.invoker).then_some(policies::Writer { part, who, reads: written.reads });
        text = written.text;
        writing.tables.push(layer.target.relation);
    }
    if let Some((_, view)) = &instead {
        if several || inside {
            if let Some(parts) = taken_apart() {
                return Ok(Some(parts));
            }
            let message = format!(
                "a write of view \"{view}\", which its INSTEAD OF triggers do, is supported as the statement itself, not in a WITH or beside another write"
            );
            return Err(("0A000", message));
        }
        // Its rows are read by who writes it, which here is another view's
        // owner.
        if writes.last().and_then(|w| w.writer.as_ref()).is_some_and(|w| w.who != session)
            && views::lookup(database, view, tx).await.map_err(|e| ("XX000", e))?.is_some_and(|v| v.invoker)
        {
            let message = format!("view \"{view}\", which has security_invoker and INSTEAD OF triggers, cannot be written through another role's view");
            return Err(("0A000", message));
        }
    } else if writes.is_empty() {
        return Ok(None);
    }
    // The calls the views' queries make, asked of who writes, as those of a
    // view that is read are.
    if let Some(inlined) = put_in_view_calls(database, state, &text, reader, marks).await? {
        text = inlined;
    }
    let rows = privileges::load_shared(database, tx).await.map_err(|e| privileges::unreadable("privilege", &e))?;
    let mut through = Through::default();
    for writing in writes {
        let mut held = Held { part: writing.place.flatten(), ..Held::default() };
        for Pending { view, condition, checked, shown, ahead } in writing.pending {
            let label = condition.free_label();
            let mut condition = condition.written(Some(&quote_ident(&label)));
            // (In parentheses: a call that is all of an item is given a name.)
            if let Some(inlined) = put_in_view_calls(database, state, &format!("SELECT ({condition})"), reader, marks).await? {
                condition = inlined
                    .strip_prefix("SELECT ")
                    .map(str::to_string)
                    .ok_or_else(|| ("0A000", format!("the condition of view \"{view}\" calls what cannot be asked of one row")))?;
            }
            let check = ViewCheck { view, label, condition };
            if shown {
                held.shown.push(check.clone());
            }
            if ahead {
                held.rows.push(check.clone());
            }
            if checked {
                held.checks.push(check);
            }
        }
        // (Its triggers do a write whose rows are read as a query's are.)
        if instead.is_some() || !held.rows.is_empty() && writing.place.is_some() && !rows_first(database, &text, held.part) {
            held.rows.clear();
        }
        if instead.is_none() {
            for table in &writing.tables {
                if policies::governed(database, &rows, table, tx).await {
                    held.writer = writing.writer;
                    break;
                }
            }
        }
        if held.holds_nothing() {
            continue;
        }
        let table = writing.tables.last().map(String::as_str).unwrap_or_default();
        if writing.place.is_none() {
            let message = format!(
                "a write through a view that is held to a condition or to row-level security (\"{table}\") is supported as the statement \
                 itself or an item of its WITH, not under a WITH of that item's own"
            );
            return Err(("0A000", message));
        }
        through.parts.push(held);
    }
    // The partitions of a table are written by statements of their own, which
    // one text of the whole does not hold to its conditions.
    let parent = match several || inside {
        true => relation_references(&text).into_iter().find(|r| r.is_written() && database.declared_partitions.contains(&r.name)),
        false => None,
    };
    if let Some(parent) = &parent
        && instead.is_none()
        && (!through.parts.is_empty() || asks && !session.superuser && policies::governed(database, &rows, &parent.name, tx).await)
        && let Some(parts) = taken_apart()
    {
        return Ok(Some(parts));
    }
    if through.parts.is_empty() {
        return Ok(Some(Rewritten { text, through: None, instead, parts: None }));
    }
    if let Some(parent) = parent {
        let message = format!(
            "a write through a view with a check option, an ON CONFLICT DO UPDATE through a view with a condition, or a write to a table with \
             row-level security, is not supported in a WITH or beside another write that writes a partitioned table (\"{}\")",
            parent.name
        );
        return Err(("0A000", message));
    }
    Ok(Some(Rewritten { text, through: Some(StdArc::new(through)), instead, parts: None }))
}

/// Whose rights and policies what `view` reads is held to.
async fn reads_as(database: &Arc<Database>, view: &ViewDef, session: &Who, tx: Option<TxId>) -> Result<Who, Refusal> {
    if view.invoker {
        return Ok(session.clone());
    }
    let rows = privileges::load_shared(database, tx).await.map_err(|e| privileges::unreadable("privilege", &e))?;
    match privileges::owner_of(&rows, &view.name) {
        Some(owner) => Ok(Who { role: owner.to_string(), superuser: crate::auth::is_superuser(database, owner, tx).await }),
        None if session.superuser => Ok(session.clone()),
        None => Err(("42501", format!("permission denied for view {}: it has no owner", view.name))),
    }
}

/// `stmt` as [`rewrite`] writes it, for its description and its parameters'
/// types: nothing is asked. `None` when it writes no view, or cannot.
pub(super) async fn described(database: &Arc<Database>, stmt: &str) -> Option<String> {
    if !may_be(database, stmt) {
        return None;
    }
    let mut text = crate::core::sql_scan::fold_core_statement(stmt).into_owned();
    let mut changed = false;
    for _ in 0..DEEPEST {
        let layer = match layer(database, &text, None).await.ok()? {
            None => break,
            Some(Found::Through(layer)) => layer,
            // As it is, its columns listed.
            Some(Found::Instead(verb, name)) => {
                if verb == Verb::Insert
                    && let Some(view) = views::lookup(database, &name, None).await.ok()?
                    && let Some(listed) = trigger_exec::view_instead::listed(&text, &name, &view.columns)
                {
                    text = listed;
                    changed = true;
                }
                break;
            }
        };
        if let Some(apart) = items_apart(&text, &layer) {
            text = apart;
        }
        text = target_text(database, &text, &layer, None, None).await.ok()?.text;
        changed = true;
    }
    changed.then_some(text)
}

/// The query that gives the columns of the `RETURNING` of `stmt`, a write that
/// its view's triggers do; `None` for any other statement.
pub(super) async fn returned(database: &Arc<Database>, stmt: &str) -> Option<String> {
    if !may_be(database, stmt) {
        return None;
    }
    if let Some((mut defs, rest)) = trigger_exec::written_with(crate::core::sql_scan::after_leading_comments(stmt).trim_start())
        && trigger_exec::writes_inside(stmt)
    {
        // A `WITH`: the parts such triggers write, each as that query.
        let mut any = false;
        for def in &mut defs {
            if written_instead(database, &def.body, None).await.ok()?.is_some() {
                any = true;
                // (One that returns nothing is named by nothing.)
                let through = Box::pin(described(database, &def.body)).await;
                let columns = Box::pin(returned_alone(database, through.as_deref().unwrap_or(&def.body))).await;
                def.body = columns.unwrap_or_else(|| "SELECT 1".to_string());
            }
        }
        let rest = match written_instead(database, &rest, None).await.ok()? {
            Some(_) => {
                let through = Box::pin(described(database, &rest)).await;
                any = true;
                Box::pin(returned_alone(database, through.as_deref().unwrap_or(&rest))).await?
            }
            None => rest,
        };
        if !any {
            return None;
        }
        let recursive = if defs.iter().any(|d| d.recursive) { "RECURSIVE " } else { "" };
        let defs: Vec<String> = defs.iter().map(trigger_exec::with_definition).collect();
        return Some(format!("WITH {recursive}{} {rest}", defs.join(", ")));
    }
    returned_alone(database, stmt).await
}

/// [`returned`] of a statement that is no such `WITH`.
async fn returned_alone(database: &Arc<Database>, stmt: &str) -> Option<String> {
    let Some(Found::Instead(verb, view)) = layer(database, stmt, None).await.ok()? else { return None };
    let rows = whole_rows_of(database, stmt, None).await.ok()?;
    let stmt = rows.as_deref().unwrap_or(stmt);
    trigger_exec::view_instead::described(database, stmt, verb, &view).await
}

/// Why a `MERGE` cannot do the writes `verbs` to `view`, or whether its
/// triggers do them.
pub(super) async fn merges(database: &Arc<Database>, view: &ViewDef, verbs: &[Verb], tx: Option<TxId>) -> Result<bool, Refusal> {
    let done = done_instead(database, &view.name, tx).await.map_err(|e| ("XX000", e))?;
    let missing: Vec<Verb> = verbs.iter().copied().filter(|v| !done.contains(&event_of(*v))).collect();
    let Some(&first) = missing.first() else { return Ok(!verbs.is_empty()) };
    let refuse = |verb: Verb, why: &str| Err(view_targets::not_updatable(verb, &view.name, why, true));
    let target = match target(database, view, None, tx).await? {
        Ok((target, _)) => target,
        Err(why) => return refuse(first, why),
    };
    if missing.len() < verbs.len() {
        let message = format!(
            "cannot merge into view \"{}\" (DETAIL: MERGE is not supported for views with INSTEAD OF triggers for some actions but not all.) \
             (HINT: To enable merging into the view, either provide a full set of INSTEAD OF triggers or drop the existing INSTEAD OF triggers.)",
            view.name
        );
        return Err(("0A000", message));
    }
    match missing.iter().find(|v| **v != Verb::Delete && !target.takes_values()) {
        Some(verb) => refuse(*verb, view_targets::NO_COLUMNS),
        None => Ok(false),
    }
}

/// The table that a write through `view` writes, and its names of the columns
/// `set` of the view.
pub(super) async fn table_under(
    database: &Arc<Database>,
    view: &ViewDef,
    set: &[String],
    tx: Option<TxId>,
) -> Result<(String, Vec<String>), Refusal> {
    let (mut under, mut set) = (view.name.clone(), set.to_vec());
    for _ in 0..DEEPEST {
        let Some(view) = views::lookup(database, &under, tx).await.map_err(|e| ("XX000", e))? else { break };
        let Ok((target, _)) = target(database, &view, None, tx).await? else { break };
        set = set
            .iter()
            .filter_map(|c| target.outputs.iter().find(|o| o.name.eq_ignore_ascii_case(c)).and_then(|o| o.column()).map(str::to_string))
            .collect();
        under = target.relation;
    }
    Ok((under, set))
}

/// The error for a row that a `MERGE` was to write through the view `name` and
/// that was not there to be written: a policy of the table does not let it,
/// or another session has changed it since.
///
/// `rows` are those that were to be written, by the view's columns, each with
/// the command: the policy that refuses the first of them is named.
pub(super) async fn unwritten(
    database: &Arc<Database>,
    state: &mut SessionState,
    name: &str,
    rows: &[(&trigger_exec::Values, &'static str)],
) -> Refusal {
    match held_under(database, state, name).await {
        Ok(Some(under)) => {
            let mut policy = None;
            for (row, command) in rows {
                if let Some(refused) = Box::pin(refusing(database, state, &under, row, command)).await {
                    policy = refused;
                    break;
                }
            }
            let policy = trigger_exec::policy_named(policy);
            ("42501", format!("target row violates row-level security policy{policy} (USING expression) for table \"{}\"", under.table))
        }
        Ok(None) => ("40001", "could not serialize access due to concurrent update".to_string()),
        Err(refusal) => refusal,
    }
}

/// The policy of `under` for `command` that refuses its row shown as `row`, if
/// a refusal names it; `None` when none does or when that cannot be told: more
/// than one row is shown so, or a partition holds it.
async fn refusing(
    database: &Arc<Database>,
    state: &mut SessionState,
    under: &Under,
    row: &trigger_exec::Values,
    command: &str,
) -> Option<Option<String>> {
    let table = &under.table;
    let condition = {
        let session: &SessionState = state;
        let actor = policies::Actor { role: &under.who.role, superuser: under.who.superuser };
        let read = format!("SELECT 1 FROM {}", quote_ident(table));
        let context = Box::pin(policies::context(database, &read, &actor, session.current_tx())).await.ok()??;
        let substitute = |pred: &str| with_session_values(database, session, context.rights(), pred);
        policies::row_condition(&context, table, &actor, &substitute, command).ok()??
    };
    if condition.steps.is_empty() || database.declared_partitions.contains(table) {
        return None;
    }
    let (stored, fields) = {
        let view = database.schema_view(table)?;
        (view.schema().fields.iter().cloned().collect::<Vec<_>>(), trigger_exec::visible_fields(view.schema()))
    };
    let shown: trigger_exec::Values =
        under.shown.iter().filter_map(|(of_view, column)| Some((column.clone(), row.iter().find(|(c, _)| c == of_view)?.1.clone()))).collect();
    let matched = trigger_exec::row_match(&stored, &fields, &shown, "");
    if matched.is_empty() {
        return None;
    }
    let columns: Vec<String> = fields.iter().map(|f| quote_ident(&f.name)).collect();
    let text = format!("SELECT {} FROM {} WHERE {matched} LIMIT 2", columns.join(", "), quote_ident(table));
    // The engine's own read: what it finds is told to the policies alone.
    let was = std::mem::replace(&mut state.partition_internal, true);
    let found = Box::pin(trigger_exec::query_resolved(database, state, &text)).await;
    state.partition_internal = was;
    let mut found = found.ok()?.ok()?.rows;
    let whole = found.pop().filter(|_| found.is_empty())?;
    let whole: trigger_exec::Values = fields.iter().map(|f| f.name.clone()).zip(whole).collect();
    Box::pin(policy_paths::row_meets(database, state, table, &fields, &whole, &condition)).await.ok()?.ok()?
}

/// A table under a view, for a write that came through it.
struct Under {
    table: String,
    /// Whose policies hold the rows.
    who: Who,
    /// The view's columns that are the table's, with what they are there.
    shown: Vec<(String, String)>,
}

/// The table under the view `name` where its policies hold who writes through
/// the view.
async fn held_under(database: &Arc<Database>, state: &SessionState, name: &str) -> Result<Option<Under>, Refusal> {
    let tx = state.current_tx();
    let session = Who { role: state.principal.name.clone(), superuser: !policy_paths::held_role(state) };
    let (mut under, mut who) = (name.to_string(), session.clone());
    let mut shown: Option<Vec<(String, String)>> = None;
    for _ in 0..DEEPEST {
        let Some(view) = views::lookup(database, &under, tx).await.map_err(|e| ("XX000", e))? else { break };
        who = reads_as(database, &view, &session, tx).await?;
        match target(database, &view, None, tx).await? {
            Ok((target, _)) => {
                let of = |name: &str| target.outputs.iter().find(|o| o.name == name).and_then(|o| o.column()).map(str::to_string);
                shown = Some(match shown {
                    None => target.outputs.iter().filter_map(|o| Some((o.name.clone(), o.column()?.to_string()))).collect(),
                    Some(above) => above.into_iter().filter_map(|(first, name)| Some((first, of(&name)?))).collect(),
                });
                under = target.relation;
            }
            Err(why) => return Err(view_targets::not_updatable(Verb::Update, &view.name, why, true)),
        }
    }
    let actor = policies::Actor { role: &who.role, superuser: who.superuser };
    let held = policies::context(database, &format!("SELECT 1 FROM {}", quote_ident(&under)), &actor, tx).await?.is_some();
    Ok(held.then(|| Under { table: under, who, shown: shown.unwrap_or_default() }))
}

/// The checks of `through` beside those of the policies, `checks`, for the
/// writes of `stmt`.
pub(super) fn with_checks(database: &Database, through: &Through, stmt: &str, checks: &mut Vec<RowChecks>) -> Result<(), Refusal> {
    for held in &through.parts {
        let rows = !held.rows.is_empty() && rows_first(database, stmt, held.part);
        if held.checks.is_empty() && held.shown.is_empty() && !rows {
            continue;
        }
        let at = match checks.iter().position(|c| c.part == held.part) {
            Some(at) => at,
            None => {
                let Some((_, table)) = policies::write_of(stmt, held.part) else {
                    return Err(("0A000", "this write through a view cannot be held to the view's condition; write it as a statement of its own".into()));
                };
                checks.push(RowChecks {
                    part: held.part,
                    table,
                    held_by: Vec::new(),
                    new: trigger_exec::UNHELD.to_string(),
                    new_steps: Vec::new(),
                    conflict: None,
                    views: Vec::new(),
                    shown: Vec::new(),
                    rows: None,
                });
                checks.len() - 1
            }
        };
        let own = &mut checks[at];
        (own.views, own.shown) = (held.checks.clone(), held.shown.clone());
        if rows {
            // After the policies' own, if any.
            let conditions = held.rows.iter().map(|held| (held.label.clone(), held.condition.clone()));
            own.rows.get_or_insert_default().conditions.extend(conditions);
        }
    }
    Ok(())
}

/// Whether the rows of the write `part` of `stmt` have to be read out of those
/// its views show, for something of it would be asked before their conditions.
fn rows_first(database: &Database, stmt: &str, part: Option<usize>) -> bool {
    use crate::core::rql::held_rows::{Asking, asked_too_soon};
    // What cannot be told is held apart.
    let Some((write, table)) = policies::write_of(stmt, part) else { return true };
    let head = crate::core::rql::lexer_ir::returning_split(write).map_or(write, |(head, _)| head);
    let Some(target) = policies::write_target(head) else { return true };
    let condition = crate::core::rql::join::find_keyword(head, "WHERE", 0).map_or("", |at| &head[at + "WHERE".len()..]);
    let from = target.joined.map_or_else(|| target.text.clone(), |list| format!("{}, {list}", target.text));
    let write = Asking {
        table: &table,
        from: &from,
        joined: target.joined.is_some(),
        set: target.set,
        condition,
        client: condition,
        beside_items: crate::core::rql::cte::has_with_clause(stmt),
    };
    asked_too_soon(database, &write)
}

/// The refusal of `WITH CHECK OPTION` for `view`, which is not written
/// through.
pub(super) async fn check_option_refusal(database: &Arc<Database>, view: &ViewDef, tx: Option<TxId>) -> Option<Refusal> {
    let why = match target(database, view, None, tx).await {
        Ok(Ok((target, _))) if target.takes_values() => return None,
        Ok(Ok(_)) => view_targets::NO_COLUMNS,
        Ok(Err(why)) => why,
        Err(refusal) => return Some(refusal),
    };
    Some(("0A000", format!("WITH CHECK OPTION is supported only on automatically updatable views (HINT: {why})")))
}

/// The refusal of `value` as the default of `view`'s column `column`.
pub(super) async fn default_refusal(
    database: &Arc<Database>,
    state: &mut SessionState,
    view: &ViewDef,
    column: &str,
    value: &str,
) -> io::Result<Option<(String, String)>> {
    let refuse = |code: &str, message: &str| Ok(Some((code.to_string(), message.to_string())));
    if !relation_references(&format!("SELECT {value}")).is_empty() {
        return refuse("0A000", "cannot use subquery in DEFAULT expression");
    }
    // As a value of the column, for no row: what it names must be there.
    let shown = quote_ident(column);
    let beside = format!("SELECT {shown} FROM {} WHERE FALSE UNION ALL SELECT ({value})", quote_ident(&view.name));
    if let Err(message) = trigger_exec::query_as_session(database, state, &format!("{beside} WHERE FALSE")).await? {
        return match sqlstate_for(&message) {
            "42703" => refuse("0A000", "cannot use column reference in DEFAULT expression"),
            code => refuse(code, &message),
        };
    }
    // Its type, where the column is a table's.
    let own = match table_under(database, view, &[column.to_string()], state.current_tx()).await {
        Ok((table, columns)) => columns.into_iter().next().map(|own| (table, own)),
        Err(_) => None,
    };
    if let Some((table, own)) = &own
        && let Some((from, to)) = crate::core::rql::executor::set_expression::mistyped(database, table, own, value)
    {
        return refuse("42804", &format!("column \"{column}\" is of type {to} but default expression is of type {from}"));
    }
    if let Some((table, own)) = &own
        && let Some(base) = database.schema_view(table)
        && let Some(message) = crate::core::rql::user_types::refused_default(base.schema(), own, value)
    {
        return refuse("22P02", &message);
    }
    // A constant alone is read as the column's type now, as PostgreSQL reads
    // it, and not by the first INSERT that takes it.
    if !is_constant(value) {
        return Ok(None);
    }
    let named = own.and_then(|(table, own)| {
        let types = crate::core::rql::catalog_model::column_types(database, &table)?;
        let (_, oid) = types.into_iter().find(|(name, _)| name.eq_ignore_ascii_case(&own))?;
        crate::core::rql::catalog_model::format_type(oid, None)
    });
    let read = named.map_or(beside, |named| format!("SELECT CAST(({value}) AS {named})"));
    match trigger_exec::query_as_session(database, state, &read).await? {
        // (What a domain asks of a value is asked when one is written.)
        Err(message) if sqlstate_for(&message).starts_with("22") => refuse(sqlstate_for(&message), &message),
        _ => Ok(None),
    }
}

/// Whether `value` is a string or a number, and nothing but parentheses
/// around it.
fn is_constant(value: &str) -> bool {
    use crate::core::rql::lock_set::{Tok, tokens_spanned};
    let (toks, _) = tokens_spanned(value);
    toks.iter().filter(|t| !matches!(t, Tok::Punct('(' | ')'))).eq([&Tok::Other])
}
