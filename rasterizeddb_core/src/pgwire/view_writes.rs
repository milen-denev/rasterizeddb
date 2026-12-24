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

/// What a write that came through a view is held to at its table.
#[derive(Debug, Clone)]
pub(super) struct Through {
    /// Whose policies hold the rows: the view's owner's. `None` where they
    /// are the session's own.
    pub writer: Option<policies::Writer>,
    /// The conditions its new rows must pass, those of the innermost view
    /// first.
    pub checks: Vec<ViewCheck>,
    /// The conditions the row an `ON CONFLICT DO UPDATE` changes must pass,
    /// in the same order.
    pub shown: Vec<ViewCheck>,
    /// Those the rows of an `UPDATE` or a `DELETE` must pass before the rest
    /// is asked of them, in the same order (`rql::held_rows`).
    pub rows: Vec<ViewCheck>,
}

impl Through {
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

/// Whether the rows of a write of the layer's view, which has
/// `security_barrier`, have to be read ahead of what the write asks of them: a
/// subquery may be worked out before the conditions beside it.
fn reads_rows_first(text: &str, layer: &Layer) -> bool {
    let holds = |text: &str| crate::core::sql_scan::contains_ignore_ascii_case(text, b"SELECT");
    layer.view.settings.barrier
        && layer.verb != Verb::Insert
        && layer.target.condition.as_ref().is_some_and(|own| holds(text) || holds(&own.written(None)))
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
    let (target, query) = match target(database, &view, None, tx).await? {
        Ok(found) => found,
        Err(why) => return Err(view_targets::not_updatable(verb, &name, why, false)),
    };
    if verb != Verb::Delete && !target.takes_values() {
        return Err(view_targets::not_updatable(verb, &name, view_targets::NO_COLUMNS, false));
    }
    Ok(Some(Found::Through(Box::new(Layer { view, verb, target, query }))))
}

/// `text` as a write of what the layer's view reads.
async fn target_text(database: &Arc<Database>, text: &str, layer: &Layer, reads: Option<bool>, tx: Option<TxId>) -> Result<view_targets::Written, Refusal> {
    let known = Known::of(database, &[text, &layer.query], None, tx).await?;
    let base = known.names(&layer.target.relation).unwrap_or_default();
    let defaults: Vec<(String, String)> =
        layer.view.settings.defaults.iter().map(|(column, value)| (privilege_statements::stored_name(column), value.clone())).collect();
    view_targets::rewrite(text, &layer.view.name, &layer.target, &base, &defaults, reads, &|name| known.columns(name))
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
        if read_at.still(database) {
            break;
        }
        read_at = Settled::mark_of(database, views::VIEW_TABLE);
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
    let mut text = stmt.to_string();
    let (mut through, mut cascades) = (Through { writer: None, checks: Vec::new(), shown: Vec::new(), rows: Vec::new() }, false);
    let mut tables: Vec<String> = Vec::new();
    let mut pending: Vec<Pending> = Vec::new();
    let mut ahead = false;
    // A view was written whose owner's policies hold what it reads.
    let mut as_owner = false;
    let (mut inside, mut depth, mut reads) = (false, 0, None);
    let mut instead = None;
    while let Some(found) = layer(database, &text, tx).await? {
        let mut layer = match found {
            Found::Through(layer) => *layer,
            Found::Instead(verb, name) => {
                inside |= view_targets::written_at(&text, &name).is_some_and(|(_, inside)| inside);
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
        let under = tables.last().is_some_and(|table| *table == layer.view.name);
        if !under {
            (cascades, ahead) = (false, false);
        }
        // Behind a view with `security_barrier` are its own condition and
        // those of the views under it.
        ahead |= reads_rows_first(&text, &layer);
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
            for held in &mut pending {
                held.condition = held.condition.over(&layer.target).ok_or_else(|| {
                    let message = format!("the condition of view \"{}\" cannot be asked of a row of what view \"{}\" reads", held.view, layer.view.name);
                    ("0A000", message)
                })?;
            }
        }
        // (A view under the last one.)
        let over = reads.filter(|_| under);
        let written = target_text(database, &text, &layer, over, tx).await?;
        reads = Some(written.reads);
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
        let checked = layer.verb != Verb::Delete && (option.is_some() || cascades);
        if checked || written.upserts || ahead {
            cascades |= checked && option == Some(CheckOption::Cascaded);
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
                let held = Pending { view: layer.view.name.clone(), condition: condition.clone(), checked, shown: written.upserts, ahead };
                pending.insert(0, held);
            }
        }
        as_owner |= !layer.view.invoker;
        through.writer = (!layer.view.invoker).then_some(policies::Writer { who, reads: written.reads });
        text = written.text;
        tables.push(layer.target.relation);
    }
    if let Some((_, view)) = &instead {
        if several || inside {
            let message = format!(
                "a write of view \"{view}\", which its INSTEAD OF triggers do, is supported as the statement itself, not in a WITH or beside another write"
            );
            return Err(("0A000", message));
        }
        // Its rows are read by who writes it, which here is another view's
        // owner.
        if through.writer.as_ref().is_some_and(|w| w.who != session)
            && views::lookup(database, view, tx).await.map_err(|e| ("XX000", e))?.is_some_and(|v| v.invoker)
        {
            let message = format!("view \"{view}\", which has security_invoker and INSTEAD OF triggers, cannot be written through another role's view");
            return Err(("0A000", message));
        }
        tables.push(view.clone());
    }
    let Some(table) = tables.last().cloned() else { return Ok(None) };
    // The calls the views' queries make, asked of who writes, as those of a
    // view that is read are.
    if let Some(inlined) = put_in_view_calls(database, state, &text, reader, marks).await? {
        text = inlined;
    }
    let rows = privileges::load_shared(database, tx).await.map_err(|e| privileges::unreadable("privilege", &e))?;
    let mut governed = false;
    for table in &tables {
        governed = governed || policies::governed(database, &rows, table, tx).await;
    }
    for held in pending {
        let label = held.condition.free_label();
        let mut condition = held.condition.written(Some(&quote_ident(&label)));
        if let Some(inlined) = put_in_view_calls(database, state, &format!("SELECT {condition}"), reader, marks).await? {
            condition = inlined
                .strip_prefix("SELECT ")
                .map(str::to_string)
                .ok_or_else(|| ("0A000", format!("the condition of view \"{}\" calls what cannot be asked of one row", held.view)))?;
        }
        let check = ViewCheck { view: held.view, label, condition };
        if held.shown {
            through.shown.push(check.clone());
        }
        if held.ahead {
            through.rows.push(check.clone());
        }
        if held.checked {
            through.checks.push(check);
        }
    }
    // Each write has the policies of its own view's owner, and there is one
    // writer to a statement.
    let apart = governed && as_owner && (several || inside);
    if !governed || instead.is_some() {
        through.writer = None;
    }
    if through.holds_nothing() && !apart {
        return Ok(Some(Rewritten { text, through: None, instead }));
    }
    if several || inside {
        let message = format!(
            "a write through a view with a check option, an ON CONFLICT DO UPDATE through a view with a condition, or a write to a table with row-level security (\"{table}\"), is supported as \
             the statement itself, not in a WITH or beside another write"
        );
        return Err(("0A000", message));
    }
    Ok(Some(Rewritten { text, through: Some(StdArc::new(through)), instead }))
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
    let Some(Found::Instead(verb, view)) = layer(database, stmt, None).await.ok()? else { return None };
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

/// The checks of `through` beside those of the policies, `checks`, for the
/// write `stmt`.
pub(super) fn with_checks(database: &Database, through: &Through, stmt: &str, checks: &mut Vec<RowChecks>) {
    if !through.rows.is_empty() {
        with_rows(database, through, stmt, checks);
    }
    if through.checks.is_empty() && through.shown.is_empty() {
        return;
    }
    let Some(written) = relation_references(stmt).into_iter().find(|r| r.is_written()) else { return };
    if crate::core::sql_scan::starts_with_keyword(crate::core::sql_scan::after_leading_comments(stmt).trim_start(), "DELETE") {
        return;
    }
    match checks.iter_mut().find(|c| c.part.is_none()) {
        Some(own) => (own.views, own.shown) = (through.checks.clone(), through.shown.clone()),
        None => checks.push(RowChecks {
            part: None,
            table: written.name,
            new: trigger_exec::UNHELD.to_string(),
            conflict: None,
            views: through.checks.clone(),
            shown: through.shown.clone(),
            rows: None,
        }),
    }
}

/// The rows of the write `stmt` read out of those its views show, where a part
/// of it is worked out ahead of its `WHERE`: after the policies' own, if any.
fn with_rows(database: &Database, through: &Through, stmt: &str, checks: &mut Vec<RowChecks>) {
    use crate::core::rql::held_rows::{HeldRows, worked_out_ahead};
    let head = crate::core::rql::lexer_ir::returning_split(stmt).map_or(stmt, |(head, _)| head);
    let Some(target) = policies::write_target(head) else { return };
    let condition = crate::core::rql::join::find_keyword(head, "WHERE", 0).map_or("", |at| &head[at + "WHERE".len()..]);
    let from = target.joined.map_or_else(|| target.text.clone(), |list| format!("{}, {list}", target.text));
    if !worked_out_ahead(database, &from, target.set, condition) {
        return;
    }
    let Some(written) = relation_references(stmt).into_iter().find(|r| r.is_written()) else { return };
    let conditions = through.rows.iter().map(|held| (held.label.clone(), held.condition.clone()));
    match checks.iter_mut().find(|c| c.part.is_none()) {
        Some(own) => own.rows.get_or_insert_default().conditions.extend(conditions),
        None => checks.push(RowChecks {
            part: None,
            table: written.name,
            new: trigger_exec::UNHELD.to_string(),
            conflict: None,
            views: Vec::new(),
            shown: Vec::new(),
            rows: Some(HeldRows { conditions: conditions.collect(), written: None }),
        }),
    }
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
    let column = quote_ident(column);
    let probe = format!("SELECT {column} FROM {} WHERE FALSE UNION ALL SELECT ({value}) WHERE FALSE", quote_ident(&view.name));
    match trigger_exec::query_as_session(database, state, &probe).await? {
        Ok(_) => Ok(None),
        Err(message) => match sqlstate_for(&message) {
            "42703" => refuse("0A000", "cannot use column reference in DEFAULT expression"),
            code => refuse(code, &message),
        },
    }
}
