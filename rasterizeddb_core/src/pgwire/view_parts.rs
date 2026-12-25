//! A `WITH` some of whose parts are writes of a view that its `INSTEAD OF`
//! triggers do, or that writes a partitioned table and is held to row-level
//! security or to a view's `CHECK OPTION`.
//!
//! The first goes a row at a time through functions that may write any
//! table, and no text of the whole statement says what is read and written.
//! The second is written by statements of its partitions, which one text of
//! the whole cannot hold to its conditions.
//! So each part is run as the statement the client wrote, in the order
//! PostgreSQL takes them ([`steps`]), under what the statement began with
//! ([`Parts`]): it reads what was there then, writes a row at a time, and sees
//! what another part returned as constants. The statement triggers fire once
//! for all of the parts, the `AFTER` ones at the end.

use super::*;
use crate::core::rql::lexer_ir::returning_split;

/// What is done for a part before it runs.
enum Target {
    /// It reads.
    None,
    /// A view whose triggers write, and the event.
    Instead(String, Event),
    /// A view that is written through to its table.
    Through,
    Table,
}

/// Why a `WITH` is not run part by part. `instead`: a view's triggers write
/// in it.
fn refused(instead: bool, what: &str) -> Failure {
    let one = match instead {
        true => "writes a view by its INSTEAD OF triggers",
        false => "writes a partitioned table under row-level security or a view's CHECK OPTION",
    };
    ("0A000".into(), format!("a WITH that {one} and {what} is not supported"))
}

/// A part that writes a partitioned table reads as of now, and would take in
/// what another part wrote.
fn parts_meet_in_a_parent() -> Failure {
    let message = "a WITH in which one part writes a partitioned table, and reads or changes what another part writes, is not supported";
    ("0A000".into(), message.into())
}

/// What each part writes, `shapes` naming the table under a view that is
/// written through; or why the statement is not run.
async fn targets(
    database: &Arc<Database>,
    state: &SessionState,
    texts: &[&str],
    shapes: &mut [Shape],
) -> Result<Vec<Target>, Failure> {
    let tx = state.current_tx();
    let refusal = |(code, message): (&'static str, String)| (code.to_string(), message);
    let mut all = Vec::with_capacity(shapes.len());
    let mut instead = false;
    for text in texts.iter().filter(|text| !writes_inside(text)) {
        instead |= view_writes::written_instead(database, text, tx).await.map_err(refusal)?.is_some();
    }
    for (text, shape) in texts.iter().zip(shapes.iter_mut()) {
        if shape.locks {
            return Err(refused(instead, "locks rows"));
        }
        let Some((table, _)) = &mut shape.target else {
            all.push(Target::None);
            continue;
        };
        // (Its own `WITH` would be another statement's, with a beginning of
        // its own.)
        let Some(event) = shape.verb.filter(|_| !writes_inside(text)) else {
            return Err(refused(instead, "has a MERGE, or a write inside another part,"));
        };
        if let Some(view) = view_writes::written_instead(database, text, tx).await.map_err(refusal)? {
            all.push(Target::Instead(view, event));
            continue;
        }
        if database.names_a_view(table)
            && let Some(view) = crate::core::rql::views::lookup(database, table, tx).await.map_err(failure)?
        {
            *table = view_writes::table_under(database, &view, &[], tx).await.map_err(refusal)?.0;
            all.push(Target::Through);
        } else {
            all.push(Target::Table);
        }
    }
    with_partitions(database, tx, shapes).await.map_err(failure)?;
    let parent = shapes.iter().any(|shape| shape.target.as_ref().is_some_and(|(table, _)| database.declared_partitions.contains(table)));
    if instead && parent {
        return Err(refused(true, "writes a partitioned table"));
    }
    // (A row that two parts change is the first one's, and a part run as a
    // statement of its own does not know of the others' rows.)
    let changed: Vec<Vec<&String>> = shapes
        .iter()
        .filter_map(|shape| shape.target.as_ref().filter(|(_, changes)| *changes).map(|(table, _)| (table, shape)))
        .map(|(table, shape)| std::iter::once(table).chain(&shape.partitions).collect())
        .collect();
    let twice = |at: usize, table: &String| changed[at + 1..].iter().any(|then| then.contains(&table));
    if changed.iter().enumerate().any(|(at, tables)| tables.iter().copied().any(|table| database.has_table(table) && twice(at, table))) {
        return Err(refused(instead, "changes rows of one table in two parts"));
    }
    Ok(all)
}

/// What the parts that have run wrote.
#[derive(Default)]
struct Written {
    tables: std::collections::HashSet<String>,
    /// A trigger's body ran before a row was written: it may have written any.
    any: bool,
}

impl Written {
    fn nothing(&self) -> bool {
        self.tables.is_empty() && !self.any
    }

    async fn note(&mut self, database: &Arc<Database>, tx: Option<TxId>, target: &Target, shape: &Shape) -> Result<(), Failure> {
        let Some((table, _)) = &shape.target else { return Ok(()) };
        self.any |= matches!(target, Target::Instead(..));
        for table in std::iter::once(table).chain(&shape.partitions) {
            if !self.any && triggers::may_have_triggers(database, table).await {
                let all = triggers_for(database, tx, table, &[Event::Insert, Event::Update, Event::Delete]).await?;
                self.any |= all.iter().any(|(t, _)| t.timing == Timing::Before);
            }
            self.tables.insert(table.clone());
        }
        Ok(())
    }
}

/// Whether the part `text`, which writes a partitioned table, may meet what
/// is `written`: in what it names, or in what the views and the policies
/// under that read. What cannot be told of those is said to.
async fn meets_written(
    database: &Arc<Database>,
    state: &SessionState,
    text: &str,
    shape: &Shape,
    written: &Written,
) -> Result<bool, Failure> {
    use crate::core::rql::{declared_partitions as dp, lock_set, policies, privileges, views};
    if written.nothing() {
        return Ok(false);
    }
    let of_target = shape.target.iter().filter(|(_, changes)| *changes).map(|(table, _)| table).chain(&shape.partitions);
    let changes = shape.target.as_ref().is_some_and(|(_, changes)| *changes);
    if written.any || changes && of_target.into_iter().any(|t| written.tables.contains(t)) {
        return Ok(true);
    }
    let refusal = |(code, message): (&'static str, String)| (code.to_string(), message);
    let tx = state.current_tx();
    // (As `shapes_of` names them.)
    let plain = |name: &str| crate::core::sql_scan::last_name_segment(name).trim_matches('"').to_string();
    let mut reads: Vec<String> = shape.reads.clone();
    // The views it reads and writes through, and those under them.
    let mut views: Vec<String> = lock_set::relation_references(text).iter().map(|r| plain(&r.name)).filter(|n| database.names_a_view(n)).collect();
    let mut at = 0;
    while let Some(name) = views.get(at).cloned() {
        at += 1;
        let Some(view) = views::lookup(database, &name, tx).await.map_err(failure)? else { continue };
        if crate::core::rql::functions::may_call_a_routine(database, &view.definition).await {
            return Ok(true);
        }
        for r in lock_set::relation_references(&crate::core::sql_scan::fold_unquoted_identifiers(&view.definition)) {
            let name = plain(&r.name);
            if !database.names_a_view(&name) {
                reads.push(name);
            } else if !views.contains(&name) {
                views.push(name);
            }
        }
    }
    if !views.is_empty() {
        // Their owners' policies are read by whom each view is.
        let rows = privileges::load_shared(database, tx).await.map_err(|e| refusal(privileges::unreadable("privilege", &e.to_string())))?;
        for table in reads.iter().chain(shape.target.iter().map(|(table, _)| table)) {
            if policies::governed(database, &rows, table, tx).await {
                return Ok(true);
            }
        }
    } else {
        let actor = policies::Actor { role: &state.principal.name, superuser: !policy_paths::held_role(state) };
        if let Some(context) = Box::pin(policies::context(database, text, &actor, tx)).await.map_err(refusal)? {
            reads.extend(context.policies_read.iter().map(|name| plain(name)));
        }
    }
    for at in 0..reads.len() {
        if database.declared_partitions.contains(&reads[at]) {
            let partitions = dp::partition_names(database, &reads[at], tx).await.map_err(failure)?;
            reads.extend(partitions);
        }
    }
    Ok(reads.iter().any(|t| written.tables.contains(t)))
}

/// Runs the `WITH` of `defs` and `rest`, one transaction and one statement to
/// its triggers, and answers it.
pub(in crate::pgwire) async fn run_with_views<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    defs: &[CteDef],
    rest: &str,
    result_formats: &[i16],
    omit_description: bool,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let own_block = state.transaction.is_none();
    if own_block && let Err(e) = super::super::view_statements::open_own_block(database, state).await? {
        return fail_statement(state, stream, sqlstate_for(&e), &e).await;
    }
    let mut shapes = shapes_of(defs, rest);
    let texts: Vec<&str> = defs
        .iter()
        .map(|d| d.body.as_str())
        .chain(std::iter::once(rest))
        .map(|text| crate::core::sql_scan::after_leading_comments(text.trim()))
        .collect();
    let targets = match Box::pin(targets(database, state, &texts, &mut shapes)).await {
        Ok(targets) => targets,
        Err(e) => return answer(database, state, stream, own_block, &[], Err(e)).await,
    };
    let Some((mark, began)) = open_mark(database, state, None) else {
        let e = ("XX000".to_string(), "the parts of a WITH were run outside a transaction".to_string());
        return answer(database, state, stream, own_block, &[], Err(e)).await;
    };
    let fired = StatementTriggers::of_several(Parts {
        began,
        meet: true,
        shared: Vec::new(),
        // Any of its triggers may write any table.
        done: parking_lot::Mutex::new(Done { any_table: true, ..Done::default() }),
        goes: Vec::new(),
        later: Vec::new(),
    });
    // Its privileges were asked as it was written (`fire_in_block`).
    let held = Held::internal(state);
    // (Said with the reply, not lost between two parts: `notice::hold`.)
    let notices = crate::core::notice::hold();
    let parts = parts(database, &mut *held.state, defs, &texts, &shapes, &targets, &fired, result_formats);
    let mut ran = Box::pin(parts).await;
    if matches!(ran, Ok(Ok(_))) {
        match Box::pin(fired.end(database, &mut *held.state)).await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => ran = Ok(Err(e)),
            Err(e) => ran = Err(e),
        }
    }
    drop(held);
    close_mark(database, state, mark, matches!(ran, Ok(Ok(_))));
    drop(notices);
    let (out, result): (Vec<u8>, _) = match ran? {
        Ok(reply) if omit_description => {
            let kept = messages(&reply).into_iter().filter(|(kind, _)| *kind != b'T');
            (kept.flat_map(|(_, message)| message.to_vec()).collect(), Ok(None))
        }
        Ok(reply) => (reply, Ok(None)),
        Err(e) => (Vec::new(), Err(e)),
    };
    answer(database, state, stream, own_block, &out, result).await
}

/// The parts of [`run_with_views`]: the reply of the statement after the
/// `WITH`.
#[allow(clippy::too_many_arguments)]
async fn parts(
    database: &Arc<Database>,
    state: &mut SessionState,
    defs: &[CteDef],
    texts: &[&str],
    shapes: &[Shape],
    targets: &[Target],
    fired: &StatementTriggers,
    result_formats: &[i16],
) -> io::Result<Result<Vec<u8>, Failure>> {
    let mut known: Vec<(String, String)> = Vec::new();
    let mut answered = Vec::new();
    let mut written = Written::default();
    let a_parent = |part: usize| shapes[part].target.as_ref().is_some_and(|(table, _)| database.declared_partitions.contains(table));
    for step in steps(shapes) {
        let part = match step {
            // The partitions fire their own triggers, as they are written.
            Step::Begin(part) if a_parent(part) => continue,
            Step::Begin(part) => {
                let text = texts[part];
                let (event, table, all) = match &targets[part] {
                    // (Written through a view, its triggers fire as it runs.)
                    Target::None | Target::Through => continue,
                    Target::Instead(view, event) => match triggers_for(database, state.current_tx(), view, &[*event]).await {
                        Ok(all) => (*event, view.clone(), all),
                        Err(e) => return Ok(Err(e)),
                    },
                    Target::Table => match firing_alone(database, state, text).await {
                        Some(Firing::Table { event, table, triggers: Ok(all) }) => (event, table, all),
                        Some(Firing::Table { triggers: Err(e), .. }) => return Ok(Err(e)),
                        _ => continue,
                    },
                };
                let events: Vec<(Event, Vec<String>)> =
                    trigger_upsert::events_of(event, text).into_iter().map(|event| (event, assigned_columns(event, text))).collect();
                let fields = database.schema_view(&table).map(|view| visible_fields(view.schema())).unwrap_or_default();
                if let Err(e) = Box::pin(fired.begin(database, state, &table, &events, &fields, &all)).await? {
                    return Ok(Err(e));
                }
                written.any |= all.iter().any(|(t, _)| !t.row_level && t.timing == Timing::Before);
                continue;
            }
            Step::Run(part) => part,
        };
        if a_parent(part) {
            match Box::pin(meets_written(database, state, texts[part], &shapes[part], &written)).await {
                Ok(false) => {}
                Ok(true) => return Ok(Err(parts_meet_in_a_parent())),
                Err(e) => return Ok(Err(e)),
            }
        }
        let (def, body) = (defs.get(part), texts[part]);
        let writes = !matches!(targets[part], Target::None);
        let text = match def {
            Some(def) if !writes => alone(&known, def),
            _ => with_before(&clause(&known, body), body),
        };
        let formats = if def.is_none() { result_formats } else { &[] };
        // (Said before the session is lent to the part.)
        let source = a_parent(part).then(|| of_transaction(state, fired.parts.as_ref().map(|p| &p.began))).flatten();
        let run = Box::pin(wire_resolved_as_caller(database, &mut *state, &text, formats));
        let ran = if a_parent(part) {
            // As `with_parts` runs one.
            let table = shapes[part].target.as_ref().map(|(table, _)| table.as_str()).unwrap_or_default();
            let run = Box::pin(fresh(crate::core::rql::statement_snapshot::with_source(source, run)));
            let within = fired.within(triggers::holding(true, run));
            let (ran, held) = Box::pin(fired.writing(table, within)).await;
            fired.act(held);
            ran?
        } else if writes {
            let mine = StatementTriggers { apart: true, ..fired.clone() };
            Box::pin(RUN_FOR.scope(Some(mine), fresh(run))).await?
        } else {
            let began = fired.parts.as_ref().map(|p| p.began.clone());
            Box::pin(fresh(crate::core::rql::statement_snapshot::under(began, run))).await?
        };
        let reply = match ran {
            Ok(reply) => reply,
            Err(message) => return Ok(Err(failure_of(state, message, true))),
        };
        if let Err(e) = written.note(database, state.current_tx(), &targets[part], &shapes[part]).await {
            return Ok(Err(e));
        }
        let Some(def) = def else {
            answered = reply;
            continue;
        };
        // One that returns nothing has nothing to be read by its name.
        if writes && returning_split(body).is_none() {
            continue;
        }
        match constant(def, &decode(&reply)) {
            Ok(text) => known.push((def.name.clone(), text)),
            Err(e) => return Ok(Err(e)),
        }
    }
    Ok(Ok(answered))
}

/// Whether the statement running is a part of such a `WITH`, whose write is
/// made a row at a time whatever its table's triggers.
pub(in crate::pgwire) fn is_a_part() -> bool {
    RUN_FOR.try_with(|run| run.as_ref().is_some_and(|run| run.apart && run.parts.is_some())).unwrap_or(false)
}
