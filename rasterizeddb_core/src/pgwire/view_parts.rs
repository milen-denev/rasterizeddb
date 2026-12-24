//! A `WITH` some of whose parts are writes of a view that its `INSTEAD OF`
//! triggers do.
//!
//! Such a write goes a row at a time through functions that may write any
//! table, and no text of the whole statement says what is read and written.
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

fn refused(what: &str) -> Failure {
    ("0A000".into(), format!("a WITH that writes a view by its INSTEAD OF triggers and {what} is not supported"))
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
    for (text, shape) in texts.iter().zip(shapes.iter_mut()) {
        if shape.locks {
            return Err(refused("locks rows"));
        }
        let Some((table, _)) = &mut shape.target else {
            all.push(Target::None);
            continue;
        };
        // (Its own `WITH` would be another statement's, with a beginning of
        // its own.)
        let Some(event) = shape.verb.filter(|_| !writes_inside(text)) else {
            return Err(refused("has a write inside another part"));
        };
        if let Some(view) = view_writes::written_instead(database, text, tx).await.map_err(refusal)? {
            all.push(Target::Instead(view, event));
            continue;
        }
        if database.views.contains(table)
            && let Some(view) = crate::core::rql::views::lookup(database, table, tx).await.map_err(failure)?
        {
            *table = view_writes::table_under(database, &view, &[], tx).await.map_err(refusal)?.0;
            all.push(Target::Through);
        } else {
            all.push(Target::Table);
        }
        if database.declared_partitions.contains(table) {
            return Err(refused("writes a partitioned table"));
        }
    }
    // (A row that two parts change is the first one's, and a part run as a
    // statement of its own does not know of the others' rows.)
    if shared_tables(shapes).iter().any(|table| database.has_table(table)) {
        return Err(refused("changes rows of one table in two parts"));
    }
    Ok(all)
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
    for step in steps(shapes) {
        let part = match step {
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
                continue;
            }
            Step::Run(part) => part,
        };
        let (def, body) = (defs.get(part), texts[part]);
        let writes = !matches!(targets[part], Target::None);
        let text = match def {
            Some(def) if !writes => alone(&known, def),
            _ => with_before(&clause(&known, body), body),
        };
        let formats = if def.is_none() { result_formats } else { &[] };
        let run = Box::pin(wire_resolved_as_caller(database, &mut *state, &text, formats));
        let ran = if writes {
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
