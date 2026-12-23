//! What one statement writes besides the table it is fired for: a
//! `TRUNCATE` of several tables, the writes in a `WITH` and after it, and
//! the actions of the foreign keys that reference a written row. Each table
//! has its own triggers, and `trigger_exec` fires them for one at a time.

use super::*;
use crate::core::mvcc::Visibility;
use crate::core::rql::cte::CteDef;
use crate::core::rql::triggers::HeldAction;

/// What one client's statement does once its rows are written, on every table
/// it writes: its own, those its foreign keys' actions reach, those written
/// in its `WITH`. As in PostgreSQL it is one queue, in the order the rows were
/// written: a row's foreign keys' actions, then its `AFTER` triggers; a
/// table's `AFTER` statement triggers behind the rows of the write that was
/// the last to reach it. What an action writes joins at the end, so a chain
/// of actions of any length runs one after another, and a cycle ends when
/// its action finds no row left.
///
/// A table's statement triggers fire once for an event, however many parts
/// write it: its `BEFORE` ones when the first does. A statement in a
/// trigger's body is one of its own.
#[derive(Clone)]
pub(super) struct StatementTriggers {
    whole: std::sync::Arc<parking_lot::Mutex<Whole>>,
    /// Made for this statement, whose end is where the queue is run; not for
    /// one run as another's action.
    ends_here: bool,
    /// The statement has several parts that write (`run_with_clause`).
    several: bool,
}

#[derive(Default)]
struct Whole {
    /// The tables whose `BEFORE` statement triggers have fired, by event.
    begun: Vec<(String, Event)>,
    later: std::collections::VecDeque<Later>,
    /// How many of them are actions.
    acting: usize,
    checks: crate::core::rql::executor::ChecksLeft,
}

/// One thing of the queue.
enum Later {
    /// A foreign key's action on a table with triggers for it.
    Action(HeldAction),
    /// The `AFTER` triggers of one row whose `WHEN` holds, in name order.
    Row {
        triggers: Vec<std::sync::Arc<(TriggerDef, PlBlock)>>,
        event: Event,
        fields: std::sync::Arc<Vec<crate::core::row::schema::SchemaField>>,
        new: Option<Values>,
        old: Option<Values>,
    },
    /// A table's `AFTER` statement triggers.
    Table {
        table: String,
        event: Event,
        /// The columns its last write of an `UPDATE` sets: the triggers'
        /// `UPDATE OF` is judged by that one, as in PostgreSQL.
        assigned: Vec<String>,
        fields: Vec<crate::core::row::schema::SchemaField>,
        after: Triggers,
    },
}

tokio::task_local! {
    /// The statement a foreign key's action is run for; `None` in a
    /// trigger's body.
    static RUN_FOR: Option<StatementTriggers>;
}

/// Runs `body`, a trigger function's: what it runs are statements of their
/// own, whatever statement fired it.
pub(super) fn apart<F: std::future::Future>(body: F) -> impl std::future::Future<Output = F::Output> {
    RUN_FOR.scope(None, body)
}

/// The session with what is set of it while a statement of the server's own
/// runs, and put back when this is dropped: when the statement unwinds or is
/// given up too, and the session is read again after it.
struct Held<'a> {
    state: &'a mut SessionState,
    was: Was,
}

/// What [`Held`] puts back.
enum Was {
    PartitionInternal(bool),
    /// How many tables' triggers were held back.
    Suppressed(usize),
    Whole { view_internal: bool, client_text: bool, native_capture: bool, native_result: Option<Vec<u8>> },
}

impl<'a> Held<'a> {
    /// For what is part of a write whose privileges were asked.
    fn internal(state: &'a mut SessionState) -> Held<'a> {
        let was = Was::PartitionInternal(std::mem::replace(&mut state.partition_internal, true));
        Held { state, was }
    }

    /// With the triggers of `tables` held back.
    fn suppressing(state: &'a mut SessionState, tables: impl Iterator<Item = String>) -> Held<'a> {
        let was = Was::Suppressed(state.triggers_suppressed.len());
        state.triggers_suppressed.extend(tables);
        Held { state, was }
    }

    /// For the engine's own text, whose tables go by their own names.
    fn whole(state: &'a mut SessionState) -> Held<'a> {
        let was = Was::Whole {
            view_internal: std::mem::replace(&mut state.view_internal, true),
            client_text: std::mem::replace(&mut state.client_text, false),
            // Its rows to the buffer it is given, never a native session's
            // answer.
            native_capture: std::mem::replace(&mut state.native_capture, false),
            native_result: state.native_result.take(),
        };
        state.names_resolved = true;
        Held { state, was }
    }
}

impl Drop for Held<'_> {
    fn drop(&mut self) {
        match &mut self.was {
            Was::PartitionInternal(was) => self.state.partition_internal = *was,
            Was::Suppressed(were) => self.state.triggers_suppressed.truncate(*were),
            Was::Whole { view_internal, client_text, native_capture, native_result } => {
                self.state.names_resolved = false;
                self.state.native_capture = *native_capture;
                self.state.native_result = native_result.take();
                self.state.view_internal = *view_internal;
                self.state.client_text = *client_text;
            }
        }
    }
}

impl StatementTriggers {
    /// Those of the statement about to run: the client's it is an action of,
    /// or its own.
    pub(super) fn of_statement() -> StatementTriggers {
        match RUN_FOR.try_with(Clone::clone).ok().flatten() {
            Some(outer) => StatementTriggers { ends_here: false, ..outer },
            None => StatementTriggers { whole: Default::default(), ends_here: true, several: false },
        }
    }

    /// Those of a statement with several parts that write.
    fn of_several() -> StatementTriggers {
        StatementTriggers { several: true, ..StatementTriggers::of_statement() }
    }

    /// Notes that `event` is about to be done to `table`. Whether this is the
    /// first time, and its `BEFORE` statement triggers are to fire.
    pub(super) fn begins(&self, table: &str, event: Event) -> bool {
        let mut whole = self.whole.lock();
        if whole.begun.iter().any(|(t, e)| *e == event && t == table) {
            return false;
        }
        whole.begun.push((table.to_string(), event));
        true
    }

    /// Notes that a write of `event` to `table`, whose triggers are `all`, is
    /// done, having set the columns `assigned`. The `AFTER` statement
    /// triggers an earlier write left are this one's now.
    pub(super) fn done(
        &self,
        table: &str,
        event: Event,
        fields: &[crate::core::row::schema::SchemaField],
        all: &[(TriggerDef, PlBlock)],
        assigned: &[String],
    ) {
        let after: Triggers =
            all.iter().filter(|(t, _)| !t.row_level && t.timing == Timing::After && t.events.contains(&event)).cloned().collect();
        if after.is_empty() {
            return;
        }
        let mut whole = self.whole.lock();
        whole.later.retain(|l| !matches!(l, Later::Table { table: t, event: e, .. } if *e == event && t == table));
        whole.later.push_back(Later::Table {
            table: table.to_string(),
            event,
            assigned: assigned.to_vec(),
            fields: fields.to_vec(),
            after,
        });
    }

    /// Puts off the actions a row's write held back.
    pub(super) fn act(&self, held: Vec<HeldAction>) {
        if !held.is_empty() {
            let mut whole = self.whole.lock();
            whole.acting += held.len();
            whole.later.extend(held.into_iter().map(Later::Action));
        }
    }

    /// Puts off the `AFTER` triggers of a row.
    pub(super) fn row(
        &self,
        triggers: Vec<std::sync::Arc<(TriggerDef, PlBlock)>>,
        event: Event,
        fields: &std::sync::Arc<Vec<crate::core::row::schema::SchemaField>>,
        new: Option<Values>,
        old: Option<Values>,
    ) {
        if !triggers.is_empty() {
            self.whole.lock().later.push_back(Later::Row { triggers, event, fields: fields.clone(), new, old });
        }
    }

    /// Runs `write`, one of the statement's to `table`, leaving what its
    /// foreign keys check to the statement's end where a write to come may
    /// answer it.
    pub(super) async fn writing<F: std::future::Future>(&self, table: &str, write: F) -> F::Output {
        let mut checks = std::mem::take(&mut self.whole.lock().checks);
        let of = (!self.several).then_some(table);
        let out = crate::core::rql::executor::one_of_several_writes(of, &mut checks, write).await;
        self.whole.lock().checks = checks;
        out
    }

    /// Runs the queue, once everything the statement writes itself is
    /// written; nothing for one run as another's action.
    pub(super) async fn end(&self, database: &Arc<Database>, state: &mut SessionState) -> io::Result<Result<(), Failure>> {
        if !self.ends_here {
            return Ok(Ok(()));
        }
        // As for the triggers `fire_in_block` fires.
        let held = Held::internal(state);
        let ran = Box::pin(self.run_later(database, &mut *held.state)).await;
        drop(held);
        ran
    }

    async fn run_later(&self, database: &Arc<Database>, state: &mut SessionState) -> io::Result<Result<(), Failure>> {
        if let Err(e) = Box::pin(self.check(database, state, false)).await {
            return Ok(Err(e));
        }
        loop {
            let (next, acting) = {
                let mut whole = self.whole.lock();
                // A key that only refuses is asked once no action is left
                // that may still take the rows it would find.
                let acting = whole.acting > 0;
                let next = whole.later.pop_front();
                if matches!(next, Some(Later::Action(_))) {
                    whole.acting -= 1;
                }
                (next, acting)
            };
            if !acting && let Err(e) = Box::pin(self.check(database, state, true)).await {
                return Ok(Err(e));
            }
            let Some(next) = next else { return Ok(Ok(())) };
            if let Err(e) = crate::core::cancel::step().await {
                return Ok(Err(failure(e.to_string())));
            }
            let ran = match next {
                Later::Action(action) => match Box::pin(act(database, state, &action, self)).await? {
                    Ok(()) => Box::pin(self.check(database, state, false)).await,
                    Err(e) => Err(e),
                },
                Later::Row { triggers, event, fields, new, old } => {
                    let mut ran = Ok(());
                    for trigger in &triggers {
                        let (trigger, block) = &**trigger;
                        let fire = fire_one(database, state, trigger, block, event, &fields, new.clone(), old.clone());
                        ran = fresh(Box::pin(fire)).await?.map(|_| ());
                        if ran.is_err() {
                            break;
                        }
                    }
                    ran
                }
                Later::Table { event, assigned, fields, after, .. } => {
                    let mut ran = Ok(());
                    for (trigger, block) in &after {
                        ran = Box::pin(fire_for_statement(database, state, trigger, block, event, &assigned, &fields)).await?;
                        if ran.is_err() {
                            break;
                        }
                    }
                    ran
                }
            };
            if let Err(e) = ran {
                return Ok(Err(e));
            }
        }
    }

    /// Asks what the writes left to check: keys with no parent, and with
    /// `parents` keys that are gone and still referenced.
    async fn check(&self, database: &Arc<Database>, state: &SessionState, parents: bool) -> Result<(), Failure> {
        let mut checks = std::mem::take(&mut self.whole.lock().checks);
        if checks.is_empty() {
            return Ok(());
        }
        let Some(tx) = state.current_tx() else {
            return Err(("XX000".into(), "a write's foreign keys were checked outside its transaction".into()));
        };
        let mut ran = checks.check_children(database, tx).await;
        if parents && ran.is_ok() {
            ran = checks.check_parents(database, tx).await;
        }
        self.whole.lock().checks = checks;
        ran.map_err(failure)
    }
}

/// Fires the statement trigger `trigger`, when its `UPDATE OF` names one of
/// the columns `assigned` and its `WHEN` is true.
#[allow(clippy::too_many_arguments)]
pub(super) async fn fire_for_statement(
    database: &Arc<Database>,
    state: &mut SessionState,
    trigger: &TriggerDef,
    block: &PlBlock,
    event: Event,
    assigned: &[String],
    fields: &[crate::core::row::schema::SchemaField],
) -> io::Result<Result<(), Failure>> {
    match Box::pin(applies(database, state, trigger, event, assigned, fields, None, None)).await? {
        Ok(true) => {}
        Ok(false) => return Ok(Ok(())),
        Err(e) => return Ok(Err(e)),
    }
    Ok(fresh(Box::pin(fire_one(database, state, trigger, block, event, fields, None, None))).await?.map(|_| ()))
}

/// Runs `sql`, the engine's own text by now, whose tables go by their own
/// names: everything it answers, or its error with the code it was raised
/// with.
pub(super) async fn run_whole(
    database: &Arc<Database>,
    state: &mut SessionState,
    sql: &str,
    result_formats: &[i16],
    omit_description: bool,
) -> io::Result<Result<Vec<u8>, Failure>> {
    let mut sink = std::io::Cursor::new(Vec::<u8>::new());
    let held = Held::whole(state);
    let ran = internal_run(Box::pin(execute_inner_statement(
        database,
        &mut *held.state,
        &mut sink,
        sql,
        result_formats,
        omit_description,
    )))
    .await;
    drop(held);
    ran?;
    let reply = sink.into_inner();
    if let Some(error) = super::view_statements::error_in(&reply) {
        return Ok(Err(error));
    }
    if state.statement_failed {
        return Ok(Err(failure(state.statement_error.clone().unwrap_or_else(|| "statement failed".to_string()))));
    }
    Ok(Ok(reply))
}

// ------------------------------------------------------- foreign key actions

/// Whether `stmt`, a write of `table`, may fire a trigger of another table
/// through a foreign key's action: a `DELETE`, an `UPDATE`, or an `INSERT`
/// whose `ON CONFLICT … DO UPDATE` sets a referenced column.
pub(super) async fn acts_on_triggers(database: &Arc<Database>, table: &str, event: Event, stmt: &str) -> bool {
    match event {
        Event::Delete => triggers::actions_may_fire(database, table, event, None).await,
        Event::Update => triggers::actions_may_fire(database, table, event, set_columns(stmt).as_deref()).await,
        // The keys first: most tables have none, and a long list of rows is
        // not read for them.
        Event::Insert => {
            triggers::actions_may_fire(database, table, Event::Update, None).await
                && match conflict_set(stmt) {
                    Some(set) => triggers::actions_may_fire(database, table, Event::Update, assigned_in(set).as_deref()).await,
                    None => false,
                }
        }
        Event::Truncate => false,
    }
}

/// The columns an `UPDATE` sets; `None` when its list cannot be read.
fn set_columns(stmt: &str) -> Option<Vec<String>> {
    let head = crate::core::rql::lexer_ir::returning_split(stmt).map_or(stmt, |(head, _)| head);
    assigned_in(crate::core::rql::policies::write_target(head)?.set)
}

/// What follows the `SET` of an `INSERT`'s `ON CONFLICT … DO UPDATE`; `None`
/// when it has none.
pub(super) fn conflict_set(stmt: &str) -> Option<&str> {
    use crate::core::rql::join::find_keyword;
    let conflict = find_keyword(stmt, "CONFLICT", 0)?;
    let update = find_keyword(stmt, "UPDATE", conflict)?;
    let set = find_keyword(stmt, "SET", update)?;
    stmt.get(set + "SET".len()..)
}

/// The columns assigned in `set`, a `SET` list and what follows it; `None`
/// when it cannot be read, or sets several from one row (`(a, b) = (…)`).
fn assigned_in(set: &str) -> Option<Vec<String>> {
    let assignments = crate::core::rql::lexer_ur::assignments_of_update(&format!("UPDATE t SET {set}"))?;
    let columns: Vec<String> = assignments.into_iter().map(|(column, _)| column).collect();
    columns.iter().all(|c| !c.starts_with('(')).then_some(columns)
}

/// The columns the `UPDATE` in `stmt` sets, itself one or an `INSERT`'s
/// `ON CONFLICT … DO UPDATE`; none for any other event.
pub(super) fn assigned_columns(event: Event, stmt: &str) -> Vec<String> {
    if event != Event::Update {
        return Vec::new();
    }
    let head = crate::core::rql::lexer_ir::returning_split(stmt).map_or(stmt, |(head, _)| head);
    let set = match crate::core::rql::policies::write_target(head) {
        Some(target) if event_of(crate::core::sql_scan::after_leading_comments(head)) == Some(Event::Update) => target.set.to_string(),
        _ => conflict_set(head).unwrap_or("").to_string(),
    };
    let assignments = crate::core::rql::lexer_ur::assignments_of_update(&format!("UPDATE t SET {set}")).unwrap_or_default();
    assignments
        .into_iter()
        // `(a, b) = (…)` sets each of them.
        .flat_map(|(column, _)| match column.trim().strip_prefix('(') {
            Some(list) => list.trim_end_matches(')').split(',').map(|c| c.trim().trim_matches('"').to_string()).collect::<Vec<_>>(),
            None => vec![column],
        })
        .collect()
}

/// Runs a foreign key's action a write put off (`triggers::holding`), as a
/// statement on its child table, whose triggers it fires; what follows from
/// it joins the queue of the client's statement (`fired`).
async fn act(
    database: &Arc<Database>,
    state: &mut SessionState,
    action: &HeldAction,
    fired: &StatementTriggers,
) -> io::Result<Result<(), Failure>> {
    let outer = StatementTriggers { several: false, ..fired.clone() };
    let run = RUN_FOR.scope(Some(outer), fresh(Box::pin(run_whole(database, state, &action.statement, &[], true))));
    if let Err(e) = run.await? {
        return Ok(Err(e));
    }
    let Some(tx) = state.current_tx() else {
        return Ok(Err(("XX000".into(), "a foreign key's action was run outside its statement's transaction".into())));
    };
    if let Err(e) = Box::pin(crate::core::rql::executor::held_action_left(database, action, tx)).await {
        return Ok(Err(failure(e)));
    }
    // The action read under the transaction's one snapshot: a child committed
    // since it was taken is a row it could not see, and must not be left
    // without its parent.
    let transactions = &database.transactions;
    if !action.to_default && transactions.has_pinned_snapshot(tx) {
        let count = format!("SELECT count(*) FROM {}", action.rows);
        let mut found = Vec::with_capacity(2);
        for snapshot in [transactions.snapshot(tx), transactions.snapshot_now(tx)] {
            let seen = Visibility::for_snapshot(snapshot, transactions.clone());
            let asked = crate::core::rql::statement_snapshot::under(Some(seen), Box::pin(query_resolved(database, state, &count)));
            match asked.await? {
                Ok(rows) => found.push(rows.rows),
                Err(e) => return Ok(Err(failure(e))),
            }
        }
        if found[0] != found[1] {
            return Ok(Err(("40001".into(), "could not serialize access due to concurrent update".into())));
        }
    }
    Ok(Ok(()))
}

// ----------------------------------------------------------------- TRUNCATE

/// Every table the `TRUNCATE` `stmt` empties, with its `TRUNCATE` triggers.
pub(super) async fn truncate_triggers(
    database: &Arc<Database>,
    state: &SessionState,
    stmt: &str,
) -> Result<Vec<(String, Triggers)>, Failure> {
    let Some(Ok(truncate)) = crate::core::rql::truncate::parse(stmt) else {
        return Ok(Vec::new());
    };
    let mut all = Vec::new();
    for table in crate::core::rql::truncate::emptied(database, &truncate) {
        let triggers = triggers_for(database, state.current_tx(), &table, &[Event::Truncate]).await?;
        all.push((table, triggers));
    }
    Ok(all)
}

/// Runs the `TRUNCATE` `stmt` of the tables `all`: their `BEFORE` triggers,
/// the statement, and their `AFTER` triggers, in one transaction.
pub(super) async fn run_truncate<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    stmt: &str,
    all: Vec<(String, Triggers)>,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let own_block = state.transaction.is_none();
    if own_block {
        if let Err(e) = super::view_statements::open_own_block(database, state).await? {
            return send_error_response(stream, sqlstate_for(&e), &e).await;
        }
    }
    let ran = Box::pin(truncate_all(database, state, stmt, &all)).await?;
    answer(database, state, stream, own_block, &[], ran.map(|()| Some("TRUNCATE TABLE".to_string()))).await
}

async fn truncate_all(
    database: &Arc<Database>,
    state: &mut SessionState,
    stmt: &str,
    all: &[(String, Triggers)],
) -> io::Result<Result<(), Failure>> {
    if let Err(e) = Box::pin(fire_truncate(database, state, all, Timing::Before)).await? {
        return Ok(Err(e));
    }
    let held = Held::suppressing(state, all.iter().map(|(table, _)| table.clone()));
    let ran = fresh(Box::pin(run_whole(database, &mut *held.state, stmt, &[], true))).await;
    drop(held);
    if let Err(e) = ran? {
        return Ok(Err(e));
    }
    Box::pin(fire_truncate(database, state, all, Timing::After)).await
}

/// The tables' `TRUNCATE` triggers of one timing, table by table.
async fn fire_truncate(
    database: &Arc<Database>,
    state: &mut SessionState,
    all: &[(String, Triggers)],
    timing: Timing,
) -> io::Result<Result<(), Failure>> {
    for (table, triggers) in all {
        let fields = database.schema_view(table).map(|view| visible_fields(view.schema())).unwrap_or_default();
        for (trigger, block) in triggers.iter().filter(|(t, _)| t.timing == timing) {
            if let Err(e) = Box::pin(fire_for_statement(database, state, trigger, block, Event::Truncate, &[], &fields)).await? {
                return Ok(Err(e));
            }
        }
    }
    Ok(Ok(()))
}

// --------------------------------------------------------------------- WITH

/// The definitions of a `WITH` statement that may write, and the statement
/// after them; `None` for any other statement, and for one that cannot be
/// read, which who runs it refuses.
pub(super) fn written_with(stmt: &str) -> Option<(Vec<CteDef>, String)> {
    use crate::core::sql_scan::contains_ignore_ascii_case as contains;
    if !crate::core::rql::cte::has_with_clause(stmt) || ![&b"insert"[..], b"update", b"delete"].iter().any(|w| contains(stmt, w)) {
        return None;
    }
    crate::core::rql::cte::split_with(stmt).ok().flatten()
}

/// Runs a `WITH` some of whose writes fire triggers, in one transaction.
///
/// The engine runs a definition's write by itself, below the triggers. So
/// each definition is run here, once and in order, a write that fires as any
/// other such write; what it returns stands in its place as the constants
/// they are for all that is run after it.
///
/// A part sees the rows the parts before it wrote, as it does where the
/// engine runs the whole statement (`cte::materialize`): one rule, whether
/// or not a trigger fires. PostgreSQL gives every part the snapshot the
/// statement began with, so that none sees another's writes but by
/// `RETURNING`, and a row two parts write is written by one of them only.
#[allow(clippy::too_many_arguments)]
pub(super) async fn run_with_clause<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    defs: &[CteDef],
    rest: &str,
    result_formats: &[i16],
    omit_description: bool,
    source: Option<Visibility>,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let own_block = state.transaction.is_none();
    if own_block {
        if let Err(e) = super::view_statements::open_own_block(database, state).await? {
            return send_error_response(stream, sqlstate_for(&e), &e).await;
        }
    }
    let mut out = Vec::new();
    // Its privileges were asked as it was written (`fire_in_block`).
    let held = Held::internal(state);
    let fired = StatementTriggers::of_several();
    let mut ran = Box::pin(with_parts(database, &mut *held.state, &mut out, defs, rest, result_formats, omit_description, &fired, source.as_ref())).await;
    if matches!(ran, Ok(Ok(_))) {
        match Box::pin(fired.end(database, &mut *held.state)).await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => ran = Ok(Err(e)),
            Err(e) => ran = Err(e),
        }
    }
    drop(held);
    answer(database, state, stream, own_block, &out, ran?).await
}

/// `source`, the snapshot the partitions a statement reads were listed for,
/// with what the transaction open has written by now: a part sees the rows
/// of the parts before it.
fn of_transaction(state: &SessionState, source: Option<&Visibility>) -> Option<Visibility> {
    let source = source?;
    Some(match (source, state.current_tx()) {
        (Visibility::AsOf { manager, snapshot }, Some(tx)) => {
            Visibility::for_snapshot(manager.snapshot_as(snapshot, tx), manager.clone())
        }
        _ => source.clone(),
    })
}

/// The parts of [`run_with_clause`]: the command tag, or `None` when the
/// statement's whole reply is in `out`.
#[allow(clippy::too_many_arguments)]
async fn with_parts(
    database: &Arc<Database>,
    state: &mut SessionState,
    out: &mut Vec<u8>,
    defs: &[CteDef],
    rest: &str,
    result_formats: &[i16],
    omit_description: bool,
    fired: &StatementTriggers,
    source: Option<&Visibility>,
) -> io::Result<Result<Option<String>, Failure>> {
    use crate::core::rql::lexer_ir::returning_split;
    use crate::core::rql::statement_snapshot::{under, with_source};
    // Each definition that has run, by name, as it is written from then on.
    let mut known: Vec<(String, String)> = Vec::new();
    for def in defs {
        // From its first word, which says what it is.
        let body = crate::core::sql_scan::after_leading_comments(def.body.trim());
        let writes = ["INSERT", "UPDATE", "DELETE", "MERGE"].iter().any(|w| crate::core::sql_scan::starts_with_keyword(body, w));
        let returns = returning_split(body).is_some();
        let source = of_transaction(state, source);
        let rows = match firing_alone(database, state, body).await {
            Some(Firing::Table { event, table, triggers }) => {
                let all = match triggers {
                    Ok(all) => all,
                    Err(e) => return Ok(Err(e)),
                };
                let with = clause(&known, body);
                let mut returned = Vec::new();
                let ran = fresh(Box::pin(fire_in_block(
                    database, state, &mut returned, body, event, &table, &all, &[], false, None, &with, fired, source,
                )));
                if let Err(e) = ran.await? {
                    return Ok(Err(e));
                }
                returned
            }
            _ if writes && !returns => {
                let text = with_before(&clause(&known, body), body);
                match fresh(with_source(source, Box::pin(run_whole(database, state, &text, &[], true)))).await? {
                    Ok(reply) => reply,
                    Err(e) => return Ok(Err(e)),
                }
            }
            // (One that writes and returns stores what it reads.)
            _ if writes => match fresh(with_source(source, Box::pin(run_whole(database, state, &alone(&known, def), &[], false)))).await? {
                Ok(reply) => reply,
                Err(e) => return Ok(Err(e)),
            },
            _ => match fresh(under(source, Box::pin(run_whole(database, state, &alone(&known, def), &[], false)))).await? {
                Ok(reply) => reply,
                Err(e) => return Ok(Err(e)),
            },
        };
        // One that returns nothing has nothing to be read by its name.
        if writes && !returns {
            continue;
        }
        match constant(def, &decode(&rows)) {
            Ok(text) => known.push((def.name.clone(), text)),
            Err(e) => return Ok(Err(e)),
        }
    }
    let rest = crate::core::sql_scan::after_leading_comments(rest.trim());
    let with = clause(&known, rest);
    let source = of_transaction(state, source);
    if let Some(Firing::Table { event, table, triggers }) = firing_alone(database, state, rest).await {
        let all = match triggers {
            Ok(all) => all,
            Err(e) => return Ok(Err(e)),
        };
        let ran = fresh(Box::pin(fire_in_block(
            database,
            state,
            out,
            rest,
            event,
            &table,
            &all,
            result_formats,
            omit_description,
            None,
            &with,
            fired,
            source,
        )));
        return Ok(ran.await?.map(Some));
    }
    let text = with_before(&with, rest);
    let run = with_source(source, Box::pin(run_whole(database, state, &text, result_formats, omit_description)));
    Ok(fresh(run).await?.map(|reply| {
        out.extend_from_slice(&reply);
        None
    }))
}

/// The definitions `text` names, by a word it holds; one more than it reads
/// (`"Abc"` for `abc`) does no harm.
fn named_in<'a>(known: &'a [(String, String)], text: &str) -> Vec<&'a str> {
    known
        .iter()
        .filter(|(name, _)| {
            // (A quote in a name is written twice.)
            let written = name.to_ascii_lowercase().replace('"', "\"\"");
            crate::core::sql_scan::contains_ignore_ascii_case(text, written.as_bytes())
        })
        .map(|(_, definition)| definition.as_str())
        .collect()
}

/// The `WITH` clause `text` reads those definitions by, a space after it;
/// "" when it names none.
fn clause(known: &[(String, String)], text: &str) -> String {
    match named_in(known, text) {
        named if named.is_empty() => String::new(),
        named => format!("WITH {} ", named.join(", ")),
    }
}

/// `with`, a clause made by [`clause`] or "", put before `text`: a query, or
/// an `INSERT` whose source is one. A `WITH` that query has of its own takes
/// the definitions in, as one clause is all that may stand there.
///
/// A name in both is the query's own from there on. What its definitions up
/// to that one read by it is still the outer one, which gets another name.
pub(super) fn with_before(with: &str, text: &str) -> String {
    use crate::core::rql::cte::{has_with_clause, replace_relation_references, split_with};
    let plain = || format!("{with}{text}");
    if with.is_empty() {
        return plain();
    }
    let (head, source) = match crate::core::rql::lexer_ir::insert_select_source(text) {
        Some((head, source)) => (head, crate::core::sql_scan::after_leading_comments(source)),
        None => ("", crate::core::sql_scan::after_leading_comments(text)),
    };
    if !has_with_clause(source) {
        return plain();
    }
    let (Ok(Some((mut outer, _))), Ok(Some((mut own, query)))) = (split_with(with), split_with(source)) else {
        return plain();
    };
    let recursive = own.iter().any(|d| d.recursive);
    outer.retain_mut(|def| {
        let Some(at) = own.iter().position(|d| d.name == def.name) else { return true };
        // Under RECURSIVE every definition sees the clause's own names.
        if recursive {
            return false;
        }
        let renamed = format!("rdb_outer_{}", def.name);
        let spelled = crate::core::rql::cte::written_name(&renamed);
        let mut read = false;
        for reader in &mut own[..=at] {
            let body = replace_relation_references(&reader.body, &def.name, &spelled);
            read |= body != reader.body;
            reader.body = body;
        }
        def.name = renamed;
        read
    });
    let all: Vec<String> = outer.iter().chain(&own).map(definition).collect();
    let before = if head.is_empty() { String::new() } else { format!("{} ", head.trim_end()) };
    format!("{before}WITH {}{} {query}", if recursive { "RECURSIVE " } else { "" }, all.join(", "))
}

/// `def` as a `WITH` clause has it.
fn definition(def: &CteDef) -> String {
    format!("{} AS ({})", def.head(), def.body)
}

/// `def` run for its rows, by its own name, which its body may read.
fn alone(known: &[(String, String)], def: &CteDef) -> String {
    let name = crate::core::rql::cte::written_name(&def.name);
    let own = definition(def);
    let mut all = named_in(known, &def.body);
    all.push(&own);
    format!("WITH {}{} SELECT * FROM {name}", if def.recursive { "RECURSIVE " } else { "" }, all.join(", "))
}

/// `def` with the rows its body gave in the body's place, each value cast to
/// its column's type.
///
/// A column of NULLs alone, and one of no row, is read as text whatever its
/// cast says; so a row of values stands beside them, which the definition
/// leaves out again.
fn constant(def: &CteDef, rows: &Rows) -> Result<String, Failure> {
    // A name with a capital keeps its quotes: this text is folded once more.
    use crate::core::rql::cte::written_name;
    let mut names = rows.names.clone();
    if let Some(columns) = &def.columns {
        if columns.len() > names.len() {
            return Err((
                "42P10".into(),
                format!(
                    "WITH query \"{}\" has {} columns available but {} columns specified",
                    def.name,
                    names.len(),
                    columns.len()
                ),
            ));
        }
        for (name, given) in names.iter_mut().zip(columns) {
            *name = given.clone();
        }
    }
    let casts: Vec<String> = rows
        .types
        .iter()
        .map(|oid| {
            cast_of_oid(*oid)
                .map(str::to_string)
                .or_else(|| crate::core::rql::catalog_model::format_type(i64::from(*oid), None))
                .unwrap_or_else(|| "text".to_string())
        })
        .collect();
    let name = written_name(&def.name);
    let list = names.iter().map(|n| written_name(n)).collect::<Vec<_>>().join(", ");
    let tuple = |row: &[Option<String>]| row.iter().zip(&casts).map(|(v, cast)| literal(v, Some(cast))).collect::<Vec<_>>().join(", ");
    let beside: Vec<Option<String>> = casts.iter().map(|cast| stand_in(cast).map(str::to_string)).collect();
    if rows.rows.is_empty() {
        return Ok(format!("{name} AS (SELECT * FROM (VALUES ({})) AS rdb_rows({list}) WHERE false)", tuple(&beside)));
    }
    let untyped = casts.iter().enumerate().any(|(i, cast)| cast != "text" && rows.rows.iter().all(|r| r.get(i).is_none_or(Option::is_none)));
    if untyped {
        let mut tuples = vec![format!("(0, {})", tuple(&beside))];
        tuples.extend(rows.rows.iter().enumerate().map(|(n, row)| format!("({}, {})", n + 1, tuple(row))));
        return Ok(format!(
            "{name} AS (SELECT {list} FROM (VALUES {}) AS rdb_rows(rdb_row, {list}) WHERE rdb_row > 0)",
            tuples.join(", ")
        ));
    }
    let tuples: Vec<String> = rows.rows.iter().map(|row| format!("({})", tuple(row))).collect();
    Ok(format!("{name} AS (SELECT * FROM (VALUES {}) AS rdb_rows({list}))", tuples.join(", ")))
}

/// A value of type `cast`, never shown; `None` for a type this knows none of.
fn stand_in(cast: &str) -> Option<&'static str> {
    Some(match cast {
        "smallint" | "integer" | "bigint" | "numeric" | "real" | "double precision" => "0",
        "text" | "bpchar" | "bytea" => "",
        "boolean" => "f",
        "date" => "2000-01-01",
        "timestamp" => "2000-01-01 00:00:00",
        "timestamptz" => "2000-01-01 00:00:00+00",
        "time" => "00:00:00",
        "uuid" => "00000000-0000-0000-0000-000000000000",
        "json" | "jsonb" => "{}",
        "interval" => "00:00:00",
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn def(name: &str, columns: Option<&[&str]>) -> CteDef {
        CteDef {
            name: name.to_string(),
            body: "SELECT 1".to_string(),
            columns: columns.map(|c| c.iter().map(|c| c.to_string()).collect()),
            recursive: false,
        }
    }

    fn rows(columns: &[(&str, u32)], rows: Vec<Vec<Option<&str>>>) -> Rows {
        Rows {
            names: columns.iter().map(|(n, _)| n.to_string()).collect(),
            types: columns.iter().map(|(_, t)| *t).collect(),
            rows: rows.into_iter().map(|r| r.into_iter().map(|v| v.map(str::to_string)).collect()).collect(),
            description: None,
            data: Vec::new(),
        }
    }

    #[tokio::test]
    async fn a_statement_that_unwinds_leaves_the_session_as_it_was() {
        use crate::core::stack_limit::{MESSAGE, said, unwind_with};
        let db = crate::replication::test_support::in_memory_database().await;
        let mut s = crate::pgwire::owner_tests::session(&db);
        s.state.client_text = true;
        s.state.native_capture = true;
        s.state.native_result = Some(vec![1]);
        let ended: std::thread::Result<()> = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let write = Held::internal(&mut s.state);
            let truncate = Held::suppressing(&mut *write.state, std::iter::once("t".to_string()));
            let run = Held::whole(&mut *truncate.state);
            let state = &*run.state;
            assert!(state.partition_internal && state.view_internal && state.names_resolved);
            assert!(!state.client_text && !state.native_capture && state.native_result.is_none());
            assert_eq!(state.triggers_suppressed, ["t"]);
            unwind_with(MESSAGE.to_string())
        }));
        assert_eq!(said(&*ended.unwrap_err()), Some(MESSAGE));
        let state = &s.state;
        assert!(!state.partition_internal && !state.view_internal && !state.names_resolved);
        assert!(state.client_text && state.native_capture && state.triggers_suppressed.is_empty());
        assert_eq!(state.native_result, Some(vec![1]));
    }

    /// The rows a definition gave are written as constants of their types.
    #[test]
    fn a_definition_that_ran_is_its_rows() {
        let two = rows(&[("id", 23), ("n", 25)], vec![vec![Some("1"), Some("it's")], vec![Some("2"), None]]);
        assert_eq!(
            constant(&def("moved", None), &two).unwrap(),
            "moved AS (SELECT * FROM (VALUES (CAST('1' AS integer), CAST('it''s' AS text)), \
             (CAST('2' AS integer), CAST(NULL AS text))) AS rdb_rows(id, n))"
        );
        assert_eq!(
            constant(&def("m", Some(&["a"])), &rows(&[("id", 23)], Vec::new())).unwrap(),
            "m AS (SELECT * FROM (VALUES (CAST('0' AS integer))) AS rdb_rows(a) WHERE false)"
        );
        assert_eq!(
            constant(&def("m", None), &rows(&[("id", 23)], vec![vec![None]])).unwrap(),
            "m AS (SELECT id FROM (VALUES (0, CAST('0' AS integer)), (1, CAST(NULL AS integer))) AS rdb_rows(rdb_row, id) WHERE rdb_row > 0)"
        );
        assert_eq!(
            constant(&def("My CTE", None), &rows(&[("Id", 23)], vec![vec![Some("1")]])).unwrap(),
            r#""My CTE" AS (SELECT * FROM (VALUES (CAST('1' AS integer))) AS rdb_rows("Id"))"#
        );
        assert_eq!(constant(&def("m", Some(&["a", "b"])), &rows(&[("id", 23)], Vec::new())).unwrap_err().0, "42P10");
    }

    #[test]
    fn a_part_reads_the_definitions_it_names() {
        let known = vec![("a".to_string(), "a AS (x)".to_string()), ("moved".to_string(), "moved AS (y)".to_string())];
        assert_eq!(clause(&known, "INSERT INTO t SELECT 1 FROM Moved"), "WITH moved AS (y) ");
        assert_eq!(clause(&known, "DELETE"), "");
        let quoted = vec![("a\"B".to_string(), "it".to_string())];
        assert_eq!(clause(&quoted, r#"SELECT 1 FROM "a""B""#), "WITH it ");
        let (defs, rest) = written_with("WITH s AS (SELECT 1 id) INSERT INTO w SELECT id FROM s").unwrap();
        assert_eq!((defs[0].name.as_str(), rest.as_str()), ("s", "INSERT INTO w SELECT id FROM s"));
        assert!(written_with("WITH s AS (SELECT 1) SELECT * FROM s").is_none());
    }

    /// One clause stands before a query, whichever definitions it is made of.
    #[test]
    fn a_query_with_a_with_of_its_own_takes_the_definitions_in() {
        let x = "WITH x AS (SELECT 1 AS a) ";
        assert_eq!(with_before("", "WITH y AS (SELECT 2) SELECT * FROM y"), "WITH y AS (SELECT 2) SELECT * FROM y");
        assert_eq!(with_before(x, "SELECT a FROM x"), "WITH x AS (SELECT 1 AS a) SELECT a FROM x");
        assert_eq!(
            with_before(x, "/* q */ WITH y AS (SELECT a FROM x) SELECT a FROM y"),
            "WITH x AS (SELECT 1 AS a), y AS (SELECT a FROM x) SELECT a FROM y"
        );
        assert_eq!(
            with_before(x, "INSERT INTO t (a) WITH y (b) AS (SELECT a FROM x) SELECT b FROM y"),
            "INSERT INTO t (a) WITH x AS (SELECT 1 AS a), y (b) AS (SELECT a FROM x) SELECT b FROM y"
        );
        // The query's own `x` hides the outer one, but not from itself.
        assert_eq!(with_before(x, "WITH x AS (SELECT 5 AS a) SELECT a FROM x"), "WITH x AS (SELECT 5 AS a) SELECT a FROM x");
        assert_eq!(
            with_before(x, "WITH x AS (SELECT a + 10 AS a FROM x) SELECT a FROM x"),
            "WITH rdb_outer_x AS (SELECT 1 AS a), x AS (SELECT a + 10 AS a FROM rdb_outer_x) SELECT a FROM x"
        );
        assert_eq!(
            with_before(x, "WITH RECURSIVE r (n) AS (SELECT a FROM x UNION ALL SELECT n + 1 FROM r WHERE n < 3) SELECT n FROM r"),
            "WITH RECURSIVE x AS (SELECT 1 AS a), r (n) AS (SELECT a FROM x UNION ALL SELECT n + 1 FROM r WHERE n < 3) SELECT n FROM r"
        );
    }

    #[test]
    fn the_columns_an_update_sets() {
        let named = |columns: &[&str]| Some(columns.iter().map(|c| c.to_string()).collect::<Vec<_>>());
        assert_eq!(set_columns("UPDATE p SET id = id + 1, v = 'x' WHERE id = 3 RETURNING *"), named(&["id", "v"]));
        assert_eq!(set_columns("UPDATE p SET (id, v) = (1, 'x')"), None, "any of them, for who asks");
        let upsert = |sql: &str| conflict_set(sql).and_then(assigned_in);
        assert_eq!(upsert("INSERT INTO p VALUES (1, 'SET') ON CONFLICT (id) DO UPDATE SET id = 5 WHERE p.id = 1 RETURNING id"), named(&["id"]));
        assert_eq!(upsert("INSERT INTO p VALUES (1, 'x') ON CONFLICT (id) DO NOTHING"), None);
        assert_eq!(upsert("INSERT INTO p SELECT 1, conflict FROM q"), None);
    }
    #[test]
    fn the_columns_a_statement_triggers_update_sets() {
        let of = |sql: &str| assigned_columns(Event::Update, sql);
        assert_eq!(of("UPDATE t SET a = 1, b = a + 1 WHERE c = 2 RETURNING d"), ["a", "b"]);
        assert_eq!(of("INSERT INTO t VALUES (1) ON CONFLICT (id) DO UPDATE SET b = excluded.b RETURNING a"), ["b"]);
        assert!(assigned_columns(Event::Insert, "INSERT INTO t VALUES (1)").is_empty());
    }
}
