//! What one statement writes besides the table it is fired for: a
//! `TRUNCATE` of several tables, the writes in a `WITH` and after it, and
//! the actions of the foreign keys that reference a written row. Each table
//! has its own triggers, and `trigger_exec` fires them for one at a time.

use super::*;
use crate::core::mvcc::Visibility;
use crate::core::rql::cte::CteDef;

#[path = "view_parts.rs"]
mod view_parts;
pub(in crate::pgwire) use view_parts::{is_a_part, run_with_views};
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
    /// The statement has several parts that write (`run_with_clause`,
    /// `of_partitions`, [`OverWrites`]).
    several: bool,
    /// What the parts of a `WITH` share.
    parts: Option<std::sync::Arc<Parts>>,
    /// The part about to run meets what another has written: it reads what
    /// was there when the statement began.
    apart: bool,
    /// The parts are an `UPDATE`'s or a `DELETE`'s of several partitions: a
    /// foreign key's action waits until all are done, or it would take a row
    /// that one of them is still to count.
    over_partitions: bool,
    /// Of a statement whose rows are written by many statements, one after
    /// another (a `MERGE`, a `COPY` by batches): what fires for the statement
    /// waits aside, so that the rows of all of them are one run of the queue.
    many_writes: bool,
    /// See [`Self::returns_under`]; of a statement that is no part of a `WITH`.
    returns: Option<Visibility>,
    /// See [`AsItGoes::returning`].
    returns_now: bool,
    /// See [`AsItGoes::values`].
    values_now: bool,
    /// See [`AsItGoes::set`].
    set_now: bool,
    /// What was taken out of its text.
    later: Option<std::sync::Arc<LaterCalls>>,
}

/// What the parts of a `WITH` share, each of which reads as if it were alone.
struct Parts {
    /// The snapshot the statement began with. What it writes is written under
    /// a savepoint opened since, which this one does not see.
    began: Visibility,
    /// Two parts meet in a table (`parts_meet`): a foreign key's action waits
    /// until all are done, or one would find the rows another's action took.
    meet: bool,
    /// The tables that several parts write, one of them not just new rows.
    shared: Vec<String>,
    done: parking_lot::Mutex<Done>,
    /// [`parts_as_they_go`].
    goes: Vec<(String, AsItGoes)>,
    /// What was taken out of their texts.
    later: PartsLater,
}

/// What the parts that have run wrote.
#[derive(Default)]
struct Done {
    tables: std::collections::HashSet<String>,
    /// A trigger ran, whose body may have written any table.
    any_table: bool,
    /// The rows of the shared tables, by table and what names each.
    rows: std::collections::HashSet<(String, String)>,
}

/// `began` as it would be now without what the statement has written.
pub(super) fn now_without(began: &Visibility) -> Visibility {
    match began {
        Visibility::AsOf { snapshot, manager } => Visibility::for_snapshot(manager.snapshot_now_as_of(snapshot), manager.clone()),
        _ => began.clone(),
    }
}

#[derive(Default)]
struct Whole {
    /// The tables whose `BEFORE` statement triggers have fired, by event.
    begun: Vec<(String, Event)>,
    /// The table a `MERGE` writes, with the columns its clauses set: an
    /// `UPDATE OF` asks for one of all of them, whatever a row's clause sets.
    sets: Option<(String, Vec<String>)>,
    /// The rows a `BEFORE` trigger left as they were (`RETURN NULL`).
    left_out: usize,
    later: std::collections::VecDeque<Later>,
    /// The rows of the queue's [`Later::Rows`], in its order.
    rows: Option<HeldWire>,
    /// Those its triggers read by the names of a `REFERENCING`.
    changed: Vec<transition_tables::SharedRows>,
    /// The [`Later::Table`]s of one of `many_writes`, until its rows are
    /// written.
    aside: Vec<Later>,
    /// The triggers and the fields the queue's rows name, each kept once.
    row_triggers: Vec<std::sync::Arc<(TriggerDef, PlBlock)>>,
    row_fields: Vec<std::sync::Arc<Vec<crate::core::row::schema::SchemaField>>>,
    /// How many of them are actions.
    acting: usize,
    checks: crate::core::rql::executor::ChecksLeft,
}

/// One thing of the queue.
enum Later {
    /// A foreign key's action on a table with triggers for it.
    Action(HeldAction),
    /// The `AFTER` triggers of rows one after the other, those whose `WHEN`
    /// holds, in name order: the same ones for each.
    Rows(AfterRows),
    /// A table's `AFTER` statement triggers.
    Table {
        table: String,
        event: Event,
        /// The columns its last write of an `UPDATE` sets: the triggers'
        /// `UPDATE OF` is judged by that one, as in PostgreSQL.
        assigned: Vec<String>,
        fields: Vec<crate::core::row::schema::SchemaField>,
        after: Triggers,
        changed: Option<transition_tables::SharedRows>,
    },
}

/// See [`Later::Rows`]. (The rows themselves are in [`Whole::rows`]: a load
/// of a million rows has one of these.)
#[derive(Clone)]
struct AfterRows {
    triggers: Vec<std::sync::Arc<(TriggerDef, PlBlock)>>,
    event: Event,
    fields: std::sync::Arc<Vec<crate::core::row::schema::SchemaField>>,
    /// The columns of the new row, and of the old one.
    new: Option<std::sync::Arc<Vec<String>>>,
    old: Option<std::sync::Arc<Vec<String>>>,
    /// All the rows of their statement, where one of the triggers names them.
    changed: Option<transition_tables::SharedRows>,
    count: usize,
}

impl AfterRows {
    /// Whether a row for these, with the columns of `new` and `old`, is one
    /// more of them.
    fn takes(
        &self,
        triggers: &[std::sync::Arc<(TriggerDef, PlBlock)>],
        event: Event,
        fields: &std::sync::Arc<Vec<crate::core::row::schema::SchemaField>>,
        new: Option<&Values>,
        old: Option<&Values>,
        changed: Option<&transition_tables::SharedRows>,
    ) -> bool {
        let same_rows = match (&self.changed, changed) {
            (None, None) => true,
            (Some(a), Some(b)) => std::sync::Arc::ptr_eq(a, b),
            _ => false,
        };
        let same = |names: &Option<std::sync::Arc<Vec<String>>>, row: Option<&Values>| match (names, row) {
            (None, None) => true,
            (Some(names), Some(row)) => names.len() == row.len() && names.iter().zip(row).all(|(name, (column, _))| name == column),
            _ => false,
        };
        self.event == event
            && std::sync::Arc::ptr_eq(&self.fields, fields)
            && self.triggers.len() == triggers.len()
            && self.triggers.iter().zip(triggers).all(|(a, b)| std::sync::Arc::ptr_eq(a, b))
            && same_rows
            && same(&self.new, new)
            && same(&self.old, old)
    }
}

tokio::task_local! {
    /// The statement a foreign key's action is run for; `None` in a
    /// function's body.
    static RUN_FOR: Option<StatementTriggers>;
    /// The snapshot from before the first of the statements that one of
    /// several partitions is run as, which the `RETURNING` of each reads under.
    static RETURNS: Option<Visibility>;
}

/// Runs `parts`, the statements a write of several partitions became, whose
/// `RETURNING` reads under `began`.
pub(in crate::pgwire) fn returning_as_of<F: std::future::Future>(
    began: Option<Visibility>,
    parts: F,
) -> impl std::future::Future<Output = F::Output> {
    RETURNS.scope(began, parts)
}

/// The snapshot [`returning_as_of`] gave the statement that runs.
pub(in crate::pgwire) fn returns_as_of() -> Option<Visibility> {
    RETURNS.try_with(Clone::clone).ok().flatten()
}

/// Runs `body`, a function's: what it runs are statements of their
/// own, whatever statement fired or called it.
pub(super) fn apart<F: std::future::Future>(body: F) -> impl std::future::Future<Output = F::Output> {
    RUN_FOR.scope(None, RETURNS.scope(None, crate::core::rql::deferred_constraints::apart(body)))
}

/// Whether the `MERGE` that is running sets one of `columns` of `table`.
pub(super) fn merge_sets(table: &str, columns: &[String]) -> bool {
    let asked = RUN_FOR.try_with(|run| {
        let Some(run) = run else { return false };
        let whole = run.whole.lock();
        whole.sets.as_ref().is_some_and(|(t, set)| t == table && columns.iter().any(|c| set.iter().any(|s| s.eq_ignore_ascii_case(c))))
    });
    asked.unwrap_or(false)
}

/// How many rows `BEFORE` triggers have left as they were in the statement that
/// is made of the one running ([`OverWrites`]).
pub(in crate::pgwire) fn rows_left_out() -> usize {
    RUN_FOR.try_with(|run| run.as_ref().map_or(0, |run| run.whole.lock().left_out)).unwrap_or(0)
}

/// What the writes of a `MERGE`, or of a `COPY` by batches, have in common:
/// the statement triggers of the target fire once for each event the clauses
/// may do, rows or none, and the `AFTER` triggers of the rows once all are
/// written.
pub(in crate::pgwire) struct OverWrites {
    fired: StatementTriggers,
    /// The table, or the view whose triggers write, and its triggers.
    table: String,
    all: Triggers,
    fields: Vec<crate::core::row::schema::SchemaField>,
    /// What the statement does, in PostgreSQL's order, and the columns it sets.
    events: Vec<(Event, Vec<String>)>,
}

impl OverWrites {
    /// Fires the `BEFORE` statement triggers of `table`.
    pub(in crate::pgwire) async fn begin(
        database: &Arc<Database>,
        state: &mut SessionState,
        table: String,
        events: Vec<(Event, Vec<String>)>,
    ) -> io::Result<Result<OverWrites, Failure>> {
        let of: Vec<Event> = events.iter().map(|(event, _)| *event).collect();
        let suppressed = state.triggers_suppressed.iter().any(|t| *t == table);
        let all = if !suppressed && !of.is_empty() && triggers::may_have_triggers(database, &table).await {
            match triggers_for(database, state.current_tx(), &table, &of).await {
                Ok(all) => all,
                Err(e) => return Ok(Err(e)),
            }
        } else {
            Vec::new()
        };
        let fields = match all.is_empty() {
            true => Vec::new(),
            false => database.schema_view(&table).map(|view| visible_fields(view.schema())).unwrap_or_default(),
        };
        let outer = StatementTriggers::of_statement();
        // (In a part of a `WITH` the parts' own order holds.)
        let fired = StatementTriggers { several: true, many_writes: outer.parts.is_none(), ..outer };
        if !all.is_empty() {
            fired.whole.lock().sets = events.iter().find(|(event, _)| *event == Event::Update).map(|(_, set)| (table.clone(), set.clone()));
            let held = Held::internal(state);
            let began = Box::pin(fired.begin(database, &mut *held.state, &table, &events, &fields, &all)).await;
            drop(held);
            if let Err(e) = began? {
                return Ok(Err(e));
            }
        }
        Ok(Ok(OverWrites { fired, table, all, fields, events }))
    }

    /// Runs `writes`, the statement's.
    pub(in crate::pgwire) fn within<F: std::future::Future>(&self, writes: F) -> impl std::future::Future<Output = F::Output> + use<F> {
        self.fired.within(writes)
    }

    /// Fires what waited for the last row.
    pub(in crate::pgwire) fn end<'a>(
        &'a self,
        database: &'a Arc<Database>,
        state: &'a mut SessionState,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = io::Result<Result<(), Failure>>> + Send + 'a>> {
        self.fired.whole.lock().sets = None;
        for (event, assigned) in self.events.iter().rev() {
            self.fired.done(&self.table, *event, &self.fields, &self.all, assigned);
        }
        Box::pin(self.fired.end(database, state))
    }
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
            None => {
                StatementTriggers {
                    whole: Default::default(),
                    ends_here: true,
                    several: false,
                    parts: None,
                    apart: false,
                    over_partitions: false,
                    many_writes: false,
                    returns: None,
                    returns_now: false,
                    values_now: false,
                    set_now: false,
                    later: None,
                }
            }
        }
    }

    /// Those of a statement whose `RETURNING` reads tables under `returns`, or
    /// as they are now, where that and its values do as it `goes`.
    pub(super) fn returning_under(self, returns: Option<Visibility>, goes: AsItGoes) -> StatementTriggers {
        StatementTriggers { returns, returns_now: goes.returning, values_now: goes.values, set_now: goes.set, later: None, ..self }
    }

    /// Those of a statement whose text `later` was taken out of.
    pub(super) fn with_later(self, later: Option<std::sync::Arc<LaterCalls>>) -> StatementTriggers {
        StatementTriggers { later, ..self }
    }

    /// Whether the rows of an `INSERT` are worked out one by one, each when
    /// those before it are written, for the functions put into them. (Those
    /// taken out of them say so themselves, [`LaterCalls`].)
    pub(super) fn values_one_by_one(&self) -> bool {
        self.values_now
    }

    /// Whether what an `UPDATE` sets by a query, all of them functions', is
    /// worked out for each row when those before it are written.
    pub(super) fn sets_one_by_one(&self) -> bool {
        self.set_now
    }

    pub(super) fn later(&self) -> Option<&std::sync::Arc<LaterCalls>> {
        self.later.as_ref()
    }

    /// The snapshot from before the statement's first write, which a query in
    /// its `RETURNING` reads under: it sees none of the statement's rows.
    pub(super) fn returns_under(&self) -> Option<Visibility> {
        if self.returns_now {
            return None;
        }
        self.parts.as_ref().map(|p| p.began.clone()).or_else(|| self.returns.clone())
    }

    /// Whether its `RETURNING` sees the rows written before each.
    pub(super) fn returns_as_it_goes(&self) -> bool {
        self.returns_now
    }

    /// Those of a statement with several parts that write.
    fn of_several(parts: Parts) -> StatementTriggers {
        StatementTriggers { several: true, parts: Some(std::sync::Arc::new(parts)), ..StatementTriggers::of_statement() }
    }

    /// Those of an `UPDATE` or `DELETE` run on one partition after another,
    /// each [`within`](Self::within) it.
    pub(super) fn of_partitions() -> StatementTriggers {
        StatementTriggers { several: true, over_partitions: true, ..StatementTriggers::of_statement() }
    }

    /// Whether more statements may write rows of it.
    pub(super) fn has_many_writes(&self) -> bool {
        self.many_writes
    }

    /// The `AFTER` row triggers among `all`, and `fields`, as the queue keeps
    /// them: the same ones for each write of a statement that has many.
    pub(super) fn for_rows(
        &self,
        all: &[(TriggerDef, PlBlock)],
        fields: &[crate::core::row::schema::SchemaField],
    ) -> (Vec<std::sync::Arc<(TriggerDef, PlBlock)>>, std::sync::Arc<Vec<crate::core::row::schema::SchemaField>>) {
        let after = || all.iter().filter(|(t, _)| t.row_level && t.timing == Timing::After);
        if after().next().is_none() {
            return Default::default();
        }
        let mut whole = self.whole.lock();
        let whole = &mut *whole;
        let triggers = after()
            .map(|trigger| match whole.row_triggers.iter().find(|t| ***t == *trigger) {
                Some(known) => known.clone(),
                None => {
                    let new = std::sync::Arc::new(trigger.clone());
                    whole.row_triggers.push(new.clone());
                    new
                }
            })
            .collect();
        let fields = match whole.row_fields.iter().find(|f| f.as_slice() == fields) {
            Some(known) => known.clone(),
            None => {
                let new = std::sync::Arc::new(fields.to_vec());
                whole.row_fields.push(new.clone());
                new
            }
        };
        (triggers, fields)
    }

    /// Runs `part`, a statement this one is made of.
    pub(super) fn within<F: std::future::Future>(&self, part: F) -> impl std::future::Future<Output = F::Output> + use<F> {
        RUN_FOR.scope(Some(self.clone()), part)
    }

    /// The snapshot the part running reads under, when it meets what another
    /// has written.
    pub(super) fn began(&self) -> Option<Visibility> {
        self.parts.as_ref().filter(|_| self.apart).map(|p| p.began.clone())
    }

    /// [`now_without`] of that snapshot.
    pub(super) fn now_without(&self) -> Option<Visibility> {
        self.began().as_ref().map(now_without)
    }

    /// Whether another part changes rows of `table` too.
    pub(super) fn shares(&self, table: &str) -> bool {
        self.parts.as_ref().is_some_and(|p| p.shared.iter().any(|t| t == table))
    }

    /// Whether every foreign key's action waits for the other parts.
    pub(super) fn holds(&self) -> bool {
        self.over_partitions || self.parts.as_ref().is_some_and(|p| p.meet)
    }

    /// Notes that a part wrote the row of `table` that `named` names.
    pub(super) fn wrote_row(&self, table: &str, named: String) {
        if let Some(parts) = &self.parts {
            parts.done.lock().rows.insert((table.to_string(), named));
        }
    }

    /// Whether a part wrote that row.
    pub(super) fn wrote(&self, table: &str, named: &str) -> bool {
        self.parts.as_ref().is_some_and(|p| {
            let done = p.done.lock();
            !done.rows.is_empty() && done.rows.contains(&(table.to_string(), named.to_string()))
        })
    }

    /// Fires the `BEFORE` statement triggers of a write of `table`, for each
    /// of its `events` that is the statement's first there.
    pub(super) async fn begin(
        &self,
        database: &Arc<Database>,
        state: &mut SessionState,
        table: &str,
        events: &[(Event, Vec<String>)],
        fields: &[crate::core::row::schema::SchemaField],
        all: &[(TriggerDef, PlBlock)],
    ) -> io::Result<Result<(), Failure>> {
        for (event, assigned) in events {
            if !self.begins(table, *event) {
                continue;
            }
            for (trigger, block) in
                all.iter().filter(|(t, _)| !t.row_level && t.timing == Timing::Before && t.events.contains(event))
            {
                let ran = Box::pin(fire_for_statement(database, state, trigger, block, *event, assigned, fields, None));
                if let Err(e) = ran.await? {
                    return Ok(Err(e));
                }
            }
        }
        Ok(Ok(()))
    }

    /// Notes that `event` is about to be done to `table`. Whether this is the
    /// first time, and its `BEFORE` statement triggers are to fire.
    fn begins(&self, table: &str, event: Event) -> bool {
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
        // For the row triggers too: this may be the first write to open them.
        let changed = transition_tables::of_write(&mut whole.changed, table, event, all);
        let same = |l: &Later| matches!(l, Later::Table { table: t, event: e, .. } if *e == event && t == table);
        let whole = &mut *whole;
        let last = Later::Table {
            table: table.to_string(),
            event,
            assigned: assigned.to_vec(),
            fields: fields.to_vec(),
            after,
            changed,
        };
        if self.many_writes {
            whole.aside.retain(|l| !same(l));
            whole.aside.push(last);
        } else {
            whole.later.retain(|l| !same(l));
            whole.later.push_back(last);
        }
    }

    /// The rows a write of `event` to `table`, whose triggers are `all`, adds
    /// its own to for them; `None` where none reads them.
    pub(super) fn changed(&self, table: &str, event: Event, all: &[(TriggerDef, PlBlock)]) -> Option<transition_tables::SharedRows> {
        if all.iter().all(|(t, _)| !t.has_tables()) {
            return None;
        }
        transition_tables::of_write(&mut self.whole.lock().changed, table, event, all)
    }

    /// Notes that a `BEFORE` trigger left `rows` rows as they were.
    pub(super) fn leave_out(&self, rows: usize) {
        self.whole.lock().left_out += rows;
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
        database: &Arc<Database>,
        triggers: Vec<std::sync::Arc<(TriggerDef, PlBlock)>>,
        event: Event,
        fields: &std::sync::Arc<Vec<crate::core::row::schema::SchemaField>>,
        new: Option<&Values>,
        old: Option<&Values>,
        changed: Option<&transition_tables::SharedRows>,
    ) -> Result<(), Failure> {
        // (Kept for those of them that name the rows.)
        let changed = changed.filter(|_| triggers.iter().any(|t| t.0.has_tables()));
        if triggers.is_empty() {
            return Ok(());
        }
        let values: Vec<Option<&str>> = new.into_iter().chain(old).flatten().map(|(_, value)| value.as_deref()).collect();
        let message = row_message(values.into_iter());
        let mut whole = self.whole.lock();
        let whole = &mut *whole;
        whole.rows.get_or_insert_with(|| HeldWire::new(database)).push(&message).map_err(failure)?;
        match whole.later.back_mut() {
            Some(Later::Rows(rows)) if rows.takes(&triggers, event, fields, new, old, changed) => rows.count += 1,
            _ => {
                let names = |row: &Values| std::sync::Arc::new(row.iter().map(|(column, _)| column.clone()).collect::<Vec<_>>());
                let (new, old) = (new.map(names), old.map(names));
                let changed = changed.cloned();
                whole.later.push_back(Later::Rows(AfterRows { triggers, event, fields: fields.clone(), new, old, changed, count: 1 }));
            }
        }
        Ok(())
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
        let changed = std::mem::take(&mut self.whole.lock().changed);
        if !changed.is_empty() {
            Box::pin(transition_tables::drop_all(database, state, changed)).await;
        }
        ran
    }

    async fn run_later(&self, database: &Arc<Database>, state: &mut SessionState) -> io::Result<Result<(), Failure>> {
        if let Err(e) = Box::pin(self.check(database, state, false)).await {
            return Ok(Err(e));
        }
        {
            let mut whole = self.whole.lock();
            let whole = &mut *whole;
            whole.later.extend(whole.aside.drain(..));
        }
        loop {
            let (next, acting, row) = {
                let mut whole = self.whole.lock();
                let whole = &mut *whole;
                // A key that only refuses is asked once no action is left
                // that may still take the rows it would find.
                let acting = whole.acting > 0;
                let next = match whole.later.front_mut() {
                    // One row of them.
                    Some(Later::Rows(rows)) if rows.count > 1 => {
                        rows.count -= 1;
                        Some(Later::Rows(rows.clone()))
                    }
                    _ => whole.later.pop_front(),
                };
                if matches!(next, Some(Later::Action(_))) {
                    whole.acting -= 1;
                }
                let row = match &next {
                    Some(Later::Rows(rows)) => match row_of(whole.rows.as_mut(), rows) {
                        Ok(row) => row,
                        Err(e) => return Ok(Err(failure(e))),
                    },
                    _ => (None, None),
                };
                (next, acting, row)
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
                Later::Rows(AfterRows { triggers, event, fields, changed, .. }) => {
                    let (new, old) = row;
                    let mut ran = Ok(());
                    for trigger in &triggers {
                        let (trigger, block) = &**trigger;
                        let tables = match Box::pin(transition_tables::named(database, state, trigger, block, changed.as_ref())).await? {
                            Ok(tables) => tables,
                            Err(e) => {
                                ran = Err(e);
                                break;
                            }
                        };
                        let fire = fire_one(database, state, trigger, block, event, &fields, new.clone(), old.clone(), tables);
                        ran = fresh(Box::pin(fire)).await?.map(|_| ());
                        if ran.is_err() {
                            break;
                        }
                    }
                    ran
                }
                Later::Table { event, assigned, fields, after, changed, .. } => {
                    let mut ran = Ok(());
                    for (trigger, block) in &after {
                        ran = Box::pin(fire_for_statement(database, state, trigger, block, event, &assigned, &fields, changed.as_ref())).await?;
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

/// The next row of `held`, one of `rows`: the new one and the old one.
fn row_of(held: Option<&mut HeldWire>, rows: &AfterRows) -> Result<(Option<Values>, Option<Values>), String> {
    let message = held.map_or(Ok(None), |held| held.next())?.ok_or("a row kept for its triggers is missing")?;
    let mut values = super::super::copy::data_row_fields(message).into_iter().map(|v| v.map(|v| String::from_utf8_lossy(v).into_owned()));
    let mut take = |names: &Option<std::sync::Arc<Vec<String>>>| -> Option<Values> {
        names.as_ref().map(|names| names.iter().cloned().zip(values.by_ref()).collect())
    };
    let new = take(&rows.new);
    let old = take(&rows.old);
    Ok((new, old))
}

/// Fires the statement trigger `trigger`, when its `UPDATE OF` names one of
/// the columns `assigned` and its `WHEN` is true. `changed` are the rows its
/// `REFERENCING` names.
#[allow(clippy::too_many_arguments)]
pub(super) async fn fire_for_statement(
    database: &Arc<Database>,
    state: &mut SessionState,
    trigger: &TriggerDef,
    block: &PlBlock,
    event: Event,
    assigned: &[String],
    fields: &[crate::core::row::schema::SchemaField],
    changed: Option<&transition_tables::SharedRows>,
) -> io::Result<Result<(), Failure>> {
    match Box::pin(applies(database, state, trigger, event, assigned, fields, None, None)).await? {
        Ok(true) => {}
        Ok(false) => return Ok(Ok(())),
        Err(e) => return Ok(Err(e)),
    }
    let tables = match Box::pin(transition_tables::named(database, state, trigger, block, changed)).await? {
        Ok(tables) => tables,
        Err(e) => return Ok(Err(e)),
    };
    Ok(fresh(Box::pin(fire_one(database, state, trigger, block, event, fields, None, None, tables))).await?.map(|_| ()))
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
    let outer =
        StatementTriggers { several: false, parts: None, apart: false, over_partitions: false, many_writes: false, ..fired.clone() };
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
            return fail_statement(state, stream, sqlstate_for(&e), &e).await;
        }
    }
    // What its triggers raise is sent with the reply, and not lost with a
    // statement run in between (`notice::hold`).
    let notices = crate::core::notice::hold();
    let ran = Box::pin(truncate_all(database, state, stmt, &all)).await?;
    drop(notices);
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
            if let Err(e) = Box::pin(fire_for_statement(database, state, trigger, block, Event::Truncate, &[], &fields, None)).await? {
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
pub(in crate::pgwire) fn written_with(stmt: &str) -> Option<(Vec<CteDef>, String)> {
    use crate::core::sql_scan::contains_ignore_ascii_case as contains;
    if !crate::core::rql::cte::has_with_clause(stmt) || ![&b"insert"[..], b"update", b"delete"].iter().any(|w| contains(stmt, w)) {
        return None;
    }
    crate::core::rql::cte::split_with(stmt).ok().flatten()
}

/// Runs a `WITH` some of whose writes fire triggers, or meet in a table, in
/// one transaction.
///
/// The engine runs a definition's write by itself, below the triggers, and
/// one definition after another, each seeing what those before it wrote. So
/// each part is run here, once, a write that fires as any other such write;
/// what a definition returns stands in its place as the constants they are
/// for all that read it.
///
/// As in PostgreSQL every part reads under the snapshot the statement began
/// with: it sees what another wrote by `RETURNING` alone, and a row two parts
/// change is changed by the first ([`Parts`]). The statement after the `WITH`
/// is the first to run, a definition when the first that reads it does, and
/// those no part reads at the end, the last of them first ([`steps`]).
///
/// `checks` are what the policies hold the rows of each part to.
#[allow(clippy::too_many_arguments)]
pub(in crate::pgwire) async fn run_with_clause<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    defs: &[CteDef],
    rest: &str,
    result_formats: &[i16],
    omit_description: bool,
    checks: &[RowChecks],
    source: Option<Visibility>,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    // Before the block is opened: its BEGIN is a statement too, and would take
    // the calls that wait for the rows of these parts as its own.
    let goes = std::mem::take(&mut state.parts_go);
    let later = std::mem::take(&mut state.parts_later);
    let own_block = state.transaction.is_none();
    if own_block {
        if let Err(e) = super::view_statements::open_own_block(database, state).await? {
            return fail_statement(state, stream, sqlstate_for(&e), &e).await;
        }
    }
    // No one text to run it by the next time.
    crate::core::rql::prepared::note_rewritten();
    if let Some(capture) = state.write_capture.as_mut() {
        *capture = learned_write::Capture::Spoiled;
    }
    let mut shapes = shapes_of(defs, rest);
    if let Err(e) = with_partitions(database, state.current_tx(), &mut shapes).await {
        return answer(database, state, stream, own_block, &[], Err(failure(e))).await;
    }
    let Some((mark, began)) = open_mark(database, state, source.as_ref()) else {
        let e = ("XX000".to_string(), "the parts of a WITH were run outside a transaction".to_string());
        return answer(database, state, stream, own_block, &[], Err(e)).await;
    };
    // What its triggers raise is sent with the reply, and not lost with a
    // statement run in between (`notice::hold`).
    let notices = crate::core::notice::hold();
    let mut out = Vec::new();
    // Its privileges were asked as it was written (`fire_in_block`).
    let held = Held::internal(state);
    // (One that is itself a part reads what was there when the whole began.)
    let whole_began = StatementTriggers::of_statement().began();
    let fired = StatementTriggers::of_several(Parts {
        meet: meet(database, &shapes),
        shared: shared_tables(&shapes),
        done: parking_lot::Mutex::new(Done { any_table: whole_began.is_some(), ..Done::default() }),
        goes,
        later,
        began: whole_began.unwrap_or(began),
    });
    let mut ran = Box::pin(with_parts(
        database, &mut *held.state, &mut out, defs, rest, &shapes, result_formats, omit_description, checks, &fired, source.as_ref(),
    ))
    .await;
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
    answer(database, state, stream, own_block, &out, ran?).await
}

/// The name of the savepoint a `WITH` writes under, which no client can give.
const MARK: &str = "\u{1}with";

/// The snapshot a `WITH` begins with, and a savepoint after it: what the
/// statement writes from then on carries an id that snapshot does not see.
/// `source` is the one its partitions were listed for.
pub(in crate::pgwire) fn open_mark(database: &Arc<Database>, state: &mut SessionState, source: Option<&Visibility>) -> Option<(TxId, Visibility)> {
    let transactions = &database.transactions;
    let settings = state.settings_mark();
    let advisory = state.advisory.mark();
    let cursors = state.cursors.mark();
    let block = state.transaction.as_mut()?;
    let parent = block.savepoints.last().map_or(block.id, |sp| sp.id);
    let snapshot = match source {
        Some(Visibility::AsOf { snapshot, .. }) => transactions.snapshot_as(snapshot, parent),
        _ => transactions.snapshot(parent),
    };
    let began = Visibility::for_snapshot(snapshot, transactions.clone());
    let id = transactions.begin_savepoint(parent);
    block.savepoints.push(Savepoint {
        name: MARK.to_string(),
        id,
        settings,
        ddl_steps: database.block_ddl_len(block.id),
        advisory,
        cursors,
    });
    Some((id, began))
}

/// What of a write calls a `VOLATILE` function that reads a table and is put
/// into the statement: it is to see what is written by then. (One that is run
/// reads as of now by itself.) Beside a query of the statement's own or of a
/// `STABLE` function, which is not to see that, neither is told.
#[derive(Clone, Copy, Default)]
pub(in crate::pgwire) struct AsItGoes {
    pub returning: bool,
    /// The rows of an `INSERT`.
    pub values: bool,
    /// What an `UPDATE` sets.
    pub set: bool,
    /// The function may read the table that is written, so the write is made a
    /// row at a time for it.
    pub by_row: bool,
}

/// [`AsItGoes`] of `stmt`, before any function is put into it. `part`: it is
/// one of a `WITH`, beside others that may write.
pub(in crate::pgwire) async fn as_it_goes(database: &Arc<Database>, state: &SessionState, stmt: &str, part: bool) -> AsItGoes {
    let stmt = crate::core::sql_scan::after_leading_comments(stmt).trim_start();
    let mut goes = AsItGoes::default();
    if !["INSERT", "UPDATE", "DELETE"].iter().any(|verb| crate::core::sql_scan::starts_with_keyword(stmt, verb))
        || crate::core::rql::functions::called_routines(database, stmt).is_empty()
    {
        return goes;
    }
    let written = crate::core::rql::lock_set::relation_references(stmt).into_iter().find(|r| r.is_written()).map(|r| r.name);
    // (Through a view the rows are those of a table with another name.)
    let written = written.filter(|name| !database.names_a_view(name));
    let asks = |text: &str| crate::core::sql_scan::contains_ignore_ascii_case(text, b"select");
    let (head, list) = crate::core::rql::lexer_ir::returning_split(stmt).unwrap_or((stmt, ""));
    if !asks(list) {
        let (reads, reaches) = calls_a_reader(database, state, list, written.as_deref()).await;
        (goes.returning, goes.by_row) = (reads, reaches);
    }
    if crate::core::sql_scan::starts_with_keyword(stmt, "UPDATE")
        && let Some(target) = crate::core::rql::policies::write_target(head)
        && target.joined.is_none()
        && !asks(target.set)
    {
        let (reads, reaches) = calls_a_reader(database, state, target.set, written.as_deref()).await;
        goes.set = reads;
        goes.by_row |= reaches;
    }
    if crate::core::sql_scan::starts_with_keyword(stmt, "INSERT")
        && let Some(lists) = later_calls::lists_of_insert(head)
        && let list = lists.join(", ")
        && !asks(&list)
    {
        let (reads, reaches) = calls_a_reader(database, state, &list, written.as_deref()).await;
        goes.values = reads;
        goes.by_row |= reaches;
    }
    // (The only row of a write sees none before it, but for another part's.)
    let several = crate::core::rql::join::find_keyword(head, "VALUES", 0).is_some_and(|at| {
        let tuples = head[at + "VALUES".len()..].trim_start();
        tuples.starts_with('(')
            && (part || crate::core::sql_scan::matching_close(tuples, 0).is_some_and(|close| tuples[close + 1..].trim_start().starts_with(',')))
    });
    if several && crate::core::sql_scan::starts_with_keyword(stmt, "INSERT") && !asks(head) {
        let (reads, reaches) = calls_a_reader(database, state, head, written.as_deref()).await;
        goes.values = reads;
        goes.by_row |= reaches;
    }
    goes
}

/// [`as_it_goes`] of the parts of the `WITH` `stmt` that write, by the names
/// of their definitions ("" for the statement after them).
pub(in crate::pgwire) async fn parts_as_they_go(database: &Arc<Database>, state: &SessionState, stmt: &str) -> Vec<(String, AsItGoes)> {
    let mut all = Vec::new();
    let Some((defs, rest)) = written_with(stmt) else { return all };
    for at in 0..=defs.len() {
        let (name, body) = defs.get(at).map_or(("", rest.as_str()), |d| (d.name.as_str(), d.body.as_str()));
        let goes = as_it_goes(database, state, body, true).await;
        if goes.returning || goes.values || goes.set {
            all.push((name.to_string(), goes));
        }
    }
    all
}

/// The parts of the `WITH` `stmt`, and the tables they write, that are written
/// a row at a time: those `goes` says so of, and an `INSERT` of `VALUES` with a
/// query among them, which the engine reads as constants in a definition.
pub(in crate::pgwire) fn parts_by_row(database: &Arc<Database>, stmt: &str, goes: &[(String, AsItGoes)]) -> Vec<(Option<usize>, String)> {
    use crate::core::rql::join::find_keyword;
    let Some((defs, rest)) = written_with(stmt) else { return Vec::new() };
    let asks = |body: &str| {
        let head = crate::core::rql::lexer_ir::returning_split(body).map_or(body, |(head, _)| head);
        event_of(head) == Some(Event::Insert) && find_keyword(head, "VALUES", 0).is_some_and(|at| later_calls::asks(&head[at..]))
    };
    let shapes = shapes_of(&defs, &rest);
    let mut found = Vec::new();
    for (at, shape) in shapes.into_iter().enumerate() {
        let (name, body) = defs.get(at).map_or(("", rest.as_str()), |d| (d.name.as_str(), d.body.as_str()));
        let body = crate::core::sql_scan::after_leading_comments(body.trim());
        let (Some((table, _)), Some(_)) = (shape.target, shape.verb) else { continue };
        let waits = goes.iter().any(|(of, goes)| of == name && goes.by_row) || (at < defs.len() && asks(body));
        if waits && !database.declared_partitions.contains(&table) {
            found.push(((at < defs.len()).then_some(at), table));
        }
    }
    found
}

/// Whether `text` calls a `VOLATILE` function that reads a table and is put
/// into the statement, and whether that may be the table `written`.
async fn calls_a_reader(database: &Arc<Database>, state: &SessionState, text: &str, written: Option<&str>) -> (bool, bool) {
    use crate::core::rql::functions;
    let mut found = (false, false);
    for name in functions::called_routines(database, text) {
        let loaded = Box::pin(functions::load(database, Some(&name), state.current_tx())).await.unwrap_or_default();
        for routine in loaded.iter().filter(|r| crate::core::sql_scan::contains_ignore_ascii_case(&r.body, b"from")) {
            if routine.volatility != 'v' {
                // It reads as of the statement's start.
                return (false, false);
            }
            if later_calls::is_put_in(routine) {
                found = (true, found.1 || later_calls::may_read(database, routine, written));
            }
        }
    }
    found
}

/// [`open_mark`] for the write `stmt` whose `RETURNING` may read a table: its
/// rows are written one after another, and it would see those before each.
pub(in crate::pgwire) fn open_returning_mark(
    database: &Arc<Database>,
    state: &mut SessionState,
    stmt: &str,
    source: Option<&Visibility>,
) -> Option<(TxId, Visibility)> {
    let (_, list) = crate::core::rql::lexer_ir::returning_split(stmt)?;
    let reads = crate::core::sql_scan::contains_ignore_ascii_case(list, b"select")
        || !crate::core::rql::functions::called_routines(database, list).is_empty();
    if reads { open_mark(database, state, source) } else { None }
}

/// Takes the savepoint `id` off again, its writes `kept` or undone.
pub(in crate::pgwire) fn close_mark(database: &Arc<Database>, state: &mut SessionState, id: TxId, kept: bool) {
    let Some(block) = state.transaction.as_mut() else { return };
    if let Some(at) = block.savepoints.iter().position(|sp| sp.id == id) {
        for sp in block.savepoints.drain(at..) {
            database.transactions.release_savepoint(sp.id);
        }
        if !kept {
            database.transactions.rollback_savepoint(id);
            database.views.temporary.rolled_back_to(block.id, id);
        }
    }
}

/// What a part of a `WITH` does, as its text says it.
struct Shape {
    /// Its first word when that writes.
    verb: Option<Event>,
    /// The table it writes, and whether it changes rows that are there.
    target: Option<(String, bool)>,
    reads: Vec<String>,
    /// It locks rows it reads (`FOR UPDATE`).
    locks: bool,
    /// The definitions it reads, by their places, in the order it names them.
    sources: Vec<usize>,
    /// The partitions of the table it writes, when that has some.
    partitions: Vec<String>,
}

/// A partitioned table among `shapes` stands for its partitions as well: a
/// part may name one of those by itself.
async fn with_partitions(database: &Arc<Database>, tx: Option<TxId>, shapes: &mut [Shape]) -> Result<(), String> {
    use crate::core::rql::declared_partitions as dp;
    if !database.has_table(dp::PART_TABLE) {
        return Ok(());
    }
    for shape in shapes {
        if let Some((table, _)) = &shape.target
            && database.declared_partitions.contains(table)
        {
            shape.partitions = dp::partition_names(database, table, tx).await?;
        }
        for at in 0..shape.reads.len() {
            if database.declared_partitions.contains(&shape.reads[at]) {
                let partitions = dp::partition_names(database, &shape.reads[at], tx).await?;
                shape.reads.extend(partitions);
            }
        }
    }
    Ok(())
}

/// The definitions of the `WITH` `stmt`, and the statement after them, when
/// they write a partitioned table and a definition writes: what is written
/// for each partition alone would write the definition's rows as often. They
/// are run by [`run_with_clause`].
pub(in crate::pgwire) fn parts_write_a_parent(database: &Arc<Database>, stmt: &str) -> Option<(Vec<CteDef>, String)> {
    if !crate::core::rql::cte::has_with_clause(stmt) || !writes_inside(stmt) {
        return None;
    }
    let (defs, rest) = written_with(crate::core::sql_scan::after_leading_comments(stmt).trim_start())?;
    let shapes = shapes_of(&defs, &rest);
    let a_parent = |shape: &Shape| shape.target.as_ref().is_some_and(|(table, _)| database.declared_partitions.contains(table));
    (shapes[..defs.len()].iter().any(|shape| shape.target.is_some()) && shapes.iter().any(a_parent)).then_some((defs, rest))
}

/// The definitions and, last, the statement after them.
fn shapes_of(defs: &[CteDef], rest: &str) -> Vec<Shape> {
    const SOURCE: &str = "__rdb_part_read";
    let recursive = defs.iter().any(|d| d.recursive);
    let texts = defs.iter().map(|d| d.body.as_str()).chain(std::iter::once(rest));
    texts
        .enumerate()
        .map(|(at, text)| {
            let text = crate::core::sql_scan::after_leading_comments(text.trim());
            let seen = |i: usize| i != at && (i < at || recursive);
            let refs = crate::core::rql::lock_set::relation_references(text);
            let plain = |name: &str| crate::core::sql_scan::last_name_segment(name).trim_matches('"').to_string();
            let verb = event_of(text).filter(|e| *e != Event::Truncate);
            let target = refs.iter().find(|r| r.is_written()).map(|r| {
                let changes = verb != Some(Event::Insert) || conflict_set(text).is_some();
                (plain(&r.name), changes)
            });
            let reads: Vec<String> = refs
                .iter()
                .filter(|r| !r.is_written())
                // (A definition's name is no table's, unless it has a schema.)
                .filter(|r| r.name.contains('.') || !defs.iter().enumerate().any(|(i, d)| (seen(i) || i == at) && plain(&r.name) == d.name))
                .map(|r| plain(&r.name))
                .collect();
            let mut sources: Vec<(usize, usize)> = defs
                .iter()
                .enumerate()
                .filter(|(i, _)| seen(*i))
                .filter_map(|(i, d)| {
                    Some((crate::core::rql::cte::replace_relation_references(text, &d.name, SOURCE).find(SOURCE)?, i))
                })
                .collect();
            sources.sort_unstable();
            Shape {
                verb,
                target,
                reads,
                locks: refs.iter().any(|r| r.locking),
                sources: sources.into_iter().map(|(_, i)| i).collect(),
                partitions: Vec::new(),
            }
        })
        .collect()
}

/// `table` and every table a foreign key's action may reach from it.
fn reached(database: &Arc<Database>, table: &str) -> Vec<String> {
    let mut all = vec![table.to_string()];
    let mut at = 0;
    while let Some(parent) = all.get(at).cloned() {
        at += 1;
        for (child, fk) in crate::core::rql::declared_partitions::referencing(database, &parent) {
            if !fk.is_deleted && !(fk.on_delete.blocks() && fk.on_update.blocks()) && !all.contains(&child) {
                all.push(child);
            }
        }
    }
    all
}

/// Whether two of the parts meet in a table: one that writes it, and one that
/// reads or writes it after. Run by the engine one after another, the second
/// saw what the first did. (One that reads a table before another writes it
/// saw nothing of that.)
fn meet(database: &Arc<Database>, shapes: &[Shape]) -> bool {
    let references = |child: &str, parent: &str| {
        crate::core::rql::declared_partitions::referencing(database, parent).iter().any(|(c, fk)| !fk.is_deleted && c == child)
    };
    shapes.iter().enumerate().any(|(at, first)| {
        let Some((written, changes)) = &first.target else { return false };
        let mut reach = if *changes { reached(database, written) } else { vec![written.clone()] };
        for partition in &first.partitions {
            reach.extend(if *changes { reached(database, partition) } else { vec![partition.clone()] });
        }
        shapes[at + 1..].iter().any(|then| {
            then.reads.iter().any(|t| reach.contains(t))
                || then.target.as_ref().is_some_and(|(t, _)| {
                    // A child's row before its parent's, or a parent's key
                    // that goes before the child's row does.
                    reach.contains(t) || then.partitions.iter().any(|t| reach.contains(t)) || references(written, t) || (*changes && references(t, written))
                })
        })
    })
}

/// The tables that several parts change rows of.
fn shared_tables(shapes: &[Shape]) -> Vec<String> {
    let changed = |shape: &Shape| shape.target.as_ref().filter(|(_, changes)| *changes).map(|(t, _)| t.clone());
    let mut all: Vec<String> = Vec::new();
    for (at, shape) in shapes.iter().enumerate() {
        if let Some(table) = changed(shape)
            && !all.contains(&table)
            && shapes[at + 1..].iter().any(|then| changed(then).as_ref() == Some(&table))
        {
            all.push(table);
        }
    }
    all
}

/// Whether `stmt` has a statement that writes in brackets: a `WITH` whose
/// parts all read is not taken apart to find that out.
pub(in crate::pgwire) fn writes_inside(stmt: &str) -> bool {
    let bytes = stmt.as_bytes();
    let mut from = 0;
    while let Some(open) = bytes[from..].iter().position(|b| *b == b'(').map(|n| from + n) {
        from = open + 1;
        let Some(at) = bytes[from..].iter().position(|b| !b.is_ascii_whitespace()).map(|n| from + n) else { return false };
        match bytes[at].to_ascii_lowercase() {
            // A comment before the first word: rare, and settled later.
            b'-' if bytes.get(at + 1) == Some(&b'-') => return true,
            b'/' if bytes.get(at + 1) == Some(&b'*') => return true,
            b'i' | b'u' | b'd' | b'm' | b'w'
                if ["INSERT", "UPDATE", "DELETE", "MERGE", "WITH"]
                    .iter()
                    .any(|w| crate::core::sql_scan::starts_with_keyword(&stmt[at..], w)) =>
            {
                return true;
            }
            _ => from = at,
        }
    }
    false
}

/// Whether the parts of a `WITH` meet in a table one of them writes, and are
/// to be run by [`run_with_clause`] for that alone.
pub(super) fn parts_meet(database: &Arc<Database>, defs: &[CteDef], rest: &str) -> bool {
    meet(database, &shapes_of(defs, rest))
}

/// One thing to do of a `WITH`, on the part at its place.
enum Step {
    /// Its `BEFORE` statement triggers, which come before anything it reads
    /// is run.
    Begin(usize),
    Run(usize),
}

/// The order PostgreSQL runs the parts in: the statement after the `WITH`
/// (the last of `shapes`), each definition it reads as it is read; then those
/// that write and were read by none, the last first; then the rest, which
/// PostgreSQL does not run and whose errors a client is still told.
fn steps(shapes: &[Shape]) -> Vec<Step> {
    let mut begun = vec![false; shapes.len()];
    let mut all = Vec::with_capacity(shapes.len() * 2);
    let main = shapes.len().saturating_sub(1);
    let writing = (0..main).rev().filter(|i| shapes[*i].target.is_some());
    let reading = (0..main).filter(|i| shapes[*i].target.is_none());
    for root in std::iter::once(main).chain(writing).chain(reading) {
        if begun.get(root).is_none_or(|begun| *begun) {
            continue;
        }
        begun[root] = true;
        all.push(Step::Begin(root));
        // Each part being run, and how many of its sources are done.
        let mut open = vec![(root, 0usize)];
        while let Some((part, next)) = open.last_mut() {
            match shapes[*part].sources.get(*next).copied() {
                Some(source) => {
                    *next += 1;
                    if !begun[source] {
                        begun[source] = true;
                        all.push(Step::Begin(source));
                        open.push((source, 0));
                    }
                }
                None => {
                    all.push(Step::Run(*part));
                    open.pop();
                }
            }
        }
    }
    all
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
fn with_parts<'a>(
    database: &'a Arc<Database>,
    state: &'a mut SessionState,
    out: &'a mut Vec<u8>,
    defs: &'a [CteDef],
    rest: &'a str,
    shapes: &'a [Shape],
    result_formats: &'a [i16],
    omit_description: bool,
    checks: &'a [RowChecks],
    fired: &'a StatementTriggers,
    source: Option<&'a Visibility>,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = io::Result<Result<Option<String>, Failure>>> + Send + 'a>> {
    // The type is hidden: a statement within a statement is past the compiler's recursion limit.
    Box::pin(async move {
    use crate::core::rql::lexer_ir::returning_split;
    use crate::core::rql::statement_snapshot::{under, with_source};
    let Some(parts) = fired.parts.clone() else {
        return Ok(Err(("XX000".into(), "the parts of a WITH were run as one statement".into())));
    };
    // Each check has to find the write it is of.
    let of_a_write = |check: &RowChecks| {
        let shape = shapes.get(check.part.unwrap_or(defs.len()));
        shape.and_then(|shape| shape.target.as_ref()).is_some_and(|(table, _)| *table == check.table)
    };
    if !checks.iter().all(of_a_write) {
        return Ok(Err(("0A000".into(), "the writes of this WITH cannot be told apart; write them as statements of their own".into())));
    }
    // Each definition that has run, by name, as it is written from then on.
    let mut known: Vec<(String, String)> = Vec::new();
    let mut firing: Vec<Option<(Event, String, Triggers)>> = shapes.iter().map(|_| None).collect();
    let mut tag = None;
    // From its first word, which says what it is.
    let text_of = |part: usize| crate::core::sql_scan::after_leading_comments(defs.get(part).map_or(rest, |d| d.body.as_str()).trim());
    for step in steps(shapes) {
        // The partitions fire their own triggers, as they are written.
        let a_parent =
            |part: usize| shapes[part].target.as_ref().is_some_and(|(table, _)| database.declared_partitions.contains(table));
        let part = match step {
            Step::Begin(part) if a_parent(part) => continue,
            Step::Begin(part) => {
                let (event, table, all) = match firing_alone(database, state, text_of(part)).await {
                    Some(Firing::Table { event, table, triggers: Ok(all) }) => (event, table, all),
                    Some(Firing::Table { triggers: Err(e), .. }) => return Ok(Err(e)),
                    _ => continue,
                };
                let events: Vec<(Event, Vec<String>)> = trigger_upsert::events_of(event, text_of(part))
                    .into_iter()
                    .map(|event| (event, assigned_columns(event, text_of(part))))
                    .collect();
                let fields = database.schema_view(&table).map(|view| visible_fields(view.schema())).unwrap_or_default();
                if let Err(e) = Box::pin(fired.begin(database, state, &table, &events, &fields, &all)).await? {
                    return Ok(Err(e));
                }
                if all.iter().any(|(t, _)| !t.row_level && t.timing == Timing::Before) {
                    parts.done.lock().any_table = true;
                }
                firing[part] = Some((event, table, all));
                continue;
            }
            Step::Run(part) => part,
        };
        let (shape, def, body) = (&shapes[part], defs.get(part), text_of(part));
        let meets = {
            let done = parts.done.lock();
            done.any_table
                || shape.reads.iter().any(|t| done.tables.contains(t))
                // (A new row meets another only by its key, as it is now.)
                || shape.target.as_ref().is_some_and(|(t, changes)| *changes && (done.tables.contains(t) || shape.partitions.iter().any(|t| done.tables.contains(t))))
        };
        let writes = shape.target.is_some();
        let returns = !writes || returning_split(body).is_some();
        let check = checks.iter().find(|check| check.part.unwrap_or(defs.len()) == part);
        // A write that meets another part's in its table is made a row at a
        // time, with no triggers too, as is one whose rows policies check.
        if a_parent(part) && (meets || check.is_some() || shape.target.as_ref().is_some_and(|(t, changes)| *changes && fired.shares(t))) {
            let message = "a WITH in which one part writes a partitioned table, and reads or changes what another part writes, is not supported";
            return Ok(Err(("0A000".into(), message.into())));
        }
        let by_row = match (firing[part].take(), &shape.target, shape.verb) {
            (Some(firing), _, _) => Some(firing),
            (None, Some((table, changes)), Some(event)) if meets || check.is_some() || (*changes && fired.shares(table)) => {
                Some((event, table.clone(), Vec::new()))
            }
            (None, _, _) if check.is_some() => {
                let message = "a part of a WITH was not read as the write its row-level security policies hold";
                return Ok(Err(("XX000".into(), message.into())));
            }
            (None, Some(_), None) if meets => {
                let message = "a WITH whose MERGE, or write with a WITH of its own, reads or writes a table that another part writes is not supported";
                return Ok(Err(("0A000".into(), message.into())));
            }
            _ => None,
        };
        if meets && shape.locks {
            let message = "FOR UPDATE and FOR SHARE are not supported in a part of a WITH that reads a table another part writes";
            return Ok(Err(("0A000".into(), message.into())));
        }
        let fires_before = by_row.as_ref().is_some_and(|(_, _, all)| all.iter().any(|(t, _)| t.row_level && t.timing == Timing::Before));
        // A part that only reads does it under the snapshot of the others: a
        // commit between two of them would be seen by one alone.
        let source = if meets || !(writes || shape.locks) { Some(parts.began.clone()) } else { of_transaction(state, source) };
        // The statement itself answers the client; a definition is read here.
        let formats = if def.is_none() { result_formats } else { &[] };
        let undescribed = def.is_none() && omit_description;
        let mut reply = Vec::<u8>::new();
        let name = def.map_or("", |def| def.name.as_str());
        let goes = parts.goes.iter().find(|(of, _)| of == name).map_or_else(AsItGoes::default, |(_, goes)| *goes);
        let later = parts.later.iter().find(|(of, _)| of == name).map(|(_, later)| later.clone());
        if later.is_some() && by_row.is_none() {
            return Ok(Err(("XX000".into(), "a part of a WITH whose calls wait for its rows was not made a row at a time".into())));
        }
        if let Some((event, table, all)) = by_row {
            let with = clause(&known, body);
            let mine = StatementTriggers { apart: meets, ..fired.clone() }.returning_under(fired.returns.clone(), goes).with_later(later);
            let ran = fresh(Box::pin(fire_in_block(
                database, state, &mut reply, body, event, &table, &all, formats, undescribed, check, &with, &mine, source,
            )));
            match ran.await? {
                Ok(said) if def.is_none() => tag = Some(said),
                Ok(_) => {}
                Err(e) => return Ok(Err(e)),
            }
        } else {
            let text = match def {
                // (One that writes and returns stores what it reads. A write
                // of a partitioned table is no part of a WITH here: that one
                // would be taken apart again, without end.)
                Some(def) if returns && !a_parent(part) => alone(&known, def),
                _ => with_before(&clause(&known, body), body),
            };
            // (Its functions are put in by now, which the statements of the
            // partitions cannot tell.)
            state.goes_next = (a_parent(part) && (goes.returning || goes.values || goes.set)).then_some(goes);
            let run = Box::pin(run_whole(database, state, &text, formats, undescribed));
            let ran = match &shape.target {
                Some((table, _)) => {
                    let run = Box::pin(fresh(with_source(source, run)));
                    let (ran, held) = Box::pin(fired.writing(table, triggers::holding(parts.meet, run))).await;
                    fired.act(held);
                    ran?
                }
                None => Box::pin(fresh(under(source, run))).await?,
            };
            state.goes_next = None;
            match ran {
                Ok(all) => reply = all,
                Err(e) => return Ok(Err(e)),
            }
        }
        if let Some((table, changes)) = &shape.target {
            let mut reach = if *changes && !parts.meet { reached(database, table) } else { vec![table.clone()] };
            for partition in &shape.partitions {
                reach.extend(if *changes && !parts.meet { reached(database, partition) } else { vec![partition.clone()] });
            }
            let mut done = parts.done.lock();
            done.tables.extend(reach);
            done.any_table |= fires_before;
        }
        let Some(def) = def else {
            out.extend_from_slice(&reply);
            continue;
        };
        // One that returns nothing has nothing to be read by its name.
        if writes && !returns {
            continue;
        }
        match constant(def, &decode(&reply)) {
            Ok(text) => known.push((def.name.clone(), text)),
            Err(e) => return Ok(Err(e)),
        }
    }
    Ok(Ok(tag))
    })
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
pub(in crate::pgwire) fn clause(known: &[(String, String)], text: &str) -> String {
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
pub(in crate::pgwire) fn with_before(with: &str, text: &str) -> String {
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
pub(in crate::pgwire) fn definition(def: &CteDef) -> String {
    format!("{} AS ({})", def.head(), def.body)
}

/// `def` run for its rows, by its own name, which its body may read.
pub(in crate::pgwire) fn alone(known: &[(String, String)], def: &CteDef) -> String {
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
pub(in crate::pgwire) fn constant(def: &CteDef, rows: &Rows) -> Result<String, Failure> {
    // A name with a capital keeps its quotes: this text is folded once more.
    use crate::core::rql::cte::written_name;
    let mut names: Vec<String> = rows.names.iter().map(|name| super::kept_name(name, &def.body)).collect();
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
            // A row by its text: no cast makes one, whether it is any row or a
            // table's.
            if matches!(oid, 2249 | 2287) || crate::core::rql::catalog_model::is_row_type(i64::from(*oid)) {
                return "text".to_string();
            }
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

    #[test]
    fn the_statement_runs_before_the_parts_it_does_not_read() {
        let order = |sql: &str| {
            let (defs, rest) = written_with(sql).unwrap();
            steps(&shapes_of(&defs, &rest))
                .into_iter()
                .map(|step| match step {
                    Step::Begin(part) => format!("+{part}"),
                    Step::Run(part) => part.to_string(),
                })
                .collect::<Vec<_>>()
                .join(" ")
        };
        assert_eq!(order("WITH a AS (INSERT INTO t VALUES (1)), b AS (INSERT INTO t VALUES (2)) SELECT 1"), "+2 2 +1 1 +0 0");
        assert_eq!(order("WITH a AS (DELETE FROM t RETURNING id), b AS (INSERT INTO u SELECT id FROM a RETURNING id) SELECT * FROM b"), "+2 +1 +0 0 1 2");
        assert_eq!(order("WITH a AS (DELETE FROM t RETURNING id), b AS (DELETE FROM u RETURNING id) SELECT * FROM b, a"), "+2 +1 1 +0 0 2");
        assert_eq!(order("WITH a AS (SELECT 1), t AS (DELETE FROM t RETURNING id) SELECT * FROM t"), "+2 +1 1 2 +0 0");
    }

    #[test]
    fn a_part_reads_tables_and_not_the_parts_named_as_one() {
        let (defs, rest) = written_with("WITH t AS (DELETE FROM t RETURNING id) SELECT * FROM t, v").unwrap();
        let shapes = shapes_of(&defs, &rest);
        assert_eq!(shapes[0].target, Some(("t".to_string(), true)));
        assert_eq!(shapes[1].reads, ["v"]);
        assert_eq!(shapes[1].sources, [0]);
        let shapes = shapes_of(&[], "INSERT INTO t SELECT id FROM u ON CONFLICT (id) DO NOTHING");
        assert_eq!((&shapes[0].target, shapes[0].reads.as_slice()), (&Some(("t".to_string(), false)), &["u".to_string()][..]));
    }

    #[test]
    fn a_write_in_brackets_is_found() {
        for sql in ["WITH a AS (delete FROM t) SELECT 1", "WITH a AS ( \n INSERT INTO t VALUES (1)) SELECT 1", "WITH a AS (/* x */ UPDATE t SET n = 1) SELECT 1"] {
            assert!(writes_inside(sql), "{sql}");
        }
        for sql in ["WITH a AS (SELECT 1) INSERT INTO t (id, updated) VALUES (1, 2)", "WITH a AS (SELECT 1) SELECT (", "SELECT (insert_at) FROM t"] {
            assert!(!writes_inside(sql), "{sql}");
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
        // (No model of the catalogue is held here: a table's row all the same.)
        let whole = vec![vec![Some("(1,x)"), Some("(1,x)")]];
        assert_eq!(
            constant(&def("m", None), &rows(&[("r", 2249), ("t", 900_000_002)], whole)).unwrap(),
            "m AS (SELECT * FROM (VALUES (CAST('(1,x)' AS text), CAST('(1,x)' AS text))) AS rdb_rows(r, t))"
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
