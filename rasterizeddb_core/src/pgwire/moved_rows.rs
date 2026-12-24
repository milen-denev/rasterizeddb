//! The rows an `UPDATE` of a partition key takes to another partition. As in
//! PostgreSQL such a row is deleted where it was and inserted where it goes:
//! the one partition's `BEFORE DELETE` triggers and the other's `BEFORE INSERT`
//! ones have their say before it is written, so that what it is held to and
//! what `RETURNING` gives is the row they leave, and their `AFTER` triggers
//! fire for it in the place of the `AFTER UPDATE` ones.
//!
//! The row is written where it was first. The statements that take it on fire
//! nothing more (`declared_partition_statements::run_each_of`).

use super::super::declared_partition_statements::Routes;
use super::*;
use crate::core::row::schema::SchemaField;
use crate::core::rql::declared_partitions as dp;

/// What became of a row on its way.
pub(super) enum Goes {
    /// It belongs where it is.
    Stays,
    /// To this partition of the parent, as the triggers left it.
    To(usize),
    /// Nowhere: a `BEFORE DELETE` trigger kept it as it was.
    Kept,
    /// Out of the table: a `BEFORE INSERT` trigger did not take it.
    Out,
}

/// A partition and its row triggers for one event.
struct Partition {
    name: String,
    fields: Vec<SchemaField>,
    all: Triggers,
}

impl Partition {
    async fn load(database: &Arc<Database>, state: &SessionState, name: &str, event: Event) -> Result<Partition, Failure> {
        let suppressed = state.triggers_suppressed.iter().any(|t| t == name);
        let mut all = match !suppressed && triggers::may_have_triggers(database, name).await {
            true => triggers_for(database, state.current_tx(), name, &[event]).await?,
            false => Vec::new(),
        };
        all.retain(|(t, _)| t.row_level);
        let fields = database.schema_view(name).map(|view| visible_fields(view.schema())).unwrap_or_default();
        Ok(Partition { name: name.to_string(), fields, all })
    }

    fn before(&self) -> Vec<&(TriggerDef, PlBlock)> {
        self.all.iter().filter(|(t, _)| t.timing == Timing::Before).collect()
    }

    /// `row` in the order of this partition's columns.
    fn own(&self, row: &Values) -> Values {
        self.fields
            .iter()
            .map(|f| (f.name.clone(), row.iter().find(|(c, _)| c.eq_ignore_ascii_case(&f.name)).and_then(|(_, v)| v.clone())))
            .collect()
    }
}

/// Where the rows of one partition go when an `UPDATE` of the parent changes
/// their key.
pub(super) struct Moves {
    routes: Routes,
    /// The place of the partition the rows are in.
    own: usize,
    from: Partition,
    /// Those that rows went to.
    into: Vec<(usize, Partition)>,
}

/// Whether the `UPDATE` of `table` that is running, a part of its parent's,
/// may move a row that a trigger of a partition is to be asked of or told.
pub(super) async fn may_fire(database: &Arc<Database>, state: &SessionState, table: &str) -> bool {
    if !dp::may_move_from(table) || !database.has_table(triggers::TRIGGER_TABLE) {
        return false;
    }
    let Some(parent) = dp::noted_parent(database, table) else { return false };
    // (Unread names are met again, and told, by `Moves::of`.)
    let names = crate::core::rql::statement_snapshot::apart(dp::partition_names(database, &parent, state.current_tx())).await;
    let Ok(names) = names else { return true };
    for name in names {
        if triggers::may_have_triggers(database, &name).await {
            return true;
        }
    }
    false
}

impl Moves {
    /// For the `UPDATE` of `table`; `None` where no trigger may fire for a row
    /// it moves.
    pub(super) async fn of(database: &Arc<Database>, state: &SessionState, table: &str) -> Result<Option<Moves>, Failure> {
        if !may_fire(database, state, table).await {
            return Ok(None);
        }
        let parent = crate::core::rql::statement_snapshot::apart(dp::parent_of(database, table, state.current_tx())).await;
        let Some(parent) = parent.map_err(failure)? else { return Ok(None) };
        let Some(routes) = Routes::load(database, state, &parent).await else { return Ok(None) };
        let Some(own) = routes.place(table) else { return Ok(None) };
        let from = Partition::load(database, state, table, Event::Delete).await?;
        Ok(Some(Moves { routes, own, from, into: Vec::new() }))
    }

    /// The place of the partition `row` belongs to.
    async fn place_of(&self, database: &Arc<Database>, state: &mut SessionState, row: &Values) -> io::Result<Result<Option<usize>, Failure>> {
        let mut key = Vec::new();
        for (at, column) in self.routes.key_columns().iter().enumerate() {
            let value = row.iter().find(|(c, _)| c.eq_ignore_ascii_case(column)).and_then(|(_, v)| v.clone());
            let Some(text) = value else {
                key.push(None);
                continue;
            };
            let mut read = self.routes.scalar(at, &text);
            if read.is_none() {
                // A trigger may have written it otherwise than the engine does.
                let cast = field(&self.from.fields, column).and_then(cast_of);
                let asked = Box::pin(value_of(database, state, &format!("CAST({} AS text)", literal(&Some(text), cast)))).await?;
                read = match asked {
                    Ok(text) => text.and_then(|text| self.routes.scalar(at, &text)),
                    Err(e) => return Ok(Err(e)),
                };
            }
            match read {
                Some(value) => key.push(Some(value)),
                None => {
                    let name = &self.from.name;
                    return Ok(Err(failure(format!("the partition key column \"{column}\" of a row for \"{name}\" could not be read"))));
                }
            }
        }
        Ok(Ok(self.routes.of(&key, Some(self.own))))
    }

    /// The place among [`Moves::into`] of the partition `to`.
    async fn known(&mut self, database: &Arc<Database>, state: &SessionState, to: usize) -> Result<usize, Failure> {
        if let Some(at) = self.into.iter().position(|(place, _)| *place == to) {
            return Ok(at);
        }
        let partition = Partition::load(database, state, self.routes.name(to), Event::Insert).await?;
        self.into.push((to, partition));
        Ok(self.into.len() - 1)
    }

    /// Asks the `BEFORE` triggers of the row `old` that is to be `new`, which
    /// is then what they made of it: each `times`, once for every row that
    /// holds these values.
    pub(super) async fn ask(
        &mut self,
        database: &Arc<Database>,
        state: &mut SessionState,
        old: &Values,
        new: &mut Values,
        assigned: &[String],
        times: usize,
    ) -> io::Result<Result<Goes, Failure>> {
        let to = match Box::pin(self.place_of(database, state, new)).await? {
            Ok(Some(to)) if to == self.own => return Ok(Ok(Goes::Stays)),
            Ok(to) => to,
            Err(e) => return Ok(Err(e)),
        };
        // One is made for the row as it is taken on.
        if to.is_none() && self.routes.grows() {
            return Ok(Ok(Goes::Stays));
        }
        let before = self.from.before();
        for _ in 0..times {
            match Box::pin(fire_before(database, state, &before, Event::Delete, &[], &self.from.fields, None, Some(old))).await? {
                Ok(Some(_)) => {}
                Ok(None) => return Ok(Ok(Goes::Kept)),
                Err(e) => return Ok(Err(e)),
            }
        }
        let Some(to) = to else {
            let key = self.routes.key_columns().iter();
            let key: Vec<Option<String>> =
                key.map(|k| new.iter().find(|(c, _)| c.eq_ignore_ascii_case(k)).and_then(|(_, v)| v.clone())).collect();
            return Ok(Err(self.routes.no_partition(&key)));
        };
        let at = match Box::pin(self.known(database, state, to)).await {
            Ok(at) => at,
            Err(e) => return Ok(Err(e)),
        };
        let into = &self.into[at].1;
        let before = into.before();
        if before.is_empty() {
            return Ok(Ok(Goes::To(to)));
        }
        let given = into.own(new);
        let mut made = None;
        for _ in 0..times {
            match Box::pin(fire_before(database, state, &before, Event::Insert, &[], &into.fields, Some(given.clone()), None)).await? {
                Ok(Some(Some(row))) => made = Some(row),
                Ok(_) => return Ok(Ok(Goes::Out)),
                Err(e) => return Ok(Err(e)),
            }
        }
        if let Some(made) = made {
            for (column, value) in new.iter_mut() {
                if let Some((_, given)) = made.iter().find(|(c, _)| c.eq_ignore_ascii_case(column)) {
                    value.clone_from(given);
                }
            }
        }
        match Box::pin(self.place_of(database, state, new)).await? {
            Ok(Some(place)) if place == to => Ok(Ok(Goes::To(to))),
            Ok(_) => {
                let name = self.routes.name(to);
                let message = dp::outside_its_partition(name);
                state.failing_row = Some(Box::new(crate::core::rql::failing_row::FailingRow {
                    message: message.clone(),
                    table: name.to_string(),
                    columns: new.clone(),
                    written: assigned.to_vec(),
                }));
                Ok(Err(("23514".into(), message)))
            }
            Err(e) => Ok(Err(e)),
        }
    }

    /// Puts off the `AFTER` triggers of a row that has gone `to` a partition,
    /// or out of the table.
    pub(super) async fn tell(
        &self,
        database: &Arc<Database>,
        state: &mut SessionState,
        fired: &trigger_whole::StatementTriggers,
        to: Option<usize>,
        old: &Values,
        new: Option<&Values>,
    ) -> io::Result<Result<(), Failure>> {
        let into = to.and_then(|to| self.into.iter().find(|(place, _)| *place == to)).map(|(_, partition)| partition);
        let gone = (&self.from, Event::Delete, None, Some(self.from.own(old)));
        let come = into.zip(new).map(|(into, new)| (into, Event::Insert, Some(into.own(new)), None));
        for (partition, event, new, old) in std::iter::once(gone).chain(come) {
            let (after, fields) = fired.for_rows(&partition.all, &partition.fields);
            let mut firing = Vec::new();
            for trigger in after {
                match Box::pin(applies(database, state, &trigger.0, event, &[], &partition.fields, new.as_ref(), old.as_ref())).await? {
                    Ok(true) => firing.push(trigger),
                    Ok(false) => {}
                    Err(e) => return Ok(Err(e)),
                }
            }
            if let Err(e) = fired.row(database, firing, event, &fields, new.as_ref(), old.as_ref(), None) {
                return Ok(Err(e));
            }
        }
        Ok(Ok(()))
    }

    /// The error of a row that goes `to` a partition, which was met where the
    /// row still is: told of where it goes, as PostgreSQL tells it.
    pub(super) fn told(&self, database: &Database, state: &mut SessionState, to: usize, error: Failure) -> Failure {
        let (code, message) = error;
        if code != "23502" && code != "23514" {
            return (code, message);
        }
        let (from, to) = (self.from.name.as_str(), self.routes.name(to));
        let checks: Vec<String> = database
            .schema_view(to)
            .map(|view| view.schema().checks.iter().filter(|c| !c.is_deleted).map(|c| c.name.clone()).collect())
            .unwrap_or_default();
        let there = |message: &str| {
            let mut message = message.replacen(&format!("relation \"{from}\""), &format!("relation \"{to}\""), 1);
            // A check of the parent's has the partition's name before its own.
            if let Some(name) = checks.iter().find(|name| {
                name.strip_prefix(to).is_some_and(|own| own.starts_with('_') && message.contains(&format!("constraint \"{from}{own}\"")))
            }) {
                message = message.replacen(&format!("constraint \"{from}{}\"", &name[to.len()..]), &format!("constraint \"{name}\""), 1);
            }
            message
        };
        if let Some(row) = state.failing_row.as_mut().filter(|row| row.table.eq_ignore_ascii_case(from)) {
            row.message = there(&row.message);
            row.table = to.to_string();
        }
        (code, there(&message))
    }
}
