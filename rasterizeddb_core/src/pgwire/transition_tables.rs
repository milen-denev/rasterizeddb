//! The rows an `AFTER` trigger reads by the names its `REFERENCING` clause
//! gives them (`REFERENCING OLD TABLE AS o NEW TABLE AS n`): all that the
//! client's statement changed in its table by the trigger's event.
//!
//! They are kept as they are stored, past the first of them in a file
//! ([`HeldWire`]), and only where a trigger has such a name. When the first of
//! those triggers fires a relation is made of them, one of the statement's own
//! as a `WITH` query's is, in memory and charged to the statement. The names
//! are the function's body's alone: a function it calls, or a trigger it fires,
//! does not see them, as in PostgreSQL.

use super::*;
use crate::core::rql::cte;
use crate::pgwire::temp_tables::{OnCommit, TempTable};

/// What one event of a statement changed in one table.
pub(super) struct Changed {
    pub(super) table: String,
    pub(super) event: Event,
    old: Option<Side>,
    new: Option<Side>,
    /// A trigger has read them. What is written after that (a foreign key's
    /// action that comes later) goes to rows of its own, for triggers that
    /// fire again.
    read: bool,
}

/// The rows as they were, or as they are.
#[derive(Default)]
struct Side {
    columns: Vec<String>,
    rows: Option<HeldWire>,
    /// The relation made of them.
    relation: Option<String>,
}

pub(super) type SharedRows = std::sync::Arc<parking_lot::Mutex<Changed>>;

impl Changed {
    /// Whether more rows of `event` in `table` belong here.
    pub(super) fn takes(&self, table: &str, event: Event) -> bool {
        !self.read && self.event == event && self.table == table
    }

    /// Adds a row.
    pub(super) fn add(&mut self, database: &Arc<Database>, old: Option<&Values>, new: Option<&Values>) -> Result<(), Failure> {
        for (side, row) in [(&mut self.old, old), (&mut self.new, new)] {
            let (Some(side), Some(row)) = (side, row) else { continue };
            if side.columns.is_empty() {
                side.columns = row.iter().map(|(column, _)| column.clone()).collect();
            }
            let same = side.columns.len() == row.len() && side.columns.iter().zip(row).all(|(a, (b, _))| a == b);
            let values: Vec<Option<&str>> = match same {
                true => row.iter().map(|(_, value)| value.as_deref()).collect(),
                false => side
                    .columns
                    .iter()
                    .map(|c| row.iter().find(|(column, _)| column == c).and_then(|(_, value)| value.as_deref()))
                    .collect(),
            };
            side.rows.get_or_insert_with(|| HeldWire::new(database)).push(&row_message(values.into_iter())).map_err(failure)?;
        }
        Ok(())
    }
}

/// The rows a write of `event` to `table`, whose triggers are `all`, is to be
/// added to; `None` where no trigger reads them. `kept` are the statement's.
pub(super) fn of_write(kept: &mut Vec<SharedRows>, table: &str, event: Event, all: &[(TriggerDef, PlBlock)]) -> Option<SharedRows> {
    let of_event = || all.iter().map(|(t, _)| t).filter(move |t| t.has_tables() && t.events.contains(&event));
    of_event().next()?;
    if let Some(open) = kept.iter().find(|rows| rows.lock().takes(table, event)) {
        return Some(open.clone());
    }
    let side = |wanted: bool| wanted.then(Side::default);
    let rows = std::sync::Arc::new(parking_lot::Mutex::new(Changed {
        table: table.to_string(),
        event,
        old: side(of_event().any(|t| t.old_table.is_some())),
        new: side(of_event().any(|t| t.new_table.is_some())),
        read: false,
    }));
    kept.push(rows.clone());
    Some(rows)
}

/// The names `trigger`'s body reads `changed` by, each with the relation made
/// of the rows, now when it is the first to read them.
pub(super) async fn named(
    database: &Arc<Database>,
    state: &mut SessionState,
    trigger: &TriggerDef,
    block: &PlBlock,
    changed: Option<&SharedRows>,
) -> io::Result<Result<Vec<TempTable>, Failure>> {
    let mut all = Vec::new();
    // (A JavaScript body runs no statement that could read one.)
    if !trigger.has_tables() || matches!(block.body.as_slice(), [PlStmt::JavaScript { .. }]) {
        return Ok(Ok(all));
    }
    let missing = || ("XX000".to_string(), format!("the rows trigger \"{}\" reads were not kept", trigger.name));
    let Some(changed) = changed else { return Ok(Err(missing())) };
    for (name, is_new) in [(&trigger.old_table, false), (&trigger.new_table, true)] {
        let Some(name) = name else { continue };
        let (table, made) = {
            let mut changed = changed.lock();
            changed.read = true;
            let changed = &mut *changed;
            let side = if is_new { &mut changed.new } else { &mut changed.old };
            let Some(side) = side else { return Ok(Err(missing())) };
            let made = match &side.relation {
                Some(relation) => Ok(relation.clone()),
                None => Err((std::mem::take(&mut side.columns), side.rows.take())),
            };
            (changed.table.clone(), made)
        };
        let real = match made {
            Ok(relation) => relation,
            Err((columns, rows)) => {
                let relation = cte::temp_name_for(if is_new { "new_rows" } else { "old_rows" }, &table, 0);
                // (Known before it is made, so that it is dropped whatever
                // comes of it.)
                {
                    let mut changed = changed.lock();
                    let changed = &mut *changed;
                    if let Some(side) = if is_new { &mut changed.new } else { &mut changed.old } {
                        side.relation = Some(relation.clone());
                    }
                }
                if let Err(e) = Box::pin(make(database, state, &table, &relation, &columns, rows)).await? {
                    return Ok(Err(e));
                }
                relation
            }
        };
        all.push(TempTable { name: name.clone(), real, on_commit: OnCommit::Transition, view: false, before: Vec::new() });
    }
    Ok(Ok(all))
}

/// Bytes of the rows one `INSERT` of [`make`] holds.
const PIECE: usize = 256 << 10;
/// What a stored row takes besides its values. Measured (`cte::fill_with`).
const ROW: u64 = 144;

/// Makes `relation` with the columns of `table` and puts `rows` in it, whose
/// values are for `columns`.
async fn make(
    database: &Arc<Database>,
    state: &mut SessionState,
    table: &str,
    relation: &str,
    columns: &[String],
    rows: Option<HeldWire>,
) -> io::Result<Result<(), Failure>> {
    let Some(tx) = state.current_tx() else {
        return Ok(Err(("XX000".into(), "a trigger's rows were read outside its statement's transaction".into())));
    };
    let Some(fields) = database.schema_view(table).map(|view| visible_fields(view.schema())) else {
        return Ok(Err(("42P01".into(), format!("relation \"{table}\" does not exist"))));
    };
    if let Err((code, message)) = Box::pin(create(database, table, relation, tx)).await {
        return Ok(Err((code.to_string(), message)));
    }
    let Some(mut rows) = rows else { return Ok(Ok(())) };
    let casts: Vec<Option<&'static str>> = columns.iter().map(|c| field(&fields, c).and_then(cast_of)).collect();
    let head = format!("INSERT INTO {relation} ({}) VALUES ", columns.iter().map(|c| quote_ident(c)).collect::<Vec<_>>().join(", "));
    let mut room = crate::core::large_memory::Growth::default();
    let (mut held, mut charged) = (0u64, 0u64);
    let mut text = String::new();
    loop {
        let next = match rows.next() {
            Ok(next) => next,
            Err(e) => return Ok(Err(failure(e))),
        };
        let last = next.is_none();
        if let Some(message) = next {
            held += ROW + message.len() as u64;
            text.push_str(if text.is_empty() { &head } else { ", " });
            for (i, (value, cast)) in super::super::copy::data_row_fields(message).into_iter().zip(&casts).enumerate() {
                let value = value.map(|v| String::from_utf8_lossy(v).into_owned());
                text.push_str(if i == 0 { "(" } else { ", " });
                text.push_str(&literal(&value, *cast));
            }
            text.push(')');
        }
        if text.is_empty() || (!last && text.len() < PIECE) {
            if last {
                return Ok(Ok(()));
            }
            continue;
        }
        if let Err(e) = crate::core::cancel::step().await {
            return Ok(Err(failure(e.to_string())));
        }
        if let Err(e) = room.reach(held) {
            return Ok(Err(failure(e)));
        }
        if let Err(e) = crate::core::cancel::charge(held - std::mem::replace(&mut charged, held)) {
            return Ok(Err(failure(e.as_str().to_string())));
        }
        let insert = std::mem::take(&mut text);
        if let Err(e) = fresh(Box::pin(query_resolved(database, state, &insert))).await? {
            return Ok(Err(failure(e)));
        }
    }
}

/// `CREATE TABLE relation (LIKE table)`, each column of its own type.
async fn create(database: &Arc<Database>, table: &str, relation: &str, tx: TxId) -> Result<(), (&'static str, String)> {
    let engine = |message: String| (sqlstate_for(&message), message);
    let like = format!("CREATE TABLE {relation} (LIKE its_table)");
    let mut sql = match crate::core::rql::create_like::expand(database, &like, &|_: &str| table.to_string(), &Default::default()) {
        Some(Ok((sql, _))) => sql,
        Some(Err(refusal)) => return Err(refusal),
        None => return Err(("XX000", format!("the columns of \"{table}\" cannot be told"))),
    };
    if let Some(with_collations) = crate::core::rql::collations::rewrite(database, &sql, Some(tx)).await? {
        sql = with_collations;
    }
    let as_written = rewrite_statement_text(database, &sql)?.into_owned();
    let stored = Box::pin(crate::core::rql::user_types::rewrite(database, &as_written, Some(tx))).await?;
    cte::create_temporary(stored.as_deref().unwrap_or(&as_written), database, tx).await.map_err(engine)
}

/// Drops the relations made for the triggers of a statement that has ended.
pub(super) async fn drop_all(database: &Arc<Database>, state: &SessionState, kept: Vec<SharedRows>) {
    let mut relations = Vec::new();
    for changed in kept {
        let mut changed = changed.lock();
        let changed = &mut *changed;
        relations.extend([&mut changed.old, &mut changed.new].into_iter().flatten().filter_map(|side| side.relation.take()));
    }
    // (One whose making failed may not be there.)
    relations.retain(|relation| database.has_table(relation));
    if let (false, Some(tx)) = (relations.is_empty(), state.current_tx()) {
        cte::drop_temps(database, &relations, tx).await;
    }
}

/// The session while a function's body runs, with the names given to it, and
/// without those of the body that called it. Put back when this is dropped,
/// when the body unwinds too.
pub(super) struct Naming<'a> {
    pub(super) state: &'a mut SessionState,
    hidden: Vec<TempTable>,
    changed: bool,
}

impl<'a> Naming<'a> {
    pub(super) fn of(state: &'a mut SessionState, given: Vec<TempTable>) -> Naming<'a> {
        let own = |t: &TempTable| t.on_commit == OnCommit::Transition;
        if given.is_empty() && !state.temp_tables.iter().any(own) {
            return Naming { state, hidden: Vec::new(), changed: false };
        }
        // A name of these goes before a temporary table's, which a function
        // the body calls still reads by it: the first of a name is meant.
        let (hidden, kept): (Vec<_>, Vec<_>) = std::mem::take(&mut state.temp_tables).into_iter().partition(own);
        state.temp_tables = given;
        state.temp_tables.extend(kept);
        Naming { state, hidden, changed: true }
    }
}

impl Drop for Naming<'_> {
    fn drop(&mut self) {
        if self.changed {
            // (A temporary table the body made is the session's from now on.)
            let kept = std::mem::replace(&mut self.state.temp_tables, std::mem::take(&mut self.hidden));
            self.state.temp_tables.extend(kept.into_iter().filter(|t| t.on_commit != OnCommit::Transition));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn trigger(event: &str, referencing: &str) -> (TriggerDef, PlBlock) {
        let sql = format!("CREATE TRIGGER x AFTER {event} ON t REFERENCING {referencing} FOR EACH STATEMENT EXECUTE FUNCTION f()");
        let Some(Ok(TriggerStatement::Create { mut trigger, referencing, .. })) = triggers::parse_trigger_statement(&sql) else {
            panic!("a trigger")
        };
        trigger.take_tables(&referencing).unwrap();
        (trigger, triggers::parse_plpgsql("BEGIN RETURN NULL; END").unwrap())
    }

    #[test]
    fn rows_are_kept_for_the_triggers_that_name_them() {
        let all = [trigger("INSERT", "NEW TABLE AS n"), trigger("UPDATE", "OLD TABLE o")];
        let mut kept = Vec::new();
        assert!(of_write(&mut kept, "t", Event::Delete, &all).is_none());
        let first = of_write(&mut kept, "t", Event::Insert, &all).unwrap();
        assert!(first.lock().new.is_some() && first.lock().old.is_none());
        let again = of_write(&mut kept, "t", Event::Insert, &all).unwrap();
        assert!(std::sync::Arc::ptr_eq(&first, &again));
        let update = of_write(&mut kept, "t", Event::Update, &all).unwrap();
        assert!(update.lock().new.is_none() && update.lock().old.is_some());
        // Read once, they are whole.
        first.lock().read = true;
        assert!(!std::sync::Arc::ptr_eq(&first, &of_write(&mut kept, "t", Event::Insert, &all).unwrap()));
        assert_eq!(kept.len(), 3);
    }

    #[tokio::test]
    async fn a_bodys_names_go_with_it() {
        let db = crate::replication::test_support::in_memory_database().await;
        let mut s = crate::pgwire::owner_tests::session(&db);
        let table = |name: &str, real: &str, on_commit: OnCommit| TempTable { name: name.into(), real: real.into(), on_commit, view: false, before: Vec::new() };
        let names = |state: &SessionState| state.temp_tables.iter().map(|t| t.real.clone()).collect::<Vec<_>>();
        s.state.temp_tables = vec![table("n", "own", OnCommit::PreserveRows), table("m", "other", OnCommit::PreserveRows)];
        {
            let outer = Naming::of(&mut s.state, vec![table("n", "rows", OnCommit::Transition)]);
            assert_eq!(names(outer.state), ["rows", "own", "other"]);
            {
                let inner = Naming::of(&mut *outer.state, Vec::new());
                assert_eq!(names(inner.state), ["own", "other"]);
                inner.state.temp_tables.push(table("made", "made", OnCommit::PreserveRows));
            }
            assert_eq!(names(outer.state), ["rows", "own", "other", "made"]);
        }
        assert_eq!(names(&s.state), ["own", "other", "made"]);
    }
}
