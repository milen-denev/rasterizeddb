//! The sequence statements, answered above the engine
//! (`core::rql::sequence_catalog` keeps the rows, `core::rql::sequence` the
//! counters), and what a statement needs before it may call `nextval`.

use super::*;
use crate::core::rql::sequence;
use crate::core::rql::sequence_catalog::{self, SequenceDef, SequenceStatement};
use crate::core::rql::sequence_rights::{self, Asked};

fn read_only(state: &SessionState) -> bool {
    state.transaction.as_ref().map(|t| t.read_only).unwrap_or(state.default_read_only)
}

/// Whether `name` is taken by a relation of any kind.
pub(super) async fn relation_taken(database: &Arc<Database>, name: &str, tx: Option<TxId>) -> bool {
    database.has_table(name)
        || matches!(crate::core::rql::views::lookup(database, name, tx).await, Ok(Some(_)))
        || matches!(sequence_catalog::load(database, Some(&[name.to_string()]), tx).await, Ok(v) if !v.is_empty())
}

/// The tables the block of `tx` has dropped, which are there until its COMMIT.
pub(super) fn dropped_in_block(database: &Database, tx: Option<TxId>) -> Vec<String> {
    tx.map(|tx| database.block_drops_pending(database.transactions.top_level(tx))).unwrap_or_default()
}

/// Whether `name` is a sequence's: one of the catalogue, or a column's of a
/// table this block has not dropped.
pub(super) async fn is_sequence(database: &Arc<Database>, name: &str, tx: Option<TxId>) -> Result<bool, String> {
    if !sequence_catalog::load(database, Some(&[name.to_string()]), tx).await?.is_empty() {
        return Ok(true);
    }
    let gone = dropped_in_block(database, tx);
    Ok(sequence_catalog::implicit_sequences(database)
        .iter()
        .any(|(s, table, _)| s == name && !gone.iter().any(|g| g.eq_ignore_ascii_case(table))))
}

/// Whether `name`, which a table is to be renamed to, is a view's or a
/// sequence's.
pub(super) async fn view_or_sequence(database: &Arc<Database>, name: &str, tx: Option<TxId>) -> Result<bool, String> {
    Ok(crate::core::rql::views::lookup(database, name, tx).await?.is_some() || is_sequence(database, name, tx).await?)
}

/// Whether `name`, which a table is to be made under, is a view's or a
/// sequence's. A column's sequence takes the name from a role alone: a table
/// made there had no owner, and was a superuser's to use only.
pub(super) async fn taken_for_a_table(database: &Arc<Database>, state: &SessionState, name: &str) -> Result<bool, String> {
    let tx = state.current_tx();
    if !state.principal.may_administer() {
        return view_or_sequence(database, name, tx).await;
    }
    Ok(crate::core::rql::views::lookup(database, name, tx).await?.is_some()
        || !sequence_catalog::load(database, Some(&[name.to_string()]), tx).await?.is_empty())
}

/// What `sequence_catalog::numbers_of_another` refuses of a table made or a
/// column added, for an `ALTER TABLE` before it runs: a rename, by which a
/// column's sequence would take the name of one that a column of another
/// role's table has, and `ADD COLUMN … SERIAL`, whose sequence is a step
/// before the column's.
pub(super) async fn numbers_of_another(
    database: &Arc<Database>,
    state: &SessionState,
    stmt: &str,
    ddl: &crate::core::rql::views::TableDdl,
) -> Option<(&'static str, String)> {
    use crate::core::rql::privileges;
    let crate::core::rql::views::TableDdl::Alter { name: table, rename_to } = ddl else {
        return None;
    };
    #[cfg(test)]
    if database.legacy_shared_sequences.load(std::sync::atomic::Ordering::Relaxed) {
        return None;
    }
    if state.principal.may_administer() {
        return None;
    }
    let tx = state.current_tx();
    let gone = dropped_in_block(database, tx);
    let mut read = sequence_catalog::implicit_sequences(database);
    read.retain(|(s, t, _)| sequence::serial_column_of(t, s).is_some() && !gone.iter().any(|g| g.eq_ignore_ascii_case(t)));
    let made: Vec<String> = match rename_to {
        Some(to) => read
            .iter()
            .filter(|(_, t, _)| t == table)
            .filter_map(|(s, _, _)| Some(sequence::sequence_name(to, sequence::serial_column_of(table, s)?)))
            .collect(),
        // (An added column's takes a name no other has: `serial_columns`.)
        None => return None,
    };
    read.retain(|(s, t, _)| t != table && made.contains(s));
    if read.is_empty() {
        return None;
    }
    let rows = match privileges::load_shared(database, tx).await {
        Ok(rows) => rows,
        Err(e) => return Some(("XX000", e)),
    };
    let role = state.principal.name.as_str();
    let (name, _, _) = read.iter().find(|(_, t, _)| privileges::owner_of(&rows, t) != Some(role))?;
    Some(("42P07", format!("relation \"{name}\" already exists")))
}

/// The refusal of an `ALTER` or a `DROP` of the sequences `names`, each with
/// a row of its own, by a role that may not change every one of them. One is
/// its owner's. One that a column was given (`ADD COLUMN … SERIAL`, or a
/// superuser's for a table it gave away: [`table_of_serial`]) is its table's
/// owner's too, and so is one that a column of 1.2.10 left to the role
/// (`privileges::LEFT`), while no other's table reads it.
async fn change_refusal(database: &Arc<Database>, state: &SessionState, names: &[String]) -> Option<(&'static str, String)> {
    use crate::core::rql::privileges;
    if state.principal.may_administer() || !state.role_rights() {
        return None;
    }
    let tx = state.current_tx();
    let rows = match privileges::load_shared(database, tx).await {
        Ok(rows) => rows,
        Err(e) => return Some(privileges::unreadable("privilege", &e)),
    };
    let me = state.principal.name.as_str();
    let all_mine = |tables: &[String]| tables.iter().all(|table| privileges::owns(&rows, me, table));
    // A session's temporary one is its own.
    for name in names.iter().filter(|name| !sequence_catalog::is_temporary(database.id, name)) {
        if privileges::owns(&rows, me, name) {
            continue;
        }
        let gone = dropped_in_block(database, tx);
        let mut tables: Vec<String> = sequence_catalog::implicit_sequences(database)
            .into_iter()
            .filter(|(s, table, _)| s == name && !gone.iter().any(|g| g.eq_ignore_ascii_case(table)))
            .map(|(_, table, _)| table)
            .collect();
        let owner = privileges::owner_of(&rows, name);
        // (A renamed column reads it still.)
        if privileges::left_to(&rows, me, name) && all_mine(&tables) {
            let given = match owner {
                Some(owner) => crate::auth::lookup_role_in(database, owner, tx).await.is_none_or(|role| role.is_superuser),
                None => true,
            };
            if given {
                continue;
            }
        }
        if owner.is_none() {
            let kept = sequence_catalog::load(database, Some(std::slice::from_ref(name)), tx).await.unwrap_or_default();
            tables.extend(kept.iter().filter_map(|def| sequence_catalog::owner_table(&def.owned_by)).map(str::to_string));
        } else {
            tables = table_of_serial(database, &rows, name, tx).await.into_iter().collect();
        }
        if tables.is_empty() || !all_mine(&tables) {
            return Some(("42501", format!("must be owner of sequence {name}")));
        }
    }
    None
}

/// The refusal of a change to the counter `name`, a column's with no row of
/// its own, by a role that owns not every table whose it is (`readers`,
/// `sequence_catalog::implicit_sequences`; `table` where that lists none).
async fn counter_refusal(
    database: &Arc<Database>,
    state: &SessionState,
    name: &str,
    table: &str,
    readers: &[(String, String, String)],
) -> Option<(&'static str, String)> {
    let mut tables = sequence_rights::tables_of(readers, name);
    if tables.is_empty() {
        tables.push(table.to_string());
    }
    Box::pin(owner_refusal(database, state, &tables)).await
}

/// The refusal of what the owner of every table of `names` alone may do.
async fn owner_refusal(database: &Arc<Database>, state: &SessionState, names: &[String]) -> Option<(&'static str, String)> {
    use crate::core::rql::privileges;
    if state.principal.may_administer() || !state.role_rights() {
        return None;
    }
    let rows = match privileges::load_shared(database, state.current_tx()).await {
        Ok(rows) => rows,
        Err(e) => return Some(privileges::unreadable("privilege", &e)),
    };
    names
        .iter()
        // A session's temporary one is its own.
        .filter(|name| !sequence_catalog::is_temporary(database.id, name))
        .find(|name| !privileges::owns(&rows, &state.principal.name, name))
        .map(|name| ("42501", format!("must be owner of sequence {name}")))
}

/// The refusal of an `OWNED BY` a column that is not there, or one of a table
/// that is another's, whose `DROP TABLE` would take the sequence with it
/// (PostgreSQL's 55000). `sequence`
/// is the one altered, `None` for one the session's role makes now. A
/// superuser's, which restores a dump, is not asked whose it is.
async fn link_refusal(
    database: &Arc<Database>,
    state: &SessionState,
    sequence: Option<&str>,
    owned_by: Option<&str>,
) -> Option<(&'static str, String)> {
    use crate::core::rql::privileges;
    let (table, column) = owned_by?.rsplit_once('.')?;
    let table = table.rsplit('.').next().unwrap_or(table).trim_matches('"');
    // A session's temporary table is its own.
    let temporary = state.temp_tables.iter().find(|t| t.name.eq_ignore_ascii_case(table) || t.real == table);
    match database.schema_view(temporary.map_or(table, |t| t.real.as_str())) {
        Some(view) if view.schema().fields.iter().any(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(column.trim_matches('"'))) => {}
        Some(_) => return Some(("42703", format!("column \"{column}\" of relation \"{table}\" does not exist"))),
        None if database.views.contains(table) => return Some(("42809", format!("sequence cannot be owned by relation \"{table}\""))),
        None => return Some(("42P01", format!("relation \"{table}\" does not exist"))),
    }
    if state.principal.may_administer() || !state.role_rights() {
        return None;
    }
    let rows = match privileges::load_shared(database, state.current_tx()).await {
        Ok(rows) => rows,
        Err(e) => return Some(privileges::unreadable("privilege", &e)),
    };
    let owner = match sequence {
        Some(name) => privileges::owner_of(&rows, name),
        None => Some(state.principal.name.as_str()),
    };
    let same = temporary.is_some() || privileges::owner_of(&rows, table) == owner;
    (!same).then(|| ("55000", "sequence must have same owner as table it is linked to".to_string()))
}

pub(super) fn handle_sequence_statement<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    parsed: Result<SequenceStatement, sequence_catalog::Refusal>,
) -> super::OnTheHeap<impl std::future::Future<Output = io::Result<()>>>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    Box::pin(run_sequence_statement(database, state, stream, parsed))
}

/// [`handle_sequence_statement`]'s work.
async fn run_sequence_statement<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    parsed: Result<SequenceStatement, sequence_catalog::Refusal>,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let mut statement = match parsed {
        Ok(statement) => statement,
        Err((code, message)) => return fail_statement(state, stream, code, &message).await,
    };
    let verb = match &statement {
        SequenceStatement::Create { .. } => "CREATE SEQUENCE",
        SequenceStatement::Alter { .. } => "ALTER SEQUENCE",
        SequenceStatement::Drop { .. } => "DROP SEQUENCE",
    };
    if read_only(state) {
        return fail_statement(state, stream, "25006", &read_only_message(verb)).await;
    }
    if let Some(t) = state.transaction.as_mut() {
        t.queried = true;
    }
    // One of a temporary table's, which stands before a permanent one.
    match super::temp_sequences::change(database, &state.temp_tables, &statement, state.transaction.is_some()) {
        Ok(false) => {}
        Ok(true) => return send_command_complete(stream, verb).await,
        Err((code, message)) => return fail_statement(state, stream, code, &message).await,
    }
    super::temp_sequences::to_real(database, &state.temp_tables, &mut statement);
    if let Err(e) = sequence_catalog::ensure_loaded(database).await {
        return fail_statement(state, stream, sqlstate_for(&e), &e).await;
    }
    match in_a_block(database, state, statement).await? {
        Ok(()) => send_command_complete(stream, verb).await,
        Err((code, message)) => fail_statement(state, stream, code, &message).await,
    }
}

/// [`change`] in the session's transaction, or in one of its own: the row and
/// the counter change together or not at all.
async fn in_a_block(
    database: &Arc<Database>,
    state: &mut SessionState,
    statement: SequenceStatement,
) -> io::Result<Result<(), (&'static str, String)>> {
    if let Some(tx) = state.current_tx() {
        return Box::pin(change(database, state, statement, tx)).await;
    }
    if let Err(e) = Box::pin(super::view_statements::open_own_block(database, state)).await? {
        return Ok(Err((sqlstate_for(&e), e)));
    }
    let done = match state.current_tx() {
        Some(tx) => Box::pin(change(database, state, statement, tx)).await,
        None => Ok(Err(("XX000", "the statement's transaction was not opened".to_string()))),
    };
    let ended = Box::pin(super::end_own_block(database, state, matches!(done, Ok(Ok(()))))).await;
    match done? {
        Ok(()) => Ok(ended),
        refused => Ok(refused),
    }
}

/// `ALTER SEQUENCE` of a serial or identity column's, which is a counter with
/// no row of its own: it starts at 1 and steps by 1. `RESTART` puts it
/// somewhere else, which a `ROLLBACK` takes back
/// (`executor::restart_counter`); for any other option it gets a row
/// ([`with_a_row`]).
async fn alter_counter(
    database: &Arc<Database>,
    state: &mut SessionState,
    name: &str,
    table: &str,
    column: &str,
    options: &sequence_catalog::SequenceOptions,
    renamed: bool,
) -> io::Result<Result<(), (&'static str, String)>> {
    let shown = crate::core::sql_scan::shown_spaces(name).into_owned();
    let readers = sequence_catalog::implicit_sequences(database);
    if let Some((code, _)) = Box::pin(counter_refusal(database, state, name, table, &readers)).await {
        return Ok(Err((code, format!("must be owner of sequence {shown}"))));
    }
    let rest = sequence_catalog::beyond_a_counter(options);
    let owned = options.owned_by.as_ref().is_none_or(|by| by.replace('"', "").eq_ignore_ascii_case(&format!("{table}.{column}")));
    let changed = rest != sequence_catalog::SequenceOptions::default();
    // (One shard's part of a table counts in a range of its own.)
    let bound = database.partitioned_table(table).is_some() && !database.held_whole();
    if changed && owned && !renamed && !bound {
        return with_a_row(database, state, name, table, column, options).await;
    }
    if renamed || !owned || changed {
        let message = format!(
            "sequence \"{shown}\" is the counter of column \"{}\", which starts at 1 and steps by 1: only RESTART is supported for it (HINT: \
             For other options, CREATE SEQUENCE one and give it to the column as its default.)",
            crate::core::sql_scan::shown_spaces(column)
        );
        return Ok(Err(("0A000", message)));
    }
    if let Some(to) = options.restart {
        let Some(tx) = state.current_tx() else {
            return Ok(Err(("XX000", "the statement's transaction was not opened".to_string())));
        };
        // Within the bounds a sequence of the column's type has.
        let asked = sequence_catalog::SequenceOptions {
            data_type: options.data_type.clone(),
            restart: Some(to),
            ..Default::default()
        };
        let checked = as_made(database, name, table, column).and_then(|mut def| {
            sequence_catalog::apply(&mut def, &asked, false)?;
            Ok(def.last_value)
        });
        let next = match checked {
            Ok(next) => next,
            Err(refusal) => return Ok(Err(refusal)),
        };
        if let Err(e) = Box::pin(crate::core::rql::executor::restart_counter(database, name, table, next - 1, tx)).await {
            return Ok(Err((sqlstate_for(&e), e)));
        }
    }
    Ok(Ok(()))
}

/// The sequence `name` as PostgreSQL makes it with the serial or identity
/// column `table.column`: of the column's type, and owned by it.
fn as_made(database: &Database, name: &str, table: &str, column: &str) -> Result<SequenceDef, sequence_catalog::Refusal> {
    let kind = database.schema_view(table).and_then(|view| {
        view.schema().fields.iter().find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(column)).map(|f| match f.db_type {
            crate::core::db_type::DbType::I16 => "smallint",
            crate::core::db_type::DbType::I32 => "integer",
            _ => "bigint",
        })
    });
    let options = sequence_catalog::SequenceOptions {
        data_type: Some(kind.unwrap_or("bigint").to_string()),
        owned_by: Some(format!("{table}.{column}")),
        ..Default::default()
    };
    sequence_catalog::definition_of(name, &options)
}

/// Makes the counter `name` of `table.column` a sequence with a row, which
/// goes on from where the counter stands, with `options` applied. The column
/// reads it by the name it always had, and owns it, as `OWNED BY` says.
async fn with_a_row(
    database: &Arc<Database>,
    state: &mut SessionState,
    name: &str,
    table: &str,
    column: &str,
    options: &sequence_catalog::SequenceOptions,
) -> io::Result<Result<(), (&'static str, String)>> {
    let failed = |e: String| Ok(Err((sqlstate_for(&e), e)));
    let Some(tx) = state.current_tx() else {
        return Ok(Err(("XX000", "the statement's transaction was not opened".to_string())));
    };
    let mut def = match as_made(database, name, table, column) {
        Ok(def) => def,
        Err(refusal) => return Ok(Err(refusal)),
    };
    // Above the rows there are, as after a restart; then no other session
    // takes a value of it.
    if let Err(e) = Box::pin(crate::core::rql::executor::ready_sequence(database, name, Some(tx))).await {
        return failed(e);
    }
    if let Err(e) = sequence_catalog::hold(database, name, tx).await {
        return failed(e);
    }
    if let Some(last) = sequence::current(database.id, name).filter(|last| *last > 0) {
        // Put before a value still to be given: that one is next, whatever the
        // step is now.
        def.is_called = !sequence::is_uncalled(database.id, name);
        def.last_value = if def.is_called { last } else { last.saturating_add(1) };
    }
    if let Err(refusal) = sequence_catalog::apply(&mut def, options, false) {
        return Ok(Err(refusal));
    }
    // (A temporary table's is a temporary sequence, which has no row either.)
    let temporary = sequence_catalog::temporary_counter(database, name).is_some();
    if temporary {
        sequence_catalog::note_temporary_of(database.id, name, table);
    } else {
        def.owned_by = format!("{table}.{column}");
    }
    // Where it is was just read above the rows, or is what `options` say.
    if let Err(e) = sequence_catalog::replace(database, None, &def, true, tx).await {
        return failed(e);
    }
    if temporary {
        return Ok(Ok(()));
    }
    Box::pin(super::privilege_statements::own_with_table(database, state, name, table)).await;
    Ok(Ok(()))
}

/// What a sequence statement does, in the open transaction `tx`.
async fn change(
    database: &Arc<Database>,
    state: &mut SessionState,
    statement: SequenceStatement,
    tx: TxId,
) -> io::Result<Result<(), (&'static str, String)>> {
    let failed = |e: String| Ok(Err((sqlstate_for(&e), e)));
    // Another transaction's change of it ends first, and is then seen. One
    // that rolled back puts its counter back before this reads it.
    let named = match &statement {
        SequenceStatement::Create { name, .. } | SequenceStatement::Alter { name, .. } => std::slice::from_ref(name),
        SequenceStatement::Drop { names, .. } => names.as_slice(),
    };
    for name in named {
        if let Err(e) = sequence_catalog::wait_until_free(database, name, Some(tx)).await {
            return failed(e);
        }
    }
    crate::core::rql::executor::settle_restarts(database);
    match statement {
        SequenceStatement::Create { name, if_not_exists, options } => {
            let temporary = sequence_catalog::name_of_temporary(&name).is_some();
            if temporary && options.owned_by.as_ref().is_some_and(|by| !by.is_empty()) {
                return Ok(Err(("0A000", "OWNED BY of a temporary sequence is not supported yet".to_string())));
            }
            if relation_taken(database, &name, Some(tx)).await
                || sequence_catalog::implicit_sequences(database).iter().any(|(s, _, _)| *s == name)
            {
                if if_not_exists {
                    crate::core::notice::push("NOTICE", "42P07", format!("relation \"{name}\" already exists, skipping"));
                    return Ok(Ok(()));
                }
                return Ok(Err(("42P07", format!("relation \"{name}\" already exists"))));
            }
            if let Some(refusal) = Box::pin(link_refusal(database, state, None, options.owned_by.as_deref())).await {
                return Ok(Err(refusal));
            }
            let def = match sequence_catalog::definition_of(&name, &options) {
                Ok(def) => def,
                Err(refusal) => return Ok(Err(refusal)),
            };
            if temporary {
                sequence_catalog::note_temporary(database.id, &name);
            }
            if let Err(e) = sequence_catalog::replace(database, None, &def, false, tx).await {
                return failed(e);
            }
            // With its row: one there without an owner is no role's to use.
            if state.role_rights() && !temporary {
                Box::pin(super::privilege_statements::record_owner(database, state, &name)).await;
            }
            Ok(Ok(()))
        }
        SequenceStatement::Alter { name, if_exists, options, rename_to } => {
            let found = sequence_catalog::load(database, Some(&[name.clone()]), Some(tx)).await.unwrap_or_default();
            if found.is_empty() {
                let of = match sequence_catalog::owned_sequences(database).into_iter().find(|(s, _, _)| *s == name) {
                    Some((_, table, column)) => Some((table, column)),
                    None => sequence_catalog::temporary_counter(database, &name),
                };
                if let Some((table, column)) = of {
                    return Box::pin(alter_counter(database, state, &name, &table, &column, &options, rename_to.is_some())).await;
                }
                if if_exists {
                    crate::core::notice::push("NOTICE", "00000", format!("relation \"{name}\" does not exist, skipping"));
                    return Ok(Ok(()));
                }
                return Ok(Err(("42P01", format!("relation \"{name}\" does not exist"))));
            }
            let mut refusal = Box::pin(change_refusal(database, state, std::slice::from_ref(&name))).await;
            if refusal.is_none() {
                refusal = Box::pin(link_refusal(database, state, Some(&name), options.owned_by.as_deref())).await;
            }
            if let Some(refusal) = refusal {
                return Ok(Err(refusal));
            }
            let temporary = sequence_catalog::is_temporary(database.id, &name);
            if temporary && options.owned_by.as_ref().is_some_and(|by| !by.is_empty()) {
                return Ok(Err(("0A000", "OWNED BY of a temporary sequence is not supported yet".to_string())));
            }
            // Renamed, it stays its session's.
            let rename_to = match rename_to {
                Some(to) if temporary => crate::core::rql::temp_views::beside(&name, &to),
                other => other,
            };
            // From here no other session takes a value of it.
            if let Err(e) = sequence_catalog::hold(database, &name, tx).await {
                return failed(e);
            }
            // Read only now: what the last to change it has committed.
            let mut def = match sequence_catalog::load(database, Some(&[name.clone()]), Some(tx)).await {
                Ok(found) => match found.into_iter().next() {
                    Some(def) => def,
                    None => return Ok(Err(("42P01", format!("relation \"{name}\" does not exist")))),
                },
                Err(e) => return failed(e),
            };
            // The counter as it stands, not as the row last wrote it ahead.
            // Where other nodes take values too, theirs may be further: the
            // row covers them all, and leaves a gap.
            if let Some(live) = sequence::explicit(database.id, &name)
                && !(sequence_catalog::counted_elsewhere(database) && sequence_catalog::is_past(&def, &live))
            {
                def.last_value = live.last.load(std::sync::atomic::Ordering::SeqCst);
                def.is_called = live.called.load(std::sync::atomic::Ordering::SeqCst);
            }
            if let Some(to) = &rename_to {
                // (A column's own counter has its name, too, with no row.)
                let gone = dropped_in_block(database, Some(tx));
                let is_a_columns = sequence_catalog::implicit_sequences(database).iter().any(|(s, table, _)| {
                    s == to && sequence::serial_column_of(table, s).is_some() && !gone.iter().any(|g| g.eq_ignore_ascii_case(table))
                });
                if is_a_columns || relation_taken(database, to, Some(tx)).await {
                    return Ok(Err(("42P07", format!("relation \"{to}\" already exists"))));
                }
                if temporary {
                    sequence_catalog::note_temporary(database.id, to);
                }
                def.name = to.clone();
            }
            if let Err(refusal) = sequence_catalog::apply(&mut def, &options, false) {
                return Ok(Err(refusal));
            }
            if rename_to.as_ref().is_some_and(|to| *to != name) {
                let defaults = match Box::pin(defaults_reading(database, state, &name, &def.name)).await {
                    Ok(defaults) => defaults,
                    Err(refusal) => return Ok(Err(refusal)),
                };
                return Box::pin(rename_with_defaults(database, state, &name, &def, &defaults, tx)).await;
            }
            if let Err(e) = sequence_catalog::replace(database, Some(&name), &def, options.restart.is_some(), tx).await {
                return failed(e);
            }
            Ok(Ok(()))
        }
        SequenceStatement::Drop { names, if_exists, cascade } => {
            let found = sequence_catalog::load(database, Some(&names), Some(tx)).await.unwrap_or_default();
            // (Not a table this block has dropped, which is there until COMMIT.)
            let gone = dropped_in_block(database, Some(tx));
            let mut readers = sequence_catalog::implicit_sequences(database);
            readers.retain(|(_, table, _)| !gone.iter().any(|g| g.eq_ignore_ascii_case(table)));
            for name in &names {
                if let Some((table, column)) = sequence_catalog::temporary_counter(database, name) {
                    readers.push((name.clone(), table, column));
                }
            }
            // Every one before the first of them goes.
            let there: Vec<String> = names.iter().filter(|n| found.iter().any(|d| d.name == **n)).cloned().collect();
            if let Some(refusal) = Box::pin(change_refusal(database, state, &there)).await {
                return Ok(Err(refusal));
            }
            for name in &names {
                let kept = found.iter().any(|d| d.name == *name);
                // A column's counter with no row of its own: its table's owner's.
                let counter = if kept { None } else { sequence_catalog::table_of(&readers, name).map(str::to_string) };
                if let Some(table) = &counter
                    && let Some((code, _)) = Box::pin(counter_refusal(database, state, name, table, &readers)).await
                {
                    return Ok(Err((code, format!("must be owner of sequence {name}"))));
                }
                if !kept && counter.is_none() {
                    if let Some(refusal) = super::index_statements::wrong_kind(database, name, "sequence", Some(tx)).await {
                        return Ok(Err(refusal));
                    }
                    if if_exists {
                        crate::core::notice::push("NOTICE", "00000", format!("sequence \"{name}\" does not exist, skipping"));
                        continue;
                    }
                    return Ok(Err(("42P01", format!("sequence \"{name}\" does not exist"))));
                }
                // A column default reads it: PostgreSQL's dependency.
                let users: Vec<&(String, String, String)> = readers.iter().filter(|(s, _, _)| s == name).collect();
                // An identity column has it for as long as it is there.
                let identity = users.iter().find(|(_, table, column)| {
                    database.schema_view(table).is_some_and(|view| {
                        crate::core::rql::column_default::identity_of(column, &view.schema().defaults).is_some()
                    })
                });
                if let Some((_, table, column)) = identity {
                    return Ok(Err((
                        "2BP01",
                        format!(
                            "cannot drop sequence {name} because column {column} of table {table} requires it (HINT: You can drop column \
                             {column} of table {table} instead.)"
                        ),
                    )));
                }
                if !users.is_empty() {
                    if !cascade {
                        let lines: Vec<String> = users
                            .iter()
                            .map(|(_, table, column)| format!("default value for column {column} of table {table} depends on sequence {name}"))
                            .collect();
                        return Ok(Err((
                            "2BP01",
                            format!(
                                "cannot drop sequence {name} because other objects depend on it: {} (use DROP ... CASCADE \
                                 to drop the dependent objects too)",
                                lines.join("\n")
                            ),
                        )));
                    }
                    for (_, table, column) in &users {
                        crate::core::notice::push(
                            "NOTICE",
                            "00000",
                            format!("drop cascades to default value for column {column} of table {table}"),
                        );
                        let sql = format!(
                            "ALTER TABLE {} ALTER COLUMN {} DROP DEFAULT",
                            crate::core::rql::views::quote_ident(table),
                            crate::core::rql::views::quote_ident(column)
                        );
                        if let Err(e) = super::view_statements::run_resolved_ddl(database, state, &sql).await? {
                            return failed(e);
                        }
                    }
                }
                let gone = match &counter {
                    Some(_) => drop_grants(database, name, tx).await,
                    None => drop_with_grants(database, name, tx).await,
                };
                if let Err(e) = gone {
                    return failed(e);
                }
            }
            Ok(Ok(()))
        }
    }
}

/// Drops the sequence `name` with its owner and grants: kept, one made later
/// under the name was the first one's owner's.
async fn drop_with_grants(database: &Arc<Database>, name: &str, tx: TxId) -> Result<(), String> {
    sequence_catalog::drop_in(database, name, tx).await?;
    drop_grants(database, name, tx).await
}

/// The part of [`drop_with_grants`] that a column's counter needs.
async fn drop_grants(database: &Arc<Database>, name: &str, tx: TxId) -> Result<(), String> {
    if !database.has_table(crate::core::rql::privileges::ACL_TABLE) {
        return Ok(());
    }
    crate::core::rql::privileges::forget_relation(database, name, Some(tx)).await
}

/// After a table's DDL: the sequences its columns own (`OWNED BY`, a serial
/// column added) go with a dropped table or column, and follow a renamed one.
/// `column`: the names of one that was renamed.
pub(super) async fn owned_follow(
    database: &Arc<Database>,
    state: &mut SessionState,
    ddl: &crate::core::rql::views::TableDdl,
    column: Option<(&str, &str)>,
) -> io::Result<()> {
    use crate::core::rql::views::TableDdl;
    use sequence_catalog::{owner_table, same_table};
    if !database.has_table(sequence_catalog::SEQUENCE_TABLE) || matches!(ddl, TableDdl::Create { .. }) {
        return Ok(());
    }
    let tables: Vec<&String> = match ddl {
        TableDdl::Drop { names, .. } => names.iter().collect(),
        TableDdl::Alter { name, .. } => vec![name],
        TableDdl::Create { .. } => Vec::new(),
    };
    let mut owned = match sequence_catalog::load(database, None, state.current_tx()).await {
        Ok(defs) => defs,
        Err(e) => {
            log::error!("the sequences of {tables:?} could not be read: {e}");
            return Ok(());
        }
    };
    owned.retain(|def| owner_table(&def.owned_by).is_some_and(|owner| tables.iter().any(|t| same_table(owner, t))));
    if owned.is_empty() {
        return Ok(());
    }
    let own = state.current_tx().is_none();
    if own && let Err(e) = Box::pin(super::view_statements::open_own_block(database, state)).await? {
        log::error!("the sequences of {tables:?} were not changed with it: {e}");
        return Ok(());
    }
    let mut done = Ok(());
    if let Some(tx) = state.current_tx() {
        let _ = sequence_catalog::ensure_loaded(database).await;
        for def in &owned {
            done = follow(database, ddl, column, def, tx).await;
            if done.is_err() {
                break;
            }
        }
    }
    if own {
        let ended = Box::pin(super::end_own_block(database, state, done.is_ok())).await;
        done = done.and(ended.map_err(|(_, e)| e));
    }
    if let Err(e) = done {
        log::error!("the sequences of {tables:?} were not changed with it: {e}");
        crate::core::notice::push("WARNING", "01000", format!("the sequences its columns own were not changed: {e}"));
    }
    Ok(())
}

/// [`owned_follow`] for the sequence `def` alone.
async fn follow(
    database: &Arc<Database>,
    ddl: &crate::core::rql::views::TableDdl,
    column: Option<(&str, &str)>,
    def: &sequence_catalog::SequenceDef,
    tx: TxId,
) -> Result<(), String> {
    use crate::core::rql::views::TableDdl;
    let Some((table, of)) = def.owned_by.rsplit_once('.') else { return Ok(()) };
    let now = match (ddl, column) {
        (TableDdl::Alter { rename_to: Some(to), .. }, _) => Some(format!("{to}.{of}")),
        (TableDdl::Alter { .. }, Some((from, to))) if sequence_catalog::same_table(from, of) => Some(format!("{table}.{to}")),
        (TableDdl::Alter { .. }, _) => {
            let there = database.schema_view(table).is_none_or(|view| {
                view.schema().fields.iter().any(|f| !f.is_deleted && sequence_catalog::same_table(&f.name, of))
            });
            if there {
                return Ok(());
            }
            None
        }
        _ => None,
    };
    if let Some(now) = now {
        return sequence_catalog::set_owned_by(database, &def.name, &now, Some(tx)).await;
    }
    // One that another column reads stays, nobody's.
    if sequence_catalog::implicit_sequences(database).iter().any(|(s, t, c)| {
        *s == def.name && !(sequence_catalog::same_table(t, table) && (matches!(ddl, TableDdl::Drop { .. }) || sequence_catalog::same_table(c, of)))
    }) {
        return sequence_catalog::set_owned_by(database, &def.name, "", Some(tx)).await;
    }
    drop_with_grants(database, &def.name, tx).await
}

/// A column's default that reads a sequence to be renamed.
struct DefaultReading {
    table: String,
    column: String,
    /// It with the new name; `None` for one that is not rewritten
    /// (`sequence_catalog::default_renamed`).
    renamed: Option<String>,
    /// A ledger table's or a vault's.
    special: bool,
}

/// The defaults that read the sequence `from`, for its rename to `to`. They
/// keep its name as text, and one left with the old name counted from 1 again
/// on a sequence of its own. A default that this statement cannot change
/// refuses the rename (2BP01).
async fn defaults_reading(
    database: &Arc<Database>,
    state: &SessionState,
    from: &str,
    to: &str,
) -> Result<Vec<DefaultReading>, (&'static str, String)> {
    use crate::core::rql::{cte, declared_partitions, privileges};
    let tx = state.current_tx();
    let defaults = defaults_now(database, from, to, &dropped_in_block(database, tx));
    if defaults.is_empty() {
        return Ok(defaults);
    }
    let failed = |e: String| (sqlstate_for(&e), e);
    let own = |table: &str| state.own_tables.iter().any(|t| t == table) || state.temp_tables.iter().any(|t| t.real == table);
    let asked = state.role_rights() && !state.principal.may_administer();
    let rows = if asked { Some(privileges::load_shared(database, tx).await.map_err(failed)?) } else { None };
    let parents = if database.has_table(declared_partitions::PART_TABLE) {
        declared_partitions::parent_names(database, tx).await.map_err(failed)?
    } else {
        Vec::new()
    };
    for d in &defaults {
        let table = d.table.as_str();
        let why = if d.renamed.is_none() {
            "is not written as nextval('<sequence>')"
        } else if d.special {
            "is a ledger table's"
        } else if database.is_partitioned(table)
            || parents.iter().any(|p| p.eq_ignore_ascii_case(table))
            || declared_partitions::parent_of(database, table, tx).await.map_err(failed)?.is_some()
        {
            "is a partitioned table's"
        } else if cte::temporary_session(table).is_some() && !own(table) {
            "is another session's temporary table's"
        } else if rows.as_ref().is_some_and(|rows| !own(table) && !privileges::owns(rows, &state.principal.name, table)) {
            "is another role's table's"
        } else {
            continue;
        };
        return Err((
            "2BP01",
            format!(
                "cannot rename sequence {from} because other objects depend on it: default value for column {} of table \
                 {table} depends on sequence {from} and {why}; drop that default first, and set it again after the rename",
                d.column
            ),
        ));
    }
    Ok(defaults)
}

/// [`defaults_reading`] off the tables as they are, but for those `gone`.
fn defaults_now(database: &Database, from: &str, to: &str, gone: &[String]) -> Vec<DefaultReading> {
    let mut out = Vec::new();
    for table in database.relation_names() {
        if table.starts_with("__rdb_") || gone.iter().any(|g| g.eq_ignore_ascii_case(&table)) {
            continue;
        }
        let Some(view) = database.schema_view(&table) else {
            continue;
        };
        let schema = view.schema();
        for d in schema.defaults.iter().filter(|d| !d.is_deleted) {
            if !schema.fields.iter().any(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(&d.column)) {
                continue;
            }
            if let Some(renamed) = sequence_catalog::default_renamed(&d.expression, from, to) {
                out.push(DefaultReading {
                    table: table.clone(),
                    column: d.column.clone(),
                    renamed,
                    special: schema.special.is_special(),
                });
            }
        }
    }
    out
}

/// Renames the sequence `name`, which `defaults` read, to what `def` calls
/// it: all of it or none, in `tx`.
async fn rename_with_defaults(
    database: &Arc<Database>,
    state: &mut SessionState,
    name: &str,
    def: &SequenceDef,
    defaults: &[DefaultReading],
    tx: TxId,
) -> io::Result<Result<(), (&'static str, String)>> {
    if let Err(e) = rename_row(database, name, def, tx).await {
        return Ok(Err((sqlstate_for(&e), e)));
    }
    // The defaults last: by then the new name is a sequence, and with the
    // rights the old one had.
    for d in defaults {
        let sql = format!(
            "ALTER TABLE {} ALTER COLUMN {} SET DEFAULT {}",
            crate::core::rql::views::quote_ident(&d.table),
            crate::core::rql::views::quote_ident(&d.column),
            d.renamed.as_deref().unwrap_or_default()
        );
        if let Err(e) = super::view_statements::run_resolved_ddl(database, state, &sql).await? {
            // (A wait that ended, or a conflict, is itself: a client retries.)
            let code = sqlstate_for(&e);
            if matches!(code, "40001" | "40P01" | "55P03") || code.starts_with("57") {
                return Ok(Err((code, e)));
            }
            return Ok(Err((
                "2BP01",
                format!(
                    "cannot rename sequence {name} because other objects depend on it: default value for column {} of \
                     table {} depends on sequence {name} and could not be changed: {e}",
                    d.column, d.table
                ),
            )));
        }
    }
    if !defaults.is_empty() {
        database.block_moved_default(database.transactions.top_level(tx));
    }
    // One made meanwhile, or not changed after all.
    if let Some(d) = defaults_now(database, name, &def.name, &dropped_in_block(database, Some(tx))).first() {
        return Ok(Err((
            "2BP01",
            format!(
                "cannot rename sequence {name} because other objects depend on it: default value for column {} of table \
                 {} depends on sequence {name}",
                d.column, d.table
            ),
        )));
    }
    Ok(Ok(()))
}

/// The row, the counter and the rights of the sequence `name` under the name
/// `def` has, in `tx`.
async fn rename_row(database: &Arc<Database>, name: &str, def: &SequenceDef, tx: TxId) -> Result<(), String> {
    use crate::core::rql::privileges::{self, AclRow};
    // One that `ADD COLUMN ... SERIAL` made is its table's owner's by its name
    // ([`table_of_serial`]), which it loses here.
    let rows = privileges::load_shared(database, Some(tx)).await?;
    let owner = match table_of_serial(database, &rows, name, Some(tx)).await {
        Some(table) => privileges::owner_of(&rows, &table).map(str::to_string),
        None => None,
    };
    sequence_catalog::replace(database, Some(name), def, false, tx).await?;
    // Its owner and grants go with its name: left behind, it was nobody's.
    Box::pin(privileges::rename(database, name, &def.name, Some(tx))).await?;
    if let Some(owner) = owner
        && privileges::owner_of(&rows, name) != Some(owner.as_str())
    {
        privileges::forget_owner(database, &def.name, Some(tx)).await?;
        let row = AclRow {
            relation: def.name.clone(),
            grantee: owner.clone(),
            privilege: "OWNER".to_string(),
            grantor: owner,
            grantable: false,
        };
        privileges::put(database, &row, Some(tx)).await?;
    }
    Ok(())
}

/// Before a statement runs: sequences read into memory, every sequence its
/// calls name checked to exist (42P01, as PostgreSQL's `regclass` input
/// refuses one), and `pg_get_serial_sequence(…)` answered. `Ok(None)` when
/// the statement is unchanged.
pub(super) async fn prepare_statement(
    database: &Arc<Database>,
    tx: Option<TxId>,
    stmt: &str,
    role: Option<&str>,
) -> Result<Option<String>, (&'static str, String)> {
    if database.has_table(sequence_catalog::SEQUENCE_TABLE) {
        sequence_catalog::ensure_loaded(database).await.map_err(|e| (sqlstate_for(&e), e))?;
    }
    // One another transaction is changing: its end decides what is there.
    if sequence::any_changed() {
        for name in sequence_catalog::named_in(stmt) {
            Box::pin(sequence_catalog::wait_until_free(database, &name, tx)).await.map_err(|e| (sqlstate_for(&e), e))?;
        }
    }
    // A sequence read as a relation (`SELECT last_value FROM s`), as its row.
    match sequence_catalog::relations_as_rows(database, stmt)? {
        Some((rows, read)) => {
            if let Some(role) = role {
                let asked = read.iter().map(|name| ("select", name.clone())).collect();
                let denied = denied_calls(database, tx, asked, role).await?;
                if let Some(name) = read.into_iter().find(|name| denied.contains(&("select", name.clone()))) {
                    return Err(("42501", format!("permission denied for sequence {name}")));
                }
            }
            Ok(Some(prepare_calls(database, tx, &rows, role).await?.unwrap_or(rows)))
        }
        None => prepare_calls(database, tx, stmt, role).await,
    }
}

/// Whose rights the sequence calls of a statement of this session are held to
/// where they run (`sequence_rights`): the role's, as `prepare_calls` asks
/// about those the statement names, and for a step of another statement who
/// that one's are. A statement of a body is none of the one around it
/// ([`body_scope`]).
pub(super) fn asked_of(database: &Arc<Database>, state: &SessionState) -> Option<std::sync::Arc<Asked>> {
    if state.principal.may_administer() {
        return None;
    }
    let role = state.principal.name.as_str();
    match sequence::session::asked().filter(|around| around.role() == role) {
        Some(around) if !around.is_around_a_body() => Some(around),
        around if around.is_some() || state.role_rights() => {
            let own = state.own_tables.iter().cloned().chain(state.temp_tables.iter().map(|t| t.real.clone()));
            Some(Asked::of(database, role, own.collect()))
        }
        _ => None,
    }
}

/// The scope a body's statements run in, once the session is who the body
/// runs as: each is asked about by itself (`Asked::around_a_body`).
pub(super) fn body_scope(database: &Arc<Database>, state: &SessionState) -> sequence::session::Scope {
    sequence::session::Scope {
        database: database.id,
        values: state.sequence_values.clone(),
        read_only: read_only(state),
        computed: Default::default(),
        asker: None,
        asked: asked_of(database, state).map(|asked| asked.around_a_body()),
    }
}

/// Before `stmt` runs: the privileges the sequence functions in it are judged
/// by ([`asked_of`]). One it has no word of is not called.
pub(super) async fn read_rights(database: &Arc<Database>, tx: Option<TxId>, asked: Option<&Asked>, stmt: &str) {
    use crate::core::rql::privileges;
    let has = |needle: &[u8]| crate::core::sql_scan::contains_ignore_ascii_case(stmt, needle);
    let Some(asked) = asked else {
        return;
    };
    if !(has(b"nextval") || has(b"currval") || has(b"setval")) {
        // A column's default may call one all the same. It is judged by the
        // cached rows (`Asked::may`): read here while there are none, as
        // after a GRANT of this block.
        if privileges::cached(database).is_none()
            && (has(b"INSERT") || has(b"COPY") || has(b"UPDATE") || has(b"MERGE"))
            && let Ok(rows) = privileges::load_shared(database, tx).await
        {
            asked.read(rows, Vec::new());
        }
        return;
    }
    // (None read is every call refused.)
    let Ok(rows) = privileges::load_shared(database, tx).await else {
        return;
    };
    // The sequences that have an owner and are a column's of a table all the
    // same: those of any name when a call computes its.
    let mut serials = Vec::new();
    let named = sequence_catalog::calls_in(stmt);
    let any = sequence_catalog::computes_a_name(stmt);
    if any || named.iter().any(|(func, name)| !sequence_rights::allowed(&rows, asked.role(), func, name, Vec::new)) {
        for (name, table, column) in sequence_catalog::implicit_sequences(database) {
            if (any || named.iter().any(|(_, n)| *n == name))
                && privileges::owner_of(&rows, &name).is_some()
                && sequence::sequence_name(&table, &column) == name
                && made_with(database, &rows, &name, &table, tx).await
            {
                serials.push((name, table));
            }
        }
    }
    asked.read(rows, serials);
}

/// The refusal when who makes the declaration `stmt` has no right to a
/// sequence that a default or another expression it keeps takes values from
/// (`sequence_rights::Asked::declared`), in the body of a function it calls
/// too; `None` for any other statement.
pub(super) async fn declared_refusal(database: &Arc<Database>, tx: Option<TxId>, stmt: &str) -> Option<(&'static str, String)> {
    use crate::core::rql::{functions, lock_set};
    let asked = sequence::session::asked()?;
    // (A `CREATE TABLE … AS` runs its query, and keeps none.)
    if !lock_set::is_declaration(stmt) || lock_set::declared_queries(stmt).1 {
        return None;
    }
    // (An error of the functions' is the statement's when it writes them out.)
    let inlined = functions::inline_as_owners(database, stmt, tx, Some(asked.role()), Some(&asked), &[asked.role().to_string()]).await.ok().flatten();
    let text = inlined.as_deref().unwrap_or(stmt);
    read_rights(database, tx, Some(&asked), text).await;
    asked.declared(text).err().map(|e| ("42501", e))
}

/// The table whose column `ADD COLUMN … SERIAL` made sequence `name` for:
/// the column reads it, and it has the name such a one is given. It is a
/// sequence of its own in the catalogue, with no owner, and at the next start
/// the database's owner is given it as any relation without one
/// (`privileges::assign_owners`). `None` for one that is another role's
/// (`privileges::APART`), or that the tables of two roles have the name of.
pub(super) async fn table_of_serial(
    database: &Arc<Database>,
    rows: &[crate::core::rql::privileges::AclRow],
    name: &str,
    tx: Option<TxId>,
) -> Option<String> {
    let mut found: Option<String> = None;
    for (sequence, table, column) in sequence_catalog::implicit_sequences(database) {
        if sequence != name || sequence::sequence_name(&table, &column) != name || !made_with(database, rows, name, &table, tx).await {
            continue;
        }
        let owner = |table: &str| crate::core::rql::privileges::owner_of(rows, table);
        if found.as_ref().is_some_and(|other| owner(other) != owner(&table)) {
            return None;
        }
        found.get_or_insert(table);
    }
    found
}

/// [`table_of_serial`] for a sequence that has the name of one of a column of
/// `table`, which reads it.
async fn made_with(
    database: &Arc<Database>,
    rows: &[crate::core::rql::privileges::AclRow],
    name: &str,
    table: &str,
    tx: Option<TxId>,
) -> bool {
    use crate::core::rql::privileges::{is_apart, owner_of};
    match owner_of(rows, name) {
        None => true,
        Some(owner) if owner_of(rows, table) == Some(owner) => true,
        Some(_) if is_apart(rows, name) => false,
        Some(owner) => crate::auth::lookup_role_in(database, owner, tx).await.is_none_or(|role| role.is_superuser),
    }
}

/// Before a table's `DROP`, or an `ALTER` that renames it or drops or renames
/// columns of it, or changes their defaults, runs: the sequences `ADD COLUMN …
/// SERIAL` made for them stay behind (a renamed table's default reads one of
/// its new name), and stay the table's owner's to alter and drop
/// (`privileges::LEFT`).
pub(super) async fn leave_sequences(
    database: &Arc<Database>,
    tx: Option<TxId>,
    stmt: &str,
    ddl: &crate::core::rql::views::TableDdl,
) -> Result<(), String> {
    use crate::core::rql::privileges::{self, AclRow, LEFT};
    use crate::core::rql::views::TableDdl;
    if !database.has_table(sequence_catalog::SEQUENCE_TABLE) || !database.has_table(privileges::ACL_TABLE) {
        return Ok(());
    }
    // Every column of these tables, or the one table's columns named.
    let (tables, columns): (&[String], Option<Vec<String>>) = match ddl {
        TableDdl::Drop { names, .. } => (names.as_slice(), None),
        TableDdl::Alter { name, rename_to: Some(_) } => (std::slice::from_ref(name), None),
        TableDdl::Alter { name, .. } => {
            let columns = privilege_statements::columns_letting_go(stmt);
            if columns.is_empty() {
                return Ok(());
            }
            (std::slice::from_ref(name), Some(columns))
        }
        TableDdl::Create { .. } => return Ok(()),
    };
    let mut sequences: Vec<String> = sequence_catalog::implicit_sequences(database)
        .into_iter()
        .filter(|(_, t, c)| {
            tables.iter().any(|n| n.eq_ignore_ascii_case(t))
                && columns.as_ref().is_none_or(|named| named.iter().any(|d| d.eq_ignore_ascii_case(c)))
        })
        .map(|(s, _, _)| s)
        .collect();
    if sequences.is_empty() {
        return Ok(());
    }
    sequences.sort();
    sequences.dedup();
    let rows = privileges::load_shared(database, tx).await?;
    for def in sequence_catalog::load(database, Some(&sequences), tx).await? {
        let Some(table) = table_of_serial(database, &rows, &def.name, tx).await else {
            continue;
        };
        let Some(owner) = privileges::owner_of(&rows, &table) else {
            continue;
        };
        if !tables.iter().any(|n| n.eq_ignore_ascii_case(&table)) || privileges::owner_of(&rows, &def.name) == Some(owner) {
            continue;
        }
        // (Not an earlier owner's of the table any more.)
        let earlier = privileges::left_rows(&rows, owner, |r| r.relation == def.name);
        privileges::hand_over_left(database, earlier, owner, tx).await?;
        let left = AclRow {
            relation: def.name,
            grantee: owner.to_string(),
            privilege: LEFT.to_string(),
            grantor: privileges::left_by(&table),
            grantable: false,
        };
        privileges::put(database, &left, tx).await?;
    }
    Ok(())
}

/// The refusal when `role` may not make the sequence calls `stmt` makes
/// (R2), as PostgreSQL checks them ([`sequence_catalog::allowed`]).
async fn sequence_refusal(database: &Arc<Database>, tx: Option<TxId>, stmt: &str, role: &str) -> Option<(&'static str, String)> {
    let calls = sequence_catalog::calls_in(stmt);
    if calls.is_empty() {
        return None;
    }
    let asked = calls.clone();
    match denied_calls(database, tx, calls, role).await {
        Ok(denied) => asked
            .into_iter()
            .find(|call| denied.contains(call))
            .map(|(_, name)| ("42501", format!("permission denied for sequence {name}"))),
        Err(refusal) => Some(refusal),
    }
}

/// Those of `calls` (a function, or `select`, and a sequence) that `role` may
/// not make.
async fn denied_calls(
    database: &Arc<Database>,
    tx: Option<TxId>,
    calls: Vec<(&'static str, String)>,
    role: &str,
) -> Result<std::collections::HashSet<(&'static str, String)>, (&'static str, String)> {
    use crate::core::rql::privileges;
    let mut denied = std::collections::HashSet::new();
    let Ok(rows) = privileges::load_shared(database, tx).await else {
        return Err(("42501", "permission denied: the privileges could not be read".to_string()));
    };
    let mut implicit = if calls.is_empty() { Vec::new() } else { sequence_catalog::implicit_sequences(database) };
    for (func, name) in calls {
        if let Some((table, column)) = sequence_catalog::temporary_counter(database, &name) {
            implicit.push((name.clone(), table, column));
        }
        // (One `ADD COLUMN … SERIAL` made is a column's too, and read with it.)
        let read_with_its_table = func == "select"
            && sequence::explicit(database.id, &name).is_some()
            && table_of_serial(database, &rows, &name, tx).await.is_some_and(|table| privileges::allows(&rows, role, &table, "SELECT"));
        if !read_with_its_table && !sequence_catalog::allowed(database, &rows, role, func, &name, &implicit) {
            denied.insert((func, name));
        }
    }
    Ok(denied)
}

/// [`prepare_statement`] for the calls a statement makes.
async fn prepare_calls(
    database: &Arc<Database>,
    tx: Option<TxId>,
    stmt: &str,
    role: Option<&str>,
) -> Result<Option<String>, (&'static str, String)> {
    let lower_has = |needle: &[u8]| crate::core::sql_scan::contains_ignore_ascii_case(stmt, needle);
    // (`nextval  ('s')`, with more between the two, is a call as well.)
    let calls = || (lower_has(b"tval") || lower_has(b"currval")) && !sequence_catalog::call_arguments(stmt).is_empty();
    if !(lower_has(b"val(") || lower_has(b"val (") || lower_has(b"pg_get_serial_sequence") || calls()) {
        return Ok(None);
    }
    // Answered first: `setval(pg_get_serial_sequence('t', 'id'), …)` names
    // the sequence it is given.
    let given = if lower_has(b"pg_get_serial_sequence") {
        let explicit = sequence_catalog::load(database, None, tx).await.unwrap_or_default();
        Some(fold_serial_sequence(database, &explicit, stmt)?)
    } else {
        None
    };
    let stmt = given.as_deref().unwrap_or(stmt);
    for name in sequence_catalog::named_in(stmt) {
        if !sequence_catalog::exists(database, &name, tx).await {
            return Err(("42P01", format!("relation \"{name}\" does not exist")));
        }
    }
    if let Some(role) = role
        && let Some(refusal) = sequence_refusal(database, tx, stmt, role).await
    {
        return Err(refusal);
    }
    // Nor on a member that follows, before it takes one: it knows what its
    // leader has given out from the rows alone, and one of its own values
    // would be the next leader's too. (A call this does not see is refused as
    // it takes the value: `sequence::session::took`.)
    #[cfg(feature = "sharding_raft")]
    if sequence::signs() & sequence::ELSEWHERE != 0
        && sequence_catalog::call_arguments(stmt).iter().any(|(func, _)| *func != "currval")
    {
        crate::core::shard::raft_apply::hands_out_values().map_err(|e| (sqlstate_for(&e), e))?;
    }
    // A rolled back RESTART IDENTITY's counter goes back before the call, or
    // the next insert would undo a `setval`.
    crate::core::rql::executor::settle_restarts(database);
    for (func, name) in sequence_catalog::calls_in(stmt) {
        if func != "currval" {
            crate::core::rql::executor::ready_sequence(database, &name, tx).await.map_err(|e| (sqlstate_for(&e), e))?;
        }
        // The statement may commit the value in a row.
        if func == "nextval" && sequence::is_used_up(database.id, &name) {
            let reserved = Box::pin(sequence_catalog::reserve_next(database, std::slice::from_ref(&name))).await;
            reserved.map_err(|e| (sqlstate_for(&e), e))?;
        }
    }
    // `'s'::regclass`, as pg_dump and ORMs write a sequence argument: the
    // name it reads is the text's (`sequence::sequence_name_of`).
    let mut stripped = strip_regclass_casts(stmt);
    if let Some(text) = strip_computed_regclass(stripped.as_deref().unwrap_or(stmt)) {
        stripped = Some(text);
    }
    // A name only the row holds: every sequence it can be is made ready, and
    // those the role may not call are noted (`sequence::session::may_call`).
    let computed = sequence_catalog::computes_a_name(stmt);
    let mut denied = std::collections::HashSet::new();
    if computed {
        let mut names: Vec<String> = sequence::explicit_all(database.id).into_iter().map(|(name, _)| name).collect();
        let owned = names.len();
        names.extend(sequence_catalog::owned_sequences(database).into_iter().map(|(name, _, _)| name));
        if sequence::any_changed() {
            for name in &names {
                Box::pin(sequence_catalog::wait_until_free(database, name, tx)).await.map_err(|e| (sqlstate_for(&e), e))?;
            }
        }
        for name in &names[owned..] {
            crate::core::rql::executor::ready_sequence(database, name, tx).await.map_err(|e| (sqlstate_for(&e), e))?;
        }
        // (Where the call itself asks, it knows whose it is: one in a function
        // that runs as its owner is not this role's.)
        if let Some(role) = role
            && sequence::session::asked().is_none()
        {
            let calls = names
                .into_iter()
                .flat_map(|name| ["nextval", "currval", "setval"].map(|func| (func, name.clone())))
                .collect();
            denied = denied_calls(database, tx, calls, role).await?;
        }
    }
    sequence::session::note_computed(computed.then_some(denied));
    Ok(stripped.or(given))
}

/// `stmt` with every `::regclass` that follows a string literal taken out;
/// `None` when it has none. Outside literals only.
fn strip_regclass_casts(stmt: &str) -> Option<String> {
    if !crate::core::sql_scan::contains_ignore_ascii_case(stmt, b"::regclass") {
        return None;
    }
    let bytes = stmt.as_bytes();
    let mut out = String::with_capacity(stmt.len());
    let mut i = 0;
    let mut copied = 0;
    while i < bytes.len() {
        if bytes[i] == b'\'' {
            let end = crate::core::sql_scan::string_literal_end(bytes, i, false);
            let tail = &stmt[end..];
            let cast = "::regclass";
            if tail.len() >= cast.len()
                && tail.as_bytes()[..cast.len()].eq_ignore_ascii_case(cast.as_bytes())
                && tail.as_bytes().get(cast.len()).is_none_or(|b| !(b.is_ascii_alphanumeric() || *b == b'_'))
            {
                out.push_str(&stmt[copied..end]);
                copied = end + cast.len();
                i = copied;
                continue;
            }
            i = end.max(i + 1);
            continue;
        }
        i += 1;
    }
    out.push_str(&stmt[copied..]);
    Some(out)
}

/// `stmt` with the `::regclass` that ends a sequence call's computed argument
/// (`nextval(n::regclass)`) taken out, as after a literal; `None` when none
/// has one.
fn strip_computed_regclass(stmt: &str) -> Option<String> {
    let cast = "::regclass";
    if !crate::core::sql_scan::contains_ignore_ascii_case(stmt, cast.as_bytes()) {
        return None;
    }
    let mut ends: Vec<usize> = sequence_catalog::call_arguments(stmt)
        .into_iter()
        .filter(|(_, argument)| {
            let text = stmt[argument.clone()].as_bytes();
            text.len() > cast.len() && text[text.len() - cast.len()..].eq_ignore_ascii_case(cast.as_bytes())
        })
        .map(|(_, argument)| argument.end)
        .collect();
    if ends.is_empty() {
        return None;
    }
    ends.sort_unstable_by_key(|end| std::cmp::Reverse(*end));
    ends.dedup();
    let mut text = stmt.to_string();
    for end in ends {
        text.replace_range(end - cast.len()..end, "");
    }
    Some(text)
}

/// `pg_get_serial_sequence('table', 'column')` as the literal it answers:
/// the sequence the column's default reads (`'public.t_id_seq'`), or one
/// `OWNED BY` it, or NULL. A table or a column that is not there is refused.
fn fold_serial_sequence(database: &Database, explicit: &[SequenceDef], stmt: &str) -> Result<String, (&'static str, String)> {
    let lower = stmt.to_ascii_lowercase();
    let mut out = String::with_capacity(stmt.len());
    let mut cursor = 0;
    let mut from = 0;
    while let Some(at) = lower[from..].find("pg_get_serial_sequence").map(|a| a + from) {
        from = at + "pg_get_serial_sequence".len();
        let Some(open) = lower[from..].find('(').map(|o| o + from) else {
            break;
        };
        if !lower[from..open].trim().is_empty() {
            continue;
        }
        let Some(close) = crate::core::sql_scan::matching_close(stmt, open) else {
            break;
        };
        let raw: Vec<String> =
            crate::core::sql_scan::split_top_level(&stmt[open + 1..close], b',').into_iter().map(|a| a.trim().to_string()).collect();
        // Arguments read from a row (Directus's schema reader:
        // `pg_get_serial_sequence(att.attrelid::regclass::text, att.attname)`):
        // a CASE over every serial column, as the call answers for each.
        // Folded as if they were names, every row was NULL.
        if raw.len() == 2 && raw.iter().any(|a| !a.starts_with('\'')) {
            let mut pairs: Vec<(String, String, String)> = sequence_catalog::owned_sequences(database);
            for d in explicit {
                if let Some((t, c)) = d.owned_by.split_once('.') {
                    pairs.push((d.name.clone(), t.to_string(), c.to_string()));
                }
            }
            let lit = |v: &str| format!("'{}'", v.replace('\'', "''"));
            use crate::core::rql::reg_casts::regclass_text;
            let case = if pairs.is_empty() {
                "CAST(NULL AS text)".to_string()
            } else {
                let mut case = "(CASE".to_string();
                for (seq, t, c) in &pairs {
                    case.push_str(&format!(
                        " WHEN lower(({})::text) IN ({}, {}) AND lower(({})::text) = {} THEN {}",
                        raw[0],
                        lit(&regclass_text(t).to_lowercase()),
                        lit(&format!("public.{}", regclass_text(t).to_lowercase())),
                        raw[1],
                        lit(&crate::core::sql_scan::shown_spaces(&c.to_lowercase())),
                        lit(&format!("public.{}", regclass_text(seq)))
                    ));
                }
                case.push_str(" END)");
                case
            };
            out.push_str(&stmt[cursor..at]);
            out.push_str(&case);
            cursor = close + 1;
            from = cursor;
            continue;
        }
        let args: Vec<String> = raw
            .iter()
            .map(|a| {
                let a = a.split("::").next().unwrap_or(a).trim();
                a.trim_matches('\'').replace("''", "'")
            })
            .collect();
        let [table, column] = args.as_slice() else {
            continue;
        };
        let table = sequence::sequence_name_of(table);
        // The column is a name as it is, not one to be read: `'i.d'`.
        let column = match column.starts_with('"') {
            true => sequence::sequence_name_of(column),
            false => crate::core::sql_scan::stored_identifier(column.trim()).into_owned(),
        };
        // A table from 1.2.9 or older may hold its punctuation as written.
        let same = |a: &str, b: &str| {
            a.eq_ignore_ascii_case(b) || crate::core::sql_scan::same_stored_name(&a.to_ascii_lowercase(), &b.to_ascii_lowercase())
        };
        let answer = sequence_catalog::owned_sequences(database)
            .into_iter()
            .find(|(_, t, c)| same(t, &table) && same(c, &column))
            .map(|(s, _, _)| s)
            .or_else(|| {
                explicit
                    .iter()
                    .find(|d| same(&d.owned_by, &format!("{table}.{column}")))
                    .map(|d| d.name.clone())
            });
        if answer.is_none() && !crate::core::rql::catalog_views::is_catalog_view(&table) && !database.views.contains(&table) {
            let shown = crate::core::sql_scan::shown_spaces;
            let Some(kept) = database.relation_names().into_iter().find(|t| same(t, &table)) else {
                if explicit.iter().any(|d| same(&d.name, &table)) {
                    return Err(("42703", format!("column \"{}\" of relation \"{}\" does not exist", shown(&column), shown(&table))));
                }
                return Err(("42P01", format!("relation \"{}\" does not exist", shown(&table))));
            };
            let there = database.schema_view(&kept).is_none_or(|view| {
                let hidden = ["ctid", "xmin", "xmax", "cmin", "cmax", "tableoid"].contains(&column.as_str());
                hidden || view.schema().fields.iter().any(|f| !f.is_deleted && same(&f.name, &column))
            });
            if !there {
                return Err(("42703", format!("column \"{}\" of relation \"{}\" does not exist", shown(&column), shown(&table))));
            }
        }
        out.push_str(&stmt[cursor..at]);
        match answer {
            Some(seq) => {
                let seq = crate::core::rql::reg_casts::regclass_text(&seq);
                out.push_str(&format!("'public.{}'", seq.replace('\'', "''")))
            }
            None => out.push_str("NULL"),
        }
        // The column is named for the function, as PostgreSQL's is.
        if crate::core::sql_scan::whole_select_item(stmt, at, close + 1) {
            out.push_str(" AS pg_get_serial_sequence");
        }
        cursor = close + 1;
        from = cursor;
    }
    out.push_str(&stmt[cursor..]);
    Ok(out)
}

/// Table DDL that bears on sequences: a table may not take a sequence's
/// name (42P07), nor `DROP TABLE` drop one. `Ok(true)` when the statement was
/// answered here.
pub(super) async fn guard_table_ddl<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    stmt: &str,
    ddl: &crate::core::rql::views::TableDdl,
) -> io::Result<bool>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    use crate::core::rql::views::TableDdl;
    let tx = state.current_tx();
    match ddl {
        TableDdl::Create { name, if_not_exists } => {
            let taken = matches!(sequence_catalog::load(database, Some(&[name.clone()]), tx).await, Ok(v) if !v.is_empty());
            if !taken {
                return Ok(false);
            }
            if *if_not_exists {
                crate::core::notice::push("NOTICE", "42P07", format!("relation \"{name}\" already exists, skipping"));
                send_command_complete(stream, "CREATE TABLE").await?;
            } else {
                fail_statement(state, stream, "42P07", &format!("relation \"{name}\" already exists")).await?;
            }
            Ok(true)
        }
        TableDdl::Drop { names, .. } => {
            let all = sequence_catalog::load(database, None, tx).await.unwrap_or_default();
            if let Some(seq) = all.iter().find(|d| names.contains(&d.name)) {
                fail_statement(
                    state,
                    stream,
                    "42809",
                    &format!("\"{}\" is not a table (HINT: Use DROP SEQUENCE to remove a sequence.)", seq.name),
                )
                .await?;
                return Ok(true);
            }
            // (Its own go with it once it is gone: `owned_follow`.)
            let _ = stmt;
            Ok(false)
        }
        TableDdl::Alter { .. } => Ok(false),
    }
}
