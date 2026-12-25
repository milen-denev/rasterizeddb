//! The sequence statements, answered above the engine
//! (`core::rql::sequence_catalog` keeps the rows, `core::rql::sequence` the
//! counters), and what a statement needs before it may call `nextval`.

use super::*;
use crate::core::rql::sequence;
use crate::core::rql::sequence_catalog::{self, SequenceDef, SequenceStatement};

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

/// The refusal of an `ALTER` or a `DROP` of the sequences `names` by a role
/// that owns not every one of them: they were any role's to change.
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
        .find(|name| !privileges::owns(&rows, &state.principal.name, name) && !privileges::left_to(&rows, &state.principal.name, name))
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
    if let Some((code, _)) = Box::pin(owner_refusal(database, state, &[table.to_string()])).await {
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
            let mut refusal = Box::pin(owner_refusal(database, state, std::slice::from_ref(&name))).await;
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
                if relation_taken(database, to, Some(tx)).await {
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
            if let Err(e) = sequence_catalog::replace(database, Some(&name), &def, options.restart.is_some(), tx).await {
                return failed(e);
            }
            // Its owner and grants go with its name: left behind, it was
            // nobody's.
            if let Some(to) = &rename_to
                && let Err(e) = Box::pin(crate::core::rql::privileges::rename(database, &name, to, Some(tx))).await
            {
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
            if let Some(refusal) = Box::pin(owner_refusal(database, state, &there)).await {
                return Ok(Err(refusal));
            }
            for name in &names {
                let kept = found.iter().any(|d| d.name == *name);
                // A column's counter with no row of its own: its table's owner's.
                let counter = if kept { None } else { sequence_catalog::table_of(&readers, name).map(str::to_string) };
                if let Some(table) = &counter
                    && let Some((code, _)) = Box::pin(owner_refusal(database, state, std::slice::from_ref(table))).await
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
    let filter = format!("relation = {}", crate::auth::quote(name));
    crate::core::rql::privileges::delete_where(database, &filter, Some(tx)).await.map(|_| ())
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
        if !sequence_catalog::allowed(database, &rows, role, func, &name, &implicit) {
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
    if !(lower_has(b"val(") || lower_has(b"val (") || lower_has(b"pg_get_serial_sequence")) {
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
        if let Some(role) = role {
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
