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
async fn relation_taken(database: &Arc<Database>, name: &str, tx: Option<TxId>) -> bool {
    database.has_table(name)
        || matches!(crate::core::rql::views::lookup(database, name, tx).await, Ok(Some(_)))
        || matches!(sequence_catalog::load(database, Some(&[name.to_string()]), tx).await, Ok(v) if !v.is_empty())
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
        None => crate::core::rql::lexer_alter::serial_add_column(stmt)
            .and_then(|(create, _)| create.rsplit(' ').next().map(str::to_string))
            .into_iter()
            .collect(),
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

pub(super) async fn handle_sequence_statement<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    parsed: Result<SequenceStatement, sequence_catalog::Refusal>,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let statement = match parsed {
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
    if let Err(e) = sequence_catalog::ensure_loaded(database).await {
        return fail_statement(state, stream, "XX000", &e).await;
    }
    let tx = state.current_tx();
    sequence_catalog::settle(database);
    match statement {
        SequenceStatement::Create { name, if_not_exists, options } => {
            if relation_taken(database, &name, tx).await
                || sequence_catalog::implicit_sequences(database).iter().any(|(s, _, _)| *s == name)
            {
                if if_not_exists {
                    crate::core::notice::push("NOTICE", "42P07", format!("relation \"{name}\" already exists, skipping"));
                    return send_command_complete(stream, verb).await;
                }
                return fail_statement(state, stream, "42P07", &format!("relation \"{name}\" already exists")).await;
            }
            let def = match sequence_catalog::definition_of(&name, &options) {
                Ok(def) => def,
                Err((code, message)) => return fail_statement(state, stream, code, &message).await,
            };
            sequence_catalog::mark(database, &name, tx).await;
            if let Err(e) = sequence_catalog::store(database, &def, None, tx).await {
                return fail_statement(state, stream, sqlstate_for(&e), &e).await;
            }
            sequence_catalog::changing(database, &name, tx);
            sequence_catalog::register(database, &def);
            send_command_complete(stream, verb).await
        }
        SequenceStatement::Alter { name, if_exists, options, rename_to } => {
            let found = sequence_catalog::load(database, Some(&[name.clone()]), tx).await.unwrap_or_default();
            let Some(mut def) = found.into_iter().next() else {
                if if_exists {
                    crate::core::notice::push("NOTICE", "00000", format!("relation \"{name}\" does not exist, skipping"));
                    return send_command_complete(stream, verb).await;
                }
                return fail_statement(state, stream, "42P01", &format!("relation \"{name}\" does not exist")).await;
            };
            // The counter as it stands, not as the row last wrote it ahead.
            if let Some(live) = sequence::explicit(database.id, &name) {
                def.last_value = live.last.load(std::sync::atomic::Ordering::SeqCst);
                def.is_called = live.called.load(std::sync::atomic::Ordering::SeqCst);
            }
            if let Some(to) = &rename_to {
                if relation_taken(database, to, tx).await {
                    return fail_statement(state, stream, "42P07", &format!("relation \"{to}\" already exists")).await;
                }
                def.name = to.clone();
            }
            if let Err((code, message)) = sequence_catalog::apply(&mut def, &options, false) {
                return fail_statement(state, stream, code, &message).await;
            }
            if rename_to.is_some() {
                match Box::pin(defaults_reading(database, state, &name, &def.name)).await {
                    Ok(defaults) if defaults.is_empty() => {}
                    Ok(defaults) => {
                        let renamed = Box::pin(rename_with_defaults(database, state, &name, &def, &defaults)).await?;
                        return match renamed {
                            Ok(()) => send_command_complete(stream, verb).await,
                            Err((code, message)) => fail_statement(state, stream, code, &message).await,
                        };
                    }
                    Err((code, message)) => return fail_statement(state, stream, code, &message).await,
                }
            }
            sequence_catalog::mark(database, &name, tx).await;
            if rename_to.is_some() {
                sequence_catalog::mark(database, &def.name, tx).await;
            }
            if let Err(e) = sequence_catalog::store(database, &def, Some(&name), tx).await {
                return fail_statement(state, stream, sqlstate_for(&e), &e).await;
            }
            if rename_to.is_some() {
                sequence_catalog::changing(database, &def.name, tx);
                sequence_catalog::rename(database, &name, &def, tx);
            } else {
                sequence_catalog::changing(database, &name, tx);
                // (Values drawn while the row was written, or waited for.)
                if options.restart.is_none()
                    && let Some(live) = sequence::explicit(database.id, &name)
                {
                    def.last_value = live.last.load(std::sync::atomic::Ordering::SeqCst);
                    def.is_called = live.called.load(std::sync::atomic::Ordering::SeqCst);
                }
                sequence_catalog::register(database, &def);
                if options.restart.is_none() {
                    sequence_catalog::went_on(database, &name, tx);
                }
            }
            // Its owner and grants follow it.
            if rename_to.is_some()
                && let Err(e) = crate::core::rql::privileges::rename(database, &name, &def.name, tx).await
            {
                return fail_statement(state, stream, sqlstate_for(&e), &e).await;
            }
            send_command_complete(stream, verb).await
        }
        SequenceStatement::Drop { names, if_exists, cascade } => {
            let found = sequence_catalog::load(database, Some(&names), tx).await.unwrap_or_default();
            // (Not a table this block has dropped, which is there until COMMIT.)
            let gone = dropped_in_block(database, tx);
            let mut readers = sequence_catalog::implicit_sequences(database);
            readers.retain(|(_, t, _)| !gone.iter().any(|g| g.eq_ignore_ascii_case(t)));
            for name in &names {
                if !found.iter().any(|d| d.name == *name) {
                    if if_exists {
                        crate::core::notice::push("NOTICE", "00000", format!("sequence \"{name}\" does not exist, skipping"));
                        continue;
                    }
                    if database.has_table(name) {
                        return fail_statement(state, stream, "42809", &format!("\"{name}\" is not a sequence")).await;
                    }
                    return fail_statement(state, stream, "42P01", &format!("sequence \"{name}\" does not exist")).await;
                }
                // A column default reads it: PostgreSQL's dependency.
                let users: Vec<&(String, String, String)> = readers.iter().filter(|(s, _, _)| s == name).collect();
                if let Some((_, table, column)) = users.first() {
                    if !cascade {
                        return fail_statement(
                            state,
                            stream,
                            "2BP01",
                            &format!(
                                "cannot drop sequence {name} because other objects depend on it: default value for \
                                 column {column} of table {table} depends on sequence {name} (use DROP ... CASCADE \
                                 to drop the dependent objects too)"
                            ),
                        )
                        .await;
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
                        if let Err(e) = super::view_statements::run_internal_ddl(database, state, &sql).await? {
                            return refuse_message(&mut state.error_in_batch, stream, sqlstate_for(&e), &e).await;
                        }
                    }
                }
                sequence_catalog::mark(database, name, tx).await;
                if let Err(e) = sequence_catalog::remove(database, name, tx).await {
                    return fail_statement(state, stream, sqlstate_for(&e), &e).await;
                }
                sequence_catalog::dropped(database, name, tx);
                if let Err(e) = crate::core::rql::privileges::forget_relation(database, name, tx).await {
                    return fail_statement(state, stream, sqlstate_for(&e), &e).await;
                }
            }
            send_command_complete(stream, verb).await
        }
    }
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
/// it. All of it or none: outside a block it runs in one of its own, as a
/// type's change does (`type_statements::change`).
async fn rename_with_defaults(
    database: &Arc<Database>,
    state: &mut SessionState,
    name: &str,
    def: &SequenceDef,
    defaults: &[DefaultReading],
) -> io::Result<Result<(), (&'static str, String)>> {
    let own_block = state.transaction.is_none();
    if own_block {
        open_implicit_block(database, state);
    }
    let outcome = rename_in_block(database, state, name, def, defaults).await?;
    if own_block && let Some(t) = state.transaction.take() {
        state.end_block_settings(&t);
        if outcome.is_err() || t.failed {
            database.block_ddl_abort(t.id).await;
            t.abort_unless_aborted(database);
            t.owner.release();
            state.advisory.end_block();
        } else if let Err(refusal) = commit_block(database, state, t).await {
            return Ok(Err(refusal));
        }
    }
    Ok(outcome)
}

/// [`rename_with_defaults`] in the block there is.
async fn rename_in_block(
    database: &Arc<Database>,
    state: &mut SessionState,
    name: &str,
    def: &SequenceDef,
    defaults: &[DefaultReading],
) -> io::Result<Result<(), (&'static str, String)>> {
    let tx = state.current_tx();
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
    if let Some(tx) = tx {
        database.block_moved_default(database.transactions.top_level(tx));
    }
    // One made meanwhile, or not changed after all.
    if let Some(d) = defaults_now(database, name, &def.name, &dropped_in_block(database, tx)).first() {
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
async fn rename_row(database: &Arc<Database>, name: &str, def: &SequenceDef, tx: Option<TxId>) -> Result<(), String> {
    use crate::core::rql::privileges::{self, AclRow};
    // One that `ADD COLUMN ... SERIAL` made is its table's owner's by its name
    // ([`table_of_serial`]), which it loses here.
    let rows = privileges::load_shared(database, tx).await?;
    let owner = match table_of_serial(database, &rows, name, tx).await {
        Some(table) => privileges::owner_of(&rows, &table).map(str::to_string),
        None => None,
    };
    sequence_catalog::mark(database, name, tx).await;
    sequence_catalog::mark(database, &def.name, tx).await;
    sequence_catalog::store(database, def, Some(name), tx).await?;
    sequence_catalog::changing(database, &def.name, tx);
    sequence_catalog::rename(database, name, def, tx);
    privileges::rename(database, name, &def.name, tx).await?;
    if let Some(owner) = owner
        && privileges::owner_of(&rows, name) != Some(owner.as_str())
    {
        privileges::forget_owner(database, &def.name, tx).await?;
        let row = AclRow {
            relation: def.name.clone(),
            grantee: owner.clone(),
            privilege: "OWNER".to_string(),
            grantor: owner,
            grantable: false,
        };
        privileges::put(database, &row, tx).await?;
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
        sequence_catalog::ensure_loaded(database).await.map_err(|e| ("XX000", e))?;
        sequence_catalog::settle(database);
    }
    // A sequence read as a relation (`SELECT last_value FROM s`), as its row.
    match sequence_catalog::relations_as_rows(database, stmt)? {
        Some(rows) => {
            if let Some(refusal) = read_refusal(database, tx, stmt, role).await {
                return Err(refusal);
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

/// The refusal when `role` may not make the sequence calls `stmt` makes
/// ([`sequence_rights::allowed`]).
async fn sequence_refusal(database: &Arc<Database>, tx: Option<TxId>, stmt: &str, role: &str) -> Option<(&'static str, String)> {
    use crate::core::rql::privileges;
    let calls = sequence_catalog::calls_in(stmt);
    if calls.is_empty() {
        return None;
    }
    let Ok(rows) = privileges::load_shared(database, tx).await else {
        return Some(("42501", "permission denied: the privileges could not be read".to_string()));
    };
    let mut implicit = None;
    for (func, name) in calls {
        let tables = || {
            let all = implicit.get_or_insert_with(|| sequence_catalog::implicit_sequences(database));
            sequence_rights::tables_of(all, &name)
        };
        if !sequence_rights::allowed(&sequence_rights::rows_of(database, &rows, &name), role, func, &name, tables) {
            return Some(("42501", format!("permission denied for sequence {name}")));
        }
    }
    None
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

/// The tables the block of `tx` has dropped, which are there until its COMMIT.
pub(super) fn dropped_in_block(database: &Database, tx: Option<TxId>) -> Vec<String> {
    tx.map(|tx| database.block_drops_pending(database.transactions.top_level(tx))).unwrap_or_default()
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

/// The refusal when `role` may not read a sequence `stmt` reads as a
/// relation: SELECT on it, or on its table for a column's.
async fn read_refusal(database: &Arc<Database>, tx: Option<TxId>, stmt: &str, role: Option<&str>) -> Option<(&'static str, String)> {
    use crate::core::rql::privileges;
    let role = role?;
    let Ok(rows) = privileges::load_shared(database, tx).await else {
        return Some(("42501", "permission denied: the privileges could not be read".to_string()));
    };
    let queries = crate::core::rql::views::cte_names(stmt);
    let implicit = sequence_catalog::implicit_sequences(database);
    for r in crate::core::rql::lock_set::relation_references(stmt) {
        if database.has_table(&r.name) || database.views.contains(&r.name) || queries.contains(&r.name.to_ascii_lowercase()) {
            continue;
        }
        if privileges::open_to_all(&rows, &r.name) || crate::core::rql::catalog_views::is_the_catalogues(&stmt[r.span.clone()]) {
            continue;
        }
        let relations = if crate::core::rql::sequence::explicit(database.id, &r.name).is_some() {
            // (One `ADD COLUMN … SERIAL` made is a column's too.)
            if table_of_serial(database, &rows, &r.name, tx)
                .await
                .is_some_and(|table| privileges::allows(&rows, role, &table, "SELECT"))
            {
                continue;
            }
            vec![r.name.clone()]
        } else {
            sequence_rights::tables_of(&implicit, &r.name)
        };
        if !relations.iter().all(|relation| privileges::allows(&rows, role, relation, "SELECT"))
            && !privileges::granted(&rows, role, &r.name, "SELECT")
        {
            return Some(("42501", format!("permission denied for sequence {}", r.name)));
        }
    }
    None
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
    let calls = || (lower_has(b"tval") || lower_has(b"currval")) && !sequence_catalog::calls_in(stmt).is_empty();
    if !(lower_has(b"val(") || lower_has(b"val (") || lower_has(b"pg_get_serial_sequence") || calls()) {
        return Ok(None);
    }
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
    for (func, name) in sequence_catalog::calls_in(stmt) {
        if func != "currval" {
            crate::core::rql::executor::ready_sequence(database, &name, tx).await.map_err(|e| ("XX000", e))?;
        }
    }
    // `'s'::regclass`, as pg_dump and ORMs write a sequence argument: the
    // name it reads is the text's (`sequence::sequence_name_of`).
    let without_regclass = strip_regclass_casts(stmt);
    let stmt = without_regclass.as_deref().unwrap_or(stmt);
    if !lower_has(b"pg_get_serial_sequence") {
        return Ok(without_regclass);
    }
    let explicit = sequence_catalog::load(database, None, tx).await.unwrap_or_default();
    Ok(Some(fold_serial_sequence(database, &explicit, stmt)))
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

/// The name `pg_get_serial_sequence` gives sequence `name`, for `nextval` to
/// read: in double quotes when it has capitals.
fn serial_sequence(name: &str) -> String {
    match name.bytes().any(|b| b.is_ascii_uppercase()) {
        true => format!("public.{}", crate::core::rql::views::quote_ident(name)),
        false => format!("public.{name}"),
    }
}

/// `pg_get_serial_sequence('table', 'column')` as the literal it answers:
/// the sequence the column's default reads (`'public.t_id_seq'`), or one
/// `OWNED BY` it, or NULL.
fn fold_serial_sequence(database: &Database, explicit: &[SequenceDef], stmt: &str) -> String {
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
            let mut pairs: Vec<(String, String, String)> = sequence_catalog::implicit_sequences(database);
            for d in explicit {
                if let Some((t, c)) = d.owned_by.split_once('.') {
                    pairs.push((d.name.clone(), t.to_string(), c.to_string()));
                }
            }
            let lit = |v: &str| format!("'{}'", v.replace('\'', "''"));
            let case = if pairs.is_empty() {
                "CAST(NULL AS text)".to_string()
            } else {
                let mut case = "(CASE".to_string();
                for (seq, t, c) in &pairs {
                    case.push_str(&format!(
                        " WHEN lower(({})::text) IN ({}, {}) AND lower(({})::text) = {} THEN {}",
                        raw[0],
                        lit(&t.to_lowercase()),
                        lit(&format!("public.{}", t.to_lowercase())),
                        raw[1],
                        lit(&c.to_lowercase()),
                        lit(&serial_sequence(seq))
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
        let column = sequence::sequence_name_of(column);
        let answer = sequence_catalog::implicit_sequences(database)
            .into_iter()
            .find(|(_, t, c)| t.eq_ignore_ascii_case(&table) && c.eq_ignore_ascii_case(&column))
            .map(|(s, _, _)| s)
            .or_else(|| {
                explicit
                    .iter()
                    .find(|d| d.owned_by.eq_ignore_ascii_case(&format!("{table}.{column}")))
                    .map(|d| d.name.clone())
            });
        out.push_str(&stmt[cursor..at]);
        match answer {
            Some(seq) => out.push_str(&format!("'{}'", serial_sequence(&seq).replace('\'', "''"))),
            None => out.push_str("NULL"),
        }
        cursor = close + 1;
        from = cursor;
    }
    out.push_str(&stmt[cursor..]);
    out
}

/// Table DDL that bears on sequences: a table may not take a sequence's
/// name (42P07), and `DROP TABLE` takes the sequences `OWNED BY` its columns
/// with it. `Ok(true)` when the statement was answered here.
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
                    &format!("\"{}\" is not a table (use DROP SEQUENCE to remove it)", seq.name),
                )
                .await?;
                return Ok(true);
            }
            // Its `OWNED BY` sequences go with it, in its transaction; the
            // DROP itself goes on as written.
            for def in all.iter().filter(|d| {
                d.owned_by.split('.').next().is_some_and(|t| names.iter().any(|n| n.eq_ignore_ascii_case(t)))
            }) {
                sequence_catalog::mark(database, &def.name, tx).await;
                if let Err(e) = sequence_catalog::remove(database, &def.name, tx).await {
                    fail_statement(state, stream, sqlstate_for(&e), &e).await?;
                    return Ok(true);
                }
                // With its owner and grants, or the next one of the name had them.
                let filter = format!("relation = {}", crate::auth::quote(&def.name));
                if database.has_table(crate::core::rql::privileges::ACL_TABLE)
                    && let Err(e) = crate::core::rql::privileges::delete_where(database, &filter, tx).await
                {
                    fail_statement(state, stream, sqlstate_for(&e), &e).await?;
                    return Ok(true);
                }
            }
            let _ = stmt;
            Ok(false)
        }
        TableDdl::Alter { .. } => Ok(false),
    }
}
