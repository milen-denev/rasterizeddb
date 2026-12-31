//! The view statements and the view guards on table DDL, answered above the
//! engine (`core::rql::views` holds the catalogue and the expansion).

use super::*;
use crate::core::rql::view_settings::{ViewOptions, ViewSettings};
use crate::core::rql::views::{self, TableDdl, ViewDef, ViewKind, ViewStatement};

/// The last `CommandComplete` tag in a run's output, or "" when there is none.
fn last_command_tag(bytes: &[u8]) -> String {
    let mut at = 0;
    let mut tag = String::new();
    while at + 5 <= bytes.len() {
        let kind = bytes[at];
        let len = u32::from_be_bytes([bytes[at + 1], bytes[at + 2], bytes[at + 3], bytes[at + 4]]) as usize;
        let end = (at + 1 + len).min(bytes.len());
        if kind == b'C' && end > at + 5 {
            tag = String::from_utf8_lossy(&bytes[at + 5..end]).trim_end_matches('\0').to_string();
        }
        at = end.max(at + 5);
    }
    tag
}

/// The first `ErrorResponse` in a run's output: its SQLSTATE and message.
///
/// A `COMMIT` that fails answers with one and leaves the session clean (no
/// failed statement, no block), so a caller that ran the `COMMIT` itself
/// and asks the session alone is told nothing went wrong.
pub(super) fn error_in(bytes: &[u8]) -> Option<(String, String)> {
    let mut at = 0;
    while at + 5 <= bytes.len() {
        let kind = bytes[at];
        let len = u32::from_be_bytes([bytes[at + 1], bytes[at + 2], bytes[at + 3], bytes[at + 4]]) as usize;
        let end = (at + 1 + len).min(bytes.len());
        if kind == b'E' {
            let (mut code, mut message) = (String::new(), String::new());
            let mut fields = bytes[(at + 5).min(end)..end].split(|b| *b == 0);
            while let Some(field) = fields.next().filter(|f| !f.is_empty()) {
                let text = String::from_utf8_lossy(&field[1..]).into_owned();
                match field[0] {
                    b'C' => code = text,
                    b'M' => message = text,
                    _ => {}
                }
            }
            return Some((code, message));
        }
        at = end.max(at + 5);
    }
    None
}

/// Runs `sql` through this session's own statement path, for a view
/// statement: its output goes nowhere, and a failure comes back as its
/// message, already recorded on the session (a block already failed by it)
/// as any statement's is. The view guards let it through.
///
/// For the engine's own text only: neither the role's rights nor row
/// security hold it. Text a client wrote runs through [`run_as_caller`].
pub(super) async fn run_internal(database: &Arc<Database>, state: &mut SessionState, sql: &str) -> io::Result<Result<String, String>> {
    run_held(database, state, sql, false).await
}

/// Opens a transaction for the steps of a statement outside a block that are
/// kept or lost together, whatever the session's own blocks begin as: each
/// step sees what others have committed by then. For [`end_own`] to end.
pub(super) async fn begin_own(database: &Arc<Database>, state: &mut SessionState) -> io::Result<Result<(), String>> {
    // (The notices so far are the statement's, not the `BEGIN`'s.)
    let _said = crate::core::notice::hold();
    Ok(run_internal(database, state, "BEGIN ISOLATION LEVEL READ COMMITTED").await?.map(drop))
}

/// Makes the transaction [`begin_own`] opened act for the statement's lock
/// owner until the guard drops, which is after [`end_own`]. The statement
/// holds the table locks and the transaction waits for the catalogue rows:
/// as two owners, a session that had changed such a row and then waited for
/// one of the tables closed a cycle no deadlock check could see, and both
/// waited without end.
pub(super) fn own_for_statement<'a>(
    database: &'a Arc<Database>,
    state: &SessionState,
) -> Option<crate::core::mvcc::row_locks::AliasGuard<'a>> {
    let root = state.transaction.as_ref()?.id;
    crate::core::mvcc::owner::ensure().map(|o| database.row_locks.owner_alias(root, o.owner))
}

/// Ends the transaction [`begin_own`] opened: kept, or taken back after a
/// failure, which was reported already and stays the statement's. `Err` when
/// it was to be kept and its commit failed, or its peers missed it
/// ([`missed_by_a_peer`]).
pub(super) async fn end_own(database: &Arc<Database>, state: &mut SessionState, keep: bool) -> io::Result<Result<(), String>> {
    let _said = crate::core::notice::hold();
    let ended = run_internal(database, state, if keep { "COMMIT" } else { "ROLLBACK" }).await?;
    // No block goes on that could keep its DDL's locks.
    state.kept_ddl_locks = false;
    Ok(match ended {
        Err(e) if keep => Err(e),
        _ => Ok(()),
    })
}

/// Whether a commit's failure `e` is that peers did not acknowledge it in
/// time under strict replication: it committed here (08007).
pub(super) fn missed_by_a_peer(e: &str) -> bool {
    sqlstate_for(e) == "08007"
}

/// [`run_internal`] for text a client wrote: held to the session's role, as
/// the statement it is run for is.
pub(super) async fn run_as_caller(database: &Arc<Database>, state: &mut SessionState, sql: &str) -> io::Result<Result<String, String>> {
    let client_text = state.role_rights();
    run_held(database, state, sql, client_text).await
}

fn run_held<'a>(
    database: &'a Arc<Database>,
    state: &'a mut SessionState,
    sql: &'a str,
    client_text: bool,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = io::Result<Result<String, String>>> + Send + 'a>> {
    // The type is hidden: a statement within a statement is past the compiler's recursion limit.
    Box::pin(async move {
    let mut sink = std::io::Cursor::new(Vec::<u8>::new());
    let was_internal = std::mem::replace(&mut state.view_internal, true);
    let was_client = std::mem::replace(&mut state.client_text, client_text);
    // Its rows to this buffer, never a native session's answer.
    let was_capturing = std::mem::replace(&mut state.native_capture, false);
    let kept_result = state.native_result.take();
    let before = super::told_keys::body_begins(state, sql, client_text);
    let zone = state.zone;
    let run = Box::pin(execute_inner_statement(database, state, &mut sink, sql, &[], true));
    let ran = function_settings::in_zone(zone, internal_run(run)).await;
    super::told_keys::body_ends(state, before);
    state.native_capture = was_capturing;
    state.native_result = kept_result;
    state.view_internal = was_internal;
    state.client_text = was_client;
    ran?;
    if state.statement_failed {
        return Ok(Err(state.statement_error.clone().unwrap_or_else(|| "statement failed".to_string())));
    }
    if let Some((_, message)) = error_in(sink.get_ref()) {
        return Ok(Err(message));
    }
    Ok(Ok(last_command_tag(sink.get_ref())))
    })
}

/// [`run_internal`] of a statement the engine wrote for tables by their own
/// names: one that is also the name of a temporary table of this session
/// still means the permanent table.
pub(super) async fn run_resolved(database: &Arc<Database>, state: &mut SessionState, sql: &str) -> io::Result<Result<String, String>> {
    state.names_resolved = true;
    let ran = run_internal(database, state, sql).await;
    state.names_resolved = false;
    ran
}

/// [`run_internal_ddl`], as [`run_resolved`] runs a statement.
pub(super) async fn run_resolved_ddl(database: &Arc<Database>, state: &mut SessionState, sql: &str) -> io::Result<Result<String, String>> {
    state.names_resolved = true;
    let ran = run_internal_ddl(database, state, sql).await;
    state.names_resolved = false;
    ran
}

/// Opens the block of a statement that runs as several, outside a client's
/// block: its waits are the statement's (`owner::adopt_block`).
pub(super) async fn open_own_block(database: &Arc<Database>, state: &mut SessionState) -> io::Result<Result<(), String>> {
    if let Err(e) = run_internal(database, state, "BEGIN").await? {
        return Ok(Err(e));
    }
    if let Some(t) = &state.transaction {
        crate::core::mvcc::owner::adopt_block(&database.row_locks, t.id);
    }
    Ok(Ok(()))
}

/// Has the next statement read `sql`, a query with its views written out or
/// one a view is stored by, for tables by their own names, where a temporary
/// table of this session has the name of one of them. (Only there: the body of
/// a function it calls may read a temporary table.) For the caller to end.
fn resolve_names(state: &mut SessionState, sql: &str) {
    state.names_resolved = temp_tables::rewrite(&state.temp_tables, sql).is_some();
}

/// [`run_internal`] for table DDL: inside a block, made undoable as the
/// block's own DDL is (`execute_recorded`): a `DROP TABLE` deferred to the
/// block's commit, and any other kept aside by `block_ddl_prepare`, so a
/// `ROLLBACK` takes it back. Run as a plain internal statement, a
/// materialized view's table, a temporary table or a rename survived the
/// block's ROLLBACK.
pub(super) fn run_internal_ddl<'a>(
    database: &'a Arc<Database>,
    state: &'a mut SessionState,
    sql: &'a str,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = io::Result<Result<String, String>>> + Send + 'a>> {
    Box::pin(async move {
    run_ddl_held(database, state, sql, false).await
    })
}

/// [`run_internal_ddl`] for DDL that carries a query a client wrote (a
/// `CREATE TABLE … AS`): the query is held to the session's role.
pub(super) async fn run_ddl_as_caller(database: &Arc<Database>, state: &mut SessionState, sql: &str) -> io::Result<Result<String, String>> {
    let client_text = state.role_rights();
    run_ddl_held(database, state, sql, client_text).await
}

async fn run_ddl_held(database: &Arc<Database>, state: &mut SessionState, sql: &str, client_text: bool) -> io::Result<Result<String, String>> {
    let Some(root) = state.transaction.as_ref().map(|t| t.id) else {
        return run_held(database, state, sql, client_text).await;
    };
    // A temporary table by its real name, before it is looked up.
    let temp_named = if state.names_resolved { None } else { temp_tables::rewrite_ddl(&state.temp_tables, sql) };
    let sql = temp_named.as_deref().unwrap_or(sql);
    // The statement's ACCESS EXCLUSIVE, taken as the block path takes it:
    // kept to the block's end when the DDL is the block's to undo (a
    // ROLLBACK drops or restores the table under it).
    let ddl = crate::core::rql::executor::BlockDdl::begin(database, root, sql);
    let mut transactional = false;
    // A table of a name the block has dropped, as on the statement path.
    if let Some(name) = created_over_pending_drop(database, root, sql)
        && let Err(e) = Box::pin(crate::core::database::block_ddl::set_aside(database, root, &name)).await
    {
        if let Some(ddl) = ddl {
            ddl.end(database);
        }
        return Ok(Err(e));
    }
    let result = if let Some(drops) = deferred_drops(database, root, sql) {
        transactional = true;
        let tx = state.current_tx().unwrap_or(root);
        Ok(match drops {
            Ok(drops) => {
                use crate::core::rights::{Runs, Step, held};
                let runs = if client_text { state.opens(database, sql) } else { Runs::Unasked(Step::EngineDdl) };
                held(runs, defer_drops(database, root, tx, drops)).await.map(|_| "DROP TABLE".to_string())
            }
            Err((_, message)) => Err(message),
        })
    } else {
        match database.block_ddl_prepare(root, sql).await {
            Ok(t) => {
                transactional = t;
                run_held(database, state, sql, client_text).await
            }
            Err(e) => Ok(Err(e)),
        }
    };
    if transactional {
        state.kept_ddl_locks = true;
    }
    if let Some(ddl) = ddl
        && !transactional
    {
        ddl.end(database);
    }
    result
}

/// Sets the table `name` aside where the block has dropped it, for a view to
/// have its name, as a `CREATE TABLE` does (`block_ddl::set_aside`).
async fn free_dropped_name(database: &Arc<Database>, state: &mut SessionState, name: &str) -> Result<(), String> {
    let Some(root) = state.transaction.as_ref().map(|t| t.id) else { return Ok(()) };
    if !database.block_drops_pending(root).iter().any(|dropped| dropped.eq_ignore_ascii_case(name)) {
        return Ok(());
    }
    state.kept_ddl_locks = true;
    Box::pin(crate::core::database::block_ddl::set_aside(database, root, name)).await
}

/// [`run_as_caller`] for a query: the column names its `RowDescription` gave.
async fn run_for_view_described(
    database: &Arc<Database>,
    state: &mut SessionState,
    sql: &str,
) -> io::Result<Result<Vec<(String, DbType)>, String>> {
    let mut sink = std::io::Cursor::new(Vec::<u8>::new());
    let client_text = state.role_rights();
    let was_internal = std::mem::replace(&mut state.view_internal, true);
    let was_client = std::mem::replace(&mut state.client_text, client_text);
    // Its rows to this buffer, never a native session's answer.
    let was_capturing = std::mem::replace(&mut state.native_capture, false);
    let kept_result = state.native_result.take();
    let ran = internal_run(Box::pin(execute_inner_statement(database, state, &mut sink, sql, &[], false))).await;
    state.native_capture = was_capturing;
    state.native_result = kept_result;
    state.view_internal = was_internal;
    state.client_text = was_client;
    ran?;
    if state.statement_failed {
        return Ok(Err(state.statement_error.clone().unwrap_or_else(|| "statement failed".to_string())));
    }
    Ok(Ok(row_description_columns(sink.get_ref())))
}

/// The columns of the first `RowDescription` in a run's output: their names,
/// and whether each is a record or an array of them (any other is a text
/// here).
fn row_description_columns(bytes: &[u8]) -> Vec<(String, DbType)> {
    let mut at = 0;
    while at + 5 <= bytes.len() {
        let kind = bytes[at];
        let len = u32::from_be_bytes([bytes[at + 1], bytes[at + 2], bytes[at + 3], bytes[at + 4]]) as usize;
        let end = (at + 1 + len).min(bytes.len());
        if kind == b'T' && at + 7 <= end {
            let count = u16::from_be_bytes([bytes[at + 5], bytes[at + 6]]) as usize;
            let mut columns = Vec::with_capacity(count);
            let mut i = at + 7;
            for _ in 0..count {
                let Some(nul) = bytes[i..end].iter().position(|b| *b == 0) else {
                    break;
                };
                let name = String::from_utf8_lossy(&bytes[i..i + nul]).into_owned();
                // The type's number stands after the table's and the column's.
                let oid = bytes.get(i + nul + 7..i + nul + 11).map_or(0, |b| u32::from_be_bytes([b[0], b[1], b[2], b[3]]));
                let ty = [DbType::RECORD, DbType::ARRAYOF(DbType::RECORD.to_byte())].into_iter().find(|ty| ty.pg_oid() == oid);
                columns.push((name, ty.unwrap_or(DbType::STRING)));
                // The name, its NUL, and 18 bytes of type information.
                i += nul + 1 + 18;
            }
            return columns;
        }
        at = end.max(at + 5);
    }
    Vec::new()
}

fn read_only(state: &SessionState) -> bool {
    state.transaction.as_ref().map(|t| t.read_only).unwrap_or(state.default_read_only)
}

/// Whether `name` is a relation a view's query may read: a table, a view,
/// or a catalogue relation.
async fn relation_exists(database: &Arc<Database>, name: &str, tx: Option<TxId>) -> bool {
    database.has_table(name)
        || crate::core::rql::catalog_views::is_catalog_view(name)
        || crate::core::rql::catalog_views::is_catalog_view(&format!("information_schema.{name}"))
        || views::lookup(database, name, tx).await.ok().flatten().is_some()
}

/// `name` as the table of that name is registered, if there is one. One with a
/// capital was in quotes, and is no other: `DROP … "Mv"` is not of `mv`.
fn as_kept(database: &Database, name: &mut String) {
    if !name.bytes().any(|b| b.is_ascii_uppercase())
        && let Some(key) = database.resolve_key(name)
    {
        *name = key;
    }
}

/// The view statements: `CREATE [OR REPLACE] [MATERIALIZED] VIEW`, `DROP
/// [MATERIALIZED] VIEW`, `REFRESH MATERIALIZED VIEW`, `ALTER … VIEW …
/// RENAME TO`.
pub(super) fn handle_view_statement<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    parsed: Result<ViewStatement, views::Refusal>,
) -> super::OnTheHeap<impl std::future::Future<Output = io::Result<()>>>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    Box::pin(run_view_statement(database, state, stream, parsed))
}

/// [`handle_view_statement`]'s work.
async fn run_view_statement<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    parsed: Result<ViewStatement, views::Refusal>,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let mut statement = match parsed {
        Ok(statement) => statement,
        Err((code, message)) => return fail_statement(state, stream, code, &message).await,
    };
    // A materialized view is found as its table is, whatever its capitals:
    // `CREATE MATERIALIZED VIEW Mv` kept them through 1.2.9, and a script's
    // `REFRESH MATERIALIZED VIEW Mv` is to go on working.
    match &mut statement {
        ViewStatement::Drop { names, kind: ViewKind::Materialized, .. } => {
            for name in names {
                as_kept(database, name);
            }
        }
        ViewStatement::Refresh { name, .. } | ViewStatement::Rename { from: name, kind: ViewKind::Materialized, .. } => as_kept(database, name),
        _ => {}
    }
    let verb = match &statement {
        ViewStatement::Create { kind: ViewKind::View, .. } => "CREATE VIEW",
        ViewStatement::Create { .. } => "CREATE MATERIALIZED VIEW",
        ViewStatement::Drop { kind: ViewKind::View, .. } => "DROP VIEW",
        ViewStatement::Drop { .. } => "DROP MATERIALIZED VIEW",
        ViewStatement::Refresh { .. } => "REFRESH MATERIALIZED VIEW",
        ViewStatement::Rename { kind: ViewKind::View, .. } => "ALTER VIEW",
        ViewStatement::Rename { .. } | ViewStatement::RenameColumn { materialized: true, .. } => "ALTER MATERIALIZED VIEW",
        ViewStatement::Options { .. } | ViewStatement::RenameColumn { .. } | ViewStatement::ColumnDefault { .. } => "ALTER VIEW",
    };
    if read_only(state) {
        return fail_statement(state, stream, "25006", &read_only_message(verb)).await;
    }
    if let Some(t) = state.transaction.as_mut() {
        t.queried = true;
    }
    // A view is its owner's to drop, rename, refresh or replace: replaced by
    // another role, its readers would run that role's query.
    if !state.principal.may_administer() {
        let owned: Vec<String> = match &statement {
            ViewStatement::Drop { names, .. } => names.clone(),
            ViewStatement::Refresh { name, .. } => vec![name.clone()],
            ViewStatement::Rename { from, .. } => vec![from.clone()],
            ViewStatement::Options { name, .. } => vec![name.clone()],
            ViewStatement::RenameColumn { view, .. } | ViewStatement::ColumnDefault { view, .. } => vec![view.clone()],
            ViewStatement::Create { name, or_replace: true, .. } => vec![name.clone()],
            ViewStatement::Create { .. } => Vec::new(),
        };
        if let Some((code, message)) = privilege_statements::require_view_owner(database, state, &owned).await {
            return fail_statement(state, stream, code, &message).await;
        }
    }
    match statement {
        ViewStatement::Create { name, columns, query, or_replace, kind, if_not_exists, with_data, every, invoker, settings } => {
            create_view(database, state, stream, name, columns, query, or_replace, kind, if_not_exists, with_data, every, invoker, settings).await
        }
        ViewStatement::Drop { names, kind, if_exists, cascade } => {
            drop_views(database, state, stream, names, kind, if_exists, cascade, verb).await
        }
        ViewStatement::Refresh { name, with_data } => refresh(database, state, stream, name, with_data).await,
        ViewStatement::Rename { from, to, kind, if_exists } => {
            rename_view(database, state, stream, &from, &to, Some(kind), if_exists, verb).await
        }
        ViewStatement::Options { name, if_exists, options } => {
            alter_settings(database, state, stream, &name, if_exists, ViewChange::Options(options), verb).await
        }
        ViewStatement::ColumnDefault { view, column, value, if_exists } => {
            alter_settings(database, state, stream, &view, if_exists, ViewChange::Default { column, value }, verb).await
        }
        ViewStatement::RenameColumn { view, from, to, if_exists, .. } => {
            Box::pin(rename_view_column(database, state, stream, &view, &from, &to, if_exists, verb)).await
        }
    }
}

/// `ALTER VIEW name RENAME COLUMN from TO to`, or `ALTER TABLE` (`verb`): the
/// view's query under other names, and the views that read the column, which
/// go on showing what they showed.
async fn rename_view_column<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    name: &str,
    from: &str,
    to: &str,
    if_exists: bool,
    verb: &str,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    if let Err((code, message)) = rights_in_force::change_view(database, state, name).await {
        return fail_statement(state, stream, code, &message).await;
    }
    let tx = state.current_tx();
    let view = match views::lookup(database, name, tx).await {
        Ok(Some(view)) => view,
        Ok(None) if database.has_table(name) => {
            return fail_statement(state, stream, "42809", &format!("\"{name}\" is not a view")).await;
        }
        Ok(None) if if_exists => {
            crate::core::notice::push("NOTICE", "00000", format!("relation \"{name}\" does not exist, skipping"));
            return send_command_complete(stream, verb).await;
        }
        Ok(None) => return fail_statement(state, stream, "42P01", &format!("relation \"{name}\" does not exist")).await,
        Err(e) => return fail_statement(state, stream, "XX000", &e).await,
    };
    if view.kind == ViewKind::View && verb == "ALTER MATERIALIZED VIEW" {
        return fail_statement(state, stream, "42809", &format!("\"{name}\" is not a materialized view")).await;
    }
    if !matches!(view.kind, ViewKind::View | ViewKind::Materialized) {
        let noun = view.kind.noun();
        return fail_statement(state, stream, "0A000", &format!("RENAME COLUMN of a {noun} is not supported here")).await;
    }
    let Some(at) = view.columns.iter().position(|c| c == from) else {
        return fail_statement(state, stream, "42703", &format!("column \"{from}\" does not exist")).await;
    };
    if view.columns.iter().any(|c| c == to) {
        return fail_statement(state, stream, "42701", &format!("column \"{to}\" of relation \"{name}\" already exists")).await;
    }
    if let Err((code, message)) = crate::core::rql::policies::rename_column(database, name, from, to, tx, false).await {
        return fail_statement(state, stream, code, &message).await;
    }
    let mut columns = view.columns.clone();
    columns[at] = to.to_string();
    let mut settings = view.settings.clone();
    settings.defaults.iter_mut().filter(|(c, _)| c == from).for_each(|(c, _)| *c = to.to_string());
    let next = ViewDef { definition: views::with_columns_named(&view.definition, &view.columns, &columns), columns, settings, ..view.clone() };
    let mut followed = Vec::new();
    match views::rename_column(database, &[name], from, to, Some(name), tx).await {
        Ok(renamed) => {
            for one in renamed {
                let shown = match views::lookup(database, &one.name, tx).await {
                    Ok(Some(before)) => described(database, &before, tx).await,
                    _ => None,
                };
                followed.push(Followed { view: one, shown });
            }
        }
        Err((code, message)) => return fail_statement(state, stream, code, &message).await,
    }
    // The view, those that follow it, its comments and its grants: together.
    let own_block = state.transaction.is_none();
    if own_block && let Err(e) = open_own_block(database, state).await? {
        return fail_statement(state, stream, sqlstate_for(&e), &e).await;
    }
    let tx = state.current_tx();
    let mut result = Ok(());
    if view.kind == ViewKind::Materialized {
        // The table that keeps its rows; the views that read it are asked below.
        let sql = format!(
            "ALTER TABLE {} RENAME COLUMN {} TO {}",
            views::quote_ident(name),
            views::quote_ident(from),
            views::quote_ident(to)
        );
        result = run_resolved_ddl(database, state, &sql).await?.map(|_| ()).map_err(|e| (sqlstate_for(&e).to_string(), e));
    }
    if result.is_ok() {
        result = views::store(database, &next, true, tx).await.map_err(|e| (sqlstate_for(&e).to_string(), e));
    }
    if result.is_ok() {
        result = after_columns_change(database, tx, &ColumnChange::Renamed(followed)).await;
    }
    if result.is_ok() {
        let rest = crate::core::rql::policies::rename_column(database, name, from, to, tx, true).await;
        result = rest.map_err(|(code, message)| (code.to_string(), message));
    }
    if own_block {
        let ended = Box::pin(super::end_own_block(database, state, result.is_ok())).await;
        if result.is_ok()
            && let Err((code, message)) = ended
        {
            result = Err((code.to_string(), message));
        }
    }
    match result {
        Ok(()) => send_command_complete(stream, verb).await,
        Err((code, message)) => fail_statement(state, stream, &code, &message).await,
    }
}

/// What an `ALTER VIEW` changes beside the view's query.
enum ViewChange {
    Options(ViewOptions),
    Default { column: String, value: Option<String> },
}

/// `ALTER VIEW v SET (…)`, or of a column's default; `ALTER TABLE` too
/// (`verb`).
async fn alter_settings<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    name: &str,
    if_exists: bool,
    change: ViewChange,
    verb: &str,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    if let Err((code, message)) = rights_in_force::change_view(database, state, name).await {
        return fail_statement(state, stream, code, &message).await;
    }
    let tx = state.current_tx();
    let mut view = match views::lookup(database, name, tx).await {
        Ok(Some(view)) => view,
        Ok(None) if database.has_table(name) => {
            return fail_statement(state, stream, "42809", &format!("\"{name}\" is not a view")).await;
        }
        Ok(None) if if_exists => {
            crate::core::notice::push("NOTICE", "42P01", format!("relation \"{name}\" does not exist, skipping"));
            return send_command_complete(stream, verb).await;
        }
        Ok(None) => return fail_statement(state, stream, "42P01", &format!("relation \"{name}\" does not exist")).await,
        Err(e) => return fail_statement(state, stream, "XX000", &e).await,
    };
    if view.kind != ViewKind::View {
        return fail_statement(state, stream, "42809", &format!("\"{name}\" is not a view")).await;
    }
    let was = view.clone();
    match change {
        ViewChange::Options(options) => {
            view.invoker = options.invoker.unwrap_or(view.invoker);
            view.settings = view.settings.with(&options);
            if view.settings.check.is_some()
                && options.check.is_some()
                && let Some((code, message)) = super::view_writes::check_option_refusal(database, &view, tx).await
            {
                return fail_statement(state, stream, code, &message).await;
            }
        }
        ViewChange::Default { column, value } => {
            let column = crate::core::sql_scan::shown_capitals(&column).into_owned();
            if !view.columns.contains(&column) {
                return fail_statement(state, stream, "42703", &format!("column \"{column}\" of relation \"{name}\" does not exist")).await;
            }
            if let Some(value) = &value
                && let Some((code, message)) = Box::pin(super::view_writes::default_refusal(database, state, &view, &column, value)).await?
            {
                return fail_statement(state, stream, &code, &message).await;
            }
            view.settings.set_default(&column, value);
        }
    }
    if view != was {
        if let Err(e) = views::store(database, &view, true, tx).await {
            return fail_statement(state, stream, sqlstate_for(&e), &e).await;
        }
    }
    send_command_complete(stream, verb).await
}

/// The first of a view's columns `fields` that is a record, or an array of
/// them, which is no column's type: where it is, and the type's name. The
/// row of a table has a type and may be one, but in a view that keeps rows
/// (a table here, whose columns have no such type).
async fn pseudo_typed(
    database: &Arc<Database>,
    kind: ViewKind,
    query: &str,
    tx: Option<TxId>,
    fields: &[(String, DbType)],
) -> Option<(usize, &'static str)> {
    let records: Vec<(usize, &'static str)> = fields
        .iter()
        .enumerate()
        .filter_map(|(at, (_, ty))| match ty.pg_oid() {
            2249 => Some((at, "record")),
            2287 => Some((at, "record[]")),
            _ => None,
        })
        .collect();
    let Some(&first) = records.first() else {
        return crate::core::rql::wire_types::first_void(database, query, tx, fields).await.map(|at| (at, "void"));
    };
    if kind != ViewKind::View {
        return Some(first);
    }
    // A function may give a table's row, and a temporary table's row is
    // described as a record: neither is known here to be one.
    if query.contains(crate::core::rql::cte::SESSION_TABLE_PREFIX) || crate::core::rql::functions::may_call_a_routine(database, query).await {
        return None;
    }
    let told = crate::core::rql::wire_types::told(database, query, tx, fields).await;
    records.into_iter().find(|(at, _)| told.as_ref().and_then(|t| t.get(*at)).is_none_or(Option::is_none))
}

#[allow(clippy::too_many_arguments)]
async fn create_view<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    name: String,
    columns: Option<Vec<String>>,
    query: String,
    or_replace: bool,
    kind: ViewKind,
    if_not_exists: bool,
    with_data: bool,
    every: Option<String>,
    invoker: bool,
    mut settings: ViewSettings,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    // One that is replaced: whoever reads it is done first.
    if or_replace && let Err((code, message)) = rights_in_force::change_view(database, state, &name).await {
        return fail_statement(state, stream, code, &message).await;
    }
    let tx = state.current_tx();
    let existing = match views::lookup(database, &name, tx).await {
        Ok(existing) => existing,
        Err(e) => return fail_statement(state, stream, "XX000", &e).await,
    };
    if existing.is_none()
        && let Err(e) = free_dropped_name(database, state, &name).await
    {
        return fail_statement(state, stream, sqlstate_for(&e), &e).await;
    }
    if existing.is_none() && or_replace && database.has_table(&name) {
        return fail_statement(state, stream, "42809", &format!("\"{name}\" is not a view")).await;
    }
    let taken = existing.is_some()
        || database.has_table(&name)
        || match Box::pin(sequence_statements::is_sequence(database, &name, tx)).await {
            Ok(taken) => taken,
            Err(e) => return fail_statement(state, stream, "XX000", &e).await,
        };
    if taken && (kind != ViewKind::View || !or_replace || existing.is_none()) {
        if if_not_exists {
            crate::core::notice::push("NOTICE", "42P07", format!("relation \"{name}\" already exists, skipping"));
            return send_command_complete(stream, "CREATE MATERIALIZED VIEW").await;
        }
        return fail_statement(state, stream, "42P07", &format!("relation \"{name}\" already exists")).await;
    }
    if let Some(existing) = &existing
        && !existing.kind.is(kind)
    {
        return fail_statement(state, stream, "42809", &format!("\"{name}\" is not a {}", kind.noun())).await;
    }

    let without = super::sql_prepare::Prepared { types: Vec::new(), body: query.as_str().into(), _kept: None, made: None };
    if let Err((code, message)) = super::sql_prepare::bind("", &without, &[], None) {
        return fail_statement(state, stream, code, &message).await;
    }

    // What a rollup computes and keeps is made of its query's parts: they
    // are in the engine's own types.
    let query = if kind == ViewKind::Rollup {
        match Box::pin(crate::core::rql::user_types::run_view(database, &query, tx)).await {
            Ok(text) => text.unwrap_or(query),
            Err((code, message)) => return fail_statement(state, stream, code, &message).await,
        }
    } else {
        query
    };

    // Every relation the query names must exist, and must not be the view.
    let deps = views::query_deps(&query);
    // A temporary table (its own name by now) is its session's and goes with
    // it; a view is kept, for every session and on every node, unless it is
    // temporary too (`temp_views::as_meant`).
    let temporary = views::is_temporary(&name);
    // Another session's is no one's to name but a superuser's.
    if !state.principal.may_administer()
        && let Some(dep) =
            deps.iter().find(|d| crate::core::rql::cte::temporary_session(d).is_some_and(|session| session != state.temp_session))
    {
        return fail_statement(state, stream, "42501", &format!("permission denied for table {dep}")).await;
    }
    if !(temporary && kind == ViewKind::View)
        && let Some(dep) = deps.iter().find(|d| d.starts_with(crate::core::rql::cte::SESSION_TABLE_PREFIX))
    {
        let message = match kind {
            ViewKind::View => {
                let own = state.temp_tables.iter().find(|t| t.real.eq_ignore_ascii_case(dep)).map_or("a temporary table", |t| t.name.as_str());
                format!("view \"{name}\" over the temporary relation \"{own}\" would be a temporary view, which is not supported here")
            }
            _ => "materialized views must not use temporary tables or views".to_string(),
        };
        return fail_statement(state, stream, "0A000", &message).await;
    }
    // (One that is replaced may be read by its new query: that is told when
    // it is read, as in PostgreSQL.)
    // (Asked with its names folded, as a query of its own is.)
    let asked = crate::core::sql_scan::fold_unquoted_identifiers(&query).into_owned();
    if let Err(e) = Box::pin(rights_in_force::hold_query(database, state, &asked)).await {
        return fail_statement(state, stream, sqlstate_for(&e), &e).await;
    }
    for dep in &deps {
        if !relation_exists(database, dep, tx).await {
            return fail_statement(state, stream, "42P01", &format!("relation \"{dep}\" does not exist")).await;
        }
    }
    // What a materialized view keeps is read now, by its creator. A view's
    // owner is asked whenever it is read, and not here, as in PostgreSQL.
    // But for the engine's own tables, which no reading of a view asks for.
    let unreadable = match kind {
        ViewKind::View => privilege_statements::check_of_a_view(database, state, &asked).await,
        _ => privilege_statements::check(database, state, &asked).await,
    };
    if let Some((code, message)) = &unreadable {
        use crate::core::rql::privileges::{engine_relation, is_protected_catalog, load_shared};
        let kept_from_all = |dep: &String| is_protected_catalog(dep) || dep.starts_with(crate::core::rql::cte::SESSION_TABLE_PREFIX);
        let asked_later = kind == ViewKind::View
            && !deps.iter().any(kept_from_all)
            && ["table ", "view ", "sequence "].iter().any(|noun| message.strip_prefix("permission denied for ").is_some_and(|m| m.starts_with(noun)))
            && load_shared(database, tx).await.is_ok_and(|rows| !deps.iter().any(|dep| engine_relation(&rows, dep)));
        if !asked_later {
            return fail_statement(state, stream, code, message).await;
        }
    }
    // One that keeps its rows keeps what the functions it calls read too.
    if kind != ViewKind::View
        && let Some((code, message)) = Box::pin(privilege_statements::called_reads_refusal(database, state, &asked)).await
    {
        return fail_statement(state, stream, code, &message).await;
    }

    // A call of a name several functions have is kept as that of the one it
    // means now, by the types of what the query computes.
    let query = if kind == ViewKind::Rollup {
        query
    } else {
        match Box::pin(crate::core::rql::functions::told_calls(database, &query, tx)).await {
            Ok(told) => told.unwrap_or(query),
            Err((code, message)) => return fail_statement(state, stream, code, &message).await,
        }
    };

    // Its bare constants are read now, in this session's zone, and not in
    // each reader's. (A `'now'::timestamptz` is a constant already.)
    let query = if crate::core::session_zone::current().is_utc() {
        query
    } else {
        match Box::pin(views::constants_with_offsets(database, &query, false, tx)).await {
            Ok(text) => text,
            Err(e) => return fail_statement(state, stream, "XX000", &e).await,
        }
    };

    // A name of its condition that is no column was found by whoever read it.
    // (What tells it is made for queries that failed, and takes the `u` of
    // `current_user u` for one: the query is asked, below.)
    let undefined = Box::pin(super::undefined_when_prepared(database, state, &query)).await;

    // The columns, as the query describes them.
    let read = crate::core::sql_scan::fold_unquoted_identifiers(&query).into_owned();
    let typed = match Box::pin(crate::core::rql::user_types::run_view(database, &read, tx)).await {
        Ok(text) => text.unwrap_or(read),
        Err((code, message)) => return fail_statement(state, stream, code, &message).await,
    };
    // `"A"` is not the column `a` (`rql::exact_names`).
    if let Some(message) = crate::core::rql::exact_names::refused(database, &typed, &|_| None, &|_| None) {
        return fail_statement(state, stream, "42703", &message).await;
    }
    // Its own calls are read before the views are written out in it: those of
    // a view are its owner's.
    let writers = state.writers();
    let marked = crate::core::rql::functions::marked_for(database, &typed, &writers, tx);
    let typed = match Box::pin(marked).await {
        Ok(marked) => marked.unwrap_or(typed),
        Err(e) => return fail_statement(state, stream, "XX000", &e).await,
    };
    // (What a materialized view reads through another is that one's owner's to
    // read. The marks are good while its table is filled below.)
    let marks = crate::core::rql::view_marks::Marks::new(database);
    let options = views::ExpandOptions { marks: Some(&marks), ..Default::default() };
    let expanded = match views::expand(database, &typed, tx, options).await {
        Ok(text) => text.unwrap_or(typed),
        Err((code, message)) => return fail_statement(state, stream, code, &message).await,
    };
    let expanded = if kind == ViewKind::Rollup { crate::core::rql::rollups::counted(&expanded) } else { expanded };
    let described: Vec<(String, DbType)> = match Box::pin(describe_query(database, &expanded)).await {
        Ok(Some((fields, true))) if !fields.is_empty() && undefined.is_none() => fields,
        Ok(given) => {
            // Not describable without running, or in doubt: run it for no rows, which
            // reports the query's own error, or its columns.
            // A `WITH` stays outside the derived table (`SELECT * FROM (WITH
            // …)` is not read here): its definitions, then the outer query
            // probed.
            let probe = match crate::core::rql::cte::split_with(expanded.trim()) {
                Ok(Some((defs, outer))) => {
                    let defs: Vec<String> = defs
                        .iter()
                        .map(|d| format!("{} AS ({})", d.head(), d.body))
                        .collect();
                    format!("WITH {} SELECT * FROM ({outer}) AS __view_probe LIMIT 0", defs.join(", "))
                }
                _ => format!("SELECT * FROM ({expanded}) AS __view_probe LIMIT 0"),
            };
            let given = given.and_then(|(fields, whole)| (whole && !fields.is_empty()).then_some(fields));
            // (An error of the run may show a value.)
            if let Some((code, message)) = unreadable {
                return fail_statement(state, stream, code, &message).await;
            }
            // The query was asked for; `expanded` names what its views read.
            // (That of a view as one that is not run.)
            if kind != ViewKind::View || Box::pin(privilege_statements::check(database, state, &asked)).await.is_none() {
                state.asked_rights = state.rights.as_ref().map(|rights| rights.asked());
            }
            resolve_names(state, &probe);
            // (Its calls were read above.)
            let around = state.body_writers.replace(Vec::new());
            let probed = run_for_view_described(database, state, &probe).await;
            state.body_writers = around;
            state.names_resolved = false;
            state.asked_rights = None;
            match probed? {
                Ok(columns) if given.is_some() || !columns.is_empty() => given.unwrap_or(columns),
                Ok(_) => {
                    return fail_statement(
                        state,
                        stream,
                        "0A000",
                        &format!("the columns of the query of {} \"{name}\" could not be determined", kind.noun()),
                    )
                    .await;
                }
                Err(e) => {
                    let (code, message) = undefined.unwrap_or_else(|| (sqlstate_for(&e), e));
                    return fail_statement(state, stream, code, &message).await;
                }
            }
        }
        Err(e) => {
            let (code, message) = undefined.unwrap_or_else(|| ("XX000", e.to_string()));
            return fail_statement(state, stream, code, &message).await;
        }
    };
    // (Two that differ only by case are told apart by stand-ins until here,
    // `rql::case_marks`.)
    let inner: Vec<String> = described.iter().map(|(n, _)| crate::core::sql_scan::shown_capitals(n).into_owned()).collect();
    let mut names: Vec<String> = inner.iter().map(|n| crate::core::rql::cte::unnumbered(n).to_string()).collect();
    if let Some(list) = &columns {
        if list.len() > names.len() {
            return fail_statement(
                state,
                stream,
                "42601",
                &format!("CREATE {} specifies more column names than columns", kind.noun().to_ascii_uppercase()),
            )
            .await;
        }
        for (at, column) in list.iter().enumerate() {
            // (The list has their stand-ins too: `("x", "X")`.)
            names[at] = crate::core::sql_scan::shown_capitals(column).into_owned();
        }
    }
    let mut seen: Vec<&str> = Vec::new();
    for n in &names {
        if seen.contains(&n.as_str()) {
            return fail_statement(state, stream, "42701", &format!("column \"{n}\" specified more than once")).await;
        }
        seen.push(n);
    }
    if let Some((at, ty)) = Box::pin(pseudo_typed(database, kind, &query, tx, &described)).await {
        let name = names.get(at).map_or("?", String::as_str);
        return fail_statement(state, stream, "42P16", &format!("column \"{name}\" has pseudo-type {ty}")).await;
    }
    // A column list renames positionally: an outer select over the query,
    // reading each inner column by the name it is described with, or by its
    // place where the query has a name twice (`(a, b) AS SELECT 1, 2`).
    let renamed = names != inner;
    let twice = inner.iter().enumerate().any(|(at, n)| {
        let n = crate::core::rql::cte::unnumbered(n);
        inner[..at].iter().any(|before| crate::core::rql::cte::unnumbered(before) == n)
    });
    let definition = if renamed && let Some(named) = views::named_in_place(&query, &inner, &names) {
        named
    } else if renamed && twice {
        let listed: Vec<String> = names.iter().map(|n| views::quote_ident(n)).collect();
        let items: Vec<String> = listed.iter().map(|n| format!("__v.{n} AS {n}")).collect();
        format!("SELECT {} FROM ({}) AS __v ({})", items.join(", "), query, listed.join(", "))
    } else if renamed {
        let items: Vec<String> = inner
            .iter()
            .zip(&names)
            .map(|(from, to)| format!("__v.{} AS {}", views::quote_ident(from), views::quote_ident(to)))
            .collect();
        crate::core::rql::item_names::with_unnamed(format!("SELECT {} FROM ({}) AS __v", items.join(", "), query))
    } else {
        query.clone()
    };

    // CREATE OR REPLACE keeps every column the view had, in order, under
    // its name; it may add columns after them (PostgreSQL's rule).
    if let Some(existing) = &existing {
        if names.len() < existing.columns.len() {
            return fail_statement(state, stream, "42P16", "cannot drop columns from view").await;
        }
        for (old, new) in existing.columns.iter().zip(&names) {
            if old != new {
                return fail_statement(
                    state,
                    stream,
                    "42P16",
                    &format!(
                        "cannot change name of view column \"{old}\" to \"{new}\" (HINT: Use ALTER VIEW ... RENAME COLUMN ... to change name of view \
                         column instead)"
                    ),
                )
                .await;
            }
        }
        // And its type. (Not where the old query is described no more.)
        let was = described_fields(database, existing, tx).await.unwrap_or_default();
        if was.len() == existing.columns.len()
            && !crate::core::statement_clock::front_end()
            && let Some(at) = (0..was.len()).find(|&at| was[at].1.pg_oid() != described[at].1.pg_oid())
        {
            let shown = |ty: &DbType| match ty {
                DbType::ARRAYOF(of) => format!("{}[]", crate::core::tokenizer::predicate_rewrite::operator_type_name(&DbType::from_byte(*of))),
                ty => crate::core::tokenizer::predicate_rewrite::operator_type_name(ty).to_string(),
            };
            let message =
                format!("cannot change data type of view column \"{}\" from {} to {}", names[at], shown(&was[at].1), shown(&described[at].1));
            return fail_statement(state, stream, "42P16", &message).await;
        }
    }

    if kind == ViewKind::Rollup {
        let view = ViewDef { name, kind, definition, columns: names, deps, rollup: None, invoker: false, settings };
        return match super::declared_partition_statements::rollups::create(database, state, view, &query, every, with_data).await? {
            Ok(()) => send_command_complete(stream, "CREATE MATERIALIZED VIEW").await,
            Err((code, message)) => fail_statement(state, stream, &code, &message).await,
        };
    }
    // (Replaced, a view keeps its columns' defaults and no option.)
    if let Some(existing) = &existing {
        settings.defaults = existing.settings.defaults.clone();
    }
    let view = ViewDef { name: name.clone(), kind, definition: definition.clone(), columns: names.clone(), deps, rollup: None, invoker, settings };
    if view.settings.check.is_some()
        && let Some((code, message)) = super::view_writes::check_option_refusal(database, &view, tx).await
    {
        return fail_statement(state, stream, code, &message).await;
    }
    // It has its owner with its row: one there without is no role's to use.
    let own_block = existing.is_none() && !temporary && state.transaction.is_none() && state.role_rights();
    if own_block && let Err(e) = open_own_block(database, state).await? {
        return fail_statement(state, stream, sqlstate_for(&e), &e).await;
    }
    let mut made = Box::pin(keep_view(database, state, &view, &expanded, with_data, existing.is_some())).await?;
    if own_block {
        let ended = Box::pin(super::end_own_block(database, state, made.is_ok())).await;
        if made.is_ok()
            && let Err((_, e)) = ended
        {
            made = Err(e);
        }
    }
    let tag = match made {
        Ok(tag) => tag,
        Err(e) => return fail_statement(state, stream, sqlstate_for(&e), &e).await,
    };
    // A materialized view reports its rows as `SELECT n`, as PostgreSQL's.
    let tag = if kind == ViewKind::View || tag.starts_with("SELECT") { tag } else { "SELECT 0".to_string() };
    send_command_complete(stream, &tag).await
}

/// Keeps `view`, a materialized one with its table, filled by `expanded`, its
/// query with its views written out; and makes the session's role the owner of
/// one that is new. What it answers a client with.
async fn keep_view(
    database: &Arc<Database>,
    state: &mut SessionState,
    view: &ViewDef,
    expanded: &str,
    with_data: bool,
    replaced: bool,
) -> io::Result<Result<String, String>> {
    let tag = if view.kind == ViewKind::Materialized {
        // The table, filled by the query (expanded, so a view it reads is
        // read as one), then its row.
        let column_list = view.columns.iter().map(|n| views::quote_ident(n)).collect::<Vec<_>>().join(", ");
        let ctas = format!(
            "CREATE TABLE {} ({}) AS {}{}",
            views::quote_ident(&view.name),
            column_list,
            expanded,
            if with_data { "" } else { " WITH NO DATA" }
        );
        // The client's query, held to its role: its rows are what the view
        // keeps, for everyone who may read it. It was asked for above, before
        // its views were written out.
        state.asked_rights = state.rights.as_ref().map(|rights| rights.asked());
        // (The client's own names were read before this.)
        resolve_names(state, &ctas);
        // (So were the functions it calls.)
        let around = state.body_writers.replace(Vec::new());
        let ran = run_ddl_as_caller(database, state, &ctas).await;
        state.body_writers = around;
        // (One that did not come to run has not taken them.)
        state.names_resolved = false;
        state.asked_rights = None;
        match ran? {
            Ok(tag) => tag,
            Err(e) => return Ok(Err(e)),
        }
    } else {
        "CREATE VIEW".to_string()
    };
    if let Err(e) = views::store(database, view, replaced, state.current_tx()).await {
        return Ok(Err(e));
    }
    // (Whichever way the statement came here.)
    if !replaced && (state.role_rights() || views::is_temporary(&view.name)) {
        Box::pin(privilege_statements::record_owner(database, state, &view.name)).await;
    }
    Ok(Ok(tag))
}

/// The views to drop for `names`: each named one (checked to be of `kind`),
/// and with `cascade` every view that reads one of them, transitively; the
/// dependents first. `Err` for a refusal.
pub(super) async fn drop_order(
    database: &Arc<Database>,
    names: &[String],
    kind: Option<ViewKind>,
    if_exists: bool,
    cascade: bool,
    tx: Option<TxId>,
) -> Result<Vec<ViewDef>, views::Refusal> {
    let all = views::load_every(database, tx).await.map_err(|e| ("XX000", e))?;
    let mut targets: Vec<ViewDef> = Vec::new();
    for name in names {
        let found = all.iter().find(|v| v.name == *name);
        if let Some(kind) = kind
            && !found.is_some_and(|v| v.kind.is(kind))
            && let Some(refusal) = super::index_statements::wrong_kind(database, name, kind.noun(), tx).await
        {
            return Err(refusal);
        }
        match found {
            Some(view) => targets.push(view.clone()),
            None if if_exists => {
                let noun = kind.unwrap_or(ViewKind::View).noun();
                crate::core::notice::push("NOTICE", "00000", format!("{noun} \"{name}\" does not exist, skipping"));
            }
            None => {
                let noun = kind.unwrap_or(ViewKind::View).noun();
                return Err(("42P01", format!("{noun} \"{name}\" does not exist")));
            }
        }
    }
    // Dependents, transitively.
    let mut ordered: Vec<ViewDef> = Vec::new();
    let mut frontier: Vec<String> = targets.iter().map(|v| v.name.clone()).collect();
    let mut dropping: Vec<String> = frontier.clone();
    while let Some(name) = frontier.pop() {
        let lower = name.to_ascii_lowercase();
        for view in all.iter().filter(|v| v.deps.contains(&lower)) {
            if dropping.contains(&view.name) {
                continue;
            }
            let noun = all.iter().find(|v| v.name == name).map_or(ViewKind::View, |v| v.kind).noun();
            if !cascade {
                return Err((
                    "2BP01",
                    format!(
                        "cannot drop {noun} {name} because other objects depend on it: {} {} depends on {noun} \
                         {name} (use DROP ... CASCADE to drop the dependent objects too)",
                        view.kind.noun(),
                        view.name
                    ),
                ));
            }
            crate::core::notice::push("NOTICE", "00000", format!("drop cascades to {} {}", view.kind.noun(), view.name));
            dropping.push(view.name.clone());
            frontier.push(view.name.clone());
            ordered.push(view.clone());
        }
    }
    // Dependents were found outward from the targets, so dropped in reverse
    // they go before what they read.
    ordered.reverse();
    ordered.extend(targets);
    Ok(ordered)
}

/// Drops the views `order` lists, in order: each one's row, and a
/// materialized view's table.
async fn drop_in_order<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    order: &[ViewDef],
) -> io::Result<Result<(), ()>>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let tx = state.current_tx();
    for view in order {
        if let Err(e) = rights_in_force::lock_view(database, state, &view.name).await {
            fail_statement(state, stream, sqlstate_for(&e), &e).await?;
            return Ok(Err(()));
        }
        if let Err(e) = views::remove(database, &view.name, tx).await {
            fail_statement(state, stream, sqlstate_for(&e), &e).await?;
            return Ok(Err(()));
        }
        if let Err(e) = crate::core::rql::privileges::forget_relation(database, &view.name, tx).await {
            fail_statement(state, stream, sqlstate_for(&e), &e).await?;
            return Ok(Err(()));
        }
        if view.kind == ViewKind::Materialized {
            // (Its own name: a temporary table may hide it. One whose table is
            // gone already is dropped all the same.)
            let sql = format!("DROP TABLE IF EXISTS {}", views::quote_ident(&view.name));
            if let Err(e) = run_resolved_ddl(database, state, &sql).await? {
                fail_statement(state, stream, sqlstate_for(&e), &e).await?;
                return Ok(Err(()));
            }
        }
        if let Some(rollup) = &view.rollup {
            let was = std::mem::replace(&mut state.system_catalog, true);
            let dropped = run_resolved_ddl(database, state, &format!("DROP TABLE IF EXISTS {}", views::quote_ident(&rollup.store))).await;
            state.system_catalog = was;
            if let Err(e) = dropped? {
                fail_statement(state, stream, sqlstate_for(&e), &e).await?;
                return Ok(Err(()));
            }
        }
    }
    Ok(Ok(()))
}

#[allow(clippy::too_many_arguments)]
async fn drop_views<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    names: Vec<String>,
    kind: ViewKind,
    if_exists: bool,
    cascade: bool,
    verb: &str,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    // Locked before what reads them is looked for: a view made meanwhile is
    // found, or dropped with them.
    for name in &names {
        if let Err((code, message)) = rights_in_force::change_view(database, state, name).await {
            return fail_statement(state, stream, code, &message).await;
        }
    }
    let tx = state.current_tx();
    let order = match drop_order(database, &names, Some(kind), if_exists, cascade, tx).await {
        Ok(order) => order,
        Err((code, message)) => return fail_statement(state, stream, code, &message).await,
    };
    // All of it or none: a materialized view whose table was not dropped (its
    // lock was waited for in vain) had lost its query, owner and grants.
    let own_block = tx.is_none() && !order.is_empty();
    if own_block && let Err(e) = begin_own(database, state).await? {
        return fail_statement(state, stream, sqlstate_for(&e), &e).await;
    }
    let _alias = if own_block { own_for_statement(database, state) } else { None };
    let dropped = drop_in_order(database, state, stream, &order).await?.is_ok();
    if own_block && let Err(e) = end_own(database, state, dropped).await? {
        return fail_statement(state, stream, sqlstate_for(&e), &e).await;
    }
    if !dropped {
        return Ok(());
    }
    send_command_complete(stream, verb).await
}

async fn refresh<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    name: String,
    with_data: bool,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let tx = state.current_tx();
    let view = match views::lookup(database, &name, tx).await {
        Ok(Some(view)) if view.kind == ViewKind::Materialized => view,
        // Its rows are right as they are: what it has not kept yet is kept.
        Ok(Some(view)) if view.kind == ViewKind::Rollup => {
            if with_data && let Err((code, message)) = super::declared_partition_statements::rollups::refresh(database, &view, true).await {
                return fail_statement(state, stream, &code, &message).await;
            }
            return send_command_complete(stream, "REFRESH MATERIALIZED VIEW").await;
        }
        Ok(Some(_)) => {
            return fail_statement(state, stream, "0A000", &format!("\"{name}\" is not a materialized view")).await;
        }
        Ok(None) if database.has_table(&name) => {
            return fail_statement(state, stream, "0A000", &format!("\"{name}\" is not a materialized view")).await;
        }
        Ok(None) => {
            return fail_statement(state, stream, "42P01", &format!("relation \"{name}\" does not exist")).await;
        }
        Err(e) => return fail_statement(state, stream, "XX000", &e).await,
    };
    let quoted = views::quote_ident(&name);
    // It is kept as it was written; a name without quotes is asked about and
    // read as the relation is kept.
    let query = crate::core::sql_scan::fold_unquoted_identifiers(&view.definition);
    let mut statements = vec![format!("DELETE FROM {quoted}")];
    if with_data {
        // One made before 1.2.10 may.
        if crate::core::rql::cte::writes_in_a_with(&view.definition) {
            return fail_statement(state, stream, "0A000", "materialized views must not use data-modifying statements in WITH").await;
        }
        let columns = view.columns.iter().map(|n| views::quote_ident(n)).collect::<Vec<_>>().join(", ");
        statements.push(format!("INSERT INTO {quoted} ({columns}) SELECT * FROM ({query}) AS __refresh"));
    }
    // Outside a block the two run as one transaction of their own, so no
    // reader sees the view emptied between them.
    let own_block = state.transaction.is_none();
    if own_block {
        if let Err(e) = open_own_block(database, state).await? {
            return fail_statement(state, stream, sqlstate_for(&e), &e).await;
        }
    }
    let previous = state.refreshing_materialized.replace(name.clone());
    // As the view's owner, whoever refreshes it: the rows are read with its
    // rights and policies, or a superuser's REFRESH showed the view's
    // readers what its owner may not see.
    let (mut failure, before) = match super::policy_paths::enter_owner(database, state, &name).await {
        Ok(before) => (None, before),
        Err((_, message)) => (Some(message), None),
    };
    // Its query is asked for by itself, as when the view was made: under the
    // `SELECT *` it is stored by, a right to some columns was none.
    let around = state.begin_rights();
    if failure.is_none() && with_data {
        let mut refusal = Box::pin(privilege_statements::check(database, state, &query)).await;
        if refusal.is_none() {
            refusal = Box::pin(privilege_statements::called_reads_refusal(database, state, &query)).await;
        }
        failure = refusal.map(|(_, message)| message);
    }
    let mut asked = state.rights.as_ref().map(|rights| {
        rights.note(&name, crate::core::rights::INSERT);
        rights.asked()
    });
    state.rights = around;
    let mut ran = Ok(Ok(String::new()));
    for (n, sql) in statements.iter().enumerate().filter(|_| failure.is_none()) {
        if n > 0 {
            state.asked_rights = asked.take();
        }
        // Its names are the permanent relations', whatever temporary table of
        // the session has one of them.
        resolve_names(state, sql);
        ran = run_as_caller(database, state, sql).await;
        state.names_resolved = false;
        state.asked_rights = None;
        if !matches!(ran, Ok(Ok(_))) {
            break;
        }
    }
    super::policy_paths::leave_definer(state, before);
    state.refreshing_materialized = previous;
    if let Err(e) = ran? {
        failure = Some(e);
    }
    if own_block {
        let ended = Box::pin(super::end_own_block(database, state, failure.is_none())).await;
        if failure.is_none()
            && let Err((_, e)) = ended
        {
            failure = Some(e);
        }
    }
    match failure {
        Some(e) => fail_statement(state, stream, sqlstate_for(&e), &e).await,
        None => send_command_complete(stream, "REFRESH MATERIALIZED VIEW").await,
    }
}

/// `ALTER [MATERIALIZED] VIEW from RENAME TO to`, and `ALTER TABLE` naming a
/// view (`kind` `None`: either kind).
#[allow(clippy::too_many_arguments)]
async fn rename_view<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    from: &str,
    to: &str,
    kind: Option<ViewKind>,
    if_exists: bool,
    verb: &str,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    if let Err((code, message)) = rights_in_force::change_view(database, state, from).await {
        return fail_statement(state, stream, code, &message).await;
    }
    let tx = state.current_tx();
    let view = match views::lookup(database, from, tx).await {
        Ok(Some(view)) => view,
        Ok(None) if database.has_table(from) => {
            let noun = kind.unwrap_or(ViewKind::View).noun();
            return fail_statement(state, stream, "42809", &format!("\"{from}\" is not a {noun}")).await;
        }
        Ok(None) if if_exists => {
            crate::core::notice::push("NOTICE", "00000", format!("relation \"{from}\" does not exist, skipping"));
            return send_command_complete(stream, verb).await;
        }
        Ok(None) => return fail_statement(state, stream, "42P01", &format!("relation \"{from}\" does not exist")).await,
        Err(e) => return fail_statement(state, stream, "XX000", &e).await,
    };
    if let Some(kind) = kind
        && !view.kind.is(kind)
    {
        return fail_statement(state, stream, "42809", &format!("\"{from}\" is not a {}", kind.noun())).await;
    }
    // One that is temporary stays so, under a name beside its own.
    let own = views::is_temporary(from).then(|| crate::core::rql::temp_views::beside(from, to)).flatten();
    let to = own.as_deref().unwrap_or(to);
    if let Err(e) = free_dropped_name(database, state, to).await {
        return fail_statement(state, stream, sqlstate_for(&e), &e).await;
    }
    if own.is_some() && state.temp_tables.iter().any(|t| t.real == to)
        || database.has_table(to) && !(view.kind == ViewKind::Materialized && to == from)
        || matches!(views::lookup(database, to, tx).await, Ok(Some(_)))
        || match Box::pin(sequence_statements::is_sequence(database, to, tx)).await {
            Ok(taken) => taken,
            Err(e) => return fail_statement(state, stream, "XX000", &e).await,
        }
    {
        return fail_statement(state, stream, "42P07", &format!("relation \"{to}\" already exists")).await;
    }
    if view.kind == ViewKind::Materialized {
        let sql = format!("ALTER TABLE {} RENAME TO {}", views::quote_ident(from), views::quote_ident(to));
        if let Err(e) = run_resolved_ddl(database, state, &sql).await? {
            return fail_statement(state, stream, sqlstate_for(&e), &e).await;
        }
    }
    if let Err(e) = views::rename(database, from, to, tx).await {
        return fail_statement(state, stream, sqlstate_for(&e), &e).await;
    }
    if let Err(e) = crate::core::rql::privileges::rename(database, from, to, tx).await {
        return fail_statement(state, stream, sqlstate_for(&e), &e).await;
    }
    #[cfg(feature = "columnar")]
    if own.is_none()
        && let Err(e) = super::declared_partition_statements::settling::view_renamed(database, tx, from, to).await
    {
        return fail_statement(state, stream, sqlstate_for(&e), &e).await;
    }
    send_command_complete(stream, verb).await
}

/// What an `ALTER TABLE` of a table's columns does to the views that name
/// them. A view's query is kept as text, and went on over whatever had the
/// name next, another column too.
pub(super) enum ColumnChange {
    /// No view names a column it changes.
    Unseen,
    /// It may not run.
    Refused(&'static str, String),
    /// Views that read a renamed column under its new name, and still show
    /// what they showed.
    Renamed(Vec<Followed>),
    /// Views that go before it does, those that read others first.
    Dropped(Vec<ViewDef>),
}

/// A view that follows a rename.
pub(super) struct Followed {
    view: ViewDef,
    /// The columns its query was described with, when it could be.
    shown: Option<Vec<String>>,
}

/// The columns `view`'s query is described with; `None` when it cannot be
/// without running it.
async fn described(database: &Arc<Database>, view: &ViewDef, tx: Option<TxId>) -> Option<Vec<String>> {
    Some(described_fields(database, view, tx).await?.into_iter().map(|(n, _)| n).collect())
}

/// [`described`], with the columns' types.
async fn described_fields(database: &Arc<Database>, view: &ViewDef, tx: Option<TxId>) -> Option<Vec<(String, DbType)>> {
    let typed = Box::pin(crate::core::rql::user_types::run_view(database, &view.definition, tx)).await.ok()?;
    let typed = typed.unwrap_or_else(|| view.definition.clone());
    let expanded = views::expand(database, &typed, tx, Default::default()).await.ok()?;
    let mut text = expanded.unwrap_or(typed);
    if view.kind == ViewKind::Rollup {
        text = crate::core::rql::rollups::counted(&text);
    }
    match Box::pin(describe_query(database, &text)).await {
        Ok(Some((fields, true))) if !fields.is_empty() => Some(fields),
        _ => None,
    }
}

/// Whether the `ALTER TABLE` `stmt` drops `column` with `CASCADE`.
fn drops_with_cascade(stmt: &str, column: &str) -> bool {
    use crate::core::rql::lock_set::{Tok, column_key, is_kw, tokens_spanned};
    let (toks, _) = tokens_spanned(stmt);
    let kw = |i: usize, word: &str| toks.get(i).is_some_and(|t| is_kw(t, word));
    (0..toks.len()).any(|i| {
        let mut at = i + 1;
        if kw(at, "COLUMN") {
            at += 1;
        }
        if kw(at, "IF") && kw(at + 1, "EXISTS") {
            at += 2;
        }
        let named = matches!(toks.get(at), Some(Tok::Word { text, quoted }) if column_key(text, *quoted).eq_ignore_ascii_case(column));
        kw(i, "DROP") && named && kw(at + 1, "CASCADE")
    })
}

/// What `stmt`, an `ALTER TABLE` of the first of `tables`, does to the views
/// over any of them, whose columns it changes alike; `except` is a view the
/// caller makes again itself. Nothing is changed yet.
pub(super) async fn column_change(
    database: &Arc<Database>,
    stmt: &str,
    tables: &[&str],
    except: Option<&str>,
    tx: Option<TxId>,
) -> ColumnChange {
    use crate::core::rql::lexer_alter::{AlterAction, parse_alter_table_actions};
    let holds = |word: &[u8]| crate::core::sql_scan::contains_ignore_ascii_case(stmt, word);
    let Some(table) = tables.first().copied() else { return ColumnChange::Unseen };
    if !(holds(b"RENAME") || holds(b"DROP") || holds(b"TYPE") || holds(b"EXPRESSION")) || !views::has_any(database) {
        return ColumnChange::Unseen;
    }
    // (What does not parse is the engine's to refuse.)
    let text = crate::core::rql::lexer_s1::strip_sql_comments(stmt);
    let Ok(actions) = parse_alter_table_actions(&crate::core::sql_scan::fold_core_statement(&text)) else { return ColumnChange::Unseen };
    let all = match views::load_every(database, tx).await {
        Ok(all) => all,
        Err(e) => return ColumnChange::Refused("XX000", e),
    };
    let lower: Vec<String> = tables.iter().map(|t| t.to_ascii_lowercase()).collect();
    let readers: Vec<&ViewDef> = all
        .iter()
        .filter(|v| v.deps.iter().any(|d| lower.contains(d)) && !except.is_some_and(|e| e.eq_ignore_ascii_case(&v.name)))
        .collect();
    if readers.is_empty() {
        return ColumnChange::Unseen;
    }
    let has = |relation: &str, column: &str| {
        all.iter().any(|v| v.name.eq_ignore_ascii_case(relation) && v.columns.iter().any(|c| c.eq_ignore_ascii_case(column)))
            || database.schema_view(relation).is_some_and(|v| v.schema().fields.iter().any(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(column)))
    };
    let mut going: Vec<String> = Vec::new();
    for action in &actions {
        let computes_anew = matches!(&action.action, AlterAction::AlterColumn { detail, .. }
            if crate::core::rql::executor::set_expression::clause(detail).is_some());
        let column = match &action.action {
            AlterAction::AlterColumn { name, .. } if computes_anew => name,
            AlterAction::RenameColumn { from, .. } => from,
            AlterAction::DropColumn { name, .. } => name,
            AlterAction::AlterColumn { name, detail } if detail.trim_start().get(..4).is_some_and(|d| d.eq_ignore_ascii_case("TYPE")) => name,
            _ => continue,
        };
        // (One that is not there is the engine's to say.)
        if !has(table, column) {
            continue;
        }
        // Every one that reads the table is asked: the new name may be in a
        // query that does not have the old one.
        if let AlterAction::RenameColumn { from, to } = &action.action {
            if actions.len() > 1 {
                return ColumnChange::Refused(
                    "0A000",
                    format!("RENAME COLUMN of table \"{table}\", which views read, is not supported beside other actions: write it alone"),
                );
            }
            let renamed = match views::rename_column(database, tables, from, to, except, tx).await {
                Ok(renamed) => renamed,
                Err((code, message)) => return ColumnChange::Refused(code, message),
            };
            let mut out = Vec::with_capacity(renamed.len());
            for view in renamed {
                let shown = match all.iter().find(|v| v.name == view.name) {
                    Some(before) => described(database, before, tx).await,
                    None => None,
                };
                out.push(Followed { view, shown });
            }
            return if out.is_empty() { ColumnChange::Unseen } else { ColumnChange::Renamed(out) };
        }
        // With `CASCADE` the generated columns that read it go as well, and
        // with them the views that read those.
        let mut columns = vec![column.clone()];
        if matches!(&action.action, AlterAction::DropColumn { cascade: true, .. })
            && let Some(view) = database.schema_view(table)
        {
            columns.extend(crate::core::rql::executor::generated_over(view.schema(), column));
        }
        let naming: Vec<&ViewDef> = readers
            .iter()
            .copied()
            // (A view reads the values there are; what a rollup keeps was made
            // of the ones before.)
            .filter(|v| !computes_anew || v.rollup.is_some())
            .filter(|v| tables.iter().any(|t| columns.iter().any(|c| views::names_column(&v.definition, t, c, &has))))
            .collect();
        let Some(view) = naming.first() else { continue };
        let (noun, view) = (view.kind.noun(), &view.name);
        match &action.action {
            AlterAction::DropColumn { .. } if drops_with_cascade(&text, column) => {
                for view in naming {
                    if !going.contains(&view.name) {
                        crate::core::notice::push("NOTICE", "00000", format!("drop cascades to {} {}", view.kind.noun(), view.name));
                        going.push(view.name.clone());
                    }
                }
            }
            AlterAction::DropColumn { .. } => {
                return ColumnChange::Refused(
                    "2BP01",
                    format!(
                        "cannot drop column {column} of table {table} because other objects depend on it: {noun} {view} depends on column \
                         {column} of table {table} (use DROP ... CASCADE to drop the dependent objects too)"
                    ),
                );
            }
            _ if computes_anew => {
                return ColumnChange::Refused(
                    "0A000",
                    format!(
                        "ALTER COLUMN {column} SET EXPRESSION is not supported while the rollup \"{view}\" reads the column: drop the \
                         rollup first and make it again afterwards"
                    ),
                );
            }
            _ => {
                return ColumnChange::Refused(
                    "0A000",
                    format!("cannot alter type of a column used by a view or rule: {noun} \"{view}\" depends on column \"{column}\""),
                );
            }
        }
    }
    if going.is_empty() {
        return ColumnChange::Unseen;
    }
    match drop_order(database, &going, None, true, true, tx).await {
        Ok(order) => ColumnChange::Dropped(order),
        Err((code, message)) => ColumnChange::Refused(code, message),
    }
}

/// How often a statement's views are read again because they changed while
/// it waited for their tables.
const VIEW_TURNS: usize = 5;

/// `stmt` with the views it reads written out (`views::expand`), the tables
/// they read locked for it. An `ALTER TABLE … RENAME COLUMN` that it waited
/// for has given a view another text, and what was written out before the
/// wait named a column that was gone. `snapshots`: the statement's mark from
/// before it read any catalogue (`statement_snapshot::mark`).
pub(super) async fn expand_locked(
    database: &Arc<Database>,
    state: &SessionState,
    stmt: &str,
    options: views::ExpandOptions<'_>,
    snapshots: usize,
) -> Result<Option<String>, (&'static str, String)> {
    // All that a statement which names no view pays.
    if !views::may_name_a_view(database, stmt).await {
        return Ok(None);
    }
    Box::pin(expand_and_lock(database, state, stmt, options, snapshots)).await
}

async fn expand_and_lock(
    database: &Arc<Database>,
    state: &SessionState,
    stmt: &str,
    options: views::ExpandOptions<'_>,
    snapshots: usize,
) -> Result<Option<String>, (&'static str, String)> {
    use crate::core::mvcc::Visibility;
    use crate::core::rql::declared_partitions::Settled;
    use crate::core::rql::statement_snapshot;
    let tx = state.current_tx();
    // The views as they are now, in a `REPEATABLE READ` block too: its
    // snapshot is of the rows, and the tables have the columns of now.
    let expand = || {
        let manager = &database.transactions;
        let now = tx.map(|tx| Visibility::for_snapshot(manager.snapshot_now(tx), manager.clone()));
        statement_snapshot::under(now, views::expand(database, stmt, tx, options))
    };
    let mut read_at = Settled::mark_of(database, views::VIEW_TABLE);
    let mut temporary_at = database.views.temporary.generation();
    let mut expanded = expand().await?;
    // (A block that failed answers nothing, and waits for nobody.)
    if expanded.is_none() || state.transaction.as_ref().is_some_and(|t| t.failed) {
        return Ok(expanded);
    }
    for _ in 0..VIEW_TURNS {
        let Some(text) = expanded.as_deref() else { break };
        let locked = crate::core::rql::executor::lock_statement_set(database, text).await;
        locked.map_err(|e| (sqlstate_for(&e), e))?;
        if read_at.still(database) && database.views.temporary.generation() == temporary_at {
            break;
        }
        read_at = Settled::mark_of(database, views::VIEW_TABLE);
        temporary_at = database.views.temporary.generation();
        let again = expand().await?;
        if again == expanded {
            break;
        }
        expanded = again;
    }
    // The rows are read as of after the wait: the reads of the catalogue
    // before it may have taken a block's snapshot for the statement.
    statement_snapshot::rewind(snapshots);
    Ok(expanded)
}

/// What `change` does to the views before the `ALTER TABLE` runs, in the
/// transaction it runs in.
pub(super) async fn before_columns_change(
    database: &Arc<Database>,
    state: &mut SessionState,
    change: &ColumnChange,
) -> io::Result<Result<(), (String, String)>> {
    let ColumnChange::Dropped(order) = change else { return Ok(Ok(())) };
    let mut said = std::io::Cursor::new(Vec::<u8>::new());
    Ok(match drop_in_order(database, state, &mut said, order).await? {
        Ok(()) => Ok(()),
        Err(()) => Err(error_in(said.get_ref()).unwrap_or_else(|| ("XX000".to_string(), "a view could not be dropped".to_string()))),
    })
}

/// What `change` does to them once it has run: each view that follows a
/// rename is kept as it reads now, and is asked whether it shows what it did.
pub(super) async fn after_columns_change(database: &Arc<Database>, tx: Option<TxId>, change: &ColumnChange) -> Result<(), (String, String)> {
    let ColumnChange::Renamed(followed) = change else { return Ok(()) };
    for one in followed {
        views::store(database, &one.view, true, tx).await.map_err(|e| (sqlstate_for(&e).to_string(), e))?;
    }
    for one in followed {
        if one.shown.is_some() && described(database, &one.view, tx).await != one.shown {
            let (noun, name) = (one.view.kind.noun(), &one.view.name);
            return Err((
                "0A000".to_string(),
                format!("the query of {noun} \"{name}\" does not follow the renamed column; drop the {noun} first and create it again"),
            ));
        }
    }
    Ok(())
}

/// An `ALTER TABLE` of a column that views name: it and what it does to them,
/// as one transaction. `Ok(false)` when no view is concerned.
async fn alter_columns<S>(database: &Arc<Database>, state: &mut SessionState, stream: &mut S, stmt: &str, table: &str) -> io::Result<bool>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let mut change = column_change(database, stmt, &[table], None, state.current_tx()).await;
    match &change {
        ColumnChange::Unseen => return Ok(false),
        ColumnChange::Refused(code, message) => {
            fail_statement(state, stream, code, message).await?;
            return Ok(true);
        }
        _ => {}
    }
    if read_only(state) {
        fail_statement(state, stream, "25006", &read_only_message("ALTER TABLE")).await?;
        return Ok(true);
    }
    // It is run below as the engine's own: what its USING reads is asked here,
    // which a client's block has not done yet. (A PL/pgSQL call is run before
    // the scan where that is possible, as what a superuser may call.)
    if policy_paths::works_out_values(database, stmt)
        && let Some((code, message)) = Box::pin(policy_paths::kept_values_refusal(database, state, stmt)).await
        && (policy_paths::held_role(state) || code != "0A000" || !message.starts_with("PL/pgSQL function "))
    {
        fail_statement(state, stream, code, &message).await?;
        return Ok(true);
    }
    // A policy that cannot follow the rename refuses it, as it does where no
    // view is concerned: a block asks here before it asks the policies.
    if let Some((of, from, to)) = renamed_column(database, stmt)
        && let Err((code, message)) = crate::core::rql::policies::rename_column(database, &of, &from, &to, state.current_tx(), false).await
    {
        fail_statement(state, stream, code, &message).await?;
        return Ok(true);
    }
    // What is said on the way is said with the statement's own completion.
    let notices = crate::core::notice::hold();
    let own_block = state.transaction.is_none();
    if own_block && let Err(e) = open_own_block(database, state).await? {
        drop(notices);
        fail_statement(state, stream, sqlstate_for(&e), &e).await?;
        return Ok(true);
    }
    let lost = |e: io::Error| Err(("XX000".to_string(), e.to_string()));
    // The views as they are under the table's lock: another rename that this
    // one waited for gave them a text, and the one read before it, stored
    // over that, named a column that was gone for good.
    let mut result = Ok(());
    if matches!(change, ColumnChange::Renamed(_)) {
        use crate::core::mvcc::table_locks::TableMode;
        let locked = database.lock_table(table, crate::core::mvcc::owner::ensure(), TableMode::AccessExclusive).await;
        result = locked.map_err(|e| (sqlstate_for(&e).to_string(), e));
        if result.is_ok() {
            let tx = state.current_tx();
            let manager = &database.transactions;
            let now = tx.map(|tx| crate::core::mvcc::Visibility::for_snapshot(manager.snapshot_now(tx), manager.clone()));
            change = crate::core::rql::statement_snapshot::under(now, column_change(database, stmt, &[table], None, tx)).await;
            if let ColumnChange::Refused(code, message) = &change {
                result = Err((code.to_string(), message.clone()));
            }
        }
    }
    if result.is_ok() {
        result = before_columns_change(database, state, &change).await.unwrap_or_else(lost);
    }
    if result.is_ok() {
        // (Its names are the tables' own by now: a temporary table's is written.)
        result = match run_resolved_ddl(database, state, stmt).await {
            Ok(Ok(_)) => Ok(()),
            Ok(Err(message)) => {
                let code = state.statement_sqlstate.take().filter(|c| state.statement_failed && c != "XX000");
                Err((code.unwrap_or_else(|| sqlstate_for(&message).to_string()), message))
            }
            Err(e) => lost(e),
        };
    }
    if result.is_ok() {
        result = after_columns_change(database, state.current_tx(), &change).await;
    }
    if own_block {
        // The locks it kept go with the block.
        state.kept_ddl_locks = false;
        let ended = Box::pin(super::end_own_block(database, state, result.is_ok())).await;
        if result.is_ok()
            && let Err((code, message)) = ended
        {
            result = Err((code.to_string(), message));
        }
    }
    drop(notices);
    match result {
        Ok(()) => send_command_complete(stream, "ALTER TABLE").await?,
        Err((code, message)) => fail_statement(state, stream, &code, &message).await?,
    }
    Ok(true)
}

/// The refusal of a `TRUNCATE` of what is no table: a view, a materialized one
/// too, a sequence or an index. Asked before any right to it, as PostgreSQL
/// does.
pub(super) async fn truncate_refusal(database: &Arc<Database>, state: &SessionState, stmt: &str) -> Option<views::Refusal> {
    let Some(Ok(truncate)) = crate::core::rql::truncate::parse(stmt) else { return None };
    let tx = state.current_tx();
    for name in &truncate.tables {
        let table = database.resolve_key(name).is_some();
        let other = match views::lookup(database, name, tx).await {
            Ok(Some(_)) => true,
            Ok(None) => {
                !table && (crate::core::rql::sequence_catalog::exists(database, name, tx).await || database.index_owner(name).is_some())
            }
            Err(e) => return Some(("XX000", e)),
        };
        if other {
            return Some(("42809", format!("\"{name}\" is not a table")));
        }
        // (One that is nowhere is refused by who runs the statement.)
        if !table {
            return None;
        }
    }
    None
}

/// The view guards on table DDL: a table may not take a view's name, `DROP
/// TABLE` and `ALTER TABLE` of a view are refused (as PostgreSQL's 42809) or,
/// for a rename, done as the view's, a table views read is not dropped from
/// under them (2BP01, or with `CASCADE` they go first), and a renamed table's
/// views follow it. `Ok(true)` when the statement was answered here.
pub(super) async fn guard_table_ddl<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    stmt: &str,
    ddl: TableDdl,
) -> io::Result<bool>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let tx = state.current_tx();
    match ddl {
        TableDdl::Create { name, if_not_exists } => {
            if !matches!(views::lookup(database, &name, tx).await, Ok(Some(_))) {
                return Ok(false);
            }
            if if_not_exists {
                crate::core::notice::push("NOTICE", "42P07", format!("relation \"{name}\" already exists, skipping"));
                send_command_complete(stream, "CREATE TABLE").await?;
            } else {
                fail_statement(state, stream, "42P07", &format!("relation \"{name}\" already exists")).await?;
            }
            Ok(true)
        }
        TableDdl::Drop { names, cascade, .. } => {
            let found = views::views_among(database, &names, tx).await.unwrap_or_default();
            if let Some(view) = found.first() {
                let (code, message) = super::index_statements::wrong_kind(database, &view.name, "table", tx)
                    .await
                    .unwrap_or_else(|| ("42809", format!("\"{}\" is not a table", view.name)));
                fail_statement(state, stream, code, &message).await?;
                return Ok(true);
            }
            let tables: Vec<String> = names.iter().filter(|n| database.has_table(n)).cloned().collect();
            if tables.is_empty() {
                return Ok(false);
            }
            // The views reading the tables, which go first with CASCADE.
            let all = views::load_every(database, tx).await.unwrap_or_default();
            let readers: Vec<String> = all
                .iter()
                .filter(|v| v.deps.iter().any(|d| tables.iter().any(|t| t.eq_ignore_ascii_case(d))))
                .map(|v| v.name.clone())
                .collect();
            if readers.is_empty() {
                return Ok(false);
            }
            if !cascade {
                let table = tables
                    .iter()
                    .find(|t| all.iter().any(|v| readers.contains(&v.name) && v.deps.contains(&t.to_ascii_lowercase())))
                    .cloned()
                    .unwrap_or_default();
                fail_statement(
                    state,
                    stream,
                    "2BP01",
                    &format!(
                        "cannot drop table {table} because other objects depend on it: view {} depends on table \
                         {table} (use DROP ... CASCADE to drop the dependent objects too)",
                        readers[0]
                    ),
                )
                .await?;
                return Ok(true);
            }
            for reader in &readers {
                crate::core::notice::push("NOTICE", "00000", format!("drop cascades to view {reader}"));
            }
            let order = match drop_order(database, &readers, None, true, true, tx).await {
                Ok(order) => order,
                Err((code, message)) => {
                    fail_statement(state, stream, code, &message).await?;
                    return Ok(true);
                }
            };
            if drop_in_order(database, state, stream, &order).await?.is_err() {
                return Ok(true);
            }
            Ok(false)
        }
        TableDdl::Alter { name, rename_to } => {
            if let Ok(Some(view)) = views::lookup(database, &name, tx).await {
                let options = views::altered_options(stmt).filter(|change| {
                    view.kind == ViewKind::View
                        || view.kind == ViewKind::Materialized && matches!(change, Ok(ViewStatement::RenameColumn { .. }))
                });
                match rename_to {
                    Some(to) => {
                        let verb = "ALTER TABLE";
                        rename_view(database, state, stream, &name, &to, None, false, verb).await?;
                    }
                    None if let Some((code, message)) = super::alter_forms::not_on_a(view.kind.noun(), &name, stmt) => {
                        fail_statement(state, stream, code, &message).await?;
                    }
                    None if options.is_some() => {
                        if read_only(state) {
                            fail_statement(state, stream, "25006", &read_only_message("ALTER TABLE")).await?;
                            return Ok(true);
                        }
                        if let Some((code, message)) = privilege_statements::require_view_owner(database, state, std::slice::from_ref(&name)).await {
                            fail_statement(state, stream, code, &message).await?;
                            return Ok(true);
                        }
                        match options {
                            Some(Ok(ViewStatement::Options { options, .. })) => {
                                alter_settings(database, state, stream, &name, false, ViewChange::Options(options), "ALTER TABLE").await?;
                            }
                            Some(Ok(ViewStatement::ColumnDefault { column, value, .. })) => {
                                let change = ViewChange::Default { column, value };
                                Box::pin(alter_settings(database, state, stream, &name, false, change, "ALTER TABLE")).await?;
                            }
                            Some(Ok(ViewStatement::RenameColumn { from, to, .. })) => {
                                Box::pin(rename_view_column(database, state, stream, &name, &from, &to, false, "ALTER TABLE")).await?;
                            }
                            Some(Err((code, message))) => fail_statement(state, stream, code, &message).await?,
                            _ => {}
                        }
                    }
                    None => {
                        let noun = view.kind.noun();
                        fail_statement(
                            state,
                            stream,
                            "42809",
                            &format!(
                                "\"{name}\" is not a table (ALTER {} supports RENAME TO{})",
                                noun.to_ascii_uppercase(),
                                if view.kind == ViewKind::View { ", RENAME COLUMN, ALTER COLUMN … DEFAULT and SET (…) of its options" } else { "" }
                            ),
                        )
                        .await?;
                    }
                }
                return Ok(true);
            }
            let Some(to) = rename_to else {
                // A settling table is altered with what is beside it, the
                // view of both among that (`settling::statement`).
                #[cfg(feature = "columnar")]
                if super::declared_partition_statements::settling::is_one(database, &name, tx).await {
                    return Ok(false);
                }
                return alter_columns(database, state, stream, stmt, &name).await;
            };
            if views::dependents(database, &name, tx).await.unwrap_or_default().is_empty() {
                return Ok(false);
            }
            // The rename, then its views pointed at the new name.
            match run_internal_ddl(database, state, stmt).await? {
                Ok(_) => {}
                Err(e) => {
                    fail_statement(state, stream, sqlstate_for(&e), &e).await?;
                    return Ok(true);
                }
            }
            if let Err(e) = views::retarget_dependents(database, &name, &to, tx).await {
                fail_statement(state, stream, sqlstate_for(&e), &e).await?;
                return Ok(true);
            }
            send_command_complete(stream, "ALTER TABLE").await?;
            Ok(true)
        }
    }
}
