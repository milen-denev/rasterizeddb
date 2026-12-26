//! The view statements and the view guards on table DDL, answered above the
//! engine (`core::rql::views` holds the catalogue and the expansion).

use super::*;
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

async fn run_held(database: &Arc<Database>, state: &mut SessionState, sql: &str, client_text: bool) -> io::Result<Result<String, String>> {
    let mut sink = std::io::Cursor::new(Vec::<u8>::new());
    let was_internal = std::mem::replace(&mut state.view_internal, true);
    let was_client = std::mem::replace(&mut state.client_text, client_text);
    // Its rows to this buffer, never a native session's answer.
    let was_capturing = std::mem::replace(&mut state.native_capture, false);
    let kept_result = state.native_result.take();
    let ran = internal_run(Box::pin(execute_single_statement(database, state, &mut sink, sql, &[], true))).await;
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
pub(super) async fn run_internal_ddl(database: &Arc<Database>, state: &mut SessionState, sql: &str) -> io::Result<Result<String, String>> {
    run_ddl_held(database, state, sql, false).await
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
    let result = if let Some(drops) = deferred_drops(database, root, sql) {
        transactional = true;
        Ok(match drops {
            Ok(drops) => {
                use crate::core::rights::{Runs, Step, held};
                let tx = state.current_tx().unwrap_or(root);
                let runs = if client_text { state.opens(database, sql) } else { Runs::Unasked(Step::EngineDdl) };
                held(runs, database.block_drop_defer(root, tx, drops)).await.map(|_| "DROP TABLE".to_string())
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

/// [`run_as_caller`] for a query: the column names its `RowDescription` gave.
async fn run_for_view_described(
    database: &Arc<Database>,
    state: &mut SessionState,
    sql: &str,
) -> io::Result<Result<Vec<String>, String>> {
    let mut sink = std::io::Cursor::new(Vec::<u8>::new());
    let client_text = state.role_rights();
    let was_internal = std::mem::replace(&mut state.view_internal, true);
    let was_client = std::mem::replace(&mut state.client_text, client_text);
    // Its rows to this buffer, never a native session's answer.
    let was_capturing = std::mem::replace(&mut state.native_capture, false);
    let kept_result = state.native_result.take();
    let ran = internal_run(Box::pin(execute_single_statement(database, state, &mut sink, sql, &[], false))).await;
    state.native_capture = was_capturing;
    state.native_result = kept_result;
    state.view_internal = was_internal;
    state.client_text = was_client;
    ran?;
    if state.statement_failed {
        return Ok(Err(state.statement_error.clone().unwrap_or_else(|| "statement failed".to_string())));
    }
    Ok(Ok(row_description_names(sink.get_ref())))
}

/// The column names of the first `RowDescription` in a run's output.
fn row_description_names(bytes: &[u8]) -> Vec<String> {
    let mut at = 0;
    while at + 5 <= bytes.len() {
        let kind = bytes[at];
        let len = u32::from_be_bytes([bytes[at + 1], bytes[at + 2], bytes[at + 3], bytes[at + 4]]) as usize;
        let end = (at + 1 + len).min(bytes.len());
        if kind == b'T' && at + 7 <= end {
            let count = u16::from_be_bytes([bytes[at + 5], bytes[at + 6]]) as usize;
            let mut names = Vec::with_capacity(count);
            let mut i = at + 7;
            for _ in 0..count {
                let Some(nul) = bytes[i..end].iter().position(|b| *b == 0) else {
                    break;
                };
                names.push(String::from_utf8_lossy(&bytes[i..i + nul]).into_owned());
                // The name, its NUL, and 18 bytes of type information.
                i += nul + 1 + 18;
            }
            return names;
        }
        at = end.max(at + 5);
    }
    Vec::new()
}

/// Reports a failure a [`run_internal`] statement already recorded, or one
/// of the steps around it, which record nothing: the block fails either way.
async fn report_run_failure<S>(state: &mut SessionState, stream: &mut S, message: &str) -> io::Result<()>
where
    S: AsyncWrite + Unpin,
{
    if state.transaction.as_ref().is_some_and(|t| !t.failed) {
        return fail_statement(state, stream, sqlstate_for(message), message).await;
    }
    refuse_message(&mut state.error_in_batch, stream, sqlstate_for(message), message).await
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

/// The view statements: `CREATE [OR REPLACE] [MATERIALIZED] VIEW`, `DROP
/// [MATERIALIZED] VIEW`, `REFRESH MATERIALIZED VIEW`, `ALTER … VIEW …
/// RENAME TO`.
pub(super) async fn handle_view_statement<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    parsed: Result<ViewStatement, views::Refusal>,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let statement = match parsed {
        Ok(statement) => statement,
        Err((code, message)) => return fail_statement(state, stream, code, &message).await,
    };
    let verb = match &statement {
        ViewStatement::Create { kind: ViewKind::View, .. } => "CREATE VIEW",
        ViewStatement::Create { .. } => "CREATE MATERIALIZED VIEW",
        ViewStatement::Drop { kind: ViewKind::View, .. } => "DROP VIEW",
        ViewStatement::Drop { .. } => "DROP MATERIALIZED VIEW",
        ViewStatement::Refresh { .. } => "REFRESH MATERIALIZED VIEW",
        ViewStatement::Rename { kind: ViewKind::View, .. } => "ALTER VIEW",
        ViewStatement::Rename { .. } => "ALTER MATERIALIZED VIEW",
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
            ViewStatement::Create { name, or_replace: true, .. } => vec![name.clone()],
            ViewStatement::Create { .. } => Vec::new(),
        };
        if let Some((code, message)) = privilege_statements::require_view_owner(database, state, &owned).await {
            return fail_statement(state, stream, code, &message).await;
        }
    }
    match statement {
        ViewStatement::Create { name, columns, query, or_replace, kind, if_not_exists, with_data, every } => {
            create_view(database, state, stream, name, columns, query, or_replace, kind, if_not_exists, with_data, every).await
        }
        ViewStatement::Drop { names, kind, if_exists, cascade } => {
            drop_views(database, state, stream, names, kind, if_exists, cascade, verb).await
        }
        ViewStatement::Refresh { name, with_data } => refresh(database, state, stream, name, with_data).await,
        ViewStatement::Rename { from, to, kind, if_exists } => {
            rename_view(database, state, stream, &from, &to, Some(kind), if_exists, verb).await
        }
    }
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
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let tx = state.current_tx();
    let existing = match views::lookup(database, &name, tx).await {
        Ok(existing) => existing,
        Err(e) => return fail_statement(state, stream, "XX000", &e).await,
    };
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

    // Every relation the query names must exist, and must not be the view.
    let deps = views::query_deps(&query);
    if deps.iter().any(|d| d.eq_ignore_ascii_case(&name)) {
        return fail_statement(
            state,
            stream,
            "42P17",
            &format!("infinite recursion detected: the query of view \"{name}\" reads the view itself"),
        )
        .await;
    }
    for dep in &deps {
        if !relation_exists(database, dep, tx).await {
            return fail_statement(state, stream, "42P01", &format!("relation \"{dep}\" does not exist")).await;
        }
    }
    // The creator must hold SELECT on what the view reads, as PostgreSQL
    // asks: the view's readers read it with its owner's rights, so a view
    // over a table its creator could not read was a way to read any table.
    let refusal = match kind {
        ViewKind::View => privilege_statements::check_of_a_view(database, state, &query).await,
        _ => privilege_statements::check(database, state, &query).await,
    };
    if let Some((code, message)) = refusal {
        return fail_statement(state, stream, code, &message).await;
    }
    // One that keeps its rows keeps what the functions it calls read too.
    if kind != ViewKind::View
        && let Some((code, message)) = Box::pin(privilege_statements::called_reads_refusal(database, state, &query)).await
    {
        return fail_statement(state, stream, code, &message).await;
    }

    // The columns, as the query describes them. Its own calls are read before
    // the views are written out in it: those of a view are its owner's.
    let writers = state.writers();
    let marked = crate::core::rql::functions::marked_for(database, &query, &writers, tx);
    let marked = match Box::pin(marked).await {
        Ok(marked) => marked.unwrap_or_else(|| query.clone()),
        Err(e) => return fail_statement(state, stream, "XX000", &e).await,
    };
    let written_out = views::expand(database, &marked, tx, Default::default()).await;
    let expanded = match written_out {
        Ok(text) => text.unwrap_or(marked),
        Err((code, message)) => return fail_statement(state, stream, code, &message).await,
    };
    let described: Vec<String> = match Box::pin(describe_query(database, &expanded)).await {
        Ok(Some((fields, true))) if !fields.is_empty() => fields.into_iter().map(|(n, _)| n).collect(),
        Ok(_) => {
            // Not describable without running: run it for no rows, which
            // reports the query's own error, or its columns.
            // A `WITH` stays outside the derived table (`SELECT * FROM (WITH
            // …)` is not read here): its definitions, then the outer query
            // probed.
            let probe = match crate::core::rql::cte::split_with(expanded.trim()) {
                Ok(Some((defs, outer))) => {
                    let defs: Vec<String> = defs
                        .iter()
                        .map(|d| {
                            let columns = d.columns.as_ref().map(|c| format!(" ({})", c.join(", "))).unwrap_or_default();
                            format!("{}{} AS ({})", d.name, columns, d.body)
                        })
                        .collect();
                    format!("WITH {} SELECT * FROM ({outer}) AS __view_probe LIMIT 0", defs.join(", "))
                }
                _ => format!("SELECT * FROM ({expanded}) AS __view_probe LIMIT 0"),
            };
            // The query was asked for; `expanded` names what its views read.
            // (That of a view as one that is not run.)
            if kind != ViewKind::View || Box::pin(privilege_statements::check(database, state, &query)).await.is_none() {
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
                Ok(columns) if !columns.is_empty() => columns,
                Ok(_) => {
                    return fail_statement(
                        state,
                        stream,
                        "0A000",
                        &format!("the columns of the query of {} \"{name}\" could not be determined", kind.noun()),
                    )
                    .await;
                }
                Err(e) => return report_run_failure(state, stream, &e).await,
            }
        }
        Err(e) => return fail_statement(state, stream, "XX000", &e.to_string()).await,
    };
    let inner: Vec<String> = described;
    let mut names = inner.clone();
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
            names[at] = column.clone();
        }
    }
    let mut seen: Vec<&str> = Vec::new();
    for n in &names {
        if seen.contains(&n.as_str()) {
            return fail_statement(state, stream, "42701", &format!("column \"{n}\" specified more than once")).await;
        }
        seen.push(n);
    }
    // A column list renames positionally: an outer select over the query,
    // reading each inner column by the name it is described with.
    let renamed = names != inner;
    if renamed {
        let mut inner_seen: Vec<&str> = Vec::new();
        for n in &inner {
            if inner_seen.contains(&n.as_str()) {
                return fail_statement(
                    state,
                    stream,
                    "0A000",
                    &format!("a view whose query returns the column \"{n}\" twice cannot be renamed by a column list yet"),
                )
                .await;
            }
            inner_seen.push(n);
        }
    }
    let definition = if renamed {
        let items: Vec<String> = inner
            .iter()
            .zip(&names)
            .map(|(from, to)| format!("__v.{} AS {}", views::quote_ident(from), views::quote_ident(to)))
            .collect();
        format!("SELECT {} FROM ({}) AS __v", items.join(", "), query)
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
                    &format!("cannot change name of view column \"{old}\" to \"{new}\""),
                )
                .await;
            }
        }
    }

    if kind == ViewKind::Rollup {
        let view = ViewDef { name, kind, definition, columns: names, deps, rollup: None };
        return match super::declared_partition_statements::rollups::create(database, state, view, &query, every, with_data).await? {
            Ok(()) => send_command_complete(stream, "CREATE MATERIALIZED VIEW").await,
            Err((code, message)) => fail_statement(state, stream, &code, &message).await,
        };
    }
    let view = ViewDef { name: name.clone(), kind, definition: definition.clone(), columns: names.clone(), deps, rollup: None };
    let tag = if kind == ViewKind::Materialized {
        // The table, filled by the query (expanded, so a view it reads is
        // read as one), then its row.
        let column_list = names.iter().map(|n| views::quote_ident(n)).collect::<Vec<_>>().join(", ");
        let ctas = format!(
            "CREATE TABLE {} ({}) AS {}{}",
            views::quote_ident(&name),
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
            Err(e) => return report_run_failure(state, stream, &e).await,
        }
    } else {
        "CREATE VIEW".to_string()
    };
    if let Err(e) = views::store(database, &view, existing.is_some(), tx).await {
        return fail_statement(state, stream, sqlstate_for(&e), &e).await;
    }
    // A materialized view reports its rows as `SELECT n`, as PostgreSQL's.
    let tag = if kind == ViewKind::View || tag.starts_with("SELECT") { tag } else { "SELECT 0".to_string() };
    send_command_complete(stream, &tag).await
}

/// The views to drop for `names`: each named one (checked to be of `kind`),
/// and with `cascade` every view that reads one of them, transitively; the
/// dependents first. `Err` for a refusal.
async fn drop_order(
    database: &Arc<Database>,
    names: &[String],
    kind: Option<ViewKind>,
    if_exists: bool,
    cascade: bool,
    tx: Option<TxId>,
) -> Result<Vec<ViewDef>, views::Refusal> {
    let all = views::load(database, None, tx).await.map_err(|e| ("XX000", e))?;
    let mut targets: Vec<ViewDef> = Vec::new();
    for name in names {
        match all.iter().find(|v| v.name == *name) {
            Some(view) => {
                if let Some(kind) = kind
                    && !view.kind.is(kind)
                {
                    return Err(("42809", format!("\"{name}\" is not a {}", kind.noun())));
                }
                targets.push(view.clone());
            }
            None if if_exists => {
                let noun = kind.unwrap_or(ViewKind::View).noun();
                crate::core::notice::push("NOTICE", "00000", format!("{noun} \"{name}\" does not exist, skipping"));
            }
            None if kind.is_some() && database.has_table(name) => {
                return Err(("42809", format!("\"{name}\" is not a {}", kind.unwrap_or(ViewKind::View).noun())));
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
        if let Err(e) = views::remove(database, &view.name, tx).await {
            fail_statement(state, stream, sqlstate_for(&e), &e).await?;
            return Ok(Err(()));
        }
        if let Err(e) = crate::core::rql::privileges::forget_relation(database, &view.name, tx).await {
            fail_statement(state, stream, sqlstate_for(&e), &e).await?;
            return Ok(Err(()));
        }
        if view.kind == ViewKind::Materialized {
            // (One whose table is gone already is dropped all the same.)
            let sql = format!("DROP TABLE IF EXISTS {}", views::quote_ident(&view.name));
            if let Err(e) = run_resolved_ddl(database, state, &sql).await? {
                report_run_failure(state, stream, &e).await?;
                return Ok(Err(()));
            }
        }
        if let Some(rollup) = &view.rollup {
            let was = std::mem::replace(&mut state.system_catalog, true);
            let dropped = run_internal_ddl(database, state, &format!("DROP TABLE IF EXISTS {}", views::quote_ident(&rollup.store))).await;
            state.system_catalog = was;
            if let Err(e) = dropped? {
                report_run_failure(state, stream, &e).await?;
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
    let mut statements = vec![format!("DELETE FROM {quoted}")];
    if with_data {
        let columns = view.columns.iter().map(|n| views::quote_ident(n)).collect::<Vec<_>>().join(", ");
        statements.push(format!("INSERT INTO {quoted} ({columns}) SELECT * FROM ({}) AS __refresh", view.definition));
    }
    // Outside a block the two run as one transaction of their own, so no
    // reader sees the view emptied between them.
    let own_block = state.transaction.is_none();
    if own_block {
        if let Err(e) = run_internal(database, state, "BEGIN").await? {
            return report_run_failure(state, stream, &e).await;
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
        let mut refusal = Box::pin(privilege_statements::check(database, state, &view.definition)).await;
        if refusal.is_none() {
            refusal = Box::pin(privilege_statements::called_reads_refusal(database, state, &view.definition)).await;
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
        let end = if failure.is_some() { "ROLLBACK" } else { "COMMIT" };
        let ended = run_internal(database, state, end).await?;
        if failure.is_none()
            && let Err(e) = ended
        {
            failure = Some(e);
        }
    }
    match failure {
        Some(e) => report_run_failure(state, stream, &e).await,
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
    let tx = state.current_tx();
    let view = match views::lookup(database, from, tx).await {
        Ok(Some(view)) => view,
        Ok(None) if if_exists => {
            crate::core::notice::push("NOTICE", "00000", format!("relation \"{from}\" does not exist, skipping"));
            return send_command_complete(stream, verb).await;
        }
        Ok(None) if database.has_table(from) => {
            let noun = kind.unwrap_or(ViewKind::View).noun();
            return fail_statement(state, stream, "42809", &format!("\"{from}\" is not a {noun}")).await;
        }
        Ok(None) => return fail_statement(state, stream, "42P01", &format!("relation \"{from}\" does not exist")).await,
        Err(e) => return fail_statement(state, stream, "XX000", &e).await,
    };
    if let Some(kind) = kind
        && !view.kind.is(kind)
    {
        return fail_statement(state, stream, "42809", &format!("\"{from}\" is not a {}", kind.noun())).await;
    }
    if database.has_table(to) && !(view.kind == ViewKind::Materialized && to == from)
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
            return report_run_failure(state, stream, &e).await;
        }
    }
    if let Err(e) = views::rename(database, from, to, tx).await {
        return fail_statement(state, stream, sqlstate_for(&e), &e).await;
    }
    if let Err(e) = crate::core::rql::privileges::rename(database, from, to, tx).await {
        return fail_statement(state, stream, sqlstate_for(&e), &e).await;
    }
    send_command_complete(stream, verb).await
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
                let hint = match view.kind {
                    ViewKind::View => "DROP VIEW",
                    ViewKind::Materialized | ViewKind::Rollup => "DROP MATERIALIZED VIEW",
                };
                fail_statement(state, stream, "42809", &format!("\"{}\" is not a table (use {hint} to remove it)", view.name))
                    .await?;
                return Ok(true);
            }
            let tables: Vec<String> = names.iter().filter(|n| database.has_table(n)).cloned().collect();
            if tables.is_empty() {
                return Ok(false);
            }
            // The views reading the tables, which go first with CASCADE.
            let all = views::load(database, None, tx).await.unwrap_or_default();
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
                match rename_to {
                    Some(to) => {
                        let verb = "ALTER TABLE";
                        rename_view(database, state, stream, &name, &to, None, false, verb).await?;
                    }
                    None => {
                        let noun = view.kind.noun();
                        fail_statement(
                            state,
                            stream,
                            "42809",
                            &format!("\"{name}\" is not a table (ALTER {} supports RENAME TO)", noun.to_ascii_uppercase()),
                        )
                        .await?;
                    }
                }
                return Ok(true);
            }
            let Some(to) = rename_to else {
                return Ok(false);
            };
            if views::dependents(database, &name, tx).await.unwrap_or_default().is_empty() {
                return Ok(false);
            }
            // The rename, then its views pointed at the new name.
            match run_internal_ddl(database, state, stmt).await? {
                Ok(_) => {}
                Err(e) => {
                    report_run_failure(state, stream, &e).await?;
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
