//! `CREATE TRIGGER`/`DROP TRIGGER`, and firing them (`core::rql::triggers`
//! keeps the rows and reads the PL/pgSQL).
//!
//! A write to a table with triggers runs here a row at a time, inside a
//! transaction (its own when the session is not in a block, so a trigger
//! that raises takes the whole statement back):
//!
//! 1. the rows it affects are read, with their `OLD` values and, for an
//!    `UPDATE`, the values its `SET` computes, and locked by key; one that
//!    changed before its lock was had is read again;
//! 2. `BEFORE … FOR EACH ROW` triggers run in name order, each over the
//!    `NEW` the previous one returned; `RETURN NULL` skips the row;
//! 3. the row is written as a statement of its own (by primary key for an
//!    `UPDATE` or `DELETE`), with the table's own triggers held off, and
//!    `RETURNING *` gives what was stored;
//! 4. `AFTER … FOR EACH ROW` triggers run over what was stored.
//!
//! Statement triggers run once for each table and event of a client's
//! statement, however many of its parts write the table: `BEFORE` ones when
//! the first does, `AFTER` ones at the statement's end
//! (`trigger_whole::StatementTriggers`). `AFTER` row triggers wait in the same
//! queue until the statement's rows are written.
//!
//! What a statement does to more tables than one (a `TRUNCATE` of several,
//! the writes in a `WITH`, a foreign key's actions) is in `trigger_whole`,
//! and `ON CONFLICT` in `trigger_upsert`.

use super::*;
use super::held_wire::{HeldWire, Reply, row_message};
use crate::core::rql::policies::RowChecks;
use crate::core::rql::triggers::{self, Event, PlBlock, PlStmt, Timing, TriggerDef, TriggerStatement};

#[path = "trigger_whole.rs"]
mod trigger_whole;
pub(super) use trigger_whole::{
    alone as with_alone, as_it_goes, clause as with_clause, close_mark, constant as with_constant, definition as with_definition, is_a_part, open_mark,
    open_returning_mark, parts_as_they_go, parts_by_row, parts_write_a_parent, returning_as_of, returns_as_of, rows_left_out, run_with_clause, run_with_views, with_before,
    writes_inside, written_with, AsItGoes, OverWrites,
};
#[path = "later_calls.rs"]
mod later_calls;
pub(super) use later_calls::{LaterCalls, PartsLater, of_rows_alike, rows_with_calls};
#[path = "moved_rows.rs"]
mod moved_rows;
#[path = "trigger_upsert.rs"]
mod trigger_upsert;
#[path = "trigger_records.rs"]
mod trigger_records;
#[path = "transition_tables.rs"]
mod transition_tables;
#[path = "plpgsql_statements.rs"]
mod plpgsql_statements;
#[path = "plpgsql_context.rs"]
mod plpgsql_context;
#[path = "plpgsql_cursors.rs"]
mod plpgsql_cursors;
#[path = "returned_rows.rs"]
mod returned_rows;
#[path = "reg_variables.rs"]
mod reg_variables;
#[path = "plain_values.rs"]
mod plain_values;
#[path = "set_calls.rs"]
mod set_calls;
#[path = "value_calls.rs"]
mod value_calls;
#[path = "view_instead.rs"]
pub(super) mod view_instead;
pub(super) use plpgsql_statements::run_procedure;
pub(super) use set_calls::{OfViews, run_by_row};
pub(super) use value_calls::{run_by_item, run_by_value};
pub(super) use trigger_records::unknown_type;

pub(super) type Values = Vec<(String, Option<String>)>;

/// A statement's rows as text: column names, and each row's values.
pub(super) struct Rows {
    pub(super) names: Vec<String>,
    /// Each column's type OID, as the description gave it.
    pub(super) types: Vec<u32>,
    pub(super) rows: Vec<Vec<Option<String>>>,
    /// The `RowDescription` and `DataRow` messages as they came, for passing
    /// a `RETURNING` on.
    pub(super) description: Option<Vec<u8>>,
    pub(super) data: Vec<Vec<u8>>,
}

/// Every message of a run's output: its type and its whole bytes.
fn messages(bytes: &[u8]) -> Vec<(u8, &[u8])> {
    each_message(bytes).collect()
}

/// The same, one after the other.
pub(super) fn each_message(bytes: &[u8]) -> impl Iterator<Item = (u8, &[u8])> {
    let mut at = 0;
    std::iter::from_fn(move || {
        if at + 5 > bytes.len() {
            return None;
        }
        let len = u32::from_be_bytes([bytes[at + 1], bytes[at + 2], bytes[at + 3], bytes[at + 4]]) as usize;
        let end = (at + 1 + len).min(bytes.len());
        let message = (bytes[at], &bytes[at..end]);
        at = end.max(at + 5);
        Some(message)
    })
}

/// The rows of a statement's answer.
pub(super) fn decode(output: &[u8]) -> Rows {
    let mut rows = Rows { names: Vec::new(), types: Vec::new(), rows: Vec::new(), description: None, data: Vec::new() };
    for (kind, message) in messages(output) {
        match kind {
            b'T' if rows.description.is_none() => {
                rows.description = Some(message.to_vec());
                let count = u16::from_be_bytes([message[5], message[6]]) as usize;
                let mut i = 7;
                for _ in 0..count {
                    let Some(nul) = message[i..].iter().position(|b| *b == 0) else { break };
                    rows.names.push(String::from_utf8_lossy(&message[i..i + nul]).into_owned());
                    let t = i + nul + 1 + 6;
                    rows.types.push(message.get(t..t + 4).map_or(0, |b| u32::from_be_bytes([b[0], b[1], b[2], b[3]])));
                    i += nul + 1 + 18;
                }
            }
            b'D' => {
                rows.data.push(message.to_vec());
                let count = u16::from_be_bytes([message[5], message[6]]) as usize;
                let mut i = 7;
                let mut row = Vec::with_capacity(count);
                for _ in 0..count {
                    let len = i32::from_be_bytes([message[i], message[i + 1], message[i + 2], message[i + 3]]);
                    i += 4;
                    if len < 0 {
                        row.push(None);
                    } else {
                        let len = len as usize;
                        row.push(Some(String::from_utf8_lossy(&message[i..i + len]).into_owned()));
                        i += len;
                    }
                }
                rows.rows.push(row);
            }
            _ => {}
        }
    }
    rows
}

/// Runs `sql` through the session's path and reads its rows (text form).
pub(super) async fn query(database: &Arc<Database>, state: &mut SessionState, sql: &str) -> io::Result<Result<Rows, String>> {
    query_in(database, state, sql, &[]).await
}

/// Answers a statement with the one row of `sql`, a text of the engine's, and
/// no completion: that is the statement's own to send.
pub(super) async fn answer_row<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    sql: &str,
    result_formats: &[i16],
    omit_description: bool,
) -> io::Result<Result<(), String>>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    if state.native_capture {
        // A native session's answer is kept for it, as any query's.
        let mut sink = std::io::Cursor::new(Vec::<u8>::new());
        let was_internal = std::mem::replace(&mut state.view_internal, true);
        let was_client = std::mem::replace(&mut state.client_text, false);
        let ran = internal_run(Box::pin(execute_inner_statement(database, state, &mut sink, sql, result_formats, false))).await;
        state.view_internal = was_internal;
        state.client_text = was_client;
        ran?;
        if state.statement_failed {
            return Ok(Err(state.statement_error.clone().unwrap_or_else(|| "statement failed".to_string())));
        }
        return Ok(Ok(()));
    }
    let rows = match query_in(database, state, sql, result_formats).await? {
        Ok(rows) => rows,
        Err(e) => return Ok(Err(e)),
    };
    for notice in crate::core::notice::drain() {
        send_engine_notice(stream, &notice).await?;
    }
    if let Some(description) = rows.description.filter(|_| !omit_description) {
        stream.write_all(&description).await?;
    }
    for row in &rows.data {
        stream.write_all(row).await?;
    }
    Ok(Ok(()))
}

/// [`query`] with the session's own rights: an argument the client wrote.
pub(super) async fn query_as_session(database: &Arc<Database>, state: &mut SessionState, sql: &str) -> io::Result<Result<Rows, String>> {
    let mut sink = std::io::Cursor::new(Vec::<u8>::new());
    let was_capturing = std::mem::replace(&mut state.native_capture, false);
    let kept_result = state.native_result.take();
    let ran = internal_run(Box::pin(execute_single_statement(database, state, &mut sink, sql, &[], false))).await;
    state.native_capture = was_capturing;
    state.native_result = kept_result;
    ran?;
    if state.statement_failed {
        return Ok(Err(state.statement_error.clone().unwrap_or_else(|| "statement failed".to_string())));
    }
    // A failed block's refusal (25P02) is sent without failing the statement.
    if let Some((_, message)) = super::view_statements::error_in(sink.get_ref()) {
        return Ok(Err(message));
    }
    Ok(Ok(decode(sink.get_ref())))
}

/// [`query`] of a statement written for tables by their own names
/// (`view_statements::run_resolved`).
pub(super) async fn query_resolved(database: &Arc<Database>, state: &mut SessionState, sql: &str) -> io::Result<Result<Rows, String>> {
    query_resolved_in(database, state, sql, &[]).await
}

/// [`query_as_caller`] of a statement whose tables are named by their own
/// names, as [`query_resolved`] runs a query.
pub(super) async fn query_resolved_as_caller(
    database: &Arc<Database>,
    state: &mut SessionState,
    sql: &str,
    result_formats: &[i16],
) -> io::Result<Result<Rows, String>> {
    if let Some((_, message)) = Box::pin(policy_paths::ddl_refusal(database, state, sql)).await {
        return Ok(Err(message));
    }
    let client_text = state.role_rights();
    state.names_resolved = true;
    let ran = query_held(database, state, sql, result_formats, client_text).await;
    state.names_resolved = false;
    ran
}

/// [`query_resolved_as_caller`] for a query that may give many rows: the
/// messages as they came, for [`each_message`].
pub(super) async fn wire_resolved_as_caller(
    database: &Arc<Database>,
    state: &mut SessionState,
    sql: &str,
    result_formats: &[i16],
) -> io::Result<Result<Vec<u8>, String>> {
    if let Some((_, message)) = Box::pin(policy_paths::ddl_refusal(database, state, sql)).await {
        return Ok(Err(message));
    }
    let client_text = state.role_rights();
    state.names_resolved = true;
    let ran = wire_held(database, state, sql, result_formats, client_text, false).await;
    state.names_resolved = false;
    ran
}

/// [`query_in`], as [`query_resolved`] runs a query.
pub(super) async fn query_resolved_in(
    database: &Arc<Database>,
    state: &mut SessionState,
    sql: &str,
    result_formats: &[i16],
) -> io::Result<Result<Rows, String>> {
    state.names_resolved = true;
    let ran = query_in(database, state, sql, result_formats).await;
    state.names_resolved = false;
    ran
}

/// [`query_resolved_in`] for a query that may give many rows: the messages
/// as they came, for [`each_message`].
pub(super) async fn wire_resolved(
    database: &Arc<Database>,
    state: &mut SessionState,
    sql: &str,
    result_formats: &[i16],
) -> io::Result<Result<Vec<u8>, String>> {
    state.names_resolved = true;
    let ran = wire_held(database, state, sql, result_formats, false, false).await;
    state.names_resolved = false;
    ran
}

/// [`query`], its rows in `result_formats` (a `RETURNING` passed on to an
/// extended-protocol client is in the formats it bound). For the engine's
/// own text only: row security does not hold it.
pub(super) async fn query_in(
    database: &Arc<Database>,
    state: &mut SessionState,
    sql: &str,
    result_formats: &[i16],
) -> io::Result<Result<Rows, String>> {
    query_held(database, state, sql, result_formats, false).await
}

/// [`query_as_caller`], its rows as text.
pub(super) async fn query_text_as_caller(database: &Arc<Database>, state: &mut SessionState, sql: &str) -> io::Result<Result<Rows, String>> {
    query_as_caller(database, state, sql, &[]).await
}

/// [`query_in`] for text a client wrote: held to the session's role, as the
/// statement it is run for is.
pub(super) async fn query_as_caller(
    database: &Arc<Database>,
    state: &mut SessionState,
    sql: &str,
    result_formats: &[i16],
) -> io::Result<Result<Rows, String>> {
    // DDL where a query stands (`COPY (…)`, `EXECUTE … INTO`).
    if let Some((_, message)) = Box::pin(policy_paths::ddl_refusal(database, state, sql)).await {
        return Ok(Err(message));
    }
    let client_text = state.role_rights();
    query_held(database, state, sql, result_formats, client_text).await
}

async fn query_held(
    database: &Arc<Database>,
    state: &mut SessionState,
    sql: &str,
    result_formats: &[i16],
    client_text: bool,
) -> io::Result<Result<Rows, String>> {
    Ok(wire_held(database, state, sql, result_formats, client_text, false).await?.map(|wire| decode(&wire)))
}

/// [`query_as_caller`] of a query whose values a body puts into its variables
/// or shows: an object identifier has its type beside its oid
/// (`reg_variables`).
pub(super) async fn query_for_body(database: &Arc<Database>, state: &mut SessionState, sql: &str) -> io::Result<Result<Rows, String>> {
    if let Some((_, message)) = Box::pin(policy_paths::ddl_refusal(database, state, sql)).await {
        return Ok(Err(message));
    }
    let client_text = state.role_rights();
    Ok(wire_held(database, state, sql, &[], client_text, true).await?.map(|wire| decode(&wire)))
}

/// What [`query_held`] reads, as it came.
fn wire_held<'a>(
    database: &'a Arc<Database>,
    state: &'a mut SessionState,
    sql: &'a str,
    result_formats: &'a [i16],
    client_text: bool,
    of_body: bool,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = io::Result<Result<Vec<u8>, String>>> + Send + 'a>> {
    // The type is hidden: a statement within a statement is past the compiler's recursion limit.
    Box::pin(async move {
    let mut sink = std::io::Cursor::new(Vec::<u8>::new());
    let was_internal = std::mem::replace(&mut state.view_internal, true);
    let was_client = std::mem::replace(&mut state.client_text, client_text);
    // Its rows to this buffer, never a native session's answer.
    let was_capturing = std::mem::replace(&mut state.native_capture, false);
    let kept_result = state.native_result.take();
    let was_held = reply_begins(state);
    let before = super::told_keys::body_begins(state, sql, client_text);
    let zone = state.zone;
    let run = Box::pin(execute_inner_statement(database, state, &mut sink, sql, result_formats, false));
    let ran = super::function_settings::in_zone(zone, super::internal_run_of_body(of_body, run)).await;
    super::told_keys::body_ends(state, before);
    reply_came(state, was_held);
    state.native_capture = was_capturing;
    state.native_result = kept_result;
    state.view_internal = was_internal;
    state.client_text = was_client;
    ran?;
    if state.statement_failed {
        return Ok(Err(state.statement_error.clone().unwrap_or_else(|| "statement failed".to_string())));
    }
    Ok(Ok(sink.into_inner()))
    })
}

/// [`wire_resolved_as_caller`] whose messages go to `to` as they are written,
/// the statement waiting for its reader. `to` ends with the statement.
pub(super) async fn wire_onward_as_caller(
    database: &Arc<Database>,
    state: &mut SessionState,
    sql: &str,
    result_formats: &[i16],
    to: tokio::io::DuplexStream,
) -> io::Result<Result<(), String>> {
    wire_onward(database, state, sql, result_formats, true, to).await
}

/// [`wire_onward_as_caller`], or without `as_caller` for the engine's own
/// text, as [`wire_resolved`] runs it.
pub(super) fn wire_onward<'a>(
    database: &'a Arc<Database>,
    state: &'a mut SessionState,
    sql: &'a str,
    result_formats: &'a [i16],
    as_caller: bool,
    to: tokio::io::DuplexStream,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = io::Result<Result<(), String>>> + Send + 'a>> {
    // The type is hidden: a statement within a statement is past the compiler's recursion limit.
    Box::pin(async move {
    if as_caller && let Some((_, message)) = Box::pin(policy_paths::ddl_refusal(database, state, sql)).await {
        return Ok(Err(message));
    }
    let client_text = as_caller && state.role_rights();
    let mut sink = super::native_session::NativeSink::onward(to);
    let names_resolved = std::mem::replace(&mut state.names_resolved, true);
    let was_internal = std::mem::replace(&mut state.view_internal, true);
    let was_client = std::mem::replace(&mut state.client_text, client_text);
    let was_capturing = std::mem::replace(&mut state.native_capture, false);
    let kept_result = state.native_result.take();
    // Nobody keeps the reply: what is read of it is charged to no one.
    let was_held = state.reply_held.take();
    let before = super::told_keys::body_begins(state, sql, client_text);
    let zone = state.zone;
    let run = internal_run(Box::pin(execute_inner_statement(database, state, &mut sink, sql, result_formats, false)));
    let ran = super::function_settings::in_zone(zone, run).await;
    super::told_keys::body_ends(state, before);
    state.reply_held = was_held;
    state.native_capture = was_capturing;
    state.native_result = kept_result;
    state.view_internal = was_internal;
    state.client_text = was_client;
    state.names_resolved = names_resolved;
    ran?;
    if state.statement_failed {
        return Ok(Err(state.statement_error.clone().unwrap_or_else(|| "statement failed".to_string())));
    }
    Ok(Ok(()))
    })
}

/// A statement is run whose reply is read whole into memory; what stood
/// before, for [`reply_came`].
pub(super) fn reply_begins(state: &mut SessionState) -> Option<(u64, u64)> {
    state.reply_held.replace((crate::core::cancel::statement_id().unwrap_or(0), 0))
}

/// A reply read whole is its caller's: what was charged for it as it came is
/// given back. One that keeps many rows charges them ([`HeldWire`]); the
/// replies a function reads one after the other are not added up.
pub(super) fn reply_came(state: &mut SessionState, was_held: Option<(u64, u64)>) {
    let charged = std::mem::replace(&mut state.reply_held, was_held).map_or(0, |(_, charged)| charged);
    if let Some(statement) = crate::core::cancel::current() {
        statement.give_back(charged);
    }
}

/// About what a row's values take.
fn size_of_values(row: &Values) -> u64 {
    row.iter().map(|(name, value)| (std::mem::size_of::<(String, Option<String>)>() + name.len() + value.as_ref().map_or(0, String::len)) as u64).sum()
}

/// Charges the rows a statement keeps for its triggers.
fn charge_rows(old: Option<&Values>, new: Option<&Values>) -> Result<(), Failure> {
    let bytes = old.map_or(0, size_of_values) + new.map_or(0, size_of_values);
    crate::core::cancel::charge(bytes).map_err(|e| failure(e.as_str().to_string()))
}

/// The rows an `INSERT` writes, given one at a time. A query's stay the
/// messages they came as until then, past the first of them in a file
/// ([`HeldWire`]).
struct Tuples {
    ready: std::vec::IntoIter<Values>,
    /// Those of `VALUES` to be worked out when it is their turn: a function
    /// they call sees the rows written before.
    later: std::collections::VecDeque<UnreadTuple>,
    /// A query's rows, or a `COPY`'s.
    held: Option<HeldWire>,
    /// The columns the values of `held` are for.
    columns: Vec<String>,
}

/// A tuple as the query that gives it, and the columns its values are for: no
/// name for one that is the table's to fill.
struct UnreadTuple {
    select: String,
    columns: Vec<String>,
}

impl Tuples {
    fn ready(rows: Vec<Values>) -> Self {
        Self { ready: rows.into_iter(), later: Default::default(), held: None, columns: Vec::new() }
    }

    fn of_held(held: HeldWire, mut columns: Vec<String>) -> Self {
        // Fewer values than columns: the first ones are given.
        columns.truncate(held.width().unwrap_or(0));
        Self { ready: Vec::new().into_iter(), later: Default::default(), held: Some(held), columns }
    }

    /// How many rows are to come.
    fn left(&self) -> usize {
        self.ready.len() + self.later.len() + self.held.as_ref().map_or(0, HeldWire::left)
    }

    /// Works out the next row, where that is left until its turn.
    async fn read_next(&mut self, database: &Arc<Database>, state: &mut SessionState) -> io::Result<Result<(), Failure>> {
        if self.ready.len() > 0 {
            return Ok(Ok(()));
        }
        let Some(tuple) = self.later.pop_front() else { return Ok(Ok(())) };
        let rows = match fresh(Box::pin(query_resolved(database, state, &tuple.select))).await? {
            Ok(rows) => rows,
            Err(e) => return Ok(Err(failure(e))),
        };
        let row = rows.rows.into_iter().next().unwrap_or_default();
        let row: Values = tuple.columns.into_iter().zip(row).filter(|(c, _)| !c.is_empty()).collect();
        self.ready = vec![row].into_iter();
        Ok(Ok(()))
    }

    fn next(&mut self) -> Result<Option<Values>, Failure> {
        if let Some(row) = self.ready.next() {
            return Ok(Some(row));
        }
        let Some(message) = (match &mut self.held {
            Some(held) => held.next().map_err(failure)?,
            None => None,
        }) else {
            return Ok(None);
        };
        let values = super::copy::data_row_fields(message).into_iter().map(|v| v.map(|v| String::from_utf8_lossy(v).into_owned()));
        // (A column with no name is one whose value is dropped.)
        Ok(Some(self.columns.iter().cloned().zip(values).filter(|(c, _)| !c.is_empty()).collect()))
    }
}

/// An error raised while firing, with its SQLSTATE.
pub(super) type Failure = (String, String);

pub(super) fn failure(message: String) -> Failure {
    // A function's `RAISE`: the code it was given, which no words tell.
    if let Some((code, _)) = crate::core::notice::raised(&message) {
        return (code, message);
    }
    (sqlstate_for(&message).to_string(), message)
}

/// [`failure`] of the statement `state` just ran for a body: with the code it
/// was refused with, where its words alone do not tell it, or for a `utility`
/// statement always. A handler takes an error by its code.
fn failure_of(state: &SessionState, message: String, utility: bool) -> Failure {
    if crate::core::notice::raised(&message).is_some() {
        return failure(message);
    }
    let told = sqlstate_for(&message);
    if (utility || told == "XX000")
        && state.statement_error.as_deref() == Some(message.as_str())
        && let Some(code) = state.statement_sqlstate.as_deref().filter(|c| *c != "XX000")
    {
        return (refine_syntax_sqlstate(code, &message).to_string(), message);
    }
    (told.to_string(), message)
}

/// [`failure_of`] of a statement that is no `utility` one.
pub(super) fn failed(state: &SessionState, message: String) -> Failure {
    failure_of(state, message, false)
}

/// The cast a value of `field` is written with, so an expression reading it
/// computes on its type.
pub(super) fn cast_of(field: &crate::core::row::schema::SchemaField) -> Option<&'static str> {
    use crate::core::db_type::DbType;
    Some(match field.db_type {
        DbType::I8 | DbType::I16 => "smallint",
        DbType::I32 => "integer",
        DbType::I64 => "bigint",
        DbType::F32 => "real",
        DbType::F64 => "double precision",
        DbType::DECIMAL => "numeric",
        DbType::BOOL => "boolean",
        DbType::STRING if field.json_text => "json",
        DbType::STRING => "text",
        DbType::DATE => "date",
        DbType::DATETIME if field.without_time_zone => "timestamp",
        DbType::DATETIME => "timestamptz",
        DbType::TIME => "time",
        DbType::UUID => "uuid",
        DbType::JSONB => "jsonb",
        DbType::BYTEA => "bytea",
        DbType::INTERVAL => "interval",
        _ => return None,
    })
}

/// [`cast_of`] for a value an expression reads. A `character(n)` one keeps
/// its type, whose padding counts for nothing: written as text, `OLD.k =
/// NEW.vc` compared `ab  ` with `ab`, and `length(OLD.k)` was 4.
pub(super) fn read_cast_of(field: &crate::core::row::schema::SchemaField) -> Option<&'static str> {
    match field.text_typmod() {
        Some(crate::core::rql::type_modifier::TextTypmod::Bpchar(_)) => Some("bpchar"),
        // An address too: `NEW.ip::text` has the netmask of a single host.
        _ if field.db_type == crate::core::db_type::DbType::INET => Some(if field.cidr { "cidr" } else { "inet" }),
        _ => cast_of(field),
    }
}

/// The cast a value of type `oid` is written with, from a `RowDescription`.
pub(super) fn cast_of_oid(oid: u32) -> Option<&'static str> {
    Some(match oid {
        16 => "boolean",
        20 => "bigint",
        21 => "smallint",
        23 => "integer",
        700 => "real",
        701 => "double precision",
        1700 => "numeric",
        25 | 1043 | 19 | 1790 => "text",
        1042 => "bpchar",
        1082 => "date",
        1114 => "timestamp",
        1184 => "timestamptz",
        1083 => "time",
        2950 => "uuid",
        3802 => "jsonb",
        114 => "json",
        17 => "bytea",
        1186 => "interval",
        _ => return None,
    })
}

/// `value` as a literal of `cast`'s type.
pub(super) fn literal(value: &Option<String>, cast: Option<&str>) -> String {
    match value {
        None => match cast {
            Some(cast) => format!("CAST(NULL AS {cast})"),
            None => "NULL".to_string(),
        },
        Some(v) => {
            let quoted = format!("'{}'", v.replace('\'', "''"));
            match cast {
                Some("boolean") if v == "t" || v.eq_ignore_ascii_case("true") => "TRUE".into(),
                Some("boolean") if v == "f" || v.eq_ignore_ascii_case("false") => "FALSE".into(),
                // Any other text is read by the cast, `yes` as true, and one
                // that is no boolean is refused: each was stored as FALSE.
                Some(cast) => format!("CAST({quoted} AS {cast})"),
                None => quoted,
            }
        }
    }
}

/// Whether a row's column `kept` is the one a trigger function writes as
/// `written`: the table keeps a space in a name its own way
/// (`sql_scan::SPACE_IN_NAME`), and a body is read as its author wrote it.
fn same_column(kept: &str, written: &str) -> bool {
    use crate::core::sql_scan::shown_spaces;
    kept.eq_ignore_ascii_case(written) || shown_spaces(kept).eq_ignore_ascii_case(&shown_spaces(written))
}

/// The column shown as `name` in an answer, as the statement `text` reads it:
/// under the stand-in that is written there, or its spaces' own.
pub(super) fn kept_name(name: &str, text: &str) -> String {
    use crate::core::rql::lock_set::{Tok, tokens_spanned};
    use crate::core::sql_scan::{SPACE_IN_NAME, shown_spaces};
    if text.contains("_0x") {
        for tok in tokens_spanned(text).0 {
            if let Tok::Word { text: written, .. } = tok
                && written.contains("_0x")
                && shown_spaces(written) == name
            {
                return written.to_string();
            }
        }
    }
    name.replace(' ', SPACE_IN_NAME)
}

/// What a trigger function sees, besides its variables.
struct Context<'a> {
    database: &'a Database,
    trigger: &'a TriggerDef,
    event: Event,
    row_level: bool,
    timing: Timing,
    fields: &'a [crate::core::row::schema::SchemaField],
    /// Running a function called from a query: `RETURN <expression>` is its
    /// value, and `NEW`/`OLD` are nothing special.
    function: bool,
    /// Not a `STABLE` or `IMMUTABLE` function, which runs no utility
    /// statement (PostgreSQL's 0A000).
    volatile: bool,
    /// The rows of a function called in a `FROM` list.
    returned: Option<&'a returned_rows::ReturnedRows<'a>>,
    /// What a name is that is a variable's and a column's.
    conflict: triggers::Conflict,
    /// What the session's names stand for, to tell such a name by.
    seen: parking_lot::Mutex<Seen>,
    /// The function or procedure run; `None` for a trigger's and for a `DO`.
    routine: Option<&'a crate::core::rql::functions::Routine>,
    /// Whether the error the body is failing with has its place in it told
    /// (`plpgsql_context`).
    placed: std::sync::atomic::AtomicBool,
}

/// What a body's statements name that no table of the database is.
#[derive(Default)]
struct Seen {
    /// The temporary relations, by name and by the name they are kept under.
    temporaries: Vec<(String, String)>,
    /// The columns of the views asked for so far.
    views: crate::core::rql::functions::ViewColumns,
}

/// Whether `text` can read or write a table's columns.
fn may_read_columns(text: &str) -> bool {
    ["FROM", "UPDATE", "RETURNING", "MERGE"].iter().any(|w| crate::core::sql_scan::contains_ignore_ascii_case(text, w.as_bytes()))
}

/// Whether a column may have the name of the variable `name`: one the body
/// declares, and no field of a row.
fn is_plain_variable(name: &str) -> bool {
    !name.starts_with(['#', '$', '\0']) && !name.contains('.') && name != plpgsql_statements::FOUND
}

impl Context<'_> {
    /// Reads what `stmt` needs to tell its variables from columns.
    async fn learn(&self, database: &Arc<Database>, state: &SessionState, stmt: &PlStmt, vars: &[(String, String, Option<String>)]) {
        let text = match stmt {
            PlStmt::Assign { expr: text, .. }
            | PlStmt::Return(Some(text))
            | PlStmt::ReturnNext(Some(text))
            | PlStmt::ReturnQuery { query: text, dynamic: false }
            | PlStmt::Perform(text)
            | PlStmt::Sql(text)
            | PlStmt::SelectInto { query: text, .. }
            | PlStmt::ForQuery { query: text, dynamic: false, .. }
            | PlStmt::Open { of: crate::core::rql::plpgsql_cursors::Opened::Query(text), .. } => text,
            _ => return,
        };
        let mentioned = |name: &str| crate::core::sql_scan::contains_ignore_ascii_case(text, name.as_bytes());
        if !may_read_columns(text) || !vars.iter().any(|(name, _, _)| is_plain_variable(name) && mentioned(name)) {
            return;
        }
        let mut names = crate::core::rql::call_scope::Text::new(text).relations();
        let mut views = {
            let mut seen = self.seen.lock();
            seen.temporaries = state.temp_tables.iter().map(|t| (t.name.clone(), t.real.clone())).collect();
            for name in names.iter_mut() {
                if let Some((_, real)) = seen.temporaries.iter().find(|(temporary, _)| temporary.as_str() == name.as_str()) {
                    *name = real.clone();
                }
            }
            std::mem::take(&mut seen.views)
        };
        Box::pin(crate::core::rql::functions::read_view_columns(database, names, state.current_tx(), &mut views)).await;
        self.seen.lock().views = views;
    }

    /// The columns of the relation a statement calls `name`.
    fn columns_of(&self, name: &str) -> Option<Vec<String>> {
        let seen = self.seen.lock();
        let real = seen.temporaries.iter().find(|(temporary, _)| temporary == name).map_or(name, |(_, real)| real.as_str());
        crate::core::rql::functions::columns_of(self.database, &seen.views, real)
    }

    /// `text` with the variables, rows and blocks it reads by a quoted name
    /// (`"My Var"`, `"My Row".a`) under names that need no quotes; `None`
    /// where it reads none. One that is a column's too stays the column's.
    fn unquoted(&self, text: &str, vars: &[(String, String, Option<String>)]) -> Option<Unquoted> {
        use plpgsql_statements::{LABEL, is_called};
        // (A name in a schema change is what it makes or drops.)
        const NAMES_ITS_OWN: &[&str] = &["CREATE", "ALTER", "DROP", "TRUNCATE", "GRANT", "REVOKE", "COMMENT"];
        if !text.contains('"') || NAMES_ITS_OWN.iter().any(|w| first_word(text.trim_start()).eq_ignore_ascii_case(w)) {
            return None;
        }
        let variable = |word: &str| {
            (0..vars.len()).rev().find(|at| !vars[*at].0.starts_with(['#', '$', '\0']) && !vars[*at].0.contains('.') && is_called(vars, *at, word))
        };
        let is_label = |word: &str| vars.iter().any(|(name, label, _)| name == LABEL && label == word);
        let named = |word: &str, qualifies: bool| match variable(word) {
            Some(at) if !qualifies || vars[at].1 == RECORD => true,
            _ => qualifies && is_label(word),
        };
        // Asked first: most quoted names are columns no variable is called as.
        let bytes = text.as_bytes();
        let (mut i, mut any) = (0, false);
        while i < bytes.len() && !any {
            let Some(end) = crate::core::sql_scan::skip_quoted(bytes, i).or_else(|| crate::core::sql_scan::skip_comment(bytes, i)) else {
                i += 1;
                continue;
            };
            let end = end.clamp(i + 1, bytes.len());
            any = bytes[i] == b'"' && named(&triggers::name_of(&text[i..end]), text[end..].trim_start().starts_with('.'));
            i = end;
        }
        if !any {
            return None;
        }
        let found = crate::core::rql::call_scope::quoted_beside(text, &named, &|name| self.columns_of(name));
        let mut places = found.free;
        if self.conflict == triggers::Conflict::Variable {
            places.extend(found.either);
        }
        if places.is_empty() {
            return None;
        }
        let mut stem = "rdb_quoted".to_string();
        while crate::core::sql_scan::contains_ignore_ascii_case(text, stem.as_bytes()) {
            stem.push('_');
        }
        let mut names: Vec<(String, String)> = Vec::new();
        let mut known = vars.to_vec();
        let mut edits = Vec::with_capacity(places.len());
        for (at, name) in places {
            if let Some((plain, _)) = names.iter().find(|(_, quoted)| *quoted == name) {
                edits.push((at, plain.clone()));
                continue;
            }
            let plain = format!("{stem}_{}_", names.len());
            // A block goes by both, and a variable is there twice.
            if let Some(label) = known.iter().rposition(|(n, label, _)| n == LABEL && *label == name) {
                known.insert(label + 1, (LABEL.to_string(), plain.clone(), None));
            }
            if let Some(var) = variable(&name) {
                let (kept, ty, value) = &vars[var];
                known.push((plain.clone(), ty.clone(), value.clone()));
                if ty == RECORD {
                    let fields = vars.iter().filter_map(|(n, ty, value)| Some((n.strip_prefix(kept.as_str())?.strip_prefix('.')?, ty, value)));
                    known.extend(fields.map(|(field, ty, value)| (format!("{plain}.{field}"), ty.clone(), value.clone())));
                }
            }
            edits.push((at, plain.clone()));
            names.push((plain, name));
        }
        Some(Unquoted { text: crate::core::sql_scan::put_in(text, edits), vars: known, names })
    }

    /// `text` with its names that are a variable and a column told apart as
    /// the body's `#variable_conflict` says: a column's is quoted, which
    /// keeps the variable out of it.
    fn told_from_columns(&self, text: &str, vars: &[(String, String, Option<String>)]) -> Result<Option<String>, Failure> {
        use triggers::Conflict;
        if !may_read_columns(text) {
            return Ok(None);
        }
        let is_variable = |word: &str| vars.iter().any(|(name, _, _)| name == word && is_plain_variable(name));
        let found = crate::core::rql::call_scope::beside_columns(text, &is_variable, &|name| self.columns_of(name));
        let mut quoted = found.columns;
        let (columns, either): (Vec<_>, Vec<_>) = found.either.into_iter().partition(|(_, name)| plpgsql_statements::is_folded(vars, name));
        quoted.extend(columns);
        match self.conflict {
            Conflict::Error => {
                // (Of a table that is not known, what the statement assigns.)
                let assigned = || crate::core::rql::plpgsql_statements::written_names(text).assigned;
                let unsure = || found.unsure.iter().find(|(_, name)| assigned().contains(name));
                if let Some((_, name)) = either.first().or_else(unsure) {
                    return Err(ambiguous(name));
                }
            }
            Conflict::Column => {
                quoted.extend(either);
                quoted.extend(found.unsure);
            }
            Conflict::Variable => {}
        }
        let edits: Vec<_> = quoted.into_iter().map(|(at, name)| (at, quote_ident(&name))).collect();
        Ok((!edits.is_empty()).then(|| crate::core::sql_scan::put_in(text, edits)))
    }

    /// Whether `word` is `NEW` or `OLD` of a trigger: rows, and NULL to a
    /// statement's trigger, as in PostgreSQL. There not where `REFERENCING`
    /// calls the rows so (`NEW TABLE AS new`), nor in a `DO`, which is for no
    /// table.
    fn names_a_row(&self, word: &str) -> bool {
        if self.function || (word != "new" && word != "old") {
            return false;
        }
        let referenced = || [&self.trigger.old_table, &self.trigger.new_table].into_iter().flatten().any(|t| t.eq_ignore_ascii_case(word));
        self.row_level || (!self.trigger.table.is_empty() && !referenced())
    }
}

pub(super) fn field<'a>(fields: &'a [crate::core::row::schema::SchemaField], name: &str) -> Option<&'a crate::core::row::schema::SchemaField> {
    fields.iter().find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(name))
}

/// A name that is a variable's and a column's.
fn ambiguous(name: &str) -> Failure {
    let detail = "It could refer to either a PL/pgSQL variable or a table column.";
    plpgsql_statements::refused_with("42702", &format!("column reference \"{name}\" is ambiguous"), (b'D', detail))
}

/// What [`Context::unquoted`] makes of a statement: its text, the variables
/// it reads, and each name put in with the quoted one it is for.
struct Unquoted {
    text: String,
    vars: Vec<(String, String, Option<String>)>,
    names: Vec<(String, String)>,
}

impl Unquoted {
    /// `text`, made of the statement, with the names no value took the place
    /// of in their quotes again.
    fn quoted_again(&self, text: &str) -> String {
        let bytes = text.as_bytes();
        let mut edits = Vec::new();
        let mut i = 0;
        while i < bytes.len() {
            if let Some(end) = crate::core::sql_scan::skip_quoted(bytes, i).or_else(|| crate::core::sql_scan::skip_comment(bytes, i)) {
                i = end.max(i + 1);
                continue;
            }
            let start = i;
            i += bytes[i..].iter().take_while(|b| crate::core::sql_scan::is_identifier_byte(**b)).count();
            if let Some((_, name)) = self.names.iter().find(|(plain, _)| plain.as_bytes() == &bytes[start..i]) {
                edits.push((start..i, quote_ident(name)));
            }
            i = i.max(start + 1);
        }
        crate::core::sql_scan::put_in(text, edits)
    }
}

/// `text` with `NEW.col`, `OLD.col`, the `TG_` variables and the function's
/// own variables written as literals, outside strings.
fn substitute(
    text: &str,
    ctx: &Context<'_>,
    new: Option<&Values>,
    old: Option<&Values>,
    vars: &[(String, String, Option<String>)],
) -> Result<String, Failure> {
    let Some(unquoted) = ctx.unquoted(text, vars) else { return substitute_plain(text, ctx, new, old, vars) };
    match substitute_plain(&unquoted.text, ctx, new, old, &unquoted.vars) {
        Ok(text) => Ok(unquoted.quoted_again(&text)),
        Err((code, message)) => {
            Err((code, unquoted.names.iter().fold(message, |message, (plain, name)| message.replace(plain.as_str(), name))))
        }
    }
}

/// [`substitute`] of the names that need no quotes.
fn substitute_plain(
    text: &str,
    ctx: &Context<'_>,
    new: Option<&Values>,
    old: Option<&Values>,
    vars: &[(String, String, Option<String>)],
) -> Result<String, Failure> {
    let told_apart = match ctx.returned.filter(|_| ctx.conflict == triggers::Conflict::Error) {
        Some(returned) => Some(returned.told_apart(text)?),
        None => None,
    };
    let text = told_apart.as_deref().unwrap_or(text);
    let told_apart = ctx.told_from_columns(text, vars)?;
    let text = told_apart.as_deref().unwrap_or(text);
    // The blocks with a name whose variables this text may read by it.
    let labels: Vec<&str> =
        vars.iter().filter(|(name, label, _)| name == plpgsql_statements::LABEL && triggers::qualified_by(text, label)).map(|(_, label, _)| label.as_str()).collect();
    let read = (!labels.is_empty()).then(|| crate::core::rql::call_scope::Text::new(text));
    let labelled = |word: &str, at: usize| labels.contains(&word) && read.as_ref().is_some_and(|read| !read.sees_label(at, word));
    let bytes = text.as_bytes();
    let mut out = String::with_capacity(text.len() + 32);
    let mut i = 0;
    // The columns the statement writes, whatever variable has their name.
    let written = crate::core::rql::plpgsql_statements::written_names(text);
    let value_of = |row: Option<&Values>, which: &str, column: &str| -> Result<String, Failure> {
        // `OLD` in an INSERT trigger and `NEW` in a DELETE one are NULL
        // records (PostgreSQL 11 on): a field of one reads NULL.
        let Some(row) = row else {
            let f = ctx.fields.iter().find(|f| !f.is_deleted && same_column(&f.name, column));
            return Ok(literal(&None, f.and_then(read_cast_of)));
        };
        let (name, value) = row
            .iter()
            .find(|(name, _)| same_column(name, column))
            .ok_or_else(|| ("42703".to_string(), format!("record \"{which}\" has no field \"{column}\"")))?;
        let f = field(ctx.fields, name);
        Ok(f.and_then(|f| reg_variables::of_column(f, value)).unwrap_or_else(|| literal(value, f.and_then(read_cast_of))))
    };
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'\'' {
            let end = crate::core::sql_scan::string_literal_end(bytes, i, false);
            out.push_str(&text[i..end]);
            i = end;
            continue;
        }
        if b == b'"' {
            let end = crate::core::sql_scan::quoted_end(bytes, i, b'"');
            out.push_str(&text[i..end]);
            i = end;
            continue;
        }
        // `$1`, a function's parameter by position.
        if b == b'$' && bytes.get(i + 1).is_some_and(u8::is_ascii_digit) {
            let mut j = i + 1;
            while j < bytes.len() && bytes[j].is_ascii_digit() {
                j += 1;
            }
            if let Some((_, ty, value)) = vars.iter().rev().find(|(name, _, _)| *name == text[i..j]) {
                out.push_str(&variable_literal(ctx.database, ty, value));
                i = j;
                continue;
            }
        }
        if b.is_ascii_alphabetic() || b == b'_' {
            let mut j = i;
            while j < bytes.len() && (bytes[j].is_ascii_alphanumeric() || bytes[j] == b'_') {
                j += 1;
            }
            let word = text[i..j].to_ascii_lowercase();
            // `b'101'`: the constant's own letter, whatever variable is called so.
            if bytes.get(j) == Some(&b'\'') && matches!(word.as_str(), "b" | "x" | "e" | "n") {
                out.push_str(&text[i..j]);
                i = j;
                continue;
            }
            let after_dot = i > 0 && bytes[i - 1] == b'.';
            if is_a_name(text, i, j) || written.holds(i) {
                out.push_str(&text[i..j]);
                i = j;
                continue;
            }
            // `f.a`, `block.a` and `block.r.b`.
            if !after_dot && bytes.get(j) == Some(&b'.') && labelled(&word, i) && !vars.iter().any(|(name, ty, _)| *name == word && ty == RECORD) {
                let mut k = j;
                let mut rest = String::new();
                let mut found = None;
                while bytes.get(k) == Some(&b'.') {
                    let start = k + 1;
                    let end = if bytes.get(start) == Some(&b'"') {
                        crate::core::sql_scan::quoted_end(bytes, start, b'"')
                    } else {
                        start + bytes[start..].iter().take_while(|b| crate::core::sql_scan::is_identifier_byte(**b)).count()
                    };
                    if end == start {
                        break;
                    }
                    if !rest.is_empty() {
                        rest.push('.');
                    }
                    rest.push_str(&triggers::name_of(&text[start..end]));
                    k = end;
                    if let Some(at) = plpgsql_statements::of_label(vars, &word, &rest) {
                        found = Some((at, k));
                    }
                }
                if let Some((at, end)) = found
                    && vars[at].1 != RECORD
                {
                    out.push_str(&variable_literal(ctx.database, &vars[at].1, &vars[at].2));
                    i = end;
                    continue;
                }
            }
            // `to_jsonb(NEW)`, `NEW IS DISTINCT FROM OLD`, `SELECT NEW.*`.
            let star = text[j..].starts_with(".*");
            if !after_dot && (star || !matches!(bytes.get(j), Some(b'.' | b'('))) {
                let record = |word: &str| held_record(word, star, ctx, new, old, vars);
                if let Some(held) = record(&word)
                    && let Some(end) = write_record(&mut out, text, i, if star { j + 2 } else { j }, star, &held, &record)
                {
                    i = end;
                    continue;
                }
                // The row as one value: `r::text`, `RETURN r`, `f(NEW)`.
                if !star && let Some(held) = record(&word) && trigger_records::is_value(text, i, j) {
                    match held {
                        None => out.push_str("NULL"),
                        Some(columns) => {
                            let list: Vec<&str> = columns.iter().map(|c| c.shown.as_str()).collect();
                            out.push_str(&format!("ROW({})", list.join(", ")));
                        }
                    }
                    i = j;
                    continue;
                }
            }
            if !after_dot && ctx.names_a_row(&word) && bytes.get(j) == Some(&b'.') {
                // `NEW.col` or `NEW."Col"`.
                let mut k = j + 1;
                let column = if bytes.get(k) == Some(&b'"') {
                    let end = crate::core::sql_scan::quoted_end(bytes, k, b'"');
                    let name = text[k + 1..end - 1].replace("\"\"", "\"");
                    k = end;
                    name
                } else {
                    let start = k;
                    while k < bytes.len() && (bytes[k].is_ascii_alphanumeric() || bytes[k] == b'_') {
                        k += 1;
                    }
                    text[start..k].to_ascii_lowercase()
                };
                let row = if word == "new" { new } else { old };
                out.push_str(&value_of(row, &word.to_uppercase(), &column)?);
                i = k;
                continue;
            }
            if !after_dot && bytes.get(j) != Some(&b'(') {
                let tg = match word.as_str() {
                    "tg_op" => Some(format!("'{}'", ctx.event.word())),
                    "tg_name" => Some(format!("'{}'", ctx.trigger.name.replace('\'', "''"))),
                    "tg_when" => Some(format!("'{}'", when_word(ctx.timing))),
                    "tg_level" => Some(if ctx.row_level { "'ROW'".into() } else { "'STATEMENT'".into() }),
                    "tg_table_name" | "tg_relname" => Some(format!("'{}'", table_shown(&ctx.trigger.table).replace('\'', "''"))),
                    "tg_table_schema" if crate::core::rql::temp_views::shown_name(&ctx.trigger.table).is_some() => {
                        Some(format!("'{}'", crate::core::rql::own_temporaries::SCHEMA))
                    }
                    "tg_table_schema" => Some("'public'".into()),
                    "tg_relid" => Some(crate::core::rql::catalog_model::regclass_oid(&ctx.trigger.table).to_string()),
                    "tg_nargs" => Some(ctx.trigger.args.len().to_string()),
                    _ => None,
                };
                if let Some(tg) = tg {
                    out.push_str(&tg);
                    i = j;
                    continue;
                }
                if word == "tg_argv" && bytes.get(j) == Some(&b'[') {
                    let close = text[j..].find(']').map(|c| c + j).unwrap_or(j);
                    let n: usize = text[j + 1..close].trim().parse().unwrap_or(usize::MAX);
                    out.push_str(&literal(&ctx.trigger.args.get(n).cloned(), Some("text")));
                    i = close + 1;
                    continue;
                }
                // The innermost of the name, from the end: a loop's variable and
                // a handler's SQLERRM stand after the declared one they hide.
                let variable = vars.iter().rposition(|(name, _, _)| *name == word);
                // `FOUND`, which no body declares, may be a column's name.
                let variable =
                    variable.filter(|at| *at > 0 || word != plpgsql_statements::FOUND || trigger_records::is_value(text, i, j));
                if let Some((_, ty, value)) = variable.map(|at| &vars[at]) {
                    if bytes.get(j) != Some(&b'.') {
                        if let Some(at) = variable
                            && let Some(cursor) = plpgsql_cursors::current_of(text, i, &vars[at])
                        {
                            out.push_str(&cursor?);
                            i = j;
                            continue;
                        }
                        // The name of a table or an alias, as `FROM t r`,
                        // or of a column that is written.
                        if ty == RECORD || trigger_records::names_a_column(text, i, j) {
                            out.push_str(&text[i..j]);
                            i = j;
                            continue;
                        }
                        out.push_str(&variable_literal(ctx.database, ty, value));
                        i = j;
                        continue;
                    }
                    // `rec.field`, of the row the record holds.
                    if ty == RECORD {
                        let mut k = j + 1;
                        let column = if bytes.get(k) == Some(&b'"') {
                            let end = crate::core::sql_scan::quoted_end(bytes, k, b'"');
                            let name = text[k + 1..end - 1].replace("\"\"", "\"");
                            k = end;
                            name
                        } else {
                            let start = k;
                            while k < bytes.len() && (bytes[k].is_ascii_alphanumeric() || bytes[k] == b'_') {
                                k += 1;
                            }
                            text[start..k].to_ascii_lowercase()
                        };
                        let prefix = format!("{word}.");
                        let field = format!("{prefix}{column}");
                        let named = |name: &str| name.strip_prefix(prefix.as_str()).is_some_and(|n| same_column(n, &column));
                        let found = vars.iter().rev().find(|(name, _, _)| *name == field);
                        match found.or_else(|| vars.iter().rev().find(|(name, _, _)| named(name))) {
                            Some((_, ty, value)) => out.push_str(&variable_literal(ctx.database, ty, value)),
                            None if vars.iter().any(|(name, _, _)| name.starts_with(&prefix)) => {
                                return Err(("42703".into(), format!("record \"{word}\" has no field \"{column}\"")));
                            }
                            None => {
                                return Err(plpgsql_statements::refused_with(
                                    "55000",
                                    &format!("record \"{word}\" is not assigned yet"),
                                    (b'D', "The tuple structure of a not-yet-assigned record is indeterminate."),
                                ));
                            }
                        }
                        i = k;
                        continue;
                    }
                }
            }
            out.push_str(&text[i..j]);
            i = j;
            continue;
        }
        let ch = text[i..].chars().next().expect("in bounds");
        out.push(ch);
        i += ch.len_utf8();
    }
    Ok(out)
}

/// A column of a row a function holds.
struct HeldColumn {
    name: String,
    value: Option<String>,
    /// The value as an expression reads it, and as a document shows it.
    read: String,
    shown: String,
}

/// A row a function holds; `None` for a NULL one.
type Held = Option<Vec<HeldColumn>>;

/// The row `word` names in a function: `NEW` and `OLD` of a row trigger, and
/// a `record` variable. `None` where it names none. `listed`: its fields are
/// asked for, which one that is NULL has too.
fn held_record(
    word: &str,
    listed: bool,
    ctx: &Context<'_>,
    new: Option<&Values>,
    old: Option<&Values>,
    vars: &[(String, String, Option<String>)],
) -> Option<Held> {
    if ctx.names_a_row(word) {
        let Some(row) = (if word == "new" { new } else { old }) else { return Some(None) };
        let columns = row.iter().map(|(name, value)| {
            let f = field(ctx.fields, name);
            let named = f.and_then(|f| reg_variables::of_column(f, value));
            HeldColumn {
                name: name.clone(),
                value: value.clone(),
                shown: named
                    .as_ref()
                    .map_or_else(|| literal(value, f.and_then(|f| shown_cast_of(f, value)).as_deref()), |named| format!("{named}::text")),
                read: named.unwrap_or_else(|| literal(value, f.and_then(read_cast_of))),
            }
        });
        return Some(Some(columns.collect()));
    }
    let (_, ty, _) = vars.iter().rev().find(|(name, _, _)| name == word)?;
    if ty != RECORD {
        return None;
    }
    if !listed && trigger_records::is_null_row(vars, word) {
        return Some(None);
    }
    let columns: Vec<HeldColumn> = vars
        .iter()
        .filter_map(|(name, ty, value)| {
            let name = name.strip_prefix(word)?.strip_prefix('.')?;
            let read = variable_literal(ctx.database, ty, value);
            // A `character(n)` came with its padding, which a document shows
            // and a cast to a type of no length takes off.
            let shown = match value {
                Some(_) if reg_variables::is_shown_as_text(ty) => reg_variables::shown(ty, value),
                Some(v) if ty == "bpchar" && !v.is_empty() => literal(value, Some(&format!("character({})", v.chars().count()))),
                _ => read.clone(),
            };
            Some(HeldColumn { name: name.to_string(), value: value.clone(), read, shown })
        })
        .collect();
    // One not assigned yet is NULL.
    Some((!columns.is_empty()).then_some(columns))
}

/// The type a value of `field` is a document's member as: with its scale, its
/// padding or its elements.
fn shown_cast_of(field: &crate::core::row::schema::SchemaField, value: &Option<String>) -> Option<String> {
    use crate::core::rql::type_modifier::TextTypmod;
    match (field.text_typmod(), field.scale) {
        (Some(t @ (TextTypmod::Element(_) | TextTypmod::Bpchar(1..))), _) => Some(t.type_name()),
        // (A number of more digits is as its column stores it.)
        (_, Some(scale))
            if field.db_type == crate::core::db_type::DbType::DECIMAL
                && scale <= 18
                && value.as_ref().is_some_and(|v| v.len() < 20) =>
        {
            Some(format!("numeric(38,{scale})"))
        }
        _ => read_cast_of(field).map(str::to_string),
    }
}

/// Writes the whole row `held` where `text[at..end]` names it, in the forms
/// that read one: an argument of a JSON function, `IS [NOT] NULL`, a
/// comparison with another row, and `NEW.*` (`star`) as a list of values.
/// Answers where the text goes on, `None` where the row is used another way.
fn write_record(
    out: &mut String,
    text: &str,
    at: usize,
    end: usize,
    star: bool,
    held: &Held,
    record: &dyn Fn(&str) -> Option<Held>,
) -> Option<usize> {
    const JSON: &[&str] = &[
        "to_json", "to_jsonb", "row_to_json", "json_build_object", "jsonb_build_object", "json_build_array", "jsonb_build_array",
        "json_agg", "jsonb_agg", "json_object_agg", "jsonb_object_agg",
    ];
    let before = text[..at].trim_end();
    let after = text[end..].trim_start();
    let argument = before.ends_with(|c: char| c == '(' || c == ',') && after.starts_with(|c: char| c == ')' || c == ',');
    if argument && JSON.iter().any(|f| f.eq_ignore_ascii_case(call_around(text, at))) {
        match held {
            None => {
                // (`row_to_json` takes a row, which NULL is not here.)
                let (open, call) = (out.trim_end().len(), "row_to_json(");
                if let Some(start) = open.checked_sub(call.len())
                    && out.get(start..open).is_some_and(|c| c.eq_ignore_ascii_case(call))
                {
                    out.truncate(start);
                    out.push_str("to_json(");
                }
                out.push_str("CAST(NULL AS json)");
            }
            Some(columns) if columns.is_empty() => return None,
            Some(columns) => {
                let list: Vec<String> = columns.iter().map(|c| format!("{} AS {}", c.shown, quote_ident(&c.name))).collect();
                out.push_str(&format!("(SELECT held_row FROM (SELECT {}) held_row)", list.join(", ")));
            }
        }
        return Some(end);
    }
    // The words after it.
    let word = |rest: &str| -> usize { rest.bytes().take_while(|b| b.is_ascii_alphanumeric() || *b == b'_').count() };
    let past = |rest: &str, wanted: &str| -> Option<usize> {
        let n = word(rest);
        rest[..n].eq_ignore_ascii_case(wanted).then(|| rest.len() - rest[n..].trim_start().len())
    };
    let truth = |b: bool| if b { "TRUE" } else { "FALSE" };
    let from = text.len() - after.len();
    if let Some(is) = past(after, "IS") {
        let mut k = from + is;
        let not = past(&text[k..], "NOT");
        k += not.unwrap_or(0);
        if past(&text[k..], "NULL").is_some() {
            let told = match (held, not) {
                (None, not) => not.is_none(),
                (Some(columns), None) => columns.iter().all(|c| c.value.is_none()),
                (Some(columns), Some(_)) => columns.iter().all(|c| c.value.is_some()),
            };
            out.push_str(truth(told));
            return Some(k + "NULL".len());
        }
        k += past(&text[k..], "DISTINCT")?;
        k += past(&text[k..], "FROM")?;
        let (other, k) = record_at(text, k, record)?;
        out.push_str(&rows_differ(held, &other, not.is_some()));
        return Some(k);
    }
    if !star && let Some((sign, equal)) = [("<>", false), ("!=", false), ("=", true)].into_iter().find(|(sign, _)| after.starts_with(*sign)) {
        let k = text.len() - after[sign.len()..].trim_start().len();
        let (other, k) = record_at(text, k, record)?;
        match held.is_none() || other.is_none() {
            true => out.push_str("CAST(NULL AS boolean)"),
            false => out.push_str(&rows_differ(held, &other, equal)),
        }
        return Some(k);
    }
    let listed = star
        && (before.ends_with(|c: char| c == '(' || c == ',')
            || (before.len() >= 6 && before.as_bytes()[before.len() - 6..].eq_ignore_ascii_case(b"SELECT")))
        && (after.is_empty() || after.starts_with(|c: char| c == ')' || c == ',' || c == ';') || ["FROM", "WHERE", "INTO"].iter().any(|w| past(after, w).is_some()));
    if listed && let Some(columns) = held {
        out.push_str(&columns.iter().map(|c| c.read.as_str()).collect::<Vec<_>>().join(", "));
        return Some(end);
    }
    None
}

/// The row named at `at` of `text`, as `OLD` or `OLD.*`, and where the text
/// goes on.
fn record_at(text: &str, at: usize, record: &dyn Fn(&str) -> Option<Held>) -> Option<(Held, usize)> {
    let rest = &text[at..];
    let n = rest.bytes().take_while(|b| b.is_ascii_alphanumeric() || *b == b'_').count();
    let held = record(&rest[..n].to_ascii_lowercase())?;
    if rest[n..].starts_with(".*") {
        return Some((held, at + n + 2));
    }
    (!rest[n..].starts_with(|c: char| c == '.' || c == '(')).then_some((held, at + n))
}

/// Whether two rows are distinct, or with `not` are not: a comparison of the
/// columns whose text is not the same.
fn rows_differ(a: &Held, b: &Held, not: bool) -> String {
    let mut tests: Vec<String> = Vec::new();
    match (a, b) {
        (None, None) => {}
        (Some(a), Some(b)) if a.len() == b.len() => {
            for (x, y) in a.iter().zip(b) {
                match (&x.value, &y.value) {
                    (x, y) if x == y => {}
                    (Some(_), Some(_)) => tests.push(format!("{} IS DISTINCT FROM {}", x.read, y.read)),
                    _ => tests.push("TRUE".to_string()),
                }
            }
        }
        _ => tests.push("TRUE".to_string()),
    }
    let differ = match tests.iter().any(|t| t == "TRUE") {
        true => "TRUE".to_string(),
        false if tests.is_empty() => "FALSE".to_string(),
        false => format!("({})", tests.join(" OR ")),
    };
    match (not, differ.as_str()) {
        (false, _) => differ,
        (true, "TRUE") => "FALSE".to_string(),
        (true, "FALSE") => "TRUE".to_string(),
        (true, _) => format!("(NOT {differ})"),
    }
}

/// The name of the function whose parentheses are around `at`; empty where
/// there is none.
fn call_around(text: &str, at: usize) -> &str {
    let bytes = text.as_bytes();
    let mut open: Vec<usize> = Vec::new();
    let mut i = 0;
    while i < at {
        if let Some(end) = crate::core::sql_scan::skip_quoted(bytes, i).or_else(|| crate::core::sql_scan::skip_comment(bytes, i)) {
            i = end.max(i + 1);
            continue;
        }
        match bytes[i] {
            b'(' => open.push(i),
            b')' => {
                open.pop();
            }
            _ => {}
        }
        i += 1;
    }
    let Some(&open) = open.last() else { return "" };
    let name = text[..open].trim_end();
    let n = name.bytes().rev().take_while(|b| b.is_ascii_alphanumeric() || *b == b'_').count();
    &name[name.len() - n..]
}

/// Whether the word at `start..end` can only be a name, never a variable's
/// value: an alias (`AS total`), a type (`::date`, `CAST(… AS date)`), or an
/// argument's name (`f(a => 1)`).
fn is_a_name(text: &str, start: usize, end: usize) -> bool {
    let before = text[..start].trim_end();
    let after = text[end..].trim_start();
    let aliased = before.len() < start
        && before.len().checked_sub(2).is_some_and(|at| {
            before.as_bytes()[at..].eq_ignore_ascii_case(b"AS")
                && (at == 0 || !crate::core::sql_scan::is_identifier_byte(before.as_bytes()[at - 1]))
        });
    aliased || before.ends_with("::") || after.starts_with("=>") || after.starts_with(":=")
}

/// What running a trigger function ended with.
enum Returned {
    /// `RETURN NEW` or `RETURN OLD` (a row), or `RETURN NULL` (`None`).
    Row(Option<Values>),
    /// The end of the body, or a bare `RETURN`.
    Nothing,
    /// `RETURN <expression>` in a function called from a query: its value.
    Value(Option<String>),
    /// `EXIT` (or `CONTINUE`, `exit` false) on its way to the loop it leaves,
    /// or to the [`PlStmt::Named`] of its label.
    Leave { exit: bool, label: Option<String> },
}

/// The type a `record` variable is declared with. Its fields are variables
/// of their own, named `record.field`, set when a row is assigned to it.
const RECORD: &str = "record";

/// A variable's value as a literal of its type. An object identifier that
/// `reg_variables` does not write is read as the name it prints.
fn variable_literal(database: &Database, ty: &str, value: &Option<String>) -> String {
    if let Some(written) = reg_variables::written(database, ty, value) {
        return written;
    }
    match ty {
        "" => literal(value, None),
        // A text value is its quoted string, with no cast around it: `(v
        // LIKE '%x%')::text` did not read with one ("trailing text after
        // CAST(…)").
        "text" | "varchar" | "character varying" | "refcursor" if value.is_some() => literal(value, None),
        // (Held to its length when it was assigned.)
        _ if value.is_some() && (ty.starts_with("varchar(") || ty.starts_with("character varying(")) && !ty.ends_with(']') => {
            literal(value, None)
        }
        "regclass" | "regtype" | "regproc" | "regprocedure" | "regnamespace" | "regrole" | "name" | "oid" | "refcursor" => {
            literal(value, Some("text"))
        }
        ty => literal(value, Some(ty)),
    }
}

/// Puts one row into `targets`: a single `record` takes every column as its
/// fields, anything else takes the columns by position (NULL past the last).
fn assign_row(
    database: &Database,
    vars: &mut Vec<(String, String, Option<String>)>,
    targets: &[String],
    names: &[String],
    types: &[u32],
    row: Option<Vec<Option<String>>>,
) -> Result<(), Failure> {
    let declared = |vars: &[(String, String, Option<String>)], name: &str| vars.iter().rposition(|(n, _, _)| n == name);
    if let [target] = targets
        && declared(vars, target).is_some_and(|at| vars[at].1 == RECORD)
    {
        let prefix = format!("{target}.");
        vars.retain(|(name, _, _)| !name.starts_with(&prefix));
        let mut row = row.unwrap_or_else(|| vec![None; names.len()]);
        row.resize(names.len(), None);
        for ((name, oid), value) in names.iter().zip(types.iter().chain(std::iter::repeat(&0))).zip(row) {
            vars.push((format!("{prefix}{name}"), trigger_records::type_of_oid(*oid), value));
        }
        return Ok(());
    }
    let mut values = row.unwrap_or_default().into_iter();
    for target in targets {
        let Some(at) = declared(vars, target) else {
            return Err(("42601".into(), format!("\"{target}\" is not a known variable")));
        };
        if vars[at].1 == RECORD {
            return Err(("42601".into(), format!("record variable \"{target}\" cannot be part of a multiple-item INTO list")));
        }
        let value = values.next().flatten();
        vars[at].2 = reg_variables::named(database, &vars[at].1, value);
    }
    Ok(())
}

/// Whether `expr` is true, for an `IF`, a `WHILE` or a `WHEN`.
async fn is_true(database: &Arc<Database>, state: &mut SessionState, expr: &str) -> io::Result<Result<bool, Failure>> {
    Ok(Box::pin(value_of(database, state, &format!("CASE WHEN {expr} THEN TRUE ELSE FALSE END")))
        .await?
        .map(|v| v.is_some_and(|v| v == "t" || v == "true")))
}

/// The value of one expression a client wrote.
pub(super) async fn value_of(
    database: &Arc<Database>,
    state: &mut SessionState,
    expr: &str,
) -> io::Result<Result<Option<String>, Failure>> {
    Ok(match query_as_caller(database, state, &format!("SELECT {expr}"), &[]).await? {
        Ok(rows) => Ok(rows.rows.into_iter().next().and_then(|r| r.into_iter().next()).flatten()),
        Err(e) => Err(failed(state, e)),
    })
}

/// Whether a failure in a body takes back what the body wrote: in a
/// transaction block, and in a trigger, whose writes are its statement's. A
/// function or a `DO` block outside one has committed its writes, and is not
/// asked for its time between its statements, or its caller is told of a
/// failure and writes again.
fn is_undone(state: &SessionState, ctx: &Context<'_>) -> bool {
    !ctx.trigger.table.is_empty() || state.transaction.is_some()
}

/// Before a turn of a loop, and the body of a function: one that is not
/// undone ([`is_undone`]) is asked for its time here and nowhere else
/// (`cancel::body_turn`). Any other is asked by [`run_statements`].
async fn may_turn(undone: bool) -> Result<(), Failure> {
    if undone {
        return Ok(());
    }
    crate::core::cancel::body_turn().await.map_err(stopped)
}

/// Runs `stmts`, the body of the trigger function or one of its branches.
#[allow(clippy::too_many_arguments)]
async fn run_statements(
    database: &Arc<Database>,
    state: &mut SessionState,
    ctx: &Context<'_>,
    stmts: &[PlStmt],
    new: &mut Option<Values>,
    old: &Option<Values>,
    vars: &mut Vec<(String, String, Option<String>)>,
) -> io::Result<Result<Option<Returned>, Failure>> {
    let mut at = 0;
    let around = state.called_in.len();
    let ran = run_each(database, state, ctx, stmts, new, old, vars, &mut at).await;
    state.called_in.truncate(around);
    if let Ok(Err((code, _))) = &ran {
        plpgsql_context::of_statement(state, ctx, stmts, at, code, vars);
    }
    ran
}

/// [`run_statements`]; `at` is the one that runs.
#[allow(clippy::too_many_arguments)]
async fn run_each(
    database: &Arc<Database>,
    state: &mut SessionState,
    ctx: &Context<'_>,
    stmts: &[PlStmt],
    new: &mut Option<Values>,
    old: &Option<Values>,
    vars: &mut Vec<(String, String, Option<String>)>,
    at: &mut usize,
) -> io::Result<Result<Option<Returned>, Failure>> {
    // What the body raises is its statement's to send, whatever it runs
    // between raising it and ending (`notice::hold`).
    let _notices = crate::core::notice::hold();
    if crate::core::stack_limit::low_for_a_statement() {
        return Ok(Err((crate::core::stack_limit::SQLSTATE.into(), crate::core::stack_limit::MESSAGE.into())));
    }
    let undone = is_undone(state, ctx);
    // Every turn of a loop runs its body here, an empty one too.
    if !undone {
        crate::core::cancel::give_turn().await;
    } else if let Err(e) = crate::core::cancel::step().await {
        return Ok(Err(stopped(e)));
    }
    // Each of its statements reads a replication slot for itself.
    #[cfg(feature = "logical_replication")]
    let slots = crate::core::rql::slot_changes::Body::begin();
    for (n, stmt) in stmts.iter().enumerate() {
        if matches!(stmt, PlStmt::Line(..)) {
            continue;
        }
        #[cfg(feature = "logical_replication")]
        slots.settle();
        *at = n;
        // (Of an error that was taken by what asked for it.)
        state.raised_in.clear();
        if n > 1
            && undone
            && let Err(e) = crate::core::cancel::step().await
        {
            return Ok(Err(stopped(e)));
        }
        ctx.learn(database, state, stmt, vars).await;
        plpgsql_context::enter(state, ctx, stmts, n, vars);
        match stmt {
            PlStmt::Null | PlStmt::Line(..) => {}
            // Run whole by `fire_one`; it is no statement of a PL/pgSQL body.
            PlStmt::JavaScript { function, .. } => {
                return Ok(Err(("0A000".into(), format!("javascript function {function}() can only run as a trigger"))));
            }
            PlStmt::Assign { target, expr } => {
                if let Err(e) = Box::pin(trigger_records::assign(database, state, ctx, target, expr, new, old.as_ref(), vars)).await? {
                    return Ok(Err(e));
                }
                // (A value read by a query is that query's one row.)
                if crate::core::sql_scan::contains_ignore_ascii_case(expr, b"SELECT") {
                    plpgsql_statements::set_row_count(vars, 1);
                }
            }
            PlStmt::ReturnNext(expr) => {
                if let Err(e) = Box::pin(returned_rows::next(database, state, ctx, expr.as_deref(), vars)).await? {
                    return Ok(Err(e));
                }
            }
            PlStmt::ReturnQuery { query: source, dynamic } => {
                let sql = if *dynamic {
                    let run = match Box::pin(trigger_records::dynamic(database, state, ctx, source, None, None, vars)).await? {
                        Ok(run) => run,
                        Err(e) => return Ok(Err(e)),
                    };
                    let [sql] = run.texts.as_slice() else {
                        let what = if run.texts.is_empty() { "empty query" } else { "multi-query plan" };
                        return Ok(Err(("42P11".into(), format!("cannot open {what} as cursor"))));
                    };
                    sql.clone()
                } else {
                    match substitute(source, ctx, None, None, vars) {
                        Ok(text) => text,
                        Err(e) => return Ok(Err(e)),
                    }
                };
                let refusal = if *dynamic {
                    computed_refusal(database, state, ctx, &sql).await
                } else {
                    body_refusal(database, state, ctx, &sql, false, true).await
                };
                if let Some(refusal) = refusal {
                    return Ok(Err(refusal));
                }
                match Box::pin(returned_rows::query_rows(database, state, ctx, &sql)).await? {
                    Ok(rows) => {
                        plpgsql_statements::set_row_count(vars, rows);
                        plpgsql_statements::set_found(vars, rows > 0);
                    }
                    Err(e) => return Ok(Err(e)),
                }
            }
            PlStmt::If { branches, otherwise } => {
                let mut taken: Option<&Vec<PlStmt>> = None;
                for (cond, body) in branches {
                    match plain_values::holds(ctx.database, cond, vars) {
                        Some(true) => {
                            taken = Some(body);
                            break;
                        }
                        Some(false) => continue,
                        None => {}
                    }
                    let text = match substitute(cond, ctx, new.as_ref(), old.as_ref(), vars) {
                        Ok(text) => text,
                        Err(e) => return Ok(Err(e)),
                    };
                    match Box::pin(value_of(database, state, &format!("CASE WHEN {text} THEN TRUE ELSE FALSE END"))).await? {
                        Ok(Some(v)) if v == "t" || v == "true" => {
                            taken = Some(body);
                            break;
                        }
                        Ok(_) => {}
                        Err(e) => {
                            plpgsql_context::of_part(state, ctx, &e.0, cond, vars);
                            return Ok(Err(e));
                        }
                    }
                }
                let body = taken.unwrap_or(otherwise);
                match Box::pin(run_statements(database, state, ctx, body, new, old, vars)).await? {
                    Ok(None) => {}
                    other => return Ok(other),
                }
            }
            PlStmt::Return(expr) if ctx.returned.is_some() => {
                let expr = expr.as_deref().map(str::trim).filter(|e| !e.is_empty());
                return match Box::pin(returned_rows::end_of_rows(database, state, ctx, expr, vars)).await? {
                    Ok(()) => Ok(Ok(Some(Returned::Nothing))),
                    Err(e) => Ok(Err(e)),
                };
            }
            PlStmt::Return(expr) if ctx.function => {
                let Some(expr) = expr.as_deref().map(str::trim).filter(|e| !e.is_empty()) else {
                    return Ok(Ok(Some(Returned::Nothing)));
                };
                let (value, from) = match plain_values::value(ctx.database, expr, vars) {
                    Some((value, ty)) => (value, ty.to_string()),
                    None => {
                        let text = match substitute(expr, ctx, None, None, vars) {
                            Ok(text) => text,
                            Err(e) => return Ok(Err(e)),
                        };
                        match Box::pin(trigger_records::typed_value(database, state, &text)).await? {
                            Ok(v) => v,
                            Err(e) => return Ok(Err(e)),
                        }
                    }
                };
                // As the function's type holds it: 3.7 of an `integer` one is 4.
                let returns = vars.iter().find(|(name, _, _)| name == plpgsql_statements::RETURNS).map(|(_, ty, _)| ty.clone());
                let returns = returns.filter(|ty| !ty.eq_ignore_ascii_case("void")).unwrap_or_default();
                let fitted = Box::pin(trigger_records::fit(database, state, &returns, &from, value)).await?;
                if fitted.is_err() {
                    plpgsql_context::of_body(state, ctx, " while casting return value to function's return type");
                }
                return Ok(fitted.map(|v| Some(Returned::Value(v))));
            }
            PlStmt::Return(expr) => {
                let returned = match expr.as_deref().map(|e| e.trim().to_ascii_uppercase()) {
                    None => Returned::Nothing,
                    Some(e) if e == "NEW" => Returned::Row(new.clone()),
                    Some(e) if e == "OLD" => Returned::Row(old.clone()),
                    Some(e) if e == "NULL" => Returned::Row(None),
                    // The one form that serves every event: `NEW` is NULL in
                    // a DELETE, `OLD` in an INSERT.
                    Some(e) if e.split_whitespace().collect::<String>() == "COALESCE(NEW,OLD)" => {
                        Returned::Row(new.clone().or_else(|| old.clone()))
                    }
                    Some(e) if e.split_whitespace().collect::<String>() == "COALESCE(OLD,NEW)" => {
                        Returned::Row(old.clone().or_else(|| new.clone()))
                    }
                    Some(other) => {
                        let expr = expr.as_deref().unwrap_or_default();
                        match Box::pin(trigger_records::returned_row(database, state, ctx, expr, new.as_ref(), old.as_ref(), vars)).await? {
                            Some(Ok(row)) => return Ok(Ok(Some(Returned::Row(row)))),
                            Some(Err(e)) => return Ok(Err(e)),
                            None => {}
                        }
                        return Ok(Err(("0A000".into(), format!("a trigger function returns NEW, OLD or NULL, not {other}"))));
                    }
                };
                return Ok(Ok(Some(returned)));
            }
            PlStmt::Raise { .. } => {
                if let Err(e) = Box::pin(plpgsql_statements::raise(database, state, ctx, stmt, (new.as_ref(), old.as_ref()), vars)).await? {
                    return Ok(Err(e));
                }
            }
            PlStmt::Reraise => {
                plpgsql_context::again(state, ctx, vars);
                return Ok(Err(plpgsql_statements::raise_again(vars)));
            }
            PlStmt::Assert { condition, message } => {
                let rows = (new.as_ref(), old.as_ref());
                let ran = plpgsql_statements::assert(database, state, ctx, condition, message.as_deref(), rows, vars);
                if let Err(e) = Box::pin(ran).await? {
                    return Ok(Err(e));
                }
            }
            PlStmt::Diagnostics { stacked, items } => {
                if let Err(e) = Box::pin(plpgsql_statements::diagnostics(database, state, ctx, new, vars, *stacked, items)).await? {
                    return Ok(Err(e));
                }
            }
            PlStmt::Call(text) => {
                if let Err(e) = Box::pin(plpgsql_statements::call(database, state, ctx, text, (new.as_ref(), old.as_ref()), vars)).await? {
                    return Ok(Err(e));
                }
            }
            PlStmt::Open { cursor, scroll, of } => {
                let rows = (new.as_ref(), old.as_ref());
                if let Err(e) = Box::pin(plpgsql_cursors::open(database, state, ctx, cursor, scroll, of, rows, vars)).await? {
                    return Ok(Err(e));
                }
            }
            PlStmt::Fetch { .. } => {
                if let Err(e) = Box::pin(plpgsql_cursors::fetch(database, state, ctx, stmt, new, old.as_ref(), vars)).await? {
                    return Ok(Err(e));
                }
            }
            PlStmt::Close(cursor) => {
                if let Err(e) = Box::pin(plpgsql_cursors::close(database, state, cursor, vars)).await? {
                    return Ok(Err(e));
                }
            }
            PlStmt::Case { operand, branches, otherwise } => {
                let rows = (new.as_ref(), old.as_ref());
                let written = operand;
                let operand = match Box::pin(plpgsql_statements::operand(database, state, ctx, written, rows, vars)).await? {
                    Ok(operand) => operand,
                    Err(e) => {
                        plpgsql_context::of_part(state, ctx, &e.0, written, vars);
                        return Ok(Err(e));
                    }
                };
                let mut taken = otherwise;
                for (tested, body) in branches {
                    let text = match substitute(tested, ctx, new.as_ref(), old.as_ref(), vars) {
                        Ok(text) => text,
                        Err(e) => return Ok(Err(e)),
                    };
                    match Box::pin(is_true(database, state, &format!("{operand} IN ({text})"))).await? {
                        Ok(true) => {
                            taken = body;
                            break;
                        }
                        Ok(false) => {}
                        Err(e) => return Ok(Err(e)),
                    }
                }
                match Box::pin(run_statements(database, state, ctx, taken, new, old, vars)).await? {
                    Ok(None) => {}
                    other => return Ok(other),
                }
            }
            PlStmt::Scoped { declarations, block } => {
                let rows = (new.as_ref(), old.as_ref());
                if let Err(e) = Box::pin(plpgsql_statements::declare(database, state, ctx, declarations, rows, vars)).await? {
                    return Ok(Err(e));
                }
                let ran = Box::pin(run_statements(database, state, ctx, std::slice::from_ref(&**block), new, old, vars)).await?;
                plpgsql_statements::undeclare(vars, declarations);
                match ran {
                    Ok(None) => {}
                    other => return Ok(other),
                }
            }
            PlStmt::Named { label, body } => match Box::pin(run_statements(database, state, ctx, body, new, old, vars)).await? {
                Ok(None) => {}
                Ok(Some(Returned::Leave { label: Some(left), .. })) if left == *label => {}
                other => return Ok(other),
            },
            PlStmt::Block { body, handlers } => {
                match Box::pin(run_block(database, state, ctx, body, handlers, new, old, vars)).await? {
                    Ok(None) => {}
                    other => return Ok(other),
                }
            }
            PlStmt::ForQuery { targets, query: source, dynamic: false, array: None, body } if plpgsql_cursors::loops_over(source, vars) => {
                let ran = plpgsql_cursors::each_row(database, state, ctx, targets, source, body, new, old, vars);
                match Box::pin(ran).await? {
                    Ok(None) => {}
                    other => return Ok(other),
                }
            }
            PlStmt::ForQuery { targets, query: source, dynamic, array, body } => {
                let holds_arrays = |ty: &str| ty.trim_end().ends_with(']') || ty.to_ascii_lowercase().contains(" array");
                let sql = if *dynamic {
                    let run = match Box::pin(trigger_records::dynamic(database, state, ctx, source, new.as_ref(), old.as_ref(), vars)).await? {
                        Ok(run) => run,
                        Err(e) => return Ok(Err(e)),
                    };
                    let [sql] = run.texts.as_slice() else {
                        let what = if run.texts.is_empty() { "empty query" } else { "multi-query plan" };
                        return Ok(Err(("42P11".into(), format!("cannot open {what} as cursor"))));
                    };
                    if let Some(refusal) = computed_refusal(database, state, ctx, sql).await {
                        return Ok(Err(refusal));
                    }
                    sql.clone()
                } else {
                    // A part of an array would be taken by a text variable.
                    let into = vars.iter().rfind(|(name, _, _)| source.starts_with(triggers::SLICES) && targets.first() == Some(name));
                    if into.is_some_and(|(_, ty, _)| !holds_arrays(ty)) {
                        let message = "FOREACH ... SLICE loop variable must be of an array type";
                        return Ok(Err(("42804".into(), message.into())));
                    }
                    let text = match substitute(source, ctx, new.as_ref(), old.as_ref(), vars) {
                        Ok(text) => text,
                        Err(e) => return Ok(Err(e)),
                    };
                    if let Some(refusal) = body_refusal(database, state, ctx, &text, false, true).await {
                        return Ok(Err(refusal));
                    }
                    text
                };
                // Read whole before the first iteration, so the body may
                // change what the query read.
                let found = match Box::pin(query_for_body(database, state, &sql)).await? {
                    Ok(found) => found,
                    Err(e) => return Ok(Err(failed(state, e))),
                };
                // Its rows are here: what a slot gave is not kept for the loop.
                #[cfg(feature = "logical_replication")]
                slots.settle();
                let any = !found.rows.is_empty();
                if let Some(array) = array {
                    // No element: a NULL is told from an empty array. (Not of
                    // a call, which would run twice.)
                    if !any && !array.contains('(') {
                        let asked = match substitute(&format!("SELECT ({array}) IS NULL"), ctx, new.as_ref(), old.as_ref(), vars) {
                            Ok(asked) => asked,
                            Err(e) => return Ok(Err(e)),
                        };
                        let null = match Box::pin(query_as_caller(database, state, &asked, &[])).await? {
                            Ok(null) => null,
                            Err(e) => return Ok(Err(failed(state, e))),
                        };
                        if null.rows.first().and_then(|r| r.first()).and_then(|v| v.as_deref()) == Some("t") {
                            return Ok(Err(("22004".into(), "FOREACH expression must not be null".into())));
                        }
                    }
                    if vars.iter().rfind(|(name, _, _)| targets.first() == Some(name)).is_some_and(|(_, ty, _)| holds_arrays(ty)) {
                        return Ok(Err(("42804".into(), "FOREACH loop variable must not be of an array type".into())));
                    }
                }
                // A query without rows makes its target NULL; an array without
                // elements leaves it.
                if !any && array.is_none() && !source.starts_with(triggers::SLICES) {
                    let placed = trigger_records::place_row(database, state, ctx, new, vars, targets, &found.names, &found.types, None);
                    if let Err(e) = Box::pin(placed).await? {
                        return Ok(Err(e));
                    }
                }
                for row in found.rows {
                    let placed =
                        trigger_records::place_row(database, state, ctx, new, vars, targets, &found.names, &found.types, Some(row));
                    if let Err(e) = Box::pin(placed).await? {
                        return Ok(Err(e));
                    }
                    if let Err(e) = may_turn(undone).await {
                        return Ok(Err(e));
                    }
                    match Box::pin(run_statements(database, state, ctx, body, new, old, vars)).await? {
                        Ok(None) | Ok(Some(Returned::Leave { exit: false, label: None })) => {}
                        Ok(Some(Returned::Leave { exit: true, label: None })) => break,
                        other => {
                            // Left for an outer label, the loop has ended too.
                            if other.is_ok() {
                                plpgsql_statements::set_found(vars, any);
                            }
                            return Ok(other);
                        }
                    }
                }
                plpgsql_statements::set_found(vars, any);
            }
            PlStmt::ForRange { var, from, to, step, reverse, body } => {
                let mut bounds = [0i64; 3];
                for (slot, expr) in bounds.iter_mut().zip([Some(from), Some(to), step.as_ref()]) {
                    let Some(expr) = expr else {
                        *slot = 1;
                        continue;
                    };
                    let bound = match plain_values::value(ctx.database, expr, vars) {
                        Some((value, _)) => Ok(value),
                        None => {
                            let text = match substitute(expr, ctx, new.as_ref(), old.as_ref(), vars) {
                                Ok(text) => text,
                                Err(e) => return Ok(Err(e)),
                            };
                            Box::pin(value_of(database, state, &text)).await?
                        }
                    };
                    *slot = match bound {
                        Ok(Some(v)) => match v.trim().parse::<i64>() {
                            Ok(n) => n,
                            Err(_) => return Ok(Err(("22P02".into(), format!("invalid input syntax for type integer: \"{v}\"")))),
                        },
                        Ok(None) => return Ok(Err(("22004".into(), "a bound of a FOR loop cannot be null".into()))),
                        Err(e) => {
                            plpgsql_context::of_part(state, ctx, &e.0, expr, vars);
                            return Ok(Err(e));
                        }
                    };
                }
                let [from, to, step] = bounds;
                if step <= 0 {
                    return Ok(Err(("22023".into(), "BY value of FOR loop must be greater than zero".into())));
                }
                // The loop variable is the loop's own: one declared with its
                // name is hidden for the loop and keeps its value. Found again
                // from the end each time, because a row put into a record in
                // the body moves what stands after the record's old fields.
                vars.push((var.clone(), "integer".to_string(), None));
                let own = |vars: &[(String, String, Option<String>)]| vars.iter().rposition(|(name, _, _)| name == var);
                let mut i = from;
                let mut outcome = None;
                let any = if *reverse { i >= to } else { i <= to };
                while if *reverse { i >= to } else { i <= to } {
                    if let Some(at) = own(vars) {
                        vars[at].2 = Some(i.to_string());
                    }
                    if let Err(e) = may_turn(undone).await {
                        outcome = Some(Err(e));
                        break;
                    }
                    match Box::pin(run_statements(database, state, ctx, body, new, old, vars)).await? {
                        Ok(None) | Ok(Some(Returned::Leave { exit: false, label: None })) => {}
                        Ok(Some(Returned::Leave { exit: true, label: None })) => break,
                        other => {
                            outcome = Some(other);
                            break;
                        }
                    }
                    i = match if *reverse { i.checked_sub(step) } else { i.checked_add(step) } {
                        Some(next) => next,
                        None => break,
                    };
                }
                if let Some(at) = own(vars) {
                    vars.remove(at);
                }
                if !matches!(outcome, Some(Err(_))) {
                    plpgsql_statements::set_found(vars, any);
                }
                if let Some(other) = outcome {
                    return Ok(other);
                }
            }
            PlStmt::While { cond, body } => loop {
                #[cfg(feature = "logical_replication")]
                slots.settle();
                if let Some(cond) = cond {
                    let holds = match plain_values::holds(ctx.database, cond, vars) {
                        Some(holds) => holds,
                        None => {
                            let text = match substitute(cond, ctx, new.as_ref(), old.as_ref(), vars) {
                                Ok(text) => text,
                                Err(e) => return Ok(Err(e)),
                            };
                            match Box::pin(is_true(database, state, &text)).await? {
                                Ok(holds) => holds,
                                Err(e) => return Ok(Err(e)),
                            }
                        }
                    };
                    if !holds {
                        break;
                    }
                }
                if let Err(e) = may_turn(undone).await {
                    return Ok(Err(e));
                }
                match Box::pin(run_statements(database, state, ctx, body, new, old, vars)).await? {
                    Ok(None) | Ok(Some(Returned::Leave { exit: false, label: None })) => {}
                    Ok(Some(Returned::Leave { exit: true, label: None })) => break,
                    other => return Ok(other),
                }
            },
            PlStmt::Leave { exit, label, when } => {
                let leaves = match when {
                    None => true,
                    Some(cond) => match plain_values::holds(ctx.database, cond, vars) {
                        Some(leaves) => leaves,
                        None => {
                            let text = match substitute(cond, ctx, new.as_ref(), old.as_ref(), vars) {
                                Ok(text) => text,
                                Err(e) => return Ok(Err(e)),
                            };
                            match Box::pin(is_true(database, state, &text)).await? {
                                Ok(leaves) => leaves,
                                Err(e) => return Ok(Err(e)),
                            }
                        }
                    },
                };
                if leaves {
                    return Ok(Ok(Some(Returned::Leave { exit: *exit, label: label.clone() })));
                }
            }
            PlStmt::SelectInto { targets, query: source, strict } => {
                // (`SHOW x INTO v`: the setting's name is no variable.)
                let utility = triggers::is_utility(first_word(source));
                let text = if utility {
                    source.trim().to_string()
                } else {
                    match substitute(source, ctx, new.as_ref(), old.as_ref(), vars) {
                        Ok(text) => text,
                        Err(e) => return Ok(Err(e)),
                    }
                };
                if let Some(refusal) = body_refusal(database, state, ctx, &text, false, true).await {
                    return Ok(Err(refusal));
                }
                let found = match Box::pin(query_for_body(database, state, &text)).await? {
                    Ok(found) => found,
                    Err(e) => return Ok(Err(failure_of(state, e, utility))),
                };
                if !undone {
                    crate::core::cancel::has_written(&text);
                }
                let first = match trigger_records::one_row(found.rows, &text, *strict) {
                    Ok(first) => first,
                    Err(e) => return Ok(Err(e)),
                };
                let any = first.is_some();
                let placed = trigger_records::place_row(database, state, ctx, new, vars, targets, &found.names, &found.types, first);
                if let Err(e) = Box::pin(placed).await? {
                    return Ok(Err(e));
                }
                plpgsql_statements::set_row_count(vars, usize::from(any));
                if !utility {
                    plpgsql_statements::set_found(vars, any);
                }
            }
            // `EXECUTE expr`: the statements it computes, each run in turn.
            // `INTO` takes the first row of the last.
            PlStmt::Sql(sql) if dynamic_execute(sql).is_some() => {
                let expr = dynamic_execute(sql).expect("checked by the guard");
                let run = match Box::pin(trigger_records::dynamic(database, state, ctx, expr, new.as_ref(), old.as_ref(), vars)).await? {
                    Ok(run) => run,
                    Err(e) => return Ok(Err(e)),
                };
                if run.targets.is_empty() {
                    let texts: Vec<PlStmt> = run.texts.into_iter().map(PlStmt::Computed).collect();
                    match Box::pin(run_statements(database, state, ctx, &texts, new, old, vars)).await? {
                        Ok(None) => {}
                        other => return Ok(other),
                    }
                    continue;
                }
                let mut found = Rows { names: Vec::new(), types: Vec::new(), rows: Vec::new(), description: None, data: Vec::new() };
                for text in &run.texts {
                    if let Some(refusal) = computed_refusal(database, state, ctx, text).await {
                        return Ok(Err(refusal));
                    }
                    found = match Box::pin(query_for_body(database, state, text)).await? {
                        Ok(found) => found,
                        Err(e) => {
                            let failure = failure_of(state, e, triggers::is_utility(first_word(text)));
                            if !plpgsql_context::is_sql(ctx) {
                                plpgsql_context::of_text(state, &failure.0, text);
                            }
                            return Ok(Err(failure));
                        }
                    };
                    if !undone {
                        crate::core::cancel::has_written(text);
                    }
                }
                let last = run.texts.last().map(String::as_str).unwrap_or_default();
                let rows = found.rows.len();
                let first = match trigger_records::one_row(found.rows, last, run.strict) {
                    Ok(first) => first,
                    Err(e) => return Ok(Err(e)),
                };
                let placed = trigger_records::place_row(database, state, ctx, new, vars, &run.targets, &found.names, &found.types, first);
                if let Err(e) = Box::pin(placed).await? {
                    return Ok(Err(e));
                }
                plpgsql_statements::set_row_count(vars, rows);
            }
            PlStmt::Perform(sql) | PlStmt::Sql(sql) | PlStmt::Computed(sql) => {
                let dynamic = matches!(stmt, PlStmt::Computed(_));
                let text = if dynamic || triggers::is_utility(first_word(sql)) {
                    // It reads no variables: `SET x = v` sets the text `v`.
                    sql.clone()
                } else {
                    match substitute(sql, ctx, new.as_ref(), old.as_ref(), vars) {
                        Ok(text) => text,
                        Err(e) => return Ok(Err(e)),
                    }
                };
                if dynamic && let Some(refusal) = dynamic_refusal(&text) {
                    return Ok(Err(refusal));
                }
                // The `INTO` of a computed one names a table, not a variable.
                let made = if dynamic { crate::core::sql_scan::select_into(&text) } else { None };
                let text = made.unwrap_or(text);
                let text = crate::core::sql_scan::plain_schema_change(&text).unwrap_or(text);
                if let Some(refusal) = body_refusal(database, state, ctx, &text, dynamic, dynamic).await {
                    return Ok(Err(refusal));
                }
                if state.transaction.is_some() && let Some(commit) = transaction_end(&text) {
                    if let Err(e) = end_in_body(database, state, commit).await? {
                        return Ok(Err(e));
                    }
                    continue;
                }
                if let Some((code, message)) = Box::pin(policy_paths::ddl_refusal(database, state, &text)).await {
                    return Ok(Err((code.to_string(), message)));
                }
                // A hash partition made one by one, as a `DO` loop over
                // `EXECUTE format('CREATE TABLE … PARTITION OF … FOR VALUES
                // WITH (MODULUS …)')` makes them: checked and taken as said,
                // as at the top level (`declared_partition_statements`).
                if let Some(parsed) = crate::core::rql::declared_partitions::parse_statement(&text)
                    && let Some(answer) = Box::pin(super::declared_partition_statements::hash_partition_in_body(database, state, parsed)).await
                {
                    if let Err(e) = answer {
                        return Ok(Err(e));
                    }
                    continue;
                }
                match Box::pin(policy_paths::run_client_statement(database, state, &text)).await? {
                    Ok(tag) => plpgsql_statements::completed(vars, &text, &tag, dynamic),
                    Err(e) => return Ok(Err(failure_of(state, e, triggers::is_utility(first_word(&text))))),
                }
                if !undone {
                    crate::core::cancel::has_written(&text);
                }
                // A `DO` block's schema changes, for a branch's DDL log
                // (`branch_ddl`); a trigger's are its statement's business.
                if ctx.trigger.function == "inline_code_block" && super::schema_verb(&text) {
                    state.branch_ddl.push(text);
                }
            }
        }
    }
    Ok(Ok(None))
}

/// A nested block. One with handlers is PostgreSQL's subtransaction: a
/// savepoint its failure rolls back to, whether the transaction is a `BEGIN`'s,
/// a batch's or the body's own.
#[allow(clippy::too_many_arguments)]
async fn run_block(
    database: &Arc<Database>,
    state: &mut SessionState,
    ctx: &Context<'_>,
    body: &[PlStmt],
    handlers: &[(Vec<String>, Vec<PlStmt>)],
    new: &mut Option<Values>,
    old: &Option<Values>,
    vars: &mut Vec<(String, String, Option<String>)>,
) -> io::Result<Result<Option<Returned>, Failure>> {
    if handlers.is_empty() {
        return Box::pin(run_statements(database, state, ctx, body, new, old, vars)).await;
    }
    // A batch's implicit transaction takes no savepoint of its client's; this
    // one is the body's.
    let implicit = state.transaction.as_mut().is_some_and(|t| std::mem::take(&mut t.implicit));
    let ran = run_handled_block(database, state, ctx, body, handlers, new, old, vars).await;
    if implicit && let Some(t) = state.transaction.as_mut() {
        t.implicit = true;
    }
    ran
}

#[allow(clippy::too_many_arguments)]
async fn run_handled_block(
    database: &Arc<Database>,
    state: &mut SessionState,
    ctx: &Context<'_>,
    body: &[PlStmt],
    handlers: &[(Vec<String>, Vec<PlStmt>)],
    new: &mut Option<Values>,
    old: &Option<Values>,
    vars: &mut Vec<(String, String, Option<String>)>,
) -> io::Result<Result<Option<Returned>, Failure>> {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    // No transaction only for a body that cannot run in one
    // ([`fits_a_block`]): each of its statements commits on its own, and there
    // is nothing to take back but the settings.
    let in_block = state.transaction.is_some();
    let mut savepoint: Option<String> = None;
    if in_block {
        let name = format!("rdb_plpgsql_{}", NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed));
        if let Err(e) = Box::pin(super::view_statements::run_internal(database, state, &format!("SAVEPOINT {name}"))).await? {
            return Ok(Err(failure(e)));
        }
        savepoint = Some(name);
    }
    let settings = (!in_block).then(|| state.settings_mark());
    let batch_error = state.error_in_batch;
    #[cfg(feature = "logical_replication")]
    let slots = crate::core::rql::slot_changes::mark();
    let (code, message) = match Box::pin(run_statements(database, state, ctx, body, new, old, vars)).await? {
        Ok(result) => {
            if let Some(name) = &savepoint {
                let _ = Box::pin(super::view_statements::run_internal(database, state, &format!("RELEASE SAVEPOINT {name}"))).await?;
                // Refused when the body ended the transaction: no error of
                // the client's statement.
                state.error_in_batch = batch_error;
            }
            return Ok(Ok(result));
        }
        Err(e) => e,
    };
    let handler = handlers.iter().find(|(conditions, _)| conditions.iter().any(|c| crate::core::rql::plpgsql_conditions::takes(c, &code)));
    let Some((_, stmts)) = handler else {
        return Ok(Err((code, message)));
    };
    // A session that was ended is not kept by a handler, nor is a statement
    // past a limit of the server's.
    if code == "57014" && crate::core::cancel::tripped().is_some() {
        let ended = || super::current_session_cancel().is_some_and(|s| s.is_terminated());
        let goes_on = !ended() && crate::core::cancel::current().is_some_and(|c| c.taken_by_a_handler());
        if goes_on && ended() {
            let _ = crate::core::cancel::current().map(|c| c.flag(crate::core::cancel::CancelReason::UserRequest));
        }
        if !goes_on || ended() {
            return Ok(Err((code, message)));
        }
    }
    // What the body took from a replication slot is there again.
    #[cfg(feature = "logical_replication")]
    crate::core::rql::slot_changes::back_to(slots);
    // The error was handled: it is not the statement's. Cleared before the
    // savepoint is rolled back to, which would otherwise be reported as
    // failing with it.
    state.statement_failed = false;
    state.statement_error = None;
    let context = std::mem::take(&mut state.raised_in).join("\n");
    ctx.placed.store(false, std::sync::atomic::Ordering::Relaxed);
    if let Some(name) = &savepoint {
        for sql in [format!("ROLLBACK TO SAVEPOINT {name}"), format!("RELEASE SAVEPOINT {name}")] {
            if let Err(e) = Box::pin(super::view_statements::run_internal(database, state, &sql)).await? {
                return Ok(Err(failure(e)));
            }
        }
    }
    if let Some(mark) = settings {
        state.settings_back_to(mark);
    }
    state.statement_failed = false;
    state.statement_error = None;
    state.error_in_batch = batch_error;
    let (said, mut fields, text) = plpgsql_statements::told_to_handler(database, &code, message).await;
    fields.push((b'W', context));
    let taken = plpgsql_statements::take(vars, &code, &said, fields, text);
    let ran = Box::pin(run_statements(database, state, ctx, stmts, new, old, vars)).await?;
    plpgsql_statements::untake(vars, taken);
    Ok(ran)
}

/// Whether `text` is `COMMIT` (true) or `ROLLBACK` (false) of the whole
/// transaction, as a PL/pgSQL body may write them.
fn transaction_end(text: &str) -> Option<bool> {
    let mut words = text.trim().trim_end_matches(';').split_whitespace();
    let commit = match words.next()? {
        w if w.eq_ignore_ascii_case("COMMIT") => true,
        w if w.eq_ignore_ascii_case("ROLLBACK") => false,
        _ => return None,
    };
    words.all(|w| ["WORK", "TRANSACTION", "AND", "NO", "CHAIN"].iter().any(|k| w.eq_ignore_ascii_case(k))).then_some(commit)
}

/// The first word of a statement, past its comments.
fn first_word(text: &str) -> &str {
    let text = crate::core::sql_scan::after_leading_comments(text);
    &text[..text.bytes().take_while(|b| crate::core::sql_scan::is_identifier_byte(*b)).count()]
}

/// The first words of a statement, uppercased: enough to tell what it is.
fn first_words(text: &str) -> Vec<String> {
    crate::core::sql_scan::after_leading_comments(text)
        .split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
        .filter(|w| !w.is_empty())
        .take(8)
        .map(str::to_ascii_uppercase)
        .collect()
}

/// PostgreSQL's name of the utility statement that opens with `words`, for
/// its messages.
fn command_tag(words: &[String]) -> String {
    let word = |n: usize| words.get(n).map_or("", String::as_str);
    match word(0) {
        "SET" if word(1) == "CONSTRAINTS" => "SET CONSTRAINTS".to_string(),
        "LOCK" => "LOCK TABLE".to_string(),
        "ANALYSE" => "ANALYZE".to_string(),
        "REFRESH" => "REFRESH MATERIALIZED VIEW".to_string(),
        "IMPORT" => "IMPORT FOREIGN SCHEMA".to_string(),
        "SECURITY" => "SECURITY LABEL".to_string(),
        "REASSIGN" => "REASSIGN OWNED".to_string(),
        "DEALLOCATE" if words.iter().any(|w| w == "ALL") => "DEALLOCATE ALL".to_string(),
        "DISCARD" if word(1) == "TEMPORARY" => "DISCARD TEMP".to_string(),
        "DISCARD" => format!("DISCARD {}", word(1)),
        first => first.to_string(),
    }
}

/// What PostgreSQL calls the statement when it is one that manages
/// transactions of its own, so no function and no transaction block may hold
/// it; `None` for any other.
fn own_transactions(words: &[String], text: &str) -> Option<String> {
    let word = |n: usize| words.get(n).map_or("", String::as_str);
    match word(0) {
        "VACUUM" => Some("VACUUM".to_string()),
        "REINDEX" => {
            // `REINDEX [(options)] kind [CONCURRENTLY] name`.
            let rest = text[text.to_ascii_uppercase().find("REINDEX")? + 7..].trim_start();
            let (options, rest) = match rest.strip_prefix('(').and_then(|r| r.split_once(')')) {
                Some((options, rest)) => (options, rest),
                None => ("", rest),
            };
            let asked = options.split(',').any(|option| {
                let mut said = option.split_whitespace();
                said.next().is_some_and(|w| w.eq_ignore_ascii_case("CONCURRENTLY"))
                    && !said.next().is_some_and(|v| ["false", "off", "0"].iter().any(|no| v.eq_ignore_ascii_case(no)))
            });
            let rest = first_words(rest);
            let kind = rest.first().map_or("", String::as_str);
            if asked || rest.get(1).is_some_and(|w| w == "CONCURRENTLY") {
                Some("REINDEX CONCURRENTLY".to_string())
            } else {
                ["DATABASE", "SCHEMA", "SYSTEM"].contains(&kind).then(|| format!("REINDEX {kind}"))
            }
        }
        // One of every table, not of the one it names.
        "CLUSTER" => (words.len() == 1 || (words.len() == 2 && word(1) == "VERBOSE")).then(|| "CLUSTER".to_string()),
        "DISCARD" => (word(1) == "ALL").then(|| "DISCARD ALL".to_string()),
        "ALTER" if word(1) == "SYSTEM" => Some("ALTER SYSTEM".to_string()),
        "CREATE" | "DROP" if word(1) == "DATABASE" => Some(format!("{} DATABASE", word(0))),
        _ => index_concurrently(text).map(str::to_string),
    }
}

/// PostgreSQL's name of `text` when it is one of the index and partition
/// statements it runs in transactions of its own, for their `CONCURRENTLY`.
pub(super) fn index_concurrently(text: &str) -> Option<&'static str> {
    if !crate::core::sql_scan::contains_ignore_ascii_case(text, b"CONCURRENTLY") {
        return None;
    }
    let plain = triggers::without_comments(text);
    // A quoted name is no keyword, `"concurrently"` neither.
    let words: Vec<&str> = plain.trim_end_matches(|c: char| c == ';' || c.is_whitespace()).split_whitespace().collect();
    let is = |n: usize, word: &str| words.get(n).is_some_and(|w| w.eq_ignore_ascii_case(word));
    if is(0, "CREATE") {
        let at = if is(1, "UNIQUE") { 2 } else { 1 };
        return (is(at, "INDEX") && is(at + 1, "CONCURRENTLY")).then_some("CREATE INDEX CONCURRENTLY");
    }
    if is(0, "DROP") {
        return (is(1, "INDEX") && is(2, "CONCURRENTLY")).then_some("DROP INDEX CONCURRENTLY");
    }
    let last = words.len().checked_sub(1)?;
    (is(0, "ALTER") && is(1, "TABLE") && is(last, "CONCURRENTLY") && (2..last).any(|n| is(n, "DETACH") && is(n + 1, "PARTITION")))
        .then_some("ALTER TABLE ... DETACH CONCURRENTLY")
}

/// What of a `DROP INDEX CONCURRENTLY` PostgreSQL does not support: more than
/// one index, and `CASCADE`.
pub(super) fn drop_concurrently_refusal(stmt: &str) -> Option<&'static str> {
    let text = crate::core::sql_scan::after_leading_comments(stmt);
    if !crate::core::sql_scan::starts_with_keyword(text, "DROP") || index_concurrently(text).is_none() {
        return None;
    }
    let plain = triggers::without_comments(text);
    let plain = plain.trim_end_matches(|c: char| c == ';' || c.is_whitespace());
    if crate::core::sql_scan::split_top_level(plain, b',').len() > 1 {
        return Some("dropping multiple objects");
    }
    // An index called so is `DROP INDEX CONCURRENTLY cascade`, a syntax
    // error in PostgreSQL.
    plain.split_whitespace().next_back().is_some_and(|w| w.eq_ignore_ascii_case("CASCADE")).then_some("CASCADE")
}

/// PostgreSQL's name of `stmt` when it is an index statement that no
/// transaction block may hold: one said `CONCURRENTLY`, and a `REINDEX` of
/// more than one table.
///
/// Built within the block here, and taken back by its `ROLLBACK`, they were
/// run: a migration that PostgreSQL refuses passed its test on this engine.
pub(super) fn refused_in_a_block(stmt: &str) -> Option<String> {
    let text = crate::core::sql_scan::after_leading_comments(stmt);
    if crate::core::sql_scan::starts_with_keyword(text, "REINDEX") {
        let plain = triggers::without_comments(text);
        return own_transactions(&first_words(&plain), &plain);
    }
    ["CREATE", "DROP", "ALTER"]
        .iter()
        .any(|w| crate::core::sql_scan::starts_with_keyword(text, w))
        .then(|| index_concurrently(text))
        .flatten()
        .map(str::to_string)
}

/// Why a body may not run `text`, with PostgreSQL's code and words; `None`
/// when it may. `dynamic`: the text is one an `EXECUTE` computed. `kept`: the
/// rows it gives have somewhere to go, or are dropped as an `EXECUTE`'s are.
///
/// And why the session may not, by the operator's deny-list and the features
/// off for its database (`policy_hooks::check_statement`): a client's own
/// statement is asked at the statement gate, which a body's passes as the
/// engine's.
async fn body_refusal(
    database: &Arc<Database>,
    state: &SessionState,
    ctx: &Context<'_>,
    text: &str,
    dynamic: bool,
    kept: bool,
) -> Option<Failure> {
    // (A comment between its words is no word; the body's own are gone.)
    let plain;
    let mut text = if dynamic && (text.contains("/*") || text.contains("--")) {
        plain = triggers::without_comments(text);
        plain.trim_start()
    } else {
        crate::core::sql_scan::after_leading_comments(text)
    };
    // `EXECUTE 'EXECUTE q'` runs what was prepared as `q`.
    for _ in 0..8 {
        let Some(Ok(sql_prepare::SqlPrepare::Execute { name, .. })) = sql_prepare::parse(text) else { break };
        let Some(prepared) = state.sql_prepared.get(&name) else { break };
        text = crate::core::sql_scan::after_leading_comments(&prepared.body);
    }
    if !state.system_catalog && !state.system_statement {
        let session = crate::core::policy_hooks::SessionContext {
            role: &state.principal.name,
            database: &database.name,
            protocol: "pgwire",
            superuser: state.principal.superuser,
        };
        if let Err(e) = crate::core::policy_hooks::check_statement(&session, text, state.standing()) {
            let (code, message) = crate::core::policy_hooks::refusal_parts(&e);
            return Some((code.to_string(), message.to_string()));
        }
    }
    #[cfg(feature = "sharding")]
    if let Some((code, message)) = super::one_shard::refusal(database, state, text).await {
        return Some((code.to_string(), message));
    }
    // Most of a body is reads and writes, and a trigger's runs for each row.
    let first = first_word(text);
    if !triggers::is_utility(first)
        && !["BEGIN", "END", "COMMIT", "ROLLBACK", "EXPLAIN", "ALTER", "CREATE", "DROP"].iter().any(|w| first.eq_ignore_ascii_case(w))
    {
        return None;
    }
    let refuse = |code: &str, message: String| Some((code.to_string(), message));
    let words = first_words(text);
    let word = |n: usize| words.get(n).map_or("", String::as_str);
    let transaction = match word(0) {
        "BEGIN" | "START" | "END" | "ABORT" | "SAVEPOINT" | "RELEASE" => true,
        // Written in the body itself, these end its transaction.
        "COMMIT" | "ROLLBACK" => dynamic,
        "PREPARE" => word(1) == "TRANSACTION",
        _ => false,
    };
    if transaction {
        return if dynamic {
            refuse("0A000", "EXECUTE of transaction commands is not implemented".to_string())
        } else {
            refuse("0A000", "unsupported transaction command in PL/pgSQL".to_string())
        };
    }
    // The client waits for the body's answer, and takes no rows meanwhile.
    if word(0) == "COPY" && matches!(copy::parse_copy(text), Some(Ok(_))) {
        return refuse("0A000", "cannot COPY to/from client in PL/pgSQL".to_string());
    }
    let explain = word(0) == "EXPLAIN";
    if !ctx.volatile && (explain || triggers::is_utility(word(0))) {
        return refuse("0A000", format!("{} is not allowed in a non-volatile function", command_tag(&words)));
    }
    if let Some(tag) = own_transactions(&words, text) {
        // In a client's block, or a block with a handler, which is a
        // subtransaction, that is said first.
        let in_block = !state.settings_scope || state.transaction.as_ref().is_some_and(|t| !t.savepoints.is_empty());
        let why = if in_block { "cannot run inside a transaction block" } else { "cannot be executed from a function" };
        return refuse("25001", format!("{tag} {why}"));
    }
    if !kept && (explain || word(0) == "SHOW") {
        return refuse("42601", "query has no destination for result data".to_string());
    }
    None
}

/// `COMMIT` or `ROLLBACK` in a body: a `DO` block's own transaction ends and
/// the next begins; anywhere else the transaction is not the body's to end.
async fn end_in_body(database: &Arc<Database>, state: &mut SessionState, commit: bool) -> io::Result<Result<(), Failure>> {
    if !OWNS_BLOCK.try_with(|own| *own).unwrap_or(false) {
        return Ok(Err(("2D000".into(), "invalid transaction termination".into())));
    }
    if state.transaction.as_ref().is_some_and(|t| !t.savepoints.is_empty()) {
        let verb = if commit { "commit" } else { "roll back" };
        return Ok(Err(("2D000".into(), format!("cannot {verb} while a subtransaction is active"))));
    }
    if let Err((code, message)) = Box::pin(super::end_own_block(database, state, commit)).await {
        return Ok(Err((code.to_string(), message)));
    }
    if commit {
        state.commit_statement_settings();
        #[cfg(feature = "logical_replication")]
        crate::core::rql::slot_changes::committed_in_body();
    }
    crate::core::mvcc::owner::release_between(&database.row_locks);
    Ok(Box::pin(super::view_statements::open_own_block(database, state)).await?.map_err(failure))
}

/// Whether every statement of a body may run inside a transaction block. One
/// that a block refuses (25001: a partition restructure, a change of access
/// method) runs its statements each on its own, as before. Not for one a body
/// is refused wherever it runs ([`body_refusal`]: `VACUUM`, `COPY`,
/// `CREATE DATABASE`, a savepoint), whose error takes back what the body did before it.
fn fits_a_block(stmts: &[PlStmt]) -> bool {
    let refused = |text: &str| {
        ["VACUUM", "CHECKPOINT", "COPY", "PREPARE", "SAVEPOINT", "RELEASE", "START", "ABORT"]
            .iter()
            .any(|w| first_word(text).eq_ignore_ascii_case(w))
            || own_transactions(&first_words(text), text).is_some()
    };
    let fits = |text: &str| match dynamic_execute(text) {
        // Its text is not known yet: told by the words it is made of.
        Some(expr) => {
            let has = |w: &str| crate::core::sql_scan::contains_ignore_ascii_case(expr, w.as_bytes());
            let plain = ["PARTITION OF", "ATTACH PARTITION", "DETACH PARTITION"].iter().any(|w| has(w));
            !(has("PARTITION") && !plain || has("ISOLATE") || has("ACCESS METHOD") || has("IMPORT "))
        }
        None => transaction_end(text).is_some() || super::opens_an_implicit_block(text) || refused(text),
    };
    stmts.iter().all(|stmt| match stmt {
        PlStmt::Sql(text) => fits(text),
        PlStmt::If { branches, otherwise } | PlStmt::Case { branches, otherwise, .. } => {
            branches.iter().all(|(_, b)| fits_a_block(b)) && fits_a_block(otherwise)
        }
        PlStmt::Scoped { block, .. } => fits_a_block(std::slice::from_ref(&**block)),
        PlStmt::Block { body, handlers } => fits_a_block(body) && handlers.iter().all(|(_, b)| fits_a_block(b)),
        PlStmt::ForQuery { body, .. } | PlStmt::ForRange { body, .. } | PlStmt::While { body, .. } | PlStmt::Named { body, .. } => {
            fits_a_block(body)
        }
        _ => true,
    })
}

/// The refusal of a text `EXECUTE` is given that writes the internal call of
/// a JavaScript function, leaves a comment open or a comma between nothing:
/// the body's own text was read for all of them when the function was created,
/// and this one is made as it runs.
fn dynamic_refusal(sql: &str) -> Option<Failure> {
    if let Err(e) = crate::core::sql_scan::settled_comments(sql) {
        return Some(("42601".to_string(), e));
    }
    crate::core::sql_scan::out_of_place(sql)
        .or_else(|| crate::core::rql::stored_calls::body_refusal(sql))
        .map(|(code, message)| (code.to_string(), message))
}

/// [`dynamic_refusal`] and [`body_refusal`] of a computed text whose rows
/// have somewhere to go.
async fn computed_refusal(database: &Arc<Database>, state: &SessionState, ctx: &Context<'_>, sql: &str) -> Option<Failure> {
    match dynamic_refusal(sql) {
        None => body_refusal(database, state, ctx, sql, true, true).await,
        refusal => refusal,
    }
}

/// The expression of PL/pgSQL's `EXECUTE expr`, `None` for any other
/// statement.
fn dynamic_execute(text: &str) -> Option<&str> {
    let t = text.trim();
    (t.len() > 8 && t.as_bytes()[..7].eq_ignore_ascii_case(b"EXECUTE") && !crate::core::sql_scan::is_identifier_byte(t.as_bytes()[7]))
        .then(|| t[7..].trim())
}

/// The body of a `DO [LANGUAGE plpgsql] '…'` block (a dollar-quoted or
/// plain string); `None` for any other statement, 0A000 for another
/// language.
pub(super) fn parse_do(stmt: &str) -> Option<Result<String, Failure>> {
    let s = stmt.trim().trim_end_matches(';').trim_end();
    if !(s.len() > 3 && s.as_bytes()[..2].eq_ignore_ascii_case(b"DO") && s.as_bytes()[2].is_ascii_whitespace()) {
        return None;
    }
    let mut rest = s[2..].trim_start();
    let mut language: Option<String> = None;
    let mut take_language = |rest: &mut &str| {
        let r = rest.trim_start();
        if r.len() > 8 && r.as_bytes()[..8].eq_ignore_ascii_case(b"LANGUAGE") {
            let after = r[8..].trim_start();
            let len = after.bytes().take_while(|b| crate::core::sql_scan::is_identifier_byte(*b) || *b == b'\'').count();
            language = Some(after[..len].trim_matches('\'').to_ascii_lowercase());
            *rest = after[len..].trim_start();
        }
    };
    take_language(&mut rest);
    let bytes = rest.as_bytes();
    let (body, end) = if bytes.first() == Some(&b'$') {
        let tag = crate::core::sql_scan::dollar_tag_len(bytes, 0)?;
        let end = crate::core::sql_scan::dollar_quote_end(bytes, 0)?;
        // An unterminated quote (`DO $$`, or a body with no closing tag)
        // has no closing tag to cut off: `dollar_quote_end` says the end of
        // the text for it.
        let closed = end >= 2 * tag && bytes[end - tag..end] == bytes[..tag];
        if !closed {
            return Some(Err(("42601".into(), "unterminated dollar-quoted string in DO".into())));
        }
        (rest[tag..end - tag].to_string(), end)
    } else if bytes.first() == Some(&b'\'') {
        let end = crate::core::sql_scan::string_literal_end(bytes, 0, false);
        (rest[1..end - 1].replace("''", "'"), end)
    } else {
        return Some(Err(("42601".into(), "DO needs its code as a string".into())));
    };
    let mut tail = &rest[end..];
    take_language(&mut tail);
    if !tail.trim().is_empty() {
        return Some(Err(("42601".into(), format!("syntax error at or near \"{}\"", tail.trim()))));
    }
    match language.as_deref() {
        None | Some("plpgsql") => Some(Ok(body)),
        Some(other) => Some(Err(("0A000".into(), format!("language \"{other}\" is not supported in DO; only plpgsql is")))),
    }
}

/// Runs a `DO` block's PL/pgSQL, as an anonymous function with no
/// arguments: its `DECLARE`d variables, then its statements. The client
/// wrote them, whatever runs the block. Outside a transaction it is one of
/// its own: a block that failed kept what it had written before the error.
pub(super) async fn run_do(database: &Arc<Database>, state: &mut SessionState, body: &str) -> io::Result<Result<(), Failure>> {
    let block = match triggers::parse_to_run(body) {
        Ok(block) => block,
        Err((code, message)) => return Ok(Err((code.to_string(), message))),
    };
    let refused = crate::core::rql::plpgsql_conditions::refused_body(&block.body).or_else(|| triggers::out_of_shape(body));
    if let Some((code, message)) = refused {
        return Ok(Err((code.to_string(), message)));
    }
    let own_block = state.transaction.is_none() && fits_a_block(&block.body);
    if own_block && let Err(e) = Box::pin(super::view_statements::open_own_block(database, state)).await? {
        return Ok(Err(failure(e)));
    }
    // The block is a query of its transaction: the level is fixed by it.
    if let Some(t) = state.transaction.as_mut() {
        t.queried = true;
    }
    let writers = state.body_writers.clone();
    let around = policy_paths::enter_body(state, writers);
    state.stored_text = around.stored_text;
    let scope = super::sequence_statements::body_scope(database, state);
    let run = OWNS_BLOCK.scope(own_block, Box::pin(run_do_body(database, state, &block)));
    let ran = plpgsql_statements::keeping(crate::core::rql::sequence::session::scoped(scope, run)).await;
    policy_paths::leave_body(state, around);
    if own_block {
        let done = matches!(ran, Ok(Ok(())));
        let ended = Box::pin(super::end_own_block(database, state, done)).await;
        if done && let Err((code, message)) = ended {
            return Ok(Err((code.to_string(), message)));
        }
    }
    ran
}

async fn run_do_body(database: &Arc<Database>, state: &mut SessionState, block: &PlBlock) -> io::Result<Result<(), Failure>> {
    // No trigger: nothing reads these but the `TG_` variables, which a
    // `DO` block has no use for.
    let anonymous = TriggerDef {
        name: String::new(),
        table: String::new(),
        timing: Timing::After,
        events: Vec::new(),
        update_columns: Vec::new(),
        row_level: false,
        when: String::new(),
        function: "inline_code_block".to_string(),
        args: Vec::new(),
        old_table: None,
        new_table: None,
        disabled: false,
    };
    let ctx = Context { database, trigger: &anonymous, event: Event::Insert, row_level: false, timing: Timing::After, fields: &[], function: false, volatile: true, returned: None, conflict: block.conflict, seen: Default::default(), routine: None, placed: Default::default() };
    let mut vars = plpgsql_statements::first_variables();
    if let Err(e) = Box::pin(plpgsql_statements::declare(database, state, &ctx, &block.declarations, (None, None), &mut vars)).await? {
        plpgsql_context::of_body(state, &ctx, plpgsql_context::DECLARING);
        return Ok(Err(e));
    }
    let mut new_row = None;
    match Box::pin(run_statements(database, state, &ctx, &block.body, &mut new_row, &None, &mut vars)).await? {
        Ok(Some(Returned::Row(Some(_)))) => Ok(Err(("42804".into(), "RETURN cannot have a parameter in a DO block".into()))),
        Ok(Some(Returned::Leave { exit, .. })) => Ok(Err(plpgsql_statements::outside_a_loop(exit))),
        Ok(_) => Ok(Ok(())),
        Err(e) => {
            plpgsql_context::of_body(state, &ctx, "");
            Ok(Err(e))
        }
    }
}

tokio::task_local! {
    /// How many PL/pgSQL function calls the statement running is inside,
    /// and how many firings of a trigger.
    static FUNCTION_DEPTH: (u32, u32);
    /// Whether the body running is a `DO` block's in a transaction of its
    /// own, which its `COMMIT` and `ROLLBACK` end; a function's or a
    /// trigger's never is.
    static OWNS_BLOCK: bool;
}

/// The failure of a statement asked to stop: 57014, or what ended it.
fn stopped(reason: crate::core::row::error::EvalError) -> Failure {
    (super::sqlstate_for(reason.as_str()).to_string(), reason.as_str().to_string())
}

/// The deepest functions call each other whatever the stack is, which may end
/// them before (PostgreSQL stops at its stack depth alone).
const MAX_FUNCTION_DEPTH: u32 = 400;
/// The deepest triggers fire each other whatever the stack is. It is the
/// stack that ends a chain, after some 350 firings on a worker's 32 MB.
const MAX_FIRING_DEPTH: u32 = 1000;

/// Whether one more call or firing inside `depth` of them is refused: by
/// the stack that is left, and by their number.
fn too_deep((calls, firings): (u32, u32)) -> bool {
    calls >= MAX_FUNCTION_DEPTH || firings >= MAX_FIRING_DEPTH || crate::core::stack_limit::low_for_a_statement()
}

/// Runs a PL/pgSQL function called from a statement with `args`, SQL
/// expressions of the caller's (constants: see
/// `functions::plpgsql_calls_to_run`): its value as text, `None` for NULL. The
/// value of one called for `rows` is those rows
/// ([`returned_rows::ReturnedRows::finish`]).
pub(super) async fn run_function(
    database: &Arc<Database>,
    state: &mut SessionState,
    routine: &crate::core::rql::functions::Routine,
    args: &[String],
    rows: Option<&crate::core::rql::functions::RowsOf>,
) -> io::Result<Result<Option<String>, Failure>> {
    let depth = FUNCTION_DEPTH.try_with(|d| *d).unwrap_or((0, 0));
    if too_deep(depth) {
        return Ok(Err(("54001".into(), "stack depth limit exceeded: PL/pgSQL functions call each other too deep".into())));
    }
    let block = match routine.body_to_run() {
        Ok(block) => block,
        Err((code, message)) => return Ok(Err((code.to_string(), message))),
    };
    let anonymous = TriggerDef {
        name: String::new(),
        table: String::new(),
        timing: Timing::After,
        events: Vec::new(),
        update_columns: Vec::new(),
        row_level: false,
        when: String::new(),
        function: routine.name.clone(),
        args: Vec::new(),
        old_table: None,
        new_table: None,
        disabled: false,
    };
    let returned = rows
        .filter(|rows| rows.shape != crate::core::rql::functions::RowsShape::Value)
        .map(|rows| returned_rows::ReturnedRows::new(database, rows));
    let ctx = Context {
        database,
        trigger: &anonymous,
        event: Event::Insert,
        row_level: false,
        timing: Timing::After,
        fields: &[],
        function: true,
        volatile: routine.volatility == 'v',
        returned: returned.as_ref(),
        conflict: block.conflict,
        seen: Default::default(),
        routine: Some(routine),
        placed: Default::default(),
    };
    // Each parameter, by its name and by its position, at its type.
    let mut vars = plpgsql_statements::first_variables();
    vars.push((plpgsql_statements::RETURNS.to_string(), routine.return_type.clone(), None));
    vars.push((plpgsql_statements::LABEL.to_string(), routine.name.clone(), None));
    for (n, arg) in args.iter().enumerate() {
        // (A bare `bit` of a declaration has no length, that of a cast one bit.)
        let ty = routine.arg_types.get(n).map(|ty| crate::core::rql::type_modifier::without_bit_length(ty).to_string()).unwrap_or_default();
        let cast = format!("CAST(({arg}) AS {})", if ty.is_empty() { "text" } else { &ty });
        let value = match plain_values::value(database, &cast, &[]) {
            Some((value, _)) => value,
            None => match Box::pin(value_of(database, state, &cast)).await? {
                Ok(v) => v,
                Err(e) => return Ok(Err(e)),
            },
        };
        if value.is_none() && routine.strict {
            // No rows of a set, and a row of NULLs of any other.
            let one_row = rows.is_some_and(|rows| rows.shape == crate::core::rql::functions::RowsShape::Row);
            return Ok(Ok(one_row.then(|| "[{}]".to_string())));
        }
        if let Some(name) = routine.arg_names.get(n).filter(|name| !name.is_empty()) {
            plpgsql_statements::push_parameter(&mut vars, name, ty.clone(), value.clone());
        }
        vars.push((format!("${}", routine.declared_place(n) + 1), ty, value));
    }
    let oid = crate::core::rql::catalog_model::routine_oid(&routine.name, &routine.arg_types);
    vars.push((plpgsql_statements::ROUTINE_OID.to_string(), "bigint".to_string(), Some(oid.to_string())));
    // The body from here on, its arguments the caller's: with the caller's
    // rights and policies, or a SECURITY DEFINER function's owner's.
    let key = crate::core::rql::routine_rights::key(routine);
    let before = match policy_paths::enter_definer(database, state, &key).await {
        Ok(before) => before,
        Err((code, message)) => return Ok(Err((code.to_string(), message))),
    };
    let settings = match super::function_settings::enter(database, state, &routine.settings).await {
        Ok(Ok(settings)) => settings,
        refused => {
            policy_paths::leave_definer(state, before);
            return refused.map(|refused| refused.map(|_| None));
        }
    };
    // (`OUT` parameters are declared with the body's own variables.)
    if routine.declared.is_empty() {
        vars.extend(returned.iter().flat_map(|returned| returned.variables()));
    }
    let writers = match Box::pin(policy_paths::body_writers(database, state, &policy_paths::BodyOf::Routine(&key), before.is_none())).await {
        Ok(writers) => writers,
        Err((code, message)) => {
            super::function_settings::leave(state, settings);
            policy_paths::leave_definer(state, before);
            return Ok(Err((code.to_string(), message)));
        }
    };
    let around = policy_paths::enter_body(state, Some(writers));
    let scope = super::sequence_statements::body_scope(database, state);
    // (The rows a trigger's body names are not this one's to read.)
    let named = transition_tables::Naming::of(state, Vec::new());
    let run = trigger_whole::apart(run_function_body(database, &mut *named.state, routine, &ctx, &block, vars, depth));
    let run = Box::pin(crate::core::rql::statement_snapshot::outside(ctx.volatile, run));
    let ran = plpgsql_statements::keeping(crate::core::rql::sequence::session::scoped(scope, run)).await;
    if let Ok(Err(_)) = &ran {
        plpgsql_context::of_body(named.state, &ctx, "");
    }
    drop(named);
    policy_paths::leave_body(state, around);
    super::function_settings::leave(state, settings);
    policy_paths::leave_definer(state, before);
    // (Asked now: `ctx` borrows the rows, which `finish` takes.)
    let place = returned.is_some().then(|| plpgsql_context::place(&ctx, ""));
    let Some(returned) = returned else { return ran };
    if let Err(e) = ran? {
        return Ok(Err(e));
    }
    Ok(match returned.finish() {
        Some(json) => Ok(Some(json)),
        None => {
            state.raised_in = place.into_iter().collect();
            Err(("2F005".into(), "control reached end of function without RETURN".into()))
        }
    })
}

async fn run_function_body(
    database: &Arc<Database>,
    state: &mut SessionState,
    routine: &crate::core::rql::functions::Routine,
    ctx: &Context<'_>,
    block: &PlBlock,
    mut vars: Vec<(String, String, Option<String>)>,
    depth: (u32, u32),
) -> io::Result<Result<Option<String>, Failure>> {
    let outputs = routine.out_variables();
    // Each with the place it is declared at, `$n`.
    let places = routine.declared.iter().enumerate().filter(|(_, p)| matches!(p.mode, 'o' | 'b' | 'r')).map(|(at, _)| at + 1);
    for ((mode, name, ty), place) in routine.out_columns().into_iter().zip(places) {
        if mode == 'r' || routine.arg_names.contains(&name) {
            continue;
        }
        let declared = [(name, ty, None)];
        if let Err(e) = Box::pin(plpgsql_statements::declare(database, state, ctx, &declared, (None, None), &mut vars)).await? {
            return Ok(Err(e));
        }
        if let Some((name, ty, None)) = vars.last()
            && *name == declared[0].0
            && ty != RECORD
        {
            let ty = ty.clone();
            vars.push((format!("${place}"), ty, None));
        }
    }
    if let Err(e) = Box::pin(plpgsql_statements::declare(database, state, ctx, &block.declarations, (None, None), &mut vars)).await? {
        plpgsql_context::of_body(state, ctx, plpgsql_context::DECLARING);
        return Ok(Err(e));
    }
    if let Err(e) = may_turn(is_undone(state, ctx)).await {
        return Ok(Err(e));
    }
    let mut new_row = None;
    let ran = FUNCTION_DEPTH
        .scope((depth.0 + 1, depth.1), OWNS_BLOCK.scope(false, Box::pin(run_statements(database, state, ctx, &block.body, &mut new_row, &None, &mut vars))))
        .await?;
    let void = routine.return_type.eq_ignore_ascii_case("void");
    match ran {
        // (A `void` has one value in PostgreSQL, which is no NULL, but for an
        // SQL body's.)
        Ok(Some(Returned::Value(_) | Returned::Nothing) | None) if void && ctx.returned.is_none() && plpgsql_context::is_sql(ctx) => Ok(Ok(None)),
        Ok(Some(Returned::Value(_) | Returned::Nothing) | None) if void && ctx.returned.is_none() => Ok(Ok(Some(String::new()))),
        Ok(Some(Returned::Value(v))) => Ok(Ok(if void { None } else { v })),
        Ok(Some(Returned::Leave { exit, .. })) => Ok(Err(plpgsql_statements::outside_a_loop(exit))),
        Ok(_) if !outputs.is_empty() && ctx.returned.is_some() => {
            Ok(Box::pin(returned_rows::ended(database, state, ctx, &vars)).await?.map(|()| None))
        }
        // The value of its one `OUT` parameter.
        Ok(_) if let [(name, _)] = outputs.as_slice() => {
            Ok(Ok(plpgsql_statements::output_of(&vars, name).and_then(|at| vars[at].2.clone())))
        }
        // (Whether it returned a row it owes is asked by its caller.)
        Ok(_) if void || ctx.returned.is_some() => Ok(Ok(None)),
        Ok(_) => Ok(Err(("2F005".into(), "control reached end of function without RETURN".into()))),
        Err(e) => Ok(Err(e)),
    }
}

/// `stmt` with each call of a PL/pgSQL function whose body is more than
/// one `RETURN` and whose arguments are constants replaced by the value it
/// returns, the function run here first; `None` when it calls none.
///
/// Outside a transaction the calls run in one of their own, so that a function
/// that fails leaves nothing it wrote. When they wrote, the statement around
/// them belongs to it too: [`RanCalls::Wrote`], the transaction open and the
/// values kept in `state.plpgsql_values` for [`rest_in_own_block`].
///
/// With `resolved` the names of `stmt` are the tables' own; `versions` is what
/// `rql::row_version` added to it.
pub(super) async fn run_plpgsql_calls(
    database: &Arc<Database>,
    state: &mut SessionState,
    stmt: &str,
    resolved: bool,
    versions: &[String],
) -> io::Result<Result<RanCalls, Failure>> {
    use crate::core::rql::functions;
    // Its writer's own functions of the engine's names (`functions::marked_for`).
    let marked = match Box::pin(functions::marked_for(database, stmt, &state.writers(), state.current_tx())).await {
        Ok(marked) => marked,
        Err(e) => return Ok(Err(("XX000".into(), e))),
    };
    let stmt = marked.as_deref().unwrap_or(stmt);
    let role = (!state.principal.may_administer() && state.role_rights()).then(|| state.principal.name.clone());
    let calls = match functions::plpgsql_calls_to_run(database, stmt, state.current_tx(), role.as_deref()).await {
        Ok(calls) if calls.is_empty() => return Ok(Ok(RanCalls::None)),
        Ok(calls) => calls,
        Err((code, message)) => return Ok(Err((code.to_string(), message))),
    };
    // What one of them raises is not lost with the next (`notice::hold`).
    let _notices = crate::core::notice::hold();
    // The statement is asked for before they run, with NULLs for what they
    // return: what one writes stayed when the statement was refused.
    if state.plpgsql_values.is_none()
        && role.is_some()
        && !state.partition_internal
        && !state.rights.as_ref().is_some_and(|rights| rights.is_asked())
        && crate::core::rql::views::table_ddl(stmt).is_none()
    {
        let mut edits: Vec<(std::ops::Range<usize>, String)> = Vec::with_capacity(calls.len());
        for call in &calls {
            let none = match &call.rows {
                Some(rows) => {
                    edits.extend(call.list.clone().map(|list| (list, String::new())));
                    call.relation(rows, None)
                }
                None => standing_for(call, &None),
            };
            match none {
                Ok(none) => edits.push((call.span.clone(), none)),
                Err((code, message)) => return Ok(Err((code.to_string(), message))),
            }
        }
        let text = crate::core::sql_scan::put_in(stmt, edits);
        let text = crate::core::rql::row_version::without_added(&text, versions);
        if let Some((code, message)) = Box::pin(refusal_before_calls(database, state, &text, resolved)).await {
            return Ok(Err((code.to_string(), message)));
        }
    }
    // Run in the order they are written, as PostgreSQL evaluates a select
    // list left to right; replaced from the last, so the earlier spans stay
    // where they are.
    let RanValues { values, edits: mut none } = match state.plpgsql_values.take() {
        // Run already, in the transaction this statement now ends.
        Some((of, ran)) if of == stmt && ran.values.len() == calls.len() => ran,
        Some(_) => return Ok(Err(("XX000".into(), "the functions of a statement were run for another text of it".into()))),
        None => {
            let (skipped, edits) = Box::pin(called_for_no_row(database, state, stmt, &calls)).await?;
            // In an `ALTER … USING` one value is stored for every row, and in
            // a list, a condition or a SET one stands for every row read: a
            // body that PostgreSQL would find another answer by for the next
            // row, or that writes for each, is refused.
            let stored = crate::core::sql_scan::starts_with_keyword(crate::core::sql_scan::after_leading_comments(stmt).trim_start(), "ALTER");
            let by_row = |call: &functions::RunCall| -> Failure {
                let place = match stored {
                    true => "in ALTER TABLE ... USING",
                    false => "where it is run for each row; SELECT it by itself, in parentheses, to run it once",
                };
                let message = format!(
                    "PL/pgSQL function {}: a body that writes or gives another answer each time it is run is not supported {place}",
                    call.routine.name
                );
                ("0A000".into(), message)
            };
            let for_each: Vec<bool> = calls
                .iter()
                .zip(&skipped)
                .map(|(call, skipped)| {
                    stored
                        || !skipped
                            && call.rows.is_none()
                            && call.routine.volatility == 'v'
                            && crate::core::rql::run_once::for_each_row(database, stmt, call.span.start)
                })
                .collect();
            for (call, _) in calls.iter().zip(&for_each).filter(|(_, each)| **each) {
                let (body, tx) = (call.routine.body.as_str(), state.current_tx());
                if functions::unsteady(database, body, tx).await || crate::core::rql::run_once::may_hide_a_write(database, body, tx).await {
                    return Ok(Err(by_row(call)));
                }
            }
            let own_block = state.transaction.is_none()
                && skipped.contains(&false)
                && calls.iter().all(|c| triggers::parse_plpgsql(&c.routine.body).is_ok_and(|b| fits_a_block(&b.body)));
            if own_block && let Err(e) = Box::pin(super::view_statements::open_own_block(database, state)).await? {
                return Ok(Err(failure(e)));
            }
            // As the statement that calls them fixes its block's level.
            if let Some(t) = state.transaction.as_mut() {
                t.queried = true;
            }
            let mut values: Vec<Option<String>> = Vec::with_capacity(calls.len());
            // A row query's calls are run once for all its columns
            // (`sql_scan::row_assignments`).
            let starts: Vec<usize> = calls.iter().map(|call| call.span.start).collect();
            let same = crate::core::sql_scan::same_in_row_values(stmt, &starts);
            for (n, call) in calls.iter().enumerate() {
                if skipped[n] {
                    values.push(None);
                    continue;
                }
                if let Some(first) = same[n] {
                    let value = values[first].clone();
                    values.push(value);
                    continue;
                }
                // Outside a block nothing would hold it from writing.
                if for_each[n] && state.transaction.is_none() {
                    return Ok(Err(by_row(call)));
                }
                let was = match state.transaction.as_mut().filter(|_| for_each[n]) {
                    Some(t) => Some(std::mem::replace(&mut t.read_only, true)),
                    None => None,
                };
                let ran = Box::pin(run_function(database, state, &call.routine, &call.args, call.rows.as_ref())).await;
                if let (Some(t), Some(was)) = (state.transaction.as_mut(), was) {
                    t.read_only = was;
                }
                match ran? {
                    Ok(v) => values.push(v),
                    Err(e) => {
                        let e = if e.0 == "25006" && was == Some(false) { by_row(call) } else { e };
                        if own_block {
                            let _ = Box::pin(super::end_own_block(database, state, false)).await;
                        }
                        return Ok(Err(e));
                    }
                }
            }
            if own_block {
                let wrote = state.transaction.as_ref().is_some_and(|t| {
                    database.transactions.wrote_family(t.id)
                        || database.block_ddl_len(t.id) > 0
                        || !t.notifies.is_empty()
                        || t.settings.is_some()
                });
                if wrote {
                    state.plpgsql_values = Some((stmt.to_string(), RanValues { values, edits }));
                    return Ok(Ok(RanCalls::Wrote));
                }
                if let Err((code, message)) = Box::pin(super::end_own_block(database, state, true)).await {
                    return Ok(Err((code.to_string(), message)));
                }
            }
            RanValues { values, edits }
        }
    };
    // (Before a call that begins where one is put in.)
    let mut edits: Vec<(std::ops::Range<usize>, String)> = none.drain(..).map(|(at, text)| (at..at, text)).collect();
    for (call, value) in calls.into_iter().zip(values) {
        let replacement = match &call.rows {
            Some(rows) => {
                edits.extend(call.list.clone().map(|list| (list, String::new())));
                call.relation(rows, Some(&value))
            }
            None => standing_for(&call, &value),
        };
        // `pg_typeof(f())`: the value put in is the name's text.
        let asked = call.rows.is_none()
            && stmt[..call.span.start].trim_end().strip_suffix('(').is_some_and(|before| {
                let before = before.trim_end();
                before.len().checked_sub("pg_typeof".len()).and_then(|at| before.get(at..)).is_some_and(|w| w.eq_ignore_ascii_case("pg_typeof"))
            })
            && stmt[call.span.end..].trim_start().starts_with(')');
        let void = call.routine.return_type.eq_ignore_ascii_case("void").then(|| "void".to_string());
        let named = void.or_else(|| {
            crate::core::rql::functions::object_identifier(&call.routine, &call.routine.return_type).map(|ty| ty.to_string())
        });
        let replacement = match named {
            Some(ty) if asked => replacement.map(|value| format!("{value}, '{}{ty}'", crate::core::rql::output_types::NAMED)),
            _ => replacement,
        };
        match replacement {
            Ok(replacement) => edits.push((call.span, replacement)),
            Err((code, message)) => return Ok(Err((code.to_string(), message))),
        }
    }
    Ok(Ok(RanCalls::Text(crate::core::sql_scan::put_in(stmt, edits))))
}

/// What the functions a statement calls returned, each in the order it is
/// written, and what is put in it where one was run for no row
/// (`run_once::ForNoRow`).
pub(super) struct RanValues {
    values: Vec<Option<String>>,
    edits: Vec<(usize, String)>,
}

/// The text in a call's place once it returned `value`.
fn standing_for(call: &crate::core::rql::functions::RunCall, value: &Option<String>) -> Result<String, (&'static str, String)> {
    let replacement = if call.routine.return_type.eq_ignore_ascii_case("void") {
        format!("CAST({} AS text)", literal(value, None))
    } else {
        crate::core::rql::functions::returned_as(&call.routine, &literal(value, None), &call.routine.return_type)?
    };
    Ok(match call.bare {
        true => format!("{replacement} AS {}", crate::core::rql::views::quote_ident(&call.routine.name)),
        false => replacement,
    })
}

/// Which of `calls` stand where `stmt` has no row to run them for, and what is
/// put in it so that it finds none: a row put there meanwhile would be given
/// the NULLs that stand for them.
async fn called_for_no_row(
    database: &Arc<Database>,
    state: &mut SessionState,
    stmt: &str,
    calls: &[crate::core::rql::functions::RunCall],
) -> io::Result<(Vec<bool>, Vec<(usize, String)>)> {
    let spans: Vec<std::ops::Range<usize>> = calls.iter().map(|call| call.span.clone()).collect();
    let mut edits: Vec<(usize, String)> = Vec::new();
    let mut skipped = Vec::with_capacity(calls.len());
    // Each question once, for all the calls of a list.
    let mut answered: Vec<(String, bool)> = Vec::new();
    for call in calls {
        let found = match call.rows {
            Some(_) => None,
            None => {
                let volatile = call.routine.volatility == 'v';
                crate::core::rql::run_once::for_no_row(database, stmt, call.span.start, &spans, volatile)
            }
        };
        let Some(found) = found.filter(|_| standing_for(call, &None).is_ok()) else {
            skipped.push(false);
            continue;
        };
        let none = match found.asked {
            None => true,
            Some(asked) => match answered.iter().find(|(of, _)| *of == asked) {
                Some((_, none)) => *none,
                None => {
                    // (What the question fails with, the statement will.)
                    // Under a snapshot of its own: the statement's is taken once
                    // the functions have written.
                    let answer = Box::pin(query_as_caller(database, state, &asked, &[]));
                    let none = crate::core::rql::statement_snapshot::apart(answer).await?.is_ok_and(|rows| rows.rows.is_empty());
                    answered.push((asked, none));
                    none
                }
            },
        };
        skipped.push(none);
        for edit in found.edits.into_iter().filter(|_| none) {
            if !edits.contains(&edit) {
                edits.push(edit);
            }
        }
    }
    Ok((skipped, edits))
}

/// What [`run_plpgsql_calls`] did.
pub(super) enum RanCalls {
    /// The statement calls no such function.
    None,
    /// The statement with the values in the calls' places.
    Text(String),
    /// The calls wrote, in a transaction opened for them and still open.
    Wrote,
}

/// Runs `stmt`, whose function calls have run ([`RanCalls::Wrote`]), in the
/// transaction open for them, and ends it. The answer waits for the commit:
/// a client told of a result whose transaction then failed would keep it.
pub(super) async fn rest_in_own_block<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    stmt: &str,
    result_formats: &[i16],
    omit_description: bool,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let mut sink = std::io::Cursor::new(Vec::<u8>::new());
    let ran = Box::pin(super::execute_single_statement_unscoped(database, state, &mut sink, stmt, result_formats, omit_description)).await;
    // Not taken when the statement was refused before its calls.
    state.plpgsql_values = None;
    state.later_next = None;
    state.parts_later.clear();
    let done = ran.is_ok() && !state.statement_failed && super::view_statements::error_in(sink.get_ref()).is_none();
    let ended = Box::pin(super::end_own_block(database, state, done)).await;
    ran?;
    if done && let Err((code, message)) = ended {
        return fail_statement(state, stream, code, &message).await;
    }
    stream.write_all(sink.get_ref()).await
}

/// The refusal the statement path will give `text` once the bodies of the
/// functions it calls are put in it, as that path puts them
/// (`privilege_statements::check`). What cannot be read here is left to it.
async fn refusal_before_calls(
    database: &Arc<Database>,
    state: &SessionState,
    text: &str,
    resolved: bool,
) -> Option<(&'static str, String)> {
    use super::privilege_statements::check;
    let role = Some(state.principal.name.as_str());
    match crate::core::rql::functions::inline_calls(database, text, state.current_tx(), role, true, &[]).await {
        Ok(None) => check(database, state, text).await,
        Ok(Some(inlined)) => {
            let named = if resolved { None } else { temp_tables::rewrite(&state.temp_tables, &inlined) };
            let inlined = super::rewrite_statement_text(database, named.as_deref().unwrap_or(&inlined)).ok()?;
            check(database, state, &inlined).await
        }
        Err(refusal) if refusal.0 == "42501" => Some(refusal),
        Err(_) => None,
    }
}

/// Runs `trigger`'s function over a row: the `NEW` it returns (`None` to
/// skip the row), or for an `AFTER` or statement trigger nothing that
/// matters. Its body reads `tables` by their names, the rows its `REFERENCING`
/// asks for.
#[allow(clippy::too_many_arguments)]
async fn fire_one(
    database: &Arc<Database>,
    state: &mut SessionState,
    trigger: &TriggerDef,
    block: &PlBlock,
    event: Event,
    fields: &[crate::core::row::schema::SchemaField],
    new: Option<Values>,
    old: Option<Values>,
    tables: Vec<super::temp_tables::TempTable>,
) -> io::Result<Result<Option<Values>, Failure>> {
    if let [PlStmt::JavaScript { function, body }] = block.body.as_slice() {
        if let Err(e) = crate::core::feature_gate::may_run_javascript(&database.name) {
            return Ok(Err((e.0.to_string(), e.1)));
        }
        return Ok(fire_javascript(trigger, function, body, event, fields, new, old));
    }
    // A trigger whose body writes the table it is on fires itself.
    let depth = FUNCTION_DEPTH.try_with(|d| *d).unwrap_or((0, 0));
    if too_deep(depth) {
        return Ok(Err((crate::core::stack_limit::SQLSTATE.into(), crate::core::stack_limit::MESSAGE.into())));
    }
    // The body is a client's text, also when the write that fired it is the
    // engine's: with the rights and policies of who wrote the row, or a
    // SECURITY DEFINER function's owner's.
    let key = format!("@function:{}()", trigger.function);
    let before = match policy_paths::enter_definer(database, state, &key).await {
        Ok(before) => before,
        Err((code, message)) => return Ok(Err((code.to_string(), message))),
    };
    let settings = match super::function_settings::enter(database, state, &block.settings).await {
        Ok(Ok(settings)) => settings,
        refused => {
            policy_paths::leave_definer(state, before);
            return refused.map(|refused| refused.map(|_| None));
        }
    };
    // (Never text of who wrote the row: it is held to what the trigger does.)
    let writers = match Box::pin(policy_paths::body_writers(database, state, &policy_paths::BodyOf::Routine(&key), false)).await {
        Ok(writers) => writers,
        Err((code, message)) => {
            super::function_settings::leave(state, settings);
            policy_paths::leave_definer(state, before);
            return Ok(Err((code.to_string(), message)));
        }
    };
    let around = policy_paths::enter_body(state, Some(writers));
    let scope = super::sequence_statements::body_scope(database, state);
    let named = transition_tables::Naming::of(state, tables);
    let fired = trigger_whole::apart(fire_body(database, &mut *named.state, trigger, block, event, fields, new, old));
    let ran = FUNCTION_DEPTH.scope((depth.0, depth.1 + 1), crate::core::rql::sequence::session::scoped(scope, Box::pin(fired)));
    let ran = plpgsql_statements::keeping(ran).await;
    drop(named);
    policy_paths::leave_body(state, around);
    super::function_settings::leave(state, settings);
    policy_paths::leave_definer(state, before);
    ran
}

#[allow(clippy::too_many_arguments)]
async fn fire_body(
    database: &Arc<Database>,
    state: &mut SessionState,
    trigger: &TriggerDef,
    block: &PlBlock,
    event: Event,
    fields: &[crate::core::row::schema::SchemaField],
    new: Option<Values>,
    old: Option<Values>,
) -> io::Result<Result<Option<Values>, Failure>> {
    let ctx = Context { database, trigger, event, row_level: trigger.row_level, timing: trigger.timing, fields, function: false, volatile: true, returned: None, conflict: block.conflict, seen: Default::default(), routine: None, placed: Default::default() };
    let mut vars = plpgsql_statements::first_variables();
    if let Err(e) = Box::pin(plpgsql_statements::declare(database, state, &ctx, &block.declarations, (new.as_ref(), old.as_ref()), &mut vars)).await? {
        plpgsql_context::of_body(state, &ctx, plpgsql_context::DECLARING);
        return Ok(Err(e));
    }
    let mut new_row = new;
    let returned = match OWNS_BLOCK.scope(false, Box::pin(run_statements(database, state, &ctx, &block.body, &mut new_row, &old, &mut vars))).await? {
        Ok(r) => r,
        Err(e) => {
            plpgsql_context::of_body(state, &ctx, "");
            return Ok(Err(e));
        }
    };
    Ok(Ok(match (trigger.timing, trigger.row_level, returned) {
        (Timing::Before | Timing::Instead, true, Some(Returned::Row(row))) => row,
        (Timing::Before | Timing::Instead, true, _) => {
            plpgsql_context::of_body(state, &ctx, "");
            return Ok(Err(("2F005".into(), "control reached end of trigger procedure without RETURN".into())));
        }
        _ => new_row.or(old),
    }))
}

/// A row as the JSON object a JavaScript trigger function sees: a column
/// a member, its value a boolean, a number (one a double holds exactly; a
/// longer one stays a string), a document, or the value's text. A
/// `timestamptz` shows its offset, as an argument of a function does.
fn javascript_row(row: &Values, fields: &[crate::core::row::schema::SchemaField]) -> serde_json::Value {
    use crate::core::db_type::DbType;
    use serde_json::Value as J;
    let mut object = serde_json::Map::with_capacity(row.len());
    for (name, value) in row {
        let member = crate::core::sql_scan::shown_spaces(name).into_owned();
        let Some(text) = value else {
            object.insert(member, J::Null);
            continue;
        };
        let string = || J::String(text.clone());
        let json = match field(fields, name).map(|f| (&f.db_type, f.json_text)) {
            Some((DbType::BOOL, _)) => J::Bool(matches!(text.as_str(), "t" | "true")),
            Some((DbType::I8 | DbType::I16 | DbType::I32 | DbType::I64 | DbType::U8 | DbType::U16 | DbType::U32, _)) => {
                match text.parse::<i64>() {
                    Ok(v) if v.unsigned_abs() < 1 << 53 => J::from(v),
                    _ => string(),
                }
            }
            Some((DbType::F32 | DbType::F64, _)) => {
                text.parse::<f64>().ok().and_then(serde_json::Number::from_f64).map_or_else(string, J::Number)
            }
            Some((DbType::DECIMAL, _)) if text.bytes().filter(u8::is_ascii_digit).count() <= 15 => {
                text.parse::<f64>().ok().and_then(serde_json::Number::from_f64).map_or_else(string, J::Number)
            }
            Some((DbType::JSONB, _)) | Some((DbType::STRING, true)) => serde_json::from_str(text).unwrap_or_else(|_| string()),
            Some((DbType::DATETIME, _))
                if text.contains(' ')
                    && !names_a_zone(text.strip_suffix(" BC").unwrap_or(text))
                    && field(fields, name).is_some_and(|f| !f.without_time_zone) =>
            {
                // As written: the wall clock of the session's zone.
                match crate::core::value_codec::parse_timestamp_us(text) {
                    Some(us) => J::String(crate::core::value_codec::show_timestamptz_us(us)),
                    None => string(),
                }
            }
            _ => string(),
        };
        object.insert(member, json);
    }
    J::Object(object)
}

/// The value a member a JavaScript body set gives column `f`: a document
/// column its JSON, a string's quotes included; any other its text. A number
/// is no boolean and an object no bytea, as a function that returns one
/// refuses it.
fn javascript_value(
    function: &str,
    f: Option<&crate::core::row::schema::SchemaField>,
    member: crate::core::js::ChangedMember,
) -> Result<Option<String>, Failure> {
    use crate::core::db_type::DbType;
    let Some(text) = member.text else {
        return Ok(None);
    };
    let Some(f) = f else {
        return Ok(Some(text));
    };
    let refused = |of: &str, gave: String| {
        Err((
            "42804".to_string(),
            format!("column \"{}\" is of type {of} but javascript trigger function {function}() gave it {gave}", member.name),
        ))
    };
    if f.db_type == DbType::JSONB || f.json_text {
        return Ok(Some(member.json));
    }
    match (&f.db_type, member.json.as_bytes().first()) {
        (DbType::BOOL, _) if member.json == "true" => Ok(Some("t".to_string())),
        (DbType::BOOL, _) if member.json == "false" => Ok(Some("f".to_string())),
        // Neither a string nor a document: a number (`NaN` is `null` as JSON).
        (DbType::BOOL, first) if !matches!(first, Some(b'"' | b'{' | b'[')) => refused("boolean", format!("the number {text}")),
        (DbType::BYTEA, Some(b'{')) => refused("bytea", "an object".to_string()),
        _ => Ok(Some(text)),
    }
}

/// The table of a trigger as its session writes it, where it is temporary.
fn table_shown(table: &str) -> &str {
    crate::core::rql::temp_views::shown_name(table).unwrap_or(table)
}

/// Runs a `LANGUAGE javascript` trigger function over the row, as
/// [`fire_one`] runs a PL/pgSQL one. What it returns is the row: a member
/// for a column gives the column's value, a column it does not name keeps
/// the one it had. `null` skips the row of a `BEFORE … FOR EACH ROW` trigger.
///
/// Only a member the body changed is read: a column it left alone keeps its
/// value to the letter, which a trip through JavaScript does not (`1.500`, a
/// timestamp's microseconds, or the JSON `null` in a document).
fn fire_javascript(
    trigger: &TriggerDef,
    function: &str,
    body: &str,
    event: Event,
    fields: &[crate::core::row::schema::SchemaField],
    new: Option<Values>,
    old: Option<Values>,
) -> Result<Option<Values>, Failure> {
    use crate::core::js::TriggerRow;
    let given = |row: &Option<Values>| row.as_ref().map(|row| javascript_row(row, fields).to_string());
    let call = crate::core::js::TriggerCall {
        function,
        body,
        new: given(&new),
        old: given(&old),
        op: event.word(),
        name: &trigger.name,
        table: table_shown(&trigger.table),
        when: when_word(trigger.timing),
        level: if trigger.row_level { "ROW" } else { "STATEMENT" },
        args: &trigger.args,
    };
    let returned = crate::core::js::call_trigger_row(&call).map_err(failure)?;
    if !(trigger.timing != Timing::After && trigger.row_level) {
        return Ok(new.or(old));
    }
    let mut changed = match returned {
        TriggerRow::Skip => return Ok(None),
        TriggerRow::NotARow => {
            return Err((
                "39P01".to_string(),
                format!("javascript trigger function {function}() must return a row (an object) or null"),
            ));
        }
        TriggerRow::Row(changed) => changed,
    };
    let Some(mut row) = new.or_else(|| old.clone()) else {
        return Ok(None);
    };
    for (name, value) in &mut row {
        let shown = crate::core::sql_scan::shown_spaces(name);
        let Some(at) = changed.iter().position(|m| m.name == *shown) else {
            continue;
        };
        let member = changed.swap_remove(at);
        // `NEW.at = OLD.at`: the old row's own value.
        let kept = old.as_ref().filter(|_| member.same_as_old).and_then(|old| old.iter().find(|(n, _)| n == name));
        *value = match kept {
            Some((_, kept)) => kept.clone(),
            None => javascript_value(function, field(fields, name), member)?,
        };
    }
    Ok(Some(row))
}

/// A `WHEN` with each bare constant read as a `timestamptz` given the current
/// zone's offset: PostgreSQL reads them at `CREATE TRIGGER`, so each is one
/// instant whichever session writes the row.
fn when_with_offsets(when: &str, fields: &[crate::core::row::schema::SchemaField]) -> String {
    let instant = |name: &str| {
        fields.iter().any(|f| {
            !f.is_deleted && f.name.eq_ignore_ascii_case(name) && f.literal_type() == crate::core::db_type::DbType::DATETIME
        })
    };
    crate::core::sql_scan::literals_as_instants(when, &instant).into_owned()
}

/// `TG_WHEN`.
fn when_word(timing: Timing) -> &'static str {
    match timing {
        Timing::Before => "BEFORE",
        Timing::After => "AFTER",
        Timing::Instead => "INSTEAD OF",
    }
}

/// Whether `trigger` fires for this row: its `UPDATE OF` columns and its
/// `WHEN`.
async fn applies(
    database: &Arc<Database>,
    state: &mut SessionState,
    trigger: &TriggerDef,
    event: Event,
    assigned: &[String],
    fields: &[crate::core::row::schema::SchemaField],
    new: Option<&Values>,
    old: Option<&Values>,
) -> io::Result<Result<bool, Failure>> {
    if event == Event::Update
        && !trigger.update_columns.is_empty()
        && !trigger.update_columns.iter().any(|c| assigned.iter().any(|a| a.eq_ignore_ascii_case(c)))
        && !trigger_whole::merge_sets(&trigger.table, &trigger.update_columns)
    {
        return Ok(Ok(false));
    }
    if trigger.when.is_empty() {
        return Ok(Ok(true));
    }
    let ctx = Context { database, trigger, event, row_level: trigger.row_level, timing: trigger.timing, fields, function: false, volatile: true, returned: None, conflict: Default::default(), seen: Default::default(), routine: None, placed: Default::default() };
    // A constant kept without an offset was a UTC session's.
    let when = crate::core::session_zone::in_utc(|| when_with_offsets(&trigger.when, fields));
    let text = match substitute(&when, &ctx, new, old, &[]) {
        Ok(text) => text,
        Err(e) => return Ok(Err(e)),
    };
    // Its author's text, as the body is, whatever wrote the row.
    let writers = match Box::pin(policy_paths::body_writers(database, state, &policy_paths::BodyOf::Table(&trigger.table), false)).await {
        Ok(writers) => writers,
        Err((code, message)) => return Ok(Err((code.to_string(), message))),
    };
    let around = policy_paths::enter_body(state, Some(writers));
    // What a function it calls writes is a statement of its own. (In
    // parentheses: a condition alone, whatever was kept of one.)
    let asked =
        Box::pin(trigger_whole::apart(value_of(database, state, &format!("CASE WHEN ({text}) THEN TRUE ELSE FALSE END")))).await;
    policy_paths::leave_body(state, around);
    Ok(match asked? {
        Ok(v) => Ok(v.as_deref() == Some("t")),
        Err(e) => Err(e),
    })
}

/// The table's triggers of any of `events`, each with its function's body
/// read.
async fn triggers_for(
    database: &Arc<Database>,
    tx: Option<TxId>,
    table: &str,
    events: &[Event],
) -> Result<Vec<(TriggerDef, PlBlock)>, Failure> {
    let mut out = Vec::new();
    for trigger in triggers::load(database, Some(table), tx).await.map_err(failure)? {
        if trigger.disabled || !trigger.events.iter().any(|e| events.contains(e)) {
            continue;
        }
        let routine = crate::core::rql::functions::load(database, Some(&trigger.function), tx)
            .await
            .map_err(failure)?
            .into_iter()
            .find(|r| r.arg_types.is_empty() && r.return_type == "trigger")
            .ok_or_else(|| ("42883".to_string(), format!("function {}() does not exist", trigger.function)))?;
        if routine.language == crate::core::js::LANGUAGE {
            let body = vec![PlStmt::JavaScript { function: routine.name, body: routine.body }];
            out.push((trigger, PlBlock { declarations: Vec::new(), body, settings: Vec::new(), conflict: Default::default() }));
            continue;
        }
        if routine.language != "plpgsql" {
            return Err(("0A000".into(), format!("trigger function {}() must be LANGUAGE plpgsql or javascript", routine.name)));
        }
        let mut block = routine.parse_to_run().map_err(|(c, m)| (c.to_string(), m))?;
        block.settings = routine.settings;
        out.push((trigger, block));
    }
    Ok(out)
}

use crate::core::rql::triggers::key_columns;

/// A table's visible columns, in order.
pub(super) fn visible_fields(schema: &crate::core::row::schema::TableSchema) -> Vec<crate::core::row::schema::SchemaField> {
    let mut fields: Vec<_> = schema
        .fields
        .iter()
        .filter(|f| !f.is_deleted && !crate::core::rql::nullable::is_hidden(&f.name))
        .cloned()
        .collect();
    fields.sort_by_key(|f| f.write_order);
    fields
}

pub(super) fn quote_ident(name: &str) -> String {
    crate::core::rql::views::quote_ident(name)
}

/// What `stmt` writes when that may fire a trigger this session is not
/// already running for it: the table's own, one of a table a foreign key's
/// action writes, or that of a write in its `WITH`.
pub(super) async fn triggered_write(database: &Arc<Database>, state: &SessionState, stmt: &str) -> Option<(Event, String)> {
    if !database.has_table(triggers::TRIGGER_TABLE) {
        return None;
    }
    let stmt = crate::core::sql_scan::after_leading_comments(stmt).trim_start();
    if !may_write(stmt) {
        return None;
    }
    if let Some((defs, rest)) = trigger_whole::written_with(stmt) {
        for part in defs.iter().map(|d| d.body.as_str()).chain(std::iter::once(rest.as_str())) {
            if let Some(found) = Box::pin(written_table(database, state, part)).await {
                return Some(found);
            }
        }
        return None;
    }
    Box::pin(written_table(database, state, stmt)).await
}

/// Whether `stmt` may write at all: nothing more is asked of any other
/// statement, and no future made for it.
fn may_write(stmt: &str) -> bool {
    ["INSERT", "UPDATE", "DELETE", "TRUNCATE", "WITH"].iter().any(|w| crate::core::sql_scan::starts_with_keyword(stmt, w))
}

/// The event of a write, by its first word.
fn event_of(stmt: &str) -> Option<Event> {
    [Event::Insert, Event::Update, Event::Delete, Event::Truncate]
        .into_iter()
        .find(|event| crate::core::sql_scan::starts_with_keyword(stmt, event.word()))
}

/// Whether the write `stmt` of `table` may fire a trigger: one of the
/// table's own, or one of a table a foreign key's action reaches. What a
/// front end asks before it runs a write past the path that fires.
pub(super) async fn may_fire(database: &Arc<Database>, stmt: &str, table: &str) -> bool {
    let stmt = crate::core::sql_scan::after_leading_comments(stmt);
    let table = crate::core::sql_scan::last_name_segment(table).trim_matches('"');
    triggers::may_have_triggers(database, table).await
        || match event_of(stmt) {
            Some(event) => trigger_whole::acts_on_triggers(database, table, event, stmt).await,
            None => false,
        }
}

/// [`triggered_write`] of a statement with no `WITH`.
async fn written_table(database: &Arc<Database>, state: &SessionState, stmt: &str) -> Option<(Event, String)> {
    let stmt = crate::core::sql_scan::after_leading_comments(stmt);
    let event = event_of(stmt)?;
    let running = |table: &str| state.triggers_suppressed.iter().any(|t| t == table);
    if event == Event::Truncate {
        // Any of the tables it empties, `CASCADE`'s with them.
        let Some(Ok(truncate)) = crate::core::rql::truncate::parse(stmt) else {
            return None;
        };
        for table in crate::core::rql::truncate::emptied(database, &truncate) {
            if !running(&table) && triggers::may_have_triggers(database, &table).await {
                return Some((event, table));
            }
        }
        return None;
    }
    let table = crate::core::rql::lock_set::relation_references(stmt)
        .into_iter()
        .find(|r| r.mode != crate::core::mvcc::table_locks::TableMode::AccessShare)?
        .name;
    let table = crate::core::sql_scan::last_name_segment(&table).trim_matches('"').to_string();
    if running(&table) {
        return None;
    }
    let fires = trigger_whole::is_a_part()
        || may_fire(database, stmt, &table).await
        || event == Event::Update && moved_rows::may_fire(database, state, &table).await;
    fires.then_some((event, table))
}

type Triggers = Vec<(TriggerDef, PlBlock)>;

/// What a statement fires. What reading the triggers failed with is what the
/// statement fails with.
pub(super) enum Firing {
    /// A write of one table and its triggers for it: none when only a
    /// foreign key's action reaches a table that has some.
    Table { event: Event, table: String, triggers: Result<Triggers, Failure> },
    /// Every table a `TRUNCATE` empties, with its `TRUNCATE` triggers.
    Truncate(Result<Vec<(String, Triggers)>, Failure>),
    /// A `WITH` with a write that fires, in it or after it, or whose parts
    /// meet in a table one of them writes.
    With { defs: Vec<crate::core::rql::cte::CteDef>, rest: String },
}

/// [`triggered_write`], when the table has a trigger for what `stmt` does.
/// One with triggers for other events only is written as any other table is:
/// run again as a statement of its own, its text, which holds the role's
/// policies by then, was held to them a second time.
pub(super) async fn firing(database: &Arc<Database>, state: &SessionState, stmt: &str) -> Option<Firing> {
    let triggered = database.has_table(triggers::TRIGGER_TABLE) || crate::core::rql::asked::any_declared();
    let stmt = crate::core::sql_scan::after_leading_comments(stmt).trim_start();
    // (A part of a `WITH` is written a row at a time whatever has triggers: by
    // the statement as it stands it read what the parts before it wrote.)
    if !triggered && !crate::core::rql::cte::has_with_clause(stmt) && !trigger_whole::is_a_part() || !may_write(stmt) {
        return None;
    }
    let writes_inside = crate::core::rql::cte::has_with_clause(stmt) && trigger_whole::writes_inside(stmt);
    if !triggered && !writes_inside && !trigger_whole::is_a_part() {
        return None;
    }
    if let Some((defs, rest)) = trigger_whole::written_with(stmt) {
        let mut fires = writes_inside && trigger_whole::parts_meet(database, &defs, &rest);
        for part in defs.iter().map(|d| d.body.as_str()).chain(std::iter::once(rest.as_str())) {
            fires = fires || Box::pin(firing_alone(database, state, part)).await.is_some();
        }
        return fires.then_some(Firing::With { defs, rest });
    }
    Box::pin(firing_alone(database, state, stmt)).await
}

/// [`firing`] of a statement with no `WITH`.
async fn firing_alone(database: &Arc<Database>, state: &SessionState, stmt: &str) -> Option<Firing> {
    let (event, table) = written_table(database, state, stmt).await?;
    if event == Event::Truncate {
        let all = trigger_whole::truncate_triggers(database, state, stmt).await;
        let none = all.as_ref().is_ok_and(|all| all.iter().all(|(_, triggers)| triggers.is_empty()));
        return (!none).then_some(Firing::Truncate(all));
    }
    let triggers = triggers_for(database, state.current_tx(), &table, &trigger_upsert::events_of(event, stmt)).await;
    if triggers.as_ref().is_ok_and(Vec::is_empty)
        && !trigger_whole::is_a_part()
        && !trigger_whole::acts_on_triggers(database, &table, event, stmt).await
        && !(event == Event::Update && moved_rows::may_fire(database, state, &table).await)
    {
        return None;
    }
    Some(Firing::Table { event, table, triggers })
}

/// Runs the write `stmt` with the triggers it fires (see the module
/// comment), and answers it.
pub(super) async fn run_triggered_write<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    stmt: &str,
    firing: Firing,
    result_formats: &[i16],
    omit_description: bool,
    source: Option<crate::core::mvcc::Visibility>,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let stmt = crate::core::sql_scan::after_leading_comments(stmt).trim_start();
    match firing {
        Firing::Table { event, table, triggers: Ok(all) } => {
            run_with(database, state, stream, stmt, event, &table, all, result_formats, omit_description, None, source).await
        }
        Firing::Truncate(Ok(all)) => Box::pin(trigger_whole::run_truncate(database, state, stream, stmt, all)).await,
        Firing::With { defs, rest } => {
            Box::pin(trigger_whole::run_with_clause(database, state, stream, &defs, &rest, result_formats, omit_description, &[], source)).await
        }
        Firing::Table { triggers: Err((code, message)), .. } | Firing::Truncate(Err((code, message))) => {
            fail_statement(state, stream, &code, &message).await
        }
    }
}

/// [`run_triggered_write`], each stored row also checked against `checks`,
/// the row-level security policies' WITH CHECK (R3) for each write of the
/// statement that has one: one that is not true of it fails the statement,
/// which takes back what it wrote.
#[allow(clippy::too_many_arguments)]
pub(super) async fn run_triggered_write_checked<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    stmt: &str,
    checks: &[RowChecks],
    result_formats: &[i16],
    omit_description: bool,
    source: Option<crate::core::mvcc::Visibility>,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let stmt = crate::core::sql_scan::after_leading_comments(stmt).trim_start();
    if crate::core::sql_scan::starts_with_keyword(stmt, "WITH") {
        let Some((defs, rest)) = trigger_whole::written_with(stmt) else {
            let message = "this WITH cannot be held to the row-level security policies of the tables it writes";
            return fail_statement(state, stream, "0A000", message).await;
        };
        return Box::pin(trigger_whole::run_with_clause(
            database, state, stream, &defs, &rest, result_formats, omit_description, checks, source,
        ))
        .await;
    }
    let ([check], Some(event)) = (checks, event_of(stmt)) else {
        return fail_statement(state, stream, "XX000", "a write held to policies was not read as one").await;
    };
    let table = check.table.as_str();
    let tx = state.current_tx();
    let all = if database.has_table(triggers::TRIGGER_TABLE) && !state.triggers_suppressed.iter().any(|t| t == table) {
        match triggers_for(database, tx, table, &trigger_upsert::events_of(event, stmt)).await {
            Ok(all) => all,
            Err((code, message)) => return fail_statement(state, stream, &code, &message).await,
        }
    } else {
        Vec::new()
    };
    run_with(database, state, stream, stmt, event, table, all, result_formats, omit_description, Some(check), source).await
}

/// The write `stmt` to `table` with the triggers `all` and the policy check
/// `check`, in one transaction. `source` is the snapshot the partitions an
/// `INSERT … SELECT` reads were listed for.
#[allow(clippy::too_many_arguments)]
async fn run_with<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    stmt: &str,
    event: Event,
    table: &str,
    all: Vec<(TriggerDef, PlBlock)>,
    result_formats: &[i16],
    omit_description: bool,
    check: Option<&RowChecks>,
    source: Option<crate::core::mvcc::Visibility>,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    // One transaction for all of it.
    let own_block = state.transaction.is_none();
    if own_block {
        if let Err(e) = super::view_statements::open_own_block(database, state).await? {
            return fail_statement(state, stream, sqlstate_for(&e), &e).await;
        }
    }
    let mut out = HeldWire::new(database);
    let goes = std::mem::take(&mut state.as_it_goes);
    let now = goes.returning;
    let before = trigger_whole::returns_as_of().filter(|_| !now);
    let opened =
        if now || before.is_some() { None } else { trigger_whole::open_returning_mark(database, state, stmt, source.as_ref()) };
    let (mark, began) = opened.unzip();
    let began = before.or(began);
    let later = state.later_calls.take().map(std::sync::Arc::new);
    let fired = trigger_whole::StatementTriggers::of_statement().returning_under(began, goes).with_later(later);
    // What its triggers raise is sent with the reply, and not lost with a
    // statement run in between (`notice::hold`).
    let notices = crate::core::notice::hold();
    let result = Box::pin(fire_in_block(
        database,
        state,
        &mut out,
        stmt,
        event,
        table,
        &all,
        result_formats,
        omit_description,
        check,
        "",
        &fired,
        source,
    ))
    .await;
    if let Some(mark) = mark {
        trigger_whole::close_mark(database, state, mark, matches!(result, Ok(Ok(_))));
    }
    let mut result = result?;
    if result.is_ok()
        && let Err(e) = Box::pin(fired.end(database, state)).await?
    {
        result = Err(e);
    }
    drop(notices);
    answer_held(database, state, stream, own_block, out, result).await
}

/// [`answer`] with a reply that may wait in a file.
async fn answer_held<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    own_block: bool,
    mut out: HeldWire,
    result: Result<String, Failure>,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    if own_block {
        let notices = crate::core::notice::hold();
        let ended = Box::pin(super::end_own_block(database, state, result.is_ok())).await;
        drop(notices);
        if result.is_ok() && let Err((code, message)) = ended {
            return fail_statement(state, stream, code, &message).await;
        }
    }
    match result {
        Ok(tag) => {
            // (What was written may be committed: a file that cannot be read
            // now ends the connection, not the statement.)
            while let Some(message) = out.next().map_err(io::Error::other)? {
                stream.write_all(message).await?;
            }
            send_command_complete(stream, &tag).await
        }
        Err((code, message)) => fail_statement(state, stream, &code, &message).await,
    }
}

/// Ends a statement run as several: its own transaction, when it has one
/// (`own_block`), then its reply, `out` and the command tag, which `out` ends
/// with already when there is none.
async fn answer<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    own_block: bool,
    out: &[u8],
    result: Result<Option<String>, Failure>,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    if own_block {
        let notices = crate::core::notice::hold();
        let ended = Box::pin(super::end_own_block(database, state, result.is_ok())).await;
        drop(notices);
        if result.is_ok() && let Err((code, message)) = ended {
            return fail_statement(state, stream, code, &message).await;
        }
    }
    match result {
        Ok(tag) => {
            if tag.is_none() {
                super::send_notices(stream).await?;
            }
            stream.write_all(out).await?;
            match tag {
                Some(tag) => send_command_complete(stream, &tag).await,
                None => Ok(()),
            }
        }
        Err((code, message)) => fail_statement(state, stream, &code, &message).await,
    }
}

/// [`fire_write`] in the transaction open. The statement's privileges were
/// asked before it came here, so none are asked of what it is run as: a role
/// with UPDATE on one column was refused the whole row the triggers read. A
/// trigger function's body is asked for its own (`policy_paths::enter_body`).
///
/// `with` is the `WITH` clause the statement's own queries read, or "".
/// `fired` keeps the statement triggers of the client's statement, whose
/// `AFTER` ones its end fires. `source` is [`run_with`]'s.
#[allow(clippy::too_many_arguments)]
async fn fire_in_block(
    database: &Arc<Database>,
    state: &mut SessionState,
    out: &mut dyn Reply,
    stmt: &str,
    event: Event,
    table: &str,
    all: &[(TriggerDef, PlBlock)],
    result_formats: &[i16],
    omit_description: bool,
    check: Option<&RowChecks>,
    with: &str,
    fired: &trigger_whole::StatementTriggers,
    source: Option<crate::core::mvcc::Visibility>,
) -> io::Result<Result<String, Failure>> {
    let Some(view) = database.schema_view(table) else {
        return Ok(Err(("42P01".into(), format!("relation \"{table}\" does not exist"))));
    };
    let schema = view.schema().clone();
    drop(view);
    let fields = visible_fields(&schema);
    // The row's columns that a query names bare: what asks such a query for
    // one row has to tell them from the query's own.
    let qualified = match event {
        Event::Update | Event::Delete if later_calls::asks(stmt) => {
            let whole = format!("{with}{stmt}");
            let text = crate::core::rql::outer_columns::qualify_in(database, &whole);
            text.and_then(|text| text.strip_prefix(with).map(str::to_string))
        }
        _ => None,
    };
    let stmt = qualified.as_deref().unwrap_or(stmt);
    let was_internal = std::mem::replace(&mut state.partition_internal, true);
    let run = Box::pin(fire_write(
        database,
        state,
        out,
        stmt,
        event,
        table,
        &schema,
        &fields,
        all,
        result_formats,
        omit_description,
        check,
        with,
        fired,
        source,
    ));
    // Its rows are written one by one, and a DEFERRABLE key is asked of all.
    let (ran, keys) = match crate::core::rql::deferred_constraints::any_key() {
        true => crate::core::rql::deferred_constraints::written_together(run).await,
        false => (run.await, Vec::new()),
    };
    state.partition_internal = was_internal;
    Ok(match ran? {
        Ok(tag) => Box::pin(keys_hold(database, state, keys)).await.map(|()| tag),
        refused => refused,
    })
}

/// Whether no two rows have one of `keys`, which the writes of one statement
/// met (`deferred_constraints::written_together`).
pub(super) async fn keys_hold(
    database: &Arc<Database>,
    state: &SessionState,
    mut keys: Vec<crate::core::rql::deferred_constraints::KeyValue>,
) -> Result<(), Failure> {
    use crate::core::rql::deferred_constraints::{check_keys, left_to_the_whole};
    let Some(tx) = state.current_tx().filter(|_| !keys.is_empty() && !left_to_the_whole(&mut keys)) else { return Ok(()) };
    check_keys(database, tx, keys.iter()).await.map_err(failure)
}

/// One row of a write, on its way through the triggers to its store.
struct RowWrite {
    /// What is done to it: the statement's event, or an `UPDATE` for a row
    /// an `INSERT … ON CONFLICT` found there.
    event: Event,
    old: Option<Values>,
    new: Option<Values>,
    /// The columns the statement gives values to.
    assigned: Vec<String>,
    /// How many rows hold `old`, on a table whose rows are named by all
    /// their values; `None` when it is not known, or the row has a key.
    copies: Option<usize>,
    /// Its `BEFORE` triggers have run: it was put off for another row.
    fired: bool,
    /// The partition it goes to once it is written ([`moved_rows`]).
    moved: Option<usize>,
    /// What `RETURNING` reads of the rows it is joined to ([`Beside`]).
    beside: Vec<Option<String>>,
    /// One of several equal rows, which may each become another.
    one_of: bool,
}

/// How a write whose rows were read without a lock finds one again: a
/// condition that waits for the row's turn may leave it alone.
struct Unlocked {
    /// Its query up to the `FROM` list, and its condition.
    select: String,
    where_clause: String,
    /// What the target's columns go by there, with its point.
    point: String,
    /// The columns whose new values it gives, after the row's own.
    set: Vec<String>,
}

/// A row as it is once it is locked.
enum Again {
    Same,
    Gone,
    /// Written by another transaction since: what the query gives for it now,
    /// after the types of that.
    Changed(Vec<u32>, Vec<Vec<Option<String>>>),
}

impl Unlocked {
    /// Locks the row `was` of `quoted` by its key.
    async fn lock(
        &self,
        database: &Arc<Database>,
        state: &mut SessionState,
        quoted: &str,
        schema: &crate::core::row::schema::TableSchema,
        fields: &[crate::core::row::schema::SchemaField],
        was: &Values,
    ) -> io::Result<Result<Again, Failure>> {
        let columns = fields.iter().map(|f| quote_ident(&f.name)).collect::<Vec<_>>().join(", ");
        let text = format!("SELECT {columns} FROM {quoted} WHERE {} FOR UPDATE", key_match(schema, fields, was));
        // (The write's own lock: see [`locked_then_read`].)
        let was_internal = std::mem::replace(&mut state.partition_internal, true);
        let read = read_fresh(database, state, &text).await;
        state.partition_internal = was_internal;
        let now = match read? {
            Ok(rows) => rows.rows.into_iter().next(),
            Err(e) => return Ok(Err(failure(e))),
        };
        let Some(now) = now else { return Ok(Ok(Again::Gone)) };
        if fields.iter().zip(was).zip(&now).all(|((f, (_, was)), now)| compared(f, was) == compared(f, now)) {
            return Ok(Ok(Again::Same));
        }
        let these = key_match_as(schema, fields, was, &self.point);
        let condition = self.where_clause.get("WHERE".len()..).map(str::trim).filter(|c| !c.is_empty());
        let both = condition.map_or_else(|| these.clone(), |c| format!("({c}) AND ({these})"));
        Ok(match read_fresh(database, state, &format!("{} WHERE {both}", self.select)).await? {
            Ok(rows) => Ok(Again::Changed(rows.types, rows.rows)),
            Err(e) => Err(failure(e)),
        })
    }

    /// `rows`, which [`Self::lock`] found, as the writes of `event` they are.
    async fn writes(
        &self,
        database: &Arc<Database>,
        state: &mut SessionState,
        fields: &[crate::core::row::schema::SchemaField],
        event: Event,
        assigned: &[String],
        types: &[u32],
        rows: Vec<Vec<Option<String>>>,
    ) -> io::Result<Result<Vec<RowWrite>, Failure>> {
        let mut writes = Vec::with_capacity(rows.len());
        for row in rows {
            let old: Values = fields.iter().zip(&row).map(|(f, v)| (f.name.clone(), v.clone())).collect();
            let mut new = (event == Event::Update).then(|| old.clone());
            if let Some(new) = &mut new {
                let given = &row[fields.len().min(row.len())..];
                let types = types.get(fields.len()..).unwrap_or_default();
                if let Err(e) = give(database, state, fields, new, &self.set, types, given).await? {
                    return Ok(Err(e));
                }
            }
            let beside = row.get(fields.len() + self.set.len()..).map(<[Option<String>]>::to_vec).unwrap_or_default();
            writes.push(RowWrite { event, old: Some(old), new, assigned: assigned.to_vec(), copies: None, fired: false, moved: None, beside, one_of: false });
        }
        Ok(Ok(writes))
    }
}

/// Gives the `columns` of `new` the values `given`, of these `types`, as an
/// assignment does.
async fn give(
    database: &Arc<Database>,
    state: &mut SessionState,
    fields: &[crate::core::row::schema::SchemaField],
    new: &mut Values,
    columns: &[String],
    types: &[u32],
    given: &[Option<String>],
) -> io::Result<Result<(), Failure>> {
    for (at, column) in columns.iter().enumerate() {
        let Some(f) = field(fields, column) else { continue };
        let value = given.get(at).cloned().flatten();
        let value = match as_assigned(database, state, f, types.get(at).copied().unwrap_or(0), value).await? {
            Ok(value) => value,
            Err(e) => return Ok(Err(e)),
        };
        if let Some(cell) = new.iter_mut().find(|(n, _)| *n == f.name) {
            cell.1 = value;
        }
    }
    Ok(Ok(()))
}

/// The `FROM` list and the `WHERE` a write finds its rows by, where they are
/// read out of `held` first.
fn read_held(
    held: &crate::core::rql::held_rows::HeldRows,
    table: &str,
    fields: &[crate::core::row::schema::SchemaField],
    target: &crate::core::rql::policies::WriteTarget<'_>,
    where_clause: &str,
) -> Result<(String, String), String> {
    use crate::core::db_type::DbType as D;
    use crate::core::rql::held_rows::Literal;
    // Compared as they are stored, with no text of a row to read first.
    let plain = |column: &str, value: Literal| {
        field(fields, column).is_some_and(|f| match value {
            Literal::Whole => matches!(f.db_type, D::I16 | D::I32 | D::I64),
            Literal::Text => matches!(f.db_type, D::STRING | D::UUID),
        })
    };
    let (rows, rest) = held.relation(table, &target.qualifier, where_clause, &plain);
    let Some(joined) = target.joined else { return Ok((rows, rest)) };
    // Beside a derived table a comma is a join.
    let list = format!("SELECT 1 FROM {rows}, {joined}");
    let list = crate::core::rql::policies::comma_joins(&list, "")?.unwrap_or(list);
    Ok((list.strip_prefix("SELECT 1 FROM ").unwrap_or(&list).to_string(), rest))
}

/// A `SET` list: each column with its expression, those set to their default,
/// which is no expression a SELECT can hold, and those whose default the
/// engine computes, which its `UPDATE` is given by the word.
struct SetList<'a> {
    set: Vec<(String, String)>,
    defaulted: Vec<&'a crate::core::row::schema::SchemaField>,
    by_word: Vec<String>,
}

impl SetList<'_> {
    /// Every column the list sets.
    fn columns(&self) -> Vec<String> {
        let defaulted = self.defaulted.iter().map(|f| f.name.clone());
        self.set.iter().map(|(c, _)| c.clone()).chain(defaulted).chain(self.by_word.iter().cloned()).collect()
    }
}

/// The `SET` list of `update` (`UPDATE t SET …`), for the table `table`.
fn read_set<'a>(
    schema: &crate::core::row::schema::TableSchema,
    fields: &'a [crate::core::row::schema::SchemaField],
    table: &str,
    update: &str,
) -> Result<SetList<'a>, Failure> {
    let Some(assignments) = crate::core::rql::lexer_ur::assignments_of_update(update) else {
        return Err(("42601".into(), "this UPDATE's SET list could not be read".into()));
    };
    let mut list = SetList { set: Vec::new(), defaulted: Vec::new(), by_word: Vec::new() };
    for (column, expr) in assignments {
        // The engine's own column (`row_version`), which each row's write
        // sets again.
        if crate::core::rql::nullable::is_hidden(&column) {
            continue;
        }
        let Some(f) = field(fields, &column) else {
            return Err(("42703".into(), format!("column \"{column}\" of relation \"{table}\" does not exist")));
        };
        let generated = is_generated(schema, &f.name);
        let always = is_always_identity(schema, &f.name);
        if !expr.trim().eq_ignore_ascii_case("DEFAULT") {
            // Refused here: what is written below leaves a generated column
            // out, whoever gave it a value.
            if generated || always {
                let why = if generated { "it is a generated column" } else { "it is an identity column defined as GENERATED ALWAYS" };
                return Err(("428C9".into(), format!("column \"{}\" can only be updated to DEFAULT: {why}", f.name)));
            }
            list.set.push((f.name.clone(), expr));
        } else if generated || always {
            list.by_word.push(f.name.clone());
        } else {
            list.defaulted.push(f);
        }
    }
    Ok(list)
}

/// `expr`, a value the `UPDATE` of `target` (which goes by `qualifier`) sets,
/// as it is run once for each row where it is a column of a row query that
/// reads the row and may answer otherwise each time; `None` for one that stays
/// as it is. (Where no key names the row it is asked for each by itself.)
fn of_each_row(
    schema: &crate::core::row::schema::TableSchema,
    target: &str,
    qualifier: &str,
    joined: bool,
    expr: &str,
) -> Option<String> {
    use crate::core::rql::{correlated, subquery};
    let value = expr.trim();
    // (Beside a join the query may read the other relation's row, and one
    // query reads one relation's.)
    if joined || correlated::own_to_each_row(value, "1").is_none() {
        return None;
    }
    subquery::find_correlated_scalar_subquery(&format!("SELECT {value} FROM {target}"))?;
    let key = key_columns(schema)?.into_iter().next()?;
    correlated::own_to_each_row(value, &format!("{qualifier}.{}", quote_ident(&key)))
}

/// `value`, which an expression of type `oid` gave, as an assignment to the
/// column `f` takes it: `v * 1.5` is rounded into an integer column. Its text
/// `4.5` was refused as no integer when the row was written.
async fn as_assigned(
    database: &Arc<Database>,
    state: &mut SessionState,
    f: &crate::core::row::schema::SchemaField,
    oid: u32,
    value: Option<String>,
) -> io::Result<Result<Option<String>, Failure>> {
    let Some(to @ ("smallint" | "integer" | "bigint")) = cast_of(f) else { return Ok(Ok(value)) };
    let Some(from @ ("numeric" | "real" | "double precision")) = cast_of_oid(oid) else { return Ok(Ok(value)) };
    if value.as_deref().is_none_or(|v| v.parse::<i64>().is_ok()) {
        return Ok(Ok(value));
    }
    Box::pin(value_of(database, state, &format!("CAST({} AS {to})", literal(&value, Some(from))))).await
}

/// Gives `new` the default of each column of `defaulted`. Asked per row: a
/// sequence's next number is each row's own.
async fn set_defaults(
    database: &Arc<Database>,
    state: &mut SessionState,
    schema: &crate::core::row::schema::TableSchema,
    defaulted: &[&crate::core::row::schema::SchemaField],
    new: &mut Values,
) -> io::Result<Result<(), Failure>> {
    for f in defaulted {
        let default = match default_value(database, state.current_tx(), schema, f).await {
            Ok(default) => default,
            Err(e) => return Ok(Err(failure(e))),
        };
        // (The table's text: no function of the role's own is meant in it.)
        let around = state.body_writers.replace(Vec::new());
        let value = Box::pin(value_of(database, state, &default)).await;
        state.body_writers = around;
        let value = match value? {
            Ok(value) => value,
            Err(e) => return Ok(Err(e)),
        };
        if let Some(cell) = new.iter_mut().find(|(n, _)| *n == f.name) {
            cell.1 = value;
        }
    }
    Ok(Ok(()))
}

/// The rows of a write and what each trigger makes of them; the command
/// tag, or the failure that ends it. Rows a `RETURNING` reports are put in
/// `out`. The names in `stmt` are the tables' own by now, and so are those
/// written here: a temporary table of the target's name takes none of it.
#[allow(clippy::too_many_arguments)]
async fn fire_write(
    database: &Arc<Database>,
    state: &mut SessionState,
    out: &mut dyn Reply,
    stmt: &str,
    event: Event,
    table: &str,
    schema: &crate::core::row::schema::TableSchema,
    fields: &[crate::core::row::schema::SchemaField],
    all: &[(TriggerDef, PlBlock)],
    result_formats: &[i16],
    omit_description: bool,
    rls_check: Option<&RowChecks>,
    with: &str,
    fired: &trigger_whole::StatementTriggers,
    read_under: Option<crate::core::mvcc::Visibility>,
) -> io::Result<Result<String, Failure>> {
    let copied = COPIED.try_with(|rows| rows.borrow_mut().take()).ok().flatten();
    let row_triggers = |timing: Timing, event: Event| -> Vec<&(TriggerDef, PlBlock)> {
        all.iter().filter(|(t, _)| t.row_level && t.timing == timing && t.events.contains(&event)).collect()
    };
    // An `ON CONFLICT … DO UPDATE` is both.
    let events: Vec<(Event, Vec<String>)> =
        trigger_upsert::events_of(event, stmt).into_iter().map(|event| (event, trigger_whole::assigned_columns(event, stmt))).collect();
    if let Err(e) = Box::pin(fired.begin(database, state, table, &events, fields, all)).await? {
        return Ok(Err(e));
    }
    // Its `AFTER` statement triggers, behind its rows'; an upsert's `UPDATE`
    // ones before its `INSERT` ones.
    let done = || {
        for (event, assigned) in events.iter().rev() {
            fired.done(table, *event, fields, all, assigned);
        }
    };
    // The rows it moves to another partition, where a trigger may fire for one.
    let mut moves = match event {
        Event::Update => match Box::pin(moved_rows::Moves::of(database, state, table)).await {
            Ok(moves) => moves,
            Err(e) => return Ok(Err(e)),
        },
        _ => None,
    };
    let quoted = quote_ident(table);
    let stmt = stmt.trim().trim_end_matches(';').trim_end();
    let mut returning_list = crate::core::rql::lexer_ir::returning_split(stmt).map(|(_, tail)| tail.trim().to_string());
    // One that calls what is run for each row, as the client wrote it.
    let returning_later = fired.later().and_then(|later| later.returning.clone());
    let returned_as_caller = returning_later.is_some();
    returning_list = returning_later.or(returning_list);
    let head = crate::core::rql::lexer_ir::returning_split(stmt).map(|(h, _)| h).unwrap_or(stmt).trim();
    // The name RETURNING knows the target by.
    let known_as = known_as(head, table);

    // A table with no way to name one row (a column-only one) is written by
    // the statement as it stands when nothing asks for its rows one by one:
    // an audit trigger FOR EACH STATEMENT refused every DELETE. So is one
    // with no trigger of its own, come here for the triggers its foreign
    // keys' actions fire: an `INSERT` for those its `ON CONFLICT … DO UPDATE`
    // sets off. An `ON CONFLICT` that no row trigger sees is the engine's. Rows
    // that a trigger reads by a name are kept as each is written.
    //
    // A part of a `WITH` that meets another in this table is written a row at
    // a time, whatever its triggers: which rows the other wrote is asked of
    // each, and what it reads is what was there when the statement began.
    let began = fired.began();
    let apart = began.is_some() || (events.last().is_some_and(|(e, _)| *e != Event::Insert) && fired.shares(table));
    let as_it_stands = rls_check.is_none()
        && moves.is_none()
        && !apart
        && all.iter().all(|(t, _)| !t.has_tables())
        && match event {
            Event::Insert => {
                all.is_empty()
                    || (all.iter().all(|(t, _)| !t.row_level)
                        && crate::core::rql::join::find_keyword(head, "CONFLICT", 0).is_some())
            }
            Event::Update | Event::Delete => {
                all.iter().all(|(t, _)| !t.row_level) && (all.is_empty() || !triggers::names_rows(schema) || schema.special.is_column_only())
            }
            Event::Truncate => false,
        };

    // What the statement does to which rows.
    let mut work: std::collections::VecDeque<RowWrite> = std::collections::VecDeque::new();
    let mut lockable = true;
    // Columns the per-row UPDATE sets to DEFAULT by the word.
    let mut by_word: Vec<String> = Vec::new();
    // The rows an INSERT has yet to write, and what its columns' defaults
    // came to.
    let mut proposed = Tuples::ready(Vec::new());
    let mut constants = std::collections::HashMap::new();
    // An INSERT's `ON CONFLICT`.
    let mut upsert: Option<trigger_upsert::Upsert<'_>> = None;
    // The relations an `UPDATE … FROM` or `DELETE … USING` reads that its
    // `RETURNING` names.
    let mut beside: Vec<Beside> = Vec::new();
    // What an `UPDATE` sets that is worked out when the row's turn comes.
    let mut in_turn: Vec<later_calls::Own<'_>> = Vec::new();
    // What of its condition is asked of a row then, what it sets only where
    // that holds (a query for the row, and the columns it gives values to),
    // and the columns it sets to their defaults.
    let mut conditions: Vec<later_calls::Own<'_>> = Vec::new();
    let condition_acts = fired.later().is_some_and(|later| later.condition_acts);
    let mut set_then: Option<(String, String, Vec<String>)> = None;
    let mut defaulted_then: Vec<&crate::core::row::schema::SchemaField> = Vec::new();
    // The rows are read without a lock until then, and those a join gives
    // twice are written once.
    let mut unlocked: Option<Unlocked> = None;
    let mut joined_written: std::collections::HashSet<String> = std::collections::HashSet::new();
    match event {
        // `trigger_whole::run_truncate`'s: it has several tables.
        Event::Truncate => return Ok(Err(("XX000".into(), "a TRUNCATE is not written row by row".into()))),
        Event::Insert | Event::Update | Event::Delete if as_it_stands => {
            state.triggers_suppressed.push(table.to_string());
            let text = trigger_whole::with_before(with, stmt);
            let run = Box::pin(trigger_whole::run_whole(database, state, &text, result_formats, omit_description));
            let run = crate::core::rql::statement_snapshot::with_source(read_under, run);
            let (ran, held) = fired.writing(table, triggers::holding(fired.holds(), run)).await;
            state.triggers_suppressed.pop();
            let tag = match ran? {
                Ok(reply) => {
                    // Its rows, and the tag, which is sent at the end.
                    let mut tag = String::new();
                    for (kind, message) in messages(&reply) {
                        match kind {
                            b'T' | b'D' => {
                                if let Err(e) = out.put(message) {
                                    return Ok(Err(failure(e)));
                                }
                            }
                            b'C' => {
                                tag = String::from_utf8_lossy(message.get(5..).unwrap_or_default()).trim_end_matches('\0').to_string();
                            }
                            _ => {}
                        }
                    }
                    tag
                }
                Err(e) => return Ok(Err(e)),
            };
            fired.act(held);
            done();
            return Ok(Ok(tag));
        }
        Event::Insert => {
            let source = match trigger_upsert::read(head, table, schema, fields) {
                Ok(None) => std::borrow::Cow::Borrowed(head),
                Ok(Some((source, mut read))) => {
                    if let Some(update) = &mut read.update {
                        if let Some(later) = fired.later() {
                            update.wait_for(later);
                        }
                        lockable = key_columns(schema).is_some();
                        by_word = update.list.by_word.clone();
                    }
                    upsert = Some(read);
                    std::borrow::Cow::Owned(source)
                }
                Err(e) => return Ok(Err(e)),
            };
            let read_under = began.clone().or(read_under);
            let later = fired.later().map(|later| &**later);
            let one_by_one = fired.values_one_by_one();
            proposed = match Box::pin(insert_rows(database, state, &source, schema, fields, with, read_under, copied, one_by_one, later)).await? {
                Ok(tuples) => tuples,
                Err(e) => return Ok(Err(e)),
            };
        }
        Event::Update | Event::Delete => {
            let Some(target) = crate::core::rql::policies::write_target(head) else {
                return Ok(Err(("42601".into(), "this write's target could not be read".into())));
            };
            if let (Some(list), Some(joined)) = (returning_list.as_mut(), target.joined)
                && merged_by(joined) == Merged::Unread
            {
                let from = format!("{}, {joined}", target.text);
                match Box::pin(star_written_out(database, state, with, &from, joined, list, &known_as)).await? {
                    Ok(Some(written)) => *list = written,
                    Ok(None) => {}
                    Err(e) => return Ok(Err(e)),
                }
            }
            let list = if event == Event::Update {
                match read_set(schema, fields, table, &format!("UPDATE t SET {}", target.set)) {
                    Ok(list) => list,
                    Err(e) => return Ok(Err(e)),
                }
            } else {
                SetList { set: Vec::new(), defaulted: Vec::new(), by_word: Vec::new() }
            };
            for term in fired.later().map(|later| later.condition.clone()).unwrap_or_default() {
                conditions.push(later_calls::Own::new(database, state, with, "", &term, true).await);
            }
            // Whether the rows of a join are each worked out at their turn.
            let joined_in_turn = target.joined.is_some()
                && began.is_none()
                && fired.later().is_some_and(|later| !later.set.is_empty() || !later.condition.is_empty());
            // What of the other relations it reads, beside the `RETURNING`.
            let mut named: Vec<String> = returning_list.iter().cloned().collect();
            if let Some(later) = fired.later().filter(|_| target.joined.is_some()) {
                named.extend(later.set.iter().map(|(_, value)| value.clone()).chain(later.condition.iter().cloned()));
                named.extend(
                    list.set.iter().map(|(_, value)| value).filter(|v| joined_in_turn && crate::core::sql_scan::may_answer_anew(v)).cloned(),
                );
            }
            let named = Some(named.join(", ")).filter(|named| !named.is_empty());
            if let (Some(list), Some(joined)) = (named.as_deref(), target.joined) {
                let from = format!("{}, {joined}", target.text);
                let read = Box::pin(returned_beside(database, state, with, &from, joined, list, &known_as, fields));
                match read.await? {
                    Ok(Some(read)) => beside = read,
                    Ok(None) if !returns_another_relation(list, &known_as, joined) => {}
                    Ok(None) => {
                        return Ok(Err((
                            "0A000".into(),
                            format!(
                                "this RETURNING of a joined relation's columns is not supported for UPDATE … FROM and DELETE … USING on table \
                                 \"{table}\", which has triggers or row-level security: name the relation's columns, each relation by an alias of its own"
                            ),
                        )));
                    }
                    Err(e) => return Ok(Err(e)),
                }
            }
            // A column by its name alone may be another relation's as well,
            // which is not seen in what is asked of one row.
            if let (Some(later), Some(joined)) = (fired.later(), target.joined) {
                let texts = later.set.iter().map(|(_, value)| value).chain(&later.condition).chain(&later.returning);
                let bare = later_calls::named_bare(texts, fields);
                if !bare.is_empty() {
                    let text = format!("{with}SELECT {} FROM {}, {joined} WHERE FALSE", bare.join(", "), target.text);
                    if let Err(e) = Box::pin(query_resolved(database, state, &text)).await? {
                        return Ok(Err(failure(e)));
                    }
                }
            }
            let set = &list.set;
            by_word = list.by_word.clone();
            let where_clause = crate::core::rql::join::find_keyword(head, "WHERE", 0).map(|at| head[at..].to_string()).unwrap_or_default();
            let mut select = format!("{with}SELECT ");
            let list_at = select.len();
            select.push_str(&fields.iter().map(|f| format!("{}.{}", target.qualifier, quote_ident(&f.name))).collect::<Vec<_>>().join(", "));
            // What is worked out for each row before any is written.
            let mut each: Vec<later_calls::Own<'_>> = Vec::new();
            // (Not a query, which reads as of the statement's start.)
            let read_out = rls_check.is_some_and(|checks| checks.rows.is_some());
            let waits = |expr: &str| {
                !later_calls::asks(expr) && crate::core::rql::functions::called_routines(database, expr).is_empty()
            };
            let mut then: Vec<(String, String)> = Vec::new();
            for (i, (column, expr)) in set.iter().enumerate() {
                let taken_out = fired.later().and_then(|l| l.set.iter().find(|(c, _)| c.eq_ignore_ascii_case(column)));
                if let Some((_, expr)) = taken_out {
                    in_turn.push(later_calls::Own::new(database, state, with, column, expr, true).await);
                    select.push_str(&format!(", NULL AS __new_{i}"));
                    continue;
                }
                if fired.sets_one_by_one() && target.joined.is_none() && later_calls::asks(expr) {
                    in_turn.push(later_calls::Own::new(database, state, with, column, expr, false).await);
                    select.push_str(&format!(", NULL AS __new_{i}"));
                    continue;
                }
                if !conditions.is_empty() && target.joined.is_none() && !read_out && waits(expr) {
                    then.push((column.clone(), expr.clone()));
                    select.push_str(&format!(", NULL AS __new_{i}"));
                    continue;
                }
                if joined_in_turn && crate::core::sql_scan::may_answer_anew(expr) {
                    in_turn.push(later_calls::Own::new(database, state, with, column, expr, false).await);
                    select.push_str(&format!(", NULL AS __new_{i}"));
                    continue;
                }
                // Rows no key tells apart would share the answer of a query.
                if key_columns(schema).is_none() && target.joined.is_none() && later_calls::differs_by_row(expr, &target.text) {
                    each.push(later_calls::Own::new(database, state, with, column, expr, false).await);
                    select.push_str(&format!(", NULL AS __new_{i}"));
                    continue;
                }
                let own = of_each_row(schema, &target.text, &target.qualifier, target.joined.is_some(), expr);
                select.push_str(&format!(", ({}) AS __new_{i}", own.as_deref().unwrap_or(expr)));
            }
            if !then.is_empty() {
                let values = then.iter().map(|(_, expr)| format!("({expr})")).collect::<Vec<_>>().join(", ");
                let columns = then.into_iter().map(|(column, _)| column).collect();
                set_then = Some((format!("{with}SELECT {values} FROM {}", target.text), format!("{}.", target.qualifier), columns));
            }
            let named = beside.iter().flat_map(|b| b.columns.iter().map(move |(c, _)| (&b.label, c)));
            for (i, (label, column)) in named.enumerate() {
                select.push_str(&format!(", {}.{} AS __beside_{i}", quote_ident(label), quote_ident(column)));
            }
            let mut from = match target.joined {
                Some(list) => format!("{}, {list}", target.text),
                None => target.text.clone(),
            };
            let held_rows = rls_check.and_then(|checks| checks.rows.as_ref());
            let mut where_clause = where_clause;
            let asked = where_clause.get("WHERE".len()..).unwrap_or("").trim();
            let alone = key_columns(schema).is_none() && target.joined.is_none() && held_rows.is_none();
            let condition = match alone && later_calls::differs_by_row(asked, &target.text) {
                true => Some(later_calls::Own::new(database, state, with, "", asked, false).await),
                false => None,
            };
            if condition.is_some() {
                where_clause = String::new();
            }
            if let Some(held) = held_rows {
                (from, where_clause) = match read_held(held, table, fields, &target, &where_clause) {
                    Ok(read) => read,
                    Err(message) => return Ok(Err(("0A000".into(), message))),
                };
            }
            let nested = target.joined.is_some()
                || held_rows.is_some()
                || !with.is_empty()
                || crate::core::sql_scan::contains_ignore_ascii_case(&select[list_at..], b"select")
                || crate::core::sql_scan::contains_ignore_ascii_case(&where_clause, b"select");
            select.push_str(&format!(" FROM {from}"));
            // Locked: the values computed here are written below by key. Read
            // without the lock, two sessions running `n = n + 1` both wrote
            // the same `n`, and one increment was lost. Rows no key names one
            // by one are locked by their values in a column-only table and not
            // at all in another; each is written only while it still holds
            // every value it was read with (`row_match`).
            let key = key_columns(schema);
            lockable = key.is_some();
            if lockable && began.is_none() && (!conditions.is_empty() || joined_in_turn) {
                unlocked = Some(Unlocked {
                    select: select.clone(),
                    where_clause: where_clause.clone(),
                    point: format!("{}.", target.qualifier),
                    set: set.iter().map(|(column, _)| column.clone()).collect(),
                });
            }
            if !conditions.is_empty() || joined_in_turn {
                defaulted_then.clone_from(&list.defaulted);
            }
            // The rows, and how many of each there are where that is known.
            let mut rows: Vec<(Vec<Option<String>>, Option<usize>)> = Vec::new();
            // Those with others like them that are given other values.
            let mut given_apart: std::collections::HashSet<usize> = std::collections::HashSet::new();
            // The types of what the SELECT gave, the SET list's after the row's.
            let types: Vec<u32>;
            let wrote = |row: &[Option<String>]| {
                let row: Values = fields.iter().zip(row).map(|(f, v)| (f.name.clone(), v.clone())).collect();
                fired.wrote(table, &key_match(schema, fields, &row))
            };
            match key {
                Some(key) => {
                    // A locking read asks for UPDATE, which a role that may
                    // only delete has not (`locked_then_read` locks for it).
                    let may_lock = event == Event::Update || state.principal.may_administer();
                    let gathered = if unlocked.is_some() {
                        read_fresh(database, state, &format!("{select} {where_clause}")).await?.map(|rows| (rows.types, rows.rows))
                    } else if may_lock && began.is_none() && !nested && names_one_row(where_clause.get("WHERE".len()..).unwrap_or(""), &key) {
                        // One row by its key: read as it is locked.
                        read_fresh(database, state, &format!("{select} {where_clause} FOR UPDATE")).await?.map(|rows| (rows.types, rows.rows))
                    } else {
                        Box::pin(locked_then_read(
                            database, state, &quoted, fields, &key, &target.qualifier, &from, &select, &where_clause, began.as_ref(), nested, &wrote,
                        ))
                        .await?
                    };
                    match gathered {
                        Ok((of, found)) => {
                            types = of;
                            rows.extend(found.into_iter().map(|row| (row, None)));
                        }
                        Err(e) if e == WRITTEN_BY_A_TRIGGER => {
                            let done = if event == Event::Delete { "deleted" } else { "updated" };
                            return Ok(Err(("27000".into(), e.replacen("updated", done, 1))));
                        }
                        Err(e) => return Ok(Err(failure(e))),
                    }
                }
                None => {
                    let search = format!("{select} {where_clause}");
                    let read = match &began {
                        Some(began) => {
                            let read = Box::pin(query_resolved(database, state, &search));
                            crate::core::rql::statement_snapshot::under(Some(began.clone()), read).await?
                        }
                        None if locked_by_values(schema) => {
                            // (A function that reads a table makes the search
                            // one of several, which no `FOR UPDATE` takes.)
                            let alone = !nested
                                && (event == Event::Update || state.principal.may_administer())
                                && crate::core::rql::functions::called_routines(database, &search).is_empty();
                            Box::pin(read_by_values(database, state, table, schema, fields, &search, alone)).await?
                        }
                        None => read_fresh(database, state, &search).await?,
                    };
                    let found = match read {
                        Ok(found) => {
                            types = found.types;
                            found.rows
                        }
                        Err(e) => return Ok(Err(failure(e))),
                    };
                    // Rows equal in every column are written together, and a
                    // row joined to several is written once.
                    // (Not those that are given different values.)
                    let told_by = if target.joined.is_none() { fields.len() + set.len() } else { fields.len() };
                    let mut at: std::collections::HashMap<Vec<Option<String>>, usize> = std::collections::HashMap::new();
                    for row in found {
                        let held: Vec<Option<String>> = row.iter().take(told_by).cloned().collect();
                        match at.get(&held) {
                            Some(&i) => {
                                if let Some(copies) = &mut rows[i].1 {
                                    *copies += 1;
                                }
                            }
                            None => {
                                at.insert(held, rows.len());
                                rows.push((row, target.joined.is_none().then_some(1)));
                            }
                        }
                    }
                    if told_by > fields.len() {
                        let mut first: std::collections::HashMap<&[Option<String>], usize> = std::collections::HashMap::new();
                        for (i, (row, _)) in rows.iter().enumerate() {
                            if let Some(before) = first.insert(row.get(..fields.len()).unwrap_or_default(), i) {
                                given_apart.extend([before, i]);
                            }
                        }
                    }
                }
            }
            let assigned = list.columns();
            // Equal rows that may become different ones are written one by one.
            // (So are those whose RETURNING sees each one written.)
            let returns_each = returned_as_caller || (returning_list.is_some() && fired.returns_as_it_goes());
            let apart_each = !each.is_empty()
                || !in_turn.is_empty()
                || condition.is_some()
                || !conditions.is_empty()
                || returns_each;
            let mut one_by_one: Vec<(&Vec<Option<String>>, Option<usize>, bool)> = Vec::with_capacity(rows.len());
            for (i, (row, copies)) in rows.iter().enumerate() {
                match copies.filter(|n| *n > 1 && apart_each) {
                    Some(n) => one_by_one.extend(std::iter::repeat_n((row, Some(1), true), n)),
                    None => one_by_one.push((row, *copies, given_apart.contains(&i))),
                }
            }
            for (row, copies, one_of) in one_by_one {
                let old: Values = fields.iter().zip(row.iter()).map(|(f, v)| (f.name.clone(), v.clone())).collect();
                // Another part of the `WITH` wrote it: that one's stands.
                if apart && fired.wrote(table, &key_match(schema, fields, &old)) {
                    continue;
                }
                if let Some(condition) = &condition {
                    match Box::pin(condition.value(database, state, with, &known_as, &old, fields, (&[][..], &[][..]), began.clone(), &mut Vec::new())).await? {
                        Ok((_, met)) if met.as_deref() == Some("t") => {}
                        Ok(_) => continue,
                        Err(e) => return Ok(Err(e)),
                    }
                }
                let mut new = (event == Event::Update).then(|| old.clone());
                if let Some(new) = &mut new {
                    let mut given = later_calls::RowsGiven::new();
                    for (i, (column, _)) in set.iter().enumerate() {
                        let (Some(f), at) = (field(fields, column), fields.len() + i) else { continue };
                        let (oid, value) = match each.iter().find(|own| own.column == *column) {
                            Some(own) => match Box::pin(own.value(database, state, with, &known_as, &old, fields, (&[][..], &[][..]), began.clone(), &mut given)).await? {
                                Ok(found) => found,
                                Err(e) => return Ok(Err(e)),
                            },
                            None => (types.get(at).copied().unwrap_or(0), row.get(at).cloned().flatten()),
                        };
                        let value = match as_assigned(database, state, f, oid, value).await? {
                            Ok(value) => value,
                            Err(e) => return Ok(Err(e)),
                        };
                        if let Some(cell) = new.iter_mut().find(|(n, _)| *n == f.name) {
                            cell.1 = value;
                        }
                    }
                }
                if let Some(new) = &mut new
                    && defaulted_then.is_empty()
                    && let Err(e) = Box::pin(set_defaults(database, state, schema, &list.defaulted, new)).await?
                {
                    return Ok(Err(e));
                }
                let beside = row.get(fields.len() + set.len()..).map(<[Option<String>]>::to_vec).unwrap_or_default();
                if let Err(e) = charge_rows(Some(&old), new.as_ref()) {
                    return Ok(Err(e));
                }
                let assigned = assigned.clone();
                work.push_back(RowWrite { event, old: Some(old), new, assigned, copies, fired: false, moved: None, beside, one_of });
            }
            // A join does not say how many equal rows there are, which those
            // that take the values of one another are written by.
            if event == Event::Update && !lockable && target.joined.is_some() && !schema.special.is_column_only() {
                let exchange = !row_triggers(Timing::Before, event).is_empty() || {
                    let there: std::collections::HashSet<&Values> = work.iter().filter_map(|w| w.old.as_ref()).collect();
                    work.iter().any(|w| w.new != w.old && w.new.as_ref().is_some_and(|new| there.contains(new)))
                };
                for row in work.iter_mut().filter(|_| exchange) {
                    let Some(old) = &row.old else { continue };
                    let count = format!("SELECT count(*) FROM {quoted} WHERE {}", key_match(schema, fields, old));
                    let read = Box::pin(query_resolved(database, state, &count));
                    let found = match &began {
                        Some(began) => crate::core::rql::statement_snapshot::under(Some(began.clone()), read).await?,
                        None => fresh(read).await?,
                    };
                    let found = match found {
                        Ok(found) => found.rows.into_iter().next().and_then(|row| row.into_iter().next()).flatten(),
                        Err(e) => return Ok(Err(failure(e))),
                    };
                    row.copies = found.and_then(|n| n.parse().ok()).filter(|n| *n > 0);
                }
            }
        }
    }

    let tx = state.current_tx();
    let read_in_list = ReadInReturning::of(database, with, returning_list.as_deref().unwrap_or_default(), tx).await;
    let mut count = 0u64;
    let mut described = false;
    let held = |row: &Values| -> Vec<Option<String>> { row.iter().map(|(_, v)| v.clone()).collect() };
    // Named by all its values, a row must not be given the values of one yet
    // to be written: the two would be one from then on. It is put off until
    // the other has been.
    let mut unwritten: std::collections::HashSet<Vec<Option<String>>> = if lockable || event != Event::Update {
        std::collections::HashSet::new()
    } else {
        work.iter().filter_map(|w| w.old.as_ref()).map(held).collect()
    };
    let mut put_off = 0usize;
    // The `AFTER` row triggers, which fire once the statement's rows are
    // written, and the fields they read a row by.
    let (after_rows, after_fields) = fired.for_rows(all, fields);
    // The actions of one row's keys wait for its triggers' turn.
    let hold_all = (!after_rows.is_empty() && (work.len() + proposed.left() > 1 || fired.has_many_writes())) || fired.holds();
    // Where the rows are kept that triggers read by a name, for each event.
    let changed: Vec<(Event, Option<transition_tables::SharedRows>)> =
        events.iter().map(|(event, _)| (*event, fired.changed(table, *event, all))).collect();
    // The rows an upsert has written, which it may not write again.
    // (Taken: a statement of a trigger's function is no piece of this one.)
    let mut pieces_upserted = state.pieces_upserted.take();
    let mut upserted: std::collections::HashSet<String> =
        pieces_upserted.as_mut().and_then(|pieces| pieces.remove(table)).unwrap_or_default();
    // How often the row a proposed one conflicts with was gone when looked for.
    let mut missed = 0usize;
    // How often in a row one was another when it was locked.
    let mut changed_since = 0usize;
    // `excluded` is the row with its defaults, as a trigger sees it.
    let seen_before = event == Event::Insert && (upsert.is_some() || !row_triggers(Timing::Before, event).is_empty());
    // The columns an INSERT names, without the defaults filled for a trigger.
    let mut insert_names: Vec<String> = Vec::new();
    loop {
        let next = match work.pop_front() {
            Some(next) => next,
            None => {
                if let Err(e) = Box::pin(proposed.read_next(database, state)).await? {
                    return Ok(Err(e));
                }
                let tuple = match proposed.next() {
                    Ok(Some(tuple)) => tuple,
                    Ok(None) => break,
                    Err(e) => return Ok(Err(e)),
                };
                let mut assigned: Vec<String> = tuple.iter().map(|(c, _)| c.clone()).collect();
                insert_names.clone_from(&assigned);
                // Every column, the ones written given, the rest NULL: filled
                // below for a BEFORE trigger, else by the engine as it stores
                // the row (a default, a serial).
                let mut new: Values = fields
                    .iter()
                    .map(|f| (f.name.clone(), tuple.iter().find(|(c, _)| c.eq_ignore_ascii_case(&f.name)).and_then(|(_, v)| v.clone())))
                    .collect();
                if seen_before
                    && let Err(e) =
                        Box::pin(fill_defaults(database, state, schema, fields, &mut new, &mut assigned, &mut constants)).await?
                {
                    return Ok(Err(e));
                }
                RowWrite { event, old: None, new: Some(new), assigned, copies: None, fired: false, moved: None, beside: Vec::new(), one_of: false }
            }
        };
        let RowWrite { mut event, old, mut new, assigned, mut copies, fired: before_ran, mut moved, beside: joined_row, mut one_of } = next;
        if !before_ran && let Some(was) = &old && (!conditions.is_empty() || unlocked.is_some()) {
            let (mut met, mut again_changed) = (true, false);
            // Joined to several rows and written for one of them, it is asked
            // of the others as it was, and not locked for them.
            let locks = unlocked.as_ref().filter(|_| !joined_written.contains(&key_match(schema, fields, was)));
            // (Before and after: what an acting function does to the row
            // itself is told from what another transaction did.)
            for judged in [false, true] {
                if judged {
                    for condition in &conditions {
                        let (joined, mut given) = ((beside.as_slice(), joined_row.as_slice()), Vec::new());
                        met = match Box::pin(condition.value(database, state, with, &known_as, was, fields, joined, None, &mut given)).await? {
                            Ok((_, answer)) => answer.as_deref() == Some("t"),
                            Err(e) => return Ok(Err(e)),
                        };
                        if !met {
                            break;
                        }
                    }
                }
                let Some(again) = locks.filter(|_| met && (judged || condition_acts)) else { continue };
                match Box::pin(again.lock(database, state, &quoted, schema, fields, was)).await? {
                    Ok(Again::Same) => {}
                    Ok(_) if judged && condition_acts => {
                        let done = if event == Event::Delete { "deleted" } else { "updated" };
                        return Ok(Err(("27000".into(), WRITTEN_BY_A_TRIGGER.replacen("updated", done, 1))));
                    }
                    Ok(Again::Gone) => met = false,
                    Ok(Again::Changed(types, rows)) => {
                        // It is judged again as it is now. (Once locked it does
                        // not change; what still does would be asked for ever.)
                        changed_since += 1;
                        if changed_since > SEARCH_ROUNDS {
                            return Ok(Err(("40001".into(), "could not serialize access due to concurrent update".into())));
                        }
                        again_changed = !rows.is_empty();
                        match Box::pin(again.writes(database, state, fields, event, &assigned, &types, rows)).await? {
                            Ok(rows) => rows.into_iter().rev().for_each(|row| work.push_front(row)),
                            Err(e) => return Ok(Err(e)),
                        }
                        met = false;
                    }
                    Err(e) => return Ok(Err(e)),
                }
                if !met {
                    break;
                }
            }
            if !again_changed {
                changed_since = 0;
            }
            if !met {
                unwritten.remove(&held(was));
                put_off = 0;
                continue;
            }
        }
        if !before_ran && event == Event::Update && let (Some(was), Some(new), Some((select, point, columns))) = (&old, &mut new, &set_then) {
            let one = if lockable { "" } else { " LIMIT 1" };
            let text = format!("{select} WHERE {}{one}", key_match_as(schema, fields, was, point));
            let read = Box::pin(query_resolved(database, state, &text));
            let found = match &began {
                Some(began) => crate::core::rql::statement_snapshot::under(Some(began.clone()), read).await?,
                None => fresh(read).await?,
            };
            let found = match found {
                Ok(found) => found,
                Err(e) => return Ok(Err(failure(e))),
            };
            let Some(given) = found.rows.first() else {
                return Ok(Err(("40001".into(), "could not serialize access due to concurrent update".into())));
            };
            if let Err(e) = give(database, state, fields, new, columns, &found.types, given).await? {
                return Ok(Err(e));
            }
        }
        if !before_ran && event == Event::Update && !defaulted_then.is_empty() && let Some(new) = &mut new
            && let Err(e) = Box::pin(set_defaults(database, state, schema, &defaulted_then, new)).await?
        {
            return Ok(Err(e));
        }
        if !before_ran && event == Event::Update && let (Some(old), Some(new)) = (&old, &mut new) {
            let mut given = later_calls::RowsGiven::new();
            for own in &in_turn {
                let Some(f) = field(fields, &own.column) else { continue };
                let (oid, value) = match Box::pin(own.value(database, state, with, &known_as, old, fields, (beside.as_slice(), joined_row.as_slice()), None, &mut given)).await? {
                    Ok(found) => found,
                    Err(e) => return Ok(Err(e)),
                };
                let value = match as_assigned(database, state, f, oid, value).await? {
                    Ok(value) => value,
                    Err(e) => return Ok(Err(e)),
                };
                if let Some(cell) = new.iter_mut().find(|(n, _)| *n == f.name) {
                    cell.1 = value;
                }
            }
        }
        // Joined to several rows, it is written for the first.
        if !before_ran
            && unlocked.is_some()
            && let Some(was) = &old
            && !joined_written.insert(key_match(schema, fields, was))
        {
            continue;
        }
        // Moved, and not taken where it was to go.
        let mut out_of_table = false;
        // BEFORE row triggers, in name order, each over the last one's NEW;
        // for each of several equal rows.
        if !before_ran {
            let before = row_triggers(Timing::Before, event);
            let mut made: Option<Option<Option<Values>>> = None;
            let mut others: Vec<Option<Option<Values>>> = Vec::new();
            let mut differ = false;
            let mut times = if before.is_empty() { 0 } else { copies.unwrap_or(1) };
            for _ in 0..times {
                let row = match Box::pin(fire_before(database, state, &before, event, &assigned, fields, new.clone(), old.as_ref())).await? {
                    Ok(row) => row,
                    Err(e) => return Ok(Err(e)),
                };
                differ |= made.as_ref().is_some_and(|first| *first != row);
                if differ && moves.is_some() {
                    return Ok(Err((
                        "0A000".into(),
                        format!("table \"{table}\" needs a primary key for its triggers to change rows that hold the same values differently"),
                    )));
                }
                match made {
                    None => made = Some(row),
                    Some(_) => others.push(row),
                }
            }
            // Each is written by itself, behind this one.
            if differ {
                (times, copies, one_of) = (1, Some(1), true);
                for row in others.into_iter().rev() {
                    match row {
                        Some(new) => work.push_front(RowWrite {
                            event,
                            old: old.clone(),
                            new,
                            assigned: assigned.clone(),
                            copies,
                            fired: true,
                            moved: None,
                            beside: joined_row.clone(),
                            one_of,
                        }),
                        None => fired.leave_out(1),
                    }
                }
            }
            match made {
                None => {}
                Some(Some(row)) => new = row,
                Some(None) => {
                    fired.leave_out(times);
                    if let Some(old) = &old {
                        unwritten.remove(&held(old));
                    }
                    put_off = 0;
                    continue;
                }
            }
            if let (Some(moves), Some(was), Some(now)) = (&mut moves, &old, &mut new) {
                let times = copies.unwrap_or(1);
                match Box::pin(moves.ask(database, state, was, now, &assigned, times)).await? {
                    Ok(moved_rows::Goes::Stays) => {}
                    Ok(moved_rows::Goes::To(to)) => moved = Some(to),
                    Ok(moved_rows::Goes::Kept) => {
                        fired.leave_out(times);
                        unwritten.remove(&held(was));
                        put_off = 0;
                        continue;
                    }
                    Ok(moved_rows::Goes::Out) => {
                        fired.leave_out(times);
                        unwritten.remove(&held(was));
                        out_of_table = true;
                    }
                    Err(e) => return Ok(Err(e)),
                }
            }
            if out_of_table {
                (event, new) = (Event::Delete, None);
            }
        }
        // So many of the rows equal to it are written, whichever they are, and
        // none waits for another. (Not where a foreign key may name one of
        // them, by a key that holds no NULL: its action is part of the write.)
        let null = |column: &str| old.iter().flatten().any(|(name, value)| value.is_none() && name.eq_ignore_ascii_case(column));
        let unnamed = one_of
            || (schema.unique_keys.iter().all(|k| k.is_deleted || k.columns.iter().any(|c| null(c)))
                && fields.iter().all(|f| !f.is_unique || null(&f.name)));
        let limited = copies.filter(|_| !lockable && unnamed);
        if limited.is_some() && let Some(was) = &old && !unwritten.is_empty() {
            unwritten.remove(&held(was));
        }
        if !lockable && limited.is_none() && event == Event::Update && let (Some(was), Some(now)) = (&old, &new) {
            let was = held(was);
            unwritten.remove(&was);
            let now = held(now);
            if now != was && unwritten.contains(&now) {
                put_off += 1;
                if put_off > work.len() {
                    return Ok(Err((
                        "0A000".into(),
                        format!("table \"{table}\" needs a primary key for its triggers or row-level security to exchange the values of its rows"),
                    )));
                }
                unwritten.insert(was);
                work.push_back(RowWrite { event, old, new, assigned, copies, fired: true, moved, beside: joined_row, one_of });
                continue;
            }
            put_off = 0;
        }
        let named = |old: &Values| key_match(schema, fields, old);
        // A proposed row is held to the `INSERT` policies whether or not it
        // conflicts, before a conflict is looked for: what is there is not
        // told by which of the two errors comes.
        if event == Event::Insert && upsert.is_some() && let (Some(checks), Some(new)) = (rls_check, &new) {
            let whole = Box::pin(trigger_upsert::with_generated(database, state, schema, fields, new.clone(), &checks.new));
            let whole = match whole.await? {
                Ok(whole) => whole,
                Err(e) => return Ok(Err(e)),
            };
            match Box::pin(row_passes(database, state, table, fields, &whole, &checks.new, began.as_ref(), true)).await? {
                Ok(true) => {}
                Ok(false) => {
                    let policy = Box::pin(refused_by(database, state, table, fields, &whole, &checks.new_steps, began.as_ref(), true)).await?;
                    return Ok(Err(violates(checks.named(), policy)));
                }
                Err(e) => return Ok(Err(e)),
            }
        }
        // The write, with this table's triggers held off.
        let write = match (event, &old, &new) {
            (Event::Insert, _, Some(new)) => {
                // The columns the statement or a default gave, or a trigger
                // set; the rest are the engine's to fill, a generated one
                // whatever a trigger made of it, as in PostgreSQL.
                let given: Vec<&(String, Option<String>)> = new
                    .iter()
                    .filter(|(c, v)| {
                        !is_generated(schema, c) && (assigned.iter().any(|a| a.eq_ignore_ascii_case(c)) || v.is_some())
                    })
                    .collect();
                // An identity's value is the sequence's own by now, or was
                // let through by the client's OVERRIDING (`insert_rows`).
                let overriding =
                    if given.iter().any(|(c, _)| is_always_identity(schema, c)) { " OVERRIDING SYSTEM VALUE" } else { "" };
                let conflict = upsert.as_ref().map_or("", |u| u.clause.as_str());
                if given.is_empty() {
                    format!("INSERT INTO {quoted} DEFAULT VALUES{conflict} RETURNING *")
                } else {
                    format!(
                        "INSERT INTO {quoted} ({}){overriding} VALUES ({}){conflict} RETURNING *",
                        given.iter().map(|(c, _)| quote_ident(c)).collect::<Vec<_>>().join(", "),
                        given.iter().map(|(c, v)| literal(v, field(fields, c).and_then(cast_of))).collect::<Vec<_>>().join(", ")
                    )
                }
            }
            (Event::Update, Some(old), Some(new)) => {
                // A foreign key is asked of a value that changes: a row that
                // references nothing may be written with the one it has, as
                // when a trigger puts back what the key's action set.
                let references = |c: &String| {
                    schema.foreign_keys.iter().any(|k| k.columns.iter().any(|of| of.eq_ignore_ascii_case(c)))
                };
                let mut changed: Vec<String> = new
                    .iter()
                    .zip(old.iter())
                    // A generated column is the engine's to compute: what a
                    // trigger assigned to it counts for nothing.
                    .filter(|((c, n), (_, o))| {
                        if is_generated(schema, c) {
                            by_word.iter().any(|w| w == c)
                        } else {
                            n != o || (assigned.iter().any(|a| a.eq_ignore_ascii_case(c)) && (!references(c) || by_word.contains(c)))
                        }
                    })
                    .map(|((c, v), (_, o))| {
                        if (v == o || is_generated(schema, c)) && by_word.iter().any(|w| w == c) {
                            format!("{} = DEFAULT", quote_ident(c))
                        } else {
                            format!("{} = {}", quote_ident(c), literal(v, field(fields, c).and_then(cast_of)))
                        }
                    })
                    .collect();
                if changed.is_empty() && assigned.iter().any(&references) {
                    // Written all the same, by a column that is no key's.
                    let key = key_columns(schema).unwrap_or_default();
                    changed.extend(
                        new.iter()
                            .find(|(c, _)| !is_generated(schema, c) && !is_always_identity(schema, c) && !references(c) && !key.contains(c))
                            .map(|(c, v)| format!("{} = {}", quote_ident(c), literal(v, field(fields, c).and_then(cast_of)))),
                    );
                }
                if changed.is_empty() {
                    format!("SELECT * FROM {quoted} WHERE {}", named(old))
                } else {
                    format!("UPDATE {quoted} SET {} WHERE {} RETURNING *", changed.join(", "), named(old))
                }
            }
            (Event::Delete, Some(old), _) => format!("DELETE FROM {quoted} WHERE {} RETURNING *", named(old)),
            _ => continue,
        };
        state.triggers_suppressed.push(table.to_string());
        let run = fresh(Box::pin(query_resolved(database, state, &write)));
        let run = Box::pin(async move {
            match limited {
                Some(rows) => crate::core::row::table::at_most(rows as u64, run).await,
                None => run.await,
            }
        });
        let (written, actions) = fired.writing(table, triggers::holding(hold_all, run)).await;
        state.triggers_suppressed.pop();
        let mut stored = match written? {
            Ok(rows) => rows,
            Err(e) => {
                // An upsert moves no row to another partition.
                if event == Event::Update
                    && upsert.is_some()
                    && e.starts_with(crate::core::rql::declared_partitions::outside_its_partition(table).as_str())
                {
                    return Ok(Err(failure(crate::core::rql::executor::CONFLICT_MOVE_REFUSAL.to_string())));
                }
                let e = match (&moves, moved) {
                    (Some(moves), Some(to)) => moves.told(database, state, to, failure(e)),
                    _ => failure(e),
                };
                // An upsert's new row was asked for above.
                if let (Some(checks), Some(new)) = (rls_check.filter(|_| event != Event::Insert || upsert.is_none()), &new)
                    && let Some(policy) =
                        Box::pin(policy_is_first(database, state, table, schema, fields, new, &assigned, checks, event, &e)).await?
                {
                    return Ok(Err(violates(checks.named(), policy)));
                }
                return Ok(Err(e));
            }
        };
        // Not inserted: it conflicts, and `DO UPDATE` writes the row there.
        if event == Event::Insert && stored.rows.is_empty() && let (Some(upsert), Some(new)) = (&upsert, &new) {
            let Some(update) = &upsert.update else { continue };
            let proposed = match Box::pin(update.proposed(database, state, schema, fields, new.clone())).await? {
                Ok(proposed) => proposed,
                Err(e) => return Ok(Err(e)),
            };
            let old = match Box::pin(update.conflicting(database, state, &quoted, schema, fields, &proposed)).await? {
                Ok(Some(old)) => old,
                Ok(None) => {
                    // Deleted, or given another key, since: inserted again.
                    missed += 1;
                    if missed > SEARCH_ROUNDS {
                        return Ok(Err(("40001".into(), "could not serialize access due to concurrent update".into())));
                    }
                    work.push_front(RowWrite {
                        event,
                        old: None,
                        new: Some(new.clone()),
                        assigned,
                        copies: None,
                        fired: true,
                        moved: None,
                        beside: Vec::new(),
                        one_of: false,
                    });
                    continue;
                }
                Err(e) => return Ok(Err(e)),
            };
            missed = 0;
            let named = key_match(schema, fields, &old);
            // One written by another part of the `WITH` too.
            let again = upserted.contains(&named)
                || (apart && fired.wrote(table, &named))
                || match fired.now_without() {
                    None => false,
                    Some(without) => {
                        let columns = fields.iter().map(|f| quote_ident(&f.name)).collect::<Vec<_>>().join(", ");
                        let asked = format!("SELECT {columns} FROM {quoted} WHERE {named}");
                        let asked = Box::pin(query_resolved(database, state, &asked));
                        match crate::core::rql::statement_snapshot::under(Some(without), asked).await? {
                            Ok(rows) => rows.rows.first() != Some(&held(&old)),
                            Err(e) => return Ok(Err(failure(e))),
                        }
                    }
                };
            if again {
                return Ok(Err(("21000".into(), "ON CONFLICT DO UPDATE command cannot affect row a second time".into())));
            }
            // Before the clause reads a value of the row: an error of its
            // `WHERE` or `SET` would tell one.
            if let Some(checks) = rls_check.and_then(|checks| checks.conflict.as_ref()) {
                match Box::pin(row_passes(database, state, table, fields, &old, &checks.there, began.as_ref(), false)).await? {
                    Ok(true) => {}
                    Ok(false) => {
                        let steps = &checks.there_steps;
                        let policy = Box::pin(refused_by(database, state, table, fields, &old, steps, began.as_ref(), false)).await?;
                        let policy = policy_named(policy);
                        let named = rls_check.map_or(table, RowChecks::named);
                        let message = format!("new row violates row-level security policy{policy} (USING expression) for table \"{named}\"");
                        return Ok(Err(("42501".into(), message)));
                    }
                    Err(e) => return Ok(Err(e)),
                }
            }
            for held in rls_check.map(|checks| checks.shown.as_slice()).unwrap_or_default() {
                match Box::pin(row_passes(database, state, &held.label, fields, &old, &held.condition, began.as_ref(), false)).await? {
                    Ok(true) => {}
                    Ok(false) => {
                        let message = format!("conflicting row is not visible through view \"{}\"", held.view);
                        return Ok(Err(("55000".into(), message)));
                    }
                    Err(e) => return Ok(Err(e)),
                }
            }
            let from = if began.is_some() {
                let one = |(c, v): &(String, Option<String>)| format!("{} AS {}", literal(v, field(fields, c).and_then(read_cast_of)), quote_ident(c));
                format!("(SELECT {}) AS {}", old.iter().map(one).collect::<Vec<_>>().join(", "), quote_ident(&known_as))
            } else if known_as == table {
                quoted.clone()
            } else {
                format!("{quoted} AS {}", quote_ident(&known_as))
            };
            match Box::pin(update.updated(database, state, &from, schema, fields, with, &known_as, &proposed, &old, began.clone())).await? {
                Ok(Some(new)) => work.push_front(RowWrite {
                    event: Event::Update,
                    old: Some(old),
                    new: Some(new),
                    assigned: update.list.columns(),
                    copies: (!lockable).then_some(1),
                    fired: false,
                    moved: None,
                    beside: Vec::new(),
                    one_of: false,
                }),
                Ok(None) => {}
                Err(e) => return Ok(Err(e)),
            }
            continue;
        }
        // (What nothing is written of is only read.)
        if let Some(rows) = limited {
            stored.rows.truncate(rows);
        }
        // Without a lock, the row may have changed since it was read, or
        // another have come to hold the same values.
        if !lockable && event != Event::Insert && copies.map_or(stored.rows.is_empty(), |copies| stored.rows.len() != copies) {
            return Ok(Err(("40001".into(), "could not serialize access due to concurrent update".into())));
        }
        // The foreign keys' actions on tables with triggers for them, before
        // this row's AFTER triggers, as PostgreSQL's come first by name. Those
        // of a row that moves are the parent's, after the partitions' own.
        let mut actions = Some(actions);
        if moved.is_none()
            && let Some(actions) = actions.take()
        {
            fired.act(actions);
        }
        if apart && !stored.rows.is_empty() && let Some(old) = &old {
            fired.wrote_row(table, key_match(schema, fields, old));
        }
        for row in stored.rows {
            if out_of_table {
                if let (Some(moves), Some(old)) = (&moves, &old)
                    && let Err(e) = Box::pin(moves.tell(database, state, fired, None, old, None)).await?
                {
                    return Ok(Err(e));
                }
                continue;
            }
            count += 1;
            // A column is told to a client with the space its name has; here
            // it goes by the name the table keeps.
            let kept = |name: &String| {
                fields
                    .iter()
                    .find(|f| f.name == *name)
                    .or_else(|| fields.iter().find(|f| crate::core::sql_scan::shown_spaces(&f.name) == name.as_str()))
                    .map_or_else(|| name.clone(), |f| f.name.clone())
            };
            let after: Values = stored.names.iter().map(kept).zip(row.into_iter()).collect();
            if upsert.as_ref().is_some_and(|u| u.update.is_some()) {
                upserted.insert(key_match(schema, fields, &after));
            }
            if apart && event != Event::Delete && key_columns(schema).is_some() {
                fired.wrote_row(table, key_match(schema, fields, &after));
            }
            // Row-level security: the row as stored, defaults filled.
            if let Some(checks) = rls_check {
                // The row an `ON CONFLICT` changed, as an `UPDATE`'s.
                let (check, steps) = match &checks.conflict {
                    Some(conflict) if event == Event::Update => (&conflict.updated, &conflict.updated_steps),
                    _ => (&checks.new, &checks.new_steps),
                };
                match Box::pin(row_passes(database, state, table, fields, &after, check, began.as_ref(), false)).await? {
                    Ok(true) => {}
                    Ok(false) => {
                        let policy = Box::pin(refused_by(database, state, table, fields, &after, steps, began.as_ref(), false)).await?;
                        return Ok(Err(violates(checks.named(), policy)));
                    }
                    Err(e) => return Ok(Err(e)),
                }
                for held in checks.views.iter().filter(|_| event != Event::Delete) {
                    match Box::pin(row_passes(database, state, &held.label, fields, &after, &held.condition, began.as_ref(), false)).await? {
                        Ok(true) => {}
                        Ok(false) => {
                            let message = format!("new row violates check option for view \"{}\"", held.view);
                            state.failing_row = Some(Box::new(crate::core::rql::failing_row::FailingRow {
                                message: message.clone(),
                                table: table.to_string(),
                                columns: after.clone(),
                                written: if event == Event::Insert { insert_names.clone() } else { assigned.clone() },
                            }));
                            return Ok(Err(("44000".into(), message)));
                        }
                        Err(e) => return Ok(Err(e)),
                    }
                }
            }
            let (after_new, after_old) = match event {
                Event::Delete => (None, Some(after.clone())),
                _ => (Some(after.clone()), old.clone()),
            };
            let changed = changed.iter().find(|(of, _)| *of == event).and_then(|(_, rows)| rows.as_ref());
            if let Some(changed) = changed
                && let Err(e) = changed.lock().add(database, after_old.as_ref(), after_new.as_ref())
            {
                return Ok(Err(e));
            }
            let mut firing = Vec::new();
            if let (Some(moves), Some(to), Some(old)) = (&moves, moved, &old)
                && let Err(e) = Box::pin(moves.tell(database, state, fired, Some(to), old, after_new.as_ref())).await?
            {
                return Ok(Err(e));
            }
            for trigger in after_rows.iter().filter(|t| moved.is_none() && t.0.events.contains(&event)) {
                match Box::pin(applies(database, state, &trigger.0, event, &assigned, fields, after_new.as_ref(), after_old.as_ref())).await? {
                    Ok(true) => firing.push(trigger.clone()),
                    Ok(false) => {}
                    Err(e) => return Ok(Err(e)),
                }
            }
            if !firing.is_empty() {
                if let Err(e) = fired.row(database, firing, event, &after_fields, after_new.as_ref(), after_old.as_ref(), changed) {
                    return Ok(Err(e));
                }
            }
            // The statement's own RETURNING, computed over the stored row.
            if let Some(list) = &returning_list {
                let row = ReturningRow { target: &known_as, event, old: after_old.as_ref(), new: after_new.as_ref(), beside: &beside };
                // `xmax`, zero in an inserted row (`sql_scan::upsert_xmax`).
                let list = match upsert.is_some() && event == Event::Update {
                    true => {
                        let own = format!("CAST('{}' AS bigint)", state.current_tx().unwrap_or(1).max(1));
                        list.replace(crate::core::sql_scan::INSERTED_XMAX, &own)
                    }
                    false => list.clone(),
                };
                let projected = match project(&read_in_list, &list, &row, fields) {
                    Ok(text) => text,
                    Err(e) => return Ok(Err(e)),
                };
                let text = format!("{with}SELECT {projected}{}", beside_row(&beside, &joined_row));
                let read = Box::pin(async {
                    match returned_as_caller {
                        true => query_resolved_as_caller(database, state, &text, result_formats).await,
                        false => query_resolved_in(database, state, &text, result_formats).await,
                    }
                });
                let rows = match under_or_now(fired.returns_under(), read).await? {
                    Ok(rows) => rows,
                    Err(e) => return Ok(Err(failure(e))),
                };
                let description = rows.description.as_ref().filter(|_| !described && !omit_description);
                described = true;
                for message in description.into_iter().chain(&rows.data) {
                    if let Err(e) = out.put(message) {
                        return Ok(Err(failure(e)));
                    }
                }
            }
        }
        if let Some(actions) = actions {
            fired.act(actions);
        }
    }
    done();
    if let Some(list) = &returning_list
        && !described
    {
        // No row: the description is still owed, and a list that names what
        // is not there is still refused. Computed over no row.
        let projected = match project(&read_in_list, list, &ReturningRow { target: &known_as, event, old: None, new: None, beside: &beside }, fields) {
            Ok(text) => text,
            Err(e) => return Ok(Err(e)),
        };
        if !omit_description {
            let text = format!("{with}SELECT {projected}{} WHERE FALSE", beside_row(&beside, &[]));
            let rows = match returned_as_caller {
                true => Box::pin(query_resolved_as_caller(database, state, &text, result_formats)).await?,
                false => Box::pin(query_resolved_in(database, state, &text, result_formats)).await?,
            };
            if let Ok(rows) = rows {
                if let Some(description) = rows.description
                    && let Err(e) = out.put(&description)
                {
                    return Ok(Err(failure(e)));
                }
            }
        }
    }
    if let Some(mut pieces) = pieces_upserted {
        pieces.insert(table.to_string(), upserted);
        state.pieces_upserted = Some(pieces);
    }
    Ok(Ok(match event {
        Event::Insert => format!("INSERT 0 {count}"),
        Event::Update => format!("UPDATE {count}"),
        Event::Delete => format!("DELETE {count}"),
        Event::Truncate => "TRUNCATE TABLE".to_string(),
    }))
}

/// What an `UPDATE` or `DELETE` run on one partition after another does once
/// all of its rows are written: the `AFTER` triggers and the foreign keys'
/// actions of every one of them.
pub(super) struct OverPartitions(trigger_whole::StatementTriggers);

impl OverPartitions {
    pub(super) fn new() -> OverPartitions {
        OverPartitions(trigger_whole::StatementTriggers::of_partitions())
    }

    /// Runs `writes`, the partitions' statements.
    pub(super) fn within<F: std::future::Future>(&self, writes: F) -> impl std::future::Future<Output = F::Output> + use<F> {
        self.0.within(writes)
    }

    /// (No `async fn`: its future runs statements, which may end here again,
    /// and is told to be `Send` outside the ones that await it.)
    pub(super) fn end<'a>(
        &'a self,
        database: &'a Arc<Database>,
        state: &'a mut SessionState,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = io::Result<Result<(), Failure>>> + Send + 'a>> {
        Box::pin(self.0.end(database, state))
    }
}

/// Does what the foreign keys of a write held back, with the triggers of the
/// tables it is done to: at the end of the statement this is a part of.
pub(super) async fn act_on_held(
    database: &Arc<Database>,
    state: &mut SessionState,
    held: Vec<crate::core::rql::triggers::HeldAction>,
) -> io::Result<Result<(), Failure>> {
    let fired = trigger_whole::StatementTriggers::of_statement();
    fired.act(held);
    fired.end(database, state).await
}

/// The policies' condition ([`RowChecks::new`]) of a table that has none, whose
/// rows only the views they are written through ask something of.
pub(super) const UNHELD: &str = crate::core::rql::held_rows::UNHELD;

/// The refusal of a row the policies of `table` do not let be stored, for the
/// restrictive one `policy` or for want of a permissive one.
fn violates(table: &str, policy: Option<String>) -> Failure {
    ("42501".into(), format!("new row violates row-level security policy{} for table \"{table}\"", policy_named(policy)))
}

/// A policy's name where a refusal has it.
pub(super) fn policy_named(policy: Option<String>) -> String {
    policy.map_or_else(String::new, |policy| format!(" \"{policy}\""))
}

/// Of the conditions `steps` of `table`'s policies, that refuse `row`
/// together, the policy of the first to do so, if it has a name.
#[allow(clippy::too_many_arguments)]
pub(super) async fn refused_by(
    database: &Arc<Database>,
    state: &mut SessionState,
    table: &str,
    fields: &[crate::core::row::schema::SchemaField],
    row: &Values,
    steps: &[crate::core::rql::policies::Step],
    began: Option<&crate::core::mvcc::Visibility>,
    proposed: bool,
) -> io::Result<Option<String>> {
    for (policy, condition) in steps {
        match Box::pin(row_passes(database, state, table, fields, row, condition, began, proposed)).await? {
            Ok(true) => {}
            Ok(false) => return Ok(policy.clone()),
            // (The row is refused all the same, without a name.)
            Err(_) => return Ok(None),
        }
    }
    Ok(None)
}

/// Whether the policies refuse the row `new` too, whose write failed with
/// `error`, and the one that does if it is named: PostgreSQL asks them before a
/// constraint of the table, and so reports them. Only a write that failed pays
/// for it.
#[allow(clippy::too_many_arguments)]
async fn policy_is_first(
    database: &Arc<Database>,
    state: &mut SessionState,
    table: &str,
    schema: &crate::core::row::schema::TableSchema,
    fields: &[crate::core::row::schema::SchemaField],
    new: &Values,
    assigned: &[String],
    checks: &RowChecks,
    event: Event,
    error: &Failure,
) -> io::Result<Option<Option<String>>> {
    let (code, message) = error;
    if checks.new == UNHELD && checks.conflict.is_none() {
        return Ok(None);
    }
    // A domain's or an enum's constraint is the value's own, asked before.
    let of_the_table = match code.as_str() {
        "23505" | "23503" | "23P01" => true,
        "23514" => {
            crate::core::rql::domains::violation(message).is_none() && crate::core::rql::user_types::violation(message).is_none()
        }
        "23502" => {
            let tx = state.current_tx();
            Box::pin(crate::core::rql::domains::null_violation(database, message, "", tx)).await.is_none()
        }
        _ => false,
    };
    let Some(transaction) = state.transaction.as_mut().filter(|_| of_the_table) else { return Ok(None) };
    // Asked beside the transaction that ended at the error, its locks with
    // it. Under a savepoint it goes on, and is asked in it: a query beside it
    // could wait for it. Either is put back whatever ends this. The failure
    // too: it is not that of the statements run here, which were each taken
    // for a failed one.
    struct Beside<'a> {
        state: &'a mut SessionState,
        ended: Option<super::SessionTransaction>,
        failed: bool,
        statement: (bool, Option<String>, Option<String>),
    }
    impl Drop for Beside<'_> {
        fn drop(&mut self) {
            if let Some(ended) = self.ended.take() {
                self.state.transaction = Some(ended);
            } else if let Some(transaction) = self.state.transaction.as_mut() {
                transaction.failed = self.failed;
            }
            (self.state.statement_failed, self.state.statement_error, self.state.statement_sqlstate) = std::mem::take(&mut self.statement);
        }
    }
    let failed = std::mem::replace(&mut transaction.failed, false);
    let ended = if transaction.aborted {
        transaction.failed = failed;
        state.transaction.take()
    } else {
        None
    };
    let statement = (std::mem::take(&mut state.statement_failed), state.statement_error.take(), state.statement_sqlstate.take());
    let beside = Beside { state, ended, failed, statement };
    let mut row = new.clone();
    if event == Event::Insert {
        let (mut given, mut constants) = (assigned.to_vec(), std::collections::HashMap::new());
        let filled = Box::pin(fill_defaults(database, &mut *beside.state, schema, fields, &mut row, &mut given, &mut constants));
        if filled.await?.is_err() {
            return Ok(None);
        }
    }
    let (check, steps) = match &checks.conflict {
        Some(conflict) if event == Event::Update => (&conflict.updated, &conflict.updated_steps),
        _ => (&checks.new, &checks.new_steps),
    };
    let Ok(row) = Box::pin(trigger_upsert::with_generated(database, &mut *beside.state, schema, fields, row, check)).await? else {
        return Ok(None);
    };
    // One that cannot be worked out here leaves the error there was.
    if !matches!(Box::pin(row_passes(database, &mut *beside.state, table, fields, &row, check, None, true)).await?, Ok(false)) {
        return Ok(None);
    }
    Ok(Some(Box::pin(refused_by(database, &mut *beside.state, table, fields, &row, steps, None, true)).await?))
}

/// Whether the condition `check` of `table`'s policies is true of the row
/// `row`: one it gives NULL for is not let through. A part of a `WITH` reads
/// under `began`; `proposed` says the row was not stored, whose numbers are
/// read as the columns would store them.
#[allow(clippy::too_many_arguments)]
pub(super) async fn row_passes(
    database: &Arc<Database>,
    state: &mut SessionState,
    table: &str,
    fields: &[crate::core::row::schema::SchemaField],
    row: &Values,
    check: &str,
    began: Option<&crate::core::mvcc::Visibility>,
    proposed: bool,
) -> io::Result<Result<bool, Failure>> {
    if check == UNHELD {
        return Ok(Ok(true));
    }
    // A SELECT's columns, not those of a `VALUES`, which gives a boolean NULL
    // no type (`x = 1 OR b` was refused).
    let one = |(c, v): &(String, Option<String>)| {
        let value = match field(fields, c) {
            Some(f) if proposed => trigger_upsert::stored(f, v),
            f => literal(v, f.and_then(read_cast_of)),
        };
        format!("{value} AS {}", quote_ident(c))
    };
    let values = row.iter().map(one).collect::<Vec<_>>().join(", ");
    let probe = format!("SELECT ({check}) IS TRUE FROM (SELECT {values}) AS {}", quote_ident(table));
    let read = Box::pin(query_resolved(database, state, &probe));
    let read = match began {
        Some(began) => crate::core::rql::statement_snapshot::under(Some(began.clone()), read).await?,
        None => fresh(read).await?,
    };
    Ok(match read {
        Ok(rows) => {
            let passed = rows.rows.first().and_then(|r| r.first()).cloned().flatten();
            Ok(passed.is_some_and(|v| matches!(v.as_str(), "t" | "true" | "TRUE")))
        }
        Err(e) => Err(failure(e)),
    })
}

/// `fut`, one of the statements a row-at-a-time write is made of, reading
/// under a snapshot of its own. An `UPDATE` fed by a derived table runs under
/// one the wire took for all of it (`statement_snapshot::write_scope`):
/// what committed while a row's lock was waited for is not in it.
async fn fresh<F: std::future::Future>(fut: F) -> F::Output {
    use crate::core::rql::statement_snapshot as snapshot;
    if snapshot::in_scope() { snapshot::scope(fut).await } else { fut.await }
}

/// `fut`, a read of a `RETURNING` list: under `began`, or as of now where the
/// list is to see what is written by then, whatever snapshot the statement
/// itself reads under.
async fn under_or_now<F: std::future::Future>(began: Option<crate::core::mvcc::Visibility>, fut: F) -> F::Output {
    match began {
        Some(_) => crate::core::rql::statement_snapshot::under(began, fut).await,
        // (Nor under the one the write's other partitions are returned as of.)
        None => returning_as_of(None, fresh(fut)).await,
    }
}

/// [`query`] of a `SELECT` as a client's statement is read: under one new
/// snapshot, its subqueries and its rows alike. One that locks rows scans
/// again under later ones (`execute_query_rows`), which it does by itself
/// outside any scope and inside a write's.
async fn read_fresh(database: &Arc<Database>, state: &mut SessionState, sql: &str) -> io::Result<Result<Rows, String>> {
    use crate::core::rql::statement_snapshot as snapshot;
    if snapshot::is_read_only(sql) {
        snapshot::scope(Box::pin(query_resolved(database, state, sql))).await
    } else if snapshot::in_scope() {
        snapshot::write_scope(Box::pin(query_resolved(database, state, sql))).await
    } else {
        query_resolved(database, state, sql).await
    }
}

/// [`read_fresh`] for a query the client's text is in still, whose tables no
/// policy was put on yet: held to the session's role.
async fn read_fresh_as_caller(database: &Arc<Database>, state: &mut SessionState, sql: &str) -> io::Result<Result<Rows, String>> {
    use crate::core::rql::statement_snapshot as snapshot;
    if snapshot::is_read_only(sql) {
        snapshot::scope(Box::pin(query_resolved_as_caller(database, state, sql, &[]))).await
    } else if snapshot::in_scope() {
        snapshot::write_scope(Box::pin(query_resolved_as_caller(database, state, sql, &[]))).await
    } else {
        query_resolved_as_caller(database, state, sql, &[]).await
    }
}

/// What the `BEFORE` row triggers `before` make of one row: its NEW, or
/// `None` when one of them skips it.
#[allow(clippy::too_many_arguments)]
async fn fire_before(
    database: &Arc<Database>,
    state: &mut SessionState,
    before: &[&(TriggerDef, PlBlock)],
    event: Event,
    assigned: &[String],
    fields: &[crate::core::row::schema::SchemaField],
    mut new: Option<Values>,
    old: Option<&Values>,
) -> io::Result<Result<Option<Option<Values>>, Failure>> {
    for (trigger, block) in before {
        match Box::pin(applies(database, state, trigger, event, assigned, fields, new.as_ref(), old)).await? {
            Ok(true) => {}
            Ok(false) => continue,
            Err(e) => return Ok(Err(e)),
        }
        let input = if event == Event::Delete { None } else { new.clone() };
        match fresh(Box::pin(fire_one(database, state, trigger, block, event, fields, input, old.cloned(), Vec::new()))).await? {
            Ok(Some(row)) => {
                if event != Event::Delete {
                    new = Some(row);
                }
            }
            Ok(None) => return Ok(Ok(None)),
            Err(e) => return Ok(Err(e)),
        }
    }
    Ok(Ok(Some(new)))
}

/// Whether `column` is `GENERATED ALWAYS AS (…) STORED`.
fn is_generated(schema: &crate::core::row::schema::TableSchema, column: &str) -> bool {
    crate::core::rql::generated::expression_for(column, &schema.generated).is_some()
}

/// Whether `column` is `GENERATED ALWAYS AS IDENTITY`.
fn is_always_identity(schema: &crate::core::row::schema::TableSchema, column: &str) -> bool {
    use crate::core::rql::column_default::{IdentityKind, identity_of};
    identity_of(column, &schema.defaults) == Some(IdentityKind::Always)
}

/// The expression whose value column `f` takes by default: what an INSERT
/// that leaves it out stores (`column_default::value_for_row`, which takes
/// the sequence's next number), else NULL. A default that fails is the
/// statement's error.
async fn default_value(
    database: &Arc<Database>,
    tx: Option<crate::core::mvcc::transaction::TxId>,
    schema: &crate::core::row::schema::TableSchema,
    f: &crate::core::row::schema::SchemaField,
) -> Result<String, String> {
    use crate::core::db_type::DbType;
    let declared = schema
        .defaults
        .iter()
        .find(|d| !d.is_deleted && d.column.eq_ignore_ascii_case(&f.name) && !d.expression.trim().is_empty());
    let text = match declared {
        None => "NULL".to_string(),
        Some(d) => {
            // The counter of a `SERIAL` is in memory: after a restart it is
            // raised above the rows there first, as the engine's own insert
            // does, or it hands out their ids again.
            if let Some(name) = crate::core::rql::sequence::parse_nextval(&d.expression) {
                crate::core::rql::sequence_catalog::ensure_loaded(database).await?;
                if crate::core::rql::sequence::any_changed() {
                    Box::pin(crate::core::rql::sequence_catalog::wait_until_free(database, &name, tx)).await?;
                }
                Box::pin(crate::core::rql::executor::ready_sequence(database, &name, tx)).await?;
                Box::pin(crate::core::rql::sequence_catalog::reserve_next(database, std::slice::from_ref(&name))).await?;
            }
            // One that reads a table, in this transaction, for this row.
            let value = if crate::core::rql::table_defaults::reads(database.id, d) {
                let tx = tx.unwrap_or(crate::core::mvcc::transaction::FROZEN_TX);
                crate::core::rql::table_defaults::value(database, &schema.name, d, f, &mut Default::default(), tx).await?
            } else {
                crate::core::rql::column_default::value_for_row(d, &f.db_type, database.id)?
            };
            let bare = value.trim().trim_matches('\'').to_ascii_lowercase();
            match f.db_type {
                // The 1 or 0 only an INSERT's encoder reads as a boolean.
                DbType::BOOL if matches!(bare.as_str(), "1" | "t" | "true") => "TRUE".to_string(),
                DbType::BOOL if matches!(bare.as_str(), "0" | "f" | "false") => "FALSE".to_string(),
                // A time without an offset is the session's wall clock
                // (`column_default::evaluate`), as the cast below reads it.
                _ => value,
            }
        }
    };
    Ok(match cast_of(f) {
        Some(cast) => format!("CAST(({text}) AS {cast})"),
        None => text,
    })
}

/// Whether a timestamp's text ends in an offset (`+02`, `-05:30`, `z`).
fn names_a_zone(text: &str) -> bool {
    text.ends_with('z') || text.split_once([' ', 't']).is_some_and(|(_, time)| time.contains(['+', '-']))
}

/// Gives the columns an `INSERT` left out their defaults, serial and identity
/// values among them, before a `BEFORE` trigger sees the row, as PostgreSQL
/// does; and counts them as written, so that no sequence is asked twice. A
/// generated column stays NULL until the row is stored. `constants` keeps
/// what an expression came to, for the next row's.
async fn fill_defaults(
    database: &Arc<Database>,
    state: &mut SessionState,
    schema: &crate::core::row::schema::TableSchema,
    fields: &[crate::core::row::schema::SchemaField],
    new: &mut Values,
    assigned: &mut Vec<String>,
    constants: &mut std::collections::HashMap<String, Option<String>>,
) -> io::Result<Result<(), Failure>> {
    for f in fields {
        let declared = schema.defaults.iter().any(|d| !d.is_deleted && d.column.eq_ignore_ascii_case(&f.name));
        if !declared || is_generated(schema, &f.name) || assigned.iter().any(|a| a.eq_ignore_ascii_case(&f.name)) {
            continue;
        }
        let text = match default_value(database, state.current_tx(), schema, f).await {
            Ok(text) => text,
            Err(e) => return Ok(Err(failure(e))),
        };
        // A sequence's number is its own text.
        let number = text.strip_prefix("CAST((").and_then(|t| t.split_once(')')).map(|(n, _)| n).filter(|n| n.parse::<i64>().is_ok());
        let whole = matches!(cast_of(f), Some("smallint" | "integer" | "bigint"));
        let value = match (number.filter(|_| whole), constants.get(&text)) {
            (Some(number), _) => Some(number.to_string()),
            (None, Some(value)) => value.clone(),
            (None, None) => {
                // (The table's text: no function of the role's own is meant in it.)
                let around = state.body_writers.replace(Vec::new());
                let value = Box::pin(value_of(database, state, &text)).await;
                state.body_writers = around;
                let value = match value? {
                    Ok(value) => value,
                    Err(e) => return Ok(Err(e)),
                };
                // Few enough to keep: a generated UUID is new every row.
                if constants.len() < 64 {
                    constants.insert(text, value.clone());
                }
                value
            }
        };
        if let Some(cell) = new.iter_mut().find(|(n, _)| *n == f.name) {
            cell.1 = value;
        }
        assigned.push(f.name.clone());
    }
    Ok(Ok(()))
}

/// Whether `condition` holds `column = value` for every column of `key`, so
/// that it names one row at most.
fn names_one_row(condition: &str, key: &[String]) -> bool {
    use crate::core::rql::join::find_keyword;
    use crate::core::rql::lock_set::{Tok, tokens_spanned};
    fn collect(text: &str, key: &[String], named: &mut [bool]) {
        let text = text.trim();
        if text.starts_with('(') && crate::core::sql_scan::matching_close(text, 0) == Some(text.len() - 1) {
            return collect(&text[1..text.len() - 1], key, named);
        }
        if find_keyword(text, "OR", 0).is_some() {
            return;
        }
        if let Some(at) = find_keyword(text, "AND", 0) {
            collect(&text[..at], key, named);
            return collect(&text[at + "AND".len()..], key, named);
        }
        let toks = tokens_spanned(text).0;
        let column = match toks.as_slice() {
            [Tok::Word { text, .. }, Tok::Punct('='), Tok::Other] => *text,
            [Tok::Word { .. }, Tok::Punct('.'), Tok::Word { text, .. }, Tok::Punct('='), Tok::Other] => *text,
            _ => return,
        };
        if let Some(i) = key.iter().position(|k| k.eq_ignore_ascii_case(column)) {
            named[i] = true;
        }
    }
    let mut named = vec![false; key.len()];
    collect(condition, key, &mut named);
    named.iter().all(|n| *n)
}

/// The name a write's `RETURNING` knows its target by: its alias, else its
/// own.
fn known_as(head: &str, table: &str) -> String {
    use crate::core::rql::lock_set::{Tok, is_kw, tokens_spanned, word_text};
    if let Some(target) = crate::core::rql::policies::write_target(head) {
        return match tokens_spanned(&target.qualifier).0.first() {
            Some(Tok::Word { text, quoted: true }) => word_text(text, true),
            _ => target.qualifier.to_ascii_lowercase(),
        };
    }
    // `INSERT INTO t AS x`.
    let after = crate::core::rql::join::find_keyword(head, "INTO", 0).map_or("", |at| &head[at + "INTO".len()..]);
    let toks = tokens_spanned(after).0;
    let mut at = 1;
    while matches!(toks.get(at), Some(Tok::Punct('.'))) {
        at += 2;
    }
    match (toks.get(at), toks.get(at + 1)) {
        (Some(word), Some(Tok::Word { text, quoted })) if is_kw(word, "AS") => {
            if *quoted { word_text(text, true) } else { text.to_ascii_lowercase() }
        }
        _ => table.to_string(),
    }
}

/// Whether a `RETURNING` list may report another relation than the target,
/// known as `target`: a bare star, or a column under another name than its,
/// `old` or `new`; those two are a relation's own where the list `joined`
/// may name one so.
fn returns_another_relation(list: &str, target: &str, joined: &str) -> bool {
    use crate::core::rql::lock_set::{Tok, tokens_spanned, word_text};
    let there = tokens_spanned(joined).0;
    let taken = |n: &str| there.iter().any(|t| matches!(t, Tok::Word { text, .. } if text.eq_ignore_ascii_case(n)));
    let own = |text: &str, quoted: bool| {
        let name = word_text(text, quoted);
        let is = |n: &str| if quoted { name == n } else { name.eq_ignore_ascii_case(n) };
        is(target) || ["old", "new"].iter().any(|n| is(n) && !taken(n))
    };
    let toks = tokens_spanned(list).0;
    crate::core::sql_scan::split_top_level(list, b',').iter().any(|item| item.trim() == "*")
        // The name before the last dot: `n` of `public.n.id`; not a schema's
        // before a function.
        || toks.windows(2).enumerate().any(|(i, pair)| match pair {
            [Tok::Word { text, quoted }, Tok::Punct('.')] => {
                !matches!(toks.get(i + 3), Some(Tok::Punct('.' | '('))) && !own(text, *quoted)
            }
            _ => false,
        })
}

/// Whether `stmt` is an `UPDATE … FROM` of a table without a key whose
/// `RETURNING` reads what the rows were joined to. The engine writes rows that
/// are to have the values of one another by one statement, which has no word
/// for the row each was joined to.
pub(super) fn gives_a_joined_column(database: &Database, stmt: &str) -> bool {
    use crate::core::rql::lock_set::{Tok, column_key, is_kw, tokens_spanned};
    if !crate::core::sql_scan::starts_with_keyword(stmt.trim_start(), "UPDATE") {
        return false;
    }
    let Some((head, list)) = crate::core::rql::lexer_ir::returning_split(stmt) else { return false };
    let Some(target) = crate::core::rql::policies::write_target(head) else { return false };
    let Some(joined) = target.joined else { return false };
    let table = crate::core::sql_scan::bare_name(target.text.split_whitespace().next().unwrap_or(""));
    let Some(view) = database.schema_view(&table) else { return false };
    if key_columns(view.schema()).is_some() || merged_by(joined) != Merged::None {
        return false;
    }
    let known_as = crate::core::sql_scan::bare_name(&target.qualifier);
    let Some(labels) = joined_labels(joined) else { return false };
    if labels.iter().any(|l| l.eq_ignore_ascii_case(&known_as) || l == "old" || l == "new") {
        return false;
    }
    let toks = tokens_spanned(list).0;
    let another = |i: usize| match &toks[i] {
        Tok::Word { text, quoted } => {
            let name = column_key(text, *quoted);
            let alone = toks.get(i + 1) != Some(&Tok::Punct('('))
                && !is_kw(&toks[i], "AS")
                && (i == 0 || toks[i - 1] != Tok::Punct('.') && !is_kw(&toks[i - 1], "AS"));
            alone && !view.schema().fields.iter().any(|f| !f.is_deleted && f.name == name)
        }
        _ => false,
    };
    returns_another_relation(list, &known_as, joined) || (0..toks.len()).any(another)
}

/// A relation a write's target is joined to, as its `RETURNING` reads it.
struct Beside {
    /// The name its columns go by.
    label: String,
    /// The columns the list may name, each with the type its value is
    /// written as.
    columns: Vec<(String, Option<String>)>,
}

/// The names the relations of a `FROM` or `USING` list go by, in their
/// order; `None` for a list this does not read, as a join in parentheses.
fn joined_labels(joined: &str) -> Option<Vec<String>> {
    use crate::core::rql::lock_set::{Tok, column_key, is_kw, label_of, past_parens, relation_span_at, tokens_spanned};
    let toks = tokens_spanned(joined).0;
    let mut labels: Vec<String> = Vec::new();
    let mut i = 0usize;
    loop {
        while toks.get(i).is_some_and(|t| is_kw(t, "LATERAL")) {
            i += 1;
        }
        let (own, mut next) = if toks.get(i) == Some(&Tok::Punct('(')) {
            (String::new(), past_parens(&toks, i))
        } else {
            let (_, _, next) = relation_span_at(&toks, i)?;
            let Some(Tok::Word { text, quoted }) = toks.get(next.checked_sub(1)?) else { return None };
            (column_key(text, *quoted), next)
        };
        if toks.get(next) == Some(&Tok::Punct('(')) {
            next = past_parens(&toks, next);
        }
        let label = label_of(&toks, next, &own);
        // `WITH ORDINALITY`, whose name comes later.
        if label.is_empty() || labels.contains(&label) || toks.get(next).is_some_and(|t| is_kw(t, "WITH")) {
            return None;
        }
        labels.push(label);
        // On to the next relation of the list.
        i = next;
        loop {
            match toks.get(i) {
                None => return Some(labels),
                Some(Tok::Punct('(')) => i = past_parens(&toks, i),
                Some(t) => {
                    i += 1;
                    if *t == Tok::Punct(',') || is_kw(t, "JOIN") {
                        break;
                    }
                }
            }
        }
    }
}

/// The columns a join gives once.
#[derive(Debug, PartialEq)]
enum Merged {
    None,
    /// `USING (…)`.
    Listed(Vec<String>),
    /// `NATURAL`: those of one name.
    Alike,
    /// In a list that is more than one inner or left join of two relations.
    Unread,
}

fn merged_by(joined: &str) -> Merged {
    use crate::core::rql::lock_set::{Tok, column_key, depth_at, is_kw, tokens_spanned};
    let toks = tokens_spanned(joined).0;
    let mut depth = 0usize;
    let mut merged = Merged::None;
    let (mut joins, mut other) = (0, false);
    for (i, t) in toks.iter().enumerate() {
        match t {
            Tok::Punct('(') => depth += 1,
            Tok::Punct(')') => depth = depth.saturating_sub(1),
            _ if depth > 0 => {}
            Tok::Punct(',') => other = true,
            t if is_kw(t, "JOIN") => joins += 1,
            t if ["RIGHT", "FULL"].iter().any(|w| is_kw(t, w)) => other = true,
            t if is_kw(t, "NATURAL") => merged = Merged::Alike,
            t if is_kw(t, "USING") => {
                let names = toks[i + 1..].iter().take_while(|t| **t != Tok::Punct(')')).filter_map(|t| match t {
                    Tok::Word { text, quoted } => Some(column_key(text, *quoted)),
                    _ => None,
                });
                merged = Merged::Listed(names.collect());
                // `USING (x) AS j`.
                other |= toks.last() != Some(&Tok::Punct(')')) || (i + 2..toks.len()).any(|k| depth_at(&toks, k) == 0);
            }
            _ => {}
        }
    }
    if merged != Merged::None && (other || joins != 1) { Merged::Unread } else { merged }
}

/// `beside`, the two relations of a join, with the columns it merges first
/// and once, as `*` has them: they are the left one's, for an inner and a
/// left join. `None` where the two sides' are not of one type.
fn merged_once(mut beside: Vec<Beside>, merged: Merged) -> Option<Vec<Beside>> {
    let [left, right] = beside.as_mut_slice() else { return None };
    let names = match merged {
        Merged::Listed(names) => names,
        _ => left.columns.iter().map(|(c, _)| c.clone()).filter(|c| right.columns.iter().any(|(r, _)| r == c)).collect(),
    };
    let mut first = Vec::with_capacity(left.columns.len());
    for name in names {
        let ours = left.columns.iter().position(|(c, _)| *c == name)?;
        let theirs = right.columns.iter().position(|(c, _)| *c == name)?;
        let (ours, theirs) = (left.columns.remove(ours), right.columns.remove(theirs));
        if ours.1.is_none() || ours.1 != theirs.1 {
            return None;
        }
        first.push(ours);
    }
    first.append(&mut left.columns);
    left.columns = first;
    beside.retain(|b| !b.columns.is_empty());
    Some(beside)
}

/// The `RETURNING` `list` with a `*` written as the columns it has where the
/// joins of `joined` merge some: of a right or a full join, or of several.
/// `None` when it has no `*`, or what they merge is not of one type or not
/// read here. `from` is the whole `FROM` list, `target` the name of its first.
async fn star_written_out(
    database: &Arc<Database>,
    state: &mut SessionState,
    with: &str,
    from: &str,
    joined: &str,
    list: &str,
    target: &str,
) -> io::Result<Result<Option<String>, Failure>> {
    let list = crate::core::sql_scan::split_top_level(list, b',');
    if !list.iter().any(|item| item.trim() == "*") {
        return Ok(Ok(None));
    }
    let (toks, spans) = crate::core::rql::lock_set::tokens_spanned(joined);
    let Some(items) = view_locks::items(&toks, &spans, 0..toks.len()) else { return Ok(Ok(None)) };
    let mut columns: Vec<Vec<String>> = Vec::with_capacity(items.len());
    // One name in two relations may be one column: of one type, then.
    let mut types: std::collections::HashMap<String, u32> = std::collections::HashMap::new();
    let mut alike = true;
    for item in &items {
        let sql = format!("{with}SELECT {}.* FROM {from} WHERE FALSE", quote_ident(&item.label));
        let told = match Box::pin(query_resolved(database, state, &sql)).await? {
            Ok(rows) => rows,
            Err(e) => return Ok(Err(failure(e))),
        };
        let names: Vec<String> = told.names.iter().map(|name| kept_name(name, joined)).collect();
        for (name, oid) in names.iter().zip(told.types) {
            alike &= *types.entry(name.clone()).or_insert(oid) == oid;
        }
        columns.push(names);
    }
    if !alike {
        return Ok(Ok(None));
    }
    let Some((all, _)) = view_locks::merged_columns(&toks, &spans, 0..toks.len(), &items, &columns, false) else {
        return Ok(Ok(None));
    };
    let every = format!("{}.*, {}", view_locks::bare(target), all.join(", "));
    let written: Vec<&str> = list.iter().map(|item| if item.trim() == "*" { every.as_str() } else { item.trim() }).collect();
    Ok(Ok(Some(written.join(", "))))
}

/// The relations of `joined`, the list the write reads beside its target,
/// that the `RETURNING` `list` names, with the columns it may read of each.
/// `None` when they cannot be told apart. `from` is the whole `FROM` list,
/// the target `target` in front.
#[allow(clippy::too_many_arguments)]
async fn returned_beside(
    database: &Arc<Database>,
    state: &mut SessionState,
    with: &str,
    from: &str,
    joined: &str,
    list: &str,
    target: &str,
    fields: &[crate::core::row::schema::SchemaField],
) -> io::Result<Result<Option<Vec<Beside>>, Failure>> {
    use crate::core::rql::lock_set::{Tok, column_key, tokens_spanned};
    let toks = tokens_spanned(list).0;
    let word = |i: usize| match toks.get(i) {
        Some(Tok::Word { text, quoted }) => Some(column_key(text, *quoted)),
        _ => None,
    };
    let dot = |i: usize| toks.get(i) == Some(&Tok::Punct('.'));
    let every = crate::core::sql_scan::split_top_level(list, b',').iter().any(|item| item.trim() == "*");
    // A name alone that is no column of the target may be another's.
    let alone: Vec<String> = (0..toks.len())
        .filter(|&i| !dot(i + 1) && toks.get(i + 1) != Some(&Tok::Punct('(')) && (i == 0 || !dot(i - 1)))
        .filter_map(word)
        .filter(|name| field(fields, name).is_none())
        .collect();
    let qualifies = |label: &str, i: usize| dot(i + 1) && word(i).is_some_and(|w| w == label);
    if !every && alone.is_empty() && !returns_another_relation(list, target, joined) {
        return Ok(Ok(Some(Vec::new())));
    }
    let Some(labels) = joined_labels(joined) else { return Ok(Ok(None)) };
    if labels.iter().any(|l| l.eq_ignore_ascii_case(target) || l == "old" || l == "new") {
        return Ok(Ok(None));
    }
    // `*` has a merged column once.
    // (What is left of `*` was not written out by [`star_written_out`].)
    let merged = if every { merged_by(joined) } else { Merged::None };
    let named = |label: &String| (0..toks.len()).any(|i| qualifies(label, i));
    if merged == Merged::Unread || (merged != Merged::None && (!alone.is_empty() || labels.iter().any(named))) {
        return Ok(Ok(None));
    }
    let mut out: Vec<Beside> = Vec::new();
    for label in labels {
        let whole = every
            || alone.contains(&label)
            || (0..toks.len()).any(|i| qualifies(&label, i) && toks.get(i + 2) == Some(&Tok::Punct('*')));
        if !whole && alone.is_empty() && !(0..toks.len()).any(|i| qualifies(&label, i)) {
            continue;
        }
        let sql = format!("{with}SELECT {}.* FROM {from} WHERE FALSE", quote_ident(&label));
        let told = match Box::pin(query_resolved(database, state, &sql)).await? {
            Ok(rows) => rows,
            Err(e) => return Ok(Err(failure(e))),
        };
        let mut columns: Vec<(String, Option<String>)> = Vec::new();
        for (name, oid) in told.names.into_iter().zip(told.types) {
            let name = kept_name(&name, list);
            if !whole && !(0..toks.len()).any(|i| word(i).is_some_and(|w| w.eq_ignore_ascii_case(&name))) {
                continue;
            }
            if columns.iter().any(|(c, _)| *c == name) {
                return Ok(Ok(None));
            }
            let cast = cast_of_oid(oid)
                .map(str::to_string)
                .or_else(|| crate::core::rql::catalog_model::format_type(i64::from(oid), None));
            columns.push((name, cast));
        }
        if !columns.is_empty() {
            out.push(Beside { label, columns });
        } else if let Some(name) = (0..toks.len()).find(|&i| qualifies(&label, i)).and_then(|i| word(i + 2)) {
            // A system column is there, and is not among them.
            if ["tableoid", "ctid", "xmin", "xmax", "cmin", "cmax"].contains(&name.as_str()) {
                return Ok(Ok(None));
            }
            return Ok(Err(("42703".into(), format!("column {label}.{name} does not exist"))));
        }
    }
    if merged != Merged::None {
        return Ok(Ok(merged_once(out, merged)));
    }
    Ok(Ok(Some(out)))
}

/// The `FROM` clause that gives a `RETURNING` list the row `values` of the
/// relations `beside`; NULLs where there are none.
fn beside_row(beside: &[Beside], values: &[Option<String>]) -> String {
    let mut values = values.iter();
    let relations: Vec<String> = beside
        .iter()
        .map(|b| {
            let columns: Vec<String> = b
                .columns
                .iter()
                .map(|(c, cast)| {
                    let value = values.next().cloned().flatten();
                    format!("{} AS {}", literal(&value, cast.as_deref()), quote_ident(c))
                })
                .collect();
            format!("(SELECT {}) AS {}", columns.join(", "), quote_ident(&b.label))
        })
        .collect();
    if relations.is_empty() { String::new() } else { format!(" FROM {}", relations.join(", ")) }
}

/// How many times [`locked_then_read`] looks for rows that moved to another
/// key as it locked them.
const SEARCH_ROUNDS: usize = 8;

/// What a part of a `WITH` fails with (27000) when a trigger another part
/// fired has written its row.
const WRITTEN_BY_A_TRIGGER: &str = "tuple to be updated was already modified by an operation triggered by the current command";

/// The rows of `select` (`SELECT … FROM t`, no `WHERE` yet) under
/// `where_clause`, locked, after the types of their columns. A subquery that
/// names the row becomes a join (`rql::correlated`), and a join's rows are not locked; a locking read of
/// many rows scans for all of them again whenever anything committed. So the
/// rows are found by a plain read, which decides the condition, and locked by
/// key. One that is as it was read is written with the values that read
/// computed: asked again, a subquery that picks its row (`ORDER BY random()
/// LIMIT 1`, `FOR UPDATE SKIP LOCKED`) picks another. One that changed before
/// it was locked is read again, and left alone when it no longer meets the
/// condition, as PostgreSQL leaves it.
///
/// With `began`, the snapshot a `WITH` began with, the search reads under it,
/// and a row that a part of the statement `wrote` since is left to that part.
/// One that another transaction changed is read again, but not where `nested`
/// says the search reads other rows than it writes: those would be another
/// moment's.
#[allow(clippy::too_many_arguments)]
async fn locked_then_read(
    database: &Arc<Database>,
    state: &mut SessionState,
    quoted: &str,
    fields: &[crate::core::row::schema::SchemaField],
    key: &[String],
    qualifier: &str,
    from: &str,
    select: &str,
    where_clause: &str,
    began: Option<&crate::core::mvcc::Visibility>,
    nested: bool,
    wrote: &(dyn Fn(&[Option<String>]) -> bool + Sync),
) -> io::Result<Result<(Vec<u32>, Vec<Vec<Option<String>>>), String>> {
    let places: Vec<usize> = key.iter().filter_map(|k| fields.iter().position(|f| f.name.eq_ignore_ascii_case(k))).collect();
    let key_of = |row: &[Option<String>]| -> Vec<Option<String>> {
        places.iter().map(|&i| row.get(i).and_then(|v| compared(&fields[i], v))).collect()
    };
    let same = |a: &[Option<String>], b: &[Option<String>], but_key: bool| {
        fields.iter().enumerate().all(|(i, f)| {
            but_key && places.contains(&i)
                || compared(f, a.get(i).unwrap_or(&None)) == compared(f, b.get(i).unwrap_or(&None))
        })
    };
    let numeric: Vec<bool> = places
        .iter()
        .map(|&i| {
            use crate::core::db_type::DbType as D;
            matches!(
                fields[i].db_type,
                D::I8 | D::I16 | D::I32 | D::I64 | D::I128 | D::U8 | D::U16 | D::U32 | D::U64 | D::U128 | D::DECIMAL | D::F32 | D::F64
            )
        })
        .collect();
    let columns = fields.iter().map(|f| quote_ident(&f.name)).collect::<Vec<_>>().join(", ");
    let order = key.iter().map(|k| quote_ident(k)).collect::<Vec<_>>().join(", ");
    let condition = where_clause.get("WHERE".len()..).map(str::trim).filter(|c| !c.is_empty());
    let search = format!("{select} {where_clause}");

    let mut handled: std::collections::HashSet<Vec<Option<String>>> = std::collections::HashSet::new();
    let mut gone: Vec<Vec<Option<String>>> = Vec::new();
    let mut out = Vec::new();
    for round in 0..SEARCH_ROUNDS {
        let read = match began {
            Some(began) => {
                let read = Box::pin(query_resolved(database, state, &search));
                crate::core::rql::statement_snapshot::under(Some(began.clone()), read).await?
            }
            None => read_fresh(database, state, &search).await?,
        };
        let (types, mut found) = match read {
            Ok(rows) => (rows.types, rows.rows),
            Err(e) => return Ok(Err(e)),
        };
        // Joined to several rows, a row is found once for each, and written
        // once, as in PostgreSQL.
        found.retain(|row| handled.insert(key_of(row)));
        // Looking again for rows that are gone from their keys. A search that
        // may choose other rows each time answers only for one that is the
        // same but for its key.
        if round > 0 && !found.is_empty() && !finds_the_same(database, state, &format!("{from} {where_clause}")).await {
            found.retain(|row| gone.iter().any(|was| same(row, was, true)));
        }
        if found.is_empty() {
            return Ok(Ok((types, out)));
        }
        // In key order, so two statements over the same rows lock them alike.
        let mut keys: Vec<Vec<Option<String>>> = found.iter().map(|row| key_of(row)).collect();
        let number = |v: &Option<String>| v.as_deref().and_then(|v| v.parse::<f64>().ok()).unwrap_or(f64::NEG_INFINITY);
        keys.sort_by(|a, b| {
            for ((x, y), numeric) in a.iter().zip(b).zip(&numeric) {
                let by_value = if *numeric { number(x).total_cmp(&number(y)) } else { std::cmp::Ordering::Equal };
                let ordering = by_value.then_with(|| x.cmp(y));
                if ordering.is_ne() {
                    return ordering;
                }
            }
            std::cmp::Ordering::Equal
        });
        let mut latest: std::collections::HashMap<Vec<Option<String>>, Vec<Option<String>>> = std::collections::HashMap::new();
        for some in keys.chunks(200) {
            let lock = format!("SELECT {columns} FROM {quoted} WHERE {} ORDER BY {order} FOR UPDATE", keyed(fields, key, quoted, some));
            // The lock is part of the write the role was already asked about: a
            // DELETE does not need the UPDATE a client's `FOR UPDATE` does.
            let was_internal = std::mem::replace(&mut state.partition_internal, true);
            let locked = read_fresh(database, state, &lock).await;
            state.partition_internal = was_internal;
            match locked? {
                Ok(rows) => latest.extend(rows.rows.into_iter().map(|row| (key_of(&row), row))),
                Err(e) => return Ok(Err(e)),
            }
        }
        gone.clear();
        let mut changed: Vec<Vec<Option<String>>> = Vec::new();
        if let Some(began) = began {
            // As they are but for what this statement wrote.
            let others = |named: &[Vec<Option<String>>]| {
                format!("SELECT {columns} FROM {quoted} WHERE {}", keyed(fields, key, quoted, named))
            };
            found.retain(|row| !wrote(row));
            let differ: Vec<Vec<Option<String>>> = found
                .iter()
                .filter(|row| !latest.get(&key_of(row)).is_some_and(|now| same(row, now, false)))
                .map(|row| key_of(row))
                .collect();
            let mut without = std::collections::HashMap::new();
            for some in differ.chunks(200) {
                let text = others(some);
                let read = Box::pin(query_resolved(database, state, &text));
                match crate::core::rql::statement_snapshot::under(Some(trigger_whole::now_without(began)), read).await? {
                    Ok(rows) => without.extend(rows.rows.into_iter().map(|row| (key_of(&row), row))),
                    Err(e) => return Ok(Err(e)),
                }
            }
            let mut kept = Vec::with_capacity(found.len());
            for row in found {
                let named = key_of(&row);
                let now = latest.get(&named);
                if now.is_some_and(|now| same(&row, now, false)) {
                    kept.push(row);
                    continue;
                }
                let other = without.get(&named);
                let by_us = match (now, other) {
                    (Some(now), Some(other)) => !same(now, other, false),
                    (None, None) => false,
                    _ => true,
                };
                if by_us {
                    // Not a part (`wrote`), so a trigger's body.
                    return Ok(Err(WRITTEN_BY_A_TRIGGER.to_string()));
                } else if now.is_none() || nested {
                    return Ok(Err("could not serialize access due to concurrent update".to_string()));
                } else {
                    changed.push(named);
                }
            }
            found = kept;
        }
        for row in found {
            let named = key_of(&row);
            match latest.get(&named) {
                Some(now) if same(&row, now, false) => out.push(row),
                Some(_) => changed.push(named),
                None => gone.push(row),
            }
        }
        for some in changed.chunks(200) {
            let these = keyed(fields, key, qualifier, some);
            let both = condition.map_or_else(|| these.clone(), |c| format!("({c}) AND ({these})"));
            let mut read = std::collections::HashSet::new();
            match read_fresh(database, state, &format!("{select} WHERE {both}")).await? {
                Ok(rows) => out.extend(rows.rows.into_iter().filter(|row| read.insert(key_of(row)))),
                Err(e) => return Ok(Err(e)),
            }
        }
        if gone.is_empty() || began.is_some() {
            return Ok(Ok((types, out)));
        }
    }
    Ok(Err("could not serialize access due to concurrent update".to_string()))
}

/// Whether the rows of a table of `schema`, which has no key to name one by,
/// are locked by their values: a column-only table's (`executor::lock_columns`),
/// where the row executor may read it too. (Without that a lock may be refused
/// that the write itself does without.)
pub(super) fn locked_by_values(schema: &crate::core::row::schema::TableSchema) -> bool {
    #[cfg(feature = "columnar")]
    return schema.special.is_column_only()
        && crate::core::row::identifying_key::exact_columns_key(schema).is_some()
        && crate::core::columnar::exec::fallback::scans(&schema.name);
    #[cfg(not(feature = "columnar"))]
    {
        let _ = schema;
        false
    }
}

/// Locks the rows of `table` that hold the values `rows`, once whoever has
/// them has ended. Whether each was still there: one that was changed before
/// its lock is no longer found by what it held.
pub(super) async fn hold_by_values(
    database: &Arc<Database>,
    state: &mut SessionState,
    table: &str,
    schema: &crate::core::row::schema::TableSchema,
    fields: &[crate::core::row::schema::SchemaField],
    rows: &[&Values],
) -> io::Result<Result<bool, String>> {
    let columns = fields.iter().map(|f| quote_ident(&f.name)).collect::<Vec<_>>().join(", ");
    let shown = |values: Vec<&Option<String>>| -> Vec<Option<String>> { fields.iter().zip(values).map(|(f, v)| compared(f, v)).collect() };
    for some in rows.chunks(100) {
        let named: Vec<String> = some.iter().map(|row| format!("({})", row_match(&schema.fields, fields, row, ""))).collect();
        let lock = format!("SELECT {columns} FROM {} WHERE {} FOR UPDATE", quote_ident(table), named.join(" OR "));
        // Part of the write the role was already asked about, as in
        // `locked_then_read`.
        let was_internal = std::mem::replace(&mut state.partition_internal, true);
        let locked = read_fresh(database, state, &lock).await;
        state.partition_internal = was_internal;
        let locked: std::collections::HashSet<Vec<Option<String>>> = match locked? {
            Ok(read) => read.rows.iter().map(|row| shown(row.iter().collect())).collect(),
            Err(e) => return Ok(Err(e)),
        };
        if some.iter().any(|row| !locked.contains(&shown(row.iter().map(|(_, v)| v).collect()))) {
            return Ok(Ok(false));
        }
    }
    Ok(Ok(true))
}

/// The rows of `search`, which begin with the values of a row of `table`,
/// once those are locked ([`locked_by_values`]). A search of that table
/// `alone` locks as it reads. Another is read, its rows are locked, and it is
/// read again if one was changed in between, unless it might then choose
/// others.
async fn read_by_values(
    database: &Arc<Database>,
    state: &mut SessionState,
    table: &str,
    schema: &crate::core::row::schema::TableSchema,
    fields: &[crate::core::row::schema::SchemaField],
    search: &str,
    alone: bool,
) -> io::Result<Result<Rows, String>> {
    if alone {
        return read_fresh(database, state, &format!("{search} FOR UPDATE")).await;
    }
    for _ in 0..READ_AGAIN {
        let read = match read_fresh(database, state, search).await? {
            Ok(read) => read,
            Err(e) => return Ok(Err(e)),
        };
        // A row joined to several is there once for each.
        let mut seen = std::collections::HashSet::new();
        let found: Vec<Values> = read
            .rows
            .iter()
            .filter(|row| seen.insert(&row[..fields.len().min(row.len())]))
            .map(|row| fields.iter().zip(row.iter()).map(|(f, v)| (f.name.clone(), v.clone())).collect())
            .collect();
        drop(seen);
        let rows: Vec<&Values> = found.iter().collect();
        match Box::pin(hold_by_values(database, state, table, schema, fields, &rows)).await? {
            Ok(true) => return Ok(Ok(read)),
            Ok(false) if finds_the_same(database, state, search).await => {}
            Ok(false) => break,
            Err(e) => return Ok(Err(e)),
        }
    }
    Ok(Err("could not serialize access due to concurrent update".to_string()))
}

/// How often a statement whose rows changed as it locked them by their values
/// is read again. Several sessions that count one row up each lose to the
/// others most rounds.
pub(super) const READ_AGAIN: usize = 200;

/// Whether the search `text` (a `FROM` list and its `WHERE`) finds the rows
/// that meet a condition, not some of them, nor others each time.
pub(super) async fn finds_the_same(database: &Arc<Database>, state: &SessionState, text: &str) -> bool {
    use crate::core::rql::lock_set::{Tok, tokens_spanned};
    const CHOOSING: &[&str] = &[
        "LIMIT", "FETCH", "OFFSET", "FOR", "DISTINCT", "TABLESAMPLE", "RANDOM", "RANDOM_NORMAL", "NEXTVAL", "SETVAL", "GEN_RANDOM_UUID",
        "GEN_RANDOM_BYTES", "UUID_GENERATE_V4", "UUIDV4", "UUIDV7", "CLOCK_TIMESTAMP", "TIMEOFDAY",
    ];
    let toks = tokens_spanned(text).0;
    let words: Vec<&str> = toks
        .iter()
        .filter_map(|t| match t {
            Tok::Word { text, .. } => Some(*text),
            _ => None,
        })
        .collect();
    if words.iter().any(|w| CHOOSING.iter().any(|c| c.eq_ignore_ascii_case(w))) {
        return false;
    }
    // A function of the database's own may do anything.
    crate::core::rql::functions::load(database, None, state.current_tx())
        .await
        .is_ok_and(|all| !all.iter().any(|f| words.iter().any(|w| w.eq_ignore_ascii_case(&f.name))))
}

/// The rows whose key is one of `rows`, as a condition on the relation `q`.
fn keyed(fields: &[crate::core::row::schema::SchemaField], key: &[String], q: &str, rows: &[Vec<Option<String>>]) -> String {
    let value = |c: &str, v: &Option<String>| literal(v, field(fields, c).and_then(cast_of));
    if let [only] = key {
        let f = field(fields, only);
        // An `IN` list holds no array: read as one of its elements, it is
        // a malformed literal. `=` reads it.
        use crate::core::db_type::DbType as D;
        if f.is_none_or(|f| !matches!(f.db_type, D::ARRAY | D::ARRAYOF(_))) {
            // The scan reads a plain literal as the column's type; a cast to
            // one of these would only be taken off again
            // (`predicate_rewrite::typed_constants`).
            let in_list = |cast: &&str| !matches!(*cast, "uuid" | "time" | "interval" | "jsonb");
            let cast = f.and_then(cast_of).filter(in_list);
            // `'1'::integer`, not `CAST('1' AS integer)`: a list of those is
            // not looked up in the key's index, and every 200 rows locked
            // read the whole table.
            let one = |v: &Option<String>| match (v, cast) {
                (Some(_), Some(cast)) if cast != "boolean" => format!("{}::{cast}", literal(v, None)),
                _ => literal(v, cast),
            };
            let values: Vec<String> = rows.iter().map(|r| one(&r[0])).collect();
            return format!("{q}.{} IN ({})", quote_ident(only), values.join(", "));
        }
    }
    let one = |r: &Vec<Option<String>>| {
        let parts: Vec<String> = key.iter().zip(r).map(|(c, v)| format!("{q}.{} = {}", quote_ident(c), value(c, v))).collect();
        format!("({})", parts.join(" AND "))
    };
    rows.iter().map(one).collect::<Vec<_>>().join(" OR ")
}

/// A cell's text as it is compared: a NUMERIC without the zeros its scale
/// shows, a `character(n)` without its padding, which is not stored.
fn compared(f: &crate::core::row::schema::SchemaField, value: &Option<String>) -> Option<String> {
    use crate::core::rql::type_modifier::TextTypmod;
    let v = value.as_deref()?;
    Some(if f.db_type == crate::core::db_type::DbType::DECIMAL && v.contains('.') {
        v.trim_end_matches('0').trim_end_matches('.').to_string()
    } else if matches!(f.text_typmod(), Some(TextTypmod::Bpchar(_))) {
        v.trim_end_matches(' ').to_string()
    } else {
        v.to_string()
    })
}

/// `column = value AND …` over every column of the row `old`: what names a
/// row, and stands in for the lock on it, where no key does. A document or an
/// array, which `=` compares otherwise or not at all, is compared as text; so
/// is a number that has equals written otherwise (`1.0` and `1.00`, `0` and
/// `-0`): taken for this row, they were a second one. A column of a collation
/// that takes other spellings for equal is compared by its bytes. `stored`
/// are the table's fields, those that say its collations among them.
pub(super) fn row_match(
    stored: &[crate::core::row::schema::SchemaField],
    fields: &[crate::core::row::schema::SchemaField],
    old: &Values,
    qualifier: &str,
) -> String {
    old.iter()
        .filter_map(|(c, was)| {
            let f = field(fields, c)?;
            let column = format!("{qualifier}{}", quote_ident(c));
            let text = was.as_deref().unwrap_or_default();
            // A declared scale writes every number alike.
            let written_otherwise = match f.db_type {
                crate::core::db_type::DbType::DECIMAL => f.scale.is_none(),
                crate::core::db_type::DbType::F32 | crate::core::db_type::DbType::F64 => matches!(text, "0" | "-0"),
                _ => false,
            };
            let spelling = written_otherwise.then(|| format!(" AND CAST({column} AS text) = {}", literal(was, None)));
            let was = compared(f, was);
            Some(match (&was, cast_of(f)) {
                (None, _) => format!("{column} IS NULL"),
                (Some(_), Some("text")) if !crate::core::rql::collation::of(&f.name, stored).is_binary() => {
                    format!("{column} COLLATE \"C\" = {}", literal(&was, None))
                }
                // As an address: its cast to text shows a host's netmask,
                // which the value as printed does not.
                (Some(_), _) if matches!(f.db_type, crate::core::db_type::DbType::INET) => {
                    format!("{column} = {}", literal(&was, None))
                }
                (Some(_), Some(cast))
                    if cast != "json" && cast != "jsonb" && crate::core::rql::collation::of(&f.name, stored).is_binary() =>
                {
                    format!("{column} = {}{}", literal(&was, Some(cast)), spelling.unwrap_or_default())
                }
                (Some(_), _) => format!("CAST({column} AS text) = {}", literal(&was, None)),
            })
        })
        .collect::<Vec<_>>()
        .join(" AND ")
}

/// `key = literal AND …` for the row `old`; every column where no key names
/// each row (`row_match`), as a MERGE writes one.
pub(super) fn key_match(schema: &crate::core::row::schema::TableSchema, fields: &[crate::core::row::schema::SchemaField], old: &Values) -> String {
    key_match_as(schema, fields, old, "")
}

/// [`key_match`], each column with `qualifier` before it: nothing, or a
/// relation's name and its point.
pub(super) fn key_match_as(
    schema: &crate::core::row::schema::TableSchema,
    fields: &[crate::core::row::schema::SchemaField],
    old: &Values,
    qualifier: &str,
) -> String {
    let Some(key) = key_columns(schema) else {
        return row_match(&schema.fields, fields, old, qualifier);
    };
    key.iter()
        .map(|k| {
            let value = old.iter().find(|(c, _)| c.eq_ignore_ascii_case(k)).and_then(|(_, v)| v.clone());
            let f = field(fields, k);
            let value = f.map_or_else(|| value.clone(), |f| compared(f, &value));
            format!("{qualifier}{} = {}", quote_ident(k), literal(&value, f.and_then(cast_of)))
        })
        .collect::<Vec<_>>()
        .join(" AND ")
}

/// The row a `RETURNING` list is computed over: the target's name, and its
/// values before and after the write.
struct ReturningRow<'a> {
    target: &'a str,
    event: Event,
    old: Option<&'a Values>,
    new: Option<&'a Values>,
    /// The other relations it may name, which the query has a `FROM` for.
    beside: &'a [Beside],
}

/// What the queries in a `RETURNING` list read.
struct ReadInReturning<'a> {
    database: &'a Database,
    /// The columns of the views, and of the items of the statement's `WITH`,
    /// that a query there can name.
    named: crate::core::rql::functions::ViewColumns,
}

impl<'a> ReadInReturning<'a> {
    /// Of `list`, behind the statement's clause `with`.
    async fn of(database: &'a Arc<Database>, with: &str, list: &str, tx: Option<TxId>) -> ReadInReturning<'a> {
        use crate::core::rql::{call_scope, functions};
        let mut read = ReadInReturning { database, named: functions::ViewColumns::new() };
        if crate::core::sql_scan::contains_ignore_ascii_case(list, b"select") {
            let mut names = call_scope::Text::new(list).relations();
            names.extend(call_scope::Text::new(with).relations());
            Box::pin(functions::read_view_columns(database, names, tx, &mut read.named)).await;
            let items = call_scope::with_columns(with, &|name: &str| read.columns(name));
            read.named.extend(items);
        }
        read
    }

    fn columns(&self, name: &str) -> Option<Vec<String>> {
        match self.named.get(name) {
            Some(columns) => columns.clone(),
            None => crate::core::rql::functions::columns_of(self.database, &self.named, name),
        }
    }
}

/// Whether `rest`, what follows a column in a list of outputs, leaves it an
/// item of its own: nothing, the next item, or its label.
pub(super) fn ends_item(rest: &str) -> bool {
    let rest = rest.trim_start();
    let label = match rest.get(..2) {
        Some(w) if w.eq_ignore_ascii_case("AS") && rest[2..].starts_with(char::is_whitespace) => rest[2..].trim_start(),
        _ => rest,
    };
    let after = match label.as_bytes().first() {
        Some(b'"') => &label[crate::core::sql_scan::quoted_end(label.as_bytes(), 0, b'"')..],
        _ => label.trim_start_matches(|c: char| c.is_alphanumeric() || c == '_'),
    };
    matches!(after.trim_start().as_bytes().first(), None | Some(b','))
}

/// A `RETURNING` list over the stored row: `*` as every column, and each
/// column name (bare, or qualified by the target's name) as its value;
/// `old.` and `new.` give the row as it was and as it is, NULL where there
/// is none, as in PostgreSQL 18. A name in a subquery is a column of what that
/// reads before it is one of the row.
fn project(
    read: &ReadInReturning<'_>,
    list: &str,
    row: &ReturningRow<'_>,
    fields: &[crate::core::row::schema::SchemaField],
) -> Result<String, Failure> {
    // `shown`: the item itself, which a `character(n)` leaves with its
    // padding; an expression reads it as the type it is.
    let lit = |values: Option<&Values>, c: &str, shown: bool| {
        let value = values.and_then(|v| v.iter().find(|(n, _)| n.eq_ignore_ascii_case(c))).and_then(|(_, v)| v.clone());
        literal(&value, field(fields, c).and_then(if shown { cast_of } else { read_cast_of }))
    };
    let stored = if row.event == Event::Delete { row.old } else { row.new };
    let every = |values: Option<&Values>| {
        fields.iter().map(|f| format!("{} AS {}", lit(values, &f.name, true), quote_ident(&f.name))).collect::<Vec<_>>().join(", ")
    };
    let starts = |b: u8| b.is_ascii_alphabetic() || b == b'_' || b == b'"' || b >= 0x80;
    let project_item = |item: &str| -> Result<String, Failure> {
        let item = item.trim();
        if item == "*" {
            let others = row.beside.iter().flat_map(|b| b.columns.iter().map(move |(c, _)| (&b.label, c)));
            let others: String = others.map(|(label, c)| format!(", {}.{}", quote_ident(label), quote_ident(c))).collect();
            return Ok(format!("{}{others}", every(stored)));
        }
        let nested = crate::core::sql_scan::contains_ignore_ascii_case(item, b"select");
        let text = nested.then(|| crate::core::rql::call_scope::Text::new(item));
        // Each parenthesis open, with the names of what its query reads where
        // it opens one.
        let mut open: Vec<Option<Vec<String>>> = Vec::new();
        // The item's text with each column name replaced.
        let bytes = item.as_bytes();
        let mut out = String::new();
        let mut i = 0;
        // The column the item is, and what it was written as.
        let mut named: Option<(String, String)> = None;
        while i < bytes.len() {
            let b = bytes[i];
            if b == b'\'' {
                let end = crate::core::sql_scan::string_literal_end(bytes, i, false);
                out.push_str(&item[i..end]);
                i = end;
                continue;
            }
            if !starts(b) {
                let ch = item[i..].chars().next().expect("in bounds");
                if nested && ch == '(' {
                    let within = item[i + 1..].trim_start_matches(|c: char| c == '(' || c.is_whitespace());
                    let query = ["SELECT", "WITH", "VALUES"].iter().any(|w| crate::core::sql_scan::starts_with_keyword(within, w));
                    open.push(query.then(|| {
                        let close = crate::core::sql_scan::matching_close(item, i).unwrap_or(item.len());
                        crate::core::rql::join_write::own_relations(&item[i + 1..close])
                    }));
                } else if nested && ch == ')' {
                    open.pop();
                }
                out.push(ch);
                i += ch.len_utf8();
                continue;
            }
            // The whole dotted name: `v`, `t.v`, `public.t.v`, `t.*`.
            let begin = i;
            let mut names: Vec<(String, bool)> = Vec::new();
            let mut star = false;
            loop {
                if bytes[i] == b'"' {
                    let end = crate::core::sql_scan::quoted_end(bytes, i, b'"');
                    names.push((item.get(i + 1..end.saturating_sub(1)).unwrap_or("").replace("\"\"", "\""), true));
                    i = end.max(i + 1);
                } else {
                    let mut j = i;
                    while j < bytes.len() && (bytes[j].is_ascii_alphanumeric() || bytes[j] == b'_' || bytes[j] >= 0x80) {
                        j += 1;
                    }
                    names.push((item[i..j].to_ascii_lowercase(), false));
                    i = j;
                }
                match (bytes.get(i), bytes.get(i + 1)) {
                    (Some(b'.'), Some(b'*')) => {
                        star = true;
                        i += 2;
                        break;
                    }
                    (Some(b'.'), Some(&next)) if starts(next) => i += 1,
                    _ => break,
                }
            }
            let written = &item[begin..i];
            let before = out.trim_end();
            let after_as = before.to_ascii_uppercase().ends_with(" AS") || before.eq_ignore_ascii_case("AS");
            // An alias, a type, a field of a composite, a function.
            // What follows a value and ends the item is its name.
            let labels = names.len() == 1
                && !star
                && item[i..].trim().is_empty()
                && before.ends_with(|c: char| matches!(c, ')' | ']' | '\'' | '"') || c.is_ascii_digit());
            if after_as || labels || before.ends_with("::") || out.ends_with('.') || bytes.get(i) == Some(&b'(') {
                out.push_str(written);
                continue;
            }
            let column = if star { None } else { names.pop().map(|(name, _)| name) };
            let values = match names.last() {
                None => {
                    let text = text.as_ref().filter(|_| open.iter().any(Option::is_some));
                    // (`"K"` is the row's beside a relation with a `k`.)
                    let spelt = |text: &&crate::core::rql::call_scope::Text<'_>| {
                        column.as_ref().is_some_and(|c| fields.iter().any(|f| f.name == *c))
                            && text.is_spelt_by_none(begin, &|name: &str| read.columns(name))
                    };
                    let text = text.filter(|text| !spelt(text));
                    match text.map_or(Some(false), |text| text.is_own(begin, &|name: &str| read.columns(name))) {
                        Some(true) => {
                            out.push_str(written);
                            continue;
                        }
                        Some(false) => stored,
                        // Taken for the row's, it could be another value.
                        None => {
                            if let Some(column) = column.as_ref().filter(|c| field(fields, c).is_some()) {
                                let message = format!(
                                    "column \"{column}\" in a subquery of RETURNING needs the name of its table: write it as table.{column}"
                                );
                                return Err(("0A000".into(), message));
                            }
                            stored
                        }
                    }
                }
                Some((q, _)) if open.iter().flatten().any(|own| own.iter().any(|r| r.eq_ignore_ascii_case(q))) => {
                    out.push_str(written);
                    continue;
                }
                Some((q, quoted)) if q == row.target || !*quoted && q.eq_ignore_ascii_case(row.target) => stored,
                Some((q, _)) if q == "old" => row.old,
                Some((q, _)) if q == "new" => row.new,
                Some((q, _)) if row.beside.iter().any(|b| b.label == *q) => {
                    out.push_str(written);
                    continue;
                }
                Some(_) if nested => {
                    out.push_str(written);
                    continue;
                }
                Some((q, _)) => return Err(("42P01".into(), crate::core::sql_scan::missing_from_entry(q))),
            };
            let Some(column) = column else {
                out.push_str(&every(values));
                continue;
            };
            if field(fields, &column).is_none() {
                if let Some((q, _)) = names.last() {
                    return Err(("42703".into(), format!("column {q}.{column} does not exist")));
                }
                out.push_str(written);
                continue;
            }
            let another = |b: &Beside| b.columns.iter().any(|(c, _)| c.eq_ignore_ascii_case(&column));
            if names.is_empty() && !nested && row.beside.iter().any(another) {
                return Err(("42702".into(), format!("column reference \"{column}\" is ambiguous")));
            }
            let value = lit(values, &column, out.trim().is_empty() && ends_item(&item[i..]));
            if named.is_none() && out.trim().is_empty() {
                named = Some((column, value.clone()));
            }
            out.push_str(&value);
        }
        // A bare column keeps its name as the output's.
        let has_alias = crate::core::rql::join::find_keyword(item, "AS", 0).is_some();
        Ok(match named {
            Some((name, value)) if !has_alias && out.trim() == value => format!("{} AS {}", out.trim(), quote_ident(&name)),
            _ => out,
        })
    };
    let items = crate::core::sql_scan::split_top_level(list, b',')
        .into_iter()
        .map(project_item)
        .collect::<Result<Vec<String>, Failure>>()?;
    Ok(items.join(", "))
}

/// An `INSERT`'s rows as `(column, value)` lists, the values computed (each
/// expression once): from `VALUES` tuples or from its query, either under
/// the statement's `with` clause. A value for a column the table fills by
/// itself is refused or dropped here, as `OVERRIDING` says: the row is
/// written with that column's own value, which nothing could tell apart.
/// `copied`: the rows are there already, those of a `COPY`. `one_by_one`: see
/// [`tuples_of_insert`].
#[allow(clippy::too_many_arguments)]
async fn insert_rows(
    database: &Arc<Database>,
    state: &mut SessionState,
    head: &str,
    schema: &crate::core::row::schema::TableSchema,
    fields: &[crate::core::row::schema::SchemaField],
    with: &str,
    read_under: Option<crate::core::mvcc::Visibility>,
    copied: Option<Tuples>,
    one_by_one: bool,
    later: Option<&LaterCalls>,
) -> io::Result<Result<Tuples, Failure>> {
    use crate::core::rql::column_default::identity_of;
    use crate::core::rql::lexer_ir::Overriding;
    let (head, overriding) = match crate::core::rql::lexer_ir::split_overriding(head) {
        Ok(split) => split,
        Err(e) => return Ok(Err(("42601".into(), e))),
    };
    let mut rows = match copied {
        Some(rows) => rows,
        None => match tuples_of_insert(database, state, &head, fields, with, read_under, false, one_by_one, later).await? {
            Ok(rows) => rows,
            Err(e) => return Ok(Err(e)),
        },
    };
    let refused = |c: &str| -> Option<Failure> {
        let why = if is_generated(schema, c) {
            "it is a generated column"
        } else if overriding.is_none() && is_always_identity(schema, c) {
            "it is an identity column defined as GENERATED ALWAYS (use OVERRIDING SYSTEM VALUE to override)"
        } else {
            return None;
        };
        Some(("428C9".into(), format!("cannot insert a non-DEFAULT value into column \"{c}\": {why}")))
    };
    let own = |c: &str| overriding == Some(Overriding::User) && identity_of(c, &schema.defaults).is_some();
    let mut ready: Vec<Values> = std::mem::take(&mut rows.ready).collect();
    for row in &mut ready {
        row.retain(|(c, _)| !own(c));
        if let Some(e) = row.iter().find_map(|(c, _)| refused(c)) {
            return Ok(Err(e));
        }
    }
    rows.ready = ready.into_iter();
    // One dropped has no name.
    for column in rows.later.iter_mut().flat_map(|tuple| &mut tuple.columns).filter(|c| !c.is_empty()) {
        if own(column.as_str()) {
            column.clear();
        } else if let Some(e) = refused(column.as_str()) {
            return Ok(Err(e));
        }
    }
    // A query's rows all have the same columns.
    if rows.left() > 0 {
        for column in &mut rows.columns {
            if own(column.as_str()) {
                column.clear();
            } else if let Some(e) = refused(column.as_str()) {
                return Ok(Err(e));
            }
        }
    }
    Ok(Ok(rows))
}

/// [`insert_rows`] as the statement wrote them. `as_caller`: the text is the
/// client's still ([`read_fresh_as_caller`]). `one_by_one`: those of `VALUES`,
/// and those of a query that call a function, are left until each one's turn
/// ([`Tuples::read_next`]); `later` are values taken out of the text.
#[allow(clippy::too_many_arguments)]
async fn tuples_of_insert(
    database: &Arc<Database>,
    state: &mut SessionState,
    head: &str,
    fields: &[crate::core::row::schema::SchemaField],
    with: &str,
    read_under: Option<crate::core::mvcc::Visibility>,
    as_caller: bool,
    one_by_one: bool,
    later: Option<&LaterCalls>,
) -> io::Result<Result<Tuples, Failure>> {
    let in_turn = one_by_one || later.is_some_and(|later| !later.values.is_empty());
    let all_columns: Vec<String> = fields.iter().map(|f| f.name.clone()).collect();
    // The column list, if any, and what follows it.
    let into = crate::core::rql::join::find_keyword(head, "INTO", 0).map(|a| a + 4).unwrap_or(0);
    let after_into = head[into..].trim_start();
    // Past a name, whose quotes may hold a space.
    let past = |text: &str| -> usize {
        let bytes = text.as_bytes();
        let mut i = 0;
        while i < bytes.len() && !bytes[i].is_ascii_whitespace() && bytes[i] != b'(' {
            i = if bytes[i] == b'"' { crate::core::sql_scan::quoted_end(bytes, i, b'"') } else { i + 1 };
        }
        i.min(bytes.len())
    };
    let mut rest = after_into[past(after_into)..].trim_start();
    // `INSERT INTO t AS x`.
    if crate::core::sql_scan::starts_with_keyword(rest, "AS") {
        let alias = rest["AS".len()..].trim_start();
        rest = alias[past(alias)..].trim_start();
    }
    // (`((SELECT …) UNION ALL …)` is a query too.)
    let within = rest.trim_start_matches(|c: char| c == '(' || c.is_whitespace());
    let (columns, source) = if rest.starts_with('(') && !crate::core::sql_scan::starts_with_keyword(within, "SELECT") {
        let close = crate::core::sql_scan::matching_close(rest, 0).unwrap_or(rest.len() - 1);
        let columns: Vec<String> = crate::core::sql_scan::split_top_level(&rest[1..close], b',')
            .into_iter()
            .map(|c| {
                let c = c.trim();
                if c.starts_with('"') { c.trim_matches('"').replace("\"\"", "\"") } else { c.to_ascii_lowercase() }
            })
            .collect();
        (columns, rest[close + 1..].trim_start())
    } else {
        (all_columns.clone(), rest)
    };
    let source = crate::core::sql_scan::after_leading_comments(source);
    let upper = source.to_ascii_uppercase();
    if upper.starts_with("DEFAULT VALUES") {
        return Ok(Ok(Tuples::ready(vec![Vec::new()])));
    }
    let query_text = if upper.starts_with("VALUES") {
        // Each tuple's expressions, computed once, as a query.
        let tuples_text = source[6..].trim();
        let mut tuples = Vec::new();
        let mut at = 0;
        let bytes = tuples_text.as_bytes();
        while at < bytes.len() {
            if bytes[at] == b'(' {
                let close = crate::core::sql_scan::matching_close(tuples_text, at).unwrap_or(bytes.len() - 1);
                tuples.push(&tuples_text[at + 1..close]);
                at = close + 1;
            } else {
                at += 1;
            }
        }
        let mut selects = Vec::new();
        let mut defaults: Vec<Vec<bool>> = Vec::new();
        for (number, tuple) in tuples.into_iter().enumerate() {
            let mut values = crate::core::sql_scan::split_top_level(tuple, b',');
            for (at, value) in values.iter_mut().enumerate() {
                *value = later.and_then(|later| later.value((number, at))).unwrap_or(*value);
            }
            defaults.push(values.iter().map(|v| v.trim().eq_ignore_ascii_case("DEFAULT")).collect());
            let mut items: Vec<String> = values
                .iter()
                .zip(&columns)
                .map(|(v, c)| {
                    let v = v.trim();
                    if v.eq_ignore_ascii_case("DEFAULT") {
                        "NULL".to_string()
                    } else {
                        match field(fields, c).and_then(cast_of) {
                            Some(cast) => format!("CAST(({v}) AS {cast})"),
                            None => v.to_string(),
                        }
                    }
                })
                .collect();
            // What reads a table beside a call taken out does so as of the
            // statement's start.
            let waits = |at: usize| later.is_some_and(|later| later.value((number, at)).is_some());
            let reads = |v: &str| later_calls::asks(v) || !crate::core::rql::functions::called_routines(database, v).is_empty();
            if !one_by_one && in_turn && values.iter().enumerate().any(|(at, v)| !waits(at) && reads(v)) {
                let now: Vec<&str> = items.iter().enumerate().map(|(at, item)| if waits(at) { "NULL" } else { item.as_str() }).collect();
                let select = format!("{with}SELECT {}", now.join(", "));
                let read = Box::pin(async {
                    match as_caller {
                        true => query_resolved_as_caller(database, state, &select, &[]).await,
                        false => query_resolved(database, state, &select).await,
                    }
                });
                let found = match crate::core::rql::statement_snapshot::under(read_under.clone(), read).await? {
                    Ok(found) => found,
                    Err(e) => return Ok(Err(failure(e))),
                };
                let row = found.rows.into_iter().next().unwrap_or_default();
                for (at, value) in row.iter().enumerate().filter(|(at, _)| !waits(*at)) {
                    if let (Some(item), Some(column)) = (items.get_mut(at), columns.get(at)) {
                        *item = literal(value, field(fields, column).and_then(cast_of));
                    }
                }
            }
            selects.push(format!("{with}SELECT {}", items.join(", ")));
        }
        if in_turn {
            let unread = |(select, defaulted): (String, Vec<bool>)| UnreadTuple {
                select,
                columns: columns.iter().zip(defaulted).map(|(c, d)| if d { String::new() } else { c.clone() }).collect(),
            };
            let later = selects.into_iter().zip(defaults).map(unread).collect();
            return Ok(Ok(Tuples { later, ..Tuples::ready(Vec::new()) }));
        }
        let mut out = Vec::new();
        for (select, defaulted) in selects.iter().zip(defaults) {
            let read = Box::pin(async {
                match as_caller {
                    true => query_resolved_as_caller(database, state, select, &[]).await,
                    false => query_resolved(database, state, select).await,
                }
            });
            let rows = match crate::core::rql::statement_snapshot::under(read_under.clone(), read).await? {
                Ok(rows) => rows,
                Err(e) => return Ok(Err(failure(e))),
            };
            let row = rows.rows.into_iter().next().unwrap_or_default();
            out.push(
                columns
                    .iter()
                    .zip(row)
                    .zip(defaulted)
                    .filter(|(_, d)| !d)
                    .map(|((c, v), _)| (c.clone(), v))
                    .collect(),
            );
        }
        return Ok(Ok(Tuples::ready(out)));
    } else {
        trigger_whole::with_before(with, source)
    };
    if in_turn {
        let cast = |at: usize| columns.get(at).and_then(|c| field(fields, c)).and_then(cast_of);
        // (From its own type, whose assignment rounds a fraction.)
        let piece = |at: usize, value: &Option<String>, oid: u32| match cast(at) {
            Some("smallint" | "integer" | "bigint") if matches!(oid, 700 | 701 | 1700) => literal(value, cast_of_oid(oid)),
            cast => literal(value, cast),
        };
        let read = Box::pin(later_calls::rows_with_calls(database, state, with, source, later, one_by_one, as_caller, &piece));
        match crate::core::rql::statement_snapshot::under(read_under.clone(), read).await? {
            Ok(None) => {}
            Ok(Some(rows)) => {
                let unread = |values: Vec<String>| {
                    let value = |(at, value): (usize, &String)| match cast(at) {
                        Some(cast) => format!("CAST(({value}) AS {cast})"),
                        None => value.clone(),
                    };
                    let items: Vec<String> = values.iter().take(columns.len()).enumerate().map(value).collect();
                    let columns = columns.iter().take(items.len()).cloned().collect();
                    UnreadTuple { select: format!("{with}SELECT {}", items.join(", ")), columns }
                };
                let later = rows.into_iter().map(unread).collect();
                return Ok(Ok(Tuples { later, ..Tuples::ready(Vec::new()) }));
            }
            Err(e) => return Ok(Err(e)),
        }
    }
    let query_text = match later.filter(|later| !later.values.is_empty()) {
        Some(later) => match later.put_back(source) {
            Some(whole) => trigger_whole::with_before(with, &whole),
            None => return Ok(Err(("XX000".into(), "a value taken out of an INSERT was not put back".into()))),
        },
        None => query_text,
    };
    let read = Box::pin(HeldWire::of_query(database, state, &query_text, as_caller));
    Ok(match crate::core::rql::statement_snapshot::under(read_under, read).await? {
        Ok(held) => Ok(Tuples::of_held(held, columns)),
        Err(e) => Err(failure(e)),
    })
}

/// The rows of a `COPY … FROM` into a table with triggers for them, kept
/// until all have come: its triggers fire as those of the one statement it
/// is, over all of its rows.
pub(super) struct Copied {
    table: String,
    columns: Vec<String>,
    rows: HeldWire,
}

impl Copied {
    /// For a `COPY` of `columns` into `table`; `None` where no trigger fires
    /// for it.
    pub(super) async fn into(database: &Arc<Database>, state: &SessionState, table: &str, columns: Vec<String>) -> Option<Copied> {
        // (A partitioned table's rows go to its partitions a batch at a time,
        // all of them within one [`OverWrites`].)
        if !triggers::may_have_triggers(database, table).await || database.declared_partitions.contains(table) {
            return None;
        }
        let probe = format!("INSERT INTO {} DEFAULT VALUES", quote_ident(table));
        match firing(database, state, &probe).await {
            Some(Firing::Table { event: Event::Insert, table, triggers: Ok(all) }) if !all.is_empty() => {
                Some(Copied { table, columns, rows: HeldWire::new(database) })
            }
            _ => None,
        }
    }

    /// Adds the rows of `insert`, an `INSERT` of tuples: each value as a
    /// column of its type gives it, or the error of one it does not take.
    pub(super) fn keep<'a>(
        &'a mut self,
        database: &'a Arc<Database>,
        state: &'a mut SessionState,
        insert: &'a str,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = io::Result<Result<(), Failure>>> + Send + 'a>> {
        Box::pin(async move {
        let Some(fields) = database.schema_view(&self.table).map(|view| visible_fields(view.schema())) else {
            return Ok(Err(("42P01".into(), format!("relation \"{}\" does not exist", self.table))));
        };
        let insert = match crate::core::rql::lexer_ir::split_overriding(insert) {
            Ok((insert, _)) => insert,
            Err(e) => return Ok(Err(("42601".into(), e))),
        };
        let mut tuples = match Box::pin(tuples_of_insert(database, state, &insert, &fields, "", None, false, false, None)).await? {
            Ok(tuples) => tuples,
            Err(e) => return Ok(Err(e)),
        };
        loop {
            let row = match tuples.next() {
                Ok(Some(row)) => row,
                Ok(None) => return Ok(Ok(())),
                Err(e) => return Ok(Err(e)),
            };
            if let Err(e) = self.rows.push(&row_message(row.iter().map(|(_, v)| v.as_deref()))) {
                return Ok(Err(failure(e)));
            }
        }
        })
    }

    /// Writes the rows, in the transaction open, by a statement that begins
    /// with `head` (`INSERT INTO t (…) VALUES `): how many were written.
    pub(super) fn write<'a>(
        self,
        database: &'a Arc<Database>,
        state: &'a mut SessionState,
        head: &'a str,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = io::Result<Result<u64, Failure>>> + Send + 'a>> {
        // Hidden: with its statements inside, the type is past the compiler's limit.
        Box::pin(async move {
        let Copied { table, columns, rows } = self;
        // Read again: the client may have taken long to send the rows, and
        // no lock kept a trigger from being made or dropped meanwhile.
        let probe = format!("INSERT INTO {} DEFAULT VALUES", quote_ident(&table));
        let all = match firing(database, state, &probe).await {
            Some(Firing::Table { triggers: Ok(now), .. }) if !now.is_empty() => now,
            Some(Firing::Table { triggers: Err(e), .. }) => return Ok(Err(e)),
            _ => {
                let message = format!("the triggers of \"{table}\" were dropped while this COPY ran: run it again");
                return Ok(Err(("40001".into(), message)));
            }
        };
        // (Read for what it says of the statement, not for its values.)
        let stmt = format!("{head}({})", vec!["NULL"; columns.len()].join(", "));
        let was_internal = std::mem::replace(&mut state.view_internal, true);
        let was_client = std::mem::replace(&mut state.client_text, false);
        let was_capturing = std::mem::replace(&mut state.native_capture, false);
        let kept_result = state.native_result.take();
        let fired = trigger_whole::StatementTriggers::of_statement();
        let mut out = Vec::<u8>::new();
        let ran = async {
            let proposed = Tuples::of_held(rows, columns);
            let wrote = COPIED.scope(std::cell::RefCell::new(Some(proposed)), Box::pin(fire_in_block(
                database, state, &mut out, &stmt, Event::Insert, &table, &all, &[], true, None, "", &fired, None,
            )));
            let tag = match wrote.await? {
                Ok(tag) => tag,
                Err(e) => return Ok(Err(e)),
            };
            Ok::<_, io::Error>(Box::pin(fired.end(database, state)).await?.map(|()| tag))
        };
        let ran: io::Result<Result<String, Failure>> = internal_run(Box::pin(ran)).await;
        state.native_capture = was_capturing;
        state.native_result = kept_result;
        state.view_internal = was_internal;
        state.client_text = was_client;
        Ok(ran?.map(|tag| tag.strip_prefix("INSERT 0 ").and_then(|n| n.trim().parse().ok()).unwrap_or(0)))
        })
    }
}

tokio::task_local! {
    /// The rows of the `COPY` a statement is run for ([`Copied::write`]),
    /// taken by it before any trigger of it fires.
    static COPIED: std::cell::RefCell<Option<Tuples>>;
}

/// Gives `trigger` the names of its `REFERENCING` clause, or says why it takes
/// none there.
async fn names_rows_of(
    database: &Arc<Database>,
    trigger: &mut TriggerDef,
    referencing: &[triggers::Referencing],
    tx: Option<TxId>,
) -> Result<(), triggers::Refusal> {
    if referencing.iter().all(|named| named.table) {
        if !database.has_table(&trigger.table) {
            let message = format!("\"{}\" is a view (DETAIL: Triggers on views cannot have transition tables.)", trigger.table);
            return Err(("42809", message));
        }
        if trigger.row_level {
            let parent = crate::core::rql::declared_partitions::parent_of(database, &trigger.table, tx).await.map_err(|e| ("XX000", e))?;
            if parent.is_some() {
                return Err(("0A000", "ROW triggers with transition tables are not supported on partitions".to_string()));
            }
        }
    }
    trigger.take_tables(referencing)
}

/// `CREATE TRIGGER` and `DROP TRIGGER`.
pub(super) async fn handle_trigger_statement<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    parsed: Result<TriggerStatement, triggers::Refusal>,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let statement = match parsed {
        Ok(statement) => statement,
        Err((code, message)) => return fail_statement(state, stream, code, &message).await,
    };
    let read_only = state.transaction.as_ref().map(|t| t.read_only).unwrap_or(state.default_read_only);
    let tx = state.current_tx();
    match statement {
        TriggerStatement::Create { mut trigger, or_replace, referencing } => {
            if read_only {
                return fail_statement(state, stream, "25006", &read_only_message("CREATE TRIGGER")).await;
            }
            if let Some((code, message)) = view_instead::unfit(database, &trigger, tx).await {
                return fail_statement(state, stream, code, &message).await;
            }
            if !referencing.is_empty() {
                if let Err((code, message)) = Box::pin(names_rows_of(database, &mut trigger, &referencing, tx)).await {
                    return fail_statement(state, stream, code, &message).await;
                }
            }
            let routine = crate::core::rql::functions::load(database, Some(&trigger.function), tx)
                .await
                .unwrap_or_default()
                .into_iter()
                .find(|r| r.arg_types.is_empty());
            let Some(routine) = routine else {
                return fail_statement(state, stream, "42883", &format!("function {}() does not exist", trigger.function)).await;
            };
            if routine.return_type != "trigger" {
                return fail_statement(
                    state,
                    stream,
                    "42P17",
                    &format!("function {} must return type trigger", trigger.function),
                )
                .await;
            }
            // The function runs for whoever writes the table, so who attaches
            // it must be one who may run it.
            if !state.principal.may_administer() && state.role_rights() {
                let rows = match crate::core::rql::privileges::load_shared(database, tx).await {
                    Ok(rows) => rows,
                    Err(e) => {
                        let (code, message) = crate::core::rql::privileges::unreadable("privilege", &e);
                        return fail_statement(state, stream, code, &message).await;
                    }
                };
                if !crate::core::rql::privileges::may_execute(&rows, &state.principal.name, &crate::core::rql::routine_rights::key(&routine)) {
                    return fail_statement(state, stream, "42501", &format!("permission denied for function {}", routine.name)).await;
                }
            }
            // Read now, so a body this cannot run is refused here rather than
            // at the first write.
            if routine.language == crate::core::js::LANGUAGE {
                if let Some((code, message)) = crate::core::js::refusal() {
                    return fail_statement(state, stream, code, &message).await;
                }
            } else if routine.language != "plpgsql" {
                return fail_statement(state, stream, "0A000", "a trigger function must be LANGUAGE plpgsql or javascript").await;
            } else if let Err((code, message)) = triggers::parse_plpgsql(&routine.body) {
                return fail_statement(state, stream, code, &format!("trigger function {}(): {message}", routine.name)).await;
            }
            // Once those who write the table have ended, as in PostgreSQL: a
            // COPY would fire it for its later batches alone.
            let set = [(trigger.table.clone(), crate::core::mvcc::table_locks::TableMode::Exclusive)];
            if let Err(e) = Box::pin(database.lock_names(&set, crate::core::mvcc::owner::ensure())).await {
                return fail_statement(state, stream, sqlstate_for(&e), &e).await;
            }
            let existing = triggers::load(database, Some(&trigger.table), tx).await.unwrap_or_default();
            let exists = existing.iter().any(|t| t.name == trigger.name);
            if exists && !or_replace {
                return fail_statement(
                    state,
                    stream,
                    "42710",
                    &format!("trigger \"{}\" for relation \"{}\" already exists", trigger.name, trigger.table),
                )
                .await;
            }
            // Under UTC it stays as written: a bare constant kept is UTC's.
            if !trigger.when.is_empty() && !crate::core::session_zone::current().is_utc() {
                let when = database.schema_view(&trigger.table).map(|v| when_with_offsets(&trigger.when, &v.schema().fields));
                trigger.when = when.unwrap_or(trigger.when);
            }
            Box::pin(triggers::keep_calls(database, &mut trigger, None, tx)).await;
            if let Err(e) = triggers::store(database, &trigger, exists, tx).await {
                return fail_statement(state, stream, sqlstate_for(&e), &e).await;
            }
            send_command_complete(stream, "CREATE TRIGGER").await
        }
        TriggerStatement::Drop { name, table, if_exists } => {
            if read_only {
                return fail_statement(state, stream, "25006", &read_only_message("DROP TRIGGER")).await;
            }
            let found = triggers::load(database, Some(&table), tx).await.unwrap_or_default();
            match found.iter().find(|t| t.name == name) {
                Some(trigger) => {
                    if let Err(e) = triggers::remove(database, trigger, tx).await {
                        return fail_statement(state, stream, sqlstate_for(&e), &e).await;
                    }
                }
                None if if_exists => {
                    crate::core::notice::push(
                        "NOTICE",
                        "00000",
                        format!("trigger \"{name}\" for relation \"{table}\" does not exist, skipping"),
                    );
                }
                None if !database.has_table(&table) && !matches!(crate::core::rql::views::lookup(database, &table, tx).await, Ok(Some(_))) => {
                    return fail_statement(state, stream, "42P01", &format!("relation \"{table}\" does not exist")).await;
                }
                None => {
                    return fail_statement(
                        state,
                        stream,
                        "42704",
                        &format!("trigger \"{name}\" for table \"{table}\" does not exist"),
                    )
                    .await;
                }
            }
            send_command_complete(stream, "DROP TRIGGER").await
        }
    }
}

/// Table DDL that bears on triggers: a dropped table's triggers go with it,
/// a renamed table's follow it. The error is of what names the table by its
/// oid (`rql::reg_columns`) and did not follow it.
pub(super) async fn after_table_ddl(
    database: &Arc<Database>,
    tx: Option<TxId>,
    ddl: &crate::core::rql::views::TableDdl,
) -> Result<(), String> {
    use crate::core::rql::views::TableDdl;
    let mut followed = Ok(());
    // A renamed table keeps its owner and grants.
    if let TableDdl::Alter { name, rename_to: Some(to) } = ddl
        && database.has_table(to)
        && !database.has_table(name)
    {
        if let Err(e) = crate::core::rql::privileges::rename(database, name, to, tx).await {
            followed = Err(format!("not all that names the table followed it: {e}"));
        }
        // What was granted on its columns' sequences too, which are renamed
        // with it (`block_ddl`).
        for (sequence, table, column) in crate::core::rql::sequence_catalog::implicit_sequences(database) {
            use crate::core::rql::sequence;
            let was = sequence::sequence_name(name, &column);
            if table == *to
                && sequence != was
                && sequence == sequence::sequence_name(to, &column)
                && sequence::explicit(database.id, &was).is_none()
            {
                let _ = crate::core::rql::privileges::rename(database, &was, &sequence, tx).await;
            }
        }
        // Its policies follow it: left behind, RLS stayed on (the marker
        // moved with the grants) with no policy, and every row was hidden.
        for mut policy in crate::core::rql::policies::load(database, Some(name), tx).await.unwrap_or_default() {
            let _ = crate::core::rql::policies::remove(database, name, Some(&policy.name), tx).await;
            policy.table = to.clone();
            let _ = crate::core::rql::policies::store(database, &policy, tx).await;
        }
    }
    // Its partial and expression indexes go with it and follow it.
    if let Err(e) = crate::core::rql::declared_indexes::after_table_ddl(database, tx, ddl).await {
        followed = followed.and(Err(format!("the partial and expression indexes did not follow the statement: {e}")));
    }
    if !database.has_table(triggers::TRIGGER_TABLE) {
        return followed;
    }
    match ddl {
        TableDdl::Drop { names, .. } => {
            for name in names {
                if !database.has_table(name) {
                    let _ = triggers::remove_table(database, name, tx).await;
                }
            }
        }
        TableDdl::Alter { name, rename_to: Some(to) } if database.has_table(to) && !database.has_table(name) => {
            for mut trigger in triggers::load(database, Some(name), tx).await.unwrap_or_default() {
                let _ = triggers::remove(database, &trigger, tx).await;
                trigger.table = to.clone();
                let _ = triggers::store(database, &trigger, false, tx).await;
            }
        }
        _ => {}
    }
    followed
}

#[cfg(test)]
mod tests {
    use super::{javascript_row, javascript_value, keyed, literal, names_a_zone};
    use crate::core::db_type::DbType;
    use crate::core::row::schema::SchemaField;

    /// A boolean's text is read, not taken for FALSE when it is not `t`.
    #[test]
    fn a_boolean_is_written_by_its_text() {
        let written = |v: &str| literal(&Some(v.to_string()), Some("boolean"));
        assert_eq!((written("t"), written("TRUE"), written("f"), written("false")), ("TRUE".into(), "TRUE".into(), "FALSE".into(), "FALSE".into()));
        assert_eq!(written("yes"), "CAST('yes' AS boolean)");
        assert_eq!(written("maybe"), "CAST('maybe' AS boolean)");
    }

    /// A changed member is read by its column's type: a document's JSON, any
    /// other's text, and no number for a boolean.
    #[test]
    fn a_javascript_member_is_read_by_its_column() {
        let value = |kind: DbType, text: Option<&str>, json: &str| {
            let column = SchemaField::new("c".into(), kind, 0, 0, 0, true);
            let member = crate::core::js::ChangedMember {
                name: "c".to_string(),
                text: text.map(str::to_string),
                json: json.to_string(),
                same_as_old: false,
            };
            javascript_value("f", Some(&column), member)
        };
        assert_eq!(value(DbType::JSONB, Some("abc"), "\"abc\"").unwrap().as_deref(), Some("\"abc\""));
        assert_eq!(value(DbType::STRING, Some("abc"), "\"abc\"").unwrap().as_deref(), Some("abc"));
        assert_eq!(value(DbType::STRING, None, "null").unwrap(), None);
        assert_eq!(value(DbType::F64, Some("NaN"), "null").unwrap().as_deref(), Some("NaN"));
        assert_eq!(value(DbType::BOOL, Some("true"), "true").unwrap().as_deref(), Some("t"));
        assert_eq!(value(DbType::BOOL, Some("yes"), "\"yes\"").unwrap().as_deref(), Some("yes"));
        assert_eq!(value(DbType::BOOL, Some("5"), "5").unwrap_err().0, "42804");
        assert_eq!(value(DbType::BOOL, Some("NaN"), "null").unwrap_err().0, "42804");
        assert_eq!(value(DbType::BYTEA, Some("{}"), "{}").unwrap_err().0, "42804");
    }

    /// A `timestamptz` is shown with its offset, a `timestamp` without one.
    #[test]
    fn an_instant_is_shown_with_its_offset() {
        let shown = |text: &str, without_time_zone: bool| {
            let mut column = SchemaField::new("c".into(), DbType::DATETIME, 0, 0, 0, true);
            column.without_time_zone = without_time_zone;
            javascript_row(&vec![("c".to_string(), Some(text.to_string()))], &[column])["c"].clone()
        };
        assert_eq!(shown("2026-12-23 00:11:22.5", false), "2026-12-23 00:11:22.5+00");
        assert_eq!(shown("2026-12-23 00:11:22+00", false), "2026-12-23 00:11:22+00");
        assert_eq!(shown("0044-03-15 00:00:00 BC", false), "0044-03-15 00:00:00+00 BC");
        assert_eq!(shown("2026-12-23 00:11:22.5", true), "2026-12-23 00:11:22.5");
    }

    #[test]
    fn a_zone_is_told_from_a_dates_hyphens() {
        assert!(!names_a_zone("2026-12-23 00:11:22.5"));
        assert!(names_a_zone("2026-12-23 00:11:22+00") && names_a_zone("2026-12-23 00:11:22-05:30"));
    }

    /// Firings are bounded by the stack, not by a number a written cascade
    /// reaches; the number is there for a stack that has no end.
    #[test]
    fn a_cascade_is_as_deep_as_the_stack() {
        let on = |depth: (u32, u32)| {
            std::thread::Builder::new().stack_size(32 << 20).spawn(move || super::too_deep(depth)).unwrap().join().unwrap()
        };
        for fine in [(0, 0), (0, 90), (1, 90), (0, 900), (63, 0)] {
            assert!(!on(fine), "{fine:?}");
        }
        for deep in [(0, super::MAX_FIRING_DEPTH), (super::MAX_FUNCTION_DEPTH, 0)] {
            assert!(on(deep), "{deep:?}");
        }
    }

    /// The keys of a locking read are written as the scan looks them up in
    /// the key's index: no `CAST(… AS …)` in the list.
    #[test]
    fn a_key_list_is_written_for_the_index() {
        let text = |kind: DbType, values: &[&str]| {
            let field = SchemaField::new("k".into(), kind, 0, 0, 0, true);
            let rows: Vec<_> = values.iter().map(|v| vec![Some(v.to_string())]).collect();
            keyed(&[field], &["k".to_string()], "t", &rows).replace('"', "")
        };
        assert_eq!(text(DbType::I32, &["1", "-5"]), "t.k IN ('1'::integer, '-5'::integer)");
        assert_eq!(text(DbType::STRING, &["it's", "a::b"]), "t.k IN ('it''s'::text, 'a::b'::text)");
        assert_eq!(text(DbType::DATETIME, &["2026-01-01 00:00:00+00"]), "t.k IN ('2026-01-01 00:00:00+00'::timestamptz)");
        assert_eq!(text(DbType::BOOL, &["t", "f"]), "t.k IN (TRUE, FALSE)");
        assert_eq!(text(DbType::UUID, &["01a29cb2-2774-7d82-bb9a-000000000001"]), "t.k IN ('01a29cb2-2774-7d82-bb9a-000000000001')");
    }
}
