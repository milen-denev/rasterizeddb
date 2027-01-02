//! A `CHECK` or a generated column that asks more than its row: a function it
//! calls reads a table (`CHECK (g(u) > 5)`), or it names the session (`CHECK
//! (b = current_user)`).
//!
//! A row is judged where no query can run and no session is at hand. What
//! such a call gives for a row is worked out before the row is written, in the
//! transaction of the statement, and stands in the expression's text as a
//! constant; the rest is judged as any other expression is:
//!
//! - an `INSERT` has its row at hand ([`generated_texts`], [`check_texts`]);
//! - an `UPDATE` of such a table is made a row at a time by the listener
//!   ([`writes`]), and what it leaves is worked out before the row is changed
//!   ([`for_update`]);
//! - a statement that works out a value for every row there is (`ALTER … TYPE …
//!   USING g(u)`, a generated column added) asks once for each different set
//!   of arguments, and its scan finds them by those ([`for_rows`]).
//!
//! A row that was not asked for is refused: the expression left in the table
//! holds a query, which nothing that judges a row can read.
//!
//! Other nodes are sent values. A peer that repeats a statement takes the
//! generated values in it, and holds no row to such a check again; a member of
//! a Raft group is sent the rows.
//!
//! A function runs as the role that writes, as a `DEFAULT`'s does
//! (`table_defaults`), and reads what its transaction has written.

use std::borrow::Cow;
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc as StdArc;
use std::sync::atomic::{AtomicBool, Ordering};

use rclite::Arc;

use super::column_default::ColumnDefault;
use super::generated::GeneratedColumn;
use super::stored_calls::{self, Asking, Functions};
use super::table_defaults::{self, Kept};
use super::{executor, kept_rows};
use crate::core::database::Database;
use crate::core::mvcc::TxId;
use crate::core::row::row::{Column, ColumnWritePayload, Row};
use crate::core::row::schema::{SchemaField, TableSchema};

type Boxed<'a, T> = Pin<Box<dyn Future<Output = Result<T, String>> + Send + 'a>>;

/// Each name and its value, as a literal.
type Values = Vec<(String, String)>;

/// The text each named check is judged by; `None` for one that is not to be.
pub(crate) type Judged = Vec<(String, Option<String>)>;

/// What only the listener writes ([`of_rows`]).
pub(super) const INTERNAL: [&str; 1] = ["__rdb_of_rows"];

/// Whether a table opened here has a check or a generated column that calls a
/// function or names the session: no other statement is looked at.
static DECLARED: AtomicBool = AtomicBool::new(false);

/// Notes the client's text of a check or a generated column.
pub(super) fn note(written: &Option<String>) {
    if written.is_some() {
        DECLARED.store(true, Ordering::Relaxed);
    }
}

/// Whether a table opened here may have one that asks.
#[inline]
pub(crate) fn any_declared() -> bool {
    DECLARED.load(Ordering::Relaxed)
}

/// Whether a check or a generated column of `table` asks more than its row.
pub(crate) fn of_table(database: &Database, table: &str) -> bool {
    any_declared() && database.schema_view(table).is_some_and(|view| may_ask(view.schema()) && asks(database.id, view.schema()))
}

/// Whether a check or a generated column of `schema` may ask more than its
/// row.
#[inline]
pub(crate) fn may_ask(schema: &TableSchema) -> bool {
    schema.checks.iter().any(|c| c.written.is_some()) || schema.generated.iter().any(|g| g.written.is_some())
}

/// Whether one does, with its functions as they are now.
pub(crate) fn asks(database: u64, schema: &TableSchema) -> bool {
    schema.checks.iter().any(|c| !c.is_deleted && stored_calls::asks(database, &c.expression, c.written.as_deref()))
        || schema.generated.iter().any(|g| computed_by_asking(database, g))
}

fn computed_by_asking(database: u64, g: &GeneratedColumn) -> bool {
    !g.is_deleted && stored_calls::asks(database, &g.expression, g.written.as_deref())
}

/// The writes of `sql` that change rows of a table which asks: which each is
/// (`policies::RowChecks::part`), and its table. A `MERGE` changes each row by
/// a statement of its own.
pub(crate) fn writes(database: &Database, sql: &str) -> Vec<(Option<usize>, String)> {
    use crate::core::sql_scan::{after_leading_comments, contains_ignore_ascii_case, starts_with_keyword};
    if !any_declared() {
        return Vec::new();
    }
    let verb = after_leading_comments(sql).trim_start();
    let changes = starts_with_keyword(verb, "UPDATE")
        || starts_with_keyword(verb, "WITH") && contains_ignore_ascii_case(sql, b"update")
        || starts_with_keyword(verb, "INSERT") && contains_ignore_ascii_case(sql, b"conflict");
    if !changes {
        return Vec::new();
    }
    super::lock_set::relation_references(sql)
        .into_iter()
        .filter(|r| r.is_written() && of_table(database, &r.name))
        .filter_map(|r| super::policies::write_at(sql, r.span.start))
        .filter(|(part, _)| super::policies::write_of(sql, *part).is_some_and(|(write, _)| updates(write)))
        .collect()
}

/// Whether `write` may change a row that is there.
fn updates(write: &str) -> bool {
    use crate::core::sql_scan::{contains_ignore_ascii_case, starts_with_keyword};
    let write = write.trim_start();
    starts_with_keyword(write, "UPDATE") || starts_with_keyword(write, "INSERT") && contains_ignore_ascii_case(write, b"conflict")
}

// ---------------------------------------------------------------------------
// One call
// ---------------------------------------------------------------------------

/// What calls gave in a statement so far.
#[derive(Default)]
pub(crate) struct Calls {
    /// By the call with its arguments: one answer for the whole statement.
    given: HashMap<String, String>,
    /// The calls, as they are declared, whose function reads nothing a policy
    /// holds the role on, and which it may call; with what was noted of that.
    free: Vec<(String, table_defaults::Allowed)>,
}

/// How many answers a statement keeps, and how long a text of one.
const MOST_GIVEN: usize = 1024;
const LONGEST_GIVEN: usize = 1024;

/// The value of `call`, written `declared`, for a row whose columns hold
/// `values`: a constant. `what` names the check or the column, for an error.
async fn answer(
    database: &Arc<Database>,
    functions: &Functions,
    target: &str,
    what: &str,
    call: &Asking,
    declared: &str,
    values: &[(String, String)],
    kept: &mut Kept,
    tx: TxId,
) -> Result<String, String> {
    let args: Vec<String> = call.args.iter().map(|a| executor::with_values(a, values)).collect::<Result<_, _>>()?;
    if call.is_strict() && args.iter().any(|a| is_null(a)) {
        return call.returned("NULL");
    }
    let said = call.with(&args);
    if let Some(given) = kept.calls.given.get(&said) {
        return Ok(given.clone());
    }
    let whole = ColumnDefault {
        column: what.to_string(),
        expression: functions.put_in(&said)?,
        written: Some(said.clone()),
        is_deleted: false,
        identity: None,
    };
    let allowed = match kept.calls.free.iter().find(|(c, _)| c == declared) {
        Some((_, allowed)) => allowed.clone(),
        None => {
            let allowed = table_defaults::held_to_policies(database, &whole, tx).await.map_err(|e| of_this(e, what))?;
            if allowed.held.is_none() {
                kept.calls.free.push((declared.to_string(), allowed.clone()));
            }
            allowed
        }
    };
    let table_defaults::Allowed { held, notes } = allowed;
    let run = super::statement_snapshot::apart(async {
        let query = match held {
            Some(held) => held,
            None => table_defaults::with_views(database, format!("SELECT ({})", whole.expression.trim()), tx).await?,
        };
        let query = table_defaults::with_session(database, &whole, query, tx).await?;
        table_defaults::answerable(database, query.strip_prefix("SELECT ").unwrap_or(&query))?;
        let reads_itself = super::lock_set::relation_references(&query).iter().any(|r| r.name.eq_ignore_ascii_case(target));
        // It would find the rows this statement has written so far, which
        // PostgreSQL shows a VOLATILE function alone.
        if reads_itself && !stored_calls::calls_volatile(database.id, &said) {
            return Err(format!(
                "0A000: {what} calls a STABLE or IMMUTABLE function that reads \"{target}\" itself, which is not supported: \
                 declare the function VOLATILE"
            ));
        }
        let same = table_defaults::same_for_every_row(database, target, &[], &whole, &query);
        let constant = crate::core::rights::held_apart(notes, &query, executor::substitute_in_subqueries(&query, database, tx))
            .await
            .map_err(|e| e.strip_prefix("subquery failed: ").map(str::to_string).unwrap_or(e))?;
        let constant = constant.trim_start().strip_prefix("SELECT ").unwrap_or(&constant).to_string();
        Ok::<_, String>((table_defaults::without_a_name(&constant).to_string(), same))
    });
    let (constant, same) = run.await.map_err(|e| of_this(e, what))?;
    let given = call.returned(&constant)?;
    if same && said.len() + given.len() <= LONGEST_GIVEN {
        if kept.calls.given.len() >= MOST_GIVEN {
            kept.calls.given.clear();
        }
        kept.calls.given.insert(said, given.clone());
    }
    Ok(given)
}

/// An error of `table_defaults`, which speaks of a `DEFAULT`, for `what`.
fn of_this(error: String, what: &str) -> String {
    error
        .replace(&format!("the DEFAULT of column \"{what}\""), what)
        .replace("a DEFAULT that calls", &format!("{what}, which calls"))
        .replace(": write the column's value", "")
        .replace(": set the value in a BEFORE INSERT trigger", "")
        .replace(", or set the value in a BEFORE INSERT trigger", "")
}

/// Whether `literal` says NULL, of a type or of none.
fn is_null(literal: &str) -> bool {
    let mut text = super::column_default::peel_enclosing_parens(literal);
    if let Some(inner) = text.get(..5).filter(|w| w.eq_ignore_ascii_case("CAST(")).and_then(|_| text[5..].strip_suffix(')')) {
        text = super::column_default::peel_enclosing_parens(match super::join::find_keyword(inner, "AS", 0) {
            Some(at) => &inner[..at],
            None => inner,
        });
    }
    let word = text.split("::").next().unwrap_or(text).trim();
    word.eq_ignore_ascii_case("NULL")
}

/// `written`, the client's text of `what`, with what it asks as constants for
/// a row whose columns hold `values`, and its other calls put in. Its own
/// columns stay as they are.
async fn answered(
    database: &Arc<Database>,
    target: &str,
    what: &str,
    written: &str,
    values: &[(String, String)],
    kept: &mut Kept,
    tx: TxId,
) -> Result<String, String> {
    let Some(functions) = Functions::of_a_write(database.id) else {
        return in_this_session(database, what, written.to_string(), tx);
    };
    let calls = functions.asking(written)?;
    let mut given: Vec<Option<String>> = vec![None; calls.len()];
    // One at a time while the value of the row turns on it: a function that
    // `AND`, `OR` or `CASE` passes over is not run, as in PostgreSQL. What
    // stands for it then is NULL, which decides nothing.
    let mut in_turn = may_pass_over(written);
    while in_turn && given.iter().any(Option::is_none) {
        let text = with_given(written, &calls, &given, |at, call| call.returned(&kept_rows::not_run(at)))?;
        let next = match in_this_session(database, what, functions.put_in(&text)?, tx).and_then(|text| executor::with_values(&text, values)) {
            Ok(text) => next_call(&text),
            Err(_) => Next::Unknown,
        };
        match next {
            Next::Call(at) if given.get(at).is_some_and(Option::is_none) => {
                let call = &calls[at];
                given[at] = Some(answer(database, &functions, target, what, call, &written[call.span.clone()], values, &mut *kept, tx).await?);
            }
            Next::Settled => {
                let text = with_given(written, &calls, &given, |_, call| call.returned("NULL"))?;
                return in_this_session(database, what, functions.put_in(&text)?, tx);
            }
            _ => in_turn = false,
        }
    }
    for (at, call) in calls.iter().enumerate() {
        if given[at].is_none() {
            given[at] = Some(answer(database, &functions, target, what, call, &written[call.span.clone()], values, &mut *kept, tx).await?);
        }
    }
    let text = with_given(written, &calls, &given, |_, call| call.returned("NULL"))?;
    in_this_session(database, what, functions.put_in(&text)?, tx)
}

/// Whether what `written` says may leave a call in it aside.
fn may_pass_over(written: &str) -> bool {
    let holds = |word: &[u8]| crate::core::sql_scan::contains_ignore_ascii_case(written, word);
    holds(b"AND") || holds(b"OR") || holds(b"CASE") || holds(b"COALESCE")
}

/// Whether `error` is one of what a function computed, and not of the
/// statement or the server around it: ended, in conflict, out of room.
fn is_the_functions(error: &str) -> bool {
    let code = crate::pgwire::sqlstate_for(error);
    !["0A", "25", "40", "53", "54", "55", "57", "58"].iter().any(|class| code.starts_with(class))
}

/// `written` with what its `calls` gave, and `other` for each not run.
fn with_given(
    written: &str,
    calls: &[Asking],
    given: &[Option<String>],
    other: impl Fn(usize, &Asking) -> Result<String, String>,
) -> Result<String, String> {
    let mut text = written.to_string();
    for (at, call) in calls.iter().enumerate().rev() {
        let value = match &given[at] {
            Some(value) => value.clone(),
            None => other(at, call)?,
        };
        text.replace_range(call.span.clone(), &value);
    }
    Ok(text)
}

/// What the value of a row turns on.
enum Next {
    /// This call, which was not run.
    Call(usize),
    /// Nothing more: it has a value.
    Settled,
    /// It could not be worked out here.
    Unknown,
}

/// What the value of `text`, an expression of constants, turns on.
fn next_call(text: &str) -> Next {
    let (value, came_to) = kept_rows::coming_to(|| {
        super::expr::parse(&format!("({text})"), &[]).and_then(|expr| super::expr::eval_output(&expr, &Row::default(), &[]))
    });
    match (value, came_to) {
        (_, Some(at)) => Next::Call(at),
        (Ok(_), None) => Next::Settled,
        (Err(_), None) => Next::Unknown,
    }
}

/// `text` with what it names of the session.
pub(crate) fn in_this_session(database: &Database, what: &str, text: String, tx: TxId) -> Result<String, String> {
    if !table_defaults::asks_the_session(&text) {
        return Ok(text);
    }
    let xact = if tx > crate::core::mvcc::transaction::FROZEN_TX {
        database.transactions.top_level(tx)
    } else {
        database.transactions.next_id()
    };
    match crate::pgwire::session_values_put_in(&format!("SELECT ({text})"), xact) {
        Some(Ok(text)) => Ok(text.strip_prefix("SELECT ").map(str::to_string).unwrap_or(text)),
        Some(Err((code, message))) => Err(format!("{code}: {message}")),
        None => Err(format!("0A000: {what} asks the session, and this statement runs in none")),
    }
}

// ---------------------------------------------------------------------------
// A declaration
// ---------------------------------------------------------------------------

/// `written`, a client's text, with a NULL of its type for each call that asks
/// and a value like the session's for each it names: what its declaration is
/// judged by. `None` when it asks nothing. `generated`: every function has to
/// be `IMMUTABLE`.
pub(crate) fn stand_ins<'a>(
    database: &'a Arc<Database>,
    written: Option<&'a str>,
    generated: bool,
    tx: TxId,
) -> Boxed<'a, Option<String>> {
    Box::pin(async move {
        let Some(written) = written else { return Ok(None) };
        let functions = Functions::as_seen(database, tx).await?;
        stood_in(database, &functions, written, generated)
    })
}

/// [`stand_ins`] of a generated expression, with the functions a write sees.
pub(crate) fn stand_ins_now(database: &Database, written: &str) -> Result<Option<String>, String> {
    match Functions::of_a_write(database.id) {
        Some(functions) => stood_in(database, &functions, written, true),
        None => Ok(None),
    }
}

fn stood_in(database: &Database, functions: &Functions, written: &str, generated: bool) -> Result<Option<String>, String> {
    let calls = functions.asking(written)?;
    let mut text = written.to_string();
    for call in calls.iter().rev() {
        if generated && !call.is_immutable() {
            return Err(NOT_IMMUTABLE.to_string());
        }
        // (What PostgreSQL would run and this cannot is said now.)
        table_defaults::answerable(database, &functions.put_in(&written[call.span.clone()])?)
            .map_err(|e| of_this(e, if generated { "a generated column" } else { "a CHECK" }))?;
        text.replace_range(call.span.clone(), &call.returned("NULL")?);
    }
    let text = functions.put_in(&text)?;
    if !table_defaults::asks_the_session(&text) {
        return Ok((!calls.is_empty()).then_some(text));
    }
    if generated {
        return Err(NOT_IMMUTABLE.to_string());
    }
    let query = format!("SELECT ({text})");
    let stands = crate::pgwire::with_session_stand_ins(&query).unwrap_or(query);
    Ok(Some(stands.strip_prefix("SELECT ").map(str::to_string).unwrap_or(stands)))
}

pub(crate) const NOT_IMMUTABLE: &str = "42P17: generation expression is not immutable";

/// Refuses a declaration that asks, in a table whose nodes would not all
/// understand it.
pub(crate) fn may_be_declared(database: &Database, table: &str) -> Result<(), String> {
    #[cfg(feature = "sharding_raft")]
    crate::core::shard::members::may_ask_for_a_row(table)?;
    if database.partitioned_table(table).is_some() {
        return Err(refused_in_parts(table));
    }
    Ok(())
}

pub(crate) fn refused_in_parts(table: &str) -> String {
    format!(
        "0A000: a CHECK or a generated column of \"{table}\" that calls a function reading a table, or names the session, is not \
         supported in a table whose partitions the engine keeps itself"
    )
}

// ---------------------------------------------------------------------------
// A row being written
// ---------------------------------------------------------------------------

/// The text each generated column of `schema` that asks is computed from, for
/// a row whose other columns hold `values`; not those `given` with theirs.
pub(crate) fn generated_texts<'a>(
    database: &'a Arc<Database>,
    schema: &'a TableSchema,
    values: &'a [(String, String)],
    given: &'a [String],
    kept: &'a mut Kept,
    tx: TxId,
) -> Boxed<'a, Values> {
    Box::pin(async move {
        let mut out = Vec::new();
        for g in schema.generated.iter().filter(|g| !given.contains(&g.column) && computed_by_asking(database.id, g)) {
            let what = format!("generated column \"{}\"", g.column);
            let written = g.written.as_deref().unwrap_or(&g.expression);
            out.push((g.column.clone(), answered(database, &schema.name, &what, written, values, &mut *kept, tx).await?));
        }
        Ok(out)
    })
}

/// The text each check of `schema` that asks judges the row `payloads` by.
pub(crate) fn check_texts<'a>(
    database: &'a Arc<Database>,
    schema: &'a TableSchema,
    payloads: &[ColumnWritePayload],
    kept: &'a mut Kept,
    tx: TxId,
) -> Boxed<'a, Judged> {
    // Read before the future is made: the row's bytes are not the statement's
    // to hold across a query.
    let row = asking_checks(database, schema).next().is_some().then(|| {
        let mut row = Row::default();
        for payload in payloads {
            row.columns.push(Column {
                schema_id: crate::core::row::row::schema_id_of(payload.write_order as u64),
                data: payload.data.clone(),
                column_type: payload.column_type.clone(),
            });
        }
        read_by(schema, asking_checks(database, schema).map(|c| written_of(c)))
            .into_iter()
            .map(|field| Ok((field.name.clone(), value_in(&row, field, &schema.fields)?)))
            .collect::<Result<Values, String>>()
    });
    Box::pin(async move {
        let Some(values) = row else { return Ok(Vec::new()) };
        judged(database, schema, &values?, kept, tx).await
    })
}

fn asking_checks<'a>(database: &'a Database, schema: &'a TableSchema) -> impl Iterator<Item = &'a super::check::CheckConstraint> {
    schema.checks.iter().filter(move |c| !c.is_deleted && stored_calls::asks(database.id, &c.expression, c.written.as_deref()))
}

fn written_of(check: &super::check::CheckConstraint) -> &str {
    check.written.as_deref().unwrap_or(&check.expression)
}

/// The checks of `schema` that ask, for a row whose columns hold `values`.
async fn judged(database: &Arc<Database>, schema: &TableSchema, values: &[(String, String)], kept: &mut Kept, tx: TxId) -> Result<Judged, String> {
    // The node that wrote the row has asked them, of its session.
    let repeated = database.replication.is_applying(tx);
    let checks: Vec<_> = asking_checks(database, schema).collect();
    let mut out = Vec::with_capacity(checks.len());
    for check in checks {
        if repeated {
            out.push((check.name.clone(), None));
            continue;
        }
        let what = format!("check constraint \"{}\"", check.name);
        // A bare instant in it is UTC's, as it is kept.
        let said = in_this_zone(written_of(check), &schema.fields);
        out.push((check.name.clone(), Some(answered(database, &schema.name, &what, &said, values, &mut *kept, tx).await?)));
    }
    Ok(out)
}

fn in_this_zone<'a>(text: &'a str, fields: &[SchemaField]) -> Cow<'a, str> {
    if crate::core::session_zone::current().is_utc() {
        return Cow::Borrowed(text);
    }
    crate::core::session_zone::in_utc(|| {
        crate::core::sql_scan::literals_as_instants(text, &|name| super::check::is_instant(fields, name))
    })
}

/// The columns of `schema` that one of `texts` names.
fn read_by<'a, 't>(schema: &'a TableSchema, texts: impl Iterator<Item = &'t str>) -> Vec<&'a SchemaField> {
    let names: Vec<String> = seen(schema).map(|f| f.name.clone()).collect();
    let mut read: Vec<String> = Vec::new();
    for text in texts {
        read.extend(super::check::columns_read(text, &names));
    }
    seen(schema).filter(|f| read.iter().any(|r| r.eq_ignore_ascii_case(&f.name))).collect()
}

fn seen(schema: &TableSchema) -> impl Iterator<Item = &SchemaField> {
    schema.fields.iter().filter(|f| !f.is_deleted && !super::nullable::is_hidden(&f.name))
}

/// The value of `field` in `row`, as a literal of its type.
fn value_in(row: &Row, field: &SchemaField, fields: &[SchemaField]) -> Result<String, String> {
    let text = super::expr::parse(&format!("({})::text", super::views::quote_ident(&field.name)), fields)
        .and_then(|expr| super::expr::eval_output(&expr, row, fields))?;
    Ok(typed(text_in(text).as_deref(), field))
}

fn text_in(value: super::expr::Value) -> Option<String> {
    match value {
        super::expr::Value::Null => None,
        value => Some(super::pg_functions::text_of(&value)),
    }
}

/// `text`, that of a value of `field`, as a literal of the column's type.
fn typed(text: Option<&str>, field: &SchemaField) -> String {
    use crate::core::db_type::DbType as D;
    let quoted = text.map_or_else(|| "NULL".to_string(), crate::core::value_codec::quote_sql);
    let ty = match field.literal_type() {
        D::I16 => "smallint",
        D::I32 => "integer",
        D::I64 => "bigint",
        D::F32 => "real",
        D::F64 => "double precision",
        D::DECIMAL => "numeric",
        D::BOOL => "boolean",
        D::DATE => "date",
        D::TIME => "time",
        D::TIMETZ => "timetz",
        D::TIMESTAMP => "timestamp",
        D::DATETIME => "timestamptz",
        D::INTERVAL => "interval",
        D::UUID => "uuid",
        D::BYTEA => "bytea",
        D::JSONB => "jsonb",
        D::JSONTEXT => "json",
        D::INET => "inet",
        D::CIDR => "cidr",
        D::STRING => "text",
        _ => {
            return match text {
                Some(_) => super::generated::typed_constant(&quoted, field).unwrap_or(quoted),
                None => super::generated::typed_null(field).unwrap_or(quoted),
            };
        }
    };
    format!("CAST({quoted} AS {ty})")
}

// ---------------------------------------------------------------------------
// A row being changed
// ---------------------------------------------------------------------------

/// What an `UPDATE` was told before it changes its row.
pub(crate) struct Answers {
    table: String,
    /// The statement they are for: a foreign key's action may change the same
    /// table by another.
    sql: String,
    checks: Judged,
    /// The values of the generated columns that ask, as literals.
    generated: Values,
    /// What the row held that they were worked out from: one that holds
    /// something else when it is changed would have to be asked for again.
    asked_with: Vec<(SchemaField, String)>,
    /// There was no row to ask for.
    unread: bool,
}

tokio::task_local! {
    static ANSWERS: StdArc<Answers>;
}

impl Answers {
    /// These, for the same `UPDATE` as it reads in `sql`.
    pub(crate) fn of(mut self, sql: &str) -> Self {
        self.sql = sql.to_string();
        self
    }
}

/// Runs `write`, the `UPDATE` that `answers` are for.
pub(crate) fn within<F: Future>(answers: Answers, write: F) -> impl Future<Output = F::Output> {
    ANSWERS.scope(StdArc::new(answers), write)
}

fn told<R>(table: &str, read: impl FnOnce(&Answers) -> R) -> Option<R> {
    ANSWERS.try_with(|a| (a.table == table).then(|| read(a))).ok().flatten()
}

/// Whether [`for_update`] was asked for `sql`, an `UPDATE` of `table`.
pub(crate) fn is_answered(table: &str, sql: &str) -> bool {
    told(table, |a| a.sql == sql).unwrap_or(false)
}

/// The value the running `UPDATE` of `table` gives the generated `column`.
pub(crate) fn generated_value(table: &str, column: &str) -> Option<String> {
    told(table, |a| a.generated.iter().find(|(c, _)| c.eq_ignore_ascii_case(column)).map(|(_, v)| v.clone())).flatten()
}

/// The text the running `UPDATE` of `table` judges its check `name` by; the
/// inner `None` where it is not to be judged.
pub(crate) fn check_text(table: &str, name: &str) -> Option<Option<String>> {
    told(table, |a| a.checks.iter().find(|(c, _)| c == name).map(|(_, text)| text.clone())).flatten()
}

/// Whether the running `UPDATE` of `table` found no row to ask for: one it
/// changes after all came since.
pub(crate) fn found_no_row(table: &str) -> bool {
    told(table, |a| a.unread).unwrap_or(false)
}

/// What the running `UPDATE` of `table` was answered for ([`still_holds`]).
pub(crate) fn asked_with(table: &str) -> Vec<(SchemaField, String)> {
    told(table, |a| a.asked_with.clone()).unwrap_or_default()
}

/// Refuses to change `row`, as it stands, unless it holds what `asked_with`
/// says: another transaction may have changed it since it was asked for.
pub(crate) fn still_holds(asked_with: &[(SchemaField, String)], row: &Row, fields: &[SchemaField]) -> Result<(), String> {
    for (field, literal) in asked_with {
        let held = value_in(row, field, fields)?;
        if !is_same(&held, literal) {
            return Err("40001: could not serialize access due to concurrent update".to_string());
        }
    }
    Ok(())
}

/// Whether two literals of one type are one value: `1.5` and `1.50` are.
fn is_same(one: &str, other: &str) -> bool {
    if one == other {
        return true;
    }
    let none = Row::default();
    super::expr::parse_cond(&format!("{one} = {other}"), &[])
        .and_then(|cond| super::expr::eval_cond(&cond, &none, &[]))
        .unwrap_or(false)
}

/// `sql`, the running `UPDATE` of `table`, as another node is sent it: with
/// the values of the generated columns that ask.
pub(crate) fn noted<'a>(table: &str, sql: Cow<'a, str>) -> Cow<'a, str> {
    let values = told(table, |a| a.generated.clone()).unwrap_or_default();
    if values.is_empty() {
        return sql;
    }
    match with_assigned(&sql, &values) {
        Some(text) => Cow::Owned(text),
        None => sql,
    }
}

/// The `UPDATE` `sql` assigning `values` too, in place of what it assigns
/// those columns.
fn with_assigned(sql: &str, values: &[(String, String)]) -> Option<String> {
    let (head, returning) = match super::lexer_ir::returning_split(sql) {
        Some((head, tail)) => (head, Some(tail)),
        None => (sql, None),
    };
    let set_at = super::join::find_keyword(head, "SET", 0)?;
    let body_at = set_at + "SET".len();
    let end = super::join::find_keyword(head, "WHERE", body_at).unwrap_or(head.len());
    let mut sets: Vec<String> = super::lexer_ct::split_definitions(&head[body_at..end])
        .iter()
        .map(|assignment| assignment.trim().to_string())
        .filter(|assignment| {
            let column = assignment.split('=').next().unwrap_or("").trim().trim_matches('"');
            !values.iter().any(|(name, _)| name.eq_ignore_ascii_case(column))
        })
        .collect();
    sets.extend(values.iter().map(|(name, value)| format!("{} = {value}", super::views::quote_ident(name))));
    let returning = returning.map(|tail| format!(" RETURNING {tail}")).unwrap_or_default();
    Some(format!("{} SET {} {}{returning}", head[..set_at].trim_end(), sets.join(", "), head[end..].trim_start()))
}

/// What the `UPDATE` `sql` of a table that [`may_ask`] is to be told; `None`
/// when nothing it leaves asks. The rows it changes have to be alike in what
/// is asked for: the listener writes them one by one, each locked before.
pub(crate) fn for_update<'a>(database: &'a Arc<Database>, sql: &'a str, schema: &'a TableSchema, tx: TxId) -> Boxed<'a, Option<Answers>> {
    Box::pin(async move {
        let assignments = super::lexer_ur::assignments_of_update(sql).unwrap_or_default();
        let assigned = |name: &str| assignments.iter().find(|(c, _)| c.trim_matches('"').eq_ignore_ascii_case(name)).map(|(_, v)| v.trim());
        let applying = database.replication.is_applying(tx);
        let names: Vec<String> = seen(schema).map(|f| f.name.clone()).collect();
        let reads_assigned = |g: &GeneratedColumn| {
            g.either(|text| super::check::columns_read(text, &names).iter().any(|c| assigned(c).is_some())) || assigned(&g.column).is_some()
        };
        let live = || schema.generated.iter().filter(|g| !g.is_deleted);
        let asks_anew = |g: &&GeneratedColumn| {
            reads_assigned(*g)
                && computed_by_asking(database.id, g)
                // Sent with its value by the node that computed it.
                && !(applying && assigned(&g.column).is_some_and(|v| !v.eq_ignore_ascii_case("DEFAULT")))
        };
        let mut answers = Answers {
            table: schema.name.clone(),
            sql: sql.to_string(),
            checks: Vec::new(),
            generated: Vec::new(),
            asked_with: Vec::new(),
            unread: false,
        };
        let checks: Vec<&str> = asking_checks(database, schema).map(written_of).collect();
        if !live().any(|g| asks_anew(&g)) {
            if checks.is_empty() {
                // (Not with what an UPDATE of this table around it was told.)
                return Ok(told(&schema.name, |_| ()).map(|()| answers));
            }
            // The node that wrote the rows has asked the checks.
            if applying {
                answers.checks = asking_checks(database, schema).map(|c| (c.name.clone(), None)).collect();
                return Ok(Some(answers));
            }
        }
        // The columns to know: those the checks name, and those a generated
        // column among them, or one that asks, is computed from.
        let asked_of = read_by(schema, checks.iter().copied());
        let computed: Vec<&GeneratedColumn> = live()
            .filter(|g| asks_anew(g) || reads_assigned(*g) && asked_of.iter().any(|f| f.name.eq_ignore_ascii_case(&g.column)))
            .collect();
        let is_computed = |name: &str| computed.iter().any(|g| g.column.eq_ignore_ascii_case(name));
        let texts = checks.iter().copied().chain(computed.iter().map(|g| g.written.as_deref().unwrap_or(&g.expression)));
        let known: Vec<&SchemaField> = read_by(schema, texts).into_iter().filter(|f| !is_computed(&f.name)).collect();
        // What those columns hold now, and what the values they are given read.
        let given = |f: &SchemaField| assigned(&f.name).filter(|v| !v.eq_ignore_ascii_case(&f.name));
        let mut there: Vec<&SchemaField> = known.iter().copied().filter(|f| given(*f).is_none()).collect();
        for field in read_by(schema, known.iter().filter_map(|f| given(*f))) {
            if !there.iter().any(|f| f.name == field.name) {
                there.push(field);
            }
        }
        let before = match row_there(database, sql, &there, tx).await? {
            Some(values) => values,
            None => {
                answers.unread = true;
                answers.generated = computed.iter().map(|g| (g.column.clone(), "NULL".to_string())).collect();
                return Ok(Some(answers));
            }
        };
        let mut values: Values = Vec::with_capacity(known.len());
        for field in &known {
            let value = match given(*field) {
                None => before.iter().find(|(n, _)| *n == field.name).map(|(_, v)| v.clone()).unwrap_or_else(|| typed(None, field)),
                Some(value) => new_value(database, schema, field, value, &before)?,
            };
            values.push((field.name.clone(), value));
        }
        answers.asked_with = there.iter().zip(&before).map(|(field, (_, literal))| ((*field).clone(), literal.clone())).collect();
        let mut kept = Kept::default();
        let mut generated: Values = Vec::new();
        for g in &computed {
            let text = if computed_by_asking(database.id, g) {
                let what = format!("generated column \"{}\"", g.column);
                answered(database, &schema.name, &what, g.written.as_deref().unwrap_or(&g.expression), &values, &mut kept, tx).await?
            } else {
                g.current(Some(database.id))?.into_owned()
            };
            let Some(field) = schema.fields.iter().find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(&g.column)) else { continue };
            let literal = executor::generated_literal(&g.column, &executor::with_values(&text, &values)?, &field.db_type)?;
            generated.push((g.column.clone(), literal));
        }
        values.extend(generated.iter().cloned());
        answers.checks = judged(database, schema, &values, &mut kept, tx).await?;
        // (Another generated column is computed as it always is.)
        generated.retain(|(column, _)| live().any(|g| g.column == *column && computed_by_asking(database.id, g)));
        answers.generated = generated;
        Ok(Some(answers))
    })
}

/// What the columns `wanted` hold in the row the `UPDATE` `sql` changes, as
/// literals: in each of its rows, when there are more. `None` when there is
/// no such row.
async fn row_there(database: &Arc<Database>, sql: &str, wanted: &[&SchemaField], tx: TxId) -> Result<Option<Values>, String> {
    let unread = || "0A000: this UPDATE of a table whose CHECK or generated column asks more than its row could not be read".to_string();
    let head = super::lexer_ir::returning_split(sql).map_or(sql, |(head, _)| head);
    let set_at = super::join::find_keyword(head, "SET", 0).ok_or_else(unread)?;
    let update_at = super::join::find_keyword(head, "UPDATE", 0).filter(|at| *at < set_at).ok_or_else(unread)?;
    let target = head[update_at + "UPDATE".len()..set_at].trim();
    let condition = super::join::find_keyword(head, "WHERE", set_at).map_or("", |at| &head[at..]);
    let columns: Vec<String> = wanted.iter().map(|f| format!("({})::text", super::views::quote_ident(&f.name))).collect();
    let list = if columns.is_empty() { "1".to_string() } else { columns.join(", ") };
    let probe = format!("SELECT DISTINCT {list} FROM {target} {condition} LIMIT 2");
    let rows = super::statement_snapshot::apart(executor::rows_of(&probe, database, tx)).await?;
    if rows.len() > 1 {
        return Err("0A000: a CHECK or a generated column of this table calls a function that reads a table, or names the \
                    session: this statement cannot change several of its rows here. Name one row by its primary key"
            .to_string());
    }
    let Some(row) = rows.first() else { return Ok(None) };
    let mut out = Vec::with_capacity(wanted.len());
    for (field, cell) in wanted.iter().zip(row.columns.iter()) {
        let text = (cell.column_type != crate::core::db_type::DbType::NULL).then(|| String::from_utf8_lossy(cell.data.into_slice()).into_owned());
        out.push((field.name.clone(), typed(text.as_deref(), field)));
    }
    Ok(Some(out))
}

/// What `field` holds once it is given `value`, in a row that held `before`.
fn new_value(database: &Database, schema: &TableSchema, field: &SchemaField, value: &str, before: &[(String, String)]) -> Result<String, String> {
    let value = if value.eq_ignore_ascii_case("DEFAULT") {
        match super::column_default::declared_for(&field.name, &schema.defaults).filter(|d| !d.is_deleted) {
            None => return Ok(typed(None, field)),
            Some(default) if executor::constant_default(default) => {
                table_defaults::as_written(super::column_default::value_for_row(default, &field.db_type, database.id)?, &field.db_type)
            }
            Some(_) => {
                return Err(format!(
                    "0A000: SET {} = DEFAULT is not supported here: a CHECK or a generated column that asks more than its row reads the \
                     column. Write its value",
                    field.name
                ));
            }
        }
    } else {
        value.to_string()
    };
    if table_defaults::holds_a_query(&value) || value.trim_start().get(..6).is_some_and(|w| w.eq_ignore_ascii_case("SELECT")) {
        return Err(format!(
            "0A000: SET {} = a query is not supported here: a CHECK or a generated column that asks more than its row reads the \
             column. Write its value",
            field.name
        ));
    }
    // As the column stores it: a literal takes its type, and a number its
    // places.
    let said = executor::with_values(&value, before)?;
    let said = match executor::stored_type(field) {
        Some(ty) => format!("CAST(({said}) AS {ty})"),
        None if super::expr::is_one_literal(said.trim()) => super::generated::typed_constant(said.trim(), field)
            .unwrap_or_else(|| super::generated::as_stored(&said, field)),
        None => said,
    };
    let text = super::expr::parse(&format!("({said})::text"), &[]).and_then(|expr| super::expr::eval_output(&expr, &Row::default(), &[]))?;
    Ok(typed(text_in(text).as_deref(), field))
}

// ---------------------------------------------------------------------------
// Every row there is
// ---------------------------------------------------------------------------

/// How many different sets of arguments a statement asks for.
const MOST_ARGUMENTS: usize = 100_000;

/// `text`, an expression over the columns of `table`, for a scan that works
/// it out for every row there is: each call that asks finds what it gave in
/// what is kept beside it. `None` when none asks. `in_utc`: the scan works it
/// out under UTC, as it does a generated column, whatever the session's zone.
pub(crate) fn for_rows<'a>(
    database: &'a Arc<Database>,
    table: &'a str,
    what: &'a str,
    text: &'a str,
    in_utc: bool,
    tx: TxId,
) -> Boxed<'a, Option<(String, Vec<kept_rows::Kept>)>> {
    Box::pin(async move {
        let left = is_left(text);
        let text = named(text);
        let functions = Functions::as_seen(database, tx).await?;
        let calls = functions.asking(&text)?;
        if calls.is_empty() && !left {
            return Ok(None);
        }
        let mut answers = Kept::default();
        let passes = may_pass_over(&text);
        let mut out = text.clone();
        let mut kept = Vec::with_capacity(calls.len());
        for call in calls.iter().rev() {
            let args: Vec<String> = call.args.iter().map(|a| Ok(format!("({})::text", functions.put_in(a)?))).collect::<Result<_, String>>()?;
            let list = if args.is_empty() { "1".to_string() } else { args.join(", ") };
            let probe = format!("SELECT DISTINCT {list} FROM {} LIMIT {}", super::views::quote_ident(table), MOST_ARGUMENTS + 1);
            let rows = executor::rows_as_of_now(table, &probe, database, tx);
            // An instant's text is its zone's, and the scan looks for it by that.
            let rows = if in_utc && !crate::core::session_zone::current().is_utc() {
                use crate::core::statement_clock::{self, StatementClock};
                let clock = statement_clock::current().unwrap_or_else(|| StatementClock::starting(None));
                statement_clock::scope(StatementClock { zone: Default::default(), ..clock }, rows).await?
            } else {
                rows.await?
            };
            if rows.len() > MOST_ARGUMENTS {
                return Err(format!(
                    "0A000: {what} calls a function that reads a table for more than {MOST_ARGUMENTS} different values, which is not \
                     supported: add a column, and fill it with an UPDATE"
                ));
            }
            let mut given = HashMap::with_capacity(rows.len());
            let mut errors = HashMap::new();
            for row in &rows {
                if let Some(reason) = crate::core::cancel::tripped() {
                    return Err(reason.eval_error().as_str().to_string());
                }
                let texts: Vec<Option<String>> = row
                    .columns
                    .iter()
                    .take(args.len())
                    .map(|c| (c.column_type != crate::core::db_type::DbType::NULL).then(|| String::from_utf8_lossy(c.data.into_slice()).into_owned()))
                    .collect();
                let mut one = Vec::with_capacity(texts.len());
                for (at, text) in texts.iter().enumerate() {
                    one.push(call.passed(at, &text.as_deref().map_or_else(|| "NULL".to_string(), crate::core::value_codec::quote_sql))?);
                }
                let one = call.with_constants(&one);
                // (The table is no target: none of it is written before the
                // last value is there.)
                // An error is the statement's where a row's value turns on
                // the call: `AND`, `OR` and `CASE` may pass over it.
                let value = match answer(database, &functions, "", what, &one, &text[call.span.clone()], &[], &mut answers, tx).await {
                    Ok(value) => value,
                    Err(e) if passes && is_the_functions(&e) => {
                        errors.insert(kept_rows::arguments(texts.iter().map(Option::as_deref)), e);
                        continue;
                    }
                    Err(e) => return Err(e),
                };
                let value = super::expr::parse(&format!("({value})::text"), &[]).and_then(|expr| super::expr::eval_output(&expr, &Row::default(), &[]))?;
                given.insert(kept_rows::arguments(texts.iter().map(Option::as_deref)), text_in(value));
            }
            let found = kept_rows::Kept::with_errors(given, errors);
            let asked: String = args.iter().take(call.args.len()).map(|a| format!(", {a}")).collect();
            out.replace_range(call.span.clone(), &call.returned(&format!("__rdb_kept_rows('{}'{asked})", found.key))?);
            kept.push(found);
        }
        Ok(Some((functions.put_in(&out)?, kept)))
    })
}

tokio::task_local! {
    static FILLED: Values;
}

/// Runs `rewrite`, which works out the generated columns `texts` names from
/// the text beside each.
pub(crate) fn filling<F: Future>(texts: Values, rewrite: F) -> impl Future<Output = F::Output> {
    FILLED.scope(texts, rewrite)
}

/// The text the running rewrite works the generated `column` out from, when
/// that is not its expression.
pub(crate) fn filled(column: &str) -> Option<String> {
    FILLED.try_with(|texts| texts.iter().find(|(c, _)| c.eq_ignore_ascii_case(column)).map(|(_, text)| text.clone())).ok().flatten()
}

/// The `ALTER … USING` `sql` with each call over a column whose function reads
/// a table left for the engine's scan to ask ([`for_rows`]); `None` when it has
/// none. Its EXECUTE was asked before.
pub(crate) async fn of_rows(database: &Arc<Database>, sql: &str, tx: TxId) -> Result<Option<String>, String> {
    let Some(from) = super::join::find_keyword(sql, "USING", 0) else { return Ok(None) };
    let functions = Functions::as_seen(database, tx).await?;
    let mut out = sql.to_string();
    let mut changed = false;
    for call in functions.asking(sql)?.iter().rev().filter(|call| call.span.start > from) {
        // One of constants alone is run once, as in any statement.
        if !call.args.iter().any(|a| super::generated::words_of(a).iter().any(|(_, called)| !called)) {
            continue;
        }
        let name = crate::core::value_codec::quote_sql(&call.with(&[]).trim_end_matches("()").to_string());
        out.replace_range(call.span.clone(), &format!("{}({name}, {})", INTERNAL[0], call.args.join(", ")));
        changed = true;
    }
    Ok(changed.then_some(out))
}

/// `text` with the calls [`of_rows`] left as they were written.
fn named(text: &str) -> String {
    let mut out = text.to_string();
    for call in super::functions::outermost_calls(text, &|n: &str| n == INTERNAL[0]).iter().rev() {
        let Some((name, args)) = call.args.split_first() else { continue };
        let Some(name) = stored_calls::quoted(name) else { continue };
        out.replace_range(call.span.clone(), &format!("{name}({})", args.join(", ")));
    }
    out
}

/// Whether `text` holds a call [`of_rows`] left.
pub(crate) fn is_left(text: &str) -> bool {
    crate::core::sql_scan::contains_ignore_ascii_case(text, INTERNAL[0].as_bytes())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_null_of_any_type_is_told() {
        for text in ["NULL", "(null)", "CAST(NULL AS integer)", "((CAST((NULL) AS text)))", "NULL::timestamptz"] {
            assert!(is_null(text), "{text}");
        }
        for text in ["'NULL'", "CAST('NULL' AS text)", "0", "nullif(1, 1)"] {
            assert!(!is_null(text), "{text}");
        }
    }

    #[test]
    fn one_value_has_more_than_one_literal() {
        assert!(is_same("CAST('1.5' AS numeric)", "CAST('1.50' AS numeric)"));
        assert!(is_same("CAST(NULL AS text)", "CAST(NULL AS text)"));
        assert!(!is_same("CAST('1.5' AS numeric)", "CAST('1.6' AS numeric)"));
        assert!(!is_same("CAST(NULL AS integer)", "CAST('1' AS integer)"));
    }

    #[test]
    fn a_value_takes_the_place_of_what_was_assigned() {
        let values = vec![("g".to_string(), "20".to_string())];
        let sent = |sql: &str| with_assigned(sql, &values).unwrap();
        assert_eq!(sent("UPDATE t SET a = 1, g = g WHERE id = 3"), "UPDATE t SET a = 1, \"g\" = 20 WHERE id = 3");
        assert_eq!(sent("UPDATE t SET a = f(1, 2) WHERE id = 3 RETURNING *"), "UPDATE t SET a = f(1, 2), \"g\" = 20 WHERE id = 3 RETURNING *");
    }

    #[test]
    fn an_error_speaks_of_what_asks() {
        let said = of_this("0A000: the DEFAULT of column \"check constraint \"c\"\" asks the session".to_string(), "check constraint \"c\"");
        assert_eq!(said, "0A000: check constraint \"c\" asks the session");
    }

    #[test]
    fn a_call_left_for_the_scan_is_read_back() {
        assert_eq!(named("coalesce(__rdb_of_rows('g', u, 1), 0)"), "coalesce(g(u, 1), 0)");
        assert!(is_left("USING __rdb_of_rows('g', u)") && !is_left("USING g(u)"));
    }
}
