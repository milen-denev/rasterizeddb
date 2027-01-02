//! A column `DEFAULT` that calls a function which reads a table: `DEFAULT
//! g(2)` with `g` a `SELECT v FROM s WHERE id = $1`.
//!
//! A default is evaluated where a row is made up, with no database at hand
//! (`column_default::value_for_row`), and a query cannot run there. Such a
//! default is worked out before the write instead, in the transaction of the
//! statement, and its value put in the statement's text: the row stores it,
//! and `excluded`, a generated column, a key's check, `RETURNING` and the
//! peers a write is replicated to read the same one.
//!
//! As in PostgreSQL, a function sees what its transaction has written. One
//! whose value may be another for the next row (it draws a random number, or
//! is `VOLATILE` and reads the table being written) is asked for every row,
//! any other once in a statement.
//!
//! So is one that asks the session (`current_user`, `current_setting(…)`,
//! `pg_backend_pid()`), itself or by a function: a row is made up where no
//! session is at hand, and a peer has another.
//!
//! A table is asked [`may_have`] first: whether a default of its calls a
//! `CREATE FUNCTION` function or the session at all, which its open schema
//! says.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};

use rclite::Arc;

use super::column_default::{ColumnDefault, declared_for};
use super::lexer_s1::InsertRowData;
use super::view_marks::Who;
use crate::core::database::Database;
use crate::core::db_type::DbType;
use crate::core::mvcc::TxId;
use crate::core::rights::Rights;
use crate::core::row::schema::{SchemaField, TableSchema};

/// Whether a default of a table opened here calls a function or asks the
/// session: a statement keeps its session's values only then.
static MAY_ASK: AtomicBool = AtomicBool::new(false);

pub(crate) fn may_ask_the_session() -> bool {
    MAY_ASK.load(Ordering::Relaxed)
}

/// Notes that a table opened here may ask the session.
pub(super) fn may_ask_from_now_on() {
    MAY_ASK.store(true, Ordering::Relaxed);
}

/// Whether `expression` names a value of the session, by itself or in the
/// body of a function put in it.
pub(crate) fn asks_the_session(expression: &str) -> bool {
    use crate::core::sql_scan::contains_ignore_ascii_case as contains;
    const WORDS: &[&str] = &["current_user", "current_role", "session_user", "current_catalog"];
    const CALLS: &[&str] = &[
        "current_database", "current_setting", "pg_backend_pid", "txid_current", "pg_current_xact_id", "inet_client_addr", "inet_client_port",
    ];
    if !["current_", "user", "backend_pid", "inet_client_", "txid_current"].iter().any(|part| contains(expression, part.as_bytes())) {
        return false;
    }
    // (`user` is a column's name in a query, as `session_values` reads it.)
    let queries = contains(expression, b"from");
    super::generated::words_of(expression).iter().any(|(word, called)| {
        let among = |list: &[&str]| list.iter().any(|w| w.eq_ignore_ascii_case(word));
        match called {
            true => among(CALLS),
            false => among(WORDS) || !queries && word.eq_ignore_ascii_case("user"),
        }
    })
}

/// Marks a default that asks the session as one worked out before the write:
/// by its client's text, kept as that of one that calls a function is.
pub(super) fn mark(expression: &str, written: &mut Option<String>) {
    if written.is_none() && asks_the_session(expression) {
        *written = Some(expression.to_string());
    }
    if written.is_some() {
        MAY_ASK.store(true, Ordering::Relaxed);
    }
}

/// Whether one of `defaults` may read a table or ask the session.
#[inline]
pub(crate) fn may_have(defaults: &[ColumnDefault]) -> bool {
    defaults.iter().any(|d| d.written.is_some())
}

/// Whether `default` reads a table or asks the session, with its functions as
/// they are now.
pub(crate) fn reads(database: u64, default: &ColumnDefault) -> bool {
    !default.is_deleted
        && default.identity.is_none()
        && default.written.is_some()
        && (super::stored_calls::runs_a_query(database, &default.expression, default.written.as_deref()) || asks_now(database, default))
}

/// [`asks_the_session`] of `default`, with its functions as they are now.
pub(crate) fn asks_now(database: u64, default: &ColumnDefault) -> bool {
    !default.is_deleted
        && default.identity.is_none()
        && default.written.is_some()
        && default.current(database).is_ok_and(|expression| asks_the_session(&expression))
}

/// Whether `expression` holds a query in parentheses.
pub(crate) fn holds_a_query(expression: &str) -> bool {
    opens(expression, &["SELECT", "WITH", "VALUES", "TABLE"])
}

/// Whether a parenthesis in `text` opens with one of `words`.
fn opens(text: &str, words: &[&str]) -> bool {
    use crate::core::sql_scan::{after_leading_comments, skip_comment, skip_quoted, starts_with_keyword};
    let bytes = text.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if let Some(end) = skip_comment(bytes, i).or_else(|| skip_quoted(bytes, i)) {
            i = end.max(i + 1);
            continue;
        }
        if bytes[i] == b'(' {
            let inside = after_leading_comments(&text[i + 1..]);
            // (`values` is a column's name as well, until a row follows it.)
            let opened = words.iter().any(|word| {
                starts_with_keyword(inside, word)
                    && (*word != "VALUES" || after_leading_comments(&inside[word.len()..]).starts_with('('))
            });
            if opened {
                return true;
            }
        }
        i += 1;
    }
    false
}

/// What PostgreSQL says of a query written in a `DEFAULT` itself.
const NO_SUBQUERY: &str = "cannot use subquery in DEFAULT expression";

/// The refusal of the declaration `sql` when a `DEFAULT`, a `CHECK`, a
/// generation expression or an index's expression in it holds a query of its
/// own. Asked before the subqueries of a statement are run and their values
/// put in it: the value of that moment was the default of every row, and what
/// every later row was checked against. (Not `ALTER … USING` nor an index's
/// predicate: the calls in those are put in by now, and a function may read a
/// table.)
pub(crate) fn written_query_refusal(sql: &str) -> Option<(&'static str, &'static str)> {
    use crate::core::sql_scan::{
        after_leading_comments, is_identifier_byte, matching_close, skip_comment, skip_quoted, starts_with_keyword,
    };
    if !super::stored_calls::is_declaration(sql) {
        return None;
    }
    let sql = after_leading_comments(sql);
    let second = sql.split_whitespace().nth(1).unwrap_or_default();
    if starts_with_keyword(sql, "CREATE") && (second.eq_ignore_ascii_case("INDEX") || second.eq_ignore_ascii_case("UNIQUE")) {
        return holds_a_query(sql).then_some(("0A000", "cannot use subquery in index expression"));
    }
    let bytes = sql.as_bytes();
    let mut at = 0;
    // The word before the one at `at`.
    let mut before: &[u8] = b"";
    while at < bytes.len() {
        if let Some(past) = skip_comment(bytes, at).or_else(|| skip_quoted(bytes, at)) {
            at = past.max(at + 1);
            continue;
        }
        let word = bytes[at..].iter().take_while(|b| is_identifier_byte(**b)).count();
        if word == 0 {
            if !bytes[at].is_ascii_whitespace() {
                before = b"";
            }
            at += 1;
            continue;
        }
        let this = &bytes[at..at + word];
        let earlier = std::mem::replace(&mut before, this);
        let in_parentheses = if this.eq_ignore_ascii_case(b"CHECK") {
            Some("cannot use subquery in check constraint")
        } else if this.eq_ignore_ascii_case(b"AS")
            && (earlier.eq_ignore_ascii_case(b"ALWAYS") || earlier.eq_ignore_ascii_case(b"EXPRESSION"))
        {
            Some("cannot use subquery in column generation expression")
        } else {
            None
        };
        if let Some(message) = in_parentheses {
            let rest = after_leading_comments(&sql[at + word..]);
            if rest.starts_with('(')
                && matching_close(rest, 0).is_some_and(|close| holds_a_query(&rest[..=close]))
            {
                return Some(("0A000", message));
            }
            at += word;
            continue;
        }
        if !this.eq_ignore_ascii_case(b"DEFAULT") {
            at += word;
            continue;
        }
        // To the comma or the parenthesis that ends the column.
        let (mut end, mut depth) = (at + word, 0usize);
        while end < bytes.len() {
            if let Some(past) = skip_comment(bytes, end).or_else(|| skip_quoted(bytes, end)) {
                end = past.max(end + 1);
                continue;
            }
            match bytes[end] {
                b'(' => depth += 1,
                b')' if depth == 0 => break,
                b')' => depth -= 1,
                b',' if depth == 0 => break,
                _ => {}
            }
            end += 1;
        }
        // (Its constraints, a `CHECK` among them, are not the default.)
        let (_, expression) = super::column_default::split_clause(&sql[at..end]);
        if expression.is_some_and(|e| holds_a_query(&e)) {
            return Some(("0A000", NO_SUBQUERY));
        }
        at += word;
    }
    None
}

/// `column_default::validate` for a default that calls functions: `written`
/// is its client's text, `expression` that with the calls put in. One that
/// reads a table is judged by what can be told without running it.
pub(crate) fn validate(
    database: &Database,
    expression: &str,
    written: Option<&str>,
    db_type: &DbType,
) -> Result<(), String> {
    let Some(written) = written.filter(|_| holds_a_query(expression)) else {
        // Its value is another session's by the time it is one: only what it
        // is made of is judged.
        if asks_the_session(expression) {
            let query = format!("SELECT ({})", expression.trim());
            let stands = crate::pgwire::with_session_stand_ins(&query).unwrap_or(query);
            let stands = stands.strip_prefix("SELECT ").unwrap_or(&stands);
            return super::expr::parse(stands, &[]).map(|_| ());
        }
        return super::column_default::validate(expression, db_type);
    };
    if holds_a_query(written) {
        return Err(format!("0A000: {NO_SUBQUERY}"));
    }
    answerable(database, expression)
}

/// PostgreSQL's 42804 for a `DEFAULT` that is a value of the session, for the
/// column `column`, whose type does not take one: a text there is no number.
pub(crate) fn mistyped(expression: &str, column: &str, db_type: &DbType) -> Option<String> {
    let from = session_type(expression)?;
    let to = match db_type {
        DbType::I16 => "smallint",
        DbType::I32 => "integer",
        DbType::I64 => "bigint",
        DbType::F32 => "real",
        DbType::F64 => "double precision",
        DbType::DECIMAL => "numeric",
        DbType::BOOL => "boolean",
        DbType::DATE => "date",
        DbType::TIME => "time without time zone",
        DbType::TIMETZ => "time with time zone",
        DbType::TIMESTAMP => "timestamp without time zone",
        DbType::DATETIME => "timestamp with time zone",
        DbType::INTERVAL => "interval",
        DbType::UUID => "uuid",
        DbType::BYTEA => "bytea",
        DbType::JSONB => "jsonb",
        DbType::JSONTEXT => "json",
        _ => return None,
    };
    let numbers = matches!(from, "integer" | "bigint")
        && matches!(db_type, DbType::I16 | DbType::I32 | DbType::I64 | DbType::F32 | DbType::F64 | DbType::DECIMAL);
    (!numbers).then(|| format!("42804: column \"{column}\" is of type {to} but default expression is of type {from}"))
}

/// The type of `expression` where the whole of it is one value of the session.
fn session_type(expression: &str) -> Option<&'static str> {
    let text = super::column_default::peel_enclosing_parens(expression);
    let word = text.split('(').next().unwrap_or(text).trim().to_ascii_lowercase();
    if word.len() < text.len() {
        let open = text.find('(')?;
        if crate::core::sql_scan::matching_close(text, open)? + 1 != text.len() {
            return None;
        }
        return Some(match word.as_str() {
            "current_database" => "name",
            "current_setting" => "text",
            "pg_backend_pid" | "inet_client_port" => "integer",
            "txid_current" => "bigint",
            "inet_client_addr" => "inet",
            _ => return None,
        });
    }
    matches!(word.as_str(), "current_user" | "current_role" | "session_user" | "user" | "current_catalog").then_some("name")
}

/// Refuses what [`compute`] cannot run.
pub(super) fn answerable(database: &Database, expression: &str) -> Result<(), String> {
    if opens(expression, &["WITH"]) {
        return Err(
            "0A000: a DEFAULT that calls a function whose body has a WITH clause is not supported: write the function \
             without it, or set the value in a BEFORE INSERT trigger"
                .to_string(),
        );
    }
    let parent = super::lock_set::relation_references(&format!("SELECT {expression}"))
        .into_iter()
        .find(|r| database.declared_partitions.contains(&r.name));
    match parent {
        Some(parent) => Err(format!(
            "0A000: a DEFAULT that calls a function reading the partitioned table \"{}\" is not supported: set the value \
             in a BEFORE INSERT trigger",
            parent.name
        )),
        None => Ok(()),
    }
}

/// What one statement has worked out so far.
#[derive(Default)]
pub(crate) struct Kept {
    /// The other tables the statement writes: a partitioned table and its
    /// partitions, each of which may be written by a statement of its own.
    tables: Vec<String>,
    /// The columns whose default is one value for the whole statement, that
    /// default ([`text_of`]: a partition may have one of its own) and the
    /// value.
    values: Vec<(String, String, String)>,
    /// The columns whose default the role was found to be allowed, that
    /// default, and what was found.
    allowed: Vec<(String, String, Allowed)>,
    /// What the calls of a `CHECK` or a generated column gave (`rql::asked`).
    pub(super) calls: super::asked::Calls,
}

impl Kept {
    /// For a statement that writes all of `tables`.
    pub(crate) fn of(tables: Vec<String>) -> Self {
        Kept { tables, ..Default::default() }
    }
}

/// What a role was asked for a default's queries, and allowed
/// ([`held_to_policies`]).
#[derive(Clone, Default)]
pub(super) struct Allowed {
    /// Those queries with the policies in them, where one holds the role or
    /// an owner ([`Held::As`]).
    pub(super) held: Option<String>,
    /// What they may open, which the statement itself was not asked for.
    pub(super) notes: Option<std::sync::Arc<Rights>>,
}

/// A default as its client wrote it.
fn text_of(default: &ColumnDefault) -> &str {
    default.written.as_deref().unwrap_or(&default.expression)
}

/// The value of `default`, which [`reads`] a table, for `field` of the table
/// `target`, as an `INSERT` of `target` writes it.
///
/// Boxed with its type hidden: it runs a query from inside the statement
/// path, which would otherwise hold itself.
pub(crate) fn value<'a>(
    database: &'a Arc<Database>,
    target: &'a str,
    default: &'a ColumnDefault,
    field: &'a SchemaField,
    kept: &'a mut Kept,
    tx: TxId,
) -> Pin<Box<dyn Future<Output = Result<String, String>> + Send + 'a>> {
    Box::pin(async move {
        let text = text_of(default);
        if let Some((_, _, literal)) = kept.values.iter().find(|(column, of, _)| *column == default.column && of == text) {
            return Ok(literal.clone());
        }
        let allowed = match kept.allowed.iter().find(|(column, of, _)| *column == default.column && of == text) {
            Some((_, _, allowed)) => allowed.clone(),
            None => {
                let allowed = held_to_policies(database, default, tx).await?;
                kept.allowed.push((default.column.clone(), text.to_string(), allowed.clone()));
                allowed
            }
        };
        let (literal, same) = compute(database, target, &kept.tables, default, allowed, field, tx).await?;
        if same {
            kept.values.push((default.column.clone(), text.to_string(), literal.clone()));
        }
        Ok(literal)
    })
}

/// Runs the queries of `default`: its value, and whether it is the same for
/// every row of the statement. `allowed` is what [`held_to_policies`] found.
async fn compute(
    database: &Arc<Database>,
    target: &str,
    beside: &[String],
    default: &ColumnDefault,
    allowed: Allowed,
    field: &SchemaField,
    tx: TxId,
) -> Result<(String, bool), String> {
    // Its own snapshot, as each query of a function takes one: the rows this
    // statement has written so far are in it.
    super::statement_snapshot::apart(async move {
        let query = match allowed.held {
            Some(held) => held,
            None => {
                let expression = default.current(database.id)?;
                with_views(database, format!("SELECT ({})", expression.trim()), tx).await?
            }
        };
        let query = with_session(database, default, query, tx).await?;
        answerable(database, query.strip_prefix("SELECT ").unwrap_or(&query))?;
        let same = same_for_every_row(database, target, beside, default, &query);
        let run = super::executor::substitute_in_subqueries(&query, database, tx);
        let constant = crate::core::rights::held_apart(allowed.notes, &query, run)
            .await
            .map_err(|e| e.strip_prefix("subquery failed: ").map(str::to_string).unwrap_or(e))?;
        let constant = constant.trim_start().strip_prefix("SELECT ").unwrap_or(&constant);
        let constant = without_a_name(constant);
        let literal = super::column_default::evaluate(constant, &field.db_type, database.id)?;
        Ok::<_, String>((as_written(literal, &field.db_type), same))
    })
    .await
}

/// `item`, a select item, without the name a rewrite gave it: a function's
/// call is answered under the function's.
pub(super) fn without_a_name(item: &str) -> &str {
    match super::join::find_keyword(item, "AS", 0) {
        Some(at) => item[..at].trim_end(),
        None => item,
    }
}

/// `query`, that of `default`, with what it asks of the session in it.
pub(super) async fn with_session(database: &Arc<Database>, default: &ColumnDefault, query: String, tx: TxId) -> Result<String, String> {
    if !asks_the_session(&query) {
        return Ok(query);
    }
    if crate::pgwire::with_user(&query, "").is_some() && names_an_owner(database, text_of(default), tx).await? {
        return Err(format!(
            "0A000: the DEFAULT of column \"{}\" calls a SECURITY DEFINER function that names current_user, which is not \
             supported: write the column's value, or name session_user in the function",
            default.column
        ));
    }
    let xact = match in_block(tx) {
        Some(tx) => database.transactions.top_level(tx),
        None => database.transactions.next_id(),
    };
    match crate::pgwire::session_values_put_in(&query, xact) {
        Some(text) => text.map_err(said),
        None => Err(format!(
            "0A000: the DEFAULT of column \"{}\" asks the session, and this statement runs in none: write the column's value",
            default.column
        )),
    }
}

/// Whether `current_user` may be an owner's in what `written` calls: a
/// `SECURITY DEFINER` function is among it, and one of them names the user.
async fn names_an_owner(database: &Arc<Database>, written: &str, tx: TxId) -> Result<bool, String> {
    use super::{functions, privileges};
    let tx = in_block(tx);
    let mut reached = functions::called_routines(database, written);
    if reached.is_empty() {
        return Ok(false);
    }
    let rows = privileges::load_shared(database, tx).await.map_err(|e| said(privileges::unreadable("privilege", &e)))?;
    if !rows.iter().any(|r| r.privilege == privileges::DEFINER) {
        return Ok(false);
    }
    let all = functions::load(database, None, tx).await?;
    let (mut definer, mut names, mut at) = (false, false, 0);
    while let Some(name) = reached.get(at).cloned() {
        at += 1;
        definer |= privileges::is_definer(&rows, &format!("@function:{name}"));
        for routine in all.iter().filter(|r| r.name == super::overloads::own_name(&name)) {
            names |= crate::pgwire::with_user(&routine.body, "").is_some();
            for called in functions::called_routines(database, &routine.body) {
                if !reached.contains(&called) {
                    reached.push(called);
                }
            }
        }
    }
    Ok(definer && names)
}

/// Refuses `text`, a default's query with its views in it, where one of them
/// reads a catalogue of the engine's. (What a rollup reads its rows from was
/// put there with its view; no function's body may name it,
/// `stored_calls::current`.)
fn reads_no_catalogue(text: &str) -> Result<(), String> {
    let asked = text.replace(super::rollups::STORE, "rollup_");
    super::privileges::kept_expression_refusal(&asked).map_or(Ok(()), |refusal| Err(said(refusal)))
}

/// `query` with the views it reads as their queries.
pub(super) async fn with_views(database: &Arc<Database>, query: String, tx: TxId) -> Result<String, String> {
    use super::{functions, views};
    let tx = in_block(tx);
    // A function reads the caller's temporary relations before the permanent
    // ones, wherever it is called.
    let query = crate::pgwire::in_a_default(database, &query).map_or(query, |(named, _)| named);
    let Some(expanded) = views::expand(database, &query, tx, views::ExpandOptions::default()).await.map_err(said)? else {
        return Ok(query);
    };
    // A function a view's query calls, as the view's.
    let text = functions::inline_calls(database, &expanded, tx, None, false, &[]).await.map_err(said)?.unwrap_or(expanded);
    reads_no_catalogue(&text)?;
    // New text: the rewrites every statement's text gets.
    crate::pgwire::rewrite_statement_text(database, &text).map(|text| text.into_owned()).map_err(said)
}

/// Whether `default`, whose queries are `query`, has one value for every row
/// a statement writes to `target` and to the tables `beside` it.
pub(super) fn same_for_every_row(database: &Database, target: &str, beside: &[String], default: &ColumnDefault, query: &str) -> bool {
    use crate::core::sql_scan::contains_ignore_ascii_case;
    let draws = super::replicated_values::calls_volatile(query)
        || query.contains(crate::core::js::CALL_FUNCTION)
        || ["nextval", "setval", "uuid_generate_v4", "uuidv4"]
            .iter()
            .any(|name| contains_ignore_ascii_case(query, name.as_bytes()));
    if draws {
        return false;
    }
    let is_written = |name: &str| name.eq_ignore_ascii_case(target) || beside.iter().any(|t| t.eq_ignore_ascii_case(name));
    !super::stored_calls::calls_volatile(database.id, text_of(default))
        || !super::lock_set::relation_references(query).iter().any(|r| is_written(&r.name))
}

/// A default's value as any statement may write it.
pub(crate) fn as_written(literal: String, db_type: &DbType) -> String {
    if literal.eq_ignore_ascii_case("NULL") {
        return "NULL".to_string();
    }
    match db_type {
        // The 1 or 0 only an INSERT's encoder reads as a boolean.
        DbType::BOOL => match literal.trim_matches('\'').to_ascii_lowercase().as_str() {
            "1" | "t" | "true" => "TRUE".to_string(),
            "0" | "f" | "false" => "FALSE".to_string(),
            _ => literal,
        },
        // `NaN`, `Infinity`: no number a statement can write bare.
        DbType::F32 | DbType::F64 | DbType::DECIMAL if literal.trim_start_matches('-').starts_with(|c: char| c.is_ascii_alphabetic()) => {
            format!("'{literal}'")
        }
        _ => literal,
    }
}

/// Holds the role that writes to what the function of `default` needs, as a
/// query calling it is held: EXECUTE, and the privileges of what it reads, a
/// `SECURITY DEFINER` one with its owner's. For one who runs `default` as it
/// is stored: refused where a policy holds what it reads.
pub(crate) fn allowed<'a>(
    database: &'a Arc<Database>,
    default: &'a ColumnDefault,
    tx: TxId,
) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'a>> {
    Box::pin(async move {
        match held_to_policies(database, default, tx).await?.held {
            None => Ok(()),
            Some(_) => Err(unheld(default)),
        }
    })
}

/// [`allowed`], and the queries of `default` with the policies of what they
/// read in them, where one holds the role.
pub(super) fn held_to_policies<'a>(
    database: &'a Arc<Database>,
    default: &'a ColumnDefault,
    tx: TxId,
) -> Pin<Box<dyn Future<Output = Result<Allowed, String>> + Send + 'a>> {
    // A read of the engine's own: not the statement's snapshot.
    Box::pin(super::statement_snapshot::apart(may_use(database, default, tx)))
}

/// Why the value of `default` cannot be worked out here.
fn unheld(default: &ColumnDefault) -> String {
    format!(
        "0A000: the DEFAULT of column \"{}\" calls a function that reads a table with row security, which is not \
         supported here: write the column's value",
        default.column
    )
}

/// The same where one of the session's temporary relations is in the way.
fn over_a_temporary(default: &ColumnDefault) -> String {
    format!(
        "0A000: the DEFAULT of column \"{}\" calls a function that reads a temporary relation of this session, which is not \
         supported here: write the column's value",
        default.column
    )
}

async fn may_use(database: &Arc<Database>, default: &ColumnDefault, tx: TxId) -> Result<Allowed, String> {
    use super::functions;
    use crate::pgwire::privilege_statements;
    let Some((role, superuser)) = crate::core::ledger_hooks::session() else { return Ok(Allowed::default()) };
    let tx = in_block(tx);
    // A superuser may call and read anything. What a view reads, and a
    // `SECURITY DEFINER` function, is held to its owner's policies all the same.
    if superuser {
        let rows = super::privileges::load_shared(database, tx).await.map_err(|e| said(super::privileges::unreadable("privilege", &e)))?;
        if !rows.iter().any(|r| r.privilege == super::policies::RLS) {
            return Ok(Allowed::default());
        }
    }
    let notes = if superuser { None } else { crate::core::rights::notes_apart(&role) };
    let asked = (!superuser).then_some(role.as_str());
    let written = default.written.as_deref().unwrap_or(&default.expression);
    let mut text = crate::core::sql_scan::fold_core_statement(&format!("SELECT ({})", written.trim())).into_owned();
    if let Some(put_in) = functions::inline_calls(database, &text, tx, asked, true, &[]).await.map_err(said)? {
        text = put_in;
    }
    if !superuser
        && !super::lock_set::relation_references(&text).is_empty()
        && let Some(refusal) = privilege_statements::check_role_noted(database, &role, tx, &text, notes.as_deref()).await
    {
        return Err(said(refusal));
    }
    if let Some(refusal) = privilege_statements::definer_refusal_of(database, asked, tx, &text, crate::core::rql::read_as::Temporaries::Unseen).await {
        return Err(said(refusal));
    }
    // What the views and the `SECURITY DEFINER` functions in it read is their
    // owners' to allow, who were asked.
    if let Some(notes) = &notes {
        notes.lend(&text);
    }
    // (What policies hold in the query of a temporary view is not told here.)
    let temporary = crate::pgwire::in_a_default(database, &text).map(|(_, views)| views);
    if temporary == Some(true) && !superuser {
        return Err(over_a_temporary(default));
    }
    match held_text(database, Who { role: role.clone(), superuser }, &text, tx, notes.as_deref()).await? {
        Held::No => Ok(Allowed { held: None, notes }),
        Held::As(_) if temporary.is_some() => Err(over_a_temporary(default)),
        Held::As(text) => Ok(Allowed { held: Some(text), notes }),
        Held::Unknown => Err(unheld(default)),
    }
}

/// What the policies make of the queries of a default.
enum Held {
    /// None holds the role on what they read.
    No,
    /// The queries with the policies in them.
    As(String),
    /// What they read, or what a policy asks, cannot be told here.
    Unknown,
}

/// `text`, which runs as `who`, with the policies in it that hold a role on a
/// table it reads: `who` itself, or the owner of a view or a function in it.
/// `who` is asked for the functions a view calls, which are the reader's to be
/// allowed, and each owner for what a function of its own calls; for what
/// `text` names itself they were asked before. Which tables no policy holds,
/// and which are held in what it gives, is noted in `notes`.
async fn held_text(database: &Arc<Database>, who: Who, text: &str, tx: Option<TxId>, notes: Option<&Rights>) -> Result<Held, String> {
    use super::{functions, policies, read_as, views};
    let marks = super::view_marks::Marks::new(database);
    let reader = read_as::Reader { who: who.clone(), apart: false };
    let read = std::sync::atomic::AtomicUsize::new(0);
    let asked = (!who.superuser).then_some(who.role.as_str());
    let sequences = super::sequence::session::asked();
    let bodies = read_as::Bodies { marks: &marks, reader: &reader, callers: false, ask: read_as::Ask::Deeper, temporaries: read_as::Temporaries::Unseen, within: &[], read: &read, writers: &[], asked: sequences.as_deref() };
    let mut text = text.to_string();
    match functions::inline_calls_as(database, &text, tx, asked, &bodies).await {
        Ok(None) => {}
        Ok(Some(inlined)) => text = inlined,
        // What that function reads is not known here.
        Err(("0A000", _)) => return Ok(Held::Unknown),
        Err(refusal) => return Err(said(refusal)),
    }
    let options = views::ExpandOptions { marks: Some(&marks), bare_for: Some(&who), ..Default::default() };
    if let Some(expanded) = views::expand(database, &text, tx, options).await.map_err(said)? {
        let bodies = read_as::Bodies { callers: true, ask: read_as::Ask::Each, ..bodies };
        text = match functions::inline_calls_as(database, &expanded, tx, asked, &bodies).await {
            Ok(inlined) => inlined.unwrap_or(expanded),
            Err(("0A000", _)) => return Ok(Held::Unknown),
            Err(refusal) => return Err(said(refusal)),
        };
    }
    reads_no_catalogue(&text)?;
    // A body's `TABLE t` as the SELECT it is.
    let read = crate::core::sql_scan::statement_shorthands(&text);
    let actor = policies::Actor { role: &who.role, superuser: who.superuser };
    let Some(context) = policies::context_noted(database, &read, &actor, tx, notes).await.map_err(said)? else { return Ok(Held::No) };
    let as_user = |text: &str| crate::pgwire::with_user(text, &who.role);
    let substitute = |pred: &str| {
        let named = as_user(&format!("SELECT {pred}"));
        named.and_then(|text| text.strip_prefix("SELECT ").map(str::to_string)).unwrap_or_else(|| pred.to_string())
    };
    let applied = policies::rewrite(&context, &read, &actor, &substitute).map_err(said)?;
    if let Some(notes) = notes {
        applied.held.iter().for_each(|name| notes.note_held(name));
        // What the policies read was asked for as they were put in.
        applied.reads.iter().for_each(|name| notes.note(name, crate::core::rights::READ));
    }
    let Some(held) = applied.text else { return Ok(Held::No) };
    // New text: the rewrites every statement's text gets.
    let held = crate::pgwire::rewrite_statement_text(database, &held).map_err(said)?.into_owned();
    let held = policies::comma_joins(&held, &read).map_err(|e| format!("0A000: {e}"))?.unwrap_or(held);
    let held = as_user(&held).unwrap_or(held);
    // A policy may ask a setting of the session.
    if !crate::pgwire::names_session_values(&held) {
        return Ok(Held::As(held));
    }
    let xact = tx.map_or_else(|| database.transactions.next_id(), |tx| database.transactions.top_level(tx));
    match crate::pgwire::session_values_put_in(&held, xact) {
        Some(text) => text.map_err(said).map(|text| match crate::pgwire::names_session_values(&text) {
            true => Held::Unknown,
            false => Held::As(text),
        }),
        None => Ok(Held::Unknown),
    }
}

/// The transaction a catalogue is read in: none outside one.
fn in_block(tx: TxId) -> Option<TxId> {
    Some(tx).filter(|t| *t > crate::core::mvcc::transaction::FROZEN_TX)
}

fn said((code, message): (&'static str, String)) -> String {
    format!("{code}: {message}")
}

/// The one-row `INSERT` `row_data` with the value of each column it leaves
/// to a default that reads a table, by leaving it out or by the word; `None`
/// when there is none.
pub(crate) fn supply<'a>(
    database: &'a Arc<Database>,
    row_data: &'a InsertRowData,
    schema: &'a TableSchema,
    kept: &'a mut Kept,
    tx: TxId,
) -> Pin<Box<dyn Future<Output = Result<Option<InsertRowData>, String>> + Send + 'a>> {
    Box::pin(async move {
        let mut assignments: Option<Vec<(String, String)>> = None;
        let mut supplied: Vec<(String, String)> = Vec::new();
        for (default, field) in reading(database.id, schema) {
            if assignments.is_none() {
                assignments = super::lexer_ir::assignments_of_insert(&row_data.query);
            }
            // Of another shape: the row's own reading of it says why.
            let Some(assignments) = &assignments else { return Ok(None) };
            let given = assignments
                .iter()
                .any(|(name, value)| name.eq_ignore_ascii_case(&field.name) && !value.trim().eq_ignore_ascii_case("DEFAULT"));
            if !given {
                supplied.push((field.name.clone(), value(database, &schema.name, default, field, &mut *kept, tx).await?));
            }
        }
        if supplied.is_empty() {
            return Ok(None);
        }
        let query = super::lexer_ir::with_insert_values(&row_data.query, &supplied)
            .ok_or_else(|| "0A000: the values of this INSERT's DEFAULTs could not be put into it: name its columns".to_string())?;
        Ok(Some(InsertRowData {
            table_name: row_data.table_name.clone(),
            query,
            on_conflict_do_nothing: row_data.on_conflict_do_nothing,
            on_conflict_update: row_data.on_conflict_update.clone(),
            on_conflict_target: row_data.on_conflict_target.clone(),
        }))
    })
}

/// The one-row `INSERT … ON CONFLICT … DO UPDATE` `row_data` with the value
/// of each column left to a default that `needed` says its clause reads,
/// asked with whether the default is a constant: the row it conflicts with
/// is found by the value the row took, and `EXCLUDED` is that value. One
/// worked out again (`nextval`) would be another. `None` when there is none.
pub(crate) fn supply_computed(
    database: u64,
    row_data: &InsertRowData,
    schema: &TableSchema,
    needed: &dyn Fn(&str, bool) -> bool,
) -> Result<Option<InsertRowData>, String> {
    let mut assignments: Option<Vec<(String, String)>> = None;
    let mut supplied: Vec<(String, String)> = Vec::new();
    for field in schema.fields.iter().filter(|f| !f.is_deleted) {
        let Some(default) = declared_for(&field.name, &schema.defaults) else { continue };
        if super::generated::expression_for(&field.name, &schema.generated).is_some()
            || !needed(&field.name, super::executor::constant_default(default))
        {
            continue;
        }
        if assignments.is_none() {
            assignments = super::lexer_ir::assignments_of_insert(&row_data.query);
        }
        let Some(assignments) = &assignments else { return Ok(None) };
        let given = assignments
            .iter()
            .any(|(name, value)| name.eq_ignore_ascii_case(&field.name) && !value.trim().eq_ignore_ascii_case("DEFAULT"));
        if !given {
            let literal = super::column_default::value_for_row(default, &field.db_type, database)?;
            supplied.push((field.name.clone(), as_written(literal, &field.db_type)));
        }
    }
    if supplied.is_empty() {
        return Ok(None);
    }
    let Some(query) = super::lexer_ir::with_insert_values(&row_data.query, &supplied) else { return Ok(None) };
    Ok(Some(InsertRowData {
        table_name: row_data.table_name.clone(),
        query,
        on_conflict_do_nothing: row_data.on_conflict_do_nothing,
        on_conflict_update: row_data.on_conflict_update.clone(),
        on_conflict_target: row_data.on_conflict_target.clone(),
    }))
}

/// The defaults of `schema` that read a table, each with its column.
fn reading(database: u64, schema: &TableSchema) -> Vec<(&ColumnDefault, &SchemaField)> {
    schema
        .fields
        .iter()
        .filter(|f| !f.is_deleted)
        .filter_map(|f| {
            let default = declared_for(&f.name, &schema.defaults)?;
            reads(database, default).then_some((default, f))
        })
        .collect()
}

/// The value of each column the `UPDATE` `sql` sets to `DEFAULT` whose
/// default reads a table. Its rows are found later, so a value that may be
/// another for each of them is refused unless the statement names one row.
pub(crate) fn for_update<'a>(
    database: &'a Arc<Database>,
    sql: &'a str,
    schema: &'a TableSchema,
    tx: TxId,
) -> Pin<Box<dyn Future<Output = Result<Vec<(String, String)>, String>> + Send + 'a>> {
    Box::pin(async move {
        let mut supplied = Vec::new();
        let assignments = super::lexer_ur::assignments_of_update(sql).unwrap_or_default();
        for (default, field) in reading(database.id, schema) {
            let taken = assignments
                .iter()
                .any(|(name, value)| name.eq_ignore_ascii_case(&field.name) && value.trim().eq_ignore_ascii_case("DEFAULT"));
            if !taken {
                continue;
            }
            let allowed = held_to_policies(database, default, tx).await?;
            let (literal, same) = compute(database, &schema.name, &[], default, allowed, field, tx).await?;
            if !same && !super::executor::writes_at_most_one_row(database, sql) {
                return Err(format!(
                    "0A000: SET {} = DEFAULT over more than one row is not supported: its function may give each row \
                     another value. Name one row by its primary key",
                    field.name
                ));
            }
            if literal == "NULL" && super::nullable::flag_field(&field.name, &schema.fields).is_none() {
                return Err(format!(
                    "null value in column \"{}\" of relation \"{}\" violates not-null constraint",
                    field.name, schema.name
                ));
            }
            supplied.push((field.name.clone(), literal));
        }
        Ok(supplied)
    })
}

/// The constant the rows a table has take for an added column `field` whose
/// `default` reads a table, that one or another, as a default of that
/// column; `None` when it reads none.
pub(crate) fn for_existing_rows<'a>(
    database: &'a Arc<Database>,
    default: &'a ColumnDefault,
    field: &'a SchemaField,
    tx: TxId,
) -> Pin<Box<dyn Future<Output = Result<Option<ColumnDefault>, String>> + Send + 'a>> {
    Box::pin(async move {
        // What was put in for the statement, not what is known of functions:
        // one may have been made a moment ago.
        if default.written.is_none() || !(holds_a_query(&default.expression) || asks_the_session(&default.expression)) {
            return Ok(None);
        }
        let allowed = held_to_policies(database, default, tx).await?;
        // The table is no target: no row of it is written before the last has
        // its value, so a function that reads it finds the same for each.
        let (literal, same) = compute(database, "", &[], default, allowed, field, tx).await?;
        if !same {
            return Err(format!(
                "0A000: adding column \"{}\" to a table with rows is not supported: the function of its DEFAULT may give \
                 each row another value. Add the column without the DEFAULT, fill it, then ALTER COLUMN … SET DEFAULT",
                default.column
            ));
        }
        Ok(Some(ColumnDefault {
            column: default.column.clone(),
            expression: literal,
            written: None,
            is_deleted: false,
            identity: None,
        }))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_value_goes_without_the_name_a_rewrite_gave_it() {
        assert_eq!(without_a_name("(SELECT sum(v) AS x FROM s) AS \"sum\""), "(SELECT sum(v) AS x FROM s)");
        assert_eq!(without_a_name("CAST(20 AS bigint)"), "CAST(20 AS bigint)");
    }

    #[test]
    fn a_text_of_the_session_is_no_number() {
        let said = mistyped("current_user", "a", &DbType::I32).unwrap();
        assert_eq!(said, "42804: column \"a\" is of type integer but default expression is of type name");
        assert_eq!(mistyped("current_user", "a", &DbType::STRING), None);
        assert_eq!(mistyped("pg_backend_pid()", "a", &DbType::I64), None);
        assert_eq!(mistyped("7", "a", &DbType::I32), None);
    }

    #[test]
    fn a_query_in_parentheses_is_told_from_its_words() {
        for text in ["CAST((SELECT v FROM s) AS int)", "f(( /* a */ select 1))", "EXISTS (SELECT 1 FROM s)", "(WITH x AS (SELECT 1) TABLE x)"] {
            assert!(holds_a_query(text), "{text}");
        }
        for text in ["'(SELECT 1)'", "\"(select\"", "f(selected)", "upper('x') -- (select 1)", "(1 + 2)", "E'\\'(SELECT 1)'"] {
            assert!(!holds_a_query(text), "{text}");
        }
    }

    #[test]
    fn a_default_that_asks_the_session_is_told() {
        for text in ["current_user", "upper(CURRENT_ROLE)", "user", "current_setting('a.b')::int", "(SELECT v FROM s WHERE o = session_user)", "txid_current ()"] {
            assert!(asks_the_session(text), "{text}");
        }
        for text in ["now()", "'current_user'", "current_schema()", "user_name(1)", "(SELECT user FROM s)", "current_timestamp"] {
            assert!(!asks_the_session(text), "{text}");
        }
    }

    #[test]
    fn a_query_written_in_a_default_is_refused() {
        for sql in [
            "CREATE TABLE t (v int DEFAULT (SELECT 1))",
            "CREATE TABLE t (a int, v int default f((select 1), 2) NOT NULL, b int)",
            "ALTER TABLE t ALTER COLUMN v SET DEFAULT (SELECT max(v) FROM s)",
            "ALTER TABLE t ADD COLUMN \"é\" int DEFAULT 1, ADD w int DEFAULT abs((SELECT 1))",
        ] {
            assert_eq!(written_query_refusal(sql), Some(("0A000", NO_SUBQUERY)), "{sql}");
        }
        // As PostgreSQL names the place.
        for (sql, place) in [
            ("CREATE TABLE t (v int DEFAULT 1 CHECK (v > (SELECT 1)))", "check constraint"),
            ("CREATE TABLE t (v int, CHECK(exists (select 1)))", "check constraint"),
            ("ALTER TABLE t ADD CONSTRAINT c CHECK (v IN (SELECT 1))", "check constraint"),
            ("ALTER TABLE t ADD COLUMN w int CHECK /* a */ (w > (WITH x AS (SELECT 1) TABLE x))", "check constraint"),
            ("CREATE TABLE t (v int, w int GENERATED ALWAYS AS (v + (VALUES (1))) STORED)", "column generation expression"),
            ("ALTER TABLE t ADD w int GENERATED ALWAYS AS ((select 1)) STORED", "column generation expression"),
            ("ALTER TABLE t ALTER COLUMN w SET EXPRESSION AS ((SELECT 1))", "column generation expression"),
            ("CREATE INDEX ON t ((v + (SELECT 1)))", "index expression"),
            ("CREATE UNIQUE INDEX i ON t ((v + (SELECT 1)))", "index expression"),
        ] {
            let said = written_query_refusal(sql).map(|(_, message)| message);
            assert_eq!(said, Some(format!("cannot use subquery in {place}").as_str()), "{sql}");
        }
        for sql in [
            "CREATE TABLE t (v int DEFAULT f(1), w text DEFAULT '(SELECT 1)')",
            "CREATE TABLE t (v int DEFAULT 1 CHECK (v > 1), w text CHECK (w <> '(SELECT 1)'))",
            "ALTER TABLE t ADD CHECK (values > 1)",
            // (As a call of a function that reads a table stands here.)
            "ALTER TABLE t ALTER v TYPE bigint USING v + (SELECT max(w) FROM s)",
            "CREATE INDEX ON t (values)",
            "CREATE TABLE t AS SELECT v FROM s WHERE v > (SELECT 1)",
            "CREATE TABLE t (p int DEFAULT 1 REFERENCES s ON DELETE SET DEFAULT, \"default\" int)",
            "INSERT INTO t VALUES (DEFAULT, (SELECT 1))",
        ] {
            assert!(written_query_refusal(sql).is_none(), "{sql}");
        }
    }

    #[test]
    fn a_value_is_written_as_any_statement_reads_it() {
        for (value, db_type, written) in [
            ("1", DbType::BOOL, "TRUE"),
            ("false", DbType::BOOL, "FALSE"),
            ("null", DbType::BOOL, "NULL"),
            ("NaN", DbType::F64, "'NaN'"),
            ("-Infinity", DbType::F64, "'-Infinity'"),
            ("-1.5", DbType::F64, "-1.5"),
            ("'a'", DbType::STRING, "'a'"),
        ] {
            assert_eq!(as_written(value.to_string(), &db_type), written);
        }
    }
}
