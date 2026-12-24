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
//! A table is asked [`may_have`] first: whether a default of its calls a
//! `CREATE FUNCTION` function at all, which its open schema says.

use std::future::Future;
use std::pin::Pin;

use rclite::Arc;

use super::column_default::{ColumnDefault, declared_for};
use super::lexer_s1::InsertRowData;
use super::view_marks::Who;
use crate::core::database::Database;
use crate::core::db_type::DbType;
use crate::core::mvcc::TxId;
use crate::core::row::schema::{SchemaField, TableSchema};

/// Whether one of `defaults` may read a table: only a function does.
#[inline]
pub(crate) fn may_have(defaults: &[ColumnDefault]) -> bool {
    defaults.iter().any(|d| d.written.is_some())
}

/// Whether `default` reads a table, with its functions as they are now.
pub(crate) fn reads(database: u64, default: &ColumnDefault) -> bool {
    !default.is_deleted
        && default.identity.is_none()
        && super::stored_calls::runs_a_query(database, &default.expression, default.written.as_deref())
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
            if words.iter().any(|word| starts_with_keyword(inside, word)) {
                return true;
            }
        }
        i += 1;
    }
    false
}

/// What PostgreSQL says of a query written in a `DEFAULT` itself.
const NO_SUBQUERY: &str = "cannot use subquery in DEFAULT expression";

/// The refusal of the declaration `sql` when a `DEFAULT` in it holds a query
/// of its own. Asked before the subqueries of a statement are run and their
/// values put in it: the value of that moment was the default of every row.
pub(crate) fn written_query_refusal(sql: &str) -> Option<(&'static str, &'static str)> {
    use crate::core::sql_scan::{is_identifier_byte, skip_comment, skip_quoted};
    if !super::stored_calls::is_declaration(sql) {
        return None;
    }
    let bytes = sql.as_bytes();
    let mut at = 0;
    while at < bytes.len() {
        if let Some(past) = skip_comment(bytes, at).or_else(|| skip_quoted(bytes, at)) {
            at = past.max(at + 1);
            continue;
        }
        let word = bytes[at..].iter().take_while(|b| is_identifier_byte(**b)).count();
        if !bytes[at..at + word].eq_ignore_ascii_case(b"DEFAULT") {
            at += word.max(1);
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
    own_scale: bool,
) -> Result<(), String> {
    let Some(written) = written.filter(|_| holds_a_query(expression)) else {
        return super::column_default::validate(expression, db_type, own_scale);
    };
    if holds_a_query(written) {
        return Err(format!("0A000: {NO_SUBQUERY}"));
    }
    answerable(database, expression)
}

/// Refuses what [`compute`] cannot run.
fn answerable(database: &Database, expression: &str) -> Result<(), String> {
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
    /// The columns whose default the role was found to be allowed, and that
    /// default.
    allowed: Vec<(String, String)>,
}

impl Kept {
    /// For a statement that writes all of `tables`.
    pub(crate) fn of(tables: Vec<String>) -> Self {
        Kept { tables, ..Default::default() }
    }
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
        if !kept.allowed.iter().any(|(column, of)| *column == default.column && of == text) {
            allowed(database, default, tx).await?;
            kept.allowed.push((default.column.clone(), text.to_string()));
        }
        let (literal, same) = compute(database, target, &kept.tables, default, field, tx).await?;
        if same {
            kept.values.push((default.column.clone(), text.to_string(), literal.clone()));
        }
        Ok(literal)
    })
}

/// Runs the queries of `default`: its value, and whether it is the same for
/// every row of the statement.
async fn compute(
    database: &Arc<Database>,
    target: &str,
    beside: &[String],
    default: &ColumnDefault,
    field: &SchemaField,
    tx: TxId,
) -> Result<(String, bool), String> {
    // Its own snapshot, as each query of a function takes one: the rows this
    // statement has written so far are in it.
    super::statement_snapshot::apart(async move {
        let expression = default.current(database.id)?;
        let query = with_views(database, format!("SELECT ({})", expression.trim()), tx).await?;
        answerable(database, query.strip_prefix("SELECT ").unwrap_or(&query))?;
        let same = same_for_every_row(database, target, beside, default, &query);
        let constant = super::executor::substitute_in_subqueries(&query, database, tx)
            .await
            .map_err(|e| e.strip_prefix("subquery failed: ").map(str::to_string).unwrap_or(e))?;
        let constant = constant.trim_start().strip_prefix("SELECT ").unwrap_or(&constant);
        let literal = super::column_default::evaluate(constant, &field.db_type, database.id)?;
        Ok::<_, String>((as_written(literal, &field.db_type), same))
    })
    .await
}

/// `query` with the views it reads as their queries.
async fn with_views(database: &Arc<Database>, query: String, tx: TxId) -> Result<String, String> {
    use super::{functions, views};
    let tx = in_block(tx);
    let Some(expanded) = views::expand(database, &query, tx, views::ExpandOptions::default()).await.map_err(said)? else {
        return Ok(query);
    };
    // A function a view's query calls, as the view's.
    let text = functions::inline_calls(database, &expanded, tx, None, false).await.map_err(said)?.unwrap_or(expanded);
    // New text: the rewrites every statement's text gets.
    crate::pgwire::rewrite_statement_text(database, &text).map(|text| text.into_owned()).map_err(said)
}

/// Whether `default`, whose queries are `query`, has one value for every row
/// a statement writes to `target` and to the tables `beside` it.
fn same_for_every_row(database: &Database, target: &str, beside: &[String], default: &ColumnDefault, query: &str) -> bool {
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
fn as_written(literal: String, db_type: &DbType) -> String {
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
/// `SECURITY DEFINER` one with its owner's.
pub(crate) fn allowed<'a>(
    database: &'a Arc<Database>,
    default: &'a ColumnDefault,
    tx: TxId,
) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'a>> {
    // A read of the engine's own: not the statement's snapshot.
    Box::pin(super::statement_snapshot::apart(may_use(database, default, tx)))
}

async fn may_use(database: &Arc<Database>, default: &ColumnDefault, tx: TxId) -> Result<(), String> {
    use super::{functions, views};
    use crate::pgwire::privilege_statements;
    let Some((role, superuser)) = crate::core::ledger_hooks::session() else { return Ok(()) };
    let tx = in_block(tx);
    // A superuser may call and read anything. What a view reads, and a
    // `SECURITY DEFINER` function, is held to its owner's policies all the same.
    if superuser {
        let rows = super::privileges::load_shared(database, tx).await.map_err(|e| said(super::privileges::unreadable("privilege", &e)))?;
        if !rows.iter().any(|r| r.privilege == super::policies::RLS) {
            return Ok(());
        }
    }
    let asked = (!superuser).then_some(role.as_str());
    let written = default.written.as_deref().unwrap_or(&default.expression);
    let mut text = crate::core::sql_scan::fold_core_statement(&format!("SELECT {written}")).into_owned();
    if let Some(put_in) = functions::inline_calls(database, &text, tx, asked, true).await.map_err(said)? {
        text = put_in;
    }
    if !superuser
        && !super::lock_set::relation_references(&text).is_empty()
        && let Some(refusal) = privilege_statements::check_role(database, &role, tx, &text).await
    {
        return Err(said(refusal));
    }
    if let Some(refusal) = privilege_statements::definer_refusal_of(database, asked, tx, &text).await {
        return Err(said(refusal));
    }
    // A function a view's query calls is the reader's to be allowed.
    if let Some(expanded) = views::expand(database, &text, tx, views::ExpandOptions::default()).await.map_err(said)? {
        functions::inline_calls(database, &expanded, tx, asked, true).await.map_err(said)?;
    }
    let mut held = is_held(database, Who { role: role.clone(), superuser }, &text, tx).await?;
    // What a `SECURITY DEFINER` function reads is held to its owner's
    // policies.
    let definers = functions::called_routines(database, &text);
    if !held && !definers.is_empty() {
        let rows = super::privileges::load_shared(database, tx).await.map_err(|e| said(super::privileges::unreadable("privilege", &e)))?;
        for name in definers {
            // (One with no owner was refused above.)
            let Some(owner) = super::privileges::owner_of(&rows, &format!("@function:{name}")) else { continue };
            // (A superuser is held to nothing, but a view it reads may be.)
            let who = Who { role: owner.to_string(), superuser: crate::auth::is_superuser(database, owner, tx).await };
            for routine in functions::load(database, Some(&name), tx).await.map_err(|e| format!("XX000: {e}"))? {
                let body = functions::body_to_read(database, &routine.body, tx, (!who.superuser).then_some(owner)).await.map_err(said)?.unwrap_or(routine.body);
                held |= is_held(database, who.clone(), &body, tx).await?;
            }
        }
    }
    if held {
        return Err(format!(
            "0A000: the DEFAULT of column \"{}\" calls a function that reads a table with row security for role \
             \"{role}\", which is not supported: write the column's value",
            default.column
        ));
    }
    Ok(())
}

/// Whether a policy holds a role on a table that `text`, which runs as `who`,
/// reads: `who` itself, or the owner of a view or a function in it.
async fn is_held(database: &Arc<Database>, who: Who, text: &str, tx: Option<TxId>) -> Result<bool, String> {
    use super::{functions, policies, read_as, views};
    let marks = super::view_marks::Marks::new(database);
    let options = views::ExpandOptions { marks: Some(&marks), bare_for: Some(&who), ..Default::default() };
    let expanded = match views::expand(database, text, tx, options).await.map_err(said)? {
        Some(expanded) => {
            let reader = read_as::Reader { who: who.clone(), apart: false };
            let read = std::sync::atomic::AtomicUsize::new(0);
            let bodies = read_as::Bodies { marks: &marks, reader: &reader, callers: false, ask: false, within: &[], read: &read };
            match functions::inline_calls_as(database, &expanded, tx, None, &bodies).await {
                Ok(inlined) => Some(inlined.unwrap_or(expanded)),
                // What that function reads is not known here.
                Err(("0A000", _)) => return Ok(true),
                Err(refusal) => return Err(said(refusal)),
            }
        }
        None => None,
    };
    // A body's `TABLE t` as the SELECT it is.
    let read = crate::core::sql_scan::statement_shorthands(expanded.as_deref().unwrap_or(text));
    let actor = policies::Actor { role: &who.role, superuser: who.superuser };
    Ok(policies::context(database, &read, &actor, tx).await.map_err(said)?.is_some())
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
            allowed(database, default, tx).await?;
            let (literal, same) = compute(database, &schema.name, &[], default, field, tx).await?;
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
        if default.written.is_none() || !holds_a_query(&default.expression) {
            return Ok(None);
        }
        allowed(database, default, tx).await?;
        // The table is no target: no row of it is written before the last has
        // its value, so a function that reads it finds the same for each.
        let (literal, same) = compute(database, "", &[], default, field, tx).await?;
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
    fn a_query_in_parentheses_is_told_from_its_words() {
        for text in ["CAST((SELECT v FROM s) AS int)", "f(( /* a */ select 1))", "EXISTS (SELECT 1 FROM s)", "(WITH x AS (SELECT 1) TABLE x)"] {
            assert!(holds_a_query(text), "{text}");
        }
        for text in ["'(SELECT 1)'", "\"(select\"", "f(selected)", "upper('x') -- (select 1)", "(1 + 2)", "E'\\'(SELECT 1)'"] {
            assert!(!holds_a_query(text), "{text}");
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
            assert!(written_query_refusal(sql).is_some(), "{sql}");
        }
        for sql in [
            "CREATE TABLE t (v int DEFAULT f(1), w text DEFAULT '(SELECT 1)')",
            "CREATE TABLE t (v int DEFAULT 1 CHECK (v > (SELECT 1)))",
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
