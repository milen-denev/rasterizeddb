//! The sequences of the session's temporary tables' `SERIAL` and identity
//! columns. Each is named after the table's real name (`temp_tables`), so
//! `nextval('t_id_seq')` found none, or took a value of the permanent table's
//! `t`. A statement that names one is written with the name it has here, as
//! one that names the table is.

use super::temp_tables::{self, OnCommit, TempTable};
use crate::core::database::Database;
use crate::core::rql::sequence_catalog::{self, SequenceOptions, SequenceStatement};
use crate::core::rql::{own_temporaries, sequence};
use crate::core::sql_scan;

/// One of them: how the session writes it, its name here, and its column.
struct Own {
    named: TempTable,
    table: String,
    column: String,
}

fn of(database: &Database, temps: &[TempTable]) -> Vec<Own> {
    let mut out = Vec::new();
    for table in temps.iter().filter(|t| !t.view && t.on_commit != OnCommit::Transition) {
        let Some(view) = database.schema_view(&table.real) else { continue };
        for default in view.schema().defaults.iter().filter(|d| !d.is_deleted) {
            let Some(real) = sequence::parse_nextval(&default.expression).map(|name| name.to_ascii_lowercase()) else { continue };
            // (A default may read a permanent one.)
            let Some(name) = sequence_catalog::name_of_temporary(&real).map(str::to_string) else { continue };
            out.push(Own {
                named: TempTable { name, real, on_commit: OnCommit::PreserveRows, view: false },
                table: table.name.clone(),
                column: default.column.clone(),
            });
        }
    }
    out
}

/// Whether `sql` may name one: a look at its text.
pub(super) fn may_name(temps: &[TempTable], sql: &str) -> bool {
    !temps.is_empty()
        && (sql_scan::contains_ignore_ascii_case(sql, b"_seq") || sql_scan::contains_ignore_ascii_case(sql, b"pg_get_serial_sequence"))
}

/// `sql` with each of them that it names by its name here; `None` where it
/// names none.
pub(super) fn rewrite(database: &Database, temps: &[TempTable], sql: &str) -> Option<String> {
    if !may_name(temps, sql) {
        return None;
    }
    let own = of(database, temps);
    // Answered first: `setval(pg_get_serial_sequence('t', 'id'), …)`.
    let answered = serial_sequences(temps, &own, sql);
    let sql = answered.as_deref().unwrap_or(sql);
    if own.is_empty() {
        return answered;
    }
    let named: Vec<TempTable> = own.into_iter().map(|own| own.named).collect();
    let mut edits = Vec::new();
    for (_, argument) in sequence_catalog::call_arguments(sql) {
        let text = &sql[argument.clone()];
        if !text.starts_with('\'') {
            continue;
        }
        let end = sql_scan::quoted_end(text.as_bytes(), 0, b'\'');
        if end < 2 || !text[..end].ends_with('\'') {
            continue;
        }
        if let Some(one) = temp_tables::meant_by(&named, &text[1..end - 1].replace("''", "'")) {
            edits.push((argument.start..argument.start + end, literal(&quoted(&one.real))));
        }
    }
    let called = (!edits.is_empty()).then(|| sql_scan::put_in(sql, edits));
    // One read as a relation (`SELECT last_value FROM t_id_seq`).
    let read = temp_tables::rewrite(&named, called.as_deref().unwrap_or(sql));
    read.or(called).or(answered)
}

fn quoted(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn literal(text: &str) -> String {
    format!("'{}'", text.replace('\'', "''"))
}

/// `sql` with each `pg_get_serial_sequence('t', 'c')` of a temporary table
/// answered: the permanent table of its name was asked, or none.
fn serial_sequences(temps: &[TempTable], own: &[Own], sql: &str) -> Option<String> {
    const CALL: &str = "pg_get_serial_sequence";
    if !sql_scan::contains_ignore_ascii_case(sql, CALL.as_bytes()) {
        return None;
    }
    let lower = sql.to_ascii_lowercase();
    let mut edits = Vec::new();
    for (at, _) in lower.match_indices(CALL) {
        let after = at + CALL.len();
        let Some(open) = lower[after..].find('(').map(|open| open + after).filter(|open| lower[after..*open].trim().is_empty()) else {
            continue;
        };
        let Some(close) = sql_scan::matching_close(sql, open) else { continue };
        let arguments = sql_scan::split_top_level(&sql[open + 1..close], b',');
        let [table, column] = arguments.as_slice() else { continue };
        let written = |argument: &str| -> Option<String> {
            let argument = argument.split("::").next()?.trim();
            Some(argument.strip_prefix('\'')?.strip_suffix('\'')?.replace("''", "'"))
        };
        let (Some(table), Some(column)) = (written(table), written(column)) else { continue };
        let Some(table) = temp_tables::meant_by(temps, &table).filter(|t| !t.view) else { continue };
        let answer = own
            .iter()
            .find(|own| own.table == table.name && own.column == column)
            .map(|own| literal(&format!("{}.{}", own_temporaries::SCHEMA, crate::core::rql::reg_casts::regclass_text(&own.named.name))));
        let mut answer = answer.unwrap_or_else(|| "NULL".to_string());
        // The column is named for the function, as PostgreSQL's is.
        if sql_scan::whole_select_item(sql, at, close + 1) {
            answer.push_str(" AS pg_get_serial_sequence");
        }
        edits.push((at..close + 1, answer));
    }
    (!edits.is_empty()).then(|| sql_scan::put_in(sql, edits))
}

/// What is said of `statement` where it changes one of them, which go with
/// their tables and have no row of their own. `Ok(true)`: it was done.
pub(super) fn change(
    database: &Database,
    temps: &[TempTable],
    statement: &SequenceStatement,
    in_a_block: bool,
) -> Result<bool, (&'static str, String)> {
    if temps.is_empty() {
        return Ok(false);
    }
    let names = match statement {
        SequenceStatement::Create { .. } => return Ok(false),
        SequenceStatement::Alter { name, .. } => std::slice::from_ref(name),
        SequenceStatement::Drop { names, .. } => names.as_slice(),
    };
    let own = of(database, temps);
    let Some(own) = own.iter().find(|own| names.contains(&own.named.name)) else { return Ok(false) };
    let name = &own.named.name;
    match statement {
        SequenceStatement::Alter { options: SequenceOptions { restart: Some(to), .. }, rename_to: None, .. }
            if !in_a_block && matches!(statement, SequenceStatement::Alter { options, .. } if only_restarts(options)) =>
        {
            // (Its `START` is 1: no other is taken.)
            sequence::set_value(database.id, &own.named.real, to.unwrap_or(1), false).map_err(|e| (super::sqlstate_for(&e), e))?;
            Ok(true)
        }
        SequenceStatement::Drop { cascade: false, .. } => Err((
            "2BP01",
            format!(
                "cannot drop sequence {name} because other objects depend on it: default value for column {} of table {} depends \
                 on sequence {name} (use DROP ... CASCADE to drop the dependent objects too)",
                own.column, own.table
            ),
        )),
        _ => Err((
            "0A000",
            format!(
                "the sequence \"{name}\" is a column's of the temporary table \"{}\": it can only be started again, by an ALTER \
                 SEQUENCE ... RESTART outside a transaction block",
                own.table
            ),
        )),
    }
}

fn only_restarts(options: &SequenceOptions) -> bool {
    SequenceOptions { restart: None, ..options.clone() } == SequenceOptions::default()
}
