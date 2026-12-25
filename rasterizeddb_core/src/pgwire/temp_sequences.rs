//! The sequences of the session's temporary tables' `SERIAL` and identity
//! columns. Each is named after the table's real name (`temp_tables`), so
//! `nextval('t_id_seq')` found none, or took a value of the permanent table's
//! `t`. A statement that names one is written with the name it has here, as
//! one that names the table is.
//!
//! And those of `CREATE TEMP SEQUENCE`: counters under real names of the same
//! form, which only their session writes, with no row in the catalogue
//! (`sequence_catalog::temporaries`).

use super::temp_tables::{self, OnCommit, TempTable};
use crate::core::database::Database;
use crate::core::rql::sequence_catalog::{self, SequenceOptions, SequenceStatement};
use crate::core::rql::lock_set::{self, Tok};
use crate::core::rql::{sequence, temp_views, views};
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
                named: TempTable { name, real, on_commit: OnCommit::PreserveRows, view: false, before: Vec::new() },
                table: table.name.clone(),
                column: default.column.clone(),
            });
        }
    }
    out
}

/// The sequences session `session` has made with `CREATE TEMP SEQUENCE`.
pub(super) fn made(database: &Database, session: u64) -> Vec<TempTable> {
    let named = |def: sequence_catalog::SequenceDef| {
        let name = temp_views::shown_name(&def.name)?.to_string();
        Some(TempTable { name, real: def.name, on_commit: OnCommit::PreserveRows, view: false, before: Vec::new() })
    };
    sequence_catalog::temporaries(database, &temp_views::real_name(session, "")).into_iter().filter_map(named).collect()
}

/// Drops them: the session ends, or discards what is temporary.
pub(super) fn forget(database: &Database, session: u64) {
    sequence_catalog::forget_temporaries(database.id, &temp_views::real_name(session, ""));
}

/// Whether `sql` names one of [`made`]: such a statement needs its session.
pub(super) fn names_one(database: &Database, session: u64, sql: &str) -> bool {
    made(database, session).iter().any(|s| sql_scan::contains_ignore_ascii_case(sql, s.name.as_bytes()))
}

/// `CREATE TEMP SEQUENCE s` and `CREATE SEQUENCE pg_temp.s` with the real name
/// of `s`, and an `ALTER` or a `DROP SEQUENCE` with those of the ones of
/// `made` it names. `None` for any other statement, and for a `TEMP` one in
/// another schema, which is refused as it is read.
fn declared(session: u64, made: &[TempTable], sql: &str) -> Option<String> {
    let start = sql.trim_start();
    if !["CREATE", "ALTER", "DROP"].iter().any(|verb| sql_scan::starts_with_keyword(start, verb)) || !sql_scan::contains_ignore_ascii_case(sql, b"sequence") {
        return None;
    }
    let (toks, spans) = lock_set::tokens_spanned(sql);
    let kw = |i: usize, w: &str| toks.get(i).is_some_and(|t| lock_set::is_kw(t, w));
    let real = |name: &str| views::quote_ident(&temp_views::real_name(session, name));
    if kw(0, "CREATE") {
        let mut at = 1;
        at += usize::from(kw(at, "GLOBAL") || kw(at, "LOCAL"));
        let temporary = kw(at, "TEMP") || kw(at, "TEMPORARY");
        at += usize::from(temporary || kw(at, "UNLOGGED"));
        if !kw(at, "SEQUENCE") {
            return None;
        }
        let verb = at;
        at += if kw(at + 1, "IF") { 4 } else { 1 };
        let (name, first, next) = lock_set::relation_span_at(&toks, at)?;
        let own_schema = next - first > 1 && temp_tables::is_own_schema(toks.get(first)?);
        if !own_schema && (!temporary || next - first > 1) {
            return None;
        }
        let (head, rest) = (&sql[spans[verb].start..spans[first].start], &sql[spans[next - 1].end..]);
        return Some(format!("CREATE TEMP {head}{}{rest}", real(&name)));
    }
    if !(kw(1, "SEQUENCE") && (kw(0, "ALTER") || kw(0, "DROP"))) {
        return None;
    }
    let mut edits = Vec::new();
    let mut at = if kw(2, "IF") { 4 } else { 2 };
    while let Some((name, first, next)) = lock_set::relation_span_at(&toks, at) {
        let own_schema = next - first > 1 && temp_tables::is_own_schema(toks.get(first)?);
        // (`pg_temp.s` is never the permanent one, there or not.)
        if own_schema || (next - first == 1 && made.iter().any(|s| s.name == name)) {
            edits.push((spans[first].start..spans[next - 1].end, real(&name)));
        }
        if kw(0, "ALTER") || toks.get(next) != Some(&Tok::Punct(',')) {
            break;
        }
        at = next + 1;
    }
    (!edits.is_empty()).then(|| sql_scan::put_in(sql, edits))
}

/// Whether `sql` is an `ALTER` or a `DROP SEQUENCE` of the session's own
/// alone: no other session, and no other shard, has any of them.
#[cfg(feature = "sharding")]
pub(super) fn changes_own_alone(database: &Database, session: u64, temps: &[TempTable], sql: &str) -> bool {
    let (toks, _) = lock_set::tokens_spanned(sql);
    let kw = |i: usize, w: &str| toks.get(i).is_some_and(|t| lock_set::is_kw(t, w));
    if !(kw(1, "SEQUENCE") && (kw(0, "ALTER") || kw(0, "DROP"))) {
        return false;
    }
    let (made, of_tables) = (made(database, session), of(database, temps));
    let own = |name: &str| {
        // (By its real name, where the statement was rewritten before.)
        sequence_catalog::name_of_temporary(name).is_some()
            || made.iter().any(|s| s.name == name)
            || of_tables.iter().any(|s| s.named.name == name)
    };
    let mut at = if kw(2, "IF") { 4 } else { 2 };
    while let Some((name, first, next)) = lock_set::relation_span_at(&toks, at) {
        let qualified = next - first > 1;
        if !(if qualified { toks.get(first).is_some_and(temp_tables::is_own_schema) } else { own(&name) }) {
            return false;
        }
        if kw(0, "ALTER") || toks.get(next) != Some(&Tok::Punct(',')) {
            return true;
        }
        at = next + 1;
    }
    false
}

/// Whether `sql` may name one: a look at its text.
pub(super) fn may_name(temps: &[TempTable], sql: &str) -> bool {
    !temps.is_empty()
        && (sql_scan::contains_ignore_ascii_case(sql, b"_seq") || sql_scan::contains_ignore_ascii_case(sql, b"pg_get_serial_sequence"))
}

/// `sql` with each of them that it names by its name here; `None` where it
/// names none.
pub(super) fn rewrite(database: &Database, session: u64, temps: &[TempTable], sql: &str) -> Option<String> {
    let made = made(database, session);
    if let Some(text) = declared(session, &made, sql) {
        return Some(text);
    }
    if !may_name(temps, sql) && !made.iter().any(|s| sql_scan::contains_ignore_ascii_case(sql, s.name.as_bytes())) {
        return None;
    }
    let own = of(database, temps);
    // Answered first: `setval(pg_get_serial_sequence('t', 'id'), …)`.
    let answered = serial_sequences(temps, &own, sql);
    let sql = answered.as_deref().unwrap_or(sql);
    let mut named = made;
    named.extend(own.into_iter().map(|own| own.named));
    if named.is_empty() {
        return answered;
    }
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
            .map(|own| literal(&format!("pg_temp.{}", crate::core::rql::reg_casts::regclass_text(&own.named.name))));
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
    // (One with options of its own is changed as a `CREATE TEMP SEQUENCE`'s.)
    let is_drop = matches!(statement, SequenceStatement::Drop { .. });
    let of_a_column = |real: &str| !sequence_catalog::is_temporary(database.id, real) || is_drop && sequence_catalog::is_of_a_column(database.id, real);
    let Some(own) = own.iter().find(|own| (names.contains(&own.named.name) || is_drop && names.contains(&own.named.real)) && of_a_column(&own.named.real)) else {
        return Ok(false);
    };
    let name = &own.named.name;
    match statement {
        SequenceStatement::Alter { options: SequenceOptions { restart: Some(to), .. }, rename_to: None, .. }
            if !in_a_block && matches!(statement, SequenceStatement::Alter { options, .. } if only_restarts(options)) =>
        {
            // (Its `START` is 1: no other is taken.)
            sequence::set_value(database.id, &own.named.real, to.unwrap_or(1), false).map_err(|e| (super::sqlstate_for(&e), e))?;
            Ok(true)
        }
        // (Its name is told apart from a permanent one's: `to_real`.)
        SequenceStatement::Alter { rename_to: None, .. } => Ok(false),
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

/// `statement` with the real name of the column's counter it alters.
pub(super) fn to_real(database: &Database, temps: &[TempTable], statement: &mut SequenceStatement) {
    if temps.is_empty() {
        return;
    }
    if let SequenceStatement::Alter { name, .. } = statement
        && let Some(own) = of(database, temps).into_iter().find(|own| own.named.name == *name)
    {
        *name = own.named.real;
    }
}

fn only_restarts(options: &SequenceOptions) -> bool {
    SequenceOptions { restart: None, ..options.clone() } == SequenceOptions::default()
}
