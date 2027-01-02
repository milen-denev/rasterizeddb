//! The numbers a write takes from sequences, written into the text its peers
//! are sent.
//!
//! A peer runs the statement again, and counts for itself. Sent `INSERT INTO
//! t (a) VALUES (1)`, it gave the row the next number of its own `SERIAL`:
//! another one as soon as a row was rolled back here, as two clients inserted
//! at once, or as both nodes did, and the same key named two rows with nothing
//! said. Sent `VALUES (nextval('s'))`, it had no session to take one for, and
//! the stream stopped. So the row is written with the numbers in it, here and
//! there; the peer's counter follows them (`sequence_catalog::row_arrived`).
//!
//! `UPDATE` and `DELETE` are sent whole. A number of the session (`currval`)
//! is one for every row; one that is drawn is another for each, and is taken
//! only where the statement names one row.

use std::borrow::Cow;
use std::ops::Range;

use super::matching_paren;
use crate::core::database::Database;
use crate::core::mvcc::TxId;
use crate::core::row::schema::TableSchema;
use crate::core::rql::column_default::{IdentityKind, declared_for, value_for_row};
use crate::core::rql::executor::constraint_columns;
use crate::core::rql::lexer_ir;
use crate::core::rql::lexer_s1::InsertRowData;
use crate::core::rql::unique_key::primary_key_of_named;
use crate::core::sql_scan::{contains_ignore_ascii_case, dollar_tag_len, is_identifier_byte, put_in, skip_comment, skip_quoted};

/// Whether the statements of `tx` are sent to peers as they ran; not those a
/// foreign key adds at a `depth` of its own, which each node adds itself.
pub(crate) fn is_sent(database: &Database, tx: TxId, depth: usize) -> bool {
    depth == 0
        && database.replication.is_active()
        && !database.replication.is_applying(tx)
        && !crate::replication::Replication::is_local_only()
}

/// The calls of sequence functions in `sql`, each with whether it moves the
/// sequence. One in the arguments of another goes with that.
fn calls(sql: &str) -> Vec<(Range<usize>, bool)> {
    let mut out = Vec::new();
    // All four end so: a statement without the letters has none.
    if !contains_ignore_ascii_case(sql, b"val") {
        return out;
    }
    const QUALIFIER: &[u8] = b"pg_catalog.";
    let bytes = sql.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        let c = bytes[i];
        if let Some(end) = skip_comment(bytes, i) {
            i = end;
        } else if c == b'\'' || c == b'"' || (c == b'$' && dollar_tag_len(bytes, i).is_some()) {
            i = skip_quoted(bytes, i).unwrap_or(bytes.len());
        } else if is_identifier_byte(c) {
            let from = i;
            while i < bytes.len() && is_identifier_byte(bytes[i]) {
                i += 1;
            }
            let word = &bytes[from..i];
            let is = |name: &str| word.eq_ignore_ascii_case(name.as_bytes());
            let moves = is("nextval") || is("setval");
            if !moves && !is("currval") && !is("lastval") {
                continue;
            }
            let open = i + bytes[i..].iter().take_while(|b| b.is_ascii_whitespace()).count();
            let start = match from.checked_sub(QUALIFIER.len()) {
                Some(at) if bytes[at..from].eq_ignore_ascii_case(QUALIFIER) => at,
                // Another schema's function, or a column.
                _ if from > 0 && bytes[from - 1] == b'.' => continue,
                _ => from,
            };
            if bytes.get(open) != Some(&b'(') {
                continue;
            }
            let Some(close) = matching_paren(bytes, open) else { return out };
            out.push((start..close + 1, moves));
            i = close + 1;
        } else {
            i += 1;
        }
    }
    out
}

/// `sql` with the calls at `spans` made, in their order, and their numbers in
/// their places; `None` when none could be. One that fails is left for the
/// statement, which fails with the reason or never comes to it.
fn with_numbers(sql: &str, spans: Vec<Range<usize>>) -> Option<String> {
    let mut edits = Vec::with_capacity(spans.len());
    for span in spans {
        let Some(number) = super::evaluate_as_text(&sql[span.clone()]) else { continue };
        // By itself a plain number, which a key's check reads as one; in an
        // expression the type the call has, by which it is computed.
        let before = sql[..span.start].trim_end().as_bytes().last();
        let after = sql[span.end..].trim_start().as_bytes().first();
        let alone = matches!(before, None | Some(b'(' | b',' | b'=')) && matches!(after, None | Some(b')' | b',' | b';'));
        edits.push((span, if alone { number } else { format!("CAST({number} AS BIGINT)") }));
    }
    (!edits.is_empty()).then(|| put_in(sql, edits))
}

/// The one-row `INSERT` `row_data`, which names its columns, with the number
/// of every sequence its row takes one of, by a default or by a call; `None`
/// when it takes none.
pub(crate) fn of_insert(database: u64, row_data: &InsertRowData, schema: &TableSchema) -> Result<Option<InsertRowData>, String> {
    // (A function's default may take one since the function was replaced.)
    let numbered = schema.defaults.iter().any(|d| !d.is_deleted && (d.written.is_some() || !calls(&d.expression).is_empty()));
    if !numbered && calls(&row_data.query).is_empty() {
        return Ok(None);
    }
    // (Of another shape: the row's own reading of it says why.)
    let Some(assignments) = lexer_ir::assignments_of_insert(&row_data.query) else { return Ok(None) };
    let mut supplied: Vec<(String, String)> = Vec::new();
    // In the order of the table's columns, as PostgreSQL works them out: a
    // `currval` behind a `SERIAL` column is the number the row has there.
    for field in schema.fields.iter().filter(|f| !f.is_deleted) {
        let given = assignments
            .iter()
            .find(|(name, value)| name.eq_ignore_ascii_case(&field.name) && !value.trim().eq_ignore_ascii_case("DEFAULT"));
        if let Some((_, value)) = given {
            let spans = calls(value).into_iter().map(|(span, _)| span).collect();
            if let Some(value) = with_numbers(value, spans) {
                supplied.push((field.name.clone(), value));
            }
            continue;
        }
        let Some(default) = declared_for(&field.name, &schema.defaults) else { continue };
        if crate::core::rql::generated::expression_for(&field.name, &schema.generated).is_some()
            || calls(&default.current(database)?).is_empty()
            // (Worked out before the write whoever is sent it.)
            || crate::core::rql::table_defaults::reads(database, default)
        {
            continue;
        }
        let literal = value_for_row(default, &field.db_type, database)?;
        supplied.push((field.name.clone(), crate::core::rql::table_defaults::as_written(literal, &field.db_type)));
    }
    if supplied.is_empty() {
        return Ok(None);
    }
    let Some(query) = lexer_ir::with_insert_values(&row_data.query, &supplied) else { return Ok(None) };
    Ok(Some(InsertRowData {
        table_name: row_data.table_name.clone(),
        query,
        on_conflict_do_nothing: row_data.on_conflict_do_nothing,
        on_conflict_update: row_data.on_conflict_update.clone(),
        on_conflict_target: row_data.on_conflict_target.clone(),
    }))
}

/// Whether the `ON CONFLICT` of the one-row `INSERT` `row_data` asks after a
/// column that takes the next number of a sequence. A row that was inserted
/// here under such a one is new, and is sent without the clause: a peer that
/// has the number has it in another row, of its own, for which it took the
/// same at the same moment. With the clause it updated or kept that one, and
/// the nodes had two rows under one key with nothing said.
///
/// One that names no key asks after all: such a number is to be in each. (A
/// row that another key holds back on a peer is not for its number.)
pub(crate) fn conflicts_by_a_number(database: u64, row_data: &InsertRowData, schema: &TableSchema) -> bool {
    let (columns, constraint) = match &row_data.on_conflict_update {
        Some(update) => (&update.arbiter, &update.constraint),
        None if row_data.on_conflict_do_nothing => (&row_data.on_conflict_target.columns, &row_data.on_conflict_target.constraint),
        None => return false,
    };
    let keys: Vec<Vec<String>> = match constraint {
        _ if !columns.is_empty() => vec![columns.clone()],
        Some(name) => constraint_columns(schema, &row_data.table_name, name.trim_matches('"')).into_iter().collect(),
        None => {
            let whole = schema.unique_keys.iter().filter(|k| !k.is_deleted).map(|k| k.columns.clone());
            let inline = schema.fields.iter().filter(|f| f.is_unique && !f.is_deleted).map(|f| vec![f.name.clone()]);
            let primary = primary_key_of_named(schema, &row_data.table_name).map(|k| k.columns);
            whole.chain(inline).chain(primary).collect()
        }
    };
    let Some(assignments) = lexer_ir::assignments_of_insert(&row_data.query) else { return false };
    let draws = |text: &str| calls(text).iter().any(|(_, moves)| *moves);
    let drawn = |column: &String| {
        let given = assignments
            .iter()
            .find(|(name, value)| name.eq_ignore_ascii_case(column) && !value.trim().eq_ignore_ascii_case("DEFAULT"));
        match given {
            Some((_, value)) => draws(value),
            None => declared_for(column, &schema.defaults).is_some_and(|d| d.current(database).is_ok_and(|text| draws(&text))),
        }
    };
    !keys.is_empty() && keys.iter().all(|key| key.iter().any(&drawn))
}

/// `text`, an `INSERT` of one row that ran here, as the peers may run it: with
/// the number of a `GENERATED ALWAYS` identity column in it, which only
/// `OVERRIDING SYSTEM VALUE` may give. (The clause was taken out before.)
pub(crate) fn told<'a>(schema: &TableSchema, text: Cow<'a, str>) -> Cow<'a, str> {
    if !schema.defaults.iter().any(|d| !d.is_deleted && d.identity == Some(IdentityKind::Always)) {
        return text;
    }
    match lexer_ir::overriding_system_value(&text) {
        Some(text) => Cow::Owned(text),
        None => text,
    }
}

/// `sql`, a write that ran here, without a `RETURNING` list that calls a
/// sequence function: a peer has no session to answer it for, and answers
/// nobody.
pub(crate) fn without_answer(sql: &str) -> &str {
    match lexer_ir::returning_split(sql) {
        Some((head, list)) if !calls(list).is_empty() => head.trim_end(),
        _ => sql,
    }
}

/// The `UPDATE` or `DELETE` `sql`, whose relation is the only one it reads,
/// with the numbers its calls of sequence functions give; `None` when it has
/// none. A `RETURNING` list is left alone: it changes no row ([`without_answer`]).
pub(crate) fn of_write(database: &Database, sql: &str) -> Result<Option<String>, String> {
    let mut calls = calls(sql);
    if calls.is_empty() {
        return Ok(None);
    }
    let end = lexer_ir::returning_split(sql).map_or(sql.len(), |(head, _)| head.len());
    calls.retain(|(span, _)| span.end <= end);
    if calls.iter().any(|(_, moves)| *moves) && !crate::core::rql::executor::writes_at_most_one_row(database, sql) {
        return Err("0A000: a sequence's next numbers in a statement that may write more than one row would go to other rows on \
                    the nodes replicating it: replication sends the statement, not the rows. Name one row by its primary key"
            .to_string());
    }
    let reads_the_row = |call: &str| crate::core::rql::expr::parse(&format!("CAST({call} AS TEXT)"), &[]).is_err();
    if calls.iter().any(|(span, _)| reads_the_row(&sql[span.clone()])) {
        return Err("0A000: a sequence function whose arguments are read from the row is not supported in an UPDATE or DELETE on \
                    a node that sends its statements to others: they have no session to call it in. Write the sequence's name"
            .to_string());
    }
    Ok(with_numbers(sql, calls.into_iter().map(|(span, _)| span).collect()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn found(sql: &str) -> Vec<(&str, bool)> {
        calls(sql).into_iter().map(|(span, moves)| (&sql[span], moves)).collect()
    }

    #[test]
    fn the_calls_of_sequence_functions_are_found() {
        assert_eq!(found("INSERT INTO t (a, b) VALUES (nextval('s'), 'nextval(''s'')')"), [("nextval('s')", true)]);
        assert_eq!(
            found("UPDATE t SET a = pg_catalog.setval ('s', nextval('s')), b = LASTVAL() WHERE c = currval('é''s(')"),
            [("pg_catalog.setval ('s', nextval('s'))", true), ("LASTVAL()", false), ("currval('é''s(')", false)]
        );
        for sql in [
            "UPDATE t SET nextval = 1, interval = 2 WHERE mine.nextval(3) = 1",
            "INSERT INTO t (a) VALUES ('x') /* nextval('s') */",
            "SELECT \"nextval\"('s'), $$nextval('s')$$",
        ] {
            assert!(found(sql).is_empty(), "{sql}");
        }
    }

    #[test]
    fn an_answer_that_asks_a_sequence_is_not_sent() {
        for (sql, sent) in [
            ("INSERT INTO t (a) VALUES (1) RETURNING a, currval('s')", "INSERT INTO t (a) VALUES (1)"),
            ("DELETE FROM t RETURNING LASTVAL()", "DELETE FROM t"),
            ("UPDATE t SET a = 1 RETURNING a, 'lastval()'", "UPDATE t SET a = 1 RETURNING a, 'lastval()'"),
            ("UPDATE t SET a = 1", "UPDATE t SET a = 1"),
        ] {
            assert_eq!(without_answer(sql), sent);
        }
    }

    #[test]
    fn a_call_that_cannot_be_made_is_left() {
        // (No session is at hand here.)
        let sql = "UPDATE t SET a = nextval('s') WHERE id = 1";
        assert_eq!(with_numbers(sql, calls(sql).into_iter().map(|(span, _)| span).collect()), None);
    }
}
