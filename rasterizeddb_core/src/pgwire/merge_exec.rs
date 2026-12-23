//! Running a `MERGE` (`core::rql::merge` parses it).
//!
//! In one transaction (its own outside a block), in two phases, so the
//! matching sees the target as it was before any action:
//!
//! 1. every source row is read, and for each the target rows its `ON`
//!    condition matches; with `WHEN NOT MATCHED BY SOURCE` clauses, every
//!    target row no source row matched. The rows a clause may update or
//!    delete are read `FOR UPDATE`: what is written to them is computed from
//!    what was read, and read without the lock it overwrote a change another
//!    session committed in between.
//! 2. each pair, unmatched source row and unmatched target row takes the
//!    first clause of its kind whose `AND` condition holds, and its action
//!    is written as a statement of its own: by the target's primary key for
//!    an `UPDATE` or `DELETE`, so the target's triggers fire as for any
//!    write. A target row written twice, matched by two source rows, is
//!    21000, as PostgreSQL's "cannot affect row a second time"; one matched
//!    twice and written once is not. `RETURNING` reports each written row,
//!    `merge_action()` as its action.
//!
//! Row-level security holds each of these statements as it holds a client's
//! own. A target row the role may read and not write fails the `MERGE`, as in
//! PostgreSQL, so the locking reads are held to the `SELECT` policies alone
//! and the row to the `UPDATE` or `DELETE` ones before its action.

use super::trigger_exec::{cast_of, cast_of_oid, ends_item, failure, field, key_match, literal, quote_ident, read_cast_of, visible_fields, Failure, Values};
// Each statement below carries expressions of the client's.
use super::trigger_exec::{query_as_caller as query_in, query_text_as_caller as query};
use super::*;
use crate::core::rql::merge::{Action, Merge, WhenKind};

/// What an expression of the `MERGE` can name: the source row and the
/// target row, each by alias, and `merge_action()`.
struct Scope<'a> {
    /// Where the relations a subquery reads are looked up.
    database: &'a Database,
    merge: &'a Merge,
    source_names: &'a [String],
    source_types: &'a [u32],
    /// The source row, or `None` where there is none (a `NOT MATCHED BY
    /// SOURCE` row); `Some(None)`-like absence is a NULL row.
    source: Option<&'a [Option<String>]>,
    fields: &'a [crate::core::row::schema::SchemaField],
    /// The target row; `None` leaves target references as written (the `ON`
    /// condition, read against the target itself).
    target: Option<&'a Values>,
    /// Whether target references read NULL (an unmatched source row).
    target_null: bool,
    action: &'a str,
    /// Source references left as written (a description, read against the
    /// source itself).
    keep_source: bool,
    /// Whether the text is the `RETURNING` list, where a column alone is
    /// shown as stored, a `character(n)` with its padding. An expression
    /// reads one as the type it is: written as text, `t.k = s.vc` compared
    /// `ab  ` with `ab`, and `WHEN MATCHED AND t.k = s.vc THEN UPDATE … WHEN
    /// MATCHED THEN DELETE` deleted the rows it was to update.
    returning: bool,
}

impl Scope<'_> {
    fn source_value(&self, column: &str, shown: bool) -> Option<String> {
        if self.keep_source {
            return Some(format!("{}.{}", self.merge.source_alias, quote_ident(column)));
        }
        let at = self.source_names.iter().position(|n| n.eq_ignore_ascii_case(column))?;
        let cast = self.source_types.get(at).copied().and_then(cast_of_oid).map(|c| if shown && c == "bpchar" { "text" } else { c });
        let value = self.source.and_then(|row| row.get(at).cloned()).flatten();
        Some(literal(&value, cast))
    }

    fn target_value(&self, column: &str, shown: bool) -> Option<Option<String>> {
        let f = field(self.fields, column)?;
        let cast_of = if shown { cast_of } else { read_cast_of };
        if self.target_null {
            return Some(Some(literal(&None, cast_of(f))));
        }
        // No row: the reference stays as written (the `ON` condition).
        let Some(row) = self.target else {
            return Some(None);
        };
        let value = row.iter().find(|(n, _)| n.eq_ignore_ascii_case(column)).and_then(|(_, v)| v.clone());
        Some(Some(literal(&value, cast_of(f))))
    }

    fn is_target(&self, qualifier: &str) -> bool {
        qualifier == self.merge.target_alias || qualifier == self.merge.target
    }
}

/// An open bracket of an expression.
enum Open {
    Bracket,
    /// A query, with the names that mean something of its own
    /// (`join_write::own_names`): `None` when they are not known.
    Query(Option<Vec<String>>),
}

/// `text` with source and target references written as literals (see
/// [`Scope`]), `merge_action()` as its action, and `s.*`/`t.*` as every
/// column.
fn substitute(text: &str, scope: &Scope<'_>) -> Result<String, Failure> {
    let bytes = text.as_bytes();
    let mut out = String::with_capacity(text.len() + 32);
    let mut i = 0;
    let mut queries: Vec<Open> = Vec::new();
    let read_word = |at: usize| -> (String, usize, bool) {
        if bytes[at] == b'"' {
            let end = crate::core::sql_scan::quoted_end(bytes, at, b'"');
            (text[at + 1..end.saturating_sub(1).max(at + 1)].replace("\"\"", "\""), end, true)
        } else {
            let mut j = at;
            while j < bytes.len() && (bytes[j].is_ascii_alphanumeric() || bytes[j] == b'_') {
                j += 1;
            }
            (text[at..j].to_ascii_lowercase(), j, false)
        }
    };
    // Whether the reference written after `out` and ending at `end` is an
    // output of its own.
    let shown = |out: &str, end: usize, brackets: &[Open]| {
        let before = out.trim_end();
        scope.returning && brackets.is_empty() && (before.is_empty() || before.ends_with(',')) && ends_item(&text[end..])
    };
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'\'' {
            let end = crate::core::sql_scan::string_literal_end(bytes, i, false);
            out.push_str(&text[i..end]);
            i = end;
            continue;
        }
        if b.is_ascii_alphabetic() || b == b'_' || b == b'"' {
            let (word, end, _) = read_word(i);
            let after_dot = i > 0 && bytes[i - 1] == b'.';
            if after_dot {
                out.push_str(&text[i..end]);
                i = end;
                continue;
            }
            // `alias.col` or `alias.*`.
            if bytes.get(end) == Some(&b'.') && end + 1 < bytes.len() {
                let qualifier = word.clone();
                if bytes[end + 1] == b'*' {
                    let expanded = if qualifier == scope.merge.source_alias {
                        Some(scope.source_names.iter().map(|n| format!("{} AS {}", scope.source_value(n, true).unwrap_or_default(), quote_ident(n))).collect::<Vec<_>>().join(", "))
                    } else if scope.is_target(&qualifier) && (scope.target.is_some() || scope.target_null) {
                        Some(scope.fields.iter().map(|f| format!("{} AS {}", scope.target_value(&f.name, true).flatten().unwrap_or_default(), quote_ident(&f.name))).collect::<Vec<_>>().join(", "))
                    } else {
                        None
                    };
                    if let Some(expanded) = expanded {
                        out.push_str(&expanded);
                        i = end + 2;
                        continue;
                    }
                }
                if bytes[end + 1] == b'"' || bytes[end + 1].is_ascii_alphabetic() || bytes[end + 1] == b'_' {
                    let (column, column_end, _) = read_word(end + 1);
                    if qualifier == scope.merge.source_alias {
                        match scope.source_value(&column, shown(&out, column_end, &queries)) {
                            Some(v) => out.push_str(&v),
                            None => return Err(("42703".into(), format!("column {qualifier}.{column} does not exist"))),
                        }
                        i = column_end;
                        continue;
                    }
                    if scope.is_target(&qualifier) {
                        match scope.target_value(&column, shown(&out, column_end, &queries)) {
                            Some(Some(v)) => out.push_str(&v),
                            Some(None) => out.push_str(&text[i..column_end]),
                            None => return Err(("42703".into(), format!("column {qualifier}.{column} does not exist"))),
                        }
                        i = column_end;
                        continue;
                    }
                }
                out.push_str(&text[i..end]);
                i = end;
                continue;
            }
            if word == "merge_action" && text[end..].trim_start().starts_with('(') {
                let close = crate::core::sql_scan::matching_close(text, end + text[end..].find('(').unwrap_or(0)).unwrap_or(end);
                out.push_str(&format!("CAST('{}' AS text)", scope.action));
                i = close + 1;
                continue;
            }
            // A bare column: the source's or the target's, never both.
            if text[end..].trim_start().starts_with('(') {
                out.push_str(&text[i..end]);
                i = end;
                continue;
            }
            // A column of a relation an open query reads is that query's, as
            // is the name of the relation: `EXISTS (SELECT 1 FROM hold WHERE
            // id = t.id)`.
            let own = queries.iter().any(|open| matches!(open, Open::Query(Some(names)) if names.iter().any(|n| n.eq_ignore_ascii_case(&word))));
            // `(SELECT max(v) AS n FROM h)`.
            let label = !queries.is_empty() && last_word(&out).eq_ignore_ascii_case("AS");
            if own || label {
                out.push_str(&text[i..end]);
                i = end;
                continue;
            }
            let in_source = scope.source_names.iter().any(|n| n.eq_ignore_ascii_case(&word));
            let in_target = field(scope.fields, &word).is_some();
            if in_source && in_target {
                return Err(("42702".into(), format!("column reference \"{word}\" is ambiguous")));
            }
            // In a query the name may be a column of what it reads, where that
            // is not known (`own_names`). Taken for the row's, `EXISTS (SELECT 1 FROM h
            // WHERE id = t.id)` held of every row, and a DELETE took them all.
            let in_query = || -> Result<(), Failure> {
                if queries.iter().any(|open| matches!(open, Open::Query(None))) {
                    return Err((
                        "0A000".into(),
                        format!("column \"{word}\" in a subquery of MERGE needs the name of its table: write it as table.{word}"),
                    ));
                }
                Ok(())
            };
            if in_source {
                in_query()?;
                out.push_str(&scope.source_value(&word, shown(&out, end, &queries)).unwrap_or_default());
            } else if in_target {
                match scope.target_value(&word, shown(&out, end, &queries)) {
                    Some(Some(v)) => {
                        in_query()?;
                        out.push_str(&v);
                    }
                    _ => out.push_str(&text[i..end]),
                }
            } else {
                out.push_str(&text[i..end]);
            }
            i = end;
            continue;
        }
        let ch = text[i..].chars().next().expect("in bounds");
        match ch {
            '(' => {
                let inner = text[i + 1..].trim_start_matches(|c: char| c == '(' || c.is_whitespace());
                let query = ["SELECT", "WITH"].iter().any(|w| crate::core::sql_scan::starts_with_keyword(inner, w));
                queries.push(if query {
                    let close = crate::core::sql_scan::matching_close(text, i).unwrap_or(text.len());
                    Open::Query(crate::core::rql::join_write::own_names(&text[i + 1..close], scope.database))
                } else {
                    Open::Bracket
                });
            }
            ')' => {
                queries.pop();
            }
            _ => {}
        }
        out.push(ch);
        i += ch.len_utf8();
    }
    Ok(out)
}

/// The word `text` ends with, or `""`.
fn last_word(text: &str) -> &str {
    let text = text.trim_end();
    let start = text.rfind(|c: char| !(c.is_alphanumeric() || c == '_')).map_or(0, |at| {
        at + text[at..].chars().next().map_or(1, char::len_utf8)
    });
    &text[start..]
}

/// Runs the locking read `sql` of the target ([`policy_paths::LocksRead`]).
async fn query_target(database: &Arc<Database>, state: &mut SessionState, sql: &str, held: bool) -> io::Result<Result<super::trigger_exec::Rows, String>> {
    let reading = policy_paths::LocksRead::when(state, held);
    let read = query(database, &mut *reading.state, sql).await;
    drop(reading);
    read
}

async fn holds(database: &Arc<Database>, state: &mut SessionState, condition: &str) -> io::Result<Result<bool, Failure>> {
    Ok(match query(database, state, &format!("SELECT CASE WHEN {condition} THEN TRUE ELSE FALSE END")).await? {
        Ok(rows) => Ok(rows.rows.first().and_then(|r| r.first()).cloned().flatten().as_deref() == Some("t")),
        Err(e) => Err(failure(e)),
    })
}

/// Runs `merge` and answers it.
pub(super) async fn run_merge<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    merge: Merge,
    result_formats: &[i16],
    omit_description: bool,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let read_only = state.transaction.as_ref().map(|t| t.read_only).unwrap_or(state.default_read_only);
    if read_only {
        return fail_statement(state, stream, "25006", &read_only_message("MERGE")).await;
    }
    let Some(view) = database.schema_view(&merge.target) else {
        return fail_statement(state, stream, "42P01", &format!("relation \"{}\" does not exist", merge.target)).await;
    };
    let schema = view.schema().clone();
    drop(view);
    if !crate::core::rql::triggers::names_rows(&schema) && merge.clauses.iter().any(|c| matches!(c.action, Action::Update(_) | Action::Delete)) {
        return fail_statement(
            state,
            stream,
            "0A000",
            &format!("MERGE needs a primary key on \"{}\" to update or delete its rows here", merge.target),
        )
        .await;
    }
    let own_block = state.transaction.is_none();
    if own_block {
        if let Err(e) = super::view_statements::open_own_block(database, state).await? {
            return send_error_response(stream, sqlstate_for(&e), &e).await;
        }
    }
    let mut out = Vec::<u8>::new();
    let result = Box::pin(merge_rows(database, state, &mut out, &merge, &schema, result_formats, omit_description)).await?;
    if own_block {
        let ended = Box::pin(super::end_own_block(database, state, result.is_ok())).await;
        if result.is_ok() && let Err((code, message)) = ended {
            return send_error_response(stream, code, &message).await;
        }
    }
    match result {
        Ok(count) => {
            stream.write_all(&out).await?;
            send_command_complete(stream, &format!("MERGE {count}")).await
        }
        Err((code, message)) => {
            if state.transaction.is_some() {
                fail_statement(state, stream, &code, &message).await
            } else {
                send_error_response(stream, &code, &message).await
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn merge_rows(
    database: &Arc<Database>,
    state: &mut SessionState,
    out: &mut Vec<u8>,
    merge: &Merge,
    schema: &crate::core::row::schema::TableSchema,
    result_formats: &[i16],
    omit_description: bool,
) -> io::Result<Result<u64, Failure>> {
    let fields = visible_fields(schema);
    let target = quote_ident(&merge.target);
    // Bare where it can be: a quoted alias keeps its quotes in this engine's
    // qualifier matching, so `"t"` was not the `t` of `t.id`.
    let target_alias = if merge.target_alias.bytes().next().is_some_and(|b| b.is_ascii_lowercase() || b == b'_')
        && merge.target_alias.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
    {
        merge.target_alias.clone()
    } else {
        quote_ident(&merge.target_alias)
    };
    let columns_list = fields.iter().map(|f| quote_ident(&f.name)).collect::<Vec<_>>().join(", ");

    // What the policies ask of a row it updates, and of one it deletes. A
    // temporary table goes by its real name.
    let table = state.temp_tables.iter().find(|t| t.name == merge.target).map_or_else(|| merge.target.clone(), |t| t.real.clone());
    let updates = merge.clauses.iter().any(|c| matches!(c.action, Action::Update(_)));
    let deletes = merge.clauses.iter().any(|c| c.action == Action::Delete);
    let (mut may_update, mut may_delete) = (None, None);
    for (wanted, command, may) in [(updates, "UPDATE", &mut may_update), (deletes, "DELETE", &mut may_delete)] {
        if wanted {
            *may = match Box::pin(policy_paths::row_condition(database, state, &table, command)).await {
                Ok(condition) => condition,
                Err((code, message)) => return Ok(Err((code.to_string(), message))),
            };
        }
    }
    let target_held = may_update.is_some() || may_delete.is_some();

    // Phase 1: the source, and what each source row matches.
    let source = match query(database, state, &format!("SELECT * FROM {}", merge.source)).await? {
        Ok(rows) => rows,
        Err(e) => return Ok(Err(failure(e))),
    };
    let writes = |kind: WhenKind, delete: bool| {
        merge.clauses.iter().any(|c| c.kind == kind && if delete { c.action == Action::Delete } else { matches!(c.action, Action::Update(_)) })
    };
    let (mut lock_matched, mut lock_rest) = (writes(WhenKind::Matched, false), writes(WhenKind::NotMatchedBySource, false));
    // A row lock asks for UPDATE, which a role that may only delete has not.
    if !(lock_matched || lock_rest) && merge.clauses.iter().any(|c| c.action == Action::Delete) {
        let may = format!("SELECT has_table_privilege({}, 'UPDATE')", literal(&Some(target.clone()), None));
        if query(database, state, &may).await?.is_ok_and(|r| r.rows.first().and_then(|r| r.first()).cloned().flatten().as_deref() == Some("t")) {
            (lock_matched, lock_rest) = (writes(WhenKind::Matched, true), writes(WhenKind::NotMatchedBySource, true));
        }
    } else {
        lock_matched |= writes(WhenKind::Matched, true);
        lock_rest |= writes(WhenKind::NotMatchedBySource, true);
    }
    let matched_lock = if lock_matched { " FOR UPDATE" } else { "" };
    let mut pairs: Vec<(usize, Values)> = Vec::new();
    let mut unmatched: Vec<usize> = Vec::new();
    let mut matched_keys: std::collections::HashSet<String> = std::collections::HashSet::new();
    for (at, row) in source.rows.iter().enumerate() {
        let scope = Scope {
            database,
            merge,
            source_names: &source.names,
            source_types: &source.types,
            source: Some(row),
            fields: &fields,
            target: None,
            target_null: false,
            action: "",
            keep_source: false,
            returning: false,
        };
        let on = match substitute(&merge.on, &scope) {
            Ok(on) => on,
            Err(e) => return Ok(Err(e)),
        };
        let read = format!("SELECT {columns_list} FROM {target} AS {target_alias} WHERE {on}{matched_lock}");
        let found = match query_target(database, state, &read, target_held).await? {
            Ok(rows) => rows,
            Err(e) => return Ok(Err(failure(e))),
        };
        if found.rows.is_empty() {
            unmatched.push(at);
            continue;
        }
        for target_row in found.rows {
            let values: Values = fields.iter().map(|f| f.name.clone()).zip(target_row).collect();
            matched_keys.insert(key_match(schema, &fields, &values));
            pairs.push((at, values));
        }
    }
    let mut by_source: Vec<Values> = Vec::new();
    if merge.clauses.iter().any(|c| c.kind == WhenKind::NotMatchedBySource) {
        let all = match query(database, state, &format!("SELECT {columns_list} FROM {target}")).await? {
            Ok(rows) => rows,
            Err(e) => return Ok(Err(failure(e))),
        };
        for row in all.rows {
            let values: Values = fields.iter().map(|f| f.name.clone()).zip(row).collect();
            if !matched_keys.contains(&key_match(schema, &fields, &values)) {
                by_source.push(values);
            }
        }
    }

    // Phase 2: each row's first clause that holds, as a write of its own.
    let mut work: Vec<(WhenKind, Option<usize>, Option<Values>)> = Vec::new();
    work.extend(pairs.into_iter().map(|(at, values)| (WhenKind::Matched, Some(at), Some(values))));
    work.extend(unmatched.into_iter().map(|at| (WhenKind::NotMatchedByTarget, Some(at), None)));
    work.extend(by_source.into_iter().map(|values| (WhenKind::NotMatchedBySource, None, Some(values))));
    // A row inserted and not returned need not be one the role may read.
    let inserted = if merge.returning.is_none() && policy_paths::held_role(state) { "1" } else { "*" };
    let mut count = 0u64;
    let mut described = false;
    let mut written: std::collections::HashSet<String> = std::collections::HashSet::new();
    for (kind, source_at, mut target_row) in work {
        // Only now: the read above took every row of the table, matched ones
        // and all. One that is gone by now has nothing to be done to it.
        if kind == WhenKind::NotMatchedBySource && lock_rest && let Some(row) = &target_row {
            let again = format!("SELECT {columns_list} FROM {target} WHERE {} FOR UPDATE", key_match(schema, &fields, row));
            let found = match query_target(database, state, &again, target_held).await? {
                Ok(rows) => rows,
                Err(e) => return Ok(Err(failure(e))),
            };
            let Some(current) = found.rows.into_iter().next() else { continue };
            target_row = Some(fields.iter().map(|f| f.name.clone()).zip(current).collect());
        }
        let source_row = source_at.map(|at| source.rows[at].as_slice());
        let mut chosen = None;
        for clause in merge.clauses.iter().filter(|c| c.kind == kind) {
            let scope = Scope {
                database,
                merge,
                source_names: &source.names,
                source_types: &source.types,
                source: source_row,
                fields: &fields,
                target: target_row.as_ref(),
                target_null: target_row.is_none(),
                action: clause.action.word(),
                keep_source: false,
                returning: false,
            };
            let applies = match &clause.condition {
                None => true,
                Some(condition) => {
                    let text = match substitute(condition, &scope) {
                        Ok(text) => text,
                        Err(e) => return Ok(Err(e)),
                    };
                    match holds(database, state, &text).await? {
                        Ok(holds) => holds,
                        Err(e) => return Ok(Err(e)),
                    }
                }
            };
            if applies {
                chosen = Some(clause);
                break;
            }
        }
        let Some(clause) = chosen else { continue };
        let may = match clause.action {
            Action::Update(_) => may_update.as_ref(),
            Action::Delete => may_delete.as_ref(),
            Action::Insert { .. } | Action::Nothing => None,
        };
        if let (Some(may), Some(row)) = (may, &target_row) {
            match Box::pin(policy_paths::row_meets(database, state, &table, &fields, row, may)).await? {
                Ok(true) => {}
                Ok(false) => {
                    let message = format!("target row violates row-level security policy (USING expression) for table \"{}\"", merge.target);
                    return Ok(Err(("42501".into(), message)));
                }
                Err(e) => return Ok(Err(e)),
            }
        }
        if matches!(clause.action, Action::Update(_) | Action::Delete)
            && let Some(row) = &target_row
            && !written.insert(key_match(schema, &fields, row))
        {
            return Ok(Err((
                "21000".into(),
                "MERGE command cannot affect row a second time: more than one source row matches one target row".into(),
            )));
        }
        let scope = Scope {
            database,
            merge,
            source_names: &source.names,
            source_types: &source.types,
            source: source_row,
            fields: &fields,
            target: target_row.as_ref(),
            target_null: target_row.is_none(),
            action: clause.action.word(),
            keep_source: false,
            returning: false,
        };
        let write = match &clause.action {
            Action::Nothing => continue,
            Action::Delete => {
                let Some(row) = &target_row else { continue };
                format!("DELETE FROM {target} WHERE {} RETURNING *", key_match(schema, &fields, row))
            }
            Action::Update(set) => {
                let Some(row) = &target_row else { continue };
                let mut items = Vec::new();
                for (column, expr) in set {
                    if field(&fields, column).is_none() {
                        return Ok(Err(("42703".into(), format!("column \"{column}\" of relation \"{}\" does not exist", merge.target))));
                    }
                    match substitute(expr, &scope) {
                        Ok(value) => items.push(format!("{} = {value}", quote_ident(column))),
                        Err(e) => return Ok(Err(e)),
                    }
                }
                format!("UPDATE {target} SET {} WHERE {} RETURNING *", items.join(", "), key_match(schema, &fields, row))
            }
            Action::Insert { columns, values } => match values {
                None => format!("INSERT INTO {target} DEFAULT VALUES RETURNING {inserted}"),
                Some(values) => {
                    let columns: Vec<String> = columns.clone().unwrap_or_else(|| fields.iter().map(|f| f.name.clone()).collect());
                    let mut items = Vec::new();
                    for value in values {
                        match substitute(value, &scope) {
                            Ok(v) => items.push(v),
                            Err(e) => return Ok(Err(e)),
                        }
                    }
                    format!(
                        "INSERT INTO {target} ({}) VALUES ({}) RETURNING {inserted}",
                        columns.iter().map(|c| quote_ident(c)).collect::<Vec<_>>().join(", "),
                        items.join(", ")
                    )
                }
            },
        };
        let stored = match query(database, state, &write).await? {
            Ok(rows) => rows,
            Err(e) => return Ok(Err(failure(e))),
        };
        for row in stored.rows {
            count += 1;
            let Some(list) = &merge.returning else { continue };
            let after: Values = fields.iter().map(|f| f.name.clone()).zip(row).collect();
            let returned = Scope {
                database,
                merge,
                source_names: &source.names,
                source_types: &source.types,
                source: source_row,
                fields: &fields,
                target: Some(&after),
                target_null: false,
                action: clause.action.word(),
                keep_source: false,
                returning: true,
            };
            let projected = match substitute(list, &returned) {
                Ok(p) => p,
                Err(e) => return Ok(Err(e)),
            };
            let rows = match query_in(database, state, &format!("SELECT {projected}"), result_formats).await? {
                Ok(rows) => rows,
                Err(e) => return Ok(Err(failure(e))),
            };
            if !described && !omit_description {
                if let Some(description) = &rows.description {
                    out.extend_from_slice(description);
                }
            }
            described = true;
            for message in &rows.data {
                out.extend_from_slice(message);
            }
        }
    }
    Ok(Ok(count))
}

/// What a `MERGE … RETURNING` is described as: its list as a query over the
/// source, each target column a NULL of its type and `merge_action()` text.
/// `None` without `RETURNING` (no rows) or when it cannot be built.
pub(super) fn describe_text(database: &Database, merge: &Merge) -> Option<String> {
    let list = merge.returning.as_ref()?;
    let view = database.schema_view(&merge.target)?;
    let fields = visible_fields(view.schema());
    drop(view);
    let scope = Scope {
        database,
        merge,
        source_names: &[],
        source_types: &[],
        source: None,
        fields: &fields,
        target: None,
        target_null: true,
        action: "UPDATE",
        keep_source: true,
        returning: true,
    };
    let projected = substitute(list, &scope).ok()?;
    Some(format!("SELECT {projected} FROM {} LIMIT 0", merge.source))
}
