//! Running a `MERGE` (`core::rql::merge` parses it).
//!
//! In one transaction (its own outside a block), in three phases, so the
//! matching and the conditions see the target as it was before any action:
//!
//! 1. every source row is read, and for each the target rows its `ON`
//!    condition matches; with `WHEN NOT MATCHED BY SOURCE` clauses, every
//!    target row no source row matched. The rows a clause may update or
//!    delete are read `FOR UPDATE`: what is written to them is computed from
//!    what was read, and read without the lock it overwrote a change another
//!    session committed in between.
//! 2. each pair, unmatched source row and unmatched target row takes the
//!    first clause of its kind whose `AND` condition holds. A target row to
//!    be written twice, matched by two source rows, is 21000, as
//!    PostgreSQL's "cannot affect row a second time"; one matched twice and
//!    written once is not.
//! 3. each action is written as a statement of its own: by the target's
//!    primary key for an `UPDATE` or `DELETE`, so the target's triggers fire
//!    as for any write. What its values read by a query is worked out before
//!    the first of them (`Run::compute`). `RETURNING` reports each written row,
//!    `merge_action()` as its action. The target's statement triggers fire once
//!    around all of them (`trigger_exec::OverWrites`).
//!    Rows of one clause that no trigger and no `RETURNING` asks for one by one
//!    go some to a statement (`Run::write_keyed`).
//!
//! Row-level security holds each of these statements as it holds a client's
//! own. A target row the role may read and not write fails the `MERGE`, as in
//! PostgreSQL, so the locking reads are held to the `SELECT` policies alone
//! and the row to the `UPDATE` or `DELETE` ones before its action.
//!
//! A target without a key has its rows named by all their values
//! (`Run::write_unkeyed`), as a triggered write of such a table does. A
//! column-only table's are locked by those values once the clauses are
//! chosen, and all is read again if one was changed by then. Another's
//! cannot be locked, so each write counts its rows: with
//! another session's write in between the count is another, and the
//! statement is 40001, to be run again. Those writes are plain statements
//! too, and what a replica cannot address is refused for them as for any
//! (`shard::capture::addressable`).
//!
//! A view is merged into as a target without a key: its rows are read from it
//! and each is written through it, as an `UPDATE` of it is (`view_writes`), or
//! by its `INSTEAD OF` triggers.
//!
//! The definitions of a `WITH` before the `MERGE` are read as [`with_of`]
//! says.

use super::trigger_exec::{cast_of, cast_of_oid, ends_item, failed, failure, field, kept_name, key_match, literal, quote_ident, read_cast_of, visible_fields, Failure, Rows, Values};
use super::trigger_exec::{close_mark, open_mark, with_alone, with_before, with_clause, with_constant, with_definition};
// Each statement below carries expressions of the client's.
use super::trigger_exec::{query_as_caller as query_in, query_text_as_caller as query};
use super::*;
use crate::core::row::schema::SchemaField;
use crate::core::rql::cte::CteDef;
use crate::core::rql::merge::{Action, Merge, WhenClause, WhenKind, WithMerge, parse_merge};
use crate::core::sql_scan::after_leading_comments;

/// PostgreSQL's 21000 for a target row two source rows write.
pub(super) const MERGE_ROW_TWICE: &str = "MERGE command cannot affect row a second time";

/// Views' columns, by their names.
pub(super) type OfViews = std::collections::HashMap<String, Vec<SchemaField>>;

/// What an expression of the `MERGE` can name: the source row and the
/// target row, each by alias, and `merge_action()`.
struct Scope<'a> {
    /// Where the relations a subquery reads are looked up.
    database: &'a Database,
    merge: &'a Merge,
    /// The definitions of the `WITH` a subquery may read, with their columns.
    known: &'a [(String, Vec<String>)],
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
    /// What `old.` and `new.` read in a `RETURNING`; no row reads NULL.
    versions: Option<(Option<&'a Values>, Option<&'a Values>)>,
}

impl Scope<'_> {
    /// `old.column` or `new.column`; `None` where those names mean nothing.
    fn version_value(&self, qualifier: &str, column: &str, shown: bool) -> Option<Result<String, Failure>> {
        let (old, new) = self.versions?;
        let row = match qualifier {
            "old" => old,
            "new" => new,
            _ => return None,
        };
        let Some(f) = field(self.fields, column) else {
            return Some(Err(("42703".into(), format!("column {qualifier}.{column} does not exist"))));
        };
        let value = row.and_then(|row| row.iter().find(|(n, _)| n.eq_ignore_ascii_case(column))).and_then(|(_, v)| v.clone());
        Some(Ok(literal(&value, if shown { cast_of(f) } else { read_cast_of(f) })))
    }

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
    /// (`join_write::own_names`), `None` when they are not known; and what
    /// its relations go by.
    Query(Option<Vec<String>>, Vec<String>),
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
                // Of a relation an open query reads, whatever the row's go by:
                // `(SELECT max(v) FROM a WHERE a.id = t.id)` in a `MERGE INTO a t`.
                if queries.iter().any(|open| matches!(open, Open::Query(_, own) if own.contains(&qualifier))) {
                    out.push_str(&text[i..end]);
                    i = end;
                    continue;
                }
                if bytes[end + 1] == b'*' {
                    let expanded = if qualifier == scope.merge.source_alias && !scope.keep_source {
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
                    if let Some(value) = scope.version_value(&qualifier, &column, shown(&out, column_end, &queries)) {
                        out.push_str(&value?);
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
            let own = queries.iter().any(|open| matches!(open, Open::Query(Some(names), _) if names.iter().any(|n| n.eq_ignore_ascii_case(&word))));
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
                if queries.iter().any(|open| matches!(open, Open::Query(None, _))) {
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
                    let query = &text[i + 1..close];
                    Open::Query(
                        crate::core::rql::join_write::own_names(query, scope.known, scope.database),
                        crate::core::rql::join_write::own_relations(query),
                    )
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
async fn query_target(
    database: &Arc<Database>,
    state: &mut SessionState,
    sql: &str,
    held: bool,
    asked: Option<&str>,
) -> io::Result<Result<super::trigger_exec::Rows, String>> {
    let reading = policy_paths::LocksRead::when(state, held);
    let read = query_step(database, &mut *reading.state, sql, asked).await;
    drop(reading);
    read
}

/// Runs one of the statements a `MERGE` is made of; `asked` is its target
/// where the role's rights to that were asked of the `MERGE` whole
/// ([`target_rights`]): it reads whole rows, of which the role may read some
/// columns only.
async fn query_step(
    database: &Arc<Database>,
    state: &mut SessionState,
    sql: &str,
    asked: Option<&str>,
) -> io::Result<Result<super::trigger_exec::Rows, String>> {
    let Some(asked) = asked else { return query(database, state, sql).await };
    let step = AskedTarget::begin(state, asked);
    query(database, &mut *step.state, sql).await
}

/// Sets `SessionState::merge_target` while it lives.
struct AskedTarget<'a> {
    state: &'a mut SessionState,
    was: Option<String>,
}

impl<'a> AskedTarget<'a> {
    fn begin(state: &'a mut SessionState, target: &str) -> AskedTarget<'a> {
        let was = state.merge_target.replace(target.to_string());
        AskedTarget { state, was }
    }
}

impl Drop for AskedTarget<'_> {
    fn drop(&mut self) {
        self.state.merge_target = self.was.take();
    }
}

/// Asks the session's role for what `merge` does with its target
/// ([`privilege_statements::merge_refusal`]): whether its steps are not to be
/// asked again.
async fn target_rights(database: &Arc<Database>, state: &SessionState, merge: &Merge, fields: &[SchemaField]) -> Result<bool, Failure> {
    if !policy_paths::held_role(state) {
        return Ok(false);
    }
    fn values<'v>(list: impl Iterator<Item = &'v String>) -> Vec<String> {
        list.filter(|v| !v.eq_ignore_ascii_case("DEFAULT")).map(|v| format!("({v})")).collect()
    }
    let stored = |name: &str| field(fields, name).map(|f| f.name.clone());
    let mut writes: Vec<(&'static str, Vec<String>)> = Vec::new();
    // What sees the target's row, and what sees the source's alone.
    let (mut of_both, mut of_source) = (vec![format!("({})", merge.on)], Vec::new());
    for clause in &merge.clauses {
        let of_row = if clause.kind == WhenKind::NotMatchedByTarget { &mut of_source } else { &mut of_both };
        of_row.extend(clause.condition.as_ref().map(|c| format!("({c})")));
        match &clause.action {
            Action::Update(set) => {
                writes.push(("UPDATE", set.iter().filter_map(|(c, _)| stored(c)).collect()));
                of_row.extend(values(set.iter().map(|(_, v)| v)));
            }
            Action::Insert { columns, values: given } => {
                let given = given.as_deref().unwrap_or_default();
                let into = match columns {
                    Some(columns) => columns.iter().filter_map(|c| stored(c)).collect(),
                    None => fields.iter().take(given.len()).map(|f| f.name.clone()).collect(),
                };
                writes.push(("INSERT", into));
                of_row.extend(values(given.iter()));
            }
            Action::Delete => writes.push(("DELETE", Vec::new())),
            Action::Nothing => {}
        }
    }
    if let Some(list) = &merge.returning {
        of_both.push(list.clone());
        // `old` or `new` named whole is every column of the target.
        if whole_rows(&outputs(list, merge, &[], fields, true), merge, &[], fields).iter().any(|row| *row != Whole::Source) {
            of_both.push(format!("{}.*", quote_ident(&merge.target_alias)));
        }
    }
    let target = target_text(state, merge);
    let mut queries =
        vec![format!("SELECT {} FROM {target} AS {}, {}", of_both.join(", "), quote_ident(&merge.target_alias), merge.source)];
    if !of_source.is_empty() {
        queries.push(format!("SELECT {} FROM {}", of_source.join(", "), merge.source));
    }
    let all = queries.join(" ");
    let some = Box::pin(super::privilege_statements::merge_refusal(database, state, &merge.target, &super::privilege_statements::MergeUse { writes, queries }))
        .await
        .map_err(|(code, message)| (code.to_string(), message))?;
    // What a function reads is asked where it runs: each step asks then.
    Ok(some && !policy_paths::calls_a_routine(database, &all).await)
}

/// The target as the statements `merge` runs name it. A temporary table is
/// its real name by now (`temp_tables::rewrite`), so a target with the name
/// the session gave one is the permanent table, which was written with its
/// schema: `MERGE INTO public.t` wrote the temporary `t`.
fn target_text(state: &SessionState, merge: &Merge) -> String {
    let name = quote_ident(&merge.target);
    match state.temp_tables.iter().any(|t| t.name == merge.target) {
        true => format!("public.{name}"),
        false => name,
    }
}

async fn holds(database: &Arc<Database>, state: &mut SessionState, with: &With, condition: &str) -> io::Result<Result<bool, Failure>> {
    Ok(match query(database, state, &with.before(format!("SELECT CASE WHEN {condition} THEN TRUE ELSE FALSE END"))).await? {
        Ok(rows) => Ok(rows.rows.first().and_then(|r| r.first()).cloned().flatten().as_deref() == Some("t")),
        Err(e) => Err(failure(e)),
    })
}

/// What `merge` reads, each part in a query of its own that names its
/// relations: the target and the source, then every expression.
fn reads(merge: &Merge) -> Vec<String> {
    let mut out = vec![format!("SELECT 1 FROM {}", quote_ident(&merge.target)), format!("SELECT 1 FROM {}", merge.source)];
    let mut expression = |e: &str| out.push(format!("SELECT ({e})"));
    expression(&merge.on);
    for clause in &merge.clauses {
        if let Some(condition) = &clause.condition {
            expression(condition);
        }
        match &clause.action {
            Action::Update(set) => set.iter().for_each(|(_, value)| expression(value)),
            Action::Insert { values: Some(values), .. } => values.iter().for_each(|value| expression(value)),
            Action::Insert { values: None, .. } | Action::Delete | Action::Nothing => {}
        }
    }
    if let Some(returning) = &merge.returning {
        // (A list; a parenthesis around it would make a row of `*`.)
        out.push(format!("SELECT {returning}"));
    }
    out
}

/// Whether `text`, a definition's body, is a write.
fn writes(text: &str) -> bool {
    ["INSERT", "UPDATE", "DELETE", "MERGE"].iter().any(|w| crate::core::sql_scan::starts_with_keyword(text, w))
}

/// The `WITH` a `MERGE` is written after.
#[derive(Default)]
struct With {
    /// Before the query that reads the source, `WITH … ` or nothing.
    source: String,
    /// The definitions the other parts name, each as the rows it gave.
    known: Vec<(String, String)>,
    /// The columns of those.
    columns: Vec<(String, Vec<String>)>,
}

impl With {
    /// `text` with the definitions it names before it.
    fn before(&self, text: String) -> String {
        if self.known.is_empty() || !names_one(&self.known, &text) {
            return text;
        }
        with_before(&with_clause(&self.known, &text), &text)
    }
}

/// Whether `text` reads a relation named as one of `known`.
fn names_one(known: &[(String, String)], text: &str) -> bool {
    crate::core::rql::lock_set::relation_references(text)
        .iter()
        .any(|r| !r.is_written() && known.iter().any(|(name, _)| *name == r.name))
}

/// `merge` and its `WITH`, with a definition named as the target under
/// another name. The target is the table, whatever the `WITH` calls so, and
/// the statements run for a row name both.
fn apart(mut merge: Merge, mut defs: Vec<CteDef>) -> (Merge, Vec<CteDef>) {
    use crate::core::rql::cte::{replace_relation_references, written_name};
    let mut fresh = "rdb_with_query".to_string();
    let texts = reads(&merge);
    while texts.iter().chain(defs.iter().flat_map(|d| [&d.name, &d.body])).any(|text| text.contains(fresh.as_str())) {
        fresh.push('_');
    }
    let target = merge.target.clone();
    // Another definition reads it once it is defined; its own body reads the
    // table.
    let mut defined = false;
    for def in &mut defs {
        if defined {
            def.body = replace_relation_references(&def.body, &target, &fresh);
        } else if def.name == target {
            def.name = fresh.clone();
            defined = true;
        }
    }
    // An expression names it in a query alone: anywhere else the name is the
    // source's or the target's row.
    let before = format!("SELECT 1 FROM (SELECT 1) AS {} WHERE ", written_name(&target));
    let inside = |text: &mut String| {
        let read = replace_relation_references(&format!("{before}{text}"), &target, &fresh);
        if let Some(read) = read.strip_prefix(&before) {
            *text = read.to_string();
        }
    };
    const FROM: &str = "SELECT * FROM ";
    let source = replace_relation_references(&format!("{FROM}{}", merge.source), &target, &fresh);
    if let Some(source) = source.strip_prefix(FROM) {
        // Without an alias it goes by its name.
        merge.source = if source.trim() == fresh { format!("{fresh} AS {}", written_name(&target)) } else { source.to_string() };
    }
    inside(&mut merge.on);
    for clause in &mut merge.clauses {
        if let Some(condition) = &mut clause.condition {
            inside(condition);
        }
        match &mut clause.action {
            Action::Update(set) => set.iter_mut().for_each(|(_, value)| inside(value)),
            Action::Insert { values: Some(values), .. } => values.iter_mut().for_each(&inside),
            Action::Insert { values: None, .. } | Action::Delete | Action::Nothing => {}
        }
    }
    if let Some(returning) = &mut merge.returning {
        inside(returning);
    }
    (merge, defs)
}

/// The `WITH` of `defs` for `merge`. Read by the source's query alone they
/// stand before it as they are written, and it is run once. Otherwise, or
/// when one writes, each is run once and in order, and stands as its rows.
async fn with_of(database: &Arc<Database>, state: &mut SessionState, merge: &Merge, defs: &[CteDef]) -> io::Result<Result<With, Failure>> {
    if defs.is_empty() {
        return Ok(Ok(With::default()));
    }
    let named: Vec<(String, String)> = defs.iter().map(|d| (d.name.clone(), with_definition(d))).collect();
    // The target and the source come first.
    let elsewhere = reads(merge).iter().skip(2).any(|text| names_one(&named, text));
    if !elsewhere && !defs.iter().any(|d| writes(after_leading_comments(d.body.trim()))) {
        let recursive = if defs.iter().any(|d| d.recursive) { "RECURSIVE " } else { "" };
        let all: Vec<String> = named.into_iter().map(|(_, text)| text).collect();
        return Ok(Ok(With { source: format!("WITH {recursive}{} ", all.join(", ")), ..With::default() }));
    }
    let (known, columns) = match run_definitions(database, state, defs, &reads(merge).join(" ")).await? {
        Ok(known) => known,
        Err(e) => return Ok(Err(e)),
    };
    let source = with_clause(&known, &merge.source);
    Ok(Ok(With { source, known, columns }))
}

/// Runs the definitions `defs` in order, each once, and gives each that
/// returns rows as the constants they are. `rest` is what comes after them:
/// one that only reads and is named nowhere is not run, as in PostgreSQL.
/// With them, the columns of each.
#[allow(clippy::type_complexity)]
async fn run_definitions(
    database: &Arc<Database>,
    state: &mut SessionState,
    defs: &[CteDef],
    rest: &str,
) -> io::Result<Result<(Vec<(String, String)>, Vec<(String, Vec<String>)>), Failure>> {
    let mut known: Vec<(String, String)> = Vec::new();
    let mut columns: Vec<(String, Vec<String>)> = Vec::new();
    for (at, def) in defs.iter().enumerate() {
        let body = after_leading_comments(def.body.trim());
        let merges = parse_merge(body);
        let write = writes(body);
        let returns = match &merges {
            Some(Ok(merge)) => merge.returning.is_some(),
            _ => crate::core::rql::lexer_ir::returning_split(body).is_some(),
        };
        let named = |text: &str| crate::core::sql_scan::contains_ignore_ascii_case(text, def.name.replace('"', "\"\"").as_bytes());
        if !write && !named(rest) && !defs[at + 1..].iter().any(|d| named(&d.body)) {
            continue;
        }
        let text = if merges.is_some() || write && !returns {
            with_before(&with_clause(&known, body), body)
        } else {
            with_alone(&known, def)
        };
        let rows = match query(database, state, &text).await? {
            Ok(rows) => rows,
            Err(e) => return Ok(Err(failure(e))),
        };
        // One that returns nothing has nothing to be read by its name.
        if write && !returns {
            continue;
        }
        match with_constant(def, &rows) {
            Ok(text) => known.push((def.name.clone(), text)),
            Err(e) => return Ok(Err(e)),
        }
        let mut names: Vec<String> = rows.names.iter().map(|name| kept_name(name, &def.body)).collect();
        for (name, given) in names.iter_mut().zip(def.columns.iter().flatten()) {
            *name = given.clone();
        }
        columns.push((def.name.clone(), names));
    }
    Ok(Ok((known, columns)))
}

/// Everything `sql`, a statement a client wrote, answers, or its error.
pub(super) async fn run_as_caller(
    database: &Arc<Database>,
    state: &mut SessionState,
    sql: &str,
    result_formats: &[i16],
    omit_description: bool,
) -> io::Result<Result<Vec<u8>, Failure>> {
    let mut sink = std::io::Cursor::new(Vec::<u8>::new());
    let client_text = state.role_rights();
    let was_internal = std::mem::replace(&mut state.view_internal, true);
    let was_client = std::mem::replace(&mut state.client_text, client_text);
    // Its rows to this buffer, never a native session's answer.
    let was_capturing = std::mem::replace(&mut state.native_capture, false);
    let kept_result = state.native_result.take();
    let before = super::told_keys::body_begins(state, sql, client_text);
    let ran = internal_run(Box::pin(execute_inner_statement(database, state, &mut sink, sql, result_formats, omit_description))).await;
    super::told_keys::body_ends(state, before);
    state.native_capture = was_capturing;
    state.native_result = kept_result;
    state.view_internal = was_internal;
    state.client_text = was_client;
    ran?;
    let reply = sink.into_inner();
    if let Some(error) = super::view_statements::error_in(&reply) {
        return Ok(Err(error));
    }
    if state.statement_failed {
        return Ok(Err(failure(state.statement_error.clone().unwrap_or_else(|| "statement failed".to_string()))));
    }
    Ok(Ok(reply))
}

/// Runs a statement with a `MERGE` in or after its `WITH`
/// (`rql::merge::split_with_merge`), and answers it.
pub(super) async fn run_with_merge<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    statement: WithMerge,
    result_formats: &[i16],
    omit_description: bool,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let WithMerge { defs, rest, makes } = statement;
    // Each is read as it is run: one that cannot be, before any of them is.
    for def in &defs {
        if let Some(Err((code, message))) = parse_merge(crate::core::sql_scan::after_leading_comments(def.body.trim())) {
            return fail_statement(state, stream, code, &message).await;
        }
    }
    if let Some(crate::core::rql::merge::Makes { head, with_data: false }) = &makes {
        // The table is made as the query is described, which is not run.
        let mut of_views = OfViews::new();
        for part in defs.iter().map(|d| d.body.as_str()).chain([rest.as_str()]) {
            of_views.extend(Box::pin(written_views(database, part)).await);
        }
        let read = describe_with(database, &WithMerge { defs, rest, makes: None }, &of_views);
        let result = match read {
            Some(read) => super::view_statements::run_as_caller(database, state, &format!("{head}{read} WITH NO DATA")).await?.map_err(failure),
            None => Err(("0A000".into(), "a MERGE without a RETURNING list gives no columns to make a table of".into())),
        };
        return answer(database, state, stream, false, result.map(|tag| (Vec::new(), Some(tag)))).await;
    }
    match parse_merge(&rest) {
        Some(Ok(_)) if defs.iter().any(|d| d.recursive) => {
            return fail_statement(state, stream, "42601", "WITH RECURSIVE is not supported for MERGE statement").await;
        }
        Some(Ok(merge)) => return Box::pin(run_merge(database, state, stream, merge, defs, result_formats, omit_description)).await,
        Some(Err((code, message))) => return fail_statement(state, stream, code, &message).await,
        None => {}
    }
    // It would make a table, which is not what is run here.
    if !crate::core::sql_scan::starts_with_keyword(&rest, "INSERT")
        && crate::core::rql::lock_set::tokens_spanned(&rest).0.iter().any(|t| crate::core::rql::lock_set::is_kw(t, "INTO"))
    {
        return fail_statement(state, stream, "42601", "SELECT ... INTO is not allowed here").await;
    }
    let own_block = state.transaction.is_none();
    if own_block {
        if let Err(e) = super::view_statements::open_own_block(database, state).await? {
            return fail_statement(state, stream, sqlstate_for(&e), &e).await;
        }
    }
    // What its triggers raise is sent with the reply, and not lost with a
    // statement run in between (`notice::hold`).
    let notices = crate::core::notice::hold();
    let result = match Box::pin(run_definitions(database, state, &defs, &rest)).await? {
        Ok((known, _)) => {
            let text = with_before(&with_clause(&known, &rest), &rest);
            if let Some(makes) = makes {
                let made = format!("{}{text}", makes.head);
                // The table is this block's to undo. A client's block has
                // kept it aside already, for the statement as it came.
                let ran = if own_block {
                    Box::pin(super::view_statements::run_ddl_as_caller(database, state, &made)).await?
                } else {
                    Box::pin(super::view_statements::run_as_caller(database, state, &made)).await?
                };
                let result = ran.map(|tag| (Vec::new(), Some(tag))).map_err(failure);
                drop(notices);
                return answer(database, state, stream, own_block, result).await;
            }
            Box::pin(run_as_caller(database, state, &text, result_formats, omit_description)).await?.map(|reply| (reply, None))
        }
        Err(e) => Err(e),
    };
    drop(notices);
    answer(database, state, stream, own_block, result).await
}

/// What the target of a `MERGE` is.
#[derive(Clone, Copy, PartialEq, Eq)]
enum MergeInto {
    Table,
    /// A view that is written through.
    View,
    /// A view whose triggers do its writes.
    Triggers,
}

/// The writes the clauses of `merge` do, each once, in PostgreSQL's order.
fn verbs_of(merge: &Merge) -> Vec<crate::core::rql::view_targets::Verb> {
    use crate::core::rql::view_targets::Verb;
    let does = |verb: Verb| {
        merge.clauses.iter().any(|c| match c.action {
            Action::Insert { .. } => verb == Verb::Insert,
            Action::Update(_) => verb == Verb::Update,
            Action::Delete => verb == Verb::Delete,
            Action::Nothing => false,
        })
    };
    [Verb::Insert, Verb::Update, Verb::Delete].into_iter().filter(|v| does(*v)).collect()
}

/// The columns of the views `stmt` merges into, for its description.
pub(super) async fn written_views(database: &Arc<Database>, stmt: &str) -> OfViews {
    let mut out = OfViews::new();
    if !crate::core::rql::views::names_a_known_view(database, stmt) {
        return out;
    }
    for r in crate::core::rql::lock_set::relation_references(stmt) {
        if r.is_written()
            && database.schema_view(&r.name).is_none()
            && let Ok(Some(fields)) = super::trigger_exec::view_instead::fields_of(database, &r.name).await
        {
            out.insert(r.name, fields);
        }
    }
    out
}

/// Runs `merge`, written after the `WITH` of `defs`, and answers it.
pub(super) async fn run_merge<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    merge: Merge,
    defs: Vec<CteDef>,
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
    if merge.target_alias == merge.source_alias {
        return fail_statement(state, stream, "42712", &format!("name \"{}\" specified more than once", merge.target_alias)).await;
    }
    let (merge, defs) = if defs.iter().any(|d| d.name == merge.target) { apart(merge, defs) } else { (merge, defs) };
    let merge = compared_on_keys(database, merge, &defs);
    let mut into = MergeInto::Table;
    let mut schema = if database.names_a_view(&merge.target)
        && let Ok(Some(view)) = crate::core::rql::views::lookup(database, &merge.target, state.current_tx()).await
    {
        // Said as an UPDATE of one is.
        if view.kind != crate::core::rql::views::ViewKind::View {
            return fail_statement(state, stream, "42809", &format!("cannot change materialized view \"{}\"", view.name)).await;
        }
        let tx = state.current_tx();
        match Box::pin(view_writes::merges(database, &view, &verbs_of(&merge), tx)).await {
            Ok(true) => into = MergeInto::Triggers,
            Ok(false) => into = MergeInto::View,
            Err((code, message)) => return fail_statement(state, stream, code, &message).await,
        }
        match Box::pin(super::trigger_exec::view_instead::schema_of(database, &view, tx)).await {
            Ok(schema) => schema,
            Err(message) => return fail_statement(state, stream, "0A000", &message).await,
        }
    } else {
        let Some(view) = database.schema_view(&merge.target) else {
            return fail_statement(state, stream, "42P01", &format!("relation \"{}\" does not exist", merge.target)).await;
        };
        view.schema().clone()
    };
    let own_block = state.transaction.is_none();
    if own_block {
        if let Err(e) = super::view_statements::open_own_block(database, state).await? {
            return fail_statement(state, stream, sqlstate_for(&e), &e).await;
        }
    }
    // Its columns, as they are once no `ALTER TABLE` can change them.
    if into == MergeInto::Table {
        let mode = crate::core::mvcc::table_locks::TableMode::RowExclusive;
        let locked = database.lock_table(&merge.target, crate::core::mvcc::owner::ensure(), mode).await;
        let now = database.schema_view(&merge.target).map(|view| view.schema().clone());
        schema = match (locked, now) {
            (Ok(()), Some(now)) => now,
            (Ok(()), None) => {
                let gone = ("42P01".to_string(), format!("relation \"{}\" does not exist", merge.target));
                return answer(database, state, stream, own_block, Err(gone)).await;
            }
            (Err(e), _) => return answer(database, state, stream, own_block, Err(failure(e))).await,
        };
    }
    // What its triggers raise is sent with the reply, and not lost with a
    // statement run in between (`notice::hold`).
    let notices = crate::core::notice::hold();
    let mut out = Vec::<u8>::new();
    let result = match Box::pin(with_of(database, state, &merge, &defs)).await? {
        Ok(with) => {
            let run = Box::pin(merge_with_triggers(database, state, &mut out, &merge, &with, &schema, into, result_formats, omit_description));
            // A DEFERRABLE key is asked of all its rows.
            let (ran, keys) = match crate::core::rql::deferred_constraints::any_key() {
                true => crate::core::rql::deferred_constraints::written_together(run).await,
                false => (run.await, Vec::new()),
            };
            match ran? {
                Ok(count) => Box::pin(super::trigger_exec::keys_hold(database, state, keys)).await.map(|()| count),
                refused => refused,
            }
        }
        Err(e) => Err(e),
    };
    let result = result.map(|count| (out, Some(format!("MERGE {count}"))));
    drop(notices);
    answer(database, state, stream, own_block, result).await
}

/// `merge` with what it compares with a case-insensitive column by the keys:
/// each row's values are put into its texts, which say no collation
/// (`collation_given::PutIn`).
fn compared_on_keys(database: &Database, mut merge: Merge, defs: &[CteDef]) -> Merge {
    use crate::core::rql::collation_given::PutIn;
    let source = merge.source.trim();
    let found = crate::core::rql::join_write::source_relations(source).into_iter().next();
    let names = found.as_ref().map(|f| f.columns.clone()).unwrap_or_default();
    let relation = match source.starts_with('(') {
        true => match crate::core::sql_scan::matching_close(source, 0) {
            Some(close) => source[..=close].to_string(),
            None => return merge,
        },
        false => {
            let Some(table) = found.and_then(|f| f.table) else { return merge };
            table
        }
    };
    let with: Vec<_> = defs.iter().map(|d| (d.name.clone(), d.body.clone(), d.columns.clone().unwrap_or_default())).collect();
    let source = (merge.source_alias.clone(), relation, names);
    let target = |alias: &str| (alias.to_string(), merge.target.clone(), Vec::new());
    let own = vec![(merge.target_alias.clone(), merge.target.clone())];
    let on = PutIn::of(std::slice::from_ref(&source), own, &with, database).and_then(|keys| keys.on_keys(&merge.on, true));
    let both = PutIn::of(&[source, target(&merge.target_alias), target("old"), target("new")], Vec::new(), &with, database);
    if let Some(on) = on {
        merge.on = on;
    }
    let Some(both) = both else { return merge };
    let keyed = |text: &mut String, condition: bool| {
        if let Some(next) = both.on_keys(text, condition) {
            *text = next;
        }
    };
    for clause in merge.clauses.iter_mut() {
        if let Some(condition) = clause.condition.as_mut() {
            keyed(condition, true);
        }
        match &mut clause.action {
            Action::Update(set) => set.iter_mut().for_each(|(_, value)| keyed(value, false)),
            Action::Insert { values: Some(values), .. } => values.iter_mut().for_each(|value| keyed(value, false)),
            _ => {}
        }
    }
    if let Some(returning) = merge.returning.as_mut() {
        keyed(returning, false);
    }
    merge
}

/// Ends the block a statement opened for itself and sends its reply, with a
/// command tag where the reply has none, or its error.
pub(super) async fn answer<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    own_block: bool,
    result: Result<(Vec<u8>, Option<String>), Failure>,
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
        Ok((reply, tag)) => {
            if tag.is_none() {
                super::send_notices(stream).await?;
            }
            stream.write_all(&reply).await?;
            match tag {
                Some(tag) => send_command_complete(stream, &tag).await,
                None => Ok(()),
            }
        }
        Err((code, message)) => fail_statement(state, stream, &code, &message).await,
    }
}

/// One output of a `RETURNING`: its expression, and the name of its column
/// where the constants written into it would give another.
struct Output {
    expression: String,
    label: Option<String>,
}

/// The `RETURNING` list `list`, `*` as the source's columns and then the
/// target's, as PostgreSQL has it.
fn outputs(list: &str, merge: &Merge, source_names: &[String], fields: &[SchemaField], keep_source: bool) -> Vec<Output> {
    let source_alias = quote_ident(&merge.source_alias);
    let source = |out: &mut Vec<Output>| {
        if keep_source {
            // A description, whose source is there to be read.
            out.push(Output { expression: format!("{source_alias}.*"), label: None });
            return;
        }
        for name in source_names {
            out.push(Output { expression: format!("{source_alias}.{}", quote_ident(name)), label: Some(name.clone()) });
        }
    };
    let every = |qualifier: &str, out: &mut Vec<Output>| {
        for f in fields {
            out.push(Output { expression: format!("{qualifier}.{}", quote_ident(&f.name)), label: Some(f.name.clone()) });
        }
    };
    let mut out = Vec::new();
    for item in crate::core::sql_scan::split_top_level(list, b',') {
        let item = item.trim();
        if item == "*" {
            source(&mut out);
            every(&quote_ident(&merge.target_alias), &mut out);
            continue;
        }
        if let Some(qualifier) = item.strip_suffix(".*") {
            let bare = match qualifier.strip_prefix('"').and_then(|q| q.strip_suffix('"')) {
                Some(quoted) => quoted.replace("\"\"", "\""),
                None => qualifier.trim().to_ascii_lowercase(),
            };
            if bare == merge.source_alias {
                source(&mut out);
                continue;
            }
            if bare == merge.target_alias || bare == merge.target || bare == "old" || bare == "new" {
                every(qualifier, &mut out);
                continue;
            }
        }
        let (expression, label) = output_name(item);
        out.push(Output { expression: expression.to_string(), label });
    }
    out
}

/// An output without its alias, and its column's name: the alias, or what
/// PostgreSQL calls it.
fn output_name(item: &str) -> (&str, Option<String>) {
    let (expression, name) = crate::core::rql::subquery_rows::named(item);
    // (An alias is what follows the expression, whatever it spells.)
    if name.as_deref().is_some_and(|n| n != "cast" || expression.len() < item.len()) {
        return (expression, name);
    }
    // One in parentheses is called as it is without them.
    if expression.starts_with('(') && crate::core::sql_scan::matching_close(expression, 0) == Some(expression.len() - 1) {
        let inside = expression[1..expression.len() - 1].trim();
        let query = ["SELECT", "WITH", "VALUES"].iter().any(|w| crate::core::sql_scan::starts_with_keyword(inside, w));
        if !query && crate::core::sql_scan::split_top_level(inside, b',').len() == 1 {
            return (expression, output_name(inside).1);
        }
    }
    // A cast is called as what it casts.
    let nesting = crate::core::rql::expr::Nesting::of(expression);
    let cast_at = memchr::memmem::rfind_iter(expression.as_bytes(), b"::").find(|at| nesting.top_level(*at));
    if let Some(at) = cast_at
        && expression[at + 2..].bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b' ' | b'(' | b')' | b',' | b'[' | b']'))
    {
        let (_, inner) = output_name(expression[..at].trim());
        return (expression, inner.filter(|name| name != "?column?"));
    }
    if name.is_some() {
        // `CAST(… AS …)`; a constant is called by the type.
        let inside = expression.find('(').map_or("", |open| &expression[open + 1..expression.len() - 1]);
        let inner = crate::core::rql::join::find_keyword(inside, "AS", 0).and_then(|at| output_name(inside[..at].trim()).1);
        return (expression, inner.filter(|name| name != "?column?"));
    }
    let case = crate::core::sql_scan::starts_with_keyword(expression, "CASE") && expression.len() >= 3
        && expression.as_bytes()[expression.len() - 3..].eq_ignore_ascii_case(b"END");
    (expression, Some(if case { "case" } else { "?column?" }.to_string()))
}

/// The outputs `outputs` as a select list over the row `scope` has.
fn projected(outputs: &[Output], scope: &Scope<'_>) -> Result<String, Failure> {
    let mut items = Vec::with_capacity(outputs.len());
    for output in outputs {
        let text = substitute(&output.expression, scope)?;
        items.push(match &output.label {
            // One no value was written into has its own name still.
            Some(label) if text != output.expression || label != "?column?" => format!("{text} AS {}", label_text(label)),
            _ => text,
        });
    }
    Ok(items.join(", "))
}

/// A row that a `RETURNING` list names whole: `t`, `s`, `old`, `new`.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Whole {
    Target,
    Source,
    Old,
    New,
}

/// The rows `outputs` name whole; a column of that name is meant first, as in
/// PostgreSQL.
fn whole_rows(outputs: &[Output], merge: &Merge, source_names: &[String], fields: &[SchemaField]) -> Vec<Whole> {
    use crate::core::rql::lock_set::{Tok, column_key, is_kw, tokens_spanned};
    let mut out = Vec::new();
    for output in outputs {
        let toks = tokens_spanned(&output.expression).0;
        for (i, t) in toks.iter().enumerate() {
            let Tok::Word { text, quoted } = t else { continue };
            if i > 0 && (toks[i - 1] == Tok::Punct('.') || is_kw(&toks[i - 1], "AS")) || matches!(toks.get(i + 1), Some(Tok::Punct('.' | '('))) {
                continue;
            }
            let name = column_key(text, *quoted);
            if field(fields, &name).is_some() || source_names.iter().any(|n| n.eq_ignore_ascii_case(&name)) {
                continue;
            }
            let row = match name.as_str() {
                name if name == merge.target_alias => Whole::Target,
                name if name == merge.source_alias => Whole::Source,
                "old" => Whole::Old,
                "new" => Whole::New,
                _ => continue,
            };
            if !out.contains(&row) {
                out.push(row);
            }
        }
    }
    out
}

impl Scope<'_> {
    /// `row` as an item of a `FROM`, and whether there is one.
    fn whole(&self, row: Whole) -> (String, bool) {
        let null = || "NULL".to_string();
        let of_version = |name: &str| {
            let one = |f: &SchemaField| (f.name.clone(), self.version_value(name, &f.name, true).and_then(Result::ok).unwrap_or_else(null));
            self.fields.iter().map(one).collect::<Vec<_>>()
        };
        let (name, there, columns): (&str, bool, Vec<(String, String)>) = match row {
            Whole::Target => {
                let one = |f: &SchemaField| (f.name.clone(), self.target_value(&f.name, true).flatten().unwrap_or_else(null));
                (self.merge.target_alias.as_str(), self.target.is_some(), self.fields.iter().map(one).collect())
            }
            Whole::Source => {
                let one = |n: &String| (n.clone(), self.source_value(n, true).unwrap_or_else(null));
                (self.merge.source_alias.as_str(), self.source.is_some(), self.source_names.iter().map(one).collect())
            }
            Whole::Old => ("old", self.versions.is_some_and(|(old, _)| old.is_some()), of_version("old")),
            Whole::New => ("new", self.versions.is_some_and(|(_, new)| new.is_some()), of_version("new")),
        };
        let columns: Vec<String> = columns.into_iter().map(|(name, value)| format!("{value} AS {}", quote_ident(&name))).collect();
        (format!("(SELECT {}) AS {}", columns.join(", "), bare_name(name)), there)
    }

    /// The `FROM` that `rows` are read whole from; nothing for none. One that
    /// is not there is NULL, not a row of NULLs.
    fn from(&self, rows: &[Whole]) -> String {
        if rows.is_empty() {
            return String::new();
        }
        let (there, not): (Vec<_>, Vec<_>) = rows.iter().map(|row| self.whole(*row)).partition(|(_, there)| *there);
        let mut text = " FROM (SELECT 1 AS __one) AS __base".to_string();
        there.iter().for_each(|(row, _)| text.push_str(&format!(" CROSS JOIN {row}")));
        not.iter().for_each(|(row, _)| text.push_str(&format!(" LEFT JOIN {row} ON __base.__one = 0")));
        text
    }
}

/// `name` as it is written: bare where it can be, as a quoted alias keeps its
/// quotes in this engine's qualifier matching, so `"t"` was not the `t` of
/// `t.id`.
fn bare_name(name: &str) -> String {
    let bare = name.bytes().next().is_some_and(|b| b.is_ascii_lowercase() || b == b'_')
        && name.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_');
    if bare { name.to_string() } else { quote_ident(name) }
}

fn label_text(label: &str) -> String {
    format!("\"{}\"", label.replace('"', "\"\""))
}

/// A target row a clause was chosen for, or an unmatched source row, and
/// what is to be done to it.
#[derive(Clone)]
struct Chosen<'a> {
    clause: &'a WhenClause,
    source: Option<usize>,
    target: Option<Values>,
    /// How many rows hold these values, where no key tells them apart.
    copies: usize,
    /// Each column an `UPDATE` or `INSERT` writes and its value, where they
    /// were computed beforehand (`Run::compute`); and for an `UPDATE` of rows
    /// without a key all the values the row has then, where they are known.
    set: Vec<(String, String)>,
    after: Option<Vec<Option<String>>>,
}

/// One `MERGE` while it runs.
struct Run<'a> {
    database: &'a Arc<Database>,
    merge: &'a Merge,
    with: &'a With,
    schema: &'a crate::core::row::schema::TableSchema,
    into: MergeInto,
    fields: &'a [SchemaField],
    source: &'a Rows,
    outputs: Vec<Output>,
    /// The rows those name whole.
    whole: Vec<Whole>,
    /// The target's name as it is written.
    target: String,
    /// It again, where its steps are not to be asked for the rights to it.
    asked: Option<&'a str>,
    /// What an `INSERT` gives back: a row inserted and not returned need not
    /// be one the role may read.
    inserted: &'static str,
    result_formats: &'a [i16],
    omit_description: bool,
    described: bool,
    count: u64,
    /// The snapshot from before the first write, which a query in the
    /// `RETURNING` reads under.
    began: Option<crate::core::mvcc::Visibility>,
    /// What the queries gave that read nothing of a row and answer otherwise
    /// each time ([`Run::asked_once`]).
    given: parking_lot::Mutex<std::collections::HashMap<(usize, usize), String>>,
    /// Rows that are alike are given values of their own: a write takes no
    /// more of those it finds than it is for, whichever they are.
    counted: bool,
}

/// How many source rows' matches are read by one query, where
/// [`matched_by_key`] says they can be: a query for each took 0.2 ms.
const KEYS_AT_ONCE: usize = 256;

/// Where the `ON` condition is only `t.key = s.column`, whole numbers on both
/// sides and the key the target's whole one: the key among `fields` and the
/// column of the source.
fn matched_by_key(merge: &Merge, schema: &crate::core::row::schema::TableSchema, fields: &[SchemaField], source: &Rows) -> Option<(usize, usize)> {
    use crate::core::db_type::DbType;
    let plain = |text: &str| !text.is_empty() && text.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_');
    let side = |text: &str| {
        let (alias, column) = text.trim().split_once('.')?;
        (plain(alias) && plain(column)).then(|| (alias.to_string(), column.to_string()))
    };
    let on = merge.on.trim();
    let on = on.strip_prefix('(').and_then(|on| on.strip_suffix(')')).unwrap_or(on);
    let (left, right) = on.split_once('=')?;
    let (left, right) = (side(left)?, side(right)?);
    let (target, given) = if left.0 == merge.target_alias { (left, right) } else { (right, left) };
    if target.0 != merge.target_alias || given.0 != merge.source_alias || given.0 == target.0 {
        return None;
    }
    let whole = crate::core::rql::triggers::key_columns(schema)?;
    if whole != [target.1.as_str()] {
        return None;
    }
    let key = fields.iter().position(|f| f.name == target.1 && matches!(f.db_type, DbType::I16 | DbType::I32 | DbType::I64))?;
    let mut named = (0..source.names.len()).filter(|&at| source.names[at] == given.1);
    let column = named.next()?;
    // `int2`, `int4` and `int8`.
    (named.next().is_none() && matches!(source.types.get(column), Some(20 | 21 | 23))).then_some((key, column))
}

/// `value` as a value of the key `field`; `None` for a NULL and for a number
/// the column cannot hold.
fn whole_key(field: &SchemaField, value: &Option<String>) -> Option<i64> {
    use crate::core::db_type::DbType;
    let value: i64 = value.as_deref()?.parse().ok()?;
    let held = match field.db_type {
        DbType::I16 => i16::try_from(value).is_ok(),
        DbType::I32 => i32::try_from(value).is_ok(),
        _ => true,
    };
    held.then_some(value)
}

/// How many rows of one clause are written in one statement, and the text past
/// which it takes no more of them.
const ROWS_AT_ONCE: usize = 256;
const BYTES_AT_ONCE: usize = 1 << 18;

/// Puts the rows of one clause together, the deleted after the updated, with
/// the inserted staying where they are: one row for one clause and the next
/// for another was a statement for each. `of` gives a row's clause, and
/// whether it is inserted.
fn in_clause_order<'c, T>(rows: &mut [T], of: impl Fn(&T) -> (&'c WhenClause, bool)) {
    for span in rows.chunk_by_mut(|a, b| of(a).1 == of(b).1).filter(|span| span.first().is_some_and(|row| !of(row).1)) {
        // (The clauses are one list's: their places tell their order.)
        span.sort_by_key(|row| {
            let clause = of(row).0;
            (clause.action == Action::Delete, std::ptr::from_ref(clause) as usize)
        });
    }
}

/// Whether the expression `text` has a query in it.
fn has_a_query(text: &str) -> bool {
    crate::core::sql_scan::contains_ignore_ascii_case(text, b"select")
}

impl Run<'_> {
    fn scope<'s>(&'s self, source: Option<usize>, target: Option<&'s Values>, action: &'s str) -> Scope<'s> {
        Scope {
            database: self.database,
            merge: self.merge,
            known: &self.with.columns,
            source_names: &self.source.names,
            source_types: &self.source.types,
            source: source.map(|at| self.source.rows[at].as_slice()),
            fields: self.fields,
            target,
            target_null: target.is_none(),
            action,
            keep_source: false,
            returning: false,
            versions: None,
        }
    }

    /// The values that tell a row without a key from another: all but the
    /// generated ones, which follow from the rest, and a number as it is
    /// compared, whatever the zeros its scale shows.
    fn held(&self, row: &Values) -> Vec<Option<String>> {
        row.iter()
            .filter(|(name, _)| crate::core::rql::generated::expression_for(name, &self.schema.generated).is_none())
            .map(|(name, value)| {
                use crate::core::db_type::DbType;
                let value = value.as_deref()?;
                let f = field(self.fields, name);
                // Its padding is not stored.
                if f.is_some_and(|f| matches!(f.text_typmod(), Some(crate::core::rql::type_modifier::TextTypmod::Bpchar(_)))) {
                    return Some(value.trim_end_matches(' ').to_string());
                }
                Some(match f.map(|f| &f.db_type) {
                    Some(DbType::DECIMAL) if value.contains('.') => value.trim_end_matches('0').trim_end_matches('.').to_string(),
                    Some(DbType::F32 | DbType::F64) if value == "-0" => "0".to_string(),
                    _ => value.to_string(),
                })
            })
            .collect()
    }

    /// The condition that finds the rows that hold `row`'s values.
    fn named(&self, row: &Values) -> String {
        let mut text = key_match(self.schema, self.fields, row);
        if crate::core::rql::triggers::key_columns(self.schema).is_some() {
            return text;
        }
        // A day and 24 hours are equal, and shown as two values.
        for (name, value) in row {
            if value.is_some() && field(self.fields, name).is_some_and(|f| f.db_type == crate::core::db_type::DbType::INTERVAL) {
                text.push_str(&format!(" AND CAST({} AS text) = {}", quote_ident(name), literal(value, None)));
            }
        }
        text
    }

    /// The first clause for a row whose condition holds.
    async fn clause_for<'c>(
        &self,
        state: &mut SessionState,
        clauses: &'c [WhenClause],
        kind: WhenKind,
        source: Option<usize>,
        target: Option<&Values>,
    ) -> io::Result<Result<Option<&'c WhenClause>, Failure>> {
        for clause in clauses.iter().filter(|c| c.kind == kind) {
            let Some(condition) = &clause.condition else { return Ok(Ok(Some(clause))) };
            let text = match substitute(condition, &self.scope(source, target, clause.action.word())) {
                Ok(text) => text,
                Err(e) => return Ok(Err(e)),
            };
            match holds(self.database, state, self.with, &text).await? {
                Ok(true) => return Ok(Ok(Some(clause))),
                Ok(false) => {}
                Err(e) => return Ok(Err(e)),
            }
        }
        Ok(Ok(None))
    }

    /// The `SET` list of `chosen`, each expression over its row.
    fn set_list(&self, chosen: &Chosen<'_>) -> Result<Vec<(String, String)>, Failure> {
        let Action::Update(set) = &chosen.clause.action else { return Ok(Vec::new()) };
        let scope = self.scope(chosen.source, chosen.target.as_ref(), "UPDATE");
        let mut items = Vec::with_capacity(set.len());
        for (column, expression) in set {
            if field(self.fields, column).is_none() {
                return Err(("42703".into(), format!("column \"{column}\" of relation \"{}\" does not exist", self.merge.target)));
            }
            items.push((column.clone(), substitute(expression, &scope)?));
        }
        Ok(items)
    }

    /// Which clause's value at the place `at` `expression`, that of `chosen`'s
    /// row, is, where it is one query that is run once for the statement: it
    /// reads nothing of a row, and would answer otherwise the next time.
    fn asked_once(&self, chosen: &Chosen<'_>, at: usize, expression: &str) -> Option<(usize, usize)> {
        let written = match &chosen.clause.action {
            Action::Update(set) => set.get(at).map(|(_, value)| value.as_str()),
            Action::Insert { values: Some(values), .. } => values.get(at).map(String::as_str),
            _ => None,
        }?;
        let query = written.starts_with('(')
            && crate::core::sql_scan::matching_close(written, 0) == Some(written.len() - 1)
            && crate::core::sql_scan::starts_with_keyword(written[1..].trim_start(), "SELECT");
        (query && written == expression && crate::core::sql_scan::may_answer_anew(written))
            .then(|| (std::ptr::from_ref(chosen.clause) as usize, at))
    }

    /// Computes the values of `chosen` that have a query in them, before any
    /// row is written: run with the write, each saw the rows written before
    /// it. An `UPDATE` of rows without a key has all it sets computed:
    /// whether another row has those values is asked of them.
    async fn compute(&self, state: &mut SessionState, chosen: &mut Chosen<'_>) -> io::Result<Result<(), Failure>> {
        let inserts = matches!(chosen.clause.action, Action::Insert { .. });
        let set = if inserts { self.insert_items(chosen) } else { self.set_list(chosen) };
        let mut set = match set {
            Ok(set) => set,
            Err(e) => return Ok(Err(e)),
        };
        let mut once = Vec::with_capacity(set.len());
        for (at, (_, expression)) in set.iter_mut().enumerate() {
            let asked = self.asked_once(chosen, at, expression);
            let given = asked.and_then(|asked| self.given.lock().get(&asked).cloned());
            // (Asked no more: it is what the first row was given.)
            once.push(asked.filter(|_| given.is_none()));
            if let Some(given) = given {
                *expression = given;
            }
        }
        let every = !inserts && crate::core::rql::triggers::key_columns(self.schema).is_none();
        let mut after = chosen.target.clone().unwrap_or_default();
        let mut known = every;
        // The columns of a row query are read together: it is run once for
        // them (`sql_scan::row_assignments`).
        let mut together = std::collections::VecDeque::new();
        if set.iter().any(|(_, e)| crate::core::sql_scan::next_row_value(e, 0).is_some()) {
            let list: Vec<String> = set
                .iter()
                .filter(|(_, e)| !e.eq_ignore_ascii_case("DEFAULT") && (every || has_a_query(e)))
                .filter_map(|(column, e)| field(self.fields, column).map(|f| (f, e)))
                .enumerate()
                .map(|(n, (f, e))| match cast_of(f) {
                    Some(cast) => format!("CAST(({e}) AS {cast}) AS c{n}"),
                    None => format!("{e} AS c{n}"),
                })
                .collect();
            match query(self.database, state, &self.with.before(format!("SELECT {}", list.join(", ")))).await? {
                Ok(rows) => {
                    let mut row = rows.rows.into_iter().next().unwrap_or_default();
                    row.resize(list.len(), None);
                    together.extend(row);
                }
                Err(e) => return Ok(Err(failed(state, e))),
            }
        }
        for ((column, expression), asked) in set.into_iter().zip(once) {
            if expression.eq_ignore_ascii_case("DEFAULT") || !(every || has_a_query(&expression)) {
                known = false;
                chosen.set.push((column, expression));
                continue;
            }
            let Some(f) = field(self.fields, &column) else {
                // Refused as the row is written.
                chosen.set.push((column, expression));
                continue;
            };
            let text = match cast_of(f) {
                Some(cast) => format!("SELECT CAST(({expression}) AS {cast})"),
                None => format!("SELECT {expression}"),
            };
            let value = match together.pop_front() {
                Some(value) => value,
                None => match query(self.database, state, &self.with.before(text)).await? {
                    Ok(rows) => rows.rows.into_iter().next().and_then(|r| r.into_iter().next()).flatten(),
                    Err(e) => return Ok(Err(failed(state, e))),
                },
            };
            let text = literal(&value, cast_of(f));
            if let Some(asked) = asked {
                self.given.lock().insert(asked, text.clone());
            }
            chosen.set.push((column.clone(), text));
            if let Some(cell) = after.iter_mut().find(|(name, _)| name.eq_ignore_ascii_case(&column)) {
                cell.1 = value;
            }
        }
        chosen.after = known.then(|| self.held(&after));
        Ok(Ok(()))
    }

    /// Each column `chosen`, an `INSERT`, names and the expression it is
    /// given, over its row; none for `DEFAULT VALUES`.
    fn insert_items(&self, chosen: &Chosen<'_>) -> Result<Vec<(String, String)>, Failure> {
        let Action::Insert { columns, values: Some(values) } = &chosen.clause.action else { return Ok(Vec::new()) };
        let scope = self.scope(chosen.source, chosen.target.as_ref(), "INSERT");
        let columns: Vec<String> = match columns {
            Some(columns) => columns.clone(),
            // A shorter list gives the first columns.
            None => self.fields.iter().take(values.len()).map(|f| f.name.clone()).collect(),
        };
        if columns.len() != values.len() {
            let more = if columns.len() < values.len() { "expressions than target columns" } else { "target columns than expressions" };
            return Err(("42601".into(), format!("INSERT has more {more}")));
        }
        columns.into_iter().zip(values).map(|(column, value)| Ok((column, substitute(value, &scope)?))).collect()
    }

    fn insert_text(&self, chosen: &Chosen<'_>) -> Result<String, Failure> {
        if matches!(chosen.clause.action, Action::Insert { values: None, .. }) {
            return Ok(format!("INSERT INTO {} DEFAULT VALUES RETURNING {}", self.target, self.inserted));
        }
        let items = if chosen.set.is_empty() { self.insert_items(chosen)? } else { chosen.set.clone() };
        Ok(format!(
            "INSERT INTO {} ({}) VALUES ({}) RETURNING {}",
            self.target,
            items.iter().map(|(column, _)| quote_ident(column)).collect::<Vec<_>>().join(", "),
            items.iter().map(|(_, value)| value.as_str()).collect::<Vec<_>>().join(", "),
            self.inserted
        ))
    }

    /// Writes the rows of a table with a key, in the order they were chosen.
    async fn write_keyed(&mut self, state: &mut SessionState, out: &mut Vec<u8>, mut chosen: Vec<Chosen<'_>>) -> io::Result<Result<(), Failure>> {
        let together = self.rows_together().await;
        let inserts = together && !self.inserts_call_a_routine().await;
        // (A check's function sees the rows updated before its own too.)
        let named_by = if inserts { self.short_key(state) } else { None };
        if named_by.is_some() && self.any_order() {
            in_clause_order(&mut chosen, |c| (c.clause, matches!(c.clause.action, Action::Insert { .. })));
        }
        let mut at = 0;
        while let Some(next) = chosen.get(at) {
            let run = if together { chosen[at..].iter().take(ROWS_AT_ONCE).take_while(|c| std::ptr::eq(c.clause, next.clause)).count() } else { 1 };
            if run > 1 && inserts && matches!(next.clause.action, Action::Insert { values: Some(_), .. }) {
                match Box::pin(self.insert_run(state, &chosen[at..at + run])).await? {
                    Ok(taken) => at += taken,
                    Err(e) => return Ok(Err(e)),
                }
                continue;
            }
            if run > 1
                && let Some(key) = &named_by
            {
                let text = match self.keyed_text(key, &chosen[at..at + run]) {
                    Ok(text) => text,
                    Err(e) => return Ok(Err(e)),
                };
                if let Some(text) = text {
                    match query_step(self.database, state, &self.with.before(text), self.asked).await? {
                        Ok(stored) => self.count += stored.rows.len() as u64,
                        Err(e) => return Ok(Err(failed(state, e))),
                    }
                    at += run;
                    continue;
                }
            }
            // (All of the run: asked again from each, its rows were read as often.)
            for one in &chosen[at..at + run] {
                if let Err(e) = Box::pin(self.write(state, out, one, None)).await? {
                    return Ok(Err(e));
                }
            }
            at += run;
        }
        Ok(Ok(()))
    }

    /// Whether the rows one clause writes may go in one statement: to a
    /// table whose rows no trigger is run for, with no `RETURNING` to answer
    /// row by row.
    async fn rows_together(&self) -> bool {
        self.into == MergeInto::Table
            && self.outputs.is_empty()
            && !crate::core::rql::triggers::may_have_triggers(self.database, &self.merge.target).await
    }

    /// Whether as many of the rows that hold the same values can be written
    /// as a write is for: by the engine itself, with nothing else that is
    /// written by the same statement, as a trigger or a foreign key would.
    async fn can_count(&self, state: &SessionState) -> bool {
        use crate::core::rql::triggers;
        self.into == MergeInto::Table
            && triggers::key_columns(self.schema).is_none()
            && self.schema.unique_keys.iter().all(|k| k.is_deleted)
            && !self.fields.iter().any(|f| f.is_unique)
            && !policy_paths::held_role(state)
            && !crate::core::rql::declared_partitions::may_be_a_parent(self.database, &self.merge.target)
            && !crate::core::rql::asked::of_table(self.database, &self.merge.target)
            && (!self.database.has_table(triggers::TRIGGER_TABLE)
                || triggers::load(self.database, Some(&self.merge.target), state.current_tx())
                    .await
                    .is_ok_and(|all| all.iter().all(|trigger| trigger.disabled)))
    }

    /// Whether the rows the clauses update and delete may be written in any
    /// order: no update gives a unique value, which a row deleted or updated
    /// before may have had, or calls what may read the rows.
    fn any_order(&self) -> bool {
        self.schema.generated.is_empty()
            && self.schema.unique_keys.iter().all(|k| k.is_deleted || k.is_whole())
            && self.merge.clauses.iter().all(|clause| match &clause.action {
                Action::Update(set) => set
                    .iter()
                    .all(|(column, value)| !self.is_unique(column) && !has_a_query(value) && crate::core::rql::executor::calls_answer_alike(value)),
                _ => true,
            })
    }

    /// Whether `column` is of a key.
    fn is_unique(&self, column: &str) -> bool {
        self.fields.iter().any(|f| f.is_unique && f.name.eq_ignore_ascii_case(column))
            || self.schema.unique_keys.iter().any(|k| !k.is_deleted && k.columns.iter().any(|c| c.eq_ignore_ascii_case(column)))
    }

    /// The columns whose values name a row, each a whole number, a `uuid` or a
    /// text (no `character(n)`, which is compared without its blanks): rows
    /// named by a list of them are found by the key.
    fn short_key(&self, state: &SessionState) -> Option<Vec<SchemaField>> {
        use crate::core::db_type::DbType;
        use crate::core::rql::type_modifier::TextTypmod;
        if policy_paths::held_role(state) || crate::core::rql::declared_partitions::may_be_a_parent(self.database, &self.merge.target) {
            return None;
        }
        let columns = crate::core::rql::triggers::key_columns(self.schema)?;
        let short = |f: &SchemaField| match f.db_type {
            DbType::I16 | DbType::I32 | DbType::I64 | DbType::UUID => true,
            DbType::STRING => !f.json_text && !matches!(f.text_typmod(), Some(TextTypmod::Bpchar(_))),
            _ => false,
        };
        let named = |column: &String| self.fields.iter().find(|f| f.name.eq_ignore_ascii_case(column) && short(f)).cloned();
        columns.iter().map(named).collect::<Option<Vec<_>>>().filter(|key| !key.is_empty())
    }

    /// One statement for `rows`, which one clause updates or deletes and `key`
    /// names: one for each took 0.7 ms a row. `None` where they are not
    /// certain to be written as one by one.
    fn keyed_text(&self, key: &[SchemaField], rows: &[Chosen<'_>]) -> Result<Option<String>, Failure> {
        use crate::core::db_type::DbType;
        let mut keys: Vec<String> = Vec::with_capacity(rows.len());
        let mut bytes = 0;
        for chosen in rows {
            let mut values: Vec<String> = Vec::with_capacity(key.len());
            for column in key {
                let value = chosen.target.as_ref().and_then(|row| row.iter().find(|(name, _)| *name == column.name));
                let Some((_, value @ Some(text))) = value else { return Ok(None) };
                // (A whole number is written bare, which is read faster.)
                values.push(match text.parse::<i64>() {
                    Ok(number) if !matches!(column.db_type, DbType::UUID | DbType::STRING) => number.to_string(),
                    _ => literal(value, cast_of(column)),
                });
            }
            keys.push(values.join(", "));
            bytes += keys.last().map_or(0, String::len);
            if bytes > BYTES_AT_ONCE {
                return Ok(None);
            }
        }
        // `k IN (1, 2)`, `(a, b) IN ((1, 'x'), (2, 'y'))`.
        let columns = key.iter().map(|k| quote_ident(&k.name)).collect::<Vec<_>>().join(", ");
        let named = |keys: &[String]| match key.len() {
            1 => format!("{columns} IN ({})", keys.join(", ")),
            _ => format!("({columns}) IN (({}))", keys.join("), (")),
        };
        let set = match rows.first().map(|c| &c.clause.action) {
            Some(Action::Delete) => {
                return Ok(Some(format!("DELETE FROM {} WHERE {} RETURNING 1", self.target, named(&keys))));
            }
            Some(Action::Update(set)) => set,
            _ => return Ok(None),
        };
        // A unique value may pass from one row to the next. And a value of a
        // type that is not written with its name would come as text.
        let one_key = self.schema.generated.is_empty() && !set.iter().any(|(column, _)| self.is_unique(column) || key.iter().any(|k| k.name == *column));
        let typed = self.source.types.iter().all(|oid| cast_of_oid(*oid).is_some()) && self.fields.iter().all(|f| cast_of(f).is_some());
        if !one_key || !typed {
            return Ok(None);
        }
        let mut values: Vec<Vec<(String, String)>> = Vec::with_capacity(rows.len());
        for chosen in rows {
            let items = if chosen.set.is_empty() { self.set_list(chosen)? } else { chosen.set.clone() };
            // What one call gives is one row's.
            if items.iter().any(|(_, e)| has_a_query(e) || !crate::core::rql::executor::calls_answer_alike(e)) {
                return Ok(None);
            }
            bytes += items.iter().map(|(_, e)| e.len()).sum::<usize>();
            if bytes > BYTES_AT_ONCE {
                return Ok(None);
            }
            values.push(items);
        }
        let Some(first) = values.first().cloned() else { return Ok(None) };
        let mut assigned: Vec<String> = Vec::with_capacity(first.len());
        let mut names: Vec<String> = (0..key.len()).map(|at| format!("k{at}")).collect();
        let mut tuples = keys;
        for (at, (column, expression)) in first.iter().enumerate() {
            let column = quote_ident(column);
            if values.iter().all(|row| row[at].1 == *expression) {
                assigned.push(format!("{column} = {expression}"));
                continue;
            }
            assigned.push(format!("{column} = merged_set.c{at}"));
            names.push(format!("c{at}"));
            for (tuple, row) in tuples.iter_mut().zip(&values) {
                tuple.push_str(", ");
                tuple.push_str(&row[at].1);
            }
        }
        let target = &self.target;
        // (With no value of its own a row needs no list of them.)
        if names.len() == key.len() {
            return Ok(Some(format!("UPDATE {target} SET {} WHERE {} RETURNING 1", assigned.join(", "), named(&tuples))));
        }
        let met: Vec<String> =
            key.iter().enumerate().map(|(at, k)| format!("merged_row.{} = merged_set.k{at}", quote_ident(&k.name))).collect();
        Ok(Some(format!(
            "UPDATE {target} AS merged_row SET {} FROM (VALUES ({})) AS merged_set({}) WHERE {} RETURNING 1",
            assigned.join(", "),
            tuples.join("), ("),
            names.join(", "),
            met.join(" AND ")
        )))
    }

    /// Whether a value an insert gives, a default or a check calls a user's
    /// function: that sees the rows inserted before its own.
    async fn inserts_call_a_routine(&self) -> bool {
        let mut called = String::new();
        for clause in &self.merge.clauses {
            if let Action::Insert { values: Some(values), .. } = &clause.action {
                values.iter().for_each(|value| called.extend([value.as_str(), " "]));
            }
        }
        for default in self.schema.defaults.iter().filter(|d| !d.is_deleted) {
            called.extend([default.written.as_deref().unwrap_or(&default.expression), " "]);
        }
        for check in self.schema.checks.iter().filter(|c| !c.is_deleted) {
            called.extend([check.written.as_deref().unwrap_or(&check.expression), " "]);
        }
        crate::core::rql::functions::may_call_a_routine(self.database, &called).await
    }

    /// Writes the first of `rows`, all inserted by one clause, in order and as
    /// one `INSERT`, and says how many: a statement for each took 0.2 ms a row.
    async fn insert_run(&mut self, state: &mut SessionState, rows: &[Chosen<'_>]) -> io::Result<Result<usize, Failure>> {
        let mut columns = String::new();
        let mut tuples: Vec<String> = Vec::with_capacity(rows.len());
        let mut bytes = 0;
        for chosen in rows {
            if bytes >= BYTES_AT_ONCE {
                break;
            }
            let items = if chosen.set.is_empty() { self.insert_items(chosen) } else { Ok(chosen.set.clone()) };
            let items = match items {
                Ok(items) => items,
                Err(e) => return Ok(Err(e)),
            };
            if tuples.is_empty() {
                columns = items.iter().map(|(column, _)| quote_ident(column)).collect::<Vec<_>>().join(", ");
            }
            let tuple = format!("({})", items.iter().map(|(_, value)| value.as_str()).collect::<Vec<_>>().join(", "));
            bytes += tuple.len();
            tuples.push(tuple);
        }
        let text = self.with.before(format!("INSERT INTO {} ({columns}) VALUES {} RETURNING 1", self.target, tuples.join(", ")));
        match query_step(self.database, state, &text, self.asked).await? {
            Ok(stored) => self.count += stored.rows.len() as u64,
            Err(e) => return Ok(Err(failure(e))),
        }
        Ok(Ok(tuples.len()))
    }

    /// Writes what `chosen` says, and answers its `RETURNING`. Without a key,
    /// `unwritten` are the values of the rows still to be written.
    async fn write(
        &mut self,
        state: &mut SessionState,
        out: &mut Vec<u8>,
        chosen: &Chosen<'_>,
        unwritten: Option<&std::collections::HashSet<Vec<Option<String>>>>,
    ) -> io::Result<Result<(), Failure>> {
        let keyed = unwritten.is_none();
        let text = match (&chosen.clause.action, &chosen.target) {
            (Action::Nothing, _) | (Action::Update(_) | Action::Delete, None) => return Ok(Ok(())),
            (Action::Insert { .. }, _) => self.insert_text(chosen),
            (Action::Delete, Some(row)) => Ok(format!("DELETE FROM {} WHERE {} RETURNING *", self.target, self.named(row))),
            (Action::Update(_), Some(row)) => {
                let set = if chosen.set.is_empty() { self.set_list(chosen) } else { Ok(chosen.set.clone()) };
                set.map(|set| {
                    let items: Vec<String> = set.iter().map(|(c, v)| format!("{} = {v}", quote_ident(c))).collect();
                    format!("UPDATE {} SET {} WHERE {} RETURNING *", self.target, items.join(", "), self.named(row))
                })
            }
        };
        let text = match text {
            Ok(text) => self.with.before(text),
            Err(e) => return Ok(Err(e)),
        };
        let left_before = super::trigger_exec::rows_left_out();
        let step = Box::pin(query_step(self.database, state, &text, self.asked));
        let ran = match self.counted && chosen.target.is_some() {
            true => crate::core::row::table::at_most(chosen.copies as u64, step).await?,
            false => step.await?,
        };
        let stored = match ran {
            Ok(rows) => rows.rows,
            Err(e) => return Ok(Err(failed(state, e))),
        };
        // Not locked when they were read: written by another session since,
        // or joined by a row of the same values. A trigger's function that
        // gives NULL leaves a row as it is, and it is not counted, as in
        // PostgreSQL.
        // (A view's trigger is given the row whatever became of it since.)
        if !keyed && self.into != MergeInto::Triggers && let (false, Some(_)) = (matches!(chosen.clause.action, Action::Insert { .. }), &chosen.target) && stored.len() != chosen.copies {
            if stored.len() + super::trigger_exec::rows_left_out().saturating_sub(left_before) != chosen.copies {
                return Ok(Err(self.unwritten(state, std::slice::from_ref(chosen)).await));
            }
        }
        for row in stored {
            // A default or a trigger may have given it the values of another,
            // which would now be two.
            if let Some(unwritten) = unwritten.filter(|u| !u.is_empty()) {
                let values: Values = self.fields.iter().map(|f| f.name.clone()).zip(row.iter().cloned()).collect();
                if unwritten.contains(&self.held(&values)) {
                    return Ok(Err(needs_a_key(self.merge)));
                }
            }
            if let Err(e) = Box::pin(self.returned(state, out, chosen, row)).await? {
                return Ok(Err(e));
            }
        }
        Ok(Ok(()))
    }

    /// The error for rows that were neither written nor left as they were by a
    /// trigger's function that gives NULL: some of `chosen`.
    async fn unwritten(&self, state: &mut SessionState, chosen: &[Chosen<'_>]) -> Failure {
        if self.into != MergeInto::View {
            return changed_since();
        }
        let rows: Vec<(&Values, &'static str)> = chosen
            .iter()
            .filter_map(|c| match c.clause.action {
                Action::Update(_) => Some((c.target.as_ref()?, "UPDATE")),
                Action::Delete => Some((c.target.as_ref()?, "DELETE")),
                _ => None,
            })
            .collect();
        let (code, message) = Box::pin(view_writes::unwritten(self.database, state, &self.merge.target, &rows)).await;
        (code.into(), message)
    }

    /// Counts the row `row` as written, and answers the `RETURNING` for it.
    async fn returned(&mut self, state: &mut SessionState, out: &mut Vec<u8>, chosen: &Chosen<'_>, row: Vec<Option<String>>) -> io::Result<Result<(), Failure>> {
        self.count += 1;
        if self.outputs.is_empty() {
            return Ok(Ok(()));
        }
        let stored: Values = self.fields.iter().map(|f| f.name.clone()).zip(row).collect();
        let action = chosen.clause.action.word();
        let scope = Scope {
            returning: true,
            versions: Some(match chosen.clause.action {
                Action::Delete => (Some(&stored), None),
                Action::Update(_) => (chosen.target.as_ref(), Some(&stored)),
                _ => (None, Some(&stored)),
            }),
            ..self.scope(chosen.source, Some(&stored), action)
        };
        let list = match projected(&self.outputs, &scope) {
            Ok(list) => list,
            Err(e) => return Ok(Err(e)),
        };
        let list = self.with.before(format!("SELECT {list}{}", scope.from(&self.whole)));
        let read = Box::pin(query_in(self.database, state, &list, self.result_formats));
        let rows = match crate::core::rql::statement_snapshot::under(self.began.clone(), read).await? {
            Ok(rows) => rows,
            Err(e) => return Ok(Err(failed(state, e))),
        };
        if !self.described && !self.omit_description {
            if let Some(description) = &rows.description {
                out.extend_from_slice(description);
            }
        }
        self.described = true;
        for message in &rows.data {
            out.extend_from_slice(message);
        }
        Ok(Ok(()))
    }

    /// Writes rows that no key tells apart, each named by its values. One is
    /// not given the values of a row yet to be written: the two would be one
    /// from then on. It is put off until that one has been.
    async fn write_unkeyed(&mut self, state: &mut SessionState, out: &mut Vec<u8>, chosen: Vec<Chosen<'_>>) -> io::Result<Result<(), Failure>> {
        let mut work: std::collections::VecDeque<Chosen<'_>> = chosen.into();
        // (Where the rows written are counted, any that hold the same values
        // will do, and none waits.)
        let mut unwritten: std::collections::HashSet<Vec<Option<String>>> = match self.counted {
            true => std::collections::HashSet::new(),
            false => work.iter().filter_map(|c| c.target.as_ref()).map(|row| self.held(row)).collect(),
        };
        let mut inserts = Vec::new();
        let mut put_off = 0usize;
        while let Some(next) = work.pop_front() {
            if let Err(e) = crate::core::cancel::go_on() {
                return Ok(Err(failure(e)));
            }
            // An inserted row may hold the values of one yet to be written.
            if matches!(next.clause.action, Action::Insert { .. }) {
                inserts.push(next);
                continue;
            }
            let was = next.target.as_ref().map(|row| self.held(row)).unwrap_or_default();
            if next.after.as_ref().is_some_and(|now| *now != was && unwritten.contains(now)) {
                put_off += 1;
                work.push_back(next);
                if put_off >= work.len() {
                    // They wait for each other: written by one statement.
                    let rest: Vec<Chosen<'_>> = work.drain(..).collect();
                    unwritten.clear();
                    if let Err(e) = Box::pin(self.write_together(state, out, &rest)).await? {
                        return Ok(Err(e));
                    }
                }
                continue;
            }
            put_off = 0;
            unwritten.remove(&was);
            if let Err(e) = Box::pin(self.write(state, out, &next, Some(&unwritten))).await? {
                return Ok(Err(e));
            }
        }
        for insert in inserts {
            if let Err(e) = Box::pin(self.write(state, out, &insert, Some(&unwritten))).await? {
                return Ok(Err(e));
            }
        }
        Ok(Ok(()))
    }

    /// Writes the `UPDATE`s `rest`, whose rows take each other's values, as
    /// one statement that chooses each row's by the values it holds.
    async fn write_together(&mut self, state: &mut SessionState, out: &mut Vec<u8>, rest: &[Chosen<'_>]) -> io::Result<Result<(), Failure>> {
        let mut columns: Vec<&str> = Vec::new();
        let mut names: Vec<String> = Vec::with_capacity(rest.len());
        for chosen in rest {
            for (column, _) in &chosen.set {
                if !columns.contains(&column.as_str()) {
                    columns.push(column);
                }
            }
            names.push(chosen.target.as_ref().map(|row| self.named(row)).unwrap_or_default());
        }
        let items: Vec<String> = columns
            .iter()
            .map(|column| {
                let name = quote_ident(column);
                let mut text = format!("{name} = CASE");
                for (chosen, named) in rest.iter().zip(&names) {
                    let value = chosen.set.iter().find(|(c, _)| c == column).map_or(name.as_str(), |(_, v)| v.as_str());
                    text.push_str(&format!(" WHEN {named} THEN {value}"));
                }
                text.push_str(&format!(" ELSE {name} END"));
                text
            })
            .collect();
        let any: Vec<String> = names.iter().map(|n| format!("({n})")).collect();
        let any = any.join(" OR ");
        let text = format!("UPDATE {} SET {} WHERE {any} RETURNING *", self.target, items.join(", "));
        let left_before = super::trigger_exec::rows_left_out();
        let stored = match query_step(self.database, state, &text, self.asked).await? {
            Ok(rows) => rows.rows,
            Err(e) => return Ok(Err(failed(state, e))),
        };
        let asked = rest.iter().map(|c| c.copies).sum::<usize>();
        if stored.len() != asked {
            let left = super::trigger_exec::rows_left_out().saturating_sub(left_before);
            if stored.len() + left != asked {
                return Ok(Err(self.unwritten(state, rest).await));
            }
        }
        // Which row became which, by the values each was given.
        let mut left: Vec<usize> = rest.iter().map(|c| c.copies).collect();
        for row in stored {
            let values: Values = self.fields.iter().map(|f| f.name.clone()).zip(row.iter().cloned()).collect();
            let now = self.held(&values);
            let Some(at) = (0..rest.len()).find(|&i| left[i] > 0 && rest[i].after.as_ref() == Some(&now)) else {
                return Ok(Err(needs_a_key(self.merge)));
            };
            left[at] -= 1;
            if let Err(e) = Box::pin(self.returned(state, out, &rest[at], row)).await? {
                return Ok(Err(e));
            }
        }
        Ok(Ok(()))
    }
}

fn needs_a_key(merge: &Merge) -> Failure {
    ("0A000".into(), format!("MERGE needs a primary key on \"{}\" to tell its rows apart here", merge.target))
}

fn changed_since() -> Failure {
    ("40001".into(), "could not serialize access due to concurrent update".into())
}

/// The columns of its source `merge` reads: all of them, but where the role
/// may not read the whole of a table, those the statement names, as
/// PostgreSQL asks for. The rights to each are asked where it is read.
async fn source_columns(
    database: &Arc<Database>,
    state: &mut SessionState,
    merge: &Merge,
    with: &With,
    fields: &[SchemaField],
) -> io::Result<Result<String, Failure>> {
    let all = || Ok(Ok("*".to_string()));
    if !policy_paths::held_role(state) || merge.source.contains('(') {
        return all();
    }
    let Some(name) = merge.source.split_whitespace().next() else { return all() };
    // One of the `WITH`, or something it reads: its rows are had already.
    let bare = crate::core::sql_scan::last_name_segment(name).trim_matches('"');
    if crate::core::sql_scan::contains_ignore_ascii_case(&with.source, bare.as_bytes()) {
        return all();
    }
    let may = format!("SELECT has_table_privilege({}, 'SELECT')", literal(&Some(name.to_string()), None));
    match query(database, state, &may).await? {
        Ok(rows) if rows.rows.first().and_then(|r| r.first()).cloned().flatten().as_deref() == Some("f") => {}
        _ => return all(),
    }
    let Ok(Some((columns, _))) = Box::pin(describe_query(database, &format!("SELECT * FROM {name}"))).await else {
        return all();
    };
    let names: Vec<String> = columns.into_iter().map(|(name, _)| name).collect();
    // Every expression with a row of marks for the source's: a mark that is
    // written is a column that is named. Clauses no row comes to count too.
    let marks: Vec<Option<String>> = (0..names.len()).map(|at| Some(format!("\u{1}{at}\u{1}"))).collect();
    let scope = Scope {
        database,
        merge,
        known: &with.columns,
        source_names: &names,
        source_types: &[],
        source: Some(&marks),
        fields,
        target: None,
        target_null: true,
        action: "UPDATE",
        keep_source: false,
        returning: false,
        versions: Some((None, None)),
    };
    let mut written = String::new();
    let mut texts: Vec<&str> = vec![&merge.on];
    for clause in &merge.clauses {
        texts.extend(clause.condition.as_deref());
        match &clause.action {
            Action::Update(set) => texts.extend(set.iter().map(|(_, value)| value.as_str())),
            Action::Insert { values: Some(values), .. } => texts.extend(values.iter().map(String::as_str)),
            Action::Insert { values: None, .. } | Action::Delete | Action::Nothing => {}
        }
    }
    for text in texts {
        match substitute(text, &scope) {
            Ok(text) => written.push_str(&text),
            Err(e) => return Ok(Err(e)),
        }
    }
    if let Some(list) = &merge.returning {
        let listed = outputs(list, merge, &names, fields, false);
        // Its whole row is all its columns.
        if whole_rows(&listed, merge, &names, fields).contains(&Whole::Source) {
            return all();
        }
        match projected(&listed, &scope) {
            Ok(text) => written.push_str(&text),
            Err(e) => return Ok(Err(e)),
        }
    }
    let named: Vec<String> =
        names.iter().enumerate().filter(|(at, _)| written.contains(&format!("\u{1}{at}\u{1}"))).map(|(_, name)| quote_ident(name)).collect();
    // (None named: any right to a column will do.)
    Ok(Ok(if named.is_empty() { "1".to_string() } else { named.join(", ") }))
}

/// [`merge_rows`], with the triggers that fire once for all the rows.
#[allow(clippy::too_many_arguments)]
async fn merge_with_triggers(
    database: &Arc<Database>,
    state: &mut SessionState,
    out: &mut Vec<u8>,
    merge: &Merge,
    with: &With,
    schema: &crate::core::row::schema::TableSchema,
    into: MergeInto,
    result_formats: &[i16],
    omit_description: bool,
) -> io::Result<Result<u64, Failure>> {
    let mut set: Vec<String> = Vec::new();
    for clause in &merge.clauses {
        let Action::Update(assigned) = &clause.action else { continue };
        for (column, _) in assigned {
            // `(a, b) = (…)` sets each of them.
            for name in column.trim().trim_start_matches('(').trim_end_matches(')').split(',') {
                let name = name.trim().trim_matches('"').to_string();
                if !set.contains(&name) {
                    set.push(name);
                }
            }
        }
    }
    let triggers = database.has_table(crate::core::rql::triggers::TRIGGER_TABLE);
    let mut table = merge.target.clone();
    if triggers && into == MergeInto::View
        && let Ok(Some(view)) = crate::core::rql::views::lookup(database, &merge.target, state.current_tx()).await
    {
        (table, set) = match Box::pin(view_writes::table_under(database, &view, &set, state.current_tx())).await {
            Ok(under) => under,
            Err((code, message)) => return Ok(Err((code.to_string(), message))),
        };
    }
    let events = verbs_of(merge).into_iter().map(|verb| {
        let set = if verb == crate::core::rql::view_targets::Verb::Update { set.clone() } else { Vec::new() };
        (view_writes::event_of(verb), set)
    });
    let events = if triggers { events.collect() } else { Vec::new() };
    let fired = match Box::pin(super::trigger_exec::OverWrites::begin(database, state, table, events)).await? {
        Ok(fired) => fired,
        Err(e) => return Ok(Err(e)),
    };
    let mut read_again = 0;
    let count = loop {
        let mut changed = false;
        let rows = Box::pin(merge_rows(database, &mut *state, out, merge, with, schema, into, result_formats, omit_description, &mut changed));
        match fired.within(rows).await? {
            Ok(count) => break count,
            // A row changed before it was locked, and nothing is written yet.
            Err(_) if changed && read_again < super::trigger_exec::READ_AGAIN => read_again += 1,
            Err(e) => return Ok(Err(e)),
        }
    };
    Ok(fired.end(database, state).await?.map(|()| count))
}

#[allow(clippy::too_many_arguments)]
async fn merge_rows(
    database: &Arc<Database>,
    state: &mut SessionState,
    out: &mut Vec<u8>,
    merge: &Merge,
    with: &With,
    schema: &crate::core::row::schema::TableSchema,
    into: MergeInto,
    result_formats: &[i16],
    omit_description: bool,
    // Set where a row was changed before it was locked, and all may be read
    // again.
    changed: &mut bool,
) -> io::Result<Result<u64, Failure>> {
    let fields = visible_fields(schema);
    let target = target_text(state, merge);
    let target_alias = bare_name(&merge.target_alias);
    let columns_list = fields.iter().map(|f| quote_ident(&f.name)).collect::<Vec<_>>().join(", ");
    let keyed = crate::core::rql::triggers::key_columns(schema).is_some();

    let asked = match Box::pin(target_rights(database, state, merge, &fields)).await {
        Ok(asked) => asked.then_some(merge.target.as_str()),
        Err(e) => return Ok(Err(e)),
    };

    // What the policies ask of a row it updates, and of one it deletes. A
    // temporary table goes by its real name.
    let table = merge.target.clone();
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
    let read = match Box::pin(source_columns(database, state, merge, with, &fields)).await? {
        Ok(read) => read,
        Err(e) => return Ok(Err(e)),
    };
    let mut source = match query(database, state, &with_before(&with.source, &format!("SELECT {read} FROM {}", merge.source))).await? {
        Ok(rows) => rows,
        Err(e) => return Ok(Err(failed(state, e))),
    };
    let written = reads(merge).join(" ");
    for name in &mut source.names {
        *name = kept_name(name, &written);
    }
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
    // A row that no key names is not locked here: a column-only table's is
    // below, by its values, and another's is written only while it still
    // holds the values it was read with (`Run::write`).
    (lock_matched, lock_rest) = (lock_matched && keyed, lock_rest && keyed);
    let matched_lock = if lock_matched { " FOR UPDATE" } else { "" };
    let listed = merge.returning.as_ref().map(|list| outputs(list, merge, &source.names, &fields, false)).unwrap_or_default();
    let mut run = Run {
        database,
        merge,
        with,
        schema,
        into,
        fields: &fields,
        source: &source,
        whole: whole_rows(&listed, merge, &source.names, &fields),
        outputs: listed,
        target: target.clone(),
        asked,
        inserted: if merge.returning.is_none() && (into != MergeInto::Table || policy_paths::held_role(state)) { "1" } else { "*" },
        result_formats,
        omit_description,
        described: false,
        count: 0,
        given: Default::default(),
        began: None,
        counted: false,
    };
    // Rows equal in every value are one entry, with their number.
    let entries = |run: &Run<'_>, rows: Vec<Vec<Option<String>>>| -> Vec<(Values, String, usize)> {
        let mut all: Vec<(Values, String, usize)> = Vec::new();
        let mut at: std::collections::HashMap<String, usize> = std::collections::HashMap::new();
        for row in rows {
            let values: Values = fields.iter().map(|f| f.name.clone()).zip(row).collect();
            let name = if keyed { run.named(&values) } else { format!("{:?}", run.held(&values)) };
            match at.get(&name) {
                Some(&i) if !keyed => all[i].2 += 1,
                _ => {
                    at.insert(name.clone(), all.len());
                    all.push((values, name, 1));
                }
            }
        }
        all
    };
    let mut room = crate::core::large_memory::Growth::default();
    let mut bytes = 0u64;
    let size = |row: &Values| row.iter().map(|(n, v)| 64 + n.len() + v.as_ref().map_or(0, String::len)).sum::<usize>() as u64;
    let mut pairs: Vec<(usize, Values, String, usize)> = Vec::new();
    let mut unmatched: Vec<usize> = Vec::new();
    let mut matched: std::collections::HashSet<String> = std::collections::HashSet::new();
    // Read before the matching: a row another session adds in between is then
    // in neither, where read after it would be one that no source row matches.
    let mut every: Vec<(Values, String, usize)> = Vec::new();
    if merge.clauses.iter().any(|c| c.kind == WhenKind::NotMatchedBySource) {
        let all = match query_step(database, state, &format!("SELECT {columns_list} FROM {target}"), asked).await? {
            Ok(rows) => rows,
            Err(e) => return Ok(Err(failed(state, e))),
        };
        every = entries(&run, all.rows);
        bytes += every.iter().map(|(values, _, _)| size(values)).sum::<u64>();
        if let Err(e) = room.reach(bytes) {
            return Ok(Err(failure(e)));
        }
    }
    // The rows found for the source rows from the last multiple of
    // `KEYS_AT_ONCE` on, by their key.
    let by_key = if into == MergeInto::Table { matched_by_key(merge, schema, &fields, &source) } else { None };
    let mut by_value: std::collections::HashMap<i64, Vec<Vec<Option<String>>>> = std::collections::HashMap::new();
    for at in 0..source.rows.len() {
        let scope = Scope { target_null: false, ..run.scope(Some(at), None, "") };
        let on = match substitute(&merge.on, &scope) {
            Ok(on) => on,
            Err(e) => return Ok(Err(e)),
        };
        let found = if let Some((key, column)) = by_key {
            if at % KEYS_AT_ONCE == 0 {
                by_value.clear();
                let ahead = &source.rows[at..source.rows.len().min(at + KEYS_AT_ONCE)];
                let mut keys: Vec<i64> = ahead.iter().filter_map(|row| whole_key(&fields[key], &row[column])).collect();
                keys.sort_unstable();
                keys.dedup();
                if !keys.is_empty() {
                    let list = keys.iter().map(i64::to_string).collect::<Vec<_>>().join(", ");
                    let name = quote_ident(&fields[key].name);
                    let text = format!("SELECT {columns_list} FROM {target} AS {target_alias} WHERE {target_alias}.{name} IN ({list}){matched_lock}");
                    let rows = match query_target(database, state, &with.before(text), target_held, asked).await? {
                        Ok(rows) => rows.rows,
                        Err(e) => return Ok(Err(failed(state, e))),
                    };
                    for row in rows {
                        if let Some(value) = whole_key(&fields[key], &row[key]) {
                            by_value.entry(value).or_default().push(row);
                        }
                    }
                }
            }
            whole_key(&fields[key], &source.rows[at][column]).and_then(|value| by_value.get(&value)).cloned().unwrap_or_default()
        } else {
            let text = format!("SELECT {columns_list} FROM {target} AS {target_alias} WHERE {on}{matched_lock}");
            match query_target(database, state, &with.before(text), target_held, asked).await? {
                Ok(rows) => rows.rows,
                Err(e) => return Ok(Err(failed(state, e))),
            }
        };
        if found.is_empty() {
            unmatched.push(at);
            continue;
        }
        for (values, name, copies) in entries(&run, found) {
            bytes += size(&values);
            if let Err(e) = room.reach(bytes) {
                return Ok(Err(failure(e)));
            }
            matched.insert(name.clone());
            pairs.push((at, values, name, copies));
        }
    }
    let mut by_source = every;
    by_source.retain(|(_, name, _)| !matched.contains(name));

    // Phase 2: each row's first clause that holds, all of them before a row
    // is written, so that a condition reads the tables as they were.
    let mut work: Vec<(WhenKind, Option<usize>, Option<(Values, String, usize)>)> = Vec::new();
    work.extend(pairs.into_iter().map(|(at, values, name, copies)| (WhenKind::Matched, Some(at), Some((values, name, copies)))));
    work.extend(unmatched.into_iter().map(|at| (WhenKind::NotMatchedByTarget, Some(at), None)));
    work.extend(by_source.into_iter().map(|entry| (WhenKind::NotMatchedBySource, None, Some(entry))));
    let mut chosen: Vec<Chosen<'_>> = Vec::new();
    let mut written: std::collections::HashSet<String> = std::collections::HashSet::new();
    for (kind, at, entry) in work {
        let (mut row, name, copies) = match entry {
            Some((values, name, copies)) => (Some(values), Some(name), copies),
            None => (None, None, 1),
        };
        // Only now: the read above took every row of the table, matched ones
        // and all. One that is gone by now has nothing to be done to it.
        if kind == WhenKind::NotMatchedBySource && lock_rest && let Some(read) = &row {
            let again = format!("SELECT {columns_list} FROM {target} WHERE {} FOR UPDATE", run.named(read));
            let found = match query_target(database, state, &again, target_held, asked).await? {
                Ok(rows) => rows,
                Err(e) => return Ok(Err(failed(state, e))),
            };
            let Some(current) = found.rows.into_iter().next() else { continue };
            row = Some(fields.iter().map(|f| f.name.clone()).zip(current).collect());
        }
        let clause = match run.clause_for(state, &merge.clauses, kind, at, row.as_ref()).await? {
            Ok(Some(clause)) => clause,
            Ok(None) => continue,
            Err(e) => return Ok(Err(e)),
        };
        if clause.action == Action::Nothing {
            continue;
        }
        let may = match clause.action {
            Action::Update(_) => may_update.as_ref(),
            Action::Delete => may_delete.as_ref(),
            Action::Insert { .. } | Action::Nothing => None,
        };
        if let (Some(may), Some(row)) = (may, &row) {
            match Box::pin(policy_paths::row_meets(database, state, &table, &fields, row, may)).await? {
                Ok(None) => {}
                Ok(Some(policy)) => {
                    let policy = super::trigger_exec::policy_named(policy);
                    let message = format!("target row violates row-level security policy{policy} (USING expression) for table \"{}\"", merge.target);
                    return Ok(Err(("42501".into(), message)));
                }
                Err(e) => return Ok(Err(e)),
            }
        }
        if matches!(clause.action, Action::Update(_) | Action::Delete) && name.is_some_and(|name| !written.insert(name)) {
            return Ok(Err(("21000".into(), MERGE_ROW_TWICE.into())));
        }
        chosen.push(Chosen { clause, source: at, target: row, copies, set: Vec::new(), after: None });
    }
    if into == MergeInto::Table && super::trigger_exec::locked_by_values(schema) {
        let rows: Vec<&Values> = chosen.iter().filter_map(|c| c.target.as_ref()).collect();
        match Box::pin(super::trigger_exec::hold_by_values(database, state, &table, schema, &fields, &rows)).await? {
            Ok(true) => {}
            Ok(false) => {
                let mut read = format!("{} {} {}", with.source, merge.source, merge.on);
                for condition in merge.clauses.iter().filter_map(|c| c.condition.as_ref()) {
                    read.push(' ');
                    read.push_str(condition);
                }
                *changed = super::trigger_exec::finds_the_same(database, state, &read).await;
                return Ok(Err(changed_since()));
            }
            Err(e) => return Ok(Err(failed(state, e))),
        }
    }
    // One value is worked out for rows that are alike: where each is to have
    // its own, each is written by itself.
    let own_value = |chosen: &Chosen<'_>| match &chosen.clause.action {
        Action::Update(set) if !keyed && chosen.copies > 1 => set
            .iter()
            .enumerate()
            .any(|(at, (_, value))| crate::core::sql_scan::may_answer_anew(value) && run.asked_once(chosen, at, value).is_none()),
        _ => false,
    };
    if chosen.iter().any(own_value) {
        if !run.can_count(state).await {
            return Ok(Err(needs_a_key(merge)));
        }
        let mut apart: Vec<Chosen<'_>> = Vec::with_capacity(chosen.len());
        for mut next in chosen {
            let times = if own_value(&next) { std::mem::replace(&mut next.copies, 1) } else { 1 };
            bytes += next.target.as_ref().map_or(0, size) * (times as u64 - 1);
            if let Err(e) = room.reach(bytes) {
                return Ok(Err(failure(e)));
            }
            apart.extend(std::iter::repeat_n(next, times));
        }
        chosen = apart;
        run.counted = true;
    }
    // Computed once the rows are locked: what it calls is called once.
    for next in &mut chosen {
        let computed = match &next.clause.action {
            Action::Update(set) => !keyed || set.iter().any(|(_, value)| has_a_query(value)),
            Action::Insert { values: Some(values), .. } => values.iter().any(|value| has_a_query(value)),
            Action::Insert { values: None, .. } | Action::Delete | Action::Nothing => false,
        };
        if computed
            && let Err(e) = Box::pin(run.compute(state, next)).await?
        {
            return Ok(Err(e));
        }
    }

    // Phase 3: the writes, under a savepoint where the `RETURNING` has a
    // query: it reads what was there before them.
    let mark = if merge.returning.as_deref().is_some_and(has_a_query) { open_mark(database, state, None) } else { None };
    let mark = mark.map(|(id, began)| {
        run.began = Some(began);
        id
    });
    let wrote = if keyed {
        Box::pin(run.write_keyed(state, out, chosen)).await
    } else {
        Box::pin(run.write_unkeyed(state, out, chosen)).await
    };
    if let Some(id) = mark {
        close_mark(database, state, id, matches!(wrote, Ok(Ok(()))));
    }
    if let Err(e) = wrote? {
        return Ok(Err(e));
    }
    // No row to describe it by: a `RETURNING` says its columns all the same.
    if !run.described && !omit_description && !run.outputs.is_empty() {
        let scope = Scope { returning: true, versions: Some((None, None)), ..run.scope(None, None, "UPDATE") };
        let list = match projected(&run.outputs, &scope) {
            Ok(list) => list,
            Err(e) => return Ok(Err(e)),
        };
        let read = with.before(format!("SELECT {list}{}", scope.from(&run.whole)));
        if let Ok(rows) = query_in(database, state, &read, result_formats).await?
            && let Some(description) = &rows.description
        {
            out.extend_from_slice(description);
        }
    }
    Ok(Ok(run.count))
}

/// What a `MERGE … RETURNING` is described as: its list as a query over the
/// source, each target column a NULL of its type and `merge_action()` text.
/// `None` without `RETURNING` (no rows) or when it cannot be built.
pub(super) fn describe_text(database: &Database, merge: &Merge, of_views: &OfViews) -> Option<String> {
    let list = merge.returning.as_ref()?;
    let fields = match database.schema_view(&merge.target) {
        Some(view) => visible_fields(view.schema()),
        None => of_views.get(&merge.target)?.clone(),
    };
    let scope = Scope {
        database,
        merge,
        known: &[],
        source_names: &[],
        source_types: &[],
        source: None,
        fields: &fields,
        target: None,
        target_null: true,
        action: "UPDATE",
        keep_source: true,
        returning: true,
        versions: Some((None, None)),
    };
    let listed = outputs(list, merge, &[], &fields, true);
    let projected = projected(&listed, &scope).ok()?;
    // (The source is there to be read itself.)
    let rows = whole_rows(&listed, merge, &[], &fields).into_iter().filter(|row| *row != Whole::Source);
    let rows: String = rows.map(|row| format!(", {}", scope.whole(row).0)).collect();
    Some(format!("SELECT {projected} FROM {}{rows} LIMIT 0", merge.source))
}

/// What a statement with a `MERGE` in or after its `WITH` is described as:
/// each `MERGE` as [`describe_text`] has it. `None` when it gives no rows.
pub(super) fn describe_with(database: &Database, statement: &WithMerge, of_views: &OfViews) -> Option<String> {
    if statement.makes.is_some() {
        return None;
    }
    let mut defs = Vec::with_capacity(statement.defs.len());
    for def in &statement.defs {
        let body = after_leading_comments(def.body.trim());
        let text = match parse_merge(body) {
            // One without a RETURNING is read by nothing.
            Some(Ok(merge)) => match describe_text(database, &merge, of_views) {
                Some(text) => text,
                None => continue,
            },
            _ => def.body.clone(),
        };
        defs.push(with_definition(&CteDef { name: def.name.clone(), body: text, columns: def.columns.clone(), recursive: def.recursive }));
    }
    let rest = match parse_merge(&statement.rest) {
        Some(Ok(merge)) => describe_text(database, &merge, of_views)?,
        _ => statement.rest.clone(),
    };
    let recursive = if statement.defs.iter().any(|d| d.recursive) { "RECURSIVE " } else { "" };
    Some(if defs.is_empty() { rest } else { format!("WITH {recursive}{} {rest}", defs.join(", ")) })
}
