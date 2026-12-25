//! Calls of a database's functions that stand for a row, or for numbered
//! rows, written as what the passes after this one read:
//!
//! - `SELECT f(1)` and `(f(1)).a` of a function that returns a table's row:
//!   a query over the call in a `FROM` list, `(SELECT __rdb_row."a" FROM f(1)
//!   AS __rdb_row)`, which is NULL where the function returns no row;
//! - `f(1) WITH ORDINALITY`: a derived table of its rows and their numbers.
//!   (One of a PL/pgSQL function that is run for each row beside it is
//!   numbered where those rows are read, `functions::call_by_row`.)

use super::functions::{self, Call, Refusal, Routine, RoutineKind, RowsShape};
use super::views::quote_ident;
use crate::core::database::Database;
use crate::core::mvcc::TxId;
use crate::core::sql_scan::{contains_ignore_ascii_case, is_identifier_byte, starts_with_keyword};
use std::borrow::Cow;
use rclite::Arc;

/// The relation of a call in an expression: one that is no row at all is
/// NULL there, where the same call in a `FROM` list is a row of NULLs.
pub(super) const ROW: &str = "__rdb_row";

/// The relation whose rows are numbered.
const NUMBERED: &str = "__rdb_numbered";

/// The most calls of one statement written so.
const MOST: usize = 256;

/// `sql` with such calls so written, `None` where it has none.
pub(super) async fn rewrite(database: &Arc<Database>, sql: &str, tx: Option<TxId>) -> Result<Option<String>, Refusal> {
    let numbered = in_ordinality(database, sql, tx).await?;
    // (What a table stores evaluates no query.)
    if super::stored_calls::is_declaration(sql) {
        return Ok(numbered);
    }
    let rows = in_expressions(database, numbered.as_deref().unwrap_or(sql), tx).await?;
    Ok(rows.or(numbered))
}

/// Where the `WITH ORDINALITY` that follows the byte `end` of `sql` ends.
pub(super) fn ordinality_after(sql: &str, end: usize) -> Option<usize> {
    let rest = sql[end..].trim_start();
    if !starts_with_keyword(rest, "WITH") {
        return None;
    }
    let word = rest["WITH".len()..].trim_start();
    starts_with_keyword(word, "ORDINALITY").then(|| sql.len() - word.len() + "ORDINALITY".len())
}

/// `sql` with each `WITH ORDINALITY` blanked, its bytes where they were: what
/// follows is then read as the alias of the call before it.
pub(super) fn without_ordinality(sql: &str) -> Cow<'_, str> {
    if !contains_ignore_ascii_case(sql, b"ordinality") {
        return Cow::Borrowed(sql);
    }
    let mut text = sql.to_string();
    for (close, _) in sql.match_indices(')') {
        if let Some(end) = ordinality_after(sql, close + 1) {
            text.replace_range(close + 1..end, &" ".repeat(end - close - 1));
        }
    }
    Cow::Owned(text)
}

async fn routine_of(database: &Arc<Database>, call: &Call, tx: Option<TxId>) -> Result<Option<Routine>, Refusal> {
    let found = functions::load_to_call(database, &call.name, tx).await.map_err(|e| ("XX000", e))?;
    Ok(found.into_iter().find(|r| r.kind == RoutineKind::Function && r.arg_types.len() == call.args.len()))
}

async fn in_ordinality(database: &Arc<Database>, sql: &str, tx: Option<TxId>) -> Result<Option<String>, Refusal> {
    let plain = without_ordinality(sql);
    if matches!(plain, Cow::Borrowed(_)) {
        return Ok(None);
    }
    let items = super::lock_set::function_references(&plain);
    let mut edits: Vec<(std::ops::Range<usize>, String)> = Vec::new();
    for call in functions::outermost_or_nested_calls(sql, &|name| database.functions.may_hold(name)) {
        let Some(end) = ordinality_after(sql, call.span.end) else { continue };
        // One in another's arguments stays as it is written.
        if edits.last().is_some_and(|(span, _)| call.span.start < span.end) {
            continue;
        }
        let Some(item) = items.iter().find(|i| i.span.start == call.span.start) else { continue };
        let Some(routine) = routine_of(database, &call, tx).await? else { continue };
        let constant = call.args.iter().all(|a| functions::is_constant(a));
        if routine.language == "plpgsql" && !constant {
            continue;
        }
        let alias = if item.aliased { functions::alias_after(&plain, call.span.end) } else { call.name.clone() };
        let Some(rows) = functions::rows_of(database, &routine, Some(alias))? else { continue };
        let names: Vec<String> = rows.columns.iter().map(|(name, _)| quote_ident(name)).collect();
        let list: Vec<String> = names.iter().map(|n| format!("{NUMBERED}.{n} AS {n}")).collect();
        // (A single value's column goes by the relation's name.)
        let named = match rows.shape {
            RowsShape::Values | RowsShape::Value => format!("({})", names.join(", ")),
            _ => String::new(),
        };
        let lateral = if constant || functions::after_lateral(sql, call.span.start) { "" } else { "LATERAL " };
        let own = if item.aliased { String::new() } else { format!(" AS {}", quote_ident(&call.name)) };
        let relation = format!(
            "{lateral}(SELECT {}, row_number() OVER () AS ordinality FROM {} AS {NUMBERED}{named}){own}",
            list.join(", "),
            &sql[call.span.clone()],
        );
        edits.push((call.span.start..end, relation));
    }
    Ok((!edits.is_empty()).then(|| crate::core::sql_scan::put_in(sql, edits)))
}

/// Whether the name at `start` is one given to a relation or a column, or a
/// table's, and calls nothing.
pub(super) fn is_a_name(sql: &str, call: &Call) -> bool {
    let before = sql[..call.span.start].trim_end();
    let word = before.bytes().rposition(|b| !is_identifier_byte(b)).map_or(0, |p| p + 1);
    let word = &before[word..];
    let after = sql[call.span.end..].trim_start();
    // Past `word`, where it is what `text` starts with.
    let past = |text: &'_ str, word: &str| match starts_with_keyword(text, word) {
        true => text.len() - text[word.len()..].trim_start().len(),
        false => 0,
    };
    ["AS", "INTO", "TABLE", "UPDATE"].iter().any(|w| word.eq_ignore_ascii_case(w))
        // `WITH f(a) AS [[NOT] MATERIALIZED] (…)`, not `f(3) AS x … g(2)`.
        || starts_with_keyword(after, "AS") && {
            let mut rest = after;
            for word in ["AS", "NOT", "MATERIALIZED"] {
                rest = &rest[past(rest, word)..];
            }
            rest.starts_with('(')
        }
}

/// The parentheses around `span` and the field after them, `(f(1)).a`: where
/// the whole ends, and the field, `*` for every one.
fn field(sql: &str, span: &std::ops::Range<usize>) -> Option<(std::ops::Range<usize>, String)> {
    let (mut lo, mut hi) = (span.start, span.end);
    loop {
        let before = sql[..lo].trim_end();
        let after = &sql[hi..];
        let close = hi + (after.len() - after.trim_start().len());
        if !before.ends_with('(') || !sql[close..].starts_with(')') {
            return None;
        }
        lo = before.len() - 1;
        // The parenthesis of a call or a list, not of a value.
        if sql[..lo].bytes().next_back().is_some_and(|b| is_identifier_byte(b) || b == b'"') {
            return None;
        }
        hi = close + 1;
        let rest = sql[hi..].trim_start();
        let Some(name) = rest.strip_prefix('.') else { continue };
        let name = name.trim_start();
        let at = sql.len() - name.len();
        if name.starts_with('*') {
            return Some((lo..at + 1, "*".to_string()));
        }
        let length = match name.starts_with('"') {
            true => crate::core::sql_scan::quoted_end(name.as_bytes(), 0, b'"'),
            false => name.bytes().take_while(|b| is_identifier_byte(*b)).count(),
        };
        if length == 0 {
            return None;
        }
        let field = match name[..length].strip_prefix('"').and_then(|n| n.strip_suffix('"')) {
            Some(quoted) => quoted.replace("\"\"", "\""),
            None => name[..length].to_ascii_lowercase(),
        };
        return Some((lo..at + length, field));
    }
}

async fn in_expressions(database: &Arc<Database>, sql: &str, tx: Option<TxId>) -> Result<Option<String>, Refusal> {
    let known = |name: &str| functions::may_give_rows(database, name);
    let mut text: Option<String> = None;
    let mut seen = 0;
    for _ in 0..MOST {
        let current = text.as_deref().unwrap_or(sql);
        let items = super::lock_set::function_references(&without_ordinality(current)).into_iter().map(|i| i.span.start).collect::<Vec<_>>();
        let mut edit = None;
        for call in functions::outermost_or_nested_calls(current, &known) {
            if call.span.start < seen || items.contains(&call.span.start) || is_a_name(current, &call) {
                continue;
            }
            let Some(routine) = routine_of(database, &call, tx).await? else { continue };
            if routine.returns_set {
                continue;
            }
            let Some(rows) = functions::rows_of(database, &routine, None)?.filter(|r| r.shape == RowsShape::Row) else { continue };
            let written = &current[call.span.clone()];
            let one = |column: &str| format!("(SELECT {ROW}.{} FROM {written} AS {ROW})", quote_ident(column));
            let (span, value, name) = match field(current, &call.span) {
                None => {
                    let fields: Vec<String> =
                        rows.columns.iter().map(|(c, _)| format!("{}, {ROW}.{}", crate::auth::quote(c), quote_ident(c))).collect();
                    let record = format!("(SELECT __rdb_record({}) FROM {written} AS {ROW})", fields.join(", "));
                    (call.span.clone(), record, Some(call.name.clone()))
                }
                Some((span, field)) if field == "*" => {
                    if !functions::bare_select_item(current, &span) {
                        return Err(("0A000", "row expansion via \"*\" is not supported here".to_string()));
                    }
                    let all: Vec<String> = rows.columns.iter().map(|(c, _)| format!("{} AS {}", one(c), quote_ident(c))).collect();
                    (span, all.join(", "), None)
                }
                Some((span, field)) => {
                    if !rows.columns.iter().any(|(c, _)| *c == field) {
                        let message = match routine.returns() {
                            "record" => format!("could not identify column \"{field}\" in record data type"),
                            ty => format!("column \"{field}\" not found in data type {ty}"),
                        };
                        return Err(("42703", message));
                    }
                    (span, one(&field), Some(field))
                }
            };
            let bare = functions::bare_select_item(current, &span);
            let value = match name.filter(|_| bare) {
                Some(name) => format!("{value} AS {}", quote_ident(&name)),
                None => value,
            };
            edit = Some((span, value));
            break;
        }
        let Some((span, value)) = edit else { break };
        // (What is written there calls it in a FROM list, and its arguments
        // may call another.)
        seen = span.start;
        let next = crate::core::sql_scan::put_in(current, vec![(span, value)]);
        crate::core::stack_limit::fits_text(crate::core::stack_limit::most_text(sql.len()), next.len())?;
        text = Some(next);
    }
    Ok(text)
}

/// The one row a function that returns no set gives, `body` being its query:
/// its first, and where `padded` NULLs when it has none, as PostgreSQL reads
/// it in a `FROM` list. `columns` are what the query's are called; `value`
/// says that the function returns a plain value and no row. `None` where the
/// query gives one row whatever it reads.
pub(super) fn first_row(body: &str, columns: &[String], value: bool, padded: bool) -> Option<String> {
    use super::join::find_keyword;
    let has = |word: &str| find_keyword(body, word, 0).is_some();
    let sets = ["UNION", "INTERSECT", "EXCEPT"].iter().any(|w| has(w));
    let limits = ["LIMIT", "OFFSET", "FETCH"].iter().any(|w| has(w));
    let selects = starts_with_keyword(body, "SELECT");
    let from = find_keyword(body, "FROM", 0);
    let many = super::select_sets::gives_a_set(body);
    if selects && !many && !sets && !limits && !has("WHERE") && !has("HAVING") && from.is_none() {
        return None;
    }
    // (Its rows are locked where it stands.)
    if has("FOR") || columns.is_empty() {
        return None;
    }
    // An aggregate over all the rows there are, and not one in a subquery.
    if let Some(from) = from.filter(|_| selects && !many && !sets && !limits && !has("GROUP") && !has("HAVING")) {
        let list = &body["SELECT".len()..from];
        if crate::core::sql_scan::contains_aggregate_call(list)
            && !["over", "select"].iter().any(|word| contains_ignore_ascii_case(list, word.as_bytes()))
        {
            return None;
        }
    }
    let list: Vec<String> = columns.iter().map(|c| format!("__rows.{}", quote_ident(c))).collect();
    let list = list.join(", ");
    let one = match limits || sets || !selects {
        true => format!("SELECT {list} FROM ({body}) AS __rows LIMIT 1"),
        false => format!("{body} LIMIT 1"),
    };
    Some(match (padded, value) {
        (false, _) => one,
        (true, true) => format!("SELECT ({one}) AS {}", quote_ident(&columns[0])),
        (true, false) => format!("SELECT {list} FROM (SELECT 1 AS __rdb_none) AS __rdb_one LEFT JOIN ({one}) AS __rows ON true"),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_field_after_a_call_is_found() {
        let of = |sql: &str| {
            let at = sql.find("f(").unwrap();
            let end = crate::core::sql_scan::matching_close(sql, at + 1).unwrap() + 1;
            field(sql, &(at..end)).map(|(span, name)| (sql[span].to_string(), name))
        };
        assert_eq!(of("SELECT (f(1)).a FROM t"), Some(("(f(1)).a".to_string(), "a".to_string())));
        assert_eq!(of("SELECT ((f(1)) ).\"A b\""), Some(("((f(1)) ).\"A b\"".to_string(), "A b".to_string())));
        assert_eq!(of("SELECT (f(1)).*"), Some(("(f(1)).*".to_string(), "*".to_string())));
        assert_eq!(of("SELECT to_json(f(1)).a"), None);
        assert_eq!(of("SELECT (f(1), 2)"), None);
        assert_eq!(of("SELECT f(1)"), None);
    }

    #[test]
    fn a_function_of_one_row_reads_the_first() {
        let f = ["f".to_string()];
        assert_eq!(first_row("SELECT a + 1", &f, true, true), None);
        assert_eq!(first_row("SELECT count(*) FROM t", &f, true, true), None);
        for many in ["SELECT generate_series(1, 3)", "SELECT (SELECT max(a) FROM u WHERE u.b = t.b) FROM t", "SELECT unnest(array_agg(a)) FROM t"] {
            assert_eq!(first_row(many, &f, true, true).unwrap(), format!("SELECT ({many} LIMIT 1) AS \"f\""));
        }
        assert_eq!(first_row("SELECT a FROM t", &f, true, true).unwrap(), "SELECT (SELECT a FROM t LIMIT 1) AS \"f\"");
        assert_eq!(first_row("SELECT * FROM t", &f, false, false).unwrap(), "SELECT * FROM t LIMIT 1");
        assert_eq!(
            first_row("SELECT a AS f FROM t LIMIT 3", &f, true, true).unwrap(),
            "SELECT (SELECT __rows.\"f\" FROM (SELECT a AS f FROM t LIMIT 3) AS __rows LIMIT 1) AS \"f\""
        );
        assert_eq!(
            first_row("SELECT * FROM t", &f, false, true).unwrap(),
            "SELECT __rows.\"f\" FROM (SELECT 1 AS __rdb_none) AS __rdb_one LEFT JOIN (SELECT * FROM t LIMIT 1) AS __rows ON true"
        );
    }

    #[test]
    fn a_with_ordinality_is_blanked_where_it_stands() {
        let sql = "SELECT * FROM f(1) WITH  ORDINALITY AS a(b, c)";
        let plain = without_ordinality(sql);
        assert_eq!(plain.len(), sql.len());
        assert!(!plain.contains("ORDINALITY") && plain.ends_with(" AS a(b, c)"));
        assert_eq!(ordinality_after(sql, sql.find(')').unwrap() + 1), Some(sql.find(" AS a").unwrap()));
    }
}
