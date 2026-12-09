//! The functions a rewritten statement calls (`search::sql`), over a row's
//! values, and the companions' own values.
//!
//! - `__rdb_search_terms(text)` / `__rdb_search_terms_simple(text)`: the
//!   lexemes companion ([`super::doc`]), a `bytea`;
//! - `__rdb_search_vector(text)`: the text's vector, made now;
//!   `__rdb_search_vector_later(text)`: NULL, the embedding task's to fill
//!   (`semantic::pending`); `__rdb_search_store('[…]')`: what it fills with;
//! - `__rdb_search_match(options, query, column, terms[, vector], …)`,
//!   `__rdb_search_score(…)` with the same arguments,
//!   `__rdb_search_highlight(options, query, place, text, start, stop)` and
//!   `__rdb_search_snippet(options, query, place, text, words, start, stop)`.
//!
//! The options and the query's text are the same for every row of a
//! statement, and compiled once (`query::compiled`).

use std::sync::Arc;

use super::doc::{self, Doc};
use super::query::{self, Compiled, Mode, Options, RowColumn};
use super::{Embed, Kind};
use crate::core::db_type::DbType;
use crate::core::rql::expr::Value;

fn text_of(value: &Value) -> Option<std::borrow::Cow<'_, str>> {
    match value {
        Value::Null => None,
        // Nearly always text as it is: checked without the walk that
        // repairs what is not.
        Value::Data { bytes, .. } => Some(match std::str::from_utf8(bytes) {
            Ok(text) => std::borrow::Cow::Borrowed(text),
            Err(_) => String::from_utf8_lossy(bytes),
        }),
    }
}

fn bytea(bytes: Vec<u8>) -> Value {
    Value::Data { bytes, db_type: DbType::BYTEA }
}

fn embed(text: &str) -> Result<Vec<f32>, String> {
    crate::core::semantic::embed_query(text)
}

/// The lexemes companion's value.
pub fn terms(simple: bool, args: &[Value]) -> Result<Value, String> {
    Ok(match text_of(&args[0]) {
        None => Value::Null,
        Some(text) => bytea(doc::encode(simple, &text)),
    })
}

fn vector_value(vector: &[f32]) -> Result<Value, String> {
    let bytes = crate::core::vector::encode(vector).ok_or("search: a vector could not be stored")?;
    Ok(Value::Data { bytes, db_type: DbType::VECTOR })
}

/// The vector companion's value, made by the statement. A server that
/// cannot embed now leaves it NULL, for the embedding task to fill once it
/// can: a missing model file does not refuse a write.
pub fn vector_now(args: &[Value]) -> Result<Value, String> {
    let Some(text) = text_of(&args[0]) else { return Ok(Value::Null) };
    if !crate::core::semantic::available() {
        return Ok(Value::Null);
    }
    match crate::core::semantic::embed_document(&text)? {
        Some(vector) => vector_value(&vector),
        None => Ok(Value::Null),
    }
}

/// What the embedding task assigns: a vector of the model's width.
pub fn store(args: &[Value]) -> Result<Value, String> {
    let Some(text) = text_of(&args[0]) else { return Ok(Value::Null) };
    let vector = crate::core::vector::parse_text(&text)?;
    if vector.len() != crate::core::semantic::DIMS {
        return Err(format!("search: a stored vector has {} numbers, not {}", vector.len(), crate::core::semantic::DIMS));
    }
    vector_value(&vector)
}

/// The literal of the companion `column` (generated as `expression`) for a
/// row whose values are `values`, made directly as a collation's key is
/// (`executor::companion_key_literal`): `None` when the column is not a
/// companion of this module, or its text is not one plain quoted literal
/// (then the expression is evaluated the general way).
pub fn companion_literal(column: &str, expression: &str, values: &[(String, String)]) -> Option<Result<String, String>> {
    let (base, kind) = super::companion_of(column)?;
    if !super::is_own_companion(column, expression) {
        return None;
    }
    let (_, literal) = values.iter().find(|(name, _)| name.eq_ignore_ascii_case(base))?;
    let literal = literal.trim();
    if literal.eq_ignore_ascii_case("NULL") {
        return Some(Ok("NULL".to_string()));
    }
    if literal.len() < 2 || !literal.starts_with('\'') || crate::core::sql_scan::quoted_end(literal.as_bytes(), 0, b'\'') != literal.len() {
        return None;
    }
    let text = crate::core::value_codec::unquote_sql(literal);
    if crate::core::value_codec::quote_sql(&text) != literal {
        return None;
    }
    Some(match kind {
        Kind::Terms { simple } => Ok(format!("'{}'", crate::core::value_codec::format_bytea(&doc::encode(simple, &text)))),
        Kind::Vector(Embed::Later) => Ok("NULL".to_string()),
        Kind::Vector(Embed::Now) => {
            if !crate::core::semantic::available() {
                return Some(Ok("NULL".to_string()));
            }
            match crate::core::semantic::embed_document(&text) {
                Ok(Some(vector)) => Ok(format!("'{}'", crate::core::semantic::vector_text(&vector))),
                Ok(None) => Ok("NULL".to_string()),
                Err(reason) => Err(reason),
            }
        }
    })
}

/// Whether a row of a table with these generated columns may be left with a
/// text and no vector by a write: it has a vector companion.
pub fn has_vectors(generated: &[crate::core::rql::generated::GeneratedColumn]) -> bool {
    generated.iter().any(|g| !g.is_deleted && matches!(super::companion_of(&g.column), Some((_, Kind::Vector(_)))))
}

/// Whether the `UPDATE` `sql` assigns the text of a vector companion that
/// the statement itself does not fill: one embedded later, or one embedded
/// by the statement on a server that cannot embed now.
pub fn update_leaves_text_unembedded(sql: &str, generated: &[crate::core::rql::generated::GeneratedColumn]) -> bool {
    if !has_vectors(generated) {
        return false;
    }
    let Some(assignments) = crate::core::rql::lexer_ur::assignments_of_update(sql) else { return false };
    generated.iter().filter(|g| !g.is_deleted).any(|g| match super::companion_of(&g.column) {
        Some((base, Kind::Vector(embed))) => {
            assignments.iter().any(|(name, _)| name.eq_ignore_ascii_case(base))
                && (embed == Embed::Later || !crate::core::semantic::available())
        }
        _ => false,
    })
}

/// Whether `value`, assigned to a generated column, is the embedding task's
/// store: the one value such a column takes that its expression did not
/// make.
pub fn is_store_assignment(column: &str, value: &str) -> bool {
    let value = value.trim_start();
    matches!(super::companion_of(column), Some((_, Kind::Vector(_))))
        && value.len() > super::STORE_FUNCTION.len()
        && value.as_bytes()[..super::STORE_FUNCTION.len()].eq_ignore_ascii_case(super::STORE_FUNCTION.as_bytes())
        && value[super::STORE_FUNCTION.len()..].trim_start().starts_with('(')
}

/// The vector literal a store assignment ([`is_store_assignment`]) stores:
/// what the statement is rewritten to assign, since an `UPDATE` assigns a
/// vector column a literal and not a call. An error for anything but one
/// quoted vector of the model's width.
pub fn store_literal(value: &str) -> Result<String, String> {
    let malformed = || "search: a stored vector is one quoted vector".to_string();
    let inner = value.trim()[super::STORE_FUNCTION.len()..].trim();
    let inner = inner.strip_prefix('(').and_then(|rest| rest.strip_suffix(')')).ok_or_else(malformed)?.trim();
    if inner.len() < 2 || !inner.starts_with('\'') || !inner.ends_with('\'') || inner[1..inner.len() - 1].contains('\'') {
        return Err(malformed());
    }
    let vector = crate::core::vector::parse_text(&inner[1..inner.len() - 1])?;
    if vector.len() != crate::core::semantic::DIMS {
        return Err(format!("search: a stored vector has {} numbers, not {}", vector.len(), crate::core::semantic::DIMS));
    }
    Ok(inner.to_string())
}

/// Whether `value`, assigned to the vector companion `column` in an
/// `UPDATE` already rewritten ([`store_literal`]), is a stored vector and
/// not the placeholder of a recomputation.
pub fn is_stored_literal(column: &str, value: &str) -> bool {
    matches!(super::companion_of(column), Some((_, Kind::Vector(_)))) && value.trim_start().starts_with('\'')
}

/// The call's compiled query and its options: `args[0]` and `args[1]`.
fn compiled_of(args: &[Value]) -> Result<Option<(Arc<Compiled>, std::borrow::Cow<'_, str>)>, String> {
    let options = text_of(&args[0]).ok_or("search: malformed call")?;
    // A message the rewrite could not raise itself.
    if let Some(message) = options.strip_prefix('!') {
        return Err(message.to_string());
    }
    let Some(text) = text_of(&args[1]) else { return Ok(None) };
    Ok(Some((compiled_for(&options, &text)?, options)))
}

pub(crate) fn compiled_for(options: &str, text: &str) -> Result<Arc<Compiled>, String> {
    query::compiled(options, text, &embed).or_else(|reason| {
        // No model to read the query with: the words still answer.
        let Some(mut decoded) = Options::decode(options) else { return Err(reason) };
        if decoded.mode != Mode::Hybrid || crate::core::semantic::available() {
            return Err(reason);
        }
        decoded.mode = Mode::Keyword;
        query::compiled(&decoded.encode(), text, &embed)
    })
}

/// `__rdb_search_match(…)` (`score` false) or `__rdb_search_score(…)` over a
/// row's cells where they are: `cell(i)` is the bytes of the call's column
/// argument `i` (after the options and the query), `None` for NULL. `None`
/// when the call is not one this answers, which is then evaluated as every
/// call is ([`matches`], [`score`]): a search that compares meanings, a
/// call that raises.
///
/// Evaluated as a call, each row's texts and lexemes were copied into values
/// first; a search by words reads the lexemes alone, and a text only for a
/// phrase or a row that has no lexemes yet.
pub fn over_cells<'a>(score: bool, options: &[u8], text: &[u8], cells: usize, cell: &dyn Fn(usize) -> Option<&'a [u8]>) -> Option<Result<Value, String>> {
    let options = std::str::from_utf8(options).ok()?;
    if options.starts_with('!') {
        return None;
    }
    let compiled = compiled_for(options, std::str::from_utf8(text).ok()?).ok()?;
    if compiled.mode != Mode::Keyword {
        return None;
    }
    let width = |plan: &query::ColumnPlan| if plan.semantic { 3 } else { 2 };
    if compiled.columns.iter().map(width).sum::<usize>() != cells {
        return None;
    }
    type Few<T> = smallvec::SmallVec<[T; 4]>;
    let phrases = !compiled.parsed.phrases.is_empty();
    let mut made: Few<Option<Vec<u8>>> = Few::with_capacity(compiled.columns.len());
    let mut row: Few<RowColumn<'_>> = Few::with_capacity(compiled.columns.len());
    let mut at = 0;
    for plan in &compiled.columns {
        let terms = cell(at + 1).and_then(Doc::read);
        let text = if phrases || terms.is_none() {
            match cell(at) {
                Some(bytes) => Some(std::str::from_utf8(bytes).ok()?),
                None => None,
            }
        } else {
            None
        };
        made.push(match (text, &terms) {
            (Some(text), None) => Some(doc::encode(plan.simple, text)),
            _ => None,
        });
        row.push(RowColumn { text, terms, vector: None });
        at += width(plan);
    }
    for (column, made) in row.iter_mut().zip(&made) {
        if let Some(made) = made {
            column.terms = Doc::read(made);
        }
    }
    Some(Ok(if score {
        Value::Data { bytes: f64::from(query::score(&compiled, &row)).to_le_bytes().to_vec(), db_type: DbType::F64 }
    } else {
        boolean(query::matches(&compiled, &row))
    }))
}

/// Runs `with` over the row's columns: `args[2..]`, laid out as the
/// compiled call's columns are (text, lexemes, and a vector where the column
/// has one).
fn with_row<T>(args: &[Value], compiled: &Compiled, with: impl FnOnce(&[RowColumn<'_>]) -> T) -> Result<T, String> {
    type Few<T> = smallvec::SmallVec<[T; 4]>;
    let columns = compiled.columns.len();
    let mut texts: Few<Option<std::borrow::Cow<'_, str>>> = Few::with_capacity(columns);
    let mut made: Few<Option<Vec<u8>>> = Few::with_capacity(columns);
    let mut vectors: Few<Option<Vec<f32>>> = Few::with_capacity(columns);
    let mut stored: Few<Option<&[u8]>> = Few::with_capacity(columns);
    let mut at = 2;
    for plan in &compiled.columns {
        let needed = if plan.semantic { 3 } else { 2 };
        if args.len() < at + needed {
            return Err("search: malformed call".to_string());
        }
        let text = text_of(&args[at]);
        let terms = match &args[at + 1] {
            Value::Data { bytes, .. } if Doc::read(bytes).is_some() => Some(bytes.as_slice()),
            _ => None,
        };
        // A row written before the column was made searchable has no
        // lexemes yet: they are read from its text.
        made.push(match (&text, terms) {
            (Some(text), None) => Some(doc::encode(plan.simple, text)),
            _ => None,
        });
        stored.push(terms);
        // The vector is read only by a mode that compares meanings.
        vectors.push(if plan.semantic && compiled.mode != Mode::Keyword {
            match &args[at + 2] {
                Value::Null => None,
                value => Some(crate::core::rql::pg_functions::vector_of(value)?),
            }
        } else {
            None
        });
        texts.push(text);
        at += needed;
    }
    let row: Few<RowColumn<'_>> = (0..columns)
        .map(|i| RowColumn {
            text: texts[i].as_deref(),
            terms: stored[i].or(made[i].as_deref()).and_then(Doc::read),
            vector: vectors[i].as_deref(),
        })
        .collect();
    Ok(with(&row))
}

fn boolean(v: bool) -> Value {
    Value::Data { bytes: vec![u8::from(v)], db_type: DbType::BOOL }
}

/// `__rdb_search_match(…)`.
pub fn matches(args: &[Value]) -> Result<Value, String> {
    if args.len() < 4 {
        return Err("search: malformed call".to_string());
    }
    let Some((compiled, _)) = compiled_of(args)? else { return Ok(Value::Null) };
    with_row(args, &compiled, |row| boolean(query::matches(&compiled, row)))
}

/// `__rdb_search_score(…)`.
pub fn score(args: &[Value]) -> Result<Value, String> {
    if args.len() < 4 {
        return Err("search: malformed call".to_string());
    }
    let Some((compiled, _)) = compiled_of(args)? else { return Ok(Value::Null) };
    with_row(args, &compiled, |row| Value::Data {
        bytes: f64::from(query::score(&compiled, row)).to_le_bytes().to_vec(),
        db_type: DbType::F64,
    })
}

fn place_of(value: &Value) -> Result<usize, String> {
    text_of(value).and_then(|t| t.trim().parse().ok()).ok_or_else(|| "search: malformed call".to_string())
}

fn string(text: String) -> Value {
    Value::Data { bytes: text.into_bytes(), db_type: DbType::STRING }
}

/// `__rdb_search_highlight(options, query, place, text, start, stop)`.
pub fn highlight(args: &[Value]) -> Result<Value, String> {
    if args.len() != 6 {
        return Err("search: malformed call".to_string());
    }
    let Some(text) = text_of(&args[3]) else {
        compiled_of(args)?;
        return Ok(Value::Null);
    };
    let Some((compiled, _)) = compiled_of(args)? else { return Ok(Value::Null) };
    let (start, stop) = (text_of(&args[4]).unwrap_or_default(), text_of(&args[5]).unwrap_or_default());
    Ok(string(query::highlight(&compiled, place_of(&args[2])?, &text, &start, &stop)))
}

/// `__rdb_search_snippet(options, query, place, text, words, start, stop)`.
pub fn snippet(args: &[Value]) -> Result<Value, String> {
    if args.len() != 7 {
        return Err("search: malformed call".to_string());
    }
    let Some(text) = text_of(&args[3]) else {
        compiled_of(args)?;
        return Ok(Value::Null);
    };
    let words: usize = match &args[4] {
        Value::Null => 30,
        Value::Data { bytes, db_type } => match db_type {
            DbType::I16 if bytes.len() == 2 => i16::from_le_bytes([bytes[0], bytes[1]]).max(1) as usize,
            DbType::I32 if bytes.len() == 4 => i32::from_le_bytes(bytes[..4].try_into().expect("four")).max(1) as usize,
            DbType::I64 if bytes.len() == 8 => i64::from_le_bytes(bytes[..8].try_into().expect("eight")).max(1) as usize,
            _ => String::from_utf8_lossy(bytes).trim().parse::<usize>().map_err(|_| "search_snippet: the word count is a whole number".to_string())?.max(1),
        },
    };
    let (start, stop) = (text_of(&args[5]).unwrap_or_default(), text_of(&args[6]).unwrap_or_default());
    let compiled = match compiled_of(args)? {
        Some((compiled, _)) => compiled,
        None => return Ok(Value::Null),
    };
    Ok(string(query::snippet(&compiled, place_of(&args[2])?, &text, words.min(1000), &start, &stop)))
}
