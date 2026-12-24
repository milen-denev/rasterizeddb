//! What a PL/pgSQL body leaves beside its variables: the rows a function that
//! returns a set makes one by one (`RETURN NEXT`, `RETURN QUERY`), and what
//! the last statement did (`FOUND`, `ROW_COUNT`).

use super::*;
use crate::core::rql::functions::{RowsOf, RowsShape};
use crate::core::sql_scan::is_identifier_byte;

type Vars = Vec<(String, String, Option<String>)>;

pub(super) const FOUND: &str = "found";

/// The variables every body starts with: [`FOUND`] and `ROW_COUNT`, in the
/// first two places, where one the body declares hides them.
pub(super) fn counters() -> Vars {
    vec![
        (FOUND.to_string(), "boolean".to_string(), Some("f".to_string())),
        (triggers::ROW_COUNT.to_string(), "bigint".to_string(), Some("0".to_string())),
    ]
}

const COUNTERS: usize = 2;

/// Keeps what a statement did: how many rows, and whether there were any.
/// `None` leaves what the one before it did.
pub(super) fn note(vars: &mut Vars, rows: Option<u64>, found: Option<bool>) {
    let [found_var, count_var, ..] = vars.as_mut_slice() else { return };
    if count_var.0 != triggers::ROW_COUNT {
        return;
    }
    if let Some(rows) = rows {
        count_var.2 = Some(rows.to_string());
    }
    if let Some(found) = found {
        found_var.2 = Some(if found { "t" } else { "f" }.to_string());
    }
}

/// [`note`] of the statement `text`, answered with `tag` (`UPDATE 3`). A
/// dynamic one leaves `FOUND` as it was, and so does one that is no query and
/// no write.
pub(super) fn note_tag(vars: &mut Vars, text: &str, tag: &str, dynamic: bool) {
    let rows = tag.split_whitespace().next_back().and_then(|n| n.parse::<u64>().ok()).unwrap_or(0);
    let sets = ["SELECT", "WITH", "INSERT", "UPDATE", "DELETE", "MERGE", "VALUES"];
    let sets = !dynamic && sets.iter().any(|w| first_word(text).eq_ignore_ascii_case(w));
    note(vars, Some(rows), sets.then_some(rows > 0));
}

/// What an item of `GET DIAGNOSTICS` that no variable of the body holds is
/// read as: `expr` itself where it is no such item. A `STACKED` one is told by
/// the error a handler was entered with, and there is none outside of one.
pub(super) async fn diagnosed<'e>(
    database: &Arc<Database>,
    ctx: &Context<'_>,
    expr: &'e str,
    vars: &Vars,
) -> Result<std::borrow::Cow<'e, str>, Failure> {
    use std::borrow::Cow;
    if !expr.starts_with("__rdb_") {
        return Ok(Cow::Borrowed(expr));
    }
    let held = |wanted: &str| vars.iter().rev().find(|(name, _, _)| name == wanted).and_then(|(_, _, value)| value.as_deref());
    if expr == triggers::ROUTINE_OID {
        return Ok(match held(expr) {
            Some(oid) => Cow::Owned(oid.to_string()),
            None if ctx.trigger.function == "inline_code_block" => Cow::Borrowed("0"),
            None => Cow::Owned(crate::core::rql::catalog_model::routine_oid(&ctx.trigger.function, &[]).to_string()),
        });
    }
    let Some(place) = triggers::STACKED.iter().position(|(_, name)| *name == expr) else { return Ok(Cow::Borrowed(expr)) };
    let (Some(code), Some(message)) = (held(triggers::STACKED[0].1), held(triggers::STACKED[1].1)) else {
        return Err(("0Z002".into(), "GET STACKED DIAGNOSTICS cannot be used outside an exception handler".into()));
    };
    let value = match triggers::STACKED[place].0 {
        "RETURNED_SQLSTATE" => code.to_string(),
        item => error_item(database, code, message, item).await,
    };
    Ok(Cow::Owned(literal(&Some(value), Some("text"))))
}

/// What a client would read in the field `item` of an error, empty where the
/// error does not say it.
pub(super) async fn error_item(database: &Arc<Database>, code: &str, message: &str, item: &str) -> String {
    let message = without_code(message, code);
    let key = matches!(code, "23503" | "23001").then(|| foreign_key_fields(message)).flatten();
    let told = error_position::told(code, message, true);
    let message = told.message;
    let duplicate = (code == "23505").then(|| duplicate_key_fields(message)).flatten();
    let message = duplicate.as_ref().map_or(message, |(head, _)| *head);
    let overflow = (code == "22003").then(|| message.strip_prefix("numeric field overflow: a field with ")).flatten();
    let of_violated = |field: u8| {
        let named = if matches!(code, "23502" | "23514") { violated(message) } else { Vec::new() };
        named.into_iter().find(|(of, _)| *of == field).map(|(_, name)| name)
    };
    let of_index = || (code == "23505").then(|| quoted_constraint(message)).flatten().map(str::to_string);
    let found = match item {
        "MESSAGE_TEXT" => match (&key, overflow) {
            (Some(key), _) => Some(key.message.to_string()),
            (None, Some(_)) => Some("numeric field overflow".to_string()),
            (None, None) => Some(message.to_string()),
        },
        "PG_EXCEPTION_DETAIL" => key
            .and_then(|k| k.detail)
            .or(duplicate.as_ref().map(|(_, detail)| detail.clone()))
            .or_else(|| overflow.map(|rest| format!("A field with {}.", rest.trim_end_matches('.'))))
            .or(told.detail),
        "PG_EXCEPTION_HINT" => told.hint,
        "CONSTRAINT_NAME" => code.starts_with("23").then(|| quoted_constraint(message)).flatten().map(str::to_string),
        "COLUMN_NAME" => of_violated(b'c'),
        "PG_DATATYPE_NAME" => of_violated(b'd'),
        "TABLE_NAME" | "SCHEMA_NAME" => {
            let field = if item == "TABLE_NAME" { b't' } else { b's' };
            let table = match key {
                Some(key) => Some(key.table),
                // The error names the index alone.
                None => match of_index() {
                    Some(index) => crate::core::rql::catalog_model::table_index_names(database, None)
                        .await
                        .into_iter()
                        .find(|(_, name)| *name == index)
                        .map(|(table, _)| table),
                    None => None,
                },
            };
            match (table, field) {
                (Some(_), b's') => Some("public".to_string()),
                (Some(table), _) => Some(table),
                (None, _) => of_violated(field),
            }
        }
        _ => None,
    };
    found.unwrap_or_default()
}

/// The rows a body has made so far, as the text of a JSON array: one literal,
/// whatever their number, that the statement around the call reads.
pub(super) struct ReturnedRows<'a> {
    database: &'a Arc<Database>,
    rows: &'a RowsOf,
    json: std::sync::Mutex<String>,
}

impl<'a> ReturnedRows<'a> {
    pub(super) fn new(database: &'a Arc<Database>, rows: &'a RowsOf) -> Self {
        ReturnedRows { database, rows, json: std::sync::Mutex::new(String::from("[")) }
    }

    /// The variables that are the columns of `RETURNS TABLE`.
    pub(super) fn variables(&self) -> Vars {
        match self.rows.shape {
            RowsShape::Table => {
                let kept = |ty: &str| crate::core::rql::type_modifier::without_bit_length(ty).to_string();
                self.rows.columns.iter().map(|(name, ty)| (name.clone(), kept(ty), None)).collect()
            }
            _ => Vec::new(),
        }
    }

    fn is_set(&self) -> bool {
        matches!(self.rows.shape, RowsShape::Table | RowsShape::Rows | RowsShape::Values)
    }

    /// The array, or `None` where a function that returns one row gave none.
    pub(super) fn finish(self) -> Option<String> {
        let mut json = self.json.into_inner().unwrap_or_else(|e| e.into_inner());
        if json.len() == 1 && self.rows.shape == RowsShape::Row {
            return None;
        }
        json.push(']');
        Some(json)
    }

    fn push(&self, values: impl Iterator<Item = Option<String>>) -> Result<(), Failure> {
        let mut json = self.json.lock().unwrap_or_else(|e| e.into_inner());
        if json.len() > 1 {
            json.push(',');
        }
        json.push('{');
        for (n, value) in values.enumerate() {
            if n > 0 {
                json.push(',');
            }
            json.push_str(&format!("\"c{n}\":"));
            match value {
                Some(value) => json.push_str(&serde_json::Value::String(value).to_string()),
                None => json.push_str("null"),
            }
        }
        json.push('}');
        // They are held in memory, and written into the statement.
        if json.len() > crate::core::stack_limit::most_text(0) {
            return Err(("54000".into(), "the rows a PL/pgSQL function returns take too much memory".into()));
        }
        Ok(())
    }

    /// `text` where a statement in it names a column of `RETURNS TABLE`: that
    /// is a variable of the body, and may be a column too. A name that can
    /// only be a column (an alias, an `INSERT`'s target, an `ORDER BY`) is
    /// quoted, which keeps the variable out of it; one that may be both is
    /// refused, as PostgreSQL refuses it.
    pub(super) fn told_apart<'t>(&self, text: &'t str) -> Result<std::borrow::Cow<'t, str>, Failure> {
        use std::borrow::Cow;
        let has = |word: &str| crate::core::sql_scan::contains_ignore_ascii_case(text, word.as_bytes());
        if self.rows.shape != RowsShape::Table
            || !["SELECT", "INSERT", "UPDATE", "DELETE", "MERGE"].iter().any(|w| has(w))
            || !self.rows.columns.iter().any(|(name, _)| has(name))
        {
            return Ok(Cow::Borrowed(text));
        }
        let output = |word: &str| self.rows.columns.iter().map(|(name, _)| name).find(|name| name.eq_ignore_ascii_case(word));
        let bytes = text.as_bytes();
        let mut quoted: Vec<(std::ops::Range<usize>, String)> = Vec::new();
        let mut read: Vec<&String> = Vec::new();
        let mut labels: Vec<&String> = Vec::new();
        // Whether an `ORDER BY` list of a query is being read, at each level
        // of parentheses, and whether the level holds a query.
        let mut levels: Vec<(bool, bool)> = vec![(false, true)];
        let (mut before, mut last) = ("", 0u8);
        let mut i = 0;
        while i < bytes.len() {
            if let Some(end) = crate::core::sql_scan::skip_quoted(bytes, i) {
                i = end.max(i + 1);
                last = b'\'';
                continue;
            }
            if let Some(end) = crate::core::sql_scan::skip_comment(bytes, i) {
                i = end.max(i + 1);
                continue;
            }
            let b = bytes[i];
            if !is_identifier_byte(b) {
                match b {
                    b'(' => levels.push((false, false)),
                    b')' if levels.len() > 1 => {
                        levels.pop();
                    }
                    _ => {}
                }
                if !b.is_ascii_whitespace() {
                    last = b;
                }
                i += 1;
                continue;
            }
            let start = i;
            while i < bytes.len() && is_identifier_byte(bytes[i]) {
                i += 1;
            }
            let word = &text[start..i];
            let is = |w: &str| word.eq_ignore_ascii_case(w);
            if let Some(level) = levels.last_mut() {
                if is("SELECT") {
                    *level = (false, true);
                } else if is("BY") && before.eq_ignore_ascii_case("ORDER") {
                    level.0 = level.1;
                } else if ["LIMIT", "OFFSET", "FETCH", "FOR", "UNION", "INTERSECT", "EXCEPT"].iter().any(|w| is(w)) {
                    level.0 = false;
                }
            }
            let ordered = levels.last().is_some_and(|level| level.0);
            let (previous, after) = (std::mem::replace(&mut before, word), std::mem::replace(&mut last, b'a'));
            // `a.b`, `$a` and `a(…)` name no variable.
            if matches!(after, b'.' | b'$') || matches!(bytes.get(i), Some(b'.' | b'(')) {
                continue;
            }
            let Some(name) = output(word) else { continue };
            let follows = |words: &[&str]| after == b'a' && words.iter().any(|w| previous.eq_ignore_ascii_case(w));
            let value = !follows(&["AS"])
                && !ordered
                && (trigger_records::is_value(text, start, i) || follows(&["BETWEEN", "LIMIT", "OFFSET", "ON", "RETURNING"]));
            if value {
                read.push(name);
                continue;
            }
            if matches!(after, b'a' | b')' | b'\'') && !ordered {
                labels.push(name);
            }
            quoted.push((start..i, quote_ident(name)));
        }
        if let Some(name) = read.iter().find(|name| labels.contains(name) || self.is_a_column(text, name)) {
            return Err(("42702".into(), format!("column reference \"{name}\" is ambiguous")));
        }
        Ok(match quoted.is_empty() {
            true => Cow::Borrowed(text),
            false => Cow::Owned(crate::core::sql_scan::put_in(text, quoted)),
        })
    }

    /// Whether `name` is a column of a relation `text` reads, or may be one:
    /// a function's rows and a view's are not asked for their columns.
    fn is_a_column(&self, text: &str, name: &str) -> bool {
        // The values of an `INSERT … VALUES` see no column of its table.
        let holds = |word: &str| crate::core::sql_scan::contains_ignore_ascii_case(text, word.as_bytes());
        if first_word(text).eq_ignore_ascii_case("INSERT") && !holds("SELECT") && !holds("RETURNING") {
            return false;
        }
        let has = |relation: &String| match self.database.schema_view(relation) {
            Some(view) => view.schema().fields.iter().any(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(name)),
            None => true,
        };
        crate::core::rql::call_scope::Text::new(text).relations().iter().any(has)
            || crate::core::rql::lock_set::function_references(text)
                .iter()
                .any(|f| !["generate_series", "unnest"].iter().any(|one| f.name.eq_ignore_ascii_case(one)))
    }
}

/// `RETURN` in a function whose rows are asked for: the end of a set, or the
/// one row of a function that returns one.
pub(super) async fn end_of_rows(
    database: &Arc<Database>,
    state: &mut SessionState,
    ctx: &Context<'_>,
    expr: Option<&str>,
    vars: &Vars,
) -> io::Result<Result<(), Failure>> {
    let Some(returned) = ctx.returned else { return Ok(Ok(())) };
    if returned.is_set() {
        return Ok(match expr {
            Some(_) => Err(("42804".into(), "RETURN cannot have a parameter in function returning set".into())),
            None => Ok(()),
        });
    }
    let Some(expr) = expr else {
        return Ok(Err(("42601".into(), "RETURN needs a value in a function that returns a row".into())));
    };
    add_row(database, state, ctx, returned, expr, vars).await
}

/// Adds the row `expr` is to those of `returned`.
async fn add_row(
    database: &Arc<Database>,
    state: &mut SessionState,
    ctx: &Context<'_>,
    returned: &ReturnedRows<'_>,
    expr: &str,
    vars: &Vars,
) -> io::Result<Result<(), Failure>> {
    let columns = &returned.rows.columns;
    let row = match trigger_records::row_value(database, state, ctx, expr, None, None, vars).await? {
        // A row of NULLs, as PostgreSQL gives.
        Ok(None) => return Ok(returned.push(columns.iter().map(|_| None))),
        Ok(Some(row)) => row,
        Err(e) => return Ok(Err(e)),
    };
    if row.len() != columns.len() {
        let why = counted(row.len(), columns.len());
        return Ok(Err(("42804".into(), format!("returned record type does not match expected record type: {why}"))));
    }
    let mut values = Vec::with_capacity(row.len());
    for ((_, from, value), (_, ty)) in row.into_iter().zip(columns) {
        match trigger_records::fit(database, state, ty, &from, value).await? {
            Ok(value) => values.push(value),
            Err(e) => return Ok(Err(e)),
        }
    }
    Ok(returned.push(values.into_iter()))
}

/// `RETURN NEXT [expr]`.
pub(super) async fn next(
    database: &Arc<Database>,
    state: &mut SessionState,
    ctx: &Context<'_>,
    expr: Option<&str>,
    vars: &Vars,
) -> io::Result<Result<(), Failure>> {
    let Some(returned) = ctx.returned.filter(|r| r.is_set()) else {
        return Ok(Err(("42804".into(), "cannot use RETURN NEXT in a non-SETOF function".into())));
    };
    match (returned.rows.shape, expr) {
        (RowsShape::Table, None) => {
            let value = |name: &String| vars.iter().skip(COUNTERS).find(|(n, _, _)| n == name).and_then(|v| v.2.clone());
            Ok(returned.push(returned.rows.columns.iter().map(|(name, _)| value(name))))
        }
        (RowsShape::Table, Some(_)) => {
            Ok(Err(("42804".into(), "RETURN NEXT cannot have a parameter in function with OUT parameters".into())))
        }
        (_, None) => Ok(Err(("42601".into(), "RETURN NEXT needs a value in this function".into()))),
        (RowsShape::Values, Some(expr)) => {
            let ty = returned.rows.columns.first().map_or("text", |(_, ty)| ty.as_str());
            match trigger_records::value_as(database, state, ctx, expr, ty, None, None, vars).await? {
                Ok(value) => Ok(returned.push(std::iter::once(value))),
                Err(e) => Ok(Err(e)),
            }
        }
        (_, Some(expr)) => add_row(database, state, ctx, returned, expr, vars).await,
    }
}

/// `RETURN QUERY query`, whose variables are written in by the caller: every
/// row of it. How many there were.
pub(super) async fn query_rows(
    database: &Arc<Database>,
    state: &mut SessionState,
    ctx: &Context<'_>,
    sql: &str,
) -> io::Result<Result<usize, Failure>> {
    let Some(returned) = ctx.returned.filter(|r| r.is_set()) else {
        return Ok(Err(("42804".into(), "cannot use RETURN QUERY in a non-SETOF function".into())));
    };
    let found = match Box::pin(query_as_caller(database, state, sql, &[])).await? {
        Ok(found) => found,
        Err(e) => return Ok(Err(failure(e))),
    };
    let columns = &returned.rows.columns;
    let mismatch = |why: String| Ok(Err(("42804".to_string(), format!("structure of query does not match function result type: {why}"))));
    if found.names.len() != columns.len() {
        return mismatch(counted(found.names.len(), columns.len()));
    }
    // (The rows of a function that returns single values have no names.)
    let other = |k: usize, from: &str| {
        let (name, ty) = &columns[k];
        let name = if returned.rows.shape == RowsShape::Values { "" } else { name.as_str() };
        let known = crate::core::rql::catalog_model::type_oid_by_name(ty.split('(').next().unwrap_or(ty));
        let ty = crate::core::rql::catalog_model::format_type(known, None).filter(|_| known != 0).unwrap_or_else(|| ty.to_string());
        format!("Returned type {from} does not match expected type {ty} in column \"{name}\" (position {})", k + 1)
    };
    for (k, (oid, (_, ty))) in found.types.iter().zip(columns).enumerate() {
        let from = trigger_records::type_of_oid(*oid);
        let (tx, count) = (state.current_tx(), columns.len());
        if may_be_returned(&from, ty, sql) {
            // An integer that is written as it is reads as a bigint, which it
            // is none of.
            if known_type(&from) == Some(("bigint", false))
                && known_type(ty) == Some(("bigint", false))
                && lists_a_number(sql)
                && Box::pin(crate::core::rql::wire_types::is_an_integer(database, sql, tx, k, count)).await
            {
                return mismatch(other(k, "integer"));
            }
            continue;
        }
        // What the engine cannot tell the type of is described as a text too
        // (`(SELECT max(a) FROM t)` beside a column): that is left to the cast.
        let a_text = known_type(&from).is_some_and(|(name, _)| name == "text");
        if !a_text || Box::pin(crate::core::rql::wire_types::is_text(database, sql, tx, k, count)).await {
            let shown = crate::core::rql::catalog_model::format_type(i64::from(*oid), None);
            return mismatch(other(k, shown.as_deref().unwrap_or(&from)));
        }
    }
    let rows = found.rows.len();
    for (n, mut row) in found.rows.into_iter().enumerate() {
        if n % 1024 == 1023
            && let Err(e) = crate::core::cancel::step().await
        {
            return Ok(Err(stopped(e)));
        }
        row.resize(columns.len(), None);
        if let Err(e) = returned.push(row.into_iter()) {
            return Ok(Err(e));
        }
    }
    Ok(Ok(rows))
}

/// The DETAIL of a row that has not as many columns as its function returns.
fn counted(returned: usize, expected: usize) -> String {
    format!("Number of returned columns ({returned}) does not match expected column count ({expected})")
}

/// Whether a column described as `from` may be one of the declared type `to`:
/// PostgreSQL asks for the same type, and casts none. A type the engine
/// describes as another (an enum, a domain, `oid`) is left to the cast.
fn may_be_returned(from: &str, to: &str, sql: &str) -> bool {
    let (Some(from), Some(to)) = (known_type(from), known_type(to)) else { return true };
    if from == to {
        return true;
    }
    match (from.0, to.0) {
        // An integer written as it is reads as a bigint in a query of its own.
        ("bigint", "integer") if !from.1 && !to.1 => lists_a_number(sql),
        // A new id is described as text.
        ("text", "uuid") if !from.1 && !to.1 => crate::core::sql_scan::contains_ignore_ascii_case(sql, b"uuid"),
        _ => false,
    }
}

/// The type `ty` is under any of its names and without a length, and whether
/// it is an array of it; `None` for one the engine may describe as another.
/// (The character types are one: a description does not tell them apart.)
fn known_type(ty: &str) -> Option<(&'static str, bool)> {
    let ty = ty.trim().to_ascii_lowercase();
    let (ty, array) = match ty.find('[') {
        Some(at) => (ty[..at].trim_end(), true),
        None => (ty.as_str(), false),
    };
    let zoned = ty.contains("with time zone");
    let name = ty.split('(').next().unwrap_or(ty).trim_end();
    let known = match name {
        "bool" | "boolean" => "boolean",
        "smallint" | "int2" => "smallint",
        "int" | "integer" | "int4" => "integer",
        "bigint" | "int8" => "bigint",
        "real" | "float4" => "real",
        "double precision" | "float8" | "float" => "double precision",
        "numeric" | "decimal" => "numeric",
        "text" | "varchar" | "character varying" | "char" | "character" | "bpchar" | "name" => "text",
        "date" => "date",
        "timestamptz" => "timestamptz",
        _ if name.starts_with("timestamp") => if zoned { "timestamptz" } else { "timestamp" },
        "interval" => "interval",
        "uuid" => "uuid",
        "jsonb" => "jsonb",
        "bytea" => "bytea",
        _ => return None,
    };
    Some((known, array))
}

/// Whether a number that stands alone may be a column of `sql`: `SELECT 1`,
/// `VALUES (1, 2)`.
fn lists_a_number(sql: &str) -> bool {
    let (_, spans) = crate::core::rql::lock_set::tokens_spanned(sql);
    let beside = |n: Option<usize>, words: &[&str], signs: &[&str]| {
        n.and_then(|n| spans.get(n)).is_none_or(|span| {
            let text = &sql[span.clone()];
            words.iter().any(|w| text.eq_ignore_ascii_case(w)) || signs.contains(&text)
        })
    };
    spans.iter().enumerate().any(|(n, span)| {
        sql[span.clone()].bytes().all(|b| b.is_ascii_digit())
            && beside(n.checked_sub(1), &["SELECT", "ALL", "DISTINCT", "THEN", "ELSE"], &[",", "(", "-"])
            && beside(n.checked_add(1), &["FROM", "UNION", "EXCEPT", "INTERSECT", "AS", "WHERE", "ORDER", "LIMIT", "WHEN", "END"], &[",", ")", ";"])
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_column_is_returned_as_the_type_it_has() {
        for (from, to, sql, may) in [
            ("integer", "int", "SELECT a FROM t", true),
            ("bigint", "integer", "SELECT count(*) FROM t", false),
            ("bigint", "integer", "SELECT 1", true),
            ("bigint", "integer", "SELECT 1 FROM t WHERE a = 2", true),
            ("bigint", "integer", "VALUES (1), (2)", true),
            ("bigint", "integer", "SELECT l FROM t WHERE a = 2", false),
            ("integer", "bigint", "SELECT a FROM t", false),
            ("integer", "text", "SELECT a FROM t", false),
            ("text", "varchar(5)", "SELECT b FROM t", true),
            ("numeric", "numeric(5,1)", "SELECT 1.25", true),
            ("integer[]", "int[]", "SELECT x FROM t", true),
            ("integer[]", "int", "SELECT x FROM t", false),
            ("timestamptz", "timestamp(3) with time zone", "SELECT z FROM t", true),
            ("timestamp", "date", "SELECT z FROM t", false),
            ("text", "mood", "SELECT m FROM t", true),
        ] {
            assert_eq!(may_be_returned(from, to, sql), may, "{from} as {to}: {sql}");
        }
    }

    #[test]
    fn a_tag_tells_the_rows_of_a_statement() {
        let after = |text: &str, tag: &str, dynamic: bool| {
            let mut vars = counters();
            vars[0].2 = Some("t".to_string());
            note_tag(&mut vars, text, tag, dynamic);
            (vars[0].2.clone().unwrap(), vars[1].2.clone().unwrap())
        };
        let told = |found: &str, rows: &str| (found.to_string(), rows.to_string());
        assert_eq!(after("INSERT INTO t VALUES (1)", "INSERT 0 1", false), told("t", "1"));
        assert_eq!(after("delete from t", "DELETE 0", false), told("f", "0"));
        assert_eq!(after("DELETE FROM t", "DELETE 0", true), told("t", "0"));
        assert_eq!(after("DROP TABLE t", "DROP TABLE", false), told("t", "0"));
        // A body's own variables are never taken for them.
        let mut own = vec![("a".to_string(), "int".to_string(), None), ("b".to_string(), "int".to_string(), None)];
        note(&mut own, Some(1), Some(true));
        assert!(own.iter().all(|v| v.2.is_none()));
    }
}
