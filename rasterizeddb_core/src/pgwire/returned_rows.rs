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
            RowsShape::Table => self.rows.columns.iter().map(|(name, ty)| (name.clone(), ty.clone(), None)).collect(),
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
        return Ok(Err(("42804".into(), "returned record type does not match expected record type".into())));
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
    let mismatch = || Ok(Err(("42804".to_string(), "structure of query does not match function result type".to_string())));
    if found.names.len() != columns.len() {
        return mismatch();
    }
    // A cast by text would drop a time or an offset without a word; any
    // other value that does not fit is refused by the cast.
    let told = |ty: &str| match ty.to_ascii_lowercase().as_str() {
        "date" => Some("date"),
        "timestamptz" => Some("timestamptz"),
        t if t.starts_with("timestamp") => Some(if t.contains("with time zone") { "timestamptz" } else { "timestamp" }),
        _ => None,
    };
    for (oid, (_, ty)) in found.types.iter().zip(columns) {
        let from = trigger_records::type_of_oid(*oid);
        if let (Some(from), Some(to)) = (told(&from), told(ty))
            && from != to
        {
            return mismatch();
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

#[cfg(test)]
mod tests {
    use super::*;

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
