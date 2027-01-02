//! A `SELECT` with no `FROM`: `SELECT 1 + 1`, `SELECT now()`, `SELECT
//! '2024-02-29'::date`, `SELECT EXTRACT(YEAR FROM now())`. One row, each item
//! evaluated with no columns to read, as PostgreSQL evaluates it.
//!
//! Only `SELECT 1` was answered (a special case in the wire layer); every
//! other such statement was "syntax error or unsupported query", which is what
//! a client's or an ORM's probe of the server got.
//!
//! Answered above the engine, as `rdb_index_checkpoint` is: the wire layer
//! describes it with [`NoFrom::columns`] and sends [`NoFrom::row`], both from
//! one parse, so the description and the values cannot disagree. A `WHERE`
//! must be constant, and `LIMIT`/`OFFSET` take constants; `ORDER BY` over one
//! row changes nothing. Anything else (`GROUP BY`, `INTO`, a set operation, an
//! aggregate) is not this shape and is left to the paths that handle or refuse
//! it.

use crate::core::db_type::DbType;
use crate::core::row::row::{Column, Row};
use crate::core::rql::expr::{self, Expr, Value};
use crate::core::rql::join::find_keyword;

/// One parsed `SELECT` without `FROM`.
pub(crate) struct NoFrom {
    items: Vec<Item>,
    /// `false` when a constant `WHERE` is not true, or `LIMIT 0`, or an
    /// `OFFSET` past the one row: no row, the columns still described.
    emits: bool,
}

struct Item {
    label: String,
    expr: Expr,
    db_type: DbType,
    /// The element type of an array that has one (`expr::typed_array_element`):
    /// `ARRAY[1,2]` is described as `integer[]`, its cell the stored array.
    element: Option<u8>,
    scale: Option<u32>,
}

/// Clauses after which the statement is not this shape.
const FOREIGN: &[&str] = &["INTO", "GROUP", "HAVING", "WINDOW", "UNION", "INTERSECT", "EXCEPT", "FOR", "FETCH"];

/// `None` when `stmt` is not a `SELECT` without `FROM`; `Some(Err)` when it is
/// one this cannot evaluate, with the reason.
pub(crate) fn parse(stmt: &str) -> Option<Result<NoFrom, String>> {
    let body = stmt.trim().trim_end_matches(';').trim_end();
    let head = body.get(..6)?;
    if !head.eq_ignore_ascii_case("SELECT") || !body[6..].starts_with(char::is_whitespace) {
        return None;
    }
    // A parenthesis left open hides the clauses after it from the search
    // below: `SELECT ((f(c)) FROM t` was taken for a SELECT with no FROM,
    // and its column reported as one that does not exist. PostgreSQL's
    // answer is a syntax error.
    if !parentheses_close(body) {
        return Some(Err("syntax error at end of input: a parenthesis is not closed".to_string()));
    }
    if find_keyword(body, "FROM", 6).is_some() || FOREIGN.iter().any(|k| find_keyword(body, k, 6).is_some()) {
        return None;
    }
    let rest = &body[6..];
    // The clause boundaries, in the order SQL writes them.
    let at = |k: &str| find_keyword(rest, k, 0);
    let (where_at, order_at, limit_at, offset_at) = (at("WHERE"), at("ORDER"), at("LIMIT"), at("OFFSET"));
    let ends: Vec<usize> = [where_at, order_at, limit_at, offset_at].into_iter().flatten().collect();
    let list_end = ends.iter().copied().min().unwrap_or(rest.len());
    let clause = |start: Option<usize>, word: &str| -> Option<&str> {
        let start = start? + word.len();
        let end = ends.iter().copied().filter(|e| *e >= start).min().unwrap_or(rest.len());
        Some(rest[start..end].trim())
    };
    let list = rest[..list_end].trim();
    if list.is_empty() {
        // `SELECT` alone is PostgreSQL's one row of no columns; nothing reads it.
        return None;
    }
    let distinct = list.get(..9).is_some_and(|h| h.eq_ignore_ascii_case("DISTINCT "));
    let list = if distinct { &list[9..] } else { list };
    let list = match list.get(..4) {
        Some(h) if h.eq_ignore_ascii_case("ALL ") => &list[4..],
        _ => list,
    };
    Some(build(list, clause(where_at, "WHERE"), clause(limit_at, "LIMIT"), clause(offset_at, "OFFSET")))
}

/// `count`, `max` and `min` over the one row a `SELECT` with no `FROM` (and
/// nothing to filter it) reads, as their values: `count(*)` is 1, `count(e)`
/// 1 unless `e` is NULL, `max(e)` and `min(e)` are `e`. `select count(*)::int`
/// was `column "count(*)::int" does not exist`, `max(1)` "not supported".
/// `sum` and `avg` change the type (`sum(int)` is bigint, `avg` numeric) and
/// are left as written.
fn one_row_aggregates(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = String::with_capacity(text.len());
    let (mut copied, mut i) = (0usize, 0usize);
    while i < bytes.len() {
        if bytes[i] == b'\'' || bytes[i] == b'"' {
            i = crate::core::sql_scan::quoted_end(bytes, i, bytes[i]);
            continue;
        }
        // A subquery's aggregates fold its own rows, not this one row:
        // `(SELECT count(*) FROM t)` inside a `UNION` branch with no FROM
        // became `(SELECT 1::bigint FROM t)`.
        if bytes[i] == b'(' {
            let head = text[i + 1..].trim_start();
            let starts = |w: &str| {
                head.get(..w.len()).is_some_and(|h| h.eq_ignore_ascii_case(w))
                    && head.as_bytes().get(w.len()).is_none_or(|b| !(b.is_ascii_alphanumeric() || *b == b'_'))
            };
            if (starts("SELECT") || starts("WITH") || starts("VALUES"))
                && let Some(close) = crate::core::rql::expr::matching_paren(text, i)
            {
                i = close + 1;
                continue;
            }
        }
        let boundary = i == 0 || !(bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'_' || bytes[i - 1] == b'.');
        let name = ["count", "max", "min"]
            .into_iter()
            .find(|n| boundary && text.get(i..i + n.len()).is_some_and(|w| w.eq_ignore_ascii_case(n)));
        if let Some(name) = name {
            let after = i + name.len();
            let open = after + (text[after..].len() - text[after..].trim_start().len());
            if bytes.get(open) == Some(&b'(')
                && let Some(close) = crate::core::rql::expr::matching_paren(text, open)
            {
                let mut inner = text[open + 1..close].trim();
                if inner.get(..9).is_some_and(|h| h.eq_ignore_ascii_case("DISTINCT ")) {
                    inner = inner[9..].trim();
                } else if inner.get(..4).is_some_and(|h| h.eq_ignore_ascii_case("ALL ")) {
                    inner = inner[4..].trim();
                }
                let single = !inner.is_empty() && crate::core::rql::join::split_top_level_commas(inner).len() == 1;
                // A FILTER or OVER after the call is not this shape.
                let tail = text[close + 1..].trim_start();
                let plain = !(tail.get(..6).is_some_and(|h| h.eq_ignore_ascii_case("FILTER"))
                    || tail.get(..4).is_some_and(|h| h.eq_ignore_ascii_case("OVER")));
                if single && plain {
                    let value = match (name, inner) {
                        ("count", "*") => "1::bigint".to_string(),
                        ("count", e) => format!("(CASE WHEN ({e}) IS NULL THEN 0 ELSE 1 END)::bigint"),
                        (_, e) => format!("({e})"),
                    };
                    out.push_str(&text[copied..i]);
                    out.push_str(&value);
                    copied = close + 1;
                    i = close + 1;
                    continue;
                }
            }
        }
        i += 1;
    }
    out.push_str(&text[copied..]);
    out
}

fn build(list: &str, condition: Option<&str>, limit: Option<&str>, offset: Option<&str>) -> Result<NoFrom, String> {
    // With no clause that can drop the one implicit row, an aggregate over
    // it has a fixed answer (see `one_row_aggregates`).
    let one_row = condition.is_none() && limit.is_none() && offset.is_none();
    let mut items = Vec::new();
    for raw in crate::core::rql::lexer_ct::split_definitions(list) {
        let raw = raw.trim();
        if raw.is_empty() {
            return Err("the SELECT list has an empty item".to_string());
        }
        if raw == "*" || raw.ends_with(".*") {
            return Err("SELECT * with no tables specified is not valid".to_string());
        }
        let (text, alias) = crate::core::rql::lexer_query::split_alias(raw);
        let text = typed_literals(text);
        // Named for the item as written: `count(*)::int` is `count`.
        let label = alias.unwrap_or_else(|| crate::core::rql::join::pg_column_name(&text));
        let text = if one_row { one_row_aggregates(&text) } else { text };
        // A comparison is a boolean value, which the expression grammar does
        // not read; tried once that has failed, as the select list does.
        // And a regular-expression match (`'abc' ~ 'a'`, what `SIMILAR TO`
        // is read as), as the CASE that is its value, as the select list
        // with a FROM reads it (`lexer_query`).
        let parsed = match expr::parse(&text, &[]) {
            Ok(parsed) => parsed,
            Err(e) => match crate::core::rql::join::comparison_value(&text, &[])? {
                Some(parsed) => parsed,
                None => crate::core::rql::pg_functions::regex_operator_as_call(&text)
                    .and_then(|c| expr::parse(&format!("CASE WHEN {c} THEN true WHEN NOT ({c}) THEN false END"), &[]).ok())
                    .ok_or_else(|| no_column(e, &text))?,
            },
        };
        if !expr::columns_of(&parsed).is_empty() {
            return Err(format!("column \"{}\" does not exist", text.trim()));
        }
        items.push(Item {
            label,
            // A `timestamp` without time zone is described as one, so it is
            // shown without an offset, as a row expression's is.
            // And a `json` one as `json`, though its value travels as text:
            // described as `text`, a CTE or derived table of it was built
            // with a text column, and `->` on that read NULL.
            db_type: if expr::yields_timestamp(&parsed) {
                DbType::TIMESTAMP
            } else if expr::yields_json_text(&parsed) {
                DbType::JSONTEXT
            } else {
                expr::static_type(&parsed)
            },
            element: expr::typed_array_element(&parsed),
            scale: expr::display_scale(&parsed),
            expr: parsed,
        });
    }
    let mut emits = true;
    if let Some(condition) = condition {
        let cond = expr::parse_cond(&typed_literals(condition), &[]).map_err(|e| no_column(e, condition))?;
        emits &= expr::eval_cond(&cond, &Row::default(), &[])?;
    }
    let count = |text: &str, what: &str| -> Result<Option<i64>, String> {
        if text.eq_ignore_ascii_case("ALL") {
            return Ok(None);
        }
        let words: Vec<&str> = text.split_whitespace().collect();
        let n = words.first().ok_or_else(|| format!("{what} needs a value"))?;
        n.parse::<i64>().map(Some).map_err(|_| format!("{what} must be a constant integer here, not '{text}'"))
    };
    if let Some(limit) = limit {
        if count(limit, "LIMIT")? == Some(0) {
            emits = false;
        }
    }
    if let Some(offset) = offset {
        if count(offset, "OFFSET")?.is_some_and(|n| n >= 1) {
            emits = false;
        }
    }
    Ok(NoFrom { items, emits })
}

/// Whether every `(` outside quotes is closed, and no `)` comes first.
fn parentheses_close(text: &str) -> bool {
    let bytes = text.as_bytes();
    let (mut depth, mut i) = (0usize, 0usize);
    while i < bytes.len() {
        match bytes[i] {
            q @ (b'\'' | b'"') => {
                i = crate::core::sql_scan::quoted_end(bytes, i, q);
                continue;
            }
            b'(' => depth += 1,
            b')' => match depth.checked_sub(1) {
                Some(d) => depth = d,
                None => return false,
            },
            _ => {}
        }
        i += 1;
    }
    depth == 0
}

/// An unknown name in a `SELECT` with no `FROM` is a column that does not
/// exist (42703), as PostgreSQL reports it, rather than the evaluator's own
/// words for an unresolved identifier.
fn no_column(e: String, text: &str) -> String {
    if e.contains("is neither a column nor a value") || e.contains("not found in schema") {
        format!("column \"{}\" does not exist", text.trim())
    } else {
        e
    }
}

/// `DATE '2024-02-29'`, `TIMESTAMP '…'`, `INTERVAL '1 day'`: SQL's typed
/// literal, as the cast it means (`'2024-02-29'::date`). Read outside quotes,
/// at word boundaries only.
fn typed_literals(text: &str) -> String {
    const TYPES: &[&str] = &["TIMESTAMPTZ", "TIMESTAMP", "INTERVAL", "DATE", "TIME"];
    let bytes = text.as_bytes();
    let mut out = String::with_capacity(text.len() + 8);
    let mut i = 0usize;
    while i < bytes.len() {
        let c = bytes[i];
        if c == b'\'' {
            let start = i;
            i += 1;
            while i < bytes.len() {
                if bytes[i] == b'\'' {
                    if bytes.get(i + 1) == Some(&b'\'') {
                        i += 2;
                        continue;
                    }
                    break;
                }
                i += 1;
            }
            i = (i + 1).min(bytes.len());
            out.push_str(&text[start..i]);
            continue;
        }
        let boundary = i == 0 || !(bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'_' || bytes[i - 1] == b':');
        if boundary && c.is_ascii_alphabetic() {
            let word_end = bytes[i..].iter().position(|b| !(b.is_ascii_alphanumeric() || *b == b'_')).map_or(bytes.len(), |p| i + p);
            let word = &text[i..word_end];
            let after = &text[word_end..];
            let gap = after.len() - after.trim_start().len();
            if TYPES.iter().any(|t| t.eq_ignore_ascii_case(word)) && gap > 0 && after.trim_start().starts_with('\'') {
                // The literal's end, doubled quotes included.
                let lit_start = word_end + gap;
                let mut j = lit_start + 1;
                while j < bytes.len() {
                    if bytes[j] == b'\'' {
                        if bytes.get(j + 1) == Some(&b'\'') {
                            j += 2;
                            continue;
                        }
                        break;
                    }
                    j += 1;
                }
                if j < bytes.len() {
                    out.push_str(&text[lit_start..=j]);
                    out.push_str("::");
                    out.push_str(&word.to_ascii_lowercase());
                    i = j + 1;
                    continue;
                }
            }
            out.push_str(word);
            i = word_end;
            continue;
        }
        out.push(c as char);
        i += 1;
    }
    out
}

impl NoFrom {
    /// The columns, as `Describe` and the row description name and type them.
    pub(crate) fn columns(&self) -> Vec<(String, DbType)> {
        self.items
            .iter()
            .map(|i| (i.label.clone(), i.element.map_or_else(|| i.db_type.clone(), DbType::ARRAYOF)))
            .collect()
    }

    /// [`Self::columns`] as they are sent: a `character(n)` value is held
    /// without its blanks, and its column's length fills it.
    pub(crate) fn sent_columns(&self) -> Vec<(String, DbType)> {
        let mut columns = self.columns();
        for ((_, db_type), width) in columns.iter_mut().zip(self.bpchar_widths()) {
            if let Some(n @ 1..) = width {
                *db_type = DbType::bpchar(n);
            }
        }
        columns
    }

    /// Each column's `character(n)` length, where it has one.
    pub(crate) fn bpchar_widths(&self) -> Vec<Option<u32>> {
        self.items.iter().map(|i| expr::bpchar_width(&i.expr)).collect()
    }

    /// Each column's NUMERIC scale: an expression's display scale, as a row
    /// expression's slot is sent at.
    pub(crate) fn scales(&self) -> Vec<u32> {
        self.items
            .iter()
            .map(|i| i.scale.unwrap_or(crate::core::value_codec::DECIMAL_SCALE))
            .collect()
    }

    /// Makes the waits of the items that are `pg_sleep`, `pg_sleep_for` or
    /// `pg_sleep_until` calls, in order, before [`Self::rows`] is read: async,
    /// so no runtime worker is held, and cut short with the statement's error
    /// when it is cancelled or its `statement_timeout` passes. Nothing waits
    /// when there is no row (`WHERE false`, `LIMIT 0`), as in PostgreSQL.
    pub(crate) async fn wait(&self) -> Result<(), String> {
        if !self.emits {
            return Ok(());
        }
        for item in &self.items {
            let Some((func, arg)) = sleep_call(&item.expr) else { continue };
            let value = expr::eval_output_planned(arg, expr::output_is_wide(arg), &Row::default(), &[])?;
            let span = crate::core::rql::pg_functions::sleep_span(func, &value).expect("a sleep call")?;
            crate::core::cancel::sleep(span).await.map_err(|e| e.as_str().to_string())?;
        }
        Ok(())
    }

    /// The one row (none when the `WHERE`, `LIMIT` or `OFFSET` says so), each
    /// value as a row expression's slot holds it: evaluated, coerced to the
    /// described type, at its display scale. A failed evaluation fails the
    /// statement.
    pub(crate) fn rows(&self) -> Result<Vec<Row>, String> {
        if !self.emits {
            return Ok(Vec::new());
        }
        let empty = Row::default();
        let mut row = Row::default();
        for (position, item) in self.items.iter().enumerate() {
            // A sleep's wait was made by `wait`; its value is `void`, which
            // PostgreSQL sends as an empty text.
            let value = if sleep_call(&item.expr).is_some() {
                Ok(Value::Data { bytes: Vec::new(), db_type: DbType::STRING })
            } else {
                expr::eval_output_planned(&item.expr, expr::output_is_wide(&item.expr), &empty, &[])
                .map(|v| expr::coerce_to_public(v, &item.db_type))
                .and_then(|v| expr::at_display_scale(v, item.scale))
            }?;
            let (bytes, column_type) = match value {
                Value::Data { bytes, .. } if item.db_type == DbType::TIMESTAMP => (bytes, DbType::TIMESTAMP),
                Value::Data { bytes, db_type } => (bytes, db_type),
                Value::Null => (Vec::new(), DbType::NULL),
            };
            let mut data = crate::memory_pool::MEMORY_POOL.acquire(bytes.len());
            if !bytes.is_empty() {
                data.into_slice_mut().copy_from_slice(&bytes);
            }
            row.columns.push(Column {
                schema_id: crate::core::row::row::schema_id_of(position as u64),
                data,
                column_type,
            });
        }
        Ok(vec![row])
    }
}

/// Whether the select list of `sql`, a query that reads something, calls one
/// of the `pg_sleep` family, and nothing after it does: a `WHERE` may be
/// tested more than once for a row, and a sorted join makes rows its `LIMIT`
/// leaves out, so their waits would be too long. Nor one that groups its rows,
/// folds them or drops equal ones: its list is one value for the statement, or
/// one for each row read, where PostgreSQL waits for each group.
pub(crate) fn sleeps_per_row(sql: &str) -> bool {
    use crate::core::sql_scan::contains_ignore_ascii_case;
    if !contains_ignore_ascii_case(sql, b"pg_sleep") {
        return false;
    }
    let Some(from) = find_keyword(sql, "FROM", 0) else { return false };
    let Some(list) = find_keyword(sql, "SELECT", 0).and_then(|at| sql.get(at + "SELECT".len()..from)) else { return false };
    if super::lexer_query::leading_word(list.trim(), "DISTINCT").is_some()
        || super::distinct_on::may_call_an_aggregate(list)
        || ["GROUP", "HAVING"].iter().any(|word| find_keyword(sql, word, from).is_some())
    {
        return false;
    }
    !contains_ignore_ascii_case(&sql[from..], b"pg_sleep")
        && !(crate::core::rql::join::statement_has_join(sql)
            && ["LIMIT", "OFFSET", "FETCH"].iter().any(|word| find_keyword(sql, word, from).is_some()))
}

/// An item that is a call of the `pg_sleep` family: the function and its
/// argument.
fn sleep_call(e: &Expr) -> Option<(crate::core::rql::pg_functions::PgFunc, &Expr)> {
    use crate::core::rql::pg_functions::PgFunc;
    match e {
        Expr::Call(expr::TextFunc::Pg(f @ (PgFunc::PgSleep | PgFunc::PgSleepFor | PgFunc::PgSleepUntil)), args) => {
            args.first().map(|a| (*f, a))
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_open_parenthesis_is_a_syntax_error_not_a_missing_from() {
        let e = parse("SELECT ((floor(extract(microseconds from ((f(c, 0))::timestamp)))::bigint % 1000)::int FROM p").unwrap().err().unwrap();
        assert!(e.starts_with("syntax error"), "{e}");
        assert!(parse("SELECT (1)) FROM p").unwrap().is_err());
        // Balanced: a FROM is found, and this is not the no-FROM shape.
        assert!(parse("SELECT ((floor(extract(microseconds from ((f(c, 0))::timestamp))))::bigint % 1000)::int FROM p").is_none());
        // Parentheses in a string are text.
        assert!(parse("SELECT '(' AS a").unwrap().is_ok());
        assert!(parentheses_close("SELECT f('))', \"a(\")"));
    }

    /// PostgreSQL's `\gdesc`. Mutation caught: an array constructor described
    /// as `text[]` whatever its elements are, or a mix given one's type.
    #[test]
    fn an_array_constructor_is_described_by_its_elements() {
        for (sql, element) in [
            ("SELECT ARRAY[1,2]", Some(DbType::I32)),
            ("SELECT ARRAY[1,NULL,3000000000]", Some(DbType::I64)),
            ("SELECT ARRAY[1,2.5]", Some(DbType::DECIMAL)),
            ("SELECT ARRAY[1,2.5,3::float8]", Some(DbType::F64)),
            ("SELECT ARRAY[ARRAY[true],ARRAY[false]]", Some(DbType::BOOL)),
            ("SELECT ARRAY['a','b']", None),
            ("SELECT ARRAY[NULL]", None),
        ] {
            let columns = parse(sql).unwrap().unwrap().columns();
            let right = element.map_or(DbType::ARRAY, |e| DbType::ARRAYOF(e.to_byte()));
            assert_eq!(columns, vec![("array".to_string(), right)], "{sql}");
        }
    }

    /// Breaks when a grouped query is said to sleep for each row.
    #[test]
    fn a_sleep_is_waited_for_only_where_each_row_has_its_own() {
        for sql in [
            "SELECT pg_sleep(0.1) FROM t",
            "SELECT id IS DISTINCT FROM 1, PG_SLEEP(id) FROM t WHERE id > 1 ORDER BY id LIMIT 1",
            "SELECT a.id, pg_sleep(0.1) FROM a JOIN b ON a.id = b.id",
        ] {
            assert!(sleeps_per_row(sql), "{sql}");
        }
        for sql in [
            "SELECT id FROM t",
            "SELECT id FROM t WHERE pg_sleep(0.1) IS NULL",
            "SELECT a.id, pg_sleep(0.1) FROM a JOIN b ON a.id = b.id LIMIT 1",
            "SELECT id, pg_sleep(0.1) FROM t GROUP BY id",
            "SELECT a.id, pg_sleep(0.1) FROM a JOIN b ON a.id = b.id GROUP BY a.id",
            "SELECT pg_sleep(0.1) FROM t HAVING true",
            "SELECT count(*), pg_sleep(0.1) FROM t",
            "SELECT pg_sleep(sum(id)) FROM t",
            "SELECT DISTINCT id, pg_sleep(0.1) IS NULL FROM t",
        ] {
            assert!(!sleeps_per_row(sql), "{sql}");
        }
    }

    #[test]
    fn an_aggregate_over_the_one_row_is_its_value() {
        assert_eq!(one_row_aggregates("count(*)::int"), "1::bigint::int");
        // A subquery's own aggregates are left to it.
        assert_eq!(one_row_aggregates("(SELECT count(*)::text FROM t)"), "(SELECT count(*)::text FROM t)");
        assert_eq!(one_row_aggregates("max(1) + (select max(id) from t)"), "(1) + (select max(id) from t)");
        assert_eq!(one_row_aggregates("COUNT(DISTINCT a) + max (2)"), "(CASE WHEN (a) IS NULL THEN 0 ELSE 1 END)::bigint + (2)");
        assert_eq!(one_row_aggregates("min('count(*)')"), "('count(*)')");
        // Not a call of these: other names, qualified names, windows.
        assert_eq!(one_row_aggregates("maxval(1) + x.max(1)"), "maxval(1) + x.max(1)");
        assert_eq!(one_row_aggregates("count(*) OVER ()"), "count(*) OVER ()");
        assert_eq!(one_row_aggregates("sum(1)"), "sum(1)");

        let q = parse("SELECT count(*)::int AS v, count(*), max(1)::int, count(NULL), count(*)::text AS t").unwrap().unwrap();
        let cols = q.columns();
        assert_eq!(cols[0], ("v".to_string(), DbType::I32));
        assert_eq!(cols[1], ("count".to_string(), DbType::I64));
        assert_eq!(cols[2], ("max".to_string(), DbType::I32));
        assert_eq!(cols[3].0, "count");
        assert_eq!(cols[4], ("t".to_string(), DbType::STRING));
        let rows = q.rows().unwrap();
        assert_eq!(rows[0].columns[0].data.into_slice(), &1i32.to_le_bytes());
        assert_eq!(rows[0].columns[3].data.into_slice(), &0i64.to_le_bytes());
    }
}
