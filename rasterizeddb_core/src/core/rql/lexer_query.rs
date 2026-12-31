use log::debug;
use smallvec::SmallVec;

use crate::core::rql::aggregate::{AggFunc, SelectItem};
use crate::core::{
    processor::transformer::ComparerOperation,
    row::{
        common::simd_compare_strings,
        row::{ColumnFetchingData, RowFetch},
        schema::{SchemaCalculator, SchemaField},
    },
    rql::lexer_s1::QueryPurpose,
};

/// One key of [`QueryRows::window_order`].
#[derive(Debug, Clone)]
pub enum WindowOrderKey {
    /// The window function at this select position.
    Window(usize),
    /// Anything else, evaluated on the row as scanned.
    Expr(crate::core::rql::expr::Expr),
}

#[derive(Debug, Clone)]
pub struct QueryRows {
    pub table_name: String,
    pub query_row_fetch: RowFetch,
    pub requested_row_fetch: RowFetch,
    pub where_clause: String,
    /// Row cap handed to the scan. When `OFFSET` is present this already
    /// includes the skipped rows, because the scan cannot start part-way in.
    pub limit: Option<u64>,
    pub order_by: Option<String>,
    /// Rows to drop from the front of the result, from `OFFSET`.
    pub offset: Option<u64>,
    /// `SELECT DISTINCT`: duplicate result rows are dropped after the scan.
    ///
    /// Like an aggregate, this makes `LIMIT` and `OFFSET` apply to the
    /// deduplicated output, so neither is handed to the scan — they are taken
    /// from `written_limit` / `offset` instead.
    pub distinct: bool,
    /// `SELECT DISTINCT ON (k, …)`: the first row of each key in the
    /// statement's order, the keys evaluated on the row as fetched. As with
    /// [`Self::distinct`], `LIMIT` and `OFFSET` apply to what is kept.
    pub distinct_on: Vec<crate::core::rql::expr::Expr>,
    /// `LIMIT` exactly as written, before `OFFSET` was folded into it for the
    /// scan. Used by the passes that run after the scan.
    pub written_limit: Option<u64>,
    /// Output positions holding a constant rather than a fetched column, with
    /// the value and type to emit. `SELECT 1` and a scalar subquery both
    /// produce these; the remaining positions consume the fetched columns in
    /// order.
    pub literal_slots: Vec<(usize, Vec<u8>, crate::core::db_type::DbType)>,
    /// Output positions filled by a nullary scalar function. Separate from
    /// The `FOR UPDATE`/`FOR SHARE` clause, when one was written.
    pub row_lock: Option<crate::core::rql::row_lock::RowLock>,
    /// Whether the `WHERE` clause reads a column the projection does not, so
    /// the scan may return more columns than the client asked for.
    pub predicate_needs_extra_columns: bool,
    /// Window functions, each filling one output slot. Computed after the scan
    /// over every row that survived `WHERE`.
    pub window_slots: Vec<(usize, crate::core::rql::window::WindowSpec)>,
    /// Expressions over the row's own columns, each filling one output slot.
    pub expr_slots: Vec<(
        usize,
        crate::core::rql::expr::Expr,
        crate::core::db_type::DbType,
    )>,
    /// `literal_slots` because these are evaluated per row rather than once.
    pub scalar_slots: Vec<(
        usize,
        crate::core::rql::aggregate::ScalarFunc,
        crate::core::db_type::DbType,
    )>,
    /// The `SELECT` list as written, in output order.
    ///
    /// Shared, not owned: a learned prepared parse is copied for every run
    /// it answers, and copying the list item by item cost each run at least
    /// two allocations per selected column (its field's name and its label).
    /// Nothing changes it after the parse.
    pub select_items: std::sync::Arc<[crate::core::rql::aggregate::SelectItem]>,
    /// For each visible output column, where its nullability companion sits in
    /// the fetched row — or `None` when the column cannot be `NULL`.
    ///
    /// The companions are fetched after the visible columns and trimmed off
    /// before the result is sent, the same way an unselected sort key is.
    pub null_flag_positions: Vec<Option<usize>>,
    /// Present when the SELECT list contains an aggregate call. The scan runs
    /// unchanged and the fold happens over the rows it returns.
    ///
    /// When this is set, `limit`, `offset` and `order_by` are deliberately
    /// **not** handed to the scan: all three apply to the aggregated output,
    /// which does not exist until the fold has run. Passing a limit down would
    /// also switch on early scan termination, silently truncating the input.
    pub aggregate: Option<crate::core::rql::aggregate::AggregatePlan>,
    /// `ORDER BY` keys the scan cannot sort by: expressions, select aliases,
    /// or plain columns carrying an explicit NULLS placement. When non-empty,
    /// the scan runs unsorted and unbounded and the executor evaluates each
    /// key per row, sorts, and pages. `(expr, descending, nulls_first)`.
    pub order_expressions: Vec<(crate::core::rql::expr::Expr, bool, Option<bool>)>,
    /// The whole `ORDER BY` when any of its keys names a window function's
    /// output (`ORDER BY id, rnk`): sorted at the window stage, once the
    /// window values are computed and before they are put in the rows, a
    /// window key reading its value and any other key evaluated on the row as
    /// scanned. `(key, descending, nulls_first)`. Empty otherwise, the keys
    /// then being [`Self::order_expressions`] or the scan's own.
    pub window_order: Vec<(WindowOrderKey, bool, Option<bool>)>,
    /// How many of `requested_row_fetch`'s columns the client asked for.
    ///
    /// Sorting reads the key out of the fetched row, so an `ORDER BY` over a
    /// column that is not selected has to fetch it anyway. It is appended after
    /// the visible ones and trimmed before the result is sent.
    pub visible_columns: usize,
}

/// Parses one select item into a plain column or an aggregate call.
///
/// The label an item is known by follows Postgres: an explicit `AS` name wins,
/// otherwise a column keeps its own name and a function takes the function's
/// name. The label is what `ORDER BY` may refer to.
/// Builds a [`SelectItem::Computed`] when `expr` is an expression wrapped
/// around one or more aggregate calls.
///
/// Returns `Ok(None)` when the item holds no aggregate at all, or when it is a
/// single bare aggregate call — both of which the existing paths handle.
///
/// The rewrite is textual: each aggregate call is replaced by a synthetic
/// column name, and the result is parsed by the ordinary expression parser
/// against a synthetic schema. That keeps one expression grammar in the engine
/// rather than a second one that only aggregates can use.
fn parse_computed_item(
    expr: &str,
    schema: &SmallVec<[SchemaField; 20]>,
    alias: Option<&str>,
) -> Result<Option<SelectItem>, String> {
    let calls = find_aggregate_calls(expr);
    if calls.is_empty() {
        return Ok(None);
    }
    // A bare `SUM(x)` — one call spanning the whole item — is not computed.
    if calls.len() == 1 && calls[0].0 == 0 && calls[0].1 == expr.len() {
        return Ok(None);
    }

    let mut inputs: Vec<crate::core::rql::aggregate::ComputedInput> = Vec::new();
    let mut synth_schema: Vec<SchemaField> = Vec::new();
    let mut rewritten = String::with_capacity(expr.len());
    let mut cursor = 0usize;

    for (start, end) in &calls {
        // A call found inside the previous call's FILTER clause.
        if *start < cursor {
            continue;
        }
        rewritten.push_str(&expr[cursor..*start]);
        let call = &expr[*start..*end];
        let (func, arg, arg_expr, call, distinct) = parse_aggregate_call(call, schema)?;
        // `COUNT(*) FILTER (WHERE x) * 100.0 / COUNT(*)`: the clause is this
        // call's, and the synthetic column replaces both.
        let (filter, end) = match trailing_filter(expr, *end) {
            Some((text, past)) => (Some(aggregate_filter(text, schema)?), past),
            None => (None, *end),
        };

        let slot = inputs.len();
        let name = format!(
            "{}{}",
            crate::core::rql::aggregate::COMPUTED_INPUT_PREFIX,
            slot
        );
        let synth_field = crate::core::rql::aggregate::computed_input_field(slot, func, arg.as_ref(), arg_expr.as_ref());
        synth_schema.push(synth_field);
        inputs.push(crate::core::rql::aggregate::ComputedInput { func, arg, arg_expr, filter, call, distinct });
        rewritten.push_str(&name);
        cursor = end;
    }
    rewritten.push_str(&expr[cursor..]);

    // A column beside the aggregates, `coalesce(max(name), grp)` with `GROUP
    // BY grp`: one value in each group, so it is read as the group's smallest
    // (its only) value, under its own name. The planner refuses one that is
    // no grouping key (`computed_reads_only_keys`). It was "'grp' is neither
    // a column nor a value".
    for (word, call) in crate::core::rql::generated::words_of(&rewritten) {
        if call || word.starts_with(crate::core::rql::aggregate::COMPUTED_INPUT_PREFIX) {
            continue;
        }
        if synth_schema.iter().any(|f| f.name.eq_ignore_ascii_case(&word)) {
            continue;
        }
        let Some(field) = schema
            .iter()
            .find(|f| !f.is_deleted && !crate::core::rql::nullable::is_hidden(&f.name) && f.name.eq_ignore_ascii_case(&word))
        else {
            continue;
        };
        let func = crate::core::rql::aggregate::AggFunc::Min;
        if func.check_argument(Some(field)).is_err() {
            continue;
        }
        let slot = inputs.len();
        let ty = func.result_type(Some(&field.db_type));
        let mut synth_field = SchemaField::new(field.name.clone(), ty.clone(), ty.get_size(), 0, slot as u64, false);
        if matches!(ty, crate::core::db_type::DbType::DECIMAL) {
            synth_field.scale = func.synthetic_scale(Some(field));
        }
        synth_field.without_time_zone = field.without_time_zone;
        // It is the column itself, a `character(n)` or a `varchar` as declared.
        if ty == crate::core::db_type::DbType::STRING {
            synth_field.set_text_typmod(field.text_typmod());
        }
        synth_schema.push(synth_field);
        inputs.push(crate::core::rql::aggregate::ComputedInput {
            func,
            arg: Some(field.clone()),
            arg_expr: None,
            filter: None,
            call: None,
            distinct: false,
        });
    }

    // A result of a case-insensitive column's text compares as the column.
    let marks: Vec<SchemaField> = synth_schema
        .iter()
        .zip(&inputs)
        .filter(|(synth, _)| synth.db_type == crate::core::db_type::DbType::STRING)
        .filter_map(|(synth, input)| {
            use crate::core::rql::{collated, collation};
            let strength = match (&input.arg_expr, &input.arg) {
                (Some(e), _) => collated::strength_of(&e.expr, schema)?,
                (None, Some(f)) => collation::of(&f.name, schema),
                (None, None) => return None,
            };
            collated::mark(&synth.name, strength)
        })
        .collect();
    synth_schema.extend(marks);

    let (parsed, db_type, _) = parse_over_aggregates(&rewritten, &synth_schema)?;

    Ok(Some(SelectItem::Computed {
        expr: parsed,
        inputs,
        db_type,
        // PostgreSQL's name for it (`FigureColname`): `COALESCE(MAX(x), 0)`
        // is `coalesce`, an operator over aggregates `?column?`.
        label: alias
            .map(|a| a.to_string())
            .unwrap_or_else(|| crate::core::rql::join::pg_column_name(expr)),
    }))
}

/// An expression over aggregate placeholders (`__agg_0 * 2`), parsed, with
/// its type and the text that parsed. A condition (`__agg_0 > 0`, `__agg_0
/// IS NULL`) is read as the CASE that is its value, as a condition over
/// columns is: the expression grammar has no boolean outside CASE, and the
/// item failed as "'__agg_0 > 0' is neither a column nor a value". Shared by
/// the single-table and the join aggregate paths.
pub(crate) fn parse_over_aggregates(
    rewritten: &str,
    synth_schema: &[SchemaField],
) -> Result<(crate::core::rql::expr::Expr, crate::core::db_type::DbType, String), String> {
    match crate::core::rql::expr::parse(rewritten, synth_schema) {
        Ok(parsed) => {
            let db_type = crate::core::rql::expr::static_type(&parsed);
            Ok((parsed, db_type, rewritten.to_string()))
        }
        Err(e) => {
            let condition =
                crate::core::rql::pg_functions::regex_operator_as_call(rewritten).unwrap_or_else(|| rewritten.to_string());
            let as_value = format!("CASE WHEN {condition} THEN true WHEN NOT ({condition}) THEN false END");
            match crate::core::rql::expr::parse(&as_value, synth_schema) {
                Ok(parsed) => Ok((parsed, crate::core::db_type::DbType::BOOL, as_value)),
                Err(_) => Err(e),
            }
        }
    }
}

/// Splits `FUNC(args)` into the aggregate and its column argument.
/// Splits `COUNT(*) FILTER (WHERE …)` into the call and its filter.
///
/// The clause restricts which rows *this* aggregate sees, so it cannot be
/// folded into the statement's `WHERE` — a statement usually pairs a filtered
/// aggregate with an unfiltered one, and moving the test would change both.
pub(crate) fn split_aggregate_filter(item: &str) -> (Option<String>, Option<String>) {
    let upper = item.to_ascii_uppercase();
    let mut from = 0usize;
    while let Some(at) = upper[from..].find("FILTER") {
        let start = from + at;
        let before_ok = start == 0 || !upper.as_bytes()[start - 1].is_ascii_alphanumeric();
        let after = &item[start + "FILTER".len()..];
        let trimmed = after.trim_start();
        if before_ok && trimmed.starts_with('(') {
            let open = item.len() - trimmed.len();
            if let Some(close) = matching_paren_at(item, open) {
                let inside = item[open + 1..close].trim();
                if inside.len() >= 5 && inside.as_bytes()[..5].eq_ignore_ascii_case(b"WHERE") {
                    // The item with the clause removed, so what follows it — a
                    // cast, an alias — stays attached to the call.
                    let rebuilt = format!("{}{}", item[..start].trim_end(), &item[close + 1..]);
                    return (Some(rebuilt), Some(inside[5..].trim().to_string()));
                }
            }
        }
        from = start + "FILTER".len();
    }
    (None, None)
}

/// `text` past a leading `word` and the space after it, ignoring case.
pub(crate) fn leading_word<'a>(text: &'a str, word: &str) -> Option<&'a str> {
    let head = text.get(..word.len())?;
    let rest = &text[word.len()..];
    (head.eq_ignore_ascii_case(word) && rest.starts_with(char::is_whitespace)).then(|| rest.trim())
}

/// An aggregate's argument: the column it names, or — for an argument that
/// is computed rather than read, `SUM(CAST(NULLIF(data ->> 'y', '') AS
/// NUMERIC))`, `SUM(CASE WHEN flag THEN 1 ELSE 0 END)` — a field carrying the
/// expression's type plus the expression. Its type is known right here — the
/// schema is in hand — so the result type is decided the same way a column's
/// is, with no placeholder to be filled in later.
fn aggregate_argument(
    arg_text: &str,
    schema: &SmallVec<[SchemaField; 20]>,
) -> Result<(SchemaField, Option<crate::core::rql::aggregate::ArgExpression>), String> {
    let name = column_name(arg_text);
    if let Some(field) = schema.iter().find(|f| f.name.eq_ignore_ascii_case(name) && !f.is_deleted) {
        return Ok((field.clone(), None));
    }
    // A comparison is an argument too (`bool_and(id > 0)`, `count(a = b)`):
    // the expression grammar has no boolean of its own outside CASE, so it
    // is read as the CASE that is its value, NULL where it is unknown.
    let parsed = match crate::core::rql::expr::parse(arg_text, schema) {
        Ok(parsed) => parsed,
        Err(_) => {
            let as_value = format!("CASE WHEN {arg_text} THEN true WHEN NOT ({arg_text}) THEN false END");
            crate::core::rql::expr::parse(&as_value, schema)
                .map_err(|_| format!("Column '{}' not found in schema", arg_text))?
        }
    };
    // A `json` value travels as the text it is stored as; the field says
    // it is `json`, so `json_agg` writes it as JSON rather than quoting it.
    let db_type = if crate::core::rql::expr::yields_json_text(&parsed) {
        crate::core::db_type::DbType::JSONTEXT
    } else {
        crate::core::rql::expr::static_type(&parsed)
    };
    let reads = expr_reads(&parsed, schema);
    let field = SchemaField::new(arg_text.to_string(), db_type.clone(), db_type.get_size(), 0, u64::MAX, false);
    Ok((field, Some(crate::core::rql::aggregate::ArgExpression { expr: parsed, schema: reads })))
}

/// An `ORDER BY` key inside an aggregate call, over the table's own columns:
/// the expression and the columns it reads.
fn aggregate_order_key(
    text: &str,
    schema: &SmallVec<[SchemaField; 20]>,
) -> Result<(crate::core::rql::expr::Expr, Vec<SchemaField>), String> {
    let parsed = crate::core::rql::collated::sorted_by(crate::core::rql::expr::parse(text, schema)?, schema);
    let reads = expr_reads(&parsed, schema);
    Ok((parsed, reads))
}

type AggregateCallParts = (
    AggFunc,
    Option<SchemaField>,
    Option<crate::core::rql::aggregate::ArgExpression>,
    Option<Box<crate::core::rql::aggregate::AggCall>>,
    bool,
);

fn parse_aggregate_call(call: &str, schema: &SmallVec<[SchemaField; 20]>) -> Result<AggregateCallParts, String> {
    let open = call
        .find('(')
        .ok_or_else(|| format!("'{}' is not a call", call))?;
    let close = call
        .rfind(')')
        .ok_or_else(|| format!("unterminated function call in '{}'", call))?;
    let name = call[..open].trim();
    let func =
        AggFunc::parse(name).ok_or_else(|| format!("function '{}' is not supported yet", name))?;
    let arg_text = call[open + 1..close].trim();
    // `(array_agg(DISTINCT x))[1:3]`: each value once, as the call alone
    // folds it. It was refused inside an expression.
    let (distinct, arg_text) = match leading_word(arg_text, "DISTINCT") {
        Some(rest) => (true, rest),
        None => (false, leading_word(arg_text, "ALL").unwrap_or(arg_text)),
    };
    let (arg_text, second, order) = crate::core::rql::aggregate::split_call_arguments(arg_text)?;
    if distinct && arg_text == "*" {
        return Err(format!("{}(DISTINCT *) is not valid", name.to_uppercase()));
    }

    if arg_text == "*" {
        if func != AggFunc::Count {
            return Err(format!("{}(*) is not valid", name.to_uppercase()));
        }
        return Ok((func, None, None, None, false));
    }
    let (field, computed) = aggregate_argument(arg_text, schema)?;
    func.check_argument_as_written(Some(&field), arg_text)?;
    let extras = crate::core::rql::aggregate::build_call(func, arg_text, second, order, distinct, &mut |key| {
        aggregate_order_key(key, schema)
    })?;
    Ok((func, Some(field), computed, extras, distinct))
}

/// Whether `expr` is exactly one aggregate call, nothing around it.
pub(crate) fn is_one_aggregate_call(expr: &str) -> bool {
    let expr = expr.trim();
    let calls = find_aggregate_calls(expr);
    calls.len() == 1 && calls[0] == (0, expr.len())
}

/// The `FILTER (WHERE …)` right after a call ending at `end`: its condition
/// text and where the clause ends.
pub(crate) fn trailing_filter(expr: &str, end: usize) -> Option<(&str, usize)> {
    let rest = &expr[end..];
    let after_space = rest.trim_start();
    let head = after_space.get(..6)?;
    if !head.eq_ignore_ascii_case("FILTER") {
        return None;
    }
    let past_word = &after_space[6..];
    let open_rel = past_word.len() - past_word.trim_start().len();
    if !past_word[open_rel..].starts_with('(') {
        return None;
    }
    let open = expr.len() - past_word.len() + open_rel;
    let close = matching_paren_at(expr, open)?;
    let inside = expr[open + 1..close].trim();
    let condition = leading_word(inside, "WHERE")?;
    Some((condition, close + 1))
}

/// An aggregate's `FILTER (WHERE …)`, with the columns it reads.
fn aggregate_filter(
    text: &str,
    schema: &SmallVec<[SchemaField; 20]>,
) -> Result<crate::core::rql::aggregate::AggregateFilter, String> {
    let condition = crate::core::rql::expr::parse_cond(text, schema)?;
    // The condition's columns, plus their NULL companions: the fold has no
    // schema of its own to tell a NULL from a zero.
    let mut fields: Vec<SchemaField> = Vec::new();
    for field in crate::core::rql::expr::cond_columns(&condition) {
        if let Some(flag) = crate::core::rql::nullable::flag_field(&field.name, schema) {
            if !fields.iter().any(|f| f.name == flag.name) {
                fields.push(flag.clone());
            }
        }
        if !fields.iter().any(|f| f.name == field.name) {
            fields.push(field);
        }
    }
    Ok(crate::core::rql::aggregate::AggregateFilter { condition, schema: fields })
}

/// Byte ranges of every top-level aggregate call inside `expr`.
///
/// Nested aggregates are not looked for: SQL forbids them, and the outer call's
/// range already covers the text.
pub(crate) fn find_aggregate_calls(expr: &str) -> Vec<(usize, usize)> {
    let bytes = expr.as_bytes();
    let mut out = Vec::new();
    let mut i = 0usize;
    let mut in_quote = false;
    while i < bytes.len() {
        let c = bytes[i] as char;
        if in_quote {
            if c == '\'' {
                in_quote = false;
            }
            i += 1;
            continue;
        }
        if c == '\'' {
            in_quote = true;
            i += 1;
            continue;
        }
        if c.is_ascii_alphabetic() || c == '_' {
            let start = i;
            while i < bytes.len()
                && ((bytes[i] as char).is_ascii_alphanumeric() || bytes[i] == b'_')
            {
                i += 1;
            }
            let word = &expr[start..i];
            // The call's parenthesis may be separated by spaces: `MAX (x)`.
            let mut j = i;
            while j < bytes.len() && (bytes[j] as char).is_ascii_whitespace() {
                j += 1;
            }
            if j < bytes.len() && bytes[j] == b'(' && AggFunc::parse(word).is_some() {
                if let Some(close) = matching_paren_at(expr, j) {
                    out.push((start, close + 1));
                    i = close + 1;
                    continue;
                }
            }
            continue;
        }
        i += 1;
    }
    out
}

/// Index of the `)` closing the `(` at `open`.
fn matching_paren_at(text: &str, open: usize) -> Option<usize> {
    let bytes = text.as_bytes();
    let mut depth = 0i32;
    let mut in_quote = false;
    for i in open..bytes.len() {
        let c = bytes[i] as char;
        if in_quote {
            if c == '\'' {
                in_quote = false;
            }
            continue;
        }
        match c {
            '\'' => in_quote = true,
            '(' => depth += 1,
            ')' => {
                depth -= 1;
                if depth == 0 {
                    return Some(i);
                }
            }
            _ => {}
        }
    }
    None
}

/// The fields an expression reads, with their NULL companions — the schema a
/// computed grouping key's evaluation sees. Built the same way as an
/// [`crate::core::rql::aggregate::AggregateFilter`]'s, for the same reason:
/// the fold has no schema of its own to tell a NULL from a zero.
fn expr_reads(
    expr: &crate::core::rql::expr::Expr,
    schema: &smallvec::SmallVec<[SchemaField; 20]>,
) -> Vec<SchemaField> {
    let mut fields: Vec<SchemaField> = Vec::new();
    for field in crate::core::rql::expr::columns_of(expr) {
        if let Some(flag) = crate::core::rql::nullable::flag_field(&field.name, schema) {
            if !fields.iter().any(|f| f.name == flag.name) {
                fields.push(flag.clone());
            }
        }
        if !fields.iter().any(|f| f.name == field.name) {
            fields.push(field);
        }
    }
    fields
}

fn parse_select_items(
    columns_part: &str,
    schema: &SmallVec<[SchemaField; 20]>,
) -> Result<Vec<SelectItem>, String> {
    if columns_part.trim() == "*" {
        // Nullability companions are the engine's, not the client's.
        return Ok(crate::core::rql::nullable::visible_fields(schema)
            .into_iter()
            .map(|f| SelectItem::Column {
                label: f.name.clone(),
                field: f,
            })
            .collect());
    }

    let mut out = Vec::new();
    for raw in split_select_items(columns_part) {
        // `pg_column_size(t)` names the whole row. A row here is a fixed-width
        // record, so its stored width is the sum of the schema's field widths —
        // exact, and knowable without reading anything. `SUM(pg_column_size(t))`
        // is therefore that width times the number of rows, which the ordinary
        // aggregate path can answer.
        let rewritten_size = rewrite_row_size(raw.trim(), schema);
        // `::double precision` is `::float8`: as two words the second was
        // read as an alias, and the cast then named a type PostgreSQL does
        // not have (`double` alone).
        let rewritten_size = double_precision_casts(&rewritten_size);
        let raw = rewritten_size.as_str();
        let item = raw.trim();
        if item.is_empty() {
            continue;
        }
        // `*` or `t.*` beside other items: every column, where it stands.
        // Alone it was read above; in a list it was "Column 't.*' not found
        // in schema", though a join's list took it.
        let star_of_one_relation = item.strip_suffix(".*").is_some_and(|qualifier| {
            let name = qualifier.trim_matches('"');
            !name.is_empty() && !name.contains(['.', '(', ' ', '"'])
        });
        if item == "*" || star_of_one_relation {
            out.extend(
                crate::core::rql::nullable::visible_fields(schema)
                    .into_iter()
                    .map(|f| SelectItem::Column { label: f.name.clone(), field: f }),
            );
            continue;
        }
        // `COUNT(*) FILTER (WHERE …)` is peeled off the item *before* anything
        // reads it as a call, because the cast that usually follows —
        // `COUNT(*) FILTER (…)::bigint` — otherwise sends the item down the
        // wrapped-aggregate path, which substituted the call and left the
        // clause behind as `__agg_0 FILTER (WHERE …)`: neither a column nor a
        // value.
        let (item_owned, filter_text) = split_aggregate_filter(item);
        // A cast around a filtered aggregate — `COUNT(*) FILTER (…)::bigint`,
        // `(AVG(x) FILTER (…))::float8` — is an expression around the call,
        // and the computed path below applies it, the FILTER staying with its
        // call. It was dropped as a no-op, which it is not once the argument
        // is a numeric (`EXTRACT(EPOCH …)`): the item answered a numeric where
        // the client asked for, and decodes, a double.
        // Only a FILTER on the item's one aggregate is the item's. Inside an
        // expression — `COUNT(*) FILTER (WHERE x) * 100.0 / COUNT(*)` — it
        // belongs to its own call, which the computed path reads; peeled here
        // it was applied to nothing, and the ratio answered 100.
        let (item_owned, filter_text) = match &item_owned {
            Some(text) if !is_one_aggregate_call(split_alias(text).0) => (None, None),
            _ => (item_owned, filter_text),
        };
        let item = item_owned.as_deref().unwrap_or(item);

        // `SELECT ALL a` is `SELECT a`: the default spelled out, which
        // belongs to the statement and not to its first item ("Column 'ALL
        // a' not found").
        let item = match item.get(..4) {
            Some(head) if head.eq_ignore_ascii_case("ALL ") && out.is_empty() => item[4..].trim_start(),
            _ => item,
        };
        let upper = item.to_ascii_uppercase();
        if upper.starts_with("DISTINCT ") || upper == "DISTINCT" {
            if starts_with_distinct_on(item["DISTINCT".len()..].trim_start()) {
                return Err("SELECT DISTINCT ON is not supported yet".to_string());
            }
            return Err("SELECT DISTINCT is not supported yet".to_string());
        }

        // `lag(n) OVER (ORDER BY id) IS NULL`: a condition around the call.
        let null_test = null_test_item(item);
        if let Some((test, alias)) = &null_test
            && !crate::core::rql::window::window_calls(test).is_empty()
            && let Some(outcome) = crate::core::rql::window::parse_around(test, alias.clone(), schema)
        {
            let spec = outcome?;
            out.push(SelectItem::Window {
                db_type: spec.result_type(),
                label: spec.label.clone(),
                spec,
            });
            continue;
        }

        // `x IS [NOT] NULL` is a boolean. The alias split below read the `IS`
        // as an alias, so `doc->>'a' IS NULL` came back as the extracted text
        // in a column named `IS`. It is answered as the CASE it means, by the
        // expression evaluator, which reads a path's NULL as PostgreSQL does.
        // Over an aggregate (`sum(v) IS NULL`) the computed path reads it.
        if let Some((test, alias)) = null_test.filter(|(test, _)| find_aggregate_calls(test).is_empty()) {
            // `a = 1 AND b IS NULL` can be NULL, which the CASE is not.
            let joined = if crate::core::rql::expr::joins_conditions(&test) {
                crate::core::rql::join::comparison_value(&test, schema)?
            } else {
                None
            };
            let parsed = match joined {
                Some(parsed) => parsed,
                None => crate::core::rql::expr::parse(
                    &format!("CASE WHEN {} THEN TRUE ELSE FALSE END", test),
                    schema,
                )?,
            };
            out.push(SelectItem::RowExpr {
                db_type: crate::core::rql::expr::static_type(&parsed),
                expr: parsed,
                label: alias.unwrap_or_else(|| "?column?".to_string()),
            });
            continue;
        }

        // Split off a trailing alias. Only a bare `name` or `AS name` after the
        // expression counts, and the expression may itself contain spaces
        // inside its parentheses.
        let (expr, alias) = split_alias(item);

        let aggregate_filter = match &filter_text {
            None => None,
            Some(text) => Some(aggregate_filter(text, schema)?),
        };

        // A window function looks like a call but is neither an aggregate nor a
        // scalar: it keeps every row and adds a column computed from the rows
        // around it.
        // An expression around one window call — `revenue - LAG(revenue)
        // OVER (…)` — before the plain reading, which took the text before
        // the first `(` as the function's name ("function 'revenue - LAG'").
        if let Some(outcome) = crate::core::rql::window::parse_around(expr, alias.clone(), schema)
            .or_else(|| crate::core::rql::window::parse(item, schema))
        {
            let spec = outcome?;
            out.push(SelectItem::Window {
                db_type: spec.result_type(),
                label: spec.label.clone(),
                spec,
            });
            continue;
        }

        // Tried before the constant test below: that test reads a leading
        // quote as the whole item, so an expression *beginning* with a literal
        // was truncated to it.
        if crate::core::rql::expr::needs_evaluation(expr) || looks_like_row_expression(expr) {
            match crate::core::rql::expr::parse(expr, schema) {
                Ok(parsed) => {
                    let db_type = crate::core::rql::expr::static_type(&parsed);
                    out.push(SelectItem::RowExpr {
                        expr: parsed,
                        db_type,
                        label: alias.clone().unwrap_or_else(|| crate::core::rql::join::pg_column_name(expr)),
                    });
                    continue;
                }
                // A type error is the statement's answer; falling through
                // would report the item as an unsupported construct instead.
                Err(e) if e.ends_with(" cannot be matched") || e.contains(" could not convert type ") => return Err(e),
                // A cast to a type name PostgreSQL does not have (42704).
                Err(e) if e.starts_with("type \"") && e.ends_with("\" does not exist") => return Err(e),
                // No overload for the arguments' types (42883), and what a
                // known function refuses: falling through reported the
                // function itself as unknown.
                Err(e) if e.starts_with("function ") && e.ends_with(") does not exist") => return Err(e),
                Err(e) if e.starts_with("round ") => return Err(e),
                // A literal that is no value of the type it is read as.
                Err(e) if crate::core::rql::expr::is_input_error(&e) => return Err(e),
                Err(_) => {}
            }
        }

        // A comparison is a boolean value — `n > 1`, `a = b` — which the
        // expression grammar does not read. Before the constant test, which
        // takes `'a' = 'b'` for one string literal.
        // A comparison with no operator for its types (`t = '1'::float8`) is
        // PostgreSQL's 42883, not an unknown column.
        if expr.contains(['=', '<', '>']) {
            if let Err(e) = crate::core::rql::expr::parse_condition(expr, schema) {
                if e.starts_with("operator does not exist") {
                    return Err(e);
                }
            }
        }
        if let Some(parsed) = crate::core::rql::join::comparison_value(expr, schema)? {
            out.push(SelectItem::RowExpr {
                db_type: crate::core::rql::expr::static_type(&parsed),
                expr: parsed,
                label: alias.unwrap_or_else(|| crate::core::rql::join::pg_column_name(expr)),
            });
            continue;
        }

        // A constant reads no column: `SELECT 1`, or whatever a scalar
        // subquery was replaced with.
        if let Some((bytes, db_type)) = parse_constant(expr) {
            out.push(SelectItem::Literal {
                bytes,
                db_type,
                label: alias.unwrap_or_else(|| crate::core::rql::join::pg_column_name(expr)),
            });
            continue;
        }

        // An expression *over* aggregates — `COALESCE(MAX(x), 0) + 1` — is
        // neither a plain aggregate call nor a plain column. It is recognised
        // before the single-call path below, which would otherwise read
        // `COALESCE` as an unsupported aggregate function and refuse.
        //
        // A bare `MAX(x)` is deliberately left to that path: it needs no
        // expression machinery, and routing it here would change the output
        // type of every existing aggregate query.
        if let Some(computed) = parse_computed_item(expr, schema, alias.as_deref())? {
            out.push(computed);
            continue;
        }

        // An expression over the row's own columns — `a + b`, `COALESCE(a, 0)`.
        // Tried before the bare-column path below, which would otherwise report
        // the whole expression as a missing column name.
        if crate::core::rql::expr::needs_evaluation(expr)
            || crate::core::rql::lexer_query::looks_like_row_expression(expr)
        {
            match crate::core::rql::expr::parse(expr, schema) {
                Ok(parsed) => {
                    let db_type = crate::core::rql::expr::static_type(&parsed);
                    out.push(SelectItem::RowExpr {
                        expr: parsed,
                        db_type,
                        label: alias.unwrap_or_else(|| crate::core::rql::join::pg_column_name(expr)),
                    });
                    continue;
                }
                // A call to a function the evaluator knows, which it could
                // not read: its reason is the statement's answer. Falling
                // through, the path below reported the function itself as
                // unknown — `ROUND(STDDEV(x), 2)` blamed ROUND, and
                // `EXTRACT(DOW FROM ts)` blamed EXTRACT. Aggregates were
                // tried above.
                Err(e) => {
                    // A constant that is not a value of the type it meets
                    // (`CASE WHEN n = 'q'`): PostgreSQL's 22P02, not CASE.
                    if crate::core::rql::expr::is_input_error(&e) {
                        return Err(e);
                    }
                    // A path operator on a column holding no document
                    // (`text -> unknown`): read on, the item was reported
                    // as a missing column named after the whole path.
                    if e.starts_with("operator does not exist") {
                        return Err(e);
                    }
                    if let Some(open) = expr.find('(') {
                        let head = expr[..open].trim().to_ascii_uppercase();
                        let known = crate::core::rql::expr::is_function(&head)
                            || matches!(head.as_str(), "EXTRACT" | "CAST");
                        if known && AggFunc::parse(&head).is_none() {
                            return Err(e);
                        }
                    }
                }
            }
        }

        // A condition as a value (`s ~ '^H'`, `id > 1 AND ok`): the
        // expression grammar has no boolean of its own outside CASE, so it is
        // read as the CASE that is its value, NULL where it is unknown, as
        // PostgreSQL's boolean is. Not over an aggregate: those take the
        // computed path above.
        if find_aggregate_calls(expr).is_empty() {
            let condition = crate::core::rql::pg_functions::regex_operator_as_call(expr).unwrap_or_else(|| expr.to_string());
            let as_value = format!("CASE WHEN {condition} THEN true WHEN NOT ({condition}) THEN false END");
            if crate::core::rql::expr::parse(expr, schema).is_err() {
                if let Ok(parsed) = crate::core::rql::expr::parse(&as_value, schema) {
                    out.push(SelectItem::RowExpr {
                        expr: parsed,
                        db_type: crate::core::db_type::DbType::BOOL,
                        label: alias.unwrap_or_else(|| crate::core::rql::join::pg_column_name(expr)),
                    });
                    continue;
                }
            }
        }

        if let Some(open) = expr.find('(') {
            let func_name = expr[..open].trim();

            // A nullary scalar function occupies an output slot and reads no
            // column, like a constant — but is evaluated per row, so it cannot
            // be folded into one.
            if let Some((scalar, db_type)) =
                crate::core::rql::aggregate::ScalarFunc::parse(func_name)
            {
                let close = expr
                    .rfind(')')
                    .ok_or_else(|| format!("unterminated function call in '{}'", item))?;
                if !expr[open + 1..close].trim().is_empty() {
                    return Err(format!("{}() takes no arguments", func_name));
                }
                out.push(SelectItem::Scalar {
                    func: scalar,
                    db_type,
                    label: alias.unwrap_or_else(|| func_name.to_ascii_lowercase()),
                });
                continue;
            }

            let Some(func) = AggFunc::parse(func_name) else {
                return Err(format!("function '{}' is not supported yet", func_name));
            };
            let close = expr
                .rfind(')')
                .ok_or_else(|| format!("unterminated function call in '{}'", item))?;
            let arg_text = expr[open + 1..close].trim();
            // `COUNT(DISTINCT x)` counts each value once; `ALL` is the default
            // spelled out. Read as part of the argument, DISTINCT became a
            // column named `DISTINCT x` and the statement a 42601.
            let (distinct, arg_text) = match leading_word(arg_text, "DISTINCT") {
                Some(rest) => (true, rest),
                None => (false, leading_word(arg_text, "ALL").unwrap_or(arg_text)),
            };
            // `string_agg(s, ',' ORDER BY s)`: a second argument and an
            // ORDER BY inside the call.
            let (arg_text, second, order) = crate::core::rql::aggregate::split_call_arguments(arg_text)?;
            if distinct && arg_text == "*" {
                return Err(format!("{}(DISTINCT *) is not valid", func_name.to_uppercase()));
            }

            let (arg, argument_expression) = if arg_text == "*" {
                if func != AggFunc::Count {
                    return Err(format!("{}(*) is not valid", func_name.to_uppercase()));
                }
                (None, None)
            } else {
                let (field, computed) = aggregate_argument(arg_text, schema)?;
                (Some(field), computed)
            };

            func.check_argument_as_written(arg.as_ref(), arg_text)?;
            let call = crate::core::rql::aggregate::build_call(func, arg_text, second, order, distinct, &mut |key| {
                aggregate_order_key(key, schema)
            })?;
            out.push(SelectItem::Aggregate {
                func,
                arg,
                label: alias.unwrap_or_else(|| func.name().to_string()),
                filter: aggregate_filter,
                arg_expr: argument_expression,
                distinct,
                call,
            });
            continue;
        }

        // Say what is actually unsupported. A select item the resolver cannot
        // read is not automatically a missing column, and reporting it as one
        // sends the reader to check a schema that is fine — the same misleading
        // shape as an unsupported statement reported as "schema mismatch".
        // The whole item, not the alias-stripped `expr`: alias detection splits
        // on whitespace, so `CASE WHEN … END` arrives here as `expr = "CASE"`
        // with the rest read as an alias. Checking `expr` would miss every
        // multi-word construct — which is most of them.
        if let Some(reason) = unsupported_expression(item) {
            return Err(reason);
        }

        let name = column_name(expr);
        // The name that is missing, not the item with its alias: `nope AS
        // "Nope"` was reported as column 'nope AS "Nope"', which no client
        // reads as a name, and which pgwire then sent as a syntax error
        // (42601) rather than an undefined column (42703). Only a single
        // name is reported bare; anything else stays whole, as text the
        // parser could not read.
        let missing = if alias.is_some() && is_one_name(expr) { expr } else { item };
        // A table's row version is read by name where `xmin` is
        // (`row_version`), a correlated read's key among them.
        if crate::core::rql::nullable::is_hidden(name) && name != crate::core::rql::row_version::COLUMN {
            return Err(format!("Column '{}' not found in schema", missing));
        }
        let field = schema
            .iter()
            .find(|f| f.name.eq_ignore_ascii_case(name) && !f.is_deleted)
            .ok_or_else(|| format!("Column '{}' not found in schema", missing))?;
        out.push(SelectItem::Column {
            label: alias.unwrap_or_else(|| field.name.clone()),
            field: field.clone(),
        });
    }

    if out.is_empty() {
        return Err("SELECT list is empty".to_string());
    }
    Ok(out)
}

/// Separates a select item from its output name.
/// Offset just past a multi-word clause keyword found at `at`.
///
/// The words may be separated by any whitespace, so the end cannot be computed
/// from their lengths alone: `ORDER BY` and `ORDER\n  BY` are the same clause
/// and end at different offsets.
fn after_phrase(sql: &str, at: usize, words: &[&str]) -> usize {
    let mut cursor = at;
    for word in words {
        let rest = &sql[cursor..];
        let trimmed = rest.trim_start();
        cursor += rest.len() - trimmed.len() + word.len();
    }
    cursor
}

/// Rewrites `pg_column_size(<relation>)` into the row's stored width.
///
/// Only the whole-row form is rewritten: `pg_column_size(<column>)` names a
/// value and is left for the expression evaluator, which can measure it.
fn rewrite_row_size(item: &str, schema: &SmallVec<[SchemaField; 20]>) -> String {
    const FUNC: &str = "pg_column_size";
    let lower = item.to_ascii_lowercase();
    let Some(at) = lower.find(FUNC) else {
        return item.to_string();
    };
    let after = &item[at + FUNC.len()..];
    let Some(open) = after.find('(') else {
        return item.to_string();
    };
    if !after[..open].trim().is_empty() {
        return item.to_string();
    }
    let Some(close) = after[open..].find(')').map(|c| open + c) else {
        return item.to_string();
    };
    let arg = after[open + 1..close].trim().trim_matches('"');
    let bare = arg.rsplit('.').next().unwrap_or(arg);

    // A real column: the evaluator measures the value itself.
    if schema.iter().any(|f| f.name.eq_ignore_ascii_case(bare)) {
        return item.to_string();
    }

    let width: u64 = schema
        .iter()
        .filter(|f| !f.is_deleted && !crate::core::rql::nullable::is_hidden(&f.name))
        .map(|f| f.size as u64)
        .sum();

    let before = &item[..at];
    let rest = &after[close + 1..];

    // `SUM(<width>)` over rows is `COUNT(*) * <width>`, which the aggregate
    // path can answer without an aggregate over an expression.
    let trimmed_before = before.trim_end();
    if trimmed_before.to_ascii_uppercase().ends_with("SUM(") {
        let head = &trimmed_before[..trimmed_before.len() - "SUM(".len()];
        let tail = rest.strip_prefix(')').unwrap_or(rest);
        return format!("{}COUNT(*) * {}{}", head, width, tail);
    }
    format!("{}{}{}", before, width, rest)
}

/// Whether an item looks like an expression rather than a column name.
///
/// `needs_evaluation` only recognises calls and casts, so a bare `a + b` needs
/// its own test: an operator at the top level is one.
pub(crate) fn looks_like_row_expression(text: &str) -> bool {
    if crate::core::rql::expr::is_one_literal(text.trim()) {
        return false;
    }
    // A bitwise operator, `flags & 1`, `~flags`, `1 << n`: read whole by the
    // expression parser (`expr::top_level_bitwise`), which tells them from
    // the operators they are part of. Taken for a column name before.
    if crate::core::rql::expr::top_level_bitwise(text.trim()).is_some()
        || crate::core::rql::expr::top_level_structural(text.trim()).is_some()
        || text.trim_start().strip_prefix('~').is_some_and(|r| !r.starts_with(['*', '~', '=']) && !r.trim().is_empty())
    {
        return true;
    }
    // A leading minus on anything but a number is unary negation — `-n`,
    // `-(a + b)` — which no operator test below can see, since nothing
    // precedes it. It was handed to the column resolver as the name `-n`.
    // So is a leading plus, and a sign with a blank after it (`- 5`).
    if let Some(rest) = text.trim_start().strip_prefix(['-', '+']) {
        let bare = rest.trim();
        if !bare.is_empty() && (bare.parse::<f64>().is_err() || rest.starts_with(|c: char| c.is_ascii_whitespace())) {
            return true;
        }
    }
    let bytes = text.as_bytes();
    let mut depth = 0i32;
    let mut quote: Option<u8> = None;
    for (i, b) in bytes.iter().enumerate() {
        match quote {
            Some(q) => {
                if *b == q {
                    quote = None;
                }
            }
            None => match b {
                b'\'' | b'"' => quote = Some(*b),
                b'(' => depth += 1,
                b')' => depth -= 1,
                b'+' | b'*' | b'/' | b'%' | b'^' if depth == 0 && i > 0 => return true,
                // A `::` cast does too, and it is the only marker for one on a
                // parenthesised operand: `(id + 1)::bigint` hides its `+` at
                // depth 1, so without this the item was routed to the column
                // resolver and came back as "function '' is not supported yet".
                b':' if depth == 0 && bytes.get(i + 1) == Some(&b':') => return true,
                // `||` makes the item an expression as surely as `+` does.
                // Without this, `'utrn_' || replace(id, '-', '')` was taken for
                // the bare literal `'utrn_'` — every row answered with the
                // prefix and the rest of the expression silently discarded.
                b'|' if depth == 0 && bytes.get(i + 1) == Some(&b'|') => return true,
                // A `-` only counts when something can precede it, so a
                // negative literal is not mistaken for a subtraction.
                b'-' if depth == 0 && i > 0 => {
                    let prev = bytes[..i]
                        .iter()
                        .rposition(|c| !c.is_ascii_whitespace())
                        .map(|j| bytes[j]);
                    if matches!(prev, Some(c) if c.is_ascii_alphanumeric() || c == b'_' || c == b')' || c == b'"' || c == b'\'')
                    {
                        return true;
                    }
                }
                _ => {}
            },
        }
    }
    false
}

/// Whether `text` could name a column: a SQL identifier, not an operator or a
/// number.
fn is_identifier(text: &str) -> bool {
    let mut chars = text.chars();
    match chars.next() {
        Some(c) if c.is_ascii_alphabetic() || c == '_' => {}
        _ => return false,
    }
    chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// Whether `word`, unquoted, is an SQL operator spelled as a word. Such a word
/// after an operand continues the expression, so it can never be an alias:
/// `a.n BETWEEN 2 AND 4` read as the column `a.n` aliased `BETWEEN` answered
/// every row with the integer. Quoted, it is a name like any other.
fn is_operator_keyword(word: &str) -> bool {
    const KEYWORDS: [&str; 12] = [
        "LIKE", "ILIKE", "AND", "OR", "BETWEEN", "IS", "IN", "NOT", "SIMILAR", "ISNULL",
        "NOTNULL", "COLLATE",
    ];
    KEYWORDS.iter().any(|k| word.eq_ignore_ascii_case(k))
}

/// The alias written in `rest`, the text after an item's expression: nothing,
/// `AS name`, or one bare name. `Err` when `rest` is anything else, which
/// means the expression did not end where the caller cut it and the item has
/// to be read whole.
pub(crate) fn trailing_alias(rest: &str) -> Result<Option<String>, ()> {
    // A quoted alias holding spaces (`AS "ROW_NUMBER() OVER (ORDER BY v)"`,
    // the MySQL front end's name for an item by its text): one name.
    let trimmed = rest.trim();
    let quoted = match trimmed.get(..2) {
        Some(w) if w.eq_ignore_ascii_case("AS") && trimmed[2..].starts_with(char::is_whitespace) => trimmed[2..].trim_start(),
        _ => trimmed,
    };
    if quoted.len() >= 2
        && quoted.starts_with('"')
        && crate::core::sql_scan::quoted_end(quoted.as_bytes(), 0, b'"') == quoted.len()
    {
        return Ok(Some(quoted[1..quoted.len() - 1].replace("\"\"", "\"")));
    }
    let words: Vec<&str> = rest.split_whitespace().collect();
    match words.as_slice() {
        [] => Ok(None),
        [as_kw, name] if as_kw.eq_ignore_ascii_case("AS") => Ok(Some(name.trim_matches('"').to_string())),
        // Only a name can be an alias. An operator or a number is part of the
        // expression, so `a + 1` must not come back as the column `a`
        // aliased `+`, nor `s LIKE 'x%'` as `s` aliased `LIKE`.
        [name] if is_identifier(name.trim_matches('"')) && !is_operator_keyword(name) => {
            Ok(Some(name.trim_matches('"').to_string()))
        }
        _ => Err(()),
    }
}

/// `::int total` after a literal: how long the cast is, and the alias past
/// it. `None` when the last word is the type's own (`::double precision`,
/// `::timestamp with time zone`) or there is more than a cast there.
/// `SELECT '12'::int b` was a cast to a type named "int b".
fn alias_after_cast(rest: &str) -> Option<(usize, String)> {
    let trimmed = rest.trim();
    let cast = trimmed.strip_prefix("::")?;
    let at = match cast.strip_suffix('"') {
        // `"a b"`: a name in quotes from its opening one on.
        Some(quoted) => quoted.rfind('"')?,
        // `int[]a`: the brackets end the type, with or without a space.
        None => cast.rfind(|c: char| c.is_whitespace() || c == ']').map(|at| if cast[at..].starts_with(']') { at + 1 } else { at })?,
    };
    let (ty, word) = (cast[..at].trim_end(), cast[at..].trim_start());
    let alias = trailing_alias(word).ok()??;
    let known = |ty: &str| {
        let element = crate::core::rql::type_modifier::array_base(ty).unwrap_or(ty);
        // The type is read up to its `(p, s)`, which only a zone may follow.
        let past = element.rsplit_once(')').map_or("", |(_, past)| past.trim());
        (past.is_empty() || ["with time zone", "without time zone"].iter().any(|z| past.eq_ignore_ascii_case(z)))
            && crate::core::rql::expr::db_type_of_cast(element).is_some()
    };
    if known(cast) || !known(ty) {
        return None;
    }
    let lead = rest.len() - rest.trim_start().len();
    Some((lead + "::".len() + ty.len(), alias))
}

/// Offset of a top-level ` AS ` in `item`, ignoring quotes and parentheses.
fn find_top_level_as(item: &str) -> Option<usize> {
    let bytes = item.as_bytes();
    let mut depth = 0i32;
    let mut quote: Option<u8> = None;
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        match quote {
            Some(q) => {
                if b == q {
                    quote = None;
                }
            }
            None => match b {
                b'\'' | b'"' => quote = Some(b),
                b'(' => depth += 1,
                b')' => depth -= 1,
                b'A' | b'a' if depth == 0 => {
                    let is_word =
                        i + 2 <= bytes.len() && (bytes[i + 1] == b'S' || bytes[i + 1] == b's');
                    let before_ok = i > 0 && bytes[i - 1].is_ascii_whitespace();
                    let after_ok = i + 2 >= bytes.len() || bytes[i + 2].is_ascii_whitespace();
                    if is_word && before_ok && after_ok {
                        return Some(i);
                    }
                }
                _ => {}
            },
        }
        i += 1;
    }
    None
}

/// A select item `<expr> IS [NOT] NULL [[AS] alias]`, as the test's text and
/// the alias, or `None` when the item is not that shape. A `CASE` block holds
/// its own `IS` and is left to the expression parser.
pub(crate) fn null_test_item(item: &str) -> Option<(String, Option<String>)> {
    if item.trim_start().to_ascii_uppercase().starts_with("CASE") {
        return None;
    }
    let at = crate::core::rql::join::find_keyword(item, "IS", 0)?;
    let operand = item[..at].trim();
    if operand.is_empty() {
        return None;
    }
    let words: Vec<&str> = item[at + 2..].split_whitespace().collect();
    let test_len = match words.as_slice() {
        [null, ..] if null.eq_ignore_ascii_case("NULL") => 1,
        [not, null, ..] if not.eq_ignore_ascii_case("NOT") && null.eq_ignore_ascii_case("NULL") => 2,
        _ => return None,
    };
    let alias = match &words[test_len..] {
        [] => None,
        [as_kw, name] if as_kw.eq_ignore_ascii_case("AS") => Some(name.trim_matches('"').to_string()),
        [name] if is_identifier(name.trim_matches('"')) => Some(name.trim_matches('"').to_string()),
        _ => return None,
    };
    Some((format!("{} IS {}", operand, words[..test_len].join(" ")), alias))
}

/// `text` with each `::double precision` cast written `::float8`, outside
/// quotes; any other text unchanged (and not copied when there is none).
fn double_precision_casts(text: &str) -> String {
    if !text.to_ascii_lowercase().contains("precision") {
        return text.to_string();
    }
    let bytes = text.as_bytes();
    let mut out = String::with_capacity(text.len());
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == b'\'' {
            let end = crate::core::sql_scan::quoted_end(bytes, i, b'\'');
            out.push_str(&text[i..end]);
            i = end;
            continue;
        }
        if text[i..].starts_with("::") {
            let rest = &text[i + 2..];
            let lead = rest.len() - rest.trim_start().len();
            let after = &rest[lead..];
            if after.get(..6).is_some_and(|w| w.eq_ignore_ascii_case("double")) {
                let tail = &after[6..];
                let gap = tail.len() - tail.trim_start().len();
                let word = &tail[gap..];
                if gap > 0
                    && word.get(..9).is_some_and(|w| w.eq_ignore_ascii_case("precision"))
                    && !word[9..].starts_with(|c: char| c.is_ascii_alphanumeric() || c == '_')
                {
                    out.push_str("::float8");
                    i += 2 + lead + 6 + gap + 9;
                    continue;
                }
            }
        }
        let ch = text[i..].chars().next().expect("in bounds");
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

/// `sql`, a `SELECT DISTINCT` with no `GROUP BY`, as the grouping by its
/// select items it means: `DISTINCT` dropped and `GROUP BY` each item that
/// reads anything (a constant is one value for every row and groups
/// nothing). `None` for a `*`, a window, a set operation, or no key.
/// `clauses` are the positions in the text after `FROM` of `ORDER BY`,
/// `LIMIT`, `OFFSET` and a set operator.
fn distinct_as_grouping(sql: &str, select_end: usize, from_start: usize, clauses: [Option<usize>; 4]) -> Option<String> {
    let [order_pos, limit_pos, offset_pos, union_pos] = clauses;
    if union_pos.is_some() {
        return None;
    }
    let list = leading_word(sql[select_end..from_start].trim(), "DISTINCT")?.trim();
    let mut keys: Vec<&str> = Vec::new();
    for item in crate::core::sql_scan::split_top_level(list, b',') {
        let (expr, _) = split_alias(item.trim());
        let expr = expr.trim();
        if expr == "*" || expr.ends_with(".*") || crate::core::rql::join::find_keyword(expr, "OVER", 0).is_some() {
            return None;
        }
        let mut bare = String::with_capacity(expr.len());
        let mut quoted = false;
        for c in expr.chars() {
            match c {
                '\'' => quoted = !quoted,
                _ if !quoted => bare.push(c),
                _ => {}
            }
        }
        let constant = !bare.split(|c: char| !(c.is_ascii_alphanumeric() || c == '_' || c == '"')).any(|w| {
            w.chars().next().is_some_and(|c| c.is_ascii_alphabetic() || c == '_' || c == '"')
                && !matches!(w.to_ascii_uppercase().as_str(), "NULL" | "TRUE" | "FALSE")
        });
        if !constant {
            keys.push(expr);
        }
    }
    if keys.is_empty() {
        return None;
    }
    let after_from = &sql[from_start + "FROM".len()..];
    let at = [order_pos, limit_pos, offset_pos].into_iter().flatten().min().unwrap_or(after_from.len());
    Some(format!(
        "{} {} FROM{} GROUP BY {} {}",
        &sql[..select_end],
        list,
        after_from[..at].trim_end(),
        keys.join(", "),
        &after_from[at..]
    )
    .trim_end()
    .to_string())
}

/// Whether `item` ends in a cast to a type of two words, `x::double
/// precision` or `x::character varying`: the last is no alias.
pub(crate) fn ends_in_two_word_type(item: &str) -> bool {
    let t = item.trim_end();
    let before = |word: &str| {
        let at = t.len().checked_sub(word.len())?;
        let head = t.get(..at)?;
        (t[at..].eq_ignore_ascii_case(word) && head.ends_with(|c: char| c.is_whitespace())).then(|| head.trim_end())
    };
    let cast_to = |head: &str, word: &str| {
        head.len().checked_sub(word.len()).is_some_and(|at| {
            head.get(at..).is_some_and(|w| w.eq_ignore_ascii_case(word)) && head[..at].trim_end().ends_with("::")
        })
    };
    if let Some(head) = before("precision") {
        return cast_to(head, "double");
    }
    before("varying").is_some_and(|head| ["character", "char", "bit"].iter().any(|word| cast_to(head, word)))
}

/// A select item as its expression and its alias.
pub(crate) fn split_alias(item: &str) -> (&str, Option<String>) {
    match split_written_alias(item) {
        (expr, None) => match name_after_an_expression(expr) {
            Some((expr, name)) => (expr, Some(name)),
            None => (expr, None),
        },
        split => split,
    }
}

/// `'x' || a v`, `n + n v`, `a = b "V x"`: an expression that ends in a name
/// or a constant, and after a blank a name, which is its alias. `None` where
/// the last word is the expression's own: after an operator or an operator
/// word, the end of a type's name, a word that is no alias without `AS`.
fn name_after_an_expression(item: &str) -> Option<(&str, String)> {
    let t = item.trim();
    // One word has no alias after it.
    let blank = t.bytes().rposition(|b| b.is_ascii_whitespace())?;
    let at = if t.ends_with('"') { t[..t.len() - 1].rfind('"')? } else { blank + 1 };
    let (before, name) = (t[..at].trim_end(), &t[at..]);
    if before.len() == at || before.is_empty() {
        return None;
    }
    let word = |b: u8| b.is_ascii_alphanumeric() || b == b'_' || b >= 0x80;
    let last = before.as_bytes()[before.len() - 1];
    if !word(last) && !matches!(last, b')' | b']' | b'\'' | b'"') {
        return None;
    }
    // A blank inside a string or a call's arguments separates nothing.
    if !crate::core::rql::expr::Nesting::of(t).top_level(at - 1) {
        return None;
    }
    // Words an operand follows.
    const BEFORE_AN_OPERAND: &[&str] = &[
        "ALL", "AND", "ANY", "AT", "BETWEEN", "BINARY", "CASE", "COLLATE", "DISTINCT", "DIV", "ELSE", "ESCAPE", "FROM", "ILIKE",
        "IN", "IS", "JSON", "LIKE", "MOD", "NOT", "OR", "OVER", "OVERLAPS", "REGEXP", "RLIKE", "SIMILAR", "SOME", "SYMMETRIC",
        "THEN", "TO", "WHEN", "XOR", "ZONE",
    ];
    let previous = &before[before.bytes().rposition(|b| !word(b)).map_or(0, |p| p + 1)..];
    if BEFORE_AN_OPERAND.iter().any(|k| previous.eq_ignore_ascii_case(k)) {
        return None;
    }
    // Two names after an operand are no alias.
    if name_after_an_expression(before).is_some() {
        return None;
    }
    if name.starts_with('"') {
        return (name.len() > 2).then(|| (before, name[1..name.len() - 1].to_string()));
    }
    // Words that end an expression, and those PostgreSQL takes as a label
    // only after `AS`.
    const NO_ALIAS: &[&str] = &[
        "ARRAY", "ASC", "CHAR", "CHARACTER", "DAY", "DESC", "END", "FALSE", "FILTER", "HOUR", "ISNULL", "LOCAL", "MINUTE",
        "MONTH", "NORMALIZED", "NOTNULL", "NULL", "OVER", "PRECISION", "SECOND", "TRUE", "UNKNOWN", "VARYING", "WITHIN", "YEAR",
        "ZONE",
    ];
    (is_identifier(name) && !is_operator_keyword(name) && !NO_ALIAS.iter().any(|k| name.eq_ignore_ascii_case(k)))
        .then(|| (before, name.to_string()))
}

/// [`split_alias`] of an item whose alias follows `AS`, a call, a constant or
/// one word.
fn split_written_alias(item: &str) -> (&str, Option<String>) {
    // An explicit `AS` is unambiguous wherever it appears, so it is honoured
    // before any heuristic. Without this, an expression carrying a top-level
    // operator after its parentheses — `COALESCE(MAX(x), 0) + 1 AS next` — fell
    // through to splitting the whole item on whitespace, which cut the
    // expression at its first space and left `COALESCE(MAX(x),` behind.
    if let Some(at) = find_top_level_as(item) {
        let expr = item[..at].trim_end();
        let alias = item[at + 2..].trim().trim_matches('"');
        if !expr.is_empty() && !alias.is_empty() {
            return (expr, Some(alias.to_string()));
        }
    }
    if ends_in_two_word_type(item) {
        return (item.trim(), None);
    }

    // A whole `CASE … END` block with no alias is one expression. Without an
    // `AS` it fell through to the whitespace split below, which took `CASE`
    // as the expression and `WHEN` as its alias, so the item was reported as
    // unsupported.
    {
        let t = item.trim();
        let upper = t.to_ascii_uppercase();
        // Whole words only: `case_id case_end` is a column and its alias.
        let starts = upper.starts_with("CASE")
            && upper[4..].starts_with(|c: char| c.is_ascii_whitespace());
        let ends = upper.ends_with("END")
            && upper[..upper.len() - 3].ends_with(|c: char| c.is_ascii_whitespace());
        if starts && ends {
            return (t, None);
        }
        // A block that does not end the item is followed by an alias or by
        // more of the expression: `CASE … END label`, `CASE … END || n`,
        // `CASE … END * 2 + 1`. The whitespace split below took `CASE` for
        // the expression and `WHEN` for its alias in every one of them.
        if starts {
            if let Some(end) = crate::core::rql::expr::case_block_end(t) {
                let rest = t[end..].trim();
                let mut words = rest.split_whitespace();
                let alias = match (words.next(), words.next(), words.next()) {
                    (Some(a), Some(name), None) if a.eq_ignore_ascii_case("AS") => Some(name),
                    (Some(name), None, None) => Some(name),
                    _ => None,
                };
                if let Some(name) = alias.filter(|n| is_identifier(n.trim_matches('"'))) {
                    return (&t[..end], Some(name.trim_matches('"').to_string()));
                }
                return (t, None);
            }
        }
    }

    // A quoted string literal is a single token however many spaces it holds.
    // Splitting on whitespace turned `'Zapier Integration'` into the expression
    // `'Zapier` plus an alias `Integration'`, so the item no longer looked like
    // a constant and came back as "column ''Zapier Integration'' not found in
    // schema" — a message naming the literal it had just mis-split.
    let trimmed = item.trim_start();
    if trimmed.starts_with('\'') {
        let offset = item.len() - trimmed.len();
        let bytes = trimmed.as_bytes();
        let mut i = 1usize;
        while i < bytes.len() {
            if bytes[i] == b'\'' {
                // `''` is an escaped quote, not the end of the literal.
                if bytes.get(i + 1) == Some(&b'\'') {
                    i += 2;
                    continue;
                }
                break;
            }
            i += 1;
        }
        if i < bytes.len() {
            let end = offset + i + 1;
            let expr = &item[..end];
            // Only a name can follow a literal as its alias. An operator means
            // the literal was the *start* of an expression: `'utrn_' ||
            // replace(id, '-', '')` was read as the literal `'utrn_'` aliased
            // `||`, so every row answered with the prefix and the rest was
            // silently discarded.
            return match trailing_alias(&item[end..]) {
                Ok(alias) => (expr, alias),
                Err(()) => match alias_after_cast(&item[end..]) {
                    Some((cast, alias)) => (&item[..end + cast], Some(alias)),
                    None => (item.trim(), None),
                },
            };
        }
    }

    // Everything after the closing parenthesis, or the whole item when there is
    // none, is where an alias can appear.
    let tail_start = item.rfind(')').map(|i| i + 1).unwrap_or(0);
    let tail = &item[tail_start..];

    // Nothing after the last `)` means there is no alias, and the whole item is
    // the expression. Without this the fall-through below split the item on
    // whitespace, so `COALESCE(SUM(b), 0)` became the expression
    // `COALESCE(SUM(b),` with the alias `0)` — reported to the client as
    // `Column '0)' not found in schema`, naming a column nobody wrote.
    if tail_start > 0 && tail.trim().is_empty() {
        return (item.trim_end(), None);
    }

    // A tail beginning with `::` is a cast, not an alias — it belongs to the
    // expression. Without this `COALESCE(x, 0)::bigint` came back as the
    // expression `COALESCE(x, 0)` aliased `::bigint`: the cast was silently
    // discarded and the column went out labelled with it.
    let trimmed_tail = tail.trim_start();
    if trimmed_tail.starts_with("::") {
        let cast_len = trimmed_tail
            .find(char::is_whitespace)
            .unwrap_or(trimmed_tail.len());
        let end = item.len() - trimmed_tail.len() + cast_len;
        let expr = item[..end].trim_end();
        return match trailing_alias(&item[end..]) {
            Ok(alias) => (expr, alias),
            Err(()) => (item.trim(), None),
        };
    }

    let mut words = tail.split_whitespace();

    match (words.next(), words.next()) {
        (Some(first), Some(second)) if first.eq_ignore_ascii_case("AS") => (
            item[..tail_start]
                .trim_end()
                .trim_end_matches(first)
                .trim_end(),
            Some(second.trim_matches('"').to_string()),
        ),
        // Only a name is an alias. `coalesce(b, '{}')->'k'` and
        // `(doc)->>'a'` were read as the call aliased `->'k'`: the path was
        // dropped and the whole document returned under that label.
        (Some(first), None)
            if tail_start > 0
                && !first.starts_with('"')
                && !first.chars().next().is_some_and(|c| c.is_alphabetic() || c == '_') =>
        {
            (item.trim(), None)
        }
        // `n + CASE WHEN a THEN abs(n) END`: the block's own `END`, which
        // names nothing without `AS`.
        (Some(first), None) if tail_start > 0 && first.eq_ignore_ascii_case("END") => (item.trim(), None),
        // `upper(t) ISNULL` is a test, not `upper(t)` aliased `ISNULL`.
        (Some(first), None) if tail_start > 0 && !is_operator_keyword(first) => {
            // `COUNT(x) total`
            (
                item[..tail_start].trim_end(),
                Some(first.trim_matches('"').to_string()),
            )
        }
        _ => {
            // No parentheses: `col AS name` or `col name`, and nothing more.
            // Every word after the alias used to be dropped, so `a.n BETWEEN 2
            // AND 4` was the column `a.n` aliased `BETWEEN`, and a leading
            // `NOT flag` the column `NOT` aliased `flag`. Anything longer, or
            // led by an operator word, is one expression for the caller to
            // evaluate or refuse.
            let mut parts = item.split_whitespace();
            let head = parts.next().unwrap_or(item);
            // `- a`: a sign is no column named `-` with an alias.
            if is_operator_keyword(head) || matches!(head, "-" | "+" | "~") {
                return (item.trim(), None);
            }
            let rest = &item[item.find(head).map(|at| at + head.len()).unwrap_or(item.len())..];
            match trailing_alias(rest) {
                Ok(alias) => (head, alias),
                Err(()) => (item.trim(), None),
            }
        }
    }
}

/// Parses a `HAVING` clause: the aggregate conditions the fold evaluates, and
/// the terms over plain columns that the caller moves into `WHERE`. See
/// [`crate::core::rql::having`], which the join planner shares.
fn parse_having(
    text: &str,
    schema: &SmallVec<[SchemaField; 20]>,
) -> Result<crate::core::rql::having::HavingSplit, String> {
    crate::core::rql::having::parse(text, &mut |call: &str| {
        match parse_select_items(call, schema)?.into_iter().next() {
            Some(item @ SelectItem::Aggregate { .. }) => Ok(item),
            _ => Err(format!("'{}' is not an aggregate HAVING can test", call)),
        }
    })
}

/// Whether the column `f` is one of the grouping keys. A computed key has its
/// output's name, which may be a column's, and is not that column: `SELECT n %
/// 2 AS n, n * 10 … GROUP BY n % 2`.
fn is_a_key(f: &SchemaField, keys: &[SchemaField], computed: &[crate::core::rql::aggregate::ComputedKey]) -> bool {
    keys.iter().any(|g| {
        g.write_order == f.write_order
            || (g.name.eq_ignore_ascii_case(&f.name) && !computed.iter().any(|k| k.write_order == g.write_order))
    })
}

/// Whether grouping by `field` makes every group a single row of its relation,
/// so that the relation's other columns are functionally dependent on it.
///
/// True for a column that is `UNIQUE` (a `PRIMARY KEY` is too) and NOT NULL —
/// which here means it has no `__null_` companion. NOT NULL matters: NULLs are
/// distinct to a unique constraint and one group to the fold.
///
/// Uniqueness has to hold under the *fold's* equality, which is byte equality
/// of the key. Every uniqueness check that treats byte-identical values as
/// equal guarantees that; and the planner appends the dependent columns to the
/// group key rather than assuming them constant, so a uniqueness the data does
/// not actually have splits groups instead of merging rows.
///
/// Shared with the join planner, which applies it per relation.
pub(crate) fn determines_its_relation(
    field: &SchemaField,
    schema: &SmallVec<[SchemaField; 20]>,
) -> bool {
    (field.is_unique || field.determines_row)
        && !field.is_deleted
        && crate::core::rql::nullable::flag_field(&field.name, schema).is_none()
}

/// The stored column a `GROUP BY` item names, when the item is exactly a
/// column reference — `status`, `t.status`, `"Status"`.
///
/// Only then. The item used to be cut at its first space and its qualifier
/// dropped, so `GROUP BY g % 2` grouped by `g`: five groups where there are
/// two, every count wrong, and no error.
fn plain_group_column<'s>(
    item: &str,
    schema: &'s SmallVec<[SchemaField; 20]>,
) -> Option<&'s SchemaField> {
    let item = item.trim();
    let bare = item.rsplit('.').next().unwrap_or(item);
    let name = bare.trim_matches('"');
    let qualifier_ok = item.len() == bare.len()
        || is_identifier(item[..item.len() - bare.len() - 1].trim_matches('"'));
    if !qualifier_ok || !(is_identifier(name) || (bare.starts_with('"') && bare.ends_with('"'))) {
        return None;
    }
    schema
        .iter()
        .find(|f| f.name.eq_ignore_ascii_case(name) && !f.is_deleted)
}

/// The select item an `ORDER BY` key (or a `DISTINCT ON` key) names, as
/// PostgreSQL reads one: a position always means an output column, and a
/// bare name means one when an item is labelled with it, before any input
/// column of that name. A qualified name or an expression reads the input.
///
/// A quoted name matches its label exactly; an unquoted one as written or
/// folded to lower case, which is how the wire folds a client's text.
///
/// Without it a label that shadows a column — `SELECT -id AS id … ORDER BY
/// id`, or `ORDER BY 1` — sorted by the stored column: -1 -2 -3 where
/// PostgreSQL answers -3 -2 -1. A silent wrong order.
fn output_item_named(token: &str, items: &[SelectItem]) -> Option<usize> {
    let t = token.trim();
    if !t.is_empty() && t.bytes().all(|b| b.is_ascii_digit()) {
        let n: usize = t.parse().ok()?;
        return (1..=items.len()).contains(&n).then(|| n - 1);
    }
    if t.len() >= 2 && t.starts_with('"') && t.ends_with('"') {
        let name = &t[1..t.len() - 1];
        if name.contains('"') {
            return None;
        }
        return items.iter().position(|i| i.label() == name);
    }
    if !is_identifier(t) {
        return None;
    }
    let lower = t.to_ascii_lowercase();
    items.iter().position(|i| i.label() == t || i.label() == lower)
}

/// Resolves every `ORDER BY` key against the schema and renders the spec the
/// scan carries down to the sorter.
///
/// `None` when the statement has no `ORDER BY` at all, which is what tells the
/// scan it may stop early once `LIMIT` is met.
fn resolve_order_spec(
    terms: &[crate::core::rql::order_by::SortTerm],
    schema: &SmallVec<[SchemaField; 20]>,
) -> Result<Option<String>, String> {
    if terms.is_empty() {
        return Ok(None);
    }
    let mut keys = Vec::with_capacity(terms.len());
    for term in terms {
        // This spec sorts inside the scan, which compares stored bytes and
        // cannot place NULLs; a placement it cannot honour is refused rather
        // than quietly dropped. (The expression-sort path handles it.)
        // The scan's placement is PostgreSQL's default (NULLs last ascending,
        // first descending), so spelling that default out is accepted; the
        // other placement is rewritten at the wire (`distinct_on`).
        let bare = column_name(&term.token);
        let field = schema
            .iter()
            .find(|f| f.name.eq_ignore_ascii_case(bare) && !f.is_deleted)
            .ok_or_else(|| format!("ORDER BY field '{}' not found in schema", term.token))?;
        // A column that holds no NULL (no `__null_` flag column) places
        // none, so any placement is honoured: the MySQL front end spells
        // MySQL's `DESC … NULLS LAST` on every key, and WordPress's
        // `SELECT DISTINCT YEAR(post_date) … ORDER BY post_date DESC` (a NOT
        // NULL column) was refused.
        let nullable = {
            let flag = crate::core::rql::nullable::flag_column_name(&field.name);
            schema.iter().any(|f| !f.is_deleted && f.name == flag)
        };
        if nullable && term.nulls_first.is_some_and(|first| first != term.descending) {
            return Err(
                "ORDER BY ... NULLS FIRST/LAST is not supported in this position yet".to_string(),
            );
        }
        keys.push((field.name.clone(), term.descending));
    }
    Ok(Some(crate::core::rql::order_by::render_spec(&keys)))
}

/// Maps an `ORDER BY` term onto the label of a select item.
///
/// An aggregate query can only order by something it selected, since the input
/// rows no longer exist once the fold has run. Shared with the join path so
/// the two agree on what counts as naming an output — see
/// [`crate::core::rql::aggregate::resolve_order_label`].
fn resolve_output_label(token: &str, items: &[SelectItem]) -> Option<String> {
    crate::core::rql::aggregate::resolve_order_label(token, items, &|_| None)
}

/// Reads a select item that is a constant rather than a column reference.
///
/// Returns the stored bytes and the type to report. A quoted string is text; a
/// bare number is an integer or a double, following how the value was written.
fn parse_constant(expr: &str) -> Option<(Vec<u8>, crate::core::db_type::DbType)> {
    use crate::core::db_type::DbType;

    let text = expr.trim();
    if text.is_empty() {
        return None;
    }

    // Without this a bare NULL in a select list was read as a column name and
    // reported as "column 'NULL' not found in schema".
    //
    // Typed `NULL`, which is what marks a cell as one; the item still
    // describes itself as text (`SelectItem::result_type`), as PostgreSQL
    // does. Typed as text it went out as empty bytes of text — the empty
    // string, a value — so `SELECT id, NULL` answered `''`, and so did a
    // scalar subquery that found no row, which is substituted as `NULL`.
    if text.eq_ignore_ascii_case("NULL") {
        return Some((Vec::new(), DbType::NULL));
    }
    if text.eq_ignore_ascii_case("TRUE") {
        return Some((vec![1u8], DbType::BOOL));
    }
    if text.eq_ignore_ascii_case("FALSE") {
        return Some((vec![0u8], DbType::BOOL));
    }

    // One literal only when its opening quote closes at the end: `'x' LIKE
    // 'x%'` begins and ends with a quote too, and was the text `x' LIKE 'x%`.
    if text.len() >= 2
        && text.starts_with('\'')
        && crate::core::rql::expr::closing_quote(text) == Some(text.len() - 1)
    {
        // `unquote_sql` rather than a slice: a quote inside the literal is
        // written doubled and has to collapse back to one, exactly as on the
        // insert path.
        let value = crate::core::value_codec::unquote_sql(text);
        return Some((value.as_bytes().to_vec(), DbType::STRING));
    }

    let first = text.as_bytes()[0];
    if !(first.is_ascii_digit() || ((first == b'-' || first == b'+') && text.len() > 1)) {
        return None;
    }

    // `integer` where it fits, as PostgreSQL's: a `bigint` made `sum(x)` over
    // a derived table's `1 AS x` a numeric, and a typed driver refused it.
    if let Ok(v) = text.parse::<i32>() {
        return Some((v.to_le_bytes().to_vec(), DbType::I32));
    }
    if let Ok(v) = text.parse::<i64>() {
        return Some((v.to_le_bytes().to_vec(), DbType::I64));
    }
    // A number with a point or an exponent, or past `bigint`, is PostgreSQL's
    // `numeric`, exactly as written and at the places written: `2.50` is
    // 2.50, and a scalar subquery's 0.83333333333333333333 keeps every digit.
    // Carried as a float it was 2.5, 0.8333333333333334, and
    // `SELECT 123456789012345678901234` answered 123456789012345690000000.
    if let Some(v) = crate::core::rql::pg_numeric::parse_text(text) {
        return Some((v.to_cell(), DbType::DECIMAL));
    }
    if let Ok(v) = text.parse::<f64>() {
        return Some((v.to_le_bytes().to_vec(), DbType::F64));
    }
    None
}

/// Names the construct in a select item that is not supported, if it is one the
/// resolver would otherwise report as a missing column.
///
/// Every one of these is *valid* SQL that this engine does not implement. Left
/// to fall through, each is reported as `Column '<the whole expression>' not
/// found in schema` — which is wrong twice: the column usually exists, and the
/// problem is the construct wrapped around it. That message sends the reader to
/// audit a schema that is fine.
/// Whether what follows `DISTINCT` opens an `ON (...)` key list.
///
/// The word has to be `ON` in full and be followed by the parenthesis, so a
/// column actually named `on_call` or `online` is not mistaken for the
/// operator. Postgres allows whitespace between the two, so a bare `ON` with
/// the paren further along still counts.
fn starts_with_distinct_on(rest: &str) -> bool {
    let mut chars = rest.char_indices();
    let mut end = rest.len();
    for (i, c) in chars.by_ref() {
        if !c.is_ascii_alphabetic() {
            end = i;
            break;
        }
    }
    rest[..end].eq_ignore_ascii_case("ON") && rest[end..].trim_start().starts_with('(')
}

fn unsupported_expression(expr: &str) -> Option<String> {
    let upper = expr.to_ascii_uppercase();

    if upper.starts_with("CAST(") || upper.starts_with("CAST ") {
        return Some(format!(
            "'{}' uses CAST, which is not supported yet — not a missing column",
            expr.trim()
        ));
    }
    if upper.starts_with("CASE") && upper.contains("WHEN") {
        return Some(format!(
            "'{}' uses CASE WHEN, which is not supported yet — not a missing column",
            expr.trim()
        ));
    }
    if upper.contains(" OVER ") || upper.contains(" OVER(") {
        return Some(format!(
            "'{}' is a window function, which is not supported yet — not a missing column",
            expr.trim()
        ));
    }
    None
}

/// Splits a SELECT list on commas that are not inside parentheses or quotes.
fn split_select_items(list: &str) -> Vec<String> {
    // Each item is the slice between two separating commas, copied once.
    // Every character used to be pushed onto a growing `String`, and every
    // statement's dispatch splits a list or three. Byte-wise is exact: the
    // quotes, parentheses and commas are ASCII, and no byte of a multi-byte
    // character equals one.
    let mut out = Vec::new();
    let mut start = 0usize;
    let mut depth = 0usize;
    let mut quote: Option<u8> = None;
    for (i, b) in list.bytes().enumerate() {
        match quote {
            Some(q) => {
                if b == q {
                    quote = None;
                }
            }
            None => match b {
                b'\'' | b'"' => quote = Some(b),
                // `ARRAY[a, b]` is one item, as `f(a, b)` is.
                b'(' | b'[' => depth += 1,
                b')' | b']' => depth = depth.saturating_sub(1),
                b',' if depth == 0 => {
                    out.push(list[start..i].to_string());
                    start = i + 1;
                }
                _ => {}
            },
        }
    }
    let rest = &list[start..];
    if !rest.trim().is_empty() {
        out.push(rest.to_string());
    }
    out
}

/// Extracts column names referenced in a WHERE clause
/// Uses simple string parsing to find potential column names by looking for schema field names
///
/// # Arguments
/// * `where_clause` - The WHERE clause string (without the WHERE keyword)
/// * `schema` - Vec<SchemaField> representing the table schema
///
/// # Returns
/// The column names found in the WHERE clause, in a fixed order
pub(crate) fn extract_where_columns(
    where_clause: &str,
    schema: &SmallVec<[SchemaField; 20]>,
) -> std::collections::BTreeSet<String> {
    // Ordered, not hashed: the fetch built from this set came out in a
    // different column order on every parse of the same statement, so two
    // parses of one statement never compared equal reliably, and a prepared
    // statement's cached parse was refused at random.
    let mut where_columns = std::collections::BTreeSet::new();
    if where_clause.is_empty() {
        return where_columns;
    }

    let where_bytes = where_clause.as_bytes();

    // An underscore is part of an identifier, not a boundary around one. It was
    // treated as a separator here, so a column whose name is a prefix of
    // another's — `foo` beside `foo_id`, `context` beside `context_id` — was
    // read as present in a clause that never mentions it. Harmless while both
    // columns exist, since the extra one is merely fetched; fatal once the
    // shorter one is *dropped*, because the fetch then asks for a column the
    // schema no longer offers and the statement fails naming a column the
    // author never wrote.
    let is_word_byte = |b: u8| b.is_ascii_alphanumeric() || b == b'_';

    // A name made of word bytes alone is in the clause exactly when one of
    // the clause's words (its maximal runs of word bytes) is that name: one
    // pass over the clause, each word looked up. Every field was searched
    // for at every byte of the clause instead, and a field the clause does
    // not name was searched for to its end: with an `IN` list of 4,000
    // keys (160 KB) over a table of 75 stored fields that was twelve million
    // comparisons a parse, and more than half the time of the statement.
    let plain_name = |name: &str| !name.is_empty() && name.bytes().all(is_word_byte);
    let names: std::collections::HashSet<&[u8]> =
        schema.iter().filter(|f| !f.is_deleted && plain_name(&f.name)).map(|f| f.name.as_bytes()).collect();
    if !names.is_empty() {
        let mut found = 0usize;
        let mut i = 0usize;
        while i < where_bytes.len() && found < names.len() {
            if !is_word_byte(where_bytes[i]) {
                i += 1;
                continue;
            }
            let start = i;
            while i < where_bytes.len() && is_word_byte(where_bytes[i]) {
                i += 1;
            }
            if let Some(name) = names.get(&where_bytes[start..i]) {
                // (Word bytes are ASCII: the name is valid UTF-8 as it was.)
                if where_columns.insert(String::from_utf8_lossy(name).into_owned()) {
                    found += 1;
                }
            }
        }
    }

    // Any other name (one holding a space, a dot, a letter outside ASCII) is
    // looked for where it stands, between bytes that are not a word's.
    // Tombstones are skipped: a dropped column cannot be referenced.
    for field in schema.iter().filter(|f| !f.is_deleted && !plain_name(&f.name)) {
        let field_bytes = field.name.as_bytes();
        if field_bytes.len() > where_bytes.len() {
            continue;
        }

        // Look for the column name in the WHERE clause using SIMD comparison.
        // `..=` so a clause ending in the column name is still matched.
        for i in 0..=where_bytes.len() - field_bytes.len() {
            let slice = &where_bytes[i..i + field_bytes.len()];
            if simd_compare_strings(slice, field_bytes, &ComparerOperation::Equals) {
                let start_ok = i == 0 || !is_word_byte(where_bytes[i - 1]);
                let end_ok = i + field_bytes.len() == where_bytes.len()
                    || !is_word_byte(where_bytes[i + field_bytes.len()]);

                if start_ok && end_ok {
                    where_columns.insert(field.name.clone());
                    break; // Found this column, no need to keep searching
                }
            }
        }
    }

    where_columns
}

#[cfg(test)]
mod extract_where_columns_tests {
    use super::*;
    use crate::core::db_type::DbType;

    /// What the function answered before it read the clause once: every
    /// field searched for at every byte.
    fn reference(where_clause: &str, schema: &SmallVec<[SchemaField; 20]>) -> std::collections::BTreeSet<String> {
        let mut out = std::collections::BTreeSet::new();
        let bytes = where_clause.as_bytes();
        let is_word_byte = |b: u8| b.is_ascii_alphanumeric() || b == b'_';
        for field in schema.iter().filter(|f| !f.is_deleted) {
            let name = field.name.as_bytes();
            if where_clause.is_empty() || name.len() > bytes.len() {
                continue;
            }
            for i in 0..=bytes.len() - name.len() {
                if &bytes[i..i + name.len()] == name
                    && (i == 0 || !is_word_byte(bytes[i - 1]))
                    && (i + name.len() == bytes.len() || !is_word_byte(bytes[i + name.len()]))
                {
                    out.insert(field.name.clone());
                    break;
                }
            }
        }
        out
    }

    fn schema(names: &[&str]) -> SmallVec<[SchemaField; 20]> {
        let mut s = SmallVec::new();
        for (i, name) in names.iter().enumerate() {
            s.push(SchemaField::new((*name).into(), DbType::STRING, 8, 0, i as u64, false));
        }
        s
    }

    /// The names a clause holds are the ones the byte-by-byte search found:
    /// a name that is a prefix or a suffix of another, one at either end of
    /// the clause, one in quotes or in a string, one that is not a word, a
    /// dropped one, and a long list of keys.
    #[test]
    fn the_names_in_a_clause_are_the_ones_searched_for_byte_by_byte() {
        let mut fields = schema(&["id", "foo", "foo_id", "context", "context_id", "name", "__ci_name", "a", "x1", "Mixed", "sale date", "tür", "d.e", "gone"]);
        fields.last_mut().unwrap().is_deleted = true;
        let keys: Vec<String> = (0..500).map(|k| format!("'{k:08x}-0000-4000-8000-{k:012x}'")).collect();
        let long = format!("id IN ({}) AND context_id = 3", keys.join(", "));
        let clauses = [
            "",
            "id",
            "foo_id = 1",
            "foo = 1 AND context_id > 2",
            "x.context = y.foo_id",
            "\"name\" = 'a' OR __ci_name = 'x1'",
            "name='id'",
            "a=1",
            "(a)",
            "mixed = 1 AND Mixed = 2",
            "\"sale date\" > '2026-01-01' AND tür = 1 AND t.d.e = 2",
            "sale dates = 1 OR xtür = 2 OR tür_ = 3",
            "gone = 1 AND id2 = 2 AND _id = 3 AND id_ = 4",
            "name",
            "x1 = name",
            long.as_str(),
        ];
        for clause in clauses {
            assert_eq!(extract_where_columns(clause, &fields), reference(clause, &fields), "{}", &clause[..clause.len().min(80)]);
        }
        assert_eq!(
            extract_where_columns(&long, &fields).into_iter().collect::<Vec<_>>(),
            ["context_id".to_string(), "id".to_string()]
        );
    }
}

/// Parses a QueryPurpose::QueryRows variant and returns QueryRows with separate RowFetch structures
/// for query evaluation (WHERE clause columns) and result output (SELECT columns)
///
/// # Arguments
/// * `query_purpose` - QueryPurpose enum (should be QueryPurpose::QueryRows)  
/// * `schema` - Vec<SchemaField> representing the table schema
///
/// # Returns
/// QueryRows - Contains query_row_fetch (WHERE columns), requested_row_fetch (SELECT columns), and WHERE clause
/// The alias in a single relation's FROM text (`t`, `t x`, `t AS x`),
/// or a syntax error naming the first word that cannot be there.
fn relation_alias(from_text: &str) -> Result<Option<String>, String> {
    let words: Vec<&str> = from_text.split_whitespace().collect();
    let name_ok = |w: &str| {
        let w = w.trim_matches('"');
        !w.is_empty() && w.chars().all(|c| c.is_alphanumeric() || c == '_' || c == '$')
    };
    let at = |w: &str| format!("syntax error at or near \"{}\"", w);
    match words.as_slice() {
        [] | [_] => Ok(None),
        [_, kw, alias] if kw.eq_ignore_ascii_case("AS") => {
            if name_ok(alias) { Ok(Some(alias.trim_matches('"').to_string())) } else { Err(at(alias)) }
        }
        [_, alias] => {
            if name_ok(alias) && !alias.eq_ignore_ascii_case("AS") {
                Ok(Some(alias.trim_matches('"').to_string()))
            } else {
                Err(at(alias))
            }
        }
        [_, kw, ..] if kw.eq_ignore_ascii_case("AS") => Err(at(words[3])),
        [_, _, next, ..] => Err(at(next)),
    }
}

/// The last parse made inside a [`parse_memo_scope`]: its statement, the
/// fields it was read against, and what it answered.
pub struct ParseMemo {
    sql: String,
    fields: SmallVec<[SchemaField; 20]>,
    parsed: Result<QueryRows, String>,
    /// The last join planned in the scope ([`join_plan_memo`]).
    join: Option<JoinMemo>,
}

/// A join's plan, its statement, and each relation's fields as the planner
/// was told them.
struct JoinMemo {
    sql: String,
    schemas: Vec<(String, Option<SmallVec<[SchemaField; 20]>>)>,
    plan: Result<crate::core::rql::join::JoinPlan, String>,
}

/// The plan of the join `sql` made earlier in this [`parse_memo_scope`],
/// when every relation it asked about still has the fields it was told
/// (`schema_of`, asked again); `None` otherwise, or outside a scope.
///
/// A join is read three times as a single-table SELECT is: to describe its
/// columns, to find their scales, and to run it, and planning one is all
/// text. For a point lookup with one select-list subquery (joined to its
/// row as a constant) the three plans were a third of the statement.
pub(crate) fn join_plan_memo(
    sql: &str,
    schema_of: &dyn Fn(&str) -> Option<SmallVec<[SchemaField; 20]>>,
) -> Option<Result<crate::core::rql::join::JoinPlan, String>> {
    PARSE_MEMO
        .try_with(|memo| {
            let memo = memo.borrow();
            let join = memo.as_ref()?.join.as_ref()?;
            (join.sql == sql && join.schemas.iter().all(|(name, fields)| schema_of(name) == *fields)).then(|| join.plan.clone())
        })
        .ok()
        .flatten()
}

/// Keeps `plan` for [`join_plan_memo`]: the join `sql`, planned against
/// `schemas`. Nothing is kept outside a scope.
pub(crate) fn remember_join_plan(
    sql: &str,
    schemas: Vec<(String, Option<SmallVec<[SchemaField; 20]>>)>,
    plan: &Result<crate::core::rql::join::JoinPlan, String>,
) {
    let _ = PARSE_MEMO.try_with(|memo| {
        let join = Some(JoinMemo { sql: sql.to_string(), schemas, plan: plan.clone() });
        let mut memo = memo.borrow_mut();
        match memo.as_mut() {
            Some(memo) => memo.join = join,
            None => {
                *memo = Some(Box::new(ParseMemo {
                    sql: String::new(),
                    fields: SmallVec::new(),
                    parsed: Err(String::new()),
                    join,
                }))
            }
        }
    });
}

#[cfg(test)]
thread_local! {
    /// Parses actually made on this thread, for the memo's tests.
    static PARSES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

tokio::task_local! {
    /// Boxed so the scope adds a pointer, not a parse, to the future it wraps.
    static PARSE_MEMO: std::cell::RefCell<Option<Box<ParseMemo>>>;
}

/// Runs `fut` with a memo of [`row_fetch_from_select_query`]: within it, a
/// statement read again against the same fields is answered from the last
/// read instead of parsed again.
///
/// The PostgreSQL protocol reads one SELECT three times: to describe its
/// columns, to find their scales, and to run it. That was a third of a
/// point query's cost over pgwire, and the reason a simple query cost twice
/// what the native protocol's did. The parse reads nothing but its two
/// arguments, so a read with equal arguments has the same answer; a DDL that
/// changes the table between the describe and the run changes its fields, and
/// the run parses afresh. One memo per statement: wrap a statement, never a
/// session.
///
/// A plain function returning the scope, not an `async fn` around it, which
/// would hold `fut` twice.
pub fn parse_memo_scope<F: std::future::Future>(fut: F) -> tokio::task::futures::TaskLocalFuture<std::cell::RefCell<Option<Box<ParseMemo>>>, F> {
    PARSE_MEMO.scope(std::cell::RefCell::new(None), fut)
}

/// Parses a SELECT against `schema`'s fields. See [`parse_memo_scope`].
pub fn row_fetch_from_select_query(
    query_purpose: &QueryPurpose,
    schema: &SmallVec<[SchemaField; 20]>,
) -> Result<QueryRows, String> {
    let QueryPurpose::QueryRows(qr_data) = query_purpose else {
        return parse_select_query(query_purpose, schema);
    };
    let sql = qr_data.query.as_str();
    let hit = PARSE_MEMO
        .try_with(|memo| {
            memo.borrow()
                .as_ref()
                .filter(|m| !m.sql.is_empty() && m.sql == sql && m.fields == *schema)
                .map(|m| m.parsed.clone())
        })
        .ok()
        .flatten();
    if let Some(parsed) = hit {
        return parsed;
    }
    let parsed = parse_select_query(query_purpose, schema);
    let _ = PARSE_MEMO.try_with(|memo| {
        let mut memo = memo.borrow_mut();
        // (The join planned in this scope, if any, stays.)
        let join = memo.as_mut().and_then(|m| m.join.take());
        *memo = Some(Box::new(ParseMemo {
            sql: sql.to_string(),
            fields: schema.clone(),
            parsed: parsed.clone(),
            join,
        }));
    });
    parsed
}

fn parse_select_query(
    query_purpose: &QueryPurpose,
    schema: &SmallVec<[SchemaField; 20]>,
) -> Result<QueryRows, String> {
    #[cfg(test)]
    PARSES.with(|n| n.set(n.get() + 1));
    let sql = match query_purpose {
        QueryPurpose::QueryRows(qr_data) => qr_data.query.trim(),
        _ => return Err("Not a SELECT/QueryRows query".to_string()),
    };
    // `FETCH FIRST n ROWS ONLY`, `OFFSET n ROWS`, `LIMIT ALL` and `TAKE`/`SKIP`
    // all become the `LIMIT n OFFSET m` tail the clause split below searches
    // for. Without this the tail matches nothing and is dropped in silence,
    // which returns every row instead of a page.
    // `FOR UPDATE`/`FOR SHARE` is a locking clause, not part of the query the
    // scan runs. Split off before anything else looks at the statement: left in
    // place it reached the predicate tokenizer as the identifier `FOR`, which
    // panicked the worker and dropped the client's connection.
    let (sql, row_lock) = crate::core::rql::row_lock::split_locking_clause(sql)?;
    let sql = sql.as_str();

    let sql_owned = crate::core::tokenizer::pagination::normalize_pagination(sql)?;
    let sql = sql_owned.as_str();
    let sql_upper = sql.to_ascii_uppercase();
    let sql_bytes = sql_upper.as_bytes();
    // Matched as whole words against any whitespace, not against a literal
    // `"SELECT "` / `" FROM "`. A newline is as good a separator as a space,
    // and ORMs emit clauses on their own lines: `… now()\nFROM t` used to
    // report "Missing FROM in SELECT query" about a statement that plainly has
    // one.
    if !sql_upper.trim_start().starts_with("SELECT") {
        return Err("Not a SELECT query".to_string());
    }
    let select_end = sql_upper.find("SELECT").ok_or("Not a SELECT query")? + "SELECT".len();
    if !sql_bytes
        .get(select_end)
        .is_some_and(|c| c.is_ascii_whitespace())
    {
        return Err("Not a SELECT query".to_string());
    }

    let from_start = {
        let mut found = None;
        let mut quote: Option<u8> = None;
        // `EXTRACT(EPOCH FROM ts)` puts a `FROM` inside the select list, and it
        // is not the statement's. Splitting there took the rest of the call as
        // the relation and reported "relation does not exist" about a statement
        // whose actual `FROM` names a table that exists — an error naming
        // nothing the author wrote.
        let mut depth = 0i32;
        let mut i = select_end;
        while i + 4 <= sql_bytes.len() {
            let c = sql_bytes[i];
            match quote {
                Some(q) => {
                    if c == q {
                        quote = None;
                    }
                }
                None => {
                    if c == b'\'' || c == b'"' {
                        quote = Some(c);
                    } else if c == b'(' {
                        depth += 1;
                    } else if c == b')' {
                        depth -= 1;
                    } else if depth == 0
                        && &sql_bytes[i..i + 4] == b"FROM"
                        && sql_bytes[i - 1].is_ascii_whitespace()
                        && sql_bytes
                            .get(i + 4)
                            .is_some_and(|n| n.is_ascii_whitespace())
                        && !crate::core::rql::join::follows_distinct(sql_bytes, i)
                    {
                        found = Some(i);
                        break;
                    }
                }
            }
            i += 1;
        }
        found.ok_or("Missing FROM in SELECT query")?
    };

    let columns_part = sql[select_end..from_start].trim();

    let after_from = &sql[from_start + "FROM".len()..];
    let after_from_upper = &sql_upper[from_start + "FROM".len()..];

    // Find optional clauses (positions are within after_from).
    //
    // Matched as whole words against any whitespace. Searching for the literal
    // `" WHERE "` meant a statement that put the clause on its own line — which
    // every ORM and console does — matched nothing, so the predicate was
    // dropped and the scan returned **every row**. A filtered query answering
    // with the whole table is the worst shape of wrong there is: it looks like
    // a successful query.
    use crate::core::rql::join::{find_keyword, find_phrase};
    let where_pos = find_keyword(after_from, "WHERE", 0);
    let order_pos = find_phrase(after_from, &["ORDER", "BY"], 0);
    let limit_pos = find_keyword(after_from, "LIMIT", 0);
    let offset_pos = find_keyword(after_from, "OFFSET", 0);
    let group_pos = find_phrase(after_from, &["GROUP", "BY"], 0);
    let having_pos = find_keyword(after_from, "HAVING", 0);
    // A top-level `UNION` ends this branch. Without it the WHERE clause ran on
    // into `… UNION ALL SELECT …` and the predicate parser reported
    // "unsupported keyword 'UNION' in WHERE clause". The branches are combined
    // by `execute_union`, which reads the whole statement; this only has to
    // parse the first one.
    // `INTERSECT` and `EXCEPT` likewise (`set_ops::Combined::push_set_ops`).
    let union_pos = ["UNION", "INTERSECT", "EXCEPT"]
        .into_iter()
        .filter_map(|word| find_keyword(after_from, word, 0))
        .min();

    // Table name ends at the earliest clause marker.
    let table_end = [
        where_pos, order_pos, limit_pos, offset_pos, group_pos, having_pos, union_pos,
    ]
    .into_iter()
    .flatten()
    .min()
    .unwrap_or(after_from.len());

    // A JOIN would silently be dropped otherwise: the relation name is taken
    // from the first token after FROM, so `FROM a JOIN b ON …` would scan `a`
    // alone and return a plausible but wrong result set. Refusing is the only
    // safe answer until joins are implemented.
    let from_clause_upper = &after_from_upper[..table_end];
    if from_clause_upper.contains(" JOIN ") || from_clause_upper.contains(",") {
        return Err("JOIN is not supported yet".to_string());
    }

    // `FROM users AS u` / `FROM users u`: the alias is consumed by the
    // qualified-name resolution in the SELECT list and WHERE clause, so only
    // the relation name is needed here.
    let table_part = after_from[..table_end]
        .trim()
        .split_whitespace()
        .next()
        .unwrap_or("")
        .trim_matches('"');

    // Only `[AS] alias` may follow the relation before the first clause.
    // A misspelt clause keyword was read as the alias and everything after
    // it dropped: `FROM t WHER id = 1` returned every row, and so did `FROM t
    // LIMT 5` and `FROM t ODER BY id`. PostgreSQL's 42601.
    // Clauses this does not implement are refused by name (0A000). Read as
    // an alias and a dropped tail they answered as if absent (`INTERSECT`
    // returned the first branch whole), and as a syntax error they named the
    // wrong problem.
    for clause in ["TABLESAMPLE", "WINDOW"] {
        if find_keyword(after_from, clause, 0).is_some() {
            return Err(format!("{clause} is not supported"));
        }
    }
    let alias = relation_alias(&after_from[..table_end])?;
    // And every qualifier names that relation (or its alias): `WHERE
    // nosuch.v > 0` read t's `v`. Up to a UNION, whose branches have their
    // own FROM.
    let star_list;
    {
        let raw = after_from[..table_end].split_whitespace().next().unwrap_or("");
        // Once aliased, the relation is known only by its alias, as in
        // PostgreSQL (`FROM t AS x WHERE t.id = 1` is 42P01).
        let allowed = crate::core::sql_scan::relation_qualifiers(raw, alias.as_deref());
        let allowed: Vec<&str> = allowed.iter().map(String::as_str).collect();
        let branch_end = union_pos.unwrap_or(after_from.len()).max(table_end);
        for text in [columns_part, &after_from[table_end..branch_end]] {
            if let Some(q) = crate::core::sql_scan::unknown_qualifier(text, &allowed) {
                return Err(crate::core::sql_scan::missing_from_entry(&q));
            }
        }
        star_list = crate::core::sql_scan::is_qualified_star(columns_part, &allowed);
    }
    // `SELECT t.*`, `x.*`, `public.t.*`: the relation's every column, which
    // is `*` here (it was "Column 't.*' not found").
    let columns_part = if star_list { "*" } else { columns_part };

    // WHERE clause is everything after WHERE up to ORDER BY / LIMIT / OFFSET.
    let where_raw = if let Some(wp) = where_pos {
        let start = wp + "WHERE".len();
        let end = [
            order_pos, limit_pos, offset_pos, group_pos, having_pos, union_pos,
        ]
        .into_iter()
        .flatten()
        .filter(|p| *p >= start)
        .min()
        .unwrap_or(after_from.len());
        after_from[start..end].trim()
    } else {
        ""
    };

    let group_by_raw = group_pos.map(|gp| {
        let start = after_phrase(after_from, gp, &["GROUP", "BY"]);
        let end = [having_pos, order_pos, limit_pos, offset_pos]
            .into_iter()
            .flatten()
            .filter(|p| *p >= start)
            .min()
            .unwrap_or(after_from.len());
        after_from[start..end].trim()
    });

    let having_raw = having_pos.map(|hp| {
        let start = hp + "HAVING".len();
        let end = [order_pos, limit_pos, offset_pos]
            .into_iter()
            .flatten()
            .filter(|p| *p >= start)
            .min()
            .unwrap_or(after_from.len());
        after_from[start..end].trim()
    });

    // Desugar `IN` / `BETWEEN` / `LIKE`, fold boolean literals, and resolve
    // qualified or quoted column names, so the evaluator only ever sees the
    // basic `column <op> value` grammar it implements.
    //
    // A HAVING term over plain grouping columns — `HAVING status = 'x'` — is
    // moved into WHERE first. Every row of a group carries the same bytes in a
    // plain GROUP BY column, so the term holds for the group exactly when it
    // holds for each of its rows. That is not true of a computed key, nor of a
    // query without GROUP BY (its one group exists even with no rows), and
    // both are refused rather than moved.
    let having_split = match having_raw {
        None => None,
        Some(text) => Some(parse_having(text, schema)?),
    };
    let mut where_combined: Option<String> = None;
    if let Some(split) = &having_split {
        let selected = split_select_items(columns_part);
        // The grouping expressions as written (`GROUP BY id % 3`, `GROUP
        // BY 1`, `GROUP BY k` naming a select item): a term that reads
        // columns only through them has one value per group too.
        let group_exprs: Vec<String> = crate::core::rql::join::split_top_level_commas(group_by_raw.unwrap_or(""))
            .iter()
            .filter_map(|item| {
                let item = item.trim();
                let of_item = |text: &str| -> String {
                    match crate::core::rql::join::find_keyword(text, "AS", 0) {
                        Some(at) => text[..at].trim().to_string(),
                        None => text.trim().to_string(),
                    }
                };
                if let Ok(n) = item.parse::<usize>() {
                    return selected.get(n.checked_sub(1)?).map(|t| of_item(t));
                }
                if !schema.iter().any(|f| f.name.eq_ignore_ascii_case(item.trim_matches('"'))) {
                    for t in &selected {
                        if let Some(at) = crate::core::rql::join::find_keyword(t, "AS", 0)
                            && t[at + 2..].trim().trim_matches('"').eq_ignore_ascii_case(item.trim_matches('"'))
                        {
                            return Some(t[..at].trim().to_string());
                        }
                    }
                }
                Some(item.to_string())
            })
            .collect();
        // The first column `text` reads that is neither one of `keys` nor
        // inside a grouping expression.
        let ungrouped = |text: &str, keys: &[&SchemaField]| -> Result<Option<String>, String> {
            let terms = crate::core::rql::having::terms(text, &group_exprs)?;
            Ok(terms.into_iter().flat_map(|t| t.columns).find(|c| {
                let bare = column_name(c);
                let named = |f: &SchemaField| f.name.eq_ignore_ascii_case(bare);
                schema.iter().any(|f| !f.is_deleted && named(f)) && !keys.iter().any(|f| named(f))
            }))
        };
        // A column beside an aggregate has one value per group only when it
        // is a grouping key (or follows from one).
        if !split.key_columns.is_empty() {
            let keys: Vec<&SchemaField> = group_by_raw
                .map(|list| {
                    crate::core::rql::join::split_top_level_commas(list)
                        .iter()
                        .filter_map(|item| plain_group_column(item, schema))
                        .collect()
                })
                .unwrap_or_default();
            if !keys.iter().any(|f| determines_its_relation(f, schema))
                && let Some(column) = ungrouped(having_raw.unwrap_or(""), &keys)?
            {
                return Err(format!(
                    "column \"{}\" must appear in the GROUP BY clause or be used in an aggregate function",
                    column.trim_matches('"')
                ));
            }
        }
        if !split.row_terms.is_empty() {
            let Some(list) = group_by_raw else {
                return Err(format!(
                    "HAVING term '{}' tests no aggregate, and the query has no GROUP BY",
                    split.row_terms[0].text
                ));
            };
            // `GROUP BY 2` groups by the second select item, so a plain
            // column there is a plain key here; its alias is not its name.
            let positional = |item: &str| -> Option<&SchemaField> {
                let n: usize = item.trim().parse().ok()?;
                let text = selected.get(n.checked_sub(1)?)?.trim();
                let text = match crate::core::rql::join::find_keyword(text, "AS", 0) {
                    Some(at) => text[..at].trim(),
                    None => text,
                };
                plain_group_column(text, schema)
            };
            let mut plain: Vec<&SchemaField> =
                crate::core::rql::join::split_top_level_commas(list)
                    .iter()
                    .filter_map(|item| plain_group_column(item, schema).or_else(|| positional(item)))
                    .collect();
            // Grouped by a unique NOT NULL column, every column is constant
            // within a group, so a term over any of them moves into WHERE.
            if plain.iter().any(|f| determines_its_relation(f, schema)) {
                plain = schema.iter().filter(|f| !f.is_deleted).collect();
            }
            let mut text = if where_raw.trim().is_empty() {
                String::new()
            } else {
                format!("({})", where_raw)
            };
            for term in &split.row_terms {
                if let Some(column) = ungrouped(&term.text, &plain)? {
                    return Err(format!(
                        "column \"{}\" must appear in the GROUP BY clause or be used in an aggregate function",
                        column.trim_matches('"')
                    ));
                }
                if !text.is_empty() {
                    text.push_str(" AND ");
                }
                text.push('(');
                text.push_str(&term.text);
                text.push(')');
            }
            where_combined = Some(text);
        }
    }
    let where_raw = where_combined.as_deref().unwrap_or(where_raw);
    let where_owned = crate::core::tokenizer::predicate_rewrite::rewrite_scan_where(where_raw, schema)?;
    let where_part = where_owned.as_str();

    // ORDER BY: every sort key, in the order written. Resolution is deferred,
    // because an aggregate query may order by a function result — `ORDER BY
    // COUNT(*)` names nothing in the schema.
    let mut order_terms: Vec<crate::core::rql::order_by::SortTerm> = match order_pos {
        None => Vec::new(),
        Some(op) => {
            let start = after_phrase(after_from, op, &["ORDER", "BY"]);
            let end = [limit_pos, offset_pos]
                .into_iter()
                .flatten()
                .filter(|p| *p >= start)
                .min()
                .unwrap_or(after_from.len());
            crate::core::rql::order_by::parse(&after_from[start..end])?
        }
    };

    // LIMIT value
    let limit = if let Some(lp) = limit_pos {
        let start = lp + "LIMIT".len();
        let end = [offset_pos]
            .into_iter()
            .flatten()
            .filter(|p| *p >= start)
            .min()
            .unwrap_or(after_from.len());
        let expr = after_from[start..end].trim();
        if expr.is_empty() {
            return Err("LIMIT is present but no value was provided".to_string());
        }
        let token = expr.split_whitespace().next().unwrap_or("");
        let n = token
            .parse::<u64>()
            .map_err(|_| format!("Invalid LIMIT value '{}'", token))?;
        Some(n)
    } else {
        None
    };

    // OFFSET value. The engine's scan takes a row cap but not a starting
    // position, so the rows to skip are added to the cap here and dropped
    // after the scan; `LIMIT n OFFSET m` therefore fetches `n + m` rows.
    let offset = if let Some(op) = offset_pos {
        let start = op + "OFFSET".len();
        let expr = after_from[start..].trim();
        if expr.is_empty() {
            return Err("OFFSET is present but no value was provided".to_string());
        }
        let token = expr.split_whitespace().next().unwrap_or("");
        let n = token
            .parse::<u64>()
            .map_err(|_| format!("Invalid OFFSET value '{}'", token))?;
        Some(n)
    } else {
        None
    };

    // The scan has no starting position, so `OFFSET` is served by fetching the
    // skipped rows too and dropping them afterwards. The fold needs the limit
    // as written, before that adjustment.
    let original_limit = limit;
    let limit = match (limit, offset) {
        (Some(l), Some(o)) => Some(l.saturating_add(o)),
        (l, _) => l,
    };

    // Parse requested columns (SELECT columns).
    //
    // A select item may be qualified, quoted, and aliased — `u."name" AS who`.
    // All three are stripped down to the schema's canonical column name, since
    // that is what the fetch layer looks up. Aliases only affect the label sent
    // back in RowDescription, which the client does not depend on here.
    // `SELECT DISTINCT` is a post-pass over the fetched rows, so the keyword is
    // stripped here and the rest of the list parses normally.
    let columns_upper = columns_part.trim_start().to_ascii_uppercase();
    let mut distinct_on_text: Option<String> = None;
    let (columns_part, distinct) = if columns_upper.starts_with("DISTINCT ") {
        let rest = columns_part.trim_start()["DISTINCT ".len()..].trim();
        // `DISTINCT ON (...)` is a different operator, not `DISTINCT` with a
        // parenthesised first column: it keeps one row per key rather than
        // dropping exact duplicates. Left to fall through, the `ON` reads as a
        // function call and the error blames a function named `on`, sending the
        // reader to look for something that does not exist.
        if starts_with_distinct_on(rest) {
            // `ON (k, …)`, then the select list proper.
            let open = rest.find('(').expect("checked by starts_with_distinct_on");
            let close = crate::core::rql::expr::matching_paren(rest, open)
                .ok_or_else(|| "SELECT DISTINCT ON has an unclosed key list".to_string())?;
            distinct_on_text = Some(rest[open + 1..close].to_string());
            (rest[close + 1..].trim(), false)
        } else {
            (rest, true)
        }
    } else if columns_upper == "DISTINCT" {
        return Err("SELECT DISTINCT is missing its column list".to_string());
    } else {
        (columns_part, false)
    };

    // A window over a column with a nondeterministic collation partitions
    // and sorts by its key (`collate_rewrite::rewrite_windows`).
    let windowed_ci = if crate::core::rql::collation::any_order(schema) {
        crate::core::tokenizer::collate_rewrite::rewrite_windows(columns_part, schema)
    } else {
        None
    };
    let columns_part = windowed_ci.as_deref().unwrap_or(columns_part);
    let mut select_items = parse_select_items(columns_part, schema)?;

    // `DISTINCT ON (k, …)`: each key a select item it names or an expression
    // over the row. PostgreSQL's rule that an ORDER BY starts with the keys
    // (42P10) is kept: it is what makes "the first row of each key" mean one
    // row.
    let mut distinct_on: Vec<crate::core::rql::expr::Expr> = Vec::new();
    if let Some(text) = distinct_on_text.as_deref() {
        if select_items
            .iter()
            .any(|i| matches!(i, SelectItem::Window { .. } | SelectItem::Aggregate { .. } | SelectItem::Computed { .. }))
        {
            return Err("SELECT DISTINCT ON with an aggregate or a window function is not supported yet".to_string());
        }
        let keys: Vec<String> = crate::core::rql::lexer_ct::split_definitions(text)
            .into_iter()
            .map(|k| k.trim().to_string())
            .filter(|k| !k.is_empty())
            .collect();
        if keys.is_empty() {
            return Err("SELECT DISTINCT ON needs at least one key".to_string());
        }
        // Compared as written, less whitespace, case, a qualifier and any
        // enclosing parentheses (an ORDER BY expression arrives as `(ts % 2)`).
        let norm = |t: &str| {
            let mut t: String = t.chars().filter(|c| !c.is_whitespace()).collect::<String>().to_ascii_lowercase();
            while t.starts_with('(') && crate::core::rql::expr::matching_paren(&t, 0) == Some(t.len() - 1) {
                t = t[1..t.len() - 1].to_string();
            }
            let t = match t.rsplit_once('.') {
                Some((q, c)) if !q.contains(['(', ' ', '%', '+', '-', '*', '/', '^']) => c.to_string(),
                _ => t,
            };
            t.trim_matches('"').to_string()
        };
        // The items as written; none when a `*` stands for several.
        let written: Vec<String> = crate::core::rql::lexer_ct::split_definitions(columns_part)
            .iter()
            .map(|item| crate::core::rql::distinct_on::norm(split_alias(item.trim()).0))
            .collect();
        // One by its position, its output name or its text is the item it
        // stands for, and any other is what it computes: `DISTINCT ON (1) k …
        // ORDER BY k`, `DISTINCT ON (abs(k)) abs(k) AS x … ORDER BY x`.
        let meant = |t: &str| {
            let item = output_item_named(t, &select_items).or_else(|| {
                let text = crate::core::rql::distinct_on::norm(t);
                (written.len() == select_items.len()).then(|| written.iter().position(|w| *w == text)).flatten()
            });
            let of_expr = |expr: &crate::core::rql::expr::Expr| match expr {
                crate::core::rql::expr::Expr::Column(field) => norm(&field.name),
                expr => format!("{expr:?}"),
            };
            match item.map(|i| (i, &select_items[i])) {
                Some((_, SelectItem::Column { field, .. })) => norm(&field.name),
                Some((_, SelectItem::RowExpr { expr, .. })) => of_expr(expr),
                Some((i, _)) => format!("#{i}"),
                // (An ORDER BY expression arrives in parentheses, and in
                // them a condition is read that is not read bare.)
                None => crate::core::rql::expr::parse(crate::core::sql_scan::without_outer_parentheses(t), schema)
                    .map_or_else(|_| norm(t), |expr| of_expr(&expr)),
            }
        };
        if !order_terms.is_empty() {
            // PostgreSQL's rule: the sort starts with keys, in any order, and
            // is not past them while one is left (`DISTINCT ON (a, b) … ORDER
            // BY b, a, c`).
            let wanted: Vec<String> = keys.iter().map(|key| meant(key.as_str())).collect();
            let sorted: Vec<String> = order_terms.iter().map(|t| meant(t.token.as_str())).collect();
            let leading = sorted.iter().take_while(|t| wanted.contains(t)).count();
            if leading < sorted.len() && !wanted.iter().all(|key| sorted[..leading].contains(key)) {
                return Err("SELECT DISTINCT ON expressions must match initial ORDER BY expressions".to_string());
            }
        }
        for key in &keys {
            // By position, the item itself; read as the constant it looks
            // like, one row was left.
            if key.bytes().all(|b| b.is_ascii_digit()) {
                let named = output_item_named(key, &select_items).map(|i| &select_items[i]);
                distinct_on.push(match named {
                    Some(SelectItem::Column { field, .. }) => crate::core::rql::expr::Expr::Column(field.clone()),
                    Some(SelectItem::RowExpr { expr, .. }) => expr.clone(),
                    Some(_) => return Err(format!("DISTINCT ON key '{key}' could not be read")),
                    None => return Err(format!("DISTINCT ON position {key} is not in select list")),
                });
                continue;
            }
            let bare = column_name(key);
            let item_named = |i: &SelectItem| match i {
                SelectItem::Column { field, .. } => Some(crate::core::rql::expr::Expr::Column(field.clone())),
                SelectItem::RowExpr { expr, .. } => Some(expr.clone()),
                _ => None,
            };
            // A key naming an output column is that column, before any input
            // column of the name (`output_item_named`), as ORDER BY's is.
            let output = output_item_named(key, &select_items)
                .filter(|_| !key.trim().bytes().all(|b| b.is_ascii_digit()))
                .and_then(|i| item_named(&select_items[i]));
            let named = select_items.iter().find(|i| i.label().eq_ignore_ascii_case(bare)).and_then(item_named);
            let expr = match (output, named) {
                (Some(expr), _) => expr,
                (None, Some(expr)) if !schema.iter().any(|f| f.name.eq_ignore_ascii_case(bare) && !f.is_deleted) => expr,
                (_, _) => match crate::core::rql::expr::parse(key, schema) {
                    Ok(expr) => expr,
                    // A condition is a boolean key: `DISTINCT ON (a > 0)`.
                    Err(e) => match crate::core::rql::join::comparison_value(key, schema) {
                        Ok(Some(expr)) => expr,
                        _ => return Err(format!("DISTINCT ON key '{key}' could not be read: {e}")),
                    },
                },
            };
            distinct_on.push(expr);
        }
        if crate::core::rql::collated::may_compare(schema) {
            distinct_on = distinct_on.into_iter().map(|key| crate::core::rql::collated::as_a_group(key, schema)).collect();
        }
    }

    // Which select item each key names, if it names one (a position, or a
    // bare name that is an item's label): read before the positions become
    // labels, which the paths below look up among the input columns first.
    let order_outputs: Vec<Option<usize>> =
        order_terms.iter().map(|t| output_item_named(&t.token, &select_items)).collect();
    // `ORDER BY 2` names the second select item. Resolved before anything below
    // looks at a sort key, so every path sees an ordinary one.
    crate::core::rql::order_by::resolve_ordinals(
        &mut order_terms,
        &select_items
            .iter()
            .map(|i| i.label().to_string())
            .collect::<Vec<_>>(),
    )?;
    let order_terms = order_terms;
    // A computed item folds aggregates too, so it takes the aggregate path —
    // otherwise its expression would be evaluated against raw scanned rows,
    // before there is any aggregate result for it to read.
    let has_aggregate = select_items.iter().any(|i| {
        matches!(
            i,
            SelectItem::Aggregate { .. } | SelectItem::Computed { .. }
        )
    });

    // A grouping key is usually a stored column, but PostgreSQL also accepts
    // a select-list alias — `GROUP BY snapshot_at` where `snapshot_at` labels
    // `date_trunc('minute', created_at)` — and the expression written out.
    // Neither has a scanned column to read, so those become computed keys the
    // fold evaluates per row.
    let mut computed_group_keys: Vec<crate::core::rql::aggregate::ComputedKey> = Vec::new();
    let mut group_by: Vec<SchemaField> = match group_by_raw {
        None => Vec::new(),
        Some(list) => {
            // Virtual write_orders sit above every real field's, so a
            // computed key can never shadow a scanned column.
            let mut next_virtual = schema.iter().map(|f| f.write_order).max().unwrap_or(0) + 1;
            let mut out = Vec::new();
            // Split at top level only: an expression key may hold commas of
            // its own, as `date_trunc('minute', created_at)` does.
            for item_text in crate::core::rql::join::split_top_level_commas(list) {
                let item = item_text.trim();
                if let Some(field) = plain_group_column(item, schema) {
                    out.push(field.clone());
                    continue;
                }

                // A name that is no column may label a select item, and a
                // number is one by position: `GROUP BY 1`, as reporting tools
                // and ORMs write it.
                let labelled = match item.parse::<usize>() {
                    Ok(n) if n == 0 || n > select_items.len() => {
                        return Err(format!(
                            "GROUP BY position {} is not in the select list, which has {} item(s)",
                            n,
                            select_items.len()
                        ));
                    }
                    Ok(n) => Some(n - 1),
                    Err(_) => select_items
                        .iter()
                        .position(|s| s.label().eq_ignore_ascii_case(item.trim_matches('"'))),
                };
                if let Some(position) = labelled {
                    match &select_items[position] {
                        // An alias of a plain column groups by that column.
                        SelectItem::Column { field, .. } => {
                            out.push(field.clone());
                            continue;
                        }
                        SelectItem::RowExpr {
                            expr,
                            db_type,
                            label,
                        } => {
                            let field = SchemaField::new(
                                label.clone(),
                                db_type.clone(),
                                db_type.get_size(),
                                0,
                                next_virtual,
                                false,
                            );
                            next_virtual += 1;
                            computed_group_keys.push(crate::core::rql::aggregate::ComputedKey {
                                write_order: field.write_order,
                                wide: crate::core::rql::expr::output_is_wide(expr),
                                expr: expr.clone(),
                                schema: expr_reads(expr, schema),
                                item: Some(position),
                            });
                            out.push(field);
                            continue;
                        }
                        SelectItem::Aggregate { .. } | SelectItem::Computed { .. } => {
                            return Err(format!(
                                "aggregate functions are not allowed in GROUP BY ('{}')",
                                item
                            ));
                        }
                        // A constant puts every row in one group, and no
                        // rows in none: it stays a key, so that an empty
                        // table answers no row. The item gives its own value.
                        SelectItem::Literal { bytes, db_type, label } => {
                            use crate::core::{db_type::DbType, rql::expr::Expr};
                            let (expr, db_type) = match db_type {
                                DbType::NULL => (Expr::Null, DbType::STRING),
                                of => (Expr::Literal { bytes: bytes.clone(), db_type: of.clone() }, of.clone()),
                            };
                            let size = db_type.get_size();
                            let field = SchemaField::new(label.clone(), db_type, size, 0, next_virtual, false);
                            next_virtual += 1;
                            computed_group_keys.push(crate::core::rql::aggregate::ComputedKey {
                                write_order: field.write_order,
                                wide: crate::core::rql::expr::output_is_wide(&expr),
                                expr,
                                schema: Vec::new(),
                                item: None,
                            });
                            out.push(field);
                            continue;
                        }
                        _ => {
                            return Err(format!("cannot GROUP BY '{}'", item));
                        }
                    }
                }

                // The expression written out in the GROUP BY. When the select
                // list carries the same expression, the key echoes into that
                // item's output slot.
                // A condition is a key too, `GROUP BY n > 0`, `GROUP BY (a IS
                // NULL)`: its value TRUE, FALSE or NULL, built as the select
                // list builds the same item, so the two still match.
                let written_key = if crate::core::rql::expr::needs_evaluation(item) || looks_like_row_expression(item) {
                    crate::core::rql::expr::parse(item, schema).ok()
                } else {
                    None
                }
                .or_else(|| crate::core::rql::join::comparison_value(item, schema).ok().flatten());
                {
                    if let Some(parsed) = written_key {
                        // `Expr` has no equality of its own; its Debug form is
                        // structural, which is what matching two parses needs.
                        let written = format!("{:?}", parsed);
                        let matching = select_items.iter().position(|s| match s {
                            SelectItem::RowExpr { expr, .. } => format!("{:?}", expr) == written,
                            _ => false,
                        });
                        let db_type = crate::core::rql::expr::static_type(&parsed);
                        let label = matching
                            .map(|p| select_items[p].label().to_string())
                            .unwrap_or_else(|| item.to_string());
                        let key_schema = expr_reads(&parsed, schema);
                        let field = SchemaField::new(
                            label,
                            db_type.clone(),
                            db_type.get_size(),
                            0,
                            next_virtual,
                            false,
                        );
                        next_virtual += 1;
                        computed_group_keys.push(crate::core::rql::aggregate::ComputedKey {
                            write_order: field.write_order,
                            wide: crate::core::rql::expr::output_is_wide(&parsed),
                            expr: parsed,
                            schema: key_schema,
                            item: matching,
                        });
                        out.push(field);
                        continue;
                    }
                }

                return Err(format!("GROUP BY column '{}' not found in schema", item));
            }
            out
        }
    };

    // `json` has no equality to group by and no order to sort by.
    if distinct || !group_by.is_empty() || has_aggregate {
        crate::core::rql::aggregate::refuse_json_equality(
            &select_items,
            &group_by,
            &computed_group_keys,
            distinct && distinct_on.is_empty(),
        )?;
    }
    let is_json = |f: &SchemaField| f.literal_type() == crate::core::db_type::DbType::JSONTEXT;
    if schema.iter().any(|f| is_json(f) && !f.is_deleted) {
        // A list of plain columns or a `*` may be no items here.
        if distinct && distinct_on.is_empty() && select_items.is_empty() {
            let listed = crate::core::rql::join::split_top_level_commas(columns_part);
            let all = listed.iter().any(|item| item.trim() == "*" || item.trim().ends_with(".*"));
            let json = if all {
                schema.iter().any(|f| is_json(f) && !f.is_deleted)
            } else {
                listed.iter().any(|item| plain_group_column(split_alias(item.trim()).0, schema).is_some_and(is_json))
            };
            if json {
                return Err(crate::core::rql::set_ops::NO_JSON_EQUALITY.to_string());
            }
        }
        if distinct_on.iter().any(crate::core::rql::expr::yields_json_text) {
            return Err(crate::core::rql::set_ops::NO_JSON_EQUALITY.to_string());
        }
        for (term, output) in order_terms.iter().zip(&order_outputs) {
            let json = match output {
                Some(at) => select_items[*at].declared_type() == crate::core::db_type::DbType::JSONTEXT,
                None => plain_group_column(&term.token, schema).is_some_and(is_json),
            };
            if json {
                return Err(crate::core::rql::set_ops::NO_JSON_ORDER.to_string());
            }
        }
    }

    // What makes a query grouped is a GROUP BY, not an aggregate in the select
    // list. `SELECT city FROM t GROUP BY city` is a DISTINCT and perfectly
    // legal, and so is putting the only aggregate in the HAVING —
    // `GROUP BY city HAVING count(*) > 1`. Both used to be rejected. The fold
    // needs no special case: it already emits the grouping key for a plain
    // column, so a plan whose items are all keys yields one row per group.
    // Grouping by a column with a nondeterministic collation groups by its
    // key (`collation::group_by_keys`); a `SELECT DISTINCT` of plain columns
    // over one is that grouping.
    let as_distinct = distinct && !has_aggregate && group_by.is_empty() && distinct_on.is_empty();
    let grouped_distinct =
        crate::core::rql::collation::group_by_keys(&mut group_by, &mut select_items, schema, as_distinct);
    // A computed key is text under such a collation too.
    crate::core::rql::collated::group_by_computed_keys(&mut computed_group_keys, &mut select_items, schema);
    // Sorted by a `uuid` in SQL Server's order: the groups sort by it.
    let grouped_distinct = grouped_distinct
        || (crate::core::rql::collation::any_order(schema)
            && crate::core::rql::collation::guid_group_order(
                &mut group_by,
                &mut select_items,
                schema,
                as_distinct && !grouped_distinct,
                &order_terms,
            ));
    let distinct = distinct && !grouped_distinct;
    // A DISTINCT left over a plain column with a nondeterministic collation
    // (beside an expression, which compares by its bytes) would tell its
    // spellings apart.
    if distinct
        && let Some(f) = select_items.iter().find_map(|i| match i {
            SelectItem::Column { field, .. } if !crate::core::rql::collation::of(&field.name, schema).is_binary() => Some(field),
            _ => None,
        })
    {
        let refusal = format!(
            "SELECT DISTINCT over column \"{}\" beside an expression, which has a case-insensitive collation, is not supported yet",
            f.name
        );
        // As the grouping it is: `SELECT DISTINCT c, expr FROM …` is `SELECT
        // c, expr FROM … GROUP BY c, expr`, which groups the column by its
        // key (`collation::group_by_keys`). Refused before, which protocheck's
        // TDS queries hit 8 times in one run.
        return match distinct_as_grouping(sql, select_end, from_start, [order_pos, limit_pos, offset_pos, union_pos]) {
            Some(grouped) => parse_select_query(
                &QueryPurpose::QueryRows(crate::core::rql::lexer_s1::QueryRowsData {
                    table_name: match query_purpose {
                        QueryPurpose::QueryRows(q) => q.table_name.clone(),
                        _ => String::new(),
                    },
                    query: grouped,
                }),
                schema,
            )
            .map_err(|_| refusal),
            None => Err(refusal),
        };
    }
    // Nor would one of an expression under such a collation (`DISTINCT name ||
    // 'x'`) group its spellings. The front ends' rules for these are their own.
    if distinct
        && distinct_on.is_empty()
        && let Some(label) = select_items.iter().find_map(|i| match i {
            SelectItem::RowExpr { expr, label, .. } => {
                crate::core::rql::collated::grouped_under(expr, schema).map(|_| label.clone())
            }
            _ => None,
        })
    {
        let grouped = distinct_as_grouping(sql, select_end, from_start, [order_pos, limit_pos, offset_pos, union_pos]).map(|query| {
            let table_name = match query_purpose {
                QueryPurpose::QueryRows(q) => q.table_name.clone(),
                _ => String::new(),
            };
            parse_select_query(&QueryPurpose::QueryRows(crate::core::rql::lexer_s1::QueryRowsData { table_name, query }), schema)
        });
        match grouped {
            Some(Ok(plan)) => return Ok(plan),
            _ if crate::core::statement_clock::front_end() => {}
            _ => {
                return Err(format!(
                    "SELECT DISTINCT of \"{label}\", which has a case-insensitive collation, is not supported yet in this query"
                ));
            }
        }
    }
    let is_grouped = has_aggregate || !group_by.is_empty();
    // A key naming an output column sorts by that column's value
    // (`output_item_named`). A plain column item sorts by its source column,
    // which every path below reads; a computed one by its expression
    // (`output_exprs`), and a window by its value (`output_windows`). A
    // grouped query resolves its keys against its output already.
    let mut order_terms = order_terms;
    let mut output_exprs: Vec<Option<crate::core::rql::expr::Expr>> = vec![None; order_terms.len()];
    let mut output_windows: Vec<Option<usize>> = vec![None; order_terms.len()];
    if !is_grouped {
        for (k, term) in order_terms.iter_mut().enumerate() {
            let Some(position) = order_outputs.get(k).copied().flatten() else { continue };
            match &select_items[position] {
                SelectItem::Column { field, .. } => term.token = format!("\"{}\"", field.name),
                SelectItem::RowExpr { expr, .. } => output_exprs[k] = Some(crate::core::rql::collated::sorted_by(expr.clone(), schema)),
                SelectItem::Window { .. } => output_windows[k] = Some(position),
                _ => {}
            }
        }
    }
    let by_output = output_exprs.iter().any(Option::is_some) || output_windows.iter().any(Option::is_some);
    // Columns with a nondeterministic collation sort by their key; what
    // would compare them by their bytes is refused (`collation::plan_single`).
    let original: Vec<String> = order_terms.iter().map(|t| t.token.clone()).collect();
    let order_terms =
        crate::core::rql::collation::plan_single(columns_part, schema, order_terms, &group_by, is_grouped, distinct)?;
    // A collation's key term goes in before the term it sorts (each term
    // kept): what each original term reads moves with it, and a key term
    // reads its column. Indexed by the old positions, a key
    // term took the next term's output, and the last ran past the end.
    if order_terms.len() != original.len() {
        let (mut exprs, mut windows) = (Vec::with_capacity(order_terms.len()), Vec::with_capacity(order_terms.len()));
        // (A column's own term comes after all the others.)
        let mut left: Vec<usize> = (0..original.len()).collect();
        for term in &order_terms {
            if let Some(k) = left.iter().position(|at| original[*at] == term.token) {
                let at = left.remove(k);
                exprs.push(output_exprs[at].take());
                windows.push(output_windows[at]);
            } else {
                exprs.push(None);
                windows.push(None);
            }
        }
        output_exprs = exprs;
        output_windows = windows;
    }
    crate::core::rql::collation::mark_aggregates(&mut select_items, schema);

    // HAVING with nothing to group by is the whole table as one group, which
    // only means something if there is an aggregate to test.
    if having_raw.is_some() && !is_grouped {
        return Err("HAVING requires an aggregate in the SELECT list".to_string());
    }
    if let Some(text) = having_raw.as_deref() {
        crate::core::rql::collation::refuse_in_having(text, schema)?;
    }

    // Every non-aggregate select item of a grouped query must be a grouping
    // key; otherwise its value is not determined by the group.
    //
    // Unless the column is functionally dependent on the grouping (PostgreSQL
    // since 9.1): grouping by a column that is unique and NOT NULL makes each
    // group one row, so every other column of the relation is determined.
    // Django's `.annotate()` and Rails' `group(:id)` emit exactly
    // `SELECT a.id, a.name, COUNT(*) … GROUP BY a.id`, which was refused. Such a
    // column is appended to the group key rather than trusted to be constant:
    // the result is the same when the key really is unique, and still a
    // correct grouping if it ever is not.
    let determined_by_key = group_by
        .iter()
        .filter(|g| {
            !computed_group_keys
                .iter()
                .any(|k| k.write_order == g.write_order)
        })
        .any(|g| determines_its_relation(g, schema));
    if is_grouped {
        // A column read beside aggregates inside one item (`parse_computed_item`)
        // has one value in a group only when it is a grouping key.
        for item in &select_items {
            let SelectItem::Computed { expr, .. } = item else { continue };
            for field in crate::core::rql::expr::columns_of(expr) {
                if field.name.starts_with(crate::core::rql::aggregate::COMPUTED_INPUT_PREFIX)
                    || determined_by_key
                    || is_a_key(&field, &group_by, &computed_group_keys)
                {
                    continue;
                }
                return Err(format!(
                    "column \"{}\" must appear in the GROUP BY clause or be used in an aggregate function",
                    field.name
                ));
            }
        }
        // A row expression that reads no column (`upper('x')`, `now()::date`,
        // `1 + 2`) is the same for every group, as PostgreSQL allows it
        // beside an aggregate: evaluated once into a constant. It was refused
        // as a column that "must appear in GROUP BY".
        for position in 0..select_items.len() {
            let SelectItem::RowExpr { expr, label, .. } = &select_items[position] else { continue };
            if !crate::core::rql::expr::columns_of(expr).is_empty()
                || computed_group_keys.iter().any(|k| k.item == Some(position))
            {
                continue;
            }
            let row = crate::core::row::row::Row::default();
            let value = crate::core::rql::expr::eval(expr, &row, &[])?;
            let (bytes, db_type) = match crate::core::rql::zoned::kept(value, expr) {
                crate::core::rql::expr::Value::Data { bytes, db_type } => (bytes, db_type),
                crate::core::rql::expr::Value::Null => (Vec::new(), crate::core::rql::expr::null_constant_type(expr)),
            };
            let label = label.clone();
            select_items[position] = SelectItem::Literal { bytes, db_type, label };
        }
        // An expression over grouping keys only (`r * 3`, `upper(name)` with
        // `GROUP BY r, name`) has one value per group, as PostgreSQL allows:
        // it becomes a key of its own, which groups nothing finer and is
        // echoed into its slot. It was refused as a column that "must appear
        // in GROUP BY", the commonest shape of a grouped report.
        let mut next_virtual = group_by
            .iter()
            .map(|g| g.write_order)
            .chain(schema.iter().map(|f| f.write_order))
            .max()
            .unwrap_or(0)
            + 1;
        for position in 0..select_items.len() {
            let SelectItem::RowExpr { expr, db_type, label } = &select_items[position] else { continue };
            if computed_group_keys.iter().any(|k| k.item == Some(position)) {
                continue;
            }
            let reads = crate::core::rql::expr::columns_of(expr);
            // A column with a case-insensitive collation is grouped by its
            // companion (`CASE role WHEN 'Admin' …`, `upper(role)` with
            // `GROUP BY role`: Grafana's role counts on MySQL). The
            // expression becomes a key of its own, so spellings it tells
            // apart are two groups, never one group's rows mixed.
            let grouped = |f: &SchemaField| {
                is_a_key(f, &group_by, &computed_group_keys)
                    || crate::core::rql::collation::companion(&f.name, &schema[..])
                        .is_some_and(|(c, _)| group_by.iter().any(|g| g.write_order == c.write_order))
            };
            if reads.is_empty() || !(reads.iter().all(grouped) || determined_by_key) {
                continue;
            }
            let field = SchemaField::new(label.clone(), db_type.clone(), db_type.get_size(), 0, next_virtual, false);
            next_virtual += 1;
            computed_group_keys.push(crate::core::rql::aggregate::ComputedKey {
                write_order: field.write_order,
                wide: crate::core::rql::expr::output_is_wide(expr),
                expr: expr.clone(),
                schema: expr_reads(expr, schema),
                item: Some(position),
            });
            group_by.push(field);
        }
        crate::core::rql::collated::group_by_computed_keys(&mut computed_group_keys, &mut select_items, schema);
        for (position, item) in select_items.iter().enumerate() {
            match item {
                SelectItem::Column { field, label: _ } => {
                    if !group_by.iter().any(|g| g.write_order == field.write_order) {
                        if determined_by_key {
                            group_by.push(field.clone());
                            continue;
                        }
                        return Err(format!(
                            "column \"{}\" must appear in the GROUP BY clause or be used in an aggregate function",
                            field.name
                        ));
                    }
                }
                // A row expression is evaluated per input row, so in a
                // grouped query it is only determined when it is itself a
                // grouping key. Refused rather than emitted empty: an empty
                // value here is a silent wrong answer.
                SelectItem::RowExpr { expr, label, .. } => {
                    if !computed_group_keys.iter().any(|k| k.item == Some(position)) {
                        // The first column it reads that is no key, as
                        // PostgreSQL names it.
                        let column = crate::core::rql::expr::columns_of(expr)
                            .into_iter()
                            .find(|f| !is_a_key(f, &group_by, &computed_group_keys))
                            .map_or_else(|| label.clone(), |f| f.name);
                        return Err(format!(
                            "column \"{column}\" must appear in the GROUP BY clause or be used in an aggregate function"
                        ));
                    }
                }
                _ => {}
            }
        }
    }

    // Parsed above, before WHERE was rewritten; its plain-column terms are
    // already part of the WHERE clause.
    let having = having_split.and_then(|split| split.having);

    let aggregate = if is_grouped {
        Some(crate::core::rql::aggregate::AggregatePlan {
            items: select_items.clone(),
            group_by: group_by.clone(),
            computed_keys: computed_group_keys.clone(),
            having,
            order_by: {
                // A group can only be sorted by something the fold produced:
                // the input rows are gone by then.
                let mut keys = Vec::with_capacity(order_terms.len());
                // A call or an expression is the item written as it is, when
                // one is: `sum(a), sum(b * 2) … ORDER BY sum(b * 2)` sorted
                // by the first sum.
                let written: Vec<String> = if order_terms.iter().any(|t| t.token.contains('(')) {
                    crate::core::rql::lexer_ct::split_definitions(columns_part)
                        .iter()
                        .map(|item| crate::core::rql::join::key_spelling(split_alias(item.trim()).0))
                        .collect()
                } else {
                    Vec::new()
                };
                // Two unaliased items share a label (`to_char(d, …)` and
                // `to_char(ts, …)` are both "to_char"): a key naming the
                // second by its position carries the position, which the
                // label would have turned into the first.
                let positions: Option<&[Option<usize>]> =
                    (order_outputs.len() == order_terms.len()).then_some(&order_outputs[..]);
                for (k, term) in order_terms.iter().enumerate() {
                    if let Some(position) = positions.and_then(|p| p[k]) {
                        let label = select_items[position].label();
                        if select_items.iter().filter(|i| i.label() == label).count() > 1 {
                            keys.push((
                                crate::core::rql::aggregate::output_position_key(position),
                                term.descending,
                                term.nulls_first,
                            ));
                            continue;
                        }
                    }
                    // (A star is one entry and several items.)
                    if written.len() == select_items.len() && term.token.contains('(') {
                        let spelled = crate::core::rql::join::key_spelling(&term.token);
                        if let Some(position) = written.iter().position(|w| *w == spelled) {
                            keys.push((
                                crate::core::rql::aggregate::output_key(position, &select_items),
                                term.descending,
                                term.nulls_first,
                            ));
                            continue;
                        }
                    }
                    // `NULLS FIRST`/`LAST` is carried through: the fold's
                    // sort reads NULL-ness from each output cell's type.
                    let label = match resolve_output_label(&term.token, &select_items)
                        .or_else(|| crate::core::rql::aggregate::resolve_order_text(&term.token, columns_part, &select_items))
                    {
                        Some(label) => label,
                        // No GROUP BY: one row, which no aggregate reorders.
                        None if group_by.is_empty()
                            && computed_group_keys.is_empty()
                            && crate::core::rql::distinct_on::calls_an_aggregate(&term.token) =>
                        {
                            continue;
                        }
                        None => return Err(format!("ORDER BY term '{}' is not in the SELECT list", term.token)),
                    };
                    keys.push((label, term.descending, term.nulls_first));
                }
                keys
            },
            limit: original_limit,
            offset,
        })
    } else {
        None
    };

    // The scan fetches whatever the fold reads: every grouping key and every
    // aggregate argument.
    let mut literal_slots: Vec<(usize, Vec<u8>, crate::core::db_type::DbType)> = Vec::new();
    let mut scalar_slots: Vec<(
        usize,
        crate::core::rql::aggregate::ScalarFunc,
        crate::core::db_type::DbType,
    )> = Vec::new();
    for (position, item) in select_items.iter().enumerate() {
        if let SelectItem::Literal { bytes, db_type, .. } = item {
            literal_slots.push((position, bytes.clone(), db_type.clone()));
        }
        if let SelectItem::Scalar { func, db_type, .. } = item {
            scalar_slots.push((position, *func, db_type.clone()));
        }
    }

    // A statement of nothing but constants still needs the scan to produce one
    // row per input row, so it fetches the narrowest column available.
    let all_literals = !select_items.is_empty()
        && select_items
            .iter()
            .all(|i| matches!(i, SelectItem::Literal { .. } | SelectItem::Scalar { .. }));

    // A window reads columns the projection may not name — the partition and
    // order keys — and the scan is the only chance to fetch them.
    let mut window_slots: Vec<(usize, crate::core::rql::window::WindowSpec)> = Vec::new();
    for (position, item) in select_items.iter().enumerate() {
        if let SelectItem::Window { spec, .. } = item {
            window_slots.push((position, spec.clone()));
        }
    }

    // Row expressions occupy output slots no fetched column fills, and are
    // evaluated per row against the values the scan returned.
    let mut expr_slots: Vec<(
        usize,
        crate::core::rql::expr::Expr,
        crate::core::db_type::DbType,
    )> = Vec::new();
    for (position, item) in select_items.iter().enumerate() {
        if let SelectItem::RowExpr { expr, db_type, .. } = item {
            expr_slots.push((position, expr.clone(), db_type.clone()));
        }
    }

    let requested_columns: Vec<String> = if is_grouped {
        let mut cols: Vec<String> = Vec::new();
        for f in &group_by {
            // A computed key's field is virtual — no scan can fetch it. What
            // the scan must fetch is every column its expression reads.
            if let Some(key) = computed_group_keys
                .iter()
                .find(|k| k.write_order == f.write_order)
            {
                for kf in &key.schema {
                    if !cols.iter().any(|c| c == &kf.name) {
                        cols.push(kf.name.clone());
                    }
                }
                continue;
            }
            if !cols.iter().any(|c| c == &f.name) {
                cols.push(f.name.clone());
            }
        }
        for item in &select_items {
            match item {
                SelectItem::Aggregate {
                    arg,
                    filter,
                    arg_expr,
                    call,
                    ..
                } => {
                    match arg_expr {
                        // A computed argument's `arg` names the expression, not
                        // a column — what has to be fetched is what it reads.
                        Some(argument) => {
                            for f in &argument.schema {
                                if !cols.iter().any(|c| c == &f.name) {
                                    cols.push(f.name.clone());
                                }
                            }
                        }
                        None => {
                            if let Some(f) = arg {
                                if !cols.iter().any(|c| c == &f.name) {
                                    cols.push(f.name.clone());
                                }
                            }
                        }
                    }
                    // `FILTER (WHERE status = …)` reads a column the aggregate
                    // itself does not, and the fold sees only what the scan
                    // returned — so without this the condition tested a column
                    // that was not there, read as NULL, and rejected every row.
                    // An ORDER BY inside the call reads its keys the same way.
                    let keys = call.iter().flat_map(|c| c.order.iter()).flat_map(|k| k.schema.iter());
                    for f in filter.iter().flat_map(|f| f.schema.iter()).chain(keys) {
                        if !cols.iter().any(|c| c == &f.name) {
                            cols.push(f.name.clone());
                        }
                    }
                }
                // A computed item's aggregates read columns too, and the scan
                // is the only chance to fetch them: the fold sees whatever the
                // scan returned, so a column missed here reads back as NULL.
                SelectItem::Computed { inputs, .. } => {
                    for input in inputs {
                        // A computed argument's field names the expression;
                        // what it reads is what the scan fetches.
                        let mut reads: Vec<&SchemaField> = match &input.arg_expr {
                            Some(argument) => argument.schema.iter().collect(),
                            None => input.arg.iter().collect(),
                        };
                        reads.extend(input.filter.iter().flat_map(|f| f.schema.iter()));
                        reads.extend(input.call.iter().flat_map(|c| c.order.iter()).flat_map(|k| k.schema.iter()));
                        for f in reads {
                            if !cols.iter().any(|c| c == &f.name) {
                                cols.push(f.name.clone());
                            }
                        }
                    }
                }
                _ => {}
            }
        }
        // Every column a HAVING aggregate reads: its argument (or what a
        // computed argument reads) and what its FILTER reads.
        if let Some(h) = aggregate.as_ref().and_then(|a| a.having.as_ref()) {
            for item in &h.aggregates {
                if let SelectItem::Aggregate {
                    arg,
                    filter,
                    arg_expr,
                    ..
                } = item
                {
                    let mut names: Vec<&str> = Vec::new();
                    match arg_expr {
                        Some(argument) => names.extend(argument.schema.iter().map(|f| f.name.as_str())),
                        None => names.extend(arg.iter().map(|f| f.name.as_str())),
                    }
                    if let Some(filter) = filter {
                        names.extend(filter.schema.iter().map(|f| f.name.as_str()));
                    }
                    for name in names {
                        if !cols.iter().any(|c| c == name) {
                            cols.push(name.to_string());
                        }
                    }
                }
            }
        }
        // `SELECT COUNT(*)` reads no column at all, but the scan still has to
        // fetch something per row for the fold to have rows to count. A live
        // column (`placeholder_column`): a dropped one is not found by name,
        // and on an empty table, where DROP COLUMN rewrites nothing, its
        // tombstone is still the first field.
        if cols.is_empty() {
            if let Some(f) = placeholder_column(schema, |f| f.write_order) {
                cols.push(f.name.clone());
            }
        }
        cols
    } else if columns_part.trim() == "*" {
        crate::core::rql::nullable::visible_fields(schema)
            .into_iter()
            .map(|f| f.name)
            .collect()
    } else {
        let mut cols: Vec<String> = select_items
            .iter()
            .filter_map(|i| match i {
                SelectItem::Column { field, .. } => Some(field.name.clone()),
                SelectItem::Literal { .. }
                | SelectItem::Scalar { .. }
                // A row expression fills its own output slot; the columns it
                // reads are added separately below.
                | SelectItem::RowExpr { .. }
                // A window fills its own slot; the columns it reads are added
                // to the fetch list below.
                | SelectItem::Window { .. } => None,
                SelectItem::Aggregate { .. } | SelectItem::Computed { .. } => {
                    unreachable!("aggregates handled above")
                }
            })
            .collect();
        // Every column a row expression reads has to be scanned: `eval` looks
        // them up in the fetched row, and one that was never fetched is
        // indistinguishable there from one that is NULL.
        for (_, spec) in &window_slots {
            for field in spec.columns() {
                if !cols.iter().any(|c| c == &field.name) {
                    cols.push(field.name.clone());
                }
            }
        }
        for item in &select_items {
            if let SelectItem::RowExpr { expr, .. } = item {
                for field in crate::core::rql::expr::columns_of(expr) {
                    if !cols.iter().any(|c| c == &field.name) {
                        cols.push(field.name.clone());
                    }
                    // The nullability companion too, or a NULL reads back as
                    // the column's zero value.
                    if let Some(flag) = crate::core::rql::nullable::flag_field(&field.name, schema)
                    {
                        if !cols.iter().any(|c| c == &flag.name) {
                            cols.push(flag.name.clone());
                        }
                    }
                }
            }
        }
        if all_literals {
            if let Some(f) = placeholder_column(schema, |f| f.size) {
                cols.push(f.name.clone());
            }
        }
        cols
    };

    // Extract columns needed for WHERE clause evaluation
    let where_columns = extract_where_columns(where_part, schema);

    let schema_calc = SchemaCalculator::default();

    // The sort key is read back out of the fetched row, so a column that is
    // ordered by but not selected still has to be fetched. It goes after the
    // visible columns and is trimmed off before the rows are sent.
    let visible_columns = requested_columns.len();

    // A predicate reading a column the projection does not means the scan has
    // to fetch it, and it comes back in the row alongside the requested ones.
    let predicate_needs_extra_columns =
        extract_where_columns(where_part, schema)
            .iter()
            .any(|name| {
                !requested_columns
                    .iter()
                    .any(|c| c.eq_ignore_ascii_case(name))
            });

    let mut requested_columns = requested_columns;

    // A nullable column's value alone cannot say whether it is `NULL` — the
    // stored bytes for a `NULL` are indistinguishable from a real zero or empty
    // string. Its companion is fetched alongside and trimmed off afterwards.
    let mut null_flag_positions: Vec<Option<usize>> = Vec::with_capacity(visible_columns);
    if aggregate.is_none() {
        for name in requested_columns.clone().iter() {
            match crate::core::rql::nullable::flag_field(name, schema) {
                None => null_flag_positions.push(None),
                Some(flag) => {
                    let pos = match requested_columns.iter().position(|c| c == &flag.name) {
                        Some(p) => p,
                        None => {
                            requested_columns.push(flag.name.clone());
                            requested_columns.len() - 1
                        }
                    };
                    null_flag_positions.push(Some(pos));
                }
            }
        }
    }

    // A sort key the scan can handle is a plain schema column with no explicit
    // NULLS placement; anything else — an expression, a select alias, or a
    // NULLS FIRST/LAST — is evaluated and sorted after the scan instead.
    let scan_can_sort = !by_output && order_terms.iter().all(|term| {
        term.nulls_first.is_none() && {
            let bare = column_name(&term.token);
            // A nullable key is allowed now: the scan fetches its `__null_x`
            // companion (below) and the sort reads it, so a stored NULL is no
            // longer byte-compared as the type's zeroes. Routing these to the
            // expression path instead meant the scan ran unbounded — it is
            // handed no limit there — so `ORDER BY <nullable> LIMIT 3` had to
            // materialise every matching row to return three.
            schema
                .iter()
                .any(|f| f.name.eq_ignore_ascii_case(bare) && !f.is_deleted)
        }
    });
    let mut order_expressions: Vec<(crate::core::rql::expr::Expr, bool, Option<bool>)> = Vec::new();
    let mut window_order: Vec<(WindowOrderKey, bool, Option<bool>)> = Vec::new();

    // An aggregate query sorts, limits and offsets its own output after the
    // fold, so none of the three is handed to the scan. Passing a limit down
    // would additionally enable early scan termination, which would truncate
    // the *input* rows and silently produce a wrong aggregate.
    let (order_by, limit, offset) = if is_grouped {
        (None, None, None)
    } else if distinct && !by_output {
        // Ordering still helps — deduplication preserves the first occurrence,
        // so a sorted input yields sorted output — but a row cap applied before
        // the duplicates are removed would return too few rows.
        let order_by = resolve_order_spec(&order_terms, schema)?;

        // A key outside the SELECT list cannot be fetched here: an extra column
        // would make otherwise identical rows distinct and defeat the
        // deduplication. The sort would then find nothing to read and return
        // the rows unordered, so the statement is refused instead — the same
        // answer PostgreSQL gives.
        if let Some(order_spec) = order_by.as_deref() {
            for (name, _) in crate::core::rql::order_by::parse_spec(order_spec) {
                if !requested_columns
                    .iter()
                    .any(|c| c.eq_ignore_ascii_case(&name))
                {
                    return Err("for SELECT DISTINCT, ORDER BY expressions must appear in select list".to_string());
                }
            }
        }

        // The offset is kept even though the limit is not: the executor
        // applies both *after* deduplicating (its `distinct` skip/take), which
        // is where PostgreSQL applies them. Passing `None` here dropped the
        // clause, so `DISTINCT … OFFSET n` silently returned page one.
        (order_by, None, offset)
    } else if scan_can_sort {
        let order_by = resolve_order_spec(&order_terms, schema)?;

        // Every sort key is read back out of the fetched row, so one that was
        // not selected still has to be fetched.
        if let Some(order_spec) = order_by.as_deref() {
            for (name, _) in crate::core::rql::order_by::parse_spec(order_spec) {
                // A nullable key is only sortable with its companion in the
                // row, so the companion is fetched too. Both ride after the
                // visible columns and are trimmed before the client sees the
                // row, exactly as an unselected sort key already was.
                if let Some(flag) = crate::core::rql::nullable::flag_field(&name, schema) {
                    if !requested_columns
                        .iter()
                        .any(|c| c.eq_ignore_ascii_case(&flag.name))
                    {
                        requested_columns.push(flag.name.clone());
                    }
                }
                if !requested_columns
                    .iter()
                    .any(|c| c.eq_ignore_ascii_case(&name))
                {
                    requested_columns.push(name);
                }
            }
        }

        // Under DISTINCT ON the limit counts kept rows, so the scan is not
        // bounded by it (the executor takes `written_limit` after the keys).
        (order_by, if distinct_on.is_empty() { limit } else { None }, offset)
    } else {
        // `ORDER BY NULLIF(data->>'2', '')::date ASC NULLS FIRST` — the shape
        // an application sorting on a document field emits. The keys resolve
        // to expressions; the scan runs unsorted and UNBOUNDED (a limit would
        // cut rows before the sort decided which ones belong in the page),
        // and the executor evaluates, sorts and pages.
        // Under DISTINCT a key must be an output column, as the arm above
        // requires of a stored one: the columns the select list reads, before
        // any key's are added below.
        let selected_columns = requested_columns.clone();
        for (k, term) in order_terms.iter().enumerate() {
            let bare = column_name(&term.token);
            if let Some(position) = output_windows[k] {
                window_order.push((WindowOrderKey::Window(position), term.descending, term.nulls_first));
                continue;
            }
            if let Some(expr) = output_exprs[k].clone() {
                for f in expr_reads(&expr, schema) {
                    if !requested_columns.iter().any(|c| c.eq_ignore_ascii_case(&f.name)) {
                        requested_columns.push(f.name.clone());
                    }
                }
                order_expressions.push((expr, term.descending, term.nulls_first));
                continue;
            }
            if distinct && !selected_columns.iter().any(|c| c.eq_ignore_ascii_case(bare)) {
                return Err("for SELECT DISTINCT, ORDER BY expressions must appear in select list".to_string());
            }
            let window_item = select_items.iter().position(|s| {
                matches!(s, SelectItem::Window { .. }) && s.label().eq_ignore_ascii_case(bare)
            });
            let named_column = schema.iter().any(|f| f.name.eq_ignore_ascii_case(bare) && !f.is_deleted);
            if let (Some(position), false) = (window_item, named_column) {
                // A window's value exists only once every row is in: the
                // whole ORDER BY is sorted then (`window_order`).
                window_order.push((WindowOrderKey::Window(position), term.descending, term.nulls_first));
                continue;
            }
            let expr = if let Some(field) = schema
                .iter()
                .find(|f| f.name.eq_ignore_ascii_case(bare) && !f.is_deleted)
            {
                crate::core::rql::expr::Expr::Column(field.clone())
            } else if let Some(item) = select_items
                .iter()
                .find(|s| s.label().eq_ignore_ascii_case(bare))
            {
                // A select alias sorts by what the item computes.
                match item {
                    SelectItem::Column { field, .. } => {
                        crate::core::rql::expr::Expr::Column(field.clone())
                    }
                    SelectItem::RowExpr { expr, .. } => expr.clone(),
                    _ => return Err(format!("ORDER BY '{}' cannot be sorted here", term.token)),
                }
            } else {
                match crate::core::rql::expr::parse(&term.token, schema) {
                    Ok(expr) => expr,
                    // PostgreSQL's own refusal, unwrapped, as the select list
                    // and WHERE report it.
                    Err(e) if e.starts_with("operator does not exist") => return Err(e),
                    Err(e) => {
                        // A condition sorts as the boolean it is: `ORDER BY
                        // a > 0` (false before true, NULL last).
                        let mut inner = term.token.trim();
                        while inner.starts_with('(')
                            && crate::core::rql::expr::matching_paren(inner, 0) == Some(inner.len() - 1)
                        {
                            inner = inner[1..inner.len() - 1].trim();
                        }
                        match crate::core::rql::join::comparison_value(inner, schema) {
                            Ok(Some(expr)) => expr,
                            _ => {
                                return Err(format!(
                                    "ORDER BY term '{}' is not a column and could not be read as an expression: {}",
                                    term.token, e
                                ));
                            }
                        }
                    }
                }
            };
            // The columns the key reads (with their NULL companions) ride
            // after the visible ones and are trimmed before the client sees
            // the row — the same trick a plain unselected sort key uses.
            for f in expr_reads(&expr, schema) {
                if !requested_columns
                    .iter()
                    .any(|c| c.eq_ignore_ascii_case(&f.name))
                {
                    requested_columns.push(f.name.clone());
                }
            }
            order_expressions.push((expr, term.descending, term.nulls_first));
        }
        // With a window key anywhere, every key is sorted at the window
        // stage, in the order written, and nothing before it.
        if !window_order.is_empty() {
            let mut all: Vec<(WindowOrderKey, bool, Option<bool>)> = Vec::with_capacity(order_terms.len());
            let mut windows = std::mem::take(&mut window_order).into_iter();
            let mut exprs = std::mem::take(&mut order_expressions).into_iter();
            for (k, term) in order_terms.iter().enumerate() {
                let bare = column_name(&term.token);
                // As the loop above decided it: an output window first, an
                // output expression never, else a window label no column has.
                let is_window = output_windows[k].is_some()
                    || (output_exprs[k].is_none()
                        && select_items
                            .iter()
                            .any(|s| matches!(s, SelectItem::Window { .. }) && s.label().eq_ignore_ascii_case(bare))
                        && !schema.iter().any(|f| f.name.eq_ignore_ascii_case(bare) && !f.is_deleted));
                let next = if is_window {
                    windows.next()
                } else {
                    exprs.next().map(|(e, d, n)| (WindowOrderKey::Expr(e), d, n))
                };
                all.extend(next);
            }
            window_order = all;
        }
        (None, None, offset)
    };

    // DISTINCT ON's keys are evaluated on the row as fetched, before the
    // columns only they read are trimmed off.
    if !distinct_on.is_empty() {
        if !window_order.is_empty() {
            return Err("SELECT DISTINCT ON with an ORDER BY over a window function is not supported yet".to_string());
        }
        for expr in &distinct_on {
            for f in expr_reads(expr, schema) {
                if !requested_columns.iter().any(|c| c.eq_ignore_ascii_case(&f.name)) {
                    requested_columns.push(f.name.clone());
                }
            }
        }
    }

    // Build requested_row_fetch for SELECT columns
    let mut requested_columns_fetching_data = SmallVec::new();
    for col in &requested_columns {
        let field = schema
            .iter()
            .find(|f| {
                !f.is_deleted
                    && simd_compare_strings(
                        f.name.as_bytes(),
                        col.as_bytes(),
                        &ComparerOperation::Equals,
                    )
            })
            .ok_or_else(|| format!("Column '{}' not found in schema", col))?;
        let offset = schema_calc.calculate_schema_offset(&field.name, schema);
        requested_columns_fetching_data.push(ColumnFetchingData {
            column_offset: offset.0,
            column_type: field.db_type.physical(),
            size: field.size,
            schema_id: offset.1,
        });
    }

    // Build query_row_fetch for WHERE clause columns
    let mut query_columns_fetching_data = SmallVec::new();
    for col_name in &where_columns {
        let field = schema
            .iter()
            .find(|f| {
                !f.is_deleted
                    && simd_compare_strings(
                        f.name.as_bytes(),
                        col_name.as_bytes(),
                        &ComparerOperation::Equals,
                    )
            })
            .ok_or_else(|| format!("WHERE column '{}' not found in schema", col_name))?;
        let offset = schema_calc.calculate_schema_offset(&field.name, schema);
        query_columns_fetching_data.push(ColumnFetchingData {
            column_offset: offset.0,
            column_type: field.db_type.physical(),
            size: field.size,
            schema_id: offset.1,
        });
    }

    let query_rows = QueryRows {
        table_name: table_part.to_string(),
        query_row_fetch: RowFetch {
            columns_fetching_data: query_columns_fetching_data,
        },
        requested_row_fetch: RowFetch {
            columns_fetching_data: requested_columns_fetching_data,
        },
        where_clause: where_part.to_string(),
        limit,
        order_by,
        offset,
        // An ORDER BY sorted at the window stage reads its keys there, from
        // the row as fetched: nothing is cut before it (the stage truncates
        // to the select list once its values are in). Cut at the visible
        // columns, a key on a column not selected read NULL in every row, and
        // `ORDER BY user_id, rnk` sorted by `rnk` alone.
        visible_columns: if window_order.iter().any(|(k, _, _)| matches!(k, WindowOrderKey::Expr(_))) && distinct_on.is_empty() {
            requested_columns.len()
        } else {
            visible_columns
        },
        order_expressions,
        window_order,
        aggregate,
        distinct,
        distinct_on,
        written_limit: original_limit,
        null_flag_positions,
        literal_slots,
        scalar_slots,
        expr_slots,
        window_slots,
        predicate_needs_extra_columns,
        row_lock,
        select_items: select_items.into(),
    };

    // A row lock names table rows, and these produce rows that are not one
    // table row each: PostgreSQL refuses the lock (0A000), in this order.
    // `SELECT DISTINCT state … FOR UPDATE` locked one row per value and left
    // the rest unlocked, and `SELECT COUNT(*) … FOR UPDATE` locked nothing.
    if let Some(lock) = &query_rows.row_lock {
        let refused = if query_rows.distinct {
            Some("DISTINCT clause")
        } else if let Some(plan) = &query_rows.aggregate {
            Some(if !plan.group_by.is_empty() || !plan.computed_keys.is_empty() {
                "GROUP BY clause"
            } else if plan.having.is_some() {
                "HAVING clause"
            } else {
                "aggregate functions"
            })
        } else if !query_rows.window_slots.is_empty() {
            Some("window functions")
        } else {
            None
        };
        if let Some(what) = refused {
            return Err(lock.not_allowed_with(what));
        }
    }

    // Debug, not info: this prints the whole `QueryRows` — every fetched
    // column, every select item, the full schema of each — for *every*
    // statement. At the default level it buried the log under kilobytes per
    // query, which is the opposite of useful when something needs diagnosing.
    debug!("Parsed QueryRows: {:?}", query_rows);

    Ok(query_rows)
}

/// The column a scan fetches when the statement reads none (`COUNT(*)`, a
/// select list of constants): only so it has something per row. The live,
/// visible field `key` ranks lowest.
///
/// Live is the part that matters. A dropped column keeps its field as a
/// tombstone, and on an empty table `DROP COLUMN` rewrites nothing, so the
/// tombstone stays first in write order; and its companion, retired as
/// `__dropped___null_<c>_<n>` when the name is taken again, no longer reads
/// as hidden and is a one-byte BOOL, so it was the narrowest. Either way the
/// pick named a field no lookup finds, and `SELECT 1 FROM t`, `COUNT(*)` and
/// every CHECK's validation of existing rows failed with "Column … not found
/// in schema".
pub(crate) fn placeholder_column<K: Ord>(
    schema: &[SchemaField],
    key: impl Fn(&SchemaField) -> K,
) -> Option<&SchemaField> {
    schema
        .iter()
        .filter(|f| !f.is_deleted && !crate::core::rql::nullable::is_hidden(&f.name))
        .min_by_key(|f| key(f))
}

#[cfg(test)]
#[test]
fn only_a_dotted_name_names_a_column() {
    for (text, name) in [
        ("q", "q"), ("f.q", "q"), (" public.jf.\"q\" ", "q"), ("\"a.b\"", "a.b"), ("\"a\".\"b.c\"", "b.c"), ("größe.ü", "ü"),
        ("f.p*f.q", "f.p*f.q"), ("f.p * f.q", "f.p * f.q"), ("\"f\".\"p\"+\"f\".\"q\"", "\"f\".\"p\"+\"f\".\"q\""),
        ("1.5", "1.5"), ("sum(f.q)", "sum(f.q)"), ("f.q::int", "f.q::int"), ("f.", "f."), ("\"open", "\"open"), ("", ""),
    ] {
        assert_eq!(column_name(text), name, "{text}");
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_distinct_is_the_grouping_by_its_items() {
        let sql = "SELECT DISTINCT x.s AS c0, length(x.s) AS c1, 'elder' AS c2 FROM t1 AS x WHERE x.id > 1 ORDER BY c0 LIMIT 3";
        let select_end = "SELECT".len();
        let from_start = sql.find(" FROM ").unwrap() + 1;
        let after = &sql[from_start + 4..];
        let order = after.find("ORDER");
        let limit = after.find("LIMIT");
        assert_eq!(
            super::distinct_as_grouping(sql, select_end, from_start, [order, limit, None, None]).unwrap(),
            "SELECT x.s AS c0, length(x.s) AS c1, 'elder' AS c2 FROM t1 AS x WHERE x.id > 1 GROUP BY x.s, length(x.s) ORDER BY c0 LIMIT 3"
        );
        let star = "SELECT DISTINCT * FROM t1";
        assert!(super::distinct_as_grouping(star, 6, star.find("FROM").unwrap(), [None; 4]).is_none());
        let constants = "SELECT DISTINCT 1, 'a' FROM t1";
        assert!(super::distinct_as_grouping(constants, 6, constants.find("FROM").unwrap(), [None; 4]).is_none());
    }

    use super::*;
    use crate::core::db_type::DbType;

    #[test]
    fn an_expression_starting_with_a_literal_keeps_its_tail() {
        let schema = make_schema();
        let items = parse_select_items("'utrn_' || replace(name, '-', '')", &schema).unwrap();
        match &items[0] {
            SelectItem::RowExpr { .. } => {}
            other => panic!("expected an expression, got {:?}", other),
        }
        // The alias branch for quoted literals must still work.
        let (expr, alias) = split_alias("'Zapier Integration' AS vendor");
        assert_eq!(expr, "'Zapier Integration'");
        assert_eq!(alias.as_deref(), Some("vendor"));
        let (expr, alias) = split_alias("'plain literal'");
        assert_eq!(expr, "'plain literal'");
        assert_eq!(alias, None);
    }

    /// Inside a memo scope a statement read again against the same fields
    /// is not parsed again, and against other fields (a DDL between a
    /// describe and a run) it is, and answers for those fields.
    #[test]
    fn a_memo_parses_a_statement_once_per_set_of_fields() {
        let schema = make_schema();
        let purpose = QueryPurpose::QueryRows(crate::core::rql::lexer_s1::QueryRowsData {
            table_name: "users".to_string(),
            query: "SELECT id, name FROM users WHERE id = 1".to_string(),
        });
        let parses = || PARSES.with(std::cell::Cell::get);
        let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
        rt.block_on(parse_memo_scope(async {
            let before = parses();
            let first = row_fetch_from_select_query(&purpose, &schema).unwrap();
            let again = row_fetch_from_select_query(&purpose, &schema).unwrap();
            assert_eq!(parses() - before, 1, "the second read was parsed again");
            assert_eq!(format!("{first:?}"), format!("{again:?}"));

            let mut changed = schema.clone();
            changed[0].db_type = DbType::I32;
            changed[0].size = 4;
            let other = row_fetch_from_select_query(&purpose, &changed).unwrap();
            assert_eq!(parses() - before, 2, "other fields must be parsed against");
            assert_eq!(format!("{other:?}"), format!("{:?}", parse_select_query(&purpose, &changed).unwrap()));
            assert_ne!(format!("{other:?}"), format!("{first:?}"), "the fields did not reach the parse");

            // Another statement, then a failing one: each answered for itself.
            let names = QueryPurpose::QueryRows(crate::core::rql::lexer_s1::QueryRowsData {
                table_name: "users".to_string(),
                query: "SELECT name FROM users".to_string(),
            });
            let read = row_fetch_from_select_query(&names, &changed).unwrap();
            assert_eq!(format!("{read:?}"), format!("{:?}", parse_select_query(&names, &changed).unwrap()));
            let broken = QueryPurpose::QueryRows(crate::core::rql::lexer_s1::QueryRowsData {
                table_name: "users".to_string(),
                query: "SELECT nope FROM users".to_string(),
            });
            let e1 = row_fetch_from_select_query(&broken, &changed).unwrap_err();
            let e2 = row_fetch_from_select_query(&broken, &changed).unwrap_err();
            assert_eq!(e1, e2);
        }));
        // Outside a scope every read parses.
        let before = parses();
        row_fetch_from_select_query(&purpose, &schema).unwrap();
        row_fetch_from_select_query(&purpose, &schema).unwrap();
        assert_eq!(parses() - before, 2);
    }

    /// Inside a memo scope a join planned again against the same relations
    /// is not planned again (it is read to describe its columns, to find
    /// their scales and to run); against other fields it is, and a
    /// single-table parse in between does not lose it.
    #[test]
    fn a_memo_plans_a_join_once_per_set_of_fields() {
        use crate::core::rql::join::{PLANS, plan_statement};
        let schema = make_schema();
        let plans = || PLANS.with(std::cell::Cell::get);
        let sql = "SELECT a.id, b.name FROM users a JOIN users b ON a.id = b.id WHERE a.id = 1";
        let purpose = QueryPurpose::QueryRows(crate::core::rql::lexer_s1::QueryRowsData {
            table_name: "users".to_string(),
            query: "SELECT id, name FROM users WHERE id = 1".to_string(),
        });
        let fields = std::cell::RefCell::new(schema.clone());
        let schema_of = |name: &str| (name == "users").then(|| fields.borrow().clone());
        let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
        rt.block_on(parse_memo_scope(async {
            let before = plans();
            let first = plan_statement(sql, &schema_of).unwrap();
            let again = plan_statement(sql, &schema_of).unwrap();
            assert_eq!(plans() - before, 1, "the second read was planned again");
            assert_eq!(format!("{first:?}"), format!("{again:?}"));
            row_fetch_from_select_query(&purpose, &schema).unwrap();
            plan_statement(sql, &schema_of).unwrap();
            assert_eq!(plans() - before, 1, "a single-table parse lost the join's plan");

            // Other fields (a DDL between a describe and a run).
            fields.borrow_mut()[0].db_type = DbType::I32;
            fields.borrow_mut()[0].size = 4;
            let other = plan_statement(sql, &schema_of).unwrap();
            assert_eq!(plans() - before, 2, "other fields must be planned against");
            assert_ne!(format!("{other:?}"), format!("{first:?}"), "the fields did not reach the plan");

            // A failing one is answered for itself, once.
            let broken = "SELECT a.nope FROM users a JOIN users b ON a.id = b.id";
            let e1 = plan_statement(broken, &schema_of).unwrap_err();
            let e2 = plan_statement(broken, &schema_of).unwrap_err();
            assert_eq!(e1, e2);
            assert_eq!(plans() - before, 3);
            // One plan is kept: the first statement again is planned again.
            plan_statement(sql, &schema_of).unwrap();
            assert_eq!(plans() - before, 4);
        }));
        // Outside a scope every read plans.
        let before = plans();
        plan_statement(sql, &schema_of).unwrap();
        plan_statement(sql, &schema_of).unwrap();
        assert_eq!(plans() - before, 2);
    }

    #[test]
    fn a_clause_on_its_own_line_is_still_found() {
        // Reported from the console: `SELECT … FROM "mytable"\nWHERE id = 1
        // LIMIT 100` returned 100 rows of a 20,006-row table — every row, up to
        // the limit. The clause split searched for the literal `" WHERE "`, so
        // a newline before the keyword matched nothing and the predicate was
        // dropped. A filtered query answering with the whole table is the worst
        // shape of wrong there is: it looks like success.
        let schema = make_schema();
        let purpose = QueryPurpose::QueryRows(crate::core::rql::lexer_s1::QueryRowsData {
            table_name: "users".to_string(),
            query: "SELECT \"id\", \"name\"\nFROM \"users\"\nWHERE id = 1\nLIMIT 100".to_string(),
        });
        let parsed = row_fetch_from_select_query(&purpose, &schema).unwrap();
        assert!(
            !parsed.where_clause.trim().is_empty(),
            "the predicate must survive a line break, got {:?}",
            parsed.where_clause
        );
        assert_eq!(parsed.limit, Some(100));
    }

    #[test]
    fn every_clause_keyword_survives_a_line_break() {
        let schema = make_schema();
        let purpose = QueryPurpose::QueryRows(crate::core::rql::lexer_s1::QueryRowsData {
            table_name: "users".to_string(),
            query: "SELECT age, COUNT(*)\nFROM users\nWHERE id > 1\nGROUP BY age\n\
                    ORDER BY age DESC\nLIMIT 5\nOFFSET 2"
                .to_string(),
        });
        let parsed = row_fetch_from_select_query(&purpose, &schema).unwrap();
        assert!(
            parsed.where_clause.contains('>'),
            "{:?}",
            parsed.where_clause
        );
        // A grouped query pages after the fold, so the limit rides on the
        // aggregate plan rather than on the scan.
        let plan = parsed.aggregate.as_ref().expect("GROUP BY must be found");
        assert_eq!(plan.limit, Some(5));
        assert_eq!(plan.offset, Some(2));
        assert!(!plan.group_by.is_empty(), "GROUP BY names a column");
        assert!(!plan.order_by.is_empty(), "ORDER BY must be found");
    }

    #[test]
    fn a_whole_row_size_becomes_the_records_width() {
        let schema = make_schema();
        // id(8) + name(32) + age(1) + email(64)
        let width: u64 = schema.iter().map(|f| f.size as u64).sum();

        // Summed over rows, it is that width times the row count.
        assert_eq!(
            rewrite_row_size("SUM(pg_column_size(t))", &schema),
            format!("COUNT(*) * {}", width)
        );
        assert_eq!(
            rewrite_row_size("COALESCE(SUM(pg_column_size(utr)), 0)", &schema),
            format!("COALESCE(COUNT(*) * {}, 0)", width)
        );
        // Unaggregated, it is the width itself.
        assert_eq!(
            rewrite_row_size("pg_column_size(t)", &schema),
            width.to_string()
        );
    }

    #[test]
    fn the_size_of_a_named_column_is_left_to_the_evaluator() {
        // That form measures one value, which the evaluator can do from the
        // row; rewriting it to the record width would answer a different
        // question.
        let schema = make_schema();
        let item = "pg_column_size(name)";
        assert_eq!(rewrite_row_size(item, &schema), item);
    }

    #[test]
    fn an_unaliased_expression_is_not_split_at_its_first_space() {
        // Reported from a running application as
        // `Column '0)' not found in schema` — a column name nobody wrote.
        // Alias detection took everything after the last `)` as the alias;
        // finding nothing there it fell through to splitting the whole item on
        // whitespace, so `COALESCE(SUM(b), 0)` became the expression
        // `COALESCE(SUM(b),` plus the alias `0)`.
        let (expr, alias) = split_alias("COALESCE(SUM(b), 0)");
        assert_eq!(expr, "COALESCE(SUM(b), 0)");
        assert_eq!(alias, None);

        // A real trailing alias still has to be found, with and without AS.
        let (expr, alias) = split_alias("COUNT(x) total");
        assert_eq!(expr, "COUNT(x)");
        assert_eq!(alias.as_deref(), Some("total"));
        let (expr, alias) = split_alias("COALESCE(SUM(b), 0) AS amount");
        assert_eq!(expr, "COALESCE(SUM(b), 0)");
        assert_eq!(alias.as_deref(), Some("amount"));

        // An operator is not a name, so an unaliased arithmetic item keeps all
        // of itself rather than aliasing the column `a` as `+`.
        let (expr, alias) = split_alias("a + 1");
        assert_eq!(expr, "a + 1");
        assert_eq!(alias, None);

        // A `::` cast belongs to the expression. It used to be read as the
        // alias, which discarded the cast *and* labelled the column `::bigint`
        // — the statement reported success and returned an uncast value.
        let (expr, alias) = split_alias("COALESCE(x, 0)::bigint");
        assert_eq!(expr, "COALESCE(x, 0)::bigint");
        assert_eq!(alias, None);

        let (expr, alias) = split_alias("COALESCE(x, 0)::bigint AS lag");
        assert_eq!(expr, "COALESCE(x, 0)::bigint");
        assert_eq!(alias.as_deref(), Some("lag"));

        let (expr, alias) = split_alias("(a + 1)::bigint total");
        assert_eq!(expr, "(a + 1)::bigint");
        assert_eq!(alias.as_deref(), Some("total"));
    }

    #[test]
    fn the_end_of_a_case_after_a_call_is_no_alias() {
        for item in ["v + CASE WHEN a THEN abs(v) END", "v > case when a then (2) end"] {
            assert_eq!(split_alias(item), (item, None));
        }
        assert_eq!(split_alias("v + CASE WHEN a THEN abs(v) END x"), ("v + CASE WHEN a THEN abs(v) END", Some("x".to_string())));
    }

    #[test]
    fn a_name_after_an_expression_is_its_alias() {
        for (item, expr, alias) in [
            ("'x'||a v", "'x'||a", "v"),
            ("'x' || a v", "'x' || a", "v"),
            ("n + n v", "n + n", "v"),
            ("n + n \"V x\"", "n + n", "V x"),
            ("n + n::double precision v", "n + n::double precision", "v"),
            ("upper(a) || a v", "upper(a) || a", "v"),
            ("a.n = b.n v", "a.n = b.n", "v"),
            ("'a b' || 'c d' v", "'a b' || 'c d'", "v"),
        ] {
            assert_eq!(split_alias(item), (expr, Some(alias.to_string())), "{item}");
        }
        for item in [
            "n + n",
            "n + n::double precision",
            "'x' || a::character varying",
            "a || b COLLATE \"C\"",
            "ts AT TIME ZONE z",
            "count(*) OVER w",
            "n + n IS NULL",
            "'x' || 'a b'",
        ] {
            assert_eq!(split_alias(item), (item, None), "{item}");
        }
    }

    #[test]
    fn an_operator_word_is_never_an_alias() {
        // Each of these was its first operand aliased by the keyword, with
        // the rest of the item dropped.
        for item in [
            "a.n BETWEEN 2 AND 4",
            "s LIKE 'x%'",
            "a.flag AND b.flag",
            "a.n IS DISTINCT FROM b.n",
            "flag IS TRUE",
            "NOT flag",
            "n ISNULL",
            "upper(t) ISNULL",
            "upper(t) LIKE 'X%'",
            "'x' LIKE t",
            "(n)::int BETWEEN 2 AND 4",
            "a b c",
        ] {
            let (expr, alias) = split_alias(item);
            assert_eq!((expr, alias), (item, None), "{item}");
        }

        // A name, bare or after `AS`, still is one, and quoted it may be
        // spelled like a keyword.
        assert_eq!(split_alias("flag x"), ("flag", Some("x".to_string())));
        assert_eq!(split_alias("a.flag AS x"), ("a.flag", Some("x".to_string())));
        assert_eq!(split_alias("flag \"like\""), ("flag", Some("like".to_string())));
        assert_eq!(split_alias("'lit' x"), ("'lit'", Some("x".to_string())));
        for (item, expr, alias) in [
            ("'{1}'::int[] a", "'{1}'::int[]", Some("a")),
            ("'{1}'::int[]a", "'{1}'::int[]", Some("a")),
            ("'{1}'::numeric(5,2)[] \"a b\"", "'{1}'::numeric(5,2)[]", Some("a b")),
            ("'1'::character varying(3) a", "'1'::character varying(3)", Some("a")),
            ("'{1}'::int[]", "'{1}'::int[]", None),
            ("'1'::double precision", "'1'::double precision", None),
            ("'1'::timestamp(3) with time zone", "'1'::timestamp(3) with time zone", None),
        ] {
            assert_eq!(split_alias(item), (expr, alias.map(str::to_string)), "{item}");
        }
        assert_eq!(split_alias("COUNT(x) total"), ("COUNT(x)", Some("total".to_string())));
    }

    #[test]
    fn a_condition_over_aggregates_is_a_boolean_item() {
        let schema: SmallVec<[SchemaField; 20]> = SmallVec::new();
        for (expr, label) in [("COUNT(*) > 0", "?column?"), ("count(*) = 2", "?column?")] {
            match parse_computed_item(expr, &schema, None).expect("parses").expect("computed") {
                SelectItem::Computed { db_type, label: l, .. } => {
                    assert_eq!(db_type, crate::core::db_type::DbType::BOOL, "{expr}");
                    assert_eq!(l, label);
                }
                _ => panic!("{expr}: not computed"),
            }
        }
    }

    #[test]
    fn a_parenthesised_operand_under_a_cast_is_an_expression() {
        // `(a + 1)::bigint` hides its `+` at depth 1, so the only marker that
        // it is an expression rather than a column name is the cast. Without
        // it the item reached the column resolver and came back as
        // "function '' is not supported yet".
        assert!(looks_like_row_expression("(a + 1)::bigint"));
        assert!(looks_like_row_expression("a::bigint"));
        assert!(!looks_like_row_expression("plain_column"));
    }

    #[test]
    fn an_unaliased_expression_over_an_aggregate_parses() {
        let schema = make_schema();
        let items = parse_select_items("COALESCE(MAX(age), 0)", &schema).unwrap();
        assert!(matches!(items[0], SelectItem::Computed { .. }));
    }

    #[test]
    fn an_expression_over_an_aggregate_becomes_a_computed_item() {
        let schema = make_schema();
        let items = parse_select_items("COALESCE(MAX(age), 0) + 1 AS next", &schema).unwrap();
        assert_eq!(items.len(), 1);
        match &items[0] {
            SelectItem::Computed { inputs, label, .. } => {
                assert_eq!(label, "next");
                assert_eq!(inputs.len(), 1, "one aggregate was extracted");
                assert_eq!(inputs[0].func, AggFunc::Max);
                assert_eq!(inputs[0].arg.as_ref().unwrap().name, "age");
            }
            other => panic!("expected a computed item, got {:?}", other),
        }
    }

    #[test]
    fn a_bare_aggregate_is_not_rerouted_through_the_expression_path() {
        // Routing it there would change the reported type of every existing
        // aggregate query, so the plain path has to keep owning this shape.
        let schema = make_schema();
        let items = parse_select_items("MAX(age)", &schema).unwrap();
        assert!(matches!(items[0], SelectItem::Aggregate { .. }));
    }

    #[test]
    fn a_computed_item_pulls_out_every_aggregate_it_reads() {
        let schema = make_schema();
        let items = parse_select_items("SUM(age) / COUNT(*) AS mean", &schema).unwrap();
        match &items[0] {
            SelectItem::Computed { inputs, .. } => {
                assert_eq!(inputs.len(), 2);
                assert_eq!(inputs[0].func, AggFunc::Sum);
                assert_eq!(inputs[1].func, AggFunc::Count);
                assert!(inputs[1].arg.is_none(), "COUNT(*) reads no column");
            }
            other => panic!("expected a computed item, got {:?}", other),
        }
    }

    #[test]
    fn a_computed_item_takes_the_aggregate_path_and_fetches_its_columns() {
        // The failure this pins: if the scan does not fetch `age`, the fold
        // sees no value and the answer is silently wrong rather than an error.
        let schema = make_schema();
        let purpose = QueryPurpose::QueryRows(crate::core::rql::lexer_s1::QueryRowsData {
            table_name: "users".to_string(),
            query: "SELECT COALESCE(MAX(age), 0) + 1 AS next FROM users".to_string(),
        });
        let parsed = row_fetch_from_select_query(&purpose, &schema).unwrap();
        assert!(parsed.aggregate.is_some(), "must fold rather than project");
        let fetched: Vec<String> = parsed
            .requested_row_fetch
            .columns_fetching_data
            .iter()
            .map(|c| schema[c.schema_id as usize].name.clone())
            .collect();
        assert!(
            fetched.iter().any(|n| n == "age"),
            "the aggregate's column must be scanned, got {:?}",
            fetched
        );
    }

    fn make_schema() -> SmallVec<[SchemaField; 20]> {
        smallvec::smallvec![
            SchemaField {
                name: "id".to_string(),
                db_type: DbType::U64,
                without_time_zone: false,
                json_text: false,
                cidr: false,
                size: 8,
                offset: 0,
                write_order: 0,
                is_unique: true,
                is_deleted: false,
                scale: None,
                typmod_packed: None,
                determines_row: false,
            },
            SchemaField {
                name: "name".to_string(),
                db_type: DbType::STRING,
                without_time_zone: false,
                json_text: false,
                cidr: false,
                size: 32,
                offset: 8,
                write_order: 1,
                is_unique: false,
                is_deleted: false,
                scale: None,
                typmod_packed: None,
                determines_row: false,
            },
            SchemaField {
                name: "age".to_string(),
                db_type: DbType::U8,
                without_time_zone: false,
                json_text: false,
                cidr: false,
                size: 1,
                offset: 40,
                write_order: 2,
                is_unique: false,
                is_deleted: false,
                scale: None,
                typmod_packed: None,
                determines_row: false,
            },
            SchemaField {
                name: "email".to_string(),
                db_type: DbType::STRING,
                without_time_zone: false,
                json_text: false,
                cidr: false,
                size: 64,
                offset: 41,
                write_order: 3,
                is_unique: false,
                is_deleted: false,
                scale: None,
                typmod_packed: None,
                determines_row: false,
            },
        ]
    }

    #[test]
    fn test_select_all_columns() {
        let schema = make_schema();
        let query = "SELECT * FROM users WHERE age > 18";
        let qp = crate::core::rql::lexer_s1::QueryPurpose::QueryRows(
            crate::core::rql::lexer_s1::QueryRowsData {
                table_name: "users".to_string(),
                query: query.to_string(),
            },
        );
        let qr = row_fetch_from_select_query(&qp, &schema).unwrap();
        assert_eq!(
            qr.requested_row_fetch.columns_fetching_data.len(),
            schema.len()
        );
        assert_eq!(qr.query_row_fetch.columns_fetching_data.len(), 1); // Only 'age' for WHERE clause
        assert_eq!(qr.where_clause, "age > 18");
        assert_eq!(qr.table_name, "users");
        assert_eq!(qr.limit, None);
        assert_eq!(qr.order_by, None);
    }

    #[test]
    fn test_select_specific_columns() {
        let schema = make_schema();
        let query = "SELECT id, name FROM users WHERE name = 'John'";
        let qp = crate::core::rql::lexer_s1::QueryPurpose::QueryRows(
            crate::core::rql::lexer_s1::QueryRowsData {
                table_name: "users".to_string(),
                query: query.to_string(),
            },
        );
        let qr = row_fetch_from_select_query(&qp, &schema).unwrap();
        assert_eq!(qr.requested_row_fetch.columns_fetching_data.len(), 2);
        assert_eq!(
            qr.requested_row_fetch.columns_fetching_data[0].column_type,
            DbType::U64
        );
        assert_eq!(
            qr.requested_row_fetch.columns_fetching_data[1].column_type,
            DbType::STRING
        );
        assert_eq!(qr.query_row_fetch.columns_fetching_data.len(), 1); // Only 'name' for WHERE clause
        assert_eq!(qr.where_clause, "name = 'John'");
        assert_eq!(qr.table_name, "users");
        assert_eq!(qr.limit, None);
        assert_eq!(qr.order_by, None);
    }

    #[test]
    fn test_select_no_where() {
        let schema = make_schema();
        let query = "SELECT id, email FROM users";
        let qp = crate::core::rql::lexer_s1::QueryPurpose::QueryRows(
            crate::core::rql::lexer_s1::QueryRowsData {
                table_name: "users".to_string(),
                query: query.to_string(),
            },
        );
        let qr = row_fetch_from_select_query(&qp, &schema).unwrap();
        assert_eq!(qr.requested_row_fetch.columns_fetching_data.len(), 2);
        assert_eq!(qr.query_row_fetch.columns_fetching_data.len(), 0); // No WHERE clause, so no query columns
        assert_eq!(qr.where_clause, "");
        assert_eq!(qr.table_name, "users");
        assert_eq!(qr.limit, None);
        assert_eq!(qr.order_by, None);
    }

    #[test]
    fn test_column_not_found() {
        let schema = make_schema();
        let query = "SELECT id, not_a_column FROM users";
        let qp = crate::core::rql::lexer_s1::QueryPurpose::QueryRows(
            crate::core::rql::lexer_s1::QueryRowsData {
                table_name: "users".to_string(),
                query: query.to_string(),
            },
        );
        let result = row_fetch_from_select_query(&qp, &schema);
        assert!(result.is_err());
    }

    #[test]
    fn test_simd_compare_strings_for_column_names() {
        let schema = make_schema();
        let col_name = "name";
        let col_bytes = col_name.as_bytes();
        let found = schema.iter().any(|f| {
            simd_compare_strings(f.name.as_bytes(), col_bytes, &ComparerOperation::Equals)
        });
        assert!(found);
        let not_found = schema.iter().any(|f| {
            simd_compare_strings(
                f.name.as_bytes(),
                b"not_a_column",
                &ComparerOperation::Equals,
            )
        });
        assert!(!not_found);
    }

    #[test]
    fn test_simd_compare_strings_for_where_clause() {
        // Simulate a WHERE clause comparison using SIMD
        let clause = "name = 'John'";
        let target = "name = 'John'";
        let result = simd_compare_strings(
            clause.as_bytes(),
            target.as_bytes(),
            &ComparerOperation::Equals,
        );
        assert!(result);
        let not_result =
            simd_compare_strings(clause.as_bytes(), b"age > 18", &ComparerOperation::Equals);
        assert!(!not_result);
    }

    #[test]
    fn test_query_vs_requested_columns() {
        let schema = make_schema();
        let query = "SELECT id, name, email FROM users WHERE age > 18 AND name CONTAINS 'John'";
        let qp = crate::core::rql::lexer_s1::QueryPurpose::QueryRows(
            crate::core::rql::lexer_s1::QueryRowsData {
                table_name: "users".to_string(),
                query: query.to_string(),
            },
        );
        let qr = row_fetch_from_select_query(&qp, &schema).unwrap();

        // Requested columns should be id, name, email (3 columns)
        assert_eq!(qr.requested_row_fetch.columns_fetching_data.len(), 3);

        // Query columns should be age and name (2 columns from WHERE clause)
        assert_eq!(qr.query_row_fetch.columns_fetching_data.len(), 2);

        assert_eq!(qr.where_clause, "age > 18 AND name CONTAINS 'John'");
        assert_eq!(qr.table_name, "users");
        assert_eq!(qr.limit, None);
        assert_eq!(qr.order_by, None);
    }

    #[test]
    fn test_complex_where_clause_column_extraction() {
        let schema = make_schema();
        let query = "SELECT name FROM users WHERE id = 999 AND age > 21";
        let qp = crate::core::rql::lexer_s1::QueryPurpose::QueryRows(
            crate::core::rql::lexer_s1::QueryRowsData {
                table_name: "users".to_string(),
                query: query.to_string(),
            },
        );
        let qr = row_fetch_from_select_query(&qp, &schema).unwrap();

        // Requested columns should be just name (1 column)
        assert_eq!(qr.requested_row_fetch.columns_fetching_data.len(), 1);

        // Query columns should be id and age (2 columns from WHERE clause)
        assert_eq!(qr.query_row_fetch.columns_fetching_data.len(), 2);

        assert_eq!(qr.where_clause, "id = 999 AND age > 21");
        assert_eq!(qr.table_name, "users");
        assert_eq!(qr.limit, None);
        assert_eq!(qr.order_by, None);
    }

    #[test]
    fn test_select_with_order_by_and_limit() {
        let schema = make_schema();
        let query = "SELECT id, name FROM users WHERE age > 18 ORDER BY name LIMIT 10";
        let qp = crate::core::rql::lexer_s1::QueryPurpose::QueryRows(
            crate::core::rql::lexer_s1::QueryRowsData {
                table_name: "users".to_string(),
                query: query.to_string(),
            },
        );
        let qr = row_fetch_from_select_query(&qp, &schema).unwrap();

        assert_eq!(qr.table_name, "users");
        assert_eq!(qr.where_clause, "age > 18");
        assert_eq!(qr.order_by.as_deref(), Some("name"));
        assert_eq!(qr.limit, Some(10));
    }

    #[test]
    fn test_select_with_limit_only() {
        let schema = make_schema();
        let query = "SELECT id FROM users LIMIT 5";
        let qp = crate::core::rql::lexer_s1::QueryPurpose::QueryRows(
            crate::core::rql::lexer_s1::QueryRowsData {
                table_name: "users".to_string(),
                query: query.to_string(),
            },
        );
        let qr = row_fetch_from_select_query(&qp, &schema).unwrap();
        assert_eq!(qr.table_name, "users");
        assert_eq!(qr.where_clause, "");
        assert_eq!(qr.order_by, None);
        assert_eq!(qr.limit, Some(5));
    }

    #[test]
    fn test_select_with_order_by_unknown_column_should_fail() {
        let schema = make_schema();
        let query = "SELECT id FROM users ORDER BY not_a_column";
        let qp = crate::core::rql::lexer_s1::QueryPurpose::QueryRows(
            crate::core::rql::lexer_s1::QueryRowsData {
                table_name: "users".to_string(),
                query: query.to_string(),
            },
        );
        let result = row_fetch_from_select_query(&qp, &schema);
        assert!(result.is_err());
    }
}

#[cfg(test)]
mod distinct_on_detection {
    use super::starts_with_distinct_on;

    /// The operator, in the spacings Postgres accepts.
    #[test]
    fn the_operator_is_recognised() {
        assert!(starts_with_distinct_on("ON (id, v) id"));
        assert!(starts_with_distinct_on("on(id) id"));
        assert!(starts_with_distinct_on("ON   (id) id"));
    }

    /// A column whose name merely begins with those two letters is not it.
    ///
    /// This is the whole reason the check compares a full word rather than a
    /// prefix: `SELECT DISTINCT online, id` is a supported query, and reading
    /// it as the operator would refuse a statement that works.
    #[test]
    fn a_column_that_starts_with_on_is_not_the_operator() {
        assert!(!starts_with_distinct_on("online, id"));
        assert!(!starts_with_distinct_on("on_call"));
        assert!(!starts_with_distinct_on("only(x)"));
        // `ON` alone, with no key list, is a column named `on` — quoted or not,
        // it is not the operator, and refusing it would be wrong.
        assert!(!starts_with_distinct_on("on, id"));
        assert!(!starts_with_distinct_on("on"));
    }
}

/// The column `text` names: the last part of a dotted name (`q`, `f.q`,
/// `public.jf."q"`), without its quotes. Anything else is not a name and comes
/// back whole, so that no column answers to it and it is read as the
/// expression it is.
///
/// Every caller used to take what follows the last dot, whatever came before
/// it: `sum(f.p * f.q)` was `sum(q)`, and `ORDER BY f.p * f.q` sorted by `q`.
pub(crate) fn column_name(text: &str) -> &str {
    match last_part(text) {
        Some(part) => part.trim_matches('"'),
        None => text.trim(),
    }
}

/// The last part of a dotted name as it is written, quotes included; `None`
/// when `text` is anything else.
pub(crate) fn last_part(text: &str) -> Option<&str> {
    let text = text.trim();
    let bytes = text.as_bytes();
    let mut at = 0;
    loop {
        let start = at;
        if bytes.get(at) == Some(&b'"') {
            at += 1;
            // To the closing quote; a doubled one is part of the name.
            loop {
                match (bytes.get(at)?, bytes.get(at + 1)) {
                    (b'"', Some(b'"')) => at += 2,
                    (b'"', _) => break,
                    _ => at += 1,
                }
            }
            at += 1;
        } else {
            while bytes.get(at).is_some_and(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'$') || *b >= 0x80) {
                at += 1;
            }
            // `1.5` is a number, not column `5` of a relation `1`.
            if at == start || (start == 0 && bytes[0].is_ascii_digit()) {
                return None;
            }
        }
        match bytes.get(at) {
            None => return Some(&text[start..]),
            Some(b'.') => at += 1,
            Some(_) => return None,
        }
    }
}

/// Whether `text` is one name, `x`, `t.x` or `"X"`: what an unknown-column
/// message may report bare.
fn is_one_name(text: &str) -> bool {
    !text.is_empty()
        && text.split('.').all(|part| {
            let bare = part.strip_prefix('"').and_then(|p| p.strip_suffix('"'));
            match bare {
                Some(quoted) => !quoted.is_empty() && !quoted.contains('"'),
                None => {
                    part.chars().next().is_some_and(|c| c.is_alphabetic() || c == '_')
                        && part.chars().all(|c| c.is_alphanumeric() || c == '_' || c == '$')
                }
            }
        })
}
