//! `UPDATE t SET js['k'] = …, a[2] = …`: one element of a document or of an
//! array assigned, written as the call that answers the column's new value
//! (`__rdb_jsonb_assign`, `__rdb_array_assign`), which the column is then
//! assigned as by any other expression. Several assignments to elements of
//! one column are one call inside the other, in the order written, as
//! PostgreSQL applies them.
//!
//! `INSERT INTO t (id, a[1], a[2]) VALUES (…)` is the same over no value:
//! the column is listed once, given the array its elements make.

use super::whole_rows::{Column, Kind, Reader, Text, identifier, is_temporary, with_edits};
use crate::core::database::Database;
use crate::core::db_type::DbType;
use crate::core::rql::type_modifier::TextTypmod;
use crate::core::sql_scan::contains_ignore_ascii_case;

type Refusal = (&'static str, String);

/// What an assignment asks of the column it is made to.
#[derive(Clone)]
enum Target {
    Document,
    /// An array, with the type its elements are read as.
    Array(String),
    /// A type with no elements, by its name.
    Plain(String),
}

/// The column `name` of a table: `Some(Err(…))` for one the table does not
/// have, `None` when the table is not known here.
type TargetOf<'a> = &'a dyn Fn(&str, &str) -> Option<Result<Target, Refusal>>;

/// `sql` with such assignments written as calls; `None` when it has none.
pub(crate) fn rewrite_in(database: &Database, sql: &str) -> Result<Option<String>, Refusal> {
    if memchr::memchr(b'[', sql.as_bytes()).is_none() {
        return Ok(None);
    }
    let updates = contains_ignore_ascii_case(sql, b"UPDATE") && contains_ignore_ascii_case(sql, b"SET");
    let inserts = lists_an_element(sql);
    if !updates && !inserts {
        return Ok(None);
    }
    let target_of = |table: &str, column: &str| {
        if is_temporary(table) || database.views.contains(table) {
            return None;
        }
        let view = database.schema_view(table)?;
        let schema = view.schema();
        let Some(field) = schema.fields.iter().find(|f| !f.is_deleted && f.name == column) else {
            return Some(Err(("42703", format!("column \"{column}\" of relation \"{table}\" does not exist"))));
        };
        use crate::core::rql::catalog_model::{column_type_oid, format_type};
        let name = format_type(column_type_oid(field, schema), None).unwrap_or_else(|| "text".to_string());
        Some(Ok(match field.db_type {
            DbType::JSONB => Target::Document,
            DbType::ARRAY => {
                let element = name.trim_end_matches("[]");
                // The column holds each element to its declared length, which
                // a cast would cut it to.
                let known = matches!(field.text_typmod(), Some(TextTypmod::Element(_)))
                    && !element.starts_with("character")
                    && crate::core::rql::expr::cast_target(element).is_some();
                Target::Array(if known { element.to_string() } else { "text".to_string() })
            }
            _ => Target::Plain(name),
        }))
    };
    // A value whose own type the element's does not take, as
    // `rql::assignment` judges one assigned to a whole column.
    let judge = |table: &str, column: &str, slice: bool, from: i64| -> Option<Refusal> {
        use crate::core::rql::catalog_model::{column_type_oid, format_type};
        let view = database.schema_view(table)?;
        let schema = view.schema();
        let field = schema.fields.iter().find(|f| !f.is_deleted && f.name == column && f.db_type == DbType::ARRAY)?;
        let whole = column_type_oid(field, schema);
        let to = if slice { whole } else { i64::from(crate::pg_params::array_element_oid(i32::try_from(whole).ok()?)?) };
        if crate::core::rql::assignment::takes(from, to) {
            return None;
        }
        let named = |oid| format_type(oid, None).unwrap_or_else(|| "unknown".to_string());
        let message = format!("subscripted assignment to \"{column}\" requires type {} but expression is of type {}", named(to), named(if from == crate::core::rql::assignment::STRINGS_JOINED { 25 } else { from }));
        Some(("42804", message))
    };
    let typed = |sources: Option<&str>, value: &str| crate::core::rql::assignment::known_type(database, sources, value);
    let checks = Checks { judge: &judge, typed: &typed };
    let mut out = None;
    if updates {
        out = rewrite(sql, &target_of, &checks)?;
    }
    if inserts {
        let known = |query: &str| crate::core::rql::assignment::known_types(database, query);
        let columns = |query: &str| {
            known(query).or_else(|| {
                let listed = stars_listed(query, &|table| columns_of_table(database, table))?;
                known(&listed).or_else(|| {
                    let text = Text::new(&listed)?;
                    width(&text, 0, text.t.len()).map(|n| vec![None; n])
                })
            })
        };
        if let Some(text) = rewrite_inserts(out.as_deref().unwrap_or(sql), &target_of, &checks, &columns)? {
            out = Some(text);
        }
    }
    Ok(out)
}

/// What a `*` over the stored table `table` stands for.
fn columns_of_table(database: &Database, table: &str) -> Option<Vec<Column>> {
    if is_temporary(table) || database.views.contains(table) {
        return None;
    }
    let view = database.schema_view(table)?;
    let shown = |f: &&crate::core::row::schema::SchemaField| !f.is_deleted && !crate::core::rql::nullable::is_hidden(&f.name);
    let mut fields: Vec<_> = view.schema().fields.iter().filter(shown).collect();
    fields.sort_by_key(|f| f.write_order);
    Some(fields.into_iter().map(|f| Column::new(&f.name, false)).collect())
}

/// `query` with the columns each `*` of its own list stands for written out;
/// `None` when it has none, or one whose columns are not known.
fn stars_listed(query: &str, columns_of: &dyn Fn(&str) -> Option<Vec<Column>>) -> Option<String> {
    let reader = Reader::new(Text::new(query)?, columns_of);
    let outermost = reader.t.first()?.up;
    let mut edits = Vec::new();
    for i in 1..reader.t.len() {
        if reader.kind(i) != Some(Kind::Star) || reader.t[i].up != outermost {
            continue;
        }
        let of = reader.kind(i - 1) == Some(Kind::Dot);
        // (Not a product.)
        if !of && reader.kind(i - 1) != Some(Kind::Comma) && !reader.is_any(i - 1, &["SELECT", "ALL", "DISTINCT"]) {
            continue;
        }
        let columns = reader.behind_star(i)?;
        if columns.is_empty() || columns.iter().any(|(of, _, _)| of.is_empty()) {
            return None;
        }
        let listed: Vec<String> = columns.iter().map(|(of, _, name)| format!("{}.{}", identifier(of), identifier(name))).collect();
        let first = if of { i.checked_sub(2)? } else { i };
        edits.push((reader.t[first].start, reader.t[i].end, listed.join(", ")));
    }
    (!edits.is_empty()).then(|| with_edits(query, edits))
}

/// What refuses a value of the wrong type before a row is read.
struct Checks<'a> {
    /// Of a table, a column, whether a slice of it is assigned, and the type
    /// of the value.
    judge: &'a dyn Fn(&str, &str, bool, i64) -> Option<Refusal>,
    /// The type of a value among the columns of a `FROM` list, where its
    /// spelling fixes one.
    typed: &'a dyn Fn(Option<&str>, &str) -> Option<i64>,
}

/// None of them, for a statement of which only the text is known.
const UNCHECKED: Checks<'static> = Checks { judge: &|_, _, _, _| None, typed: &|_, _| None };

/// Whether the list of columns of an `INSERT` in `sql` may have a subscript
/// in it: read from its head alone, for a long one has a great many arrays
/// among its values.
fn lists_an_element(sql: &str) -> bool {
    let bytes = sql.as_bytes();
    let listed = |from: usize| {
        let Some(open) = memchr::memchr(b'(', &bytes[from..]).map(|at| from + at) else { return false };
        // `VALUES (…)`, `(SELECT …)`: no list is named.
        let head = &sql.as_bytes()[from..open];
        if head.len() > 1024 || head.windows(6).any(|w| w.eq_ignore_ascii_case(b"VALUES") || w.eq_ignore_ascii_case(b"SELECT")) {
            return false;
        }
        let close = memchr::memchr(b')', &bytes[open..]).map_or(bytes.len(), |at| open + at);
        memchr::memchr(b'[', &bytes[open..close]).is_some()
    };
    let start = bytes.len() - sql.trim_start().len();
    if bytes[start..].get(..6).is_some_and(|w| w.eq_ignore_ascii_case(b"INSERT")) {
        return listed(start + 6);
    }
    // Inside another statement: `WITH x AS (INSERT …)`, `EXPLAIN INSERT …`.
    contains_ignore_ascii_case(sql, b"INSERT")
        && memchr::memchr2_iter(b'i', b'I', bytes)
            .any(|at| bytes.get(at..at + 6).is_some_and(|w| w.eq_ignore_ascii_case(b"INSERT")) && listed(at + 6))
}

/// Stands for the old value in what [`of_variable`] answers, once.
pub(crate) const OLD_VALUE: &str = "__rdb_held";

/// The type an element of a variable of type `ty` is assigned as; an error
/// for a type that has none.
pub(crate) fn element_type(ty: &str) -> Result<&str, Refusal> {
    match ty.strip_suffix("[]") {
        _ if ty == "jsonb" => Ok("jsonb"),
        // One with a length is kept as text: a cast would cut it short.
        Some(element) if element.starts_with("character") || element.starts_with("varchar") => Ok("text"),
        Some(element) if crate::core::rql::expr::cast_target(element).is_some() => Ok(element),
        Some(_) => Ok("text"),
        None => {
            let name = crate::core::rql::expr::cast_target(ty).map_or(ty, |t| crate::core::value_codec::pg_input_type_name(&t));
            Err(("42804", format!("cannot subscript type {name} because it does not support subscripting")))
        }
    }
}

/// The new value of a PL/pgSQL variable of type `ty` whose element at
/// `subscripts` (`[1]`, `['a']['b']`) is assigned `value`, a constant as
/// written: an expression over [`OLD_VALUE`].
pub(crate) fn of_variable(ty: &str, subscripts: &str, value: &str) -> Result<String, Refusal> {
    let element = element_type(ty)?;
    let target = if ty == "jsonb" { Target::Document } else { Target::Array(element.to_string()) };
    let written = format!("UPDATE v SET {OLD_VALUE}{subscripts} = {value}");
    let syntax = || ("42601", format!("syntax error in the subscript {subscripts}"));
    let call = rewrite(&written, &|_: &str, _: &str| Some(Ok(target.clone())), &UNCHECKED)?.ok_or_else(syntax)?;
    let prefix = format!("UPDATE v SET {OLD_VALUE} = ");
    call.strip_prefix(prefix.as_str()).map(str::to_string).ok_or_else(syntax)
}

/// Whether `subscripts` has a slice in it, `[1:2]`: it is assigned an array.
pub(crate) fn is_slice(subscripts: &str) -> bool {
    let bytes = subscripts.as_bytes();
    let mut depth = 0usize;
    let mut i = 0;
    while i < bytes.len() {
        if let Some(end) = crate::core::sql_scan::skip_quoted(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        match bytes[i] {
            b'[' | b'(' => depth += 1,
            b']' | b')' => depth = depth.saturating_sub(1),
            b':' if bytes.get(i + 1) == Some(&b':') => i += 1,
            b':' if depth == 1 => return true,
            _ => {}
        }
        i += 1;
    }
    false
}

/// One `SET` list's assignments to elements of one column.
struct Assigned {
    column: String,
    /// The column as a value, then with each assignment around it.
    value: String,
    /// The item it is written at, the first of them.
    at: (usize, usize),
}

fn rewrite(sql: &str, target_of: TargetOf<'_>, checks: &Checks<'_>) -> Result<Option<String>, Refusal> {
    let Some(text) = Text::new(sql) else { return Ok(None) };
    let mut edits: Vec<(usize, usize, String)> = Vec::new();
    for set in 0..text.t.len() {
        if !text.is(set, "SET") {
            continue;
        }
        let (lo, hi, _) = text.levels(set)[0];
        let Some((table, label)) = target(&text, lo, set) else { continue };
        let end = text.find(set + 1, hi, &["FROM", "WHERE", "RETURNING", "WHEN"]).unwrap_or(hi);
        // Beside another relation the column needs its table's name.
        let alone = !text.is(end, "FROM") && !text.is(set.saturating_sub(1), "UPDATE");
        let items = text.split(set + 1, end);
        let subscripted = |&(a, _): &(usize, usize)| {
            matches!(text.kind(a), Some(Kind::Word | Kind::Quoted)) && text.text(a + 1) == "["
        };
        if !items.iter().any(subscripted) {
            continue;
        }
        let mut assigned: Vec<Assigned> = Vec::new();
        for item in items.iter().filter(|i| subscripted(i)) {
            let (a, b) = *item;
            let Some(column) = text.name(a) else { continue };
            let Some(target) = target_of(&table, &column) else { return Ok(None) };
            let whole = |i: &(usize, usize)| !subscripted(i) && text.name(i.0).as_deref() == Some(column.as_str()) && text.text(i.0 + 1) == "=";
            if items.iter().any(whole) {
                return Err(("42601", format!("multiple assignments to same column \"{column}\"")));
            }
            let (steps, i) = steps_at(&text, a + 1, b);
            if text.text(i) != "=" || i + 1 >= b {
                return Ok(None);
            }
            if b == i + 2 && text.is(i + 1, "DEFAULT") {
                return Err(("0A000", "cannot set an array element to DEFAULT".to_string()));
            }
            let at = match assigned.iter().position(|s| s.column == column) {
                Some(at) => at,
                None => {
                    let name = text.text(a);
                    let value = if alone { name.to_string() } else { format!("{label}.{name}") };
                    assigned.push(Assigned { column: column.clone(), value, at: *item });
                    assigned.len() - 1
                }
            };
            let before = std::mem::take(&mut assigned[at].value);
            let target = target?;
            if matches!(target, Target::Array(_)) {
                let from = match text.is(end, "FROM") {
                    true => format!(", {}", text.span(end + 1, text.find(end + 1, hi, &["WHERE", "RETURNING"]).unwrap_or(hi))),
                    false => String::new(),
                };
                let sources = format!("{} AS {label}{from}", crate::core::rql::views::quote_ident(&table));
                let slice = steps.iter().any(|&(lo, hi)| colon_in(&text, lo, hi).is_some());
                if let Some(refusal) =
                    (checks.typed)(Some(&sources), text.span(i + 1, b)).and_then(|from| (checks.judge)(&table, &column, slice, from))
                {
                    return Err(refusal);
                }
            }
            assigned[at].value = call(&text, &target, &column, &before, &steps, Given::written(&text, i + 1, b))?;
        }
        // The first of a column's assignments is all of them; the others go
        // with the comma before them.
        for (n, item) in items.iter().enumerate() {
            if !subscripted(item) {
                continue;
            }
            let (from, to) = (text.t[item.0].start, text.t[item.1 - 1].end);
            match assigned.iter().find(|s| s.at == *item) {
                Some(s) => edits.push((from, to, format!("{} = {}", text.text(item.0), s.value))),
                // (There is one before it: its column's first.)
                None => edits.push((text.t[items[n].0 - 1].start, to, String::new())),
            }
        }
    }
    Ok((!edits.is_empty()).then(|| with_edits(sql, edits)))
}

/// The table the `SET` at `set` writes, and what the statement calls it.
fn target(text: &Text<'_>, lo: usize, set: usize) -> Option<(String, String)> {
    let named = |mut i: usize| -> Option<(String, String, usize)> {
        if text.is(i, "ONLY") {
            i += 1;
        }
        text.name(i)?;
        while text.kind(i + 1) == Some(Kind::Dot) {
            i += 2;
        }
        let table = text.name(i)?;
        let mut label = i;
        if text.kind(i + 1) == Some(Kind::Star) {
            i += 1;
        }
        if text.is(i + 1, "AS") {
            i += 1;
        }
        if i + 1 < set && matches!(text.kind(i + 1), Some(Kind::Word | Kind::Quoted)) && !text.is_any(i + 1, &["SET", "USING", "VALUES", "SELECT", "DEFAULT", "OVERRIDING", "WITH", "ON"]) {
            label = i + 1;
        }
        Some((table, text.text(label).to_string(), i))
    };
    if set > lo && text.is(set - 1, "UPDATE") {
        // `ON CONFLICT … DO UPDATE SET`, `WHEN MATCHED THEN UPDATE SET`.
        let word = if text.is(set.checked_sub(2)?, "DO") { "INSERT" } else { "MERGE" };
        let start = text.find(lo, set, &[word])?;
        if !text.is(start + 1, "INTO") {
            return None;
        }
        return named(start + 2).map(|(table, label, _)| (table, label));
    }
    // The nearest `UPDATE` before it at its depth.
    let mut update = None;
    let mut i = lo;
    while i < set {
        if text.is(i, "UPDATE") {
            update = Some(i);
        }
        i = text.next(i);
    }
    named(update? + 1).map(|(table, label, _)| (table, label))
}

/// The subscripts from token `i` on, each by what is in its brackets, and the
/// token after them.
fn steps_at(text: &Text<'_>, mut i: usize, end: usize) -> (Vec<(usize, usize)>, usize) {
    let mut steps = Vec::new();
    while i < end && text.text(i) == "[" {
        steps.push((i + 1, text.t[i].mate));
        i = text.t[i].mate + 1;
    }
    (steps, i)
}

/// The one `:` between the bounds of a slice.
fn colon_in(text: &Text<'_>, lo: usize, hi: usize) -> Option<usize> {
    let mut i = lo;
    while i < hi {
        if text.text(i) == ":" && text.text(i + 1) != ":" && !(i > lo && text.text(i - 1) == ":") {
            return Some(i);
        }
        i = text.next(i);
    }
    None
}

/// A value that is assigned.
#[derive(Clone, Copy)]
struct Given<'a> {
    value: &'a str,
    /// A constant is read as what it is assigned to.
    constant: bool,
    /// A subquery's value arrives as text whatever its type.
    query: bool,
}

impl<'a> Given<'a> {
    fn written(text: &Text<'a>, from: usize, to: usize) -> Self {
        let first = text.text(from);
        let constant = (to == from + 1 && (first.starts_with(['\'', '$']) || text.is(from, "NULL")))
            || (to == from + 2 && text.is(from, "E") && text.text(from + 1).starts_with('\''));
        let query = text.paren(from) && text.t[from].mate + 1 == to && text.is_any(from + 1, &["SELECT", "WITH"]);
        Given { value: text.span(from, to), constant, query }
    }
}

/// `before`, a column's value, with the `given` one assigned at `steps`.
fn call(
    text: &Text<'_>,
    target: &Target,
    column: &str,
    before: &str,
    steps: &[(usize, usize)],
    Given { value, constant, query }: Given<'_>,
) -> Result<String, Refusal> {
    let slices: Vec<Option<usize>> = steps.iter().map(|&(lo, hi)| colon_in(text, lo, hi)).collect();
    let quoted = |lo: usize, hi: usize| hi == lo + 1 && text.text(lo).starts_with('\'');
    match target {
        Target::Plain(name) => {
            Err(("42804", format!("cannot subscript type {name} because it does not support subscripting")))
        }
        Target::Document => {
            if slices.iter().any(Option::is_some) {
                return Err(("42804", "jsonb subscript does not support slices".to_string()));
            }
            let value = if constant || query { format!("{value}::jsonb") } else { value.to_string() };
            let steps: Vec<&str> = steps.iter().map(|&(lo, hi)| text.span(lo, hi)).collect();
            Ok(format!("__rdb_jsonb_assign({before}, '{}', {value}, {})", column.replace('\'', "''"), steps.join(", ")))
        }
        Target::Array(element) => {
            let index = |lo: usize, hi: usize| {
                let written = text.span(lo, hi);
                if quoted(lo, hi) || text.is(lo, "NULL") { format!("{written}::integer") } else { written.to_string() }
            };
            if slices.iter().all(Option::is_none) {
                let steps: Vec<String> = steps.iter().map(|&(lo, hi)| index(lo, hi)).collect();
                return Ok(format!("__rdb_array_assign({before}, ({value})::{element}, {})", steps.join(", ")));
            }
            // A bound left out is the array's own, told from a NULL one by
            // whether it is written.
            let bound = |lo: usize, hi: usize| {
                if lo == hi { "false, 0".to_string() } else { format!("true, {}", index(lo, hi)) }
            };
            let bounds: Vec<String> = steps
                .iter()
                .zip(&slices)
                .map(|(&(lo, hi), slice)| match slice {
                    Some(colon) => format!("{}, {}", bound(lo, *colon), bound(colon + 1, hi)),
                    // Beside a slice, `[n]` is `[1:n]`.
                    None => format!("true, 1, true, {}", index(lo, hi)),
                })
                .collect();
            Ok(format!("__rdb_array_assign_slice({before}, ({value})::{element}[], {})", bounds.join(", ")))
        }
    }
}

/// A column an `INSERT` lists, once however many of its elements are.
struct Listed<'a> {
    name: String,
    /// As the list spells it.
    written: &'a str,
    /// The items it is, by their places in the list: each one's subscripts,
    /// none for the whole column.
    items: Vec<(usize, Vec<(usize, usize)>)>,
    /// What an element of it is assigned as.
    target: Option<Target>,
}

/// The type of each column of a query, where one is certain; `None` for a
/// query this does not read.
type ColumnsOfQuery<'a> = &'a dyn Fn(&str) -> Option<Vec<Option<i64>>>;

/// What one row of an `INSERT` into `table` gives the `listed` columns, of its
/// values, `given` by their places in the list, as `typed` knows them.
fn row_of<'v>(
    text: &Text<'_>,
    table: &str,
    listed: &[Listed<'_>],
    checks: &Checks<'_>,
    given: &dyn Fn(usize) -> Given<'v>,
    typed: &dyn Fn(usize) -> Option<i64>,
) -> Result<String, Refusal> {
    let mut out = Vec::with_capacity(listed.len());
    for column in listed {
        let Some(target) = &column.target else {
            out.push(given(column.items[0].0).value.to_string());
            continue;
        };
        let mut value = "NULL".to_string();
        for (n, steps) in &column.items {
            let given = given(*n);
            if given.value.eq_ignore_ascii_case("DEFAULT") {
                return Err(("0A000", "cannot set an array element to DEFAULT".to_string()));
            }
            if matches!(target, Target::Array(_)) {
                let slice = steps.iter().any(|&(lo, hi)| colon_in(text, lo, hi).is_some());
                if let Some(refusal) = typed(*n).and_then(|from| (checks.judge)(table, &column.name, slice, from)) {
                    return Err(refusal);
                }
            }
            value = call(text, target, &column.name, &value, steps, given)?;
        }
        out.push(value);
    }
    Ok(out.join(", "))
}

/// The `INSERT`s of `sql` whose lists have elements in them, with the columns
/// listed; `None` when it has none.
fn rewrite_inserts(
    sql: &str,
    target_of: TargetOf<'_>,
    checks: &Checks<'_>,
    columns_of: ColumnsOfQuery<'_>,
) -> Result<Option<String>, Refusal> {
    let Some(text) = Text::new(sql) else { return Ok(None) };
    let syntax = |message: &str| ("42601", message.to_string());
    let mut edits: Vec<(usize, usize, String)> = Vec::new();
    for insert in 0..text.t.len() {
        if !text.is(insert, "INSERT") || !text.is(insert + 1, "INTO") {
            continue;
        }
        let mut open = insert + 2;
        while text.kind(open + 1) == Some(Kind::Dot) {
            open += 2;
        }
        let Some(table) = text.name(open) else { continue };
        open += 1;
        if text.is(open, "AS") {
            open += 2;
        }
        if !text.paren(open) || text.is_any(open + 1, &["SELECT", "WITH", "VALUES", "TABLE"]) {
            continue;
        }
        let close = text.t[open].mate;
        let items = text.split(open + 1, close);
        let subscripted = |a: usize| matches!(text.kind(a), Some(Kind::Word | Kind::Quoted)) && text.text(a + 1) == "[";
        if !items.iter().any(|&(a, _)| subscripted(a)) {
            continue;
        }
        let mut listed: Vec<Listed<'_>> = Vec::new();
        for (n, &(a, b)) in items.iter().enumerate() {
            let Some(name) = text.name(a) else { return Ok(None) };
            let (steps, after) = steps_at(&text, a + 1, b);
            if after != b {
                return Ok(None);
            }
            let target = if steps.is_empty() {
                None
            } else {
                match target_of(&table, &name) {
                    Some(target) => Some(target?),
                    None => return Ok(None),
                }
            };
            match listed.iter_mut().find(|l| l.name == name) {
                // (No two items of it are the whole column.)
                Some(have) if have.target.is_some() && target.is_some() => have.items.push((n, steps)),
                Some(_) => return Err(("42701", format!("column \"{name}\" specified more than once"))),
                None => listed.push(Listed { name, written: text.text(a), items: vec![(n, steps)], target }),
            }
        }
        let hi = text.levels(insert)[0].1;
        let mut from = close + 1;
        if text.is(from, "OVERRIDING") {
            from += 3;
        }
        let mut end = text.find(from, hi, &["RETURNING"]).unwrap_or(hi);
        if let Some(conflict) = text.conflict(insert, hi) {
            end = end.min(conflict - 1);
        }
        while end > from && text.text(end - 1) == ";" {
            end -= 1;
        }
        let too_few = "INSERT has more target columns than expressions";
        let too_many = "INSERT has more expressions than target columns";
        let written: Vec<&str> = listed.iter().map(|l| l.written).collect();
        edits.push((text.t[open].end, text.t[close].start, written.join(", ")));
        if text.is(from, "VALUES") {
            for (a, b) in text.split(from + 1, end) {
                if !text.paren(a) || text.t[a].mate + 1 != b {
                    return Ok(None);
                }
                let values = text.split(a + 1, b - 1);
                if values.len() != items.len() {
                    return Err(syntax(if values.len() < items.len() { too_few } else { too_many }));
                }
                let given = |n: usize| Given::written(&text, values[n].0, values[n].1);
                let typed = |n: usize| (checks.typed)(None, given(n).value);
                edits.push((text.t[a].end, text.t[b - 1].start, row_of(&text, &table, &listed, checks, &given, &typed)?));
            }
            continue;
        }
        if from >= end {
            return Ok(None);
        }
        // `INSERT … SELECT`: over the query, its columns named by their places.
        let query = text.span(from, end);
        let types = columns_of(query);
        match width(&text, from, end).or_else(|| types.as_ref().map(Vec::len)) {
            Some(n) if n < items.len() => return Err(syntax(too_few)),
            Some(n) if n > items.len() => return Err(syntax(too_many)),
            Some(_) => {}
            None => {
                let message = "an INSERT of array elements from a query whose columns are not written out is not supported";
                return Err(("0A000", message.to_string()));
            }
        }
        let names: Vec<String> = (1..=items.len()).map(|n| format!("__given{n}")).collect();
        let types = types.filter(|t| t.len() == items.len());
        let given = |n: usize| Given { value: names[n].as_str(), constant: false, query: false };
        let typed = |n: usize| types.as_ref().and_then(|t| t[n]);
        let over = format!("SELECT {} FROM ({query}) AS __given({})", row_of(&text, &table, &listed, checks, &given, &typed)?, names.join(", "));
        edits.push((text.t[from].start, text.t[end - 1].end, over));
    }
    Ok((!edits.is_empty()).then(|| with_edits(sql, edits)))
}

/// How many columns the query in `lo..hi` answers, where its list says: not
/// with a `*` in it.
fn width(text: &Text<'_>, lo: usize, hi: usize) -> Option<usize> {
    crate::core::stack_limit::must();
    if text.paren(lo) {
        return width(text, lo + 1, text.t[lo].mate);
    }
    let main = if text.is(lo, "WITH") { text.main(lo, hi)?.1 } else { lo };
    if text.paren(main) && main > lo {
        return width(text, main + 1, text.t[main].mate);
    }
    if text.is(main, "VALUES") {
        return text.paren(main + 1).then(|| text.split(main + 2, text.t[main + 1].mate).len());
    }
    if !text.is(main, "SELECT") {
        return None;
    }
    let ends = ["FROM", "WHERE", "GROUP", "HAVING", "WINDOW", "ORDER", "LIMIT", "OFFSET", "FETCH", "FOR", "UNION", "INTERSECT", "EXCEPT"];
    let items = text.split(main + 1, text.find(main + 1, hi, &ends).unwrap_or(hi));
    let star = |&(a, b): &(usize, usize)| {
        b > a && text.kind(b - 1) == Some(Kind::Star) && (b == a + 1 || text.kind(b - 2) == Some(Kind::Dot) || text.is_any(b - 2, &["DISTINCT", "ALL"]))
    };
    (!items.is_empty() && !items.iter().any(star)).then_some(items.len())
}

#[cfg(test)]
mod tests {
    use super::{Target, UNCHECKED};

    fn target_of(table: &str, column: &str) -> Option<Result<Target, super::Refusal>> {
        (table == "t").then(|| match column {
            "js" => Ok(Target::Document),
            "arr" => Ok(Target::Array("integer".to_string())),
            "a" => Ok(Target::Plain("integer".to_string())),
            _ => Err(("42703", format!("column \"{column}\" of relation \"t\" does not exist"))),
        })
    }

    #[track_caller]
    fn check(sql: &str, expected: &str) {
        assert_eq!(super::rewrite(sql, &target_of, &UNCHECKED).unwrap().as_deref().unwrap_or("(as written)"), expected, "{sql}");
    }

    #[test]
    fn an_insert_lists_a_column_once() {
        let made = |sql: &str| {
            assert!(super::lists_an_element(sql), "{sql}");
            super::rewrite_inserts(sql, &target_of, &UNCHECKED, &|_| None)
        };
        assert_eq!(
            made("INSERT INTO t (id, arr[1], js['k'], arr[2]) VALUES (1, 5, '2', 6), (2, $1, NULL, 8) RETURNING arr[1]").unwrap().unwrap(),
            "INSERT INTO t (id, arr, js) VALUES \
             (1, __rdb_array_assign(__rdb_array_assign(NULL, (5)::integer, 1), (6)::integer, 2), __rdb_jsonb_assign(NULL, 'js', '2'::jsonb, 'k')), \
             (2, __rdb_array_assign(__rdb_array_assign(NULL, ($1)::integer, 1), (8)::integer, 2), __rdb_jsonb_assign(NULL, 'js', NULL::jsonb, 'k')) \
             RETURNING arr[1]",
        );
        assert_eq!(
            made("INSERT INTO t (id, arr[1:2][1]) SELECT n, v FROM u ON CONFLICT DO NOTHING").unwrap().unwrap(),
            "INSERT INTO t (id, arr) SELECT __given1, __rdb_array_assign_slice(NULL, (__given2)::integer[], true, 1, true, 2, true, 1, true, 1) \
             FROM (SELECT n, v FROM u) AS __given(__given1, __given2) ON CONFLICT DO NOTHING",
        );
        assert_eq!(made("INSERT INTO t (id, arr[1], arr) VALUES (1, 2, '{3}')").unwrap_err().0, "42701");
        assert_eq!(made("INSERT INTO t (id, arr[1]) VALUES (1)").unwrap_err().0, "42601");
        assert_eq!(made("INSERT INTO t (id, arr[1]) VALUES (1, DEFAULT)").unwrap_err().0, "0A000");
        assert_eq!(made("INSERT INTO t (id, a[1]) VALUES (1, 2)").unwrap_err().0, "42804");
        assert_eq!(made("INSERT INTO t (id, arr[1]) SELECT * FROM u").unwrap_err().0, "0A000");
        assert_eq!(made("INSERT INTO t (SELECT arr[1] FROM u)").unwrap(), None);
        for other in [
            "INSERT INTO t VALUES (ARRAY[1])",
            "INSERT INTO t (id, arr) VALUES (1, ARRAY[1])",
            "SELECT a[1] FROM t",
        ] {
            assert!(!super::lists_an_element(other), "{other}");
        }
    }

    #[test]
    fn a_star_is_the_columns_it_stands_for() {
        use super::Column;
        let columns = |table: &str| (table == "u").then(|| vec![Column::new("n", false), Column::new("Big", false)]);
        let listed = |sql: &str| super::stars_listed(sql, &columns);
        assert_eq!(listed("SELECT * FROM u").unwrap(), "SELECT u.n, u.\"Big\" FROM u");
        assert_eq!(listed("SELECT x.*, 2 * 3 FROM u x WHERE n > 1").unwrap(), "SELECT x.n, x.\"Big\", 2 * 3 FROM u x WHERE n > 1");
        assert_eq!(listed("SELECT * FROM (VALUES (1, 2)) v (a, b)").unwrap(), "SELECT v.a, v.b FROM (VALUES (1, 2)) v (a, b)");
        for other in ["SELECT n * 2 FROM u", "SELECT * FROM w", "SELECT count(*) FROM u", "VALUES (1)"] {
            assert_eq!(listed(other), None, "{other}");
        }
    }

    #[test]
    fn an_element_assigned_is_the_column_assigned() {
        check(
            "UPDATE t SET js['k'] = '1', a = a + 1 WHERE id = 1",
            "UPDATE t SET js = __rdb_jsonb_assign(js, 'js', '1'::jsonb, 'k'), a = a + 1 WHERE id = 1",
        );
        check(
            "UPDATE t SET js['k'][0] = to_jsonb(a), a = 2, js['m'] = NULL",
            "UPDATE t SET js = __rdb_jsonb_assign(__rdb_jsonb_assign(js, 'js', to_jsonb(a), 'k', 0), 'js', NULL::jsonb, 'm'), a = 2",
        );
        check(
            "UPDATE t AS x SET arr[2] = y.n FROM y WHERE y.id = x.id",
            "UPDATE t AS x SET arr = __rdb_array_assign(x.arr, (y.n)::integer, 2) FROM y WHERE y.id = x.id",
        );
        check(
            "UPDATE t SET arr[1:] = '{7}'",
            "UPDATE t SET arr = __rdb_array_assign_slice(arr, ('{7}')::integer[], true, 1, false, 0)",
        );
        check(
            "INSERT INTO t (id) VALUES (1) ON CONFLICT (id) DO UPDATE SET js['k'] = '1'",
            "INSERT INTO t (id) VALUES (1) ON CONFLICT (id) DO UPDATE SET js = __rdb_jsonb_assign(t.js, 'js', '1'::jsonb, 'k')",
        );
    }

    #[test]
    fn an_element_of_a_variable_is_assigned() {
        let made = |ty: &str, subscripts: &str, value: &str| super::of_variable(ty, subscripts, value).unwrap();
        assert_eq!(made("integer[]", "[i + 1]", "'5'"), "__rdb_array_assign(__rdb_held, ('5')::integer, i + 1)");
        assert_eq!(made("jsonb", "['Big']['x']", "'2'"), "__rdb_jsonb_assign(__rdb_held, '__rdb_held', '2'::jsonb, 'Big', 'x')");
        assert_eq!(made("text[]", "[1:2]", "'{a,b}'"), "__rdb_array_assign_slice(__rdb_held, ('{a,b}')::text[], true, 1, true, 2)");
        assert_eq!(super::of_variable("integer", "[1]", "'5'").unwrap_err().0, "42804");
        assert!(super::is_slice("[1:2]") && super::is_slice("[:]"));
        assert!(!super::is_slice("['a:b'][x::int]"));
    }

    #[test]
    fn others_are_left_or_refused() {
        check("UPDATE t SET a = arr[1]", "(as written)");
        check("UPDATE v SET js['k'] = '1'", "(as written)");
        let refused = |sql: &str| super::rewrite(sql, &target_of, &UNCHECKED).unwrap_err().0;
        assert_eq!(refused("UPDATE t SET a['k'] = 1"), "42804");
        assert_eq!(refused("UPDATE t SET js[1:2] = '1'"), "42804");
        assert_eq!(refused("UPDATE t SET zork['k'] = 1"), "42703");
        assert_eq!(refused("UPDATE t SET js = '{}', js['k'] = '1'"), "42601");
        assert_eq!(refused("UPDATE t SET js['k'] = DEFAULT"), "0A000");
    }
}
