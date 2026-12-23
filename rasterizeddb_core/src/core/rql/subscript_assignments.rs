//! `UPDATE t SET js['k'] = …, a[2] = …`: one element of a document or of an
//! array assigned, written as the call that answers the column's new value
//! (`__rdb_jsonb_assign`, `__rdb_array_assign`), which the column is then
//! assigned as by any other expression. Several assignments to elements of
//! one column are one call inside the other, in the order written, as
//! PostgreSQL applies them.

use super::whole_rows::{Kind, Text, is_temporary, with_edits};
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
    if memchr::memchr(b'[', sql.as_bytes()).is_none()
        || !contains_ignore_ascii_case(sql, b"UPDATE")
        || !contains_ignore_ascii_case(sql, b"SET")
    {
        return Ok(None);
    }
    rewrite(sql, &|table, column| {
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
    })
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
    let call = rewrite(&written, &|_: &str, _: &str| Some(Ok(target.clone())))?.ok_or_else(syntax)?;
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

fn rewrite(sql: &str, target_of: TargetOf<'_>) -> Result<Option<String>, Refusal> {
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
            let mut steps: Vec<(usize, usize)> = Vec::new();
            let mut i = a + 1;
            while i < b && text.text(i) == "[" {
                steps.push((i + 1, text.t[i].mate));
                i = text.t[i].mate + 1;
            }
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
            assigned[at].value = call(&text, &target?, &column, &before, &steps, (i + 1, b))?;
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

/// `before`, a column's value, with `value` assigned at `steps`.
fn call(
    text: &Text<'_>,
    target: &Target,
    column: &str,
    before: &str,
    steps: &[(usize, usize)],
    (from, to): (usize, usize),
) -> Result<String, Refusal> {
    let value = text.span(from, to);
    // A constant is read as what it is assigned to.
    let first = text.text(from);
    let constant = (to == from + 1 && (first.starts_with(['\'', '$']) || text.is(from, "NULL")))
        || (to == from + 2 && text.is(from, "E") && text.text(from + 1).starts_with('\''));
    // A subquery's value arrives as text whatever its type.
    let query = text.paren(from) && text.t[from].mate + 1 == to && text.is_any(from + 1, &["SELECT", "WITH"]);
    // One `:` between the bounds of a slice.
    let slices: Vec<Option<usize>> = steps
        .iter()
        .map(|&(lo, hi)| {
            let mut i = lo;
            while i < hi {
                if text.text(i) == ":" && text.text(i + 1) != ":" && !(i > lo && text.text(i - 1) == ":") {
                    return Some(i);
                }
                i = text.next(i);
            }
            None
        })
        .collect();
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
            let [slice] = slices[..] else {
                if slices.iter().any(Option::is_some) {
                    return Err(("0A000", "assigning to a slice of a multidimensional array is not supported".to_string()));
                }
                let steps: Vec<String> = steps.iter().map(|&(lo, hi)| index(lo, hi)).collect();
                return Ok(format!("__rdb_array_assign({before}, ({value})::{element}, {})", steps.join(", ")));
            };
            let (lo, hi) = steps[0];
            let Some(colon) = slice else {
                return Ok(format!("__rdb_array_assign({before}, ({value})::{element}, {})", index(lo, hi)));
            };
            // A bound left out is the array's own, told from a NULL one by
            // whether it is written.
            let bound = |lo: usize, hi: usize| {
                if lo == hi { "false, 0".to_string() } else { format!("true, {}", index(lo, hi)) }
            };
            Ok(format!(
                "__rdb_array_assign_slice({before}, ({value})::{element}[], {}, {})",
                bound(lo, colon),
                bound(colon + 1, hi)
            ))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::Target;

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
        assert_eq!(super::rewrite(sql, &target_of).unwrap().as_deref().unwrap_or("(as written)"), expected, "{sql}");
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
        let refused = |sql: &str| super::rewrite(sql, &target_of).unwrap_err().0;
        assert_eq!(refused("UPDATE t SET a['k'] = 1"), "42804");
        assert_eq!(refused("UPDATE t SET js[1:2] = '1'"), "42804");
        assert_eq!(refused("UPDATE t SET zork['k'] = 1"), "42703");
        assert_eq!(refused("UPDATE t SET js = '{}', js['k'] = '1'"), "42601");
        assert_eq!(refused("UPDATE t SET js['k'] = DEFAULT"), "0A000");
    }
}
