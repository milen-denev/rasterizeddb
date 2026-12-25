//! The rows a PL/pgSQL body holds in variables, and its dynamic statements.
//!
//! A `record` variable takes the shape of what is put into it; one declared
//! `t%ROWTYPE`, or with a table's name, has that table's columns from the
//! start and takes a row by position. Either way its fields are variables of
//! their own, named `record.field`. A row's own value says which it is:
//! nothing for a `record`, [`HELD`] or [`NULL_ROW`] for one of a table's shape.

use super::*;
use crate::core::rql::expr::cast_target;
use crate::core::rql::join::find_keyword;
use crate::core::rql::plpgsql_types;
use crate::core::sql_scan::is_identifier_byte;

type Vars = Vec<(String, String, Option<String>)>;

/// A row as its fields: name, type (empty for one that has no cast) and value.
type Fields = Vec<(String, String, Option<String>)>;

const HELD: &str = "row";
/// Not assigned yet, or set to NULL: its fields read NULL, and so does the
/// whole of it, which is not the row of NULLs that a query gives.
pub(super) const NULL_ROW: &str = "null row";

/// The type a value described as `oid` is cast to; empty where it stays text.
pub(super) fn type_of_oid(oid: u32) -> String {
    // A table's row is a record to a body.
    if crate::core::rql::catalog_model::is_row_type(i64::from(oid)) {
        return String::new();
    }
    let named = || {
        crate::core::rql::catalog_model::format_type(i64::from(oid), None)
            .filter(|t| !t.starts_with(RECORD) && (t.ends_with("[]") || cast_target(t).is_some()))
    };
    cast_of_oid(oid).or_else(|| reg_variables::type_of(oid)).map(str::to_string).or_else(named).unwrap_or_default()
}

/// Whether the variable `name` is a row.
fn is_row(vars: &Vars, name: &str) -> bool {
    vars.iter().rev().find(|(n, _, _)| n == name).is_some_and(|(_, ty, _)| ty == RECORD)
}

/// Whether the row `name` has a table's shape and holds NULL.
pub(super) fn is_null_row(vars: &[(String, String, Option<String>)], name: &str) -> bool {
    vars.iter().rev().find(|(n, _, _)| n == name).is_some_and(|(_, ty, value)| ty == RECORD && value.as_deref() == Some(NULL_ROW))
}

/// The fields of the row `name`, as many as it has.
fn fields_of(vars: &Vars, name: &str) -> Fields {
    vars.iter()
        .filter_map(|(field, ty, value)| {
            let field = field.strip_prefix(name)?.strip_prefix('.')?;
            Some((field.to_string(), ty.clone(), value.clone()))
        })
        .collect()
}

/// What a declared type is once the catalogue has been asked.
pub(super) enum Shape {
    Value(String),
    Row(Vec<(String, String)>),
}

/// The columns of the table or view `name`, as the session sees it.
async fn columns_of(database: &Arc<Database>, state: &mut SessionState, name: &str) -> io::Result<Option<Vec<(String, String)>>> {
    let real = state.temp_tables.iter().find(|t| t.name == name).map(|t| t.real.clone());
    if let Some(columns) = plpgsql_types::table_columns(database, real.as_deref().unwrap_or(name)) {
        return Ok(Some(columns));
    }
    if !database.names_a_view(name) {
        return Ok(None);
    }
    let described = Box::pin(query(database, state, &format!("SELECT * FROM {} LIMIT 0", quote_ident(name)))).await?;
    Ok(described.ok().map(|rows| rows.names.into_iter().zip(rows.types.into_iter().map(type_of_oid)).collect()))
}

pub(super) async fn shape_of(database: &Arc<Database>, state: &mut SessionState, ty: &str, vars: &Vars) -> io::Result<Result<Shape, Failure>> {
    let no_relation = |name: &str| Ok(Err(("42P01".to_string(), format!("relation \"{name}\" does not exist"))));
    let Some((name, kind)) = ty.rsplit_once('%') else {
        // `r t`: a table's name is the type of its rows.
        if ty != RECORD && !ty.contains(['(', '[', ' ']) && cast_target(ty).is_none() {
            let names = plpgsql_types::path(ty);
            if let Some(table) = names.last()
                && let Some(columns) = columns_of(database, state, table).await?
            {
                return Ok(Ok(Shape::Row(columns)));
            }
        }
        return Ok(Ok(Shape::Value(ty.to_string())));
    };
    let names = plpgsql_types::path(name);
    if kind == "rowtype" {
        let table = names.last().map(String::as_str).unwrap_or_default();
        return match columns_of(database, state, table).await? {
            Some(columns) => Ok(Ok(Shape::Row(columns))),
            None => no_relation(table),
        };
    }
    let of = |ty: &str| if kind == "type[]" { format!("{ty}[]") } else { ty.to_string() };
    let [.., table, column] = names.as_slice() else {
        // `x%TYPE`: another variable's.
        let name = names.last().map(String::as_str).unwrap_or_default();
        let Some((_, ty, value)) = vars.iter().rev().find(|(n, _, _)| n == name) else {
            return Ok(Err(("42704".into(), format!("variable \"{name}\" does not exist"))));
        };
        if ty == RECORD && value.is_some() {
            return Ok(Ok(Shape::Row(fields_of(vars, name).into_iter().map(|(n, ty, _)| (n, ty)).collect())));
        }
        return Ok(Ok(Shape::Value(of(ty))));
    };
    let Some(columns) = columns_of(database, state, table).await? else { return no_relation(table) };
    Ok(match plpgsql_types::type_in(&columns, column) {
        // (A type with no cast is held as text.)
        Some("") => Ok(Shape::Value("text".to_string())),
        Some(ty) => Ok(Shape::Value(of(ty))),
        None => Err(("42703".into(), format!("column \"{column}\" of relation \"{table}\" does not exist"))),
    })
}

/// Why the declared types of `block`, a routine's body, are none: the
/// catalogue's answer where the routine is created. `arguments` are its
/// parameters, by name and type.
pub(in crate::pgwire) async fn unknown_type(
    database: &Arc<Database>,
    state: &mut SessionState,
    block: &PlBlock,
    arguments: Vec<(String, String)>,
) -> io::Result<Option<Failure>> {
    let is_bound = crate::core::rql::plpgsql_cursors::is_bound;
    if !block.declarations.iter().any(|(_, ty, _)| ty.contains('%') && !is_bound(ty)) {
        return Ok(None);
    }
    let mut vars: Vars = arguments.into_iter().map(|(name, ty)| (name.to_ascii_lowercase(), ty, None)).collect();
    for (name, ty, _) in block.declarations.iter().filter(|(_, ty, _)| !is_bound(ty)) {
        let (ty, ..) = crate::core::rql::plpgsql_statements::plain_type(ty);
        match shape_of(database, state, ty, &vars).await? {
            Ok(Shape::Value(ty)) => vars.push((name.clone(), ty, None)),
            Ok(Shape::Row(_)) => vars.push((name.clone(), RECORD.to_string(), Some(NULL_ROW.to_string()))),
            Err(e) => return Ok(Some(e)),
        }
    }
    Ok(None)
}

/// The value of one expression a client wrote, and the type it has.
pub(super) async fn typed_value(database: &Arc<Database>, state: &mut SessionState, expr: &str) -> io::Result<Result<(Option<String>, String), Failure>> {
    Ok(match Box::pin(query_for_body(database, state, &format!("SELECT {expr}"))).await? {
        Ok(rows) => {
            let ty = rows.types.first().copied().map(type_of_oid).unwrap_or_default();
            Ok((rows.rows.into_iter().next().and_then(|r| r.into_iter().next()).flatten(), ty))
        }
        Err(e) => Err(failed(state, e)),
    })
}

/// The value of `expr`, its variables written in, as one of type `ty`.
#[allow(clippy::too_many_arguments)]
pub(super) async fn value_as(
    database: &Arc<Database>,
    state: &mut SessionState,
    ctx: &Context<'_>,
    expr: &str,
    ty: &str,
    new: Option<&Values>,
    old: Option<&Values>,
    vars: &Vars,
) -> io::Result<Result<Option<String>, Failure>> {
    if let Some((value, from)) = plain_values::value(ctx.database, expr, vars) {
        return fit(database, state, ty, from, value).await;
    }
    let text = match substitute(expr, ctx, new, old, vars) {
        Ok(text) => text,
        Err(e) => return Ok(Err(e)),
    };
    match typed_value(database, state, &text).await? {
        Ok((value, from)) => fit(database, state, ty, &from, value).await,
        Err(e) => Ok(Err(e)),
    }
}

/// Whether `v` has the digits or the length `ty` gives already, so a value
/// read from a column of that type is not cast to it again.
fn has_its_digits(ty: &str, v: &str) -> bool {
    let Some((base, rest)) = ty.split_once('(') else { return true };
    let Some((digits, _)) = rest.split_once(')') else { return false };
    let mut digits = digits.split(',').map(|n| n.trim().parse::<usize>().ok());
    let Some(Some(first)) = digits.next() else { return false };
    let decimals = |v: &str| v.split_once('.').map_or(0, |(_, f)| f.bytes().take_while(u8::is_ascii_digit).count());
    match base.trim() {
        "numeric" | "decimal" => {
            let scale = digits.next().flatten().unwrap_or(0);
            let whole = v.trim_start_matches('-').split('.').next().unwrap_or("").trim_start_matches('0');
            v.bytes().all(|b| b.is_ascii_digit() || matches!(b, b'-' | b'.'))
                && decimals(v) == scale
                && whole.len() + scale <= first
        }
        "timestamp" | "timestamptz" | "time" | "timetz" => decimals(v) <= first,
        "bit" => v.len() == first,
        _ => false,
    }
}

/// What `ty` is under any of its names, without its length; `None` for one
/// whose values are kept as they come (an enum, an array).
fn plain(ty: &str) -> Option<&'static str> {
    match ty.trim() {
        "json" => Some("json"),
        "time" | "time without time zone" => Some("time"),
        ty if ty.starts_with("time(") && !ty.contains("with time zone") => Some("time"),
        ty => returned_rows::known_type(ty).filter(|(_, array)| !array).map(|(name, _)| name),
    }
}

/// Whether `v` is a whole number that a variable of type `ty` holds as it is
/// written.
fn is_whole(ty: &str, v: &str) -> bool {
    v.parse::<i64>().is_ok_and(|n| {
        n.to_string() == v
            && match ty {
                "smallint" => i16::try_from(n).is_ok(),
                "integer" => i32::try_from(n).is_ok(),
                _ => true,
            }
    })
}

/// Whether `v`, of type `from`, is what a variable of type `ty` holds, so no
/// cast is needed. A text is none of a date's or a number's until the cast
/// has read it.
fn is_kept(ty: &str, from: &str, v: &str) -> bool {
    let to = plain(ty);
    match to {
        Some("smallint" | "integer" | "bigint") => is_whole(to.unwrap_or_default(), v),
        None => has_its_digits(ty, v),
        Some(name) => {
            let of = plain(from);
            (of == to || name == "numeric" && matches!(of, Some("smallint" | "integer" | "bigint"))) && has_its_digits(ty, v)
        }
    }
}

/// `value`, of type `from`, as an assignment to a variable of type `ty` takes
/// it: rounded to a whole number or to the digits `ty` has, padded to its
/// length, and refused past it.
pub(super) async fn fit(
    database: &Arc<Database>,
    state: &mut SessionState,
    ty: &str,
    from: &str,
    value: Option<String>,
) -> io::Result<Result<Option<String>, Failure>> {
    let Some(v) = value.as_deref() else { return Ok(Ok(None)) };
    if reg_variables::is_shown_as_text(ty) || reg_variables::is_shown_as_text(from) {
        if let Some(held) = Box::pin(reg_variables::assigned(database, state, ty, from, v)).await? {
            return Ok(held);
        }
    }
    if ty.is_empty() || ty == RECORD || ty.ends_with(']') {
        return Ok(Ok(value));
    }
    let shown = match (from, v) {
        ("boolean", "t") => "true",
        ("boolean", "f") => "false",
        _ => v,
    };
    if ty == "text" {
        return Ok(Ok(Some(shown.to_string())));
    }
    if let Some(Ok(typmod)) = crate::core::rql::type_modifier::parse_text_typmod(ty) {
        if typmod.length().is_none() {
            return Ok(Ok(Some(shown.to_string())));
        }
        return Ok(match typmod.assign(shown) {
            Ok(text) => Ok(Some(typmod.pad(text).into_owned())),
            Err(message) => Err(("22001".into(), message)),
        });
    }
    if is_kept(ty, from, v) {
        return Ok(Ok(value));
    }
    let from = match from {
        "numeric" | "real" | "double precision" | "timestamp" | "timestamptz" | "date" | "time" | "interval" => Some(from),
        _ => None,
    };
    let cast = format!("CAST({} AS {ty})", literal(&value, from));
    if let Some((value, _)) = plain_values::value(database, &cast, &[]) {
        return Ok(Ok(value));
    }
    Ok(Box::pin(value_of(database, state, &cast)).await?)
}

/// Where the variable or field `target` names is in `vars`, when the body may
/// set it.
pub(super) fn place_of(vars: &Vars, target: &str) -> Result<usize, Failure> {
    let at = found_at(vars, target)?;
    let row = vars[at].0.split_once('.').map_or(target, |(row, _)| row);
    let is_constant = |at: usize| plpgsql_statements::holds(vars, at, plpgsql_statements::CONSTANT);
    if is_constant(at) || vars.iter().rposition(|(name, ty, _)| name == row && ty == RECORD).is_some_and(is_constant) {
        return Err(constant(row.trim_matches('"')));
    }
    Ok(at)
}

fn constant(name: &str) -> Failure {
    ("22005".into(), format!("variable \"{name}\" is declared CONSTANT"))
}

pub(super) fn found_at(vars: &Vars, target: &str) -> Result<usize, Failure> {
    if let Some(at) = vars.iter().rposition(|(name, _, _)| name == target) {
        return Ok(at);
    }
    // `"My Var"`, which an assignment's target has in small letters.
    if let Some(quoted) = target.strip_prefix('"').and_then(|t| t.strip_suffix('"')) {
        let quoted = quoted.replace("\"\"", "\"");
        let named = |same: &dyn Fn(&str) -> bool| vars.iter().rposition(|(name, _, _)| same(name));
        if let Some(at) = named(&|name| name == quoted).or_else(|| named(&|name| name.eq_ignore_ascii_case(&quoted))) {
            return Ok(at);
        }
    }
    if let Some((record, column)) = target.split_once('.')
        && is_row(vars, record.trim())
    {
        let record = record.trim();
        let column = column.trim().trim_matches('"').replace("\"\"", "\"");
        let prefix = format!("{record}.");
        let field = |name: &str| name.strip_prefix(prefix.as_str()).is_some_and(|n| same_column(n, &column));
        return vars.iter().rposition(|(name, _, _)| field(name)).ok_or_else(|| {
            match vars.iter().any(|(name, _, _)| name.starts_with(&prefix)) {
                true => ("42703".to_string(), format!("record \"{record}\" has no field \"{column}\"")),
                false => plpgsql_statements::not_assigned(record),
            }
        });
    }
    // `f.a`, `block.a`.
    if let Some((label, rest)) = target.split_once('.')
        && let Some(at) = plpgsql_statements::of_label(vars, label.trim(), &rest.trim().replace('"', ""))
    {
        return Ok(at);
    }
    Err(("42601".into(), format!("\"{target}\" is not a known variable")))
}

/// Where the other of a parameter's two names is: its place, `$1`, stands
/// right after the name.
fn twin(vars: &Vars, at: usize) -> Option<usize> {
    let placed = |at: usize| vars.get(at).is_some_and(|(name, _, _)| name.starts_with('$'));
    let named = |at: usize| vars.get(at).is_some_and(|(name, _, _)| !name.starts_with(['$', '#']));
    if placed(at) {
        return at.checked_sub(1).filter(|before| named(*before));
    }
    (named(at) && placed(at + 1)).then_some(at + 1)
}

/// Gives the variable at `at` its value; a row one of whose fields has one is
/// no longer NULL.
fn set(vars: &mut Vars, at: usize, value: Option<String>) {
    // A parameter goes by its name and by its place.
    if let Some(twin) = twin(vars, at) {
        vars[twin].2 = value.clone();
    }
    vars[at].2 = value;
    let Some(row) = vars[at].0.split_once('.').map(|(row, _)| row.to_string()) else { return };
    if let Some(row) = vars.iter_mut().rev().find(|(name, ty, _)| *name == row && ty == RECORD)
        && row.2.as_deref() == Some(NULL_ROW)
    {
        row.2 = Some(HELD.to_string());
    }
}

/// [`set`] of a value the variable is declared to take: no NULL into one that
/// is `NOT NULL`.
pub(super) fn put(vars: &mut Vars, at: usize, value: Option<String>) -> Result<(), Failure> {
    if value.is_none() && plpgsql_statements::holds(vars, at, plpgsql_statements::NOT_NULL) {
        return Err(("22004".into(), format!("null value cannot be assigned to variable \"{}\" declared NOT NULL", vars[at].0)));
    }
    set(vars, at, value);
    Ok(())
}

/// Gives the variable at `at` a value of the type `from`, as its own type
/// holds it.
pub(super) async fn keep(
    database: &Arc<Database>,
    state: &mut SessionState,
    vars: &mut Vars,
    at: usize,
    from: &str,
    value: Option<String>,
) -> io::Result<Result<(), Failure>> {
    let ty = vars[at].1.clone();
    Ok(fit(database, state, &ty, from, value).await?.and_then(|value| put(vars, at, value)))
}

/// `value` as `NEW` keeps it in `column`: the number of an object's name in
/// one of `regclass` or its kin.
async fn kept_in_new(
    database: &Arc<Database>,
    state: &mut SessionState,
    ctx: &Context<'_>,
    column: &str,
    value: Option<String>,
) -> io::Result<Result<Option<String>, Failure>> {
    let ty = field(ctx.fields, column.trim_matches('"')).and_then(crate::core::rql::type_modifier::reg_type_of);
    let (Some(ty), Some(name)) = (ty, value.as_deref()) else { return Ok(Ok(value)) };
    Ok(Box::pin(reg_variables::number_of(database, state, ty, name)).await?.map(Some))
}

/// `NEW.column := value`.
fn set_new(ctx: &Context<'_>, new: &mut Option<Values>, column: &str, value: Option<String>) -> Result<(), Failure> {
    let column = column.trim_matches('"');
    let Some(row) = new.as_mut() else {
        return Err(failure(format!("record \"NEW\" is not assigned in a {} trigger", ctx.event.word())));
    };
    match row.iter_mut().find(|(name, _)| same_column(name, column)) {
        Some(cell) => {
            cell.1 = value;
            Ok(())
        }
        None => Err(("42703".into(), format!("record \"NEW\" has no field \"{column}\""))),
    }
}

/// `target := expr`: a variable, a row's field, a whole row, or a column of
/// `NEW`.
#[allow(clippy::too_many_arguments)]
pub(super) async fn assign(
    database: &Arc<Database>,
    state: &mut SessionState,
    ctx: &Context<'_>,
    target: &str,
    expr: &str,
    new: &mut Option<Values>,
    old: Option<&Values>,
    vars: &mut Vars,
) -> io::Result<Result<(), Failure>> {
    if let Some(at) = triggers::subscripts_at(target) {
        let (name, subscripts) = (&target[..at], &target[at..]);
        return assign_element(database, state, ctx, (name, subscripts), expr, new, old, vars).await;
    }
    if is_row(vars, target) {
        return assign_whole(database, state, ctx, target, expr, new.as_ref(), old, vars).await;
    }
    if target == "new" && !ctx.function {
        return Ok(match returned_row(database, state, ctx, expr, new.as_ref(), old, vars).await? {
            Some(Ok(row)) => {
                *new = row;
                Ok(())
            }
            Some(Err(e)) => Err(e),
            None => Err(("0A000".into(), format!("assigning {expr} to NEW is not supported yet"))),
        });
    }
    let of_a_row = target.split_once('.').is_some_and(|(row, _)| is_row(vars, row));
    if !of_a_row && let Some(column) = target.strip_prefix("new.") {
        let text = match substitute(expr, ctx, new.as_ref(), old, vars) {
            Ok(text) => text,
            Err(e) => return Ok(Err(e)),
        };
        let value = match Box::pin(value_of(database, state, &text)).await? {
            Ok(value) => value,
            Err(e) => return Ok(Err(e)),
        };
        return Ok(match kept_in_new(database, state, ctx, column, value).await? {
            Ok(value) => set_new(ctx, new, column, value),
            Err(e) => Err(e),
        });
    }
    if !of_a_row && target.starts_with("old.") {
        return Ok(Err(("0A000".into(), "assigning to OLD is not supported".into())));
    }
    let at = match place_of(vars, target) {
        Ok(at) => at,
        Err(e) => return Ok(Err(e)),
    };
    let ty = vars[at].1.clone();
    Ok(value_as(database, state, ctx, expr, &ty, new.as_ref(), old, vars).await?.and_then(|value| put(vars, at, value)))
}

/// `a[1] := expr`, `js['k'] := expr`: an element of a variable, of a row's
/// field or of a `jsonb` column of `NEW`.
#[allow(clippy::too_many_arguments)]
async fn assign_element(
    database: &Arc<Database>,
    state: &mut SessionState,
    ctx: &Context<'_>,
    (name, subscripts): (&str, &str),
    expr: &str,
    new: &mut Option<Values>,
    old: Option<&Values>,
    vars: &mut Vars,
) -> io::Result<Result<(), Failure>> {
    use crate::core::rql::subscript_assignments as elements;
    let refused = |(code, message): (&'static str, String)| Ok(Err((code.to_string(), message)));
    let of_a_row = name.split_once('.').is_some_and(|(row, _)| is_row(vars, row));
    let column = name.strip_prefix("new.").filter(|_| !of_a_row && !ctx.function);
    let (place, ty, held) = match column {
        Some(column) => {
            let column = column.trim_matches('"');
            let held = new.as_ref().and_then(|row| row.iter().find(|(name, _)| same_column(name, column)));
            let ty = field(ctx.fields, column).and_then(cast_of);
            let (Some((_, held)), Some(ty)) = (held, ty) else {
                return Ok(Err(("0A000".into(), format!("assigning an element of {name} is not supported"))));
            };
            (None, ty.to_string(), held.clone())
        }
        None => match place_of(vars, name) {
            Ok(at) => (Some(at), vars[at].1.clone(), vars[at].2.clone()),
            Err(e) => return Ok(Err(e)),
        },
    };
    let element = match elements::element_type(&ty) {
        Ok(element) if elements::is_slice(subscripts) && ty != "jsonb" => format!("{element}[]"),
        Ok(element) => element.to_string(),
        Err(e) => return refused(e),
    };
    let value = match value_as(database, state, ctx, expr, &element, new.as_ref(), old, vars).await? {
        Ok(value) => value,
        Err(e) => return Ok(Err(e)),
    };
    let subscripts = match substitute(subscripts, ctx, new.as_ref(), old, vars) {
        Ok(text) => text,
        Err(e) => return Ok(Err(e)),
    };
    let call = match elements::of_variable(&ty, &subscripts, &literal(&value, None)) {
        Ok(call) => call.replacen(elements::OLD_VALUE, &literal(&held, Some(&ty)), 1),
        Err(e) => return refused(e),
    };
    let made = match Box::pin(value_of(database, state, &call)).await? {
        Ok(made) => made,
        Err(e) => return Ok(Err(e)),
    };
    Ok(match (place, column) {
        (None, Some(column)) => set_new(ctx, new, column, made),
        (Some(at), _) => put(vars, at, made),
        (None, None) => Ok(()),
    })
}

/// The row that `word` names, `Some(None)` for a NULL one; `None` where it
/// names none.
fn row_named(word: &str, ctx: &Context<'_>, new: Option<&Values>, old: Option<&Values>, vars: &Vars) -> Option<Option<Fields>> {
    let word = word.trim().to_ascii_lowercase();
    if is_row(vars, &word) {
        let fields = fields_of(vars, &word);
        return Some((!fields.is_empty() && !is_null_row(vars, &word)).then_some(fields));
    }
    if !ctx.names_a_row(&word) {
        return None;
    }
    let row = if word == "new" { new } else { old };
    let typed = |(name, value): &(String, Option<String>)| {
        let f = field(ctx.fields, name);
        // (One of `regclass` has its number here, which `fit` names.)
        let ty = f.and_then(crate::core::rql::type_modifier::reg_type_of).or_else(|| f.and_then(read_cast_of)).unwrap_or_default();
        (name.clone(), ty.to_string(), value.clone())
    };
    Some(row.map(|row| row.iter().map(typed).collect()))
}

/// The row `expr` is: another one, `NULL`, `ROW(a, b)`, `(a, b)`, or the first
/// of a `COALESCE` that is not NULL.
pub(super) async fn row_value(
    database: &Arc<Database>,
    state: &mut SessionState,
    ctx: &Context<'_>,
    expr: &str,
    new: Option<&Values>,
    old: Option<&Values>,
    vars: &Vars,
) -> io::Result<Result<Option<Fields>, Failure>> {
    let e = expr.trim();
    // `ROW(…)::t`: the target gives the fields their types.
    let e = match e.rsplit_once("::") {
        Some((row, table))
            if row.trim_end().ends_with(')')
                && table.trim().chars().all(|c| c.is_alphanumeric() || matches!(c, '_' | '.' | '"'))
                && crate::core::sql_scan::matching_close(row, row.find('(').unwrap_or(0)) == Some(row.trim_end().len() - 1) =>
        {
            row.trim_end()
        }
        _ => e,
    };
    let named = |word: &str| match word.trim().eq_ignore_ascii_case("NULL") {
        true => Some(None),
        false => row_named(word, ctx, new, old, vars),
    };
    if let Some(row) = named(crate::core::sql_scan::without_outer_parentheses(e)) {
        return Ok(Ok(row));
    }
    // What is in the parentheses the whole text is, after `word`.
    let inside = |word: &str| {
        let open = e.get(word.len()..)?;
        let open = e.len() - open.trim_start().len();
        (e[..word.len()].eq_ignore_ascii_case(word)
            && e[open..].starts_with('(')
            && crate::core::sql_scan::matching_close(e, open) == Some(e.len() - 1))
        .then(|| &e[open + 1..e.len() - 1])
    };
    if let Some(list) = inside("COALESCE") {
        let rows: Option<Vec<_>> = crate::core::sql_scan::split_top_level(list, b',').into_iter().map(named).collect();
        if let Some(rows) = rows {
            return Ok(Ok(rows.into_iter().flatten().next()));
        }
    }
    let list = inside("ROW").or_else(|| inside("").filter(|list| crate::core::sql_scan::split_top_level(list, b',').len() > 1));
    let Some(list) = list else {
        return Ok(Err(("0A000".into(), format!("assigning {e} to a row is not supported yet; SELECT … INTO gives it one"))));
    };
    if list.trim().is_empty() {
        return Ok(Ok(Some(Vec::new())));
    }
    let text = match substitute(list, ctx, new, old, vars) {
        Ok(text) => text,
        Err(e) => return Ok(Err(e)),
    };
    let found = match Box::pin(query_for_body(database, state, &format!("SELECT {text}"))).await? {
        Ok(found) => found,
        Err(e) => return Ok(Err(failed(state, e))),
    };
    let values = found.rows.into_iter().next().unwrap_or_default();
    let typed = found.types.into_iter().map(type_of_oid).chain(std::iter::repeat(String::new()));
    Ok(Ok(Some(values.into_iter().zip(typed).enumerate().map(|(n, (value, ty))| (format!("f{}", n + 1), ty, value)).collect())))
}

/// `row := expr`.
#[allow(clippy::too_many_arguments)]
async fn assign_whole(
    database: &Arc<Database>,
    state: &mut SessionState,
    ctx: &Context<'_>,
    target: &str,
    expr: &str,
    new: Option<&Values>,
    old: Option<&Values>,
    vars: &mut Vars,
) -> io::Result<Result<(), Failure>> {
    if let Err(e) = settable_row(vars, target) {
        return Ok(Err(e));
    }
    match row_value(database, state, ctx, expr, new, old, vars).await? {
        Ok(None) if is_not_null(vars, target) => {
            Ok(Err(("22004".into(), format!("null value cannot be assigned to variable \"{target}\" declared NOT NULL"))))
        }
        Ok(row) => fill(database, state, vars, target, row).await,
        Err(e) => Ok(Err(e)),
    }
}

/// Refuses to give the row variable `target` another row when it is
/// `CONSTANT`.
fn settable_row(vars: &Vars, target: &str) -> Result<(), Failure> {
    let at = vars.iter().rposition(|(name, _, _)| name == target);
    match at.is_some_and(|at| plpgsql_statements::holds(vars, at, plpgsql_statements::CONSTANT)) {
        true => Err(constant(target)),
        false => Ok(()),
    }
}

fn is_not_null(vars: &Vars, target: &str) -> bool {
    let at = vars.iter().rposition(|(name, _, _)| name == target);
    at.is_some_and(|at| plpgsql_statements::holds(vars, at, plpgsql_statements::NOT_NULL))
}

/// Puts `row` into the row variable `target`: by position into the columns
/// of one of a table's shape, NULL in those past its end.
pub(super) async fn fill(
    database: &Arc<Database>,
    state: &mut SessionState,
    vars: &mut Vars,
    target: &str,
    row: Option<Fields>,
) -> io::Result<Result<(), Failure>> {
    let Some(at) = vars.iter().rposition(|(name, ty, _)| name == target && ty == RECORD) else {
        return Ok(Err(("42601".into(), format!("\"{target}\" is not a known variable"))));
    };
    let prefix = format!("{target}.");
    if vars[at].2.is_none() {
        vars.retain(|(name, _, _)| !name.starts_with(&prefix));
        vars.extend(row.unwrap_or_default().into_iter().map(|(name, ty, value)| (format!("{prefix}{name}"), ty, value)));
        return Ok(Ok(()));
    }
    let state_of_it = if row.is_some() { HELD } else { NULL_ROW };
    let mut values = row.unwrap_or_default().into_iter();
    let columns: Vec<usize> = (0..vars.len()).filter(|n| vars[*n].0.starts_with(&prefix)).collect();
    // Every value before any is put in: one refused leaves the row as it was.
    let mut fitted = Vec::with_capacity(columns.len());
    for column in &columns {
        let value = match values.next() {
            Some((_, from, value)) => match fit(database, state, &vars[*column].1, &from, value).await? {
                Ok(value) => value,
                Err(e) => return Ok(Err(e)),
            },
            None => None,
        };
        fitted.push(value);
    }
    for (column, value) in columns.into_iter().zip(fitted) {
        vars[column].2 = value;
    }
    vars[at].2 = Some(state_of_it.to_string());
    Ok(Ok(()))
}

/// Puts one row of a query into `targets`, NULL in each when there is none:
/// a row variable takes all of it, anything else a value by position.
#[allow(clippy::too_many_arguments)]
pub(super) async fn place_row(
    database: &Arc<Database>,
    state: &mut SessionState,
    ctx: &Context<'_>,
    new: &mut Option<Values>,
    vars: &mut Vars,
    targets: &[String],
    names: &[String],
    types: &[u32],
    row: Option<Vec<Option<String>>>,
) -> io::Result<Result<(), Failure>> {
    let row = match row {
        Some(row) if types.iter().any(|oid| reg_variables::type_of(*oid).is_some()) => {
            Some(Box::pin(reg_variables::names_in(database, state, types, row)).await?)
        }
        row => row,
    };
    if let [target] = targets
        && is_row(vars, target)
    {
        if let Err(e) = settable_row(vars, target) {
            return Ok(Err(e));
        }
        if !vars.iter().rev().any(|(name, ty, value)| name == target && ty == RECORD && value.is_some()) {
            return Ok(assign_row(database, vars, targets, names, types, row));
        }
        let typed = types.iter().copied().map(type_of_oid).chain(std::iter::repeat(String::new()));
        let row: Fields = row.unwrap_or_default().into_iter().zip(typed).map(|(value, ty)| (String::new(), ty, value)).collect();
        return fill(database, state, vars, target, Some(row)).await;
    }
    let mut values = row.unwrap_or_default().into_iter();
    for (n, target) in targets.iter().enumerate() {
        let value = values.next().flatten();
        let of_a_row = target.split_once('.').is_some_and(|(row, _)| is_row(vars, row));
        if !ctx.function && !of_a_row && let Some(column) = target.strip_prefix("new.") {
            let value = match kept_in_new(database, state, ctx, column, value).await? {
                Ok(value) => value,
                Err(e) => return Ok(Err(e)),
            };
            if let Err(e) = set_new(ctx, new, column, value) {
                return Ok(Err(e));
            }
            continue;
        }
        let at = match place_of(vars, target) {
            Ok(at) => at,
            Err(e) => return Ok(Err(e)),
        };
        if vars[at].1 == RECORD {
            return Ok(Err(("42601".into(), format!("record variable \"{target}\" cannot be part of a multiple-item INTO list"))));
        }
        let from = types.get(n).copied().map(type_of_oid).unwrap_or_default();
        if let Err(e) = keep(database, state, vars, at, &from, value).await? {
            return Ok(Err(e));
        }
    }
    Ok(Ok(()))
}

/// The row an `INTO` takes of those `query` gave. A write gives one at most;
/// `strict`, there must be one, and no other.
pub(super) fn one_row(rows: Vec<Vec<Option<String>>>, query: &str, strict: bool) -> Result<Option<Vec<Option<String>>>, Failure> {
    let writes = || ["INSERT", "UPDATE", "DELETE", "MERGE"].iter().any(|w| first_word(query).eq_ignore_ascii_case(w));
    if rows.len() > 1 && (strict || writes()) {
        let hint = "Make sure the query returns a single row, or use LIMIT 1.";
        return Err(plpgsql_statements::refused("P0003", "query returned more than one row", Some(hint)));
    }
    if rows.is_empty() && strict {
        return Err(plpgsql_statements::refused("P0002", "query returned no rows", None));
    }
    Ok(rows.into_iter().next())
}

/// What a row trigger's `RETURN expr` gives, when it is a row of the body's
/// own: its values by position as those of the table's row. `None` where
/// `expr` is no row.
pub(super) async fn returned_row(
    database: &Arc<Database>,
    state: &mut SessionState,
    ctx: &Context<'_>,
    expr: &str,
    new: Option<&Values>,
    old: Option<&Values>,
    vars: &Vars,
) -> io::Result<Option<Result<Option<Values>, Failure>>> {
    let e = expr.trim();
    let opens_row = e.starts_with('(') || (e.len() > 3 && e.as_bytes()[..3].eq_ignore_ascii_case(b"ROW") && !is_identifier_byte(e.as_bytes()[3]));
    if !opens_row && row_named(e, ctx, new, old, vars).is_none() {
        return Ok(None);
    }
    let row = match row_value(database, state, ctx, e, new, old, vars).await? {
        Ok(row) => row,
        Err(e) => return Ok(Some(Err(e))),
    };
    let (Some(row), Some(like)) = (row, new.or(old)) else { return Ok(Some(Ok(None))) };
    if row.len() != like.len() {
        let message = "returned row structure does not match the structure of the triggering table";
        return Ok(Some(Err(("42804".into(), message.into()))));
    }
    let mut returned: Values = Vec::with_capacity(row.len());
    for ((name, _), (_, _, value)) in like.iter().zip(row) {
        match kept_in_new(database, state, ctx, name, value).await? {
            Ok(value) => returned.push((name.clone(), value)),
            Err(e) => return Ok(Some(Err(e))),
        }
    }
    Ok(Some(Ok(Some(returned))))
}

/// The statements of an `EXECUTE`, and where what the last of them gives goes.
pub(super) struct Dynamic {
    pub(super) texts: Vec<String>,
    pub(super) targets: Vec<String>,
    pub(super) strict: bool,
}

/// Reads `expr [INTO [STRICT] targets] [USING values]`, the two in either
/// order: the statements the expression computes, the values written in.
/// The targets are split off before the variables are written in, or a target
/// would be its own value.
pub(super) async fn dynamic(
    database: &Arc<Database>,
    state: &mut SessionState,
    ctx: &Context<'_>,
    expr: &str,
    new: Option<&Values>,
    old: Option<&Values>,
    vars: &Vars,
) -> io::Result<Result<Dynamic, Failure>> {
    let into = find_keyword(expr, "INTO", 0);
    let using = find_keyword(expr, "USING", 0);
    // Each clause ends where the other starts, or with the statement.
    let clause = |at: Option<usize>, word: &str, other: Option<usize>| {
        at.map(|at| &expr[at + word.len()..other.filter(|o| *o > at).unwrap_or(expr.len())])
    };
    let (targets, strict) = clause(into, "INTO", using).map_or(("", false), triggers::after_strict);
    let targets: Vec<String> = targets.split(',').map(|t| t.trim().to_ascii_lowercase()).filter(|t| !t.is_empty()).collect();
    if into.is_some() && (targets.is_empty() || targets.iter().any(|t| !t.contains('"') && t.contains(char::is_whitespace))) {
        return Ok(Err(("42601".into(), "EXECUTE … INTO names no variable".into())));
    }
    let end = into.into_iter().chain(using).min().unwrap_or(expr.len());
    let text = match substitute(expr[..end].trim(), ctx, new, old, vars) {
        Ok(text) => text,
        Err(e) => return Ok(Err(e)),
    };
    let mut sql = match Box::pin(value_of(database, state, &text)).await? {
        Ok(Some(sql)) => sql,
        Ok(None) => return Ok(Err(("22004".into(), "query string argument of EXECUTE is null".into()))),
        Err(e) => return Ok(Err(e)),
    };
    if let Some(values) = clause(using, "USING", into) {
        let text = match substitute(values, ctx, new, old, vars) {
            Ok(text) => text,
            Err(e) => return Ok(Err(e)),
        };
        // Computed whether or not the text reads them.
        let given = match Box::pin(query_for_body(database, state, &format!("SELECT {text}"))).await? {
            Ok(rows) => rows,
            Err(e) => return Ok(Err(failed(state, e))),
        };
        let types = given.types.into_iter().map(type_of_oid).chain(std::iter::repeat(String::new()));
        let values: Vec<String> =
            given.rows.into_iter().next().unwrap_or_default().iter().zip(types).map(|(value, ty)| variable_literal(database, &ty, value)).collect();
        sql = match with_values(&sql, &values) {
            Ok(sql) => sql,
            Err(e) => return Ok(Err(e)),
        };
    }
    let texts = if sql.contains(';') { crate::pgwire::split_statements(&sql) } else { vec![sql] };
    let texts = texts.into_iter().filter(|t| !crate::core::sql_scan::after_leading_comments(t).trim().is_empty()).collect();
    Ok(Ok(Dynamic { texts, targets, strict }))
}

/// `sql` with each `$n` outside its quotes and comments as the n-th of
/// `values`.
fn with_values(sql: &str, values: &[String]) -> Result<String, Failure> {
    let bytes = sql.as_bytes();
    let mut out = String::with_capacity(sql.len() + 32);
    let (mut copied, mut i) = (0, 0);
    while i < bytes.len() {
        if let Some(end) = crate::core::sql_scan::skip_quoted(bytes, i).or_else(|| crate::core::sql_scan::skip_comment(bytes, i)) {
            i = end.max(i + 1);
            continue;
        }
        // (`a$1` is a name.)
        let named = bytes[i] == b'$'
            && bytes.get(i + 1).is_some_and(u8::is_ascii_digit)
            && !(i > 0 && (is_identifier_byte(bytes[i - 1]) || bytes[i - 1] == b'$'));
        if !named {
            i += 1;
            continue;
        }
        let end = i + 1 + bytes[i + 1..].iter().take_while(|b| b.is_ascii_digit()).count();
        let value = sql[i + 1..end].parse::<usize>().ok().and_then(|n| n.checked_sub(1)).and_then(|n| values.get(n));
        let Some(value) = value else {
            return Err(("42P02".into(), format!("there is no parameter {}", &sql[i..end])));
        };
        out.push_str(&sql[copied..i]);
        out.push_str(value);
        (copied, i) = (end, end);
    }
    out.push_str(&sql[copied..]);
    Ok(out)
}

/// Whether the name at `text[at..end]` stands where a value does. A row's
/// name may also be that of a table, an alias or a column: `FROM old`,
/// `u new`, `INSERT INTO audit (op, old, new)`, `SET old = 1`.
pub(super) fn is_value(text: &str, at: usize, end: usize) -> bool {
    let bytes = text.as_bytes();
    /// What is read of one level of parentheses: the last clause word, and
    /// the last two words.
    #[derive(Clone, Copy, Default)]
    struct Level<'a> {
        clause: &'a str,
        words: [&'a str; 2],
    }
    let mut levels: Vec<Level<'_>> = vec![Level::default()];
    let mut i = 0;
    let mut last = 0u8;
    while i < at {
        if bytes[i] == b'\'' || bytes[i] == b'$' {
            if let Some(end) = crate::core::sql_scan::skip_quoted(bytes, i) {
                i = end.max(i + 1);
                last = b'\'';
                continue;
            }
        }
        if let Some(end) = crate::core::sql_scan::skip_comment(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        let b = bytes[i];
        // A name with its qualifiers is one word.
        if is_identifier_byte(b) || b == b'"' {
            let start = i;
            while i < at && (is_identifier_byte(bytes[i]) || matches!(bytes[i], b'.' | b'"')) {
                i = if bytes[i] == b'"' { crate::core::sql_scan::quoted_end(bytes, i, b'"').max(i + 1) } else { i + 1 };
            }
            let word = &text[start..i.min(at)];
            let Some(level) = levels.last_mut() else { return false };
            let distinct_from = word.eq_ignore_ascii_case("FROM") && level.words[1].eq_ignore_ascii_case("DISTINCT");
            const CLAUSES: &[&str] = &[
                "SELECT", "FROM", "WHERE", "SET", "VALUES", "BY", "HAVING", "ON", "USING", "RETURNING", "LIMIT", "INTO", "UPDATE",
            ];
            if !distinct_from && CLAUSES.iter().any(|c| word.eq_ignore_ascii_case(c)) {
                level.clause = word;
            }
            level.words = [level.words[1], if distinct_from { "," } else { word }];
            last = b'a';
            continue;
        }
        match b {
            b'(' => levels.push(Level::default()),
            b')' if levels.len() > 1 => {
                levels.pop();
            }
            _ => {}
        }
        if !b.is_ascii_whitespace() {
            last = b;
        }
        i += 1;
    }
    let after = text[end..].trim_start();
    let [.., level] = levels.as_slice() else { return false };
    if ["FROM", "INTO", "UPDATE"].iter().any(|c| level.clause.eq_ignore_ascii_case(c)) {
        return false;
    }
    if level.clause.eq_ignore_ascii_case("SET") && last == b',' && after.starts_with('=') {
        return false;
    }
    if let [.., outer, _] = levels.as_slice() {
        let before = outer.words;
        let listed = ["SET", "CONFLICT", "USING"].iter().any(|w| before[1].eq_ignore_ascii_case(w)) || before[0].eq_ignore_ascii_case("INTO");
        if listed && !level.clause.eq_ignore_ascii_case("SELECT") {
            return false;
        }
    }
    match last {
        // The text starts with it.
        0 => true,
        // After a word: only one that a value follows.
        b'a' => [
            "SELECT", "RETURN", "THEN", "ELSE", "WHEN", "AND", "OR", "NOT", "CASE", "BY", "WHERE", "HAVING", "IN", "LIKE", "ILIKE",
            "DISTINCT", "ALL", ",",
        ]
        .iter()
        .any(|w| level.words[1].eq_ignore_ascii_case(w)),
        b')' | b']' | b'\'' | b'"' | b'.' => false,
        // `WITH old AS (…), new AS (…)`: the name of a query.
        b',' => !(after.len() > 2 && after.as_bytes()[..2].eq_ignore_ascii_case(b"AS") && !is_identifier_byte(after.as_bytes()[2])
            && after[2..].trim_start().starts_with('(')),
        _ => true,
    }
}

/// Whether the name at `text[at..end]`, a variable's too, is a column that is
/// written or a name that is given: `UPDATE t SET v = v + 1`, `INSERT INTO t
/// (v) VALUES (v)`, `RETURNING a AS v`.
pub(super) fn names_a_column(text: &str, at: usize, end: usize) -> bool {
    let (before, after) = (text[..at].trim_end(), text[end..].trim_start());
    let word_before = |word: &str| {
        before.len() >= word.len()
            && before.as_bytes()[before.len() - word.len()..].eq_ignore_ascii_case(word.as_bytes())
            && !before.as_bytes()[..before.len() - word.len()].last().is_some_and(|b| is_identifier_byte(*b) || *b == b'.')
    };
    if word_before("AS") || word_before("SET") && after.starts_with('=') {
        return true;
    }
    let listed = before.ends_with(',') && after.starts_with('=') || before.ends_with([',', '(']) && after.starts_with([',', ')']);
    // `SET (a, b) = (1, v)`: the values.
    let mut depth = 0usize;
    let open = before.bytes().rposition(|b| match b {
        b')' => {
            depth += 1;
            false
        }
        b'(' if depth == 0 => true,
        b'(' => {
            depth -= 1;
            false
        }
        _ => false,
    });
    let assigned = open.is_some_and(|open| before[..open].trim_end().ends_with('='));
    // (`EXECUTE 'x' USING (v)` gives a value.)
    listed && !assigned && !crate::core::sql_scan::starts_with_keyword(text.trim_start(), "EXECUTE") && !is_value(text, at, end)
}

#[cfg(test)]
mod tests {
    use super::{has_its_digits, is_kept, is_value, names_a_column, set, twin, with_values};

    #[test]
    fn a_parameters_two_names_hold_one_value() {
        let var = |name: &str| (name.to_string(), "text".to_string(), None);
        let mut vars = vec![var("#returns"), var("$1"), var("b"), var("$2"), var("c")];
        assert_eq!([1, 2, 3, 4].map(|at| twin(&vars, at)), [None, Some(3), Some(2), None]);
        set(&mut vars, 3, Some("x".to_string()));
        assert_eq!(vars[2].2.as_deref(), Some("x"));
    }

    #[test]
    fn a_column_written_is_no_variable() {
        let column = |text: &str| {
            let at = text.find("v").expect("names it");
            names_a_column(text, at, at + 1)
        };
        for text in [
            "UPDATE t SET v = 1", "UPDATE t SET a = 1, v = 2", "INSERT INTO t (a, v) SELECT 1", "INSERT INTO t (v, a) SELECT 1",
            "UPDATE t SET (a, v) = (1, 2)", "SELECT a AS v FROM t", "INSERT INTO t (a) SELECT 1 ON CONFLICT (v) DO NOTHING",
        ] {
            assert!(column(text), "{text}");
        }
        for text in [
            "UPDATE t SET a = v", "SELECT v", "SELECT f(a, v) FROM t", "SELECT 1 FROM t WHERE a IN (1, v)", "SELECT 1 FROM f(v)",
            "SELECT 1 FROM t LIMIT v", "UPDATE t SET (a, b) = (1, v)", "SELECT f(a, v = 1)", "EXECUTE 'x' USING (v)",
        ] {
            assert!(!column(text), "{text}");
        }
    }

    #[test]
    fn a_rows_name_is_told_from_a_tables_and_a_columns() {
        let value = |text: &str| {
            let at = text.find("old").expect("names it");
            is_value(text, at, at + 3)
        };
        for text in [
            "old", "old::text", "f(old)", "SELECT old", "SELECT a, old FROM t", "INSERT INTO t VALUES (1, old)", "a = old",
            "CASE WHEN a THEN old END", "ROW(1, 2) IS DISTINCT FROM old", "INSERT INTO t (a) SELECT old", "coalesce(old::text, '-')",
            "SELECT 1 FROM t WHERE b = old::text",
        ] {
            assert!(value(text), "{text}");
        }
        for text in [
            "SELECT a FROM old", "SELECT a FROM t, old", "SELECT a FROM t old", "INSERT INTO t (a, old) VALUES (1, 2)",
            "INSERT INTO s.t (old) VALUES (1)", "UPDATE t SET old = 1", "UPDATE t SET a = 1, old = 2", "UPDATE t SET (old, b) = (1, 2)",
            "INSERT INTO t VALUES (1) ON CONFLICT (old) DO NOTHING", "WITH old AS (SELECT 1) SELECT 1",
            "WITH a AS (SELECT 1), old AS (SELECT 2) SELECT 1", "SELECT 1 AS old", "UPDATE old SET a = 1", "SELECT a FROM t JOIN old ON true",
        ] {
            assert!(!value(text), "{text}");
        }
    }

    #[test]
    fn a_parameter_is_written_outside_quotes() {
        let values = ["1".to_string(), "'b'".to_string()];
        assert_eq!(with_values("SELECT $1, '$1', $2 -- $9", &values).unwrap(), "SELECT 1, '$1', 'b' -- $9");
        assert_eq!(with_values("SELECT $$ $1 $$, $12", &values).unwrap_err().0, "42P02");
        assert_eq!(with_values("SELECT $0", &values).unwrap_err().0, "42P02");
    }

    #[test]
    fn a_value_is_cast_unless_it_is_what_the_variable_holds() {
        for (ty, from, v) in [
            ("int", "bigint", "5"), ("integer", "text", "5"), ("numeric", "integer", "5"), ("double precision", "double precision", "0.5"),
            ("timestamp with time zone", "timestamptz", "2026-01-01 10:00:00+00"), ("mood", "text", "sad"), ("json", "json", "{ }"),
            ("numeric(5,2)", "numeric", "1.25"),
        ] {
            assert!(is_kept(ty, from, v), "{ty} of {from}");
        }
        for (ty, from, v) in [
            ("integer", "bigint", "3000000000"), ("smallint", "integer", "40000"), ("integer", "text", "007"), ("integer", "numeric", "3.7"),
            ("numeric", "text", "abc"), ("date", "text", "today"), ("date", "timestamp", "2026-01-01 10:00:00"), ("boolean", "text", "yes"),
            ("jsonb", "text", "{ }"), ("time", "text", "9:00"), ("numeric(5,2)", "numeric", "1.239"), ("timestamp", "timestamptz", "2026-01-01 10:00:00+00"),
        ] {
            assert!(!is_kept(ty, from, v), "{ty} of {from}");
        }
    }

    #[test]
    fn a_value_of_the_types_digits_is_left_alone() {
        assert!(has_its_digits("numeric(5,2)", "-123.45"));
        assert!(!has_its_digits("numeric(5,2)", "1234.45"));
        assert!(!has_its_digits("numeric(5,2)", "1.239"));
        assert!(has_its_digits("numeric(5)", "123"));
        assert!(has_its_digits("timestamp(3)", "2026-01-01 10:00:00.123"));
        assert!(!has_its_digits("timestamp(3)", "2026-01-01 10:00:00.1234"));
        assert!(has_its_digits("date", "2026-01-01"));
    }
}
