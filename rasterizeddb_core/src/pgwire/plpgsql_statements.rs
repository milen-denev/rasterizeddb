//! Running the PL/pgSQL statements `core::rql::plpgsql_statements` reads:
//! `RAISE`, `ASSERT`, `GET DIAGNOSTICS`, `CALL`, and what an assignment does
//! with its value. A procedure's body is run here too ([`run_procedure`]).

use super::*;
use crate::core::notice;
use crate::core::rql::functions::{self, Routine, RoutineStatement};
use crate::core::rql::plpgsql_statements::{pieces, plain_type};
use super::trigger_records::{Shape, place_of, type_of_oid, typed_value};
use crate::core::rql::{plpgsql_conditions, triggers};

/// A body's variables, the innermost last: name, type and value. The names
/// that begin with `#`, which no body can write, are what the interpreter
/// keeps with them.
pub(super) type Vars = Vec<(String, String, Option<String>)>;

/// How many rows the last statement gave or wrote.
const ROW_COUNT: &str = "#row_count";
/// What `GET DIAGNOSTICS … = PG_ROUTINE_OID` gives.
pub(super) const ROUTINE_OID: &str = "#routine_oid";
/// After a variable: it is `CONSTANT`, or `NOT NULL`.
pub(super) const CONSTANT: &str = "#constant";
pub(super) const NOT_NULL: &str = "#not null";
/// Before the variables of a block with a label, or of a function: its name
/// stands for the type.
pub(super) use crate::core::rql::plpgsql_statements::LABEL;
/// Before a parameter whose quoted name has a capital letter: that name
/// stands for the type. (The variable goes by it in lowercase.)
const WRITTEN: &str = "#written";
/// The type a function's `RETURN` gives its value.
pub(super) const RETURNS: &str = "#returns";
/// In a handler, the error it took.
const TAKEN_CODE: &str = "#sqlstate";
const TAKEN_MESSAGE: &str = "#sqlerrm";
/// The whole text of an error that no `RAISE` made: a client is told its
/// detail, its hint and the names in it from that.
const TAKEN_TEXT: &str = "#error";

/// Whether a statement of the body found a row.
pub(super) const FOUND: &str = "found";
/// How many of [`first_variables`] a body's own never are.
pub(super) const COUNTERS: usize = 2;

/// The variables every body starts with, where one the body declares hides
/// them.
pub(super) fn first_variables() -> Vars {
    vec![
        (FOUND.to_string(), "boolean".to_string(), Some("f".to_string())),
        (ROW_COUNT.to_string(), String::new(), Some("0".to_string())),
    ]
}

/// Sets `FOUND`.
pub(super) fn set_found(vars: &mut Vars, found: bool) {
    // The first of the name: one the body declares hides it.
    if let [found_var, (count, _, _), ..] = vars.as_mut_slice()
        && count == ROW_COUNT
    {
        found_var.2 = Some(if found { "t" } else { "f" }.to_string());
    }
}

/// Sets what `GET DIAGNOSTICS … = ROW_COUNT` gives.
pub(super) fn set_row_count(vars: &mut Vars, rows: usize) {
    if let Some(var) = vars.iter_mut().find(|(name, _, _)| name == ROW_COUNT) {
        var.2 = Some(rows.to_string());
    }
}

/// After the statement `text` that completed with `tag`: `ROW_COUNT`, and
/// `FOUND` where it stood in the body itself and reads or writes rows (a
/// `CREATE TABLE … AS`, whose tag counts them, does neither).
pub(super) fn completed(vars: &mut Vars, text: &str, tag: &str, dynamic: bool) {
    let rows = tag.split_whitespace().next_back().and_then(|n| n.parse::<usize>().ok()).unwrap_or(0);
    set_row_count(vars, rows);
    let sets = ["SELECT", "WITH", "INSERT", "UPDATE", "DELETE", "MERGE", "VALUES"];
    if !dynamic && sets.iter().any(|w| first_word(text).eq_ignore_ascii_case(w)) {
        set_found(vars, rows > 0);
    }
}

/// A failure the interpreter raises, with its hint.
pub(super) fn refused(code: &str, message: &str, hint: Option<&str>) -> Failure {
    notice::raise(code, message, hint.map(|h| (b'H', h.to_string())).into_iter().collect());
    (code.to_string(), message.to_string())
}

/// [`refused`] with another field than the hint.
pub(super) fn refused_with(code: &str, message: &str, (field, value): (u8, &str)) -> Failure {
    notice::raise(code, message, vec![(field, value.to_string())]);
    (code.to_string(), message.to_string())
}

/// A record without a row, whose fields nothing tells.
pub(super) fn not_assigned(record: &str) -> Failure {
    let detail = "The tuple structure of a not-yet-assigned record is indeterminate.";
    refused_with("55000", &format!("record \"{record}\" is not assigned yet"), (b'D', detail))
}

/// Runs a body where what it raises is kept with all its fields, also for a
/// client whose session collects no notices.
pub(super) async fn keeping<F: std::future::Future>(run: F) -> F::Output {
    if notice::collecting() {
        return run.await;
    }
    let (out, kept) = notice::collect(async {
        let out = run.await;
        (out, notice::drain())
    })
    .await;
    for n in kept {
        notice::push_notice(n);
    }
    out
}

/// The value of an expression of the body, and its type.
async fn computed(
    database: &Arc<Database>,
    state: &mut SessionState,
    ctx: &Context<'_>,
    expr: &str,
    (new, old): (Option<&Values>, Option<&Values>),
    vars: &Vars,
) -> io::Result<Result<(Option<String>, String), Failure>> {
    if let Some((value, ty)) = plain_values::value(ctx.database, expr, vars) {
        return Ok(Ok((value, ty.to_string())));
    }
    let text = match substitute(expr, ctx, new, old, vars) {
        Ok(text) => text,
        Err(e) => return Ok(Err(e)),
    };
    typed_value(database, state, &text).await
}

/// [`computed`] as a message shows it: a `regclass` by its name.
async fn told_value(
    database: &Arc<Database>,
    state: &mut SessionState,
    ctx: &Context<'_>,
    expr: &str,
    rows: (Option<&Values>, Option<&Values>),
    vars: &Vars,
) -> io::Result<Result<Option<String>, Failure>> {
    match computed(database, state, ctx, expr, rows, vars).await? {
        Ok((value, ty)) => Ok(Ok(reg_variables::as_shown(database, state, &ty, value).await?)),
        Err(e) => Ok(Err(e)),
    }
}

/// Adds the parameter `name`, its case as it is declared.
pub(super) fn push_parameter(vars: &mut Vars, name: &str, ty: String, value: Option<String>) {
    let kept = name.to_ascii_lowercase();
    if kept != name {
        vars.push((WRITTEN.to_string(), name.to_string(), None));
    }
    vars.push((kept, ty, value));
}

/// Whether the variable at `at` is the one a body calls `name`, a quoted
/// name's case kept.
pub(super) fn is_called(vars: &[(String, String, Option<String>)], at: usize, name: &str) -> bool {
    let same = |kept: &str| crate::core::sql_scan::same_stored_name(kept, name);
    same(&vars[at].0) || at.checked_sub(1).is_some_and(|before| vars[before].0 == WRITTEN && same(&vars[before].1))
}

/// Whether the unquoted `name` is a parameter's only for want of its
/// capitals: `id` where that is `"ID"`, which a column `id` comes before.
pub(super) fn is_folded(vars: &[(String, String, Option<String>)], name: &str) -> bool {
    let at = vars.iter().rposition(|(kept, _, _)| kept == name);
    at.and_then(|at| at.checked_sub(1)).is_some_and(|before| vars[before].0 == WRITTEN)
}

/// Where the output `name` of a function is, among its body's variables.
pub(super) fn output_of(vars: &Vars, name: &str) -> Option<usize> {
    // (The first: one the body declares with its name hides it.)
    let mut places = COUNTERS..vars.len();
    places.find(|at| is_called(vars, *at, name)).or_else(|| (COUNTERS..vars.len()).find(|at| vars[*at].0.eq_ignore_ascii_case(name)))
}

/// Whether the variable at `at` was declared with `what`.
pub(super) fn holds(vars: &Vars, at: usize, what: &str) -> bool {
    vars[at + 1..].iter().take_while(|(n, _, _)| is_mark(n)).any(|(n, _, _)| n == what)
}

/// Whether `name` is of a mark after a variable.
pub(super) fn is_mark(name: &str) -> bool {
    name == CONSTANT || name == NOT_NULL || name == plpgsql_cursors::BOUND
}

/// Where the variable `rest` of the block or function `label` is: `f.a`, and
/// a record's field, `f.r.b`, though one inside hides it.
pub(super) fn of_label(vars: &[(String, String, Option<String>)], label: &str, rest: &str) -> Option<usize> {
    let from = vars.iter().rposition(|(name, of, _)| name == LABEL && of == label)? + 1;
    let named = |wanted: &str| (from..vars.len()).find(|at| is_called(vars, *at, wanted));
    let (row, field) = match rest.split_once('.') {
        None => return named(rest),
        Some(names) => names,
    };
    let at = named(row).filter(|at| vars[*at].1 == RECORD)?;
    let row = vars[at].0.as_str();
    // Hidden once for each inner one of the row's name.
    let depth = vars[at + 1..].iter().filter(|(name, _, _)| name == row).count();
    let field = format!("{}{row}.{field}", HIDDEN.to_string().repeat(depth));
    vars.iter().position(|(name, _, _)| *name == field)
}

/// `name := value`, a value of the type `from`.
async fn assign(
    database: &Arc<Database>,
    state: &mut SessionState,
    vars: &mut Vars,
    name: &str,
    (value, from): (Option<String>, &str),
) -> io::Result<Result<(), Failure>> {
    match place_of(vars, name) {
        Ok(at) => trigger_records::keep(database, state, vars, at, from, value).await,
        Err(e) => Ok(Err(e)),
    }
}

/// Before a record's fields while a block inside declares its name anew. No
/// text a body is written in holds one.
const HIDDEN: char = '\0';

/// The fields of the record `name`, hidden while an inner variable has its
/// name, and once deeper for those hidden before.
pub(super) fn hide_fields(vars: &mut Vars, name: &str) {
    let prefix = format!("{name}.");
    for (n, _, _) in vars.iter_mut().filter(|(n, _, _)| n.trim_start_matches(HIDDEN).starts_with(&prefix)) {
        n.insert(0, HIDDEN);
    }
}

/// [`hide_fields`] undone: the inner variable's own fields go.
fn show_fields(vars: &mut Vars, name: &str) {
    let prefix = format!("{name}.");
    vars.retain(|(n, _, _)| !n.starts_with(&prefix));
    for (n, _, _) in vars.iter_mut().filter(|(n, _, _)| n.trim_start_matches(HIDDEN).starts_with(&prefix)) {
        n.remove(0);
    }
}

/// Adds a block's declared variables, each with its first value. A block
/// whose declaration fails leaves none of them.
pub(super) async fn declare(
    database: &Arc<Database>,
    state: &mut SessionState,
    ctx: &Context<'_>,
    declarations: &[(String, String, Option<String>)],
    rows: (Option<&Values>, Option<&Values>),
    vars: &mut Vars,
) -> io::Result<Result<(), Failure>> {
    let mut made = 0;
    let done = declare_each(database, state, ctx, declarations, rows, vars, &mut made).await?;
    if let Err((code, _)) = &done {
        if let Some(declared) = declarations.get(made) {
            super::plpgsql_context::of_declaration(state, ctx, declared, code, vars);
        }
        undeclare(vars, &declarations[..made]);
    }
    Ok(done)
}

/// `made`: how many of them are added.
async fn declare_each(
    database: &Arc<Database>,
    state: &mut SessionState,
    ctx: &Context<'_>,
    declarations: &[(String, String, Option<String>)],
    rows: (Option<&Values>, Option<&Values>),
    vars: &mut Vars,
    made: &mut usize,
) -> io::Result<Result<(), Failure>> {
    let (new, old) = rows;
    for (name, ty, init) in declarations {
        if name == LABEL {
            vars.push((LABEL.to_string(), ty.clone(), None));
            *made += 1;
            continue;
        }
        if crate::core::rql::plpgsql_cursors::is_bound(ty) {
            hide_fields(vars, name);
            vars.push((name.clone(), crate::core::rql::plpgsql_cursors::REFCURSOR.to_string(), None));
            vars.push((plpgsql_cursors::BOUND.to_string(), ty.clone(), None));
            *made += 1;
            continue;
        }
        let (ty, constant, not_null) = plain_type(ty);
        if not_null && init.is_none() {
            return Ok(Err(("22004".into(), format!("variable \"{name}\" must have a default value, since it's declared NOT NULL"))));
        }
        let shape = match trigger_records::shape_of(database, state, ty, vars).await? {
            Ok(shape) => shape,
            Err(e) => return Ok(Err(e)),
        };
        let null = || ("22004".to_string(), format!("null value cannot be assigned to variable \"{name}\" declared NOT NULL"));
        // Its first value is read before the name is its own.
        let (ty, columns) = match shape {
            Shape::Value(ty) if ty != RECORD => {
                let value = match init {
                    Some(expr) => match Box::pin(trigger_records::value_as(database, state, ctx, expr, &ty, new, old, vars)).await? {
                        Ok(value) => value,
                        Err(e) => return Ok(Err(e)),
                    },
                    None => None,
                };
                if not_null && value.is_none() {
                    return Ok(Err(null()));
                }
                hide_fields(vars, name);
                vars.push((name.clone(), ty, value));
                *made += 1;
                mark(vars, name, constant, not_null);
                continue;
            }
            Shape::Value(ty) => (ty, None),
            Shape::Row(columns) => (RECORD.to_string(), Some(columns)),
        };
        let row = match init {
            Some(expr) => match Box::pin(trigger_records::row_value(database, state, ctx, expr, new, old, vars)).await? {
                Ok(None) if not_null => return Ok(Err(null())),
                Ok(row) => Some(row),
                Err(e) => return Ok(Err(e)),
            },
            None => None,
        };
        hide_fields(vars, name);
        vars.push((name.clone(), ty, columns.is_some().then(|| trigger_records::NULL_ROW.to_string())));
        *made += 1;
        vars.extend(columns.unwrap_or_default().into_iter().map(|(column, ty)| (format!("{name}.{column}"), ty, None)));
        if let Some(row) = row
            && let Err(e) = Box::pin(trigger_records::fill(database, state, vars, name, row)).await?
        {
            return Ok(Err(e));
        }
        mark(vars, name, constant, not_null);
    }
    Ok(Ok(()))
}

/// Says of the variable `name` that it is `CONSTANT` or `NOT NULL`, once it
/// has its first value.
fn mark(vars: &mut Vars, name: &str, constant: bool, not_null: bool) {
    let Some(at) = vars.iter().rposition(|(n, _, _)| n == name) else { return };
    for (said, mark) in [(constant, CONSTANT), (not_null, NOT_NULL)] {
        if said {
            vars.insert(at + 1, (mark.to_string(), String::new(), None));
        }
    }
}

/// Takes a block's declared variables off again, each the innermost of its
/// name, with a record's fields.
pub(super) fn undeclare(vars: &mut Vars, declarations: &[(String, String, Option<String>)]) {
    for (name, _, _) in declarations.iter().rev() {
        if let Some(at) = vars.iter().rposition(|(n, _, _)| n == name) {
            let marks = vars[at + 1..].iter().take_while(|(n, _, _)| is_mark(n)).count();
            vars.drain(at..=at + marks);
            show_fields(vars, name);
        }
    }
}

/// Whether `client_min_messages` lets a `RAISE` of this level reach the
/// client: `INFO` always does.
fn is_shown(state: &SessionState, level: &str) -> bool {
    let rank = |level: &str| match level.trim_matches('\'').to_ascii_lowercase().as_str() {
        "debug5" | "debug4" | "debug3" | "debug2" | "debug1" | "debug" => 0,
        "log" => 1,
        "warning" => 3,
        "error" | "fatal" | "panic" => 4,
        _ => 2,
    };
    level == "INFO" || rank(level) >= rank(state.settings.get("client_min_messages").map_or("notice", String::as_str))
}

/// The field a `RAISE … USING` option, or an item of `GET STACKED
/// DIAGNOSTICS`, is sent in.
fn field_of(option: &str) -> Option<u8> {
    Some(match option {
        "DETAIL" | "PG_EXCEPTION_DETAIL" => b'D',
        "HINT" | "PG_EXCEPTION_HINT" => b'H',
        "COLUMN" | "COLUMN_NAME" => b'c',
        "CONSTRAINT" | "CONSTRAINT_NAME" => b'n',
        "DATATYPE" | "PG_DATATYPE_NAME" => b'd',
        "TABLE" | "TABLE_NAME" => b't',
        "SCHEMA" | "SCHEMA_NAME" => b's',
        _ => return None,
    })
}

/// `RAISE …`: a notice, or the failure it makes.
pub(super) async fn raise(
    database: &Arc<Database>,
    state: &mut SessionState,
    ctx: &Context<'_>,
    stmt: &PlStmt,
    rows: (Option<&Values>, Option<&Values>),
    vars: &Vars,
) -> io::Result<Result<(), Failure>> {
    let PlStmt::Raise { level, format, args, condition, options } = stmt else { return Ok(Ok(())) };
    let mut message = None;
    if let Some(format) = format {
        let mut text = String::new();
        let mut args = args.iter();
        for (n, piece) in pieces(format).iter().enumerate() {
            if n > 0 {
                let Some(arg) = args.next() else { break };
                match told_value(database, state, ctx, arg, rows, vars).await? {
                    Ok(value) => text.push_str(value.as_deref().unwrap_or("<NULL>")),
                    Err(e) => return part_failed(state, ctx, arg, vars, e),
                }
            }
            text.push_str(piece);
        }
        message = Some(text);
    }
    let unknown = |name: &str| ("42704".to_string(), format!("unrecognized exception condition \"{name}\""));
    let mut code = match condition {
        Some(name) => match plpgsql_conditions::code_of(name) {
            Some(code) => Some(code.to_string()),
            None => return Ok(Err(unknown(name))),
        },
        None => None,
    };
    let mut fields: notice::Fields = Vec::new();
    for (option, expr) in options {
        let value = match told_value(database, state, ctx, expr, rows, vars).await? {
            Ok(Some(value)) => value,
            Ok(None) => return Ok(Err(("22004".into(), "RAISE statement option cannot be null".into()))),
            Err(e) => return part_failed(state, ctx, expr, vars, e),
        };
        let field = field_of(option);
        let given = match (option.as_str(), field) {
            ("MESSAGE", _) => message.is_some(),
            ("ERRCODE", _) => code.is_some(),
            (_, field) => fields.iter().any(|(f, _)| Some(*f) == field),
        };
        if given {
            return Ok(Err(("42601".into(), format!("RAISE option already specified: {option}"))));
        }
        match (option.as_str(), field) {
            ("MESSAGE", _) => message = Some(value),
            (_, Some(field)) => fields.push((field, value)),
            _ => match plpgsql_conditions::code_of(&value) {
                Some(known) => code = Some(known.to_string()),
                None => return Ok(Err(unknown(&value))),
            },
        }
    }
    let error = level == "EXCEPTION";
    if error && code.is_none() {
        code = Some("P0001".to_string());
    }
    // PostgreSQL's codes: a warning is 01000, the rest 00000.
    let (severity, usual): (&'static str, &'static str) = match level.as_str() {
        "WARNING" => ("WARNING", "01000"),
        "INFO" => ("INFO", "00000"),
        "LOG" => ("LOG", "00000"),
        "DEBUG" => ("DEBUG", "00000"),
        _ => ("NOTICE", "00000"),
    };
    let code = code.unwrap_or_else(|| usual.to_string());
    let message = message.or_else(|| condition.clone()).unwrap_or_else(|| code.clone());
    if error {
        notice::raise(&code, &message, fields);
        return Ok(Err((code, message)));
    }
    if is_shown(state, level) {
        notice::push_notice(notice::Notice { severity, sqlstate: code.into(), message, fields });
    } else {
        log::info!("{severity} {code}: {message}");
    }
    Ok(Ok(()))
}

/// The failure `e` of the expression `text`, one of several of its statement.
fn part_failed(state: &mut SessionState, ctx: &Context<'_>, text: &str, vars: &Vars, e: Failure) -> io::Result<Result<(), Failure>> {
    super::plpgsql_context::of_part(state, ctx, &e.0, text, vars);
    Ok(Err(e))
}

/// Puts the error a handler took among its variables, for `SQLSTATE`,
/// `SQLERRM`, `GET STACKED DIAGNOSTICS` and a bare `RAISE`; [`untake`] takes
/// them off again. `text`: the error as it was made, when no `RAISE` made it.
pub(super) fn take(vars: &mut Vars, code: &str, message: &str, fields: notice::Fields, text: Option<String>) -> Vec<String> {
    let message = without_code(message, code).to_string();
    let mut taken = vec![
        ("sqlstate".to_string(), code.to_string()),
        ("sqlerrm".to_string(), message.clone()),
        (TAKEN_CODE.to_string(), code.to_string()),
        (TAKEN_MESSAGE.to_string(), message),
    ];
    // Each field, an empty one too: it hides that of a handler around it.
    for field in *b"DHcndtsW" {
        let value = fields.iter().find(|(f, _)| *f == field).map(|(_, v)| v.clone()).unwrap_or_default();
        taken.push((format!("#{}", field as char), value));
    }
    let mut names: Vec<String> = taken.iter().map(|(name, _)| name.clone()).collect();
    names.push(TAKEN_TEXT.to_string());
    vars.extend(taken.into_iter().map(|(name, value)| (name, "text".to_string(), Some(value))));
    vars.push((TAKEN_TEXT.to_string(), "text".to_string(), text));
    names
}

pub(super) fn untake(vars: &mut Vars, names: Vec<String>) {
    for name in names.iter().rev() {
        if let Some(at) = vars.iter().rposition(|(n, _, _)| n == name) {
            vars.remove(at);
        }
    }
}

/// The error `message` as a client is told it (`fail_statement`): its
/// message, and the further fields a `RAISE` gave it or a broken constraint
/// and a number too large have. The names in them are as the client wrote
/// them, cut out while they are as stored, where no quote is inside one: a
/// handler that asked CONSTRAINT_NAME of "f-k" read `f_0x2d_k`. The values are
/// as they are ([`super::names_as_written`]).
pub(super) fn told(code: &str, message: &str) -> (String, notice::Fields) {
    if let Some((_, fields)) = notice::raised(message) {
        return (message.to_string(), fields);
    }
    let message = without_code(message, code);
    let as_written = |text: &str| super::names_as_written(text, code).into_owned();
    if code == "22003"
        && let Some(rest) = message.strip_prefix("numeric field overflow: a field with ")
    {
        let detail = format!("A field with {}.", rest.trim_end_matches('.'));
        return ("numeric field overflow".to_string(), vec![(b'D', detail)]);
    }
    let mut shown = message;
    let mut fields = Vec::new();
    if code.starts_with("23")
        && let Some(name) = quoted_constraint(message)
    {
        fields.push((b'n', as_written(name)));
    }
    if code == "23503"
        && let Some(fk) = foreign_key_fields(message)
    {
        fields.push((b's', "public".to_string()));
        fields.push((b't', as_written(&fk.table)));
        if let Some(detail) = fk.detail {
            fields.push((b'D', as_written(&detail)));
        }
        shown = fk.message;
    }
    (as_written(shown), fields)
}

/// The error a handler took: its message as a client is told it, its fields,
/// and, when no `RAISE` made it, its whole text.
pub(super) async fn told_to_handler(database: &Arc<Database>, code: &str, message: String) -> (String, notice::Fields, Option<String>) {
    let raised = notice::raised(&message).is_some();
    let (said, fields) = told(code, &message);
    if raised {
        return (said, fields, None);
    }
    // Without the detail and the hint that may stand in its text.
    let said = Box::pin(returned_rows::error_item(database, code, &message, "MESSAGE_TEXT")).await;
    (super::names_as_written(&said, code).into_owned(), fields, Some(message))
}

/// The value the innermost handler kept under `name`.
fn taken<'v>(vars: &'v Vars, name: &str) -> Option<&'v str> {
    vars.iter().rfind(|(n, _, _)| n == name).and_then(|(_, _, value)| value.as_deref())
}

/// Where the error the innermost handler took was raised.
pub(super) fn context_taken(vars: &Vars) -> &str {
    taken(vars, "#W").unwrap_or("")
}

/// `RAISE` alone: the error the innermost handler took, as it was.
pub(super) fn raise_again(vars: &Vars) -> Failure {
    let (Some(code), Some(message)) = (taken(vars, TAKEN_CODE), taken(vars, TAKEN_MESSAGE)) else {
        return ("0Z002".into(), "RAISE without parameters cannot be used outside an exception handler".into());
    };
    // Told anew from its text, with all that a client reads in it.
    if let Some(text) = taken(vars, TAKEN_TEXT) {
        return (code.to_string(), text.to_string());
    }
    let fields = b"DHcndts"
        .iter()
        .filter_map(|f| taken(vars, &format!("#{}", *f as char)).filter(|v| !v.is_empty()).map(|v| (*f, v.to_string())))
        .collect();
    notice::raise(code, message, fields);
    (code.to_string(), message.to_string())
}

/// `GET [STACKED] DIAGNOSTICS …`.
pub(super) async fn diagnostics(
    database: &Arc<Database>,
    state: &mut SessionState,
    ctx: &Context<'_>,
    new: &mut Option<Values>,
    vars: &mut Vars,
    stacked: bool,
    items: &[(String, String)],
) -> io::Result<Result<(), Failure>> {
    if stacked && taken(vars, TAKEN_CODE).is_none() {
        return Ok(Err(("0Z002".into(), "GET STACKED DIAGNOSTICS cannot be used outside an exception handler".into())));
    }
    for (target, item) in items {
        let (value, oid) = match item.as_str() {
            "ROW_COUNT" => (taken(vars, ROW_COUNT).unwrap_or("0").to_string(), 20),
            "PG_ROUTINE_OID" => match taken(vars, ROUTINE_OID) {
                Some(oid) => (oid.to_string(), 20),
                None if ctx.trigger.function == "inline_code_block" => ("0".to_string(), 20),
                None => (crate::core::rql::catalog_model::routine_oid(&ctx.trigger.function, &[]).to_string(), 20),
            },
            "PG_CONTEXT" => (super::plpgsql_context::now(state), 25),
            "RETURNED_SQLSTATE" => (taken(vars, TAKEN_CODE).unwrap_or("").to_string(), 25),
            "MESSAGE_TEXT" => (taken(vars, TAKEN_MESSAGE).unwrap_or("").to_string(), 25),
            "PG_EXCEPTION_CONTEXT" => (context_taken(vars).to_string(), 25),
            other => {
                let field = field_of(other).map(|f| format!("#{}", f as char));
                let kept = field.and_then(|f| taken(vars, &f)).unwrap_or("");
                let value = match (taken(vars, TAKEN_CODE), taken(vars, TAKEN_TEXT)) {
                    (Some(code), Some(text)) if kept.is_empty() => {
                        let told = Box::pin(returned_rows::error_item(database, code, text, other)).await;
                        super::names_as_written(&told, code).into_owned()
                    }
                    _ => kept.to_string(),
                };
                (value, 25)
            }
        };
        let (targets, names, types) = (std::slice::from_ref(target), [String::new()], [oid]);
        let placed = trigger_records::place_row(database, state, ctx, new, vars, targets, &names, &types, Some(vec![Some(value)]));
        if let Err(e) = Box::pin(placed).await? {
            return Ok(Err(e));
        }
    }
    Ok(Ok(()))
}

/// `ASSERT condition [, message]`: a false or an unknown one fails.
pub(super) async fn assert(
    database: &Arc<Database>,
    state: &mut SessionState,
    ctx: &Context<'_>,
    condition: &str,
    message: Option<&str>,
    rows: (Option<&Values>, Option<&Values>),
    vars: &Vars,
) -> io::Result<Result<(), Failure>> {
    if plain_values::holds(ctx.database, condition, vars) == Some(true) {
        return Ok(Ok(()));
    }
    let text = match substitute(condition, ctx, rows.0, rows.1, vars) {
        Ok(text) => text,
        Err(e) => return Ok(Err(e)),
    };
    match is_true(database, state, &text).await? {
        Ok(true) => return Ok(Ok(())),
        Ok(false) => {}
        Err(e) => return part_failed(state, ctx, condition, vars, e),
    }
    let said = match message {
        Some(expr) => match told_value(database, state, ctx, expr, rows, vars).await? {
            Ok(value) => value,
            Err(e) => return part_failed(state, ctx, expr, vars, e),
        },
        None => None,
    };
    Ok(Err(refused("P0004", said.as_deref().unwrap_or("assertion failed"), None)))
}

/// The operand of a `CASE` statement, worked out once: as the literal each
/// branch compares.
pub(super) async fn operand(
    database: &Arc<Database>,
    state: &mut SessionState,
    ctx: &Context<'_>,
    expr: &str,
    rows: (Option<&Values>, Option<&Values>),
    vars: &Vars,
) -> io::Result<Result<String, Failure>> {
    Ok(computed(database, state, ctx, expr, rows, vars).await?.map(|(value, ty)| variable_literal(database, &ty, &value)))
}

/// A procedure's `OUT` and `INOUT` parameters after its call, in their
/// order: name, type and value.
pub(in crate::pgwire) type Outputs = Vec<(String, String, Option<String>)>;

/// `CALL procedure(…)` in a body. An argument for an `OUT` or `INOUT`
/// parameter is a variable, which takes what the parameter ends with.
pub(super) async fn call(
    database: &Arc<Database>,
    state: &mut SessionState,
    ctx: &Context<'_>,
    text: &str,
    rows: (Option<&Values>, Option<&Values>),
    vars: &mut Vars,
) -> io::Result<Result<(), Failure>> {
    let owned = |(code, message): (&'static str, String)| (code.to_string(), message);
    let (name, args) = match functions::parse_routine_statement(text) {
        Some(Ok(RoutineStatement::Call { name, args })) => (name, args),
        Some(Err(e)) => return Ok(Err(owned(e))),
        _ => return Ok(Err(("42601".into(), format!("syntax error in PL/pgSQL: {text}")))),
    };
    if !ctx.volatile {
        return Ok(Err(("0A000".into(), "CALL is not allowed in a non-volatile function".into())));
    }
    let found = match functions::load(database, Some(&name), state.current_tx()).await {
        Ok(found) => found,
        Err(e) => return Ok(Err(failure(e))),
    };
    let mut values = Vec::with_capacity(args.len());
    for arg in &args {
        match substitute(arg, ctx, rows.0, rows.1, vars) {
            Ok(value) => values.push(value),
            Err(e) => return Ok(Err(e)),
        }
    }
    let (routine, mut values) = match functions::called_procedure(&name, &found, &values) {
        Ok(called) => called,
        Err(e) => return Ok(Err(owned(e))),
    };
    let written = match functions::called_procedure(&name, &found, &args) {
        Ok((_, written)) => written,
        Err(e) => return Ok(Err(owned(e))),
    };
    let mut targets = Vec::new();
    for n in routine.outputs() {
        let target = triggers::target_name(&written[n]).filter(|target| place_of(vars, target).is_ok());
        let Some(target) = target else {
            let parameter = Some(&routine.arg_names[n]).filter(|name| !name.is_empty()).cloned().unwrap_or_else(|| format!("${}", n + 1));
            return Ok(Err((
                "42601".into(),
                format!("procedure parameter \"{parameter}\" is an output parameter but corresponding argument is not writable"),
            )));
        };
        targets.push(target);
        if routine.is_out(n) {
            values[n] = "NULL".to_string();
        }
    }
    let sql = format!("CALL {}({})", quote_ident(&routine.name), functions::argument_list(&routine, &values));
    if let Some(refusal) = body_refusal(database, state, ctx, &sql, false, true).await {
        return Ok(Err(refusal));
    }
    let (types, outputs): (Vec<String>, Vec<Option<String>>) = if routine.language == "plpgsql" {
        if let Err(e) = super::super::routine_statements::may_call(database, state, &routine).await {
            return Ok(Err(owned(e)));
        }
        match run_procedure(database, state, &routine, &values).await? {
            Ok(outputs) => outputs.into_iter().map(|(_, ty, value)| (ty, value)).unzip(),
            Err(e) => return Ok(Err(e)),
        }
    } else {
        match query_as_caller(database, state, &sql, &[]).await? {
            Ok(rows) => (rows.types.into_iter().map(type_of_oid).collect(), rows.rows.into_iter().next().unwrap_or_default()),
            Err(e) => return Ok(Err(failure_of(state, e, true))),
        }
    };
    for (n, (target, value)) in targets.iter().zip(outputs).enumerate() {
        let from = types.get(n).map_or("", String::as_str);
        if let Err(e) = assign(database, state, vars, target, (value, from)).await? {
            return Ok(Err(e));
        }
    }
    Ok(Ok(()))
}

/// Runs a PL/pgSQL procedure with `args`, expressions of its caller's in the
/// order of its parameters: what its `OUT` and `INOUT` parameters end with.
/// Called outside a transaction it is one of its own, which its `COMMIT` and
/// `ROLLBACK` end; called by a body, they end what that body may.
///
/// Its future hides its type: a body calls a procedure, which has a body.
pub(in crate::pgwire) fn run_procedure<'a>(
    database: &'a Arc<Database>,
    state: &'a mut SessionState,
    routine: &'a Routine,
    args: &'a [String],
) -> std::pin::Pin<Box<dyn std::future::Future<Output = io::Result<Result<Outputs, Failure>>> + Send + 'a>> {
    Box::pin(async move {
        let depth = FUNCTION_DEPTH.try_with(|d| *d).unwrap_or((0, 0));
        if too_deep(depth) {
            return Ok(Err((crate::core::stack_limit::SQLSTATE.into(), crate::core::stack_limit::MESSAGE.into())));
        }
        let block = match routine.parse_to_run() {
            Ok(block) => block,
            Err((code, message)) => return Ok(Err((code.to_string(), message))),
        };
        // (One with settings of its own ends no transaction either.)
        let own_block = state.transaction.is_none() && (fits_a_block(&block.body) || !routine.settings.is_empty());
        if own_block && let Err(e) = Box::pin(super::super::view_statements::open_own_block(database, state)).await? {
            return Ok(Err(failure(e)));
        }
        if let Some(t) = state.transaction.as_mut() {
            t.queried = true;
        }
        let ran = procedure_body(database, state, routine, args, &block, depth, own_block).await;
        if own_block {
            let done = matches!(ran, Ok(Ok(_)));
            let ended = Box::pin(super::super::end_own_block(database, state, done)).await;
            if done && let Err((code, message)) = ended {
                return Ok(Err((code.to_string(), message)));
            }
        }
        ran
    })
}

async fn procedure_body(
    database: &Arc<Database>,
    state: &mut SessionState,
    routine: &Routine,
    args: &[String],
    block: &PlBlock,
    depth: (u32, u32),
    own_block: bool,
) -> io::Result<Result<Outputs, Failure>> {
    let anonymous = TriggerDef {
        name: String::new(),
        table: String::new(),
        timing: Timing::After,
        events: Vec::new(),
        update_columns: Vec::new(),
        row_level: false,
        when: String::new(),
        function: routine.name.clone(),
        args: Vec::new(),
        old_table: None,
        new_table: None,
        disabled: false,
    };
    let ctx = Context {
        database,
        trigger: &anonymous,
        event: Event::Insert,
        row_level: false,
        timing: Timing::After,
        fields: &[],
        function: true,
        volatile: true,
        returned: None,
        conflict: block.conflict,
        seen: Default::default(),
        routine: Some(routine),
        placed: Default::default(),
    };
    // Each parameter by its position and by its name, which is the one the
    // body sets; `places` is where each ends up.
    let mut vars = first_variables();
    vars.push((LABEL.to_string(), routine.name.clone(), None));
    let mut places = Vec::with_capacity(args.len());
    for (n, arg) in args.iter().enumerate() {
        let ty = crate::core::rql::type_modifier::without_bit_length(&routine.arg_types[n]).to_string();
        let value = if routine.is_out(n) {
            None
        } else {
            let cast = match functions::cast_as(routine, arg, &ty) {
                Ok(cast) => cast,
                Err((code, message)) => return Ok(Err((code.to_string(), message))),
            };
            match Box::pin(value_of(database, state, &cast)).await? {
                Ok(value) => value,
                Err(e) => return Ok(Err(e)),
            }
        };
        if let Some(name) = routine.arg_names.get(n).filter(|name| !name.is_empty()) {
            push_parameter(&mut vars, name, ty.clone(), value.clone());
            places.push(vars.len() - 1);
            vars.push((format!("${}", n + 1), ty, value));
        } else {
            places.push(vars.len());
            vars.push((format!("${}", n + 1), ty, value));
        }
    }
    let oid = crate::core::rql::catalog_model::routine_oid(&routine.name, &routine.arg_types);
    vars.push((ROUTINE_OID.to_string(), "bigint".to_string(), Some(oid.to_string())));
    let key = crate::core::rql::routine_rights::key(routine);
    let before = match policy_paths::enter_definer(database, state, &key).await {
        Ok(before) => before,
        Err((code, message)) => return Ok(Err((code.to_string(), message))),
    };
    let settings = match super::super::function_settings::enter(database, state, &routine.settings).await {
        Ok(Ok(settings)) => settings,
        refused => {
            policy_paths::leave_definer(state, before);
            return refused.map(|refused| refused.map(|_| Vec::new()));
        }
    };
    // A SECURITY DEFINER procedure, or one that sets a setting, ends no
    // transaction, as in PostgreSQL.
    let ends = before.is_none() && settings.is_none() && (own_block || OWNS_BLOCK.try_with(|own| *own).unwrap_or(false));
    let writers = match Box::pin(policy_paths::body_writers(database, state, &policy_paths::BodyOf::Routine(&key), before.is_none())).await {
        Ok(writers) => writers,
        Err((code, message)) => {
            super::super::function_settings::leave(state, settings);
            policy_paths::leave_definer(state, before);
            return Ok(Err((code.to_string(), message)));
        }
    };
    let around = policy_paths::enter_body(state, Some(writers));
    let scope = super::super::sequence_statements::body_scope(database, state);
    // (The rows a trigger's body names are not this one's to read.)
    let named = transition_tables::Naming::of(state, Vec::new());
    let run = Box::pin(trigger_whole::apart(async {
        let state = &mut *named.state;
        if let Err(e) = declare(database, state, &ctx, &block.declarations, (None, None), &mut vars).await? {
            super::plpgsql_context::of_body(state, &ctx, super::plpgsql_context::DECLARING);
            return Ok(Err(e));
        }
        let mut new_row = None;
        run_statements(database, state, &ctx, &block.body, &mut new_row, &None, &mut vars).await
    }));
    let run = FUNCTION_DEPTH.scope((depth.0 + 1, depth.1), OWNS_BLOCK.scope(ends, run));
    let ran = keeping(crate::core::rql::sequence::session::scoped(scope, run)).await;
    if let Ok(Err(_)) = &ran {
        super::plpgsql_context::of_body(named.state, &ctx, "");
    }
    drop(named);
    policy_paths::leave_body(state, around);
    super::super::function_settings::leave(state, settings);
    policy_paths::leave_definer(state, before);
    Ok(match ran? {
        Ok(Some(Returned::Value(_))) => Err(("42804".into(), "RETURN cannot have a parameter in a procedure".into())),
        Ok(Some(Returned::Leave { exit, .. })) => Err(outside_a_loop(exit)),
        Ok(_) => Ok(routine
            .outputs()
            .into_iter()
            .map(|n| (routine.arg_names[n].clone(), routine.arg_types[n].clone(), vars[places[n]].2.clone()))
            .collect()),
        Err(e) => Err(e),
    })
}

/// An `EXIT` or a `CONTINUE` that found nothing to leave, in a body kept
/// before `plpgsql_conditions::refused_body` was asked.
pub(super) fn outside_a_loop(exit: bool) -> Failure {
    ("42601".into(), plpgsql_conditions::outside_a_loop(exit).to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_inner_variable_goes_and_the_outer_one_stays() {
        let text = |n: &str, v: &str| (n.to_string(), "text".to_string(), Some(v.to_string()));
        let mut vars = first_variables();
        vars.push(text("x", "outer"));
        let inner = [("x".to_string(), "constant text".to_string(), None), ("r".to_string(), RECORD.to_string(), None)];
        vars.push(text("x", "inner"));
        vars.push((CONSTANT.to_string(), String::new(), None));
        vars.push(("r".to_string(), RECORD.to_string(), None));
        vars.push(text("r.a", "1"));
        assert_eq!(place_of(&vars, "x").unwrap_err().0, "22005");
        undeclare(&mut vars, &inner);
        assert_eq!(vars.len(), 3);
        assert_eq!(vars[place_of(&vars, "x").unwrap()].2.as_deref(), Some("outer"));
    }

    #[test]
    fn a_quoted_parameter_is_called_by_its_case() {
        let mut vars = first_variables();
        push_parameter(&mut vars, "Aa", "int".to_string(), Some("1".to_string()));
        push_parameter(&mut vars, "b", "int".to_string(), Some("2".to_string()));
        let value = |name: &str| place_of(&vars, name).ok().and_then(|at| vars[at].2.as_deref());
        assert_eq!([value("Aa"), value("aa"), value("AA"), value("b"), value("B")], [Some("1"), Some("1"), None, Some("2"), None]);
        assert_eq!(["aa", "b", "c"].map(|name| is_folded(&vars, name)), [true, false, false]);
        vars.push(("B".to_string(), "int".to_string(), Some("3".to_string())));
        let output = |name: &str| output_of(&vars, name).and_then(|at| vars[at].2.as_deref());
        assert_eq!([output("B"), output("b"), output("Aa"), output("c")], [Some("3"), Some("2"), Some("1"), None]);
        vars.push(("Aa".to_string(), "int".to_string(), Some("4".to_string())));
        assert_eq!(output_of(&vars, "Aa").and_then(|at| vars[at].2.as_deref()), Some("1"));
    }

    #[test]
    fn a_label_reaches_what_an_inner_name_hides() {
        let var = |n: &str, ty: &str, v: &str| (n.to_string(), ty.to_string(), Some(v.to_string()));
        let mut vars = first_variables();
        vars.push((LABEL.to_string(), "f".to_string(), None));
        vars.push(var("a", "int", "1"));
        vars.push(var("$1", "int", "1"));
        vars.push((LABEL.to_string(), "o".to_string(), None));
        vars.push(var("a", "int", "2"));
        vars.push(("r".to_string(), RECORD.to_string(), None));
        vars.push(var("r.k", "int", "3"));
        hide_fields(&mut vars, "r");
        vars.push(var("r", "int", "4"));
        let read = |label: &str, rest: &str| of_label(&vars, label, rest).and_then(|at| vars[at].2.as_deref());
        assert_eq!([read("f", "a"), read("o", "a"), read("o", "r.k")], [Some("1"), Some("2"), Some("3")]);
        assert_eq!([read("o", "r.z"), read("o", "z"), read("x", "a")], [None, None, None]);
    }

    #[test]
    fn a_record_keeps_its_fields_through_an_inner_one_of_its_name() {
        let text = |n: &str, v: &str| (n.to_string(), "text".to_string(), Some(v.to_string()));
        let declared = [("r".to_string(), RECORD.to_string(), None)];
        let mut vars = vec![("r".to_string(), RECORD.to_string(), None), text("r.a", "outer"), text("rr.a", "other")];
        for depth in ["middle", "inner"] {
            hide_fields(&mut vars, "r");
            vars.push(declared[0].clone());
            assert_eq!(taken(&vars, "r.a"), None, "{depth}");
            vars.push(text("r.a", depth));
        }
        undeclare(&mut vars, &declared);
        assert_eq!(taken(&vars, "r.a"), Some("middle"));
        undeclare(&mut vars, &declared);
        assert_eq!((taken(&vars, "r.a"), vars.len()), (Some("outer"), 3));
        assert_eq!(taken(&vars, "rr.a"), Some("other"));
    }

    #[test]
    fn an_error_is_told_as_the_client_reads_it() {
        assert_eq!(
            told("22003", "numeric field overflow: a field with precision 5, scale 2 must round to an absolute value less than 10^3"),
            (
                "numeric field overflow".to_string(),
                vec![(b'D', "A field with precision 5, scale 2 must round to an absolute value less than 10^3.".to_string())]
            )
        );
        let (message, fields) =
            told("23503", r#"insert or update on table "c" violates foreign key constraint "f": key (a)=(20) is not present in table "p""#);
        assert_eq!(message, r#"insert or update on table "c" violates foreign key constraint "f""#);
        assert!(fields.contains(&(b'n', "f".into())) && fields.contains(&(b'D', r#"Key (a)=(20) is not present in table "p"."#.into())));
        // Names that hold a quote and a hyphen, as they are stored.
        let (message, fields) = told(
            "23503",
            r#"insert or update on table "c_0x22_d" violates foreign key constraint "f_0x2d_k": key (a)=(5) is not present in table "p_0x22_1""#,
        );
        assert_eq!(message, r#"insert or update on table "c"d" violates foreign key constraint "f-k""#);
        assert_eq!(
            fields,
            [
                (b'n', "f-k".to_string()),
                (b's', "public".to_string()),
                (b't', "c\"d".to_string()),
                (b'D', "Key (a)=(5) is not present in table \"p\"1\".".to_string()),
            ]
        );
        // A value that reads as a stored name is the client's own text.
        let (_, fields) = told(
            "23503",
            r#"insert or update on table "c" violates foreign key constraint "f": key (a_0x20_b)=(a_0x20_b) is not present in table "p""#,
        );
        assert!(fields.contains(&(b'D', r#"Key (a b)=(a_0x20_b) is not present in table "p"."#.into())), "{fields:?}");
        let message = r#"invalid input syntax for type integer: "a_0x20_b""#;
        assert_eq!(told("22P02", message), (message.to_string(), Vec::new()));
        assert_eq!(told("22012", "22012: division by zero"), ("division by zero".to_string(), Vec::new()));
    }

    #[test]
    fn a_statements_tag_tells_its_rows() {
        let mut vars = first_variables();
        let mut after = |text: &str, tag: &str, dynamic: bool| {
            completed(&mut vars, text, tag, dynamic);
            (taken(&vars, FOUND) == Some("t"), taken(&vars, ROW_COUNT).unwrap().to_string())
        };
        let told = |found: bool, rows: &str| (found, rows.to_string());
        assert_eq!(after("INSERT INTO t VALUES (1), (2), (3)", "INSERT 0 3", false), told(true, "3"));
        assert_eq!(after("UPDATE t SET a = 1", "UPDATE 0", true), told(true, "0"));
        assert_eq!(after("DROP TABLE t", "DROP TABLE", false), told(true, "0"));
        assert_eq!(after("delete from t", "DELETE 0", false), told(false, "0"));
        assert_eq!(after("CREATE TABLE u AS SELECT 1", "SELECT 1", false), told(false, "1"));
        assert_eq!(after("WITH a AS (SELECT 1) SELECT * FROM a", "SELECT 1", false), told(true, "1"));
        // A body's own variables are never taken for them.
        let mut own = vec![("a".to_string(), "int".to_string(), None), ("b".to_string(), "int".to_string(), None)];
        set_found(&mut own, true);
        set_row_count(&mut own, 1);
        assert!(own.iter().all(|v| v.2.is_none()));
    }

    #[test]
    fn a_handler_inside_another_has_its_own_error() {
        let mut vars = first_variables();
        assert_eq!(raise_again(&vars).0, "0Z002");
        let outer = take(&mut vars, "22012", "22012: division by zero", vec![(b'D', "d".into())], None);
        let inner = take(&mut vars, "P0001", "no", Vec::new(), None);
        assert_eq!((raise_again(&vars), taken(&vars, "#D")), (("P0001".into(), "no".into()), Some("")));
        untake(&mut vars, inner);
        assert_eq!((raise_again(&vars), taken(&vars, "#D")), (("22012".into(), "division by zero".into()), Some("d")));
        untake(&mut vars, outer);
        assert_eq!(vars.len(), 2);
        // One the engine made is raised again with all its text says.
        let kept = take(&mut vars, "23505", "duplicate key", Vec::new(), Some("duplicate key: k".into()));
        assert_eq!(raise_again(&vars), ("23505".into(), "duplicate key: k".into()));
        untake(&mut vars, kept);
        assert_eq!(vars.len(), 2);
    }
}
