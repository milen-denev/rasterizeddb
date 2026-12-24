//! Running the PL/pgSQL statements `core::rql::plpgsql_statements` reads:
//! `RAISE`, `ASSERT`, `GET DIAGNOSTICS`, `CALL`, and what an assignment does
//! with its value. A procedure's body is run here too ([`run_procedure`]).

use super::*;
use crate::core::notice;
use crate::core::rql::functions::{self, Routine, RoutineStatement};
use crate::core::rql::plpgsql_statements::{pieces, plain_type};
use crate::core::rql::{plpgsql_conditions, triggers};

/// A body's variables, the innermost last: name, type and value. The names
/// that begin with `#`, which no body can write, are what the interpreter
/// keeps with them.
pub(super) type Vars = Vec<(String, String, Option<String>)>;

/// How many rows the last statement gave or wrote.
const ROW_COUNT: &str = "#row_count";
/// After a variable: it is `CONSTANT`, or `NOT NULL`.
const CONSTANT: &str = "#constant";
const NOT_NULL: &str = "#not null";
/// The type a function's `RETURN` gives its value.
pub(super) const RETURNS: &str = "#returns";
/// In a handler, the error it took.
const TAKEN_CODE: &str = "#sqlstate";
const TAKEN_MESSAGE: &str = "#sqlerrm";

/// The variables every body starts with.
pub(super) fn first_variables() -> Vars {
    vec![
        ("found".to_string(), "boolean".to_string(), Some("f".to_string())),
        (ROW_COUNT.to_string(), String::new(), Some("0".to_string())),
    ]
}

/// Sets `FOUND`.
pub(super) fn set_found(vars: &mut Vars, found: bool) {
    // The first of the name: one the body declares hides it.
    if let Some(var) = vars.iter_mut().find(|(name, _, _)| name == "found") {
        var.2 = Some(if found { "t" } else { "f" }.to_string());
    }
}

/// Sets what `GET DIAGNOSTICS … = ROW_COUNT` gives.
pub(super) fn set_row_count(vars: &mut Vars, rows: usize) {
    if let Some(var) = vars.iter_mut().find(|(name, _, _)| name == ROW_COUNT) {
        var.2 = Some(rows.to_string());
    }
}

/// After a statement that completed with `tag`: `ROW_COUNT`, and `FOUND`
/// where the statement stood in the body itself.
pub(super) fn completed(vars: &mut Vars, tag: &str, dynamic: bool) {
    let mut words = tag.split_whitespace();
    let reads_or_writes = words.next().is_some_and(|w| ["SELECT", "INSERT", "UPDATE", "DELETE", "MERGE"].contains(&w));
    let rows = words.next_back().filter(|_| reads_or_writes).and_then(|n| n.parse::<usize>().ok());
    set_row_count(vars, rows.unwrap_or(0));
    if let Some(rows) = rows
        && !dynamic
    {
        set_found(vars, rows > 0);
    }
}

/// A failure the interpreter raises, with its hint.
fn refused(code: &str, message: &str, hint: Option<&str>) -> Failure {
    notice::raise(code, message, hint.map(|h| (b'H', h.to_string())).into_iter().collect());
    (code.to_string(), message.to_string())
}

/// [`refused`] with another field than the hint.
pub(super) fn refused_with(code: &str, message: &str, (field, value): (u8, &str)) -> Failure {
    notice::raise(code, message, vec![(field, value.to_string())]);
    (code.to_string(), message.to_string())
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
) -> io::Result<Result<(Option<String>, u32), Failure>> {
    let text = match substitute(expr, ctx, new, old, vars) {
        Ok(text) => text,
        Err(e) => return Ok(Err(e)),
    };
    typed_value_of(database, state, &text).await
}

/// [`value_of`], with the value's type.
pub(super) async fn typed_value_of(
    database: &Arc<Database>,
    state: &mut SessionState,
    expr: &str,
) -> io::Result<Result<(Option<String>, u32), Failure>> {
    Ok(match query_as_caller(database, state, &format!("SELECT {expr}"), &[]).await? {
        Ok(rows) => {
            let oid = rows.types.first().copied().unwrap_or(0);
            Ok((rows.rows.into_iter().next().and_then(|r| r.into_iter().next()).flatten(), oid))
        }
        Err(e) => Err(failure(e)),
    })
}

/// The type OID of a declared type and the length `varchar(n)` says; `None`
/// for a type whose values are kept as they come.
fn known_type(ty: &str) -> Option<(u32, Option<usize>)> {
    let (base, modifier) = match (ty.find('('), ty.find(')')) {
        (Some(open), Some(close)) if open < close => (format!("{}{}", ty[..open].trim_end(), &ty[close + 1..]), Some(&ty[open + 1..close])),
        _ => (ty.to_string(), None),
    };
    let oid = match base.trim() {
        "boolean" | "bool" => 16,
        "bigint" | "int8" => 20,
        "smallint" | "int2" => 21,
        "integer" | "int" | "int4" => 23,
        "text" => 25,
        "real" | "float4" => 700,
        "double precision" | "float8" | "float" => 701,
        "numeric" | "decimal" => 1700,
        "character" | "char" | "bpchar" => 1042,
        "varchar" | "character varying" => 1043,
        "date" => 1082,
        "time" | "time without time zone" => 1083,
        "timestamp" | "timestamp without time zone" => 1114,
        "timestamptz" | "timestamp with time zone" => 1184,
        "interval" => 1186,
        "uuid" => 2950,
        "json" => 114,
        "jsonb" => 3802,
        _ => return None,
    };
    let length = match (oid, modifier) {
        (1042, None) if base.trim() != "bpchar" => Some(1),
        (_, None) => None,
        (1042 | 1043, Some(n)) => n.trim().parse().ok(),
        // Another modifier rounds: the cast is made in any case.
        _ => Some(usize::MAX),
    };
    Some((oid, length))
}

/// `value`, of the type `oid`, as a variable of the type `ty` holds it: 3.7
/// put into an `integer` is 4, and text too long for a `varchar(n)` is an
/// error, where a cast would cut it.
pub(super) async fn coerced(
    database: &Arc<Database>,
    state: &mut SessionState,
    value: Option<String>,
    oid: u32,
    ty: &str,
) -> io::Result<Result<Option<String>, Failure>> {
    let Some((target, length)) = known_type(ty) else { return Ok(Ok(value)) };
    let Some(v) = value else { return Ok(Ok(None)) };
    if matches!(target, 25 | 1042 | 1043) {
        // A boolean's text is `true`; the wire's is `t`.
        let text = match (oid, v.as_str()) {
            (16, "t") => "true".to_string(),
            (16, "f") => "false".to_string(),
            _ => v,
        };
        let Some(n) = length else { return Ok(Ok(Some(text))) };
        let written = text.chars().count();
        if written > n {
            if text.chars().skip(n).any(|c| c != ' ') {
                let named = if target == 1043 { "character varying" } else { "character" };
                return Ok(Err(("22001".into(), format!("value too long for type {named}({n})"))));
            }
            return Ok(Ok(Some(text.chars().take(n).collect())));
        }
        let padding = if target == 1042 { n - written } else { 0 };
        return Ok(Ok(Some(text + &" ".repeat(padding))));
    }
    if target == oid && length.is_none() {
        return Ok(Ok(Some(v)));
    }
    // Text, and what PostgreSQL has no assignment cast from (a boolean, a
    // document), is read as the type reads text.
    let from = if matches!(oid, 0 | 16 | 25 | 114 | 705 | 1042 | 1043 | 3802) { None } else { cast_of_oid(oid) };
    value_of(database, state, &format!("CAST({} AS {ty})", literal(&Some(v), from))).await
}

/// Where the innermost variable `name` stands, when the body may set it.
fn settable(vars: &Vars, name: &str) -> Result<usize, Failure> {
    let Some(at) = vars.iter().rposition(|(n, _, _)| n == name) else {
        return Err(("42601".into(), format!("\"{name}\" is not a known variable")));
    };
    if holds(vars, at, CONSTANT) {
        return Err(("22005".into(), format!("variable \"{name}\" is declared CONSTANT")));
    }
    Ok(at)
}

/// Whether the variable at `at` was declared with `what`.
fn holds(vars: &Vars, at: usize, what: &str) -> bool {
    vars[at + 1..].iter().take_while(|(n, _, _)| n == CONSTANT || n == NOT_NULL).any(|(n, _, _)| n == what)
}

/// `value` as the variable at `at` holds it.
async fn held_by(
    database: &Arc<Database>,
    state: &mut SessionState,
    vars: &Vars,
    at: usize,
    value: Option<String>,
    oid: u32,
) -> io::Result<Result<Option<String>, Failure>> {
    let (name, ty, _) = &vars[at];
    let value = match coerced(database, state, value, oid, ty).await? {
        Ok(value) => value,
        Err(e) => return Ok(Err(e)),
    };
    if value.is_none() && holds(vars, at, NOT_NULL) {
        return Ok(Err(("22004".into(), format!("null value cannot be assigned to variable \"{name}\" declared NOT NULL"))));
    }
    Ok(Ok(value))
}

/// `name := value`.
pub(super) async fn assign(
    database: &Arc<Database>,
    state: &mut SessionState,
    vars: &mut Vars,
    name: &str,
    (value, oid): (Option<String>, u32),
) -> io::Result<Result<(), Failure>> {
    let at = match settable(vars, name) {
        Ok(at) => at,
        Err(e) => return Ok(Err(e)),
    };
    Ok(held_by(database, state, vars, at, value, oid).await?.map(|value| vars[at].2 = value))
}

/// One row put into `targets` ([`assign_row`]), each value as its variable
/// holds it.
pub(super) async fn put_row(
    database: &Arc<Database>,
    state: &mut SessionState,
    vars: &mut Vars,
    targets: &[String],
    names: &[String],
    types: &[u32],
    mut row: Option<Vec<Option<String>>>,
) -> io::Result<Result<(), Failure>> {
    let whole = matches!(targets, [one] if vars.iter().rfind(|(n, _, _)| n == one).is_some_and(|(_, ty, _)| ty == RECORD));
    if !whole {
        let values = row.get_or_insert_with(Vec::new);
        values.resize(targets.len(), None);
        for (n, target) in targets.iter().enumerate() {
            // (`regclass` and a record among several: `assign_row`'s to say.)
            let at = match settable(vars, target) {
                Ok(at) => at,
                Err(e) => return Ok(Err(e)),
            };
            values[n] = match held_by(database, state, vars, at, values[n].take(), types.get(n).copied().unwrap_or(0)).await? {
                Ok(value) => value,
                Err(e) => return Ok(Err(e)),
            };
        }
    }
    Ok(assign_row(database, vars, targets, names, types, row))
}

/// The rows of a statement with `INTO`: its first is put into `targets`.
/// `strict`: there must be one, and only one; a write's `RETURNING` may give
/// no second in any case.
pub(super) async fn put_first(
    database: &Arc<Database>,
    state: &mut SessionState,
    vars: &mut Vars,
    targets: &[String],
    found: Rows,
    strict: bool,
    statement: &str,
) -> io::Result<Result<usize, Failure>> {
    let writes = ["INSERT", "UPDATE", "DELETE", "MERGE"].iter().any(|w| first_word(statement).eq_ignore_ascii_case(w));
    if strict && found.rows.is_empty() {
        return Ok(Err(refused("P0002", "query returned no rows", None)));
    }
    if (strict || writes) && found.rows.len() > 1 {
        let hint = "Make sure the query returns a single row, or use LIMIT 1.";
        return Ok(Err(refused("P0003", "query returned more than one row", Some(hint))));
    }
    let Rows { names, types, rows, .. } = found;
    let first = rows.into_iter().next();
    let count = usize::from(first.is_some());
    Ok(put_row(database, state, vars, targets, &names, &types, first).await?.map(|()| count))
}

/// Before a record's fields while a block inside declares its name anew. No
/// text a body is written in holds one.
const HIDDEN: char = '\0';

/// The fields of the record `name`, hidden while an inner variable has its
/// name, and once deeper for those hidden before.
fn hide_fields(vars: &mut Vars, name: &str) {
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
    if done.is_err() {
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
    for (name, ty, init) in declarations {
        let (ty, constant, not_null) = plain_type(ty);
        let value = match init {
            Some(expr) => match Box::pin(computed(database, state, ctx, expr, rows, vars)).await? {
                Ok((value, oid)) => match Box::pin(coerced(database, state, value, oid, ty)).await? {
                    Ok(value) => value,
                    Err(e) => return Ok(Err(e)),
                },
                Err(e) => return Ok(Err(e)),
            },
            None if not_null => {
                return Ok(Err(("22004".into(), format!("variable \"{name}\" must have a default value, since it's declared NOT NULL"))));
            }
            None => None,
        };
        if not_null && value.is_none() {
            return Ok(Err(("22004".into(), format!("null value cannot be assigned to variable \"{name}\" declared NOT NULL"))));
        }
        hide_fields(vars, name);
        vars.push((name.clone(), ty.to_string(), value));
        *made += 1;
        for (said, mark) in [(constant, CONSTANT), (not_null, NOT_NULL)] {
            if said {
                vars.push((mark.to_string(), String::new(), None));
            }
        }
    }
    Ok(Ok(()))
}

/// Takes a block's declared variables off again, each the innermost of its
/// name, with a record's fields.
pub(super) fn undeclare(vars: &mut Vars, declarations: &[(String, String, Option<String>)]) {
    for (name, _, _) in declarations.iter().rev() {
        if let Some(at) = vars.iter().rposition(|(n, _, _)| n == name) {
            let marks = vars[at + 1..].iter().take_while(|(n, _, _)| n == CONSTANT || n == NOT_NULL).count();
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
                match computed(database, state, ctx, arg, rows, vars).await? {
                    Ok((value, _)) => text.push_str(value.as_deref().unwrap_or("<NULL>")),
                    Err(e) => return Ok(Err(e)),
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
        let value = match computed(database, state, ctx, expr, rows, vars).await? {
            Ok((Some(value), _)) => value,
            Ok((None, _)) => return Ok(Err(("22004".into(), "RAISE statement option cannot be null".into()))),
            Err(e) => return Ok(Err(e)),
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

/// Puts the error a handler took among its variables, for `SQLSTATE`,
/// `SQLERRM`, `GET STACKED DIAGNOSTICS` and a bare `RAISE`; [`untake`] takes
/// them off again.
pub(super) fn take(vars: &mut Vars, code: &str, message: &str, fields: notice::Fields) -> Vec<String> {
    let message = without_code(message, code).to_string();
    let mut taken = vec![
        ("sqlstate".to_string(), code.to_string()),
        ("sqlerrm".to_string(), message.clone()),
        (TAKEN_CODE.to_string(), code.to_string()),
        (TAKEN_MESSAGE.to_string(), message),
    ];
    // Each field, an empty one too: it hides that of a handler around it.
    for field in *b"DHcndts" {
        let value = fields.iter().find(|(f, _)| *f == field).map(|(_, v)| v.clone()).unwrap_or_default();
        taken.push((format!("#{}", field as char), value));
    }
    let names = taken.iter().map(|(name, _)| name.clone()).collect();
    vars.extend(taken.into_iter().map(|(name, value)| (name, "text".to_string(), Some(value))));
    names
}

pub(super) fn untake(vars: &mut Vars, names: Vec<String>) {
    for name in names.iter().rev() {
        if let Some(at) = vars.iter().rposition(|(n, _, _)| n == name) {
            vars.remove(at);
        }
    }
}

/// The error `message` as a client is told it (`send_error_response_at`): its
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

/// The value the innermost handler kept under `name`.
fn taken<'v>(vars: &'v Vars, name: &str) -> Option<&'v str> {
    vars.iter().rfind(|(n, _, _)| n == name).and_then(|(_, _, value)| value.as_deref())
}

/// `RAISE` alone: the error the innermost handler took, as it was.
pub(super) fn raise_again(vars: &Vars) -> Failure {
    let (Some(code), Some(message)) = (taken(vars, TAKEN_CODE), taken(vars, TAKEN_MESSAGE)) else {
        return ("0Z002".into(), "RAISE without parameters cannot be used outside an exception handler".into());
    };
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
    vars: &mut Vars,
    stacked: bool,
    items: &[(String, String)],
) -> io::Result<Result<(), Failure>> {
    if stacked && taken(vars, TAKEN_CODE).is_none() {
        return Ok(Err(("0Z002".into(), "GET STACKED DIAGNOSTICS cannot be used outside an exception handler".into())));
    }
    for (target, item) in items {
        let kept = match item.as_str() {
            "ROW_COUNT" => (taken(vars, ROW_COUNT).unwrap_or("0").to_string(), 20),
            "RETURNED_SQLSTATE" => (taken(vars, TAKEN_CODE).unwrap_or("").to_string(), 25),
            "MESSAGE_TEXT" => (taken(vars, TAKEN_MESSAGE).unwrap_or("").to_string(), 25),
            other => {
                let field = field_of(other).map(|f| format!("#{}", f as char));
                (field.and_then(|f| taken(vars, &f)).unwrap_or("").to_string(), 25)
            }
        };
        if let Err(e) = assign(database, state, vars, target, (Some(kept.0), kept.1)).await? {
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
    let text = match substitute(condition, ctx, rows.0, rows.1, vars) {
        Ok(text) => text,
        Err(e) => return Ok(Err(e)),
    };
    match is_true(database, state, &text).await? {
        Ok(true) => return Ok(Ok(())),
        Ok(false) => {}
        Err(e) => return Ok(Err(e)),
    }
    let said = match message {
        Some(expr) => match computed(database, state, ctx, expr, rows, vars).await? {
            Ok((value, _)) => value,
            Err(e) => return Ok(Err(e)),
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
    Ok(computed(database, state, ctx, expr, rows, vars).await?.map(|(value, oid)| literal(&value, cast_of_oid(oid))))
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
        let target = triggers::name_of(&written[n]);
        let plain = written[n].starts_with('"') || written[n].bytes().all(crate::core::sql_scan::is_identifier_byte);
        if !plain || settable(vars, &target).is_err() {
            let parameter = Some(&routine.arg_names[n]).filter(|name| !name.is_empty()).cloned().unwrap_or_else(|| format!("${}", n + 1));
            return Ok(Err((
                "42601".into(),
                format!("procedure parameter \"{parameter}\" is an output parameter but corresponding argument is not writable"),
            )));
        }
        targets.push(target);
        if routine.is_out(n) {
            values[n] = "NULL".to_string();
        }
    }
    let sql = format!("CALL {}({})", quote_ident(&routine.name), values.join(", "));
    if let Some(refusal) = body_refusal(database, state, ctx, &sql, false, true).await {
        return Ok(Err(refusal));
    }
    let (types, outputs): (Vec<u32>, Vec<Option<String>>) = if routine.language == "plpgsql" {
        if let Err(e) = super::super::routine_statements::may_call(database, state, &routine).await {
            return Ok(Err(owned(e)));
        }
        match run_procedure(database, state, &routine, &values).await? {
            Ok(outputs) => outputs.into_iter().map(|(_, ty, value)| (known_type(&ty).map_or(0, |(oid, _)| oid), value)).unzip(),
            Err(e) => return Ok(Err(e)),
        }
    } else {
        match query_as_caller(database, state, &sql, &[]).await? {
            Ok(rows) => (rows.types, rows.rows.into_iter().next().unwrap_or_default()),
            Err(e) => return Ok(Err(failure_of(state, e, true))),
        }
    };
    for (n, (target, value)) in targets.iter().zip(outputs).enumerate() {
        let oid = types.get(n).copied().unwrap_or(0);
        if let Err(e) = assign(database, state, vars, target, (value, oid)).await? {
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
        let block = match triggers::parse_plpgsql(&routine.body) {
            Ok(block) => block,
            Err((code, message)) => return Ok(Err((code.to_string(), message))),
        };
        let own_block = state.transaction.is_none() && fits_a_block(&block.body);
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
    };
    let ctx = Context {
        trigger: &anonymous,
        event: Event::Insert,
        row_level: false,
        timing: Timing::After,
        fields: &[],
        function: true,
        volatile: true,
    };
    // Each parameter by its position and by its name, which is the one the
    // body sets; `places` is where each ends up.
    let mut vars = first_variables();
    let mut places = Vec::with_capacity(args.len());
    for (n, arg) in args.iter().enumerate() {
        let ty = routine.arg_types[n].clone();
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
            vars.push((format!("${}", n + 1), ty.clone(), value.clone()));
            places.push(vars.len());
            vars.push((name.to_ascii_lowercase(), ty, value));
        } else {
            places.push(vars.len());
            vars.push((format!("${}", n + 1), ty, value));
        }
    }
    let key = format!("@procedure:{}", routine.name);
    let before = match policy_paths::enter_definer(database, state, &key).await {
        Ok(before) => before,
        Err((code, message)) => return Ok(Err((code.to_string(), message))),
    };
    // A SECURITY DEFINER procedure ends no transaction, as in PostgreSQL.
    let ends = before.is_none() && (own_block || OWNS_BLOCK.try_with(|own| *own).unwrap_or(false));
    let around = policy_paths::enter_body(state);
    let run = Box::pin(async {
        if let Err(e) = declare(database, state, &ctx, &block.declarations, (None, None), &mut vars).await? {
            return Ok(Err(e));
        }
        let mut new_row = None;
        run_statements(database, state, &ctx, &block.body, &mut new_row, &None, &mut vars).await
    });
    let ran = keeping(FUNCTION_DEPTH.scope((depth.0 + 1, depth.1), OWNS_BLOCK.scope(ends, run))).await;
    policy_paths::leave_body(state, around);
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
    fn a_declared_type_is_known_with_its_length() {
        assert_eq!(known_type("character varying(12)"), Some((1043, Some(12))));
        assert_eq!(known_type("timestamp(3) with time zone"), Some((1184, Some(usize::MAX))));
        assert_eq!((known_type("int"), known_type("int[]"), known_type("record")), (Some((23, None)), None, None));
    }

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
        assert_eq!(settable(&vars, "x").unwrap_err().0, "22005");
        undeclare(&mut vars, &inner);
        assert_eq!(vars.len(), 3);
        assert_eq!(vars[settable(&vars, "x").unwrap()].2.as_deref(), Some("outer"));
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
        completed(&mut vars, "INSERT 0 3", false);
        assert_eq!((taken(&vars, "found"), taken(&vars, ROW_COUNT)), (Some("t"), Some("3")));
        completed(&mut vars, "UPDATE 0", true);
        assert_eq!((taken(&vars, "found"), taken(&vars, ROW_COUNT)), (Some("t"), Some("0")));
        completed(&mut vars, "DELETE 0", false);
        assert_eq!(taken(&vars, "found"), Some("f"));
        completed(&mut vars, "CREATE TABLE", false);
        assert_eq!(taken(&vars, "found"), Some("f"));
    }

    #[test]
    fn a_handler_inside_another_has_its_own_error() {
        let mut vars = first_variables();
        assert_eq!(raise_again(&vars).0, "0Z002");
        let outer = take(&mut vars, "22012", "22012: division by zero", vec![(b'D', "d".into())]);
        let inner = take(&mut vars, "P0001", "no", Vec::new());
        assert_eq!((raise_again(&vars), taken(&vars, "#D")), (("P0001".into(), "no".into()), Some("")));
        untake(&mut vars, inner);
        assert_eq!((raise_again(&vars), taken(&vars, "#D")), (("22012".into(), "division by zero".into()), Some("d")));
        untake(&mut vars, outer);
        assert_eq!(vars.len(), 2);
    }
}
