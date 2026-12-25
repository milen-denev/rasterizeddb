//! Running the cursor statements `core::rql::plpgsql_cursors` reads. A
//! cursor's variable holds its name, and the cursor is one of the session's
//! (`pgwire::cursors`): it outlives the body, for a function to return.

use super::plpgsql_statements::{self, Vars, refused};
use super::*;
use crate::core::rql::plpgsql_cursors::{Definition, Opened, REFCURSOR, definition, given, looped};

/// After a variable: it is a cursor bound to a query, its declaration in
/// place of the type.
pub(super) const BOUND: &str = "#cursor";

type Read<'a> = (Option<&'a Values>, Option<&'a Values>);

fn owned((code, message): (&'static str, String)) -> Failure {
    (code.to_string(), message)
}

/// Where the cursor variable `name` is.
fn at_of(vars: &Vars, name: &str) -> Result<usize, Failure> {
    let at = trigger_records::found_at(vars, name)?;
    match vars[at].1 == REFCURSOR {
        true => Ok(at),
        false => Err(("42804".into(), format!("variable \"{name}\" must be of type cursor or refcursor"))),
    }
}

/// What the cursor variable at `at` is declared for.
fn bound(vars: &Vars, at: usize) -> Option<Definition> {
    let (_, ty, _) = vars[at + 1..].iter().take_while(|(name, _, _)| plpgsql_statements::is_mark(name)).find(|(name, _, _)| name == BOUND)?;
    definition(ty)
}

/// Whether the `source` of a `FOR … IN` is a cursor of the body.
pub(super) fn loops_over(source: &str, vars: &Vars) -> bool {
    looped(source).is_some_and(|(name, _)| at_of(vars, &name).is_ok())
}

/// The name of the open cursor `name` holds.
fn name_in(vars: &Vars, name: &str) -> Result<String, Failure> {
    let at = at_of(vars, name)?;
    vars[at].2.clone().ok_or_else(|| ("22004".into(), format!("cursor variable \"{name}\" is null")))
}

/// `WHERE CURRENT OF c`: the name of the cursor the variable at `at` holds,
/// where the word at `text[from..]` stands for one.
pub(super) fn current_of(text: &str, from: usize, (name, ty, value): &(String, String, Option<String>)) -> Option<Result<String, Failure>> {
    if ty != REFCURSOR {
        return None;
    }
    let mut before = text[..from].split_whitespace().rev();
    let named = before.next()?.eq_ignore_ascii_case("OF") && before.next()?.eq_ignore_ascii_case("CURRENT");
    named.then(|| value.as_deref().map(quote_ident).ok_or_else(|| ("22004".into(), format!("cursor variable \"{name}\" is null"))))
}

/// Runs a cursor statement, which gives no rows: its command tag.
async fn run(database: &Arc<Database>, state: &mut SessionState, sql: &str) -> io::Result<Result<String, Failure>> {
    Ok(match Box::pin(policy_paths::run_client_statement(database, state, sql)).await? {
        Ok(tag) => Ok(tag),
        Err(e) => Err(failure_of(state, e, true)),
    })
}

/// `OPEN cursor`: the name it is open under.
#[allow(clippy::too_many_arguments)]
pub(super) async fn open(
    database: &Arc<Database>,
    state: &mut SessionState,
    ctx: &Context<'_>,
    cursor: &str,
    scroll: &str,
    of: &Opened,
    (new, old): Read<'_>,
    vars: &mut Vars,
) -> io::Result<Result<String, Failure>> {
    let at = match at_of(vars, cursor) {
        Ok(at) => at,
        Err(e) => return Ok(Err(e)),
    };
    // One of a transaction that has ended is not open.
    state.cursors.sweep(state.transaction.as_ref().map(|t| t.id));
    if let Some(name) = &vars[at].2
        && state.cursors.holds(name)
    {
        return Ok(Err(("42P03".into(), format!("cursor \"{name}\" already in use"))));
    }
    let bound = bound(vars, at);
    let mut computed = false;
    let mut scroll = scroll.to_string();
    let query = match (of, bound) {
        (Opened::Bound(args), Some(bound)) => {
            let values = match given(cursor, args.as_deref(), &bound) {
                Ok(values) => values,
                Err(e) => return Ok(Err(owned(e))),
            };
            // The arguments are variables of its query alone.
            let mut own: Vars = Vec::with_capacity(values.len());
            for (expr, (name, ty)) in values.iter().zip(&bound.args) {
                let ty = match trigger_records::shape_of(database, state, ty, vars).await? {
                    Ok(trigger_records::Shape::Value(ty)) => ty,
                    Ok(_) => return Ok(Err(("0A000".into(), format!("cursor argument \"{name}\" of a row type is not supported")))),
                    Err(e) => return Ok(Err(e)),
                };
                match Box::pin(trigger_records::value_as(database, state, ctx, expr, &ty, new, old, vars)).await? {
                    Ok(value) => own.push((name.clone(), ty, value)),
                    Err(e) => return Ok(Err(e)),
                }
            }
            let around = vars.len();
            vars.extend(own);
            let text = substitute(&bound.query, ctx, new, old, vars);
            vars.truncate(around);
            scroll = bound.scroll;
            text
        }
        (Opened::Bound(_), None) => Err(("42601".into(), "syntax error, expected \"FOR\" at or near \";\"".into())),
        (_, Some(_)) => Err(("42601".into(), "syntax error at or near \"for\"".into())),
        (Opened::Query(query), None) => substitute(query, ctx, new, old, vars),
        (Opened::Computed(expr), None) => {
            computed = true;
            match Box::pin(trigger_records::dynamic(database, state, ctx, expr, new, old, vars)).await? {
                Ok(run) => match run.texts.as_slice() {
                    [text] => Ok(text.clone()),
                    texts => {
                        let what = if texts.is_empty() { "empty query" } else { "multi-query plan" };
                        Err(("42P11".into(), format!("cannot open {what} as cursor")))
                    }
                },
                Err(e) => Err(e),
            }
        }
    };
    let query = match query {
        Ok(query) => query,
        Err(e) => return Ok(Err(e)),
    };
    let refusal = match computed {
        true => computed_refusal(database, state, ctx, &query).await,
        false => body_refusal(database, state, ctx, &query, false, true).await,
    };
    if let Some(refusal) = refusal {
        return Ok(Err(refusal));
    }
    let first = first_word(query.trim_start_matches(|c: char| c == '(' || c.is_whitespace()));
    if !["SELECT", "WITH", "VALUES", "TABLE"].iter().any(|w| first.eq_ignore_ascii_case(w)) {
        return Ok(Err(("0A000".into(), format!("a cursor over the rows of {} is not supported", first.to_ascii_uppercase()))));
    }
    let named = vars[at].2.clone();
    let name = named.clone().unwrap_or_else(|| state.cursors.unnamed());
    let sql = format!("DECLARE {} {scroll} CURSOR FOR {query}", quote_ident(&name));
    if let Err(e) = run(database, state, &sql).await? {
        return Ok(Err(e));
    }
    if named.is_none()
        && let Err(e) = trigger_records::put(vars, at, Some(name.clone()))
    {
        return Ok(Err(e));
    }
    Ok(Ok(name))
}

/// `FETCH way count FROM cursor INTO targets`, or a `MOVE`.
#[allow(clippy::too_many_arguments)]
pub(super) async fn fetch(
    database: &Arc<Database>,
    state: &mut SessionState,
    ctx: &Context<'_>,
    stmt: &PlStmt,
    new: &mut Option<Values>,
    old: Option<&Values>,
    vars: &mut Vars,
) -> io::Result<Result<(), Failure>> {
    let PlStmt::Fetch { cursor, way, count, targets, moving } = stmt else { return Ok(Ok(())) };
    let name = match name_in(vars, cursor) {
        Ok(name) => name,
        Err(e) => return Ok(Err(e)),
    };
    let count = match count {
        None => String::new(),
        Some(expr) => match Box::pin(trigger_records::value_as(database, state, ctx, expr, "integer", new.as_ref(), old, vars)).await? {
            Ok(Some(n)) => n,
            Ok(None) => return Ok(Err(refused("22004", "relative or absolute cursor position is null", None))),
            Err(e) => return Ok(Err(e)),
        },
    };
    let sql = format!("{} {way} {count} FROM {}", if *moving { "MOVE" } else { "FETCH" }, quote_ident(&name));
    let rows = if *moving {
        match run(database, state, &sql).await? {
            Ok(tag) => tag.split_whitespace().next_back().and_then(|n| n.parse::<usize>().ok()).unwrap_or(0),
            Err(e) => return Ok(Err(e)),
        }
    } else {
        let found = match Box::pin(query_for_body(database, state, &sql)).await? {
            Ok(found) => found,
            Err(e) => return Ok(Err(failure_of(state, e, true))),
        };
        let rows = found.rows.len();
        let first = found.rows.into_iter().next();
        let placed = trigger_records::place_row(database, state, ctx, new, vars, targets, &found.names, &found.types, first);
        if let Err(e) = Box::pin(placed).await? {
            return Ok(Err(e));
        }
        rows
    };
    plpgsql_statements::set_row_count(vars, rows);
    plpgsql_statements::set_found(vars, rows > 0);
    Ok(Ok(()))
}

/// `CLOSE cursor`.
pub(super) async fn close(database: &Arc<Database>, state: &mut SessionState, cursor: &str, vars: &Vars) -> io::Result<Result<(), Failure>> {
    let name = match name_in(vars, cursor) {
        Ok(name) => name,
        Err(e) => return Ok(Err(e)),
    };
    Ok(run(database, state, &format!("CLOSE {}", quote_ident(&name))).await?.map(|_| ()))
}

/// `FOR target IN cursor [(…)] LOOP`: opened for the loop, and closed after
/// it. The cursor stands on the row a turn is for, which `WHERE CURRENT OF`
/// names.
#[allow(clippy::too_many_arguments)]
pub(super) async fn each_row(
    database: &Arc<Database>,
    state: &mut SessionState,
    ctx: &Context<'_>,
    targets: &[String],
    source: &str,
    body: &[PlStmt],
    new: &mut Option<Values>,
    old: &Option<Values>,
    vars: &mut Vars,
) -> io::Result<Result<Option<Returned>, Failure>> {
    let Some((cursor, args)) = looped(source) else { return Ok(Ok(None)) };
    let at = match at_of(vars, &cursor) {
        Ok(at) => at,
        Err(e) => return Ok(Err(e)),
    };
    if bound(vars, at).is_none() {
        return Ok(Err(("42601".into(), "cursor FOR loop must use a bound cursor variable".into())));
    }
    let [target] = targets else {
        return Ok(Err(("42601".into(), "cursor FOR loop must have only one target variable".into())));
    };
    let was_named = vars[at].2.is_some();
    #[cfg(feature = "logical_replication")]
    let slots = crate::core::rql::slot_changes::Body::begin();
    let args = Opened::Bound(args.map(str::to_string));
    let name = match Box::pin(open(database, state, ctx, &cursor, "", &args, (new.as_ref(), old.as_ref()), vars)).await? {
        Ok(name) => name,
        Err(e) => return Ok(Err(e)),
    };
    let found = match Box::pin(query_for_body(database, state, &format!("FETCH ALL FROM {}", quote_ident(&name)))).await? {
        Ok(found) => found,
        Err(e) => return Ok(Err(failure_of(state, e, true))),
    };
    // Its rows are here: what a slot gave is not kept for the loop.
    #[cfg(feature = "logical_replication")]
    slots.settle();
    // The loop's own record, whatever is declared with its name.
    let own = [(target.clone(), RECORD.to_string(), None)];
    plpgsql_statements::hide_fields(vars, target);
    vars.push(own[0].clone());
    let any = !found.rows.is_empty();
    let mut outcome = Ok(None);
    for (n, row) in found.rows.into_iter().enumerate() {
        state.cursors.stand_at(&name, n as u64 + 1);
        let placed = trigger_records::place_row(database, state, ctx, new, vars, targets, &found.names, &found.types, Some(row));
        if let Err(e) = Box::pin(placed).await? {
            outcome = Err(e);
            break;
        }
        match Box::pin(run_statements(database, state, ctx, body, new, old, vars)).await? {
            Ok(None) | Ok(Some(Returned::Leave { exit: false, label: None })) => {}
            Ok(Some(Returned::Leave { exit: true, label: None })) => break,
            other => {
                outcome = other;
                break;
            }
        }
    }
    plpgsql_statements::undeclare(vars, &own);
    state.cursors.close(&name);
    if outcome.is_ok() {
        // (Named for the loop alone.)
        if !was_named && let Ok(at) = at_of(vars, &cursor) {
            vars[at].2 = None;
        }
        plpgsql_statements::set_found(vars, any);
    }
    Ok(outcome)
}
