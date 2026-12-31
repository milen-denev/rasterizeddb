//! The body a function is run with where its call is not put into the
//! statement (`functions::plpgsql_calls_to_run`): a `LANGUAGE sql` body that
//! writes, changes the schema or has several statements, one that runs under
//! settings of its own, and one that calls such a function, as the PL/pgSQL
//! body that does the same. What each statement writes the next one sees.

use crate::core::database::Database;
use crate::core::mvcc::transaction::TxId;
use crate::core::rql::call_scope::output_width;
use crate::core::rql::functions::{self, Routine, RoutineKind};
use crate::core::sql_scan::{after_leading_comments, contains_ignore_ascii_case, starts_with_keyword};
use rclite::Arc;

type Refusal = (&'static str, String);

/// What the body made of an SQL function's has for the spaces after it, by
/// which an error in it is told as one of that function.
pub(crate) const OF_SQL: &str = " -- sql";

/// How many functions are read for what a body calls.
const MOST_READ: usize = 64;

/// The statements of an SQL body.
pub(crate) fn statements(body: &str) -> Vec<String> {
    crate::pgwire::split_statements(body)
        .into_iter()
        .map(|s| s.trim().trim_end_matches(';').trim_end().to_string())
        .filter(|s| !after_leading_comments(s).trim().is_empty())
        .collect()
}

/// Whether `text` is a query that writes nothing itself: what may stand in
/// another statement.
pub(crate) fn is_query(text: &str) -> bool {
    let text = after_leading_comments(text).trim_start();
    if starts_with_keyword(text, "WITH") {
        let (toks, _) = crate::core::rql::lock_set::tokens_spanned(text);
        let opens = |i: usize| i > 0 && toks[i - 1] == crate::core::rql::lock_set::Tok::Punct('(');
        let writes = |i: usize| ["INSERT", "UPDATE", "DELETE", "MERGE"].iter().any(|w| crate::core::rql::lock_set::is_kw(&toks[i], w));
        return !crate::core::rql::cte::writes_in_a_with(text)
            && !(0..toks.len()).any(|i| writes(i) && (opens(i) || crate::core::rql::lock_set::depth_at(&toks, i) == 0));
    }
    text.starts_with('(') || ["SELECT", "VALUES", "TABLE"].iter().any(|w| starts_with_keyword(text, w))
}

/// Whether an SQL body is one query, which its call can be put in as.
pub(crate) fn is_one_query(body: &str) -> bool {
    matches!(statements(body).as_slice(), [one] if is_query(one))
}

/// Whether running `text` gives rows.
fn gives_rows(text: &str) -> bool {
    let head = after_leading_comments(text).trim_start();
    is_query(text)
        || starts_with_keyword(head, "WITH")
        || ["SHOW", "EXPLAIN"].iter().any(|w| starts_with_keyword(head, w))
        || ["INSERT", "UPDATE", "DELETE", "MERGE"].iter().any(|w| starts_with_keyword(head, w))
            && crate::core::rql::join::find_keyword(head, "RETURNING", 0).is_some()
}

/// Why the last statement of the SQL function `routine` cannot be what it
/// returns; `None` where it can, or nothing is returned. The types of its
/// columns are asked of a function that is `new`: one made before they were is
/// run as it was.
pub(crate) fn mismatch(database: &Database, routine: &Routine, new: bool) -> Option<Refusal> {
    use crate::core::rql::catalog_model::{format_type, type_oid_by_name};
    if routine.language != "sql" || routine.kind != RoutineKind::Function || routine.return_type.eq_ignore_ascii_case("void") {
        return None;
    }
    // (`"Name"`, a parameter, has not the type of a column `name`.)
    let told = (new && routine.body.contains('"')).then(|| functions::told_apart(database, routine));
    let routine = told.as_ref().unwrap_or(routine);
    let printed = |ty: &str| super::overloads::printed(&[ty.to_string()]).concat();
    let refused = |returns: &str, detail: &str| {
        Some(("42P13", format!("return type mismatch in function declared to return {returns} (DETAIL: {detail}.)")))
    };
    let body = statements(&routine.body);
    let Some(last) = body.last().filter(|last| gives_rows(last)) else {
        let detail = "Function's final statement must be SELECT or INSERT/UPDATE/DELETE/MERGE RETURNING";
        return refused(&printed(routine.returns()), detail);
    };
    let head = after_leading_comments(last).trim_start();
    let writes = ["INSERT", "UPDATE", "DELETE", "MERGE"].iter().any(|w| starts_with_keyword(head, w));
    let query = match crate::core::rql::join::find_keyword(head, "RETURNING", 0).filter(|_| writes) {
        Some(at) => {
            let written = crate::core::rql::lock_set::relation_references(head).into_iter().find(|r| r.is_written());
            let from = written.map(|r| format!(" FROM {}", crate::core::rql::views::quote_ident(&r.name))).unwrap_or_default();
            format!("SELECT {}{from}", &head[at + "RETURNING".len()..])
        }
        None => last.to_string(),
    };
    let given = output_width(&query)?;
    // (An array is a value too: a string is none, and is not read as one.)
    let is_a_value = |ty: &str| {
        let ty = ty.trim_end();
        crate::core::rql::expr::cast_target(ty.strip_suffix("[]").unwrap_or(ty)).is_some()
    };
    let types = |given: usize| {
        let types = if new { crate::core::rql::assignment::written_types(database, &query) } else { None };
        types.filter(|types| types.len() == given).unwrap_or_else(|| vec![None; given])
    };
    // (Not a type of the user's, nor a polymorphic one.)
    let takes = |ty: &str, given: Option<i64>| {
        let to = type_oid_by_name(ty);
        let known = to != 0 && is_a_value(ty) && !super::overloads::is_polymorphic(ty);
        given.is_none_or(|from| !known || crate::core::rql::assignment::takes(from, to))
    };
    let shown = |oid: Option<i64>| oid.and_then(|oid| format_type(oid, None)).unwrap_or_default();
    let columns = match routine.table_columns().ok().flatten() {
        Some(columns) if columns.len() == 1 => match is_a_value(&columns[0].1) {
            true => Err(columns[0].1.clone()),
            // (Of a composite type it may be given as its fields.)
            false => return None,
        },
        Some(columns) => Ok(columns.into_iter().map(|(_, ty)| Some(ty)).collect::<Vec<Option<String>>>()),
        None if is_a_value(&routine.return_type) => Err(routine.returns().to_string()),
        None => {
            let view = database.schema_view(&routine.return_type)?;
            let fields = view.schema().fields.iter().filter(|f| !f.is_deleted && !crate::core::rql::nullable::is_hidden(&f.name));
            Ok(fields.map(|_| None).collect())
        }
    };
    let columns = match columns {
        Err(ty) => {
            let types = types(given);
            return match types.as_slice() {
                [one] if takes(&ty, *one) => None,
                [one] => refused(&printed(&ty), &format!("Actual return type is {}", shown(*one))),
                _ => refused(&printed(&ty), "Final statement must return exactly one column"),
            };
        }
        Ok(columns) => columns,
    };
    let returns = if routine.returns().starts_with("table(") { "record".to_string() } else { printed(routine.returns()) };
    let types = types(given);
    // One value may be the whole row.
    if given == 1 && columns.len() > 1 && types[0].is_none() {
        return None;
    }
    if given != columns.len() {
        let which = if given < columns.len() { "few" } else { "many" };
        return refused(&returns, &format!("Final statement returns too {which} columns"));
    }
    let wrong = columns.iter().zip(&types).position(|(ty, given)| ty.as_deref().is_some_and(|ty| !takes(ty, *given)))?;
    let to = columns[wrong].as_deref().map(printed).unwrap_or_default();
    refused(&returns, &format!("Final statement returns {} instead of {to} at column {}", shown(types[wrong]), wrong + 1))
}

/// Whether `statement` may read a parameter: a query, a write, or a `CREATE
/// TABLE … AS`.
pub(super) fn takes_parameters(statement: &str) -> bool {
    let text = after_leading_comments(statement).trim_start();
    if starts_with_keyword(text, "CREATE") {
        let find = |text: &str, word: &str| crate::core::rql::join::find_keyword(text, word, 0);
        return find(text, "AS").is_some_and(|at| is_query(&text[at + 2..]) && find(&text[..at], "TABLE").is_some());
    }
    let first = text.split(|c: char| !c.is_ascii_alphabetic()).next().unwrap_or_default();
    !["ALTER", "DROP", "GRANT", "REVOKE", "COMMENT", "TRUNCATE"].iter().any(|w| starts_with_keyword(text, w))
        && !crate::core::rql::triggers::is_utility(first)
}

/// `text` as a string of the body.
fn quoted(text: &str) -> String {
    format!("'{}'", text.replace('\'', "''"))
}

/// The PL/pgSQL body that runs `routine`; `None` when its call is put in, or
/// it is run as it stands.
pub(super) async fn of(database: &Arc<Database>, routine: &Routine, tx: Option<TxId>) -> Result<Option<Routine>, Refusal> {
    of_told(database, routine, tx, &mut false).await
}

/// [`of`]; `told` is set where one that it calls tells the client something.
async fn of_told(database: &Arc<Database>, routine: &Routine, tx: Option<TxId>, told: &mut bool) -> Result<Option<Routine>, Refusal> {
    let returned = match routine.language.as_str() {
        "sql" => None,
        "plpgsql" => match functions::plpgsql_return_expression(&routine.body) {
            Some(expression) => Some(expression),
            None => return Ok(None),
        },
        _ => return Ok(None),
    };
    let put_in = returned.is_some() || is_one_query(&routine.body);
    if put_in && !routine.runs_under_settings() && !calls_past_temporaries(database, routine) && !calls_one_that_is_run(database, routine, tx, told).await? {
        return Ok(None);
    }
    as_run(database, routine, returned).map(Some)
}

/// The PL/pgSQL body that does what `routine` does; `returned` what the one
/// `RETURN` of a PL/pgSQL body gives.
fn as_run(database: &Database, routine: &Routine, returned: Option<String>) -> Result<Routine, Refusal> {
    if let Some(refusal) = mismatch(database, routine, false) {
        return Err(refusal);
    }
    if let Some(expression) = returned {
        // (Not the form of one `RETURN`, which is put in and never run.)
        let body = format!("BEGIN NULL; RETURN {expression}; END");
        // (An error tells the line its `RETURN` was written on.)
        let source = routine.source();
        let before = crate::core::rql::join::find_keyword(&source, "RETURN", 0).map_or(0, |at| source[..at].matches('\n').count());
        return Ok(Routine { body, around: ("\n".repeat(before), String::new()), ..routine.clone() });
    }
    // Each statement is run as a text, its parameters by position: a name in
    // it is a column's, and none of PL/pgSQL's own.
    let positions: Vec<String> = (1..=routine.arg_types.len()).map(|n| format!("${n}")).collect();
    let using = if positions.is_empty() { String::new() } else { format!(" USING {}", positions.join(", ")) };
    let mut texts = Vec::new();
    for statement in statements(&routine.body) {
        // (A name in one that changes the schema is what it makes or drops.)
        let by_position = if takes_parameters(&statement) { functions::substitute(&statement, routine, &positions)? } else { statement };
        texts.push(format!("{}{}", quoted(&by_position), if by_position.contains('$') { using.as_str() } else { "" }));
    }
    let void = routine.return_type.eq_ignore_ascii_case("void");
    let last = if void { None } else { texts.pop() };
    let mut body = String::new();
    let row = routine.returns() == "record" || routine.returns_a_table_row(database);
    if last.is_some() && !routine.returns_set {
        let ty = if row { "record" } else { routine.return_type.as_str() };
        body.push_str(&format!("DECLARE __rdb_value {ty}; "));
    }
    body.push_str("BEGIN NULL; ");
    for text in texts {
        body.push_str(&format!("EXECUTE {text}; "));
    }
    match last {
        Some(last) if routine.returns_set => body.push_str(&format!("RETURN QUERY EXECUTE {last}; ")),
        Some(last) => {
            let (text, using) = last.split_at(crate::core::sql_scan::string_literal_end(last.as_bytes(), 0, false));
            body.push_str(&format!("EXECUTE {text} INTO __rdb_value{using}; RETURN __rdb_value; "));
        }
        None => {}
    }
    body.push_str("END");
    let arg_names = vec![String::new(); routine.arg_types.len()];
    // The outputs are what the last statement gives, and no variables.
    let output = |mode: char| if matches!(mode, 'o' | 'b') { 'r' } else { mode };
    let declared = routine.declared.iter().map(|p| functions::Declared { mode: output(p.mode), ..p.clone() }).collect();
    Ok(Routine { body, around: (String::new(), OF_SQL.to_string()), arg_names, declared, language: "plpgsql".to_string(), ..routine.clone() })
}

/// The PL/pgSQL body that runs `routine`, an SQL function of one query with a
/// `WITH`, where an argument of its call reads a column: put into the
/// statement, its items would read a row they cannot see. `None` for any
/// other, for one whose items read no parameter, and for one with no `WITH
/// RECURSIVE` where the call is not `inside` a query of the statement's: a
/// `LATERAL` item reads that.
pub(super) fn of_a_with(database: &Database, routine: &Routine, inside: bool) -> Result<Option<Routine>, Refusal> {
    let body = after_leading_comments(&routine.body).trim_start();
    if routine.language != "sql" || !starts_with_keyword(body, "WITH") || !is_one_query(body) {
        return Ok(None);
    }
    let items = &body[..crate::core::rql::join::find_keyword(body, "SELECT", 0).unwrap_or(body.len())];
    if functions::substitute(items, routine, &vec!["NULL".to_string(); routine.arg_types.len()])? == items {
        return Ok(None);
    }
    let recursive = starts_with_keyword(body["WITH".len()..].trim_start(), "RECURSIVE");
    if recursive || inside { as_run(database, routine, None).map(Some) } else { Ok(None) }
}

/// The PL/pgSQL body that runs `routine` for the rows of a statement that
/// calls it; `None` where its call is put in. With it, whether that is only
/// for what it tells the client: it could be put in too.
pub(super) async fn for_rows(database: &Arc<Database>, routine: &Routine, tx: Option<TxId>) -> Result<Option<(Routine, bool)>, Refusal> {
    let mut told = false;
    if let Some(run) = of_told(database, routine, tx, &mut told).await? {
        return Ok(Some((run, false)));
    }
    let returned = functions::plpgsql_return_expression(&routine.body).filter(|_| routine.language == "plpgsql");
    if routine.language != "plpgsql" || returned.is_some() {
        return Ok(told.then(|| as_run(database, routine, returned).ok()).flatten().map(|run| (run, true)));
    }
    told = tells(&routine.body);
    let runs = functions::body_of(routine).is_err() || calls_one_that_is_run(database, routine, tx, &mut told).await?;
    Ok((runs || told).then(|| (routine.clone(), !runs)))
}

/// Whether a PL/pgSQL body has a `RAISE` that a client is told of and that
/// ends nothing.
fn tells(body: &str) -> bool {
    use crate::core::rql::lock_set::{is_kw, tokens_spanned};
    if !contains_ignore_ascii_case(body, b"raise") {
        return false;
    }
    let (toks, _) = tokens_spanned(body);
    toks.windows(2).any(|pair| is_kw(&pair[0], "RAISE") && ["NOTICE", "WARNING", "INFO"].iter().any(|level| is_kw(&pair[1], level)))
}

/// Whether `routine`, whose `search_path` has the permanent relations first,
/// calls a function while the session has a temporary one of a permanent's
/// name: what it calls looks where it does, and put in it would not.
fn calls_past_temporaries(database: &Database, routine: &Routine) -> bool {
    routine.temporaries_last()
        && crate::core::rql::own_temporaries::all()
            .is_some_and(|own| own.iter().any(|(name, _)| database.schema_view(name).is_some() || database.names_a_view(name)))
        && !functions::called_routines(database, &routine.body).is_empty()
}

/// Whether what `routine` calls, however deep, has one that cannot be put in,
/// or is itself. `told` is set where one tells the client something
/// ([`tells`]).
async fn calls_one_that_is_run(database: &Arc<Database>, routine: &Routine, tx: Option<TxId>, told: &mut bool) -> Result<bool, Refusal> {
    if functions::calls_itself(routine) {
        return Ok(true);
    }
    let mut read = vec![routine.name.clone()];
    let mut bodies = vec![routine.body.clone()];
    while let Some(body) = bodies.pop() {
        // (No call has no parenthesis: most bodies are not read.)
        if !contains_ignore_ascii_case(&body, b"(") {
            continue;
        }
        for name in functions::called_routines(database, &body) {
            if read.contains(&name) || read.len() > MOST_READ {
                continue;
            }
            for called in functions::load(database, Some(&name), tx).await.map_err(|e| ("XX000", e))? {
                if called.kind != RoutineKind::Function || called.language == crate::core::js::LANGUAGE || called.return_type == "trigger" {
                    continue;
                }
                let around = functions::calls_function(&called.body, &routine.name, &|args| routine.takes(args));
                if around || functions::calls_itself(&called) || functions::body_of(&called).is_err() || called.runs_under_settings() {
                    return Ok(true);
                }
                *told |= called.language == "plpgsql" && tells(&called.body);
                bodies.push(called.body);
            }
            read.push(name);
        }
    }
    Ok(false)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_body_that_tells_the_client_is_found() {
        for body in ["BEGIN RAISE NOTICE 'x'; RETURN 1; END", "begin if a then raise  warning 'x'; end if; return 1; end", "BEGIN RAISE INFO 'x'; RETURN 1; END"] {
            assert!(tells(body), "{body}");
        }
        for body in ["BEGIN RAISE LOG 'x'; RETURN 1; END", "BEGIN RAISE DEBUG 'x'; RETURN 1; END", "BEGIN RETURN 'raise notice'; END", "BEGIN RETURN raise; END"] {
            assert!(!tells(body), "{body}");
        }
    }

    #[test]
    fn one_query_is_told_from_what_is_run() {
        for body in ["SELECT 1", "select a from t where a = $1;", "VALUES (1), (2)", "WITH q AS (SELECT 1) SELECT * FROM q", "(SELECT 1)"] {
            assert!(is_one_query(body), "{body}");
        }
        for body in [
            "",
            "CREATE TABLE t (a int)",
            "INSERT INTO t VALUES (1) RETURNING a",
            "SELECT 1; SELECT 2",
            "WITH q AS (INSERT INTO t VALUES (1) RETURNING a) SELECT * FROM q",
            "WITH q AS (SELECT 1) DELETE FROM t",
        ] {
            assert!(!is_one_query(body), "{body}");
        }
        for (statement, takes) in [
            ("INSERT INTO t VALUES (a)", true),
            ("CREATE TABLE t AS SELECT a", true),
            ("CREATE TABLE a (a int)", false),
            ("CREATE VIEW v AS SELECT a", false),
            ("DROP TABLE a", false),
        ] {
            assert_eq!(takes_parameters(statement), takes, "{statement}");
        }
        assert!(gives_rows("INSERT INTO t VALUES (1) RETURNING a"));
        assert!(!gives_rows("INSERT INTO t VALUES (1)"));
    }
}
