//! What a tool's rename and owner dialogs send for a function, a procedure
//! or a trigger, and `REINDEX`:
//!
//! * `ALTER FUNCTION | PROCEDURE | ROUTINE f(…) RENAME TO g | OWNER TO r |
//!   SET SCHEMA public`, and its attributes and settings: `STRICT`,
//!   `IMMUTABLE`, `SECURITY DEFINER`, `SET name = value`, `RESET ALL`
//! * `ALTER TRIGGER a ON t RENAME TO b`
//! * `ALTER TABLE t ENABLE | DISABLE TRIGGER a | ALL | USER`, which was taken
//!   and did nothing
//! * `ALTER SCHEMA public RENAME TO …`, refused: there is one schema
//! * `REINDEX [(…)] TABLE | INDEX | SCHEMA | DATABASE [CONCURRENTLY] name`,
//!   which checks each index against its table's rows and rebuilds what does
//!   not agree (`rdb_index_check`'s work)
//!
//! Each writes its catalogue rows in the session's transaction, so a
//! `ROLLBACK` takes it back.

use super::*;
use crate::core::rql::functions::{self, RoutineKind};
use crate::core::rql::privileges::{self, AclRow, PrivilegeStatement};
use crate::core::rql::routine_rights;
use crate::core::rql::routine_settings;
use crate::core::rql::stored_calls::User;
use crate::core::rql::triggers::{self, name_of, words};

type Failure = (&'static str, String);

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Change {
    Rename(String),
    Owner(String),
    /// `SET SCHEMA public`: where it is already.
    Nothing,
    Attributes(Vec<Attribute>),
}

/// One of the attributes an `ALTER FUNCTION` gives, several at a time.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Attribute {
    Strict(bool),
    Volatility(char),
    Definer(bool),
    Setting(routine_settings::Change),
    /// `COST`, `ROWS`, `PARALLEL`, `LEAKPROOF`, and its value (`NOT` before
    /// the last): `functions::Planning`.
    Planning(&'static str, String),
}

/// The attributes in `text`, all there is after the routine's name.
fn attributes(kind: Option<RoutineKind>, text: &str) -> Result<Vec<Attribute>, Failure> {
    let mut out: Vec<Attribute> = Vec::new();
    let mut rest = text.trim_start();
    while !rest.is_empty() {
        if ["SET", "RESET"].iter().any(|w| crate::core::sql_scan::starts_with_keyword(rest, w)) {
            let (change, used) = routine_settings::clause(rest)?;
            out.push(Attribute::Setting(change));
            rest = rest[used..].trim_start();
            continue;
        }
        let w: Vec<&str> = rest.split_whitespace().take(5).collect();
        let is = |words: &[&str]| words.len() <= w.len() && words.iter().zip(&w).all(|(a, b)| a.eq_ignore_ascii_case(b));
        let known: [(&[&str], Attribute); 15] = [
            (&["CALLED", "ON", "NULL", "INPUT"], Attribute::Strict(false)),
            (&["RETURNS", "NULL", "ON", "NULL", "INPUT"], Attribute::Strict(true)),
            (&["STRICT"], Attribute::Strict(true)),
            (&["IMMUTABLE"], Attribute::Volatility('i')),
            (&["STABLE"], Attribute::Volatility('s')),
            (&["VOLATILE"], Attribute::Volatility('v')),
            (&["EXTERNAL", "SECURITY", "DEFINER"], Attribute::Definer(true)),
            (&["EXTERNAL", "SECURITY", "INVOKER"], Attribute::Definer(false)),
            (&["SECURITY", "DEFINER"], Attribute::Definer(true)),
            (&["SECURITY", "INVOKER"], Attribute::Definer(false)),
            (&["NOT", "LEAKPROOF"], Attribute::Planning("LEAKPROOF", "NOT".to_string())),
            (&["LEAKPROOF"], Attribute::Planning("LEAKPROOF", String::new())),
            (&["PARALLEL"], Attribute::Planning("PARALLEL", String::new())),
            (&["COST"], Attribute::Planning("COST", String::new())),
            (&["ROWS"], Attribute::Planning("ROWS", String::new())),
        ];
        let Some((words, mut attribute)) = known.into_iter().find(|(words, _)| is(words)) else {
            // (`RESTRICT` may end the statement, and says nothing.)
            if !out.is_empty() && is(&["RESTRICT"]) && w.len() == 1 {
                break;
            }
            if is(&["SUPPORT"]) {
                return Err(("0A000", "a planner support function is not supported".to_string()));
            }
            return Err(("42601", format!("syntax error at or near \"{}\"", w[0])));
        };
        let mut taken = words.len();
        if let Attribute::Planning(what @ ("PARALLEL" | "COST" | "ROWS"), given) = &mut attribute {
            let Some(value) = w.get(taken) else { return Err(("42601", "syntax error at end of input".to_string())) };
            functions::Planning::default().set(what, value)?;
            *given = value.to_string();
            taken += 1;
        }
        if kind == Some(RoutineKind::Procedure) && !matches!(attribute, Attribute::Definer(_)) {
            return Err(("42P13", "invalid attribute in procedure definition".to_string()));
        }
        let same = |a: &Attribute| match (a, &attribute) {
            (Attribute::Planning(a, _), Attribute::Planning(b, _)) => a == b,
            _ => std::mem::discriminant(a) == std::mem::discriminant(&attribute),
        };
        if out.iter().any(same) {
            return Err(("42601", "conflicting or redundant options".to_string()));
        }
        out.push(attribute);
        for _ in 0..taken {
            rest = rest[rest.find(char::is_whitespace).unwrap_or(rest.len())..].trim_start();
        }
    }
    match out.is_empty() {
        true => Err(("42601", "syntax error at end of input".to_string())),
        false => Ok(out),
    }
}

/// What follows the name of the routine, and its list of types, in `stmt`.
fn after_the_name(stmt: &str) -> &str {
    let bytes = stmt.as_bytes();
    let blank = |mut i: usize| {
        while bytes.get(i).is_some_and(u8::is_ascii_whitespace) {
            i += 1;
        }
        i
    };
    let mut at = 0;
    for _ in 0..3 {
        at = blank(at);
        while let Some(b) = bytes.get(at).filter(|b| !b.is_ascii_whitespace() && **b != b'(') {
            at = if *b == b'"' { crate::core::sql_scan::quoted_end(bytes, at, b'"') } else { at + 1 };
        }
    }
    at = blank(at);
    if bytes.get(at) == Some(&b'(') {
        at = crate::core::sql_scan::matching_close(stmt, at).map_or(stmt.len(), |close| close + 1);
    }
    stmt[at.min(stmt.len())..].trim_start()
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Statement {
    Routine {
        /// `None` for `ROUTINE`: either.
        kind: Option<RoutineKind>,
        name: String,
        /// The types it was named with.
        types: Option<Vec<String>>,
        change: Change,
    },
    RenameTrigger {
        name: String,
        table: String,
        to: String,
    },
    SwitchTriggers {
        table: String,
        /// `None` for `ALL` and `USER`.
        name: Option<String>,
        on: bool,
        if_exists: bool,
    },
    Reindex {
        what: What,
        name: Option<String>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum What {
    Table,
    Index,
    /// `SCHEMA`, `DATABASE`: every table.
    All,
}

/// `stmt` as one of this module's; `None` for any other.
pub(super) fn parse(stmt: &str) -> Option<Result<Statement, Failure>> {
    let stmt = stmt.trim().trim_end_matches(';').trim_end();
    // Every statement asks: its first word first.
    if crate::core::sql_scan::starts_with_keyword(stmt, "REINDEX") {
        return Some(parse_reindex(stmt));
    }
    if !crate::core::sql_scan::starts_with_keyword(stmt, "ALTER") {
        return None;
    }
    let object = stmt[5..].trim_start();
    if crate::core::sql_scan::starts_with_keyword(object, "TABLE") {
        return parse_switch(stmt);
    }
    if !["FUNCTION", "PROCEDURE", "ROUTINE", "TRIGGER", "SCHEMA"]
        .iter()
        .any(|w| crate::core::sql_scan::starts_with_keyword(object, w))
    {
        return None;
    }
    let w = words(stmt);
    let is = |i: usize, kw: &str| w.get(i).is_some_and(|x| x.eq_ignore_ascii_case(kw));
    let syntax = |what: &str| Some(Err(("42601", format!("syntax error in ALTER: {what}"))));
    let Some(name) = w.get(2).map(|n| name_of(n)) else {
        return syntax("expected a name");
    };
    if is(1, "SCHEMA") {
        // `OWNER TO` is the privilege statement's.
        return (is(3, "RENAME") && is(4, "TO"))
            .then(|| Err(("0A000", "a database has one schema, public, which cannot be renamed".to_string())));
    }
    if is(1, "TRIGGER") {
        if !is(3, "ON") {
            return syntax("expected ON table");
        }
        let Some(table) = w.get(4).map(|t| name_of(t)) else {
            return syntax("expected a table");
        };
        return match w.get(7) {
            Some(to) if is(5, "RENAME") && is(6, "TO") && w.len() == 8 => {
                Some(Ok(Statement::RenameTrigger { name, table, to: name_of(to) }))
            }
            _ if is(5, "RENAME") => syntax("expected RENAME TO and a name"),
            _ => Some(Err(("0A000", "ALTER TRIGGER supports only RENAME TO here".to_string()))),
        };
    }
    let kind = match w[1].to_ascii_uppercase().as_str() {
        "FUNCTION" => Some(RoutineKind::Function),
        "PROCEDURE" => Some(RoutineKind::Procedure),
        _ => None,
    };
    let mut at = 3;
    let mut types = None;
    if let Some(list) = w.get(3).filter(|g| g.starts_with('(') && g.ends_with(')')) {
        let args = &list[1..list.len() - 1];
        types = match functions::signature_types(kind, args) {
            Ok(types) => Some(types),
            Err(e) => return Some(Err(e)),
        };
        at = 4;
    }
    let last = w.len() == at + 3;
    let change = if is(at, "RENAME") && is(at + 1, "TO") && last {
        Change::Rename(name_of(&w[at + 2]))
    } else if is(at, "OWNER") && is(at + 1, "TO") && last {
        Change::Owner(name_of(&w[at + 2]))
    } else if is(at, "SET") && is(at + 1, "SCHEMA") && last {
        let schema = name_of(&w[at + 2]);
        if schema != "public" {
            return Some(Err(("3F000", format!("schema \"{schema}\" does not exist"))));
        }
        Change::Nothing
    } else if is(at, "DEPENDS") || is(at, "NO") && is(at + 1, "DEPENDS") {
        return Some(Err(("0A000", "a routine cannot depend on an extension here".to_string())));
    } else {
        match attributes(kind, after_the_name(stmt)) {
            Ok(attributes) => Change::Attributes(attributes),
            Err(e) => return Some(Err(e)),
        }
    };
    Some(Ok(Statement::Routine { kind, name, types, change }))
}

/// `ALTER TABLE [IF EXISTS] [ONLY] t ENABLE [ALWAYS] | DISABLE TRIGGER a`;
/// `None` for any other `ALTER TABLE`.
fn parse_switch(stmt: &str) -> Option<Result<Statement, Failure>> {
    if !crate::core::sql_scan::contains_ignore_ascii_case(stmt, b"trigger") {
        return None;
    }
    let w = words(stmt);
    let is = |i: usize, kw: &str| w.get(i).is_some_and(|x| x.eq_ignore_ascii_case(kw));
    let switches = |i: usize| {
        (is(i, "ENABLE") || is(i, "DISABLE")) && (is(i + 1, "TRIGGER") || (is(i, "ENABLE") && (is(i + 1, "ALWAYS") || is(i + 1, "REPLICA")) && is(i + 2, "TRIGGER")))
    };
    let mut at = 2;
    let if_exists = is(at, "IF") && is(at + 1, "EXISTS");
    at += if if_exists { 2 } else { 0 };
    at += if is(at, "ONLY") { 1 } else { 0 };
    let table = name_of(w.get(at)?);
    at += 1;
    at += if is(at, "*") { 1 } else { 0 };
    if !switches(at) {
        let later = (at + 1..w.len()).any(|i| w[i - 1] == "," && switches(i));
        return later.then(|| Err(("0A000", "ENABLE and DISABLE TRIGGER beside other actions of an ALTER TABLE are not supported: write them alone".to_string())));
    }
    if is(at + 1, "REPLICA") {
        return Some(Err(("0A000", "ENABLE REPLICA TRIGGER is not supported".to_string())));
    }
    let on = is(at, "ENABLE");
    at += if is(at + 1, "TRIGGER") { 2 } else { 3 };
    let Some(name) = w.get(at) else {
        return Some(Err(("42601", "syntax error at end of input".to_string())));
    };
    if is(at + 1, ",") {
        return Some(Err(("0A000", "ENABLE and DISABLE TRIGGER beside other actions of an ALTER TABLE are not supported: write them alone".to_string())));
    }
    if let Some(more) = w.get(at + 1) {
        return Some(Err(("42601", format!("syntax error at or near \"{more}\""))));
    }
    let name = (!is(at, "ALL") && !is(at, "USER")).then(|| name_of(name));
    Some(Ok(Statement::SwitchTriggers { table, name, on, if_exists }))
}

fn parse_reindex(stmt: &str) -> Result<Statement, Failure> {
    let syntax = |what: &str| ("42601", format!("syntax error in REINDEX: {what}"));
    let w = words(stmt);
    let mut at = 1;
    if w.get(at).is_some_and(|g| g.starts_with('(')) {
        at += 1;
    }
    let what = match w.get(at).map(|k| k.to_ascii_uppercase()).as_deref() {
        Some("TABLE") => What::Table,
        Some("INDEX") => What::Index,
        Some("SCHEMA" | "DATABASE" | "SYSTEM") => What::All,
        _ => return Err(syntax("expected TABLE, INDEX, SCHEMA or DATABASE")),
    };
    at += 1;
    if w.get(at).is_some_and(|k| k.eq_ignore_ascii_case("CONCURRENTLY")) {
        at += 1;
    }
    if w.len() > at + 1 {
        return Err(syntax("expected one name"));
    }
    let name = w.get(at).map(|n| name_of(n));
    if name.is_none() && what != What::All {
        return Err(syntax("expected a name"));
    }
    Ok(Statement::Reindex { what, name })
}

/// Runs one of this module's statements.
pub(super) async fn run<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    parsed: Result<Statement, Failure>,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let statement = match parsed {
        Ok(statement) => statement,
        Err((code, message)) => return fail_statement(state, stream, code, &message).await,
    };
    let verb = match &statement {
        Statement::Routine { kind: Some(RoutineKind::Function), .. } => "ALTER FUNCTION",
        Statement::Routine { kind: Some(RoutineKind::Procedure), .. } => "ALTER PROCEDURE",
        Statement::Routine { kind: None, .. } => "ALTER ROUTINE",
        Statement::RenameTrigger { .. } => "ALTER TRIGGER",
        Statement::SwitchTriggers { .. } => "ALTER TABLE",
        Statement::Reindex { .. } => "REINDEX",
    };
    let read_only = state.transaction.as_ref().map(|t| t.read_only).unwrap_or(state.default_read_only);
    if read_only {
        return fail_statement(state, stream, "25006", &read_only_message(verb)).await;
    }
    // A rename is several catalogue writes and one statement: all of them or
    // none, outside a block too. The row removed under the old name and not
    // yet written under the new one would be a function lost.
    let own_block = state.transaction.is_none()
        && matches!(
            &statement,
            Statement::RenameTrigger { .. } | Statement::SwitchTriggers { .. } | Statement::Routine { change: Change::Rename(_) | Change::Attributes(_), .. }
        );
    if own_block {
        open_implicit_block(database, state);
    }
    let done = match statement {
        Statement::Routine { kind, name, types, change } => {
            match Box::pin(alter_routine(database, state, kind, &name, types, change)).await {
                // An owner is given as any object's is.
                Ok(Some((relation, owner))) => {
                    let give = PrivilegeStatement::OwnerTo { relation, owner, tag: verb };
                    return privilege_statements::handle_privilege_statement(database, state, stream, Ok(give)).await;
                }
                Ok(None) => Ok(()),
                Err(e) => Err(e),
            }
        }
        Statement::RenameTrigger { name, table, to } => rename_trigger(database, state, &name, &table, &to).await,
        Statement::SwitchTriggers { table, name, on, if_exists } => switch_triggers(database, state, &table, name.as_deref(), on, if_exists).await,
        Statement::Reindex { what, name } => reindex(database, state, what, name).await,
    };
    if own_block && let Some(t) = state.transaction.take() {
        state.end_block_settings(&t);
        if done.is_err() || t.failed {
            database.block_ddl_abort(t.id).await;
            t.abort_unless_aborted(database);
            t.owner.release();
            state.advisory.end_block();
        } else if let Err((code, message)) = commit_block(database, state, t).await {
            return fail_statement(state, stream, code, &message).await;
        }
    }
    match done {
        Ok(()) => send_command_complete(stream, verb).await,
        Err((code, message)) => fail_statement(state, stream, code, &message).await,
    }
}

fn internal(e: String) -> Failure {
    (sqlstate_for(&e), e)
}

/// The code a setting was refused with, as this file carries one.
fn code_of(code: &str, message: &str) -> &'static str {
    ["42704", "0A000", "55P02", "22023", "42501", "42601", "25001"].into_iter().find(|c| *c == code).unwrap_or_else(|| sqlstate_for(message))
}

/// Whether the session's role may change what `key` names in the ACL.
pub(super) fn owns(state: &SessionState, rows: &[AclRow], key: &str) -> bool {
    state.principal.may_administer() || !state.role_rights() || privileges::owns(rows, &state.principal.name, key)
}

/// `routine` with `attributes`; whether it is to be `SECURITY DEFINER` when
/// they say so.
async fn with_attributes(
    database: &Arc<Database>,
    state: &mut SessionState,
    mut routine: functions::Routine,
    attributes: Vec<Attribute>,
) -> Result<(functions::Routine, Option<bool>), Failure> {
    let mut definer = None;
    for attribute in attributes {
        if routine.kind == RoutineKind::Procedure && !matches!(attribute, Attribute::Definer(_) | Attribute::Setting(_)) {
            return Err(("42P13", "invalid attribute in procedure definition".to_string()));
        }
        match attribute {
            Attribute::Strict(strict) => routine.strict = strict,
            Attribute::Volatility(volatility) => routine.volatility = volatility,
            Attribute::Definer(on) => definer = Some(on),
            Attribute::Setting(change) => routine_settings::change(&mut routine.settings, change),
            Attribute::Planning("ROWS", _) if !routine.returns_set => {
                return Err(("22023", "ROWS is not applicable when function does not return a set".to_string()));
            }
            Attribute::Planning(what, value) => routine.planning.set(what, &value)?,
        }
    }
    let checked = function_settings::checked(database, state, &routine.settings).await.map_err(|e| internal(e.to_string()))?;
    routine.settings = checked.map_err(|(code, message)| (code_of(&code, &message), message))?;
    // A table's declaration has the call put in, and is not run under them.
    if routine.kind == RoutineKind::Function && routine.runs_under_settings() {
        let going = state.transaction.as_ref().map(|t| database.block_drops_pending(t.id)).unwrap_or_default();
        let beside = functions::load(database, Some(&routine.name), state.current_tx()).await.map_err(internal)?;
        let users = crate::core::rql::stored_calls::users_of(database, &routine, &beside, &going);
        if let Some(user) = users.iter().find(|user| !matches!(user, User::Unused { .. })) {
            let user = user.told();
            return Err(("0A000", format!("cannot give function {} settings of its own (SET): {user} calls it", routine.name)));
        }
        if !users.is_empty() {
            let gone = super::routine_users::drop_left(database, state, &routine).await;
            gone.map_err(|e| internal(e.to_string()))?.map_err(|(code, message)| (code_of(&code, &message), message))?;
        }
    }
    Ok((routine, definer))
}

/// Renames a routine or changes its attributes, or answers its ACL key and
/// the owner to give it.
async fn alter_routine(
    database: &Arc<Database>,
    state: &mut SessionState,
    kind: Option<RoutineKind>,
    name: &str,
    types: Option<Vec<String>>,
    change: Change,
) -> Result<Option<(String, String)>, Failure> {
    let tx = state.current_tx();
    let noun = kind.map_or("routine", RoutineKind::noun);
    let named = functions::load(database, Some(name), tx).await.map_err(internal)?;
    let of = |r: &&functions::Routine| kind.is_none_or(|k| r.kind == k) && types.as_ref().is_none_or(|types| r.is_of(types));
    let mut found: Vec<functions::Routine> = named.iter().filter(of).cloned().collect();
    if found.len() > 1 {
        return Err(("42725", format!("{noun} name \"{name}\" is not unique")));
    }
    let Some(routine) = found.pop() else {
        return Err(("42883", format!("{noun} {name}({}) does not exist", types.unwrap_or_default().join(", "))));
    };
    let rows = privileges::load_shared(database, tx).await.map_err(internal)?;
    let key = |name: &str| format!("@{}:{name}", routine.kind.noun());
    let (old, own) = (key(name), routine_rights::key(&routine));
    if !owns(state, &rows, &own) {
        return Err(("42501", format!("must be owner of {} {name}", routine.kind.noun())));
    }
    let to = match change {
        Change::Nothing => return Ok(None),
        Change::Owner(owner) => {
            let apart = routine_rights::apart(database, routine.kind.noun(), name, None, tx).await.map_err(internal)?;
            return Ok(Some((if apart { own } else { old }, owner)));
        }
        Change::Rename(to) => to,
        Change::Attributes(attributes) => {
            let routine_kind = routine.kind;
            let (changed, definer) = with_attributes(database, state, routine, attributes).await?;
            functions::store(database, &changed, true, tx).await.map_err(internal)?;
            if let Some(definer) = definer {
                let apart = routine_rights::apart(database, routine_kind.noun(), name, None, tx).await.map_err(internal)?;
                let of = if apart { &own } else { &old };
                super::routine_statements::mark_definer(database, state, of, definer, tx).await.map_err(internal)?;
                routine_rights::settle(database, routine_kind.noun(), name, tx).await.map_err(internal)?;
            }
            return Ok(None);
        }
    };
    let there = functions::load(database, Some(&to), tx).await.map_err(internal)?;
    if there.iter().any(|r| r.same_types(&routine)) {
        return Err(("42723", format!("function {to}({}) already exists in schema \"public\"", routine.input_types().join(", "))));
    }
    let new = key(&to);
    // The owner, the grants and SECURITY DEFINER are kept by name, for all
    // the overloads of one: taking a name another role's function has would
    // take that role's rights for this body.
    let taken = there.iter().any(|r| r.kind == routine.kind);
    if taken && (!owns(state, &rows, &new) || privileges::is_definer(&rows, &old) != privileges::is_definer(&rows, &new)) {
        return Err(("42501", format!("must be owner of {} {to}, whose name it would share", routine.kind.noun())));
    }
    // A view keeps its query as text, and so does a policy: the call in it
    // would no longer be found.
    let calls = |sql: &str| functions::called_routines(database, sql).iter().any(|f| crate::core::rql::overloads::own_name(f) == name);
    let views = crate::core::rql::views::load_every(database, tx).await.map_err(|e| internal(e.to_string()))?;
    if let Some(view) = views.iter().find(|v| calls(&v.definition)) {
        return Err(("0A000", format!("cannot rename function {name}: view {} calls it by name", view.name)));
    }
    let policies = crate::core::rql::policies::load(database, None, tx).await.map_err(|e| internal(e.to_string()))?;
    if let Some(policy) = policies.iter().find(|p| [&p.using, &p.check].into_iter().flatten().any(|e| calls(e))) {
        return Err((
            "0A000",
            format!("cannot rename function {name}: policy {} on table {} calls it by name", policy.name, policy.table),
        ));
    }
    // And a table its declarations (`stored_calls`): those that call this
    // one of the functions of the name.
    let others = named.iter().filter(|r| r.kind == routine.kind).count() > 1;
    let going = state.transaction.as_ref().map(|t| database.block_drops_pending(t.id)).unwrap_or_default();
    let users = crate::core::rql::stored_calls::users_of(database, &routine, &named, &going);
    if let Some(user) = users.iter().find(|user| !matches!(user, User::Unused { .. })) {
        return Err(("0A000", format!("cannot rename function {name}: {} calls it by name", user.told())));
    }
    // What a dropped index left goes, or an index over a later function of
    // the old name would be made of this one's values.
    if !users.is_empty() && routine.kind == RoutineKind::Function {
        let gone = super::routine_users::drop_left(database, state, &routine).await;
        gone.map_err(|e| internal(e.to_string()))?.map_err(|(code, message)| (code_of(&code, &message), message))?;
    }
    if let Some(user) = super::routine_statements::declared_with_fewer(database, state, &routine, &there) {
        return Err(("0A000", format!("cannot rename function {name} to {to}: it would take the arguments {user} gives the {to} there is")));
    }
    if !there.is_empty() {
        let pinned = Box::pin(super::routine_users::pin(database, &to, tx)).await;
        pinned.map_err(|(code, message)| (code_of(&code, &message), message))?;
    }
    functions::remove(database, &routine, tx).await.map_err(internal)?;
    let mut renamed = functions::Routine { name: to.clone(), ..routine.clone() };
    renamed.key_beside(&there);
    functions::store(database, &renamed, false, tx).await.map_err(internal)?;
    functions::note_several(database, name, tx).await.map_err(internal)?;
    functions::note_several(database, &to, tx).await.map_err(internal)?;
    // A trigger names its function, which takes no arguments.
    if routine.arg_types.is_empty() && routine.kind == RoutineKind::Function {
        for mut trigger in triggers::users_of(database, name, tx).await {
            trigger.function = to.clone();
            triggers::store(database, &trigger, true, tx).await.map_err(internal)?;
        }
    }
    let alone = !others;
    match (alone, taken) {
        (true, false) => privileges::rename(database, &old, &new, tx).await.map_err(internal)?,
        (true, true) => {
            let filter = format!("relation = {}", crate::auth::quote(&old));
            privileges::delete_where(database, &filter, tx).await.map_err(internal)?;
        }
        // The other overloads keep the name and its rows.
        (false, false) => {
            for row in rows.iter().filter(|r| r.relation == old) {
                let row = AclRow { relation: new.clone(), ..row.clone() };
                privileges::put(database, &row, tx).await.map_err(internal)?;
            }
        }
        (false, true) => {}
    }
    routine_rights::follow(database, &rows, &routine, &renamed, tx).await.map_err(internal)?;
    // A column of `regproc` or `regprocedure` holds its oid.
    {
        use crate::core::rql::catalog_model::routine_oid;
        let pair = [(routine_oid(name, &routine.arg_types), routine_oid(&to, &routine.arg_types))];
        for ty in ["regproc", "regprocedure"] {
            crate::core::rql::reg_columns::swap(database, ty, &pair, tx).await.map_err(internal)?;
        }
    }
    Ok(None)
}

async fn rename_trigger(database: &Arc<Database>, state: &SessionState, name: &str, table: &str, to: &str) -> Result<(), Failure> {
    let tx = state.current_tx();
    // (An `INSTEAD OF` trigger is on a view.)
    if !database.has_table(table) && !matches!(crate::core::rql::views::lookup(database, table, tx).await, Ok(Some(_))) {
        return Err(("42P01", format!("relation \"{table}\" does not exist")));
    }
    let rows = privileges::load_shared(database, tx).await.map_err(internal)?;
    if !owns(state, &rows, table) {
        return Err(("42501", format!("must be owner of table {table}")));
    }
    let of_table = triggers::load(database, Some(table), tx).await.map_err(internal)?;
    let Some(trigger) = of_table.iter().find(|t| t.name == name) else {
        return Err(("42704", format!("trigger \"{name}\" for table \"{table}\" does not exist")));
    };
    if of_table.iter().any(|t| t.name == to) {
        return Err(("42710", format!("trigger \"{to}\" for relation \"{table}\" already exists")));
    }
    triggers::remove(database, trigger, tx).await.map_err(internal)?;
    let renamed = triggers::TriggerDef { name: to.to_string(), ..trigger.clone() };
    triggers::store(database, &renamed, false, tx).await.map_err(internal)
}

/// Whether the triggers of `table`, or its `name` alone, fire from here on.
async fn switch_triggers(
    database: &Arc<Database>,
    state: &SessionState,
    table: &str,
    name: Option<&str>,
    on: bool,
    if_exists: bool,
) -> Result<(), Failure> {
    let tx = state.current_tx();
    if !database.has_table(table) {
        if database.names_a_view(table) {
            let action = if on { "ENABLE" } else { "DISABLE" };
            return Err(("42809", format!("ALTER action {action} TRIGGER cannot be performed on relation \"{table}\"")));
        }
        if if_exists {
            crate::core::notice::push("NOTICE", "00000", format!("relation \"{table}\" does not exist, skipping"));
            return Ok(());
        }
        return Err(("42P01", format!("relation \"{table}\" does not exist")));
    }
    // (A temporary table is its session's, and has no triggers.)
    let rows = privileges::load_shared(database, tx).await.map_err(internal)?;
    if !state.temp_tables.iter().any(|t| t.real == table) && !owns(state, &rows, table) {
        return Err(("42501", format!("must be owner of table {table}")));
    }
    // Once those who write the table have ended, as `CREATE TRIGGER`.
    let set = [(table.to_string(), crate::core::mvcc::table_locks::TableMode::Exclusive)];
    Box::pin(database.lock_names(&set, crate::core::mvcc::owner::ensure())).await.map_err(internal)?;
    let of_table = triggers::load(database, Some(table), tx).await.map_err(internal)?;
    if let Some(name) = name
        && !of_table.iter().any(|t| t.name == name)
    {
        return Err(("42704", format!("trigger \"{name}\" for table \"{table}\" does not exist")));
    }
    for trigger in of_table.into_iter().filter(|t| t.disabled == on && name.is_none_or(|name| t.name == name)) {
        let switched = triggers::TriggerDef { disabled: !on, ..trigger };
        triggers::store(database, &switched, true, tx).await.map_err(internal)?;
    }
    Ok(())
}

/// `DROP INDEX a, b`: each as a statement of its own, all or none of them. The
/// engine's reader takes one name, and the others stayed with the client told
/// they were gone. Each is looked up first (`index_statements`), which the
/// engine does not say anything of. `false` for any other statement, and for
/// one name the engine is to be handed as it is written.
pub(super) async fn drop_indexes<S>(database: &Arc<Database>, state: &mut SessionState, stream: &mut S, stmt: &str) -> io::Result<bool>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    if !crate::core::sql_scan::starts_with_keyword(crate::core::sql_scan::after_leading_comments(stmt).trim_start(), "DROP") {
        return Ok(false);
    }
    let Some((written, if_exists)) = super::index_statements::dropped(stmt) else { return Ok(false) };
    let names = match super::index_statements::found(database, state, &written, if_exists).await {
        Ok(names) => names,
        Err((code, message)) => {
            fail_statement(state, stream, code, &message).await?;
            return Ok(true);
        }
    };
    if written.len() == 1 && names.first() == Some(&written[0].0) {
        return Ok(false);
    }
    crate::core::rql::prepared::note_rewritten();
    if names.is_empty() {
        send_command_complete(stream, "DROP INDEX").await?;
        return Ok(true);
    }
    if state.transaction.as_ref().map(|t| t.read_only).unwrap_or(state.default_read_only) {
        fail_statement(state, stream, "25006", &read_only_message("DROP INDEX")).await?;
        return Ok(true);
    }
    // Of the indexes found, not of others with the names as written.
    let stored: Vec<String> = names.iter().map(|name| crate::core::rql::views::quote_ident(name)).collect();
    if state.role_rights()
        && let Some((code, message)) =
            Box::pin(super::privilege_statements::check(database, state, &format!("DROP INDEX {}", stored.join(", ")))).await
    {
        fail_statement(state, stream, code, &message).await?;
        return Ok(true);
    }
    let words = words(stmt);
    let cascade = written.last().is_some_and(|(n, _)| n != "cascade") && words.last().is_some_and(|w| w.eq_ignore_ascii_case("CASCADE"));
    let own_block = state.transaction.is_none();
    let mut failed: Option<Failure> = None;
    if own_block && let Err(e) = super::view_statements::open_own_block(database, state).await? {
        failed = Some(internal(e));
    }
    if failed.is_none() {
        for name in &names {
            let sql = format!(
                "DROP INDEX {}{}{}",
                if if_exists { "IF EXISTS " } else { "" },
                crate::core::rql::views::quote_ident(name),
                if cascade { " CASCADE" } else { "" }
            );
            if let Err(e) = super::view_statements::run_internal_ddl(database, state, &sql).await? {
                failed = Some(internal(e));
                break;
            }
        }
    }
    if own_block
        && let Err(e) = Box::pin(super::end_own_block(database, state, failed.is_none())).await
        && failed.is_none()
    {
        failed = Some(e);
    }
    match failed {
        None => send_command_complete(stream, "DROP INDEX").await?,
        Some((code, message)) => fail_statement(state, stream, code, &message).await?,
    }
    Ok(true)
}

/// The table `index` is on: one `CREATE INDEX` made, a unique constraint's,
/// or a primary key's, which is listed as `<table>_pkey`.
pub(super) fn table_of_index(database: &Database, index: &str) -> Option<String> {
    database
        .index_owner(index)
        .or_else(|| {
            database.relation_names().into_iter().find(|table| {
                database.schema_view(table).is_some_and(|v| {
                    v.schema().unique_keys.iter().any(|k| !k.is_deleted && k.name.eq_ignore_ascii_case(index))
                })
            })
        })
        .or_else(|| index.strip_suffix("_pkey").filter(|table| database.has_table(table)).map(str::to_string))
}

async fn reindex(database: &Arc<Database>, state: &SessionState, what: What, name: Option<String>) -> Result<(), Failure> {
    use crate::core::database::index_checkpoint::CheckRefusal;
    use crate::core::index_store::audit::Outcome;
    let tx = state.current_tx();
    let rows = privileges::load_shared(database, tx).await.map_err(internal)?;
    let tables = match (what, name) {
        (What::All, _) => {
            // (Not in a block: `trigger_exec::refused_in_a_block`.)
            // PostgreSQL's takes the owner of the schema or the database,
            // and leaves out what it does not own.
            database
                .relation_names()
                .into_iter()
                .filter(|t| !crate::core::rql::catalog_views::is_internal(t) && owns(state, &rows, t))
                .collect()
        }
        (What::Table, Some(table)) => vec![table],
        (What::Index, Some(index)) => match table_of_index(database, &index) {
            Some(table) => vec![table],
            None => return Err(("42704", format!("index \"{index}\" does not exist"))),
        },
        (_, None) => return Err(("42601", "REINDEX needs a name".to_string())),
    };
    for table in tables {
        if database.has_table(&table) && !owns(state, &rows, &table) {
            return Err(("42501", format!("must be owner of table {table}")));
        }
        let report = match Box::pin(database.index_check(&table, state.transaction.as_ref().map(|t| t.id))).await {
            Ok(report) => report,
            // Dropped since the list was made.
            Err(CheckRefusal::NotFound(_)) if what == What::All => continue,
            Err(CheckRefusal::NotFound(e)) => return Err(("42P01", e)),
            Err(CheckRefusal::NotATable(e)) => return Err(("42809", e)),
            Err(CheckRefusal::Other(e)) => return Err(internal(e)),
        };
        // One not checked (a write was running) is said, not passed over.
        for part in &report.checked {
            match &part.outcome {
                Outcome::Clean(_) | Outcome::Mismatch { rebuilt: true, .. } => {}
                Outcome::Mismatch { .. } => return Err(("XX000", format!("{}: {}", part.name, part.outcome.describe()))),
                Outcome::Abandoned(_) => {
                    crate::core::notice::push("NOTICE", "00000", format!("{}: {}", part.name, part.outcome.describe()));
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Catches a form a tool sends that is not read, or read as a table's.
    #[test]
    fn the_dialogs_statements_are_read() {
        let routine = |kind, types: Option<Vec<&str>>, change| {
            let types = types.map(|types| types.into_iter().map(str::to_string).collect());
            Some(Ok(Statement::Routine { kind, name: "add_vat".into(), types, change }))
        };
        for (sql, want) in [
            (
                "ALTER FUNCTION public.add_vat(numeric, a numeric(4,2)) RENAME TO f;",
                routine(Some(RoutineKind::Function), Some(vec!["numeric", "numeric"]), Change::Rename("f".into())),
            ),
            (
                "alter function add_vat() owner to CURRENT_USER",
                routine(Some(RoutineKind::Function), Some(vec![]), Change::Owner("current_user".into())),
            ),
            ("ALTER ROUTINE add_vat SET SCHEMA public", routine(None, None, Change::Nothing)),
            (
                "ALTER TRIGGER a ON public.\"Orders\" RENAME TO \"B\"",
                Some(Ok(Statement::RenameTrigger { name: "a".into(), table: "Orders".into(), to: "B".into() })),
            ),
            ("REINDEX TABLE customers;", Some(Ok(Statement::Reindex { what: What::Table, name: Some("customers".into()) }))),
            (
                "reindex (verbose) index concurrently public.i",
                Some(Ok(Statement::Reindex { what: What::Index, name: Some("i".into()) })),
            ),
            ("REINDEX DATABASE", Some(Ok(Statement::Reindex { what: What::All, name: None }))),
            ("ALTER TABLE t RENAME TO u", None),
            ("ALTER SCHEMA public OWNER TO bob", None),
            ("SELECT 1", None),
        ] {
            assert_eq!(parse(sql), want, "{sql}");
        }
        for sql in ["ALTER SCHEMA public RENAME TO x", "ALTER FUNCTION f() COST", "REINDEX TABLE", "ALTER TRIGGER a RENAME TO b"] {
            assert!(matches!(parse(sql), Some(Err(_))), "{sql}");
        }
    }

    #[test]
    fn a_routines_attributes_are_read() {
        let set = |entry: &str| Attribute::Setting(routine_settings::Change::Set(entry.to_string()));
        for (sql, want) in [
            (
                "ALTER FUNCTION f(int, text) SECURITY DEFINER SET search_path = public, pg_temp",
                vec![Attribute::Definer(true), set("search_path=public, pg_temp")],
            ),
            (
                "alter function \"a (b\" called on null input immutable cost 5",
                vec![Attribute::Strict(false), Attribute::Volatility('i'), Attribute::Planning("COST", "5".to_string())],
            ),
            ("ALTER PROCEDURE public.p() RESET ALL", vec![Attribute::Setting(routine_settings::Change::ResetAll)]),
            ("ALTER ROUTINE f SET SCHEMA_x TO 'a' STRICT", vec![set("schema_x=a"), Attribute::Strict(true)]),
        ] {
            match parse(sql) {
                Some(Ok(Statement::Routine { change: Change::Attributes(found), .. })) => assert_eq!(found, want, "{sql}"),
                other => panic!("{sql}: {other:?}"),
            }
        }
        for (sql, code) in [
            ("ALTER FUNCTION f() STABLE VOLATILE", "42601"),
            ("ALTER FUNCTION f() OWNER TO x COST 1", "42601"),
            ("ALTER PROCEDURE f() STRICT", "42P13"),
            ("ALTER FUNCTION f()", "42601"),
        ] {
            assert!(matches!(parse(sql), Some(Err((c, _))) if c == code), "{sql}");
        }
    }
}
