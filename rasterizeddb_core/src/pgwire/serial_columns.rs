//! `ALTER TABLE … ADD COLUMN c SERIAL` and `… ADD COLUMN c int GENERATED …
//! AS IDENTITY`: the rows there are get their numbers, and the column's
//! sequence goes on after them.
//!
//! The rows are numbered by a sequence of the column's name. A `SERIAL`
//! column owns it from then on, as after `OWNED BY`. An identity column's is
//! gone again at the end: its sequence is no object of its own here
//! (`rql::sequence`), and goes on above the largest value of its column.

use super::view_statements::{run_ddl_as_caller, run_internal, run_internal_ddl};
use super::*;
use crate::core::rql::column_default::IdentityKind;
use crate::core::rql::lexer_alter::{bare_name, parse_column_type, words_of};
use crate::core::rql::views::quote_ident;
use crate::core::rql::{check, column_default, lexer_ct, sequence, sequence_catalog};
use crate::core::sql_scan::{contains_ignore_ascii_case, split_top_level, starts_with_keyword};

type Failure = (String, String);

fn refuse(code: &str, message: impl Into<String>) -> Failure {
    (code.to_string(), message.into())
}

/// A column added with numbers.
#[derive(Debug, PartialEq)]
struct Numbered {
    column: String,
    if_not_exists: bool,
    /// `smallint`, `integer` or `bigint`.
    kind: &'static str,
    /// `None` for a `SERIAL`.
    identity: Option<IdentityKind>,
    /// What an `ALTER SEQUENCE` of its sequence says, where it starts or
    /// steps another way than by one from one.
    options: Option<String>,
    /// Its constraints, as written.
    rest: String,
}

#[derive(Debug, PartialEq)]
enum Action {
    Numbered(Numbered),
    /// Any other action, as written.
    Other(String),
}

/// An `ALTER TABLE` that adds such a column.
#[derive(Debug, PartialEq)]
pub(super) struct Added {
    /// The statement up to its first action.
    head: String,
    /// The table as written.
    table: String,
    if_exists: bool,
    actions: Vec<Action>,
}

/// Where `word`, a part of `text`, ends in it.
fn end_of(text: &str, word: &str) -> usize {
    word.as_ptr() as usize - text.as_ptr() as usize + word.len()
}

/// `stmt` read, when it adds such a column; `None` for any other statement.
pub(super) fn parse(stmt: &str) -> Option<Result<Added, Failure>> {
    let sql = crate::core::sql_scan::after_leading_comments(stmt).trim();
    // Asked of every statement: only an ALTER's text is read any further.
    if !starts_with_keyword(sql, "ALTER")
        || !(contains_ignore_ascii_case(sql, b"SERIAL") || contains_ignore_ascii_case(sql, b"IDENTITY"))
    {
        return None;
    }
    let sql = sql.trim_end_matches(';').trim_end();
    let words = words_of(sql);
    let is = |at: usize, word: &str| words.get(at).is_some_and(|w| w.eq_ignore_ascii_case(word));
    if !is(1, "TABLE") {
        return None;
    }
    let mut at = 2;
    let if_exists = is(at, "IF") && is(at + 1, "EXISTS");
    if if_exists {
        at += 2;
    }
    if is(at, "ONLY") {
        at += 1;
    }
    let mut table = *words.get(at)?;
    // `t*`, and `t *`: the table with those that inherit from it.
    table = table.strip_suffix('*').filter(|t| !t.is_empty()).unwrap_or(table);
    if is(at + 1, "*") {
        at += 1;
    }
    let head = end_of(sql, words[at]);
    let name = bare_name(table);
    let mut actions = Vec::new();
    for action in split_top_level(&sql[head..], b',') {
        actions.push(match numbered(action, &name) {
            Ok(Some(column)) => Action::Numbered(column),
            Ok(None) => Action::Other(action.trim().to_string()),
            Err(e) => return Some(Err(e)),
        });
    }
    if !actions.iter().any(|a| matches!(a, Action::Numbered(_))) {
        return None;
    }
    // A constraint may name a column that is added after it.
    let constraint = |a: &Action| matches!(a, Action::Other(text) if adds_a_constraint(text));
    let (last, mut actions): (Vec<Action>, Vec<Action>) = actions.into_iter().partition(constraint);
    actions.extend(last);
    Some(Ok(Added { head: sql[..head].to_string(), table: table.to_string(), if_exists, actions }))
}

fn is_constraint_word(word: &str) -> bool {
    let word = word.split('(').next().unwrap_or(word);
    ["CONSTRAINT", "PRIMARY", "UNIQUE", "FOREIGN", "CHECK", "EXCLUDE", "NOT"].iter().any(|w| word.eq_ignore_ascii_case(w))
}

fn adds_a_constraint(action: &str) -> bool {
    let words = words_of(action);
    words.first().is_some_and(|w| w.eq_ignore_ascii_case("ADD")) && words.get(1).is_some_and(|w| is_constraint_word(w))
}

/// The column `action` adds, when it is one with numbers.
fn numbered(action: &str, table: &str) -> Result<Option<Numbered>, Failure> {
    let action = action.trim();
    let words = words_of(action);
    let is = |at: usize, word: &str| words.get(at).is_some_and(|w| w.eq_ignore_ascii_case(word));
    if !is(0, "ADD") {
        return Ok(None);
    }
    let mut at = 1;
    if is(at, "COLUMN") {
        at += 1;
    } else if words.get(at).is_some_and(|w| is_constraint_word(w)) {
        return Ok(None);
    }
    let if_not_exists = is(at, "IF") && is(at + 1, "NOT") && is(at + 2, "EXISTS");
    if if_not_exists {
        at += 3;
    }
    let Some(name) = words.get(at) else { return Ok(None) };
    let column = bare_name(name);
    let written = action[end_of(action, name)..].to_string();
    let (definition, options) = without_options(&written, &sequence::sequence_name(table, &column)).map_err(|(code, message)| refuse(code, message))?;
    let definition = definition.as_str();
    let of = || format!("for column \"{column}\" of table \"{table}\"");

    let (definition, identity) = sequence::split_identity_clause(definition).map_err(|e| refuse(sqlstate_for(&e), e))?;
    let words = words_of(&definition);
    let Some(first) = words.first() else { return Ok(None) };
    let serial = sequence::serial_type(first);
    if identity.is_none() && serial.is_none() {
        return Ok(None);
    }
    if serial.is_some() && first.contains('[') {
        return Err(refuse("0A000", "array of serial is not implemented"));
    }
    let (kind, rest) = match serial {
        Some(_) if identity.is_some() => {
            return Err(refuse("42601", format!("both default and identity specified {}", of())));
        }
        Some(kind) => (kind, &definition[end_of(&definition, first)..]),
        None => {
            let read = lexer_ct::column_type_span(&words).map_err(|e| refuse(sqlstate_for(&e), e))?;
            let Some((phrase, _, used)) = read else { return Ok(None) };
            let kind = parse_column_type(&phrase.split_whitespace().collect::<Vec<_>>());
            let kind = kind.map(|(kind, _)| kind).ok().filter(|kind| sequence::identity_type_ok(kind) && !phrase.contains('['));
            let kind = kind.ok_or_else(|| refuse("22023", "identity column type must be smallint, integer, or bigint"))?;
            (kind, words.get(used.wrapping_sub(1)).map_or("", |last| &definition[end_of(&definition, last)..]))
        }
    };
    if sequence::split_identity_clause(rest).is_ok_and(|(_, again)| again.is_some()) {
        return Err(refuse("42601", format!("multiple identity specifications {}", of())));
    }
    if column_default::split_clause(rest).1.is_some() {
        return Err(refuse(
            "42601",
            if identity.is_some() {
                format!("both default and identity specified {}", of())
            } else {
                format!("multiple default values specified {}", of())
            },
        ));
    }
    // `NULL` beside the NOT NULL such a column has; not that of `ON DELETE
    // SET NULL`, nor one in a CHECK.
    let mut plain = rest.to_string();
    while let (left, Some(_)) = check::split_clause(&plain) {
        plain = left;
    }
    let plain = words_of(&plain);
    let says_null = |(i, w): (usize, &&str)| {
        w.eq_ignore_ascii_case("NULL") && !(i > 0 && ["NOT", "SET"].iter().any(|before| plain[i - 1].eq_ignore_ascii_case(before)))
    };
    if plain.iter().enumerate().any(says_null) {
        return Err(refuse("42601", format!("conflicting NULL/NOT NULL declarations {}", of())));
    }
    let kind = match kind {
        DbType::I16 => "smallint",
        DbType::I64 => "bigint",
        _ => "integer",
    };
    let options = options.filter(|_| identity.is_some());
    Ok(Some(Numbered { column, if_not_exists, kind, identity, options, rest: rest.trim().to_string() }))
}

/// `definition`, a column's, without the parentheses after its `AS IDENTITY`
/// where they say more than a counter does, and what they say to `sequence`.
fn without_options(definition: &str, sequence: &str) -> Result<(String, Option<String>), (&'static str, String)> {
    let whole = || (definition.to_string(), None);
    let Some(after) = crate::core::rql::join::find_keyword(definition, "IDENTITY", 0).map(|at| at + "IDENTITY".len()) else { return Ok(whole()) };
    let open = after + definition[after..].len() - definition[after..].trim_start().len();
    if !definition[open..].starts_with('(') {
        return Ok(whole());
    }
    let Some(close) = crate::core::sql_scan::matching_close(definition, open) else { return Ok(whole()) };
    let Some(sql) = super::alter_forms::counted_by(sequence, &definition[open..=close])? else { return Ok(whole()) };
    let head = format!("ALTER SEQUENCE {} ", quote_ident(sequence));
    let options = sql.strip_prefix(&head).unwrap_or_default().to_string();
    Ok((format!("{} {}", &definition[..after], &definition[close + 1..]), Some(options)))
}

/// Whether other nodes make the statement's change by running it again, each
/// over its own rows in their own order.
fn is_repeated(database: &Database) -> bool {
    #[cfg(feature = "sharding_raft")]
    let logged = crate::core::shard::capture::active();
    #[cfg(not(feature = "sharding_raft"))]
    let logged = false;
    logged || database.replication.is_active()
}

/// Runs `added`, the client's `stmt`: all of it or nothing.
pub(super) async fn handle<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    stmt: &str,
    added: Result<Added, Failure>,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    // The table is its owner's to alter: asked of the statement as written,
    // for what it is made of is run as the engine's own.
    if let Some((code, message)) = Box::pin(privilege_statements::rewritten_ddl_refusal(database, state, stmt)).await {
        return fail_statement(state, stream, code, &message).await;
    }
    if let Some((code, message)) = Box::pin(policy_paths::called_refusal(database, state, stmt)).await {
        return fail_statement(state, stream, code, &message).await;
    }
    let added = match added {
        Ok(added) => added,
        Err((code, message)) => return fail_statement(state, stream, &code, &message).await,
    };
    if state.transaction.as_ref().map(|t| t.read_only).unwrap_or(state.default_read_only) {
        return fail_statement(state, stream, "25006", &read_only_message("ALTER TABLE")).await;
    }
    let own_block = state.transaction.is_none();
    if own_block && let Err(e) = view_statements::open_own_block(database, state).await? {
        return fail_statement(state, stream, sqlstate_for(&e), &e).await;
    }
    let mut made = Vec::new();
    let mut ran = Box::pin(run(database, state, &added, &mut made)).await?;
    if own_block {
        let ended = end_own_block(database, state, ran.is_ok()).await;
        ran = ran.and(ended.map_err(|(code, message)| refuse(code, message)));
    }
    // The numbering sequences are in memory too, where no rollback reaches.
    if ran.is_err() {
        for name in &made {
            sequence::forget_explicit(database.id, name);
        }
    }
    match ran {
        Ok(()) => send_command_complete(stream, "ALTER TABLE").await,
        Err((code, message)) => fail_statement(state, stream, &code, &message).await,
    }
}

/// `added` in the block that is open. `made` gets the names of the sequences
/// it makes.
async fn run(
    database: &Arc<Database>,
    state: &mut SessionState,
    added: &Added,
    made: &mut Vec<String>,
) -> io::Result<Result<(), Failure>> {
    let engine = |e: String| refuse(sqlstate_for(&e), e);
    let written = bare_name(&added.table);
    let temporary = if state.names_resolved { None } else { state.temp_tables.iter().find(|t| t.name.eq_ignore_ascii_case(&written)) };
    let named = temporary.map_or_else(|| written.clone(), |t| t.real.clone());
    let Some(table) = database.resolve_key(&named) else {
        let is_view = database.views.contains(&named);
        // (Any other kind of relation is refused as an ALTER of it is.)
        if is_view {
            return Ok(Err(refuse("42809", format!("ALTER action ADD COLUMN cannot be performed on relation \"{written}\""))));
        }
        if added.if_exists {
            crate::core::notice::push("NOTICE", "00000", format!("relation \"{written}\" does not exist, skipping"));
            return Ok(Ok(()));
        }
        return Ok(Err(refuse("42P01", format!("relation \"{written}\" does not exist"))));
    };
    let tx = state.current_tx();
    if let Some(tx) = tx
        && database.has_table(crate::core::rql::declared_partitions::PART_TABLE)
    {
        match crate::core::rql::declared_partitions::partition_of(database, &table, tx).await {
            Ok(None) => {}
            Ok(Some(_)) => return Ok(Err(refuse("42809", "cannot add column to a partition"))),
            Err(e) => return Ok(Err(engine(e))),
        }
    }
    // Nobody writes a row between the look at the rows and the end.
    if let Err(e) = run_internal(database, state, &format!("LOCK TABLE {} IN ACCESS EXCLUSIVE MODE", added.table)).await? {
        return Ok(Err(engine(e)));
    }
    let has_column = |column: &str| {
        database
            .schema_view(&table)
            .is_some_and(|view| view.schema().fields.iter().any(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(column)))
    };
    // (A temporary table is this node's alone.)
    let repeated = is_repeated(database) && !table.starts_with(crate::core::rql::cte::TEMP_TABLE_PREFIX);
    if repeated && added.actions.iter().any(|a| matches!(a, Action::Numbered(n) if !(n.if_not_exists && has_column(&n.column)))) {
        // One snapshot for the block may be older than a row there is.
        let unseen = state.transaction.as_ref().is_some_and(|t| t.level.pins_snapshot())
            && match Box::pin(crate::core::rql::executor::repeated::table_has_rows(database, &table, tx.unwrap_or(crate::core::mvcc::transaction::FROZEN_TX))).await {
                Ok(there) => there,
                Err(e) => return Ok(Err(engine(e))),
            };
        match run_internal(database, state, &format!("SELECT 1 FROM {} LIMIT 1", added.table)).await? {
            Ok(tag) if tag == "SELECT 0" && !unseen => {}
            Ok(_) => {
                return Ok(Err(refuse(
                    "0A000",
                    format!(
                        "adding a serial or identity column to \"{written}\" is not supported while the table has rows and is \
                         replicated: every node would number them in an order of its own. Add an integer column, fill it with an \
                         UPDATE, then ALTER COLUMN … SET NOT NULL and ADD GENERATED BY DEFAULT AS IDENTITY"
                    ),
                )));
            }
            Err(e) => return Ok(Err(engine(e))),
        }
    }
    for action in &added.actions {
        let column = match action {
            Action::Numbered(column) => column,
            Action::Other(text) => {
                // The client's own: held to what an `ALTER TABLE` of it alone
                // is, the views that read a dropped column among it.
                if let Err(e) = run_ddl_as_caller(database, state, &format!("{} {text}", added.head)).await? {
                    return Ok(Err(super::trigger_exec::failed(state, e)));
                }
                continue;
            }
        };
        if has_column(&column.column) {
            let there = format!("column \"{}\" of relation \"{written}\" already exists", column.column);
            if !column.if_not_exists {
                return Ok(Err(refuse("42701", there)));
            }
            crate::core::notice::push("NOTICE", "42701", format!("{there}, skipping"));
            continue;
        }
        if let Err(e) = add(database, state, added, &table, column, repeated, made).await? {
            return Ok(Err(e));
        }
    }
    Ok(Ok(()))
}

/// Adds one column to `table`, its name in the catalogue.
async fn add(
    database: &Arc<Database>,
    state: &mut SessionState,
    added: &Added,
    table: &str,
    column: &Numbered,
    repeated: bool,
    made: &mut Vec<String>,
) -> io::Result<Result<(), Failure>> {
    let base = sequence::sequence_name(table, &column.column);
    let mut name = base.clone();
    let tx = state.current_tx();
    let mut tries = 0u32;
    while sequence_statements::relation_taken(database, &name, tx).await
        || sequence_catalog::implicit_sequences(database).iter().any(|(taken, _, _)| *taken == name)
    {
        if column.identity.is_none() {
            // The next free name, as PostgreSQL takes: one that is there is
            // somebody's.
            tries += 1;
            name = format!("{base}{tries}");
            continue;
        }
        return Ok(Err(refuse(
            "0A000",
            format!(
                "the sequence of column \"{}\" is named \"{name}\" here, and a relation of that name already exists: drop or rename \
                 it, or give the column another name",
                column.column
            ),
        )));
    }
    // On a table spread over shards each counts in its own values, as for such
    // a column made with the table: from 1 on every shard, two of them would
    // give out the same.
    let mut range = String::new();
    if database.partitioned_table(table).is_some() && !database.held_whole() {
        let kind = match column.kind {
            "smallint" => DbType::I16,
            "bigint" => DbType::I64,
            _ => DbType::I32,
        };
        match sequence::shard_serial_range(&kind) {
            Ok(None) => {}
            Ok(Some((first, last))) => range = format!(" MINVALUE {first} MAXVALUE {last}"),
            Err(e) => return Ok(Err(refuse(sqlstate_for(&e), e))),
        }
    }
    if !range.is_empty() && column.options.is_some() {
        return Ok(Err(refuse(
            "0A000",
            "options of an identity column's sequence are not supported on a table spread over shards: each counts in a range of its own",
        )));
    }
    if let Some(options) = &column.options {
        range = format!(" AS {} {}", column.kind, options.strip_suffix("RESTART").unwrap_or(options));
    }
    // What an earlier column of the name counted.
    sequence::forget_in(database.id, std::slice::from_ref(&name), tx.map(|tx| database.transactions.top_level(tx)));
    let quoted = quote_ident(&column.column);
    let alter = |action: String| format!("{} {action}", added.head);
    let rest = if column.rest.is_empty() { String::new() } else { format!(" {}", column.rest) };
    let add_plain = alter(format!("ADD COLUMN {quoted} {} NOT NULL{rest}", column.kind));
    let add_filled = alter(format!("ADD COLUMN {quoted} {} NOT NULL DEFAULT nextval('{}'){rest}", column.kind, name.replace('\'', "''")));
    let make = format!("CREATE SEQUENCE {}{range}", quote_ident(&name));
    let own = column.identity.map(|kind| {
        let kind = if kind == IdentityKind::Always { "ALWAYS" } else { "BY DEFAULT" };
        alter(format!("ALTER COLUMN {quoted} ADD GENERATED {kind} AS IDENTITY"))
    });
    // An empty table of several nodes: nothing to number, and the statements
    // each node runs again say all there is.
    if repeated && let Some(own) = &own {
        let counted = column.options.as_ref().map(|options| format!("ALTER SEQUENCE {} {options}", quote_ident(&name)));
        for sql in [&add_plain, own].into_iter().chain(&counted) {
            if let Err(e) = run_internal_ddl(database, state, sql).await? {
                return Ok(Err(refuse(sqlstate_for(&e), e)));
            }
        }
        return Ok(Ok(()));
    }
    if let Err(e) = run_internal_ddl(database, state, &make).await? {
        return Ok(Err(refuse(sqlstate_for(&e), e)));
    }
    // Only once it is this statement's: where another session made one of the
    // name just before, the counter in memory is that one's.
    made.push(name.clone());
    // It is a new one: what was granted on an earlier one of the name is not
    // granted on it.
    if let Err(e) = Box::pin(crate::core::rql::privileges::forget_relation(database, &name, tx)).await {
        return Ok(Err(refuse(sqlstate_for(&e), e)));
    }
    if let Err(e) = run_internal_ddl(database, state, &add_filled).await? {
        return Ok(Err(refuse(sqlstate_for(&e), e)));
    }
    let Some(own) = own else {
        // The column's own: `TRUNCATE … RESTART IDENTITY` restarts it, and it
        // goes with the column and the table.
        let owned_by = format!("{table}.{}", column.column);
        if let Err(e) = Box::pin(sequence_catalog::set_owned_by(database, &name, &owned_by, tx)).await {
            return Ok(Err(refuse(sqlstate_for(&e), e)));
        }
        // A sequence with no owner is nobody's to call.
        Box::pin(privilege_statements::own_with_table(database, state, &name, table)).await;
        return Ok(Ok(()));
    };
    if let Err(e) = run_internal_ddl(database, state, &alter(format!("ALTER COLUMN {quoted} DROP DEFAULT"))).await? {
        return Ok(Err(refuse(sqlstate_for(&e), e)));
    }
    let last = sequence::explicit(database.id, &name).filter(|s| s.called.load(std::sync::atomic::Ordering::SeqCst));
    let last = last.map(|s| s.last.load(std::sync::atomic::Ordering::SeqCst));
    // The rows have their numbers. Without the sequence the column counts
    // above the largest value there is.
    if let Err(e) = sequence_catalog::remove(database, &name, tx).await {
        return Ok(Err(refuse(sqlstate_for(&e), e)));
    }
    let owner = format!("relation = {}", crate::auth::quote(&name));
    if let Err(e) = crate::core::rql::privileges::delete_where(database, &owner, tx).await {
        return Ok(Err(refuse(sqlstate_for(&e), e)));
    }
    sequence::forget_explicit(database.id, &name);
    sequence::forget_in(database.id, std::slice::from_ref(&name), tx.map(|tx| database.transactions.top_level(tx)));
    if let Err(e) = run_internal_ddl(database, state, &own).await? {
        return Ok(Err(refuse(sqlstate_for(&e), e)));
    }
    if let Some(options) = &column.options {
        if let Err(e) = run_internal_ddl(database, state, &format!("ALTER SEQUENCE {} {options}", quote_ident(&name))).await? {
            return Ok(Err(refuse(sqlstate_for(&e), e)));
        }
        if let Some(last) = last {
            let sql = format!("SELECT pg_catalog.setval('{}', {last}, true)", quote_ident(&name).replace('\'', "''"));
            if let Err(e) = run_internal(database, state, &sql).await? {
                return Ok(Err(refuse(sqlstate_for(&e), e)));
            }
        }
    }
    Ok(Ok(()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn actions(sql: &str) -> Vec<Action> {
        parse(sql).expect(sql).expect(sql).actions
    }

    #[test]
    fn a_column_with_numbers_is_read() {
        let column = |column: &str, kind, identity, rest: &str| {
            Action::Numbered(Numbered { column: column.into(), if_not_exists: false, kind, identity, options: None, rest: rest.into() })
        };
        for (sql, expected) in [
            ("alter TABLE s add COLUMN id serial PRIMARY key", vec![column("id", "integer", None, "PRIMARY key")]),
            (
                "ALTER TABLE t ADD c bigint GENERATED BY DEFAULT AS IDENTITY UNIQUE",
                vec![column("c", "bigint", Some(IdentityKind::ByDefault), "UNIQUE")],
            ),
            (
                "ALTER TABLE ONLY public.\"T a\" ADD \"C d\" smallint NOT NULL GENERATED ALWAYS AS IDENTITY (START WITH 1);",
                vec![column("C d", "smallint", Some(IdentityKind::Always), "NOT NULL")],
            ),
            (
                "ALTER TABLE t ADD CONSTRAINT k UNIQUE (a, b), ADD a serial, DROP COLUMN x, ADD b text DEFAULT 'serial, identity'",
                vec![
                    column("a", "integer", None, ""),
                    Action::Other("DROP COLUMN x".into()),
                    Action::Other("ADD b text DEFAULT 'serial, identity'".into()),
                    Action::Other("ADD CONSTRAINT k UNIQUE (a, b)".into()),
                ],
            ),
            (
                "ALTER TABLE t ADD c serial REFERENCES u ON DELETE SET NULL CHECK (c IS NOT NULL OR NULL)",
                vec![column("c", "integer", None, "REFERENCES u ON DELETE SET NULL CHECK (c IS NOT NULL OR NULL)")],
            ),
        ] {
            assert_eq!(actions(sql), expected, "{sql}");
        }
        for sql in [
            "ALTER TABLE t ADD COLUMN n bigint",
            "ALTER TABLE t ADD COLUMN n int GENERATED ALWAYS AS (a + 1) STORED, ADD serial text",
            "ALTER TABLE t ALTER COLUMN n ADD GENERATED ALWAYS AS IDENTITY",
            "ALTER SEQUENCE serial RENAME TO identity",
            "ALTER TABLE serial RENAME TO identity",
        ] {
            assert_eq!(parse(sql), None, "{sql}");
        }
        // PostgreSQL 18.7's words.
        for (sql, code, said) in [
            ("ALTER TABLE t ADD z text GENERATED ALWAYS AS IDENTITY", "22023", "identity column type must be smallint, integer, or bigint"),
            ("ALTER TABLE t ADD z int GENERATED ALWAYS AS IDENTITY DEFAULT 5", "42601", "both default and identity specified for column \"z\" of table \"t\""),
            ("ALTER TABLE t ADD z serial DEFAULT 5", "42601", "multiple default values specified for column \"z\" of table \"t\""),
            ("ALTER TABLE t ADD z serial NULL", "42601", "conflicting NULL/NOT NULL declarations for column \"z\" of table \"t\""),
            ("ALTER TABLE t ADD z serial[]", "0A000", "array of serial is not implemented"),
        ] {
            assert_eq!(parse(sql), Some(Err(refuse(code, said))), "{sql}");
        }
        // A start of its own is kept by its sequence.
        let started = actions("ALTER TABLE t ADD z int GENERATED ALWAYS AS IDENTITY (START WITH 100)");
        assert!(matches!(&started[..], [Action::Numbered(Numbered { options: Some(said), .. })] if said.starts_with("START WITH 100") && said.ends_with("RESTART")), "{started:?}");
    }
}
