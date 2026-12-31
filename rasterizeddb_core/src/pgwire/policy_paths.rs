//! What a statement that runs others for a client asks before it does: row
//! security held where it can be (`MERGE`), and the statement refused where it
//! cannot (`COPY FROM`); a routine body's table DDL; and the owner a
//! `SECURITY DEFINER` body runs as.

use super::*;
use crate::core::rql::{functions, policies, privileges, read_as, view_marks::Who, views};

type Refusal = (&'static str, String);

/// Whether what runs now is held to a role that row security may hold: not a
/// superuser's, and not the engine's own text.
pub(super) fn held_role(state: &SessionState) -> bool {
    !state.principal.may_administer() && state.role_rights()
}

/// `message` as a 0A000 when the session's role is held to the policies of a
/// table one of `reads` names, through a view or an inlined function too.
/// What a view reads is its owner's to read, whoever the session is. Each of `reads` is only read for its relations, never run.
pub(super) async fn held_refusal(database: &Arc<Database>, state: &SessionState, reads: &[String], message: &str) -> Option<Refusal> {
    let superuser = !held_role(state);
    if superuser && !views::has_any(database) && !functions::has_functions(database) {
        return None;
    }
    let tx = state.current_tx();
    let rows = match privileges::load_settled(database, tx).await {
        Ok(rows) => rows,
        Err(e) => return Some(crate::core::rql::privileges::unreadable("privilege", &e.to_string())),
    };
    if !rows.iter().any(|r| r.privilege == policies::RLS) {
        return None;
    }
    let actor = policies::Actor { role: &state.principal.name, superuser };
    let marks = crate::core::rql::view_marks::Marks::new(database);
    for read in reads {
        if superuser && !views::may_name_a_view(database, read).await && !calls_a_routine(database, read).await {
            continue;
        }
        let mut text = read.clone();
        let mut grown = false;
        // A body that cannot be put in is run instead, and held as it runs.
        // What a `SECURITY DEFINER` one reads is its owner's to read, and that
        // role's policies hold it, also where none holds the session's.
        if let Ok(Some(inlined)) = super::inline_as_owners(database, state, &text, &marks).await {
            text = inlined;
            grown = true;
        }
        text = crate::core::sql_scan::spaced_identifiers(&text).unwrap_or(text);
        match views::expand(database, &text, tx, views::ExpandOptions { marks: Some(&marks), ..Default::default() }).await {
            Ok(None) => {}
            Ok(Some(expanded)) => {
                grown = true;
                text = match super::inline_as_owners(database, state, &expanded, &marks).await {
                    Ok(Some(inlined)) => inlined,
                    _ => expanded,
                };
            }
            Err(refusal) => return Some(refusal),
        }
        // A body names its tables as it is run: after the rewrites every
        // statement's text gets.
        let rewritten = rewrite_statement_text(database, &text).map(std::borrow::Cow::into_owned);
        text = match rewritten {
            Ok(rewritten) => rewritten,
            Err(refusal) if grown => return Some(refusal),
            Err(_) => {
                let kept = crate::core::sql_scan::spaced_identifiers(&text).unwrap_or(text);
                crate::core::sql_scan::statement_shorthands(&kept).into_owned()
            }
        };
        match policies::context(database, &text, &actor, tx).await {
            Ok(None) => {}
            Ok(Some(_)) => return Some(("0A000", message.to_string())),
            Err(refusal) => return Some(refusal),
        }
    }
    None
}

/// The policies a load into a table began under. It writes its rows past
/// them, which it may because none held its role then. It has the table's lock
/// from before it asked, so a statement that changes them waits for its end;
/// what no lock keeps (a role's BYPASSRLS taken from it) is asked again.
pub(super) struct Unheld {
    role: String,
    probe: String,
    refusal: String,
    /// The generation of the permission rows it was last asked of.
    seen: std::sync::atomic::AtomicU64,
}

impl Unheld {
    /// `Err` with `message` where a policy of `table` holds the session's
    /// role, as [`held_refusal`]; `None` where none can.
    pub(super) async fn begin(database: &Arc<Database>, state: &SessionState, table: &str, message: &str) -> Result<Option<Unheld>, Refusal> {
        let wanted = [(table.to_string(), crate::core::mvcc::table_locks::TableMode::RowExclusive)];
        if held_role(state)
            && let Err(e) = Box::pin(database.lock_names(&wanted, crate::core::mvcc::owner::ensure())).await
        {
            return Err((sqlstate_for(&e), e));
        }
        // Before the rows are read: a change after that is seen by the next
        // look.
        let seen = privileges::settled_generation(database);
        let probe = format!("INSERT INTO {} DEFAULT VALUES", views::quote_ident(table));
        if let Some(refusal) = held_refusal(database, state, std::slice::from_ref(&probe), message).await {
            return Err(refusal);
        }
        if !held_role(state) {
            return Ok(None);
        }
        let refusal = format!("row-level security came to hold this role on \"{table}\" while its rows were written; none is kept");
        let unheld = Unheld { role: state.principal.name.clone(), probe, refusal, seen: seen.into() };
        Ok(match unheld.holds(database).await? {
            false => Some(unheld),
            // Committed, and not so for this transaction, which has turned
            // it off itself; or it was committed this moment.
            true if privileges::settled_generation(database) == seen => None,
            true => return Err(("0A000", message.to_string())),
        })
    }

    /// Whether what is committed now holds the role, whatever the
    /// transaction's snapshot sees.
    async fn holds(&self, database: &Arc<Database>) -> Result<bool, Refusal> {
        let actor = policies::Actor { role: &self.role, superuser: false };
        Ok(policies::context(database, &self.probe, &actor, None).await?.is_some())
    }

    /// Asked before rows are written, and once more after the last: those
    /// written before a policy was there may stay.
    pub(super) async fn still(&self, database: &Arc<Database>) -> Result<(), Refusal> {
        use std::sync::atomic::Ordering;
        let now = privileges::settled_generation(database);
        if self.seen.load(Ordering::Relaxed) == now {
            return Ok(());
        }
        if self.holds(database).await? {
            return Err(("0A000", self.refusal.clone()));
        }
        self.seen.store(now, Ordering::Relaxed);
        Ok(())
    }
}

/// Whether `stmt` works out what a table or an index keeps: an `ALTER TABLE …
/// USING f(a)`, or an index, which may be over `f(a)`.
pub(super) fn works_out_values(database: &Database, stmt: &str) -> bool {
    use crate::core::sql_scan::starts_with_keyword;
    let sql = crate::core::sql_scan::after_leading_comments(stmt).trim_start();
    if starts_with_keyword(sql, "ALTER") {
        return functions::has_functions(database)
            && crate::core::rql::join::find_keyword(sql, "USING", 0).is_some()
            && matches!(views::table_ddl(sql), Some(views::TableDdl::Alter { .. }));
    }
    starts_with_keyword(sql, "CREATE")
        && functions::has_functions(database)
        && sql.split_whitespace().skip(1).find(|word| !word.eq_ignore_ascii_case("UNIQUE")).is_some_and(|word| word.eq_ignore_ascii_case("INDEX"))
}

/// The refusal of `stmt`, one that [`works_out_values`], when a function in it
/// reads what the role it runs as may not, or a table whose policies hold that
/// role: the engine's own scan works the values out, and no policy is put in
/// it. Asked of a partitioned table's too, before its partitions are changed
/// one by one.
pub(super) async fn kept_values_refusal(database: &Arc<Database>, state: &SessionState, stmt: &str) -> Option<Refusal> {
    if !state.role_rights() || state.system_catalog || state.system_statement || !calls_a_routine(database, stmt).await {
        return None;
    }
    // Whose the table is comes first: nothing is said of the function to who
    // may not alter it.
    if let Some(refusal) = privilege_statements::check(database, state, stmt).await {
        return Some(refusal);
    }
    let tx = state.current_tx();
    let marks = crate::core::rql::view_marks::Marks::new(database);
    let role = &state.principal.name;
    let reader = read_as::Reader { who: Who { role: role.clone(), superuser: !held_role(state) }, apart: false };
    let read = std::sync::atomic::AtomicUsize::new(0);
    // A view its function reads is held to its own owner's policies, for a
    // superuser too: marked for every reader.
    let writers = state.writers();
    let bodies = read_as::Bodies {
        marks: &marks,
        reader: &reader,
        callers: true,
        ask: read_as::Ask::Each,
        temporaries: read_as::Temporaries::Unseen,
        within: &[],
        read: &read,
        writers: &writers,
        asked: None,
    };
    let asked = held_role(state).then_some(role.as_str());
    match functions::inline_calls_as(database, stmt, tx, asked, &bodies).await {
        Ok(put_in) => {
            if let Some(refusal) = put_in.and_then(|text| privileges::bodies_refusal(stmt, &text)) {
                return Some(refusal);
            }
        }
        // Said better where the index is made, which cannot be either.
        Err(("0A000", message)) if message.starts_with("PL/pgSQL function ") && crate::core::rql::stored_calls::is_declaration(stmt) => {
            return None;
        }
        Err(refusal) => return Some(refusal),
    }
    // One of several of a name is left a call there, and told by the types of
    // the table's columns later on: each that it may be is asked here.
    if asked.is_some() && crate::core::rql::stored_calls::is_declaration(stmt) {
        for routine in functions::functions_called(database, stmt, tx).await.unwrap_or_default() {
            match functions::load(database, Some(&routine.name), tx).await {
                Ok(found) if crate::core::rql::overloads::told_by_type(&found) => {}
                _ => continue,
            }
            if crate::core::rql::overloads::takes_any_type(&routine) {
                if let Some(refusal) = privileges::bodies_refusal("", &routine.body) {
                    return Some(refusal);
                }
                continue;
            }
            let given: Vec<String> = routine.arg_types.iter().map(|ty| format!("CAST(NULL AS {ty})")).collect();
            let name = crate::core::rql::views::quote_ident(&crate::core::rql::overloads::alone(&routine));
            let call = format!("SELECT {name}({})", given.join(", "));
            match functions::inline_calls_as(database, &call, tx, asked, &bodies).await {
                Ok(put_in) => {
                    if let Some(refusal) = put_in.and_then(|text| privileges::bodies_refusal(&call, &text)) {
                        return Some(refusal);
                    }
                }
                Err(refusal) if refusal.0 == "42501" => return Some(refusal),
                Err(_) => {}
            }
        }
    }
    let reads = marks.reads();
    if reads.is_empty() {
        return None;
    }
    let rows = match privileges::load_shared(database, tx).await {
        Ok(rows) => rows,
        Err(e) => return Some(privileges::unreadable("privilege", &e.to_string())),
    };
    for read in &reads {
        let table = std::collections::HashSet::from([read.relation.clone()]);
        match policies::held_among(database, &rows, table, &[&read.owner], tx).await {
            Ok(held) if held.is_empty() => {}
            Ok(_) => {
                return Some((
                    "0A000",
                    format!(
                        "a value kept in a table or an index cannot be worked out by a function that reads table \"{}\", which has \
                         row-level security for role \"{}\": set the values with an UPDATE",
                        read.relation, read.owner.role
                    ),
                ));
            }
            Err(e) => return Some(("XX000", e)),
        }
    }
    None
}

/// `stmt` with its `WITH` items that have the name of a relation by another
/// ([`policies::items_apart`]), for a role that is asked for its rights;
/// `None` for a text that is kept (a view's), which its readers see.
pub(super) fn items_apart(database: &Database, state: &SessionState, stmt: &str) -> Option<String> {
    use crate::core::sql_scan::{after_leading_comments, contains_ignore_ascii_case, starts_with_keyword};
    if state.principal.may_administer() || !contains_ignore_ascii_case(stmt, b"WITH") {
        return None;
    }
    let head = after_leading_comments(stmt).trim_start();
    let runs = head.starts_with('(')
        || ["SELECT", "WITH", "INSERT", "UPDATE", "DELETE", "MERGE", "VALUES", "COPY", "EXPLAIN"].iter().any(|verb| starts_with_keyword(head, verb))
        || matches!(views::table_ddl(head), Some(views::TableDdl::Create { .. }));
    if !runs {
        return None;
    }
    policies::items_apart(stmt, &|name| database.has_table(name) || database.names_a_view(name))
}

/// The policies of `table` for `command` (their `USING`) as a condition on
/// one row of it ([`policies::row_condition`]); `None` when none holds the
/// session's role.
pub(super) async fn row_condition(
    database: &Arc<Database>,
    state: &SessionState,
    table: &str,
    command: &str,
) -> Result<Option<policies::Applied>, Refusal> {
    if !held_role(state) {
        return Ok(None);
    }
    let actor = policies::Actor { role: &state.principal.name, superuser: false };
    let read = format!("SELECT 1 FROM {}", views::quote_ident(table));
    let Some(context) = policies::context(database, &read, &actor, state.current_tx()).await? else { return Ok(None) };
    policies::row_condition(&context, table, &actor, &|pred: &str| with_session_values(database, state, context.rights(), pred), command)
}

/// The session as the rows of a table are read for its policies, put back
/// when this is dropped, also when the statement is given up.
struct ForPolicies<'a> {
    state: &'a mut SessionState,
    hidden: super::HiddenTemporaries,
    reads: std::collections::HashSet<String>,
    internal: bool,
}

impl Drop for ForPolicies<'_> {
    fn drop(&mut self) {
        super::put_temporaries_back(self.state, std::mem::take(&mut self.hidden));
        self.state.policy_reads = std::mem::take(&mut self.reads);
        self.state.partition_internal = self.internal;
    }
}

/// `None` where `condition`, made by [`row_condition`], is true of the row
/// `row` of `table`; else the policy that refuses it, if a refusal names it.
pub(super) async fn row_meets(
    database: &Arc<Database>,
    state: &mut SessionState,
    table: &str,
    fields: &[crate::core::row::schema::SchemaField],
    row: &trigger_exec::Values,
    condition: &policies::Applied,
) -> io::Result<Result<Option<Option<String>>, trigger_exec::Failure>> {
    let Some(text) = &condition.text else { return Ok(Ok(None)) };
    // What the policies read was asked for as they were read.
    let held = ForPolicies {
        hidden: take_temporaries(state, &condition.names),
        reads: std::mem::replace(&mut state.policy_reads, condition.reads.clone()),
        internal: std::mem::replace(&mut state.partition_internal, true),
        state,
    };
    let passes = Box::pin(trigger_exec::row_passes(database, &mut *held.state, table, fields, row, text, None, false)).await;
    let refused = match &passes {
        Ok(Ok(false)) => {
            let steps = &condition.steps;
            Some(Box::pin(trigger_exec::refused_by(database, &mut *held.state, table, fields, row, steps, None, false)).await?)
        }
        _ => None,
    };
    drop(held);
    Ok(passes?.map(|_| refused))
}

/// The session while a locking read of its own rows only reads: `MERGE`
/// locks each row it matches, and asks the `UPDATE` and `DELETE` policies of
/// those it writes, which PostgreSQL refuses and does not leave out.
pub(super) struct LocksRead<'a> {
    pub(super) state: &'a mut SessionState,
    was: bool,
}

impl<'a> LocksRead<'a> {
    pub(super) fn when(state: &'a mut SessionState, held: bool) -> LocksRead<'a> {
        let was = std::mem::replace(&mut state.locks_read, held);
        LocksRead { state, was }
    }
}

impl Drop for LocksRead<'_> {
    fn drop(&mut self) {
        self.state.locks_read = self.was;
    }
}

/// Whether the expression `expr` holds a query of its own.
pub(super) fn holds_a_query(expr: &str) -> bool {
    use crate::core::rql::lock_set;
    lock_set::tokens_spanned(expr).0.iter().any(|t| ["SELECT", "TABLE", "WITH"].iter().any(|w| lock_set::is_kw(t, w)))
}

/// Whether `text` calls a `CREATE FUNCTION` function (the names are read
/// first, when nothing has yet).
pub(super) async fn calls_a_routine(database: &Arc<Database>, text: &str) -> bool {
    functions::may_call_a_routine(database, text).await && !functions::called_routines(database, text).is_empty()
}

/// Whether the owner of `relation` is a role held on what `read` reads
/// ([`role_is_held`]): for work the engine does for that owner as a
/// superuser. Nothing is asked in a database without row security.
#[cfg_attr(not(feature = "columnar"), allow(dead_code))]
pub(super) async fn owner_is_held(database: &Arc<Database>, relation: &str, read: &str) -> Result<bool, Refusal> {
    let rows = privileges::load_shared(database, None)
        .await
        .map_err(|e| crate::core::rql::privileges::unreadable("privilege", &e.to_string()))?;
    if !rows.iter().any(|r| r.privilege == policies::RLS) {
        return Ok(false);
    }
    let Some(owner) = privileges::owner_of(&rows, relation) else { return Ok(false) };
    if crate::auth::is_superuser(database, owner, None).await {
        return Ok(false);
    }
    role_is_held(database, owner, read, None).await
}

/// Whether the policies of what `read` names hold `role`, no superuser; and,
/// in a database with row security, whether `read` calls a `CREATE FUNCTION`
/// function: its body can be replaced after this was asked.
pub(super) async fn role_is_held(
    database: &Arc<Database>,
    role: &str,
    read: &str,
    tx: Option<crate::core::mvcc::transaction::TxId>,
) -> Result<bool, Refusal> {
    let rows = privileges::load_shared(database, tx)
        .await
        .map_err(|e| crate::core::rql::privileges::unreadable("privilege", &e.to_string()))?;
    if !rows.iter().any(|r| r.privilege == policies::RLS) {
        return Ok(false);
    }
    if calls_a_routine(database, read).await {
        return Ok(true);
    }
    let actor = policies::Actor { role, superuser: false };
    Ok(policies::context(database, read, &actor, tx).await?.is_some())
}

/// The refusal of the table DDL `stmt` for a function it calls that the
/// session's role may not execute: asked before the statement is taken apart,
/// for its parts are run as the engine's own. What else is wrong with a call
/// is said where the part with it is run.
pub(super) async fn called_refusal(database: &Arc<Database>, state: &SessionState, stmt: &str) -> Option<Refusal> {
    if !held_role(state) || !calls_a_routine(database, stmt).await {
        return None;
    }
    let role = state.principal.name.as_str();
    match functions::inline_calls(database, stmt, state.current_tx(), Some(role), true, &state.writers()).await {
        Err(("42501", message)) => return Some(("42501", message)),
        Ok(_) | Err(_) => {}
    }
    super::privilege_statements::definer_refusal(database, state, stmt).await
}

/// Whether `sql` is a `DROP TABLE` or an `ALTER TABLE` in text a client
/// wrote that another statement runs: guarded as the client's own is, or
/// the table's owner, grants and policies outlived it for the next table of
/// its name. Not of the session's own temporary tables, which have none, but
/// where a temporary view may read one.
pub(super) fn body_table_ddl(state: &SessionState, sql: &str) -> bool {
    state.view_internal
        && state.client_text
        && matches!(views::table_ddl(sql), Some(views::TableDdl::Drop { .. } | views::TableDdl::Alter { .. }))
        && !of_unread_temporaries(state, sql)
}

/// [`of_own_temporaries`], in a session with no temporary view, which may
/// read one of them.
fn of_unread_temporaries(state: &SessionState, sql: &str) -> bool {
    !state.temp_tables.iter().any(|t| t.view) && of_own_temporaries(state, sql)
}

/// Whether the table DDL `sql` names only the session's temporary tables,
/// by their real names. (Its views have owners.)
fn of_own_temporaries(state: &SessionState, sql: &str) -> bool {
    let names = match views::table_ddl(sql) {
        Some(views::TableDdl::Drop { names, .. }) => names,
        Some(views::TableDdl::Alter { name, .. }) => vec![name],
        _ => return false,
    };
    !names.is_empty() && names.iter().all(|n| state.temp_tables.iter().any(|t| !t.view && t.real == *n))
}

/// The refusal of a statement another one runs for the client (a routine's
/// body, `CALL`, `EXPLAIN ANALYZE`) when it is DDL the role may not run: the
/// statement path asks this of a client's own statement only.
pub(super) async fn ddl_refusal(database: &Arc<Database>, state: &mut SessionState, sql: &str) -> Option<Refusal> {
    if !held_role(state) {
        return None;
    }
    // (`SELECT … INTO t` is the `CREATE TABLE t AS` it is run as.)
    let into = crate::core::sql_scan::select_into(sql);
    let sql = crate::core::sql_scan::after_leading_comments(into.as_deref().unwrap_or(sql));
    if !["CREATE", "DROP", "ALTER"].iter().any(|w| crate::core::sql_scan::starts_with_keyword(sql, w)) {
        return None;
    }
    let plain = crate::core::sql_scan::plain_schema_change(sql);
    let sql = plain.as_deref().unwrap_or(sql);
    // A temporary table is not the table whose name it hides.
    let renamed = temp_tables::rewrite(&state.temp_tables, sql);
    let sql = renamed.as_deref().unwrap_or(sql);
    if of_own_temporaries(state, sql) {
        return None;
    }
    // Asked as of the client's own statement.
    let was_internal = std::mem::replace(&mut state.view_internal, false);
    let mut refusal = privilege_statements::schema_create_gate(database, state, sql).await;
    if refusal.is_none()
        && (views::table_ddl(sql).is_some() || crate::core::rql::declared_partitions::parse_statement(sql).is_some())
    {
        let written = session_values::relations_written_out(sql);
        refusal = privilege_statements::check(database, state, written.as_deref().unwrap_or(sql)).await;
    }
    state.view_internal = was_internal;
    refusal
}

/// [`view_statements::run_as_caller`] with [`ddl_refusal`] asked first, and
/// what the statement creates owned by the role that ran it, as a statement
/// the client sent itself is.
pub(super) async fn run_client_statement(
    database: &Arc<Database>,
    state: &mut SessionState,
    sql: &str,
) -> io::Result<Result<String, String>> {
    // What it is is read from its first word, and a `SELECT … INTO t` makes
    // a table.
    let sql = crate::core::sql_scan::after_leading_comments(sql);
    let plain = crate::core::sql_scan::plain_schema_change(sql);
    let sql = plain.as_deref().unwrap_or(sql);
    let into_table = crate::core::sql_scan::select_into(sql);
    let sql = crate::core::sql_scan::after_leading_comments(into_table.as_deref().unwrap_or(sql));
    let temporary = temp_tables::of_pg_temp(database, state, sql);
    let sql = temporary.as_deref().unwrap_or(sql);
    // As of a statement the client sends (`execute_recorded`), by its code.
    use crate::core::rql::declared_text;
    if let Some(message) = crate::core::rql::ddl_words::refusal_in_text(sql) {
        state.statement_error = Some(message.clone());
        state.statement_sqlstate = Some("42601".to_string());
        return Ok(Err(message));
    }
    let mut refused = declared_text::refusal(database, sql);
    if refused.is_none() && declared_text::is_index(sql) {
        refused = Box::pin(declared_text::changing_function(database, sql, state.current_tx())).await;
    }
    // Whose the table is comes first, as in PostgreSQL.
    if refused.is_some()
        && let Some(refusal) = Box::pin(privilege_statements::rewritten_ddl_refusal(database, state, sql)).await
    {
        refused = Some(refusal);
    }
    if refused.is_none() && !converts_on_assignment(state) {
        refused = crate::core::rql::default_types::refusal(database, sql).map(|message| ("42804", message));
    }
    if let Some((code, message)) = refused {
        state.statement_error = Some(message.clone());
        state.statement_sqlstate = Some(code.to_string());
        return Ok(Err(message));
    }
    if held_role(state)
        && let Some((_, message)) = Box::pin(ddl_refusal(database, state, sql)).await
    {
        return Ok(Err(message));
    }
    // The guards ask no `CREATE TABLE` of a body (`body_table_ddl`): one under
    // a view's or a sequence's name was made, with that one's owner and grants.
    if held_role(state)
        && let Some(answer) = Box::pin(privilege_statements::made_over(database, state, sql)).await
    {
        return Ok(answer.map(|()| "CREATE TABLE".to_string()).map_err(|(_, message)| message));
    }
    // (A superuser's too: a table without an owner is closed to every role it
    // is granted to, or open to all, by its name.)
    let mut creating = match state.role_rights() {
        true => Box::pin(privilege_statements::about_to_create(database, state, sql)).await,
        false => None,
    };
    let mut marked = false;
    if let Some(name) = &creating {
        match Box::pin(privilege_statements::before_create(database, state, sql, name)).await {
            Ok(Some(written)) => marked = written,
            Ok(None) => creating = None,
            Err(e) => return Ok(Err(e)),
        }
    }
    let ran = match state.transaction.as_ref().map(|t| t.id) {
        Some(root) if super::schema_verb(sql) || first_word_is(sql, "TRUNCATE") => {
            run_schema_change_in_block(database, state, root, sql).await?
        }
        _ => view_statements::run_as_caller(database, state, sql).await?,
    };
    if let Some(name) = creating {
        if ran.is_ok() {
            Box::pin(privilege_statements::record_owner(database, state, &name)).await;
        } else if marked {
            Box::pin(privilege_statements::not_made(database, state, &name)).await;
        }
    }
    Ok(ran)
}

fn first_word_is(sql: &str, word: &str) -> bool {
    sql.split_whitespace().next().is_some_and(|w| w.eq_ignore_ascii_case(word))
}

/// A body's schema change in the transaction `root`: that transaction's to
/// undo, as one its client sends in a block is. Run as any other statement,
/// the table a `DO` block made stayed when the block failed or its
/// transaction was rolled back.
///
/// Its future's type is hidden: a body runs statements that run bodies, and
/// the compiler's proof that all of it is `Send` stops here.
fn run_schema_change_in_block<'a>(
    database: &'a Arc<Database>,
    state: &'a mut SessionState,
    root: crate::core::mvcc::TxId,
    sql: &'a str,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = io::Result<Result<String, String>>> + Send + 'a>> {
    Box::pin(schema_change_in_block(database, state, root, sql))
}

async fn schema_change_in_block(
    database: &Arc<Database>,
    state: &mut SessionState,
    root: crate::core::mvcc::TxId,
    sql: &str,
) -> io::Result<Result<String, String>> {
    // Its names are looked up before the statement path folds them.
    let folded = crate::core::sql_scan::fold_core_statement(sql);
    let sql = folded.as_ref();
    // A table this transaction dropped and now makes again.
    if let Some(name) = super::created_over_pending_drop(database, root, sql)
        && let Err(e) = Box::pin(crate::core::database::block_ddl::set_aside(database, root, &name)).await
    {
        return Ok(Err(e));
    }
    let mark = database.block_ddl_len(root);
    let held_before = database.exclusive_names();
    let ran = match Box::pin(drop_table_refusal(database, state, sql)).await? {
        Some(message) => Err(message),
        None => view_statements::run_ddl_as_caller(database, state, sql).await?,
    };
    if matches!(views::table_ddl(sql), Some(views::TableDdl::Drop { .. })) {
        database.release_absent(&held_before);
    }
    if let Err(message) = &ran {
        // A handler may take the error, and its savepoint must not drop a
        // table this statement did not make.
        database.block_ddl_unmade(root, mark, super::sqlstate_for(message));
    }
    Ok(ran)
}

/// What a body's `DROP TABLE` in a transaction is asked before it is put off
/// to the commit, as a client's own in a block is: the drop itself never
/// comes to the statement path, whose guards (`catalog_guards`) refuse it
/// while a view reads the table, and take the table's owner, grants, policies
/// and triggers with it. `None` lets it run.
async fn drop_table_refusal(database: &Arc<Database>, state: &mut SessionState, sql: &str) -> io::Result<Option<String>> {
    // A temporary table by its real name.
    let renamed = if state.names_resolved { None } else { temp_tables::rewrite_ddl(&state.temp_tables, sql) };
    let sql = renamed.as_deref().unwrap_or(sql);
    if !matches!(views::table_ddl(sql), Some(views::TableDdl::Drop { .. })) {
        return Ok(None);
    }
    let read_only = state.transaction.as_ref().is_some_and(|t| t.read_only);
    if !read_only && of_unread_temporaries(state, sql) {
        return Ok(None);
    }
    // As `view_statements::run_held` runs a statement for another.
    let mut sink = std::io::Cursor::new(Vec::<u8>::new());
    let client_text = state.role_rights();
    let was_internal = std::mem::replace(&mut state.view_internal, true);
    let was_client = std::mem::replace(&mut state.client_text, client_text);
    let was_capturing = std::mem::replace(&mut state.native_capture, false);
    let kept_result = state.native_result.take();
    let refused = if read_only {
        internal_run(fail_statement(state, &mut sink, "25006", &read_only_message("DROP TABLE"))).await.map(|()| true)
    } else {
        internal_run(Box::pin(catalog_guards(database, state, &mut sink, sql))).await
    };
    state.native_capture = was_capturing;
    state.native_result = kept_result;
    state.view_internal = was_internal;
    state.client_text = was_client;
    if !refused? {
        return Ok(None);
    }
    Ok(Some(state.statement_error.clone().unwrap_or_else(|| "statement failed".to_string())))
}

/// Who the session was before a `SECURITY DEFINER` body made it the
/// routine's owner.
pub(super) struct BeforeDefiner {
    principal: Principal,
    session_user: Option<Principal>,
    caller: Option<(Principal, Option<Principal>)>,
    body_writers: Option<Vec<String>>,
}

/// Marks the session as in a body run as its owner
/// (`SessionState::definer_caller`), the outermost of them kept.
fn begin_definer(state: &mut SessionState) -> BeforeDefiner {
    let (principal, session_user) = (state.principal.clone(), state.session_user.clone());
    let caller = state.definer_caller.clone();
    if caller.is_none() {
        state.definer_caller = Some((principal.clone(), session_user.clone()));
    }
    BeforeDefiner { principal, session_user, caller, body_writers: state.body_writers.take() }
}

/// The kind and the name of the routine whose key
/// (`routine_rights::key`) is `key`: for a message.
fn named_by(key: &str) -> (&str, &str) {
    let (kind, name) = key.trim_start_matches('@').split_once(':').unwrap_or(("function", key));
    (kind, name.split('(').next().unwrap_or(name))
}

/// Makes the session the owner of the routine `key` (`routine_rights::key`)
/// when it is `SECURITY DEFINER`, for as long as its body runs: `None` when it
/// is not, and the body runs as its caller. A superuser a tenancy policy holds to its database (the
/// operator, at work in a customer's) runs any routine as its owner, who is
/// the customer: never with the operator's rights. So does a background job
/// of the engine's, on any server. The caller of this gives the answer back
/// to [`leave_definer`], however the body ends.
pub(super) async fn enter_definer(
    database: &Arc<Database>,
    state: &mut SessionState,
    key: &str,
) -> Result<Option<BeforeDefiner>, Refusal> {
    let tx = state.current_tx();
    let rows = privileges::load_settled(database, tx)
        .await
        .map_err(|e| crate::core::rql::privileges::unreadable("privilege", &e.to_string()))?;
    let (kind, name) = named_by(key);
    let key = crate::core::rql::routine_rights::kept_under(&rows, key);
    if !privileges::is_definer(&rows, &key) {
        if !runs_as_owner(state, database) {
            return Ok(None);
        }
        let held = held_superuser(state, database);
        let Some(owner) = privileges::owner_of(&rows, &key) else {
            // (Of a job's on a server of one owner: made before owners were
            // recorded.)
            if !held {
                return Ok(None);
            }
            return Err(("42501", format!("permission denied for {kind} {name}: it has no recorded owner to run as")));
        };
        // (One of a superuser's is the operator's own; so is one of a name
        // that is no role's, where every login is a superuser until the
        // first role is made.)
        if crate::auth::lookup_role_in(database, owner, tx).await.map_or(!held, |r| r.is_superuser) {
            return Ok(None);
        }
        return Ok(Some(become_role(database, state, owner).await));
    }
    let Some(owner) = privileges::owner_of(&rows, &key) else {
        if state.principal.may_administer() {
            return Ok(Some(begin_definer(state)));
        }
        return Err(("42501", format!("permission denied for {kind} {name}: a SECURITY DEFINER function with no owner")));
    };
    Ok(Some(become_role(database, state, owner).await))
}

/// Whether the session runs a routine that is not `SECURITY DEFINER` as its
/// owner all the same (see [`enter_definer`]).
pub(super) fn runs_as_owner(state: &SessionState, database: &Database) -> bool {
    held_superuser(state, database) || (state.engines_job && engines_own(state))
}

/// Whether the session is the engine's own superuser, in no routine's body: a
/// background job's too while it reads for a view it keeps, declares a
/// partition or settles rows.
fn engines_own(state: &SessionState) -> bool {
    state.principal.superuser && (state.system_catalog || state.fills.is_some())
}

/// Whether the session is a superuser's that a tenancy policy holds to its
/// database.
fn held_superuser(state: &SessionState, database: &Database) -> bool {
    state.principal.superuser && crate::core::policy_hooks::held_to_its_database(&state.policy_context(&database.name))
}

/// [`held_superuser`], of who logged in too: a text that runs as the session
/// may end its `SET ROLE`.
pub(super) fn held_login(state: &SessionState, database: &Database) -> bool {
    use crate::core::policy_hooks::{SessionContext, held_to_its_database};
    held_superuser(state, database)
        || state.session_user.as_ref().is_some_and(|login| {
            let ctx = SessionContext { role: &login.name, database: &database.name, protocol: "pgwire", superuser: login.superuser };
            login.superuser && held_to_its_database(&ctx)
        })
}

/// Makes the session the owner of `relation` (a materialized view being
/// refreshed), as [`enter_definer`] does a routine's; `None` when none is
/// recorded.
pub(super) async fn enter_owner(
    database: &Arc<Database>,
    state: &mut SessionState,
    relation: &str,
) -> Result<Option<BeforeDefiner>, Refusal> {
    let rows = privileges::load_settled(database, state.current_tx())
        .await
        .map_err(|e| crate::core::rql::privileges::unreadable("privilege", &e.to_string()))?;
    match privileges::owner_of(&rows, relation) {
        Some(owner) => Ok(Some(become_role(database, state, owner).await)),
        None => Ok(None),
    }
}

async fn become_role(database: &Arc<Database>, state: &mut SessionState, owner: &str) -> BeforeDefiner {
    // A session of the engine's own is a superuser under whatever name it
    // bears (`analytics::Own`): that role is asked about all the same.
    let same = owner == state.principal.name;
    if same && !engines_own(state) {
        return begin_definer(state);
    }
    let tx = state.current_tx();
    let superuser = match crate::auth::lookup_role_in(database, owner, tx).await {
        Some(role) => role.is_superuser,
        // (No role is made yet, where every login is a superuser.)
        None if held_superuser(state, database) => false,
        None => same || crate::auth::is_superuser(database, owner, tx).await,
    };
    if same && superuser {
        return begin_definer(state);
    }
    let as_owner = Principal { name: owner.to_string(), superuser, authenticated: state.principal.authenticated };
    let before = begin_definer(state);
    state.principal = as_owner;
    if state.session_user.is_none() {
        state.session_user = Some(before.principal.clone());
    }
    before
}

/// Gives the session back to who it was.
pub(super) fn leave_definer(state: &mut SessionState, before: Option<BeforeDefiner>) {
    if let Some(before) = before {
        state.principal = before.principal;
        state.session_user = before.session_user;
        state.definer_caller = before.caller;
        state.body_writers = before.body_writers;
    }
}

/// The roles whose text the body about to run is (`SessionState::writers`):
/// the owner of the routine or the table `key` names, and who calls a routine
/// that runs as its caller (`called`), whose arguments are in it.
pub(super) async fn body_writers(database: &Arc<Database>, state: &SessionState, key: &BodyOf<'_>, called: bool) -> Result<Vec<String>, Refusal> {
    let rows = privileges::load_settled(database, state.current_tx())
        .await
        .map_err(|e| crate::core::rql::privileges::unreadable("privilege", &e.to_string()))?;
    let owner = match *key {
        BodyOf::Routine(key) => privileges::owner_of(&rows, &crate::core::rql::routine_rights::kept_under(&rows, key)),
        BodyOf::Table(name) => privileges::owner_of(&rows, name),
    };
    let mut writers: Vec<String> = owner.map(str::to_string).into_iter().collect();
    if called {
        writers.extend(state.body_writers.clone().unwrap_or_else(|| vec![state.principal.name.clone()]));
    }
    Ok(writers)
}

/// What a body is of ([`body_writers`]): a routine (its key,
/// `routine_rights::key`), or a table (a trigger's `WHEN`).
pub(super) enum BodyOf<'a> {
    Routine(&'a str),
    Table(&'a str),
}

/// Who and what a background job's session was before it read for a view.
pub(super) struct BeforeOwner {
    before: BeforeDefiner,
    around: AroundBody,
}

/// Makes a background job's session the owner of `view`, whose query it reads
/// next, with nothing of the engine's own session: the text, and what the
/// functions it calls read, are a client's. A view with no owner on record, or
/// one of a name that is no role's (every login is a superuser until the
/// first role is made), is read as a superuser still. For [`leave_owner`] to
/// end.
pub(super) async fn enter_view_owner(
    database: &Arc<Database>,
    state: &mut SessionState,
    view: &str,
) -> Result<BeforeOwner, Refusal> {
    let tx = state.current_tx();
    let rows = privileges::load_settled(database, tx)
        .await
        .map_err(|e| crate::core::rql::privileges::unreadable("privilege", &e.to_string()))?;
    let owner = privileges::owner_of(&rows, view);
    // Whose text the query is ([`body_writers`]).
    let writers = Some(owner.map(str::to_string).into_iter().collect());
    let before = match owner {
        Some(owner) if crate::auth::lookup_role_in(database, owner, tx).await.is_some() => become_role(database, state, owner).await,
        _ => begin_definer(state),
    };
    Ok(BeforeOwner { before, around: enter_body(state, writers) })
}

/// Gives the job its session back.
pub(super) fn leave_owner(state: &mut SessionState, was: BeforeOwner) {
    leave_body(state, was.around);
    leave_definer(state, Some(was.before));
}

/// What the statement around a routine's body had set, kept while it runs.
pub(super) struct AroundBody {
    client_text: bool,
    /// (`run_do` puts it back at once: its body is the client's own.)
    pub(super) stored_text: bool,
    partition_internal: bool,
    policy_reads: std::collections::HashSet<String>,
    merge_target: Option<String>,
    locks_read: bool,
    body_writers: Option<Vec<String>>,
    system_catalog: bool,
    system_statement: bool,
    fills: Option<String>,
}

/// Makes what runs next a routine's body: a client's text, whatever runs it.
/// One fired by a write the engine carried to a partition is no part of that
/// write, whose privileges were asked of the parent: its own are asked. Nor
/// does it read with the leave the write's policies had, nor reach what the
/// engine's own session, or a front end's own statement, may. `writers` are
/// the roles whose text it is ([`body_writers`]).
pub(super) fn enter_body(state: &mut SessionState, writers: Option<Vec<String>>) -> AroundBody {
    AroundBody {
        client_text: std::mem::replace(&mut state.client_text, true),
        stored_text: std::mem::replace(&mut state.stored_text, true),
        partition_internal: std::mem::replace(&mut state.partition_internal, false),
        policy_reads: std::mem::take(&mut state.policy_reads),
        merge_target: state.merge_target.take(),
        locks_read: std::mem::replace(&mut state.locks_read, false),
        body_writers: std::mem::replace(&mut state.body_writers, writers),
        system_catalog: std::mem::replace(&mut state.system_catalog, false),
        system_statement: std::mem::replace(&mut state.system_statement, false),
        fills: state.fills.take(),
    }
}

pub(super) fn leave_body(state: &mut SessionState, around: AroundBody) {
    state.client_text = around.client_text;
    state.stored_text = around.stored_text;
    state.partition_internal = around.partition_internal;
    state.policy_reads = around.policy_reads;
    state.merge_target = around.merge_target;
    state.locks_read = around.locks_read;
    state.body_writers = around.body_writers;
    state.system_catalog = around.system_catalog;
    state.system_statement = around.system_statement;
    state.fills = around.fills;
}
