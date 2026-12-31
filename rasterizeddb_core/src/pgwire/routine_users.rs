//! What calls a function, asked where it is dropped (2BP01), and dropped with
//! it by `CASCADE`: the defaults, generated columns, checks and indexes of the
//! tables, the views and what reads them, the policies and the triggers.

use super::type_statements::{self, Dropping};
use super::*;
use crate::core::rql::catalog_views::pg_ident;
use crate::core::rql::functions::{self, Routine, RoutineKind};
use crate::core::rql::overloads;
use crate::core::rql::stored_calls::{User, users_of};
use crate::core::rql::views::{self, ViewDef, quote_ident};
use crate::core::rql::{declared_indexes, declared_partitions, policies, triggers};

type Failure = (String, String);
/// (The type is hidden: a function's dependants may be of a type whose
/// functions go too.)
type Running<'a> = std::pin::Pin<Box<dyn std::future::Future<Output = io::Result<Result<(), Failure>>> + Send + 'a>>;

/// `f(integer)`, as PostgreSQL names a function in a message.
pub(super) fn signature(routine: &Routine) -> String {
    let types = (0..routine.arg_types.len()).filter(|n| !routine.is_out(*n));
    let types: Vec<String> = types.map(|n| undefined_names::canonical_type(&routine.arg_types[n])).collect();
    format!("{}({})", pg_ident(&routine.name), types.join(", "))
}

struct Found {
    declared: Vec<User>,
    /// Indexes that are declared and not built.
    indexes: Vec<String>,
    views: Vec<ViewDef>,
    policies: Vec<policies::Policy>,
    triggers: Vec<triggers::TriggerDef>,
    /// Views over those views: the view, and what it reads of them.
    readers: Vec<(String, String)>,
}

/// Whether `routine`, a function that is to go, may; with `cascade`, what
/// calls it goes first.
pub(super) fn let_go<'a>(
    database: &'a Arc<Database>,
    state: &'a mut SessionState,
    routine: &'a Routine,
    cascade: bool,
) -> Running<'a> {
    Box::pin(clear(database, state, routine, cascade))
}

/// A policy's expression as a query over its table.
pub(super) fn as_query(policy: &policies::Policy, expression: &str) -> String {
    format!("SELECT ({expression}) FROM {}", quote_ident(&policy.table))
}

/// Keeps what the views, the policies, the triggers and the indexes call by the name `name` as it is:
/// another function of the name is about to be made, and a call says nothing
/// of which it means but the types it is given (`overloads::pinned`).
pub(super) async fn pin(database: &Arc<Database>, name: &str, tx: Option<TxId>) -> Result<(), Failure> {
    let failed = |e: String| (sqlstate_for(&e).to_string(), e);
    let mut found = functions::load(database, Some(name), tx).await.map_err(failed)?;
    found.retain(|r| r.kind == RoutineKind::Function);
    if found.is_empty() {
        return Ok(());
    }
    let named = |text: &str| crate::core::sql_scan::contains_ignore_ascii_case(text, name.as_bytes());
    for mut view in views::load_every(database, tx).await.map_err(failed)? {
        if !named(&view.definition) {
            continue;
        }
        // (One that no longer reads is left as it is.)
        if let Ok(Some(text)) = overloads::pinned(database, &view.definition, name, &found, tx).await {
            view.definition = text;
            views::store(database, &view, true, tx).await.map_err(failed)?;
        }
    }
    for mut policy in policies::load(database, None, tx).await.map_err(failed)? {
        let mut changed = false;
        for expression in [policy.using.clone(), policy.check.clone()].into_iter().enumerate() {
            let (at, Some(expression)) = expression else { continue };
            if !named(&expression) {
                continue;
            }
            let query = as_query(&policy, &expression);
            let (head, tail) = query.split_once(expression.as_str()).unwrap_or_default();
            let Ok(Some(text)) = overloads::pinned(database, &query, name, &found, tx).await else { continue };
            let Some(text) = text.strip_prefix(head).and_then(|t| t.strip_suffix(tail)) else { continue };
            *(if at == 0 { &mut policy.using } else { &mut policy.check }) = Some(text.to_string());
            changed = true;
        }
        if changed {
            policies::store(database, &policy, tx).await.map_err(failed)?;
        }
    }
    for mut trigger in triggers::load(database, None, tx).await.map_err(failed)? {
        if named(&trigger.when) && triggers::keep_calls(database, &mut trigger, Some((name, found.as_slice())), tx).await {
            triggers::store(database, &trigger, true, tx).await.map_err(failed)?;
        }
    }
    declared_indexes::pin(database, name, &found, tx).await.map_err(failed)
}

/// `routine` and what calls it, dropped with a type it is declared with.
pub(super) fn drop_with_users<'a>(database: &'a Arc<Database>, state: &'a mut SessionState, routine: &'a Routine) -> Running<'a> {
    Box::pin(async move {
        let tx = state.current_tx();
        let failed = |e: String| Ok(Err((sqlstate_for(&e).to_string(), e)));
        let of_the_name = match functions::load(database, Some(&routine.name), tx).await {
            Ok(found) => found,
            Err(e) => return failed(e),
        };
        if routine.kind == RoutineKind::Function
            && let Err(refusal) = let_go(database, state, routine, true).await?
        {
            return Ok(Err(refusal));
        }
        let removed = match functions::remove(database, routine, tx).await {
            Ok(()) if routine.several => functions::note_several(database, &routine.name, tx).await,
            removed => removed,
        };
        if let Err(e) = removed {
            return failed(e);
        }
        // The owner and the grants are those of the name.
        let last = of_the_name.iter().filter(|r| r.kind == routine.kind).count() == 1;
        if let Err(e) = crate::core::rql::routine_rights::forget(database, routine, last, tx).await {
            return failed(e);
        }
        Ok(Ok(()))
    })
}

async fn clear(
    database: &Arc<Database>,
    state: &mut SessionState,
    routine: &Routine,
    cascade: bool,
) -> io::Result<Result<(), Failure>> {
    let mut found = match find(database, state, routine).await {
        Ok(found) => found,
        Err(e) => return Ok(Err((sqlstate_for(&e).to_string(), e))),
    };
    found.declared.retain(|user| !matches!(user, User::Unused { .. }));
    let named = |v: &ViewDef| format!("{} {}", v.kind.noun(), pg_ident(&v.name));
    let shown = |table: &str| pg_ident(crate::core::rql::temp_views::as_shown(table).as_deref().unwrap_or(table));
    let mut told: Vec<String> = found.declared.iter().map(User::told).collect();
    told.extend(found.indexes.iter().map(|name| format!("index {}", shown(name))));
    told.extend(found.policies.iter().map(|p| format!("policy {} on table {}", pg_ident(&p.name), shown(&p.table))));
    for t in &found.triggers {
        let on = if database.has_table(&t.table) { "table" } else { "view" };
        told.push(format!("trigger {} on {on} {}", pg_ident(&t.name), shown(&t.table)));
    }
    told.extend(found.views.iter().map(named));
    if told.is_empty() {
        return drop_unused(database, state, routine).await;
    }
    if !cascade {
        let function = format!("function {}", signature(routine));
        let mut lines: Vec<String> = told.into_iter().map(|what| format!("{what} depends on {function}")).collect();
        lines.extend(found.readers.iter().map(|(reader, read)| format!("{reader} depends on {read}")));
        return Ok(Err((
            "2BP01".to_string(),
            format!("cannot drop {function} because other objects depend on it: {}", lines.join("\n")),
        )));
    }
    // (`drop_all` tells of the columns and of what reads the views.)
    for (what, _) in told.iter().zip(found.declared.iter().map(Some).chain(std::iter::repeat(None))).filter(|(_, user)| {
        !matches!(user, Some(User::Generated { .. }))
    }) {
        crate::core::notice::push("NOTICE", "00000", format!("drop cascades to {what}"));
    }
    let notices = crate::core::notice::hold();
    let undone = Box::pin(undo(database, state, found)).await;
    if let Err(refusal) = undone? {
        return Ok(Err(refusal));
    }
    let done = drop_unused(database, state, routine).await;
    drop(notices);
    done
}

/// [`drop_unused`], where `routine` changes: an index made later over the same
/// call takes the column that is there, with the values it had.
pub(super) fn drop_left<'a>(database: &'a Arc<Database>, state: &'a mut SessionState, routine: &'a Routine) -> Running<'a> {
    Box::pin(drop_unused(database, state, routine))
}

/// Drops the columns that indexes over a call of `routine` left when they were
/// dropped: computed for every row, they would call it on.
async fn drop_unused(
    database: &Arc<Database>,
    state: &mut SessionState,
    routine: &Routine,
) -> io::Result<Result<(), Failure>> {
    let failed = |e: String| Ok(Err((sqlstate_for(&e).to_string(), e)));
    let beside = match functions::load(database, Some(&routine.name), state.current_tx()).await {
        Ok(beside) => beside,
        Err(e) => return failed(e),
    };
    let going = state.transaction.as_ref().map(|t| database.block_drops_pending(t.id)).unwrap_or_default();
    let unused = users_of(database, routine, &beside, &going).into_iter().filter_map(|user| match user {
        User::Unused { table, column } => Some((table, column)),
        _ => None,
    });
    let unused: Vec<(String, String)> = unused.collect();
    let unused = match type_statements::without_partitions(database, state, &unused).await {
        Ok(unused) => unused,
        Err(e) => return failed(e),
    };
    for (table, column) in unused {
        // (`IF EXISTS`: a member of 1.2.9 is sent it, and keeps the column.)
        let sql = format!("ALTER TABLE {} DROP COLUMN IF EXISTS {}", quote_ident(&table), quote_ident(&column));
        let run = view_statements::run_resolved_ddl(database, state, &sql);
        if let Err(e) = Box::pin(crate::core::rql::executor::dropping_a_hidden_column(run)).await? {
            return failed(e);
        }
    }
    Ok(Ok(()))
}

async fn find(database: &Arc<Database>, state: &SessionState, routine: &Routine) -> Result<Found, String> {
    let tx = state.current_tx();
    let beside = functions::load(database, Some(&routine.name), tx).await?;
    let calls = |text: &str| crate::core::rql::stored_calls::calls(text, routine, &beside);
    let going = state.transaction.as_ref().map(|t| database.block_drops_pending(t.id)).unwrap_or_default();
    // A partition has its parent's.
    let every = users_of(database, routine, &beside, &going);
    let mut declared: Vec<User> = Vec::with_capacity(every.len());
    for user in &every {
        let parent = match declared_partitions::is_no_partition(database, user.table()) {
            true => None,
            false => declared_partitions::parent_of(database, user.table(), tx).await?,
        };
        let of_the_parent = |parent: &String| {
            every.iter().any(|other| {
                other.table().eq_ignore_ascii_case(parent)
                    && match (user, other) {
                        (User::Default { column: a, .. }, User::Default { column: b, .. })
                        | (User::Generated { column: a, .. }, User::Generated { column: b, .. })
                        | (User::Check { name: a, .. }, User::Check { name: b, .. }) => a.eq_ignore_ascii_case(b),
                        _ => false,
                    }
            })
        };
        if !parent.as_ref().is_some_and(of_the_parent) {
            declared.push(user.clone());
        }
    }
    let indexes = declared_indexes::try_load_kept(database, tx).await?;
    let indexes = indexes.into_iter().filter(|d| calls(&d.items) || d.predicate.as_deref().is_some_and(calls));
    let indexes = indexes.filter(|d| !going.iter().any(|t| t.eq_ignore_ascii_case(&d.table))).map(|d| d.name).collect();
    let mut policies = Vec::new();
    for policy in policies::load(database, None, tx).await? {
        for expression in [&policy.using, &policy.check].into_iter().flatten() {
            if overloads::is_kept(database, &as_query(&policy, expression), routine, &beside, tx).await {
                policies.push(policy.clone());
                break;
            }
        }
    }
    let triggers = triggers::load(database, None, tx).await?;
    let runs = |t: &triggers::TriggerDef| t.function == routine.name && routine.arg_types.is_empty();
    let triggers = triggers.into_iter().filter(|t| runs(t) || calls(&t.when)).collect();
    let all = views::load_every(database, tx).await?;
    let mut found: Vec<ViewDef> = Vec::new();
    for view in &all {
        if overloads::is_kept(database, &view.definition, routine, &beside, tx).await {
            found.push(view.clone());
        }
    }
    let mut readers: Vec<(String, String)> = Vec::new();
    let mut seen: Vec<&str> = found.iter().map(|v| v.name.as_str()).collect();
    let mut at = 0;
    while at < seen.len() {
        let lower = seen[at].to_ascii_lowercase();
        let read = all.iter().find(|v| v.name == seen[at]).map(|v| format!("{} {}", v.kind.noun(), pg_ident(&v.name)));
        for view in all.iter().filter(|v| v.deps.contains(&lower)) {
            if !seen.contains(&view.name.as_str()) {
                seen.push(&view.name);
                readers.push((format!("{} {}", view.kind.noun(), pg_ident(&view.name)), read.clone().unwrap_or_default()));
            }
        }
        at += 1;
    }
    Ok(Found { declared, indexes, views: found, policies, triggers, readers })
}

/// Drops what was found, in the block the statement runs in.
async fn undo(database: &Arc<Database>, state: &mut SessionState, found: Found) -> io::Result<Result<(), Failure>> {
    let tx = state.current_tx();
    let failed = |e: String| Ok(Err((sqlstate_for(&e).to_string(), e)));
    for trigger in &found.triggers {
        if let Err(e) = triggers::remove(database, trigger, tx).await {
            return failed(e);
        }
    }
    for policy in &found.policies {
        if let Err(e) = policies::remove(database, &policy.table, Some(&policy.name), tx).await {
            return failed(e);
        }
    }
    let mut statements: Vec<String> = found.indexes.iter().map(|name| format!("DROP INDEX {}", quote_ident(name))).collect();
    let mut dropping = Dropping { views: found.views.into_iter().map(|v| v.name).collect(), ..Dropping::default() };
    for user in found.declared {
        match user {
            User::Default { table, column } => {
                statements.push(format!("ALTER TABLE {} ALTER COLUMN {} DROP DEFAULT", quote_ident(&table), quote_ident(&column)));
            }
            User::Check { table, name } => {
                statements.push(format!("ALTER TABLE {} DROP CONSTRAINT {}", quote_ident(&table), quote_ident(&name)));
            }
            User::Index { name, .. } => statements.push(format!("DROP INDEX {}", quote_ident(&name))),
            User::Generated { table, column } => dropping.columns.push((table, column)),
            User::Unused { .. } => {}
        }
    }
    for sql in statements {
        if let Err(e) = view_statements::run_resolved_ddl(database, state, &sql).await? {
            return failed(e);
        }
    }
    // The columns last: an index or a check over one would go with it.
    Box::pin(type_statements::drop_all(database, state, &dropping)).await
}
