//! The enum type statements, answered above the engine
//! (`core::rql::user_types` keeps the rows and rewrites their uses).
//!
//! A change to a type that columns hold (`ADD VALUE`, `RENAME VALUE`,
//! `RENAME TO`) replaces each column's constraint through the session's own
//! statement path (`view_statements::run_internal_ddl`), so a `ROLLBACK`
//! takes it back with the type's row.

use super::*;
use crate::core::rql::user_types::{self, EnumType, TypeStatement};

fn read_only(state: &SessionState) -> bool {
    state.transaction.as_ref().map(|t| t.read_only).unwrap_or(state.default_read_only)
}

/// The constraint of `column` of `table` replaced by `def`'s, its rows
/// first changed by `update` (an `UPDATE … SET` list) when given. `table` is
/// the name it is kept under, which a temporary table may have to the session.
async fn replace_constraint(
    database: &Arc<Database>,
    state: &mut SessionState,
    table: &str,
    column: &str,
    old_type: &str,
    def: &EnumType,
    update: Option<String>,
) -> io::Result<Result<(), String>> {
    use crate::core::rql::views::quote_ident;
    let array = database
        .schema_view(table)
        .and_then(|v| v.schema().fields.iter().find(|f| f.name == column).map(|f| f.db_type == crate::core::db_type::DbType::ARRAY))
        .unwrap_or(false);
    let old = format!("{}{}__{}", user_types::CONSTRAINT_PREFIX, old_type, column);
    let mut statements = vec![format!("ALTER TABLE {} DROP CONSTRAINT {}", quote_ident(table), quote_ident(&old))];
    if let Some(set) = update {
        statements.push(format!("UPDATE {} SET {set}", quote_ident(table)));
    }
    statements.push(format!("ALTER TABLE {} ADD {}", quote_ident(table), user_types::column_constraint(def, column, array)));
    for sql in statements {
        let ddl = !sql.starts_with("UPDATE");
        let ran = if ddl {
            view_statements::run_resolved_ddl(database, state, &sql).await?
        } else {
            // The type's owner's to change, in whoever's table.
            run_step_on(database, state, table, crate::core::rights::READ | crate::core::rights::UPDATE, &sql).await?
        };
        if let Err(e) = ran {
            return Ok(Err(e));
        }
    }
    Ok(Ok(()))
}

/// Runs `sql`, the engine's own `SELECT` or `UPDATE` of `table`, for the owner
/// of a type or domain its rows have, whoever's the table is. What a client's
/// expression in it reads besides is asked for as ever: whether a row fails
/// would tell of it.
async fn run_step_on(
    database: &Arc<Database>,
    state: &mut SessionState,
    table: &str,
    bits: u8,
    sql: &str,
) -> io::Result<Result<String, String>> {
    let rights = state.rights.clone();
    if let Some(rights) = &rights {
        rights.note_step_on(Some(table), bits);
    }
    let ran = view_statements::run_resolved(database, state, sql).await;
    if let Some(rights) = &rights {
        rights.note_step_on(None, 0);
    }
    ran
}

/// Keeps a type or a domain by `store` and makes the session's role its owner
/// (`kind`, `name`), both or neither: outside a block, in one of its own.
async fn store_owned<F>(
    database: &Arc<Database>,
    state: &mut SessionState,
    kind: &str,
    name: &str,
    store: impl FnOnce(Option<crate::core::mvcc::TxId>) -> F,
) -> io::Result<Result<(), (&'static str, String)>>
where
    F: std::future::Future<Output = Result<(), String>>,
{
    let own_block = state.transaction.is_none() && state.role_rights();
    if own_block && let Err(e) = view_statements::open_own_block(database, state).await? {
        return Ok(Err((sqlstate_for(&e), e)));
    }
    let mut done = store(state.current_tx()).await;
    if done.is_ok() {
        done = super::privilege_statements::own_new(database, state, kind, name).await;
    }
    let mut ended = Ok(());
    if own_block {
        ended = Box::pin(end_own_block(database, state, done.is_ok())).await;
    }
    Ok(match done {
        Ok(()) => ended,
        Err(e) => Err((sqlstate_for(&e), e)),
    })
}

/// The enum columns, without those of a table this block drops at its end
/// (`DROP TABLE t; DROP TYPE e` in one block or batch).
fn live_enum_columns(database: &Arc<Database>, state: &SessionState) -> Vec<(String, String, String)> {
    let pending = state.transaction.as_ref().map(|t| database.block_drops_pending(t.id)).unwrap_or_default();
    user_types::enum_columns(database)
        .into_iter()
        .filter(|(table, _, _)| !pending.iter().any(|p| p.eq_ignore_ascii_case(table)))
        .collect()
}

/// `columns` (table, column) without those of a partition whose parent is
/// among them: a parent's `ALTER TABLE` is carried to its partitions.
pub(super) async fn without_partitions(
    database: &Arc<Database>,
    state: &SessionState,
    columns: &[(String, String)],
) -> Result<Vec<(String, String)>, String> {
    use crate::core::rql::declared_partitions as dp;
    let mut out = Vec::with_capacity(columns.len());
    for (table, column) in columns {
        if !dp::is_no_partition(database, table)
            && let Some(parent) = dp::parent_of(database, table, state.current_tx()).await?
            && columns.iter().any(|(t, c)| t.eq_ignore_ascii_case(&parent) && c.eq_ignore_ascii_case(column))
        {
            continue;
        }
        out.push((table.clone(), column.clone()));
    }
    Ok(out)
}

pub(super) fn handle_type_statement<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    parsed: Result<TypeStatement, user_types::Refusal>,
) -> super::OnTheHeap<impl std::future::Future<Output = io::Result<()>>>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    Box::pin(run_type_statement(database, state, stream, parsed))
}

/// [`handle_type_statement`]'s work.
async fn run_type_statement<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    parsed: Result<TypeStatement, user_types::Refusal>,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let statement = match parsed {
        Ok(statement) => statement,
        Err((code, message)) => return fail_statement(state, stream, code, &message).await,
    };
    let verb = match &statement {
        TypeStatement::Create { .. } => "CREATE TYPE",
        TypeStatement::Drop { .. } => "DROP TYPE",
        _ => "ALTER TYPE",
    };
    if read_only(state) {
        return fail_statement(state, stream, "25006", &read_only_message(verb)).await;
    }
    if let Some(t) = state.transaction.as_mut() {
        t.queried = true;
    }
    user_types::ensure_loaded(database).await;
    let tx = state.current_tx();
    let find = |name: &str| {
        let name = name.to_string();
        let database = database.clone();
        async move { user_types::load(&database, Some(&[name]), tx).await.ok().and_then(|v| v.into_iter().next()) }
    };
    match statement {
        TypeStatement::Create { name, labels } => {
            if find(&name).await.is_some() || database.has_table(&name) {
                return fail_statement(state, stream, "42710", &format!("type \"{name}\" already exists")).await;
            }
            let made = EnumType { name, labels };
            match store_owned(database, state, "type", &made.name, |tx| user_types::store(database, &made, None, tx)).await? {
                Ok(()) => send_command_complete(stream, verb).await,
                Err((code, message)) => fail_statement(state, stream, code, &message).await,
            }
        }
        TypeStatement::Drop { names, if_exists, cascade } => {
            drop_types(database, state, stream, verb, &names, if_exists, cascade).await
        }
        TypeStatement::AddValue { name, label, if_not_exists, place } => {
            let Some(def) = find(&name).await else {
                return fail_statement(state, stream, "42704", &format!("type \"{name}\" does not exist")).await;
            };
            if def.labels.contains(&label) {
                if if_not_exists {
                    crate::core::notice::push("NOTICE", "42710", format!("enum label \"{label}\" already exists, skipping"));
                    return send_command_complete(stream, verb).await;
                }
                return fail_statement(state, stream, "42710", &format!("enum label \"{label}\" already exists")).await;
            }
            let labels = match user_types::place_label(&def.labels, &label, &place) {
                Ok(labels) => labels,
                Err((code, message)) => return fail_statement(state, stream, code, &message).await,
            };
            let new = EnumType { name: name.clone(), labels };
            change(database, state, stream, verb, &name, &new, None).await
        }
        TypeStatement::RenameValue { name, from, to } => {
            let Some(def) = find(&name).await else {
                return fail_statement(state, stream, "42704", &format!("type \"{name}\" does not exist")).await;
            };
            let Some(at) = def.labels.iter().position(|l| *l == from) else {
                return fail_statement(state, stream, "22023", &format!("\"{from}\" is not an existing enum label")).await;
            };
            if def.labels.contains(&to) {
                return fail_statement(state, stream, "42710", &format!("enum label \"{to}\" already exists")).await;
            }
            let mut labels = def.labels.clone();
            labels[at] = to.clone();
            let new = EnumType { name: name.clone(), labels };
            change(database, state, stream, verb, &name, &new, Some((from, to))).await
        }
        TypeStatement::Rename { name, to } => {
            let Some(def) = find(&name).await else {
                return fail_statement(state, stream, "42704", &format!("type \"{name}\" does not exist")).await;
            };
            if find(&to).await.is_some() || database.has_table(&to) {
                return fail_statement(state, stream, "42710", &format!("type \"{to}\" already exists")).await;
            }
            let new = EnumType { name: to, labels: def.labels };
            change(database, state, stream, verb, &name, &new, None).await
        }
        TypeStatement::Owner { name } => {
            if find(&name).await.is_none() {
                return fail_statement(state, stream, "42704", &format!("type \"{name}\" does not exist")).await;
            }
            send_command_complete(stream, verb).await
        }
    }
}

/// A type a statement drops, and what depends on it.
#[derive(Default)]
pub(super) struct Dropping {
    /// The enum types and the domains, by name.
    pub(super) enums: Vec<String>,
    pub(super) domains: Vec<String>,
    /// The columns of them, a parent's with its partitions'.
    pub(super) columns: Vec<(String, String)>,
    pub(super) views: Vec<String>,
    /// The functions that take or give one, and what calls those.
    pub(super) routines: Vec<crate::core::rql::functions::Routine>,
}

/// `DROP TYPE` and `DROP DOMAIN` (`verb`). With `CASCADE` the columns of the
/// types go, as do the views that read those or name a type, and the domains
/// over an enum: all of it or none.
async fn drop_types<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    verb: &str,
    names: &[String],
    if_exists: bool,
    cascade: bool,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let dropping = match dependents(database, state, verb, names, if_exists, cascade).await {
        Ok(dropping) => dropping,
        Err((code, message)) => return fail_statement(state, stream, code, &message).await,
    };
    // What is said on the way is said with the statement's own completion.
    let notices = crate::core::notice::hold();
    let own_block = state.transaction.is_none();
    if own_block && let Err(e) = view_statements::open_own_block(database, state).await? {
        drop(notices);
        return fail_statement(state, stream, sqlstate_for(&e), &e).await;
    }
    let mut outcome = match Box::pin(drop_all(database, state, &dropping)).await {
        Ok(outcome) => outcome,
        Err(e) => Err(("XX000".to_string(), e.to_string())),
    };
    if own_block {
        let ended = Box::pin(end_own_block(database, state, outcome.is_ok())).await;
        if outcome.is_ok()
            && let Err((code, message)) = ended
        {
            outcome = Err((code.to_string(), message));
        }
    }
    drop(notices);
    match outcome {
        Ok(()) => send_command_complete(stream, verb).await,
        Err((code, message)) => fail_statement(state, stream, &code, &message).await,
    }
}

/// What dropping `names` drops; refused when something depends on one of
/// them and the statement does not say `CASCADE`.
async fn dependents(
    database: &Arc<Database>,
    state: &SessionState,
    verb: &str,
    names: &[String],
    if_exists: bool,
    cascade: bool,
) -> Result<Dropping, (&'static str, String)> {
    use crate::core::rql::catalog_views::pg_ident;
    use crate::core::rql::{domains, functions};
    domains::ensure_loaded(database).await;
    user_types::ensure_loaded(database).await;
    let tx = state.current_tx();
    let failed = |e: String| (sqlstate_for(&e), e);
    let enums = user_types::load(database, Some(names), tx).await.map_err(failed)?;
    let every_domain = domains::load_own(database, None, tx).await.map_err(failed)?;
    // Every type named is its owner's to drop, not the first alone.
    let rights = match state.role_rights() && !state.principal.may_administer() {
        true => match crate::core::rql::privileges::load_shared(database, tx).await {
            Ok(rows) => Some(rows),
            Err(e) => return Err(crate::core::rql::privileges::unreadable("privilege", &e.to_string())),
        },
        false => None,
    };
    let foreign = |kind: &str, name: &str| {
        rights.as_ref().is_some_and(|rows| {
            !crate::core::rql::privileges::owns(rows, &state.principal.name, &format!("@{kind}:{name}"))
        })
    };
    let mut out = Dropping::default();
    for name in names {
        let is_enum = enums.iter().any(|t| t.name == *name);
        // (An older release kept one of each under one name: the verb says
        // which is meant.)
        let is_domain = every_domain.iter().any(|d| d.name == *name) && !(is_enum && verb == "DROP TYPE");
        let kind = if is_domain { "domain" } else { "type" };
        if (kind == "domain" || is_enum) && foreign(kind, name) {
            return Err(("42501", format!("must be owner of type {name}")));
        }
        if is_domain {
            out.domains.push(name.clone());
        } else if is_enum {
            if verb == "DROP DOMAIN" {
                return Err(("42809", format!("\"{name}\" is not a domain")));
            }
            out.enums.push(name.clone());
        } else if if_exists {
            crate::core::notice::push("NOTICE", "00000", format!("type \"{name}\" does not exist, skipping"));
        } else {
            return Err(("42704", format!("type \"{name}\" does not exist")));
        }
    }
    // Without `CASCADE`, all that depends on one of them.
    let mut users: Vec<String> = Vec::new();
    let depends = |what: String, name: &str| format!("{what} depends on type {}", pg_ident(name));
    let said = |what: String| crate::core::notice::push("NOTICE", "00000", format!("drop cascades to {what}"));
    // The domains over an enum or a domain that goes.
    let going: Vec<String> = out.enums.iter().chain(&out.domains).cloned().collect();
    let found = domains::standing_over(&every_domain, &going);
    for (domain, base) in &found {
        match cascade {
            true => {
                said(format!("type {}", pg_ident(domain)));
            }
            false => users.push(depends(format!("type {}", pg_ident(domain)), base)),
        }
    }
    out.domains.extend(found.into_iter().map(|(domain, _)| domain));
    let pending = state.transaction.as_ref().map(|t| database.block_drops_pending(t.id)).unwrap_or_default();
    let of_domains = domains::domain_columns(database)
        .into_iter()
        .filter(|(table, _, d)| out.domains.contains(d) && !pending.iter().any(|p| p.eq_ignore_ascii_case(table)));
    let of_enums = live_enum_columns(database, state).into_iter().filter(|(_, _, t)| out.enums.contains(t));
    let mut columns: Vec<(String, String)> = Vec::new();
    for (table, column, ty) in of_enums.chain(of_domains) {
        if !cascade {
            users.push(depends(format!("column {} of table {}", pg_ident(&column), pg_ident(&table)), &ty));
        }
        if !columns.iter().any(|(t, c)| *t == table && *c == column) {
            columns.push((table, column));
        }
    }
    out.columns = columns;
    for name in out.enums.iter().chain(&out.domains) {
        for view in user_types::views_using(database, name, tx).await.map_err(failed)? {
            if !cascade {
                users.push(depends(format!("{} {}", view.kind.noun(), pg_ident(&view.name)), name));
                continue;
            }
            if !out.views.contains(&view.name) {
                said(format!("{} {}", view.kind.noun(), view.name));
                out.views.push(view.name.clone());
            }
        }
    }
    for routine in functions::load(database, None, tx).await.map_err(failed)? {
        let Some(ty) = out.enums.iter().chain(&out.domains).find(|name| routine.declared_with(name)) else { continue };
        let what = format!("{} {}", routine.kind.noun(), super::routine_users::signature(&routine));
        match cascade {
            true => {
                said(what);
                out.routines.push(routine);
            }
            false => users.push(depends(what, ty)),
        }
    }
    if !users.is_empty() {
        let what = match names {
            [one] => format!("type {} because other objects depend on it", pg_ident(one)),
            _ => "desired object(s) because other objects depend on them".to_string(),
        };
        return Err(("2BP01", format!("cannot drop {what}: {}", users.join("\n"))));
    }
    Ok(out)
}

/// Drops `dropping`, in the block open for it.
pub(super) async fn drop_all(database: &Arc<Database>, state: &mut SessionState, dropping: &Dropping) -> io::Result<Result<(), (String, String)>> {
    use crate::core::rql::domains;
    use crate::core::rql::privileges;
    use crate::core::rql::views::quote_ident;
    use view_statements::ColumnChange;
    let tx = state.current_tx();
    let coded = |code: &str, message: String| Ok(Err((code.to_string(), message)));
    for routine in &dropping.routines {
        if let Err(refusal) = super::routine_users::drop_with_users(database, state, routine).await? {
            return Ok(Err(refusal));
        }
    }
    // One of the views may have gone with a function.
    let mut views = dropping.views.clone();
    if !dropping.routines.is_empty() && !views.is_empty() {
        match crate::core::rql::views::load_every(database, tx).await {
            Ok(left) => views.retain(|name| left.iter().any(|v| v.name == *name)),
            Err(e) => return coded(sqlstate_for(&e), e),
        }
    }
    if !views.is_empty() {
        let order = match view_statements::drop_order(database, &views, None, true, true, tx).await {
            Ok(order) => order,
            Err((code, message)) => return coded(code, message),
        };
        if let Err(refusal) = view_statements::before_columns_change(database, state, &ColumnChange::Dropped(order)).await? {
            return Ok(Err(refusal));
        }
    }
    let altered = match without_partitions(database, state, &dropping.columns).await {
        Ok(altered) => altered,
        Err(e) => return coded(sqlstate_for(&e), e),
    };
    for (table, column) in &altered {
        let sql = format!("ALTER TABLE {} DROP COLUMN {} CASCADE", quote_ident(table), quote_ident(column));
        // The views over the column, one over a partition's among them.
        let mut tables = vec![table.as_str()];
        tables.extend(dropping.columns.iter().filter(|c| c.1 == *column && !altered.contains(*c)).map(|(t, _)| t.as_str()));
        let change = view_statements::column_change(database, &sql, &tables, None, tx).await;
        if let ColumnChange::Refused(code, message) = change {
            return coded(code, message);
        }
        let ungranted = match privileges::grants_without_column(database, table, std::slice::from_ref(column), tx).await {
            Ok(grants) => grants,
            Err(e) => return coded(sqlstate_for(&e), e),
        };
        crate::core::notice::push("NOTICE", "00000", format!("drop cascades to column {column} of table {table}"));
        if let Err(refusal) = view_statements::before_columns_change(database, state, &change).await? {
            return Ok(Err(refusal));
        }
        if let Err(e) = view_statements::run_resolved_ddl(database, state, &sql).await? {
            return coded(sqlstate_for(&e), e);
        }
        if let Err(e) = privileges::forget_grants(database, &ungranted, tx).await {
            return coded(sqlstate_for(&e), e);
        }
    }
    for name in &dropping.domains {
        if let Err(e) = domains::remove(database, name, tx).await {
            return coded(sqlstate_for(&e), e);
        }
    }
    for name in &dropping.enums {
        if let Err(e) = user_types::remove(database, name, tx).await {
            return coded(sqlstate_for(&e), e);
        }
    }
    // Who owned them goes with them.
    let domains = dropping.domains.iter().map(|name| format!("@domain:{name}"));
    let enums = dropping.enums.iter().map(|name| format!("@type:{name}"));
    let keys: Vec<String> = domains.chain(enums).map(|key| crate::auth::quote(&key)).collect();
    if !keys.is_empty()
        && let Err(e) = privileges::delete_where(database, &format!("relation IN ({})", keys.join(", ")), tx).await
    {
        return coded(sqlstate_for(&e), e);
    }
    Ok(Ok(()))
}

/// Runs `text`, an `ALTER TABLE` whose changes of type are written as the
/// actions that make them (`rql::type_changes`): all of them or none, also
/// outside a block, as the statement was one action to its client.
pub(super) async fn run_type_change<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    text: &str,
    result_formats: &[i16],
    omit_description: bool,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    if state.transaction.is_some() {
        return Box::pin(execute_single_statement_unscoped(database, state, stream, text, result_formats, omit_description)).await;
    }
    // (`BEGIN` is a statement of its own, and a read-only session's block
    // refuses the change as the session would.)
    let resolved = std::mem::take(&mut state.names_resolved);
    if let Err(e) = view_statements::open_own_block(database, state).await? {
        return fail_statement(state, stream, sqlstate_for(&e), &e).await;
    }
    state.names_resolved = resolved;
    Box::pin(trigger_exec::rest_in_own_block(database, state, stream, text, result_formats, omit_description)).await
}

/// Stores `new` in place of the type `old_name` and replaces the
/// constraint of every column holding it; `rename` changes the rows'
/// label first. All of it or none: outside a block it runs in one of its
/// own, as PostgreSQL's `ALTER TYPE` is one statement.
async fn change<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    verb: &str,
    old_name: &str,
    new: &EnumType,
    rename: Option<(String, String)>,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let own_block = state.transaction.is_none();
    if own_block {
        open_implicit_block(database, state);
    }
    let outcome = apply_change(database, state, old_name, new, rename).await?;
    if own_block && let Some(t) = state.transaction.take() {
        state.end_block_settings(&t);
        if outcome.is_err() || t.failed {
            database.block_ddl_abort(t.id).await;
            t.abort_unless_aborted(database);
            t.owner.release();
            state.advisory.end_block();
        } else if let Err((code, message)) = commit_block(database, state, t).await {
            return fail_statement(state, stream, code, &message).await;
        }
    }
    match outcome {
        Ok(()) => send_command_complete(stream, verb).await,
        Err(e) => fail_statement(state, stream, sqlstate_for(&e), &e).await,
    }
}

async fn apply_change(
    database: &Arc<Database>,
    state: &mut SessionState,
    old_name: &str,
    new: &EnumType,
    rename: Option<(String, String)>,
) -> io::Result<Result<(), String>> {
    let tx = state.current_tx();
    if let Err(e) = user_types::store(database, new, Some(old_name), tx).await {
        return Ok(Err(e));
    }
    // The views that write the type or the label, under its new name.
    if old_name != new.name || rename.is_some() {
        let views = match user_types::views_using(database, old_name, tx).await {
            Ok(views) => views,
            Err(e) => return Ok(Err(e)),
        };
        for mut view in views {
            let Some(text) = user_types::follow_type(&view.definition, old_name, &new.name, rename.as_ref()) else { continue };
            view.definition = text;
            if let Err(e) = crate::core::rql::views::store(database, &view, true, tx).await {
                return Ok(Err(e));
            }
        }
    }
    // And the domains over it, and who owns it.
    if old_name != new.name {
        use crate::core::rql::domains;
        let (old, renamed) = (format!("@type:{old_name}"), format!("@type:{}", new.name));
        if let Err(e) = crate::core::rql::privileges::rename(database, &old, &renamed, tx).await {
            return Ok(Err(e));
        }
        let every = match domains::load_own(database, None, tx).await {
            Ok(every) => every,
            Err(e) => return Ok(Err(e)),
        };
        for mut domain in every.into_iter().filter(|d| d.base_name().as_deref() == Some(old_name)) {
            let array = if domain.base.trim_end().ends_with(']') { "[]" } else { "" };
            domain.base = format!("{}{array}", crate::core::rql::views::quote_ident(&new.name));
            if let Err(e) = domains::remove(database, &domain.name, tx).await {
                return Ok(Err(e));
            }
            if let Err(e) = domains::store(database, &domain, tx).await {
                return Ok(Err(e));
            }
        }
    }
    let columns: Vec<(String, String)> = live_enum_columns(database, state)
        .into_iter()
        .filter(|(_, _, t)| t == old_name)
        .map(|(table, column, _)| (table, column))
        .collect();
    // To PostgreSQL a label's new name changes no row: no trigger of the
    // tables fires, in whose body the type's owner would run another's text.
    // (Nor one of a partition's, whose parent's rows are changed.)
    let held_off = state.triggers_suppressed.len();
    state.triggers_suppressed.extend(columns.iter().map(|(table, _)| table.clone()));
    let changed = match without_partitions(database, state, &columns).await {
        Ok(columns) => change_columns(database, state, old_name, new, rename, columns).await,
        Err(e) => Ok(Err(e)),
    };
    state.triggers_suppressed.truncate(held_off);
    changed
}

/// The part of [`apply_change`] that is each column's.
async fn change_columns(
    database: &Arc<Database>,
    state: &mut SessionState,
    old_name: &str,
    new: &EnumType,
    rename: Option<(String, String)>,
    columns: Vec<(String, String)>,
) -> io::Result<Result<(), String>> {
    for (table, column) in columns {
        let update = rename.as_ref().map(|(from, to)| {
            use crate::auth::quote;
            let col = crate::core::rql::views::quote_ident(&column);
            let array = database
                .schema_view(&table)
                .and_then(|v| v.schema().fields.iter().find(|f| f.name == column).map(|f| f.db_type == crate::core::db_type::DbType::ARRAY))
                .unwrap_or(false);
            if array {
                format!("{col} = array_replace({col}, {}, {}) WHERE {} = ANY({col})", quote(from), quote(to), quote(from))
            } else {
                format!("{col} = {} WHERE {col} = {}", quote(to), quote(from))
            }
        });
        if let Err(e) = replace_constraint(database, state, &table, &column, old_name, new, update).await? {
            return Ok(Err(e));
        }
    }
    Ok(Ok(()))
}

/// `CREATE DOMAIN`, `DROP DOMAIN`, `ALTER DOMAIN` (`core::rql::domains`).
pub(super) fn handle_domain_statement<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    parsed: Result<crate::core::rql::domains::DomainStatement, user_types::Refusal>,
) -> super::OnTheHeap<impl std::future::Future<Output = io::Result<()>>>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    Box::pin(run_domain_statement(database, state, stream, parsed))
}

/// [`handle_domain_statement`]'s work.
async fn run_domain_statement<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    parsed: Result<crate::core::rql::domains::DomainStatement, user_types::Refusal>,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    use crate::core::rql::domains::{self, DomainAlter, DomainStatement};
    let statement = match parsed {
        Ok(statement) => statement,
        Err((code, message)) => return fail_statement(state, stream, code, &message).await,
    };
    let verb = match &statement {
        DomainStatement::Create(_) => "CREATE DOMAIN",
        DomainStatement::Drop { .. } => "DROP DOMAIN",
        DomainStatement::Alter { .. } => "ALTER DOMAIN",
    };
    if read_only(state) {
        return fail_statement(state, stream, "25006", &read_only_message(verb)).await;
    }
    if let Some(t) = state.transaction.as_mut() {
        t.queried = true;
    }
    domains::ensure_loaded(database).await;
    user_types::ensure_loaded(database).await;
    let tx = state.current_tx();
    let exists = |name: &str| {
        let name = name.to_string();
        let database = database.clone();
        async move {
            let names = [name];
            domains::load(&database, Some(&names), tx).await.is_ok_and(|v| !v.is_empty())
                || user_types::load(&database, Some(&names), tx).await.is_ok_and(|v| !v.is_empty())
                || database.has_table(&names[0])
        }
    };
    match statement {
        DomainStatement::Create(mut domain) => {
            if exists(&domain.name).await {
                return fail_statement(state, stream, "42710", &format!("type \"{}\" already exists", domain.name)).await;
            }
            if let Some(base) = domain.base_name()
                && let Some(inner) = domains::load(database, Some(&[base]), tx).await.ok().and_then(|mut found| found.pop())
            {
                if domain.base.trim_end().ends_with(']') {
                    return fail_statement(state, stream, "0A000", "a domain over an array of a domain is not supported").await;
                }
                if let Some((check, _)) = domain.checks.iter().find(|(c, _)| inner.checks.iter().any(|(i, _)| i == c)) {
                    let refusal = format!("constraint \"{check}\" is one of domain \"{}\" already: give it another name", inner.name);
                    return fail_statement(state, stream, "0A000", &refusal).await;
                }
                // It begins with the default of the one it is over, and a
                // later one of that changes nothing.
                domain.default = domain.default.or(inner.default);
            } else {
                let base = domain.base.trim().trim_end_matches("[]").trim_end().to_string();
                let is_enum = match domain.base_name() {
                    Some(base) => user_types::load(database, Some(&[base]), tx).await.map_or(true, |found| !found.is_empty()),
                    None => false,
                };
                if !is_enum && let Some(message) = crate::core::rql::expr::no_such_type(&base) {
                    return fail_statement(state, stream, "42704", &message).await;
                }
            }
            match store_owned(database, state, "domain", &domain.name, |tx| domains::store(database, &domain, tx)).await? {
                Ok(()) => send_command_complete(stream, verb).await,
                Err((code, message)) => fail_statement(state, stream, code, &message).await,
            }
        }
        DomainStatement::Drop { names, if_exists, cascade } => {
            drop_types(database, state, stream, verb, &names, if_exists, cascade).await
        }
        DomainStatement::Alter { name, action } => {
            if let DomainAlter::RenameTo(to) = &action
                && exists(to).await
            {
                return fail_statement(state, stream, "42710", &format!("type \"{to}\" already exists")).await;
            }
            let own_block = state.transaction.is_none();
            if own_block {
                open_implicit_block(database, state);
            }
            let outcome = alter_domain(database, state, &name, action).await?;
            if own_block && let Some(t) = state.transaction.take() {
                state.end_block_settings(&t);
                if outcome.is_err() || t.failed {
                    database.block_ddl_abort(t.id).await;
                    t.abort_unless_aborted(database);
                    t.owner.release();
                    state.advisory.end_block();
                } else if let Err((code, message)) = commit_block(database, state, t).await {
                    return fail_statement(state, stream, code, &message).await;
                }
            }
            match outcome {
                Ok(()) => send_command_complete(stream, verb).await,
                Err((code, message)) => fail_statement(state, stream, code, &message).await,
            }
        }
    }
}

/// Whether every row of `held` (table, column) holds to `expr` over `VALUE`;
/// a NULL does.
async fn rows_hold(
    database: &Arc<Database>,
    state: &mut SessionState,
    held: &[(String, String)],
    expr: &str,
) -> io::Result<Result<(), (&'static str, String)>> {
    use crate::core::rql::views::quote_ident;
    for (table, column) in held {
        let test = crate::core::rql::domains::value_as(expr, &quote_ident(column));
        let probe = format!("SELECT 1 FROM {} WHERE NOT ({test}) LIMIT 1", quote_ident(table));
        match run_step_on(database, state, table, crate::core::rights::READ, &probe).await? {
            Ok(tag) if tag != "SELECT 0" => {
                return Ok(Err((
                    "23514",
                    format!("column \"{column}\" of table \"{table}\" contains values that violate the new constraint"),
                )));
            }
            Ok(_) => {}
            Err(e) => return Ok(Err((sqlstate_for(&e), e))),
        }
    }
    Ok(Ok(()))
}

/// `ALTER DOMAIN name action`, on the domain's row and on every column of
/// it (`domains::domain_columns`), through the session's statement path so
/// that one failure takes all of it back (the caller's block).
///
/// A new check or `NOT NULL` is tested against every column's rows before
/// anything changes, with PostgreSQL's errors (23514 `column "c" of table
/// "t" contains values that violate the new constraint`, 23502 `… contains
/// null values`). A column's own `DEFAULT` is kept: only a column with none,
/// or with the domain's, follows `SET`/`DROP DEFAULT`. `DROP NOT NULL`
/// leaves a primary key's column alone, and a column's own `NOT NULL` (its
/// [`domains::OWN_NOT_NULL`] marker).
async fn alter_domain(
    database: &Arc<Database>,
    state: &mut SessionState,
    name: &str,
    action: crate::core::rql::domains::DomainAlter,
) -> io::Result<Result<(), (&'static str, String)>> {
    use crate::core::rql::domains::{self, DomainAlter, CONSTRAINT_PREFIX};
    use crate::core::rql::views::quote_ident;
    let tx = state.current_tx();
    let every = match domains::load_own(database, None, tx).await {
        Ok(every) => every,
        Err(e) => return Ok(Err((sqlstate_for(&e), e))),
    };
    let Some(mut domain) = every.iter().find(|d| d.name == name).cloned() else {
        return Ok(Err(("42704", format!("type \"{name}\" does not exist"))));
    };
    // What a domain asks, those over it ask too; a default and a name are
    // its own.
    let outer = match &action {
        DomainAlter::SetDefault(_) | DomainAlter::DropDefault | DomainAlter::RenameTo(_) | DomainAlter::Nothing => Vec::new(),
        _ => domains::standing_over(&every, &[name.to_string()]),
    };
    let pending = state.transaction.as_ref().map(|t| database.block_drops_pending(t.id)).unwrap_or_default();
    let found: Vec<(String, String, String)> = domains::domain_columns(database)
        .into_iter()
        .filter(|(_, _, d)| d == name || outer.iter().any(|(o, _)| o == d))
        .filter(|(table, _, _)| !pending.iter().any(|p| p.eq_ignore_ascii_case(table)))
        .collect();
    let held: Vec<(String, String)> = found.iter().map(|(table, column, _)| (table.clone(), column.clone())).collect();
    let domain_of = |table: &str, column: &str| {
        found.iter().find(|(t, c, _)| t == table && c == column).map_or(name, |(_, _, d)| d.as_str())
    };
    // Every column's rows are tested, `held`; the tables altered are these.
    let columns = match without_partitions(database, state, &held).await {
        Ok(columns) => columns,
        Err(e) => return Ok(Err((sqlstate_for(&e), e))),
    };
    let check_name = |table: &str, column: &str, check: &str| format!("{CONSTRAINT_PREFIX}{}__{column}__{check}", domain_of(table, column));
    let marker = |table: &str, column: &str| format!("{CONSTRAINT_PREFIX}{}__{column}", domain_of(table, column));
    let has_constraint = |table: &str, constraint: &str| {
        database
            .schema_view(table)
            .is_some_and(|v| v.schema().checks.iter().any(|c| !c.is_deleted && c.name == constraint))
    };
    let mut statements: Vec<String> = Vec::new();
    let has_check = |d: &domains::Domain, n: &str| d.checks.iter().any(|(c, _)| c == n);
    let beside = |n: &str| {
        ("0A000", format!("a domain that \"{name}\" is over, or one over it, has a constraint \"{n}\" already: give it another name"))
    };
    let constraint_missing = |n: &str| ("42704", format!("constraint \"{n}\" of domain \"{name}\" does not exist"));

    match &action {
        DomainAlter::AddCheck { name: check, expr, not_valid } => {
            let check = check.clone().unwrap_or_else(|| domain.next_check_name());
            if has_check(&domain, &check) {
                return Ok(Err(("42710", format!("constraint \"{check}\" for domain \"{name}\" already exists"))));
            }
            if domains::has_check_beside(&every, name, &outer, &check) {
                return Ok(Err(beside(&check)));
            }
            // The rows are tested by the engine's own statement, which must
            // see them all: nothing in the check may read a table through it.
            if policy_paths::holds_a_query(expr) {
                return Ok(Err(("0A000", "cannot use subquery in check constraint".to_string())));
            }
            let read = format!("SELECT ({expr})");
            let message = "a check constraint that reads a table with row-level security is not supported";
            if let Some(refusal) = Box::pin(policy_paths::held_refusal(database, state, &[read], message)).await {
                return Ok(Err(refusal));
            }
            if !not_valid && let Err(refusal) = rows_hold(database, state, &held, expr).await? {
                return Ok(Err(refusal));
            }
            for (table, column) in &columns {
                statements.push(format!(
                    "ALTER TABLE {} ADD CONSTRAINT {} CHECK ({}){}",
                    quote_ident(table),
                    quote_ident(&check_name(table, column, &check)),
                    domains::value_as(expr, &quote_ident(column)),
                    if *not_valid { " NOT VALID" } else { "" }
                ));
                if has_constraint(table, &marker(table, column)) {
                    statements.push(format!("ALTER TABLE {} DROP CONSTRAINT {}", quote_ident(table), quote_ident(&marker(table, column))));
                }
            }
            if *not_valid {
                domain.not_valid.push(check.clone());
            }
            domain.checks.push((check, expr.clone()));
        }
        DomainAlter::DropConstraint { name: check, if_exists } => {
            if !has_check(&domain, check) {
                if *if_exists {
                    crate::core::notice::push(
                        "NOTICE",
                        "00000",
                        format!("constraint \"{check}\" of domain \"{name}\" does not exist, skipping"),
                    );
                    return Ok(Ok(()));
                }
                return Ok(Err(constraint_missing(check)));
            }
            domain.checks.retain(|(c, _)| c != check);
            domain.not_valid.retain(|c| c != check);
            for (table, column) in &columns {
                // The last check gone, the marker keeps the column known.
                if domain.checks.is_empty() && !has_constraint(table, &marker(table, column)) {
                    statements.push(format!(
                        "ALTER TABLE {} ADD CONSTRAINT {} CHECK (TRUE)",
                        quote_ident(table),
                        quote_ident(&marker(table, column))
                    ));
                }
                if has_constraint(table, &check_name(table, column, check)) {
                    statements.push(format!(
                        "ALTER TABLE {} DROP CONSTRAINT {}",
                        quote_ident(table),
                        quote_ident(&check_name(table, column, check))
                    ));
                }
            }
        }
        DomainAlter::RenameConstraint { from, to } => {
            // PostgreSQL's own wording here (`for domain d`, unquoted).
            let Some(expr) = domain.checks.iter().find(|(c, _)| c == from).map(|(_, e)| e.clone()) else {
                return Ok(Err(("42704", format!("constraint \"{from}\" for domain {name} does not exist"))));
            };
            if has_check(&domain, to) {
                return Ok(Err(("42710", format!("constraint \"{to}\" for domain {name} already exists"))));
            }
            if domains::has_check_beside(&every, name, &outer, to) {
                return Ok(Err(beside(to)));
            }
            for (table, column) in &columns {
                // A query in it, which releases before 1.3.0 let stand, was
                // answered when the column was made: the column's constraint
                // stays as it is kept.
                let text = if policy_paths::holds_a_query(&expr) {
                    let kept = database.schema_view(table).and_then(|v| {
                        let name = check_name(table, column, from);
                        v.schema().checks.iter().find(|c| !c.is_deleted && c.name == name).map(|c| c.expression.clone())
                    });
                    let Some(kept) = kept else { continue };
                    kept
                } else {
                    domains::value_as(&expr, &quote_ident(column))
                };
                statements.push(format!(
                    "ALTER TABLE {} ADD CONSTRAINT {} CHECK ({text}){}",
                    quote_ident(table),
                    quote_ident(&check_name(table, column, to)),
                    if domain.not_valid.contains(from) { " NOT VALID" } else { "" }
                ));
                if has_constraint(table, &check_name(table, column, from)) {
                    statements.push(format!(
                        "ALTER TABLE {} DROP CONSTRAINT {}",
                        quote_ident(table),
                        quote_ident(&check_name(table, column, from))
                    ));
                }
            }
            for c in domain.checks.iter_mut().map(|(c, _)| c).chain(domain.not_valid.iter_mut()).filter(|c| *c == from) {
                *c = to.clone();
            }
        }
        DomainAlter::Nothing => return Ok(Ok(())),
        DomainAlter::ValidateConstraint(check) => {
            if !has_check(&domain, check) {
                return Ok(Err(constraint_missing(check)));
            }
            if !domain.not_valid.contains(check) {
                return Ok(Ok(()));
            }
            let expr = domain.checks.iter().find(|(c, _)| c == check).map(|(_, e)| e.clone()).unwrap_or_default();
            if let Err(refusal) = rows_hold(database, state, &held, &expr).await? {
                return Ok(Err(refusal));
            }
            domain.not_valid.retain(|c| c != check);
        }
        DomainAlter::SetNotNull => {
            if domain.not_null {
                return Ok(Ok(()));
            }
            for (table, column) in &held {
                let probe = format!("SELECT 1 FROM {} WHERE {} IS NULL LIMIT 1", quote_ident(table), quote_ident(column));
                match run_step_on(database, state, table, crate::core::rights::READ, &probe).await? {
                    Ok(tag) if tag != "SELECT 0" => {
                        return Ok(Err(("23502", format!("column \"{column}\" of table \"{table}\" contains null values"))));
                    }
                    Ok(_) => {}
                    Err(e) => return Ok(Err((sqlstate_for(&e), e))),
                }
                if !columns.iter().any(|(t, c)| t == table && c == column) {
                    continue;
                }
                // Already NOT NULL, the column's own (or its key's): marked,
                // so the domain's DROP NOT NULL leaves it.
                let own = database.schema_view(table).is_some_and(|v| {
                    let schema = v.schema();
                    schema.fields.iter().any(|f| !f.is_deleted && f.name == *column)
                        && crate::core::rql::nullable::flag_field(column, &schema.fields).is_none()
                });
                let marker = domains::own_not_null_marker(domain_of(table, column), column);
                if own && !has_constraint(table, &marker) {
                    statements.push(format!("ALTER TABLE {} ADD CONSTRAINT {} CHECK (TRUE)", quote_ident(table), quote_ident(&marker)));
                }
                statements.push(format!(
                    "ALTER TABLE {} ALTER COLUMN {} SET NOT NULL",
                    quote_ident(table),
                    quote_ident(column)
                ));
            }
            domain.not_null = true;
        }
        DomainAlter::DropNotNull => {
            if !domain.not_null {
                return Ok(Ok(()));
            }
            for (table, column) in &columns {
                if domains::asks_not_null(&every, domain_of(table, column), name) {
                    continue;
                }
                let key = database.schema_view(table).is_some_and(|v| {
                    v.schema()
                        .primary_key
                        .as_deref()
                        .is_some_and(|k| k.split(',').any(|c| c.trim().trim_matches('"').eq_ignore_ascii_case(column)))
                });
                if !key && !has_constraint(table, &domains::own_not_null_marker(domain_of(table, column), column)) {
                    statements.push(format!(
                        "ALTER TABLE {} ALTER COLUMN {} DROP NOT NULL",
                        quote_ident(table),
                        quote_ident(column)
                    ));
                }
            }
            domain.not_null = false;
        }
        DomainAlter::SetDefault(_) | DomainAlter::DropDefault => {
            let new = match &action {
                DomainAlter::SetDefault(expr) => Some(expr.clone()),
                _ => None,
            };
            for (table, column) in &columns {
                let current = database.schema_view(table).and_then(|v| {
                    crate::core::rql::column_default::shown_for(column, &v.schema().defaults).map(|d| d.trim().to_string())
                });
                // The column's own default stays.
                let follows = match (&current, &domain.default) {
                    (None, _) => true,
                    (Some(c), Some(old)) => c == old.trim(),
                    (Some(_), None) => false,
                };
                if !follows || current == new {
                    continue;
                }
                statements.push(match &new {
                    Some(expr) => format!("ALTER TABLE {} ALTER COLUMN {} SET DEFAULT {expr}", quote_ident(table), quote_ident(column)),
                    None if current.is_some() => {
                        format!("ALTER TABLE {} ALTER COLUMN {} DROP DEFAULT", quote_ident(table), quote_ident(column))
                    }
                    None => continue,
                });
            }
            domain.default = new;
        }
        DomainAlter::RenameTo(to) => {
            let old = domain.name.clone();
            for (table, column) in &columns {
                let Some(view) = database.schema_view(table) else { continue };
                let prefix = format!("{CONSTRAINT_PREFIX}{old}__{column}");
                let owned: Vec<(String, String)> = view
                    .schema()
                    .checks
                    .iter()
                    .filter(|c| !c.is_deleted && (c.name == prefix || c.name.starts_with(&format!("{prefix}__"))))
                    .map(|c| (c.name.clone(), c.shown().into_owned()))
                    .collect();
                for (constraint, expression) in owned {
                    let check = &constraint[prefix.len()..];
                    let renamed = format!("{CONSTRAINT_PREFIX}{to}__{column}{check}");
                    let not_valid = check.strip_prefix("__").is_some_and(|c| domain.not_valid.iter().any(|n| n == c));
                    statements.push(format!(
                        "ALTER TABLE {} ADD CONSTRAINT {} CHECK ({expression}){}",
                        quote_ident(table),
                        quote_ident(&renamed),
                        if not_valid { " NOT VALID" } else { "" }
                    ));
                    statements.push(format!("ALTER TABLE {} DROP CONSTRAINT {}", quote_ident(table), quote_ident(&constraint)));
                }
            }
            let (from, renamed) = (format!("@domain:{old}"), format!("@domain:{to}"));
            if let Err(e) = crate::core::rql::privileges::rename(database, &from, &renamed, tx).await {
                return Ok(Err((sqlstate_for(&e), e)));
            }
            domain.name = to.clone();
        }
    }
    for sql in statements {
        if let Err(e) = view_statements::run_resolved_ddl(database, state, &sql).await? {
            return Ok(Err((sqlstate_for(&e), e)));
        }
    }
    if let Err(e) = domains::remove(database, name, tx).await {
        return Ok(Err((sqlstate_for(&e), e)));
    }
    if let Err(e) = domains::store(database, &domain, tx).await {
        return Ok(Err((sqlstate_for(&e), e)));
    }
    // The domains over it name it.
    if domain.name != name {
        for mut over in every.iter().filter(|d| d.base_name().as_deref() == Some(name)).cloned() {
            over.base = quote_ident(&domain.name);
            if let Err(e) = domains::remove(database, &over.name, tx).await {
                return Ok(Err((sqlstate_for(&e), e)));
            }
            if let Err(e) = domains::store(database, &over, tx).await {
                return Ok(Err((sqlstate_for(&e), e)));
            }
        }
    }
    Ok(Ok(()))
}

/// `CREATE`, `ALTER` and `DROP COLLATION` (`core::rql::collations`). The role
/// that makes one owns it, and it alone or a superuser changes or drops it.
pub(super) async fn handle_collation_statement<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    parsed: Result<crate::core::rql::collations::CollationStatement, user_types::Refusal>,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    use crate::core::rql::collations::{Change, CollationStatement};
    use crate::core::rql::privileges::PrivilegeStatement;
    let coded = |(code, message): user_types::Refusal| (code.to_string(), message);
    let done = match parsed {
        // An owner is given as any object's is, once the name is known.
        Ok(CollationStatement::Alter { name, change: Change::Owner(owner) }) => match collation_to_change(database, state, &name).await {
            Err(refusal) => Err(coded(refusal)),
            Ok(()) => {
                let give = PrivilegeStatement::OwnerTo { relation: format!("@collation:{name}"), owner, tag: "ALTER COLLATION" };
                return super::privilege_statements::handle_privilege_statement(database, state, stream, Ok(give)).await;
            }
        },
        // Several rows (its owner's is one), and the columns a CASCADE takes:
        // all of it or none.
        Ok(statement) => {
            let notices = crate::core::notice::hold();
            let own_block = state.transaction.is_none();
            if own_block {
                // The catalogue's own table is no part of the statement.
                crate::core::rql::collations::ensure_loaded(database).await;
                if let Err(e) = view_statements::open_own_block(database, state).await? {
                    drop(notices);
                    return fail_statement(state, stream, sqlstate_for(&e), &e).await;
                }
            }
            let mut done = match statement {
                CollationStatement::Drop { names, if_exists, cascade } => {
                    Box::pin(drop_collations(database, state, names, if_exists, cascade)).await?
                }
                CollationStatement::Alter { name, change } => alter_collation(database, state, &name, change).await.map_err(coded),
                other => run_collation_statement(database, state, other).await.map_err(coded),
            };
            if own_block {
                let ended = Box::pin(end_own_block(database, state, done.is_ok())).await;
                if let (Ok(_), Err(refusal)) = (&done, ended) {
                    done = Err(coded(refusal));
                }
            }
            drop(notices);
            done
        }
        Err(refusal) => Err(coded(refusal)),
    };
    match done {
        Ok(tag) => send_command_complete(stream, tag).await,
        Err((code, message)) => fail_statement(state, stream, &code, &message).await,
    }
}

/// Refuses the change of a collation that is not there or not the role's.
async fn collation_to_change(database: &Arc<Database>, state: &SessionState, name: &str) -> Result<(), user_types::Refusal> {
    use crate::core::rql::privileges;
    if read_only(state) {
        return Err(("25006", read_only_message("ALTER COLLATION")));
    }
    let tx = state.current_tx();
    let found = crate::core::rql::collations::load(database, Some(&[name.to_string()]), tx).await.map_err(|e| (sqlstate_for(&e), e))?;
    if found.is_empty() {
        return Err(("42704", format!("collation \"{name}\" for encoding \"UTF8\" does not exist")));
    }
    if state.role_rights() && !state.principal.may_administer() {
        let rows = privileges::load_shared(database, tx).await.map_err(|e| privileges::unreadable("privilege", &e.to_string()))?;
        if !privileges::owns(&rows, &state.principal.name, &format!("@collation:{name}")) {
            return Err(("42501", format!("must be owner of collation {name}")));
        }
    }
    Ok(())
}

/// `ALTER COLLATION` but for `OWNER TO`, in the block open for it.
async fn alter_collation(
    database: &Arc<Database>,
    state: &mut SessionState,
    name: &str,
    change: crate::core::rql::collations::Change,
) -> Result<&'static str, user_types::Refusal> {
    use crate::core::rql::collations::{self, Change};
    collation_to_change(database, state, name).await?;
    if let Some(t) = state.transaction.as_mut() {
        t.queried = true;
    }
    let tx = state.current_tx();
    match change {
        Change::Rename(to) => {
            if collations::exists(database, &to, tx).await? {
                return Err(("42710", format!("collation \"{to}\" already exists in schema \"public\"")));
            }
            let failed = |e: String| (sqlstate_for(&e), e);
            collations::rename(database, name, &to, tx).await.map_err(failed)?;
            let (old, new) = (format!("@collation:{name}"), format!("@collation:{to}"));
            crate::core::rql::privileges::rename(database, &old, &new, tx).await.map_err(failed)?;
        }
        Change::Refresh => {
            crate::core::notice::push("NOTICE", "00000", "version has not changed".to_string());
        }
        Change::Owner(_) | Change::Nothing => {}
    }
    Ok("ALTER COLLATION")
}

/// `DROP COLLATION`, in the block open for it: refused while a column was
/// given one of `names`, and with `CASCADE` those columns go too.
async fn drop_collations(
    database: &Arc<Database>,
    state: &mut SessionState,
    names: Vec<String>,
    if_exists: bool,
    cascade: bool,
) -> io::Result<Result<&'static str, (String, String)>> {
    use crate::core::rql::collations;
    let going = match collations_to_drop(database, state, names, if_exists).await {
        Ok(going) => going,
        Err((code, message)) => return Ok(Err((code.to_string(), message))),
    };
    let tx = state.current_tx();
    let failed = |e: String| (sqlstate_for(&e).to_string(), e);
    let mut used = match crate::core::rql::comments::collated(database, tx).await {
        Ok(used) => used,
        Err(e) => return Ok(Err(failed(e))),
    };
    let pending = state.transaction.as_ref().map(|t| database.block_drops_pending(t.id)).unwrap_or_default();
    used.retain(|(table, _, collation)| going.contains(collation) && !pending.iter().any(|p| p.eq_ignore_ascii_case(table)));
    if !used.is_empty() && !cascade {
        let what = match going.as_slice() {
            [one] => format!("collation {one} because other objects depend on it"),
            _ => "desired object(s) because other objects depend on them".to_string(),
        };
        let each = used.iter().map(|(table, column, collation)| format!("column {column} of table {table} depends on collation {collation}"));
        let each = each.collect::<Vec<_>>().join("\n");
        return Ok(Err(("2BP01".to_string(), format!("cannot drop {what}: {each}"))));
    }
    if !used.is_empty() {
        let columns = used.into_iter().map(|(table, column, _)| (table, column)).collect();
        let dropping = Dropping { columns, ..Dropping::default() };
        if let Err(refusal) = Box::pin(drop_all(database, state, &dropping)).await? {
            return Ok(Err(refusal));
        }
    }
    for name in going {
        if let Err(e) = collations::remove(database, &name, tx).await {
            return Ok(Err(failed(e)));
        }
        let filter = format!("relation = {}", crate::auth::quote(&format!("@collation:{name}")));
        if let Err(e) = crate::core::rql::privileges::delete_where(database, &filter, tx).await {
            return Ok(Err(failed(e)));
        }
    }
    Ok(Ok("DROP COLLATION"))
}

/// The ones of `names` that are there, which must be the role's to drop.
async fn collations_to_drop(
    database: &Arc<Database>,
    state: &mut SessionState,
    names: Vec<String>,
    if_exists: bool,
) -> Result<Vec<String>, user_types::Refusal> {
    use crate::core::rql::{collations, privileges};
    if read_only(state) {
        return Err(("25006", read_only_message("DROP COLLATION")));
    }
    if let Some(t) = state.transaction.as_mut() {
        t.queried = true;
    }
    collations::ensure_loaded(database).await;
    let tx = state.current_tx();
    let mut going: Vec<String> = Vec::new();
    for name in names {
        let found = collations::load(database, Some(std::slice::from_ref(&name)), tx).await.map_err(|e| (sqlstate_for(&e), e))?;
        match found.is_empty() {
            false if going.contains(&name) => {}
            false => going.push(name),
            true if if_exists => {
                crate::core::notice::push("NOTICE", "00000", format!("collation \"{name}\" does not exist, skipping"));
            }
            true => return Err(("42704", format!("collation \"{name}\" for encoding \"UTF8\" does not exist"))),
        }
    }
    if state.role_rights() && !state.principal.may_administer() {
        let rows = privileges::load_shared(database, tx).await.map_err(|e| privileges::unreadable("privilege", &e.to_string()))?;
        let mine = |name: &String| privileges::owns(&rows, &state.principal.name, &format!("@collation:{name}"));
        if let Some(name) = going.iter().find(|name| !mine(name)) {
            return Err(("42501", format!("must be owner of collation {name}")));
        }
    }
    Ok(going)
}

async fn run_collation_statement(
    database: &Arc<Database>,
    state: &mut SessionState,
    statement: crate::core::rql::collations::CollationStatement,
) -> Result<&'static str, user_types::Refusal> {
    use crate::core::rql::collations::{self, Collation, CollationStatement};
    use crate::core::rql::privileges;
    let verb = "CREATE COLLATION";
    if read_only(state) {
        return Err(("25006", read_only_message(verb)));
    }
    if let Some(t) = state.transaction.as_mut() {
        t.queried = true;
    }
    collations::ensure_loaded(database).await;
    let tx = state.current_tx();
    let failed = |e: String| (sqlstate_for(&e), e);
    let key = |name: &str| format!("@collation:{name}");
    let made = match statement {
        CollationStatement::Create { collation, if_not_exists } => (collation, if_not_exists),
        CollationStatement::Copy { name, from, if_not_exists } => {
            let from = collations::named(database, &from, tx).await?;
            (Collation { name, ..from }, if_not_exists)
        }
        // (Answered before this.)
        CollationStatement::Drop { .. } | CollationStatement::Alter { .. } => return Ok(verb),
    };
    let (collation, if_not_exists) = made;
    if collations::exists(database, &collation.name, tx).await? {
        if !if_not_exists {
            return Err(("42710", format!("collation \"{}\" already exists", collation.name)));
        }
        crate::core::notice::push("NOTICE", "42710", format!("collation \"{}\" already exists, skipping", collation.name));
        return Ok(verb);
    }
    collations::store(database, &collation, tx).await.map_err(failed)?;
    let owner = privileges::AclRow {
        relation: key(&collation.name),
        grantee: state.principal.name.clone(),
        privilege: "OWNER".to_string(),
        grantor: state.principal.name.clone(),
        grantable: false,
    };
    privileges::put(database, &owner, tx).await.map_err(failed)?;
    Ok(verb)
}
