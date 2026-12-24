//! `ALTER TABLE` of a column-only table that gives its rows a value they did
//! not have: a column added with a `DEFAULT`, a generated column, a column of
//! another type, a generated column of another expression.
//!
//! One value for every row is noted once (`store::fills`) and no row is
//! written. Values that differ from row to row are computed over the rows,
//! a row group at a time, and written as new groups by the statement's
//! transaction ([`rewrite`]); the memory it takes is a group's, the disk that
//! of both copies until it has ended.
//!
//! Either runs in a block that keeps the table's schema files aside
//! (`database::block_ddl`), a client's or one of the statement's own
//! ([`takes_a_block`]): the schema goes back with the groups.

use super::repeated::{applies_an_entry, differs_by_row, draws, for_the_others, repeats};
use super::*;
use crate::core::columnar::store;
use crate::core::rql::column_default::ColumnDefault;
use crate::core::rql::lexer_alter::{AlterAction, AlterTable};
use crate::core::rql::lexer_ct::CreateTable;
use crate::core::storage_providers::backend::DbStorageProvider;

type DbTable = crate::core::row::table::Table<DbStorageProvider>;

/// The rows reshaped at a time.
const BATCH: usize = 4096;

fn says_null(expression: Option<&str>) -> bool {
    expression.is_none_or(|e| e.trim().eq_ignore_ascii_case("NULL"))
}

/// Whether `plan` may have to compute or note a value for the rows there are.
fn needs_rows(plan: &AlterTable) -> bool {
    match &plan.action {
        AlterAction::AddColumn { nullable, default, generated, .. } => {
            !nullable || generated.is_some() || !says_null(default.as_deref())
        }
        AlterAction::AlterColumn { detail, .. } => retypes(detail).is_some() || set_expression::clause(detail).is_some(),
        _ => false,
    }
}

/// What follows `TYPE` in an `ALTER COLUMN`'s text.
fn retypes(detail: &str) -> Option<&str> {
    let detail = detail.trim_start();
    crate::core::sql_scan::starts_with_keyword(detail, "TYPE").then(|| &detail["TYPE".len()..])
}

tokio::task_local! {
    /// The statement runs in the block [`takes_a_block`] asked for.
    static IN_ITS_BLOCK: ();
}

/// Whether the statement of `plans` is to run in a block of its own first:
/// it needs the rows of a column-only table, and no block keeps the table's
/// files aside (a statement a peer sent, or one of an embedded server).
///
/// In an entry of a Raft group's log, also what only moves the waiting rows
/// out of the way of a new layout: the entry may have changed those rows
/// before, and no transaction but its own can move them then.
pub(super) fn takes_a_block<'a>(database: &Database, plans: impl Iterator<Item = &'a AlterTable>, tx: TxId) -> bool {
    let (mut leaves, mut table) = (false, None);
    let applied = applies_an_entry(database, tx);
    let moves = |plan: &AlterTable| applied && matches!(plan.action, AlterAction::AddColumn { .. } | AlterAction::AlterColumn { .. });
    for plan in plans.filter(|plan| needs_rows(plan) || plan.action.leaves_column_only() || moves(plan)) {
        leaves |= plan.action.leaves_column_only();
        table = Some(&plan.table_name);
    }
    let Some(table) = table else { return false };
    if !rows_go_to_groups(database, tx)
        || IN_ITS_BLOCK.try_with(|_| ()).is_ok()
        || !database.schema_view(table).is_some_and(|v| v.schema().special.is_column_only())
    {
        return false;
    }
    let name = database.resolve_key(table);
    let name = name.as_deref().unwrap_or(table);
    if leaves { !database.block_holds_groups(name) } else { !database.block_holds_rows(name) }
}

/// Refuses, before anything is done, a statement of `plans` that needs the
/// rows of a column-only table its own transaction has changed, where a block
/// of the statement's own does it here ([`takes_a_block`]) or on a peer that
/// runs the statement again: that block does not see those rows, and would
/// leave them in the old layout. (A member of a Raft group runs it in the
/// transaction of the entry, which does.)
pub(super) fn after_own_changes(database: &Database, plans: &[(AlterTable, bool)], tx: TxId) -> Result<(), String> {
    if !plans.iter().any(|(plan, _)| needs_rows(plan) || plan.action.leaves_column_only())
        || !rows_go_to_groups(database, tx)
        || IN_ITS_BLOCK.try_with(|_| ()).is_ok()
        // (Refused where it was written.)
        || database.replication.is_applying(tx)
        || applies_an_entry(database, tx)
    {
        return Ok(());
    }
    let by_a_peer = database.replication.is_active() && !crate::replication::Replication::is_local_only();
    if !by_a_peer && !takes_a_block(database, plans.iter().map(|(plan, _)| plan), tx) {
        return Ok(());
    }
    let Some(owner) = owner() else { return Ok(()) };
    for (plan, _) in plans {
        let table = &plan.table_name;
        if !database.schema_view(table).is_some_and(|v| v.schema().special.is_column_only()) {
            continue;
        }
        let name = database.resolve_key(table);
        let name = name.as_deref().unwrap_or(table);
        if database.row_locks.table_locks().holds(owner.owner, name).contains(TableMode::RowExclusive) {
            return Err(format!(
                "0A000: this ALTER TABLE of column-only table \"{table}\" is not supported in a transaction that has changed the table \
                 before: run it in a transaction of its own"
            ));
        }
    }
    Ok(())
}

/// Puts a column-only table's change to a row table before the other actions
/// of its `ALTER TABLE`: what they do is done to the row table then.
pub(super) fn leave_first(database: &Database, plans: &mut Vec<(AlterTable, bool)>) {
    let Some(at) = plans.iter().position(|(plan, _)| plan.action.leaves_column_only()) else { return };
    if at > 0 && database.schema_view(&plans[at].0.table_name).is_some_and(|v| v.schema().special.is_column_only()) {
        let first = plans.remove(at);
        plans.insert(0, first);
    }
}

/// Writes the rows of `table_name`'s row groups back into its row files, for
/// the statement of `tx` that makes it a row table.
pub(super) async fn write_back(database: &Arc<Database>, table_name: &str, tx: TxId) -> Result<(), String> {
    let table = held_column_only(database, table_name).await?;
    if !store::leave::any_group(&*table).await.map_err(|e| e.to_string())? {
        return Ok(());
    }
    if !database.block_holds_groups(table_name) {
        return Err(format!(
            "0A000: changing the access method of column-only table \"{table_name}\" is not supported here: nothing keeps its row groups aside"
        ));
    }
    // The rows change place, not what they are: no change stream and no
    // member of a Raft group is told.
    store::carried::carried(store::leave::write_back(&*table, tx)).await.map(|_| ()).map_err(|e| e.to_string())
}

/// Runs `sql` in a block of its own, which commits when it succeeds.
///
/// `None` where `tx` applies an entry of a Raft group's log: it is the block
/// then, and keeps the files aside itself, so that the change and the entry's
/// applied index commit together. In a block of its own the change could
/// outlive a crash that the index did not, and the entry, applied again,
/// would find it there. The caller goes on.
pub(super) async fn in_a_block(database: &Arc<Database>, sql: &str, table: &str, tx: TxId) -> Option<Vec<u8>> {
    if applies_an_entry(database, tx) {
        let root = database.transactions.top_level(tx);
        return match Box::pin(database.block_ddl_prepare(root, sql)).await {
            Ok(true) => None,
            Ok(false) => Some(ddl_error(&format!(
                "0A000: this ALTER TABLE of a column-only table is not supported here: nothing keeps its files aside: {sql}"
            ))),
            Err(e) => Some(ddl_error(&e)),
        };
    }
    let run = crate::pgwire::declared_partition_statements::analytics::alter_in_own_block(database, sql);
    Some(match Box::pin(IN_ITS_BLOCK.scope((), for_the_others(database, table, tx, run))).await {
        Ok(()) => ddl_ok(0),
        Err((_, e)) => ddl_error(&e),
    })
}

/// The rows `tx` sees in `table`'s row groups.
async fn in_groups(table: &DbTable, tx: TxId) -> Result<u64, String> {
    let seen = table.visibility_now_for(tx);
    store::anew::rows_seen(table, &seen).await.map_err(|e| e.to_string())
}

/// What an action of an `ALTER TABLE` finds before it begins: how many rows
/// it has to do something about, those that wait in the row files out of the
/// way of a new layout. `slots` are the row files', dead ones too: how many
/// of those there are differs from one member of a Raft group to another, so
/// what is refused or rewritten goes by the rows `tx` sees.
///
/// What the leader refuses is not asked again of an entry of its log.
///
/// 0 for a column added that is NULL in every row there is: a group without
/// it reads so.
pub(super) async fn begin(database: &Arc<Database>, plan: &AlterTable, table: &Arc<DbTable>, slots: u64, tx: TxId) -> Result<u64, String> {
    let name = &plan.table_name;
    let asked = !applies_an_entry(database, tx);
    match &plan.action {
        AlterAction::AddColumn { name: column, nullable, default, generated, json, .. } => {
            // (`stores_json_whole` has it stored whole here.)
            if *json && rows_go_to_groups(database, tx) {
                return Err("0A000: a JSON column kept in a table of its own is not supported on a column-only table".to_string());
            }
            // A column that is there already changes nothing.
            if table.schema.fields.iter().any(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(column)) {
                return Ok(0);
            }
            let expression = default.as_deref().filter(|e| !says_null(Some(*e)));
            let is_null = *nullable && expression.is_none() && generated.is_none();
            // (Where rows stay in the row files, what is there is asked of
            // those files alone.)
            if !rows_go_to_groups(database, tx) {
                if !is_null && in_groups(table, tx).await? + slots > 0 {
                    return Err(not_in_a_group(name));
                }
                return Ok(slots);
            }
            let there = seen(table, slots, tx).await?;
            if there > 0
                && repeats(database, name, tx)
                && expression.is_some_and(|e| differs_by_row(database, e))
            {
                // (What the clock gives is one value: `one_value`.)
                return Err(format!(
                    "0A000: adding column \"{column}\" with a DEFAULT that gives each row another value is not supported on column-only \
                     table \"{name}\" while it is replicated: every node would compute its own. Add it without the DEFAULT, fill it with \
                     an UPDATE, then ALTER COLUMN … SET DEFAULT"
                ));
            }
            if asked && generated.is_some() && !AddedGenerated::computes(column) && there > 0 {
                return Err(format!(
                    "0A000: adding column \"{column}\", which the server keeps beside another, is not supported on column-only table \
                     \"{name}\" while it has rows"
                ));
            }
            Box::pin(move_ahead_of_layout(database, name, table, tx))
                .await
                .map_err(|e| format!("the rows waiting in \"{name}\" could not be moved into its row groups: {e}"))?;
            if is_null {
                return Ok(0);
            }
            let there = in_groups(table, tx).await?;
            // Rows that only the block's own snapshot sees still are given
            // the value too: it goes on reading them.
            match kept_snapshot(database, tx).filter(|_| there == 0 && (expression.is_some() || generated.is_some())) {
                Some(before) => store::anew::rows_seen(table, &before).await.map_err(|e| e.to_string()),
                None => Ok(there),
            }
        }
        AlterAction::AlterColumn { detail, .. } if retypes(detail).is_some() => {
            let there = seen(table, slots, tx).await?;
            // `USING random()`, computed by each node for itself.
            let using = crate::core::rql::join::find_keyword(detail, "USING", 0).map(|at| &detail[at..]);
            if there > 0 && repeats(database, name, tx) && using.is_some_and(|e| draws(database, e)) {
                return Err(format!(
                    "0A000: ALTER COLUMN … TYPE … USING an expression that gives each row another value is not supported on column-only \
                     table \"{name}\" while it is replicated: every node would compute its own"
                ));
            }
            if there == 0 {
                // Changed in place then, and an older snapshot may still see
                // rows of the old type.
                leave_behind(database, name, table, tx).await?;
                mark_layout(database, name, table, tx);
            }
            Ok(there)
        }
        AlterAction::AlterColumn { detail, .. } if set_expression::clause(detail).is_some() => {
            let there = seen(table, slots, tx).await?;
            if there == 0 {
                leave_behind(database, name, table, tx).await?;
            }
            Ok(there)
        }
        _ => Ok(slots),
    }
}

/// Has the block of `tx`, when it keeps its snapshot, no longer see the rows
/// of `table` that others deleted since, for a change that would write every
/// row again and finds none: PostgreSQL's block sees none then either.
async fn leave_behind(database: &Arc<Database>, name: &str, table: &DbTable, tx: TxId) -> Result<(), String> {
    if !database.block_holds_rows(name) {
        return Ok(());
    }
    let Some(before) = kept_snapshot(database, tx) else { return Ok(()) };
    let now = table.visibility_now_for(tx);
    Box::pin(store::apart::leave_behind(table, tx, &before, &now)).await.map_err(|e| e.to_string())
}

/// The rows `tx` sees in `table`, those that wait in its row files counted
/// as one.
async fn seen(table: &DbTable, slots: u64, tx: TxId) -> Result<u64, String> {
    let waits = slots > 0 && store::stored::any_waiting(table, &table.visibility_now_for(tx)).await.map_err(|e| e.to_string())?;
    Ok(in_groups(table, tx).await? + u64::from(waits))
}

/// Whether column-only table `name` has a row that `tx` sees; the caller
/// holds ACCESS EXCLUSIVE.
pub(super) async fn has_rows(database: &Arc<Database>, name: &str, tx: TxId) -> Result<bool, String> {
    let slots = database.rows_len_held(name).await.map_err(|e| e.to_string())?;
    match database.relation(name) {
        Some(crate::core::database::relation::Relation::Plain(table)) => Ok(seen(&table, slots, tx).await? > 0),
        _ => Err(format!("relation \"{name}\" does not exist")),
    }
}

fn not_in_a_group(table: &str) -> String {
    format!(
        "0A000: rewriting the rows of column-only table \"{table}\" is not supported yet: they wait in its row \
         files until every member of the Raft group runs 1.2.10"
    )
}

/// What an added column is given in the rows there are, when that is one
/// value for all of them and may be noted: its default, or for one that
/// reads a table the constant it gave. `None` when the rows are to be
/// written again.
pub(super) async fn one_value(
    database: &Arc<Database>,
    table: &str,
    column: &str,
    db_type: &crate::core::db_type::DbType,
    default: Option<&str>,
    written: Option<&String>,
    tx: TxId,
) -> Result<Option<ColumnDefault>, String> {
    let Some(expression) = default.filter(|e| !says_null(Some(*e))) else { return Ok(None) };
    let declared = ColumnDefault {
        column: column.to_string(),
        expression: expression.to_string(),
        written: written.cloned(),
        is_deleted: false,
        identity: None,
    };
    let field = crate::core::row::schema::SchemaField::new(column.to_string(), db_type.clone(), db_type.get_size(), 0, u64::MAX, false);
    let mut filled = crate::core::rql::table_defaults::for_existing_rows(database, &declared, &field, tx).await?;
    // A function may read the clock, which the peers are not to ask again.
    if filled.is_none() && repeats(database, table, tx) {
        filled = super::repeated::one_for_all(database, table, &declared, &field)?;
    }
    if filled.is_none() && (differs_by_row(database, expression) || written.is_some_and(|w| differs_by_row(database, w))) {
        return Ok(None);
    }
    let literal = crate::core::rql::column_default::value_for_row(filled.as_ref().unwrap_or(&declared), db_type, database.id)?;
    if !store::fills::may_note(literal.len()) {
        return Ok(None);
    }
    // The peers are sent a value that was read from a table.
    if let Some(filled) = &filled {
        let _ = FILLED_COLUMNS.try_with(|f| f.borrow_mut().push((filled.column.clone(), filled.expression.clone())));
    }
    Ok(Some(filled.unwrap_or(declared)))
}

/// Notes what the rows of `table_name` have in `column`, which was added to
/// its schema a moment ago: the value `given` gives, or NULL.
pub(super) async fn note(database: &Arc<Database>, table_name: &str, column: &str, given: Option<ColumnDefault>, tx: TxId) -> Result<(), String> {
    if !rows_go_to_groups(database, tx) {
        return Ok(());
    }
    let table = held_column_only(database, table_name).await?;
    let schema = &table.schema.fields;
    let Some(field) = schema.iter().find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(column)) else { return Ok(()) };
    let row = match given {
        None => None,
        Some(given) => {
            // As a row written again would have it.
            let mut only = vec![field.clone()];
            only.extend(crate::core::rql::nullable::flag_field(&field.name, schema).cloned());
            let row = rewrite_payload(table_name, &only, &[given], &[], database.id)?;
            let mut loading = store::Loading::new(&*table);
            loading.push(&row).map_err(|e| e.to_string())?;
            loading.encode().map_err(|e| e.to_string())?
        }
    };
    store::fills::note(&*table, field, row.as_ref(), tx).await.map_err(|e| e.to_string())
}

/// What the reading of the old schema leaves for the filling of the new one.
struct Plan<F> {
    reshape: F,
    old: crate::core::row::schema::TableSchema,
    ordered: Vec<crate::core::row::schema::SchemaField>,
    carried_indexes: Vec<(crate::core::index::IndexDecl, Vec<Option<String>>)>,
    carried_path_indexes: Vec<crate::core::rql::path_index::PathIndex>,
    defaults: Vec<ColumnDefault>,
    added: AddedGenerated,
}

/// [`rewrite_rows_filling`] of a column-only table: `reshape` is given the
/// rows some at a time, each time with a definition made anew, and once
/// without any for the definition the table is to have.
///
/// The versions `tx` does not see any more are left behind in their groups:
/// a snapshot that might see them is refused from here on
/// (`move_ahead_of_layout`).
pub(super) async fn rewrite<F>(
    database: &Arc<Database>,
    table_name: &str,
    tx: TxId,
    filled: Option<ColumnDefault>,
    reshape: F,
) -> Result<(), String>
where
    F: FnMut(&mut CreateTable, RewrittenVersions) -> Result<RewrittenVersions, String>,
{
    if !rows_go_to_groups(database, tx) {
        return Err(not_in_a_group(table_name));
    }
    if !database.block_holds_rows(table_name) {
        return Err(format!(
            "0A000: rewriting the rows of column-only table \"{table_name}\" is not supported here: nothing keeps its files aside"
        ));
    }
    {
        let table = held_column_only(database, table_name).await?;
        if let Some(what) = column_only_obstacle(&table.schema) {
            return Err(format!(
                "0A000: rewriting the rows of column-only table \"{table_name}\" is not supported while it has {what}: drop it first and \
                 add it back"
            ));
        }
        Box::pin(move_ahead_of_layout(database, table_name, &table, tx)).await?;
        let seen = table.visibility_now_for(tx);
        store::refuse_undecided(&*table, &seen).await.map_err(|e| e.to_string())?;
    }
    database.check_recreatable(table_name).map_err(|e| format!("cannot rewrite '{table_name}': {e}"))?;
    database
        .rewrite_table(
            table_name,
            move |old| async move {
                let old = old.schema.clone();
                let mut ordered: Vec<crate::core::row::schema::SchemaField> =
                    old.fields.iter().filter(|f| !f.is_deleted).cloned().collect();
                ordered.sort_by_key(|f| f.write_order);
                let (mut definition, carried_indexes, carried_path_indexes) = rewrite_definition(&old, &ordered);
                definition.special = old.special;
                let mut reshape = reshape;
                reshape(&mut definition, RewrittenVersions::default())?;
                let defaults = defaults_for_rows(&definition.defaults, filled);
                let added = AddedGenerated::of(&definition, &ordered, &old.generated);
                Ok((definition, Plan { reshape, old, ordered, carried_indexes, carried_path_indexes, defaults, added }))
            },
            |plan: &Plan<F>, created| {
                let io_schema = created.io_schema.clone();
                let fields = created.schema.fields.to_vec();
                carry_rewrite_indexes(io_schema, fields, plan.carried_indexes.clone(), plan.carried_path_indexes.clone())
            },
            |plan, table| {
                // The rows are what they were: no change stream is told, and
                // each member of a Raft group writes its own again.
                store::carried::carried(fill(database.clone(), plan, table, tx))
            },
        )
        .await
        .map_err(|failure| format!("{failure}"))?;
    // The table was written to by `tx`: its lock goes on to the end.
    database.table_for(table_name, owner(), TableMode::RowExclusive).await?;
    if let Some(crate::core::database::relation::Relation::Plain(table)) = database.relation_for(table_name, owner(), TableMode::AccessExclusive).await? {
        store::reclaim_soon(table);
    }
    Ok(())
}

/// Writes every row of the old groups again into `table`, whose files are
/// the new schema's and still name those groups.
async fn fill<F>(database: Arc<Database>, mut plan: Plan<F>, table: Arc<DbTable>, tx: TxId) -> Result<(), String>
where
    F: FnMut(&mut CreateTable, RewrittenVersions) -> Result<RewrittenVersions, String>,
{
    use crate::core::mvcc::transaction::NO_TX;
    let table_name = table.schema.name.clone();
    let schema = table.schema.fields.clone();
    let computed = plan.added.compile(&schema)?;
    // (The keys are looked at in the end: `keys_hold`.)
    let mut judged = set_expression::Judged::of(&plan.added.changed, &table.schema, false);
    let seen = table.visibility_now_for(tx);
    // Each value by its column's name, as `read_rewrite_versions` gives it.
    let names: std::collections::HashMap<u32, String> = plan.ordered.iter().map(|f| (f.write_order as u32, f.name.clone())).collect();
    let said = |e: std::io::Error| e.to_string();
    let mut before = store::anew::Before::of(&*table, &plan.old.fields, &seen).await.map_err(said)?;
    let mut loading = store::Loading::new(&*table);
    let mut cell = Vec::new();
    let mut n = 0;
    while let Some(group) = before.next(&*table).await.map_err(said)? {
        let mut at = 0;
        while at < group.len() {
            let mut versions = RewrittenVersions::default();
            let end = group.len().min(at + BATCH);
            for i in at..end {
                let Some(row) = before.row(&group, i, &mut cell) else { continue };
                let values = row
                    .columns_writing_data
                    .into_iter()
                    .filter_map(|c| names.get(&c.write_order).map(|name| (name.clone(), c.data, c.column_type)))
                    .collect();
                versions.push(RewrittenVersion { xmin: tx, xmax: NO_TX, values })?;
            }
            at = end;
            let (mut definition, _, _) = rewrite_definition(&plan.old, &plan.ordered);
            for version in (plan.reshape)(&mut definition, versions)? {
                fill_goes_on(n)?;
                n += 1;
                let mut row = rewrite_payload(&table_name, &schema, &plan.defaults, &version.values, database.id)?;
                plan.added.fill(&computed, &table_name, &schema, &mut row, NO_TX)?;
                if let Some(judged) = &mut judged {
                    judged.row(&row, NO_TX, database.id)?;
                }
                loading.push(&row).map_err(said)?;
                if loading.full() {
                    let full = std::mem::replace(&mut loading, store::Loading::new(&*table));
                    if let Some(group) = full.encode().map_err(said)? {
                        store::anew::add_again(&*table, group, tx).await.map_err(said)?;
                    }
                }
            }
            tokio::task::yield_now().await;
        }
    }
    if let Some(group) = loading.encode().map_err(said)? {
        store::anew::add_again(&*table, group, tx).await.map_err(said)?;
    }
    // The new groups are there, and the old ones not yet dropped.
    crate::core::database::rewrite::point(&database, "mid_fill")?;
    fill_goes_on(0)?;
    before.drop_as(&*table, &seen, tx).await.map_err(said)?;
    if kept_snapshot(&database, tx).is_some() {
        // All that is left for its block are the rows written now.
        store::apart::hide_gone(&*table, tx, &seen).await.map_err(said)?;
    }
    keys_hold(&table, &plan.old, tx).await
}

/// Whether the rows written again have each of `table`'s keys once: a type
/// or a `USING` may have made two values one, in rows far apart, of which
/// `reshape` was given some at a time. The groups of before are dropped by
/// now, so that `tx` sees the new ones alone. What says where a key lies is
/// made of a group when it is first asked for (`store::keys`), so nothing
/// else is to be written for the new ones.
async fn keys_hold(table: &DbTable, old: &crate::core::row::schema::TableSchema, tx: TxId) -> Result<(), String> {
    let live = |schema: &crate::core::row::schema::TableSchema| schema.fields.iter().filter(|f| !f.is_deleted).count();
    // A column was added, and no value there was before is another.
    if !table.has_keys() || live(&table.schema) > live(old) {
        return Ok(());
    }
    let now = table.visibility_now_for(tx);
    for (fields, columns, _) in table.keys_checked() {
        let fields: Vec<crate::core::row::schema::SchemaField> = fields.into_iter().cloned().collect();
        if store::keys::repeated_there(table, &fields, &now).await.map_err(|e| e.to_string())?.is_some() {
            return Err(held_twice(&table.schema.name, &columns));
        }
    }
    Ok(())
}
