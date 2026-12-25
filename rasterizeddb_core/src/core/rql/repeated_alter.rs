//! An `ALTER TABLE` that other nodes make again from its text: each over
//! files of its own, where rows that were deleted may still be or be gone.
//! What the statement refuses, and how it lays the table out, goes by what
//! is the same on all of them: the rows its transaction sees and the schema.

use super::*;
use crate::core::row::schema::SchemaField;
use crate::core::rql::column_default::ColumnDefault;

/// Whether `tx` applies an entry of a Raft group's log.
pub(super) fn applies_an_entry(database: &Database, tx: TxId) -> bool {
    #[cfg(feature = "sharding_raft")]
    return crate::core::shard::raft_apply::is_applying(database.id, tx);
    #[cfg(not(feature = "sharding_raft"))]
    {
        let _ = (database, tx);
        false
    }
}

tokio::task_local! {
    /// What [`is_logged`] and [`repeats`] say of a statement that runs in a
    /// block of its own ([`for_the_others`]).
    static FOR_THE_OTHERS: (bool, bool);
}

/// Runs `block`, in which the statement of `tx` changes `table`. The block is
/// this node's alone and the statement is what the others are sent, so what
/// they could not repeat is refused in the block too.
#[cfg(any(feature = "columnar", feature = "sharding_raft"))]
pub(super) fn for_the_others<F: std::future::Future>(
    database: &Database,
    table: &str,
    tx: TxId,
    block: F,
) -> impl std::future::Future<Output = F::Output> + use<F> {
    FOR_THE_OTHERS.scope((is_logged(database, table, tx), repeats(database, table, tx)), block)
}

/// Runs `sql`, an `ALTER TABLE` of several changes (`plans`) that a Raft
/// group is sent, in a block of its own where none has it: a statement of the
/// native protocol. One that failed at its second change left the first
/// here, and no other member was told.
///
/// `None`: it is not one, and the caller goes on.
#[cfg(feature = "sharding_raft")]
pub(super) async fn in_a_block(
    database: &Arc<Database>,
    sql: &str,
    plans: &[(crate::core::rql::lexer_alter::AlterTable, bool)],
    tx: TxId,
) -> Option<Vec<u8>> {
    use crate::core::mvcc::owner::OwnerKind;
    let table = plans.first()?.0.table_name.as_str();
    if plans.iter().filter(|(_, inline)| !inline).count() < 2
        || FOR_THE_OTHERS.try_with(|_| ()).is_ok()
        || !is_logged(database, table, tx)
        // (Its transaction is the statement's own, and not a block that the
        // statement opened, whose rows another would not see.)
        || !owner().is_some_and(|o| {
            matches!(o.kind, OwnerKind::Statement | OwnerKind::Native) && o.owner.id() == database.transactions.top_level(tx)
        })
        || database.block_keeps_rows(table)
    {
        return None;
    }
    let run = crate::pgwire::declared_partition_statements::analytics::alter_in_own_block(database, sql);
    Some(match Box::pin(for_the_others(database, table, tx, run)).await {
        Ok(()) => ddl_ok(0),
        Err((_, e)) => ddl_error(&e),
    })
}

/// Runs `sql`, one `ALTER TABLE` that becomes several (a `search_text` column,
/// one of a case-insensitive collation), in a block of its own where none has
/// it, whoever sent it: what the first ones made stayed when a later one
/// failed.
///
/// `None`: a block has it, or it is an entry of a log, and the caller goes on.
#[cfg(any(feature = "columnar", feature = "sharding_raft"))]
pub(super) async fn steps_in_a_block(database: &Arc<Database>, sql: &str, tx: TxId) -> Option<Vec<u8>> {
    use crate::core::mvcc::owner::OwnerKind;
    let plain = crate::core::sql_scan::plain_schema_change(sql);
    let (table, _) = crate::core::rql::lock_set::statement_lock_set(plain.as_deref().unwrap_or(sql)).into_iter().next()?;
    if FOR_THE_OTHERS.try_with(|_| ()).is_ok()
        || applies_an_entry(database, tx)
        // (As in [`in_a_block`].)
        || !owner().is_some_and(|o| {
            matches!(o.kind, OwnerKind::Statement | OwnerKind::Native) && o.owner.id() == database.transactions.top_level(tx)
        })
        || database.block_keeps_rows(&table)
    {
        return None;
    }
    let run = crate::pgwire::declared_partition_statements::analytics::alter_in_own_block(database, sql);
    Some(match Box::pin(for_the_others(database, &table, tx, run)).await {
        Ok(()) => ddl_ok(0),
        Err((_, e)) => ddl_error(&e),
    })
}

/// Whether the members of a Raft group are sent what `tx` does to the schema
/// of `table`: nothing of a temporary table, nor of an entry being applied.
fn is_logged(database: &Database, table: &str, tx: TxId) -> bool {
    if let Ok((logged, _)) = FOR_THE_OTHERS.try_with(|told| *told) {
        return logged;
    }
    #[cfg(feature = "sharding_raft")]
    {
        let name = database.resolve_key(table);
        return crate::core::shard::capture::sends(database.id, tx, name.as_deref().unwrap_or(table));
    }
    #[cfg(not(feature = "sharding_raft"))]
    {
        let _ = (database, table, tx);
        false
    }
}

/// Whether other nodes are to make this change of `table` by running the
/// statement again.
pub(super) fn repeats(database: &Database, table: &str, tx: TxId) -> bool {
    if let Ok((_, repeated)) = FOR_THE_OTHERS.try_with(|told| *told) {
        return repeated;
    }
    if is_logged(database, table, tx) {
        return true;
    }
    database.replication.is_active()
        && !database.replication.is_applying(tx)
        && !crate::replication::Replication::is_local_only()
        && !table.starts_with(crate::core::rql::cte::TEMP_TABLE_PREFIX)
}

/// Whether the change is made as every member of a Raft group makes it, by
/// the rows and the schema: on the leader, and for an entry of a leader that
/// did ([`crate::core::shard::entry_text`]). An entry without that mark is
/// applied as before there was one.
pub(super) fn as_every_member(database: &Database, table: &str, tx: TxId) -> bool {
    if is_logged(database, table, tx) {
        return true;
    }
    #[cfg(feature = "sharding_raft")]
    return applies_an_entry(database, tx) && crate::core::shard::entry_text::by_the_rows();
    #[cfg(not(feature = "sharding_raft"))]
    false
}

/// Whether a row that `tx` has deleted may be one again once a rewrite of
/// `table` has left it out. Not where the files it was in come back with it:
/// a block keeps them aside. Nor in an entry of a log, whose transaction the
/// leader has committed.
pub(super) fn gone_may_return(database: &Database, table: &str, tx: TxId) -> bool {
    !applies_an_entry(database, tx) && !database.block_keeps_rows(table)
}

/// Whether the columns of `fields` would be numbered otherwise in a table
/// made anew: one was dropped, or a number was left out. A column added in
/// place comes after the largest number there is, one added by a rewrite
/// after those of the columns that are left.
pub(super) fn has_a_gap(fields: &[SchemaField]) -> bool {
    let mut orders: Vec<u64> = fields.iter().map(|f| f.write_order).collect();
    orders.sort_unstable();
    fields.iter().any(|f| f.is_deleted) || orders.iter().enumerate().any(|(at, order)| *order != at as u64)
}

/// Whether `tx` applies an entry of a leader of 1.2.9. What that one let
/// through is done here too, and what it passed over is not.
pub(super) fn of_an_older_leader(database: &Database, tx: TxId) -> bool {
    #[cfg(feature = "sharding_raft")]
    return applies_an_entry(database, tx) && !crate::core::shard::entry_text::by_the_rows();
    #[cfg(not(feature = "sharding_raft"))]
    {
        let _ = (database, tx);
        false
    }
}

/// Whether 1.2.9 passes over an `ALTER COLUMN` with `detail`, and says it
/// did it: another expression or none for a generated column, and an option
/// of an identity column's sequence.
pub(super) fn is_passed_over_by_older(detail: &str) -> bool {
    let words: Vec<String> = detail.split_whitespace().take(2).map(str::to_ascii_uppercase).collect();
    let words: Vec<&str> = words.iter().map(String::as_str).collect();
    matches!(words.as_slice(), ["SET" | "DROP", "EXPRESSION"]) || sets_a_sequence(&words)
}

/// Whether the words behind `ALTER COLUMN c`, in capitals, set an option of
/// its sequence.
pub(super) fn sets_a_sequence(words: &[&str]) -> bool {
    matches!(words, ["SET", "INCREMENT" | "START" | "MINVALUE" | "MAXVALUE" | "NO" | "CACHE" | "CYCLE" | "SEQUENCE", ..])
}

/// Refuses on the leader an `ALTER TABLE` that 1.2.9 refuses or passes over,
/// while a member does not say that it is newer: `what` says which. So on a
/// node that sends its statements to peers.
pub(super) fn members_know(database: &Database, table: &str, what: &str, tx: TxId) -> Result<(), String> {
    group_knows(database, table, what, tx)?;
    peers_know(database, table, what, tx)
}

fn group_knows(database: &Database, table: &str, what: &str, tx: TxId) -> Result<(), String> {
    #[cfg(feature = "sharding_raft")]
    if is_logged(database, table, tx)
        && let Err(why) = crate::core::shard::members::all_know()
    {
        return Err(format!("0A000: {what} on \"{table}\" is not supported yet: {why}"));
    }
    let _ = (database, table, what, tx);
    Ok(())
}

/// [`members_know`] of the peers alone that run this node's statements again.
/// One of 1.2.9 stops at a change it refuses, and one that it passes over
/// ([`is_passed_over_by_older`]) leaves its rows other than they are here.
///
/// What the server writes by itself ([`by_the_server`]) only a peer that has
/// said it is older stops, not one that is away.
pub(super) fn peers_know(database: &Database, table: &str, what: &str, tx: TxId) -> Result<(), String> {
    if is_logged(database, table, tx) || !repeats(database, table, tx) {
        return Ok(());
    }
    let known = match BY_THE_SERVER.try_with(|_| ()).is_ok() {
        true => database.replication.no_peer_is_older(),
        false => database.replication.peers_know_1_2_10(),
    };
    known.map_err(|why| format!("0A000: {what} on \"{table}\" is not supported yet: {why}"))
}

/// [`peers_know`] of a unique key of a kind that 1.2.9 refuses, or says it
/// made and keeps nothing of. (A Raft group is asked by
/// `Database::may_exclude` and its like.)
pub(super) fn peers_have_the_key(
    database: &Database,
    table: &str,
    key: &crate::core::rql::unique_key::UniqueKey,
    tx: TxId,
) -> Result<(), String> {
    if key.exclusion.is_some() {
        peers_know(database, table, "an EXCLUDE constraint", tx)?;
    }
    if key.nulls_equal {
        peers_know(database, table, "UNIQUE NULLS NOT DISTINCT", tx)?;
    }
    if key.deferral.deferrable() {
        peers_know(database, table, "a DEFERRABLE key", tx)?;
    }
    Ok(())
}

/// Refuses what 1.2.9 refuses to do with the rows of `table`, while a peer
/// runs that. (Not while one is away: what it runs is not known, and its writes
/// would wait for it.)
pub(super) fn no_older_peer(database: &Database, table: &str, what: &str, tx: TxId) -> Result<(), String> {
    if is_logged(database, table, tx) || !repeats(database, table, tx) {
        return Ok(());
    }
    database.replication.no_peer_is_older().map_err(|why| format!("0A000: {what} \"{table}\" is not supported yet: {why}"))
}

/// [`peers_know`] of the keys of a column-only table, which has none in 1.2.9.
pub(super) fn peers_key_columns(database: &Database, table: &str, tx: TxId) -> Result<(), String> {
    peers_know(database, table, "a PRIMARY KEY, UNIQUE or FOREIGN KEY constraint of a column-only table", tx)
}

/// [`no_older_peer`] of a change of a column-only table, of which 1.2.9 takes
/// few.
pub(super) fn peers_alter_columns(
    database: &Database,
    table: &str,
    action: &crate::core::rql::lexer_alter::AlterAction,
    tx: TxId,
) -> Result<(), String> {
    let label = action.ledger_label();
    if label.starts_with("RENAME") || matches!(label, "NO-OP" | "ADD COLUMN NULL" | "SET ACCESS METHOD") {
        return Ok(());
    }
    no_older_peer(database, table, &format!("ALTER TABLE … {label} of column-only table"), tx)
}

tokio::task_local! {
    static BY_THE_SERVER: ();
}

/// Runs `statements`, which the server writes to do what it was asked: it
/// makes a partition as its parent is, or takes one out. What they say the
/// table has already, or loses, whoever is away.
pub(crate) fn by_the_server<F: std::future::Future>(statements: F) -> impl std::future::Future<Output = F::Output> + use<F> {
    BY_THE_SERVER.scope((), statements)
}

/// Refuses on the leader a `CHECK`, a generated column or a `DEFAULT` of
/// `table` that calls a `CREATE FUNCTION` function (`written`), while a member
/// may be of 1.2.9: that one knows no function where it reads a declaration,
/// and would halt at the entry.
pub(super) fn members_call(database: &Database, table: &str, written: Option<&str>, tx: TxId) -> Result<(), String> {
    match written {
        Some(_) => members_know(database, table, "a declaration that calls a function or names the session", tx),
        None => Ok(()),
    }
}

/// [`members_call`] for the `DEFAULT` `expression` of a column of `db_type`,
/// also where 1.2.9 refuses what it says without a call.
pub(super) fn members_default(
    database: &Database,
    table: &str,
    expression: &str,
    written: Option<&str>,
    db_type: &crate::core::db_type::DbType,
    tx: TxId,
) -> Result<(), String> {
    members_call(database, table, written, tx)?;
    match is_refused_by_older(expression, db_type) {
        Some(what) => members_know(database, table, what, tx),
        None => Ok(()),
    }
}

/// What 1.2.9 refuses in a `DEFAULT` of a column of `db_type` that this
/// release takes, without a function of the client's.
fn is_refused_by_older(expression: &str, db_type: &crate::core::db_type::DbType) -> Option<&'static str> {
    use crate::core::rql::column_default::{out_of_range, peel_enclosing_parens, strip_redundant_cast};
    let text = peel_enclosing_parens(expression);
    if out_of_range(strip_redundant_cast(text), db_type).is_some() {
        return Some("a DEFAULT outside the range of its column");
    }
    if crate::core::rql::table_defaults::asks_the_session(text) {
        return Some("a DEFAULT that names the session");
    }
    crate::core::rql::expr::is_predicate(text).then_some("a condition as a DEFAULT")
}

/// Refuses on the leader a change of `table` while a member does not say that
/// it goes by the rows and the schema: `what` says which change.
pub(super) fn members_agree(database: &Database, table: &str, what: &str, tx: TxId) -> Result<(), String> {
    #[cfg(feature = "sharding_raft")]
    if is_logged(database, table, tx)
        && let Err(why) = crate::core::shard::members::all_know()
    {
        return Err(format!("0A000: {what} \"{table}\" is not supported yet while it is empty: {why}"));
    }
    let _ = (database, table, what, tx);
    Ok(())
}

/// Refuses on the leader an `ALTER COLUMN` with `detail` (`TYPE …`) of a row
/// table that may fail for some value, while a member does not say that it
/// goes by the rows: it would convert the deleted rows its files still have
/// too, and stop at one it cannot.
pub(super) fn members_convert(
    database: &Database,
    schema: &crate::core::row::schema::TableSchema,
    field: &SchemaField,
    detail: &str,
    tx: TxId,
) -> Result<(), String> {
    #[cfg(feature = "sharding_raft")]
    if !schema.special.is_column_only()
        && is_logged(database, &schema.name, tx)
        && let Err(why) = crate::core::shard::members::all_know()
        && !every_value_converts(schema, field, detail)
    {
        return Err(format!(
            "0A000: ALTER COLUMN {} {} on \"{}\", which not every value can be converted for, is not supported yet: {why}",
            field.name,
            detail.trim(),
            schema.name
        ));
    }
    let _ = (database, schema, field, detail, tx);
    Ok(())
}

/// Whether `ALTER COLUMN` with `detail` of `field` fails for no value there
/// can be, or changes no deleted row. In doubt, no.
#[cfg(feature = "sharding_raft")]
fn every_value_converts(schema: &crate::core::row::schema::TableSchema, field: &SchemaField, detail: &str) -> bool {
    use crate::core::db_type::DbType;
    let using = crate::core::rql::join::find_keyword(detail, "USING", 0);
    let words: Vec<&str> = detail[..using.unwrap_or(detail.len())].split_whitespace().skip(1).collect();
    // (One that cannot be read is refused where it is read to be run.)
    let Ok((target, _)) = crate::core::rql::lexer_alter::parse_column_type(&words) else { return true };
    let written = words.join(" ");
    match (&field.db_type, &target) {
        // (Read and written as the rows there are, by an UPDATE.)
        (DbType::ARRAY, DbType::ARRAY) => true,
        _ if using.is_some() => false,
        (DbType::DECIMAL, DbType::DECIMAL) => !written.contains('(') || !numeric_retype_needed(schema, field, &written),
        // (The zone's change of a time asks of the members by itself.)
        (DbType::DATETIME, DbType::DATETIME | DbType::TIMESTAMP) => true,
        (_, target) if *target == field.literal_type() => true,
        (DbType::I16, DbType::I32 | DbType::I64) | (DbType::I32, DbType::I64) => true,
        (DbType::I16 | DbType::I32 | DbType::I64, DbType::F64) => true,
        (DbType::I16 | DbType::I32 | DbType::I64, DbType::DECIMAL) => !written.contains('('),
        (_, DbType::STRING) => written.eq_ignore_ascii_case("text"),
        _ => false,
    }
}

/// Whether `table` has a row for a statement of `tx` that changes all of
/// them: one committed by now, whatever snapshot `tx` has pinned, or its own.
/// The caller holds ACCESS EXCLUSIVE.
pub(crate) async fn holds_a_row(database: &Arc<Database>, table: &str, tx: TxId) -> Result<bool, String> {
    let said = |e: std::io::Error| e.to_string();
    for holder in database.row_tables_held(table).await.map_err(said)? {
        let _still = holder.compaction_gate.read().await;
        let _reading = holder.reading().map_err(said)?;
        let seen = holder.visibility_now_for(tx);
        let pointers = holder.io_pointers().map_err(said)?.clone();
        let mut pointers = crate::core::row::row_pointer::RowPointerIterator::new(pointers).await.map_err(|e| e.to_string())?;
        while let Some((_, p)) = pointers.next_row_pointer_with_offset().await.map_err(|e| e.to_string())? {
            if seen.visible(p.deleted, p.xmin, p.xmax) {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

/// [`holds_a_row`] of a table of any kind.
pub(crate) async fn table_has_rows(database: &Arc<Database>, table: &str, tx: TxId) -> Result<bool, String> {
    #[cfg(feature = "columnar")]
    if database.schema_view(table).is_some_and(|v| v.schema().special.is_column_only()) {
        return Box::pin(column_only_rewrite::has_rows(database, table, tx)).await;
    }
    holds_a_row(database, table, tx).await
}

/// Runs `read`, a look at the rows there are, as of now: a statement that
/// changes all rows is not of those a pinned snapshot has.
pub(super) fn as_of_now<F: Future>(database: &Database, tx: TxId, read: F) -> impl Future<Output = F::Output> {
    let now = crate::core::mvcc::Visibility::for_snapshot(database.transactions.snapshot_now(tx), database.transactions.clone());
    crate::core::rql::statement_snapshot::under(Some(now), read)
}

/// Whether `expression`, as a client wrote it, may give another value on
/// another node or for another row.
pub(super) fn draws(database: &Database, expression: &str) -> bool {
    crate::core::rql::generated::is_volatile(expression) || differs_by_row(database, expression)
}

/// Whether it may give another row of the statement another value: `now()`
/// gives all of them one.
pub(super) fn differs_by_row(database: &Database, expression: &str) -> bool {
    crate::core::rql::generated::differs_by_row(expression)
        || crate::core::rql::generated::moves_a_sequence(expression)
        || crate::core::rql::replicated_values::calls_volatile(expression)
        // (Asked of a call alone: where the functions are not known, any may.)
        || crate::core::rql::generated::words_of(expression).iter().any(|(_, called)| *called)
            && database.has_table(crate::core::rql::functions::FUNCTION_TABLE)
            && crate::core::rql::stored_calls::calls_volatile(database.id, expression)
}

/// What the rows there are take for the added column of `declared`, where
/// every node that makes the change would work it out anew: the one value it
/// has here, or a refusal when each row is to have its own. `None` when it is
/// the same everywhere.
pub(super) fn one_for_all(database: &Database, table: &str, declared: &ColumnDefault, field: &SchemaField) -> Result<Option<ColumnDefault>, String> {
    use crate::core::rql::{column_default, generated, table_defaults};
    // (One that reads a table or the session is
    // `table_defaults::for_existing_rows`'s.)
    if table_defaults::holds_a_query(&declared.expression) || table_defaults::asks_the_session(&declared.expression) {
        return Ok(None);
    }
    // A function put in as its expression is judged by that: VOLATILE is what
    // it is declared as where nothing is said. One in JavaScript is not read,
    // and taken at its word.
    let taken_at_its_word = declared.written.as_deref().filter(|_| declared.expression.contains(crate::core::js::CALL_FUNCTION));
    let column = &declared.column;
    if differs_by_row(database, &declared.expression) || taken_at_its_word.is_some_and(|text| differs_by_row(database, text)) {
        return Err(format!(
            "0A000: adding column \"{column}\" with a DEFAULT that gives each row another value is not supported while \"{table}\" has rows \
             and is replicated: every node would compute its own. Add it without the DEFAULT, fill it with an UPDATE, then ALTER COLUMN … \
             SET DEFAULT"
        ));
    }
    if taken_at_its_word.is_none() && !generated::is_volatile(&declared.expression) {
        return Ok(None);
    }
    let literal = column_default::value_for_row(declared, &field.db_type, database.id)?;
    Ok(Some(ColumnDefault {
        column: column.clone(),
        expression: table_defaults::as_written(literal, &field.db_type),
        written: None,
        is_deleted: false,
        identity: None,
    }))
}

/// Refuses `ALTER COLUMN column TYPE … USING using` on a table with rows that
/// other nodes change again, when each would compute other values.
pub(super) async fn same_everywhere(database: &Arc<Database>, table: &str, column: &str, using: &str, tx: TxId) -> Result<(), String> {
    use crate::core::rql::stored_calls::Columns;
    if !repeats(database, table, tx) {
        return Ok(());
    }
    let columns = database.schema_view(table).map_or_else(Columns::none, |view| Columns::of_a_table(view.schema()));
    // With the functions it calls put in: a STABLE one may read the clock.
    let (mut whole, mut written) = (using.to_string(), None);
    let _ = Box::pin(crate::core::rql::stored_calls::declare(database, &mut whole, &mut written, &columns, tx)).await;
    // (One in JavaScript is not read, and is taken at its word: a STABLE one
    // may ask for the time.)
    let unread = whole.contains(crate::core::js::CALL_FUNCTION);
    if draws(database, &whole) || unread && !crate::core::rql::stored_calls::calls_immutable_alone(database.id, using) {
        return Err(format!(
            "0A000: ALTER COLUMN {column} TYPE … USING {using} is not supported while \"{table}\" has rows and is replicated: every node \
             would compute values of its own. Change the type without it, then fill the column with an UPDATE"
        ));
    }
    Ok(())
}

/// Whether the zone of the session decides what `ALTER COLUMN` with `detail`
/// (`TYPE …`) of `field` gives the rows. In doubt, it does.
#[cfg(feature = "sharding_raft")]
pub(super) fn zone_decides(fields: &[SchemaField], field: &SchemaField, detail: &str) -> bool {
    use crate::core::db_type::DbType;
    let zoned = |t: &DbType| matches!(t, DbType::DATETIME | DbType::TIMETZ);
    let using_at = crate::core::rql::join::find_keyword(detail, "USING", 0);
    let words: Vec<&str> = detail[..using_at.unwrap_or(detail.len())].split_whitespace().skip(1).collect();
    let Ok((target, _)) = crate::core::rql::lexer_alter::parse_column_type(&words) else { return true };
    // (`text` to `date` may read `today`.)
    let dated = |t: &DbType| zoned(t) || matches!(t, DbType::TIMESTAMP | DbType::DATE | DbType::TIME);
    if zoned(&field.literal_type()) || zoned(&target) || dated(&target) && !dated(&field.literal_type()) {
        return true;
    }
    let Some(using) = using_at.map(|at| &detail[at + "USING".len()..]) else { return false };
    // A text in quotes may be a time, and a call may read the zone.
    if using.contains('\'') || using.contains('$') || using.contains('(') && crate::core::rql::generated::words_of(using).iter().any(|(_, called)| *called) {
        return true;
    }
    let names: Vec<String> = fields.iter().filter(|f| !f.is_deleted).map(|f| f.name.clone()).collect();
    let read = crate::core::rql::check::columns_read(using, &names);
    let lower = using.to_ascii_lowercase();
    fields.iter().any(|f| !f.is_deleted && dated(&f.literal_type()) && read.iter().any(|c| c.eq_ignore_ascii_case(&f.name)))
        || ["time", "date", "zone", "now", "current_"].iter().any(|word| lower.contains(word))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::db_type::DbType;

    fn field(name: &str, db_type: DbType, write_order: u64) -> SchemaField {
        let size = db_type.get_size();
        SchemaField::new(name.to_string(), db_type, size, 0, write_order, false)
    }

    /// What 1.2.9 did, or refused itself, is not among them.
    #[test]
    fn what_an_older_release_passes_over() {
        for detail in ["SET EXPRESSION AS (a * 2)", "drop expression if exists", "SET INCREMENT BY 2", "SET NO CYCLE"] {
            assert!(is_passed_over_by_older(detail), "{detail}");
        }
        for detail in ["SET NOT NULL", "DROP NOT NULL", "DROP IDENTITY", "SET GENERATED ALWAYS", "TYPE BIGINT", "SET COMPRESSION lz4", "RESTART"] {
            assert!(!is_passed_over_by_older(detail), "{detail}");
        }
    }

    #[test]
    fn a_dropped_column_leaves_a_gap() {
        let whole = [field("a", DbType::I32, 1), field("b", DbType::I32, 0)];
        assert!(!has_a_gap(&whole) && !has_a_gap(&[]));
        assert!(has_a_gap(&[field("a", DbType::I32, 0), field("b", DbType::I32, 2)]));
        let mut dropped = whole;
        dropped[0].is_deleted = true;
        assert!(has_a_gap(&dropped));
    }

    /// Breaks when a group with an older member takes a change that member may
    /// stop at, or refuses one that fails for no value.
    #[cfg(feature = "sharding_raft")]
    #[test]
    fn what_fails_for_no_value_does_not_wait() {
        let mut schema = crate::core::row::schema::TableSchema::new("t".to_string(), false);
        for (from, detail, wanted) in [
            (DbType::I32, "TYPE BIGINT", true),
            (DbType::I64, "TYPE INTEGER", false),
            (DbType::I32, "TYPE DOUBLE PRECISION", true),
            (DbType::I32, "TYPE TEXT", true),
            (DbType::I32, "TYPE VARCHAR(2)", false),
            (DbType::I32, "TYPE BIGINT USING a / 0", false),
            (DbType::STRING, "TYPE VARCHAR(2)", true),
            (DbType::STRING, "TYPE INTEGER", false),
            (DbType::I32, "TYPE NUMERIC", true),
            (DbType::I32, "TYPE NUMERIC(3,1)", false),
            (DbType::DECIMAL, "TYPE NUMERIC(3,1)", false),
            (DbType::ARRAY, "TYPE INTEGER[]", true),
        ] {
            let of = field("a", from, 0);
            schema.fields = [of.clone()].into_iter().collect();
            assert_eq!(every_value_converts(&schema, &of, detail), wanted, "{detail}");
        }
    }

    /// Breaks when a `DEFAULT` a member of 1.2.9 halts at is sent to it, or
    /// one it takes waits for every member.
    #[test]
    fn an_older_member_refuses_some_defaults() {
        for (expression, db_type, refused) in [
            ("99999999999", DbType::I32, true),
            ("(100000)", DbType::I16, true),
            ("99999999999", DbType::I64, false),
            ("5", DbType::I32, false),
            ("current_user", DbType::STRING, true),
            ("current_setting('a.b')", DbType::STRING, true),
            ("(1 = 1)", DbType::BOOL, true),
            ("true", DbType::BOOL, false),
            ("'a = b'", DbType::STRING, false),
            ("now()", DbType::DATETIME, false),
            ("nextval('s')", DbType::I32, false),
            ("'{\"a\": 1}'::jsonb", DbType::JSONB, false),
        ] {
            assert_eq!(is_refused_by_older(expression, &db_type).is_some(), refused, "{expression}");
        }
    }

    /// Breaks when a change the zone has no part in waits for every member to
    /// know of zones, or one it decides does not.
    #[cfg(feature = "sharding_raft")]
    #[test]
    fn the_zone_decides_what_reads_a_time() {
        let fields = [
            field("i", DbType::I32, 0),
            field("s", DbType::STRING, 1),
            field("z", DbType::DATETIME, 2),
            field("p", DbType::TIMESTAMP, 3),
        ];
        for (column, detail, wanted) in [
            (0, "TYPE BIGINT", false),
            (0, "TYPE TEXT", false),
            (0, "TYPE BIGINT USING i + 1", false),
            (1, "TYPE INTEGER USING s::integer", false),
            (1, "TYPE TIMESTAMPTZ", true),
            (1, "TYPE DATE", true),
            (2, "TYPE TEXT", true),
            (3, "TYPE TIMESTAMPTZ", true),
            (0, "TYPE TEXT USING z::text", true),
            (0, "TYPE TEXT USING f(i)", true),
            (0, "TYPE BOOLEAN USING '2026-01-01 09:00' < '2026-01-02'", true),
        ] {
            assert_eq!(zone_decides(&fields, &fields[column], detail), wanted, "{detail}");
        }
    }
}
