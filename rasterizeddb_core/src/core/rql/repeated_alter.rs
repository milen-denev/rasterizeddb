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

/// Whether the members of a Raft group are sent what `tx` does to the schema
/// of `table`: nothing of a temporary table, nor of an entry being applied.
fn is_logged(database: &Database, table: &str, tx: TxId) -> bool {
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
    if !repeats(database, table, tx) {
        return Ok(());
    }
    // With the functions it calls put in: a STABLE one may read the clock.
    let (mut whole, mut written) = (using.to_string(), None);
    let _ = Box::pin(crate::core::rql::stored_calls::declare(database, &mut whole, &mut written, tx)).await;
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
