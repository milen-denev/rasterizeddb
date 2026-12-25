//! Many rows a statement of the engine's own writes into one table: those of
//! an `INSERT … SELECT`, a `CREATE TABLE … AS` and a set-returning function's.
//!
//! Each piece of them was written as a `VALUES`: rendered as text, read again
//! and split, and every row stored by three writes and three log records of
//! its own. Once the first piece was written so, which holds the statement to
//! all an `INSERT` is held to (its columns and types, the locks, the seeds of
//! its sequences), the rows of the others are made by the function that makes
//! a `VALUES`' ([`lexer_ir::insert_row_parts`]) and stored together, as a
//! `COPY`'s are (`row::table::load`). A value that is stored as it was read
//! goes over as its bytes; any other by the literal the statement would hold.
//!
//! Only into a table to whose rows a statement adds nothing ([`Lane::open`]).
//! A piece with a row that is refused, or that may clash with another, is not
//! written here: its statement is, and says why.
//!
//! What a table does ask more of (a foreign key, a generated column), or a
//! statement (`RETURNING`, `DO NOTHING`, a hash partitioned table), goes by
//! the `VALUES`, whose rows are made one by one and stored together too
//! (`executor::insert_together`).
//!
//! Off with `RDB_INSERT_LANE=0`.

use std::borrow::Cow;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};

use rclite::Arc;
use smallvec::SmallVec;

use crate::core::database::{Database, Relation};
use crate::core::db_type::DbType;
use crate::core::mvcc::TxId;
use crate::core::mvcc::owner;
use crate::core::mvcc::table_locks::TableMode;
use crate::core::row::row::RowWrite;
use crate::core::row::schema::{SchemaField, TableSchema};
use crate::core::row::table::Table;
use crate::core::rql::lexer_s1::{QueryPurpose, recognize_query_purpose};
use crate::core::rql::{asked, executor, lexer_ir, nullable, policies, privileges, table_defaults, triggers, type_modifier};
use crate::core::sql_scan::contains_ignore_ascii_case;
use crate::core::storage_providers::backend::DbStorageProvider;
use crate::core::value_codec;

/// So many pieces in a row that were not written here, and none is tried.
pub(crate) const GIVE_UP: u32 = 2;

/// 0 not yet read from the environment, 1 on, 2 off.
static ON: AtomicU8 = AtomicU8::new(0);

/// The rows written here, over the process.
pub(crate) static WRITTEN: AtomicU64 = AtomicU64::new(0);

/// The rows of `VALUES` lists stored together (`executor::insert_together`),
/// by database: a test's proof that they were, and how many, while others run.
#[cfg(test)]
pub(crate) static TOGETHER: std::sync::Mutex<std::collections::BTreeMap<u64, u64>> =
    std::sync::Mutex::new(std::collections::BTreeMap::new());

#[cfg(test)]
pub(crate) fn note_together(database: u64, rows: u64) {
    *TOGETHER.lock().unwrap().entry(database).or_insert(0) += rows;
}

#[cfg(not(test))]
pub(crate) fn note_together(_: u64, _: u64) {}

pub(crate) fn enabled() -> bool {
    match ON.load(Ordering::Relaxed) {
        0 => {
            let on = std::env::var("RDB_INSERT_LANE").map_or(true, |v| v != "0");
            ON.store(if on { 1 } else { 2 }, Ordering::Relaxed);
            on
        }
        state => state == 1,
    }
}

/// Turns the lane on or off for the process (the differential test).
#[cfg(test)]
pub(crate) fn set_enabled(on: bool) {
    ON.store(if on { 1 } else { 2 }, Ordering::Relaxed);
}

/// A value of a row to be written.
pub(crate) enum Given<'a> {
    /// Its bytes as the column stores them.
    Stored(&'a [u8]),
    /// The same, made here: so many of these.
    Made([u8; 17], usize),
    /// The literal the statement would hold.
    Literal(Cow<'a, str>),
}

impl Given<'_> {
    fn made(bytes: &[u8]) -> Self {
        let mut held = [0u8; 17];
        held[..bytes.len()].copy_from_slice(bytes);
        Given::Made(held, bytes.len())
    }

    fn bytes(&self) -> Option<&[u8]> {
        match self {
            Given::Stored(bytes) => Some(bytes),
            Given::Made(bytes, n) => Some(&bytes[..*n]),
            Given::Literal(_) => None,
        }
    }
}

/// The value of a row (the first number) at a place (the second).
pub(crate) type Giving<'f, 'a> = &'f (dyn Fn(&Lane, usize, usize) -> Result<Given<'a>, String> + Send + Sync);

/// A value as the query gave it.
pub(crate) struct Cell<'a> {
    /// What it is; a scan reports some types by the one that stores them.
    pub ty: DbType,
    pub bytes: &'a [u8],
    /// The scale of a decimal that does not say its own.
    pub scale: u32,
    /// Whether a timestamp is a `timestamptz`, where that is known.
    pub zoned: Option<bool>,
}

/// The table rows go into, and what is asked once for all of them.
pub(crate) struct Lane {
    relation: Relation,
    table: Arc<Table<DbStorageProvider>>,
    /// The columns given, in the order of a row's values.
    columns: Vec<Target>,
    /// The session is in UTC: both kinds of timestamp are read alike.
    utc: bool,
    /// The last pieces that were not written here.
    declined: u32,
}

struct Target {
    /// Its place in the schema.
    at: usize,
    nullable: bool,
    /// A `NUMERIC(p, s)`'s scale and precision.
    declared: Option<(u32, u32)>,
}

/// The lane of a statement, opened when its second piece is there.
pub(crate) struct Later {
    /// The statement up to its rows (`INSERT INTO t (…)`), until it is asked.
    head: Option<String>,
    lane: Option<Box<Lane>>,
    /// Said by [`Self::after`] before.
    begun: bool,
}

impl Later {
    /// For the statement `head` begins; `None` for one that is not only to
    /// store its rows.
    pub(crate) fn new(head: Option<String>) -> Self {
        Later { head, lane: None, begun: false }
    }

    /// The first rows of the statement `head` begins are written by it.
    pub(crate) fn after(&mut self, head: &str) {
        if !std::mem::replace(&mut self.begun, true) {
            self.head = Some(head.to_string());
        }
    }

    /// The lane, for rows of `width` values.
    pub(crate) async fn get(&mut self, width: usize, database: &Arc<Database>, tx: TxId) -> Option<&mut Lane> {
        if let Some(head) = self.head.take() {
            self.lane = Lane::open(database, &head, width, tx).await.map(Box::new);
        }
        self.lane.as_deref_mut().filter(|lane| lane.columns.len() == width)
    }
}

/// The `INSERT` of one row of NULLs that `head`, an `INSERT INTO t [(…)]
/// [OVERRIDING …]`, begins, and the name of its table.
fn target_of(head: &str, width: usize) -> Option<(String, String)> {
    let nulls = vec!["NULL"; width].join(", ");
    let (text, overriding) = lexer_ir::split_overriding(&format!("{} VALUES ({nulls})", head.trim_end())).ok()?;
    // (Its identity columns take no value of the query's.)
    if overriding == Some(lexer_ir::Overriding::User) {
        return None;
    }
    match recognize_query_purpose(&text)? {
        QueryPurpose::InsertRow(data) => Some((data.table_name, data.query)),
        _ => None,
    }
}

/// The columns `query` gives its `width` values to.
fn columns_of(query: String, schema: &TableSchema, width: usize) -> Option<Vec<Target>> {
    let query = lexer_ir::canonical_column_list(&query, &schema.fields).unwrap_or(query);
    let query = lexer_ir::supply_column_list(&query, &schema.fields).unwrap_or(query);
    let names = lexer_ir::named_columns(&query)?;
    if names.len() != width {
        return None;
    }
    let mut columns: Vec<Target> = Vec::with_capacity(width);
    for name in &names {
        let at = schema.fields.iter().position(|f| !f.is_deleted && f.name == *name)?;
        if nullable::is_hidden(name) || columns.iter().any(|c| c.at == at) {
            return None;
        }
        let modifier = schema.type_modifiers.iter().find(|m| !m.is_deleted && m.column.eq_ignore_ascii_case(name));
        columns.push(Target {
            at,
            nullable: nullable::flag_field(name, &schema.fields).is_some(),
            declared: modifier.map(|m| (u32::from(m.scale), type_modifier::precision_of(name, &schema.type_modifiers).unwrap_or(0))),
        });
    }
    Some(columns)
}

/// Whether a statement adds nothing to a row of `schema` but what its default
/// is, and asks nothing about it but its `CHECK`s and its unique keys.
fn plain(schema: &TableSchema) -> bool {
    schema.foreign_keys.is_empty() && !(parted(schema) && numbered(schema)) && schema.generated.is_empty() && holds_batches(schema)
}

/// Whether two rows of a batch that are alike in a key of `schema` may clash
/// there and not in the statement.
pub(crate) fn parted(schema: &TableSchema) -> bool {
    schema.unique_keys.iter().any(|k| !k.is_deleted && (k.predicate.is_some() || k.deferral.deferrable()))
}

/// Whether a row of `schema` draws a number: one drawn for a batch that
/// clashes would be lost.
pub(crate) fn numbered(schema: &TableSchema) -> bool {
    schema.defaults.iter().any(|d| !d.is_deleted && contains_ignore_ascii_case(&d.expression, b"nextval"))
}

/// Whether the rows of `schema` can be stored many at once, and are made
/// without a query.
pub(crate) fn holds_batches(schema: &TableSchema) -> bool {
    // Rows whose keys cannot be told apart by a hash all clash in a batch.
    let keyed = |f: &SchemaField| {
        f.is_unique || schema.unique_keys.iter().any(|k| !k.is_deleted && k.columns.iter().any(|c| c.eq_ignore_ascii_case(&f.name)))
    };
    schema.json_columns.is_empty()
        && !schema.special.is_column_only()
        // An exclusion's rows are nearly all of one key to a batch.
        && !schema.unique_keys.iter().any(|k| !k.is_deleted && k.exclusion.is_some())
        && schema.fields.iter().all(|f| f.is_deleted || !keyed(f) || crate::core::index::key::hash_supported(&f.db_type))
        && !table_defaults::may_have(&schema.defaults)
        && !asked::may_ask(schema)
}

#[cfg(all(feature = "columnar", not(feature = "enable_long_row")))]
fn takes_batches(table: &Table<DbStorageProvider>) -> bool {
    table.takes_batches()
}

#[cfg(not(all(feature = "columnar", not(feature = "enable_long_row"))))]
fn takes_batches(_: &Table<DbStorageProvider>) -> bool {
    false
}

/// Stores `rows`; `false`, and none of them is, when one may clash.
#[cfg(all(feature = "columnar", not(feature = "enable_long_row")))]
async fn append(table: &Table<DbStorageProvider>, rows: Vec<RowWrite>, tx: TxId) -> Result<bool, String> {
    use crate::core::row::table::load::Appended;
    let Ok(packed) = table.pack(rows) else { return Ok(false) };
    let written = table.append_packed(&packed, tx).await.map_err(|e| e.to_string())?;
    Ok(matches!(written, Appended::Written))
}

#[cfg(not(all(feature = "columnar", not(feature = "enable_long_row"))))]
async fn append(_: &Table<DbStorageProvider>, _: Vec<RowWrite>, _: TxId) -> Result<bool, String> {
    Ok(false)
}

/// [`append`] of rows of which each was routed to `table`: what is not
/// written is given back, as far as it was kept.
#[cfg(all(feature = "columnar", not(feature = "enable_long_row")))]
pub(crate) async fn append_routed(table: &Table<DbStorageProvider>, rows: Vec<RowWrite>, tx: TxId) -> Result<(), Vec<RowWrite>> {
    use crate::core::row::table::load::Appended;
    if !table.takes_routed_batches() {
        return Err(rows);
    }
    let Ok(packed) = table.pack(rows) else { return Err(Vec::new()) };
    // (An error left nothing written too, and the row alone meets it again.)
    match table.append_packed(&packed, tx).await {
        Ok(Appended::Written) => Ok(()),
        _ => Err(packed.into_rows()),
    }
}

#[cfg(not(all(feature = "columnar", not(feature = "enable_long_row"))))]
pub(crate) async fn append_routed(_: &Table<DbStorageProvider>, rows: Vec<RowWrite>, _: TxId) -> Result<(), Vec<RowWrite>> {
    Err(rows)
}

/// Whether what is written under `tx` is told to nobody as statements.
pub(crate) fn stores_rows_only(database: &Database, tx: TxId) -> bool {
    // A node that replicates statements sends the text of each.
    if database.replication.is_active() || executor::applied_here(database, tx) {
        return false;
    }
    // What such a statement wrote is taken from the capture again.
    #[cfg(feature = "sharding_raft")]
    if crate::core::shard::capture::active()
        && (crate::core::shard::certified::is_uncaptured() || crate::replication::Replication::is_local_only())
    {
        return false;
    }
    true
}

impl Lane {
    /// The lane for rows of `width` values each into the table and columns
    /// `head` names (`INSERT INTO t (…)`), of which the statement has written
    /// some; `None` when a statement would do more to a row than the lane
    /// does. (Its type is hidden: what it asks runs queries, and those may be
    /// an `INSERT … SELECT`.)
    pub(crate) fn open<'a>(
        database: &'a Arc<Database>,
        head: &'a str,
        width: usize,
        tx: TxId,
    ) -> Pin<Box<dyn Future<Output = Option<Lane>> + Send + 'a>> {
        Box::pin(async move {
            if !enabled() || width == 0 || !stores_rows_only(database, tx) {
                return None;
            }
            let (name, query) = target_of(head, width)?;
            let relation = Box::pin(database.relation_for(&name, owner::ensure(), TableMode::RowExclusive)).await.ok()??;
            let Relation::Plain(table) = &relation else { return None };
            let table = table.clone();
            let name = table.schema.name.as_str();
            if !plain(&table.schema)
                || !takes_batches(&table)
                || privileges::is_kept_there(name)
                || database.declared_partitions.contains(name)
            {
                return None;
            }
            let columns = columns_of(query, &table.schema, width)?;
            if triggers::may_have_triggers(database, name).await {
                return None;
            }
            let rights = privileges::load_shared(database, Some(tx)).await.ok()?;
            if policies::governed(database, &rights, name, Some(tx)).await {
                return None;
            }
            let utc = crate::core::session_zone::current().is_utc();
            Some(Lane { relation, table, columns, utc, declined: 0 })
        })
    }

    /// `cell`, the value at `at` of a row, where its column stores just what
    /// the literal of it would be read as. `None` for a value to be given as
    /// that literal: one that may be refused, rounded or cut among them.
    pub(crate) fn stored<'a>(&self, at: usize, cell: &Cell<'a>) -> Option<Given<'a>> {
        let target = self.columns.get(at)?;
        stored_in(&self.table.schema.fields[target.at], target.declared, self.utc, cell)
    }

    /// Writes the next `rows` rows, `given` telling the value of a row at a
    /// place. `false` when they are to be written as a statement, and none of
    /// them is written then. `depth` is the statement's. (Its type is hidden:
    /// an append's is deep, and every `INSERT`'s future would hold it.)
    pub(crate) fn write<'l, 'a: 'l>(
        &'l mut self,
        rows: usize,
        given: Giving<'l, 'a>,
        database: &'l Arc<Database>,
        depth: usize,
        tx: TxId,
    ) -> Pin<Box<dyn Future<Output = Result<bool, String>> + Send + 'l>> {
        Box::pin(async move {
            if self.declined >= GIVE_UP {
                return Ok(false);
            }
            // As a statement asks before each of its rows.
            crate::core::cancel::step().await.map_err(|e| e.as_str().to_string())?;
            if let Some(e) = crate::core::cancel::out_of_memory() {
                return Err(e.to_string());
            }
            // And each piece's before its first: the disk may have filled up
            // since the statement began.
            if let Some(e) = executor::no_room_for_rows(database, &self.table.schema.name, depth, tx) {
                return Err(e);
            }
            let bound = executor::partition_bound(database, Some(&self.relation), tx).await?;
            let made = self.rows(rows, given, bound.as_deref(), database.id);
            let written = match made {
                Some(made) => append(&self.table, made, tx).await?,
                None => false,
            };
            self.declined = if written { 0 } else { self.declined + 1 };
            if written {
                WRITTEN.fetch_add(rows as u64, Ordering::Relaxed);
            }
            Ok(written)
        })
    }

    /// The rows as they are stored; `None` when one is refused.
    fn rows<'a>(
        &self,
        count: usize,
        given: Giving<'_, 'a>,
        bound: Option<&crate::core::rql::declared_partitions::RowBound>,
        database: u64,
    ) -> Option<Vec<RowWrite>> {
        let schema = &self.table.schema;
        let names: SmallVec<[&str; 16]> = self.columns.iter().map(|c| schema.fields[c.at].name.as_str()).collect();
        let mut out = Vec::with_capacity(count);
        for row in 0..count {
            let mut cells: SmallVec<[Given<'a>; 16]> = SmallVec::with_capacity(names.len());
            for (at, target) in self.columns.iter().enumerate() {
                let cell = given(self, row, at).ok()?;
                if let Given::Literal(text) = &cell
                    && !target.nullable
                    && lexer_ir::written_null(text)
                {
                    return None;
                }
                cells.push(cell);
            }
            // (A value given by its bytes is read here for being no NULL.)
            let values: SmallVec<[&str; 16]> = cells
                .iter()
                .map(|cell| match cell {
                    Given::Literal(text) => text.trim(),
                    _ => "0",
                })
                .collect();
            let raw: SmallVec<[Option<&[u8]>; 16]> = cells.iter().map(|cell| cell.bytes()).collect();
            let made = lexer_ir::insert_row_parts(&names, &values, &raw, &schema.fields, &schema.defaults, &schema.type_modifiers, database);
            let Some(made) = made else {
                // The statement says why.
                let _ = lexer_ir::take_refusal();
                return None;
            };
            executor::check_constraints_hold(&schema.name, schema, &made.columns_writing_data, database).ok()?;
            if let Some(bound) = bound {
                bound.hold(&made.columns_writing_data).ok()?;
            }
            out.push(made);
        }
        Some(out)
    }
}

/// 0001-01-01 and the end of 9999, in microseconds from 1970: any other
/// moment, an infinity among them, goes by its text.
const MOMENTS: std::ops::RangeInclusive<i64> = -62_135_596_800_000_000..=253_402_300_799_999_999;
/// The same in days from 2000.
const DAYS: std::ops::RangeInclusive<i32> = -730_119..=2_921_939;

/// [`Lane::stored`] for a column `field`.
fn stored_in<'a>(field: &SchemaField, declared: Option<(u32, u32)>, utc: bool, cell: &Cell<'a>) -> Option<Given<'a>> {
    let bytes = cell.bytes;
    let as_is = |held: bool| held.then_some(Given::Stored(bytes));
    match (&cell.ty, &field.db_type) {
        (DbType::I16 | DbType::I32 | DbType::I64, DbType::I16 | DbType::I32 | DbType::I64) => {
            if cell.ty == field.db_type {
                return as_is(bytes.len() == field.size as usize);
            }
            let v = whole(&cell.ty, bytes)?;
            match field.db_type {
                DbType::I16 => Some(Given::made(&i16::try_from(v).ok()?.to_le_bytes())),
                DbType::I32 => Some(Given::made(&i32::try_from(v).ok()?.to_le_bytes())),
                _ => Some(Given::made(&v.to_le_bytes())),
            }
        }
        (DbType::F64, DbType::F64) => as_is(f64::from_le_bytes(bytes.try_into().ok()?).is_finite()),
        (DbType::F32, DbType::F32) => as_is(f32::from_le_bytes(bytes.try_into().ok()?).is_finite()),
        (DbType::BOOL, DbType::BOOL) => as_is(matches!(bytes, [0 | 1])),
        (DbType::UUID, DbType::UUID) => as_is(bytes.len() == 16),
        // (`json` is checked to be a document.)
        (DbType::STRING | DbType::BPCHAR(_), DbType::STRING) => {
            as_is(!field.json_text && memchr::memchr(0, bytes).is_none() && std::str::from_utf8(bytes).is_ok())
        }
        (DbType::DATE, DbType::DATE) => as_is(DAYS.contains(&i32::from_be_bytes(bytes.try_into().ok()?))),
        (DbType::DATETIME | DbType::TIMESTAMP, DbType::DATETIME) => {
            // (One said to be a `timestamp` is no instant, whatever else is known.)
            let zoned = if cell.ty == DbType::TIMESTAMP { Some(false) } else { cell.zoned };
            let alike = utc || zoned == Some(!field.without_time_zone);
            as_is(alike && declared.is_none() && MOMENTS.contains(&i64::from_le_bytes(bytes.try_into().ok()?)))
        }
        (from, DbType::DECIMAL) => {
            let (units, scale) = match from {
                DbType::DECIMAL => {
                    let (units, own) = value_codec::split_decimal_cell(bytes)?;
                    (units, own.unwrap_or(cell.scale))
                }
                _ => (i128::from(whole(from, bytes)?), 0),
            };
            if value_codec::keeps_own_scale(field) {
                // Past 38 digits it is stored another way.
                let shown = matches!(from, DbType::DECIMAL) && bytes.len() == 17 && units.unsigned_abs() < 10u128.pow(38);
                return as_is(shown && declared.is_none());
            }
            let (to, precision) = declared.filter(|(s, _)| *s <= 38 && scale <= 38 && field.size == 16)?;
            let held = if scale <= to {
                units.checked_mul(10i128.checked_pow(to - scale)?)?
            } else {
                // (One with more places than the column has is rounded.)
                let past = 10i128.checked_pow(scale - to)?;
                (units % past == 0).then_some(units / past)?
            };
            value_codec::check_numeric_precision(held, precision, to).ok()?;
            Some(Given::made(&held.to_le_bytes()))
        }
        _ => None,
    }
}

fn whole(ty: &DbType, bytes: &[u8]) -> Option<i64> {
    Some(match ty {
        DbType::I16 => i64::from(i16::from_le_bytes(bytes.try_into().ok()?)),
        DbType::I32 => i64::from(i32::from_le_bytes(bytes.try_into().ok()?)),
        DbType::I64 => i64::from_le_bytes(bytes.try_into().ok()?),
        _ => return None,
    })
}
