//! The express lane: a learned point `SELECT` by a unique key, answered
//! start to end on the thread that asked, with no statement around it.
//!
//! A statement that runs from its learned parse (`core::rql::prepared`) on a
//! plain table, whose `WHERE` is the equalities of one unique index and
//! nothing else ([`IndexPlan::exact`](crate::core::rql::prepared::IndexPlan))
//! and whose select list is stored columns, is one index lookup and one row
//! copied out. Run as a statement it was that inside a transaction, a table
//! lock, a statement clock, a snapshot scope, a cancel signal and eight
//! nested futures: tens of thousands of instructions around a few hundred.
//!
//! The lane keeps what those gave the read and drops the rest:
//!
//! * **the table lock** is an express reader's place in the table
//!   (`TableLocks::express_enter`): ACCESS SHARE in effect, without an
//!   owner. No ACCESS EXCLUSIVE holder acts while a reader is inside, and a
//!   reader that finds one held or pending reads as a statement instead;
//! * **the instance** is the one the name owns now, at the shape epoch the
//!   plan was made for (`Database::express_table`), as a learned parse
//!   checks after its lock;
//! * **the snapshot** is one taken outside any transaction and registered,
//!   so what the read sees is what was committed when it was taken and
//!   reclamation keeps it until the read ends (`Table::express_point`);
//! * **the rows** are written by the scan's own writer, under the scan's own
//!   shape, each checked against the key's bytes where its cells lie.
//!
//! What it never does is wait, await, or answer when it is not certain: a
//! compaction in progress, a strong lock held or pending, staged appends not
//! yet in the file, a compressed value, a schema change, anything at all
//! that the plan was not made for makes [`ExpressPlan::run`] return `None`,
//! and the caller runs the statement as it always did. So the lane can only
//! ever be faster than the statement path, never different from it.
//!
//! Off with `RDB_EXPRESS_POINT=0` ([`set_enabled`]).

use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use smallvec::SmallVec;

use crate::core::database::Database;
use crate::core::db_type::DbType;
use crate::core::row::row::RowFetch;
use crate::core::row::row_pointer::RowWriter;
use crate::core::rql::lexer_query::QueryRows;
use crate::core::rql::prepared::{IndexPlan, RouteSlot, key_value_bytes};
use crate::core::striped::Striped;

static ON: OnceLock<AtomicBool> = OnceLock::new();

fn switch() -> &'static AtomicBool {
    ON.get_or_init(|| AtomicBool::new(std::env::var("RDB_EXPRESS_POINT").map_or(true, |v| v != "0")))
}

/// Whether the express lane is on (`RDB_EXPRESS_POINT`, default on).
#[inline]
pub fn enabled() -> bool {
    switch().load(Ordering::Relaxed)
}

/// Turns the express lane on or off for the whole process.
pub fn set_enabled(on: bool) {
    switch().store(on, Ordering::Relaxed);
}

/// Statements the lane answered. For tests and A/B runs.
pub static ANSWERED: Striped = Striped::new();
/// Statements a plan declined at run time, which then ran as statements.
pub static DECLINED: Striped = Striped::new();

/// Why a request the lane looked at went to the statement path instead,
/// counted per reason ([`Why`]). For tests, A/B runs and `SHOW`-style
/// reports: a lane that answers nothing says here which gate closed.
pub static LEFT: [AtomicU64; Why::COUNT] = [const { AtomicU64::new(0) }; Why::COUNT];

/// A reason the lane leaves a request to the statement path.
#[derive(Clone, Copy, Debug)]
#[repr(usize)]
pub enum Why {
    /// The session is in a block, poisoned, not an administrator's, or has
    /// statement shapes off.
    Session,
    /// The database encrypts columns, or the session has temporary tables.
    Database,
    /// The text may name a view, a routine or a partitioned parent, or the
    /// names are due to be read again.
    Names,
    /// The session has not learned this text.
    Unlearned,
    /// It is being watched, or is not a statement that runs from a parse.
    NotReady,
    /// It was learned under another schema generation.
    Stale,
    /// These values are not ones the parse runs with: another count or
    /// class, or a value the template pins, ties or lists.
    Values,
    /// Its index derivation is not confirmed.
    NoIndex,
    /// The statement is not one the lane can answer ([`ExpressPlan::derive`]).
    NoPlan,
    /// The plan declined this execution ([`DECLINED`]).
    Declined,
}

impl Why {
    /// How many reasons there are.
    pub const COUNT: usize = 10;

    /// Counts one request left for this reason; always `None`, to return.
    #[cold]
    pub(crate) fn left<T>(self) -> Option<T> {
        LEFT[self as usize].fetch_add(1, Ordering::Relaxed);
        None
    }
}

/// [`LEFT`], as `reason=count` for every reason that has any.
pub fn left_report() -> String {
    const NAMES: [&str; Why::COUNT] =
        ["session", "database", "names", "unlearned", "not-ready", "stale", "values", "no-index", "no-plan", "declined"];
    let mut out = String::new();
    for (name, n) in NAMES.iter().zip(&LEFT) {
        let n = n.load(Ordering::Relaxed);
        if n != 0 {
            if !out.is_empty() {
                out.push(' ');
            }
            out.push_str(&format!("{name}={n}"));
        }
    }
    out
}

/// A learned point `SELECT`, worked out once: everything an execution needs
/// besides its values.
#[derive(Debug)]
pub(crate) struct ExpressPlan {
    /// The table, by the name the statement path resolves.
    table: Box<str>,
    /// Where an express reader finds it.
    handle: crate::core::database::table_for::ExpressHandle,
    /// The shape epoch of the instance the parse was learned on.
    shape_epoch: u64,
    /// Per key column, in the index's key order: the parameter it equals,
    /// its write order and its declared type.
    slots: SmallVec<[RouteSlot; 3]>,
    /// The `WHERE` fetch: it names every key column's cell.
    key_fetch: RowFetch,
    /// How a row is written to the answer.
    writer: RowWriter,
    /// The scan's row cap.
    limit: Option<u64>,
    /// For a partitioned table: its identity, and per level of its
    /// partition key, leading first, the position in `slots` of the key
    /// column that level is. The unique key holds the partition key, so a
    /// key routes to one point.
    route: Option<(u64, SmallVec<[usize; 3]>)>,
    /// Whether the table declares a column whose cells go out retyped
    /// (`pgwire::declares_text_typed`), as of the plan's shape epoch. Set by
    /// the plan's maker.
    pub(crate) text_typed: bool,
}

impl ExpressPlan {
    /// The plan for a statement learned as `query_row` on `table_name`, whose
    /// index derivation is `index`, or `None` when the lane cannot answer it
    /// exactly as the statement path does.
    ///
    /// An allowlist over [`QueryRows`]: every field is either what the lane
    /// does itself (the fetches, the limit, the shape) or must be in the
    /// state that asks nothing of the executor after its scan. A field added
    /// to `QueryRows` is not on it, and so is not express, until it is named
    /// here.
    pub(crate) fn derive(
        database: &Database,
        table_name: &str,
        query_row: &QueryRows,
        index: &IndexPlan,
        shape_epoch: u64,
    ) -> Option<Self> {
        if !index.exact || index.slots.is_empty() || index.slots.len() != index.names.len() {
            return None;
        }
        let QueryRows {
            table_name: _,
            query_row_fetch,
            requested_row_fetch,
            // The template's, blanked: the key stands for it.
            where_clause: _,
            limit,
            order_by,
            offset,
            distinct,
            distinct_on,
            written_limit: _,
            literal_slots,
            row_lock,
            predicate_needs_extra_columns,
            window_slots,
            expr_slots,
            scalar_slots,
            // What the columns are called: the description's, learned.
            select_items: _,
            null_flag_positions,
            aggregate,
            order_expressions,
            window_order,
            visible_columns,
        } = query_row;
        if order_by.is_some()
            || offset.is_some_and(|o| o != 0)
            || *distinct
            || !distinct_on.is_empty()
            || !literal_slots.is_empty()
            || row_lock.is_some()
            || !window_slots.is_empty()
            || !expr_slots.is_empty()
            || !scalar_slots.is_empty()
            || aggregate.is_some()
            || !order_expressions.is_empty()
            || !window_order.is_empty()
            || *limit == Some(0)
        {
            return None;
        }

        #[cfg(test)]
        if test_counters::kept_off(table_name) {
            return None;
        }
        let view = database.schema_view(table_name)?;
        let partitioned = view.is_partitioned();
        if view.is_shell() && !partitioned {
            return None;
        }
        let schema = view.schema();
        // A document column is rebuilt after the scan, a legacy `CHAR` key
        // is matched by its one stored form: both the executor's.
        if !schema.json_columns.is_empty() || *schema.name != *index.table {
            return None;
        }
        let fields = &schema.fields;
        for (slot, name) in index.slots.iter().zip(&index.names) {
            let field = fields.iter().find(|f| !f.is_deleted && f.write_order == u64::from(slot.write_order))?;
            if field.name != **name
                || field.db_type != slot.db_type
                || !crate::core::row::point_key::key_type_allowed(field, fields)
                || crate::core::rql::nullable::flag_field(name, fields).is_some()
                || !query_row_fetch.columns_fetching_data.iter().any(|c| c.schema_id == u64::from(slot.write_order))
            {
                return None;
            }
        }

        // The rows as the executor leaves them: trimmed to the visible
        // columns and a NULL typed as one, by the scan's own writer under
        // the scan's own shape, when there is any of that to do. With the
        // shaping switched off the executor decodes the rows instead.
        let listed = requested_row_fetch.columns_fetching_data.len();
        let trim = *visible_columns < listed;
        let has_nullable = null_flag_positions.iter().any(Option::is_some);
        let shape = if trim || has_nullable || *predicate_needs_extra_columns {
            if !crate::core::row::shaped::enabled() || !crate::core::rql::executor::row_retrim_on() {
                return None;
            }
            Some(crate::core::row::shaped::RowShape::new(
                schema.name.as_str().into(),
                "".into(),
                listed,
                null_flag_positions.iter().copied().collect(),
                *visible_columns,
                trim || has_nullable,
            ))
        } else {
            None
        };
        let writer = RowWriter::new(requested_row_fetch, shape.as_ref());
        if !writer.usable() {
            return None;
        }

        let (handle, route) = if partitioned {
            let handle = database.express_handle_partitioned(table_name)?;
            let part = handle.part()?;
            let mut levels = SmallVec::new();
            for level in part.spec().ok()?.levels() {
                levels.push(
                    index
                        .slots
                        .iter()
                        .position(|slot| slot.write_order == level.write_order && slot.db_type == level.db_type)?,
                );
            }
            let uid = part.uid();
            (handle, Some((uid, levels)))
        } else {
            (database.express_handle(table_name)?, None)
        };

        Some(Self {
            table: table_name.into(),
            handle,
            route,
            shape_epoch,
            slots: index.slots.clone(),
            key_fetch: query_row_fetch.clone(),
            writer,
            limit: *limit,
            text_typed: false,
        })
    }

    /// The table the plan reads.
    pub(crate) fn table(&self) -> &str {
        &self.table
    }

    /// This execution's answer (`2` and its rows), from its values as the
    /// client wrote them, by parameter number. `None` when the lane cannot
    /// answer it for certain: the caller runs the statement.
    pub(crate) fn run(&self, database: &Database, literals: &[&str]) -> Option<Vec<u8>> {
        // A replica that must first confirm it leads cannot wait here.
        #[cfg(feature = "sharding_raft")]
        if !crate::core::shard::raft_apply::read_confirmed() {
            return Why::Declined.left();
        }
        let mut bound: SmallVec<[(u32, DbType, SmallVec<[u8; 16]>); 3]> = SmallVec::new();
        for slot in &self.slots {
            let value = key_value_bytes(literals.get(slot.param)?, &slot.db_type)?;
            bound.push((slot.write_order, slot.db_type.clone(), value));
        }
        let levels: SmallVec<[(u32, DbType, &[u8]); 3]> =
            bound.iter().map(|(wo, ty, bytes)| (*wo, ty.clone(), bytes.as_slice())).collect();
        let mut answer = Vec::with_capacity(96);
        answer.push(2u8);
        let read = match &self.route {
            None => database.express_table(&self.handle, self.shape_epoch, |table| {
                table.express_point(&levels, &self.key_fetch, &self.writer, self.limit, &mut answer)
            }),
            Some((uid, at)) => database.express_partitioned(&self.handle, self.shape_epoch, |part| {
                let key: SmallVec<[(u32, DbType, &[u8]); 3]> = at.iter().map(|&i| levels[i].clone()).collect();
                let range = part.keyed_range(*uid, &key)?;
                let epoch = part.epoch().ok()?;
                // One partition, open: a closed one is opened by the
                // statement path, which may wait; none materialized, a
                // range a reshape split, are its too.
                let planned = part.materialized_in(&epoch, range).ok()?;
                let [(_, Some(table))] = planned.as_slice() else {
                    return None;
                };
                let read = table.express_point(&levels, &self.key_fetch, &self.writer, self.limit, &mut answer)?;
                // The read's snapshot was taken after the map was (§4.4 has
                // a statement take it before): a reshape that flipped the
                // map since may have let a writer put a row the snapshot
                // sees where this map does not look. Unflipped, every write
                // the snapshot sees went where this map says.
                if !Arc::ptr_eq(&part.epoch().ok()?, &epoch) {
                    return None;
                }
                Some(read)
            }),
        };
        match read {
            Some(_) => {
                ANSWERED.fetch_add(1, Ordering::Relaxed);
                #[cfg(test)]
                test_counters::note(&self.table);
                Some(answer)
            }
            None => {
                DECLINED.fetch_add(1, Ordering::Relaxed);
                Why::Declined.left()
            }
        }
    }
}

/// Per-table counts of what the lane answered, for tests that run beside
/// others: the process-wide [`ANSWERED`] cannot say which table's.
#[cfg(test)]
pub(crate) mod test_counters {
    use std::collections::HashMap;
    use std::sync::{Mutex, OnceLock};

    fn answered() -> &'static Mutex<HashMap<String, usize>> {
        static MAP: OnceLock<Mutex<HashMap<String, usize>>> = OnceLock::new();
        MAP.get_or_init(Default::default)
    }

    pub(crate) fn note(table: &str) {
        *answered().lock().unwrap().entry(table.to_string()).or_default() += 1;
    }

    fn off() -> &'static Mutex<Vec<String>> {
        static OFF: OnceLock<Mutex<Vec<String>>> = OnceLock::new();
        OFF.get_or_init(Default::default)
    }

    /// Keeps the lane off `table`, for a test of what the statement path
    /// does there, beside tests of the lane: the switch is the process's.
    pub(crate) fn keep_off(table: &str) {
        off().lock().unwrap().push(table.to_string());
    }

    pub(crate) fn kept_off(table: &str) -> bool {
        off().lock().unwrap().iter().any(|t| t == table)
    }

    /// How many reads of `table` the lane answered.
    pub(crate) fn answered_on(table: &str) -> usize {
        answered().lock().unwrap().get(table).copied().unwrap_or(0)
    }
}

/// A learned statement's express plan, made the first time it is asked for
/// and kept with the parse it was made from: `None` inside once the lane
/// was found unable to answer the statement.
pub(crate) type ExpressSlot = OnceLock<Option<Arc<ExpressPlan>>>;
