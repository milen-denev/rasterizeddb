//! The vectorised engine for queries over columnar tables (plan §3.4, A3/A4).
//!
//! [`try_run`] answers a SELECT when a table it reads is a columnar table
//! (the others may be row tables, read whole) and every construct in it is
//! one the planner knows. Rows are read
//! from the row groups, and those changed since or not frozen yet from the
//! table's row files under the statement's snapshot
//! ([`super::store::view`]). Otherwise it answers `None`, and the
//! statement runs on the row executor, which reads the same rows from the
//! table's own row files: a refusal costs time, never correctness.
//!
//! Off switch: `RDB_COLUMNAR_EXEC=0` in the environment, or
//! [`set_enabled`] (`SET CONFIG columnar.exec`).

pub mod answer;
mod by_key;
pub mod expr;
pub mod fallback;
mod held;
mod keys;
mod patterns;
pub mod plan;
mod pool;
pub mod room;
mod spill;
pub use pool::quiet;
mod prune;
mod rewrite;
mod runs;
pub mod run;
mod sort;
pub mod value;
mod window;
mod without_case;

use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, Ordering};

use rclite::Arc;

use super::sql::ast::*;
use crate::core::database::Database;
use crate::core::db_type::DbType;
use super::types::Class;
use crate::core::mvcc::Visibility;
use crate::core::mvcc::transaction::TxId;
use crate::core::row::schema::SchemaField;
use plan::{Catalog, FieldMeta, Planner, TableGroup, TableMeta};
use value::*;

static ENABLED: AtomicBool = AtomicBool::new(true);
static ENV_CHECKED: std::sync::Once = std::sync::Once::new();

/// Whether the engine answers queries (`columnar.exec`).
pub fn enabled() -> bool {
    ENV_CHECKED.call_once(|| {
        if std::env::var("RDB_COLUMNAR_EXEC").is_ok_and(|v| v == "0" || v.eq_ignore_ascii_case("off")) {
            ENABLED.store(false, Ordering::Relaxed);
        }
    });
    ENABLED.load(Ordering::Relaxed)
}

pub fn set_enabled(on: bool) {
    enabled();
    ENABLED.store(on, Ordering::Relaxed);
}

/// How many statements the engine answered and declined, for tests and
/// `SHOW`.
pub static ANSWERED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
pub static DECLINED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

fn decline<T>(sql: &str, why: &str) -> Option<T> {
    DECLINED.fetch_add(1, Ordering::Relaxed);
    if run::tracing() {
        log::warn!("columnar engine declined ({why}): {}", sql.chars().take(120).collect::<String>());
    } else {
        log::debug!("columnar engine declined ({why}): {}", sql.chars().take(120).collect::<String>());
    }
    None
}

/// [`decline`], unless a column-only table is read (`only`): then the
/// statement's refusal, since the row executor does not read one.
fn declined<T>(only: bool, sql: &str, why: &str) -> Option<Result<T, String>> {
    let passed_on = decline(sql, why);
    if !only {
        return passed_on;
    }
    Some(Err(format!("0A000: this statement is not supported on a column-only table: the columnar engine does not run it ({why})")))
}

/// Answers `sql` from row groups, or `None` for the row executor. `Some(Err)`
/// is the statement's own error (a division by zero, a subquery of two rows).
///
/// `scales` are the decimal places the wire reads each output column's
/// DECIMAL cells at (`executor::query_output_scales`); the engine computes at
/// [`DECIMAL_SCALE`](crate::core::value_codec::DECIMAL_SCALE) and rounds to
/// them on the way out. `None` leaves every column at that scale.
pub async fn try_run(database: &Arc<Database>, sql: &str, tx: TxId, scales: Option<Vec<u32>>) -> Option<Result<Vec<u8>, String>> {
    let scales = match scales {
        Some(s) => Scales::Given(s),
        // Described without scales: every DECIMAL at the engine's.
        None => Scales::Engine,
    };
    Some(answer(database, sql, tx, Some(scales), false).await?.and_then(|a| match a.rows {
        Rows::Whole(rows) => Ok(rows),
        Rows::Chunks(_) => Err("columnar engine: an answer in chunks that nobody asked for".into()),
    }))
}

/// A statement's answer with the description it goes out under: the
/// columns' names and types, and the decimal places of each.
pub struct Described {
    pub rows: Rows,
    pub fields: Vec<(String, DbType)>,
    pub scales: Vec<u32>,
}

/// An answer's rows as they are sent.
pub enum Rows {
    /// All of them, behind the byte that says so.
    Whole(Vec<u8>),
    /// More than is held at once: a part at a time.
    Chunks(answer::Answer),
}

#[derive(Clone)]
enum Scales {
    /// The caller's (the description it already sent).
    Given(Vec<u32>),
    Engine,
}

/// Set once a columnar table's schema has been read or written in this
/// process: until then no statement is parsed for the engine.
static ANY_COLUMNAR: AtomicBool = AtomicBool::new(false);

pub fn note_columnar() {
    ANY_COLUMNAR.store(true, Ordering::Relaxed);
}

/// Whether this process has seen a columnar table.
pub fn any_columnar() -> bool {
    ANY_COLUMNAR.load(Ordering::Relaxed)
}

/// Whether `sql` is worth handing to the engine whole, before the statement
/// path splits it: the engine is on, a columnar table exists, and the text
/// is a query (`SELECT`, `WITH`, `(`). Cheap; the engine itself decides.
pub fn may_answer(sql: &str) -> bool {
    if !ANY_COLUMNAR.load(Ordering::Relaxed) || !enabled() {
        return false;
    }
    let t = sql.trim_start();
    t.starts_with('(')
        || t.get(..6).is_some_and(|w| w.eq_ignore_ascii_case("select"))
        || t.get(..4).is_some_and(|w| w.eq_ignore_ascii_case("with"))
}

/// Whether the engine would take `sql` whole: [`may_answer`], it parses,
/// and it reads every table the query names ([`takes`]). For a path that would otherwise
/// split the statement before the engine sees it (the native protocol's
/// direct one), to send it where the engine is asked first.
pub fn wants(database: &Database, sql: &str) -> bool {
    if !may_answer(sql) {
        return false;
    }
    let Ok(q) = super::sql::parse_query(sql) else { return false };
    let mut names = HashSet::new();
    let mut ctes = HashSet::new();
    tables_of(&q, &mut names, &mut ctes);
    takes(database, sql, &q, &names)
}

/// Whether the engine reads every one of `names`, and is the one to: a
/// columnar table is among them, or the query says something only this
/// engine knows.
fn takes(database: &Database, sql: &str, q: &Query, names: &HashSet<String>) -> bool {
    if without_case::compares(database, q, names) || without_case::given(sql) {
        return false;
    }
    let mut columnar = false;
    let all = names.iter().all(|n| {
        database.schema_view(n).is_some_and(|v| {
            let is = v.schema().special.is_columnar();
            columnar |= is;
            // A ledger table is read as any row table: its guard is on
            // what writes it.
            let special = v.schema().special;
            is || (!special.is_special() || special == crate::core::row::schema::SpecialTable::Ledger) && !n.starts_with("pg_") && (!n.starts_with("__") || n.starts_with(crate::core::rql::rollups::STORE)) && !n.starts_with("information_schema")
        })
    });
    // (An encrypted column is for the path that knows whose role reads it.)
    !names.is_empty() && all && (columnar || only_here(q)) && !crate::core::column_crypto::touches(database, sql)
}

/// 0: not read yet; 1: on; 2: off.
static BY_KEY: std::sync::atomic::AtomicU8 = std::sync::atomic::AtomicU8::new(0);

/// Whether a query that names its rows by a unique key is left to the row
/// executor (`analytics.key_reads_by_index`, `RDB_COLUMNAR_KEY_READS=0` at
/// start).
pub fn by_key_on() -> bool {
    match BY_KEY.load(Ordering::Relaxed) {
        1 => true,
        2 => false,
        _ => {
            let on = !std::env::var("RDB_COLUMNAR_KEY_READS").is_ok_and(|v| matches!(v.trim(), "0" | "off" | "false"));
            BY_KEY.store(if on { 1 } else { 2 }, Ordering::Relaxed);
            on
        }
    }
}

pub fn set_by_key(on: bool) {
    BY_KEY.store(if on { 1 } else { 2 }, Ordering::Relaxed);
}

/// The most rows a query may name by key and still be read by index.
const KEYED_MOST: usize = 64;

/// A column a query's WHERE holds to constants: its name, how many of them,
/// and the one whole number it is held to.
type Held<'a> = (&'a Ident, usize, Option<i128>);

/// The one table `q` reads, when it is a plain SELECT of it with nothing
/// only this engine knows, and the columns its WHERE holds to constants.
fn held_by_constants(q: &Query) -> Option<(String, Vec<Held<'_>>)> {
    let SetExpr::Select(s) = &q.body else { return None };
    let [TableRef::Table { name, .. }] = s.from.as_slice() else { return None };
    let selection = s.selection.as_ref()?;
    if !q.with.is_empty() || only_here(q) {
        return None;
    }
    let mut nested = false;
    plan::each_expr(q, &mut |e| nested |= matches!(e, Expr::Subquery(_) | Expr::InSubquery { .. } | Expr::Exists { .. }));
    if nested {
        return None;
    }
    fn constant(e: &Expr) -> bool {
        match e {
            Expr::Literal(l) => !matches!(l, Literal::Null),
            Expr::Cast { expr, .. } | Expr::Unary { op: UnOp::Neg, expr } => constant(expr),
            _ => false,
        }
    }
    fn whole(e: &Expr) -> Option<i128> {
        match e {
            Expr::Literal(Literal::Int(v)) => Some(*v),
            Expr::Unary { op: UnOp::Neg, expr } => whole(expr).map(|v| -v),
            _ => None,
        }
    }
    fn pinned<'a>(e: &'a Expr, out: &mut Vec<Held<'a>>) {
        match e {
            Expr::Binary { op: BinOp::And, left, right } => {
                pinned(left, out);
                pinned(right, out);
            }
            Expr::Binary { op: BinOp::Eq, left, right } => match (&**left, &**right) {
                (Expr::Column { name, .. }, k) | (k, Expr::Column { name, .. }) if constant(k) => out.push((name, 1, whole(k))),
                _ => {}
            },
            Expr::InList { expr, list, negated: false } if !list.is_empty() && list.iter().all(constant) => {
                if let Expr::Column { name, .. } = &**expr {
                    out.push((name, list.len(), None));
                }
            }
            _ => {}
        }
    }
    let mut held = Vec::new();
    pinned(selection, &mut held);
    (!held.is_empty()).then(|| (name.folded(), held))
}

/// Whether `q` reads one table and its WHERE names, by constants, every
/// column of the primary key or of a unique key of it: at most
/// [`KEYED_MOST`] rows, which an index finds.
fn by_key(database: &Database, q: &Query) -> bool {
    let Some((name, held)) = held_by_constants(q) else { return false };
    let Some(view) = database.schema_view(&name) else { return false };
    let schema = view.schema();
    if !schema.special.is_columnar() || schema.special.is_column_only() {
        return false;
    }
    let values = |column: &str| held.iter().filter(|(n, ..)| n.text.eq_ignore_ascii_case(column)).map(|(_, k, _)| *k).min();
    // The rows a key's columns name together, when all are held.
    let rows = |columns: &mut dyn Iterator<Item = &str>| columns.map(values).try_fold(1usize, |n, k| Some(n.saturating_mul(k?)));
    let few = |n: Option<usize>| n.is_some_and(|n| n <= KEYED_MOST);
    if let Some(key) = &schema.primary_key
        && few(rows(&mut std::iter::once(key.as_str())))
    {
        return true;
    }
    if schema.unique_keys.iter().any(|k| {
        !k.is_deleted && k.is_whole() && !k.columns.is_empty() && few(rows(&mut k.columns.iter().map(|c| c.as_str())))
    }) {
        return true;
    }
    schema.secondary_indexes.iter().any(|i| {
        use crate::core::index::Method;
        if i.is_deleted || !i.unique || i.columns.is_empty() || !matches!(i.method, Method::BTree | Method::Hash) {
            return false;
        }
        let names: Option<Vec<&str>> = i
            .columns
            .iter()
            .map(|wo| schema.fields.iter().find(|f| !f.is_deleted && f.write_order == u64::from(*wo)).map(|f| f.name.as_str()))
            .collect();
        names.is_some_and(|names| few(rows(&mut names.into_iter())))
    })
}

/// The most rows an index is thought to find for a query that is still
/// read by it: fewer than a fiftieth of a row group.
const INDEXED_MOST: u64 = 2048;

/// Whether `q` reads one table and its WHERE holds the first column of one
/// of its indexes to constants that few rows have, by what its row groups
/// know of the column: the least and greatest value of each, and how many
/// different ones.
fn by_index(database: &Database, q: &Query, catalog: &Catalog) -> bool {
    let Some((name, held)) = held_by_constants(q) else { return false };
    let (Some(view), Some(meta)) = (database.schema_view(&name), catalog.get(&name)) else { return false };
    let schema = view.schema();
    if !schema.special.is_columnar() || schema.special.is_column_only() {
        return false;
    }
    schema.secondary_indexes.iter().any(|i| {
        use crate::core::index::Method;
        if i.is_deleted || !matches!(i.method, Method::BTree | Method::Hash) {
            return false;
        }
        let field = |wo: &u32| meta.fields.iter().find(|f| f.write_order == u64::from(*wo));
        let of = |f: &FieldMeta| held.iter().filter(|(n, ..)| n.text.eq_ignore_ascii_case(&f.name)).min_by_key(|(_, k, _)| *k).copied();
        // (A hash index answers by all its columns.)
        if i.method == Method::Hash && !i.columns.iter().all(|wo| field(wo).is_some_and(|f| of(f).is_some())) {
            return false;
        }
        let Some(first) = i.columns.first().and_then(field) else { return false };
        let Some((_, values, one)) = of(first) else { return false };
        let one = one.filter(|_| first.ty == Ty::Int);
        let mut likely = 0u64;
        for g in &meta.groups {
            let Some(k) = g.fields.iter().position(|w| *w == first.write_order) else { continue };
            let stats = &g.columns[k].stats;
            if let (Some(v), Some((lo, hi))) = (one, stats.int_range)
                && (v < lo || v > hi)
            {
                continue;
            }
            let rows = g.rows as u64;
            // (None counted: more than a dictionary holds.)
            let distinct = stats.distinct.map_or(rows.min(super::chunk::DICT_MAX as u64 + 1), u64::from).max(1);
            likely += rows.div_ceil(distinct) * values as u64;
            if likely > INDEXED_MOST {
                return false;
            }
        }
        true
    })
}

/// Whether `q` has a construct the row executor does not know.
fn only_here(q: &Query) -> bool {
    fn set(s: &SetExpr) -> bool {
        match s {
            SetExpr::Select(s) => {
                let star = |i: &SelectItem| matches!(i, SelectItem::Wildcard { exclude, replace, .. } if exclude.len() + replace.len() > 0);
                s.qualify.is_some() || s.group_all || s.items.iter().any(star) || s.from.iter().any(table)
            }
            SetExpr::SetOp { left, right, .. } => set(left) || set(right),
            SetExpr::Query(q) => only_here(q),
        }
    }
    fn table(t: &TableRef) -> bool {
        match t {
            TableRef::Table { .. } => false,
            TableRef::Derived { query, .. } => only_here(query),
            TableRef::Join { left, right, .. } => table(left) || table(right),
        }
    }
    let mut found = q.with.iter().any(|c| only_here(&c.query)) || set(&q.body);
    plan::each_expr(q, &mut |e| match e {
        Expr::Function { name, .. } => found |= plan::own_function(name),
        Expr::Column { qualifier: None, name } => found |= name.text == ALL_COLUMNS,
        _ => {}
    });
    found
}

/// The columns `sql` answers with, where the engine is the one to answer
/// it: what it is described as before it runs. The tables are taken as
/// empty, so nothing is read.
pub async fn describe(database: &Arc<Database>, sql: &str) -> Option<Vec<(String, DbType)>> {
    if !may_answer(sql) {
        return None;
    }
    let q = super::sql::parse_query(sql).ok()?;
    let wanted = plan::wanted_columns(&q);
    let mut names = HashSet::new();
    tables_of(&q, &mut names, &mut HashSet::new());
    if !takes(database, sql, &q, &names) {
        return None;
    }
    let mut catalog = Catalog::new();
    for name in names {
        let mode = crate::core::mvcc::table_locks::TableMode::AccessShare;
        let opened = database.relation_for(&name, crate::core::mvcc::owner::ensure(), mode);
        let relation = crate::core::rights::engine_step(crate::core::rights::Step::Shape, opened).await.ok()??;
        let crate::core::database::Relation::Plain(table) = relation else { return None };
        let segment = super::store::held(&table).await;
        let (fields, _) = fields_of(&table.schema, wanted.as_ref(), false, plain_read(&q))?;
        let meta = TableMeta { name: name.clone(), fields, groups: Vec::new(), rows: 0, segment, table };
        catalog.insert(name, std::sync::Arc::new(meta));
    }
    let handle = tokio::runtime::Handle::current();
    let planned = on_blocking_thread(move || {
        let ctx = run::Ctx::new(handle);
        let mut q = q;
        let planner = Planner { catalog: &catalog, wanted };
        prepare(&mut q, &[], &planner, &ctx).ok()?;
        let planned = planner.query(&q, &[]).ok()?;
        plan::sound(&planned.plan).ok()?;
        let shape = planned.plan.shape();
        Some(planned.names.into_iter().zip(shape.into_iter().map(|(_, db)| db)).collect())
    });
    planned.await.ok()?
}

/// [`try_run`] for a caller that describes the result from what the engine
/// says (the PostgreSQL protocol's statement path, before the rewrites that
/// would split the statement): scales as [`plan::output_scales`] gives them.
///
/// With `chunks`, an answer larger than is well held comes as such.
pub async fn try_run_described(database: &Arc<Database>, sql: &str, tx: TxId, chunks: bool) -> Option<Result<Described, String>> {
    answer(database, sql, tx, None, chunks).await
}

/// `f` on a thread that may block, under this statement's clock (its `now()`
/// and its time zone) and its cancel signal, which a task-local does not take
/// there.
fn on_blocking_thread<R: Send + 'static>(f: impl FnOnce() -> R + Send + 'static) -> tokio::task::JoinHandle<R> {
    let clock = crate::core::statement_clock::current();
    let signal = crate::core::cancel::current();
    tokio::task::spawn_blocking(move || {
        crate::core::cancel::on_thread(signal, move || crate::core::statement_clock::on_thread(clock, f))
    })
}

/// The error of a statement whose thread ended by itself: a column of more
/// text than one can hold says so.
fn ended(e: tokio::task::JoinError) -> String {
    let e = match e.try_into_panic() {
        Ok(why) if crate::core::stack_limit::said(&*why).is_some() => {
            return crate::core::stack_limit::said(&*why).unwrap_or_default().to_string();
        }
        Ok(why) => match why.downcast_ref::<&str>() {
            Some(why) if why.starts_with("53200:") => return why.to_string(),
            Some(why) => why.to_string(),
            None => why.downcast_ref::<String>().cloned().unwrap_or_else(|| "a worker failed".into()),
        },
        Err(e) => e.to_string(),
    };
    format!("columnar engine: {e}")
}

async fn answer(database: &Arc<Database>, sql: &str, tx: TxId, given: Option<Scales>, chunks: bool) -> Option<Result<Described, String>> {
    // A statement the engine gives up keeps no snapshot of its taking: the
    // row executor, or the column-only copy, takes the statement's own.
    let mark = crate::core::rql::statement_snapshot::mark();
    let past_38 = |r: &Option<Result<Described, String>>| {
        matches!(r, Some(Err(e)) if e.starts_with(fallback::REFUSAL) && e.contains(fallback::PAST_38))
    };
    let mut result = Box::pin(answer_taken(database, sql, tx, given.clone(), false, chunks)).await;
    // A NUMERIC past 38 digits in a column-only table, read as it is (the
    // copy the row executor is given, `fallback`): each cell passed through.
    if past_38(&result) && super::sql::parse_query(sql).is_ok_and(|q| plain_read(&q)) {
        crate::core::rql::statement_snapshot::rewind(mark);
        result = Box::pin(answer_taken(database, sql, tx, given, true, chunks)).await;
    }
    match &result {
        None => crate::core::rql::statement_snapshot::rewind(mark),
        Some(Err(e)) if e.starts_with(fallback::REFUSAL) => crate::core::rql::statement_snapshot::rewind(mark),
        _ => {}
    }
    result
}

async fn answer_taken(
    database: &Arc<Database>,
    sql: &str,
    tx: TxId,
    given: Option<Scales>,
    raw: bool,
    chunks: bool,
) -> Option<Result<Described, String>> {
    if !enabled() {
        return None;
    }
    let q = match super::sql::parse_query(sql) {
        Ok(q) => q,
        Err(e) => return decline(sql, &e),
    };
    let wanted = plan::wanted_columns(&q);
    let mut names = HashSet::new();
    let mut ctes = HashSet::new();
    tables_of(&q, &mut names, &mut ctes);
    if names.is_empty() {
        return decline(sql, "reads no table");
    }
    // A column-only table is no other executor's to read: what the engine
    // does not run is refused, with its reason.
    let only = names.iter().any(|n| database.schema_view(n).is_some_and(|v| v.schema().special.is_column_only()));
    if !takes(database, sql, &q, &names) {
        return declined(only, sql, "a table the engine does not read, or none that is columnar");
    }
    // A query whose rows a unique key names: found by the table's index,
    // where the engine would read a row group for each.
    if !only && by_key_on() && by_key(database, &q) {
        return decline(sql, "its rows are found by a unique key, which the row executor reads by index");
    }
    if let Some(wrong) = patterns::refused(sql) {
        return Some(Err(wrong));
    }
    let mut tables = Vec::with_capacity(names.len());
    for name in names {
        let relation = match database.relation_for(&name, crate::core::mvcc::owner::ensure(), crate::core::mvcc::table_locks::TableMode::AccessShare).await {
            Ok(Some(r)) => r,
            Ok(None) => return declined(only, sql, "a table is not found"),
            // Refused by the role's rights, a wait for its lock that ended,
            // or a serializable transaction that must fail for this read
            // (`mvcc::ssi`, which records it with the lock): the statement's
            // own error, which no other executor answers otherwise.
            Err(e) => return Some(Err(e)),
        };
        let crate::core::database::Relation::Plain(table) = relation else { return declined(only, sql, "partitioned table") };
        // Rows written one statement at a time wait in a column-only
        // table's row files: enough of them are moved into its row groups.
        // More than a query reads from there: moved first.
        match super::store::waiting(&table).await {
            Some(slots) if slots > super::store::LOOSE_MOST => {
                let moving = Box::pin(crate::pgwire::declared_partition_statements::analytics::move_waiting(database, &name));
                if let Err((_, e)) = crate::core::rights::engine_step(crate::core::rights::Step::ColumnarUpkeep, moving).await {
                    log::warn!("columnar: the rows of {name} could not be moved into row groups: {e}");
                }
            }
            Some(_) => crate::pgwire::declared_partition_statements::analytics::move_waiting_soon(database.clone(), name.clone()),
            None => {}
        }
        tables.push((name, table));
    }
    // The statement's snapshot, taken with every table locked and before any
    // of them is looked into (`store::view`).
    let shared = tables[0].1.shared_visibility_for(tx);
    let mut catalog = Catalog::new();
    let plain = plain_read(&q);
    for (name, table) in tables {
        let visibility = table.renewed(shared.clone());
        let passing = crate::core::rql::statement_snapshot::passed_over(table.writer_mark(), &visibility);
        match load_meta(&name, table, wanted.as_ref(), passing.as_ref().unwrap_or(&visibility), raw, plain, true).await {
            Ok(Some(mut meta)) => {
                Box::pin(by_key::narrow(&q, &mut meta)).await;
                catalog.insert(name, std::sync::Arc::new(meta));
            }
            Ok(None) => return declined(only, sql, "a table holds a type the engine does not compute in, or too much outside its row groups"),
            Err(e) => return Some(Err(e)),
        }
    }
    // A query that an index answers with few rows: left to it.
    if !only && by_key_on() && by_index(database, &q, &catalog) {
        return decline(sql, "an index finds its few rows, which the row executor reads");
    }
    let handle = tokio::runtime::Handle::current();
    let sql_owned = sql.to_string();
    let room = room::Room::new(crate::core::cancel::current(), database.location.as_ref().map(std::path::PathBuf::from));
    if crate::core::policy_hooks::installed() {
        let _ = room.shared.set(crate::core::policy_hooks::tenancy().limits(&database.name).max_bytes.unwrap_or(u64::MAX));
    }
    // Tests of what goes to files name the tables whose statements do so.
    #[cfg(test)]
    if catalog.keys().any(|n| room::forced_for_tests().lock().unwrap().contains(n.as_str())) {
        room.force();
    }
    #[cfg(test)]
    if let Some(bytes) = catalog.keys().find_map(|n| room::given_for_tests().lock().unwrap().get(n.as_str()).copied()) {
        room.give(bytes);
    }
    let joined = on_blocking_thread(move || {
        crate::idle_trim::columnar_statement();
        room::within(Some(room), move || {
        let ctx = run::Ctx::new(handle);
        let mut q = q;
        let planner = Planner { catalog: &catalog, wanted };
        if let Err(e) = prepare(&mut q, &[], &planner, &ctx) {
            // (Its walk takes more of the stack than the row executor's.)
            if !only && e == crate::core::stack_limit::MESSAGE {
                return declined(only, &sql_owned, &e);
            }
            return Some(Err(e));
        }
        let mut planned = match planner.query(&q, &[]) {
            Ok(p) => p,
            Err(e) => return declined(only, &sql_owned, &e),
        };
        planned.plan = finished(planned.plan, &ctx, false);
        if let Err(e) = plan::sound(&planned.plan) {
            return declined(only, &sql_owned, &e);
        }
        let shape = planned.plan.shape();
        // (Asked by the executor: the rows are another statement's input.)
        let inner = given.is_some();
        let scales = match given {
            Some(Scales::Given(s)) => s,
            Some(Scales::Engine) => vec![crate::core::value_codec::DECIMAL_SCALE; shape.len()],
            None => plan::output_scales(&planned.plan),
        };
        let fields: Vec<(String, DbType)> =
            planned.names.iter().cloned().zip(shape.iter().map(|(_, db)| db.clone())).collect();
        // Written out as it is made, and each batch let go of in turn: the
        // answer is not held twice over, nor all of it where it is large.
        let out = answer::Writer::new(scales.clone());
        let out = if inner { out.unpadded() } else { out };
        match run::run_out(&planned.plan, &ctx, &out) {
            Ok(()) => {}
            // A NUMERIC past the engine's 38 digits: the row executor carries
            // it at any size (wide_numeric).
            Err(e) if e.contains(crate::core::rql::expr::PAST_38_DIGITS) => {
                return declined(only, &sql_owned, fallback::PAST_38);
            }
            Err(e) if e.contains(expr::INFINITE_TIME) => return declined(only, &sql_owned, expr::INFINITE_TIME),
            Err(e) => return Some(Err(e)),
        }
        let rows = out.finish().and_then(|a| if chunks && a.in_file() { Ok(Rows::Chunks(a)) } else { a.whole().map(Rows::Whole) });
        let rows = match rows {
            Ok(rows) => rows,
            Err(e) => return Some(Err(e)),
        };
        ANSWERED.fetch_add(1, Ordering::Relaxed);
        Some(Ok(Described { rows, fields, scales }))
        })
    })
    .await;
    joined.unwrap_or_else(|e| Some(Err(ended(e))))
}

/// Whether `q` reads one table's columns as they are: `SELECT` of columns
/// (or `*`) from a table, with no condition, grouping, order or limit. Such a
/// read may pass NUMERIC cells through untouched (`value::Raw::Numeric`),
/// which nothing else may, their bytes not ordering as their values do.
fn plain_read(q: &Query) -> bool {
    let SetExpr::Select(s) = &q.body else { return false };
    q.with.is_empty()
        && q.order_by.is_empty()
        && q.limit.is_none()
        && q.offset.is_none()
        && !s.distinct
        && s.distinct_on.is_empty()
        && matches!(s.from.as_slice(), [TableRef::Table { .. }])
        && s.selection.is_none()
        && s.group_by.is_empty()
        && s.sets.is_none()
        && !s.group_all
        && s.having.is_none()
        && s.qualify.is_none()
        && s.items.iter().all(|i| match i {
            SelectItem::Wildcard { exclude, replace, .. } => exclude.is_empty() && replace.is_empty(),
            SelectItem::Expr { expr: Expr::Column { .. }, .. } => true,
            SelectItem::Expr { .. } => false,
        })
}

/// A table's fields as the engine computes in them, and the stored ones of
/// those that are wanted; `None` when all are and one is of a type it does
/// not know. A shredded JSON column is one of those: what the table holds is
/// the `uuid` its document is found by, which is no answer to anybody. So is
/// a text whose collation calls other bytes equal, but for a plain read
/// (`plain`): the engine compares bytes.
#[allow(clippy::type_complexity)]
fn fields_of(
    schema: &crate::core::row::schema::TableSchema,
    wanted: Option<&HashSet<String>>,
    raw: bool,
    plain: bool,
) -> Option<(Vec<FieldMeta>, Vec<(SchemaField, Class)>)> {
    let all_fields = super::store::group_fields(&schema.fields);
    let shredded = |name: &str| schema.json_columns.iter().any(|j| !j.is_deleted && j.column.eq_ignore_ascii_case(name));
    let mut fields = Vec::new();
    let mut read: Vec<(SchemaField, Class)> = Vec::new();
    // (Asked once: a table of many columns would be walked for each.)
    let folding = !plain && crate::core::rql::collation::any(&schema.fields);
    for (f, class) in &all_fields {
        // `timestamp` and `timestamptz` are stored alike and shown apart.
        // And a `character(n)` is stored as text and compared, and shown,
        // blank-padded.
        let db = match (f.literal_type(), f.text_typmod()) {
            (DbType::TIMESTAMP, _) => DbType::TIMESTAMP,
            // A `cidr` is stored as an `inet` and always shows its prefix.
            (DbType::CIDR, _) => DbType::CIDR,
            // A `json` is stored as text, and neither compared nor sorted.
            (DbType::JSONTEXT, _) => DbType::JSONTEXT,
            (DbType::STRING, Some(crate::core::rql::type_modifier::TextTypmod::Bpchar(n))) => DbType::bpchar(n),
            _ => f.db_type.clone(),
        };
        let scale = f.scale.unwrap_or(crate::core::value_codec::DECIMAL_SCALE);
        let folded = folding && !crate::core::rql::collation::of(&f.name, &schema.fields).is_binary();
        let ty = ty_of(&db).filter(|_| !folded && !shredded(&f.name)).map(|ty| match (ty, class) {
            (Ty::Dec(_), Class::Int { .. }) if scale <= DEC_SCALE => Ty::Dec(scale as u8),
            // A plain read passes each value's cell through, past 38 digits
            // too ([`plain_read`]).
            (Ty::Dec(_), Class::Fixed(_)) if raw => Ty::Raw(value::Raw::Numeric),
            // Each value with places of its own, or more than the engine's.
            (Ty::Dec(_), _) => Ty::Num,
            (ty, _) => ty,
        });
        let Some(ty) = ty else {
            if wanted.is_none() {
                return None;
            }
            continue;
        };
        if wanted.is_none_or(|w| plan::wants(w, &f.name)) {
            read.push((f.clone(), *class));
        }
        fields.push(FieldMeta {
            // (As it is spelled: `"Name"` and `name` are two columns.)
            name: f.name.clone(),
            ty,
            db,
            class: *class,
            write_order: f.write_order,
            scale,
            varchar: matches!(f.text_typmod(), Some(crate::core::rql::type_modifier::TextTypmod::Varchar(_))),
            element: (f.db_type == DbType::ARRAY).then(|| match f.text_typmod() {
                Some(crate::core::rql::type_modifier::TextTypmod::Element(raw)) => crate::core::rql::type_modifier::element_code(raw),
                _ => DbType::STRING.to_byte(),
            }),
        });
    }
    Some((fields, read))
}

/// A table as the statement under `visibility` reads it: `None` when it
/// holds a field the engine cannot compute in (only when all columns are
/// wanted; one that is named is refused by the binder), or more rows outside
/// its row groups than are read for a query.
async fn load_meta(
    name: &str,
    table: Arc<crate::core::row::table::Table<crate::core::storage_providers::backend::DbStorageProvider>>,
    wanted: Option<&HashSet<String>>,
    visibility: &Visibility,
    raw: bool,
    plain: bool,
    // Whether the rows outside a column-only table's groups are read too.
    waiting: bool,
) -> Result<Option<TableMeta>, String> {
    let Some((fields, read)) = fields_of(&table.schema, wanted, raw, plain) else { return Ok(None) };
    if table.io_pointers().is_err() {
        return Ok(None);
    }
    let refreeze = table.schema.special.is_columnar() && super::store::refreeze_enabled();
    let (stored, classes): (Vec<SchemaField>, Vec<Class>) = read.into_iter().unzip();
    let view = match super::store::view(&table, visibility, &stored, waiting).await {
        Ok(Some(v)) => v,
        Ok(None) => {
            // Too much of it outside its groups: the row executor's this
            // time, and the next query's once it is frozen.
            if refreeze {
                super::store::refreeze_soon(table.clone());
            }
            return Ok(None);
        }
        Err(e) => return Err(format!("{name}: {e}")),
    };
    if view.freeze && refreeze {
        super::store::refreeze_soon(table.clone());
    }
    let mut groups: Vec<TableGroup> =
        view.groups.into_iter().map(|(meta, gone)| TableGroup { meta, gone, made: None }).collect();
    for (cols, rows) in view.loose {
        let (bytes, columns) = super::group::encode_group(&classes, &cols)?;
        let meta = super::group::GroupMeta {
            id: u64::MAX,
            addr: u64::MAX,
            seg_offset: 0,
            seg_len: bytes.len() as u64,
            rows: rows as u32,
            created_tx: 0,
            dropped_tx: None,
            first_slot: 0,
            slots: rows as u64,
            changed: false,
            fields: stored.iter().map(|f| f.write_order).collect(),
            columns,
            tail: None,
        };
        groups.push(TableGroup { meta: std::sync::Arc::new(meta), gone: None, made: Some(std::sync::Arc::new(bytes)) });
    }
    // Many small groups cost a query more than their rows: put together once
    // it has read them.
    if table.schema.special.is_column_only()
        && groups.len() > super::store::rewrite::MANY_SMALL
        && super::store::rewrite::enabled()
    {
        let most = super::store::rewrite::group_size(&table);
        let small = groups.iter().filter(|g| g.made.is_none() && super::store::rewrite::is_small(g, most)).count();
        if small > super::store::rewrite::MANY_SMALL {
            super::store::reclaim_soon(table.clone());
        }
    }
    let gone = |g: &TableGroup| g.gone.as_ref().map_or(0, |b| b.iter().map(|w| w.count_ones() as u64).sum());
    let rows = groups.iter().map(|g| g.rows as u64 - gone(g)).sum();
    Ok(Some(TableMeta { name: name.to_string(), fields, groups, rows, segment: view.segment, table }))
}

fn tables_of(q: &Query, out: &mut HashSet<String>, ctes: &mut HashSet<String>) {
    // A body reads the tables and earlier items it names, not its own item:
    // `WITH t AS (SELECT * FROM t)` reads the table `t`.
    for c in &q.with {
        tables_of(&c.query, out, ctes);
        ctes.insert(c.name.folded());
    }
    set_tables(&q.body, out, ctes);
    for o in &q.order_by {
        expr_tables(&o.expr, out, ctes);
    }
}

fn set_tables(s: &SetExpr, out: &mut HashSet<String>, ctes: &mut HashSet<String>) {
    match s {
        SetExpr::Select(sel) => {
            for t in &sel.from {
                table_tables(t, out, ctes);
            }
            for it in &sel.items {
                if let SelectItem::Expr { expr, .. } = it {
                    expr_tables(expr, out, ctes);
                }
            }
            for e in sel.clauses() {
                expr_tables(e, out, ctes);
            }
        }
        SetExpr::SetOp { left, right, .. } => {
            set_tables(left, out, ctes);
            set_tables(right, out, ctes);
        }
        SetExpr::Query(q) => tables_of(q, out, ctes),
    }
}

fn table_tables(t: &TableRef, out: &mut HashSet<String>, ctes: &mut HashSet<String>) {
    match t {
        TableRef::Table { name, .. } => {
            let n = name.folded();
            if !ctes.contains(&n) {
                out.insert(n);
            }
        }
        TableRef::Derived { query, .. } => tables_of(query, out, ctes),
        TableRef::Join { left, right, on, .. } => {
            table_tables(left, out, ctes);
            table_tables(right, out, ctes);
            if let Some(on) = on {
                expr_tables(on, out, ctes);
            }
        }
    }
}

fn expr_tables(e: &Expr, out: &mut HashSet<String>, ctes: &mut HashSet<String>) {
    let mut subs = Vec::new();
    e.walk(&mut |x| match x {
        Expr::Exists { query, .. } | Expr::Subquery(query) | Expr::InSubquery { query, .. } => subs.push((**query).clone()),
        _ => {}
    });
    for q in subs {
        tables_of(&q, out, ctes);
    }
}

// ------------------------------------------------------------ prepare

/// A statement's plan as it is run; `keep` for a scalar subquery's, run
/// before it ([`rewrite::rewrite`]).
fn finished(plan: plan::Plan, ctx: &run::Ctx, keep: bool) -> plan::Plan {
    let plan = plan::optimize(plan);
    if run::RAW.load(Ordering::Relaxed) {
        return prune::prune_all(plan);
    }
    let have: HashSet<std::sync::Arc<str>> = ctx.shared.lock().unwrap().keys().cloned().collect();
    rewrite::fused(prune::prune_all(rewrite::rewrite(plan, &|k| have.contains(k), keep)))
}

/// Runs every uncorrelated scalar subquery, innermost first, and puts its
/// value in its place. A correlated one does not plan on its own and is left
/// for the planner to decorrelate.
fn prepare(q: &mut Query, outer_ctes: &[Cte], planner: &Planner, ctx: &run::Ctx) -> Result<(), String> {
    let mut ctes: Vec<Cte> = outer_ctes.to_vec();
    for i in 0..q.with.len() {
        let mut c = q.with[i].clone();
        prepare(&mut c.query, &ctes, planner, ctx)?;
        q.with[i] = c.clone();
        ctes.push(c);
    }
    prepare_set(&mut q.body, &ctes, planner, ctx)
}

fn prepare_set(s: &mut SetExpr, ctes: &[Cte], planner: &Planner, ctx: &run::Ctx) -> Result<(), String> {
    match s {
        SetExpr::Select(sel) => {
            for t in sel.from.iter_mut() {
                prepare_table(t, ctes, planner, ctx)?;
            }
            for it in sel.items.iter_mut() {
                if let SelectItem::Expr { expr, alias } = it {
                    // Named by what it was written as, not by the constant.
                    let name = (alias.is_none() && expr.has_subquery()).then(|| plan::output_name(expr).0);
                    prepare_expr(expr, ctes, planner, ctx)?;
                    if let Some(text) = name {
                        *alias = Some(Ident { text, quoted: true });
                    }
                }
            }
            for e in sel.selection.iter_mut().chain(&mut sel.having).chain(&mut sel.qualify) {
                prepare_expr(e, ctes, planner, ctx)?;
            }
            Ok(())
        }
        SetExpr::SetOp { left, right, .. } => {
            prepare_set(left, ctes, planner, ctx)?;
            prepare_set(right, ctes, planner, ctx)
        }
        SetExpr::Query(q) => prepare(q, ctes, planner, ctx),
    }
}

fn prepare_table(t: &mut TableRef, ctes: &[Cte], planner: &Planner, ctx: &run::Ctx) -> Result<(), String> {
    match t {
        TableRef::Table { .. } => Ok(()),
        TableRef::Derived { query, .. } => prepare(query, ctes, planner, ctx),
        TableRef::Join { left, right, on, .. } => {
            prepare_table(left, ctes, planner, ctx)?;
            prepare_table(right, ctes, planner, ctx)?;
            if let Some(on) = on {
                prepare_expr(on, ctes, planner, ctx)?;
            }
            Ok(())
        }
    }
}

fn prepare_expr(e: &mut Expr, ctes: &[Cte], planner: &Planner, ctx: &run::Ctx) -> Result<(), String> {
    crate::core::stack_limit::check()?;
    match e {
        Expr::Subquery(q) => {
            prepare(q, ctes, planner, ctx)?;
            if let Ok(planned) = planner.query(q, ctes) {
                let shape = planned.plan.shape();
                if shape.len() != 1 {
                    return Err("42601: subquery must return only one column".into());
                }
                let plan = finished(planned.plan, ctx, true);
                // Left as it is, which the planner then refuses: a value the
                // engine only shows is no constant, and what looks inside
                // one is the row executor's to run.
                if shape[0].0 == Ty::Opaque || plan::sound(&plan).is_err() {
                    return Ok(());
                }
                let batches = run::run(&plan, ctx)?;
                let all = Batch::concat(batches, &shape);
                if all.rows > 1 {
                    return Err("21000: more than one row returned by a subquery used as an expression".into());
                }
                let s = if all.rows == 0 { Scalar::Null } else { all.cols[0].scalar(0) };
                *e = to_literal(&s, shape[0].0, &shape[0].1);
            }
            Ok(())
        }
        Expr::Exists { query, .. } => prepare(query, ctes, planner, ctx),
        Expr::InSubquery { expr, query, .. } => {
            prepare_expr(expr, ctes, planner, ctx)?;
            prepare(query, ctes, planner, ctx)
        }
        e => {
            for x in e.children_mut() {
                prepare_expr(x, ctes, planner, ctx)?;
            }
            Ok(())
        }
    }
}

/// A computed value as a constant of the same type.
fn to_literal(s: &Scalar, ty: Ty, db: &DbType) -> Expr {
    // A value carried as its stored bytes is said as its text, of its type:
    // also a NULL, which keeps the type so.
    if let Ty::Raw(raw) = ty {
        let l = match s {
            Scalar::Str(b) => Literal::Str(match raw {
                value::Raw::Uuid => crate::core::value_codec::format_uuid(b),
                value::Raw::Inet => crate::core::value_codec::format_inet(b).unwrap_or_default(),
                value::Raw::Cidr => crate::core::value_codec::format_cidr(b).unwrap_or_default(),
                value::Raw::Mac | value::Raw::Mac8 => crate::core::pg_types::format_macaddr(b),
                value::Raw::Bytea => crate::core::value_codec::format_bytea(b),
                value::Raw::Time => crate::core::pg_types::format_time(b).unwrap_or_default(),
                value::Raw::Numeric => {
                    crate::core::rql::wide_numeric::read_cell(b, None).map(|v| v.to_text()).unwrap_or_default()
                }
            }),
            _ => Literal::Null,
        };
        let name = match raw {
            value::Raw::Uuid => "UUID",
            value::Raw::Inet => "INET",
            value::Raw::Cidr => "CIDR",
            value::Raw::Mac => "MACADDR",
            value::Raw::Mac8 => "MACADDR8",
            value::Raw::Bytea => "BYTEA",
            value::Raw::Time => "TIME",
            value::Raw::Numeric => "NUMERIC",
        };
        return Expr::Cast { expr: Box::new(Expr::Literal(l)), ty: TypeName { name: name.into(), modifiers: Vec::new() } };
    }
    // An interval of fixed length as the difference it is of (an interval
    // constant is shown as written, `25:00:00`, not as `ts - ts` is).
    if ty == Ty::Iv {
        let at = |micros: Option<i64>| match micros {
            Some(v) => to_literal(&Scalar::Int(v), Ty::Ts, &DbType::TIMESTAMP),
            None => to_literal(&Scalar::Null, Ty::Ts, &DbType::TIMESTAMP),
        };
        let v = if let Scalar::Int(v) = s { Some(*v) } else { None };
        return Expr::Binary { op: super::sql::ast::BinOp::Sub, left: Box::new(at(v)), right: Box::new(at(v.map(|_| 0))) };
    }
    let l = Expr::Literal(match (s, ty) {
        (Scalar::Null, _) => Literal::Null,
        (Scalar::Bool(b), _) => Literal::Bool(*b),
        (Scalar::Int(v), Ty::Date) => {
            Literal::Date(expr::day_text(*v))
        }
        (Scalar::Int(v), Ty::Ts) => Literal::Timestamp(crate::core::value_codec::format_timestamp_us(*v)),
        (Scalar::Int(v), _) => Literal::Int(*v as i128),
        // With every place it is shown with: the text says them.
        (Scalar::Dec(v), Ty::Dec(s)) => Literal::Number(num_of(*v, s).to_text()),
        (Scalar::Dec(v), _) => Literal::Number(num_of(*v, DEC_SCALE as u8).to_text()),
        (Scalar::Num(v), _) => Literal::Number(v.to_text()),
        (Scalar::F64(v), _) => Literal::Float(*v),
        (Scalar::Str(b), _) => Literal::Str(String::from_utf8_lossy(b).into_owned()),
    });
    // A NULL keeps its type.
    if s.is_null() {
        let name = match db {
            DbType::I16 => "SMALLINT",
            DbType::I32 => "INTEGER",
            DbType::I64 => "BIGINT",
            DbType::DECIMAL => "NUMERIC",
            DbType::F64 => "DOUBLE PRECISION",
            DbType::F32 => "REAL",
            DbType::BOOL => "BOOLEAN",
            DbType::DATE => "DATE",
            DbType::TIMESTAMP => "TIMESTAMP",
            DbType::DATETIME => "TIMESTAMPTZ",
            _ => return l,
        };
        return Expr::Cast { expr: Box::new(l), ty: TypeName { name: name.into(), modifiers: Vec::new() } };
    }
    let cast = |e: Expr, name: &str, modifiers| Expr::Cast { expr: Box::new(e), ty: TypeName { name: name.into(), modifiers } };
    match (s, db) {
        (Scalar::F64(_), DbType::F32) => return cast(l, "REAL", Vec::new()),
        (Scalar::Str(_), DbType::BPCHAR(0)) => return cast(l, "BPCHAR", Vec::new()),
        (Scalar::Str(_), DbType::BPCHAR(n)) => return cast(l, "BPCHAR", vec![i64::from(*n)]),
        // With a blank at its end it matters beside a `character(n)` whether
        // it is a text or a varchar, which is not known here.
        (Scalar::Str(b), DbType::STRING) if b.last() == Some(&b' ') => return cast(l, expr::SOME_STRING, Vec::new()),
        _ => {}
    }
    // An instant stays one: a bare timestamp is a wall clock.
    if let (Scalar::Int(v), Ty::Ts, DbType::DATETIME) = (s, ty, db) {
        let text = Expr::Literal(Literal::Str(crate::core::value_codec::format_timestamptz_us(*v)));
        return Expr::Cast { expr: Box::new(text), ty: TypeName { name: "TIMESTAMPTZ".into(), modifiers: Vec::new() } };
    }
    // A bigint stays one however small it is.
    if matches!((s, db), (Scalar::Int(_), DbType::I64 | DbType::U32)) && ty == Ty::Int {
        return Expr::Cast { expr: Box::new(l), ty: TypeName { name: "BIGINT".into(), modifiers: Vec::new() } };
    }
    l
}

/// A row group, a flag for each of its rows, whether a condition holds for
/// it, and the rows that were gone before it was asked.
pub type Hits = (std::sync::Arc<crate::core::columnar::group::GroupMeta>, Vec<bool>, super::store::Gone);

/// The rows of column-only `table`'s row groups, as `visibility` sees them,
/// that `where_sql` (the condition of an `UPDATE` or a `DELETE`) is true for: each group
/// that holds any, with a flag a row. The rows outside the groups are not
/// looked at. The condition is the columnar engine's to compute, whether or
/// not the engine answers queries ([`enabled`]): no other executor reads the
/// groups.
pub async fn matching_rows(
    table: Arc<crate::core::row::table::Table<crate::core::storage_providers::backend::DbStorageProvider>>,
    where_sql: &str,
    alias: Option<&str>,
    visibility: &Visibility,
) -> Result<Vec<Hits>, String> {
    let found = matching_rows_as(table.clone(), where_sql, alias, visibility, false).await;
    match found {
        // A NUMERIC past the engine's 38 digits: its column is read as it is
        // stored, and compared so.
        Err(e) if e.contains(crate::core::rql::expr::PAST_38_DIGITS) => {
            matching_rows_as(table, where_sql, alias, visibility, true).await
        }
        found => found,
    }
}

/// Whether `e` is an error of the statement itself, told with its SQLSTATE or
/// by words that have one, and not a reason the engine declines for.
fn told_as_is(e: &str) -> bool {
    let coded = e.as_bytes().get(..6).is_some_and(|c| {
        c[5] == b':' && c[..5].iter().all(|b| b.is_ascii_digit() || b.is_ascii_uppercase()) && !c.starts_with(b"0A000")
    });
    coded || e.contains(crate::core::range_ops::CROSSED_BOUNDS)
}

/// [`matching_rows`], the NUMERIC columns read as they are stored when `raw`.
async fn matching_rows_as(
    table: Arc<crate::core::row::table::Table<crate::core::storage_providers::backend::DbStorageProvider>>,
    where_sql: &str,
    alias: Option<&str>,
    visibility: &Visibility,
    raw: bool,
) -> Result<Vec<Hits>, String> {
    let name = table.schema.name.clone();
    // No row group: every row is the row files', whose DELETE the row
    // executor runs, whatever the condition.
    if super::store::groups_seen(&table, visibility).await.map_err(|e| format!("{name}: {e}"))?.is_empty() {
        return Ok(Vec::new());
    }
    let alias = alias.map(|a| format!(" AS {a}")).unwrap_or_default();
    let sql = format!("SELECT 1 FROM {}{alias} WHERE {where_sql}", crate::core::rql::views::quote_ident(&name));
    let of = name.clone();
    let refused = move |why: &str| {
        if told_as_is(why) {
            return why.to_string();
        }
        format!("0A000: this condition of an UPDATE or a DELETE is not supported on column-only table \"{of}\", which holds more rows than the row executor is given: {why}")
    };
    let mut q = super::sql::parse_answered(&sql).map_err(|e| refused(&e))?;
    let folded = without_case::folded(&table.schema.fields);
    if !folded.is_empty()
        && let SetExpr::Select(s) = &mut q.body
        && let Some(condition) = &mut s.selection
    {
        without_case::on_keys(condition, &folded).map_err(|e| refused(&e))?;
    }
    let wanted = plan::wanted_columns(&q);
    let Some(mut meta) = load_meta(&name.clone(), table, wanted.as_ref(), visibility, raw, false, false).await? else {
        return Err(refused("it reads a type the columnar engine does not compute in"));
    };
    Box::pin(by_key::narrow(&q, &mut meta)).await;
    let mut catalog = Catalog::new();
    catalog.insert(name.clone(), std::sync::Arc::new(meta));
    let handle = tokio::runtime::Handle::current();
    let joined = on_blocking_thread(move || {
        let ctx = run::Ctx::new(handle);
        let mut q = q;
        let planner = Planner { catalog: &catalog, wanted };
        prepare(&mut q, &[], &planner, &ctx).map_err(|e| refused(&e))?;
        let planned = planner.query(&q, &[]).map_err(|e| refused(&e))?;
        let plan = finished(planned.plan, &ctx, false);
        plan::sound(&plan).map_err(|e| refused(&e))?;
        // `WHERE false`, or NULL: no row.
        let mut node = &plan;
        while let plan::Plan::Project { input, .. } | plan::Plan::Filter { input, .. } = node {
            node = input;
        }
        if matches!(node, plan::Plan::Empty(_)) {
            return Ok(Vec::new());
        }
        run::matching(&plan, &ctx).map_err(|e| {
            if e.contains(crate::core::rql::expr::PAST_38_DIGITS) || e.contains(expr::INFINITE_TIME) || e.starts_with("its condition") {
                refused(&e)
            } else {
                e
            }
        })
    })
    .await;
    joined.unwrap_or_else(|e| Err(ended(e)))
}
