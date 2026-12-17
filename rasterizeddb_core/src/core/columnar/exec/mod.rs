//! The vectorised engine for queries over columnar tables (plan §3.4, A3/A4).
//!
//! [`try_run`] answers a SELECT when every table it reads is a columnar
//! table and every construct in it is one the planner knows. Rows are read
//! from the row groups, and those changed since or not frozen yet from the
//! table's row files under the statement's snapshot
//! ([`super::store::view`]). Otherwise it answers `None`, and the
//! statement runs on the row executor, which reads the same rows from the
//! table's own row files: a refusal costs time, never correctness.
//!
//! Off switch: `RDB_COLUMNAR_EXEC=0` in the environment, or
//! [`set_enabled`] (`SET CONFIG columnar.exec`).

pub mod expr;
mod keys;
pub mod plan;
mod pool;
pub use pool::quiet;
mod prune;
pub mod run;
mod sort;
pub mod value;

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
    Some(answer(database, sql, tx, Some(scales)).await?.map(|a| a.rows))
}

/// A statement's answer with the description it goes out under: the
/// columns' names and types, and the decimal places of each.
pub struct Described {
    pub rows: Vec<u8>,
    pub fields: Vec<(String, DbType)>,
    pub scales: Vec<u32>,
}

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
/// and every table it reads is columnar. For a path that would otherwise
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
    !names.is_empty() && names.iter().all(|n| database.schema_view(n).is_some_and(|v| v.schema().special.is_columnar()))
}

/// [`try_run`] for a caller that describes the result from what the engine
/// says (the PostgreSQL protocol's statement path, before the rewrites that
/// would split the statement): scales as [`plan::output_scales`] gives them.
pub async fn try_run_described(database: &Arc<Database>, sql: &str, tx: TxId) -> Option<Result<Described, String>> {
    answer(database, sql, tx, None).await
}

async fn answer(database: &Arc<Database>, sql: &str, tx: TxId, given: Option<Scales>) -> Option<Result<Described, String>> {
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
    let mut tables = Vec::with_capacity(names.len());
    for name in names {
        let relation = match database.relation_for(&name, crate::core::mvcc::owner::ensure(), crate::core::mvcc::table_locks::TableMode::AccessShare).await {
            Ok(Some(r)) => r,
            _ => return decline(sql, "a table is not found"),
        };
        let crate::core::database::Relation::Plain(table) = relation else { return decline(sql, "partitioned table") };
        if !table.schema.special.is_columnar() {
            return decline(sql, "a table is not columnar");
        }
        tables.push((name, table));
    }
    // The statement's snapshot, taken with every table locked and before any
    // of them is looked into (`store::view`).
    let visibility = tables[0].1.read_visibility_for(tx);
    if let Visibility::AsOf { manager, .. } = &visibility
        && manager.ssi.tracks(tx)
    {
        return decline(sql, "a serializable transaction's reads are recorded by the row executor");
    }
    let mut catalog = Catalog::new();
    for (name, table) in tables {
        match load_meta(&name, table, wanted.as_ref(), &visibility).await {
            Ok(Some(meta)) => {
                catalog.insert(name, std::sync::Arc::new(meta));
            }
            Ok(None) => return decline(sql, "a table holds a type the engine does not compute in, or too much outside its row groups"),
            Err(e) => return Some(Err(e)),
        }
    }
    let handle = tokio::runtime::Handle::current();
    let sql_owned = sql.to_string();
    let joined = tokio::task::spawn_blocking(move || {
        crate::idle_trim::columnar_statement();
        let ctx = run::Ctx::new(handle);
        let mut q = q;
        let planner = Planner { catalog: &catalog, wanted };
        if let Err(e) = prepare(&mut q, &[], &planner, &ctx) {
            return Some(Err(e));
        }
        let mut planned = match planner.query(&q, &[]) {
            Ok(p) => p,
            Err(e) => return decline(&sql_owned, &e),
        };
        planned.plan = prune::prune_all(plan::optimize(planned.plan));
        let shape = planned.plan.shape();
        let scales = match given {
            Some(Scales::Given(s)) => s,
            Some(Scales::Engine) => vec![crate::core::value_codec::DECIMAL_SCALE; shape.len()],
            None => plan::output_scales(&planned.plan),
        };
        let fields: Vec<(String, DbType)> =
            planned.names.iter().cloned().zip(shape.iter().map(|(_, db)| db.clone())).collect();
        let batches = match run::run(&planned.plan, &ctx) {
            Ok(b) => b,
            Err(e) => return Some(Err(e)),
        };
        let mut all = Batch::concat(batches, &shape);
        for (col, scale) in all.cols.iter_mut().zip(&scales) {
            value::rescale_out(col, *scale);
        }
        let mut out = vec![2u8];
        put_rows(&mut out, &all);
        ANSWERED.fetch_add(1, Ordering::Relaxed);
        Some(Ok(Described { rows: out, fields, scales }))
    })
    .await;
    joined.unwrap_or_else(|e| Some(Err(format!("columnar engine: {e}"))))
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
) -> Result<Option<TableMeta>, String> {
    let mut fields = Vec::new();
    // The stored fields of the wanted ones: their values, and NULL flags.
    let mut read: Vec<(SchemaField, Class)> = Vec::new();
    let all_fields = super::store::group_fields(&table.schema.fields);
    for (f, class) in &all_fields {
        // Hidden columns (NULL flags, row versions) are the engine's own
        // business, not the query's.
        if f.name.starts_with("__") {
            continue;
        }
        let lower = f.name.to_ascii_lowercase();
        let db = f.db_type.clone();
        let Some(ty) = ty_of(&db.physical()).or_else(|| ty_of(&db)) else {
            if wanted.is_none() {
                return Ok(None);
            }
            continue;
        };
        let flag = crate::core::rql::nullable::flag_column_name(&f.name);
        let flag = all_fields.iter().find(|(f, _)| f.name.eq_ignore_ascii_case(&flag));
        if wanted.is_none_or(|w| w.contains(&lower) || w.contains(&f.name)) {
            read.push((f.clone(), *class));
            read.extend(flag.cloned());
        }
        fields.push(FieldMeta {
            name: lower,
            ty,
            db,
            class: *class,
            write_order: f.write_order,
            null_flag: flag.map(|(f, _)| f.write_order),
            scale: f.scale.unwrap_or(crate::core::value_codec::DECIMAL_SCALE),
        });
    }
    if table.io_pointers().is_err() {
        return Ok(None);
    }
    let (stored, classes): (Vec<SchemaField>, Vec<Class>) = read.into_iter().unzip();
    let view = match super::store::view(&table, visibility, &stored).await {
        Ok(Some(v)) => v,
        Ok(None) => return Ok(None),
        Err(e) => return Err(format!("{name}: {e}")),
    };
    if view.freeze && super::store::refreeze_enabled() {
        super::store::refreeze_soon(table.clone());
    }
    let mut groups: Vec<TableGroup> =
        view.groups.into_iter().map(|(meta, gone)| TableGroup { meta, gone, made: None }).collect();
    for (cols, rows) in view.loose {
        let (bytes, columns) = super::group::encode_group(&classes, &cols)?;
        let meta = super::group::GroupMeta {
            id: u64::MAX,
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
        };
        groups.push(TableGroup { meta: std::sync::Arc::new(meta), gone: None, made: Some(std::sync::Arc::new(bytes)) });
    }
    let gone = |g: &TableGroup| g.gone.as_ref().map_or(0, |b| b.iter().map(|w| w.count_ones() as u64).sum());
    let rows = groups.iter().map(|g| g.rows as u64 - gone(g)).sum();
    Ok(Some(TableMeta { name: name.to_string(), fields, groups, rows, table }))
}

fn tables_of(q: &Query, out: &mut HashSet<String>, ctes: &mut HashSet<String>) {
    for c in &q.with {
        ctes.insert(c.name.folded());
        tables_of(&c.query, out, ctes);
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
            for e in sel.selection.iter().chain(sel.having.iter()).chain(sel.group_by.iter()) {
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
                if let SelectItem::Expr { expr, .. } = it {
                    prepare_expr(expr, ctes, planner, ctx)?;
                }
            }
            for e in sel.selection.iter_mut().chain(sel.having.iter_mut()) {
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
    match e {
        Expr::Subquery(q) => {
            prepare(q, ctes, planner, ctx)?;
            if let Ok(planned) = planner.query(q, ctes) {
                let shape = planned.plan.shape();
                if shape.len() != 1 {
                    return Err("42601: subquery must return only one column".into());
                }
                let plan = prune::prune_all(plan::optimize(planned.plan));
                let batches = run::run(&plan, ctx)?;
                let all = Batch::concat(batches, &shape);
                if all.rows > 1 {
                    return Err("21000: more than one row returned by a subquery used as an expression".into());
                }
                let s = if all.rows == 0 { Scalar::Null } else { all.cols[0].scalar(0) };
                *e = Expr::Literal(to_literal(&s, shape[0].0, &shape[0].1));
            }
            Ok(())
        }
        Expr::Exists { query, .. } => prepare(query, ctes, planner, ctx),
        Expr::InSubquery { expr, query, .. } => {
            prepare_expr(expr, ctes, planner, ctx)?;
            prepare(query, ctes, planner, ctx)
        }
        Expr::Column { .. } | Expr::Literal(_) => Ok(()),
        Expr::Unary { expr, .. } | Expr::IsNull { expr, .. } | Expr::Cast { expr, .. } | Expr::Extract { expr, .. } => {
            prepare_expr(expr, ctes, planner, ctx)
        }
        Expr::Binary { left, right, .. } => {
            prepare_expr(left, ctes, planner, ctx)?;
            prepare_expr(right, ctes, planner, ctx)
        }
        Expr::Between { expr, low, high, .. } => {
            prepare_expr(expr, ctes, planner, ctx)?;
            prepare_expr(low, ctes, planner, ctx)?;
            prepare_expr(high, ctes, planner, ctx)
        }
        Expr::InList { expr, list, .. } => {
            prepare_expr(expr, ctes, planner, ctx)?;
            for x in list.iter_mut() {
                prepare_expr(x, ctes, planner, ctx)?;
            }
            Ok(())
        }
        Expr::Like { expr, pattern, .. } => {
            prepare_expr(expr, ctes, planner, ctx)?;
            prepare_expr(pattern, ctes, planner, ctx)
        }
        Expr::Case { operand, whens, otherwise } => {
            if let Some(o) = operand {
                prepare_expr(o, ctes, planner, ctx)?;
            }
            for (w, t) in whens.iter_mut() {
                prepare_expr(w, ctes, planner, ctx)?;
                prepare_expr(t, ctes, planner, ctx)?;
            }
            if let Some(o) = otherwise {
                prepare_expr(o, ctes, planner, ctx)?;
            }
            Ok(())
        }
        Expr::Substring { expr, from, len } => {
            prepare_expr(expr, ctes, planner, ctx)?;
            if let Some(f) = from {
                prepare_expr(f, ctes, planner, ctx)?;
            }
            if let Some(l) = len {
                prepare_expr(l, ctes, planner, ctx)?;
            }
            Ok(())
        }
        Expr::Function { args, .. } => {
            for a in args.iter_mut() {
                prepare_expr(a, ctes, planner, ctx)?;
            }
            Ok(())
        }
    }
}

/// A computed value as a literal of the same type.
fn to_literal(s: &Scalar, ty: Ty, _db: &DbType) -> Literal {
    match (s, ty) {
        (Scalar::Null, _) => Literal::Null,
        (Scalar::Bool(b), _) => Literal::Bool(*b),
        (Scalar::Int(v), Ty::Date) => {
            let (y, m, d) = crate::core::value_codec::civil_from_days(*v + 10_957);
            Literal::Date(format!("{y:04}-{m:02}-{d:02}"))
        }
        (Scalar::Int(v), Ty::Ts) => {
            let days = v.div_euclid(86_400_000_000);
            let rem = v.rem_euclid(86_400_000_000);
            let (y, m, d) = crate::core::value_codec::civil_from_days(days);
            let (h, mi, se, us) = (rem / 3_600_000_000, rem / 60_000_000 % 60, rem / 1_000_000 % 60, rem % 1_000_000);
            Literal::Timestamp(format!("{y:04}-{m:02}-{d:02} {h:02}:{mi:02}:{se:02}.{us:06}"))
        }
        (Scalar::Int(v), _) => Literal::Int(*v as i128),
        (Scalar::Dec(v), _) => {
            let neg = *v < 0;
            let a = v.unsigned_abs();
            Literal::Number(format!("{}{}.{:09}", if neg { "-" } else { "" }, a / DEC_ONE as u128, a % DEC_ONE as u128))
        }
        (Scalar::F64(v), _) => Literal::Number(format!("{v:e}")),
        (Scalar::Str(b), _) => Literal::Str(String::from_utf8_lossy(b).into_owned()),
    }
}
