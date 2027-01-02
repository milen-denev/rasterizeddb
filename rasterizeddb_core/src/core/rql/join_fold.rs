//! Grouping before joining.
//!
//! `SELECT d.name, sum(f.v) FROM f JOIN d ON d.id = f.d_id GROUP BY d.name`
//! made a tuple for every row of `f`, projected it into a row and found that
//! row's group by `d.name`, though the rows of one `d_id` all go the same
//! way. Here the large relation, the fact, is first folded on its own by
//! the columns the rest of the statement reads of it (its join keys and the
//! grouping columns it holds), from the scan's cells. Each group then goes
//! through the join as one row, and its accumulators are merged into the
//! groups its tuples belong to ([`Folder::absorb`]): as many times as it has
//! partners, as each of its rows would have been.
//!
//! Only what the rest of the join is known not to tell apart is put
//! together, so every join kind that keeps the fact's rows whole, several
//! dimensions, duplicate keys and any HAVING, ORDER BY or LIMIT mean what
//! they did. [`plan_for`] answers `None` for anything else, and the fold
//! itself gives up when the keys hardly repeat.

use crate::core::row::row::{Column, Row};
use crate::core::row::schema::{SchemaField, TableSchema};
use crate::core::rql::aggregate::{AggCall, AggregateFilter, AggregatePlan, ArgExpression, ComputedInput, Folder, SelectItem};
use crate::core::rql::expr::{Cond, Expr};
use crate::core::rql::join::{JoinPlan, RowSet, may_be_unmatched_in};
use crate::core::rql::nullable::flag_field;
use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};

/// 0 until the environment is read, then 1 for on and 2 for off.
static SWITCH: AtomicU8 = AtomicU8::new(0);
/// The fewest row slots a relation is folded ahead for.
static LEAST_SLOTS: AtomicU64 = AtomicU64::new(20_000);
static FOLDS: AtomicU64 = AtomicU64::new(0);

/// On unless the server was started with `RDB_JOIN_FOLD=0`.
pub fn enabled() -> bool {
    match SWITCH.load(Ordering::Relaxed) {
        1 => true,
        2 => false,
        _ => {
            let on = std::env::var_os("RDB_JOIN_FOLD").is_none_or(|v| v != "0");
            SWITCH.store(if on { 1 } else { 2 }, Ordering::Relaxed);
            on
        }
    }
}

/// For a test that runs one statement both ways: on or off, and for tables
/// of how many row slots.
#[doc(hidden)]
pub fn set(on: bool, least_slots: u64) {
    SWITCH.store(if on { 1 } else { 2 }, Ordering::Relaxed);
    LEAST_SLOTS.store(least_slots, Ordering::Relaxed);
}

/// How many joins have been answered this way.
#[doc(hidden)]
pub fn folds() -> u64 {
    FOLDS.load(Ordering::Relaxed)
}

pub(crate) fn note() {
    FOLDS.fetch_add(1, Ordering::Relaxed);
}

/// Whether a fact of `fact` slots is worth folding ahead of relations of
/// `others` slots together.
pub(crate) fn worthwhile(fact: u64, others: u64) -> bool {
    fact >= LEAST_SLOTS.load(Ordering::Relaxed) && others <= fact / 4
}

/// How one relation of a join is folded ahead of it.
pub struct FactFold {
    /// Its place in [`JoinPlan::relations`].
    pub fact: usize,
    /// The statement's aggregates, in their places, over the relation's own
    /// rows and grouped by `keys`.
    pub plan: AggregatePlan,
    /// What the rest of the statement reads of the relation.
    pub keys: Vec<SchemaField>,
    /// Each key's `__null_` companion, for a column that has one.
    flags: Vec<Option<SchemaField>>,
    /// Every column the fold reads, companions included.
    pub reads: Vec<SchemaField>,
}

/// How `plan` is answered by folding relation `fact` first, when it can be.
pub fn plan_for(plan: &JoinPlan, fact: usize, schema: &TableSchema) -> Option<FactFold> {
    let agg = plan.aggregate.as_ref()?;
    if plan.relations.len() < 2 || plan.distinct || plan.post_join.is_some() || !agg.computed_keys.is_empty() {
        return None;
    }
    // A condition on tuples or pairs may read any of the fact's columns, and
    // an unmatched row of the other side is no row of the fact's.
    if plan.relations.iter().any(|r| r.left_condition.is_some() || r.pair_condition.is_some() || r.match_condition.is_some())
        || plan.relations[fact].require_unmatched
        || may_be_unmatched_in(plan, fact)
    {
        return None;
    }
    let mut mapper = Mapper { plan, fact, schema, reads: Vec::new() };
    let mut keys: Vec<SchemaField> = Vec::new();
    let mut key = |field: &SchemaField| {
        if !keys.iter().any(|k| k.write_order == field.write_order) {
            keys.push(field.clone());
        }
    };
    for (at, relation) in plan.relations.iter().enumerate() {
        let Some(join) = relation.join.as_ref() else { continue };
        for (left, right) in &join.keys {
            let name = match (join.left_rel == fact, at == fact) {
                (true, _) => left,
                (_, true) => right,
                _ => continue,
            };
            key(schema.fields.iter().find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(name))?);
        }
    }
    for field in &agg.group_by {
        let item = plan.items.get(field.write_order as usize)?;
        if !item.reads_column() {
            return None;
        }
        if item.rel == fact {
            key(&item.field);
        }
    }
    if keys.is_empty() {
        return None;
    }
    let nothing = || SelectItem::Literal { bytes: Vec::new(), db_type: crate::core::db_type::DbType::NULL, label: String::new() };
    let mut aggregates = 0;
    let mut items = Vec::with_capacity(agg.items.len());
    for item in &agg.items {
        items.push(match item {
            SelectItem::Window { .. } => return None,
            SelectItem::Aggregate { .. } => {
                aggregates += 1;
                mapper.aggregate(item)?
            }
            SelectItem::Computed { expr, inputs, db_type, label } => {
                aggregates += inputs.len();
                let inputs = inputs.iter().map(|i| mapper.input(i)).collect::<Option<Vec<_>>>()?;
                SelectItem::Computed { expr: expr.clone(), inputs, db_type: db_type.clone(), label: label.clone() }
            }
            SelectItem::Column { .. } | SelectItem::Literal { .. } | SelectItem::Scalar { .. } | SelectItem::RowExpr { .. } => nothing(),
        });
    }
    let having = match &agg.having {
        None => None,
        Some(having) => {
            let mut having = having.clone();
            for item in &mut having.aggregates {
                *item = mapper.aggregate(item)?;
            }
            Some(having)
        }
    };
    if aggregates == 0 {
        return None;
    }
    let mut reads = mapper.reads;
    for k in &keys {
        add_with_flag(&mut reads, k, schema);
    }
    let flags = keys.iter().map(|k| flag_field(&k.name, &schema.fields).cloned()).collect();
    Some(FactFold {
        fact,
        flags,
        plan: AggregatePlan {
            items,
            group_by: keys.clone(),
            computed_keys: Vec::new(),
            having,
            order_by: Vec::new(),
            limit: None,
            offset: None,
        },
        keys,
        reads,
    })
}

fn add_with_flag(reads: &mut Vec<SchemaField>, field: &SchemaField, schema: &TableSchema) {
    for f in [Some(field), flag_field(&field.name, &schema.fields)].into_iter().flatten() {
        if !reads.iter().any(|r| r.write_order == f.write_order) {
            reads.push(f.clone());
        }
    }
}

/// Moves what an aggregate reads from the joined row's columns to the
/// fact's own.
struct Mapper<'a> {
    plan: &'a JoinPlan,
    fact: usize,
    schema: &'a TableSchema,
    reads: Vec<SchemaField>,
}

impl Mapper<'_> {
    /// The fact's column that position `at` of the projected row holds.
    fn projected(&self, at: u64) -> Option<SchemaField> {
        let item = self.plan.items.get(at as usize)?;
        (item.reads_column() && item.rel == self.fact).then(|| item.field.clone())
    }

    /// The fact's column that `at` is in the combined row.
    fn combined(&self, at: u64) -> Option<SchemaField> {
        let layout = self.plan.order_layout.as_ref()?;
        let place = layout.columns.get(self.fact)?.iter().position(|c| *c == at)?;
        self.plan.relations[self.fact].fetch_columns.get(place).cloned()
    }

    fn schema_of(&mut self, fields: Vec<SchemaField>) -> Vec<SchemaField> {
        let mut own = Vec::new();
        for f in &fields {
            add_with_flag(&mut own, f, self.schema);
            add_with_flag(&mut self.reads, f, self.schema);
        }
        own
    }

    /// An argument: a column, or what the projection computes in its place.
    #[allow(clippy::type_complexity)]
    fn argument(
        &mut self,
        arg: &Option<SchemaField>,
        arg_expr: &Option<ArgExpression>,
    ) -> Option<(Option<SchemaField>, Option<ArgExpression>)> {
        let Some(field) = arg else { return arg_expr.is_none().then_some((None, None)) };
        if arg_expr.is_some() {
            return None;
        }
        if let Some(mut own) = self.projected(field.write_order) {
            own.scale = field.scale;
            add_with_flag(&mut self.reads, &own, self.schema);
            return Some((Some(own), None));
        }
        let mut expr = self.plan.items.get(field.write_order as usize)?.expr.clone()?;
        let mut read = Vec::new();
        let moved = expr.map_columns(&mut |f| match self.combined(f.write_order) {
            Some(own) => {
                read.push(own.clone());
                *f = own;
                true
            }
            None => false,
        });
        if !moved || read.is_empty() {
            return None;
        }
        let schema = self.schema_of(read);
        Some((Some(field.clone()), Some(ArgExpression { expr, schema })))
    }

    fn filter(&mut self, filter: &Option<AggregateFilter>) -> Option<Option<AggregateFilter>> {
        let Some(filter) = filter else { return Some(None) };
        let mut condition: Cond = filter.condition.clone();
        let mut read = Vec::new();
        let moved = condition.map_columns(&mut |f| match self.projected(f.write_order) {
            Some(own) => {
                read.push(own.clone());
                *f = own;
                true
            }
            None => false,
        });
        if !moved {
            return None;
        }
        let schema = self.schema_of(read);
        Some(Some(AggregateFilter { condition, schema }))
    }

    /// A list in no written order may come in any, but is left in the one
    /// the join gives it; an ordered one is ordered at the end.
    fn call(&mut self, func: crate::core::rql::aggregate::AggFunc, call: &Option<Box<AggCall>>) -> Option<Option<Box<AggCall>>> {
        let collects = func.collects();
        let Some(call) = call else { return (!collects).then_some(None) };
        if collects && call.order.is_empty() {
            return None;
        }
        let mut call = call.clone();
        for key in &mut call.order {
            let mut read = Vec::new();
            let moved = key.expr.map_columns(&mut |f: &mut SchemaField| match self.projected(f.write_order) {
                Some(own) => {
                    read.push(own.clone());
                    *f = own;
                    true
                }
                None => false,
            });
            if !moved {
                return None;
            }
            key.schema = self.schema_of(read);
        }
        Some(Some(call))
    }

    fn aggregate(&mut self, item: &SelectItem) -> Option<SelectItem> {
        let SelectItem::Aggregate { func, arg, label, filter, arg_expr, distinct, call } = item else { return None };
        let call = self.call(*func, call)?;
        let (arg, arg_expr) = self.argument(arg, arg_expr)?;
        let filter = self.filter(filter)?;
        Some(SelectItem::Aggregate { func: *func, arg, label: label.clone(), filter, arg_expr, distinct: *distinct, call })
    }

    fn input(&mut self, input: &ComputedInput) -> Option<ComputedInput> {
        let call = self.call(input.func, &input.call)?;
        let (arg, arg_expr) = self.argument(&input.arg, &input.arg_expr)?;
        let filter = self.filter(&input.filter)?;
        Some(ComputedInput { func: input.func, arg, arg_expr, filter, call, distinct: input.distinct })
    }
}

/// The fact's groups as the rows the join reads: each holds the keys alone.
pub fn rows_of(fold: &FactFold, folder: &Folder<'_>) -> Result<RowSet, String> {
    let mut bytes = Vec::new();
    for g in 0..folder.groups() {
        crate::core::cancel::turn(crate::core::cancel::A_ROW * (1 + fold.keys.len()))?;
        let mut row = Row { position: 0, columns: Default::default(), length: 0 };
        for ((field, flag), part) in fold.keys.iter().zip(&fold.flags).zip(folder.key_of(g)) {
            let mut data = crate::memory_pool::MEMORY_POOL.acquire(part.as_ref().map_or(0, Vec::len));
            if let Some(part) = part.as_ref().filter(|p| !p.is_empty()) {
                data.into_slice_mut().copy_from_slice(part);
            }
            row.columns.push(Column {
                schema_id: field.write_order as u32,
                data,
                column_type: if part.is_some() { field.db_type.clone() } else { crate::core::db_type::DbType::NULL },
            });
            // The projection reads a NULL from the companion alone, as it
            // does in a row of the table: without it a NULL key was a zero.
            if let Some(flag) = flag {
                let mut data = crate::memory_pool::MEMORY_POOL.acquire(1);
                data.into_slice_mut().copy_from_slice(&crate::core::rql::nullable::flag_bytes(part.is_none()));
                row.columns.push(Column { schema_id: flag.write_order as u32, data, column_type: flag.db_type.clone() });
            }
        }
        row.extend_serialized(&mut bytes);
    }
    RowSet::from_serialized(bytes)
}

/// The columns an expression names, each handed to `each`, which moves it
/// and says whether it could.
impl Expr {
    pub(crate) fn map_columns(&mut self, each: &mut dyn FnMut(&mut SchemaField) -> bool) -> bool {
        match self {
            Expr::Column(field) | Expr::JsonPath { column: field, .. } => each(field),
            Expr::Null | Expr::Literal { .. } | Expr::Scalar(_) => true,
            Expr::PathOf { base, .. } => base.map_columns(each),
            Expr::DynamicPath { base, keys, .. } => base.map_columns(each) && keys.iter_mut().all(|k| k.map_columns(each)),
            Expr::Concat(a, b) | Expr::NullIf(a, b) | Expr::Mod(a, b) | Expr::Arith(a, _, b) => {
                a.map_columns(each) && b.map_columns(each)
            }
            Expr::Call(_, args) | Expr::Coalesce(args) | Expr::Least(args) | Expr::Greatest(args) => {
                args.iter_mut().all(|a| a.map_columns(each))
            }
            Expr::Cast(inner, _) | Expr::NumericCast { value: inner, .. } | Expr::TypmodCast { value: inner, .. } => {
                inner.map_columns(each)
            }
            Expr::Truth(cond) => cond.map_columns(each),
            // Of one statement's rows, which no join reads.
            Expr::ByKey(_) => false,
            Expr::Case { whens, otherwise } => {
                whens.iter_mut().all(|(c, e)| c.map_columns(each) && e.map_columns(each))
                    && otherwise.as_mut().is_none_or(|o| o.map_columns(each))
            }
        }
    }
}

impl Cond {
    pub(crate) fn map_columns(&mut self, each: &mut dyn FnMut(&mut SchemaField) -> bool) -> bool {
        match self {
            Cond::Cmp(c) => {
                c.left.map_columns(each) && c.right.as_mut().is_none_or(|r| r.map_columns(each))
            }
            Cond::And(parts) | Cond::Or(parts) => parts.iter_mut().all(|p| p.map_columns(each)),
            Cond::Not(inner) => inner.map_columns(each),
        }
    }
}
