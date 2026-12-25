//! From a parsed query to a plan of operators (plan §3.5).
//!
//! - FROM items become relations; WHERE conjuncts that read one relation are
//!   pushed into it, equalities between two become join edges, and the
//!   relations are joined greedily, smallest estimate first.
//! - A common conjunct of every arm of an OR is taken out of it (TPC-H Q19's
//!   join key), and a relation's own conditions of each arm are pushed into
//!   it as an implied OR.
//! - `EXISTS`, `IN (subquery)` and a correlated scalar subquery compared
//!   with something are decorrelated into semi, anti and outer joins on their
//!   equality correlations. An uncorrelated scalar subquery was already run
//!   and replaced by its value (`super::prepare`).
//! - Anything else is refused, and the statement runs on the row executor.

use std::collections::HashSet;

use rclite::Arc;

use super::expr::{self, bind, Env, TextKind, BE, K};
use super::value::*;
use crate::core::cancel::must_turn;
use crate::core::columnar::group::GroupMeta;
use crate::core::columnar::sql::ast::*;
use crate::core::columnar::types::Class;
use crate::core::db_type::DbType;

/// A columnar table as the planner and the scan see it.
pub struct TableMeta {
    pub name: String,
    pub fields: Vec<FieldMeta>,
    pub groups: Vec<TableGroup>,
    pub rows: u64,
    /// Keeps the groups' bytes where they are while the query runs.
    pub segment: tokio::sync::OwnedRwLockReadGuard<()>,
    pub table: Arc<crate::core::row::table::Table<crate::core::storage_providers::backend::DbStorageProvider>>,
}

/// A row group as one query reads it.
#[derive(Clone)]
pub struct TableGroup {
    pub meta: std::sync::Arc<GroupMeta>,
    /// The rows (a bit each) that are not the group's to give: changed since
    /// it was frozen.
    pub gone: Option<std::sync::Arc<Vec<u64>>>,
    /// The chunks themselves, for the rows no frozen group gives, gathered
    /// for this query; the others' are in the segment file.
    pub made: Option<std::sync::Arc<Vec<u8>>>,
}

impl std::ops::Deref for TableGroup {
    type Target = GroupMeta;
    fn deref(&self) -> &GroupMeta {
        &self.meta
    }
}

impl TableMeta {
    /// Distinct values of field `c`, estimated: an integer column's value
    /// span over every row group, at most the row count; the row count for
    /// any other.
    ///
    /// Each row group's chunk counts its distinct values when there are at
    /// most `DICT_MAX`: when every group's is known, groups whose ranges do
    /// not overlap (rows stored in key order) hold different values, so the
    /// table holds their sum; groups that overlap share them, and the table
    /// holds at least the largest.
    pub fn ndv(&self, c: usize) -> f64 {
        let rows = self.rows.max(1) as f64;
        let f = &self.fields[c];
        let mut range: Option<(i128, i128)> = None;
        let mut spans: Vec<(i128, i128, u32)> = Vec::new();
        let mut all_counted = true;
        let mut largest = 0u32;
        let mut int = true;
        for g in &self.groups {
            let Some(k) = g.fields.iter().position(|w| *w == f.write_order) else { return rows };
            let st = &g.columns[k].stats;
            match st.distinct {
                Some(d) => largest = largest.max(d),
                None => all_counted = false,
            }
            match st.int_range {
                Some((lo, hi)) => {
                    range = Some(range.map_or((lo, hi), |(a, b)| (a.min(lo), b.max(hi))));
                    if let Some(d) = st.distinct {
                        spans.push((lo, hi, d));
                    }
                }
                None => int = false,
            }
        }
        let span = match range {
            Some((lo, hi)) if int => ((hi.saturating_sub(lo)).saturating_add(1) as f64).min(rows).max(1.0),
            _ => rows,
        };
        if !all_counted || self.groups.is_empty() {
            return span;
        }
        if int {
            spans.sort_unstable();
            if spans.windows(2).all(|w| w[0].1 < w[1].0) {
                let sum: f64 = spans.iter().map(|s| s.2 as f64).sum();
                return sum.min(span).max(1.0);
            }
        }
        (largest as f64).min(span).max(1.0)
    }
}

#[derive(Clone, Debug)]
pub struct FieldMeta {
    pub name: String,
    pub ty: Ty,
    pub db: DbType,
    pub class: Class,
    pub write_order: u64,
    /// A DECIMAL column's stored decimal places (`SchemaField::scale`);
    /// the scan brings its values to the engine's scale.
    pub scale: u32,
    /// Declared `character varying`, which a `character(n)` is compared with
    /// in another way than with a `text`.
    pub varchar: bool,
    /// The type of an array column's elements, by its code: `db` is the one
    /// [`DbType::ARRAY`] for all of them.
    pub element: Option<u8>,
}

impl FieldMeta {
    fn kind(&self) -> TextKind {
        if self.varchar { TextKind::Varchar } else { TextKind::Text }
    }
}

pub type Catalog = std::collections::HashMap<String, std::sync::Arc<TableMeta>>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JoinKind {
    Inner,
    Left,
    Semi,
    Anti,
    /// `NOT IN`: no row when the inner side holds a NULL key, and a NULL
    /// outer key passes only when the inner side is empty.
    AntiNullAware,
    Cross,
    /// The rows of both sides, those without a match beside NULLs.
    Full,
}

#[derive(Clone, Debug)]
pub enum AggF {
    CountStar,
    Count,
    Sum,
    Avg,
    Min,
    Max,
    /// STDDEV and VARIANCE: the square root taken or not, of a sample or
    /// of the whole.
    Spread { root: bool, sample: bool },
    /// The value at a fraction of the ordered ones, between two (MEDIAN,
    /// PERCENTILE_CONT) or one of them (PERCENTILE_DISC); the commonest.
    Cont(f64),
    Disc(f64),
    Mode,
    /// The value where [`AggSpec::by`] is least or (`max`) greatest.
    Pick { max: bool },
    /// Nearly how many distinct values.
    Approx,
    /// `corr`, `covar_*`, `regr_*` of (y, x): [`AggSpec::arg`] is y,
    /// [`AggSpec::by`] x, both doubles.
    Pair(PairF),
    /// `string_agg(text, delimiter)`, the delimiter a constant.
    StringAgg(Vec<u8>),
    /// `bit_and`, `bit_or`, `bit_xor` of integers.
    Bits(BitOp),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BitOp {
    And,
    Or,
    Xor,
}

/// What a two-variable aggregate tells of its pairs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PairF {
    Corr,
    CovarPop,
    CovarSamp,
    Slope,
    Intercept,
    R2,
    Count,
    AvgX,
    AvgY,
    Sxx,
    Syy,
    Sxy,
}

fn pair_f(name: &str) -> Option<PairF> {
    Some(match name {
        "CORR" => PairF::Corr,
        "COVAR_POP" => PairF::CovarPop,
        "COVAR_SAMP" => PairF::CovarSamp,
        "REGR_SLOPE" => PairF::Slope,
        "REGR_INTERCEPT" => PairF::Intercept,
        "REGR_R2" => PairF::R2,
        "REGR_COUNT" => PairF::Count,
        "REGR_AVGX" => PairF::AvgX,
        "REGR_AVGY" => PairF::AvgY,
        "REGR_SXX" => PairF::Sxx,
        "REGR_SYY" => PairF::Syy,
        "REGR_SXY" => PairF::Sxy,
        _ => return None,
    })
}

#[derive(Clone, Debug)]
pub struct AggSpec {
    pub f: AggF,
    pub arg: Option<BE>,
    /// What [`AggF::Pick`] picks by.
    pub by: Option<BE>,
    pub distinct: bool,
    pub ty: Ty,
    pub db: DbType,
}

impl AggSpec {
    /// The expressions it reads.
    pub fn reads(&self) -> impl Iterator<Item = &BE> {
        self.arg.iter().chain(&self.by)
    }

    /// The same over other columns.
    pub fn over(&self, at: impl Fn(&BE) -> BE) -> AggSpec {
        AggSpec { arg: self.arg.as_ref().map(&at), by: self.by.as_ref().map(&at), ..self.clone() }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WinF {
    Agg(WinAgg),
    RowNumber,
    Rank,
    DenseRank,
    PercentRank,
    CumeDist,
    Ntile(i64),
    /// The value so many rows on (LAG: back).
    Offset(i64),
    First,
    Last,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WinAgg {
    CountStar,
    Count,
    Sum,
    Avg,
    Min,
    Max,
}

#[derive(Clone, Debug)]
pub struct WinSpec {
    pub f: WinF,
    pub arg: Option<BE>,
    /// LAG and LEAD's value where there is no such row.
    pub otherwise: Scalar,
    pub frame: Frame,
    pub ty: Ty,
    pub db: DbType,
}

#[derive(Clone, Debug)]
pub struct SortKey {
    pub e: BE,
    pub desc: bool,
    pub nulls_first: bool,
}

#[derive(Clone)]
pub enum Plan {
    Scan { table: std::sync::Arc<TableMeta>, cols: Vec<usize>, filter: Option<BE> },
    Filter { input: Box<Plan>, pred: BE },
    Project { input: Box<Plan>, exprs: Vec<BE> },
    Join { left: Box<Plan>, right: Box<Plan>, kind: JoinKind, lkeys: Vec<BE>, rkeys: Vec<BE>, residual: Option<BE> },
    /// Several EXISTS and NOT EXISTS over one table, joined to the left rows
    /// by one key: kept are the left rows for which every test holds. A
    /// test is whether there is to be a match (EXISTS), and what beside the
    /// key makes one, over the left columns and then the right ones.
    Exists { left: Box<Plan>, right: Box<Plan>, lkeys: Vec<BE>, rkeys: Vec<BE>, tests: Vec<(bool, Option<BE>)> },
    Agg { input: Box<Plan>, keys: Vec<BE>, aggs: Vec<AggSpec> },
    Sort { input: Box<Plan>, keys: Vec<SortKey> },
    Limit { input: Box<Plan>, limit: Option<u64>, offset: u64 },
    Distinct { input: Box<Plan> },
    /// The input's rows, each with the windows' values after its columns:
    /// window functions of one PARTITION BY and ORDER BY.
    Window { input: Box<Plan>, parts: Vec<BE>, order: Vec<SortKey>, funcs: Vec<WinSpec> },
    /// One row with no columns: a SELECT with no FROM.
    One,
    /// No rows, of these columns.
    Empty(Vec<(Ty, DbType)>),
    Union { inputs: Vec<Plan>, all: bool },
    /// A WITH query's rows, computed once per statement however often it
    /// is read (`key` names it in the run's [`super::run::Ctx`]).
    Shared { key: std::sync::Arc<str>, plan: std::sync::Arc<Plan> },
}

impl Plan {
    /// The type of each output column.
    pub fn shape(&self) -> Vec<(Ty, DbType)> {
        match self {
            Plan::Scan { table, cols, .. } => cols.iter().map(|c| (table.fields[*c].ty, table.fields[*c].db.clone())).collect(),
            Plan::Filter { input, .. } | Plan::Sort { input, .. } | Plan::Limit { input, .. } | Plan::Distinct { input } => {
                input.shape()
            }
            Plan::Project { exprs, .. } => exprs.iter().map(|e| (e.ty, e.db.clone())).collect(),
            Plan::Exists { left, .. } => left.shape(),
            Plan::Join { left, right, kind, .. } => {
                let mut s = left.shape();
                if matches!(kind, JoinKind::Inner | JoinKind::Left | JoinKind::Cross | JoinKind::Full) {
                    s.extend(right.shape());
                }
                s
            }
            Plan::Agg { keys, aggs, .. } => keys
                .iter()
                .map(|k| (k.ty, k.db.clone()))
                .chain(aggs.iter().map(|a| (a.ty, a.db.clone())))
                .collect(),
            Plan::Window { input, funcs, .. } => {
                let mut s = input.shape();
                s.extend(funcs.iter().map(|f| (f.ty, f.db.clone())));
                s
            }
            Plan::One => Vec::new(),
            Plan::Empty(shape) => shape.clone(),
            Plan::Union { inputs, .. } => inputs[0].shape(),
            Plan::Shared { plan, .. } => plan.shape(),
        }
    }

    /// The type of the elements of its column `at`, where that is an array
    /// column of a table shown as it is.
    fn element(&self, at: usize) -> Option<u8> {
        match self {
            Plan::Scan { table, cols, .. } => table.fields[*cols.get(at)?].element,
            Plan::Filter { input, .. } | Plan::Sort { input, .. } | Plan::Limit { input, .. } | Plan::Distinct { input } => {
                input.element(at)
            }
            Plan::Project { input, exprs } => match exprs.get(at)?.k {
                K::Col(from) => input.element(from),
                _ => None,
            },
            Plan::Exists { left, .. } => left.element(at),
            Plan::Join { left, right, .. } => match left.shape().len() {
                width if at < width => left.element(at),
                width => right.element(at - width),
            },
            // (A function's value after the input's columns is none.)
            Plan::Window { input, .. } => (at < input.shape().len()).then(|| input.element(at)).flatten(),
            Plan::Union { inputs, .. } => inputs.first()?.element(at),
            Plan::Shared { plan, .. } => plan.element(at),
            Plan::Agg { .. } | Plan::One | Plan::Empty(_) => None,
        }
    }

    /// The plans directly under this one (a WITH query's is its own).
    pub fn inputs(&self) -> Vec<&Plan> {
        match self {
            Plan::Scan { .. } | Plan::One | Plan::Empty(_) | Plan::Shared { .. } => Vec::new(),
            Plan::Filter { input, .. }
            | Plan::Project { input, .. }
            | Plan::Agg { input, .. }
            | Plan::Sort { input, .. }
            | Plan::Limit { input, .. }
            | Plan::Distinct { input }
            | Plan::Window { input, .. } => vec![input],
            Plan::Join { left, right, .. } | Plan::Exists { left, right, .. } => vec![left, right],
            Plan::Union { inputs, .. } => inputs.iter().collect(),
        }
    }

    /// The plan with each one directly under it mapped through `f`.
    pub fn map(self, f: &mut dyn FnMut(Plan) -> Plan) -> Plan {
        let mut r = |p: Box<Plan>| Box::new(f(*p));
        match self {
            p @ (Plan::Scan { .. } | Plan::One | Plan::Empty(_) | Plan::Shared { .. }) => p,
            Plan::Filter { input, pred } => Plan::Filter { input: r(input), pred },
            Plan::Project { input, exprs } => Plan::Project { input: r(input), exprs },
            Plan::Agg { input, keys, aggs } => Plan::Agg { input: r(input), keys, aggs },
            Plan::Sort { input, keys } => Plan::Sort { input: r(input), keys },
            Plan::Limit { input, limit, offset } => Plan::Limit { input: r(input), limit, offset },
            Plan::Distinct { input } => Plan::Distinct { input: r(input) },
            Plan::Window { input, parts, order, funcs } => Plan::Window { input: r(input), parts, order, funcs },
            Plan::Join { left, right, kind, lkeys, rkeys, residual } => {
                Plan::Join { left: r(left), right: r(right), kind, lkeys, rkeys, residual }
            }
            Plan::Exists { left, right, lkeys, rkeys, tests } => {
                Plan::Exists { left: r(left), right: r(right), lkeys, rkeys, tests }
            }
            Plan::Union { inputs, all } => Plan::Union { inputs: inputs.into_iter().map(f).collect(), all },
        }
    }
}

// ------------------------------------------------------------- scopes

#[derive(Clone, Debug)]
pub struct ScopeCol {
    pub qual: Option<String>,
    pub name: String,
    pub ty: Ty,
    pub db: DbType,
    /// Its place in FROM order, which `*` lists columns in whatever order
    /// the joins were made in.
    pub from_pos: u32,
    /// Distinct values it is estimated to hold (0: unknown), for join sizes.
    pub ndv: f64,
    /// Which string type it is; `None` where that is not known (a derived
    /// table's column).
    pub kind: Option<TextKind>,
}

#[derive(Clone, Debug, Default)]
pub struct Scope {
    pub cols: Vec<ScopeCol>,
}

impl Scope {
    /// The column of the name. A name without quotes is one in lower case;
    /// but SQL of the engine's own may name a stored `"Id"` as it is spelled,
    /// without quotes (a client's text comes here in lower case already).
    pub fn resolve(&self, qualifier: Option<&Ident>, name: &Ident) -> Result<Option<usize>, String> {
        let folded = name.folded();
        Ok(match self.named(qualifier, &folded)? {
            None if folded != name.text => self.named(qualifier, &name.text)?,
            found => found,
        })
    }

    fn named(&self, qualifier: Option<&Ident>, n: &str) -> Result<Option<usize>, String> {
        let q = qualifier.map(Ident::folded);
        let mut found = None;
        for (i, c) in self.cols.iter().enumerate() {
            if c.name != n {
                continue;
            }
            if let Some(q) = &q {
                if c.qual.as_deref() != Some(q.as_str()) {
                    continue;
                }
            }
            if found.is_some() {
                return Err(format!("column reference \"{n}\" is ambiguous"));
            }
            found = Some(i);
        }
        Ok(found)
    }

    /// Which string type the column of the name is.
    fn kind(&self, qualifier: Option<&Ident>, name: &Ident) -> Option<TextKind> {
        self.cols[self.resolve(qualifier, name).ok()??].kind
    }

    fn concat(&self, other: &Scope) -> Scope {
        Scope { cols: self.cols.iter().chain(other.cols.iter()).cloned().collect() }
    }
}

/// Binds against one scope: columns only.
struct RowEnv<'a> {
    scope: &'a Scope,
}

impl Env for RowEnv<'_> {
    fn column(&mut self, q: Option<&Ident>, n: &Ident) -> Result<BE, String> {
        let i = self.scope.resolve(q, n)?.ok_or_else(|| format!("column {} not found", n.text))?;
        let c = &self.scope.cols[i];
        Ok(BE::col(i, c.ty, c.db.clone()))
    }

    fn special(&mut self, e: &Expr) -> Result<Option<BE>, String> {
        if let Expr::Function { name, .. } = e {
            if is_aggregate(name) {
                return Err(format!("aggregate {name} here"));
            }
        }
        Ok(None)
    }

    fn text_kind(&mut self, q: Option<&Ident>, n: &Ident) -> Option<TextKind> {
        self.scope.kind(q, n)
    }
}

pub fn is_aggregate(name: &str) -> bool {
    matches!(
        name,
        "SUM" | "AVG" | "COUNT" | "MIN" | "MAX" | "COUNT_IF" | "ANY_VALUE" | "BOOL_AND" | "EVERY" | "BOOL_OR" | "MEDIAN"
            | "MODE" | "PERCENTILE_CONT" | "PERCENTILE_DISC" | "QUANTILE" | "QUANTILE_CONT" | "QUANTILE_DISC" | "FIRST"
            | "LAST" | "ARG_MIN" | "ARG_MAX" | "MIN_BY" | "MAX_BY" | "APPROX_COUNT_DISTINCT" | "STRING_AGG" | "BIT_AND"
            | "BIT_OR" | "BIT_XOR"
    ) || spread(name).is_some()
        || pair_f(name).is_some()
}

/// Whether only this engine has the function, not the row executor.
pub fn own_function(name: &str) -> bool {
    matches!(
        name,
        "COUNT_IF" | "MEDIAN" | "QUANTILE" | "QUANTILE_CONT" | "QUANTILE_DISC" | "FIRST" | "LAST" | "ARG_MIN" | "ARG_MAX"
            | "MIN_BY" | "MAX_BY" | "APPROX_COUNT_DISTINCT"
    )
}

/// Calls `f` on every expression of `q`, those of its subqueries too.
pub fn each_expr(q: &Query, f: &mut dyn FnMut(&Expr)) {
    walk_query(q, f, &mut false)
}

/// STDDEV and VARIANCE by their names: the root taken, over a sample.
fn spread(name: &str) -> Option<AggF> {
    let (root, sample) = match name {
        "STDDEV" | "STDDEV_SAMP" => (true, true),
        "STDDEV_POP" => (true, false),
        "VARIANCE" | "VAR_SAMP" => (false, true),
        "VAR_POP" => (false, false),
        _ => return None,
    };
    Some(AggF::Spread { root, sample })
}

/// Binds against a scope, with some expressions replaced by given columns
/// (a decorrelated subquery's answer).
struct SubstEnv<'a> {
    scope: &'a Scope,
    subst: &'a [(Expr, BE)],
}

impl Env for SubstEnv<'_> {
    fn column(&mut self, q: Option<&Ident>, n: &Ident) -> Result<BE, String> {
        RowEnv { scope: self.scope }.column(q, n)
    }

    fn special(&mut self, e: &Expr) -> Result<Option<BE>, String> {
        must_turn(self.subst.len() * A_LOOK);
        for (x, b) in self.subst {
            if x == e {
                return Ok(Some(b.clone()));
            }
        }
        RowEnv { scope: self.scope }.special(e)
    }

    fn text_kind(&mut self, q: Option<&Ident>, n: &Ident) -> Option<TextKind> {
        self.scope.kind(q, n)
    }
}

// -------------------------------------------------------------- planner

pub struct Planner<'a> {
    pub catalog: &'a Catalog,
    /// Every column name the statement mentions, for scan pruning; `None`
    /// when a `*` asks for all of them.
    pub wanted: Option<HashSet<String>>,
}

/// `A ⋈ (B ⋈ S)` under a GROUP BY, as `(A ⋈ B) ⋈ S` where `S` only adds
/// columns to the groups: it is joined by a key the groups have, no aggregate
/// reads it and nothing filters it. The executor then groups before it joins
/// `S` (`run::payload_later`, which looks whether `S` has one row a key), and
/// what `S` adds is not carried through the joins (TPC-H Q10's customers).
/// The columns stay where they are.
fn payload_last(plan: Plan, keys: &[BE], aggs: &[AggSpec]) -> Plan {
    fn whole(p: &Plan) -> bool {
        match p {
            Plan::Scan { filter, .. } => filter.is_none(),
            Plan::Project { input, .. } => whole(input),
            Plan::Join { left, right, kind: JoinKind::Inner, residual: None, .. } => whole(left) && whole(right),
            _ => false,
        }
    }
    let col = |e: &BE| if let K::Col(i) = e.k { Some(i) } else { None };
    let fits = match &plan {
        Plan::Join { left: a, right, kind: JoinKind::Inner, rkeys: rk1, residual: None, .. } => match &**right {
            Plan::Join { left: b, right: s, kind: JoinKind::Inner, lkeys: lk2, rkeys: rk2, residual: None } => {
                let a = a.shape().len();
                let ab = a + b.shape().len();
                let mut read = Vec::new();
                aggs.iter().flat_map(|g| g.reads()).for_each(|e| e.columns(&mut read));
                let mut joins = Vec::new();
                rk1.iter().for_each(|k| k.columns(&mut joins));
                let key = |at: Option<usize>| at.is_some_and(|at| keys.iter().any(|k| col(k) == Some(at)));
                whole(s)
                    && joins.iter().all(|i| a + *i < ab)
                    && read.iter().all(|i| *i < ab)
                    && keys.iter().all(|k| col(k).is_some_and(|i| i >= ab || lk2.iter().any(|l| col(l).map(|l| a + l) == Some(i))))
                    && !lk2.is_empty()
                    && lk2.iter().zip(rk2).all(|(l, r)| key(col(l).map(|l| a + l)) || key(col(r).map(|r| ab + r)))
            }
            _ => false,
        },
        _ => false,
    };
    if !fits {
        return plan;
    }
    let Plan::Join { left: a, right, kind, lkeys: lk1, rkeys: rk1, .. } = plan else { unreachable!("looked at above") };
    let Plan::Join { left: b, right: s, lkeys: lk2, rkeys: rk2, .. } = *right else { unreachable!("looked at above") };
    let first = a.shape().len();
    let lkeys = lk2.iter().map(|k| k.remap(&|i| i + first)).collect();
    let left = Plan::Join { left: a, right: b, kind, lkeys: lk1, rkeys: rk1, residual: None };
    Plan::Join { left: Box::new(left), right: s, kind, lkeys, rkeys: rk2, residual: None }
}

/// The key, on both sides, of a join without an equality: one value, so that
/// every row of a side is a partner of every row of the other.
fn any_key() -> BE {
    BE::lit(Scalar::Int(1), Ty::Int)
}

/// A relation of a FROM clause while joins are planned.
struct Rel {
    plan: Plan,
    scope: Scope,
    est: f64,
    base: f64,
}

/// Rewrites over a whole plan: a semi or anti join on the result of a join
/// whose keys come from one input moves down onto that input, so that it
/// cuts the rows before the join and not after (TPC-H Q18's `IN`).
pub fn optimize(plan: Plan) -> Plan {
    let rec = |p: Box<Plan>| Box::new(optimize(*p));
    match plan {
        Plan::Join { left, right, kind, lkeys, rkeys, residual } => {
            let left = rec(left);
            let right = rec(right);
            if matches!(kind, JoinKind::Semi | JoinKind::Anti | JoinKind::AntiNullAware) && grouped(&right) {
                match push_semi(*left, *right, kind, lkeys, rkeys, residual) {
                    Ok(p) => p,
                    Err((left, right, lkeys, rkeys, residual)) => Plan::Join {
                        left: Box::new(left),
                        right: Box::new(right),
                        kind,
                        lkeys,
                        rkeys,
                        residual,
                    },
                }
            } else {
                one_scan(Plan::Join { left, right, kind, lkeys, rkeys, residual })
            }
        }
        Plan::Exists { left, right, lkeys, rkeys, tests } => {
            Plan::Exists { left: rec(left), right: rec(right), lkeys, rkeys, tests }
        }
        Plan::Filter { input, pred } => Plan::Filter { input: rec(input), pred },
        Plan::Project { input, exprs } => Plan::Project { input: rec(input), exprs },
        Plan::Agg { input, keys, aggs } => {
            let input = payload_last(*rec(input), &keys, &aggs);
            Plan::Agg { input: Box::new(input), keys, aggs }
        }
        Plan::Sort { input, keys } => Plan::Sort { input: rec(input), keys },
        Plan::Limit { input, limit, offset } => Plan::Limit { input: rec(input), limit, offset },
        Plan::Distinct { input } => Plan::Distinct { input: rec(input) },
        Plan::Window { input, parts, order, funcs } => Plan::Window { input: rec(input), parts, order, funcs },
        Plan::Union { inputs, all } => Plan::Union { inputs: inputs.into_iter().map(optimize).collect(), all },
        p @ (Plan::Scan { .. } | Plan::One | Plan::Empty(_) | Plan::Shared { .. }) => p,
    }
}

/// A table read as the right side of an EXISTS: the table column of each
/// output, and the filter over table columns.
fn plain_scan(p: &Plan) -> Option<(&std::sync::Arc<TableMeta>, Vec<usize>, Option<BE>)> {
    match p {
        Plan::Scan { table, cols, filter } => Some((table, cols.clone(), filter.as_ref().map(|f| f.remap(&|i| cols[i])))),
        Plan::Project { input, exprs } => {
            let (table, cols, filter) = plain_scan(input)?;
            let cols = exprs.iter().map(|e| if let K::Col(i) = e.k { Some(cols[i]) } else { None }).collect::<Option<_>>()?;
            Some((table, cols, filter))
        }
        _ => None,
    }
}

/// An EXISTS or a NOT EXISTS over the result of another, of the same table
/// by the same key (TPC-H Q21): one [`Plan::Exists`] that reads the table
/// once. Each test takes its own filter along; the scan keeps the rows that
/// pass any of them.
fn one_scan(plan: Plan) -> Plan {
    let Plan::Join { left, right, kind, lkeys, rkeys, residual } = plan else { return plan };
    let whole = |left, right, rkeys, residual| Plan::Join { left, right, kind, lkeys: lkeys.clone(), rkeys, residual };
    // (Without an equality one match ends the search, where all the tests
    // together would look at every pair.)
    if !matches!(kind, JoinKind::Semi | JoinKind::Anti) || lkeys.iter().all(BE::is_const) {
        return whole(left, right, rkeys, residual);
    }
    let width = left.shape().len();
    let same_keys = |other: &[BE]| format!("{other:?}") == format!("{lkeys:?}");
    let merged = (|| {
        // The tests already there: those of one join, or of several.
        let (below, r, rk, tests) = match &*left {
            Plan::Join { left, right, kind: k @ (JoinKind::Semi | JoinKind::Anti), lkeys: lk, rkeys, residual }
                if same_keys(lk) =>
            {
                (left, right, rkeys, vec![(*k == JoinKind::Semi, residual.clone())])
            }
            Plan::Exists { left, right, lkeys: lk, rkeys, tests } if same_keys(lk) => (left, right, rkeys, tests.clone()),
            _ => return None,
        };
        let (ta, ca, fa) = plain_scan(r)?;
        let (tb, cb, fb) = plain_scan(&right)?;
        if !std::sync::Arc::ptr_eq(ta, tb) {
            return None;
        }
        let keys_at = |keys: &[BE], cols: &[usize]| keys.iter().map(|k| format!("{:?}", k.remap(&|i| cols[i]))).collect::<Vec<_>>();
        if keys_at(rk, &ca) != keys_at(&rkeys, &cb) {
            return None;
        }
        let mut cols: Vec<usize> = ca.iter().chain(&cb).copied().collect();
        fa.iter().chain(&fb).for_each(|f| f.columns(&mut cols));
        cols.sort_unstable();
        cols.dedup();
        let at = |c: usize| cols.binary_search(&c).expect("every column read is in the list");
        // A test over (left, its own right columns), and its filter over
        // table columns, as one over (left, `cols`).
        let test = |residual: &Option<BE>, own: &[usize], filter: &Option<BE>| {
            let mut parts = Vec::new();
            parts.extend(filter.as_ref().map(|f| f.remap(&|c| width + at(c))));
            parts.extend(residual.as_ref().map(|r| r.remap(&|i| if i < width { i } else { width + at(own[i - width]) })));
            and_all(parts)
        };
        // Tests of an `Exists` carry their filters already.
        let single = matches!(&*left, Plan::Join { .. });
        let mut all: Vec<(bool, Option<BE>)> =
            tests.iter().map(|(has, r)| (*has, test(r, &ca, if single { &fa } else { &None }))).collect();
        all.push((kind == JoinKind::Semi, test(&residual, &cb, &fb)));
        let filter = match (&fa, &fb) {
            (Some(a), Some(b)) => Some(BE::new(K::Or(vec![a.remap(&at), b.remap(&at)]), Ty::Bool)),
            _ => None,
        };
        Some(Plan::Exists {
            left: below.clone(),
            rkeys: rkeys.iter().map(|k| k.remap(&|i| at(cb[i]))).collect(),
            right: Box::new(Plan::Scan { table: ta.clone(), cols: cols.clone(), filter }),
            lkeys: lkeys.clone(),
            tests: all,
        })
    })();
    match merged {
        Some(p) => p,
        None => whole(left, right, rkeys, residual),
    }
}

/// Whether a plan's rows are an aggregate's groups (past projections and
/// filters, as a HAVING leaves them): a semi join on those cuts rows enough
/// to go first. One on a table (an EXISTS) can keep most of its input, so
/// it stays after the joins that cut it.
fn grouped(p: &Plan) -> bool {
    match p {
        Plan::Project { input, .. } | Plan::Filter { input, .. } | Plan::Distinct { input } => grouped(input),
        Plan::Agg { .. } => true,
        _ => false,
    }
}

type Unpushed = (Plan, Plan, Vec<BE>, Vec<BE>, Option<BE>);

/// `left SEMI right` with `left` an inner join (or a left join, on its
/// preserved side): the semi join goes onto the input its keys read.
fn push_semi(left: Plan, right: Plan, kind: JoinKind, lkeys: Vec<BE>, rkeys: Vec<BE>, residual: Option<BE>) -> Result<Plan, Unpushed> {
    let Plan::Join { left: a, right: b, kind: jk, lkeys: jl, rkeys: jr, residual: jres } = left else {
        return Err((left, right, lkeys, rkeys, residual));
    };
    let wa = a.shape().len();
    let wl = wa + b.shape().len();
    let mut cols = Vec::new();
    for k in &lkeys {
        k.columns(&mut cols);
    }
    if let Some(r) = &residual {
        let mut rc = Vec::new();
        r.columns(&mut rc);
        cols.extend(rc.into_iter().filter(|c| *c < wl));
    }
    let in_a = !cols.is_empty() && cols.iter().all(|c| *c < wa);
    let in_b = !cols.is_empty() && cols.iter().all(|c| *c >= wa) && jk == JoinKind::Inner;
    if !matches!(jk, JoinKind::Inner | JoinKind::Left) || !(in_a || in_b) {
        let left = Plan::Join { left: a, right: b, kind: jk, lkeys: jl, rkeys: jr, residual: jres };
        return Err((left, right, lkeys, rkeys, residual));
    }
    if in_a {
        // The pair batch is a's columns then right's: right's move down by
        // b's width.
        let wb = wl - wa;
        let residual = residual.map(|r| r.remap(&|c| if c < wl { c } else { c - wb }));
        let a2 = optimize_semi(*a, right, kind, lkeys, rkeys, residual);
        Ok(Plan::Join { left: Box::new(a2), right: b, kind: jk, lkeys: jl, rkeys: jr, residual: jres })
    } else {
        let lkeys = lkeys.iter().map(|k| k.remap(&|c| c - wa)).collect();
        let residual = residual.map(|r| r.remap(&|c| c - wa));
        let b2 = optimize_semi(*b, right, kind, lkeys, rkeys, residual);
        Ok(Plan::Join { left: a, right: Box::new(b2), kind: jk, lkeys: jl, rkeys: jr, residual: jres })
    }
}

/// A semi join over `left`, pushed further down when it can be.
fn optimize_semi(left: Plan, right: Plan, kind: JoinKind, lkeys: Vec<BE>, rkeys: Vec<BE>, residual: Option<BE>) -> Plan {
    match push_semi(left, right, kind, lkeys, rkeys, residual) {
        Ok(p) => p,
        Err((left, right, lkeys, rkeys, residual)) => {
            Plan::Join { left: Box::new(left), right: Box::new(right), kind, lkeys, rkeys, residual }
        }
    }
}

/// What a planned query gives its reader.
pub struct Planned {
    pub plan: Plan,
    pub names: Vec<String>,
    /// The rows it is thought to have, and each column's distinct values (0:
    /// not known), for the join order of whatever reads it.
    est: f64,
    ndv: Vec<f64>,
}

impl<'a> Planner<'a> {
    pub fn query(&self, q: &Query, ctes: &[Cte]) -> Result<Planned, String> {
        let mut all: Vec<Cte> = ctes.to_vec();
        all.extend(q.with.iter().cloned());
        let simple_select = match &q.body {
            SetExpr::Select(s) => Some(s),
            _ => None,
        };
        if let Some(s) = simple_select {
            return self.select(s, &q.order_by, q.limit, q.offset, &all);
        }
        // A set operation: ORDER BY may name output columns only.
        let mut planned = self.set_expr(&q.body, &all)?;
        let order_by = every(&q.order_by, planned.names.len());
        if !order_by.is_empty() {
            let scope = Scope {
                cols: planned
                    .names
                    .iter()
                    .zip(planned.plan.shape())
                    .map(|(n, (ty, db))| ScopeCol { qual: None, name: n.clone(), ty, db, from_pos: 0, ndv: 0.0, kind: None })
                    .collect(),
            };
            let mut keys = Vec::new();
            for o in &order_by {
                let e = match &o.expr {
                    Expr::Literal(Literal::Int(k)) if *k >= 1 && (*k as usize) <= scope.cols.len() => {
                        let c = &scope.cols[*k as usize - 1];
                        BE::col(*k as usize - 1, c.ty, c.db.clone())
                    }
                    e => bind(e, &mut RowEnv { scope: &scope })?,
                };
                keys.push(SortKey { e, desc: o.desc, nulls_first: o.nulls_first.unwrap_or(o.desc) });
            }
            planned.plan = Plan::Sort { input: Box::new(planned.plan), keys };
        }
        if q.limit.is_some() || q.offset.is_some() {
            planned.plan = Plan::Limit { input: Box::new(planned.plan), limit: q.limit, offset: q.offset.unwrap_or(0) };
            planned.est = q.limit.map_or(planned.est, |n| planned.est.min(n as f64));
        }
        Ok(planned)
    }

    fn set_expr(&self, s: &SetExpr, ctes: &[Cte]) -> Result<Planned, String> {
        match s {
            SetExpr::Select(sel) => self.select(sel, &[], None, None, ctes),
            SetExpr::Query(q) => self.query(q, ctes),
            SetExpr::SetOp { op, all, left, right } => {
                let l = self.set_expr(left, ctes)?;
                let r = self.set_expr(right, ctes)?;
                let (ls, rs) = (l.plan.shape(), r.plan.shape());
                if ls.len() != rs.len() {
                    return Err("a set operation of different shapes".into());
                }
                // Which the row executor casts to one type, or refuses.
                if (0..ls.len()).any(|i| matches!((l.plan.element(i), r.plan.element(i)), (Some(a), Some(b)) if a != b)) {
                    return Err("a set operation of arrays of two types".into());
                }
                // (A `timestamptz` beside a `timestamp` or a date makes the
                // column one, and the others are moved.)
                // A NULL without a type has the other side's.
                let (ln, rn) = (bare_nulls(left, ls.len()), bare_nulls(right, rs.len()));
                let to = (0..ls.len())
                    .map(|i| match (ln[i], rn[i]) {
                        (true, false) => Ok(rs[i].clone()),
                        (false, true) => Ok(ls[i].clone()),
                        _ => expr::union_type(&ls[i], &rs[i]),
                    })
                    .collect::<Result<Vec<_>, String>>()?;
                let mut inputs = Vec::with_capacity(2);
                for (plan, is, nulls) in [(l.plan, ls, ln), (r.plan, rs, rn)] {
                    if is.iter().zip(&to).all(|(a, b)| a.0 == b.0 && (!matches!(a.0, Ty::Int | Ty::F64 | Ty::Ts) || a.1 == b.1))
                        && is.iter().zip(&to).zip(&nulls).all(|((a, b), null)| !null || a == b)
                    {
                        inputs.push(plan);
                        continue;
                    }
                    let exprs = is.into_iter().zip(&to).enumerate();
                    let exprs = exprs.map(|(i, ((ty, db), to))| {
                        if nulls[i] {
                            return Ok(BE::null(to.0, to.1.clone()));
                        }
                        let col = BE::col(i, ty, db);
                        let col = if to.0 == Ty::Ts && to.1 == DbType::DATETIME { expr::to_instant(col)? } else { col };
                        expr::cast_to(col, to.0, to.1.clone())
                    });
                    inputs.push(Plan::Project { input: Box::new(plan), exprs: exprs.collect::<Result<_, _>>()? });
                }
                if *op != SetOp::Union {
                    if *all {
                        return Err("INTERSECT ALL / EXCEPT ALL".into());
                    }
                    let est = if *op == SetOp::Intersect { l.est.min(r.est) } else { l.est };
                    return Ok(Planned { plan: in_both(inputs, &to, *op == SetOp::Intersect), names: l.names, est, ndv: l.ndv });
                }
                let mut plan = Plan::Union { inputs, all: *all };
                if !*all {
                    plan = Plan::Distinct { input: Box::new(plan) };
                }
                // (The same values on both sides, or others: between the two.)
                let ndv = l.ndv.iter().zip(&r.ndv).map(|(a, b)| if *a > 0.0 && *b > 0.0 { a.max(*b) } else { 0.0 }).collect();
                Ok(Planned { plan, names: l.names, est: l.est + r.est, ndv })
            }
        }
    }

    /// One FROM item as a relation.
    fn from_item(&self, t: &TableRef, ctes: &[Cte], pending: &mut Vec<Expr>) -> Result<Rel, String> {
        match t {
            TableRef::Table { name, alias } => {
                let key = name.folded();
                if let Some(cte) = ctes.iter().rev().find(|c| c.name.folded() == key) {
                    let earlier: Vec<Cte> =
                        ctes[..ctes.iter().position(|c| std::ptr::eq(c, cte)).unwrap_or(0)].to_vec();
                    let p = self.query(&cte.query, &earlier)?;
                    let names: Vec<String> = if cte.columns.is_empty() {
                        p.names.clone()
                    } else {
                        cte.columns.iter().map(Ident::folded).collect()
                    };
                    let qual = alias.as_ref().map(Ident::folded).unwrap_or(key);
                    // One result per WITH query: what it says, and the ones it
                    // may read, name it for every reference (the scalar
                    // subqueries run before the statement read the same one).
                    let shared = Plan::Shared { key: format!("{:?} {earlier:?}", cte.query).into(), plan: std::sync::Arc::new(super::prune::prune_all(optimize(p.plan))) };
                    return Ok(derived_rel(shared, &names, &qual, p.est, &p.ndv));
                }
                let meta = self.catalog.get(&key).ok_or_else(|| format!("table {key} is not columnar"))?;
                let qual = alias.as_ref().map(Ident::folded).unwrap_or(key.clone());
                let cols: Vec<usize> = meta
                    .fields
                    .iter()
                    .enumerate()
                    .filter(|(_, f)| self.wanted.as_ref().is_none_or(|w| wants(w, &f.name)))
                    .map(|(i, _)| i)
                    .collect();
                let scope = Scope {
                    cols: cols
                        .iter()
                        .map(|&c| ScopeCol {
                            qual: Some(qual.clone()),
                            name: meta.fields[c].name.clone(),
                            ty: meta.fields[c].ty,
                            db: meta.fields[c].db.clone(),
                            from_pos: 0,
                            ndv: meta.ndv(c),
                            kind: Some(meta.fields[c].kind()),
                        })
                        .collect(),
                };
                let rows = meta.rows as f64;
                Ok(Rel { plan: Plan::Scan { table: meta.clone(), cols, filter: None }, scope, est: rows, base: rows.max(1.0) })
            }
            TableRef::Derived { query, alias, columns } => {
                let p = self.query(query, ctes)?;
                let names: Vec<String> =
                    if columns.is_empty() { p.names.clone() } else { columns.iter().map(Ident::folded).collect() };
                Ok(derived_rel(p.plan, &names, &alias.folded(), p.est, &p.ndv))
            }
            TableRef::Join { left, right, kind, on } => {
                let kind = *kind;
                let _ = pending;
                // Inner joins under an outer one: joined as a FROM of their own.
                if matches!(kind, JoinKind_::Inner | JoinKind_::Cross) {
                    let s = Select {
                        distinct: false,
                        distinct_on: Vec::new(),
                        items: vec![SelectItem::Wildcard { of: None, exclude: Vec::new(), replace: Vec::new() }],
                        from: vec![t.clone()],
                        selection: None,
                        group_by: Vec::new(),
                        sets: None,
                        group_all: false,
                        having: None,
                        qualify: None,
                    };
                    let (rel, subq) = self.from_where(&s, ctes)?;
                    return if subq.is_empty() { Ok(rel) } else { Err("a subquery in an inner JOIN's ON".into()) };
                }
                let l = self.from_item(left, ctes, &mut Vec::new())?;
                let r = self.from_item(right, ctes, &mut Vec::new())?;
                let mut conj = Vec::new();
                if let Some(on) = on {
                    conjuncts(on, &mut conj);
                }
                match kind {
                    JoinKind_::Right => {
                        // The other way round, and the columns put back.
                        let (nl, nr) = (l.scope.cols.len(), r.scope.cols.len());
                        let joined = self.outer_join(r, l, conj)?;
                        let shape = joined.plan.shape();
                        let order: Vec<usize> = (nr..nr + nl).chain(0..nr).collect();
                        let exprs = order.iter().map(|&i| BE::col(i, shape[i].0, shape[i].1.clone())).collect();
                        let mut scope = Scope { cols: order.iter().map(|&i| joined.scope.cols[i].clone()).collect() };
                        scope.cols.iter_mut().zip(0..).for_each(|(c, i)| c.from_pos = i);
                        Ok(Rel { plan: Plan::Project { input: Box::new(joined.plan), exprs }, scope, ..joined })
                    }
                    JoinKind_::Full => self.full_join(l, r, conj),
                    _ => self.outer_join(l, r, conj),
                }
            }
        }
    }

    /// `l LEFT JOIN r ON conj`.
    fn outer_join(&self, l: Rel, mut r: Rel, conj: Vec<Expr>) -> Result<Rel, String> {
        let (mut lkeys, mut rkeys, mut residual) = (Vec::new(), Vec::new(), Vec::new());
        for c in conj {
            if c.has_subquery() {
                return Err("a subquery in an outer join's ON".into());
            }
            match sides(&c, &l.scope, &r.scope)? {
                (false, true) => {
                    // A condition on the inner side alone filters it.
                    let b = bind(&c, &mut RowEnv { scope: &r.scope })?;
                    r.plan = add_filter(r.plan, b);
                    r.est *= 0.3;
                }
                (true, true) => match equi(&c, &l.scope, &r.scope)? {
                    Some((a, b)) => {
                        lkeys.push(a);
                        rkeys.push(b);
                    }
                    None => residual.push(c),
                },
                // One on the outer side decides what matches, not what stays.
                _ => residual.push(c),
            }
        }
        if lkeys.is_empty() {
            (lkeys, rkeys) = (vec![any_key()], vec![any_key()]);
        }
        let both = side_by_side(&l.scope, &r.scope);
        // Every row of the left once, or as often as its key is on the right.
        let ndv = |e: &BE, scope: &Scope| if let K::Col(i) = e.k { scope.cols.get(i).map_or(0.0, |c| c.ndv) } else { 0.0 };
        let keys: f64 = rkeys.iter().map(|k| ndv(k, &r.scope).max(1.0)).product();
        let est = l.est * (r.est / keys.min(r.base).max(1.0)).max(1.0);
        let residual = and_all(residual.iter().map(|c| bind(c, &mut RowEnv { scope: &both })).collect::<Result<_, _>>()?);
        Ok(Rel {
            est,
            base: l.base.max(r.base),
            scope: both,
            plan: Plan::Join {
                left: Box::new(l.plan),
                right: Box::new(r.plan),
                kind: JoinKind::Left,
                lkeys,
                rkeys,
                residual,
            },
        })
    }

    /// `l FULL JOIN r ON conj`: its table is made over the left side, so
    /// that is the one with fewer rows.
    fn full_join(&self, l: Rel, r: Rel, conj: Vec<Expr>) -> Result<Rel, String> {
        let scope = side_by_side(&l.scope, &r.scope);
        let (mut lkeys, mut rkeys, mut residual) = (Vec::new(), Vec::new(), Vec::new());
        for c in &conj {
            if c.has_subquery() {
                return Err("a subquery in an outer join's ON".into());
            }
            match equi(c, &l.scope, &r.scope)? {
                Some((a, b)) => {
                    lkeys.push(a);
                    rkeys.push(b);
                }
                None => residual.push(bind(c, &mut RowEnv { scope: &scope })?),
            }
        }
        if lkeys.is_empty() {
            (lkeys, rkeys) = (vec![any_key()], vec![any_key()]);
        }
        let residual = and_all(residual);
        let (est, base) = (l.est + r.est, l.base.max(r.base));
        let (nl, nr) = (l.scope.cols.len(), r.scope.cols.len());
        let (left, right) = (Box::new(l.plan), Box::new(r.plan));
        if l.est <= r.est {
            let plan = Plan::Join { left, right, kind: JoinKind::Full, lkeys, rkeys, residual };
            return Ok(Rel { plan, scope, est, base });
        }
        let residual = residual.map(|e| e.remap(&|i| if i < nl { i + nr } else { i - nl }));
        let plan = Plan::Join { left: right, right: left, kind: JoinKind::Full, lkeys: rkeys, rkeys: lkeys, residual };
        let shape = plan.shape();
        let exprs = (nr..nr + nl).chain(0..nr).map(|i| BE::col(i, shape[i].0, shape[i].1.clone())).collect();
        Ok(Rel { plan: Plan::Project { input: Box::new(plan), exprs }, scope, est, base })
    }

    /// FROM and WHERE: the joined relations with their filters, and the
    /// conjuncts that hold a subquery, left for the caller.
    fn from_where(&self, s: &Select, ctes: &[Cte]) -> Result<(Rel, Vec<Expr>), String> {
        // The outer joins last, after every inner one and WHERE's conditions
        // on what those join; as written where that cannot be.
        fn outer(t: &TableRef) -> bool {
            match t {
                TableRef::Join { left, right, kind, .. } => {
                    matches!(kind, JoinKind_::Left | JoinKind_::Right) || outer(left) || outer(right)
                }
                _ => false,
            }
        }
        if s.from.iter().any(outer)
            && let Ok(done) = self.from_where_as(s, ctes, true)
        {
            return Ok(done);
        }
        self.from_where_as(s, ctes, false)
    }

    fn from_where_as(&self, s: &Select, ctes: &[Cte], outer_last: bool) -> Result<(Rel, Vec<Expr>), String> {
        let mut conj = Vec::new();
        if let Some(w) = &s.selection {
            conjuncts(w, &mut conj);
        }
        // Inner joins written with JOIN … ON are comma joins with their ON
        // conditions in WHERE.
        let mut items = Vec::new();
        let mut outer: Vec<(&TableRef, Option<&Expr>)> = Vec::new();
        // Each item's place in FROM, by where it lies.
        let mut places: Vec<*const TableRef> = Vec::new();
        for t in &s.from {
            flatten_from(t, outer_last, &mut items, &mut outer, &mut places, &mut conj);
        }
        let place = |t: &TableRef| places.iter().position(|p| std::ptr::eq(*p, t)).unwrap_or(0);
        let mut order: Vec<usize> = items.iter().copied().chain(outer.iter().map(|(t, _)| *t)).map(place).collect();
        let inner = items.len();
        let mut rels = Vec::new();
        for t in items.into_iter().chain(outer.iter().map(|(t, _)| *t)) {
            rels.push(self.from_item(t, ctes, &mut conj)?);
        }
        if rels.is_empty() {
            rels.push(Rel { plan: Plan::One, scope: Scope::default(), est: 1.0, base: 1.0 });
            order.push(0);
        }
        let mut pos = 0u32;
        let mut in_order: Vec<(usize, &mut Rel)> = order.into_iter().zip(rels.iter_mut()).collect();
        in_order.sort_by_key(|(place, _)| *place);
        for (_, r) in in_order {
            // (One that is itself a join has its own order.)
            let mut own: Vec<usize> = (0..r.scope.cols.len()).collect();
            own.sort_by_key(|i| r.scope.cols[*i].from_pos);
            for i in own {
                r.scope.cols[i].from_pos = pos;
                pos += 1;
            }
        }
        // OR arms: the common conjuncts taken out.
        let mut flat = Vec::new();
        for c in conj {
            for c in factor_or(c) {
                flat.push(c);
            }
        }
        let mut with_subquery = Vec::new();
        let mut edges: Vec<Edge> = Vec::new();
        let mut post = Vec::new();
        let mut late = Vec::new();
        for c in flat {
            if c.has_subquery() {
                with_subquery.push(c);
                continue;
            }
            let used = rels_of(&c, &rels)?;
            if !outer.is_empty() && used.iter().any(|k| *k >= inner) {
                if is_equality(&c) && used.len() > 1 {
                    return Err("an inner join by an outer one's columns".into());
                }
                late.push(c);
                continue;
            }
            match used.len() {
                0 => post.push(c),
                1 => {
                    let r = &mut rels[used[0]];
                    let b = bind(&c, &mut RowEnv { scope: &r.scope })?;
                    r.est *= bound_selectivity(&b, &r.scope).unwrap_or_else(|| selectivity(&c));
                    let plan = std::mem::replace(&mut r.plan, Plan::One);
                    r.plan = add_filter(plan, b);
                }
                2 if is_equality(&c) => edges.push((used[0], used[1], c, None)),
                _ => {
                    // An OR over several relations: each relation's own
                    // conditions of every arm, ORed, filter it early.
                    if let Expr::Binary { op: BinOp::Or, .. } = &c {
                        for (k, r) in rels.iter_mut().enumerate() {
                            if let Some(implied) = implied_or(&c, k, &r.scope) {
                                let b = bind(&implied, &mut RowEnv { scope: &r.scope })?;
                                r.est *= 0.3;
                                let plan = std::mem::replace(&mut r.plan, Plan::One);
                                r.plan = add_filter(plan, b);
                            }
                        }
                    }
                    post.push(c)
                }
            }
        }
        let after = if outer.is_empty() { Vec::new() } else { rels.split_off(inner) };
        close_equalities(&rels, &mut edges);
        if rels.len() > 64 {
            return Err("a join of more than 64 relations".into());
        }
        let tree = join_tree(&rels, &links(&rels, &edges)?);
        if super::run::tracing() && rels.len() > 1 {
            log::warn!("columnar trace: join order {}", tree.text(&rels));
        }
        let mut joining = Joining { slots: rels.into_iter().map(Some).collect(), edges, post, equal: Vec::new() };
        let (mut cur, _) = joining.join(&tree)?;
        let Joining { edges: remaining_edges, mut post, .. } = joining;
        for (_, _, c, _) in remaining_edges {
            post.push(c);
        }
        if !post.is_empty() {
            let b = and_all(post.iter().map(|c| bind(c, &mut RowEnv { scope: &cur.scope })).collect::<Result<_, _>>()?)
                .unwrap();
            cur.plan = add_filter(cur.plan, b);
        }
        for ((_, on), r) in outer.iter().zip(after) {
            let mut conj = Vec::new();
            on.iter().for_each(|on| conjuncts(on, &mut conj));
            let places: Vec<u32> = cur.scope.cols.iter().chain(&r.scope.cols).map(|c| c.from_pos).collect();
            cur = self.outer_join(cur, r, conj)?;
            cur.scope.cols.iter_mut().zip(places).for_each(|(c, p)| c.from_pos = p);
        }
        if !late.is_empty() {
            let b = late.iter().map(|c| bind(c, &mut RowEnv { scope: &cur.scope })).collect::<Result<_, _>>()?;
            cur.plan = add_filter(cur.plan, and_all(b).expect("one at least"));
        }
        Ok((cur, with_subquery))
    }

    /// `s` over two tables joined by the names of columns (`USING`, `NATURAL
    /// JOIN`), with the condition written as equalities and the columns
    /// that are one of both named as the one side's: the side whose rows are
    /// all kept. `None` where it has no such join.
    fn spelled_out(&self, s: &Select, order: &[OrderItem], ctes: &[Cte]) -> Result<Option<(Select, Vec<OrderItem>)>, String> {
        let [TableRef::Join { left, right, kind, on: Some(Expr::Function { name, args, .. }) }] = &s.from[..] else { return Ok(None) };
        if name != crate::core::columnar::sql::parser::BY_NAMES {
            return Ok(None);
        }
        let side = |t: &TableRef| -> Result<(Ident, Vec<String>, Vec<DbType>), String> {
            let TableRef::Table { name, alias } = t else { return Err("a join by names of more than two tables".into()) };
            let table = name.folded();
            let meta = self.catalog.get(&table).filter(|_| !ctes.iter().any(|c| c.name.folded() == table) && self.wanted.is_none());
            let meta = meta.ok_or("a join by names of something else than a table")?;
            let (names, types) = meta.fields.iter().map(|f| (f.name.clone(), f.db.clone())).unzip();
            Ok((alias.as_ref().unwrap_or(name).clone(), names, types))
        };
        let ((l, l_names, l_types), (r, r_names, r_types)) = (side(left)?, side(right)?);
        let common: Vec<String> = if args.is_empty() {
            l_names.iter().filter(|n| r_names.contains(n)).cloned().collect()
        } else {
            let named = |e: &Expr| match e {
                Expr::Column { name, .. } => name.folded(),
                _ => String::new(),
            };
            args.iter().map(named).collect()
        };
        if common.iter().any(|n| !l_names.contains(n) || !r_names.contains(n)) {
            return Err("a column in USING that is not in both tables".into());
        }
        // (The one column of an `int` and a `bigint` is a `bigint`, whichever
        // side it is read from.)
        let type_in = |names: &[String], types: &[DbType], n: &String| names.iter().position(|m| m == n).map(|i| types[i].clone());
        if common.iter().any(|n| type_in(&l_names, &l_types, n) != type_in(&r_names, &r_types, n)) {
            return Err("a join by names of columns of two types".into());
        }
        let main = match kind {
            JoinKind_::Inner | JoinKind_::Left => &l,
            JoinKind_::Right => &r,
            _ => return Err("a FULL JOIN by names".into()),
        };
        let column = |of: &Ident, n: &String| Expr::Column { qualifier: Some(of.clone()), name: Ident { text: n.clone(), quoted: true } };
        let same = |n| Expr::Binary { op: BinOp::Eq, left: column(&l, n).boxed(), right: column(&r, n).boxed() };
        let on = common.iter().map(same).reduce(|a, b| Expr::Binary { op: BinOp::And, left: a.boxed(), right: b.boxed() });
        let kind = match &on {
            Some(_) => *kind,
            // No name in common: every pair.
            None if *kind == JoinKind_::Inner => JoinKind_::Cross,
            None => return Err("an outer NATURAL JOIN with no column in common".into()),
        };
        fn of_main(e: &mut Expr, common: &[String], main: &Ident) {
            if let Expr::Column { qualifier: qualifier @ None, name } = e {
                if common.contains(&name.folded()) {
                    *qualifier = Some(main.clone());
                }
                return;
            }
            for c in e.children_mut() {
                of_main(c, common, main);
            }
        }
        let mut out = s.clone();
        out.from = vec![TableRef::Join { left: left.clone(), right: right.clone(), kind, on }];
        let mut items = Vec::new();
        for it in &s.items {
            match it {
                // The columns of both once, before the rest of each.
                SelectItem::Wildcard { of: None, exclude, replace } => {
                    if !exclude.is_empty() || !replace.is_empty() {
                        return Err("EXCLUDE or REPLACE over a join by names".into());
                    }
                    let rest = |of: &Ident, names: &[String]| {
                        names.iter().filter(|n| !common.contains(n)).map(|n| column(of, n)).collect::<Vec<_>>()
                    };
                    let all = common.iter().map(|n| column(main, n)).chain(rest(&l, &l_names)).chain(rest(&r, &r_names));
                    items.extend(all.map(|expr| SelectItem::Expr { expr, alias: None }));
                }
                it => items.push(it.clone()),
            }
        }
        let said: Vec<String> = items
            .iter()
            .filter_map(|i| match i {
                SelectItem::Expr { alias: Some(a), .. } => Some(a.folded()),
                SelectItem::Expr { expr, .. } => Some(output_name(expr).0),
                _ => None,
            })
            .collect();
        out.items = items;
        let mut order = order.to_vec();
        // (ORDER BY means an output column first.)
        let by: Vec<String> = common.iter().filter(|n| !said.contains(n)).cloned().collect();
        if order.iter().any(|o| o.expr.has_subquery()) || out.clauses().any(Expr::has_subquery) {
            return Err("a subquery over a join by names".into());
        }
        order.iter_mut().for_each(|o| of_main(&mut o.expr, &by, main));
        for it in &mut out.items {
            if let SelectItem::Expr { expr, .. } = it {
                if expr.has_subquery() {
                    return Err("a subquery over a join by names".into());
                }
                of_main(expr, &common, main);
            }
        }
        let clauses = out.selection.iter_mut().chain(&mut out.group_by).chain(&mut out.having).chain(&mut out.qualify).chain(&mut out.distinct_on);
        clauses.for_each(|e| of_main(e, &common, main));
        Ok(Some((out, order)))
    }

    fn select(&self, s: &Select, order: &[OrderItem], limit: Option<u64>, offset: Option<u64>, ctes: &[Cte]) -> Result<Planned, String> {
        if let Some((s, order)) = self.spelled_out(s, order, ctes)? {
            return self.select(&s, &order, limit, offset, ctes);
        }
        let (mut rel, subq) = self.from_where(s, ctes)?;
        for c in subq {
            rel = self.subquery_conjunct(rel, &c, ctes)?;
        }
        let input_scope = rel.scope.clone();

        // Output items, `*` expanded.
        let mut items: Vec<(Expr, String)> = Vec::new();
        for it in &s.items {
            match it {
                SelectItem::Wildcard { of, exclude, replace } => {
                    let q = of.as_ref().map(Ident::folded);
                    let from = items.len();
                    let mut in_from_order: Vec<&ScopeCol> = input_scope.cols.iter().collect();
                    // Columns a decorrelated subquery added are the plan's, not the query's.
                    in_from_order.retain(|c| !c.name.starts_with('\u{0}'));
                    in_from_order.sort_by_key(|c| c.from_pos);
                    for c in in_from_order {
                        if q.is_none() || c.qual == q {
                            items.push((
                                Expr::Column {
                                    qualifier: c.qual.as_ref().map(|q| Ident { text: q.clone(), quoted: true }),
                                    name: Ident { text: c.name.clone(), quoted: true },
                                },
                                c.name.clone(),
                            ));
                        }
                    }
                    for n in exclude.iter().map(Ident::folded) {
                        let before = items.len();
                        let mut at = 0;
                        items.retain(|(_, name)| {
                            at += 1;
                            at <= from || *name != n
                        });
                        if items.len() == before {
                            return Err(format!("42703: column \"{n}\" in EXCLUDE list not found"));
                        }
                    }
                    for (e, n) in replace {
                        let n = n.folded();
                        let at = items[from..].iter().position(|(_, name)| *name == n);
                        let at = at.ok_or_else(|| format!("42703: column \"{n}\" in REPLACE list not found"))?;
                        items[from + at].0 = e.clone();
                    }
                }
                SelectItem::Expr { expr, alias } => {
                    let name = alias.as_ref().map_or_else(|| output_name(expr).0, Ident::folded);
                    items.push((expr.clone(), name));
                }
            }
        }

        // ORDER BY: an output name or position, or an expression.
        let mut order_exprs: Vec<Expr> = Vec::new();
        let order = &every(order, items.len())[..];
        for o in order {
            let e = match &o.expr {
                Expr::Literal(Literal::Int(k)) => {
                    let k = *k as usize;
                    items.get(k.wrapping_sub(1)).map(|(e, _)| e.clone()).ok_or("ORDER BY position out of range")?
                }
                Expr::Column { qualifier: None, name } => {
                    let n = name.folded();
                    // An output column of the name before an input one, as in
                    // the standard; two of them only when they are the same.
                    let mut hits = items.iter().filter(|(_, nm)| *nm == n).map(|(e, _)| e);
                    let same = |a: &Expr, b: &Expr| match (a, b) {
                        (Expr::Column { qualifier: p, name: x }, Expr::Column { qualifier: q, name: y }) => {
                            let at = |q: &Option<Ident>, n: &Ident| input_scope.resolve(q.as_ref(), n).ok().flatten();
                            at(p, x).is_some() && at(p, x) == at(q, y)
                        }
                        _ => a == b,
                    };
                    match hits.next() {
                        Some(hit) if hits.any(|e| !same(hit, e)) => {
                            return Err(format!("42702: ORDER BY \"{n}\" is ambiguous"));
                        }
                        Some(hit) => hit.clone(),
                        None => o.expr.clone(),
                    }
                }
                e => {
                    let mut e = e.clone();
                    by_alias(&mut e, &items, &input_scope);
                    e
                }
            };
            order_exprs.push(e);
        }

        // DISTINCT ON: the first of each in the order; QUALIFY as it stands,
        // after the windows either way.
        let mut qualify = s.qualify.clone();
        if let Some(q) = &mut qualify {
            by_alias(q, &items, &input_scope);
        }
        if !s.distinct_on.is_empty() {
            if qualify.is_some() {
                return Err("DISTINCT ON with QUALIFY".into());
            }
            let mut on = Vec::new();
            for e in &s.distinct_on {
                let mut e = match e {
                    Expr::Literal(Literal::Int(k)) => {
                        items.get((*k as usize).wrapping_sub(1)).map(|(e, _)| e.clone()).ok_or("DISTINCT ON position")?
                    }
                    e => e.clone(),
                };
                by_alias(&mut e, &items, &input_scope);
                if !has(&on, &e) {
                    on.push(e);
                }
            }
            if order_exprs.iter().take(on.len()).any(|e| !on.contains(e)) {
                return Err("42P10: SELECT DISTINCT ON expressions must match initial ORDER BY expressions".into());
            }
            let order = order.iter().zip(&order_exprs).map(|(o, e)| OrderItem { expr: e.clone(), ..o.clone() });
            let first = Expr::Window {
                func: Expr::Function { name: "ROW_NUMBER".into(), args: Vec::new(), distinct: false, star: false }.boxed(),
                partition: on,
                order: order.collect(),
                frame: Frame { rows: false, start: Bound::All, end: Bound::Rows(0) },
            };
            let one = Expr::Literal(Literal::Int(1)).boxed();
            qualify = Some(Expr::Binary { op: BinOp::Eq, left: first.boxed(), right: one });
        }
        let after: Vec<Expr> = order_exprs.iter().chain(&qualify).cloned().collect();
        let grouped = s.group_all
            || !s.group_by.is_empty()
            || items.iter().any(|(e, _)| has_aggregate(e))
            || s.having.as_ref().is_some_and(has_aggregate)
            || after.iter().any(has_aggregate);

        let mut plan = rel.plan;
        let mut est = rel.est.max(1.0);
        let distinct_of = |e: &Expr| match e {
            Expr::Column { qualifier, name } => {
                let at = input_scope.resolve(qualifier.as_ref(), name).ok().flatten();
                at.map_or(0.0, |i| input_scope.cols[i].ndv.min(rel.est.max(1.0)))
            }
            _ => 0.0,
        };
        let (outputs, sort_keys): (Vec<BE>, Vec<SortKey>);
        if grouped {
            // Keys: GROUP BY items (positions and output names allowed).
            let mut key_exprs: Vec<Expr> = Vec::new();
            if s.group_all {
                for (e, _) in items.iter().filter(|(e, _)| !has_aggregate(e)) {
                    if matches!(e, Expr::Window { .. }) || e.has_subquery() {
                        return Err("GROUP BY ALL of this item".into());
                    }
                    if !has(&key_exprs, e) {
                        key_exprs.push(e.clone());
                    }
                }
            }
            for g in &s.group_by {
                let e = match g {
                    Expr::Literal(Literal::Int(k)) => {
                        items.get((*k as usize).wrapping_sub(1)).map(|(e, _)| e.clone()).ok_or("GROUP BY position")?
                    }
                    Expr::Column { qualifier: None, name }
                        if input_scope.resolve(None, name).ok().flatten().is_none() =>
                    {
                        let n = name.folded();
                        items.iter().find(|(_, nm)| *nm == n).map(|(e, _)| e.clone()).ok_or("GROUP BY name")?
                    }
                    e => e.clone(),
                };
                key_exprs.push(e);
            }
            // A group for every combination of the keys' values, where those
            // are known, and fewer than rows.
            let groups: f64 = key_exprs.iter().map(|k| match distinct_of(k) {
                n if n > 0.0 => n,
                _ => est.sqrt(),
            }).product();
            est = groups.min(est);
            if s.having.is_some() {
                est = (est * 0.3).max(1.0);
            }
            let mut keys = Vec::new();
            for k in &key_exprs {
                keys.push(bind(k, &mut RowEnv { scope: &input_scope })?);
            }
            // Aggregates anywhere above the grouping.
            let mut calls: Vec<Expr> = Vec::new();
            let mut collect = |e: &Expr| collect_aggs(e, &mut calls);
            for (e, _) in &items {
                collect(e);
            }
            if let Some(h) = &s.having {
                collect(h);
            }
            for e in &after {
                collect(e);
            }
            let mut aggs = Vec::new();
            for c in &calls {
                aggs.push(agg_spec(c, &input_scope)?);
            }
            let nk = keys.len();
            // GROUPING(…): which of its arguments a row is not grouped by.
            let mut groupings: Vec<Expr> = Vec::new();
            for e in items.iter().map(|(e, _)| e).chain(&s.having).chain(&after) {
                e.walk(&mut |x| {
                    if matches!(x, Expr::Function { name, .. } if name == "GROUPING") && !has(&groupings, x) {
                        groupings.push(x.clone());
                    }
                });
            }
            let asked: Vec<Vec<usize>> = groupings
                .iter()
                .map(|g| {
                    let Expr::Function { args, .. } = g else { unreachable!() };
                    let at = |a: &Expr| key_exprs.iter().position(|k| k == a);
                    args.iter().map(|a| at(a).ok_or("42803: arguments to GROUPING must be grouping expressions")).collect()
                })
                .collect::<Result<_, _>>()?;
            plan = match &s.sets {
                None if groupings.is_empty() => Plan::Agg { input: Box::new(plan), keys: keys.clone(), aggs: aggs.clone() },
                sets => {
                    let whole = [(0..nk).collect::<Vec<usize>>()];
                    grouping_sets(plan, &keys, &aggs, sets.as_deref().unwrap_or(&whole), &asked)?
                }
            };
            let mut env = AggEnv { keys: &key_exprs, key_be: &keys, calls: &calls, aggs: &aggs, groupings: &groupings, input: &input_scope, nk };
            if let Some(h) = &s.having {
                let pred = bind(h, &mut env)?;
                plan = add_filter(plan, pred);
            }
            let (with, calls) = self.windows(plan, &items, &after, &mut env)?;
            plan = with;
            let mut env = WinEnv { under: &mut env, calls: &calls };
            if let Some(q) = &qualify {
                plan = add_filter(plan, bind(q, &mut env)?);
            }
            outputs = items.iter().map(|(e, _)| bind(e, &mut env)).collect::<Result<_, _>>()?;
            sort_keys = order
                .iter()
                .zip(&order_exprs)
                .map(|(o, e)| {
                    Ok(SortKey { e: bind(e, &mut env)?, desc: o.desc, nulls_first: o.nulls_first.unwrap_or(o.desc) })
                })
                .collect::<Result<_, String>>()?;
        } else {
            let mut env = RowEnv { scope: &input_scope };
            let (with, calls) = self.windows(plan, &items, &after, &mut env)?;
            plan = with;
            let mut env = WinEnv { under: &mut env, calls: &calls };
            if let Some(q) = &qualify {
                plan = add_filter(plan, bind(q, &mut env)?);
            }
            outputs = items.iter().map(|(e, _)| bind(e, &mut env)).collect::<Result<_, _>>()?;
            sort_keys = order
                .iter()
                .zip(&order_exprs)
                .map(|(o, e)| {
                    Ok(SortKey { e: bind(e, &mut env)?, desc: o.desc, nulls_first: o.nulls_first.unwrap_or(o.desc) })
                })
                .collect::<Result<_, String>>()?;
        }
        let names: Vec<String> = items.iter().map(|(_, n)| n.clone()).collect();
        let ndv: Vec<f64> = items.iter().map(|(e, _)| distinct_of(e)).collect();
        est = limit.map_or(est, |n| est.min(n as f64));
        let n_out = outputs.len();
        if s.distinct {
            // Ordered by what it lists.
            let mut keys = Vec::with_capacity(sort_keys.len());
            for (k, e) in sort_keys.into_iter().zip(&order_exprs) {
                must_turn(items.len() * A_LOOK);
                let i = items.iter().position(|(x, _)| x == e);
                let i = i.ok_or("42P10: for SELECT DISTINCT, ORDER BY expressions must appear in select list")?;
                keys.push(SortKey { e: BE::col(i, k.e.ty, k.e.db.clone()), ..k });
            }
            plan = Plan::Project { input: Box::new(plan), exprs: outputs };
            plan = Plan::Distinct { input: Box::new(plan) };
            if !keys.is_empty() {
                plan = Plan::Sort { input: Box::new(plan), keys };
            }
        } else if sort_keys.is_empty() {
            plan = Plan::Project { input: Box::new(plan), exprs: outputs };
        } else {
            // Project outputs and sort keys together, sort, then drop the keys.
            let mut exprs = outputs;
            let mut keys = Vec::new();
            for (j, k) in sort_keys.into_iter().enumerate() {
                exprs.push(k.e.clone());
                let idx = n_out + j;
                keys.push(SortKey { e: BE::col(idx, k.e.ty, k.e.db.clone()), desc: k.desc, nulls_first: k.nulls_first });
            }
            plan = Plan::Project { input: Box::new(plan), exprs };
            plan = Plan::Sort { input: Box::new(plan), keys };
            if limit.is_some() || offset.is_some() {
                plan = Plan::Limit { input: Box::new(plan), limit, offset: offset.unwrap_or(0) };
            }
            let shape = plan.shape();
            let keep: Vec<BE> = (0..n_out).map(|i| BE::col(i, shape[i].0, shape[i].1.clone())).collect();
            plan = Plan::Project { input: Box::new(plan), exprs: keep };
            return Ok(Planned { plan, names, est, ndv });
        }
        if limit.is_some() || offset.is_some() {
            plan = Plan::Limit { input: Box::new(plan), limit, offset: offset.unwrap_or(0) };
        }
        Ok(Planned { plan, names, est, ndv })
    }

    /// `plan` with the windows the select list and ORDER BY call for, one
    /// node for each PARTITION BY and ORDER BY among them, and each call
    /// with the column its value is in.
    fn windows(&self, mut plan: Plan, items: &[(Expr, String)], order: &[Expr], env: &mut dyn Env) -> Result<(Plan, Vec<(Expr, BE)>), String> {
        let mut calls: Vec<Expr> = Vec::new();
        for e in items.iter().map(|(e, _)| e).chain(order) {
            e.walk(&mut |x| {
                if matches!(x, Expr::Window { .. }) && !has(&calls, x) {
                    calls.push(x.clone());
                }
            });
        }
        let mut out: Vec<(Expr, BE)> = Vec::new();
        while let Some(Expr::Window { partition, order, .. }) = calls.first().cloned() {
            let same = |c: &Expr| matches!(c, Expr::Window { partition: p, order: o, .. } if *p == partition && *o == order);
            let (now, rest): (Vec<Expr>, Vec<Expr>) = calls.into_iter().partition(same);
            calls = rest;
            let width = plan.shape().len();
            let parts = partition.iter().map(|e| bind(e, env)).collect::<Result<Vec<_>, _>>()?;
            let keys = order
                .iter()
                .map(|o| Ok(SortKey { e: bind(&o.expr, env)?, desc: o.desc, nulls_first: o.nulls_first.unwrap_or(o.desc) }))
                .collect::<Result<Vec<_>, String>>()?;
            let mut funcs = Vec::with_capacity(now.len());
            for c in now {
                let Expr::Window { func, frame, .. } = &c else { unreachable!() };
                let f = win_spec(func, *frame, env)?;
                let col = BE::col(width + funcs.len(), f.ty, f.db.clone());
                out.push((c, sum_shown(col, matches!(f.f, WinF::Agg(WinAgg::Sum)), f.arg.as_ref())?));
                funcs.push(f);
            }
            plan = Plan::Window { input: Box::new(plan), parts, order: keys, funcs };
        }
        Ok((plan, out))
    }

    /// Joins the answer of a WHERE conjunct's subquery onto `rel`.
    fn subquery_conjunct(&self, rel: Rel, c: &Expr, ctes: &[Cte]) -> Result<Rel, String> {
        match c {
            Expr::Exists { query, negated } => {
                let (inner, keys, residual) = self.correlated(query, &rel.scope, ctes, false)?;
                let (mut lkeys, mut rkeys): (Vec<BE>, Vec<BE>) = keys.into_iter().unzip();
                if lkeys.is_empty() {
                    (lkeys, rkeys) = (vec![any_key()], vec![any_key()]);
                }
                Ok(Rel {
                    plan: Plan::Join {
                        left: Box::new(rel.plan),
                        right: Box::new(inner.plan),
                        kind: if *negated { JoinKind::Anti } else { JoinKind::Semi },
                        lkeys,
                        rkeys,
                        residual,
                    },
                    scope: rel.scope,
                    est: rel.est * 0.5,
                    base: rel.base,
                })
            }
            Expr::Unary { op: UnOp::Not, expr } if matches!(**expr, Expr::Exists { .. } | Expr::InSubquery { .. }) => {
                let flipped = match &**expr {
                    Expr::Exists { query, negated } => Expr::Exists { query: query.clone(), negated: !negated },
                    Expr::InSubquery { expr, query, negated } => {
                        Expr::InSubquery { expr: expr.clone(), query: query.clone(), negated: !negated }
                    }
                    _ => unreachable!(),
                };
                self.subquery_conjunct(rel, &flipped, ctes)
            }
            Expr::InSubquery { expr, query, negated } => {
                let sub = self.query(query, ctes)?;
                let (lkeys, rkeys) = self.keys_in(expr, &rel.scope, &sub.plan, query, ctes)?;
                // (A row with a NULL is not in it, nor not in it, by those of
                // its values that are not.)
                if *negated && lkeys.len() > 1 {
                    return Err("NOT IN of several columns".into());
                }
                Ok(Rel {
                    plan: Plan::Join {
                        left: Box::new(rel.plan),
                        right: Box::new(sub.plan),
                        kind: if *negated { JoinKind::AntiNullAware } else { JoinKind::Semi },
                        lkeys,
                        rkeys,
                        residual: None,
                    },
                    scope: rel.scope,
                    est: rel.est * 0.5,
                    base: rel.base,
                })
            }
            // Scalar subqueries anywhere in a condition without EXISTS or IN:
            // each joined by what it is correlated with, then the condition
            // tested over their values.
            c if scalar_subqueries(c).is_some() => {
                let n_left = rel.scope.cols.len();
                let mut scope = rel.scope.clone();
                let mut plan = rel.plan;
                let mut subst: Vec<(Expr, BE)> = Vec::new();
                for sub_expr in scalar_subqueries(c).unwrap_or_default() {
                    let Expr::Subquery(query) = &sub_expr else { unreachable!() };
                    let counts = is_count(query);
                    let (inner, keys, residual) = self.correlated(query, &rel.scope, ctes, true)?;
                    if residual.is_some() {
                        return Err("scalar subquery with a non-equality correlation".into());
                    }
                    let (lkeys, rkeys): (Vec<BE>, Vec<BE>) = keys.into_iter().unzip();
                    if lkeys.is_empty() {
                        return Err("scalar subquery the prepare pass did not run".into());
                    }
                    let at = scope.cols.len();
                    let inner_shape = inner.plan.shape();
                    let val = inner_shape.len() - 1;
                    for (i, (ty, db)) in inner_shape.iter().enumerate() {
                        let name = format!("\u{0}{}", at + i);
                        scope.cols.push(ScopeCol { qual: Some("\u{0}sub".into()), name, ty: *ty, db: db.clone(), from_pos: u32::MAX, ndv: 0.0, kind: None });
                    }
                    plan = Plan::Join {
                        left: Box::new(plan),
                        right: Box::new(inner.plan),
                        kind: JoinKind::Left,
                        lkeys,
                        rkeys,
                        residual: None,
                    };
                    let (ty, db) = inner_shape[val].clone();
                    let mut value = BE::col(at + val, ty, db.clone());
                    // Of no rows at all a count is 0, and there is no group.
                    if counts {
                        let none = BE { k: K::Lit(Scalar::Int(0)), ty, db: db.clone() };
                        value = BE { k: K::Func(expr::Func::Coalesce, vec![value, none]), ty, db };
                    }
                    subst.push((sub_expr, value));
                }
                let pred = bind(c, &mut SubstEnv { scope: &scope, subst: &subst })?;
                let plan = add_filter(plan, pred);
                // The joined columns are dropped again.
                let keep: Vec<BE> = (0..n_left).map(|i| BE::col(i, scope.cols[i].ty, scope.cols[i].db.clone())).collect();
                Ok(Rel {
                    plan: Plan::Project { input: Box::new(plan), exprs: keep },
                    scope: rel.scope,
                    est: rel.est * 0.3,
                    base: rel.base,
                })
            }
            c => self.marked(rel, c, ctes),
        }
    }

    /// A condition with EXISTS or IN somewhere under AND and OR: each joined
    /// as a mark that says whether there is a match, and the condition
    /// tested over the marks.
    fn marked(&self, mut rel: Rel, c: &Expr, ctes: &[Cte]) -> Result<Rel, String> {
        fn find(e: &Expr, out: &mut Vec<Expr>) -> Result<(), String> {
            match e {
                Expr::Binary { op: BinOp::And | BinOp::Or, left, right } => {
                    find(left, out)?;
                    find(right, out)
                }
                // (NOT IN over a NULL is neither true nor false: not a mark.)
                Expr::Exists { .. } | Expr::InSubquery { negated: false, .. } => {
                    if !has(out, e) {
                        out.push(e.clone());
                    }
                    Ok(())
                }
                e if e.has_subquery() => Err("a subquery in this position".into()),
                _ => Ok(()),
            }
        }
        let mut subs = Vec::new();
        find(c, &mut subs)?;
        let outer = rel.scope.clone();
        let n_left = outer.cols.len();
        let mut subst = Vec::with_capacity(subs.len());
        let mut width = n_left;
        for e in subs {
            let (inner, lkeys, rkeys, negated) = match &e {
                Expr::Exists { query, negated } => {
                    let (inner, keys, residual) = self.correlated(query, &outer, ctes, false)?;
                    if residual.is_some() {
                        return Err("EXISTS under OR with more than equalities".into());
                    }
                    let (mut l, mut r): (Vec<BE>, Vec<BE>) = keys.into_iter().unzip();
                    if l.is_empty() {
                        (l, r) = (vec![any_key()], vec![any_key()]);
                    }
                    (inner.plan, l, r, *negated)
                }
                Expr::InSubquery { expr, query, .. } => {
                    let inner = self.query(query, ctes)?.plan;
                    let (l, r) = self.keys_in(expr, &outer, &inner, query, ctes)?;
                    (inner, l, r, false)
                }
                _ => unreachable!(),
            };
            let nk = rkeys.len();
            let distinct = Plan::Distinct { input: Box::new(Plan::Project { input: Box::new(inner), exprs: rkeys.clone() }) };
            let at: Vec<BE> = rkeys.iter().enumerate().map(|(i, k)| BE::col(i, k.ty, k.db.clone())).collect();
            let yes = BE::lit(Scalar::Bool(true), Ty::Bool);
            let right = Plan::Project { input: Box::new(distinct), exprs: at.iter().cloned().chain([yes]).collect() };
            rel.plan = Plan::Join {
                left: Box::new(rel.plan),
                right: Box::new(right),
                kind: JoinKind::Left,
                lkeys,
                rkeys: at,
                residual: None,
            };
            let mark = BE::col(width + nk, Ty::Bool, DbType::BOOL);
            subst.push((e, BE::new(K::IsNull(Box::new(mark), !negated), Ty::Bool)));
            width += nk + 1;
        }
        let pred = bind(c, &mut SubstEnv { scope: &outer, subst: &subst })?;
        let keep = outer.cols.iter().enumerate().map(|(i, c)| BE::col(i, c.ty, c.db.clone())).collect();
        rel.plan = Plan::Project { input: Box::new(add_filter(rel.plan, pred)), exprs: keep };
        rel.est *= 0.5;
        Ok(rel)
    }

    /// The keys of `e IN (q)`, `e` one value or a row of several, and `sub`
    /// what `q` is planned as.
    fn keys_in(&self, e: &Expr, scope: &Scope, sub: &Plan, q: &Query, ctes: &[Cte]) -> Result<(Vec<BE>, Vec<BE>), String> {
        let shape = sub.shape();
        let Some(row) = crate::core::columnar::sql::parser::row_of(e) else {
            let [(ty, db)] = &shape[..] else { return Err("IN subquery of several columns".into()) };
            let l = bind(e, &mut RowEnv { scope })?;
            let (l, r) = self.key_beside(l, e, scope, BE::col(0, *ty, db.clone()), q, ctes)?;
            return Ok((vec![l], vec![r]));
        };
        if row.len() != shape.len() {
            return Err("IN subquery of another number of columns".into());
        }
        let mut keys = (Vec::with_capacity(row.len()), Vec::with_capacity(row.len()));
        for (i, (e, (ty, db))) in row.iter().zip(shape).enumerate() {
            let l = bind(e, &mut RowEnv { scope })?;
            if matches!(l.db, DbType::BPCHAR(_)) || matches!(db, DbType::BPCHAR(_)) {
                return Err("IN subquery of several columns with a character(n) among them".into());
            }
            let (l, r) = coerce_keys(l, BE::col(i, ty, db))?;
            keys.0.push(l);
            keys.1.push(r);
        }
        Ok(keys)
    }

    /// The keys of `l IN (q)`: `l` as `e` is written over `scope`, and `r`,
    /// the column `q` gives.
    fn key_beside(&self, l: BE, e: &Expr, scope: &Scope, r: BE, q: &Query, ctes: &[Cte]) -> Result<(BE, BE), String> {
        let (l, r) = expr::beside_char(l, r, &mut |right| {
            if right { self.first_kind(q, ctes) } else { expr::text_kind(e, &mut |q, n| scope.kind(q, n)) }
        })?;
        coerce_keys(l, r)
    }

    /// Which string type the one column of `q` is, where `q` reads tables
    /// alone and they say it.
    fn first_kind(&self, q: &Query, ctes: &[Cte]) -> Option<TextKind> {
        fn tables<'t>(t: &'t TableRef, out: &mut Vec<&'t Ident>) -> bool {
            match t {
                TableRef::Table { name, .. } => {
                    out.push(name);
                    true
                }
                TableRef::Derived { .. } => false,
                TableRef::Join { left, right, .. } => tables(left, out) && tables(right, out),
            }
        }
        let SetExpr::Select(s) = &q.body else { return None };
        let [SelectItem::Expr { expr, .. }] = &s.items[..] else { return None };
        let mut names = Vec::new();
        if !q.with.is_empty() || !s.from.iter().all(|t| tables(t, &mut names)) {
            return None;
        }
        let mut fields: Vec<&FieldMeta> = Vec::new();
        for name in names {
            let name = name.folded();
            if ctes.iter().any(|c| c.name.folded() == name) {
                return None;
            }
            fields.extend(&self.catalog.get(&name)?.fields);
        }
        let kind = expr::text_kind(expr, &mut |_, n| {
            let n = n.folded();
            let mut kinds = fields.iter().filter(|f| f.name == n).map(|f| f.kind());
            let first = kinds.next()?;
            kinds.all(|k| k == first).then_some(first)
        });
        // (A bare literal a subquery gives is a text.)
        kind.map(|k| if k == TextKind::Untyped { TextKind::Text } else { k })
    }

    /// Plans a correlated subquery against `outer`. Returns the inner plan,
    /// the equality correlations as (outer key, inner key), and the other
    /// correlated conditions bound over outer ++ inner. With `scalar`, the
    /// subquery is one aggregate item, grouped here by its inner keys, and
    /// its plan's last column is the item.
    #[allow(clippy::type_complexity)]
    fn correlated(&self, q: &Query, outer: &Scope, ctes: &[Cte], scalar: bool) -> Result<(Planned, Vec<(BE, BE)>, Option<BE>), String> {
        let SetExpr::Select(s) = &q.body else { return Err("correlated set operation".into()) };
        if !q.order_by.is_empty() || q.limit.is_some() || !s.group_by.is_empty() || s.having.is_some() || s.distinct || !s.plain() {
            return Err("correlated subquery with ORDER/LIMIT/GROUP/HAVING/DISTINCT".into());
        }
        if q.offset.is_some() {
            return Err("correlated subquery with OFFSET".into());
        }
        // An aggregate answers one row whatever it is over, and the keys below
        // ask for one of its FROM.
        if !scalar && s.items.iter().any(|i| matches!(i, SelectItem::Expr { expr, .. } if has_aggregate(expr))) {
            return Err("EXISTS of an aggregate".into());
        }
        // The subquery's own FROM, with the conjuncts that do not reach out.
        let mut conj = Vec::new();
        if let Some(w) = &s.selection {
            conjuncts(w, &mut conj);
        }
        let mut items = Vec::new();
        for t in &s.from {
            flatten_from(t, false, &mut items, &mut Vec::new(), &mut Vec::new(), &mut conj);
        }
        let mut inner_scope = Scope::default();
        for t in &items {
            let r = self.from_item(t, ctes, &mut Vec::new())?;
            inner_scope = inner_scope.concat(&r.scope);
        }
        let mut local = Vec::new();
        let mut corr = Vec::new();
        for c in conj.into_iter().flat_map(factor_or) {
            if references_outside(&c, &inner_scope, outer)? {
                corr.push(c);
            } else {
                local.push(c);
            }
        }
        let inner_sel = Select {
            distinct: false,
            distinct_on: Vec::new(),
            items: vec![SelectItem::Wildcard { of: None, exclude: Vec::new(), replace: Vec::new() }],
            from: s.from.clone(),
            selection: and_expr(local),
            group_by: vec![],
            sets: None,
            group_all: false,
            having: None,
            qualify: None,
        };
        let (rel, subq) = self.from_where(&inner_sel, ctes)?;
        if !subq.is_empty() {
            return Err("nested subquery in a correlated subquery".into());
        }
        let mut keys_ast: Vec<(Expr, Expr)> = Vec::new();
        let mut rest = Vec::new();
        for c in corr {
            match &c {
                Expr::Binary { op: BinOp::Eq, left, right } => {
                    let (l_inner, r_inner) = (only_scope(left, &rel.scope), only_scope(right, &rel.scope));
                    let (l_outer, r_outer) = (only_scope(left, outer), only_scope(right, outer));
                    if l_inner && !r_inner && r_outer {
                        keys_ast.push(((**right).clone(), (**left).clone()));
                    } else if r_inner && !l_inner && l_outer {
                        keys_ast.push(((**left).clone(), (**right).clone()));
                    } else {
                        rest.push(c);
                    }
                }
                _ => rest.push(c),
            }
        }
        let mut keys = Vec::new();
        for (o, i) in &keys_ast {
            let ob = bind(o, &mut RowEnv { scope: outer })?;
            let ib = bind(i, &mut RowEnv { scope: &rel.scope })?;
            keys.push(join_keys((ob, o, outer), (ib, i, &rel.scope))?);
        }
        if scalar {
            if !rest.is_empty() {
                return Err("scalar subquery with a non-equality correlation".into());
            }
            if s.items.len() != 1 {
                return Err("scalar subquery of several items".into());
            }
            let SelectItem::Expr { expr: item, .. } = &s.items[0] else { return Err("scalar subquery of *".into()) };
            let mut calls = Vec::new();
            collect_aggs(item, &mut calls);
            if calls.is_empty() {
                return Err("correlated scalar subquery without an aggregate".into());
            }
            if !is_count(q) && calls.iter().any(|c| matches!(c, Expr::Function { name, .. } if name == "COUNT")) {
                return Err("correlated COUNT subquery".into());
            }
            let gkeys: Vec<BE> = keys.iter().map(|(_, i)| i.clone()).collect();
            let gkey_exprs: Vec<Expr> = keys_ast.iter().map(|(_, i)| i.clone()).collect();
            let aggs = calls.iter().map(|c| agg_spec(c, &rel.scope)).collect::<Result<Vec<_>, _>>()?;
            let nk = gkeys.len();
            let mut env = AggEnv { keys: &gkey_exprs, key_be: &gkeys, calls: &calls, aggs: &aggs, groupings: &[], input: &rel.scope, nk };
            let value = bind(item, &mut env)?;
            let mut exprs: Vec<BE> = (0..nk).map(|i| BE::col(i, gkeys[i].ty, gkeys[i].db.clone())).collect();
            exprs.push(value);
            let plan = Plan::Project {
                input: Box::new(Plan::Agg { input: Box::new(rel.plan), keys: gkeys, aggs }),
                exprs,
            };
            let rkeys: Vec<(BE, BE)> = keys
                .iter()
                .enumerate()
                .map(|(i, (o, ik))| (o.clone(), BE::col(i, ik.ty, ik.db.clone())))
                .collect();
            return Ok((Planned { plan, names: vec![], est: 0.0, ndv: vec![] }, rkeys, None));
        }
        let both = outer.concat(&rel.scope);
        let residual = and_all(rest.iter().map(|c| bind(c, &mut RowEnv { scope: &both })).collect::<Result<_, _>>()?);
        Ok((Planned { plan: rel.plan, names: vec![], est: rel.est, ndv: vec![] }, keys, residual))
    }
}

// Re-exported so `from_item` can name the AST's join kinds apart from ours.
use crate::core::columnar::sql::ast::JoinKind as JoinKind_;

/// The distinct rows of the first input that are (`both`) or are not in the
/// second: grouped together, with a mark for each side they came from.
fn in_both(inputs: Vec<Plan>, shape: &[(Ty, DbType)], both: bool) -> Plan {
    let one = |v: i64| BE::lit(Scalar::Int(v), Ty::Int);
    let cols = || shape.iter().enumerate().map(|(i, (ty, db))| BE::col(i, *ty, db.clone()));
    let n = shape.len();
    let marked = inputs.into_iter().enumerate().map(|(side, p)| Plan::Project {
        input: Box::new(p),
        exprs: cols().chain([one((side == 0) as i64), one((side == 1) as i64)]).collect(),
    });
    let max = |i| AggSpec { f: AggF::Max, arg: Some(BE::col(i, Ty::Int, DbType::I64)), by: None, distinct: false, ty: Ty::Int, db: DbType::I64 };
    let union = Plan::Union { inputs: marked.collect(), all: true };
    let grouped = Plan::Agg { input: Box::new(union), keys: cols().collect(), aggs: vec![max(n), max(n + 1)] };
    let is = |i, v| BE::new(K::Cmp(expr::Cmp::Eq, Box::new(BE::col(i, Ty::Int, DbType::I64)), Box::new(one(v))), Ty::Bool);
    let pred = BE::new(K::And(vec![is(n, 1), is(n + 1, both as i64)]), Ty::Bool);
    Plan::Project { input: Box::new(Plan::Filter { input: Box::new(grouped), pred }), exprs: cols().collect() }
}

/// `plan` read in several places and made once.
fn shared(plan: Plan) -> Plan {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let plan = std::sync::Arc::new(super::prune::prune_all(optimize(plan)));
    Plan::Shared { key: format!("\u{0}{n}").into(), plan }
}

fn derived_rel(plan: Plan, names: &[String], qual: &str, est: f64, ndv: &[f64]) -> Rel {
    let est = est.max(1.0);
    let ndv = ndv.iter().map(|n| n.min(est)).chain(std::iter::repeat(0.0));
    let shape = plan.shape();
    let scope = Scope {
        cols: names
            .iter()
            .zip(shape)
            .zip(ndv)
            .map(|((n, (ty, db)), ndv)| ScopeCol { qual: Some(qual.to_string()), name: n.clone(), ty, db, from_pos: 0, ndv, kind: None })
            .collect(),
    };
    Rel { plan, scope, est, base: est }
}

/// The columns of both, the right ones after the left in FROM order.
fn side_by_side(l: &Scope, r: &Scope) -> Scope {
    let mut both = l.concat(r);
    let after = l.cols.iter().map(|c| c.from_pos + 1).max().unwrap_or(0);
    both.cols[l.cols.len()..].iter_mut().for_each(|c| c.from_pos += after);
    both
}

/// The keys `a = b` joins by: each side bound, as it is written, and the
/// scope its names are of.
fn join_keys(a: (BE, &Expr, &Scope), b: (BE, &Expr, &Scope)) -> Result<(BE, BE), String> {
    let ((x, xe, xs), (y, ye, ys)) = (a, b);
    let (x, y) = expr::beside_char(x, y, &mut |right| {
        let (e, scope) = if right { (ye, ys) } else { (xe, xs) };
        expr::text_kind(e, &mut |q, n| scope.kind(q, n))
    })?;
    coerce_keys(x, y)
}

fn coerce_keys(a: BE, b: BE) -> Result<(BE, BE), String> {
    // A `timestamp` or a date beside a `timestamptz` is the instant it names
    // in the session's zone (nothing to do under UTC).
    let (a, b) = expr::in_one_zone(a, b)?;
    let (a, b) = (expr::plain(a), expr::plain(b));
    if a.ty.only_shown() || b.ty.only_shown() {
        return Err("a join by values the engine only shows".into());
    }
    if expr::compared_alike(a.ty, b.ty) {
        return Ok((a, b));
    }
    match (a.ty, b.ty) {
        (Ty::Int | Ty::Dec(_) | Ty::Num, Ty::Int | Ty::Dec(_) | Ty::Num) | (Ty::Date, Ty::Ts) | (Ty::Ts, Ty::Date) => {
            expr::coerce_pair(a, b)
        }
        _ => Err("join keys of different types".into()),
    }
}

/// The relations an inner join is made of, and the ON conditions of those
/// joins; where `outer_last`, also the sides that outer joins add columns
/// from, with their conditions, in the order they are joined.
fn flatten_from<'t>(
    t: &'t TableRef,
    outer_last: bool,
    items: &mut Vec<&'t TableRef>,
    outer: &mut Vec<(&'t TableRef, Option<&'t Expr>)>,
    places: &mut Vec<*const TableRef>,
    conj: &mut Vec<Expr>,
) {
    match t {
        TableRef::Join { left, right, kind: JoinKind_::Inner | JoinKind_::Cross, on } => {
            flatten_from(left, outer_last, items, outer, places, conj);
            flatten_from(right, outer_last, items, outer, places, conj);
            if let Some(on) = on {
                conjuncts(on, conj);
            }
        }
        TableRef::Join { left, right, kind: JoinKind_::Left, on } if outer_last => {
            flatten_from(left, outer_last, items, outer, places, conj);
            places.push(&**right);
            outer.push((right, on.as_ref()));
        }
        TableRef::Join { left, right, kind: JoinKind_::Right, on } if outer_last => {
            places.push(&**left);
            flatten_from(right, outer_last, items, outer, places, conj);
            outer.push((left, on.as_ref()));
        }
        t => {
            places.push(t);
            items.push(t)
        }
    }
}

pub fn conjuncts(e: &Expr, out: &mut Vec<Expr>) {
    match e {
        Expr::Binary { op: BinOp::And, left, right } => {
            conjuncts(left, out);
            conjuncts(right, out);
        }
        e => out.push(e.clone()),
    }
}

fn disjuncts(e: &Expr, out: &mut Vec<Expr>) {
    match e {
        Expr::Binary { op: BinOp::Or, left, right } => {
            disjuncts(left, out);
            disjuncts(right, out);
        }
        e => out.push(e.clone()),
    }
}

fn and_expr(parts: Vec<Expr>) -> Option<Expr> {
    parts.into_iter().reduce(|a, b| Expr::Binary { op: BinOp::And, left: a.boxed(), right: b.boxed() })
}

fn or_expr(parts: Vec<Expr>) -> Option<Expr> {
    parts.into_iter().reduce(|a, b| Expr::Binary { op: BinOp::Or, left: a.boxed(), right: b.boxed() })
}

/// `(a AND x) OR (a AND y)` → `a`, `(x OR y)`.
fn factor_or(c: Expr) -> Vec<Expr> {
    if !matches!(c, Expr::Binary { op: BinOp::Or, .. }) {
        return vec![c];
    }
    let mut arms = Vec::new();
    disjuncts(&c, &mut arms);
    let arm_conj: Vec<Vec<Expr>> = arms
        .iter()
        .map(|a| {
            let mut v = Vec::new();
            conjuncts(a, &mut v);
            v
        })
        .collect();
    let common: Vec<Expr> = arm_conj[0].iter().filter(|x| arm_conj[1..].iter().all(|a| a.contains(x))).cloned().collect();
    if common.is_empty() {
        return vec![c];
    }
    let mut out = common.clone();
    let rest: Vec<Expr> = arm_conj
        .into_iter()
        .map(|a| and_expr(a.into_iter().filter(|x| !common.contains(x)).collect()))
        .collect::<Option<Vec<_>>>()
        .unwrap_or_default();
    if let Some(o) = or_expr(rest).filter(|_| true) {
        out.push(o);
    }
    out
}

/// The OR of relation `k`'s own conditions in every arm of `c`, when every
/// arm has one.
fn implied_or(c: &Expr, _k: usize, scope: &Scope) -> Option<Expr> {
    let mut arms = Vec::new();
    disjuncts(c, &mut arms);
    let mut parts = Vec::new();
    for a in arms {
        let mut cs = Vec::new();
        conjuncts(&a, &mut cs);
        let own: Vec<Expr> = cs.into_iter().filter(|x| !x.has_subquery() && only_scope(x, scope)).collect();
        parts.push(and_expr(own)?);
    }
    or_expr(parts)
}

/// The scalar subqueries of a condition that has no other kind, each once.
fn scalar_subqueries(c: &Expr) -> Option<Vec<Expr>> {
    let (mut subs, mut other) = (Vec::new(), false);
    c.walk(&mut |e| match e {
        Expr::Subquery(_) if !has(&subs, e) => subs.push(e.clone()),
        Expr::Exists { .. } | Expr::InSubquery { .. } => other = true,
        _ => {}
    });
    (!other && !subs.is_empty()).then_some(subs)
}

/// Whether a subquery is one count and nothing else.
fn is_count(q: &Query) -> bool {
    matches!(&q.body, SetExpr::Select(s)
        if matches!(&s.items[..], [SelectItem::Expr { expr: Expr::Function { name, .. }, .. }] if name == "COUNT"))
}

fn is_equality(c: &Expr) -> bool {
    matches!(c, Expr::Binary { op: BinOp::Eq, .. })
}

/// A bound condition's share of rows from its column's distinct values,
/// when known: `col = k` one of them, `col IN (…)` as many as listed.
fn bound_selectivity(b: &BE, scope: &Scope) -> Option<f64> {
    let ndv = |e: &BE| match e.k {
        K::Col(i) => scope.cols.get(i).map(|c| c.ndv).filter(|n| *n >= 1.0),
        _ => None,
    };
    match &b.k {
        K::Cmp(expr::Cmp::Eq, l, r) if r.is_const() => ndv(l).map(|n| 1.0 / n),
        K::Cmp(expr::Cmp::Eq, l, r) if l.is_const() => ndv(r).map(|n| 1.0 / n),
        K::InList(e, list, false) => ndv(e).map(|n| (list.len() as f64 / n).min(1.0)),
        _ => None,
    }
}

fn selectivity(c: &Expr) -> f64 {
    match c {
        Expr::Binary { op: BinOp::Eq, .. } => 0.1,
        Expr::InList { list, .. } => (0.05 * list.len() as f64).min(0.5),
        Expr::Like { .. } => 0.2,
        Expr::Between { .. } => 0.25,
        _ => 0.4,
    }
}

fn column_refs(e: &Expr) -> Vec<(Option<Ident>, Ident)> {
    let mut out = Vec::new();
    e.walk(&mut |x| {
        if let Expr::Column { qualifier, name } = x {
            out.push((qualifier.clone(), name.clone()));
        }
    });
    out
}

/// The relations an expression's columns come from.
fn rels_of(e: &Expr, rels: &[Rel]) -> Result<Vec<usize>, String> {
    let mut used = Vec::new();
    for (q, n) in column_refs(e) {
        let mut hit = None;
        for (k, r) in rels.iter().enumerate() {
            if r.scope.resolve(q.as_ref(), &n)?.is_some() {
                if hit.is_some() {
                    return Err(format!("column reference \"{}\" is ambiguous", n.text));
                }
                hit = Some(k);
            }
        }
        let k = hit.ok_or_else(|| format!("column {} not found", n.text))?;
        if !used.contains(&k) {
            used.push(k);
        }
    }
    used.sort();
    Ok(used)
}

fn only_scope(e: &Expr, scope: &Scope) -> bool {
    column_refs(e).iter().all(|(q, n)| scope.resolve(q.as_ref(), n).ok().flatten().is_some())
}


/// Whether `e` reads a column the inner scope does not have and the outer does.
fn references_outside(e: &Expr, inner: &Scope, outer: &Scope) -> Result<bool, String> {
    for (q, n) in column_refs(e) {
        if inner.resolve(q.as_ref(), &n)?.is_none() {
            if outer.resolve(q.as_ref(), &n)?.is_none() {
                return Err(format!("column {} not found", n.text));
            }
            return Ok(true);
        }
    }
    Ok(false)
}

/// An equality between two relations (their places in FROM), and the class
/// of equal columns it belongs to.
type Edge = (usize, usize, Expr, Option<usize>);

/// The relations of a FROM clause while their joins are made.
struct Joining {
    slots: Vec<Option<Rel>>,
    /// The equalities no join has taken yet.
    edges: Vec<Edge>,
    /// Conditions for after the joins.
    post: Vec<Expr>,
    /// Columns (by their place in FROM) the joins made so far hold equal,
    /// each with another of its set: the sets are those this connects.
    equal: Vec<(u32, u32)>,
}

impl Joining {
    /// The first of the columns `col` is held equal to.
    fn set_of(&self, mut col: u32) -> u32 {
        while let Some((_, to)) = self.equal.iter().find(|(c, _)| *c == col) {
            col = *to;
        }
        col
    }

    /// Whether columns `x` and `y` of one class are held equal already;
    /// they are from now on.
    fn known(&mut self, x: u32, y: u32) -> bool {
        let (x, y) = (self.set_of(x), self.set_of(y));
        if x != y {
            self.equal.push((x, y));
        }
        x == y
    }

    /// The joins of `tree`, and the relations (a bit each) in them.
    fn join(&mut self, tree: &Tree) -> Result<(Rel, u64), String> {
        let (l, r, est) = match tree {
            Tree::Leaf(k) => return Ok((self.slots[*k].take().ok_or("a relation joined twice")?, 1 << k)),
            Tree::Join(l, r, est) => (l, r, *est),
        };
        let (cur, in_l) = self.join(l)?;
        let (r, in_r) = self.join(r)?;
        let (mut lkeys, mut rkeys, mut keep) = (Vec::new(), Vec::new(), Vec::new());
        for (a, b, c, class) in std::mem::take(&mut self.edges) {
            let across = (in_l >> a & 1 == 1 && in_r >> b & 1 == 1) || (in_l >> b & 1 == 1 && in_r >> a & 1 == 1);
            if !across {
                keep.push((a, b, c, class));
                continue;
            }
            match equi(&c, &cur.scope, &r.scope)? {
                // Equal by the joins below and the keys taken here.
                Some((x, y))
                    if class.is_some()
                        && let (K::Col(i), K::Col(j)) = (&x.k, &y.k)
                        && self.known(cur.scope.cols[*i].from_pos, r.scope.cols[*j].from_pos) => {}
                Some((x, y)) => {
                    lkeys.push(x);
                    rkeys.push(y);
                }
                None => self.post.push(c),
            }
        }
        self.edges = keep;
        let kind = if lkeys.is_empty() { JoinKind::Cross } else { JoinKind::Inner };
        let base = cur.base.max(r.base);
        // The hash table is built over the right side: the smaller one.
        let (l, lkeys, r, rkeys) =
            if kind == JoinKind::Inner && r.est > cur.est { (r, rkeys, cur, lkeys) } else { (cur, lkeys, r, rkeys) };
        let rel = Rel {
            scope: l.scope.concat(&r.scope),
            plan: Plan::Join { left: Box::new(l.plan), right: Box::new(r.plan), kind, lkeys, rkeys, residual: None },
            est: est.max(1.0),
            base,
        };
        Ok((rel, in_l | in_r))
    }
}

/// Adds the equalities that follow from `edges`: with `a = b` and `b = c`,
/// `a = c`. The join order may then go from `a` to `c` directly, so that a
/// small relation cuts every other one its key reaches. Integers and dates
/// only: their equality is the same in every pair of their types.
fn close_equalities(rels: &[Rel], edges: &mut Vec<Edge>) {
    /// A column: its relation, its place there, and how it was written.
    type At = (usize, usize, Expr);
    let find = |e: &Expr| -> Option<At> {
        let Expr::Column { qualifier, name } = e else { return None };
        rels.iter().enumerate().find_map(|(k, r)| {
            let i = r.scope.resolve(qualifier.as_ref(), name).ok().flatten()?;
            matches!(r.scope.cols[i].ty, Ty::Int | Ty::Date).then(|| (k, i, e.clone()))
        })
    };
    let mut classes: Vec<Vec<At>> = Vec::new();
    for (.., c, _) in edges.iter() {
        let Expr::Binary { op: BinOp::Eq, left, right } = c else { continue };
        let (Some(a), Some(b)) = (find(left), find(right)) else { continue };
        if rels[a.0].scope.cols[a.1].ty != rels[b.0].scope.cols[b.1].ty {
            continue;
        }
        let of = |classes: &[Vec<At>], x: &At| classes.iter().position(|v| v.iter().any(|y| (y.0, y.1) == (x.0, x.1)));
        match (of(&classes, &a), of(&classes, &b)) {
            (Some(i), Some(j)) if i == j => {}
            (Some(i), Some(j)) => {
                let more = classes.remove(i.max(j));
                classes[i.min(j)].extend(more);
            }
            (Some(i), None) => classes[i].push(b),
            (None, Some(j)) => classes[j].push(a),
            (None, None) => classes.push(vec![a, b]),
        }
    }
    for (n, class) in classes.iter().enumerate() {
        let of = |e: &Expr| find(e).and_then(|x| class.iter().position(|y| (y.0, y.1) == (x.0, x.1)));
        let mut held: Vec<(usize, usize)> = Vec::new();
        for (.., c, id) in edges.iter_mut() {
            if let Expr::Binary { op: BinOp::Eq, left, right } = c
                && let (Some(a), Some(b)) = (of(left), of(right))
            {
                *id = Some(n);
                held.push((a.min(b), a.max(b)));
            }
        }
        for a in 0..class.len() {
            for b in a + 1..class.len() {
                let (x, y) = (&class[a], &class[b]);
                if x.0 != y.0 && !held.contains(&(a, b)) {
                    let c = Expr::Binary { op: BinOp::Eq, left: Box::new(x.2.clone()), right: Box::new(y.2.clone()) };
                    edges.push((x.0, y.0, c, Some(n)));
                }
            }
        }
    }
}

/// In which order relations are joined: a relation, or two sides and the
/// rows their join is estimated to have.
enum Tree {
    Leaf(usize),
    Join(Box<Tree>, Box<Tree>, f64),
}

impl Tree {
    /// For traces.
    fn text(&self, rels: &[Rel]) -> String {
        match self {
            Tree::Leaf(k) => {
                let r = &rels[*k];
                let name = r.scope.cols.first().and_then(|c| c.qual.clone()).unwrap_or_else(|| "?".into());
                format!("{name}({:.0})", r.est)
            }
            Tree::Join(l, r, est) => format!("[{} {}]({est:.0})", l.text(rels), r.text(rels)),
        }
    }
}

/// An equality between relations `a` and `b`, as the join order reads it:
/// the distinct values of its two columns (0 where they are not known).
struct Link {
    a: usize,
    b: usize,
    ndv: (f64, f64),
    class: Option<usize>,
    /// Whether it can be a join's key.
    key: bool,
}

fn links(rels: &[Rel], edges: &[Edge]) -> Result<Vec<Link>, String> {
    let ndv = |e: &BE, r: &Rel| if let K::Col(i) = e.k { r.scope.cols.get(i).map_or(0.0, |c| c.ndv) } else { 0.0 };
    edges
        .iter()
        .map(|(a, b, c, class)| {
            let key = equi(c, &rels[*a].scope, &rels[*b].scope)?;
            let of = key.as_ref().map(|(x, y)| (ndv(x, &rels[*a]), ndv(y, &rels[*b])));
            Ok(Link { a: *a, b: *b, ndv: of.unwrap_or((0.0, 0.0)), class: *class, key: key.is_some() })
        })
        .collect()
}

/// Some of the relations, joined: which (a bit each), the rows estimated,
/// and those of the largest table among them.
#[derive(Clone, Copy)]
struct Part {
    set: u64,
    est: f64,
    base: f64,
}

/// Every way to join up to this many relations is looked at; of more, the
/// greedy orders.
const EVERY: usize = 10;

/// The join order whose work is estimated smallest (`RDB_COLUMNAR_JOINS=greedy`
/// for the greedy ones alone).
fn join_tree(rels: &[Rel], links: &[Link]) -> Tree {
    static GREEDY: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    let greedy = *GREEDY.get_or_init(|| std::env::var("RDB_COLUMNAR_JOINS").is_ok_and(|v| v == "greedy"));
    if rels.len() == 1 {
        return Tree::Leaf(0);
    }
    if !greedy
        && rels.len() <= EVERY
        && let Some(t) = cheapest_tree(rels, links)
    {
        return t;
    }
    greedy_tree(rels, links)
}

/// The cheapest of all trees of joins by a key, by what each set of
/// relations costs at best; `None` when some have no key between them.
///
/// The larger side of a join is streamed through it and the smaller one
/// held in a table. A row made or held costs its columns; one streamed is
/// mostly dropped by the keys' test in the scan, for little.
fn cheapest_tree(rels: &[Rel], links: &[Link]) -> Option<Tree> {
    let n = rels.len();
    let mut best: Vec<Option<(f64, Part, u64)>> = vec![None; 1 << n];
    for (k, r) in rels.iter().enumerate() {
        best[1 << k] = Some((0.0, Part { set: 1 << k, est: r.est, base: r.base }, 0));
    }
    for set in 1..1u64 << n {
        if set.count_ones() < 2 {
            continue;
        }
        let low = set & set.wrapping_neg();
        let mut found: Option<(f64, Part, u64)> = None;
        let mut sub = (set - 1) & set;
        while sub > 0 {
            if sub & low != 0
                && let (Some((cl, l, _)), Some((cr, r, _))) = (&best[sub as usize], &best[(set ^ sub) as usize])
                && let Some((est, true)) = rows_joined(l, r, links)
            {
                let est = est.max(1.0);
                let cost = cl + cr + est + 2.0 * l.est.min(r.est) + 0.1 * l.est.max(r.est);
                if found.as_ref().is_none_or(|(c, ..)| cost < *c) {
                    found = Some((cost, Part { set, est, base: l.base.max(r.base) }, sub));
                }
            }
            sub = (sub - 1) & set;
        }
        best[set as usize] = found;
    }
    fn tree(best: &[Option<(f64, Part, u64)>], set: u64) -> Option<Tree> {
        let (_, part, sub) = best[set as usize].as_ref()?;
        if *sub == 0 {
            return Some(Tree::Leaf(set.trailing_zeros() as usize));
        }
        Some(Tree::Join(Box::new(tree(best, *sub)?), Box::new(tree(best, set ^ sub)?), part.est))
    }
    tree(&best, (1 << n) - 1)
}

/// The greedy join order (each step the connected relation with the
/// smallest estimated result, else the smallest) from each start, and the
/// one whose intermediate results sum smallest.
fn greedy_tree(rels: &[Rel], links: &[Link]) -> Tree {
    let part = |k: usize| Part { set: 1 << k, est: rels[k].est, base: rels[k].base };
    let less = |a: f64, b: f64| a.partial_cmp(&b).unwrap_or(std::cmp::Ordering::Equal);
    let mut starts: Vec<usize> = (0..rels.len()).collect();
    starts.sort_by(|a, b| less(rels[*a].est, rels[*b].est));
    let mut best: Option<(Tree, f64)> = None;
    for start in starts {
        let (mut cur, mut tree, mut cost) = (part(start), Tree::Leaf(start), 0.0);
        while cur.set.count_ones() < rels.len() as u32 {
            let left = || (0..rels.len()).filter(|k| cur.set >> k & 1 == 0);
            let joined = left().filter_map(|k| Some((k, rows_joined(&cur, &part(k), links)?.0))).min_by(|a, b| less(a.1, b.1));
            let (next, est) = joined.unwrap_or_else(|| {
                let k = left().min_by(|a, b| less(rels[*a].est, rels[*b].est)).expect("one is left");
                (k, cur.est * rels[k].est)
            });
            let est = est.max(1.0);
            cost += est;
            cur = Part { set: cur.set | 1 << next, est, base: cur.base.max(rels[next].base) };
            tree = Tree::Join(Box::new(tree), Box::new(Tree::Leaf(next)), est);
        }
        if best.as_ref().is_none_or(|(_, c)| cost < *c) {
            best = Some((tree, cost));
        }
    }
    best.expect("a start for every relation").0
}

/// The rows `l` joined with `r` has: |l| x |r| / the larger distinct count
/// of their key, each side's at most its rows. And whether there is a key;
/// `None` when nothing is between the two.
fn rows_joined(l: &Part, r: &Part, links: &[Link]) -> Option<(f64, bool)> {
    // Distinct key values on each side: the product over the equalities
    // (one for each class of equal columns), at most that side's rows.
    let (mut lprod, mut rprod, mut any, mut key) = (1.0f64, 1.0f64, false, false);
    let mut taken = 0u64;
    let count = |n: f64, p: &Part| if n > 0.0 { n.min(p.est.max(1.0)) } else { p.est.max(1.0) };
    for k in links {
        let (x, y) = if l.set >> k.a & 1 == 1 && r.set >> k.b & 1 == 1 {
            k.ndv
        } else if l.set >> k.b & 1 == 1 && r.set >> k.a & 1 == 1 {
            (k.ndv.1, k.ndv.0)
        } else {
            continue;
        };
        any = true;
        if !k.key {
            continue;
        }
        key = true;
        if let Some(class) = k.class.filter(|c| *c < 64) {
            if taken >> class & 1 == 1 {
                continue;
            }
            taken |= 1 << class;
        }
        lprod *= count(x, l);
        rprod *= count(y, r);
    }
    if !key {
        // No equality to estimate from: a filter between the two.
        return any.then_some((l.est * r.est * 0.3, false));
    }
    let (lkeys, rkeys) = (lprod.min(l.est.max(1.0)), rprod.min(r.est.max(1.0)));
    // A side whose keys are (about) unique is the one side of a key join:
    // each row of the other finds at most one, and finds it as often as the
    // unique side's filters kept its rows.
    let l_unique = lkeys >= 0.9 * l.est;
    let r_unique = rkeys >= 0.9 * r.est;
    let kept = |x: &Part| if x.base > 0.0 { (x.est / x.base).min(1.0) } else { 1.0 };
    let est = match (l_unique, r_unique) {
        (false, true) => l.est * kept(r),
        (true, false) => r.est * kept(l),
        // Both look unique (a product of column counts overstates a
        // composite key's): the smaller table is the key side.
        (true, true) => {
            if l.base <= r.base {
                r.est * kept(l)
            } else {
                l.est * kept(r)
            }
        }
        (false, false) => l.est * r.est / lkeys.max(rkeys),
    };
    Some((est, true))
}

/// `a = b` with `a` on the left relation and `b` on the right (either way
/// round), bound and of one type.
fn equi(c: &Expr, l: &Scope, r: &Scope) -> Result<Option<(BE, BE)>, String> {
    let Expr::Binary { op: BinOp::Eq, left, right } = c else { return Ok(None) };
    let (a, b) = if only_scope(left, l) && only_scope(right, r) {
        (left, right)
    } else if only_scope(left, r) && only_scope(right, l) {
        (right, left)
    } else {
        return Ok(None);
    };
    let (x, y) = (bind(a, &mut RowEnv { scope: l })?, bind(b, &mut RowEnv { scope: r })?);
    join_keys((x, &**a, l), (y, &**b, r)).map(Some)
}

fn sides(c: &Expr, l: &Scope, r: &Scope) -> Result<(bool, bool), String> {
    let mut on_l = false;
    let mut on_r = false;
    for (q, n) in column_refs(c) {
        let in_l = l.resolve(q.as_ref(), &n)?.is_some();
        let in_r = r.resolve(q.as_ref(), &n)?.is_some();
        if in_l && in_r {
            return Err(format!("column reference \"{}\" is ambiguous", n.text));
        }
        on_l |= in_l;
        on_r |= in_r;
    }
    Ok((on_l, on_r))
}

pub fn add_filter(plan: Plan, pred: BE) -> Plan {
    let pred = expr::null_as_bool(pred);
    match plan {
        Plan::Scan { table, cols, filter } => {
            let filter = match filter {
                None => Some(pred),
                Some(f) => Some(BE::new(K::And(vec![f, pred]), Ty::Bool)),
            };
            Plan::Scan { table, cols, filter }
        }
        Plan::Filter { input, pred: p } => Plan::Filter { input, pred: BE::new(K::And(vec![p, pred]), Ty::Bool) },
        p => Plan::Filter { input: Box::new(p), pred },
    }
}

fn and_all(v: Vec<BE>) -> Option<BE> {
    let v: Vec<BE> = v.into_iter().map(expr::null_as_bool).collect();
    match v.len() {
        0 => None,
        1 => v.into_iter().next(),
        _ => Some(BE::new(K::And(v), Ty::Bool)),
    }
}

/// The name PostgreSQL gives an output column without an alias, and how firm
/// it is: a type's or `case` (1) gives way to one from inside.
pub(super) fn output_name(e: &Expr) -> (String, u8) {
    let inner = |e: &Expr, or: &dyn Fn() -> String| match output_name(e) {
        (n, 2) => (n, 2),
        _ => (or(), 1),
    };
    match e {
        Expr::Column { name, .. } => (name.folded(), 2),
        Expr::Function { name, .. } if name == crate::core::columnar::sql::parser::LABEL_AT => ("array_position".into(), 2),
        Expr::Function { name, .. } if name == crate::core::columnar::sql::parser::LABEL_OF => ("array".into(), 2),
        Expr::Function { name, .. } if name == "__AT_UTC" => ("timezone".into(), 2),
        // An operator the parser reads as a call.
        Expr::Function { name, .. } if name.starts_with("__") => ("?column?".into(), 0),
        Expr::Function { name, .. } => (name.to_ascii_lowercase(), 2),
        Expr::Window { func, .. } => output_name(func),
        Expr::Extract { .. } => ("extract".into(), 2),
        Expr::Substring { .. } => ("substring".into(), 2),
        Expr::Exists { negated: false, .. } => ("exists".into(), 2),
        // A subquery's answer in its place, of a type of ours.
        Expr::Cast { expr, ty } if ty.name == expr::SOME_STRING || matches!(**expr, Expr::Literal(Literal::Float(_))) => {
            ("?column?".into(), 0)
        }
        Expr::Cast { expr, ty } => inner(expr, &|| ty.name.to_ascii_lowercase()),
        Expr::Case { otherwise: Some(e), .. } => inner(e, &|| "case".into()),
        Expr::Case { .. } => ("case".into(), 1),
        Expr::Subquery(q) => match &q.body {
            SetExpr::Select(s) => match s.items.first() {
                Some(SelectItem::Expr { alias: Some(a), .. }) => (a.folded(), 2),
                Some(SelectItem::Expr { expr, .. }) => output_name(expr),
                _ => ("?column?".into(), 0),
            },
            _ => ("?column?".into(), 0),
        },
        _ => ("?column?".into(), 0),
    }
}

/// ORDER BY's items, `ALL` as the places of the `n` output columns.
fn every(order: &[OrderItem], n: usize) -> Vec<OrderItem> {
    let all = |o: &OrderItem| matches!(&o.expr, Expr::Column { qualifier: None, name } if name.text == ALL_COLUMNS);
    let place = |k: usize| Expr::Literal(Literal::Int(k as i128));
    order
        .iter()
        .flat_map(|o| match all(o) {
            true => (1..=n).map(|k| OrderItem { expr: place(k), ..o.clone() }).collect(),
            false => vec![o.clone()],
        })
        .collect()
}

/// Output names inside an ORDER BY expression, put as what they name (where
/// no input column has the name).
fn by_alias(e: &mut Expr, items: &[(Expr, String)], scope: &Scope) {
    if let Expr::Column { qualifier: None, name } = e {
        let n = name.folded();
        if !matches!(scope.resolve(None, name), Ok(None)) {
            return;
        }
        if let Some((x, _)) = items.iter().find(|(_, nm)| *nm == n) {
            *e = x.clone();
        }
        return;
    }
    e.children_mut().into_iter().for_each(|x| by_alias(x, items, scope));
}

pub fn has_aggregate(e: &Expr) -> bool {
    let mut found = false;
    e.walk(&mut |x| {
        if let Expr::Function { name, .. } = x {
            if is_aggregate(name) {
                found = true;
            }
        }
    });
    found
}

/// What one expression costs a look through a list for another.
const A_LOOK: usize = 16;

/// Whether `list` holds `e`. A statement's own expressions are looked for
/// among each other: with thousands of them that is a long time.
fn has(list: &[Expr], e: &Expr) -> bool {
    must_turn(list.len() * A_LOOK);
    list.contains(e)
}

fn collect_aggs(e: &Expr, out: &mut Vec<Expr>) {
    e.walk(&mut |x| {
        if let Expr::Function { name, .. } = x {
            if is_aggregate(name) && !has(out, x) {
                out.push(x.clone());
            }
        }
    });
}

/// Binds above the windows: each call is a column of theirs.
struct WinEnv<'a> {
    under: &'a mut dyn Env,
    calls: &'a [(Expr, BE)],
}

impl Env for WinEnv<'_> {
    fn column(&mut self, q: Option<&Ident>, n: &Ident) -> Result<BE, String> {
        self.under.column(q, n)
    }

    fn special(&mut self, e: &Expr) -> Result<Option<BE>, String> {
        must_turn(self.calls.len() * A_LOOK);
        match self.calls.iter().find(|(c, _)| c == e) {
            Some((_, b)) => Ok(Some(b.clone())),
            None => self.under.special(e),
        }
    }

    fn text_kind(&mut self, q: Option<&Ident>, n: &Ident) -> Option<TextKind> {
        self.under.text_kind(q, n)
    }
}

/// A window's function, bound against its input.
fn win_spec(call: &Expr, frame: Frame, env: &mut dyn Env) -> Result<WinSpec, String> {
    let Expr::Function { name, args, distinct, star } = call else { return Err("a window without a function".into()) };
    if *distinct {
        return Err("DISTINCT in a window function".into());
    }
    let plain = |f, ty: Ty, db| Ok(WinSpec { f, arg: None, otherwise: Scalar::Null, frame, ty, db });
    if is_aggregate(name) {
        let a = agg_spec_in(call, env)?;
        let f = match a.f {
            AggF::CountStar => WinAgg::CountStar,
            AggF::Count => WinAgg::Count,
            AggF::Sum => WinAgg::Sum,
            AggF::Avg => WinAgg::Avg,
            AggF::Min => WinAgg::Min,
            AggF::Max => WinAgg::Max,
            _ => return Err(format!("{name} over a window")),
        };
        return Ok(WinSpec { f: WinF::Agg(f), arg: a.arg, otherwise: Scalar::Null, frame, ty: a.ty, db: a.db });
    }
    if *star {
        return Err(format!("{name}(*)"));
    }
    let whole = |e: &Expr| match e {
        Expr::Literal(Literal::Int(n)) => i64::try_from(*n).map_err(|_| format!("{name} that far")),
        _ => Err(format!("{name} by more than a number")),
    };
    match (name.as_str(), args.len()) {
        ("ROW_NUMBER", 0) => plain(WinF::RowNumber, Ty::Int, DbType::I64),
        ("RANK", 0) => plain(WinF::Rank, Ty::Int, DbType::I64),
        ("DENSE_RANK", 0) => plain(WinF::DenseRank, Ty::Int, DbType::I64),
        ("PERCENT_RANK", 0) => plain(WinF::PercentRank, Ty::F64, DbType::F64),
        ("CUME_DIST", 0) => plain(WinF::CumeDist, Ty::F64, DbType::F64),
        ("NTILE", 1) => match whole(&args[0])? {
            n @ 1.. => plain(WinF::Ntile(n), Ty::Int, DbType::I32),
            _ => Err("22014: argument of ntile must be greater than zero".into()),
        },
        ("LAG" | "LEAD", 1..=3) => {
            let arg = bind(&args[0], env)?;
            let n = args.get(1).map_or(Ok(1), whole)?;
            let otherwise = match args.get(2) {
                None => Scalar::Null,
                Some(e) => {
                    let d = bind(e, env)?;
                    let K::Lit(s) = &d.k else { return Err(format!("{name} with a computed default")) };
                    if !s.is_null() && expr::union_type(&(arg.ty, arg.db.clone()), &(d.ty, d.db.clone()))?.0 != arg.ty {
                        return Err(format!("{name} with a default of another type"));
                    }
                    expr::coerce_scalar(s, d.ty, arg.ty)?
                }
            };
            let n = if name == "LAG" { -n } else { n };
            Ok(WinSpec { f: WinF::Offset(n), ty: arg.ty, db: arg.db.clone(), arg: Some(arg), otherwise, frame })
        }
        ("FIRST_VALUE" | "LAST_VALUE", 1) => {
            let arg = bind(&args[0], env)?;
            let f = if name == "FIRST_VALUE" { WinF::First } else { WinF::Last };
            Ok(WinSpec { f, ty: arg.ty, db: arg.db.clone(), arg: Some(arg), otherwise: Scalar::Null, frame })
        }
        _ => Err(format!("window function {name}")),
    }
}

/// `GROUP BY GROUPING SETS`: every set's groups, the keys a set leaves out
/// NULL, then the aggregates, then each GROUPING call's number. Sums, counts
/// and extremes of a set are made from the groups of the smallest set
/// already there that has all its keys, not from the rows.
fn grouping_sets(input: Plan, keys: &[BE], aggs: &[AggSpec], sets: &[Vec<usize>], asked: &[Vec<usize>]) -> Result<Plan, String> {
    let col = |i: usize, (ty, db): &(Ty, DbType)| BE::col(i, *ty, db.clone());
    let number = |set: &[usize], of: &[usize]| {
        let n = of.iter().fold(0i64, |n, k| n << 1 | !set.contains(k) as i64);
        BE { k: K::Lit(Scalar::Int(n)), ty: Ty::Int, db: DbType::I32 }
    };
    let mut inputs = Vec::with_capacity(sets.len());
    let again = |a: &AggSpec| {
        !a.distinct && matches!(a.f, AggF::CountStar | AggF::Count | AggF::Sum | AggF::Avg | AggF::Min | AggF::Max)
    };
    if !aggs.iter().all(again) {
        // Each set over the rows themselves.
        let rows = shared(input);
        for set in sets {
            let own: Vec<BE> = set.iter().map(|k| keys[*k].clone()).collect();
            let agg = Plan::Agg { input: Box::new(rows.clone()), keys: own, aggs: aggs.to_vec() };
            let shape = agg.shape();
            let of_keys = keys.iter().enumerate().map(|(k, e)| match set.iter().position(|s| *s == k) {
                Some(i) => col(i, &shape[i]),
                None => BE::null(e.ty, e.db.clone()),
            });
            let of_aggs = (set.len()..set.len() + aggs.len()).map(|i| col(i, &shape[i]));
            let exprs = of_keys.chain(of_aggs).chain(asked.iter().map(|of| number(set, of))).collect();
            inputs.push(Plan::Project { input: Box::new(agg), exprs });
        }
        return Ok(Plan::Union { inputs, all: true });
    }
    // An average is kept as its sum and count.
    let mut parts: Vec<AggSpec> = Vec::new();
    let mut at: Vec<usize> = Vec::new();
    for a in aggs {
        at.push(parts.len());
        match a.f {
            AggF::Avg => {
                let of = a.arg.clone().ok_or("AVG()")?;
                let ty = if of.ty == Ty::Int { Ty::Dec(0) } else { of.ty };
                parts.push(AggSpec { f: AggF::Sum, arg: Some(of.clone()), by: None, distinct: false, ty, db: ty.db() });
                parts.push(AggSpec { f: AggF::Count, arg: Some(of), by: None, distinct: false, ty: Ty::Int, db: DbType::I64 });
            }
            _ => parts.push(a.clone()),
        }
    }
    let mut order: Vec<usize> = (0..sets.len()).collect();
    order.sort_by_key(|i| std::cmp::Reverse(sets[*i].len()));
    let mut all: Vec<usize> = sets.iter().flatten().copied().collect();
    all.sort_unstable();
    all.dedup();
    let finest = Plan::Agg { input: Box::new(input), keys: all.iter().map(|k| keys[*k].clone()).collect(), aggs: parts.clone() };
    let mut made: Vec<(Vec<usize>, Plan)> = vec![(all, shared(finest))];
    let mut plans: Vec<Option<Plan>> = vec![None; sets.len()];
    for i in order {
        let set = &sets[i];
        let has = |m: &(Vec<usize>, Plan)| set.iter().all(|k| m.0.contains(k));
        let (from, below) = made.iter().filter(|m| has(m)).min_by_key(|m| m.0.len()).expect("the finest set has every key");
        if from.len() > set.len() {
            let shape = below.shape();
            let keys = set.iter().map(|k| from.iter().position(|f| f == k).expect("has every key")).map(|j| col(j, &shape[j]));
            let merged = parts.iter().enumerate().map(|(j, p)| AggSpec {
                f: match p.f {
                    AggF::Min => AggF::Min,
                    AggF::Max => AggF::Max,
                    _ => AggF::Sum,
                },
                arg: Some(col(from.len() + j, &shape[from.len() + j])),
                by: None,
                distinct: false,
                ty: p.ty,
                db: p.db.clone(),
            });
            let agg = Plan::Agg { input: Box::new(below.clone()), keys: keys.collect(), aggs: merged.collect() };
            made.push((set.clone(), shared(agg)));
        }
        let (from, plan) = made.iter().filter(|m| has(m)).min_by_key(|m| m.0.len()).expect("just made");
        let shape = plan.shape();
        let mut exprs: Vec<BE> = keys
            .iter()
            .enumerate()
            .map(|(k, e)| match from.iter().position(|f| *f == k).filter(|_| set.contains(&k)) {
                Some(j) => col(j, &shape[j]),
                None => BE::null(e.ty, e.db.clone()),
            })
            .collect();
        for (a, j) in aggs.iter().zip(&at) {
            let part = |j: usize| col(from.len() + j, &shape[from.len() + j]);
            exprs.push(match a.f {
                AggF::Avg => expr::arith(expr::Arith::Div, part(*j), part(j + 1))?,
                // Of no groups at all: none.
                AggF::Count | AggF::CountStar => {
                    let none = BE { k: K::Lit(Scalar::Int(0)), ty: Ty::Int, db: DbType::I64 };
                    BE { k: K::Func(expr::Func::Coalesce, vec![part(*j), none]), ty: Ty::Int, db: DbType::I64 }
                }
                _ => part(*j),
            });
        }
        exprs.extend(asked.iter().map(|of| number(set, of)));
        plans[i] = Some(Plan::Project { input: Box::new(plan.clone()), exprs });
    }
    inputs.extend(plans.into_iter().flatten());
    Ok(Plan::Union { inputs, all: true })
}

fn agg_spec(call: &Expr, scope: &Scope) -> Result<AggSpec, String> {
    let Expr::Function { args, .. } = call else { unreachable!() };
    if args.iter().any(has_aggregate) {
        return Err("nested aggregate".into());
    }
    agg_spec_in(call, &mut RowEnv { scope })
}

fn agg_spec_in(call: &Expr, env: &mut dyn Env) -> Result<AggSpec, String> {
    let Expr::Function { name, args, distinct, star } = call else { unreachable!() };
    if *star {
        if name != "COUNT" {
            return Err(format!("{name}(*)"));
        }
        return Ok(AggSpec { f: AggF::CountStar, arg: None, by: None, distinct: false, ty: Ty::Int, db: DbType::I64 });
    }
    // `count(x ORDER BY y)`: of these the order changes nothing.
    if let Some(Expr::Function { name: o, args: of, .. }) = args.first()
        && o == crate::core::columnar::sql::parser::ORDERED
    {
        let exact = matches!(
            name.as_str(),
            "COUNT" | "COUNT_IF" | "SUM" | "AVG" | "MIN" | "MAX" | "BOOL_AND" | "EVERY" | "BOOL_OR" | "BIT_AND" | "BIT_OR" | "BIT_XOR"
        );
        if !exact || *distinct {
            return Err("ordered aggregate".into());
        }
        for by in &of[1..] {
            if bind(by, env)?.ty.only_shown() {
                return Err("an aggregate ordered by a value of this type".into());
            }
        }
        let args = std::iter::once(&of[0]).chain(&args[1..]).cloned().collect();
        let spec = agg_spec_in(&Expr::Function { name: name.clone(), args, distinct: false, star: false }, env)?;
        // Doubles added in another order give another last digit.
        if matches!(spec.f, AggF::Sum | AggF::Avg) && spec.arg.as_ref().is_some_and(|a| a.ty == Ty::F64) {
            return Err("ordered sum of doubles".into());
        }
        return Ok(spec);
    }
    let count = match name.as_str() {
        "PERCENTILE_CONT" | "PERCENTILE_DISC" | "QUANTILE" | "QUANTILE_CONT" | "QUANTILE_DISC" | "FIRST" | "LAST"
        | "ARG_MIN" | "ARG_MAX" | "MIN_BY" | "MAX_BY" | "STRING_AGG" => 2,
        n if pair_f(n).is_some() => 2,
        _ => 1,
    };
    if args.len() != count {
        return Err(format!("{name} of {} arguments", args.len()));
    }
    if let Some(pf) = pair_f(name) {
        if *distinct {
            return Err("DISTINCT in this aggregate".into());
        }
        let mut both = Vec::with_capacity(2);
        for a in &args[..2] {
            let b = bind(a, env)?;
            if !b.ty.numeric() && !matches!(b.k, K::Lit(Scalar::Null)) {
                return Err(format!("{name} of {:?}", b.ty));
            }
            both.push(expr::cast(b, Ty::F64)?);
        }
        let x = both.pop();
        let y = both.pop();
        let (ty, db) = if pf == PairF::Count { (Ty::Int, DbType::I64) } else { (Ty::F64, DbType::F64) };
        return Ok(AggSpec { f: AggF::Pair(pf), arg: y, by: x, distinct: false, ty, db });
    }
    if name == "STRING_AGG" {
        let delim = bind(&args[1], env)?;
        let delim = match &delim.k {
            K::Lit(Scalar::Str(d)) => d.clone(),
            _ => return Err("STRING_AGG with a delimiter that is not a constant string".into()),
        };
        let arg = expr::as_text(bind(&args[0], env)?);
        if arg.ty != Ty::Str {
            return Err(format!("STRING_AGG of {:?}", arg.ty));
        }
        return Ok(AggSpec { f: AggF::StringAgg(delim), arg: Some(arg), by: None, distinct: *distinct, ty: Ty::Str, db: DbType::STRING });
    }
    if name == "COUNT_IF" {
        let one = Expr::Literal(Literal::Int(1));
        let when = Expr::Case { operand: None, whens: vec![(args[0].clone(), one)], otherwise: None };
        return agg_spec_in(&Expr::Function { name: "COUNT".into(), args: vec![when], distinct: false, star: false }, env);
    }
    let mut by = None;
    let mut at = 0.5;
    if count == 2 {
        let second = bind(&args[1], env)?;
        if matches!(name.as_str(), "FIRST" | "LAST" | "ARG_MIN" | "ARG_MAX" | "MIN_BY" | "MAX_BY") {
            by = Some(second);
        } else {
            at = match &second.k {
                K::Lit(s) => match expr::coerce_scalar(s, second.ty, Ty::F64)? {
                    Scalar::F64(f) if (0.0..=1.0).contains(&f) => f,
                    Scalar::F64(f) => return Err(format!("22003: percentile value {f} is not between 0 and 1")),
                    _ => return Err(format!("{name} at NULL")),
                },
                _ => return Err(format!("{name} at a computed fraction")),
            };
        }
    }
    let mut arg = bind(&args[0], env)?;
    if matches!(name.as_str(), "COUNT" | "SUM" | "AVG") {
        arg = expr::plain(arg);
    }
    let (f, ty, db) = match name.as_str() {
        "COUNT" => (AggF::Count, Ty::Int, DbType::I64),
        "SUM" => match arg.ty {
            Ty::Int => match arg.db {
                DbType::I64 | DbType::U32 => (AggF::Sum, Ty::Dec(0), DbType::DECIMAL),
                _ => (AggF::Sum, Ty::Int, DbType::I64),
            },
            ty @ (Ty::Dec(_) | Ty::Num) => (AggF::Sum, ty, DbType::DECIMAL),
            Ty::F64 => (AggF::Sum, Ty::F64, DbType::F64),
            t => return Err(format!("SUM of {t:?}")),
        },
        "AVG" => match arg.ty {
            Ty::Int | Ty::Dec(_) | Ty::Num => (AggF::Avg, Ty::Num, DbType::DECIMAL),
            Ty::F64 => (AggF::Avg, Ty::F64, DbType::F64),
            t => return Err(format!("AVG of {t:?}")),
        },
        "MIN" => (AggF::Min, arg.ty, arg.db.clone()),
        "MAX" => (AggF::Max, arg.ty, arg.db.clone()),
        "ANY_VALUE" => (AggF::Min, arg.ty, arg.db.clone()),
        "BOOL_AND" | "EVERY" | "BOOL_OR" => {
            if arg.ty != Ty::Bool {
                return Err(format!("{name} of {:?}", arg.ty));
            }
            (if name == "BOOL_OR" { AggF::Max } else { AggF::Min }, Ty::Bool, DbType::BOOL)
        }
        "MEDIAN" | "PERCENTILE_CONT" | "QUANTILE_CONT" => {
            if !arg.ty.numeric() {
                return Err(format!("{name} of {:?}", arg.ty));
            }
            (AggF::Cont(at), Ty::F64, DbType::F64)
        }
        "PERCENTILE_DISC" | "QUANTILE" | "QUANTILE_DISC" => (AggF::Disc(at), arg.ty, arg.db.clone()),
        "MODE" => (AggF::Mode, arg.ty, arg.db.clone()),
        "FIRST" | "ARG_MIN" | "MIN_BY" => (AggF::Pick { max: false }, arg.ty, arg.db.clone()),
        "LAST" | "ARG_MAX" | "MAX_BY" => (AggF::Pick { max: true }, arg.ty, arg.db.clone()),
        "APPROX_COUNT_DISTINCT" => (AggF::Approx, Ty::Int, DbType::I64),
        "BIT_AND" | "BIT_OR" | "BIT_XOR" => {
            if arg.ty != Ty::Int {
                return Err(format!("{name} of {:?}", arg.ty));
            }
            let op = match name.as_str() {
                "BIT_AND" => BitOp::And,
                "BIT_OR" => BitOp::Or,
                _ => BitOp::Xor,
            };
            (AggF::Bits(op), Ty::Int, arg.db.clone())
        }
        n => {
            let f = spread(n).ok_or_else(|| format!("aggregate {n}"))?;
            match arg.ty {
                Ty::Int | Ty::Dec(_) => (f, Ty::Num, DbType::DECIMAL),
                Ty::F64 => (f, Ty::F64, DbType::F64),
                t => return Err(format!("{n} of {t:?}")),
            }
        }
    };
    if *distinct && !matches!(f, AggF::Count | AggF::Sum | AggF::Min | AggF::Max | AggF::Cont(_) | AggF::Disc(_)) {
        return Err("DISTINCT in this aggregate".into());
    }
    Ok(AggSpec { f, arg: Some(arg), by, distinct: *distinct, ty, db })
}

/// An aggregate's or window's answer as it is shown: a sum of reals is a
/// real. It is added up in double, which is the closer sum; PostgreSQL adds
/// in real, in the rows' order, and its last digit may be another.
fn sum_shown(col: BE, is_sum: bool, arg: Option<&BE>) -> Result<BE, String> {
    if is_sum && arg.is_some_and(expr::is_real) { expr::cast_to(col, Ty::F64, DbType::F32) } else { Ok(col) }
}

/// Binds above an aggregation: group keys and aggregate calls are columns of
/// the aggregate's output; a bare column must be a key.
struct AggEnv<'a> {
    keys: &'a [Expr],
    key_be: &'a [BE],
    calls: &'a [Expr],
    aggs: &'a [AggSpec],
    /// The GROUPING(…) calls: columns after the aggregates.
    groupings: &'a [Expr],
    input: &'a Scope,
    nk: usize,
}

impl Env for AggEnv<'_> {
    fn column(&mut self, q: Option<&Ident>, n: &Ident) -> Result<BE, String> {
        // A column that is (resolves to the same input column as) a key.
        let i = self.input.resolve(q, n)?.ok_or_else(|| format!("column {} not found", n.text))?;
        for (k, b) in self.key_be.iter().enumerate() {
            if let K::Col(j) = b.k {
                if j == i {
                    return Ok(BE::col(k, b.ty, b.db.clone()));
                }
            }
        }
        Err(format!("column \"{}\" must appear in the GROUP BY clause or be used in an aggregate function", n.text))
    }

    fn special(&mut self, e: &Expr) -> Result<Option<BE>, String> {
        must_turn((self.keys.len() + self.groupings.len() + self.calls.len()) * A_LOOK);
        if let Some(k) = self.keys.iter().position(|k| k == e) {
            if !matches!(e, Expr::Column { .. }) {
                let b = &self.key_be[k];
                return Ok(Some(BE::col(k, b.ty, b.db.clone())));
            }
        }
        if let Some(g) = self.groupings.iter().position(|c| c == e) {
            return Ok(Some(BE::col(self.nk + self.aggs.len() + g, Ty::Int, DbType::I32)));
        }
        if let Some(a) = self.calls.iter().position(|c| c == e) {
            let s = &self.aggs[a];
            return Ok(Some(sum_shown(BE::col(self.nk + a, s.ty, s.db.clone()), matches!(s.f, AggF::Sum), s.arg.as_ref())?));
        }
        if matches!(e, Expr::Exists { .. } | Expr::Subquery(_) | Expr::InSubquery { .. }) {
            return Err("subquery above an aggregate".into());
        }
        Ok(None)
    }

    fn text_kind(&mut self, q: Option<&Ident>, n: &Ident) -> Option<TextKind> {
        self.input.kind(q, n)
    }
}

/// Every column name the statement mentions anywhere (lower-cased), or
/// `None` when it selects `*`.
pub fn wanted_columns(q: &Query) -> Option<HashSet<String>> {
    let mut names = HashSet::new();
    let mut star = false;
    walk_query(q, &mut |e| {
        if let Expr::Column { name, .. } = e {
            names.insert(name.folded());
        }
    }, &mut star);
    if star { None } else { Some(names) }
}

/// Whether `wanted`, of [`wanted_columns`], may name the column `name`: as it
/// is spelled, or in lower case ([`Scope::resolve`]).
pub fn wants(wanted: &HashSet<String>, name: &str) -> bool {
    wanted.contains(name) || wanted.contains(&name.to_ascii_lowercase())
}

fn walk_query(q: &Query, f: &mut dyn FnMut(&Expr), star: &mut bool) {
    for c in &q.with {
        walk_query(&c.query, f, star);
    }
    walk_set(&q.body, f, star);
    for o in &q.order_by {
        walk_expr(&o.expr, f, star);
    }
}

fn walk_set(s: &SetExpr, f: &mut dyn FnMut(&Expr), star: &mut bool) {
    match s {
        SetExpr::Select(sel) => {
            for it in &sel.items {
                match it {
                    SelectItem::Wildcard { .. } => *star = true,
                    SelectItem::Expr { expr, .. } => walk_expr(expr, f, star),
                }
            }
            for t in &sel.from {
                walk_table(t, f, star);
            }
            for e in sel.clauses() {
                walk_expr(e, f, star);
            }
        }
        SetExpr::SetOp { left, right, .. } => {
            walk_set(left, f, star);
            walk_set(right, f, star);
        }
        SetExpr::Query(q) => walk_query(q, f, star),
    }
}

fn walk_table(t: &TableRef, f: &mut dyn FnMut(&Expr), star: &mut bool) {
    match t {
        TableRef::Table { .. } => {}
        TableRef::Derived { query, .. } => walk_query(query, f, star),
        TableRef::Join { left, right, on, .. } => {
            walk_table(left, f, star);
            walk_table(right, f, star);
            if let Some(on) = on {
                // By the names both have: all are looked at.
                *star |= matches!(on, Expr::Function { name, .. } if name == crate::core::columnar::sql::parser::BY_NAMES);
                walk_expr(on, f, star);
            }
        }
    }
}

fn walk_expr(e: &Expr, f: &mut dyn FnMut(&Expr), _star: &mut bool) {
    e.walk(&mut |x| {
        f(x);
    });
    // Subqueries: walked apart, since `Expr::walk` stops at them.
    let mut subs: Vec<Query> = Vec::new();
    e.walk(&mut |x| match x {
        Expr::Exists { query, .. } | Expr::Subquery(query) | Expr::InSubquery { query, .. } => subs.push((**query).clone()),
        _ => {}
    });
    for q in subs {
        // `SELECT *` inside EXISTS reads nothing.
        let mut inner_star = false;
        walk_query(&q, f, &mut inner_star);
    }
}

/// Whether nothing in `plan` looks inside a value the engine only carries
/// ([`Ty::Opaque`]): an array, a `jsonb` or a range is not joined, grouped,
/// sorted or compared by its stored bytes, which would be other rows than
/// PostgreSQL's. Asked of the whole plan, before it is run, so that no way
/// into it is forgotten.
///
/// A `json` value is carried as its text and is neither told apart nor
/// sorted: the row engine has PostgreSQL's refusals.
pub fn sound(plan: &Plan) -> Result<(), String> {
    let held = |what: &str| Err(format!("{what} a value of a type the engine only shows"));
    let any = |v: &[BE]| v.iter().any(|e| e.ty.only_shown() || e.looks_inside());
    let inside = |v: &[BE]| v.iter().any(BE::looks_inside);
    let sorts = |keys: &[SortKey]| keys.iter().any(|k| k.e.ty.only_shown() || k.e.looks_inside());
    let json = |v: &[BE]| v.iter().any(|e| e.db == DbType::JSONTEXT);
    let json_sorts = |keys: &[SortKey]| keys.iter().any(|k| k.e.db == DbType::JSONTEXT);
    match plan {
        Plan::Agg { keys, .. } if json(keys) => return held("GROUP BY"),
        Plan::Agg { aggs, .. } if aggs.iter().any(|a| a.distinct && a.arg.as_ref().is_some_and(|e| e.db == DbType::JSONTEXT)) => {
            return held("a DISTINCT aggregate of");
        }
        Plan::Agg { aggs, .. }
            if aggs.iter().any(|a| matches!(a.f, AggF::Min | AggF::Max) && a.arg.as_ref().is_some_and(|e| e.db == DbType::JSONTEXT)) =>
        {
            return held("MIN or MAX of");
        }
        Plan::Sort { keys, .. } if json_sorts(keys) => return held("ORDER BY"),
        Plan::Distinct { input } if input.shape().iter().any(|(_, db)| *db == DbType::JSONTEXT) => return held("DISTINCT of"),
        Plan::Union { all: false, .. } if plan.shape().iter().any(|(_, db)| *db == DbType::JSONTEXT) => return held("UNION of"),
        Plan::Window { parts, order, .. } if json(parts) || json_sorts(order) => return held("a window over"),
        Plan::Scan { filter, .. } if filter.as_ref().is_some_and(BE::looks_inside) => return held("a condition on"),
        Plan::Filter { pred, .. } if pred.looks_inside() => return held("a condition on"),
        Plan::Project { exprs, .. } if inside(exprs) => return held("a computation on"),
        Plan::Join { lkeys, rkeys, .. } | Plan::Exists { lkeys, rkeys, .. } if any(lkeys) || any(rkeys) => return held("a join by"),
        Plan::Join { residual: Some(r), .. } if r.looks_inside() => return held("a join by"),
        Plan::Exists { tests, .. } if tests.iter().any(|(_, t)| t.as_ref().is_some_and(BE::looks_inside)) => return held("a join by"),
        Plan::Agg { keys, .. } if any(keys) => return held("GROUP BY"),
        Plan::Agg { aggs, .. } => {
            for a in aggs {
                // (Counted, or picked by another: not looked at.)
                let carried = match a.f {
                    AggF::Count => !a.distinct,
                    AggF::Pick { .. } => true,
                    _ => false,
                };
                let bad = |e: &BE, carried: bool| e.looks_inside() || e.ty.only_shown() && !carried;
                if a.arg.as_ref().is_some_and(|e| bad(e, carried)) || a.by.as_ref().is_some_and(|e| bad(e, false)) {
                    return held("an aggregate of");
                }
            }
        }
        Plan::Sort { keys, .. } if sorts(keys) => return held("ORDER BY"),
        Plan::Distinct { input } if input.shape().iter().any(|(ty, _)| ty.only_shown()) => return held("DISTINCT of"),
        Plan::Union { all: false, .. } if plan.shape().iter().any(|(ty, _)| ty.only_shown()) => return held("UNION of"),
        Plan::Window { parts, order, funcs, .. } => {
            if any(parts) || sorts(order) {
                return held("a window over");
            }
            for f in funcs {
                let carried = matches!(f.f, WinF::Agg(WinAgg::Count) | WinF::Offset(_) | WinF::First | WinF::Last);
                if f.arg.as_ref().is_some_and(|e| e.looks_inside() || e.ty.only_shown() && !carried) {
                    return held("a window function of");
                }
            }
        }
        Plan::Shared { plan, .. } => return sound(plan),
        _ => {}
    }
    plan.inputs().into_iter().try_for_each(sound)
}

/// The decimal places each output column of `plan` is shown at, as the
/// row executor and PostgreSQL show them: a column read through keeps its
/// stored scale, and so do `SUM`/`MIN`/`MAX` of one; `AVG` has sixteen;
/// `+`/`-` the larger of its sides', `*` their sum (at most the engine's);
/// anything else the engine's. Only DECIMAL columns use theirs.
pub fn output_scales(plan: &Plan) -> Vec<u32> {
    plan.shape()
        .iter()
        .map(|(ty, _)| match ty {
            Ty::Dec(s) => *s as u32,
            Ty::Int => 0,
            // Its cells say their own; described as an average is.
            Ty::Num => crate::core::rql::aggregate::AVG_SCALE,
            _ => DEC_SCALE,
        })
        .collect()
}

/// Which of the `n` columns of a set operation's side are the constant NULL,
/// written without a type. (A `DISTINCT` and a set operation inside make such
/// a column text, as in PostgreSQL.)
fn bare_nulls(side: &SetExpr, n: usize) -> Vec<bool> {
    match side {
        SetExpr::Query(q) => bare_nulls(&q.body, n),
        SetExpr::Select(s) if !s.distinct && s.distinct_on.is_empty() && s.items.len() == n => {
            s.items.iter().map(|i| matches!(i, SelectItem::Expr { expr: Expr::Literal(Literal::Null), .. })).collect()
        }
        _ => vec![false; n],
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A plan for each place that would look inside a value the engine only
    /// carries: every one is refused, and what only carries it is not.
    #[test]
    fn nothing_looks_inside_a_value_the_engine_only_shows() {
        // An integer, then an array.
        let rows = || Box::new(Plan::Empty(vec![(Ty::Int, DbType::I32), (Ty::Opaque, DbType::ARRAY)]));
        let id = || BE::col(0, Ty::Int, DbType::I32);
        let held = || BE::col(1, Ty::Opaque, DbType::ARRAY);
        let key = |e: BE| SortKey { e, desc: false, nulls_first: false };
        let agg = |f: AggF, arg: BE, by: Option<BE>, distinct: bool| Plan::Agg {
            input: rows(),
            keys: vec![id()],
            aggs: vec![AggSpec { f, ty: arg.ty, db: arg.db.clone(), arg: Some(arg), by, distinct }],
        };
        let whole = Frame { rows: false, start: Bound::All, end: Bound::All };
        let window = |parts: Vec<BE>, order: Vec<SortKey>, f: WinF| Plan::Window {
            input: rows(),
            parts,
            order,
            funcs: vec![WinSpec { f, arg: Some(held()), otherwise: Scalar::Null, frame: whole, ty: Ty::Opaque, db: DbType::ARRAY }],
        };
        let join = |lkeys: Vec<BE>, rkeys: Vec<BE>, residual: Option<BE>| Plan::Join {
            left: rows(),
            right: rows(),
            kind: JoinKind::Inner,
            lkeys,
            rkeys,
            residual,
        };
        let same = |a: BE, b: BE| BE::new(K::Cmp(expr::Cmp::Eq, Box::new(a), Box::new(b)), Ty::Bool);
        let null = |e: BE| BE::new(K::IsNull(Box::new(e), false), Ty::Bool);
        let cells = |a: BE, b: BE| BE::new(K::CellCmp { cmp: expr::Cmp::Eq, db: DbType::ARRAY, l: Box::new(a), r: Box::new(b) }, Ty::Bool);
        let under = |plan: Plan| Plan::Shared { key: "k".into(), plan: std::sync::Arc::new(plan) };
        let refused = [
            ("a condition", Plan::Filter { input: rows(), pred: same(held(), held()) }),
            ("a condition under another", Plan::Filter { input: rows(), pred: null(same(held(), held())) }),
            ("a list", Plan::Filter { input: rows(), pred: BE::new(K::InList(Box::new(held()), vec![Scalar::Null], false), Ty::Bool) }),
            ("a computed column", Plan::Project { input: rows(), exprs: vec![BE::new(K::Cast(Box::new(held())), Ty::Str)] }),
            ("a computed one compared", Plan::Filter { input: rows(), pred: cells(BE::new(K::Func(expr::Func::Coalesce, vec![held()]), Ty::Opaque), held()) }),
            ("a call", Plan::Project { input: rows(), exprs: vec![BE::new(K::Func(expr::Func::Coalesce, vec![held()]), Ty::Opaque)] }),
            ("a constant", Plan::Project { input: rows(), exprs: vec![BE::lit(Scalar::Str(b"{1}".to_vec()), Ty::Opaque)] }),
            ("a join", join(vec![held()], vec![held()], None)),
            ("a join's other condition", join(vec![id()], vec![id()], Some(same(held(), BE::col(3, Ty::Opaque, DbType::ARRAY))))),
            ("EXISTS", Plan::Exists { left: rows(), right: rows(), lkeys: vec![held()], rkeys: vec![held()], tests: vec![(true, None)] }),
            (
                "EXISTS by more than a key",
                Plan::Exists { left: rows(), right: rows(), lkeys: vec![id()], rkeys: vec![id()], tests: vec![(true, Some(same(held(), held())))] },
            ),
            ("GROUP BY", Plan::Agg { input: rows(), keys: vec![held()], aggs: Vec::new() }),
            ("min", agg(AggF::Min, held(), None, false)),
            ("max", agg(AggF::Max, held(), None, false)),
            ("mode", agg(AggF::Mode, held(), None, false)),
            ("a percentile", agg(AggF::Disc(0.5), held(), None, false)),
            ("a count of distinct ones", agg(AggF::Count, held(), None, true)),
            ("about how many distinct ones", agg(AggF::Approx, held(), None, false)),
            ("the value where one is least", agg(AggF::Pick { max: false }, id(), Some(held()), false)),
            ("ORDER BY", Plan::Sort { input: rows(), keys: vec![key(held())] }),
            ("DISTINCT", Plan::Distinct { input: rows() }),
            ("UNION", Plan::Union { inputs: vec![*rows(), *rows()], all: false }),
            ("PARTITION BY", window(vec![held()], Vec::new(), WinF::First)),
            ("a window's ORDER BY", window(Vec::new(), vec![key(held())], WinF::First)),
            ("min over a window", window(Vec::new(), Vec::new(), WinF::Agg(WinAgg::Min))),
            ("a WITH query", under(Plan::Distinct { input: rows() })),
            ("a plan under another", Plan::Limit { input: Box::new(Plan::Distinct { input: rows() }), limit: None, offset: 0 }),
        ];
        for (what, plan) in &refused {
            assert!(sound(plan).is_err(), "{what}");
        }
        let taken = [
            ("shown", Plan::Project { input: rows(), exprs: vec![held(), BE::null(Ty::Opaque, DbType::ARRAY)] }),
            ("a document's text", Plan::Project { input: rows(), exprs: vec![BE::new(K::Cast(Box::new(BE::col(1, Ty::Opaque, DbType::JSONB))), Ty::Str)] }),
            ("NULL or not", Plan::Filter { input: rows(), pred: null(held()) }),
            ("counted", agg(AggF::Count, held(), None, false)),
            ("picked by another", agg(AggF::Pick { max: true }, held(), Some(id()), false)),
            ("carried through a join", join(vec![id()], vec![id()], None)),
            ("carried through a sort", Plan::Sort { input: rows(), keys: vec![key(id())] }),
            ("UNION ALL", Plan::Union { inputs: vec![*rows(), *rows()], all: true }),
            ("the row before's", window(Vec::new(), vec![key(id())], WinF::Offset(-1))),
            ("of a WITH query", under(*rows())),
            ("compared as the row executor does", Plan::Filter { input: rows(), pred: cells(held(), held()) }),
            (
                "compared with a constant",
                Plan::Filter { input: rows(), pred: null(cells(held(), BE { k: K::Lit(Scalar::Str(b"{1}".to_vec())), ty: Ty::Opaque, db: DbType::ARRAY })) },
            ),
        ];
        for (what, plan) in &taken {
            assert_eq!(sound(plan), Ok(()), "{what}");
        }
    }
}
