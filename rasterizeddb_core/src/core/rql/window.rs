//! Window functions: `ROW_NUMBER() OVER (PARTITION BY … ORDER BY …)`.
//!
//! A window function is not an aggregate. An aggregate folds many rows into
//! one; a window function keeps every row and adds a column computed from the
//! rows around it. So it runs after the scan and after `WHERE`, over the rows
//! that survived, and before `LIMIT`.
//!
//! # What it is for
//!
//! The shape the application uses is fairness:
//!
//! ```sql
//! SELECT id FROM (
//!     SELECT id, ROW_NUMBER() OVER (PARTITION BY domain_id ORDER BY created_at)
//!            AS domain_rank
//!     FROM task WHERE status = 'pending'
//! ) ranked
//! WHERE ranked.domain_rank <= 4
//! ```
//!
//! Numbering each tenant's rows independently and taking the first few of each
//! is "the first N per tenant", which `ORDER BY … LIMIT` cannot express — that
//! gives the first N overall, and one busy tenant then starves the rest.

use crate::core::db_type::DbType;
use crate::core::pg_types::Interval;
use crate::core::row::row::Row;
use crate::core::row::schema::SchemaField;
use crate::core::rql::aggregate::AggFunc;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WindowFunc {
    /// 1, 2, 3 … within each partition, ties broken arbitrarily but stably.
    RowNumber,
    /// Ties share a number and the next value skips: 1, 1, 3.
    Rank,
    /// Ties share a number and the next value does not skip: 1, 1, 2.
    DenseRank,
    /// `(rank - 1) / (partition rows - 1)`, in `[0, 1]`.
    PercentRank,
    /// The fraction of the partition at or before this row.
    CumeDist,
    /// The value `offset` rows earlier in the partition.
    Lag,
    /// The value `offset` rows later.
    Lead,
    /// `ntile(n)`: which of `n` nearly equal buckets of the partition, in
    /// its order, the row falls in, numbered from 1.
    Ntile,
    /// The first, last or nth value of the frame.
    FirstValue,
    LastValue,
    NthValue,
    /// Aggregates computed over the frame rather than over a group.
    Sum,
    Avg,
    Count,
    Min,
    Max,
    /// `bool_and` and `every`.
    BoolAnd,
    BoolOr,
    /// Any other aggregate over the frame, folded as over a group:
    /// `array_agg`, `json_agg`, `string_agg`, `stddev`, `bit_or`.
    Aggregate(AggFunc),
}

/// The second argument [`super::whole_rows`] writes in `json_agg(t) OVER`,
/// whose rows PostgreSQL puts on lines of their own.
pub(super) const WHOLE_ROWS: &str = "'__rdb_whole_rows'";

impl WindowFunc {
    fn parse(name: &str) -> Option<Self> {
        Some(match name.trim().to_ascii_uppercase().as_str() {
            "ROW_NUMBER" => WindowFunc::RowNumber,
            "RANK" => WindowFunc::Rank,
            "DENSE_RANK" => WindowFunc::DenseRank,
            "PERCENT_RANK" => WindowFunc::PercentRank,
            "CUME_DIST" => WindowFunc::CumeDist,
            "LAG" => WindowFunc::Lag,
            "LEAD" => WindowFunc::Lead,
            "NTILE" => WindowFunc::Ntile,
            "FIRST_VALUE" => WindowFunc::FirstValue,
            "LAST_VALUE" => WindowFunc::LastValue,
            "NTH_VALUE" => WindowFunc::NthValue,
            "SUM" => WindowFunc::Sum,
            "AVG" => WindowFunc::Avg,
            "COUNT" => WindowFunc::Count,
            "MIN" => WindowFunc::Min,
            "MAX" => WindowFunc::Max,
            "BOOL_AND" | "EVERY" => WindowFunc::BoolAnd,
            "BOOL_OR" => WindowFunc::BoolOr,
            other => WindowFunc::Aggregate(AggFunc::parse(other)?),
        })
    }

    /// How many arguments the function takes, as `(minimum, maximum)`.
    fn arity(&self) -> (usize, usize) {
        match self {
            WindowFunc::RowNumber
            | WindowFunc::Rank
            | WindowFunc::DenseRank
            | WindowFunc::PercentRank
            | WindowFunc::CumeDist => (0, 0),
            // `COUNT(*)` takes none and `COUNT(x)` takes one.
            WindowFunc::Count => (0, 1),
            // The third, PostgreSQL's default for a row past the partition.
            WindowFunc::Lag | WindowFunc::Lead => (1, 3),
            WindowFunc::NthValue => (2, 2),
            WindowFunc::Aggregate(AggFunc::StringAgg) => (2, 2),
            // The second says that the values are whole rows ([`WHOLE_ROWS`]).
            WindowFunc::Aggregate(AggFunc::JsonAgg) => (1, 2),
            _ => (1, 1),
        }
    }

    /// The aggregate that is folded over the frame, for those that are.
    fn folded(&self) -> Option<AggFunc> {
        match self {
            WindowFunc::Sum => Some(AggFunc::Sum),
            WindowFunc::Avg => Some(AggFunc::Avg),
            WindowFunc::Aggregate(func) => Some(*func),
            _ => None,
        }
    }

    /// Whether the frame decides which rows the function sees.
    ///
    /// The functions whose value says how far into its partition a row is, so
    /// that a limit on it is a limit on the partition.
    fn ranks(&self) -> bool {
        matches!(self, WindowFunc::RowNumber | WindowFunc::Rank | WindowFunc::DenseRank)
    }

    /// Whether the least value of the frame is the answer, not the greatest:
    /// `bool_and` is false where any value is.
    fn takes_least(&self) -> bool {
        matches!(self, WindowFunc::Min | WindowFunc::BoolAnd)
    }

    /// The ranking functions and `LAG`/`LEAD` address the partition directly
    /// and ignore any frame, exactly as PostgreSQL does — which is why a frame
    /// written alongside one of them is accepted rather than refused.
    fn honours_frame(&self) -> bool {
        !matches!(
            self,
            WindowFunc::RowNumber
                | WindowFunc::Rank
                | WindowFunc::DenseRank
                | WindowFunc::PercentRank
                | WindowFunc::CumeDist
                | WindowFunc::Lag
                | WindowFunc::Lead
                | WindowFunc::Ntile
        )
    }
}

/// Where a frame begins or ends, relative to the current row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FrameBound {
    UnboundedPreceding,
    Preceding(u64),
    CurrentRow,
    Following(u64),
    /// `INTERVAL '7 days' PRECEDING`, of a `RANGE` over dates, timestamps,
    /// times or intervals.
    PrecedingBy(Interval),
    FollowingBy(Interval),
    /// `1.5 PRECEDING`, of a `RANGE` over a `numeric` or a float.
    PrecedingPart(Part),
    FollowingPart(Part),
    UnboundedFollowing,
}

/// A frame's offset that is no whole number.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Part {
    /// A `numeric`: units of `10^-scale`.
    Exact { units: i128, scale: u32 },
    /// The bits of a `float8`.
    Float(u64),
}

impl Part {
    fn as_f64(self) -> f64 {
        match self {
            // (Through its text, which rounds once.)
            Part::Exact { units, scale } => format!("{units}e-{scale}").parse().unwrap_or(f64::NAN),
            Part::Float(bits) => f64::from_bits(bits),
        }
    }

    /// The rows it counts in a `ROWS` or `GROUPS` frame, whose offset is a
    /// `bigint`: a numeric's half goes up, a float's to the even one.
    fn rows(self) -> Result<u64, String> {
        let n = match self {
            Part::Exact { units, scale } => {
                let one = 10i128.checked_pow(scale).unwrap_or(i128::MAX);
                units / one + i128::from(units % one >= one - units % one)
            }
            Part::Float(bits) => f64::from_bits(bits).round_ties_even() as i128,
        };
        i64::try_from(n).map(|n| n as u64).map_err(|_| "bigint out of range".to_string())
    }
}

impl FrameBound {
    fn is_number(&self) -> bool {
        matches!(self, FrameBound::Preceding(_) | FrameBound::Following(_)) || self.part().is_some()
    }

    fn part(&self) -> Option<Part> {
        match self {
            FrameBound::PrecedingPart(part) | FrameBound::FollowingPart(part) => Some(*part),
            _ => None,
        }
    }

    /// The digits after its point.
    fn scale(&self) -> u32 {
        match self.part() {
            Some(Part::Exact { scale, .. }) => scale,
            _ => 0,
        }
    }

    /// The bound as `ROWS` and `GROUPS` read it.
    fn in_rows(self) -> Result<FrameBound, String> {
        Ok(match self {
            FrameBound::PrecedingPart(part) => FrameBound::Preceding(part.rows()?),
            FrameBound::FollowingPart(part) => FrameBound::Following(part.rows()?),
            whole => whole,
        })
    }

    /// The type of its offset, as PostgreSQL names it.
    fn offset_type(&self) -> &'static str {
        match self {
            FrameBound::PrecedingBy(_) | FrameBound::FollowingBy(_) => "interval",
            FrameBound::PrecedingPart(Part::Exact { .. }) | FrameBound::FollowingPart(Part::Exact { .. }) => "numeric",
            FrameBound::PrecedingPart(Part::Float(_)) | FrameBound::FollowingPart(Part::Float(_)) => "double precision",
            FrameBound::Preceding(n) | FrameBound::Following(n) if i32::try_from(*n).is_err() => "bigint",
            _ => "integer",
        }
    }

    fn is_interval(&self) -> bool {
        matches!(self, FrameBound::PrecedingBy(_) | FrameBound::FollowingBy(_))
    }

    /// Whether it is a distance from the current row.
    fn is_offset(&self) -> bool {
        self.is_number() || self.is_interval()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FrameMode {
    /// Counts rows.
    Rows,
    /// Peers move together, and an offset is a distance in the `ORDER BY`
    /// key's own value (`RANGE BETWEEN 5 PRECEDING AND 5 FOLLOWING`).
    Range,
    /// Counts *peer groups* — rows equal on the `ORDER BY` key.
    Groups,
}

/// The frame's `EXCLUDE` clause: rows it takes back out of the frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Exclude {
    NoOthers,
    CurrentRow,
    /// The current row and its peers.
    Group,
    /// The current row's peers, the row itself kept.
    Ties,
}

/// Which rows around the current one the function sees.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Frame {
    pub mode: FrameMode,
    pub start: FrameBound,
    pub end: FrameBound,
    pub exclude: Exclude,
}

impl Frame {
    /// The frame a window with no explicit clause gets.
    ///
    /// With an `ORDER BY` it is everything up to and including the current
    /// row's *peers*; without one it is the whole partition. Getting this
    /// wrong is not cosmetic — a running total and a partition total are
    /// different numbers, and both are spelled `SUM(x) OVER (…)`.
    fn default_for(has_order_by: bool) -> Frame {
        if has_order_by {
            Frame {
                mode: FrameMode::Range,
                start: FrameBound::UnboundedPreceding,
                end: FrameBound::CurrentRow,
                exclude: Exclude::NoOthers,
            }
        } else {
            Frame {
                mode: FrameMode::Range,
                start: FrameBound::UnboundedPreceding,
                end: FrameBound::UnboundedFollowing,
                exclude: Exclude::NoOthers,
            }
        }
    }
}

/// One window function in a select list, resolved against the schema.
#[derive(Debug, Clone)]
pub struct WindowSpec {
    pub func: WindowFunc,
    /// The column the function reads — `AVG(subtotal)`, `LAG(created_at)`.
    /// `None` for the ranking functions and `COUNT(*)`.
    pub argument: Option<SchemaField>,
    /// The second argument of `LAG`, `LEAD` and `NTH_VALUE`, and the bucket
    /// count of `NTILE`.
    pub offset: i64,
    /// The same as an expression, when it is not a constant (`lag(k, n)`,
    /// `ntile(b)`), with the schema it reads: computed for each row, or for
    /// `NTILE` on its partition's first one.
    pub offset_expr: Option<(crate::core::rql::expr::Expr, Vec<SchemaField>)>,
    /// The third argument of `LAG` and `LEAD`, encoded as the argument's
    /// type: the value for a row whose offset falls outside the partition.
    pub default: Option<Vec<u8>>,
    /// The same as an expression over the current row, when it is not a
    /// constant (`lag(k, 1, j)`).
    pub default_expr: Option<(crate::core::rql::expr::Expr, Vec<SchemaField>)>,
    /// Rows are numbered independently within each distinct value of these.
    pub partition_by: Vec<SchemaField>,
    /// The order rows are numbered in, each with its own direction and where
    /// its NULLs go: `(column, descending, nulls_first)`. NULLs sort as larger
    /// than every value unless `NULLS FIRST`/`LAST` says otherwise, so last
    /// for `ASC` and first for `DESC`, as in PostgreSQL.
    pub order_by: Vec<(SchemaField, bool, bool)>,
    pub frame: Frame,
    /// Set when the statement reads only the rows this ranking function
    /// gives this number or a smaller one ([`first_rows`]): the others may
    /// be answered NULL, and dropped.
    pub first: Option<i64>,
    /// `FILTER (WHERE …)` of an aggregate window call: the rows it rejects
    /// are left out of every frame, with the schema it was read against.
    pub filter: Option<(crate::core::rql::expr::Cond, Vec<SchemaField>)>,
    /// What `string_agg` writes between its values; `None` for a NULL.
    pub delimiter: Option<String>,
    /// The values `json_agg` collects are whole rows ([`WHOLE_ROWS`]).
    pub whole_rows: bool,
    /// What `min` and `max` of a text compare by, when it is not its bytes.
    pub collation: Option<crate::core::rql::collation::Strength>,
    pub label: String,
    /// An expression around the window call — `revenue - LAG(revenue) OVER
    /// (…)`, `ROW_NUMBER() OVER () + 100` — evaluated per row once the
    /// window's value is known ([`assign_output`]).
    pub around: Option<Box<WindowAround>>,
}

/// The expression a window call sits inside, with the call replaced by a
/// synthetic column ([`WINDOW_VALUE_COLUMN`]) that holds its value.
#[derive(Debug, Clone)]
pub struct WindowAround {
    pub expr: crate::core::rql::expr::Expr,
    /// The window's value as a column: its type and the scale its bytes
    /// are at, under a write order no table column has.
    pub slot: SchemaField,
    /// The other window calls of the expression, each with its column:
    /// `ROW_NUMBER() OVER (…) - RANK() OVER (…)`.
    pub more: Vec<(WindowSpec, SchemaField)>,
    /// The table's columns and every slot, which the expression is read
    /// against.
    pub schema: Vec<SchemaField>,
}

/// The name the window's value goes by inside the expression around it. A
/// schema cannot hold a name with this prefix, as with the aggregates'
/// `__agg_`.
pub(crate) const WINDOW_VALUE_COLUMN: &str = "__win_0";

/// The write order of [`WINDOW_VALUE_COLUMN`]: past any real column's, and
/// inside a column id's 32 bits (`row::schema_id_of`). The expression's
/// further window calls take the ones below it.
const WINDOW_VALUE_WRITE_ORDER: u64 = u32::MAX as u64 - 1;

impl WindowSpec {
    /// Every column the window reads, so the scan fetches them.
    pub fn columns(&self) -> Vec<SchemaField> {
        let mut out = self.partition_by.clone();
        for (field, _, _) in &self.order_by {
            if !out.iter().any(|f| f.name == field.name) {
                out.push(field.clone());
            }
        }
        if let Some(argument) = &self.argument {
            if !out.iter().any(|f| f.name == argument.name) {
                out.push(argument.clone());
            }
        }
        // What `FILTER (WHERE …)` reads, with the NULL companions: left
        // unfetched, `count(*) FILTER (WHERE v > 6) OVER ()` read no `v` and
        // counted nothing.
        if let Some((cond, schema)) = &self.filter {
            for field in crate::core::rql::expr::cond_columns(cond) {
                let flag = crate::core::rql::nullable::flag_field(&field.name, schema).cloned();
                for f in flag.into_iter().chain(std::iter::once(field)) {
                    if !out.iter().any(|o| o.name == f.name) {
                        out.push(f);
                    }
                }
            }
        }
        for (expr, schema) in self.offset_expr.iter().chain(&self.default_expr) {
            for field in crate::core::rql::expr::columns_of(expr) {
                let flag = crate::core::rql::nullable::flag_field(&field.name, schema).cloned();
                for f in flag.into_iter().chain(std::iter::once(field)) {
                    if !out.iter().any(|o| o.name == f.name) {
                        out.push(f);
                    }
                }
            }
        }
        // What the expression around the call reads, with the NULL
        // companions: without one a NULL reads back as the type's zero.
        if let Some(around) = &self.around {
            for (spec, _) in &around.more {
                for field in spec.columns() {
                    if !out.iter().any(|o| o.name == field.name) {
                        out.push(field);
                    }
                }
            }
            for field in crate::core::rql::expr::columns_of(&around.expr) {
                if field.name.starts_with("__win_") {
                    continue;
                }
                let flag = crate::core::rql::nullable::flag_field(&field.name, &around.schema).cloned();
                for f in flag.into_iter().chain(std::iter::once(field)) {
                    if !out.iter().any(|o| o.name == f.name) {
                        out.push(f);
                    }
                }
            }
        }
        out
    }

    /// The offset, bucket count or place the call takes on `row`: `None` for
    /// a NULL.
    fn offset_on(&self, row: &Row) -> Result<Option<i64>, String> {
        use crate::core::rql::expr::{cast, eval, Value};
        let Some((expr, schema)) = &self.offset_expr else { return Ok(Some(self.offset)) };
        match cast(eval(expr, row, schema)?, &DbType::I64)? {
            Value::Null => Ok(None),
            Value::Data { bytes, .. } => <[u8; 8]>::try_from(bytes.as_slice())
                .map(|b| Some(i64::from_le_bytes(b)))
                .map_err(|_| "a window function's offset could not be read".to_string()),
        }
    }

    /// The value of `LAG` and `LEAD` on `row` when the offset leaves the
    /// partition.
    fn default_on(&self, row: &Row) -> Result<WindowValue, String> {
        use crate::core::rql::expr::{cast, eval, Value};
        let (Some((expr, schema)), Some(field)) = (&self.default_expr, &self.argument) else {
            return Ok(self.default.clone());
        };
        Ok(match cast(eval(expr, row, schema)?, &field.db_type)? {
            Value::Null => None,
            Value::Data { bytes, .. } => Some(bytes),
        })
    }

    /// The type of the column this item outputs: the expression's around a
    /// call, else the window value's.
    pub fn result_type(&self) -> DbType {
        match &self.around {
            Some(around) => crate::core::rql::expr::static_type(&around.expr),
            None => self.value_type(),
        }
    }

    /// The scale a NUMERIC output is sent at: the expression's display scale
    /// around a call (as a row expression's slot rounds to it), else the
    /// window value's own ([`Self::decimal_output_scale`]).
    pub fn output_scale(&self) -> u32 {
        match &self.around {
            Some(around) => crate::core::rql::expr::display_scale(&around.expr)
                .unwrap_or(crate::core::value_codec::DECIMAL_SCALE),
            None => self.decimal_output_scale(),
        }
    }

    /// Whether the item is a `timestamp` (without time zone): the expression
    /// around the call, or the column a value function gives back.
    pub fn yields_timestamp(&self) -> bool {
        match &self.around {
            Some(around) => crate::core::rql::expr::yields_timestamp(&around.expr),
            None => {
                self.value_type() == DbType::DATETIME
                    && self.argument.as_ref().is_some_and(|f| f.literal_type() == DbType::TIMESTAMP)
            }
        }
    }

    /// The element type's code of the typed array the item is, if it is one.
    pub fn array_element(&self) -> Option<u8> {
        match &self.around {
            Some(around) => crate::core::rql::expr::typed_array_element(&around.expr),
            None if self.func == WindowFunc::Aggregate(AggFunc::ArrayAgg) => {
                match crate::core::rql::aggregate::collected_array_type(self.argument.as_ref(), None) {
                    DbType::ARRAYOF(code) => Some(code),
                    _ => None,
                }
            }
            None => match self.argument.as_ref()?.declared_type() {
                DbType::ARRAYOF(code) if self.value_type() == DbType::ARRAY => Some(code),
                _ => None,
            },
        }
    }

    /// The type of the window function's own value.
    pub fn value_type(&self) -> DbType {
        let arg = self.argument.as_ref().map(|f| f.db_type.clone());
        match self.func {
            WindowFunc::RowNumber
            | WindowFunc::Rank
            | WindowFunc::DenseRank
            | WindowFunc::Count => DbType::I64,
            WindowFunc::PercentRank | WindowFunc::CumeDist => DbType::F64,
            WindowFunc::Ntile => DbType::I32,
            // A value function returns whatever it was given.
            WindowFunc::Lag
            | WindowFunc::Lead
            | WindowFunc::FirstValue
            | WindowFunc::LastValue
            | WindowFunc::NthValue
            | WindowFunc::Min
            | WindowFunc::Max => arg.unwrap_or(DbType::I64),
            WindowFunc::BoolAnd | WindowFunc::BoolOr => DbType::BOOL,
            // The grouped aggregates' own rule, so `SUM(x)` and
            // `SUM(x) OVER ()` describe the same type to a client — they are
            // folded by the same accumulator (`fold`).
            WindowFunc::Sum => AggFunc::Sum.result_type(arg.as_ref()),
            WindowFunc::Avg => AggFunc::Avg.result_type(arg.as_ref()),
            WindowFunc::Aggregate(func) => func.result_type(arg.as_ref()),
        }
    }

    /// The scale a `DECIMAL` result is stored at, which pgwire's
    /// `select_scales` must render it at.
    ///
    /// The grouped aggregate's rule, [`AggFunc::decimal_output_scale`]: a value
    /// read out of the column, and a `SUM`, `MIN` or `MAX` of its raw integers,
    /// stay at the column's declared scale; `AVG` divides at the engine scale,
    /// or the column's when wider. A non-decimal result has no scale and
    /// reports the engine's.
    pub fn decimal_output_scale(&self) -> u32 {
        let arg = self.argument.as_ref();
        match self.func {
            WindowFunc::Avg => AggFunc::Avg.decimal_output_scale(arg),
            WindowFunc::Aggregate(func) => func.decimal_output_scale(arg),
            WindowFunc::Sum
            | WindowFunc::Min
            | WindowFunc::Max
            | WindowFunc::Lag
            | WindowFunc::Lead
            | WindowFunc::FirstValue
            | WindowFunc::LastValue
            | WindowFunc::NthValue => AggFunc::Sum.decimal_output_scale(arg),
            _ => crate::core::value_codec::DECIMAL_SCALE,
        }
    }
}

/// Parses `<func>(args) OVER (…)`, or `None` when the item is not a window call.
///
/// The `OVER` is what distinguishes a window call from an aggregate: `AVG(x)`
/// folds a group and `AVG(x) OVER (…)` keeps every row. This has to run
/// **before** the aggregate rewriter, which would otherwise replace the call
/// with a synthetic column and leave `__agg_0 OVER (…)` behind — neither a
/// column nor a value.
pub fn parse(item: &str, schema: &[SchemaField]) -> Option<Result<WindowSpec, String>> {
    let (expr, alias) = split_alias(item);

    let open = expr.find('(')?;
    let name = expr[..open].trim();
    let func = WindowFunc::parse(name)?;

    let close = match matching_paren(expr, open) {
        Some(c) => c,
        None => return Some(Err(format!("unterminated call in '{}'", item))),
    };

    // `FILTER (WHERE …)` between the call and its OVER clause.
    let (filter_text, rest) = match filter_end(expr, close + 1) {
        Some(end) => {
            let clause = expr[close + 1..end].trim();
            let inner = clause["FILTER".len()..].trim_start();
            let inner = inner[1..inner.len() - 1].trim();
            let Some(condition) = inner.get(..5).filter(|w| w.eq_ignore_ascii_case("WHERE")).map(|_| inner[5..].trim()) else {
                return Some(Err(format!("syntax error in FILTER clause '{clause}'")));
            };
            (Some(condition.to_string()), expr[end..].trim())
        }
        None => (None, expr[close + 1..].trim()),
    };
    if filter_text.is_some()
        && !matches!(
            func,
            WindowFunc::Sum
                | WindowFunc::Avg
                | WindowFunc::Count
                | WindowFunc::Min
                | WindowFunc::Max
                | WindowFunc::BoolAnd
                | WindowFunc::BoolOr
                | WindowFunc::Aggregate(_)
        )
    {
        if starts_with_word(rest, "OVER") {
            return Some(Err("FILTER is not implemented for non-aggregate window functions".to_string()));
        }
    }
    let filter = match &filter_text {
        Some(text) if starts_with_word(rest, "OVER") => match crate::core::rql::expr::parse_cond(text, schema) {
            Ok(cond) => Some((cond, schema.to_vec())),
            Err(e) => return Some(Err(e)),
        },
        _ => None,
    };
    if !starts_with_word(rest, "OVER") {
        // Not a window call at all — a plain `AVG(x)` is an aggregate, and
        // saying so is the aggregate path's job, not this one's. Only the
        // functions that exist *solely* as window functions report the missing
        // clause themselves.
        return match func {
            WindowFunc::Sum
            | WindowFunc::Avg
            | WindowFunc::Count
            | WindowFunc::Min
            | WindowFunc::Max
            | WindowFunc::BoolAnd
            | WindowFunc::BoolOr
            | WindowFunc::Aggregate(_) => None,
            _ => Some(Err(format!(
                "42809: window function {} requires an OVER clause",
                name.to_ascii_lowercase()
            ))),
        };
    }

    match wider_defaults(expr, schema) {
        Ok(None) => {}
        Ok(Some(text)) => {
            let label = alias.unwrap_or_else(|| name.to_ascii_lowercase());
            return parse_around(&text, Some(label.clone()), schema).or_else(|| {
                // (A NULL default, left out: still one call.)
                parse(&text, schema).map(|read| read.map(|spec| WindowSpec { label, ..spec }))
            });
        }
        Err(e) => return Some(Err(e)),
    }

    let args_text = expr[open + 1..close].trim();
    if starts_with_word(args_text, "DISTINCT") {
        return Some(Err("DISTINCT is not implemented for window functions".to_string()));
    }
    if let WindowFunc::Aggregate(of @ (AggFunc::PercentileCont | AggFunc::PercentileDisc | AggFunc::Mode)) = func {
        return Some(Err(format!("OVER is not supported for ordered-set aggregate {}", of.name())));
    }
    if crate::core::rql::join::find_keyword(args_text, "ORDER", 0).is_some() {
        return Some(Err("aggregate ORDER BY is not implemented for window functions".to_string()));
    }
    let arguments: Vec<&str> = if args_text.is_empty() {
        Vec::new()
    } else {
        split_arguments(args_text)
    };
    let (min_args, max_args) = func.arity();
    // `COUNT(*)` is the no-argument form spelled with a star.
    let arguments: Vec<&str> = if arguments.len() == 1 && arguments[0] == "*" {
        Vec::new()
    } else {
        arguments
    };
    if arguments.len() < min_args || arguments.len() > max_args {
        return Some(Err(format!(
            "{}() takes {} argument(s), not {}",
            name.to_ascii_uppercase(),
            if min_args == max_args {
                min_args.to_string()
            } else {
                format!("{} to {}", min_args, max_args)
            },
            arguments.len()
        )));
    }

    // `NTILE(n)` reads no column; its argument is the bucket count.
    if func == WindowFunc::Ntile {
        let (n, by_row) = match arguments[0].trim().parse::<i64>() {
            Ok(n) if n > 0 => (n, None),
            Ok(_) => return Some(Err("22014: argument of ntile must be greater than zero".to_string())),
            Err(_) => match offset_expression(name, None, arguments[0], schema) {
                Ok(expr) => (1, Some((expr, schema.to_vec()))),
                Err(e) => return Some(Err(e)),
            },
        };
        let after_over = rest["OVER".len()..].trim_start();
        let (Some(open), Some(close)) = (after_over.find('('), after_over.rfind(')')) else {
            return Some(Err(format!("OVER needs a window definition in '{}'", item)));
        };
        return Some(build(func, None, n, None, after_over[open + 1..close].trim(), alias, name, schema).map(|mut spec| {
            spec.offset_expr = by_row;
            spec
        }));
    }
    let argument = match arguments.first() {
        None => None,
        Some(text) => match resolve_column(text, schema) {
            Ok(field) => Some(field),
            Err(e) => return Some(Err(e)),
        },
    };
    // The aggregates' argument rule, as their grouped forms have it:
    // `min(j) OVER ()` over a document answered one, picked by its bytes.
    let as_aggregate = match func {
        WindowFunc::Sum => Some(AggFunc::Sum),
        WindowFunc::Avg => Some(AggFunc::Avg),
        WindowFunc::Min => Some(AggFunc::Min),
        WindowFunc::Max => Some(AggFunc::Max),
        // By its name: `every` is refused as `every`.
        WindowFunc::BoolAnd | WindowFunc::BoolOr => AggFunc::parse(name),
        WindowFunc::Aggregate(of) => Some(of),
        _ => None,
    };
    if let Some(aggregate) = as_aggregate {
        if let Err(e) = aggregate.check_argument(argument.as_ref()) {
            return Some(Err(e));
        }
    }
    // `string_agg`'s delimiter, a constant, or that rows are collected.
    let mut whole_rows = false;
    let mut delimiter = None;
    if let WindowFunc::Aggregate(of) = func {
        let second = arguments.get(1).copied();
        if of == AggFunc::JsonAgg && second == Some(WHOLE_ROWS) {
            whole_rows = true;
        } else {
            let mut no_key = |_: &str| Err("aggregate ORDER BY is not implemented for window functions".to_string());
            match crate::core::rql::aggregate::build_call(of, arguments[0], second, None, false, &mut no_key) {
                Ok(call) => delimiter = call.and_then(|c| c.delimiter),
                Err(e) => return Some(Err(e)),
            }
        }
    }
    let (offset, offset_expr) = match arguments.get(1).filter(|_| func.folded().is_none()) {
        // `LAG(x)` and `LEAD(x)` default to one row.
        None => (1, None),
        Some(text) => match text.trim().parse::<i64>() {
            Ok(n) => (n, None),
            Err(_) => match offset_expression(name, argument.as_ref(), text, schema) {
                Ok(expr) => (1, Some((expr, schema.to_vec()))),
                Err(e) => return Some(Err(e)),
            },
        },
    };

    let after_over = rest["OVER".len()..].trim_start();
    let Some(window_open) = after_over.find('(') else {
        return Some(Err(format!("OVER needs a window definition in '{}'", item)));
    };
    let Some(window_close) = matching_paren(after_over, window_open) else {
        return Some(Err(format!("unterminated OVER clause in '{}'", item)));
    };
    if !after_over[window_close + 1..].trim().is_empty() {
        return Some(Err(format!(
            "'{}' is not part of a window definition",
            after_over[window_close + 1..].trim()
        )));
    }

    // A literal of the argument's type: [`wider_defaults`] wrote the others,
    // and those of a NUMERIC, whose cells are at its column's scale.
    let mut default_expr = None;
    let default = match (arguments.get(2), &argument) {
        (None, _) | (_, None) => None,
        (Some(text), Some(field)) => {
            if field.db_type == DbType::DECIMAL {
                return Some(Err(format!("a default for {}() over a numeric is not supported yet", name.to_ascii_uppercase())));
            }
            let value = crate::core::rql::expr::parse(text, schema).and_then(|e| match e {
                // The two have one type in PostgreSQL, the wider: `lag(k, 1,
                // 2.5)` is numeric. Cast to the column's, 2.5 was 3.
                crate::core::rql::expr::Expr::Literal { db_type: DbType::DECIMAL | DbType::F32 | DbType::F64, .. }
                    if matches!(field.db_type, DbType::I16 | DbType::I32 | DbType::I64) =>
                {
                    Err(format!(
                        "a default for {}() of another type than its first argument is not supported yet",
                        name.to_ascii_uppercase()
                    ))
                }
                crate::core::rql::expr::Expr::Literal { bytes, db_type } => {
                    crate::core::rql::expr::cast(crate::core::rql::expr::Value::Data { bytes, db_type }, &field.db_type)
                }
                crate::core::rql::expr::Expr::Null => Ok(crate::core::rql::expr::Value::Null),
                expr => {
                    let ty = crate::core::rql::expr::static_type(&expr);
                    let same = ty == field.db_type
                        || matches!(
                            (&ty, &field.db_type),
                            (DbType::I16, DbType::I32 | DbType::I64) | (DbType::I32, DbType::I64)
                        );
                    if !same || crate::core::rql::expr::yields_timestamp(&expr) != (field.literal_type() == DbType::TIMESTAMP) {
                        return Err(format!(
                            "a default for {}() of another type than its first argument is not supported yet",
                            name.to_ascii_uppercase()
                        ));
                    }
                    default_expr = Some((expr, schema.to_vec()));
                    Ok(crate::core::rql::expr::Value::Null)
                }
            });
            match value {
                Ok(crate::core::rql::expr::Value::Data { bytes, .. }) => Some(bytes),
                Ok(crate::core::rql::expr::Value::Null) => None,
                Err(e) => return Some(Err(e)),
            }
        }
    };

    let collation = argument.as_ref().filter(|_| matches!(func, WindowFunc::Min | WindowFunc::Max)).and_then(|field| {
        Some(crate::core::rql::collation::order_of(&field.name, schema)).filter(|strength| !strength.is_binary())
    });
    let body = after_over[window_open + 1..window_close].trim();
    Some(build(func, argument, offset, default, body, alias, name, schema).map(|mut spec| {
        spec.filter = filter;
        spec.offset_expr = offset_expr;
        spec.default_expr = default_expr;
        spec.delimiter = delimiter;
        spec.whole_rows = whole_rows;
        spec.collation = collation;
        spec
    }))
}

/// `expr` with each `lag` and `lead` whose default is of a wider type than
/// its first argument written as the choice it is: the two have one type in
/// PostgreSQL, the wider, and a window's values are stored as the argument's.
fn wider_defaults(expr: &str, schema: &[SchemaField]) -> Result<Option<String>, String> {
    use crate::core::rql::expr::{parse as read, static_type, yields_timestamp, Expr};
    let mut out = String::new();
    let mut cursor = 0usize;
    for (start, end) in window_calls(expr) {
        let call = &expr[start..end];
        let Some(open) = call.find('(') else { continue };
        let name = call[..open].trim();
        let lags = name.eq_ignore_ascii_case("lag");
        if !lags && !name.eq_ignore_ascii_case("lead") {
            continue;
        }
        let Some(close) = matching_paren(call, open) else { continue };
        let arguments = split_arguments(&call[open + 1..close]);
        let after = call[close + 1..].trim_start();
        let &[value, n, default] = arguments.as_slice() else { continue };
        if !starts_with_word(after, "OVER") {
            continue;
        }
        let Some(window) = after["OVER".len()..].trim().strip_prefix('(').and_then(|w| w.strip_suffix(')')) else { continue };
        let window = window.trim();
        // (An argument or a default that is not read is refused by `parse`.)
        let (Ok(field), Ok(parsed)) = (resolve_column(value, schema), read(default, schema)) else { continue };
        let quoted = default.starts_with('\'')
            && crate::core::sql_scan::skip_quoted(default.as_bytes(), 0) == Some(default.len());
        let own = field.literal_type();
        let given = match static_type(&parsed) {
            DbType::DATETIME if yields_timestamp(&parsed) => DbType::TIMESTAMP,
            ty => ty,
        };
        if matches!(parsed, Expr::Null) {
            // (It is what a call without one gives.)
            if own == DbType::DECIMAL {
                out.push_str(&expr[cursor..start]);
                out.push_str(&format!("{name}({value}, {n}) OVER ({window})"));
                cursor = end;
            }
            continue;
        }
        let literal = matches!(parsed, Expr::Literal { .. });
        let (taken, other) = match (kind_and_rank(&own), kind_and_rank(&given)) {
            (Some((kind, _)), _) if quoted && kind != Kind::Number => continue,
            _ if quoted && own != DbType::DECIMAL => continue,
            _ if quoted => (String::new(), format!("CAST({default} AS numeric)")),
            (Some((kind, _)), Some((of, _))) if kind != of => {
                let shown = crate::core::value_codec::pg_input_type_name;
                let offset = read(n, schema).map_or(DbType::I32, |e| static_type(&e));
                return Err(format!(
                    "function {}({}, {}, {}) does not exist",
                    name.to_ascii_lowercase(),
                    shown(&own),
                    shown(&offset),
                    shown(&given)
                ));
            }
            (Some((Kind::Number, rank)), Some((_, of))) => {
                let kept = own != DbType::DECIMAL && (rank == of || rank > of && (literal || rank <= 3));
                if kept {
                    continue;
                }
                (String::new(), format!("({default})"))
            }
            (Some((Kind::Moment, rank)), Some((_, of))) if rank != of => {
                let ty = if rank.max(of) == 3 { "timestamp with time zone" } else { "timestamp" };
                (ty.to_string(), format!("CAST({default} AS {ty})"))
            }
            _ => continue,
        };
        let value = format!("{name}({value}, {n}) OVER ({window})");
        let value = if taken.is_empty() { value } else { format!("CAST({value} AS {taken})") };
        // Whether the row that far away is one of the partition's.
        let upper = window.to_ascii_uppercase();
        let ends = ["ORDER BY", "ROWS", "RANGE", "GROUPS"].iter().filter_map(|word| find_word(&upper, word)).min();
        let partition = window[..ends.unwrap_or(window.len())].trim();
        let there = match n.parse::<i64>() {
            Ok(n) if lags && n >= 0 => format!("row_number() OVER ({window}) > {n}"),
            _ => format!(
                "row_number() OVER ({window}) {} ({n}) BETWEEN 1 AND count(*) OVER ({partition})",
                if lags { '-' } else { '+' }
            ),
        };
        let unknown = if n.parse::<i64>().is_ok() { String::new() } else { format!("WHEN ({n}) IS NULL THEN NULL ") };
        out.push_str(&expr[cursor..start]);
        // (Alone it is the whole item; elsewhere the parentheses keep it one.)
        let whole = start == 0 && end == expr.len();
        out.push_str(if whole { "" } else { "(" });
        out.push_str(&format!("CASE {unknown}WHEN {there} THEN {value} ELSE {other} END"));
        out.push_str(if whole { "" } else { ")" });
        cursor = end;
    }
    if cursor == 0 {
        return Ok(None);
    }
    out.push_str(&expr[cursor..]);
    Ok(Some(out))
}

/// The types among which `lag` and `lead` find one for a value and its
/// default.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Number,
    Moment,
    Text,
    Truth,
}

/// The kind of `ty`, and how wide it is among its own; `None` for a type
/// whose defaults are left to the cast.
fn kind_and_rank(ty: &DbType) -> Option<(Kind, u8)> {
    Some(match ty {
        DbType::I16 => (Kind::Number, 1),
        DbType::I32 => (Kind::Number, 2),
        DbType::I64 => (Kind::Number, 3),
        DbType::DECIMAL => (Kind::Number, 4),
        DbType::F32 => (Kind::Number, 5),
        DbType::F64 => (Kind::Number, 6),
        DbType::DATE => (Kind::Moment, 1),
        DbType::TIMESTAMP => (Kind::Moment, 2),
        DbType::DATETIME => (Kind::Moment, 3),
        DbType::STRING => (Kind::Text, 1),
        DbType::BOOL => (Kind::Truth, 1),
        _ => return None,
    })
}

/// The offset of `LAG`/`LEAD`, the place of `NTH_VALUE` or the bucket count
/// of `NTILE` that is not a constant, `text`: an `integer` as in PostgreSQL,
/// which has no such function over another type.
fn offset_expression(
    name: &str,
    argument: Option<&SchemaField>,
    text: &str,
    schema: &[SchemaField],
) -> Result<crate::core::rql::expr::Expr, String> {
    use crate::core::rql::expr::{parse, static_type, Expr};
    let expr = parse(text, schema)?;
    let ty = static_type(&expr);
    if matches!(expr, Expr::Null) || matches!(ty, DbType::I16 | DbType::I32) {
        return Ok(expr);
    }
    let shown = crate::core::value_codec::pg_input_type_name;
    Err(match argument {
        Some(field) => format!(
            "function {}({}, {}) does not exist",
            name.to_ascii_lowercase(),
            shown(&field.literal_type()),
            shown(&ty)
        ),
        None => format!("function {}({}) does not exist", name.to_ascii_lowercase(), shown(&ty)),
    })
}

/// Where a `FILTER (…)` clause starting at `from` (after whitespace) ends,
/// past its closing parenthesis; `None` when none starts there.
fn filter_end(expr: &str, from: usize) -> Option<usize> {
    let at = from + (expr[from..].len() - expr[from..].trim_start().len());
    if !starts_with_word(&expr[at..], "FILTER") {
        return None;
    }
    let after = at + "FILTER".len();
    let open = after + (expr[after..].len() - expr[after..].trim_start().len());
    if !expr[open..].starts_with('(') {
        return None;
    }
    matching_paren(expr, open).map(|close| close + 1)
}

/// Splits a call's arguments on commas outside parentheses and quotes.
fn split_arguments(text: &str) -> Vec<&str> {
    crate::core::sql_scan::split_top_level(text, b',').into_iter().map(str::trim).collect()
}

fn resolve_column(text: &str, schema: &[SchemaField]) -> Result<SchemaField, String> {
    let bare = crate::core::rql::lexer_query::column_name(text);
    schema
        .iter()
        .find(|f| f.name.eq_ignore_ascii_case(bare) && !f.is_deleted)
        .cloned()
        .ok_or_else(|| format!("Column '{}' not found in schema", text.trim()))
}

/// Whether `text` begins with `word` as a whole word.
fn starts_with_word(text: &str, word: &str) -> bool {
    let text = text.trim_start();
    if !text.get(..word.len()).is_some_and(|h| h.eq_ignore_ascii_case(word)) {
        return false;
    }
    text.as_bytes()
        .get(word.len())
        .is_none_or(|b| !b.is_ascii_alphanumeric() && *b != b'_')
}

#[allow(clippy::too_many_arguments)]
fn build(
    func: WindowFunc,
    argument: Option<SchemaField>,
    offset: i64,
    default: Option<Vec<u8>>,
    body: &str,
    alias: Option<String>,
    name: &str,
    schema: &[SchemaField],
) -> Result<WindowSpec, String> {
    let upper = body.to_ascii_uppercase();
    let partition_at = find_word(&upper, "PARTITION BY");
    let order_at = find_word(&upper, "ORDER BY");
    let frame_at = find_word(&upper, "ROWS")
        .or_else(|| find_word(&upper, "RANGE"))
        .or_else(|| find_word(&upper, "GROUPS"));

    let resolve = |list: &str| -> Result<Vec<(SchemaField, bool, bool)>, String> {
        let mut out = Vec::new();
        for raw in list.split(',') {
            let term = raw.trim();
            if term.is_empty() {
                continue;
            }
            let words: Vec<&str> = term.split_whitespace().collect();
            let column = words.first().copied().unwrap_or("");
            let mut at = 1;
            let descending = match words.get(at) {
                Some(d) if d.eq_ignore_ascii_case("DESC") => {
                    at += 1;
                    true
                }
                Some(d) if d.eq_ignore_ascii_case("ASC") => {
                    at += 1;
                    false
                }
                _ => false,
            };
            // `NULLS FIRST` / `NULLS LAST`; without one, NULLs are larger
            // than every value: last ascending, first descending.
            let nulls_first = match (words.get(at), words.get(at + 1)) {
                (Some(n), Some(w)) if n.eq_ignore_ascii_case("NULLS") && w.eq_ignore_ascii_case("FIRST") => {
                    at += 2;
                    true
                }
                (Some(n), Some(w)) if n.eq_ignore_ascii_case("NULLS") && w.eq_ignore_ascii_case("LAST") => {
                    at += 2;
                    false
                }
                _ => descending,
            };
            if let Some(other) = words.get(at) {
                return Err(format!("'{}' is not a sort direction", other));
            }
            out.push((resolve_column(column, schema)?, descending, nulls_first));
        }
        Ok(out)
    };

    // The three clauses come in this order, and each ends where the next
    // begins. Cutting them by position rather than by splitting on keywords
    // keeps a column called `range` from ending the ORDER BY list.
    let end_of = |from: usize| -> usize {
        [order_at, frame_at]
            .into_iter()
            .flatten()
            .filter(|at| *at > from)
            .min()
            .unwrap_or(body.len())
    };
    let partition_text = match partition_at {
        Some(p) => &body[p + "PARTITION BY".len()..end_of(p)],
        None => "",
    };
    let order_text = match order_at {
        Some(o) => {
            if partition_at.is_some_and(|p| p > o) {
                return Err("PARTITION BY must come before ORDER BY".to_string());
            }
            &body[o + "ORDER BY".len()..frame_at.filter(|f| *f > o).unwrap_or(body.len())]
        }
        None => "",
    };

    let partition_by: Vec<SchemaField> = resolve(partition_text)?
        .into_iter()
        .map(|(f, _, _)| f)
        .collect();
    let order_by = resolve(order_text)?;
    // `json` has neither an equality nor an order.
    if partition_by.iter().any(|f| f.literal_type() == DbType::JSONTEXT) {
        return Err(crate::core::rql::set_ops::NO_JSON_EQUALITY.to_string());
    }
    if order_by.iter().any(|(f, _, _)| f.literal_type() == DbType::JSONTEXT) {
        return Err(crate::core::rql::set_ops::NO_JSON_ORDER.to_string());
    }

    let first = frame_at.and_then(|at| first_rows(&body[at..])).filter(|_| func.ranks());
    let frame = match frame_at {
        None => Frame::default_for(!order_by.is_empty()),
        Some(_) if first.is_some() => Frame::default_for(!order_by.is_empty()),
        Some(at) => parse_frame(&body[at..], order_by.first().map(|(f, _, _)| &f.db_type)).map_err(|e| {
            let words = frame_words(&body[at..]);
            let reads = |word: &String| schema.iter().any(|f| f.name.eq_ignore_ascii_case(word.rsplit('.').next().unwrap_or(word)));
            match words.first().filter(|_| !e.starts_with("42P20: ") && !e.starts_with("22")) {
                Some(mode) if words[1..].iter().any(reads) => format!("42P10: argument of {mode} must not contain variables"),
                _ => e,
            }
        })?,
    };
    // PostgreSQL's refusals of a frame its ORDER BY cannot carry (42P20).
    if frame.mode == FrameMode::Groups && order_by.is_empty() {
        return Err("GROUPS mode requires an ORDER BY clause".to_string());
    }
    if frame.mode == FrameMode::Range
        && [frame.start, frame.end].iter().any(FrameBound::is_offset)
        && order_by.len() != 1
    {
        return Err("RANGE with offset PRECEDING/FOLLOWING requires exactly one ORDER BY column".to_string());
    }
    for bound in [frame.start, frame.end] {
        // An interval moves a date, a timestamp, a time or another interval, a
        // number any other key.
        let key = order_by.first().map(|(f, _, _)| f).filter(|_| frame.mode == FrameMode::Range);
        if let Some(key) = key.filter(|key| bound.is_offset() && !moved_by(&key.db_type, bound)) {
            let of = key_type_name(key);
            return Err(match offset_family(&key.db_type) {
                None => format!("RANGE with offset PRECEDING/FOLLOWING is not supported for column type {of}"),
                Some(_) => format!(
                    "RANGE with offset PRECEDING/FOLLOWING is not supported for column type {of} and offset type {} \
                     (HINT: Cast the offset value to an appropriate type.)",
                    bound.offset_type()
                ),
            });
        }
        // (`1 day -1 hour`: of a time of day the hour alone moves it.)
        if let FrameBound::PrecedingBy(span) | FrameBound::FollowingBy(span) = bound
            && span.micros < 0
            && key.is_some_and(|f| f.db_type == DbType::TIME)
        {
            return Err("22013: invalid preceding or following size in window function".to_string());
        }
        if bound.is_interval() && frame.mode != FrameMode::Range {
            let mode = if frame.mode == FrameMode::Rows { "ROWS" } else { "GROUPS" };
            return Err(format!("42804: argument of {mode} must be type bigint, not type interval"));
        }
    }

    Ok(WindowSpec {
        func,
        argument,
        offset,
        offset_expr: None,
        default,
        default_expr: None,
        partition_by,
        order_by,
        frame,
        first,
        filter: None,
        delimiter: None,
        whole_rows: false,
        collation: None,
        label: alias.unwrap_or_else(|| name.to_ascii_lowercase()),
        around: None,
    })
}

/// The type of a window's key as PostgreSQL names it.
fn key_type_name(key: &SchemaField) -> String {
    use crate::core::rql::set_ops::type_display;
    match key.db_type {
        DbType::DATETIME if key.without_time_zone => type_display(&DbType::TIMESTAMP),
        ref ty => type_display(ty),
    }
}

/// What moves a key of the type `key` in a `RANGE` frame: whole numbers (1),
/// numbers (2), any number (3) or an interval (4). `None` for a type that
/// nothing moves.
fn offset_family(key: &DbType) -> Option<u8> {
    use DbType::*;
    Some(match key {
        I8 | U8 | I16 | U16 | I32 | U32 | I64 | U64 | I128 => 1,
        DECIMAL => 2,
        F32 | F64 => 3,
        DATE | DATETIME | TIMESTAMP | TIME | INTERVAL => 4,
        _ => return None,
    })
}

fn moved_by(key: &DbType, bound: FrameBound) -> bool {
    match offset_family(key) {
        Some(4) => bound.is_interval(),
        Some(family) => bound.is_number() && match bound.part() {
            None => true,
            Some(Part::Exact { .. }) => family > 1,
            Some(Part::Float(_)) => family > 2,
        },
        None => false,
    }
}

/// Parses an expression around one window call — `revenue - LAG(revenue)
/// OVER (ORDER BY id)`, `SUM(x) OVER (…) * 2` — with `expr` and `alias`
/// already split. `None` when `expr` holds no window call, or is one call
/// whole (which [`parse`] reads).
pub fn parse_around(expr: &str, alias: Option<String>, schema: &[SchemaField]) -> Option<Result<WindowSpec, String>> {
    let calls = window_calls(expr);
    match calls.as_slice() {
        [] => None,
        [(start, end)] if *start == 0 && *end == expr.len() => None,
        _ => match wider_defaults(expr, schema) {
            Ok(None) => Some(around_calls(expr, &calls, alias, schema)),
            Ok(Some(text)) => {
                let alias = alias.unwrap_or_else(|| crate::core::rql::distinct_on::figure_name(expr));
                Some(around_calls(&text, &window_calls(&text), Some(alias), schema))
            }
            Err(e) => Some(Err(e)),
        },
    }
}

/// The column window call number `n` of an expression is read as: its value's
/// type and the scale its bytes are at.
fn window_slot(spec: &WindowSpec, n: usize) -> SchemaField {
    let ty = spec.value_type();
    let name = if n == 0 { WINDOW_VALUE_COLUMN.to_string() } else { format!("__win_{n}") };
    let mut slot = SchemaField::new(name, ty.clone(), ty.get_size(), 0, WINDOW_VALUE_WRITE_ORDER - n as u64, false);
    slot.without_time_zone = spec.yields_timestamp();
    if let Some(code) = spec.array_element() {
        slot.set_text_typmod(crate::core::rql::type_modifier::element_typmod(code, None));
    }
    // A value given back is a `character(n)` or a `varchar` as the column is,
    // the greatest of a `varchar` a text.
    if ty == DbType::STRING
        && let Some(typmod) = spec.argument.as_ref().and_then(|f| f.text_typmod())
    {
        use crate::core::rql::type_modifier::TextTypmod;
        let picked = matches!(spec.func, WindowFunc::Min | WindowFunc::Max);
        let given = matches!(
            spec.func,
            WindowFunc::Lag | WindowFunc::Lead | WindowFunc::FirstValue | WindowFunc::LastValue | WindowFunc::NthValue
        );
        if given || picked && matches!(typmod, TextTypmod::Bpchar(_)) {
            slot.set_text_typmod(Some(typmod));
        }
    }
    if ty == DbType::DECIMAL {
        // The scale the value's bytes are at, so the expression lifts it as
        // it lifts a column. A value function over an unconstrained NUMERIC
        // hands back its cell at the engine's places with no scale of its
        // own: `None` reads it as such a column.
        let unconstrained = spec.argument.as_ref().is_some_and(|a| a.db_type == DbType::DECIMAL && a.scale.is_none());
        // An exact AVG is a numeric whose scale PostgreSQL picks per value
        // (`Acc::pg_avg`), so each cell carries its own, as the aggregate's
        // do (`aggregate_output`). At one fixed scale of sixteen places,
        // `avg(c) OVER ()` printed 21739149.6117391304347826 for PostgreSQL's
        // 21739149.611739130435, and 0.0050000000000000 for its twenty places.
        // A `stddev` or a `variance` is such a numeric too.
        let moments = matches!(spec.func, WindowFunc::Aggregate(of) if of.moments().is_some());
        if moments || spec.func == WindowFunc::Avg && exact_avg(spec) {
            slot.size = crate::core::value_codec::NUMERIC_OWN_SCALE_SIZE;
            slot.scale = None;
            return slot;
        }
        slot.scale = if unconstrained && spec.func != WindowFunc::Avg {
            None
        } else {
            Some(spec.decimal_output_scale())
        };
    }
    slot
}

fn around_calls(
    expr: &str,
    calls: &[(usize, usize)],
    alias: Option<String>,
    schema: &[SchemaField],
) -> Result<WindowSpec, String> {
    let mut specs: Vec<(WindowSpec, SchemaField)> = Vec::with_capacity(calls.len());
    let mut rewritten = String::with_capacity(expr.len());
    let mut cursor = 0usize;
    for (n, (start, end)) in calls.iter().enumerate() {
        let spec = match parse(&expr[*start..*end], schema) {
            Some(outcome) => outcome?,
            None => return Err(format!("'{}' is not a window call", &expr[*start..*end])),
        };
        let slot = window_slot(&spec, n);
        rewritten.push_str(&expr[cursor..*start]);
        rewritten.push_str(&slot.name);
        cursor = *end;
        specs.push((spec, slot));
    }
    rewritten.push_str(&expr[cursor..]);
    let mut around_schema = schema.to_vec();
    around_schema.extend(specs.iter().map(|(_, slot)| slot.clone()));
    // A text out of a case-insensitive column compares as the column does.
    around_schema.extend(specs.iter().filter(|(_, slot)| slot.db_type == DbType::STRING).filter_map(|(spec, slot)| {
        let strength = crate::core::rql::collation::of(&spec.argument.as_ref()?.name, schema);
        crate::core::rql::collated::mark(&slot.name, strength)
    }));
    // (A condition, `max(n) OVER () > 3`, is the boolean it makes.)
    let parsed = match crate::core::rql::expr::parse(&rewritten, &around_schema) {
        Ok(parsed) => parsed,
        Err(e) => crate::core::rql::join::comparison_value(&rewritten, &around_schema)?.ok_or(e)?,
    };
    let mut specs = specs.into_iter();
    let (mut spec, slot) = specs.next().expect("at least one call");
    spec.label = alias.unwrap_or_else(|| crate::core::rql::distinct_on::figure_name(expr));
    spec.around = Some(Box::new(WindowAround { expr: parsed, slot, more: specs.collect(), schema: around_schema }));
    Ok(spec)
}

/// Byte ranges of every `<window function>(…) OVER (…)` in `expr`, outside
/// quotes.
pub(super) fn window_calls(expr: &str) -> Vec<(usize, usize)> {
    let bytes = expr.as_bytes();
    let mut out = Vec::new();
    let mut i = 0usize;
    while i < bytes.len() {
        let c = bytes[i];
        if c == b'\'' {
            i += 1;
            while i < bytes.len() && bytes[i] != b'\'' {
                i += 1;
            }
            i += 1;
            continue;
        }
        if c.is_ascii_alphabetic() || c == b'_' {
            let start = i;
            while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            // A word inside another identifier (`t.lag`) is not a call.
            if start > 0 && (bytes[start - 1] == b'.' || bytes[start - 1] == b'"') {
                continue;
            }
            if WindowFunc::parse(&expr[start..i]).is_none() {
                continue;
            }
            let open = i + (expr[i..].len() - expr[i..].trim_start().len());
            if !expr[open..].starts_with('(') {
                continue;
            }
            let Some(close) = matching_paren(expr, open) else { continue };
            let close = filter_end(expr, close + 1).map_or(close, |end| end - 1);
            let after = &expr[close + 1..];
            let over_at = close + 1 + (after.len() - after.trim_start().len());
            if !starts_with_word(&expr[over_at..], "OVER") {
                continue;
            }
            let past_over = over_at + "OVER".len();
            let window_open = past_over + (expr[past_over..].len() - expr[past_over..].trim_start().len());
            if !expr[window_open..].starts_with('(') {
                continue;
            }
            let Some(window_close) = matching_paren(expr, window_open) else { continue };
            out.push((start, window_close + 1));
            i = window_close + 1;
            continue;
        }
        i += 1;
    }
    out
}

/// [`assign`], then the expression around the call, if there is one, per
/// row: the row as scanned plus the window's value as
/// [`WINDOW_VALUE_COLUMN`] (left out for a NULL, which is how the evaluator
/// reads a NULL with no companion). Coerced to [`WindowSpec::result_type`]
/// and rounded to [`WindowSpec::output_scale`], as a row expression's slot
/// is, so the bytes agree with what the row description announced.
pub fn assign_output(rows: &[Row], spec: &WindowSpec) -> Result<Vec<WindowValue>, String> {
    use crate::core::cancel::{A_ROW, turn};
    let values = assign(rows, spec)?;
    let Some(around) = &spec.around else {
        return Ok(values);
    };
    // Every window call of the expression, each over the same rows.
    let mut slots: Vec<(&SchemaField, Vec<WindowValue>)> = vec![(&around.slot, values)];
    for (more, slot) in &around.more {
        slots.push((slot, assign(rows, more)?));
    }
    let wide = crate::core::rql::expr::output_is_wide(&around.expr);
    let scale = crate::core::rql::expr::display_scale(&around.expr);
    let ty = spec.result_type();
    let mut out = Vec::with_capacity(rows.len());
    let mut room = crate::core::large_memory::Growth::in_engine();
    let mut held = slots.iter().map(|(_, values)| held_by(values)).sum::<u64>();
    for (k, row) in rows.iter().enumerate() {
        turn(A_ROW * 4)?;
        let mut row = row.clone();
        for (slot, values) in &slots {
            let Some(Some(bytes)) = values.get(k) else { continue };
            let mut mb = crate::memory_pool::MEMORY_POOL.acquire(bytes.len());
            if !bytes.is_empty() {
                mb.into_slice_mut().copy_from_slice(bytes);
            }
            row.columns.push(crate::core::row::row::Column {
                schema_id: crate::core::row::row::schema_id_of(slot.write_order),
                data: mb,
                column_type: slot.db_type.clone(),
            });
        }
        let value = crate::core::rql::expr::eval_output_planned(&around.expr, wide, &row, &around.schema)
            .map(|v| crate::core::rql::expr::coerce_to(v, &ty))
            .and_then(|v| crate::core::rql::expr::at_display_scale(v, scale))?;
        held += value.held();
        room.reach(held)?;
        out.push(match value {
            crate::core::rql::expr::Value::Data { bytes, .. } => Some(bytes),
            crate::core::rql::expr::Value::Null => None,
        });
    }
    Ok(out)
}

/// The memory a window's values take.
pub fn held_by(values: &[WindowValue]) -> u64 {
    values.iter().map(|v| 24 + v.as_ref().map_or(0, |b| b.capacity() as u64)).sum()
}

/// `ROWS FIRST n` where a frame would be: not SQL, but what
/// `derived_pushdown` writes into a ranking window whose statement reads
/// only each partition's first `n` (`WHERE rn <= n`). It sits where a frame
/// does because every pass over a window's text carries one along.
fn first_rows(text: &str) -> Option<i64> {
    let mut words = text.split_whitespace();
    if !words.next()?.eq_ignore_ascii_case("ROWS") || !words.next()?.eq_ignore_ascii_case("FIRST") {
        return None;
    }
    let n = words.next()?.parse::<i64>().ok()?;
    words.next().is_none().then_some(n)
}

/// The words of a frame, in capitals; a quoted offset is one of them, as it
/// is written, without the `INTERVAL` before it or the cast after it.
fn frame_words(text: &str) -> Vec<String> {
    let bytes = text.as_bytes();
    let mut words: Vec<String> = Vec::new();
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i].is_ascii_whitespace() {
            i += 1;
        } else if bytes[i] == b'\'' {
            let end = crate::core::sql_scan::skip_quoted(bytes, i).unwrap_or(bytes.len()).clamp(i + 1, bytes.len());
            let wrapped = words.last().is_some_and(|word| word == "CAST(");
            if wrapped || words.last().is_some_and(|word| word == "INTERVAL") {
                words.pop();
            }
            words.push(text[i..end].to_string());
            // `CAST('7 days' AS interval)`.
            let of_cast = Some(text[end..].trim_start())
                .filter(|after| wrapped && starts_with_word(after, "AS"))
                .map(|after| after["AS".len()..].trim_start())
                .filter(|ty| starts_with_word(ty, "INTERVAL"))
                .and_then(|ty| ty["INTERVAL".len()..].trim_start().strip_prefix(')'));
            if let Some(rest) = of_cast {
                i = text.len() - rest.len();
                continue;
            }
            let cast = text[end..].trim_start().strip_prefix("::").map(str::trim_start);
            i = match cast.filter(|ty| starts_with_word(ty, "INTERVAL")) {
                Some(ty) => text.len() - ty.len() + "INTERVAL".len(),
                None => end,
            };
        } else {
            let end = i + bytes[i..].iter().take_while(|b| !b.is_ascii_whitespace() && **b != b'\'').count();
            words.push(text[i..end].to_ascii_uppercase());
            i = end;
        }
    }
    words
}

/// `ROWS BETWEEN 5 PRECEDING AND CURRENT ROW`, and the single-bound forms.
/// `key`: the type of the first `ORDER BY` key, which a quoted offset takes.
fn parse_frame(text: &str, key: Option<&DbType>) -> Result<Frame, String> {
    let words = frame_words(text);
    let mode = match words.first().map(String::as_str) {
        Some("ROWS") => FrameMode::Rows,
        Some("RANGE") => FrameMode::Range,
        Some("GROUPS") => FrameMode::Groups,
        _ => return Err(format!("'{}' is not a window frame", text.trim())),
    };
    let mut at = 1usize;

    // `ROWS n PRECEDING` is shorthand for `ROWS BETWEEN n PRECEDING AND CURRENT ROW`.
    let between = words.get(at).map(String::as_str) == Some("BETWEEN");
    if between {
        at += 1;
    }
    // (Of a `ROWS` frame it is a number whatever the key.)
    let numbered = mode != FrameMode::Range || key.and_then(offset_family).is_some_and(|family| family < 4);
    let read = |at: &mut usize, which: &str| {
        // (PostgreSQL words a negative number of rows by the bound.)
        let bound = parse_bound(&words, at, numbered, which).map_err(|e| match mode != FrameMode::Range && e.starts_with("22013: ") {
            true => format!("22013: frame {which} offset must not be negative"),
            false => e,
        })?;
        if mode == FrameMode::Range { Ok(bound) } else { bound.in_rows() }
    };
    let start = read(&mut at, "starting")?;
    let end = if between {
        if words.get(at).map(String::as_str) != Some("AND") {
            return Err("a BETWEEN frame needs AND between its bounds".to_string());
        }
        at += 1;
        read(&mut at, "ending")?
    } else {
        FrameBound::CurrentRow
    };

    // `EXCLUDE CURRENT ROW | GROUP | TIES | NO OTHERS`.
    let rest: Vec<&str> = words[at..].iter().map(String::as_str).collect();
    let exclude = match rest.as_slice() {
        [] => Exclude::NoOthers,
        ["EXCLUDE", "CURRENT", "ROW"] => Exclude::CurrentRow,
        ["EXCLUDE", "GROUP"] => Exclude::Group,
        ["EXCLUDE", "TIES"] => Exclude::Ties,
        ["EXCLUDE", "NO", "OTHERS"] => Exclude::NoOthers,
        _ => {
            return Err(format!(
                "'{}' is not part of a window frame",
                words[at..].join(" ")
            ))
        }
    };
    // PostgreSQL's own refusals of a frame that cannot be read (42P20).
    if start == FrameBound::UnboundedFollowing {
        return Err("frame start cannot be UNBOUNDED FOLLOWING".to_string());
    }
    if end == FrameBound::UnboundedPreceding {
        return Err("frame end cannot be UNBOUNDED PRECEDING".to_string());
    }
    let back = |bound: FrameBound| {
        matches!(bound, FrameBound::Preceding(_) | FrameBound::PrecedingPart(_) | FrameBound::PrecedingBy(_))
    };
    let ahead = matches!(start, FrameBound::Following(_) | FrameBound::FollowingPart(_) | FrameBound::FollowingBy(_));
    if start == FrameBound::CurrentRow && back(end) {
        return Err("42P20: frame starting from current row cannot have preceding rows".to_string());
    }
    if ahead && !between {
        return Err("42P20: frame starting from following row cannot end with current row".to_string());
    }
    if ahead && (back(end) || end == FrameBound::CurrentRow) {
        return Err("42P20: frame starting from following row cannot have preceding rows".to_string());
    }
    Ok(Frame { mode, start, end, exclude })
}

/// The offset `text`, an expression of constants, before `PRECEDING`
/// (`back`) or `FOLLOWING`; `None` where it is none that is read.
fn computed_offset(text: &str, back: bool, which: &str) -> Option<Result<FrameBound, String>> {
    use crate::core::value_codec::split_decimal_cell;
    let read = match crate::core::rql::no_from::parse(&format!("SELECT {text}"))? {
        Ok(read) => read,
        Err(e) => return Some(Err(e)),
    };
    let rows = match read.rows() {
        Ok(rows) => rows,
        Err(e) => return Some(Err(e)),
    };
    let cell = rows.first()?.columns.first()?;
    if cell.column_type == DbType::NULL {
        return Some(Err(format!("22004: frame {which} offset must not be null")));
    }
    let bytes = cell.data.into_slice();
    let bound = |n: Option<u64>, part: Option<Part>, span: Option<Interval>| match (n, part, span, back) {
        (Some(n), _, _, true) => Some(FrameBound::Preceding(n)),
        (Some(n), _, _, false) => Some(FrameBound::Following(n)),
        (_, Some(part), _, true) => Some(FrameBound::PrecedingPart(part)),
        (_, Some(part), _, false) => Some(FrameBound::FollowingPart(part)),
        (_, _, Some(span), true) => Some(FrameBound::PrecedingBy(span)),
        (_, _, Some(span), false) => Some(FrameBound::FollowingBy(span)),
        _ => None,
    };
    let (negative, offset) = match &cell.column_type {
        ty @ (DbType::I16 | DbType::I32 | DbType::I64) => {
            let n = match ty {
                DbType::I16 => i16::from_le_bytes(bytes.try_into().ok()?).into(),
                DbType::I32 => i32::from_le_bytes(bytes.try_into().ok()?).into(),
                _ => i64::from_le_bytes(bytes.try_into().ok()?),
            };
            (n < 0, bound(u64::try_from(n).ok(), None, None))
        }
        DbType::DECIMAL => {
            let (units, own) = split_decimal_cell(bytes)?;
            let scale = own.or(read.scales().first().copied())?;
            (units < 0, bound(None, Some(Part::Exact { units, scale }), None))
        }
        DbType::F64 => {
            let n = f64::from_le_bytes(bytes.try_into().ok()?);
            (n < 0.0 || n.is_nan(), bound(None, Some(Part::Float(n.to_bits())), None))
        }
        DbType::INTERVAL => {
            let span = crate::core::pg_types::decode_interval(bytes)?;
            (crate::core::pg_types::interval_sort_key(span) < 0, bound(None, None, Some(span)))
        }
        _ => return None,
    };
    if negative {
        return Some(Err("22013: invalid preceding or following size in window function".to_string()));
    }
    offset.map(Ok)
}

/// `numbered`: a quoted offset is a number. `which`: the bound's name, for the
/// refusal of a NULL.
fn parse_bound(words: &[String], at: &mut usize, numbered: bool, which: &str) -> Result<FrameBound, String> {
    let first = words
        .get(*at)
        .ok_or_else(|| "a window frame is missing a bound".to_string())?
        .clone();
    match first.as_str() {
        "UNBOUNDED" => {
            *at += 1;
            match words.get(*at).map(String::as_str) {
                Some("PRECEDING") => {
                    *at += 1;
                    Ok(FrameBound::UnboundedPreceding)
                }
                Some("FOLLOWING") => {
                    *at += 1;
                    Ok(FrameBound::UnboundedFollowing)
                }
                _ => Err("UNBOUNDED must be followed by PRECEDING or FOLLOWING".to_string()),
            }
        }
        "CURRENT" => {
            *at += 1;
            if words.get(*at).map(String::as_str) != Some("ROW") {
                return Err("CURRENT must be followed by ROW".to_string());
            }
            *at += 1;
            Ok(FrameBound::CurrentRow)
        }
        quoted
            if quoted.starts_with('\'')
                && matches!(words.get(*at + 1).map(String::as_str), Some("PRECEDING" | "FOLLOWING"))
                && crate::core::value_codec::unquote_sql(quoted).trim().parse::<f64>().map_or(true, |_| !numbered)
                && crate::core::value_codec::unquote_sql(quoted).trim().parse::<u64>().is_err() =>
        {
            let text = crate::core::value_codec::unquote_sql(quoted);
            let span = crate::core::pg_types::parse_interval(&text)
                .ok_or_else(|| format!("invalid input syntax for type interval: \"{text}\""))?;
            if crate::core::pg_types::interval_sort_key(span) < 0 {
                return Err("22013: invalid preceding or following size in window function".to_string());
            }
            *at += 1;
            let bound = match words.get(*at).map(String::as_str) {
                Some("PRECEDING") => FrameBound::PrecedingBy(span),
                Some("FOLLOWING") => FrameBound::FollowingBy(span),
                _ => return Err(format!("the frame offset {quoted} must be followed by PRECEDING or FOLLOWING")),
            };
            *at += 1;
            Ok(bound)
        }
        number => {
            let written = crate::core::value_codec::unquote_sql(number);
            let ends = |w: &String| matches!(w.as_str(), "PRECEDING" | "FOLLOWING");
            let whole = written.trim().parse::<u64>().ok().filter(|_| words.get(*at + 1).is_none_or(ends));
            let Some(n) = whole else {
                let end = words[*at..].iter().position(ends).map_or(words.len(), |n| *at + n);
                let text = if end == *at + 1 { written.trim().to_string() } else { words[*at..end].join(" ") };
                let back = words.get(end).is_some_and(|w| w == "PRECEDING");
                let refused = || Err(format!("'{text}' is not a frame offset"));
                *at = (end + 1).min(words.len());
                return computed_offset(&text, back, which).unwrap_or_else(refused);
            };
            *at += 1;
            match words.get(*at).map(String::as_str) {
                Some("PRECEDING") => {
                    *at += 1;
                    Ok(FrameBound::Preceding(n))
                }
                Some("FOLLOWING") => {
                    *at += 1;
                    Ok(FrameBound::Following(n))
                }
                _ => Err(format!(
                    "the frame offset {} must be followed by PRECEDING or FOLLOWING",
                    n
                )),
            }
        }
    }
}

/// A window function's result for one row: its bytes, or NULL.
pub type WindowValue = Option<Vec<u8>>;

/// The window value for each row, in the order the rows were given.
///
/// Rows are ranked within their partition, and the result is placed back at the
/// row's original position — the caller's row order is not disturbed, because
/// the statement's own `ORDER BY` decides that and runs later.
///
/// An error when an exact `SUM`/`AVG` leaves its result type — `bigint out of
/// range`, `numeric field overflow`, the grouped aggregate's wording. It used
/// to answer NULL, which a client cannot tell from an all-NULL frame.
pub fn assign(rows: &[Row], spec: &WindowSpec) -> Result<Vec<WindowValue>, String> {
    use crate::core::cancel::{A_ROW, turn};
    // By value, as `=` compares: `{"a":1}` and `{"a":1.0}`, `1 day` and
    // `24:00:00`, 0 and -0 are one partition each. A NULL is its own key (`None`), apart
    // from every value: its cell holds the type's zeroes (the NULL lives in
    // the column's companion, and the per-row retyping types the cell NULL),
    // so keyed by its bytes it shared a partition with 0, 0.00, '' or false.
    // Each value goes in with its length, so no two lists of values spell
    // one key.
    let key_of = |row: &Row, fields: &[SchemaField], key: &mut Vec<u8>| {
        fn push(key: &mut Vec<u8>, value: &[u8]) {
            key.extend_from_slice(&(value.len() as u64).to_le_bytes());
            key.extend_from_slice(value);
        }
        for f in fields {
            let cell = row
                .columns
                .iter()
                .find(|c| u64::from(c.schema_id) == f.write_order)
                .filter(|c| c.column_type != DbType::NULL);
            let Some(cell) = cell else {
                // No value is this long.
                key.extend_from_slice(&u64::MAX.to_le_bytes());
                continue;
            };
            push(key, &crate::core::value_codec::equality_key(&f.db_type, cell.data.into_slice()));
        }
    };

    // Group the row indices by partition, preserving first-seen order so the
    // result is deterministic for equal keys.
    let mut partitions: Vec<Vec<usize>> = Vec::new();
    let mut numbered: std::collections::HashMap<Vec<u8>, usize> = std::collections::HashMap::new();
    let mut key: Vec<u8> = Vec::new();
    // What the partitions' keys, and then the values, take.
    let mut room = crate::core::large_memory::Growth::in_engine();
    let mut held = 0u64;
    if spec.partition_by.is_empty() {
        if !rows.is_empty() {
            partitions.push((0..rows.len()).collect());
        }
    } else {
        for (index, row) in rows.iter().enumerate() {
            turn(A_ROW)?;
            key.clear();
            key_of(row, &spec.partition_by, &mut key);
            turn(key.len())?;
            match numbered.get(key.as_slice()) {
                Some(&at) => partitions[at].push(index),
                None => {
                    held += key.len() as u64 + 96;
                    room.reach(held)?;
                    numbered.insert(key.clone(), partitions.len());
                    partitions.push(vec![index]);
                }
            }
        }
    }
    drop(numbered);
    held = 24 * rows.len() as u64;

    let mut out: Vec<WindowValue> = vec![None; rows.len()];
    // `FILTER (WHERE …)`: whether each row of the input passes it, once.
    let passes: Option<Vec<bool>> = match &spec.filter {
        None => None,
        Some((cond, schema)) => Some(
            rows.iter()
                .map(|row| crate::core::rql::expr::eval_cond(cond, row, schema))
                .collect::<Result<Vec<_>, String>>()?,
        ),
    };
    for mut members in partitions {
        if let Some(first) = spec.first {
            keep_first(rows, &mut members, first, spec);
        }
        // A stable sort, so rows equal on every key keep the order they were
        // scanned in rather than an arbitrary one that could differ per run.
        members.sort_by(|a, b| compare_by_order(rows, *a, *b, &spec.order_by));

        let peers_with_previous = |position: usize| -> bool {
            position > 0
                && compare_by_order(
                    rows,
                    members[position],
                    members[position - 1],
                    &spec.order_by,
                ) == std::cmp::Ordering::Equal
        };

        // The ranking numbers, computed once for the partition because three of
        // the functions need them and `PERCENT_RANK` needs the partition size.
        let count = members.len();
        let mut ranks: Vec<(i64, i64, i64)> = Vec::with_capacity(count);
        let mut rank = 1i64;
        let mut dense = 0i64;
        for position in 0..count {
            if !peers_with_previous(position) {
                dense += 1;
                rank = position as i64 + 1;
            }
            ranks.push((position as i64 + 1, rank, dense));
        }
        // How many rows are at or before each row's peer group, for CUME_DIST.
        let mut peer_end: Vec<usize> = vec![0; count];
        {
            let mut group_start = 0usize;
            for position in 0..=count {
                let ends = position == count || !peers_with_previous(position);
                if ends && position > 0 {
                    for slot in peer_end.iter_mut().take(position).skip(group_start) {
                        *slot = position;
                    }
                    group_start = position;
                }
            }
        }

        // The `ORDER BY` key's value at each position, for a `RANGE` frame
        // with an offset (`n PRECEDING` measured in the key's own units).
        let keys: Option<Vec<Option<RangeKey>>> = if spec.frame.mode == FrameMode::Range
            && [spec.frame.start, spec.frame.end].iter().any(FrameBound::is_offset)
        {
            let (field, _, _) = spec.order_by.first().ok_or_else(|| {
                "RANGE with offset PRECEDING/FOLLOWING requires exactly one ORDER BY column".to_string()
            })?;
            // At the finest of the scales, so that no offset is cut.
            let scale = spec.frame.start.scale().max(spec.frame.end.scale());
            Some(members.iter().map(|&m| range_key(&rows[m], field, scale)).collect::<Result<Vec<_>, String>>()?)
        } else {
            None
        };

        let ctx = FrameCtx::of(&ranks, &peer_end, keys.as_deref(), spec);
        // Over frames in the partition's order. What `EXCLUDE` leaves of one
        // is no run of rows, and is folded for each row.
        let mut sliding = (spec.func.honours_frame() && spec.frame.exclude == Exclude::NoOthers)
            .then(|| Sliding::new(rows, &members, passes.as_deref(), spec));
        // `NTILE`: the bucket count and the row it was read on, the first
        // that gives one. The rows before it have no bucket.
        let mut buckets: Option<(usize, usize)> = None;
        for (position, index) in members.iter().enumerate() {
            turn(A_ROW)?;
            let (row_number, rank, dense) = ranks[position];
            if spec.first.is_some_and(|first| spec.func == WindowFunc::DenseRank && dense > first) {
                break;
            }
            out[*index] = match spec.func {
                WindowFunc::RowNumber => Some(row_number.to_le_bytes().to_vec()),
                // PostgreSQL's split: `count / n` rows a bucket, and the first
                // `count % n` buckets one more.
                WindowFunc::Ntile => {
                    let (n, first) = match buckets {
                        Some(known) => known,
                        None => {
                            let Some(n) = spec.offset_on(&rows[*index])? else { continue };
                            let n = usize::try_from(n)
                                .ok()
                                .filter(|n| *n > 0)
                                .ok_or_else(|| "22014: argument of ntile must be greater than zero".to_string())?;
                            *buckets.insert((n, position))
                        }
                    };
                    let p = position - first;
                    let (per, extra) = (count / n, count % n);
                    let big = extra * (per + 1);
                    let bucket = if p < big { p / (per + 1) } else { extra + (p - big) / per.max(1) };
                    Some((bucket as i32 + 1).to_le_bytes().to_vec())
                }
                // With no ORDER BY every row ties, which is what makes RANK
                // and DENSE_RANK 1 for all of them — as in PostgreSQL.
                WindowFunc::Rank => Some(rank.max(1).to_le_bytes().to_vec()),
                WindowFunc::DenseRank => Some(dense.max(1).to_le_bytes().to_vec()),
                WindowFunc::PercentRank => {
                    let value = if count <= 1 {
                        0.0
                    } else {
                        (rank.max(1) - 1) as f64 / (count - 1) as f64
                    };
                    Some(value.to_le_bytes().to_vec())
                }
                WindowFunc::CumeDist => Some(
                    (peer_end[position] as f64 / count as f64)
                        .to_le_bytes()
                        .to_vec(),
                ),
                // Addressed by position in the partition, not through the frame.
                WindowFunc::Lag | WindowFunc::Lead => {
                    // A NULL offset gives NULL, not the default.
                    let Some(offset) = spec.offset_on(&rows[*index])? else { continue };
                    let step = if spec.func == WindowFunc::Lag { offset.saturating_neg() } else { offset };
                    let target = (position as i64).saturating_add(step);
                    if target < 0 || target >= count as i64 {
                        spec.default_on(&rows[*index])?
                    } else {
                        argument_bytes(rows, members[target as usize], spec)
                    }
                }
                _ => {
                    let nth = match spec.func {
                        WindowFunc::NthValue => match spec.offset_on(&rows[*index])? {
                            None => continue,
                            Some(n) => usize::try_from(n)
                                .ok()
                                .filter(|n| *n > 0)
                                .ok_or_else(|| "22016: argument of nth_value must be greater than zero".to_string())?,
                        },
                        _ => 1,
                    };
                    let (lo, hi) = frame_range(spec, position, count, &ctx)?;
                    if let Some(sliding) = &mut sliding {
                        out[*index] = if lo > hi { sliding.empty() } else { sliding.over(lo, hi, nth)? };
                        held += out[*index].as_ref().map_or(0, |v| v.capacity() as u64);
                        room.reach(held)?;
                        continue;
                    }
                    // Such a row's frame is read again.
                    let each = match spec.func {
                        WindowFunc::FirstValue | WindowFunc::LastValue | WindowFunc::NthValue => 4,
                        _ => 32,
                    };
                    turn((hi + 1).saturating_sub(lo) * each)?;
                    // `EXCLUDE`: the current row, its peers, or both, taken
                    // back out of the frame.
                    let peer_lo = (ranks[position].1 - 1).max(0) as usize;
                    let peer_hi = peer_end[position].saturating_sub(1);
                    let excluded = |p: usize| match spec.frame.exclude {
                        Exclude::NoOthers => false,
                        Exclude::CurrentRow => p == position,
                        Exclude::Group => (peer_lo..=peer_hi).contains(&p),
                        Exclude::Ties => p != position && (peer_lo..=peer_hi).contains(&p),
                    };
                    let mut frame: Vec<usize> = if lo > hi {
                        Vec::new()
                    } else {
                        (lo..=hi).filter(|p| !excluded(*p)).map(|p| members[p]).collect()
                    };
                    if let Some(passes) = &passes {
                        frame.retain(|m| passes[*m]);
                    }
                    if frame.is_empty() {
                        // An empty frame: every aggregate but COUNT is NULL.
                        match spec.func {
                            WindowFunc::Count => Some(0i64.to_le_bytes().to_vec()),
                            _ => None,
                        }
                    } else {
                        evaluate_over(rows, &frame, spec, nth)?
                    }
                }
            };
            held += out[*index].as_ref().map_or(0, |v| v.capacity() as u64);
            room.reach(held)?;
        }
    }

    // A `DECIMAL` value stays at the scale `WindowSpec::decimal_output_scale`
    // names — the column's for a value read out of it or a `SUM`, wider for an
    // `AVG` — and pgwire renders it there. It used to be lifted to the engine
    // scale here instead, which *truncated* a column wider than nine places,
    // and the grouped aggregate over the same rows printed a different number.
    Ok(out)
}

/// Takes out of a partition the rows `row_number()` or `rank()` numbers past
/// `first`, without sorting the partition. The rows left are those a full
/// sort would have put ahead, in the order they were scanned.
fn keep_first(rows: &[Row], members: &mut Vec<usize>, first: i64, spec: &WindowSpec) {
    let first = usize::try_from(first).unwrap_or(0);
    if first == 0 {
        members.clear();
    }
    if spec.func == WindowFunc::DenseRank || members.len() <= first || first == 0 {
        return;
    }
    // Equal rows in scan order, as the stable sort leaves them.
    members.select_nth_unstable_by(first - 1, |a, b| {
        compare_by_order(rows, *a, *b, &spec.order_by).then(a.cmp(b))
    });
    let last = members[first - 1];
    if spec.func == WindowFunc::Rank {
        // Every row that ties with the last one has its rank.
        let ties: Vec<usize> = members[first..]
            .iter()
            .copied()
            .filter(|m| compare_by_order(rows, *m, last, &spec.order_by) == std::cmp::Ordering::Equal)
            .collect();
        members.truncate(first);
        members.extend(ties);
    } else {
        members.truncate(first);
    }
    members.sort_unstable();
}

/// Which rows the statement still reads once its windows are computed: not
/// those a window cut to its first rows ([`WindowSpec::first`]) left without
/// a number. `None` when every row stays.
pub fn rows_read<'a>(computed: impl Iterator<Item = (&'a WindowSpec, &'a [WindowValue])>) -> Option<Vec<bool>> {
    let mut keep: Option<Vec<bool>> = None;
    for (spec, values) in computed {
        if spec.first.is_none() || spec.around.is_some() {
            continue;
        }
        let keep = keep.get_or_insert_with(|| vec![true; values.len()]);
        for (k, value) in keep.iter_mut().zip(values) {
            *k &= value.is_some();
        }
    }
    keep
}

/// The items of `all` that `keep` marks; all of them when it is not about
/// `all` (a list of another length, such as one left empty).
pub fn only<T>(all: Vec<T>, keep: &[bool]) -> Vec<T> {
    if all.len() != keep.len() {
        return all;
    }
    all.into_iter().zip(keep).filter_map(|(item, k)| k.then_some(item)).collect()
}

/// Compares two rows on a window's `ORDER BY` list.
fn compare_by_order(
    rows: &[Row],
    a: usize,
    b: usize,
    order_by: &[(SchemaField, bool, bool)],
) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    // Asked by sorts, which cannot fail, and for every row's peers.
    crate::core::cancel::must_turn(32);
    for (field, descending, nulls_first) in order_by {
        // `None` for a NULL (typed NULL by the per-row retyping; its bytes
        // are the type's zeroes, which sorted it among the 0s).
        fn cell<'r>(row: &'r Row, field: &SchemaField) -> Option<&'r [u8]> {
            row.columns
                .iter()
                .find(|c| u64::from(c.schema_id) == field.write_order)
                .filter(|c| c.column_type != DbType::NULL)
                .map(|c| c.data.into_slice())
        }
        let ord = match (cell(&rows[a], field), cell(&rows[b], field)) {
            (None, None) => Ordering::Equal,
            (None, Some(_)) => {
                if *nulls_first {
                    Ordering::Less
                } else {
                    Ordering::Greater
                }
            }
            (Some(_), None) => {
                if *nulls_first {
                    Ordering::Greater
                } else {
                    Ordering::Less
                }
            }
            (Some(lhs), Some(rhs)) => {
                let ord = crate::core::processor::concurrent_processor::compare_bytes_as_type(
                    field.db_type.clone(),
                    lhs,
                    rhs,
                );
                if *descending { ord.reverse() } else { ord }
            }
        };
        if ord != std::cmp::Ordering::Equal {
            return ord;
        }
    }
    std::cmp::Ordering::Equal
}

/// What a frame bound needs beyond the row's position: each position's
/// `(row_number, rank, dense_rank)`, the end (exclusive) of each position's
/// peer group, and, for a `RANGE` frame with an offset, each position's key.
struct FrameCtx<'a> {
    ranks: &'a [(i64, i64, i64)],
    peer_end: &'a [usize],
    keys: Option<&'a [Option<RangeKey>]>,
    /// Where the keys that are not NULL begin and end: the NULLs sort to one
    /// end of the partition.
    valued: (usize, usize),
    /// `GROUPS`: the peer groups, each as its first and last position.
    groups: Vec<(usize, usize)>,
}

impl<'a> FrameCtx<'a> {
    fn of(
        ranks: &'a [(i64, i64, i64)],
        peer_end: &'a [usize],
        keys: Option<&'a [Option<RangeKey>]>,
        spec: &WindowSpec,
    ) -> FrameCtx<'a> {
        let valued = keys.map_or((0, 0), |keys| match keys.iter().position(Option::is_some) {
            Some(first) => (first, first + keys[first..].iter().take_while(|k| k.is_some()).count()),
            None => (0, 0),
        });
        let mut groups = Vec::new();
        if spec.frame.mode == FrameMode::Groups {
            let mut at = 0;
            while at < peer_end.len() {
                let end = peer_end[at].max(at + 1);
                groups.push((at, end - 1));
                at = end;
            }
        }
        FrameCtx { ranks, peer_end, keys, valued, groups }
    }
}

/// A window function over the frames of a partition's positions, asked for in
/// the partition's order. The bounds of such frames only move forward, so what
/// one frame computed is carried to the next: each row used to copy its frame
/// and fold it whole, which made `ROWS BETWEEN CURRENT ROW AND UNBOUNDED
/// FOLLOWING` over 40,000 rows take 27 seconds.
///
/// A frame that moves back is computed from its start.
struct Sliding<'a> {
    spec: &'a WindowSpec,
    /// The argument of each row `FILTER` passes, `None` for a NULL.
    cells: Vec<Option<&'a [u8]>>,
    /// How many of those rows come before each position, and how many of them
    /// hold a value; `None` without a `FILTER`, where a position is its own
    /// number.
    before: Option<Vec<usize>>,
    values_before: Vec<usize>,
    /// The last frame, as a range of `cells`.
    from: usize,
    to: usize,
    /// `MIN`/`MAX`: the cells of the frame no later one is better than, best
    /// first.
    best: std::collections::VecDeque<usize>,
    /// Their keys, under a collation that is not the bytes'.
    best_keys: std::collections::VecDeque<Vec<u8>>,
    /// `SUM`/`AVG`: the fold of `cells[turn..to]`, and for an exact type the
    /// folds of `cells[i..turn]` for each `i` from `tails_from` to `turn`. A
    /// frame is the merge of one of each, which is exact whatever the order;
    /// a float's sum depends on it, and is folded as written.
    sum: Option<(crate::core::rql::aggregate::Acc, bool)>,
    fresh: Option<crate::core::rql::aggregate::Acc>,
    turn: usize,
    tails: Vec<crate::core::rql::aggregate::Acc>,
    tails_from: usize,
    /// The list collected over the last frame: many rows share one.
    list: Option<WindowValue>,
    /// The memory `cells` and `tails` take.
    room: crate::core::large_memory::Growth,
}

impl<'a> Sliding<'a> {
    fn new(rows: &'a [Row], members: &[usize], passes: Option<&[bool]>, spec: &'a WindowSpec) -> Sliding<'a> {
        use crate::core::rql::aggregate::Acc;
        let passed = |m: &usize| passes.is_none_or(|p| p[*m]);
        let cells: Vec<Option<&[u8]>> = members
            .iter()
            .filter(|m| passed(m))
            .map(|m| {
                crate::core::cancel::must_turn(crate::core::cancel::A_ROW);
                argument_cell(rows, *m, spec)
            })
            .collect();
        let before = passes.is_some().then(|| {
            let mut n = 0;
            let mut before = Vec::with_capacity(members.len() + 1);
            before.push(0);
            for m in members {
                n += usize::from(passed(m));
                before.push(n);
            }
            before
        });
        let mut values_before = Vec::new();
        if spec.func == WindowFunc::Count && spec.argument.is_some() {
            values_before.reserve(cells.len() + 1);
            values_before.push(0);
            let mut n = 0;
            for cell in &cells {
                n += usize::from(cell.is_some());
                values_before.push(n);
            }
        }
        let fresh = new_fold(spec).map(|(_, acc)| acc);
        let sum = fresh.clone().map(|acc| {
            // (`any_value` is the first value: it has an order.)
            let exact = matches!(acc, Acc::ExactSum { .. } | Acc::IntervalSum { .. } | Acc::Moments { .. })
                || matches!(&acc, Acc::Held { joined, .. } if *joined != AggFunc::AnyValue);
            (acc, exact)
        });
        Sliding {
            spec,
            cells,
            before,
            values_before,
            from: 0,
            to: 0,
            best: Default::default(),
            best_keys: Default::default(),
            sum,
            fresh,
            turn: 0,
            tails: Vec::new(),
            tails_from: 0,
            list: None,
            room: crate::core::large_memory::Growth::in_engine(),
        }
    }

    /// The value over no rows: every aggregate but `COUNT` is NULL.
    fn empty(&self) -> WindowValue {
        (self.spec.func == WindowFunc::Count).then(|| 0i64.to_le_bytes().to_vec())
    }

    /// The value over the positions `lo..=hi`; `nth` is `NTH_VALUE`'s place.
    fn over(&mut self, lo: usize, hi: usize, nth: usize) -> Result<WindowValue, String> {
        let (from, to) = match &self.before {
            Some(before) => (before[lo], before[hi + 1]),
            None => (lo, hi + 1),
        };
        if from >= to {
            return Ok(self.empty());
        }
        let owned = |cell: Option<&[u8]>| cell.map(copied);
        Ok(match self.spec.func {
            WindowFunc::Count => {
                let n = if self.spec.argument.is_some() { self.values_before[to] - self.values_before[from] } else { to - from };
                Some((n as i64).to_le_bytes().to_vec())
            }
            WindowFunc::FirstValue => owned(self.cells[from]),
            WindowFunc::LastValue => owned(self.cells[to - 1]),
            // One-based, as in PostgreSQL.
            WindowFunc::NthValue => nth
                .checked_sub(1)
                .and_then(|n| self.cells[from..to].get(n))
                .and_then(|cell| owned(*cell)),
            WindowFunc::Min | WindowFunc::Max | WindowFunc::BoolAnd | WindowFunc::BoolOr => self.extreme(from, to)?,
            WindowFunc::Sum | WindowFunc::Avg | WindowFunc::Aggregate(_) => self.total(from, to)?,
            _ => None,
        })
    }

    fn extreme(&mut self, from: usize, to: usize) -> Result<WindowValue, String> {
        let Some(field) = self.spec.argument.as_ref() else { return Ok(None) };
        if from < self.from || to < self.to || from > self.to {
            self.best.clear();
            self.best_keys.clear();
            self.to = from;
        }
        let wanted = if self.spec.func.takes_least() { std::cmp::Ordering::Less } else { std::cmp::Ordering::Greater };
        for at in self.to..to {
            crate::core::cancel::turn(32)?;
            let Some(new) = self.cells[at] else { continue };
            // Of texts equal but for their case the last is given, as in
            // PostgreSQL.
            if let Some(strength) = self.spec.collation {
                let key = crate::core::rql::collation::key_bytes(new, strength);
                while self.best_keys.back().is_some_and(|old| *old == key || key.cmp(old) == wanted) {
                    self.best.pop_back();
                    self.best_keys.pop_back();
                }
                self.best.push_back(at);
                self.best_keys.push_back(key);
                continue;
            }
            // Of equal values the first stays ahead: they may be written
            // differently (1.5, 1.50).
            while let Some(old) = self.best.back().and_then(|b| self.cells[*b])
                && crate::core::processor::concurrent_processor::compare_bytes_as_type(field.db_type.clone(), new, old) == wanted
            {
                self.best.pop_back();
            }
            self.best.push_back(at);
        }
        (self.from, self.to) = (from, to);
        while self.best.front().is_some_and(|b| *b < from) {
            self.best.pop_front();
            self.best_keys.pop_front();
        }
        Ok(self.best.front().and_then(|b| self.cells[*b]).map(copied))
    }

    fn total(&mut self, from: usize, to: usize) -> Result<WindowValue, String> {
        let (Some(field), Some(func), Some(fresh), Some((sum, exact))) =
            (self.spec.argument.as_ref(), self.spec.func.folded(), self.fresh.as_ref(), self.sum.as_mut())
        else {
            return Ok(None);
        };
        let ty = Some(&field.db_type);
        // A list holds its NULLs.
        let collects = func.collects();
        if collects
            && (from, to) == (self.from, self.to)
            && let Some(list) = &self.list
        {
            // Each row has a copy of its own.
            return Ok(list.as_deref().map(copied));
        }
        if from < self.from || to < self.to || (!*exact && from != self.from) {
            *sum = fresh.clone();
            self.tails.clear();
            (self.turn, self.to) = (from, from);
        }
        for at in self.to..to {
            crate::core::cancel::turn(32)?;
            if collects || self.cells[at].is_some() {
                sum.accumulate(self.cells[at], ty);
            }
        }
        (self.from, self.to) = (from, to);
        if collects {
            let list = finish_sum(sum, func, self.spec)?;
            self.list = Some(list.clone());
            return Ok(list);
        }
        if from > self.turn {
            // Past the rows the tails cover: tails of what the sum holds, and
            // a new sum. Each row is turned over once.
            self.tails.clear();
            let made = (to - from) * std::mem::size_of::<crate::core::rql::aggregate::Acc>();
            self.room.reach((std::mem::size_of_val(self.cells.as_slice()) + made) as u64)?;
            let mut tail = fresh.clone();
            for at in (from..to).rev() {
                crate::core::cancel::turn(32)?;
                if self.cells[at].is_some() {
                    tail.accumulate(self.cells[at], ty);
                }
                self.tails.push(tail.clone());
            }
            self.tails.reverse();
            self.tails_from = from;
            self.turn = to;
            *sum = fresh.clone();
        }
        if from == self.turn {
            return finish_sum(sum, func, self.spec);
        }
        let mut whole = self.tails[from - self.tails_from].clone();
        whole.merge(sum);
        finish_sum(&whole, func, self.spec)
    }
}

/// The aggregate `spec` folds over a frame, and its fold over no rows; `None`
/// for a function that is no such aggregate.
fn new_fold(spec: &WindowSpec) -> Option<(AggFunc, crate::core::rql::aggregate::Acc)> {
    use crate::core::rql::aggregate::Acc;
    let func = spec.func.folded()?;
    let mut acc = Acc::new(func, spec.argument.as_ref());
    if let Acc::Collect { delimiter, elem, .. } = &mut acc {
        delimiter.clone_from(&spec.delimiter);
        // By this name a list knows that its values are whole rows.
        if spec.whole_rows
            && let Some(elem) = elem
        {
            elem.name = "__rdb_row_json".to_string();
        }
    }
    Some((func, acc))
}

/// An `ORDER BY` key's value, for a `RANGE` offset: exact for integers and
/// `numeric` (at the column's scale), a double for floats, microseconds for
/// a date or a timestamp.
#[derive(Debug, Clone, Copy, PartialEq)]
enum RangeKey {
    Exact(i128, u32),
    Float(f64),
    /// `true` for a `timestamptz`, whose days are those of the session's zone.
    Time(i64, bool),
    /// A `time`, in microseconds of its day.
    Clock(i128),
    /// An `interval`, as intervals are ordered.
    Span(i128),
}

impl RangeKey {
    /// `self + delta` (in whole units of the key), as the same kind.
    fn shifted(self, delta: i128) -> RangeKey {
        match self {
            RangeKey::Exact(v, s) => RangeKey::Exact(v.saturating_add(delta.saturating_mul(10i128.saturating_pow(s))), s),
            RangeKey::Float(f) => RangeKey::Float(f + delta as f64),
            // (An interval moves these.)
            RangeKey::Time(..) | RangeKey::Clock(_) | RangeKey::Span(_) => self,
        }
    }

    /// `self` moved by `part`, or back by it.
    fn moved_a_part(self, part: Part, back: bool) -> RangeKey {
        match (self, part) {
            (RangeKey::Exact(v, s), Part::Exact { units, scale }) => {
                let delta = units.saturating_mul(10i128.saturating_pow(s.saturating_sub(scale)));
                RangeKey::Exact(if back { v.saturating_sub(delta) } else { v.saturating_add(delta) }, s)
            }
            (RangeKey::Float(f), part) => RangeKey::Float(if back { f - part.as_f64() } else { f + part.as_f64() }),
            (other, _) => other,
        }
    }

    /// A time moved by `span`, or back by it. Past the last a timestamp can
    /// be, it is past every key.
    fn moved(self, span: Interval, back: bool) -> RangeKey {
        let by = |v: i128, delta: i128| if back { v - delta } else { v + delta };
        let (us, zoned) = match self {
            RangeKey::Time(us, zoned) => (us, zoned),
            // A time is moved by the interval's hours alone, and not into
            // another day.
            RangeKey::Clock(us) => return RangeKey::Clock(by(us, i128::from(span.micros))),
            RangeKey::Span(us) => return RangeKey::Span(by(us, crate::core::pg_types::interval_sort_key(span))),
            _ => return self,
        };
        let end = if back { i64::MIN } else { i64::MAX };
        let zone = if zoned { crate::core::session_zone::current() } else { Default::default() };
        let moved = if back { span.negated() } else { Some(span) }
            .and_then(|span| crate::core::rql::zoned::add_interval(us, span, zone).ok())
            .unwrap_or(end);
        RangeKey::Time(moved, zoned)
    }

    fn cmp(&self, other: &RangeKey) -> std::cmp::Ordering {
        match (self, other) {
            (RangeKey::Exact(a, _), RangeKey::Exact(b, _)) => a.cmp(b),
            (RangeKey::Time(a, _), RangeKey::Time(b, _)) => a.cmp(b),
            (RangeKey::Clock(a), RangeKey::Clock(b)) | (RangeKey::Span(a), RangeKey::Span(b)) => a.cmp(b),
            // NaN is above every number and equal to itself, as it sorts.
            (RangeKey::Float(a), RangeKey::Float(b)) => a.partial_cmp(b).unwrap_or_else(|| a.is_nan().cmp(&b.is_nan())),
            _ => std::cmp::Ordering::Equal,
        }
    }
}

/// `row`'s key on `field` for a `RANGE` offset; `None` for NULL. Refused for
/// a type with no `+` an offset could use, as PostgreSQL refuses it. A
/// `numeric` is given with `scale` digits after its point, or its column's.
fn range_key(row: &Row, field: &SchemaField, scale: u32) -> Result<Option<RangeKey>, String> {
    let Some(col) = row
        .columns
        .iter()
        .find(|c| u64::from(c.schema_id) == field.write_order)
        .filter(|c| c.column_type != DbType::NULL)
    else {
        return Ok(None);
    };
    let b = col.data.into_slice();
    let int = |n: usize| -> Option<i128> {
        let mut buf = [0u8; 16];
        buf[..n].copy_from_slice(b.get(..n)?);
        // Sign-extend.
        if n < 16 && b[n - 1] & 0x80 != 0 && !matches!(field.db_type, DbType::U8 | DbType::U16 | DbType::U32 | DbType::U64) {
            for x in &mut buf[n..] {
                *x = 0xFF;
            }
        }
        Some(i128::from_le_bytes(buf))
    };
    let key = match field.db_type {
        DbType::I8 | DbType::U8 => int(1).map(|v| RangeKey::Exact(v, 0)),
        DbType::I16 | DbType::U16 => int(2).map(|v| RangeKey::Exact(v, 0)),
        DbType::I32 | DbType::U32 => int(4).map(|v| RangeKey::Exact(v, 0)),
        DbType::I64 | DbType::U64 => int(8).map(|v| RangeKey::Exact(v, 0)),
        DbType::I128 => int(16).map(|v| RangeKey::Exact(v, 0)),
        DbType::DATE => b.get(..4).map(|x| {
            let days = i32::from_be_bytes(x.try_into().expect("four"));
            RangeKey::Time(crate::core::date_input::day_start_us(days), false)
        }),
        DbType::DATETIME | DbType::TIMESTAMP => b.get(..8).map(|x| {
            let zoned = field.db_type == DbType::DATETIME && !field.without_time_zone;
            RangeKey::Time(i64::from_le_bytes(x.try_into().expect("eight")), zoned)
        }),
        DbType::TIME => b.get(..8).map(|x| RangeKey::Clock(i64::from_be_bytes(x.try_into().expect("eight")).into())),
        DbType::INTERVAL => {
            crate::core::pg_types::decode_interval(b).map(|span| RangeKey::Span(crate::core::pg_types::interval_sort_key(span)))
        }
        DbType::F32 => b.get(..4).map(|x| RangeKey::Float(f32::from_le_bytes(x.try_into().expect("four")) as f64)),
        DbType::F64 => b.get(..8).map(|x| RangeKey::Float(f64::from_le_bytes(x.try_into().expect("eight")))),
        DbType::DECIMAL => {
            let column = field.scale.unwrap_or(crate::core::value_codec::DECIMAL_SCALE);
            let scale = scale.max(column);
            crate::core::value_codec::split_decimal_cell(b).map(|(v, own)| {
                let own = own.unwrap_or(column);
                let v = if own <= scale { v.saturating_mul(10i128.pow(scale - own)) } else { v / 10i128.pow(own - scale) };
                RangeKey::Exact(v, scale)
            })
        }
        ref other => {
            return Err(format!(
                "RANGE with offset PRECEDING/FOLLOWING is not supported for column type {}",
                crate::core::rql::set_ops::type_display(other)
            ))
        }
    };
    Ok(key)
}

/// The frame's row range within the sorted partition, as inclusive positions.
///
/// `lo > hi` means the frame is empty, which is a real outcome — `ROWS BETWEEN
/// 3 FOLLOWING AND 5 FOLLOWING` near the end of a partition contains nothing.
fn frame_range(
    spec: &WindowSpec,
    position: usize,
    count: usize,
    ctx: &FrameCtx<'_>,
) -> Result<(usize, usize), String> {
    if !spec.func.honours_frame() {
        return Ok((0, count.saturating_sub(1)));
    }
    if count == 0 {
        return Ok((1, 0));
    }
    let last = count - 1;

    // In RANGE and GROUPS mode a bound at the current row reaches the ends
    // of its peer group: the rows that tie with it on the ORDER BY key are
    // part of the same step. That is the difference between a running total
    // that jumps at each distinct value and one that jumps at each row.
    let peer_start = |from: usize| -> usize { (ctx.ranks[from].1 - 1).max(0) as usize };
    let peer_finish = |from: usize| -> usize { ctx.peer_end[from].saturating_sub(1).max(from) };

    let group_of = |p: usize| (ctx.ranks[p].2 - 1).max(0) as usize;
    let groups = (spec.frame.mode == FrameMode::Groups).then_some(ctx.groups.as_slice());

    // RANGE with an offset: the first position at or past a value, and the
    // last at or before one, in the key's sort direction; `None` when no
    // position is. The keys are sorted, so each is looked up by halves. NULLs
    // lie before or after every value, and an unbounded end takes them in. A
    // NULL current key frames its NULL peers, as PostgreSQL's does: a start
    // bound takes the group's first position and an end bound its last
    // (taking the first for both framed a NULL row as itself alone).
    let descending = spec.order_by.first().is_some_and(|(_, d, _)| *d);
    let range_bound = |bound: FrameBound, is_start: bool| -> Option<usize> {
        let keys = ctx.keys.expect("computed for an offset");
        let Some(current) = keys[position] else {
            return Some(if is_start { peer_start(position) } else { peer_finish(position) });
        };
        // The value that far along the sort order from the current one.
        let target = match bound {
            FrameBound::Preceding(n) => current.shifted(if descending { n as i128 } else { -(n as i128) }),
            FrameBound::Following(n) => current.shifted(if descending { -(n as i128) } else { n as i128 }),
            FrameBound::PrecedingBy(span) => current.moved(span, !descending),
            FrameBound::FollowingBy(span) => current.moved(span, descending),
            FrameBound::PrecedingPart(part) => current.moved_a_part(part, !descending),
            FrameBound::FollowingPart(part) => current.moved_a_part(part, descending),
            _ => current,
        };
        let after = |k: &RangeKey| {
            let o = k.cmp(&target);
            if descending { o.reverse() } else { o }
        };
        let (first, end) = ctx.valued;
        let past = |stop: std::cmp::Ordering| {
            first
                + keys[first..end].partition_point(|k| {
                    k.as_ref().is_some_and(|k| {
                        let o = after(k);
                        o == std::cmp::Ordering::Less || o == std::cmp::Ordering::Equal && stop == std::cmp::Ordering::Greater
                    })
                })
        };
        if is_start {
            Some(past(std::cmp::Ordering::Equal))
        } else {
            past(std::cmp::Ordering::Greater).checked_sub(1)
        }
    };

    let lo = match spec.frame.start {
        FrameBound::UnboundedPreceding => 0,
        FrameBound::CurrentRow => match spec.frame.mode {
            FrameMode::Rows => position,
            FrameMode::Range | FrameMode::Groups => peer_start(position),
        },
        FrameBound::Preceding(n) => match (spec.frame.mode, &groups) {
            (FrameMode::Groups, Some(g)) => g[group_of(position).saturating_sub(n as usize)].0,
            (FrameMode::Range, _) => range_bound(spec.frame.start, true).unwrap_or(count),
            _ => position.saturating_sub(n as usize),
        },
        FrameBound::Following(n) => match (spec.frame.mode, &groups) {
            (FrameMode::Groups, Some(g)) => match g.get(group_of(position) + n as usize) {
                Some(b) => b.0,
                None => count,
            },
            (FrameMode::Range, _) => range_bound(spec.frame.start, true).unwrap_or(count),
            _ => position.saturating_add(n as usize),
        },
        FrameBound::PrecedingBy(_) | FrameBound::FollowingBy(_) | FrameBound::PrecedingPart(_) | FrameBound::FollowingPart(_) => {
            range_bound(spec.frame.start, true).unwrap_or(count)
        }
        FrameBound::UnboundedFollowing => count,
    };
    let hi: Option<usize> = match spec.frame.end {
        FrameBound::UnboundedPreceding => None,
        FrameBound::CurrentRow => Some(match spec.frame.mode {
            FrameMode::Rows => position,
            FrameMode::Range | FrameMode::Groups => peer_finish(position),
        }),
        FrameBound::Preceding(n) => match (spec.frame.mode, &groups) {
            (FrameMode::Groups, Some(g)) => group_of(position).checked_sub(n as usize).map(|i| g[i].1),
            (FrameMode::Range, _) => range_bound(spec.frame.end, false),
            _ => position.checked_sub(n as usize),
        },
        FrameBound::Following(n) => match (spec.frame.mode, &groups) {
            (FrameMode::Groups, Some(g)) => Some(g[(group_of(position) + n as usize).min(g.len() - 1)].1),
            (FrameMode::Range, _) => range_bound(spec.frame.end, false),
            _ => Some((position + n as usize).min(last)),
        },
        FrameBound::PrecedingBy(_) | FrameBound::FollowingBy(_) | FrameBound::PrecedingPart(_) | FrameBound::FollowingPart(_) => {
            range_bound(spec.frame.end, false)
        }
        FrameBound::UnboundedFollowing => Some(last),
    };
    let Some(hi) = hi else { return Ok((1, 0)) };
    if lo >= count {
        return Ok((1, 0));
    }
    Ok((lo, hi.min(last)))
}

/// The argument column's bytes for one row, or `None` when it holds nothing.
fn argument_bytes(rows: &[Row], index: usize, spec: &WindowSpec) -> Option<Vec<u8>> {
    argument_cell(rows, index, spec).map(copied)
}

/// A value of the partition as an answer's own. A frame of long values copies
/// each of them, and so does each row that shows one.
fn copied(bytes: &[u8]) -> Vec<u8> {
    crate::core::cancel::must_turn(bytes.len());
    bytes.to_vec()
}

fn argument_cell<'a>(rows: &'a [Row], index: usize, spec: &WindowSpec) -> Option<&'a [u8]> {
    let field = spec.argument.as_ref()?;
    let column = rows[index]
        .columns
        .iter()
        .find(|c| u64::from(c.schema_id) == field.write_order)?;
    // A NULL is typed NULL by the per-row retyping, while its bytes are the
    // type's zeroes: read as a value it was a 0 that counted towards an `AVG`.
    if column.column_type == DbType::NULL {
        return None;
    }
    // A text column's '' is a value, not a NULL: COUNT counts it and MIN
    // takes it, as PostgreSQL does.
    Some(column.data.into_slice())
}

/// The aggregate and value functions, over the rows the frame selected.
fn evaluate_over(
    rows: &[Row],
    frame: &[usize],
    spec: &WindowSpec,
    nth: usize,
) -> Result<WindowValue, String> {
    Ok(match spec.func {
        WindowFunc::Count => {
            let n = match spec.argument {
                // `COUNT(*)` counts rows; `COUNT(x)` counts non-NULL values.
                None => frame.len() as i64,
                Some(_) => frame
                    .iter()
                    .filter(|index| argument_bytes(rows, **index, spec).is_some())
                    .count() as i64,
            };
            Some(n.to_le_bytes().to_vec())
        }
        WindowFunc::FirstValue => frame
            .first()
            .and_then(|at| argument_bytes(rows, *at, spec)),
        WindowFunc::LastValue => frame.last().and_then(|at| argument_bytes(rows, *at, spec)),
        WindowFunc::NthValue => {
            // One-based, as in PostgreSQL.
            nth.checked_sub(1)
                .and_then(|at| frame.get(at))
                .and_then(|at| argument_bytes(rows, *at, spec))
        }
        WindowFunc::Min | WindowFunc::Max | WindowFunc::BoolAnd | WindowFunc::BoolOr => {
            let Some(field) = spec.argument.as_ref() else {
                return Ok(None);
            };
            if let Some(strength) = spec.collation {
                let wanted = if spec.func.takes_least() { std::cmp::Ordering::Less } else { std::cmp::Ordering::Greater };
                let mut best: Option<(Vec<u8>, &[u8])> = None;
                for cell in frame.iter().filter_map(|index| argument_cell(rows, *index, spec)) {
                    let key = crate::core::rql::collation::key_bytes(cell, strength);
                    if best.as_ref().is_none_or(|(old, _)| *old == key || key.cmp(old) == wanted) {
                        best = Some((key, cell));
                    }
                }
                return Ok(best.map(|(_, cell)| cell.to_vec()));
            }
            let mut best: Option<Vec<u8>> = None;
            for index in frame {
                let Some(bytes) = argument_bytes(rows, *index, spec) else {
                    continue;
                };
                best = Some(match best {
                    None => bytes,
                    Some(current) => {
                        let ord =
                            crate::core::processor::concurrent_processor::compare_bytes_as_type(
                                field.db_type.clone(),
                                &bytes,
                                &current,
                            );
                        let takes = if spec.func.takes_least() {
                            ord == std::cmp::Ordering::Less
                        } else {
                            ord == std::cmp::Ordering::Greater
                        };
                        if takes { bytes } else { current }
                    }
                });
            }
            best
        }
        WindowFunc::Sum | WindowFunc::Avg | WindowFunc::Aggregate(_) => fold(rows, frame, spec)?,
        // Handled by the caller, which addresses the partition rather than the
        // frame.
        _ => None,
    })
}

/// `SUM`, `AVG` and the aggregates folded as they are, over a frame.
///
/// Folded by the grouped aggregate's own accumulator, so the two cannot
/// disagree: exact types total in an `i128` and raise `bigint out of range` /
/// `numeric field overflow` when the answer leaves the result type, an exact
/// `AVG` rounds half away from zero at `AggFunc::decimal_output_scale`, and
/// floats total in an `f64`. An all-NULL or empty frame is NULL.
///
/// This used to be a second implementation that answered NULL on overflow and
/// truncated its average — two silent differences from `SUM(x)`/`AVG(x)`.
fn fold(rows: &[Row], frame: &[usize], spec: &WindowSpec) -> Result<WindowValue, String> {
    let Some(field) = spec.argument.as_ref() else {
        return Ok(None);
    };
    let Some((func, mut acc)) = new_fold(spec) else {
        return Ok(None);
    };
    for index in frame {
        let cell = argument_cell(rows, *index, spec);
        // A list holds its NULLs.
        if cell.is_some() || func.collects() {
            acc.accumulate(cell, Some(&field.db_type));
        }
    }
    finish_sum(&acc, func, spec)
}

/// The value of what a frame's rows were folded into.
fn finish_sum(acc: &crate::core::rql::aggregate::Acc, func: AggFunc, spec: &WindowSpec) -> Result<WindowValue, String> {
    if func == AggFunc::Avg && exact_avg(spec) {
        if let crate::core::rql::aggregate::Acc::ExactSum { .. } = acc {
            return Ok(acc
                .pg_avg()?
                .map(|(v, scale)| crate::core::value_codec::decimal_cell_with_scale(v, scale)));
        }
    }
    acc.finish_nullable(func, &spec.value_type())
}

/// Whether a window AVG is exact, a numeric (over an integer or a numeric
/// argument), rather than a float's.
fn exact_avg(spec: &WindowSpec) -> bool {
    spec.value_type() == DbType::DECIMAL
}

/// Splits a trailing alias off a window item.
fn split_alias(item: &str) -> (&str, Option<String>) {
    // The last `)` outside quotes: an alias that is the expression's own
    // text (`AS "ROW_NUMBER() OVER (ORDER BY v, id)"`, the MySQL front end's
    // name for an unaliased item) holds parentheses of its own.
    let bytes = item.as_bytes();
    let mut close = None;
    let mut i = 0usize;
    while i < bytes.len() {
        if let Some(end) = crate::core::sql_scan::skip_quoted(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        if bytes[i] == b')' {
            close = Some(i);
        }
        i += 1;
    }
    let Some(close) = close else {
        return (item.trim(), None);
    };
    // Only an alias may follow the window clause. Anything else continues the
    // expression — `rank() OVER (…) BETWEEN 1 AND 2` was the window value
    // aliased `BETWEEN` — so the item is handed back whole, and `parse`
    // refuses the text after the `OVER (…)`.
    match crate::core::rql::lexer_query::trailing_alias(&item[close + 1..]) {
        Ok(alias) => (item[..close + 1].trim(), alias),
        Err(()) => (item.trim(), None),
    }
}

/// The parenthesis closing the one at `open`; one inside quotes counts for
/// nothing.
fn matching_paren(text: &str, open: usize) -> Option<usize> {
    crate::core::rql::expr::matching_paren(text, open)
}

/// Finds a keyword phrase, tolerating any whitespace between its words.
fn find_word(upper: &str, phrase: &str) -> Option<usize> {
    let words: Vec<&str> = phrase.split(' ').collect();
    let mut from = 0usize;
    while let Some(at) = upper[from..].find(words[0]) {
        let start = from + at;
        let mut cursor = start + words[0].len();
        let mut ok = start == 0 || !upper.as_bytes()[start - 1].is_ascii_alphanumeric();
        for word in &words[1..] {
            let rest = &upper[cursor..];
            let trimmed = rest.trim_start();
            if trimmed.len() == rest.len() || !trimmed.starts_with(word) {
                ok = false;
                break;
            }
            cursor += (rest.len() - trimmed.len()) + word.len();
        }
        if ok {
            return Some(start);
        }
        from = start + words[0].len();
    }
    None
}
