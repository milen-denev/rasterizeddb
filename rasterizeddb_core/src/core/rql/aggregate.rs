//! Aggregate functions, `GROUP BY` and `HAVING`.
//!
//! Aggregation runs *after* the scan, as a fold over the rows it produced.
//! Nothing about storage changes: the planner adds the grouping keys and the
//! aggregate arguments to the set of columns fetched, and the rows come back
//! through the ordinary path. That keeps the whole feature out of the hot scan
//! loop, at the cost of materialising the matched rows — which the row-mode
//! path already does.
//!
//! Ordering is the one thing an aggregate query cannot delegate. `ORDER BY`
//! normally sorts the scanned rows inside the engine, but here it has to sort
//! *groups*, which do not exist until the fold has run. So an aggregate query
//! sorts its own output and never reaches the scan's sorter.

use smallvec::SmallVec;

use crate::core::db_type::DbType;
use crate::core::row::row::{Column, Row};
use crate::core::row::schema::SchemaField;
use crate::core::value_codec::DECIMAL_SCALE;
#[cfg(test)]
use crate::core::value_codec;
use crate::memory_pool::{MEMORY_POOL, MemoryBlock};

mod cellwise;
use cellwise::{Cellwise, Input, Which};

tokio::task_local! {
    /// Set around a session the MySQL front end opens
    /// (`pgwire::proxied::BridgeOptions::lenient_booleans`): its statements
    /// may `sum`, `avg`, `min` and `max` a boolean, as MySQL does, where
    /// PostgreSQL has no such aggregate ([`AggFunc::check_argument`]).
    pub(crate) static MYSQL_BOOLEAN_AGGREGATES: ();
}

/// Whether this session's statements may: the MySQL front end's is here, or
/// on a node that told this one (`statement_clock::lenient_booleans`).
pub(crate) fn booleans_are_numbers() -> bool {
    MYSQL_BOOLEAN_AGGREGATES.try_with(|_| ()).is_ok() || crate::core::statement_clock::lenient_booleans()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AggFunc {
    Count,
    Sum,
    Min,
    Max,
    Avg,
    /// `stddev`, `stddev_samp`, `stddev_pop`, `variance`, `var_samp` and
    /// `var_pop`: each its own variant so the column is labelled as written,
    /// as PostgreSQL labels it. [`AggFunc::moments`] says which they are.
    Stddev,
    StddevSamp,
    StddevPop,
    Variance,
    VarSamp,
    VarPop,
    /// `string_agg(text, delimiter [ORDER BY …])`: the non-NULL values joined.
    StringAgg,
    /// `array_agg(x [ORDER BY …])`: every value, NULL included, as an array.
    ArrayAgg,
    /// `json_agg` and `jsonb_agg`: every value, NULL as `null`, as a JSON
    /// array.
    JsonAgg,
    JsonbAgg,
    /// `bool_and`, `bool_or` and `every` (`bool_and` by another name): over
    /// the non-NULL values.
    BoolAnd,
    BoolOr,
    Every,
    /// `percentile_cont(f) WITHIN GROUP (ORDER BY x)`: the value at fraction
    /// `f` of the ordered non-NULL values, interpolated between the two
    /// around it, as `double precision`. Read as
    /// `percentile_cont(x, f ORDER BY x)` (`sql_scan::within_group`), the
    /// fraction in [`AggCall::delimiter`]'s place.
    PercentileCont,
    /// `percentile_disc(f) WITHIN GROUP (ORDER BY x)`: the first ordered
    /// value whose position reaches fraction `f`, of `x`'s own type.
    PercentileDisc,
    /// `mode() WITHIN GROUP (ORDER BY x)`: the most frequent non-NULL value,
    /// the first in the order among equally frequent ones, as PostgreSQL
    /// picks. Read as `mode(x ORDER BY x)`.
    Mode,
    /// `any_value(x)`: the first non-NULL value the fold meets.
    AnyValue,
    /// `bit_and`, `bit_or`, `bit_xor`: over the non-NULL integers or bit
    /// strings.
    BitAnd,
    BitOr,
    BitXor,
}

impl AggFunc {
    pub fn parse(name: &str) -> Option<Self> {
        Some(match name.to_ascii_uppercase().as_str() {
            "COUNT" => AggFunc::Count,
            "SUM" => AggFunc::Sum,
            "MIN" => AggFunc::Min,
            "MAX" => AggFunc::Max,
            "AVG" => AggFunc::Avg,
            "STDDEV" => AggFunc::Stddev,
            "STDDEV_SAMP" => AggFunc::StddevSamp,
            "STDDEV_POP" => AggFunc::StddevPop,
            "VARIANCE" => AggFunc::Variance,
            "VAR_SAMP" => AggFunc::VarSamp,
            "VAR_POP" => AggFunc::VarPop,
            "STRING_AGG" => AggFunc::StringAgg,
            "PERCENTILE_CONT" => AggFunc::PercentileCont,
            "PERCENTILE_DISC" => AggFunc::PercentileDisc,
            "MODE" => AggFunc::Mode,
            "ARRAY_AGG" => AggFunc::ArrayAgg,
            "JSON_AGG" => AggFunc::JsonAgg,
            "JSONB_AGG" => AggFunc::JsonbAgg,
            "BOOL_AND" => AggFunc::BoolAnd,
            "BOOL_OR" => AggFunc::BoolOr,
            "EVERY" => AggFunc::Every,
            "ANY_VALUE" => AggFunc::AnyValue,
            "BIT_AND" => AggFunc::BitAnd,
            "BIT_OR" => AggFunc::BitOr,
            "BIT_XOR" => AggFunc::BitXor,
            _ => return None,
        })
    }

    /// For the dispersion aggregates, `(variance, sample)`: a variance rather
    /// than its square root, divided by `n - 1` rather than `n`.
    pub fn moments(&self) -> Option<(bool, bool)> {
        Some(match self {
            AggFunc::Stddev | AggFunc::StddevSamp => (false, true),
            AggFunc::StddevPop => (false, false),
            AggFunc::Variance | AggFunc::VarSamp => (true, true),
            AggFunc::VarPop => (true, false),
            _ => return None,
        })
    }

    /// The aggregates that keep every value, in order, until the group is
    /// done ([`Acc::Collect`]); the only ones an `ORDER BY` inside the call
    /// changes.
    pub fn collects(&self) -> bool {
        matches!(
            self,
            AggFunc::StringAgg
                | AggFunc::ArrayAgg
                | AggFunc::JsonAgg
                | AggFunc::JsonbAgg
                | AggFunc::PercentileCont
                | AggFunc::PercentileDisc
                | AggFunc::Mode
        )
    }

    /// Whether an `ORDER BY` inside the call says anything: a collecting
    /// aggregate's order, or which value `any_value` gives.
    pub(crate) fn reads_order(&self) -> bool {
        self.collects() || *self == AggFunc::AnyValue
    }

    /// Whether this call keeps its values until the group is done:
    /// `any_value(x ORDER BY y)` does, `any_value(x)` holds one.
    fn keeps_values(&self, call: Option<&AggCall>) -> bool {
        self.collects() || *self == AggFunc::AnyValue && call.is_some_and(|c| !c.order.is_empty())
    }

    /// [`Self::check_argument`], of an argument written as `written`: the
    /// `max` that stands for a key a grouping set leaves out reads no value,
    /// and is a NULL of any type (`ROLLUP` over a boolean was refused).
    pub fn check_argument_as_written(&self, arg: Option<&SchemaField>, written: &str) -> Result<(), String> {
        if *self == AggFunc::Max && crate::core::rql::grouping_sets::absent_key(written).is_some() {
            return Ok(());
        }
        self.check_argument(arg)
    }

    /// Refuses an aggregate over a type PostgreSQL has no such aggregate
    /// for (42883): `sum` and `avg` over a legacy `CHAR` or text, `sum`,
    /// `avg`, `min`, `max` over a boolean or a document, and the rest below. They folded nothing (its four bytes are no number) and
    /// answered NULL.
    pub fn check_argument(&self, arg: Option<&SchemaField>) -> Result<(), String> {
        // `string_agg` joins text (PostgreSQL's other form joins bytea), and
        // the boolean aggregates read booleans: anything else has no such
        // function, 42883.
        if let Some(f) = arg {
            let shown = || crate::core::value_codec::pg_input_type_name(&f.db_type);
            match self {
                AggFunc::BitAnd | AggFunc::BitOr | AggFunc::BitXor
                    if !matches!(
                        f.db_type,
                        DbType::I8 | DbType::U8 | DbType::I16 | DbType::U16 | DbType::I32 | DbType::U32 | DbType::I64
                            | DbType::U64 | DbType::BIT | DbType::VARBIT
                    ) =>
                {
                    return Err(format!("function {}({}) does not exist", self.name(), shown()));
                }
                AggFunc::StringAgg if !matches!(f.db_type, DbType::STRING | DbType::CHAR | DbType::BYTEA) => {
                    return Err(format!("function string_agg({}, unknown) does not exist", shown()));
                }
                // Interpolation needs a number (PostgreSQL also takes an
                // interval, which this does not).
                AggFunc::PercentileCont
                    if !matches!(
                        f.db_type,
                        DbType::I8 | DbType::U8 | DbType::I16 | DbType::U16 | DbType::I32 | DbType::U32 | DbType::I64
                            | DbType::U64 | DbType::F32 | DbType::F64 | DbType::DECIMAL
                    ) =>
                {
                    return Err(format!("function percentile_cont(double precision ORDER BY {}) does not exist", shown()));
                }
                AggFunc::BoolAnd | AggFunc::BoolOr | AggFunc::Every if f.db_type != DbType::BOOL => {
                    return Err(format!("function {}({}) does not exist", self.name(), shown()));
                }
                // pgvector has no `sum` or `avg` of a `sparsevec`; the
                // exact accumulator answered NULL over one.
                AggFunc::Sum | AggFunc::Avg if f.db_type == DbType::SPARSEVEC => {
                    return Err(format!("function {}(sparsevec) does not exist", self.name()));
                }
                // Text is no number: `sum` and `avg` answered NULL over it.
                AggFunc::Sum | AggFunc::Avg if f.db_type == DbType::STRING => {
                    return Err(format!("function {}({}) does not exist", self.name(), shown()));
                }
                // Nor is a date, a timestamp (summed as its microseconds), a
                // uuid, bytes or an address. (MySQL's `SUM(ts)` is a number.)
                AggFunc::Sum | AggFunc::Avg
                    if matches!(
                        f.db_type,
                        DbType::DATE | DbType::DATETIME | DbType::TIMESTAMP | DbType::UUID | DbType::BYTEA | DbType::INET | DbType::CIDR
                            | DbType::ARRAY
                    ) && !crate::core::statement_clock::front_end() =>
                {
                    let ty = match f.db_type {
                        DbType::DATETIME if !f.without_time_zone => "timestamp with time zone",
                        DbType::DATETIME | DbType::TIMESTAMP => "timestamp without time zone",
                        _ => shown(),
                    };
                    return Err(format!("function {}({ty}) does not exist", self.name()));
                }
                // PostgreSQL's are of the interval a time is cast to; a NULL
                // was answered.
                AggFunc::Sum | AggFunc::Avg if f.db_type == DbType::TIME && !crate::core::statement_clock::front_end() => {
                    return Err(format!("0A000: {0}() of a time is not supported: cast it, as in {0}(t::interval)", self.name()));
                }
                // PostgreSQL has no `sum`, `avg`, `min` or `max` of a
                // boolean (`bool_and`, `bool_or` and `count(*) FILTER` are
                // its forms); these answered a number and a boolean. MySQL
                // has them — its BOOLEAN is TINYINT(1), and `SUM(active)`
                // is how it counts — so a statement its front end sends keeps
                // them ([`booleans_are_numbers`]).
                AggFunc::Sum | AggFunc::Avg | AggFunc::Min | AggFunc::Max
                    if f.db_type == DbType::BOOL && !booleans_are_numbers() =>
                {
                    return Err(format!("function {}(boolean) does not exist", self.name()));
                }
                // A document is no number and has no order PostgreSQL will
                // aggregate by: `sum` and `avg` answered NULL over one, and
                // `min` and `max` a document picked by its bytes.
                AggFunc::Sum | AggFunc::Avg | AggFunc::Min | AggFunc::Max
                    if matches!(f.db_type, DbType::JSONB | DbType::JSON | DbType::JSONTEXT) || f.literal_type() == DbType::JSONTEXT =>
                {
                    let document = if f.db_type == DbType::JSONB { "jsonb" } else { "json" };
                    return Err(format!("function {}({}) does not exist", self.name(), document));
                }
                _ => {}
            }
        }
        if matches!(self, AggFunc::Sum | AggFunc::Avg) && arg.is_some_and(|f| f.db_type == DbType::CHAR) {
            return Err(format!("function {}(character) does not exist", self.name()));
        }
        // The dispersion aggregates exist for numbers only.
        if self.moments().is_some() {
            if let Some(f) = arg {
                let number = matches!(
                    f.db_type,
                    DbType::I8
                        | DbType::I16
                        | DbType::I32
                        | DbType::I64
                        | DbType::I128
                        | DbType::U8
                        | DbType::U16
                        | DbType::U32
                        | DbType::U64
                        | DbType::U128
                        | DbType::DECIMAL
                        | DbType::F32
                        | DbType::F64
                );
                if !number {
                    let name = match f.db_type {
                        DbType::STRING => "text".to_string(),
                        DbType::BOOL => "boolean".to_string(),
                        DbType::DATETIME if f.without_time_zone => "timestamp without time zone".to_string(),
                        DbType::DATETIME => "timestamp with time zone".to_string(),
                        DbType::TIMESTAMP => "timestamp without time zone".to_string(),
                        ref t => t.to_string().to_lowercase(),
                    };
                    return Err(format!("function {}({}) does not exist", self.name(), name));
                }
            }
        }
        Ok(())
    }

    pub fn name(&self) -> &'static str {
        match self {
            AggFunc::Count => "count",
            AggFunc::Sum => "sum",
            AggFunc::Min => "min",
            AggFunc::Max => "max",
            AggFunc::Avg => "avg",
            AggFunc::Stddev => "stddev",
            AggFunc::StddevSamp => "stddev_samp",
            AggFunc::StddevPop => "stddev_pop",
            AggFunc::Variance => "variance",
            AggFunc::VarSamp => "var_samp",
            AggFunc::VarPop => "var_pop",
            AggFunc::StringAgg => "string_agg",
            AggFunc::PercentileCont => "percentile_cont",
            AggFunc::PercentileDisc => "percentile_disc",
            AggFunc::Mode => "mode",
            AggFunc::ArrayAgg => "array_agg",
            AggFunc::JsonAgg => "json_agg",
            AggFunc::JsonbAgg => "jsonb_agg",
            AggFunc::BoolAnd => "bool_and",
            AggFunc::BoolOr => "bool_or",
            AggFunc::Every => "every",
            AggFunc::AnyValue => "any_value",
            AggFunc::BitAnd => "bit_and",
            AggFunc::BitOr => "bit_or",
            AggFunc::BitXor => "bit_xor",
        }
    }

    /// The type this function produces over an argument of `arg`.
    ///
    /// Follows Postgres where it costs nothing: `COUNT` is always `bigint`, and
    /// `SUM`/`AVG` over an exact type stay exact rather than falling back to
    /// floating point, which would quietly lose cents on a money column.
    ///
    /// `SUM` is PostgreSQL's, exactly: `sum(int2)` and `sum(int4)` are
    /// `bigint`, `sum(int8)` and `sum(numeric)` are `numeric`, `sum(float4)` is
    /// `float4` and `sum(float8)` is `float8`. The engine's own widths map to
    /// the nearest PostgreSQL type — `I8`/`U8` to `int2`, `U16` to `int4`, so
    /// `bigint`; `U32` to `int8` and `U64`/`I128`/`U128` past it, so `numeric`.
    /// (`sum(bigint)` used to stay `bigint` here and raise `bigint out of
    /// range` past `i64`; a client decoding it as `numeric` now gets the exact
    /// total.) A `numeric` total past what the engine's `i128` holds is
    /// `numeric field overflow`.
    pub fn result_type(&self, arg: Option<&DbType>) -> DbType {
        match self {
            AggFunc::Count => DbType::I64,
            AggFunc::Min | AggFunc::Max | AggFunc::AnyValue | AggFunc::BitAnd | AggFunc::BitOr | AggFunc::BitXor => {
                arg.cloned().unwrap_or(DbType::I64)
            }
            AggFunc::Sum => match arg {
                Some(DbType::INTERVAL) => DbType::INTERVAL,
                Some(DbType::VECTOR) => DbType::VECTOR,
                Some(DbType::HALFVEC) => DbType::HALFVEC,
                Some(DbType::F32) => DbType::F32,
                Some(DbType::F64) => DbType::F64,
                Some(
                    DbType::I8
                    | DbType::U8
                    | DbType::I16
                    | DbType::U16
                    | DbType::I32
                    | DbType::BOOL,
                ) => DbType::I64,
                Some(_) => DbType::DECIMAL,
                // `COUNT(*)`'s shape; a `SUM` always has an argument.
                None => DbType::I64,
            },
            // `double precision` over a float, `numeric` over anything exact.
            AggFunc::Avg
            | AggFunc::Stddev
            | AggFunc::StddevSamp
            | AggFunc::StddevPop
            | AggFunc::Variance
            | AggFunc::VarSamp
            | AggFunc::VarPop => match arg {
                Some(DbType::F32) | Some(DbType::F64) => DbType::F64,
                Some(DbType::INTERVAL) if *self == AggFunc::Avg => DbType::INTERVAL,
                Some(DbType::VECTOR) if *self == AggFunc::Avg => DbType::VECTOR,
                Some(DbType::HALFVEC) if *self == AggFunc::Avg => DbType::HALFVEC,
                _ => DbType::DECIMAL,
            },
            AggFunc::StringAgg if arg == Some(&DbType::BYTEA) => DbType::BYTEA,
            AggFunc::StringAgg => DbType::STRING,
            AggFunc::PercentileCont => DbType::F64,
            AggFunc::PercentileDisc | AggFunc::Mode => arg.cloned().unwrap_or(DbType::F64),
            // One array type here, described as `text[]`; its text is
            // PostgreSQL's whatever the element type.
            AggFunc::ArrayAgg => DbType::ARRAY,
            // `json_agg` is `json`, its elements' text kept as each one's
            // own (a `json` value verbatim), as PostgreSQL's is; `jsonb_agg`
            // is `jsonb`.
            AggFunc::JsonAgg => DbType::JSONTEXT,
            AggFunc::JsonbAgg => DbType::JSONB,
            AggFunc::BoolAnd | AggFunc::BoolOr | AggFunc::Every => DbType::BOOL,
        }
    }

    /// The scale a `DECIMAL` result of this function over `arg` is stored at.
    ///
    /// `SUM`/`MIN`/`MAX` fold the argument's raw integers and so stay at its
    /// scale: a `NUMERIC(p, s)` column's `s` (the engine's when it declares
    /// none), and `0` for an integer — `sum(int8)` is a `numeric` with no
    /// fraction, as in PostgreSQL. `AVG` divides at [`AVG_SCALE`], or at the
    /// argument's scale when that is wider. pgwire's `select_scales` renders by
    /// this rule — the two must agree or the value is printed a power of ten
    /// away from itself.
    /// The scale a finished aggregate is read at when an expression reads
    /// it (`MIN(v) + 1`): [`Self::decimal_output_scale`], except that `SUM`,
    /// `MIN` and `MAX` of an unconstrained `NUMERIC` say none — their values,
    /// stored at the engine's nine places, have no declared scale, and are
    /// read with the places they need (`expr::pg_numeric`), as the column is.
    pub(crate) fn synthetic_scale(&self, arg: Option<&SchemaField>) -> Option<u32> {
        match (self, arg) {
            (AggFunc::Sum | AggFunc::Min | AggFunc::Max | AggFunc::AnyValue, Some(f)) if f.db_type == DbType::DECIMAL && f.scale.is_none() => {
                None
            }
            _ => Some(self.decimal_output_scale(arg)),
        }
    }

    pub fn decimal_output_scale(&self, arg: Option<&SchemaField>) -> u32 {
        let declared = match arg {
            Some(f) if f.db_type == DbType::DECIMAL => f.scale.unwrap_or(DECIMAL_SCALE),
            _ => 0,
        };
        match self {
            AggFunc::Avg => declared.max(AVG_SCALE),
            // Their cells carry their own display scale (`Acc::Moments`).
            f if f.moments().is_some() => declared.max(AVG_SCALE),
            _ => declared,
        }
    }
}

/// The scale an exact `AVG` divides at.
///
/// PostgreSQL's `numeric` division keeps at least sixteen significant digits
/// (`select_div_scale`), which for an average between 1 and 9999 is sixteen
/// places: `avg(1, 2, 2)` is `1.6666666666666667`. Its scale then varies with
/// the quotient's magnitude — twenty places below 1, twelve from 10⁴, eight
/// from 10⁸ — while a column here has one scale, so this is the common case's.
pub const AVG_SCALE: u32 = 16;

/// An aggregate argument evaluated per row.
#[derive(Debug, Clone)]
pub struct ArgExpression {
    pub expr: crate::core::rql::expr::Expr,
    /// The columns it reads, so the scan fetches them and the evaluator has a
    /// schema to tell a NULL from a zero.
    pub schema: Vec<SchemaField>,
}

/// The delimiter that says each value `string_agg` collects has its own with
/// it ([`with_delimiter`]). Of a DISTINCT the order of the pairs follows,
/// three letters a key: `v` for the value or `d` for the delimiter, `a` or `z`
/// for its direction, `f` or `l` for where a NULL goes.
pub(crate) const OWN_DELIMITERS: &str = "__rdb\u{1}own";

/// Where the delimiter of a value is NULL. It sorts behind every text, as a
/// NULL does.
const NO_DELIMITER: &str = "\u{10FFFF}\0";

/// A value for `string_agg` with the delimiter that goes before it, in one
/// text: the value, a zero byte, which no text holds, and the delimiter. They
/// sort as the pair does, and a DISTINCT tells pairs apart by both.
pub(crate) fn with_delimiter(value: &str, delimiter: Option<&str>) -> String {
    format!("{value}\0{}", delimiter.unwrap_or(NO_DELIMITER))
}

/// The same of a `bytea`, which may hold any byte: the value's length first,
/// its top bit for a delimiter that is NULL.
pub(crate) fn bytes_with_delimiter(value: &[u8], delimiter: Option<&[u8]>) -> Vec<u8> {
    let len = value.len() as u64 | if delimiter.is_none() { 1 << 63 } else { 0 };
    [&len.to_be_bytes()[..], value, delimiter.unwrap_or_default()].concat()
}

/// The value and the delimiter of [`with_delimiter`].
fn own_delimiter(held: &[u8], bytes: bool) -> Option<(&[u8], Option<&[u8]>)> {
    if bytes {
        let len = u64::from_be_bytes(held.get(..8)?.try_into().ok()?);
        let (value, delimiter) = held[8..].split_at_checked(usize::try_from(len & !(1 << 63)).ok()?)?;
        return Some((value, (len >> 63 == 0).then_some(delimiter)));
    }
    let at = held.iter().position(|b| *b == 0)?;
    let delimiter = &held[at + 1..];
    Some((&held[..at], (delimiter != NO_DELIMITER.as_bytes()).then_some(delimiter)))
}

/// Two such pairs in the order [`OWN_DELIMITERS`] is followed by.
fn pairs_in_order(keys: &str, x: &(&[u8], Option<&[u8]>), y: &(&[u8], Option<&[u8]>)) -> std::cmp::Ordering {
    for key in keys.as_bytes().chunks_exact(3) {
        let (a, b) = if key[0] == b'v' { (Some(x.0), Some(y.0)) } else { (x.1, y.1) };
        let found = match (a, b) {
            (Some(a), Some(b)) if key[1] == b'z' => b.cmp(a),
            (Some(a), Some(b)) => a.cmp(b),
            (None, None) => std::cmp::Ordering::Equal,
            (none, _) => if none.is_none() == (key[2] == b'f') { std::cmp::Ordering::Less } else { std::cmp::Ordering::Greater },
        };
        if found.is_ne() {
            return found;
        }
    }
    std::cmp::Ordering::Equal
}

/// What an aggregate call holds besides its argument and FILTER: a second
/// argument and an `ORDER BY` written inside the parentheses.
#[derive(Debug, Clone, Default)]
pub struct AggCall {
    /// `string_agg`'s delimiter: its text, `None` for SQL NULL, which joins
    /// with nothing.
    pub delimiter: Option<String>,
    /// `string_agg(s, ',' ORDER BY k DESC)`: the order the values are kept
    /// in, keys evaluated per row.
    pub order: Vec<AggOrderKey>,
    /// The argument column's nondeterministic collation: `min`/`max` pick by
    /// its order and a DISTINCT keeps one value per key
    /// (`core::rql::collation::compare`).
    pub collation: Option<crate::core::rql::collation::Strength>,
    /// `string_agg(DISTINCT (n)::text, … ORDER BY n)` over a numeric `n`
    /// (MySQL's `GROUP_CONCAT(DISTINCT n ORDER BY n)`): the distinct texts
    /// are numbers, ordered as numbers.
    pub numeric_text: bool,
}

/// One key of an `ORDER BY` inside an aggregate call.
#[derive(Debug, Clone)]
pub struct AggOrderKey {
    pub expr: crate::core::rql::expr::Expr,
    /// The columns it reads, with their NULL companions.
    pub schema: Vec<SchemaField>,
    pub descending: bool,
    /// Resolved: PostgreSQL puts NULL last ascending and first descending,
    /// unless the key says otherwise.
    pub nulls_first: bool,
}

impl AggCall {
    /// The keys `row` sorts by, each with the type it evaluated to; `None`
    /// for a NULL.
    fn keys(&self, row: &Row) -> Result<Vec<Option<(Vec<u8>, DbType)>>, String> {
        self.order
            .iter()
            .map(|key| {
                Ok(match crate::core::rql::expr::eval_aggregate_argument(&key.expr, row, &key.schema)? {
                    crate::core::rql::expr::Value::Data { bytes, db_type } => Some((bytes, db_type)),
                    crate::core::rql::expr::Value::Null => None,
                })
            })
            .collect()
    }
}

/// An aggregate call's argument text split into its argument, a second
/// argument (`string_agg`'s delimiter), and the text of an `ORDER BY`
/// written inside the parentheses, each at the top level of the call.
pub(crate) fn split_call_arguments(text: &str) -> Result<(&str, Option<&str>, Option<&str>), String> {
    let (args, order) = match crate::core::rql::join::find_keyword(text, "ORDER", 0) {
        Some(at) => {
            let rest = text[at + "ORDER".len()..].trim_start();
            let by = rest.get(..2).filter(|w| w.eq_ignore_ascii_case("BY")).ok_or_else(|| {
                format!("syntax error at or near \"{}\"", rest.split_whitespace().next().unwrap_or(""))
            })?;
            let _ = by;
            (text[..at].trim(), Some(rest[2..].trim()))
        }
        None => (text.trim(), None),
    };
    let parts = crate::core::sql_scan::split_top_level(args, b',');
    match parts.as_slice() {
        [one] => Ok((one.trim(), None, order)),
        [one, two] => Ok((one.trim(), Some(two.trim()), order)),
        _ => Err("an aggregate with more than two arguments is not supported".to_string()),
    }
}

/// The [`AggCall`] of an aggregate call: its second argument (`string_agg`'s
/// delimiter, a constant) and its `ORDER BY` keys, each parsed by
/// `parse_key` (the expression and the columns it reads). `None` when the
/// call has neither. Refuses what PostgreSQL refuses: `string_agg` without
/// its delimiter or another aggregate with one (42883), and under DISTINCT an
/// `ORDER BY` key that is not the argument (42P10).
///
/// The key is compared with the argument as written, up to what does not
/// change an expression: outer parentheses (the ORDER BY parser wraps an
/// operator expression in them, so `array_agg(DISTINCT x % 3 ORDER BY x % 3)`
/// compared `(x % 3)` with `x % 3` and was refused), whitespace, and the case
/// of everything outside quotes.
pub(crate) fn build_call(
    func: AggFunc,
    argument: &str,
    second: Option<&str>,
    order: Option<&str>,
    distinct: bool,
    parse_key: &mut dyn FnMut(&str) -> Result<(crate::core::rql::expr::Expr, Vec<SchemaField>), String>,
) -> Result<Option<Box<AggCall>>, String> {
    let delimiter = match (func, second) {
        (AggFunc::PercentileCont | AggFunc::PercentileDisc, None) => {
            return Err(format!("{}(…) needs WITHIN GROUP (ORDER BY …)", func.name()));
        }
        // The fraction, a constant between 0 and 1, kept as its text.
        (AggFunc::PercentileCont | AggFunc::PercentileDisc, Some(text)) => {
            // `0.5::float8`, as a bound value is written: the number alone.
            let number = match text.rsplit_once("::") {
                Some((number, ty))
                    if ["float8", "double precision", "float", "numeric", "decimal", "real", "float4"]
                        .iter()
                        .any(|t| ty.trim().eq_ignore_ascii_case(t)) =>
                {
                    number
                }
                _ => text,
            };
            let fraction: f64 = number
                .trim()
                .trim_matches('\'')
                .parse()
                .map_err(|_| format!("{} with the fraction {text}, not a constant number, is not supported yet", func.name()))?;
            if !(0.0..=1.0).contains(&fraction) {
                return Err(format!("percentile value {fraction} is not between 0 and 1"));
            }
            Some(fraction.to_string())
        }
        (AggFunc::StringAgg, None) => return Err("function string_agg(text) does not exist".to_string()),
        (AggFunc::StringAgg, Some(text)) => {
            // `'\x00'::bytea`, `','::text`: the constant under its type, which
            // a delimiter of the values' type is read as anyway.
            let text = ["::bytea", "::text", "::varchar"]
                .iter()
                .find_map(|ty| {
                    let at = text.len().checked_sub(ty.len())?;
                    text.get(at..)?.eq_ignore_ascii_case(ty).then(|| text[..at].trim_end())
                })
                .unwrap_or(text);
            if text.eq_ignore_ascii_case("NULL") {
                None
            } else if text.len() >= 2
                && text.starts_with('\'')
                && crate::core::rql::expr::closing_quote(text) == Some(text.len() - 1)
            {
                Some(crate::core::value_codec::unquote_sql(text).into_owned())
            } else {
                if distinct && let Some(order) = order {
                    let listed = [same_expression_text(argument), same_expression_text(second.unwrap_or(text))];
                    if !crate::core::rql::order_by::parse(order)?.iter().all(|t| listed.contains(&same_expression_text(&t.token))) {
                        return Err(
                            "in an aggregate with DISTINCT, ORDER BY expressions must appear in argument list".to_string(),
                        );
                    }
                }
                return Err(format!(
                    "string_agg with the delimiter {text}, not a constant, is not supported yet"
                ));
            }
        }
        (_, Some(_)) => return Err(format!("function {}(two arguments) does not exist", func.name())),
        (_, None) => None,
    };
    let mut keys = Vec::new();
    let mut numeric_text = false;
    if let Some(order) = order {
        for term in crate::core::rql::order_by::parse(order)? {
            let mut parsed = None;
            if distinct && same_expression_text(&term.token) != same_expression_text(argument) {
                // The one exception: the argument is the key as text, and
                // the key a numeric column, whose texts order as its numbers,
                // or a text one (beyond PostgreSQL, which refuses it; the
                // MySQL front end writes it for GROUP_CONCAT).
                let cast_of_key = text_cast_operand(argument)
                    .is_some_and(|inner| same_expression_text(inner) == same_expression_text(&term.token));
                // A text key is its own text: the order is the argument's.
                let mut kind = None;
                if cast_of_key && func == AggFunc::StringAgg {
                    let (expr, schema) = parse_key(&term.token)?;
                    let column = crate::core::rql::lexer_query::column_name(&term.token).to_ascii_lowercase();
                    kind = schema
                        .iter()
                        .find(|f| f.name.eq_ignore_ascii_case(&column))
                        .map(|f| f.db_type.clone())
                        .filter(|t| is_number_type(t) || *t == DbType::STRING);
                    parsed = Some((expr, schema));
                }
                match kind {
                    Some(t) if is_number_type(&t) => numeric_text = true,
                    Some(_) => {}
                    None => {
                        return Err(
                            "in an aggregate with DISTINCT, ORDER BY expressions must appear in argument list".to_string(),
                        );
                    }
                }
            }
            // Only the aggregates whose answer it changes read it.
            if !func.reads_order() {
                continue;
            }
            let (expr, schema) = match parsed {
                Some(p) => p,
                None => parse_key(&term.token)?,
            };
            keys.push(AggOrderKey {
                expr,
                schema,
                descending: term.descending,
                nulls_first: term.nulls_first.unwrap_or(term.descending),
            });
        }
    }
    if delimiter.is_none() && keys.is_empty() && !(func == AggFunc::StringAgg && second.is_some()) {
        return Ok(None);
    }
    Ok(Some(Box::new(AggCall { delimiter, order: keys, collation: None, numeric_text })))
}

/// `X` of `(X)::text` / `X::text`, as written.
fn text_cast_operand(argument: &str) -> Option<&str> {
    let t = argument.trim();
    let lower = t.to_ascii_lowercase();
    let inner = t[..lower.strip_suffix("::text")?.len()].trim();
    if inner.starts_with('(') && inner.ends_with(')') && closes_at_end(inner) {
        return Some(inner[1..inner.len() - 1].trim());
    }
    inner.chars().all(|c| c.is_alphanumeric() || c == '_' || c == '.' || c == '"').then_some(inner)
}

fn is_number_type(t: &DbType) -> bool {
    matches!(
        t,
        DbType::I8 | DbType::I16 | DbType::I32 | DbType::I64 | DbType::I128 | DbType::U8 | DbType::U16 | DbType::U32
            | DbType::U64 | DbType::U128 | DbType::F32 | DbType::F64 | DbType::DECIMAL
    )
}

/// The `FILTER (WHERE …)` attached to one aggregate.
#[derive(Debug, Clone)]
pub struct AggregateFilter {
    /// A whole boolean tree, not one comparison.
    ///
    /// `FILTER (WHERE a IS NOT NULL AND a >= b)` is the ordinary shape, and a
    /// single-comparison parser refused it outright — while an `OR` parsed as
    /// one comparison whose right-hand side was the rest of the clause, and
    /// counted **nothing**. The second is the dangerous one: a number, silently
    /// wrong.
    pub condition: crate::core::rql::expr::Cond,
    /// The fields the condition reads, with their NULL companions. Carried
    /// because the evaluator needs a schema to tell a NULL from a zero, and the
    /// fold has no other access to one.
    pub schema: Vec<SchemaField>,
}

/// One item of the `SELECT` list of an aggregate query.
#[derive(Debug, Clone)]
pub enum SelectItem {
    /// A grouping key, echoed straight through.
    Column { field: SchemaField, label: String },
    /// An aggregate call. `arg` is `None` for `COUNT(*)`.
    Aggregate {
        func: AggFunc,
        arg: Option<SchemaField>,
        label: String,
        /// `FILTER (WHERE …)`: the rows this aggregate is allowed to see.
        ///
        /// One statement may hold several aggregates filtered differently —
        /// `COUNT(*), COUNT(*) FILTER (WHERE status = 'failed')` — so the test
        /// belongs to the item rather than to the statement's `WHERE`.
        filter: Option<AggregateFilter>,
        /// An argument that is computed rather than read:
        /// `SUM(CAST(NULLIF(data ->> 'y', '') AS NUMERIC))`.
        ///
        /// Evaluated per row instead of reading `arg`'s column. `arg` is still
        /// present and carries the *type* the expression yields, so the result
        /// type is decided the same way for both — and unlike the join planner,
        /// that type is known here at parse time, because the schema is.
        arg_expr: Option<ArgExpression>,
        /// `COUNT(DISTINCT x)`: each value counts once ([`Acc::Distinct`]).
        distinct: bool,
        /// A delimiter or an `ORDER BY` written in the call ([`AggCall`]).
        call: Option<Box<AggCall>>,
    },
    /// A constant: `SELECT 1`, or the value a scalar subquery resolved to. It
    /// reads no column, and is the same in every row. A `NULL` has no bytes
    /// and `db_type` `DbType::NULL`; read its described type from
    /// [`SelectItem::result_type`].
    Literal {
        bytes: Vec<u8>,
        db_type: DbType,
        label: String,
    },
    /// A nullary scalar function: `now()`, `gen_random_uuid()`.
    ///
    /// Positionally it behaves like a `Literal` — it occupies an output slot
    /// and reads no column — but it is evaluated **per row**, which is the
    /// whole reason it cannot be one. `INSERT INTO t (id, …) SELECT
    /// gen_random_uuid(), … FROM src` must put a distinct id in every row; a
    /// value computed once and reused would write the same key everywhere and
    /// report success.
    Scalar {
        func: ScalarFunc,
        db_type: DbType,
        label: String,
    },
    /// `ROW_NUMBER() OVER (…)` and friends.
    ///
    /// Computed after the scan over the rows that survived `WHERE`, so it needs
    /// no accumulator and no fold — it only occupies an output slot, like a
    /// literal does.
    Window {
        spec: crate::core::rql::window::WindowSpec,
        db_type: DbType,
        label: String,
    },
    /// An expression over the columns of one row: `a + b`, `COALESCE(a, 0)`.
    ///
    /// Evaluated per row, like [`SelectItem::Scalar`], but reading the row's
    /// own values. Distinct from [`SelectItem::Computed`], which reads finished
    /// aggregates instead and therefore cannot be evaluated until the fold has
    /// run.
    RowExpr {
        expr: crate::core::rql::expr::Expr,
        db_type: DbType,
        label: String,
    },
    /// An expression *over* aggregate results: `COALESCE(MAX(x), 0) + 1`.
    ///
    /// The aggregates it reads are pulled out into `inputs` and folded like any
    /// other, then the surrounding expression runs once per emitted group
    /// against a synthetic row whose columns are those results. That ordering is
    /// the whole point: the expression has to see the *finished* aggregate, so
    /// it cannot be evaluated per input row.
    Computed {
        expr: crate::core::rql::expr::Expr,
        /// The aggregate calls the expression reads. `Expr::Column` leaves
        /// address these by position, so the order here is load-bearing.
        inputs: Vec<ComputedInput>,
        db_type: DbType,
        label: String,
    },
}

/// One aggregate call feeding a [`SelectItem::Computed`] expression.
/// Name given to each synthetic column a computed expression reads. It never
/// collides with a real column: a schema cannot hold a name with this prefix.
pub(crate) const COMPUTED_INPUT_PREFIX: &str = "__agg_";

/// The type `array_agg` of an argument is described as: an array of the
/// argument's type, or of its elements' when it is an array itself;
/// [`DbType::ARRAY`] (`text[]`) where that type has no array of its own here.
pub(super) fn collected_array_type(arg: Option<&SchemaField>, arg_expr: Option<&ArgExpression>) -> DbType {
    use crate::core::rql::expr;
    let element = match (arg_expr, arg) {
        (Some(computed), _) => match expr::static_type(&computed.expr) {
            DbType::ARRAY => return expr::typed_array_element(&computed.expr).map_or(DbType::ARRAY, DbType::ARRAYOF),
            DbType::DATETIME if expr::yields_timestamp(&computed.expr) => DbType::TIMESTAMP,
            ty => ty,
        },
        (None, Some(field)) => field.declared_type(),
        (None, None) => return DbType::ARRAY,
    };
    match element {
        DbType::ARRAYOF(code) => DbType::ARRAYOF(code),
        element => crate::core::value_codec::element_read_type(&element).map_or(DbType::ARRAY, |t| DbType::ARRAYOF(t.to_byte())),
    }
}

/// The length of the `character(n)` an aggregate that picks one of its values
/// gives, 0 for one of no length; `None` for any other value.
pub(crate) fn picked_character(func: AggFunc, arg: Option<&SchemaField>, arg_expr: Option<&ArgExpression>) -> Option<u32> {
    use crate::core::rql::type_modifier::TextTypmod;
    if !matches!(func, AggFunc::Min | AggFunc::Max | AggFunc::AnyValue | AggFunc::Mode) {
        return None;
    }
    match (arg_expr, arg) {
        (Some(computed), _) => crate::core::rql::expr::bpchar_width(&computed.expr),
        (None, Some(field)) if field.db_type == DbType::STRING => match field.text_typmod() {
            Some(TextTypmod::Bpchar(n)) => Some(n),
            _ => None,
        },
        _ => None,
    }
}

/// The column aggregate `slot` of a computed expression is read as: its result
/// type and scale, named `__agg_<slot>`. One place for the computed select item
/// and the computed `HAVING` condition.
pub(crate) fn computed_input_field(
    slot: usize,
    func: AggFunc,
    arg: Option<&SchemaField>,
    arg_expr: Option<&ArgExpression>,
) -> SchemaField {
    let ty = func.result_type(arg.map(|f| &f.db_type));
    let mut synth_field = SchemaField::new(
        format!("{COMPUTED_INPUT_PREFIX}{slot}"),
        ty.clone(),
        ty.get_size(),
        0,
        slot as u64,
        false,
    );
    // SUM, MIN and MAX of a `NUMERIC(p, s)` column fold its stored
    // integers, so their result is at the column's scale; AVG divides at
    // the engine scale or wider (`AggFunc::decimal_output_scale`). Carried
    // here so the expression lifts it to the engine scale like a column
    // read — `MIN(v) + 1` over a `NUMERIC(10,2)` added 1 to 100 as 10^9
    // to 10^4.
    if matches!(ty, DbType::DECIMAL) {
        synth_field.scale = func.synthetic_scale(arg);
    }
    // `array_agg(n)` is an array of its argument's type, so an element
    // of it is one: `(array_agg(n ORDER BY ts DESC))[1]` over a bigint
    // was described (and sent) as text, and a driver reading an integer
    // refused the column. An array that is picked from others (`max(a)`)
    // is one of its argument's elements.
    let picked = matches!(func, AggFunc::Min | AggFunc::Max | AggFunc::AnyValue | AggFunc::Mode | AggFunc::PercentileDisc);
    if (matches!(func, AggFunc::ArrayAgg) || picked && ty == DbType::ARRAY)
        && let DbType::ARRAYOF(code) = collected_array_type(arg, arg_expr)
    {
        synth_field.set_text_typmod(crate::core::rql::type_modifier::element_typmod(code, None));
    }
    // The greatest `character(n)` is one: compared without its blanks, and
    // measured and matched with them, as the column is.
    if ty == DbType::STRING
        && let Some(n) = picked_character(func, arg, arg_expr)
    {
        synth_field.set_text_typmod(Some(crate::core::rql::type_modifier::TextTypmod::Bpchar(n)));
    }
    // MIN and MAX of a `timestamp` (without time zone) column are one
    // too, so `max(a)::text` has no offset (`expr::yields_timestamp`).
    if picked && ty == DbType::DATETIME {
        synth_field.without_time_zone = match arg_expr {
            Some(computed) => crate::core::rql::expr::yields_timestamp(&computed.expr),
            None => arg.is_some_and(|f| f.without_time_zone),
        };
    }
    synth_field
}

#[derive(Debug, Clone)]
pub struct ComputedInput {
    pub func: AggFunc,
    pub arg: Option<SchemaField>,
    /// A computed argument (`100.0 * SUM(CASE WHEN … END) / COUNT(*)`), as
    /// on [`SelectItem::Aggregate`]: `arg` then carries its type, not a
    /// column to read.
    pub arg_expr: Option<ArgExpression>,
    /// This call's own `FILTER (WHERE …)`: `COUNT(*) FILTER (WHERE x) *
    /// 100.0 / COUNT(*)` filters one input and not the other.
    pub filter: Option<AggregateFilter>,
    /// A delimiter or an `ORDER BY` written in the call ([`AggCall`]):
    /// `COALESCE(string_agg(s, ',' ORDER BY s), '')`.
    pub call: Option<Box<AggCall>>,
    /// `(array_agg(DISTINCT x))[1:3]`, `count(DISTINCT x) * 2`: each value
    /// once, as on [`SelectItem::Aggregate`].
    pub distinct: bool,
}

impl ComputedInput {
    /// Folds `row` into `acc`, unless this input's FILTER rejects it.
    fn fold(
        &self,
        row: &Row,
        program: Option<&crate::core::rql::agg_program::NumericProgram>,
        positions: &ColumnPositions,
        acc: &mut Acc,
    ) -> Result<(), String> {
        if let Some(filter) = &self.filter {
            if !crate::core::rql::expr::eval_cond(&filter.condition, row, &filter.schema)? {
                return Ok(());
            }
        }
        if let (Some(f), Some(program)) = (&self.arg, program) {
            if let Some(cell) = program_argument(program, row, positions)? {
                return fold_value(acc, self.call.as_deref(), row, cell.as_ref().map(|c| &c[..]), Some(&f.db_type));
            }
        }
        let mut held = None;
        let (bytes, ty) = self.value(row, &mut held)?;
        fold_value(acc, self.call.as_deref(), row, bytes, ty)
    }

    /// The value this input folds from `row`, as [`accumulate_aggregate`]
    /// reads a select-list aggregate's.
    fn value<'a>(&'a self, row: &'a Row, held: &'a mut Option<Vec<u8>>) -> Result<(Option<&'a [u8]>, Option<&'a DbType>), String> {
        Ok(match (&self.arg, &self.arg_expr) {
            (Some(f), Some(argument)) => {
                *held = evaluated_argument(argument, f, row)?;
                (held.as_deref(), Some(&f.db_type))
            }
            // `bytes` is `None` for a NULL or an absent column, and `ty` is
            // `None` only for `COUNT(*)`. Keeping those separate is what lets
            // `COUNT(col)` skip a NULL without also skipping the empty string.
            (Some(f), None) => (column_bytes(row, f.write_order), Some(&f.db_type)),
            _ => (None, None),
        })
    }
}

/// A scalar function that takes no arguments.
///
/// Deliberately nullary-only. A function reading column values needs per-row
/// expression evaluation, which is a larger change; refusing those keeps the
/// error honest rather than returning a plausible wrong answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScalarFunc {
    /// `now()`, `CURRENT_TIMESTAMP`, `transaction_timestamp()`: when the
    /// transaction began, one value for all of it
    /// ([`crate::core::statement_clock`]).
    Now,
    /// `statement_timestamp()`: when the current statement began.
    StatementTimestamp,
    /// `clock_timestamp()`: the wall clock, read at each call.
    ClockTimestamp,
    /// Today's date, as that day's midnight UTC.
    ///
    /// A `DATETIME` rather than a type of its own: a `DATE` column is stored as
    /// a timestamp at midnight here, so the two compare directly. Narrowing the
    /// clock is what makes `on_day < CURRENT_DATE` mean the day and not the
    /// instant — the full timestamp would put every row recorded earlier today
    /// on the wrong side of it.
    CurrentDate,
    /// A fresh random UUID for each row.
    GenRandomUuid,
    /// PostgreSQL 18's `uuidv7()`: a time-ordered UUID, monotonic within this
    /// process. See [`uuid_v7`].
    UuidV7,
    /// `version()`: the server's name and version, as `SELECT version()`
    /// answers it, inside an expression too (`version() IS NOT NULL`).
    Version,
}

/// A field of [`Acc::IntervalSum`] that an infinite interval has marked.
const ENDLESS: i64 = i64::MAX;

/// Two such fields as one: a mark stays.
fn onward(a: i64, b: i64) -> i64 {
    if a == ENDLESS || b == ENDLESS { ENDLESS } else { a.saturating_add(b) }
}

/// The last `uuidv7()` timestamp handed out, in nanoseconds since the epoch.
static UUIDV7_LAST_NS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// The smallest step between two `uuidv7()` values: one unit of the 12-bit
/// sub-millisecond field, 1 ms / 4096, rounded up — PostgreSQL's
/// `SUBMS_MINIMAL_STEP_NS`.
const UUIDV7_MIN_STEP_NS: u64 = 1_000_000 / 4096 + 1;

/// A version 7 UUID (RFC 9562), generated the way PostgreSQL 18 does it.
///
/// 48 bits of Unix milliseconds, the version, then RFC 9562's "method 3": the
/// 12-bit `rand_a` field holds the sub-millisecond fraction of a nanosecond
/// clock, so values from one process sort in generation order even within a
/// millisecond. When the clock has not advanced past the last value issued —
/// two calls in the same 244 ns, or the clock stepping backwards — the
/// timestamp is the previous one plus one step instead. The last timestamp is a
/// process-wide atomic, so the order holds across threads, where PostgreSQL's
/// holds per backend. The remaining 62 bits are cryptographically random.
pub fn uuid_v7() -> [u8; 16] {
    use std::sync::atomic::Ordering;
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    let mut prev = UUIDV7_LAST_NS.load(Ordering::Relaxed);
    let ns = loop {
        let next = now.max(prev + UUIDV7_MIN_STEP_NS);
        match UUIDV7_LAST_NS.compare_exchange_weak(prev, next, Ordering::Relaxed, Ordering::Relaxed)
        {
            Ok(_) => break next,
            Err(seen) => prev = seen,
        }
    };
    uuid_v7_at(ns)
}

/// The UUID for timestamp `ns`, with fresh random bits.
fn uuid_v7_at(ns: u64) -> [u8; 16] {
    let ms = ns / 1_000_000;
    // The fraction of the millisecond, scaled to 12 bits.
    let sub_ms = (((ns % 1_000_000) * 4096) / 1_000_000) as u16;
    let mut b = [0u8; 16];
    crate::auth::fill_random(&mut b[8..]);
    b[..6].copy_from_slice(&ms.to_be_bytes()[2..]);
    b[6] = 0x70 | (sub_ms >> 8) as u8;
    b[7] = sub_ms as u8;
    b[8] = (b[8] & 0x3f) | 0x80;
    b
}

/// `uuid_extract_version(uuid)`: the version nibble, or `None` for a UUID
/// whose variant is not RFC 9562's, as PostgreSQL answers `NULL`.
pub fn uuid_extract_version(u: &[u8; 16]) -> Option<i16> {
    ((u[8] & 0xc0) == 0x80).then_some((u[6] >> 4) as i16)
}

/// `uuid_extract_timestamp(uuid)`: microseconds since the Unix epoch for a
/// version 1 or 7 UUID, `None` for any other. PostgreSQL reads only the
/// millisecond field of a v7, so the sub-millisecond bits are not added back.
pub fn uuid_extract_timestamp_us(u: &[u8; 16]) -> Option<i64> {
    match uuid_extract_version(u)? {
        7 => {
            let mut ms = [0u8; 8];
            ms[2..].copy_from_slice(&u[..6]);
            Some(u64::from_be_bytes(ms) as i64 * 1000)
        }
        1 => {
            // 60-bit count of 100 ns intervals since 1582-10-15.
            let time_low = u32::from_be_bytes([u[0], u[1], u[2], u[3]]) as u64;
            let time_mid = u16::from_be_bytes([u[4], u[5]]) as u64;
            let time_hi = (u16::from_be_bytes([u[6], u[7]]) & 0x0fff) as u64;
            let ticks = (time_hi << 48) | (time_mid << 32) | time_low;
            const GREGORIAN_TO_UNIX_TICKS: i64 = 122_192_928_000_000_000;
            Some((ticks as i64 - GREGORIAN_TO_UNIX_TICKS) / 10)
        }
        _ => None,
    }
}

impl ScalarFunc {
    pub fn parse(name: &str) -> Option<(ScalarFunc, DbType)> {
        match name.trim().to_ascii_uppercase().as_str() {
            "NOW" | "CURRENT_TIMESTAMP" | "TRANSACTION_TIMESTAMP" => Some((ScalarFunc::Now, DbType::DATETIME)),
            "STATEMENT_TIMESTAMP" => Some((ScalarFunc::StatementTimestamp, DbType::DATETIME)),
            "CLOCK_TIMESTAMP" => Some((ScalarFunc::ClockTimestamp, DbType::DATETIME)),
            "CURRENT_DATE" => Some((ScalarFunc::CurrentDate, DbType::DATETIME)),
            "GEN_RANDOM_UUID" | "UUID_GENERATE_V4" | "UUIDV4" => {
                Some((ScalarFunc::GenRandomUuid, DbType::UUID))
            }
            "UUIDV7" => Some((ScalarFunc::UuidV7, DbType::UUID)),
            "VERSION" => Some((ScalarFunc::Version, DbType::STRING)),
            _ => None,
        }
    }

    /// The value for one row, encoded the way the column type stores it.
    pub fn evaluate(&self) -> Vec<u8> {
        match self {
            ScalarFunc::Now => crate::core::statement_clock::transaction_us().to_le_bytes().to_vec(),
            ScalarFunc::StatementTimestamp => crate::core::statement_clock::statement_us().to_le_bytes().to_vec(),
            ScalarFunc::ClockTimestamp => crate::core::statement_clock::wall_us().to_le_bytes().to_vec(),
            // The transaction's date, as `now()` is the transaction's instant.
            ScalarFunc::CurrentDate => {
                let micros = crate::core::session_zone::current().to_local(crate::core::statement_clock::transaction_us());
                const DAY: i64 = 86_400_000_000;
                // `rem_euclid` rather than `%`: a pre-epoch instant has a
                // negative remainder, which would round the day *up* and put
                // midnight in the future.
                (micros - micros.rem_euclid(DAY)).to_le_bytes().to_vec()
            }
            ScalarFunc::GenRandomUuid => {
                // Version 4, variant 1, per RFC 4122 — the shape a client
                // parses back as a UUID rather than as sixteen loose bytes.
                crate::core::value_codec::random_uuid_v4().to_vec()
            }
            ScalarFunc::UuidV7 => uuid_v7().to_vec(),
            ScalarFunc::Version => crate::pgwire::SERVER_VERSION_TEXT.as_bytes().to_vec(),
        }
    }
}

impl SelectItem {
    pub fn label(&self) -> &str {
        match self {
            SelectItem::Column { label, .. } => label,
            SelectItem::Aggregate { label, .. } => label,
            SelectItem::Literal { label, .. } => label,
            SelectItem::Scalar { label, .. } => label,
            SelectItem::Computed { label, .. } => label,
            SelectItem::RowExpr { label, .. } => label,
            SelectItem::Window { label, .. } => label,
        }
    }

    /// The type an item is described as, a column's as it is declared: a
    /// `timestamp` told from a `timestamptz`, an array with its elements.
    pub fn declared_type(&self) -> DbType {
        match self {
            SelectItem::Column { field, .. } => field.declared_type(),
            _ => self.reported_type(),
        }
    }

    /// The type an item that is not a plain column is *described* as:
    /// [`SelectItem::result_type`], except where a `character(n)` value
    /// comes out (`DbType::BPCHAR`) — a cast to the type, or `MIN`/`MAX` of
    /// a column of it, which keep its stored form and are shown padded.
    pub fn reported_type(&self) -> DbType {
        use crate::core::rql::type_modifier::TextTypmod;
        match self {
            SelectItem::RowExpr { expr, .. } | SelectItem::Computed { expr, .. } => {
                match crate::core::rql::expr::bpchar_width(expr) {
                    Some(n) => DbType::bpchar(n),
                    // A `timestamp` (without time zone) expression is
                    // described as one, and its values shown bare from that.
                    None if crate::core::rql::expr::yields_timestamp(expr) => DbType::TIMESTAMP,
                    // And a `json` one (`->` of a `json` column, a cast to
                    // `json`) as `json`, though it travels as text.
                    None if crate::core::rql::expr::yields_json_text(expr) => DbType::JSONTEXT,
                    // A slice of a typed array column is an array of its
                    // element type, described and sent as one.
                    None if crate::core::rql::expr::typed_array_element(expr).is_some() => {
                        DbType::ARRAYOF(crate::core::rql::expr::typed_array_element(expr).expect("checked"))
                    }
                    None => self.result_type(),
                }
            }
            SelectItem::Aggregate {
                func: AggFunc::Min | AggFunc::Max,
                arg: Some(field),
                arg_expr: None,
                ..
            } if field.db_type == DbType::STRING && matches!(field.text_typmod(), Some(TextTypmod::Bpchar(_))) => {
                match field.text_typmod() {
                    Some(TextTypmod::Bpchar(n)) => DbType::bpchar(n),
                    _ => self.result_type(),
                }
            }
            // `MIN`/`MAX` of a typed array column is that array type, as the
            // column is (`integer[]`), and its cells go out in that type's
            // binary form from this one type.
            SelectItem::Aggregate { func: AggFunc::Min | AggFunc::Max | AggFunc::AnyValue | AggFunc::Mode | AggFunc::PercentileDisc, arg: Some(field), arg_expr: None, .. }
                if field.db_type == DbType::ARRAY && matches!(field.text_typmod(), Some(TextTypmod::Element(_))) =>
            {
                match field.text_typmod() {
                    Some(TextTypmod::Element(code)) => crate::core::rql::type_modifier::described_element(code)
                        .map_or(DbType::ARRAY, DbType::ARRAYOF),
                    _ => self.result_type(),
                }
            }
            SelectItem::Aggregate { func: AggFunc::ArrayAgg, arg, arg_expr, .. } => {
                collected_array_type(arg.as_ref(), arg_expr.as_ref())
            }
            // `first_value(a) OVER (…)` of a typed array: the array's type.
            SelectItem::Window { spec, .. } if self.result_type() == DbType::ARRAY => {
                spec.array_element().map_or(DbType::ARRAY, DbType::ARRAYOF)
            }
            // `MIN`/`MAX` of a `timestamp` (without time zone) column is a
            // `timestamp`, as the column is. Its result type is the column's
            // storage type, `timestamptz`'s; described from that, the value
            // was shown with a `+00` it does not have.
            SelectItem::Aggregate { func: AggFunc::Min | AggFunc::Max | AggFunc::AnyValue | AggFunc::Mode | AggFunc::PercentileDisc, arg: Some(field), arg_expr: None, .. }
                if field.literal_type() == DbType::TIMESTAMP =>
            {
                DbType::TIMESTAMP
            }
            // And of an expression that yields one: `max(greatest(ts, d))`,
            // `min(coalesce(ts, d))`, `max(ts + interval '1 day')` were
            // described and shown as `timestamptz`.
            SelectItem::Aggregate { func: AggFunc::Min | AggFunc::Max | AggFunc::AnyValue | AggFunc::Mode | AggFunc::PercentileDisc, arg_expr: Some(arg), .. }
                if self.result_type() == DbType::DATETIME && crate::core::rql::expr::yields_timestamp(&arg.expr) =>
            {
                DbType::TIMESTAMP
            }
            // `lag(p) OVER (…)`: described and shown as `timestamptz`, and in
            // a session whose zone is not UTC as another time.
            SelectItem::Window { spec, .. }
                if self.result_type() == DbType::DATETIME && spec.yields_timestamp() =>
            {
                DbType::TIMESTAMP
            }
            _ => self.result_type(),
        }
    }

    pub fn result_type(&self) -> DbType {
        match self {
            SelectItem::Column { field, .. } => field.db_type.clone(),
            SelectItem::Aggregate { func, arg, .. } => {
                func.result_type(arg.as_ref().map(|f| &f.db_type))
            }
            // A `NULL` constant's bytes are typed `NULL` so every cell made
            // from them is one; what it is described as is PostgreSQL's type
            // for an untyped NULL, which is text.
            SelectItem::Literal {
                db_type: DbType::NULL,
                ..
            } => DbType::STRING,
            SelectItem::Literal { db_type, .. } => db_type.clone(),
            SelectItem::Scalar { db_type, .. } => db_type.clone(),
            SelectItem::Computed { db_type, .. } => db_type.clone(),
            SelectItem::RowExpr { db_type, .. } => db_type.clone(),
            SelectItem::Window { db_type, .. } => db_type.clone(),
        }
    }
}

/// PostgreSQL's refusal of a `json` value where values are told apart: a
/// `GROUP BY` key (`keys` and the computed ones among them), an item of a
/// `SELECT DISTINCT`, the argument of an aggregate over `DISTINCT` values.
/// `jsonb` has an equality; `json` does not.
pub(crate) fn refuse_json_equality(
    items: &[SelectItem],
    keys: &[SchemaField],
    computed: &[ComputedKey],
    distinct: bool,
) -> Result<(), String> {
    use crate::core::rql::expr::lacks_equality;
    let is_json = |f: &SchemaField| f.literal_type() == DbType::JSONTEXT;
    let counted = |distinct: bool, arg: &Option<SchemaField>, expr: &Option<ArgExpression>| {
        distinct
            && match expr {
                Some(e) => lacks_equality(&e.expr),
                None => arg.as_ref().is_some_and(is_json),
            }
    };
    let refused = keys.iter().any(is_json)
        || computed.iter().any(|k| lacks_equality(&k.expr))
        || items.iter().any(|item| {
            let called = match item {
                SelectItem::Aggregate { arg, arg_expr, distinct, .. } => counted(*distinct, arg, arg_expr),
                SelectItem::Computed { inputs, .. } => inputs.iter().any(|i| counted(i.distinct, &i.arg, &i.arg_expr)),
                _ => false,
            };
            // `ROW(js)`: a row is told apart by its values.
            let made = matches!(item, SelectItem::RowExpr { expr, .. } | SelectItem::Computed { expr, .. } if lacks_equality(expr));
            called || distinct && (made || item.declared_type() == DbType::JSONTEXT)
        });
    if refused { Err(crate::core::rql::set_ops::NO_JSON_EQUALITY.to_string()) } else { Ok(()) }
}

/// Resolves an `ORDER BY` term against the labels a fold will produce: an
/// `order_by` key of its plan, or `None` for a term that is no item.
///
/// A grouped query can only sort by something it selected — the input rows are
/// gone once the fold has run — so the term has to name an output item. Three
/// ways it can, in order of precision:
///
/// 1. the item's label, which is how an alias is written;
/// 2. the aggregate call itself: its function, argument, `DISTINCT`, second
///    argument and `ORDER BY`, of an item with no `FILTER`;
/// 3. that call under casts alone that keep its order, `ORDER BY
///    SUM(a.slow_calls)` against `SUM(a.slow_calls)::bigint AS slow_calls`.
///    The cast makes that item [`SelectItem::Computed`] rather than an
///    `Aggregate`, its call one of the `inputs`.
///
/// Nothing less: an item of the same function over another argument, or
/// `coalesce(sum(x), 0)` for `sum(x)`, sorted the groups by another value and
/// said nothing. Over pgwire such a term is computed beside the items before
/// this is reached (`distinct_on::rewrite_grouped_order`).
///
/// `position_of` is where a column argument is read from, for a fold over a
/// join: its rows hold the columns by position, and `sum(a.v)` and `sum(b.v)`
/// both read a `v`. `None` for a fold over one table.
pub fn resolve_order_label(token: &str, items: &[SelectItem], position_of: &dyn Fn(&str) -> Option<u64>) -> Option<String> {
    use crate::core::rql::distinct_on::norm;
    use crate::core::rql::lexer_query::{column_name, leading_word};

    // Two items can share a label (`sum(a), sum(b)`), which finds the first.
    let key_of = |at: usize| output_key(at, items);

    let bare = column_name(token);
    // `b.k` of a join is its own column, not an item `a.k` named `k`.
    let column = if bare.len() < token.trim().trim_matches('"').len() { position_of(token) } else { None };
    let is_column = |i: &SelectItem| matches!(i, SelectItem::Column { field, .. } if Some(field.write_order) == column);
    if column.is_some()
        && let Some(at) = items.iter().position(is_column)
    {
        return Some(key_of(at));
    }
    let another = |i: &SelectItem| column.is_some() && matches!(i, SelectItem::Column { .. });
    if let Some(item) = items.iter().find(|i| i.label().eq_ignore_ascii_case(bare) && !another(i)) {
        return Some(item.label().to_string());
    }

    let call = token.trim();
    let open = call.find('(')?;
    let func = AggFunc::parse(call[..open].trim())?;
    // The whole term is the call: `sum(x) * -1` is another value.
    if crate::core::rql::expr::matching_paren(call, open) != Some(call.len() - 1) {
        return None;
    }
    let inner = call[open + 1..call.len() - 1].trim();
    let (distinct, inner) = match leading_word(inner, "DISTINCT") {
        Some(rest) => (true, rest),
        None => (false, leading_word(inner, "ALL").unwrap_or(inner)),
    };
    // `COUNT(*)` and `COUNT()` read no column.
    let reads_rows = inner.is_empty() || inner == "*";
    let (argument, second, order) = if reads_rows { (inner, None, None) } else { split_call_arguments(inner).ok()? };
    let position = if reads_rows { None } else { position_of(argument) };

    // A computed argument is named by its text.
    let same_arg = |arg: &Option<SchemaField>| match arg {
        None => reads_rows,
        Some(_) if reads_rows => false,
        Some(field) => match position {
            Some(at) => field.write_order == at,
            None => field.name.eq_ignore_ascii_case(column_name(argument)) || norm(&field.name) == norm(argument),
        },
    };
    // `sum(x ORDER BY y)` is `sum(x)`: its item keeps no order (`build_call`).
    let order = order.filter(|_| func.reads_order());
    let none = AggCall::default();
    for under_casts in [false, true] {
        for (at, item) in items.iter().enumerate() {
            let extras = match item {
                SelectItem::Aggregate { func: f, arg, filter: None, distinct: d, call, .. }
                    if !under_casts && *f == func && *d == distinct && same_arg(arg) =>
                {
                    call
                }
                SelectItem::Computed { expr, inputs, .. } if under_casts => match inputs.as_slice() {
                    [ComputedInput { func: f, arg, filter: None, distinct: d, call, .. }]
                        if *f == func
                            && *d == distinct
                            && same_arg(arg)
                            && casts_keep_order(expr, func, arg.as_ref()) =>
                    {
                        call
                    }
                    _ => continue,
                },
                _ => continue,
            };
            let extras = extras.as_deref().unwrap_or(&none);
            if same_second_argument(second, extras.delimiter.as_deref()) && same_order(order, &extras.order) {
                return Some(key_of(at));
            }
        }
    }
    None
}

/// The `order_by` key of the item of the select list `list` that `token` is
/// written as: `sum(x) / count(*)` or `sum(x)::text`, selected and sorted by.
/// For a term that [`resolve_order_label`] does not know.
pub(crate) fn resolve_order_text(token: &str, list: &str, items: &[SelectItem]) -> Option<String> {
    use crate::core::rql::distinct_on::norm;

    let written = crate::core::rql::lexer_ct::split_definitions(list);
    if written.len() != items.len() {
        return None;
    }
    let term = norm(token);
    let at = written.iter().position(|item| norm(crate::core::rql::lexer_query::split_alias(item.trim()).0) == term)?;
    Some(output_position_key(at))
}

/// Whether the second argument written in a call is the one an item has
/// ([`AggCall::delimiter`]).
fn same_second_argument(written: Option<&str>, delimiter: Option<&str>) -> bool {
    let (text, d) = match (written, delimiter) {
        (None, d) => return d.is_none(),
        (Some(text), None) => return text.get(..4).is_some_and(|w| w.eq_ignore_ascii_case("NULL")),
        (Some(text), Some(d)) => (text, d),
    };
    if text.starts_with('\'') {
        return crate::core::rql::expr::closing_quote(text)
            .is_some_and(|end| crate::core::value_codec::unquote_sql(&text[..=end]) == d);
    }
    matches!((text.parse::<f64>(), d.parse::<f64>()), (Ok(a), Ok(b)) if a == b)
}

/// Whether the `ORDER BY` written inside a call is the one an item has. Not
/// where a key is an expression, which is not kept as it was written.
fn same_order(written: Option<&str>, keys: &[AggOrderKey]) -> bool {
    let Some(written) = written else { return keys.is_empty() };
    let terms = crate::core::rql::lexer_ct::split_definitions(written);
    terms.len() == keys.len()
        && terms.iter().zip(keys).all(|(term, key)| {
            let Some((expr, modifiers)) = crate::core::rql::distinct_on::sort_term(term) else { return false };
            let descending = modifiers.starts_with(" DESC");
            let nulls_first = if modifiers.contains("NULLS") { modifiers.ends_with("FIRST") } else { descending };
            descending == key.descending
                && nulls_first == key.nulls_first
                && matches!(&key.expr, crate::core::rql::expr::Expr::Column(f)
                    if f.name.eq_ignore_ascii_case(crate::core::rql::lexer_query::column_name(expr)))
        })
}

/// Whether `expr` is casts around the one aggregate it reads, `func` of
/// `arg`, that sort as the aggregate does. A number's text does not (`10` is
/// before `9`), and a cast that rounds makes groups equal: of whole numbers
/// `bigint` and `numeric(p, s)` keep the order, of a numeric with a fraction
/// only a `numeric(p, s)` with the column's places.
fn casts_keep_order(expr: &crate::core::rql::expr::Expr, func: AggFunc, arg: Option<&SchemaField>) -> bool {
    use crate::core::rql::expr::Expr;
    let value = func.result_type(arg.map(|a| &a.db_type));
    let number = |ty: &DbType| {
        matches!(ty, DbType::I16 | DbType::I32 | DbType::I64 | DbType::F32 | DbType::F64 | DbType::DECIMAL)
    };
    // The places the value has; `None` when they are not known.
    let places = match (func, arg) {
        (AggFunc::Count, _) => Some(0),
        (AggFunc::Sum | AggFunc::Min | AggFunc::Max, Some(field)) => match field.db_type {
            DbType::I16 | DbType::I32 | DbType::I64 => Some(0),
            DbType::DECIMAL => field.scale,
            _ => None,
        },
        _ => None,
    };
    let mut at = expr;
    loop {
        at = match at {
            Expr::Column(_) => return true,
            Expr::NumericCast { value: inner, scale, .. } if places.is_some_and(|p| p <= *scale) => &**inner,
            Expr::Cast(inner, ty)
                if number(&value)
                    && (matches!(ty, DbType::DECIMAL | DbType::F64)
                        || places == Some(0) && matches!(ty, DbType::I16 | DbType::I32 | DbType::I64))
                    || *ty == value
                    || *ty == DbType::STRING && matches!(value, DbType::DATETIME | DbType::DATE) =>
            {
                &**inner
            }
            _ => return false,
        };
    }
}

/// A `HAVING` predicate: a boolean over aggregate comparisons. Parsed and
/// evaluated in [`crate::core::rql::having`]; each aggregate it reads is
/// folded per group alongside the select list's.
pub use crate::core::rql::having::Having;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HavingOp {
    Eq,
    Ne,
    Gt,
    Ge,
    Lt,
    Le,
}

impl HavingOp {
    pub fn parse(op: &str) -> Option<Self> {
        Some(match op {
            "=" | "==" => HavingOp::Eq,
            "!=" | "<>" => HavingOp::Ne,
            ">" => HavingOp::Gt,
            ">=" => HavingOp::Ge,
            "<" => HavingOp::Lt,
            "<=" => HavingOp::Le,
            _ => return None,
        })
    }

    pub(crate) fn holds(&self, ordering: std::cmp::Ordering) -> bool {
        use std::cmp::Ordering::*;
        match self {
            HavingOp::Eq => ordering == Equal,
            HavingOp::Ne => ordering != Equal,
            HavingOp::Gt => ordering == Greater,
            HavingOp::Ge => ordering != Less,
            HavingOp::Lt => ordering == Less,
            HavingOp::Le => ordering != Greater,
        }
    }
}

/// A grouping key that is not a stored column: `GROUP BY snapshot_at` where
/// `snapshot_at` labels `date_trunc('minute', created_at)`, or the expression
/// written out in the `GROUP BY` itself. No scanned column carries its bytes,
/// so the fold evaluates `expr` against each row to make the key.
#[derive(Debug, Clone)]
pub struct ComputedKey {
    /// The virtual `write_order` the synthetic field in
    /// [`AggregatePlan::group_by`] carries. Above every real field's, so it
    /// can never shadow a scanned column.
    pub write_order: u64,
    pub expr: crate::core::rql::expr::Expr,
    /// Whether `expr` is read exactly (`expr::output_is_wide`), decided once.
    pub wide: bool,
    /// The fields the expression reads, with their NULL companions — carried
    /// for the same reason as [`AggregateFilter::schema`]: the fold has no
    /// schema of its own to tell a NULL from a zero.
    pub schema: Vec<SchemaField>,
    /// Index into [`AggregatePlan::items`] of the select item this key echoes,
    /// when the key came from (or matches) a select-list expression. The emit
    /// phase fills that item's output slot with the group's key bytes.
    pub item: Option<usize>,
}

/// Everything the fold needs, resolved against the schema at parse time.
#[derive(Debug, Clone)]
pub struct AggregatePlan {
    pub items: Vec<SelectItem>,
    pub group_by: Vec<SchemaField>,
    /// The entries of `group_by` that are computed rather than read — matched
    /// to their synthetic field by `write_order`.
    pub computed_keys: Vec<ComputedKey>,
    pub having: Option<Having>,
    /// Labels to sort the output by, each as `(label, descending,
    /// nulls_first)`. Later keys only break the ties the earlier ones left.
    /// `nulls_first` is the explicit `NULLS FIRST`/`LAST`; `None` is
    /// PostgreSQL's default, where a NULL sorts as larger than every value.
    pub order_by: Vec<(String, bool, Option<bool>)>,
    pub limit: Option<u64>,
    pub offset: Option<u64>,
}

/// The single row [`fold`] would have produced for a count-only plan.
///
/// Deliberately here rather than at the call site: it has to agree with the
/// emit loop in `fold` about the output row's shape — one column per item,
/// `schema_id` being the item's index, `Acc::Count`'s little-endian `i64` — and
/// the two are only checkable against each other if they can be read together.
/// `a_counted_plan_matches_what_the_fold_would_emit` pins the agreement.
///
/// One row always, never zero: `SELECT COUNT(*)` over an empty table is `0`,
/// not an empty result. That asymmetry with `GROUP BY` — which yields no row
/// for no input — is why this cannot be folded into the grouped path.
pub fn row_count_result(plan: &AggregatePlan, count: u64) -> Vec<Row> {
    let bytes = crate::core::value_codec::count_as_bigint(count)
        .to_le_bytes()
        .to_vec();
    let mut columns: crate::core::row::row::RowColumns = SmallVec::new();
    for (i, _) in plan.items.iter().enumerate() {
        columns.push(Column {
            schema_id: crate::core::row::row::schema_id_of(i as u64),
            data: mb_from(&bytes),
            column_type: DbType::I64,
        });
    }
    vec![Row {
        position: 0,
        columns,
        length: 0,
    }]
}

/// The column a plan takes the least or greatest value of and nothing else
/// (`SELECT MIN(c) FROM t WHERE …`, `SELECT MAX(c) …`), and whether it is the
/// greatest: one item, a bare `MIN` or `MAX` of a column, no grouping, no
/// `HAVING`, no `FILTER`, no `DISTINCT`, no computed argument.
///
/// Such a statement's answer is in one row: the first by that column, or the
/// last. The caller reads only that row, by the column's order, and folds it
/// as it would fold them all, so the answer and its type are the fold's.
pub fn extremum_only(plan: &AggregatePlan) -> Option<(&SchemaField, bool)> {
    if !(plan.group_by.is_empty()
        && plan.computed_keys.is_empty()
        && plan.having.is_none()
        && plan.limit.is_none()
        && plan.offset.is_none())
    {
        return None;
    }
    match plan.items.as_slice() {
        [SelectItem::Aggregate { func, arg: Some(field), filter: None, arg_expr: None, distinct: false, call: None, .. }]
            if matches!(func, AggFunc::Min | AggFunc::Max) =>
        {
            Some((field, *func == AggFunc::Max))
        }
        _ => None,
    }
}

/// True when the plan's whole answer is "how many rows matched".
///
/// Such a plan needs no column value from any row, so the scan can count
/// matches and never build one — see
/// [`crate::core::processor::concurrent_processor::ConcurrentProcessor::process_count`].
/// The ordinary path materialises every matching row into a `Vec<Row>` before
/// folding, which for a million-row count is ~1.5 GB of `Row` to produce a
/// single integer.
///
/// Every condition here is load-bearing, and the traps are that several of them
/// are invisible in the item's `func` and `arg` alone:
///
///  * **`filter` must be `None`.** `COUNT(*) FILTER (WHERE status = 'failed')`
///    has `arg: None` exactly like a bare `COUNT(*)`, so testing only the
///    function and the argument admits it — and then it returns the count of
///    *every* matched row. That is a plausible number on a dashboard rather
///    than an error, which is the worst failure this code can have.
///  * **`arg` must be `None`.** `COUNT(col)` skips NULLs, so it needs the
///    column. `arg_expr` is excluded with it: a computed argument is never a
///    `Count`, but the pairing is what makes that safe to rely on.
///  * **No `group_by`, `computed_keys` or `having`.** Each of those reads
///    values — to form a key, to compute one, or to decide which groups
///    survive.
///  * **At least one item, and every item an aggregate.** A `Column`,
///    `Literal` or `ScalarFunc` in the select list occupies an output slot this
///    path cannot fill, and an empty plan has no answer to give.
///
///  * **`limit` and `offset` must be absent.** They shape the *aggregated*
///    output — one row here — and the fast path returns straight from the
///    executor without the paging the fold's caller would have applied. So
///    `SELECT COUNT(*) FROM t LIMIT 0` emitted its row and answered a count
///    where the correct reply is no rows at all, and `OFFSET 1` did the same.
///    Rejecting them costs nothing: they fall to the ordinary path, which
///    already handles them, and nobody writes `COUNT(*) … LIMIT 0` for speed.
///    `LIMIT 0` in particular is not exotic — drivers issue it to fetch column
///    metadata without rows.
///
/// `order_by` is not tested, and does not need to be: it orders the aggregated
/// output, and one row is already in order.
///
/// The shape of the mistake is worth remembering — this guard is an allowlist
/// over a struct, so every field of [`AggregatePlan`] it does not read is a way
/// for a query to take a path that ignores it.
pub fn is_row_count_only(plan: &AggregatePlan) -> bool {
    plan.group_by.is_empty()
        && plan.computed_keys.is_empty()
        && plan.having.is_none()
        && plan.limit.is_none()
        && plan.offset.is_none()
        && !plan.items.is_empty()
        && plan.items.iter().all(|item| match item {
            SelectItem::Aggregate { .. } => matches!(
                item,
                SelectItem::Aggregate {
                    func: AggFunc::Count,
                    arg: None,
                    filter: None,
                    arg_expr: None,
                    ..
                }
            ),
            // An expression over bare counts only (`COUNT(*)::integer`, the
            // SQL Server front end's every COUNT): its inputs are the one
            // number the scan counts, and [`counted_rows`] evaluates it. The
            // same conditions hold for each input as for an item: a FILTER
            // or an argument would need the rows.
            SelectItem::Computed { inputs, .. } => {
                !inputs.is_empty()
                    && inputs.iter().all(|input| {
                        input.func == AggFunc::Count && input.arg.is_none() && input.filter.is_none() && input.arg_expr.is_none()
                    })
            }
            SelectItem::Column { .. }
            | SelectItem::Literal { .. }
            | SelectItem::Scalar { .. }
            | SelectItem::Window { .. }
            | SelectItem::RowExpr { .. } => false,
        })
}

/// Whether this session's next fold takes part in a cluster fan-out
/// (sharding-plan.md B1c), so a shortcut that skips the fold must not run.
pub fn cluster_fold_pending() -> bool {
    #[cfg(feature = "sharding")]
    {
        use crate::core::cancel::Fold;
        if let Some(session) = crate::pgwire::current_session_cancel() {
            return match &*session.fold.lock().unwrap_or_else(|e| e.into_inner()) {
                Fold::Normal => false,
                Fold::Partial(out) => out.is_none(),
                Fold::Coordinator { consumed, .. } => !consumed,
            };
        }
    }
    false
}

/// The answer to a plan [`is_row_count_only`] admits, given how many rows
/// matched: [`row_count_result`] when every item is a bare count, and
/// otherwise the fold's own emit over accumulators that each hold the
/// count, so an expression over the counts is evaluated, typed and shown as
/// the fold shows it.
pub fn counted_rows(plan: &AggregatePlan, count: u64) -> Result<Vec<Row>, String> {
    if plan.items.iter().all(|item| matches!(item, SelectItem::Aggregate { .. })) {
        return Ok(row_count_result(plan, count));
    }
    let count = i64::try_from(count).map_err(|_| "row count out of range".to_string())?;
    let mut folder = Folder::new(plan);
    folder.key.clear();
    folder.plain.clear();
    let at = folder.group_for_key(None);
    let stride = folder.stride;
    for acc in &mut folder.accs[at * stride..(at + 1) * stride] {
        match acc {
            Acc::Count(n) => *n = count,
            // `is_row_count_only` admits no other accumulator.
            _ => return Err("a counted plan holds an aggregate other than COUNT(*)".to_string()),
        }
    }
    folder.finish()
}

/// A running accumulator for one aggregate within one group.
/// The value an [`Acc::Extreme`] holds.
pub(crate) type ExtremeValue = smallvec::SmallVec<[u8; 16]>;

#[derive(Debug, Clone)]
pub(crate) enum Acc {
    Count(i64),
    /// `any_value` and the bitwise aggregates: the value so far, as its cell.
    Held {
        value: Option<Vec<u8>>,
        joined: AggFunc,
        header: usize,
        /// Two bit strings of different lengths met.
        sizes_differ: bool,
    },
    /// Exact running total plus the count, for `SUM` and `AVG` over exact
    /// types. `scaled` records whether the input was already in `DECIMAL`
    /// units, which decides whether `AVG` has to scale before dividing.
    ExactSum {
        total: i128,
        n: i64,
        scaled: bool,
        /// The scale `total` is at when `scaled`: the column's declared one.
        scale: u32,
        /// Set once the total has left the range the accumulator can hold —
        /// an `I128` sum past `i128`, or a `U128` value above `i128::MAX`.
        /// Reported by [`Acc::finish`] as an error. A saturated or wrapped
        /// total is a plausible number, and that is the failure to avoid.
        overflow: bool,
        /// PostgreSQL's display scale of the total — the largest of its
        /// inputs': the declared `s` of a `NUMERIC(p, s)`, `0` for an integer.
        /// `AVG`'s result scale depends on it (`select_div_scale`).
        dscale: u32,
        /// For an unconstrained `NUMERIC`, whose inputs' display scales are
        /// not recorded, `dscale` is learned from the values: the fewest
        /// places each needs. (PostgreSQL keeps a written `1.50` at two; here
        /// it counts as one — the one place this can print fewer digits.)
        track_dscale: bool,
        /// Over values carrying their own scale (a column that keeps each
        /// value's, or a computed NUMERIC past the engine's nine places): `scale`
        /// grows to the most places any input carries (the total lifted with
        /// it), and the result is a cell carrying its display scale. Set at the
        /// start for such a column, or by the first such cell.
        own_scale: bool,
        /// The scale a sixteen-byte input is at once `own_scale` is set: the
        /// column's declared one, or the engine's nine.
        base: u32,
    },
    FloatSum {
        total: f64,
        n: i64,
    },
    /// `SUM`/`AVG` over NUMERIC once the total is past what [`Acc::ExactSum`]
    /// holds (an i128 at 38 places) or a value past it arrives: PostgreSQL's
    /// `numeric` sum, at the most places any input shows. `base` is the scale
    /// a sixteen-byte input is at.
    WideSum {
        total: crate::core::rql::wide_numeric::WideNum,
        n: i64,
        base: u32,
    },
    /// `SUM`/`AVG` over intervals: months, days and microseconds summed
    /// apart, as PostgreSQL's `interval_pl` adds them. Over an interval the
    /// exact accumulator read the sixteen bytes as a number and the result
    /// came back NULL. An infinite one marks a field no finite sum brings
    /// so far: `months` for the longest, `days` for the most negative
    /// ([`ENDLESS`]), and there it stays.
    IntervalSum {
        months: i64,
        days: i64,
        micros: i128,
        n: i64,
    },
    /// `SUM`/`AVG` over vectors: element by element, in double precision
    /// as pgvector's `vector_accum` keeps them. `dims` is the first value's
    /// width (0 before one), and `mismatch` a later value of another width,
    /// reported when the result is asked for: pgvector's "expected N
    /// dimensions, not M". Over a vector the exact accumulator answered NULL.
    VectorSum {
        total: Vec<f64>,
        n: i64,
        mismatch: Option<usize>,
    },
    /// `stddev`/`variance` over exact values, as PostgreSQL's
    /// `NumericAggState`: the count, sum and sum of squares, exactly. `sum`
    /// stands at `scale` places (the most any value had) and `sum_sq` at
    /// twice that.
    Moments {
        n: i64,
        sum: i128,
        sum_sq: i128,
        scale: u32,
        /// The argument's declared scale; `None` for an unconstrained NUMERIC,
        /// whose sixteen-byte cells are at the engine's nine places.
        declared: Option<u32>,
        overflow: bool,
    },
    /// [`Acc::Moments`] past what its i128 sums hold: the same sums, wide.
    WideMoments {
        n: i64,
        sum: crate::core::rql::wide_numeric::WideNum,
        sum_sq: crate::core::rql::wide_numeric::WideNum,
        declared: Option<u32>,
    },
    /// `stddev`/`variance` over floats, as PostgreSQL's `float8_accum`
    /// (Youngs–Cramer): the count, sum and sum of squared deviations.
    FloatMoments {
        n: f64,
        sx: f64,
        sxx: f64,
    },
    /// `MIN`/`MAX` keep the winning value's raw bytes, so the result has the
    /// argument's own type without a decode/encode round trip. Inline up to
    /// sixteen bytes (every number, date and time): a grouping with a
    /// million groups allocated two buffers per group for its least and
    /// greatest, and freed them again.
    Extreme {
        best: Option<ExtremeValue>,
        ty: DbType,
        want_max: bool,
        /// Text under a nondeterministic collation, compared by its key.
        collation: Option<crate::core::rql::collation::Strength>,
    },
    /// An aggregate over DISTINCT values: the set of values seen, and the
    /// accumulator of the function it feeds them into once each.
    ///
    /// A fold split across workers cannot add partial results of a DISTINCT
    /// aggregate, since a value two workers both saw counts once; the sets
    /// merge instead, and the function runs over the union at the end. NULL is
    /// not in the set: every aggregate but the collecting ones skips it. Those
    /// (`array_agg`, `json_agg`) keep one NULL among the distinct values, as
    /// PostgreSQL's do, and `null` records that one was seen; `string_agg`
    /// skips it when it is fed.
    Distinct {
        seen: std::collections::HashSet<Vec<u8>>,
        template: Box<Acc>,
        ty: DbType,
        null: bool,
        /// Text under a nondeterministic collation: one value per key, the
        /// keys seen kept here.
        collation: Option<crate::core::rql::collation::Strength>,
        keys: std::collections::HashSet<Vec<u8>>,
        /// [`AggCall::numeric_text`]: the texts are numbers, sorted as such.
        numeric_text: bool,
    },
    /// `string_agg`, `array_agg`, `json_agg`: every value of the group (NULL
    /// as `None`) with the keys of the call's `ORDER BY`, kept until the
    /// group is done and sorted then. Workers' partial lists append.
    Collect {
        values: Vec<(Vec<Option<(Vec<u8>, DbType)>>, Option<Vec<u8>>)>,
        /// Each key's direction and NULL placement: `(descending,
        /// nulls_first)`.
        order: Vec<(bool, bool)>,
        /// Over DISTINCT values, replayed with no keys: sorted by the value,
        /// descending when the call says so (PostgreSQL's DISTINCT sorts).
        by_value_descending: Option<bool>,
        /// The argument: its type and NUMERIC scale render each element.
        elem: Option<SchemaField>,
        delimiter: Option<String>,
        /// Bytes collected so far, values and keys; `usize::MAX` once past
        /// `limit`, when `values` has been let go. See [`collect_value`].
        held: usize,
        /// The most this aggregate may collect, and its name for the error.
        limit: (usize, &'static str),
    },
    /// `bool_and`, `bool_or`, `every`: whether any non-NULL value was seen,
    /// whether all were true, whether any was.
    Bools { seen: bool, all: bool, any: bool },
}

impl Acc {
    /// The accumulator for one aggregate call: [`Acc::new`], over DISTINCT
    /// values when the call says so, and taking its delimiter or `ORDER BY`.
    pub(crate) fn for_call(func: AggFunc, arg: Option<&SchemaField>, distinct: bool, call: Option<&AggCall>) -> Self {
        // The first value in the order written is known when all are in.
        let keeps = !distinct && func.keeps_values(call);
        let mut plain = Acc::new(if keeps && !func.collects() { AggFunc::ArrayAgg } else { func }, arg);
        if let Acc::Collect { order, by_value_descending, delimiter, .. } = &mut plain {
            *delimiter = call.and_then(|c| c.delimiter.clone());
            let keys = call.map(|c| c.order.as_slice()).unwrap_or(&[]);
            if distinct {
                // The keys must be the argument itself (checked at parse).
                *by_value_descending = Some(keys.first().is_some_and(|k| k.descending));
            } else {
                *order = keys.iter().map(|k| (k.descending, k.nulls_first)).collect();
            }
        }
        let collation = call.and_then(|c| c.collation).filter(|s| !s.is_binary());
        if let Acc::Extreme { collation: c, .. } = &mut plain {
            *c = collation;
        }
        match (distinct, arg) {
            (true, Some(field)) => Acc::Distinct {
                seen: std::collections::HashSet::new(),
                template: Box::new(plain),
                ty: field.db_type.clone(),
                null: false,
                collation,
                keys: std::collections::HashSet::new(),
                numeric_text: call.is_some_and(|c| c.numeric_text),
            },
            _ => plain,
        }
    }

    /// The function's own accumulator over the distinct values, for a
    /// [`Acc::Distinct`]; `None` for every other kind.
    fn resolve(&self) -> Option<Acc> {
        crate::core::stack_limit::must();
        let Acc::Distinct { seen, template, ty, null, collation, numeric_text, .. } = self else {
            return None;
        };
        let mut acc = (**template).clone();
        // In the values' order, so a function that keeps them in order
        // (`string_agg(DISTINCT s, …)`) answers the same every time, as
        // PostgreSQL's sorted DISTINCT does.
        let mut values: Vec<&Vec<u8>> = seen.iter().collect();
        match collation {
            _ if *numeric_text => {
                let number = |v: &[u8]| std::str::from_utf8(v).ok().and_then(|s| s.trim().parse::<f64>().ok());
                values.sort_by(|a, b| {
                    must_turn(A_COMPARISON * 4);
                    match (number(a), number(b)) {
                        (Some(x), Some(y)) => x.total_cmp(&y).then_with(|| a.cmp(b)),
                        _ => compare_values(a, b, ty),
                    }
                })
            }
            Some(strength) => values.sort_by(|a, b| {
                must_turn(A_COMPARISON + a.len().min(b.len()));
                crate::core::rql::collation::compare(a, b, *strength)
            }),
            None => values.sort_by(|a, b| {
                must_turn(A_COMPARISON);
                compare_values(a, b, ty)
            }),
        }
        for value in values {
            must_turn(A_COMPARISON + value.len());
            acc.accumulate(Some(value), Some(ty));
        }
        // Last, as an ascending sort puts NULL; a descending one reverses
        // the collected values and so puts it first, as PostgreSQL does.
        if *null {
            acc.accumulate(None, Some(ty));
        }
        Some(acc)
    }

    pub(crate) fn new(func: AggFunc, arg: Option<&SchemaField>) -> Self {
        match func {
            AggFunc::Count => Acc::Count(0),
            AggFunc::StringAgg
            | AggFunc::ArrayAgg
            | AggFunc::JsonAgg
            | AggFunc::JsonbAgg
            | AggFunc::PercentileCont
            | AggFunc::PercentileDisc
            | AggFunc::Mode => Acc::Collect {
                values: Vec::new(),
                order: Vec::new(),
                by_value_descending: None,
                elem: arg.cloned(),
                delimiter: None,
                held: 0,
                limit: collect_limit(func),
            },
            AggFunc::BoolAnd | AggFunc::BoolOr | AggFunc::Every => Acc::Bools { seen: false, all: true, any: false },
            AggFunc::AnyValue | AggFunc::BitAnd | AggFunc::BitOr | AggFunc::BitXor => Acc::Held {
                value: None,
                joined: func,
                // A bit string's length, which is no bit of it.
                header: if matches!(arg.map(|f| &f.db_type), Some(DbType::BIT | DbType::VARBIT)) { 4 } else { 0 },
                sizes_differ: false,
            },
            AggFunc::Min | AggFunc::Max => Acc::Extreme {
                best: None,
                ty: arg.map(|f| f.db_type.clone()).unwrap_or(DbType::I64),
                want_max: func == AggFunc::Max,
                collation: None,
            },
            AggFunc::Stddev
            | AggFunc::StddevSamp
            | AggFunc::StddevPop
            | AggFunc::Variance
            | AggFunc::VarSamp
            | AggFunc::VarPop => match arg.map(|a| &a.db_type) {
                Some(DbType::F32) | Some(DbType::F64) => Acc::FloatMoments { n: 0.0, sx: 0.0, sxx: 0.0 },
                other => Acc::Moments {
                    n: 0,
                    sum: 0,
                    sum_sq: 0,
                    scale: 0,
                    declared: match other {
                        Some(DbType::DECIMAL) => arg.and_then(|a| a.scale),
                        _ => Some(0),
                    },
                    overflow: false,
                },
            },
            AggFunc::Sum | AggFunc::Avg => match arg.map(|f| &f.db_type) {
                Some(DbType::F32) | Some(DbType::F64) => Acc::FloatSum { total: 0.0, n: 0 },
                Some(DbType::INTERVAL) => Acc::IntervalSum { months: 0, days: 0, micros: 0, n: 0 },
                Some(DbType::VECTOR | DbType::HALFVEC) => Acc::VectorSum { total: Vec::new(), n: 0, mismatch: None },
                other => {
                    let scaled = matches!(other, Some(DbType::DECIMAL));
                    let declared = arg.and_then(|f| f.scale);
                    let own_scale = arg.is_some_and(crate::core::value_codec::keeps_own_scale);
                    Acc::ExactSum {
                        total: 0,
                        n: 0,
                        scaled,
                        scale: if own_scale { 0 } else { declared.unwrap_or(DECIMAL_SCALE) },
                        overflow: false,
                        dscale: if scaled { declared.unwrap_or(0) } else { 0 },
                        track_dscale: scaled && declared.is_none() && func == AggFunc::Avg && !own_scale,
                        own_scale,
                        base: declared.unwrap_or(DECIMAL_SCALE),
                    }
                }
            },
        }
    }

    /// [`Self::accumulate`] for every row of a fixed-width column at once:
    /// the state the rows fed one at a time, in order, would leave. `false`
    /// when this accumulator over this type has no such loop, and nothing
    /// was done.
    ///
    /// What the loops save is deciding, value by value, which accumulator
    /// this is and how its argument is stored; the arithmetic is the same,
    /// in the same order, so a float sum has the same bits.
    pub(crate) fn accumulate_cells(&mut self, cells: &FixedCells<'_>, ty: &DbType) -> bool {
        match self {
            // `COUNT(col)`: the rows that have a value.
            Acc::Count(n) => {
                *n += cells.values() as i64;
                true
            }
            // Plain integers into the exact total: no scale to carry or learn.
            Acc::ExactSum { total, n, overflow, track_dscale: false, own_scale: false, .. } => {
                let Some(int) = IntCell::of(ty, cells.width) else { return false };
                // A column with no NULL in this batch is summed by a kernel
                // (`rasterizeddb_asm::sum`), exactly, and added once.
                if cells.all_present() {
                    match total.checked_add(int.sum(cells)) {
                        Some(sum) => *total = sum,
                        None => *overflow = true,
                    }
                    *n += (cells.values.len() / cells.width) as i64;
                    return true;
                }
                int.for_each(cells, |_, v| {
                    match total.checked_add(v) {
                        Some(sum) => *total = sum,
                        None => *overflow = true,
                    }
                    *n += 1;
                });
                true
            }
            Acc::FloatSum { total, n } => {
                match (ty, cells.width) {
                    (DbType::F64, 8) | (DbType::F32, 4) => {
                        let double = cells.width == 8;
                        let mut add = |value: &[u8]| {
                            *total += if double {
                                f64::from_le_bytes(value.try_into().expect("eight bytes"))
                            } else {
                                f32::from_le_bytes(value.try_into().expect("four bytes")) as f64
                            };
                            *n += 1;
                        };
                        let values = cells.values.chunks_exact(cells.width);
                        match cells.flags {
                            None => values.for_each(&mut add),
                            Some((flags, width)) => {
                                for (value, flag) in values.zip(flags.chunks_exact(width)) {
                                    if !crate::core::rql::nullable::flag_is_set(flag) {
                                        add(value);
                                    }
                                }
                            }
                        }
                    }
                    // A float total is made for a float argument only
                    // (`Acc::for_call`); anything else is not this loop's.
                    _ => return false,
                }
                true
            }
            // The column's least or greatest integer, then that one value
            // against what the accumulator holds. Equal integers are the
            // same bytes, so which of them is kept cannot show.
            Acc::Extreme { ty: own, want_max, .. } => {
                let Some(int) = IntCell::of(own, cells.width) else { return false };
                let want_max = *want_max;
                // With no NULL in the batch a kernel finds the value
                // (`rasterizeddb_asm::sum`), and its cell is its bytes.
                if cells.all_present() {
                    if let Some(v) = int.extreme(cells, want_max) {
                        self.accumulate(Some(&(v as u64).to_le_bytes()[..cells.width]), Some(ty));
                    }
                    return true;
                }
                let mut best: Option<(usize, i128)> = None;
                int.for_each(cells, |row, v| {
                    if best.is_none_or(|(_, b)| if want_max { v > b } else { v < b }) {
                        best = Some((row, v));
                    }
                });
                if let Some((row, _)) = best {
                    self.accumulate(Some(&cells.values[row * cells.width..(row + 1) * cells.width]), Some(ty));
                }
                true
            }
            _ => false,
        }
    }

    /// A NUMERIC cell's value for [`Acc::WideSum`]: a sixteen-byte one at
    /// `base` places.
    fn wide_value(b: &[u8], base: u32) -> Option<crate::core::rql::wide_numeric::WideNum> {
        crate::core::rql::wide_numeric::read_cell(b, Some(base)).map(|v| v.wide())
    }

    /// The exact total as a wide one, when it is a NUMERIC sum: at the places
    /// it stands at.
    fn widened(&self) -> Option<Acc> {
        let Acc::ExactSum { total, n, scaled, scale, overflow: false, own_scale, base, .. } = self else {
            return None;
        };
        // Nothing added yet: the sum starts at the places the values bring.
        let at = if *n == 0 { 0 } else if *own_scale || *scaled { *scale } else { 0 };
        Some(Acc::WideSum {
            total: crate::core::rql::wide_numeric::WideNum { m: num_bigint::BigInt::from(*total), s: at },
            n: *n,
            base: if *own_scale { *base } else { *scale },
        })
    }

    /// Adds a NUMERIC cell wide when it must be: the sum is already wide, the
    /// cell is, or the exact total would leave an i128. `false` leaves the
    /// cell to [`Acc::accumulate`]'s own paths.
    fn accumulate_wide(&mut self, b: &[u8]) -> bool {
        use crate::core::rql::wide_numeric::is_wide_cell;
        let past = match self {
            Acc::WideSum { .. } => true,
            Acc::ExactSum { total, n, scale, own_scale, base, overflow: false, .. } => {
                is_wide_cell(b) || {
                    // Would this one overflow the exact total, as the own-scale
                    // path below adds it? (A sixteen-byte total outside it
                    // keeps its overflow flag.)
                    let (m, own) = match crate::core::value_codec::split_decimal_cell(b) {
                        Some(v) => v,
                        None => return false,
                    };
                    let will_own = *own_scale || b.len() == 17;
                    let current = if !*own_scale && *n == 0 { 0 } else { *scale };
                    let at = own.unwrap_or(*base);
                    let to = current.max(at);
                    let lift = |v: i128, from: u32| 10i128.checked_pow(to - from.min(to)).and_then(|p| v.checked_mul(p));
                    will_own && lift(*total, current).zip(lift(m, at)).and_then(|(t, v)| t.checked_add(v)).is_none()
                }
            }
            _ => false,
        };
        if !past {
            return false;
        }
        if let Some(wide) = self.widened() {
            *self = wide;
        }
        let Acc::WideSum { total, n, base } = self else { return false };
        let Some(v) = Self::wide_value(b, *base) else { return true };
        match total.add(&v) {
            Ok(sum) => *total = sum,
            // Past numeric's own range: kept as it was; PostgreSQL's error
            // is the total's, which a later value may not bring back.
            Err(_) => return true,
        }
        *n += 1;
        true
    }

    /// The exact moments as wide ones.
    fn widened_moments(&self) -> Option<Acc> {
        use crate::core::rql::wide_numeric::WideNum;
        let Acc::Moments { n, sum, sum_sq, scale, declared, overflow: false } = self else { return None };
        Some(Acc::WideMoments {
            n: *n,
            sum: WideNum { m: num_bigint::BigInt::from(*sum), s: if *n == 0 { 0 } else { *scale } },
            sum_sq: WideNum { m: num_bigint::BigInt::from(*sum_sq), s: if *n == 0 { 0 } else { 2 * *scale } },
            declared: *declared,
        })
    }

    /// Adds one value to [`Acc::WideMoments`].
    fn add_wide_moment(&mut self, b: &[u8], t: &DbType) {
        let Acc::WideMoments { n, sum, sum_sq, declared } = self else { return };
        let v = if *t == DbType::DECIMAL && crate::core::rql::wide_numeric::is_wide_cell(b) {
            crate::core::rql::wide_numeric::WideNum::from_wide_cell(b)
        } else {
            moment_value(b, t, *declared).map(crate::core::rql::wide_numeric::WideNum::from)
        };
        let Some(v) = v else { return };
        let (Ok(a), Ok(a2)) = (sum.add(&v), v.mul(&v).and_then(|x2| sum_sq.add(&x2))) else { return };
        (*sum, *sum_sq) = (a, a2);
        *n += 1;
    }

    pub(crate) fn accumulate(&mut self, bytes: Option<&[u8]>, ty: Option<&DbType>) {
        // `stddev`/`variance` over NUMERIC: wide once a value or the sums
        // leave what the i128 sums hold.
        if let (Some(b), Some(t)) = (bytes, ty)
            && matches!(self, Acc::WideMoments { .. } | Acc::Moments { overflow: false, .. })
        {
            if matches!(self, Acc::WideMoments { .. }) {
                self.add_wide_moment(b, t);
                return;
            }
            if *t == DbType::DECIMAL && crate::core::rql::wide_numeric::is_wide_cell(b) {
                if let Some(wide) = self.widened_moments() {
                    *self = wide;
                }
                self.add_wide_moment(b, t);
                return;
            }
            let before = self.clone();
            self.accumulate_one(bytes, ty);
            if matches!(self, Acc::Moments { overflow: true, .. })
                && let Some(wide) = before.widened_moments()
            {
                *self = wide;
                self.add_wide_moment(b, t);
            }
            return;
        }
        self.accumulate_one(bytes, ty);
    }

    fn accumulate_one(&mut self, bytes: Option<&[u8]>, ty: Option<&DbType>) {
        if let (Some(b), Some(DbType::DECIMAL)) = (bytes, ty)
            && matches!(self, Acc::ExactSum { .. } | Acc::WideSum { .. })
            && self.accumulate_wide(b)
        {
            return;
        }
        match self {
            // A DISTINCT replay, or a call with no ORDER BY: no keys.
            Acc::Collect { values, held, limit, .. } => {
                // Past the limit the state says so and `finish` reports it.
                let _ = collect_value(values, held, *limit, Vec::new(), bytes);
                return;
            }
            Acc::Bools { seen, all, any } => {
                if let Some(value) = bytes {
                    let v = value.first().is_some_and(|b| *b != 0);
                    *seen = true;
                    *all &= v;
                    *any |= v;
                }
                return;
            }
            Acc::Held { value, joined, header, sizes_differ } => {
                if let Some(bytes) = bytes {
                    hold(value, *joined, *header, sizes_differ, bytes);
                }
                return;
            }
            _ => {}
        }
        if let Acc::Distinct { seen, ty: own, template, null, collation, keys, .. } = self {
            if bytes.is_none() && matches!(**template, Acc::Collect { .. }) {
                *null = true;
            }
            if let (Some(value), Some(strength)) = (bytes, *collation) {
                // One value per key: the first seen stands for the others.
                if keys.insert(crate::core::rql::collation::key_bytes(value, strength)) {
                    note_kept(2 * value.len() + 64);
                    seen.insert(value.to_vec());
                }
                return;
            }
            if let Some(value) = bytes {
                let had = (seen.len(), keys.len());
                insert_distinct(seen, keys, own, value);
                // The value, and the key of one that is not its own.
                if seen.len() > had.0 {
                    note_kept(value.len());
                }
                if keys.len() > had.1 {
                    note_kept(value.len());
                }
            }
            return;
        }
        match self {
            // Kept as a set, or folded, before this match.
            Acc::Distinct { .. } | Acc::Collect { .. } | Acc::Bools { .. } | Acc::Held { .. } => {}
            // A NUMERIC took `accumulate_wide`; anything else is not summed.
            Acc::WideSum { .. } | Acc::WideMoments { .. } => {}
            // `COUNT(*)` counts rows; `COUNT(col)` counts rows where the column
            // has a value.
            Acc::Count(n) => {
                // `ty` is `None` only for `COUNT(*)`, which counts the row
                // whatever it holds. Otherwise the row counts when the column
                // has a value — and the empty string IS a value. Testing
                // `!b.is_empty()` instead made `COUNT(col)` skip `''` along
                // with NULL, so a column of empty strings counted as zero.
                if ty.is_none() || bytes.is_some() {
                    *n += 1;
                }
            }
            Acc::ExactSum {
                total,
                n,
                overflow,
                dscale,
                track_dscale,
                scale,
                own_scale,
                base,
                ..
            } => {
                let (Some(b), Some(t)) = (bytes, ty) else {
                    return;
                };
                // A cell carrying its own scale: the total lifted to the most
                // places seen, the value added at them. The first such cell
                // turns a sixteen-byte total into one (it stands at `scale`).
                if !*own_scale && b.len() == 17 && *t == DbType::DECIMAL {
                    *own_scale = true;
                    *track_dscale = false;
                    // Nothing added yet: the total starts at the places the
                    // values bring, not at the engine's nine (which lifted
                    // `sum(i * 1e30)` past an i128).
                    if *n == 0 {
                        *scale = 0;
                    }
                }
                if *own_scale {
                    let Some((m, own)) = crate::core::value_codec::split_decimal_cell(b) else { return };
                    let own = own.unwrap_or(*base);
                    if own > *scale {
                        match 10i128.checked_pow(own - *scale).and_then(|p| total.checked_mul(p)) {
                            Some(lifted) => *total = lifted,
                            None => *overflow = true,
                        }
                        *scale = own;
                    }
                    match 10i128
                        .checked_pow(*scale - own)
                        .and_then(|p| m.checked_mul(p))
                        .and_then(|v| total.checked_add(v))
                    {
                        Some(sum) => *total = sum,
                        None => *overflow = true,
                    }
                    *dscale = (*dscale).max(own);
                    *n += 1;
                    return;
                }
                if *track_dscale {
                    if let Some(v) = decode_exact(b, t) {
                        // The fewest places this value needs at `scale`.
                        let mut places = *scale;
                        let mut m = v.unsigned_abs();
                        while places > 0 && m % 10 == 0 {
                            m /= 10;
                            places -= 1;
                        }
                        *dscale = (*dscale).max(if v == 0 { 0 } else { places });
                    }
                }
                // A `U128` above `i128::MAX` has no `i128`; it is an overflow
                // of the accumulator, never a negative number.
                if matches!(t, DbType::U128) && b.len() == 16 {
                    let v = u128::from_le_bytes(b.try_into().expect("sixteen bytes"));
                    match i128::try_from(v) {
                        Ok(v) => match total.checked_add(v) {
                            Some(sum) => *total = sum,
                            None => *overflow = true,
                        },
                        Err(_) => *overflow = true,
                    }
                    *n += 1;
                    return;
                }
                if let Some(v) = decode_exact(b, t) {
                    // Checked, not saturating: a saturated total is a number,
                    // and `finish` could not tell it from a real one.
                    match total.checked_add(v) {
                        Some(sum) => *total = sum,
                        None => *overflow = true,
                    }
                    *n += 1;
                }
            }
            Acc::VectorSum { total, n, mismatch } => {
                let Some(v) = bytes.and_then(crate::core::vector::decode) else {
                    return;
                };
                if *n == 0 {
                    total.clear();
                    total.resize(v.len(), 0.0);
                } else if v.len() != total.len() {
                    mismatch.get_or_insert(v.len());
                    return;
                }
                for (t, x) in total.iter_mut().zip(&v) {
                    *t += *x as f64;
                }
                *n += 1;
            }
            Acc::IntervalSum { months, days, micros, n } => {
                let Some(iv) = bytes.and_then(crate::core::pg_types::decode_interval) else {
                    return;
                };
                *n += 1;
                match iv.infinity() {
                    Some(true) => *months = ENDLESS,
                    Some(false) => *days = ENDLESS,
                    None => {
                        *months = onward(*months, iv.months as i64);
                        *days = onward(*days, iv.days as i64);
                        *micros += iv.micros as i128;
                    }
                }
            }
            Acc::FloatSum { total, n } => {
                let (Some(b), Some(t)) = (bytes, ty) else {
                    return;
                };
                if let Some(v) = decode_float(b, t) {
                    *total += v;
                    *n += 1;
                }
            }
            Acc::Moments { n, sum, sum_sq, scale, declared, overflow } => {
                let (Some(b), Some(t)) = (bytes, ty) else {
                    return;
                };
                let Some(v) = moment_value(b, t, *declared) else { return };
                // Both sums lifted to the most places seen, then the value
                // added at them; checked, as a wrapped sum is a number.
                if v.s > *scale {
                    let d = v.s - *scale;
                    match (
                        10i128.checked_pow(d).and_then(|p| sum.checked_mul(p)),
                        10i128.checked_pow(2 * d).and_then(|p| sum_sq.checked_mul(p)),
                    ) {
                        (Some(a), Some(b)) => (*sum, *sum_sq) = (a, b),
                        _ => *overflow = true,
                    }
                    *scale = v.s;
                }
                match 10i128.checked_pow(*scale - v.s).and_then(|p| v.m.checked_mul(p)) {
                    Some(x) => match (sum.checked_add(x), x.checked_mul(x).and_then(|x2| sum_sq.checked_add(x2))) {
                        (Some(a), Some(b)) => (*sum, *sum_sq) = (a, b),
                        _ => *overflow = true,
                    },
                    None => *overflow = true,
                }
                *n += 1;
            }
            Acc::FloatMoments { n, sx, sxx } => {
                let (Some(b), Some(t)) = (bytes, ty) else {
                    return;
                };
                if let Some(v) = decode_float(b, t) {
                    // `float8_accum`, step for step, so the last bits agree.
                    let before = *n;
                    *n += 1.0;
                    *sx += v;
                    if before > 0.0 {
                        let tmp = v * *n - *sx;
                        *sxx += tmp * tmp / (*n * before);
                    } else {
                        *sxx = 0.0;
                    }
                }
            }
            Acc::Extreme {
                best,
                ty: acc_ty,
                want_max,
                collation,
            } => {
                let Some(b) = bytes else { return };
                // A NULL arrives as `None` (its cell retyped from the
                // companion, `retype_nulls_from_flags`). Empty bytes of a
                // fixed-width type are no value; of text they are `''`, which
                // is one — the least there is — and a `character(n)` of
                // spaces is stored as it. Skipped, `min(s)` over `''` and `'b'`
                // answered `'b'`.
                if b.is_empty() && !acc_ty.is_variable_width() {
                    return;
                }
                match best {
                    None => *best = Some(ExtremeValue::from_slice(b)),
                    Some(current) => {
                        let ord = match collation {
                            Some(strength) => crate::core::rql::collation::compare(b, current, *strength),
                            None => compare_values(b, current, acc_ty),
                        };
                        // A NUMERIC carrying its own scale ties to the later
                        // value, as `numeric_larger`/`numeric_smaller` return
                        // their second argument: max(1.5, 1.50) is 1.50.
                        let replace = if *want_max {
                            ord == std::cmp::Ordering::Greater
                        } else {
                            ord == std::cmp::Ordering::Less
                        } || (ord == std::cmp::Ordering::Equal && crate::core::value_codec::is_numeric_cell_with_scale(b) && *acc_ty == DbType::DECIMAL);
                        // Overwritten in place: the winner changes often on
                        // unordered input, and a fresh allocation per change
                        // was most of what MIN/MAX cost.
                        if replace {
                            current.clear();
                            current.extend_from_slice(b);
                        }
                    }
                }
            }
        }
    }

    /// Adds `other` — the same accumulator over a disjoint set of rows — into
    /// this one, so a fold split across workers can be combined.
    ///
    /// Exact totals add checked, as `accumulate` does: an overflow in either
    /// part, or in the sum of the two, is reported by `finish`.
    pub(crate) fn merge(&mut self, other: &Acc) {
        if matches!(self, Acc::WideMoments { .. }) || matches!(other, Acc::WideMoments { .. }) {
            let theirs = match other {
                Acc::WideMoments { .. } => Some(other.clone()),
                Acc::Moments { .. } => other.widened_moments(),
                _ => None,
            };
            if let Some(mine) = self.widened_moments() {
                *self = mine;
            }
            if let (Acc::WideMoments { n, sum, sum_sq, .. }, Some(Acc::WideMoments { n: n2, sum: s2, sum_sq: q2, .. })) =
                (&mut *self, theirs)
                && let (Ok(a), Ok(a2)) = (sum.add(&s2), sum_sq.add(&q2))
            {
                (*sum, *sum_sq) = (a, a2);
                *n += n2;
            }
            return;
        }
        // Either partial wide: both are.
        if matches!(self, Acc::WideSum { .. }) || matches!(other, Acc::WideSum { .. }) {
            let theirs = match other {
                Acc::WideSum { .. } => Some(other.clone()),
                Acc::ExactSum { .. } => other.widened(),
                _ => None,
            };
            if let Some(mine) = self.widened() {
                *self = mine;
            }
            if let (Acc::WideSum { total, n, .. }, Some(Acc::WideSum { total: t2, n: n2, .. })) = (&mut *self, theirs) {
                if let Ok(sum) = total.add(&t2) {
                    *total = sum;
                }
                *n += n2;
                return;
            }
        }
        if let (
            Acc::Distinct { seen, null, collation, keys, ty, .. },
            Acc::Distinct { seen: theirs, null: their_null, keys: their_keys, .. },
        ) = (&mut *self, other)
        {
            theirs.iter().for_each(|v| note_kept(v.len()));
            match collation {
                // No value on either side is in other bytes than its key.
                None if keys.is_empty()
                    && their_keys.is_empty()
                    && *ty != DbType::JSONB
                    && !crate::core::pg_types::has_group_key(ty) =>
                {
                    seen.extend(theirs.iter().cloned())
                }
                None => {
                    // (In a fixed order here too.)
                    let mut theirs: Vec<&Vec<u8>> = theirs.iter().collect();
                    theirs.sort();
                    for value in theirs {
                        insert_distinct(seen, keys, ty, value);
                    }
                }
                Some(strength) => {
                    // In a fixed order, so which spelling stands for a key
                    // does not depend on how the rows were split.
                    let mut theirs: Vec<&Vec<u8>> = theirs.iter().collect();
                    theirs.sort();
                    for value in theirs {
                        if keys.insert(crate::core::rql::collation::key_bytes(value, *strength)) {
                            seen.insert(value.clone());
                        }
                    }
                }
            }
            *null |= *their_null;
            return;
        }
        match (self, other) {
            (Acc::Collect { values, held, limit, .. }, Acc::Collect { values: theirs, held: their_held, .. }) => {
                let total = held.saturating_add(*their_held);
                if total > limit.0 {
                    *values = Vec::new();
                    *held = usize::MAX;
                } else {
                    note_kept(*their_held + 64 * theirs.len());
                    values.extend(theirs.iter().cloned());
                    *held = total;
                }
            }
            (Acc::Held { value, joined, header, sizes_differ }, Acc::Held { value: theirs, sizes_differ: s2, .. }) => {
                *sizes_differ |= *s2;
                if let Some(bytes) = theirs {
                    hold(value, *joined, *header, sizes_differ, bytes);
                }
            }
            (Acc::Bools { seen, all, any }, Acc::Bools { seen: s2, all: a2, any: y2 }) => {
                *seen |= *s2;
                *all &= *a2;
                *any |= *y2;
            }
            (Acc::Count(a), Acc::Count(b)) => *a += *b,
            (
                Acc::Moments { n, sum, sum_sq, scale, overflow, .. },
                Acc::Moments { n: n2, sum: sum2, sum_sq: sq2, scale: s2, overflow: o2, .. },
            ) => {
                let lift = |v: i128, d: u32| 10i128.checked_pow(d).and_then(|p| v.checked_mul(p));
                let to = (*scale).max(*s2);
                let mine = lift(*sum, to - *scale).zip(lift(*sum_sq, 2 * (to - *scale)));
                let theirs = lift(*sum2, to - *s2).zip(lift(*sq2, 2 * (to - *s2)));
                match (mine, theirs) {
                    (Some((a, a2)), Some((b, b2))) => match (a.checked_add(b), a2.checked_add(b2)) {
                        (Some(x), Some(x2)) => (*sum, *sum_sq) = (x, x2),
                        _ => *overflow = true,
                    },
                    _ => *overflow = true,
                }
                *scale = to;
                *n += *n2;
                *overflow |= *o2;
            }
            // `float8_combine`.
            (Acc::FloatMoments { n, sx, sxx }, Acc::FloatMoments { n: n2, sx: sx2, sxx: sxx2 }) => {
                if *n2 == 0.0 {
                    return;
                }
                if *n == 0.0 {
                    (*n, *sx, *sxx) = (*n2, *sx2, *sxx2);
                    return;
                }
                let total = *n + *n2;
                let tmp = *sx / *n - *sx2 / *n2;
                *sxx = *sxx + *sxx2 + *n * *n2 * tmp * tmp / total;
                *sx += *sx2;
                *n = total;
            }
            (
                Acc::ExactSum {
                    total,
                    n,
                    overflow,
                    dscale,
                    scale,
                    own_scale,
                    ..
                },
                Acc::ExactSum {
                    total: t2,
                    n: n2,
                    overflow: o2,
                    dscale: d2,
                    scale: s2,
                    own_scale: own2,
                    ..
                },
            ) => {
                // Partials over values carrying their own scale may stand at
                // different places: both at the more.
                *overflow |= *o2;
                if *n2 == 0 {
                    return;
                }
                // Nothing added here yet: this one stands where the other
                // does, as the first value sets it. Kept at the engine's nine
                // places, `sum(price * qty)` came out of a merge with nine.
                if *n == 0 {
                    (*total, *scale, *own_scale) = (*t2, *s2, *own2);
                    *n = *n2;
                    *dscale = (*dscale).max(*d2);
                    return;
                }
                let mut t2 = *t2;
                *own_scale |= *own2;
                if *own_scale && *s2 != *scale {
                    let lift = |v: i128, from: u32, to: u32| 10i128.checked_pow(to - from).and_then(|p| v.checked_mul(p));
                    if *s2 > *scale {
                        match lift(*total, *scale, *s2) {
                            Some(v) => *total = v,
                            None => *overflow = true,
                        }
                        *scale = *s2;
                    } else {
                        match lift(t2, *s2, *scale) {
                            Some(v) => t2 = v,
                            None => *overflow = true,
                        }
                    }
                }
                let t2 = &t2;
                match total.checked_add(*t2) {
                    Some(sum) => *total = sum,
                    None => *overflow = true,
                }
                *n += *n2;
                *dscale = (*dscale).max(*d2);
            }
            (Acc::FloatSum { total, n }, Acc::FloatSum { total: t2, n: n2 }) => {
                *total += *t2;
                *n += *n2;
            }
            (Acc::VectorSum { total, n, mismatch }, Acc::VectorSum { total: t2, n: n2, mismatch: m2 }) => {
                if mismatch.is_none() {
                    *mismatch = *m2;
                }
                if *n2 == 0 {
                } else if *n == 0 {
                    total.clone_from(t2);
                    *n = *n2;
                } else if t2.len() != total.len() {
                    mismatch.get_or_insert(t2.len());
                } else {
                    for (t, x) in total.iter_mut().zip(t2) {
                        *t += *x;
                    }
                    *n += *n2;
                }
            }
            (
                Acc::IntervalSum { months, days, micros, n },
                Acc::IntervalSum { months: m2, days: d2, micros: u2, n: n2 },
            ) => {
                *months = onward(*months, *m2);
                *days = onward(*days, *d2);
                *micros += *u2;
                *n += *n2;
            }
            (
                Acc::Extreme {
                    best, ty, want_max, collation,
                },
                Acc::Extreme { best: Some(b2), .. },
            ) => match best {
                None => *best = Some(b2.clone()),
                Some(current) => {
                    let ord = match collation {
                        Some(strength) => crate::core::rql::collation::compare(b2, current, *strength),
                        None => compare_values(b2, current, ty),
                    };
                    let replace = if *want_max {
                        ord == std::cmp::Ordering::Greater
                    } else {
                        ord == std::cmp::Ordering::Less
                    };
                    if replace {
                        current.clear();
                        current.extend_from_slice(b2);
                    }
                }
            },
            // An empty extreme adds nothing; mismatched kinds cannot occur for
            // folders built from one plan.
            _ => {}
        }
    }

    /// Like [`Acc::finish`], but reports SQL NULL as `None`.
    ///
    /// `finish` returns zero bytes for a `MIN`/`MAX` that saw no value, which
    /// reads back as the number 0. That is the wrong answer for
    /// `COALESCE(MAX(x), 0)` — the COALESCE would never fire, and a group whose
    /// values were all NULL would be indistinguishable from one whose maximum
    /// really is zero. Only the computed-expression path uses this; the existing
    /// aggregate output keeps its current shape.
    pub(crate) fn finish_nullable(&self, func: AggFunc, result_type: &DbType) -> Result<Option<Vec<u8>>, String> {
        if let Some(resolved) = self.resolve() {
            return resolved.finish_nullable(func, result_type);
        }
        if let Some((variance, sample)) = func.moments() {
            return self.finish_moments(variance, sample);
        }
        match self {
            Acc::Collect { .. } => return self.finish_collected(func),
            Acc::Bools { seen, all, any } => {
                return Ok(seen.then(|| vec![u8::from(if func == AggFunc::BoolOr { *any } else { *all })]));
            }
            Acc::Held { sizes_differ: true, joined, .. } => {
                let verb = match joined {
                    AggFunc::BitAnd => "AND",
                    AggFunc::BitOr => "OR",
                    _ => "XOR",
                };
                return Err(format!("cannot {verb} bit strings of different sizes"));
            }
            Acc::Held { value, .. } => return Ok(value.clone()),
            _ => {}
        }
        if let Acc::WideSum { total, n, .. } = self {
            use crate::core::rql::wide_numeric::{AnyNum, WideNum};
            if *n == 0 {
                return Ok(None);
            }
            let value = match func {
                AggFunc::Avg => total.div(&WideNum::int(num_bigint::BigInt::from(*n)))?,
                _ => total.clone(),
            };
            return Ok(Some(AnyNum::from(value).to_cell()));
        }
        match self {
            Acc::Extreme { best: None, .. } => Ok(None),
            // SUM and AVG over no rows at all are NULL in SQL; COUNT is not.
            Acc::ExactSum { n: 0, .. }
            | Acc::FloatSum { n: 0, .. }
            | Acc::IntervalSum { n: 0, .. }
            | Acc::VectorSum { n: 0, mismatch: None, .. }
                if !matches!(func, AggFunc::Count) =>
            {
                Ok(None)
            }
            _ => self.finish(func, result_type).map(Some),
        }
    }

    /// `string_agg`, `array_agg`, `json_agg`, `jsonb_agg` over the values
    /// kept, in the call's order: NULL over no rows (and `string_agg` over no
    /// non-NULL value), as in PostgreSQL.
    fn finish_collected(&self, func: AggFunc) -> Result<Option<Vec<u8>>, String> {
        let Acc::Collect { values, order, by_value_descending, elem, delimiter, held, limit } = self else {
            return Ok(None);
        };
        if *held == usize::MAX {
            return Err(collect_too_large(*limit));
        }
        // What is made beside the values: the list, an array's elements each
        // on its own, and the text a jsonb is read from.
        let many = values.len() as u64;
        let beside = match func {
            AggFunc::ArrayAgg => 64 * many,
            AggFunc::JsonbAgg => *held as u64 + 64 * many,
            _ => 0,
        };
        let _room = crate::core::large_memory::room_for_value(*held as u64, beside)?;
        let mut values: Vec<&(Vec<Option<(Vec<u8>, DbType)>>, Option<Vec<u8>>)> = values.iter().collect();
        if !order.is_empty() {
            values.sort_by(|a, b| {
                must_turn(A_COMPARISON);
                for (i, (descending, nulls_first)) in order.iter().enumerate() {
                    let ord = match (a.0.get(i).and_then(|k| k.as_ref()), b.0.get(i).and_then(|k| k.as_ref())) {
                        (None, None) => std::cmp::Ordering::Equal,
                        (None, Some(_)) => if *nulls_first { std::cmp::Ordering::Less } else { std::cmp::Ordering::Greater },
                        (Some(_), None) => if *nulls_first { std::cmp::Ordering::Greater } else { std::cmp::Ordering::Less },
                        (Some((x, tx)), Some((y, _))) => {
                            let o = compare_values(x, y, tx);
                            if *descending { o.reverse() } else { o }
                        }
                    };
                    if ord != std::cmp::Ordering::Equal {
                        return ord;
                    }
                }
                std::cmp::Ordering::Equal
            });
        } else if by_value_descending == &Some(true) {
            values.reverse();
        }
        let element = |bytes: &[u8]| -> Result<String, String> {
            let Some(field) = elem else { return Err("an aggregate with no argument".to_string()) };
            let ty = field.literal_type();
            let scale = if ty == DbType::DECIMAL && !crate::core::value_codec::keeps_own_scale(field) {
                Some(field.scale.unwrap_or(DECIMAL_SCALE))
            } else {
                None
            };
            if ty == DbType::BOOL {
                return Ok(if bytes.first().is_some_and(|b| *b != 0) { "true" } else { "false" }.to_string());
            }
            if ty == DbType::JSONB {
                let mut out = Vec::new();
                crate::core::jsonb::render_text_into(bytes, &mut out)?;
                return String::from_utf8(out).map_err(|e| e.to_string());
            }
            crate::pgwire::format_column_text_scaled(ty.clone(), bytes, scale)
                .ok_or_else(|| format!("a {} value could not be rendered for {}", crate::core::value_codec::pg_input_type_name(&ty), func.name()))
        };
        match func {
            // The longest run of equal values in the call's order (equal
            // values sort together); a tie goes to the run met first.
            AggFunc::Mode => {
                let present: Vec<&Vec<u8>> = values.iter().filter_map(|(_, v)| v.as_ref()).collect();
                let ty = elem.as_ref().map_or(DbType::UNKNOWN, |f| f.db_type.clone());
                let by_value = crate::core::value_codec::needs_equality_key(&ty);
                let mut best: Option<(&Vec<u8>, usize)> = None;
                let mut i = 0;
                while i < present.len() {
                    let mut j = i + 1;
                    let key = by_value.then(|| crate::core::value_codec::computed_equality_key(&ty, present[i]));
                    while j < present.len()
                        && (present[j] == present[i]
                            || key.as_ref().is_some_and(|key| {
                                *key == crate::core::value_codec::computed_equality_key(&ty, present[j])
                            }))
                    {
                        j += 1;
                    }
                    if best.is_none_or(|(_, n)| j - i > n) {
                        best = Some((present[i], j - i));
                    }
                    i = j;
                }
                Ok(best.map(|(v, _)| v.clone()))
            }
            // `any_value(x ORDER BY y)`: the first that is not NULL.
            AggFunc::AnyValue => Ok(values.iter().find_map(|(_, v)| v.clone())),
            // Over the non-NULL values, in the call's order: NULL when there
            // are none, as in PostgreSQL.
            AggFunc::PercentileCont | AggFunc::PercentileDisc => {
                let present: Vec<&Vec<u8>> = values.iter().filter_map(|(_, v)| v.as_ref()).collect();
                if present.is_empty() {
                    return Ok(None);
                }
                let fraction: f64 = delimiter.as_deref().unwrap_or("0").parse().unwrap_or(0.0);
                let n = present.len();
                if func == AggFunc::PercentileDisc {
                    // The first value whose cumulative share reaches the
                    // fraction: position ceil(f * n), 1-based, at least 1.
                    let at = ((fraction * n as f64).ceil() as usize).clamp(1, n) - 1;
                    return Ok(Some(present[at].clone()));
                }
                let number = |bytes: &[u8]| -> Result<f64, String> {
                    element(bytes)?
                        .trim()
                        .parse::<f64>()
                        .map_err(|e| format!("percentile_cont could not read a value as a number: {e}"))
                };
                let position = fraction * (n - 1) as f64;
                let (lo, hi) = (position.floor() as usize, position.ceil() as usize);
                let low = number(present[lo])?;
                let value = if lo == hi { low } else { low + (position - lo as f64) * (number(present[hi])? - low) };
                Ok(Some(value.to_le_bytes().to_vec()))
            }
            AggFunc::StringAgg => {
                let present: Vec<&Vec<u8>> = values.iter().filter_map(|(_, v)| v.as_ref()).collect();
                if present.is_empty() {
                    return Ok(None);
                }
                let sep = delimiter.as_deref().unwrap_or("");
                let bytes = matches!(elem.as_ref().map(|f| &f.db_type), Some(DbType::BYTEA));
                if let Some(keys) = sep.strip_prefix(OWN_DELIMITERS)
                    && let Some(mut pairs) = present.iter().map(|v| own_delimiter(v, bytes)).collect::<Option<Vec<_>>>()
                {
                    if !keys.is_empty() {
                        pairs.sort_by(|a, b| pairs_in_order(keys, a, b));
                    }
                    let mut out = Vec::new();
                    for (i, (value, own)) in pairs.into_iter().enumerate() {
                        if i > 0 {
                            out.extend_from_slice(own.unwrap_or_default());
                        }
                        out.extend_from_slice(value);
                    }
                    return Ok(Some(out));
                }
                // Bytes are joined by bytes: `'\x00'` is one of them.
                let sep = match elem.as_ref().map(|f| &f.db_type) {
                    Some(DbType::BYTEA) => std::borrow::Cow::Owned(
                        crate::core::value_codec::byteain(sep)?,
                    ),
                    _ => std::borrow::Cow::Borrowed(sep.as_bytes()),
                };
                let mut out = Vec::new();
                for (i, v) in present.iter().enumerate() {
                    if i > 0 {
                        out.extend_from_slice(&sep);
                    }
                    let text = match elem.as_ref().map(|f| &f.db_type) {
                        Some(DbType::CHAR) => crate::core::value_codec::legacy_char_text(v).as_bytes(),
                        _ => v.as_slice(),
                    };
                    out.extend_from_slice(text);
                }
                Ok(Some(out))
            }
            AggFunc::ArrayAgg => {
                if values.is_empty() {
                    return Ok(None);
                }
                // A boolean is `t` or `f` in an array (`boolout`); its own
                // text is `true`, and `array_agg(f)` printed `{true,false}`.
                let boolean = matches!(elem.as_ref().map(|f| &f.db_type), Some(DbType::BOOL));
                // Arrays of one shape make an array of a dimension more
                // (`{{1,2},{3,4}}`), not one of their texts.
                if matches!(elem.as_ref().map(|f| f.literal_type()), Some(DbType::ARRAY | DbType::ARRAYOF(_))) {
                    return collected_arrays(values.iter().map(|(_, v)| v.as_deref())).map(Some);
                }
                // Built from the elements: through the array's text it took
                // several times the values' size beside them.
                let mut texts: Vec<Option<String>> = Vec::with_capacity(values.len());
                for (_, v) in &values {
                    texts.push(match v {
                        None => None,
                        // (An array holds a record with its fields' types.)
                        Some(bytes) if matches!(elem.as_ref().map(|f| &f.db_type), Some(DbType::RECORD)) => {
                            Some(crate::core::rql::records::held(bytes))
                        }
                        Some(bytes) => {
                            let value = element(bytes)?;
                            Some(match value.as_str() {
                                "true" if boolean => "t".to_string(),
                                "false" if boolean => "f".to_string(),
                                _ => value,
                            })
                        }
                    });
                }
                // Under the argument's element OID, so the array orders as
                // PostgreSQL's `array_agg` of that type does (`{10}` after
                // `{9}` for integers; `value_codec::array_order`).
                let oid = elem
                    .as_ref()
                    .map_or(25, |f| crate::core::value_codec::array_oid_for(&f.literal_type()));
                Ok(Some(crate::core::value_codec::build_array_dims(
                    oid,
                    &[texts.len()],
                    texts.iter().map(|t| t.as_deref().map(str::as_bytes)),
                )))
            }
            AggFunc::JsonAgg | AggFunc::JsonbAgg => {
                if values.is_empty() {
                    return Ok(None);
                }
                let ty = elem.as_ref().map(|f| f.literal_type()).unwrap_or(DbType::NULL);
                let array = matches!(ty, DbType::ARRAY | DbType::ARRAYOF(_));
                // A whole row (`whole_rows`): its argument says it is one.
                let row = elem.as_ref().is_some_and(|f| {
                    const ROW: &str = "__rdb_row_json";
                    f.name.trim_start().get(..ROW.len()).is_some_and(|name| name.eq_ignore_ascii_case(ROW))
                });
                // A `character(n)` value is written with its padding.
                let padded = elem.as_ref().and_then(|f| f.text_typmod()).and_then(|t| match t {
                    crate::core::rql::type_modifier::TextTypmod::Bpchar(n) if !crate::core::statement_clock::front_end() => Some(n),
                    _ => None,
                });
                let mut text = String::from("[");
                for (i, (_, v)) in values.iter().enumerate() {
                    if i > 0 {
                        // `json_agg` starts a line for each array and row
                        // that is there.
                        text.push_str(if v.is_some() && (array || row || ty == DbType::RECORD) { ", \n " } else { ", " });
                    }
                    match v {
                        None => text.push_str("null"),
                        Some(bytes) if array => text.push_str(&crate::core::rql::pg_functions::more::array_json(
                            &crate::core::rql::expr::Value::Data { bytes: bytes.clone(), db_type: DbType::ARRAY },
                        )?),
                        Some(bytes) if ty == DbType::RECORD => text.push_str(&crate::core::rql::records::json(bytes)?),
                        Some(bytes) => {
                            let rendered = element(bytes)?;
                            match ty {
                                DbType::I8 | DbType::I16 | DbType::I32 | DbType::I64 | DbType::I128 | DbType::U8
                                | DbType::U16 | DbType::U32 | DbType::U64 | DbType::U128 | DbType::DECIMAL => text.push_str(&rendered),
                                // A float's NaN and infinities are no JSON
                                // number: PostgreSQL quotes them.
                                DbType::F32 | DbType::F64 => {
                                    if rendered.parse::<f64>().is_ok_and(f64::is_finite) {
                                        text.push_str(&rendered)
                                    } else {
                                        text.push_str(&json_string(&rendered))
                                    }
                                }
                                // A `json` value is JSON already: written as
                                // it is, never quoted as a string (which made
                                // `json_agg(json_build_object(…))` an array
                                // of strings).
                                DbType::BOOL | DbType::JSONB | DbType::JSONTEXT => text.push_str(&rendered),
                                // `to_json` writes a timestamp in ISO 8601.
                                DbType::TIMESTAMP => text.push_str(&json_string(&rendered.replacen(' ', "T", 1))),
                                // And a `timestamptz` with its offset in full
                                // (`+00:00`), as PostgreSQL's JSON form has it.
                                DbType::DATETIME => text.push_str(&json_string(&json_timestamptz(&rendered))),
                                _ => match padded {
                                    Some(n) => text.push_str(&json_string(&crate::core::rql::type_modifier::pad_to(&rendered, n))),
                                    None => text.push_str(&json_string(&rendered)),
                                },
                            }
                        }
                    }
                }
                text.push(']');
                if matches!(func, AggFunc::JsonAgg) {
                    // `json` is stored as its text.
                    return Ok(Some(text.into_bytes()));
                }
                crate::core::jsonb::encode_text(&text).map(Some)
            }
            _ => Ok(None),
        }
    }

    /// `stddev`/`variance`, as PostgreSQL's `numeric_stddev_internal` and
    /// `float8_var_*`/`float8_stddev_*`: NULL over no rows, and for a sample
    /// over one. The exact answer is a cell carrying its display scale:
    /// `(n·Σx² − (Σx)²) / (n(n−1))` at `select_div_scale`'s places (0 when
    /// the numerator is not positive), its square root at the same places.
    fn finish_moments(&self, variance: bool, sample: bool) -> Result<Option<Vec<u8>>, String> {
        use crate::core::rql::pg_numeric::PgNum;
        match self {
            Acc::Moments { n, sum, sum_sq, scale, overflow, .. } => {
                if *overflow {
                    return Err(out_of_range(&DbType::DECIMAL));
                }
                if *n == 0 || (sample && *n == 1) {
                    return Ok(None);
                }
                let past = || crate::core::rql::expr::PAST_38_DIGITS.to_string();
                let x = PgNum::new(*sum, *scale).ok_or_else(past)?;
                let x2 = PgNum::new(*sum_sq, 2 * *scale).ok_or_else(past)?;
                let n_num = PgNum::int(*n as i128);
                let numerator = n_num.mul(x2).and_then(|nx2| x.mul(x).and_then(|xx| nx2.sub(xx))).ok_or_else(past)?;
                if numerator.m <= 0 {
                    return Ok(Some(crate::core::value_codec::decimal_cell_with_scale(0, 0)));
                }
                let pairs = if sample { (*n as i128) * (*n as i128 - 1) } else { (*n as i128) * (*n as i128) };
                let var = numerator.div(PgNum::int(pairs)).map_err(str::to_string)?.ok_or_else(past)?;
                let value = if variance { var } else { var.sqrt_at(var.s).ok_or_else(past)? };
                Ok(Some(crate::core::value_codec::decimal_cell_with_scale(value.m, value.s)))
            }
            Acc::WideMoments { n, sum, sum_sq, .. } => {
                use crate::core::rql::wide_numeric::{AnyNum, WideNum};
                use num_traits::Signed;
                if *n == 0 || (sample && *n == 1) {
                    return Ok(None);
                }
                let count = WideNum::int(num_bigint::BigInt::from(*n));
                let numerator = count.mul(sum_sq)?.sub(&sum.mul(sum)?)?;
                if !numerator.m.is_positive() {
                    return Ok(Some(crate::core::value_codec::decimal_cell_with_scale(0, 0)));
                }
                let pairs = num_bigint::BigInt::from(*n) * num_bigint::BigInt::from(if sample { *n - 1 } else { *n });
                let var = numerator.div(&WideNum::int(pairs))?;
                let value = if variance { var } else { var.sqrt_at(var.s).ok_or("numeric out of range")? };
                Ok(Some(AnyNum::from(value).to_cell()))
            }
            Acc::FloatMoments { n, sxx, .. } => {
                if *n == 0.0 || (sample && *n <= 1.0) {
                    return Ok(None);
                }
                let var = *sxx / if sample { *n - 1.0 } else { *n };
                let value = if variance { var } else { var.sqrt() };
                Ok(Some(value.to_le_bytes().to_vec()))
            }
            _ => Err("a dispersion aggregate reached the wrong accumulator".to_string()),
        }
    }

    /// An exact `AVG` as PostgreSQL computes it: `numeric_div(sum, count)`,
    /// rounded half away from zero at the scale `select_div_scale` picks for
    /// *this* sum and count. Returns the unscaled value and that scale, or
    /// `None` for an average over no rows (SQL NULL), or for an accumulator
    /// that is not exact.
    ///
    /// `select_div_scale` (numeric.c): with the weight and leading base-10000
    /// digit of each operand, the quotient's weight is estimated as
    /// `weight1 - weight2`, one less when `firstdigit1 <= firstdigit2`; the
    /// scale is `16 - 4 * qweight`, at least either operand's display scale and
    /// within `[0, 1000]`. So the scale varies per value: `avg(1, 2, 2)` has
    /// sixteen places, `avg(0, 1)` twenty, an average near 10⁴ twelve.
    ///
    /// One bound of our own: the value travels as an `i128`, so the scale is
    /// capped at 38 and lowered further while the rounded quotient does not
    /// fit — an average below ~10⁻²² prints fewer places than PostgreSQL's.
    pub(crate) fn pg_avg(&self) -> Result<Option<(i128, u32)>, String> {
        if let Some(resolved) = self.resolve() {
            return resolved.pg_avg();
        }
        let Acc::ExactSum {
            total,
            n,
            scaled,
            scale,
            overflow,
            dscale,
            ..
        } = self
        else {
            return Ok(None);
        };
        if *overflow {
            return Err(out_of_range(&DbType::DECIMAL));
        }
        if *n <= 0 {
            return Ok(None);
        }
        let from = if *scaled { *scale } else { 0 };
        let (w1, f1) = nbase_lead(total.unsigned_abs(), from);
        let (w2, f2) = nbase_lead(*n as u128, 0);
        let mut qweight = w1 - w2;
        if f1 <= f2 {
            qweight -= 1;
        }
        let desired = (16 - 4 * qweight).max(*dscale as i32).clamp(0, 1000) as u32;
        let mut rscale = desired.min(38);
        loop {
            if let Some(v) = div_at_scale(*total, *n as i128, rscale as i32 - from as i32) {
                // PostgreSQL's scale is past what this engine carries (38
                // places, or fewer where the quotient overflows there): the
                // value at the scale it can carry stands only when nothing
                // nonzero lies past it. Rounded there, avg(1e-38, 2e-38) was
                // stored as 2e-38 for 1.5e-38.
                if rscale < desired && !div_is_exact(*total, *n as i128, rscale as i32 - from as i32) {
                    return Err(crate::core::rql::expr::PAST_38_DIGITS.to_string());
                }
                return Ok(Some((v, rscale)));
            }
            if rscale == 0 {
                return Err(out_of_range(&DbType::DECIMAL));
            }
            rscale -= 1;
        }
    }

    /// Renders the accumulator as the bytes of `result_type`.
    ///
    /// An error when the exact answer does not fit `result_type`. Every exact
    /// path is checked: the total used to be cut to 64 bits with `as i64`, so
    /// `SUM` over a `BIGINT` column holding `i64::MAX` and `1` answered
    /// `-9223372036854775808`, and any `I128` total past `i64` lost its high
    /// half — wrong numbers, reported as success.
    fn finish(&self, func: AggFunc, result_type: &DbType) -> Result<Vec<u8>, String> {
        if let Some(resolved) = self.resolve() {
            return resolved.finish(func, result_type);
        }
        Ok(match self {
            // Resolved into its function's accumulator before this match.
            Acc::Distinct { .. } => return Err("a DISTINCT aggregate reached finish unresolved".to_string()),
            // Finished by `finish_nullable`, which takes them first.
            Acc::Collect { .. } | Acc::Bools { .. } | Acc::Held { .. } | Acc::WideSum { .. } => {
                return Err(format!("{} reached finish unfinished", func.name()))
            }
            // Finished by `finish_moments`, which `finish_nullable` takes first.
            Acc::Moments { .. } | Acc::FloatMoments { .. } | Acc::WideMoments { .. } => {
                return Err("a dispersion aggregate reached finish".to_string());
            }
            Acc::Count(n) => n.to_le_bytes().to_vec(),
            Acc::ExactSum {
                total,
                n,
                scaled,
                scale,
                overflow,
                own_scale,
                ..
            } => {
                if *overflow {
                    return Err(out_of_range(result_type));
                }
                // Over a column that keeps each value's own scale: a cell at
                // PostgreSQL's display scale, the inputs' most for SUM,
                // `select_div_scale`'s for AVG.
                if *own_scale && matches!(result_type, DbType::DECIMAL) {
                    return match func {
                        AggFunc::Avg => match self.pg_avg()? {
                            Some((v, rscale)) => Ok(crate::core::value_codec::decimal_cell_with_scale(v, rscale)),
                            None => Ok(Vec::new()),
                        },
                        _ => Ok(crate::core::value_codec::decimal_cell_with_scale(*total, *scale)),
                    };
                }
                match func {
                    AggFunc::Avg => {
                        // Averaging exact values stays exact: the division happens
                        // in scaled units so a money column keeps its cents.
                        if *n == 0 {
                            return encode_exact(0, result_type);
                        }
                        let value = if matches!(result_type, DbType::DECIMAL) {
                            // Divided at the output scale — `AVG_SCALE`, or the
                            // column's when wider — or the fractional digits
                            // the column cannot hold would be truncated away.
                            // An integer input is at scale 0.
                            let from = if *scaled { *scale } else { 0 };
                            let to = from.max(AVG_SCALE);
                            scaled_quotient(*total, *n as i128, to - from)
                                .ok_or_else(|| out_of_range(result_type))?
                        } else {
                            *total / (*n as i128)
                        };
                        return encode_exact(value, result_type);
                    }
                    _ => return encode_exact(*total, result_type),
                }
            }
            Acc::VectorSum { total, n, mismatch } => {
                if let Some(other) = mismatch {
                    return Err(format!("expected {} dimensions, not {other}", total.len()));
                }
                let mut out = Vec::with_capacity(total.len());
                for t in total {
                    let v = match func {
                        AggFunc::Avg if *n > 0 => *t / *n as f64,
                        _ => *t,
                    };
                    let v = v as f32;
                    if v.is_infinite() {
                        return Err("value out of range: overflow".to_string());
                    }
                    out.push(v);
                }
                if *result_type == DbType::HALFVEC {
                    crate::core::vector::encode_half(&out)?
                } else {
                    crate::core::vector::encode(&out).ok_or("a vector aggregate has no value")?
                }
            }
            Acc::IntervalSum { months, days, micros, n } => {
                let out_of_range = || "interval out of range".to_string();
                if *months == ENDLESS || *days == ENDLESS {
                    if months == days {
                        return Err(out_of_range());
                    }
                    let last = *months == ENDLESS;
                    return Ok(crate::core::pg_types::encode_interval(crate::core::pg_types::Interval::infinite(last)));
                }
                let sum = crate::core::pg_types::Interval {
                    months: i32::try_from(*months).map_err(|_| out_of_range())?,
                    days: i32::try_from(*days).map_err(|_| out_of_range())?,
                    micros: i64::try_from(*micros).map_err(|_| out_of_range())?,
                };
                let value = match func {
                    AggFunc::Avg if *n > 0 => crate::core::pg_types::interval_div(sum, *n as f64).ok_or_else(out_of_range)?,
                    _ => sum,
                };
                crate::core::pg_types::encode_interval(value)
            }
            Acc::FloatSum { total, n } => {
                let v = match func {
                    AggFunc::Avg if *n > 0 => *total / (*n as f64),
                    AggFunc::Avg => 0.0,
                    _ => *total,
                };
                // `sum(float4)` is `float4`: four bytes, or a client reading
                // the column by its description gets the wrong width.
                if *result_type == DbType::F32 {
                    (v as f32).to_le_bytes().to_vec()
                } else {
                    v.to_le_bytes().to_vec()
                }
            }
            Acc::Extreme { best, ty, .. } => match best {
                Some(b) => b.to_vec(),
                None => vec![0u8; ty.get_size() as usize],
            },
        })
    }
}

/// The weight and leading digit of a non-negative `m / 10^scale` in
/// PostgreSQL's base-10000 representation: the weight is the base-10000
/// exponent of the first non-zero group, the digit that group's value. Zero is
/// `(0, 0)`, as `select_div_scale` treats it.
fn nbase_lead(m: u128, scale: u32) -> (i32, u32) {
    if m == 0 {
        return (0, 0);
    }
    let len = m.ilog10() as i32 + 1;
    // Decimal exponent of the leading digit, then the group holding it.
    let e = len - 1 - scale as i32;
    let w = e.div_euclid(4);
    let k = scale as i32 + 4 * w;
    let group = if k >= 0 {
        (m / 10u128.pow(k as u32)) % 10_000
    } else {
        // Only when the value has fewer than four digits in all.
        (m * 10u128.pow((-k) as u32)) % 10_000
    };
    (w, group as u32)
}

/// `a * 10^shift / b` rounded half away from zero, with `shift` of either
/// sign; `None` when the answer does not fit. `b` is a positive count.
///
/// A positive shift is long division one decimal digit at a time, so no
/// intermediate is wider than `10 * b`; a negative one divides by
/// `b * 10^-shift` directly.
/// Whether `a / b` at `shift` more decimal places (fewer when negative) is
/// exact, nothing nonzero past them: the remainder of `div_at_scale`'s long
/// division. An overflow is not exact.
fn div_is_exact(a: i128, b: i128, shift: i32) -> bool {
    let magnitude = a.unsigned_abs();
    let b = b.unsigned_abs();
    if b == 0 {
        return false;
    }
    if shift >= 0 {
        let mut r = magnitude % b;
        for _ in 0..shift {
            r = (r * 10) % b;
        }
        r == 0
    } else {
        match 10u128.checked_pow((-shift) as u32).and_then(|p| b.checked_mul(p)) {
            Some(d) => magnitude % d == 0,
            None => magnitude == 0,
        }
    }
}

fn div_at_scale(a: i128, b: i128, shift: i32) -> Option<i128> {
    let negative = a < 0;
    let magnitude = a.unsigned_abs();
    let b = b as u128;
    let q = if shift >= 0 {
        let mut q = magnitude / b;
        let mut r = magnitude % b;
        for _ in 0..shift {
            r *= 10;
            q = q.checked_mul(10)?.checked_add(r / b)?;
            r %= b;
        }
        if r * 2 >= b { q.checked_add(1)? } else { q }
    } else {
        let d = b.checked_mul(10u128.checked_pow((-shift) as u32)?)?;
        let q = magnitude / d;
        let r = magnitude % d;
        if r >= d - r { q + 1 } else { q }
    };
    let q = i128::try_from(q).ok()?;
    Some(if negative { -q } else { q })
}

/// `a * 10^shift / b`, rounded half away from zero, or `None` when the answer
/// does not fit an `i128`. `b` is a positive row count.
///
/// Split as `(a / b) * 10^shift + round((a % b) * 10^shift / b)`, so a total
/// whose `a * 10^shift` alone would overflow — any `bigint` sum past ~10²² at
/// sixteen places — still averages when the average itself fits. The
/// remainder is below `b` (< 2⁶³) and `10^shift` at most 10¹⁶ (< 2⁵⁴) for
/// the shifts `finish` asks for, so their product fits; anything wider is
/// reported as an overflow rather than approximated.
fn scaled_quotient(a: i128, b: i128, shift: u32) -> Option<i128> {
    let factor = 10i128.checked_pow(shift)?;
    let q = a / b;
    let r = a % b;
    let fraction = div_round_half_away(r.checked_mul(factor)?, b);
    q.checked_mul(factor)?.checked_add(fraction)
}

/// `a / b` rounded half away from zero, which is how PostgreSQL rounds a
/// `numeric` quotient. `b` is a positive row count.
fn div_round_half_away(a: i128, b: i128) -> i128 {
    let q = a / b;
    let r = a % b;
    // |r| >= b - |r|, compared without doubling `r` (which could overflow).
    if r.unsigned_abs() >= (b - r.abs()) as u128 {
        if a < 0 { q - 1 } else { q + 1 }
    } else {
        q
    }
}

/// PostgreSQL's wording for a value that leaves its type: `bigint out of
/// range`, `numeric field overflow`.
fn out_of_range(ty: &DbType) -> String {
    match ty {
        DbType::I64 => "bigint out of range".to_string(),
        DbType::DECIMAL => "numeric field overflow".to_string(),
        other => format!("{} out of range", other),
    }
}

/// An exact value as a signed 128-bit integer. `U128` above `i128::MAX` has
/// none, and is `None` here rather than the negative number `as i128` makes of
/// it — callers that must order or total such a value handle `U128` first.
/// One input of an exact `stddev`/`variance` as the value it is, at its
/// display scale: a NUMERIC cell at its own or declared scale (an
/// unconstrained one with the places it needs), an integer at none.
fn moment_value(bytes: &[u8], ty: &DbType, declared: Option<u32>) -> Option<crate::core::rql::pg_numeric::PgNum> {
    use crate::core::rql::pg_numeric::PgNum;
    match ty {
        DbType::DECIMAL => match crate::core::value_codec::split_decimal_cell(bytes)? {
            (m, Some(own)) => PgNum::new(m, own),
            (m, None) => match declared {
                Some(s) => PgNum::new(m, s),
                None => Some(PgNum::trimmed(m, DECIMAL_SCALE)),
            },
        },
        DbType::U128 if bytes.len() == 16 => {
            i128::try_from(u128::from_le_bytes(bytes.try_into().ok()?)).ok().map(PgNum::int)
        }
        _ => decode_exact(bytes, ty).map(PgNum::int),
    }
}

fn decode_exact(bytes: &[u8], ty: &DbType) -> Option<i128> {
    fn le<const N: usize>(b: &[u8]) -> Option<[u8; N]> {
        if b.len() != N {
            return None;
        }
        let mut a = [0u8; N];
        a.copy_from_slice(b);
        Some(a)
    }
    Some(match ty {
        DbType::I8 => i8::from_le_bytes(le::<1>(bytes)?) as i128,
        DbType::I16 => i16::from_le_bytes(le::<2>(bytes)?) as i128,
        DbType::I32 => i32::from_le_bytes(le::<4>(bytes)?) as i128,
        DbType::I64 | DbType::DATETIME => i64::from_le_bytes(le::<8>(bytes)?) as i128,
        DbType::I128 | DbType::DECIMAL => i128::from_le_bytes(le::<16>(bytes)?),
        DbType::U8 | DbType::BOOL => u8::from_le_bytes(le::<1>(bytes)?) as i128,
        DbType::U16 => u16::from_le_bytes(le::<2>(bytes)?) as i128,
        DbType::U32 => u32::from_le_bytes(le::<4>(bytes)?) as i128,
        DbType::U64 => u64::from_le_bytes(le::<8>(bytes)?) as i128,
        DbType::U128 => i128::try_from(u128::from_le_bytes(le::<16>(bytes)?)).ok()?,
        _ => return None,
    })
}

/// Encodes an exact result at `ty`, or reports that it does not fit.
fn encode_exact(v: i128, ty: &DbType) -> Result<Vec<u8>, String> {
    Ok(match ty {
        DbType::DECIMAL | DbType::I128 => v.to_le_bytes().to_vec(),
        DbType::U128 => u128::try_from(v)
            .map_err(|_| out_of_range(ty))?
            .to_le_bytes()
            .to_vec(),
        DbType::F64 => (v as f64).to_le_bytes().to_vec(),
        _ => i64::try_from(v)
            .map_err(|_| out_of_range(ty))?
            .to_le_bytes()
            .to_vec(),
    })
}

fn decode_float(bytes: &[u8], ty: &DbType) -> Option<f64> {
    match ty {
        DbType::F32 if bytes.len() == 4 => {
            Some(f32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]) as f64)
        }
        DbType::F64 if bytes.len() == 8 => {
            let mut a = [0u8; 8];
            a.copy_from_slice(bytes);
            Some(f64::from_le_bytes(a))
        }
        _ => decode_exact(bytes, ty).map(|v| v as f64),
    }
}

pub(crate) fn compare_values(a: &[u8], b: &[u8], ty: &DbType) -> std::cmp::Ordering {
    // A legacy `CHAR` by the text it shows, as ORDER BY sorts it.
    if *ty == DbType::CHAR {
        return crate::core::value_codec::legacy_char_text(a).cmp(crate::core::value_codec::legacy_char_text(b));
    }
    // Documents in PostgreSQL's `jsonb` order, as the ungrouped sort orders
    // them; the byte fallback below would order the encodings.
    if *ty == DbType::JSONB {
        return crate::core::jsonb::order(a, b);
    }
    // Decimals that carry their own scale (an `AVG` result) are compared as
    // numbers at a common scale; their bytes alone are not comparable.
    if *ty == DbType::DECIMAL
        && (crate::core::rql::wide_numeric::is_wide_cell(a) || crate::core::rql::wide_numeric::is_wide_cell(b))
        && let Some(o) = crate::core::value_codec::numeric_cell_cmp(a, b)
    {
        return o;
    }
    if *ty == DbType::DECIMAL && (a.len() == 17 || b.len() == 17) {
        if let (Some((x, sx)), Some((y, sy))) = (
            crate::core::value_codec::split_decimal_cell(a),
            crate::core::value_codec::split_decimal_cell(b),
        ) {
            let (sx, sy) = (sx.unwrap_or(DECIMAL_SCALE), sy.unwrap_or(DECIMAL_SCALE));
            let common = sx.max(sy);
            let lift = |v: i128, s: u32| 10i128.checked_pow(common - s).and_then(|f| v.checked_mul(f));
            return match (lift(x, sx), lift(y, sy)) {
                (Some(x), Some(y)) => x.cmp(&y),
                // Too large to lift exactly: the magnitudes decide.
                _ => (x as f64 / 10f64.powi(sx as i32))
                    .partial_cmp(&(y as f64 / 10f64.powi(sy as i32)))
                    .unwrap_or(std::cmp::Ordering::Equal),
            };
        }
    }
    // Ordered as itself: half of `u128` has no `i128`, and the byte fallback
    // below compares little-endian bytes, which is not numeric order.
    if let (DbType::U128, Ok(x), Ok(y)) = (ty, <[u8; 16]>::try_from(a), <[u8; 16]>::try_from(b)) {
        return u128::from_le_bytes(x).cmp(&u128::from_le_bytes(y));
    }
    if let (Some(x), Some(y)) = (decode_exact(a, ty), decode_exact(b, ty)) {
        return x.cmp(&y);
    }
    if let (Some(x), Some(y)) = (decode_float(a, ty), decode_float(b, ty)) {
        // PostgreSQL's float order — NaN is the largest value — so MAX over a
        // column holding NaN is NaN, and MIN/MAX are order-independent.
        return crate::core::processor::concurrent_processor::pg_float_cmp(x, y);
    }
    // Everything else as ORDER BY orders it (`compare_bytes_as_type`): text,
    // UUID and INET by their bytes, and the types stored in PostgreSQL's wire
    // layout (DATE, TIME, TIMETZ, INTERVAL, bit strings, …) by their values.
    // Their big-endian bytes compared raw sorted a 2024 date before 1960 in a
    // grouped ORDER BY and took the wrong MIN and MAX.
    crate::core::processor::concurrent_processor::compare_bytes_as_type(ty.clone(), a, b)
}

fn mb_from(bytes: &[u8]) -> MemoryBlock {
    let mut mb = MEMORY_POOL.acquire(bytes.len());
    mb.into_slice_mut().copy_from_slice(bytes);
    mb
}

/// Reads one column's bytes out of a scanned row by its schema id.
fn column_bytes<'a>(row: &'a Row, write_order: u64) -> Option<&'a [u8]> {
    row.columns
        .iter()
        .find(|c| u64::from(c.schema_id) == write_order)
        .filter(|c| c.column_type != DbType::NULL)
        .map(|c| c.data.into_slice())
}

/// Where one column sits in the rows a fold reads, resolved once per plan.
///
/// The scan hands every row back with the same column layout, so a column's
/// position is a property of the plan, not of the row — finding it by a linear
/// `find` per row per lookup is the cost this removes. Nothing *guarantees*
/// that layout, though, so each row is checked against the layout the
/// positions were taken from (one pass over its schema ids) and a row that
/// differs falls back to the search. The positions are the *first* column
/// carrying each id, exactly as `find` would pick.
struct ColumnPositions {
    /// The schema ids of the row the positions were taken from, in order.
    layout: SmallVec<[u64; 16]>,
    /// The write orders asked for, and where each sat in `layout`.
    wanted: SmallVec<[u64; 16]>,
    at: SmallVec<[Option<usize>; 16]>,
}

impl ColumnPositions {
    fn new(wanted: SmallVec<[u64; 16]>) -> Self {
        ColumnPositions {
            layout: SmallVec::new(),
            at: SmallVec::from_elem(None, wanted.len()),
            wanted,
        }
    }

    /// Re-derives the positions from `row` when its layout is not the cached
    /// one. Returns nothing: afterwards `get` is valid for this row.
    #[inline]
    fn sync(&mut self, row: &Row) {
        let same = self.layout.len() == row.columns.len()
            && self
                .layout
                .iter()
                .zip(row.columns.iter())
                .all(|(id, c)| *id == u64::from(c.schema_id));
        if same {
            return;
        }
        self.layout.clear();
        self.layout.extend(row.columns.iter().map(|c| u64::from(c.schema_id)));
        for (slot, wo) in self.at.iter_mut().zip(self.wanted.iter()) {
            *slot = self.layout.iter().position(|id| id == wo);
        }
    }

    /// The bytes of wanted column `i` in `row` — `None` when the row lacks it
    /// or holds a NULL there, as [`column_bytes`] reports. Valid only after
    /// [`ColumnPositions::sync`] on the same row.
    #[inline]
    fn get<'a>(&self, row: &'a Row, i: usize) -> Option<&'a [u8]> {
        let c = row.columns.get(self.at[i]?)?;
        if c.column_type == DbType::NULL {
            None
        } else {
            Some(c.data.into_slice())
        }
    }
}

/// Splits a group key built by [`fold`] back into its parts: each is a
/// little-endian `u32` length then that many bytes, or `u32::MAX` alone for a
/// NULL. Only run once per group, when the group is created.
fn decode_key_parts(mut key: &[u8], parts: usize) -> Vec<Option<Vec<u8>>> {
    let mut out = Vec::with_capacity(parts);
    for _ in 0..parts {
        let len = u32::from_le_bytes([key[0], key[1], key[2], key[3]]);
        key = &key[4..];
        if len == u32::MAX {
            out.push(None);
        } else {
            let (part, rest) = key.split_at(len as usize);
            out.push(Some(part.to_vec()));
            key = rest;
        }
    }
    out
}

/// Folds scanned rows into grouped result rows.
///
/// The output rows are synthetic: each column's `schema_id` is its position in
/// the `SELECT` list, since an aggregate has no schema field to point at.
pub fn fold(plan: &AggregatePlan, rows: &[Row]) -> Result<Vec<Row>, String> {
    fold_with(plan, rows, true)
}

/// [`fold`], with the one-byte-key table switchable so the two paths can be
/// compared against each other.
fn fold_with(plan: &AggregatePlan, rows: &[Row], byte_table: bool) -> Result<Vec<Row>, String> {
    let mut folder = Folder::with_byte_table(plan, byte_table);
    for row in rows {
        folder.push(row)?;
    }
    folder.finish()
}

/// Whether the fold reads each row only as the stored bytes of plain
/// columns: every aggregate (the HAVING condition's too) a function of one
/// column or of none, with no values kept in order, and each `FILTER`,
/// computed argument and computed grouping key one that `cellwise` evaluates
/// over cells. Everything else evaluates an expression against the row, or
/// keeps what the row's other columns say, and needs the row.
///
/// An allowlist over [`AggregatePlan`] and [`SelectItem`]: `group_by` keys
/// that are not computed are plain columns, and the computed ones, the
/// filters and the computed arguments are `cellwise`'s to refuse; `order_by`, `limit` and `offset`
/// shape the folded output and read no row; `distinct` is the accumulator's
/// own business (`Acc::Distinct` is fed bytes); a `call` matters only to the
/// collecting functions, which are refused. A computed item is admitted when
/// each of its inputs would be as an aggregate of its own. A select item of
/// any other kind than those, a grouping column or a literal is refused.
fn reads_only_cells(plan: &AggregatePlan, cellwise: &Cellwise) -> bool {
    let plain = |item: &SelectItem| match item {
        SelectItem::Aggregate { func, call, .. } => !func.keeps_values(call.as_deref()),
        _ => false,
    };
    // An expression over finished aggregates (`COUNT(*)::integer`, which
    // every SQL Server `COUNT` becomes, or `SUM(a) / COUNT(*)`) reads no row
    // itself: it runs once per group on the results. Only its inputs read
    // rows, and they read them as an aggregate does.
    !cellwise.refused()
        && plan.items.iter().enumerate().all(|(i, item)| match item {
            SelectItem::Aggregate { .. } => plain(item),
            SelectItem::Computed { inputs, .. } => inputs.iter().all(|input| !input.func.keeps_values(input.call.as_deref())),
            SelectItem::Column { .. } | SelectItem::Literal { .. } => true,
            // The select item a computed key is shown in: echoed from the key.
            SelectItem::RowExpr { .. } => plan.computed_keys.iter().any(|k| k.item == Some(i)),
            SelectItem::Scalar { .. } | SelectItem::Window { .. } => false,
        })
        && plan
            .having
            .as_ref()
            .is_none_or(|h| h.aggregates.iter().all(plain))
}

/// Where each column a fold reads sits in a cell scan's chunks.
#[derive(Debug, Clone)]
pub struct CellSources {
    /// One per column the fold reads, in the fold's own numbering.
    slots: Vec<CellSource>,
}

#[derive(Debug, Clone)]
struct CellSource {
    /// The chunk column holding the value, and its width, or that it is a
    /// string, whose values the chunk holds end to end.
    col: usize,
    width: usize,
    text: bool,
    /// The chunk column holding its NULL flag, and that one's width.
    flag: Option<(usize, usize)>,
}

impl CellSources {
    /// Row `row`'s value for fold column `slot`: `None` when its flag says
    /// NULL, as a row retyped from its flags reads (`retype_row_nulls`).
    #[inline(always)]
    fn cell<'c>(
        &self,
        chunk: &'c crate::core::processor::column_scan::ColumnChunk,
        slot: usize,
        row: usize,
    ) -> Option<&'c [u8]> {
        let source = &self.slots[slot];
        if let Some((flag, width)) = source.flag {
            if crate::core::rql::nullable::flag_is_set(chunk.cell(flag, width, row)) {
                return None;
            }
        }
        Some(if source.text { chunk.text(source.col, row) } else { chunk.cell(source.col, source.width, row) })
    }
}

impl CellSources {
    /// Fold column `slot` of every row of `chunk`, when it is of fixed
    /// width: its cells end to end, and its NULL flags' if it has any.
    fn fixed<'c>(
        &self,
        chunk: &'c crate::core::processor::column_scan::ColumnChunk,
        slot: usize,
    ) -> Option<FixedCells<'c>> {
        let source = &self.slots[slot];
        if source.text {
            return None;
        }
        Some(FixedCells {
            values: &chunk.cols[source.col],
            width: source.width,
            flags: source.flag.map(|(col, width)| (&chunk.cols[col][..], width)),
        })
    }
}

/// One fixed-width column of a chunk's rows: `width` bytes a row, and the
/// column's NULL flags, a set one meaning the row has no value.
pub(crate) struct FixedCells<'c> {
    values: &'c [u8],
    width: usize,
    flags: Option<(&'c [u8], usize)>,
}

impl FixedCells<'_> {
    /// Whether row `row` has no value.
    #[inline(always)]
    fn is_null(&self, row: usize) -> bool {
        match self.flags {
            None => false,
            Some((flags, width)) => crate::core::rql::nullable::flag_is_set(&flags[row * width..(row + 1) * width]),
        }
    }

    /// Row `row`'s cell.
    #[inline(always)]
    fn cell(&self, row: usize) -> &[u8] {
        &self.values[row * self.width..(row + 1) * self.width]
    }

    /// Whether the kernels may take the column whole: they are on, and no
    /// row of it is NULL.
    fn all_present(&self) -> bool {
        crate::simds::cpu::kernels_enabled()
            && match self.flags {
                None => true,
                Some((flags, 1)) => rasterizeddb_asm::bits::count_nonzero(crate::simds::cpu::kernels(), flags) == 0,
                Some(_) => false,
            }
    }

    /// How many rows have a value.
    fn values(&self) -> usize {
        let rows = self.values.len() / self.width;
        match self.flags {
            None => rows,
            // One byte a flag, set when it is not zero (`flag_is_set`).
            Some((flags, 1)) if crate::simds::cpu::kernels_enabled() => {
                rows - rasterizeddb_asm::bits::count_nonzero(crate::simds::cpu::kernels(), flags)
            }
            Some((flags, width)) => {
                rows - flags.chunks_exact(width).filter(|flag| crate::core::rql::nullable::flag_is_set(flag)).count()
            }
        }
    }
}

/// The integers [`decode_exact`] reads from a cell of their own width, for
/// a loop that reads a whole column of one of them.
#[derive(Clone, Copy)]
enum IntCell {
    I8,
    I16,
    I32,
    I64,
    U8,
    U16,
    U32,
    U64,
}

impl IntCell {
    /// The reader of `ty` in cells `width` bytes wide: `decode_exact`'s arm
    /// for the type, and `None` where it has none of that width or the
    /// value needs more than the arm's cast.
    fn of(ty: &DbType, width: usize) -> Option<IntCell> {
        Some(match (ty, width) {
            (DbType::I8, 1) => IntCell::I8,
            (DbType::I16, 2) => IntCell::I16,
            (DbType::I32, 4) => IntCell::I32,
            (DbType::I64 | DbType::DATETIME, 8) => IntCell::I64,
            (DbType::U8 | DbType::BOOL, 1) => IntCell::U8,
            (DbType::U16, 2) => IntCell::U16,
            (DbType::U32, 4) => IntCell::U32,
            (DbType::U64, 8) => IntCell::U64,
            _ => return None,
        })
    }

    /// The sum of every cell, NULL or not.
    fn sum(self, cells: &FixedCells<'_>) -> i128 {
        use rasterizeddb_asm::sum::*;
        let (simd, values) = (crate::simds::cpu::kernels(), cells.values);
        match self {
            IntCell::I8 => sum_i8(simd, values),
            IntCell::I16 => sum_i16(simd, values),
            IntCell::I32 => sum_i32(simd, values),
            IntCell::I64 => sum_i64(simd, values),
            IntCell::U8 => sum_u8(simd, values),
            IntCell::U16 => sum_u16(simd, values),
            IntCell::U32 => sum_u32(simd, values),
            IntCell::U64 => sum_u64(simd, values),
        }
    }

    /// The greatest (or least) of every cell, NULL or not; `None` of none.
    fn extreme(self, cells: &FixedCells<'_>, greatest: bool) -> Option<i128> {
        use rasterizeddb_asm::sum::*;
        let (simd, values) = (crate::simds::cpu::kernels(), cells.values);
        macro_rules! pick {
            ($kernel:ident) => {
                $kernel(simd, values).map(|(lo, hi)| if greatest { hi as i128 } else { lo as i128 })
            };
        }
        match self {
            IntCell::I8 => pick!(min_max_i8),
            IntCell::I16 => pick!(min_max_i16),
            IntCell::I32 => pick!(min_max_i32),
            IntCell::I64 => pick!(min_max_i64),
            IntCell::U8 => pick!(min_max_u8),
            IntCell::U16 => pick!(min_max_u16),
            IntCell::U32 => pick!(min_max_u32),
            IntCell::U64 => pick!(min_max_u64),
        }
    }

    /// Calls `each` with every value of `cells` that is not NULL, in row
    /// order, and with the row it is in.
    #[inline(always)]
    fn for_each(self, cells: &FixedCells<'_>, mut each: impl FnMut(usize, i128)) {
        macro_rules! read {
            ($int:ty) => {{
                let values = cells.values.chunks_exact(cells.width);
                match cells.flags {
                    None => {
                        for (row, value) in values.enumerate() {
                            each(row, <$int>::from_le_bytes(value.try_into().expect("a cell of the type's width")) as i128);
                        }
                    }
                    Some((flags, width)) => {
                        for (row, (value, flag)) in values.zip(flags.chunks_exact(width)).enumerate() {
                            if !crate::core::rql::nullable::flag_is_set(flag) {
                                each(row, <$int>::from_le_bytes(value.try_into().expect("a cell of the type's width")) as i128);
                            }
                        }
                    }
                }
            }};
        }
        match self {
            IntCell::I8 => read!(i8),
            IntCell::I16 => read!(i16),
            IntCell::I32 => read!(i32),
            IntCell::I64 => read!(i64),
            IntCell::U8 => read!(u8),
            IntCell::U16 => read!(u16),
            IntCell::U32 => read!(u32),
            IntCell::U64 => read!(u64),
        }
    }
}

/// How `plan` folds from the cells of a scan laid out as `layout`, or `None`
/// when it has to see rows: it reads more of a row than plain columns
/// ([`reads_only_cells`]), or a column it reads is not in the layout.
///
/// `null_flags` is `(value write_order, flag write_order)` for every
/// nullable column. A flag that is not in the layout is never set, as a row
/// without the flag column is never retyped.
pub fn cell_sources(
    plan: &AggregatePlan,
    layout: &crate::core::processor::column_scan::CellLayout,
    null_flags: &[(u64, u64)],
) -> Option<CellSources> {
    let folder = Folder::new(plan);
    if !reads_only_cells(plan, &folder.cellwise) {
        return None;
    }
    let mut slots = Vec::with_capacity(folder.positions.wanted.len());
    for write_order in folder.positions.wanted.iter() {
        let col = layout.position(*write_order)?;
        let flag = null_flags
            .iter()
            .find(|(value, _)| value == write_order)
            .and_then(|(_, flag)| layout.position(*flag))
            .map(|at| (at, layout.columns[at].width as usize));
        slots.push(CellSource {
            col,
            width: layout.columns[col].width as usize,
            text: layout.columns[col].text,
            flag,
        });
    }
    // A program reads its columns as the cells it was made for: a NUMERIC's
    // sixteen bytes, an integer's own width. Any other and it could meet a
    // cell it cannot read, which only the row's evaluator answers.
    use crate::core::rql::agg_program::CellKind;
    let readable = folder.programs.all().flat_map(|p| p.cells()).all(|(slot, kind)| {
        let source: &CellSource = &slots[slot];
        !source.text
            && match kind {
                CellKind::Decimal => source.width == 16,
                CellKind::Int(width) => source.width == width,
                CellKind::Flag => true,
            }
    });
    (readable && folder.cellwise.readable(&slots)).then_some(CellSources { slots })
}

/// A program's value for a row of cells, as the cell the row fold's
/// [`program_argument`] gives; `None` for a NULL.
#[inline]
fn program_cell<'c>(
    program: &crate::core::rql::agg_program::NumericProgram,
    cell: impl Fn(usize) -> Option<&'c [u8]>,
) -> Result<Option<smallvec::SmallVec<[u8; 17]>>, String> {
    use crate::core::rql::agg_program::Outcome;
    match program.run(cell)? {
        Outcome::Value(v) => Ok(Some(smallvec::SmallVec::from_buf(v.to_cell_array()))),
        Outcome::Wide(v) => Ok(Some(smallvec::SmallVec::from_vec(v.to_cell()))),
        Outcome::Null => Ok(None),
        Outcome::Unread => Err("an aggregate argument's cell could not be read".to_string()),
    }
}

/// Folds one aggregate's computed argument, run as `program` over the cells
/// of `chunk`, into each row's group: `gids` when the rows have groups, the
/// one accumulator at `at` otherwise.
fn fold_program(
    accs: &mut [Acc],
    stride: usize,
    at: usize,
    gids: Option<&[u32]>,
    program: &crate::core::rql::agg_program::NumericProgram,
    ty: &DbType,
    sources: &CellSources,
    chunk: &crate::core::processor::column_scan::ColumnChunk,
) -> Result<(), String> {
    use crate::core::rql::agg_program::Outcome;
    crate::core::cancel::turn(chunk.rows * 16)?;
    // The whole chunk's arguments a column at a time, when every row's
    // comes out exactly at one scale; a row at a time otherwise, which is
    // also where a row's own error is raised.
    let fixed = |slot: usize| sources.fixed(chunk, slot).map(|cells| cells.values);
    if let Some((values, scale)) = program.run_columns(chunk.rows, fixed) {
        // A row is NULL when a column it reads is: by the flag the program
        // names, or by the one the scan keeps beside the column.
        let flags: smallvec::SmallVec<[(&[u8], usize); 4]> = program
            .flag_slots()
            .filter_map(|slot| sources.fixed(chunk, slot).map(|cells| (cells.values, cells.width)))
            .collect();
        let columns: smallvec::SmallVec<[FixedCells; 4]> =
            program.value_slots().filter_map(|slot| sources.fixed(chunk, slot)).collect();
        // Every one of them was found: a NULL is never read as a value.
        if flags.len() == program.flag_slots().count() && columns.len() == program.value_slots().count() {
            for (r, value) in values.chunks_exact(16).enumerate() {
                let acc = &mut accs[gids.map_or(0, |gids| gids[r] as usize * stride) + at];
                let null = flags.iter().any(|(cells, width)| crate::core::rql::nullable::flag_is_set(&cells[r * width..(r + 1) * width]))
                    || columns.iter().any(|cells| cells.is_null(r));
                if null {
                    acc.accumulate(None, Some(ty));
                } else {
                    let v = crate::core::rql::pg_numeric::PgNum { m: i128::from_le_bytes(value.try_into().expect("one cell")), s: scale };
                    acc.accumulate(Some(&v.to_cell_array()), Some(ty));
                }
            }
            return Ok(());
        }
    }
    for r in 0..chunk.rows {
        let acc = &mut accs[gids.map_or(0, |gids| gids[r] as usize * stride) + at];
        match program.run(|slot| sources.cell(chunk, slot, r))? {
            Outcome::Value(v) => acc.accumulate(Some(&v.to_cell_array()), Some(ty)),
            Outcome::Wide(v) => acc.accumulate(Some(&v.to_cell()), Some(ty)),
            Outcome::Null => acc.accumulate(None, Some(ty)),
            // `cell_sources` admits only widths the program reads.
            Outcome::Unread => return Err("an aggregate argument's cell could not be read".to_string()),
        }
    }
    Ok(())
}

/// Where one grouping key's bytes come from.
enum KeySource<'p> {
    /// Evaluated against the row: no scanned column carries it.
    Computed(&'p ComputedKey),
    /// A scanned column, by its slot in `positions`.
    Column(usize),
}

use crate::core::cancel::must_turn;

/// What one comparison of two values or groups adds to the count of a sort's
/// turns (`cancel::must_turn`).
const A_COMPARISON: usize = 32;

/// A streaming `GROUP BY`: rows are pushed one at a time and the groups are
/// emitted by [`Folder::finish`].
///
/// Streaming is what lets a caller fold straight from a scan's serialized
/// bytes, decoding one row at a time, instead of first materialising every
/// matched row as a 1.5 KB `Row` — a million rows was 1.56 GB before the fold
/// read the first one. Two folders over disjoint parts of the input combine
/// with [`Folder::merge`]: every accumulator is mergeable.
///
/// Per group it keeps one encoded key (`Box<[u8]>`, decoded into its parts
/// only at emit) and a run of `stride` accumulators in one flat vector. The
/// index is a `HashTable<u32>` of group numbers, hashed on the key bytes. The
/// layout it replaces held each key three times — the map's key `Vec`, the
/// decoded parts with one allocation each, and the group tuple — plus three
/// accumulator `Vec`s per group.

/// Every group's key, end to end in one buffer: a box per group was an
/// allocation per group, and a grouping into a million groups spent a
/// tenth of its time in the allocator.
#[derive(Default)]
struct GroupKeys {
    bytes: Vec<u8>,
    /// Where each key ends in `bytes`.
    ends: Vec<usize>,
}

impl GroupKeys {
    #[inline]
    fn len(&self) -> usize {
        self.ends.len()
    }

    #[inline]
    fn is_empty(&self) -> bool {
        self.ends.is_empty()
    }

    #[inline]
    fn push(&mut self, key: &[u8]) {
        self.bytes.extend_from_slice(key);
        self.ends.push(self.bytes.len());
    }

    #[inline]
    fn get(&self, g: usize) -> &[u8] {
        let start = if g == 0 { 0 } else { self.ends[g - 1] };
        &self.bytes[start..self.ends[g]]
    }

    fn iter(&self) -> impl Iterator<Item = &[u8]> {
        (0..self.len()).map(|g| self.get(g))
    }
}

pub struct Folder<'p> {
    plan: &'p AggregatePlan,
    /// A new group's accumulators: one per select item, then one per HAVING
    /// aggregate, then the inputs of each computed item.
    template: Vec<Acc>,
    stride: usize,
    n_items: usize,
    n_having: usize,
    /// For select item `i`, where its computed inputs start in a group's run.
    computed_at: Vec<usize>,
    /// For select item `i`, the column slot each of its computed inputs
    /// reads (empty for any other item); `None` for `COUNT(*)`.
    computed_slots: Vec<Vec<Option<usize>>>,
    key_sources: Vec<KeySource<'p>>,
    item_slots: Vec<Option<usize>>,
    having_slots: Vec<Option<usize>>,
    /// The aggregates whose computed `NUMERIC` argument runs as a program.
    programs: Programs,
    /// What the fold over cells evaluates: filters, computed arguments and
    /// computed keys.
    cellwise: Cellwise,
    positions: ColumnPositions,
    /// A single grouping column one byte wide — `BOOL`, `I8`, `U8` — has at
    /// most 257 keys: its 256 values and NULL. Those are found by indexing a
    /// table rather than hashing; each slot holds its group's number. A value
    /// that is not one byte (never stored, but not ruled out) takes the hashed
    /// path; one-byte values and NULL never do, so a key cannot be in both.
    byte_slot: Option<usize>,
    byte_groups: [u32; 257],
    /// Reused for every row: a key is only copied when it starts a new group.
    key: Vec<u8>,
    /// Each group's encoded key, in first-seen order — the emit order.
    keys: GroupKeys,
    /// Which key sources are documents, keyed by value rather than by bytes:
    /// `{"a":1}` and `{"a":1.0}` are one group, as `=` says they are. A
    /// computed key counts when its expression is typed `jsonb`, and then
    /// only a row whose value is one is keyed by value.
    document_keys: Vec<bool>,
    /// Which plain-column keys are legacy `CHAR`, keyed by their one stored
    /// form (`value_codec::legacy_char_canonical`): an older build's `''`
    /// and `' '`, or `'a'` and `'a '`, are one value and one group.
    legacy_char_keys: Vec<bool>,
    /// The columns of the key that are keyed by their one form per value:
    /// floats (`value_codec::canonical_float_cell`), so -0 groups with 0, and
    /// intervals, arrays and ranges (`pg_types::group_key`).
    value_keys: Vec<Option<DbType>>,
    /// Set when any key source may be a document. A document's key part is
    /// then not the value the group shows, so each group also keeps its first
    /// row's key in the plain form, and that is what is emitted.
    shown: Option<Vec<Box<[u8]>>>,
    /// The plain form of the row's key, built beside `key` when `shown` is.
    plain: Vec<u8>,
    /// `stride` accumulators per group, group after group.
    accs: Vec<Acc>,
    /// The group of each row of the chunk being folded (`push_chunk`), kept
    /// for its allocation.
    gids: Vec<u32>,
    /// For a plan grouped by one fixed-width column of at most eight bytes:
    /// the group of each cell seen, by the cell's own bytes, and of NULL
    /// (`u32::MAX` until one is seen). Only a memory of what
    /// [`Self::group_for_key`] answered: two cells of one group (`-0` and
    /// `0`) are two entries naming it.
    memo: hashbrown::HashMap<u64, u32, ahash::RandomState>,
    memo_null: u32,
    /// The memo has met [`MEMO_CELLS`] different cells and is given up: with
    /// about a group a row it is a second table as large as the first, a
    /// miss and an insert for nearly every row.
    memo_full: bool,
    /// Rows folded so far, for how often keys repeat.
    memo_rows: u64,
    /// The width of the cells [`Self::push`] remembers: a row's cell of
    /// another width is not looked up, since the memo keys a cell by its
    /// bytes filled out to eight.
    memo_width: usize,
    index: hashbrown::HashTable<u32>,
    /// ahash rather than SipHash: randomly seeded, so a client choosing key
    /// values still cannot aim collisions at it.
    state: ahash::RandomState,
    /// The statement the groups are charged to (`statement_memory`, the
    /// memory guard), taken where the folder is made: it may fold in a task
    /// the statement's task-local does not reach.
    cancel: Option<std::sync::Arc<crate::core::cancel::StatementCancel>>,
    /// Bytes of what `kept` counts since the last charge: charged every
    /// [`CHARGE_EVERY_GROUPS`] groups, or [`CHARGE_EVERY_BYTES`].
    uncharged: u64,
    /// Bytes of the groups, and of values the accumulators keep (a DISTINCT
    /// set, a collecting aggregate), and the memory taken for them.
    kept: u64,
    room: crate::core::large_memory::Growth,
}

thread_local! {
    /// Bytes the accumulators of this thread kept since their folder last
    /// asked ([`Folder::settle`]): keeping a value cannot fail, its folder
    /// can. Begun again with every row, chunk and merge: an accumulator
    /// without a folder (a window's) keeps values too, and nobody asks.
    static KEPT: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// A value of `bytes` bytes was kept: with it goes its vector, its place in
/// the table, and what the allocator adds.
#[inline]
fn note_kept(bytes: usize) {
    KEPT.set(KEPT.get() + bytes as u64 + 64);
}

/// How many new groups are charged at once: one atomic add per this many.
const CHARGE_EVERY_GROUPS: usize = 1024;
/// Or fewer, when their keys are this large.
const CHARGE_EVERY_BYTES: u64 = 1 << 20;
/// What an ordered page's rows may take before they are thinned out.
const WIDE_OUTPUT: u64 = 16 << 20;

impl<'p> Folder<'p> {
    pub fn new(plan: &'p AggregatePlan) -> Self {
        Self::with_byte_table(plan, true)
    }

    fn with_byte_table(plan: &'p AggregatePlan, byte_table: bool) -> Self {
        let mut template: Vec<Acc> = plan
            .items
            .iter()
            .map(|item| match item {
                SelectItem::Aggregate { func, arg, distinct, call, .. } => Acc::for_call(*func, arg.as_ref(), *distinct, call.as_deref()),
                // A grouping column or a constant needs no accumulator; a
                // placeholder keeps the run index-aligned with the items.
                SelectItem::Column { .. }
                | SelectItem::Literal { .. }
                | SelectItem::Scalar { .. }
                | SelectItem::Computed { .. }
                | SelectItem::RowExpr { .. }
                | SelectItem::Window { .. } => Acc::Count(0),
            })
            .collect();
        let n_items = template.len();
        // One accumulator per aggregate the HAVING condition reads.
        let having = having_template(plan);
        let n_having = having.len();
        template.extend(having);
        // A computed item folds several aggregates at once; its inputs follow.
        let mut computed_at = vec![0usize; n_items];
        for (i, item) in plan.items.iter().enumerate() {
            if let SelectItem::Computed { inputs, .. } = item {
                computed_at[i] = template.len();
                template.extend(inputs.iter().map(|input| Acc::for_call(input.func, input.arg.as_ref(), input.distinct, input.call.as_deref())));
            }
        }
        let stride = template.len();

        // Every column the per-row loop reads, resolved to a slot of
        // `positions` once rather than searched for per row.
        let mut wanted: SmallVec<[u64; 16]> = SmallVec::new();
        let mut slot_of = |write_order: u64| -> usize {
            match wanted.iter().position(|w| *w == write_order) {
                Some(at) => at,
                None => {
                    wanted.push(write_order);
                    wanted.len() - 1
                }
            }
        };
        let key_sources: Vec<KeySource> = plan
            .group_by
            .iter()
            .map(|f| {
                match plan
                    .computed_keys
                    .iter()
                    .find(|k| k.write_order == f.write_order)
                {
                    Some(k) => KeySource::Computed(k),
                    None => KeySource::Column(slot_of(f.write_order)),
                }
            })
            .collect();
        // The column an aggregate reads, for the items that read one directly.
        let item_slots: Vec<Option<usize>> = plan
            .items
            .iter()
            .map(|item| match item {
                SelectItem::Aggregate {
                    arg: Some(f),
                    arg_expr: None,
                    ..
                } => Some(slot_of(f.write_order)),
                _ => None,
            })
            .collect();
        // The same for the aggregates the HAVING condition reads.
        let having_slots: Vec<Option<usize>> = plan
            .having
            .as_ref()
            .map(|h| {
                h.aggregates
                    .iter()
                    .map(|item| match item {
                        SelectItem::Aggregate {
                            arg: Some(f),
                            arg_expr: None,
                            ..
                        } => Some(slot_of(f.write_order)),
                        _ => None,
                    })
                    .collect()
            })
            .unwrap_or_default();
        // The column each computed item's inputs read, for the cell fold
        // (the row fold reads them from the row by write order). An input
        // with a computed argument has no column of its own here.
        let computed_slots: Vec<Vec<Option<usize>>> = plan
            .items
            .iter()
            .map(|item| match item {
                SelectItem::Computed { inputs, .. } => inputs
                    .iter()
                    .map(|input| match (&input.arg, &input.arg_expr) {
                        (Some(f), None) => Some(slot_of(f.write_order)),
                        _ => None,
                    })
                    .collect(),
                _ => Vec::new(),
            })
            .collect();
        // A computed `NUMERIC` argument's program, its columns given slots
        // like any other the fold reads.
        let programs = if crate::core::rql::agg_program::enabled() {
            let mut program = |arg: &Option<SchemaField>, arg_expr: &Option<ArgExpression>| match (arg, arg_expr) {
                (Some(f), Some(argument)) if f.db_type == DbType::DECIMAL => {
                    crate::core::rql::agg_program::NumericProgram::compile(&argument.expr, &argument.schema, &mut slot_of)
                }
                _ => None,
            };
            Programs {
                items: plan
                    .items
                    .iter()
                    .map(|item| match item {
                        SelectItem::Aggregate { arg, arg_expr, .. } => program(arg, arg_expr),
                        _ => None,
                    })
                    .collect(),
                having: plan
                    .having
                    .as_ref()
                    .map(|h| {
                        h.aggregates
                            .iter()
                            .map(|item| match item {
                                SelectItem::Aggregate { arg, arg_expr, .. } => program(arg, arg_expr),
                                _ => None,
                            })
                            .collect()
                    })
                    .unwrap_or_default(),
                computed: plan
                    .items
                    .iter()
                    .map(|item| match item {
                        SelectItem::Computed { inputs, .. } => {
                            inputs.iter().map(|input| program(&input.arg, &input.arg_expr)).collect()
                        }
                        _ => Vec::new(),
                    })
                    .collect(),
            }
        } else {
            Programs::default()
        };
        let cellwise = Cellwise::compile(plan, &programs, &mut slot_of);
        let positions = ColumnPositions::new(wanted);

        let byte_slot = match (key_sources.as_slice(), plan.group_by.first()) {
            ([KeySource::Column(slot)], Some(f))
                if byte_table && matches!(f.db_type, DbType::BOOL | DbType::I8 | DbType::U8) =>
            {
                Some(*slot)
            }
            _ => None,
        };
        let document_keys: Vec<bool> = key_sources
            .iter()
            .zip(plan.group_by.iter())
            .map(|(source, f)| match source {
                KeySource::Computed(k) => {
                    crate::core::rql::expr::static_type(&k.expr) == DbType::JSONB
                }
                KeySource::Column(_) => f.db_type == DbType::JSONB,
            })
            .collect();
        // A NUMERIC carrying its own scale is keyed by its one cell per value
        // (`value_codec::canonical_numeric_cell`): the group shows its first
        // row's value as written, 1.50 and not the key's 1.5.
        let own_scale_keys = key_sources.iter().zip(plan.group_by.iter()).any(|(source, f)| match source {
            KeySource::Computed(k) => crate::core::rql::expr::static_type(&k.expr) == DbType::DECIMAL,
            KeySource::Column(_) => crate::core::value_codec::keeps_own_scale(f),
        });
        // A float key shows its first row's value too (-0 or 0, as written),
        // and so does an interval's, an array's or a range's.
        let by_value = |t: &DbType| matches!(t, DbType::F32 | DbType::F64) || crate::core::pg_types::has_group_key(t);
        let value_keys: Vec<Option<DbType>> = key_sources
            .iter()
            .zip(plan.group_by.iter())
            .map(|(source, f)| match source {
                KeySource::Column(_) if by_value(&f.db_type) => Some(f.db_type.clone()),
                KeySource::Computed(k) => {
                    let t = crate::core::rql::expr::static_type(&k.expr);
                    by_value(&t).then_some(t)
                }
                _ => None,
            })
            .collect();
        let shown = (document_keys.iter().any(|d| *d) || own_scale_keys || value_keys.iter().any(Option::is_some))
            .then(Vec::new);
        let legacy_char_keys: Vec<bool> = key_sources
            .iter()
            .zip(plan.group_by.iter())
            .map(|(source, f)| matches!(source, KeySource::Column(_)) && f.db_type == DbType::CHAR)
            .collect();

        Folder {
            plan,
            template,
            stride,
            n_items,
            n_having,
            computed_at,
            computed_slots,
            key_sources,
            item_slots,
            having_slots,
            programs,
            cellwise,
            positions,
            byte_slot,
            byte_groups: [u32::MAX; 257],
            key: Vec::new(),
            keys: GroupKeys::default(),
            document_keys,
            legacy_char_keys,
            value_keys,
            shown,
            plain: Vec::new(),
            accs: Vec::new(),
            gids: Vec::new(),
            memo: hashbrown::HashMap::with_hasher(ahash::RandomState::new()),
            memo_null: u32::MAX,
            memo_full: false,
            memo_rows: 0,
            memo_width: 0,
            index: hashbrown::HashTable::new(),
            state: ahash::RandomState::new(),
            cancel: crate::core::cancel::current(),
            uncharged: 0,
            kept: 0,
            room: crate::core::large_memory::Growth::in_engine(),
        }
    }

    /// Takes memory for the values the accumulators kept since the last
    /// call, and charges the statement for them.
    #[inline]
    pub(crate) fn settle(&mut self) -> Result<(), String> {
        if KEPT.get() == 0 {
            return Ok(());
        }
        let bytes = KEPT.replace(0);
        self.kept += bytes;
        self.uncharged += bytes;
        if self.uncharged < CHARGE_EVERY_BYTES {
            return Ok(());
        }
        self.uncharged = 0;
        self.room.hold(self.kept)
    }

    /// This folder, its groups charged to `cancel`'s statement: for one made
    /// on a thread, where no statement is the current one.
    pub fn charged_to(mut self, cancel: Option<std::sync::Arc<crate::core::cancel::StatementCancel>>) -> Self {
        if let Some(cancel) = cancel.as_ref() {
            self.room = crate::core::large_memory::Growth::of(cancel);
        }
        self.cancel = cancel;
        self
    }

    /// How many groups have been seen so far.
    pub fn groups(&self) -> usize {
        self.keys.len()
    }

    /// Starts a group for the key in `self.key`, returning its number.
    fn new_group(&mut self, byte_cell: Option<usize>, hash: u64) -> usize {
        let at = self.keys.len();
        self.keys.push(&self.key);
        if let Some(shown) = self.shown.as_mut() {
            shown.push(self.plain.as_slice().into());
        }
        self.accs.extend(self.template.iter().cloned());
        if let Some(cancel) = self.cancel.as_ref() {
            let bytes = (self.key.len()
                + self.plain.len()
                + std::mem::size_of::<Box<[u8]>>()
                + self.stride * std::mem::size_of::<Acc>()
                + 2 * std::mem::size_of::<u32>()) as u64;
            self.uncharged += bytes;
            self.kept += bytes;
            if (at + 1) % CHARGE_EVERY_GROUPS == 0 || self.uncharged >= CHARGE_EVERY_BYTES {
                self.uncharged = 0;
                // Making a group cannot fail: the fold stops at its next turn.
                if self.room.hold(self.kept).is_err() {
                    cancel.flag(crate::core::cancel::CancelReason::OutOfMemory);
                }
            }
        }
        match byte_cell {
            Some(cell) => self.byte_groups[cell] = at as u32,
            None => {
                let keys = &self.keys;
                let state = &self.state;
                self.index.insert_unique(hash, at as u32, |g| {
                    state.hash_one(keys.get(*g as usize))
                });
            }
        }
        at
    }

    /// The group for the key in `self.key`, created if it is new.
    fn group_for_key(&mut self, byte_cell: Option<usize>) -> usize {
        if let Some(cell) = byte_cell {
            if self.byte_groups[cell] != u32::MAX {
                return self.byte_groups[cell] as usize;
            }
            return self.new_group(Some(cell), 0);
        }
        // No grouping key: every row is the one group. Hashing the empty key
        // and comparing it against itself per row was a fifth of an ungrouped
        // `sum`/`min`/`max` over a million rows.
        if self.key_sources.is_empty() && !self.keys.is_empty() {
            return 0;
        }
        let hash = self.state.hash_one(self.key.as_slice());
        let keys = &self.keys;
        let key = self.key.as_slice();
        match self.index.find(hash, |g| keys.get(*g as usize) == key) {
            Some(g) => *g as usize,
            None => self.new_group(None, hash),
        }
    }

    /// Folds one row into its group.
    pub fn push(&mut self, row: &Row) -> Result<(), String> {
        crate::core::cancel::turn(crate::core::cancel::A_ROW + self.stride * 16)?;
        let at = self.group_of_row(row)?;
        KEPT.set(0);
        let run = &mut self.accs[at * self.stride..(at + 1) * self.stride];
        accumulate_row(
            self.plan,
            row,
            &self.positions,
            &self.item_slots,
            &self.having_slots,
            &self.programs,
            &self.computed_at,
            self.n_items,
            run,
        )?;
        self.settle()
    }

    /// Merges group `g` of `other`, a folder of the same aggregates under
    /// other keys, into the group `row` belongs to.
    pub fn absorb(&mut self, row: &Row, other: &Folder<'_>, g: usize) -> Result<(), String> {
        debug_assert_eq!(self.stride, other.stride);
        crate::core::cancel::turn(crate::core::cancel::A_ROW + self.stride * 16)?;
        let at = self.group_of_row(row)?;
        KEPT.set(0);
        let ours = &mut self.accs[at * self.stride..(at + 1) * self.stride];
        for (acc, their) in ours.iter_mut().zip(&other.accs[g * other.stride..(g + 1) * other.stride]) {
            acc.merge(their);
        }
        self.settle()
    }

    /// Group `g`'s key, a part for each grouping column, `None` for a NULL.
    pub fn key_of(&self, g: usize) -> Vec<Option<Vec<u8>>> {
        decode_key_parts(self.shown.as_ref().map_or(self.keys.get(g), |s| &*s[g]), self.key_sources.len())
    }

    /// The group `row` belongs to, made if it is new.
    fn group_of_row(&mut self, row: &Row) -> Result<usize, String> {
        self.positions.sync(row);

        let byte_cell = self.byte_slot.and_then(|slot| match self.positions.get(row, slot) {
            None => Some(256),
            Some([b]) => Some(*b as usize),
            Some(_) => None,
        });
        // A known one-byte key needs no key bytes at all.
        let known = byte_cell
            .map(|cell| self.byte_groups[cell])
            .filter(|g| *g != u32::MAX);
        // One fixed-width key column of at most eight bytes: a cell seen
        // before is answered from the memo, as `push_chunk_by_groups` does
        // for cells, without building, hashing and comparing its key.
        let memo_cell = match (known, byte_cell, self.key_sources.as_slice()) {
            (None, None, [KeySource::Column(slot)]) if !self.memo_full => match self.positions.get(row, *slot) {
                Some(cell) if !cell.is_empty() && cell.len() <= 8 && (self.memo_width == 0 || self.memo_width == cell.len()) => {
                    self.memo_width = cell.len();
                    let mut raw = [0u8; 8];
                    raw[..cell.len()].copy_from_slice(cell);
                    Some(u64::from_le_bytes(raw))
                }
                _ => None,
            },
            _ => None,
        };
        self.memo_rows += 1;
        let known = known.or_else(|| memo_cell.and_then(|raw| self.memo.get(&raw).copied()));
        Ok(match known {
            Some(at) => at as usize,
            None => {
                // The grouping key is the concatenation of the key columns'
                // bytes, with lengths mixed in so that ("a","bc") and ("ab","c")
                // stay distinct.
                //
                // NULL is its own group and its own length marker: encoding it
                // as the empty key merged `NULL` with `''`, and — because the
                // emit types a key by its column — sent a zero-length value
                // under a non-text OID, which a typed client rejects outright
                // rather than reading as NULL.
                self.key.clear();
                self.plain.clear();
                // A document is keyed by its value, with its plain form kept
                // beside it for what the group shows.
                let mut plain = self.shown.is_some().then_some(&mut self.plain);
                for (((source, document), legacy_char), float) in self
                    .key_sources
                    .iter()
                    .zip(&self.document_keys)
                    .zip(&self.legacy_char_keys)
                    .zip(&self.value_keys)
                {
                    match source {
                        // A computed key has no scanned column: its bytes come
                        // from evaluating the expression against the row.
                        KeySource::Computed(k) => {
                            // Exactly, as the select list computes it: at the
                            // engine's nine places `GROUP BY c * c` put
                            // 0.000000000001 in the group of 0.
                            let value = crate::core::rql::expr::eval_output_planned(&k.expr, k.wide, row, &k.schema)?;
                            push_computed_key_part(&mut self.key, plain.as_deref_mut(), &value, &k.expr, *document);
                        }
                        KeySource::Column(slot) => push_column_key_part(
                            &mut self.key,
                            plain.as_deref_mut(),
                            self.positions.get(row, *slot),
                            *document,
                            *legacy_char,
                            float.as_ref(),
                        ),
                    }
                }
                let at = self.group_for_key(byte_cell);
                if let Some(raw) = memo_cell {
                    if self.memo.len() < MEMO_CELLS || self.memo_rows >= MEMO_ROWS_A_CELL * self.memo.len() as u64 {
                        self.memo.insert(raw, at as u32);
                    } else {
                        self.memo_full = true;
                    }
                }
                at
            }
        })
    }

    /// Folds every row of `chunk`, read as cells: [`Folder::push`] for a plan
    /// [`cell_sources`] accepts, without a `Row`. A key part and an
    /// aggregate's argument are the same bytes `push` finds in the row, a
    /// NULL where the cell's flag is set, and they go through the same key
    /// encoding and the same accumulators.
    pub fn push_chunk(
        &mut self,
        sources: &CellSources,
        chunk: &crate::core::processor::column_scan::ColumnChunk,
    ) -> Result<(), String> {
        if sources.slots.len() != self.positions.wanted.len() {
            return Err("a cell fold was given another plan's columns".to_string());
        }
        KEPT.set(0);
        // Out of `self` while the accumulators are written.
        let mut cellwise = std::mem::take(&mut self.cellwise);
        let folded = cellwise.begin(sources, chunk).and_then(|()| self.push_chunk_with(&mut cellwise, sources, chunk));
        self.cellwise = cellwise;
        folded?;
        self.settle()?;
        // No scan batch follows to notice that the groups made here passed
        // the statement's budget, or that it was told to stop.
        if let Some(cancel) = self.cancel.as_ref() {
            self.uncharged = 0;
            self.room.hold(self.kept)?;
            if let Some(reason) = cancel.tripped() {
                return Err(reason.eval_error().to_string());
            }
        }
        Ok(())
    }

    fn push_chunk_with(
        &mut self,
        cellwise: &mut Cellwise,
        sources: &CellSources,
        chunk: &crate::core::processor::column_scan::ColumnChunk,
    ) -> Result<(), String> {
        let plan = self.plan;
        // No grouping key: every row is the one group, so each aggregate
        // takes its whole column at once.
        if self.key_sources.is_empty()
            && self.byte_slot.is_none()
            && (crate::core::processor::column_scan::whole_columns() || !cellwise.is_empty())
        {
            if chunk.rows == 0 {
                return Ok(());
            }
            self.key.clear();
            self.plain.clear();
            let at = self.group_for_key(None);
            let run = &mut self.accs[at * self.stride..(at + 1) * self.stride];
            let fold = |acc: &mut Acc, arg: &Option<SchemaField>, slot: Option<usize>| {
                must_turn(chunk.rows * 4);
                let Some(field) = arg else {
                    // `COUNT(*)`: neither bytes nor a type, a row at a time
                    // for anything that is not the count.
                    match acc {
                        Acc::Count(n) => *n += chunk.rows as i64,
                        other => (0..chunk.rows).for_each(|_| other.accumulate(None, None)),
                    }
                    return;
                };
                let ty = &field.db_type;
                let at_once = slot
                    .and_then(|slot| sources.fixed(chunk, slot))
                    .is_some_and(|cells| acc.accumulate_cells(&cells, ty));
                if !at_once {
                    for r in 0..chunk.rows {
                        if r % 256 == 255 {
                            must_turn(256 * 16);
                        }
                        acc.accumulate(slot.and_then(|slot| sources.cell(chunk, slot, r)), Some(ty));
                    }
                }
            };
            let programs = &self.programs;
            let stride = self.stride;
            for (i, item) in plan.items.iter().enumerate() {
                match item {
                    SelectItem::Aggregate { arg, arg_expr, .. } => match (programs.item(i), arg) {
                        (program, _)
                            if cellwise.fold(
                                Which::Item(i),
                                run,
                                stride,
                                i,
                                None,
                                Input { arg, arg_expr, slot: self.item_slots[i], program },
                                sources,
                                chunk,
                            )? => {}
                        (Some(p), Some(f)) => fold_program(run, stride, i, None, p, &f.db_type, sources, chunk)?,
                        _ => fold(&mut run[i], arg, self.item_slots[i]),
                    },
                    SelectItem::Computed { inputs, .. } => {
                        for (j, input) in inputs.iter().enumerate() {
                            let at = self.computed_at[i] + j;
                            match (programs.input(i, j), &input.arg) {
                                (program, arg)
                                    if cellwise.fold(
                                        Which::Input(i, j),
                                        run,
                                        stride,
                                        at,
                                        None,
                                        Input { arg, arg_expr: &input.arg_expr, slot: self.computed_slots[i][j], program },
                                        sources,
                                        chunk,
                                    )? => {}
                                (Some(p), Some(f)) => fold_program(run, stride, at, None, p, &f.db_type, sources, chunk)?,
                                _ => fold(&mut run[at], &input.arg, self.computed_slots[i][j]),
                            }
                        }
                    }
                    _ => {}
                }
            }
            if let Some(h) = plan.having.as_ref() {
                for (j, item) in h.aggregates.iter().enumerate() {
                    let SelectItem::Aggregate { arg, arg_expr, .. } = item else { continue };
                    if self.n_items + j >= stride {
                        continue;
                    }
                    match (programs.having(j), arg) {
                        (program, _)
                            if cellwise.fold(
                                Which::Having(j),
                                run,
                                stride,
                                self.n_items + j,
                                None,
                                Input { arg, arg_expr, slot: self.having_slots.get(j).copied().flatten(), program },
                                sources,
                                chunk,
                            )? => {}
                        (Some(p), Some(f)) => fold_program(run, stride, self.n_items + j, None, p, &f.db_type, sources, chunk)?,
                        _ => fold(&mut run[self.n_items + j], arg, self.having_slots.get(j).copied().flatten()),
                    }
                }
            }
            return Ok(());
        }
        if crate::core::processor::column_scan::whole_columns() || !cellwise.is_empty() {
            return self.push_chunk_by_groups(cellwise, sources, chunk);
        }
        for r in 0..chunk.rows {
            crate::core::cancel::turn(crate::core::cancel::A_ROW + self.stride * 16)?;
            let at = self.group_of_cells(cellwise, sources, chunk, r)?;
            let cell = |slot: usize| sources.cell(chunk, slot, r);
            let run = &mut self.accs[at * self.stride..(at + 1) * self.stride];
            // `accumulate_aggregate` for an aggregate with no FILTER and no
            // computed argument, which is all `cell_sources` lets through:
            // the column's bytes under its declared type, `None` for a NULL,
            // and neither bytes nor type for `COUNT(*)`.
            for (i, item) in plan.items.iter().enumerate() {
                match item {
                    SelectItem::Aggregate { arg, .. } => {
                        let held;
                        let (bytes, ty) = match (arg, self.programs.item(i)) {
                            (Some(f), Some(p)) => {
                                held = program_cell(p, cell)?;
                                (held.as_ref().map(|c| &c[..]), Some(&f.db_type))
                            }
                            (Some(f), None) => (self.item_slots[i].and_then(cell), Some(&f.db_type)),
                            (None, _) => (None, None),
                        };
                        run[i].accumulate(bytes, ty);
                    }
                    // Each input as `ComputedInput::fold` folds it, which for
                    // an input `cell_sources` admits is the same call.
                    SelectItem::Computed { inputs, .. } => {
                        for (j, input) in inputs.iter().enumerate() {
                            let held;
                            let (bytes, ty) = match (&input.arg, self.programs.input(i, j)) {
                                (Some(f), Some(p)) => {
                                    held = program_cell(p, cell)?;
                                    (held.as_ref().map(|c| &c[..]), Some(&f.db_type))
                                }
                                (Some(f), None) => (self.computed_slots[i][j].and_then(cell), Some(&f.db_type)),
                                (None, _) => (None, None),
                            };
                            run[self.computed_at[i] + j].accumulate(bytes, ty);
                        }
                    }
                    _ => {}
                }
            }
            if let Some(h) = plan.having.as_ref() {
                for (j, item) in h.aggregates.iter().enumerate() {
                    let SelectItem::Aggregate { arg, .. } = item else { continue };
                    let Some(acc) = run.get_mut(self.n_items + j) else { continue };
                    let held;
                    let (bytes, ty) = match (arg, self.programs.having(j)) {
                        (Some(f), Some(p)) => {
                            held = program_cell(p, cell)?;
                            (held.as_ref().map(|c| &c[..]), Some(&f.db_type))
                        }
                        (Some(f), None) => (self.having_slots.get(j).copied().flatten().and_then(cell), Some(&f.db_type)),
                        (None, _) => (None, None),
                    };
                    acc.accumulate(bytes, ty);
                }
            }
        }
        Ok(())
    }

    /// The group row `r` of `chunk` belongs to, made if it is the first of
    /// it: the key [`Folder::push`] builds from the row, from its cells.
    fn group_of_cells(
        &mut self,
        cellwise: &mut Cellwise,
        sources: &CellSources,
        chunk: &crate::core::processor::column_scan::ColumnChunk,
        r: usize,
    ) -> Result<usize, String> {
        let cell = |slot: usize| sources.cell(chunk, slot, r);
        let byte_cell = self.byte_slot.and_then(|slot| match cell(slot) {
            None => Some(256),
            Some([b]) => Some(*b as usize),
            Some(_) => None,
        });
        let known = byte_cell
            .map(|cell| self.byte_groups[cell])
            .filter(|g| *g != u32::MAX);
        if let Some(at) = known {
            return Ok(at as usize);
        }
        // Only for a cell not met before: known ones are answered above.
        crate::core::cancel::turn(crate::core::cancel::A_ROW)?;
        self.key.clear();
        self.plain.clear();
        let mut plain = self.shown.is_some().then_some(&mut self.plain);
        for (k, (((source, document), legacy_char), float)) in self
            .key_sources
            .iter()
            .zip(&self.document_keys)
            .zip(&self.legacy_char_keys)
            .zip(&self.value_keys)
            .enumerate()
        {
            match source {
                KeySource::Computed(computed) => {
                    let value = cellwise.key(k, computed, sources, chunk, r)?;
                    push_computed_key_part(&mut self.key, plain.as_deref_mut(), value, &computed.expr, *document);
                }
                KeySource::Column(slot) => push_column_key_part(
                    &mut self.key,
                    plain.as_deref_mut(),
                    cell(*slot),
                    *document,
                    *legacy_char,
                    float.as_ref(),
                ),
            }
        }
        Ok(self.group_for_key(byte_cell))
    }

    /// A grouped chunk in two passes: each row's group, then each aggregate
    /// over its whole column with the groups beside it.
    ///
    /// The groups are found as [`Self::group_of_cells`] finds them, in row
    /// order, so they are made in the order the rows meet them. Where the
    /// plan groups by one fixed-width column of at most eight bytes, a
    /// cell seen before is answered from [`Self::memo`] without building
    /// its key again. Each accumulator then meets its rows in the order it
    /// did a row at a time, so a float sum has the same bits.
    fn push_chunk_by_groups(
        &mut self,
        cellwise: &mut Cellwise,
        sources: &CellSources,
        chunk: &crate::core::processor::column_scan::ColumnChunk,
    ) -> Result<(), String> {
        let plan = self.plan;
        let mut gids = std::mem::take(&mut self.gids);
        gids.clear();
        gids.reserve(chunk.rows);
        let remembered = match (self.byte_slot, self.key_sources.as_slice()) {
            (None, [KeySource::Column(slot)]) if !self.memo_full => {
                sources.fixed(chunk, *slot).filter(|cells| cells.width <= 8)
            }
            // A key computed from one column is as fixed by its cell.
            (None, [KeySource::Computed(_)]) if !self.memo_full => {
                cellwise.key_slot(0).and_then(|slot| sources.fixed(chunk, slot)).filter(|cells| cells.width <= 8)
            }
            _ => None,
        };
        match remembered {
            Some(cells) => {
                for r in 0..chunk.rows {
                    let at = if cells.is_null(r) {
                        if self.memo_null == u32::MAX {
                            self.memo_null = self.group_of_cells(cellwise, sources, chunk, r)? as u32;
                        }
                        self.memo_null
                    } else {
                        let mut raw = [0u8; 8];
                        raw[..cells.width].copy_from_slice(cells.cell(r));
                        let raw = u64::from_le_bytes(raw);
                        match self.memo.get(&raw) {
                            Some(at) => *at,
                            None => {
                                let at = self.group_of_cells(cellwise, sources, chunk, r)? as u32;
                                // Remembered while it is small, and past
                                // that while the rows repeat their keys:
                                // TPC-H Q17 has 200 000 part keys over six
                                // million rows, and given up at 65 536 it
                                // hashed and compared a key for nearly
                                // every one of them.
                                if self.memo.len() < MEMO_CELLS
                                    || self.memo_rows + r as u64 >= MEMO_ROWS_A_CELL * self.memo.len() as u64
                                {
                                    self.memo.insert(raw, at);
                                } else {
                                    // Too many keys for remembering them to
                                    // pay: the rest of this chunk still asks
                                    // what is here, later chunks do not.
                                    self.memo_full = true;
                                }
                                at
                            }
                        }
                    };
                    gids.push(at);
                }
            }
            None => {
                for r in 0..chunk.rows {
                    gids.push(self.group_of_cells(cellwise, sources, chunk, r)? as u32);
                }
            }
        }
        self.memo_rows += chunk.rows as u64;
        for (i, item) in plan.items.iter().enumerate() {
            match item {
                SelectItem::Aggregate { arg, arg_expr, .. } => match (self.programs.item(i), arg) {
                    (program, _)
                        if cellwise.fold(
                            Which::Item(i),
                            &mut self.accs,
                            self.stride,
                            i,
                            Some(&gids),
                            Input { arg, arg_expr, slot: self.item_slots[i], program },
                            sources,
                            chunk,
                        )? => {}
                    (Some(p), Some(f)) => {
                        fold_program(&mut self.accs, self.stride, i, Some(&gids), p, &f.db_type, sources, chunk)?
                    }
                    _ => fold_by_groups(&mut self.accs, self.stride, i, &gids, arg, self.item_slots[i], sources, chunk),
                },
                SelectItem::Computed { inputs, .. } => {
                    for (j, input) in inputs.iter().enumerate() {
                        let at = self.computed_at[i] + j;
                        match (self.programs.input(i, j), &input.arg) {
                            (program, arg)
                                if cellwise.fold(
                                    Which::Input(i, j),
                                    &mut self.accs,
                                    self.stride,
                                    at,
                                    Some(&gids),
                                    Input { arg, arg_expr: &input.arg_expr, slot: self.computed_slots[i][j], program },
                                    sources,
                                    chunk,
                                )? => {}
                            (Some(p), Some(f)) => {
                                fold_program(&mut self.accs, self.stride, at, Some(&gids), p, &f.db_type, sources, chunk)?
                            }
                            _ => fold_by_groups(&mut self.accs, self.stride, at, &gids, &input.arg, self.computed_slots[i][j], sources, chunk),
                        }
                    }
                }
                _ => {}
            }
        }
        if let Some(h) = plan.having.as_ref() {
            for (j, item) in h.aggregates.iter().enumerate() {
                let SelectItem::Aggregate { arg, arg_expr, .. } = item else { continue };
                if self.n_items + j >= self.stride {
                    continue;
                }
                let slot = self.having_slots.get(j).copied().flatten();
                match (self.programs.having(j), arg) {
                    (program, _)
                        if cellwise.fold(
                            Which::Having(j),
                            &mut self.accs,
                            self.stride,
                            self.n_items + j,
                            Some(&gids),
                            Input { arg, arg_expr, slot, program },
                            sources,
                            chunk,
                        )? => {}
                    (Some(p), Some(f)) => {
                        fold_program(&mut self.accs, self.stride, self.n_items + j, Some(&gids), p, &f.db_type, sources, chunk)?
                    }
                    _ => fold_by_groups(&mut self.accs, self.stride, self.n_items + j, &gids, arg, slot, sources, chunk),
                }
            }
        }
        self.gids = gids;
        Ok(())
    }

    /// Adds every group of `other` — a folder over a disjoint part of the same
    /// input, for the same plan — into this one. A group both have is merged
    /// accumulator by accumulator; one only `other` has is appended after this
    /// folder's groups.
    pub fn merge(&mut self, other: Folder<'_>) {
        KEPT.set(0);
        for (g, key) in other.keys.iter().enumerate() {
            must_turn(A_COMPARISON + self.stride * 32);
            self.key.clear();
            self.key.extend_from_slice(key);
            // What the group shows comes along, for when it is new here.
            if let Some(shown) = other.shown.as_ref() {
                self.plain.clear();
                self.plain.extend_from_slice(&shown[g]);
            }
            let byte_cell = self.byte_slot.and_then(|_| one_byte_cell(key));
            let at = self.group_for_key(byte_cell);
            let theirs = &other.accs[g * other.stride..(g + 1) * other.stride];
            let ours = &mut self.accs[at * self.stride..(at + 1) * self.stride];
            for (acc, their) in ours.iter_mut().zip(theirs) {
                acc.merge(their);
            }
        }
    }

    /// This folder's groups as a partial for a coordinator shard
    /// (`core::shard::merge`, sharding-plan.md B1c): each group's key, what
    /// it shows, and its accumulators' running state, unfinished.
    #[cfg(feature = "sharding")]
    pub fn export_partial(&self) -> Vec<u8> {
        use crate::core::shard::merge::{PARTIAL_V1, encode_acc, put_bytes, put_opt_bytes, put_u32};
        let mut out = Vec::with_capacity(16 + self.accs.len() * 24);
        out.push(PARTIAL_V1);
        put_u32(&mut out, self.stride as u32);
        put_u32(&mut out, self.keys.len() as u32);
        for (g, key) in self.keys.iter().enumerate() {
            put_bytes(&mut out, key);
            put_opt_bytes(&mut out, self.shown.as_ref().map(|s| &*s[g]));
            for acc in &self.accs[g * self.stride..(g + 1) * self.stride] {
                encode_acc(acc, &mut out);
            }
        }
        out
    }

    /// Adds a shard's [`Self::export_partial`] into this folder, as
    /// [`Self::merge`] adds another folder's groups: each accumulator is
    /// rebuilt from this folder's own template (the coordinator's plan) and
    /// merged. A partial made under another plan is refused (`XX000`).
    #[cfg(feature = "sharding")]
    pub fn merge_partial(&mut self, partial: &[u8]) -> Result<(), String> {
        use crate::core::shard::merge::{PARTIAL_V1, Reader, decode_acc};
        KEPT.set(0);
        let mut r = Reader::new(partial);
        if r.u8()? != PARTIAL_V1 {
            return Err("XX000: a shard's partial aggregate has a layout this build does not know".to_string());
        }
        if r.u32()? as usize != self.stride {
            return Err("XX000: a shard's partial aggregate has another number of aggregates than this plan".to_string());
        }
        let groups = r.u32()?;
        for _ in 0..groups {
            let key = r.bytes()?;
            let shown = r.opt_bytes()?;
            if shown.is_some() != self.shown.is_some() {
                return Err("XX000: a shard's partial aggregate keys its groups another way than this plan".to_string());
            }
            let mut theirs = Vec::with_capacity(self.stride);
            for t in &self.template {
                theirs.push(decode_acc(t, &mut r)?);
            }
            self.key.clear();
            self.key.extend_from_slice(&key);
            if let Some(shown) = shown {
                self.plain.clear();
                self.plain.extend_from_slice(&shown);
            }
            let byte_cell = self.byte_slot.and_then(|_| one_byte_cell(&key));
            let at = self.group_for_key(byte_cell);
            let ours = &mut self.accs[at * self.stride..(at + 1) * self.stride];
            for (acc, their) in ours.iter_mut().zip(&theirs) {
                acc.merge(their);
            }
            self.settle()?;
        }
        if !r.done() {
            return Err("XX000: a shard's partial aggregate has trailing bytes".to_string());
        }
        Ok(())
    }

    /// [`Folder::finish`], serialized onto `out`.
    ///
    /// Without an `ORDER BY` each group's row is built, serialized and dropped,
    /// so a fold with many groups never holds them all as 1.5 KB `Row`s — a
    /// 100k-group result was 156 MB of `Row` for 10 MB of answer. With one, the
    /// rows have to exist together to be sorted, and `finish` builds them.
    pub fn finish_into(mut self, out: &mut Vec<u8>) -> Result<(), String> {
        #[cfg(feature = "sharding")]
        if self.cluster_fold()? {
            return Ok(());
        }
        let plan = self.plan;
        if !plan.order_by.is_empty() {
            for row in self.finish()? {
                row.extend_serialized(out);
            }
            return Ok(());
        }
        if self.keys.is_empty() && plan.group_by.is_empty() {
            self.keys.push(&[]);
            self.accs.extend(self.template.iter().cloned());
        }
        let mut skip = plan.offset.map_or(0, |o| o as usize);
        let mut take = plan.limit.map_or(usize::MAX, |l| l as usize);
        for (g, key) in self.keys.iter().enumerate() {
            if take == 0 {
                break;
            }
            crate::core::cancel::turn(crate::core::cancel::A_ROW * (1 + self.stride))?;
            let run = &self.accs[g * self.stride..(g + 1) * self.stride];
            if let Some(h) = plan.having.as_ref() {
                if !having_holds(h, &run[self.n_items..self.n_items + self.n_having])? {
                    continue;
                }
            }
            if skip > 0 {
                skip -= 1;
                continue;
            }
            let key_parts = decode_key_parts(
                self.shown.as_ref().map_or(key, |s| &*s[g]),
                self.key_sources.len(),
            );
            emit_group(plan, &key_parts, run, &self.computed_at)?.extend_serialized(out);
            // The answer beside the groups.
            self.room.reach(self.kept + out.capacity() as u64)?;
            take -= 1;
        }
        Ok(())
    }

    /// A cluster fan-out's part in this fold (sharding-plan.md B1c), as the
    /// session's [`crate::core::cancel::Fold`] says: on a peer, the partial is
    /// handed over and `true` returned (nothing to emit); on the coordinator,
    /// the peers' partials are merged in and the fold finishes as usual. Only
    /// the session's first fold takes part: the mode is taken when read.
    #[cfg(feature = "sharding")]
    fn cluster_fold(&mut self) -> Result<bool, String> {
        use crate::core::cancel::Fold;
        let Some(session) = crate::pgwire::current_session_cancel() else {
            return Ok(false);
        };
        let mut slot = session.fold.lock().unwrap_or_else(|e| e.into_inner());
        match &mut *slot {
            Fold::Normal => Ok(false),
            Fold::Partial(out) => {
                if out.is_none() {
                    *out = Some(self.export_partial());
                    return Ok(true);
                }
                Ok(false)
            }
            Fold::Coordinator { partials, consumed } => {
                if *consumed {
                    return Ok(false);
                }
                let parts = std::mem::take(partials);
                *consumed = true;
                drop(slot);
                for p in &parts {
                    self.merge_partial(p)?;
                }
                Ok(false)
            }
        }
    }

    /// Emits the groups: HAVING, the select list, ORDER BY, OFFSET, LIMIT.
    pub fn finish(mut self) -> Result<Vec<Row>, String> {
        #[cfg(feature = "sharding")]
        if self.cluster_fold()? {
            return Ok(Vec::new());
        }
        let plan = self.plan;
        // A bare aggregate over an empty table still produces one row —
        // `COUNT(*)` of nothing is 0, not "no rows".
        //
        // HAVING still decides whether that one group survives: `SELECT
        // COUNT(*) … WHERE <nothing matches> HAVING COUNT(*) > 0` is no rows.
        if self.keys.is_empty() && plan.group_by.is_empty() {
            self.keys.push(&[]);
            self.accs.extend(self.template.iter().cloned());
        }

        // `ORDER BY … LIMIT n` hands over `n` groups (and the OFFSET's ahead
        // of them): no more than a few times that are held at once.
        let order = OutputOrder::of(plan);
        let page = match plan.limit {
            Some(limit) if !order.keys.is_empty() => {
                usize::try_from(limit.saturating_add(plan.offset.unwrap_or(0))).unwrap_or(usize::MAX)
            }
            _ => usize::MAX,
        };
        let most = page.saturating_mul(2).saturating_add(4096);
        let mut out: Vec<Row> = Vec::with_capacity(self.keys.len().min(most));
        // What `out` takes; thinned out sooner where its rows are wide.
        let mut made = 0u64;
        for (g, key) in self.keys.iter().enumerate() {
            crate::core::cancel::turn(crate::core::cancel::A_ROW * (1 + self.stride))?;
            let run = &self.accs[g * self.stride..(g + 1) * self.stride];
            if let Some(h) = plan.having.as_ref() {
                if !having_holds(h, &run[self.n_items..self.n_items + self.n_having])? {
                    continue;
                }
            }
            // Decoded here, once per emitted group, rather than kept decoded
            // for every group for the whole fold.
            let key_parts = decode_key_parts(
                self.shown.as_ref().map_or(key, |s| &*s[g]),
                self.key_sources.len(),
            );
            let row = emit_group(plan, &key_parts, run, &self.computed_at)?;
            made += row.approx_bytes() as u64;
            self.room.reach(self.kept + made)?;
            out.push(row);
            if out.len() >= most || (made >= WIDE_OUTPUT && out.len() >= page.saturating_mul(2)) {
                keep_ahead(&order, &mut out, page);
                made = crate::core::large_memory::rows_bytes(&out);
            }
        }

        // Groups are sorted here rather than in the scan: they do not exist
        // until the fold has run.
        if out.len() > page {
            keep_ahead(&order, &mut out, page);
        }
        order.sort(&mut out);

        if let Some(off) = plan.offset {
            let off = (off as usize).min(out.len());
            out.drain(..off);
        }
        if let Some(limit) = plan.limit {
            out.truncate(limit as usize);
        }

        Ok(out)
    }
}

/// How many different key cells [`Folder::memo`] remembers before it is given
/// up. Measured over a million rows: fifty groups fold about 1.5 times as
/// fast with it, a group per row no faster and with a second table to fill.
const MEMO_CELLS: usize = 1 << 16;

/// Past [`MEMO_CELLS`], the memo is kept while the rows folded so far are at
/// least this many times its cells: each key then comes back often enough
/// for one lookup by its cell to beat building, hashing and comparing it.
const MEMO_ROWS_A_CELL: u64 = 4;

/// One aggregate of a grouped chunk: accumulator `at` of each row's group
/// (`gids`, a row's group; `stride` accumulators a group) fed that row's
/// value, the rows in order.
///
/// A count, or a sum over a column of plain integers or of floats, reads the
/// column in a loop that knows its type; any other accumulator or type is
/// fed a row at a time, NULLs included, exactly as before. The loops skip a
/// NULL without a call, which is what those three accumulators do with one.
#[allow(clippy::too_many_arguments)]
fn fold_by_groups(
    accs: &mut [Acc],
    stride: usize,
    at: usize,
    gids: &[u32],
    arg: &Option<SchemaField>,
    slot: Option<usize>,
    sources: &CellSources,
    chunk: &crate::core::processor::column_scan::ColumnChunk,
) {
    must_turn(gids.len() * 4);
    let Some(field) = arg else {
        // `COUNT(*)`: neither bytes nor a type.
        for gid in gids {
            match &mut accs[*gid as usize * stride + at] {
                Acc::Count(n) => *n += 1,
                other => other.accumulate(None, None),
            }
        }
        return;
    };
    let ty = &field.db_type;
    let a_row_at_a_time = |accs: &mut [Acc]| {
        for (r, gid) in gids.iter().enumerate() {
            if r % 256 == 255 {
                must_turn(256 * 16);
            }
            accs[*gid as usize * stride + at].accumulate(slot.and_then(|slot| sources.cell(chunk, slot, r)), Some(ty));
        }
    };
    let (Some(cells), Some(first)) = (slot.and_then(|slot| sources.fixed(chunk, slot)), gids.first()) else {
        return a_row_at_a_time(accs);
    };
    let int = IntCell::of(ty, cells.width);
    // Every group's accumulator for one aggregate is of one kind; the first
    // row's says which loop this is, and a loop that met another kind would
    // hand that row to the accumulator itself.
    match (&accs[*first as usize * stride + at], int) {
        (Acc::Count(_), _) => {
            for (r, gid) in gids.iter().enumerate() {
                if cells.is_null(r) {
                    continue;
                }
                match &mut accs[*gid as usize * stride + at] {
                    Acc::Count(n) => *n += 1,
                    other => other.accumulate(Some(cells.cell(r)), Some(ty)),
                }
            }
        }
        (Acc::ExactSum { track_dscale: false, own_scale: false, .. }, Some(int)) => {
            int.for_each(&cells, |r, v| match &mut accs[gids[r] as usize * stride + at] {
                Acc::ExactSum { total, n, overflow, track_dscale: false, own_scale: false, .. } => {
                    match total.checked_add(v) {
                        Some(sum) => *total = sum,
                        None => *overflow = true,
                    }
                    *n += 1;
                }
                other => other.accumulate(Some(cells.cell(r)), Some(ty)),
            });
        }
        (Acc::FloatSum { .. }, _) if matches!((ty, cells.width), (DbType::F64, 8) | (DbType::F32, 4)) => {
            let double = cells.width == 8;
            for (r, gid) in gids.iter().enumerate() {
                if cells.is_null(r) {
                    continue;
                }
                let value = cells.cell(r);
                match &mut accs[*gid as usize * stride + at] {
                    Acc::FloatSum { total, n } => {
                        *total += if double {
                            f64::from_le_bytes(value.try_into().expect("eight bytes"))
                        } else {
                            f32::from_le_bytes(value.try_into().expect("four bytes")) as f64
                        };
                        *n += 1;
                    }
                    other => other.accumulate(Some(value), Some(ty)),
                }
            }
        }
        _ => a_row_at_a_time(accs),
    }
}

/// What a DISTINCT aggregate knows a value of `ty` by, where its bytes do not
/// say it: equal values, one key.
fn distinct_key(ty: &DbType, value: &[u8]) -> Option<Vec<u8>> {
    if *ty == DbType::JSONB {
        let mut key = Vec::with_capacity(value.len() + 5);
        crate::core::jsonb::push_group_key(value, &mut key);
        return Some(key);
    }
    crate::core::pg_types::has_group_key(ty).then(|| crate::core::pg_types::group_key(ty, value).into_owned())
}

/// Adds `value` to a DISTINCT aggregate's `seen` unless a value equal to it
/// is there: the first spelling met is the one that stays, so 1.0 before 1
/// sums and shows as 1.0. `keys` holds the key of each value seen that is not
/// its own key.
pub(crate) fn insert_distinct(
    seen: &mut std::collections::HashSet<Vec<u8>>,
    keys: &mut std::collections::HashSet<Vec<u8>>,
    ty: &DbType,
    value: &[u8],
) {
    use crate::core::value_codec;
    // A document, an interval, an array or a range: `{"a": 1}` is
    // `{"a": 1.0}`, and `1 day` is `24:00:00`. The key is not a value of the
    // type, so it is never looked for among them.
    if let Some(key) = distinct_key(ty, value) {
        if keys.insert(key) {
            seen.insert(value.to_vec());
        }
        return;
    }
    // One of the equal values is the key here: 0 of -0, the one NaN, 1.5 of
    // 1.50, a legacy `CHAR`'s one stored form.
    let form = match ty {
        DbType::F64 | DbType::F32 => value_codec::canonical_float_cell(ty, value),
        DbType::DECIMAL => value_codec::canonical_numeric_cell(value),
        DbType::CHAR => Some(value_codec::legacy_char_canonical(value).to_vec()),
        _ => None,
    };
    match form {
        Some(form) if form != value => {
            if !seen.contains(&form) && keys.insert(form) {
                seen.insert(value.to_vec());
            }
        }
        _ => {
            if !seen.contains(value) && (keys.is_empty() || !keys.contains(value)) {
                seen.insert(value.to_vec());
            }
        }
    }
}

/// Appends the part of a key of a value that is keyed by more than its bytes
/// (`pg_types::group_key`), and to `plain` the value as it is, which is what
/// its group shows. `false`, and nothing appended, for any other type.
fn push_value_key_part(key: &mut Vec<u8>, plain: Option<&mut Vec<u8>>, ty: &DbType, bytes: &[u8]) -> bool {
    if !crate::core::pg_types::has_group_key(ty) {
        return false;
    }
    let put = |out: &mut Vec<u8>, b: &[u8]| {
        out.extend_from_slice(&(b.len() as u32).to_le_bytes());
        out.extend_from_slice(b);
    };
    put(key, &crate::core::pg_types::group_key(ty, bytes));
    if let Some(plain) = plain {
        put(plain, bytes);
    }
    true
}

/// Appends a plain grouping column's part of a key from its stored bytes
/// (`None` for a NULL): a legacy `CHAR`, a float, an interval, an array and a
/// range by their one form per value, with the value as written kept for
/// what the group shows. Shared
/// by the fold over rows and the fold over cells, so the two key alike.
fn push_column_key_part(
    key: &mut Vec<u8>,
    mut plain: Option<&mut Vec<u8>>,
    raw: Option<&[u8]>,
    document: bool,
    legacy_char: bool,
    by_value: Option<&DbType>,
) {
    if let (Some(b), Some(t)) = (raw, by_value)
        && push_value_key_part(key, plain.as_deref_mut(), t, b)
    {
        return;
    }
    let canonical;
    let float_canonical;
    let value = match raw {
        Some(b) if legacy_char => {
            canonical = crate::core::value_codec::legacy_char_canonical(b);
            Some(&canonical[..])
        }
        Some(b) => match by_value.and_then(|t| crate::core::value_codec::canonical_float_cell(t, b)) {
            Some(c) => {
                float_canonical = c;
                Some(&float_canonical[..])
            }
            None => Some(b),
        },
        None => None,
    };
    push_key_part(key, plain.as_deref_mut(), value, document);
    // What the group shows is the float as written
    // (-0 stays -0 when it came first).
    if let (Some(b), Some(v), Some(plain)) = (raw, value, plain) {
        if !legacy_char && b != v {
            let n = plain.len() - 4 - v.len();
            plain.truncate(n);
            plain.extend_from_slice(&(b.len() as u32).to_le_bytes());
            plain.extend_from_slice(b);
        }
    }
}

/// One more value of an [`Acc::Held`]. An integer's cell and a bit string's
/// are joined byte by byte.
fn hold(value: &mut Option<Vec<u8>>, joined: AggFunc, header: usize, sizes_differ: &mut bool, bytes: &[u8]) {
    let Some(held) = value else {
        *value = Some(bytes.to_vec());
        return;
    };
    if joined == AggFunc::AnyValue {
        return;
    }
    if held.len() != bytes.len() || held.get(..header) != bytes.get(..header) {
        *sizes_differ = true;
        return;
    }
    for (h, b) in held.iter_mut().zip(bytes).skip(header) {
        match joined {
            AggFunc::BitAnd => *h &= b,
            AggFunc::BitOr => *h |= b,
            _ => *h ^= b,
        }
    }
}

/// Appends a computed grouping key's part of a key from the value its
/// expression gave. Shared by the fold over rows and the fold over cells.
fn push_computed_key_part(
    key: &mut Vec<u8>,
    mut plain: Option<&mut Vec<u8>>,
    value: &crate::core::rql::expr::Value,
    expr: &crate::core::rql::expr::Expr,
    document: bool,
) {
    let crate::core::rql::expr::Value::Data { bytes, db_type } = value else {
        return push_key_part(key, plain, None, false);
    };
    // (Only where the value is kept beside its key: the group shows it.)
    if plain.is_some() && push_value_key_part(key, plain.as_deref_mut(), db_type, bytes) {
        return;
    }
    // A NUMERIC at the engine's scale is keyed as one carrying its own is:
    // which of the two an expression gives may differ from row to row.
    let canonical = match <[u8; 16]>::try_from(bytes.as_slice()) {
        Ok(cell) if *db_type == DbType::DECIMAL => {
            Some(crate::core::value_codec::decimal_cell_with_scale(i128::from_le_bytes(cell), DECIMAL_SCALE))
        }
        _ => crate::core::value_codec::canonical_float_cell(db_type, bytes),
    };
    push_key_part(
        key,
        plain.as_deref_mut(),
        Some(canonical.as_deref().unwrap_or(bytes)),
        document && *db_type == DbType::JSONB,
    );
    let pushed = canonical.as_deref().unwrap_or(bytes).len();
    // What the group shows is the value as it is, and a NUMERIC at its
    // expression's display scale, in a cell carrying it: evaluated at the
    // engine's nine places, `EXTRACT(DOW FROM ts)` showed 5.000000000 where
    // PostgreSQL shows 5. The key itself stays as it was.
    let shown = if *db_type == DbType::DECIMAL && bytes.len() == 16 {
        crate::core::rql::expr::display_scale(expr).filter(|s| *s != DECIMAL_SCALE).and_then(|s| {
            let m = i128::from_le_bytes(bytes.as_slice().try_into().ok()?);
            let v = crate::core::rql::pg_numeric::PgNum::new(m, DECIMAL_SCALE)?.round_to(s)?;
            Some(crate::core::value_codec::decimal_cell_with_scale(v.m, v.s))
        }).or_else(|| Some(bytes.clone()))
    } else {
        canonical.as_ref().map(|_| bytes.clone())
    };
    if let (Some(shown), Some(plain)) = (shown, plain) {
        let n = plain.len() - 4 - pushed;
        plain.truncate(n);
        plain.extend_from_slice(&(shown.len() as u32).to_le_bytes());
        plain.extend_from_slice(&shown);
    }
}

/// Appends one grouping column's part of a key: its length and bytes, the
/// NULL marker, or for a document what [`crate::core::jsonb::push_group_key`]
/// keys it by. `plain`, when kept, gets the length and bytes either way.
fn push_key_part(
    key: &mut Vec<u8>,
    plain: Option<&mut Vec<u8>>,
    value: Option<&[u8]>,
    document: bool,
) {
    let put = |out: &mut Vec<u8>, b: &[u8]| {
        out.extend_from_slice(&(b.len() as u32).to_le_bytes());
        out.extend_from_slice(b);
    };
    match value {
        Some(b) => {
            if document {
                crate::core::jsonb::push_group_key(b, key);
            } else if let Some(canonical) = crate::core::value_codec::canonical_numeric_cell(b) {
                // A NUMERIC carrying its own scale by its value: 1.5 groups
                // with 1.50, as `=` says.
                put(key, &canonical);
            } else {
                put(key, b);
            }
            if let Some(plain) = plain {
                put(plain, b);
            }
        }
        // The same marker in both, so NULL stays its own group.
        None => {
            key.extend_from_slice(&u32::MAX.to_le_bytes());
            if let Some(plain) = plain {
                plain.extend_from_slice(&u32::MAX.to_le_bytes());
            }
        }
    }
}

/// The one-byte table's cell for an encoded single-column key, or `None` when
/// the key takes the hashed path (a value of any other width).
fn one_byte_cell(key: &[u8]) -> Option<usize> {
    let len = u32::from_le_bytes(key.get(..4)?.try_into().ok()?);
    if len == u32::MAX {
        Some(256)
    } else if len == 1 && key.len() == 5 {
        Some(key[4] as usize)
    } else {
        None
    }
}

/// One output row for one group.
fn emit_group(
    plan: &AggregatePlan,
    key_parts: &[Option<Vec<u8>>],
    run: &[Acc],
    computed_at: &[usize],
) -> Result<Row, String> {
    let mut columns: crate::core::row::row::RowColumns = SmallVec::new();
    for (i, item) in plan.items.iter().enumerate() {
        let (bytes, ty) = match item {
            // Found by write_order rather than by position, so a select list
            // ordered differently from the GROUP BY still echoes each column
            // its own key.
            SelectItem::Column { field, .. } => {
                match plan
                    .group_by
                    .iter()
                    .position(|g| g.write_order == field.write_order)
                    .and_then(|p| key_parts.get(p))
                {
                    Some(Some(b)) => (b.clone(), field.db_type.clone()),
                    // A NULL key, or a column that is not a grouping key at
                    // all: both go out as NULL rather than as empty bytes
                    // wearing the column's type.
                    _ => (Vec::new(), DbType::NULL),
                }
            }
            SelectItem::Aggregate { func, .. } => aggregate_output(&run[i], *func, item)?,
            SelectItem::Literal { bytes, db_type, .. } => (bytes.clone(), db_type.clone()),
            // Evaluated once per emitted group here, which is the same
            // per-output-row rule the non-grouped path follows.
            SelectItem::Scalar { func, db_type, .. } => (func.evaluate(), db_type.clone()),
            // A row expression in a grouped query is a grouping key — the
            // parser refuses any other — so its value is the key the group was
            // built from.
            SelectItem::RowExpr { db_type, .. } => {
                match plan
                    .computed_keys
                    .iter()
                    .find(|k| k.item == Some(i))
                    .and_then(|k| {
                        plan.group_by
                            .iter()
                            .position(|g| g.write_order == k.write_order)
                    })
                    .and_then(|p| key_parts.get(p))
                {
                    Some(Some(b)) => (b.clone(), db_type.clone()),
                    _ => (Vec::new(), DbType::NULL),
                }
            }
            // A window reads rows the fold no longer has; reaching it here
            // means it was routed wrongly.
            SelectItem::Window { db_type, .. } => (Vec::new(), db_type.clone()),
            SelectItem::Computed {
                expr,
                inputs,
                ..
            } => {
                // The finished aggregates become a one-row table the expression
                // reads: slot `j` is addressed as write_order `j`. A NULL result
                // is left out of the row entirely, which is how `column_value`
                // reports NULL when there is no `__null_` companion to consult.
                let mut synth_columns: crate::core::row::row::RowColumns = SmallVec::new();
                let mut synth_schema: Vec<SchemaField> = Vec::with_capacity(inputs.len());
                for (j, input) in inputs.iter().enumerate() {
                    let ty = input
                        .func
                        .result_type(input.arg.as_ref().map(|f| &f.db_type));
                    let mut field = match &input.arg {
                        Some(f) => f.clone(),
                        None => SchemaField::new(
                            String::new(),
                            ty.clone(),
                            ty.get_size(),
                            0,
                            0,
                            false,
                        ),
                    };
                    field.name = format!("{}{}", COMPUTED_INPUT_PREFIX, j);
                    field.db_type = ty.clone();
                    field.write_order = j as u64;
                    // The scale the result is *at*, which for `AVG` is not the
                    // argument's: the evaluator lifts by this.
                    if ty == DbType::DECIMAL {
                        field.scale = input.func.synthetic_scale(input.arg.as_ref());
                    }
                    synth_schema.push(field);

                    if let Some(bytes) = run[computed_at[i] + j].finish_nullable(input.func, &ty)? {
                        synth_columns.push(Column {
                            schema_id: crate::core::row::row::schema_id_of(j as u64),
                            data: mb_from(&bytes),
                            column_type: ty,
                        });
                    }
                }
                let synth = Row {
                    position: 0,
                    columns: synth_columns,
                    length: 0,
                };
                // A NUMERIC at PostgreSQL's display scale (`expr::pg_numeric`):
                // `min(n) + 1` over a NUMERIC(10,2) is 2.50, not 2.500000000.
                let value = crate::core::rql::expr::eval_output(expr, &synth, &synth_schema)?;
                match value {
                    // Typed NULL, as `aggregate_output` emits a NULL
                    // aggregate. Empty bytes wearing the expression's type
                    // are a value: `''` for text, so `min(s) || '|'` over an
                    // all-NULL group answered `''`, sorted as `''`, and an
                    // `INSERT … SELECT` stored it. A number survived only
                    // because no fixed-width value is zero bytes long.
                    crate::core::rql::expr::Value::Null => (Vec::new(), DbType::NULL),
                    crate::core::rql::expr::Value::Data { bytes, db_type: ty } => (bytes, ty),
                }
            }
        };
        columns.push(Column {
            schema_id: crate::core::row::row::schema_id_of(i as u64),
            data: mb_from(&bytes),
            column_type: ty,
        });
    }
    Ok(Row {
        position: 0,
        columns,
        length: 0,
    })
}

/// A fresh accumulator for each aggregate the plan's `HAVING` reads.
fn having_template(plan: &AggregatePlan) -> Vec<Acc> {
    plan.having
        .as_ref()
        .map(|h| {
            h.aggregates
                .iter()
                .map(|item| match item {
                    SelectItem::Aggregate { func, arg, distinct, call, .. } => Acc::for_call(*func, arg.as_ref(), *distinct, call.as_deref()),
                    // The parser records aggregates only; a placeholder keeps
                    // the indices aligned if that ever changes.
                    _ => Acc::Count(0),
                })
                .collect()
        })
        .unwrap_or_default()
}

/// Folds one row into its group's run of accumulators: select items first,
/// then the HAVING aggregates, then each computed item's inputs at
/// `computed_at[i]`.
#[allow(clippy::too_many_arguments)]
fn accumulate_row(
    plan: &AggregatePlan,
    row: &Row,
    positions: &ColumnPositions,
    item_slots: &[Option<usize>],
    having_slots: &[Option<usize>],
    programs: &Programs,
    computed_at: &[usize],
    n_items: usize,
    run: &mut [Acc],
) -> Result<(), String> {
    for (i, item) in plan.items.iter().enumerate() {
        match item {
            SelectItem::Aggregate { .. } => {
                accumulate_aggregate(item, item_slots[i], programs.item(i), row, positions, &mut run[i])?;
            }
            SelectItem::Computed { inputs, .. } => {
                for (j, input) in inputs.iter().enumerate() {
                    input.fold(row, programs.input(i, j), positions, &mut run[computed_at[i] + j])?;
                }
            }
            _ => {}
        }
    }

    // The aggregates the HAVING condition reads fold exactly as a select-list
    // aggregate does — its FILTER and a computed argument included. The HAVING
    // accumulator used to read only `arg`, so `HAVING COUNT(*) FILTER (WHERE
    // …) >= 2` counted every row.
    if let Some(h) = plan.having.as_ref() {
        for (j, item) in h.aggregates.iter().enumerate() {
            let slot = having_slots.get(j).copied().flatten();
            if let Some(acc) = run.get_mut(n_items + j) {
                accumulate_aggregate(item, slot, programs.having(j), row, positions, acc)?;
            }
        }
    }
    Ok(())
}

/// The aggregates of a plan whose computed argument runs as a program
/// ([`crate::core::rql::agg_program`]): by select item, by HAVING aggregate,
/// and by computed item and input. Empty when there are none.
#[derive(Default)]
struct Programs {
    items: Vec<Option<crate::core::rql::agg_program::NumericProgram>>,
    having: Vec<Option<crate::core::rql::agg_program::NumericProgram>>,
    computed: Vec<Vec<Option<crate::core::rql::agg_program::NumericProgram>>>,
}

impl Programs {
    fn item(&self, i: usize) -> Option<&crate::core::rql::agg_program::NumericProgram> {
        self.items.get(i)?.as_ref()
    }

    fn having(&self, j: usize) -> Option<&crate::core::rql::agg_program::NumericProgram> {
        self.having.get(j)?.as_ref()
    }

    fn input(&self, i: usize, j: usize) -> Option<&crate::core::rql::agg_program::NumericProgram> {
        self.computed.get(i)?.get(j)?.as_ref()
    }

    fn all(&self) -> impl Iterator<Item = &crate::core::rql::agg_program::NumericProgram> {
        self.items.iter().chain(&self.having).chain(self.computed.iter().flatten()).flatten()
    }
}

/// A program's value for `row` as the cell [`evaluated_argument`] gives:
/// `Some(None)` for a NULL, and `None` when the program cannot read the row
/// and the expression has to be evaluated.
#[inline]
fn program_argument(
    program: &crate::core::rql::agg_program::NumericProgram,
    row: &Row,
    positions: &ColumnPositions,
) -> Result<Option<Option<[u8; 17]>>, String> {
    use crate::core::rql::agg_program::Outcome;
    Ok(match program.run(|slot| positions.get(row, slot))? {
        Outcome::Value(v) => Some(Some(v.to_cell_array())),
        // Past the fast form: the expression's evaluator gives the row.
        Outcome::Wide(_) => None,
        Outcome::Null => Some(None),
        Outcome::Unread => None,
    })
}

/// A computed aggregate argument's bytes for `row`, at `declared`'s type;
/// `None` for a NULL, which accumulates as an absent value — what makes `SUM`
/// skip it rather than add a zero.
fn evaluated_argument(argument: &ArgExpression, declared: &SchemaField, row: &Row) -> Result<Option<Vec<u8>>, String> {
    // A failed evaluation fails the statement, as PostgreSQL's does. It was
    // logged and folded as "no value": the row dropped out of the aggregate,
    // so `sum(1/(b-7))` answered the other rows' sum and `count(…)` one fewer
    // — a number that looks like an answer.
    let value = crate::core::rql::expr::eval_aggregate_argument(&argument.expr, row, &argument.schema)?;
    // Coerced to the type this argument was *declared* as, which is what the
    // accumulator reads the bytes by. `column_order + 1` evaluates to four
    // bytes while its static type is eight, and accumulating the narrow value
    // under the wide type summed to **zero** — a wrong number, not an error.
    let value = if value.is_null() || value.db_type() == Some(&declared.db_type) {
        value
    } else {
        crate::core::rql::expr::cast(value, &declared.db_type)?
    };
    Ok(match value {
        crate::core::rql::expr::Value::Data { bytes, .. } => Some(bytes),
        crate::core::rql::expr::Value::Null => None,
    })
}

/// `array_agg` over arrays, as PostgreSQL's `accumArrayResultArr`: every one
/// of the same dimensions, none empty and none NULL.
fn collected_arrays<'a>(values: impl Iterator<Item = Option<&'a [u8]>>) -> Result<Vec<u8>, String> {
    use crate::core::value_codec::{array_lower, build_array_dims, decode_array_dims, with_array_lower};
    let mut shape: Option<(i32, Vec<usize>)> = None;
    // Where the first of them starts in each dimension, as the answer does.
    let mut lower = vec![1i32];
    let mut elements: Vec<Option<&[u8]>> = Vec::new();
    let mut count = 0usize;
    for value in values {
        let value = value.ok_or("cannot accumulate null arrays")?;
        let (oid, dims, items) = decode_array_dims(value).ok_or("could not read the array")?;
        if dims.is_empty() {
            return Err("cannot accumulate empty arrays".to_string());
        }
        match &mut shape {
            None => {
                if dims.len() >= 6 {
                    return Err("number of array dimensions (7) exceeds the maximum allowed (6)".to_string());
                }
                shape = Some((oid, dims));
                lower.extend(array_lower(value));
            }
            Some((_, first)) if *first != dims => {
                return Err("cannot accumulate arrays of different dimensionality".to_string());
            }
            // Text when the elements' own types differ.
            Some((first, _)) if *first != oid => *first = 25,
            Some(_) => {}
        }
        elements.extend(items);
        count += 1;
    }
    let (oid, inner) = shape.ok_or("array_agg over no arrays")?;
    let dims: Vec<usize> = std::iter::once(count).chain(inner).collect();
    Ok(with_array_lower(build_array_dims(oid, &dims, elements.into_iter()), &lower))
}

/// A `timestamptz` as PostgreSQL's JSON writes it: `T` between the date and
/// the time, and the offset as `±HH:MM` (`2026-01-02T03:04:05+00:00`) where
/// the text form has `+00`.
pub(crate) fn json_timestamptz(rendered: &str) -> String {
    // The era of a year before Christ ends the text, after the offset.
    if let Some(ad) = rendered.strip_suffix(" BC") {
        return json_timestamptz(ad) + " BC";
    }
    let mut out = rendered.replacen(' ', "T", 1);
    let bytes = out.as_bytes();
    let n = bytes.len();
    if n >= 3 && matches!(bytes[n - 3], b'+' | b'-') && bytes[n - 2].is_ascii_digit() && bytes[n - 1].is_ascii_digit() {
        out.push_str(":00");
    }
    out
}

/// `text` as a JSON string.
fn json_string(text: &str) -> String {
    let mut out = String::with_capacity(text.len() + 2);
    out.push('"');
    for c in text.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\u{8}' => out.push_str("\\b"),
            '\u{c}' => out.push_str("\\f"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

/// The most a collecting aggregate keeps, and its name. PostgreSQL's own
/// limits: a jsonb array's elements 268435455 bytes, any other value 1 GB.
/// Where customers share the server, no more than any value may be.
fn collect_limit(func: AggFunc) -> (usize, &'static str) {
    let (most, name) = match func {
        AggFunc::JsonAgg => (268_435_455, "json_agg"),
        AggFunc::JsonbAgg => (268_435_455, "jsonb_agg"),
        AggFunc::ArrayAgg => (1_073_741_823, "array_agg"),
        _ => (1_073_741_823, "string_agg"),
    };
    (most.min(crate::core::large_memory::most_per_value() as usize), name)
}

/// SQLSTATE 54000 (`program_limit_exceeded`) through `sqlstate_for`.
fn collect_too_large((limit, name): (usize, &'static str)) -> String {
    if name.starts_with("json") {
        format!("total size of jsonb array elements exceeds the maximum of {limit} bytes")
    } else {
        format!("{name} result exceeds the maximum of {limit} bytes")
    }
}

/// Keeps one value of a collecting aggregate, or refuses once the group has
/// collected more than `limit`.
///
/// Everything was kept until the group finished and the size was checked only
/// on the built result: `jsonb_agg` over ten million documents held 18 GB of
/// a 23 GB server (values, then their text, then the parsed tree) before it
/// failed. Past the limit the values are let go at once and the group is
/// marked, so a caller that cannot fail here is answered by `finish`.
fn collect_value(
    values: &mut Vec<(Vec<Option<(Vec<u8>, DbType)>>, Option<Vec<u8>>)>,
    held: &mut usize,
    limit: (usize, &'static str),
    keys: Vec<Option<(Vec<u8>, DbType)>>,
    bytes: Option<&[u8]>,
) -> Result<(), String> {
    if *held == usize::MAX {
        return Err(collect_too_large(limit));
    }
    let size = bytes.map_or(0, <[u8]>::len) + keys.iter().flatten().map(|(k, _)| k.len()).sum::<usize>();
    *held = held.saturating_add(size);
    if *held > limit.0 {
        *values = Vec::new();
        *held = usize::MAX;
        return Err(collect_too_large(limit));
    }
    note_kept(size + 32 * keys.len());
    values.push((keys, bytes.map(<[u8]>::to_vec)));
    Ok(())
}

/// Folds one value of `row` into `acc`: a collecting accumulator keeps it
/// with the keys of the call's `ORDER BY` (and keeps a NULL, which
/// `array_agg` and `json_agg` include); every other kind accumulates it.
fn fold_value(acc: &mut Acc, call: Option<&AggCall>, row: &Row, bytes: Option<&[u8]>, ty: Option<&DbType>) -> Result<(), String> {
    if let Acc::Collect { values, held, limit, .. } = acc {
        let keys = match call {
            Some(c) if !c.order.is_empty() => c.keys(row)?,
            _ => Vec::new(),
        };
        return collect_value(values, held, *limit, keys, bytes);
    }
    acc.accumulate(bytes, ty);
    Ok(())
}

/// Folds one row into one aggregate's accumulator. `slot` is where the
/// aggregate's plain column argument sits in `positions`, if it has one.
fn accumulate_aggregate(
    item: &SelectItem,
    slot: Option<usize>,
    program: Option<&crate::core::rql::agg_program::NumericProgram>,
    row: &Row,
    positions: &ColumnPositions,
    acc: &mut Acc,
) -> Result<(), String> {
    let SelectItem::Aggregate {
        arg,
        filter,
        arg_expr,
        call,
        ..
    } = item
    else {
        return Ok(());
    };
    // A row the filter rejects is not counted by *this*
    // aggregate, while still counting for every other item of
    // the same statement. A filter that fails to evaluate fails the
    // statement, as in PostgreSQL; it was read as "rejected".
    if let Some(filter) = filter {
        let keep = crate::core::rql::expr::eval_cond(
            &filter.condition,
            row,
            &filter.schema,
        )?;
        if !keep {
            return Ok(());
        }
    }
    let computed;
    let cell;
    let (bytes, ty) = match (arg, arg_expr) {
        (Some(f), Some(argument)) => match program.map(|p| program_argument(p, row, positions)).transpose()?.flatten() {
            Some(value) => {
                cell = value;
                (cell.as_ref().map(|c| &c[..]), Some(&f.db_type))
            }
            None => {
                computed = evaluated_argument(argument, f, row)?;
                (computed.as_deref(), Some(&f.db_type))
            }
        },
        // `bytes` is `None` for a NULL or an absent column, and `ty`
        // is `None` only for `COUNT(*)`. Keeping those separate is
        // what lets `COUNT(col)` skip a NULL without also skipping
        // the empty string.
        (Some(f), None) => (
            slot.and_then(|slot| positions.get(row, slot)),
            Some(&f.db_type),
        ),
        _ => (None, None),
    };
    fold_value(acc, call.as_deref(), row, bytes, ty)
}

/// One aggregate's output cell: its bytes and type, or an empty cell typed
/// NULL when SQL says the result is NULL.
///
/// `MAX`/`MIN` over no value, and `SUM`/`AVG` over no value, are NULL in
/// PostgreSQL. [`Acc::finish`] renders those as the type's zeroes, which a
/// client read as the number `0` — a group whose values were all NULL came
/// back as a real zero, and sorted as one. `COUNT` is never NULL.
fn aggregate_output(
    acc: &Acc,
    func: AggFunc,
    item: &SelectItem,
) -> Result<(Vec<u8>, DbType), String> {
    let ty = item.result_type();
    // An exact `AVG` is a `numeric` whose scale PostgreSQL picks per value
    // (`Acc::pg_avg`), so it leaves the fold carrying that scale with it —
    // see `value_codec::decimal_cell_with_scale`. A column has one scale and
    // could only ever print one of them.
    if func == AggFunc::Avg && ty == DbType::DECIMAL {
        // `avg(DISTINCT v)`: of the values it kept.
        let distinct = acc.resolve();
        let acc = distinct.as_ref().unwrap_or(acc);
        if let Acc::ExactSum { .. } = acc {
            return Ok(match acc.pg_avg()? {
                Some((v, scale)) => (
                    crate::core::value_codec::decimal_cell_with_scale(v, scale),
                    DbType::DECIMAL,
                ),
                None => (Vec::new(), DbType::NULL),
            });
        }
    }
    Ok(match acc.finish_nullable(func, &ty)? {
        Some(bytes) => (bytes, ty),
        None => (Vec::new(), DbType::NULL),
    })
}

/// Sorts the grouped output by `plan.order_by`, PostgreSQL's way.
///
/// A NULL is larger than every value — last under `ASC`, first under `DESC` —
/// unless the term says `NULLS FIRST`/`LAST`. NULL-ness is the output cell's
/// **type**: a NULL group key or aggregate leaves the fold as an empty cell
/// typed NULL. Comparing bytes instead put NULL before every value under
/// `ASC` (empty sorts first) and tied a NULL text key with `''`.
#[cfg(test)]
fn sort_output(plan: &AggregatePlan, out: &mut Vec<Row>) {
    OutputOrder::of(plan).sort(out);
}

/// Leaves the first `page` rows of `out` by `order`, in the order they were
/// in: what a sort of all of it, cut to `page`, would have kept.
fn keep_ahead(order: &OutputOrder, out: &mut Vec<Row>, page: usize) {
    if page == 0 {
        out.clear();
    }
    if out.len() <= page {
        return;
    }
    let mut places: Vec<u32> = (0..out.len() as u32).collect();
    // Ties go to the row that came first, as a stable sort leaves them.
    places.select_nth_unstable_by(page - 1, |a, b| order.compare(&out[*a as usize], &out[*b as usize]).then(a.cmp(b)));
    let mut kept = vec![false; out.len()];
    for place in &places[..page] {
        kept[*place as usize] = true;
    }
    let mut kept = kept.into_iter();
    out.retain(|_| kept.next().unwrap_or(false));
}

/// Marks an `order_by` key that names an output column by its position, not
/// its label: two items can share a label, and the label finds the first.
const OUTPUT_POSITION: &str = "\u{1}#";

/// The `order_by` key for the output column at `position` (zero-based).
pub(crate) fn output_position_key(position: usize) -> String {
    format!("{OUTPUT_POSITION}{position}")
}

/// The `order_by` key for the item at `at` of `items`: its label, or its
/// position where another item has the same label (`max(a), max(b)`).
pub(crate) fn output_key(at: usize, items: &[SelectItem]) -> String {
    let label = items[at].label();
    if items.iter().filter(|i| i.label() == label).count() > 1 {
        output_position_key(at)
    } else {
        label.to_string()
    }
}

/// A plan's `ORDER BY`, as it compares two rows of the output. (See
/// [`Self::compare`] for where NULLs go.)
struct OutputOrder {
    /// The position of an output column, its direction, NULLs first, its
    /// type and its collation.
    keys: Vec<(usize, bool, bool, DbType, Option<crate::core::rql::collation::Strength>)>,
}

impl OutputOrder {
fn of(plan: &AggregatePlan) -> Self {
    // Each key is the position of an output column plus its direction,
    // placement and type, resolved once so the label lookup stays out of the
    // comparator.
    let keys = plan
        .order_by
        .iter()
        .filter_map(|(label, descending, nulls_first)| {
            let idx = match label.strip_prefix(OUTPUT_POSITION) {
                Some(n) => n.parse::<usize>().ok().filter(|n| *n < plan.items.len())?,
                None => plan.items.iter().position(|i| i.label() == label)?,
            };
            // The spelling of a group of a nondeterministic column (or its
            // min/max) sorts by the collation.
            let collation = match &plan.items[idx] {
                SelectItem::Aggregate { func: AggFunc::Min | AggFunc::Max, call: Some(call), .. } => call.collation,
                _ => None,
            };
            Some((
                idx,
                *descending,
                nulls_first.unwrap_or(*descending),
                plan.items[idx].result_type(),
                collation,
            ))
        })
        .collect();
    Self { keys }
}

/// Sorts `out`, equal rows as they were. The rows' places are sorted and the
/// rows moved once each: a row is some hundreds of bytes.
fn sort(&self, out: &mut Vec<Row>) {
    if self.keys.is_empty() || out.len() < 2 {
        return;
    }
    let mut places: Vec<u32> = (0..out.len() as u32).collect();
    places.sort_by(|a, b| self.compare(&out[*a as usize], &out[*b as usize]));
    let mut rows: Vec<Option<Row>> = std::mem::take(out).into_iter().map(Some).collect();
    out.extend(places.into_iter().filter_map(|place| rows[place as usize].take()));
}

fn compare(&self, a: &Row, b: &Row) -> std::cmp::Ordering {
        use std::cmp::Ordering;
        must_turn(A_COMPARISON);
        for (idx, descending, nulls_first, ty, collation) in self.keys.iter() {
            let (ac, bc) = (a.columns.get(*idx), b.columns.get(*idx));
            let is_null = |c: Option<&Column>| c.is_none_or(|c| c.column_type == DbType::NULL);
            let ord = match (is_null(ac), is_null(bc)) {
                (true, true) => Ordering::Equal,
                (true, false) => {
                    if *nulls_first {
                        Ordering::Less
                    } else {
                        Ordering::Greater
                    }
                }
                (false, true) => {
                    if *nulls_first {
                        Ordering::Greater
                    } else {
                        Ordering::Less
                    }
                }
                (false, false) => {
                    let (x, y) = (
                        ac.map(|c| c.data.into_slice()).unwrap_or(&[]),
                        bc.map(|c| c.data.into_slice()).unwrap_or(&[]),
                    );
                    let ord = match collation {
                        Some(strength) => crate::core::rql::collation::compare(x, y, *strength),
                        None => compare_values(x, y, ty),
                    };
                    if *descending { ord.reverse() } else { ord }
                }
            };
            if ord != Ordering::Equal {
                return ord;
            }
        }
        Ordering::Equal
}
}

/// Whether a group survives its `HAVING` condition.
///
/// Each aggregate the condition reads is finished at its own result type —
/// a DECIMAL at its declared scale, wider for `AVG` — and a NULL aggregate is
/// SQL NULL, never the zero `finish` would render. The condition is
/// three-valued, and only `true` keeps the group. Constants were coerced at
/// plan time, so there is no "literal did not coerce" case left to decide
/// here: that used to answer "keep the group", and returned every group.
fn having_holds(h: &Having, accs: &[Acc]) -> Result<bool, String> {
    let mut values: Vec<Option<crate::core::rql::having::HValue>> =
        Vec::with_capacity(h.aggregates.len());
    // The finished cells themselves, for a condition the evaluator reads.
    let computed = h.cond.is_computed();
    let mut cells: Vec<Option<Vec<u8>>> = Vec::new();
    for (item, acc) in h.aggregates.iter().zip(accs.iter()) {
        let SelectItem::Aggregate { func, .. } = item else {
            return Err("HAVING reads something that is not an aggregate".to_string());
        };
        let (result_type, scale) = crate::core::rql::having::aggregate_result(item)
            .ok_or("HAVING reads something that is not an aggregate")?;
        let finished = acc.finish_nullable(*func, &result_type)?;
        if computed {
            cells.push(finished.clone());
        }
        let value = match finished {
            None => None,
            Some(bytes) => Some(
                crate::core::rql::having::HValue::from_stored(&bytes, &result_type, scale)
                    .ok_or_else(|| format!("HAVING could not read a {} aggregate", result_type))?,
            ),
        };
        values.push(value);
    }
    if values.len() != h.aggregates.len() {
        return Err("HAVING aggregates were not all folded".to_string());
    }
    Ok(h.cond.eval(&values, &cells, &compare_values)? == Some(true))
}

/// The fold as it was before `Folder` — a map from key `Vec` to group number,
/// decoded key parts and three accumulator `Vec`s per group — kept only so
/// `fold_bench` can compare the two in one process.
#[cfg(test)]
#[allow(dead_code)]
mod fold_previous {
    use super::*;
    /// Folds scanned rows into grouped result rows.
    ///
    /// The output rows are synthetic: each column's `schema_id` is its position in
    /// the `SELECT` list, since an aggregate has no schema field to point at.
    pub(super) fn fold(plan: &AggregatePlan, rows: &[Row]) -> Result<Vec<Row>, String> {
        fold_with(plan, rows, true)
    }

    /// [`fold`], with the one-byte-key table switchable so the two paths can be
    /// compared against each other.
    fn fold_with(plan: &AggregatePlan, rows: &[Row], byte_table: bool) -> Result<Vec<Row>, String> {
        // One group: (key bytes per grouping column, accumulator per select item,
        // HAVING accumulator, and one accumulator per input of each computed item).
        //
        // Groups live in a `Vec` in first-seen order, which is the emit order, and
        // the map only points into it. The map used to own the groups while a
        // second `Vec` held a copy of every key just to remember that order — two
        // key allocations per group, and a third lookup per group at emit.
        let mut groups: Vec<Group> = Vec::new();
        // ahash rather than SipHash: randomly seeded, so a client choosing key
        // values still cannot aim collisions at it.
        let mut index: ahash::HashMap<Vec<u8>, usize> =
            ahash::HashMap::with_capacity_and_hasher(rows.len().min(1024), Default::default());

        // What a new group starts from, built once and cloned per group rather
        // than re-derived from the plan for every one.
        let template_accs: Vec<Acc> = plan
            .items
            .iter()
            .map(|item| match item {
                SelectItem::Aggregate { func, arg, distinct, call, .. } => Acc::for_call(*func, arg.as_ref(), *distinct, call.as_deref()),
                // A grouping column or a constant needs no accumulator; a
                // placeholder keeps the two vectors index-aligned.
                SelectItem::Column { .. }
                | SelectItem::Literal { .. }
                | SelectItem::Scalar { .. }
                | SelectItem::Computed { .. }
                | SelectItem::RowExpr { .. }
                | SelectItem::Window { .. } => Acc::Count(0),
            })
            .collect();
        // One accumulator per aggregate the HAVING condition reads.
        let template_having: Vec<Acc> = having_template(plan);
        // A computed item folds several aggregates at once, so its accumulators
        // live in their own per-item vector rather than the one-per-item `accs`.
        let template_computed: Vec<Vec<Acc>> = plan
            .items
            .iter()
            .map(|item| match item {
                SelectItem::Computed { inputs, .. } => inputs
                    .iter()
                    .map(|i| Acc::for_call(i.func, i.arg.as_ref(), i.distinct, i.call.as_deref()))
                    .collect(),
                _ => Vec::new(),
            })
            .collect();

        // Every column the per-row loop reads, resolved to a slot of `positions`
        // once rather than searched for per row.
        let mut wanted: SmallVec<[u64; 16]> = SmallVec::new();
        let mut slot_of = |write_order: u64| -> usize {
            match wanted.iter().position(|w| *w == write_order) {
                Some(at) => at,
                None => {
                    wanted.push(write_order);
                    wanted.len() - 1
                }
            }
        };
        /// Where one grouping key's bytes come from.
        enum KeySource<'p> {
            /// Evaluated against the row: no scanned column carries it.
            Computed(&'p ComputedKey),
            /// A scanned column, by its slot in `positions`.
            Column(usize),
        }
        let key_sources: Vec<KeySource> = plan
            .group_by
            .iter()
            .map(|f| {
                match plan
                    .computed_keys
                    .iter()
                    .find(|k| k.write_order == f.write_order)
                {
                    Some(k) => KeySource::Computed(k),
                    None => KeySource::Column(slot_of(f.write_order)),
                }
            })
            .collect();
        // The column an aggregate reads, for the items that read one directly.
        let item_slots: Vec<Option<usize>> = plan
            .items
            .iter()
            .map(|item| match item {
                SelectItem::Aggregate {
                    arg: Some(f),
                    arg_expr: None,
                    ..
                } => Some(slot_of(f.write_order)),
                _ => None,
            })
            .collect();
        // The same for the aggregates the HAVING condition reads.
        let having_slots: Vec<Option<usize>> = plan
            .having
            .as_ref()
            .map(|h| {
                h.aggregates
                    .iter()
                    .map(|item| match item {
                        SelectItem::Aggregate {
                            arg: Some(f),
                            arg_expr: None,
                            ..
                        } => Some(slot_of(f.write_order)),
                        _ => None,
                    })
                    .collect()
            })
            .unwrap_or_default();
        let mut positions = ColumnPositions::new(wanted);

        // A single grouping column one byte wide — `BOOL`, `I8`, `U8` — has at
        // most 257 keys: its 256 values and NULL. Those are found by indexing a
        // table rather than hashing. Each slot holds its group's position in
        // `groups`, which is still filled in first-seen order, so the emit order is
        // the hashed path's. A value that is not one byte (never stored, but not
        // ruled out) takes the hashed path; one-byte values and NULL never do, so a
        // key cannot end up in both.
        let byte_slot = match (key_sources.as_slice(), plan.group_by.first()) {
            ([KeySource::Column(slot)], Some(f))
                if byte_table && matches!(f.db_type, DbType::BOOL | DbType::I8 | DbType::U8) =>
            {
                Some(*slot)
            }
            _ => None,
        };
        let mut byte_groups = [u32::MAX; 257];

        // Reused for every row: a key is only copied when it starts a new group.
        let mut key: Vec<u8> = Vec::new();

        for row in rows {
            positions.sync(row);

            let byte_cell = byte_slot.and_then(|slot| match positions.get(row, slot) {
                None => Some(256),
                Some([b]) => Some(*b as usize),
                Some(_) => None,
            });
            if let Some(cell) = byte_cell {
                if byte_groups[cell] != u32::MAX {
                    let at = byte_groups[cell] as usize;
                    accumulate_row(plan, row, &positions, &item_slots, &having_slots, &mut groups[at]);
                    continue;
                }
            }

            // The grouping key is the concatenation of the key columns' bytes, with
            // lengths mixed in so that ("a","bc") and ("ab","c") stay distinct.
            //
            // NULL is its own group and its own length marker: encoding it as the
            // empty key merged `NULL` with `''`, and — because the emit below types
            // a key by its column — sent a zero-length value under a non-text OID,
            // which a typed client rejects outright rather than reading as NULL.
            key.clear();
            for source in &key_sources {
                match source {
                    // A computed key has no scanned column: its bytes come from
                    // evaluating the expression against the row.
                    KeySource::Computed(k) => {
                        match crate::core::rql::expr::eval(&k.expr, row, &k.schema)? {
                            crate::core::rql::expr::Value::Null => {
                                key.extend_from_slice(&u32::MAX.to_le_bytes())
                            }
                            crate::core::rql::expr::Value::Data { bytes, .. } => {
                                key.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
                                key.extend_from_slice(&bytes);
                            }
                        }
                    }
                    KeySource::Column(slot) => match positions.get(row, *slot) {
                        Some(b) => {
                            key.extend_from_slice(&(b.len() as u32).to_le_bytes());
                            key.extend_from_slice(b);
                        }
                        None => key.extend_from_slice(&u32::MAX.to_le_bytes()),
                    },
                }
            }

            // Looked up by slice first; the key is copied only for a new group.
            // `entry(key.clone())` copied it for every row, found or not.
            let found = if byte_cell.is_some() {
                None
            } else {
                index.get(key.as_slice()).copied()
            };
            let at = match found {
                Some(at) => at,
                None => {
                    let at = groups.len();
                    groups.push((
                        decode_key_parts(&key, key_sources.len()),
                        template_accs.clone(),
                        template_having.clone(),
                        template_computed.clone(),
                    ));
                    match byte_cell {
                        Some(cell) => byte_groups[cell] = at as u32,
                        None => {
                            index.insert(key.clone(), at);
                        }
                    }
                    at
                }
            };
            accumulate_row(plan, row, &positions, &item_slots, &having_slots, &mut groups[at]);
        }

        // A bare aggregate over an empty table still produces one row — `COUNT(*)`
        // of nothing is 0, not "no rows".
        //
        // HAVING still decides whether that one group survives: `SELECT COUNT(*)
        // … WHERE <nothing matches> HAVING COUNT(*) > 0` is no rows. The empty
        // group used to carry no HAVING accumulator at all, which skipped the test
        // and emitted the row.
        if groups.is_empty() && plan.group_by.is_empty() {
            groups.push((Vec::new(), template_accs, template_having, template_computed));
        }

        let mut out: Vec<Row> = Vec::with_capacity(groups.len());
        for (key_parts, accs, having_accs, computed_accs) in groups.iter() {
            if let Some(h) = plan.having.as_ref() {
                if !having_holds(h, having_accs)? {
                    continue;
                }
            }

            let mut columns: crate::core::row::row::RowColumns = SmallVec::new();
            for (i, item) in plan.items.iter().enumerate() {
                let (bytes, ty) = match item {
                    // Found by write_order rather than by position, so a select
                    // list ordered differently from the GROUP BY still echoes
                    // each column its own key.
                    SelectItem::Column { field, .. } => {
                        match plan
                            .group_by
                            .iter()
                            .position(|g| g.write_order == field.write_order)
                            .and_then(|p| key_parts.get(p))
                        {
                            Some(Some(b)) => (b.clone(), field.db_type.clone()),
                            // A NULL key, or a column that is not a grouping key
                            // at all: both go out as NULL rather than as empty
                            // bytes wearing the column's type.
                            _ => (Vec::new(), DbType::NULL),
                        }
                    }
                    SelectItem::Aggregate { func, .. } => aggregate_output(&accs[i], *func, item)?,
                    SelectItem::Literal { bytes, db_type, .. } => (bytes.clone(), db_type.clone()),
                    // Evaluated once per emitted group here, which is the same
                    // per-output-row rule the non-grouped path follows.
                    SelectItem::Scalar { func, db_type, .. } => (func.evaluate(), db_type.clone()),
                    // A row expression in a grouped query is a grouping key —
                    // the parser refuses any other — so its value is the key the
                    // group was built from.
                    SelectItem::RowExpr { db_type, .. } => {
                        match plan
                            .computed_keys
                            .iter()
                            .find(|k| k.item == Some(i))
                            .and_then(|k| {
                                plan.group_by
                                    .iter()
                                    .position(|g| g.write_order == k.write_order)
                            })
                            .and_then(|p| key_parts.get(p))
                        {
                            Some(Some(b)) => (b.clone(), db_type.clone()),
                            _ => (Vec::new(), DbType::NULL),
                        }
                    }
                    // A window reads rows the fold no longer has; reaching it
                    // here means it was routed wrongly.
                    SelectItem::Window { db_type, .. } => (Vec::new(), db_type.clone()),
                    SelectItem::Computed {
                        expr,
                        inputs,
                        ..
                    } => {
                        // The finished aggregates become a one-row table the
                        // expression reads: slot `j` is addressed as write_order
                        // `j`. A NULL result is left out of the row entirely, which
                        // is how `column_value` reports NULL when there is no
                        // `__null_` companion to consult.
                        let mut synth_columns: crate::core::row::row::RowColumns = SmallVec::new();
                        let mut synth_schema: Vec<SchemaField> = Vec::with_capacity(inputs.len());
                        for (j, input) in inputs.iter().enumerate() {
                            let ty = input
                                .func
                                .result_type(input.arg.as_ref().map(|f| &f.db_type));
                            let mut field = match &input.arg {
                                Some(f) => f.clone(),
                                None => SchemaField::new(
                                    String::new(),
                                    ty.clone(),
                                    ty.get_size(),
                                    0,
                                    0,
                                    false,
                                ),
                            };
                            field.name = format!("{}{}", COMPUTED_INPUT_PREFIX, j);
                            field.db_type = ty.clone();
                            field.write_order = j as u64;
                            // The scale the result is *at*, which for `AVG` is not
                            // the argument's: the evaluator lifts by this.
                            if ty == DbType::DECIMAL {
                                field.scale = input.func.synthetic_scale(input.arg.as_ref());
                            }
                            synth_schema.push(field);

                            if let Some(bytes) = computed_accs[i][j].finish_nullable(input.func, &ty)? {
                                synth_columns.push(Column {
                                    schema_id: crate::core::row::row::schema_id_of(j as u64),
                                    data: mb_from(&bytes),
                                    column_type: ty,
                                });
                            }
                        }
                        let synth = Row {
                            position: 0,
                            columns: synth_columns,
                            length: 0,
                        };
                        let value = crate::core::rql::expr::eval_output(expr, &synth, &synth_schema)?;
                        match value {
                            crate::core::rql::expr::Value::Null => (Vec::new(), DbType::NULL),
                            crate::core::rql::expr::Value::Data { bytes, db_type: ty } => (bytes, ty),
                        }
                    }
                };
                columns.push(Column {
                    schema_id: crate::core::row::row::schema_id_of(i as u64),
                    data: mb_from(&bytes),
                    column_type: ty,
                });
            }

            out.push(Row {
                position: 0,
                columns,
                length: 0,
            });
        }

        // Groups are sorted here rather than in the scan: they do not exist until
        // the fold has run.
        //
        // Each key is the position of an output column plus its direction and type.
        // Resolving them once, before the sort, keeps the label lookup out of the
        // comparator.
        sort_output(plan, &mut out);

        if let Some(off) = plan.offset {
            let off = off as usize;
            out = out.into_iter().skip(off).collect();
        }
        if let Some(limit) = plan.limit {
            out.truncate(limit as usize);
        }

        Ok(out)
    }

    /// One group: the key's parts, an accumulator per select item, the `HAVING`
    /// accumulator, and one accumulator per input of each computed item.
    type Group = (Vec<Option<Vec<u8>>>, Vec<Acc>, Vec<Acc>, Vec<Vec<Acc>>);

    /// A fresh accumulator for each aggregate the plan's `HAVING` reads.
    fn having_template(plan: &AggregatePlan) -> Vec<Acc> {
        plan.having
            .as_ref()
            .map(|h| {
                h.aggregates
                    .iter()
                    .map(|item| match item {
                        SelectItem::Aggregate { func, arg, distinct, call, .. } => Acc::for_call(*func, arg.as_ref(), *distinct, call.as_deref()),
                        // The parser records aggregates only; a placeholder keeps
                        // the indices aligned if that ever changes.
                        _ => Acc::Count(0),
                    })
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Folds one row into its group's accumulators.
    fn accumulate_row(
        plan: &AggregatePlan,
        row: &Row,
        positions: &ColumnPositions,
        item_slots: &[Option<usize>],
        having_slots: &[Option<usize>],
        entry: &mut Group,
    ) {
        for (i, item) in plan.items.iter().enumerate() {
            match item {
                SelectItem::Aggregate { .. } => {
                    let _ = accumulate_aggregate(item, item_slots[i], None, row, positions, &mut entry.1[i]);
                }
                SelectItem::Computed { inputs, .. } => {
                    for (j, input) in inputs.iter().enumerate() {
                        let (bytes, ty) = match &input.arg {
                            // `bytes` is `None` for a NULL or an absent column, and `ty`
                            // is `None` only for `COUNT(*)`. Keeping those separate is
                            // what lets `COUNT(col)` skip a NULL without also skipping
                            // the empty string.
                            Some(f) => (column_bytes(row, f.write_order), Some(&f.db_type)),
                            None => (None, None),
                        };
                        entry.3[i][j].accumulate(bytes, ty);
                    }
                }
                _ => {}
            }
        }

        // The aggregates the HAVING condition reads fold exactly as a select-list
        // aggregate does — its FILTER and a computed argument included. The HAVING
        // accumulator used to read only `arg`, so `HAVING COUNT(*) FILTER (WHERE
        // …) >= 2` counted every row.
        if let Some(h) = plan.having.as_ref() {
            for (j, item) in h.aggregates.iter().enumerate() {
                let slot = having_slots.get(j).copied().flatten();
                if let Some(acc) = entry.2.get_mut(j) {
                    let _ = accumulate_aggregate(item, slot, None, row, positions, acc);
                }
            }
        }
    }

}

#[cfg(test)]
mod fold_bench {
    use super::*;

    fn hwm_kb() -> u64 {
        std::fs::read_to_string("/proc/self/status")
            .ok()
            .and_then(|s| {
                s.lines()
                    .find(|l| l.starts_with("VmHWM:"))
                    .and_then(|l| l.split_whitespace().nth(1)?.parse().ok())
            })
            .unwrap_or(0)
    }

    /// `FOLD_BENCH_IMPL=old|new FOLD_BENCH_GROUPS=1000 cargo test --release -p
    /// rasterizeddb_core --lib -- --ignored fold_bench --nocapture`: one
    /// million rows of `(k BIGINT, v BIGINT)`, `SELECT k, SUM(v), COUNT(*),
    /// MAX(v) GROUP BY k`. One implementation per process, so the peak RSS
    /// it adds over the input rows is its own.
    #[test]
    #[ignore]
    fn fold_bench() {
        let groups: i64 = std::env::var("FOLD_BENCH_GROUPS").ok().and_then(|v| v.parse().ok()).unwrap_or(1000);
        let which = std::env::var("FOLD_BENCH_IMPL").unwrap_or_else(|_| "new".into());
        let k = SchemaField::new("k".into(), DbType::I64, 8, 0, 0, false);
        let v = SchemaField::new("v".into(), DbType::I64, 8, 0, 1, false);
        let agg = |func, arg: Option<SchemaField>| SelectItem::Aggregate { distinct: false, call: None,
            func,
            arg,
            label: "a".into(),
            filter: None,
            arg_expr: None,
        };
        let plan = AggregatePlan {
            items: vec![
                SelectItem::Column { field: k.clone(), label: "k".into() },
                agg(AggFunc::Sum, Some(v.clone())),
                agg(AggFunc::Count, None),
                agg(AggFunc::Max, Some(v.clone())),
            ],
            group_by: vec![k.clone()],
            computed_keys: vec![],
            having: None,
            order_by: vec![],
            limit: None,
            offset: None,
        };
        let mut rng = fastrand::Rng::with_seed(1);
        let rows: Vec<Row> = (0..1_000_000i64)
            .map(|i| {
                let mut columns: crate::core::row::row::RowColumns = SmallVec::new();
                columns.push(Column { schema_id: 0, data: mb_from(&rng.i64(0..groups).to_le_bytes()), column_type: DbType::I64 });
                columns.push(Column { schema_id: 1, data: mb_from(&(i % 977).to_le_bytes()), column_type: DbType::I64 });
                Row { position: 0, columns, length: 0 }
            })
            .collect();
        let base = hwm_kb();
        let mut times = Vec::new();
        let mut n = 0;
        for _ in 0..5 {
            let t = std::time::Instant::now();
            let out = if which == "old" {
                fold_previous::fold(&plan, &rows).unwrap()
            } else {
                fold(&plan, &rows).unwrap()
            };
            times.push(t.elapsed().as_secs_f64() * 1000.0);
            n = out.len();
        }
        times.sort_by(|a, b| a.partial_cmp(b).unwrap());
        println!(
            "fold_bench impl={} groups={} out={} min_ms={:.1} median_ms={:.1} added_rss_mb={:.1}",
            which, groups, n, times[0], times[2], (hwm_kb().saturating_sub(base)) as f64 / 1024.0
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Partial folds of a collecting aggregate (one per worker) append, and
    /// the call's order is applied once over the union; partial boolean
    /// folds combine. A fold split across workers merges these.
    ///
    /// Mutation: `merge` dropping the other worker's values.
    /// A collecting aggregate stops at its limit and lets its values go,
    /// rather than holding everything until the built result is too large.
    /// Mutations: `collect_value` never refusing; the merge summing nothing;
    /// `finish` ignoring the marker.
    #[test]
    fn a_collecting_aggregate_refuses_past_its_limit_and_lets_go() {
        let limit = (10, "jsonb_agg");
        let (mut values, mut held) = (Vec::new(), 0usize);
        collect_value(&mut values, &mut held, limit, Vec::new(), Some(b"abcd")).unwrap();
        collect_value(&mut values, &mut held, limit, Vec::new(), Some(b"efgh")).unwrap();
        let e = collect_value(&mut values, &mut held, limit, Vec::new(), Some(b"ijkl")).unwrap_err();
        assert_eq!(e, "total size of jsonb array elements exceeds the maximum of 10 bytes");
        assert!(values.is_empty() && values.capacity() == 0, "the collected values are let go");
        assert_eq!(held, usize::MAX);
        assert!(collect_value(&mut values, &mut held, limit, Vec::new(), None).is_err(), "and it stays refused");
        assert_eq!(crate::pgwire::sqlstate_for(&e), "54000");
        let other = collect_too_large((5, "string_agg"));
        assert_eq!(other, "string_agg result exceeds the maximum of 5 bytes");
        assert_eq!(crate::pgwire::sqlstate_for(&other), "54000");

        // The path that cannot fail (`accumulate`) is answered by `finish`.
        let text = SchemaField::new("s".to_string(), DbType::STRING, 0, 0, 0, false);
        let mut acc = Acc::new(AggFunc::StringAgg, Some(&text));
        if let Acc::Collect { limit, .. } = &mut acc {
            *limit = (6, "string_agg");
        }
        acc.accumulate(Some(b"abc"), None);
        acc.accumulate(Some(b"def"), None);
        assert_eq!(acc.finish_collected(AggFunc::StringAgg).map(|v| v.is_some()), Ok(true));
        acc.accumulate(Some(b"g"), None);
        assert_eq!(acc.finish_collected(AggFunc::StringAgg), Err("string_agg result exceeds the maximum of 6 bytes".to_string()));

        // Two workers' partials that fit alone but not together.
        let partial = || {
            let mut acc = Acc::new(AggFunc::StringAgg, Some(&text));
            if let Acc::Collect { limit, .. } = &mut acc {
                *limit = (6, "string_agg");
            }
            acc.accumulate(Some(b"abcd"), None);
            acc
        };
        let mut merged = partial();
        merged.merge(&partial());
        assert!(merged.finish_collected(AggFunc::StringAgg).is_err(), "8 bytes merged past a limit of 6");
    }

    #[test]
    fn collecting_and_boolean_partials_merge_into_one_answer() {
        let text = SchemaField::new("s".to_string(), DbType::STRING, 0, 0, 0, false);
        let key = |n: i32| vec![Some((n.to_le_bytes().to_vec(), DbType::I32))];
        let partial = |pairs: &[(i32, &str)]| {
            let mut acc = Acc::new(AggFunc::StringAgg, Some(&text));
            if let Acc::Collect { values, order, delimiter, .. } = &mut acc {
                *order = vec![(true, true)];
                *delimiter = Some(",".to_string());
                for (k, v) in pairs {
                    values.push((key(*k), Some(v.as_bytes().to_vec())));
                }
            }
            acc
        };
        let mut a = partial(&[(1, "a"), (4, "d")]);
        let b = partial(&[(3, "c"), (2, "b")]);
        a.merge(&b);
        let out = a.finish_nullable(AggFunc::StringAgg, &DbType::STRING).unwrap().unwrap();
        assert_eq!(String::from_utf8(out).unwrap(), "d,c,b,a");

        let boolean = SchemaField::new("b".to_string(), DbType::BOOL, 1, 0, 0, false);
        let mut x = Acc::new(AggFunc::BoolAnd, Some(&boolean));
        x.accumulate(Some(&[1]), Some(&DbType::BOOL));
        let mut y = Acc::new(AggFunc::BoolAnd, Some(&boolean));
        y.accumulate(Some(&[0]), Some(&DbType::BOOL));
        x.merge(&y);
        assert_eq!(x.finish_nullable(AggFunc::BoolAnd, &DbType::BOOL).unwrap(), Some(vec![0]));
        assert_eq!(x.finish_nullable(AggFunc::BoolOr, &DbType::BOOL).unwrap(), Some(vec![1]));
        let none = Acc::new(AggFunc::BoolOr, Some(&boolean));
        assert_eq!(none.finish_nullable(AggFunc::BoolOr, &DbType::BOOL).unwrap(), None);
    }

    #[test]
    fn gen_random_uuid_differs_every_call() {
        // The property that matters: `INSERT … SELECT gen_random_uuid(), …`
        // puts a distinct id in every row. A value computed once and reused
        // would write the same key into all of them and report success.
        let mut seen = std::collections::HashSet::new();
        for _ in 0..1000 {
            assert!(
                seen.insert(ScalarFunc::GenRandomUuid.evaluate()),
                "gen_random_uuid() repeated a value"
            );
        }
    }

    #[test]
    fn gen_random_uuid_is_a_well_formed_v4() {
        for _ in 0..64 {
            let bytes = ScalarFunc::GenRandomUuid.evaluate();
            assert_eq!(bytes.len(), 16);
            // RFC 4122: version 4 in the high nibble of byte 6, variant 1 in
            // the top bits of byte 8. Without these a client rejects it as a
            // malformed UUID rather than reading sixteen bytes.
            assert_eq!(bytes[6] & 0xf0, 0x40, "version nibble");
            assert_eq!(bytes[8] & 0xc0, 0x80, "variant bits");
        }
    }

    #[test]
    fn now_is_a_plausible_microsecond_timestamp() {
        let bytes = ScalarFunc::Now.evaluate();
        assert_eq!(bytes.len(), 8);
        let micros = i64::from_le_bytes(bytes.try_into().unwrap());
        // Somewhere after 2020 and before 2100 — enough to catch seconds or
        // millis being stored where microseconds are read.
        assert!(micros > 1_577_836_800_000_000, "too small: {}", micros);
        assert!(micros < 4_102_444_800_000_000, "too large: {}", micros);
    }

    #[test]
    fn scalar_names_are_recognised_and_unknown_ones_are_not() {
        assert_eq!(
            ScalarFunc::parse("now").map(|(f, _)| f),
            Some(ScalarFunc::Now)
        );
        assert_eq!(
            ScalarFunc::parse("NOW").map(|(f, _)| f),
            Some(ScalarFunc::Now)
        );
        assert_eq!(
            ScalarFunc::parse("gen_random_uuid").map(|(f, _)| f),
            Some(ScalarFunc::GenRandomUuid)
        );
        // An unknown function must stay an error rather than becoming a silent
        // NULL, which is the trap version of this feature.
        assert!(ScalarFunc::parse("coalesce").is_none());
        assert!(ScalarFunc::parse("definitely_not_a_function").is_none());
    }

    fn field(name: &str, ty: DbType, write_order: u64) -> SchemaField {
        SchemaField::new(
            name.to_string(),
            ty.clone(),
            ty.get_size(),
            0,
            write_order,
            false,
        )
    }

    fn row(values: &[(u64, DbType, Vec<u8>)]) -> Row {
        let mut columns: crate::core::row::row::RowColumns = SmallVec::new();
        for (schema_id, ty, bytes) in values {
            columns.push(Column {
                schema_id: crate::core::row::row::schema_id_of(*schema_id),
                data: mb_from(bytes),
                column_type: ty.clone(),
            });
        }
        Row {
            position: 0,
            columns,
            length: 0,
        }
    }

    fn agg(func: AggFunc, arg: Option<SchemaField>) -> SelectItem {
        SelectItem::Aggregate { distinct: false, call: None,
            func,
            arg,
            label: func.name().to_string(),
            filter: None,
            arg_expr: None,
        }
    }

    fn plan(items: Vec<SelectItem>, group_by: Vec<SchemaField>) -> AggregatePlan {
        AggregatePlan {
            items,
            group_by,
            computed_keys: Vec::new(),
            having: None,
            order_by: Vec::new(),
            limit: None,
            offset: None,
        }
    }

    /// Everything that must keep a plan *off* the count-only fast path.
    ///
    /// Each rejection here is a wrong answer rather than an error if it is
    /// missed, which is why they are pinned one at a time: the fast path counts
    /// matched rows and emits one row, so a plan that reaches it wrongly gets a
    /// plausible number instead of a failure.
    #[test]
    fn only_a_bare_count_takes_the_count_only_path() {
        let f = field("age", DbType::I32, 1);

        // The shapes that may take it.
        assert!(is_row_count_only(&plan(
            vec![agg(AggFunc::Count, None)],
            vec![]
        )));
        assert!(is_row_count_only(&plan(
            vec![agg(AggFunc::Count, None), agg(AggFunc::Count, None)],
            vec![]
        )));

        // `COUNT(col)` skips NULLs, so it has to read the column.
        assert!(!is_row_count_only(&plan(
            vec![agg(AggFunc::Count, Some(f.clone()))],
            vec![]
        )));

        // Not a count at all.
        assert!(!is_row_count_only(&plan(
            vec![agg(AggFunc::Sum, Some(f.clone()))],
            vec![]
        )));

        // A grouped count needs the key's value.
        assert!(!is_row_count_only(&plan(
            vec![agg(AggFunc::Count, None)],
            vec![f.clone()]
        )));

        // One bare count beside anything else is still not count-only: the
        // other item owns an output slot this path cannot fill.
        assert!(!is_row_count_only(&plan(
            vec![
                agg(AggFunc::Count, None),
                agg(AggFunc::Sum, Some(f.clone()))
            ],
            vec![]
        )));

        // An empty plan has no answer to give.
        assert!(!is_row_count_only(&plan(vec![], vec![])));

        // `COUNT(*) FILTER (WHERE …)` carries `arg: None` exactly like a bare
        // `COUNT(*)`, so a guard testing only the function and the argument
        // admits it — and then answers with the *unfiltered* count.
        let filtered = match agg(AggFunc::Count, None) {
            SelectItem::Aggregate {
                func,
                arg,
                label,
                arg_expr,
                ..
            } => SelectItem::Aggregate { distinct: false, call: None,
                func,
                arg,
                label,
                arg_expr,
                // An empty `And` is the cheapest valid condition; only the
                // filter's *presence* is under test here.
                filter: Some(AggregateFilter {
                    condition: crate::core::rql::expr::Cond::And(Vec::new()),
                    schema: Vec::new(),
                }),
            },
            other => other,
        };
        assert!(!is_row_count_only(&plan(vec![filtered], vec![])));

        // `HAVING` decides which groups survive, which needs the values.
        let mut having = plan(vec![agg(AggFunc::Count, None)], vec![]);
        having.having = Some(Having::single(AggFunc::Count, None, HavingOp::Gt, "0").unwrap());
        assert!(!is_row_count_only(&having));

        // `LIMIT 0` must return no rows, and `OFFSET 1` past a one-row result
        // likewise. The fast path returns straight from the executor and never
        // reaches the paging the fold's caller applies, so both have to fall
        // through to the ordinary path. Drivers issue `LIMIT 0` to read column
        // metadata, so this is not an exotic shape.
        let mut limited = plan(vec![agg(AggFunc::Count, None)], vec![]);
        limited.limit = Some(0);
        assert!(!is_row_count_only(&limited));

        let mut limited_one = plan(vec![agg(AggFunc::Count, None)], vec![]);
        limited_one.limit = Some(1);
        assert!(!is_row_count_only(&limited_one));

        let mut offset = plan(vec![agg(AggFunc::Count, None)], vec![]);
        offset.offset = Some(1);
        assert!(!is_row_count_only(&offset));
    }

    /// The fast path's row has to be the one the fold would have produced.
    #[test]
    fn a_counted_plan_matches_what_the_fold_would_emit() {
        let p = plan(
            vec![agg(AggFunc::Count, None), agg(AggFunc::Count, None)],
            vec![],
        );
        let out = row_count_result(&p, 7);

        assert_eq!(out.len(), 1, "a count always answers with exactly one row");
        assert_eq!(out[0].columns.len(), p.items.len());
        for (i, c) in out[0].columns.iter().enumerate() {
            assert_eq!(u64::from(c.schema_id), i as u64, "column {i} carries its item's index");
            assert_eq!(c.column_type, DbType::I64);
            assert_eq!(c.data.into_slice(), &7i64.to_le_bytes());
        }

        // Zero is a row, not the absence of one — `SELECT COUNT(*)` over an
        // empty table answers 0. This is the asymmetry with `GROUP BY`, which
        // yields no rows for no input.
        let zero = row_count_result(&plan(vec![agg(AggFunc::Count, None)], vec![]), 0);
        assert_eq!(zero.len(), 1);
        assert_eq!(zero[0].columns[0].data.into_slice(), &0i64.to_le_bytes());
    }

    /// Builds `COALESCE(MAX(<field>), 0) + 1` the way the parser does.
    fn coalesce_max_plus_one(f: &SchemaField) -> SelectItem {
        use crate::core::rql::expr::{ArithOp, Expr};
        let ty = AggFunc::Max.result_type(Some(&f.db_type));
        let slot = SchemaField::new(
            format!("{}0", COMPUTED_INPUT_PREFIX),
            ty.clone(),
            ty.get_size(),
            0,
            0,
            false,
        );
        SelectItem::Computed {
            expr: Expr::Arith(
                Box::new(Expr::Coalesce(vec![
                    Expr::Column(slot),
                    Expr::Literal {
                        bytes: 0i64.to_le_bytes().to_vec(),
                        db_type: DbType::I64,
                    },
                ])),
                ArithOp::Add,
                Box::new(Expr::Literal {
                    bytes: 1i64.to_le_bytes().to_vec(),
                    db_type: DbType::I64,
                }),
            ),
            inputs: vec![ComputedInput {
                func: AggFunc::Max,
                arg: Some(f.clone()),
                arg_expr: None,
                filter: None,
                call: None,
                distinct: false,
            }],
            db_type: DbType::I64,
            label: "next".to_string(),
        }
    }

    /// `<func>(<arg>) + 1` over one input, built the way the parser builds it.
    fn input_plus_one(input: ComputedInput) -> SelectItem {
        use crate::core::rql::expr::{ArithOp, Expr};
        let ty = input.func.result_type(input.arg.as_ref().map(|f| &f.db_type));
        let slot = SchemaField::new(format!("{}0", COMPUTED_INPUT_PREFIX), ty.clone(), ty.get_size(), 0, 0, false);
        SelectItem::Computed {
            expr: Expr::Arith(
                Box::new(Expr::Column(slot)),
                ArithOp::Add,
                Box::new(Expr::Literal { bytes: 1i64.to_le_bytes().to_vec(), db_type: DbType::I64 }),
            ),
            inputs: vec![input],
            db_type: DbType::I64,
            label: "plus_one".to_string(),
        }
    }

    fn count_input(arg: Option<SchemaField>) -> ComputedInput {
        ComputedInput { func: AggFunc::Count, arg, arg_expr: None, filter: None, call: None, distinct: false }
    }

    /// An expression over bare counts takes the counting scan, and answers
    /// what the fold answers over the same number of rows, byte for byte:
    /// for none, one and several.
    #[test]
    fn a_counted_expression_matches_what_the_fold_would_emit() {
        let p = plan(vec![input_plus_one(count_input(None)), agg(AggFunc::Count, None)], vec![]);
        assert!(is_row_count_only(&p));
        for n in [0usize, 1, 7] {
            let rows: Vec<Row> = (0..n).map(|i| row(&[(0, DbType::I64, (i as i64).to_le_bytes().to_vec())])).collect();
            let folded = fold(&p, &rows).unwrap();
            let counted = counted_rows(&p, n as u64).unwrap();
            assert_eq!(counted.len(), folded.len(), "{n} rows");
            for (c, f) in counted[0].columns.iter().zip(folded[0].columns.iter()) {
                assert_eq!((c.schema_id, &c.column_type, c.data.into_slice()), (f.schema_id, &f.column_type, f.data.into_slice()), "{n} rows");
            }
            assert_eq!(counted[0].columns[0].data.into_slice(), &(n as i64 + 1).to_le_bytes());
        }
        // An input that reads a column, or is not a count, needs the rows.
        let f = field("v", DbType::I64, 0);
        assert!(!is_row_count_only(&plan(vec![input_plus_one(count_input(Some(f.clone())))], vec![])));
        let max = ComputedInput { func: AggFunc::Max, arg: Some(f), arg_expr: None, filter: None, call: None, distinct: false };
        assert!(!is_row_count_only(&plan(vec![input_plus_one(max)], vec![])));
    }

    #[test]
    fn computed_expression_reads_the_finished_aggregate() {
        let f = field("entry_order", DbType::I64, 0);
        let rows = vec![
            row(&[(0, DbType::I64, 3i64.to_le_bytes().to_vec())]),
            row(&[(0, DbType::I64, 7i64.to_le_bytes().to_vec())]),
            row(&[(0, DbType::I64, 5i64.to_le_bytes().to_vec())]),
        ];
        let out = fold(&plan(vec![coalesce_max_plus_one(&f)], vec![]), &rows).unwrap();
        assert_eq!(out.len(), 1);
        // MAX is 7, so the answer is 8 — not 4 (max of the first row) and not
        // 16 (the expression applied per row and then summed).
        assert_eq!(i64_of(&out[0], 0), 8);
    }

    #[test]
    fn computed_expression_runs_once_per_group() {
        let k = field("k", DbType::I64, 0);
        let v = field("v", DbType::I64, 1);
        let rows = vec![
            row(&[
                (0, DbType::I64, 1i64.to_le_bytes().to_vec()),
                (1, DbType::I64, 10i64.to_le_bytes().to_vec()),
            ]),
            row(&[
                (0, DbType::I64, 1i64.to_le_bytes().to_vec()),
                (1, DbType::I64, 40i64.to_le_bytes().to_vec()),
            ]),
            row(&[
                (0, DbType::I64, 2i64.to_le_bytes().to_vec()),
                (1, DbType::I64, 5i64.to_le_bytes().to_vec()),
            ]),
        ];
        let items = vec![
            SelectItem::Column {
                field: k.clone(),
                label: "k".to_string(),
            },
            coalesce_max_plus_one(&v),
        ];
        let out = fold(&plan(items, vec![k]), &rows).unwrap();
        assert_eq!(out.len(), 2);
        let mut got: Vec<(i64, i64)> = out.iter().map(|r| (i64_of(r, 0), i64_of(r, 1))).collect();
        got.sort();
        assert_eq!(got, vec![(1, 41), (2, 6)]);
    }

    #[test]
    fn a_null_maximum_reaches_the_coalesce_instead_of_reading_as_zero() {
        // The trap this guards: `Acc::finish` returns zero bytes for a MAX that
        // saw nothing, which decodes as the number 0. If the computed path used
        // it, COALESCE would never fire and a group of all-NULLs would be
        // indistinguishable from one whose maximum is genuinely 0 — both
        // answering 1 by different routes, one of them by accident.
        let f = field("entry_order", DbType::I64, 0);
        // A row with no column 0 at all is how an absent value arrives.
        let rows = vec![row(&[(1, DbType::I64, 9i64.to_le_bytes().to_vec())])];
        let out = fold(&plan(vec![coalesce_max_plus_one(&f)], vec![]), &rows).unwrap();
        assert_eq!(out.len(), 1);
        assert_eq!(i64_of(&out[0], 0), 1, "COALESCE(NULL, 0) + 1");
    }

    #[test]
    fn division_by_zero_in_a_computed_item_is_an_error_not_a_number() {
        use crate::core::rql::expr::{ArithOp, Expr};
        let f = field("v", DbType::I64, 0);
        let ty = AggFunc::Count.result_type(None);
        let slot = SchemaField::new(
            format!("{}0", COMPUTED_INPUT_PREFIX),
            ty.clone(),
            ty.get_size(),
            0,
            0,
            false,
        );
        let item = SelectItem::Computed {
            expr: Expr::Arith(
                Box::new(Expr::Literal {
                    bytes: 1i64.to_le_bytes().to_vec(),
                    db_type: DbType::I64,
                }),
                ArithOp::Div,
                Box::new(Expr::Column(slot)),
            ),
            inputs: vec![ComputedInput {
                func: AggFunc::Count,
                arg: Some(f),
                arg_expr: None,
                filter: None,
                call: None,
                distinct: false,
            }],
            db_type: DbType::I64,
            label: "x".to_string(),
        };
        // No rows -> COUNT is 0 -> 1/0. It must fail, not emit something.
        let err = fold(&plan(vec![item], vec![]), &[]).unwrap_err();
        assert!(err.contains("division by zero"), "unexpected: {}", err);
    }

    fn i64_of(row: &Row, idx: usize) -> i64 {
        let b = row.columns[idx].data.into_slice();
        let mut a = [0u8; 8];
        a.copy_from_slice(b);
        i64::from_le_bytes(a)
    }

    /// A `DECIMAL` output cell rendered at `scale` — or at the scale the cell
    /// carries itself (an `AVG`) — trailing zeros trimmed.
    fn dec_at(row: &Row, idx: usize, scale: u32) -> String {
        let b = row.columns[idx].data.into_slice();
        let (v, own) = value_codec::split_decimal_cell(b).expect("a decimal cell");
        let text = value_codec::format_decimal_scaled(v, own.unwrap_or(scale));
        if text.contains('.') {
            text.trim_end_matches('0').trim_end_matches('.').to_string()
        } else {
            text
        }
    }

    fn dec_of(row: &Row, idx: usize) -> String {
        let b = row.columns[idx].data.into_slice();
        match value_codec::split_decimal_cell(b).expect("a decimal cell") {
            (v, Some(own)) => value_codec::format_decimal_scaled(v, own),
            (v, None) => value_codec::format_decimal(v),
        }
    }

    #[test]
    fn count_star_counts_every_row() {
        let rows: Vec<Row> = (0..3)
            .map(|i| row(&[(0, DbType::I64, (i as i64).to_le_bytes().to_vec())]))
            .collect();
        let out = fold(&plan(vec![agg(AggFunc::Count, None)], vec![]), &rows).unwrap();
        assert_eq!(out.len(), 1);
        assert_eq!(i64_of(&out[0], 0), 3);
    }

    /// `COUNT(*)` over nothing is 0, not "no rows" — a caller asking how many
    /// rows matched must get an answer.
    #[test]
    fn count_star_over_no_rows_is_zero_not_empty() {
        let out = fold(&plan(vec![agg(AggFunc::Count, None)], vec![]), &[]).unwrap();
        assert_eq!(out.len(), 1);
        assert_eq!(i64_of(&out[0], 0), 0);
    }

    /// "Without a value" means NULL or absent — not the empty string, which is
    /// a value `COUNT` has to count. The fixture used to say NULL by writing
    /// empty bytes under the column's own type, which is exactly the
    /// conflation that made `GROUP BY` merge `NULL` with `''`; a NULL now
    /// carries `DbType::NULL`, so the two cases can be stated separately.
    #[test]
    fn count_of_a_column_skips_rows_without_a_value() {
        let f = field("c", DbType::STRING, 0);
        let rows = vec![
            row(&[(0, DbType::STRING, b"a".to_vec())]),
            row(&[(0, DbType::NULL, Vec::new())]),
            // No column at all — the scan did not return one for this row.
            row(&[]),
            row(&[(0, DbType::STRING, b"b".to_vec())]),
        ];
        let out = fold(
            &plan(vec![agg(AggFunc::Count, Some(f.clone()))], vec![]),
            &rows,
        )
        .unwrap();
        assert_eq!(i64_of(&out[0], 0), 2);

        // The empty string is a value. Counting it as absent reported a column
        // of empty strings as entirely unpopulated.
        let empties = vec![
            row(&[(0, DbType::STRING, Vec::new())]),
            row(&[(0, DbType::STRING, b"a".to_vec())]),
        ];
        let out = fold(&plan(vec![agg(AggFunc::Count, Some(f))], vec![]), &empties).unwrap();
        assert_eq!(i64_of(&out[0], 0), 2);
    }

    #[test]
    fn sum_and_avg_over_integers() {
        let f = field("n", DbType::I64, 0);
        let rows: Vec<Row> = [10i64, 20, 30]
            .iter()
            .map(|v| row(&[(0, DbType::I64, v.to_le_bytes().to_vec())]))
            .collect();

        let out = fold(
            &plan(vec![agg(AggFunc::Sum, Some(f.clone()))], vec![]),
            &rows,
        )
        .unwrap();
        // `sum(int8)` is a numeric at scale 0.
        assert_eq!(dec_at(&out[0], 0, 0), "60");

        let out = fold(&plan(vec![agg(AggFunc::Avg, Some(f))], vec![]), &rows).unwrap();
        assert_eq!(dec_at(&out[0], 0, AVG_SCALE), "20");
    }

    fn sum_of(ty: DbType, values: &[Vec<u8>]) -> Result<Vec<Row>, String> {
        let f = field("n", ty.clone(), 0);
        let rows: Vec<Row> = values
            .iter()
            .map(|v| row(&[(0, ty.clone(), v.clone())]))
            .collect();
        fold(&plan(vec![agg(AggFunc::Sum, Some(f))], vec![]), &rows)
    }

    /// `SUM` over a `BIGINT` (or `U64`) is a `numeric`, as in PostgreSQL: a
    /// total past `i64` is exact, never wrapped and no longer an error. The
    /// total used to be cut with `as i64`, so `i64::MAX + 1` came back as
    /// `i64::MIN` and the statement reported success; then it was refused as
    /// `bigint out of range`.
    #[test]
    fn an_integer_sum_past_bigint_is_an_exact_numeric() {
        let exact = |out: &[Row]| -> i128 {
            assert_eq!(out[0].columns[0].column_type, DbType::DECIMAL);
            let mut a = [0u8; 16];
            a.copy_from_slice(out[0].columns[0].data.into_slice());
            i128::from_le_bytes(a)
        };
        let out = sum_of(DbType::I64, &[i64::MAX.to_le_bytes().to_vec(), 1i64.to_le_bytes().to_vec()]).unwrap();
        assert_eq!(exact(&out), i64::MAX as i128 + 1);
        let out = sum_of(DbType::U64, &[u64::MAX.to_le_bytes().to_vec(), 1u64.to_le_bytes().to_vec()]).unwrap();
        assert_eq!(exact(&out), u64::MAX as i128 + 1);
        let out = sum_of(DbType::I64, &[i64::MIN.to_le_bytes().to_vec(), (-1i64).to_le_bytes().to_vec()]).unwrap();
        assert_eq!(exact(&out), i64::MIN as i128 - 1);

        // `sum(int4)` and `sum(int2)` stay `bigint`, as in PostgreSQL — and a
        // bigint total past i64 is still refused.
        assert_eq!(AggFunc::Sum.result_type(Some(&DbType::I32)), DbType::I64);
        assert_eq!(AggFunc::Sum.result_type(Some(&DbType::I16)), DbType::I64);
        let out = sum_of(
            DbType::I32,
            &[i32::MAX.to_le_bytes().to_vec(), i32::MAX.to_le_bytes().to_vec()],
        )
        .unwrap();
        assert_eq!(i64_of(&out[0], 0), 2 * i32::MAX as i64);
    }

    /// A 128-bit sum keeps its width: an `I128` total past `i64` used to lose
    /// its high half, and a `U128` above `i128::MAX` was read as negative.
    #[test]
    fn a_128_bit_sum_is_exact_or_an_error() {
        let big = (i64::MAX as i128) * 4;
        let out = sum_of(
            DbType::I128,
            &[big.to_le_bytes().to_vec(), big.to_le_bytes().to_vec()],
        )
        .unwrap();
        let mut a = [0u8; 16];
        a.copy_from_slice(out[0].columns[0].data.into_slice());
        assert_eq!(i128::from_le_bytes(a), big * 2);

        assert!(
            sum_of(
                DbType::I128,
                &[i128::MAX.to_le_bytes().to_vec(), 1i128.to_le_bytes().to_vec()],
            )
            .is_err(),
            "I128 past its range"
        );
        let huge = (i128::MAX as u128) + 5;
        assert!(
            sum_of(DbType::U128, &[huge.to_le_bytes().to_vec()]).is_err(),
            "a U128 above i128::MAX must not be summed as a negative number"
        );
        let out = sum_of(
            DbType::U128,
            &vec![(u64::MAX as u128).to_le_bytes().to_vec(); 3],
        )
        .unwrap();
        a.copy_from_slice(out[0].columns[0].data.into_slice());
        assert_eq!(u128::from_le_bytes(a), 3 * u64::MAX as u128);
    }

    /// `MAX` over `U128` orders the values as unsigned: above `i128::MAX` they
    /// used to decode as negative and lose to every small value.
    #[test]
    fn max_over_u128_orders_unsigned() {
        let f = field("n", DbType::U128, 0);
        let huge = u128::MAX - 1;
        let rows: Vec<Row> = [7u128, huge, 3]
            .iter()
            .map(|v| row(&[(0, DbType::U128, v.to_le_bytes().to_vec())]))
            .collect();
        let out = fold(
            &plan(vec![agg(AggFunc::Max, Some(f.clone())), agg(AggFunc::Min, Some(f))], vec![]),
            &rows,
        )
        .unwrap();
        let mut a = [0u8; 16];
        a.copy_from_slice(out[0].columns[0].data.into_slice());
        assert_eq!(u128::from_le_bytes(a), huge);
        a.copy_from_slice(out[0].columns[1].data.into_slice());
        assert_eq!(u128::from_le_bytes(a), 3);
    }

    /// `AVG` over integers cannot overflow silently either: the lift to the
    /// decimal scale used `saturating_mul`, so a large enough total averaged to
    /// a clamped number. An average that large is now printed at scale 0 —
    /// sixteen significant digits need no fraction past 10¹⁶, which is
    /// PostgreSQL's choice too — and is exact; a total past `i128` is an error.
    #[test]
    fn avg_over_huge_integers_is_an_error_not_a_clamped_number() {
        let f = field("n", DbType::I128, 0);
        let rows: Vec<Row> = [i128::MAX / 2, i128::MAX / 2]
            .iter()
            .map(|v| row(&[(0, DbType::I128, v.to_le_bytes().to_vec())]))
            .collect();
        let out = fold(&plan(vec![agg(AggFunc::Avg, Some(f.clone()))], vec![]), &rows).unwrap();
        assert_eq!(dec_of(&out[0], 0), (i128::MAX / 2).to_string());
        let rows: Vec<Row> = [i128::MAX, 1]
            .iter()
            .map(|v| row(&[(0, DbType::I128, v.to_le_bytes().to_vec())]))
            .collect();
        let got = fold(&plan(vec![agg(AggFunc::Avg, Some(f))], vec![]), &rows);
        assert!(got.is_err(), "got {:?}", got.map(|r| dec_of(&r[0], 0)));
    }

    /// `AVG` over a `NUMERIC(p, s)` column divides at the engine scale, not at
    /// `s`: `AVG(1.00, 2.00, 2.00)` was `1.66` at scale 2. PostgreSQL says
    /// `1.6666666666666667`, its sixteen places rounded as it rounds a
    /// quotient — and so does this, now.
    #[test]
    fn avg_over_a_scaled_decimal_divides_at_the_engine_scale() {
        let mut f = field("amount", DbType::DECIMAL, 0);
        f.scale = Some(2);
        let rows: Vec<Row> = [100i128, 200, 200]
            .iter()
            .map(|v| row(&[(0, DbType::DECIMAL, v.to_le_bytes().to_vec())]))
            .collect();
        let out = fold(&plan(vec![agg(AggFunc::Avg, Some(f.clone()))], vec![]), &rows).unwrap();
        // PostgreSQL's sixteen places, carried by the value itself.
        assert_eq!(AggFunc::Avg.decimal_output_scale(Some(&f)), AVG_SCALE);
        let cell = |out: &[Row]| {
            value_codec::split_decimal_cell(out[0].columns[0].data.into_slice()).unwrap()
        };
        assert_eq!(cell(&out), (16_666_666_666_666_667, Some(16)));

        // A column wider than sixteen places keeps its own.
        f.scale = Some(18);
        assert_eq!(AggFunc::Avg.decimal_output_scale(Some(&f)), 18);
        let unit = 1_000_000_000_000_000_000i128;
        let rows: Vec<Row> = [unit, 2 * unit, 2 * unit]
            .iter()
            .map(|v| row(&[(0, DbType::DECIMAL, v.to_le_bytes().to_vec())]))
            .collect();
        let out = fold(&plan(vec![agg(AggFunc::Avg, Some(f.clone()))], vec![]), &rows).unwrap();
        assert_eq!(cell(&out), (1_666_666_666_666_666_667, Some(18)));
        let mut a = [0u8; 16];

        // An integer average past what `total * 10^16` holds still divides:
        // i64::MAX and 1 average to 2^62 exactly.
        let n = field("n", DbType::I64, 0);
        let rows: Vec<Row> = [i64::MAX, 1]
            .iter()
            .map(|v| row(&[(0, DbType::I64, v.to_le_bytes().to_vec())]))
            .collect();
        // PostgreSQL prints it at scale 0: nineteen digits are already more
        // than sixteen significant ones.
        let out = fold(&plan(vec![agg(AggFunc::Avg, Some(n.clone()))], vec![]), &rows).unwrap();
        assert_eq!(cell(&out), (1i128 << 62, Some(0)));
        // And `sum(int8)` is a numeric at scale 0, exact past i64.
        let out = fold(&plan(vec![agg(AggFunc::Sum, Some(n.clone()))], vec![]), &rows).unwrap();
        assert_eq!(out[0].columns[0].column_type, DbType::DECIMAL);
        assert_eq!(AggFunc::Sum.decimal_output_scale(Some(&n)), 0);
        a.copy_from_slice(out[0].columns[0].data.into_slice());
        assert_eq!(i128::from_le_bytes(a), i64::MAX as i128 + 1);

        // SUM keeps the column's scale; it never divides.
        f.scale = Some(2);
        assert_eq!(AggFunc::Sum.decimal_output_scale(Some(&f)), 2);
    }

    /// An average over integers rounds as PostgreSQL rounds a numeric
    /// quotient — half away from zero — rather than truncating.
    #[test]
    fn avg_over_integers_rounds_half_away_from_zero() {
        let f = field("n", DbType::I32, 0);
        for (values, want) in [
            (vec![1i32, 2, 2], "1.6666666666666667"),
            (vec![-1, -2, -2], "-1.6666666666666667"),
            (vec![1, 2], "1.5"),
            // Below 1, twenty places (`select_div_scale`), as PostgreSQL prints.
            (vec![0, 0, 1], "0.33333333333333333333"),
        ] {
            let rows: Vec<Row> = values
                .iter()
                .map(|v| row(&[(0, DbType::I32, v.to_le_bytes().to_vec())]))
                .collect();
            let out = fold(&plan(vec![agg(AggFunc::Avg, Some(f.clone()))], vec![]), &rows).unwrap();
            assert_eq!(dec_at(&out[0], 0, AVG_SCALE), want, "{:?}", values);
        }
    }

    /// `HAVING SUM(price) > 100` over a `NUMERIC(10,2)` column: the literal
    /// must meet the total at the column's scale. Coerced at the engine
    /// default it was ten million times too large and dropped every group.
    #[test]
    fn having_compares_a_decimal_aggregate_at_its_own_scale() {
        let mut f = field("price", DbType::DECIMAL, 0);
        f.scale = Some(2);
        let rows: Vec<Row> = [15000i128, 2000]
            .iter()
            .map(|v| row(&[(0, DbType::DECIMAL, v.to_le_bytes().to_vec())]))
            .collect();
        for (func, lit, keep) in [
            (AggFunc::Sum, "100", true),
            (AggFunc::Sum, "170", false),
            (AggFunc::Avg, "84.99", true),
            (AggFunc::Avg, "85", false),
            (AggFunc::Max, "149.99", true),
        ] {
            let mut p = plan(vec![agg(AggFunc::Count, None)], vec![]);
            p.having = Some(Having::single(func, Some(f.clone()), HavingOp::Gt, lit).unwrap());
            let out = fold(&p, &rows).unwrap();
            assert_eq!(out.len() == 1, keep, "{:?} > {}", func, lit);
        }
    }

    /// Averaging money must not fall back to floating point.
    #[test]
    fn avg_over_decimal_stays_exact() {
        let f = field("amount", DbType::DECIMAL, 0);
        let rows: Vec<Row> = ["1.00", "2.00"]
            .iter()
            .map(|s| {
                let v = value_codec::parse_decimal(s).unwrap();
                row(&[(0, DbType::DECIMAL, v.to_le_bytes().to_vec())])
            })
            .collect();
        let out = fold(&plan(vec![agg(AggFunc::Avg, Some(f))], vec![]), &rows).unwrap();
        assert_eq!(dec_at(&out[0], 0, AVG_SCALE), "1.5");
    }

    #[test]
    fn sum_over_decimal_keeps_its_scale() {
        let f = field("amount", DbType::DECIMAL, 0);
        let rows: Vec<Row> = ["100.00", "250.50", "80.00"]
            .iter()
            .map(|s| {
                let v = value_codec::parse_decimal(s).unwrap();
                row(&[(0, DbType::DECIMAL, v.to_le_bytes().to_vec())])
            })
            .collect();
        let out = fold(&plan(vec![agg(AggFunc::Sum, Some(f))], vec![]), &rows).unwrap();
        assert_eq!(dec_of(&out[0], 0), "430.5");
    }

    #[test]
    fn min_and_max_return_the_arguments_own_type() {
        let f = field("n", DbType::I64, 0);
        let rows: Vec<Row> = [5i64, -3, 42]
            .iter()
            .map(|v| row(&[(0, DbType::I64, v.to_le_bytes().to_vec())]))
            .collect();

        let out = fold(
            &plan(
                vec![
                    agg(AggFunc::Min, Some(f.clone())),
                    agg(AggFunc::Max, Some(f)),
                ],
                vec![],
            ),
            &rows,
        )
        .unwrap();
        assert_eq!(
            i64_of(&out[0], 0),
            -3,
            "MIN must compare numerically, not bytewise"
        );
        assert_eq!(i64_of(&out[0], 1), 42);
    }

    #[test]
    fn group_by_splits_rows_by_key() {
        let status = field("status", DbType::STRING, 0);
        let rows = vec![
            row(&[(0, DbType::STRING, b"paid".to_vec())]),
            row(&[(0, DbType::STRING, b"open".to_vec())]),
            row(&[(0, DbType::STRING, b"paid".to_vec())]),
        ];
        let items = vec![
            SelectItem::Column {
                field: status.clone(),
                label: "status".to_string(),
            },
            agg(AggFunc::Count, None),
        ];
        let mut p = plan(items, vec![status]);
        p.order_by = vec![("status".to_string(), false, None)];

        let out = fold(&p, &rows).unwrap();
        assert_eq!(out.len(), 2);
        assert_eq!(out[0].columns[0].data.into_slice(), b"open");
        assert_eq!(i64_of(&out[0], 1), 1);
        assert_eq!(out[1].columns[0].data.into_slice(), b"paid");
        assert_eq!(i64_of(&out[1], 1), 2);
    }

    /// Keys are length-prefixed so two different groupings cannot collide by
    /// concatenating to the same bytes.
    #[test]
    fn composite_group_keys_do_not_collide() {
        let a = field("a", DbType::STRING, 0);
        let b = field("b", DbType::STRING, 1);
        let rows = vec![
            row(&[
                (0, DbType::STRING, b"a".to_vec()),
                (1, DbType::STRING, b"bc".to_vec()),
            ]),
            row(&[
                (0, DbType::STRING, b"ab".to_vec()),
                (1, DbType::STRING, b"c".to_vec()),
            ]),
        ];
        let items = vec![
            SelectItem::Column {
                field: a.clone(),
                label: "a".to_string(),
            },
            SelectItem::Column {
                field: b.clone(),
                label: "b".to_string(),
            },
            agg(AggFunc::Count, None),
        ];
        let out = fold(&plan(items, vec![a, b]), &rows).unwrap();
        assert_eq!(
            out.len(),
            2,
            "\"a\"+\"bc\" and \"ab\"+\"c\" are different groups"
        );
    }

    #[test]
    fn having_drops_groups_that_fail_the_test() {
        let status = field("status", DbType::STRING, 0);
        let rows = vec![
            row(&[(0, DbType::STRING, b"paid".to_vec())]),
            row(&[(0, DbType::STRING, b"open".to_vec())]),
            row(&[(0, DbType::STRING, b"paid".to_vec())]),
        ];
        let items = vec![
            SelectItem::Column {
                field: status.clone(),
                label: "status".to_string(),
            },
            agg(AggFunc::Count, None),
        ];
        let mut p = plan(items, vec![status]);
        p.having = Some(Having::single(AggFunc::Count, None, HavingOp::Gt, "1").unwrap());

        let out = fold(&p, &rows).unwrap();
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].columns[0].data.into_slice(), b"paid");
    }

    #[test]
    fn output_can_be_ordered_by_an_aggregate_and_paged() {
        let status = field("status", DbType::STRING, 0);
        let rows = vec![
            row(&[(0, DbType::STRING, b"a".to_vec())]),
            row(&[(0, DbType::STRING, b"b".to_vec())]),
            row(&[(0, DbType::STRING, b"b".to_vec())]),
            row(&[(0, DbType::STRING, b"c".to_vec())]),
            row(&[(0, DbType::STRING, b"c".to_vec())]),
            row(&[(0, DbType::STRING, b"c".to_vec())]),
        ];
        let items = vec![
            SelectItem::Column {
                field: status.clone(),
                label: "status".to_string(),
            },
            agg(AggFunc::Count, None),
        ];
        let mut p = plan(items, vec![status]);
        p.order_by = vec![("count".to_string(), true, None)];
        p.limit = Some(2);

        let out = fold(&p, &rows).unwrap();
        assert_eq!(out.len(), 2);
        assert_eq!(i64_of(&out[0], 1), 3);
        assert_eq!(i64_of(&out[1], 1), 2);
    }

    #[test]
    fn a_computed_key_groups_by_the_evaluated_value_and_echoes_it() {
        use crate::core::rql::expr::{ArithOp, Expr};
        // `SELECT x + 100 AS bucket, COUNT(*) … GROUP BY bucket`: the key is
        // not a stored column, so the fold has to evaluate it per row.
        let x = field("x", DbType::I64, 0);
        let expr = Expr::Arith(
            Box::new(Expr::Column(x.clone())),
            ArithOp::Add,
            Box::new(Expr::Literal {
                bytes: 100i64.to_le_bytes().to_vec(),
                db_type: DbType::I64,
            }),
        );
        let bucket = field("bucket", DbType::I64, 100);
        let p = AggregatePlan {
            items: vec![
                SelectItem::RowExpr {
                    expr: expr.clone(),
                    db_type: DbType::I64,
                    label: "bucket".to_string(),
                },
                agg(AggFunc::Count, None),
            ],
            group_by: vec![bucket.clone()],
            computed_keys: vec![ComputedKey {
                write_order: bucket.write_order,
                wide: crate::core::rql::expr::output_is_wide(&expr),
                expr,
                schema: vec![x],
                item: Some(0),
            }],
            having: None,
            order_by: Vec::new(),
            limit: None,
            offset: None,
        };
        let rows = vec![
            row(&[(0, DbType::I64, 1i64.to_le_bytes().to_vec())]),
            row(&[(0, DbType::I64, 1i64.to_le_bytes().to_vec())]),
            row(&[(0, DbType::I64, 2i64.to_le_bytes().to_vec())]),
        ];
        let out = fold(&p, &rows).unwrap();
        assert_eq!(out.len(), 2, "two buckets");
        let mut got: Vec<(i64, i64)> = out.iter().map(|r| (i64_of(r, 0), i64_of(r, 1))).collect();
        got.sort();
        // The echoed value is the *evaluated* key — 101/102, not the stored
        // 1/2 — which is what proves the expression ran rather than the
        // column being read through.
        assert_eq!(got, vec![(101, 2), (102, 1)]);
    }

    #[test]
    fn a_select_list_ordered_differently_from_the_group_by_still_matches() {
        // `SELECT b, a, COUNT(*) … GROUP BY a, b`: each column must echo its
        // own key. The emit used to hand keys out in sequence, which swapped
        // them whenever the two lists disagreed on order.
        let a = field("a", DbType::I64, 0);
        let b = field("b", DbType::I64, 1);
        let rows = vec![row(&[
            (0, DbType::I64, 1i64.to_le_bytes().to_vec()),
            (1, DbType::I64, 2i64.to_le_bytes().to_vec()),
        ])];
        let items = vec![
            SelectItem::Column {
                field: b.clone(),
                label: "b".to_string(),
            },
            SelectItem::Column {
                field: a.clone(),
                label: "a".to_string(),
            },
            agg(AggFunc::Count, None),
        ];
        let out = fold(&plan(items, vec![a, b]), &rows).unwrap();
        assert_eq!(out.len(), 1);
        assert_eq!(i64_of(&out[0], 0), 2, "b's slot carries b's value");
        assert_eq!(i64_of(&out[0], 1), 1, "a's slot carries a's value");
    }

    #[test]
    fn result_types_follow_postgres_where_it_matters() {
        assert_eq!(AggFunc::Count.result_type(None), DbType::I64);
        assert_eq!(
            AggFunc::Count.result_type(Some(&DbType::STRING)),
            DbType::I64
        );
        assert_eq!(
            AggFunc::Sum.result_type(Some(&DbType::DECIMAL)),
            DbType::DECIMAL
        );
        assert_eq!(AggFunc::Sum.result_type(Some(&DbType::I32)), DbType::I64);
        assert_eq!(AggFunc::Sum.result_type(Some(&DbType::F32)), DbType::F32);
        assert_eq!(AggFunc::Sum.result_type(Some(&DbType::I64)), DbType::DECIMAL);
        assert_eq!(AggFunc::Sum.result_type(Some(&DbType::U32)), DbType::DECIMAL);
        assert_eq!(AggFunc::Sum.result_type(Some(&DbType::U16)), DbType::I64);
        assert_eq!(
            AggFunc::Avg.result_type(Some(&DbType::I64)),
            DbType::DECIMAL
        );
        assert_eq!(
            AggFunc::Min.result_type(Some(&DbType::STRING)),
            DbType::STRING
        );
    }
}

/// The fold as it was before the allocation and hashing rework, kept verbatim
/// as a test-only reference so the rewrite can be checked against it over
/// generated inputs. Do not "fix" this copy: its value is that it is the old
/// behaviour.
#[cfg(test)]
mod fold_reference {
    use super::*;

    pub(super) fn fold_reference(plan: &AggregatePlan, rows: &[Row]) -> Result<Vec<Row>, String> {
        // Group key -> (key bytes per grouping column, accumulator per select item,
        // HAVING accumulator, and one accumulator per input of each computed item).
        let mut order: Vec<Vec<u8>> = Vec::new();
        let mut groups: std::collections::HashMap<
            Vec<u8>,
            (Vec<Option<Vec<u8>>>, Vec<Acc>, Option<Vec<Acc>>, Vec<Vec<Acc>>),
        > = std::collections::HashMap::new();

        for row in rows {
            // The grouping key is the concatenation of the key columns' bytes, with
            // lengths mixed in so that ("a","bc") and ("ab","c") stay distinct.
            let mut key = Vec::new();
            let mut key_parts = Vec::with_capacity(plan.group_by.len());
            for f in &plan.group_by {
                // A computed key has no scanned column: its bytes come from
                // evaluating the expression against the row. NULL becomes the
                // empty key, matching how an absent column groups below.
                let bytes: Option<Vec<u8>> = match plan
                    .computed_keys
                    .iter()
                    .find(|k| k.write_order == f.write_order)
                {
                    Some(k) => match crate::core::rql::expr::eval(&k.expr, row, &k.schema)? {
                        crate::core::rql::expr::Value::Null => None,
                        crate::core::rql::expr::Value::Data { bytes, .. } => Some(bytes),
                    },
                    None => column_bytes(row, f.write_order).map(|b| b.to_vec()),
                };
                // NULL is its own group and its own length marker: encoding it as
                // the empty key merged `NULL` with `''`, and — because the emit
                // below types a key by its column — sent a zero-length value under
                // a non-text OID, which a typed client rejects outright rather
                // than reading as NULL.
                match &bytes {
                    Some(b) => {
                        key.extend_from_slice(&(b.len() as u32).to_le_bytes());
                        key.extend_from_slice(b);
                    }
                    None => key.extend_from_slice(&u32::MAX.to_le_bytes()),
                }
                key_parts.push(bytes);
            }

            let entry = groups.entry(key.clone()).or_insert_with(|| {
                order.push(key.clone());
                let accs = plan
                    .items
                    .iter()
                    .map(|item| match item {
                        SelectItem::Aggregate { func, arg, distinct, call, .. } => Acc::for_call(*func, arg.as_ref(), *distinct, call.as_deref()),
                        // A grouping column or a constant needs no accumulator; a
                        // placeholder keeps the two vectors index-aligned.
                        SelectItem::Column { .. }
                        | SelectItem::Literal { .. }
                        | SelectItem::Scalar { .. }
                        | SelectItem::Computed { .. }
                        | SelectItem::RowExpr { .. }
                        | SelectItem::Window { .. } => Acc::Count(0),
                    })
                    .collect();
                // Adapted to the HAVING shape that replaced one accumulator
                // with one per aggregate; read as the old code read its one.
                let having_acc = plan.having.as_ref().map(|_| having_template(plan));
                // A computed item folds several aggregates at once, so its
                // accumulators live in their own per-item vector rather than the
                // one-per-item `accs`.
                let computed = plan
                    .items
                    .iter()
                    .map(|item| match item {
                        SelectItem::Computed { inputs, .. } => inputs
                            .iter()
                            .map(|i| Acc::for_call(i.func, i.arg.as_ref(), i.distinct, i.call.as_deref()))
                            .collect(),
                        _ => Vec::new(),
                    })
                    .collect();
                (key_parts.clone(), accs, having_acc, computed)
            });

            for (i, item) in plan.items.iter().enumerate() {
                match item {
                    SelectItem::Aggregate {
                        arg,
                        filter,
                        arg_expr,
                        ..
                    } => {
                        // A row the filter rejects is not counted by *this*
                        // aggregate, while still counting for every other item of
                        // the same statement.
                        if let Some(filter) = filter {
                            let keep = crate::core::rql::expr::eval_cond(
                                &filter.condition,
                                row,
                                &filter.schema,
                            )?;
                            if !keep {
                                continue;
                            }
                        }
                        let computed;
                        let (bytes, ty) = match (arg, arg_expr) {
                            // Computed per row. A NULL result accumulates as an
                            // absent value, which is what makes `SUM` skip it
                            // rather than adding a zero.
                            (Some(f), Some(argument)) => {
                                // A failed evaluation fails the statement, as
                                // the fold's does.
                                computed =
                                    Some(crate::core::rql::expr::eval_aggregate_argument(&argument.expr, row, &argument.schema)?)
                                        // Coerced to the type this argument was *declared*
                                        // as, which is what the accumulator reads the bytes
                                        // by. `column_order + 1` evaluates to four bytes
                                        // while its static type is eight, and accumulating
                                        // the narrow value under the wide type summed to
                                        // **zero** — a wrong number, not an error.
                                        .and_then(|value| {
                                            if value.db_type() == Some(&f.db_type) {
                                                Some(value)
                                            } else {
                                                crate::core::rql::expr::cast(value, &f.db_type).ok()
                                            }
                                        })
                                        .and_then(|value| match value {
                                            crate::core::rql::expr::Value::Data { bytes, .. } => {
                                                Some(bytes)
                                            }
                                            crate::core::rql::expr::Value::Null => None,
                                        });
                                (computed.as_deref(), Some(&f.db_type))
                            }
                            // `bytes` is `None` for a NULL or an absent column, and `ty`
                            // is `None` only for `COUNT(*)`. Keeping those separate is
                            // what lets `COUNT(col)` skip a NULL without also skipping
                            // the empty string.
                            (Some(f), None) => (column_bytes(row, f.write_order), Some(&f.db_type)),
                            _ => (None, None),
                        };
                        entry.1[i].accumulate(bytes, ty);
                    }
                    SelectItem::Computed { inputs, .. } => {
                        for (j, input) in inputs.iter().enumerate() {
                            let (bytes, ty) = match &input.arg {
                                // `bytes` is `None` for a NULL or an absent column, and `ty`
                                // is `None` only for `COUNT(*)`. Keeping those separate is
                                // what lets `COUNT(col)` skip a NULL without also skipping
                                // the empty string.
                                Some(f) => (column_bytes(row, f.write_order), Some(&f.db_type)),
                                None => (None, None),
                            };
                            entry.3[i][j].accumulate(bytes, ty);
                        }
                    }
                    _ => {}
                }
            }

            if let (Some(h), Some(having_accs)) = (plan.having.as_ref(), entry.2.as_mut()) {
                for (item, acc) in h.aggregates.iter().zip(having_accs.iter_mut()) {
                    let SelectItem::Aggregate { arg, .. } = item else { continue };
                    let (bytes, ty) = match arg {
                        // `bytes` is `None` for a NULL or an absent column, and `ty`
                        // is `None` only for `COUNT(*)`. Keeping those separate is
                        // what lets `COUNT(col)` skip a NULL without also skipping
                        // the empty string.
                        Some(f) => (column_bytes(row, f.write_order), Some(&f.db_type)),
                        None => (None, None),
                    };
                    acc.accumulate(bytes, ty);
                }
            }
        }

        // A bare aggregate over an empty table still produces one row — `COUNT(*)`
        // of nothing is 0, not "no rows".
        if groups.is_empty() && plan.group_by.is_empty() {
            let accs: Vec<Acc> = plan
                .items
                .iter()
                .map(|item| match item {
                    SelectItem::Aggregate { func, arg, distinct, call, .. } => Acc::for_call(*func, arg.as_ref(), *distinct, call.as_deref()),
                    SelectItem::Column { .. }
                    | SelectItem::Literal { .. }
                    | SelectItem::Scalar { .. }
                    | SelectItem::Computed { .. }
                    | SelectItem::RowExpr { .. }
                    | SelectItem::Window { .. } => Acc::Count(0),
                })
                .collect();
            let computed: Vec<Vec<Acc>> = plan
                .items
                .iter()
                .map(|item| match item {
                    SelectItem::Computed { inputs, .. } => inputs
                        .iter()
                        .map(|i| Acc::for_call(i.func, i.arg.as_ref(), i.distinct, i.call.as_deref()))
                        .collect(),
                    _ => Vec::new(),
                })
                .collect();
            let key = Vec::new();
            order.push(key.clone());
            groups.insert(key, (Vec::new(), accs, None, computed));
        }

        let mut out: Vec<Row> = Vec::with_capacity(order.len());
        for key in &order {
            let Some((key_parts, accs, having_acc, computed_accs)) = groups.get(key) else {
                continue;
            };

            if let (Some(h), Some(accs)) = (plan.having.as_ref(), having_acc.as_ref()) {
                if !having_holds(h, accs)? {
                    continue;
                }
            }

            let mut columns: crate::core::row::row::RowColumns = SmallVec::new();
            for (i, item) in plan.items.iter().enumerate() {
                let (bytes, ty) = match item {
                    // Found by write_order rather than by position, so a select
                    // list ordered differently from the GROUP BY still echoes
                    // each column its own key.
                    SelectItem::Column { field, .. } => {
                        match plan
                            .group_by
                            .iter()
                            .position(|g| g.write_order == field.write_order)
                            .and_then(|p| key_parts.get(p))
                        {
                            Some(Some(b)) => (b.clone(), field.db_type.clone()),
                            // A NULL key, or a column that is not a grouping key
                            // at all: both go out as NULL rather than as empty
                            // bytes wearing the column's type.
                            _ => (Vec::new(), DbType::NULL),
                        }
                    }
                    SelectItem::Aggregate { func, .. } => aggregate_output(&accs[i], *func, item)?,
                    SelectItem::Literal { bytes, db_type, .. } => (bytes.clone(), db_type.clone()),
                    // Evaluated once per emitted group here, which is the same
                    // per-output-row rule the non-grouped path follows.
                    SelectItem::Scalar { func, db_type, .. } => (func.evaluate(), db_type.clone()),
                    // A row expression in a grouped query is a grouping key —
                    // the parser refuses any other — so its value is the key the
                    // group was built from.
                    SelectItem::RowExpr { db_type, .. } => {
                        match plan
                            .computed_keys
                            .iter()
                            .find(|k| k.item == Some(i))
                            .and_then(|k| {
                                plan.group_by
                                    .iter()
                                    .position(|g| g.write_order == k.write_order)
                            })
                            .and_then(|p| key_parts.get(p))
                        {
                            Some(Some(b)) => (b.clone(), db_type.clone()),
                            _ => (Vec::new(), DbType::NULL),
                        }
                    }
                    // A window reads rows the fold no longer has; reaching it
                    // here means it was routed wrongly.
                    SelectItem::Window { db_type, .. } => (Vec::new(), db_type.clone()),
                    SelectItem::Computed {
                        expr,
                        inputs,
                        ..
                    } => {
                        // The finished aggregates become a one-row table the
                        // expression reads: slot `j` is addressed as write_order
                        // `j`. A NULL result is left out of the row entirely, which
                        // is how `column_value` reports NULL when there is no
                        // `__null_` companion to consult.
                        let mut synth_columns: crate::core::row::row::RowColumns = SmallVec::new();
                        let mut synth_schema: Vec<SchemaField> = Vec::with_capacity(inputs.len());
                        for (j, input) in inputs.iter().enumerate() {
                            let ty = input
                                .func
                                .result_type(input.arg.as_ref().map(|f| &f.db_type));
                            let mut field = match &input.arg {
                                Some(f) => f.clone(),
                                None => SchemaField::new(
                                    String::new(),
                                    ty.clone(),
                                    ty.get_size(),
                                    0,
                                    0,
                                    false,
                                ),
                            };
                            field.name = format!("{}{}", COMPUTED_INPUT_PREFIX, j);
                            field.db_type = ty.clone();
                            field.write_order = j as u64;
                            synth_schema.push(field);

                            if let Some(bytes) = computed_accs[i][j].finish_nullable(input.func, &ty)? {
                                synth_columns.push(Column {
                                    schema_id: crate::core::row::row::schema_id_of(j as u64),
                                    data: mb_from(&bytes),
                                    column_type: ty,
                                });
                            }
                        }
                        let synth = Row {
                            position: 0,
                            columns: synth_columns,
                            length: 0,
                        };
                        let value = crate::core::rql::expr::eval_output(expr, &synth, &synth_schema)?;
                        match value {
                            crate::core::rql::expr::Value::Null => (Vec::new(), DbType::NULL),
                            crate::core::rql::expr::Value::Data { bytes, db_type: ty } => (bytes, ty),
                        }
                    }
                };
                columns.push(Column {
                    schema_id: crate::core::row::row::schema_id_of(i as u64),
                    data: mb_from(&bytes),
                    column_type: ty,
                });
            }

            out.push(Row {
                position: 0,
                columns,
                length: 0,
            });
        }

        // Groups are sorted here rather than in the scan: they do not exist until
        // the fold has run.
        //
        // Each key is the position of an output column plus its direction and type.
        // Resolving them once, before the sort, keeps the label lookup out of the
        // comparator.
        // Shared with `fold` since the NULL-ordering fix: the sort and the
        // aggregate's NULL output changed meaning on purpose, and this copy
        // exists to pin the *grouping and accumulation* rewrite.
        sort_output(plan, &mut out);

        if let Some(off) = plan.offset {
            let off = off as usize;
            out = out.into_iter().skip(off).collect();
        }
        if let Some(limit) = plan.limit {
            out.truncate(limit as usize);
        }

        Ok(out)
    }
}

/// The rewritten [`fold`] checked against [`fold_reference::fold_reference`]
/// over generated inputs, plus an `#[ignore]`d timing harness.
#[cfg(test)]
mod fold_equivalence {
    use super::*;

    fn field(name: &str, ty: DbType, write_order: u64) -> SchemaField {
        SchemaField::new(
            name.to_string(),
            ty.clone(),
            ty.get_size(),
            0,
            write_order,
            false,
        )
    }

    fn schema() -> Vec<SchemaField> {
        vec![
            field("k1", DbType::STRING, 0),
            field("k2", DbType::I64, 1),
            field("v", DbType::I64, 2),
            field("f", DbType::F64, 3),
            field("s", DbType::STRING, 4),
            field("d", DbType::DECIMAL, 5),
            // One byte wide: grouped through the direct-indexed table.
            field("u", DbType::U8, 6),
            field("b", DbType::BOOL, 7),
            field("i8", DbType::I8, 8),
        ]
    }

    /// A cell: `None` = absent from the row, `Some(None)` = NULL-typed,
    /// `Some(Some(bytes))` = a value.
    type Cell = Option<Option<Vec<u8>>>;

    fn gen_row(rng: &mut fastrand::Rng, groups: u64) -> Vec<(u64, DbType, Cell)> {
        let texts: [&str; 7] = ["", "a", "ab", "b", "Ünïcødé", "🦀", "a\u{0}b"];
        let pick_null = |rng: &mut fastrand::Rng| rng.u8(..) < 25;
        let mut cells = Vec::new();
        let k1: Cell = if rng.u8(..) < 6 {
            None
        } else if pick_null(rng) {
            Some(None)
        } else {
            Some(Some(texts[rng.usize(..texts.len())].as_bytes().to_vec()))
        };
        cells.push((0, DbType::STRING, k1));
        let k2: Cell = if pick_null(rng) {
            Some(None)
        } else {
            let v = match rng.u8(..4) {
                0 => i64::MIN,
                1 => i64::MAX,
                _ => rng.i64(-(groups as i64)..=(groups as i64)),
            };
            Some(Some(v.to_le_bytes().to_vec()))
        };
        cells.push((1, DbType::I64, k2));
        let v: Cell = if pick_null(rng) {
            Some(None)
        } else {
            Some(Some(rng.i64(-1000..1000).to_le_bytes().to_vec()))
        };
        cells.push((2, DbType::I64, v));
        let f: Cell = if pick_null(rng) {
            Some(None)
        } else {
            Some(Some((rng.f64() * 200.0 - 100.0).to_le_bytes().to_vec()))
        };
        cells.push((3, DbType::F64, f));
        let s: Cell = if pick_null(rng) {
            Some(None)
        } else {
            Some(Some(texts[rng.usize(..texts.len())].as_bytes().to_vec()))
        };
        cells.push((4, DbType::STRING, s));
        let d: Cell = if pick_null(rng) {
            Some(None)
        } else {
            Some(Some((rng.i64(-5000..5000) as i128 * 1_000_000).to_le_bytes().to_vec()))
        };
        cells.push((5, DbType::DECIMAL, d));
        // A one-byte key: absent, NULL, a value — and, rarely, bytes of
        // another width, which must take the hashed path and still group
        // apart from every one-byte value.
        for (wo, ty) in [(6u64, DbType::U8), (7, DbType::BOOL), (8, DbType::I8)] {
            let cell: Cell = match rng.u8(..100) {
                0..=3 => None,
                4..=14 => Some(None),
                15 => Some(Some(vec![1, 0])),
                16 => Some(Some(Vec::new())),
                _ => Some(Some(vec![[0u8, 1, 2, 7, 127, 128, 255][rng.usize(..7)]])),
            };
            cells.push((wo, ty, cell));
        }
        cells
    }

    fn build(cells: &[(u64, DbType, Cell)], shuffle: Option<&mut fastrand::Rng>) -> Row {
        let mut columns: crate::core::row::row::RowColumns = SmallVec::new();
        for (wo, ty, cell) in cells {
            match cell {
                None => {}
                Some(None) => columns.push(Column {
                    schema_id: crate::core::row::row::schema_id_of(*wo),
                    data: mb_from(&[]),
                    column_type: DbType::NULL,
                }),
                Some(Some(b)) => columns.push(Column {
                    schema_id: crate::core::row::row::schema_id_of(*wo),
                    data: mb_from(b),
                    column_type: ty.clone(),
                }),
            }
        }
        if let Some(rng) = shuffle {
            let mut v: Vec<Column> = columns.into_iter().collect();
            rng.shuffle(&mut v);
            columns = v.into_iter().collect();
        }
        Row {
            position: 0,
            columns,
            length: 0,
        }
    }

    fn agg(func: AggFunc, arg: Option<SchemaField>, label: &str) -> SelectItem {
        SelectItem::Aggregate { distinct: false, call: None,
            func,
            arg,
            label: label.to_string(),
            filter: None,
            arg_expr: None,
        }
    }

    fn render(rows: &[Row]) -> Vec<Vec<(u64, u8, Vec<u8>)>> {
        rows.iter()
            .map(|r| {
                r.columns
                    .iter()
                    .map(|c| {
                        (
                            u64::from(c.schema_id),
                            c.column_type.to_byte(),
                            c.data.into_slice().to_vec(),
                        )
                    })
                    .collect()
            })
            .collect()
    }

    fn plans() -> Vec<AggregatePlan> {
        let s = schema();
        let k1 = s[0].clone();
        let k2 = s[1].clone();
        let v = s[2].clone();
        let f = s[3].clone();
        let st = s[4].clone();
        let d = s[5].clone();
        let all_aggs = |items: &mut Vec<SelectItem>| {
            items.push(agg(AggFunc::Count, None, "n"));
            items.push(agg(AggFunc::Count, Some(v.clone()), "nv"));
            items.push(agg(AggFunc::Count, Some(k1.clone()), "nk1"));
            items.push(agg(AggFunc::Sum, Some(v.clone()), "sv"));
            items.push(agg(AggFunc::Avg, Some(v.clone()), "av"));
            items.push(agg(AggFunc::Min, Some(v.clone()), "minv"));
            items.push(agg(AggFunc::Max, Some(v.clone()), "maxv"));
            items.push(agg(AggFunc::Min, Some(st.clone()), "mins"));
            items.push(agg(AggFunc::Max, Some(st.clone()), "maxs"));
            items.push(agg(AggFunc::Sum, Some(f.clone()), "sf"));
            items.push(agg(AggFunc::Max, Some(f.clone()), "maxf"));
            items.push(agg(AggFunc::Avg, Some(d.clone()), "ad"));
            items.push(agg(AggFunc::Sum, Some(d.clone()), "sd"));
        };
        let mut out = Vec::new();

        // A single one-byte key — the direct-indexed table — echoed, with
        // HAVING, ordering and paging, for each of the three widths' types.
        for (at, label) in [(6usize, "u"), (7, "b"), (8, "i8")] {
            let key = s[at].clone();
            let mut items = vec![SelectItem::Column {
                field: key.clone(),
                label: label.into(),
            }];
            all_aggs(&mut items);
            out.push(AggregatePlan {
                items: items.clone(),
                group_by: vec![key.clone()],
                computed_keys: vec![],
                having: None,
                order_by: vec![],
                limit: None,
                offset: None,
            });
            out.push(AggregatePlan {
                items,
                group_by: vec![key.clone()],
                computed_keys: vec![],
                having: Some(Having::single(AggFunc::Count, None, HavingOp::Gt, "1").unwrap()),
                order_by: vec![(label.into(), true, None)],
                limit: Some(5),
                offset: Some(1),
            });
        }
        // A one-byte key beside another: hashed, as before.
        let mut items = vec![SelectItem::Column {
            field: s[6].clone(),
            label: "u".into(),
        }];
        all_aggs(&mut items);
        out.push(AggregatePlan {
            items,
            group_by: vec![s[6].clone(), k1.clone()],
            computed_keys: vec![],
            having: None,
            order_by: vec![],
            limit: None,
            offset: None,
        });

        // No GROUP BY at all.
        let mut items = Vec::new();
        all_aggs(&mut items);
        out.push(AggregatePlan {
            items,
            group_by: vec![],
            computed_keys: vec![],
            having: None,
            order_by: vec![],
            limit: None,
            offset: None,
        });

        // One text key, echoed, with a literal.
        let mut items = vec![
            SelectItem::Column {
                field: k1.clone(),
                label: "k1".into(),
            },
            SelectItem::Literal {
                bytes: 7i64.to_le_bytes().to_vec(),
                db_type: DbType::I64,
                label: "seven".into(),
            },
        ];
        all_aggs(&mut items);
        out.push(AggregatePlan {
            items,
            group_by: vec![k1.clone()],
            computed_keys: vec![],
            having: None,
            order_by: vec![("k1".into(), false, None), ("n".into(), true, None)],
            limit: None,
            offset: None,
        });

        // Two keys, select list in the other order, HAVING, paging.
        let mut items = vec![
            SelectItem::Column {
                field: k2.clone(),
                label: "k2".into(),
            },
            SelectItem::Column {
                field: k1.clone(),
                label: "k1".into(),
            },
        ];
        all_aggs(&mut items);
        out.push(AggregatePlan {
            items: items.clone(),
            group_by: vec![k1.clone(), k2.clone()],
            computed_keys: vec![],
            having: Some(Having::single(AggFunc::Count, None, HavingOp::Gt, "1").unwrap()),
            order_by: vec![("sv".into(), true, Some(false))],
            limit: Some(17),
            offset: Some(3),
        });

        // A key not echoed, HAVING on a column aggregate.
        let mut items = Vec::new();
        all_aggs(&mut items);
        out.push(AggregatePlan {
            items,
            group_by: vec![k2.clone()],
            computed_keys: vec![],
            having: Some(Having::single(AggFunc::Max, Some(v.clone()), HavingOp::Ge, "0").unwrap()),
            order_by: vec![],
            limit: None,
            offset: None,
        });

        // A FILTER, and a computed key echoed by a RowExpr.
        let sch = schema();
        let cond = crate::core::rql::expr::parse_cond("v > 0", &sch).expect("cond");
        let key_expr = crate::core::rql::expr::parse("k2 + 1", &sch).expect("expr");
        let synthetic = field("__key", DbType::I64, 1000);
        let mut items = vec![
            SelectItem::RowExpr {
                expr: key_expr.clone(),
                db_type: DbType::I64,
                label: "k2p1".into(),
            },
            SelectItem::Aggregate { distinct: false, call: None,
                func: AggFunc::Sum,
                arg: Some(v.clone()),
                label: "pos".into(),
                filter: Some(AggregateFilter {
                    condition: cond,
                    schema: sch.clone(),
                }),
                arg_expr: None,
            },
        ];
        all_aggs(&mut items);
        out.push(AggregatePlan {
            items,
            group_by: vec![synthetic, k1.clone()],
            computed_keys: vec![ComputedKey {
                write_order: 1000,
                wide: crate::core::rql::expr::output_is_wide(&key_expr),
                expr: key_expr,
                schema: sch,
                item: Some(0),
            }],
            having: None,
            order_by: vec![("k2p1".into(), false, Some(true))],
            limit: None,
            offset: None,
        });
        out
    }

    /// `finish_into` — serialized as it goes, paged without a `Vec<Row>` when
    /// there is no ORDER BY — writes exactly the rows `finish` returns.
    #[test]
    fn serialized_finish_matches_finish() {
        let mut rng = fastrand::Rng::with_seed(0xf1a1);
        let mut plans = plans();
        // Paging without ORDER BY, the shape `finish_into` pages itself.
        let mut paged = plans[3].clone();
        paged.order_by.clear();
        paged.limit = Some(4);
        paged.offset = Some(2);
        plans.push(paged.clone());
        paged.having = Some(Having::single(AggFunc::Count, None, HavingOp::Gt, "1").unwrap());
        plans.push(paged);
        for round in 0..30 {
            let n = [0usize, 1, 50, 300][round % 4];
            let rows: Vec<Row> = (0..n).map(|_| build(&gen_row(&mut rng, [3u64, 50][round % 2]), None)).collect();
            for (pi, plan) in plans.iter().enumerate() {
                let mut a = Folder::new(plan);
                let mut b = Folder::new(plan);
                // A computed key can overflow (`k2 + 1` at i64::MAX): that
                // row fails both folds alike and leaves nothing to compare.
                let pushed: Result<(), String> =
                    rows.iter().try_for_each(|row| a.push(row).and_then(|()| b.push(row)));
                if pushed.is_err() {
                    continue;
                }
                let want = a.finish().map(|rows| {
                    let mut bytes = Vec::new();
                    for row in rows {
                        row.extend_serialized(&mut bytes);
                    }
                    bytes
                });
                let mut got = Vec::new();
                let got = b.finish_into(&mut got).map(|()| got);
                assert_eq!(got, want, "round {} plan {}", round, pi);
            }
        }
    }

    /// Folders over disjoint chunks of the input, merged, emit what one folder
    /// over all of it emits: the same groups in the same (first-seen) order,
    /// the same bytes — floats up to the rounding that re-associating a sum
    /// allows.
    #[test]
    fn merged_partial_folds_match_one_fold() {
        let mut rng = fastrand::Rng::with_seed(0x3e46e);
        let plans = plans();
        let close = |a: &[Vec<(u64, u8, Vec<u8>)>], b: &[Vec<(u64, u8, Vec<u8>)>]| -> bool {
            a.len() == b.len()
                && a.iter().zip(b).all(|(ra, rb)| {
                    ra.len() == rb.len()
                        && ra.iter().zip(rb).all(|(ca, cb)| {
                            if ca == cb {
                                return true;
                            }
                            let f64_tag = DbType::F64.to_byte();
                            if ca.1 != f64_tag || cb.1 != f64_tag || ca.2.len() != 8 || cb.2.len() != 8 {
                                return false;
                            }
                            let x = f64::from_le_bytes(ca.2[..].try_into().unwrap());
                            let y = f64::from_le_bytes(cb.2[..].try_into().unwrap());
                            (x - y).abs() <= 1e-9 * x.abs().max(y.abs()).max(1.0)
                        })
                })
        };
        for round in 0..40 {
            let n = match round % 5 {
                0 => 0,
                1 => 1,
                _ => rng.usize(2..400),
            };
            let groups = [1u64, 3, 50, 1000][round % 4];
            let rows: Vec<Row> = (0..n).map(|_| build(&gen_row(&mut rng, groups), None)).collect();
            let cuts = {
                let mut c = vec![rng.usize(0..=n), rng.usize(0..=n)];
                c.sort();
                c
            };
            for (pi, plan) in plans.iter().enumerate() {
                let one = fold(plan, &rows);
                let mut parts = [
                    Folder::new(plan),
                    Folder::new(plan),
                    Folder::new(plan),
                ];
                let mut failed = None;
                for (i, row) in rows.iter().enumerate() {
                    let part = if i < cuts[0] { 0 } else if i < cuts[1] { 1 } else { 2 };
                    if let Err(e) = parts[part].push(row) {
                        failed = Some(e);
                        break;
                    }
                }
                let [mut first, second, third] = parts;
                let merged = match failed {
                    Some(e) => Err(e),
                    None => {
                        first.merge(second);
                        first.merge(third);
                        first.finish()
                    }
                };
                match (one, merged) {
                    (Ok(a), Ok(b)) => assert!(
                        close(&render(&a), &render(&b)),
                        "round {} plan {}: merged fold differs\n{:?}\n{:?}",
                        round,
                        pi,
                        render(&a),
                        render(&b)
                    ),
                    (Err(a), Err(b)) => assert_eq!(a, b, "round {} plan {}", round, pi),
                    (a, b) => panic!("round {} plan {}: one {:?} merged {:?}", round, pi, a.is_ok(), b.is_ok()),
                }
            }
        }
    }

    /// The rewrite must emit exactly what the old fold emitted: same rows,
    /// same order, same bytes and types — over NULL vs '' keys, absent
    /// columns, non-ASCII text, extreme integers, shuffled column layouts,
    /// empty input, and every accumulator kind.
    #[test]
    fn rewritten_fold_matches_the_reference_on_generated_inputs() {
        let mut rng = fastrand::Rng::with_seed(0x5eed_f01d);
        let plans = plans();
        for round in 0..60 {
            let n = match round % 6 {
                0 => 0,
                1 => 1,
                _ => rng.usize(2..400),
            };
            let groups = [1u64, 3, 50, 1000][round % 4];
            // Every few rounds the column order differs row to row, which is
            // what the per-plan position cache must survive.
            let shuffle = round % 3 == 2;
            let rows: Vec<Row> = (0..n)
                .map(|_| {
                    let cells = gen_row(&mut rng, groups);
                    if shuffle && rng.bool() {
                        let mut r2 = fastrand::Rng::with_seed(rng.u64(..));
                        build(&cells, Some(&mut r2))
                    } else {
                        build(&cells, None)
                    }
                })
                .collect();
            for (pi, plan) in plans.iter().enumerate() {
                let want = fold_reference::fold_reference(plan, &rows);
                let got = fold(plan, &rows);
                // The one-byte table against the hashed path it stands in for.
                match (fold_with(plan, &rows, false), &got) {
                    (Ok(h), Ok(g)) => assert_eq!(render(g), render(&h), "round {} plan {}: byte table", round, pi),
                    (Err(h), Err(g)) => assert_eq!(g, &h),
                    (h, g) => panic!("round {} plan {}: hashed {:?} vs table {:?}", round, pi, h.is_ok(), g.is_ok()),
                }
                match (want, got) {
                    (Ok(w), Ok(g)) => assert_eq!(
                        render(&g),
                        render(&w),
                        "round {} plan {} ({} rows)",
                        round,
                        pi,
                        n
                    ),
                    (Err(w), Err(g)) => assert_eq!(g, w),
                    (w, g) => panic!(
                        "round {} plan {}: reference {:?} vs rewrite {:?}",
                        round,
                        pi,
                        w.map(|r| r.len()),
                        g.map(|r| r.len())
                    ),
                }
            }
        }
    }

    fn peak_rss_kb() -> u64 {
        std::fs::read_to_string("/proc/self/status")
            .ok()
            .and_then(|s| {
                s.lines()
                    .find(|l| l.starts_with("VmHWM:"))
                    .and_then(|l| l.split_whitespace().nth(1)?.parse().ok())
            })
            .unwrap_or(0)
    }

    /// `cargo test --release -p rasterizeddb_core --lib -- --ignored
    /// byte_key_bench --nocapture`. 1M rows grouped by a nullable `U8` and by
    /// a `BOOL`: the direct-indexed table against hashing, interleaved.
    #[test]
    #[ignore]
    fn byte_key_bench() {
        let s = schema();
        let v = s[2].clone();
        for (at, label, values) in [(6usize, "u8", 256usize), (7, "bool", 2)] {
            let key = s[at].clone();
            let ty = key.db_type.clone();
            let plan = AggregatePlan {
                items: vec![
                    SelectItem::Column {
                        field: key.clone(),
                        label: "k".into(),
                    },
                    agg(AggFunc::Count, None, "n"),
                    agg(AggFunc::Sum, Some(v.clone()), "sv"),
                ],
                group_by: vec![key],
                computed_keys: vec![],
                having: None,
                order_by: vec![],
                limit: None,
                offset: None,
            };
            let mut rng = fastrand::Rng::with_seed(values as u64);
            let rows: Vec<Row> = (0..1_000_000u64)
                .map(|i| {
                    let k: Cell = if rng.u8(..20) == 0 {
                        Some(None)
                    } else {
                        Some(Some(vec![rng.usize(..values) as u8]))
                    };
                    build(
                        &[
                            (at as u64, ty.clone(), k),
                            (2, DbType::I64, Some(Some((i as i64).to_le_bytes().to_vec()))),
                        ],
                        None,
                    )
                })
                .collect();
            for round in 0..5 {
                let t = std::time::Instant::now();
                let a = fold_with(&plan, &rows, false).unwrap();
                let hashed = t.elapsed().as_secs_f64() * 1000.0;
                let t = std::time::Instant::now();
                let b = fold_with(&plan, &rows, true).unwrap();
                let table = t.elapsed().as_secs_f64() * 1000.0;
                assert_eq!(render(&a), render(&b));
                println!(
                    "byte_key_bench {label} round {round}: hashed {hashed:.1}ms, table {table:.1}ms ({:.2}x), {} groups",
                    hashed / table,
                    b.len()
                );
            }
        }
    }

    /// `cargo test --release -p rasterizeddb_core --lib -- --ignored
    /// fold_bench --nocapture`. 1M rows of (key i64, v i64, s text), grouped
    /// into ~1k and ~100k groups: key echo, COUNT(*), SUM(v), MAX(v), MIN(s).
    #[test]
    #[ignore]
    fn fold_bench() {
        let s = schema();
        let k2 = s[1].clone();
        let v = s[2].clone();
        let st = s[4].clone();
        let plan = AggregatePlan {
            items: vec![
                SelectItem::Column {
                    field: k2.clone(),
                    label: "k".into(),
                },
                agg(AggFunc::Count, None, "n"),
                agg(AggFunc::Sum, Some(v.clone()), "sv"),
                agg(AggFunc::Max, Some(v.clone()), "mv"),
                agg(AggFunc::Min, Some(st.clone()), "ms"),
            ],
            group_by: vec![k2],
            computed_keys: vec![],
            having: None,
            order_by: vec![],
            limit: None,
            offset: None,
        };
        let which = std::env::var("FOLD_BENCH_GROUPS").ok();
        for groups in [1_000u64, 100_000] {
            if which.as_deref().is_some_and(|w| w != groups.to_string()) {
                continue;
            }
            let mut rng = fastrand::Rng::with_seed(groups);
            let rows: Vec<Row> = (0..1_000_000u64)
                .map(|i| {
                    let key = (rng.u64(..) % groups) as i64;
                    let cells: Vec<(u64, DbType, Cell)> = vec![
                        (1, DbType::I64, Some(Some(key.to_le_bytes().to_vec()))),
                        (2, DbType::I64, Some(Some((i as i64).to_le_bytes().to_vec()))),
                        (
                            4,
                            DbType::STRING,
                            Some(Some(format!("name-{}", i % 977).into_bytes())),
                        ),
                    ];
                    build(&cells, None)
                })
                .collect();
            let base = peak_rss_kb();
            let mut times = Vec::new();
            let mut groups_out = 0;
            for _ in 0..5 {
                let t = std::time::Instant::now();
                let out = fold(&plan, &rows).unwrap();
                times.push(t.elapsed().as_secs_f64() * 1000.0);
                groups_out = out.len();
            }
            times.sort_by(|a, b| a.partial_cmp(b).unwrap());
            println!(
                "fold_bench groups={} out={} min={:.1}ms median={:.1}ms peak_rss_delta={}MB",
                groups,
                groups_out,
                times[0],
                times[2],
                (peak_rss_kb().saturating_sub(base)) / 1024
            );
        }
    }

    /// A document key groups by value: `{"a":1}`, `{"a":1.0}` and `{"a":1e0}`
    /// are one group, and `[1]` and `[1.0]` another, while NULL stays a group
    /// of its own. A group shows its first row's document as written, not the
    /// key it was grouped by. Folded whole, and folded in parts and merged,
    /// the same groups come out in the same order showing the same documents.
    #[test]
    fn document_keys_group_by_value_whole_and_merged() {
        let doc_field = field("doc", DbType::JSONB, 0);
        let plan = AggregatePlan {
            items: vec![
                SelectItem::Column {
                    field: doc_field.clone(),
                    label: "doc".into(),
                },
                agg(AggFunc::Count, None, "n"),
            ],
            group_by: vec![doc_field],
            computed_keys: vec![],
            having: None,
            order_by: vec![],
            limit: None,
            offset: None,
        };
        let doc = |t: &str| crate::core::jsonb::encode_text(t).unwrap();
        let cells: Vec<Cell> = vec![
            Some(Some(doc(r#"{"a":1.0}"#))),
            Some(Some(doc("[1]"))),
            Some(None),
            Some(Some(doc(r#"{"a":1}"#))),
            Some(Some(doc("[1.0]"))),
            Some(Some(doc(r#"{"a":1e0}"#))),
            Some(None),
        ];
        let rows: Vec<Row> = cells
            .into_iter()
            .map(|cell| build(&[(0, DbType::JSONB, cell)], None))
            .collect();
        let shown = |out: &[Row]| -> Vec<(Vec<u8>, i64)> {
            out.iter()
                .map(|r| {
                    let n = r.columns[1].data.into_slice().try_into().unwrap();
                    (r.columns[0].data.into_slice().to_vec(), i64::from_le_bytes(n))
                })
                .collect()
        };
        let want = vec![(doc(r#"{"a":1.0}"#), 3), (doc("[1]"), 2), (Vec::new(), 2)];
        assert_eq!(shown(&fold(&plan, &rows).unwrap()), want);
        for cut in 0..=rows.len() {
            let (mut first, mut second) = (Folder::new(&plan), Folder::new(&plan));
            for (i, row) in rows.iter().enumerate() {
                let part = if i < cut { &mut first } else { &mut second };
                part.push(row).unwrap();
            }
            first.merge(second);
            assert_eq!(shown(&first.finish().unwrap()), want, "cut at {cut}");
        }
    }
}

#[cfg(test)]
mod uuidv7_tests {
    use super::*;

    fn now_ms() -> i64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64
    }

    #[test]
    fn version_and_variant_bits() {
        for _ in 0..1000 {
            let u = uuid_v7();
            assert_eq!(u[6] >> 4, 7, "version nibble");
            assert_eq!(u[8] & 0xc0, 0x80, "RFC 9562 variant");
            assert_eq!(uuid_extract_version(&u), Some(7));
        }
        let (f, t) = ScalarFunc::parse("uuidv7").unwrap();
        assert!(matches!(f, ScalarFunc::UuidV7));
        assert_eq!(t, DbType::UUID);
        assert_eq!(f.evaluate().len(), 16);
        assert!(matches!(ScalarFunc::parse("UUIDv4"), Some((ScalarFunc::GenRandomUuid, _))));
    }

    #[test]
    fn strictly_increasing_within_a_thread() {
        let mut prev = uuid_v7();
        for _ in 0..100_000 {
            let next = uuid_v7();
            assert!(next > prev, "{:02x?} after {:02x?}", next, prev);
            prev = next;
        }
    }

    /// Every value from every thread is distinct and, within each thread,
    /// increasing; and the 74 time-ordered bits never repeat across threads,
    /// since the clock is one process-wide atomic.
    #[test]
    fn monotonic_and_distinct_across_threads() {
        let handles: Vec<_> = (0..8)
            .map(|_| {
                std::thread::spawn(|| {
                    let mut out = Vec::with_capacity(20_000);
                    for _ in 0..20_000 {
                        out.push(uuid_v7());
                    }
                    out
                })
            })
            .collect();
        let mut all = Vec::new();
        for h in handles {
            let v = h.join().unwrap();
            assert!(v.windows(2).all(|w| w[0] < w[1]), "per-thread order");
            all.extend(v);
        }
        let mut times: Vec<[u8; 8]> = all
            .iter()
            .map(|u| {
                // 48-bit ms + 12-bit sub-ms, without the version nibble.
                let mut k = [0u8; 8];
                k[..6].copy_from_slice(&u[..6]);
                k[6] = u[6] & 0x0f;
                k[7] = u[7];
                k
            })
            .collect();
        let n = times.len();
        times.sort();
        times.dedup();
        assert_eq!(times.len(), n, "two threads were handed the same timestamp");
    }

    #[test]
    fn timestamp_extraction() {
        let before = now_ms();
        let u = uuid_v7();
        let after = now_ms();
        let us = uuid_extract_timestamp_us(&u).unwrap();
        assert_eq!(us % 1000, 0, "PostgreSQL reads the millisecond field only");
        // The monotonic step can carry the timestamp ahead of the clock when
        // values are drawn faster than one per 245 ns — by design, as in
        // PostgreSQL — and the other tests here draw hundreds of thousands at
        // once. A second of slack covers that; a wrong field would be years off.
        assert!(
            (before..=after + 1000).contains(&(us / 1000)),
            "{} not in {}..{}",
            us / 1000,
            before,
            after
        );
        // A fixed v7: 2022-02-22 19:22:22 UTC = 1645557742000 ms (RFC 9562's
        // example value).
        let example = crate::core::value_codec::parse_uuid("017f22e2-79b0-7cc3-98c4-dc0c0c07398f").unwrap();
        assert_eq!(uuid_extract_version(&example), Some(7));
        assert_eq!(uuid_extract_timestamp_us(&example), Some(1_645_557_742_000_000));
        // RFC 9562's v1 example: 2022-02-22 19:22:22 UTC.
        let v1 = crate::core::value_codec::parse_uuid("c232ab00-9414-11ec-b3c8-9f6bdeced846").unwrap();
        assert_eq!(uuid_extract_version(&v1), Some(1));
        assert_eq!(uuid_extract_timestamp_us(&v1), Some(1_645_557_742_000_000));
        // A v4 has no timestamp; a non-RFC variant has no version.
        let v4 = crate::core::value_codec::random_uuid_v4();
        assert_eq!(uuid_extract_version(&v4), Some(4));
        assert_eq!(uuid_extract_timestamp_us(&v4), None);
        let mut ncs = v4;
        ncs[8] &= 0x3f;
        assert_eq!(uuid_extract_version(&ncs), None);
    }

    /// The sub-millisecond field: the clock's fraction of a millisecond,
    /// scaled to 12 bits, and the step that keeps a stalled clock monotonic.
    #[test]
    fn sub_millisecond_field_and_step() {
        let u = uuid_v7_at(1_000_000_000_500_000); // 1e9 ms + half a ms
        assert_eq!(((u[6] & 0x0f) as u16) << 8 | u[7] as u16, 2048);
        let a = uuid_v7_at(5_000_000);
        let b = uuid_v7_at(5_000_000 + UUIDV7_MIN_STEP_NS);
        assert!(b[..8] > a[..8], "one step advances the 12-bit field");
    }
}

/// An expression's text as [`build_call`] compares a DISTINCT aggregate's
/// ORDER BY key with its argument: outer parentheses that enclose the whole
/// of it dropped, whitespace outside quotes dropped, the rest outside quotes
/// lowercased.
pub(crate) fn same_expression_text(text: &str) -> String {
    let mut t = text.trim();
    while t.starts_with('(') && t.ends_with(')') && closes_at_end(t) {
        t = t[1..t.len() - 1].trim();
    }
    let mut out = String::with_capacity(t.len());
    let mut quote: Option<char> = None;
    for c in t.chars() {
        match quote {
            Some(q) => {
                out.push(c);
                if c == q {
                    quote = None;
                }
            }
            None if c == '\'' || c == '"' => {
                quote = Some(c);
                out.push(c);
            }
            None if c.is_whitespace() => {}
            None => out.extend(c.to_lowercase()),
        }
    }
    out
}

/// Whether the parenthesis opening `t` is the one closing it, outside quotes.
fn closes_at_end(t: &str) -> bool {
    let (mut depth, mut quote) = (0usize, None::<char>);
    for (i, c) in t.char_indices() {
        match quote {
            Some(q) if c == q => quote = None,
            Some(_) => {}
            None if c == '\'' || c == '"' => quote = Some(c),
            None if c == '(' => depth += 1,
            None if c == ')' => {
                depth -= 1;
                if depth == 0 {
                    return i == t.len() - 1;
                }
            }
            None => {}
        }
    }
    false
}
