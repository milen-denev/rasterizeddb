//! What a fold over cells ([`super::Folder::push_chunk`]) evaluates besides
//! the plain columns it folds: a `FILTER`, a computed argument, a computed
//! grouping key.
//!
//! Each of them sent the whole statement to the fold over rows, which reads,
//! serializes and decodes every column the statement names for every row:
//! `count(*) FILTER (WHERE host = 'a')` over 900,000 rows took 96 ms where
//! `count(*) … WHERE host = 'a'` took 7. Here the columns an expression reads
//! are taken from the scan's cells, the rest of the statement folds as it
//! does without one, and:
//!
//!  * a `FILTER` is worked out for a whole chunk as a mask of its rows. An
//!    integer, a float or an instant against a constant, and a NULL test,
//!    read their column in a loop; any other comparison is evaluated as the
//!    fold over rows evaluates it;
//!  * a `CASE` whose results are columns and constants is the cells its
//!    conditions' masks choose ([`Choice`]), folded as a column of them;
//!  * what an expression over one column gives is remembered by the column's
//!    cell, while the cells repeat: a status column of five values has its
//!    comparison evaluated five times, and `date_trunc('hour', at)` once per
//!    instant seen.
//!
//! Only an expression whose answer its columns fix is admitted
//! ([`fixed_by_its_columns`]), and only over columns of plain types: the
//! others keep the fold over rows. `RDB_CELL_EXPRESSIONS=0` keeps all of
//! them there.

use super::*;
use crate::core::processor::column_scan::ColumnChunk;
use crate::core::rql::expr::{Cmp, Cond, Condition, Expr, TextFunc, Value};
use crate::core::rql::pg_functions::PgFunc;

/// How many different cells one expression remembers its answer for, and how
/// many bytes of cells and answers: a fold keeps one memo per expression and
/// thread, so what they may hold is small whatever the values are.
const REMEMBERED: usize = 1 << 14;
const REMEMBERED_BYTES: usize = 2 << 20;

/// Cells remembered before it is asked whether they repeat, and how many
/// rows a cell they have to serve by then for it to go on.
const PROVEN_AFTER: usize = 4096;
const ROWS_A_CELL: u64 = 4;

pub(super) fn enabled() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| std::env::var_os("RDB_CELL_EXPRESSIONS").is_none_or(|v| v != "0"))
}

/// The bytes an answer holds beside itself.
trait Held {
    fn held(&self) -> usize;
}

impl Held for u8 {
    fn held(&self) -> usize {
        0
    }
}

impl Held for Option<Vec<u8>> {
    fn held(&self) -> usize {
        self.as_ref().map_or(0, Vec::len)
    }
}

impl Held for Value {
    fn held(&self) -> usize {
        match self {
            Value::Null => 0,
            Value::Data { bytes, .. } => bytes.len(),
        }
    }
}

/// An expression's answers by the cell of the one column it reads.
struct Memo<T> {
    seen: hashbrown::HashMap<Box<[u8]>, T, ahash::RandomState>,
    null: Option<T>,
    asked: u64,
    bytes: usize,
    given_up: bool,
}

impl<T: Held> Memo<T> {
    fn new() -> Self {
        Memo { seen: hashbrown::HashMap::with_hasher(ahash::RandomState::new()), null: None, asked: 0, bytes: 0, given_up: false }
    }

    /// Keeps `answer` for `cell` while remembering pays.
    fn keep(&mut self, cell: Option<&[u8]>, answer: T) {
        match cell {
            None => self.null = Some(answer),
            Some(cell) => {
                if self.seen.len() == PROVEN_AFTER && self.asked < ROWS_A_CELL * PROVEN_AFTER as u64 {
                    // Nearly every row has a cell of its own: looking each up
                    // costs more than the few answers it saves.
                    self.given_up = true;
                    self.seen = hashbrown::HashMap::with_hasher(ahash::RandomState::new());
                } else if self.seen.len() < REMEMBERED {
                    let bytes = cell.len() + answer.held();
                    if self.bytes + bytes <= REMEMBERED_BYTES {
                        self.bytes += bytes;
                        self.seen.insert(cell.into(), answer);
                    }
                }
            }
        }
    }

    fn get(&mut self, cell: Option<&[u8]>) -> Option<&T> {
        self.asked += 1;
        match cell {
            None => self.null.as_ref(),
            Some(cell) => self.seen.get(cell),
        }
    }
}

/// The columns an expression reads, and a row holding only them for the
/// expression's evaluator.
struct Reads {
    cols: SmallVec<[(usize, SchemaField); 4]>,
    row: Row,
}

impl Reads {
    /// `None` when a column is of a type whose cell is not simply its value.
    fn new(fields: Vec<SchemaField>, slot_of: &mut dyn FnMut(u64) -> usize) -> Option<Reads> {
        if !fields.iter().all(|f| plain_type(&f.db_type)) {
            return None;
        }
        let columns = fields
            .iter()
            .map(|f| Column {
                schema_id: crate::core::row::row::schema_id_of(f.write_order),
                data: MEMORY_POOL.acquire(0),
                column_type: DbType::NULL,
            })
            .collect();
        Some(Reads {
            row: Row { position: 0, columns, length: 0 },
            cols: fields.into_iter().map(|f| (slot_of(f.write_order), f)).collect(),
        })
    }

    /// The row holding row `r` of `chunk`'s cells of these columns.
    fn row(&mut self, sources: &CellSources, chunk: &ColumnChunk, r: usize) -> &Row {
        for ((slot, field), column) in self.cols.iter().zip(self.row.columns.iter_mut()) {
            match sources.cell(chunk, *slot, r) {
                None => column.column_type = DbType::NULL,
                Some(cell) => {
                    if column.data.into_slice().len() != cell.len() {
                        column.data = MEMORY_POOL.acquire(cell.len());
                    }
                    column.data.into_slice_mut().copy_from_slice(cell);
                    column.column_type = field.db_type.clone();
                }
            }
        }
        &self.row
    }

    /// The slot of the column, when there is one alone.
    fn only(&self) -> Option<usize> {
        match &self.cols[..] {
            [(slot, _)] => Some(*slot),
            _ => None,
        }
    }
}

/// A value of `T` an expression over some columns gives, remembered by the
/// cell when it reads one column.
struct Evaluated<T> {
    reads: Reads,
    memo: Memo<T>,
    /// The answer last given that the memo does not hold.
    last: Option<T>,
}

impl<T: Held> Evaluated<T> {
    fn new(reads: Reads) -> Self {
        let mut memo = Memo::new();
        memo.given_up = reads.only().is_none();
        Evaluated { reads, memo, last: None }
    }

    fn of(
        &mut self,
        sources: &CellSources,
        chunk: &ColumnChunk,
        r: usize,
        evaluate: impl FnOnce(&Row) -> Result<T, String>,
    ) -> Result<&T, String>
    where
        T: Clone,
    {
        if self.memo.given_up {
            return Ok(self.last.insert(evaluate(self.reads.row(sources, chunk, r))?));
        }
        let cell = self.reads.only().and_then(|slot| sources.cell(chunk, slot, r));
        // Looked up twice on a hit, which the borrow checker asks for.
        if self.memo.get(cell).is_some() {
            return Ok(match cell {
                None => self.memo.null.as_ref(),
                Some(cell) => self.memo.seen.get(cell),
            }
            .expect("found above"));
        }
        let answer = evaluate(self.reads.row(sources, chunk, r))?;
        self.memo.keep(cell, answer.clone());
        Ok(self.last.insert(answer))
    }
}

/// A column whose cell is its value's bytes, whole, as a row holds them.
fn plain_type(ty: &DbType) -> bool {
    matches!(
        ty,
        DbType::I8
            | DbType::I16
            | DbType::I32
            | DbType::I64
            | DbType::U8
            | DbType::U16
            | DbType::U32
            | DbType::U64
            | DbType::F32
            | DbType::F64
            | DbType::BOOL
            | DbType::DECIMAL
            | DbType::DATETIME
            | DbType::TIMESTAMP
            | DbType::DATE
            | DbType::TIME
            | DbType::UUID
            | DbType::STRING
    )
}

/// Whether the answer is fixed by the columns read, for the length of the
/// statement: no call that answers otherwise the next time or acts on
/// anything. An allowlist, so a function added to the engine is evaluated
/// over rows until it is named here.
fn fixed_by_its_columns(expr: &Expr) -> bool {
    use crate::core::rql::aggregate::ScalarFunc;
    let all = |args: &[Expr]| args.iter().all(fixed_by_its_columns);
    match expr {
        Expr::Column(_) | Expr::Literal { .. } | Expr::Null => true,
        Expr::Scalar(f) => matches!(f, ScalarFunc::Now | ScalarFunc::StatementTimestamp | ScalarFunc::CurrentDate),
        Expr::Truth(cond) => condition_is_fixed(cond),
        Expr::Coalesce(args) | Expr::Least(args) | Expr::Greatest(args) => all(args),
        Expr::NullIf(a, b) | Expr::Mod(a, b) | Expr::Concat(a, b) | Expr::Arith(a, _, b) => {
            fixed_by_its_columns(a) && fixed_by_its_columns(b)
        }
        Expr::Case { whens, otherwise } => {
            whens.iter().all(|(c, e)| condition_is_fixed(c) && fixed_by_its_columns(e))
                && otherwise.as_ref().is_none_or(|e| fixed_by_its_columns(e))
        }
        Expr::Cast(inner, ty) => plain_type(ty) && fixed_by_its_columns(inner),
        Expr::NumericCast { value, .. } | Expr::TypmodCast { value, .. } => fixed_by_its_columns(value),
        Expr::Call(f, args) => function_is_fixed(f) && all(args),
        Expr::JsonPath { .. } | Expr::DynamicPath { .. } | Expr::PathOf { .. } | Expr::ByKey(_) => false,
    }
}

fn condition_is_fixed(cond: &Cond) -> bool {
    match cond {
        Cond::Cmp(c) => fixed_by_its_columns(&c.left) && c.right.as_ref().is_none_or(|r| fixed_by_its_columns(r)),
        Cond::And(parts) | Cond::Or(parts) => parts.iter().all(condition_is_fixed),
        Cond::Not(inner) => condition_is_fixed(inner),
    }
}

fn function_is_fixed(f: &TextFunc) -> bool {
    use PgFunc::*;
    match f {
        TextFunc::Replace
        | TextFunc::Lower
        | TextFunc::Upper
        | TextFunc::CiKey
        | TextFunc::CiAiKey
        | TextFunc::DateTrunc
        | TextFunc::Length
        | TextFunc::OctetLength
        | TextFunc::Abs
        | TextFunc::Round
        | TextFunc::Trunc
        | TextFunc::RoundKept
        | TextFunc::TruncKept
        | TextFunc::ExtractField
        | TextFunc::DatePart
        | TextFunc::Btrim
        | TextFunc::Ltrim
        | TextFunc::Rtrim
        | TextFunc::Rpad
        | TextFunc::Lpad
        | TextFunc::RegexpLike
        | TextFunc::Like
        | TextFunc::ILike => true,
        TextFunc::Pg(f) => matches!(
            f,
            ArrayCtor | QuantifiedCmp | BitAnd | BitOr | BitXor | ShiftLeft | ShiftRight | BitNot | Left | Right | Substr
                | Strpos | Reverse | Repeat | PgFunc::Concat | ConcatWs | SplitPart | Translate | Ascii | Chr | StartsWith
                | Initcap | Md5 | ToHex | RegexpReplace | Ceil | Floor | Sign | Power | Sqrt | Cbrt | Exp | Ln | Log
                | Log10 | Div | Gcd | Lcm | WidthBucket | MakeDate | TimezoneToLocal | TimezoneToUtc
        ),
        _ => false,
    }
}

/// One mask byte a row: the condition is false, true, or unknown.
const FALSE: u8 = 0;
const TRUE: u8 = 1;
const UNKNOWN: u8 = 2;

fn truth(answer: Option<bool>) -> u8 {
    match answer {
        Some(false) => FALSE,
        Some(true) => TRUE,
        None => UNKNOWN,
    }
}

/// A condition over a chunk's rows.
enum Node {
    And(Vec<Node>),
    Or(Vec<Node>),
    Not(Box<Node>),
    /// An integer or an instant against a constant of its kind.
    Int { slot: usize, cell: IntCell, width: usize, cmp: Cmp, value: i128 },
    /// A float column against a number: both as doubles, as
    /// `expr::compare` compares them. Never against NaN.
    Float { slot: usize, double: bool, cmp: Cmp, value: f64 },
    /// `IS NULL`, or with `wanted` false `IS NOT NULL`, of a column.
    Null { slot: usize, wanted: bool },
    Leaf { condition: Condition, schema: Vec<SchemaField>, value: Evaluated<u8> },
}

impl Node {
    fn compile(cond: &Cond, schema: &[SchemaField], slot_of: &mut dyn FnMut(u64) -> usize) -> Option<Node> {
        Some(match cond {
            Cond::And(parts) => Node::And(parts.iter().map(|p| Node::compile(p, schema, slot_of)).collect::<Option<_>>()?),
            Cond::Or(parts) => Node::Or(parts.iter().map(|p| Node::compile(p, schema, slot_of)).collect::<Option<_>>()?),
            Cond::Not(inner) => Node::Not(Box::new(Node::compile(inner, schema, slot_of)?)),
            Cond::Cmp(c) => {
                if !condition_is_fixed(cond) {
                    return None;
                }
                let c = Condition {
                    left: Box::new(match &c.right {
                        Some(r) => constant_beside(&c.left, r, schema),
                        None => constant_folded(&c.left, schema),
                    }),
                    cmp: c.cmp,
                    right: c.right.as_ref().map(|r| Box::new(constant_beside(r, &c.left, schema))),
                    wide: Default::default(),
                };
                if let Some(node) = Node::over_a_column(&c, slot_of) {
                    return Some(node);
                }
                let fields = crate::core::rql::expr::condition_columns(&c);
                Node::Leaf { value: Evaluated::new(Reads::new(fields, slot_of)?), condition: c, schema: schema.to_vec() }
            }
        })
    }

    fn over_a_column(c: &Condition, slot_of: &mut dyn FnMut(u64) -> usize) -> Option<Node> {
        if let (Expr::Column(f), Cmp::IsNull | Cmp::IsNotNull) = (&*c.left, c.cmp) {
            return plain_type(&f.db_type)
                .then(|| Node::Null { slot: slot_of(f.write_order), wanted: c.cmp == Cmp::IsNull });
        }
        let (field, literal, cmp) = match (&*c.left, c.right.as_deref()?) {
            (Expr::Column(f), Expr::Literal { bytes, db_type }) => (f, (bytes, db_type), c.cmp),
            (Expr::Literal { bytes, db_type }, Expr::Column(f)) => (
                f,
                (bytes, db_type),
                match c.cmp {
                    Cmp::Lt => Cmp::Gt,
                    Cmp::Le => Cmp::Ge,
                    Cmp::Gt => Cmp::Lt,
                    Cmp::Ge => Cmp::Le,
                    other => other,
                },
            ),
            _ => return None,
        };
        let integer = |t: &DbType| {
            matches!(
                t,
                DbType::I8 | DbType::I16 | DbType::I32 | DbType::I64 | DbType::U8 | DbType::U16 | DbType::U32 | DbType::U64
            )
        };
        let (bytes, ty) = literal;
        if !matches!(cmp, Cmp::Eq | Cmp::Ne | Cmp::Lt | Cmp::Le | Cmp::Gt | Cmp::Ge) {
            return None;
        }
        if let DbType::F64 | DbType::F32 = field.db_type {
            let value = crate::core::rql::expr::nearest_double(ty, bytes).filter(|v| !v.is_nan())?;
            return Some(Node::Float { slot: slot_of(field.write_order), double: field.db_type == DbType::F64, cmp, value });
        }
        let value = if integer(&field.db_type) && integer(ty) {
            decode_exact(bytes, ty)?
        } else if field.db_type == DbType::DATETIME && matches!(ty, DbType::DATETIME | DbType::TIMESTAMP) {
            // Both are microseconds since the epoch, with or without a zone.
            decode_exact(bytes, &DbType::DATETIME)?
        } else {
            return None;
        };
        let width = field.db_type.get_size() as usize;
        Some(Node::Int { slot: slot_of(field.write_order), cell: IntCell::of(&field.db_type, width)?, width, cmp, value })
    }

    /// Whether every column is in the chunk as this reads it.
    fn readable(&self, slots: &[CellSource]) -> bool {
        match self {
            Node::And(parts) | Node::Or(parts) => parts.iter().all(|p| p.readable(slots)),
            Node::Not(inner) => inner.readable(slots),
            Node::Int { slot, width, .. } => !slots[*slot].text && slots[*slot].width == *width,
            Node::Float { slot, double, .. } => !slots[*slot].text && slots[*slot].width == if *double { 8 } else { 4 },
            Node::Null { .. } => true,
            Node::Leaf { value, .. } => value.reads.readable(slots),
        }
    }

    /// Whether working it out can fail, or costs enough to leave out the
    /// rows the parts before it have settled.
    fn evaluates(&self) -> bool {
        match self {
            Node::And(parts) | Node::Or(parts) => parts.iter().any(Node::evaluates),
            Node::Not(inner) => inner.evaluates(),
            Node::Int { .. } | Node::Float { .. } | Node::Null { .. } => false,
            Node::Leaf { .. } => true,
        }
    }

    /// The mask of `chunk`'s rows. A row whose `wanted` byte is zero may
    /// come out as anything: what an earlier part of an `AND` refused is not
    /// handed to a later one, which may be what keeps that one from failing
    /// (`n <> 0 AND 100 / n > 5`).
    ///
    /// `two_valued`: an unknown part settles an `AND` as a false one does,
    /// the way `eval_cond` reads a condition outside a `NOT`.
    fn mask(
        &mut self,
        sources: &CellSources,
        chunk: &ColumnChunk,
        wanted: Option<&[u8]>,
        two_valued: bool,
    ) -> Result<Vec<u8>, String> {
        let rows = chunk.rows;
        crate::core::cancel::turn(rows * 4)?;
        Ok(match self {
            Node::Not(inner) => {
                let mut mask = inner.mask(sources, chunk, wanted, false)?;
                for m in &mut mask {
                    *m = match *m {
                        FALSE => TRUE,
                        TRUE => FALSE,
                        _ => UNKNOWN,
                    };
                }
                mask
            }
            Node::And(parts) => {
                let mut out = vec![TRUE; rows];
                for part in parts {
                    let open: Option<Vec<u8>> = part.evaluates().then(|| {
                        out.iter()
                            .enumerate()
                            .map(|(r, o)| {
                                let open = if two_valued { *o == TRUE } else { *o != FALSE };
                                (open && wanted.is_none_or(|w| w[r] != 0)) as u8
                            })
                            .collect()
                    });
                    let mask = part.mask(sources, chunk, open.as_deref().or(wanted), two_valued)?;
                    for (o, m) in out.iter_mut().zip(&mask) {
                        *o = match (*o, *m) {
                            (FALSE, _) | (_, FALSE) => FALSE,
                            (TRUE, TRUE) => TRUE,
                            _ => UNKNOWN,
                        };
                    }
                }
                out
            }
            Node::Or(parts) => {
                let mut out = vec![FALSE; rows];
                for part in parts {
                    let open: Option<Vec<u8>> = part.evaluates().then(|| {
                        out.iter().enumerate().map(|(r, o)| (*o != TRUE && wanted.is_none_or(|w| w[r] != 0)) as u8).collect()
                    });
                    let mask = part.mask(sources, chunk, open.as_deref().or(wanted), two_valued)?;
                    for (o, m) in out.iter_mut().zip(&mask) {
                        *o = match (*o, *m) {
                            (TRUE, _) | (_, TRUE) => TRUE,
                            (FALSE, FALSE) => FALSE,
                            _ => UNKNOWN,
                        };
                    }
                }
                out
            }
            Node::Null { slot, wanted } => {
                (0..rows).map(|r| (sources.cell(chunk, *slot, r).is_none() == *wanted) as u8).collect()
            }
            Node::Int { slot, cell, cmp, value, .. } => {
                let cells = sources.fixed(chunk, *slot).ok_or("a filter's column is not where it was")?;
                let mut out = vec![UNKNOWN; rows];
                macro_rules! compare {
                    ($op:tt) => {
                        cell.for_each(&cells, |r, v| out[r] = (v $op *value) as u8)
                    };
                }
                match cmp {
                    Cmp::Eq => compare!(==),
                    Cmp::Ne => compare!(!=),
                    Cmp::Lt => compare!(<),
                    Cmp::Le => compare!(<=),
                    Cmp::Gt => compare!(>),
                    _ => compare!(>=),
                }
                out
            }
            Node::Float { slot, double, cmp, value } => {
                let cells = sources.fixed(chunk, *slot).ok_or("a filter's column is not where it was")?;
                let mut out = vec![FALSE; rows];
                // NaN is the largest number there is and no constant here is
                // one, so it passes `>`, `>=` and `<>`: the first two are
                // written as what they are not.
                macro_rules! compare {
                    ($v:ident, $holds:expr) => {
                        if *double {
                            for (o, cell) in out.iter_mut().zip(cells.values.chunks_exact(8)) {
                                let $v = f64::from_le_bytes(cell.try_into().expect("eight bytes"));
                                *o = $holds as u8;
                            }
                        } else {
                            for (o, cell) in out.iter_mut().zip(cells.values.chunks_exact(4)) {
                                let $v = f64::from(f32::from_le_bytes(cell.try_into().expect("four bytes")));
                                *o = $holds as u8;
                            }
                        }
                    };
                }
                let c = *value;
                match cmp {
                    Cmp::Eq => compare!(v, v == c),
                    Cmp::Ne => compare!(v, v != c),
                    Cmp::Lt => compare!(v, v < c),
                    Cmp::Le => compare!(v, v <= c),
                    Cmp::Gt => compare!(v, !(v <= c)),
                    _ => compare!(v, !(v < c)),
                }
                if cells.flags.is_some() {
                    for (r, o) in out.iter_mut().enumerate() {
                        if cells.is_null(r) {
                            *o = UNKNOWN;
                        }
                    }
                }
                out
            }
            Node::Leaf { condition, schema, value } => {
                let mut out = vec![FALSE; rows];
                for (r, o) in out.iter_mut().enumerate() {
                    if wanted.is_some_and(|w| w[r] == 0) {
                        continue;
                    }
                    *o = *value.of(sources, chunk, r, |row| {
                        crate::core::rql::expr::eval_condition_3vl(condition, row, schema).map(truth)
                    })?;
                }
                out
            }
        })
    }
}

impl Reads {
    fn readable(&self, slots: &[CellSource]) -> bool {
        self.cols.iter().all(|(slot, f)| slots[*slot].text == (f.db_type == DbType::STRING))
    }
}

/// `expr`, or when it reads no column the constant it is: `now() - interval
/// '1 hour'` is one instant for the statement. An exact numeric is left as
/// written, since its places come from the expression and not the value, and
/// so is one that fails, which fails only if a row asks for it.
fn constant_folded(expr: &Expr, schema: &[SchemaField]) -> Expr {
    if matches!(expr, Expr::Literal { .. } | Expr::Null | Expr::Column(_))
        || !crate::core::rql::expr::columns_of(expr).is_empty()
    {
        return expr.clone();
    }
    let row = Row { position: 0, columns: Default::default(), length: 0 };
    match crate::core::rql::expr::eval(expr, &row, schema) {
        Ok(Value::Data { bytes, db_type })
            if db_type != DbType::DECIMAL && db_type == crate::core::rql::expr::static_type(expr) =>
        {
            Expr::Literal { bytes, db_type }
        }
        _ => expr.clone(),
    }
}

/// [`constant_folded`] for one side of a comparison. A folded timestamp no
/// longer says whether it is a `timestamp` or a `timestamptz`, and is compared
/// as the number it is. In a zone other than UTC the two kinds are different
/// numbers, so beside the other kind the constant is converted here.
fn constant_beside(expr: &Expr, other: &Expr, schema: &[SchemaField]) -> Expr {
    use crate::core::rql::zoned::is_wall;
    let folded = constant_folded(expr, schema);
    let zone = crate::core::session_zone::current();
    if zone.is_utc() || matches!(expr, Expr::Literal { .. }) {
        return folded;
    }
    let Expr::Literal { bytes, db_type: DbType::DATETIME } = &folded else { return folded };
    let Ok(us) = <[u8; 8]>::try_from(&bytes[..]).map(i64::from_le_bytes) else { return expr.clone() };
    if crate::core::rql::expr::columns_of(other).is_empty() {
        return expr.clone();
    }
    let other_is_wall = match crate::core::rql::expr::static_type(other) {
        DbType::DATETIME => is_wall(other),
        DbType::DATE => true,
        _ => return expr.clone(),
    };
    match (is_wall(expr), other_is_wall) {
        (true, false) => Expr::Literal { bytes: zone.to_utc(us).to_le_bytes().to_vec(), db_type: DbType::DATETIME },
        // The column is converted, not the constant: where the clock goes
        // forward, wall clocks and instants are not in one order. The cast
        // says that the constant is an instant.
        (false, true) => Expr::Cast(Box::new(folded), DbType::DATETIME),
        _ => folded,
    }
}

/// What one aggregate needs evaluated.
#[derive(Default)]
struct Extra {
    /// Its `FILTER`, in [`Cellwise::filters`].
    filter: Option<usize>,
    /// Its computed argument, when no program runs it.
    arg: Option<Argument>,
}

struct Argument {
    value: Evaluated<Option<Vec<u8>>>,
    choice: Option<Choice>,
}

/// A `CASE` whose every result is a column of the argument's own type or a
/// constant: worked out for a chunk as a column of its results.
struct Choice {
    whens: Vec<(Node, Pick)>,
    otherwise: Pick,
    width: usize,
    /// The results of the chunk at hand, and a byte a row set where there is
    /// none.
    values: Vec<u8>,
    nulls: Vec<u8>,
}

enum Pick {
    Column(usize),
    Constant(Vec<u8>),
    Null,
}

impl Choice {
    fn compile(argument: &ArgExpression, declared: &SchemaField, slot_of: &mut dyn FnMut(u64) -> usize) -> Option<Choice> {
        let Expr::Case { whens, otherwise } = &argument.expr else { return None };
        let ty = &declared.db_type;
        // A NUMERIC result has a scale besides its value; text has no width.
        if !matches!(ty, DbType::I8 | DbType::I16 | DbType::I32 | DbType::I64 | DbType::F32 | DbType::F64)
            || crate::core::rql::expr::static_type(&argument.expr) != *ty
        {
            return None;
        }
        let width = ty.get_size() as usize;
        // The `CASE` that gives a constant below: made once, not once a
        // branch, each time with all the others copied.
        let mut alone: Option<ArgExpression> = None;
        let mut pick = |result: Option<&Expr>| -> Option<Pick> {
            match result {
                None | Some(Expr::Null) => Some(Pick::Null),
                Some(Expr::Column(f)) => (f.db_type == *ty).then(|| Pick::Column(slot_of(f.write_order))),
                Some(constant) if crate::core::rql::expr::columns_of(constant).is_empty() && fixed_by_its_columns(constant) => {
                    // Every branch is copied for each constant.
                    crate::core::cancel::must_turn(256 * (whens.len() + 1));
                    // What the `CASE` gives when this branch is taken: the
                    // constant in the type of them all.
                    let alone = alone.get_or_insert_with(|| {
                        let one = || Box::new(Expr::Literal { bytes: 1i32.to_le_bytes().to_vec(), db_type: DbType::I32 });
                        let taken = Cond::Cmp(Condition { left: one(), cmp: Cmp::Eq, right: Some(one()), wide: Default::default() });
                        let mut all = vec![(taken, Expr::Null)];
                        all.extend(whens.iter().cloned());
                        ArgExpression {
                            expr: Expr::Case { whens: all, otherwise: otherwise.clone() },
                            schema: argument.schema.clone(),
                        }
                    });
                    if let Expr::Case { whens, .. } = &mut alone.expr {
                        whens[0].1 = constant.clone();
                    }
                    let row = Row { position: 0, columns: Default::default(), length: 0 };
                    match evaluated_argument(alone, declared, &row).ok()? {
                        Some(bytes) if bytes.len() == width => Some(Pick::Constant(bytes)),
                        Some(_) => None,
                        None => Some(Pick::Null),
                    }
                }
                Some(_) => None,
            }
        };
        let picks: Vec<Pick> = whens.iter().map(|(_, result)| pick(Some(result))).collect::<Option<_>>()?;
        let otherwise = pick(otherwise.as_deref())?;
        let whens = whens
            .iter()
            .zip(picks)
            .map(|((cond, _), pick)| Some((Node::compile(cond, &argument.schema, slot_of)?, pick)))
            .collect::<Option<_>>()?;
        Some(Choice { whens, otherwise, width, values: Vec::new(), nulls: Vec::new() })
    }

    fn readable(&self, slots: &[CellSource]) -> bool {
        let pick = |p: &Pick| match p {
            Pick::Column(slot) => !slots[*slot].text && slots[*slot].width == self.width,
            _ => true,
        };
        pick(&self.otherwise) && self.whens.iter().all(|(node, p)| node.readable(slots) && pick(p))
    }

    /// Fills `values` and `nulls` for `chunk`; the rows `wanted` leaves out
    /// may hold anything.
    fn run(&mut self, sources: &CellSources, chunk: &ColumnChunk, wanted: Option<&[u8]>) -> Result<(), String> {
        let rows = chunk.rows;
        self.values.clear();
        self.values.resize(rows * self.width, 0);
        self.nulls.clear();
        self.nulls.resize(rows, 0);
        // The rows no earlier branch has taken.
        let mut open: Vec<u8> = match wanted {
            Some(mask) => mask.iter().map(|m| (*m == TRUE) as u8).collect(),
            None => vec![1; rows],
        };
        for (node, pick) in &mut self.whens {
            crate::core::cancel::turn(rows * 4)?;
            let mask = node.mask(sources, chunk, Some(&open), true)?;
            let taken: Vec<u8> = mask.iter().zip(&open).map(|(m, o)| (*m == TRUE && *o != 0) as u8).collect();
            put(&mut self.values, &mut self.nulls, self.width, pick, &taken, sources, chunk)?;
            for (o, t) in open.iter_mut().zip(&taken) {
                *o &= 1 - *t;
            }
        }
        put(&mut self.values, &mut self.nulls, self.width, &self.otherwise, &open, sources, chunk)
    }

    fn cells(&self) -> FixedCells<'_> {
        FixedCells { values: &self.values, width: self.width, flags: Some((&self.nulls, 1)) }
    }
}

/// Writes one branch's result to the rows that took it.
fn put(
    values: &mut [u8],
    nulls: &mut [u8],
    width: usize,
    pick: &Pick,
    taken: &[u8],
    sources: &CellSources,
    chunk: &ColumnChunk,
) -> Result<(), String> {
    fn chosen<const W: usize>(values: &mut [u8], taken: &[u8], from: impl Fn(usize) -> [u8; W]) {
        for (r, (to, t)) in values.chunks_exact_mut(W).zip(taken).enumerate() {
            if *t != 0 {
                to.copy_from_slice(&from(r));
            }
        }
    }
    match pick {
        Pick::Null => nulls.iter_mut().zip(taken).for_each(|(n, t)| *n |= *t),
        Pick::Constant(bytes) => match width {
            8 => chosen::<8>(values, taken, |_| bytes[..].try_into().expect("eight bytes")),
            4 => chosen::<4>(values, taken, |_| bytes[..].try_into().expect("four bytes")),
            _ => {
                for (to, t) in values.chunks_exact_mut(width).zip(taken) {
                    if *t != 0 {
                        to.copy_from_slice(bytes);
                    }
                }
            }
        },
        Pick::Column(slot) => {
            let cells = sources.fixed(chunk, *slot).ok_or("a CASE's column is not where it was")?;
            match width {
                8 => chosen::<8>(values, taken, |r| cells.cell(r).try_into().expect("eight bytes")),
                4 => chosen::<4>(values, taken, |r| cells.cell(r).try_into().expect("four bytes")),
                _ => {
                    for (r, (to, t)) in values.chunks_exact_mut(width).zip(taken).enumerate() {
                        if *t != 0 {
                            to.copy_from_slice(cells.cell(r));
                        }
                    }
                }
            }
            if cells.flags.is_some() {
                for (r, (n, t)) in nulls.iter_mut().zip(taken).enumerate() {
                    *n |= *t & cells.is_null(r) as u8;
                }
            }
        }
    }
    Ok(())
}

/// Everything a plan needs evaluated, or that some of it cannot be here.
#[derive(Default)]
pub(super) struct Cellwise {
    /// Something has to be evaluated over rows: none of this may be used.
    refused: bool,
    /// Each different condition once, however many aggregates carry it.
    filters: Vec<Node>,
    items: Vec<Extra>,
    having: Vec<Extra>,
    computed: Vec<Vec<Extra>>,
    /// One per grouping key; `None` for a plain column.
    keys: Vec<Option<Evaluated<Value>>>,
    /// The chunk being folded: each filter's mask.
    masks: Vec<Vec<u8>>,
}

impl Cellwise {
    pub(super) fn compile(plan: &AggregatePlan, programs: &Programs, slot_of: &mut dyn FnMut(u64) -> usize) -> Cellwise {
        let refused = || Cellwise { refused: true, ..Default::default() };
        let needs = |item: &SelectItem| match item {
            SelectItem::Aggregate { filter, arg_expr, .. } => filter.is_some() || arg_expr.is_some(),
            SelectItem::Computed { inputs, .. } => inputs.iter().any(|i| i.filter.is_some() || i.arg_expr.is_some()),
            _ => false,
        };
        if plan.computed_keys.is_empty()
            && !plan.items.iter().any(needs)
            && !plan.having.as_ref().is_some_and(|h| h.aggregates.iter().any(needs))
        {
            return Cellwise::default();
        }
        if !enabled() {
            return refused();
        }
        let mut out = Cellwise::default();
        let mut written: Vec<String> = Vec::new();
        let mut extra = |filters: &mut Vec<Node>,
                         filter: &Option<AggregateFilter>,
                         arg: &Option<SchemaField>,
                         arg_expr: &Option<ArgExpression>,
                         program: bool|
         -> Option<Extra> {
            let filter = match filter {
                None => None,
                Some(f) => {
                    let text = format!("{:?}", f.condition);
                    Some(match written.iter().position(|w| *w == text) {
                        Some(at) => at,
                        None => {
                            filters.push(Node::compile(&f.condition, &f.schema, &mut *slot_of)?);
                            written.push(text);
                            filters.len() - 1
                        }
                    })
                }
            };
            let arg = match (arg, arg_expr) {
                (Some(declared), Some(argument)) if !program => {
                    if !fixed_by_its_columns(&argument.expr) {
                        return None;
                    }
                    let fields = crate::core::rql::expr::columns_of(&argument.expr);
                    Some(Argument {
                        value: Evaluated::new(Reads::new(fields, &mut *slot_of)?),
                        choice: Choice::compile(argument, declared, &mut *slot_of),
                    })
                }
                _ => None,
            };
            Some(Extra { filter, arg })
        };
        let mut aggregate = |filters: &mut Vec<Node>, item: &SelectItem, program: bool| match item {
            SelectItem::Aggregate { filter, arg, arg_expr, .. } => extra(filters, filter, arg, arg_expr, program),
            _ => Some(Extra::default()),
        };
        for (i, item) in plan.items.iter().enumerate() {
            let Some(e) = aggregate(&mut out.filters, item, programs.item(i).is_some()) else { return refused() };
            out.items.push(e);
        }
        if let Some(h) = plan.having.as_ref() {
            for (j, item) in h.aggregates.iter().enumerate() {
                let Some(e) = aggregate(&mut out.filters, item, programs.having(j).is_some()) else { return refused() };
                out.having.push(e);
            }
        }
        for (i, item) in plan.items.iter().enumerate() {
            let mut of_item = Vec::new();
            if let SelectItem::Computed { inputs, .. } = item {
                for (j, input) in inputs.iter().enumerate() {
                    let Some(e) =
                        extra(&mut out.filters, &input.filter, &input.arg, &input.arg_expr, programs.input(i, j).is_some())
                    else {
                        return refused();
                    };
                    of_item.push(e);
                }
            }
            out.computed.push(of_item);
        }
        for f in &plan.group_by {
            out.keys.push(match plan.computed_keys.iter().find(|k| k.write_order == f.write_order) {
                None => None,
                Some(k) => {
                    if !fixed_by_its_columns(&k.expr) {
                        return refused();
                    }
                    match Reads::new(crate::core::rql::expr::columns_of(&k.expr), &mut *slot_of) {
                        Some(reads) => Some(Evaluated::new(reads)),
                        None => return refused(),
                    }
                }
            });
        }
        out
    }

    pub(super) fn refused(&self) -> bool {
        self.refused
    }

    /// Whether the chunks of a scan laid out as `slots` hold every column as
    /// the expressions read it.
    pub(super) fn readable(&self, slots: &[CellSource]) -> bool {
        let extra = |e: &Extra| {
            e.arg.as_ref().is_none_or(|a| a.value.reads.readable(slots) && a.choice.as_ref().is_none_or(|c| c.readable(slots)))
        };
        self.filters.iter().all(|f| f.readable(slots))
            && self.items.iter().all(extra)
            && self.having.iter().all(extra)
            && self.computed.iter().flatten().all(extra)
            && self.keys.iter().flatten().all(|k| k.reads.readable(slots))
    }

    /// Works out every filter for `chunk`.
    pub(super) fn begin(&mut self, sources: &CellSources, chunk: &ColumnChunk) -> Result<(), String> {
        self.masks.clear();
        for filter in &mut self.filters {
            self.masks.push(filter.mask(sources, chunk, None, true)?);
        }
        Ok(())
    }

    /// Nothing to evaluate: every key, argument and row is taken as it is.
    pub(super) fn is_empty(&self) -> bool {
        self.items.is_empty() && self.having.is_empty()
    }

    /// Folds one aggregate of the chunk, if it needs anything evaluated;
    /// `false` leaves it to the caller.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn fold(
        &mut self,
        which: Which,
        accs: &mut [Acc],
        stride: usize,
        at: usize,
        gids: Option<&[u32]>,
        input: Input<'_>,
        sources: &CellSources,
        chunk: &ColumnChunk,
    ) -> Result<bool, String> {
        let extra = match which {
            Which::Item(i) => self.items.get_mut(i),
            Which::Having(j) => self.having.get_mut(j),
            Which::Input(i, j) => self.computed.get_mut(i).and_then(|of_item| of_item.get_mut(j)),
        };
        match extra {
            Some(extra) if extra.filter.is_some() || extra.arg.is_some() => {
                fold_extra(accs, stride, at, gids, extra, &self.masks, input, sources, chunk).map(|()| true)
            }
            _ => Ok(false),
        }
    }

    /// The one column grouping key `k` reads.
    pub(super) fn key_slot(&self, k: usize) -> Option<usize> {
        self.keys.get(k)?.as_ref()?.reads.only()
    }

    /// Computed grouping key `k` of row `r`.
    pub(super) fn key(
        &mut self,
        k: usize,
        computed: &ComputedKey,
        sources: &CellSources,
        chunk: &ColumnChunk,
        r: usize,
    ) -> Result<&Value, String> {
        let Some(Some(key)) = self.keys.get_mut(k) else {
            return Err("a computed grouping key cannot be folded from cells".to_string());
        };
        key.of(sources, chunk, r, |row| crate::core::rql::expr::eval_output_planned(&computed.expr, computed.wide, row, &computed.schema))
    }
}

/// Which of a plan's aggregates is meant: select item `i`, the `j`th the
/// HAVING condition reads, or input `j` of computed item `i`.
#[derive(Clone, Copy)]
pub(super) enum Which {
    Item(usize),
    Having(usize),
    Input(usize, usize),
}

/// One aggregate's column, expression or program: what is folded into it.
pub(super) struct Input<'a> {
    pub(super) arg: &'a Option<SchemaField>,
    pub(super) arg_expr: &'a Option<ArgExpression>,
    pub(super) slot: Option<usize>,
    pub(super) program: Option<&'a crate::core::rql::agg_program::NumericProgram>,
}

/// Folds the rows of `chunk` an aggregate's `FILTER` keeps into accumulator
/// `at` of their groups: `gids`, or the one group there is.
#[allow(clippy::too_many_arguments)]
fn fold_extra(
    accs: &mut [Acc],
    stride: usize,
    at: usize,
    gids: Option<&[u32]>,
    extra: &mut Extra,
    masks: &[Vec<u8>],
    input: Input<'_>,
    sources: &CellSources,
    chunk: &ColumnChunk,
) -> Result<(), String> {
    crate::core::cancel::turn(chunk.rows * 4)?;
    let mask: Option<&[u8]> = extra.filter.map(|f| &masks[f][..]);
    let place = |r: usize| gids.map_or(0, |gids| gids[r] as usize * stride) + at;
    let Some(field) = input.arg else {
        // `COUNT(*)`: how many rows the filter keeps.
        if let (None, Some(mask), Acc::Count(n)) = (gids, mask, &mut accs[at]) {
            *n += mask.iter().map(|m| (*m == TRUE) as i64).sum::<i64>();
            return Ok(());
        }
        for r in 0..chunk.rows {
            if mask.is_none_or(|m| m[r] == TRUE) {
                accs[place(r)].accumulate(None, None);
            }
        }
        return Ok(());
    };
    let ty = &field.db_type;
    if let Some(choice) = extra.arg.as_mut().and_then(|a| a.choice.as_mut()) {
        choice.run(sources, chunk, mask)?;
        // A row the filter left out took no branch: no value, as its NULL.
        let at_once = gids.is_none() && {
            if let Some(mask) = mask {
                choice.nulls.iter_mut().zip(mask).for_each(|(n, m)| *n |= (*m != TRUE) as u8);
            }
            accs[at].accumulate_cells(&choice.cells(), ty)
        };
        if !at_once {
            let cells = choice.cells();
            for r in 0..chunk.rows {
                if mask.is_none_or(|m| m[r] == TRUE) {
                    accs[place(r)].accumulate((!cells.is_null(r)).then(|| cells.cell(r)), Some(ty));
                }
            }
        }
        return Ok(());
    }
    let fixed = match (&extra.arg, input.program, input.slot) {
        (None, None, Some(slot)) => sources.fixed(chunk, slot),
        _ => None,
    };
    if let (Some(cells), None, Some(mask)) = (&fixed, gids, mask) {
        // The rows left out read as NULL, which is as good as left out for
        // an accumulator that takes a column at once: none of those counts
        // or keeps a NULL.
        let nulls: Vec<u8> = (0..chunk.rows).map(|r| (mask[r] != TRUE || cells.is_null(r)) as u8).collect();
        let kept = FixedCells { values: cells.values, width: cells.width, flags: Some((&nulls, 1)) };
        if accs[at].accumulate_cells(&kept, ty) {
            return Ok(());
        }
    }
    for r in 0..chunk.rows {
        if mask.is_some_and(|m| m[r] != TRUE) {
            continue;
        }
        if r % 256 == 255 {
            crate::core::cancel::turn(256 * 32)?;
        }
        let acc = &mut accs[place(r)];
        match (&mut extra.arg, input.program, input.arg_expr) {
            (Some(a), _, Some(argument)) => {
                let value = a.value.of(sources, chunk, r, |row| evaluated_argument(argument, field, row))?;
                acc.accumulate(value.as_deref(), Some(ty));
            }
            (_, Some(p), _) => {
                let held = program_cell(p, |slot| sources.cell(chunk, slot, r))?;
                acc.accumulate(held.as_ref().map(|c| &c[..]), Some(ty));
            }
            _ => acc.accumulate(input.slot.and_then(|slot| sources.cell(chunk, slot, r)), Some(ty)),
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every condition here is worked out over cells; one whose parse
    /// changes shape shows by name.
    #[test]
    fn the_usual_conditions_are_evaluated_over_cells() {
        let schema: Vec<SchemaField> = [
            ("a", DbType::I32),
            ("s", DbType::STRING),
            ("ts", DbType::DATETIME),
            ("plain", DbType::TIMESTAMP),
            ("d", DbType::DATE),
            ("n", DbType::DECIMAL),
            ("f", DbType::F64),
            ("r", DbType::F32),
            ("flag", DbType::BOOL),
        ]
        .into_iter()
        .enumerate()
        .map(|(i, (name, ty))| SchemaField::new(name.to_string(), ty.clone(), ty.get_size(), 0, i as u64, false))
        .collect();
        let refused: Vec<String> = [
            "a = 3",
            "3 < a",
            "a IS NULL",
            "a BETWEEN 1 AND 5",
            "a IN (1, 2, 3)",
            "a + 1 > 2",
            "s = 'x'",
            "s <> 'x'",
            "s IN ('x', 'y')",
            "s LIKE 'x%'",
            "s ILIKE 'x%'",
            "s ~ '^x'",
            "lower(s) = 'x'",
            "length(s) > 2",
            "coalesce(s, '') = ''",
            "ts >= '2024-06-01 00:00:00+00'",
            "ts >= '2024-06-01 00:00:00+00'::timestamptz",
            "ts < now()",
            "ts < now() - interval '1 day'",
            "ts::date = '2024-03-15'::date",
            "ts::date = CURRENT_DATE",
            "ts >= CURRENT_DATE",
            "ts >= date_trunc('month', now())",
            "extract(year FROM ts) = 2024",
            "plain >= '2024-06-01'",
            "plain < '2024-06-01 10:00:00'::timestamp",
            "d = '2024-03-15'",
            "d >= '2024-03-15'::date",
            "n > 1.5",
            "f < 10",
            "r = 2.5",
            "flag",
            "NOT flag",
            "flag IS TRUE",
            "flag IS NOT TRUE",
            "a IS DISTINCT FROM 3",
        ]
        .into_iter()
        .filter_map(|text| {
            let cond = match crate::core::rql::expr::parse_cond(text, &schema) {
                Ok(cond) => cond,
                Err(e) => return Some(format!("{text}: {e}")),
            };
            let mut slots = 0;
            Node::compile(&cond, &schema, &mut |_| {
                slots += 1;
                slots - 1
            })
            .is_none()
            .then(|| format!("{text}: {cond:?}"))
        })
        .collect();
        assert!(refused.is_empty(), "{}", refused.join("\n"));
    }

    /// A timestamp constant beside a column of the other kind is converted in
    /// the session's zone, and still compared in a loop where it can be.
    #[test]
    fn a_timestamp_constant_is_compared_in_the_sessions_zone() {
        use crate::core::statement_clock::{StatementClock, on_thread};
        let mut schema: Vec<SchemaField> = ["w", "p"]
            .into_iter()
            .enumerate()
            .map(|(i, name)| SchemaField::new(name.to_string(), DbType::DATETIME, 8, 0, i as u64, false))
            .collect();
        schema[1].without_time_zone = true;
        let compiled = |zone: &str, text: &str| {
            let zone = crate::core::session_zone::parse(zone).expect("a zone").0;
            on_thread(Some(StatementClock { zone, ..Default::default() }), || {
                let cond = crate::core::rql::expr::parse_cond(text, &schema).expect(text);
                match Node::compile(&cond, &schema, &mut |order| order as usize).expect(text) {
                    Node::Int { value, .. } => Some(value),
                    _ => None,
                }
            })
        };
        const HOUR: i128 = 3_600_000_000;
        let ten = crate::core::value_codec::parse_timestamp_local_us("2026-07-01 10:00").expect("a timestamp") as i128;
        let (stamp, instant) = ("'2026-07-01 10:00'::timestamp", "'2026-07-01 10:00+00'::timestamptz");
        for (zone, east) in [("UTC", 0), ("Europe/Sofia", 3)] {
            assert_eq!(compiled(zone, &format!("w >= {stamp}")), Some(ten - east * HOUR), "{zone}");
            assert_eq!(compiled(zone, &format!("{stamp} < w")), Some(ten - east * HOUR), "{zone}");
            assert_eq!(compiled(zone, &format!("p >= {stamp}")), Some(ten), "{zone}");
            assert_eq!(compiled(zone, &format!("w >= {instant}")), Some(ten), "{zone}");
        }
        assert_eq!(compiled("UTC", &format!("p >= {instant}")), Some(ten));
        assert_eq!(compiled("Europe/Sofia", &format!("p >= {instant}")), None, "the column is converted");
    }
}
