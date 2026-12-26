//! A `NUMERIC` aggregate argument worked out once per statement.
//!
//! `sum(price * (1 - discount))` evaluates its argument on every row, and the
//! evaluator ([`crate::core::rql::expr::pg_numeric`]) walks the expression
//! tree each time: it asks each node's type again, finds each column in the
//! row by its id, copies each cell and each constant into a fresh buffer, and
//! builds the result cell on the heap. On TPC-H Q1 that walk was a third of
//! the statement.
//!
//! [`NumericProgram`] is the same computation with everything that does not
//! depend on the row decided ahead: the tree flattened into steps, the
//! constants read, every column a slot number. It covers what `pg_numeric`
//! computes over `NUMERIC` and integer columns, written constants and
//! `+ - * / %`; anything else has no program and is evaluated as before.
//! Each step is `pg_numeric`'s own arithmetic ([`PgNum`]) in its order, so a
//! value, a NULL and an error are the ones it gives.

use smallvec::SmallVec;

use crate::core::db_type::DbType;
use crate::core::row::schema::SchemaField;
use crate::core::rql::expr::{ArithOp, Expr, Value};
use crate::core::rql::pg_numeric::PgNum;
use crate::core::value_codec::DECIMAL_SCALE;

/// 0: not decided yet (the environment is asked), 1: on, 2: off.
static ENABLED: cacheguard::CacheGuard<std::sync::atomic::AtomicU8> =
    cacheguard::CacheGuard::new(std::sync::atomic::AtomicU8::new(0));

/// Whether an aggregate's `NUMERIC` argument runs as a program. On, unless
/// the server was started with `RDB_AGG_PROGRAMS=0`: every argument is then
/// evaluated from its expression on each row, as before.
pub fn enabled() -> bool {
    use std::sync::atomic::Ordering;
    match ENABLED.load(Ordering::Relaxed) {
        1 => true,
        2 => false,
        _ => {
            let on = std::env::var_os("RDB_AGG_PROGRAMS").is_none_or(|v| v != "0");
            ENABLED.store(if on { 1 } else { 2 }, Ordering::Relaxed);
            on
        }
    }
}

/// Turns the programs on or off for the whole process.
pub fn set_enabled(on: bool) {
    ENABLED.store(if on { 1 } else { 2 }, std::sync::atomic::Ordering::Relaxed);
}

/// A column a program reads: where its cell is, and where its NULL flag is.
#[derive(Debug, Clone, Copy)]
struct Source {
    slot: usize,
    /// The slot of the column's `__null_` companion, when the argument's
    /// schema has one: a set flag is a NULL, as `expr::column_value` reads it.
    flag: Option<usize>,
}

#[derive(Debug, Clone)]
enum Step {
    Const(PgNum),
    /// A `NUMERIC` column, at its declared scale (`None`: unconstrained).
    Decimal(Source, Option<u32>),
    /// An integer column of this type.
    Int(Source, DbType),
    Op(ArithOp),
}

/// What a program gives for one row.
pub(crate) enum Outcome {
    Value(PgNum),
    /// A value past what a [`PgNum`] holds, as `pg_numeric` computes it.
    Wide(crate::core::rql::wide_numeric::AnyNum),
    Null,
    /// A cell that is not the column's own form (another width). The
    /// expression's evaluator decides what such a row gives.
    Unread,
}

/// What a program needs of a column to read it from a scan's cells.
pub(crate) enum CellKind {
    /// Sixteen bytes: a `NUMERIC` at its column's scale.
    Decimal,
    /// An integer of this many bytes.
    Int(usize),
    /// A NULL flag.
    Flag,
}

#[derive(Debug, Clone)]
pub(crate) struct NumericProgram {
    /// The expression in postfix order: operands, then their operator.
    steps: Vec<Step>,
}

/// A step before its columns have slots.
enum Draft {
    Const(PgNum),
    Decimal(u64, Option<u64>, Option<u32>),
    Int(u64, Option<u64>, DbType),
    Op(ArithOp),
}

fn integer(t: &DbType) -> bool {
    matches!(
        t,
        DbType::I8 | DbType::I16 | DbType::I32 | DbType::I64 | DbType::U8 | DbType::U16 | DbType::U32 | DbType::U64
    )
}

/// A `NUMERIC` cell as `pg_numeric` reads it: sixteen bytes at `declared`
/// places (the engine's, trimmed to the value's own, when nothing declared
/// them), or seventeen carrying its own.
#[inline]
fn decimal(bytes: &[u8], declared: Option<u32>) -> Option<PgNum> {
    match crate::core::value_codec::split_decimal_cell(bytes)? {
        (m, Some(own)) => PgNum::new(m, own),
        (m, None) => match declared {
            Some(s) => PgNum::new(m, s),
            None => Some(PgNum::trimmed(m, DECIMAL_SCALE)),
        },
    }
}

fn draft(expr: &Expr, schema: &[SchemaField], out: &mut Vec<Draft>) -> Option<()> {
    crate::core::stack_limit::must();
    match expr {
        Expr::Literal { bytes, db_type: DbType::DECIMAL } => out.push(Draft::Const(decimal(bytes, None)?)),
        Expr::Literal { bytes, db_type } if integer(db_type) => {
            let value = Value::Data { bytes: bytes.clone(), db_type: db_type.clone() };
            out.push(Draft::Const(PgNum::int(crate::core::rql::expr::as_i64(&value)? as i128)));
        }
        Expr::Column(field) => {
            let flag = crate::core::rql::nullable::flag_field(&field.name, schema).map(|f| f.write_order);
            if field.db_type == DbType::DECIMAL {
                out.push(Draft::Decimal(field.write_order, flag, field.scale));
            } else if integer(&field.db_type) {
                out.push(Draft::Int(field.write_order, flag, field.db_type.clone()));
            } else {
                return None;
            }
        }
        // Integer arithmetic is the engine's own (`pg_numeric` hands it to
        // `eval`): not this program's.
        Expr::Arith(..) if crate::core::rql::expr::integer_typed(expr) => return None,
        Expr::Arith(l, op, r) => {
            draft(l, schema, out)?;
            draft(r, schema, out)?;
            out.push(Draft::Op(*op));
        }
        _ => return None,
    }
    Some(())
}

impl NumericProgram {
    /// The program for `expr`, an aggregate argument declared `NUMERIC` and
    /// read against `schema`, or `None` when it is not one this covers.
    /// `slot_of` gives the slot a column's cell is read from, by the
    /// column's write order.
    pub(crate) fn compile(
        expr: &Expr,
        schema: &[SchemaField],
        slot_of: &mut dyn FnMut(u64) -> usize,
    ) -> Option<Self> {
        if crate::core::rql::expr::static_type(expr) != DbType::DECIMAL {
            return None;
        }
        let mut drafts = Vec::new();
        draft(expr, schema, &mut drafts)?;
        let mut source = |column: u64, flag: Option<u64>| Source { slot: slot_of(column), flag: flag.map(&mut *slot_of) };
        let steps = drafts
            .into_iter()
            .map(|d| match d {
                Draft::Const(v) => Step::Const(v),
                Draft::Decimal(column, flag, scale) => Step::Decimal(source(column, flag), scale),
                Draft::Int(column, flag, ty) => Step::Int(source(column, flag), ty),
                Draft::Op(op) => Step::Op(op),
            })
            .collect();
        Some(NumericProgram { steps })
    }

    /// Every slot the program reads, and what it must hold for the program
    /// to read it from cells without meeting [`Outcome::Unread`].
    pub(crate) fn cells(&self) -> impl Iterator<Item = (usize, CellKind)> + '_ {
        self.steps.iter().flat_map(|step| {
            let (source, kind) = match step {
                Step::Decimal(source, _) => (Some(*source), CellKind::Decimal),
                Step::Int(source, ty) => (Some(*source), CellKind::Int(ty.get_size() as usize)),
                Step::Const(_) | Step::Op(_) => (None, CellKind::Flag),
            };
            let value = source.map(|s| (s.slot, kind));
            let flag = source.and_then(|s| s.flag).map(|slot| (slot, CellKind::Flag));
            value.into_iter().chain(flag)
        })
    }

    /// The slots of the NULL flags of every column the program reads. An
    /// argument built of columns, constants and arithmetic is NULL for a
    /// row exactly when one of these is set.
    pub(crate) fn flag_slots(&self) -> impl Iterator<Item = usize> + '_ {
        self.steps.iter().filter_map(|step| match step {
            Step::Decimal(source, _) | Step::Int(source, _) => source.flag,
            Step::Const(_) | Step::Op(_) => None,
        })
    }

    /// The slots of the columns the program reads, their flags left out.
    pub(crate) fn value_slots(&self) -> impl Iterator<Item = usize> + '_ {
        self.steps.iter().filter_map(|step| match step {
            Step::Decimal(source, _) | Step::Int(source, _) => Some(source.slot),
            Step::Const(_) | Step::Op(_) => None,
        })
    }

    /// The argument for every row of a chunk at once: sixteen-byte integers
    /// end to end and the one scale they are all at, worked out a column at
    /// a time by `rasterizeddb_asm::arith`. `column` gives a slot's cells
    /// for the whole chunk, `rows` of them end to end.
    ///
    /// `None` when the program is not one whose every value has the same
    /// scale whatever the row (a `NUMERIC` column with no declared scale, a
    /// division), when a column is not in the width its type is stored at,
    /// or when some row did not come out exactly. That last case includes
    /// every row [`Self::run`] would raise an error for or answer by
    /// trimming zeros, so the caller runs the rows one at a time and gets
    /// from each what it always gave. A row with a NULL operand has a value
    /// here that means nothing: the caller reads the flags
    /// ([`Self::flag_slots`]) first.
    pub(crate) fn run_columns<'c>(&self, rows: usize, column: impl Fn(usize) -> Option<&'c [u8]>) -> Option<(Vec<u8>, u32)> {
        use crate::core::rql::pg_numeric::MAX_SCALE;
        use rasterizeddb_asm::arith;
        if rows == 0 || !crate::simds::cpu::kernels_enabled() {
            return None;
        }
        let simd = crate::simds::cpu::kernels();
        enum Item {
            Const(PgNum),
            Column(Vec<u8>, u32),
        }
        let pow10 = |n: u32| 10i128.checked_pow(n);
        // `item` at `scale` places, which are at least its own.
        let at = |item: Item, scale: u32| -> Option<Item> {
            Some(match item {
                Item::Const(v) if v.s == scale => Item::Const(v),
                Item::Const(v) => Item::Const(PgNum::new(v.m.checked_mul(pow10(scale - v.s)?)?, scale)?),
                Item::Column(cells, s) if s == scale => Item::Column(cells, s),
                Item::Column(cells, s) => {
                    let mut out = vec![0u8; cells.len()];
                    if !arith::mul_i128_value(simd, &cells, pow10(scale - s)?, &mut out) {
                        return None;
                    }
                    Item::Column(out, scale)
                }
            })
        };
        let filled = |v: i128| -> Vec<u8> { v.to_le_bytes().repeat(rows) };
        let mut stack: SmallVec<[Item; 8]> = SmallVec::new();
        for step in &self.steps {
            match step {
                Step::Const(v) => stack.push(Item::Const(*v)),
                Step::Decimal(source, scale) => {
                    let cells = column(source.slot)?;
                    let scale = (*scale)?;
                    if cells.len() != rows * 16 || scale > MAX_SCALE {
                        return None;
                    }
                    stack.push(Item::Column(cells.to_vec(), scale));
                }
                Step::Int(source, ty) => {
                    let cells = column(source.slot)?;
                    let mut wide = Vec::with_capacity(rows * 16);
                    macro_rules! widen {
                        ($ty:ty) => {{
                            const W: usize = std::mem::size_of::<$ty>();
                            if cells.len() != rows * W {
                                return None;
                            }
                            for cell in cells.chunks_exact(W) {
                                let v = <$ty>::from_le_bytes(cell.try_into().expect("one cell")) as i128;
                                wide.extend_from_slice(&v.to_le_bytes());
                            }
                        }};
                    }
                    match ty {
                        DbType::I8 => widen!(i8),
                        DbType::I16 => widen!(i16),
                        DbType::I32 => widen!(i32),
                        DbType::I64 => widen!(i64),
                        DbType::U8 => widen!(u8),
                        DbType::U16 => widen!(u16),
                        DbType::U32 => widen!(u32),
                        // A `U64` past an `i64` is not a value `run` reads.
                        _ => return None,
                    }
                    stack.push(Item::Column(wide, 0));
                }
                Step::Op(op) => {
                    let (b, a) = (stack.pop()?, stack.pop()?);
                    let scale_of = |item: &Item| match item {
                        Item::Const(v) => v.s,
                        Item::Column(_, s) => *s,
                    };
                    let result = match op {
                        ArithOp::Add | ArithOp::Sub => {
                            let scale = scale_of(&a).max(scale_of(&b));
                            let subtract = matches!(op, ArithOp::Sub);
                            match (at(a, scale)?, at(b, scale)?) {
                                (Item::Const(x), Item::Const(y)) => Item::Const(if subtract { x.sub(y)? } else { x.add(y)? }),
                                (Item::Column(x, _), Item::Const(y)) => {
                                    let mut out = vec![0u8; x.len()];
                                    let exact = if subtract {
                                        arith::sub_i128_value(simd, &x, y.m, &mut out)
                                    } else {
                                        arith::add_i128_value(simd, &x, y.m, &mut out)
                                    };
                                    if !exact {
                                        return None;
                                    }
                                    Item::Column(out, scale)
                                }
                                (x, Item::Column(y, _)) => {
                                    // A constant on the left of a column:
                                    // added the other way round, or spread
                                    // into a column to be subtracted from.
                                    let mut out = vec![0u8; y.len()];
                                    let exact = match x {
                                        Item::Const(x) if !subtract => arith::add_i128_value(simd, &y, x.m, &mut out),
                                        Item::Const(x) => arith::sub_i128(simd, &filled(x.m), &y, &mut out),
                                        Item::Column(x, _) if subtract => arith::sub_i128(simd, &x, &y, &mut out),
                                        Item::Column(x, _) => arith::add_i128(simd, &x, &y, &mut out),
                                    };
                                    if !exact {
                                        return None;
                                    }
                                    Item::Column(out, scale)
                                }
                            }
                        }
                        ArithOp::Mul => {
                            let scale = scale_of(&a).checked_add(scale_of(&b)).filter(|s| *s <= MAX_SCALE)?;
                            match (a, b) {
                                // `mul` may answer past an `i128` by trimming:
                                // only its plain product is this one.
                                (Item::Const(x), Item::Const(y)) => Item::Const(PgNum::new(x.m.checked_mul(y.m)?, scale)?),
                                (Item::Column(x, _), Item::Const(y)) | (Item::Const(y), Item::Column(x, _)) => {
                                    let mut out = vec![0u8; x.len()];
                                    if !arith::mul_i128_value(simd, &x, y.m, &mut out) {
                                        return None;
                                    }
                                    Item::Column(out, scale)
                                }
                                (Item::Column(x, _), Item::Column(y, _)) => {
                                    let mut out = vec![0u8; x.len()];
                                    if !arith::mul_i128(simd, &x, &y, &mut out) {
                                        return None;
                                    }
                                    Item::Column(out, scale)
                                }
                            }
                        }
                        // A quotient's scale is each row's own.
                        ArithOp::Div | ArithOp::Rem => return None,
                    };
                    stack.push(result);
                }
            }
        }
        match (stack.pop(), stack.is_empty()) {
            (Some(Item::Column(cells, scale)), true) => Some((cells, scale)),
            _ => None,
        }
    }

    /// [`Self::run`] in either form of `numeric`, for a row whose value
    /// leaves the fast one.
    #[cold]
    fn run_wide<'c>(&self, cell: &impl Fn(usize) -> Option<&'c [u8]>) -> Result<Outcome, String> {
        use crate::core::rql::wide_numeric::{AnyNum, read_cell};
        let mut stack: Vec<Option<AnyNum>> = Vec::new();
        let read = |source: &Source| -> Option<&'c [u8]> {
            if source.flag.and_then(cell).is_some_and(crate::core::rql::nullable::flag_is_set) {
                return None;
            }
            cell(source.slot)
        };
        for step in &self.steps {
            match step {
                Step::Const(v) => stack.push(Some(AnyNum::N(*v))),
                Step::Decimal(source, scale) => match read(source) {
                    None => stack.push(None),
                    Some(bytes) => match read_cell(bytes, *scale) {
                        Some(v) => stack.push(Some(v)),
                        None => return Ok(Outcome::Unread),
                    },
                },
                Step::Int(source, ty) => match read(source) {
                    None => stack.push(None),
                    Some(bytes) => match crate::core::rql::expr::as_i64_bytes(ty, bytes) {
                        Some(v) => stack.push(Some(AnyNum::N(PgNum::int(v as i128)))),
                        None => return Ok(Outcome::Unread),
                    },
                },
                Step::Op(op) => {
                    let (Some(b), Some(a)) = (stack.pop(), stack.pop()) else {
                        return Err("an aggregate argument's program is malformed".to_string());
                    };
                    let (Some(a), Some(b)) = (a, b) else {
                        stack.push(None);
                        continue;
                    };
                    stack.push(Some(match op {
                        ArithOp::Add => a.add(&b)?,
                        ArithOp::Sub => a.sub(&b)?,
                        ArithOp::Mul => a.mul(&b)?,
                        ArithOp::Div => a.div(&b)?,
                        ArithOp::Rem => a.rem(&b)?,
                    }));
                }
            }
        }
        Ok(match stack.pop() {
            Some(Some(AnyNum::N(v))) => Outcome::Value(v),
            Some(Some(v)) => Outcome::Wide(v),
            Some(None) => Outcome::Null,
            None => return Err("an aggregate argument's program is empty".to_string()),
        })
    }

    /// The argument's value for one row. `cell` gives a slot's bytes, or
    /// `None` when the row has no value there (absent, or typed NULL).
    #[inline]
    pub(crate) fn run<'c>(&self, cell: impl Fn(usize) -> Option<&'c [u8]>) -> Result<Outcome, String> {
        let mut stack: SmallVec<[Option<PgNum>; 8]> = SmallVec::new();
        // The column's value: `None` for a NULL.
        let read = |source: &Source| -> Option<&'c [u8]> {
            if source.flag.and_then(&cell).is_some_and(crate::core::rql::nullable::flag_is_set) {
                return None;
            }
            cell(source.slot)
        };
        for step in &self.steps {
            match step {
                Step::Const(v) => stack.push(Some(*v)),
                Step::Decimal(source, scale) => match read(source) {
                    None => stack.push(None),
                    Some(bytes) => match decimal(bytes, *scale) {
                        Some(v) => stack.push(Some(v)),
                        None => return Ok(Outcome::Unread),
                    },
                },
                Step::Int(source, ty) => match read(source) {
                    None => stack.push(None),
                    Some(bytes) => match crate::core::rql::expr::as_i64_bytes(ty, bytes) {
                        Some(v) => stack.push(Some(PgNum::int(v as i128))),
                        None => return Ok(Outcome::Unread),
                    },
                },
                Step::Op(op) => {
                    let (Some(b), Some(a)) = (stack.pop(), stack.pop()) else {
                        return Err("an aggregate argument's program is malformed".to_string());
                    };
                    let (Some(a), Some(b)) = (a, b) else {
                        stack.push(None);
                        continue;
                    };
                    // `wide_numeric::AnyNum`'s fast form, so a value is the
                    // one `pg_numeric` gives: past it, the row is computed
                    // wide.
                    let value = match op {
                        ArithOp::Add => a.add(b),
                        ArithOp::Sub => a.sub(b),
                        ArithOp::Mul => {
                            (a.s + b.s <= crate::core::rql::pg_numeric::MAX_SCALE).then(|| a.m.checked_mul(b.m)).flatten().map(|m| PgNum { m, s: a.s + b.s })
                        }
                        ArithOp::Div => {
                            let v = a.div(b).map_err(str::to_string)?;
                            v.filter(|_| crate::core::rql::pg_numeric::select_div_scale(a, b) <= crate::core::rql::pg_numeric::MAX_SCALE)
                        }
                        ArithOp::Rem => a.rem(b).map_err(str::to_string)?,
                    };
                    match value {
                        Some(v) => stack.push(Some(v)),
                        None => return self.run_wide(&cell),
                    }
                }
            }
        }
        Ok(match stack.pop() {
            Some(Some(v)) => Outcome::Value(v),
            Some(None) => Outcome::Null,
            None => return Err("an aggregate argument's program is empty".to_string()),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::row::row::{Column, Row};
    use crate::memory_pool::MEMORY_POOL;

    fn mb(bytes: &[u8]) -> crate::memory_pool::MemoryBlock {
        let mut m = MEMORY_POOL.acquire(bytes.len());
        if !bytes.is_empty() {
            m.into_slice_mut().copy_from_slice(bytes);
        }
        m
    }

    fn field(name: &str, ty: DbType, write_order: u64, scale: Option<u32>) -> SchemaField {
        let mut f = SchemaField::new(name.to_string(), ty.clone(), ty.get_size(), 0, write_order, false);
        f.scale = scale;
        f
    }

    /// The columns: two NUMERICs of declared scales, one unconstrained, and
    /// integers signed and not; each with a NULL flag at its id + 100.
    fn schema() -> Vec<SchemaField> {
        let columns = [
            ("a", DbType::DECIMAL, Some(2)),
            ("b", DbType::DECIMAL, Some(4)),
            ("u", DbType::DECIMAL, None),
            ("i", DbType::I32, None),
            ("l", DbType::I64, None),
            ("w", DbType::U64, None),
            ("t", DbType::I8, None),
        ];
        let mut fields = Vec::new();
        for (at, (name, ty, scale)) in columns.into_iter().enumerate() {
            fields.push(field(name, ty, at as u64, scale));
            fields.push(field(&format!("__null_{name}"), DbType::BOOL, 100 + at as u64, None));
        }
        fields
    }

    /// A row of small values, zeros among them, a tenth of them NULL by
    /// flag and a tenth by type.
    fn row(rng: &mut fastrand::Rng, schema: &[SchemaField]) -> Row {
        let mut columns: crate::core::row::row::RowColumns = smallvec::SmallVec::new();
        for f in schema.iter().filter(|f| f.write_order < 100) {
            let v = match rng.u8(..6) {
                0 => 0i64,
                1 => rng.i64(-3..4),
                2 => rng.i64(-2_000_000_000..2_000_000_000),
                _ => rng.i64(-500..500),
            };
            let bytes = match f.db_type {
                DbType::DECIMAL => (v as i128).to_le_bytes().to_vec(),
                DbType::I32 => (v as i32).to_le_bytes().to_vec(),
                DbType::I64 => v.to_le_bytes().to_vec(),
                DbType::U64 => v.unsigned_abs().to_le_bytes().to_vec(),
                _ => (v as i8).to_le_bytes().to_vec(),
            };
            let (flagged, typed) = match rng.u8(..10) {
                0 => (true, false),
                1 => (false, true),
                _ => (false, false),
            };
            columns.push(Column {
                schema_id: f.write_order as u32,
                data: mb(&bytes),
                column_type: if typed { DbType::NULL } else { f.db_type.clone() },
            });
            columns.push(Column { schema_id: 100 + f.write_order as u32, data: mb(&[u8::from(flagged)]), column_type: DbType::BOOL });
        }
        Row { position: 0, columns, length: 0 }
    }

    fn expression(rng: &mut fastrand::Rng, schema: &[SchemaField], depth: u32) -> Expr {
        if depth == 0 || rng.u8(..4) == 0 {
            return match rng.u8(..4) {
                0 => Expr::Literal {
                    bytes: crate::core::value_codec::decimal_cell_with_scale(rng.i64(-300..300) as i128, rng.u32(..5)),
                    db_type: DbType::DECIMAL,
                },
                1 => Expr::Literal { bytes: rng.i32(-3..4).to_le_bytes().to_vec(), db_type: DbType::I32 },
                _ => {
                    let columns: Vec<&SchemaField> = schema.iter().filter(|f| f.write_order < 100).collect();
                    Expr::Column(columns[rng.usize(..columns.len())].clone())
                }
            };
        }
        let op = [ArithOp::Add, ArithOp::Sub, ArithOp::Mul, ArithOp::Mul, ArithOp::Div, ArithOp::Rem][rng.usize(..6)];
        Expr::Arith(Box::new(expression(rng, schema, depth - 1)), op, Box::new(expression(rng, schema, depth - 1)))
    }

    /// A chunk's arguments worked out a column at a time are each row's
    /// own: the same value at the same scale wherever no operand is NULL.
    #[test]
    fn a_chunk_in_columns_gives_each_rows_value() {
        let schema = schema();
        let (mut chunks, mut values, mut left_to_rows) = (0usize, 0usize, 0usize);
        for seed in 0..4000u64 {
            let mut rng = fastrand::Rng::with_seed(seed);
            let depth = rng.u32(1..4);
            let expr = expression(&mut rng, &schema, depth);
            let mut wanted: Vec<u64> = Vec::new();
            let mut slot_of = |write_order: u64| match wanted.iter().position(|w| *w == write_order) {
                Some(at) => at,
                None => {
                    wanted.push(write_order);
                    wanted.len() - 1
                }
            };
            let Some(program) = NumericProgram::compile(&expr, &schema, &mut slot_of) else { continue };
            let rows = rng.usize(1..40);
            // Small values, so most chunks are exact; a wide one now and
            // then, so some are not.
            let wide = rng.u8(..8) == 0;
            let columns: Vec<(Vec<u8>, usize)> = wanted
                .iter()
                .map(|wo| {
                    if *wo >= 100 {
                        return ((0..rows).map(|_| u8::from(rng.u8(..10) == 0)).collect(), 1);
                    }
                    let f = schema.iter().find(|f| f.write_order == *wo).expect("a column");
                    let mut cells = Vec::new();
                    for _ in 0..rows {
                        let v = if wide && rng.u8(..4) == 0 { rng.i64(..) } else { rng.i64(-500..500) };
                        match f.db_type {
                            DbType::DECIMAL if wide => cells.extend(((v as i128) << 50).to_le_bytes()),
                            DbType::DECIMAL => cells.extend((v as i128).to_le_bytes()),
                            DbType::I32 => cells.extend((v as i32).to_le_bytes()),
                            DbType::I64 => cells.extend(v.to_le_bytes()),
                            DbType::U64 => cells.extend(v.unsigned_abs().to_le_bytes()),
                            _ => cells.extend((v as i8).to_le_bytes()),
                        }
                    }
                    let width = cells.len() / rows;
                    (cells, width)
                })
                .collect();
            let Some((cells, scale)) = program.run_columns(rows, |slot| Some(columns[slot].0.as_slice())) else {
                left_to_rows += 1;
                continue;
            };
            chunks += 1;
            assert_eq!(cells.len(), rows * 16, "seed {seed}");
            for r in 0..rows {
                let cell = |slot: usize| {
                    let (bytes, width) = &columns[slot];
                    Some(&bytes[r * width..(r + 1) * width])
                };
                let null = program.flag_slots().any(|slot| cell(slot).is_some_and(crate::core::rql::nullable::flag_is_set));
                match program.run(cell) {
                    Ok(Outcome::Null) => assert!(null, "seed {seed} row {r}: {expr:?}"),
                    Ok(Outcome::Value(v)) => {
                        assert!(!null, "seed {seed} row {r}");
                        let ours = PgNum { m: i128::from_le_bytes(cells[r * 16..(r + 1) * 16].try_into().unwrap()), s: scale };
                        assert_eq!(ours, v, "seed {seed} row {r}: {expr:?}");
                        values += 1;
                    }
                    // A row that fails by itself is only ever a NULL row's
                    // placeholder here: a chunk with such a value row is
                    // left to the rows.
                    Err(e) => assert!(null, "seed {seed} row {r}: {e}: {expr:?}"),
                    Ok(Outcome::Unread) => panic!("seed {seed} row {r}: unread"),
                    Ok(Outcome::Wide(w)) => panic!("seed {seed} row {r}: a wide value {w:?} in a chunk the columns ran"),
                }
            }
        }
        assert!(chunks > 300 && values > 3000 && left_to_rows > 100, "{chunks} chunks, {values} values, {left_to_rows} left to rows");
    }

    /// Over generated expressions and rows, a program gives what the
    /// evaluator gives: the same cell, a NULL for a NULL, the same error.
    #[test]
    fn a_program_gives_what_the_expression_evaluates_to() {
        let schema = schema();
        let (mut programs, mut values, mut nulls, mut errors, mut declined) = (0, 0, 0, 0, 0);
        for seed in 0..3000u64 {
            let mut rng = fastrand::Rng::with_seed(seed);
            let depth = rng.u32(1..5);
            let expr = expression(&mut rng, &schema, depth);
            let mut wanted: Vec<u64> = Vec::new();
            let mut slot_of = |write_order: u64| match wanted.iter().position(|w| *w == write_order) {
                Some(at) => at,
                None => {
                    wanted.push(write_order);
                    wanted.len() - 1
                }
            };
            let Some(program) = NumericProgram::compile(&expr, &schema, &mut slot_of) else {
                declined += 1;
                continue;
            };
            programs += 1;
            for _ in 0..20 {
                let row = row(&mut rng, &schema);
                let cell = |slot: usize| {
                    row.columns
                        .iter()
                        .find(|c| c.schema_id as u64 == wanted[slot])
                        .filter(|c| c.column_type != DbType::NULL)
                        .map(|c| c.data.into_slice())
                };
                let expected = crate::core::rql::expr::eval_aggregate_argument(&expr, &row, &schema);
                match (program.run(cell), expected) {
                    (Ok(Outcome::Value(v)), Ok(Value::Data { bytes, db_type })) => {
                        assert_eq!(db_type, DbType::DECIMAL, "seed {seed}");
                        assert_eq!(v.to_cell_array().as_slice(), bytes.as_slice(), "seed {seed}: {expr:?}");
                        assert_eq!(v.to_cell(), bytes, "seed {seed}");
                        values += 1;
                    }
                    (Ok(Outcome::Wide(w)), Ok(Value::Data { bytes, .. })) => {
                        assert_eq!(w.to_cell(), bytes, "seed {seed}: {expr:?}");
                        values += 1;
                    }
                    (Ok(Outcome::Null), Ok(Value::Null)) => nulls += 1,
                    (Err(ours), Err(theirs)) => {
                        assert_eq!(ours, theirs, "seed {seed}: {expr:?}");
                        errors += 1;
                    }
                    (ours, theirs) => panic!(
                        "seed {seed}: {expr:?}: the program gave {}, the expression {theirs:?}",
                        match ours {
                            Ok(Outcome::Value(v)) => format!("{v:?}"),
                            Ok(Outcome::Null) => "NULL".to_string(),
                            Ok(Outcome::Unread) => "an unread cell".to_string(),
                            Ok(Outcome::Wide(w)) => format!("{w:?}"),
                            Err(e) => format!("the error {e}"),
                        }
                    ),
                }
            }
        }
        // Every outcome was met, and some expressions have no program
        // (integer arithmetic of their own, or no NUMERIC in them).
        assert!(programs > 1000 && declined > 100, "{programs} programs, {declined} declined");
        assert!(values > 5000 && nulls > 2000 && errors > 500, "{values} values, {nulls} NULLs, {errors} errors");
    }

    /// A cell of another width than the column's is not the program's to
    /// read; the columns it names are what a cell scan must hold.
    #[test]
    fn a_cell_of_another_width_is_left_to_the_expression() {
        let schema = schema();
        let expr = Expr::Arith(
            Box::new(Expr::Column(schema[0].clone())),
            ArithOp::Mul,
            Box::new(Expr::Column(schema[6].clone())),
        );
        let mut wanted: Vec<u64> = Vec::new();
        let mut slot_of = |write_order: u64| {
            wanted.push(write_order);
            wanted.len() - 1
        };
        let program = NumericProgram::compile(&expr, &schema, &mut slot_of).expect("a NUMERIC times an integer");
        assert_eq!(wanted, vec![0, 100, 3, 103]);
        let kinds: Vec<(usize, usize)> = program
            .cells()
            .map(|(slot, kind)| {
                (slot, match kind {
                    CellKind::Decimal => 16,
                    CellKind::Int(width) => width,
                    CellKind::Flag => 0,
                })
            })
            .collect();
        assert_eq!(kinds, vec![(0, 16), (1, 0), (2, 4), (3, 0)]);
        let unset = [0u8];
        let run = |a: &'static [u8], i: &'static [u8]| {
            program.run(|slot| match slot {
                0 => Some(a),
                2 => Some(i),
                _ => Some(&unset[..]),
            })
        };
        let six = 6i128.to_le_bytes();
        let six: &'static [u8] = Box::leak(Box::new(six));
        assert!(matches!(run(six, &[7, 0, 0, 0]), Ok(Outcome::Value(PgNum { m: 42, s: 2 }))));
        assert!(matches!(run(&six[..15], &[7, 0, 0, 0]), Ok(Outcome::Unread)));
        assert!(matches!(run(six, &[7, 0, 0]), Ok(Outcome::Unread)));
    }
}
