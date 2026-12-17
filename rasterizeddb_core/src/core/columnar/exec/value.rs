//! Values and vectors of the columnar engine.
//!
//! Every value is computed in one of seven types ([`Ty`]); each column also
//! keeps the storage type ([`DbType`]) its cells go out as, so an answer's
//! cells are what the row executor would have sent for the same column.
//! A DECIMAL is the engine's fixed-point `i128` at scale 9
//! (`value_codec::DECIMAL_SCALE`), a DATE days since 2000-01-01, a
//! TIMESTAMP microseconds since 1970-01-01 (the row format's own).

use crate::core::columnar::types::{self, Class};
use crate::core::db_type::DbType;
use crate::simds::cpu::kernels;
use rasterizeddb_asm::bytes::Strings;
use rasterizeddb_asm::vec64;
use std::borrow::Cow;
use std::sync::Arc;

pub const DEC_SCALE: u32 = 9;
pub const DEC_ONE: i128 = 1_000_000_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Ty {
    Bool,
    Int,
    Dec,
    F64,
    Date,
    Ts,
    Str,
}

impl Ty {
    pub fn numeric(self) -> bool {
        matches!(self, Ty::Int | Ty::Dec | Ty::F64)
    }

    /// The storage type a computed value of this type goes out as.
    pub fn db(self) -> DbType {
        match self {
            Ty::Bool => DbType::BOOL,
            Ty::Int => DbType::I64,
            Ty::Dec => DbType::DECIMAL,
            Ty::F64 => DbType::F64,
            Ty::Date => DbType::DATE,
            Ty::Ts => DbType::TIMESTAMP,
            Ty::Str => DbType::STRING,
        }
    }
}

/// The engine type a stored column is computed in, or `None` for a type the
/// engine leaves to the row executor.
pub fn ty_of(db: &DbType) -> Option<Ty> {
    Some(match db {
        DbType::BOOL => Ty::Bool,
        DbType::I8 | DbType::I16 | DbType::I32 | DbType::I64 | DbType::U8 | DbType::U16 | DbType::U32 => Ty::Int,
        DbType::DECIMAL => Ty::Dec,
        DbType::F32 | DbType::F64 => Ty::F64,
        DbType::DATE => Ty::Date,
        DbType::TIMESTAMP | DbType::DATETIME => Ty::Ts,
        DbType::STRING | DbType::CHAR | DbType::BPCHAR(_) => Ty::Str,
        _ => return None,
    })
}

/// Whether strings of this storage type compare blank-padded (`char(n)`).
pub fn padded(db: &DbType) -> bool {
    matches!(db, DbType::BPCHAR(_) | DbType::CHAR)
}

/// Strings: offsets into one byte buffer, or codes into a dictionary that
/// batches share (`offsets` and `bytes` then unused).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct StrVec {
    offsets: Vec<u32>,
    bytes: Vec<u8>,
    dict: Option<(Arc<StrVec>, Vec<u32>)>,
    /// A dictionary in which a string may stand twice: a column that a
    /// join's rows share ([`Self::shared`]).
    repeats: bool,
}

impl StrVec {
    pub fn with_capacity(n: usize) -> StrVec {
        let mut offsets = Vec::with_capacity(n + 1);
        offsets.push(0);
        StrVec { offsets, bytes: Vec::new(), dict: None, repeats: false }
    }

    /// Strings written one after another in `bytes`, ending at `offsets`.
    pub fn plain(offsets: Vec<u32>, bytes: Vec<u8>) -> StrVec {
        StrVec { offsets, bytes, dict: None, repeats: false }
    }

    /// Row `i` is `values[codes[i]]`; every code is below `values.len()`
    /// `values` is itself plain, and holds no string twice.
    pub fn coded(values: Arc<StrVec>, codes: Vec<u32>) -> StrVec {
        debug_assert!(values.dict.is_none());
        StrVec { offsets: Vec::new(), bytes: Vec::new(), dict: Some((values, codes)), repeats: false }
    }

    fn recoded(&self, values: &Arc<StrVec>, codes: Vec<u32>) -> StrVec {
        StrVec { repeats: self.repeats, ..StrVec::coded(values.clone(), codes) }
    }

    /// This column for rows to be gathered from again and again: what is
    /// gathered names its strings instead of copying them.
    pub fn shared(self) -> StrVec {
        if self.dict.is_some() {
            return self;
        }
        let codes = (0..self.len() as u32).collect();
        StrVec { repeats: true, ..StrVec::coded(Arc::new(self), codes) }
    }

    /// The dictionary and each row's code, of a coded vector. Two codes may
    /// name equal strings when it [`Self::repeats`].
    pub fn dict(&self) -> Option<(&Arc<StrVec>, &[u32])> {
        self.dict.as_ref().map(|(d, c)| (d, &c[..]))
    }

    pub fn repeats(&self) -> bool {
        self.repeats
    }

    /// The strings' bytes and where each ends, of a plain vector whose
    /// first string starts at 0.
    pub fn cells(&self) -> Option<Strings<'_>> {
        if self.dict.is_some() || self.offsets.first() != Some(&0) {
            return None;
        }
        Strings::new(&self.bytes, &self.offsets[1..])
    }

    /// `f` of every row, asked once per distinct value where that is less.
    pub fn map_bool(&self, f: impl Fn(&[u8]) -> bool) -> Vec<bool> {
        match &self.dict {
            Some((d, codes)) if d.len() <= codes.len() => {
                let of: Vec<bool> = (0..d.len()).map(|i| f(d.get(i))).collect();
                codes.iter().map(|c| of[*c as usize]).collect()
            }
            _ => (0..self.len()).map(|i| f(self.get(i))).collect(),
        }
    }

    fn slice(&self, start: usize, len: usize) -> StrVec {
        if let Some((d, codes)) = &self.dict {
            return self.recoded(d, codes[start..start + len].to_vec());
        }
        let end = start + len;
        let (a, b) = (self.offsets[start], self.offsets[end]);
        StrVec::plain(self.offsets[start..=end].iter().map(|o| o - a).collect(), self.bytes[a as usize..b as usize].to_vec())
    }

    fn gather(&self, idx: &[u32]) -> StrVec {
        if let Some((d, codes)) = &self.dict {
            let mut out = vec![0u32; idx.len()];
            vec64::take_u32(kernels(), codes, idx, &mut out);
            return self.recoded(d, out);
        }
        let len: usize = idx.iter().map(|i| (self.offsets[*i as usize + 1] - self.offsets[*i as usize]) as usize).sum();
        let mut out = StrVec::with_capacity(idx.len());
        out.bytes.reserve(len);
        for &i in idx {
            out.push(self.get(i as usize));
        }
        out
    }

    fn append(&mut self, other: &StrVec) {
        if let (Some((a, x)), Some((b, y))) = (&mut self.dict, &other.dict)
            && Arc::ptr_eq(a, b)
        {
            x.extend_from_slice(y);
            return;
        }
        if other.dict.is_none() && !other.is_empty() {
            self.flatten();
            let (from, to) = (other.offsets[0], *other.offsets.last().unwrap());
            let at = self.bytes.len() as u32;
            fits(self.bytes.len() + (to - from) as usize);
            self.bytes.extend_from_slice(&other.bytes[from as usize..to as usize]);
            self.offsets.extend(other.offsets[1..].iter().map(|o| o - from + at));
            return;
        }
        for i in 0..other.len() {
            self.push(other.get(i));
        }
    }

    pub fn len(&self) -> usize {
        match &self.dict {
            Some((_, codes)) => codes.len(),
            None => self.offsets.len().saturating_sub(1),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[inline]
    pub fn get(&self, i: usize) -> &[u8] {
        if let Some((d, codes)) = &self.dict {
            let i = codes[i] as usize;
            return &d.bytes[d.offsets[i] as usize..d.offsets[i + 1] as usize];
        }
        &self.bytes[self.offsets[i] as usize..self.offsets[i + 1] as usize]
    }

    #[inline]
    pub fn push(&mut self, b: &[u8]) {
        if self.dict.is_some() || self.offsets.is_empty() {
            self.flatten();
        }
        fits(self.bytes.len() + b.len());
        self.bytes.extend_from_slice(b);
        self.offsets.push(self.bytes.len() as u32);
    }

    /// Makes this plain: its own strings, one after another.
    fn flatten(&mut self) {
        if self.dict.is_some() {
            let coded = std::mem::take(self);
            *self = StrVec::with_capacity(coded.len() + 1);
            for i in 0..coded.len() {
                self.push(coded.get(i));
            }
        }
        if self.offsets.is_empty() {
            self.offsets.push(0);
        }
    }
}

/// Stops a column of more text than its offsets count, instead of wrapping
/// them round to other rows' strings.
#[inline(always)]
fn fits(bytes: usize) {
    if bytes > u32::MAX as usize {
        too_much_text();
    }
}

#[cold]
fn too_much_text() -> ! {
    panic!("a column of more than 4 GiB of text in one batch")
}

#[derive(Clone, Debug, PartialEq)]
pub enum Data {
    Bool(Vec<bool>),
    /// Int, Date and Ts.
    I64(Vec<i64>),
    /// Dec.
    I128(Vec<i128>),
    /// Dec at a scale of its own, at most [`DEC_SCALE`]: a stored column's,
    /// or the exact result of arithmetic on such.
    D64(Vec<i64>, u32),
    F64(Vec<f64>),
    Str(StrVec),
}

impl Data {
    pub fn empty(ty: Ty, cap: usize) -> Data {
        match ty {
            Ty::Bool => Data::Bool(Vec::with_capacity(cap)),
            Ty::Int | Ty::Date | Ty::Ts => Data::I64(Vec::with_capacity(cap)),
            Ty::Dec => Data::I128(Vec::with_capacity(cap)),
            Ty::F64 => Data::F64(Vec::with_capacity(cap)),
            Ty::Str => Data::Str(StrVec::with_capacity(cap)),
        }
    }

    pub fn len(&self) -> usize {
        match self {
            Data::Bool(v) => v.len(),
            Data::I64(v) => v.len(),
            Data::I128(v) => v.len(),
            Data::D64(v, _) => v.len(),
            Data::F64(v) => v.len(),
            Data::Str(v) => v.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// `v[idx[i]]` for every `i`.
fn taken(v: &[i64], idx: &[u32]) -> Vec<i64> {
    let mut out = vec![0i64; idx.len()];
    vec64::take_i64(kernels(), v, idx, &mut out);
    out
}

/// What a decimal at `scale` places (at most [`DEC_SCALE`]) is multiplied
/// by to reach the engine's scale.
#[inline]
pub fn dec_mul(scale: u32) -> i128 {
    10i128.pow(DEC_SCALE - scale)
}

/// One column of a batch. `nulls[i]` is true where row `i` is NULL; `None`
/// when no row is.
#[derive(Clone, Debug, PartialEq)]
pub struct Col {
    pub ty: Ty,
    pub db: DbType,
    pub data: Data,
    pub nulls: Option<Vec<bool>>,
}

impl AsRef<Col> for Col {
    fn as_ref(&self) -> &Col {
        self
    }
}

impl Col {
    pub fn len(&self) -> usize {
        self.data.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[inline]
    pub fn is_null(&self, i: usize) -> bool {
        self.nulls.as_ref().is_some_and(|n| n[i])
    }

    /// This column, a narrow decimal one brought to `i128` at the engine's
    /// scale.
    pub fn wide(&self) -> Cow<'_, Col> {
        match &self.data {
            Data::D64(v, s) => {
                let m = dec_mul(*s);
                let data = Data::I128(v.iter().map(|x| *x as i128 * m).collect());
                Cow::Owned(Col { ty: self.ty, db: self.db.clone(), data, nulls: self.nulls.clone() })
            }
            _ => Cow::Borrowed(self),
        }
    }

    fn widen(&mut self) {
        if let Data::D64(v, s) = &self.data {
            let m = dec_mul(*s);
            self.data = Data::I128(v.iter().map(|x| *x as i128 * m).collect());
        }
    }

    pub fn scalar(&self, i: usize) -> Scalar {
        if self.is_null(i) {
            return Scalar::Null;
        }
        match &self.data {
            Data::Bool(v) => Scalar::Bool(v[i]),
            Data::I64(v) => Scalar::Int(v[i]),
            Data::I128(v) => Scalar::Dec(v[i]),
            Data::D64(v, s) => Scalar::Dec(v[i] as i128 * dec_mul(*s)),
            Data::F64(v) => Scalar::F64(v[i]),
            Data::Str(v) => Scalar::Str(v.get(i).to_vec()),
        }
    }

    /// A column of `n` copies of `s`.
    pub fn repeat(s: &Scalar, ty: Ty, db: DbType, n: usize) -> Col {
        let filled = |data: Data| Col { ty, db: db.clone(), data, nulls: None };
        match (s, ty) {
            (Scalar::Int(v), Ty::Int | Ty::Date | Ty::Ts) => return filled(Data::I64(vec![*v; n])),
            (Scalar::Dec(v), Ty::Dec) => return filled(Data::I128(vec![*v; n])),
            (Scalar::F64(v), Ty::F64) => return filled(Data::F64(vec![*v; n])),
            (Scalar::Bool(v), Ty::Bool) => return filled(Data::Bool(vec![*v; n])),
            _ => {}
        }
        let mut b = ColBuilder::new(ty, db, n);
        for _ in 0..n {
            b.push(s);
        }
        b.finish()
    }

    /// The rows `idx` names, in that order.
    pub fn gather(&self, idx: &[u32]) -> Col {
        let data = match &self.data {
            Data::Bool(v) => Data::Bool(idx.iter().map(|&i| v[i as usize]).collect()),
            Data::I64(v) => Data::I64(taken(v, idx)),
            Data::I128(v) => Data::I128(idx.iter().map(|&i| v[i as usize]).collect()),
            Data::D64(v, s) => Data::D64(taken(v, idx), *s),
            Data::F64(v) => Data::F64(idx.iter().map(|&i| v[i as usize]).collect()),
            Data::Str(v) => Data::Str(v.gather(idx)),
        };
        let nulls = self.nulls.as_ref().map(|n| idx.iter().map(|&i| n[i as usize]).collect::<Vec<bool>>());
        Col { ty: self.ty, db: self.db.clone(), data, nulls: nulls.filter(|n| n.iter().any(|x| *x)) }
    }

    /// Rows `start..start + len`, copied.
    pub fn slice(&self, start: usize, len: usize) -> Col {
        let end = start + len;
        let data = match &self.data {
            Data::Bool(v) => Data::Bool(v[start..end].to_vec()),
            Data::I64(v) => Data::I64(v[start..end].to_vec()),
            Data::I128(v) => Data::I128(v[start..end].to_vec()),
            Data::D64(v, s) => Data::D64(v[start..end].to_vec(), *s),
            Data::F64(v) => Data::F64(v[start..end].to_vec()),
            Data::Str(v) => Data::Str(v.slice(start, len)),
        };
        let nulls = self.nulls.as_ref().map(|n| n[start..end].to_vec()).filter(|n| n.iter().any(|x| *x));
        Col { ty: self.ty, db: self.db.clone(), data, nulls }
    }

    /// [`Self::gather`] where an index of `u32::MAX` is a NULL (an outer
    /// join's unmatched side).
    pub fn gather_opt(&self, idx: &[u32]) -> Col {
        let none: Vec<bool> = idx.iter().map(|i| *i == u32::MAX).collect();
        if !none.contains(&true) {
            return self.gather(idx);
        }
        if self.is_empty() {
            return Col::repeat(&Scalar::Null, self.ty, self.db.clone(), idx.len());
        }
        // Row 0's value stands under the NULL.
        let some: Vec<u32> = idx.iter().map(|i| if *i == u32::MAX { 0 } else { *i }).collect();
        let mut c = self.gather(&some);
        let held = c.nulls.take();
        c.nulls = Some(none.iter().enumerate().map(|(i, n)| *n || held.as_ref().is_some_and(|h| h[i])).collect());
        c
    }

    /// Room for `more` rows.
    fn reserve(&mut self, more: usize) {
        match &mut self.data {
            Data::Bool(v) => v.reserve(more),
            Data::I64(v) | Data::D64(v, _) => v.reserve(more),
            Data::I128(v) => v.reserve(more),
            Data::F64(v) => v.reserve(more),
            Data::Str(v) => match &mut v.dict {
                Some((_, codes)) => codes.reserve(more),
                None => v.offsets.reserve(more),
            },
        }
    }

    /// Appends `other`'s rows.
    pub fn append(&mut self, other: &Col) {
        let before = self.len();
        // Decimals of two widths or scales meet at the engine's own.
        let same = matches!((&self.data, &other.data), (Data::D64(_, a), Data::D64(_, b)) if a == b);
        let wide;
        let other = if same {
            other
        } else {
            self.widen();
            wide = other.wide();
            &*wide
        };
        match (&mut self.data, &other.data) {
            (Data::D64(a, _), Data::D64(b, _)) => a.extend_from_slice(b),
            (Data::Bool(a), Data::Bool(b)) => a.extend_from_slice(b),
            (Data::I64(a), Data::I64(b)) => a.extend_from_slice(b),
            (Data::I128(a), Data::I128(b)) => a.extend_from_slice(b),
            (Data::F64(a), Data::F64(b)) => a.extend_from_slice(b),
            (Data::Str(a), Data::Str(b)) => a.append(b),
            _ => panic!("append of columns of different types"),
        }
        match (&mut self.nulls, &other.nulls) {
            (None, None) => {}
            (Some(a), None) => a.resize(a.len() + other.len(), false),
            (None, Some(b)) => {
                let mut n = vec![false; before];
                n.extend_from_slice(b);
                self.nulls = Some(n);
            }
            (Some(a), Some(b)) => a.extend_from_slice(b),
        }
    }
}

/// One value.
#[derive(Clone, Debug, PartialEq)]
pub enum Scalar {
    Null,
    Bool(bool),
    /// Int, Date and Ts.
    Int(i64),
    Dec(i128),
    F64(f64),
    Str(Vec<u8>),
}

impl Scalar {
    pub fn is_null(&self) -> bool {
        matches!(self, Scalar::Null)
    }
}

/// Builds a column value by value.
pub struct ColBuilder {
    ty: Ty,
    db: DbType,
    data: Data,
    nulls: Vec<bool>,
    any_null: bool,
}

impl ColBuilder {
    pub fn new(ty: Ty, db: DbType, cap: usize) -> ColBuilder {
        ColBuilder { ty, db, data: Data::empty(ty, cap), nulls: Vec::with_capacity(cap), any_null: false }
    }

    pub fn push(&mut self, s: &Scalar) {
        let null = s.is_null();
        self.nulls.push(null);
        self.any_null |= null;
        match (&mut self.data, s) {
            (Data::Bool(v), Scalar::Bool(b)) => v.push(*b),
            (Data::Bool(v), _) => v.push(false),
            (Data::I64(v), Scalar::Int(x)) => v.push(*x),
            (Data::I64(v), _) => v.push(0),
            (Data::I128(v), Scalar::Dec(x)) => v.push(*x),
            (Data::I128(v), Scalar::Int(x)) => v.push(*x as i128 * DEC_ONE),
            (Data::I128(v), _) => v.push(0),
            (Data::F64(v), Scalar::F64(x)) => v.push(*x),
            (Data::F64(v), Scalar::Int(x)) => v.push(*x as f64),
            (Data::F64(v), Scalar::Dec(x)) => v.push(*x as f64 / DEC_ONE as f64),
            (Data::F64(v), _) => v.push(0.0),
            (Data::Str(v), Scalar::Str(b)) => v.push(b),
            (Data::Str(v), _) => v.push(b""),
            (Data::D64(..), _) => unreachable!("a builder's decimals are wide"),
        }
    }

    pub fn push_from(&mut self, c: &Col, i: usize) {
        if c.is_null(i) {
            self.push(&Scalar::Null);
            return;
        }
        self.nulls.push(false);
        match (&mut self.data, &c.data) {
            (Data::Bool(a), Data::Bool(b)) => a.push(b[i]),
            (Data::I64(a), Data::I64(b)) => a.push(b[i]),
            (Data::I128(a), Data::I128(b)) => a.push(b[i]),
            (Data::I128(a), Data::D64(b, s)) => a.push(b[i] as i128 * dec_mul(*s)),
            (Data::F64(a), Data::F64(b)) => a.push(b[i]),
            (Data::Str(a), Data::Str(b)) => a.push(b.get(i)),
            _ => {
                self.nulls.pop();
                self.push(&c.scalar(i));
            }
        }
    }

    pub fn finish(self) -> Col {
        Col { ty: self.ty, db: self.db, data: self.data, nulls: self.any_null.then_some(self.nulls) }
    }
}

/// A batch: columns of equal length.
#[derive(Clone, Debug, Default)]
pub struct Batch {
    pub cols: Vec<Col>,
    pub rows: usize,
}

impl Batch {
    pub fn new(cols: Vec<Col>, rows: usize) -> Batch {
        debug_assert!(cols.iter().all(|c| c.len() == rows));
        Batch { cols, rows }
    }

    /// This batch for rows to be gathered from again and again
    /// ([`StrVec::shared`]).
    pub fn shared(mut self) -> Batch {
        for c in &mut self.cols {
            if let Data::Str(v) = &mut c.data {
                *v = std::mem::take(v).shared();
            }
        }
        self
    }

    /// Rows `start..start + len`, copied.
    pub fn slice(&self, start: usize, len: usize) -> Batch {
        Batch::new(self.cols.iter().map(|c| c.slice(start, len)).collect(), len)
    }

    pub fn gather(&self, idx: &[u32]) -> Batch {
        Batch { cols: self.cols.iter().map(|c| c.gather(idx)).collect(), rows: idx.len() }
    }

    /// The rows where `mask` is true.
    pub fn filter(&self, mask: &[bool]) -> Batch {
        let kept = mask.iter().filter(|m| **m).count();
        if kept == self.rows {
            return self.clone();
        }
        let idx: Vec<u32> = mask.iter().enumerate().filter(|(_, m)| **m).map(|(i, _)| i as u32).collect();
        self.gather(&idx)
    }

    /// Joins `batches` (of one shape) into one.
    pub fn concat(batches: Vec<Batch>, shape: &[(Ty, DbType)]) -> Batch {
        let mut it = batches.into_iter().filter(|b| b.rows > 0);
        let Some(mut first) = it.next() else {
            return Batch {
                cols: shape
                    .iter()
                    .map(|(ty, db)| Col { ty: *ty, db: db.clone(), data: Data::empty(*ty, 0), nulls: None })
                    .collect(),
                rows: 0,
            };
        };
        let rest: Vec<Batch> = it.collect();
        let more: usize = rest.iter().map(|b| b.rows).sum();
        first.rows += more;
        let join = |(j, mut a): (usize, Col)| {
            a.reserve(more);
            rest.iter().for_each(|b| a.append(&b.cols[j]));
            a
        };
        let cols = std::mem::take(&mut first.cols).into_iter().enumerate();
        first.cols = if more >= 1 << 16 { super::run::par_map(cols.collect(), join) } else { cols.map(join).collect() };
        first
    }
}

// ------------------------------------------------------------ cells

/// A stored chunk column as an engine column.
pub fn from_chunk(col: &crate::core::columnar::chunk::Column, class: Class, ty: Ty, db: &DbType) -> Result<Col, String> {
    use crate::core::columnar::chunk::Data as CData;
    let n = col.rows;
    let nulls = col.validity.as_ref().map(|v| (0..n).map(|i| !v.is_valid(i)).collect::<Vec<bool>>());
    let data = match (&col.data, ty) {
        (CData::Int(v), Ty::Bool) => Data::Bool(v.iter().map(|x| *x != 0).collect()),
        (CData::Int(v), Ty::Int | Ty::Date | Ty::Ts) => Data::I64(v.iter().map(|x| *x as i64).collect()),
        (CData::Int(v), Ty::Dec) => Data::I128(v.clone()),
        (CData::Fixed { width, bytes }, Ty::F64) => {
            let w = *width as usize;
            Data::F64(
                bytes
                    .chunks_exact(w.max(1))
                    .map(|b| match w {
                        8 => f64::from_le_bytes(b.try_into().unwrap()),
                        4 => f32::from_le_bytes(b.try_into().unwrap()) as f64,
                        _ => 0.0,
                    })
                    .collect(),
            )
        }
        (CData::Var { offsets, bytes }, Ty::Str) => Data::Str(StrVec::plain(offsets.clone(), bytes.clone())),
        (_, ty) => return Err(format!("a {class:?} chunk read as {ty:?}")),
    };
    Ok(Col { ty, db: db.clone(), data, nulls: nulls.filter(|n| n.iter().any(|x| *x)) })
}

/// Appends row `i` of `col` as a serialized cell (`size u64 | id u64 | data
/// | type u8`), the row executor's own cell for the value.
pub fn put_cell(out: &mut Vec<u8>, id: u64, col: &Col, i: usize) {
    let mut tmp = [0u8; 16];
    let (bytes, db): (&[u8], DbType) = if col.is_null(i) {
        (&[], DbType::NULL)
    } else {
        match &col.data {
            Data::Bool(v) => {
                tmp[0] = v[i] as u8;
                (&tmp[..1], DbType::BOOL)
            }
            Data::I64(v) => {
                let db = match col.ty {
                    Ty::Date => DbType::DATE,
                    Ty::Ts if col.db == DbType::DATETIME => DbType::DATETIME,
                    Ty::Ts => DbType::TIMESTAMP,
                    _ => match col.db {
                        DbType::I8 | DbType::I16 | DbType::I32 | DbType::I64 | DbType::U8 | DbType::U16 | DbType::U32 => {
                            col.db.clone()
                        }
                        _ => DbType::I64,
                    },
                };
                let Class::Int { width, big_endian, .. } = types::class_of(&db) else { unreachable!() };
                let mut b = Vec::with_capacity(16);
                types::from_int(v[i] as i128, width, big_endian, &mut b);
                let w = width as usize;
                tmp[..w].copy_from_slice(&b[..w]);
                (&tmp[..w], db)
            }
            Data::I128(v) => {
                tmp.copy_from_slice(&v[i].to_le_bytes());
                (&tmp[..], DbType::DECIMAL)
            }
            Data::D64(v, s) => {
                tmp.copy_from_slice(&(v[i] as i128 * dec_mul(*s)).to_le_bytes());
                (&tmp[..], DbType::DECIMAL)
            }
            Data::F64(v) => {
                if col.db == DbType::F32 {
                    tmp[..4].copy_from_slice(&(v[i] as f32).to_le_bytes());
                    (&tmp[..4], DbType::F32)
                } else {
                    tmp[..8].copy_from_slice(&v[i].to_le_bytes());
                    (&tmp[..8], DbType::F64)
                }
            }
            Data::Str(v) => (v.get(i), if col.db == DbType::CHAR { DbType::CHAR } else { DbType::STRING }),
        }
    };
    out.extend_from_slice(&(bytes.len() as u64).to_le_bytes());
    out.extend_from_slice(&id.to_le_bytes());
    out.extend_from_slice(bytes);
    out.push(db.to_byte());
}

/// Serializes a batch as the row executor's answer rows (after the leading
/// `2` the caller writes).
pub fn put_rows(out: &mut Vec<u8>, b: &Batch) {
    #[cfg(feature = "enable_long_row")]
    const LEN: usize = 8;
    #[cfg(not(feature = "enable_long_row"))]
    const LEN: usize = 4;
    for r in 0..b.rows {
        let start = out.len();
        out.extend_from_slice(&[0u8; LEN]);
        for (c, col) in b.cols.iter().enumerate() {
            put_cell(out, c as u64, col, r);
        }
        let payload = out.len() - start - LEN;
        #[cfg(feature = "enable_long_row")]
        out[start..start + LEN].copy_from_slice(&(payload as u64).to_le_bytes());
        #[cfg(not(feature = "enable_long_row"))]
        out[start..start + LEN].copy_from_slice(&(payload as u32).to_le_bytes());
    }
}

/// A DECIMAL column read from storage at `scale` places, brought to the
/// engine's [`DEC_SCALE`].
pub fn rescale_in(col: &mut Col, scale: u32) {
    let Data::I128(v) = &mut col.data else { return };
    if col.ty != Ty::Dec || scale == DEC_SCALE {
        return;
    }
    if scale < DEC_SCALE {
        let f = 10i128.pow(DEC_SCALE - scale);
        v.iter_mut().for_each(|x| *x *= f);
    } else {
        let f = 10i128.pow(scale - DEC_SCALE);
        v.iter_mut().for_each(|x| *x = super::expr::div_round(*x, f));
    }
}

/// A DECIMAL result column at the engine's scale, rounded half away from
/// zero to the `scale` places the wire reads it at.
pub fn rescale_out(col: &mut Col, scale: u32) {
    col.widen();
    let Data::I128(v) = &mut col.data else { return };
    if col.ty != Ty::Dec || scale == DEC_SCALE {
        return;
    }
    if scale < DEC_SCALE {
        let f = 10i128.pow(DEC_SCALE - scale);
        v.iter_mut().for_each(|x| *x = super::expr::div_round(*x, f));
    } else {
        let f = 10i128.pow(scale - DEC_SCALE);
        v.iter_mut().for_each(|x| *x = x.saturating_mul(f));
    }
}

/// [`from_chunk`] taking the chunk, so integer data moves rather than copies,
/// with a DECIMAL column brought from its stored `scale` to the engine's in
/// the same pass.
pub fn from_chunk_owned(col: crate::core::columnar::chunk::Column, class: Class, ty: Ty, db: &DbType, scale: u32) -> Result<Col, String> {
    use crate::core::columnar::chunk::Data as CData;
    let n = col.rows;
    match (col.data, ty) {
        (CData::Int(mut v), Ty::Dec) => {
            let nulls = col.validity.as_ref().map(|vv| (0..n).map(|i| !vv.is_valid(i)).collect::<Vec<bool>>());
            if scale < DEC_SCALE {
                let f = 10i128.pow(DEC_SCALE - scale);
                v.iter_mut().for_each(|x| *x *= f);
            } else if scale > DEC_SCALE {
                let f = 10i128.pow(scale - DEC_SCALE);
                v.iter_mut().for_each(|x| *x = super::expr::div_round(*x, f));
            }
            Ok(Col { ty, db: db.clone(), data: Data::I128(v), nulls })
        }
        (CData::Int(v), Ty::Int | Ty::Date | Ty::Ts) => {
            let nulls = col.validity.as_ref().map(|vv| (0..n).map(|i| !vv.is_valid(i)).collect::<Vec<bool>>());
            Ok(Col { ty, db: db.clone(), data: Data::I64(v.into_iter().map(|x| x as i64).collect()), nulls })
        }
        (data, _) => {
            let mut c = from_chunk(&crate::core::columnar::chunk::Column { rows: n, validity: col.validity, data }, class, ty, db)?;
            rescale_in(&mut c, scale);
            Ok(c)
        }
    }
}
