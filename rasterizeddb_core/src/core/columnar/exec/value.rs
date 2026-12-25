//! Values and vectors of the columnar engine.
//!
//! Every value is computed in one of a few types ([`Ty`]); each column also
//! keeps the storage type ([`DbType`]) its cells go out as, so an answer's
//! cells are what the row executor would have sent for the same column.
//! A DECIMAL is the engine's fixed-point `i128` at scale 9
//! (`value_codec::DECIMAL_SCALE`), a DATE days since 2000-01-01, a
//! TIMESTAMP microseconds since 1970-01-01 (the row format's own).

use crate::core::columnar::types::{self, Class};
use crate::core::db_type::DbType;
pub use crate::core::rql::pg_numeric::PgNum;
use crate::simds::cpu::kernels;
use rasterizeddb_asm::bytes::Strings;
use rasterizeddb_asm::vec64;
use std::borrow::Cow;
use std::sync::Arc;

pub const DEC_SCALE: u32 = 9;
pub const DEC_ONE: i128 = 1_000_000_000;

/// The places a decimal of type `Dec(s)` has, as the exact value and display
/// scale PostgreSQL gives it (`v` is at the engine's scale).
#[inline]
pub fn num_of(v: i128, s: u8) -> PgNum {
    let s = (s as u32).min(DEC_SCALE);
    PgNum { m: if v == 0 { 0 } else { v / dec_mul(s) }, s }
}

/// A number with `s` places as a double, rounded once as PostgreSQL's cast
/// (by way of its text) is.
pub fn num_f64(x: PgNum) -> f64 {
    if x.m.unsigned_abs() < 1 << 53 && x.s <= 22 {
        x.m as f64 / 10f64.powi(x.s as i32)
    } else {
        x.to_text().parse().unwrap_or(f64::NAN)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Ty {
    Bool,
    Int,
    /// Exact decimals of so many places, at most [`DEC_SCALE`], every value
    /// shown with all of them. The places are the type's: the values
    /// themselves are at the engine's scale, or say their own.
    Dec(u8),
    /// Exact decimals that each have a display scale of their own, as
    /// PostgreSQL's averages and quotients do.
    Num,
    F64,
    Date,
    Ts,
    Str,
    /// An interval of fixed length (no months): a difference of two
    /// timestamps, carried as its microseconds. PostgreSQL orders and
    /// compares intervals by a sort key in which a day is 24 hours, so these
    /// order as their microseconds do; one goes out as PostgreSQL writes
    /// `ts - ts` ([`crate::core::pg_types::interval_between`]). Sums and
    /// averages, which PostgreSQL adds field by field, are not computed.
    Iv,
    /// A value the engine carries as its stored bytes and never looks
    /// inside ([`Raw`]): read, compared, grouped, joined and sorted by them,
    /// which order as the values do (`value_codec`).
    Raw(Raw),
    /// A stored value whose bytes do not tell which of two is the greater,
    /// nor always whether they are equal (an array, `jsonb`, a range, an
    /// `interval`: the same value may be written in several ways). The engine shows it,
    /// carries it and tells whether it is NULL, and compares some of them in a
    /// condition as the row executor does (`expr::K::CellCmp`); what else would
    /// look inside it is refused ([`super::plan::sound`]), and the row executor's.
    Opaque,
}

/// The types of [`Ty::Raw`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Raw {
    Uuid,
    Inet,
    Cidr,
    Mac,
    Mac8,
    /// `bytea`, stored or computed (a digest, `decode`, a cast): its bytes
    /// order as PostgreSQL's `byteacmp` does, byte by byte and then the
    /// shorter first.
    Bytea,
    /// `time`: the microseconds since midnight, eight bytes with the highest
    /// first, and never negative, so that their bytes order as they do.
    Time,
    /// A stored NUMERIC cell passed through as it is, past 38 digits too
    /// (`wide_numeric`): only a plain read of a table's columns plans it
    /// (`mod::plain_read`), and a DELETE's condition, which compares it as it
    /// does a [`Ty::Opaque`] one: its bytes do not order as its values do.
    Numeric,
}

impl Raw {
    pub fn db(self) -> DbType {
        match self {
            Raw::Uuid => DbType::UUID,
            Raw::Inet => DbType::INET,
            Raw::Cidr => DbType::CIDR,
            Raw::Mac => DbType::MACADDR,
            Raw::Mac8 => DbType::MACADDR8,
            Raw::Bytea => DbType::BYTEA,
            Raw::Time => DbType::TIME,
            Raw::Numeric => DbType::DECIMAL,
        }
    }

    /// The stored bytes of a literal's text; `None` for text that is no
    /// value of the type.
    pub fn parse(self, text: &str) -> Option<Vec<u8>> {
        let text = text.trim();
        match self {
            Raw::Uuid => crate::core::value_codec::parse_uuid(text).map(|b| b.to_vec()),
            Raw::Inet | Raw::Cidr => crate::core::value_codec::parse_inet(text).map(|b| b.to_vec()),
            Raw::Mac => crate::core::pg_types::parse_macaddr::<6>(text).map(|b| b.to_vec()),
            Raw::Mac8 => crate::core::pg_types::parse_macaddr::<8>(text).map(|b| b.to_vec()),
            // (Not trimmed: `' ab '` is four bytes.)
            Raw::Bytea => None,
            Raw::Time => crate::core::pg_types::parse_time(text).map(|t| t.to_be_bytes().to_vec()),
            Raw::Numeric => crate::core::value_codec::own_scale_cell_any(text),
        }
    }
}

impl Ty {
    pub fn numeric(self) -> bool {
        matches!(self, Ty::Int | Ty::Dec(_) | Ty::Num | Ty::F64)
    }

    /// Whether its values are carried as stored cells whose bytes do not
    /// compare as the values do.
    pub fn only_shown(self) -> bool {
        matches!(self, Ty::Opaque | Ty::Raw(Raw::Numeric))
    }

    /// The storage type a computed value of this type goes out as.
    pub fn db(self) -> DbType {
        match self {
            Ty::Bool => DbType::BOOL,
            Ty::Int => DbType::I64,
            Ty::Dec(_) | Ty::Num => DbType::DECIMAL,
            Ty::F64 => DbType::F64,
            Ty::Date => DbType::DATE,
            Ty::Ts => DbType::TIMESTAMP,
            Ty::Str => DbType::STRING,
            Ty::Iv => DbType::INTERVAL,
            Ty::Raw(raw) => raw.db(),
            // (Which one is the column's to say: its cells are these bytes.)
            Ty::Opaque => DbType::STRING,
        }
    }
}

/// The engine type a stored column is computed in, or `None` for a type the
/// engine leaves to the row executor. Every type is named, so that a new one
/// is not compared as its stored bytes before somebody has looked whether
/// they order as its values do.
pub fn ty_of(db: &DbType) -> Option<Ty> {
    Some(match db {
        DbType::BOOL => Ty::Bool,
        DbType::I8 | DbType::I16 | DbType::I32 | DbType::I64 | DbType::U8 | DbType::U16 | DbType::U32 => Ty::Int,
        DbType::DECIMAL => Ty::Dec(DEC_SCALE as u8),
        DbType::F32 | DbType::F64 => Ty::F64,
        DbType::DATE => Ty::Date,
        DbType::TIMESTAMP | DbType::DATETIME => Ty::Ts,
        DbType::STRING | DbType::CHAR | DbType::BPCHAR(_) | DbType::JSONTEXT => Ty::Str,
        DbType::UUID => Ty::Raw(Raw::Uuid),
        DbType::INET => Ty::Raw(Raw::Inet),
        DbType::CIDR => Ty::Raw(Raw::Cidr),
        DbType::MACADDR => Ty::Raw(Raw::Mac),
        DbType::MACADDR8 => Ty::Raw(Raw::Mac8),
        DbType::BYTEA => Ty::Raw(Raw::Bytea),
        DbType::TIME => Ty::Raw(Raw::Time),
        DbType::ARRAY
        | DbType::ARRAYOF(_)
        | DbType::JSONB
        | DbType::BIT
        | DbType::VARBIT
        | DbType::PATH
        | DbType::POLYGON
        | DbType::VECTOR
        | DbType::HALFVEC
        | DbType::SPARSEVEC
        | DbType::TSVECTOR
        | DbType::INT4RANGE
        | DbType::INT8RANGE
        | DbType::NUMRANGE
        | DbType::TSRANGE
        | DbType::TSTZRANGE
        | DbType::DATERANGE
        | DbType::INTERVAL
        | DbType::TIMETZ
        | DbType::POINT
        | DbType::LINE
        | DbType::LSEG
        | DbType::BOX
        | DbType::CIRCLE => Ty::Opaque,
        DbType::I128
        | DbType::U64
        | DbType::U128
        | DbType::JSON
        | DbType::RECORD
        | DbType::UNKNOWN
        | DbType::NULL
        | DbType::START
        | DbType::END => return None,
    })
}

/// Whether strings of this storage type compare blank-padded (`char(n)`).
pub fn padded(db: &DbType) -> bool {
    matches!(db, DbType::BPCHAR(_) | DbType::CHAR)
}

/// The bytes of a stored chunk: where its segment file is mapped, or read
/// from it.
///
/// Segment files only grow (changing a table drops its groups from the
/// manifest, not from here), which is what lets a query hold mapped bytes
/// without a lock. Anything that comes to rewrite a segment must write
/// another file instead.
pub enum Bytes {
    Map(crate::core::storage_providers::traits::BorrowedBytes),
    Read(Vec<u8>),
}

impl std::ops::Deref for Bytes {
    type Target = [u8];
    fn deref(&self) -> &[u8] {
        match self {
            Bytes::Map(b) => b.as_slice(),
            Bytes::Read(v) => v,
        }
    }
}

/// A text column's bytes: its own, or a part of a chunk's.
#[derive(Clone)]
enum Text {
    Own(Vec<u8>),
    Lent(Lent),
}

/// Part of a chunk, which it keeps.
#[derive(Clone)]
struct Lent {
    _of: Arc<Bytes>,
    at: *const u8,
    len: usize,
}

// SAFETY: the bytes are read only, and `_of`, which may be sent and shared,
// keeps them.
unsafe impl Send for Lent {}
// SAFETY: as above.
unsafe impl Sync for Lent {}

impl Lent {
    fn part(&self, from: usize, to: usize) -> Lent {
        assert!(from <= to && to <= self.len);
        // SAFETY: inside the bytes `_of` keeps, as just checked.
        Lent { _of: self._of.clone(), at: unsafe { self.at.add(from) }, len: to - from }
    }
}

impl std::ops::Deref for Text {
    type Target = [u8];
    #[inline(always)]
    fn deref(&self) -> &[u8] {
        match self {
            Text::Own(v) => v,
            // SAFETY: `_of` keeps the bytes where they are and nobody
            // writes to them.
            Text::Lent(l) => unsafe { std::slice::from_raw_parts(l.at, l.len) },
        }
    }
}

impl Text {
    /// The bytes to add to: copied first when they are a chunk's.
    fn own(&mut self) -> &mut Vec<u8> {
        if let Text::Lent(_) = self {
            *self = Text::Own(self.to_vec());
        }
        match self {
            Text::Own(v) => v,
            Text::Lent(_) => unreachable!("just copied"),
        }
    }
}

/// Where one string lies, in a column its vector keeps.
#[derive(Clone, Copy)]
struct View {
    at: *const u8,
    len: u32,
}

// SAFETY: read only, and kept by the vector the view is in.
unsafe impl Send for View {}
// SAFETY: as above.
unsafe impl Sync for View {}

#[derive(Clone)]
enum Form {
    /// Strings one after another: string `i` is the bytes between its
    /// offset and the next one's.
    Plain { offsets: Vec<u32>, bytes: Text },
    /// Codes into a dictionary that batches share, itself plain, with no
    /// string in it twice.
    Coded(Arc<StrVec>, Vec<u32>),
    /// Where each string lies in the plain columns kept beside: rows that a
    /// scan or a join picked from larger columns, whose text is read when
    /// somebody asks for it.
    Views(Vec<View>, Arc<Vec<Arc<StrVec>>>),
}

/// Strings, in one of three forms.
#[derive(Clone)]
pub struct StrVec {
    form: Form,
}

impl Default for StrVec {
    fn default() -> StrVec {
        StrVec::with_capacity(0)
    }
}

impl PartialEq for StrVec {
    fn eq(&self, other: &StrVec) -> bool {
        self.len() == other.len() && (0..self.len()).all(|i| self.get(i) == other.get(i))
    }
}

impl std::fmt::Debug for StrVec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_list().entries((0..self.len()).map(|i| String::from_utf8_lossy(self.get(i)))).finish()
    }
}

impl StrVec {
    pub fn with_capacity(n: usize) -> StrVec {
        let mut offsets = Vec::with_capacity(n + 1);
        offsets.push(0);
        StrVec::plain(offsets, Vec::new())
    }

    /// Strings written one after another in `bytes`, ending at `offsets`.
    pub fn plain(offsets: Vec<u32>, bytes: Vec<u8>) -> StrVec {
        StrVec { form: Form::Plain { offsets, bytes: Text::Own(bytes) } }
    }

    /// [`Self::plain`] over bytes `from..to` of a chunk, not copied.
    pub fn lent(offsets: Vec<u32>, of: Arc<Bytes>, from: usize, to: usize) -> StrVec {
        let whole = Lent { at: of.as_ptr(), len: of.len(), _of: of };
        StrVec { form: Form::Plain { offsets, bytes: Text::Lent(whole.part(from, to)) } }
    }

    /// Row `i` is `values[codes[i]]`; every code is below `values.len()`
    /// `values` is itself plain, and holds no string twice.
    pub fn coded(values: Arc<StrVec>, codes: Vec<u32>) -> StrVec {
        debug_assert!(matches!(values.form, Form::Plain { .. }));
        StrVec { form: Form::Coded(values, codes) }
    }

    /// Rows `rows` of the plain column `of`, none of their bytes read.
    pub fn views(of: &Arc<StrVec>, rows: impl Iterator<Item = u32>) -> StrVec {
        let Form::Plain { offsets, bytes } = &of.form else { panic!("views of a column that is not plain") };
        let bytes: &[u8] = bytes;
        let at = rows.map(|i| {
            let (from, to) = (offsets[i as usize], offsets[i as usize + 1]);
            View { at: bytes[from as usize..to as usize].as_ptr(), len: to - from }
        });
        StrVec { form: Form::Views(at.collect(), Arc::new(vec![of.clone()])) }
    }

    /// This column for rows to be gathered from again and again: what is
    /// gathered says where its strings lie instead of copying them.
    pub fn shared(mut self) -> StrVec {
        self.to_views(false);
        self
    }

    /// Makes a plain column views of itself, and with `coded` a dictionary
    /// one views into its dictionary.
    fn to_views(&mut self, coded: bool) {
        match &self.form {
            Form::Plain { offsets, .. } => {
                let n = offsets.len().saturating_sub(1) as u32;
                let of = Arc::new(std::mem::take(self));
                *self = StrVec::views(&of, 0..n);
            }
            Form::Coded(d, codes) if coded => *self = StrVec::views(d, codes.iter().copied()),
            _ => {}
        }
    }

    /// The dictionary and each row's code, of a coded vector.
    pub fn dict(&self) -> Option<(&Arc<StrVec>, &[u32])> {
        match &self.form {
            Form::Coded(d, c) => Some((d, c)),
            _ => None,
        }
    }

    /// The strings' bytes and where each ends, of a plain vector whose
    /// first string starts at 0.
    pub fn cells(&self) -> Option<Strings<'_>> {
        match &self.form {
            Form::Plain { offsets, bytes } if offsets.first() == Some(&0) => Strings::new(bytes, &offsets[1..]),
            _ => None,
        }
    }

    /// About what it holds. What several columns share counts in part.
    pub fn bytes(&self) -> usize {
        match &self.form {
            Form::Plain { offsets, bytes } => offsets.len() * 4 + bytes.len(),
            Form::Coded(d, codes) => codes.len() * 4 + d.bytes() / Arc::strong_count(d).max(1),
            Form::Views(v, of) => {
                let held: usize = of.iter().map(|o| o.bytes() / Arc::strong_count(o).max(1)).sum();
                std::mem::size_of_val(&v[..]) + held / Arc::strong_count(of).max(1)
            }
        }
    }

    /// The bytes of its text, none of it shared with another column's.
    pub fn own_text(&self) -> usize {
        if let Form::Plain { bytes, .. } = &self.form { bytes.len() } else { 0 }
    }

    /// What it holds beside the texts in `seen`, to which its own are added:
    /// rows gathered from one column share its text, and all of them
    /// together hold it once.
    pub fn bytes_beside(&self, seen: &mut std::collections::HashSet<usize>) -> usize {
        match &self.form {
            Form::Plain { .. } => self.bytes(),
            Form::Coded(d, codes) => codes.len() * 4 + if seen.insert(Arc::as_ptr(d) as usize) { d.bytes() } else { 0 },
            Form::Views(v, of) => {
                let mut held = std::mem::size_of_val(&v[..]);
                if seen.insert(Arc::as_ptr(of) as usize) {
                    for o in of.iter() {
                        if seen.insert(Arc::as_ptr(o) as usize) {
                            held += o.bytes();
                        }
                    }
                }
                held
            }
        }
    }

    /// What its strings take written out one by one: a dictionary's value
    /// counts as often as it is named.
    pub fn spread(&self) -> usize {
        match &self.form {
            Form::Plain { bytes, .. } => bytes.len(),
            Form::Coded(d, codes) => {
                let Form::Plain { offsets, .. } = &d.form else { return self.bytes() };
                codes.iter().map(|c| (offsets[*c as usize + 1] - offsets[*c as usize]) as usize).sum()
            }
            Form::Views(v, _) => v.iter().map(|v| v.len as usize).sum(),
        }
    }

    /// `f` of every row, asked once per distinct value where that is less.
    pub fn map_bool(&self, f: impl Fn(&[u8]) -> bool) -> Vec<bool> {
        match self.dict() {
            Some((d, codes)) if d.len() <= codes.len() => {
                let of: Vec<bool> = (0..d.len()).map(|i| f(d.get(i))).collect();
                codes.iter().map(|c| of[*c as usize]).collect()
            }
            _ => (0..self.len()).map(|i| f(self.get(i))).collect(),
        }
    }

    pub fn slice(&self, start: usize, len: usize) -> StrVec {
        let end = start + len;
        let form = match &self.form {
            Form::Coded(d, codes) => Form::Coded(d.clone(), codes[start..end].to_vec()),
            Form::Views(v, of) => Form::Views(v[start..end].to_vec(), of.clone()),
            Form::Plain { offsets, bytes } => {
                let (a, b) = (offsets[start], offsets[end]);
                let offsets = offsets[start..=end].iter().map(|o| o - a).collect();
                let bytes = match bytes {
                    Text::Own(v) => Text::Own(v[a as usize..b as usize].to_vec()),
                    Text::Lent(l) => Text::Lent(l.part(a as usize, b as usize)),
                };
                Form::Plain { offsets, bytes }
            }
        };
        StrVec { form }
    }

    fn gather(&self, idx: &[u32]) -> StrVec {
        match &self.form {
            Form::Coded(d, codes) => {
                // SAFETY: the kernel writes every value.
                let out = unsafe { vec64::written(idx.len(), |out| vec64::take_u32(kernels(), codes, idx, out)) };
                StrVec::coded(d.clone(), out)
            }
            Form::Views(v, of) => {
                let picked = idx.iter().map(|i| v[*i as usize]).collect();
                StrVec { form: Form::Views(picked, of.clone()) }
            }
            Form::Plain { offsets, .. } => {
                let len: usize = idx.iter().map(|i| (offsets[*i as usize + 1] - offsets[*i as usize]) as usize).sum();
                fits(len);
                let mut out = Vec::with_capacity(len);
                let mut ends = Vec::with_capacity(idx.len() + 1);
                ends.push(0);
                for &i in idx {
                    out.extend_from_slice(self.get(i as usize));
                    ends.push(out.len() as u32);
                }
                StrVec::plain(ends, out)
            }
        }
    }

    fn reserve(&mut self, more: usize) {
        match &mut self.form {
            Form::Plain { offsets, .. } => offsets.reserve(more),
            Form::Coded(_, codes) => codes.reserve(more),
            Form::Views(v, _) => v.reserve(more),
        }
    }

    fn append(&mut self, other: &StrVec) {
        if other.is_empty() {
            return;
        }
        if self.is_empty() {
            *self = other.clone();
            return;
        }
        match (&mut self.form, &other.form) {
            (Form::Coded(a, x), Form::Coded(b, y)) if Arc::ptr_eq(a, b) => return x.extend_from_slice(y),
            (Form::Plain { offsets, bytes }, Form::Plain { offsets: more, bytes: from }) => {
                let (a, b) = (more[0], *more.last().expect("it has rows"));
                let bytes = bytes.own();
                // (Offsets that start past 0 end where the bytes are cut.)
                let at = bytes.len() as u32;
                fits(bytes.len() + (b - a) as usize);
                bytes.extend_from_slice(&from[a as usize..b as usize]);
                offsets.extend(more[1..].iter().map(|o| o - a + at));
                return;
            }
            _ => {}
        }
        // Two dictionaries, or two forms: where each string lies.
        self.to_views(true);
        let theirs = match &other.form {
            Form::Views(..) => None,
            Form::Coded(d, codes) => Some(StrVec::views(d, codes.iter().copied())),
            Form::Plain { .. } => Some(other.clone().shared()),
        };
        let (Form::Views(v, of), Form::Views(w, from)) = (&mut self.form, &theirs.as_ref().unwrap_or(other).form) else {
            unreachable!("both made views")
        };
        v.extend_from_slice(w);
        if !Arc::ptr_eq(of, from) {
            let held: std::collections::HashSet<*const StrVec> =
                if from.len() > 8 { of.iter().map(Arc::as_ptr).collect() } else { Default::default() };
            let new: Vec<Arc<StrVec>> = from
                .iter()
                .filter(|f| if from.len() > 8 { !held.contains(&Arc::as_ptr(f)) } else { !of.iter().any(|o| Arc::ptr_eq(o, f)) })
                .cloned()
                .collect();
            if !new.is_empty() {
                Arc::make_mut(of).extend(new);
            }
        }
    }

    /// `parts` one after another, where all are coded by dictionaries that
    /// are small for their rows: one dictionary for all of them.
    fn one_dict(parts: &[&StrVec]) -> Option<StrVec> {
        let mut dicts: Vec<&Arc<StrVec>> = Vec::new();
        let mut rows = 0;
        for p in parts {
            let (d, codes) = p.dict()?;
            rows += codes.len();
            if !dicts.iter().any(|x| Arc::ptr_eq(x, d)) {
                dicts.push(d);
            }
        }
        if dicts.len() < 2 || dicts.iter().map(|d| d.len()).sum::<usize>() * 2 > rows {
            return None;
        }
        let mut values = StrVec::with_capacity(dicts[0].len());
        let mut at: hashbrown::HashMap<&[u8], u32, ahash::RandomState> = Default::default();
        let mut to: Vec<Vec<u32>> = Vec::with_capacity(dicts.len());
        for d in &dicts {
            to.push(
                (0..d.len())
                    .map(|i| {
                        let next = at.len() as u32;
                        *at.entry(d.get(i)).or_insert_with(|| {
                            values.push(d.get(i));
                            next
                        })
                    })
                    .collect(),
            );
        }
        let mut codes = vec![0u32; rows];
        let mut start = 0;
        for p in parts {
            let (d, c) = p.dict().expect("every part is coded");
            let k = dicts.iter().position(|x| Arc::ptr_eq(x, d)).expect("listed above");
            vec64::take_u32(kernels(), &to[k], c, &mut codes[start..start + c.len()]);
            start += c.len();
        }
        Some(StrVec::coded(Arc::new(values), codes))
    }

    pub fn len(&self) -> usize {
        match &self.form {
            Form::Plain { offsets, .. } => offsets.len().saturating_sub(1),
            Form::Coded(_, codes) => codes.len(),
            Form::Views(v, _) => v.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[inline]
    pub fn get(&self, i: usize) -> &[u8] {
        let (of, i) = match &self.form {
            Form::Plain { .. } => (self, i),
            Form::Coded(d, codes) => (&**d, codes[i] as usize),
            // SAFETY: the view lies in a column kept beside it, which
            // nobody changes.
            Form::Views(v, _) => return unsafe { std::slice::from_raw_parts(v[i].at, v[i].len as usize) },
        };
        let Form::Plain { offsets, bytes } = &of.form else { unreachable!("a dictionary is plain") };
        &bytes[offsets[i] as usize..offsets[i + 1] as usize]
    }

    #[inline]
    pub fn push(&mut self, b: &[u8]) {
        if !matches!(self.form, Form::Plain { .. }) {
            let mut plain = StrVec::with_capacity(self.len() + 1);
            (0..self.len()).for_each(|i| plain.push(self.get(i)));
            *self = plain;
        }
        let Form::Plain { offsets, bytes } = &mut self.form else { unreachable!("just made plain") };
        let bytes = bytes.own();
        fits(bytes.len() + b.len());
        bytes.extend_from_slice(b);
        offsets.push(bytes.len() as u32);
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
    // (Said as an error: `exec::ended`.)
    panic!("53200: out of memory: a column of more than 4 GiB of text")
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
    Num(Vec<PgNum>),
    F64(Vec<f64>),
    Str(StrVec),
}

impl Data {
    pub fn empty(ty: Ty, cap: usize) -> Data {
        match ty {
            Ty::Bool => Data::Bool(Vec::with_capacity(cap)),
            Ty::Int | Ty::Date | Ty::Ts | Ty::Iv => Data::I64(Vec::with_capacity(cap)),
            Ty::Dec(_) => Data::I128(Vec::with_capacity(cap)),
            Ty::Num => Data::Num(Vec::with_capacity(cap)),
            Ty::F64 => Data::F64(Vec::with_capacity(cap)),
            Ty::Str | Ty::Raw(_) | Ty::Opaque => Data::Str(StrVec::with_capacity(cap)),
        }
    }

    pub fn len(&self) -> usize {
        match self {
            Data::Bool(v) => v.len(),
            Data::I64(v) => v.len(),
            Data::I128(v) => v.len(),
            Data::D64(v, _) => v.len(),
            Data::Num(v) => v.len(),
            Data::F64(v) => v.len(),
            Data::Str(v) => v.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// About what it holds.
    pub fn bytes(&self) -> usize {
        match self {
            Data::Bool(v) => v.len(),
            Data::I64(v) | Data::D64(v, _) => v.len() * 8,
            Data::F64(v) => v.len() * 8,
            Data::I128(v) => v.len() * 16,
            Data::Num(v) => std::mem::size_of_val(&v[..]),
            Data::Str(v) => v.bytes(),
        }
    }
}

/// `v[idx[i]]` for every `i`.
fn taken(v: &[i64], idx: &[u32]) -> Vec<i64> {
    // SAFETY: the kernel writes every value.
    unsafe { vec64::written(idx.len(), |out| vec64::take_i64(kernels(), v, idx, out)) }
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
            Data::Num(v) => Scalar::Num(v[i]),
            Data::F64(v) => Scalar::F64(v[i]),
            Data::Str(v) => Scalar::Str(v.get(i).to_vec()),
        }
    }

    /// A column of `n` copies of `s`.
    pub fn repeat(s: &Scalar, ty: Ty, db: DbType, n: usize) -> Col {
        let filled = |data: Data| Col { ty, db: db.clone(), data, nulls: None };
        match (s, ty) {
            (Scalar::Int(v), Ty::Int | Ty::Date | Ty::Ts | Ty::Iv) => return filled(Data::I64(vec![*v; n])),
            (Scalar::Num(v), Ty::Num) => return filled(Data::Num(vec![*v; n])),
            (Scalar::Dec(v), Ty::Dec(_)) => return filled(Data::I128(vec![*v; n])),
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
        crate::core::cancel::must_turn(idx.len());
        let data = match &self.data {
            Data::Bool(v) => Data::Bool(idx.iter().map(|&i| v[i as usize]).collect()),
            Data::I64(v) => Data::I64(taken(v, idx)),
            Data::I128(v) => Data::I128(idx.iter().map(|&i| v[i as usize]).collect()),
            Data::D64(v, s) => Data::D64(taken(v, idx), *s),
            Data::Num(v) => Data::Num(idx.iter().map(|&i| v[i as usize]).collect()),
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
            Data::Num(v) => Data::Num(v[start..end].to_vec()),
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
            Data::Num(v) => v.reserve(more),
            Data::F64(v) => v.reserve(more),
            Data::Str(v) => v.reserve(more),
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
            (Data::Num(a), Data::Num(b)) => a.extend_from_slice(b),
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
    Num(PgNum),
    F64(f64),
    Str(Vec<u8>),
}

impl Scalar {
    /// About what `v` holds, by its first ones.
    pub fn bytes_of(v: &[Scalar]) -> usize {
        let first = &v[..v.len().min(256)];
        size_of_val(v) + first.iter().map(Scalar::bytes).sum::<usize>() * v.len() / first.len().max(1)
    }

    /// What it holds beside itself.
    pub fn bytes(&self) -> usize {
        match self {
            Scalar::Str(s) => s.capacity(),
            _ => 0,
        }
    }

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
            (Data::Num(v), Scalar::Num(x)) => v.push(*x),
            (Data::Num(v), Scalar::Int(x)) => v.push(PgNum::int(*x as i128)),
            (Data::Num(v), _) => v.push(PgNum::int(0)),
            (Data::F64(v), Scalar::F64(x)) => v.push(*x),
            (Data::F64(v), Scalar::Int(x)) => v.push(*x as f64),
            (Data::F64(v), Scalar::Dec(x)) => v.push(*x as f64 / DEC_ONE as f64),
            (Data::F64(v), _) => v.push(0.0),
            (Data::Str(v), Scalar::Str(b)) => v.push(b),
            (Data::Str(v), _) => v.push(b""),
            (Data::D64(..), _) => unreachable!("a builder's decimals are wide"),
        }
    }

    /// The bytes of the text built so far.
    pub fn text(&self) -> usize {
        if let Data::Str(v) = &self.data { v.own_text() } else { 0 }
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
            (Data::Num(a), Data::Num(b)) => a.push(b[i]),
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

    /// About what it holds.
    pub fn bytes(&self) -> usize {
        self.cols.iter().map(|c| c.data.bytes() + c.nulls.as_ref().map_or(0, Vec::len)).sum()
    }

    /// [`Batch::bytes`], what it shares with batches counted before left out
    /// ([`StrVec::bytes_beside`]).
    pub fn bytes_beside(&self, seen: &mut std::collections::HashSet<usize>) -> usize {
        self.cols
            .iter()
            .map(|c| {
                let data = if let Data::Str(v) = &c.data { v.bytes_beside(seen) } else { c.data.bytes() };
                data + c.nulls.as_ref().map_or(0, Vec::len)
            })
            .sum()
    }

    /// [`Self::bytes`] with its texts written out ([`StrVec::spread`]).
    pub fn spread(&self) -> usize {
        self.cols
            .iter()
            .map(|c| match &c.data {
                Data::Str(v) => v.spread() + 8 * c.len(),
                data => data.bytes(),
            })
            .sum()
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
        crate::core::cancel::must_turn(more);
        first.rows += more;
        let join = |(j, mut a): (usize, Col)| {
            if let Data::Str(v) = &a.data {
                let parts: Option<Vec<&StrVec>> =
                    std::iter::once(Some(v)).chain(rest.iter().map(|b| if let Data::Str(v) = &b.cols[j].data { Some(v) } else { None })).collect();
                if let Some(all) = parts.and_then(|p| StrVec::one_dict(&p)) {
                    let mut nulls = None;
                    let mut at = a.len();
                    if a.nulls.is_some() || rest.iter().any(|b| b.cols[j].nulls.is_some()) {
                        let mut n = a.nulls.take().unwrap_or_else(|| vec![false; at]);
                        for b in &rest {
                            at += b.rows;
                            match &b.cols[j].nulls {
                                Some(m) => n.extend_from_slice(m),
                                None => n.resize(at, false),
                            }
                        }
                        nulls = Some(n);
                    }
                    return Col { data: Data::Str(all), nulls, ..a };
                }
            }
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
        (CData::Int(v), Ty::Dec(_)) => Data::I128(v.clone()),
        // An unconstrained NUMERIC's cells, each with its places.
        (CData::Fixed { width: 17, bytes }, Ty::Num) => Data::Num(
            bytes
                .chunks_exact(17)
                .map(|b| match crate::core::value_codec::split_decimal_cell(b) {
                    Some((m, s)) => PgNum { m, s: s.unwrap_or(0) },
                    None => PgNum::int(0),
                })
                .collect(),
        ),
        // A time is stored as a number: as the bytes of its cell.
        (CData::Int(v), Ty::Raw(Raw::Time)) => {
            let mut bytes = Vec::with_capacity(n * 8);
            v.iter().for_each(|x| types::from_int(*x, 8, true, &mut bytes));
            Data::Str(StrVec::plain((0..=n as u32).map(|i| i * 8).collect(), bytes))
        }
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
        // A NUMERIC column whose group holds a value past 38 digits: its
        // cells are of any length (`chunk::ColumnBuilder::push`). The engine
        // computes in 38 digits, so such a value gives the statement to the
        // row executor (the decline of `PAST_38_DIGITS`); a cell of no bytes
        // is a filler row's.
        (CData::Var { offsets, bytes }, Ty::Num) => Data::Num(
            offsets
                .windows(2)
                .map(|w| {
                    let b = &bytes[w[0] as usize..w[1] as usize];
                    match b.len() {
                        0 => Ok(PgNum::int(0)),
                        17 => Ok(match crate::core::value_codec::split_decimal_cell(b) {
                            Some((m, s)) => PgNum { m, s: s.unwrap_or(0) },
                            None => PgNum::int(0),
                        }),
                        _ => Err(crate::core::rql::expr::PAST_38_DIGITS.to_string()),
                    }
                })
                .collect::<Result<Vec<_>, String>>()?,
        ),
        (CData::Var { offsets, bytes }, Ty::Raw(_) | Ty::Opaque) => Data::Str(StrVec::plain(offsets.clone(), bytes.clone())),
        // Each cell as its stored bytes.
        (CData::Fixed { width, bytes }, Ty::Raw(_) | Ty::Opaque) => {
            Data::Str(StrVec::plain((0..=n as u32).map(|i| i * *width as u32).collect(), bytes.clone()))
        }
        (_, ty) => return Err(format!("a {class:?} chunk read as {ty:?}")),
    };
    Ok(Col { ty, db: db.clone(), data, nulls: nulls.filter(|n| n.iter().any(|x| *x)) })
}

/// Appends row `i` of `col` as a serialized cell (`size u64 | id u64 | data
/// | type u8`), the row executor's own cell for the value.
pub fn put_cell(out: &mut Vec<u8>, id: u64, col: &Col, i: usize) {
    let mut tmp = [0u8; 17];
    let (bytes, db): (&[u8], DbType) = if col.is_null(i) {
        (&[], DbType::NULL)
    } else {
        match &col.data {
            Data::Bool(v) => {
                tmp[0] = v[i] as u8;
                (&tmp[..1], DbType::BOOL)
            }
            Data::I64(v) if col.ty == Ty::Iv => {
                let iv = crate::core::pg_types::interval_between(v[i]);
                tmp[..16].copy_from_slice(&crate::core::pg_types::encode_interval(iv));
                (&tmp[..16], DbType::INTERVAL)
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
                let w = width as usize;
                if big_endian {
                    tmp[..w].copy_from_slice(&v[i].to_be_bytes()[8 - w..]);
                } else {
                    tmp[..w].copy_from_slice(&v[i].to_le_bytes()[..w]);
                }
                (&tmp[..w], db)
            }
            Data::I128(v) => {
                tmp[..16].copy_from_slice(&v[i].to_le_bytes());
                (&tmp[..16], DbType::DECIMAL)
            }
            Data::D64(v, s) => {
                tmp[..16].copy_from_slice(&(v[i] as i128 * dec_mul(*s)).to_le_bytes());
                (&tmp[..16], DbType::DECIMAL)
            }
            // The cell that says its own places.
            Data::Num(v) => {
                tmp = v[i].to_cell_array();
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
            Data::Str(v) => (
                v.get(i),
                match col.ty {
                    Ty::Raw(raw) => raw.db(),
                    // As the row executor tags a stored cell of the type.
                    Ty::Opaque => col.db.physical(),
                    _ if col.db == DbType::CHAR => DbType::CHAR,
                    _ => DbType::STRING,
                },
            ),
        }
    };
    out.extend_from_slice(&(bytes.len() as u64).to_le_bytes());
    out.extend_from_slice(&id.to_le_bytes());
    out.extend_from_slice(bytes);
    out.push(db.to_byte());
}

/// Serializes a batch as the row executor's answer rows (after the leading
/// `2` the caller writes), many rows by several workers.
pub fn put_rows(out: &mut Vec<u8>, b: &Batch) {
    const PART: usize = 8192;
    if b.rows < 2 * PART {
        return put_some(out, b, 0..b.rows);
    }
    let parts: Vec<std::ops::Range<usize>> = (0..b.rows).step_by(PART).map(|i| i..(i + PART).min(b.rows)).collect();
    let parts = super::run::par_map(parts, |rows| {
        // Most cells are a number's: 17 bytes around up to 16.
        let mut out = Vec::with_capacity(rows.len() * (8 + b.cols.len() * 33));
        put_some(&mut out, b, rows);
        out
    });
    out.reserve(parts.iter().map(Vec::len).sum());
    parts.iter().for_each(|p| out.extend_from_slice(p));
}

/// Rows `rows` of [`put_rows`].
pub(super) fn put_some(out: &mut Vec<u8>, b: &Batch, rows: std::ops::Range<usize>) {
    #[cfg(feature = "enable_long_row")]
    const LEN: usize = 8;
    #[cfg(not(feature = "enable_long_row"))]
    const LEN: usize = 4;
    for r in rows {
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
    if !matches!(col.ty, Ty::Dec(_)) || scale == DEC_SCALE {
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

/// A `character(n)` column without the blanks its values are filled up with.
pub fn without_padding(col: &mut Col) {
    if !matches!(col.db, DbType::BPCHAR(_)) {
        return;
    }
    let Data::Str(v) = &col.data else { return };
    if !(0..v.len()).any(|i| v.get(i).last() == Some(&b' ')) {
        return;
    }
    let mut out = StrVec::with_capacity(v.len());
    for i in 0..v.len() {
        out.push(super::expr::trim_pad(v.get(i)));
    }
    col.data = Data::Str(out);
}

/// A DECIMAL result column as the wire reads it at `scale` places: at that
/// scale when those are the column's own, as cells that each say their
/// places otherwise.
pub fn rescale_out(col: &mut Col, scale: u32) {
    let Ty::Dec(places) = col.ty else { return };
    let f = dec_mul(places as u32);
    if places as u32 == scale {
        match &mut col.data {
            Data::D64(v, s) if *s == scale => {
                col.data = Data::I128(v.iter().map(|x| *x as i128).collect());
                return;
            }
            _ => {}
        }
        col.widen();
        if let Data::I128(v) = &mut col.data
            && f != 1
        {
            v.iter_mut().for_each(|x| *x /= f);
        }
        return;
    }
    col.widen();
    if let Data::I128(v) = &col.data {
        col.data = Data::Num(v.iter().map(|x| num_of(*x, places)).collect());
        col.ty = Ty::Num;
    }
}

/// [`from_chunk`] taking the chunk, so integer data moves rather than copies,
/// with a DECIMAL column brought from its stored `scale` to the engine's in
/// the same pass.
pub fn from_chunk_owned(col: crate::core::columnar::chunk::Column, class: Class, ty: Ty, db: &DbType, scale: u32) -> Result<Col, String> {
    use crate::core::columnar::chunk::Data as CData;
    let n = col.rows;
    match (col.data, ty) {
        // A column of more places than the engine's scale.
        (CData::Int(v), Ty::Num) => {
            let nulls = col.validity.as_ref().map(|vv| (0..n).map(|i| !vv.is_valid(i)).collect::<Vec<bool>>());
            Ok(Col { ty, db: db.clone(), data: Data::Num(v.into_iter().map(|m| PgNum { m, s: scale }).collect()), nulls })
        }
        (CData::Int(mut v), Ty::Dec(_)) => {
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
        (CData::Var { offsets, bytes }, Ty::Str | Ty::Raw(Raw::Bytea) | Ty::Opaque) => {
            let nulls = col.validity.as_ref().map(|vv| (0..n).map(|i| !vv.is_valid(i)).collect::<Vec<bool>>());
            Ok(Col { ty, db: db.clone(), data: Data::Str(StrVec::plain(offsets, bytes)), nulls: nulls.filter(|n| n.iter().any(|x| *x)) })
        }
        (data, _) => {
            let mut c = from_chunk(&crate::core::columnar::chunk::Column { rows: n, validity: col.validity, data }, class, ty, db)?;
            rescale_in(&mut c, scale);
            Ok(c)
        }
    }
}
