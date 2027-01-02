//! The lane of a large `COPY … FROM STDIN`.
//!
//! A COPY's first rows are written as the statements they stand for, which
//! holds the session to everything an INSERT is held to (its privileges, the
//! table's locks). When nothing about the rest depends on being a statement
//! ([`Lane::open`]), they are read, encoded and checked on every core, a
//! block of whole rows at a time, and each block is appended as one write
//! (`row::table::load`), into a row table's reclaimed room first. A block the
//! lane cannot vouch for, down to a single value it would have to ask the
//! statement path about, is handed back and written as statements: its error
//! is theirs.
//!
//! Off with `RDB_COPY_LANE=0`.

use std::ops::Range;

use rclite::Arc;

use super::super::SessionState;
use super::super::declared_partition_statements::Routes;
use super::{Copy, Format};
use crate::core::columnar::exec::run;
use crate::core::columnar::store::Loading;
use crate::core::database::{Database, Relation};
use crate::core::db_type::DbType;
use crate::core::mvcc::owner::{self, OwnerKind};
use crate::core::mvcc::TxId;
use crate::core::mvcc::table_locks::TableMode;
use crate::core::row::row::{ColumnWritePayload, RowWrite};
use crate::core::row::schema::{SchemaField, TableSchema};
use crate::core::row::table::Table;
use crate::core::row::table::load::{Appended, Packed};
use crate::core::rql::declared_partitions::Scalar;
use crate::core::rql::type_modifier::{TypeModifier, assign_bytes};
use crate::core::rql::{executor, lexer_ir, nullable};
use crate::core::storage_providers::backend::DbStorageProvider;
use crate::memory_pool::{MEMORY_POOL, MemoryBlock};

/// What is gathered off the connection before it is written.
const GATHER: usize = 8 << 20;
/// The same for a row table, which gains nothing from more rows at once: less
/// of the load is in memory.
const GATHER_ROWS: usize = 2 << 20;
/// What one thread encodes, and one append writes, at a time.
const BLOCK: usize = 256 << 10;
/// And how many rows at most. A row being written takes some 1.5 KB however
/// short it is: eight megabytes of `7` were gigabytes.
const BLOCK_ROWS: usize = 4096;
/// The blocks held as rows at a time, one a thread.
const WAVE: usize = 16;

type Target = Arc<Table<DbStorageProvider>>;

/// How a column's text becomes its stored bytes.
#[derive(Clone, Copy, Debug)]
enum How {
    /// A whole number of this many bytes.
    Int(usize),
    /// Its bytes as they are.
    Text,
    /// A whole number of units of `10^-scale`, 16 bytes.
    Decimal { scale: u32, precision: u32 },
    /// `2026-03-01`.
    Date,
    /// `2026-03-01 05:06:07.089`, with `zoned` also followed by `+00` or
    /// `Z`.
    Instant { zoned: bool },
    Float,
    /// As the statement path reads its literal.
    Literal,
}

/// Where a field of the stored row comes from.
#[derive(Clone, Copy, Debug)]
enum From {
    /// The copied column at this place.
    Column(usize),
    /// Whether that column is NULL.
    IsNull(usize),
    /// Nowhere: its empty or zero bytes.
    Nothing,
}

/// What every thread reads to turn a line into a row.
struct Shape {
    schema: TableSchema,
    /// `Database::id`: whose functions the checks call.
    database: u64,
    modifiers: Vec<TypeModifier>,
    /// The row's fields in the order they are stored.
    fields: Vec<(SchemaField, From)>,
    /// Of each copied column: its field, how it is read, whether it may be
    /// NULL.
    columns: Vec<(SchemaField, How, bool)>,
    /// Their types, for a binary COPY.
    oids: Vec<i64>,
    format: Copy,
    /// What the rows are held to when the table is a partition itself.
    bound: Option<Arc<crate::core::rql::declared_partitions::RowBound>>,
}

/// The rows of one block, by the partition they go to.
struct Block {
    /// Rows by the table they go to.
    rows: Vec<(String, Vec<RowWrite>)>,
    count: u64,
    /// The copy's end marker was read: nothing after it is data.
    ended: bool,
}

/// Why a block is not written by the lane.
enum Declined {
    /// The statement path has to read it.
    Statements,
    /// These partition key values have no partition.
    Unrouted(Vec<Vec<Option<Scalar>>>),
}

pub(super) struct Lane {
    shape: Shape,
    table: String,
    /// The partitions, when the table has them, and the places of their key
    /// columns among the copied ones.
    routes: Option<(Routes, Vec<usize>)>,
    /// Rows on their way into column-only tables, fewer than a row group of
    /// each: written when there is one, and when the load ends
    /// ([`Lane::finish`]).
    loading: parking_lot::Mutex<Vec<(Target, Loading)>>,
    /// The node replicates by statements ([`Lane::sent_on`]).
    sent_on: bool,
    /// Rows go to row tables ([`GATHER_ROWS`]).
    row_table: bool,
    /// The columns the copy leaves out: NULL, with no default to give them.
    left_out: Vec<String>,
}

/// What became of a block: written, or its bytes for the statement path.
pub(super) enum Loaded {
    /// So many rows, of these bytes.
    Rows(u64, Range<usize>),
    Statements(Range<usize>),
    /// Part of it is in, and the rest could not follow.
    Failed(String),
}

pub(super) fn enabled() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| std::env::var("RDB_COPY_LANE").map_or(true, |v| v != "0"))
}

/// The types whose stored value depends on their text and their column alone.
const KNOWN: [i64; 22] = [16, 17, 20, 21, 23, 25, 114, 650, 700, 701, 829, 869, 1042, 1043, 1082, 1083, 1114, 1184, 1186, 1700, 2950, 3802];

impl Shape {
    fn of(database: u64, schema: &TableSchema, columns: &[(String, i64)], copy: &Copy) -> Option<Shape> {
        let modifiers = schema.type_modifiers.to_vec();
        let live = |f: &&SchemaField| !f.is_deleted;
        let mut taken = Vec::with_capacity(columns.len());
        for (name, oid) in columns {
            if !KNOWN.contains(oid) {
                return None;
            }
            let field = schema.fields.iter().filter(live).find(|f| f.name.eq_ignore_ascii_case(name))?;
            let scale = modifiers.iter().find(|m| !m.is_deleted && m.column.eq_ignore_ascii_case(name));
            let how = match field.db_type {
                DbType::I16 if *oid == 21 && field.size == 2 => How::Int(2),
                DbType::I32 if *oid == 23 && field.size == 4 => How::Int(4),
                DbType::I64 if *oid == 20 && field.size == 8 => How::Int(8),
                DbType::STRING if matches!(oid, 25 | 1042 | 1043) && !field.json_text => How::Text,
                DbType::DECIMAL if field.size == 16 && !crate::core::value_codec::keeps_own_scale(field) => match scale {
                    Some(m) if m.scale <= 18 => How::Decimal { scale: u32::from(m.scale), precision: u32::from(m.precision) },
                    _ => How::Literal,
                },
                DbType::DATE if field.size == 4 => How::Date,
                DbType::DATETIME if field.size == 8 && scale.is_none() => How::Instant { zoned: !field.without_time_zone },
                DbType::F64 => How::Float,
                _ => How::Literal,
            };
            taken.push((field.clone(), how, nullable::flag_field(&field.name, &schema.fields).is_some()));
        }
        let place = |name: &str| columns.iter().position(|(n, _)| n.eq_ignore_ascii_case(name));
        let mut fields = Vec::with_capacity(schema.fields.len());
        for field in &schema.fields {
            let from = if field.is_deleted {
                From::Nothing
            } else if nullable::is_flag(&field.name) {
                match place(&field.name[nullable::NULL_FLAG_PREFIX.len()..]) {
                    Some(at) => From::IsNull(at),
                    // Left out, and checked below to have no default.
                    None => From::IsNull(usize::MAX),
                }
            } else if nullable::is_hidden(&field.name) {
                // Something this does not know how to fill.
                return None;
            } else {
                match place(&field.name) {
                    Some(at) => From::Column(at),
                    // A column left out: NULL, when it can be and nothing
                    // else is said of it.
                    None if nullable::flag_field(&field.name, &schema.fields).is_some()
                        && !schema.defaults.iter().any(|d| !d.is_deleted && d.column.eq_ignore_ascii_case(&field.name)) =>
                    {
                        From::Nothing
                    }
                    None => return None,
                }
            };
            fields.push((field.clone(), from));
        }
        fields.sort_by_key(|(f, _)| f.write_order);
        Some(Shape {
            schema: schema.clone(),
            database,
            modifiers,
            fields,
            columns: taken,
            oids: columns.iter().map(|(_, oid)| *oid).collect(),
            format: copy.clone(),
            bound: None,
        })
    }

    /// One value as its column stores it; `None` asks the statement path.
    fn encode(&self, at: usize, text: &str) -> Option<MemoryBlock> {
        let (field, how, _) = &self.columns[at];
        match how {
            How::Int(width) => {
                if let Some(v) = whole(text.as_bytes())
                    && fits(v, *width)
                {
                    return Some(block(&v.to_le_bytes()[..*width]));
                }
            }
            How::Text => {
                if text.as_bytes().contains(&0) {
                    return None;
                }
                return match assign_bytes(field, text.as_bytes()) {
                    Ok(None) => Some(block(text.as_bytes())),
                    Ok(Some(held)) => Some(block(&held)),
                    Err(_) => None,
                };
            }
            How::Decimal { scale, precision } => {
                if let Some(v) = units(text.as_bytes(), *scale)
                    && crate::core::value_codec::check_numeric_precision(v, *precision, *scale).is_ok()
                {
                    return Some(block(&v.to_le_bytes()));
                }
            }
            How::Date => {
                if let (Some(days), 10) = (day(text.as_bytes()), text.len()) {
                    return Some(block(&((days - PG_EPOCH_DAYS) as i32).to_be_bytes()));
                }
            }
            How::Instant { zoned } => {
                if let Some(us) = instant(text.as_bytes(), *zoned) {
                    return Some(block(&us.to_le_bytes()));
                }
            }
            How::Float => {
                if let Some(v) = crate::core::value_codec::parse_float8(text) {
                    return Some(block(&v.to_le_bytes()));
                }
            }
            How::Literal => {}
        }
        let literal = crate::auth::quote(text);
        self.literal(at, &literal)
    }

    fn literal(&self, at: usize, literal: &str) -> Option<MemoryBlock> {
        let value = lexer_ir::encode_column_value(literal, &self.columns[at].0, &self.modifiers);
        if value.is_none() {
            // The statement path says why.
            let _ = lexer_ir::take_refusal();
        }
        value
    }

    /// The row of these values, checked as an INSERT checks one.
    fn row(&self, values: &mut [Option<MemoryBlock>]) -> Option<RowWrite> {
        if values.len() != self.columns.len() {
            return None;
        }
        if values.iter().zip(&self.columns).any(|(v, (_, _, nullable))| v.is_none() && !nullable) {
            return None;
        }
        let nulls: smallvec::SmallVec<[bool; 64]> = values.iter().map(Option::is_none).collect();
        let mut row = RowWrite { columns_writing_data: smallvec::SmallVec::with_capacity(self.fields.len()) };
        for (field, from) in &self.fields {
            let value = match from {
                From::Column(at) => values[*at].take(),
                From::IsNull(at) => Some(block(&nullable::flag_bytes(nulls.get(*at).copied().unwrap_or(true)))),
                From::Nothing => None,
            };
            let data = value.unwrap_or_else(|| {
                if field.db_type.is_variable_width() {
                    return MemoryBlock::default();
                }
                let mut zero = MEMORY_POOL.acquire(field.size as usize);
                zero.into_slice_mut().fill(0);
                zero
            });
            if !crate::core::value_codec::fits_slot(&field.db_type, field.size, data.into_slice()) {
                return None;
            }
            row.columns_writing_data.push(ColumnWritePayload {
                data,
                write_order: field.write_order as u32,
                column_type: field.db_type.physical(),
                size: field.size,
            });
        }
        executor::check_constraints_hold(&self.schema.name, &self.schema, &row.columns_writing_data, self.database).ok()?;
        if let Some(bound) = &self.bound {
            bound.hold(&row.columns_writing_data).ok()?;
        }
        Some(row)
    }
}

fn block(bytes: &[u8]) -> MemoryBlock {
    let mut b = MEMORY_POOL.acquire(bytes.len());
    b.into_slice_mut().copy_from_slice(bytes);
    b
}

/// A whole number written in digits alone.
fn whole(text: &[u8]) -> Option<i64> {
    let (negative, digits) = match text {
        [b'-', rest @ ..] => (true, rest),
        _ => (false, text),
    };
    if digits.is_empty() || digits.len() > 18 {
        return None;
    }
    let mut v = 0i64;
    for d in digits {
        let d = d.wrapping_sub(b'0');
        if d > 9 {
            return None;
        }
        v = v * 10 + i64::from(d);
    }
    Some(if negative { -v } else { v })
}

/// 2000-01-01, from which a stored date counts, in days since 1970-01-01.
const PG_EPOCH_DAYS: i64 = 10_957;

/// Digits alone, as many as there are.
fn digits(text: &[u8]) -> Option<u32> {
    text.iter().try_fold(0u32, |v, d| {
        let d = d.wrapping_sub(b'0');
        (d <= 9).then(|| v * 10 + u32::from(d))
    })
}

/// The day `text` begins with, `2026-03-01`, in days since 1970-01-01.
fn day(text: &[u8]) -> Option<i64> {
    let [y @ .., b'-', m1, m2, b'-', d1, d2] = text.get(..10)? else { return None };
    let (y, m, d) = (i64::from(digits(y)?), digits(&[*m1, *m2])?, digits(&[*d1, *d2])?);
    let real = y > 0 && (1..=12).contains(&m) && d > 0 && d <= crate::core::value_codec::days_in_month(y, m);
    real.then(|| crate::core::value_codec::days_from_civil(y, m, d))
}

/// `2026-03-01 05:06:07[.089][+00]` in microseconds since 1970. A `zoned` one
/// that names no offset is a wall clock of the session's zone, as the
/// statement path reads it.
fn instant(text: &[u8], zoned: bool) -> Option<i64> {
    let days = day(text)?;
    let mut rest = text.get(10..)?;
    let mut bare = false;
    if zoned {
        match rest.strip_suffix(b"+00").or_else(|| rest.strip_suffix(b"Z")) {
            Some(before) => rest = before,
            None => bare = true,
        }
    }
    let [b' ' | b'T', h1, h2, b':', m1, m2, b':', s1, s2, rest @ ..] = rest else { return None };
    let (h, m, s) = (digits(&[*h1, *h2])?, digits(&[*m1, *m2])?, digits(&[*s1, *s2])?);
    if h > 23 || m > 59 || s > 59 {
        return None;
    }
    let part = match rest {
        [] => 0,
        [b'.', part @ ..] if (1..=6).contains(&part.len()) => digits(part)? * 10u32.pow(6 - part.len() as u32),
        _ => return None,
    };
    let us = (days * 86_400 + i64::from(h * 3600 + m * 60 + s)) * 1_000_000 + i64::from(part);
    Some(if bare { crate::core::session_zone::current().to_utc(us) } else { us })
}

fn fits(v: i64, width: usize) -> bool {
    match width {
        2 => i16::try_from(v).is_ok(),
        4 => i32::try_from(v).is_ok(),
        _ => true,
    }
}

/// A decimal of at most `scale` places, in units of `10^-scale`.
fn units(text: &[u8], scale: u32) -> Option<i128> {
    let (negative, digits) = match text {
        [b'-', rest @ ..] => (true, rest),
        _ => (false, text),
    };
    let (before, after) = match memchr::memchr(b'.', digits) {
        Some(dot) => (&digits[..dot], &digits[dot + 1..]),
        None => (digits, &[][..]),
    };
    if before.is_empty() || (after.is_empty() && before.len() != digits.len()) || after.len() > scale as usize {
        return None;
    }
    if before.len() + scale as usize > 36 {
        return None;
    }
    let mut v = 0i128;
    for part in [before, after] {
        // Eighteen digits at a time, in a word.
        for run in part.chunks(18) {
            let mut word = 0u64;
            for d in run {
                let d = d.wrapping_sub(b'0');
                if d > 9 {
                    return None;
                }
                word = word * 10 + u64::from(d);
            }
            v = v * i128::from(10u64.pow(run.len() as u32)) + i128::from(word);
        }
    }
    v *= 10i128.pow(scale - after.len() as u32);
    Some(if negative { -v } else { v })
}

impl Shape {
    /// The rows of `bytes`, whole rows of the copy.
    fn read(&self, table: &str, bytes: &[u8], last: bool, routes: Option<(&Routes, &[usize])>) -> Result<Block, Declined> {
        let mut out = Rows {
            shape: self,
            routes,
            values: Vec::with_capacity(self.columns.len()),
            key: vec![None; routes.map_or(0, |(_, places)| places.len())],
            rows: Vec::new(),
            count: 0,
            ended: false,
            unrouted: Vec::new(),
        };
        match self.format.format {
            Format::Binary => out.binary(bytes),
            format => {
                let text = std::str::from_utf8(bytes).map_err(|_| Declined::Statements)?;
                if format == Format::Text { out.text(text) } else { out.csv(text, last) }
            }
        }
        .ok_or(Declined::Statements)?;
        if !out.unrouted.is_empty() {
            return Err(Declined::Unrouted(out.unrouted));
        }
        // By name: a partition's place changes as others are made.
        let name = |at: usize| routes.map_or(table, |(r, _)| r.name(at)).to_string();
        let rows = out.rows.into_iter().map(|(at, rows)| (name(at), rows)).collect();
        Ok(Block { rows, count: out.count, ended: out.ended })
    }
}

/// A block being read.
struct Rows<'a> {
    shape: &'a Shape,
    routes: Option<(&'a Routes, &'a [usize])>,
    values: Vec<Option<MemoryBlock>>,
    /// The current row's partition key.
    key: Vec<Option<Scalar>>,
    /// Rows by the place of their partition.
    rows: Vec<(usize, Vec<RowWrite>)>,
    count: u64,
    ended: bool,
    unrouted: Vec<Vec<Option<Scalar>>>,
}

impl Rows<'_> {
    /// The next value of the current row.
    #[inline]
    fn push(&mut self, value: Option<&str>) -> Option<()> {
        let at = self.values.len();
        if at >= self.shape.columns.len() {
            return None;
        }
        if let Some((routes, places)) = self.routes
            && let Some(i) = places.iter().position(|p| *p == at)
        {
            self.key[i] = match value {
                Some(text) => Some(routes.scalar(i, text)?),
                None => None,
            };
        }
        self.values.push(match value {
            Some(text) => Some(self.shape.encode(at, text)?),
            None => None,
        });
        Some(())
    }

    fn end_row(&mut self) -> Option<()> {
        let to = match self.routes {
            None => Some(0),
            Some((routes, _)) => {
                let to = routes.of(&self.key, self.rows.last().map(|(at, _)| *at));
                if to.is_none() {
                    if !routes.grows() {
                        return None;
                    }
                    if self.unrouted.last() != Some(&self.key) {
                        self.unrouted.push(self.key.clone());
                    }
                }
                to
            }
        };
        let row = self.shape.row(&mut self.values)?;
        self.values.clear();
        let Some(to) = to else { return Some(()) };
        if !self.unrouted.is_empty() {
            return Some(());
        }
        self.count += 1;
        match self.rows.last_mut() {
            Some((at, rows)) if *at == to => rows.push(row),
            _ => match self.rows.iter_mut().find(|(at, _)| *at == to) {
                Some((_, rows)) => rows.push(row),
                None => self.rows.push((to, vec![row])),
            },
        }
        Some(())
    }

    /// The text format: a field with an escape in it is read by the
    /// statement path's reader, the rest are their bytes.
    fn text(&mut self, text: &str) -> Option<()> {
        let copy = &self.shape.format;
        let plain_null = copy.null == "\\N";
        let bytes = text.as_bytes();
        let mut at = 0;
        while at < bytes.len() {
            let end = super::text_line_end(&bytes[at..]).map_or(bytes.len(), |p| at + p);
            let line = &text[at..at + super::without_cr(&bytes[at..end]).len()];
            let next = end + 1;
            if line == "\\." {
                self.ended = true;
                return Some(());
            }
            let b = line.as_bytes();
            let mut from = 0;
            let mut escaped = false;
            let mut search = memchr::memchr2_iter(copy.delimiter, b'\\', b);
            loop {
                let stop = search.next();
                let end = stop.unwrap_or(b.len());
                if stop.is_some() && b[end] == b'\\' {
                    // `\N` alone in its field.
                    if plain_null && end == from && b.get(end + 1) == Some(&b'N') && b.get(end + 2).is_none_or(|c| *c == copy.delimiter) {
                        self.push(None)?;
                        match search.next() {
                            Some(delimiter) => {
                                from = delimiter + 1;
                                continue;
                            }
                            None => break,
                        }
                    }
                    escaped = true;
                    break;
                }
                let field = &line[from..end];
                self.push((field != copy.null).then_some(field))?;
                from = end + 1;
                if stop.is_none() {
                    break;
                }
            }
            if escaped {
                self.values.clear();
                for value in &super::text_row(b, copy, super::Most { rows: 2, fields: self.shape.columns.len(), header: false }, 0).ok()? {
                    self.push(value.as_deref())?;
                }
            }
            self.end_row()?;
            at = next;
        }
        Some(())
    }

    fn csv(&mut self, text: &str, last: bool) -> Option<()> {
        let copy = &self.shape.format;
        let bytes = text.as_bytes();
        let mut at = 0;
        'rows: while at < bytes.len() {
            let start = at;
            loop {
                if bytes.get(at) == Some(&copy.quote) {
                    // To the closing quote; a quote or an escape inside it,
                    // or anything between it and the field's end, is for the
                    // whole reader.
                    let Some(close) = memchr::memchr(copy.quote, &bytes[at + 1..]).map(|p| at + 1 + p) else { break };
                    let after = close + 1;
                    if after < bytes.len() && bytes[after] != copy.delimiter && bytes[after] != b'\n' {
                        break;
                    }
                    self.push(Some(&text[at + 1..close]))?;
                    at = after + 1;
                    if after >= bytes.len() || bytes[after] == b'\n' {
                        self.end_row()?;
                        continue 'rows;
                    }
                    if after + 1 == bytes.len() {
                        break;
                    }
                    continue;
                }
                let stop = memchr::memchr3(copy.delimiter, b'\n', copy.quote, &bytes[at..]).map_or(bytes.len(), |p| at + p);
                let field = &text[at..stop];
                let ends = stop == bytes.len() || bytes[stop] == b'\n';
                let field = if ends { field.strip_suffix('\r').unwrap_or(field) } else { field };
                if (!ends && bytes[stop] == copy.quote) || field.contains('\r') {
                    break;
                }
                // The end only as the data's last line (`csv_rows`).
                if last && stop + 1 == bytes.len() && ends && self.values.is_empty() && field == "\\." {
                    self.ended = true;
                    return Some(());
                }
                self.push((field != copy.null).then_some(field))?;
                at = stop + 1;
                if ends {
                    self.end_row()?;
                    continue 'rows;
                }
                if at == bytes.len() {
                    break;
                }
            }
            // The rest of the block by the statement path's reader.
            self.values.clear();
            let (rows, used, ended) = super::csv_rows(&bytes[start..], copy, last, super::Most::ALL, &mut Vec::new()).ok()?;
            if used != bytes.len() - start {
                return None;
            }
            for row in &rows {
                for value in row {
                    self.push(value.as_deref())?;
                }
                self.end_row()?;
            }
            self.ended = ended;
            return Some(());
        }
        Some(())
    }

    fn binary(&mut self, bytes: &[u8]) -> Option<()> {
        let mut header = true;
        let (rows, used, ended) = super::binary_rows(bytes, &mut header, super::Most::ALL).ok()?;
        if used != bytes.len() {
            return None;
        }
        for row in rows {
            if row.len() != self.shape.columns.len() || self.routes.is_some() {
                return None;
            }
            for (at, field) in row.into_iter().enumerate() {
                let Some(bytes) = field else {
                    self.values.push(None);
                    continue;
                };
                let (_, how, _) = &self.shape.columns[at];
                let value = match how {
                    How::Int(width) if bytes.len() == *width => {
                        let mut le = bytes;
                        le.reverse();
                        block(&le)
                    }
                    How::Text => self.shape.encode(at, std::str::from_utf8(&bytes).ok()?)?,
                    _ => {
                        let param = crate::pg_params::BoundParam { value: Some(bytes), format: 1, oid: self.shape.oids[at] as i32 };
                        let literal = crate::pg_params::param_to_literal(&param).ok()?;
                        self.shape.literal(at, &literal)?
                    }
                };
                self.values.push(Some(value));
            }
            self.end_row()?;
        }
        self.ended = ended;
        Some(())
    }
}

/// Whether the end of `rows`, whole lines and one without its line feed, is
/// a line `\.`: whether that one ends a CSV copy depends on what follows it,
/// so no block ends there.
fn is_marker(rows: &[u8]) -> bool {
    let line = rows.strip_suffix(b"\r").unwrap_or(rows);
    line.strip_suffix(b"\\.").is_some_and(|before| before.is_empty() || before.ends_with(b"\n"))
}

/// Where the whole rows at the start of `buf` can be cut into blocks: each
/// block's end, the last one the end of the last whole row. Nothing when the
/// format's rows cannot be told apart without reading them.
pub(super) fn cuts(buf: &[u8], copy: &Copy, done: bool) -> Vec<usize> {
    let mut ends = Vec::with_capacity(buf.len() / BLOCK + 2);
    let mut from = 0;
    let mut last = 0;
    match copy.format {
        Format::Text => {
            while from < buf.len() {
                let full = &buf[from..(from + BLOCK).min(buf.len())];
                let past = match memchr::memchr_iter(b'\n', full).nth(BLOCK_ROWS - 1) {
                    Some(p) => from + p,
                    None if from + BLOCK < buf.len() => from + BLOCK,
                    None => break,
                };
                // (A line feed behind a backslash is one of a value.)
                last = match memchr::memchr_iter(b'\n', &buf[past..]).map(|p| past + p).find(|p| !super::escaped(buf, *p)) {
                    Some(p) => p + 1,
                    None => break,
                };
                ends.push(last);
                from = last;
            }
            if let Some(p) = memchr::memrchr_iter(b'\n', &buf[last..]).map(|p| last + p).find(|p| !super::escaped(buf, *p)) {
                last = p + 1;
                ends.push(last);
            }
        }
        Format::Csv => {
            if copy.escape != copy.quote {
                return Vec::new();
            }
            let mut quoted = false;
            let mut rows = 0;
            for p in memchr::memchr2_iter(copy.quote, b'\n', buf) {
                if buf[p] == copy.quote {
                    quoted = !quoted;
                } else if !quoted && !is_marker(&buf[last..p]) {
                    last = p + 1;
                    rows += 1;
                    if last - from >= BLOCK || rows == BLOCK_ROWS {
                        ends.push(last);
                        from = last;
                        rows = 0;
                    }
                }
            }
            if last > from {
                ends.push(last);
            }
        }
        Format::Binary => {
            let word = |at: usize| buf.get(at..at + 4).map(|b| i32::from_be_bytes([b[0], b[1], b[2], b[3]]));
            let mut at = 0;
            let mut rows = 0;
            'rows: while let Some(count) = buf.get(at..at + 2).map(|b| i16::from_be_bytes([b[0], b[1]])) {
                if count < 0 {
                    // The trailer, and nothing after it.
                    last = buf.len();
                    break;
                }
                at += 2;
                for _ in 0..count {
                    let Some(len) = word(at) else { break 'rows };
                    at += 4 + len.max(0) as usize;
                }
                if at > buf.len() {
                    break;
                }
                last = at;
                rows += 1;
                if last - from >= BLOCK || rows == BLOCK_ROWS {
                    ends.push(last);
                    from = last;
                    rows = 0;
                }
            }
            if last > from {
                ends.push(last);
            }
        }
    }
    if done && last < buf.len() && copy.format != Format::Binary {
        ends.push(buf.len());
    }
    ends
}

/// Whether every partition of the declared parent `table` is columnar, or
/// those it makes are.
pub(super) async fn columnar_parent(database: &Arc<Database>, table: &str) -> bool {
    let names = crate::core::rql::declared_partitions::partition_names(database, table, None).await.unwrap_or_default();
    let all = names.iter().all(|n| database.schema_view(n).is_some_and(|v| v.schema().special.is_columnar()));
    match names.is_empty() {
        true => crate::core::rql::declared_partitions::analytics_tables(database).await.is_ok_and(|t| t.iter().any(|t| t.eq_ignore_ascii_case(table))),
        false => all,
    }
}

impl Lane {
    /// The lane for the rest of a COPY into `table`, whose rows so far were
    /// written as statements in the session's transaction; `None` when a
    /// statement would do more to a row than the lane does.
    pub(super) async fn open(
        database: &Arc<Database>,
        state: &SessionState,
        table: &str,
        columns: &[(String, i64)],
        copy: &Copy,
    ) -> Option<Lane> {
        if !enabled() {
            return None;
        }
        // On a replicating node the rows of a column-only table still go
        // straight into its groups, and to the peers as the statements that
        // would have written them (`Lane::sent_on`); any other table's by
        // the statements, as before.
        let sent_on = database.replication.is_active();
        if copy.format == Format::Csv && (copy.escape != copy.quote || copy.forces_nulls()) {
            return None;
        }
        // The text is cut at them.
        if !(copy.delimiter.is_ascii() && copy.quote.is_ascii()) {
            return None;
        }
        let open = state.transaction.as_ref()?;
        if state.statement_failed || open.failed || open.level == super::super::IsolationLevel::Serializable {
            return None;
        }
        let tx = state.current_tx()?;
        if crate::core::rql::triggers::may_have_triggers(database, table).await {
            return None;
        }
        let rights = crate::core::rql::privileges::load_shared(database, Some(tx)).await.ok()?;
        if crate::core::rql::policies::governed(database, &rights, table, Some(tx)).await {
            return None;
        }
        let Relation::Plain(target) = database.relation(table)? else { return None };
        let schema = &target.schema;
        let given = |column: &str| columns.iter().any(|(n, _)| n.eq_ignore_ascii_case(column));
        if !plain(schema, given) {
            return None;
        }
        let left_out = schema
            .fields
            .iter()
            .filter(|f| !f.is_deleted && !nullable::is_hidden(&f.name) && !given(&f.name))
            .map(|f| f.name.to_string())
            .collect();
        if sent_on && !schema.special.is_column_only() {
            return None;
        }
        let mut shape = Shape::of(database.id, schema, columns, copy)?;
        shape.bound = crate::core::rql::declared_partitions::row_bound(database, schema, tx).await.ok()?;
        let routes = if database.declared_partitions.contains(table) {
            let routes = Routes::load(database, state, table).await?;
            let places = routes
                .key_columns()
                .iter()
                .map(|k| columns.iter().position(|(n, _)| n.eq_ignore_ascii_case(k)))
                .collect::<Option<Vec<usize>>>()?;
            Some((routes, places))
        } else {
            if !target.takes_batches() {
                return None;
            }
            None
        };
        let row_table = match routes {
            None => !schema.special.is_columnar(),
            Some(_) => !columnar_parent(database, table).await,
        };
        Some(Lane { shape, table: table.to_string(), routes, loading: Default::default(), sent_on, row_table, left_out })
    }

    /// How many bytes of the copy are gathered before they are written.
    pub(super) fn gather(&self) -> usize {
        if self.row_table { GATHER_ROWS } else { GATHER }
    }

    /// What the rows of `buf` take in memory while they are written, about:
    /// each one's columns, and its bytes as they are read, encoded, logged
    /// and appended.
    fn weight(&self, buf: &[u8]) -> u64 {
        let rows = match self.shape.format.format {
            Format::Binary => buf.len() / (2 + 4 * self.shape.columns.len()),
            _ => memchr::memchr_iter(b'\n', buf).count() + 1,
        };
        (rows * std::mem::size_of::<RowWrite>() + 4 * buf.len()) as u64
    }

    /// The table whose rows the peers are sent as statements, on a
    /// replicating node: the lane writes them into no log a peer reads.
    pub(super) fn sent_on(&self) -> Option<&str> {
        self.sent_on.then_some(self.table.as_str())
    }

    /// Reads and writes the blocks of `buf` that `ends` cuts it into (whole
    /// rows each), in order. What each became; `true` when the copy's end
    /// marker was read. `last`: nothing follows `buf`.
    pub(super) async fn load(
        &mut self,
        database: &Arc<Database>,
        state: &mut SessionState,
        buf: &[u8],
        ends: &[usize],
        last: bool,
    ) -> std::io::Result<(Vec<Loaded>, bool)> {
        let mut from = 0;
        let spans: Vec<Range<usize>> = ends
            .iter()
            .map(|end| {
                let span = from..*end;
                from = *end;
                span
            })
            .collect();
        // Between two statements a COPY is asked whether it may go on; here
        // between two blocks.
        if let Err(e) = crate::core::cancel::step().await {
            return Ok((vec![Loaded::Failed(e.as_str().to_string())], false));
        }
        // Without room for all these rows at once they are written as
        // statements, a few hundred at a time.
        let mut room = crate::core::large_memory::Growth::default();
        if self.row_table && room.reach(self.weight(buf)).is_err() {
            return Ok((spans.into_iter().map(Loaded::Statements).collect(), false));
        }
        let final_end = if last { ends.last().copied() } else { None };
        let read = |lane: &Lane, spans: &[Range<usize>]| {
            let routes = lane.routes.as_ref().map(|(r, places)| (r, &places[..]));
            off_the_reactor(|| {
                run::par_map(spans.to_vec(), |span| {
                    let closing = final_end == Some(span.end);
                    lane.shape.read(&lane.table, &buf[span], closing, routes)
                })
            })
        };
        let mut out = Vec::with_capacity(spans.len());
        // Those from `at` on, by the statements.
        let rest = |mut out: Vec<Loaded>, at: usize| {
            out.extend(spans[at..].iter().cloned().map(Loaded::Statements));
            Ok((out, false))
        };
        for (first, wave) in spans.chunks(WAVE).enumerate().map(|(n, wave)| (n * WAVE, wave)) {
            let mut blocks = read(self, wave);
            // An analytics table's missing partitions, made for all of them
            // at once, and their blocks read again.
            let keys: Vec<_> = blocks
                .iter()
                .filter_map(|b| match b {
                    Err(Declined::Unrouted(keys)) => Some(keys.iter().cloned()),
                    _ => None,
                })
                .flatten()
                .collect();
            if !keys.is_empty()
                && let Some((routes, _)) = &mut self.routes
                && routes.grow(database, state, &keys).await?
            {
                let again: Vec<usize> =
                    (0..blocks.len()).filter(|i| matches!(blocks[*i], Err(Declined::Unrouted(_)))).collect();
                let unread: Vec<Range<usize>> = again.iter().map(|i| wave[*i].clone()).collect();
                for (i, block) in again.into_iter().zip(read(self, &unread)) {
                    blocks[i] = block;
                }
            }
            let Some(tx) = state.current_tx() else { return rest(out, first) };
            for (at, block) in (first..).zip(blocks) {
                if let Err(e) = crate::core::cancel::step().await {
                    out.push(Loaded::Failed(e.as_str().to_string()));
                    return Ok((out, false));
                }
                // This one by the statements; those after it wait for it, as
                // a row it refuses ends the copy.
                let Ok(block) = block else { return rest(out, at) };
                let ended = block.ended;
                let count = block.count;
                let write = crate::core::rights::held(state.opens(database, "COPY FROM"), self.write(database, block, tx));
                match owner::under(&database.transactions, tx, OwnerKind::Block, write).await {
                    Ok(true) => {}
                    Ok(false) => return rest(out, at),
                    Err(e) => {
                        out.push(Loaded::Failed(e));
                        return Ok((out, false));
                    }
                }
                out.push(Loaded::Rows(count, spans[at].clone()));
                if ended {
                    return Ok((out, true));
                }
            }
        }
        Ok((out, false))
    }

    /// Writes a block; `Ok(false)` with nothing written when a row of it
    /// clashes or its table is no longer what it was.
    async fn write(&self, database: &Arc<Database>, block: Block, tx: TxId) -> Result<bool, String> {
        let mut targets: Vec<(Target, Vec<RowWrite>)> = Vec::with_capacity(block.rows.len());
        let mut only: Vec<(Target, Vec<RowWrite>)> = Vec::new();
        for (name, rows) in block.rows {
            let found = Box::pin(database.relation_for(&name, owner::current(), TableMode::RowExclusive)).await;
            let Ok(Some(Relation::Plain(table))) = found else { return Ok(false) };
            // (What is not allowed here the statements report.)
            if let Some(asking) = crate::core::rights::writes(database, &name, crate::core::rights::INSERT)
                && asking.await.is_err()
            {
                return Ok(false);
            }
            // (A partition partitioned itself holds no rows of its own.)
            let parted = self.routes.is_some() && database.declared_partitions.contains(&name);
            if parted || !table.takes_batches() || !same_shape(&table.schema, &self.shape.schema) {
                return Ok(false);
            }
            // What a partition declares for itself: a default of a column the
            // copy leaves out, a computed column.
            if self.routes.is_some()
                && (!plain(&table.schema, |column| !self.left_out.iter().any(|n| n.eq_ignore_ascii_case(column)))
                    || table.schema.defaults.iter().any(|d| {
                        !d.is_deleted && self.left_out.iter().any(|n| n.eq_ignore_ascii_case(&d.column))
                    })
                    || crate::core::rql::triggers::may_have_triggers(database, &name).await)
            {
                return Ok(false);
            }
            // The routes and the bound were read before this table's lock. A
            // partition made since takes rows from the default one, and a
            // table may have been attached: the statements place such a row.
            let bound = Box::pin(crate::core::rql::declared_partitions::row_bound(database, &table.schema, tx)).await?;
            let unread = self.routes.is_none() && self.shape.bound.is_none();
            if let Some(bound) = bound.filter(|b| unread || b.is_default())
                && rows.iter().any(|row| bound.hold(&row.columns_writing_data).is_err())
            {
                return Ok(false);
            }
            if table.schema.special.is_column_only() {
                only.push((table, rows));
                continue;
            }
            targets.push((table, rows));
        }
        // (Before a row of the block is taken anywhere: one that cannot be
        // packed sends the whole block to the statements.)
        let packed = off_the_reactor(|| run::par_map(targets, |(table, rows)| table.pack(rows).map(|p| (table, p))));
        let Ok(packed) = packed.into_iter().collect::<Result<Vec<(Target, Packed)>, String>>() else { return Ok(false) };
        let several = packed.len() > 1 || !only.is_empty();
        if !only.is_empty() {
            // Rows a group holds are in no log a shard's replica reads: by
            // the statements then. (`store::append` tells a change stream.)
            #[cfg(feature = "sharding_raft")]
            if crate::core::shard::capture::active() {
                return Ok(false);
            }
            // Every row held to what an INSERT holds it to before any is
            // taken: one that fails is the statement path's to report.
            for (table, rows) in &mut only {
                if crate::core::ledger_hooks::admit(&table.schema, crate::core::ledger_hooks::WriteKind::Insert).is_err()
                    || crate::core::shard_hooks::check_stamp(None, crate::core::shard_hooks::StampOp::Insert, &table.schema.name).is_err()
                    || rows.iter_mut().any(|row| table.hold_loaded(row).is_err())
                {
                    return Ok(false);
                }
            }
            let mut full: Vec<(Target, Loading)> = Vec::new();
            {
                let mut loading = self.loading.lock();
                for (table, rows) in only {
                    let at = match loading.iter().position(|(t, _)| Arc::ptr_eq(t, &table)) {
                        Some(at) => at,
                        None => {
                            loading.push((table.clone(), Loading::new(&table)));
                            loading.len() - 1
                        }
                    };
                    for row in &rows {
                        loading[at].1.push(row).map_err(|e| e.to_string())?;
                        if loading[at].1.full() {
                            full.push((table.clone(), std::mem::replace(&mut loading[at].1, Loading::new(&table))));
                        }
                    }
                }
            }
            add_groups(full, tx).await?;
        }
        for (i, (table, rows)) in packed.into_iter().enumerate() {
            match table.append_packed(&rows, tx).await.map_err(|e| e.to_string())? {
                Appended::Written => {}
                Appended::Clash if !several && i == 0 => return Ok(false),
                // Other partitions have their rows of this block already:
                // these one by one, to the one that cannot be written.
                Appended::Clash => table.insert_packed(rows, tx).await?,
            }
        }
        Ok(true)
    }
}

impl Lane {
    /// Writes the rows still on their way into column-only tables, as the
    /// load's last row groups. Called once, when the load has ended well.
    pub(in crate::pgwire) async fn finish(&mut self, database: &Arc<Database>, state: &SessionState) -> Result<(), String> {
        let rest: Vec<(Target, Loading)> = std::mem::take(&mut *self.loading.lock());
        if rest.is_empty() {
            return Ok(());
        }
        crate::core::cancel::go_on()?;
        let tx = state.current_tx().ok_or("the load's transaction ended before its rows were written")?;
        owner::under(&database.transactions, tx, OwnerKind::Block, add_groups(rest, tx)).await
    }
}

/// Encodes `loading` on every core and adds each table's row groups to it.
/// Its type is hidden: written out it is past the compiler's recursion limit.
fn add_groups(
    loading: Vec<(Target, Loading)>,
    tx: TxId,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), String>> + Send>> {
    Box::pin(async move {
        if loading.is_empty() {
            return Ok(());
        }
        // The load's first rows, which its statements wrote, wait in the
        // table's row files, and a scan comes to those last: ahead of the
        // groups here, a table's rows stay in the order they came in.
        let mut before: Vec<Target> = Vec::new();
        for (table, _) in &loading {
            if !before.iter().any(|t| Arc::ptr_eq(t, table)) {
                before.push(table.clone());
            }
        }
        for table in before {
            Box::pin(crate::core::columnar::store::gather(&*table, tx, None)).await.map_err(|e| e.to_string())?;
        }
        let encoded = off_the_reactor(|| run::par_map(loading, |(table, rows)| rows.encode().map(|g| (table, g))));
        for group in encoded {
            let (table, group) = group.map_err(|e| e.to_string())?;
            if let Some(group) = group {
                crate::core::columnar::store::append(&table, vec![group], tx).await.map_err(|e| e.to_string())?;
                // (Many small loads make many small groups.)
                crate::core::columnar::store::reclaim_soon(table);
            }
        }
        Ok(())
    })
}

/// Whether nothing the table declares makes more of a row than its columns
/// hold, with `given` the copy's own columns: no key to look up elsewhere, no
/// document kept in a table of its own, no column computed from others. An
/// identity column's values are stored as given, like a `SERIAL` one's.
fn plain(schema: &TableSchema, given: impl Fn(&str) -> bool) -> bool {
    schema.foreign_keys.is_empty()
        && schema.json_columns.is_empty()
        && schema.generated.is_empty()
        && !schema.defaults.iter().any(|d| !d.is_deleted && d.identity.is_some() && !given(&d.column))
}

/// Whether a partition stores its rows as its parent was read to.
fn same_shape(a: &TableSchema, b: &TableSchema) -> bool {
    a.fields.len() == b.fields.len()
        && a.fields.iter().zip(&b.fields).all(|(a, b)| {
            a.name == b.name
                && a.db_type == b.db_type
                && a.size == b.size
                && a.write_order == b.write_order
                && a.is_deleted == b.is_deleted
        })
        && a.checks.len() == b.checks.len()
        && a.checks.iter().zip(&b.checks).all(|(a, b)| a.shown() == b.shown() && a.is_deleted == b.is_deleted)
        && b.foreign_keys.is_empty() == a.foreign_keys.is_empty()
}

/// Work for many threads, without holding the connection's reactor thread
/// from its other tasks.
fn off_the_reactor<R>(f: impl FnOnce() -> R) -> R {
    use tokio::runtime::{Handle, RuntimeFlavor};
    match Handle::try_current().map(|h| h.runtime_flavor()) {
        Ok(RuntimeFlavor::MultiThread) => tokio::task::block_in_place(f),
        _ => f(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_block_is_bounded_in_rows_and_in_bytes() {
        let most = |buf: &[u8], sql: &str, done: bool| {
            let copy = crate::pgwire::copy::parse(sql).unwrap();
            let ends = cuts(buf, &copy, done);
            assert_eq!(ends.last(), Some(&buf.len()), "{sql}");
            assert!(ends.windows(2).all(|w| w[0] < w[1]), "{sql}");
            let mut from = 0;
            let mut most = (0, 0);
            for end in ends {
                assert_eq!(buf[end - 1], b'\n', "{sql}");
                let rows = memchr::memchr_iter(b'\n', &buf[from..end]).count();
                most = (most.0.max(rows), most.1.max(end - from));
                from = end;
            }
            most
        };
        for sql in ["COPY t FROM STDIN", "COPY t FROM STDIN (FORMAT csv)"] {
            for rows in [1, BLOCK_ROWS - 1, BLOCK_ROWS, BLOCK_ROWS + 1, 10 * BLOCK_ROWS + 7] {
                let short = b"7\n".repeat(rows);
                assert_eq!(most(&short, sql, true).0, rows.min(BLOCK_ROWS), "{sql}: {rows}");
            }
            let mut long = vec![b'x'; 1000];
            long.push(b'\n');
            let (rows, bytes) = most(&long.repeat(3000), sql, true);
            assert!(rows < BLOCK_ROWS && bytes <= BLOCK + long.len(), "{sql}: {rows} rows, {bytes} bytes");
            // A row longer than a block is one block.
            let mut huge = vec![b'x'; 2 * BLOCK];
            huge.push(b'\n');
            assert_eq!(most(&huge.repeat(3), sql, true), (1, huge.len()), "{sql}");
        }
        // A line feed behind a backslash is no row's end, one behind two is.
        let copy = crate::pgwire::copy::parse("COPY t FROM STDIN").unwrap();
        assert_eq!(cuts(b"a\\\nb\nc\\\n", &copy, false), vec![5]);
        assert_eq!(cuts(b"a\\\\\nb\\\n", &copy, false), vec![4]);
        assert_eq!(cuts(b"a\nb\\\n", &copy, true), vec![2, 5]);
        let mut run = b"7\n".repeat(BLOCK_ROWS - 1);
        run.extend_from_slice(b"x\\\ny\nz\n");
        assert_eq!(cuts(&run, &copy, false), vec![run.len() - 2, run.len()]);
        // A CSV line `\.` stays with what follows it.
        let csv = crate::pgwire::copy::parse("COPY t FROM STDIN (FORMAT csv)").unwrap();
        assert_eq!(cuts(b"a\n\\.\n", &csv, false), vec![2]);
        assert_eq!(cuts(b"a\n\\.\r\n", &csv, true), vec![2, 6]);
        assert_eq!(cuts(b"a\n\\.\nb\n", &csv, false), vec![7]);
        // The rows of a gather not ended yet wait for their rest.
        let copy = crate::pgwire::copy::parse("COPY t FROM STDIN").unwrap();
        let mut open = b"7\n".repeat(BLOCK_ROWS + 5);
        let whole = open.len();
        open.extend_from_slice(b"12");
        assert_eq!(cuts(&open, &copy, false), vec![2 * BLOCK_ROWS, whole]);
    }
}
