use log::{error, warn};
use smallvec::SmallVec;

use crate::core::row::row::{ColumnWritePayload, RowWrite};
use crate::core::row::schema::SchemaField;
use crate::core::{db_type::DbType, rql::lexer_s1::QueryPurpose};

use crate::memory_pool::{MEMORY_POOL, MemoryBlock};

/// Convert a string value to a MemoryBlock based on the database type
#[inline(always)]
/// Encodes one SQL literal for `db_type`.
///
/// `None` means the literal is not a value of that type. It used to mean a
/// zero: every numeric arm ended in `unwrap_or_default()`, so
/// `INSERT INTO t (n) VALUES ('abc')` on an integer column stored `0` and
/// reported success. Silently substituting a plausible value for one the caller
/// actually wrote is the worst available answer — worse than rejecting the
/// statement, and worse than storing nothing.
/// Encodes a literal for a column that declares a decimal scale.
///
/// A `NUMERIC(38,16)` column holds sixteen fractional digits; encoding at the
/// engine's default nine would drop the last seven and report success.
///
/// The places past the scale round half away from zero, and a value past the
/// declared precision is refused as `numeric field overflow` — the reason is
/// left in [`REFUSAL`] for the caller to report. Both are what PostgreSQL's
/// assignment does; this truncated, so `20.169` and `20.165` both stored 20.16,
/// and took any number of integer digits.
/// The type `value`, a literal written for `field`, is read at.
///
/// A `timestamp` column reads its literals with their zone discarded
/// ([`SchemaField::literal_type`]), and a `timestamptz` one converts it. A
/// cast written on the literal says which of the two it is, whatever the
/// column: `'… 10:00+02'::timestamptz` is the 08:00 UTC instant, which a
/// `timestamp` column holds as 08:00 (the session is UTC), and
/// `'… 10:00+02'::timestamp` is 10:00 in either. The cast is otherwise
/// dropped before the literal is read (`strip_redundant_cast`), which is why
/// it is looked at here.
pub(crate) fn literal_type_for(value: &str, field: &SchemaField) -> DbType {
    let own = field.literal_type();
    if !matches!(own, DbType::DATETIME | DbType::TIMESTAMP) {
        return own;
    }
    let value = value.trim();
    let stripped = crate::core::rql::column_default::strip_redundant_cast(value);
    if stripped.len() == value.len() {
        return own;
    }
    let cast = value[stripped.len()..].trim_start().trim_start_matches("::").trim();
    if cast.eq_ignore_ascii_case("timestamptz") {
        DbType::DATETIME
    } else if cast.eq_ignore_ascii_case("timestamp") {
        DbType::TIMESTAMP
    } else {
        own
    }
}

fn value_to_mb_scaled(
    value_str: &str,
    db_type: &DbType,
    scale: Option<u32>,
    precision: Option<u32>,
    own_scale: bool,
) -> Option<MemoryBlock> {
    let value_str = crate::core::rql::column_default::strip_redundant_cast(value_str.trim());
    // An unconstrained NUMERIC that keeps each value's own scale: the number
    // as written, every digit and its display scale.
    if *db_type == DbType::DECIMAL && own_scale && !value_str.trim().eq_ignore_ascii_case("NULL") {
        let cell = crate::core::value_codec::own_scale_cell_any(value_str)?;
        // A declared `NUMERIC(p, s)` past 38 digits keeps its values so too,
        // held to the declaration.
        let cell = match crate::core::value_codec::hold_declared_numeric(cell, scale, precision) {
            Ok(cell) => cell,
            Err(reason) => {
                REFUSAL.with(|r| *r.borrow_mut() = Some(reason));
                return None;
            }
        };
        let mut mb = MEMORY_POOL.acquire(cell.len());
        mb.into_slice_mut().copy_from_slice(&cell);
        return Some(mb);
    }
    if let (DbType::DECIMAL, Some(scale)) = (db_type, scale) {
        let text = value_str.trim().trim_matches('\'').trim_matches('"');
        // NULL is not a number to be parsed at a scale; it is the absence of
        // one, and `value_to_mb` below turns it into the empty block this
        // engine stores for NULL. Falling into `parse_decimal_scaled` with it
        // returned `None`, which the insert path reads as "this row could not
        // be built" — reported as "Cannot insert row due to schema mismatch",
        // naming neither the column nor the value. A `numeric(18,8)` column
        // holding NULL is ordinary, so this refused ordinary rows.
        if !text.eq_ignore_ascii_case("NULL") {
            // Past an i128 and past a declared precision of 38 or fewer: the
            // value overflows the column, PostgreSQL's 22003.
            let Some(value) = crate::core::value_codec::parse_decimal_rounded(text, scale) else {
                if let Some(p) = precision.filter(|p| (1..=38).contains(p) && *p >= scale)
                    && text.parse::<f64>().is_ok_and(f64::is_finite)
                {
                    REFUSAL.with(|r| {
                        *r.borrow_mut() = Some(format!(
                            "numeric field overflow: a field with precision {p}, scale {scale} must round to an \
                             absolute value less than 10^{}",
                            p - scale
                        ))
                    });
                }
                return None;
            };
            if let Err(reason) =
                crate::core::value_codec::check_numeric_precision(value, precision.unwrap_or(0), scale)
            {
                REFUSAL.with(|r| *r.borrow_mut() = Some(reason));
                return None;
            }
            let bytes = value.to_le_bytes();
            let mut mb = MEMORY_POOL.acquire(bytes.len());
            mb.into_slice_mut().copy_from_slice(&bytes);
            return Some(mb);
        }
    }
    value_to_mb(value_str, db_type)
}

thread_local! {
    /// Why the last `insert_row_with_defaults` on this thread refused a value,
    /// in PostgreSQL's words. The function answers `None` for every failure,
    /// and its callers reported each one as a "schema mismatch" (XX000); this
    /// carries the real reason, and with it the real SQLSTATE, to the one
    /// caller that reports it. Same thread by construction: the build is
    /// synchronous and the caller reads it before its next `await`.
    static REFUSAL: std::cell::RefCell<Option<String>> = const { std::cell::RefCell::new(None) };
}

/// Takes the reason the last insert build on this thread refused a value.
pub fn take_refusal() -> Option<String> {
    REFUSAL.with(|r| r.borrow_mut().take())
}

/// PostgreSQL's 42804 for `value`, a constant no string, where its own type
/// has no assignment to the column's: `true` for an integer, `5` for a date.
/// (`None` for a MySQL or SQL Server client, whose servers convert.)
pub(super) fn constant_mismatch(field: &SchemaField, value: &str) -> Option<String> {
    let value = value.trim();
    let number = value.strip_prefix(['-', '+']).unwrap_or(value);
    let from = if value.eq_ignore_ascii_case("TRUE") || value.eq_ignore_ascii_case("FALSE") {
        "boolean"
    } else if !number.starts_with(|c: char| c.is_ascii_digit()) || number.parse::<f64>().is_err() {
        return None;
    } else {
        match number.parse::<i64>() {
            Ok(n) if n <= i64::from(i32::MAX) => "integer",
            Ok(_) => "bigint",
            Err(_) => "numeric",
        }
    };
    let takes = match field.db_type {
        DbType::BOOL => from == "boolean",
        DbType::DATE | DbType::DATETIME | DbType::TIME | DbType::TIMETZ | DbType::INTERVAL | DbType::UUID | DbType::BYTEA => false,
        _ => !is_number(&field.db_type) || from != "boolean",
    };
    (!takes && !crate::core::statement_clock::front_end()).then(|| of_type(field, from))
}

fn of_type(field: &SchemaField, from: &str) -> String {
    let to = match field.literal_type() {
        DbType::DATETIME => "timestamp with time zone",
        DbType::TIMESTAMP => "timestamp without time zone",
        DbType::TIME => "time without time zone",
        other => crate::core::value_codec::pg_input_type_name(&other),
    };
    format!("column \"{}\" is of type {to} but expression is of type {from}", field.name)
}

fn is_number(db_type: &DbType) -> bool {
    matches!(
        db_type,
        DbType::I8 | DbType::I16 | DbType::I32 | DbType::I64 | DbType::I128 | DbType::U8 | DbType::U16 | DbType::U32
            | DbType::U64 | DbType::U128 | DbType::F32 | DbType::F64 | DbType::DECIMAL
    )
}

fn note_refusal(field: &SchemaField, value: &str) {
    let message = constant_mismatch(field, value).unwrap_or_else(|| crate::core::value_codec::refusal_for_column(field, value));
    REFUSAL.with(|r| *r.borrow_mut() = Some(message));
}

fn value_to_mb(value_str: &str, db_type: &DbType) -> Option<MemoryBlock> {
    // `'x'::text` is a value, not the four tokens it looks like.
    //
    // A client pins a literal to a type this way whenever the parameter's type
    // would otherwise be ambiguous, and query builders emit it constantly.
    // PostgreSQL's parser resolves the cast and stores `x`. Here the quote
    // stripping below only fires when the text both starts *and* ends with a
    // quote, so a trailing cast left it alone and the whole token — quotes,
    // colons and type name — was stored as the value. Every later read then
    // returned `'x'::text` where the application had written `x`.
    //
    // The column already says what type the value is, so the cast says nothing
    // it does not; `strip_redundant_cast` removes only a cast applied to a
    // whole literal, and leaves anything it cannot vouch for to be parsed as
    // before.
    // `2.5` into an integer column: the integer PostgreSQL assigns (3), not
    // a refusal of the fraction. Read before the cast is stripped, which
    // decides how a tie rounds.
    // PostgreSQL's own integer types; an unsigned one is this engine's and
    // keeps refusing a fraction.
    if matches!(db_type, DbType::I8 | DbType::I16 | DbType::I32 | DbType::I64) {
        if let Some(rounded) = crate::core::value_codec::integer_from_number_literal(value_str) {
            return value_to_mb(&rounded, db_type);
        }
    }
    let value_str = crate::core::rql::column_default::strip_redundant_cast(value_str.trim());

    #[inline(always)]
    fn strip_surrounding_quotes(s: &str) -> &str {
        let s = s.trim();
        if (s.starts_with('"') && s.ends_with('"')) || (s.starts_with('\'') && s.ends_with('\'')) {
            if s.len() >= 2 {
                return &s[1..s.len() - 1];
            }
        }
        s
    }

    /// Parses a scalar, reporting a bad literal instead of substituting a zero.
    #[inline]
    fn parse_scalar<T: std::str::FromStr>(value_str: &str, db_type: &DbType) -> Option<T> {
        match strip_surrounding_quotes(value_str).parse::<T>() {
            Ok(value) => Some(value),
            Err(_) => {
                warn!(
                    "{:?} column cannot take the literal {:?}",
                    db_type, value_str
                );
                None
            }
        }
    }

    #[inline(always)]
    fn parse_postgres_bool(s: &str) -> Option<u8> {
        crate::core::value_codec::parse_bool(s).map(u8::from)
    }

    // An unquoted NULL is the keyword; `'NULL'` is a four-character string.
    // Distinguishing them is why `parse_csv_values` keeps the quotes.
    if value_str.trim().eq_ignore_ascii_case("NULL") {
        // Fixed-width columns are padded to their slot by `fit_to_width`; a
        // STRING simply stores nothing. Neither is a true SQL NULL yet — see
        // `docs/postgres-compatibility.md` — but both beat storing the
        // four-character text "NULL".
        return Some(MemoryBlock::default());
    }

    Some(match db_type {
        DbType::I8 => {
            let val: i8 = parse_scalar::<i8>(value_str, db_type)?;
            let bytes = val.to_le_bytes();
            let mut mb = MEMORY_POOL.acquire(bytes.len());
            mb.into_slice_mut().copy_from_slice(&bytes);
            mb
        }
        DbType::I16 => {
            let val: i16 = parse_scalar::<i16>(value_str, db_type)?;
            let bytes = val.to_le_bytes();
            let mut mb = MEMORY_POOL.acquire(bytes.len());
            mb.into_slice_mut().copy_from_slice(&bytes);
            mb
        }
        DbType::I32 => {
            let val: i32 = parse_scalar::<i32>(value_str, db_type)?;
            let bytes = val.to_le_bytes();
            let mut mb = MEMORY_POOL.acquire(bytes.len());
            mb.into_slice_mut().copy_from_slice(&bytes);
            mb
        }
        DbType::I64 => {
            let val: i64 = parse_scalar::<i64>(value_str, db_type)?;
            let bytes = val.to_le_bytes();
            let mut mb = MEMORY_POOL.acquire(bytes.len());
            mb.into_slice_mut().copy_from_slice(&bytes);
            mb
        }
        DbType::I128 => {
            let val: i128 = parse_scalar::<i128>(value_str, db_type)?;
            let bytes = val.to_le_bytes();
            let mut mb = MEMORY_POOL.acquire(bytes.len());
            mb.into_slice_mut().copy_from_slice(&bytes);
            mb
        }
        DbType::U8 => {
            let val: u8 = parse_scalar::<u8>(value_str, db_type)?;
            let bytes = val.to_le_bytes();
            let mut mb = MEMORY_POOL.acquire(bytes.len());
            mb.into_slice_mut().copy_from_slice(&bytes);
            mb
        }
        DbType::U16 => {
            let val: u16 = parse_scalar::<u16>(value_str, db_type)?;
            let bytes = val.to_le_bytes();
            let mut mb = MEMORY_POOL.acquire(bytes.len());
            mb.into_slice_mut().copy_from_slice(&bytes);
            mb
        }
        DbType::U32 => {
            let val: u32 = parse_scalar::<u32>(value_str, db_type)?;
            let bytes = val.to_le_bytes();
            let mut mb = MEMORY_POOL.acquire(bytes.len());
            mb.into_slice_mut().copy_from_slice(&bytes);
            mb
        }
        DbType::U64 => {
            let val: u64 = parse_scalar::<u64>(value_str, db_type)?;
            let bytes = val.to_le_bytes();
            let mut mb = MEMORY_POOL.acquire(bytes.len());
            mb.into_slice_mut().copy_from_slice(&bytes);
            mb
        }
        DbType::U128 => {
            let val: u128 = parse_scalar::<u128>(value_str, db_type)?;
            let bytes = val.to_le_bytes();
            let mut mb = MEMORY_POOL.acquire(bytes.len());
            mb.into_slice_mut().copy_from_slice(&bytes);
            mb
        }
        DbType::F32 => {
            // A float's range is PostgreSQL's: `'1e400'` is out of range, not infinity.
            let val: f32 = crate::core::value_codec::parse_float4(strip_surrounding_quotes(value_str))?;
            let bytes = val.to_le_bytes();
            let mut mb = MEMORY_POOL.acquire(bytes.len());
            mb.into_slice_mut().copy_from_slice(&bytes);
            mb
        }
        DbType::F64 => {
            // A float's range is PostgreSQL's: `'1e400'` is out of range, not infinity.
            let val: f64 = crate::core::value_codec::parse_float8(strip_surrounding_quotes(value_str))?;
            let bytes = val.to_le_bytes();
            let mut mb = MEMORY_POOL.acquire(bytes.len());
            mb.into_slice_mut().copy_from_slice(&bytes);
            mb
        }
        DbType::BOOL => {
            let stripped = strip_surrounding_quotes(value_str);
            // Refused, not defaulted: storing `false` for `'maybe'` was a wrong
            // value reported as success. PostgreSQL answers 22P02.
            let val_u8 = parse_postgres_bool(stripped)?;
            let bytes = val_u8.to_le_bytes();
            let mut mb = MEMORY_POOL.acquire(bytes.len());
            mb.into_slice_mut().copy_from_slice(&bytes);
            mb
        }
        // Timestamps, UUIDs and addresses all arrive as quoted text and share
        // one encoder with the `UPDATE` path, so the two cannot drift apart on
        // what they accept. An unparsable literal yields an empty block rather
        // than a plausible-looking zero value.
        // `TIMESTAMP` is a `timestamp` column's literal: its zone is discarded.
        // Without quotes a number is a count of microseconds.
        DbType::DATETIME | DbType::TIMESTAMP | DbType::UUID | DbType::INET | DbType::CIDR | DbType::DECIMAL => {
            match crate::core::value_codec::encode_written_literal(db_type, value_str) {
                Some(bytes) => {
                    let mut mb = MEMORY_POOL.acquire(bytes.len());
                    mb.into_slice_mut().copy_from_slice(&bytes);
                    mb
                }
                // Refused rather than stored empty: an empty block reads back
                // as a zero timestamp, a nil UUID or an empty value — a wrong
                // value reported as success.
                None => return None,
            }
        }
        // A legacy `CHAR`: held to one character and stored in its four
        // bytes (`value_codec::legacy_char_assign`). Copied in as text, the
        // value was cut at four bytes by `fit_to_width` and reported stored.
        DbType::CHAR => {
            let stripped = crate::core::value_codec::unquote_sql(value_str);
            match crate::core::value_codec::legacy_char_assign(&stripped) {
                Ok(bytes) => {
                    let mut mb = MEMORY_POOL.acquire(bytes.len());
                    mb.into_slice_mut().copy_from_slice(&bytes);
                    mb
                }
                Err(reason) => {
                    REFUSAL.with(|r| *r.borrow_mut() = Some(reason));
                    return None;
                }
            }
        }
        DbType::STRING => {
            // `unquote_sql` rather than `strip_surrounding_quotes`: the outer
            // pair is not the whole story, since a quote inside the literal is
            // written doubled and has to be collapsed back to one.
            //
            // An unquoted number is its value's text, as PostgreSQL's
            // assignment renders it: `1e1` is '10', `+9` is '9'.
            let stripped = match crate::core::value_codec::written_constant_text(value_str) {
                Some(text) => std::borrow::Cow::Owned(text),
                None => crate::core::value_codec::unquote_sql(value_str),
            };
            let b = stripped.as_bytes();
            let mut mb = MEMORY_POOL.acquire(b.len());
            mb.into_slice_mut().copy_from_slice(b);
            mb
        }
        // `json`: the text as written, checked to be one document
        // (`json_in` validates and keeps the text, whitespace, key order and
        // duplicates included).
        DbType::JSONTEXT => {
            let stripped = crate::core::value_codec::unquote_sql(value_str);
            if let Err(e) = crate::core::value_codec::check_json_text(&stripped) {
                REFUSAL.with(|r| *r.borrow_mut() = Some(e));
                return None;
            }
            let b = stripped.as_bytes();
            let mut mb = MEMORY_POOL.acquire(b.len());
            mb.into_slice_mut().copy_from_slice(b);
            mb
        }
        // A document, stored as the bytes `core::jsonb` encodes it to. Parsed
        // here rather than anywhere later, because this is the last point at
        // which the statement can still be refused: bytes that are not a
        // document would otherwise be stored and read back as one.
        DbType::JSONB => {
            let stripped = crate::core::value_codec::unquote_sql(value_str);
            let encoded = crate::core::jsonb::encode_text(&stripped).ok()?;
            let mut mb = MEMORY_POOL.acquire(encoded.len());
            mb.into_slice_mut().copy_from_slice(&encoded);
            mb
        }
        // `byteain`, from the literal as written: its quotes are undone once
        // (an `E'…'` string's escapes included), and input PostgreSQL refuses
        // fails the statement. Through the shared arm below, the quotes were
        // undone twice and a refused value was stored as zero bytes.
        DbType::BYTEA => {
            let bytes = match crate::core::value_codec::encode_bytea_sql(value_str) {
                Ok(bytes) => bytes,
                Err(e) => {
                    warn!("Refused BYTEA value {:?}: {}", value_str, e);
                    return None;
                }
            };
            let mut mb = MEMORY_POOL.acquire(bytes.len());
            mb.into_slice_mut().copy_from_slice(&bytes);
            mb
        }
        // Variable-width values with a syntax of their own: `\xdeadbeef` and
        // `{a,b,NULL}`. Both share the STRING storage mechanism.
        // Every type whose literal is text with a syntax of its own, sharing
        // one encoder so the `INSERT` and `UPDATE` paths cannot disagree about
        // what they accept.
        DbType::ARRAY
        | DbType::ARRAYOF(_)
        | DbType::INTERVAL
        | DbType::MACADDR
        | DbType::MACADDR8
        | DbType::BIT
        | DbType::VARBIT
        | DbType::DATE
        | DbType::TIME
        | DbType::TIMETZ
        | DbType::POINT
        | DbType::LINE
        | DbType::LSEG
        | DbType::BOX
        | DbType::PATH
        | DbType::VECTOR
        | DbType::HALFVEC
        | DbType::SPARSEVEC
        | DbType::TSVECTOR
        | DbType::RECORD
        | DbType::POLYGON
        | DbType::CIRCLE
        | DbType::INT4RANGE
        | DbType::INT8RANGE
        | DbType::NUMRANGE
        | DbType::TSRANGE
        | DbType::TSTZRANGE
        | DbType::DATERANGE => {
            if crate::core::value_codec::number_for_a_date(db_type, value_str) {
                return None;
            }
            // `unquote_sql`, exactly as `STRING` above uses it, and for the
            // same reason: a quote inside the literal is written doubled and
            // has to be collapsed back to one. Merely stripping the outer pair
            // stored `{"has ''quote''"}` — an array element with two quotes
            // where the source had one. Nothing failed; the value was simply
            // no longer the value.
            let stripped = crate::core::value_codec::unquote_sql(value_str);
            match crate::core::value_codec::encode_literal(db_type, &stripped) {
                Some(bytes) => {
                    let mut mb = MEMORY_POOL.acquire(bytes.len());
                    mb.into_slice_mut().copy_from_slice(&bytes);
                    mb
                }
                // Refused rather than stored empty: an empty block reads back
                // as a zero timestamp, a nil UUID or an empty value — a wrong
                // value reported as success.
                None => return None,
            }
        }
        // Marker types carry no value. This used to panic, which made a column
        // of an unhandled type a way to kill the worker doing the insert.
        // Reporting-only: a JSON column is written as the UUID reference it
        // holds, never through this.
        DbType::JSON | DbType::BPCHAR(_) | DbType::UNKNOWN | DbType::NULL | DbType::START | DbType::END => {
            MemoryBlock::default()
        }
    })
}

/// Whether `value` is a literal there is nothing to evaluate in: digits with
/// at most one point between them, a `-` before them or not, or one
/// single-quoted string holding no quote and no backslash.
///
/// Such a value is neither an expression nor NULL, which is what
/// [`crate::core::rql::expr::needs_evaluation`] and
/// [`crate::core::rql::lexer_query::looks_like_row_expression`] would each
/// find by scanning it — the second twice over, for nesting. A loaded row is
/// nothing but these, and every one of its values was scanned by both for
/// the NOT NULL check and again to be encoded: a quarter of a bulk load.
/// `plain_literals_are_what_the_scans_say` holds this to them.
pub(crate) fn plain_literal(value: &str) -> bool {
    match value.trim().as_bytes() {
        [b'\'', inner @ .., b'\''] => !inner.iter().any(|c| *c == b'\'' || *c == b'\\'),
        number => {
            let digits = number.strip_prefix(b"-").unwrap_or(number);
            let mut parts = digits.splitn(2, |c| *c == b'.');
            let whole = parts.next().unwrap_or(&[]);
            let all_digits = |part: &[u8]| !part.is_empty() && part.iter().all(u8::is_ascii_digit);
            all_digits(whole) && parts.next().is_none_or(all_digits)
        }
    }
}

/// Why a value written as a bare name has no value to give, in PostgreSQL's
/// words: `nosuch`, `"nosuch"` or `x.y` where a value belongs (`VALUES (…)`,
/// `SET c = …`) names a column, and there is none — `VALUES` sees no column
/// at all, so even one of the table's own is unknown there.
///
/// The name used to be taken for its own text: `UPDATE t SET s = nosuch`
/// stored the string "nosuch" and reported success, as did `INSERT … VALUES
/// (…, s)`. `None` for anything else, the keywords that are values (`NULL`,
/// `TRUE`, `CURRENT_DATE`, `DEFAULT`, …) among it; the caller asks only of a
/// value that names none of the columns it can see.
pub(crate) fn bare_name_refusal(value: &str) -> Option<String> {
    let value = value.trim();
    let word = |w: &str| {
        w.chars().next().is_some_and(|c| c.is_alphabetic() || c == '_')
            && w.chars().all(|c| c.is_alphanumeric() || c == '_' || c == '$')
    };
    if let Some(inner) = value.strip_prefix('"').and_then(|v| v.strip_suffix('"')) {
        return (!inner.is_empty() && !inner.contains('"'))
            .then(|| format!("column \"{}\" does not exist", inner));
    }
    if let Some((qualifier, column)) = value.split_once('.') {
        return (word(qualifier) && word(column))
            .then(|| format!("missing FROM-clause entry for table \"{}\"", qualifier.to_lowercase()));
    }
    if !word(value) {
        return None;
    }
    const VALUE_KEYWORDS: &[&str] = &[
        "NULL", "TRUE", "FALSE", "DEFAULT", "CURRENT_DATE", "CURRENT_TIME",
        "CURRENT_TIMESTAMP", "LOCALTIME", "LOCALTIMESTAMP", "CURRENT_USER",
        "SESSION_USER", "USER", "CURRENT_ROLE", "CURRENT_CATALOG", "CURRENT_SCHEMA",
        // Not keywords in PostgreSQL, but the engine's own float renderings:
        // a value it wrote back into a statement must read as it did.
        "NAN", "INFINITY", "INF",
    ];
    if VALUE_KEYWORDS.iter().any(|k| value.eq_ignore_ascii_case(k)) {
        return None;
    }
    Some(format!("column \"{}\" does not exist", value.to_lowercase()))
}

/// Whether a value written in `VALUES` is NULL: the keyword, or a constant
/// expression that evaluates to NULL (`NULLIF(1, 1)`, `NULL::text`).
///
/// The companion flag was set only for the keyword, so an expression that
/// came out NULL was stored as the type's filler (`''`, `0`) and read back
/// as that, not as NULL.
pub(crate) fn written_null(value: &str) -> bool {
    let value = value.trim();
    if value.eq_ignore_ascii_case("NULL") {
        return true;
    }
    if plain_literal(value) {
        return false;
    }
    if !(crate::core::rql::expr::needs_evaluation(value)
        || crate::core::rql::lexer_query::looks_like_row_expression(value))
    {
        return false;
    }
    // A call that consumes a sequence value is not evaluated to ask whether
    // it is NULL (it never is): evaluated here and again by the write, every
    // `VALUES (nextval('s'), …)` took two values and stored the second.
    if crate::core::sql_scan::contains_ignore_ascii_case(value, b"nextval")
        || crate::core::sql_scan::contains_ignore_ascii_case(value, b"setval")
    {
        return false;
    }
    let empty = crate::core::row::row::Row {
        position: 0,
        length: 0,
        columns: smallvec::SmallVec::new(),
    };
    crate::core::rql::expr::parse(value, &[])
        .and_then(|expr| crate::core::rql::expr::eval(&expr, &empty, &[]))
        .is_ok_and(|v| v.is_null())
}

/// Attempts to parse a QueryPurpose::InsertRow variant into a RowWrite object, using the provided schema.
/// Returns None if the QueryPurpose is not InsertRow or parsing fails.
/// Handles multi-line, whitespace, and trailing comma issues robustly.
/// The `(column, literal)` pairs an `INSERT` assigns, for constraint checks
/// that need the written values before the row is built.
///
/// Returns `None` when the statement does not have the shape this understands,
/// leaving the full parser to report why.
pub fn assignments_of_insert(sql: &str) -> Option<Vec<(String, String)>> {
    let sql = match returning_split(sql) {
        Some((head, _)) => head,
        None => sql,
    };
    // Searched in place: `find_word` compares case-insensitively, so the
    // upper-cased copy of the statement each call made was only a cost
    // (every row of an upsert pays it, twice).
    let head = sql.trim_start().as_bytes();
    if head.len() < "INSERT INTO".len() || !head[.."INSERT INTO".len()].eq_ignore_ascii_case(b"INSERT INTO") {
        return None;
    }

    let columns_open = sql.find('(')?;
    let columns_close = matching_paren(sql, columns_open)?;
    let columns: Vec<String> = column_items(&sql[columns_open + 1..columns_close])
        .into_iter()
        .map(|c| c.trim_matches('"').to_string())
        .filter(|c| !c.is_empty())
        .collect();

    let values_at = find_word(sql, "VALUES", columns_close)?;
    let values_open = sql[values_at..].find('(')? + values_at;
    let values_close = matching_paren(sql, values_open)?;
    let values = split_values(&sql[values_open + 1..values_close]);

    if columns.len() != values.len() {
        return None;
    }
    Some(columns.into_iter().zip(values).collect())
}

/// `OVERRIDING SYSTEM VALUE` or `OVERRIDING USER VALUE` in an `INSERT`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Overriding {
    System,
    User,
}

/// The `INSERT` without its `OVERRIDING { SYSTEM | USER } VALUE` clause, and
/// which one it was; the text unchanged and `None` when it has none. The
/// clause sits between the column list and `VALUES` or the query, at the
/// top level.
pub fn split_overriding(sql: &str) -> Result<(String, Option<Overriding>), String> {
    let Some(at) = crate::core::rql::join::find_keyword(sql, "OVERRIDING", 0) else {
        return Ok((sql.to_string(), None));
    };
    let malformed = || "syntax error at or near \"OVERRIDING\": expected OVERRIDING SYSTEM VALUE or OVERRIDING USER VALUE".to_string();
    let rest = &sql[at + "OVERRIDING".len()..];
    let mut words = rest.split_whitespace();
    let kind = match words.next().map(str::to_ascii_uppercase).as_deref() {
        Some("SYSTEM") => Overriding::System,
        Some("USER") => Overriding::User,
        _ => return Err(malformed()),
    };
    let value_word = words.next().ok_or_else(malformed)?;
    if !value_word.eq_ignore_ascii_case("VALUE") {
        return Err(malformed());
    }
    // The end of `VALUE`, found in the text after the clause's second word.
    let after_kind = rest.trim_start();
    let after_kind = &after_kind[after_kind.find(char::is_whitespace).ok_or_else(malformed)?..];
    let value_at = after_kind.len() - after_kind.trim_start().len();
    let end = sql.len() - after_kind.len() + value_at + "VALUE".len();
    let text = format!("{} {}", sql[..at].trim_end(), sql[end..].trim_start());
    Ok((text, Some(kind)))
}

/// The `INSERT` with the assignments of the columns in `names` taken out of
/// its column list and its `VALUES` tuple, the rest of the statement as
/// written; `None` when it does not have the shape
/// [`assignments_of_insert`] reads, or that would leave no column.
///
/// For a value about to be supplied by the engine in place of the one
/// written (a `DEFAULT` the engine computed), which appended beside it would
/// name the column twice: the row builder kept the first, so the computed
/// value was dropped and the written `DEFAULT` stored an empty value.
pub fn without_insert_assignments(sql: &str, names: &[String]) -> Option<String> {
    let (head, returning) = match returning_split(sql) {
        Some((head, tail)) => (head, Some(tail)),
        None => (sql, None),
    };
    let columns_open = head.find('(')?;
    let columns_close = matching_paren(head, columns_open)?;
    let values_at = find_word(head, "VALUES", columns_close)?;
    let values_open = head[values_at..].find('(')? + values_at;
    let values_close = matching_paren(head, values_open)?;
    let columns = column_items(&head[columns_open + 1..columns_close]);
    let values = split_values(&head[values_open + 1..values_close]);
    if columns.len() != values.len() {
        return None;
    }
    let kept: Vec<(&str, String)> = columns
        .into_iter()
        .zip(values)
        .filter(|(c, _)| !names.iter().any(|n| n.eq_ignore_ascii_case(c.trim_matches('"'))))
        .collect();
    if kept.is_empty() {
        return None;
    }
    let mut out = String::with_capacity(sql.len());
    out.push_str(&head[..=columns_open]);
    out.push_str(&kept.iter().map(|(c, _)| *c).collect::<Vec<_>>().join(", "));
    out.push_str(&head[columns_close..=values_open]);
    out.push_str(&kept.iter().map(|(_, v)| v.as_str()).collect::<Vec<_>>().join(", "));
    out.push_str(&head[values_close..]);
    if let Some(returning) = returning {
        out.push_str(" RETURNING ");
        out.push_str(returning);
    }
    Some(out)
}

/// The one-row `INSERT` with each of `supplied` as the value of its column:
/// in place of what is written for it, or added at the end; `None` when it
/// does not have the shape [`assignments_of_insert`] reads.
pub(crate) fn with_insert_values(sql: &str, supplied: &[(String, String)]) -> Option<String> {
    let (head, returning) = match returning_split(sql) {
        Some((head, tail)) => (head, Some(tail)),
        None => (sql, None),
    };
    let columns_open = head.find('(')?;
    let columns_close = matching_paren(head, columns_open)?;
    let values_at = find_word(head, "VALUES", columns_close)?;
    let values_open = head[values_at..].find('(')? + values_at;
    let values_close = matching_paren(head, values_open)?;
    let mut columns: Vec<String> = column_items(&head[columns_open + 1..columns_close]).into_iter().map(str::to_string).collect();
    let mut values = split_values(&head[values_open + 1..values_close]);
    if columns.len() != values.len() {
        return None;
    }
    for (name, value) in supplied {
        match columns.iter().position(|c| c.trim_matches('"').eq_ignore_ascii_case(name)) {
            Some(at) => values[at] = value.clone(),
            None => {
                columns.push(quote_identifier(name));
                values.push(value.clone());
            }
        }
    }
    let mut out = String::with_capacity(sql.len() + 32 * supplied.len());
    out.push_str(&head[..=columns_open]);
    out.push_str(&columns.join(", "));
    out.push_str(&head[columns_close..=values_open]);
    out.push_str(&values.join(", "));
    out.push_str(&head[values_close..]);
    if let Some(returning) = returning {
        out.push_str(" RETURNING ");
        out.push_str(returning);
    }
    Some(out)
}

/// The `INSERT … VALUES` `sql`, which names its columns, with `OVERRIDING
/// SYSTEM VALUE`; `None` where it does not read so.
pub(crate) fn overriding_system_value(sql: &str) -> Option<String> {
    let columns_close = matching_paren(sql, sql.find('(')?)?;
    let values_at = find_word(sql, "VALUES", columns_close)?;
    Some(format!("{} OVERRIDING SYSTEM VALUE {}", sql[..values_at].trim_end(), &sql[values_at..]))
}

/// The names of a column list, each as written and trimmed. A comma in
/// quotes is part of a name (`"sel,ect"`): split at it, the name was two
/// columns the table does not have.
fn column_items(list: &str) -> Vec<&str> {
    crate::core::sql_scan::split_top_level(list, b',')
}

/// Index of the parenthesis closing the one at `open`, ignoring quoted text
/// of every kind — an escape string's `\'` or a dollar-quoted `)` included.
fn matching_paren(sql: &str, open: usize) -> Option<usize> {
    crate::core::sql_scan::matching_close(sql, open)
}

/// Rewrites `INSERT INTO t VALUES (…)` — no column list — into
/// `INSERT INTO t (a, b, …) VALUES (…)`, naming the table's visible columns in
/// declaration order. Returns `None` when the statement already has a column
/// list, or is not a `VALUES` insert.
///
/// SQL lets the list be omitted to mean "every column, in order"; every parser
/// downstream of here reads the list, and without this the first `(` after
/// the table name — the tuple itself — was taken for it, so the values were
/// looked up as column names and the statement failed as a schema mismatch.
///
/// Dropped columns keep their slot but are not columns, and a nullability
/// companion is the engine's, not the user's; neither is in the list. When
/// the tuple is shorter than the table, the list is cut to match: PostgreSQL
/// fills the trailing columns from their defaults, and naming only the leading
/// ones is how the single-row parser expresses exactly that.
pub fn supply_column_list(sql: &str, schema: &[SchemaField]) -> Option<String> {
    let trimmed = sql.trim_start();
    let upper = trimmed.to_ascii_uppercase();
    if !upper.starts_with("INSERT INTO") {
        return None;
    }
    let values_at = find_word(&upper, "VALUES", "INSERT INTO".len())?;
    // A `(` before `VALUES` is the column list, already supplied.
    if trimmed[..values_at].contains('(') {
        return None;
    }

    let tuple_open = trimmed[values_at..].find('(')? + values_at;
    let tuple_close = matching_paren(trimmed, tuple_open)?;
    let arity = split_values(&trimmed[tuple_open + 1..tuple_close]).len();

    let mut visible: Vec<&SchemaField> = schema
        .iter()
        .filter(|f| !f.is_deleted && !crate::core::rql::nullable::is_hidden(&f.name))
        .collect();
    visible.sort_by_key(|f| f.write_order);
    let columns: Vec<String> = visible
        .iter()
        .take(arity.max(1))
        .map(|f| quote_identifier(&f.name))
        .collect();

    Some(format!(
        "{}({}) {}",
        &trimmed[..values_at],
        columns.join(", "),
        &trimmed[values_at..]
    ))
}

/// The columns an `INSERT INTO t (a, b, …) …` names, unquoted as the row
/// builder reads them; `None` when it names none (`INSERT INTO t VALUES …`,
/// `INSERT INTO t SELECT …`) or is not an `INSERT`.
pub fn named_columns(sql: &str) -> Option<Vec<String>> {
    let trimmed = sql.trim_start();
    if !trimmed.get(.."INSERT INTO".len())?.eq_ignore_ascii_case("INSERT INTO") {
        return None;
    }
    let open = "INSERT INTO".len() + trimmed["INSERT INTO".len()..].find('(')?;
    // Only a table name stands between `INSERT INTO` and the list: a `(`
    // after VALUES, SELECT or DEFAULT is not one.
    let head = trimmed["INSERT INTO".len()..open].trim();
    if head.is_empty() || head.split_whitespace().count() != 1 {
        return None;
    }
    let close = matching_paren(trimmed, open)?;
    let list = &trimmed[open + 1..close];
    let first = list.trim_start().split(|c: char| c.is_whitespace() || c == '(').next().unwrap_or("");
    if ["SELECT", "WITH", "VALUES"].iter().any(|k| first.eq_ignore_ascii_case(k)) {
        return None;
    }
    Some(
        column_items(list)
            .into_iter()
            .map(|s| s.trim_matches('"').trim_matches('\'').to_string())
            .filter(|s| !s.is_empty())
            .collect(),
    )
}

/// The statement with each name in its column list spelled as the table
/// declares it, when one is not: `None` when every name already matches a
/// column exactly (the common case, no allocation past the scan) or the
/// statement has no list.
///
/// PostgreSQL folds an unquoted identifier to lowercase, so `INSERT INTO t
/// (ID, Name)` names `id` and `name`. Here every reader of the list matches
/// it exactly, so `ID` was 42703. A name with no exact match takes the one
/// live column equal to it ignoring ASCII case; with none, or with two
/// (`"A"` and `a` both declared), it is left as written, and the 42703 gate
/// reports it. More lenient than PostgreSQL (`"ID"` finds `id`), never
/// retargeted: an exact match always wins.
pub fn canonical_column_list(sql: &str, schema: &[SchemaField]) -> Option<String> {
    let lead = sql.len() - sql.trim_start().len();
    let trimmed = &sql[lead..];
    named_columns(trimmed)?;
    let open = "INSERT INTO".len() + trimmed["INSERT INTO".len()..].find('(')?;
    let close = matching_paren(trimmed, open)?;
    let live = || schema.iter().filter(|f| !f.is_deleted);
    let mut out = String::new();
    let mut from = 0usize;
    for name in column_items(&trimmed[open + 1..close]) {
        let span_start = name.as_ptr() as usize - trimmed.as_ptr() as usize;
        let bare = name.trim_matches('"').trim_matches('\'');
        if bare.is_empty() || live().any(|f| f.name == bare) {
            continue;
        }
        let mut folded = live().filter(|f| f.name.eq_ignore_ascii_case(bare));
        // The readers below trim the quotes and never unescape a doubled
        // one, so a name holding `"` is left for the gate.
        let (Some(only), None) = (folded.next(), folded.next()) else {
            continue;
        };
        if only.name.contains('"') {
            continue;
        }
        out.push_str(&trimmed[from..span_start]);
        out.push('"');
        out.push_str(&only.name);
        out.push('"');
        from = span_start + name.len();
    }
    if from == 0 {
        return None;
    }
    out.push_str(&trimmed[from..]);
    Some(format!("{}{}", &sql[..lead], out))
}

/// PostgreSQL's `INSERT has more expressions than target columns` (42601).
pub const MORE_EXPRESSIONS: &str = "INSERT has more expressions than target columns";
/// PostgreSQL's `INSERT has more target columns than expressions` (42601).
pub const MORE_TARGETS: &str = "INSERT has more target columns than expressions";
/// PostgreSQL's `VALUES lists must all be the same length` (42601).
pub const UNEQUAL_TUPLES: &str = "VALUES lists must all be the same length";

/// PostgreSQL's arity refusal for an `INSERT … VALUES`, or `None` when every
/// tuple fits its target columns.
///
/// Checked once per statement, before anything reads a default or splits
/// the tuples. Without it the row parser saw the counts differ and gave up
/// without a reason: a plain table answered `XX000 Cannot insert row due to
/// schema mismatch`, and a partitioned one reached its NOT NULL check first
/// and blamed the key column (`23502 null value in column "tenant_id"`), for
/// a statement whose only fault was one value too many, as a locale's
/// decimal comma (`204,60`) makes one value two.
///
/// PostgreSQL's order (`transformInsertStmt`): the tuples one by one, each
/// after the first held to the first one's length, then each against the
/// targets. With a column list the targets are its columns and a short
/// tuple is refused too; without one they are the `writable` columns the
/// tuple maps onto in order, and a short tuple leaves the rest to their
/// defaults.
///
/// Only `INSERT INTO name [(columns)] VALUES (…)[, (…)]…` is read. Any other
/// shape (`… SELECT`, `DEFAULT VALUES`, an alias) is `None`, left to the
/// paths that handle it.
pub fn values_arity_error(sql: &str, writable: usize) -> Option<&'static str> {
    let trimmed = sql.trim_start();
    if !trimmed.get(.."INSERT INTO".len())?.eq_ignore_ascii_case("INSERT INTO") {
        return None;
    }
    let values_at = find_word(trimmed, "VALUES", "INSERT INTO".len())?;
    let head = trimmed["INSERT INTO".len()..values_at].trim();
    let (targets, explicit) = match head.find('(') {
        None if head.split_whitespace().count() == 1 => (writable, false),
        None => return None,
        Some(open) => {
            let close = matching_paren(head, open)?;
            if head[..open].split_whitespace().count() != 1 || !head[close + 1..].trim().is_empty() {
                return None;
            }
            (named_columns(trimmed)?.len(), true)
        }
    };
    let mut rest = trimmed[values_at + "VALUES".len()..].trim_start();
    let mut first: Option<usize> = None;
    while rest.starts_with('(') {
        let close = matching_paren(rest, 0)?;
        let n = split_values(&rest[1..close]).len();
        if first.is_some_and(|f| f != n) {
            return Some(UNEQUAL_TUPLES);
        }
        first.get_or_insert(n);
        if n > targets {
            return Some(MORE_EXPRESSIONS);
        }
        if explicit && n < targets {
            return Some(MORE_TARGETS);
        }
        rest = rest[close + 1..].trim_start();
        match rest.strip_prefix(',') {
            Some(next) => rest = next.trim_start(),
            None => break,
        }
    }
    None
}

/// Position of `word` in `upper` at or after `from`, outside quotes and on a
/// word boundary, or `None`. The match ignores ASCII case, so `upper` may be
/// the statement as written.
fn find_word(upper: &str, word: &str, from: usize) -> Option<usize> {
    let bytes = upper.as_bytes();
    let is_word = |b: u8| b.is_ascii_alphanumeric() || b == b'_';
    let mut i = from;
    let mut in_string = false;
    let mut in_identifier = false;
    while i + word.len() <= bytes.len() {
        match bytes[i] {
            b'\'' if !in_identifier => in_string = !in_string,
            b'"' if !in_string => in_identifier = !in_identifier,
            // Compared as bytes: `upper[i..]` panics when `i` falls inside a
            // multi-byte character, which an unquoted identifier like `tëst`
            // puts outside every quote — it took the worker down mid-INSERT.
            //
            // Case-insensitive, so the original statement can be searched
            // without upper-casing a copy of it (`word` is upper case).
            _ if !in_string
                && !in_identifier
                && bytes
                    .get(i..i + word.len())
                    .is_some_and(|w| w.eq_ignore_ascii_case(word.as_bytes()))
                && (i == 0 || !is_word(bytes[i - 1]))
                && bytes.get(i + word.len()).map_or(true, |b| !is_word(*b)) =>
            {
                return Some(i);
            }
            _ => {}
        }
        i += 1;
    }
    None
}

/// The name as it can appear in a column list: bare when it is a plain
/// identifier, double-quoted otherwise.
fn quote_identifier(name: &str) -> String {
    let plain = name
        .chars()
        .enumerate()
        .all(|(i, c)| c == '_' || c.is_ascii_alphabetic() || (i > 0 && c.is_ascii_digit()));
    if plain && !name.is_empty() {
        name.to_string()
    } else {
        format!("\"{}\"", name.replace('"', "\"\""))
    }
}

/// Splits a VALUES list on commas at nesting depth zero; see
/// [`parse_csv_values`]. It tracked parentheses but not brackets, escape
/// strings or dollar quotes.
fn split_values(list: &str) -> Vec<String> {
    parse_csv_values(list).into_iter().map(str::to_string).collect()
}

/// Extracts the column list of a `RETURNING` clause, resolved against the schema.
///
/// `RETURNING` is how an ORM learns what a write actually stored — sea-orm's
/// `insert(...).exec()` reads the primary key back out of it and reports
/// `RecordNotInserted` when nothing comes back. Returns `None` when the
/// statement has no `RETURNING` clause, and an error when it names something
/// the table does not have.
/// Splits a statement at its `RETURNING` clause, if it has one, into the
/// statement proper and the column list.
///
/// The keyword is located outside string literals, so a value containing the
/// word "returning" is not mistaken for the clause.
/// Splits `INSERT INTO t (cols) SELECT …` into the text before the row source
/// and the query that supplies it.
///
/// `INSERT` has two row sources in SQL: a literal `VALUES` tuple list, and a
/// query. Only the first was implemented, and a statement using the second
/// reached the tuple parser, which reported "missing VALUES keyword" and
/// surfaced to the client as a schema mismatch — naming neither the real
/// problem nor the unsupported form.
///
/// Returning the two halves rather than executing anything keeps this a parse
/// concern: the caller runs the query and rebuilds the statement as a `VALUES`
/// list, so the ordinary insert path does the writing and there is no second
/// write path to keep in step.
///
/// `INSERT INTO t SELECT …` with no column list is split too, with the prefix
/// ending at the table name. That is told by the word right after the name,
/// not by where the first parenthesis is, so a parenthesis inside the query is
/// never mistaken for a column list. The caller's rewrite then names no
/// columns either, and the ordinary path supplies them from the schema as it
/// does for `INSERT INTO t VALUES (…)`.
///
/// `None` for an ordinary `VALUES` insert.
pub fn insert_select_source(sql: &str) -> Option<(&str, &str)> {
    const INSERT_INTO: &str = "INSERT INTO";
    let trimmed = sql.trim_start();
    // Byte comparisons throughout: slicing `&str` at a keyword's length panics
    // when that length falls inside a multi-byte character.
    if trimmed.len() < INSERT_INTO.len()
        || !trimmed.as_bytes()[..INSERT_INTO.len()].eq_ignore_ascii_case(INSERT_INTO.as_bytes())
    {
        return None;
    }

    // Matched as a whole word: a column list followed by a relation named
    // `selection` must not read as a query.
    let starts_word = |rest: &str, keyword: &str| {
        rest.len() >= keyword.len()
            && rest.as_bytes()[..keyword.len()].eq_ignore_ascii_case(keyword.as_bytes())
            && rest.as_bytes()
                .get(keyword.len())
                .map_or(true, |c| c.is_ascii_whitespace() || *c == b'(')
    };

    // The table name, which may be quoted or qualified, ends at whitespace or
    // at the column list's parenthesis. A query straight after it means there
    // is no column list.
    let bytes = trimmed.as_bytes();
    let mut at = INSERT_INTO.len();
    while bytes.get(at).is_some_and(|b| b.is_ascii_whitespace()) {
        at += 1;
    }
    while let Some(&b) = bytes.get(at) {
        if b == b'"' {
            at += 1;
            while bytes.get(at).is_some_and(|b| *b != b'"') {
                at += 1;
            }
            at += 1;
        } else if b.is_ascii_whitespace() || b == b'(' {
            break;
        } else {
            at += 1;
        }
    }
    let name_end = at.min(bytes.len());
    while bytes.get(at).is_some_and(|b| b.is_ascii_whitespace()) {
        at += 1;
    }
    if let Some(rest) = trimmed.get(at..) {
        if name_end > INSERT_INTO.len() && (starts_word(rest, "SELECT") || starts_word(rest, "WITH")) {
            return Some((&trimmed[..name_end], rest));
        }
        // `INSERT INTO t OVERRIDING … VALUE SELECT …`: the clause stays with
        // the prefix, where the tuple path reads it (`split_overriding`).
        let skip = overriding_len(rest);
        if name_end > INSERT_INTO.len() && skip > 0 {
            let query = &rest[skip..];
            if starts_word(query, "SELECT") || starts_word(query, "WITH") {
                return Some((&trimmed[..at + skip], query));
            }
        }
    }

    let open = trimmed.find('(')?;
    // A row-source keyword before the first parenthesis means there is no
    // column list, so that parenthesis is part of the query.
    let head_upper = trimmed[..open].to_ascii_uppercase();
    if head_upper
        .split_whitespace()
        .any(|word| word == "SELECT" || word == "WITH" || word == "VALUES")
    {
        return None;
    }

    let close = matching_paren(trimmed, open)?;
    let after_columns = close + 1;
    let offset = trimmed[after_columns..].find(|c: char| !c.is_whitespace())? + after_columns;
    let rest = &trimmed[offset..];
    let skip = overriding_len(rest);
    let (head_end, rest) = (if skip > 0 { offset + skip } else { after_columns }, &rest[skip..]);

    if !starts_word(rest, "SELECT") && !starts_word(rest, "WITH") {
        return None;
    }

    Some((&trimmed[..head_end], rest))
}

/// The length of a leading `OVERRIDING { SYSTEM | USER } VALUE` in `text`,
/// with the whitespace after it; 0 when it does not start with one.
fn overriding_len(text: &str) -> usize {
    let mut at = 0usize;
    for (i, options) in [&["OVERRIDING"][..], &["SYSTEM", "USER"][..], &["VALUE"][..]].into_iter().enumerate() {
        let rest = &text[at..];
        let start = rest.len() - rest.trim_start().len();
        if i == 0 && start != 0 {
            return 0;
        }
        let word_end = rest[start..].find(|c: char| c.is_whitespace()).map_or(rest.len(), |e| start + e);
        if !options.iter().any(|w| rest[start..word_end].eq_ignore_ascii_case(w)) {
            return 0;
        }
        at += word_end;
    }
    let rest = &text[at..];
    at + (rest.len() - rest.trim_start().len())
}

/// A byte that can sit inside an identifier, so `RETURNING` next to one is part
/// of a longer name rather than the clause. `_` counts — `last_returning` is a
/// plausible column name — and so does `"`, since a column actually named
/// `returning` arrives quoted.
fn is_ident_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || b == b'"'
}

pub fn returning_split(sql: &str) -> Option<(&str, &str)> {
    let bytes = sql.as_bytes();
    // No `RETURNING` anywhere, in any case, literals included, is none to
    // find: found by `memchr` for the statements, nearly all, that have none.
    if !memchr::memchr2_iter(b'r', b'R', bytes).any(|p| bytes.len() - p >= 9 && bytes[p..p + 9].eq_ignore_ascii_case(b"RETURNING")) {
        return None;
    }
    let mut i = 0usize;

    while i < bytes.len() {
        if bytes[i] == b'\'' {
            i += 1;
            while i < bytes.len() {
                if bytes[i] == b'\'' {
                    if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                        i += 2;
                        continue;
                    }
                    i += 1;
                    break;
                }
                i += 1;
            }
            continue;
        }

        const KW: usize = "RETURNING".len();
        // The first byte first: it rules out nearly every position, where
        // the nine-byte comparison ran at each one.
        if bytes[i] | 0x20 == b'r'
            && i + KW <= bytes.len()
            && bytes[i..i + KW].eq_ignore_ascii_case(b"RETURNING")
            && (i == 0 || !is_ident_byte(bytes[i - 1]))
            && (i + KW == bytes.len() || !is_ident_byte(bytes[i + KW]))
        {
            return Some((sql[..i].trim_end(), sql[i + KW..].trim()));
        }
        i += 1;
    }

    None
}

pub fn returning_columns(
    sql: &str,
    schema: &[SchemaField],
) -> Option<Result<Vec<SchemaField>, String>> {
    // Read from the items, so the two views cannot disagree: this one had a
    // keyword scan and a `*` of its own, and refused `RETURNING t.*` the items
    // had accepted.
    Some(returning_items(sql, schema)?.map(|items| {
        // The compatibility view: every item as a `SchemaField`. A computed
        // item gets a synthetic one — its alias, its static type, a
        // write_order above every real field's — which is exactly what the
        // describe paths need (a name and a type) and deliberately NOT
        // fetchable: the row-building path resolves items itself.
        let mut virtual_order = schema.iter().map(|f| f.write_order).max().unwrap_or(0) + 1;
        items
            .into_iter()
            .map(|item| match item {
                ReturningItem::Column(f) => f,
                ReturningItem::Computed { alias, db_type, .. } => {
                    let field = SchemaField::new(
                        alias,
                        db_type.clone(),
                        db_type.get_size(),
                        0,
                        virtual_order,
                        false,
                    );
                    virtual_order += 1;
                    field
                }
            })
            .collect()
    }))
}

/// One item of a `RETURNING` list.
#[derive(Debug, Clone)]
pub enum ReturningItem {
    /// A stored column, echoed from the affected row.
    Column(SchemaField),
    /// An expression over the affected row — `(next_reference_number - 1) AS
    /// allocated`, the shape a counter-allocating UPDATE returns its reserved
    /// value with. Evaluated against the row as the statement leaves it.
    Computed {
        expr: crate::core::rql::expr::Expr,
        alias: String,
        db_type: DbType,
    },
}

/// The `RETURNING` list as items, or `None` when the statement has no clause.
pub fn returning_items(
    sql: &str,
    schema: &[SchemaField],
) -> Option<Result<Vec<ReturningItem>, String>> {
    let (head, list) = returning_split(sql)?;
    let list = list.trim().trim_end_matches(';').trim();
    if list.is_empty() {
        return Some(Err(
            "RETURNING is present but no columns were listed".to_string()
        ));
    }
    // Every qualifier names the statement's relation (its alias alone when
    // it has one); `RETURNING nosuch.id` committed and answered. A join
    // write (`UPDATE … FROM`, `DELETE … USING`) checks its own, across its
    // relations.
    let mut star = false;
    let qualifiers = write_target_qualifiers(head);
    if let Some(allowed) = &qualifiers {
        let allowed: Vec<&str> = allowed.iter().map(String::as_str).collect();
        if let Some(q) = crate::core::sql_scan::unknown_qualifier(list, &allowed) {
            return Some(Err(crate::core::sql_scan::missing_from_entry(&q)));
        }
        star = crate::core::sql_scan::is_qualified_star(list, &allowed);
    }
    if list == "*" || star {
        return Some(Ok(every_column(schema).collect()));
    }
    Some(parse_items(list, schema, qualifiers.as_deref()))
}

/// The columns `*` gives, in their order.
fn every_column(schema: &[SchemaField]) -> impl Iterator<Item = ReturningItem> {
    let mut fields: Vec<SchemaField> = schema
        .iter()
        .filter(|f| !f.is_deleted && !crate::core::rql::nullable::is_hidden(&f.name))
        .cloned()
        .collect();
    fields.sort_by_key(|f| f.write_order);
    fields.into_iter().map(ReturningItem::Column)
}

/// The qualifiers the target of a one-relation `INSERT`, `UPDATE` or
/// `DELETE` is known by; `None` for one that joins other relations or that
/// this cannot read.
fn write_target_qualifiers(head: &str) -> Option<Vec<String>> {
    use crate::core::rql::join::find_keyword;
    let words: Vec<&str> = head.split_whitespace().collect();
    let first = words.first()?.to_ascii_uppercase();
    let (name, rest) = match first.as_str() {
        "INSERT" if words.get(1)?.eq_ignore_ascii_case("INTO") => (*words.get(2)?, &words[3..]),
        "UPDATE" if find_keyword(head, "FROM", 0).is_none() => (*words.get(1)?, &words[2..]),
        "DELETE" if words.get(1)?.eq_ignore_ascii_case("FROM") && find_keyword(head, "USING", 0).is_none() => {
            (*words.get(2)?, &words[3..])
        }
        _ => return None,
    };
    let name = name.split('(').next()?;
    let alias = match rest {
        [kw, a, ..] if kw.eq_ignore_ascii_case("AS") => Some(a.split('(').next()?),
        [a, ..] if !["SET", "WHERE", "VALUES", "SELECT", "DEFAULT", "ON", "OVERRIDING"]
            .iter()
            .any(|k| a.eq_ignore_ascii_case(k))
            && !a.starts_with('(') =>
        {
            Some(*a)
        }
        _ => None,
    };
    Some(crate::core::sql_scan::relation_qualifiers(name, alias))
}

/// `of` is what the one relation written is known by; `None` for a write that
/// joins others.
fn parse_items(list: &str, schema: &[SchemaField], of: Option<&[String]>) -> Result<Vec<ReturningItem>, String> {
    let mut out = Vec::new();
    // Top-level commas only: `(a - 1) AS x, COALESCE(b, 0)` holds commas of
    // its own.
    for item in crate::core::rql::join::split_top_level_commas(list) {
        let item = item.trim();
        // `RETURNING t.*, id + 1`.
        if item.ends_with('*')
            && let Some(of) = of
            && (item == "*" || crate::core::sql_scan::is_qualified_star(item, &of.iter().map(String::as_str).collect::<Vec<_>>()))
        {
            out.extend(every_column(schema));
            continue;
        }
        let (expr_text, alias) = crate::core::rql::lexer_query::split_alias(item);
        let expr_text = expr_text.trim();

        // A single bare name — possibly qualified or quoted, but holding no
        // operator — is a stored column. With an alias it becomes a computed
        // echo of itself, so the wire layer names it the way the client asked.
        let is_single_name = !expr_text.contains(|c: char| {
            c.is_whitespace() || matches!(c, '(' | ')' | '+' | '-' | '*' | '/' | '|' | ':' | ',')
        });
        if is_single_name {
            let name = crate::core::rql::lexer_query::column_name(expr_text);
            if let Some(f) = schema.iter().find(|f| {
                f.name.eq_ignore_ascii_case(name)
                    && !f.is_deleted
                    && !crate::core::rql::nullable::is_hidden(&f.name)
            }) {
                match alias {
                    Some(alias) => out.push(ReturningItem::Computed {
                        expr: crate::core::rql::expr::Expr::Column(f.clone()),
                        db_type: f.db_type.clone(),
                        alias,
                    }),
                    None => out.push(ReturningItem::Column(f.clone())),
                }
                continue;
            }
        }

        // Anything else is an expression over the affected row: a value, or
        // a comparison read as the boolean it is (`k > 5`, `v IS NULL`),
        // which the expression grammar alone refused ("RETURNING column 'k >
        // 5' not found in schema").
        let parsed = match crate::core::rql::expr::parse(expr_text, schema) {
            Ok(expr) => Ok(expr),
            Err(e) => crate::core::rql::join::comparison_value(expr_text, schema).ok().flatten().ok_or(e),
        };
        match parsed {
            Ok(expr) => {
                // The expression path must not become a way to address what
                // the column path refuses: a `__null_` companion is engine
                // bookkeeping, not data.
                if crate::core::rql::expr::columns_of(&expr)
                    .iter()
                    .any(|f| crate::core::rql::nullable::is_hidden(&f.name))
                {
                    return Err(format!("RETURNING column '{}' not found in schema", item));
                }
                let db_type = crate::core::rql::expr::static_type(&expr);
                out.push(ReturningItem::Computed {
                    expr,
                    db_type,
                    alias: alias.unwrap_or_else(|| unaliased_name(expr_text)),
                });
            }
            Err(_) => {
                return Err(format!("RETURNING column '{}' not found in schema", item));
            }
        }
    }
    Ok(out)
}

/// The name of a computed item written without one: PostgreSQL's, which the
/// other front ends do not give.
fn unaliased_name(expr_text: &str) -> String {
    if crate::core::statement_clock::front_end() {
        return "?column?".to_string();
    }
    let name = crate::core::rql::join::pg_column_name(expr_text);
    // A call this engine wrote for the item.
    if name.starts_with("__") { "?column?".to_string() } else { name }
}

/// Splits a `VALUES` tuple's contents into its values, each trimmed and
/// borrowed from `s`.
///
/// Quotes are kept: they are what distinguishes the keyword `NULL` from the
/// four-character string `'NULL'`, and each type's encoder strips them itself.
/// A trailing empty value is dropped (`1, ` is one value) while an empty one
/// between commas is kept, as it always was.
///
/// A comma separates values only at nesting depth zero — outside every string
/// (standard, escape, dollar-quoted), quoted identifier, `(…)` and `[…]`. It
/// used to track quotes alone, so `ARRAY[1,2]` was two values: three columns
/// given `(ARRAY[1,2], 3)` stored `ARRAY[1` and `2]` and reported success.
pub(crate) fn parse_csv_values(s: &str) -> Vec<&str> {
    crate::core::sql_scan::split_top_level(s, b',')
}

/// Pads or truncates a column value to the width its slot expects.
///
/// `STRING` is variable-width and is left alone; every other type occupies a
/// fixed slot, and `RowPointer::write_row` copies into it with
/// `copy_from_slice`, which panics on a length mismatch. Producing a
/// zero-filled value of the right width turns what would be a crashed worker
/// into a stored default.
fn fit_to_width(data: MemoryBlock, db_type: &DbType, width: usize, col_name: &str) -> MemoryBlock {
    if crate::core::value_codec::fits_slot(db_type, width as u32, data.into_slice()) {
        return data;
    }

    // An *empty* block is NULL, which is the designed representation: the slot
    // is zero-filled and the column's `__null_` companion carries the fact. It
    // is normal for every nullable column and needs no warning — it filled the
    // log on each insert that left one unset. A non-empty value of the wrong
    // width is a different matter and still worth reporting.
    if !data.into_slice().is_empty() {
        warn!(
            "Column {:?} of type {:?} produced {} bytes for a {}-byte slot; storing a zero value",
            col_name,
            db_type,
            data.into_slice().len(),
            width
        );
    }

    let mut mb = MEMORY_POOL.acquire(width);
    let slot = mb.into_slice_mut();
    slot.fill(0);
    let src = data.into_slice();
    let n = src.len().min(width);
    slot[..n].copy_from_slice(&src[..n]);
    mb
}

pub fn insert_row_from_query_purpose(
    qp: &QueryPurpose,
    schema: &[SchemaField],
) -> Option<RowWrite> {
    // No defaults, so no `nextval` can be reached and no database's sequence
    // is consulted: the id is never read.
    insert_row_with_defaults(qp, schema, &[], &[], 0)
}

/// As `insert_row_from_query_purpose`, but filling omitted columns from their
/// `DEFAULT` expressions.
/// The scale a column declared, or `None` when it declared none.
///
/// `None` rather than the default so the ordinary encode path is untouched:
/// a column with no modifier is written exactly as it was before this existed.
fn declared_scale(
    column: &str,
    modifiers: &[crate::core::rql::type_modifier::TypeModifier],
) -> Option<u32> {
    modifiers
        .iter()
        .find(|m| m.column.eq_ignore_ascii_case(column) && !m.is_deleted)
        .map(|m| m.scale as u32)
}

/// `database` is the id of the database the row is written into
/// ([`crate::core::database::Database::id`]): a `SERIAL` default draws from that
/// database's sequence, and from no other's.
/// The stored bytes of `value`, one `VALUES` item, for `schema_field`: what an
/// `INSERT` writes into the field's slot, a constant expression evaluated
/// (`CAST(-6 AS BIGINT)`, `2147483647 + 1`), a literal read at the column's
/// type and declared scale (`'x'::text`, `-7::bigint`), and fitted to its
/// width. `None` when the value is refused; the reason is left for
/// [`take_refusal`]. The one encoder: an `INSERT` routes a partitioned row by
/// these bytes, and a foreign key's probe of a partitioned parent routes a
/// value by them too (phase 3 P4).
pub(crate) fn encode_column_value(
    value: &str,
    schema_field: &SchemaField,
    modifiers: &[crate::core::rql::type_modifier::TypeModifier],
) -> Option<MemoryBlock> {
    // A function call in VALUES is evaluated, or refused. It must not
    // reach `value_to_mb`, which cannot parse it and yields an empty
    // block: `INSERT … VALUES (gen_random_uuid())` stored a zero UUID
    // and reported success.
    let value_owned;
    // An unquoted number for a text column is its value's text, as
    // PostgreSQL's assignment renders it (`numeric_constant_text`), and is
    // taken before the expression test: `100e-2` looks like arithmetic to it,
    // and evaluated it lost the scale its digits give it ('1', not '1.00').
    //
    // Asked only of a text column, and never of a quoted string, which is no
    // unquoted number: it was asked of every value of every column, and reads
    // each one digit by digit to say so.
    let rendered_constant;
    let value: &str = match schema_field.db_type {
        DbType::STRING | DbType::CHAR if !value.trim_start().starts_with('\'') => {
            match crate::core::value_codec::written_constant_text(value) {
                Some(text) => {
                    rendered_constant = crate::core::value_codec::quote_sql(&text);
                    &rendered_constant
                }
                None => value,
            }
        }
        // `'10.0.0.1'::inet` is stored as its cast to text is: `10.0.0.1/32`.
        DbType::STRING | DbType::CHAR => match crate::core::value_codec::address_constant_text(value) {
            Some(text) => {
                rendered_constant = crate::core::value_codec::quote_sql(&text);
                &rendered_constant
            }
            None => value,
        },
        _ => value,
    };
    // Arithmetic counts as well as a call: `VALUES (2147483647 + 1)` has
    // neither parentheses nor a cast, and was handed to the column's
    // literal reader whole, which refused it as unreadable text.
    let value = if !plain_literal(value)
        && (crate::core::rql::expr::needs_evaluation(value)
            || crate::core::rql::lexer_query::looks_like_row_expression(value))
    {
        // There is no row yet, so only a constant-foldable expression
        // has meaning here — a nullary function or a literal. Its
        // failure is the statement's answer, carried to the client as
        // the refusal: `integer out of range` is 22003, not a schema
        // mismatch.
        let refuse = |e: String| {
            error!("INSERT parse failed: {}", e);
            REFUSAL.with(|r| *r.borrow_mut() = Some(e));
        };
        let expr = crate::core::rql::expr::parse(value, &[]).map_err(refuse).ok()?;
        // `(true)`, `(a > b)`: no number takes a boolean, which was counted
        // as 1. (A MySQL client's is.)
        if is_number(&schema_field.db_type)
            && crate::core::rql::expr::static_type(&expr) == DbType::BOOL
            && !crate::core::statement_clock::front_end()
        {
            refuse(of_type(schema_field, "boolean"));
            return None;
        }
        let empty = crate::core::row::row::Row {
            position: 0,
            length: 0,
            columns: smallvec::SmallVec::new(),
        };
        // An integer column takes the value at its own width here, as
        // an assignment does, so one it cannot hold is refused instead
        // of keeping its low bytes. A decimal stays at the engine scale:
        // it is rendered as text below and read at the column's scale
        // by the literal reader.
        //
        // A NUMERIC column takes the value computed for it, exactly and at
        // its own scale (`expr::eval_into`): at the engine's nine places,
        // `VALUES (1 / 3.0)` into a NUMERIC(20,12) stored 0.333333333000. A
        // `jsonb` one is checked as an assignment is (`'a' || 'b'` is text).
        let scale = declared_scale(&schema_field.name, modifiers);
        // A text column takes the value's text, as an assignment renders it
        // (`expr::from_engine_scale`): a `timestamptz` with `+00`, a
        // `timestamp` without (`expr::yields_timestamp`), a number as its
        // digits.
        let evaluated = match schema_field.db_type {
            DbType::DECIMAL | DbType::JSONB | DbType::STRING | DbType::CHAR => {
                let mut target = schema_field.clone();
                target.scale = scale;
                crate::core::rql::expr::eval_into(&expr, &empty, &[], &target)
            }
            DbType::F64 | DbType::F32 => crate::core::rql::expr::computed_as_float(&expr, &empty, &[])
                .and_then(|v| v.map_or_else(|| crate::core::rql::expr::eval(&expr, &empty, &[]), Ok)),
            // A timestamp of the other kind, as its assignment cast makes it.
            _ => crate::core::rql::expr::eval(&expr, &empty, &[])
                .and_then(|v| crate::core::rql::zoned::assigned(v, &expr, &schema_field.literal_type()))
                .and_then(|v| crate::core::rql::expr::to_integer_column(v, &schema_field.db_type)),
        }
        .map_err(refuse)
        .ok()?;
        value_owned = match evaluated {
            crate::core::rql::expr::Value::Null => "NULL".to_string(),
            crate::core::rql::expr::Value::Data { bytes, db_type: DbType::DECIMAL }
                if schema_field.db_type == DbType::DECIMAL =>
            {
                // At the column's scale now, which the engine-scale renderer
                // would read a power of ten wrong; a cell carrying its own
                // scale (a column that keeps it) at that scale.
                match crate::core::value_codec::split_decimal_cell(&bytes) {
                    Some((m, own)) => crate::core::value_codec::format_decimal_scaled(
                        m,
                        own.or(scale).unwrap_or(crate::core::value_codec::DECIMAL_SCALE),
                    ),
                    // Past 38 digits: its text, every digit (`wide_numeric`).
                    None => match crate::core::rql::wide_numeric::WideNum::from_wide_cell(&bytes) {
                        Some(w) => w.to_text(),
                        None => {
                            REFUSAL.with(|r| *r.borrow_mut() = Some("a numeric could not be read".to_string()));
                            return None;
                        }
                    },
                }
            }
            // A `real` (`CAST('0.1' AS real)`) bound for a `double
            // precision` column: the real widened, written as the double it
            // then is, which the column reads back exactly.
            crate::core::rql::expr::Value::Data { bytes, db_type: DbType::F32 }
                if schema_field.db_type == DbType::F64 =>
            {
                match <[u8; 4]>::try_from(bytes.as_slice()) {
                    Ok(b) => crate::core::value_codec::widened_real_text(f32::from_le_bytes(b)),
                    Err(_) => "NULL".to_string(),
                }
            }
            crate::core::rql::expr::Value::Data { bytes, db_type } => {
                crate::core::rql::subquery::value_to_literal(&db_type, &bytes)
                    .unwrap_or_else(|| "NULL".to_string())
            }
        };
        &value_owned
    } else {
        value
    };

    let in_fields = crate::core::rql::type_modifier::in_declared_fields(value, schema_field);
    let value = in_fields.as_ref();
    let encoded = value_to_mb_scaled(
        value,
        // A `timestamp` column's literal keeps its wall-clock time.
        &literal_type_for(value, schema_field),
        declared_scale(&schema_field.name, modifiers),
        crate::core::rql::type_modifier::precision_of(&schema_field.name, modifiers),
        crate::core::value_codec::keeps_own_scale(schema_field),
    )
    .or_else(|| {
        // A reason already given — an overflow — is the real one.
        if REFUSAL.with(|r| r.borrow().is_none()) {
            note_refusal(schema_field, value);
        }
        None
    })?;
    Some(fit_to_width(
        held_to_text_length(encoded, schema_field)?,
        &schema_field.db_type,
        schema_field.size as usize,
        &schema_field.name,
    ))
}

/// `data`, a text value for `field`, held to the field's declared length
/// (`type_modifier::TextTypmod::assign`): a `character(n)` value without its
/// trailing spaces, a `character varying(n)` one cut of excess spaces.
/// `None`, the reason left for [`take_refusal`], when it is too long (22001).
/// Before any key is computed from the row, so `'b '` and `'b'` in a
/// `character(3)` key are one key to the uniqueness check, the conflict
/// arbiter and the multi-row check alike.
fn held_to_text_length(data: MemoryBlock, field: &SchemaField) -> Option<MemoryBlock> {
    match crate::core::rql::type_modifier::assign_bytes(field, data.into_slice()) {
        Ok(None) => Some(data),
        Ok(Some(bytes)) => {
            let mut mb = MEMORY_POOL.acquire(bytes.len());
            mb.into_slice_mut().copy_from_slice(&bytes);
            Some(mb)
        }
        Err(reason) => {
            REFUSAL.with(|r| *r.borrow_mut() = Some(reason));
            None
        }
    }
}

pub fn insert_row_with_defaults(
    qp: &QueryPurpose,
    schema: &[SchemaField],
    defaults: &[crate::core::rql::column_default::ColumnDefault],
    modifiers: &[crate::core::rql::type_modifier::TypeModifier],
    database: u64,
) -> Option<RowWrite> {
    match qp {
        QueryPurpose::InsertRow(sql) => insert_row_text(sql.query.as_str(), schema, defaults, modifiers, database),
        _ => {
            REFUSAL.with(|r| *r.borrow_mut() = None);
            None
        }
    }
}

/// [`insert_row_with_defaults`] over a one-row `INSERT INTO t (…) VALUES (…)`
/// as text: the row as the statement would write it, for a caller that
/// already holds the statement's text and has no other use for its parse
/// (`executor::fill_row_directly`).
pub(crate) fn insert_row_text(
    sql: &str,
    schema: &[SchemaField],
    defaults: &[crate::core::rql::column_default::ColumnDefault],
    modifiers: &[crate::core::rql::type_modifier::TypeModifier],
    database: u64,
) -> Option<RowWrite> {
    REFUSAL.with(|r| *r.borrow_mut() = None);
    {
        // Trim leading whitespace and newlines
        let sql_trimmed =
            sql.trim_start_matches(|c: char| c.is_whitespace() || c == '\n' || c == '\r');
        // No upper-cased copy of the statement: it was made only to find two
        // keywords, and a wide INSERT is mostly value text. Both are matched
        // case-insensitively in place instead.
        if !sql_trimmed
            .as_bytes()
            .get(.."INSERT INTO".len())
            .is_some_and(|head| head.eq_ignore_ascii_case(b"INSERT INTO"))
        {
            error!(
                "INSERT parse failed: query does not start with INSERT INTO. prefix={:?}",
                sql_trimmed.chars().take(80).collect::<String>()
            );
            return None;
        }
        let sql = sql_trimmed;

        // --- Helper to extract parenthesis block robustly ---
        /// The first `open`…`close` group at or after `start`, ignoring
        /// delimiters inside quoted strings.
        ///
        /// The quote tracking is not a refinement: without it,
        /// `VALUES (1, 'a)b')` closed at the `)` *inside* the string, so the
        /// row was stored as `'a` — a silently truncated value from a
        /// well-formed statement, with no error anywhere.
        ///
        /// `start` is a byte offset and the walk is over bytes. It used to be
        /// `char_indices().skip(start)`, which skips `start` *characters*: every
        /// multi-byte character before the parenthesis — a table called
        /// `"tëst"`, a column called `"日本"` — moved the walk past it, so the
        /// tuple was taken for the column list or never found at all. The
        /// delimiters are ASCII, and a byte of a multi-byte UTF-8 character is
        /// never ASCII, so a byte walk cannot match inside one.
        fn extract_paren_block(
            s: &str,
            open: u8,
            close: u8,
            start: usize,
        ) -> Option<(usize, usize)> {
            let bytes = s.as_bytes();
            let mut depth = 0;
            let mut begin = None;
            let mut i = start;
            while i < bytes.len() {
                // Every kind of quoted run is stepped over whole, an escape
                // string's `\'` and a dollar-quoted body included.
                if let Some(end) = crate::core::sql_scan::skip_quoted(bytes, i) {
                    i = end;
                    continue;
                }
                let c = bytes[i];
                if c == open {
                    if depth == 0 {
                        begin = Some(i);
                    }
                    depth += 1;
                } else if c == close {
                    depth -= 1;
                    if depth == 0 {
                        return begin.map(|b| (b, i));
                    }
                }
                i += 1;
            }
            None
        }

        // Find columns block after "INSERT INTO table_name"; the statement
        // was just checked to start with it.
        let insert_kw = 0usize;
        // Skip table name: find first '(' after "INSERT INTO"
        let table_paren_start = match sql[insert_kw..].find('(') {
            Some(v) => v + insert_kw,
            None => {
                error!(
                    "INSERT parse failed: missing column list parentheses after INSERT INTO. prefix={:?}",
                    sql_trimmed.chars().take(200).collect::<String>()
                );
                return None;
            }
        };
        let (col_start, col_end) = match extract_paren_block(sql, b'(', b')', table_paren_start) {
            Some(v) => v,
            None => {
                error!(
                    "INSERT parse failed: could not extract column list parentheses block. prefix={:?}",
                    sql_trimmed.chars().take(200).collect::<String>()
                );
                return None;
            }
        };
        let columns_str = &sql[col_start + 1..col_end];

        // Find the VALUES keyword — after the column list, and as a word.
        // Searched from the start and as a bare substring, it matched inside
        // a table name: the shadow table for a JSON key called `values_json`
        // is named `…_values_json_…`, so the column list was taken for the
        // tuple and every column name was parsed as a value.
        // `find_word` matches case-insensitively, so the offset is already the
        // keyword's offset in `sql` — it used to be found a second time by
        // lower-casing the whole tail of the statement.
        let values_kw_real = match find_word(sql, "VALUES", col_end) {
            Some(v) => v,
            None => {
                error!(
                    "INSERT parse failed: missing VALUES keyword. prefix={:?}",
                    sql_trimmed.chars().take(200).collect::<String>()
                );
                return None;
            }
        };
        let values_paren_start = match sql[values_kw_real..].find('(') {
            Some(v) => v + values_kw_real,
            None => {
                error!(
                    "INSERT parse failed: missing VALUES(...) parentheses. prefix={:?}",
                    sql_trimmed.chars().take(220).collect::<String>()
                );
                return None;
            }
        };
        let (val_start, val_end) = match extract_paren_block(sql, b'(', b')', values_paren_start) {
            Some(v) => v,
            None => {
                error!(
                    "INSERT parse failed: could not extract VALUES parentheses block. prefix={:?}",
                    sql_trimmed.chars().take(220).collect::<String>()
                );
                return None;
            }
        };
        let values_str = &sql[val_start + 1..val_end];

        let columns: SmallVec<[&str; 32]> = column_items(columns_str)
            .into_iter()
            .filter(|s| !s.is_empty())
            .map(|s| s.trim_matches('"').trim_matches('\''))
            .collect();

        // Parse values using the CSV parser that strips quotes
        let values = parse_csv_values(values_str);

        if columns.len() != values.len() {
            error!(
                "INSERT parse failed: columns/values count mismatch (columns={}, values={}). values_str_len={} columns_str_len={} sql_prefix={:?}",
                columns.len(),
                values.len(),
                values_str.len(),
                columns_str.len(),
                &sql_trimmed.chars().take(200).collect::<String>()
            );
            return None;
        }

        insert_row_parts(&columns, &values, &[], schema, defaults, modifiers, database)
    }
}

/// What `field`'s default gives the row being built, `None` for NULL and for
/// a column without one: evaluated on the first ask and remembered in
/// `given`, since the column and its nullability companion both read it and a
/// sequence, or a volatile function, must not be asked twice.
///
/// `None` as a whole refuses the row, the reason in [`REFUSAL`]: a default
/// that fails fails the statement, as in PostgreSQL. It used to be taken for
/// "no value", and the column held its type's zero.
fn default_of(
    field: &SchemaField,
    schema: &[SchemaField],
    defaults: &[crate::core::rql::column_default::ColumnDefault],
    database: u64,
    given: &mut SmallVec<[(u64, Option<String>); 4]>,
) -> Option<Option<String>> {
    use crate::core::rql::column_default;
    if let Some((_, value)) = given.iter().find(|(write_order, _)| *write_order == field.write_order) {
        return Some(value.clone());
    }
    let refuse = |reason: String| REFUSAL.with(|r| *r.borrow_mut() = Some(reason));
    let mut value = None;
    if let Some(default) = column_default::declared_for(&field.name, defaults) {
        match column_default::value_for_row(default, &field.db_type, database) {
            Ok(literal) if literal != "NULL" => value = Some(literal),
            // NULL for a column that cannot hold it (it has no companion);
            // `DEFAULT NULL` as written is the statement's own check.
            Ok(_) => {
                if crate::core::rql::nullable::flag_field(&field.name, schema).is_none()
                    && !default.expression.trim().eq_ignore_ascii_case("NULL")
                {
                    refuse(format!("null value in column \"{}\" violates not-null constraint", field.name));
                    return None;
                }
            }
            Err(e) => {
                refuse(e);
                return None;
            }
        }
    }
    given.push((field.write_order, value.clone()));
    Some(value)
}

/// The row a one-row `INSERT` writes, from its column names (unquoted, as
/// [`insert_row_text`] reads them off the column list) and its values (as
/// [`parse_csv_values`] splits the tuple). Every column of the schema is
/// written: the named ones encoded, the rest NULL, defaulted or zero, and
/// the nullability companions set.
///
/// `raw`, where it holds bytes for a column (index as `columns`), is that
/// column's value already stored as its field stores it: taken as it is,
/// held to the field's text length and width as an encoded value is, and
/// never NULL (its `values` entry is not read but for the NULL flag, which it
/// must leave clear). Empty, or `None` at a column, reads `values`.
pub(crate) fn insert_row_parts(
    columns: &[&str],
    values: &[&str],
    raw: &[Option<&[u8]>],
    schema: &[SchemaField],
    defaults: &[crate::core::rql::column_default::ColumnDefault],
    modifiers: &[crate::core::rql::type_modifier::TypeModifier],
    database: u64,
) -> Option<RowWrite> {
    REFUSAL.with(|r| *r.borrow_mut() = None);
    let mut columns_writing_data = SmallVec::<[ColumnWritePayload; 32]>::new();
    // What the row's defaults came to, each evaluated once.
    let mut given = SmallVec::<[(u64, Option<String>); 4]>::new();

    for (index, (col_name, value)) in columns.iter().zip(values.iter()).enumerate() {
        // Find schema field
        // A dropped column keeps its slot in the row layout, so without the
        // tombstone check an `INSERT` naming it was accepted and the value
        // written into the dead slot — reported as success, readable by
        // nothing. PostgreSQL rejects the statement, and so does this.
        let Some(schema_field) = schema.iter().find(|f| f.name == *col_name && !f.is_deleted)
        else {
            error!(
                "INSERT parse failed: column {:?} not found in schema (schema_fields={:?})",
                col_name,
                schema.iter().map(|f| f.name.as_str()).collect::<Vec<_>>()
            );
            return None;
        };
        // Convert value to MemoryBlock based on the database type.
        //
        // The row writer copies each column into a fixed-width slot, so a
        // block of the wrong width panics rather than failing the
        // statement. Any short block is therefore padded to the declared
        // width here — which is what a NULL or an unparsable literal
        // produces until real nullability lands.
        // `VALUES (…, DEFAULT, …)` means the same as leaving the column
        // out, so it is resolved through the same expression.
        if let Some(Some(bytes)) = raw.get(index) {
            let mut block = MEMORY_POOL.acquire(bytes.len());
            block.into_slice_mut().copy_from_slice(bytes);
            let data = fit_to_width(
                held_to_text_length(block, schema_field)?,
                &schema_field.db_type,
                schema_field.size as usize,
                &schema_field.name,
            );
            columns_writing_data.push(ColumnWritePayload {
                data,
                write_order: schema_field.write_order as u32,
                column_type: schema_field.db_type.physical(),
                size: schema_field.size as u32,
            });
            continue;
        }
        if let Some(refusal) = bare_name_refusal(value) {
            REFUSAL.with(|r| *r.borrow_mut() = Some(refusal));
            return None;
        }
        let default_owned;
        let value: &str = if value.trim().eq_ignore_ascii_case("DEFAULT") {
            default_owned = default_of(schema_field, schema, defaults, database, &mut given)?
                .unwrap_or_else(|| "NULL".to_string());
            &default_owned
        } else {
            value
        };

        let data = encode_column_value(value, schema_field, modifiers)?;

        let payload = ColumnWritePayload {
            data,
            write_order: schema_field.write_order as u32,
            column_type: schema_field.db_type.physical(),
            size: schema_field.size as u32,
        };
        columns_writing_data.push(payload);
    }

    // Every column of the row has to be written, not just the ones the
    // statement named: the row is a fixed-width record, so a missing column
    // would shift every column after it. A column left out of an `INSERT`
    // is `NULL` if it can be, and its type's zero value otherwise.
    //
    // The nullability companions are filled in here too — they are never
    // named by the statement.
    use crate::core::rql::nullable;

    // A *dropped* column is filled too, and that is not an oversight: it
    // keeps its slot in the row layout — reclaiming the bytes would move
    // every column after it — so a row written without it is short and
    // every later column reads at the wrong offset. Skipping tombstones
    // here meant every `INSERT` after an `ALTER TABLE … DROP COLUMN`
    // produced a malformed row while reporting success: `count(*)` saw
    // them, the projection returned the wrong values or dropped the row.
    for field in schema.iter() {
        if columns_writing_data
            .iter()
            .any(|c| c.write_order as u64 == field.write_order)
        {
            continue;
        }

        let data = if field.is_deleted {
            // Nothing reads it, so the slot only has to be the right width.
            if field.db_type.is_variable_width() {
                MemoryBlock::default()
            } else {
                let mut mb = MEMORY_POOL.acquire(field.size as usize);
                mb.into_slice_mut().fill(0);
                mb
            }
        } else if nullable::is_flag(&field.name) {
            // Set when the column it tracks was not supplied and has no
            // default, or was supplied as NULL. A default is NULL when its
            // value is (`DEFAULT NULLIF(1, 1)`, a function that returned
            // none), not only when it is written so: such a column held its
            // type's zero, said to be a value.
            let tracked = &field.name[nullable::NULL_FLAG_PREFIX.len()..];
            let mut defaulted_to_null = || {
                match schema.iter().find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(tracked)) {
                    Some(tracked) => default_of(tracked, schema, defaults, database, &mut given).map(|value| value.is_none()),
                    None => Some(true),
                }
            };
            let is_null = match columns.iter().position(|c| c.eq_ignore_ascii_case(tracked)) {
                None => defaulted_to_null()?,
                // `DEFAULT` is what leaving the column out is: NULL when
                // the column has no default. Read as a value, the flag
                // said not-NULL and the slot held its empty or zero
                // filler: `''`, `0`, the epoch, reported as stored.
                Some(i) if values[i].trim().eq_ignore_ascii_case("DEFAULT") => defaulted_to_null()?,
                Some(i) => written_null(&values[i]),
            };
            let bytes = nullable::flag_bytes(is_null);
            let mut mb = MEMORY_POOL.acquire(bytes.len());
            mb.into_slice_mut().copy_from_slice(&bytes);
            mb
        } else if let Some(data) =
            match default_of(field, schema, defaults, database, &mut given)? {
                None => None,
                // A default the column cannot hold refuses the row, as the
                // same value written in VALUES does. It fell through to the
                // filler below: `INT DEFAULT 1.5` stored 0, reported as an
                // insert.
                Some(literal) => match value_to_mb_scaled(
                    &crate::core::rql::type_modifier::in_declared_fields(&literal, field),
                    &literal_type_for(&literal, field),
                    declared_scale(&field.name, modifiers),
                    crate::core::rql::type_modifier::precision_of(&field.name, modifiers),
                    crate::core::value_codec::keeps_own_scale(field),
                ) {
                    Some(data) => Some(data),
                    None => {
                        if REFUSAL.with(|r| r.borrow().is_none()) {
                            note_refusal(field, &literal);
                        }
                        return None;
                    }
                },
            }
        {
            // The column was omitted but has a default, evaluated now — so
            // `DEFAULT CURRENT_TIMESTAMP` is the time of this insert rather
            // than of the declaration. Held to the column's length as a
            // written value is.
            fit_to_width(held_to_text_length(data, field)?, &field.db_type, field.size as usize, &field.name)
        } else if field.db_type.is_variable_width() {
            // Variable-width: an unsupplied string is simply empty.
            MemoryBlock::default()
        } else {
            // Fixed-width: the slot has to be filled, so it holds the
            // type's zero. This is expected rather than a fault, so it does
            // not go through `fit_to_width`'s warning path.
            let mut mb = MEMORY_POOL.acquire(field.size as usize);
            mb.into_slice_mut().fill(0);
            mb
        };

        columns_writing_data.push(ColumnWritePayload {
            data,
            write_order: field.write_order as u32,
            column_type: field.db_type.physical(),
            size: field.size,
        });
    }

    // Sort by write_order before creating the RowWrite
    columns_writing_data.sort_by_key(|col| col.write_order);
    Some(RowWrite {
        columns_writing_data,
    })
}

#[cfg(test)]
mod tests {
    mod insert_select {
        use super::super::insert_select_source;

        #[test]
        fn finds_the_query_that_supplies_the_rows() {
            // The shape sea-orm emits for a data backfill, newlines included.
            let sql = "INSERT INTO context_case_model (context_id, case_model_id)\n\
                       SELECT c.id, c.case_model_id\n\
                       FROM context c\n\
                       WHERE c.case_model_id IS NOT NULL";
            let (prefix, select) =
                insert_select_source(sql).expect("should detect INSERT … SELECT");
            assert!(prefix.trim_end().ends_with(')'), "got {:?}", prefix);
            assert!(select.starts_with("SELECT c.id"), "got {:?}", select);
            assert!(select.contains("IS NOT NULL"));
        }

        #[test]
        fn an_ordinary_values_insert_is_not_a_query_source() {
            assert!(insert_select_source("INSERT INTO t (a, b) VALUES (1, 2)").is_none());
            assert!(insert_select_source("INSERT INTO t (a, b) VALUES (1, 2), (3, 4)").is_none());
        }

        #[test]
        fn a_relation_whose_name_merely_starts_with_select_is_not_a_query() {
            // `SELECT` has to match as a whole word, or a column list followed
            // by something named `selection` reads as a row source.
            assert!(insert_select_source("INSERT INTO t (a) selection").is_none());
        }

        #[test]
        fn a_missing_column_list_ends_the_prefix_at_the_table_name() {
            // The parenthesis belongs to the query here, and the word after the
            // table name is what says so.
            let (prefix, source) =
                insert_select_source("INSERT INTO t SELECT count(*) FROM u").unwrap();
            assert_eq!(prefix, "INSERT INTO t");
            assert_eq!(source, "SELECT count(*) FROM u");
            let (prefix, source) =
                insert_select_source("INSERT INTO \"my t\"\n  WITH c AS (SELECT 1) SELECT * FROM c")
                    .unwrap();
            assert_eq!(prefix, "INSERT INTO \"my t\"");
            assert!(source.starts_with("WITH c"));
            // A relation whose name starts with the keyword is still not one.
            assert!(insert_select_source("INSERT INTO t selection").is_none());
            assert!(insert_select_source("INSERT INTO t VALUES ((SELECT 1))").is_none());
        }

        #[test]
        fn an_overriding_clause_stays_with_the_prefix() {
            use super::super::{insert_select_source, split_overriding, Overriding};
            let (prefix, source) =
                insert_select_source("INSERT INTO t (a, b) OVERRIDING SYSTEM VALUE SELECT x, y FROM u").unwrap();
            assert_eq!(prefix.trim_end(), "INSERT INTO t (a, b) OVERRIDING SYSTEM VALUE");
            assert_eq!(source, "SELECT x, y FROM u");
            let (prefix, source) =
                insert_select_source("INSERT INTO t overriding user value  WITH c AS (SELECT 1) SELECT * FROM c")
                    .unwrap();
            assert_eq!(prefix.trim_end(), "INSERT INTO t overriding user value");
            assert!(source.starts_with("WITH c"));
            assert!(insert_select_source("INSERT INTO t (a) OVERRIDING SYSTEM VALUES (1)").is_none());

            assert_eq!(
                split_overriding("INSERT INTO t (a) OVERRIDING SYSTEM VALUE VALUES (1)").unwrap(),
                ("INSERT INTO t (a) VALUES (1)".to_string(), Some(Overriding::System))
            );
            assert_eq!(
                split_overriding("INSERT INTO t overriding  user\nvalue VALUES (1)").unwrap(),
                ("INSERT INTO t VALUES (1)".to_string(), Some(Overriding::User))
            );
            assert_eq!(
                split_overriding("INSERT INTO t (a) VALUES ('OVERRIDING SYSTEM VALUE')").unwrap(),
                ("INSERT INTO t (a) VALUES ('OVERRIDING SYSTEM VALUE')".to_string(), None)
            );
            assert!(split_overriding("INSERT INTO t (a) OVERRIDING FOO VALUE VALUES (1)").is_err());
            assert!(split_overriding("INSERT INTO t (a) OVERRIDING SYSTEM VALUES (1)").is_err());
        }

        #[test]
        fn a_cte_row_source_is_recognised() {
            let sql = "INSERT INTO t (a) WITH c AS (SELECT 1) SELECT * FROM c";
            let (_, source) = insert_select_source(sql).expect("WITH is a row source too");
            assert!(source.starts_with("WITH"));
        }

        #[test]
        fn the_column_list_is_kept_whole() {
            let sql = "INSERT INTO t (a, b) SELECT x, y FROM u";
            let (prefix, _) = insert_select_source(sql).unwrap();
            assert_eq!(prefix, "INSERT INTO t (a, b)");
        }
    }

    use super::*;

    /// A JSON document is one value however many commas and braces it contains.
    #[test]
    fn assignments_keep_a_json_literal_whole() {
        let sql = r#"INSERT INTO docs (id, payload) VALUES (1, '{"name":"acme","hits":42,"tags":["a","b"]}')"#;
        let assignments = assignments_of_insert(sql).expect("should parse");
        assert_eq!(assignments.len(), 2, "{:?}", assignments);
        assert_eq!(assignments[0], ("id".to_string(), "1".to_string()));
        assert_eq!(
            assignments[1].1, r#"'{"name":"acme","hits":42,"tags":["a","b"]}'"#,
            "the document must survive as a single value"
        );
    }
    use crate::core::db_type::DbType;
    use crate::core::rql::lexer_s1::InsertRowData;

    #[test]
    fn test_insert_row_basic() {
        let schema = vec![
            SchemaField {
                name: "id".to_string(),
                db_type: DbType::I32,
                without_time_zone: false,
                json_text: false,
                cidr: false,
                size: 4,
                offset: 0,
                write_order: 0,
                is_unique: false,
                is_deleted: false,
                scale: None,
                typmod_packed: None,
                determines_row: false,
            },
            SchemaField {
                name: "name".to_string(),
                db_type: DbType::STRING,
                without_time_zone: false,
                json_text: false,
                cidr: false,
                size: 4 + 8,
                offset: 4,
                write_order: 1,
                is_unique: false,
                is_deleted: false,
                scale: None,
                typmod_packed: None,
                determines_row: false,
            },
        ];
        let sql = r#"INSERT INTO users (id, name) VALUES (1, 'Alice')"#;
        let qp = QueryPurpose::InsertRow(InsertRowData {
            query: sql.to_string(),
            table_name: "users".to_string(),
            on_conflict_do_nothing: false,
            on_conflict_target: Default::default(),
            on_conflict_update: None,
        });
        let row_write =
            insert_row_from_query_purpose(&qp, &schema).expect("Should parse successfully");
        assert_eq!(row_write.columns_writing_data.len(), 2);
        assert_eq!(row_write.columns_writing_data[0].column_type, DbType::I32);
        assert_eq!(
            row_write.columns_writing_data[1].column_type,
            DbType::STRING
        );
        assert_eq!(row_write.columns_writing_data[0].size, 4);
        assert_eq!(row_write.columns_writing_data[1].size, 12);
    }

    #[test]
    fn test_insert_row_mismatched_columns() {
        let schema = vec![SchemaField {
            name: "id".to_string(),
            db_type: DbType::I32,
            without_time_zone: false,
            json_text: false,
            cidr: false,
            size: 4,
            offset: 0,
            write_order: 0,
            is_unique: false,
            is_deleted: false,
            scale: None,
            typmod_packed: None,
            determines_row: false,
        }];
        let sql = r#"INSERT INTO users (id, name) VALUES (1, "Alice")"#;
        let qp = QueryPurpose::InsertRow(InsertRowData {
            query: sql.to_string(),
            table_name: "users".to_string(),
            on_conflict_do_nothing: false,
            on_conflict_target: Default::default(),
            on_conflict_update: None,
        });
        assert!(insert_row_from_query_purpose(&qp, &schema).is_none());
    }

    #[test]
    fn test_insert_row_many_columns_full_check() {
        let schema = vec![
            SchemaField {
                name: "id".to_string(),
                db_type: DbType::I32,
                without_time_zone: false,
                json_text: false,
                cidr: false,
                size: 4,
                offset: 0,
                write_order: 0,
                is_unique: true,
                is_deleted: false,
                scale: None,
                typmod_packed: None,
                determines_row: false,
            },
            SchemaField {
                name: "name".to_string(),
                db_type: DbType::STRING,
                without_time_zone: false,
                json_text: false,
                cidr: false,
                size: 16,
                offset: 4,
                write_order: 1,
                is_unique: false,
                is_deleted: false,
                scale: None,
                typmod_packed: None,
                determines_row: false,
            },
            SchemaField {
                name: "age".to_string(),
                db_type: DbType::I16,
                without_time_zone: false,
                json_text: false,
                cidr: false,
                size: 2,
                offset: 20,
                write_order: 2,
                is_unique: false,
                is_deleted: false,
                scale: None,
                typmod_packed: None,
                determines_row: false,
            },
            SchemaField {
                name: "email".to_string(),
                db_type: DbType::STRING,
                without_time_zone: false,
                json_text: false,
                cidr: false,
                size: 32,
                offset: 22,
                write_order: 3,
                is_unique: true,
                is_deleted: false,
                scale: None,
                typmod_packed: None,
                determines_row: false,
            },
            SchemaField {
                name: "active".to_string(),
                db_type: DbType::U8,
                without_time_zone: false,
                json_text: false,
                cidr: false,
                size: 1,
                offset: 54,
                write_order: 4,
                is_unique: false,
                is_deleted: false,
                scale: None,
                typmod_packed: None,
                determines_row: false,
            },
            SchemaField {
                name: "score".to_string(),
                db_type: DbType::F64,
                without_time_zone: false,
                json_text: false,
                cidr: false,
                size: 8,
                offset: 55,
                write_order: 5,
                is_unique: false,
                is_deleted: false,
                scale: None,
                typmod_packed: None,
                determines_row: false,
            },
            SchemaField {
                name: "created_at".to_string(),
                db_type: DbType::I64,
                without_time_zone: false,
                json_text: false,
                cidr: false,
                size: 8,
                offset: 63,
                write_order: 6,
                is_unique: false,
                is_deleted: false,
                scale: None,
                typmod_packed: None,
                determines_row: false,
            },
            SchemaField {
                name: "notes".to_string(),
                db_type: DbType::STRING,
                without_time_zone: false,
                json_text: false,
                cidr: false,
                size: 64,
                offset: 71,
                write_order: 7,
                is_unique: false,
                is_deleted: false,
                scale: None,
                typmod_packed: None,
                determines_row: false,
            },
        ];

        let sql = r#"INSERT INTO users (id, name, age, email, active, score, created_at, notes) VALUES (42, 'Bob', 27, 'bob@example.com', 1, 99.5, 1680000000, 'Test user')"#;
        let qp = QueryPurpose::InsertRow(InsertRowData {
            query: sql.to_string(),
            table_name: "users".to_string(),
            on_conflict_do_nothing: false,
            on_conflict_target: Default::default(),
            on_conflict_update: None,
        });
        let row_write =
            insert_row_from_query_purpose(&qp, &schema).expect("Should parse successfully");
        assert_eq!(row_write.columns_writing_data.len(), schema.len());

        for (i, payload) in row_write.columns_writing_data.iter().enumerate() {
            let field = &schema[i];
            assert_eq!(
                payload.write_order, field.write_order as u32,
                "write_order mismatch at col {}",
                i
            );
            assert_eq!(
                payload.column_type, field.db_type,
                "db_type mismatch at col {}",
                i
            );
            assert_eq!(
                payload.size, field.size as u32,
                "size mismatch at col {}",
                i
            );
            // Check data bytes (match binary representation for numeric types)
            let expected_value: Vec<u8> = match field.db_type {
                DbType::I32 => 42i32.to_le_bytes().to_vec(),
                DbType::I16 => 27i16.to_le_bytes().to_vec(),
                DbType::U8 => [1u8].to_vec(),
                DbType::F64 => 99.5f64.to_le_bytes().to_vec(),
                DbType::I64 => 1680000000i64.to_le_bytes().to_vec(),
                DbType::STRING => match field.name.as_str() {
                    "name" => b"Bob".to_vec(),
                    "email" => b"bob@example.com".to_vec(),
                    "notes" => b"Test user".to_vec(),
                    _ => panic!("Unexpected STRING column name: {}", field.name),
                },
                _ => panic!("Unexpected column type: {:?}", field.db_type),
            };
            let actual_bytes = payload.data.into_slice();
            assert_eq!(
                actual_bytes,
                expected_value.as_slice(),
                "data bytes mismatch at col {}",
                i
            );
        }

        // Check that write_order is sorted
        let mut last_order = 0;
        for payload in &row_write.columns_writing_data {
            assert!(payload.write_order >= last_order, "write_order not sorted");
            last_order = payload.write_order;
        }
    }

    #[test]
    fn test_insert_row_column_order_mixed() {
        let schema = vec![
            SchemaField {
                name: "id".to_string(),
                db_type: DbType::I32,
                without_time_zone: false,
                json_text: false,
                cidr: false,
                size: 4,
                offset: 0,
                write_order: 0,
                is_unique: true,
                is_deleted: false,
                scale: None,
                typmod_packed: None,
                determines_row: false,
            },
            SchemaField {
                name: "name".to_string(),
                db_type: DbType::STRING,
                without_time_zone: false,
                json_text: false,
                cidr: false,
                size: 16,
                offset: 4,
                write_order: 1,
                is_unique: false,
                is_deleted: false,
                scale: None,
                typmod_packed: None,
                determines_row: false,
            },
            SchemaField {
                name: "age".to_string(),
                db_type: DbType::I16,
                without_time_zone: false,
                json_text: false,
                cidr: false,
                size: 2,
                offset: 20,
                write_order: 2,
                is_unique: false,
                is_deleted: false,
                scale: None,
                typmod_packed: None,
                determines_row: false,
            },
        ];
        let sql = r#"INSERT INTO users (age, id, name) VALUES (30, 100, 'Charlie')"#;
        let qp = QueryPurpose::InsertRow(InsertRowData {
            query: sql.to_string(),
            table_name: "users".to_string(),
            on_conflict_do_nothing: false,
            on_conflict_target: Default::default(),
            on_conflict_update: None,
        });
        let row_write =
            insert_row_from_query_purpose(&qp, &schema).expect("Should parse successfully");
        assert_eq!(row_write.columns_writing_data.len(), 3);

        // Should be sorted by write_order: id (0), name (1), age (2)
        assert_eq!(row_write.columns_writing_data[0].write_order, 0);
        assert_eq!(row_write.columns_writing_data[0].column_type, DbType::I32);
        assert_eq!(
            row_write.columns_writing_data[0].data.into_slice(),
            100i32.to_le_bytes()
        );

        assert_eq!(row_write.columns_writing_data[1].write_order, 1);
        assert_eq!(
            row_write.columns_writing_data[1].column_type,
            DbType::STRING
        );
        assert_eq!(
            row_write.columns_writing_data[1].data.into_slice(),
            b"Charlie"
        );

        assert_eq!(row_write.columns_writing_data[2].write_order, 2);
        assert_eq!(row_write.columns_writing_data[2].column_type, DbType::I16);
        assert_eq!(
            row_write.columns_writing_data[2].data.into_slice(),
            30i16.to_le_bytes()
        );
    }

    #[test]
    fn test_insert_row_edge_cases() {
        let schema = vec![
            SchemaField {
                name: "id".to_string(),
                db_type: DbType::I32,
                without_time_zone: false,
                json_text: false,
                cidr: false,
                size: 4,
                offset: 0,
                write_order: 0,
                is_unique: true,
                is_deleted: false,
                scale: None,
                typmod_packed: None,
                determines_row: false,
            },
            SchemaField {
                name: "flag".to_string(),
                db_type: DbType::U8,
                without_time_zone: false,
                json_text: false,
                cidr: false,
                size: 1,
                offset: 4,
                write_order: 1,
                is_unique: false,
                is_deleted: false,
                scale: None,
                typmod_packed: None,
                determines_row: false,
            },
            SchemaField {
                name: "desc".to_string(),
                db_type: DbType::STRING,
                without_time_zone: false,
                json_text: false,
                cidr: false,
                size: 32,
                offset: 5,
                write_order: 2,
                is_unique: false,
                is_deleted: false,
                scale: None,
                typmod_packed: None,
                determines_row: false,
            },
        ];
        let sql = r#"INSERT INTO users (id, flag, desc) VALUES (0, 255, 'Edge')"#;
        let qp = QueryPurpose::InsertRow(InsertRowData {
            query: sql.to_string(),
            table_name: "users".to_string(),
            on_conflict_do_nothing: false,
            on_conflict_target: Default::default(),
            on_conflict_update: None,
        });
        let row_write =
            insert_row_from_query_purpose(&qp, &schema).expect("Should parse successfully");
        assert_eq!(
            row_write.columns_writing_data[0].data.into_slice(),
            0i32.to_le_bytes()
        );
        assert_eq!(row_write.columns_writing_data[1].data.into_slice(), [255u8]);
        assert_eq!(row_write.columns_writing_data[2].data.into_slice(), b"Edge");
    }

    #[test]
    fn test_insert_row_float_and_char() {
        let schema = vec![
            SchemaField {
                name: "score".to_string(),
                db_type: DbType::F64,
                without_time_zone: false,
                json_text: false,
                cidr: false,
                size: 8,
                offset: 0,
                write_order: 0,
                is_unique: false,
                is_deleted: false,
                scale: None,
                typmod_packed: None,
                determines_row: false,
            },
            SchemaField {
                name: "grade".to_string(),
                db_type: DbType::CHAR,
                without_time_zone: false,
                json_text: false,
                cidr: false,
                size: 1,
                offset: 8,
                write_order: 1,
                is_unique: false,
                is_deleted: false,
                scale: None,
                typmod_packed: None,
                determines_row: false,
            },
        ];
        let sql = r#"INSERT INTO results (score, grade) VALUES (3.14, 'A')"#;
        let qp = QueryPurpose::InsertRow(InsertRowData {
            query: sql.to_string(),
            table_name: "results".to_string(),
            on_conflict_do_nothing: false,
            on_conflict_target: Default::default(),
            on_conflict_update: None,
        });
        let row_write =
            insert_row_from_query_purpose(&qp, &schema).expect("Should parse successfully");
        assert_eq!(
            row_write.columns_writing_data[0].data.into_slice(),
            3.14f64.to_le_bytes()
        );
        assert_eq!(row_write.columns_writing_data[1].data.into_slice(), b"A");
    }

    #[test]
    fn test_insert_row_with_whitespace_and_termination() {
        let schema = vec![
            SchemaField {
                name: "id".to_string(),
                db_type: DbType::I32,
                without_time_zone: false,
                json_text: false,
                cidr: false,
                size: 4,
                offset: 0,
                write_order: 0,
                is_unique: true,
                is_deleted: false,
                scale: None,
                typmod_packed: None,
                determines_row: false,
            },
            SchemaField {
                name: "name".to_string(),
                db_type: DbType::STRING,
                without_time_zone: false,
                json_text: false,
                cidr: false,
                size: 16,
                offset: 4,
                write_order: 1,
                is_unique: false,
                is_deleted: false,
                scale: None,
                typmod_packed: None,
                determines_row: false,
            },
        ];
        // Leading/trailing whitespace, tabs, newlines, and semicolon termination
        let sqls = [
            "   \n\tINSERT INTO users (id, name) VALUES (123, 'Test')\n\t  ",
            "\r\nINSERT INTO users (id, name) VALUES (456, 'User');\n",
            "\t\n  INSERT INTO users (id, name) VALUES (789, 'Whitespace')  ;  \n",
        ];
        let expected = [
            123i32.to_le_bytes(),
            456i32.to_le_bytes(),
            789i32.to_le_bytes(),
        ];
        let expected_names = [&b"Test"[..], &b"User"[..], &b"Whitespace"[..]];
        for ((sql, exp_id), exp_name) in sqls.iter().zip(expected.iter()).zip(expected_names.iter())
        {
            let qp = QueryPurpose::InsertRow(InsertRowData {
                query: sql.to_string(),
                table_name: "users".to_string(),
                on_conflict_do_nothing: false,
                on_conflict_target: Default::default(),
                on_conflict_update: None,
            });
            let row_write =
                insert_row_from_query_purpose(&qp, &schema).expect("Should parse successfully");
            assert_eq!(row_write.columns_writing_data[0].data.into_slice(), exp_id);
            assert_eq!(
                row_write.columns_writing_data[1].data.into_slice(),
                *exp_name
            );
        }
    }

    #[test]
    fn test_insert_row_bool_postgres_literals() {
        let schema = vec![
            SchemaField {
                name: "ok".to_string(),
                db_type: DbType::BOOL,
                without_time_zone: false,
                json_text: false,
                cidr: false,
                size: 1,
                offset: 0,
                write_order: 0,
                is_unique: false,
                is_deleted: false,
                scale: None,
                typmod_packed: None,
                determines_row: false,
            },
            SchemaField {
                name: "flag".to_string(),
                db_type: DbType::BOOL,
                without_time_zone: false,
                json_text: false,
                cidr: false,
                size: 1,
                offset: 1,
                write_order: 1,
                is_unique: false,
                is_deleted: false,
                scale: None,
                typmod_packed: None,
                determines_row: false,
            },
        ];

        let sql = r#"INSERT INTO t (ok, flag) VALUES (true, 'f')"#;
        let qp = QueryPurpose::InsertRow(InsertRowData {
            query: sql.to_string(),
            table_name: "t".to_string(),
            on_conflict_do_nothing: false,
            on_conflict_target: Default::default(),
            on_conflict_update: None,
        });
        let row_write =
            insert_row_from_query_purpose(&qp, &schema).expect("Should parse successfully");
        assert_eq!(row_write.columns_writing_data.len(), 2);
        assert_eq!(row_write.columns_writing_data[0].column_type, DbType::BOOL);
        assert_eq!(row_write.columns_writing_data[0].data.into_slice(), [1u8]);
        assert_eq!(row_write.columns_writing_data[1].column_type, DbType::BOOL);
        assert_eq!(row_write.columns_writing_data[1].data.into_slice(), [0u8]);

        let sql2 = r#"INSERT INTO t (ok, flag) VALUES ('On', 0)"#;
        let qp2 = QueryPurpose::InsertRow(InsertRowData {
            query: sql2.to_string(),
            table_name: "t".to_string(),
            on_conflict_do_nothing: false,
            on_conflict_target: Default::default(),
            on_conflict_update: None,
        });
        let row_write2 =
            insert_row_from_query_purpose(&qp2, &schema).expect("Should parse successfully");
        assert_eq!(row_write2.columns_writing_data[0].data.into_slice(), [1u8]);
        assert_eq!(row_write2.columns_writing_data[1].data.into_slice(), [0u8]);
    }

    #[test]
    fn test_insert_row_employees_full_schema() {
        use crate::core::db_type::DbType;
        use crate::core::rql::lexer_s1::{InsertRowData, QueryPurpose};

        let schema = vec![
            SchemaField {
                name: "id".to_string(),
                db_type: DbType::U64,
                without_time_zone: false,
                json_text: false,
                cidr: false,
                size: 8,
                offset: 0,
                write_order: 0,
                is_unique: true,
                is_deleted: false,
                scale: None,
                typmod_packed: None,
                determines_row: false,
            },
            SchemaField {
                name: "name".to_string(),
                db_type: DbType::STRING,
                without_time_zone: false,
                json_text: false,
                cidr: false,
                size: 32,
                offset: 8,
                write_order: 1,
                is_unique: false,
                is_deleted: false,
                scale: None,
                typmod_packed: None,
                determines_row: false,
            },
            SchemaField {
                name: "job_title".to_string(),
                db_type: DbType::STRING,
                without_time_zone: false,
                json_text: false,
                cidr: false,
                size: 32,
                offset: 40,
                write_order: 2,
                is_unique: false,
                is_deleted: false,
                scale: None,
                typmod_packed: None,
                determines_row: false,
            },
            SchemaField {
                name: "salary".to_string(),
                db_type: DbType::F32,
                without_time_zone: false,
                json_text: false,
                cidr: false,
                size: 4,
                offset: 72,
                write_order: 3,
                is_unique: false,
                is_deleted: false,
                scale: None,
                typmod_packed: None,
                determines_row: false,
            },
            SchemaField {
                name: "department".to_string(),
                db_type: DbType::STRING,
                without_time_zone: false,
                json_text: false,
                cidr: false,
                size: 32,
                offset: 76,
                write_order: 4,
                is_unique: false,
                is_deleted: false,
                scale: None,
                typmod_packed: None,
                determines_row: false,
            },
            SchemaField {
                name: "age".to_string(),
                db_type: DbType::I32,
                without_time_zone: false,
                json_text: false,
                cidr: false,
                size: 4,
                offset: 108,
                write_order: 5,
                is_unique: false,
                is_deleted: false,
                scale: None,
                typmod_packed: None,
                determines_row: false,
            },
            SchemaField {
                name: "manager".to_string(),
                db_type: DbType::STRING,
                without_time_zone: false,
                json_text: false,
                cidr: false,
                size: 32,
                offset: 112,
                write_order: 6,
                is_unique: false,
                is_deleted: false,
                scale: None,
                typmod_packed: None,
                determines_row: false,
            },
            SchemaField {
                name: "location".to_string(),
                db_type: DbType::STRING,
                without_time_zone: false,
                json_text: false,
                cidr: false,
                size: 32,
                offset: 144,
                write_order: 7,
                is_unique: false,
                is_deleted: false,
                scale: None,
                typmod_packed: None,
                determines_row: false,
            },
            SchemaField {
                name: "hire_date".to_string(),
                db_type: DbType::U64,
                without_time_zone: false,
                json_text: false,
                cidr: false,
                size: 8,
                offset: 176,
                write_order: 8,
                is_unique: false,
                is_deleted: false,
                scale: None,
                typmod_packed: None,
                determines_row: false,
            },
            SchemaField {
                name: "degree".to_string(),
                db_type: DbType::STRING,
                without_time_zone: false,
                json_text: false,
                cidr: false,
                size: 32,
                offset: 184,
                write_order: 9,
                is_unique: false,
                is_deleted: false,
                scale: None,
                typmod_packed: None,
                determines_row: false,
            },
            SchemaField {
                name: "skills".to_string(),
                db_type: DbType::STRING,
                without_time_zone: false,
                json_text: false,
                cidr: false,
                size: 64,
                offset: 216,
                write_order: 10,
                is_unique: false,
                is_deleted: false,
                scale: None,
                typmod_packed: None,
                determines_row: false,
            },
            SchemaField {
                name: "current_project".to_string(),
                db_type: DbType::STRING,
                without_time_zone: false,
                json_text: false,
                cidr: false,
                size: 32,
                offset: 280,
                write_order: 11,
                is_unique: false,
                is_deleted: false,
                scale: None,
                typmod_packed: None,
                determines_row: false,
            },
            SchemaField {
                name: "performance_score".to_string(),
                db_type: DbType::F32,
                without_time_zone: false,
                json_text: false,
                cidr: false,
                size: 4,
                offset: 312,
                write_order: 12,
                is_unique: false,
                is_deleted: false,
                scale: None,
                typmod_packed: None,
                determines_row: false,
            },
            SchemaField {
                name: "is_active".to_string(),
                db_type: DbType::U8,
                without_time_zone: false,
                json_text: false,
                cidr: false,
                size: 1,
                offset: 316,
                write_order: 13,
                is_unique: false,
                is_deleted: false,
                scale: None,
                typmod_packed: None,
                determines_row: false,
            },
            SchemaField {
                name: "created_at".to_string(),
                db_type: DbType::U64,
                without_time_zone: false,
                json_text: false,
                cidr: false,
                size: 8,
                offset: 317,
                write_order: 14,
                is_unique: false,
                is_deleted: false,
                scale: None,
                typmod_packed: None,
                determines_row: false,
            },
            SchemaField {
                name: "updated_at".to_string(),
                db_type: DbType::U64,
                without_time_zone: false,
                json_text: false,
                cidr: false,
                size: 8,
                offset: 325,
                write_order: 15,
                is_unique: false,
                is_deleted: false,
                scale: None,
                typmod_packed: None,
                determines_row: false,
            },
            SchemaField {
                name: "is_fired".to_string(),
                db_type: DbType::U8,
                without_time_zone: false,
                json_text: false,
                cidr: false,
                size: 1,
                offset: 333,
                write_order: 16,
                is_unique: false,
                is_deleted: false,
                scale: None,
                typmod_packed: None,
                determines_row: false,
            },
        ];

        let sql = r#"INSERT INTO employees (
            id, name, job_title, salary, department, age, manager, location, hire_date,
            degree, skills, current_project, performance_score, is_active,
            created_at, updated_at, is_fired
        ) VALUES (
            1, 'Alice Smith', 'Software Engineer', 120000.5, 'Engineering', 29, 'Bob Johnson', 'New York', 1680000000,
            'BSc Computer Science', 'Rust, SQL, Git', 'Migration Tool', 4.5, 1, 1680000001, 1680000002, 0
        )"#;

        let qp = QueryPurpose::InsertRow(InsertRowData {
            query: sql.to_string(),
            table_name: "employees".to_string(),
            on_conflict_do_nothing: false,
            on_conflict_target: Default::default(),
            on_conflict_update: None,
        });
        let row_write =
            super::insert_row_from_query_purpose(&qp, &schema).expect("Should parse successfully");
        assert_eq!(row_write.columns_writing_data.len(), schema.len());

        // Check a few representative fields:
        assert_eq!(row_write.columns_writing_data[0].column_type, DbType::U64);
        assert_eq!(
            row_write.columns_writing_data[0].data.into_slice(),
            1u64.to_le_bytes()
        );
        assert_eq!(
            row_write.columns_writing_data[1].column_type,
            DbType::STRING
        );
        assert_eq!(
            row_write.columns_writing_data[1].data.into_slice(),
            b"Alice Smith"
        );
        assert_eq!(
            row_write.columns_writing_data[2].column_type,
            DbType::STRING
        );
        assert_eq!(
            row_write.columns_writing_data[2].data.into_slice(),
            b"Software Engineer"
        );
        assert_eq!(row_write.columns_writing_data[3].column_type, DbType::F32);
        assert_eq!(
            row_write.columns_writing_data[3].data.into_slice(),
            120000.5f32.to_le_bytes()
        );
        assert_eq!(
            row_write.columns_writing_data[4].data.into_slice(),
            b"Engineering"
        );
        assert_eq!(
            row_write.columns_writing_data[5].data.into_slice(),
            29i32.to_le_bytes()
        );
        assert_eq!(
            row_write.columns_writing_data[6].data.into_slice(),
            b"Bob Johnson"
        );
        assert_eq!(
            row_write.columns_writing_data[7].data.into_slice(),
            b"New York"
        );
        assert_eq!(
            row_write.columns_writing_data[8].data.into_slice(),
            1680000000u64.to_le_bytes()
        );
        assert_eq!(
            row_write.columns_writing_data[9].data.into_slice(),
            b"BSc Computer Science"
        );
        assert_eq!(
            row_write.columns_writing_data[10].data.into_slice(),
            b"Rust, SQL, Git"
        );
        assert_eq!(
            row_write.columns_writing_data[11].data.into_slice(),
            b"Migration Tool"
        );
        assert_eq!(
            row_write.columns_writing_data[12].data.into_slice(),
            4.5f32.to_le_bytes()
        );
        assert_eq!(row_write.columns_writing_data[13].data.into_slice(), [1u8]);
        assert_eq!(
            row_write.columns_writing_data[14].data.into_slice(),
            1680000001u64.to_le_bytes()
        );
        assert_eq!(
            row_write.columns_writing_data[15].data.into_slice(),
            1680000002u64.to_le_bytes()
        );
        assert_eq!(row_write.columns_writing_data[16].data.into_slice(), [0u8]);
    }
}

/// Splits a multi-tuple `INSERT … VALUES (…), (…), (…)` into one statement per
/// tuple.
///
/// Returns `None` when the statement has a single tuple and needs no splitting,
/// and `Some(Err)` when the `VALUES` clause could not be fully accounted for.
///
/// That last case is the point. The parser used to take the *first*
/// parenthesised group after `VALUES` and silently discard everything after its
/// closing paren, so a three-row insert wrote one row and reported
/// `INSERT 0 1` — technically not a lie, and very easy to miss. An ORM batching
/// writes lost rows with no error anywhere. Refusing a statement that was only
/// partly understood is strictly better than executing the part that was.
pub fn split_values_tuples(sql: &str) -> Option<Result<Vec<String>, String>> {
    // The `VALUES` that introduces the tuples, not one inside a string.
    let values_at = find_values_keyword(sql)?;

    let head = &sql[..values_at];
    let mut rest = sql[values_at + "VALUES".len()..].trim_start();

    let mut tuples: Vec<&str> = Vec::new();
    // A comma says another tuple is coming. If none does, the clause is
    // malformed and must be reported rather than quietly ending the list.
    let mut expecting_tuple = true;
    loop {
        if !rest.starts_with('(') {
            break;
        }
        let Some(close) = matching_paren(rest, 0) else {
            return Some(Err(
                "unbalanced parentheses in the VALUES clause".to_string()
            ));
        };
        tuples.push(&rest[..=close]);
        expecting_tuple = false;
        rest = rest[close + 1..].trim_start();
        if let Some(after_comma) = rest.strip_prefix(',') {
            rest = after_comma.trim_start();
            expecting_tuple = true;
            continue;
        }
        break;
    }

    if expecting_tuple {
        // Either no tuple at all — an `INSERT … SELECT`, which is a different
        // statement and not this function's business — or a comma with nothing
        // after it.
        if tuples.is_empty() {
            return None;
        }
        return Some(Err("trailing comma in the VALUES clause".to_string()));
    }

    // A group that opened and never closed leaves text the loop could not
    // consume. Reporting it is the whole point: the old parser took the first
    // tuple and discarded the rest without a word.
    if rest.starts_with('(') {
        return Some(Err(
            "unbalanced parentheses in the VALUES clause".to_string()
        ));
    }

    if tuples.len() <= 1 {
        return None;
    }

    // Whatever follows the tuples — `RETURNING …`, a trailing `;` — is carried
    // onto every statement so a RETURNING batch still reports every row.
    let tail = rest.trim_end_matches(';').trim();
    let mut out = Vec::with_capacity(tuples.len());
    for tuple in tuples {
        let mut stmt = String::with_capacity(head.len() + tuple.len() + tail.len() + 16);
        stmt.push_str(head);
        stmt.push_str("VALUES ");
        stmt.push_str(tuple);
        if !tail.is_empty() {
            stmt.push(' ');
            stmt.push_str(tail);
        }
        out.push(stmt);
    }
    Some(Ok(out))
}

/// Byte offset of the `VALUES` keyword that introduces the tuple list.
///
/// Skips any occurrence inside a quoted string, so a row containing the word
/// does not derail the split.
fn find_values_keyword(sql: &str) -> Option<usize> {
    let bytes = sql.as_bytes();
    let mut in_single = false;
    let mut in_double = false;
    let mut i = 0usize;
    while i < bytes.len() {
        let c = bytes[i];
        match c {
            b'\'' if !in_double => in_single = !in_single,
            b'"' if !in_single => in_double = !in_double,
            _ if !in_single && !in_double => {
                // Bytes, never a `str` slice, which panics inside a
                // multi-byte character of an unquoted identifier; compared
                // in place, ignoring ASCII case, rather than against an
                // uppercased copy of the statement.
                if c | 0x20 == b'v' && bytes[i..].len() >= 6 && bytes[i..i + 6].eq_ignore_ascii_case(b"VALUES") {
                    // An identifier byte on either side means this is inside a
                    // name — `raw_values`, `order_values`, `valuesx` — not the
                    // keyword. `_`, `$` and non-ASCII bytes are identifier bytes
                    // too: matching inside `raw_values` split the statement at
                    // the column list, the tuple splitter gave up, and the
                    // single-row fallback silently kept only the first tuple.
                    let ident = |b: u8| b.is_ascii_alphanumeric() || b == b'_' || b == b'$' || b >= 0x80;
                    let before_ok = i == 0 || !ident(bytes[i - 1]);
                    let after = i + "VALUES".len();
                    let after_ok = after >= bytes.len() || !ident(bytes[after]);
                    if before_ok && after_ok {
                        return Some(i);
                    }
                }
            }
            _ => {}
        }
        i += 1;
    }
    None
}

#[cfg(test)]
mod multi_row_values {
    use super::*;

    fn split(sql: &str) -> Option<Result<Vec<String>, String>> {
        split_values_tuples(sql)
    }

    #[test]
    fn non_ascii_outside_quotes_does_not_panic_the_keyword_scanners() {
        // Each of these sliced `&str` at every byte and panicked inside `ë`.
        let sql = "INSERT INTO tëst (naïve, id) VALUES ('ü', 2), ('ø', 3)";
        let split = split("INSERT INTO tëst (naïve, id) VALUES ('ü', 2), ('ø', 3)")
            .expect("two tuples")
            .expect("splits");
        assert_eq!(split[1], "INSERT INTO tëst (naïve, id) VALUES ('ø', 3)");
        let upper = sql.to_ascii_uppercase();
        assert_eq!(find_word(&upper, "VALUES", 0), sql.find("VALUES"));
        assert!(insert_select_source("INSERT INTO t (a) aëëë").is_none());
        assert!(insert_select_source("INSERT INTë").is_none());
    }

    #[test]
    fn a_single_tuple_needs_no_splitting() {
        assert!(split("INSERT INTO t (a, b) VALUES (1, 'x')").is_none());
    }

    #[test]
    fn each_tuple_becomes_its_own_statement() {
        let out = split("INSERT INTO t (a, b) VALUES (1,'a'), (2,'b'), (3,'c')")
            .expect("multi-tuple")
            .expect("parsed");
        assert_eq!(
            out,
            vec![
                "INSERT INTO t (a, b) VALUES (1,'a')",
                "INSERT INTO t (a, b) VALUES (2,'b')",
                "INSERT INTO t (a, b) VALUES (3,'c')",
            ]
        );
    }

    /// A comma or a parenthesis inside a string is data, not structure.
    #[test]
    fn quoted_commas_and_parens_do_not_split_a_tuple() {
        let out = split("INSERT INTO t (a) VALUES ('x, y'), ('a)b')")
            .expect("multi-tuple")
            .expect("parsed");
        assert_eq!(out.len(), 2);
        assert!(out[0].ends_with("('x, y')"), "{}", out[0]);
        assert!(out[1].ends_with("('a)b')"), "{}", out[1]);
    }

    /// The word VALUES inside a string must not be mistaken for the keyword.
    #[test]
    fn the_keyword_is_not_matched_inside_a_string() {
        let out = split("INSERT INTO t (a, b) VALUES ('VALUES', 1), ('x', 2)")
            .expect("multi-tuple")
            .expect("parsed");
        assert_eq!(out.len(), 2);
        assert!(out[0].contains("('VALUES', 1)"), "{}", out[0]);
    }

    /// Builds a schema the way a nullable column is actually stored: the column
    /// itself, its `__null_` companion, and a slot left behind by a DROP.
    fn returning_schema() -> Vec<SchemaField> {
        let mut fields = Vec::new();
        for (order, (name, deleted)) in [
            ("id", false),
            ("user_table_id", false),
            ("__null_user_table_id", false),
            ("gone", true),
        ]
        .into_iter()
        .enumerate()
        {
            let mut field =
                SchemaField::new(name.to_string(), DbType::I64, 8, 0, order as u64, false);
            field.is_deleted = deleted;
            fields.push(field);
        }
        fields
    }

    /// `RETURNING *` is the client asking for the row it just wrote, so it must
    /// show the same columns `SELECT *` does. It was returning the `__null_`
    /// companions and dropped slots as well, which a client then had to decode.
    #[test]
    fn returning_star_hides_what_select_star_hides() {
        let schema = returning_schema();
        let out = returning_columns("INSERT INTO t (id) VALUES (1) RETURNING *", &schema)
            .expect("clause found")
            .expect("resolved");
        let names: Vec<&str> = out.iter().map(|f| f.name.as_str()).collect();
        assert_eq!(names, vec!["id", "user_table_id"]);
    }

    /// Naming the companion directly is not a way around that.
    #[test]
    fn a_hidden_companion_cannot_be_named_in_returning() {
        let schema = returning_schema();
        let out = returning_columns(
            "INSERT INTO t (id) VALUES (1) RETURNING __null_user_table_id",
            &schema,
        )
        .expect("clause found");
        assert!(
            out.is_err(),
            "a companion column is not addressable: {:?}",
            out
        );
    }

    /// `_` is an identifier byte, so a column whose name merely ends in the
    /// keyword is not a clause. The same boundary bug once split a WHERE.
    #[test]
    fn a_column_named_like_the_keyword_is_not_a_clause() {
        assert!(
            returning_split("INSERT INTO t (last_returning) VALUES (1)").is_none(),
            "matched inside an identifier"
        );
        assert!(
            returning_split("INSERT INTO t (\"returning\") VALUES (1)").is_none(),
            "matched a quoted identifier"
        );
        let (head, tail) =
            returning_split("INSERT INTO t (last_returning) VALUES (1) RETURNING id")
                .expect("the real clause is still found");
        assert!(head.ends_with("(1)"), "{}", head);
        assert_eq!(tail, "id");
    }

    /// A tail clause applies to every row, or a RETURNING batch would report
    /// only the last.
    #[test]
    fn a_returning_clause_is_carried_onto_every_statement() {
        let out = split("INSERT INTO t (a) VALUES (1), (2) RETURNING a")
            .expect("multi-tuple")
            .expect("parsed");
        assert_eq!(out.len(), 2);
        assert!(out.iter().all(|s| s.ends_with("RETURNING a")), "{:?}", out);
    }

    /// Refused rather than half-executed: the whole reason this exists.
    #[test]
    fn a_clause_that_cannot_be_accounted_for_is_refused() {
        assert!(
            split("INSERT INTO t (a) VALUES (1),")
                .expect("saw a comma")
                .is_err()
        );
        assert!(
            split("INSERT INTO t (a) VALUES (1), (2")
                .expect("saw two groups")
                .is_err(),
            "an unbalanced tuple must not be silently dropped"
        );
    }
}

#[cfg(test)]
mod column_list_supply {
    use super::*;

    fn field(name: &str, order: u64, deleted: bool) -> SchemaField {
        let mut f = SchemaField::new(name.to_string(), DbType::I64, 8, 0, order, false);
        f.is_deleted = deleted;
        f
    }

    fn schema() -> Vec<SchemaField> {
        // Declaration order is write order, not vector order.
        vec![
            field("name", 1, false),
            field("id", 0, false),
            field("__null_name", 2, false),
            field("legacy", 3, true),
            field("select", 4, false),
        ]
    }

    #[test]
    fn a_column_list_in_another_case_is_spelled_as_declared() {
        let mut fields = schema();
        fields.push(field("Mixed", 5, false));
        fields.push(field("LEGACY", 6, false));
        let out = canonical_column_list("  INSERT INTO t (ID, Name , mixed,\"SELECT\") VALUES (1, 'a', 2, 3)", &fields);
        assert_eq!(
            out.as_deref(),
            Some("  INSERT INTO t (\"id\", \"name\" , \"Mixed\",\"select\") VALUES (1, 'a', 2, 3)")
        );
        // Exact names allocate nothing; an exact match wins over a folded one.
        assert_eq!(canonical_column_list("INSERT INTO t (id, name) VALUES (1, 'a')", &fields), None);
        // `legacy` is dropped, so `Legacy` folds only to the live `LEGACY`.
        assert_eq!(
            canonical_column_list("INSERT INTO t (Legacy) VALUES (1)", &fields).as_deref(),
            Some("INSERT INTO t (\"LEGACY\") VALUES (1)")
        );
        // Two live columns equal ignoring case: left for the 42703 gate.
        fields.push(field("mixed", 7, false));
        assert_eq!(canonical_column_list("INSERT INTO t (MIXED) VALUES (1)", &fields), None);
        assert_eq!(canonical_column_list("INSERT INTO t (nope) VALUES (1)", &fields), None);
        assert_eq!(canonical_column_list("INSERT INTO t VALUES (1)", &fields), None);
        assert_eq!(canonical_column_list("INSERT INTO t SELECT * FROM u", &fields), None);
    }

    #[test]
    fn an_omitted_list_names_the_visible_columns_in_declaration_order() {
        let out = supply_column_list("INSERT INTO t VALUES (1, 'a', 2)", &schema()).unwrap();
        assert_eq!(out, "INSERT INTO t (id, name, select) VALUES (1, 'a', 2)");
    }

    #[test]
    fn a_short_tuple_names_only_the_leading_columns() {
        let out = supply_column_list("insert into t values (1)", &schema()).unwrap();
        assert_eq!(out, "insert into t (id) values (1)");
    }

    #[test]
    fn a_present_list_is_left_alone() {
        assert!(supply_column_list("INSERT INTO t (id) VALUES (1)", &schema()).is_none());
        assert!(supply_column_list("INSERT INTO t(id)VALUES(1)", &schema()).is_none());
    }

    #[test]
    fn other_row_sources_are_left_alone() {
        assert!(supply_column_list("INSERT INTO t SELECT * FROM u", &schema()).is_none());
        assert!(supply_column_list("UPDATE t SET a = 1", &schema()).is_none());
    }

    #[test]
    fn the_keyword_is_found_outside_quotes_and_on_a_boundary() {
        let out =
            supply_column_list("INSERT INTO \"values\" VALUES ('values', 'x')", &schema()).unwrap();
        assert_eq!(
            out,
            "INSERT INTO \"values\" (id, name) VALUES ('values', 'x')"
        );
        assert!(supply_column_list("INSERT INTO t VALUESX (1)", &schema()).is_none());
    }

    #[test]
    fn multi_row_and_returning_survive() {
        let out = supply_column_list(
            "INSERT INTO t VALUES (1, 'a'), (2, 'b') RETURNING id",
            &schema(),
        )
        .unwrap();
        assert_eq!(
            out,
            "INSERT INTO t (id, name) VALUES (1, 'a'), (2, 'b') RETURNING id"
        );
    }

    #[test]
    fn an_awkward_name_is_quoted() {
        let s = vec![field("Order Id", 0, false)];
        let out = supply_column_list("INSERT INTO t VALUES (1)", &s).unwrap();
        assert_eq!(out, "INSERT INTO t (\"Order Id\") VALUES (1)");
    }
}

#[cfg(test)]
mod insert_parse_bench {
    use super::*;
    use crate::core::rql::lexer_s1::InsertRowData;

    fn field(name: &str, db_type: DbType, size: u32, order: u64) -> SchemaField {
        SchemaField {
            name: name.to_string(),
            db_type,
            without_time_zone: false,
            json_text: false,
            cidr: false,
            size,
            offset: 0,
            write_order: order,
            is_unique: false,
            is_deleted: false,
            scale: None,
            typmod_packed: None,
            determines_row: false,
        }
    }

    /// A wide multi-row INSERT of text and JSON values, parsed the way the
    /// executor parses it: split into one statement per tuple, each parsed.
    /// `cargo test --release -p rasterizeddb_core --lib -- --ignored insert_parse_bench --nocapture`
    #[test]
    #[ignore]
    fn insert_parse_bench() {
        let schema = vec![
            field("id", DbType::I64, 8, 0),
            field("name", DbType::STRING, 12, 1),
            field("doc", DbType::STRING, 12, 2),
            field("note", DbType::STRING, 12, 3),
            field("qty", DbType::I32, 4, 4),
        ];
        let doc = format!(
            "{{\"payload\": \"{}\", \"tags\": [\"a\", \"b''c\"], \"n\": 1}}",
            "x".repeat(2000)
        );
        let mut sql = String::from("INSERT INTO items (id, name, doc, note, qty) VALUES ");
        for r in 0..100 {
            if r > 0 {
                sql.push_str(", ");
            }
            sql.push_str(&format!(
                "({}, 'name {} with O''Quote and ünïcode', '{}', '{}', {})",
                r,
                r,
                doc,
                "note, with (parens) ".repeat(20),
                r * 3
            ));
        }
        let tuples = split_values_tuples(&sql).unwrap().unwrap();
        let purposes: Vec<QueryPurpose> = tuples
            .iter()
            .map(|t| {
                QueryPurpose::InsertRow(InsertRowData {
                    query: t.clone(),
                    table_name: "items".to_string(),
                    on_conflict_do_nothing: false,
                    on_conflict_target: Default::default(),
                    on_conflict_update: None,
                })
            })
            .collect();
        for qp in &purposes {
            assert!(insert_row_with_defaults(qp, &schema, &[], &[], 0).is_some());
        }
        let iters = 50u32;
        for round in 0..4 {
            let t = std::time::Instant::now();
            for _ in 0..iters {
                for qp in &purposes {
                    std::hint::black_box(insert_row_with_defaults(
                        std::hint::black_box(qp),
                        &schema,
                        &[],
                        &[],
                        0,
                    ));
                }
            }
            println!(
                "round {round}: {} tuples, {} B statement: {:?} per statement",
                purposes.len(),
                sql.len(),
                t.elapsed() / iters
            );
        }
    }
}

#[cfg(test)]
mod csv_values_reference {
    /// `parse_csv_values` as it was: a character at a time into owned strings.
    fn reference(s: &str) -> Vec<String> {
        let mut values = Vec::new();
        let mut current_value = String::new();
        let mut in_quotes = false;
        let mut quote_char = '"';
        for c in s.chars() {
            match c {
                '"' | '\'' if !in_quotes => {
                    in_quotes = true;
                    quote_char = c;
                    current_value.push(c);
                }
                c if c == quote_char && in_quotes => {
                    in_quotes = false;
                    current_value.push(c);
                }
                ',' if !in_quotes => {
                    values.push(current_value.trim().to_string());
                    current_value.clear();
                }
                _ => current_value.push(c),
            }
        }
        let trimmed = current_value.trim();
        if !trimmed.is_empty() {
            values.push(trimmed.to_string());
        }
        values
    }

    #[test]
    fn matches_the_reference() {
        let pieces = [
            // No brackets, `E` prefixes or `$`: the reference tracked quotes
            // alone, and nesting is what the rewrite changed on purpose.
            "'", "''", "\"", ",", ", ", " ", "a", "NULL", "'x,y'", "\"q,\"", "日本", "ü",
            "\u{2003}", "\n", "1.5", "'it''s'", "\\", "🙂",
        ];
        let mut state = 0x853c_49e6_748f_ea9bu64;
        for _ in 0..100_000 {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            let n = (state % 12) as usize;
            let mut s = String::new();
            let mut r = state;
            for _ in 0..n {
                r = r.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
                s.push_str(pieces[((r >> 33) % pieces.len() as u64) as usize]);
            }
            let got: Vec<String> = super::parse_csv_values(&s).into_iter().map(str::to_string).collect();
            assert_eq!(got, reference(&s), "{:?}", s);
        }
    }
}

#[cfg(test)]
mod values_arity {
    use super::{MORE_EXPRESSIONS, MORE_TARGETS, UNEQUAL_TUPLES, values_arity_error as arity};

    /// PostgreSQL 17's order and answers, against three writable columns.
    #[test]
    fn misfits_in_postgresqls_order() {
        assert_eq!(arity("INSERT INTO t (a, b) VALUES (1, 2, 3)", 3), Some(MORE_EXPRESSIONS));
        assert_eq!(arity("INSERT INTO t (a, b, c) VALUES (1, 2)", 3), Some(MORE_TARGETS));
        assert_eq!(arity("insert into t values (1, 2, 'x', 4)", 3), Some(MORE_EXPRESSIONS));
        assert_eq!(arity("INSERT INTO t (a, b) VALUES (7, 8), (9, 10, 11)", 3), Some(UNEQUAL_TUPLES));
        assert_eq!(arity("INSERT INTO t (a, b) VALUES (12, 13, 14), (15, 16)", 3), Some(MORE_EXPRESSIONS));
        assert_eq!(arity("INSERT INTO t VALUES (1, 2, 3), (4, 5)", 3), Some(UNEQUAL_TUPLES));
        assert_eq!(arity("INSERT INTO t (a, b) VALUES (1, 2, 3) RETURNING a", 3), Some(MORE_EXPRESSIONS));
        assert_eq!(arity("INSERT INTO t (a, b, c) VALUES (1, 204,60, 'x')", 3), Some(MORE_EXPRESSIONS));
    }

    /// Fits, and commas no separator: nested, quoted, in a string, a
    /// function's arguments. A short tuple with no column list is a row
    /// whose last columns take their defaults.
    #[test]
    fn fits_are_none() {
        assert_eq!(arity("INSERT INTO t VALUES (5, 6)", 3), None);
        assert_eq!(arity("INSERT INTO t (a, b, c) VALUES (abs(-7), (8), 'q,r')", 3), None);
        assert_eq!(arity("INSERT INTO t (a, b, c) VALUES (1, 'it''s, two', 3), (4, 5, 6)", 3), None);
        assert_eq!(arity("INSERT INTO t (a, b, c) VALUES (1, DEFAULT, coalesce(NULL, 2, 3))", 3), None);
        assert_eq!(arity("INSERT INTO t (a) VALUES (1), (2), (3) ON CONFLICT DO NOTHING", 3), None);
    }

    /// Shapes it does not read are left to the paths that do.
    #[test]
    fn other_shapes_are_none() {
        assert_eq!(arity("INSERT INTO t SELECT 1, 2, 3, 4", 3), None);
        assert_eq!(arity("INSERT INTO t SELECT * FROM (VALUES (1, 2, 3, 4)) v", 3), None);
        assert_eq!(arity("INSERT INTO t DEFAULT VALUES", 3), None);
        assert_eq!(arity("INSERT INTO t AS x (a) VALUES (1, 2)", 3), None);
        assert_eq!(arity("UPDATE t SET a = 1", 3), None);
        assert_eq!(arity("INSERT INTO t (a) VALUES ('VALUES (1, 2, 3)')", 3), None);
    }
}

#[cfg(test)]
mod plain_literal_tests {
    use super::{plain_literal, written_null};
    use crate::core::rql::expr::needs_evaluation;
    use crate::core::rql::lexer_query::looks_like_row_expression;
    use crate::core::value_codec::numeric_constant_text;

    /// What `encode_column_value` and `written_null` decided before they asked
    /// `plain_literal`: whether the value is evaluated, and whether it is NULL.
    fn scans(value: &str) -> (bool, bool) {
        let evaluated = needs_evaluation(value) || looks_like_row_expression(value);
        let null = value.trim().eq_ignore_ascii_case("NULL")
            || (evaluated
                && crate::core::rql::expr::parse(value.trim(), &[])
                    .and_then(|e| {
                        crate::core::rql::expr::eval(
                            &e,
                            &crate::core::row::row::Row { position: 0, length: 0, columns: smallvec::SmallVec::new() },
                            &[],
                        )
                    })
                    .is_ok_and(|v| v.is_null()));
        (evaluated, null)
    }

    /// A small generator, so the corpus is the same on every run.
    struct Lcg(u64);
    impl Lcg {
        fn next(&mut self, below: usize) -> usize {
            self.0 = self.0.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            ((self.0 >> 33) as usize) % below
        }
    }

    /// Everything a string's inside may hold that some scanner gives a
    /// meaning to outside one — operators, brackets, casts, comments,
    /// keywords, placeholders, other quotes — and text that is none of those.
    const PIECES: &[&str] = &[
        "a", "Z", "0", "9", " ", "\t", "\n", "+", "-", "*", "/", "%", "^", "|", "||", "&", "&&", "~", "<", ">", "<<", ">>",
        "=", "!", "@", "@>", "<@", "#", "#>", "#>>", "?", "?|", "?&", "->", "->>", ":", "::", ";", ",", ".", "(", ")", "[", "]",
        "{", "}", "\"", "$", "$1", "$$", "_", "--", "/*", "*/", "NULL", "null", "ARRAY[", "CASE ", "SELECT ", "now()",
        "CURRENT_TIMESTAMP", "DEFAULT", "true", "E", "x::int", "(1 + 2)", "{\"a\": 1}", "[1, 2]", "é", "日本", "😀", "1e5", "0x1F",
    ];

    #[test]
    fn plain_literals_are_what_the_scans_say() {
        let mut rng = Lcg(0x5EED);
        let mut checked = 0usize;
        let mut check = |value: &str| {
            assert!(plain_literal(value), "not taken for plain: {value:?}");
            assert_eq!(scans(value), (false, false), "{value:?}");
            assert!(!written_null(value), "{value:?}");
            checked += 1;
        };
        // Strings.
        for value in ["''", "' '", "'NULL'", "'null'", "'a + b'", "'x::int'", "'-5'", "'(1)'", "'~'", "'$1'", "'--'"] {
            check(value);
        }
        for _ in 0..60_000 {
            let mut inside = String::new();
            for _ in 0..rng.next(9) {
                inside.push_str(PIECES[rng.next(PIECES.len())]);
            }
            let pad = ["", " ", "\n ", "\t"][rng.next(4)];
            check(&format!("{pad}'{inside}'{pad}"));
        }
        // A quoted string is no unquoted number, which is what lets the
        // encoder skip `written_constant_text` for it.
        for _ in 0..20_000 {
            let mut inside = String::new();
            for _ in 0..rng.next(6) {
                inside.push_str(["0", "7", "1.5", "-", "+", "e", "_", "x", " ", "."][rng.next(10)]);
            }
            let value = format!("'{inside}'");
            assert_eq!(numeric_constant_text(&value), None, "{value:?}");
        }
        // Numbers.
        for value in ["0", "7", "007", "1.50", "-1", "-0", "-0.0", "12345678901234567890123456789012345678901234567890", " 42 ", "-9223372036854775808"] {
            check(value);
        }
        for _ in 0..40_000 {
            let mut value = String::new();
            if rng.next(3) == 0 {
                value.push('-');
            }
            for _ in 0..1 + rng.next(24) {
                value.push((b'0' + rng.next(10) as u8) as char);
            }
            if rng.next(2) == 0 {
                value.push('.');
                for _ in 0..1 + rng.next(12) {
                    value.push((b'0' + rng.next(10) as u8) as char);
                }
            }
            check(&value);
        }
        assert!(checked > 100_000);
    }

    #[test]
    fn everything_else_takes_the_scans() {
        for value in [
            "", " ", "NULL", "null", "DEFAULT", "now()", "1 + 1", "- 5", "--5", "+5", "1e5", "0x1F", "1_000", ".5", "5.", "1.2.3", "-",
            "'it''s'", "'a\\b'", "E'a'", "'a' || 'b'", "'a'::text", "'a' 'b'", "'unterminated", "x'", "DATE '2020-01-01'", "(1)",
            "ARRAY[1]", "'{1}'::int[]", "$1", "true", "a", "\"a\"", "'a'b'", "1 -- c", "'a' -- c",
        ] {
            assert!(!plain_literal(value), "taken for plain: {value:?}");
        }
    }
}
