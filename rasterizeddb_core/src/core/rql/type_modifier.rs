//! A column's declared precision and scale — the `(p, s)` of `NUMERIC(p, s)`.
//!
//! `DbType` says a column holds a decimal; it does not say how many digits the
//! author asked for. That was discarded at `CREATE TABLE`, with two visible
//! consequences: `10.5000` in a `NUMERIC(10,4)` column read back as `10.5`,
//! because nothing knew four places had been asked for; and every decimal was
//! stored at one fixed scale, so a `NUMERIC(38,16)` column could not hold the
//! sixteen places it declares.
//!
//! Recorded in a sidecar rather than in the field record. The field record is a
//! fixed 153-byte stride with every byte spoken for, so widening it would
//! change where every existing table's columns are read from. A sidecar is
//! additive: a table written before this existed simply has none, and a column
//! with no recorded scale keeps the engine's default — which is what every row
//! already on disk was written with.

use std::io;

use rclite::Arc;

use crate::core::storage_providers::traits::StorageIO;

/// Bytes one persisted modifier occupies: the column name, precision, scale,
/// and a tombstone. Fixed-stride, so the file reads as an array.
pub const TYPE_MODIFIER_SIZE: u64 = 129 + 2 + 2 + 1;

/// The scale a decimal column uses when none was declared.
///
/// The value every decimal already on disk was written with, which is why an
/// unrecorded column must keep it: reinterpreting stored digits at a different
/// scale would silently change what they mean.
pub const DEFAULT_DECIMAL_SCALE: u16 = crate::core::value_codec::DECIMAL_SCALE as u16;

/// The most decimal places a column may declare.
///
/// A value is held in an `i128`, which carries 38 decimal digits in total. A
/// scale beyond this leaves no room for an integer part.
pub const MAX_DECIMAL_SCALE: u16 = 30;

/// The most digits a `NUMERIC(p, s)` column holds in the sixteen-byte slot
/// of units at its scale. A column declared with more keeps each value as
/// an unconstrained one does (`value_codec::NUMERIC_OWN_SCALE_SIZE`, past 38
/// digits in its row's tail), held to its declaration on every write
/// (`value_codec::hold_declared_numeric`).
pub const SCALED_SLOT_PRECISION: u16 = 38;

/// Whether a NUMERIC column declared with this precision and scale (`None`
/// for none) keeps each value at its own scale rather than in units at its
/// declared one: past 38 digits, past the 30 places the units leave room
/// for, or with more places than digits (`numeric(3, 5)`: under 0.01).
pub fn numeric_keeps_own_scale(declared: Option<(u16, u16)>) -> bool {
    declared.is_none_or(|(p, s)| p > SCALED_SLOT_PRECISION || s > MAX_DECIMAL_SCALE || s > p)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TypeModifier {
    pub column: String,
    /// Total digits, as declared. Recorded for reporting; the storage width is
    /// the same either way.
    pub precision: u16,
    /// Digits after the decimal point.
    pub scale: u16,
    pub is_deleted: bool,
}

impl TypeModifier {
    pub fn into_vec(&self) -> Vec<u8> {
        let mut out = vec![0u8; TYPE_MODIFIER_SIZE as usize];
        let name = self.column.as_bytes();
        let len = name.len().min(128);
        out[..len].copy_from_slice(&name[..len]);
        out[129..131].copy_from_slice(&self.precision.to_le_bytes());
        out[131..133].copy_from_slice(&self.scale.to_le_bytes());
        out[133] = if self.is_deleted { 1 } else { 0 };
        out
    }

    pub fn from_vec(bytes: &[u8]) -> io::Result<Self> {
        if bytes.len() < TYPE_MODIFIER_SIZE as usize {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "type modifier record is too short",
            ));
        }
        let end = bytes[..129].iter().position(|b| *b == 0).unwrap_or(129);
        let column = String::from_utf8_lossy(&bytes[..end]).to_string();
        Ok(TypeModifier {
            column,
            precision: u16::from_le_bytes([bytes[129], bytes[130]]),
            scale: u16::from_le_bytes([bytes[131], bytes[132]]),
            is_deleted: bytes[133] != 0,
        })
    }
}

fn sidecar_name<S: StorageIO>(schema_io: &Arc<S>) -> String {
    format!("{}_{}", schema_io.get_name().replace(".db", ""), "TYP.db")
}

/// Reads a table's declared type modifiers.
pub async fn load<S: StorageIO>(schema_io: Arc<S>) -> std::io::Result<Vec<TypeModifier>> {
    let io = crate::core::torn_tail::open_sidecar(&*schema_io, sidecar_name(&schema_io)).await?;
    let len = io.get_len().await;

    let mut out: Vec<TypeModifier> = Vec::new();
    if len < TYPE_MODIFIER_SIZE {
        return Ok(out);
    }

    let mut buffer = vec![0u8; TYPE_MODIFIER_SIZE as usize];
    for i in 0..(len / TYPE_MODIFIER_SIZE) {
        let mut position = i * TYPE_MODIFIER_SIZE;
        if !crate::core::torn_tail::read_record(&io, &mut position, &mut buffer).await? {
            break;
        }
        // A record of zeros is an append a power cut kept the length of and
        // dropped (`torn_tail::is_unwritten`), never a declaration.
        if crate::core::torn_tail::is_unwritten(&buffer) {
            continue;
        }
        match TypeModifier::from_vec(&buffer) {
            // The newest record for a column wins, so altering a type is an
            // append rather than a rewrite.
            Ok(entry) => {
                out.retain(|e| !e.column.eq_ignore_ascii_case(&entry.column));
                if !entry.is_deleted {
                    out.push(entry);
                }
            }
            Err(e) => log::error!("Skipping unreadable type modifier record: {}", e),
        }
    }
    Ok(out)
}

/// Appends a modifier, superseding any earlier one for the same column.
pub async fn append<S: StorageIO>(schema_io: Arc<S>, entry: &TypeModifier) -> io::Result<()> {
    let mut writes = crate::core::torn_tail::SidecarWrites::default();
    stage(&*schema_io, &mut writes, entry)?;
    writes.commit(&*schema_io).await
}

/// Adds `entry`'s record to `writes`, the statement's sidecar records, which
/// commit as one transaction (`torn_tail::SidecarWrites`): one log sync for
/// all of them, and after a cut all of them or none.
pub fn stage<S: StorageIO>(
    schema_io: &S,
    writes: &mut crate::core::torn_tail::SidecarWrites,
    entry: &TypeModifier,
) -> io::Result<()> {
    writes.add(crate::core::torn_tail::sidecar_name(schema_io, "TYP.db"), &entry.into_vec());
    Ok(())
}

/// The prefix of a record that is no modifier but says a column was
/// declared `character(n)` (or `char`, `bpchar`). Recorded in this sidecar,
/// keyed by a name no column can have, so every reader that looks a modifier
/// up by its column never meets one.
///
/// The record's `precision` and `scale` carry the declared length `n`, low
/// and high sixteen bits ([`TextTypmod::Bpchar`]); [`BPCHAR_UNBOUNDED`] marks
/// a bare `bpchar`. A record with both zero was written by a binary that
/// stored `character(n)` as plain text and kept no length (see
/// [`is_legacy_bpchar`]): such a column keeps text semantics, as it had.
pub const BPCHAR_MARKER: &str = "\u{1}bpchar:";

/// The prefix of a record saying a column was declared `character
/// varying(n)`, its length carried as [`BPCHAR_MARKER`]'s is. A binary that
/// predates it never reads it: no lookup by column name meets it, and the
/// column was unbounded text there, as it always was.
pub const VARCHAR_MARKER: &str = "\u{1}varchar:";

/// The prefix of a record saying a `timestamp(p)`, `timestamptz(p)`,
/// `time(p)`, `timetz(p)` or `interval(p)` column rounds what it is given to
/// `p` fractional digits, stored as `p + 1` as the lengths are. A `bit(n)` or
/// `bit varying(n)` column's length is one too ([`BIT_LENGTH`]): a binary that
/// predates it rounds no bit string, and keeps the column without a length.
pub const PRECISION_MARKER: &str = "\u{1}precision:";

/// The prefix of a record giving an array column its element type
/// ([`TextTypmod::Element`]), the type's byte code plus one. A binary that
/// predates it never reads it, and the column is the untyped array it was
/// there.
pub const ELEMENT_MARKER: &str = "\u{1}element:";

/// The prefix of a record saying a variable-width column stores its values
/// compressed (`core::compression`): `precision` is the codec
/// (`compression::CODEC_ZSTD`), `scale` the level. A binary that predates it
/// never reads it; the directory's `compressed_values_v1` flag refuses such a
/// binary before it reads a frame.
pub const COMPRESSION_MARKER: &str = "\u{1}compression:";

/// The record giving `column` the compression `level`, or retiring its
/// compression when `None`.
pub fn compression_marker(column: &str, level: Option<i32>) -> TypeModifier {
    TypeModifier {
        column: format!("{COMPRESSION_MARKER}{column}"),
        precision: if level.is_some() { u16::from(crate::core::compression::CODEC_ZSTD) } else { 0 },
        scale: level.unwrap_or(0).clamp(0, i32::from(u16::MAX)) as u16,
        is_deleted: level.is_none(),
    }
}

/// The key of the record saying the table compresses each row's tail as one
/// frame (`WITH (row_compression = …)`): `precision` is the codec, `scale`
/// the level, as [`COMPRESSION_MARKER`]'s. No column has the name, so no
/// per-column lookup meets it.
pub const ROW_COMPRESSION_MARKER: &str = "\u{1}row_compression:";

/// The prefix of a record naming the zstd dictionary a column's frames are
/// made with (`core::compression::Dictionary`), its id's low and high
/// sixteen bits in `precision` and `scale`; the key with no column after it
/// is the row tail's. The dictionary's bytes are in the `_schema_ZD.db`
/// sidecar.
pub const DICTIONARY_MARKER: &str = "\u{1}dictionary:";

/// Whether `modifiers` ask for any compression: a definition that does needs
/// the directory fenced (`incompat::COMPRESSED_VALUES_V1`) before its
/// records are written.
pub fn declares_compression(modifiers: &[TypeModifier]) -> bool {
    modifiers.iter().any(|m| {
        !m.is_deleted && (m.column.starts_with(COMPRESSION_MARKER) || m.column == ROW_COMPRESSION_MARKER)
    })
}

/// The record giving the table's row tail the compression `level`, or
/// retiring it when `None`.
pub fn row_compression_marker(level: Option<i32>) -> TypeModifier {
    TypeModifier { column: ROW_COMPRESSION_MARKER.to_string(), ..compression_marker("", level) }
}

/// The zstd level `modifiers` give the table's row tail, when it compresses.
pub fn row_compression_of(modifiers: &[TypeModifier]) -> Option<i32> {
    modifiers
        .iter()
        .rev()
        .find(|m| m.column == ROW_COMPRESSION_MARKER)
        .filter(|m| !m.is_deleted && m.precision == u16::from(crate::core::compression::CODEC_ZSTD))
        .map(|m| i32::from(m.scale))
        .filter(|l| (crate::core::compression::MIN_LEVEL..=crate::core::compression::MAX_LEVEL).contains(l))
}

/// The record naming dictionary `id` for `column` (`""`: the row tail), or
/// retiring the one it had when `None`.
pub fn dictionary_marker(column: &str, id: Option<u32>) -> TypeModifier {
    let id = id.unwrap_or(0);
    TypeModifier {
        column: format!("{DICTIONARY_MARKER}{column}"),
        precision: (id & 0xFFFF) as u16,
        scale: (id >> 16) as u16,
        is_deleted: id == 0,
    }
}

/// The dictionary id `modifiers` name for `column` (`""`: the row tail).
pub fn dictionary_of(column: &str, modifiers: &[TypeModifier]) -> Option<u32> {
    let key = format!("{DICTIONARY_MARKER}{column}");
    modifiers
        .iter()
        .rev()
        .find(|m| if column.is_empty() { m.column == key } else { m.column.eq_ignore_ascii_case(&key) })
        .filter(|m| !m.is_deleted)
        .map(|m| u32::from(m.precision) | (u32::from(m.scale) << 16))
        .filter(|id| *id != 0)
}

/// The zstd level `modifiers` record for `column`, when it compresses.
pub fn compression_of(column: &str, modifiers: &[TypeModifier]) -> Option<i32> {
    live_marker(COMPRESSION_MARKER, column, modifiers)
        .filter(|m| m.precision == u16::from(crate::core::compression::CODEC_ZSTD))
        .map(|m| i32::from(m.scale))
        .filter(|l| (crate::core::compression::MIN_LEVEL..=crate::core::compression::MAX_LEVEL).contains(l))
}

/// The element type `INTEGER[]`, `int4[]`, `boolean ARRAY` or
/// `numeric(10,2)[]` declares, as a [`TextTypmod::Element`]; `None` for a type
/// that is not an array, and for an array of text (`text[]`, `varchar(n)[]`)
/// or of a type this cannot read, which stay the untyped array of text
/// elements every array once was.
pub fn parse_array_element(declared: &str) -> Option<TextTypmod> {
    use crate::core::db_type::DbType;
    let upper = declared.trim().to_ascii_uppercase();
    let base = array_base(&upper)?;
    // The element's type without its modifier: every parenthesised group
    // out, so `TIMESTAMP(3) WITH TIME ZONE` is still the zoned type. Cut at
    // the `(`, it was a `timestamp` without one.
    let mut without_modifier = String::with_capacity(base.len());
    let mut depth = 0usize;
    for c in base.chars() {
        match c {
            '(' => depth += 1,
            ')' => depth = depth.saturating_sub(1),
            c if depth == 0 => without_modifier.push(c),
            _ => {}
        }
    }
    let tokens: Vec<&str> = without_modifier.split_whitespace().collect();
    let (db_type, used) = crate::core::rql::lexer_alter::parse_column_type(&tokens).ok()?;
    if used != tokens.len() {
        return None;
    }
    // The element's modifier, applied to every element as the column's own
    // would be to a value (`ElementModifier`).
    let modifier = match &db_type {
        DbType::DECIMAL => match parse_numeric_modifier(base) {
            Some(Ok((precision, scale))) => {
                Some(ElementModifier::Numeric { precision: u32::from(precision), scale: u32::from(scale) })
            }
            _ => None,
        },
        DbType::STRING | DbType::CHAR => match parse_text_typmod(base) {
            Some(Ok(TextTypmod::Varchar(n))) if n > 0 => Some(ElementModifier::Varchar(n)),
            Some(Ok(TextTypmod::Bpchar(n))) if n > 0 => Some(ElementModifier::Bpchar(n)),
            _ => None,
        },
        DbType::BIT | DbType::VARBIT => match parse_bit_typmod(base) {
            Some(Ok(TextTypmod::Bits(n))) => Some(ElementModifier::Bits(n)),
            _ => None,
        },
        _ => match parse_time_precision(base) {
            Some(Ok(TextTypmod::Precision(p))) => Some(ElementModifier::Precision(p)),
            _ => None,
        },
    };
    match db_type {
        DbType::ARRAY => None,
        DbType::JSON => element_typmod(DbType::JSONB.to_byte(), None),
        // Text elements are kept as written, the untyped array every array
        // once was, unless a length holds them (`varchar(5)[]`).
        DbType::STRING | DbType::CHAR => match modifier {
            Some(m) => element_typmod(DbType::STRING.to_byte(), Some(m)),
            None => None,
        },
        t => element_typmod(t.to_byte(), modifier).or_else(|| element_typmod(t.to_byte(), None)),
    }
}

/// Why an array type's element modifier cannot be kept, if it cannot:
/// recorded without it, the array took any value and said nothing.
pub fn array_element_refusal(declared: &str) -> Option<String> {
    let upper = declared.trim().to_ascii_uppercase();
    if let Some(Err(reason)) = parse_bit_typmod(array_base(&upper)?) {
        return Some(reason);
    }
    match parse_numeric_modifier(array_base(&upper)?)? {
        Err(reason) => Some(reason),
        Ok((_, scale)) if scale > SCALED_SLOT_PRECISION => {
            Some(format!("a scale of {scale} on the elements of an array is not supported yet: at most {SCALED_SLOT_PRECISION}"))
        }
        Ok(_) => None,
    }
}

/// An array column's element modifier (`numeric(10,2)[]`, `varchar(5)[]`,
/// `timestamp(0)[]`), applied to each element written as the column's own
/// modifier is to a value: a numeric rounded to its scale and refused past
/// its precision (22003), a text longer than its length refused (22001), a
/// time rounded to its fractional digits. Kept in the
/// [`TextTypmod::Element`] value above the type's code
/// ([`element_typmod`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ElementModifier {
    Numeric { precision: u32, scale: u32 },
    Varchar(u32),
    /// The length is held; the element is not blank-padded, as an element
    /// read back (`a[1]`) is text here, not `character(n)`, and would then
    /// compare unequal to its own unpadded spelling.
    Bpchar(u32),
    Precision(u32),
    /// `bit(n)[]` and `bit varying(n)[]`, told apart by the element type.
    Bits(u32),
}

/// [`TextTypmod::Element`]'s value: the element type's code in the low
/// eight bits, a modifier's kind in the next three and its value in the
/// nineteen above. A binary that predates modifiers reads a value past a
/// byte as no type it knows, and the column as the untyped array it was.
const ELEMENT_KIND_SHIFT: u32 = 8;
const ELEMENT_VALUE_SHIFT: u32 = 11;
/// Below `PackedTypmod::VALUE` with the one it adds.
const ELEMENT_VALUE_MAX: u32 = (1 << 19) - 2;

/// The [`TextTypmod::Element`] for an array of the type `code` names, with
/// `modifier`; `None` when the modifier's value does not fit (a
/// `varchar(n)` past half a million characters).
pub fn element_typmod(code: u8, modifier: Option<ElementModifier>) -> Option<TextTypmod> {
    let (kind, value) = match modifier {
        None => (0u32, 0u32),
        // A precision is at most 1000 and a scale at most 38 here.
        Some(ElementModifier::Numeric { precision, scale }) => {
            if precision > 1023 || scale > 63 {
                return None;
            }
            (1, (precision << 6) | scale)
        }
        Some(ElementModifier::Varchar(n)) => (2, n),
        Some(ElementModifier::Bpchar(n)) => (3, n),
        Some(ElementModifier::Precision(p)) => (4, p),
        Some(ElementModifier::Bits(n)) => (5, n),
    };
    if value > ELEMENT_VALUE_MAX {
        return None;
    }
    Some(TextTypmod::Element(u32::from(code) | (kind << ELEMENT_KIND_SHIFT) | (value << ELEMENT_VALUE_SHIFT)))
}

/// The element type's code a [`TextTypmod::Element`] value holds.
pub fn element_code(raw: u32) -> u8 {
    (raw & 0xFF) as u8
}

/// The element type a typed array column is described and sent as, by its
/// code: `None` for text elements (`varchar(5)[]`, typed only to hold their
/// length), which go out as the untyped `text[]` they always were.
pub fn described_element(raw: u32) -> Option<u8> {
    let code = element_code(raw);
    (code != crate::core::db_type::DbType::STRING.to_byte()).then_some(code)
}

/// The name of an array type whose elements are kept as text and declared
/// otherwise, a `varchar(5)[]` or a `character(3)[]`, as an error names it.
pub fn text_array_name(typmod: Option<TextTypmod>) -> Option<&'static str> {
    let Some(TextTypmod::Element(raw)) = typmod else { return None };
    match element_modifier(raw)? {
        ElementModifier::Varchar(_) => Some("character varying[]"),
        ElementModifier::Bpchar(_) => Some("character[]"),
        _ => None,
    }
}

/// The element modifier a [`TextTypmod::Element`] value holds.
pub fn element_modifier(raw: u32) -> Option<ElementModifier> {
    let value = raw >> ELEMENT_VALUE_SHIFT;
    match (raw >> ELEMENT_KIND_SHIFT) & 0b111 {
        1 => Some(ElementModifier::Numeric { precision: value >> 6, scale: value & 0x3F }),
        2 => Some(ElementModifier::Varchar(value)),
        3 => Some(ElementModifier::Bpchar(value)),
        4 => Some(ElementModifier::Precision(value)),
        5 => Some(ElementModifier::Bits(value)),
        _ => None,
    }
}

/// One element's canonical text held to `modifier`: `Err` as the column's
/// own type refuses a value (22003, 22001). `explicit` for a cast
/// (`::varchar(3)[]`), which cuts a text to its length where an
/// assignment refuses it, as PostgreSQL's do.
pub fn hold_element(
    element: &crate::core::db_type::DbType,
    encoded: &[u8],
    canonical: String,
    modifier: ElementModifier,
    explicit: bool,
) -> Result<String, String> {
    use crate::core::value_codec as vc;
    match modifier {
        ElementModifier::Numeric { precision, scale } => {
            // `NaN` holds in any `numeric(p, s)`; the infinities do not.
            if canonical.eq_ignore_ascii_case("nan") {
                return Ok(canonical);
            }
            if canonical.to_ascii_lowercase().contains("infinity") {
                return Err(
                    "numeric field overflow: a field with a declared precision and scale cannot hold an infinite value"
                        .to_string(),
                );
            }
            let unscaled = vc::parse_decimal_rounded(&canonical, scale)
                .ok_or_else(|| format!("numeric field overflow: {} does not fit", vc::double_quoted(&canonical)))?;
            vc::check_numeric_precision(unscaled, precision, scale)?;
            Ok(vc::format_decimal_scaled(unscaled, scale))
        }
        ElementModifier::Varchar(n) if explicit => Ok(TextTypmod::Varchar(n).cast(&canonical).to_string()),
        ElementModifier::Bpchar(n) if explicit => Ok(TextTypmod::Varchar(n).cast(&canonical).to_string()),
        ElementModifier::Varchar(n) => TextTypmod::Varchar(n).assign(&canonical).map(str::to_string),
        ElementModifier::Bpchar(n) => TextTypmod::Bpchar(n).assign(&canonical).map(str::to_string),
        ElementModifier::Precision(p) => Ok(match round_time_bytes(element, encoded, p) {
            Some(rounded) => crate::pgwire::format_column_text_scaled(element.clone(), &rounded, None).unwrap_or(canonical),
            None => canonical,
        }),
        ElementModifier::Bits(n) => {
            let fixed = *element == crate::core::db_type::DbType::BIT;
            if !explicit {
                crate::core::pg_types::check_bit_length(encoded, n, fixed)?;
                return Ok(canonical);
            }
            Ok(crate::core::pg_types::resize_bits(encoded, n, fixed)
                .and_then(|b| crate::core::pg_types::format_bit_string(&b))
                .unwrap_or(canonical))
        }
    }
}

/// The element type's name in an array type's (`integer[]`, `float8[][]`,
/// `int[3]`, `int ARRAY`, `int ARRAY[3]`); `None` when `declared` names no
/// array. PostgreSQL ignores both a declared bound and the number of
/// brackets — `float8[][]` and `float8[]` are one type, whose values may
/// have any number of dimensions — so every one of these names the same
/// array of its element type.
pub fn array_base(declared: &str) -> Option<&str> {
    let mut rest = declared.trim_end();
    let mut groups = 0usize;
    // Trailing `[]` / `[n]` groups.
    while let Some(open) = rest.strip_suffix(']').and_then(|r| r.rfind('[')) {
        let bound = rest[open + 1..rest.len() - 1].trim();
        if !bound.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        rest = rest[..open].trim_end();
        groups += 1;
    }
    // `ARRAY`, after which only one group may come.
    let word = rest.len().checked_sub(5).filter(|&at| rest.get(at..).is_some_and(|w| w.eq_ignore_ascii_case("ARRAY")));
    if let Some(at) = word.filter(|&at| at > 0 && rest.as_bytes()[at - 1].is_ascii_whitespace()) {
        if groups > 1 {
            return None;
        }
        rest = rest[..at].trim_end();
    } else if groups == 0 {
        return None;
    }
    (!rest.is_empty() && !rest.contains(['[', ']'])).then_some(rest)
}

/// The element type a [`TextTypmod::Element`] code names.
pub fn element_db_type(code: u32) -> Option<crate::core::db_type::DbType> {
    Some(crate::core::db_type::DbType::from_byte(element_code(code)))
}

/// An element type's name as PostgreSQL writes it (`integer`), for errors.
fn element_type_name(code: u32) -> &'static str {
    match element_db_type(code) {
        // (An input error calls either one `json`.)
        Some(crate::core::db_type::DbType::JSONB) => "jsonb",
        Some(t) => crate::core::value_codec::pg_input_type_name(&t),
        None => "unknown",
    }
}

/// The stored length of a bare `bpchar` column, which has none.
pub const BPCHAR_UNBOUNDED: u32 = u32::MAX;

/// The longest `character(n)` / `character varying(n)` PostgreSQL accepts.
pub const MAX_TEXT_LENGTH: u32 = 10_485_760;

/// A declared text length: `character(n)` (blank-padded, compared without
/// its trailing spaces) or `character varying(n)`.
///
/// A `character(n)` value is *stored* without its trailing spaces. That is
/// the form every comparison PostgreSQL makes on the type reads (each of its
/// operators strips them first), so two values the type calls equal are
/// equal bytes: a key, a hash, an index entry, a row lock and a filter all
/// treat `'b'`, `'b '` and `'b  '` as the one value they are. The padding is
/// put back where the value leaves as itself: the wire (`DbType::BPCHAR`),
/// a `::char(n)` in the select list, `LIKE`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TextTypmod {
    /// `character(n)`; `n` is 0 for a bare `bpchar`, which has no length.
    Bpchar(u32),
    /// `character varying(n)`; `n` is 0 for a `varchar` with none, which
    /// is otherwise text but compares blank-padded with `character(n)`.
    Varchar(u32),
    /// The fractional-second digits of `timestamp(p)`, `timestamptz(p)`,
    /// `time(p)`, `timetz(p)` or `interval(p)` (0 to 5; six is the type's
    /// own and needs no record): a value assigned is rounded to them.
    Precision(u32),
    /// The element type of an array column (`integer[]`), as its
    /// [`DbType::to_byte`](crate::core::db_type::DbType::to_byte) code.
    /// Every element written is read as that type, refused as it refuses
    /// one, and stored in its canonical text under the type's OID
    /// ([`crate::core::value_codec::hold_array_elements`]). A column with
    /// none is the untyped array every array once was: text elements, as
    /// written.
    Element(u32),
    /// The length of `bit(n)` or `bit varying(n)`, told apart by the
    /// column's type. A column with none takes a bit string of any length: a
    /// bare `bit varying`, a bare `bit`, and every bit column declared before
    /// lengths were kept.
    Bits(u32),
}

/// Marks a [`TextTypmod::Bits`] length where a [`TextTypmod::Precision`] is
/// packed and recorded, above every precision and every length.
const BIT_LENGTH: u32 = 1 << 29;

/// The longest `bit(n)` / `bit varying(n)` PostgreSQL accepts.
pub const MAX_BIT_LENGTH: u32 = 83_886_080;

/// A [`TextTypmod`] in four bytes, as a `SchemaField` carries it: the kind in
/// the top two bits, the length plus one below. An enum of three `u32`
/// variants is eight, and every field of every inline schema copy paid for it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct PackedTypmod(std::num::NonZeroU32);

impl PackedTypmod {
    const VALUE: u32 = (1 << 30) - 1;

    pub fn pack(t: TextTypmod) -> Option<PackedTypmod> {
        let (kind, n) = match t {
            TextTypmod::Bpchar(n) => {
                PADDED_COLUMNS.store(true, std::sync::atomic::Ordering::Relaxed);
                (0u32, n)
            }
            TextTypmod::Varchar(n) => (1, n),
            TextTypmod::Precision(p) => {
                if p & CATALOGUE_TYPE != 0 {
                    CATALOGUE_COLUMNS.store(true, std::sync::atomic::Ordering::Relaxed);
                    if reg_name(p & !CATALOGUE_TYPE).is_some() {
                        REG_COLUMNS.store(true, std::sync::atomic::Ordering::Relaxed);
                    }
                }
                (2, p)
            }
            TextTypmod::Element(b) => (3, b),
            TextTypmod::Bits(n) => (2, n | BIT_LENGTH),
        };
        // Lengths are at most `MAX_TEXT_LENGTH`, far below the 30 bits.
        let value = n.checked_add(1).filter(|v| *v <= Self::VALUE)?;
        std::num::NonZeroU32::new((kind << 30) | value).map(PackedTypmod)
    }

    pub fn unpack(self) -> TextTypmod {
        let raw = self.0.get();
        let n = (raw & Self::VALUE) - 1;
        match raw >> 30 {
            0 => TextTypmod::Bpchar(n),
            1 => TextTypmod::Varchar(n),
            2 => precision_or_bits(n),
            _ => TextTypmod::Element(n),
        }
    }
}

/// What a packed or recorded [`TextTypmod::Precision`] value is.
fn precision_or_bits(n: u32) -> TextTypmod {
    if n & BIT_LENGTH != 0 { TextTypmod::Bits(n & !BIT_LENGTH) } else { TextTypmod::Precision(n) }
}

impl TextTypmod {
    /// The type's name as PostgreSQL writes it in an error.
    pub fn type_name(&self) -> String {
        match self {
            TextTypmod::Bpchar(0) => "bpchar".to_string(),
            TextTypmod::Bpchar(n) => format!("character({n})"),
            TextTypmod::Varchar(0) => "character varying".to_string(),
            TextTypmod::Varchar(n) => format!("character varying({n})"),
            TextTypmod::Precision(p) => format!("precision({p})"),
            TextTypmod::Bits(n) => format!("bit({n})"),
            TextTypmod::Element(b) => match element_modifier(*b) {
                Some(ElementModifier::Numeric { precision, scale }) => format!("numeric({precision},{scale})[]"),
                Some(ElementModifier::Varchar(n)) => format!("character varying({n})[]"),
                Some(ElementModifier::Bpchar(n)) => format!("character({n})[]"),
                Some(ElementModifier::Precision(p) | ElementModifier::Bits(p)) => {
                    format!("{}({p})[]", element_type_name(*b))
                }
                None => format!("{}[]", element_type_name(*b)),
            },
        }
    }

    /// The declared length, when there is one.
    pub fn length(&self) -> Option<u32> {
        match self {
            TextTypmod::Bpchar(0)
            | TextTypmod::Varchar(0)
            | TextTypmod::Precision(_)
            | TextTypmod::Element(_)
            | TextTypmod::Bits(_) => None,
            TextTypmod::Bpchar(n) | TextTypmod::Varchar(n) => Some(*n),
        }
    }

    /// `atttypmod` as the wire carries it: the length plus four (a bit
    /// string's as it is), or -1.
    pub fn wire_typmod(&self) -> i32 {
        if let TextTypmod::Bits(n) = self {
            return *n as i32;
        }
        self.length().map_or(-1, |n| n.saturating_add(4).min(i32::MAX as u32) as i32)
    }

    /// `text` assigned to a column of this type, as PostgreSQL's assignment
    /// does it: past the length is an error (22001) unless every character
    /// past it is a space, which is then cut. A `character(n)` value comes
    /// back in its stored form, its trailing spaces gone.
    pub fn assign<'a>(&self, text: &'a str) -> Result<&'a str, String> {
        match *self {
            TextTypmod::Bpchar(n) => {
                let stripped = text.trim_end_matches(' ');
                if n > 0 && exceeds(stripped, n) {
                    return Err(format!("value too long for type character({n})"));
                }
                Ok(stripped)
            }
            TextTypmod::Varchar(0) | TextTypmod::Precision(_) | TextTypmod::Element(_) | TextTypmod::Bits(_) => Ok(text),
            TextTypmod::Varchar(n) => match char_boundary(text, n) {
                None => Ok(text),
                Some(at) if text[at..].bytes().all(|b| b == b' ') => Ok(&text[..at]),
                Some(_) => Err(format!("value too long for type character varying({n})")),
            },
        }
    }

    /// `text::type(n)`, an explicit cast: cut to the length, never an error
    /// (`'abcd'::varchar(2)` is `ab`). A `character(n)` value comes back in
    /// its stored form.
    pub fn cast<'a>(&self, text: &'a str) -> &'a str {
        let cut = match self.length().and_then(|n| char_boundary(text, n)) {
            Some(at) => &text[..at],
            None => text,
        };
        match self {
            TextTypmod::Bpchar(_) => cut.trim_end_matches(' '),
            TextTypmod::Varchar(_) | TextTypmod::Precision(_) | TextTypmod::Element(_) | TextTypmod::Bits(_) => cut,
        }
    }

    /// The stored form of a `character(n)` value as it is shown: blank-padded
    /// to the length. Anything else, and a bare `bpchar`, as it is.
    pub fn pad<'a>(&self, text: &'a str) -> std::borrow::Cow<'a, str> {
        match *self {
            TextTypmod::Bpchar(n) if n > 0 => pad_to(text, n),
            _ => std::borrow::Cow::Borrowed(text),
        }
    }

    /// The marker record for a column of this type.
    pub fn marker(&self, column: &str) -> TypeModifier {
        let (prefix, stored) = match *self {
            TextTypmod::Bpchar(0) => (BPCHAR_MARKER, BPCHAR_UNBOUNDED),
            TextTypmod::Bpchar(n) => (BPCHAR_MARKER, n),
            TextTypmod::Varchar(0) => (VARCHAR_MARKER, BPCHAR_UNBOUNDED),
            TextTypmod::Varchar(n) => (VARCHAR_MARKER, n),
            // Plus one, so `(0)` is a record and not the zeros of none.
            TextTypmod::Precision(p) => (PRECISION_MARKER, p + 1),
            // Plus one too: no type's code is relied on to be non-zero.
            TextTypmod::Element(b) => (ELEMENT_MARKER, b + 1),
            TextTypmod::Bits(n) => (PRECISION_MARKER, (n | BIT_LENGTH) + 1),
        };
        TypeModifier {
            column: format!("{prefix}{column}"),
            precision: (stored & 0xFFFF) as u16,
            scale: (stored >> 16) as u16,
            is_deleted: false,
        }
    }
}

/// A stored text value of `field` held to the field's declared length, as an
/// assignment does it ([`TextTypmod::assign`]): `Ok(None)` when it is already
/// in its stored form, `Ok(Some(bytes))` when it changed, `Err` (22001) when
/// it is too long. Anything but a text column with a declared length, and
/// bytes that are not UTF-8, are left alone.
pub fn assign_bytes(field: &crate::core::row::schema::SchemaField, bytes: &[u8]) -> Result<Option<Vec<u8>>, String> {
    // A legacy `CHAR` column (`value_codec::legacy_char_assign`): the text,
    // or a cell already in its stored form, as the four bytes it is stored
    // as. The text was copied into the cell and cut at four bytes, so
    // `'abcde'` stored `'abcd'` and reported success. No bytes, or a slot of
    // zeros, is a NULL here, its companion saying so, and is left as it is:
    // an encoder that can tell `''` from NULL stores `''` as `' '` itself
    // (`lexer_ir`, `lexer_ur`, `expr`).
    if field.db_type == crate::core::db_type::DbType::CHAR {
        if bytes.iter().all(|b| *b == 0) {
            return Ok(None);
        }
        let end = bytes.iter().rposition(|b| *b != 0).map_or(0, |at| at + 1);
        let text = std::str::from_utf8(&bytes[..end])
            .map_err(|_| "value too long for type character(1)".to_string())?;
        let held = crate::core::value_codec::legacy_char_assign(text)?;
        return Ok((held.as_slice() != bytes).then(|| held.to_vec()));
    }
    // An untyped array column (`text[]`, or one declared before element
    // types were kept) holds its arrays as text: an array built under
    // another element OID (`array_agg` of integers) is relabelled text's, so
    // it orders as the column's other values do.
    if field.db_type == crate::core::db_type::DbType::ARRAY
        && !matches!(field.text_typmod(), Some(TextTypmod::Element(_)))
    {
        return Ok(crate::core::value_codec::array_element_type(bytes)
            .is_some()
            .then(|| crate::core::value_codec::as_text_array(bytes)));
    }
    let Some(typmod) = field.text_typmod() else { return Ok(None) };
    if let TextTypmod::Element(code) = typmod {
        if field.db_type != crate::core::db_type::DbType::ARRAY {
            return Ok(None);
        }
        let Some(element) = element_db_type(code) else { return Ok(None) };
        return crate::core::value_codec::hold_array_elements_to(bytes, &element, element_modifier(code), false);
    }
    if let TextTypmod::Precision(p) = typmod {
        if p & CATALOGUE_TYPE != 0 {
            return match catalogue_type_of(field) {
                // (A `regclass` and its kin are oids.)
                Some(oid) if oid == 26 || reg_name(oid).is_some() => oid_bytes(bytes),
                Some(19) => Ok(name_bytes(bytes)),
                Some(18) => Ok(char_bytes(bytes)),
                _ => Ok(None),
            };
        }
        // A time value assigned to a column of declared precision is rounded
        // to it, as PostgreSQL's assignment does.
        let rounded = round_time_bytes(&field.db_type, bytes, p);
        return Ok(rounded.filter(|r| r.as_slice() != bytes));
    }
    if let TextTypmod::Bits(n) = typmod {
        // (No bytes are a NULL's; an empty bit string has its count.)
        use crate::core::db_type::DbType;
        if matches!(field.db_type, DbType::BIT | DbType::VARBIT) {
            crate::core::pg_types::check_bit_length(bytes, n, field.db_type == DbType::BIT)?;
        }
        return Ok(None);
    }
    if field.db_type != crate::core::db_type::DbType::STRING {
        return Ok(None);
    }
    let Ok(text) = std::str::from_utf8(bytes) else { return Ok(None) };
    let held = typmod.assign(text)?;
    Ok((held.len() != text.len()).then(|| held.as_bytes().to_vec()))
}

/// Rounds a count of microseconds to `precision` fractional digits of a
/// second, half away from zero — PostgreSQL's `AdjustTimestampForTypmod`,
/// `AdjustTimeForTypmod` and `AdjustIntervalForTypmod`.
pub fn round_micros(micros: i64, precision: u32) -> i64 {
    if precision >= 6 {
        return micros;
    }
    let scale = 10i64.pow(6 - precision);
    let offset = scale / 2;
    if micros >= 0 {
        micros.saturating_add(offset) / scale * scale
    } else {
        -((micros.saturating_neg().saturating_add(offset)) / scale * scale)
    }
}

/// The stored bytes of a time value of `db_type` rounded to `precision`
/// fractional digits, or `None` when `db_type` is no time type or the bytes
/// are not one. A timestamp is rounded on PostgreSQL's epoch, 2000-01-01,
/// where its half-away-from-zero meets the sign: `1999-12-31 23:59:59.5` to
/// no digits is `23:59:59`.
pub fn round_time_bytes(db_type: &crate::core::db_type::DbType, bytes: &[u8], precision: u32) -> Option<Vec<u8>> {
    use crate::core::db_type::DbType;
    match db_type {
        // `timestamp`, one storage type with `timestamptz` (an array's
        // `timestamp(0)[]` elements are typed so; a column is `DATETIME`).
        DbType::DATETIME | DbType::TIMESTAMP => {
            let raw = <[u8; 8]>::try_from(bytes).ok()?;
            // An infinity has no digits to round.
            if crate::core::session_zone::is_infinite(i64::from_le_bytes(raw)) {
                return Some(raw.to_vec());
            }
            let offset = crate::core::value_codec::PG_EPOCH_OFFSET_US;
            let pg = i64::from_le_bytes(raw).wrapping_sub(offset);
            let rounded = round_sqlserver_micros(pg, precision).unwrap_or_else(|| round_micros(pg, precision & PRECISION_DIGITS));
            Some(rounded.wrapping_add(offset).to_le_bytes().to_vec())
        }
        DbType::TIME => {
            let raw = <[u8; 8]>::try_from(bytes).ok()?;
            Some(round_micros(i64::from_be_bytes(raw), precision & PRECISION_DIGITS).to_be_bytes().to_vec())
        }
        DbType::INTERVAL if bytes.len() == 16 => {
            let mut iv = crate::core::pg_types::decode_interval(bytes)?;
            if iv.infinity().is_some() {
                return Some(bytes.to_vec());
            }
            restrict_interval_fields(&mut iv, precision >> INTERVAL_FIELDS_SHIFT);
            iv.micros = round_micros(iv.micros, precision & PRECISION_DIGITS);
            Some(crate::core::pg_types::encode_interval(iv))
        }
        DbType::TIMETZ if bytes.len() == 12 => {
            let micros = i64::from_be_bytes(bytes[..8].try_into().ok()?);
            let mut out = round_micros(micros, precision & PRECISION_DIGITS).to_be_bytes().to_vec();
            out.extend_from_slice(&bytes[8..]);
            Some(out)
        }
        _ => None,
    }
}

/// The low bits of a [`TextTypmod::Precision`]: the fractional-second
/// digits, six for the type's own.
pub const PRECISION_DIGITS: u32 = 0xFF;
/// Where an interval's field restriction sits in a [`TextTypmod::Precision`]
/// (`interval hour to minute`): one of PostgreSQL's ranges, numbered as
/// [`parse_interval_fields`] numbers them, 0 for none.
pub const INTERVAL_FIELDS_SHIFT: u32 = 8;
/// A [`TextTypmod::Precision`] flag above the digits and interval fields:
/// SQL Server's `datetime` (the TDS front end's `timestamp(datetime)`),
/// whose values are 1/300 s ticks, kept as the whole milliseconds SQL Server
/// shows (`.138` is `.137`). Its digits are 3.
pub const SQLSERVER_DATETIME: u32 = 1 << 16;
/// SQL Server's `smalldatetime` (`timestamp(smalldatetime)`): rounded to the
/// minute, up from 29.999 seconds. Its digits are 0.
pub const SQLSERVER_SMALLDATETIME: u32 = 2 << 16;
/// A [`TextTypmod::Precision`] flag of a `bigint` or a text column: declared
/// as one of the catalogues' types, whose oid the low bits are.
const CATALOGUE_TYPE: u32 = 1 << 28;

/// Set once a column of such a type is met. Asked before a statement is read
/// for one, as few databases have any.
static CATALOGUE_COLUMNS: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// The same for a column of `regclass` or one of its kin.
static REG_COLUMNS: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// The same for a column declared `character(n)`.
static PADDED_COLUMNS: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Whether some table may have a column declared `character(n)`.
pub(crate) fn has_padded_columns() -> bool {
    PADDED_COLUMNS.load(std::sync::atomic::Ordering::Relaxed)
}

/// Whether some table may have a column declared `oid`, `name` or `"char"`.
pub(crate) fn has_catalogue_columns() -> bool {
    CATALOGUE_COLUMNS.load(std::sync::atomic::Ordering::Relaxed)
}

/// Whether some table may have a column of `regclass` or one of its kin.
pub(crate) fn has_reg_columns() -> bool {
    REG_COLUMNS.load(std::sync::atomic::Ordering::Relaxed)
}

/// The types of a named object's oid a column may have, each with its own
/// oid. The other four name objects whose oids PostgreSQL does not keep from
/// one release to the next.
pub(crate) const REG_COLUMN_TYPES: [(&str, u32); 6] =
    [("regclass", 2205), ("regtype", 2206), ("regproc", 24), ("regprocedure", 2202), ("regrole", 4096), ("regnamespace", 4089)];

/// The one of [`REG_COLUMN_TYPES`] whose oid is `oid`.
pub(crate) fn reg_name(oid: u32) -> Option<&'static str> {
    REG_COLUMN_TYPES.iter().find(|(_, of)| *of == oid).map(|(name, _)| *name)
}

/// The type `field` was declared as, when that is one of [`REG_COLUMN_TYPES`].
pub(crate) fn reg_type_of(field: &crate::core::row::schema::SchemaField) -> Option<&'static str> {
    if !has_reg_columns() { None } else { catalogue_type_of(field).and_then(reg_name) }
}

/// The same of a declaration that has no field yet.
pub(crate) fn reg_type_in(typmod: Option<TextTypmod>) -> Option<&'static str> {
    match typmod {
        Some(TextTypmod::Precision(p)) if p & CATALOGUE_TYPE != 0 => reg_name(p & !CATALOGUE_TYPE),
        _ => None,
    }
}

/// The mark of a column declared `oid`, `regclass` or one of its kin, held in
/// a `bigint`, or `name` or `"char"`, held in a text: by it the column is
/// described as what it was declared. `None` for any other type.
pub(crate) fn parse_catalogue_type(declared: &str) -> Option<TextTypmod> {
    let text = declared.trim();
    let bare = match text.get(..11) {
        Some(schema) if schema.eq_ignore_ascii_case("pg_catalog.") => &text[11..],
        _ => text,
    };
    let oid = match bare {
        t if t.eq_ignore_ascii_case("oid") => 26,
        t if t.eq_ignore_ascii_case("name") => 19,
        "\"char\"" => 18,
        t => REG_COLUMN_TYPES.iter().find(|(name, _)| t.eq_ignore_ascii_case(name))?.1,
    };
    Some(TextTypmod::Precision(CATALOGUE_TYPE | oid))
}

/// The oid of the type `field` was declared as, when that is `oid`, `name`,
/// `"char"` or one of [`REG_COLUMN_TYPES`].
pub(crate) fn catalogue_type_of(field: &crate::core::row::schema::SchemaField) -> Option<u32> {
    use crate::core::db_type::DbType;
    match field.text_typmod() {
        Some(TextTypmod::Precision(p)) if p & CATALOGUE_TYPE != 0 => match (&field.db_type, p & !CATALOGUE_TYPE) {
            (DbType::I64, ty) if ty == 26 || reg_name(ty).is_some() => Some(ty),
            (DbType::STRING, ty @ (18 | 19)) => Some(ty),
            _ => None,
        },
        _ => None,
    }
}

/// The bytes a `name` has room for, one less than its 64.
const NAME_BYTES: usize = 63;

/// A text for a column declared `name`, when it is longer than one: cut, as
/// PostgreSQL cuts it, before the character that does not fit.
fn name_bytes(bytes: &[u8]) -> Option<Vec<u8>> {
    if bytes.len() <= NAME_BYTES {
        return None;
    }
    let end = (0..=NAME_BYTES).rev().find(|at| bytes[*at] & 0xC0 != 0x80)?;
    Some(bytes[..end].to_vec())
}

/// A text for a column declared `"char"`, when it is longer than one: its
/// first byte, one that is no ASCII written as PostgreSQL shows it, `\303`.
fn char_bytes(bytes: &[u8]) -> Option<Vec<u8>> {
    let octal = |b: &u8| (b'0'..=b'7').contains(b);
    match bytes {
        [] => None,
        [first, ..] if *first >= 0x80 => Some(format!("\\{first:03o}").into_bytes()),
        [b'\\', a @ b'0'..=b'3', b, c] if octal(b) && octal(c) => {
            let byte = (a - b'0') << 6 | (b - b'0') << 3 | (c - b'0');
            match byte {
                0 => Some(Vec::new()),
                0x80.. => None,
                _ => Some(vec![byte]),
            }
        }
        [_] => None,
        [first, ..] => Some(vec![*first]),
    }
}

/// The eight bytes of a value for a column declared `oid`: PostgreSQL counts
/// one below zero from the top of 32 bits, and has none past them.
fn oid_bytes(bytes: &[u8]) -> Result<Option<Vec<u8>>, String> {
    let Ok(raw) = <[u8; 8]>::try_from(bytes) else { return Ok(None) };
    let value = i64::from_le_bytes(raw);
    if u32::try_from(value).is_ok() {
        return Ok(None);
    }
    match i32::try_from(value) {
        Ok(below) => Ok(Some(i64::from(below as u32).to_le_bytes().to_vec())),
        Err(_) => Err("OID out of range".to_string()),
    }
}

/// A timestamp's microseconds (on any epoch a whole minute apart from the
/// Unix one) as SQL Server's `datetime` or `smalldatetime` keeps them, per
/// the [`SQLSERVER_DATETIME`] / [`SQLSERVER_SMALLDATETIME`] flag in
/// `precision`; `None` when it has neither.
pub fn round_sqlserver_micros(micros: i64, precision: u32) -> Option<i64> {
    if precision & SQLSERVER_DATETIME != 0 {
        let (second, fraction) = (micros.div_euclid(1_000_000), micros.rem_euclid(1_000_000));
        // To the nearest 1/300 s tick, then the tick's whole milliseconds as
        // the parameter path keeps them (`pgwire::tds`): .xx0, .xx3, .xx7.
        let ticks = (fraction * 300 + 500_000) / 1_000_000;
        let millis = (ticks * 10_000 + 1_500) / 3_000;
        return Some(second * 1_000_000 + millis * 1_000);
    }
    if precision & SQLSERVER_SMALLDATETIME != 0 {
        let (minute, rest) = (micros.div_euclid(60_000_000), micros.rem_euclid(60_000_000));
        let minute = if rest >= 29_999_000 { minute + 1 } else { minute };
        return Some(minute * 60_000_000);
    }
    None
}

/// `interval <fields> [(p)]` and `interval <fields> second(p)`: the column's
/// precision with its field restriction above it. `None` for anything else,
/// an `interval(p)` without fields among it (read as every other type's
/// precision is), and fields this does not know (left unrestricted, as
/// before).
fn parse_interval_fields(text: &str) -> Option<Result<TextTypmod, String>> {
    let lower = text.to_ascii_lowercase();
    let rest = lower.strip_prefix("interval")?;
    if !rest.starts_with(|c: char| c.is_whitespace()) {
        return None;
    }
    let (words, digits) = match (rest.find('('), rest.find(')')) {
        (Some(open), Some(close)) if close > open => {
            (format!("{} {}", &rest[..open], &rest[close + 1..]), Some(rest[open + 1..close].trim().to_string()))
        }
        _ => (rest.to_string(), None),
    };
    let words: Vec<&str> = words.split_whitespace().collect();
    let range = match words.as_slice() {
        ["year"] => 1,
        ["month"] => 2,
        ["day"] => 3,
        ["hour"] => 4,
        ["minute"] => 5,
        ["second"] => 6,
        ["year", "to", "month"] => 7,
        ["day", "to", "hour"] => 8,
        ["day", "to", "minute"] => 9,
        ["day", "to", "second"] => 10,
        ["hour", "to", "minute"] => 11,
        ["hour", "to", "second"] => 12,
        ["minute", "to", "second"] => 13,
        _ => return None,
    };
    let precision = match digits.as_deref().map(str::parse::<i64>) {
        None => 6,
        Some(Ok(p)) if p < 0 => return Some(Err(format!("interval({p}) precision must not be negative"))),
        Some(Ok(p)) => p.min(6) as u32,
        Some(Err(_)) => return Some(Err(format!("invalid type modifier '{}'", digits.unwrap_or_default()))),
    };
    Some(Ok(TextTypmod::Precision(precision | (range << INTERVAL_FIELDS_SHIFT))))
}

/// `value`, a literal written for `field`, with the units an `interval
/// <fields>` column gives it: `'5'` is five hours in an `interval hour` one.
/// It was read as five seconds and cut to none.
pub(crate) fn in_declared_fields<'a>(value: &'a str, field: &crate::core::row::schema::SchemaField) -> std::borrow::Cow<'a, str> {
    use crate::core::pg_types::{encode_interval, format_interval, parse_interval, parse_interval_in};
    use std::borrow::Cow;
    let written = value.trim();
    if field.db_type != crate::core::db_type::DbType::INTERVAL || !(written.starts_with('\'') && written.ends_with('\'')) {
        return Cow::Borrowed(value);
    }
    let Some(TextTypmod::Precision(p)) = field.text_typmod() else { return Cow::Borrowed(value) };
    let range = p >> INTERVAL_FIELDS_SHIFT;
    if range == 0 {
        return Cow::Borrowed(value);
    }
    let text = crate::core::value_codec::unquote_sql(written);
    match parse_interval_in(&text, range) {
        Ok(read) if parse_interval(&text) != Some(read) => match format_interval(&encode_interval(read)) {
            Some(said) => Cow::Owned(format!("'{said}'")),
            None => Cow::Borrowed(value),
        },
        _ => Cow::Borrowed(value),
    }
}

/// `iv` cut to the fields `range` keeps, as PostgreSQL's assignment to
/// `interval <fields>` cuts it (`AdjustIntervalForTypmod`): the parts below
/// the last field dropped, toward zero. Seconds are left to the precision.
fn restrict_interval_fields(iv: &mut crate::core::pg_types::Interval, range: u32) {
    const HOUR: i64 = 3_600_000_000;
    const MINUTE: i64 = 60_000_000;
    match range {
        // YEAR
        1 => {
            iv.months = iv.months / 12 * 12;
            iv.days = 0;
            iv.micros = 0;
        }
        // MONTH, YEAR TO MONTH
        2 | 7 => {
            iv.days = 0;
            iv.micros = 0;
        }
        // DAY
        3 => iv.micros = 0,
        // HOUR, DAY TO HOUR
        4 | 8 => iv.micros = iv.micros / HOUR * HOUR,
        // MINUTE, DAY TO MINUTE, HOUR TO MINUTE
        5 | 9 | 11 => iv.micros = iv.micros / MINUTE * MINUTE,
        _ => {}
    }
}

/// The fractional-second precision a declared time type, as written, gives
/// its column: `timestamp(0)`, `timestamp(3) with time zone`, `timestamptz(2)`,
/// `time(1)`, `timetz(2)`, `interval(0)`. `None` without a modifier and for
/// six or more (the type's own precision, nothing to round).
pub fn parse_time_precision(declared: &str) -> Option<Result<TextTypmod, String>> {
    let text = declared.trim();
    // `timestamp(0)[]` is an array, whose element type and modifier
    // `parse_array_element` reads. Claimed here first, the column took the
    // scalar's precision and was left an untyped array of text.
    if array_base(text).is_some() {
        return None;
    }
    if let Some(fields) = parse_interval_fields(text) {
        return Some(fields);
    }
    let open = text.find('(')?;
    let close = text[open..].find(')')? + open;
    let base = text[..open].trim().to_ascii_lowercase();
    if !matches!(base.as_str(), "timestamp" | "timestamptz" | "time" | "timetz" | "interval") {
        return None;
    }
    let digits = text[open + 1..close].trim();
    // The TDS front end's `datetime` and `smalldatetime` (no PostgreSQL
    // spelling: a word there is PostgreSQL's "invalid type modifier").
    if base == "timestamp" && text[close + 1..].trim().is_empty() {
        if digits.eq_ignore_ascii_case("datetime") {
            return Some(Ok(TextTypmod::Precision(3 | SQLSERVER_DATETIME)));
        }
        if digits.eq_ignore_ascii_case("smalldatetime") {
            return Some(Ok(TextTypmod::Precision(SQLSERVER_SMALLDATETIME)));
        }
    }
    match digits.parse::<i64>() {
        Ok(p) if p < 0 => Some(Err(format!("{base}({p}) precision must not be negative"))),
        Ok(p) if p >= 6 => None,
        Ok(p) => Some(Ok(TextTypmod::Precision(p as u32))),
        Err(_) => Some(Err(format!("invalid type modifier '{digits}'"))),
    }
}

/// The length a declared type, as written, gives a bit string column:
/// `bit(3)`, `bit varying(3)`, `varbit(3)`. `None` for any other type, and for
/// one of these without a length: `bit varying` has none, and a bare `bit`,
/// which PostgreSQL reads as `bit(1)`, is what every older dump of this server
/// wrote for `bit(n)`, so it still takes any length.
pub fn parse_bit_typmod(declared: &str) -> Option<Result<TextTypmod, String>> {
    let text = declared.trim();
    let open = text.find('(')?;
    let mut words = text[..open].split_whitespace();
    let first = words.next()?;
    let name = match words.next() {
        None if first.eq_ignore_ascii_case("bit") => "bit",
        None if first.eq_ignore_ascii_case("varbit") => "varbit",
        Some(w) if first.eq_ignore_ascii_case("bit") && w.eq_ignore_ascii_case("varying") && words.next().is_none() => "varbit",
        _ => return None,
    };
    let digits = text[open + 1..].strip_suffix(')')?.trim();
    Some(match digits.parse::<i64>() {
        Ok(n) if n < 1 => Err(format!("length for type {name} must be at least 1")),
        Ok(n) if n > i64::from(MAX_BIT_LENGTH) => Err(format!("length for type {name} cannot exceed {MAX_BIT_LENGTH}")),
        Ok(n) => Ok(TextTypmod::Bits(n as u32)),
        Err(_) => Err(format!("invalid type modifier '{digits}'")),
    })
}

/// The type `ty` as a cast that keeps every bit names it. PostgreSQL takes no
/// length for a function's argument, result or variable from its type, and
/// a cast to a bare `bit` is one to `bit(1)`.
pub fn without_bit_length(ty: &str) -> &str {
    let name = ty.trim();
    if name.eq_ignore_ascii_case("bit") {
        "\"bit\""
    } else if name.eq_ignore_ascii_case("bit[]") {
        "\"bit\"[]"
    } else {
        ty
    }
}

/// `text` blank-padded to `n` characters (PostgreSQL counts characters, not
/// bytes).
pub fn pad_to(text: &str, n: u32) -> std::borrow::Cow<'_, str> {
    let have = text.chars().count();
    if have >= n as usize {
        return std::borrow::Cow::Borrowed(text);
    }
    let mut out = String::with_capacity(text.len() + n as usize - have);
    out.push_str(text);
    out.extend(std::iter::repeat_n(' ', n as usize - have));
    std::borrow::Cow::Owned(out)
}

/// Whether `text` holds more than `n` characters.
fn exceeds(text: &str, n: u32) -> bool {
    char_boundary(text, n).is_some()
}

/// The byte offset of character `n` of `text`, when it has more than `n`.
fn char_boundary(text: &str, n: u32) -> Option<usize> {
    if text.len() <= n as usize {
        return None;
    }
    text.char_indices().nth(n as usize).map(|(at, _)| at)
}

/// The length a marker record carries: `None` for one an older binary wrote
/// (no length), `Some(0)` for a bare `bpchar`.
fn marker_length(m: &TypeModifier) -> Option<u32> {
    let stored = u32::from(m.precision) | (u32::from(m.scale) << 16);
    match stored {
        0 => None,
        BPCHAR_UNBOUNDED => Some(0),
        n => Some(n),
    }
}

/// The record marking `column` as `character(n)` with no length, as a binary
/// that kept none wrote it. Kept for the tests that build such a table.
pub fn bpchar_marker(column: &str) -> TypeModifier {
    TypeModifier { column: format!("{BPCHAR_MARKER}{column}"), precision: 0, scale: 0, is_deleted: false }
}

/// The record retiring `column`'s `character(n)` marker: what `DROP COLUMN`,
/// `ALTER COLUMN … TYPE` to another type and a re-`ADD` under another type
/// leave, so a later check on a column of that name is judged by the
/// column's own type, not by the one a former column of the name had.
pub fn bpchar_marker_retired(column: &str) -> TypeModifier {
    TypeModifier { is_deleted: true, ..bpchar_marker(column) }
}

/// The record retiring `column`'s `character varying(n)` marker.
pub fn varchar_marker_retired(column: &str) -> TypeModifier {
    TypeModifier { column: format!("{VARCHAR_MARKER}{column}"), precision: 0, scale: 0, is_deleted: true }
}

/// The live marker of `prefix` for `column`: the last record of the key,
/// unless that is a tombstone, as the sidecar is read (`load`).
fn live_marker<'a>(prefix: &str, column: &str, modifiers: &'a [TypeModifier]) -> Option<&'a TypeModifier> {
    modifiers
        .iter()
        .rev()
        .find(|m| m.column.strip_prefix(prefix).is_some_and(|c| c.eq_ignore_ascii_case(column)))
        .filter(|m| !m.is_deleted)
}

/// The declared length `modifiers` record for `column`, when its type has
/// one this engine enforces. A `character(n)` column an older binary created
/// has none (see [`is_legacy_bpchar`]).
pub fn text_typmod_of(column: &str, modifiers: &[TypeModifier]) -> Option<TextTypmod> {
    if let Some(m) = live_marker(ELEMENT_MARKER, column, modifiers) {
        let stored = u32::from(m.precision) | (u32::from(m.scale) << 16);
        return stored.checked_sub(1).map(TextTypmod::Element);
    }
    if let Some(m) = live_marker(BPCHAR_MARKER, column, modifiers) {
        return marker_length(m).map(TextTypmod::Bpchar);
    }
    if let Some(m) = live_marker(PRECISION_MARKER, column, modifiers) {
        let stored = u32::from(m.precision) | (u32::from(m.scale) << 16);
        return stored.checked_sub(1).map(precision_or_bits);
    }
    live_marker(VARCHAR_MARKER, column, modifiers)
        .and_then(marker_length)
        .map(TextTypmod::Varchar)
}

/// Whether `column` is a `character(n)` column an older binary created: it
/// stored the values as text, as written, and kept no length, so it keeps
/// text semantics (and its checks stay unenforced) until `ALTER COLUMN …
/// TYPE character(n)` converts it.
pub fn is_legacy_bpchar(column: &str, modifiers: &[TypeModifier]) -> bool {
    live_marker(BPCHAR_MARKER, column, modifiers).is_some_and(|m| marker_length(m).is_none())
}

/// Whether `modifiers` mark `column` as `character(n)`, with a length or not.
pub fn is_marked_bpchar(column: &str, modifiers: &[TypeModifier]) -> bool {
    live_marker(BPCHAR_MARKER, column, modifiers).is_some()
}

/// The columns `modifiers` mark as `character(n)` an older binary created
/// ([`is_legacy_bpchar`]).
pub fn legacy_bpchar_columns(modifiers: &[TypeModifier]) -> Vec<String> {
    modifiers
        .iter()
        .filter(|m| !m.is_deleted && marker_length(m).is_none())
        .filter_map(|m| m.column.strip_prefix(BPCHAR_MARKER).map(str::to_string))
        .collect()
}

/// The records that give `column` the declared text length `typmod` (none
/// for any other type): its marker, and the retirement of a marker of the
/// other kind a former type, or a former column of the name, left.
pub fn text_typmod_records(column: &str, typmod: Option<TextTypmod>, modifiers: &[TypeModifier]) -> Vec<TypeModifier> {
    let mut out = Vec::new();
    let bpchar_now = matches!(typmod, Some(TextTypmod::Bpchar(_)));
    let varchar_now = matches!(typmod, Some(TextTypmod::Varchar(_)));
    let precision_now = matches!(typmod, Some(TextTypmod::Precision(_) | TextTypmod::Bits(_)));
    let element_now = matches!(typmod, Some(TextTypmod::Element(_)));
    if !element_now && live_marker(ELEMENT_MARKER, column, modifiers).is_some() {
        out.push(TypeModifier { column: format!("{ELEMENT_MARKER}{column}"), precision: 0, scale: 0, is_deleted: true });
    }
    if !bpchar_now && live_marker(BPCHAR_MARKER, column, modifiers).is_some() {
        out.push(bpchar_marker_retired(column));
    }
    if !varchar_now && live_marker(VARCHAR_MARKER, column, modifiers).is_some() {
        out.push(varchar_marker_retired(column));
    }
    if !precision_now && live_marker(PRECISION_MARKER, column, modifiers).is_some() {
        out.push(TypeModifier { column: format!("{PRECISION_MARKER}{column}"), precision: 0, scale: 0, is_deleted: true });
    }
    if let Some(t) = typmod {
        out.push(t.marker(column));
    }
    out
}

/// Whether a declared type, as written (`CHAR(3)`, `character`, `bpchar`,
/// `char`), is `character(n)`; `character varying` is not.
pub fn is_bpchar_type(declared: &str) -> bool {
    matches!(parse_text_typmod(declared), Some(Ok(TextTypmod::Bpchar(_))))
}

/// The length a declared type, as written, gives a text column:
/// `character(3)`, `char`, `nchar(2)`, `bpchar` (no length), `varchar(10)`,
/// `character varying(3)`, `varchar` (no length). `None` for any other type
/// and an array of either.
pub fn parse_text_typmod(declared: &str) -> Option<Result<TextTypmod, String>> {
    let text = declared.trim();
    // (`"char"` is a type of its own, `parse_catalogue_type`.)
    if text.contains('[') || text == "\"char\"" {
        return None;
    }
    let (name, args) = match text.find('(') {
        Some(open) => {
            let close = text.rfind(')')?;
            if close < open || !text[close + 1..].trim().is_empty() {
                return None;
            }
            (&text[..open], Some(&text[open + 1..close]))
        }
        None => (text, None),
    };
    let words: Vec<String> = name.split_whitespace().map(|w| w.trim_matches('"').to_ascii_lowercase()).collect();
    let words: Vec<&str> = words.iter().map(String::as_str).collect();
    let varying = match words.as_slice() {
        ["varchar"] | ["character", "varying"] | ["char", "varying"] | ["nvarchar"]
        | ["national", "character", "varying"] | ["national", "char", "varying"] => true,
        ["bpchar"] | ["char"] | ["character"] | ["nchar"] | ["national", "character"] | ["national", "char"] => false,
        _ => return None,
    };
    let length = match args {
        None => None,
        Some(a) => {
            let a = a.trim();
            match a.parse::<i64>() {
                Ok(n) if n < 1 => {
                    return Some(Err(format!(
                        "length for type {} must be at least 1",
                        if varying { "varchar" } else { "char" }
                    )));
                }
                Ok(n) if n > i64::from(MAX_TEXT_LENGTH) => {
                    return Some(Err(format!(
                        "length for type {} cannot exceed {}",
                        if varying { "varchar" } else { "char" },
                        MAX_TEXT_LENGTH
                    )));
                }
                Ok(n) => Some(n as u32),
                Err(_) => return Some(Err(format!("invalid type modifier '{a}'"))),
            }
        }
    };
    Some(Ok(match (varying, length) {
        (true, Some(n)) => TextTypmod::Varchar(n),
        // Recorded with no length: text that compares blank-padded with
        // `character(n)`, where text compares exactly.
        (true, None) => TextTypmod::Varchar(0),
        (false, Some(n)) => TextTypmod::Bpchar(n),
        // `character` alone is `character(1)`; `bpchar` alone has no length.
        (false, None) if words == ["bpchar"] => TextTypmod::Bpchar(0),
        (false, None) => TextTypmod::Bpchar(1),
    }))
}

/// The scale a decimal column stores at.
///
/// An unrecorded column keeps the engine's default, which is what its rows were
/// written with.
pub fn scale_of(column: &str, modifiers: &[TypeModifier]) -> u16 {
    modifiers
        .iter()
        .find(|m| m.column.eq_ignore_ascii_case(column) && !m.is_deleted)
        .map(|m| m.scale)
        .unwrap_or(DEFAULT_DECIMAL_SCALE)
}

/// The precision a column declared, when it declared one.
pub fn precision_of(column: &str, modifiers: &[TypeModifier]) -> Option<u32> {
    modifiers
        .iter()
        .find(|m| m.column.eq_ignore_ascii_case(column) && !m.is_deleted)
        .map(|m| m.precision as u32)
}

/// Splits `NUMERIC(38, 16)` into its precision and scale.
///
/// Returns `None` when the type carries no modifier, which is the ordinary
/// case and means the column keeps the default scale.
///
/// A declaration sixteen bytes of units do not hold keeps each value at its
/// own scale (`numeric_keeps_own_scale`).
pub fn parse_numeric_modifier(declared: &str) -> Option<Result<(u16, u16), String>> {
    parse_numeric_modifier_within(declared, 1000)
}

/// [`parse_numeric_modifier`] for a cast, which keeps no column: PostgreSQL's
/// own limits, a precision of 1 to 1000 (`numeric_wide`).
pub fn parse_numeric_cast_modifier(declared: &str) -> Option<Result<(u16, u16), String>> {
    let parsed = parse_numeric_modifier_within(declared, 1000)?;
    Some(parsed.and_then(|(p, s)| {
        if p == 0 || p > 1000 {
            Err(format!("NUMERIC precision {p} must be between 1 and 1000"))
        } else {
            Ok((p, s))
        }
    }))
}

fn parse_numeric_modifier_within(declared: &str, max_scale: u16) -> Option<Result<(u16, u16), String>> {
    let text = declared.trim();
    let open = text.find('(')?;
    let close = text.rfind(')')?;
    if close < open {
        return None;
    }
    let name = text[..open].trim().to_ascii_uppercase();
    if !matches!(name.as_str(), "NUMERIC" | "DECIMAL") {
        return None;
    }

    let mut parts = text[open + 1..close].split(',');
    let precision = parts.next()?.trim().parse::<u16>().ok()?;
    let scale = match parts.next() {
        Some(s) => match s.trim().parse::<u16>() {
            Ok(v) => v,
            // PostgreSQL 15 on rounds to tens, hundreds …: no column here does.
            Err(_) if s.trim().parse::<i32>().is_ok_and(|v| (-1000..0).contains(&v)) => {
                return Some(Err(format!("a negative NUMERIC scale ({}) is not supported yet", s.trim())));
            }
            Err(_) => return Some(Err(format!("'{}' is not a scale", s.trim()))),
        },
        // `NUMERIC(10)` means ten digits and no fractional part.
        None => 0,
    };
    if parts.next().is_some() {
        return Some(Err(format!("'{}' has too many type modifiers", text)));
    }
    if !(1..=1000).contains(&precision) {
        return Some(Err(format!("NUMERIC precision {precision} must be between 1 and 1000")));
    }
    if scale > max_scale {
        return Some(Err(format!("NUMERIC scale {scale} must be between -1000 and {max_scale}")));
    }
    Some(Ok((precision, scale)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_element_modifier_round_trips_through_its_typmod() {
        use crate::core::db_type::DbType;
        let element = |t: &str| match parse_array_element(t) {
            Some(TextTypmod::Element(raw)) => (DbType::from_byte(element_code(raw)), element_modifier(raw)),
            other => panic!("{t}: {other:?}"),
        };
        assert_eq!(element("numeric(10,2)[]"), (DbType::DECIMAL, Some(ElementModifier::Numeric { precision: 10, scale: 2 })));
        assert_eq!(element("numeric(1000,30)[]"), (DbType::DECIMAL, Some(ElementModifier::Numeric { precision: 1000, scale: 30 })));
        assert_eq!(element("decimal(4)[]"), (DbType::DECIMAL, Some(ElementModifier::Numeric { precision: 4, scale: 0 })));
        assert_eq!(element("varchar(5)[]"), (DbType::STRING, Some(ElementModifier::Varchar(5))));
        assert_eq!(element("character(3) ARRAY"), (DbType::STRING, Some(ElementModifier::Bpchar(3))));
        assert_eq!(element("timestamp(0)[]").1, Some(ElementModifier::Precision(0)));
        assert_eq!(element("timestamp(3) with time zone[]"), (DbType::DATETIME, Some(ElementModifier::Precision(3))));
        assert_eq!(element("int[]"), (DbType::I32, None));
        assert_eq!(element("jsonb[]"), (DbType::JSONB, None));
        assert_eq!(element("json[]"), (DbType::JSONTEXT, None));
        // The code alone, as every array typed before modifiers were kept.
        assert!(matches!(parse_array_element("int[]"), Some(TextTypmod::Element(c)) if c == u32::from(DbType::I32.to_byte())));
        // Text with no length stays the untyped array.
        assert_eq!(parse_array_element("text[]"), None);
        assert_eq!(parse_array_element("varchar[]"), None);
        // And every typmod still packs into a field's four bytes.
        for t in ["numeric(1000,30)[]", "varchar(524286)[]", "timestamp(5)[]"] {
            let typmod = parse_array_element(t).unwrap();
            assert_eq!(PackedTypmod::pack(typmod).map(PackedTypmod::unpack), Some(typmod), "{t}");
        }
        // Past what the value holds: no modifier kept, so no typed column.
        assert_eq!(parse_array_element("varchar(600000)[]"), None);
        // `timestamp(0)[]` is the array's, not a scalar precision.
        assert!(parse_time_precision("timestamp(0)[]").is_none());
    }

    #[test]
    fn every_array_spelling_names_its_element_type() {
        for spelled in ["integer[]", "integer[][]", "integer [3]", "integer[3][4]", "integer ARRAY", "integer array[3]", "INTEGER ARRAY [ ]"] {
            assert!(array_base(spelled).is_some_and(|b| b.trim().eq_ignore_ascii_case("integer")), "{spelled}");
            assert_eq!(parse_array_element(spelled), parse_array_element("int[]"), "{spelled}");
        }
        assert_eq!(array_base("numeric(10,2)[]"), Some("numeric(10,2)"));
        assert_eq!(array_base("double precision[][]"), Some("double precision"));
        for not_one in ["integer", "integer[x]", "ARRAY", "[]", "integer ARRAY[][]", "integerARRAY", "int[-1]"] {
            assert_eq!(array_base(not_one), None, "{not_one}");
        }
    }

    #[test]
    fn a_record_round_trips() {
        let entry = TypeModifier {
            column: "quantity".to_string(),
            precision: 38,
            scale: 16,
            is_deleted: false,
        };
        let decoded = TypeModifier::from_vec(&entry.into_vec()).expect("decodes");
        assert_eq!(decoded, entry);
    }

    #[test]
    fn a_declared_modifier_is_read() {
        assert_eq!(
            parse_numeric_modifier("NUMERIC(38, 16)"),
            Some(Ok((38, 16)))
        );
        assert_eq!(parse_numeric_modifier("numeric(10,2)"), Some(Ok((10, 2))));
        // No fractional part declared means none.
        assert_eq!(parse_numeric_modifier("DECIMAL(10)"), Some(Ok((10, 0))));
        // No modifier at all is not an error; the column keeps the default.
        assert!(parse_numeric_modifier("NUMERIC").is_none());
        assert!(parse_numeric_modifier("INT").is_none());
    }

    #[test]
    fn an_impossible_modifier_is_refused() {
        // Refused rather than clamped: storing fewer places than the column
        // declares would round every value on the way in and report success.
        assert!(parse_numeric_modifier("NUMERIC(4, 1001)").unwrap().is_err());
        assert!(parse_numeric_modifier("NUMERIC(4, -2)").unwrap().is_err());
        // Kept at each value's own scale, where the units have no room.
        for (declared, own) in [("NUMERIC(38, 37)", true), ("NUMERIC(4, 6)", true), ("NUMERIC(39, 2)", true), ("NUMERIC(38, 30)", false)] {
            let parsed = parse_numeric_modifier(declared).unwrap().unwrap();
            assert_eq!(numeric_keeps_own_scale(Some(parsed)), own, "{declared}");
        }
    }

    /// PostgreSQL 17's assignment and explicit-cast rules for `character(n)`
    /// and `character varying(n)`, and the stored form: no trailing spaces.
    #[test]
    fn a_text_length_is_held_as_postgresql_holds_it() {
        let c3 = TextTypmod::Bpchar(3);
        let v3 = TextTypmod::Varchar(3);
        // Assignment: past the length only spaces may be cut.
        assert_eq!(c3.assign("b"), Ok("b"));
        assert_eq!(c3.assign("b  "), Ok("b"));
        assert_eq!(c3.assign("abc     "), Ok("abc"));
        assert_eq!(c3.assign(" a"), Ok(" a"));
        assert_eq!(c3.assign("   "), Ok(""));
        assert!(c3.assign("abcd").unwrap_err().contains("character(3)"));
        assert!(c3.assign("ab c").is_err());
        assert_eq!(v3.assign("ab   "), Ok("ab "));
        assert_eq!(v3.assign("abc"), Ok("abc"));
        assert!(v3.assign("abcd").unwrap_err().contains("character varying(3)"));
        // Characters, not bytes.
        assert_eq!(TextTypmod::Bpchar(2).assign("éü "), Ok("éü"));
        assert!(TextTypmod::Varchar(1).assign("éü").is_err());
        // An explicit cast cuts and never fails.
        assert_eq!(v3.cast("abcd"), "abc");
        assert_eq!(TextTypmod::Bpchar(2).cast("abcd"), "ab");
        assert_eq!(c3.cast("ab  "), "ab");
        assert_eq!(TextTypmod::Bpchar(0).cast("ab  "), "ab");
        // Shown padded to the length.
        assert_eq!(c3.pad("b"), "b  ");
        assert_eq!(c3.pad(""), "   ");
        assert_eq!(TextTypmod::Bpchar(2).pad("é"), "é ");
        assert_eq!(TextTypmod::Bpchar(0).pad("b"), "b");
        assert_eq!(c3.wire_typmod(), 7);
        assert_eq!(TextTypmod::Bpchar(0).wire_typmod(), -1);
    }

    #[test]
    fn a_declared_text_length_is_read_from_the_type_as_written() {
        let read = |t: &str| parse_text_typmod(t).map(|r| r.map_err(|_| ()));
        assert_eq!(read("CHAR(3)"), Some(Ok(TextTypmod::Bpchar(3))));
        assert_eq!(read("character(10)"), Some(Ok(TextTypmod::Bpchar(10))));
        assert_eq!(read("char"), Some(Ok(TextTypmod::Bpchar(1))));
        assert_eq!(read("CHARACTER"), Some(Ok(TextTypmod::Bpchar(1))));
        assert_eq!(read("nchar(2)"), Some(Ok(TextTypmod::Bpchar(2))));
        assert_eq!(read("bpchar"), Some(Ok(TextTypmod::Bpchar(0))));
        assert_eq!(read("bpchar(4)"), Some(Ok(TextTypmod::Bpchar(4))));
        assert_eq!(read("varchar(5)"), Some(Ok(TextTypmod::Varchar(5))));
        assert_eq!(read("character varying(3)"), Some(Ok(TextTypmod::Varchar(3))));
        assert_eq!(read("CHARACTER  VARYING ( 3 )"), Some(Ok(TextTypmod::Varchar(3))));
        assert_eq!(read("varchar"), Some(Ok(TextTypmod::Varchar(0))));
        let bits = |t: &str| parse_bit_typmod(t).map(|r| r.map_err(|_| ()));
        for t in ["bit(3)", "BIT (3)", "bit varying(3)", "BIT  VARYING ( 3 )", "varbit(3)"] {
            assert_eq!(bits(t), Some(Ok(TextTypmod::Bits(3))), "{t}");
        }
        for t in ["bit", "\"bit\"", "varbit", "bit varying", "bit(3)[]", "bitter(3)", "varchar(3)"] {
            assert_eq!(bits(t), None, "{t}");
        }
        for t in ["bit(0)", "varbit(83886081)", "bit(-1)", "bit(a)"] {
            assert_eq!(bits(t), Some(Err(())), "{t}");
        }
        assert_eq!(read("text"), None);
        assert_eq!(read("char(3)[]"), None);
        assert_eq!(read("char(0)"), Some(Err(())));
        assert_eq!(read("varchar(10485761)"), Some(Err(())));
        assert_eq!(read("char(x)"), Some(Err(())));
    }

    /// The marker carries the length; one with none is an older binary's,
    /// read as no length (the column keeps text semantics).
    #[test]
    fn a_text_length_round_trips_through_its_marker() {
        for t in [
            TextTypmod::Bpchar(1),
            TextTypmod::Bpchar(0),
            TextTypmod::Bpchar(70_000),
            TextTypmod::Varchar(255),
            TextTypmod::Precision(6 | (13 << INTERVAL_FIELDS_SHIFT)),
            TextTypmod::Precision(SQLSERVER_SMALLDATETIME),
            TextTypmod::Bits(1),
            TextTypmod::Bits(MAX_BIT_LENGTH),
        ] {
            assert_eq!(PackedTypmod::pack(t).map(PackedTypmod::unpack), Some(t));
            let record = TypeModifier::from_vec(&t.marker("naïve col").into_vec()).expect("decodes");
            assert_eq!(text_typmod_of("naïve col", &[record]), Some(t), "{t:?}");
        }
        let legacy = [bpchar_marker("k")];
        assert_eq!(text_typmod_of("k", &legacy), None);
        assert!(is_legacy_bpchar("k", &legacy));
        assert!(!is_legacy_bpchar("k", &[TextTypmod::Bpchar(3).marker("k")]));
        // The newest record of a name wins, a tombstone included.
        let changed = [TextTypmod::Bpchar(3).marker("k"), bpchar_marker_retired("k"), TextTypmod::Varchar(4).marker("k")];
        assert_eq!(text_typmod_of("k", &changed), Some(TextTypmod::Varchar(4)));
        // A marker never answers a lookup by column name.
        assert_eq!(scale_of("k", &changed), DEFAULT_DECIMAL_SCALE);
        assert_eq!(precision_of("k", &changed), None);
        // Giving a column a type retires the other kind's marker.
        let records = text_typmod_records("k", Some(TextTypmod::Bpchar(2)), &[TextTypmod::Varchar(4).marker("k")]);
        assert!(records.iter().any(|r| r.is_deleted && r.column.starts_with(VARCHAR_MARKER)));
        assert!(records.iter().any(|r| !r.is_deleted && r.column.starts_with(BPCHAR_MARKER)));
    }

    #[test]
    fn an_unrecorded_column_keeps_the_default_scale() {
        // Every decimal already on disk was written at the default; reading one
        // at a different scale would change what its digits mean.
        assert_eq!(scale_of("anything", &[]), DEFAULT_DECIMAL_SCALE);
        let recorded = [TypeModifier {
            column: "q".to_string(),
            precision: 38,
            scale: 16,
            is_deleted: false,
        }];
        assert_eq!(scale_of("q", &recorded), 16);
        assert_eq!(scale_of("other", &recorded), DEFAULT_DECIMAL_SCALE);
    }
}
