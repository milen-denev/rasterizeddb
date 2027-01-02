//! Values of PostgreSQL's type `record`: `ROW(a, b)`, `(a, b)` and a table's
//! whole row.
//!
//! A record says what it is made of: each field has its name, its type and
//! its value inside it, so its text, its binary form, its JSON and its order
//! need no catalogue. `whole_rows` writes `__rdb_record('f1', a, 'f2', b)`
//! where a statement has a row as a value, and [`make`] builds it.

use crate::core::db_type::DbType;
use crate::core::large_memory;
use crate::core::rql::expr::Value;
use std::cmp::Ordering;

/// What a relation a statement makes for itself declares a record's column
/// with. A client cannot write it: a name that starts so is the engine's.
pub(crate) const TYPE_NAME: &str = "__RDB_RECORD";

/// The most fields a row expression has, PostgreSQL's.
const MOST_FIELDS: usize = 1664;

/// What the text a record is held as begins with ([`held`]).
const HELD: &str = "record:";

struct Field<'a> {
    name: &'a str,
    db_type: DbType,
    value: Option<&'a [u8]>,
}

impl Field<'_> {
    /// As the function library reads a value.
    fn as_value(&self) -> Value {
        match self.value {
            None => Value::Null,
            Some(bytes) => Value::Data {
                bytes: bytes.to_vec(),
                // (Its blanks are in it already.)
                db_type: if matches!(self.db_type, DbType::BPCHAR(_)) { DbType::STRING } else { self.db_type.clone() },
            },
        }
    }
}

/// The record of the names and values that follow each other in `fields`.
///
/// Stored as the number of fields, then of each its type's code, its name's
/// length and the name, and its value's length and the value, `u32::MAX` for
/// NULL; the numbers little-endian.
pub(crate) fn make(fields: &[Value]) -> Result<Value, String> {
    let count = fields.len() / 2;
    if count > MOST_FIELDS {
        return Err(format!("ROW expressions can have at most {MOST_FIELDS} entries"));
    }
    let size: usize = fields.iter().map(|v| if let Value::Data { bytes, .. } = v { bytes.len() + 5 } else { 5 }).sum();
    let _room = large_memory::room_for_value(size as u64, 0)?;
    let mut out = Vec::with_capacity(size + 2);
    out.extend_from_slice(&(count as u16).to_le_bytes());
    for pair in fields.chunks_exact(2) {
        let (name, named) = match &pair[0] {
            Value::Data { bytes, db_type } => (bytes.as_slice(), db_type),
            Value::Null => (&b""[..], &DbType::STRING),
        };
        let (code, value) = match &pair[1] {
            // (Its type comes with the name, `expr::as_record_fields`.)
            Value::Null if *named != DbType::NULL => (named.to_byte(), None),
            Value::Null => (DbType::STRING.to_byte(), None),
            Value::Data { bytes, db_type } => (db_type.to_byte(), Some(bytes)),
        };
        out.push(code);
        out.extend_from_slice(&(name.len() as u32).to_le_bytes());
        out.extend_from_slice(name);
        match value {
            None => out.extend_from_slice(&u32::MAX.to_le_bytes()),
            Some(bytes) => {
                let length = u32::try_from(bytes.len()).ok().filter(|n| *n != u32::MAX).ok_or(large_memory::TOO_LONG)?;
                out.extend_from_slice(&length.to_le_bytes());
                out.extend_from_slice(bytes);
            }
        }
    }
    Ok(Value::Data { bytes: out, db_type: DbType::RECORD })
}

fn taken<'a>(raw: &mut &'a [u8], n: usize) -> Option<&'a [u8]> {
    let (head, rest) = raw.split_at_checked(n)?;
    *raw = rest;
    Some(head)
}

fn length(raw: &mut &[u8]) -> Option<u32> {
    Some(u32::from_le_bytes(taken(raw, 4)?.try_into().ok()?))
}

/// The fields of a stored record; `None` for bytes that are none.
fn fields(raw: &[u8]) -> Option<Vec<Field<'_>>> {
    let mut raw = raw;
    let count = u16::from_le_bytes(taken(&mut raw, 2)?.try_into().ok()?) as usize;
    if count > MOST_FIELDS {
        return None;
    }
    let mut out = Vec::with_capacity(count);
    for _ in 0..count {
        let code = taken(&mut raw, 1)?[0];
        // The codes `DbType::from_byte` knows; it panics on another.
        if !(1..=DbType::RECORD.to_byte()).contains(&code) && code != DbType::UNKNOWN.to_byte() {
            return None;
        }
        let name = length(&mut raw)? as usize;
        let name = std::str::from_utf8(taken(&mut raw, name)?).ok()?;
        let value = match length(&mut raw)? {
            u32::MAX => None,
            n => Some(taken(&mut raw, n as usize)?),
        };
        out.push(Field { name, db_type: DbType::from_byte(code), value });
    }
    raw.is_empty().then_some(out)
}

fn read(raw: &[u8]) -> Result<Vec<Field<'_>>, String> {
    crate::core::stack_limit::check()?;
    fields(raw).ok_or_else(|| "a record could not be read".to_string())
}

/// `(1,a)`, as PostgreSQL's `record_out` writes a record: a NULL is nothing,
/// an empty text or one with a character of the syntax in quotes.
pub(crate) fn text(raw: &[u8]) -> Result<String, String> {
    let mut out = String::from("(");
    // The quotes of a record in a record double at every level.
    let mut room = large_memory::Growth::default();
    for (i, field) in read(raw)?.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        let Some(value) = field.value else { continue };
        let shown = match field.db_type {
            DbType::RECORD => text(value)?,
            // (It has its blanks, and no length to add them to.)
            _ => crate::pgwire::format_column_text_scaled(field.db_type.clone(), value, None)
                .ok_or_else(|| "a record's field could not be read".to_string())?,
        };
        room.reach_value(out.len() as u64 + 2 * shown.len() as u64 + 3)?;
        let special = |c: char| matches!(c, '"' | '\\' | '(' | ')' | ',' | ' ' | '\t' | '\n' | '\r' | '\x0b' | '\x0c');
        if shown.is_empty() || shown.contains(special) {
            out.push('"');
            for c in shown.chars() {
                if matches!(c, '"' | '\\') {
                    out.push(c);
                }
                out.push(c);
            }
            out.push('"');
        } else {
            out.push_str(&shown);
        }
    }
    out.push(')');
    Ok(out)
}

/// PostgreSQL's binary form (`record_send`): the number of fields, then each
/// one's type and its binary form, -1 for a NULL's length.
pub(crate) fn wire(raw: &[u8]) -> Option<Vec<u8>> {
    crate::core::stack_limit::must();
    let fields = fields(raw)?;
    let mut out = Vec::with_capacity(raw.len() + 4);
    out.extend_from_slice(&(fields.len() as i32).to_be_bytes());
    for field in &fields {
        // An array is sent as its elements' type's.
        let db_type = match (&field.db_type, field.value) {
            (DbType::ARRAY, Some(value)) => {
                crate::core::value_codec::array_element_type(value).map_or(DbType::ARRAY, |t| DbType::ARRAYOF(t.to_byte()))
            }
            (db_type, _) => db_type.clone(),
        };
        out.extend_from_slice(&db_type.pg_oid().to_be_bytes());
        match field.value {
            None => out.extend_from_slice(&(-1i32).to_be_bytes()),
            Some(value) => {
                let sent = crate::pgwire::format_column_binary(db_type, value, None)?;
                out.extend_from_slice(&i32::try_from(sent.len()).ok()?.to_be_bytes());
                out.extend_from_slice(&sent);
            }
        }
    }
    Some(out)
}

/// The record as the JSON object `row_to_json` writes.
pub(crate) fn json(raw: &[u8]) -> Result<String, String> {
    let mut out = String::from("{");
    for (i, field) in read(raw)?.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str(&serde_json::to_string(field.name).map_err(|e| e.to_string())?);
        out.push(':');
        // With its offset, which the function library cannot tell it has.
        if field.db_type == DbType::DATETIME
            && let Some(us) = field.value.and_then(|v| <[u8; 8]>::try_from(v).ok()).map(i64::from_le_bytes)
        {
            let shown = crate::core::value_codec::show_timestamptz_us(us);
            out.push_str(&format!("\"{}\"", crate::core::rql::aggregate::json_timestamptz(&shown)));
            continue;
        }
        out.push_str(&crate::core::rql::pg_functions::json_of(&field.as_value())?);
    }
    out.push('}');
    Ok(out)
}

/// PostgreSQL's `record_cmp`: field by field, a NULL after every value, and
/// the one with fewer fields first. Bytes that are no record sort after every
/// record, by themselves, so that the order stays total for a sort.
pub(crate) fn order(a: &[u8], b: &[u8]) -> Ordering {
    crate::core::stack_limit::must();
    let (x, y) = match (fields(a), fields(b)) {
        (Some(x), Some(y)) => (x, y),
        (Some(_), None) => return Ordering::Less,
        (None, Some(_)) => return Ordering::Greater,
        (None, None) => return a.cmp(b),
    };
    for (x, y) in x.iter().zip(&y) {
        let order = match (x.value, y.value) {
            (None, None) => Ordering::Equal,
            (None, Some(_)) => Ordering::Greater,
            (Some(_), None) => Ordering::Less,
            (Some(v), Some(w)) if x.db_type == y.db_type => crate::core::rql::aggregate::compare_values(v, w, &x.db_type),
            // `ROW(1, …)` beside `ROW(1.5, …)`: by their values.
            _ => crate::core::rql::expr::compare_total(&x.as_value(), &y.as_value())
                .unwrap_or_else(|| x.db_type.to_byte().cmp(&y.db_type.to_byte())),
        };
        if order != Ordering::Equal {
            return order;
        }
    }
    x.len().cmp(&y.len())
}

/// The same bytes for two records exactly when they are equal: the fields'
/// names are not asked, as PostgreSQL's `record_eq` does not ask them.
pub(crate) fn equality_key(raw: &[u8]) -> Vec<u8> {
    crate::core::stack_limit::must();
    let Some(fields) = fields(raw) else { return raw.to_vec() };
    let mut out = Vec::with_capacity(raw.len());
    out.extend_from_slice(&(fields.len() as u16).to_le_bytes());
    for field in &fields {
        let Some(value) = field.value else {
            out.push(0);
            continue;
        };
        // Integers of every width are one kind of number.
        let whole = match (&field.db_type, value.len()) {
            (DbType::I8, 1) => Some(i64::from(value[0] as i8)),
            (DbType::I16, 2) => Some(i64::from(i16::from_le_bytes([value[0], value[1]]))),
            (DbType::I32, 4) => Some(i64::from(i32::from_le_bytes([value[0], value[1], value[2], value[3]]))),
            _ => None,
        };
        let key = match whole {
            Some(n) => std::borrow::Cow::Owned(n.to_le_bytes().to_vec()),
            None => crate::core::value_codec::computed_equality_key(&field.db_type, value),
        };
        out.push(if whole.is_some() { DbType::I64.to_byte() } else { field.db_type.to_byte() });
        out.extend_from_slice(&(key.len() as u32).to_le_bytes());
        out.extend_from_slice(&key);
    }
    out
}

/// Field `n` (from 1) of a record as its text: of the record itself, or of the
/// text a row out of a `WITH` item's write is held as. NULL where there is none.
pub(crate) fn field_text(record: &Value, n: usize) -> Result<Value, String> {
    let held = |text: Option<String>| {
        text.map_or(Value::Null, |text| Value::Data { bytes: text.into_bytes(), db_type: DbType::STRING })
    };
    match record {
        Value::Null => Ok(Value::Null),
        Value::Data { bytes, db_type: DbType::RECORD } => {
            let fields = read(bytes)?;
            let Some(field) = n.checked_sub(1).and_then(|n| fields.get(n)) else { return Ok(Value::Null) };
            let Some(value) = field.value else { return Ok(Value::Null) };
            Ok(held(Some(match field.db_type {
                DbType::RECORD => text(value)?,
                _ => crate::pgwire::format_column_text_scaled(field.db_type.clone(), value, None)
                    .ok_or_else(|| "a record's field could not be read".to_string())?,
            })))
        }
        Value::Data { bytes, .. } => {
            let text = String::from_utf8_lossy(bytes);
            let fields = split(&text).ok_or_else(|| format!("malformed record literal: \"{text}\""))?;
            Ok(held(n.checked_sub(1).and_then(|n| fields.into_iter().nth(n)).flatten()))
        }
    }
}

/// The fields of a record's [`text`], as PostgreSQL's `record_in` reads them.
fn split(text: &str) -> Option<Vec<Option<String>>> {
    let inner = text.trim().strip_prefix('(')?;
    let mut out = Vec::new();
    let (mut field, mut there, mut quoted) = (String::new(), false, false);
    let mut chars = inner.chars().peekable();
    loop {
        match chars.next()? {
            '"' if quoted && chars.peek() == Some(&'"') => {
                chars.next();
                field.push('"');
            }
            '"' => (quoted, there) = (!quoted, true),
            '\\' => {
                field.push(chars.next()?);
                there = true;
            }
            c @ (',' | ')') if !quoted => {
                let field = std::mem::take(&mut field);
                out.push(std::mem::take(&mut there).then_some(field));
                if c == ')' {
                    return chars.next().is_none().then_some(out);
                }
            }
            c => {
                field.push(c);
                there = true;
            }
        }
    }
}

/// The record as a text that reads back as it ([`read_held`]): what an
/// array's element and a constant the engine writes are.
pub(crate) fn held(raw: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(HELD.len() + 2 * raw.len());
    out.push_str(HELD);
    for b in raw {
        out.push(HEX[usize::from(b >> 4)] as char);
        out.push(HEX[usize::from(b & 15)] as char);
    }
    out
}

pub(crate) fn read_held(text: &str) -> Option<Vec<u8>> {
    let hex = text.trim().strip_prefix(HELD)?.as_bytes();
    let digit = |c: u8| (c as char).to_digit(16).map(|d| d as u8);
    if hex.len() % 2 != 0 {
        return None;
    }
    let raw = hex.chunks_exact(2).map(|p| Some(digit(p[0])? << 4 | digit(p[1])?)).collect::<Option<Vec<u8>>>()?;
    fields(&raw)?;
    Some(raw)
}

/// Whether the bytes are an array whose elements are records.
pub(crate) fn are_elements_of(array: &[u8]) -> bool {
    // The element type's OID follows the dimensions' count and the flags.
    array.get(8..12) == Some(&(DbType::RECORD.pg_oid() as i32).to_be_bytes()[..])
}

/// An array of records as one of their texts, for a reader that does not know
/// how they are held; `None` for any other array.
pub(crate) fn array_as_texts(array: &[u8]) -> Option<Vec<u8>> {
    if !are_elements_of(array) {
        return None;
    }
    let (_, dims, elements) = crate::core::value_codec::decode_array_dims(array)?;
    let shown = elements
        .iter()
        .map(|e| match e {
            None => Some(None),
            Some(bytes) => Some(Some(text(&read_held(std::str::from_utf8(bytes).ok()?)?).ok()?)),
        })
        .collect::<Option<Vec<Option<String>>>>()?;
    let of_text = DbType::STRING.pg_oid() as i32;
    Some(crate::core::value_codec::with_array_lower(
        crate::core::value_codec::build_array_dims(of_text, &dims, shown.iter().map(|e| e.as_deref().map(str::as_bytes))),
        &crate::core::value_codec::array_lower(array),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn of(fields: &[(&str, Value)]) -> Vec<u8> {
        let mut args = Vec::new();
        for (name, value) in fields {
            args.push(Value::Data { bytes: name.as_bytes().to_vec(), db_type: DbType::STRING });
            args.push(value.clone());
        }
        match make(&args) {
            Ok(Value::Data { bytes, .. }) => bytes,
            other => panic!("{other:?}"),
        }
    }

    fn string(text: &str) -> Value {
        Value::Data { bytes: text.as_bytes().to_vec(), db_type: DbType::STRING }
    }

    fn int(n: i32) -> Value {
        Value::Data { bytes: n.to_le_bytes().to_vec(), db_type: DbType::I32 }
    }

    fn long(n: i64) -> Value {
        Value::Data { bytes: n.to_le_bytes().to_vec(), db_type: DbType::I64 }
    }

    #[test]
    fn its_text_is_postgresqls() {
        let row = of(&[
            ("f1", string("a b")),
            ("f2", string("c\"d")),
            ("f3", string("e\\f")),
            ("f4", string("")),
            ("f5", Value::Null),
            ("f6", int(5)),
        ]);
        assert_eq!(text(&row).unwrap(), "(\"a b\",\"c\"\"d\",\"e\\\\f\",\"\",,5)");
        assert_eq!(json(&row).unwrap(), r#"{"f1":"a b","f2":"c\"d","f3":"e\\f","f4":"","f5":null,"f6":5}"#);
        assert_eq!(text(&of(&[])).unwrap(), "()");
        let inner = Value::Data { bytes: of(&[("f1", int(2)), ("f2", int(3))]), db_type: DbType::RECORD };
        assert_eq!(text(&of(&[("f1", int(1)), ("f2", inner)])).unwrap(), "(1,\"(2,3)\")");
    }

    #[test]
    fn a_field_is_read_of_a_record_and_of_its_text() {
        let raw = of(&[("a", int(1)), ("b", string("x, \"y\" \\")), ("c", Value::Null), ("d", string(""))]);
        let shown = string(&text(&raw).unwrap());
        let record = Value::Data { bytes: raw, db_type: DbType::RECORD };
        for from in [&record, &shown] {
            let field = |n: usize| match field_text(from, n).unwrap() {
                Value::Null => None,
                Value::Data { bytes, .. } => Some(String::from_utf8(bytes).unwrap()),
            };
            assert_eq!(field(1).as_deref(), Some("1"));
            assert_eq!(field(2).as_deref(), Some("x, \"y\" \\"));
            assert_eq!(field(3), None);
            assert_eq!(field(4).as_deref(), Some(""));
            assert_eq!(field(5), None);
        }
        assert!(field_text(&string("(1,2"), 1).is_err());
        assert!(matches!(field_text(&Value::Null, 1), Ok(Value::Null)));
    }

    #[test]
    fn it_reads_back() {
        let row = of(&[("a", int(1)), ("b", Value::Null), ("c", string("é"))]);
        assert_eq!(read_held(&held(&row)), Some(row));
        for bad in ["", "(1,2)", "record:", "record:01", "record:0100", "record:0100ff"] {
            assert_eq!(read_held(bad), None, "{bad}");
        }
    }

    #[test]
    fn an_array_of_them_is_shown_as_their_texts() {
        let row = held(&of(&[("a", int(1)), ("b", string("x y"))]));
        let elements = [Some(row.as_bytes()), None];
        let array = crate::core::value_codec::build_array_dims(2249, &[2], elements.iter().copied());
        let shown = array_as_texts(&array).unwrap();
        assert_eq!(crate::core::value_codec::format_array(&shown).unwrap(), r#"{"(1,\"x y\")",NULL}"#);
        assert_eq!(crate::core::value_codec::format_array(&array), crate::core::value_codec::format_array(&shown));
        assert_eq!(array_as_texts(&shown), None);
    }

    #[test]
    fn it_is_ordered_field_by_field() {
        let pair = |a: Value, b: Value| of(&[("f1", a), ("f2", b)]);
        let sorted = [
            pair(int(-1), string("z")),
            pair(int(1), string("a")),
            pair(int(1), string("b")),
            pair(int(1), Value::Null),
            pair(int(256), string("a")),
            pair(Value::Null, string("a")),
        ];
        for (i, a) in sorted.iter().enumerate() {
            for (j, b) in sorted.iter().enumerate() {
                assert_eq!(order(a, b), i.cmp(&j), "{i} {j}");
                assert_eq!(equality_key(a) == equality_key(b), i == j, "{i} {j}");
            }
        }
        assert_eq!(equality_key(&pair(int(5), Value::Null)), equality_key(&of(&[("x", long(5)), ("y", Value::Null)])));
        assert_eq!(order(&pair(int(5), Value::Null), &pair(long(5), Value::Null)), Ordering::Equal);
    }
}
