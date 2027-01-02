//! SQL values as JavaScript arguments, and answers as SQL values. In the
//! server: a worker knows no SQL type.

use super::wire::Arg;
use crate::core::db_type::DbType;
use crate::core::rql::expr::Value;
use crate::core::rql::pg_functions as pgf;
use crate::core::value_codec;

/// The largest integer a JavaScript number holds exactly.
const MAX_SAFE: i64 = (1 << 53) - 1;

/// A NUMERIC's text is a number when a double holds every digit of it.
fn exact_as_double(text: &str) -> bool {
    let digits = text.bytes().filter(u8::is_ascii_digit).count();
    let leading_zeros = text
        .bytes()
        .filter(|b| b.is_ascii_digit() || *b == b'.')
        .take_while(|b| *b == b'0' || *b == b'.')
        .filter(|b| *b == b'0')
        .count();
    digits - leading_zeros <= 15 && !text.contains(['e', 'E', 'N', 'I'])
}

/// `value` as the client would read it. An error for a type with no text
/// here: its bytes are the engine's own and mean nothing to a function.
fn shown(value: &Value) -> Result<String, String> {
    let Value::Data { bytes, db_type } = value else { return Ok(String::new()) };
    let cannot = || format!("a value of type {db_type} cannot be given to a JavaScript function");
    match db_type {
        DbType::CIDR => value_codec::format_cidr(bytes).ok_or_else(cannot),
        DbType::TIMESTAMP
        | DbType::INET
        | DbType::MACADDR
        | DbType::MACADDR8
        | DbType::BIT
        | DbType::VARBIT
        | DbType::TIME
        | DbType::TIMETZ
        | DbType::POINT
        | DbType::LINE
        | DbType::LSEG
        | DbType::BOX
        | DbType::PATH
        | DbType::POLYGON
        | DbType::CIRCLE
        | DbType::VECTOR
        | DbType::HALFVEC
        | DbType::SPARSEVEC
        | DbType::BPCHAR(_)
        | DbType::I128
        | DbType::U64
        | DbType::U128 => crate::core::rql::subquery::value_to_literal(db_type, bytes)
            .map(|literal| value_codec::unquote_sql(&literal).into_owned())
            .ok_or_else(cannot),
        _ => Ok(pgf::text_of(value)),
    }
}

/// `value` as the argument the shape's letter `how` asks for.
pub(super) fn to_arg(value: &Value, how: u8) -> Result<Arg, String> {
    let Value::Data { bytes, db_type } = value else {
        return Ok(Arg::Null);
    };
    if how == b'j' {
        // A `json` argument may arrive as its text: the text is the document,
        // not a string to quote.
        return Ok(Arg::Json(match db_type {
            DbType::STRING => String::from_utf8_lossy(bytes).into_owned(),
            _ => pgf::json_of(value)?,
        }));
    }
    Ok(match db_type {
        // A `timestamptz` and a `timestamp` are the same eight bytes: the
        // declared type says which is an instant, and an instant is shown
        // in the session's zone with its offset. `new Date` read it as local
        // time without one. A `timestamp` has none in any zone.
        DbType::DATETIME | DbType::TIMESTAMP if bytes.len() == 8 => {
            let us = i64::from_le_bytes(bytes.as_slice().try_into().expect("eight bytes"));
            Arg::Text(if how == b'z' { value_codec::show_timestamptz_us(us) } else { value_codec::format_timestamp_us(us) })
        }
        DbType::BOOL => Arg::Bool(bytes.first().is_some_and(|b| *b != 0)),
        DbType::I8 | DbType::I16 | DbType::I32 | DbType::U8 | DbType::U16 | DbType::U32 | DbType::I64 => {
            match crate::core::rql::expr::as_i64(value) {
                Some(v) if (-MAX_SAFE..=MAX_SAFE).contains(&v) => Arg::Int(v),
                Some(v) => Arg::BigInt(v),
                None => Arg::Text(shown(value)?),
            }
        }
        DbType::F32 | DbType::F64 => match crate::core::rql::expr::as_f64(value) {
            Some(v) => Arg::Float(v),
            None => Arg::Text(shown(value)?),
        },
        DbType::DECIMAL => {
            let text = shown(value)?;
            match text.parse::<f64>() {
                Ok(v) if exact_as_double(&text) => Arg::Float(v),
                _ => Arg::Text(text),
            }
        }
        DbType::JSONB | DbType::JSONTEXT => Arg::Json(pgf::json_of(value)?),
        _ => Arg::Text(shown(value)?),
    })
}

/// A worker's answer, which `wire::fits` has let through for `letter`.
pub(super) fn from_answer(answer: Arg, letter: u8) -> Value {
    let data = |bytes: Vec<u8>, db_type: DbType| Value::Data { bytes, db_type };
    match answer {
        Arg::Null => Value::Null,
        Arg::Bool(v) => data(vec![u8::from(v)], DbType::BOOL),
        Arg::Int(v) if letter == b'i' => data((v as i32).to_le_bytes().to_vec(), DbType::I32),
        Arg::Int(v) | Arg::BigInt(v) => data(v.to_le_bytes().to_vec(), DbType::I64),
        Arg::Float(v) => data(v.to_le_bytes().to_vec(), DbType::F64),
        Arg::Text(text) | Arg::Json(text) => data(text.into_bytes(), DbType::STRING),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn value(db_type: DbType, bytes: &[u8]) -> Value {
        Value::Data { bytes: bytes.to_vec(), db_type }
    }

    #[test]
    fn a_value_is_given_as_it_prints() {
        let text = |v: Value, how: u8| match to_arg(&v, how).unwrap() {
            Arg::Text(text) => text,
            other => panic!("{other:?}"),
        };
        // `time` and the like are the engine's bytes, big-endian.
        let noon = (12i64 * 3600 + 34 * 60 + 56) * 1_000_000;
        assert_eq!(text(value(DbType::TIME, &noon.to_be_bytes()), b'-'), "12:34:56");
        assert_eq!(text(value(DbType::MACADDR, &[8, 0, 0x2b, 1, 2, 3]), b'-'), "08:00:2b:01:02:03");
        // 2024-02-29 10:34:56 UTC, as `timestamp` and as `timestamptz`.
        let at = 1_709_202_896_000_000i64.to_le_bytes();
        assert_eq!(text(value(DbType::DATETIME, &at), b'-'), "2024-02-29 10:34:56");
        assert_eq!(text(value(DbType::DATETIME, &at), b'z'), "2024-02-29 10:34:56+00");
        // In a session of another zone the instant is on its wall clock, and
        // the `timestamp` as it was.
        let clock = crate::core::statement_clock::StatementClock {
            zone: crate::core::session_zone::SessionZone::Fixed(2 * 3600),
            ..crate::core::statement_clock::StatementClock::starting(None)
        };
        crate::core::statement_clock::on_thread(Some(clock), || {
            assert_eq!(text(value(DbType::DATETIME, &at), b'-'), "2024-02-29 10:34:56");
            assert_eq!(text(value(DbType::DATETIME, &at), b'z'), "2024-02-29 12:34:56+02");
        });
        // What a number does not hold is not made one.
        assert_eq!(to_arg(&value(DbType::I64, &MAX_SAFE.to_le_bytes()), b'-').unwrap(), Arg::Int(MAX_SAFE));
        assert_eq!(to_arg(&value(DbType::I64, &(MAX_SAFE + 1).to_le_bytes()), b'-').unwrap(), Arg::BigInt(MAX_SAFE + 1));
        assert!(exact_as_double("0.000123456789012345") && !exact_as_double("1234567890.123456"));
    }
}
