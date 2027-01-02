//! How a column's cells are held in a column chunk, by storage type.
//!
//! - **Int**: types whose cells are integers. They are encoded as numbers
//!   (frame of reference, delta, runs, dictionary) and carry min/max stats.
//!   DECIMAL is the row format's i128 at scale 9; DATE and TIME are stored big-endian in
//!   rows and read here as numbers, so their encodings and stats see real values.
//! - **Fixed**: any other fixed-width cell (UUID, INET, INTERVAL, floats,
//!   …), kept as bytes: plain or dictionary.
//! - **Var**: variable-width cells (text, bytea, JSONB, arrays, …): the
//!   value's own bytes, plain or dictionary.
//!
//! The conversion is exact both ways, so a chunk returns the bytes it was given.

use crate::core::db_type::DbType;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Class {
    Int { width: u8, signed: bool, big_endian: bool },
    Fixed(u16),
    Var,
}

impl Class {
    pub fn tag(self) -> [u8; 3] {
        match self {
            Class::Int { width, signed, big_endian } => [1, width, (signed as u8) | (big_endian as u8) << 1],
            Class::Fixed(w) => [2, w as u8, (w >> 8) as u8],
            Class::Var => [3, 0, 0],
        }
    }

    pub fn from_tag(t: [u8; 3]) -> Result<Class, String> {
        Ok(match t[0] {
            1 if matches!(t[1], 1 | 2 | 4 | 8 | 16) && t[2] < 4 => {
                Class::Int { width: t[1], signed: t[2] & 1 == 1, big_endian: t[2] & 2 == 2 }
            }
            2 => Class::Fixed(t[1] as u16 | (t[2] as u16) << 8),
            3 => Class::Var,
            _ => return Err(format!("unknown column class {t:?}")),
        })
    }
}

/// The class a column of `ty` is stored as.
pub fn class_of(ty: &DbType) -> Class {
    let int = |width, signed, big_endian| Class::Int { width, signed, big_endian };
    match ty {
        DbType::I8 => int(1, true, false),
        DbType::I16 => int(2, true, false),
        DbType::I32 => int(4, true, false),
        DbType::I64 | DbType::DATETIME | DbType::TIMESTAMP => int(8, true, false),
        DbType::I128 | DbType::DECIMAL => int(16, true, false),
        DbType::U8 | DbType::BOOL => int(1, false, false),
        DbType::U16 => int(2, false, false),
        DbType::U32 => int(4, false, false),
        DbType::U64 => int(8, false, false),
        DbType::DATE => int(4, true, true),
        DbType::TIME => int(8, true, true),
        other => {
            let size = other.get_size();
            if is_var(other) { Class::Var } else { Class::Fixed(size as u16) }
        }
    }
}

/// Whether the row format keeps `ty` out of line (pointer + length in the row).
pub fn is_var(ty: &DbType) -> bool {
    matches!(
        ty,
        DbType::STRING
            | DbType::JSONTEXT
            | DbType::BPCHAR(_)
            | DbType::BYTEA
            | DbType::ARRAY
            | DbType::ARRAYOF(_)
            | DbType::JSONB
            | DbType::BIT
            | DbType::VARBIT
            | DbType::PATH
            | DbType::VECTOR
            | DbType::HALFVEC
            | DbType::SPARSEVEC
            | DbType::TSVECTOR
            | DbType::RECORD
            | DbType::POLYGON
            | DbType::INT4RANGE
            | DbType::INT8RANGE
            | DbType::NUMRANGE
            | DbType::TSRANGE
            | DbType::TSTZRANGE
            | DbType::DATERANGE
    )
}

/// A cell of an Int class as its number. `bytes.len()` must be `width`.
#[inline]
pub fn to_int(bytes: &[u8], width: u8, signed: bool, big_endian: bool) -> i128 {
    let mut b = [0u8; 16];
    let w = width as usize;
    if big_endian {
        for i in 0..w {
            b[i] = bytes[w - 1 - i];
        }
    } else {
        b[..w].copy_from_slice(&bytes[..w]);
    }
    if signed && w < 16 && b[w - 1] & 0x80 != 0 {
        for x in &mut b[w..] {
            *x = 0xff;
        }
    }
    i128::from_le_bytes(b)
}

/// The cell bytes of `v` for an Int class, appended to `out`.
#[inline]
pub fn from_int(v: i128, width: u8, big_endian: bool, out: &mut Vec<u8>) {
    let b = v.to_le_bytes();
    let w = width as usize;
    if big_endian {
        out.extend(b[..w].iter().rev());
    } else {
        out.extend_from_slice(&b[..w]);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn int_views_round_trip() {
        for (bytes, w, s, be, v) in [
            (vec![0xffu8], 1u8, true, false, -1i128),
            (vec![0xff], 1, false, false, 255),
            (vec![0xff, 0xff, 0xff, 0xfe], 4, true, true, -2),
            (vec![0, 0, 0x2a, 0], 4, true, true, 0x2a00),
            ((-5i64).to_le_bytes().to_vec(), 8, true, false, -5),
        ] {
            assert_eq!(to_int(&bytes, w, s, be), v);
            let mut out = Vec::new();
            from_int(v, w, be, &mut out);
            assert_eq!(out, bytes);
        }
        assert_eq!(class_of(&DbType::DATE), Class::Int { width: 4, signed: true, big_endian: true });
        for c in [class_of(&DbType::DECIMAL), class_of(&DbType::STRING), class_of(&DbType::UUID)] {
            assert_eq!(Class::from_tag(c.tag()).unwrap(), c);
        }
    }
}
