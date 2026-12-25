//! A batch's values are read as the branches of its `CASE` were.

use super::*;

fn field(name: &str, db_type: DbType, write_order: u64) -> SchemaField {
    let size = db_type.get_size();
    SchemaField::new(name.to_string(), db_type, size, 0, write_order, false)
}

/// Each kind of value, its cast, and whether it is taken: read by the parser
/// where the short way does not read it, and as the same.
#[test]
fn a_branch_is_what_the_case_read() {
    let schema = [field("n", DbType::I32, 0), field("t", DbType::STRING, 1), field("d", DbType::DECIMAL, 2)];
    for (value, cast, taken) in [
        ("0", "INTEGER", true),
        ("7", "SMALLINT", true),
        ("999999999", "BIGINT", true),
        ("007", "INTEGER", true),
        ("2147483648", "INTEGER", true),
        ("-5", "INTEGER", true),
        ("NULL", "INTEGER", true),
        ("null", "TEXT", true),
        ("''", "TEXT", true),
        ("'it''s'", "TEXT", true),
        ("'a::b || c, (d) CASE'", "TEXT", true),
        ("'back\\slash'", "TEXT", true),
        ("'2024-01-01 10:00:00'", "TIMESTAMP", true),
        ("'2024-01-01 10:00:00+00'", "TIMESTAMPTZ", true),
        ("'x'", "INTEGER", true),
        ("1.50", "NUMERIC(38, 2)", true),
        ("1.50", "NUMERIC", true),
        ("1.5", "TEXT", true),
        ("7", "TEXT", true),
        ("'1.5'::float8", "DOUBLE PRECISION", true),
        ("n + 5", "INTEGER", true),
        ("own.n + 5", "INTEGER", true),
        ("COALESCE(d, 0) * 1.5", "NUMERIC(38, 2)", true),
        ("t || 'x'", "TEXT", true),
        ("random()", "DOUBLE PRECISION", false),
        ("now()", "TIMESTAMPTZ", false),
        ("nextval('s')", "BIGINT", false),
        ("length(t)", "INTEGER", false),
        ("nosuch + 1", "INTEGER", false),
        ("n >", "INTEGER", false),
    ] {
        let read = branch(value, cast, &["own"], &schema);
        assert_eq!(read.is_some(), taken, "{value} AS {cast}");
        let Some(read) = read else { continue };
        let text = value.replace("own.", "");
        let parsed = expr::parse(&format!("CASE WHEN (n = 1) THEN CAST(({text}) AS {cast}) END"), &schema)
            .unwrap_or_else(|e| panic!("{value} AS {cast}: {e}"));
        let Expr::Case { whens, .. } = parsed else { panic!("{value}: no CASE") };
        assert_eq!(format!("{read:?}"), format!("{:?}", whens[0].1), "{value} AS {cast}");
    }
}

/// A key is the bytes its column stores, whichever way it is written.
#[test]
fn a_key_is_as_it_is_stored() {
    assert_eq!(stored(&field("k", DbType::I16, 0), "-3"), Some((-3i16).to_le_bytes().to_vec()));
    assert_eq!(stored(&field("k", DbType::I32, 0), " 12 "), Some(12i32.to_le_bytes().to_vec()));
    assert_eq!(stored(&field("k", DbType::I64, 0), "9223372036854775807"), Some(i64::MAX.to_le_bytes().to_vec()));
    assert_eq!(stored(&field("k", DbType::I32, 0), "2147483648"), None);
    assert_eq!(stored(&field("k", DbType::STRING, 0), "'it''s'"), Some(b"it's".to_vec()));
    assert_eq!(stored(&field("k", DbType::STRING, 0), "'a'::text"), None);
    let uuid = stored(&field("k", DbType::UUID, 0), "'A0EEBC99-9c0b-4ef8-bb6d-6bb9bd380a11'").unwrap();
    assert_eq!(uuid[..3], [0xa0, 0xee, 0xbc]);
    assert_eq!(stored(&field("k", DbType::DECIMAL, 0), "1"), None);
}
