//! `native_retag` rewrites a native answer cell by cell in place of decoding
//! every row into a `Row` and serializing it again. The first version is
//! kept as the oracle (`native_retag_by_rows`): over rows of every stored
//! type the retag reads, under every declared type it acts on, with scales
//! and without, both must give the same bytes.

use super::{Retag, answer_retag, native_retag, native_retag_by_rows};
use crate::core::db_type::DbType;
use crate::core::row::row::{Column, Row};

fn block(bytes: &[u8]) -> crate::memory_pool::MemoryBlock {
    let mut b = crate::memory_pool::MEMORY_POOL.acquire(bytes.len());
    if !bytes.is_empty() {
        b.into_slice_mut().copy_from_slice(bytes);
    }
    b
}

fn answer(rows: &[Vec<(DbType, Vec<u8>)>]) -> Vec<u8> {
    let mut out = vec![2u8];
    for cells in rows {
        let row = Row {
            position: 0,
            columns: cells
                .iter()
                .enumerate()
                .map(|(at, (t, data))| Column { schema_id: at as u32 + 3, data: block(data), column_type: t.clone() })
                .collect(),
            length: 0,
        };
        row.extend_serialized(&mut out);
    }
    out
}

/// A stored cell of each kind the retag can meet, with its bytes.
fn stored(kind: usize, seed: u64) -> (DbType, Vec<u8>) {
    match kind % 8 {
        0 => (DbType::DECIMAL, ((seed as i128 - 500) * 1_000_000_000_000).to_le_bytes().to_vec()),
        1 => (DbType::DECIMAL, (seed as i128 * 7 + 3).to_le_bytes().to_vec()),
        2 => (DbType::DECIMAL, vec![1, 2, 3]),
        3 => (DbType::STRING, format!("text {seed}").into_bytes()),
        4 => (
            DbType::JSONB,
            crate::core::jsonb::encode_text(&format!("{{\"a\": {seed}, \"b\": [1, \"x\", null]}}")).expect("json"),
        ),
        5 => (DbType::DATETIME, (seed as i64 * 86_400_000).to_le_bytes().to_vec()),
        6 => (DbType::I64, (seed as i64).to_le_bytes().to_vec()),
        _ => (DbType::NULL, Vec::new()),
    }
}

fn declared(kind: usize) -> Option<DbType> {
    match kind % 8 {
        0 => Some(DbType::JSONB),
        1 => Some(DbType::JSONTEXT),
        2 => Some(DbType::BYTEA),
        3 => Some(DbType::ARRAY),
        4 => Some(DbType::TIMESTAMP),
        5 => Some(DbType::DECIMAL),
        6 => Some(DbType::STRING),
        _ => None,
    }
}

#[test]
fn the_cell_rewrite_answers_as_the_row_rewrite() {
    let mut checked = 0;
    for width in 1..=4usize {
        for layout in 0..64usize {
            let kinds: Vec<usize> = (0..width).map(|c| (layout >> (c * 2)) + c * 3 + layout).collect();
            for decl in 0..8usize {
                let fields: Vec<(String, DbType)> = (0..width)
                    .filter_map(|c| declared(decl + c).map(|t| (format!("c{c}"), t)))
                    .collect();
                let scales: Vec<u32> = (0..width).map(|c| ((decl + c) % 5) as u32).collect();
                for rows in [1usize, 3] {
                    let body: Vec<Vec<(DbType, Vec<u8>)>> = (0..rows)
                        .map(|r| kinds.iter().map(|k| stored(*k, (r * 31 + layout) as u64)).collect())
                        .collect();
                    let a = answer(&body);
                    for (f, s) in [
                        (Some(fields.as_slice()), Some(scales.as_slice())),
                        (Some(fields.as_slice()), None),
                        (None, None),
                    ] {
                        assert_eq!(
                            native_retag(a.clone(), f, s),
                            native_retag_by_rows(a.clone(), f, s),
                            "width {width} layout {layout} decl {decl} rows {rows}"
                        );
                        checked += 1;
                    }
                }
            }
        }
    }
    assert!(checked > 5000);
}

#[test]
fn answers_it_does_not_read_are_left_alone() {
    for answer in [vec![], vec![0u8, 1, 2], vec![3u8, b'x'], vec![2u8], vec![2u8, 9, 0, 0, 0, 1]] {
        let fields = [("a".to_string(), DbType::JSONB)];
        assert_eq!(native_retag(answer.clone(), Some(&fields), None), answer);
        assert_eq!(native_retag(answer.clone(), Some(&fields), None), native_retag_by_rows(answer, Some(&fields), None));
    }
}

/// The rows of a native answer, each as its serialized bytes.
fn rows_of(answer: &[u8]) -> Vec<Vec<u8>> {
    crate::core::row::row::serialized_rows(&answer[1..]).map(|r| r.expect("a row").to_vec()).collect()
}

/// A row the retag acts on is retyped whatever comes before it. Reading the
/// first row alone, a first row holding NULL where the later ones hold a
/// NUMERIC, a document, a `bytea` or a timestamp made the whole answer go
/// out under its storage types; the same rows the other way round came out
/// right.
///
/// Mutation: decide from the first row again (`any_cell` reading one row):
/// the value row behind the NULL one is left as stored.
#[test]
fn a_null_in_the_first_row_does_not_leave_later_rows_untyped() {
    let fields: Vec<(String, DbType)> = [DbType::DECIMAL, DbType::JSONB, DbType::BYTEA, DbType::TIMESTAMP, DbType::ARRAY]
        .into_iter()
        .enumerate()
        .map(|(at, t)| (format!("c{at}"), t))
        .collect();
    let values: Vec<(DbType, Vec<u8>)> = vec![
        (DbType::DECIMAL, (15i128 * 100_000_000_000_000_000).to_le_bytes().to_vec()),
        (DbType::JSONB, crate::core::jsonb::encode_text("{\"a\": 1}").expect("json")),
        (DbType::STRING, vec![1, 2]),
        (DbType::DATETIME, 1_700_000_000_000i64.to_le_bytes().to_vec()),
        (DbType::STRING, b"{1,2}".to_vec()),
    ];
    let scales = [2u32, 0, 0, 0, 0];
    for column in 0..fields.len() {
        // One column at a time NULL in the first row, the others as plain
        // integers, so it alone decides.
        let first: Vec<(DbType, Vec<u8>)> = (0..fields.len())
            .map(|c| if c == column { (DbType::NULL, Vec::new()) } else { (DbType::I64, 7i64.to_le_bytes().to_vec()) })
            .collect();
        let second: Vec<(DbType, Vec<u8>)> = (0..fields.len())
            .map(|c| if c == column { values[c].clone() } else { (DbType::I64, 7i64.to_le_bytes().to_vec()) })
            .collect();
        for (f, s) in [(Some(fields.as_slice()), Some(scales.as_slice())), (Some(fields.as_slice()), None)] {
            let alone = native_retag(answer(std::slice::from_ref(&second)), f, s);
            assert_ne!(alone, answer(std::slice::from_ref(&second)), "column {column}: the value row is one the retag acts on");
            let behind = native_retag(answer(&[first.clone(), second.clone()]), f, s);
            assert_eq!(rows_of(&behind)[1], rows_of(&alone)[0], "column {column}: retyped alone but not behind a NULL");
            assert_eq!(rows_of(&behind)[0], rows_of(&answer(std::slice::from_ref(&first)))[0], "column {column}: the NULL row");
            assert_eq!(behind, native_retag_by_rows(answer(&[first.clone(), second.clone()]), f, s), "column {column}: oracle");
        }
    }
}

/// Whether an answer may need a retag is read from every row, as the retag
/// itself is.
#[test]
fn whether_an_answer_needs_a_retag_is_read_from_every_row() {
    let int = (DbType::I64, 1i64.to_le_bytes().to_vec());
    let null = (DbType::NULL, Vec::new());
    for (later, wanted) in [
        ((DbType::DECIMAL, 5i128.to_le_bytes().to_vec()), "yes"),
        ((DbType::JSONB, crate::core::jsonb::encode_text("[1]").expect("json")), "yes"),
        ((DbType::DATETIME, 9i64.to_le_bytes().to_vec()), "yes"),
        ((DbType::STRING, b"x".to_vec()), "text"),
        (int.clone(), "no"),
    ] {
        let got = match answer_retag(&answer(&[vec![int.clone(), null.clone()], vec![int.clone(), later.clone()]])) {
            Retag::Yes => "yes",
            Retag::IfTextTyped => "text",
            Retag::No => "no",
        };
        assert_eq!(got, wanted, "{:?} behind a NULL", later.0);
    }
    assert!(matches!(answer_retag(&[2u8]), Retag::No));
    assert!(matches!(answer_retag(&[3u8, b'x']), Retag::No));
}

/// A `vector` column goes out as the text pgvector prints, under the text
/// tag every native client reads, not as its stored bytes; a cell that is not
/// a stored vector is passed on unchanged. The cell rewrite and the oracle
/// agree.
///
/// Mutation: drop the `VECTOR` arm from `native_retag`: the stored bytes go
/// out and the first assertion fails.
#[test]
fn a_vector_column_goes_out_as_its_text() {
    let stored = crate::core::vector::encode(&[1.0, 2.5, -3.0]).expect("a vector");
    let fields = [("id".to_string(), DbType::I64), ("v".to_string(), DbType::VECTOR)];
    let body = vec![
        vec![(DbType::I64, 1i64.to_le_bytes().to_vec()), (DbType::STRING, stored.clone())],
        vec![(DbType::I64, 2i64.to_le_bytes().to_vec()), (DbType::NULL, Vec::new())],
        vec![(DbType::I64, 3i64.to_le_bytes().to_vec()), (DbType::STRING, b"not a vector".to_vec())],
    ];
    let a = answer(&body);
    let out = native_retag(a.clone(), Some(&fields), None);
    assert_eq!(out, native_retag_by_rows(a, Some(&fields), None));
    let expected = answer(&[
        vec![(DbType::I64, 1i64.to_le_bytes().to_vec()), (DbType::STRING, b"[1,2.5,-3]".to_vec())],
        body[1].clone(),
        body[2].clone(),
    ]);
    assert_eq!(out, expected);
}

/// A record, alone, in an array and in a relation a statement made for
/// itself, goes out as its text: no native client reads the engine's form.
#[test]
fn a_record_goes_out_as_its_text() {
    use crate::core::rql::expr::Value;
    let data = |bytes: Vec<u8>, db_type: DbType| Value::Data { bytes, db_type };
    let fields = [
        data(b"f1".to_vec(), DbType::STRING),
        data(1i32.to_le_bytes().to_vec(), DbType::I32),
        data(b"f2".to_vec(), DbType::STRING),
        data(b"a b".to_vec(), DbType::STRING),
    ];
    let Ok(Value::Data { bytes: record, .. }) = crate::core::rql::records::make(&fields) else { panic!("no record") };
    let held = crate::core::rql::records::held(&record);
    let array = |oid: i32, element: &str| {
        crate::core::value_codec::build_array_dims(oid, &[1], [Some(element.as_bytes())].into_iter())
    };
    let shown = "(1,\"a b\")";
    let wanted = answer(&[vec![
        (DbType::STRING, shown.as_bytes().to_vec()),
        (DbType::ARRAY, array(25, shown)),
        (DbType::ARRAY, array(23, "7")),
    ]]);
    let columns: Vec<(String, DbType)> =
        [DbType::RECORD, DbType::ARRAY, DbType::ARRAY].into_iter().map(|t| ("c".to_string(), t)).collect();
    let computed = answer(&[vec![
        (DbType::RECORD, record.clone()),
        (DbType::ARRAY, array(2249, &held)),
        (DbType::ARRAY, array(23, "7")),
    ]]);
    let stored = answer(&[vec![
        (DbType::STRING, record.clone()),
        (DbType::STRING, array(2249, &held)),
        (DbType::STRING, array(23, "7")),
    ]]);
    assert_eq!(native_retag(computed.clone(), None, None), wanted);
    for given in [computed, stored] {
        assert_eq!(native_retag(given.clone(), Some(&columns), None), wanted);
        assert_eq!(native_retag_by_rows(given, Some(&columns), None), wanted);
    }
    assert!(matches!(answer_retag(&answer(&[vec![(DbType::RECORD, record)]])), Retag::Yes));
    assert!(matches!(answer_retag(&answer(&[vec![(DbType::ARRAY, array(2249, &held))]])), Retag::Yes));
    assert!(matches!(answer_retag(&answer(&[vec![(DbType::ARRAY, array(23, "7"))]])), Retag::No));
}
