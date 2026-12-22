//! sqlx's type-resolution query, answered with the record array it reads.
//!
//! A result column whose type sqlx 0.9 does not know by OID (a `tsvector`,
//! an enum, a domain) makes it ask the server, before it reads a row, with
//!
//! ```sql
//! SELECT pg_type.oid, pg_type.oid::regtype::text pretty_name, typname catalog_name,
//!        original_name, typtype, typcategory, NULLIF(typelem, 0::oid) typelem,
//!        NULLIF(typbasetype, 0::oid) typbasetype, rngsubtype,
//!        COALESCE((SELECT array_agg(enumlabel) FROM (…) labels), '{}') enum_labels,
//!        COALESCE((SELECT array_agg((attname, atttypid)) FROM (…) attributes), '{}') record_attributes
//!   FROM (SELECT DISTINCT ON(lookup_oid) … FROM (VALUES (NULL, 3614), …) …) type_lookup
//!  INNER JOIN pg_catalog.pg_type ON … LEFT JOIN pg_catalog.pg_range ON …
//! ```
//!
//! and reads `record_attributes` as an array of records (`Vec<(String,
//! Oid)>`). The engine has no record values, so the query failed ("Column
//! '(attname, atttypid)' not found"), and with it every sqlx query returning
//! such a column: `SELECT to_tsvector(…)` since 1.2.7 made its result a
//! `tsvector`. Everything but the records the engine answers itself, so the
//! query runs with `typrelid` in their place, and the records are read from
//! `pg_attribute` for a type that has a relation, as PostgreSQL's subquery
//! reads them.

use super::*;

/// The query to run in place of sqlx's: the record subquery replaced by
/// `pg_type.typrelid`, every column read as text. `None` for any other
/// statement.
pub(super) fn sqlx_type_lookup(stmt: &str) -> Option<String> {
    let lower = stmt.to_ascii_lowercase();
    if !lower.contains("record_attributes") || !lower.contains("enum_labels") || !lower.contains("pg_type") {
        return None;
    }
    let at = lower.find("(select array_agg((attname, atttypid))")?;
    let start = lower[..at].rfind("coalesce(")?;
    let end = at + lower[at..].find("record_attributes")?;
    let body = format!("{}pg_type.typrelid {}", &stmt[..start], &stmt[end..]);
    let body = body.trim_end().trim_end_matches(';');
    Some(format!(
        "SELECT oid::text, pretty_name::text, catalog_name::text, original_name::text, typtype::text, \
         typcategory::text, typelem::text, typbasetype::text, rngsubtype::text, enum_labels::text, \
         record_attributes::text FROM ({body}) sqlx_type_lookup"
    ))
}

/// `{"(a,23)","(b,25)"}`: `(attname, atttypid)` records in PostgreSQL's
/// text form, each field and element quoted as it needs.
fn record_array(attributes: &[(String, String)]) -> String {
    let field = |s: &str| {
        if s.is_empty() || s.bytes().any(|b| matches!(b, b',' | b'(' | b')' | b'"' | b'\\') || b.is_ascii_whitespace()) {
            format!("\"{}\"", s.replace('\\', "\\\\").replace('"', "\"\""))
        } else {
            s.to_string()
        }
    };
    let items: Vec<String> = attributes
        .iter()
        .map(|(name, oid)| {
            let record = format!("({},{oid})", field(name));
            format!("\"{}\"", record.replace('\\', "\\\\").replace('"', "\\\""))
        })
        .collect();
    format!("{{{}}}", items.join(","))
}

/// The `DataRow`s in a run's output, each cell as text (`None` for NULL).
fn data_rows(bytes: &[u8]) -> Vec<Vec<Option<String>>> {
    let mut rows = Vec::new();
    let mut at = 0;
    while at + 5 <= bytes.len() {
        let kind = bytes[at];
        let len = u32::from_be_bytes([bytes[at + 1], bytes[at + 2], bytes[at + 3], bytes[at + 4]]) as usize;
        let end = (at + 1 + len).min(bytes.len());
        if kind == b'D' && at + 7 <= end {
            let n = i16::from_be_bytes([bytes[at + 5], bytes[at + 6]]).max(0) as usize;
            let mut p = at + 7;
            let mut row = Vec::with_capacity(n);
            for _ in 0..n {
                if p + 4 > end {
                    break;
                }
                let l = i32::from_be_bytes([bytes[p], bytes[p + 1], bytes[p + 2], bytes[p + 3]]);
                p += 4;
                if l < 0 {
                    row.push(None);
                } else {
                    let q = (p + l as usize).min(end);
                    row.push(Some(String::from_utf8_lossy(&bytes[p..q]).into_owned()));
                    p = q;
                }
            }
            rows.push(row);
        }
        at = end.max(at + 5);
    }
    rows
}

/// `sql`'s rows as text, run through this session's own statement path (as
/// `view_statements::run_internal` runs one): the catalogue views sqlx
/// reads are the session's, not the executor's. The query is known by a few
/// of its words only, so a client may have written the rest: held to its
/// role.
async fn session_rows(
    database: &Arc<Database>,
    state: &mut SessionState,
    sql: &str,
) -> io::Result<Result<Vec<Vec<Option<String>>>, String>> {
    let mut sink = std::io::Cursor::new(Vec::<u8>::new());
    let client_text = state.role_rights();
    let was_internal = std::mem::replace(&mut state.view_internal, true);
    let was_client = std::mem::replace(&mut state.client_text, client_text);
    let was_capturing = std::mem::replace(&mut state.native_capture, false);
    let kept_result = state.native_result.take();
    let ran = internal_run(Box::pin(execute_single_statement(database, state, &mut sink, sql, &[], true))).await;
    state.native_capture = was_capturing;
    state.native_result = kept_result;
    state.view_internal = was_internal;
    state.client_text = was_client;
    ran?;
    if state.statement_failed {
        return Ok(Err(state.statement_error.clone().unwrap_or_else(|| "statement failed".to_string())));
    }
    Ok(Ok(data_rows(sink.get_ref())))
}

/// The rows of `query` ([`sqlx_type_lookup`]), each `record_attributes`
/// cell the records of its type's relation. A failure has been recorded on
/// the session as any statement's is.
pub(super) async fn lookup(
    database: &Arc<Database>,
    state: &mut SessionState,
    query: &str,
) -> io::Result<Result<Vec<Vec<Option<String>>>, String>> {
    let rows = match session_rows(database, state, query).await? {
        Ok(rows) => rows,
        Err(e) => return Ok(Err(e)),
    };
    let mut answered = Vec::with_capacity(rows.len());
    for mut row in rows {
        row.resize(11, None);
        let relid = row[10].take().unwrap_or_default();
        let attributes = match relid.trim().parse::<i64>() {
            Ok(relid) if relid != 0 => {
                let sql = format!(
                    "SELECT attname::text, atttypid::text FROM pg_catalog.pg_attribute \
                     WHERE attrelid = {relid} AND NOT attisdropped AND attnum > 0 ORDER BY attnum"
                );
                match session_rows(database, state, &sql).await? {
                    Ok(found) => found
                        .into_iter()
                        .filter_map(|mut a| Some((a.get_mut(0)?.take()?, a.get_mut(1)?.take()?)))
                        .collect(),
                    Err(e) => return Ok(Err(e)),
                }
            }
            _ => Vec::new(),
        };
        row[10] = Some(record_array(&attributes));
        answered.push(row);
    }
    Ok(Ok(answered))
}

/// Sends `answered` as PostgreSQL types sqlx's columns.
pub(super) async fn send<S>(stream: &mut S, answered: &[Vec<Option<String>>], omit_description: bool) -> io::Result<()>
where
    S: AsyncWrite + Unpin,
{
    if !omit_description {
        // name, type oid, type length; table, column, modifier and format zero.
        let fields: [(&str, i32, i16); 11] = [
            ("oid", 26, 4),
            ("pretty_name", 25, -1),
            ("catalog_name", 25, -1),
            ("original_name", 25, -1),
            ("typtype", 18, 1),
            ("typcategory", 18, 1),
            ("typelem", 26, 4),
            ("typbasetype", 26, 4),
            ("rngsubtype", 26, 4),
            ("enum_labels", 1009, -1),
            ("record_attributes", 2287, -1),
        ];
        let mut payload = Vec::new();
        payload.extend_from_slice(&(fields.len() as i16).to_be_bytes());
        for (name, oid, len) in fields {
            payload.extend_from_slice(name.as_bytes());
            payload.push(0);
            payload.extend_from_slice(&0i32.to_be_bytes());
            payload.extend_from_slice(&0i16.to_be_bytes());
            payload.extend_from_slice(&oid.to_be_bytes());
            payload.extend_from_slice(&len.to_be_bytes());
            payload.extend_from_slice(&(-1i32).to_be_bytes());
            payload.extend_from_slice(&0i16.to_be_bytes());
        }
        send_message(stream, b'T', &payload).await?;
    }
    for row in answered {
        let cells: Vec<Option<&[u8]>> = row.iter().map(|c| c.as_deref().map(str::as_bytes)).collect();
        send_data_row(stream, &cells).await?;
    }
    send_command_complete(stream, &format!("SELECT {}", answered.len())).await
}

#[cfg(test)]
mod tests {
    use super::*;

    const SQLX: &str = "SELECT pg_type.oid,\npg_type.oid::regtype::text pretty_name,\ntypname catalog_name,\noriginal_name,\ntyptype,\ntypcategory,\nNULLIF(typelem, 0::oid) typelem,\nNULLIF(typbasetype, 0::oid) typbasetype,\nrngsubtype,\nCOALESCE((SELECT array_agg(enumlabel) FROM (SELECT *\nFROM pg_catalog.pg_enum\nWHERE enumtypid = pg_type.oid\nORDER BY enumsortorder) labels),\n'{}') enum_labels,\nCOALESCE(\n(SELECT array_agg((attname, atttypid)) FROM (SELECT *\nFROM pg_catalog.pg_attribute\nWHERE attrelid = pg_type.typrelid\nAND NOT attisdropped\nAND attnum > 0\nORDER BY attnum) attributes),\n'{}') record_attributes\nFROM (SELECT DISTINCT ON(lookup_oid) original_name, lookup_oid\nFROM (VALUES (NULL, 3614)) type_lookup(original_name, lookup_oid)\nORDER BY lookup_oid) type_lookup\nINNER JOIN pg_catalog.pg_type ON type_lookup.lookup_oid = pg_type.oid\nLEFT JOIN pg_catalog.pg_range ON pg_type.oid = pg_range.rngtypid";

    #[test]
    fn sqlx_s_query_is_recognised_and_its_records_replaced() {
        let q = sqlx_type_lookup(SQLX).expect("recognised");
        assert!(!q.contains("array_agg((attname"), "{q}");
        assert!(q.contains("pg_type.typrelid record_attributes"), "{q}");
        assert!(q.contains("enum_labels"), "{q}");
        assert!(q.ends_with(") sqlx_type_lookup"), "{q}");
        assert_eq!(sqlx_type_lookup("SELECT typname FROM pg_type"), None);
    }

    #[test]
    fn data_rows_are_read_from_a_run_s_output() {
        // RowDescription (skipped), two DataRows, CommandComplete.
        let mut out = vec![b'T', 0, 0, 0, 6, 0, 0];
        let row = |cells: &[Option<&str>]| {
            let mut body = (cells.len() as i16).to_be_bytes().to_vec();
            for c in cells {
                match c {
                    Some(v) => {
                        body.extend_from_slice(&(v.len() as i32).to_be_bytes());
                        body.extend_from_slice(v.as_bytes());
                    }
                    None => body.extend_from_slice(&(-1i32).to_be_bytes()),
                }
            }
            let mut m = vec![b'D'];
            m.extend_from_slice(&((body.len() + 4) as u32).to_be_bytes());
            m.extend_from_slice(&body);
            m
        };
        out.extend(row(&[Some("23"), None]));
        out.extend(row(&[Some("3614"), Some("tsvector")]));
        out.extend_from_slice(&[b'C', 0, 0, 0, 13]);
        out.extend_from_slice(b"SELECT 2\0");
        assert_eq!(
            data_rows(&out),
            vec![vec![Some("23".to_string()), None], vec![Some("3614".to_string()), Some("tsvector".to_string())]]
        );
    }

    #[test]
    fn records_are_written_as_postgresql_writes_them() {
        assert_eq!(record_array(&[]), "{}");
        assert_eq!(
            record_array(&[("a".into(), "23".into()), ("b c".into(), "25".into())]),
            r#"{"(a,23)","(\"b c\",25)"}"#
        );
    }
}
