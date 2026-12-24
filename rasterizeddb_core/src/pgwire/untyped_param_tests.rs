//! A parameter bound as text with no type (libpq's `PQexecParams`, psql's
//! `\bind`, node-postgres) is read as the type of what it stands beside, as
//! PostgreSQL reads one. Every answer is PostgreSQL 18's.

use super::feature_round_tests::{Rows, column, db, ok};
use super::owner_tests::{Session, session};
use super::*;
use tokio::io::AsyncReadExt;

/// Parse, Bind and Execute of `sql` with untyped text values: the rows, or
/// the error's fields.
pub(super) async fn bound(db: &Arc<Database>, s: &mut Session, sql: &str, values: &[&str]) -> Result<Rows, String> {
    let parse = [&b"\0"[..], sql.as_bytes(), &b"\0\0\0"[..]].concat();
    // No formats: every value is text.
    let mut bind = b"\0\0\0\0".to_vec();
    bind.extend_from_slice(&(values.len() as i16).to_be_bytes());
    for v in values {
        bind.extend_from_slice(&(v.len() as i32).to_be_bytes());
        bind.extend_from_slice(v.as_bytes());
    }
    bind.extend_from_slice(&0i16.to_be_bytes());
    s.state.error_in_batch = false;
    Box::pin(handle_parse(db, &mut s.state, &mut s.server, &parse)).await.unwrap();
    // Nothing more is asked of a statement refused as it is parsed.
    if !s.state.error_in_batch {
        Box::pin(handle_bind(db, &mut s.state, &mut s.server, bind)).await.unwrap();
        Box::pin(handle_execute(db, &mut s.state, &mut s.server, b"\0\0\0\0\0")).await.unwrap();
    }
    s.state.error_in_batch = false;
    let mut rows = Vec::new();
    loop {
        let kind = s.client.read_u8().await.unwrap();
        let len = s.client.read_i32().await.unwrap() as usize;
        let mut body = vec![0u8; len - 4];
        s.client.read_exact(&mut body).await.unwrap();
        match kind {
            b'D' => {
                let n = i16::from_be_bytes([body[0], body[1]]);
                let mut at = 2;
                let mut row = Vec::new();
                for _ in 0..n {
                    let len = i32::from_be_bytes(body[at..at + 4].try_into().unwrap());
                    at += 4;
                    row.push((len >= 0).then(|| {
                        let text = String::from_utf8_lossy(&body[at..at + len as usize]).into_owned();
                        at += len as usize;
                        text
                    }));
                }
                rows.push(row);
            }
            b'C' | b'I' => return Ok(rows),
            b'E' => return Err(String::from_utf8_lossy(&body).into_owned()),
            _ => {}
        }
    }
}

/// The first column of the answer, joined.
async fn ids(db: &Arc<Database>, s: &mut Session, sql: &str, values: &[&str]) -> String {
    let rows = bound(db, s, sql, values).await.unwrap_or_else(|e| panic!("{sql} {values:?}: {e}"));
    column(&rows).join(",")
}

pub(super) fn kinds() -> &'static [&'static str] {
    if cfg!(all(feature = "columnar", not(feature = "enable_long_row"))) { &["", " USING columnar"] } else { &[""] }
}

async fn table(db: &Arc<Database>, s: &mut Session, using: &str) {
    ok(db, s, "DROP TABLE IF EXISTS p").await;
    ok(
        db,
        s,
        &format!(
            "CREATE TABLE p (id int PRIMARY KEY, r real, d8 float8, nu numeric, b8 bigint, iv interval, t text, \
             d date, e date, by bytea, vb varbit, mac macaddr, u uuid, j jsonb, bo bool){using}"
        ),
    )
    .await;
    ok(
        db,
        s,
        "INSERT INTO p VALUES (1, 41.4369, 41.4369, 1.50, 10, '0', '10', '2024-01-06', '2024-01-01', '5', '101', \
         '080020010203', '12345678901234567890123456789012', '5', true)",
    )
    .await;
    ok(db, s, "INSERT INTO p (id, r, iv, t) VALUES (2, 2, '1 day', 'x'), (3, 3, '-1 day', NULL)").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_real_column_is_compared_with_the_parameter_as_a_real() {
    let db = db().await;
    let mut s = session(&db);
    for using in kinds() {
        table(&db, &mut s, using).await;
        let v = "41.4369";
        for (clause, values, expected) in [
            ("r = $1", &[v][..], "1"),
            ("$1 = r", &[v], "1"),
            ("r = ($1)", &[v], "1"),
            ("p.r = $1", &[v], "1"),
            ("r > $1", &[v], ""),
            ("r >= $1", &[v], "1"),
            ("$1 < r", &[v], ""),
            ("r <> $1", &[v], "2,3"),
            ("r BETWEEN $1 AND $2", &[v, "50"], "1"),
            ("r IN ($1, $2)", &[v, "3"], "1,3"),
            ("r IS NOT DISTINCT FROM $1", &[v], "1"),
            ("r IS DISTINCT FROM $1", &[v], "2,3"),
            ("r = $1::real", &[v], "1"),
            ("id = $2 AND r = $1", &[v, "1"], "1"),
            // In double precision where that is the other side's type.
            ("d8 = $1", &[v], "1"),
            ("r::float8 = $1", &[v], ""),
            ("greatest(r, d8) = $1", &["2"], "2"),
        ] {
            let sql = format!("SELECT id FROM p WHERE {clause} ORDER BY id");
            assert_eq!(ids(&db, &mut s, &sql, values).await, expected, "{using}: {sql}");
        }
        assert_eq!(ids(&db, &mut s, "UPDATE p SET r = $1 WHERE id = $2 RETURNING r", &["1.1", "2"]).await, "1.1");
        assert_eq!(ids(&db, &mut s, "SELECT id FROM p WHERE r = $1", &["1.1"]).await, "2");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_parameter_takes_the_type_of_what_it_is_compared_with() {
    let db = db().await;
    let mut s = session(&db);
    for using in kinds() {
        table(&db, &mut s, using).await;
        for (clause, values, expected) in [
            ("iv = $1", &["0"][..], "1"),
            ("iv = $1::interval", &["0"], "1"),
            ("iv < $1", &["0"], "3"),
            ("$1 < iv", &["0"], "2"),
            ("iv IN ($1, $2)", &["0", "1"], "1"),
            ("iv BETWEEN $1 AND $2", &["0", "5"], "1"),
            ("iv IS DISTINCT FROM $1", &["0"], "2,3"),
            ("$1 IS NOT DISTINCT FROM iv", &["0"], "1"),
            ("iv = $1 OR $1 IS NULL", &["0"], "1"),
            ("iv = CAST($1 AS interval)", &["0"], "1"),
            ("coalesce(iv, '1 day') = $1", &["0"], "1"),
            ("t = $1", &["10"], "1"),
            ("t IS NOT DISTINCT FROM $1", &["10"], "1"),
            ("t IS DISTINCT FROM $1", &["10"], "2,3"),
            ("$1 = id::text", &["1"], "1"),
            ("by = $1", &["5"], "1"),
            ("vb = $1", &["101"], "1"),
            ("mac = $1", &["080020010203"], "1"),
            ("u = $1", &["12345678901234567890123456789012"], "1"),
            ("j = $1", &["5"], "1"),
            ("bo = $1", &["1"], "1"),
            // Numbers, as before: a key, an index, a list, an expression.
            ("id = $1", &["2"], "2"),
            ("id IN ($1, $2)", &["1", "3"], "1,3"),
            ("id = ANY($1)", &["{1,2}"], "1,2"),
            ("b8 = $1", &["10"], "1"),
            ("nu = $1", &["1.5"], "1"),
            ("id + $1 = 5", &["2"], "3"),
            ("id = $1 + 1", &["2"], "3"),
            ("abs($1) = id", &["-2"], "2"),
            // The difference of two dates is a number of days.
            ("d - e = $1", &["5"], "1"),
        ] {
            let sql = format!("SELECT id FROM p WHERE {clause} ORDER BY id");
            assert_eq!(ids(&db, &mut s, &sql, values).await, expected, "{using}: {sql}");
        }
        assert_eq!(ids(&db, &mut s, "SELECT sum(CASE WHEN iv < $1 THEN 1 ELSE 10 END) FROM p", &["0"]).await, "21");
        assert_eq!(ids(&db, &mut s, "SELECT count(*) FILTER (WHERE iv >= $1) FROM p", &["0"]).await, "2");
        assert_eq!(ids(&db, &mut s, "SELECT id FROM p ORDER BY id LIMIT $1 OFFSET $2", &["1", "1"]).await, "2");
        assert_eq!(ids(&db, &mut s, "SELECT $1::interval", &["0"]).await, "00:00:00");
        assert_eq!(ids(&db, &mut s, "SELECT CAST($1 AS bit(8))", &["101"]).await, "10100000");
        assert_eq!(ids(&db, &mut s, "SELECT $1::bit(8)", &["101"]).await, "10100000");
        assert_eq!(ids(&db, &mut s, "SELECT CAST($1 AS text)", &["007"]).await, "007");
        // Written: by the column's type.
        ok(&db, &mut s, "DELETE FROM p WHERE id > 1").await;
        bound(&db, &mut s, "INSERT INTO p (id, r, iv, t, vb) VALUES ($1, $2, $3, $4, $5)", &["7", "41.4369", "0", "007", "011"])
            .await
            .unwrap();
        assert_eq!(
            ok(&db, &mut s, "SELECT r, iv, t, vb FROM p WHERE id = 7").await,
            [["41.4369", "00:00:00", "007", "011"].map(|v| Some(v.to_string())).to_vec()]
        );
        assert_eq!(ids(&db, &mut s, "UPDATE p SET iv = $1, t = $2 WHERE id = $3 RETURNING t", &["0", "008", "7"]).await, "008");
    }
}
