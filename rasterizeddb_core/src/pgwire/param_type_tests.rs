//! What a client is told of a statement before it runs: its parameters'
//! types, its columns' names and types, and the names it cannot be prepared
//! with; and what the portals and copies that follow send. Every expected
//! answer is PostgreSQL 18's.

use super::feature_round_tests::{column, db, ok};
use super::owner_tests::{Session, session};
use super::untyped_param_tests::bound;
use super::*;
use tokio::io::AsyncReadExt;

/// The messages up to the first of `ends` or an error.
pub(super) async fn frames(s: &mut Session, ends: &[u8]) -> Vec<(u8, Vec<u8>)> {
    let mut out = Vec::new();
    loop {
        let kind = s.client.read_u8().await.unwrap();
        let len = s.client.read_i32().await.unwrap() as usize;
        let mut body = vec![0u8; len - 4];
        s.client.read_exact(&mut body).await.unwrap();
        out.push((kind, body));
        if ends.contains(&kind) || kind == b'E' {
            return out;
        }
    }
}

/// An error's code and message.
fn error_of(body: &[u8]) -> String {
    let text = String::from_utf8_lossy(body).into_owned();
    let field = |tag: char| text.split('\0').find_map(|f| f.strip_prefix(tag)).unwrap_or("").to_string();
    format!("{} {}", field('C'), field('M'))
}

/// Each column's name and type of a `RowDescription`.
fn columns_of(body: &[u8]) -> Vec<(String, i32)> {
    let n = i16::from_be_bytes([body[0], body[1]]);
    let mut at = 2;
    let mut out = Vec::new();
    for _ in 0..n {
        let end = at + body[at..].iter().position(|b| *b == 0).unwrap();
        let name = String::from_utf8_lossy(&body[at..end]).into_owned();
        out.push((name, i32::from_be_bytes(body[end + 7..end + 11].try_into().unwrap())));
        at = end + 19;
    }
    out
}

pub(super) type Described = (Vec<i32>, Option<Vec<(String, i32)>>);

/// Parse of `sql` with no types declared, and Describe of the statement: its
/// parameters' types and its columns, or the error.
pub(super) async fn described(db: &Arc<Database>, s: &mut Session, sql: &str) -> Result<Described, String> {
    s.state.error_in_batch = false;
    let parse = [&b"\0"[..], sql.as_bytes(), &b"\0\0\0"[..]].concat();
    Box::pin(handle_parse(db, &mut s.state, &mut s.server, &parse)).await.unwrap();
    let said = frames(s, b"1").await;
    if let Some((b'E', body)) = said.last() {
        return Err(error_of(body));
    }
    Box::pin(handle_describe(db, &mut s.state, &mut s.server, b"S\0")).await.unwrap();
    let said = frames(s, b"nT").await;
    s.state.error_in_batch = false;
    let mut params = Vec::new();
    for (kind, body) in said {
        match kind {
            b't' => params = body[2..].chunks(4).map(|c| i32::from_be_bytes(c.try_into().unwrap())).collect(),
            b'T' => return Ok((params, Some(columns_of(&body)))),
            b'n' => return Ok((params, None)),
            b'E' => return Err(error_of(&body)),
            _ => {}
        }
    }
    unreachable!()
}

async fn tables(db: &Arc<Database>, s: &mut Session) {
    ok(
        db,
        s,
        "CREATE TABLE w (id int PRIMARY KEY, big bigint, n numeric, t text, d date, ts timestamp, tm time, iv interval, \
         arr int[], j jsonb)",
    )
    .await;
    ok(
        db,
        s,
        "INSERT INTO w VALUES (1, 10, 1.5, '10', '2024-01-05', '2024-01-05 10:00:00', '10:00', '1 day', '{1,2}', '{\"a\":1}'), \
         (2, 20, 2.5, 'x', '2024-01-06', '2024-01-06 10:00:00', '11:00', '2 days', '{3}', '[1]')",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_untyped_parameter_is_described_by_what_it_stands_beside() {
    let db = db().await;
    let mut s = session(&db);
    tables(&db, &mut s).await;
    for (sql, want) in [
        ("select id + $1 from w", &[23][..]),
        ("select ts + $1 from w", &[1186]),
        ("select iv * $1 from w", &[701]),
        ("select ts - $1 from w", &[1114]),
        ("select t || $1 from w", &[25]),
        ("select arr || $1 from w", &[1007]),
        ("select j || $1 from w", &[3802]),
        ("select $1 + iv from w", &[1186]),
        ("select '\\x01'::bytea || $1", &[17]),
        ("select t::varchar = any($1) from w", &[1009]),
        ("select j ->> $1 from w", &[25]),
        ("select j ?| $1 from w", &[1009]),
        ("select j @> $1 from w", &[3802]),
        ("select arr @> $1 from w", &[1007]),
        ("select $1 = any(arr) from w", &[23]),
        ("select id = any($1) from w", &[1007]),
        ("select coalesce(id, $1) from w", &[23]),
        ("select coalesce($1, id::bigint, n) from w", &[1700]),
        ("select coalesce($1, $2) from w", &[25, 25]),
        ("select nullif(id, $1) from w", &[23]),
        ("select greatest(d, $1) from w", &[1082]),
        ("select case when $1 then 1 end from w", &[16]),
        ("select case when id = 1 then $1 else id end from w", &[23]),
        ("select case id when $1 then 1 end from w", &[23]),
        ("select sum(id) + $1 from w", &[20]),
        ("select lag(id, $1) over (order by id) from w", &[23]),
        ("select count(*) from w where (id, t) = ($1, $2)", &[23, 25]),
        ("select count(*) from w where (id, t) in (($1, $2), ($3, $4))", &[23, 25, 23, 25]),
        ("select id from w group by id having count(*) > $1", &[20]),
        ("select interval '1 day' * $1", &[701]),
        ("select 1 union select $1", &[23]),
        ("select id, t from w union all select $1, $2", &[23, 25]),
        ("select $1 in (id, 5) from w", &[23]),
        ("select id + 1 between $1 and $2 from w", &[23, 23]),
        ("select left(t, $1) from w", &[23]),
        ("select substr(t, $1, $2) from w", &[23, 23]),
        // The cast's type, an array's as it is written.
        ("select $1::oid[]", &[1028]),
        ("select array[$1::int, $2::int]", &[23, 23]),
        ("select id from w where id = any($1::int[])", &[1007]),
        ("select $1::int4range", &[3904]),
        ("insert into w (id, d, j) values ($1, $2, $3)", &[23, 1082, 3802]),
        ("update w set iv = $1 where ts > $2", &[1186, 1114]),
        ("with x as (insert into w values ($1, $2) returning id) select * from x", &[23, 20]),
        ("with x as (insert into w (d, id) values ($1, $2) returning id) select t from w where d = $1 and big > $3", &[1082, 23, 20]),
        ("with q as (select 1 as a) insert into w (id, iv) values ($1, $2)", &[23, 1186]),
    ] {
        let (params, _) = described(&db, &mut s, sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(params, want, "{sql}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_untyped_number_beside_a_date_or_text_is_read_as_one() {
    let db = db().await;
    let mut s = session(&db);
    tables(&db, &mut s).await;
    for (sql, values, want) in [
        ("select nullif(d, $1) is null from w order by id", &["20240105"][..], "t,f"),
        ("select case d when $1 then 'same' else 'other' end from w order by id", &["20240105"], "same,other"),
        ("select id from w where (ts, id) > ($1, $2) order by id", &["20240106", "0"], "2"),
        ("select id from w where date_trunc('day', ts) = $1", &["20240105"], "1"),
        ("select max(d) = $1 from w", &["20240106"], "t"),
        ("select id from w where (t, id) = ($1, $2)", &["10", "1"], "1"),
        ("select id from w where $1 in (t, 'y')", &["10"], "1"),
        ("select coalesce(t, $1) from w order by id", &["5"], "10,x"),
        ("select $1::interval < $2::interval", &["9 days", "10 days"], "t"),
        ("select $1::date = $2::date", &["20240105", "2024-01-05"], "t"),
    ] {
        let rows = bound(&db, &mut s, sql, values).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(column(&rows).join(","), want, "{sql}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cast_parameter_is_described_and_sent_as_the_cast_says() {
    let db = db().await;
    let mut s = session(&db);
    tables(&db, &mut s).await;
    for (sql, name, oid) in [
        ("select $1::bool", "bool", 16),
        ("select $1::time", "time", 1083),
        ("select $1::bytea", "bytea", 17),
        ("select coalesce($1::date, null)", "coalesce", 1082),
        ("select case when true then $1::interval end", "case", 1186),
        ("values ($1::time)", "column1", 1083),
        ("select x from (select $1::uuid as x) q", "x", 2950),
        ("with q as (select $1::jsonb as x) select x from q", "x", 3802),
    ] {
        let (_, columns) = described(&db, &mut s, sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(columns, Some(vec![(name.to_string(), oid)]), "{sql}");
    }
    // The bytes are the type's: 01:02:03 in microseconds.
    for sql in ["select $1::time", "values ($1::time)", "select coalesce($1::time, null)", "select x from (select $1::time as x) q"] {
        described(&db, &mut s, sql).await.unwrap();
        // The value as text, the result binary.
        let bind = [&b"\0\0\0\0\0\x01\0\0\0\x0801:02:03"[..], &b"\0\x01\0\x01"[..]].concat();
        handle_bind(&db, &mut s.state, &mut s.server, bind).await.unwrap();
        Box::pin(handle_execute(&db, &mut s.state, &mut s.server, b"\0\0\0\0\0")).await.unwrap();
        let said = frames(&mut s, b"C").await;
        let row = said.iter().find(|(kind, _)| *kind == b'D').unwrap_or_else(|| panic!("{sql}: {said:?}"));
        assert_eq!(row.1, [&b"\0\x01\0\0\0\x08"[..], &3_723_000_000i64.to_be_bytes()[..]].concat(), "{sql}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn arrays_and_windows_are_described_by_what_they_hold() {
    let db = db().await;
    let mut s = session(&db);
    tables(&db, &mut s).await;
    ok(&db, &mut s, "CREATE VIEW vw AS SELECT id, big, t FROM w").await;
    for (sql, name, oid) in [
        ("select array_agg(id) from w", "array_agg", 1007),
        ("select array_agg(big order by id) from w", "array_agg", 1016),
        ("select array_agg(d) from w", "array_agg", 1182),
        ("select array_agg(t) from w", "array_agg", 1009),
        ("select coalesce(array_agg(id), '{}') from w", "coalesce", 1007),
        ("select first_value(arr) over (order by id) from w", "first_value", 1007),
        ("select sum(id + 1) over (order by id) from vw", "sum", 20),
        ("select row_number() over (order by id + 1) from (select id from w) q", "row_number", 20),
        ("with q as (select id, big from w) select sum(big * 2) over () from q", "sum", 1700),
    ] {
        let (_, columns) = described(&db, &mut s, sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(columns, Some(vec![(name.to_string(), oid)]), "{sql}");
    }
    let named = ok(
        &db,
        &mut s,
        "SELECT udt_name FROM information_schema.columns WHERE table_name = 'w' AND column_name = 'arr'",
    )
    .await;
    assert_eq!(column(&named), ["_int4"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_undefined_name_is_told_when_the_statement_is_prepared() {
    let db = db().await;
    let mut s = session(&db);
    tables(&db, &mut s).await;
    for (sql, want) in [
        ("select id from nox", "42P01 relation \"nox\" does not exist"),
        ("select w.id from w join nox on nox.id = w.id", "42P01 relation \"nox\" does not exist"),
        ("insert into nox values (1)", "42P01 relation \"nox\" does not exist"),
        ("update nox set a = 1", "42P01 relation \"nox\" does not exist"),
        ("delete from nox where a = $1", "42P01 relation \"nox\" does not exist"),
        ("select nocol from w", "42703 column \"nocol\" does not exist"),
        ("select id from w order by nocol", "42703 column \"nocol\" does not exist"),
        ("insert into w (id, nocol) values (1, 2)", "42703 column \"nocol\" of relation \"w\" does not exist"),
        ("update w set nocol = 1", "42703 column \"nocol\" of relation \"w\" does not exist"),
        ("update w set big = nocol + 1", "42703 column \"nocol\" does not exist"),
        ("delete from w where nocol = 1", "42703 column \"nocol\" does not exist"),
        ("select nofn(1)", "42883 function nofn(integer) does not exist"),
        ("select nofn(id) from w", "42883 function nofn(integer) does not exist"),
    ] {
        assert_eq!(described(&db, &mut s, sql).await.err().as_deref(), Some(want), "{sql}");
    }
    // What does resolve is prepared as before.
    ok(&db, &mut s, "CREATE TABLE \"Mixed\" (id int, \"Name\" text)").await;
    ok(&db, &mut s, "CREATE VIEW vw AS SELECT id FROM w").await;
    ok(&db, &mut s, "CREATE SEQUENCE sq").await;
    ok(&db, &mut s, "CREATE TEMP TABLE tt (a int)").await;
    for sql in [
        "insert into tt (a) values ($1)",
        "insert into \"Mixed\" (id, \"Name\") values ($1, $2)",
        "update \"Mixed\" m set \"Name\" = m.\"Name\" || $1 where m.id = $2",
        "insert into w (id) select id + 10 from vw",
        "insert into w (id, t) values (nextval('sq'), 'a') on conflict (id) do update set t = excluded.t",
        "insert into w (id, j) select w.id + 20, to_jsonb(w) from w",
        "update w set ts = now() where extract(year from ts) = 2024 and t is distinct from 'q'",
        "delete from w using vw where w.id = vw.id and w.id > 100",
        "with gone as (select id from w where id > 100) delete from w where id in (select id from gone)",
    ] {
        let (_, columns) = described(&db, &mut s, sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(columns, None, "{sql}");
    }
}

/// Binds the unnamed statement to `portal` and runs it for `rows` rows
/// (none: it is left bound): the first values it sent.
async fn portal(db: &Arc<Database>, s: &mut Session, portal: &str, rows: i32) -> Vec<String> {
    handle_bind(db, &mut s.state, &mut s.server, [portal.as_bytes(), &b"\0\0\0\0\0\0\0\0"[..]].concat()).await.unwrap();
    frames(s, b"2").await;
    if rows == 0 { Vec::new() } else { execute(db, s, portal, rows).await }
}

async fn execute(db: &Arc<Database>, s: &mut Session, portal: &str, rows: i32) -> Vec<String> {
    let payload = [portal.as_bytes(), &b"\0"[..], &rows.to_be_bytes()[..]].concat();
    Box::pin(handle_execute(db, &mut s.state, &mut s.server, &payload)).await.unwrap();
    values(&frames(s, b"Cs").await)
}

/// The first value of each row, and the tag or the error that ends them.
fn values(said: &[(u8, Vec<u8>)]) -> Vec<String> {
    said.iter()
        .filter_map(|(kind, body)| match kind {
            b'D' => {
                // (The columns' number, and then each value behind its length.)
                let length = i32::from_be_bytes(body[2..6].try_into().unwrap()) as usize;
                Some(String::from_utf8_lossy(&body[6..6 + length]).into_owned())
            }
            b'C' => Some(String::from_utf8_lossy(&body[..body.len() - 1]).into_owned()),
            b'E' => Some(error_of(body)),
            _ => None,
        })
        .collect()
}

async fn simple(db: &Arc<Database>, s: &mut Session, sql: &str) -> Vec<String> {
    Box::pin(handle_simple_query(db, &mut s.state, &mut s.server, sql)).await.unwrap();
    values(&frames(s, b"C").await)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_portal_is_moved_and_fetched_from_by_its_name() {
    let db = db().await;
    // (the statement, its answer, what the portal's next two rows then are)
    for (sql, answer, then) in [
        ("MOVE FORWARD 5 IN p1", &["MOVE 5"][..], &["9", "10"][..]),
        ("FETCH 2 FROM p1", &["4", "5", "FETCH 2"], &["6", "7"]),
        ("MOVE ALL IN p1", &["MOVE 17"], &["SELECT 0"]),
        ("MOVE 0 IN p1", &["MOVE 1"], &["4", "5"]),
        ("FETCH ABSOLUTE 6 FROM p1", &["6", "FETCH 1"], &["7", "8"]),
    ] {
        let mut s = session(&db);
        ok(&db, &mut s, "BEGIN").await;
        described(&db, &mut s, "SELECT g FROM generate_series(1, 20) AS g(g)").await.unwrap();
        assert_eq!(portal(&db, &mut s, "p1", 3).await, ["1", "2", "3"], "{sql}");
        assert_eq!(simple_until_ready(&db, &mut s, sql).await, answer, "{sql}");
        assert_eq!(execute(&db, &mut s, "p1", 2).await, then, "{sql}");
    }
    // One that has not run yet, and the refusals.
    let mut s = session(&db);
    ok(&db, &mut s, "BEGIN").await;
    described(&db, &mut s, "SELECT g FROM generate_series(1, 20) AS g(g)").await.unwrap();
    portal(&db, &mut s, "p2", 0).await;
    assert_eq!(simple_until_ready(&db, &mut s, "MOVE 2 IN p2").await, ["MOVE 2"]);
    assert_eq!(execute(&db, &mut s, "p2", 2).await, ["3", "4"]);
    assert_eq!(simple_until_ready(&db, &mut s, "CLOSE p2").await, ["CLOSE CURSOR"]);
    portal(&db, &mut s, "p3", 3).await;
    assert_eq!(simple(&db, &mut s, "MOVE BACKWARD 1 IN p3").await, ["55000 cursor can only scan forward"]);
}

/// A driver that knows a statement's columns binds it and asks for no
/// description: `FETCH` gives the rows of such a portal too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_portal_that_was_never_described_is_fetched_from() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "BEGIN").await;
    let parse = [&b"q1\0SELECT g, g * 2 AS d FROM generate_series(1, 9) AS g(g)\0"[..], &b"\0\0"[..]].concat();
    handle_parse(&db, &mut s.state, &mut s.server, &parse).await.unwrap();
    frames(&mut s, b"1").await;
    for name in ["p4", "p5"] {
        let bind = [name.as_bytes(), &b"\0q1\0\0\0\0\0\0\0"[..]].concat();
        handle_bind(&db, &mut s.state, &mut s.server, bind).await.unwrap();
        frames(&mut s, b"2").await;
    }
    assert_eq!(simple_until_ready(&db, &mut s, "FETCH 2 FROM p4").await, ["1", "2", "FETCH 2"]);
    assert_eq!(execute(&db, &mut s, "p4", 2).await, ["3", "4"]);
    // The `FETCH` itself is described as the portal's rows are.
    let (_, columns) = described(&db, &mut s, "FETCH 2 FROM p5").await.unwrap();
    assert_eq!(columns, Some(vec![("g".to_string(), 23), ("d".to_string(), 23)]));
    assert_eq!(execute(&db, &mut s, "p5", 1).await, ["1"]);
    assert_eq!(simple_until_ready(&db, &mut s, "FETCH ALL FROM p5").await.len(), 9);
}

/// asyncpg reads a `FETCH` in binary: an `oid` of a cursor came in the eight
/// bytes the engine keeps it in, and one of a portal was described as a
/// `bigint`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fetch_sends_an_oid_as_one() {
    let db = db().await;
    let mut s = session(&db);
    let query = "SELECT g::oid AS o, '{1,2}'::oid[] AS a, 'b'::name AS n FROM generate_series(7, 9) AS g(g)";
    ok(&db, &mut s, "BEGIN").await;
    ok(&db, &mut s, &format!("DECLARE k CURSOR FOR {query}")).await;
    let parse = [&b"q1\0"[..], query.as_bytes(), &b"\0\0\0"[..]].concat();
    handle_parse(&db, &mut s.state, &mut s.server, &parse).await.unwrap();
    frames(&mut s, b"1").await;
    handle_bind(&db, &mut s.state, &mut s.server, b"p8\0q1\0\0\0\0\0\0\x01\0\x01".to_vec()).await.unwrap();
    frames(&mut s, b"2").await;
    let row = b"\0\x03\0\0\0\x04\0\0\0\x07\
                \0\0\0\x24\0\0\0\x01\0\0\0\0\0\0\0\x1a\0\0\0\x02\0\0\0\x01\0\0\0\x04\0\0\0\x01\0\0\0\x04\0\0\0\x02\
                \0\0\0\x01b";
    let (_, columns) = described(&db, &mut s, "SELECT '{1}'::oid[], '{a}'::name[], 'b'::name").await.unwrap();
    assert_eq!(columns.unwrap(), [("oid".to_string(), 1028), ("name".to_string(), 1003), ("name".to_string(), 19)]);
    for name in ["k", "p8"] {
        let (_, columns) = described(&db, &mut s, &format!("FETCH 1 FROM {name}")).await.unwrap();
        assert_eq!(columns.unwrap().iter().map(|(_, oid)| *oid).collect::<Vec<_>>(), [26, 1028, 19], "{name}");
        handle_bind(&db, &mut s.state, &mut s.server, b"\0\0\0\0\0\0\0\x01\0\x01".to_vec()).await.unwrap();
        frames(&mut s, b"2").await;
        Box::pin(handle_execute(&db, &mut s.state, &mut s.server, b"\0\0\0\0\0")).await.unwrap();
        let said = frames(&mut s, b"CE").await;
        let sent = said.iter().find(|(kind, _)| *kind == b'D').unwrap_or_else(|| panic!("{name}: no row"));
        assert_eq!(sent.1, row, "{name}");
    }
}

/// [`simple`], and the `ReadyForQuery` after it.
async fn simple_until_ready(db: &Arc<Database>, s: &mut Session, sql: &str) -> Vec<String> {
    Box::pin(handle_simple_query(db, &mut s.state, &mut s.server, sql)).await.unwrap();
    values(&frames(s, b"Z").await)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_binary_copy_sends_its_header_with_the_first_row() {
    let db = db().await;
    let mut s = session(&db);
    tables(&db, &mut s).await;
    let header = b"PGCOPY\n\xff\r\n\0\0\0\0\0\0\0\0\0";
    let one = b"\0\x01\0\0\0\x04\0\0\0\x01";
    let two = b"\0\x01\0\0\0\x04\0\0\0\x02";
    for (sql, want) in [
        (
            "COPY (SELECT id FROM w ORDER BY id) TO STDOUT (FORMAT binary)",
            vec![[&header[..], &one[..]].concat(), two.to_vec(), vec![0xff, 0xff]],
        ),
        ("COPY (SELECT id FROM w WHERE id > 5) TO STDOUT (FORMAT binary)", vec![[&header[..], &[0xff, 0xff][..]].concat()]),
    ] {
        Box::pin(handle_simple_query(&db, &mut s.state, &mut s.server, sql)).await.unwrap();
        let said = frames(&mut s, b"Z").await;
        let data: Vec<Vec<u8>> = said.into_iter().filter(|(kind, _)| *kind == b'd').map(|(_, body)| body).collect();
        assert_eq!(data, want, "{sql}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_percentile_s_fraction_may_be_cast() {
    let db = db().await;
    let mut s = session(&db);
    tables(&db, &mut s).await;
    for fraction in ["0.5", "0.5::float8", "'0.5'::float8", "0.5::double precision", "0.5::numeric"] {
        let sql = format!("SELECT percentile_cont({fraction}) WITHIN GROUP (ORDER BY id) FROM w");
        assert_eq!(column(&ok(&db, &mut s, &sql).await), ["1.5"], "{sql}");
    }
}

/// A subquery's NULL has its column's type, from no row and from a row that
/// holds one: it was text, and over a float8 column refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_null_of_a_subquery_is_described_by_its_type() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE nn (a float8, b int)").await;
    let sql = "SELECT (SELECT a FROM nn) AS a, (SELECT sum(b) FROM nn) AS s, (SELECT max(b) FROM nn) AS m, \
               (SELECT array_agg(a) FROM nn) AS g, (SELECT b > 1 FROM nn) AS c";
    // Within an expression of a derived table too, over a catalogue.
    let derived = "WITH x AS (SELECT * FROM (SELECT CASE WHEN t.oid = 1 THEN (SELECT max(b) FROM nn) END AS m, \
                   coalesce(NULL, (SELECT max(a) FROM nn)) AS a FROM pg_type t) q) SELECT * FROM x";
    for (row, types) in [("", [701, 20, 23, 1022, 16]), ("INSERT INTO nn VALUES (NULL, NULL)", [701, 20, 23, 1022, 16])] {
        if !row.is_empty() {
            ok(&db, &mut s, row).await;
        }
        let (_, columns) = described(&db, &mut s, sql).await.unwrap();
        assert_eq!(columns.unwrap().iter().map(|(_, oid)| *oid).collect::<Vec<_>>(), types, "{row}");
        ok(&db, &mut s, sql).await;
        let (_, columns) = described(&db, &mut s, derived).await.unwrap();
        assert_eq!(columns.unwrap().iter().map(|(_, oid)| *oid).collect::<Vec<_>>(), [23, 701], "{row}");
    }
}

/// asyncpg looks a type up by a query of its own, whose answer it reads only
/// as `"char"` and `oid[]`: anything else had it ask again without end.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn asyncpgs_type_lookup_is_described_in_types_it_reads() {
    let db = db().await;
    let mut s = session(&db);
    let sql = "WITH RECURSIVE typeinfo_tree(oid, kind, elemtype, attrtypoids, depth) AS (\
               SELECT ti.oid, ti.kind, ti.elemtype, ti.attrtypoids, 0 FROM (SELECT t.oid AS oid, t.typtype AS kind, t.typelem AS elemtype, \
               (CASE WHEN t.typtype = 'c' THEN (SELECT array_agg(ia.atttypid ORDER BY ia.attnum) FROM pg_attribute ia) ELSE NULL END) AS attrtypoids \
               FROM pg_catalog.pg_type AS t) AS ti WHERE ti.oid = any($1::oid[])) \
               SELECT DISTINCT * FROM typeinfo_tree ORDER BY depth DESC";
    let (params, columns) = described(&db, &mut s, sql).await.unwrap();
    assert_eq!(params, [1028]);
    let oid = |name: &str| columns.as_ref().unwrap().iter().find(|(n, _)| n == name).unwrap().1;
    assert_eq!((oid("kind"), oid("attrtypoids")), (18, 1028));
    // A column of the name in another query is what it is.
    let (_, columns) = described(&db, &mut s, "SELECT t AS kind FROM (SELECT 'x'::text AS t) q").await.unwrap();
    assert_eq!(columns, Some(vec![("kind".to_string(), 25)]));
}

/// asyncpg without its cache prepares the unnamed statement again for each
/// run and describes only the first: its `oid` came in eight bytes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_statement_prepared_again_sends_the_types_it_was_told() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE bo (id int)").await;
    ok(&db, &mut s, "INSERT INTO bo VALUES (7)").await;
    let oid = |v: u32| [&b"\0\0\0\x04"[..], &v.to_be_bytes()].concat();
    for (sql, want) in [
        ("SELECT 23::oid", oid(23)),
        ("SELECT oid FROM pg_type WHERE typname = 'int4'", oid(23)),
        ("SELECT id FROM bo", oid(7)),
        ("SELECT 7::bigint", [&b"\0\0\0\x08"[..], &7i64.to_be_bytes()].concat()),
        ("INSERT INTO bo VALUES (8) RETURNING id, 5::oid", [oid(8), oid(5)].concat()),
    ] {
        for describe in [true, false] {
            let parse = [&b"\0"[..], sql.as_bytes(), &b"\0\0\0"[..]].concat();
            Box::pin(handle_parse(&db, &mut s.state, &mut s.server, &parse)).await.unwrap();
            frames(&mut s, b"1").await;
            if describe {
                Box::pin(handle_describe(&db, &mut s.state, &mut s.server, b"S\0")).await.unwrap();
                frames(&mut s, b"T").await;
            }
            // No parameters; every column in binary.
            handle_bind(&db, &mut s.state, &mut s.server, b"\0\0\0\0\0\0\0\x01\0\x01".to_vec()).await.unwrap();
            frames(&mut s, b"2").await;
            Box::pin(handle_execute(&db, &mut s.state, &mut s.server, b"\0\0\0\0\0")).await.unwrap();
            let said = frames(&mut s, b"CE").await;
            let row = said.iter().find(|(kind, _)| *kind == b'D').unwrap_or_else(|| panic!("{sql}: no row"));
            assert_eq!(row.1[2..], want[..], "{sql}, described: {describe}");
        }
    }
}
