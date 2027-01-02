//! The types a result's columns are described with where the engine's own do
//! not say them, a declared length or precision that a query carries through
//! and the catalogues' `oid`, `name` and `"char"`, and the binary values that
//! go out as these. Every expected answer is PostgreSQL 18's.

use super::feature_round_tests::{db, ok};
use super::owner_tests::{Session, session};
use super::param_type_tests::frames;
use super::untyped_param_tests::kinds;
use super::*;

/// Each column of a `RowDescription`: its name, its type and, after a colon,
/// its modifier.
fn shown(body: &[u8]) -> String {
    let int = |at: usize| i32::from_be_bytes(body[at..at + 4].try_into().unwrap());
    let mut at = 2;
    let mut out = Vec::new();
    for _ in 0..i16::from_be_bytes([body[0], body[1]]) {
        let end = at + body[at..].iter().position(|b| *b == 0).unwrap();
        let name = String::from_utf8_lossy(&body[at..end]);
        out.push(match int(end + 13) {
            -1 => format!("{name} {}", int(end + 7)),
            typmod => format!("{name} {}:{typmod}", int(end + 7)),
        });
        at = end + 19;
    }
    out.join(", ")
}

/// The values of a `DataRow`, in hexadecimal.
fn hexed(body: &[u8]) -> String {
    let mut at = 2;
    let mut out = Vec::new();
    for _ in 0..i16::from_be_bytes([body[0], body[1]]) {
        let length = i32::from_be_bytes(body[at..at + 4].try_into().unwrap());
        at += 4;
        if length < 0 {
            out.push("NULL".to_string());
            continue;
        }
        let end = at + length as usize;
        out.push(body[at..end].iter().map(|b| format!("{b:02x}")).collect());
        at = end;
    }
    out.join(" ")
}

/// What `said` describes and its rows, or its error.
fn answer(said: &[(u8, Vec<u8>)]) -> (String, String) {
    let mut described = String::new();
    let mut rows = Vec::new();
    for (kind, body) in said {
        match kind {
            b'T' => described = shown(body),
            b'D' => rows.push(hexed(body)),
            b'E' => described = String::from_utf8_lossy(body).replace('\0', " "),
            _ => {}
        }
    }
    (described, rows.join(" / "))
}

/// `sql` by the simple protocol.
pub(super) async fn simple(db: &Arc<Database>, s: &mut Session, sql: &str) -> (String, String) {
    Box::pin(handle_simple_query(db, &mut s.state, &mut s.server, sql)).await.unwrap();
    let said = frames(s, b"Z").await;
    if said.last().is_some_and(|(kind, _)| *kind == b'E') {
        frames(s, b"Z").await;
    }
    answer(&said)
}

/// `sql` prepared, described (`what`: the statement or the portal) and run
/// with binary results.
pub(super) async fn binary(db: &Arc<Database>, s: &mut Session, sql: &str, what: u8) -> (String, String) {
    s.state.error_in_batch = false;
    let parse = [&b"\0"[..], sql.as_bytes(), &b"\0\0\0"[..]].concat();
    Box::pin(handle_parse(db, &mut s.state, &mut s.server, &parse)).await.unwrap();
    let mut said = frames(s, b"1").await;
    // Nothing more is sent after an error.
    if said.last().is_some_and(|(kind, _)| *kind == b'E') {
        return answer(&said);
    }
    if what == b'S' {
        Box::pin(handle_describe(db, &mut s.state, &mut s.server, b"S\0")).await.unwrap();
        said.extend(frames(s, b"nT").await);
        if said.last().is_some_and(|(kind, _)| *kind == b'E') {
            return answer(&said);
        }
    }
    // No parameter, and the one format of every column.
    Box::pin(handle_bind(db, &mut s.state, &mut s.server, b"\0\0\0\0\0\0\0\x01\0\x01".to_vec())).await.unwrap();
    said.extend(frames(s, b"2").await);
    if what == b'P' {
        Box::pin(handle_describe(db, &mut s.state, &mut s.server, b"P\0")).await.unwrap();
        said.extend(frames(s, b"nT").await);
    }
    Box::pin(handle_execute(db, &mut s.state, &mut s.server, b"\0\0\0\0\0")).await.unwrap();
    said.extend(frames(s, b"C").await);
    s.state.error_in_batch = false;
    answer(&said)
}

/// The tables of these tests, in every storage and partitioned.
fn setups() -> Vec<Vec<String>> {
    const COLUMNS: &str = "(id int, v varchar(7), w varchar(9), m text, c char(4), n numeric(8,3))";
    let mut stores: Vec<&str> = kinds().to_vec();
    if stores.len() > 1 {
        stores.push(" USING column_only");
    }
    let mut out: Vec<Vec<String>> = stores.iter().map(|using| vec![format!("CREATE TABLE wt {COLUMNS}{using}")]).collect();
    out.push(vec![
        format!("CREATE TABLE wt {COLUMNS} PARTITION BY RANGE (id)"),
        "CREATE TABLE wt_1 PARTITION OF wt FOR VALUES FROM (0) TO (10)".to_string(),
    ]);
    for setup in &mut out {
        for sql in [
            "INSERT INTO wt VALUES (1, 'a', 'b', 'c', 'd', 1.5)",
            "CREATE VIEW wv AS SELECT id, v, n, coalesce(v, v) AS cv FROM wt",
            "CREATE TEMP TABLE tmp_w (v varchar(5), n numeric(6,2))",
        ] {
            setup.push(sql.to_string());
        }
    }
    out
}

/// A `varchar(n)` read through a derived table was `text` of no length, and
/// a `numeric(p,s)` had no precision: a driver that sizes a column by its
/// description took it for one without a limit.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_column_keeps_its_length_through_a_query() {
    let cases = [
        ("SELECT * FROM (SELECT v, n, c, id FROM wt) q", "v 1043:11, n 1700:524295, c 1042:8, id 23"),
        ("SELECT x.a, x.b FROM wt, LATERAL (SELECT wt.v AS a, wt.n AS b) x", "a 1043:11, b 1700:524295"),
        ("SELECT v FROM wt UNION SELECT v FROM wt", "v 1043:11"),
        ("SELECT v FROM wt UNION ALL SELECT w FROM wt", "v 1043"),
        ("SELECT v, n FROM wt EXCEPT SELECT m, n FROM wt", "v 1043:11, n 1700:524295"),
        ("WITH q AS (SELECT v, n FROM wt) SELECT * FROM q", "v 1043:11, n 1700:524295"),
        ("WITH RECURSIVE r (k, v) AS (SELECT id, v FROM wt UNION ALL SELECT k + 1, v FROM r WHERE k < 3) SELECT * FROM r", "k 23, v 1043:11"),
        ("SELECT (SELECT n FROM wt LIMIT 1), (SELECT v FROM wt LIMIT 1) AS v", "n 1700:524295, v 1043:11"),
        ("SELECT coalesce(v, 'x'), coalesce(v, v), coalesce(m, v), coalesce(n, 0), nullif(n, 1) FROM wt", "coalesce 1043, coalesce 1043:11, coalesce 25, coalesce 1700, nullif 1700:524295"),
        ("SELECT CASE WHEN id = 1 THEN v ELSE v END AS a, CASE WHEN id = 1 THEN v END AS b FROM wt", "a 1043:11, b 1043"),
        ("SELECT array_agg(v), ARRAY[v, v] AS l FROM wt GROUP BY v", "array_agg 1015, l 1015:11"),
        ("SELECT v, n, cv FROM wv", "v 1043:11, n 1700:524295, cv 1043:11"),
        ("SELECT q.* FROM (SELECT * FROM wv) q", "id 23, v 1043:11, n 1700:524295, cv 1043:11"),
        ("VALUES ('a'::varchar(3), 1.5::numeric(4,1))", "column1 1043:7, column2 1700:262149"),
        ("SELECT '1.5'::numeric(5,2) AS a, 'abc'::varchar(3) AS b, v::text AS t FROM wt", "a 1700:327686, b 1043:7, t 25"),
        ("SELECT v, n FROM tmp_w", "v 1043:9, n 1700:393222"),
        ("SELECT * FROM (SELECT v, n FROM tmp_w) q", "v 1043:9, n 1700:393222"),
        ("SELECT max(v) AS a, upper(v) AS b, v || 'x' AS d FROM wt GROUP BY v", "a 25, b 25, d 25"),
    ];
    let mut wrong = Vec::new();
    for setup in setups() {
        let db = db().await;
        let mut s = session(&db);
        for sql in &setup {
            ok(&db, &mut s, sql).await;
        }
        for (sql, expected) in cases {
            let how = [("simple", simple(&db, &mut s, sql).await), ("extended", binary(&db, &mut s, sql, b'S').await)];
            for (how, (got, _)) in how {
                if got != expected {
                    wrong.push(format!("[{how}] {} {sql}\n  expected {expected}\n  got      {got}", setup[0]));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// The catalogues' columns were `bigint` and `text`, which a typed driver
/// refuses to read as the `oid` and the `"char"` they are.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_catalogue_column_is_described_as_postgresqls() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE wt (id int, v varchar(7))").await;
    let mut wrong = Vec::new();
    for (sql, expected) in [
        ("SELECT oid, relname, relkind, relnamespace, relhasindex, relnatts FROM pg_class", "oid 26, relname 19, relkind 18, relnamespace 26, relhasindex 16, relnatts 21"),
        ("SELECT q.* FROM (SELECT oid AS o, relname AS r, relkind AS k FROM pg_class) q", "o 26, r 19, k 18"),
        ("WITH c AS (SELECT oid, relname FROM pg_catalog.pg_class) SELECT * FROM c", "oid 26, relname 19"),
        ("WITH RECURSIVE t (o, n, d) AS (SELECT oid, relname, 0::bigint FROM pg_class WHERE relname = 'wt' UNION ALL SELECT o, n, d + 1 FROM t WHERE d < 1) SELECT * FROM t", "o 26, n 19, d 20"),
        ("SELECT array_agg(oid) AS os, array_agg(relname) AS ns, array_agg(relkind) AS ks FROM pg_class", "os 1028, ns 1003, ks 1002"),
        ("SELECT oid, typname, typtype, typelem, typlen FROM pg_type", "oid 26, typname 19, typtype 18, typelem 26, typlen 21"),
        ("SELECT a.attname, a.atttypid, t.typname FROM pg_attribute a JOIN pg_type t ON t.oid = a.atttypid", "attname 19, atttypid 26, typname 19"),
        ("SELECT nspname FROM pg_namespace UNION SELECT relname FROM pg_class", "nspname 19"),
        ("SELECT pid, datname, usename, state FROM pg_stat_activity", "pid 23, datname 19, usename 19, state 25"),
        ("SELECT relid, relname, n_live_tup FROM pg_stat_user_tables", "relid 26, relname 19, n_live_tup 20"),
        ("SELECT 5::oid AS a, 'x'::name AS b, 'r'::\"char\" AS c, CAST(5 AS oid) AS d, CAST('x' AS pg_catalog.name) AS e", "a 26, b 19, c 18, d 26, e 19"),
        ("SELECT current_user, session_user, current_database(), current_schema", "current_user 19, session_user 19, current_database 19, current_schema 19"),
        ("SELECT coalesce(relkind, 'x') AS a, CASE relkind WHEN 'r' THEN 'table' ELSE 'other' END AS b, relname || 'x' AS c, oid::text AS d, count(*) AS n FROM pg_class GROUP BY relkind, relname, oid", "a 18, b 25, c 25, d 25, n 20"),
        ("SELECT max(oid) AS m, count(oid) AS n FROM pg_class", "m 26, n 20"),
        // The same names on a table of one's own.
        ("SELECT q.kind, q.relname FROM (SELECT v AS kind, id AS relname FROM wt) q", "kind 1043:11, relname 23"),
    ] {
        for got in [simple(&db, &mut s, sql).await.0, binary(&db, &mut s, sql, b'S').await.0] {
            if got != expected {
                wrong.push(format!("{sql}\n  expected {expected}\n  got      {got}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A client reads a binary value by the type it was told: four bytes of an
/// `oid`, where a `bigint` has eight.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_binary_value_is_of_the_type_described() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE wt (id int, v varchar(7), w varchar(9), m text, c char(4), n numeric(8,3))").await;
    ok(&db, &mut s, "INSERT INTO wt VALUES (1, 'a', 'b', 'c', 'd', 1.5)").await;
    let mut wrong = Vec::new();
    for (sql, expected) in [
        ("SELECT relname, relkind FROM pg_class WHERE relname = 'wt'", "7774 72"),
        ("SELECT q.* FROM (SELECT relname AS r, relkind AS k, relhasindex AS i FROM pg_class WHERE relname = 'wt') q", "7774 72 00"),
        ("SELECT oid, typname, typtype FROM pg_type WHERE typname = 'int4'", "00000017 696e7434 62"),
        ("SELECT array_agg(oid ORDER BY oid) AS os, array_agg(typname ORDER BY oid) AS ns, array_agg(typtype ORDER BY oid) AS ts FROM pg_type WHERE oid IN (20, 23)", "00000001000000000000001a000000020000000100000004000000140000000400000017 000000010000000000000013000000020000000100000004696e743800000004696e7434 000000010000000000000012000000020000000100000001620000000162"),
        ("SELECT 23::oid AS a, ARRAY[23::oid, NULL] AS b, 'x'::name AS c, NULL::oid AS d, 'a'::varchar(3) AS e", "00000017 00000001000000010000001a00000002000000010000000400000017ffffffff 78 NULL 61"),
        // An infinity is the end of its type's range.
        ("SELECT 'infinity'::date AS a, '-infinity'::timestamp AS b, 'infinity'::timestamptz AS c", "7fffffff 8000000000000000 7fffffffffffffff"),
        ("SELECT v, n, ARRAY[v] AS l FROM (SELECT * FROM wt) q", "61 000200000000000300011388 00000001000000000000041300000001000000010000000161"),
    ] {
        for what in [b'S', b'P'] {
            let (described, got) = binary(&db, &mut s, sql, what).await;
            if got != expected {
                wrong.push(format!("[{}] {sql} ({described})\n  expected {expected}\n  got      {got}", what as char));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    // As text they are written as before.
    let (described, got) = simple(&db, &mut s, "SELECT 23::oid AS a, 'r'::\"char\" AS b, 'x'::name AS c").await;
    assert_eq!((described.as_str(), got.as_str()), ("a 26, b 18, c 19", "3233 72 78"));
}

/// A cast names what has no name of its own after its type, which is not the
/// one the engine holds it as.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cast_to_a_type_of_the_catalogues_names_its_column() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE ot (id int, o oid, n name, ts timestamp(0))").await;
    ok(&db, &mut s, "INSERT INTO ot VALUES (5, 23, 'x', '2020-01-01')").await;
    let mut wrong = Vec::new();
    for (sql, expected) in [
        ("SELECT 5::oid, 'x'::name, 'r'::\"char\", CAST(5 AS oid), (5 + 1)::oid, 5::oid::text, 5::text::oid", "oid 26, name 19, char 18, oid 26, oid 26, text 25, oid 26"),
        ("SELECT pg_typeof(1), 'int4'::regtype, pg_typeof(id) AS t FROM ot", "pg_typeof 2206, regtype 2206, t 2206"),
        ("SELECT id::oid, max(id)::oid, 5::oid AS x, CASE WHEN true THEN 1 END::oid FROM ot GROUP BY id", "id 26, max 26, x 26, oid 26"),
        ("SELECT now()::timestamp(0), '10:00'::time(3), now()::timestamp(2) with time zone AS z, '1'::numeric(5,1), 'a'::varchar(3)", "now 1114:0, time 1083:3, z 1184:2, numeric 1700:327685, varchar 1043:7"),
        ("SELECT o, n, ts FROM ot", "o 26, n 19, ts 1114:0"),
        ("SELECT q.o, q.n, max(q.o), q.ts FROM (SELECT o, n, ts FROM ot) q GROUP BY 1, 2, 4", "o 26, n 19, max 26, ts 1114:0"),
    ] {
        for got in [simple(&db, &mut s, sql).await.0, binary(&db, &mut s, sql, b'S').await.0] {
            if got != expected {
                wrong.push(format!("{sql}\n  expected {expected}\n  got      {got}"));
            }
        }
    }
    for (sql, expected) in [
        ("SELECT o, n FROM ot", "00000017 78"),
        ("SELECT q.o FROM (SELECT o FROM ot) q", "00000017"),
        ("SELECT pg_typeof(id), 'text'::regtype FROM ot", "00000017 00000019"),
    ] {
        for what in [b'S', b'P'] {
            let (described, got) = binary(&db, &mut s, sql, what).await;
            if got != expected {
                wrong.push(format!("[{}] {sql} ({described})\n  expected {expected}\n  got      {got}", what as char));
            }
        }
    }
    let (_, got) = simple(&db, &mut s, "SELECT (id - 7)::oid FROM ot").await;
    if got != "34323934393637323934" {
        wrong.push(got);
    }
    let (described, _) = simple(&db, &mut s, "SELECT xmin FROM ot").await;
    if described != "xmin 28" {
        wrong.push(described);
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
