//! SQL cursors through a session (`cursors`). Every expected answer is
//! PostgreSQL 18's unless a test says otherwise.

use super::feature_round_tests::{Rows, column, db, ok, q};
use super::owner_tests::{Session, session};
use super::*;
use tokio::io::AsyncReadExt;

fn code(error: &str) -> &str {
    error.split('\0').find_map(|field| field.strip_prefix('C')).unwrap_or("")
}

async fn refused(db: &Arc<Database>, s: &mut Session, sql: &str, want: &str) -> String {
    match q(db, s, sql).await {
        Ok(rows) => panic!("{sql}: expected {want}, got {rows:?}"),
        Err(e) => {
            assert_eq!(code(&e), want, "{sql}: {e}");
            e
        }
    }
}

/// The messages up to the first of `ends` or an error.
async fn frames(s: &mut Session, ends: &[u8]) -> Vec<(u8, Vec<u8>)> {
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

/// The tag of a simple query of one statement.
async fn tag(db: &Arc<Database>, s: &mut Session, sql: &str) -> String {
    Box::pin(handle_simple_query(db, &mut s.state, &mut s.server, sql)).await.unwrap();
    let said = frames(s, b"Z").await;
    let done = said.iter().find(|(kind, _)| *kind == b'C').unwrap_or_else(|| panic!("{sql}: {said:?}"));
    String::from_utf8_lossy(&done.1[..done.1.len() - 1]).into_owned()
}

/// `t`: ids 1 to 10.
async fn ten(db: &Arc<Database>, s: &mut Session) {
    ok(db, s, "CREATE TABLE t (id INT PRIMARY KEY, v TEXT)").await;
    ok(db, s, "INSERT INTO t SELECT n, 'v' || n FROM generate_series(1, 10) AS g(n)").await;
}

fn ids(rows: &Rows) -> String {
    column(rows).join(",")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cursor_goes_where_postgresql_goes() {
    let db = db().await;
    let mut s = session(&db);
    ten(&db, &mut s).await;
    assert_eq!(tag(&db, &mut s, "DECLARE h CURSOR WITH HOLD FOR SELECT id, v FROM t ORDER BY id").await, "DECLARE CURSOR");
    let steps = [
        ("FETCH h", "1"),
        ("FETCH 2 FROM h", "2,3"),
        ("MOVE 3 IN h", "MOVE 3"),
        ("FETCH PRIOR FROM h", "5"),
        ("FETCH BACKWARD 2 FROM h", "4,3"),
        ("FETCH 0 FROM h", "3"),
        ("FETCH ABSOLUTE 5 FROM h", "5"),
        ("FETCH RELATIVE -2 h", "3"),
        ("FETCH LAST IN h", "10"),
        ("FETCH NEXT FROM h", ""),
        ("FETCH PRIOR FROM h", "10"),
        ("FETCH FIRST FROM h", "1"),
        ("MOVE ALL IN h", "MOVE 9"),
        ("MOVE BACKWARD ALL IN h", "MOVE 10"),
        ("MOVE BACKWARD ALL IN h", "MOVE 0"),
        ("FETCH ABSOLUTE -2 FROM h", "9"),
        ("FETCH ABSOLUTE 0 FROM h", ""),
        ("FETCH ABSOLUTE 99 FROM h", ""),
        ("FETCH RELATIVE 0 FROM h", ""),
        ("MOVE 0 FROM h", "MOVE 0"),
        ("FETCH BACKWARD 0 FROM h", ""),
        ("FETCH -2 FROM h", "10,9"),
        ("FETCH FORWARD ALL FROM h", "10"),
        ("FETCH BACKWARD ALL FROM h", "10,9,8,7,6,5,4,3,2,1"),
        ("FETCH ALL FROM h", "1,2,3,4,5,6,7,8,9,10"),
        ("FETCH ALL FROM h", ""),
        ("MOVE LAST FROM h", "MOVE 1"),
        ("MOVE FIRST FROM h", "MOVE 1"),
        ("MOVE ABSOLUTE 3 FROM h", "MOVE 1"),
        ("MOVE RELATIVE 2 FROM h", "MOVE 1"),
        ("FETCH NEXT FROM h", "6"),
    ];
    for (sql, want) in steps {
        let got = if sql.starts_with("MOVE") { tag(&db, &mut s, sql).await } else { ids(&ok(&db, &mut s, sql).await) };
        assert_eq!(got, want, "{sql}");
    }
    assert_eq!(tag(&db, &mut s, "FETCH 3 FROM h").await, "FETCH 3");
    refused(&db, &mut s, "DECLARE h CURSOR WITH HOLD FOR SELECT 1", "42P03").await;
    assert_eq!(tag(&db, &mut s, "CLOSE h").await, "CLOSE CURSOR");
    for sql in ["CLOSE h", "FETCH h", "MOVE h"] {
        assert!(refused(&db, &mut s, sql, "34000").await.contains("cursor \"h\" does not exist"));
    }
    assert_eq!(tag(&db, &mut s, "CLOSE ALL").await, "CLOSE CURSOR ALL");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cursor_that_may_not_go_back() {
    let db = db().await;
    let mut s = session(&db);
    ten(&db, &mut s).await;
    for declare in [
        "DECLARE c NO SCROLL CURSOR FOR SELECT id FROM t ORDER BY id",
        "DECLARE c CURSOR FOR SELECT id FROM t ORDER BY id FOR UPDATE",
    ] {
        for back in ["FETCH PRIOR FROM c", "FETCH 0 FROM c", "MOVE BACKWARD ALL IN c", "FETCH ABSOLUTE 1 FROM c", "FETCH LAST FROM c"] {
            ok(&db, &mut s, "BEGIN").await;
            ok(&db, &mut s, declare).await;
            assert_eq!(tag(&db, &mut s, "MOVE BACKWARD ALL IN c").await, "MOVE 0");
            assert_eq!(ids(&ok(&db, &mut s, "FETCH 2 FROM c").await), "1,2");
            assert_eq!(ids(&ok(&db, &mut s, "FETCH ABSOLUTE 4 FROM c").await), "4");
            refused(&db, &mut s, back, "55000").await;
            refused(&db, &mut s, "FETCH c", "25P02").await;
            ok(&db, &mut s, "ROLLBACK").await;
        }
    }
    ok(&db, &mut s, "BEGIN").await;
    ok(&db, &mut s, "DECLARE c NO SCROLL CURSOR FOR SELECT id FROM t ORDER BY id").await;
    assert!(ok(&db, &mut s, "FETCH 0 FROM c").await.is_empty());
    assert!(ok(&db, &mut s, "FETCH ABSOLUTE 0 FROM c").await.is_empty());
    refused(&db, &mut s, "FETCH BACKWARD 0 FROM c", "55000").await;
    ok(&db, &mut s, "ROLLBACK").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cursor_lasts_as_long_as_its_block() {
    let db = db().await;
    let mut s = session(&db);
    ten(&db, &mut s).await;
    refused(&db, &mut s, "DECLARE c CURSOR FOR SELECT id FROM t", "25P01").await;
    // A string of statements is a block.
    assert_eq!(ids(&ok(&db, &mut s, "DECLARE c CURSOR FOR SELECT id FROM t ORDER BY id; FETCH 2 FROM c").await), "1,2");
    refused(&db, &mut s, "FETCH c", "34000").await;

    ok(&db, &mut s, "BEGIN").await;
    ok(&db, &mut s, "DECLARE a CURSOR FOR SELECT id FROM t ORDER BY id").await;
    ok(&db, &mut s, "DECLARE b CURSOR WITH HOLD FOR SELECT id FROM t ORDER BY id").await;
    ok(&db, &mut s, "FETCH 3 FROM b").await;
    ok(&db, &mut s, "COMMIT").await;
    refused(&db, &mut s, "FETCH a", "34000").await;
    assert_eq!(ids(&ok(&db, &mut s, "FETCH b").await), "4");

    ok(&db, &mut s, "BEGIN").await;
    ok(&db, &mut s, "DECLARE d CURSOR WITH HOLD FOR SELECT 1").await;
    refused(&db, &mut s, "DISCARD ALL", "25001").await;
    ok(&db, &mut s, "ROLLBACK").await;
    refused(&db, &mut s, "FETCH d", "34000").await;

    // A savepoint takes the cursors made after it, and moves none back.
    ok(&db, &mut s, "BEGIN").await;
    ok(&db, &mut s, "DECLARE c CURSOR FOR SELECT id FROM t ORDER BY id").await;
    ok(&db, &mut s, "FETCH c").await;
    ok(&db, &mut s, "SAVEPOINT one").await;
    ok(&db, &mut s, "FETCH 2 FROM c").await;
    ok(&db, &mut s, "DECLARE d CURSOR FOR SELECT 1").await;
    ok(&db, &mut s, "CLOSE b").await;
    ok(&db, &mut s, "ROLLBACK TO one").await;
    assert_eq!(ids(&ok(&db, &mut s, "SELECT name FROM pg_cursors").await), "c");
    assert_eq!(ids(&ok(&db, &mut s, "FETCH c").await), "4");
    refused(&db, &mut s, "FETCH d", "34000").await;
    ok(&db, &mut s, "ROLLBACK TO one").await;
    ok(&db, &mut s, "DECLARE d CURSOR FOR SELECT 1").await;
    ok(&db, &mut s, "RELEASE one").await;
    assert_eq!(ids(&ok(&db, &mut s, "FETCH d").await), "1");
    ok(&db, &mut s, "COMMIT").await;

    ok(&db, &mut s, "DECLARE h CURSOR WITH HOLD FOR SELECT 1").await;
    ok(&db, &mut s, "DISCARD TEMP").await;
    assert_eq!(ids(&ok(&db, &mut s, "FETCH h").await), "1");
    ok(&db, &mut s, "DISCARD ALL").await;
    refused(&db, &mut s, "FETCH h", "34000").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cursor_sees_its_declares_snapshot() {
    let db = db().await;
    let mut s = session(&db);
    let mut other = session(&db);
    ten(&db, &mut s).await;
    ok(&db, &mut s, "BEGIN").await;
    ok(&db, &mut s, "DELETE FROM t WHERE id = 1").await;
    ok(&db, &mut s, "DECLARE c CURSOR FOR SELECT id FROM t ORDER BY id").await;
    ok(&db, &mut other, "INSERT INTO t VALUES (11, 'x')").await;
    ok(&db, &mut s, "INSERT INTO t VALUES (12, 'x')").await;
    assert_eq!(ids(&ok(&db, &mut s, "FETCH ALL FROM c").await), "2,3,4,5,6,7,8,9,10");
    ok(&db, &mut s, "COMMIT").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_a_declare_takes_and_refuses() {
    let db = db().await;
    let mut s = session(&db);
    ten(&db, &mut s).await;
    let takes = [
        ("VALUES (1), (2)", "1,2"),
        ("(SELECT 2 AS a UNION SELECT 1) ORDER BY a", "1,2"),
        ("WITH w AS (SELECT id FROM t WHERE id > 8) SELECT id FROM w ORDER BY id", "9,10"),
        ("SELECT id FROM t WHERE false", ""),
        ("SELECT v FROM t WHERE v = ' FOR UPDATE ; INTO ' OR id = 3", "v3"),
        ("SELECT 'žluť' /* ; */", "žluť"),
        ("SELECT id /* x into y */ FROM t WHERE id = 4 -- for update", "4"),
        ("SELECT NULL::int", "NULL"),
    ];
    for (query, want) in takes {
        ok(&db, &mut s, &format!("/* a note */ DECLARE \"My \"\"Č\" CURSOR WITH HOLD FOR {query};")).await;
        assert_eq!(ids(&ok(&db, &mut s, "FETCH ALL FROM \"My \"\"Č\"").await), want, "{query}");
        assert_eq!(ids(&ok(&db, &mut s, "SELECT name FROM pg_cursors").await), "My \"Č");
        refused(&db, &mut s, "FETCH \"my \"\"Č\"", "34000").await;
        ok(&db, &mut s, "CLOSE \"My \"\"Č\"").await;
    }
    // An answer of the session's own, kept as its text.
    ok(&db, &mut s, "DECLARE v CURSOR WITH HOLD FOR SELECT version()").await;
    assert_eq!(ok(&db, &mut s, "FETCH v").await, ok(&db, &mut s, "SELECT version()").await);
    ok(&db, &mut s, "CLOSE v").await;
    ok(&db, &mut s, "DECLARE d$1 CURSOR WITH HOLD FOR SELECT 1").await;
    assert_eq!(ids(&ok(&db, &mut s, "FETCH \"d$1\"").await), "1");
    ok(&db, &mut s, "CLOSE d$1").await;

    let refuses = [
        ("DECLARE c SCROLL NO SCROLL CURSOR WITH HOLD FOR SELECT 1", "42P11"),
        ("DECLARE c ASENSITIVE INSENSITIVE CURSOR WITH HOLD FOR SELECT 1", "42P11"),
        ("DECLARE c CURSOR WITH HOLD FOR SELECT id FROM t FOR SHARE", "0A000"),
        ("DECLARE c CURSOR WITH HOLD FOR WITH x AS (DELETE FROM t RETURNING id) SELECT * FROM x", "0A000"),
        ("DECLARE c CURSOR WITH HOLD FOR SELECT 1 INTO zz", "42601"),
        ("DECLARE c CURSOR WITH HOLD FOR DELETE FROM t", "42601"),
        ("DECLARE c CURSOR WITH HOLD FOR SELECT nosuch FROM t", "42703"),
        ("DECLARE c CURSOR WITH HOLD FOR SELECT 1/0", "22012"),
        ("DECLARE c CURSOR WITH HOLD", "42601"),
        ("DECLARE c", "42601"),
        ("FETCH 99999999999 FROM c", "42601"),
        ("FETCH 1.5 FROM c", "42601"),
        ("FETCH ABSOLUTE FROM c", "42601"),
        ("CLOSE", "42601"),
    ];
    for (sql, want) in refuses {
        refused(&db, &mut s, sql, want).await;
    }
    assert_eq!(ok(&db, &mut s, "SELECT count(*) FROM t").await, vec![vec![Some("10".to_string())]]);
    assert!(ok(&db, &mut s, "SELECT name FROM pg_cursors").await.is_empty());
    // The error points into the statement as it was sent.
    let e = refused(&db, &mut s, "DECLARE c CURSOR WITH HOLD FOR SELECT nosuch FROM t", "42703").await;
    assert!(e.split('\0').any(|f| f == "P39"), "{e}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pg_cursors_lists_the_sessions_own() {
    let db = db().await;
    let mut s = session(&db);
    let mut other = session(&db);
    ok(&db, &mut s, "BEGIN").await;
    ok(&db, &mut s, "DECLARE a BINARY CURSOR FOR SELECT 'it''s'").await;
    ok(&db, &mut s, "DECLARE b NO SCROLL CURSOR WITH HOLD FOR SELECT 1").await;
    let sql = "SELECT name, statement, is_holdable, is_binary, is_scrollable, creation_time <= now() + interval '1 hour' \
               FROM pg_catalog.pg_cursors ORDER BY name";
    let text = |row: [&str; 6]| row.iter().map(|v| Some(v.to_string())).collect::<Vec<_>>();
    assert_eq!(
        ok(&db, &mut s, sql).await,
        vec![
            text(["a", "DECLARE a BINARY CURSOR FOR SELECT 'it''s'", "f", "t", "t", "t"]),
            text(["b", "DECLARE b NO SCROLL CURSOR WITH HOLD FOR SELECT 1", "t", "f", "f", "t"]),
        ]
    );
    // psycopg's question before it closes one.
    assert_eq!(ids(&ok(&db, &mut s, "SELECT 1 FROM pg_catalog.pg_cursors WHERE name = 'a'").await), "1");
    assert!(ok(&db, &mut other, sql).await.is_empty());
    ok(&db, &mut s, "COMMIT").await;
    assert_eq!(ids(&ok(&db, &mut s, "SELECT name FROM pg_cursors").await), "b");
}

fn message(error: &str) -> &str {
    error.split('\0').find_map(|field| field.strip_prefix('M')).unwrap_or("")
}

fn cells(rows: &Rows) -> Vec<String> {
    rows.iter()
        .map(|r| r.iter().map(|c| c.clone().unwrap_or_else(|| "NULL".into())).collect::<Vec<_>>().join(","))
        .collect()
}

/// `WHERE CURRENT OF` writes the row the cursor is on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn where_current_of_writes_the_cursors_row() {
    let db = db().await;
    let mut s = session(&db);
    #[cfg(feature = "columnar")]
    let kinds = [("h", ""), ("c", " USING columnar"), ("p", " PARTITION BY RANGE (id)")];
    #[cfg(not(feature = "columnar"))]
    let kinds = [("h", ""), ("p", " PARTITION BY RANGE (id)")];
    for (k, kind) in kinds {
        let t = format!("co_{k}");
        ok(&db, &mut s, &format!("CREATE TABLE {t} (id INT PRIMARY KEY, v TEXT){kind}")).await;
        if k == "p" {
            ok(&db, &mut s, &format!("CREATE TABLE {t}_1 PARTITION OF {t} FOR VALUES FROM (0) TO (3)")).await;
            ok(&db, &mut s, &format!("CREATE TABLE {t}_2 PARTITION OF {t} FOR VALUES FROM (3) TO (100)")).await;
        }
        ok(&db, &mut s, &format!("INSERT INTO {t} SELECT g, 'v' || g FROM generate_series(1, 5) g")).await;
        ok(&db, &mut s, "BEGIN").await;
        ok(&db, &mut s, &format!("DECLARE c SCROLL CURSOR FOR SELECT v FROM {t} ORDER BY id")).await;
        ok(&db, &mut s, "SAVEPOINT a").await;
        let write = format!("UPDATE {t} SET v = v || '!' WHERE CURRENT OF c RETURNING id, v");
        assert_eq!(message(&refused(&db, &mut s, &write, "24000").await), "cursor \"c\" is not positioned on a row");
        ok(&db, &mut s, "ROLLBACK TO a").await;
        // The key is the cursor's own, and no reader's.
        assert_eq!(cells(&ok(&db, &mut s, "FETCH 2 FROM c").await), ["v1", "v2"], "{t}");
        assert_eq!(cells(&ok(&db, &mut s, &write).await), ["2,v2!"], "{t}");
        assert_eq!(cells(&ok(&db, &mut s, &write).await), ["2,v2!!"], "{t}");
        assert_eq!(cells(&ok(&db, &mut s, "FETCH c").await), ["v3"], "{t}");
        let gone = format!("DELETE FROM {t} WHERE CURRENT OF c RETURNING id");
        assert_eq!(cells(&ok(&db, &mut s, &gone).await), ["3"], "{t}");
        assert!(ok(&db, &mut s, &gone).await.is_empty(), "{t}");
        assert_eq!(cells(&ok(&db, &mut s, "FETCH PRIOR FROM c").await), ["v2"], "{t}");
        let within = format!("WITH q AS (UPDATE {t} SET v = 'w' WHERE CURRENT OF c RETURNING id) SELECT * FROM q");
        assert_eq!(cells(&ok(&db, &mut s, &within).await), ["2"], "{t}");
        ok(&db, &mut s, "MOVE LAST IN c").await;
        ok(&db, &mut s, "FETCH c").await;
        refused(&db, &mut s, &gone, "24000").await;
        ok(&db, &mut s, "ROLLBACK TO a").await;
        ok(&db, &mut s, &format!("DECLARE d CURSOR FOR SELECT * FROM {t} WHERE id > 3 ORDER BY id FOR UPDATE")).await;
        ok(&db, &mut s, "FETCH d").await;
        ok(&db, &mut s, &format!("UPDATE {t} z SET v = 'four' FROM (SELECT 1 AS id) o WHERE CURRENT OF d")).await;
        ok(&db, &mut s, "COMMIT").await;
        assert_eq!(cells(&ok(&db, &mut s, &format!("SELECT * FROM {t} ORDER BY id")).await), ["1,v1", "2,v2", "3,v3", "4,four", "5,v5"], "{t}");
    }
}

/// What `WHERE CURRENT OF` cannot write, by PostgreSQL's codes and words; and
/// what only this server refuses.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn where_current_of_a_cursor_that_is_not_a_tables() {
    let db = db().await;
    let mut s = session(&db);
    ten(&db, &mut s).await;
    ok(&db, &mut s, "CREATE TABLE u (id INT, w INT)").await;
    ok(&db, &mut s, "INSERT INTO u VALUES (1, 1), (2, 2), (2, 2)").await;
    // With no cursor open.
    for sql in ["UPDATE t SET v = 'x' WHERE CURRENT OF c", "DELETE FROM t WHERE CURRENT OF c"] {
        assert!(refused(&db, &mut s, sql, "34000").await.contains("cursor \"c\" does not exist"));
    }
    ok(&db, &mut s, "BEGIN").await;
    ok(&db, &mut s, "DECLARE h CURSOR WITH HOLD FOR SELECT id FROM t").await;
    ok(&db, &mut s, "FETCH h").await;
    ok(&db, &mut s, "COMMIT").await;
    let e = refused(&db, &mut s, "DELETE FROM t WHERE CURRENT OF h", "24000").await;
    assert_eq!(message(&e), "cursor \"h\" is held from a previous transaction");
    refused(&db, &mut s, "DELETE FROM t WHERE CURRENT OF d", "34000").await;
    for (query, write, code, said) in [
        ("SELECT DISTINCT v FROM t", "DELETE FROM t WHERE CURRENT OF c", "24000", "cursor \"c\" is not a simply updatable scan of table \"t\""),
        ("SELECT v FROM t", "DELETE FROM u WHERE CURRENT OF c", "24000", "cursor \"c\" is not a simply updatable scan of table \"u\""),
        ("SELECT t.v FROM t JOIN u USING (id)", "DELETE FROM t WHERE CURRENT OF c", "24000", "cursor \"c\" is not a simply updatable scan of table \"t\""),
        ("SELECT v FROM t FOR UPDATE", "DELETE FROM u WHERE CURRENT OF c", "24000", "cursor \"c\" does not have a FOR UPDATE/SHARE reference to table \"u\""),
        ("SELECT v FROM t", "DELETE FROM t WHERE CURRENT OF c AND id = 1", "42601", "syntax error at or near \"AND\""),
        // PostgreSQL writes these.
        (
            "SELECT v FROM t UNION ALL SELECT 'x'",
            "DELETE FROM t WHERE CURRENT OF c",
            "0A000",
            "WHERE CURRENT OF is not supported for cursor \"c\": select from one table, its columns and simple expressions of them alone",
        ),
        (
            "SELECT * FROM u WHERE id = 2",
            "UPDATE u SET w = 5 WHERE CURRENT OF c",
            "0A000",
            "WHERE CURRENT OF is not supported for cursor \"c\": the table has no primary key, and several rows hold the values of the one it is on",
        ),
    ] {
        ok(&db, &mut s, "BEGIN").await;
        ok(&db, &mut s, &format!("DECLARE c CURSOR FOR {query}")).await;
        ok(&db, &mut s, "FETCH c").await;
        assert_eq!(message(&refused(&db, &mut s, write, code).await), said, "{query}: {write}");
        ok(&db, &mut s, "ROLLBACK").await;
    }
    // By its values, and its key changed.
    ok(&db, &mut s, "BEGIN").await;
    ok(&db, &mut s, "DECLARE c CURSOR FOR SELECT w FROM u WHERE id = 1").await;
    ok(&db, &mut s, "FETCH c").await;
    ok(&db, &mut s, "UPDATE u SET w = 7 WHERE CURRENT OF c").await;
    assert_eq!(cells(&ok(&db, &mut s, "SELECT * FROM u ORDER BY id").await), ["1,7", "2,2", "2,2"]);
    refused(&db, &mut s, "DELETE FROM u WHERE CURRENT OF c", "0A000").await;
    ok(&db, &mut s, "ROLLBACK").await;
}

/// A role reads through a cursor what it reads without one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cursor_is_held_to_the_role() {
    let db = db().await;
    let mut s = session(&db);
    for sql in [
        "CREATE ROLE ra LOGIN PASSWORD 'pw'",
        "CREATE TABLE docs (id INT PRIMARY KEY, owner_name TEXT)",
        "CREATE TABLE secret (id INT PRIMARY KEY)",
        "INSERT INTO docs VALUES (1, 'ra'), (2, 'rb'), (3, 'ra')",
        "GRANT SELECT ON docs TO ra",
        "ALTER TABLE docs ENABLE ROW LEVEL SECURITY",
        "CREATE POLICY own ON docs USING (owner_name = current_user)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    s.state.principal = Principal { name: "ra".to_string(), superuser: false, authenticated: true };
    ok(&db, &mut s, "DECLARE c CURSOR WITH HOLD FOR SELECT id FROM docs ORDER BY id").await;
    assert_eq!(ids(&ok(&db, &mut s, "FETCH ALL FROM c").await), "1,3");
    refused(&db, &mut s, "DECLARE d CURSOR WITH HOLD FOR SELECT id FROM secret", "42501").await;
}

/// More rows than a cursor holds in memory: read back from its file, both
/// ways and from any place.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_large_result_lies_in_a_file() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE big (id INT PRIMARY KEY, pad TEXT)").await;
    ok(&db, &mut s, "INSERT INTO big SELECT n, repeat('x', 200) FROM generate_series(1, 20000) AS g(n)").await;
    ok(&db, &mut s, "DECLARE c CURSOR WITH HOLD FOR SELECT id, pad FROM big ORDER BY id").await;
    let mut next = 1;
    loop {
        // Few enough for the test's pipe, which is read after the reply.
        let rows = ok(&db, &mut s, "FETCH 1700 FROM c").await;
        for row in &rows {
            assert_eq!(row[0].as_deref(), Some(next.to_string().as_str()));
            assert_eq!(row[1].as_deref().map(str::len), Some(200));
            next += 1;
        }
        if rows.len() < 1700 {
            break;
        }
    }
    assert_eq!(next, 20_001);
    let back: Vec<String> = (18_001..=20_000).rev().map(|n| n.to_string()).collect();
    assert_eq!(column(&ok(&db, &mut s, "FETCH BACKWARD 2000 FROM c").await), back);
    for at in [1, 319, 5_000, 12_345, 20_000] {
        assert_eq!(ids(&ok(&db, &mut s, &format!("FETCH ABSOLUTE {at} FROM c")).await), at.to_string());
    }
    assert_eq!(tag(&db, &mut s, "MOVE BACKWARD ALL IN c").await, "MOVE 19999");
    assert_eq!(tag(&db, &mut s, "MOVE ALL IN c").await, "MOVE 20000");
}

/// The extended protocol, as psycopg, asyncpg and postgres_fdw use it: a
/// parameter in the `DECLARE`, a `FETCH` described before it runs, a cursor
/// described by its name, and rows in the binary format.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cursor_over_the_extended_protocol() {
    let db = db().await;
    let mut s = session(&db);
    ten(&db, &mut s).await;
    ok(&db, &mut s, "BEGIN").await;

    let parse = |sql: &str| [&b"\0"[..], sql.as_bytes(), &b"\0\0\0"[..]].concat();
    let types = |description: &[u8]| -> Vec<(i32, i16)> {
        let mut at = 2;
        let mut out = Vec::new();
        while at < description.len() {
            at += description[at..].iter().position(|b| *b == 0).unwrap() + 1;
            let oid = i32::from_be_bytes(description[at + 6..at + 10].try_into().unwrap());
            out.push((oid, i16::from_be_bytes([description[at + 16], description[at + 17]])));
            at += 18;
        }
        out
    };

    handle_parse(&db, &mut s.state, &mut s.server, &parse("DECLARE c CURSOR FOR SELECT id, v FROM t WHERE id > $1 ORDER BY id"))
        .await
        .unwrap();
    frames(&mut s, b"1").await;
    Box::pin(handle_describe(&db, &mut s.state, &mut s.server, b"S\0")).await.unwrap();
    let said = frames(&mut s, b"nT").await;
    assert_eq!(said[0], (b't', [&1i16.to_be_bytes()[..], &23i32.to_be_bytes()[..]].concat()));
    assert_eq!(said[1].0, b'n');
    // Bind: no portal or statement name, text parameters, `7`, text results.
    let bind = b"\0\0\0\0\0\x01\0\0\0\x017\0\0".to_vec();
    handle_bind(&db, &mut s.state, &mut s.server, bind).await.unwrap();
    assert_eq!(frames(&mut s, b"2").await[0].0, b'2');
    Box::pin(handle_execute(&db, &mut s.state, &mut s.server, b"\0\0\0\0\0")).await.unwrap();
    assert_eq!(frames(&mut s, b"C").await, vec![(b'C', b"DECLARE CURSOR\0".to_vec())]);

    Box::pin(handle_describe(&db, &mut s.state, &mut s.server, b"Pc\0")).await.unwrap();
    let said = frames(&mut s, b"T").await;
    assert_eq!(types(&said[0].1), vec![(23, 0), (25, 0)]);

    handle_parse(&db, &mut s.state, &mut s.server, &parse("FETCH FORWARD 2 FROM c")).await.unwrap();
    frames(&mut s, b"1").await;
    // Every result column in the binary format.
    handle_bind(&db, &mut s.state, &mut s.server, b"\0\0\0\0\0\0\0\x01\0\x01".to_vec()).await.unwrap();
    frames(&mut s, b"2").await;
    Box::pin(handle_describe(&db, &mut s.state, &mut s.server, b"P\0")).await.unwrap();
    assert_eq!(types(&frames(&mut s, b"T").await[0].1), vec![(23, 1), (25, 1)]);
    Box::pin(handle_execute(&db, &mut s.state, &mut s.server, b"\0\0\0\0\0")).await.unwrap();
    let said = frames(&mut s, b"C").await;
    assert_eq!(said[0], (b'D', b"\0\x02\0\0\0\x04\0\0\0\x08\0\0\0\x02v8".to_vec()));
    assert_eq!(said[1], (b'D', b"\0\x02\0\0\0\x04\0\0\0\x09\0\0\0\x02v9".to_vec()));
    assert_eq!(said[2], (b'C', b"FETCH 2\0".to_vec()));

    // A Close message that names the cursor closes it.
    handle_close(&mut s.state, &mut s.server, b"Pc\0").await.unwrap();
    frames(&mut s, b"3").await;
    refused(&db, &mut s, "FETCH c", "34000").await;
}

/// What `pg_dump --inserts` sends for a table.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dumps_cursor() {
    let db = db().await;
    let mut s = session(&db);
    ten(&db, &mut s).await;
    ok(&db, &mut s, "BEGIN").await;
    ok(&db, &mut s, "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY").await;
    ok(&db, &mut s, "DECLARE _pg_dump_cursor CURSOR FOR SELECT id, v FROM ONLY public.t").await;
    assert_eq!(ok(&db, &mut s, "FETCH 100 FROM _pg_dump_cursor").await.len(), 10);
    assert_eq!(ok(&db, &mut s, "FETCH 100 FROM _pg_dump_cursor").await.len(), 0);
    ok(&db, &mut s, "CLOSE _pg_dump_cursor").await;
    ok(&db, &mut s, "COMMIT").await;
}

/// A read that fails at its sixth row, taken in parts: the rows before it are
/// given first, and only who asks past them meets the error. What each step
/// answers is PostgreSQL 18's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_that_fails_at_a_late_row_gives_the_rows_before_it() {
    const READ: &str = "SELECT id, 60 / (6 - id) AS x FROM late";
    let mut kinds = vec!["", " PARTITION BY RANGE (id)"];
    if cfg!(all(feature = "columnar", not(feature = "enable_long_row"))) {
        kinds.extend([" USING columnar", " USING column_only"]);
    }
    for kind in kinds {
        let db = db().await;
        let mut s = session(&db);
        ok(&db, &mut s, &format!("CREATE TABLE late (id int, v int){kind}")).await;
        if kind.contains("PARTITION") {
            ok(&db, &mut s, "CREATE TABLE late1 PARTITION OF late FOR VALUES FROM (0) TO (100)").await;
        }
        ok(&db, &mut s, "INSERT INTO late SELECT g, g FROM generate_series(1, 8) g").await;

        // Each: what comes before the step that fails, and that step.
        let fails: [(&[(&str, &str)], &str); 7] = [
            (&[("FETCH 2 c", "1,2"), ("FETCH 3 c", "3,4,5")], "FETCH 1 c"),
            (&[("FETCH 5 c", "1,2,3,4,5"), ("FETCH 0 c", "5")], "FETCH NEXT c"),
            (&[("FETCH ABSOLUTE 5 c", "5"), ("FETCH PRIOR c", "4")], "FETCH ABSOLUTE 6 c"),
            (&[], "FETCH ALL c"),
            (&[], "FETCH LAST c"),
            (&[], "FETCH ABSOLUTE -4 c"),
            (&[], "MOVE ALL c"),
        ];
        for (before, last) in fails {
            ok(&db, &mut s, "BEGIN").await;
            ok(&db, &mut s, &format!("DECLARE c SCROLL CURSOR FOR {READ}")).await;
            for (sql, want) in before {
                assert_eq!(ids(&ok(&db, &mut s, sql).await), *want, "{kind}: {sql}");
            }
            refused(&db, &mut s, last, "22012").await;
            refused(&db, &mut s, "FETCH 1 c", "25P02").await;
            ok(&db, &mut s, "ROLLBACK").await;
        }
        ok(&db, &mut s, "BEGIN").await;
        ok(&db, &mut s, &format!("DECLARE c CURSOR FOR {READ} LIMIT 7")).await;
        ok(&db, &mut s, "SAVEPOINT s").await;
        refused(&db, &mut s, "FETCH 9 c", "22012").await;
        ok(&db, &mut s, "ROLLBACK TO s").await;
        refused(&db, &mut s, "FETCH 1 c", "55000").await;
        ok(&db, &mut s, "ROLLBACK").await;
        // One that outlives its block is read before the block ends, a sorted
        // one before its first row, and one asked for whole fails whole.
        for sql in [
            format!("BEGIN; DECLARE c CURSOR WITH HOLD FOR {READ}; COMMIT"),
            format!("BEGIN; DECLARE c CURSOR FOR {READ} ORDER BY x; FETCH 1 c; COMMIT"),
            READ.to_string(),
        ] {
            let mut last = None;
            for one in sql.split("; ") {
                if last.is_none() && one != "COMMIT" {
                    last = send_frames(&db, &mut s, one).await;
                }
            }
            assert_eq!(last.as_deref(), Some("22012"), "{kind}: {sql}");
            let _ = send_frames(&db, &mut s, "ROLLBACK").await;
        }

        // `Execute` with a row limit: how many rows it gives, and how it ends.
        let runs: [&[(i32, usize, u8)]; 4] = [
            &[(2, 2, b's'), (2, 2, b's'), (2, 1, b'E')],
            &[(5, 5, b's'), (1, 0, b'E')],
            &[(3, 3, b's'), (0, 2, b'E')],
            &[(6, 5, b'E')],
        ];
        for steps in runs {
            ok(&db, &mut s, "BEGIN").await;
            handle_parse(&db, &mut s.state, &mut s.server, &[&b"\0"[..], READ.as_bytes(), &b"\0\0\0"[..]].concat()).await.unwrap();
            frames(&mut s, b"1").await;
            handle_bind(&db, &mut s.state, &mut s.server, b"p\0\0\0\0\0\0\0\0".to_vec()).await.unwrap();
            frames(&mut s, b"2").await;
            for (limit, rows, end) in steps {
                let execute = [&b"p\0"[..], &limit.to_be_bytes()[..]].concat();
                Box::pin(handle_execute(&db, &mut s.state, &mut s.server, &execute)).await.unwrap();
                let said = frames(&mut s, &[*end]).await;
                assert_eq!(said.iter().filter(|(tag, _)| *tag == b'D').count(), *rows, "{kind}: {steps:?}");
                assert_eq!(said.last().map(|(tag, _)| *tag), Some(*end), "{kind}: {steps:?}");
            }
            ok(&db, &mut s, "ROLLBACK").await;
        }
    }
}

/// The same where the condition fails, and in a table that several workers
/// would read: every row before the failing one, in the table's order. What
/// each step answers is PostgreSQL 18's.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_condition_that_fails_at_a_late_row_gives_the_rows_before_it() {
    let mut kinds = vec!["", " PARTITION BY RANGE (id)"];
    if cfg!(all(feature = "columnar", not(feature = "enable_long_row"))) {
        kinds.extend([" USING columnar", " USING column_only"]);
    }
    for kind in kinds {
        let db = db().await;
        let mut s = session(&db);
        ok(&db, &mut s, &format!("CREATE TABLE lw (id int, v int){kind}")).await;
        if kind.contains("PARTITION") {
            ok(&db, &mut s, "CREATE TABLE lw1 PARTITION OF lw FOR VALUES FROM (0) TO (5000)").await;
            ok(&db, &mut s, "CREATE TABLE lw2 PARTITION OF lw FOR VALUES FROM (5000) TO (16000)").await;
            ok(&db, &mut s, "CREATE TABLE lw3 PARTITION OF lw FOR VALUES FROM (16000) TO (90000)").await;
        }
        ok(&db, &mut s, "INSERT INTO lw SELECT g, g FROM generate_series(1, 40000) g").await;
        for (read, before, next, left) in [
            ("SELECT id FROM lw WHERE 60000 / (15001 - id) <> 7", 13920, "14992,14993,14994,14995,14996", 4),
            ("SELECT id FROM lw WHERE 60000 / (15001 - id) <> 7 LIMIT 14000", 13920, "14992,14993,14994,14995,14996", 4),
            ("SELECT id, 60000 / (15001 - id) FROM lw WHERE id > 10", 14985, "14996,14997,14998,14999,15000", 0),
            // The rows of an item, which are stored first, keep their order.
            ("WITH l AS (SELECT id FROM lw) SELECT id FROM l WHERE 60000 / (15001 - id) <> 7", 13920, "14992,14993,14994,14995,14996", 4),
            ("SELECT id FROM (SELECT id FROM lw) l WHERE 60000 / (15001 - id) <> 7", 13920, "14992,14993,14994,14995,14996", 4),
            ("SELECT id, 60000 / (15002 - id) FROM lw WHERE 60000 / (15001 - id) <> 7", 13920, "14992,14993,14994,14995,14996", 4),
        ] {
            ok(&db, &mut s, "BEGIN").await;
            ok(&db, &mut s, &format!("DECLARE c CURSOR FOR {read}")).await;
            assert_eq!(tag(&db, &mut s, &format!("MOVE {before} FROM c")).await, format!("MOVE {before}"), "{kind}: {read}");
            assert_eq!(ids(&ok(&db, &mut s, "FETCH 5 FROM c").await), next, "{kind}: {read}");
            if left > 0 {
                assert_eq!(tag(&db, &mut s, &format!("MOVE {left} FROM c")).await, format!("MOVE {left}"), "{kind}: {read}");
            }
            refused(&db, &mut s, "FETCH 1 FROM c", "22012").await;
            ok(&db, &mut s, "ROLLBACK").await;
            // Asked for whole, it fails whole. Without an order any 14000
            // rows are a LIMIT's: workers side by side may have them before
            // one meets the row that fails, as PostgreSQL 18's may.
            match super::owner_tests::send(&db, &mut s, read).await {
                Ok(rows) => assert!(read.ends_with("LIMIT 14000") && rows == 14000, "{kind}: {read}: {rows} rows"),
                Err(e) => assert_eq!(code(&e), "22012", "{kind}: {read}"),
            }
        }
        // The limit is reached first: there is no error to come to.
        ok(&db, &mut s, "BEGIN").await;
        ok(&db, &mut s, "DECLARE c CURSOR FOR SELECT id FROM lw WHERE 60000 / (15001 - id) <> 7 LIMIT 13000").await;
        assert_eq!(tag(&db, &mut s, "MOVE 12999 FROM c").await, "MOVE 12999", "{kind}");
        assert_eq!(ids(&ok(&db, &mut s, "FETCH 5 FROM c").await), "14071", "{kind}");
        assert_eq!(tag(&db, &mut s, "FETCH 1 FROM c").await, "FETCH 0", "{kind}");
        ok(&db, &mut s, "COMMIT").await;
    }
}

/// The same over a join, over a `UNION ALL`, and in the order of a key; what
/// is sorted or made distinct first fails before its first row, as in
/// PostgreSQL 18.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_join_that_fails_at_a_late_row_gives_the_rows_before_it() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE la (a int PRIMARY KEY, x int)").await;
    ok(&db, &mut s, "CREATE TABLE lb (b int PRIMARY KEY, y int)").await;
    ok(&db, &mut s, "INSERT INTO la SELECT g, g FROM generate_series(1, 8) g").await;
    ok(&db, &mut s, "INSERT INTO lb SELECT g, g FROM generate_series(1, 8) g").await;
    for (query, before) in [
        ("SELECT a, 60 / (6 - y) FROM la JOIN lb ON a = b", 5),
        ("SELECT a, 60 / (6 - x) FROM la ORDER BY a", 5),
        ("SELECT a, 60 / (3 - x) FROM la ORDER BY a DESC", 5),
        ("SELECT a, x FROM la UNION ALL SELECT b, 60 / (6 - y) FROM lb", 13),
        ("SELECT a, 60 / (6 - x) FROM la ORDER BY x", 0),
        ("SELECT a, 60 / (6 - x) FROM la UNION SELECT b, y FROM lb", 0),
        ("SELECT DISTINCT a, 60 / (6 - y) FROM la JOIN lb ON a = b", 0),
        // Another statement's rows fail it whole.
        ("SELECT q FROM (SELECT 60 / (6 - y) AS q FROM la JOIN lb ON a = b ORDER BY y OFFSET 0) s", 0),
    ] {
        ok(&db, &mut s, "BEGIN").await;
        ok(&db, &mut s, &format!("DECLARE c CURSOR FOR {query}")).await;
        if before > 0 {
            assert_eq!(ok(&db, &mut s, &format!("FETCH {before} FROM c")).await.len(), before, "{query}");
        }
        refused(&db, &mut s, "FETCH 1 FROM c", "22012").await;
        ok(&db, &mut s, "ROLLBACK").await;
        assert_eq!(send_frames(&db, &mut s, query).await.as_deref(), Some("22012"), "{query}");
    }
}

/// Runs a statement, and the code of its error, if it has one.
async fn send_frames(db: &Arc<Database>, s: &mut Session, sql: &str) -> Option<String> {
    super::owner_tests::send(db, s, sql).await.err().map(|e| code(&e).to_string())
}

/// PostgreSQL makes a cursor's rows when they are fetched, and an error at
/// one of them is the first `FETCH`'s; what needs no row fails the `DECLARE`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_error_at_a_row_is_the_first_fetchs() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE kt (id INT PRIMARY KEY, v INT, s TEXT)").await;
    ok(&db, &mut s, "INSERT INTO kt VALUES (1, 0, 'x'), (2, 5, '7')").await;
    for (query, want) in [
        ("SELECT id FROM kt WHERE 10 / v > 1", "22012"),
        ("SELECT id FROM kt WHERE v / 0 = 1", "22012"),
        ("SELECT id FROM kt WHERE s::int = 1", "22P02"),
        ("SELECT sum(10 / v) FROM kt", "22012"),
        ("SELECT id FROM kt ORDER BY 10 / v", "22012"),
        ("SELECT DISTINCT 10 / v FROM kt", "22012"),
        ("SELECT row_number() OVER (ORDER BY 10 / v) FROM kt", "22012"),
        ("SELECT id FROM kt WHERE id = (SELECT id FROM kt)", "21000"),
        ("WITH w AS (SELECT 10 / v AS q FROM kt) SELECT sum(q) FROM w", "22012"),
    ] {
        let declare = format!("DECLARE c CURSOR FOR {query}");
        for steps in [&["FETCH c"][..], &["MOVE c"], &["FETCH 0 FROM c", "FETCH ALL FROM c"]] {
            ok(&db, &mut s, "BEGIN").await;
            assert_eq!(tag(&db, &mut s, &declare).await, "DECLARE CURSOR", "{query}");
            let (last, before) = steps.split_last().unwrap();
            for sql in before {
                assert!(ok(&db, &mut s, sql).await.is_empty(), "{query}: {sql}");
            }
            refused(&db, &mut s, last, want).await;
            refused(&db, &mut s, "SELECT 1", "25P02").await;
            ok(&db, &mut s, "ROLLBACK").await;
        }
        // Not read, it fails nothing.
        ok(&db, &mut s, "BEGIN").await;
        ok(&db, &mut s, &declare).await;
        ok(&db, &mut s, "INSERT INTO kt VALUES (3, 1, '1')").await;
        ok(&db, &mut s, "CLOSE c").await;
        ok(&db, &mut s, "COMMIT").await;
        ok(&db, &mut s, "DELETE FROM kt WHERE id = 3").await;
    }
    for (query, want) in [
        ("SELECT 1/0", "22012"),
        ("SELECT id FROM kt WHERE 1/0 = 1", "22012"),
        ("SELECT id FROM kt WHERE id = 'abc'", "22P02"),
        ("SELECT id FROM kt WHERE nope = 1", "42703"),
        ("SELECT id FROM nosuch WHERE 10 / id > 1", "42P01"),
    ] {
        ok(&db, &mut s, "BEGIN").await;
        refused(&db, &mut s, &format!("DECLARE c CURSOR FOR {query}"), want).await;
        refused(&db, &mut s, "SELECT 1", "25P02").await;
        ok(&db, &mut s, "ROLLBACK").await;
    }
}
