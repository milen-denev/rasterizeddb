//! `ALTER TABLE` of a column-only table: one that fails leaves the table as
//! it was, and one that commits is never read under the old layout.

use super::correlated_subquery_tests::pg_rows;
use super::owner_tests::{Session, ok, send, session};
use super::*;

#[path = "columnar_rewrite_tests.rs"]
mod rewrites;

async fn failed(db: &Arc<Database>, s: &mut Session, sql: &str) -> String {
    send(db, s, sql).await.expect_err(sql)
}

/// The rows as `a|b;a|b`, a NULL as nothing.
async fn read(db: &Arc<Database>, s: &mut Session, sql: &str) -> String {
    let rows = pg_rows(db, s, sql).await;
    let line = |r: &Vec<Option<String>>| r.iter().map(|v| v.clone().unwrap_or_default()).collect::<Vec<_>>().join("|");
    rows.iter().map(line).collect::<Vec<_>>().join(";")
}

/// Where a table's rows lie when a statement meets them.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Lie {
    /// Each in the row files, by an `INSERT` of its own.
    Waiting,
    /// All in row groups.
    Grouped,
    Both,
}

const LIES: [Lie; 3] = [Lie::Waiting, Lie::Grouped, Lie::Both];

/// Puts `rows` into `table`, lying as asked.
async fn put(db: &Arc<Database>, s: &mut Session, table: &str, rows: &[&str], lie: Lie) {
    for (i, r) in rows.iter().enumerate() {
        ok(db, s, &format!("INSERT INTO {table} VALUES {r}")).await;
        if lie != Lie::Waiting && (i + 1 == rows.len() / 2 || lie == Lie::Grouped && i + 1 == rows.len()) {
            declared_partition_statements::analytics::move_waiting(db, table).await.map_err(|e| e.1.clone()).unwrap();
        }
    }
}

const ROWS: [&str; 4] = ["(1, 10)", "(2, 20)", "(3, 30)", "(4, 40)"];

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_add_column_leaves_a_column_only_table_as_it_was() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for (n, (what, code)) in [
        ("ADD COLUMN u BIGINT CHECK (u IS NOT NULL)", "C23514"),
        ("ADD COLUMN u BIGINT, ADD UNIQUE (no_such)", "C42703"),
        ("ADD COLUMN u INT REFERENCES no_such_table (id)", "C42P01"),
        ("ADD COLUMN a INT, ADD COLUMN u INT CHECK (u IS NOT NULL)", "C23514"),
    ]
    .into_iter()
    .enumerate()
    {
        for lie in LIES {
            let t = format!("z{n}_{}", format!("{lie:?}").to_lowercase());
            ok(&db, &mut s, &format!("CREATE TABLE {t} (id INT, v INT) USING column_only")).await;
            put(&db, &mut s, &t, &ROWS, lie).await;
            let e = failed(&db, &mut s, &format!("ALTER TABLE {t} {what}")).await;
            assert!(e.contains(code), "{t}: {what}: {e}");
            assert!(s.state.transaction.is_none(), "{t}: no block is left open");
            assert_eq!(read(&db, &mut s, &format!("SELECT * FROM {t} ORDER BY id")).await, "1|10;2|20;3|30;4|40", "{t}: {what}");
            failed(&db, &mut s, &format!("SELECT u FROM {t}")).await;
            failed(&db, &mut s, &format!("SELECT a FROM {t}")).await;
            // The column added after all: nothing is in it but what is written.
            ok(&db, &mut s, &format!("ALTER TABLE {t} ADD COLUMN u BIGINT")).await;
            ok(&db, &mut s, &format!("INSERT INTO {t} VALUES (5, 50, NULL), (6, 60, 6)")).await;
            assert_eq!(
                read(&db, &mut s, &format!("SELECT id, v, u FROM {t} ORDER BY id")).await,
                "1|10|;2|20|;3|30|;4|40|;5|50|;6|60|6",
                "{t}: {what}"
            );
        }
    }
}

/// A text column between numbers: its bytes were read as the new column's.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_add_column_after_a_text_column_makes_up_no_value() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for lie in LIES {
        let t = format!("tx_{}", format!("{lie:?}").to_lowercase());
        ok(&db, &mut s, &format!("CREATE TABLE {t} (id INT, name TEXT, v INT) USING column_only")).await;
        put(&db, &mut s, &t, &["(1, 'one', 10)", "(2, NULL, 20)", "(3, 'three', NULL)", "(4, '', 40)"], lie).await;
        failed(&db, &mut s, &format!("ALTER TABLE {t} ADD COLUMN u TEXT CHECK (u IS NOT NULL)")).await;
        assert_eq!(read(&db, &mut s, &format!("SELECT * FROM {t} ORDER BY id")).await, "1|one|10;2||20;3|three|;4||40", "{lie:?}");
        // In a block of the client's, and back with its ROLLBACK.
        ok(&db, &mut s, "BEGIN").await;
        ok(&db, &mut s, &format!("ALTER TABLE {t} ADD COLUMN u TEXT")).await;
        ok(&db, &mut s, &format!("INSERT INTO {t} VALUES (5, 'five', 50, 'new')")).await;
        assert_eq!(read(&db, &mut s, &format!("SELECT count(*), count(u) FROM {t}")).await, "5|1", "{lie:?}");
        ok(&db, &mut s, "ROLLBACK").await;
        assert_eq!(read(&db, &mut s, &format!("SELECT * FROM {t} ORDER BY id")).await, "1|one|10;2||20;3|three|;4||40", "{lie:?}");
        ok(&db, &mut s, &format!("ALTER TABLE {t} ADD COLUMN u TEXT")).await;
        assert_eq!(read(&db, &mut s, &format!("SELECT count(*), count(name), count(u) FROM {t}")).await, "4|3|0", "{lie:?}");
    }
}

/// The `ALTER` runs in a block of its own, which neither a rename, nor a
/// change of access method, nor one of a row table needs.
#[tokio::test(flavor = "multi_thread")]
async fn an_alter_of_a_column_only_table_answers_as_a_single_statement() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE one (id INT, v INT) USING column_only").await;
    ok(&db, &mut s, "INSERT INTO one VALUES (1, 10)").await;
    ok(&db, &mut s, "ALTER TABLE one ADD COLUMN IF NOT EXISTS u INT").await;
    ok(&db, &mut s, "ALTER TABLE one ADD COLUMN IF NOT EXISTS u INT").await;
    failed(&db, &mut s, "ALTER TABLE one ADD COLUMN u INT").await;
    ok(&db, &mut s, "ALTER TABLE one ADD COLUMN w INT, ADD COLUMN x TEXT").await;
    ok(&db, &mut s, "ALTER TABLE one RENAME COLUMN w TO y").await;
    ok(&db, &mut s, "ALTER TABLE one RENAME TO two").await;
    assert!(s.state.transaction.is_none());
    assert_eq!(read(&db, &mut s, "SELECT id, v, u, y, x FROM two").await, "1|10|||");
    // Another session finds no lock left behind.
    let mut other = session(&db);
    ok(&db, &mut other, "INSERT INTO two VALUES (2, 20, 2, 2, 'x')").await;
    ok(&db, &mut other, "ALTER TABLE two SET ACCESS METHOD heap").await;
    assert_eq!(read(&db, &mut s, "SELECT id, v, u, y, x FROM two ORDER BY id").await, "1|10|||;2|20|2|2|x");
}

/// A transaction that began before the column was added would read the moved
/// rows in the row files, under a layout they were not written in.
#[tokio::test(flavor = "multi_thread")]
async fn a_snapshot_older_than_an_added_column_is_refused() {
    let db = crate::replication::test_support::in_memory_database().await;
    let (mut a, mut b) = (session(&db), session(&db));
    for (n, how) in ["plain", "renamed", "undone after", "undone alone", "to a savepoint"].into_iter().enumerate() {
        let t = format!("old{n}");
        ok(&db, &mut b, &format!("CREATE TABLE {t} (id INT, v INT) USING column_only")).await;
        put(&db, &mut b, &t, &ROWS, Lie::Waiting).await;
        ok(&db, &mut a, "BEGIN ISOLATION LEVEL REPEATABLE READ").await;
        ok(&db, &mut a, "SELECT 1").await;
        let mut now = t.clone();
        if how != "undone alone" {
            ok(&db, &mut b, &format!("ALTER TABLE {t} ADD COLUMN u BIGINT")).await;
            ok(&db, &mut b, &format!("INSERT INTO {t} VALUES (5, 50, NULL)")).await;
            ok(&db, &mut b, &format!("INSERT INTO {t} VALUES (6, 60, 6)")).await;
        }
        match how {
            "renamed" => {
                now = format!("{t}_new");
                ok(&db, &mut b, &format!("ALTER TABLE {t} RENAME TO {now}")).await;
            }
            "undone after" | "undone alone" => {
                ok(&db, &mut b, "BEGIN").await;
                ok(&db, &mut b, &format!("ALTER TABLE {t} ADD COLUMN w INT")).await;
                ok(&db, &mut b, &format!("ALTER TABLE {t} ADD COLUMN x INT")).await;
                ok(&db, &mut b, "ROLLBACK").await;
            }
            "to a savepoint" => {
                ok(&db, &mut b, "BEGIN").await;
                ok(&db, &mut b, "SAVEPOINT sp").await;
                ok(&db, &mut b, &format!("ALTER TABLE {t} ADD COLUMN w INT")).await;
                ok(&db, &mut b, "ROLLBACK TO sp").await;
                ok(&db, &mut b, "COMMIT").await;
            }
            _ => {}
        }
        if how == "undone alone" {
            // The layout is the one it was: the old snapshot reads on.
            assert_eq!(read(&db, &mut a, &format!("SELECT id, v FROM {now} ORDER BY id")).await, "1|10;2|20;3|30;4|40", "{how}");
            ok(&db, &mut a, "COMMIT").await;
            continue;
        }
        let e = failed(&db, &mut a, &format!("SELECT id, v FROM {now} ORDER BY id")).await;
        assert!(e.contains("C40001"), "{how}: {e}");
        ok(&db, &mut a, "ROLLBACK").await;
        assert_eq!(
            read(&db, &mut a, &format!("SELECT id, v, u FROM {now} ORDER BY id")).await,
            "1|10|;2|20|;3|30|;4|40|;5|50|;6|60|6",
            "{how}: a new transaction reads it"
        );
    }
}

/// The code and the message of an `ErrorResponse`'s body.
fn code_and_message(body: &str) -> (String, String) {
    let field = |tag: char| body.split('\0').find_map(|f| f.strip_prefix(tag)).unwrap_or_default().to_string();
    (field('C'), field('M'))
}

/// Runs `sql` through Parse, Bind and Execute; its error's code and message.
async fn refused_when_prepared(db: &Arc<Database>, sql: &str) -> (String, String) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut s = session(db);
    let mut batch = Vec::new();
    let mut message = |tag: u8, body: &[u8]| {
        batch.push(tag);
        batch.extend_from_slice(&((body.len() + 4) as i32).to_be_bytes());
        batch.extend_from_slice(body);
    };
    message(b'P', &[&b"\0"[..], sql.as_bytes(), &b"\0\0\0"[..]].concat());
    message(b'B', b"\0\0\0\0\0\0\0\0");
    message(b'E', b"\0\0\0\0\0");
    message(b'S', b"");
    message(b'X', b"");
    s.client.write_all(&batch).await.unwrap();
    Box::pin(run_message_loop_inner(db, &mut s.state, &mut s.server)).await.expect("the session ended cleanly");
    loop {
        let kind = s.client.read_u8().await.unwrap();
        let len = s.client.read_i32().await.unwrap() as usize;
        let mut body = vec![0u8; len - 4];
        s.client.read_exact(&mut body).await.unwrap();
        match kind {
            b'E' => return code_and_message(&String::from_utf8_lossy(&body)),
            b'Z' => panic!("{sql} did not fail"),
            _ => {}
        }
    }
}

/// The engine leads a message with its code so that it keeps it from one
/// statement to the next; a client is given it as a field, once.
#[tokio::test(flavor = "multi_thread")]
async fn a_message_reaches_the_client_without_its_code_in_front() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE dz (id INT, v BIGINT, w BIGINT) USING column_only").await;
    put(&db, &mut s, "dz", &["(1, 10, 2)", "(2, 20, 0)"], Lie::Grouped).await;
    let sql = "SELECT sum(v / w) FROM dz";
    let want = ("22012".to_string(), "division by zero".to_string());
    assert_eq!(code_and_message(&failed(&db, &mut s, sql).await), want);
    assert_eq!(refused_when_prepared(&db, sql).await, want);

    // Refused by the table, and by a partition of the table named.
    ok(&db, &mut s, "CREATE ANALYTICS TABLE oc (ts TIMESTAMPTZ NOT NULL, v BIGINT) WITH (partition_interval = '1 month', column_only_after = '0')").await;
    ok(&db, &mut s, "INSERT INTO oc VALUES ('2026-01-06 00:00:00+00', 5)").await;
    for sql in ["CREATE INDEX dz_v ON dz (v)", "CREATE INDEX oc_v ON oc (v)", "CREATE UNIQUE INDEX dz_u ON dz (v) WHERE v > 5"] {
        let (code, message) = code_and_message(&failed(&db, &mut s, sql).await);
        assert_eq!(code, "0A000", "{sql}: {message}");
        assert!(!message.starts_with("0A000"), "{sql}: {message}");
        let (code, message) = refused_when_prepared(&db, sql).await;
        assert_eq!(code, "0A000", "{sql}: {message}");
        assert!(!message.starts_with("0A000"), "{sql}: {message}");
    }
}

#[test]
fn only_a_messages_own_code_is_taken_off() {
    for (message, code, want) in [
        ("22012: division by zero", "22012", "division by zero"),
        ("0A000: no", "0A000", "no"),
        // Another code, or none, or what only looks like one.
        ("22012: division by zero", "XX000", "22012: division by zero"),
        ("division by zero", "22012", "division by zero"),
        ("22012:division", "22012", "22012:division"),
        ("22012: ", "22012", "22012: "),
        ("süß: no", "22012", "süß: no"),
        // The gateway reads this one in the message.
        ("RDB02: not here", "RDB02", "RDB02: not here"),
    ] {
        assert_eq!(without_code(message, code), want, "{message} {code}");
        if code != "XX000" && message.starts_with(code) && message[5..].starts_with(':') {
            assert_eq!(sqlstate_for(message), code, "{message}");
        }
    }
}

/// Types of varying length are stored as bytes, and `INSERT … SELECT` wrote
/// those bytes down as text.
#[tokio::test(flavor = "multi_thread")]
async fn insert_select_carries_ranges_bits_shapes_and_arrays() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    let columns = "id INT, i4 INT4RANGE, i8 INT8RANGE, n NUMRANGE, ts TSRANGE, tz TSTZRANGE, d DATERANGE, b BIT(4), vb VARBIT, \
                   p PATH, g POLYGON, a INT[], ta TEXT[], x BYTEA, j JSONB";
    ok(&db, &mut s, &format!("CREATE TABLE src ({columns})")).await;
    let rows = [
        "(1, '[1,5]', '(,10)', '[1.5,2.5)', '[2026-01-01 08:00,2026-01-02)', '[2026-01-01 08:00+00,)', '[2026-01-01,2026-01-03]', \
         '1010', '10111', '((0,0),(1,1),(2,0))', '((0,0),(1,1),(2,0))', '{1,NULL,3}', '{\"a b\",\"it''s\"}', '\\x00ff', '{\"k\": 1}')",
        "(2, 'empty', 'empty', 'empty', 'empty', 'empty', 'empty', '0000', '0', '[(0,0),(1.5,1)]', '((1,2),(3,4))', '{}', '{}', '\\x01', '[]')",
        "(3, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)",
    ];
    ok(&db, &mut s, &format!("INSERT INTO src VALUES {}", rows.join(", "))).await;
    let want = pg_rows(&db, &mut s, "SELECT * FROM src ORDER BY id").await;
    assert_eq!(want[0][1].as_deref(), Some("[1,6)"));
    assert_eq!(want[0][7].as_deref(), Some("1010"));
    assert_eq!(want[0][10].as_deref(), Some("((0,0),(1,1),(2,0))"));
    assert!(want[2][1..].iter().all(Option::is_none));

    ok(&db, &mut s, &format!("CREATE TABLE by_star ({columns})")).await;
    ok(&db, &mut s, "INSERT INTO by_star SELECT * FROM src").await;
    assert_eq!(pg_rows(&db, &mut s, "SELECT * FROM by_star ORDER BY id").await, want, "row to row");
    // By name, in another order.
    ok(&db, &mut s, "CREATE TABLE by_name (g POLYGON, i4 INT4RANGE, id INT, b BIT(4))").await;
    ok(&db, &mut s, "INSERT INTO by_name (id, b, i4, g) SELECT id, b, i4, g FROM src WHERE id < 3").await;
    assert_eq!(
        read(&db, &mut s, "SELECT id, b, i4, g FROM by_name ORDER BY id").await,
        "1|1010|[1,6)|((0,0),(1,1),(2,0));2|0000|empty|((1,2),(3,4))"
    );

    // Out of row groups. (A column-only table keeps no JSON.)
    let columns = columns.trim_end_matches(", j JSONB");
    let names = "id, i4, i8, n, ts, tz, d, b, vb, p, g, a, ta, x";
    let want = pg_rows(&db, &mut s, &format!("SELECT {names} FROM src ORDER BY id")).await;
    for using in ["columnar", "column_only"] {
        for lie in LIES {
            let from = format!("{using}_{}", format!("{lie:?}").to_lowercase());
            ok(&db, &mut s, &format!("CREATE TABLE {from} ({columns}) USING {using}")).await;
            for id in 1..=3 {
                ok(&db, &mut s, &format!("INSERT INTO {from} SELECT {names} FROM src WHERE id = {id}")).await;
                if using == "column_only" && (lie == Lie::Grouped || lie == Lie::Both && id == 2) {
                    declared_partition_statements::analytics::move_waiting(&db, &from).await.map_err(|e| e.1.clone()).unwrap();
                }
            }
            ok(&db, &mut s, &format!("CREATE TABLE to_{from} ({columns})")).await;
            ok(&db, &mut s, &format!("INSERT INTO to_{from} SELECT * FROM {from}")).await;
            assert_eq!(pg_rows(&db, &mut s, &format!("SELECT * FROM to_{from} ORDER BY id")).await, want, "{from}");
        }
    }
}

#[cfg(feature = "vector")]
#[tokio::test(flavor = "multi_thread")]
async fn insert_select_carries_vectors() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE v1 (id INT, e VECTOR(3))").await;
    ok(&db, &mut s, "INSERT INTO v1 VALUES (1, '[1,0.5,-2]'), (2, NULL)").await;
    ok(&db, &mut s, "CREATE TABLE v2 (id INT, e VECTOR(3))").await;
    ok(&db, &mut s, "INSERT INTO v2 SELECT id, e FROM v1").await;
    assert_eq!(read(&db, &mut s, "SELECT id, e FROM v2 ORDER BY id").await, "1|[1,0.5,-2];2|");
}

/// Each field of an `ErrorResponse` ends at a NUL: one in the text itself
/// cost the client its place in the stream.
#[tokio::test(flavor = "multi_thread")]
async fn a_nul_in_an_error_keeps_the_connection() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    send_error_response(&mut s.server, "22P02", "malformed range literal: \"\0\0\u{1}\"").await.unwrap();
    send_command_complete(&mut s.server, "SELECT 0").await.unwrap();
    use tokio::io::AsyncReadExt;
    let mut seen = Vec::new();
    for _ in 0..2 {
        let kind = s.client.read_u8().await.unwrap();
        let len = s.client.read_i32().await.unwrap() as usize;
        let mut body = vec![0u8; len - 4];
        s.client.read_exact(&mut body).await.unwrap();
        if kind == b'E' {
            let (code, message) = code_and_message(&String::from_utf8_lossy(&body));
            assert_eq!((code.as_str(), message.as_str()), ("22P02", "malformed range literal: \"\\0\\0\u{1}\""));
        }
        seen.push(kind);
    }
    assert_eq!(seen, [b'E', b'C']);
}

/// The SQLSTATE `sql` fails with.
async fn code_of(db: &Arc<Database>, s: &mut Session, sql: &str) -> String {
    code_and_message(&failed(db, s, sql).await).0
}

/// A column dropped and added again under its name has nothing of the one
/// before, in the row groups as in the row files.
#[tokio::test(flavor = "multi_thread")]
async fn a_dropped_column_does_not_come_back_with_the_next_of_its_name() {
    crate::replication::test_support::init_globals();
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().to_string_lossy().to_string();
    let mut db = Arc::new(Database::new_named(&root, false, "dropped_again").await);
    let mut s = session(&db);
    let name = |lie: Lie| format!("dc_{}", format!("{lie:?}").to_lowercase());
    for lie in LIES {
        let t = name(lie);
        ok(&db, &mut s, &format!("CREATE TABLE {t} (id INT, b BIGINT, name TEXT DEFAULT 'n') USING column_only")).await;
        put(&db, &mut s, &t, &["(1, 10, 'a')", "(2, NULL, 'b')", "(3, 30, NULL)", "(4, 40, 'd')"], lie).await;
        // In a block that is rolled back it is as it was.
        ok(&db, &mut s, "BEGIN").await;
        ok(&db, &mut s, &format!("ALTER TABLE {t} DROP COLUMN b")).await;
        assert_eq!(read(&db, &mut s, &format!("SELECT * FROM {t} ORDER BY id")).await, "1|a;2|b;3|;4|d", "{t}");
        ok(&db, &mut s, "ROLLBACK").await;
        assert_eq!(read(&db, &mut s, &format!("SELECT * FROM {t} ORDER BY id")).await, "1|10|a;2||b;3|30|;4|40|d", "{t}");

        ok(&db, &mut s, &format!("ALTER TABLE {t} DROP COLUMN b")).await;
        assert_eq!(read(&db, &mut s, &format!("SELECT * FROM {t} ORDER BY id")).await, "1|a;2|b;3|;4|d", "{t}");
        failed(&db, &mut s, &format!("SELECT b FROM {t}")).await;
        ok(&db, &mut s, &format!("INSERT INTO {t} VALUES (5, 'e')")).await;
        ok(&db, &mut s, &format!("ALTER TABLE {t} ADD COLUMN b BIGINT")).await;
        assert_eq!(read(&db, &mut s, &format!("SELECT count(*), count(b), sum(b) FROM {t}")).await, "5|0|", "{t}");
        ok(&db, &mut s, &format!("INSERT INTO {t} (id, b) VALUES (6, 60)")).await;
    }
    for restarted in [false, true] {
        for lie in LIES {
            let t = name(lie);
            assert_eq!(
                read(&db, &mut s, &format!("SELECT id, name, b FROM {t} ORDER BY id")).await,
                "1|a|;2|b|;3||;4|d|;5|e|;6|n|60",
                "{t}, restarted: {restarted}"
            );
        }
        if restarted {
            return;
        }
        drop(s);
        drop(db);
        crate::core::wal::remove_for(&root);
        db = Arc::new(Database::new_named(&root, false, "dropped_again").await);
        s = session(&db);
    }
}

/// A side file that cannot be opened for want of file handles fails the
/// statement that needed it with 53000. The session goes on, the table is as
/// it was, and the statement works once there are handles again.
#[tokio::test(flavor = "multi_thread")]
async fn a_side_file_with_no_handle_left_fails_the_statement() {
    use crate::core::storage_providers::file_sync::open_test_hooks;
    crate::replication::test_support::init_globals();
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().to_string_lossy().to_string();
    let db = Arc::new(Database::new_named(&root, false, "no_handle_left").await);
    let mut s = session(&db);
    for (t, using) in [("nh_heap", ""), ("nh_col", " USING columnar"), ("nh_only", " USING column_only")] {
        ok(&db, &mut s, &format!("CREATE TABLE {t} (id INT, v INT){using}")).await;
        ok(&db, &mut s, &format!("INSERT INTO {t} VALUES (1, 10), (2, 20)")).await;
        open_test_hooks::fail_after(&root, 0);
        let said = failed(&db, &mut s, &format!("ALTER TABLE {t} ADD COLUMN w INT")).await;
        open_test_hooks::clear(&root);
        assert_eq!(code_and_message(&said).0, "53000", "{t}");
        assert_eq!(read(&db, &mut s, &format!("SELECT * FROM {t} ORDER BY id")).await, "1|10;2|20", "{t}");
        ok(&db, &mut s, &format!("ALTER TABLE {t} ADD COLUMN w INT")).await;
        assert_eq!(read(&db, &mut s, &format!("SELECT * FROM {t} ORDER BY id")).await, "1|10|;2|20|", "{t}");
    }
    drop(s);
    drop(db);
    crate::core::wal::remove_for(&root);
}

/// What changes a column-only table's schema alone is taken, and the rest is
/// refused before anything is done.
#[tokio::test(flavor = "multi_thread")]
async fn a_column_only_table_takes_what_leaves_its_rows_as_they_are() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for lie in LIES {
        let t = format!("sa_{}", format!("{lie:?}").to_lowercase());
        ok(&db, &mut s, &format!("CREATE TABLE {t} (id INT NOT NULL, v INT, w TEXT, CONSTRAINT v_low CHECK (v < 100)) USING column_only")).await;
        put(&db, &mut s, &t, &["(1, 10, 'a')", "(2, 20, NULL)", "(3, NULL, 'c')", "(4, 40, 'd')"], lie).await;
        ok(&db, &mut s, &format!("ALTER TABLE {t} ALTER COLUMN v SET DEFAULT 5")).await;
        ok(&db, &mut s, &format!("INSERT INTO {t} (id) VALUES (5)")).await;
        ok(&db, &mut s, &format!("ALTER TABLE {t} ALTER COLUMN v DROP DEFAULT")).await;
        ok(&db, &mut s, &format!("INSERT INTO {t} (id) VALUES (6)")).await;
        ok(&db, &mut s, &format!("ALTER TABLE {t} ALTER COLUMN v SET STATISTICS 100")).await;
        ok(&db, &mut s, &format!("ALTER TABLE {t} ALTER COLUMN w SET STORAGE EXTERNAL")).await;
        ok(&db, &mut s, &format!("ALTER TABLE {t} ALTER COLUMN w SET COMPRESSION pglz")).await;
        ok(&db, &mut s, &format!("INSERT INTO {t} VALUES (7, 70, repeat('long ', 1000))")).await;

        assert_eq!(code_of(&db, &mut s, &format!("INSERT INTO {t} VALUES (8, 100, NULL)")).await, "23514", "{t}");
        assert_eq!(code_of(&db, &mut s, &format!("ALTER TABLE {t} DROP CONSTRAINT v_high")).await, "42704", "{t}");
        ok(&db, &mut s, &format!("ALTER TABLE {t} DROP CONSTRAINT IF EXISTS v_high")).await;
        ok(&db, &mut s, "BEGIN").await;
        ok(&db, &mut s, &format!("ALTER TABLE {t} DROP CONSTRAINT v_low")).await;
        ok(&db, &mut s, &format!("INSERT INTO {t} VALUES (8, 100, NULL)")).await;
        ok(&db, &mut s, "ROLLBACK").await;
        assert_eq!(code_of(&db, &mut s, &format!("INSERT INTO {t} VALUES (8, 100, NULL)")).await, "23514", "{t}");
        ok(&db, &mut s, &format!("ALTER TABLE {t} DROP CONSTRAINT v_low")).await;
        ok(&db, &mut s, &format!("INSERT INTO {t} VALUES (8, 100, NULL)")).await;

        let rows = "1|10|1;2|20|0;3||1;4|40|1;5|5|0;6||0;7|70|5000;8|100|0";
        let all = format!("SELECT id, v, coalesce(length(w), 0) FROM {t} ORDER BY id");
        assert_eq!(read(&db, &mut s, &all).await, rows, "{t}");
        assert_eq!(code_of(&db, &mut s, &format!("ALTER TABLE {t} ALTER COLUMN v SET EXPRESSION AS (id + 1)")).await, "55000", "{t}");
        assert_eq!(read(&db, &mut s, &all).await, rows, "{t}");
        for what in [
            "REPLICA IDENTITY FULL",
            "ADD UNIQUE USING INDEX no_such",
            "DROP COLUMN w, ADD UNIQUE USING INDEX no_such",
        ] {
            assert_eq!(code_of(&db, &mut s, &format!("ALTER TABLE {t} {what}")).await, "0A000", "{t}: {what}");
            assert_eq!(read(&db, &mut s, &all).await, rows, "{t}: {what}");
        }
        // There already, whatever it is written with.
        ok(&db, &mut s, &format!("ALTER TABLE {t} ADD COLUMN IF NOT EXISTS v INT NOT NULL DEFAULT 4")).await;
        // The last column stays.
        ok(&db, &mut s, &format!("ALTER TABLE {t} DROP COLUMN v, DROP COLUMN w")).await;
        assert_eq!(code_of(&db, &mut s, &format!("ALTER TABLE {t} DROP COLUMN id")).await, "0A000", "{t}");
        assert_eq!(read(&db, &mut s, &format!("SELECT count(*), sum(id) FROM {t}")).await, "8|36", "{t}");
    }
}

/// A generated column made a plain one keeps its values and takes others;
/// the rows and the codes are PostgreSQL 18's.
#[tokio::test(flavor = "multi_thread")]
async fn a_generated_column_is_made_a_plain_one() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for kind in ["heap", "columnar", "column_only"] {
        let t = format!("de_{kind}");
        let all = format!("SELECT * FROM {t} ORDER BY id");
        ok(&db, &mut s, &format!("CREATE TABLE {t} (id INT NOT NULL, v INT, g INT GENERATED ALWAYS AS (v + 1) STORED) USING {kind}")).await;
        ok(&db, &mut s, &format!("INSERT INTO {t} VALUES (1, 1), (2, NULL)")).await;
        ok(&db, &mut s, "BEGIN").await;
        ok(&db, &mut s, &format!("ALTER TABLE {t} ALTER COLUMN g DROP EXPRESSION")).await;
        ok(&db, &mut s, "ROLLBACK").await;
        assert_eq!(code_of(&db, &mut s, &format!("UPDATE {t} SET g = 9 WHERE id = 1")).await, "428C9", "{t}");
        ok(&db, &mut s, &format!("ALTER TABLE {t} ALTER COLUMN g DROP EXPRESSION")).await;
        assert_eq!(code_of(&db, &mut s, &format!("ALTER TABLE {t} ALTER COLUMN g SET EXPRESSION AS (v + 2)")).await, "55000", "{t}");
        ok(&db, &mut s, &format!("UPDATE {t} SET g = 9 WHERE id = 1")).await;
        ok(&db, &mut s, &format!("UPDATE {t} SET v = 5 WHERE id = 2")).await;
        ok(&db, &mut s, &format!("INSERT INTO {t} VALUES (3, 3, 30)")).await;
        ok(&db, &mut s, &format!("INSERT INTO {t} (id, v) VALUES (4, 4)")).await;
        assert_eq!(read(&db, &mut s, &all).await, "1|1|9;2|5|;3|3|30;4|4|", "{t}");
        assert_eq!(code_of(&db, &mut s, &format!("ALTER TABLE {t} ALTER COLUMN g DROP EXPRESSION")).await, "55000", "{t}");
        ok(&db, &mut s, &format!("ALTER TABLE {t} ALTER COLUMN g DROP EXPRESSION IF EXISTS")).await;
        // What every table has, and what none can be given.
        ok(&db, &mut s, &format!("ALTER TABLE {t} REPLICA IDENTITY DEFAULT")).await;
        assert_eq!(code_of(&db, &mut s, &format!("ALTER TABLE {t} REPLICA IDENTITY NOTHING")).await, "0A000", "{t}");
    }
}

/// A generated column given another expression has its values in every row
/// there is, or the table is as it was; the rows and the codes are
/// PostgreSQL 18's.
#[tokio::test(flavor = "multi_thread")]
async fn a_generated_column_is_given_another_expression() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for (kind, lie) in [
        ("heap", Lie::Waiting),
        ("columnar", Lie::Waiting),
        ("column_only", Lie::Waiting),
        ("column_only", Lie::Grouped),
        ("column_only", Lie::Both),
    ] {
        let t = format!("sx_{kind}_{}", format!("{lie:?}").to_lowercase());
        let all = format!("SELECT * FROM {t} ORDER BY id");
        ok(
            &db,
            &mut s,
            &format!(
                "CREATE TABLE {t} (id INT PRIMARY KEY, v INT, g INT GENERATED ALWAYS AS (v + 1) STORED UNIQUE CONSTRAINT low CHECK (g < 100), \
                 h TEXT GENERATED ALWAYS AS ('h' || id::text) STORED NOT NULL, f NUMERIC(8,2) GENERATED ALWAYS AS (v * 1.5) STORED) USING {kind}"
            ),
        )
        .await;
        put(&db, &mut s, &t, &["(9, 1)", "(2, 2)", "(3, 3)", "(4, NULL)"], lie).await;
        // Its values are no row's any more.
        ok(&db, &mut s, &format!("DELETE FROM {t} WHERE id = 9")).await;
        ok(&db, &mut s, &format!("INSERT INTO {t} VALUES (1, 1)")).await;
        let before = "1|1|2|h1|1.50;2|2|3|h2|3.00;3|3|4|h3|4.50;4|||h4|";
        for (column, expression, code) in [
            ("g", "(v % 2)", "23505"),
            ("g", "(v + 97)", "23514"),
            ("h", "('h' || v::text)", "23502"),
            ("g", "(10 / (v - 2))", "22012"),
            ("v", "(id)", "55000"),
            ("g", "(g + 1)", "42P17"),
            ("g", "(length(h))", "42P17"),
            ("g", "(random())", "42P17"),
            ("g", "((SELECT 1))", "0A000"),
            ("g", "(nope + 1)", "42703"),
            ("nope", "(v)", "42703"),
            ("g", "('x'::text)", "42804"),
            ("g", "v", "42601"),
        ] {
            let sql = format!("ALTER TABLE {t} ALTER COLUMN {column} SET EXPRESSION AS {expression}");
            assert_eq!(code_of(&db, &mut s, &sql).await, code, "{sql}");
            assert_eq!(read(&db, &mut s, &all).await, before, "{sql}");
        }
        ok(&db, &mut s, "BEGIN").await;
        ok(&db, &mut s, &format!("ALTER TABLE {t} ALTER COLUMN g SET EXPRESSION AS (v * 10)")).await;
        ok(&db, &mut s, &format!("INSERT INTO {t} VALUES (5, 5)")).await;
        assert_eq!(
            read(&db, &mut s, &all).await,
            "1|1|10|h1|1.50;2|2|20|h2|3.00;3|3|30|h3|4.50;4|||h4|;5|5|50|h5|7.50",
            "{t}"
        );
        ok(&db, &mut s, "ROLLBACK").await;
        assert_eq!(read(&db, &mut s, &all).await, before, "{t}");
        // The old expression is the one a write computes.
        ok(&db, &mut s, &format!("INSERT INTO {t} VALUES (5, 5)")).await;
        assert_eq!(read(&db, &mut s, &format!("SELECT g FROM {t} WHERE id = 5")).await, "6", "{t}");
        let both = "ALTER COLUMN g SET EXPRESSION AS (v * 10), ALTER COLUMN f SET EXPRESSION AS (v / 3.0)";
        ok(&db, &mut s, &format!("ALTER TABLE {t} {both}")).await;
        assert_eq!(
            read(&db, &mut s, &all).await,
            "1|1|10|h1|0.33;2|2|20|h2|0.67;3|3|30|h3|1.00;4|||h4|;5|5|50|h5|1.67",
            "{t}"
        );
        assert_eq!(read(&db, &mut s, &format!("SELECT id FROM {t} WHERE g = 30")).await, "3", "{t}");
        // As the constraints were: over what is computed now.
        ok(&db, &mut s, &format!("UPDATE {t} SET v = 4 WHERE id = 4")).await;
        assert_eq!(code_of(&db, &mut s, &format!("INSERT INTO {t} VALUES (6, 4)")).await, "23505", "{t}");
        assert_eq!(code_of(&db, &mut s, &format!("INSERT INTO {t} VALUES (6, 10)")).await, "23514", "{t}");
        ok(&db, &mut s, &format!("INSERT INTO {t} VALUES (6, 6)")).await;
        assert_eq!(
            read(&db, &mut s, &all).await,
            "1|1|10|h1|0.33;2|2|20|h2|0.67;3|3|30|h3|1.00;4|4|40|h4|1.33;5|5|50|h5|1.67;6|6|60|h6|2.00",
            "{t}"
        );
    }
}

/// What reads the column, or is held by it, is not left behind: a partial
/// index takes in other rows, and a foreign key has to hold.
#[tokio::test(flavor = "multi_thread")]
async fn what_hangs_on_a_generated_column_is_looked_at() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE px (id INT, v INT, g INT GENERATED ALWAYS AS (v + 1) STORED)").await;
    ok(&db, &mut s, "CREATE UNIQUE INDEX px_i ON px (id) WHERE g > 10").await;
    ok(&db, &mut s, "CREATE INDEX px_g ON px (g)").await;
    ok(&db, &mut s, "INSERT INTO px VALUES (1, 1), (1, 2), (2, 3)").await;
    // Both rows of 1 would be in the index.
    assert_eq!(code_of(&db, &mut s, "ALTER TABLE px ALTER COLUMN g SET EXPRESSION AS (v + 20)").await, "23505");
    ok(&db, &mut s, "ALTER TABLE px ALTER COLUMN g SET EXPRESSION AS (v + 9)").await;
    assert_eq!(read(&db, &mut s, "SELECT * FROM px ORDER BY id, v").await, "1|1|10;1|2|11;2|3|12");
    assert_eq!(read(&db, &mut s, "SELECT v FROM px WHERE g = 11").await, "2");
    assert_eq!(read(&db, &mut s, "SELECT v FROM px WHERE g = 3").await, "");
    assert_eq!(code_of(&db, &mut s, "INSERT INTO px VALUES (2, 9)").await, "23505");
    ok(&db, &mut s, "INSERT INTO px VALUES (2, 0)").await;

    ok(&db, &mut s, "CREATE TABLE gp (id INT PRIMARY KEY, g INT GENERATED ALWAYS AS (id * 2) STORED UNIQUE) USING column_only").await;
    ok(&db, &mut s, "CREATE TABLE gc (g INT REFERENCES gp (g))").await;
    ok(&db, &mut s, "INSERT INTO gp VALUES (1), (2)").await;
    ok(&db, &mut s, "INSERT INTO gc VALUES (4)").await;
    assert_eq!(code_of(&db, &mut s, "ALTER TABLE gp ALTER COLUMN g SET EXPRESSION AS (id * 3)").await, "23503");
    assert_eq!(read(&db, &mut s, "SELECT * FROM gp ORDER BY id").await, "1|2;2|4");
    ok(&db, &mut s, "DROP TABLE gc").await;
    ok(&db, &mut s, "ALTER TABLE gp ALTER COLUMN g SET EXPRESSION AS (id * 3)").await;
    assert_eq!(read(&db, &mut s, "SELECT * FROM gp ORDER BY id").await, "1|3;2|6");
    // One that reads another is refused when it is added, too.
    assert_eq!(code_of(&db, &mut s, "ALTER TABLE gp ADD COLUMN h INT GENERATED ALWAYS AS (g + 1) STORED").await, "42P17");
}

/// A dump writes an identity column and a `SERIAL` as an ALTER each, behind
/// the table: the next number follows the rows, before and after a restart.
#[tokio::test(flavor = "multi_thread")]
async fn a_dump_with_counted_columns_is_restored() {
    crate::replication::test_support::init_globals();
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().to_string_lossy().to_string();
    let db = Arc::new(Database::new_named(&root, false, "counted_restore").await);
    let mut s = session(&db);
    for (t, rows_first) in [("ca", true), ("cb", false)] {
        ok(&db, &mut s, &format!("CREATE TABLE public.{t} (id integer NOT NULL, n integer NOT NULL, v integer) USING column_only")).await;
        let rows = format!("INSERT INTO public.{t} SELECT g, g, g FROM generate_series(1, 100) g");
        if rows_first {
            ok(&db, &mut s, &rows).await;
        }
        ok(
            &db,
            &mut s,
            &format!(
                "ALTER TABLE public.{t} ALTER COLUMN id ADD GENERATED BY DEFAULT AS IDENTITY (SEQUENCE NAME public.{t}_id_seq \
                 START WITH 1 INCREMENT BY 1 NO MINVALUE NO MAXVALUE CACHE 1)"
            ),
        )
        .await;
        ok(&db, &mut s, &format!("CREATE SEQUENCE public.{t}_n_seq AS integer START WITH 1 INCREMENT BY 1 NO MINVALUE NO MAXVALUE CACHE 1")).await;
        ok(&db, &mut s, &format!("ALTER SEQUENCE public.{t}_n_seq OWNED BY public.{t}.n")).await;
        ok(&db, &mut s, &format!("ALTER TABLE ONLY public.{t} ALTER COLUMN n SET DEFAULT nextval('public.{t}_n_seq'::regclass)")).await;
        if !rows_first {
            ok(&db, &mut s, &rows).await;
        }
        ok(&db, &mut s, &format!("SELECT pg_catalog.setval('public.{t}_id_seq', 100, true)")).await;
        ok(&db, &mut s, &format!("SELECT pg_catalog.setval('public.{t}_n_seq', 100, true)")).await;
        ok(&db, &mut s, &format!("INSERT INTO {t} (v) VALUES (-1)")).await;
        assert_eq!(read(&db, &mut s, &format!("SELECT id, n FROM {t} WHERE v = -1")).await, "101|101", "{t}");
    }
    drop(s);
    drop(db);
    crate::core::wal::remove_for(&root);
    let db = Arc::new(Database::new_named(&root, false, "counted_restore").await);
    let mut s = session(&db);
    for t in ["ca", "cb"] {
        ok(&db, &mut s, &format!("INSERT INTO {t} (v) VALUES (-2)")).await;
        // (Numbers may be skipped by a restart, and none is given twice.)
        assert_eq!(
            read(&db, &mut s, &format!("SELECT count(*), count(DISTINCT id), count(DISTINCT n), min(id) > 101, min(n) > 101 FROM {t} WHERE v = -2")).await,
            "1|1|1|t|t",
            "{t}"
        );
        assert_eq!(read(&db, &mut s, &format!("SELECT count(*), count(DISTINCT id) FROM {t}")).await, "102|102", "{t}");
    }
}

/// `COPY table FROM STDIN` of `data`: the tag, or the error.
async fn copy_in(db: &Arc<Database>, s: &mut Session, table: &str, data: &str) -> Result<String, String> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut frames = vec![b'd'];
    frames.extend_from_slice(&((data.len() + 4) as i32).to_be_bytes());
    frames.extend_from_slice(data.as_bytes());
    frames.push(b'c');
    frames.extend_from_slice(&4i32.to_be_bytes());
    s.client.write_all(&frames).await.unwrap();
    let sql = format!("COPY {table} FROM STDIN");
    Box::pin(execute_recorded(db, &mut s.state, &mut s.server, &sql, &[], false, None)).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    loop {
        let kind = s.client.read_u8().await.unwrap();
        let len = s.client.read_i32().await.unwrap() as usize;
        let mut body = vec![0u8; len - 4];
        s.client.read_exact(&mut body).await.unwrap();
        match kind {
            b'C' => return Ok(String::from_utf8_lossy(&body).trim_end_matches('\0').to_string()),
            b'E' => return Err(String::from_utf8_lossy(&body).to_string()),
            _ => {}
        }
    }
}

/// Every way of writing `(id, v)` into `t` is refused with `code`, and
/// stores nothing. `bad` is the value of `v`, `\N` for NULL.
async fn takes_no(db: &Arc<Database>, s: &mut Session, t: &str, bad: &str, code: &str) {
    let count = format!("SELECT count(*) FROM {t}");
    let before = read(db, s, &count).await;
    let value = if bad == "\\N" { "NULL" } else { bad };
    for sql in [
        format!("INSERT INTO {t} (id, v) VALUES (9001, {value})"),
        format!("INSERT INTO {t} (id, v) VALUES (9001, 1), (9002, {value})"),
        format!("INSERT INTO {t} (id, v) SELECT g, CASE WHEN g = 9003 THEN {value} ELSE 1 END FROM generate_series(9001, 9004) g"),
    ] {
        assert_eq!(code_of(db, s, &sql).await, code, "{sql}");
        assert_eq!(read(db, s, &count).await, before, "{sql}");
    }
    let e = copy_in(db, s, &format!("{t} (id, v)"), &format!("9001\t1\n9002\t{bad}\n")).await.expect_err("the row is bad");
    assert_eq!(code_and_message(&e).0, code, "COPY {t}: {e}");
    assert_eq!(read(db, s, &count).await, before, "COPY {t}");
    ok(db, s, "DROP TABLE IF EXISTS bad_src, bad_file").await;
    ok(db, s, "CREATE TABLE bad_src (id INT, v INT) USING column_only").await;
    ok(db, s, &format!("INSERT INTO bad_src VALUES (9001, 1), (9002, {value})")).await;
    ok(db, s, "EXPORT CRDB FROM bad_src INTO bad_file").await;
    let sql = format!("IMPORT CRDB INTO {t} FROM bad_file");
    assert_eq!(code_of(db, s, &sql).await, code, "{sql}");
    assert_eq!(read(db, s, &count).await, before, "{sql}");
}

/// Where the row is that a promise about every row meets.
const PLACES: [&str; 4] = ["group", "waiting", "later", "none"];

/// A thousand rows in row groups and three behind them, `bad` the value of
/// `v` in one of them: in a group, in a row file, or in a group behind the
/// first.
async fn thousand(db: &Arc<Database>, s: &mut Session, t: &str, bad: &str, place: &str) {
    let of = |at: i32, place_of: &str| if place == place_of { format!("CASE WHEN g = {at} THEN {bad} ELSE g END") } else { "g".to_string() };
    ok(db, s, &format!("CREATE TABLE {t} (id INT, v INT) USING column_only")).await;
    ok(db, s, &format!("INSERT INTO {t} SELECT g, {} FROM generate_series(1, 500) g", of(400, "group"))).await;
    ok(db, s, &format!("INSERT INTO {t} SELECT g, {} FROM generate_series(501, 1000) g", of(777, "later"))).await;
    declared_partition_statements::analytics::move_waiting(db, t).await.map_err(|e| e.1.clone()).unwrap();
    for id in 1001..=1003 {
        let v = if place == "waiting" && id == 1002 { bad.to_string() } else { id.to_string() };
        ok(db, s, &format!("INSERT INTO {t} VALUES ({id}, {v})")).await;
    }
}

/// `SET NOT NULL` over a NULL is refused wherever the NULL is, and over none
/// it holds from then on for every way of writing, after a restart too.
#[tokio::test(flavor = "multi_thread")]
async fn set_not_null_is_true_of_every_row() {
    crate::replication::test_support::init_globals();
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().to_string_lossy().to_string();
    let db = Arc::new(Database::new_named(&root, false, "all_not_null").await);
    let mut s = session(&db);
    for place in PLACES {
        let t = format!("nn_{place}");
        thousand(&db, &mut s, &t, "NULL", place).await;
        let set = format!("ALTER TABLE {t} ALTER COLUMN v SET NOT NULL");
        let nulls = format!("SELECT count(*), count(v) FROM {t}");
        if place != "none" {
            let (code, message) = code_and_message(&failed(&db, &mut s, &set).await);
            assert_eq!((code.as_str(), message), ("23502", format!("column \"v\" of relation \"{t}\" contains null values")), "{place}");
            assert_eq!(read(&db, &mut s, &nulls).await, "1003|1002", "{place}");
            // The column takes a NULL as before.
            ok(&db, &mut s, &format!("INSERT INTO {t} VALUES (1004, NULL)")).await;
            assert_eq!(read(&db, &mut s, &nulls).await, "1004|1002", "{place}");
            continue;
        }
        // Undone, it is not there.
        ok(&db, &mut s, "BEGIN").await;
        ok(&db, &mut s, &set).await;
        ok(&db, &mut s, "ROLLBACK").await;
        ok(&db, &mut s, &format!("INSERT INTO {t} VALUES (1004, NULL)")).await;
        assert_eq!(code_of(&db, &mut s, &set).await, "23502");
        ok(&db, &mut s, &format!("DELETE FROM {t} WHERE v IS NULL")).await;
        ok(&db, &mut s, &set).await;
        assert_eq!(read(&db, &mut s, &nulls).await, "1003|1003");
        takes_no(&db, &mut s, &t, "\\N", "23502").await;
        ok(&db, &mut s, &format!("INSERT INTO {t} VALUES (1004, 1004)")).await;
    }
    drop(s);
    drop(db);
    crate::core::wal::remove_for(&root);
    let db = Arc::new(Database::new_named(&root, false, "all_not_null").await);
    let mut s = session(&db);
    assert_eq!(code_of(&db, &mut s, "INSERT INTO nn_none VALUES (1005, NULL)").await, "23502");
    assert_eq!(read(&db, &mut s, "SELECT count(*), count(v), sum(v) FROM nn_none").await, "1004|1004|504510");
    assert_eq!(read(&db, &mut s, "SELECT count(*), count(v) FROM nn_group").await, "1004|1002");
}

/// A group written before the column was added has no value of it.
#[tokio::test(flavor = "multi_thread")]
async fn a_column_added_behind_the_rows_is_null_in_them() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for lie in LIES {
        let t = format!("ab_{}", format!("{lie:?}").to_lowercase());
        ok(&db, &mut s, &format!("CREATE TABLE {t} (id INT, v INT) USING column_only")).await;
        put(&db, &mut s, &t, &ROWS, lie).await;
        ok(&db, &mut s, &format!("ALTER TABLE {t} ADD COLUMN u INT")).await;
        assert_eq!(code_of(&db, &mut s, &format!("ALTER TABLE {t} ALTER COLUMN u SET NOT NULL")).await, "23502", "{t}");
        assert_eq!(code_of(&db, &mut s, &format!("ALTER TABLE {t} ADD CHECK (u IS NOT NULL)")).await, "23514", "{t}");
        // A NULL is no reason to refuse a comparison.
        ok(&db, &mut s, &format!("ALTER TABLE {t} ADD CHECK (u > 0)")).await;
        ok(&db, &mut s, &format!("DELETE FROM {t}")).await;
        ok(&db, &mut s, &format!("ALTER TABLE {t} ALTER COLUMN u SET NOT NULL")).await;
        assert_eq!(code_of(&db, &mut s, &format!("INSERT INTO {t} VALUES (5, 50, 0)")).await, "23514", "{t}");
        assert_eq!(code_of(&db, &mut s, &format!("INSERT INTO {t} VALUES (5, 50, NULL)")).await, "23502", "{t}");
        ok(&db, &mut s, &format!("INSERT INTO {t} VALUES (5, 50, 1)")).await;
        assert_eq!(read(&db, &mut s, &format!("SELECT * FROM {t}")).await, "5|50|1", "{t}");
    }
}

/// `DROP NOT NULL` keeps every value, and the table the kind it is.
#[tokio::test(flavor = "multi_thread")]
async fn drop_not_null_keeps_the_rows() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for lie in LIES {
        let t = format!("dn_{}", format!("{lie:?}").to_lowercase());
        ok(&db, &mut s, &format!("CREATE TABLE {t} (id INT NOT NULL, name TEXT NOT NULL, v INT NOT NULL) USING column_only")).await;
        put(&db, &mut s, &t, &["(1, 'one', 10)", "(2, '', 0)", "(3, 'three', 30)", "(4, 'four', 40)"], lie).await;
        let all = format!("SELECT id, name, v, v IS NULL FROM {t} ORDER BY id");
        let rows = "1|one|10|f;2||0|f;3|three|30|f;4|four|40|f";
        ok(&db, &mut s, "BEGIN").await;
        ok(&db, &mut s, &format!("ALTER TABLE {t} ALTER COLUMN v DROP NOT NULL")).await;
        ok(&db, &mut s, &format!("INSERT INTO {t} VALUES (5, 'five', NULL)")).await;
        assert_eq!(read(&db, &mut s, &all).await, format!("{rows};5|five||t"), "{t}");
        ok(&db, &mut s, "ROLLBACK").await;
        assert_eq!(read(&db, &mut s, &all).await, rows, "{t}");
        assert_eq!(code_of(&db, &mut s, &format!("INSERT INTO {t} VALUES (5, 'five', NULL)")).await, "23502", "{t}");

        for name in ["name", "v"] {
            ok(&db, &mut s, &format!("ALTER TABLE {t} ALTER COLUMN {name} DROP NOT NULL")).await;
        }
        ok(&db, &mut s, &format!("INSERT INTO {t} VALUES (5, NULL, NULL)")).await;
        assert_eq!(read(&db, &mut s, &all).await, format!("{rows};5|||t"), "{t}");
        assert_eq!(read(&db, &mut s, &format!("SELECT count(*), count(name), count(v), sum(v) FROM {t}")).await, "5|4|4|80", "{t}");
        let kind = format!("SELECT amname FROM pg_class c JOIN pg_am a ON a.oid = c.relam WHERE relname = '{t}'");
        assert_eq!(read(&db, &mut s, &kind).await, "column_only");
        // And back.
        assert_eq!(code_of(&db, &mut s, &format!("ALTER TABLE {t} ALTER COLUMN v SET NOT NULL")).await, "23502", "{t}");
        ok(&db, &mut s, &format!("DELETE FROM {t} WHERE id = 5")).await;
        ok(&db, &mut s, &format!("ALTER TABLE {t} ALTER COLUMN v SET NOT NULL, ALTER COLUMN name SET NOT NULL")).await;
        assert_eq!(read(&db, &mut s, &all).await, rows, "{t}");
    }
}

/// `ADD CHECK` over a row that breaks it is refused wherever the row is, and
/// leaves no constraint; over none it holds from then on.
#[tokio::test(flavor = "multi_thread")]
async fn add_check_is_true_of_every_row() {
    crate::replication::test_support::init_globals();
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().to_string_lossy().to_string();
    let db = Arc::new(Database::new_named(&root, false, "all_checked").await);
    let mut s = session(&db);
    for place in PLACES {
        let t = format!("ck_{place}");
        thousand(&db, &mut s, &t, "-1", place).await;
        let add = format!("ALTER TABLE {t} ADD CONSTRAINT v_up CHECK (v >= 0)");
        if place != "none" {
            let (code, message) = code_and_message(&failed(&db, &mut s, &add).await);
            assert_eq!(
                (code.as_str(), message),
                ("23514", format!("check constraint \"v_up\" of relation \"{t}\" is violated by some row")),
                "{place}"
            );
            assert_eq!(read(&db, &mut s, &format!("SELECT count(*) FROM pg_constraint WHERE conname = 'v_up' AND conrelid = '{t}'::regclass")).await, "0");
            ok(&db, &mut s, &format!("INSERT INTO {t} VALUES (1004, -1)")).await;
            continue;
        }
        ok(&db, &mut s, "BEGIN").await;
        ok(&db, &mut s, &add).await;
        ok(&db, &mut s, "ROLLBACK").await;
        ok(&db, &mut s, &format!("INSERT INTO {t} VALUES (1004, -1)")).await;
        assert_eq!(code_of(&db, &mut s, &add).await, "23514");
        ok(&db, &mut s, &format!("DELETE FROM {t} WHERE v < 0")).await;
        ok(&db, &mut s, &add).await;
        takes_no(&db, &mut s, &t, "-1", "23514").await;
        ok(&db, &mut s, &format!("INSERT INTO {t} VALUES (1004, NULL)")).await;
    }
    drop(s);
    drop(db);
    crate::core::wal::remove_for(&root);
    let db = Arc::new(Database::new_named(&root, false, "all_checked").await);
    let mut s = session(&db);
    assert_eq!(code_of(&db, &mut s, "INSERT INTO ck_none VALUES (1005, -1)").await, "23514");
    assert_eq!(read(&db, &mut s, "SELECT count(*), count(v), min(v) FROM ck_none").await, "1004|1003|1");
}

/// The checks a query of row groups may decline, or reads by other means,
/// are judged as they are for a write.
#[tokio::test(flavor = "multi_thread")]
async fn add_check_judges_every_kind_of_condition() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    let columns = "id INT, n NUMERIC(10, 2), t TEXT, d DATE, at TIMESTAMPTZ, f FLOAT8, b BOOL";
    let rows = [
        "(1, 1.50, 'alpha', '2026-01-01', '2026-01-01 10:00+00', 0.5, true)",
        "(2, 20.25, 'beta', '2026-02-01', '2026-02-01 10:00+00', -2, false)",
        "(3, NULL, NULL, NULL, NULL, NULL, NULL)",
        "(4, 99.99, 'Delta', '2026-04-01', '2026-04-01 10:00+00', 8, true)",
    ];
    for lie in LIES {
        let t = format!("kc_{}", format!("{lie:?}").to_lowercase());
        ok(&db, &mut s, &format!("CREATE TABLE {t} ({columns}) USING column_only")).await;
        put(&db, &mut s, &t, &rows, lie).await;
        for (check, holds) in [
            ("n < 100", true),
            ("n < 99.99", false),
            ("t LIKE '%a'", true),
            ("t LIKE '%ta'", false),
            ("t IN ('alpha', 'beta', 'Delta')", true),
            ("t IN ('alpha', 'beta')", false),
            ("length(t) >= 4", true),
            ("length(t) > 4", false),
            ("d >= DATE '2026-01-01'", true),
            ("d > DATE '2026-01-01'", false),
            ("at < TIMESTAMPTZ '2026-04-01 10:00:01+00'", true),
            ("at < TIMESTAMPTZ '2026-04-01 10:00:00+00'", false),
            ("f > -3 AND f < 9", true),
            ("f > -2 OR b", false),
            ("coalesce(n, 0) < 100", true),
            ("coalesce(n, 100) < 100", false),
            ("n IS NOT NULL OR t IS NULL", true),
            ("n IS NOT NULL", false),
            ("CASE WHEN id = 3 THEN n IS NULL ELSE n > 1 END", true),
            ("CASE WHEN id = 3 THEN n IS NULL ELSE n > 2 END", false),
        ] {
            let add = format!("ALTER TABLE {t} ADD CONSTRAINT k CHECK ({check})");
            if holds {
                ok(&db, &mut s, &add).await;
                ok(&db, &mut s, &format!("ALTER TABLE {t} DROP CONSTRAINT k")).await;
            } else {
                assert_eq!(code_of(&db, &mut s, &add).await, "23514", "{t}: {check}");
            }
        }
        assert_eq!(code_of(&db, &mut s, &format!("ALTER TABLE {t} ADD CHECK (10 / (id - 4) < 100)")).await, "22012", "{t}");
        assert_eq!(read(&db, &mut s, &format!("SELECT count(*), sum(n) FROM {t}")).await, "4|121.74", "{t}");
    }
}

/// A block that keeps its first snapshot still answers for the rows that
/// were committed since: it finds the bad one, and a column added is one of
/// theirs too (`r12_snap_tests` has what the block reads then).
#[tokio::test(flavor = "multi_thread")]
async fn a_kept_snapshot_hides_no_row_from_an_alter() {
    let db = crate::replication::test_support::in_memory_database().await;
    let (mut a, mut b) = (session(&db), session(&db));
    ok(&db, &mut b, "CREATE TABLE ks (id INT, v INT, w INT NOT NULL) USING column_only").await;
    put(&db, &mut b, "ks", &["(1, 10, 1)", "(2, 20, 2)"], Lie::Waiting).await;
    for (row, what, code) in [
        ("(3, NULL, 3)", "ALTER COLUMN v SET NOT NULL", "23502"),
        ("(4, -4, 4)", "ADD CHECK (v >= 0)", "23514"),
        ("(5, 50, 5)", "ADD COLUMN u INT", ""),
    ] {
        ok(&db, &mut a, "BEGIN ISOLATION LEVEL REPEATABLE READ").await;
        ok(&db, &mut a, "SELECT 1").await;
        ok(&db, &mut b, &format!("INSERT INTO ks VALUES {row}")).await;
        let alter = format!("ALTER TABLE ks {what}");
        match code {
            "" => _ = ok(&db, &mut a, &alter).await,
            code => assert_eq!(code_of(&db, &mut a, &alter).await, code, "{what}"),
        }
        ok(&db, &mut a, "ROLLBACK").await;
    }
    // A change that computes nothing by the snapshot is of the rows committed
    // since, too: undone or kept, it loses none.
    for end in ["ROLLBACK", "COMMIT"] {
        ok(&db, &mut a, "BEGIN ISOLATION LEVEL REPEATABLE READ").await;
        ok(&db, &mut a, "SELECT 1").await;
        let id = if end == "COMMIT" { 7 } else { 6 };
        ok(&db, &mut b, &format!("INSERT INTO ks VALUES ({id}, {id}0, {id})")).await;
        ok(&db, &mut a, "ALTER TABLE ks ALTER COLUMN w DROP NOT NULL").await;
        ok(&db, &mut a, end).await;
        let all = "1|10|1;2|20|2;3||3;4|-4|4;5|50|5;6|60|6;7|70|7";
        let all = if end == "COMMIT" { all } else { all.trim_end_matches(";7|70|7") };
        assert_eq!(read(&db, &mut b, "SELECT * FROM ks ORDER BY id").await, all, "{end}");
    }
    ok(&db, &mut b, "INSERT INTO ks VALUES (8, 80, NULL)").await;

    // A NULL that is gone since is still one to the snapshot that had it.
    ok(&db, &mut a, "BEGIN ISOLATION LEVEL REPEATABLE READ").await;
    ok(&db, &mut a, "SELECT 1").await;
    ok(&db, &mut b, "DELETE FROM ks WHERE v IS NULL").await;
    ok(&db, &mut b, "ALTER TABLE ks ALTER COLUMN v SET NOT NULL").await;
    assert_eq!(code_of(&db, &mut a, "SELECT id FROM ks WHERE v IS NULL").await, "40001");
    ok(&db, &mut a, "ROLLBACK").await;
    assert_eq!(read(&db, &mut a, "SELECT count(*), count(v), count(w) FROM ks").await, "7|7|6");
}

/// A JSON column is added like any other: NULL in the rows there are, and
/// back out with a rollback.
#[tokio::test(flavor = "multi_thread")]
async fn a_column_only_table_is_given_a_json_column() {
    crate::replication::test_support::init_globals();
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().to_string_lossy().to_string();
    let mut db = Arc::new(Database::new_named(&root, false, "json_added").await);
    let mut s = session(&db);
    let name = |lie: Lie| format!("aj_{}", format!("{lie:?}").to_lowercase());
    for lie in LIES {
        let t = name(lie);
        ok(&db, &mut s, &format!("CREATE TABLE {t} (id INT, v INT) USING column_only")).await;
        put(&db, &mut s, &t, &ROWS, lie).await;
        ok(&db, &mut s, "BEGIN").await;
        ok(&db, &mut s, &format!("ALTER TABLE {t} ADD COLUMN j JSONB")).await;
        ok(&db, &mut s, &format!("INSERT INTO {t} VALUES (5, 50, '[1]')")).await;
        assert_eq!(read(&db, &mut s, &format!("SELECT count(*), count(j) FROM {t}")).await, "5|1", "{t}");
        ok(&db, &mut s, "ROLLBACK").await;
        assert_eq!(read(&db, &mut s, &format!("SELECT * FROM {t} ORDER BY id")).await, "1|10;2|20;3|30;4|40", "{t}");

        ok(&db, &mut s, &format!("ALTER TABLE {t} ADD COLUMN j JSONB, ADD COLUMN k JSON")).await;
        ok(&db, &mut s, &format!("INSERT INTO {t} VALUES (5, 50, '{{\"b\": 1, \"a\": [1, 2]}}', '{{\"b\":  1}}')")).await;
        if lie != Lie::Waiting {
            declared_partition_statements::analytics::move_waiting(&db, &t).await.map_err(|e| e.1.clone()).unwrap();
        }
        ok(&db, &mut s, &format!("INSERT INTO {t} (id, j) VALUES (6, '[]')")).await;
        ok(&db, &mut s, &format!("ALTER TABLE {t} ADD COLUMN m JSONB DEFAULT '[]'")).await;
    }
    for restarted in [false, true] {
        for lie in LIES {
            let t = name(lie);
            assert_eq!(
                read(&db, &mut s, &format!("SELECT id, v, j, k, m FROM {t} ORDER BY id")).await,
                "1|10|||[];2|20|||[];3|30|||[];4|40|||[];5|50|{\"a\": [1, 2], \"b\": 1}|{\"b\":  1}|[];6||[]||[]",
                "{t}, restarted: {restarted}"
            );
            assert_eq!(read(&db, &mut s, &format!("SELECT id FROM {t} WHERE j->>'b' = '1'")).await, "5", "{t}");
        }
        if restarted {
            return;
        }
        drop(s);
        drop(db);
        crate::core::wal::remove_for(&root);
        db = Arc::new(Database::new_named(&root, false, "json_added").await);
        s = session(&db);
    }
}

/// A partition says its own access method, as in PostgreSQL 18 (its rows,
/// its codes): the parent's rows are the same whatever each is.
#[tokio::test(flavor = "multi_thread")]
async fn a_partition_is_created_with_an_access_method() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE pu (id INT, v INT DEFAULT 4) PARTITION BY RANGE (id)").await;
    let made = "CREATE TABLE pu9 PARTITION OF pu FOR VALUES FROM (90) TO (99)";
    for (tail, code) in [
        ("USING nope", "42704"),
        ("USING", "42601"),
        ("WITH (fillfactor = 50) USING heap", "42601"),
        ("USING heap USING heap", "42601"),
    ] {
        assert_eq!(code_of(&db, &mut s, &format!("{made} {tail}")).await, code, "{tail}");
    }
    for (name, tail) in [
        ("pu_only", "FOR VALUES FROM (0) TO (10) USING column_only"),
        ("pu_columnar", "FOR VALUES FROM (10) TO (20) USING COLUMNAR WITH (fillfactor = 50)"),
        ("pu_heap", "FOR VALUES FROM (20) TO (25) USING heap"),
        ("pu_plain", "FOR VALUES FROM (25) TO (30)"),
        ("pu_rest", "DEFAULT USING \"column_only\""),
    ] {
        ok(&db, &mut s, &format!("CREATE TABLE {name} PARTITION OF pu {tail}")).await;
    }
    // One that is there is not looked at.
    ok(&db, &mut s, "CREATE TABLE IF NOT EXISTS pu_heap PARTITION OF pu FOR VALUES FROM (20) TO (25) USING nope").await;
    assert_eq!(
        read(&db, &mut s, "SELECT relname, amname FROM pg_class c JOIN pg_am a ON a.oid = c.relam WHERE relname LIKE 'pu\\__%' ORDER BY 1").await,
        "pu_columnar|columnar;pu_heap|heap;pu_only|column_only;pu_plain|heap;pu_rest|column_only"
    );
    ok(&db, &mut s, "INSERT INTO pu SELECT g FROM generate_series(1, 30) g").await;
    assert_eq!(read(&db, &mut s, "SELECT count(*), sum(id), sum(v) FROM pu").await, "30|465|120");
    assert_eq!(read(&db, &mut s, "SELECT count(*) FROM pu_only").await, "9");
    assert_eq!(read(&db, &mut s, "SELECT count(*), sum(id) FROM pu_rest").await, "1|30");
}

/// A unique index over an expression or of some rows is refused as an index,
/// before a column for its expression is added.
#[tokio::test(flavor = "multi_thread")]
async fn what_a_unique_index_of_a_column_only_table_cannot_be_is_refused() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE ui (id INT, v TEXT) USING column_only").await;
    ok(&db, &mut s, "INSERT INTO ui VALUES (1, 'a')").await;
    for sql in [
        "CREATE UNIQUE INDEX IF NOT EXISTS ui_a ON ui (id) WHERE id > 1",
        "CREATE UNIQUE INDEX ui_b ON ui (lower(v))",
        "CREATE UNIQUE INDEX ON ui (id, (id + 1))",
    ] {
        let (code, message) = code_and_message(&failed(&db, &mut s, sql).await);
        assert_eq!(code, "0A000", "{sql}");
        assert!(message.contains("unique index") && message.contains("not supported on"), "{sql}: {message}");
        assert_eq!(read(&db, &mut s, "SELECT * FROM ui").await, "1|a", "{sql}");
        assert_eq!(read(&db, &mut s, "SELECT count(*) FROM pg_attribute WHERE attrelid = 'ui'::regclass AND attnum > 0").await, "2", "{sql}");
    }
    ok(&db, &mut s, "CREATE UNIQUE INDEX ui_a ON ui (id)").await;
    assert_eq!(code_of(&db, &mut s, "INSERT INTO ui VALUES (1, 'z')").await, "23505");
    // The same on a row table; the index goes with it.
    ok(&db, &mut s, "ALTER TABLE ui SET ACCESS METHOD heap").await;
    ok(&db, &mut s, "CREATE UNIQUE INDEX ui_b ON ui (lower(v))").await;
    assert_eq!(code_of(&db, &mut s, "INSERT INTO ui VALUES (2, 'A')").await, "23505");
}
