//! `ALTER TABLE` of a column-only table: one that fails leaves the table as
//! it was, and one that commits is never read under the old layout.

use super::correlated_subquery_tests::pg_rows;
use super::owner_tests::{Session, ok, send, session};
use super::*;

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
    ok(&db, &mut s, "CREATE TABLE ref_of (id INT PRIMARY KEY)").await;
    for (n, what) in [
        "ADD COLUMN u BIGINT CHECK (u > 0)",
        "ADD COLUMN u BIGINT UNIQUE",
        "ADD COLUMN u INT REFERENCES ref_of (id)",
        "ADD COLUMN a INT, ADD COLUMN u INT CHECK (false)",
    ]
    .into_iter()
    .enumerate()
    {
        for lie in LIES {
            let t = format!("z{n}_{}", format!("{lie:?}").to_lowercase());
            ok(&db, &mut s, &format!("CREATE TABLE {t} (id INT, v INT) USING column_only")).await;
            put(&db, &mut s, &t, &ROWS, lie).await;
            let e = failed(&db, &mut s, &format!("ALTER TABLE {t} {what}")).await;
            assert!(e.contains("C0A000"), "{t}: {what}: {e}");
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
        failed(&db, &mut s, &format!("ALTER TABLE {t} ADD COLUMN u TEXT CHECK (u <> '')")).await;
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
    for sql in ["UPDATE dz SET v = 0", "UPDATE oc SET v = 0 WHERE v = 5", "ALTER TABLE dz ADD COLUMN u INT CHECK (u > 0)"] {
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
