//! What an `INSERT … SELECT`, a `CREATE TABLE … AS` and a set-returning
//! function store by `rql::insert_lane` is what their statements stored:
//! everything here runs with the lane off and on and must answer the same.
//! While a [`SmallPieces`] lives a piece is of three rows, and the lane has
//! all but the first.

use std::sync::atomic::Ordering;

use tokio::io::AsyncReadExt;

use super::owner_tests::{Session, ok, session};
use super::*;
use crate::core::rql::insert_lane::{Lane, WRITTEN, set_enabled};
use crate::core::rql::row_pieces::SmallPieces;

/// The switch is process-wide: one test flips it at a time.
static SWITCH: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Turns the lane on again, however a test ends.
struct OnAgain;
impl Drop for OnAgain {
    fn drop(&mut self) {
        set_enabled(true);
    }
}

/// A statement over pgwire: its rows as text and its tag, or its error.
async fn pg(db: &Arc<Database>, s: &mut Session, sql: &str) -> Result<(Vec<String>, String), String> {
    Box::pin(execute_recorded(db, &mut s.state, &mut s.server, sql, &[], false, None))
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    let mut out = Vec::new();
    loop {
        let kind = s.client.read_u8().await.unwrap();
        let len = s.client.read_i32().await.unwrap() as usize;
        let mut body = vec![0u8; len - 4];
        s.client.read_exact(&mut body).await.unwrap();
        match kind {
            b'D' => {
                let n = i16::from_be_bytes([body[0], body[1]]) as usize;
                let mut at = 2;
                let mut row = Vec::with_capacity(n);
                for _ in 0..n {
                    let l = i32::from_be_bytes(body[at..at + 4].try_into().unwrap());
                    at += 4;
                    if l < 0 {
                        row.push("NULL".to_string());
                    } else {
                        row.push(format!("[{}]", String::from_utf8_lossy(&body[at..at + l as usize])));
                        at += l as usize;
                    }
                }
                out.push(row.join("|"));
            }
            b'C' => return Ok((out, String::from_utf8_lossy(&body).trim_end_matches('\0').to_string())),
            b'E' => return Err(String::from_utf8_lossy(&body).into_owned()),
            _ => {}
        }
    }
}

/// A column's name and type, and values a row cycles through.
const COLUMNS: &[(&str, &str, &[&str])] = &[
    ("i", "INTEGER", &["7", "-2147483648", "2147483647", "NULL", "0"]),
    ("b", "BIGINT", &["-9223372036854775808", "9223372036854775807", "NULL", "42"]),
    ("sm", "SMALLINT", &["-32768", "32767", "NULL"]),
    ("r", "REAL", &["0.1", "'-0'", "'NaN'", "'Infinity'", "NULL", "3.4028235e38"]),
    ("f", "DOUBLE PRECISION", &["0.1", "'-0'", "'-Infinity'", "1e-300", "NULL", "1e+20"]),
    ("n", "NUMERIC(10,2)", &["1.5", "-99999999.99", "0", "NULL", "12.345"]),
    ("nu", "NUMERIC", &["1.50", "0.000001", "-123456789012345.678", "NULL", "10", "1e60"]),
    ("s", "TEXT", &["'plain'", "''", "'it''s'", "'a,b (c)'", "'-- not a comment'", "'back\\slash'", "'ünïcødé ✓'", "E'line\\nnext'", "NULL", "'NULL'", "'DEFAULT'", "'42'", "'10.0.0.1'"]),
    ("v", "VARCHAR(5)", &["'abc'", "''", "NULL", "'xy  '"]),
    ("ch", "CHAR(3)", &["'ab'", "'xyz'", "NULL"]),
    ("fl", "BOOLEAN", &["true", "false", "NULL"]),
    ("d", "DATE", &["'2024-02-29'", "'1970-01-01'", "NULL", "'0001-01-01'", "'infinity'", "'0044-03-15 BC'", "'10000-01-01'"]),
    ("ts", "TIMESTAMP", &["'2024-02-29 12:34:56.789'", "'1970-01-01 00:00:00'", "NULL", "'-infinity'", "'0044-03-15 12:00 BC'"]),
    ("tz", "TIMESTAMPTZ", &["'2024-06-01 08:00:00+02'", "NULL", "'1999-12-31 23:59:59+00'", "'infinity'"]),
    ("tm", "TIME", &["'12:34:56'", "'00:00:00'", "NULL"]),
    ("iv", "INTERVAL", &["'1 day 02:03:04'", "'-3 months'", "NULL"]),
    ("u", "UUID", &["'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'", "NULL"]),
    ("ip", "INET", &["'10.0.0.1'", "'10.0.0.0/8'", "NULL", "'::1'"]),
    ("byt", "BYTEA", &["'\\x00ff10'", "'\\x'", "NULL"]),
    ("j", "JSONB", &["'{\"a\": 1, \"b\": [1, 2]}'", "'[]'", "NULL", "'\"x\"'"]),
    ("js", "JSON", &["'{\"a\":  1}'", "NULL", "'[1 ]'"]),
    ("ar", "INTEGER[]", &["ARRAY[1, 2, 3]", "'{}'", "NULL"]),
];

const ROWS: usize = 40;

/// The table `src`, of every column of [`COLUMNS`].
async fn source(db: &Arc<Database>, s: &mut Session) -> String {
    let names: Vec<&str> = COLUMNS.iter().map(|(name, _, _)| *name).collect();
    let names = names.join(", ");
    let definitions: Vec<String> = COLUMNS.iter().map(|(name, ty, _)| format!("{name} {ty}")).collect();
    ok(db, s, &format!("CREATE TABLE src (id INTEGER NOT NULL, {})", definitions.join(", "))).await;
    for row in 0..ROWS {
        let values: Vec<&str> = COLUMNS.iter().enumerate().map(|(c, (_, _, vs))| vs[(row + c) % vs.len()]).collect();
        ok(db, s, &format!("INSERT INTO src (id, {names}) VALUES ({row}, {})", values.join(", "))).await;
    }
    names
}

/// Runs `statements` twice, with the lane off and on, each time in tables
/// made by them, and compares what each answers. Gives how many rows the lane
/// had, at least when nothing else writes by it.
async fn alike(db: &Arc<Database>, s: &mut Session, statements: &[String]) -> u64 {
    set_enabled(false);
    let mut off = Vec::new();
    for sql in statements {
        off.push(pg(db, s, sql).await);
    }
    set_enabled(true);
    let before = WRITTEN.load(Ordering::Relaxed);
    for (sql, off) in statements.iter().zip(off) {
        let on = pg(db, s, sql).await;
        assert_eq!(on, off, "{sql}: the lane changed the answer");
    }
    WRITTEN.load(Ordering::Relaxed) - before
}

fn owned(statements: &[&str]) -> Vec<String> {
    statements.iter().map(|s| s.to_string()).collect()
}

/// Every type into its own, into text, and into the types beside it, in UTC
/// and in a zone that is not.
#[tokio::test(flavor = "multi_thread")]
async fn values_of_every_type_are_stored_alike() {
    let _g = SWITCH.lock().await;
    let _on = OnAgain;
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    let names = source(&db, &mut s).await;
    let definitions: Vec<String> = COLUMNS.iter().map(|(name, ty, _)| format!("{name} {ty}")).collect();
    let _small = SmallPieces::new();
    for zone in ["UTC", "America/New_York"] {
        ok(&db, &mut s, &format!("SET TIME ZONE '{zone}'")).await;
        // One column is refused in one piece: each of the types on its own.
        let mut statements = Vec::new();
        for (name, ty, _) in COLUMNS {
            statements.push("DROP TABLE IF EXISTS t".to_string());
            statements.push(format!("CREATE TABLE t (id BIGINT, x {ty}, y TEXT)"));
            statements.push(format!("INSERT INTO t SELECT id, {name}, {name} FROM src ORDER BY id"));
            statements.push("SELECT id, x, y FROM t ORDER BY id".to_string());
            statements.push(format!("SELECT count(*) FROM t JOIN src ON src.id = t.id WHERE t.x::text IS NOT DISTINCT FROM src.{name}::text"));
            statements.push("DROP TABLE IF EXISTS c".to_string());
            statements.push(format!("CREATE TABLE c AS SELECT id, {name} FROM src"));
            statements.push(format!("SELECT id, {name} FROM c ORDER BY id"));
        }
        let taken = alike(&db, &mut s, &statements).await;
        assert!(taken >= (COLUMNS.len() * (ROWS - 3)) as u64, "{zone}: {taken}");
        // All at once, in another order.
        let statements = vec![
            "DROP TABLE IF EXISTS t".to_string(),
            format!("CREATE TABLE t (id INTEGER, {})", definitions.join(", ")),
            format!("INSERT INTO t ({names}, id) SELECT {names}, id FROM src ORDER BY id"),
            format!("SELECT id, {names} FROM t ORDER BY id"),
        ];
        let taken = alike(&db, &mut s, &statements).await;
        assert!(taken >= (ROWS - 3) as u64, "{zone}: {taken}");
        // Into another type: stored, rounded or refused as the statement does.
        let mut statements = Vec::new();
        for (from, to) in [
            ("sm", "INTEGER"), ("i", "BIGINT"), ("i", "SMALLINT"), ("b", "INTEGER"), ("i % 100", "SMALLINT"), ("b", "NUMERIC"),
            ("i % 1000", "NUMERIC(6,2)"), ("i", "NUMERIC(6,2)"), ("sm", "DOUBLE PRECISION"), ("n", "NUMERIC(12,4)"), ("n", "NUMERIC(10,1)"),
            ("n", "NUMERIC(4,2)"), ("n", "NUMERIC"), ("nu", "NUMERIC(30,3)"), ("n", "INTEGER"), ("n", "DOUBLE PRECISION"), ("r", "DOUBLE PRECISION"),
            ("f", "REAL"), ("s", "VARCHAR(4)"), ("s", "VARCHAR(40)"), ("v", "CHAR(5)"), ("ch", "VARCHAR(2)"), ("ch", "TEXT"), ("d", "TIMESTAMP"),
            ("d", "TIMESTAMPTZ"), ("ts", "TIMESTAMPTZ"), ("tz", "TIMESTAMP"), ("tz", "DATE"), ("ts", "TIMESTAMP(0)"), ("j", "JSON"), ("js", "JSONB"),
            ("s", "INTEGER"), ("fl", "INTEGER"), ("i", "BOOLEAN"),
        ] {
            statements.push("DROP TABLE IF EXISTS t".to_string());
            statements.push(format!("CREATE TABLE t (id INTEGER, x {to})"));
            statements.push(format!("INSERT INTO t SELECT id, {from} FROM src ORDER BY id"));
            statements.push("SELECT id, x FROM t ORDER BY id".to_string());
        }
        alike(&db, &mut s, &statements).await;
    }
}

/// What a table declares holds for the rows the lane has: its defaults and
/// numbers are given in turn, and a row it refuses ends the statement with
/// the statement's own error and none of its rows.
#[tokio::test(flavor = "multi_thread")]
async fn what_a_table_declares_holds_for_every_row() {
    let _g = SWITCH.lock().await;
    let _on = OnAgain;
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    source(&db, &mut s).await;
    for sql in [
        "CREATE TYPE mood AS ENUM ('low', 'fine', 'high')",
        "CREATE DOMAIN small AS INTEGER CHECK (VALUE < 30)",
        "CREATE TABLE parent (id INTEGER PRIMARY KEY)",
        "INSERT INTO parent SELECT g FROM generate_series(0, 20) g",
        "CREATE FUNCTION count_up() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.b := NEW.b + 1; RETURN NEW; END $$",
    ] {
        ok(&db, &mut s, sql).await;
    }
    let _small = SmallPieces::new();
    // The definition of `t`, and what is written into it.
    let shapes: &[(&str, &[&str])] = &[
        ("id SERIAL, a INTEGER, b TEXT DEFAULT 'none', c INTEGER DEFAULT 1 + 2", &["(a) SELECT id FROM src ORDER BY id"]),
        ("id INTEGER GENERATED ALWAYS AS IDENTITY, a INTEGER", &[
            "(a) SELECT id FROM src ORDER BY id",
            "(id, a) SELECT id, id FROM src",
            "(id, a) OVERRIDING SYSTEM VALUE SELECT id + 100, id FROM src",
            "(id, a) OVERRIDING USER VALUE SELECT id + 100, id FROM src ORDER BY id",
        ]),
        ("a INTEGER NOT NULL, b TEXT", &["SELECT id, s FROM src", "SELECT nullif(id, 20), s FROM src ORDER BY id"]),
        ("a INTEGER CHECK (a <> 25), b TEXT", &["SELECT id, s FROM src WHERE id < 25", "SELECT id, s FROM src ORDER BY id"]),
        ("a INTEGER PRIMARY KEY, b TEXT", &[
            "SELECT id, s FROM src",
            "SELECT id + 100, s FROM src",
            "SELECT 200 + id % 30, s FROM src ORDER BY id",
            "SELECT id + 20, s FROM src ORDER BY id",
            "SELECT a + 1000, b FROM t",
        ]),
        // (Rows alike in a key that may be so: their numbers have no gap.)
        ("id SERIAL, a INTEGER UNIQUE DEFERRABLE", &["(a) SELECT id FROM src ORDER BY id", "(a) SELECT nullif(id, id) FROM src"]),
        ("a INTEGER, b INTEGER, UNIQUE NULLS NOT DISTINCT (a, b)", &["SELECT id, nullif(id, 7) FROM src", "SELECT nullif(id % 30, 5), NULL FROM src ORDER BY id"]),
        ("a INTEGER UNIQUE DEFERRABLE INITIALLY DEFERRED", &["SELECT id FROM src", "SELECT id % 30 FROM src ORDER BY id"]),
        ("a small, b mood", &["SELECT id % 30, 'fine'::mood FROM src", "SELECT id, 'low'::mood FROM src ORDER BY id"]),
        ("a INTEGER REFERENCES parent (id)", &["SELECT id % 20 FROM src", "SELECT id FROM src ORDER BY id"]),
        ("a INTEGER, b INTEGER GENERATED ALWAYS AS (a * 2) STORED", &["(a) SELECT id FROM src"]),
        ("a INTEGER, r int4range, EXCLUDE USING gist (r WITH &&)", &["SELECT id, int4range(id, id + 1) FROM src", "SELECT id, int4range(id % 30, id % 30 + 1) FROM src ORDER BY id"]),
        ("a INTEGER, b TEXT", &[
            "(b) SELECT s FROM src",
            "SELECT id FROM src",
            "SELECT id, s FROM src ORDER BY id RETURNING a, b",
            "SELECT a, b FROM t",
        ]),
        ("a INTEGER PRIMARY KEY, b INTEGER DEFAULT 0", &[
            "(a) SELECT id FROM src WHERE id < 20",
            "(a) SELECT id FROM src ON CONFLICT DO NOTHING",
            "(a) SELECT id FROM src ON CONFLICT (a) DO UPDATE SET b = t.b + 1",
        ]),
    ];
    for (definition, inserts) in shapes {
        let mut statements = owned(&["DROP TABLE IF EXISTS t", &format!("CREATE TABLE t ({definition})")]);
        for insert in *inserts {
            statements.push(format!("INSERT INTO t {insert}"));
            statements.push("SELECT * FROM t ORDER BY 1".to_string());
        }
        alike(&db, &mut s, &statements).await;
    }
    // A trigger's rows, and a partition written by its own name.
    let statements = owned(&[
        "DROP TABLE IF EXISTS t",
        "CREATE TABLE t (a INTEGER, b INTEGER)",
        "CREATE TRIGGER up BEFORE INSERT ON t FOR EACH ROW EXECUTE FUNCTION count_up()",
        "INSERT INTO t SELECT id, id FROM src",
        "SELECT * FROM t ORDER BY a",
        "DROP TABLE IF EXISTS p",
        "CREATE TABLE p (a INTEGER, b TEXT) PARTITION BY RANGE (a)",
        "CREATE TABLE p_low PARTITION OF p FOR VALUES FROM (0) TO (30)",
        "INSERT INTO p_low SELECT id, s FROM src WHERE id < 30",
        "INSERT INTO p_low SELECT id, s FROM src ORDER BY id",
        "INSERT INTO p SELECT id, s FROM src WHERE id < 30",
        "SELECT * FROM p ORDER BY a, b",
        // Rows a partial key does not hold may be alike: their numbers have
        // no gap.
        "DROP TABLE IF EXISTS t",
        "CREATE TABLE t (id SERIAL, a INTEGER, gone BOOLEAN)",
        "CREATE UNIQUE INDEX ON t (a) WHERE NOT gone",
        "INSERT INTO t (a, gone) SELECT 1, true FROM src",
        "INSERT INTO t (a, gone) SELECT id, false FROM src ORDER BY id",
        "INSERT INTO t (a, gone) SELECT id % 30, false FROM src ORDER BY id",
        "SELECT * FROM t ORDER BY id",
    ]);
    alike(&db, &mut s, &statements).await;
}

/// The rows of a `VALUES` stored together (`executor::insert_together`) are
/// what each tuple stored by itself, in the tables and statements the lane
/// leaves alone; and as many go that way as each statement here says.
#[tokio::test(flavor = "multi_thread")]
async fn the_rows_of_a_values_are_stored_together_alike() {
    let _g = SWITCH.lock().await;
    let _on = OnAgain;
    // (On disk: a database in memory has no partitions.)
    let db = super::feature_round_tests::db_for("PARTITION BY HASH").await;
    let mut s = session(&db);
    source(&db, &mut s).await;
    for sql in [
        "CREATE TABLE parent (id INTEGER PRIMARY KEY)",
        "INSERT INTO parent SELECT g FROM generate_series(0, 20) g",
        "CREATE TABLE pair (x INTEGER, y INTEGER, PRIMARY KEY (x, y))",
        "INSERT INTO pair SELECT g, g + 1 FROM generate_series(0, 39) g",
    ] {
        ok(&db, &mut s, sql).await;
    }
    const ALL: u64 = ROWS as u64;
    // The table `t`, what is written into it, and how many rows go together.
    let shapes: &[(&str, &[(&str, u64)])] = &[
        ("(a INTEGER REFERENCES parent (id))", &[
            ("SELECT id % 20 FROM src ORDER BY id", ALL),
            ("SELECT nullif(id % 20, 7) FROM src ORDER BY id", ALL),
            ("SELECT id FROM src ORDER BY id", 0),
            ("VALUES (1), (2), (3), (4), (5), (6), (7), (8), (NULL)", 9),
            ("VALUES (1), (2), (3)", 0),
        ]),
        ("(id SERIAL, a INTEGER DEFAULT 5 REFERENCES parent (id), b TEXT)", &[
            ("(b) SELECT s FROM src ORDER BY id", ALL),
            ("(a) SELECT id FROM src ORDER BY id", 0),
            ("(b) SELECT s FROM src ORDER BY id", ALL),
        ]),
        ("(a INTEGER, b INTEGER, FOREIGN KEY (a, b) REFERENCES pair (x, y))", &[
            ("SELECT id, id + 1 FROM src ORDER BY id", ALL),
            ("SELECT id, id + id / 30 + 1 FROM src ORDER BY id", 0),
        ]),
        ("(a INTEGER PRIMARY KEY, b INTEGER REFERENCES t (a))", &[
            ("SELECT id, id FROM src ORDER BY id", ALL),
            ("SELECT id + 100, 139 - id FROM src ORDER BY id", ALL),
            ("SELECT id + 200, id + 201 FROM src ORDER BY id", ALL),
        ]),
        ("(a INTEGER REFERENCES parent (id) DEFERRABLE INITIALLY DEFERRED)", &[
            // (Only a block's COMMIT is waited for: below.)
            ("SELECT id % 20 FROM src ORDER BY id", ALL),
            ("SELECT id FROM src ORDER BY id", 0),
        ]),
        ("(a INTEGER, b INTEGER GENERATED ALWAYS AS (a * 2) STORED, c TEXT, d TEXT GENERATED ALWAYS AS (upper(c)) STORED)", &[
            ("(a, c) SELECT id, s FROM src ORDER BY id", ALL),
            ("(c) SELECT s FROM src ORDER BY id", ALL),
            ("(a, b) SELECT id, id FROM src ORDER BY id", 0),
        ]),
        ("(id SERIAL PRIMARY KEY, a INTEGER, b INTEGER GENERATED ALWAYS AS (100 / (a - 20)) STORED)", &[
            ("(a) SELECT id FROM src WHERE id > 20 ORDER BY id", 19),
        ]),
        ("(a INTEGER PRIMARY KEY, b TEXT)", &[
            ("SELECT id, s FROM src ORDER BY id RETURNING a, b, a * 2 AS c", ALL),
            ("SELECT id + 100, s FROM src ORDER BY id RETURNING *", ALL),
            // (Answered before the rows are stored: see below.)
            ("SELECT id + 200, s FROM src ORDER BY id RETURNING (SELECT count(*) FROM t)", ALL),
            ("SELECT id + 300, s FROM src ORDER BY id RETURNING random() < 2", 0),
            // (Ended by the list, once the rows were there: none is counted.)
            ("SELECT id + 400, s FROM src ORDER BY id RETURNING 1 / (a - 420)", 0),
            ("SELECT id + 500, s FROM src ORDER BY id RETURNING nowhere", 0),
            ("SELECT id + 20, s FROM src ORDER BY id RETURNING a", 0),
        ]),
        ("(a INTEGER PRIMARY KEY, b TEXT, id SERIAL)", &[
            ("(a, b) SELECT id, s FROM src ORDER BY id ON CONFLICT DO NOTHING", ALL),
            ("(a, b) SELECT id + 20, s FROM src ORDER BY id ON CONFLICT DO NOTHING", 0),
            ("(a, b) SELECT id + 40, s FROM src ORDER BY id ON CONFLICT (a) DO NOTHING RETURNING a, id", 0),
            ("(a, b) SELECT id + 100, s FROM src ORDER BY id ON CONFLICT (a) DO NOTHING RETURNING a, id", ALL),
            ("(a, b) SELECT 200 + id % 30, s FROM src ORDER BY id ON CONFLICT DO NOTHING", 0),
            ("(a, b) SELECT id + 300, s FROM src ORDER BY id ON CONFLICT (a) DO UPDATE SET b = 'x'", 0),
            ("(a, b) SELECT id + 400, s FROM src ORDER BY id", ALL),
        ]),
        // The numbers drawn for rows then written alone are theirs.
        ("(id SERIAL, a INTEGER CHECK (a <> 25), b INTEGER UNIQUE DEFERRABLE)", &[
            ("(a) SELECT id FROM src ORDER BY id", 0),
            ("(a) SELECT id FROM src WHERE id < 20 ORDER BY id", 20),
            ("(b) SELECT id FROM src ORDER BY id", ALL),
            ("(b) SELECT 100 + id % 30 FROM src ORDER BY id", 0),
        ]),
        ("(a INTEGER PRIMARY KEY, b TEXT) PARTITION BY HASH (a) PARTITIONS 4", &[
            ("SELECT id, s FROM src ORDER BY id", ALL),
            ("SELECT id + 100, s FROM src ORDER BY id RETURNING a", 0),
            ("SELECT nullif(id, 30) + 200, s FROM src ORDER BY id", 0),
        ]),
        ("(a INTEGER PRIMARY KEY, b INTEGER REFERENCES t (a)) PARTITION BY HASH (a) PARTITIONS 4", &[
            ("SELECT id, id FROM src ORDER BY id", 0),
            ("SELECT id + 100, id + 101 FROM src ORDER BY id", 0),
        ]),
        ("(id SERIAL, a INTEGER NOT NULL, b INTEGER REFERENCES parent (id), c INTEGER GENERATED ALWAYS AS (a + 1) STORED) PARTITION BY HASH (a) PARTITIONS 4", &[
            ("(a, b) SELECT id, id % 20 FROM src ORDER BY id", ALL),
            ("(a, b) SELECT id, id FROM src ORDER BY id", 0),
        ]),
    ];
    let took = || crate::core::rql::insert_lane::TOGETHER.lock().unwrap().get(&db.id).copied().unwrap_or(0);
    for (definition, inserts) in shapes {
        let columns = "SELECT * FROM t ORDER BY 1, 2";
        // (A table of one column has no second.)
        let columns = if definition.contains(", ") { columns } else { "SELECT * FROM t ORDER BY 1" };
        let mut statements = owned(&["DROP TABLE IF EXISTS t", &format!("CREATE TABLE t {definition}")]);
        for (insert, _) in *inserts {
            statements.push(format!("INSERT INTO t {insert}"));
            statements.push(columns.to_string());
        }
        // Answered alike, and then once more to count each.
        alike(&db, &mut s, &statements).await;
        for sql in &statements[..2] {
            pg(&db, &mut s, sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
        }
        for (insert, taken) in *inserts {
            let before = took();
            let _ = pg(&db, &mut s, &format!("INSERT INTO t {insert}")).await;
            assert_eq!(took() - before, *taken, "{definition}: {insert}");
        }
    }

    // A query of the list reads the table as the statement found it.
    for sql in ["DROP TABLE IF EXISTS t", "CREATE TABLE t (a INTEGER PRIMARY KEY, b TEXT)", "INSERT INTO t VALUES (1000, 'there')"] {
        pg(&db, &mut s, sql).await.unwrap();
    }
    // (The rows of `src` are numbered from 0.)
    for (insert, found) in [
        ("SELECT id, s FROM src ORDER BY id RETURNING (SELECT count(*) FROM t)", 1),
        ("VALUES (2001, 'a'), (2002, 'b') RETURNING (SELECT count(*) FROM t WHERE a > 0)", ALL),
    ] {
        let (rows, _) = pg(&db, &mut s, &format!("INSERT INTO t {insert}")).await.unwrap();
        assert!(!rows.is_empty() && rows.iter().all(|row| *row == format!("[{found}]")), "{insert}: {rows:?}");
    }

    // A key that waits for COMMIT, met there and not.
    let statements = owned(&[
        "DROP TABLE IF EXISTS t",
        "CREATE TABLE t (a INTEGER REFERENCES parent (id) DEFERRABLE INITIALLY DEFERRED)",
        "BEGIN",
        "INSERT INTO t SELECT id + 100 FROM src",
        "UPDATE t SET a = a % 20",
        "COMMIT",
        "SELECT a FROM t ORDER BY a",
        "BEGIN",
        "INSERT INTO t SELECT id FROM src ORDER BY id",
        "COMMIT",
        "SELECT a FROM t ORDER BY a",
    ]);
    let before = took();
    alike(&db, &mut s, &statements).await;
    assert_eq!(took() - before, 2 * ALL);

    // Rows that clash in a part of a hash partitioned table only.
    let statements = owned(&[
        "DROP TABLE IF EXISTS t",
        "CREATE TABLE t (a INTEGER PRIMARY KEY, b TEXT, id SERIAL) PARTITION BY HASH (a) PARTITIONS 4",
        "INSERT INTO t VALUES (7, 'there', 1000)",
        "INSERT INTO t (a, b) SELECT id, s FROM src ORDER BY id ON CONFLICT DO NOTHING",
        "SELECT * FROM t ORDER BY a",
        "INSERT INTO t (a, b) SELECT id + 39, s FROM src ORDER BY id",
        "SELECT a, b FROM t ORDER BY a",
        "BEGIN",
        "INSERT INTO t (a, b) SELECT id + 100, s FROM src",
        "SAVEPOINT one",
        "INSERT INTO t (a, b) SELECT id + 200, s FROM src",
        "SELECT count(*) FROM t",
        "ROLLBACK TO one",
        "SELECT count(*) FROM t",
        "COMMIT",
        "SELECT a, b FROM t ORDER BY a",
        // More than are taken at once, and a refusal in a later piece.
        "INSERT INTO t (a, b) SELECT g, g::text FROM generate_series(1000, 5000) g",
        "SELECT count(*), sum(a), count(DISTINCT id) FROM t",
        "INSERT INTO t (a, b) SELECT g, g::text FROM generate_series(8500, 4500, -1) g",
        "SELECT count(*), sum(a), max(a) FROM t",
    ]);
    let before = took();
    alike(&db, &mut s, &statements).await;
    assert!(took() - before >= 2 * ALL + 4001, "{}", took() - before);

    // The parts of a range partitioned table, written by its name.
    let statements = owned(&[
        "DROP TABLE IF EXISTS p",
        "CREATE TABLE p (a INTEGER, b TEXT) PARTITION BY RANGE (a)",
        "CREATE TABLE p_low PARTITION OF p FOR VALUES FROM (0) TO (20)",
        "CREATE TABLE p_high PARTITION OF p FOR VALUES FROM (20) TO (39)",
        "INSERT INTO p SELECT id, s FROM src WHERE id < 39 ORDER BY id",
        "INSERT INTO p SELECT id, s FROM src ORDER BY id",
        "SELECT * FROM p ORDER BY a, b",
        "SELECT * FROM p_low ORDER BY a, b",
    ]);
    let before = took();
    alike(&db, &mut s, &statements).await;
    assert!(took() - before >= 39, "{}", took() - before);
}

/// The rows are the block's: a savepoint and a rollback take them back, and
/// an index answers for those that stay.
#[tokio::test(flavor = "multi_thread")]
async fn a_rollback_takes_the_rows_back() {
    let _g = SWITCH.lock().await;
    let _on = OnAgain;
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    source(&db, &mut s).await;
    let _small = SmallPieces::new();
    let statements = owned(&[
        "DROP TABLE IF EXISTS t",
        "CREATE TABLE t (a INTEGER PRIMARY KEY, b TEXT)",
        "CREATE INDEX ON t (b)",
        "BEGIN",
        "INSERT INTO t SELECT id, s FROM src WHERE id < 20",
        "SAVEPOINT one",
        "INSERT INTO t SELECT id + 100, s FROM src",
        "SELECT count(*) FROM t",
        "ROLLBACK TO one",
        "INSERT INTO t SELECT id + 10, s FROM src ORDER BY id",
        "ROLLBACK TO one",
        "INSERT INTO t SELECT id + 100, s FROM src WHERE id < 10",
        "COMMIT",
        "SELECT * FROM t ORDER BY a",
        "SELECT a FROM t WHERE b = 'plain' ORDER BY a",
        "SELECT a, b FROM t WHERE a = 105",
        "BEGIN",
        "INSERT INTO t SELECT id + 200, s FROM src",
        "ROLLBACK",
        "SELECT count(*), max(a) FROM t",
        "INSERT INTO t SELECT id + 200, s FROM src",
        "SELECT count(*), max(a) FROM t",
    ]);
    let taken = alike(&db, &mut s, &statements).await;
    assert!(taken >= 2 * (ROWS - 3) as u64, "{taken}");
}

/// A function's rows (512 to a piece) are all there and in their order.
#[tokio::test(flavor = "multi_thread")]
async fn a_functions_rows_are_all_there() {
    let _g = SWITCH.lock().await;
    let _on = OnAgain;
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    let statements = owned(&[
        "SELECT count(*), sum(g), min(g), max(g) FROM generate_series(1, 3000) g",
        "SELECT g FROM generate_series(-700, 700) g",
        "SELECT g FROM generate_series(1, 2000, 0.5) g OFFSET 3900",
        "SELECT g, n FROM generate_series(timestamp '2024-01-01', '2024-03-01', '1 hour') WITH ORDINALITY x(g, n)",
        "SELECT count(*), max(length(w)) FROM regexp_split_to_table(repeat('it''s, ', 900), ' ') w",
        "DROP TABLE IF EXISTS t",
        "CREATE TABLE t (id SERIAL, g BIGINT)",
        "INSERT INTO t (g) SELECT g * 2 FROM generate_series(1, 3000) g",
        "SELECT count(*), sum(g), max(id), count(DISTINCT id) FROM t",
    ]);
    let taken = alike(&db, &mut s, &statements).await;
    assert!(taken >= 2 * (3000 - 1000), "{taken}");
}

/// The tables whose rows a statement does more to are left to it.
#[tokio::test(flavor = "multi_thread")]
async fn a_table_that_asks_for_more_is_left_to_the_statement() {
    let _g = SWITCH.lock().await;
    let _on = OnAgain;
    set_enabled(true);
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE parent (id INTEGER PRIMARY KEY)",
        "CREATE TABLE plain (a INTEGER, b TEXT DEFAULT 'x', id SERIAL)",
        "CREATE TABLE keyed (a INTEGER PRIMARY KEY CHECK (a > 0), b TEXT UNIQUE)",
        "CREATE TABLE later (a INTEGER UNIQUE DEFERRABLE)",
        "CREATE TABLE counted (id SERIAL, a INTEGER UNIQUE DEFERRABLE)",
        "CREATE TABLE child (a INTEGER REFERENCES parent (id))",
        "CREATE TABLE made (a INTEGER, b INTEGER GENERATED ALWAYS AS (a * 2) STORED)",
        "CREATE TABLE apart (a INTEGER, r int4range, EXCLUDE USING gist (r WITH &&))",
        "CREATE TABLE groups (a INTEGER) USING column_only",
        "CREATE TABLE parted (a INTEGER) PARTITION BY RANGE (a)",
        "CREATE TABLE ruled (a INTEGER)",
        "ALTER TABLE ruled ENABLE ROW LEVEL SECURITY",
        "CREATE TABLE fired (a INTEGER)",
        "CREATE FUNCTION pass_on() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$",
        "CREATE TRIGGER up BEFORE INSERT ON fired FOR EACH ROW EXECUTE FUNCTION pass_on()",
    ] {
        ok(&db, &mut s, sql).await;
    }
    let tx = db.transactions.begin();
    for (head, width, taken) in [
        ("INSERT INTO plain (a)", 1, true),
        ("INSERT INTO plain (b, a) ", 2, true),
        ("INSERT INTO keyed", 2, true),
        ("INSERT INTO keyed (a, b) OVERRIDING SYSTEM VALUE", 2, true),
        ("INSERT INTO keyed (a, b) OVERRIDING USER VALUE", 2, false),
        ("INSERT INTO keyed (a, a)", 2, false),
        ("INSERT INTO keyed (a, nowhere)", 2, false),
        ("INSERT INTO nowhere (a)", 1, false),
        ("INSERT INTO later (a)", 1, true),
        ("INSERT INTO counted (a)", 1, false),
        ("INSERT INTO child (a)", 1, false),
        ("INSERT INTO made (a)", 1, false),
        ("INSERT INTO apart (a, r)", 2, false),
        ("INSERT INTO groups (a)", 1, false),
        ("INSERT INTO parted (a)", 1, false),
        ("INSERT INTO ruled (a)", 1, false),
        ("INSERT INTO fired (a)", 1, false),
    ] {
        assert_eq!(Lane::open(&db, head, width, tx).await.is_some(), taken, "{head}");
    }
    set_enabled(false);
    assert!(Lane::open(&db, "INSERT INTO plain (a)", 1, tx).await.is_none());
    db.abort_transaction(tx);
}
