//! A statement's own relations (`WITH`, a derived table, a correlated
//! subquery's results) filled a row at a time (`executor::fill_row_directly`)
//! hold what the `INSERT` statements they replace held: every statement here
//! runs with direct fills off and on and must answer the same bytes.

use tokio::io::AsyncReadExt;

use super::owner_tests::{Session, session};
use super::*;
use crate::core::rql::executor;

/// The switch is process-wide: one test flips it at a time.
static SWITCH: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// A statement over pgwire: its rows as text, or its error.
async fn pg(db: &Arc<Database>, s: &mut Session, sql: &str) -> Result<Vec<Vec<Option<String>>>, String> {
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
                        row.push(None);
                    } else {
                        row.push(Some(String::from_utf8_lossy(&body[at..at + l as usize]).into_owned()));
                        at += l as usize;
                    }
                }
                out.push(row);
            }
            b'C' => return Ok(out),
            b'E' => return Err(String::from_utf8_lossy(&body).into_owned()),
            _ => {}
        }
    }
}

struct RemoveDir(String);
impl Drop for RemoveDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Column, type, and values a row cycles through (NULL among them).
const COLUMNS: &[(&str, &str, &[&str])] = &[
    ("i", "INTEGER", &["7", "-2147483648", "2147483647", "NULL", "0"]),
    ("b", "BIGINT", &["-9223372036854775808", "9223372036854775807", "NULL", "42"]),
    ("sm", "SMALLINT", &["-32768", "32767", "NULL"]),
    ("r", "REAL", &["0.1", "-0", "'NaN'", "'Infinity'", "NULL", "3.4028235e38"]),
    ("f", "DOUBLE PRECISION", &["0.1", "-0", "'-Infinity'", "1e-300", "NULL", "2.5"]),
    ("n", "NUMERIC(10,2)", &["1.5", "-99999999.99", "0", "NULL", "12.345"]),
    ("nu", "NUMERIC", &["1.50", "0.000001", "-123456789012345.678", "NULL", "10"]),
    ("s", "TEXT", &["'plain'", "''", "'it''s'", "'a,b (c)'", "'-- not a comment'", "'back\\slash'", "'ünïcødé ✓'", "E'line\\nnext\\ttab'", "NULL", "'NULL'"]),
    ("v", "VARCHAR(5)", &["'abc'", "''", "NULL", "'xy'"]),
    ("ch", "CHAR(3)", &["'ab'", "'xyz'", "NULL"]),
    ("fl", "BOOLEAN", &["true", "false", "NULL"]),
    ("d", "DATE", &["'2024-02-29'", "'1970-01-01'", "NULL", "'0001-01-01'"]),
    ("ts", "TIMESTAMP", &["'2024-02-29 12:34:56.789'", "'1970-01-01 00:00:00'", "NULL"]),
    ("tz", "TIMESTAMPTZ", &["'2024-06-01 08:00:00+02'", "NULL", "'1999-12-31 23:59:59+00'"]),
    ("tm", "TIME", &["'12:34:56'", "'00:00:00'", "NULL"]),
    ("iv", "INTERVAL", &["'1 day 02:03:04'", "'-3 months'", "NULL"]),
    ("u", "UUID", &["'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'", "NULL"]),
    ("byt", "BYTEA", &["'\\x00ff10'", "'\\x'", "NULL"]),
    ("j", "JSONB", &["'{\"a\": 1, \"b\": [1, 2]}'", "'[]'", "NULL", "'\"x\"'"]),
    ("ar", "INTEGER[]", &["ARRAY[1, 2, 3]", "'{}'", "NULL"]),
    ("k", "INTEGER", &["1", "2", "3", "NULL"]),
];

const ROWS: usize = 60;

/// Statements that materialise relations of every column, one at a time and
/// all at once, computed, and as a correlated subquery's results.
fn statements() -> Vec<String> {
    let mut out = Vec::new();
    let all: Vec<&str> = COLUMNS.iter().map(|(name, _, _)| *name).collect();
    let all = all.join(", ");
    out.push(format!("WITH w AS (SELECT id, {all} FROM t) SELECT id, {all} FROM w ORDER BY id"));
    out.push(format!("SELECT id, {all} FROM (SELECT id, {all} FROM t WHERE id % 3 <> 1) d ORDER BY id"));
    for (name, _, _) in COLUMNS {
        out.push(format!("WITH w AS (SELECT id, {name} FROM t) SELECT id, {name} FROM w ORDER BY id"));
        out.push(format!("SELECT x.id, x.{name} FROM (SELECT id, {name} FROM t) x ORDER BY x.id DESC"));
    }
    out.push(
        "WITH w AS (SELECT id, i + 1 AS i1, n * 2 AS n2, s || '!' AS s2, d + 1 AS d1, upper(v) AS v2, \
         coalesce(k, -1) AS k1 FROM t) SELECT * FROM w ORDER BY id"
            .to_string(),
    );
    out.push("SELECT t.id, (SELECT max(u.s) FROM t u WHERE u.k = t.k) AS m FROM t ORDER BY t.id".to_string());
    out.push("SELECT t.id, (SELECT count(*) FROM t u WHERE u.k = t.k AND u.i > t.i) AS c FROM t ORDER BY t.id".to_string());
    out.push("SELECT t.id FROM t WHERE t.n > (SELECT avg(u.n) FROM t u WHERE u.k = t.k) ORDER BY t.id".to_string());
    out.push(
        "SELECT t.id, l.ts FROM t LEFT JOIN LATERAL (SELECT u.ts FROM t u WHERE u.k = t.k ORDER BY u.id LIMIT 1) l ON true \
         ORDER BY t.id"
            .to_string(),
    );
    out.push("SELECT k, sum(n), max(s) FROM (SELECT k, n, s FROM t) g GROUP BY k ORDER BY k".to_string());
    out
}

async fn differential(in_memory: bool) {
    let _g = SWITCH.lock().await;
    let dir = std::env::temp_dir().join(format!("direct_fill_{}_{}", std::process::id(), in_memory));
    let dir = dir.to_string_lossy().to_string();
    let _ = std::fs::remove_dir_all(&dir);
    let _cleanup = RemoveDir(dir.clone());
    let db = Arc::new(Database::new_with_backend(&dir, in_memory).await);
    let mut s = session(&db);

    let definitions: Vec<String> = COLUMNS.iter().map(|(name, ty, _)| format!("{name} {ty}")).collect();
    pg(&db, &mut s, &format!("CREATE TABLE t (id INTEGER NOT NULL, {})", definitions.join(", ")))
        .await
        .unwrap_or_else(|e| panic!("CREATE TABLE: {e}"));
    let names: Vec<&str> = COLUMNS.iter().map(|(name, _, _)| *name).collect();
    for row in 0..ROWS {
        let values: Vec<&str> = COLUMNS.iter().enumerate().map(|(c, (_, _, vs))| vs[(row + c) % vs.len()]).collect();
        let sql = format!("INSERT INTO t (id, {}) VALUES ({row}, {})", names.join(", "), values.join(", "));
        pg(&db, &mut s, &sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }

    let before = executor::DIRECT_FILLED.load(std::sync::atomic::Ordering::Relaxed);
    let mut answered = 0;
    for sql in statements() {
        executor::set_direct_fill(false);
        let off = pg(&db, &mut s, &sql).await;
        executor::set_direct_fill(true);
        let on = pg(&db, &mut s, &sql).await;
        assert_eq!(on, off, "{sql}: direct fill changed the answer");
        answered += usize::from(off.is_ok());
    }
    let filled = executor::DIRECT_FILLED.load(std::sync::atomic::Ordering::Relaxed) - before;
    assert!(answered * 10 >= statements().len() * 9, "only {answered} of {} statements answered", statements().len());
    assert!(filled >= 1000, "direct fill wrote only {filled} rows: the test proved nothing");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_relation_filled_directly_answers_as_its_statements_did_in_memory() {
    differential(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_relation_filled_directly_answers_as_its_statements_did_on_disk() {
    differential(false).await;
}

/// A write fed by a `WITH` on a replicating node: its relation is filled a
/// row at a time (`executor::fill_cells_directly`), and the transaction it
/// ships still fills it (`executor::note_fill`), so a peer replaying the
/// record ends with the same rows. Before, the fill ran as `INSERT` text
/// whenever replication was on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_direct_fill_still_ships_its_rows() {
    use crate::replication::config::{PeerConfig, ReplicationConfig, SyncMode};
    let _g = SWITCH.lock().await;
    executor::set_direct_fill(true);
    let (socket, port) = crate::replication::test_support::listener();
    let one = crate::replication::test_support::in_memory_database().await;
    let config = ReplicationConfig {
        node_id: 1,
        listen_port: port,
        listen_addr: "127.0.0.1".to_string(),
        sync_mode: SyncMode::Async,
        ack_timeout: std::time::Duration::from_millis(200),
        connect_timeout: std::time::Duration::from_millis(200),
        reconnect_base: std::time::Duration::from_millis(25),
        reconnect_max: std::time::Duration::from_millis(100),
        peers: vec![PeerConfig::new("ghost", "127.0.0.1:1".to_string())],
        ..Default::default()
    };
    one.replication.set_config(config).unwrap();
    one.replication.serve_on(socket);
    Database::start_replication(one.clone()).unwrap();
    assert!(one.replication.is_active());

    let mut s = session(&one);
    for sql in [
        "CREATE TABLE fill_src (id INT PRIMARY KEY, n BIGINT, s TEXT)",
        "CREATE TABLE fill_dst (id INT PRIMARY KEY, n BIGINT, s TEXT)",
        "INSERT INTO fill_src (id, n, s) VALUES (1, 10, 'a'), (2, -7, 'it''s'), (3, NULL, NULL), (4, 9000000000, 'ünï ✓')",
        "BEGIN",
        "WITH w AS MATERIALIZED (SELECT id, n * 2 AS n2, s || '!' AS s2 FROM fill_src) \
         INSERT INTO fill_dst (id, n, s) SELECT id, n2, s2 FROM w",
    ] {
        pg(&one, &mut s, sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let tx = s.state.transaction.as_ref().expect("the block is open").id;
    let record = one.replication.commit_record(tx).expect("the write is captured");
    pg(&one, &mut s, "COMMIT").await.unwrap();
    let prefix = format!("INSERT INTO {}", crate::core::rql::cte::TEMP_TABLE_PREFIX);
    assert!(
        record.statements.iter().any(|st| st.starts_with(&prefix)),
        "the relation's fill is in the record: {:?}",
        record.statements
    );

    // A peer: the destination table, then the record replayed.
    let two = crate::replication::test_support::in_memory_database().await;
    let run = |db: &Arc<Database>, sql: String| {
        let db = db.clone();
        async move {
            let purpose = crate::core::rql::lexer_s1::recognize_query_purpose(&sql).unwrap_or_else(|| panic!("{sql}"));
            executor::execute(purpose, db).await
        }
    };
    let r = run(&two, "CREATE TABLE fill_dst (id INT PRIMARY KEY, n BIGINT, s TEXT)".to_string()).await;
    assert_ne!(r.first(), Some(&3));
    let tx = two.transactions.begin();
    for statement in &record.statements {
        let purpose = crate::core::rql::lexer_s1::recognize_query_purpose(statement).unwrap_or_else(|| panic!("{statement}"));
        let r = crate::core::rql::cte::allowing_temporaries(executor::execute_in_txn(purpose, two.clone(), tx)).await;
        assert_ne!(r.first(), Some(&3), "{statement}: {}", String::from_utf8_lossy(&r[1..]));
    }
    let _ = two.commit_transaction(tx);
    let read = "SELECT id, n, s FROM fill_dst ORDER BY id".to_string();
    let (here, there) = (run(&one, read.clone()).await, run(&two, read).await);
    assert_eq!(here.first(), Some(&2), "{}", String::from_utf8_lossy(&here[1..]));
    assert_eq!(here, there, "the peer holds what this node does");
    assert_eq!(crate::core::row::row::vec_into_rows(&here[1..]).unwrap().len(), 4);
}
