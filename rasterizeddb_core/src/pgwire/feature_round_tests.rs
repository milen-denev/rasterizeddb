//! End-to-end checks of the features added together: serializable snapshot
//! isolation, the trigram index, RANGE/LIST partitioning, vector search and
//! the logical change stream. Each is driven as a client drives it, through
//! `handle_simple_query`.

use super::owner_tests::{Session, session};
use super::*;
use tokio::io::AsyncReadExt;
#[cfg(feature = "logical_replication")]
use tokio::io::AsyncWriteExt;

pub(crate) type Rows = Vec<Vec<Option<String>>>;

pub(super) async fn db() -> Arc<Database> {
    crate::replication::test_support::in_memory_database().await
}

/// A database of a test, with the directory it is in, if any: that is removed
/// after it.
pub(super) struct Placed {
    db: Arc<Database>,
    _dir: Option<tempfile::TempDir>,
}

impl std::ops::Deref for Placed {
    type Target = Arc<Database>;
    fn deref(&self) -> &Arc<Database> {
        &self.db
    }
}

/// [`db`], on disk where `sql` asks for hash partitions, which a database in
/// memory refuses.
pub(super) async fn db_for(sql: &str) -> Placed {
    if !crate::core::sql_scan::contains_ignore_ascii_case(sql, b"PARTITION BY HASH") {
        return Placed { db: db().await, _dir: None };
    }
    crate::replication::test_support::init_globals();
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::new_named(&dir.path().to_string_lossy(), false, "placed").await);
    Placed { db, _dir: Some(dir) }
}

async fn frame(client: &mut tokio::io::DuplexStream) -> (u8, Vec<u8>) {
    let kind = client.read_u8().await.unwrap();
    let len = client.read_i32().await.unwrap() as usize;
    let mut body = vec![0u8; len - 4];
    client.read_exact(&mut body).await.unwrap();
    (kind, body)
}

fn data_row(body: &[u8]) -> Vec<Option<String>> {
    let n = i16::from_be_bytes([body[0], body[1]]) as usize;
    let mut at = 2;
    let mut row = Vec::with_capacity(n);
    for _ in 0..n {
        let len = i32::from_be_bytes(body[at..at + 4].try_into().unwrap());
        at += 4;
        if len < 0 {
            row.push(None);
        } else {
            row.push(Some(String::from_utf8_lossy(&body[at..at + len as usize]).into_owned()));
            at += len as usize;
        }
    }
    row
}

/// Runs a simple query and reads its reply to `ReadyForQuery`: the rows, or
/// the first error (its fields, NUL-separated). Read while the statement runs,
/// as a client does: a reply longer than the pipe holds waited for ever.
pub(crate) async fn q(db: &Arc<Database>, s: &mut Session, sql: &str) -> Result<Rows, String> {
    let Session { state, server, client } = s;
    let run = async {
        Box::pin(handle_simple_query(db, state, server, sql)).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    };
    let read = async {
        let mut rows = Vec::new();
        let mut error = None;
        loop {
            let (kind, body) = frame(client).await;
            match kind {
                b'D' => rows.push(data_row(&body)),
                b'E' if error.is_none() => error = Some(String::from_utf8_lossy(&body).to_string()),
                b'Z' => return error.map_or(Ok(rows), Err),
                _ => {}
            }
        }
    };
    tokio::join!(run, read).1
}

pub(super) async fn ok(db: &Arc<Database>, s: &mut Session, sql: &str) -> Rows {
    q(db, s, sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"))
}

fn sqlstate_of(error: &str) -> &str {
    error.split('\0').find_map(|field| field.strip_prefix('C')).unwrap_or("")
}

/// The first column of every row.
pub(super) fn column(rows: &Rows) -> Vec<String> {
    rows.iter().map(|r| r[0].clone().unwrap_or_else(|| "NULL".into())).collect()
}

async fn one(db: &Arc<Database>, s: &mut Session, sql: &str) -> String {
    let rows = ok(db, s, sql).await;
    assert_eq!(rows.len(), 1, "{sql}: {rows:?}");
    rows[0][0].clone().unwrap_or_else(|| "NULL".into())
}

// ------------------------------------------------------------------- SSI

/// The doctors-on-call write skew: each transaction sees two on call and
/// takes a different one off. Under REPEATABLE READ both commit and nobody
/// is on call; under SERIALIZABLE at least one is failed with 40001 and
/// somebody stays on call.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn serializable_refuses_write_skew() {
    let db = db().await;
    let mut a = session(&db);
    let mut b = session(&db);
    ok(&db, &mut a, "CREATE TABLE doctors (id INT PRIMARY KEY, on_call INT)").await;
    ok(&db, &mut a, "INSERT INTO doctors (id, on_call) VALUES (1, 1), (2, 1)").await;
    for level in ["REPEATABLE READ", "SERIALIZABLE"] {
        ok(&db, &mut a, "UPDATE doctors SET on_call = 1 WHERE id = 1").await;
        ok(&db, &mut a, "UPDATE doctors SET on_call = 1 WHERE id = 2").await;
        ok(&db, &mut a, &format!("BEGIN ISOLATION LEVEL {level}")).await;
        ok(&db, &mut b, &format!("BEGIN ISOLATION LEVEL {level}")).await;
        let mut outcomes = vec![
            q(&db, &mut a, "SELECT COUNT(*) FROM doctors WHERE on_call = 1").await,
            q(&db, &mut b, "SELECT COUNT(*) FROM doctors WHERE on_call = 1").await,
            q(&db, &mut a, "UPDATE doctors SET on_call = 0 WHERE id = 1").await,
            q(&db, &mut b, "UPDATE doctors SET on_call = 0 WHERE id = 2").await,
        ];
        outcomes.push(q(&db, &mut a, "COMMIT").await);
        outcomes.push(q(&db, &mut b, "COMMIT").await);
        let failures: Vec<&String> = outcomes.iter().filter_map(|o| o.as_ref().err()).collect();
        let _ = q(&db, &mut a, "ROLLBACK").await;
        let _ = q(&db, &mut b, "ROLLBACK").await;
        let on_call: i64 = one(&db, &mut a, "SELECT COUNT(*) FROM doctors WHERE on_call = 1").await.parse().unwrap();
        if level == "SERIALIZABLE" {
            assert!(!failures.is_empty(), "write skew committed under SERIALIZABLE");
            for f in &failures {
                assert_eq!(sqlstate_of(f), "40001", "{f}");
            }
            assert!(on_call >= 1, "nobody is on call after a serializable run");
        } else {
            assert!(failures.is_empty(), "{level}: {failures:?}");
            assert_eq!(on_call, 0, "{level} is expected to allow the skew");
        }
    }
}

/// Serializable transactions that do not depend on each other commit: a
/// reader of one table and a writer of another, and two writers of
/// different keys.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn serializable_lets_independent_transactions_commit() {
    let db = db().await;
    let mut a = session(&db);
    let mut b = session(&db);
    ok(&db, &mut a, "CREATE TABLE left_t (id INT PRIMARY KEY, v INT)").await;
    ok(&db, &mut a, "CREATE TABLE right_t (id INT PRIMARY KEY, v INT)").await;
    ok(&db, &mut a, "INSERT INTO left_t (id, v) VALUES (1, 1), (2, 2)").await;
    ok(&db, &mut a, "INSERT INTO right_t (id, v) VALUES (1, 1)").await;
    ok(&db, &mut a, "BEGIN ISOLATION LEVEL SERIALIZABLE").await;
    ok(&db, &mut b, "BEGIN ISOLATION LEVEL SERIALIZABLE").await;
    ok(&db, &mut a, "SELECT v FROM left_t WHERE id = 1").await;
    ok(&db, &mut b, "UPDATE right_t SET v = 5 WHERE id = 1").await;
    ok(&db, &mut a, "UPDATE left_t SET v = 10 WHERE id = 1").await;
    ok(&db, &mut b, "UPDATE left_t SET v = 20 WHERE id = 2").await;
    ok(&db, &mut a, "COMMIT").await;
    ok(&db, &mut b, "COMMIT").await;
    assert_eq!(column(&ok(&db, &mut a, "SELECT v FROM left_t ORDER BY id").await), ["10", "20"]);
}

// --------------------------------------------------------------- trigram

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn trigram_index_answers_like_as_a_scan_does() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE notes (id INT PRIMARY KEY, body TEXT)").await;
    let words = ["alpha", "Needle in hay", "beta gamma", "the NEEDLE again", "delta", "kneedle", "nee dle", "x"];
    let body = |i: usize| format!("row {i} {} tail{}", words[i % words.len()], i % 7);
    for chunk in (0..400usize).collect::<Vec<_>>().chunks(50) {
        let values: Vec<String> = chunk.iter().map(|i| format!("({i}, '{}')", body(*i))).collect();
        ok(&db, &mut s, &format!("INSERT INTO notes (id, body) VALUES {}", values.join(", "))).await;
    }
    let queries = [
        "SELECT id FROM notes WHERE body LIKE '%needle%' ORDER BY id",
        "SELECT id FROM notes WHERE body ILIKE '%NEEDLE%' ORDER BY id",
        "SELECT id FROM notes WHERE body LIKE '%nee_le%' ORDER BY id",
        "SELECT id FROM notes WHERE body LIKE '%gamma tail3' ORDER BY id",
        "SELECT id FROM notes WHERE body LIKE 'row 1%alpha%' ORDER BY id",
        "SELECT id FROM notes WHERE body LIKE '%ha%' ORDER BY id",
        "SELECT id FROM notes WHERE body LIKE '%no such text%' ORDER BY id",
    ];
    let mut before = Vec::new();
    for sql in queries {
        before.push(column(&ok(&db, &mut s, sql).await));
    }
    // What the patterns mean, computed here.
    let expect = |f: &dyn Fn(&str) -> bool| (0..400usize).filter(|i| f(&body(*i))).map(|i| i.to_string()).collect::<Vec<_>>();
    assert_eq!(before[0], expect(&|b| b.contains("needle")));
    assert_eq!(before[1], expect(&|b| b.to_lowercase().contains("needle")));
    assert!(!before[0].is_empty() && before[0].len() < before[1].len());
    assert!(before[6].is_empty());

    ok(&db, &mut s, "CREATE INDEX notes_trgm ON notes USING gin (body gin_trgm_ops)").await;
    for (sql, was) in queries.iter().zip(&before) {
        assert_eq!(&column(&ok(&db, &mut s, sql).await), was, "{sql} with the index");
    }
    // The index follows writes.
    ok(&db, &mut s, "INSERT INTO notes (id, body) VALUES (1000, 'a late needle')").await;
    ok(&db, &mut s, "DELETE FROM notes WHERE id = 5").await;
    ok(&db, &mut s, "UPDATE notes SET body = 'no longer' WHERE id = 13").await;
    let after = column(&ok(&db, &mut s, queries[0]).await);
    let mut want: Vec<String> = before[0].iter().filter(|i| *i != "5" && *i != "13").cloned().collect();
    want.push("1000".into());
    assert_eq!(after, want);
}

// ---------------------------------------------------------- partitioning

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn range_partitions_route_prune_and_follow_ddl() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE ev (id BIGINT, at DATE NOT NULL, body TEXT) PARTITION BY RANGE (at)").await;
    ok(&db, &mut s, "CREATE TABLE ev_jan PARTITION OF ev FOR VALUES FROM ('2026-01-01') TO ('2026-02-01')").await;
    ok(&db, &mut s, "CREATE TABLE ev_feb PARTITION OF ev FOR VALUES FROM ('2026-02-01') TO ('2026-03-01')").await;
    ok(&db, &mut s, "INSERT INTO ev (id, at, body) VALUES (1, '2026-01-15', 'a'), (2, '2026-02-10', 'b'), (3, '2026-02-01', 'c')").await;
    assert_eq!(one(&db, &mut s, "SELECT COUNT(*) FROM ev_jan").await, "1");
    assert_eq!(one(&db, &mut s, "SELECT COUNT(*) FROM ev_feb").await, "2");
    assert_eq!(column(&ok(&db, &mut s, "SELECT id FROM ev ORDER BY id").await), ["1", "2", "3"]);
    assert_eq!(column(&ok(&db, &mut s, "SELECT id FROM ev WHERE at >= '2026-02-01' ORDER BY id").await), ["2", "3"]);
    assert_eq!(column(&ok(&db, &mut s, "SELECT body FROM ev WHERE at = '2026-01-15'").await), ["a"]);
    assert_eq!(one(&db, &mut s, "SELECT COUNT(*) FROM ev").await, "3");

    // No partition takes March until there is a default.
    let e = q(&db, &mut s, "INSERT INTO ev (id, at, body) VALUES (4, '2026-03-05', 'd')").await.expect_err("no partition");
    assert_eq!(sqlstate_of(&e), "23514", "{e}");
    ok(&db, &mut s, "CREATE TABLE ev_rest PARTITION OF ev DEFAULT").await;
    ok(&db, &mut s, "INSERT INTO ev (id, at, body) VALUES (4, '2026-03-05', 'd')").await;
    assert_eq!(one(&db, &mut s, "SELECT COUNT(*) FROM ev_rest").await, "1");

    // An overlapping range is refused.
    q(&db, &mut s, "CREATE TABLE ev_x PARTITION OF ev FOR VALUES FROM ('2026-01-20') TO ('2026-02-05')")
        .await
        .expect_err("an overlapping partition");

    // Writes through the parent.
    ok(&db, &mut s, "UPDATE ev SET body = 'z' WHERE id = 1").await;
    assert_eq!(one(&db, &mut s, "SELECT body FROM ev_jan").await, "z");
    // A key update moves the row, and back.
    ok(&db, &mut s, "UPDATE ev SET at = '2026-02-02' WHERE id = 1").await;
    assert_eq!(one(&db, &mut s, "SELECT COUNT(*) FROM ev_jan").await, "0");
    assert_eq!(one(&db, &mut s, "SELECT body FROM ev_feb WHERE id = 1").await, "z");
    ok(&db, &mut s, "UPDATE ev SET at = '2026-01-15' WHERE id = 1").await;
    assert_eq!(one(&db, &mut s, "SELECT COUNT(*) FROM ev_jan").await, "1");
    ok(&db, &mut s, "DELETE FROM ev WHERE at < '2026-02-01'").await;
    assert_eq!(one(&db, &mut s, "SELECT COUNT(*) FROM ev_jan").await, "0");
    assert_eq!(one(&db, &mut s, "SELECT COUNT(*) FROM ev").await, "3");

    // Detach and attach.
    ok(&db, &mut s, "ALTER TABLE ev DETACH PARTITION ev_feb").await;
    assert_eq!(column(&ok(&db, &mut s, "SELECT id FROM ev ORDER BY id").await), ["4"]);
    assert_eq!(one(&db, &mut s, "SELECT COUNT(*) FROM ev_feb").await, "2");
    ok(&db, &mut s, "ALTER TABLE ev ATTACH PARTITION ev_feb FOR VALUES FROM ('2026-02-01') TO ('2026-03-01')").await;
    assert_eq!(column(&ok(&db, &mut s, "SELECT id FROM ev ORDER BY id").await), ["2", "3", "4"]);

    // DDL on the parent reaches the partitions, and a partition made later.
    ok(&db, &mut s, "ALTER TABLE ev ADD COLUMN extra INT").await;
    ok(&db, &mut s, "INSERT INTO ev (id, at, body, extra) VALUES (5, '2026-02-20', 'e', 7)").await;
    assert_eq!(one(&db, &mut s, "SELECT extra FROM ev_feb WHERE id = 5").await, "7");
    ok(&db, &mut s, "CREATE TABLE ev_apr PARTITION OF ev FOR VALUES FROM ('2026-04-01') TO ('2026-05-01')").await;
    ok(&db, &mut s, "INSERT INTO ev (id, at, body, extra) VALUES (6, '2026-04-02', 'f', 8)").await;
    assert_eq!(one(&db, &mut s, "SELECT extra FROM ev_apr").await, "8");

    // Dropping the parent drops them all.
    ok(&db, &mut s, "DROP TABLE ev").await;
    q(&db, &mut s, "SELECT COUNT(*) FROM ev_feb").await.expect_err("a dropped partition");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_key_update_moves_rows_between_partitions() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE o (id INT, region TEXT, qty INT, PRIMARY KEY (id, region)) PARTITION BY LIST (region)").await;
    ok(&db, &mut s, "CREATE TABLE o_eu PARTITION OF o FOR VALUES IN ('de', 'fr')").await;
    ok(&db, &mut s, "CREATE TABLE o_us PARTITION OF o FOR VALUES IN ('us')").await;
    ok(&db, &mut s, "INSERT INTO o VALUES (1, 'de', 10), (2, 'fr', 20), (3, 'us', 30)").await;
    let where_is = async |s: &mut _| {
        column(&ok(&db, s, "SELECT 'eu:' || id FROM o_eu UNION ALL SELECT 'us:' || id FROM o_us ORDER BY 1").await)
    };
    // Two rows leave, one stays; the count is the rows updated, and
    // RETURNING shows the new values.
    let back = ok(&db, &mut s, "UPDATE o SET region = CASE WHEN id = 1 THEN 'us' ELSE 'fr' END, qty = qty + 1 RETURNING id, region").await;
    assert_eq!(back.len(), 3, "{back:?}");
    assert_eq!(where_is(&mut s).await, ["eu:2", "eu:3", "us:1"]);
    assert_eq!(column(&ok(&db, &mut s, "SELECT qty FROM o WHERE id = 1").await), ["11"]);
    // A row no partition takes: 23514, and nothing moved or changed.
    let e = q(&db, &mut s, "UPDATE o SET region = 'jp' WHERE id = 3").await.expect_err("no partition for jp");
    assert_eq!(sqlstate_of(&e), "23514", "{e}");
    assert_eq!(where_is(&mut s).await, ["eu:2", "eu:3", "us:1"]);
    assert_eq!(column(&ok(&db, &mut s, "SELECT region FROM o WHERE id = 3").await), ["fr"]);
    // With a default it lands there; a NULL key too.
    ok(&db, &mut s, "CREATE TABLE o_rest PARTITION OF o DEFAULT").await;
    ok(&db, &mut s, "UPDATE o SET region = 'jp' WHERE id = 3").await;
    assert_eq!(column(&ok(&db, &mut s, "SELECT id FROM o_rest").await), ["3"]);
    // A move into a row the target already holds is its unique violation.
    ok(&db, &mut s, "INSERT INTO o VALUES (1, 'de', 5)").await;
    let e = q(&db, &mut s, "UPDATE o SET region = 'us' WHERE id = 1 AND region = 'de'").await.expect_err("duplicate key");
    assert_eq!(sqlstate_of(&e), "23505", "{e}");
    assert_eq!(column(&ok(&db, &mut s, "SELECT region FROM o WHERE id = 1 ORDER BY region").await), ["de", "us"]);
    // Inside a block that rolls back, the move goes with it.
    ok(&db, &mut s, "BEGIN").await;
    ok(&db, &mut s, "UPDATE o SET region = 'de' WHERE id = 2").await;
    assert_eq!(column(&ok(&db, &mut s, "SELECT region FROM o WHERE id = 2").await), ["de"]);
    ok(&db, &mut s, "ROLLBACK").await;
    assert_eq!(column(&ok(&db, &mut s, "SELECT region FROM o_eu WHERE id = 2").await), ["fr"]);
    assert_eq!(one(&db, &mut s, "SELECT COUNT(*) FROM o").await, "4");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn drop_index_on_a_parent_reaches_its_partitions() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE m (id INT, at DATE NOT NULL, body TEXT) PARTITION BY RANGE (at)").await;
    ok(&db, &mut s, "CREATE TABLE m_jan PARTITION OF m FOR VALUES FROM ('2026-01-01') TO ('2026-02-01')").await;
    ok(&db, &mut s, "CREATE INDEX m_body_idx ON m (body)").await;
    ok(&db, &mut s, "CREATE INDEX m_id_idx ON m (id)").await;
    ok(&db, &mut s, "CREATE TABLE m_feb PARTITION OF m FOR VALUES FROM ('2026-02-01') TO ('2026-03-01')").await;
    let indexes = async |s: &mut _| {
        column(&ok(&db, s, "SELECT indexname FROM pg_indexes WHERE tablename LIKE 'm%' ORDER BY indexname").await)
    };
    let before = indexes(&mut s).await;
    assert!(before.contains(&"m_jan_body_idx".to_string()) && before.contains(&"m_feb_body_idx".to_string()), "{before:?}");
    ok(&db, &mut s, "DROP INDEX m_body_idx").await;
    let after = indexes(&mut s).await;
    assert!(after.iter().all(|i| !i.contains("body")), "{after:?}");
    assert!(after.contains(&"m_jan_id_idx".to_string()), "the other index stays: {after:?}");
    // A partition made now does not get it back; it gets the other.
    ok(&db, &mut s, "CREATE TABLE m_mar PARTITION OF m FOR VALUES FROM ('2026-03-01') TO ('2026-04-01')").await;
    let now = indexes(&mut s).await;
    assert!(now.iter().all(|i| !i.contains("body")) && now.contains(&"m_mar_id_idx".to_string()), "{now:?}");
    // An index of a plain table is the engine's as before.
    ok(&db, &mut s, "CREATE TABLE plain (x INT)").await;
    ok(&db, &mut s, "CREATE INDEX plain_x ON plain (x)").await;
    ok(&db, &mut s, "DROP INDEX plain_x").await;
    ok(&db, &mut s, "DROP INDEX IF EXISTS m_body_idx").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn list_partitions_route_by_value() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE orders (id INT, region TEXT NOT NULL, total INT) PARTITION BY LIST (region)").await;
    ok(&db, &mut s, "CREATE TABLE orders_eu PARTITION OF orders FOR VALUES IN ('de', 'fr')").await;
    ok(&db, &mut s, "CREATE TABLE orders_us PARTITION OF orders FOR VALUES IN ('us')").await;
    ok(&db, &mut s, "INSERT INTO orders (id, region, total) VALUES (1, 'de', 10), (2, 'us', 20), (3, 'fr', 30)").await;
    assert_eq!(one(&db, &mut s, "SELECT COUNT(*) FROM orders_eu").await, "2");
    assert_eq!(one(&db, &mut s, "SELECT COUNT(*) FROM orders_us").await, "1");
    assert_eq!(column(&ok(&db, &mut s, "SELECT id FROM orders WHERE region = 'fr'").await), ["3"]);
    assert_eq!(column(&ok(&db, &mut s, "SELECT id FROM orders WHERE region IN ('de', 'us') ORDER BY id").await), ["1", "2"]);
    assert_eq!(one(&db, &mut s, "SELECT SUM(total) FROM orders").await, "60");
    let e = q(&db, &mut s, "INSERT INTO orders (id, region, total) VALUES (4, 'jp', 1)").await.expect_err("no partition");
    assert_eq!(sqlstate_of(&e), "23514", "{e}");
    q(&db, &mut s, "CREATE TABLE orders_dup PARTITION OF orders FOR VALUES IN ('fr')").await.expect_err("a value listed twice");
}

// ---------------------------------------------------------------- vector

#[cfg(feature = "vector")]
fn l2(a: &[f32], b: &[f32]) -> f64 {
    a.iter().zip(b).map(|(x, y)| (f64::from(*x) - f64::from(*y)).powi(2)).sum::<f64>().sqrt()
}

/// `vector` is a type of its own: stored packed, printed as pgvector prints
/// it, compared, cast, updated, and kept across a rollback.
#[cfg(feature = "vector")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_vector_column_stores_and_prints_as_pgvector_does() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE v (id INT PRIMARY KEY, e vector(3), free vector)").await;
    ok(&db, &mut s, "INSERT INTO v (id, e, free) VALUES (1, '[1, 2.5,-3]', '[7]'), (2, '{0.1,0,16777216}', NULL)").await;
    assert_eq!(column(&ok(&db, &mut s, "SELECT e FROM v ORDER BY id").await), ["[1,2.5,-3]", "[0.1,0,16777216]"]);
    assert_eq!(one(&db, &mut s, "SELECT free FROM v WHERE id = 1").await, "[7]");
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM v WHERE free IS NULL").await, "1");
    // Equality is of the numbers, however they were written.
    assert_eq!(one(&db, &mut s, "SELECT id FROM v WHERE e = '[1.0,2.50,-3]'").await, "1");
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM v WHERE e <> '[1,2.5,-3]'").await, "1");
    // Casts, and the functions over them.
    assert_eq!(one(&db, &mut s, "SELECT '[3,4]'::vector").await, "[3,4]");
    assert_eq!(one(&db, &mut s, "SELECT vector_norm('[3,4]'::vector)").await, "5");
    assert_eq!(one(&db, &mut s, "SELECT vector_dims(e) FROM v WHERE id = 2").await, "3");
    assert_eq!(one(&db, &mut s, "SELECT e::text FROM v WHERE id = 1").await, "[1,2.5,-3]");
    assert_eq!(one(&db, &mut s, "SELECT l2_distance(e, '[1,2.5,0]') FROM v WHERE id = 1").await, "3");
    // What is not a vector is refused, and the width is held.
    q(&db, &mut s, "INSERT INTO v (id, e) VALUES (3, '[1,x,3]')").await.expect_err("not a number");
    q(&db, &mut s, "INSERT INTO v (id, e) VALUES (3, '[]')").await.expect_err("no dimensions");
    q(&db, &mut s, "INSERT INTO v (id, e) VALUES (3, '[1,2]')").await.expect_err("two dimensions in vector(3)");
    q(&db, &mut s, "UPDATE v SET e = '[1,2,3,4]' WHERE id = 1").await.expect_err("four dimensions in vector(3)");
    // Updates, and a rollback.
    ok(&db, &mut s, "UPDATE v SET e = '[9,8,7]' WHERE id = 2").await;
    assert_eq!(one(&db, &mut s, "SELECT e FROM v WHERE id = 2").await, "[9,8,7]");
    ok(&db, &mut s, "BEGIN").await;
    ok(&db, &mut s, "UPDATE v SET e = '[0,0,1]' WHERE id = 2").await;
    ok(&db, &mut s, "ROLLBACK").await;
    assert_eq!(one(&db, &mut s, "SELECT e FROM v WHERE id = 2").await, "[9,8,7]");
    // Described as `vector`, and found by name as a client library looks.
    assert_eq!(one(&db, &mut s, "SELECT oid FROM pg_type WHERE typname = 'vector'").await, "8490");
    assert_eq!(
        one(&db, &mut s, "SELECT udt_name FROM information_schema.columns WHERE table_name = 'v' AND column_name = 'e'").await,
        "vector"
    );
    // Through a subquery and a CTE the value is still a vector.
    assert_eq!(one(&db, &mut s, "SELECT x.e FROM (SELECT e FROM v WHERE id = 1) x").await, "[1,2.5,-3]");
    assert_eq!(one(&db, &mut s, "WITH c AS (SELECT id, e FROM v) SELECT e FROM c WHERE id = 2").await, "[9,8,7]");
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM (SELECT DISTINCT e FROM v) d").await, "2");
}

/// An un-indexed `ORDER BY distance LIMIT k` has its scan leave out the
/// rows that are not among the nearest: the answers are those of the scan
/// that hands every row to the sort, over ties, NULLs, a WHERE, an OFFSET
/// and a vector read from a subquery.
#[cfg(feature = "vector")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_nearest_rows_of_a_scan_are_those_of_the_full_sort() {
    use std::sync::atomic::Ordering;
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE near (id INT PRIMARY KEY, grp INT, e vector(4))").await;
    let mut seed = 0x9E37_79B9_7F4A_7C15u64;
    let mut next = || {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        // Few distinct values, so distances tie.
        (seed % 7) as f32 - 3.0
    };
    let mut vectors: Vec<Option<[f32; 4]>> = Vec::new();
    for chunk in 0..6 {
        let mut values = Vec::new();
        for i in 0..500 {
            let id = chunk * 500 + i;
            let v = [next(), next(), next(), next()];
            if id % 97 == 0 {
                vectors.push(None);
                values.push(format!("({id}, {}, NULL)", id % 5));
            } else {
                vectors.push(Some(v));
                values.push(format!("({id}, {}, '[{},{},{},{}]')", id % 5, v[0], v[1], v[2], v[3]));
            }
        }
        ok(&db, &mut s, &format!("INSERT INTO near (id, grp, e) VALUES {}", values.join(","))).await;
    }
    let queries = [
        "SELECT id FROM near ORDER BY e <-> '[0.5,0.25,-1,2]', id LIMIT 7",
        // Which of two rows at one distance comes first is not decided.
        "SELECT e <-> '[0.5,0.25,-1,2]' FROM near ORDER BY e <-> '[0.5,0.25,-1,2]' LIMIT 1",
        "SELECT e <-> '[1,1,1,1]' FROM near ORDER BY e <-> '[1,1,1,1]' LIMIT 40",
        "SELECT e <=> '[1,2,3,4]' FROM near WHERE grp = 3 ORDER BY e <=> '[1,2,3,4]' LIMIT 25 OFFSET 10",
        "SELECT e <#> '[1,2,3,4]' FROM near ORDER BY '[1,2,3,4]' <#> e LIMIT 12",
        "SELECT e <+> '[0,0,0,0]' FROM near ORDER BY e <+> '[0,0,0,0]' LIMIT 3000",
        "SELECT e <-> '[0,0,0,0]' FROM near ORDER BY e <-> '[0,0,0,0]' DESC LIMIT 5",
        "SELECT e <-> (SELECT e FROM near WHERE id = 5) FROM near ORDER BY e <-> (SELECT e FROM near WHERE id = 5) LIMIT 9",
        "SELECT count(*) FROM (SELECT id FROM near ORDER BY e <-> '[3,3,3,3]' LIMIT 2990) x",
    ];
    let mut answers = Vec::new();
    for on in [true, false] {
        crate::core::vector::set_nearest_scan(on);
        let before = crate::core::vector::NEAREST_TURNED_AWAY.load(Ordering::Relaxed);
        let mut got = Vec::new();
        for query in queries {
            got.push(ok(&db, &mut s, query).await);
        }
        let turned_away = crate::core::vector::NEAREST_TURNED_AWAY.load(Ordering::Relaxed) - before;
        if on {
            assert!(turned_away > 2000, "the scan left out {turned_away} rows");
        }
        answers.push(got);
    }
    crate::core::vector::set_nearest_scan(true);
    assert_eq!(answers[0], answers[1]);
    // And against the distances worked out here.
    let mut exact: Vec<f64> = vectors
        .iter()
        .flatten()
        .map(|v| v.iter().map(|x| ((x - 1.0) * (x - 1.0)) as f64).sum::<f64>().sqrt())
        .collect();
    exact.sort_by(f64::total_cmp);
    let got: Vec<f64> = column(&answers[0][2]).iter().map(|d| d.parse().unwrap()).collect();
    assert_eq!(got.len(), 40);
    for (g, e) in got.iter().zip(&exact) {
        assert!((g - e).abs() < 1e-5, "{g} against {e}");
    }
    // A vector of another width is still an error, whichever row holds it.
    ok(&db, &mut s, "CREATE TABLE loose (id INT PRIMARY KEY, e vector)").await;
    ok(&db, &mut s, "INSERT INTO loose (id, e) VALUES (1, '[1,2]'), (2, '[1,2]'), (3, '[1,2]'), (4, '[1,2,3]')").await;
    q(&db, &mut s, "SELECT id FROM loose ORDER BY e <-> '[1,1]' LIMIT 1").await.expect_err("different dimensions");
}

#[cfg(feature = "vector")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn vectors_order_by_distance_with_and_without_an_index() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE items (id INT PRIMARY KEY, embedding vector(3))").await;
    ok(&db, &mut s, "INSERT INTO items (id, embedding) VALUES (1, '[1,0,0]'), (2, '[0,1,0]'), (3, '[0.9,0.1,0]')").await;
    assert_eq!(column(&ok(&db, &mut s, "SELECT id FROM items ORDER BY embedding <-> '[1,0,0]' LIMIT 2").await), ["1", "3"]);
    assert_eq!(column(&ok(&db, &mut s, "SELECT id FROM items ORDER BY embedding <=> '[0,1,0]' LIMIT 1").await), ["2"]);
    let d: f64 = one(&db, &mut s, "SELECT l2_distance(embedding, '[1,0,0]') FROM items WHERE id = 2").await.parse().unwrap();
    assert!((d - 2f64.sqrt()).abs() < 1e-5, "{d}");
    let d: f64 = one(&db, &mut s, "SELECT embedding <#> '[2,0,0]' FROM items WHERE id = 1").await.parse().unwrap();
    assert!((d + 2.0).abs() < 1e-6, "{d}");
    assert_eq!(one(&db, &mut s, "SELECT vector_dims(embedding) FROM items WHERE id = 1").await, "3");
    // The declared dimension is held.
    q(&db, &mut s, "INSERT INTO items (id, embedding) VALUES (4, '[1,2]')").await.expect_err("two dimensions in vector(3)");

    // More rows, pseudo-random and reproducible; the answers are computed
    // here too.
    let mut seed = 0x2545_F491_4F6C_DD1Du64;
    let mut next = || {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        ((seed % 2001) as f32 - 1000.0) / 1000.0
    };
    let mut all: Vec<(i64, [f32; 3])> = vec![(1, [1.0, 0.0, 0.0]), (2, [0.0, 1.0, 0.0]), (3, [0.9, 0.1, 0.0])];
    let mut values = Vec::new();
    for id in 10..310i64 {
        let v = [next(), next(), next()];
        all.push((id, v));
        values.push(format!("({id}, '[{},{},{}]')", v[0], v[1], v[2]));
    }
    ok(&db, &mut s, &format!("INSERT INTO items (id, embedding) VALUES {}", values.join(", "))).await;
    let nearest = |q: [f32; 3], k: usize| {
        let mut ranked: Vec<(f64, i64)> = all.iter().map(|(id, v)| (l2(v, &q), *id)).collect();
        ranked.sort_by(|a, b| a.partial_cmp(b).unwrap());
        ranked.into_iter().take(k).map(|(_, id)| id.to_string()).collect::<Vec<_>>()
    };
    let probe = "SELECT id FROM items ORDER BY embedding <-> '[0.25,-0.5,0.125]' LIMIT 10";
    let exact = column(&ok(&db, &mut s, probe).await);
    assert_eq!(exact, nearest([0.25, -0.5, 0.125], 10));

    ok(&db, &mut s, "CREATE INDEX items_ann ON items USING hnsw (embedding vector_l2_ops)").await;
    // The build goes on behind the statement; until it is done the scan answers.
    {
        let t = db.table_for_tests("items").expect("the table");
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(600);
        while t.indexes().unwrap().is_some_and(|ix| !ix.is_ready()) {
            assert!(std::time::Instant::now() < deadline, "the index build never finished");
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        // And is there to be asked: a declared index that was not built
        // would leave every answer below exact, and this test passing.
        assert!(t.indexes().unwrap().is_some_and(|ix| ix.gin().len() == 1 && ix.gin()[0].metric().is_some()), "the graph was not built");
        let before = crate::core::index::GIN_LOOKUPS.load(std::sync::atomic::Ordering::Relaxed);
        ok(&db, &mut s, probe).await;
        assert!(crate::core::index::GIN_LOOKUPS.load(std::sync::atomic::Ordering::Relaxed) > before, "the index was not asked");
    }
    // A few hundred rows and over a hundred candidates: the graph's answer
    // is the exact one.
    assert_eq!(column(&ok(&db, &mut s, probe).await), exact, "with the index");
    ok(&db, &mut s, "INSERT INTO items (id, embedding) VALUES (999, '[0.25,-0.5,0.125]')").await;
    assert_eq!(column(&ok(&db, &mut s, probe).await)[0], "999", "the index follows an insert");
    ok(&db, &mut s, "DELETE FROM items WHERE id = 999").await;
    assert_eq!(column(&ok(&db, &mut s, probe).await), exact, "the index follows a delete");
    // A bound query vector — what every client library sends — reaches the
    // index too: the value is in the text before the index is looked for.
    for written in ["$1", "$1::vector", "$1::vector(3)"] {
        let bound = crate::pg_params::BoundParam { value: Some(b"[0.25,-0.5,0.125]".to_vec()), format: 0, oid: 0 };
        let sql = format!("SELECT id FROM items ORDER BY embedding <-> {written} LIMIT 10");
        let inlined = crate::pg_params::inline_params(&sql, &[bound]).unwrap();
        let plain = crate::core::rql::vector_sql::rewrite(&inlined).unwrap();
        let with = crate::core::rql::vector_sql::with_candidates(&db, &plain);
        assert!(with.as_deref().is_some_and(|w| w.contains("vector_knn_candidate")), "{written}: {plain} -> {with:?}");
        assert_eq!(column(&ok(&db, &mut s, &inlined).await), exact, "{written}");
    }
    // `SET hnsw.ef_search = 40`: the conjunct carries the width the graph
    // is walked at, and never fewer candidates than the statement wants.
    let plain = crate::core::rql::vector_sql::rewrite(probe).unwrap();
    let narrow = crate::core::vector::with_search_width(40, || crate::core::rql::vector_sql::with_candidates(&db, &plain));
    assert!(narrow.as_deref().is_some_and(|w| w.contains("'40:40'")), "{narrow:?}");
    let few = crate::core::vector::with_search_width(4, || crate::core::rql::vector_sql::with_candidates(&db, &plain));
    assert!(few.as_deref().is_some_and(|w| w.contains("'10:10'")), "{few:?}");
    let unset = crate::core::rql::vector_sql::with_candidates(&db, &plain);
    assert!(unset.as_deref().is_some_and(|w| w.contains("'64'")), "{unset:?}");
    // A filter beside the order still holds.
    let filtered = column(&ok(&db, &mut s, "SELECT id FROM items WHERE id < 100 ORDER BY embedding <-> '[0.25,-0.5,0.125]' LIMIT 5").await);
    assert_eq!(filtered.len(), 5);
    assert!(filtered.iter().all(|id| id.parse::<i64>().unwrap() < 100));
}

// ---------------------------------------------------------- change stream

#[cfg(feature = "logical_replication")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_slot_reports_committed_changes_in_order() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE acct (id INT PRIMARY KEY, name TEXT, bal INT)").await;
    ok(&db, &mut s, "INSERT INTO acct (id, name, bal) VALUES (0, 'before the slot', 0)").await;
    let made = ok(&db, &mut s, "SELECT pg_create_logical_replication_slot('frt_text_slot', 'test_decoding')").await;
    assert_eq!(made[0][0].as_deref(), Some("frt_text_slot"));
    q(&db, &mut s, "SELECT pg_create_logical_replication_slot('frt_text_slot', 'test_decoding')")
        .await
        .expect_err("a second slot of the name");

    ok(&db, &mut s, "INSERT INTO acct (id, name, bal) VALUES (1, 'ann', 10), (2, NULL, 20)").await;
    ok(&db, &mut s, "UPDATE acct SET bal = 15 WHERE id = 1").await;
    ok(&db, &mut s, "BEGIN").await;
    ok(&db, &mut s, "INSERT INTO acct (id, name, bal) VALUES (3, 'gone', 1)").await;
    ok(&db, &mut s, "ROLLBACK").await;
    ok(&db, &mut s, "BEGIN").await;
    ok(&db, &mut s, "DELETE FROM acct WHERE id = 2").await;
    ok(&db, &mut s, "UPDATE acct SET id = 7 WHERE id = 1").await;
    ok(&db, &mut s, "COMMIT").await;

    let listed = ok(&db, &mut s, "SELECT slot_name, plugin, active FROM pg_replication_slots").await;
    assert!(listed.iter().any(|r| r[0].as_deref() == Some("frt_text_slot") && r[1].as_deref() == Some("test_decoding")), "{listed:?}");

    let peeked = column(&ok(&db, &mut s, "SELECT data FROM pg_logical_slot_peek_changes('frt_text_slot', NULL, NULL)").await);
    let lines: Vec<&str> = peeked.iter().map(String::as_str).filter(|l| !l.starts_with("BEGIN") && !l.starts_with("COMMIT")).collect();
    assert_eq!(
        lines,
        [
            "table public.acct: INSERT: id[integer]:1 name[text]:'ann' bal[integer]:10",
            "table public.acct: INSERT: id[integer]:2 name[text]:null bal[integer]:20",
            "table public.acct: UPDATE: id[integer]:1 name[text]:'ann' bal[integer]:15",
            "table public.acct: DELETE: id[integer]:2",
            "table public.acct: UPDATE: old-key: id[integer]:1 new-tuple: id[integer]:7 name[text]:'ann' bal[integer]:15",
        ],
        "{peeked:?}"
    );
    // Three transactions, each bracketed.
    assert_eq!(peeked.iter().filter(|l| l.starts_with("BEGIN")).count(), 3);
    assert_eq!(peeked.iter().filter(|l| l.starts_with("COMMIT")).count(), 3);
    // Reading consumes; peeking did not.
    let got = ok(&db, &mut s, "SELECT * FROM pg_logical_slot_get_changes('frt_text_slot', NULL, NULL)").await;
    assert_eq!(got.len(), peeked.len());
    assert_eq!(got[0].len(), 3);
    assert!(ok(&db, &mut s, "SELECT * FROM pg_logical_slot_get_changes('frt_text_slot', NULL, NULL)").await.is_empty());

    ok(&db, &mut s, "SELECT pg_drop_replication_slot('frt_text_slot')").await;
    q(&db, &mut s, "SELECT * FROM pg_logical_slot_get_changes('frt_text_slot', NULL, NULL)").await.expect_err("a dropped slot");
    assert_eq!(db.transactions.change_stream_slots.load(Ordering::Relaxed), 0);
}

#[cfg(feature = "logical_replication")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn publications_are_stored_and_listed() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE pa (id INT PRIMARY KEY)").await;
    ok(&db, &mut s, "CREATE TABLE pb (id INT PRIMARY KEY)").await;
    ok(&db, &mut s, "CREATE PUBLICATION pub_one FOR TABLE pa").await;
    ok(&db, &mut s, "CREATE PUBLICATION pub_all FOR ALL TABLES").await;
    let e = q(&db, &mut s, "CREATE PUBLICATION pub_one").await.expect_err("a second of the name");
    assert_eq!(sqlstate_of(&e), "42710", "{e}");
    let e = q(&db, &mut s, "CREATE PUBLICATION pub_bad FOR TABLE nowhere").await.expect_err("an unknown table");
    assert_eq!(sqlstate_of(&e), "42P01", "{e}");
    assert_eq!(column(&ok(&db, &mut s, "SELECT pubname FROM pg_publication ORDER BY pubname").await), ["pub_all", "pub_one"]);
    assert_eq!(one(&db, &mut s, "SELECT puballtables FROM pg_publication WHERE pubname = 'pub_all'").await, "t");
    ok(&db, &mut s, "ALTER PUBLICATION pub_one ADD TABLE pb").await;
    assert_eq!(
        column(&ok(&db, &mut s, "SELECT tablename FROM pg_publication_tables WHERE pubname = 'pub_one' ORDER BY tablename").await),
        ["pa", "pb"]
    );
    ok(&db, &mut s, "ALTER PUBLICATION pub_one DROP TABLE pa").await;
    ok(&db, &mut s, "ALTER PUBLICATION pub_one RENAME TO pub_two").await;
    assert_eq!(column(&ok(&db, &mut s, "SELECT tablename FROM pg_publication_tables WHERE pubname = 'pub_two'").await), ["pb"]);
    ok(&db, &mut s, "DROP PUBLICATION pub_two, pub_all").await;
    ok(&db, &mut s, "DROP PUBLICATION IF EXISTS pub_two").await;
    assert!(ok(&db, &mut s, "SELECT pubname FROM pg_publication").await.is_empty());
}

/// The forms that read the publication relations through a join, a UNION or
/// a subquery (psql's `\d`, pgjdbc) answer from them once a publication
/// exists. They were taken for relations that are always empty and answered
/// with no rows: `\d pa` listed no publication for a published table.
#[cfg(feature = "logical_replication")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn joined_publication_relations_list_what_exists() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE pj (id INT PRIMARY KEY)").await;
    // None yet: the shortcut still answers, with no rows and no error.
    let joined = "SELECT p.pubname FROM pg_catalog.pg_publication p JOIN pg_catalog.pg_publication_rel pr ON p.oid = pr.prpubid ORDER BY 1";
    assert!(ok(&db, &mut s, joined).await.is_empty());
    let unioned = "SELECT pubname FROM pg_catalog.pg_publication p WHERE p.puballtables UNION SELECT p.pubname FROM pg_catalog.pg_publication p JOIN pg_catalog.pg_publication_rel pr ON p.oid = pr.prpubid ORDER BY 1";
    assert!(ok(&db, &mut s, unioned).await.is_empty());
    ok(&db, &mut s, "CREATE PUBLICATION pub_j FOR TABLE pj").await;
    ok(&db, &mut s, "CREATE PUBLICATION pub_every FOR ALL TABLES").await;
    assert_eq!(column(&ok(&db, &mut s, joined).await), ["pub_j"]);
    assert_eq!(column(&ok(&db, &mut s, unioned).await), ["pub_every", "pub_j"]);
    // psql 17's `\d pj` publication footer, as it sends it.
    let oid = one(&db, &mut s, "SELECT oid FROM pg_class WHERE relname = 'pj'").await;
    let footer = format!(
        "SELECT pubname\n     , NULL\n     , NULL\nFROM pg_catalog.pg_publication p\n     JOIN pg_catalog.pg_publication_namespace pn ON p.oid = pn.pnpubid\n     JOIN pg_catalog.pg_class pc ON pc.relnamespace = pn.pnnspid\nWHERE pc.oid ='{oid}' and pg_catalog.pg_relation_is_publishable('{oid}')\nUNION\nSELECT pubname\n     , pg_get_expr(pr.prqual, c.oid)\n     , (CASE WHEN pr.prattrs IS NOT NULL THEN\n         (SELECT string_agg(attname, ', ')\n           FROM pg_catalog.generate_series(0, pg_catalog.array_upper(pr.prattrs::pg_catalog.int2[], 1)) s,\n                pg_catalog.pg_attribute\n          WHERE attrelid = pr.prrelid AND attnum = prattrs[s])\n        ELSE NULL END) FROM pg_catalog.pg_publication p\n     JOIN pg_catalog.pg_publication_rel pr ON p.oid = pr.prpubid\n     JOIN pg_catalog.pg_class c ON c.oid = pr.prrelid\nWHERE pr.prrelid = '{oid}'\nUNION\nSELECT pubname\n     , NULL\n     , NULL\nFROM pg_catalog.pg_publication p\nWHERE p.puballtables AND pg_catalog.pg_relation_is_publishable('{oid}')\nORDER BY 1;"
    );
    let rows = ok(&db, &mut s, &footer).await;
    assert_eq!(column(&rows), ["pub_every", "pub_j"], "{rows:?}");
}

/// The walsender: `START_REPLICATION` streams a published table's changes
/// as pgoutput, leaves an unpublished table out, takes the consumer's
/// confirmation and ends at its `CopyDone`.
#[cfg(feature = "logical_replication")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pgoutput_streams_a_publication() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE wal_a (id INT PRIMARY KEY, v TEXT)").await;
    ok(&db, &mut s, "CREATE TABLE wal_b (id INT PRIMARY KEY, v TEXT)").await;
    ok(&db, &mut s, "CREATE PUBLICATION frt_pub FOR TABLE wal_a").await;
    let made = ok(&db, &mut s, "CREATE_REPLICATION_SLOT frt_out_slot LOGICAL pgoutput").await;
    assert_eq!(made[0][0].as_deref(), Some("frt_out_slot"));
    assert_eq!(made[0][3].as_deref(), Some("pgoutput"));
    assert_eq!(ok(&db, &mut s, "IDENTIFY_SYSTEM").await[0].len(), 4);
    ok(&db, &mut s, "INSERT INTO wal_b (id, v) VALUES (1, 'not published')").await;
    ok(&db, &mut s, "INSERT INTO wal_a (id, v) VALUES (1, 'one')").await;
    ok(&db, &mut s, "DELETE FROM wal_a WHERE id = 1").await;

    let Session { state, server, client } = &mut s;
    let serve = async {
        Box::pin(handle_simple_query(
            &db,
            state,
            server,
            "START_REPLICATION SLOT frt_out_slot LOGICAL 0/0 (proto_version '1', publication_names 'frt_pub')",
        ))
        .await
        .unwrap();
    };
    let consume = async {
        let (kind, _) = frame(client).await;
        assert_eq!(kind, b'W', "CopyBothResponse opens the stream");
        // Two transactions over wal_a: B R I C, then B D C.
        let mut kinds = Vec::new();
        let mut last_end = 0u64;
        while kinds.len() < 7 {
            let (kind, body) = frame(client).await;
            assert_eq!(kind, b'd');
            if body[0] == b'k' {
                continue;
            }
            assert_eq!(body[0], b'w');
            last_end = u64::from_be_bytes(body[9..17].try_into().unwrap());
            let message = &body[25..];
            if message[0] == b'R' {
                assert!(message.windows(6).any(|w| w == b"wal_a\0"), "the relation is wal_a");
            }
            if message[0] == b'I' {
                assert!(message.windows(3).any(|w| w == b"one"), "the inserted value travels");
            }
            kinds.push(message[0]);
        }
        assert_eq!(kinds, *b"BRICBDC");
        // Confirm everything, then end the copy.
        let mut status = vec![b'r'];
        for _ in 0..3 {
            status.extend_from_slice(&last_end.to_be_bytes());
        }
        status.extend_from_slice(&0i64.to_be_bytes());
        status.push(0);
        let mut out = vec![b'd'];
        out.extend_from_slice(&((status.len() + 4) as u32).to_be_bytes());
        out.extend_from_slice(&status);
        out.extend_from_slice(&[b'c', 0, 0, 0, 4]);
        client.write_all(&out).await.unwrap();
        loop {
            let (kind, _) = frame(client).await;
            if kind == b'Z' {
                break;
            }
        }
    };
    tokio::join!(serve, consume);

    // Confirmed: the slot holds nothing more.
    let slot = crate::core::cdc::slot(db.id, "frt_out_slot").expect("the slot");
    assert!(slot.pending(0, 10).unwrap().is_empty());
    assert!(!slot.streaming.load(Ordering::Relaxed));
    ok(&db, &mut s, "DROP_REPLICATION_SLOT frt_out_slot").await;
}

/// The walsender sends a `regclass` as its name in the slot's database, under
/// the type's own oid, whatever another database's catalogue was read for.
#[cfg(feature = "logical_replication")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pgoutput_sends_an_object_identifier_as_its_name() {
    let (db, other) = (db().await, db().await);
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE wal_named (id INT)").await;
    ok(&db, &mut s, "CREATE TABLE wal_regs (c REGCLASS PRIMARY KEY, t REGTYPE)").await;
    ok(&db, &mut s, "CREATE PUBLICATION frt_reg_pub FOR TABLE wal_regs").await;
    ok(&db, &mut s, "CREATE_REPLICATION_SLOT frt_reg_slot LOGICAL pgoutput").await;
    ok(&db, &mut s, "INSERT INTO wal_regs VALUES ('wal_named', 'int4')").await;
    ok(&db, &mut s, "DELETE FROM wal_regs WHERE t = 23").await;
    ok(&other, &mut session(&other), "SELECT relname FROM pg_class WHERE relname = 'none'").await;

    let Session { state, server, client } = &mut s;
    let serve = async {
        let start = "START_REPLICATION SLOT frt_reg_slot LOGICAL 0/0 (proto_version '1', publication_names 'frt_reg_pub')";
        Box::pin(handle_simple_query(&db, state, server, start)).await.unwrap();
    };
    let consume = async {
        assert_eq!(frame(client).await.0, b'W');
        let mut messages = Vec::new();
        while messages.len() < 7 {
            let (kind, body) = frame(client).await;
            assert_eq!(kind, b'd');
            if body[0] == b'w' {
                messages.push(body[25..].to_vec());
            }
        }
        client.write_all(&[b'c', 0, 0, 0, 4]).await.unwrap();
        while frame(client).await.0 != b'Z' {}
        messages
    };
    let ((), messages) = tokio::join!(serve, consume);
    let of = |tag: u8| messages.iter().find(|m| m[0] == tag).unwrap_or_else(|| panic!("no {}", char::from(tag)));
    for (column, oid) in [(&b"c\0"[..], 2205u32), (&b"t\0"[..], 2206)] {
        let told = [column, &oid.to_be_bytes()].concat();
        assert!(of(b'R').windows(told.len()).any(|w| w == told), "{oid}");
    }
    let text = |value: &str| [&b"t"[..], &(value.len() as i32).to_be_bytes(), value.as_bytes()].concat();
    let row = [&b"N"[..], &2i16.to_be_bytes(), text("wal_named").as_slice(), text("integer").as_slice()].concat();
    assert_eq!(of(b'I')[5..], row[..]);
    let key = [&b"K"[..], &2i16.to_be_bytes(), text("wal_named").as_slice(), b"n"].concat();
    assert_eq!(of(b'D')[5..], key[..]);
    ok(&db, &mut s, "DROP_REPLICATION_SLOT frt_reg_slot").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_range_key_of_several_columns_routes_and_prunes_as_a_row() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE sales (y INT NOT NULL, m INT NOT NULL, amount INT, PRIMARY KEY (y, m, amount)) PARTITION BY RANGE (y, m)").await;
    ok(&db, &mut s, "CREATE TABLE s2025 PARTITION OF sales FOR VALUES FROM (2025, MINVALUE) TO (2026, MINVALUE)").await;
    ok(&db, &mut s, "CREATE TABLE s26a PARTITION OF sales FOR VALUES FROM (2026, 1) TO (2026, 7)").await;
    ok(&db, &mut s, "CREATE TABLE s26b PARTITION OF sales FOR VALUES FROM (2026, 7) TO (2027, MINVALUE)").await;
    // Rows go by the pair, compared as a row: (2026, 6) before (2026, 7).
    ok(&db, &mut s, "INSERT INTO sales VALUES (2025, 12, 1), (2026, 6, 2), (2026, 7, 3), (2026, 12, 4)").await;
    // A key column left to its default (here none, so NULL) is no range's.
    ok(&db, &mut s, "CREATE TABLE s_rest PARTITION OF sales DEFAULT").await;
    ok(&db, &mut s, "INSERT INTO sales (y, m, amount) VALUES (2024, 3, 5)").await;
    let where_is = async |s: &mut _| {
        column(
            &ok(
                &db,
                s,
                "SELECT 'a:' || amount FROM s2025 UNION ALL SELECT 'b:' || amount FROM s26a UNION ALL \
                 SELECT 'c:' || amount FROM s26b UNION ALL SELECT 'd:' || amount FROM s_rest ORDER BY 1",
            )
            .await,
        )
    };
    assert_eq!(where_is(&mut s).await, ["a:1", "b:2", "c:3", "c:4", "d:5"]);
    // Computed key values route as their stored values.
    ok(&db, &mut s, "INSERT INTO sales VALUES (2025 + 1, 3 * 2, 6)").await;
    assert_eq!(column(&ok(&db, &mut s, "SELECT amount FROM s26a ORDER BY 1").await), ["2", "6"]);
    // Reads through the parent: whole, by the pair, by the first column.
    assert_eq!(one(&db, &mut s, "SELECT COUNT(*) FROM sales").await, "6");
    assert_eq!(column(&ok(&db, &mut s, "SELECT amount FROM sales WHERE y = 2026 AND m = 7").await), ["3"]);
    assert_eq!(column(&ok(&db, &mut s, "SELECT amount FROM sales WHERE y = 2026 ORDER BY 1").await), ["2", "3", "4", "6"]);
    assert_eq!(column(&ok(&db, &mut s, "SELECT amount FROM sales WHERE m = 12 ORDER BY 1").await), ["1", "4"]);
    // An update of either key column moves the row.
    ok(&db, &mut s, "UPDATE sales SET m = 8 WHERE amount = 2").await;
    assert_eq!(where_is(&mut s).await, ["a:1", "b:6", "c:2", "c:3", "c:4", "d:5"]);
    // Overlap is judged as rows: (2026, 6)..(2026, 8) meets s26a and s26b.
    let e = q(&db, &mut s, "CREATE TABLE bad PARTITION OF sales FOR VALUES FROM (2026, 6) TO (2026, 8)").await.expect_err("overlap");
    assert_eq!(sqlstate_of(&e), "42P17", "{e}");
    // One value a column, and nothing after MINVALUE but MINVALUE.
    let e = q(&db, &mut s, "CREATE TABLE bad PARTITION OF sales FOR VALUES FROM (2030) TO (2031)").await.expect_err("arity");
    assert_eq!(sqlstate_of(&e), "42P16", "{e}");
    let e = q(&db, &mut s, "CREATE TABLE bad PARTITION OF sales FOR VALUES FROM (MINVALUE, 1) TO (2020, 1)").await.expect_err("minvalue");
    assert_eq!(sqlstate_of(&e), "42P16", "{e}");
    let e = q(&db, &mut s, "CREATE TABLE bad PARTITION OF sales FOR VALUES FROM (2030, 5) TO (2030, 5)").await.expect_err("empty");
    assert_eq!(sqlstate_of(&e), "42P17", "{e}");
    // A unique key must hold every key column.
    let e = q(&db, &mut s, "CREATE UNIQUE INDEX sales_y ON sales (y, amount)").await.expect_err("unique without m");
    assert_eq!(sqlstate_of(&e), "0A000", "{e}");
    let e = q(&db, &mut s, "ALTER TABLE sales DROP COLUMN m").await.expect_err("key column");
    assert_eq!(sqlstate_of(&e), "0A000", "{e}");
    // Attach checks every row against the pair.
    ok(&db, &mut s, "CREATE TABLE s27 (y INT NOT NULL, m INT NOT NULL, amount INT, PRIMARY KEY (y, m, amount))").await;
    ok(&db, &mut s, "INSERT INTO s27 VALUES (2027, 2, 7)").await;
    ok(&db, &mut s, "DROP TABLE s_rest").await;
    let e = q(&db, &mut s, "ALTER TABLE sales ATTACH PARTITION s27 FOR VALUES FROM (2027, 3) TO (2028, MINVALUE)")
        .await
        .expect_err("a row below the bound");
    assert_eq!(sqlstate_of(&e), "23514", "{e}");
    ok(&db, &mut s, "ALTER TABLE sales ATTACH PARTITION s27 FOR VALUES FROM (2027, MINVALUE) TO (2028, MINVALUE)").await;
    assert_eq!(column(&ok(&db, &mut s, "SELECT amount FROM sales WHERE y = 2027").await), ["7"]);
    // No partition: both values in the refusal.
    let e = q(&db, &mut s, "INSERT INTO sales VALUES (2030, 1, 8)").await.expect_err("no partition");
    assert_eq!(sqlstate_of(&e), "23514", "{e}");
    assert!(e.to_string().contains("(\"y\", \"m\") is ('2030', '1')"), "{e}");
    // LIST takes one column, as in PostgreSQL.
    let e = q(&db, &mut s, "CREATE TABLE l (a INT, b INT) PARTITION BY LIST (a, b)").await.expect_err("list of two");
    assert_eq!(sqlstate_of(&e), "42P16", "{e}");
}

/// The documented point of a restore and of a backup's check reaches the
/// statement as it is written. Rewritten as a cast on the way, `AT TIME '…'`
/// was refused as an `AT` without a value.
#[cfg(feature = "s3_backup")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_restore_to_a_time_is_read_over_the_wire() {
    let db = db().await;
    let mut s = session(&db);
    let dir = tempfile::tempdir().unwrap();
    let to = dir.path().join("restored");
    for point in ["TIME '2001-08-20 10:00:00'", "TIMESTAMP '2001-08-20T10:00:00Z'", "time '2001-08-20T10:00:00Z'"] {
        for sql in [
            format!("RESTORE DATABASE TO '{}' AT {point}", to.display()),
            format!("VERIFY BACKUP AT {point}"),
        ] {
            // No test's backup has a snapshot that old, where one is
            // configured at all: refused for that, past the parser.
            let e = q(&db, &mut s, &sql).await.expect_err(&sql);
            assert!(!e.contains("AT needs") && !e.contains("syntax"), "{sql}: {e}");
        }
    }
}
