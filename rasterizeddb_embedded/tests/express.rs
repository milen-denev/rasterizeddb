//! The express point lane (`core::rql::express`): a point read by a unique
//! key answered on the caller's thread, with the same bytes the statement
//! path gives. One test fn: one engine per process, and the lane's knob and
//! counters are process-wide.

use std::sync::atomic::Ordering;

use rasterizeddb_client::ToSql;
use rasterizeddb_core::core::rql::express::{ANSWERED, left_report, set_enabled};
use rasterizeddb_embedded::{Builder, EmbeddedDatabase};

fn builder(dir: &std::path::Path) -> Builder {
    let b = Builder::open(dir).worker_threads(2);
    if cfg!(unix) { b } else { b.password("app", "embedded-test-password") }
}

/// Whether the lane can answer here. It reads a table's files through
/// their mappings, and Windows maps no table file (`file_sync::MAPS_FILES`):
/// there every read is the statement path's, and what is checked is that
/// its answers are the same with the lane's knob on.
const LANE_SERVES: bool = cfg!(not(windows));

/// Every cell of every row, as tag and raw bytes.
type Cells = Vec<Vec<(Option<u8>, Option<Vec<u8>>)>>;

async fn cells(db: &EmbeddedDatabase, sql: &str, params: &[&dyn ToSql]) -> Cells {
    let rows = db.query_with(sql, params).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    rows.iter()
        .map(|r| (0..r.len()).map(|i| (r.tag(i), r.raw(i).map(<[u8]>::to_vec))).collect())
        .collect()
}

/// Runs a statement often enough to be learned, then with the lane off and
/// on: the same cells both ways. Returns how many runs the lane answered.
async fn both_ways(db: &EmbeddedDatabase, sql: &str, params: &[&dyn ToSql]) -> (Cells, u64) {
    set_enabled(false);
    let mut off = Cells::new();
    for _ in 0..8 {
        off = cells(db, sql, params).await;
    }
    set_enabled(true);
    let before = ANSWERED.load(Ordering::Relaxed);
    let mut on = Cells::new();
    for _ in 0..4 {
        on = cells(db, sql, params).await;
        assert_eq!(on, off, "{sql}: the lane's answer differs from the statement path's");
    }
    (on, ANSWERED.load(Ordering::Relaxed) - before)
}

async fn answered(db: &EmbeddedDatabase, sql: &str, params: &[&dyn ToSql]) -> Cells {
    let (cells, n) = both_ways(db, sql, params).await;
    assert!(n >= 4 || !LANE_SERVES, "{sql}: the lane answered {n} of 4 runs ({})", left_report());
    cells
}

async fn declined(db: &EmbeddedDatabase, sql: &str, params: &[&dyn ToSql]) -> Cells {
    let (cells, n) = both_ways(db, sql, params).await;
    assert_eq!(n, 0, "{sql}: the lane answered a statement it must leave");
    cells
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn express_points_answer_as_the_statement_path_does() {
    let dir = tempfile::tempdir().unwrap();
    let engine = builder(dir.path()).start().await.unwrap();
    let db = engine.database().await.unwrap();

    db.run("CREATE TABLE notes (id BIGINT, body TEXT, score DOUBLE, flag BOOLEAN, n INTEGER, PRIMARY KEY (id))")
        .await
        .unwrap();
    for i in 1..=200i64 {
        let body = if i % 7 == 0 { None } else { Some(format!("it's {i} \u{00e9}")) };
        let n = if i % 5 == 0 { None } else { Some(i as i32 * 3) };
        db.exec("INSERT INTO notes VALUES ($1, $2, $3, $4, $5)", &[&i, &body, &(i as f64 / 2.0), &(i % 2 == 0), &n])
            .await
            .unwrap();
    }

    // A statement is learned from runs whose values differ, so each is run
    // over a spread of keys before anything is asked of the lane.
    for sql in [
        "SELECT * FROM notes WHERE id = $1",
        "SELECT body, id FROM notes WHERE id = $1",
        "SELECT score FROM notes WHERE id = $1",
        "SELECT n, flag, score, body, id FROM notes WHERE id = $1 LIMIT 1",
        "SELECT body, n FROM notes WHERE id = $1",
    ] {
        for id in 20..60i64 {
            db.query_with(sql, &[&id]).await.unwrap();
        }
    }

    // Hits, misses, NULL cells, every projection order.
    for id in [1i64, 7, 35, 70, 199, 200] {
        let all = answered(&db, "SELECT * FROM notes WHERE id = $1", &[&id]).await;
        assert_eq!(all.len(), 1, "id {id}");
        let some = answered(&db, "SELECT body, id FROM notes WHERE id = $1", &[&id]).await;
        assert_eq!(some[0].len(), 2);
        answered(&db, "SELECT score FROM notes WHERE id = $1", &[&id]).await;
        answered(&db, "SELECT n, flag, score, body, id FROM notes WHERE id = $1 LIMIT 1", &[&id]).await;
    }
    for id in [0i64, 201, i64::MAX] {
        assert!(answered(&db, "SELECT * FROM notes WHERE id = $1", &[&id]).await.is_empty(), "id {id}");
    }
    // A signed value is never a learned one: the statement path's.
    for id in [-1i64, i64::MIN] {
        assert!(declined(&db, "SELECT * FROM notes WHERE id = $1", &[&id]).await.is_empty(), "id {id}");
    }

    // What the lane leaves to the statement path still answers the same.
    declined(&db, "SELECT COUNT(*) FROM notes WHERE id = $1", &[&7i64]).await;
    declined(&db, "SELECT id + 1 FROM notes WHERE id = $1", &[&7i64]).await;
    declined(&db, "SELECT * FROM notes WHERE id = $1 OR id = $2", &[&7i64, &8i64]).await;
    declined(&db, "SELECT * FROM notes WHERE id = $1 FOR UPDATE", &[&7i64]).await;
    declined(&db, "SELECT * FROM notes WHERE id > $1 ORDER BY id LIMIT 1", &[&7i64]).await;

    // A text key and a composite key.
    db.run("CREATE TABLE tags (name TEXT, weight INTEGER, PRIMARY KEY (name))").await.unwrap();
    db.run("CREATE TABLE pairs (a INTEGER, b BIGINT, v TEXT, PRIMARY KEY (a, b))").await.unwrap();
    for i in 0..50i32 {
        db.exec("INSERT INTO tags VALUES ($1, $2)", &[&format!("tag-{i}"), &i]).await.unwrap();
        db.exec("INSERT INTO pairs VALUES ($1, $2, $3)", &[&(i % 5), &(i as i64), &format!("v{i}")]).await.unwrap();
    }
    let (t, _) = both_ways(&db, "SELECT weight FROM tags WHERE name = $1", &[&"tag-17"]).await;
    assert_eq!(t.len(), 1);
    let (t, _) = both_ways(&db, "SELECT weight FROM tags WHERE name = $1", &[&"it's"]).await;
    assert!(t.is_empty());
    let (p, _) = both_ways(&db, "SELECT v FROM pairs WHERE a = $1 AND b = $2", &[&2i32, &17i64]).await;
    assert_eq!(p.len(), 1);
    let (p, _) = both_ways(&db, "SELECT v FROM pairs WHERE b = $1 AND a = $2", &[&17i64, &2i32]).await;
    assert_eq!(p.len(), 1);
    let (p, _) = both_ways(&db, "SELECT v FROM pairs WHERE a = $1 AND b = $2", &[&3i32, &17i64]).await;
    assert!(p.is_empty());

    // Writes are seen at once: updated, deleted, inserted, rolled back.
    let q = "SELECT body, n FROM notes WHERE id = $1";
    let before = answered(&db, q, &[&11i64]).await;
    db.exec("UPDATE notes SET body = $1, n = $2 WHERE id = $3", &[&"changed", &-5i32, &11i64]).await.unwrap();
    let after = answered(&db, q, &[&11i64]).await;
    assert_ne!(before, after);
    assert_eq!(after[0][0].1.as_deref(), Some(&b"changed"[..]));
    for round in 0..30i32 {
        db.exec("UPDATE notes SET n = $1 WHERE id = $2", &[&round, &11i64]).await.unwrap();
        let rows = db.query_with("SELECT n FROM notes WHERE id = $1", &[&11i64]).await.unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows.iter().next().unwrap().get::<i32>(0).unwrap(), round);
    }
    db.exec("DELETE FROM notes WHERE id = $1", &[&12i64]).await.unwrap();
    assert!(answered(&db, q, &[&12i64]).await.is_empty());
    db.exec("INSERT INTO notes VALUES ($1, 'back', 1.5, true, 4)", &[&12i64]).await.unwrap();
    assert_eq!(answered(&db, q, &[&12i64]).await.len(), 1);

    // While another session holds a snapshot an update writes a new version
    // and a new row is appended: both lie past what was mapped of the
    // table's files when the lane last read them, and both are seen.
    let holder = engine.database().await.unwrap();
    holder.run("BEGIN").await.unwrap();
    holder.run("SELECT COUNT(*) FROM notes").await.unwrap();
    for round in 0..40i32 {
        db.exec("UPDATE notes SET n = $1 WHERE id = $2", &[&(round + 1000), &14i64]).await.unwrap();
        let rows = db.query_with("SELECT n FROM notes WHERE id = $1", &[&14i64]).await.unwrap();
        assert_eq!(rows.len(), 1, "round {round}: {}", left_report());
        assert_eq!(rows.iter().next().unwrap().get::<i32>(0).unwrap(), round + 1000);
        let fresh = 5000 + i64::from(round);
        db.exec("INSERT INTO notes VALUES ($1, 'new', 0.5, false, 1)", &[&fresh]).await.unwrap();
        let rows = db.query_with("SELECT body FROM notes WHERE id = $1", &[&fresh]).await.unwrap();
        assert_eq!(rows.len(), 1, "a row just inserted, round {round}: {}", left_report());
    }
    holder.run("ROLLBACK").await.unwrap();
    drop(holder);

    // Inside a block the statement path answers: it reads the block's own
    // writes, which the lane's snapshot would not.
    db.run("BEGIN").await.unwrap();
    db.exec("UPDATE notes SET body = $1 WHERE id = $2", &[&"mine", &13i64]).await.unwrap();
    let n0 = ANSWERED.load(Ordering::Relaxed);
    let rows = db.query_with("SELECT body FROM notes WHERE id = $1", &[&13i64]).await.unwrap();
    assert_eq!(rows.iter().next().unwrap().get::<String>(0).unwrap(), "mine");
    assert_eq!(ANSWERED.load(Ordering::Relaxed), n0, "the lane ran inside a block");
    // Another session, on the lane, does not see the open block's write.
    let other = engine.database().await.unwrap();
    for _ in 0..12 {
        let rows = other.query_with("SELECT body FROM notes WHERE id = $1", &[&13i64]).await.unwrap();
        assert_ne!(rows.iter().next().unwrap().get::<String>(0).unwrap(), "mine");
    }
    db.run("ROLLBACK").await.unwrap();
    let rows = db.query_with("SELECT body FROM notes WHERE id = $1", &[&13i64]).await.unwrap();
    assert_ne!(rows.iter().next().unwrap().get::<String>(0).unwrap(), "mine");

    // A reshaped table: the learned plan is not used on the new shape.
    db.run("ALTER TABLE notes ADD COLUMN extra TEXT").await.unwrap();
    let wide = both_ways(&db, "SELECT * FROM notes WHERE id = $1", &[&1i64]).await.0;
    assert_eq!(wide[0].len(), 6);
    db.run("ALTER TABLE notes DROP COLUMN score").await.unwrap();
    let narrow = both_ways(&db, "SELECT * FROM notes WHERE id = $1", &[&1i64]).await.0;
    assert_eq!(narrow[0].len(), 5);

    // Dropped and made again under the same name, with another shape.
    db.run("DROP TABLE tags").await.unwrap();
    let gone = db.query_with("SELECT weight FROM tags WHERE name = $1", &[&"tag-17"]).await.unwrap_err();
    assert!(gone.to_string().contains("42P01"), "{gone}");
    db.run("CREATE TABLE tags (name TEXT, weight TEXT, PRIMARY KEY (name))").await.unwrap();
    db.run("INSERT INTO tags VALUES ('tag-17', 'heavy')").await.unwrap();
    let rows = both_ways(&db, "SELECT weight FROM tags WHERE name = $1", &[&"tag-17"]).await.0;
    assert_eq!(rows[0][0].1.as_deref(), Some(&b"heavy"[..]));

    // Readers on the lane beside writers and DDL: every read of a live id
    // sees exactly one row, whose cells belong together.
    set_enabled(true);
    db.run("CREATE TABLE acct (id BIGINT, a BIGINT, b BIGINT, PRIMARY KEY (id))").await.unwrap();
    for i in 0..64i64 {
        db.exec("INSERT INTO acct VALUES ($1, $2, $3)", &[&i, &0i64, &0i64]).await.unwrap();
    }
    let counted = |text: &str| -> u64 {
        rasterizeddb_core::core::query_stats::aggregated()
            .iter()
            .filter(|a| a.query.contains(text))
            .map(|a| a.calls)
            .sum()
    };
    let calls0 = counted("FROM acct WHERE id");
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut readers = Vec::new();
    for t in 0..4i64 {
        let db = engine.database().await.unwrap();
        let stop = stop.clone();
        readers.push(tokio::spawn(async move {
            let mut reads = 0u64;
            let mut i = t;
            while !stop.load(Ordering::Relaxed) {
                i = (i * 31 + 7) % 64;
                let rows = db.query_with("SELECT a, b FROM acct WHERE id = $1", &[&i]).await.unwrap();
                if rows.len() != 1 {
                    let again = db.query_with("SELECT a, b FROM acct WHERE id = $1", &[&i]).await.unwrap().len();
                    let other = db.run(&format!("SELECT a, b FROM acct WHERE id = {i} AND a = a")).await.unwrap().len();
                    panic!("id {i}: {} rows, then {again}, by another statement {other}; reads {reads}; {}", rows.len(), left_report());
                }
                let row = rows.iter().next().unwrap();
                let (a, b) = (row.get::<i64>(0).unwrap(), row.get::<i64>(1).unwrap());
                assert_eq!(a, -b, "id {i}: a torn row");
                reads += 1;
            }
            reads
        }));
    }
    let n0 = ANSWERED.load(Ordering::Relaxed);
    for round in 1..=1500i64 {
        let id = round % 64;
        db.exec("UPDATE acct SET a = $1, b = $2 WHERE id = $3", &[&round, &-round, &id]).await.unwrap();
        if round % 500 == 0 {
            db.run("ALTER TABLE acct ADD COLUMN IF NOT EXISTS pad TEXT").await.unwrap();
            db.run("ALTER TABLE acct DROP COLUMN IF EXISTS pad").await.unwrap();
            db.run("VACUUM acct").await.unwrap();
        }
        // A compaction moves rows: it closes the lane's cells and waits.
        if round % 500 == 250 {
            db.run("VACUUM FULL acct").await.unwrap();
        }
    }
    stop.store(true, Ordering::Relaxed);
    let mut reads = 0;
    for r in readers {
        reads += r.await.unwrap();
    }
    assert!(reads > 0);
    assert!(ANSWERED.load(Ordering::Relaxed) > n0 || !LANE_SERVES, "no concurrent read took the lane");
    // Every read is in the statement log, the lane's with the rest.
    if rasterizeddb_core::core::query_stats::enabled() {
        let calls = counted("FROM acct WHERE id") - calls0;
        assert!(calls >= reads, "{reads} reads, {calls} counted for their statement");
        assert!(
            rasterizeddb_core::core::query_stats::recent(4096).iter().any(|r| r.rows == 1 && r.sql.contains("FROM acct WHERE id")),
            "no lane read among the recent statements"
        );
    }
    a_socket_clients_point_reads_take_the_lane(&engine).await;
}

/// A client on the engine's socket: its learned point reads are the lane's
/// too, answered where the request arrives.
/// (A phase of the one test: a process runs one embedded engine.)
async fn a_socket_clients_point_reads_take_the_lane(engine: &rasterizeddb_embedded::Embedded) {
    let client = engine.connect().await.unwrap();
    client.run("CREATE TABLE sock (id BIGINT, body TEXT, n INTEGER, PRIMARY KEY (id))").await.unwrap();
    for i in 1..=100i64 {
        client.exec("INSERT INTO sock VALUES ($1, $2, $3)", &[&i, &format!("body {i}"), &(i as i32 * 2)]).await.unwrap();
    }
    set_enabled(true);
    let before = ANSWERED.load(Ordering::Relaxed);
    for round in 0..300i64 {
        let i = (round * 37) % 100 + 1;
        let rows = client.query_with("SELECT body, n FROM sock WHERE id = $1", &[&i]).await.unwrap();
        assert_eq!(rows.len(), 1);
        let row = rows.iter().next().unwrap();
        assert_eq!(row.get_text(0).unwrap(), format!("body {i}"));
        assert_eq!(row.get_i64(1).unwrap(), i * 2);
    }
    let took = ANSWERED.load(Ordering::Relaxed) - before;
    assert!(took >= 250 || !LANE_SERVES, "the lane answered {took} of 300 socket reads ({})", left_report());
}
