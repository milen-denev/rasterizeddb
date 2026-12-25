//! `Embedded::database`: statements run in this process with no socket,
//! answered as a `Client`'s are. One test fn: one engine per process.

use rasterizeddb_embedded::{Builder, EmbeddedDatabase};

fn builder(dir: &std::path::Path) -> Builder {
    let b = Builder::open(dir).worker_threads(2);
    // Off unix the endpoint is a loopback port, which needs a password.
    if cfg!(unix) { b } else { b.password("app", "embedded-test-password") }
}

async fn count(db: &EmbeddedDatabase, sql: &str) -> i64 {
    let rows = db.run(sql).await.unwrap();
    assert_eq!(rows.len(), 1, "{sql}");
    rows.iter().next().unwrap().get::<i64>(0).unwrap()
}

// A current-thread runtime on purpose: the statements must run on the
// engine's own runtime, never on the caller's (whose `block_in_place` would
// panic here, and whose 2 MiB stacks are too small).
#[tokio::test(flavor = "current_thread")]
async fn direct_statements_answer_as_the_client_does() {
    let dir = tempfile::tempdir().unwrap();
    let engine = builder(dir.path()).start().await.unwrap();
    let db = engine.database().await.unwrap();

    db.run("CREATE TABLE notes (id BIGINT, body TEXT, score DOUBLE, PRIMARY KEY (id))").await.unwrap();
    for i in 1..=20i64 {
        let n = db
            .exec("INSERT INTO notes VALUES ($1, $2, $3)", &[&i, &format!("it's {i}"), &(i as f64 / 2.0)])
            .await
            .unwrap();
        assert_eq!(n, 1);
    }
    assert_eq!(count(&db, "SELECT COUNT(*) FROM notes").await, 20);

    // Values round-trip, quotes included.
    let rows = db.query_with("SELECT body, score FROM notes WHERE id = $1", &[&7i64]).await.unwrap();
    let row = rows.iter().next().unwrap();
    assert_eq!(row.get::<String>(0).unwrap(), "it's 7");
    assert_eq!(row.get::<f64>(1).unwrap(), 3.5);

    // The parts of a WITH read what was there before it, and the last that
    // changes a row and is read by none is the first to, as over a server.
    db.run("CREATE TABLE stock (id BIGINT PRIMARY KEY, v BIGINT)").await.unwrap();
    db.run("INSERT INTO stock VALUES (1, 0), (2, 0)").await.unwrap();
    for (sql, answer) in [
        ("WITH a AS (UPDATE stock SET v = v + 1 WHERE id = 1 RETURNING v), b AS (SELECT max(v) AS m FROM stock) SELECT a.v * 10 + b.m FROM a, b", 10),
        ("WITH a AS (UPDATE stock SET v = 10 WHERE id = 1), b AS (UPDATE stock SET v = 20 WHERE id = 1) SELECT v FROM stock WHERE id = 1", 1),
        ("SELECT v FROM stock WHERE id = 1", 20),
        ("WITH a AS (INSERT INTO stock VALUES (3, 3) RETURNING id) SELECT count(*) FROM stock", 2),
        ("WITH a AS (DELETE FROM stock WHERE id = 3 RETURNING id) UPDATE stock SET v = (SELECT count(*) FROM stock) WHERE id = 2 RETURNING v", 3),
        ("SELECT count(*) FROM stock", 2),
    ] {
        assert_eq!(count(&db, sql).await, answer, "{sql}");
    }
    let changed = db
        .exec("WITH a AS (DELETE FROM stock WHERE id = $1 RETURNING id) UPDATE stock SET v = (SELECT count(*) FROM stock)", &[&1i64])
        .await
        .unwrap();
    // The statement after the WITH changes the row first, which then stays.
    assert_eq!((changed, count(&db, "SELECT sum(v)::bigint FROM stock").await), (2, 4));

    // The same answer a client over the endpoint gets.
    let client = engine.connect().await.unwrap();
    let sql = "SELECT id, body FROM notes WHERE id >= 5 AND id < 9 ORDER BY id";
    let direct: Vec<(i64, String)> =
        db.run(sql).await.unwrap().iter().map(|r| (r.get(0).unwrap(), r.get(1).unwrap())).collect();
    let socket: Vec<(i64, String)> =
        client.run(sql).await.unwrap().iter().map(|r| (r.get(0).unwrap(), r.get(1).unwrap())).collect();
    assert_eq!(direct, socket);
    assert_eq!(direct.len(), 4);

    // Errors come back as the client's, with their SQLSTATE.
    let dup = db.exec("INSERT INTO notes VALUES ($1, 'again', 0)", &[&1i64]).await.unwrap_err();
    assert!(dup.to_string().contains("23505"), "{dup}");
    let missing = db.run("SELECT * FROM nowhere").await.unwrap_err();
    assert!(missing.to_string().contains("42P01"), "{missing}");

    // A transaction holds the session: rolled back, nothing stays.
    db.run("BEGIN").await.unwrap();
    db.exec("DELETE FROM notes WHERE id <= $1", &[&10i64]).await.unwrap();
    assert_eq!(count(&db, "SELECT COUNT(*) FROM notes").await, 10);
    db.run("ROLLBACK").await.unwrap();
    assert_eq!(count(&db, "SELECT COUNT(*) FROM notes").await, 20);

    // Committed, it stays, and another session sees it.
    db.run("BEGIN").await.unwrap();
    db.exec("UPDATE notes SET body = $1 WHERE id = $2", &[&"changed", &3i64]).await.unwrap();
    db.run("COMMIT").await.unwrap();
    let other = engine.database().await.unwrap();
    let rows = other.query_with("SELECT body FROM notes WHERE id = $1", &[&3i64]).await.unwrap();
    assert_eq!(rows.iter().next().unwrap().get::<String>(0).unwrap(), "changed");

    // Two sessions at once, from two tasks.
    let a = tokio::spawn(async move {
        for i in 100..150i64 {
            db.exec("INSERT INTO notes VALUES ($1, 'a', 0)", &[&i]).await.unwrap();
        }
        db
    });
    for i in 200..250i64 {
        other.exec("INSERT INTO notes VALUES ($1, 'b', 0)", &[&i]).await.unwrap();
    }
    let db = a.await.unwrap();
    assert_eq!(count(&db, "SELECT COUNT(*) FROM notes").await, 120);

    // A session dropped inside an open block rolls it back: its row locks
    // go, so a write to a row it deleted succeeds, and the rows stay.
    let doomed = engine.database().await.unwrap();
    doomed.run("BEGIN").await.unwrap();
    doomed.run("DELETE FROM notes").await.unwrap();
    drop(doomed);
    let mut updated = Err(String::new());
    for _ in 0..100 {
        updated = db
            .exec("UPDATE notes SET body = $1 WHERE id = $2", &[&"after", &249i64])
            .await
            .map_err(|e| e.to_string());
        if updated.is_ok() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert_eq!(updated, Ok(1));
    assert_eq!(count(&db, "SELECT COUNT(*) FROM notes").await, 120);

    drop((db, other, client));
    engine.shutdown().await.unwrap();

    // What the direct sessions wrote is in the directory.
    let engine = builder(dir.path()).start().await.unwrap();
    let db = engine.database().await.unwrap();
    assert_eq!(count(&db, "SELECT COUNT(*) FROM notes").await, 120);
    drop(db);
    engine.shutdown().await.unwrap();
}
