//! `VERIFY LEDGER` said `TAMPERED` of ledgers nobody had touched: beside
//! writers (the rows were read before the chain, so what was committed in
//! between was called missing), of a branch, and of a database made under the
//! name of a dropped one. And it said `OK` of a versioned ledger table whose
//! history an `ALTER TABLE … ADD COLUMN` had dropped.

use rasterizeddb_embedded::client::SimpleSession;
use rasterizeddb_embedded::{Builder, Client, Embedded, Options};

async fn lines(c: &Client, sql: &str) -> Vec<String> {
    let rows = c.query(sql, &[]).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    rows.iter().filter_map(|r| r.get::<Option<String>>(0).unwrap()).collect()
}

async fn run(c: &Client, sql: &str) {
    c.execute(sql, &[]).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
}

/// On a connection of its own, where a transaction may be opened by its text.
async fn say(s: &SimpleSession, sql: &str) {
    s.query(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
}

/// `VERIFY LEDGER` finds nothing: neither tampering nor versions gone.
async fn intact(c: &Client, when: &str) {
    let said = lines(c, "VERIFY LEDGER").await;
    let wrong = |l: &String| !l.starts_with("OK") && !l.starts_with("WARNING   no anchors");
    assert!(said.iter().any(|l| l.starts_with("OK")) && !said.iter().any(wrong), "{when}: {said:#?}");
}

/// One engine runs in a process at a time: each test holds this to its end.
static ENGINE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

async fn open(data: &std::path::Path) -> Embedded {
    // Once for a process, which runs every test here.
    static INSTALLED: std::sync::Once = std::sync::Once::new();
    INSTALLED.call_once(|| rasterizeddb_enterprise::install_always().unwrap());
    Builder::open(data).worker_threads(4).password("admin", "adminpw").start().await.unwrap()
}

async fn connect(db: &Embedded, database: &str) -> Client {
    db.connect_with(Options { database: Some(database.to_string()), ..db.options() }).await.unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn beside_writers_and_an_open_transaction() {
    let _turn = ENGINE.lock().await;
    let root = tempfile::tempdir().unwrap();
    let db = open(&root.path().join("data")).await;
    let admin = db.connect().await.unwrap();
    run(&admin, "CREATE LEDGER TABLE m (id BIGINT NOT NULL, v TEXT) VERSIONED NO DELETE UNTIL 0 SECONDS AFTER INSERT").await;
    run(&admin, "INSERT INTO m (id, v) VALUES (0, 'first')").await;
    // One that runs across every check.
    let open_one = db.connect().await.unwrap().simple_session().await.unwrap();
    for sql in ["BEGIN", "INSERT INTO m (id, v) VALUES (-1, 'open')", "UPDATE m SET v = 'later' WHERE id = 0"] {
        say(&open_one, sql).await;
    }
    let mut writers = Vec::new();
    for w in 1..4i64 {
        let c = db.connect().await.unwrap().simple_session().await.unwrap();
        writers.push(tokio::spawn(async move {
            for n in 0..150 {
                let id = w * 1000 + n;
                say(&c, "BEGIN").await;
                say(&c, &format!("INSERT INTO m (id, v) VALUES ({id}, 'a')")).await;
                say(&c, "SAVEPOINT s").await;
                say(&c, &format!("UPDATE m SET v = 'b' WHERE id = {id}")).await;
                say(&c, if n % 2 == 0 { "RELEASE SAVEPOINT s" } else { "ROLLBACK TO SAVEPOINT s" }).await;
                if n % 3 == 2 {
                    say(&c, &format!("DELETE FROM m WHERE id = {}", id - 1)).await;
                }
                say(&c, if n % 7 == 6 { "ROLLBACK" } else { "COMMIT" }).await;
            }
        }));
    }
    while !writers.iter().all(|w| w.is_finished()) {
        intact(&admin, "beside writers").await;
    }
    for w in writers {
        w.await.unwrap();
    }
    say(&open_one, "COMMIT").await;
    intact(&admin, "once they are done").await;
    drop((admin, open_one));
    db.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn branches_and_a_name_used_again() {
    let _turn = ENGINE.lock().await;
    let root = tempfile::tempdir().unwrap();
    let db = open(&root.path().join("data")).await;
    let admin = db.connect().await.unwrap();
    let table = "CREATE LEDGER TABLE l (id BIGINT NOT NULL) NO DELETE UNTIL 0 SECONDS AFTER INSERT";
    run(&admin, "CREATE DATABASE one").await;
    let one = connect(&db, "one").await;
    run(&one, table).await;
    run(&one, "INSERT INTO l (id) VALUES (1), (2)").await;
    run(&admin, "CREATE BRANCH side FROM one").await;
    let side = connect(&db, "side").await;
    intact(&side, "a new branch").await;
    // Each goes on in a chain of its own.
    run(&side, "INSERT INTO l (id) VALUES (3)").await;
    run(&one, "INSERT INTO l (id) VALUES (4)").await;
    intact(&side, "the branch").await;
    intact(&one, "its parent").await;
    drop((one, side));

    run(&admin, "DROP BRANCH side").await;
    run(&admin, "CREATE DATABASE side").await;
    let side = connect(&db, "side").await;
    run(&side, table).await;
    run(&side, "INSERT INTO l (id) VALUES (5)").await;
    intact(&side, "under the name of a dropped one").await;
    drop((admin, side));
    db.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_column_added_keeps_the_history() {
    let _turn = ENGINE.lock().await;
    let root = tempfile::tempdir().unwrap();
    let db = open(&root.path().join("data")).await;
    let admin = db.connect().await.unwrap();
    run(&admin, "CREATE LEDGER TABLE h (id BIGINT NOT NULL, v TEXT) VERSIONED NO DELETE UNTIL 0 SECONDS AFTER INSERT").await;
    run(&admin, "INSERT INTO h (id, v) VALUES (1, 'one'), (2, 'gone')").await;
    run(&admin, "UPDATE h SET v = 'two' WHERE id = 1").await;
    let block = admin.simple_session().await.unwrap();
    for sql in ["BEGIN", "UPDATE h SET v = 'never' WHERE id = 1", "ROLLBACK"] {
        say(&block, sql).await;
    }
    drop(block);
    run(&admin, "DELETE FROM h WHERE id = 2").await;
    intact(&admin, "before").await;
    run(&admin, "ALTER TABLE h ADD COLUMN extra TEXT").await;
    // A version gone is a WARNING, which this takes for a fault.
    intact(&admin, "after ADD COLUMN").await;
    run(&admin, "UPDATE h SET extra = 'x' WHERE id = 1").await;
    intact(&admin, "after a write with it").await;
    assert_eq!(lines(&admin, "SELECT v FROM h").await, ["two"]);
    drop(admin);
    db.shutdown().await.unwrap();
}
