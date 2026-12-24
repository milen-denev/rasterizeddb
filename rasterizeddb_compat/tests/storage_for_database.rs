//! `STORAGE … FOR DATABASE <name>`: the operator, connected to the default
//! database, gives another database a key/value store of its own (stores and
//! locations are per database, docs/storage-pools.md), and that database's
//! declared partitions move onto it and are still read through their parent.

use rasterizeddb_compat::TestServer;
use tokio_postgres::{Client, NoTls, SimpleQueryMessage};

async fn rows(c: &Client, sql: &str) -> Vec<String> {
    c.simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e:?}"))
        .into_iter()
        .filter_map(|m| match m {
            SimpleQueryMessage::Row(r) => {
                Some((0..r.len()).map(|i| r.get(i).unwrap_or("NULL").to_string()).collect::<Vec<_>>().join("|"))
            }
            _ => None,
        })
        .collect()
}

async fn run(c: &Client, sql: &str) {
    c.simple_query(sql).await.unwrap_or_else(|e| panic!("{sql}: {e:?}"));
}

async fn refused(c: &Client, sql: &str) -> String {
    match c.simple_query(sql).await {
        Ok(_) => panic!("accepted: {sql}"),
        Err(e) => e.code().map(|c| c.code().to_string()).unwrap_or_else(|| format!("no code: {e}")),
    }
}

async fn connect(url: &str) -> Client {
    let (c, conn) = tokio_postgres::connect(url, NoTls).await.unwrap_or_else(|e| panic!("connect {url}: {e}"));
    tokio::spawn(conn);
    c
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_default_database_gives_another_a_store_and_its_partitions_move_there() {
    let root = std::env::temp_dir().join(format!("storage_for_database_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(root.join("kv")).unwrap();
    let server = TestServer::start_file_backed(&root.join("data").to_string_lossy()).await.expect("server");
    let admin = connect(&server.url()).await;
    run(&admin, "CREATE DATABASE q1").await;
    let kv = root.join("kv").to_string_lossy().to_string();
    let added = rows(
        &admin,
        &format!("STORAGE ADD STORE IF NOT EXISTS cold DIRECTORY WITH (PATH = '{kv}', PREFIX = 'q1') FOR DATABASE q1"),
    )
    .await;
    assert!(added[0].contains("'cold' added"), "{added:?}");
    // A directory store signs nothing: no credential advice.
    assert!(!added.iter().any(|l| l.contains("AWS_ACCESS_KEY_ID")), "{added:?}");
    // The store is q1's, not the default database's.
    assert!(rows(&admin, "SHOW STORAGE STORES").await.is_empty());
    assert_eq!(rows(&admin, "SHOW STORAGE STORES FOR DATABASE q1").await.len(), 1);
    assert_eq!(refused(&admin, "SHOW STORAGE STORES FOR DATABASE nope").await, "3D000");

    let q1 = connect(&server.url_for("q1", "rasterized", None)).await;
    let listed = rows(&q1, "SHOW STORAGE STORES").await;
    assert!(listed.len() == 1 && listed[0].starts_with("cold|"), "{listed:?}");
    // Only the default database's superuser reaches another database.
    assert_eq!(
        refused(&q1, &format!("STORAGE ADD STORE x DIRECTORY WITH (PATH = '{kv}', PREFIX = 'x') FOR DATABASE postgres")).await,
        "42501"
    );

    run(&q1, "CREATE TABLE cp (id int, ts timestamp, v text, PRIMARY KEY (id, ts)) PARTITION BY RANGE (ts)").await;
    run(&q1, "CREATE TABLE cp_p202611 PARTITION OF cp FOR VALUES FROM ('2026-11-01') TO ('2026-12-01')").await;
    run(&q1, "CREATE TABLE cp_p202612 PARTITION OF cp FOR VALUES FROM ('2026-12-01') TO ('2027-01-01')").await;
    run(&q1, "CREATE INDEX cp_v ON cp (v)").await;
    run(
        &q1,
        "INSERT INTO cp SELECT g, timestamp '2026-11-01' + g * interval '1 hour', 'v' || (g % 50) \
         FROM generate_series(0, 1400) g",
    )
    .await;
    run(&q1, "STORAGE MOVE TABLE cp_p202611 TO 'kv:cold'").await;
    assert!(
        rows(&q1, "SHOW STORAGE PLACEMENTS").await.iter().any(|r| r.starts_with("cp_p202611|kv:cold|")),
        "the partition is on the store"
    );
    // Read through the parent: every row, the index's filter, a key lookup.
    assert_eq!(rows(&q1, "SELECT count(*) FROM cp").await, vec!["1401"]);
    assert_eq!(rows(&q1, "SELECT count(*) FROM cp WHERE v = 'v7'").await, vec!["28"]);
    assert_eq!(rows(&q1, "SELECT count(*) FROM cp WHERE ts < '2026-11-05'").await, vec!["96"]);
    assert_eq!(
        rows(&q1, "SELECT v FROM cp WHERE id = 30 AND ts = timestamp '2026-11-01' + 30 * interval '1 hour'").await,
        vec!["v30"]
    );
    // A late row through the parent lands on the store.
    run(&q1, "INSERT INTO cp VALUES (99999, '2026-11-15', 'late')").await;
    assert_eq!(rows(&q1, "SELECT count(*) FROM cp_p202611 WHERE v = 'late'").await, vec!["1"]);
    // Retention's end: detached and dropped, its placement goes with it.
    run(&q1, "ALTER TABLE cp DETACH PARTITION cp_p202611").await;
    assert_eq!(rows(&q1, "SELECT count(*) FROM cp").await, vec!["681"]);
    run(&q1, "DROP TABLE cp_p202611").await;
    assert!(!rows(&q1, "SHOW STORAGE PLACEMENTS").await.iter().any(|r| r.starts_with("cp_p202611|")));

    drop((admin, q1));
    drop(server);
    let _ = std::fs::remove_dir_all(&root);
}

/// A table's owner moves it onto its database's store without CREATEROLE;
/// a table it does not own stays the superuser's (or a CREATEROLE role's).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_tables_owner_moves_it_onto_a_store() {
    let root = std::env::temp_dir().join(format!("storage_owner_moves_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(root.join("kv")).unwrap();
    let server = TestServer::start_file_backed(&root.join("data").to_string_lossy()).await.expect("server");
    let admin = connect(&server.url()).await;
    run(&admin, "CREATE ROLE appo LOGIN").await;
    run(&admin, "CREATE DATABASE q2 OWNER appo").await;
    let kv = root.join("kv").to_string_lossy().to_string();
    run(&admin, &format!("STORAGE ADD STORE cold DIRECTORY WITH (PATH = '{kv}', PREFIX = 'q2') FOR DATABASE q2")).await;

    let q2_admin = connect(&server.url_for("q2", "rasterized", None)).await;
    run(&q2_admin, "CREATE TABLE theirs (id INT PRIMARY KEY)").await;
    let appo = connect(&server.url_for("q2", "appo", None)).await;
    assert_eq!(
        rows(&appo, "SELECT rolsuper::text || rolcreaterole::text FROM pg_roles WHERE rolname = current_user").await,
        vec!["falsefalse"]
    );
    run(&appo, "CREATE TABLE ev (id INT, ts TIMESTAMP, PRIMARY KEY (id, ts)) PARTITION BY RANGE (ts)").await;
    run(&appo, "CREATE TABLE ev_p1 PARTITION OF ev FOR VALUES FROM ('2026-11-01') TO ('2026-12-01')").await;
    run(&appo, "INSERT INTO ev VALUES (1, '2026-11-02')").await;
    assert!(!rows(&appo, "SHOW STORAGE TABLES").await.is_empty());
    run(&appo, "STORAGE MOVE TABLE ev_p1 TO 'kv:cold'").await;
    assert_eq!(rows(&appo, "SELECT count(*) FROM ev").await, vec!["1"]);
    assert_eq!(refused(&appo, "STORAGE MOVE TABLE theirs TO 'kv:cold'").await, "42501");
    // Adding a store stays the operator's.
    assert_eq!(
        refused(&appo, &format!("STORAGE ADD STORE x DIRECTORY WITH (PATH = '{kv}', PREFIX = 'x')")).await,
        "42501"
    );

    drop((admin, q2_admin, appo));
    drop(server);
    let _ = std::fs::remove_dir_all(&root);
}

/// What the operator's `… FOR DATABASE` locks in the other database is let go
/// when the statement ends: moved, refused, or stopped while it waited. A
/// statement on the table afterwards does not wait.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_move_for_another_database_gives_its_lock_back() {
    let root = std::env::temp_dir().join(format!("storage_for_database_locks_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(root.join("disk2")).unwrap();
    let server = TestServer::start_file_backed(&root.join("data").to_string_lossy()).await.expect("server");
    let admin = connect(&server.url()).await;
    run(&admin, "CREATE DATABASE q3").await;
    let disk = root.join("disk2").to_string_lossy().to_string();
    run(&admin, &format!("STORAGE ADD LOCATION '{disk}' FOR DATABASE q3")).await;

    let q3 = connect(&server.url_for("q3", "rasterized", None)).await;
    run(&q3, "SET statement_timeout = '5s'").await;
    run(&q3, "CREATE TABLE mv (id INT PRIMARY KEY, v TEXT)").await;
    run(&q3, "INSERT INTO mv SELECT g, 'x' || g FROM generate_series(1, 100) g").await;
    run(&q3, "CREATE TABLE parts (id INT PRIMARY KEY) PARTITION BY HASH (id) PARTITIONS 2").await;
    run(&q3, "INSERT INTO parts SELECT g FROM generate_series(1, 20) g").await;

    // Moved.
    run(&admin, &format!("STORAGE MOVE TABLE mv TO '{disk}' FOR DATABASE q3")).await;
    assert_eq!(rows(&q3, "SELECT count(*) FROM mv").await, vec!["100"]);
    run(&q3, "INSERT INTO mv VALUES (1000, 'after')").await;
    // Its lock is on the whole table: it waited until a restart in 1.2.9.
    run(&q3, "CREATE INDEX mv_v ON mv (v)").await;
    assert_eq!(rows(&q3, "SELECT id FROM mv WHERE v = 'after'").await, vec!["1000"]);

    run(&admin, &format!("STORAGE MOVE PARTITION parts FOR (id = 1) TO '{disk}' FOR DATABASE q3")).await;
    run(&q3, "INSERT INTO parts VALUES (1000)").await;

    // Refused: the table's before its lock is asked for, the partition's
    // while it is held.
    refused(&admin, &format!("STORAGE MOVE TABLE mv TO '{disk}-none' FOR DATABASE q3")).await;
    run(&q3, "UPDATE mv SET v = 'again' WHERE id = 1000").await;
    refused(&admin, &format!("STORAGE MOVE PARTITION parts FOR (id = 1) TO '{disk}-none' FOR DATABASE q3")).await;
    run(&q3, "DELETE FROM parts WHERE id = 1000").await;
    assert_eq!(rows(&q3, "SELECT count(*) FROM parts").await, vec!["20"]);

    // Stopped while it waited for a block that had read the table: it waits,
    // as a move in the database itself does.
    run(&q3, "BEGIN").await;
    assert_eq!(rows(&q3, "SELECT count(*) FROM mv").await, vec!["101"]);
    run(&admin, "SET statement_timeout = '500ms'").await;
    assert_eq!(refused(&admin, "STORAGE MOVE TABLE mv TO 'disk' FOR DATABASE q3").await, "57014");
    run(&admin, "SET statement_timeout = 0").await;
    run(&q3, "COMMIT").await;
    let other = connect(&server.url_for("q3", "rasterized", None)).await;
    run(&other, "SET statement_timeout = '5s'").await;
    run(&other, "DELETE FROM mv WHERE id = 1000").await;
    assert_eq!(rows(&other, "SELECT count(*) FROM mv").await, vec!["100"]);

    drop((admin, q3, other));
    drop(server);
    let _ = std::fs::remove_dir_all(&root);
}
