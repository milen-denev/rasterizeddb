//! `Embedded::database_named`: one engine, several databases made with
//! `CREATE DATABASE` from an in-process session, each with its own tables
//! (a table name the two have in common included), each answered in
//! process. One test fn: one engine per process.

use rasterizeddb_embedded::{Builder, EmbeddedDatabase};

fn builder(dir: &std::path::Path) -> Builder {
    let b = Builder::open(dir).worker_threads(2).low_memory();
    // Off unix the endpoint is a loopback port, which needs a password.
    if cfg!(unix) { b } else { b.password("app", "embedded-test-password") }
}

async fn text(db: &EmbeddedDatabase, sql: &str, key: &str) -> Option<String> {
    let rows = db.query_with(sql, &[&key]).await.unwrap();
    rows.iter().next().map(|r| r.get::<String>(0).unwrap())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn each_store_has_a_database_of_its_own_in_one_engine() {
    let dir = tempfile::tempdir().unwrap();
    let engine = builder(dir.path()).start().await.unwrap();
    let default = engine.database().await.unwrap();
    default.run("CREATE DATABASE threat_intel").await.unwrap();
    default.run("CREATE DATABASE malware_intel").await.unwrap();

    let threat = engine.database_named("threat_intel").await.unwrap();
    let malware = engine.database_named("malware_intel").await.unwrap();
    for (db, value) in [(&threat, "threat"), (&malware, "malware")] {
        db.run("CREATE TABLE source_refresh_state (source TEXT, feed TEXT, state TEXT, PRIMARY KEY (source, feed))")
            .await
            .unwrap();
        db.exec("INSERT INTO source_refresh_state VALUES ('s1', 'f1', $1)", &[&value]).await.unwrap();
    }
    // The same name, two tables: each database answers with its own row.
    let sql = "SELECT state FROM source_refresh_state WHERE source = $1 AND feed = 'f1'";
    for _ in 0..3 {
        // Repeated, so the point read is learned and served by the express lane.
        assert_eq!(text(&threat, sql, "s1").await.as_deref(), Some("threat"));
        assert_eq!(text(&malware, sql, "s1").await.as_deref(), Some("malware"));
        assert_eq!(text(&threat, sql, "nope").await, None);
    }
    // The default database has neither.
    let missing = default.run("SELECT * FROM source_refresh_state").await.unwrap_err();
    assert!(missing.to_string().contains("42P01"), "{missing}");

    // A second session in a named database sees the first one's commits.
    let again = engine.database_named("threat_intel").await.unwrap();
    threat.run("UPDATE source_refresh_state SET state = 'refreshed' WHERE source = 's1'").await.unwrap();
    assert_eq!(text(&again, sql, "s1").await.as_deref(), Some("refreshed"));
    assert_eq!(text(&malware, sql, "s1").await.as_deref(), Some("malware"));

    let absent = engine.database_named("no_such_store").await.unwrap_err();
    assert_eq!(absent.kind(), std::io::ErrorKind::NotFound, "{absent}");
    assert!(absent.to_string().contains("3D000"), "{absent}");

    drop((threat, malware, again, default));
    engine.shutdown().await.unwrap();
}
