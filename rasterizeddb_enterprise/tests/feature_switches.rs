//! The features a hosted service switches per database that a statement's
//! words do not tell (`core::feature_gate`): columnar tables, JavaScript,
//! `search_text`, search by meaning and vectors. Off refuses what would make
//! one, by whatever way, and leaves what is there as it was. One test
//! function: the policy is installed once per process.
#![cfg(feature = "tenant_isolation")]

use rasterizeddb_embedded::{Builder, Client, Login, Options};

/// This binary as a JavaScript worker, which the server starts.
#[test]
fn js_worker_process() {
    rasterizeddb_core::core::js::worker_of_a_test();
}

async fn runs(c: &Client, sql: &str) {
    c.execute(sql, &[]).await.map(|_| ()).unwrap_or_else(|e| panic!("{sql}: {e}"));
}

async fn refused(c: &Client, feature: &str, sql: &str) {
    let e = c.execute(sql, &[]).await.map(|_| ()).expect_err(sql).to_string();
    assert!(e.contains(&format!("the {feature} feature is not enabled for this database")), "{sql}: {e}");
}

async fn count(c: &Client, sql: &str) -> i64 {
    c.query(sql, &[]).await.unwrap_or_else(|e| panic!("{sql}: {e}")).get(0).unwrap().get(0).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_feature_switched_off_makes_nothing_new_and_keeps_what_is_there() {
    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("data");
    std::fs::create_dir_all(&data).unwrap();
    let conf = root.path().join("enterprise.conf");
    let tenants = root.path().join("tenants");
    std::fs::write(&conf, format!("tenant_mode strict\noperator_database postgres\ntenants_file {}\n", tenants.display())).unwrap();
    rasterizeddb_enterprise::install(&conf).unwrap();
    let db = Builder::open(&data).worker_threads(2).password("admin", "adminpw").start().await.unwrap();
    let operator = db.connect().await.unwrap().simple_session().await.unwrap();
    operator.query("CREATE TENANT acme OWNER acme_owner PASSWORD 'a-long-Password-1'").await.unwrap();
    operator.query("CREATE TENANT other OWNER other_owner PASSWORD 'a-long-Password-1'").await.unwrap();
    let login = |tenant: &str| Options {
        database: Some(tenant.into()),
        login: Login::password(format!("{tenant}_owner"), "a-long-Password-1"),
        ..db.options()
    };
    let c = db.connect_with(login("acme")).await.unwrap();

    // The server allows JavaScript; each database still has to have it.
    rasterizeddb_core::core::js::set_enabled(true);
    rasterizeddb_core::core::js::use_program(
        std::env::current_exe().unwrap(),
        ["js_worker_process", "--exact", "--nocapture", "--test-threads=1"].map(Into::into).to_vec(),
    );

    // All but JavaScript is on where nothing says otherwise.
    runs(&c, "CREATE TABLE col (id BIGINT, n INT) USING columnar").await;
    runs(&c, "INSERT INTO col VALUES (1, 10), (2, 20)").await;
    runs(&c, "CREATE TABLE vec (id BIGINT PRIMARY KEY, v vector(2))").await;
    runs(&c, "INSERT INTO vec VALUES (1, '[1,2]')").await;
    runs(&c, "CREATE TABLE doc (id BIGINT PRIMARY KEY, t search_text)").await;
    runs(&c, "INSERT INTO doc VALUES (1, 'dark knight')").await;
    runs(&c, "CREATE ANALYTICS TABLE ev (ts TIMESTAMP NOT NULL, n INT)").await;
    runs(&c, "INSERT INTO ev VALUES ('2026-01-05 10:00:00', 1)").await;
    runs(&c, "CREATE TABLE plain (id BIGINT PRIMARY KEY, vector TEXT, columnar INT, search_text TEXT)").await;
    refused(&c, "javascript", "CREATE FUNCTION two(a int) RETURNS int LANGUAGE javascript AS 'return a * 2'").await;
    refused(&c, "javascript", "CREATE FUNCTION two(a int) RETURNS int LANGUAGE 'JavaScript' AS 'return a * 2'").await;

    operator
        .query("ALTER TENANT acme SET FEATURES (columnar = off, vector = off, search = off, semantic_search = off)")
        .await
        .unwrap();

    // By every way one is made. No session connects again.
    for sql in [
        "CREATE TABLE a1 (id INT) USING columnar",
        "CREATE TABLE a2 (id INT) USING column_only",
        "CREATE TABLE a3 (id INT) USING \"columnar\"",
        "CREATE TABLE a4 USING columnar AS SELECT 1 AS id",
        "CREATE ANALYTICS TABLE a5 (ts TIMESTAMP NOT NULL, n INT)",
        "CREATE TABLE a6 (ts TIMESTAMP NOT NULL, n INT) PARTITION BY RANGE (ts) WITH (analytics = true)",
        "ALTER TABLE plain SET ACCESS METHOD columnar",
    ] {
        refused(&c, "columnar", sql).await;
    }
    for sql in [
        "CREATE TABLE b1 (v vector(3))",
        "CREATE TABLE b2 (v halfvec(3))",
        "CREATE TABLE b3 AS SELECT v FROM vec",
        "CREATE TABLE b4 AS SELECT CAST('[1,2]' AS vector) AS x",
        "ALTER TABLE plain ADD COLUMN v vector(3)",
        "ALTER TABLE plain ALTER COLUMN vector TYPE vector USING NULL",
    ] {
        refused(&c, "vector", sql).await;
    }
    refused(&c, "search", "CREATE TABLE d1 (t search_text)").await;
    refused(&c, "search", "ALTER TABLE plain ADD COLUMN t search_text").await;
    for gone in ["a1", "a2", "a3", "a4", "a5", "a6", "b1", "b2", "b3", "b4", "d1"] {
        assert!(c.query(&format!("SELECT * FROM {gone}"), &[]).await.is_err(), "{gone} was not left behind");
    }

    // A word that only names something is nobody's feature.
    runs(&c, "CREATE TABLE words (vector TEXT, columnar TEXT, search_text TEXT, javascript TEXT)").await;
    runs(&c, "INSERT INTO plain VALUES (1, 'vector', 2, 'semantic')").await;

    // What is there is read and written, a new month of it too.
    runs(&c, "INSERT INTO col VALUES (3, 30)").await;
    assert_eq!(count(&c, "SELECT count(*) FROM col").await, 3);
    runs(&c, "UPDATE vec SET v = '[3,4]' WHERE id = 1").await;
    runs(&c, "INSERT INTO doc VALUES (2, 'white knight')").await;
    assert_eq!(count(&c, "SELECT count(*) FROM doc WHERE search(t, 'knigth')").await, 2);
    runs(&c, "INSERT INTO ev VALUES ('2026-09-05 10:00:00', 2)").await;
    assert_eq!(count(&c, "SELECT count(*) FROM ev").await, 2);

    // Nobody else's are changed.
    let o = db.connect_with(login("other")).await.unwrap();
    runs(&o, "CREATE TABLE col (id BIGINT, v vector(2)) USING columnar").await;

    // JavaScript is the exception: off, nothing of it runs.
    operator.query("ALTER TENANT acme SET FEATURES (javascript = on)").await.unwrap();
    runs(&c, "CREATE FUNCTION two(a int) RETURNS int LANGUAGE javascript AS 'return a * 2'").await;
    runs(&c, "CREATE VIEW doubled AS SELECT two(id::int) AS d FROM plain").await;
    runs(&c, "CREATE FUNCTION mark() RETURNS trigger LANGUAGE javascript AS 'NEW.columnar = 7; return NEW'").await;
    runs(&c, "CREATE TRIGGER marks BEFORE INSERT ON plain FOR EACH ROW EXECUTE FUNCTION mark()").await;
    runs(&c, "INSERT INTO plain (id) VALUES (2)").await;
    assert_eq!(count(&c, "SELECT columnar::bigint FROM plain WHERE id = 2").await, 7);
    let prepared = "SELECT two($1::int)::bigint";
    for _ in 0..7 {
        assert_eq!(c.query(prepared, &[4i32.into()]).await.unwrap().get(0).unwrap().get::<i64>(0).unwrap(), 8);
    }
    operator.query("ALTER TENANT acme SET FEATURES (javascript = off)").await.unwrap();
    refused(&c, "javascript", "SELECT two(2)").await;
    refused(&c, "javascript", "SELECT d FROM doubled").await;
    refused(&c, "javascript", "INSERT INTO plain (id) VALUES (3)").await;
    let e = c.query(prepared, &[4i32.into()]).await.map(|_| ()).expect_err("prepared before").to_string();
    assert!(e.contains("the javascript feature"), "{e}");
    assert_eq!(count(&c, "SELECT count(*) FROM plain").await, 2, "the refused insert left nothing");

    // And back on, for the next statement.
    operator.query("ALTER TENANT acme SET FEATURES (columnar = default, vector = on)").await.unwrap();
    runs(&c, "CREATE TABLE again (v vector(2)) USING columnar").await;

    drop((c, o, operator));
    db.shutdown().await.unwrap();
}
