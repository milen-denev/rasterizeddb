//! `CREATE INDEX`, `DROP INDEX` and `REINDEX` said `CONCURRENTLY` run in
//! transactions of their own: PostgreSQL refuses them in a block, and here
//! they ran as part of it. Codes and words are PostgreSQL 18's.

use rasterizeddb_compat::TestServer;
use tokio_postgres::{Client, NoTls};

async fn refusal(c: &Client, sql: &str) -> (String, String) {
    let e = c.batch_execute(sql).await.err().unwrap_or_else(|| panic!("{sql}: it ran"));
    let e = e.as_db_error().unwrap_or_else(|| panic!("{sql}: {e}"));
    (e.code().code().to_string(), e.message().to_string())
}

fn refused(code: &str, message: &str) -> (String, String) {
    (code.to_string(), message.to_string())
}

#[tokio::test(flavor = "multi_thread")]
async fn concurrently_is_refused_in_a_transaction_block() {
    let server = TestServer::start().await.expect("server");
    let (c, connection) = tokio_postgres::connect(&server.url(), NoTls).await.expect("connect");
    tokio::spawn(connection);
    c.batch_execute("CREATE TABLE ct (a int, b int)").await.unwrap();
    c.batch_execute("CREATE INDEX ct_i ON ct (a)").await.unwrap();
    let block = |tag: &str| refused("25001", &format!("{tag} cannot run inside a transaction block"));
    for (sql, tag) in [
        ("CREATE INDEX CONCURRENTLY ct_j ON ct (b)", "CREATE INDEX CONCURRENTLY"),
        ("create /* c */ unique index concurrently if not exists \"ct i\" on ct (b)", "CREATE INDEX CONCURRENTLY"),
        ("CREATE INDEX CONCURRENTLY ON nosuch (b)", "CREATE INDEX CONCURRENTLY"),
        ("DROP INDEX CONCURRENTLY ct_i", "DROP INDEX CONCURRENTLY"),
        ("DROP INDEX CONCURRENTLY IF EXISTS nosuch", "DROP INDEX CONCURRENTLY"),
        ("REINDEX INDEX CONCURRENTLY ct_i", "REINDEX CONCURRENTLY"),
        ("REINDEX (VERBOSE, CONCURRENTLY ON) TABLE ct", "REINDEX CONCURRENTLY"),
        ("REINDEX SCHEMA public", "REINDEX SCHEMA"),
        ("ALTER TABLE ct DETACH PARTITION x CONCURRENTLY", "ALTER TABLE ... DETACH CONCURRENTLY"),
    ] {
        c.batch_execute("BEGIN").await.unwrap();
        assert_eq!(refusal(&c, sql).await, block(tag), "{sql}");
        c.batch_execute("ROLLBACK").await.unwrap();
    }
    // Without it, and a name of the word, a block takes them.
    for sql in ["REINDEX (CONCURRENTLY FALSE) TABLE ct", "REINDEX TABLE ct", "CREATE INDEX \"concurrently\" ON ct (b)"] {
        c.batch_execute("BEGIN").await.unwrap();
        c.batch_execute(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
        c.batch_execute("ROLLBACK").await.unwrap();
    }
    // Several statements in one string are one transaction.
    assert_eq!(refusal(&c, "CREATE INDEX CONCURRENTLY ct_j ON ct (b); SELECT 1").await, block("CREATE INDEX CONCURRENTLY"));
    assert_eq!(refusal(&c, "SELECT 1; CREATE INDEX CONCURRENTLY ct_j ON ct (b)").await, block("CREATE INDEX CONCURRENTLY"));
    // In a body.
    let function = refused("25001", "CREATE INDEX CONCURRENTLY cannot be executed from a function");
    assert_eq!(refusal(&c, "DO $$ BEGIN CREATE INDEX CONCURRENTLY ct_k ON ct (b); END $$").await, function);
    assert_eq!(refusal(&c, "DO $$ BEGIN EXECUTE 'CREATE INDEX CONCURRENTLY ct_k ON ct (b)'; END $$").await, function);
    c.batch_execute("CREATE FUNCTION cg() RETURNS void LANGUAGE plpgsql AS $$ BEGIN CREATE INDEX CONCURRENTLY ct_k ON ct (b); END $$")
        .await
        .unwrap();
    assert_eq!(refusal(&c, "SELECT cg()").await, function);

    // On their own they run, with what PostgreSQL has them take.
    c.batch_execute("CREATE INDEX CONCURRENTLY ct_j ON ct (b)").await.unwrap();
    c.execute("CREATE INDEX CONCURRENTLY ct_l ON ct (b)", &[]).await.expect("prepared");
    assert_eq!(
        refusal(&c, "DROP INDEX CONCURRENTLY ct_i, ct_j").await,
        refused("0A000", "DROP INDEX CONCURRENTLY does not support dropping multiple objects")
    );
    assert_eq!(
        refusal(&c, "DROP INDEX CONCURRENTLY ct_j CASCADE").await,
        refused("0A000", "DROP INDEX CONCURRENTLY does not support CASCADE")
    );
    c.batch_execute("DROP INDEX CONCURRENTLY ct_j").await.unwrap();
    c.batch_execute("REINDEX (CONCURRENTLY) INDEX ct_i").await.unwrap();

    // A partitioned table's index has no such form.
    c.batch_execute("CREATE TABLE cp (a int, b int) PARTITION BY RANGE (a)").await.unwrap();
    c.batch_execute("CREATE TABLE cp1 PARTITION OF cp FOR VALUES FROM (0) TO (10)").await.unwrap();
    assert_eq!(
        refusal(&c, "CREATE INDEX CONCURRENTLY cp_i ON cp (b)").await,
        refused("0A000", "cannot create index on partitioned table \"cp\" concurrently")
    );
    c.batch_execute("CREATE INDEX cp_i ON cp (b)").await.unwrap();
    assert_eq!(
        refusal(&c, "DROP INDEX CONCURRENTLY cp_i").await,
        refused("0A000", "cannot drop partitioned index \"cp_i\" concurrently")
    );
    c.batch_execute("DROP INDEX cp_i").await.unwrap();
}
