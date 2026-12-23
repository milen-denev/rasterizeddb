//! A `DO` block and a PL/pgSQL function are all or nothing, as in PostgreSQL.
//! Outside a transaction each statement of one committed on its own: a block
//! that failed kept what it had written before the error, and an `EXCEPTION`
//! handler ran over the writes it should have found undone.

use rasterizeddb_compat::TestServer;
use tokio_postgres::{Client, NoTls, SimpleQueryMessage};

async fn started() -> (TestServer, Client) {
    let server = TestServer::start().await.expect("server");
    let (client, conn) = tokio_postgres::connect(&server.url(), NoTls).await.expect("connect");
    tokio::spawn(conn);
    client.batch_execute("CREATE TABLE h (id INT PRIMARY KEY, v INT)").await.expect("table");
    client.batch_execute("INSERT INTO h VALUES (1, 1), (2, 2)").await.expect("rows");
    (server, client)
}

/// The rows of `sql`, or its error's code.
async fn ask(client: &Client, sql: &str) -> Vec<String> {
    match client.simple_query(sql).await {
        Ok(messages) => messages
            .iter()
            .filter_map(|m| match m {
                SimpleQueryMessage::Row(r) => Some((0..r.len()).map(|i| r.get(i).unwrap_or("")).collect::<Vec<_>>().join("|")),
                _ => None,
            })
            .collect(),
        Err(e) => vec![format!("ERROR {}", e.code().map_or("?", |c| c.code()))],
    }
}

async fn ids(client: &Client) -> String {
    ask(client, "SELECT id FROM h ORDER BY id").await.join(",")
}

#[tokio::test(flavor = "multi_thread")]
async fn a_do_block_that_fails_leaves_nothing() {
    let (_server, client) = started().await;
    let failed = "DO $$ BEGIN INSERT INTO h VALUES (10, 0); CREATE TABLE made (a INT); INSERT INTO made VALUES (1); RAISE EXCEPTION 'x'; END $$";
    assert_eq!(ask(&client, failed).await, ["ERROR P0001"]);
    assert_eq!(ids(&client).await, "1,2");
    assert_eq!(ask(&client, "SELECT to_regclass('made') IS NULL").await, ["t"]);
    // The same through the extended protocol, whose transaction is the batch's.
    assert!(client.execute(failed, &[]).await.is_err());
    assert_eq!(ids(&client).await, "1,2");
    // One that ends well is kept, and the session is in no transaction.
    client.batch_execute("DO $$ BEGIN INSERT INTO h VALUES (11, 0); END $$").await.expect("a block");
    client.batch_execute("ROLLBACK").await.expect("nothing to roll back");
    assert_eq!(ids(&client).await, "1,2,11");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_handler_finds_its_blocks_writes_undone() {
    let (_server, client) = started().await;
    let handled = "DO $$ BEGIN INSERT INTO h VALUES (3, 0); BEGIN DELETE FROM h WHERE id = 1; INSERT INTO h VALUES (2, 0); \
                   EXCEPTION WHEN unique_violation THEN INSERT INTO h VALUES (4, 0); END; END $$";
    client.batch_execute(handled).await.expect("simple protocol");
    assert_eq!(ids(&client).await, "1,2,3,4");
    client.batch_execute("DELETE FROM h WHERE id > 2").await.expect("delete");
    client.execute(handled, &[]).await.expect("extended protocol");
    assert_eq!(ids(&client).await, "1,2,3,4");
    client.batch_execute("DELETE FROM h WHERE id > 2").await.expect("delete");
    // Several statements in one request.
    client.batch_execute(&format!("INSERT INTO h VALUES (9, 9); {handled}")).await.expect("a batch");
    assert_eq!(ids(&client).await, "1,2,3,4,9");
    client.batch_execute(&format!("BEGIN; DELETE FROM h WHERE id > 2; {handled}; ROLLBACK")).await.expect("a transaction");
    assert_eq!(ids(&client).await, "1,2,3,4,9");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_function_and_its_statement_are_one() {
    let (_server, client) = started().await;
    for sql in [
        "CREATE FUNCTION fails() RETURNS INT LANGUAGE plpgsql AS $$ BEGIN INSERT INTO h VALUES (11, 0); PERFORM 1/0; RETURN 1; END $$",
        "CREATE FUNCTION adds(n INT) RETURNS INT LANGUAGE plpgsql AS $$ BEGIN INSERT INTO h VALUES (n, 0); RETURN n; END $$",
        "CREATE FUNCTION two() RETURNS INT LANGUAGE plpgsql AS $$ DECLARE n INT; BEGIN SELECT count(*) INTO n FROM h; RETURN n; END $$",
    ] {
        client.batch_execute(sql).await.expect("a function");
    }
    assert_eq!(ask(&client, "SELECT fails()").await, ["ERROR 22012"]);
    assert_eq!(ids(&client).await, "1,2");
    // The second call fails: the first one's row goes with it.
    assert_eq!(ask(&client, "SELECT adds(20), adds(1)").await, ["ERROR 23505"]);
    assert_eq!(ids(&client).await, "1,2");
    // The statement around a call fails: so does the call's row.
    assert_eq!(ask(&client, "INSERT INTO h VALUES (1, adds(21))").await, ["ERROR 23505"]);
    assert_eq!(ids(&client).await, "1,2");
    assert_eq!(ask(&client, "SELECT adds(22), adds(23)").await, ["22|23"]);
    assert_eq!(ask(&client, "INSERT INTO h VALUES (24, adds(25)) RETURNING id, v").await, ["24|25"]);
    assert_eq!(client.query("SELECT adds(26)", &[]).await.expect("extended")[0].get::<_, i32>(0), 26);
    assert_eq!(ids(&client).await, "1,2,22,23,24,25,26");
    // One that only reads.
    assert_eq!(ask(&client, "SELECT id FROM h WHERE id < two() ORDER BY id").await, ["1", "2"]);
    client.batch_execute("ROLLBACK").await.expect("nothing to roll back");
    assert_eq!(ids(&client).await, "1,2,22,23,24,25,26");
}

/// `COMMIT` in a `DO` block of its own transaction keeps what came before;
/// anywhere else the transaction is not the body's to end.
#[tokio::test(flavor = "multi_thread")]
async fn a_do_block_commits_its_own_transaction_only() {
    let (_server, client) = started().await;
    let commits = "DO $$ BEGIN INSERT INTO h VALUES (20, 0); COMMIT; INSERT INTO h VALUES (21, 0); RAISE EXCEPTION 'x'; END $$";
    assert_eq!(ask(&client, commits).await, ["ERROR P0001"]);
    assert_eq!(ids(&client).await, "1,2,20");
    client
        .batch_execute("DO $$ BEGIN INSERT INTO h VALUES (30, 0); ROLLBACK; INSERT INTO h VALUES (31, 0); END $$")
        .await
        .expect("rolls back");
    assert_eq!(ids(&client).await, "1,2,20,31");
    client.batch_execute("BEGIN").await.expect("begin");
    assert_eq!(ask(&client, commits.replace("20", "40").as_str()).await, ["ERROR 2D000"]);
    client.batch_execute("ROLLBACK").await.expect("rollback");
    client
        .batch_execute("CREATE FUNCTION c() RETURNS INT LANGUAGE plpgsql AS $$ BEGIN INSERT INTO h VALUES (50, 0); COMMIT; RETURN 1; END $$")
        .await
        .expect("a function");
    assert_eq!(ask(&client, "SELECT c()").await, ["ERROR 2D000"]);
    assert_eq!(ids(&client).await, "1,2,20,31");
}

/// A `DO` block makes a table's partitions, and may not `VACUUM`: its writes
/// before one are taken back, as PostgreSQL does.
#[tokio::test(flavor = "multi_thread")]
async fn a_do_block_makes_partitions() {
    let (_server, client) = started().await;
    client.batch_execute("CREATE TABLE p (id INT, at DATE) PARTITION BY RANGE (at)").await.expect("a parent");
    client
        .batch_execute(
            "DO $$ DECLARE m INT; BEGIN FOR m IN 1..3 LOOP EXECUTE format('CREATE TABLE p_%s PARTITION OF p FOR VALUES FROM (%L) TO (%L)', \
             m, '2026-0' || m || '-01', '2026-0' || (m + 1) || '-01'); END LOOP; END $$",
        )
        .await
        .expect("partitions");
    client.batch_execute("INSERT INTO p VALUES (1, '2026-01-15'), (2, '2026-03-15')").await.expect("rows");
    assert_eq!(ask(&client, "SELECT count(*) FROM p").await, ["2"]);
    assert_eq!(ask(&client, "DO $$ BEGIN INSERT INTO h VALUES (50, 0); VACUUM h; END $$").await, ["ERROR 25001"]);
    assert_eq!(ids(&client).await, "1,2");
}

/// Tables a body makes, drops and makes again are its transaction's to undo.
#[tokio::test(flavor = "multi_thread")]
async fn a_bodys_tables_follow_its_transaction() {
    let (_server, client) = started().await;
    let there = "SELECT to_regclass('t1') IS NOT NULL, to_regclass('t2') IS NOT NULL";
    client.batch_execute("BEGIN; DO $$ BEGIN CREATE TABLE t1 (a INT); END $$; ROLLBACK").await.expect("rolled back");
    assert_eq!(ask(&client, there).await, ["f|f"]);
    client.batch_execute("CREATE TABLE t1 (a INT); INSERT INTO t1 VALUES (7)").await.expect("a table");
    // Dropped and made again, then failed: the first one is there still.
    let again = "DO $$ BEGIN DROP TABLE t1; CREATE TABLE t1 (b TEXT); INSERT INTO t1 VALUES ('x'); RAISE EXCEPTION 'x'; END $$";
    assert_eq!(ask(&client, again).await, ["ERROR P0001"]);
    assert_eq!(ask(&client, "SELECT a FROM t1").await, ["7"]);
    client.batch_execute(&again.replace("RAISE EXCEPTION 'x'; ", "")).await.expect("made again");
    assert_eq!(ask(&client, "SELECT b FROM t1").await, ["x"]);
    // A handler takes back what its block made, not a table that was there.
    client
        .batch_execute(
            "DO $$ BEGIN BEGIN CREATE TABLE T2 (a INT); CREATE TABLE t1 (a INT); \
             EXCEPTION WHEN duplicate_table THEN NULL; END; END $$",
        )
        .await
        .expect("handled");
    assert_eq!(ask(&client, there).await, ["t|f"]);
    assert_eq!(ask(&client, "SELECT b FROM t1").await, ["x"]);
}
