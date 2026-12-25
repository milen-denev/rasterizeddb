//! Triggers FOR EACH STATEMENT on a column-only table, whose rows have no
//! address of their own: every UPDATE and DELETE was refused for want of a
//! primary key, though such a trigger asks for no row.

use rasterizeddb_compat::TestServer;
use tokio_postgres::{Client, NoTls, SimpleQueryMessage};

async fn answer(c: &Client, sql: &str) -> String {
    match c.simple_query(sql).await {
        Ok(messages) => messages
            .iter()
            .filter_map(|m| match m {
                SimpleQueryMessage::Row(r) => {
                    Some((0..r.len()).map(|i| r.get(i).unwrap_or("NULL").to_string()).collect::<Vec<_>>().join("|"))
                }
                SimpleQueryMessage::CommandComplete(n) => Some(format!("#{n}")),
                _ => None,
            })
            .collect::<Vec<_>>()
            .join(" "),
        Err(e) => format!("ERROR {}", e.as_db_error().map_or(e.to_string(), |d| format!("{}: {}", d.code().code(), d.message()))),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_statement_trigger_does_not_need_rows_with_addresses() {
    let server = TestServer::start().await.expect("server");
    let (c, conn) = tokio_postgres::connect(&server.url(), NoTls).await.expect("connect");
    tokio::spawn(conn);
    c.batch_execute(
        "CREATE TABLE m (k int, v int) USING column_only; \
         INSERT INTO m SELECT i, i * 10 FROM generate_series(1, 10) i; \
         CREATE TABLE seen (what text); \
         CREATE FUNCTION note() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
           INSERT INTO seen VALUES (TG_WHEN || ' ' || TG_OP); RETURN NULL; END $$; \
         CREATE FUNCTION closed() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'closed'; END $$; \
         CREATE TRIGGER b BEFORE DELETE OR UPDATE ON m FOR EACH STATEMENT EXECUTE FUNCTION note(); \
         CREATE TRIGGER a AFTER DELETE OR UPDATE ON m FOR EACH STATEMENT EXECUTE FUNCTION note();",
    )
    .await
    .expect("setup");
    assert_eq!(answer(&c, "DELETE FROM m WHERE k > 7").await, "#3");
    assert_eq!(answer(&c, "DELETE FROM m WHERE k = 7").await, "#1");
    // None met, and the triggers fire all the same.
    assert_eq!(answer(&c, "DELETE FROM m WHERE k = 700").await, "#0");
    assert_eq!(answer(&c, "SELECT count(*), sum(v) FROM m").await, "6|210 #1");
    assert_eq!(
        answer(&c, "SELECT what, count(*) FROM seen GROUP BY what ORDER BY what").await,
        "AFTER DELETE|3 BEFORE DELETE|3 #2"
    );
    // One that fails takes the write back with it.
    c.batch_execute("CREATE TRIGGER z AFTER DELETE ON m FOR EACH STATEMENT EXECUTE FUNCTION closed()").await.expect("trigger");
    let e = answer(&c, "DELETE FROM m").await;
    assert!(e.starts_with("ERROR P0001"), "{e}");
    assert_eq!(answer(&c, "SELECT count(*) FROM m").await, "6 #1");
    assert_eq!(answer(&c, "SELECT count(*) FROM seen").await, "6 #1");
    assert_eq!(answer(&c, "UPDATE m SET v = v + 1 WHERE k < 3").await, "#2");
    assert_eq!(answer(&c, "SELECT sum(v) FROM m").await, "212 #1");
    assert_eq!(answer(&c, "SELECT count(*) FROM seen WHERE what LIKE '% UPDATE'").await, "2 #1");
}
