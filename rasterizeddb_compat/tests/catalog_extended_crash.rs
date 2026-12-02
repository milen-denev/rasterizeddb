//! Catalogue joins over the extended protocol (Parse/Bind/Execute), which
//! pgjdbc's DatabaseMetaData.getColumns() and Doctrine's schema reads send.
//! A second pg_class with a constant in its ON, or obj_description(…,
//! 'pg_class') in a join, overflowed the stack and aborted the server.

use rasterizeddb_compat::TestServer;

async fn connect(server: &TestServer) -> tokio_postgres::Client {
    let (c, conn) = tokio_postgres::connect(&server.url(), tokio_postgres::NoTls).await.expect("connect");
    tokio::spawn(conn);
    c
}

#[tokio::test(flavor = "multi_thread")]
async fn a_catalogue_self_join_over_the_extended_protocol() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    c.batch_execute("CREATE TABLE ea (id int PRIMARY KEY, k text); CREATE TABLE eb (id int PRIMARY KEY, nm text); INSERT INTO ea VALUES (1, 'r'), (2, 'r'); INSERT INTO eb VALUES (1, 'x'), (2, 'y')").await.unwrap();
    let rows = c
        .query("SELECT c.relname FROM pg_class c JOIN pg_class dc ON (dc.oid = c.oid AND dc.relname = 'pg_class') WHERE c.relname = 'x'", &[])
        .await
        .expect("self-join");
    assert!(rows.is_empty());
    let rows = c
        .query("SELECT a.id, obj_description(a.id, 'pg_class') FROM ea a JOIN eb b ON b.id = a.id ORDER BY a.id", &[])
        .await
        .expect("obj_description in a join");
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].get::<_, Option<String>>(1), None);
    // The server is still there.
    assert_eq!(c.query_one("SELECT 1", &[]).await.unwrap().get::<_, i32>(0), 1);
}
