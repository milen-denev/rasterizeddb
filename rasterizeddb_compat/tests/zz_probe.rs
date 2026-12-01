use rasterizeddb_compat::TestServer;
#[tokio::test(flavor = "multi_thread")]
async fn probe() {
    let server = TestServer::start().await.expect("server");
    let (c, conn) = tokio_postgres::connect(&server.url(), tokio_postgres::NoTls).await.unwrap();
    tokio::spawn(conn);
    c.simple_query("CREATE TABLE d (id int PRIMARY KEY); CREATE TABLE cv (id int PRIMARY KEY, nid int); CREATE TABLE dv (id int PRIMARY KEY, pub int); INSERT INTO d VALUES (1),(2),(3); INSERT INTO cv VALUES (10,1),(11,2),(12,1); INSERT INTO dv VALUES (10,1),(11,0),(12,0)").await.unwrap();
    for sql in [
        "SELECT d.id, pcv.id, pdv.pub FROM d LEFT JOIN cv pcv INNER JOIN dv pdv ON ((pcv.id = pdv.id) AND pdv.pub = 1) ON (d.id = pcv.nid) ORDER BY d.id",
        "SELECT d.id, pcv.id, pdv.pub FROM d LEFT JOIN (cv pcv INNER JOIN dv pdv ON ((pcv.id = pdv.id) AND pdv.pub = 1)) ON (d.id = pcv.nid) ORDER BY d.id",
    ] {
        match c.simple_query(sql).await {
            Ok(m) => eprintln!("PROBE ok {:?} :: {sql}", m.iter().filter_map(|m| if let tokio_postgres::SimpleQueryMessage::Row(r) = m { Some((0..r.len()).map(|i| r.get(i).unwrap_or("NULL").to_string()).collect::<Vec<_>>().join("|")) } else { None }).collect::<Vec<_>>()),
            Err(e) => eprintln!("PROBE ERR {:?} :: {sql}", e.as_db_error().map(|d| d.message().to_string())),
        }
    }
}
