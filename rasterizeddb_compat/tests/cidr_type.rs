//! `cidr`, a network: its own type (OID 650), not an `inet`. It was stored
//! and described as `inet`, so a `/32` network printed as a bare host,
//! `abbrev` gave an `inet`'s text, and a value with bits set to the right of
//! its netmask was accepted. Every expected answer here is PostgreSQL 17's.

use rasterizeddb_compat::TestServer;
use tokio_postgres::types::{FromSql, Type};
use tokio_postgres::SimpleQueryMessage;

async fn rows(c: &tokio_postgres::Client, sql: &str) -> Vec<String> {
    c.simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {:?}", e.as_db_error().map(|d| d.message().to_string())))
        .into_iter()
        .filter_map(|m| match m {
            SimpleQueryMessage::Row(r) => {
                Some((0..r.len()).map(|i| r.get(i).unwrap_or("NULL").to_string()).collect::<Vec<_>>().join("|"))
            }
            _ => None,
        })
        .collect()
}

async fn run(c: &tokio_postgres::Client, sql: &str) {
    c.simple_query(sql).await.unwrap_or_else(|e| panic!("{sql}: {:?}", e.as_db_error().map(|d| d.message().to_string())));
}

async fn code(c: &tokio_postgres::Client, sql: &str) -> String {
    let e = c.simple_query(sql).await.expect_err(sql);
    e.code().map(|s| s.code().to_string()).unwrap_or_else(|| panic!("{sql}: {e}"))
}

async fn connect(server: &TestServer) -> tokio_postgres::Client {
    let (c, conn) = tokio_postgres::connect(&server.url(), tokio_postgres::NoTls).await.expect("connect");
    tokio::spawn(conn);
    c
}

/// A network value's binary form, as the server sent it.
struct Raw(Vec<u8>);

impl<'a> FromSql<'a> for Raw {
    fn from_sql(_: &Type, raw: &'a [u8]) -> Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        Ok(Raw(raw.to_vec()))
    }
    fn accepts(ty: &Type) -> bool {
        *ty == Type::CIDR || *ty == Type::INET
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn cidr_values_are_networks() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;

    // Input: a netmask always shown; an IPv4 network written short takes
    // its class's width, widened to every octet written.
    assert_eq!(
        rows(&c, "SELECT '10.0.0.0/8'::cidr, '10.1.2.3'::cidr, '192.168/24'::cidr, '10'::cidr, '128.1'::cidr, '2001:db8::/32'::cidr").await,
        ["10.0.0.0/8|10.1.2.3/32|192.168.0.0/24|10.0.0.0/8|128.1.0.0/16|2001:db8::/32"]
    );
    assert_eq!(code(&c, "SELECT '10.1.2.3/8'::cidr").await, "22P02");
    assert_eq!(
        rows(&c, "SELECT abbrev('10.1.0.0/16'::cidr), abbrev('10.1.0.0/16'::inet), abbrev('192.168.1.128/25'::cidr), abbrev('10.0.0.0/8'::cidr)").await,
        ["10.1/16|10.1.0.0/16|192.168.1.128/25|10/8"]
    );
    // Casts: to cidr the host bits are cleared; back to inet, and to text
    // with the netmask.
    assert_eq!(
        rows(&c, "SELECT '10.1.2.3/8'::inet::cidr, '10.0.0.0/8'::cidr::inet, '10.0.0.1/32'::cidr::text, pg_typeof('10/8'::cidr)").await,
        ["10.0.0.0/8|10.0.0.0/8|10.0.0.1/32|cidr"]
    );
    assert_eq!(rows(&c, "SELECT '10.0.0.0/8'::cidr = '10.0.0.0/8'::inet, '10.1.2.3'::inet << '10.0.0.0/8'::cidr").await, ["t|t"]);

    run(&c, "CREATE TABLE nets (id INT PRIMARY KEY, n CIDR NOT NULL, h INET)").await;
    run(&c, "INSERT INTO nets VALUES (1, '10.0.0.0/8', '10.1.2.3'), (2, '192.168.1.0/24', '192.168.1.7'), (3, '10.1.2.3', '10.1.2.3/32')").await;
    assert_eq!(code(&c, "INSERT INTO nets VALUES (4, '10.1.2.3/8', NULL)").await, "22P02");
    assert_eq!(code(&c, "UPDATE nets SET n = '172.16.5.0/12' WHERE id = 3").await, "22P02");
    assert_eq!(
        rows(&c, "SELECT id, n, abbrev(n), h, h << n, pg_typeof(n) FROM nets ORDER BY n").await,
        [
            "1|10.0.0.0/8|10/8|10.1.2.3|t|cidr",
            "3|10.1.2.3/32|10.1.2.3/32|10.1.2.3|f|cidr",
            "2|192.168.1.0/24|192.168.1/24|192.168.1.7|t|cidr",
        ]
    );
    assert_eq!(
        rows(&c, "SELECT column_name, data_type, udt_name FROM information_schema.columns WHERE table_name = 'nets' ORDER BY ordinal_position").await,
        ["id|integer|int4", "n|cidr|cidr", "h|inet|inet"]
    );
    assert_eq!(rows(&c, "SELECT n FROM nets UNION SELECT '1.0.0.0/8'::cidr ORDER BY 1").await, [
        "1.0.0.0/8",
        "10.0.0.0/8",
        "10.1.2.3/32",
        "192.168.1.0/24"
    ]);

    // Through a unique index, by a literal and by a cast value.
    run(&c, "CREATE UNIQUE INDEX nets_n ON nets (n)").await;
    assert_eq!(rows(&c, "SELECT id FROM nets WHERE n = '192.168.1.0/24'").await, ["2"]);
    assert_eq!(rows(&c, "SELECT id FROM nets WHERE n = '192.168.1.0/24'::cidr").await, ["2"]);
    assert_eq!(rows(&c, "SELECT id FROM nets WHERE n >>= '10.1.2.3' ORDER BY id").await, ["1", "3"]);

    // A column changed to cidr: each address becomes its network.
    run(&c, "ALTER TABLE nets ALTER COLUMN h TYPE cidr USING h::cidr").await;
    assert_eq!(rows(&c, "SELECT h, pg_typeof(h) FROM nets ORDER BY id").await, [
        "10.1.2.3/32|cidr",
        "192.168.1.7/32|cidr",
        "10.1.2.3/32|cidr"
    ]);

    // Described as cidr, and sent in binary with its is-cidr byte set.
    let stmt = c.prepare("SELECT n, n::inet FROM nets WHERE id = 1").await.expect("prepare");
    assert_eq!(stmt.columns()[0].type_(), &Type::CIDR);
    assert_eq!(stmt.columns()[1].type_(), &Type::INET);
    let row = c.query_one(&stmt, &[]).await.expect("query");
    assert_eq!(row.get::<_, Raw>(0).0, [2, 8, 1, 4, 10, 0, 0, 0]);
    assert_eq!(row.get::<_, Raw>(1).0, [2, 8, 0, 4, 10, 0, 0, 0]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cidr_column_stays_one_after_a_restart() {
    let root = std::env::temp_dir().join(format!("cidr_restart_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    struct Cleanup(std::path::PathBuf);
    impl Drop for Cleanup {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    let _cleanup = Cleanup(root.clone());
    let root_text = root.to_string_lossy().into_owned();
    {
        let server = TestServer::start_file_backed(&root_text).await.expect("server");
        let c = connect(&server).await;
        run(&c, "CREATE TABLE nets (id INT PRIMARY KEY, n CIDR)").await;
        run(&c, "INSERT INTO nets VALUES (1, '10.1.2.3')").await;
    }
    let server = TestServer::start_file_backed(&root_text).await.expect("restart");
    let c = connect(&server).await;
    assert_eq!(rows(&c, "SELECT n, pg_typeof(n), abbrev(n) FROM nets").await, ["10.1.2.3/32|cidr|10.1.2.3/32"]);
    assert_eq!(code(&c, "INSERT INTO nets VALUES (2, '10.1.2.3/8')").await, "22P02");
}

/// An address cast to text carries its netmask, a single host's too, though
/// it prints without it. PostgreSQL 18's answers.
#[tokio::test(flavor = "multi_thread")]
async fn an_address_cast_to_text_has_its_netmask() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    assert_eq!(
        rows(&c, "SELECT '10.1.2.3'::inet::text, '10.1.2.3/24'::inet::text, '10.1.2.3'::cidr::text, 'fe80::1'::inet::text, '10.1.2.3'::inet").await,
        ["10.1.2.3/32|10.1.2.3/24|10.1.2.3/32|fe80::1/128|10.1.2.3"]
    );
    run(&c, "CREATE TABLE ips (id INT PRIMARY KEY, ip INET, t TEXT)").await;
    run(&c, "INSERT INTO ips VALUES (1, '10.1.2.3', '10.1.2.3'::inet), (2, '10.0.0.0/8', NULL)").await;
    assert_eq!(rows(&c, "SELECT ip::text, ip::varchar, length(ip::text), ip, host(ip) FROM ips WHERE id = 1").await, [
        "10.1.2.3/32|10.1.2.3/32|11|10.1.2.3|10.1.2.3"
    ]);
    assert_eq!(rows(&c, "SELECT id FROM ips WHERE ip::text = '10.1.2.3/32'").await, ["1"]);
    assert!(rows(&c, "SELECT id FROM ips WHERE ip::text = '10.1.2.3'").await.is_empty());
    assert_eq!(rows(&c, "SELECT id FROM ips WHERE ip::text LIKE '%/8'").await, ["2"]);
    // Stored in a text column, it is that text.
    assert_eq!(rows(&c, "SELECT t FROM ips WHERE id = 1").await, ["10.1.2.3/32"]);
    run(&c, "UPDATE ips SET t = ip").await;
    assert_eq!(rows(&c, "SELECT t FROM ips ORDER BY id").await, ["10.1.2.3/32", "10.0.0.0/8"]);
    run(&c, "UPDATE ips SET t = '10.9.9.9'::inet WHERE id = 2").await;
    run(&c, "INSERT INTO ips SELECT id + 10, ip, ip FROM ips WHERE id = 1").await;
    assert_eq!(rows(&c, "SELECT id, ip, t FROM ips WHERE id > 1 ORDER BY id").await, [
        "2|10.0.0.0/8|10.9.9.9/32",
        "11|10.1.2.3|10.1.2.3/32"
    ]);
}
