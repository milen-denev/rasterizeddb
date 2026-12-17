//! The largest value one column holds, through the wire and a restart.

use rasterizeddb_compat::TestServer;
use tokio_postgres::{Client, NoTls};

async fn connect(url: &str) -> Client {
    let (c, conn) = tokio_postgres::connect(url, NoTls).await.expect("connect");
    tokio::spawn(conn);
    c
}

const UPSERT: &str = "INSERT INTO t (k, v) VALUES ($1, $2) ON CONFLICT (k) DO UPDATE SET v = EXCLUDED.v";
const GET: &str = "SELECT v FROM t WHERE k = $1";

fn key(n: u32) -> Vec<u8> {
    n.to_be_bytes().to_vec()
}

/// The largest stored value is 256 MiB (it was 64): a mail server keeps a
/// whole message, 150 MB and more, in one column. One over it is refused and
/// changes nothing, whether its row is new or there already.
#[tokio::test(flavor = "multi_thread")]
async fn a_value_of_a_hundred_megabytes_is_stored_and_read_back() {
    let dir = std::env::temp_dir().join(format!("rdb_large_values_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("a directory");
    let root = dir.to_str().unwrap().to_string();
    let of = |mb: usize| -> Vec<u8> {
        let mut x = 0x9e37_79b9_7f4a_7c15u64 ^ mb as u64;
        let mut v = Vec::with_capacity(mb << 20);
        while v.len() < mb << 20 {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            v.extend_from_slice(&x.to_le_bytes());
        }
        v
    };
    {
        let server = TestServer::start_file_backed(&root).await.expect("server");
        let c = connect(&server.url()).await;
        c.batch_execute("CREATE TABLE t (k BYTEA PRIMARY KEY, v BYTEA NOT NULL)").await.expect("table");
        for mb in [8, 65, 150] {
            assert_eq!(c.execute(UPSERT, &[&key(mb as u32), &of(mb)]).await.expect("insert"), 1);
        }
        let vast = of(257);
        for (sql, row) in [(UPSERT, 257), (UPSERT, 8), ("UPDATE t SET v = $2 WHERE k = $1", 8)] {
            let e = c.execute(sql, &[&key(row), &vast]).await.expect_err("over the limit");
            assert!(format!("{e:?}").contains("limit of a stored value"), "{e:?}");
            assert_eq!(e.code().map(|c| c.code()), Some("54000"), "{e:?}");
        }
        drop(vast);
        assert!(c.query_opt(GET, &[&key(257)]).await.expect("read").is_none());
        for mb in [8, 65, 150] {
            assert!(c.query_one(GET, &[&key(mb as u32)]).await.expect("read").get::<_, Vec<u8>>(0) == of(mb), "{mb} MiB");
        }
    }
    let server = TestServer::start_file_backed(&root).await.expect("restart");
    let c = connect(&server.url()).await;
    for mb in [8, 65, 150] {
        assert!(c.query_one(GET, &[&key(mb as u32)]).await.expect("read").get::<_, Vec<u8>>(0) == of(mb), "{mb} MiB after a restart");
    }
    drop(server);
    let _ = std::fs::remove_dir_all(&dir);
}
