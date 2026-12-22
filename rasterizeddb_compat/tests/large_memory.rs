//! Large statements under `--memory-limit`: they wait for memory, and one that
//! can have none is refused with its connection and its transaction as any
//! failed statement leaves them. Alone in its file: the limit is the process's.
#![cfg(target_os = "linux")]

use rasterizeddb_compat::TestServer;
use tokio_postgres::{Client, NoTls};

async fn connect(url: &str) -> Client {
    let (c, conn) = tokio_postgres::connect(url, NoTls).await.expect("connect");
    tokio::spawn(conn);
    c
}

/// The process's memory without the pages of files, in MiB.
fn own_mib() -> u64 {
    let status = std::fs::read_to_string("/proc/self/status").expect("status");
    let line = status.lines().find_map(|l| l.strip_prefix("RssAnon:")).expect("RssAnon");
    line.split_whitespace().next().unwrap().parse::<u64>().unwrap() / 1024
}

const PUT: &str = "INSERT INTO t (k, v) VALUES ($1, $2) ON CONFLICT (k) DO UPDATE SET v = EXCLUDED.v";
const GET: &str = "SELECT v FROM t WHERE k = $1";
const MB: usize = 1 << 20;

fn code(e: &tokio_postgres::Error) -> Option<&str> {
    e.code().map(|c| c.code())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn large_statements_wait_for_memory_or_are_refused() {
    let dir = std::env::temp_dir().join(format!("rdb_large_memory_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("a directory");
    let server = TestServer::start_file_backed(dir.to_str().unwrap()).await.expect("server");
    let c = connect(&server.url()).await;
    c.batch_execute("CREATE TABLE t (k INT PRIMARY KEY, v BYTEA NOT NULL)").await.expect("table");
    // Room for two values of 20 MB and not three; the clients of this very
    // process hold theirs besides.
    let values: Vec<std::sync::Arc<Vec<u8>>> = (0..8u8).map(|n| std::sync::Arc::new(vec![n + 1; 20 * MB])).collect();
    rasterizeddb_core::core::memory_guard::start((own_mib() + 700) << 20);

    let url = server.url();
    let mut writers = Vec::new();
    for (k, v) in values.iter().cloned().enumerate() {
        let url = url.clone();
        writers.push(tokio::spawn(async move { connect(&url).await.execute(PUT, &[&(k as i32), &&v[..]]).await }));
    }
    for w in writers {
        assert_eq!(w.await.unwrap().expect("each is stored"), 1);
    }
    let mut readers = Vec::new();
    for (k, v) in values.iter().cloned().enumerate() {
        let url = url.clone();
        readers.push(tokio::spawn(async move {
            let row = connect(&url).await.query_one(GET, &[&(k as i32)]).await.expect("each is read");
            assert!(row.get::<_, &[u8]>(0) == &v[..], "value {k}");
        }));
    }
    for r in readers {
        r.await.unwrap();
    }
    drop(values);

    // More than there can ever be: refused at once, and the session goes on.
    let began = std::time::Instant::now();
    let vast = vec![9u8; 400 * MB];
    let e = c.execute(PUT, &[&100i32, &vast]).await.expect_err("no room");
    assert_eq!(code(&e), Some("53200"), "{e:?}");
    assert!(began.elapsed() < std::time::Duration::from_secs(25), "{:?}", began.elapsed());
    c.batch_execute("BEGIN").await.expect("begin");
    assert_eq!(c.execute(PUT, &[&101i32, &vec![1u8]]).await.expect("small"), 1);
    let e = c.execute(PUT, &[&100i32, &vast]).await.expect_err("no room");
    assert_eq!(code(&e), Some("53200"), "{e:?}");
    let e = c.execute(PUT, &[&102i32, &vec![1u8]]).await.expect_err("the block failed");
    assert_eq!(code(&e), Some("25P02"), "{e:?}");
    c.batch_execute("COMMIT").await.expect("commit, which rolls back");
    assert_eq!(c.query_one("SELECT count(*) FROM t WHERE k >= 100", &[]).await.expect("count").get::<_, i64>(0), 0);
    let _ = std::fs::remove_dir_all(&dir);
}
