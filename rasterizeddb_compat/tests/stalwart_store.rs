//! What the Stalwart mail server sends to store mail
//! (`crates/store/src/backend/postgres`, sql.rs, blob.rs, read.rs,
//! write/flight.rs): keys and values of `bytea`, counters, ranges, whole
//! messages of tens of megabytes, and many connections writing at once.

use rasterizeddb_compat::TestServer;
use tokio_postgres::{Client, NoTls};

async fn connect(url: &str) -> Client {
    let (c, conn) = tokio_postgres::connect(url, NoTls).await.expect("connect");
    tokio::spawn(conn);
    c
}

async fn tables(c: &Client) {
    for sql in [
        "CREATE TABLE IF NOT EXISTS t (k BYTEA PRIMARY KEY, v BYTEA NOT NULL) WITH (fillfactor = 85)",
        "CREATE TABLE IF NOT EXISTS p (k BYTEA PRIMARY KEY)",
        "CREATE TABLE IF NOT EXISTS n (k BYTEA PRIMARY KEY, v BIGINT NOT NULL DEFAULT 0) WITH (fillfactor = 60)",
    ] {
        c.execute(sql, &[]).await.unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    }
}

const UPSERT: &str = "INSERT INTO t (k, v) VALUES ($1, $2) ON CONFLICT (k) DO UPDATE SET v = EXCLUDED.v";
const GET: &str = "SELECT v FROM t WHERE k = $1";
const ADD: &str = "INSERT INTO n (k, v) VALUES ($1, $2) ON CONFLICT (k) DO UPDATE SET v = n.v + EXCLUDED.v RETURNING v";

fn key(n: u32) -> Vec<u8> {
    // With bytes a text form must escape.
    [&[0u8, b'\\', b'"', 0xff, b','][..], &n.to_be_bytes()].concat()
}

#[tokio::test(flavor = "multi_thread")]
async fn every_storage_statement_answers() {
    let server = TestServer::start().await.expect("server");
    let mut c = connect(&server.url()).await;
    tables(&c).await;
    for n in 0..40u32 {
        assert_eq!(c.execute(UPSERT, &[&key(n), &vec![n as u8; 5]]).await.expect("upsert"), 1);
    }
    assert_eq!(c.execute(UPSERT, &[&key(7), &b"again".to_vec()]).await.expect("upsert"), 1);

    // Several keys at once, locked and not.
    let wanted: Vec<Vec<u8>> = [30, 7, 2, 900].into_iter().map(key).collect();
    let keys = |rows: Vec<tokio_postgres::Row>| rows.iter().map(|r| r.get::<_, Vec<u8>>(0)).collect::<Vec<_>>();
    let points = "SELECT k, v FROM t WHERE k = ANY(((SELECT $1::bytea[]))::bytea[]) ORDER BY k";
    let rows = c.query(points, &[&wanted]).await.expect("points");
    assert_eq!(rows[1].get::<_, Vec<u8>>(1), b"again");
    assert_eq!(keys(rows), [key(2), key(7), key(30)]);
    let tx = c.build_transaction().isolation_level(tokio_postgres::IsolationLevel::ReadCommitted).start().await.expect("begin");
    assert_eq!(keys(tx.query(&format!("{points} FOR UPDATE"), &[&wanted]).await.expect("locked points")).len(), 3);
    assert!(tx.query_opt("SELECT v FROM t WHERE k = $1 FOR UPDATE", &[&key(900)]).await.expect("locked").is_none());
    assert_eq!(tx.execute("UPDATE t SET v = $2 WHERE k = $1", &[&key(2), &b"two".to_vec()]).await.expect("update"), 1);
    tx.commit().await.expect("commit");
    let direct: Vec<Vec<u8>> = vec![key(1), key(2)];
    assert_eq!(keys(c.query("SELECT k FROM t WHERE k = ANY($1) ORDER BY k", &[&direct]).await.expect("any")), direct);

    // Ranges.
    let (from, to) = (key(10), key(20));
    let range = c.query("SELECT k, v FROM t WHERE k >= $1 AND k <= $2 ORDER BY k DESC LIMIT $3", &[&from, &to, &3i64]).await.expect("range");
    assert_eq!(keys(range), [key(20), key(19), key(18)]);
    let two = "SELECT k FROM t WHERE (k >= $1 AND k <= $2) OR (k >= $3 AND k <= $4) ORDER BY k ASC";
    assert_eq!(keys(c.query(two, &[&key(1), &key(2), &key(38), &key(90)]).await.expect("ranges")), [key(1), key(2), key(38), key(39)]);
    let boundary = c.query_opt("SELECT k FROM t WHERE k >= $1 AND k < $2 ORDER BY k ASC LIMIT 1 OFFSET $3", &[&from, &to, &4i64]).await;
    assert_eq!(boundary.expect("boundary").expect("a key").get::<_, Vec<u8>>(0), key(14));

    // Presence and counters.
    let present = "INSERT INTO p (k) VALUES ($1) ON CONFLICT (k) DO NOTHING";
    assert_eq!(c.execute(present, &[&key(1)]).await.expect("present"), 1);
    assert_eq!(c.execute(present, &[&key(1)]).await.expect("present"), 0);
    assert_eq!(c.query_one(ADD, &[&key(1), &5i64]).await.expect("add").get::<_, i64>(0), 5);
    assert_eq!(c.query_one(ADD, &[&key(1), &-2i64]).await.expect("add").get::<_, i64>(0), 3);
    let bounded = "INSERT INTO n (k, v) VALUES ($1, CASE WHEN $2::BIGINT <= $3::BIGINT THEN $2::BIGINT END) ON CONFLICT (k) DO UPDATE \
                   SET v = CASE WHEN n.v + $2::BIGINT <= $3::BIGINT THEN n.v + $2::BIGINT END RETURNING v";
    assert_eq!(c.query_one(bounded, &[&key(1), &4i64, &10i64]).await.expect("in the quota").get::<_, i64>(0), 7);
    let over = c.query_one(bounded, &[&key(1), &4i64, &10i64]).await.expect_err("over the quota");
    assert_eq!(over.code().map(|s| s.code()), Some("23502"), "{over:?}");
    assert_eq!(c.execute("UPDATE n SET v = v + $1 WHERE k = $2", &[&-7i64, &key(1)]).await.expect("decrement"), 1);
    assert_eq!(c.execute("DELETE FROM n WHERE v = 0 AND k >= $1 AND k < $2", &[&key(0), &key(5)]).await.expect("purge"), 1);

    let gone: Vec<Vec<u8>> = vec![key(3), key(4), key(901)];
    assert_eq!(c.execute("DELETE FROM t WHERE k = ANY(((SELECT $1::bytea[]))::bytea[])", &[&gone]).await.expect("delete keys"), 2);
    assert_eq!(c.execute("DELETE FROM t WHERE k >= $1 AND k < $2", &[&key(10), &key(20)]).await.expect("delete range"), 10);
    assert_eq!(c.query_one("SELECT count(*) FROM t", &[]).await.expect("count").get::<_, i64>(0), 28);
}

/// A message is one value: 25 and 50 MB, stored, replaced, read back and
/// deleted, with a small write from another connection meanwhile.
#[tokio::test(flavor = "multi_thread")]
async fn a_message_of_tens_of_megabytes_is_kept_whole() {
    let server = TestServer::start().await.expect("server");
    let (c, other) = (connect(&server.url()).await, connect(&server.url()).await);
    tables(&c).await;
    let message = |size: usize, seed: u32| -> Vec<u8> {
        let mut x = seed | 1;
        (0..size)
            .map(|_| {
                x ^= x << 13;
                x ^= x >> 17;
                x ^= x << 5;
                x as u8
            })
            .collect()
    };
    for (n, megabytes) in [(1u32, 25usize), (2, 50), (1, 50)] {
        let sent = message(megabytes << 20, n + megabytes as u32);
        let started = std::time::Instant::now();
        let k = key(n);
        let beside = key(1000 + n + megabytes as u32);
        let large: [&(dyn tokio_postgres::types::ToSql + Sync); 2] = [&k, &sent];
        let one: [&(dyn tokio_postgres::types::ToSql + Sync); 1] = [&beside];
        let (stored, small) =
            tokio::join!(c.execute(UPSERT, &large), other.execute("INSERT INTO p (k) VALUES ($1)", &one));
        assert_eq!(stored.unwrap_or_else(|e| panic!("{megabytes} MB: {e:?}")), 1);
        assert_eq!(small.expect("a small write beside it"), 1);
        let wrote = started.elapsed();
        let started = std::time::Instant::now();
        let read: Vec<u8> = c.query_one(GET, &[&k]).await.unwrap_or_else(|e| panic!("{megabytes} MB: {e:?}")).get(0);
        println!("{megabytes} MB: stored in {wrote:?}, read in {:?}", started.elapsed());
        assert!(read == sent, "{megabytes} MB came back {} bytes, other than sent", read.len());
    }
    assert_eq!(c.execute("DELETE FROM t WHERE k = $1", &[&key(2)]).await.expect("delete"), 1);
    assert!(c.query_opt(GET, &[&key(2)]).await.expect("read").is_none());
}

/// Many deliveries at once: each a message, an index entry and a shared
/// counter in one transaction, tried again when the server says to. No
/// count is lost and no message is half there.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn many_deliveries_at_once_all_count() {
    const WRITERS: u32 = 32;
    const EACH: u32 = 20;
    let server = TestServer::start().await.expect("server");
    let c = connect(&server.url()).await;
    tables(&c).await;
    let started = std::time::Instant::now();
    let mut writers = Vec::new();
    for w in 0..WRITERS {
        let url = server.url();
        writers.push(tokio::spawn(async move {
            let mut c = connect(&url).await;
            let mut retries = 0u32;
            for m in 0..EACH {
                let id = key(w * 1000 + m);
                let body = vec![(w + m) as u8; 20_000];
                loop {
                    let done: Result<(), tokio_postgres::Error> = async {
                        let tx =
                            c.build_transaction().isolation_level(tokio_postgres::IsolationLevel::ReadCommitted).start().await?;
                        tx.execute(UPSERT, &[&id, &body]).await?;
                        tx.execute("INSERT INTO p (k) VALUES ($1) ON CONFLICT (k) DO NOTHING", &[&id]).await?;
                        tx.query_one(ADD, &[&key(1), &1i64]).await?;
                        tx.commit().await
                    }
                    .await;
                    match done {
                        Ok(()) => break,
                        Err(e) if e.code().is_some_and(|s| ["40001", "40P01"].contains(&s.code())) && retries < 5000 => retries += 1,
                        Err(e) => panic!("writer {w}, message {m}: {e:?}"),
                    }
                }
            }
            retries
        }));
    }
    let mut retries = 0;
    for w in writers {
        retries += w.await.expect("a writer");
    }
    let all = i64::from(WRITERS * EACH);
    println!("{all} deliveries from {WRITERS} connections in {:?}, {retries} tried again", started.elapsed());
    assert_eq!(c.query_one("SELECT v FROM n", &[]).await.expect("counter").get::<_, i64>(0), all);
    assert_eq!(c.query_one("SELECT count(*) FROM p", &[]).await.expect("index").get::<_, i64>(0), all);
    assert_eq!(c.query_one("SELECT count(*) FROM t WHERE length(v) = 20000", &[]).await.expect("bodies").get::<_, i64>(0), all);
}
