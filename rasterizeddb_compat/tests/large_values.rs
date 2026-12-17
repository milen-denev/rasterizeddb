//! Large bound `bytea` values kept out of the statement's text. Alone in its
//! file: what was kept out is counted for the whole process.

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

/// A large value stays out of the statement's text where nothing else reads
/// it (`core::set_aside`), and is read as ever where something does.
#[tokio::test(flavor = "multi_thread")]
async fn a_large_value_is_stored_whole_whoever_reads_it() {
    use std::sync::atomic::Ordering::Relaxed;
    let taken = || rasterizeddb_core::core::set_aside::USED.load(Relaxed);
    let server = TestServer::start().await.expect("server");
    let mut c = connect(&server.url()).await;
    c.batch_execute("CREATE TABLE t (k BYTEA PRIMARY KEY, v BYTEA NOT NULL)").await.expect("table");
    c.batch_execute(
        "CREATE TABLE checked (k INT PRIMARY KEY, v BYTEA CHECK (length(v) > 100)); \
         CREATE TABLE seen (n INT); CREATE TABLE fired (k INT PRIMARY KEY, v BYTEA); \
         CREATE FUNCTION note() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO seen VALUES (length(NEW.v)); RETURN NEW; END $$; \
         CREATE TRIGGER noted AFTER INSERT ON fired FOR EACH ROW EXECUTE FUNCTION note()",
    )
    .await
    .expect("tables");
    let of = |byte: u8| vec![byte; 300_000];

    let before = taken();
    assert_eq!(c.execute(UPSERT, &[&key(1), &of(1)]).await.expect("insert"), 1);
    assert_eq!(c.query_one(GET, &[&key(1)]).await.expect("read").get::<_, Vec<u8>>(0), of(1));
    assert_eq!(c.execute(UPSERT, &[&key(1), &of(2)]).await.expect("replace"), 1);
    assert_eq!(c.query_one(GET, &[&key(1)]).await.expect("read").get::<_, Vec<u8>>(0), of(2));
    for byte in 3..7 {
        assert_eq!(c.execute("UPDATE t SET v = $1 WHERE k = $2", &[&of(byte), &key(1)]).await.expect("update"), 1);
        assert_eq!(c.query_one(GET, &[&key(1)]).await.expect("read").get::<_, Vec<u8>>(0), of(byte));
    }
    // Cast to what it is, or sent as text and cast (a `text` parameter's
    // binary form is the text).
    let cast = "INSERT INTO t (k, v) VALUES ($1, $2::bytea) ON CONFLICT (k) DO UPDATE SET v = EXCLUDED.v";
    assert_eq!(c.execute(cast, &[&key(1), &of(5)]).await.expect("cast"), 1);
    assert_eq!(c.query_one(GET, &[&key(1)]).await.expect("read").get::<_, Vec<u8>>(0), of(5));
    let as_text = c.prepare_typed(cast, &[tokio_postgres::types::Type::BYTEA, tokio_postgres::types::Type::TEXT]).await.expect("prepare");
    assert_eq!(c.execute(&as_text, &[&key(1), &format!("\\x{}", "06".repeat(300_000))]).await.expect("text"), 1);
    assert_eq!(c.query_one(GET, &[&key(1)]).await.expect("read").get::<_, Vec<u8>>(0), of(6));
    let odd = c.execute(&as_text, &[&key(1), &format!("\\x{}0", "06".repeat(300_000))]).await.expect_err("an odd digit");
    assert_eq!(odd.code().map(|s| s.code()), Some("22023"), "{odd:?}");

    // Decoded by the statement, from either encoding, and refused as ever
    // when it is neither.
    let text = tokio_postgres::types::Type::TEXT;
    let decoded = |encoding: &str| {
        format!("INSERT INTO t (k, v) VALUES ($1, decode($2, '{encoding}')) ON CONFLICT (k) DO UPDATE SET v = EXCLUDED.v")
    };
    let from_hex = c.prepare_typed(&decoded("hex"), &[tokio_postgres::types::Type::BYTEA, text.clone()]).await.expect("prepare");
    assert_eq!(c.execute(&from_hex, &[&key(1), &"0b".repeat(300_000)]).await.expect("hex"), 1);
    assert_eq!(c.query_one(GET, &[&key(1)]).await.expect("read").get::<_, Vec<u8>>(0), of(11));
    for bad in ["0b".repeat(300_000) + "0", "0g".repeat(300_000)] {
        let e = c.execute(&from_hex, &[&key(1), &bad]).await.expect_err("not hexadecimal");
        assert_eq!(e.code().map(|s| s.code()), Some("22023"), "{e:?}");
    }
    // A small one is the statement's to decode, with the same plan.
    assert_eq!(c.execute(&from_hex, &[&key(3), &"0b0c"]).await.expect("small"), 1);
    assert_eq!(c.query_one(GET, &[&key(3)]).await.expect("read").get::<_, Vec<u8>>(0), vec![11, 12]);
    let from_base64 = c.prepare_typed(&decoded("base64"), &[tokio_postgres::types::Type::BYTEA, text]).await.expect("prepare");
    assert_eq!(c.execute(&from_base64, &[&key(1), &"BgYG".repeat(100_000)]).await.expect("base64"), 1);
    assert_eq!(c.query_one(GET, &[&key(1)]).await.expect("read").get::<_, Vec<u8>>(0), of(6));

    // Undone with its transaction, and one refused leaves nothing.
    let tx = c.transaction().await.expect("begin");
    tx.execute(UPSERT, &[&key(1), &of(9)]).await.expect("insert");
    assert_eq!(tx.query_one(GET, &[&key(1)]).await.expect("read").get::<_, Vec<u8>>(0), of(9));
    tx.rollback().await.expect("rollback");
    assert_eq!(c.query_one(GET, &[&key(1)]).await.expect("read").get::<_, Vec<u8>>(0), of(6));
    let twice = c.execute("INSERT INTO t (k, v) VALUES ($1, $2)", &[&key(1), &of(8)]).await.expect_err("a duplicate");
    assert_eq!(twice.code().map(|s| s.code()), Some("23505"), "{twice:?}");
    assert_eq!(taken() - before, 12, "each of these stays out of the text");

    // From a few hundred bytes on, with every byte value, on a new row and
    // over another.
    let before = taken();
    let sizes = [31, 32, 33, 511, 512, 513, 2_047, 2_048, 20_000, 70_000];
    for (turn, shift) in [(0u32, 0usize), (1, 91)] {
        for size in sizes {
            let value: Vec<u8> = (0..size).map(|i| (i * 7 + i / 256 + shift) as u8).collect();
            assert_eq!(c.execute(UPSERT, &[&key(1_000 + size as u32), &value]).await.expect("insert"), 1, "{size} {turn}");
            assert_eq!(c.query_one(GET, &[&key(1_000 + size as u32)]).await.expect("read").get::<_, Vec<u8>>(0), value, "{size} {turn}");
        }
    }
    assert_eq!(taken() - before, 12, "the six of 512 bytes and more, twice");
    c.execute("DELETE FROM t WHERE k > $1", &[&key(1_000)]).await.expect("delete");

    // Read by a check, a trigger, the statement's own answer or a function.
    let before = taken();
    assert_eq!(c.execute("INSERT INTO checked (k, v) VALUES ($1, $2)", &[&1i32, &of(1)]).await.expect("checked"), 1);
    assert_eq!(c.execute("INSERT INTO fired (k, v) VALUES ($1, $2)", &[&1i32, &of(1)]).await.expect("fired"), 1);
    assert_eq!(c.query_one("SELECT n FROM seen", &[]).await.expect("seen").get::<_, i32>(0), 300_000);
    let told = c.query_one("INSERT INTO t (k, v) VALUES ($1, $2) RETURNING length(v)", &[&key(2), &of(1)]).await.expect("returning");
    assert_eq!(told.get::<_, i32>(0), 300_000);
    assert_eq!(c.query_one("SELECT length($1::bytea)", &[&of(1)]).await.expect("length").get::<_, i32>(0), 300_000);
    assert_eq!(taken() - before, 0);
}
