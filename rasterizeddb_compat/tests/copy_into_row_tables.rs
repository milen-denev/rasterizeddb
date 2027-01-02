//! A large `COPY … FROM STDIN` into a row table, whose rows are written many
//! at a time: what is stored, and what is refused, is what the statement
//! would have done row by row. Codes and values are PostgreSQL 18's.

use bytes::Bytes;
use futures_util::SinkExt;
use rasterizeddb_compat::TestServer;
use tokio_postgres::{Client, NoTls, SimpleQueryMessage};

async fn started() -> (TestServer, Client) {
    let server = TestServer::start().await.expect("server");
    let (client, connection) = tokio_postgres::connect(&server.url(), NoTls).await.expect("connect");
    tokio::spawn(connection);
    (server, client)
}

async fn rows(client: &Client, sql: &str) -> Vec<String> {
    let messages = client.simple_query(sql).await.unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    messages
        .iter()
        .filter_map(|m| match m {
            SimpleQueryMessage::Row(r) => {
                Some((0..r.len()).map(|i| r.get(i).unwrap_or("NULL")).collect::<Vec<_>>().join("|"))
            }
            _ => None,
        })
        .collect()
}

/// Sends `lines` in many messages, as a client that reads a file does: the
/// first ones are written as statements, the rest by the lane.
async fn copy(client: &Client, sql: &str, lines: impl Iterator<Item = String>) -> Result<u64, tokio_postgres::Error> {
    let sink = client.copy_in(sql).await?;
    futures_util::pin_mut!(sink);
    let mut message = String::new();
    for line in lines {
        message.push_str(&line);
        message.push('\n');
        if message.len() > 32 << 10 {
            sink.send(Bytes::from(std::mem::take(&mut message))).await?;
        }
    }
    sink.send(Bytes::from(message)).await?;
    sink.finish().await
}

fn code(result: Result<u64, tokio_postgres::Error>) -> Option<String> {
    result.expect_err("the copy fails").code().map(|c| c.code().to_string())
}

const N: i64 = 20_000;

/// Every seventh `b` is NULL; the text holds what a statement would quote.
fn line(i: i64) -> String {
    let b = if i % 7 == 0 { "\\N".to_string() } else { format!("it's {i} \\\\ é") };
    format!("{i}\t{b}\t{}.25", i % 100)
}

const SUMS: &str = "SELECT count(*), sum(id), count(b), sum(v), min(b), max(length(b)) FROM";

#[tokio::test(flavor = "multi_thread")]
async fn every_kind_of_row_table_holds_what_was_sent() {
    let (_server, c) = started().await;
    for (table, columns) in [
        ("bare", "id BIGINT, b TEXT, v NUMERIC(10,2)"),
        ("keyed", "id BIGINT PRIMARY KEY, b TEXT, v NUMERIC(10,2)"),
        ("ruled", "id BIGINT NOT NULL UNIQUE, b VARCHAR(40), v NUMERIC(10,2) CHECK (v >= 0)"),
    ] {
        c.batch_execute(&format!("CREATE TABLE {table} ({columns}); CREATE INDEX {table}_v ON {table} (v)")).await.expect("create");
        let n = copy(&c, &format!("COPY {table} (id, b, v) FROM STDIN"), (1..=N).map(line)).await.expect("copy");
        assert_eq!(n, N as u64);
        assert_eq!(
            rows(&c, &format!("{SUMS} {table}")).await,
            ["20000|200010000|17143|995000.00|it's 1 \\ é|14"],
            "{table}"
        );
        // Through the key or a filter, and through the index.
        assert_eq!(rows(&c, &format!("SELECT b, v FROM {table} WHERE id = 19997")).await, ["it's 19997 \\ é|97.25"]);
        assert_eq!(rows(&c, &format!("SELECT count(*) FROM {table} WHERE v = 7.25")).await, ["200"]);
        // Emptied, vacuumed and loaded again, into the room it had.
        c.batch_execute(&format!("DELETE FROM {table} WHERE id % 3 <> 0")).await.expect("delete");
        c.batch_execute(&format!("VACUUM {table}")).await.expect("vacuum");
        let again = (1..=N).filter(|i| i % 3 != 0).map(line);
        copy(&c, &format!("COPY {table} (id, b, v) FROM STDIN"), again).await.expect("copy again");
        assert_eq!(
            rows(&c, &format!("{SUMS} {table}")).await,
            ["20000|200010000|17143|995000.00|it's 1 \\ é|14"],
            "{table} loaded again"
        );
        assert_eq!(rows(&c, &format!("SELECT b, v FROM {table} WHERE id = 19997")).await, ["it's 19997 \\ é|97.25"]);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_late_row_that_is_refused_leaves_nothing() {
    let (_server, c) = started().await;
    c.batch_execute(
        "CREATE TABLE r (id BIGINT PRIMARY KEY, b VARCHAR(30) NOT NULL, v NUMERIC(10,2) CHECK (v >= 0));
         INSERT INTO r VALUES (-1, 'kept', 1)",
    )
    .await
    .expect("create");
    let good = |i: i64| format!("{i}\ttext {i}\t1.5");
    for (last, expected) in [
        ("15\tagain\t1", "23505"),
        ("-1\tthere before\t1", "23505"),
        ("30000\tx\t-1", "23514"),
        ("30000\t\\N\t1", "23502"),
        ("30000\tlonger than the thirty characters it may have\t1", "22001"),
        ("many\tx\t1", "22P02"),
        ("30000\tx", "22P04"),
    ] {
        let lines = (1..=N).map(good).chain([last.to_string()]).chain((N + 1..N + 100).map(good));
        assert_eq!(code(copy(&c, "COPY r (id, b, v) FROM STDIN", lines).await).as_deref(), Some(expected), "{last}");
        assert_eq!(rows(&c, "SELECT id, b FROM r").await, ["-1|kept"], "{last}");
    }
    // In a block, with it.
    c.batch_execute("BEGIN").await.expect("begin");
    copy(&c, "COPY r (id, b, v) FROM STDIN", (1..=N).map(good)).await.expect("copy");
    assert_eq!(rows(&c, "SELECT count(*) FROM r").await, ["20001"]);
    c.batch_execute("ROLLBACK").await.expect("rollback");
    assert_eq!(rows(&c, "SELECT id, b FROM r").await, ["-1|kept"]);
}

/// What the copy leaves out: a default, a serial, an identity, a computed
/// column, and what a trigger writes.
#[tokio::test(flavor = "multi_thread")]
async fn what_the_copy_leaves_out_is_filled_in() {
    let (_server, c) = started().await;
    c.batch_execute(
        "CREATE TABLE d (id SERIAL PRIMARY KEY, a INT, n INT DEFAULT 7, z TEXT);
         CREATE TABLE i (id INT GENERATED BY DEFAULT AS IDENTITY, a INT);
         CREATE TABLE g (a INT, twice INT GENERATED ALWAYS AS (a * 2) STORED);
         CREATE TABLE seen (a INT);
         CREATE TABLE t (a INT);
         CREATE FUNCTION note() RETURNS trigger LANGUAGE plpgsql AS
             $$ BEGIN INSERT INTO seen VALUES (NEW.a); RETURN NEW; END $$;
         CREATE TRIGGER noted AFTER INSERT ON t FOR EACH ROW EXECUTE FUNCTION note()",
    )
    .await
    .expect("create");
    let one = || (1..=N).map(|i| i.to_string());
    copy(&c, "COPY d (a) FROM STDIN", one()).await.expect("d");
    assert_eq!(
        rows(&c, "SELECT count(*), count(DISTINCT id), min(id), max(id), sum(n), count(z), sum(a) FROM d").await,
        ["20000|20000|1|20000|140000|0|200010000"]
    );
    copy(&c, "COPY i (a) FROM STDIN", one()).await.expect("i");
    assert_eq!(rows(&c, "SELECT count(DISTINCT id), max(id) FROM i").await, ["20000|20000"]);
    copy(&c, "COPY i (id, a) FROM STDIN", (1..=N).map(|i| format!("{}\t{i}", i + 50_000))).await.expect("i, ids given");
    assert_eq!(rows(&c, "SELECT count(DISTINCT id), max(id) FROM i").await, ["40000|70000"]);
    copy(&c, "COPY g (a) FROM STDIN", one()).await.expect("g");
    assert_eq!(rows(&c, "SELECT count(*) FROM g WHERE twice = a * 2").await, ["20000"]);
    copy(&c, "COPY t FROM STDIN", (1..=500).map(|i| i.to_string())).await.expect("t");
    assert_eq!(rows(&c, "SELECT count(*), sum(a) FROM seen").await, ["500|125250"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn rows_of_a_partitioned_table_go_to_their_partitions() {
    let (_server, c) = started().await;
    // (A partition that is itself partitioned is refused, 0A000: two tables,
    // one by range and one by list with a default partition.)
    c.batch_execute(
        "CREATE TABLE p (id INT, k TEXT, n INT) PARTITION BY RANGE (id);
         CREATE TABLE p1 PARTITION OF p FOR VALUES FROM (0) TO (10000);
         CREATE TABLE p2 PARTITION OF p FOR VALUES FROM (10000) TO (20000);
         CREATE TABLE l (id INT, k TEXT, n INT) PARTITION BY LIST (k);
         CREATE TABLE la PARTITION OF l FOR VALUES IN ('a');
         CREATE TABLE lb PARTITION OF l DEFAULT",
    )
    .await
    .expect("create");
    let line = |i: i64| format!("{i}\t{}\t1", if i % 4 == 0 { "a" } else { "b" });
    for table in ["p", "l"] {
        copy(&c, &format!("COPY {table} (id, k, n) FROM STDIN"), (0..N).map(line)).await.expect("copy");
        assert_eq!(rows(&c, &format!("SELECT count(*), sum(id) FROM {table}")).await, ["20000|199990000"], "{table}");
    }
    for (part, n) in [("p1", "10000"), ("p2", "10000"), ("la", "5000"), ("lb", "15000")] {
        assert_eq!(rows(&c, &format!("SELECT count(*) FROM {part}")).await, [n], "{part}");
    }
    let past = (0..N).chain([20_000]).map(line);
    assert_eq!(code(copy(&c, "COPY p (id, k, n) FROM STDIN", past).await).as_deref(), Some("23514"));
    assert_eq!(rows(&c, "SELECT count(*) FROM p").await, ["20000"]);
}

/// The escape is the quote, whichever it is, where none is given: `ESCAPE`
/// defaulted to `"`, so a doubled `~` was lost.
#[tokio::test(flavor = "multi_thread")]
async fn a_csv_escape_is_the_quote_unless_given() {
    let (_server, c) = started().await;
    c.batch_execute("CREATE TABLE q (id INT PRIMARY KEY, v TEXT)").await.expect("create");
    let lines = || ["1,~a~~b~", "2,~a\"~", "3,~c~"].into_iter().map(String::from);
    for sql in ["COPY q FROM STDIN (FORMAT csv, QUOTE '~')", "COPY q FROM STDIN WITH CSV QUOTE '~'"] {
        c.batch_execute("DELETE FROM q").await.expect("empty");
        assert_eq!(copy(&c, sql, lines()).await.expect("copy"), 3);
        assert_eq!(rows(&c, "SELECT v FROM q ORDER BY id").await, ["a~b", "a\"", "c"]);
    }
    let out = c.copy_out("COPY q TO STDOUT (FORMAT csv, QUOTE '~')").await.expect("copy out");
    let out: Vec<Bytes> = futures_util::TryStreamExt::try_collect(out).await.expect("rows");
    assert_eq!(String::from_utf8(out.concat()).unwrap(), "1,~a~~b~\n2,a\"\n3,c\n");
    c.batch_execute("DELETE FROM q").await.expect("empty");
    copy(&c, "COPY q FROM STDIN (FORMAT csv, QUOTE '~', ESCAPE '\\')", ["1,~a\\~b~".to_string()].into_iter()).await.expect("copy");
    assert_eq!(rows(&c, "SELECT v FROM q").await, ["a~b"]);
}
