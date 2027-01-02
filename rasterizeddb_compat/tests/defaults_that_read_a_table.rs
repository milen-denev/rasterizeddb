//! A column `DEFAULT` that calls a function which reads a table: worked out
//! at each write, in its transaction. Through 1.2.9 it was worked out once,
//! when the table was declared. The answers are PostgreSQL 18's where a
//! comment does not say otherwise.

use rasterizeddb_compat::TestServer;
use tokio_postgres::{Client, NoTls, SimpleQueryMessage};

async fn started() -> (TestServer, Client) {
    let server = TestServer::start().await.expect("server");
    let (client, conn) = tokio_postgres::connect(&server.url(), NoTls).await.expect("connect");
    tokio::spawn(conn);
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

async fn hold(client: &Client, statements: &[(&str, &[&str])]) {
    let mut wrong = Vec::new();
    for (sql, expected) in statements {
        let got = ask(client, sql).await;
        if got != *expected {
            wrong.push(format!("{sql}\n   expected {expected:?}\n   got      {got:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// `s` with 10 and 20, and `g_s(k)`, the value there.
const SETUP: &str = "CREATE TABLE s(id int primary key, v int); INSERT INTO s VALUES (1,10),(2,20); \
     CREATE FUNCTION g_s(k int) RETURNS int LANGUAGE sql AS $$ SELECT v FROM s WHERE id = k $$";

async fn holds(statements: &[(&str, &[&str])]) {
    let (_server, client) = started().await;
    client.batch_execute(SETUP).await.expect("setup");
    hold(&client, statements).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn each_write_takes_the_value_of_its_moment() {
    holds(&[
        ("CREATE TABLE df(id int primary key, v int DEFAULT g_s(2), w int)", &[]),
        ("INSERT INTO df(id) VALUES (1)", &[]),
        ("UPDATE s SET v = 21 WHERE id = 2", &[]),
        ("INSERT INTO df(id) VALUES (2),(3) RETURNING id, v", &["2|21", "3|21"]),
        ("INSERT INTO df(id, v) VALUES (4, DEFAULT), (5, 7) RETURNING v", &["21", "7"]),
        ("INSERT INTO df(id) SELECT 6 RETURNING v", &["21"]),
        // What the same transaction wrote is seen, and taken back with it.
        ("BEGIN", &[]),
        ("UPDATE s SET v = 23 WHERE id = 2", &[]),
        ("INSERT INTO df(id) VALUES (7) RETURNING v", &["23"]),
        ("ROLLBACK", &[]),
        ("SELECT id, v FROM df ORDER BY id", &["1|20", "2|21", "3|21", "4|21", "5|7", "6|21"]),
        ("UPDATE s SET v = 24 WHERE id = 2", &[]),
        ("UPDATE df SET v = DEFAULT WHERE id < 3", &[]),
        ("SELECT id, v FROM df WHERE id < 4 ORDER BY id", &["1|24", "2|24", "3|21"]),
        ("INSERT INTO df(id) VALUES (1) ON CONFLICT (id) DO UPDATE SET w = excluded.v, v = DEFAULT RETURNING id, v, w", &["1|24|24"]),
        ("UPDATE s SET v = 25 WHERE id = 2", &[]),
        (
            "MERGE INTO df USING (VALUES (1),(9)) q(k) ON df.id = q.k WHEN MATCHED THEN UPDATE SET v = DEFAULT \
             WHEN NOT MATCHED THEN INSERT (id) VALUES (q.k)",
            &[],
        ),
        ("SELECT id, v FROM df WHERE id IN (1, 9) ORDER BY id", &["1|25", "9|25"]),
        // The function as it is now.
        ("CREATE OR REPLACE FUNCTION g_s(k int) RETURNS int LANGUAGE sql AS $$ SELECT v + 100 FROM s WHERE id = k $$", &[]),
        ("INSERT INTO df(id) VALUES (20) RETURNING v", &["125"]),
        ("SELECT pg_get_expr(adbin, adrelid) FROM pg_attrdef WHERE adrelid = 'df'::regclass", &["g_s(2)"]),
    ])
    .await;
}

/// A `VOLATILE` function, as one is that says nothing, sees the rows its
/// statement has written so far; a `STABLE` one does not.
#[tokio::test(flavor = "multi_thread")]
async fn a_function_that_may_answer_anew_is_asked_for_each_row() {
    holds(&[
        ("CREATE TABLE cn(id int, n bigint)", &[]),
        ("CREATE FUNCTION n_cn() RETURNS bigint LANGUAGE sql AS $$ SELECT count(*) FROM cn $$", &[]),
        ("CREATE FUNCTION st_cn() RETURNS bigint LANGUAGE sql STABLE AS $$ SELECT count(*) FROM cn $$", &[]),
        ("ALTER TABLE cn ALTER COLUMN n SET DEFAULT n_cn()", &[]),
        ("INSERT INTO cn(id) VALUES (1),(2),(3) RETURNING n", &["0", "1", "2"]),
        ("ALTER TABLE cn ALTER COLUMN n SET DEFAULT st_cn()", &[]),
        ("INSERT INTO cn(id) VALUES (4),(5) RETURNING n", &["3", "3"]),
        ("CREATE FUNCTION rn() RETURNS float8 LANGUAGE sql AS $$ SELECT v + random() FROM s WHERE id = 1 $$", &[]),
        ("CREATE TABLE rd(id int primary key, f float8 DEFAULT rn())", &[]),
        ("INSERT INTO rd(id) VALUES (1),(2),(3)", &[]),
        ("SELECT count(DISTINCT f) FROM rd", &["3"]),
        ("UPDATE rd SET f = DEFAULT WHERE id = 1", &[]),
        // PostgreSQL gives each row its own.
        ("UPDATE rd SET f = DEFAULT", &["ERROR 0A000"]),
        ("ALTER TABLE rd ADD COLUMN g float8 DEFAULT rn()", &["ERROR 0A000"]),
    ])
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_added_column_gives_the_rows_there_the_value() {
    holds(&[
        ("CREATE TABLE ad(id int)", &[]),
        ("INSERT INTO ad VALUES (1),(2)", &[]),
        ("ALTER TABLE ad ADD COLUMN w int DEFAULT g_s(2)", &[]),
        ("UPDATE s SET v = 25 WHERE id = 2", &[]),
        ("INSERT INTO ad(id) VALUES (3)", &[]),
        ("SELECT id, w FROM ad ORDER BY id", &["1|20", "2|20", "3|25"]),
        ("ALTER TABLE ad ADD COLUMN x int NOT NULL DEFAULT g_s(99)", &["ERROR 23502"]),
        // Its own table.
        ("ALTER TABLE s ADD COLUMN x int DEFAULT g_s(1)", &[]),
        ("SELECT id, x FROM s ORDER BY id", &["1|10", "2|10"]),
        ("CREATE FUNCTION n_s() RETURNS bigint LANGUAGE sql AS $$ SELECT count(*) FROM s $$", &[]),
        ("ALTER TABLE s ADD COLUMN n bigint DEFAULT n_s()", &[]),
        ("SELECT id, n FROM s ORDER BY id", &["1|2", "2|2"]),
    ])
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn each_type_and_what_reads_the_column() {
    holds(&[
        ("CREATE TABLE nn(id int, v int NOT NULL DEFAULT g_s(99))", &[]),
        ("INSERT INTO nn(id) VALUES (1)", &["ERROR 23502"]),
        ("CREATE TABLE gn(id int, v int DEFAULT g_s(1), d int GENERATED ALWAYS AS (v * 2) STORED)", &[]),
        ("INSERT INTO gn(id) VALUES (1) RETURNING v, d", &["10|20"]),
        ("CREATE FUNCTION tx(k int) RETURNS text LANGUAGE sql AS $$ SELECT 'it''s ' || v FROM s WHERE id = k $$", &[]),
        ("CREATE FUNCTION has(k int) RETURNS boolean LANGUAGE sql AS $$ SELECT EXISTS (SELECT 1 FROM s WHERE id = k) $$", &[]),
        (
            "CREATE FUNCTION pl(k int) RETURNS int LANGUAGE plpgsql AS $$ DECLARE r int; BEGIN SELECT v INTO r FROM s WHERE id = k; \
             RETURN r + 1; END $$",
            &[],
        ),
        (
            "CREATE TABLE ty(id int, a text DEFAULT upper(tx(1)) || '!', b boolean DEFAULT has(1), c boolean DEFAULT has(99), \
             d int DEFAULT pl(1))",
            &[],
        ),
        ("INSERT INTO ty(id) VALUES (1) RETURNING a, b, c, d", &["IT'S 10!|t|f|11"]),
        ("CREATE VIEW vw AS SELECT max(v) AS m FROM s", &[]),
        ("CREATE FUNCTION of_vw() RETURNS int LANGUAGE sql AS $$ SELECT m FROM vw $$", &[]),
        ("CREATE TABLE tv(id int, v int DEFAULT of_vw())", &[]),
        ("INSERT INTO tv(id) VALUES (1) RETURNING v", &["20"]),
        ("CREATE TABLE par(id int primary key)", &[]),
        ("INSERT INTO par VALUES (1),(10)", &[]),
        ("CREATE TABLE chi(id int, p int DEFAULT g_s(1) REFERENCES par(id) ON DELETE SET DEFAULT)", &[]),
        ("INSERT INTO chi VALUES (1, 1)", &[]),
        ("DELETE FROM par WHERE id = 1", &[]),
        ("SELECT id, p FROM chi", &["1|10"]),
        ("CREATE TABLE sq(v int DEFAULT (SELECT 1))", &["ERROR 0A000"]),
        ("CREATE TABLE sq(v int DEFAULT g_s((SELECT 1)))", &["ERROR 0A000"]),
        ("ALTER TABLE tv ALTER COLUMN v SET DEFAULT (SELECT 1)", &["ERROR 0A000"]),
        ("ALTER TABLE tv ADD COLUMN w int DEFAULT (SELECT 1)", &["ERROR 0A000"]),
        // PostgreSQL takes it.
        ("CREATE FUNCTION wi() RETURNS int LANGUAGE sql AS $$ WITH x AS (SELECT v FROM s) SELECT max(v) FROM x $$", &[]),
        ("CREATE TABLE sq(v int DEFAULT wi())", &["ERROR 0A000"]),
    ])
    .await;
}

/// A server's directory, removed when the test ends.
struct OnDisk(std::path::PathBuf);

impl Drop for OnDisk {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// On disk, which `PARTITIONS 4` needs.
#[tokio::test(flavor = "multi_thread")]
async fn a_partitioned_and_a_triggered_table() {
    let root = std::env::temp_dir().join(format!("defaults_that_read_a_table_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let dir = OnDisk(root);
    let server = TestServer::start_file_backed(&dir.0.to_string_lossy()).await.expect("server");
    let (client, conn) = tokio_postgres::connect(&server.url(), NoTls).await.expect("connect");
    tokio::spawn(conn);
    client.batch_execute(SETUP).await.expect("setup");
    hold(&client, &[
        ("CREATE TABLE pp(k int DEFAULT g_s(1), v int DEFAULT g_s(2)) PARTITION BY RANGE (k)", &[]),
        ("CREATE TABLE pp1 PARTITION OF pp FOR VALUES FROM (0) TO (15)", &[]),
        ("CREATE TABLE pp2 PARTITION OF pp FOR VALUES FROM (15) TO (1000)", &[]),
        ("INSERT INTO pp(v) VALUES (1)", &[]),
        ("UPDATE s SET v = 40 WHERE id = 1", &[]),
        ("INSERT INTO pp(k) VALUES (DEFAULT)", &[]),
        ("SELECT k, v FROM pp ORDER BY k", &["10|1", "40|20"]),
        ("SELECT k, v FROM pp1", &["10|1"]),
        ("SELECT k, v FROM pp2", &["40|20"]),
        ("CREATE TABLE hp(id int primary key, v int DEFAULT g_s(2)) PARTITION BY HASH (id) PARTITIONS 4", &[]),
        ("INSERT INTO hp(id) VALUES (1),(2) RETURNING v", &["20", "20"]),
        ("CREATE TABLE tg(id int primary key, v int DEFAULT g_s(1), t text)", &[]),
        ("CREATE FUNCTION tgf() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.t := 'v=' || NEW.v; RETURN NEW; END $$", &[]),
        ("CREATE TRIGGER tgt BEFORE INSERT OR UPDATE ON tg FOR EACH ROW EXECUTE FUNCTION tgf()", &[]),
        ("INSERT INTO tg(id) VALUES (1),(2) RETURNING id, v, t", &["1|40|v=40", "2|40|v=40"]),
        ("UPDATE s SET v = 41 WHERE id = 1", &[]),
        ("UPDATE tg SET v = DEFAULT WHERE id = 1 RETURNING v, t", &["41|v=41"]),
    ])
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn copy_and_prepared_inserts_and_columnar_tables() {
    use futures_util::SinkExt;
    let (_server, client) = started().await;
    client.batch_execute(SETUP).await.expect("setup");
    client
        .batch_execute(
            "CREATE TABLE cp(id int, v int DEFAULT g_s(1)); CREATE TABLE cc(id int, v int DEFAULT g_s(1)) USING columnar; \
             INSERT INTO cc(id) VALUES (0)",
        )
        .await
        .expect("tables");
    for table in ["cp", "cc"] {
        let rows: String = (1..=2000).map(|id| format!("{id}\n")).collect();
        let sink = client.copy_in(format!("COPY {table}(id) FROM STDIN").as_str()).await.expect("copy");
        futures_util::pin_mut!(sink);
        sink.send(bytes::Bytes::from(rows)).await.expect("send");
        assert_eq!(sink.finish().await.expect("finish"), 2000);
    }
    hold(&client, &[("SELECT count(*), min(v), max(v) FROM cp", &["2000|10|10"]), ("SELECT count(*), min(v), max(v) FROM cc", &["2001|10|10"])])
        .await;
    let insert = client.prepare("INSERT INTO cp(id) VALUES ($1) RETURNING v").await.expect("prepare");
    let first: i32 = client.query_one(&insert, &[&3000i32]).await.expect("insert").get(0);
    client.batch_execute("UPDATE s SET v = 11 WHERE id = 1").await.expect("update");
    let second: i32 = client.query_one(&insert, &[&3001i32]).await.expect("insert").get(0);
    assert_eq!((first, second), (10, 11));
}

/// The role that writes needs what the function reads, unless the function
/// is run as its owner.
#[tokio::test(flavor = "multi_thread")]
async fn the_writing_role_needs_what_the_function_reads() {
    holds(&[
        ("CREATE FUNCTION g_d(k int) RETURNS int LANGUAGE sql SECURITY DEFINER AS $$ SELECT v FROM s WHERE id = k $$", &[]),
        ("CREATE TABLE d1(id int, v int DEFAULT g_s(1))", &[]),
        ("CREATE TABLE d2(id int, v int DEFAULT g_d(1))", &[]),
        ("CREATE ROLE wrt", &[]),
        ("GRANT INSERT, SELECT ON d1, d2 TO wrt", &[]),
        ("SET ROLE wrt", &[]),
        ("INSERT INTO d1(id) VALUES (1)", &["ERROR 42501"]),
        ("INSERT INTO d1(id, v) VALUES (1, 5) RETURNING v", &["5"]),
        ("INSERT INTO d2(id) VALUES (1) RETURNING v", &["10"]),
        ("RESET ROLE", &[]),
        ("INSERT INTO d1(id) VALUES (2) RETURNING v", &["10"]),
    ])
    .await;
}

/// The value the policies leave to whom the function reads as: the role that
/// writes, a view's owner, or a `SECURITY DEFINER` function's.
#[tokio::test(flavor = "multi_thread")]
async fn a_default_reads_what_row_security_leaves() {
    holds(&[
        ("CREATE ROLE wrt", &[]),
        ("CREATE ROLE own", &[]),
        ("CREATE TABLE sec(id int primary key, v int)", &[]),
        ("INSERT INTO sec VALUES (1,10),(2,20)", &[]),
        ("ALTER TABLE sec ENABLE ROW LEVEL SECURITY", &[]),
        ("CREATE POLICY two ON sec USING (id = 2)", &[]),
        ("CREATE VIEW sec_v AS SELECT id, v FROM sec", &[]),
        ("GRANT SELECT ON sec, sec_v TO wrt, own", &[]),
        ("CREATE FUNCTION g_t() RETURNS int LANGUAGE sql AS $$ SELECT v FROM sec WHERE id = 1 $$", &[]),
        ("CREATE FUNCTION g_v() RETURNS int LANGUAGE sql AS $$ SELECT v FROM sec_v WHERE id = 1 $$", &[]),
        ("CREATE FUNCTION g_o() RETURNS int LANGUAGE sql SECURITY DEFINER AS $$ SELECT v FROM sec WHERE id = 1 $$", &[]),
        ("ALTER FUNCTION g_o() OWNER TO own", &[]),
        ("CREATE TABLE r1(id int, v int DEFAULT g_t())", &[]),
        ("CREATE TABLE r2(id int, v int DEFAULT g_v())", &[]),
        ("CREATE TABLE r3(id int, v int DEFAULT g_o())", &[]),
        ("GRANT INSERT, SELECT ON r1, r2, r3 TO wrt", &[]),
        ("SET ROLE wrt", &[]),
        // (NULL, and the view's 10.)
        ("INSERT INTO r1(id) VALUES (1) RETURNING v", &[""]),
        ("INSERT INTO r2(id) VALUES (1) RETURNING v", &["10"]),
        ("INSERT INTO r3(id) VALUES (1) RETURNING v", &[""]),
        ("RESET ROLE", &[]),
        ("INSERT INTO r1(id) VALUES (1) RETURNING v", &["10"]),
    ])
    .await;
}
