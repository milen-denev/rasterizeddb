//! Writes that answered nothing, or did another thing, without an error:
//! `UPDATE … FROM (SELECT …) x` with an `EXISTS` comparing by anything but
//! `=`, and a `character(n)` value read by a MERGE's condition or a trigger
//! function. Every expectation is PostgreSQL 18's (`docker run --rm
//! postgres:18`).

use rasterizeddb_compat::TestServer;
use tokio_postgres::{Client, SimpleQueryMessage};

async fn started(setup: &[&str]) -> (TestServer, Client) {
    let server = TestServer::start().await.expect("server");
    let (c, conn) = tokio_postgres::connect(&server.url(), tokio_postgres::NoTls).await.expect("connect");
    tokio::spawn(conn);
    for sql in setup {
        rows(&c, sql).await;
    }
    (server, c)
}

/// The rows, columns by `|` and rows by a space.
async fn rows(c: &Client, sql: &str) -> String {
    c.simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {:?}", e.as_db_error()))
        .into_iter()
        .filter_map(|m| match m {
            SimpleQueryMessage::Row(r) => {
                Some((0..r.len()).map(|i| r.get(i).unwrap_or("-").to_string()).collect::<Vec<_>>().join("|"))
            }
            _ => None,
        })
        .collect::<Vec<_>>()
        .join(" ")
}

const TABLES: &[&str] = &[
    "CREATE TABLE t (id INT PRIMARY KEY, v INT, k CHAR(4))",
    "INSERT INTO t VALUES (1,0,'ab'),(2,0,'cd'),(3,0,'x')",
    "CREATE TABLE c (id INT PRIMARY KEY, m INT, vc VARCHAR(6))",
    "INSERT INTO c VALUES (1,1,'ab'),(2,1,'cd'),(3,1,'zz')",
    "CREATE TABLE hold (id INT PRIMARY KEY, v INT)",
    "INSERT INTO hold VALUES (1,7),(2,0),(3,5)",
];

/// In a block and outside one: the wire materialises the derived table and
/// takes the statement's snapshot, and the write runs under an id of its own.
#[tokio::test(flavor = "multi_thread")]
async fn a_derived_source_and_an_exists_that_compares_otherwise() {
    let (_server, c) = started(TABLES).await;
    let of = |condition: &str| {
        [
            format!("UPDATE t a SET v = 1 FROM (SELECT id, m FROM c) x WHERE a.id = x.id AND {condition}"),
            format!("WITH x AS (SELECT id, m FROM c) UPDATE t a SET v = 1 FROM x WHERE a.id = x.id AND {condition}"),
        ]
    };
    for (condition, want) in [
        ("EXISTS (SELECT 1 FROM hold WHERE hold.id = a.id AND hold.v > x.m)", "1 3"),
        ("EXISTS (SELECT 1 FROM hold WHERE hold.id = a.id AND hold.v > a.v)", "1 3"),
        ("NOT EXISTS (SELECT 1 FROM hold WHERE hold.id = a.id AND hold.v > x.m)", "2"),
        ("(a.v = 9 OR EXISTS (SELECT 1 FROM hold WHERE hold.id = a.id AND hold.v > x.m))", "1 3"),
        ("a.id IN (SELECT id FROM hold WHERE hold.v > x.m)", "1 3"),
    ] {
        for sql in of(condition) {
            rows(&c, &sql).await;
            assert_eq!(rows(&c, "SELECT id FROM t WHERE v = 1 ORDER BY id").await, want, "{sql}");
            rows(&c, "UPDATE t SET v = 0").await;
            rows(&c, "BEGIN").await;
            rows(&c, &sql).await;
            assert_eq!(rows(&c, "SELECT id FROM t WHERE v = 1 ORDER BY id").await, want, "in a block: {sql}");
            rows(&c, "ROLLBACK").await;
        }
    }
}

/// `ab  ` compared with `ab` as text, the first clause held of no row and the
/// second deleted them all.
#[tokio::test(flavor = "multi_thread")]
async fn a_merge_compares_a_char_column_without_its_padding() {
    let (_server, c) = started(TABLES).await;
    rows(&c, "MERGE INTO t a USING c ON a.id = c.id WHEN MATCHED AND a.k = c.vc THEN UPDATE SET v = 1 WHEN MATCHED THEN DELETE").await;
    assert_eq!(rows(&c, "SELECT id, v FROM t ORDER BY id").await, "1|1 2|1");
    // A column alone is returned as it is stored, one in an expression read
    // as the text it means.
    let returned = rows(
        &c,
        "MERGE INTO c USING t ON c.id = t.id WHEN MATCHED THEN UPDATE SET vc = t.k RETURNING t.k, '[' || t.k || ']', length(t.k), c.vc",
    )
    .await;
    assert_eq!(returned, "ab  |[ab]|2|ab cd  |[cd]|2|cd");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_trigger_reads_a_char_column_without_its_padding() {
    let (_server, c) = started(&[
        "CREATE TABLE t (id INT PRIMARY KEY, k CHAR(4), vc VARCHAR(6), r text)",
        "CREATE FUNCTION f() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
           IF NEW.k = NEW.vc THEN NEW.r := 'same'; ELSE NEW.r := 'differs'; END IF;
           NEW.r := NEW.r || ',' || length(NEW.k) || ',[' || NEW.k || ']';
           RETURN NEW; END $$",
        "CREATE TRIGGER tr BEFORE INSERT OR UPDATE ON t FOR EACH ROW EXECUTE FUNCTION f()",
        "INSERT INTO t (id, k, vc) VALUES (1,'ab','ab'),(2,'cd','x')",
    ])
    .await;
    rows(&c, "UPDATE t SET vc = 'cd' WHERE id = 2").await;
    assert_eq!(rows(&c, "SELECT k, r FROM t ORDER BY id").await, "ab  |same,2,[ab] cd  |same,2,[cd]");
    // What the row's write returns.
    let returned = rows(&c, "UPDATE t SET vc = 'q' WHERE id = 1 RETURNING k, k AS other, '[' || k || ']'").await;
    assert_eq!(returned, "ab  |ab  |[ab]");
}

/// `format`, `concat`, a JSON builder, `octet_length`, `LIKE` and `~` read
/// the value with its padding, in a trigger and in a MERGE.
#[tokio::test(flavor = "multi_thread")]
async fn a_char_value_keeps_its_padding_where_it_is_shown() {
    let (_server, c) = started(&[
        "CREATE TABLE t (id INT PRIMARY KEY, k CHAR(4))",
        "CREATE TABLE au (id SERIAL PRIMARY KEY, j JSONB, f text, c text, n INT, m text)",
        "CREATE FUNCTION f() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
           INSERT INTO au (j, f, c, n, m) VALUES (
             jsonb_build_object('k', NEW.k, 'c', coalesce(NEW.k, ''), 'z', nullif(NEW.k, 'zz')),
             format('[%s]', NEW.k), concat('[', NEW.k, ']'), octet_length(NEW.k),
             CASE WHEN NEW.k ~ 'b$' THEN 'ends' ELSE 'padded' END || CASE WHEN NEW.k LIKE '%b' THEN ' ends' ELSE ' padded' END);
           RETURN NEW; END $$",
        "CREATE TRIGGER tr AFTER INSERT ON t FOR EACH ROW EXECUTE FUNCTION f()",
        "INSERT INTO t VALUES (1, 'ab')",
        "CREATE TABLE m (id INT PRIMARY KEY, j JSONB, f text, e text)",
        "INSERT INTO m (id) VALUES (1)",
    ])
    .await;
    let shown = "{\"c\": \"ab  \", \"k\": \"ab  \", \"z\": \"ab  \"}|[ab  ]|[ab  ]|4|padded padded";
    assert_eq!(rows(&c, "SELECT j, f, c, n, m FROM au").await, shown);
    rows(
        &c,
        "MERGE INTO m USING t s ON m.id = s.id WHEN MATCHED THEN UPDATE
           SET j = to_jsonb(s.k), f = format('[%s]', s.k), e = '[' || s.k || ']'",
    )
    .await;
    assert_eq!(rows(&c, "SELECT j, f, e FROM m").await, "\"ab  \"|[ab  ]|[ab]");
}

/// A record's `character(n)` field is written into a statement as a string.
#[tokio::test(flavor = "multi_thread")]
async fn a_record_reads_a_char_column_as_text() {
    let (_server, c) = started(&[
        "CREATE TABLE t (id INT PRIMARY KEY, k CHAR(4))",
        "CREATE TABLE seen (id INT PRIMARY KEY, r text)",
        "INSERT INTO t VALUES (1, 'ab')",
    ])
    .await;
    rows(
        &c,
        "DO $$ DECLARE r record; v text; BEGIN
           SELECT k INTO r FROM t WHERE id = 1;
           v := (r.k LIKE '%x%')::text;
           INSERT INTO seen VALUES (1, v);
           v := (r.k LIKE 'ab%')::text;
           INSERT INTO seen VALUES (2, v);
         END $$",
    )
    .await;
    assert_eq!(rows(&c, "SELECT r FROM seen ORDER BY id").await, "false true");
}
