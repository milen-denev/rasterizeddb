//! A duplicate key's message names a `NUMERIC(p, s)` value at its declared
//! scale, and two constructs this engine does not implement say so (0A000)
//! instead of misreporting themselves.
//!
//! * The key was rendered from its stored integer at the engine's nine
//!   places: a NUMERIC(8,3) 1.500 read `b = 0.0000015`, a value no row holds.
//!   PostgreSQL 17 reports `Key (a, b)=(1, 1.500) already exists.`
//! * `UPDATE … FROM … RETURNING` an expression over the FROM relation was
//!   42703, an undefined column, for columns that exist (PostgreSQL returns
//!   them); a scalar subquery reading the outer row was 42601 ("function ''
//!   is not supported yet") in a select list and 42703 in a predicate
//!   (PostgreSQL evaluates it per row).

use rasterizeddb_compat::TestServer;
use tokio_postgres::Client;

async fn client(server: &TestServer) -> Client {
    let (client, conn) = tokio_postgres::connect(&server.url(), tokio_postgres::NoTls)
        .await
        .expect("connect");
    tokio::spawn(conn);
    client
}

async fn run(c: &Client, sql: &str) {
    c.simple_query(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
}

/// The statement's error, as (SQLSTATE, message and DETAIL).
async fn refusal(c: &Client, sql: &str) -> (String, String) {
    let err = c.simple_query(sql).await.expect_err(sql);
    let db = err.as_db_error().unwrap_or_else(|| panic!("{sql}: {err}"));
    // A foreign key's key is in DETAIL, as PostgreSQL sends it.
    let detail = db.detail().map(|d| format!(" DETAIL: {d}")).unwrap_or_default();
    (db.code().code().to_string(), format!("{}{detail}", db.message()))
}

#[tokio::test(flavor = "multi_thread")]
async fn a_duplicate_key_is_named_at_its_declared_scale() {
    let server = TestServer::start().await.expect("server");
    let c = client(&server).await;
    run(&c, "CREATE TABLE k5 (a INT, b NUMERIC(8,3), PRIMARY KEY (a, b))").await;
    run(&c, "INSERT INTO k5 VALUES (1, 1.5)").await;
    let (code, message) = refusal(&c, "INSERT INTO k5 VALUES (1, 1.5)").await;
    assert_eq!(code, "23505");
    assert!(message.ends_with(" DETAIL: Key (a, b)=(1, 1.500) already exists."), "{message}");

    // The same when a UNIQUE constraint is added over rows that break it.
    run(&c, "CREATE TABLE k6 (a INT, b NUMERIC(10,2))").await;
    run(&c, "INSERT INTO k6 VALUES (1, 2.50), (1, 2.5)").await;
    let (code, message) = refusal(&c, "ALTER TABLE k6 ADD CONSTRAINT k6_u UNIQUE (a, b)").await;
    assert_eq!(code, "23505");
    assert!(message.contains("(1, 2.50)"), "{message}");
}

#[tokio::test(flavor = "multi_thread")]
async fn returning_over_the_from_list_reads_it_and_an_unknown_name_is_undefined() {
    let server = TestServer::start().await.expect("server");
    let c = client(&server).await;
    run(&c, "CREATE TABLE u1 (id INT PRIMARY KEY, v INT)").await;
    run(&c, "CREATE TABLE u2 (id INT PRIMARY KEY, z INT)").await;
    run(&c, "INSERT INTO u1 VALUES (1, 10), (2, 20)").await;
    run(&c, "INSERT INTO u2 VALUES (1, 0), (2, 1)").await;
    // A joined relation's qualified columns are returned (1.2.7); a value
    // they compute that fails is the statement's error, and its rows are
    // left as they were.
    let rows = |messages: Vec<tokio_postgres::SimpleQueryMessage>| -> Vec<String> {
        messages
            .iter()
            .filter_map(|m| match m {
                tokio_postgres::SimpleQueryMessage::Row(r) => Some(r.get(0).unwrap_or("NULL").to_string()),
                _ => None,
            })
            .collect()
    };
    assert_eq!(refusal(&c, "UPDATE u1 SET v = 5 FROM u2 WHERE u1.id = u2.id RETURNING u1.v / u2.z").await.0, "22012");
    assert_eq!(rows(c.simple_query("SELECT v FROM u1 ORDER BY id").await.unwrap()), ["10", "20"]);
    let returned = c.simple_query("UPDATE u1 SET v = 5 FROM u2 WHERE u1.id = u2.id RETURNING u2.z").await.unwrap();
    let mut returned = rows(returned);
    returned.sort();
    assert_eq!(returned, ["0", "1"]);
    // Unqualified, a joined relation's column is the same (PostgreSQL's
    // answers: 22012 over both rows, 5 and 1 over the second).
    assert_eq!(refusal(&c, "UPDATE u1 SET v = 5 FROM u2 WHERE u1.id = u2.id RETURNING v / z").await.0, "22012");
    let one = c.simple_query("UPDATE u1 SET v = 5 FROM u2 WHERE u1.id = u2.id AND z = 1 RETURNING v / z").await.unwrap();
    assert_eq!(rows(one), ["5"]);
    // A name no relation has is still an undefined column, qualified or not.
    for sql in [
        "UPDATE u1 SET v = 5 FROM u2 WHERE u1.id = u2.id RETURNING nosuch",
        "UPDATE u1 SET v = 5 FROM u2 WHERE u1.id = u2.id RETURNING u2.nosuch",
    ] {
        assert_eq!(refusal(&c, sql).await.0, "42703", "{sql}");
    }
    // The target's own columns are returned as before.
    let rows = c.simple_query("UPDATE u1 SET v = 5 FROM u2 WHERE u1.id = u2.id RETURNING v * 2").await.unwrap();
    assert_eq!(rows.iter().filter(|m| matches!(m, tokio_postgres::SimpleQueryMessage::Row(_))).count(), 2);
    let deleted = c.simple_query("DELETE FROM u1 USING u2 WHERE u1.id = u2.id RETURNING u2.z").await.unwrap();
    assert_eq!(deleted.iter().filter(|m| matches!(m, tokio_postgres::SimpleQueryMessage::Row(_))).count(), 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_correlated_scalar_subquery_is_answered_not_a_syntax_error() {
    let server = TestServer::start().await.expect("server");
    let c = client(&server).await;
    run(&c, "CREATE TABLE u1 (id INT PRIMARY KEY, v INT)").await;
    run(&c, "CREATE TABLE u2 (id INT PRIMARY KEY, z INT)").await;
    run(&c, "INSERT INTO u1 VALUES (1, 10), (2, 20)").await;
    run(&c, "INSERT INTO u2 VALUES (1, 0), (2, 1)").await;
    // Answered now, as PostgreSQL answers them (`rql::correlated`); they
    // were refused (0A000), and before that called syntax errors.
    for (sql, want) in [
        ("SELECT id, (SELECT z FROM u2 WHERE u2.id = u1.id) FROM u1 ORDER BY id", vec!["1|0", "2|1"]),
        ("SELECT id, (SELECT max(z) FROM u2 WHERE u2.id = u1.id) AS m FROM u1 ORDER BY id", vec!["1|0", "2|1"]),
        ("SELECT id FROM u1 WHERE v > (SELECT z FROM u2 WHERE u2.id = u1.id) ORDER BY id", vec!["1", "2"]),
    ] {
        let got: Vec<String> = c
            .simple_query(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"))
            .iter()
            .filter_map(|m| match m {
                tokio_postgres::SimpleQueryMessage::Row(r) => {
                    Some((0..r.len()).map(|i| r.get(i).unwrap_or("NULL").to_string()).collect::<Vec<_>>().join("|"))
                }
                _ => None,
            })
            .collect();
        assert_eq!(got, want, "{sql}");
    }
    // An uncorrelated one is still answered, a schema-qualified name
    // included (`pg_catalog.count`, `public.u2.z` were taken for outer
    // references).
    for sql in [
        "SELECT id, (SELECT max(z) FROM u2) FROM u1 ORDER BY id",
        "SELECT id, (SELECT pg_catalog.count(*) FROM u2) FROM u1 ORDER BY id",
        "SELECT id, (SELECT max(public.u2.z) FROM public.u2) FROM u1 ORDER BY id",
    ] {
        let rows = c.simple_query(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(rows.iter().filter(|m| matches!(m, tokio_postgres::SimpleQueryMessage::Row(_))).count(), 2, "{sql}");
    }
}

/// A foreign key's message names the key as the column holds it, as
/// PostgreSQL 17's does: a float written `2e20` is `2e+20`.
#[tokio::test(flavor = "multi_thread")]
async fn a_missing_float_key_is_named_as_stored() {
    let server = TestServer::start().await.expect("server");
    let c = client(&server).await;
    run(&c, "CREATE TABLE pf (k FLOAT8 PRIMARY KEY)").await;
    run(&c, "CREATE TABLE cf (id INT PRIMARY KEY, k FLOAT8 REFERENCES pf(k))").await;
    let (code, message) = refusal(&c, "INSERT INTO cf VALUES (7, 2e20)").await;
    assert_eq!(code, "23503");
    assert!(message.contains("(k)=(2e+20)"), "{message}");
}
