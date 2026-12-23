//! `SET TIME ZONE`: what a session of another zone reads, writes and is told.
//! Every zone was accepted and none acted on, so a `timestamptz` written
//! without an offset was stored as another instant.
//!
//! `fixtures/session_time_zone.sql` is a psql script, and `.pg18` what
//! PostgreSQL 18 answers to it.

use rasterizeddb_compat::TestServer;
use tokio_postgres::{Client, Config, NoTls, SimpleQueryMessage};

const SCRIPT: &str = include_str!("fixtures/session_time_zone.sql");
const ANSWERS: &str = include_str!("fixtures/session_time_zone.pg18");

async fn connect(config: &Config) -> Client {
    let (client, conn) = config.connect(NoTls).await.expect("connect");
    tokio::spawn(conn);
    client
}

fn config(server: &TestServer) -> Config {
    server.url().parse().expect("a connection string")
}

async fn psql(client: &Client, sql: &str) -> Vec<String> {
    match client.simple_query(sql).await {
        Ok(messages) => messages
            .iter()
            .filter_map(|m| match m {
                SimpleQueryMessage::Row(row) => {
                    Some((0..row.len()).map(|i| row.get(i).unwrap_or("")).collect::<Vec<_>>().join("|"))
                }
                _ => None,
            })
            .collect(),
        Err(e) => vec![format!("ERROR:  {}", e.as_db_error().map_or(e.to_string(), |d| d.message().to_string()))],
    }
}

fn statements() -> Vec<&'static str> {
    SCRIPT.lines().map(str::trim).filter(|l| !l.is_empty()).collect()
}

fn differences(got: &[String], want: &[&str]) -> String {
    let missing = want.iter().filter(|w| !got.iter().any(|g| g == *w)).map(|w| format!("- {w}"));
    let extra = got.iter().filter(|g| !want.contains(&g.as_str())).map(|g| format!("+ {g}"));
    missing.chain(extra).collect::<Vec<_>>().join("\n")
}

#[tokio::test(flavor = "multi_thread")]
async fn a_session_reads_and_writes_in_its_zone_as_postgresql_does() {
    let server = TestServer::start().await.expect("server");
    let client = connect(&config(&server)).await;
    let mut got = Vec::new();
    for sql in statements() {
        got.extend(psql(&client, sql).await);
    }
    let want: Vec<&str> = ANSWERS.lines().collect();
    assert!(got == want, "{}", differences(&got, &want));
}

/// The same reads of a columnar table, which another engine answers.
#[tokio::test(flavor = "multi_thread")]
async fn a_columnar_table_is_read_in_the_sessions_zone() {
    let server = TestServer::start().await.expect("server");
    let client = connect(&config(&server)).await;
    let mut got = Vec::new();
    for sql in statements() {
        let sql = match sql.strip_prefix("CREATE TABLE z (") {
            Some(rest) => format!("CREATE TABLE z ({} USING columnar", rest.trim_end_matches(';')),
            None => sql.to_string(),
        };
        got.extend(psql(&client, &sql).await);
    }
    let want: Vec<&str> = ANSWERS.lines().collect();
    assert!(got == want, "{}", differences(&got, &want));
}

/// Two sessions of two zones ask the same text of the same table: neither
/// takes the other's rows from a cache or a remembered plan.
#[tokio::test(flavor = "multi_thread")]
async fn sessions_of_two_zones_do_not_share_answers() {
    let server = TestServer::start().await.expect("server");
    let (sofia, tokyo, utc) =
        (connect(&config(&server)).await, connect(&config(&server)).await, connect(&config(&server)).await);
    utc.batch_execute(
        "CREATE TABLE t (id INT PRIMARY KEY, w TIMESTAMPTZ); \
         INSERT INTO t VALUES (1, '2026-07-01 12:00+00'), (2, '2026-07-01 12:00+03'), (3, '2026-07-01 12:00+09')",
    )
    .await
    .expect("rows");
    sofia.batch_execute("SET TIME ZONE 'Europe/Sofia'").await.expect("zone");
    tokyo.batch_execute("SET TIME ZONE 'Asia/Tokyo'").await.expect("zone");
    let at = "SELECT id FROM t WHERE w = '2026-07-01 12:00'";
    let bound = "SELECT id FROM t WHERE w = $1::text::timestamptz";
    let shown = "SELECT w::text FROM t WHERE id = $1";
    for _ in 0..8 {
        for (client, id, text) in
            [(&utc, 1, "2026-07-01 12:00:00+00"), (&sofia, 2, "2026-07-01 15:00:00+03"), (&tokyo, 3, "2026-07-01 21:00:00+09")]
        {
            assert_eq!(psql(client, at).await, [id.to_string()]);
            let rows = client.query(bound, &[&"2026-07-01 12:00"]).await.expect("bound");
            assert_eq!(rows.iter().map(|r| r.get::<_, i32>(0)).collect::<Vec<_>>(), [id]);
            let row = client.query_one(shown, &[&1i32]).await.expect("a point read");
            assert_eq!(row.get::<_, String>(0), text);
            assert_eq!(psql(client, "SELECT w FROM t WHERE id = 1").await, [text]);
        }
    }
}

/// A binary parameter is an instant whatever the zone, and into a `timestamp`
/// column it is the session's wall clock.
#[tokio::test(flavor = "multi_thread")]
async fn a_binary_parameter_keeps_its_instant() {
    use chrono::{DateTime, NaiveDateTime, Utc};
    let server = TestServer::start().await.expect("server");
    let client = connect(&config(&server)).await;
    client
        .batch_execute("SET TIME ZONE 'Europe/Sofia'; CREATE TABLE t (id INT PRIMARY KEY, w TIMESTAMPTZ, p TIMESTAMP)")
        .await
        .expect("table");
    let at: DateTime<Utc> = "2026-07-01T10:00:00Z".parse().unwrap();
    let wall: NaiveDateTime = "2026-07-01T10:00:00".parse().unwrap();
    client.execute("INSERT INTO t VALUES (1, $1, $2)", &[&at, &wall]).await.expect("insert");
    let row = client.query_one("SELECT w, p FROM t WHERE w = $1 AND p = $2", &[&at, &wall]).await.expect("found by both");
    assert_eq!((row.get::<_, DateTime<Utc>>(0), row.get::<_, NaiveDateTime>(1)), (at, wall));
    assert_eq!(psql(&client, "SELECT w, p FROM t").await, ["2026-07-01 13:00:00+03|2026-07-01 10:00:00"]);
}

/// The zone of the login: the session's default, which `RESET` goes back to,
/// and the one place an unknown zone ends the connection.
#[tokio::test(flavor = "multi_thread")]
async fn a_login_names_its_zone() {
    let server = TestServer::start().await.expect("server");
    let mut asked = config(&server);
    asked.options("-c timezone=Asia/Tokyo");
    let client = connect(&asked).await;
    assert_eq!(psql(&client, "SHOW TimeZone").await, ["Asia/Tokyo"]);
    client.batch_execute("SET TIME ZONE 'Europe/Sofia'").await.expect("set");
    assert_eq!(psql(&client, "SHOW TIME ZONE").await, ["Europe/Sofia"]);
    client.batch_execute("RESET TimeZone").await.expect("reset");
    assert_eq!(psql(&client, "SELECT current_setting('timezone')").await, ["Asia/Tokyo"]);
    client.batch_execute("SET TIME ZONE 'UTC'").await.expect("set");
    client.batch_execute("DISCARD ALL").await.expect("discard");
    assert_eq!(psql(&client, "SELECT '2026-07-01 00:00'::timestamptz").await, ["2026-07-01 00:00:00+09"]);

    let mut unknown = config(&server);
    unknown.options("-c timezone=Nowhere/None");
    let refused = unknown.connect(NoTls).await.err().expect("refused");
    assert_eq!(refused.code().map(|c| c.code()), Some("22023"), "{refused}");
}

/// What is kept with a table is the same whoever writes: a default and a CHECK
/// read a bare timestamp as UTC.
#[tokio::test(flavor = "multi_thread")]
async fn a_tables_own_values_do_not_follow_the_writers_zone() {
    let server = TestServer::start().await.expect("server");
    let client = connect(&config(&server)).await;
    client
        .batch_execute(
            "CREATE TABLE t (id INT PRIMARY KEY, w TIMESTAMPTZ DEFAULT '2026-07-01 00:00:00', p TIMESTAMP DEFAULT now(), \
             at TIMESTAMPTZ DEFAULT now(), CHECK (w >= '2026-07-01 00:00:00'))",
        )
        .await
        .expect("table");
    for (id, zone) in [(1, "UTC"), (2, "Europe/Sofia"), (3, "America/New_York")] {
        client.batch_execute(&format!("SET TIME ZONE '{zone}'; INSERT INTO t (id) VALUES ({id})")).await.expect("a row");
    }
    client.batch_execute("SET TIME ZONE 'UTC'").await.expect("utc");
    assert_eq!(psql(&client, "SELECT DISTINCT w FROM t").await, ["2026-07-01 00:00:00+00"]);
    // `DEFAULT now()` of a `timestamp` column is the writer's wall clock.
    assert_eq!(
        psql(&client, "SELECT id, p = at AT TIME ZONE 'UTC', p = at AT TIME ZONE 'Europe/Sofia' FROM t WHERE id < 3 ORDER BY id").await,
        ["1|t|f", "2|f|t"]
    );
}

/// A generated column is computed from the instant its row stores, whether
/// the bare timestamp came by `INSERT` or by `UPDATE`.
#[tokio::test(flavor = "multi_thread")]
async fn a_generated_column_reads_the_stored_instant() {
    let server = TestServer::start().await.expect("server");
    let client = connect(&config(&server)).await;
    client
        .batch_execute(
            "SET TIME ZONE 'Europe/Sofia'; \
             CREATE TABLE t (id INT PRIMARY KEY, w TIMESTAMPTZ, u TIMESTAMP GENERATED ALWAYS AS (w AT TIME ZONE 'UTC') STORED); \
             INSERT INTO t (id, w) VALUES (1, '2026-07-01 12:00'), (2, NULL); \
             UPDATE t SET w = '2026-07-01 12:00' WHERE id = 2",
        )
        .await
        .expect("rows");
    let want = "2026-07-01 12:00:00+03|2026-07-01 09:00:00";
    assert_eq!(psql(&client, "SELECT w, u FROM t ORDER BY id").await, [want, want]);
}

/// A statement prepared under one zone and run under another reads its
/// constant in the zone it runs in, also once its plan was learned.
#[tokio::test(flavor = "multi_thread")]
async fn a_prepared_statement_follows_a_change_of_zone() {
    let server = TestServer::start().await.expect("server");
    let client = connect(&config(&server)).await;
    client
        .batch_execute(
            "CREATE TABLE t (id INT PRIMARY KEY, w TIMESTAMPTZ, n INT); \
             INSERT INTO t VALUES (1, '2026-07-01 12:00+00', 0), (2, '2026-07-01 12:00+03', 0), (3, '2026-07-01 12:00+09', 0)",
        )
        .await
        .expect("rows");
    let read = client.prepare("SELECT id FROM t WHERE w = '2026-07-01 12:00' AND id > $1").await.expect("read");
    let write = client.prepare("UPDATE t SET w = '2026-07-01 12:00' WHERE id = $1").await.expect("write");
    client.batch_execute("INSERT INTO t VALUES (9, NULL, 0)").await.expect("a row to write");
    for (zone, id) in [("UTC", 1), ("Europe/Sofia", 2), ("Asia/Tokyo", 3), ("UTC", 1)] {
        client.batch_execute(&format!("SET TIME ZONE '{zone}'")).await.expect("zone");
        for floor in [0i32, -1, -2, -3] {
            let rows = client.query(&read, &[&floor]).await.expect("read");
            let ids: Vec<i32> = rows.iter().map(|r| r.get(0)).filter(|id| *id != 9).collect();
            assert_eq!(ids, [id], "{zone}");
            assert_eq!(client.execute(&write, &[&9i32]).await.expect("write"), 1);
        }
        let same = format!("SELECT count(*) FROM t a JOIN t b ON a.w = b.w WHERE a.id = 9 AND b.id = {id}");
        assert_eq!(psql(&client, &same).await, ["1"], "{zone}");
    }
}

/// A foreign key on timestamps holds in a session of another zone.
#[tokio::test(flavor = "multi_thread")]
async fn a_foreign_key_on_a_timestamp_holds_in_any_zone() {
    let server = TestServer::start().await.expect("server");
    let client = connect(&config(&server)).await;
    for (table, ty) in [("p", "TIMESTAMP"), ("w", "TIMESTAMPTZ")] {
        client
            .batch_execute(&format!(
                "SET TIME ZONE 'UTC'; CREATE TABLE {table} (k {ty} PRIMARY KEY); \
                 CREATE TABLE {table}_child (id INT PRIMARY KEY, k {ty} REFERENCES {table} (k) ON UPDATE CASCADE); \
                 SET TIME ZONE 'Europe/Sofia'; INSERT INTO {table} VALUES ('2026-07-01 12:00'), ('2026-07-02 12:00'); \
                 INSERT INTO {table}_child VALUES (1, '2026-07-01 12:00')"
            ))
            .await
            .unwrap_or_else(|e| panic!("{ty}: {e:?}"));
        for refused in [
            format!("INSERT INTO {table}_child VALUES (2, '2026-07-01 09:00')"),
            format!("DELETE FROM {table} WHERE k = '2026-07-01 12:00'"),
        ] {
            let e = client.batch_execute(&refused).await.expect_err(&refused);
            assert_eq!(e.code().map(|c| c.code()), Some("23503"), "{refused}: {e}");
        }
        client
            .batch_execute(&format!("UPDATE {table} SET k = '2026-07-03 12:00' WHERE k = '2026-07-01 12:00'"))
            .await
            .unwrap_or_else(|e| panic!("{ty}: {e:?}"));
        let same = format!("SELECT count(*) FROM {table}_child c WHERE c.k = '2026-07-03 12:00'");
        assert_eq!(psql(&client, &same).await, ["1"], "{ty}");
    }
}

/// A `timestamptz` generated from a date is midnight UTC whichever session
/// writes the row. (PostgreSQL refuses the column, whose value would depend
/// on the writer's zone, so no fixture holds it.)
#[tokio::test(flavor = "multi_thread")]
async fn a_generated_timestamptz_does_not_follow_the_writers_zone() {
    let server = TestServer::start().await.expect("server");
    let client = connect(&config(&server)).await;
    client
        .batch_execute(
            "CREATE TABLE g (id INT PRIMARY KEY, d DATE, w TIMESTAMPTZ GENERATED ALWAYS AS (d) STORED); \
             CREATE TABLE s (id INT PRIMARY KEY, d DATE); INSERT INTO s VALUES (1, '2026-07-01')",
        )
        .await
        .expect("tables");
    for (zone, id) in [("UTC", 1), ("Europe/Sofia", 2), ("America/St_Johns", 3)] {
        client
            .batch_execute(&format!(
                "SET TIME ZONE '{zone}'; INSERT INTO g (id, d) VALUES ({id}, '2026-07-01'); \
                 INSERT INTO g (id, d) SELECT {id} + 10, d FROM s; \
                 INSERT INTO g (id, d) VALUES ({id} + 20, '2026-01-01'); UPDATE g SET d = '2026-07-01' WHERE id = {id} + 20"
            ))
            .await
            .unwrap_or_else(|e| panic!("{zone}: {e:?}"));
    }
    client.batch_execute("SET TIME ZONE 'UTC'").await.expect("zone");
    assert_eq!(psql(&client, "SELECT DISTINCT w FROM g").await, ["2026-07-01 00:00:00+00"]);
}

/// The same for every other way a row is written, and for an expression that
/// is another value under UTC than in the session: the generated column is
/// computed under UTC from what the session stored.
#[tokio::test(flavor = "multi_thread")]
async fn every_write_computes_a_generated_column_alike() {
    use futures_util::SinkExt;
    let server = TestServer::start().await.expect("server");
    let client = connect(&config(&server)).await;
    client
        .batch_execute(
            "CREATE TABLE s (id INT PRIMARY KEY, d DATE); INSERT INTO s VALUES (1, '2026-07-01'); \
             CREATE TABLE g (id INT PRIMARY KEY, d DATE, ev TIMESTAMPTZ, w TIMESTAMPTZ GENERATED ALWAYS AS (d) STORED, \
             p TIMESTAMP GENERATED ALWAYS AS (d) STORED, dy DATE GENERATED ALWAYS AS (ev) STORED, \
             h INT GENERATED ALWAYS AS (extract(hour from ev)) STORED, late BOOLEAN GENERATED ALWAYS AS (ev > '2026-01-01 00:00') STORED); \
             CREATE TABLE u (id INT PRIMARY KEY, d DATE, w TIMESTAMPTZ GENERATED ALWAYS AS (d) STORED, seen TIMESTAMPTZ); \
             CREATE FUNCTION same() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$; \
             CREATE TRIGGER t BEFORE INSERT OR UPDATE ON u FOR EACH ROW EXECUTE FUNCTION same()",
        )
        .await
        .expect("tables");
    for (at, zone) in ["UTC", "Europe/Sofia", "America/St_Johns"].into_iter().enumerate() {
        let id = |n: usize| at * 100 + n;
        client.batch_execute(&format!("SET TIME ZONE '{zone}'")).await.expect("zone");
        for sql in [
            format!("INSERT INTO g (id, d) VALUES ({}, '2026-07-01'), ({}, date '2026-07-01')", id(1), id(2)),
            format!("INSERT INTO g (id, d) SELECT {}, d FROM s", id(3)),
            format!("INSERT INTO g (id, d) VALUES ({}, '2026-01-01')", id(4)),
            format!("INSERT INTO g (id, d) VALUES ({}, '2026-07-01') ON CONFLICT (id) DO UPDATE SET d = excluded.d", id(4)),
            format!("INSERT INTO g (id, d) VALUES ({}, '2026-01-01'), ({}, '2026-01-01')", id(5), id(6)),
            format!("UPDATE g SET d = s.d FROM s WHERE g.id = {}", id(5)),
            format!("MERGE INTO g USING s ON g.id = s.id + {} WHEN MATCHED THEN UPDATE SET d = s.d", id(5)),
            format!("MERGE INTO g USING s ON g.id = s.id + {0} WHEN NOT MATCHED THEN INSERT (id, d) VALUES (s.id + {0}, s.d)", id(6)),
            format!("INSERT INTO g (id, d) VALUES ({}, '2026-06-30')", id(8)),
            format!("UPDATE g SET d = d + 1 WHERE id = {}", id(8)),
            // The day of an instant is the session's.
            format!("INSERT INTO g (id, d) VALUES ({}, '2026-06-30 23:00+00'::timestamptz::date)", id(10)),
            format!("INSERT INTO g (id, ev) VALUES ({}, '2026-06-30 23:00+00')", id(11)),
            format!("UPDATE g SET d = ev::date WHERE id = {}", id(11)),
            // Of a day, a wall clock and an instant, each as it is stored.
            format!("INSERT INTO g (id, ev) VALUES ({}, timestamp '2026-07-01 10:00')", id(12)),
            format!("INSERT INTO g (id, ev) VALUES ({}, '2025-12-31 23:00+00')", id(13)),
            format!("UPDATE g SET ev = ev + interval '30 minutes' WHERE id = {}", id(13)),
            format!("UPDATE g SET ev = timestamp '2026-07-01 10:00' WHERE id = {}", id(3)),
            format!("INSERT INTO u (id, d) VALUES ({}, '2026-07-01')", id(1)),
            format!("INSERT INTO u (id, d) VALUES ({}, '2026-07-01') ON CONFLICT (id) DO UPDATE SET d = excluded.d, seen = excluded.w", id(1)),
        ] {
            client.batch_execute(&sql).await.unwrap_or_else(|e| panic!("{zone}: {sql}: {e:?}"));
        }
        let sink = client.copy_in("COPY g (id, d) FROM STDIN").await.expect("copy");
        futures_util::pin_mut!(sink);
        sink.send(bytes::Bytes::from(format!("{}\t2026-07-01\n", id(9)))).await.expect("send");
        assert_eq!(sink.finish().await.expect("finish"), 1);
        // The rows there are, each computed as the column is added.
        client
            .batch_execute(&format!("ALTER TABLE s ADD COLUMN w{at} TIMESTAMPTZ GENERATED ALWAYS AS (d) STORED"))
            .await
            .expect("column");
    }
    client.batch_execute("SET TIME ZONE 'UTC'").await.expect("zone");
    assert_eq!(
        psql(
            &client,
            "SELECT id, d, ev, w, p, dy, h, late FROM g WHERE w IS DISTINCT FROM d::timestamptz OR p IS DISTINCT FROM d::timestamp \
             OR dy IS DISTINCT FROM ev::date OR h IS DISTINCT FROM extract(hour from ev)::int \
             OR late IS DISTINCT FROM (ev > '2026-01-01 00:00') ORDER BY id"
        )
        .await,
        Vec::<String>::new()
    );
    assert_eq!(psql(&client, "SELECT DISTINCT w FROM g WHERE id % 100 IN (1, 2, 3, 4, 5, 6, 7, 8, 9)").await, ["2026-07-01 00:00:00+00"]);
    assert_eq!(
        psql(&client, "SELECT id, d FROM g WHERE id % 100 IN (10, 11) ORDER BY id").await,
        ["10|2026-06-30", "11|2026-06-30", "110|2026-07-01", "111|2026-07-01", "210|2026-06-30", "211|2026-06-30"]
    );
    assert_eq!(psql(&client, "SELECT DISTINCT w, seen FROM u").await, ["2026-07-01 00:00:00+00|2026-07-01 00:00:00+00"]);
    assert_eq!(
        psql(&client, "SELECT w0, w1, w2 FROM s").await,
        ["2026-07-01 00:00:00+00|2026-07-01 00:00:00+00|2026-07-01 00:00:00+00"]
    );
}

/// A constant of another type than its column's is read by the generation
/// expression as the row stores it.
#[tokio::test(flavor = "multi_thread")]
async fn a_generated_column_reads_a_converted_constant_as_stored() {
    let server = TestServer::start().await.expect("server");
    let client = connect(&config(&server)).await;
    client
        .batch_execute(
            "CREATE TABLE k (id INT PRIMARY KEY, w TIMESTAMPTZ, p TIMESTAMP, x TEXT, w2 TIMESTAMPTZ GENERATED ALWAYS AS (w) STORED, \
             p2 TIMESTAMP GENERATED ALWAYS AS (p) STORED, x2 TEXT GENERATED ALWAYS AS (lower(x)) STORED)",
        )
        .await
        .expect("table");
    client.batch_execute("SET TIME ZONE 'Europe/Sofia'").await.expect("zone");
    client
        .batch_execute(
            "INSERT INTO k (id, w, p, x) VALUES \
             (1, timestamp '2026-07-01 10:00+00', timestamptz '2026-07-01 10:00+00', '2026-07-01 10:00+00'::timestamptz::text), \
             (2, '2026-07-01 10:00+00'::timestamp, '2026-07-01 10:00+00'::timestamptz, NULL)",
        )
        .await
        .expect("rows");
    let want = "2026-07-01 10:00:00+03|2026-07-01 10:00:00+03|2026-07-01 13:00:00|2026-07-01 13:00:00";
    assert_eq!(
        psql(&client, "SELECT id, w, w2, p, p2, x, x2 FROM k ORDER BY id").await,
        [format!("1|{want}|2026-07-01 13:00:00+03|2026-07-01 13:00:00+03"), format!("2|{want}||")]
    );
}

/// A large load into a columnar table goes by a lane of its own after the
/// first 64 KiB: a time without an offset is the session's there too.
#[tokio::test(flavor = "multi_thread")]
async fn a_large_load_of_a_columnar_table_is_read_in_the_sessions_zone() {
    use futures_util::SinkExt;
    let server = TestServer::start().await.expect("server");
    let client = connect(&config(&server)).await;
    client
        .batch_execute(
            "CREATE TABLE c (id INT, w TIMESTAMPTZ, z TIMESTAMPTZ) USING columnar; \
             CREATE TABLE i (id INT, w TIMESTAMPTZ) USING columnar; CREATE TABLE s (id INT, p TIMESTAMP); \
             INSERT INTO s SELECT g, TIMESTAMP '2026-07-01 10:00:00' FROM generate_series(1, 20000) g; \
             SET TIME ZONE 'Europe/Sofia'",
        )
        .await
        .expect("tables");
    let rows: String = (0..20_000).map(|id| format!("{id}\t2026-07-01 10:00:00\t2026-07-01 10:00:00+00\n")).collect();
    let sink = client.copy_in("COPY c FROM STDIN").await.expect("copy");
    futures_util::pin_mut!(sink);
    sink.send(bytes::Bytes::from(rows)).await.expect("send");
    assert_eq!(sink.finish().await.expect("finish"), 20_000);
    assert_eq!(
        psql(&client, "SELECT count(*), min(w), max(w), min(z), max(z) FROM c").await,
        ["20000|2026-07-01 10:00:00+03|2026-07-01 10:00:00+03|2026-07-01 13:00:00+03|2026-07-01 13:00:00+03"]
    );
    client.batch_execute("INSERT INTO i SELECT id, p FROM s").await.expect("insert");
    assert_eq!(
        psql(&client, "SELECT count(*), min(w), max(w) FROM i").await,
        ["20000|2026-07-01 10:00:00+03|2026-07-01 10:00:00+03"]
    );
}

/// A constant of a declaration in a spelling that is not ISO is the instant
/// it was for the session that declared it.
#[tokio::test(flavor = "multi_thread")]
async fn a_declared_constant_in_another_spelling_keeps_its_instant() {
    let server = TestServer::start().await.expect("server");
    let client = connect(&config(&server)).await;
    client
        .batch_execute(
            "SET TIME ZONE 'Europe/Sofia'; \
             CREATE TABLE t (id INT PRIMARY KEY, a TIMESTAMPTZ DEFAULT 'Jan 2 2024 10:00', b TIMESTAMPTZ DEFAULT '20240102 10:00', \
             w TIMESTAMPTZ CHECK (w > 'Jan 2 2024 10:00')); \
             INSERT INTO t (id) VALUES (1); SET TIME ZONE 'UTC'; INSERT INTO t (id, w) VALUES (2, '2024-01-02 08:30')",
        )
        .await
        .expect("rows");
    assert_eq!(psql(&client, "SELECT DISTINCT a, b FROM t").await, ["2024-01-02 08:00:00+00|2024-01-02 08:00:00+00"]);
    assert_eq!(answered(&client, "INSERT INTO t (id, w) VALUES (3, '2024-01-02 07:30')").await, ["ERROR 23514"]);
}

/// What an upsert compares and proposes is what the table stores: a kept
/// constant without an offset is UTC's in a session of another zone.
#[tokio::test(flavor = "multi_thread")]
async fn an_upsert_reads_kept_constants_as_the_table_does() {
    let server = TestServer::start().await.expect("server");
    let client = connect(&config(&server)).await;
    client
        .batch_execute(
            "CREATE TABLE k (w TIMESTAMPTZ PRIMARY KEY DEFAULT '2026-07-01 10:00', n INT); \
             CREATE TABLE g (id INT PRIMARY KEY, w TIMESTAMPTZ, late BOOLEAN GENERATED ALWAYS AS (w > '2026-01-01 00:00') STORED, seen BOOLEAN); \
             CREATE FUNCTION same() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$; \
             CREATE TRIGGER t BEFORE INSERT ON g FOR EACH ROW EXECUTE FUNCTION same(); \
             SET TIME ZONE 'Europe/Sofia'",
        )
        .await
        .expect("tables");
    // 10:00 UTC is 13:00 in Sofia: one key twice, then two keys.
    let upsert = |at: &str| format!("INSERT INTO k VALUES (DEFAULT, 1), ('{at}', 2) ON CONFLICT (w) DO UPDATE SET n = excluded.n");
    assert_eq!(answered(&client, &upsert("2026-07-01 13:00")).await, ["ERROR 21000"]);
    assert_eq!(answered(&client, &upsert("2026-07-01 10:00")).await, Vec::<String>::new());
    assert_eq!(psql(&client, "SELECT w, n FROM k ORDER BY w").await, ["2026-07-01 10:00:00+03|2", "2026-07-01 13:00:00+03|1"]);
    // Past midnight in Sofia, not yet in UTC.
    for _ in 0..2 {
        client
            .batch_execute("INSERT INTO g (id, w) VALUES (1, '2025-12-31 23:00+00') ON CONFLICT (id) DO UPDATE SET seen = excluded.late")
            .await
            .expect("upsert");
    }
    assert_eq!(psql(&client, "SELECT late, seen FROM g").await, ["f|f"]);
}

const WRITES: &str = include_str!("fixtures/session_time_zone_writes.sql");
const READS: &str = include_str!("fixtures/session_time_zone_reads.sql");
const READ_ANSWERS: &str = include_str!("fixtures/session_time_zone_reads.pg18");

/// The blocks of a fixture: a line `-- name` and the lines after it.
fn blocks(text: &'static str) -> Vec<(&'static str, Vec<&'static str>)> {
    let mut out: Vec<(&str, Vec<&str>)> = Vec::new();
    for line in text.lines() {
        match line.strip_prefix("-- ") {
            Some(name) => out.push((name, Vec::new())),
            None => out.last_mut().expect("a name before its lines").1.push(line),
        }
    }
    out
}

/// A statement's rows, a NULL as `~`; an error as its SQLSTATE.
async fn answered(client: &Client, sql: &str) -> Vec<String> {
    match client.simple_query(sql).await {
        Ok(messages) => messages
            .iter()
            .filter_map(|m| match m {
                SimpleQueryMessage::Row(row) => {
                    Some((0..row.len()).map(|i| row.get(i).unwrap_or("~")).collect::<Vec<_>>().join("|"))
                }
                _ => None,
            })
            .collect(),
        Err(e) => vec![format!("ERROR {}", e.code().map_or("(connection)", |c| c.code()))],
    }
}

/// Every statement of `script` answers what `answers` holds under its name,
/// and nothing where that holds none (`name skip`: not compared).
async fn answers_as_postgresql(script: &'static str, answers: &'static str, zone: &str) {
    let server = TestServer::start().await.expect("server");
    let client = connect(&config(&server)).await;
    let wanted: std::collections::HashMap<&str, Vec<&str>> = blocks(answers).into_iter().collect();
    let mut wrong = Vec::new();
    for (name, lines) in blocks(script) {
        let sql = lines.join("\n").replace(":'zone'", &format!("'{zone}'"));
        let got = answered(&client, &sql).await;
        if wanted.contains_key(format!("{name} skip").as_str()) {
            continue;
        }
        let want = wanted.get(name).cloned().unwrap_or_default();
        if got != want {
            wrong.push(format!("{name}: {sql}\n  want {want:?}\n  got  {got:?}"));
        }
    }
    assert!(wrong.is_empty(), "{zone}: {} statements differ\n{}", wrong.len(), wrong.join("\n"));
}

/// Everything that writes a timestamp: INSERT of values and of a query,
/// defaults, ON CONFLICT, UPDATE, DELETE, MERGE, CREATE TABLE AS, ALTER TYPE,
/// checks, keys, partitions, triggers, views, arrays, ranges and documents,
/// in row and columnar tables, with the hours a zone skips and repeats.
#[tokio::test(flavor = "multi_thread")]
async fn writes_convert_between_the_two_kinds_in_sofia() {
    answers_as_postgresql(WRITES, include_str!("fixtures/session_time_zone_writes_sofia.pg18"), "Europe/Sofia").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn writes_convert_between_the_two_kinds_in_st_johns() {
    answers_as_postgresql(WRITES, include_str!("fixtures/session_time_zone_writes_st_johns.pg18"), "America/St_Johns").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn writes_convert_between_the_two_kinds_in_kolkata() {
    answers_as_postgresql(WRITES, include_str!("fixtures/session_time_zone_writes_kolkata.pg18"), "Asia/Kolkata").await;
}

/// The same script under UTC, where the two kinds are one number.
#[tokio::test(flavor = "multi_thread")]
async fn writes_under_utc_are_as_they_were() {
    answers_as_postgresql(WRITES, include_str!("fixtures/session_time_zone_writes_utc.pg18"), "UTC").await;
}

/// Reads of row, columnar and partitioned tables that once compared or showed
/// the raw number, each in the zones where it did, and under UTC.
#[tokio::test(flavor = "multi_thread")]
async fn reads_convert_between_the_two_kinds() {
    answers_as_postgresql(READS, READ_ANSWERS, "UTC").await;
}

/// A timestamp constant beside a column of the other kind in what an
/// aggregate evaluates: its argument, its FILTER, its order, a grouping key,
/// HAVING, a window. Answers of PostgreSQL 18, in each zone.
#[tokio::test(flavor = "multi_thread")]
async fn aggregates_compare_the_two_kinds_in_the_sessions_zone() {
    let cases = [
        (
            "SELECT count(*) FILTER (WHERE w >= timestamp '2026-07-01 10:00'), count(*) FILTER (WHERE p >= timestamptz '2026-07-01 10:00+00') FROM {t}",
            ["6|7", "7|6", "5|8"],
        ),
        (
            "SELECT count(*) FILTER (WHERE timestamp '2026-07-01 10:00' > w), count(*) FILTER (WHERE timestamptz '2026-07-01 10:00+00' > p) FROM {t}",
            ["8|7", "7|8", "9|6"],
        ),
        (
            "SELECT sum(CASE WHEN w >= timestamp '2026-07-01 10:00' THEN 1 ELSE 0 END), sum(CASE WHEN p >= timestamptz '2026-07-01 10:00+00' THEN id END) FROM {t}",
            ["6|45", "7|44", "5|48"],
        ),
        (
            "SELECT count(*) FILTER (WHERE w BETWEEN timestamp '2026-06-30 23:00' AND timestamp '2026-07-01 10:00'), count(*) FILTER (WHERE NOT p < timestamptz '2026-03-29 01:30+00') FROM {t}",
            ["2|12", "3|12", "2|12"],
        ),
        (
            "SELECT count(*) FILTER (WHERE w = timestamp '2026-07-01 13:00'), count(*) FILTER (WHERE w <> timestamp '2026-07-01' + interval '13 hours') FROM {t}",
            ["1|13", "1|13", "0|14"],
        ),
        (
            "SELECT count(*) FILTER (WHERE d >= timestamptz '2026-06-30 23:00+00'), count(*) FILTER (WHERE d < timestamp '2026-07-01 10:00') FROM {t}",
            ["8|9", "5|9", "8|9"],
        ),
        (
            "SELECT max(CASE WHEN w >= timestamp '2026-07-01 10:00' THEN w ELSE p END), min(CASE WHEN w >= timestamp '2026-07-01 10:00' THEN id END) FROM {t}",
            ["2026-11-01 04:45:00+00|1", "2026-11-01 06:45:00+02|1", "2026-11-01 01:15:00-03:30|3"],
        ),
        (
            "SELECT count(DISTINCT CASE WHEN w >= timestamp '2026-07-01 10:00' THEN g END), string_agg(id::text, ',' ORDER BY w >= timestamp '2026-07-01 10:00', id) FROM {t}",
            ["3|2,4,5,6,9,10,14,15,1,3,7,8,11,12,13", "4|2,5,6,9,10,14,15,1,3,4,7,8,11,12,13", "3|1,2,4,5,6,9,10,14,15,3,7,8,11,12,13"],
        ),
        (
            "SELECT g, count(*) FROM {t} GROUP BY g HAVING count(*) FILTER (WHERE w >= timestamp '2026-07-01 10:00') > 1 ORDER BY g",
            ["1|3; 3|3; 4|3", "1|3; 3|3; 4|3", "3|3; 4|3"],
        ),
        (
            "SELECT w >= timestamp '2026-07-01 10:00' AS late, count(*) FROM {t} GROUP BY 1 ORDER BY 1",
            ["f|8; t|6; ~|1", "f|7; t|7; ~|1", "f|9; t|5; ~|1"],
        ),
        (
            "SELECT DISTINCT w >= timestamp '2026-07-01 10:00' AS late FROM {t} ORDER BY 1",
            ["f; t; ~", "f; t; ~", "f; t; ~"],
        ),
        (
            "SELECT id, sum(CASE WHEN w >= timestamp '2026-07-01 10:00' THEN 1 ELSE 0 END) OVER (ORDER BY id) FROM {t} WHERE id < 5 ORDER BY id",
            ["1|1; 2|1; 3|2; 4|2", "1|1; 2|1; 3|2; 4|3", "1|0; 2|0; 3|1; 4|1"],
        ),
    ];
    let server = TestServer::start().await.expect("server");
    let client = connect(&config(&server)).await;
    let setup: std::collections::HashMap<&str, Vec<&str>> = blocks(READS).into_iter().collect();
    for i in 0..=14 {
        let sql = setup[format!("setup{i}").as_str()].join("\n");
        client.batch_execute(&sql).await.unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    }
    let mut wrong = Vec::new();
    for (at, zone) in ["UTC", "Europe/Sofia", "America/St_Johns"].into_iter().enumerate() {
        client.batch_execute(&format!("SET TIME ZONE '{zone}'")).await.expect("zone");
        for (sql, want) in &cases {
            // In rows, in columns, in partitions.
            for table in ["r", "c", "q"] {
                let sql = sql.replace("{t}", table);
                let got = answered(&client, &sql).await.join("; ");
                if got != want[at] {
                    wrong.push(format!("{zone}: {sql}\n  want {}\n  got  {got}", want[at]));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{} answers differ\n{}", wrong.len(), wrong.join("\n"));
    // (In St. John's now.) A constant beside an aggregate keeps its kind.
    for from in ["r", "r a JOIN rp b ON a.id = b.id"] {
        let sql = format!("SELECT timestamp '2026-07-01 10:00', timestamptz '2026-07-01 10:00+00', count(*) > 0 FROM {from}");
        assert_eq!(answered(&client, &sql).await, ["2026-07-01 10:00:00|2026-07-01 07:30:00-02:30|t"], "{from}");
    }
}
