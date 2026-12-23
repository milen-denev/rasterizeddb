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
