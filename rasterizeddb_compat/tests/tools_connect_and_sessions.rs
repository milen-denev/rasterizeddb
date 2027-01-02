//! What database tools and drivers send when they connect, and what their
//! session, process-list, explain and rename dialogs send after: the exact
//! statements, with PostgreSQL's answers. The native protocol's side is
//! `rasterizeddb_core/tests/native_sessions.rs`.

use std::time::Duration;

use rasterizeddb_compat::TestServer;
use rasterizeddb_core::auth::AuthMethod;
use rasterizeddb_core::pgwire::TlsMode;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_postgres::types::Type;
use tokio_postgres::{Client, NoTls, SimpleQueryMessage};

async fn connect(url: &str) -> Client {
    let (client, connection) = tokio_postgres::connect(url, NoTls).await.expect("connects");
    tokio::spawn(connection);
    client
}

async fn rows(c: &Client, sql: &str) -> Vec<String> {
    c.simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e:?}"))
        .into_iter()
        .filter_map(|m| match m {
            SimpleQueryMessage::Row(r) => {
                Some((0..r.len()).map(|i| r.get(i).unwrap_or("NULL").to_string()).collect::<Vec<_>>().join("|"))
            }
            _ => None,
        })
        .collect()
}

async fn code(c: &Client, sql: &str) -> String {
    let e = c.simple_query(sql).await.expect_err(sql);
    e.code().map(|s| s.code().to_string()).unwrap_or_else(|| panic!("{sql}: {e}"))
}

async fn pid(c: &Client) -> i32 {
    c.query_one("SELECT pg_backend_pid()", &[]).await.expect("pid").get(0)
}

/// Reads messages up to `ReadyForQuery`, keeping each `ParameterStatus`.
async fn parameters(stream: &mut TcpStream) -> Vec<(String, String)> {
    let mut seen = Vec::new();
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let tag = stream.read_u8().await.expect("a message");
            let len = stream.read_i32().await.expect("its length") as usize;
            let mut body = vec![0u8; len - 4];
            stream.read_exact(&mut body).await.expect("its body");
            match tag {
                b'S' => {
                    let mut parts = body.split(|b| *b == 0).map(|p| String::from_utf8_lossy(p).into_owned());
                    seen.push((parts.next().unwrap(), parts.next().unwrap()));
                }
                b'E' => panic!("refused: {}", String::from_utf8_lossy(&body)),
                b'Z' => break,
                _ => {}
            }
        }
    })
    .await
    .expect("the server answers");
    seen
}

/// Catches a parameter the login leaves out. Without `integer_datetimes=on`
/// pgjdbc read each binary timestamp as a float: 2000-01-01, with no error,
/// from the sixth run of a prepared statement on. Also one that changes and
/// is not reported again.
#[tokio::test(flavor = "multi_thread")]
async fn a_login_is_told_the_parameters_a_driver_decides_by() {
    let server = TestServer::start().await.expect("server");
    let mut stream = TcpStream::connect(("127.0.0.1", server.port())).await.expect("connect");
    let mut body = 196608i32.to_be_bytes().to_vec();
    for s in ["user", "rasterized", "database", "postgres", "application_name", "tool"] {
        body.extend_from_slice(s.as_bytes());
        body.push(0);
    }
    body.push(0);
    let mut login = ((body.len() + 4) as i32).to_be_bytes().to_vec();
    login.extend_from_slice(&body);
    stream.write_all(&login).await.expect("startup");
    let seen = parameters(&mut stream).await;
    for (name, value) in [
        ("integer_datetimes", "on"),
        ("server_encoding", "UTF8"),
        ("client_encoding", "UTF8"),
        ("IntervalStyle", "postgres"),
        ("standard_conforming_strings", "on"),
        ("is_superuser", "on"),
        ("session_authorization", "rasterized"),
        ("application_name", "tool"),
    ] {
        let got: Vec<&str> = seen.iter().filter(|(n, _)| n == name).map(|(_, v)| v.as_str()).collect();
        assert_eq!(got, [value], "{name} in {seen:?}");
    }
    let sql = b"SET application_name = 'other'\0";
    let mut query = vec![b'Q'];
    query.extend_from_slice(&((sql.len() + 4) as i32).to_be_bytes());
    query.extend_from_slice(sql);
    stream.write_all(&query).await.expect("query");
    assert_eq!(parameters(&mut stream).await, [("application_name".to_string(), "other".to_string())]);

    // The binary form is the 64-bit integer the parameter promises.
    let c = connect(&server.url()).await;
    c.batch_execute("CREATE TABLE ts (id INT PRIMARY KEY, at TIMESTAMP); INSERT INTO ts VALUES (1, '2026-03-04 05:06:07.5')").await.unwrap();
    let statement = c.prepare("SELECT at FROM ts WHERE id = $1").await.unwrap();
    for _ in 0..7 {
        let at: chrono::NaiveDateTime = c.query_one(&statement, &[&1i32]).await.unwrap().get(0);
        assert_eq!(at.to_string(), "2026-03-04 05:06:07.500");
    }
}

/// Catches a call that is replaced by its value when it runs and is not
/// when it is described: `Describe` said "no data", the row came all the
/// same, and pgjdbc dropped the connection.
#[tokio::test(flavor = "multi_thread")]
async fn a_call_is_described_as_it_answers() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server.url()).await;
    c.batch_execute(
        "CREATE TABLE orders (id SERIAL PRIMARY KEY, n INT); INSERT INTO orders (n) VALUES (1), (2); \
         CREATE VIEW totals AS SELECT n FROM orders",
    )
    .await
    .expect("schema");
    for (sql, name, of) in [
        ("SELECT pg_get_viewdef('totals')", "pg_get_viewdef", Type::TEXT),
        ("SELECT pg_get_serial_sequence('orders','id')", "pg_get_serial_sequence", Type::TEXT),
        ("SELECT pg_relation_size('orders'::regclass)", "pg_relation_size", Type::INT8),
        ("SELECT pg_total_relation_size('orders'::regclass) > 0 AS big", "big", Type::BOOL),
        ("SELECT pg_cancel_backend(999999)", "pg_cancel_backend", Type::BOOL),
        ("SELECT pg_terminate_backend(999999)", "pg_terminate_backend", Type::BOOL),
        ("SELECT set_config('app.x', '1', false)", "set_config", Type::TEXT),
        ("SELECT pg_backend_pid()", "pg_backend_pid", Type::INT4),
    ] {
        let statement = c.prepare(sql).await.unwrap_or_else(|e| panic!("{sql}: {e:?}"));
        let described: Vec<(&str, &Type)> = statement.columns().iter().map(|c| (c.name(), c.type_())).collect();
        assert_eq!(described, [(name, &of)], "{sql}");
        let row = c.query_one(&statement, &[]).await.unwrap_or_else(|e| panic!("{sql}: {e:?}"));
        assert_eq!(row.len(), 1, "{sql}");
        // Read in the binary form of the type it was described with.
        match of {
            Type::BOOL => assert!(row.try_get::<_, bool>(0).is_ok(), "{sql}"),
            Type::INT4 => assert!(row.get::<_, i32>(0) > 0, "{sql}"),
            Type::INT8 => assert!(row.get::<_, i64>(0) >= 0, "{sql}"),
            _ => assert!(!row.get::<_, String>(0).is_empty(), "{sql}"),
        }
    }
}

/// pgAdmin's and Adminer's statements at connect, in order, on one
/// connection. Catches a relation or a call that is not answered, and a
/// `set_config` over a relation that sets when no row matches.
#[tokio::test(flavor = "multi_thread")]
async fn the_tools_connect_statements_run_in_order() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server.url()).await;
    c.batch_execute("SET DateStyle=ISO; SET client_min_messages=notice; SET client_encoding='utf-8';").await.expect("settings");
    assert_eq!(rows(&c, "SELECT set_config('bytea_output','hex',false) FROM pg_show_all_settings() WHERE name = 'bytea_output'").await, ["hex"]);
    assert_eq!(rows(&c, "SELECT gss_authenticated, encrypted FROM pg_catalog.pg_stat_gssapi WHERE pid = pg_backend_pid()").await, ["f|f"]);
    let search_path = rows(&c, "SHOW search_path").await;
    assert!(rows(&c, "SELECT set_config('search_path', '\"none\"', false) FROM pg_namespace WHERE nspname = 'no_such'").await.is_empty());
    assert_eq!(rows(&c, "SHOW search_path").await, search_path, "no row, nothing set");
    assert_eq!(rows(&c, "SELECT set_config('search_path', '\"public\"', false) FROM pg_namespace WHERE nspname = 'public'").await, ["\"public\""]);
    assert_eq!(rows(&c, "SHOW search_path").await, ["\"public\""]);
}

/// Catches a session relation found by its bare name only, a counter that
/// is text, `SHOW ALL` missing, and an `application_name` that is the
/// login's for ever.
#[tokio::test(flavor = "multi_thread")]
async fn the_process_list_and_the_dashboard_answer() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server.url()).await;
    let same = "SELECT (SELECT count(*) FROM \"pg_settings\") = (SELECT count(*) FROM pg_settings)";
    assert_eq!(rows(&c, same).await, ["t"]);
    let listed: i64 = c.query_one("SELECT count(*) FROM \"pg_stat_activity\"", &[]).await.unwrap().get(0);
    assert!(listed >= 1);
    let blocks = c.prepare("SELECT blks_read, tup_returned FROM pg_stat_database").await.unwrap();
    assert!(blocks.columns().iter().all(|c| *c.type_() == Type::INT8), "{:?}", blocks.columns());
    rows(&c, "SELECT sum(blks_read) FROM pg_stat_database").await;

    let all = rows(&c, "SHOW ALL").await;
    assert!(all.iter().any(|r| r.starts_with("search_path|")), "{all:?}");
    c.batch_execute("SET application_name = 'x'").await.unwrap();
    assert_eq!(rows(&c, "SELECT application_name FROM pg_stat_activity WHERE pid = pg_backend_pid()").await, ["x"]);
}

/// Catches a signal that reaches nobody, one that ends more than the
/// statement, and a plain role ending an administrator's session.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn another_session_is_cancelled_and_ended() {
    let server = TestServer::start_with(TlsMode::Disable, AuthMethod::ScramSha256, Some("boot")).await.expect("server");
    let admin = connect(&server.url_as("rasterized", Some("boot"))).await;
    admin.batch_execute("CREATE USER app PASSWORD 'a'; CREATE USER other PASSWORD 'o'").await.expect("roles");
    assert_eq!(rows(&admin, "SELECT pg_cancel_backend(999999), pg_terminate_backend(999999)").await, ["f|f"]);

    let app = connect(&server.url_as("app", Some("a"))).await;
    let other = connect(&server.url_as("other", Some("o"))).await;
    for sql in [
        format!("SELECT pg_cancel_backend({})", pid(&admin).await),
        format!("SELECT pg_terminate_backend({})", pid(&admin).await),
        format!("SELECT pg_terminate_backend({})", pid(&other).await),
    ] {
        assert_eq!(code(&app, &sql).await, "42501", "{sql}");
    }
    assert_eq!(rows(&admin, "SELECT 1").await, ["1"]);
    assert_eq!(rows(&other, "SELECT 1").await, ["1"]);

    // The statement ends, the session does not.
    let sleeper = pid(&app).await;
    let sleeping = tokio::spawn(async move {
        let e = app.simple_query("SELECT pg_sleep(30)").await.expect_err("stopped");
        (e.code().map(|c| c.code().to_string()), app)
    });
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(rows(&admin, &format!("SELECT pg_cancel_backend({sleeper})")).await, ["t"]);
    let (stopped, app) = tokio::time::timeout(Duration::from_secs(10), sleeping).await.expect("ends soon").unwrap();
    assert_eq!(stopped.as_deref(), Some("57014"));
    assert_eq!(rows(&app, "SELECT 1").await, ["1"]);

    // The session ends, as a tool asks for it.
    let ended = rows(&admin, &format!("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE pid = {sleeper}")).await;
    assert_eq!(ended, ["t"]);
    let gone = tokio::time::timeout(Duration::from_secs(10), async {
        while !app.is_closed() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    });
    gone.await.expect("the connection is closed");
    assert!(rows(&admin, &format!("SELECT pid FROM pg_stat_activity WHERE pid = {sleeper}")).await.is_empty());
}

/// Catches a plan that is not JSON, one that names no table, and a column
/// a driver cannot read as `json`.
#[tokio::test(flavor = "multi_thread")]
async fn explain_answers_as_json_and_xml() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server.url()).await;
    c.batch_execute("CREATE TABLE t (id INT PRIMARY KEY, v INT); INSERT INTO t VALUES (1, 1), (2, 2)").await.unwrap();
    for sql in ["EXPLAIN (FORMAT JSON) SELECT 1", "EXPLAIN (ANALYZE, FORMAT JSON) SELECT v FROM t WHERE v > 1"] {
        let row = c.query_one(sql, &[]).await.unwrap_or_else(|e| panic!("{sql}: {e:?}"));
        assert_eq!((row.columns()[0].name(), row.columns()[0].type_()), ("QUERY PLAN", &Type::JSON), "{sql}");
        let plan: serde_json::Value = row.get(0);
        assert_eq!(plan.as_array().map(Vec::len), Some(1), "{plan}");
        assert!(plan[0]["Plan"]["Node Type"].is_string(), "{plan}");
        assert_eq!(plan.to_string().contains("\"Relation Name\":\"t\""), sql.contains("FROM t"), "{plan}");
    }
    let xml = rows(&c, "EXPLAIN (FORMAT XML) SELECT v FROM t").await.join("\n");
    assert!(xml.contains("<Relation-Name>t</Relation-Name>"), "{xml}");
    assert_eq!(code(&c, "EXPLAIN (FORMAT nonsense) SELECT 1").await, "22023");
}

/// The rename and owner dialogs. Catches a form that is not read, one that
/// a `ROLLBACK` does not take back, and a trigger left calling a function's
/// old name.
#[tokio::test(flavor = "multi_thread")]
async fn functions_and_triggers_are_renamed_and_given() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server.url()).await;
    c.batch_execute(
        "CREATE TABLE orders (id INT PRIMARY KEY, n INT); \
         CREATE FUNCTION twice(n integer) RETURNS integer LANGUAGE sql AS $$ SELECT n * 2 $$; \
         CREATE FUNCTION stamp() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.n := 7; RETURN NEW; END $$; \
         CREATE TRIGGER a BEFORE INSERT ON orders FOR EACH ROW EXECUTE FUNCTION stamp()",
    )
    .await
    .expect("schema");

    c.batch_execute("BEGIN; ALTER FUNCTION twice(integer) RENAME TO f; ALTER TRIGGER a ON orders RENAME TO b; ROLLBACK").await.expect("in a block");
    assert_eq!(rows(&c, "SELECT twice(4)").await, ["8"]);
    assert_eq!(code(&c, "SELECT f(4)").await, "42883");
    assert_eq!(code(&c, "ALTER TRIGGER b ON orders RENAME TO c").await, "42704");

    // pgAdmin sends the function and its owner in one request.
    c.batch_execute(
        "CREATE OR REPLACE FUNCTION public.twice(n integer) RETURNS integer LANGUAGE sql AS $$ SELECT n * 2 $$; \
         ALTER FUNCTION public.twice(integer) OWNER TO CURRENT_USER;",
    )
    .await
    .expect("create and own");
    c.batch_execute("ALTER FUNCTION twice(integer) RENAME TO f; ALTER FUNCTION stamp() RENAME TO mark; ALTER TRIGGER a ON orders RENAME TO b")
        .await
        .expect("renames");
    assert_eq!(rows(&c, "SELECT f(4)").await, ["8"]);
    assert_eq!(code(&c, "SELECT twice(4)").await, "42883");
    c.batch_execute("INSERT INTO orders VALUES (1, 1)").await.expect("the trigger still finds its function");
    assert_eq!(rows(&c, "SELECT n FROM orders").await, ["7"]);
    c.batch_execute("DROP TRIGGER b ON orders").await.expect("by its new name");

    assert_eq!(code(&c, "ALTER FUNCTION nothing(integer) RENAME TO g").await, "42883");
    c.batch_execute("REINDEX TABLE orders").await.expect("reindex");
    assert_eq!(code(&c, "REINDEX TABLE no_such").await, "42P01");
}

/// Catches a rename outside a block that commits its writes one by one: the
/// function was gone between the delete of its old row and the insert of its
/// new one, and a failure there lost it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_function_being_renamed_is_never_missing() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server.url()).await;
    c.batch_execute("CREATE FUNCTION fa() RETURNS integer LANGUAGE sql AS 'SELECT 1'").await.expect("function");
    let renamer = connect(&server.url()).await;
    let renames = tokio::spawn(async move {
        for _ in 0..20 {
            for sql in ["ALTER FUNCTION fa() RENAME TO fb", "ALTER FUNCTION fb() RENAME TO fa"] {
                renamer.batch_execute(sql).await.unwrap_or_else(|e| panic!("{sql}: {e:?}"));
            }
        }
    });
    let mut seen = Vec::new();
    while !renames.is_finished() {
        seen.extend(rows(&c, "SELECT count(*) FROM pg_proc WHERE proname IN ('fa', 'fb')").await);
    }
    renames.await.expect("the renames");
    assert!(seen.iter().all(|n| n == "1"), "{seen:?}");
}

/// Catches a plain role renaming or taking a function it does not own.
#[tokio::test(flavor = "multi_thread")]
async fn only_its_owner_renames_a_function() {
    let server = TestServer::start_with(TlsMode::Disable, AuthMethod::ScramSha256, Some("boot")).await.expect("server");
    let admin = connect(&server.url_as("rasterized", Some("boot"))).await;
    admin
        .batch_execute(
            "CREATE USER app PASSWORD 'a'; CREATE TABLE t (id INT PRIMARY KEY); \
             CREATE FUNCTION one() RETURNS integer LANGUAGE sql AS 'SELECT 1'",
        )
        .await
        .expect("schema");
    let app = connect(&server.url_as("app", Some("a"))).await;
    for sql in ["ALTER FUNCTION one() RENAME TO mine", "ALTER FUNCTION one() OWNER TO CURRENT_USER", "REINDEX TABLE t"] {
        assert_eq!(code(&app, sql).await, "42501", "{sql}");
    }
    assert_eq!(rows(&admin, "SELECT one()").await, ["1"]);
}

/// Catches the dialog's options refused, and one accepted that asks for
/// what a database here is not.
#[tokio::test(flavor = "multi_thread")]
async fn create_database_takes_the_options_that_are_already_true() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server.url()).await;
    c.batch_execute("CREATE DATABASE made ENCODING = 'UTF8'").await.expect("UTF8");
    assert_eq!(rows(&c, "SELECT datname FROM pg_database WHERE datname = 'made'").await, ["made"]);
    let refused = code(&c, "CREATE DATABASE other ENCODING = 'LATIN1'").await;
    assert!(["0A000", "22023", "42601"].contains(&refused.as_str()), "{refused}");
    assert!(rows(&c, "SELECT datname FROM pg_database WHERE datname = 'other'").await.is_empty());
}

/// Catches a call that is refused, left out or asked without end where
/// PostgreSQL runs it, and an ended session told of a cancelled statement.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sessions_are_signalled_wherever_the_call_stands() {
    let server = TestServer::start_with(TlsMode::Disable, AuthMethod::Trust, None).await.expect("server");
    let admin = connect(&server.url()).await;
    let two = "(VALUES (999998), (999999)) v(p)";
    for (sql, want) in [
        ("SELECT pg_terminate_backend(NULL), pg_cancel_backend(NULL)".to_string(), &["NULL|NULL"][..]),
        ("SELECT pg_terminate_backend(999999, 5) IS NULL, NOT pg_cancel_backend(999999)".into(), &["f|t"]),
        ("SELECT * FROM pg_cancel_backend(999999)".into(), &["f"]),
        ("SELECT x.ok FROM pg_cancel_backend(999999) AS x(ok)".into(), &["f"]),
        ("SELECT 1 WHERE pg_cancel_backend(999999)".into(), &[]),
        ("SELECT 1 WHERE NOT pg_cancel_backend(999999)".into(), &["1"]),
        (format!("SELECT count(*) FROM {two} WHERE NOT pg_cancel_backend(p)"), &["2"]),
        (format!("SELECT p, pg_cancel_backend(p) FROM {two} ORDER BY 1"), &["999998|f", "999999|f"]),
        ("WITH v AS (SELECT 999999 AS p) SELECT pg_cancel_backend(p) FROM v".into(), &["f"]),
        (format!("WITH v AS (SELECT pg_cancel_backend(p) AS ok FROM {two}) SELECT count(*) FROM v WHERE NOT ok"), &["2"]),
        (format!("SELECT 1 AS a, bool_or(pg_cancel_backend(p)) FROM {two} GROUP BY 1"), &["1|f"]),
        ("SELECT pg_cancel_backend(999998) UNION ALL SELECT pg_cancel_backend(999999)".into(), &["f", "f"]),
    ] {
        assert_eq!(rows(&admin, &sql).await, want, "{sql}");
    }
    let prepared = admin.query("SELECT pg_terminate_backend($1::int) AS gone", &[&999_999i32]).await.expect("prepared");
    assert!(!prepared[0].get::<_, bool>("gone"));
    assert_eq!(code(&admin, "SELECT pg_terminate_backend(999999, -1)").await, "22003");

    // Its own statement, and no other.
    assert_eq!(code(&admin, "SELECT pg_cancel_backend(pg_backend_pid())").await, "57014");
    assert_eq!(rows(&admin, "SELECT 1").await, ["1"]);

    admin.batch_execute("CREATE TABLE lk (id int PRIMARY KEY, v int); INSERT INTO lk VALUES (1, 1)").await.unwrap();
    // One that does nothing has nothing to cancel; its block goes on.
    let idle = connect(&server.url()).await;
    let its = pid(&idle).await;
    idle.batch_execute("BEGIN; UPDATE lk SET v = 2 WHERE id = 1").await.unwrap();
    assert_eq!(rows(&admin, &format!("SELECT pid = {its} FROM pg_stat_activity WHERE pid = {its} AND pg_cancel_backend(pid)")).await, ["t"]);
    assert_eq!(rows(&idle, "SELECT v FROM lk").await, ["2"]);

    // One that waits for that block's lock.
    for (call, told) in [("pg_cancel_backend", "57014"), ("pg_terminate_backend", "57P01")] {
        let waits = connect(&server.url()).await;
        let its = pid(&waits).await;
        let waiting = tokio::spawn(async move { code(&waits, "UPDATE lk SET v = 3 WHERE id = 1").await });
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_eq!(rows(&admin, &format!("SELECT {call}({its})")).await, ["t"]);
        let ended = tokio::time::timeout(Duration::from_secs(10), waiting).await.expect("ends soon").unwrap();
        assert_eq!(ended, told, "{call}");
    }

    // The block goes with its session.
    assert_eq!(rows(&admin, &format!("SELECT pg_terminate_backend({its}, 5000)")).await, ["t"]);
    assert_eq!(rows(&admin, "SELECT v FROM lk").await, ["1"]);
}
