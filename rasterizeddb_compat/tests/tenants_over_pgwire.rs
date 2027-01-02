//! The PostgreSQL port of a server many customers share (a tenancy policy is
//! installed): what one customer may hold there, what it is told of the
//! others, and what the operator is exempt from.
//!
//! In a file of its own because a policy is installed once per process. The
//! MySQL and SQL Server ports are in `rasterizeddb_core/tests/tenant_front_ends.rs`,
//! the storage limit's own rules in `rasterizeddb_enterprise/tests/tenant_quota.rs`.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use rasterizeddb_compat::TestServer;
use rasterizeddb_core::auth::AuthMethod;
use rasterizeddb_core::core::policy_hooks::{ProcessSurface, SessionContext, TenancyPolicy, TenantLimits, install_tenancy};
use rasterizeddb_core::pgwire::TlsMode;
use tokio_postgres::{AsyncMessage, NoTls, SimpleQueryMessage};

/// What the database `full` may hold; 0 is no limit.
static FULL: AtomicU64 = AtomicU64::new(0);

/// How long a statement of the database `timed` may run; 0 is no limit.
static TIMED: AtomicU64 = AtomicU64::new(0);

/// As the strict policy of the licensed crate rules on these points.
struct Strict;

impl TenancyPolicy for Strict {
    fn is_process_admin(&self, ctx: &SessionContext<'_>) -> bool {
        ctx.superuser && ctx.database == "postgres"
    }
    fn may_see_database(&self, ctx: &SessionContext<'_>, name: &str) -> bool {
        name == ctx.database || self.is_process_admin(ctx)
    }
    fn may_use(&self, ctx: &SessionContext<'_>, _surface: ProcessSurface) -> Result<(), String> {
        if self.is_process_admin(ctx) { Ok(()) } else { Err("42501: the operator's".to_string()) }
    }
    fn limits(&self, database: &str) -> TenantLimits {
        let max = FULL.load(Ordering::SeqCst);
        let timed = TIMED.load(Ordering::SeqCst);
        TenantLimits {
            max_bytes: (database == "full" && max > 0).then_some(max),
            statement_timeout_ms: (database == "timed" && timed > 0).then_some(timed),
            ..TenantLimits::default()
        }
    }
}

struct Client {
    sql: tokio_postgres::Client,
    notices: Arc<Mutex<Vec<String>>>,
}

impl Client {
    async fn connect(server: &TestServer, database: &str, user: &str, password: &str) -> Client {
        let url = server.url_for(database, user, Some(password));
        let (sql, mut connection) = tokio_postgres::connect(&url, NoTls).await.unwrap_or_else(|e| panic!("{user}@{database}: {e:?}"));
        let notices: Arc<Mutex<Vec<String>>> = Arc::default();
        let sink = notices.clone();
        tokio::spawn(async move {
            while let Some(Ok(message)) = std::future::poll_fn(|cx| connection.poll_message(cx)).await {
                if let AsyncMessage::Notice(n) = message {
                    sink.lock().unwrap().push(format!("{} {}: {}", n.severity(), n.code().code(), n.message()));
                }
            }
        });
        Client { sql, notices }
    }

    async fn run(&self, sql: &str) {
        self.sql.batch_execute(sql).await.unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    }

    async fn rows(&self, sql: &str) -> Vec<String> {
        let said = self.sql.simple_query(sql).await.unwrap_or_else(|e| panic!("{sql}: {e:?}"));
        said.into_iter()
            .filter_map(|m| match m {
                SimpleQueryMessage::Row(r) => {
                    Some((0..r.len()).map(|i| r.get(i).unwrap_or("NULL").to_string()).collect::<Vec<_>>().join("|"))
                }
                _ => None,
            })
            .collect()
    }

    /// The SQLSTATE and the message `sql` is refused with.
    async fn refusal(&self, sql: &str) -> (String, String) {
        let e = self.sql.simple_query(sql).await.expect_err(sql);
        let e = e.as_db_error().unwrap_or_else(|| panic!("{sql}: {e:?}"));
        (e.code().code().to_string(), e.message().to_string())
    }

    /// The notices since the last call.
    fn told(&self) -> Vec<String> {
        std::mem::take(&mut *self.notices.lock().unwrap())
    }
}

/// A server under the policy with `databases`, each with a role `clerk`, and
/// the operator in its own database.
async fn start(databases: &[&str]) -> (TestServer, Client) {
    static INSTALLED: OnceLock<()> = OnceLock::new();
    INSTALLED.get_or_init(|| install_tenancy(Box::new(Strict)).expect("the only policy of this process"));
    let server = TestServer::start_with(TlsMode::Disable, AuthMethod::ScramSha256, Some("boot")).await.expect("server");
    let operator = Client::connect(&server, "postgres", "rasterized", "boot").await;
    for database in databases {
        operator.run(&format!("CREATE DATABASE {database}")).await;
        let inside = Client::connect(&server, database, "rasterized", "boot").await;
        inside.run("CREATE USER clerk PASSWORD 'pw'").await;
    }
    (server, operator)
}

/// A cursor of `rows` rows of 70,000 bytes, each more than a block.
fn wide(name: &str, rows: usize) -> String {
    format!("DECLARE {name} CURSOR WITH HOLD FOR SELECT repeat('x', 70000) AS v FROM generate_series(1, {rows})")
}

/// Catches a customer that takes the server's descriptors with cursors, and
/// a limit that holds the operator or another customer too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_customers_cursors_are_limited() {
    let (server, _) = start(&["acme", "globex"]).await;
    let mut sessions = Vec::new();
    // 256 files: a session's first nine cursors fill the memory it has for
    // them, so each of these has a file.
    for count in [100, 100, 56] {
        let clerk = Client::connect(&server, "acme", "clerk", "pw").await;
        for i in 0..count {
            clerk.run(&wide(&format!("c{i}"), if i < 9 { 20 } else { 1 })).await;
        }
        sessions.push(clerk);
    }
    let (first, last) = (&sessions[0], &sessions[2]);

    let (code, message) = first.refusal("DECLARE more CURSOR WITH HOLD FOR SELECT 1").await;
    assert_eq!(code, "53400", "{message}");
    assert!(message.contains("100 cursors open"), "{message}");

    let (code, message) = last.refusal(&wide("more", 1)).await;
    assert_eq!(code, "53400", "{message}");
    assert!(message.contains("256 temporary files"), "{message}");
    // One that needs no file is taken, and those there are still read.
    last.run("DECLARE small CURSOR WITH HOLD FOR SELECT 1").await;
    assert_eq!(last.rows("FETCH small").await, ["1"]);
    assert_eq!(last.rows("FETCH LAST FROM c0").await[0].len(), 70_000);

    // Another customer has its own, and the operator has no such limit.
    Client::connect(&server, "globex", "clerk", "pw").await.run(&wide("c", 20)).await;
    let operator = Client::connect(&server, "acme", "rasterized", "boot").await;
    operator.run(&wide("big", 20)).await;
    for i in 0..101 {
        operator.run(&format!("DECLARE c{i} CURSOR WITH HOLD FOR SELECT 1")).await;
    }

    // A closed one gives both places back.
    first.run("CLOSE c0").await;
    last.run(&wide("more", 1)).await;
    first.run("DECLARE more CURSOR WITH HOLD FOR SELECT 1").await;
}

/// Catches an answer that tells a session of another customer from one that
/// is not there, and a signal that reaches it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn another_customers_session_is_not_there_to_signal() {
    let (server, operator) = start(&["acme", "globex"]).await;
    let clerk = Client::connect(&server, "acme", "clerk", "pw").await;
    let other = Client::connect(&server, "globex", "clerk", "pw").await;
    let there: i64 = other.rows("SELECT pg_backend_pid()").await[0].parse().expect("a pid");
    for pid in [999_999, there] {
        clerk.told();
        for call in ["pg_cancel_backend", "pg_terminate_backend"] {
            assert_eq!(clerk.rows(&format!("SELECT {call}({pid})")).await, ["f"], "{call} {pid}");
            assert_eq!(clerk.told(), [format!("WARNING 01000: PID {pid} is not a PostgreSQL backend process")], "{call}");
        }
    }
    assert_eq!(other.rows("SELECT 1").await, ["1"], "it goes on");

    assert_eq!(operator.rows(&format!("SELECT pg_terminate_backend({there})")).await, ["t"], "the operator ends it");
    let gone = tokio::time::timeout(Duration::from_secs(10), async {
        while !other.sql.is_closed() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    });
    gone.await.expect("the connection is closed");
}

/// A limit holds from when it is set, for a session that was open and for a
/// statement that runs, and is gone when it is taken away. The operator has
/// none.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_changed_statement_limit_reaches_open_and_busy_sessions() {
    let (server, _) = start(&["timed"]).await;
    let idle = Client::connect(&server, "timed", "clerk", "pw").await;
    let busy = Client::connect(&server, "timed", "clerk", "pw").await;
    let operator = Client::connect(&server, "timed", "rasterized", "boot").await;
    busy.run("SET statement_timeout = '1h'").await;
    // As the server's own start does.
    tokio::spawn(rasterizeddb_core::core::tenant_limits::hold_running());

    let limit = async {
        tokio::time::sleep(Duration::from_millis(500)).await;
        TIMED.store(300, Ordering::SeqCst);
    };
    let long = async { tokio::join!(busy.refusal("SELECT pg_sleep(60)"), operator.rows("SELECT pg_sleep(4)"), limit) };
    let ((code, message), slept, ()) = tokio::time::timeout(Duration::from_secs(20), long).await.expect("the limit ends it");
    assert_eq!(code, "57014", "{message}");
    assert_eq!(slept.len(), 1, "the operator's goes on");

    assert_eq!(tokio::time::timeout(Duration::from_secs(20), idle.refusal("SELECT pg_sleep(60)")).await.expect("held to it").0, "57014");
    assert_eq!(idle.rows("SHOW statement_timeout").await, ["300ms"]);
    TIMED.store(0, Ordering::SeqCst);
    assert_eq!(idle.rows("SELECT pg_sleep(1)").await.len(), 1, "no limit now");
    assert_eq!(busy.rows("SHOW statement_timeout").await, ["1h"], "its own is what it was");
}

/// The marks are of the whole server's backups.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_backup_marks_are_the_operators_to_see() {
    let (server, operator) = start(&["acme"]).await;
    let clerk = Client::connect(&server, "acme", "clerk", "pw").await;
    let inside = Client::connect(&server, "acme", "rasterized", "boot").await;
    for sql in ["SHOW CLUSTER MARKS", "show cluster marks;", "/* a */ SHOW/**/CLUSTER/**/MARKS", "SHOW CLUSTER PREPARED"] {
        assert_eq!(clerk.refusal(sql).await.0, "42501", "{sql}");
        assert_eq!(inside.refusal(sql).await.0, "42501", "{sql}: a superuser of the customer's database");
    }
    // This server keeps no backups, which is what the operator is told.
    let (code, message) = operator.refusal("SHOW CLUSTER MARKS").await;
    assert_ne!(code, "42501", "{message}");
}

/// Catches a full database that refuses the operator, or the customer what
/// is no data of its own: a grant, a comment, its password.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_full_database_still_takes_the_operators_writes_and_the_catalogues() {
    let (server, _) = start(&["full"]).await;
    let operator = Client::connect(&server, "full", "rasterized", "boot").await;
    for sql in [
        "CREATE USER other PASSWORD 'pw'",
        "CREATE TABLE t (id INT PRIMARY KEY, v TEXT)",
        "INSERT INTO t VALUES (1, 'a')",
        "GRANT ALL ON t TO clerk",
        "GRANT CREATE ON SCHEMA public TO clerk",
    ] {
        operator.run(sql).await;
    }
    let clerk = Client::connect(&server, "full", "clerk", "pw").await;
    clerk.run("CREATE TABLE mine (id INT PRIMARY KEY, v TEXT)").await;
    clerk.run("INSERT INTO mine VALUES (1, 'a')").await;

    // SHOW DATABASE QUOTA measures the session's own database.
    let state = |rows: Vec<String>| rows[0].split('|').nth(3).unwrap_or_default().to_string();
    FULL.store(1, Ordering::SeqCst);
    assert_eq!(state(clerk.rows("SHOW DATABASE QUOTA").await), "full");
    for sql in [
        "INSERT INTO mine VALUES (2, 'b')",
        "INSERT INTO t VALUES (2, 'b')",
        "UPDATE mine SET v = 'b'",
        "CREATE TABLE more (id INT PRIMARY KEY)",
        // Their rows are read before the table is written.
        "INSERT INTO mine SELECT g, repeat(md5(g::text), 40) FROM generate_series(10, 20) g",
        "INSERT INTO mine SELECT q.a, 'b' FROM (VALUES (10), (11)) q(a)",
        "WITH w AS (SELECT id + 10 AS id FROM mine) INSERT INTO mine SELECT id, 'b' FROM w",
        "INSERT INTO mine SELECT d.id + 10, 'b' FROM (SELECT id FROM mine WHERE id > 0) d",
        // Written by a statement the server runs for the client's.
        "CREATE TEMP TABLE held (id INT)",
        "CREATE MATERIALIZED VIEW kept AS SELECT id FROM mine",
        "CREATE TABLE more AS SELECT id FROM mine",
        "SELECT id INTO more FROM mine",
        "DO $$ BEGIN INSERT INTO mine VALUES (2, 'b'); END $$",
        "CREATE INDEX mine_v ON mine (v)",
        "ALTER TABLE mine ADD COLUMN w INT",
    ] {
        let (code, message) = clerk.refusal(sql).await;
        assert_eq!(code, "53100", "{sql}: {message}");
        assert!(!message.contains("53100"), "{sql}: the code is in its own field: {message}");
    }
    for sql in ["GRANT SELECT ON mine TO other", "COMMENT ON TABLE mine IS 'a note'", "ALTER USER clerk PASSWORD 'pw2'"] {
        clerk.run(sql).await;
    }
    assert_eq!(clerk.rows("SELECT obj_description('mine'::regclass, 'pg_class')").await, ["a note"]);
    let other = Client::connect(&server, "full", "other", "pw").await;
    assert_eq!(other.rows("SELECT id FROM mine").await, ["1"], "the grant holds");
    Client::connect(&server, "full", "clerk", "pw2").await;

    operator.run("INSERT INTO t VALUES (2, 'b')").await;
    operator.run("UPDATE t SET v = 'c' WHERE id = 1").await;
    operator.run("CREATE TABLE the_operators (id INT PRIMARY KEY)").await;
    assert_eq!(operator.rows("SELECT v FROM t ORDER BY id").await, ["c", "b"]);
    // Its writes took nothing from the refusal.
    assert_eq!(clerk.refusal("INSERT INTO mine VALUES (2, 'b')").await.0, "53100");

    // A raised limit holds at once.
    FULL.store(1 << 40, Ordering::SeqCst);
    clerk.run("INSERT INTO mine VALUES (2, 'b')").await;
}
