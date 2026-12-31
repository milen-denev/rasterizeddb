//! The MySQL and SQL Server ports of a server many customers share (a
//! tenancy policy is installed): neither says, before a login or after it,
//! which other customers there are, what they run, or how busy they are.
//!
//! In a file of its own because a policy is installed once per process. The
//! clients are written out here: what is checked is what the server puts on
//! the wire, code and words.

#![recursion_limit = "256"]

#![cfg(all(unix, feature = "mysql_wire", feature = "mssql_wire"))]

use std::path::Path;
use std::time::Duration;

use rasterizeddb_core::auth::{AuthMethod, Role, build_scram_verifier, ensure_role_catalogue};
use rasterizeddb_core::core::database::catalog::DatabaseCatalog;
use rasterizeddb_core::core::policy_hooks::{ProcessSurface, SessionContext, TenancyPolicy, TenantLimits, install_tenancy};
use rasterizeddb_core::core::rql::privileges::{self, AclRow, SCHEMA_KEY};
use rasterizeddb_core::core::rql::{executor, lexer_s1::recognize_query_purpose};
use rasterizeddb_core::{mssql, mysql, pgwire::ConnectionLimits};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UnixStream;

/// The time a statement has in `later`, which the operator changes.
static LATER_MS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(60_000);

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
        TenantLimits {
            max_connections: (database == "small").then_some(1),
            statement_timeout_ms: match database {
                "timed" => Some(1_000),
                "later" => Some(LATER_MS.load(std::sync::atomic::Ordering::Relaxed)),
                _ => None,
            },
            ..TenantLimits::default()
        }
    }
}

type Answer = Result<Vec<Vec<Option<String>>>, (u16, String)>;

struct MySql {
    sock: UnixStream,
    id: u32,
}

impl MySql {
    async fn packet(sock: &mut UnixStream) -> (u8, Vec<u8>) {
        let mut head = [0u8; 4];
        sock.read_exact(&mut head).await.expect("a packet");
        let mut body = vec![0; u32::from_le_bytes([head[0], head[1], head[2], 0]) as usize];
        sock.read_exact(&mut body).await.expect("a whole packet");
        (head[3], body)
    }

    async fn send(sock: &mut UnixStream, seq: u8, body: &[u8]) {
        let mut out = (body.len() as u32).to_le_bytes()[..3].to_vec();
        out.push(seq);
        out.extend_from_slice(body);
        sock.write_all(&out).await.unwrap();
    }

    /// `ff code(2) '#' state(5) message`.
    fn error(body: &[u8]) -> (u16, String) {
        assert_eq!(body[0], 0xff, "an error packet: {body:?}");
        (u16::from_le_bytes([body[1], body[2]]), String::from_utf8_lossy(&body[9..]).into_owned())
    }

    async fn login(path: &Path, user: &str, password: &str, database: &str) -> Result<MySql, (u16, String)> {
        let mut sock = UnixStream::connect(path).await.unwrap();
        let (_, greeting) = Self::packet(&mut sock).await;
        let at = 1 + greeting[1..].iter().position(|b| *b == 0).unwrap() + 1;
        let id = u32::from_le_bytes(greeting[at..at + 4].try_into().unwrap());
        // PROTOCOL_41, CONNECT_WITH_DB, SECURE_CONNECTION, PLUGIN_AUTH.
        let mut p = (512u32 | 8 | 32768 | 1 << 19).to_le_bytes().to_vec();
        p.extend_from_slice(&(1u32 << 24).to_le_bytes());
        p.push(46);
        p.extend_from_slice(&[0; 23]);
        p.extend_from_slice(user.as_bytes());
        p.push(0);
        // No scramble the server could know: it asks for the password.
        p.push(32);
        p.extend_from_slice(&[7; 32]);
        p.extend_from_slice(database.as_bytes());
        p.push(0);
        p.extend_from_slice(b"caching_sha2_password\0");
        Self::send(&mut sock, 1, &p).await;
        let (seq, asked) = Self::packet(&mut sock).await;
        if asked[0] == 0xff {
            return Err(Self::error(&asked));
        }
        assert_eq!(asked, [0x01, 0x04], "full authentication");
        Self::send(&mut sock, seq + 1, &[password.as_bytes(), &[0u8][..]].concat()).await;
        let (_, answer) = Self::packet(&mut sock).await;
        if answer[0] == 0xff { Err(Self::error(&answer)) } else { Ok(MySql { sock, id }) }
    }

    async fn query(&mut self, sql: &str) -> Answer {
        Self::send(&mut self.sock, 0, &[&[0x03u8][..], sql.as_bytes()].concat()).await;
        let (_, first) = Self::packet(&mut self.sock).await;
        match first[0] {
            0xff => return Err(Self::error(&first)),
            0x00 => return Ok(Vec::new()),
            _ => {}
        }
        let end = |p: &[u8]| p[0] == 0xfe && p.len() < 9;
        while !end(&Self::packet(&mut self.sock).await.1) {}
        let mut rows = Vec::new();
        loop {
            let (_, p) = Self::packet(&mut self.sock).await;
            if end(&p) {
                return Ok(rows);
            }
            let (mut row, mut i) = (Vec::new(), 0);
            while i < p.len() {
                let (len, used) = match p[i] {
                    0xfb => {
                        row.push(None);
                        i += 1;
                        continue;
                    }
                    0xfc => (u16::from_le_bytes([p[i + 1], p[i + 2]]) as usize, 3),
                    n => (n as usize, 1),
                };
                i += used;
                row.push(Some(String::from_utf8_lossy(&p[i..i + len]).into_owned()));
                i += len;
            }
            rows.push(row);
        }
    }

    async fn refusal(&mut self, sql: &str) -> (u16, String) {
        self.query(sql).await.expect_err(sql)
    }

    /// One figure of SHOW STATUS.
    async fn status(&mut self, name: &str) -> u64 {
        let rows = self.query(&format!("SHOW STATUS LIKE '{name}'")).await.unwrap();
        rows[0][1].as_deref().unwrap().parse().unwrap()
    }
}

/// A SQL Server connection.
struct Tds {
    sock: UnixStream,
}

fn utf16(s: &str) -> Vec<u8> {
    s.encode_utf16().flat_map(u16::to_le_bytes).collect()
}

impl Tds {
    async fn message(&mut self) -> Vec<u8> {
        let mut out = Vec::new();
        loop {
            let mut head = [0u8; 8];
            self.sock.read_exact(&mut head).await.expect("a TDS packet");
            let mut body = vec![0; u16::from_be_bytes([head[2], head[3]]) as usize - 8];
            self.sock.read_exact(&mut body).await.unwrap();
            out.extend(body);
            if head[1] & 1 != 0 {
                return out;
            }
        }
    }

    fn packet(kind: u8, body: &[u8]) -> Vec<u8> {
        let mut out = vec![kind, 1];
        out.extend_from_slice(&(body.len() as u16 + 8).to_be_bytes());
        out.extend_from_slice(&[0, 0, 1, 0]);
        out.extend_from_slice(body);
        out
    }

    async fn send(&mut self, kind: u8, body: &[u8]) {
        self.sock.write_all(&Self::packet(kind, body)).await.unwrap();
    }

    /// A connection, and the server's answer to its login.
    async fn login(path: &Path, user: &str, password: &str, database: &str) -> (Tds, Vec<u8>) {
        let mut tds = Tds { sock: UnixStream::connect(path).await.unwrap() };
        // PRELOGIN with one option, ENCRYPTION: not supported.
        tds.send(0x12, &[1, 0, 6, 0, 1, 0xff, 2]).await;
        tds.message().await;
        // LOGIN7: 94 bytes of fixed header, then the texts it points at.
        let mut p = vec![0u8; 94];
        p[4..8].copy_from_slice(&0x7400_0004u32.to_le_bytes());
        let password: Vec<u8> = utf16(password).iter().map(|b| b.rotate_left(4) ^ 0xa5).collect();
        for (at, text) in [(36, utf16("h")), (40, utf16(user)), (44, password), (48, utf16("t")), (52, utf16("s")), (68, utf16(database))] {
            let offset = p.len() as u16;
            p[at..at + 2].copy_from_slice(&offset.to_le_bytes());
            p[at + 2..at + 4].copy_from_slice(&(text.len() as u16 / 2).to_le_bytes());
            p.extend(text);
        }
        let len = p.len() as u32;
        p[..4].copy_from_slice(&len.to_le_bytes());
        tds.send(0x10, &p).await;
        let answer = tds.message().await;
        (tds, answer)
    }

    fn batch(sql: &str) -> Vec<u8> {
        // ALL_HEADERS with the one a batch must have, the transaction's.
        let mut p = 22u32.to_le_bytes().to_vec();
        p.extend_from_slice(&18u32.to_le_bytes());
        p.extend_from_slice(&2u16.to_le_bytes());
        p.extend_from_slice(&[0; 8]);
        p.extend_from_slice(&1u32.to_le_bytes());
        p.extend(utf16(sql));
        Self::packet(0x01, &p)
    }

    async fn send_batch(&mut self, sql: &str) {
        self.sock.write_all(&Self::batch(sql)).await.unwrap();
    }

    /// Reads up to the acknowledgement of an attention: the last DONE has its
    /// bit.
    async fn acknowledged(&mut self, sql: &str) {
        loop {
            let answer = tokio::time::timeout(Duration::from_secs(20), self.message()).await.expect(sql);
            assert!(!has_error(&answer, 3980), "{sql}: answered by the acknowledgement alone");
            let done = answer.len().checked_sub(13).map(|at| &answer[at..]);
            if done.is_some_and(|d| d[0] == 0xfd && d[1] & 0x20 != 0) {
                return;
            }
        }
    }
}

/// Whether a TDS answer has error `number`.
fn has_error(answer: &[u8], number: i32) -> bool {
    answer.windows(7).any(|w| w[0] == 0xaa && w[3..] == number.to_le_bytes())
}

/// The error a SQL Server login is refused with; `None` when it is let in.
async fn tds_refusal(path: &Path, user: &str, password: &str, database: &str) -> Option<(i32, String)> {
    let (_, answer) = Tds::login(path, user, password, database).await;
    // ERROR: token, length(2), number(4), state, class, characters(2), text.
    (answer[0] == 0xaa).then(|| {
        let chars = u16::from_le_bytes([answer[9], answer[10]]) as usize;
        let text: Vec<u16> = answer[11..11 + chars * 2].chunks(2).map(|c| u16::from_le_bytes([c[0], c[1]])).collect();
        (i32::from_le_bytes(answer[3..7].try_into().unwrap()), String::from_utf16_lossy(&text))
    })
}

async fn scenario(dir: &Path) {
    let catalog = DatabaseCatalog::open(None, "postgres").await.expect("a catalogue");
    let default = catalog.get("postgres").unwrap();
    ensure_role_catalogue(&default, "root", Some("rootpw"), AuthMethod::ScramSha256).await.unwrap();
    // `clerk` is a role of acme and of small; `open` has no password.
    for (database, roles) in [("acme", &["clerk", "open"][..]), ("globex", &["boss"][..]), ("small", &["clerk"][..]), ("timed", &["clerk"][..]), ("later", &["clerk"][..])] {
        let database = catalog.create(database).await.unwrap();
        for name in roles {
            let role = Role {
                name: name.to_string(),
                verifier: (*name != "open").then(|| build_scram_verifier("pw")),
                can_login: true,
                is_superuser: false,
            };
            let answer = executor::execute(recognize_query_purpose(&role.insert_statement()).unwrap(), database.clone()).await;
            assert_ne!(answer.first(), Some(&3), "{name}: {}", String::from_utf8_lossy(&answer));
        }
    }
    let (my, ms) = (dir.join("my.sock"), dir.join("ms.sock"));
    let listener = mysql::bind(mysql::MyConfig {
        tcp: None,
        socket: Some(mysql::MySocket { path: my.clone(), mode: 0o600, group: None, auth: None }),
        auth: mysql::MyAuth::Password,
        tls: mysql::MyTls::Disable,
        cert_path: None,
        key_path: None,
        bootstrap_user: "root".into(),
        bootstrap_password: Some("rootpw".into()),
        limits: ConnectionLimits::default(),
    })
    .await
    .unwrap();
    let _my = mysql::serve(listener, catalog.clone()).await.unwrap();
    let listener = mssql::bind(mssql::MsConfig {
        tcp: None,
        socket: Some(mssql::MsSocket { path: ms.clone(), mode: 0o600, group: None, auth: None }),
        auth: mssql::MsAuth::Password,
        tls: mssql::MsTls::Disable,
        cert_path: None,
        key_path: None,
        bootstrap_user: "root".into(),
        bootstrap_password: Some("rootpw".into()),
        limits: ConnectionLimits::default(),
        case_insensitive: false,
        unique_index_error: 2601,
        guid_order: false,
    })
    .await
    .unwrap();
    let _ms = mssql::serve(listener, catalog.clone()).await.unwrap();

    // Before login: a wrong password, no such role, no such database, and
    // the default database's own superuser in a database that is not there.
    let wrong = MySql::login(&my, "clerk", "no", "acme").await.err().expect("a wrong password");
    assert_eq!(wrong.0, 1045, "{wrong:?}");
    assert_eq!(MySql::login(&my, "clerk", "pw", "globex").await.err(), Some(wrong.clone()), "no such role");
    assert_eq!(MySql::login(&my, "clerk", "pw", "nosuch").await.err(), Some(wrong), "no such database");
    assert_eq!(MySql::login(&my, "root", "rootpw", "nosuch").await.err().map(|e| e.0), Some(1045));
    assert_eq!(MySql::login(&my, "open", "", "acme").await.err().map(|e| e.0), Some(1045), "no password is not an empty one");
    let wrong = tds_refusal(&ms, "clerk", "no", "acme").await.expect("a wrong password");
    assert_eq!(wrong.0, 18456, "{wrong:?}");
    assert_eq!(tds_refusal(&ms, "clerk", "pw", "globex").await.as_ref(), Some(&wrong), "no such role");
    assert_eq!(tds_refusal(&ms, "clerk", "pw", "nosuch").await.as_ref(), Some(&wrong), "no such database");
    assert_eq!(tds_refusal(&ms, "root", "rootpw", "nosuch").await.map(|e| e.0), Some(18456));
    assert_eq!(tds_refusal(&ms, "open", "", "acme").await.map(|e| e.0), Some(18456), "no password is not an empty one");
    assert_eq!(tds_refusal(&ms, "clerk", "pw", "acme").await, None, "the right one is let in");

    // After it: another customer's database is no database.
    let mut boss = MySql::login(&my, "boss", "pw", "globex").await.ok().expect("globex's own login");
    let mut clerk = MySql::login(&my, "clerk", "pw", "acme").await.ok().expect("acme's own login");
    let first = |rows: Vec<Vec<Option<String>>>| rows.into_iter().map(|r| r[0].clone().unwrap()).collect::<Vec<_>>();
    let own = ["acme", "information_schema"];
    assert_eq!(first(clerk.query("SHOW DATABASES").await.unwrap()), own);
    let schemata = "SELECT schema_name FROM information_schema.schemata ORDER BY schema_name";
    assert_eq!(first(clerk.query(schemata).await.unwrap()), own);
    assert!(clerk.query("SHOW CREATE DATABASE acme").await.is_ok());
    assert!(clerk.query("SHOW TABLE STATUS FROM acme").await.is_ok());
    for sql in [
        "USE {}",
        "SHOW CREATE DATABASE {}",
        "SHOW TABLES FROM {}",
        "SHOW TABLE STATUS FROM {}",
        "SHOW COLUMNS FROM t FROM {}",
        "SHOW INDEX FROM t FROM {}",
    ] {
        for database in ["globex", "postgres", "nosuch"] {
            let got = clerk.refusal(&sql.replace("{}", database)).await;
            assert_eq!(got, (1049, format!("Unknown database '{database}'")), "{sql}");
        }
    }

    // Its connections are none of this one's business either.
    // (Its own user's sessions over the other ports are its own: those from
    // before are closing.)
    let closed = std::time::Instant::now();
    while first(clerk.query("SHOW FULL PROCESSLIST").await.unwrap()) != [clerk.id.to_string()] {
        assert!(closed.elapsed() < Duration::from_secs(10), "more than its own connection is shown");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let processes = "SELECT id FROM information_schema.processlist";
    assert_eq!(first(clerk.query(processes).await.unwrap()), [clerk.id.to_string()]);
    let got = clerk.refusal(&format!("KILL {}", boss.id)).await;
    assert_eq!(got, (1094, format!("Unknown thread id: {}", boss.id)));
    assert_eq!(clerk.status("Threads_connected").await, 1);
    let before = clerk.status("Questions").await;
    for _ in 0..50 {
        boss.query("SELECT 1").await.unwrap();
    }
    assert_eq!(clerk.status("Questions").await, before + 1, "its own statement alone");

    // The operator sees them all.
    let mut root = MySql::login(&my, "root", "rootpw", "postgres").await.ok().expect("the operator");
    for sql in ["SHOW PROCESSLIST", processes] {
        let all = first(root.query(sql).await.unwrap());
        for id in [clerk.id, boss.id, root.id] {
            assert!(all.contains(&id.to_string()), "{sql}: {id} in {all:?}");
        }
    }
    let all = first(root.query(schemata).await.unwrap());
    for name in ["acme", "globex", "small", "postgres"] {
        assert!(all.iter().any(|n| n == name), "{name} in {all:?}");
    }
    assert!(root.query("SHOW DATABASES").await.unwrap().len() >= 4);
    assert!(root.status("Threads_connected").await >= 3);

    // The front end's own reading of a long statement ends with the time a
    // statement has: an error, and the session goes on.
    clerk.query("SET max_execution_time = 20").await.unwrap();
    let items: Vec<String> = (0..4_000).map(|n| format!("a x{n}")).collect();
    let long = format!("SELECT {} FROM t ORDER BY b{}", items.join(","), ",b".repeat(12_000));
    assert_eq!(clerk.refusal(&long).await.0, 1317);
    clerk.query("SET max_execution_time = 0").await.unwrap();
    assert_eq!(clerk.query("SELECT 1").await.unwrap(), [[Some("1".to_string())]]);

    // The port it came to, not where the server behind it listens.
    assert_eq!(clerk.query("SELECT @@port").await.unwrap(), [[Some("3306".to_string())]]);
    assert_eq!(clerk.query("SELECT @@global.port").await.unwrap(), [[Some("3306".to_string())]]);
    assert_eq!(clerk.query("SHOW VARIABLES LIKE 'port'").await.unwrap()[0][1].as_deref(), Some("3306"));
    assert_eq!(root.query("SELECT @@port").await.unwrap(), [[Some("0".to_string())]], "the operator's: no TCP here");

    // A customer's time for a statement covers a T-SQL batch as a whole.
    let wait = Duration::from_secs(20);
    let (mut timed, _) = Tds::login(&ms, "clerk", "pw", "timed").await;
    for sql in [
        "WHILE 1 = 1 BEGIN CONTINUE END",
        "WAITFOR DELAY '00:00:00.7'; WAITFOR DELAY '00:00:00.7'; WAITFOR DELAY '00:00:00.7'",
    ] {
        timed.send_batch(sql).await;
        let answer = tokio::time::timeout(wait, timed.message()).await.expect(sql);
        assert!(has_error(&answer, 3980), "{sql}: {answer:?}");
    }

    // A time that is changed holds for the sessions already open.
    let mut later = MySql::login(&my, "clerk", "pw", "later").await.ok().expect("a login");
    let (mut later_tds, _) = Tds::login(&ms, "clerk", "pw", "later").await;
    assert!(later.query("SELECT pg_sleep(0.5)").await.is_ok());
    LATER_MS.store(200, std::sync::atomic::Ordering::Relaxed);
    let began = std::time::Instant::now();
    assert_eq!(later.refusal("SELECT pg_sleep(10)").await.0, 1317);
    later_tds.send_batch("WHILE 1 = 1 BEGIN CONTINUE END").await;
    let answer = tokio::time::timeout(wait, later_tds.message()).await.expect("the changed time");
    assert!(has_error(&answer, 3980), "{answer:?}");
    assert!(began.elapsed() < Duration::from_secs(8), "{:?}", began.elapsed());

    // An attention ends a batch that has no other end, and is acknowledged.
    let (mut tds, _) = Tds::login(&ms, "clerk", "pw", "acme").await;
    for sql in ["WHILE 1 = 1 BEGIN CONTINUE END", "WAITFOR DELAY '00:10:00'", "SELECT pg_sleep(600)"] {
        tds.send_batch(sql).await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        tds.send(0x06, &[]).await;
        tds.acknowledged(sql).await;
        tds.send_batch("DECLARE @i int = 1; SET @i = 2").await;
        let answer = tokio::time::timeout(wait, tds.message()).await.expect("the next batch");
        assert!(!has_error(&answer, 3980), "after {sql}: {answer:?}");
    }
    // One that arrives with the batch, before anything of it runs, does too.
    let sql = "WHILE 1 = 1 BEGIN CONTINUE END";
    let mut both = Tds::batch(sql);
    both.extend(Tds::packet(0x06, &[]));
    tds.sock.write_all(&both).await.unwrap();
    tds.acknowledged(sql).await;

    // A superuser of a customer's database makes no other there.
    let acme = catalog.get("acme").unwrap();
    let role = Role { name: "chief".into(), verifier: Some(build_scram_verifier("pw")), can_login: true, is_superuser: true };
    let answer = executor::execute(recognize_query_purpose(&role.insert_statement()).unwrap(), acme).await;
    assert_ne!(answer.first(), Some(&3), "chief: {}", String::from_utf8_lossy(&answer));
    let mut chief = MySql::login(&my, "chief", "pw", "acme").await.ok().expect("acme's superuser");
    let got = chief.refusal("GRANT chief TO 'clerk'").await;
    assert_eq!(got.0, 1142, "{got:?}");
    assert!(chief.query("GRANT open TO 'clerk'").await.is_ok());

    // The operator's rights are no customer's procedure's, called by itself,
    // in a procedure of the operator's or in a T-SQL batch; its own runs.
    let acme = catalog.get("acme").unwrap();
    let may_create = AclRow {
        relation: SCHEMA_KEY.to_string(),
        grantee: "clerk".to_string(),
        privilege: "CREATE".to_string(),
        grantor: "root".to_string(),
        grantable: false,
    };
    privileges::put(&acme, &may_create, None).await.unwrap();
    let mut there = MySql::login(&my, "root", "rootpw", "acme").await.ok().expect("the operator in acme");
    there.query("CREATE TABLE priv (id INT PRIMARY KEY, v VARCHAR(10))").await.unwrap();
    clerk.query("CREATE PROCEDURE theirs(IN n INT) INSERT INTO priv VALUES (n, 'theirs')").await.unwrap();
    there.query("CREATE PROCEDURE ours(IN n INT) INSERT INTO priv VALUES (n, 'ours')").await.unwrap();
    there.query("CREATE PROCEDURE around(IN n INT) CALL theirs(n)").await.unwrap();
    assert_eq!(clerk.refusal("CALL theirs(1)").await.0, 1142);
    there.query("BEGIN").await.unwrap();
    there.query("CALL ours(2)").await.unwrap();
    for sql in ["CALL theirs(3)", "CALL around(4)"] {
        let got = there.refusal(sql).await;
        assert_eq!(got.0, 1142, "{sql}: {got:?}");
    }
    there.query("COMMIT").await.unwrap();
    let (mut ours, _) = Tds::login(&ms, "root", "rootpw", "acme").await;
    let (mut theirs, _) = Tds::login(&ms, "clerk", "pw", "acme").await;
    for (operator, sql, refused) in [
        (false, "CREATE PROCEDURE ms_theirs @n int AS INSERT INTO priv VALUES (@n, 'theirs')", false),
        (true, "CREATE PROCEDURE ms_ours @n int AS INSERT INTO priv VALUES (@n, 'ours')", false),
        (false, "EXEC ms_theirs 5", true),
        (true, "EXEC ms_theirs 6", true),
        (true, "EXEC ms_ours 7", false),
    ] {
        let tds = if operator { &mut ours } else { &mut theirs };
        tds.send_batch(sql).await;
        let answer = tokio::time::timeout(wait, tds.message()).await.expect(sql);
        assert_eq!(has_error(&answer, 229), refused, "{sql}: {answer:?}");
    }
    let kept = there.query("SELECT id FROM priv ORDER BY id").await.unwrap();
    assert_eq!(kept, [[Some("2".to_string())], [Some("7".to_string())]]);
    // One made before owners were recorded is nobody's to answer for.
    privileges::delete_where(&acme, "relation = '@routine:mysql:ours'", None).await.unwrap();
    assert_eq!(there.refusal("CALL ours(8)").await.0, 1142);

    // A temporary table hides the stored one of its name from every write,
    // however the write spells it, and is written where there is none.
    let row = |id: &str, v: &str| vec![Some(id.to_string()), Some(v.to_string())];
    for stored in [true, false] {
        if stored {
            root.query("CREATE TABLE shelf (id INT PRIMARY KEY, v VARCHAR(20))").await.unwrap();
            root.query("INSERT INTO shelf VALUES (1, 'kept')").await.unwrap();
        }
        root.query("CREATE TEMPORARY TABLE shelf (id INT PRIMARY KEY, v VARCHAR(20))").await.unwrap();
        for (sql, v) in [
            ("INSERT INTO shelf (id, v) VALUES (1, 'a')", "a"),
            ("REPLACE INTO `shelf`(`id`, `v`) VALUES (1, 'b')", "b"),
            ("INSERT INTO shelf (id, v) VALUES (1, 'c') ON DUPLICATE KEY UPDATE v = 'c'", "c"),
            ("REPLACE shelf SET id = 1, v = 'd'", "d"),
            ("UPDATE postgres.shelf SET v = 'e'", "e"),
        ] {
            root.query(sql).await.unwrap_or_else(|e| panic!("{sql}: {e:?}"));
            assert_eq!(root.query("SELECT id, v FROM shelf").await.unwrap(), [row("1", v)], "{sql}");
        }
        root.query("TRUNCATE shelf").await.unwrap();
        assert!(root.query("SELECT id, v FROM shelf").await.unwrap().is_empty());
        root.query("DROP TEMPORARY TABLE shelf").await.unwrap();
        if stored {
            assert_eq!(root.query("SELECT id, v FROM shelf").await.unwrap(), [row("1", "kept")]);
            root.query("DROP TABLE shelf").await.unwrap();
        } else {
            assert!(root.query("SELECT id, v FROM shelf").await.is_err());
        }
    }

    // A customer's connection limit holds on these ports.
    let held = MySql::login(&my, "clerk", "pw", "small").await.ok().expect("the one it may have");
    assert_eq!(MySql::login(&my, "clerk", "pw", "small").await.err().map(|e| e.0), Some(1040));
    assert_eq!(tds_refusal(&ms, "clerk", "pw", "small").await.map(|e| e.0), Some(17809));
    drop(held);

    // A customer that is dropped has no session left on either port, one
    // that is idle or one at work, before its files go; another's goes on.
    tds.send_batch(sql).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    let began = std::time::Instant::now();
    catalog.drop_database_force("acme", "postgres").await.expect("its sessions are ended first");
    assert!(began.elapsed() < Duration::from_secs(4), "{:?}", began.elapsed());
    for sock in [&mut clerk.sock, &mut tds.sock] {
        let mut rest = Vec::new();
        // (Closed by the server; what it says before is its own.)
        tokio::time::timeout(wait, sock.read_to_end(&mut rest)).await.expect("the connection is closed").ok();
    }
    assert!(boss.query("SELECT 1").await.is_ok(), "another customer's session");
    assert!(MySql::login(&my, "clerk", "pw", "acme").await.is_err(), "it is gone");
}

#[test]
fn a_customer_learns_nothing_of_the_others_over_mysql_or_tds() {
    let _ = rasterizeddb_core::MAX_PERMITS_THREADS.set(4);
    let _ = rasterizeddb_core::BATCH_SIZE.set(1024);
    install_tenancy(Box::new(Strict)).expect("the only policy of this process");
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_path_buf();
    std::thread::Builder::new()
        .stack_size(32 * 1024 * 1024)
        .spawn(move || {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(4)
                .thread_stack_size(32 * 1024 * 1024)
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async {
                tokio::time::timeout(Duration::from_secs(120), scenario(&path)).await.expect("the test wedged")
            });
            runtime.shutdown_timeout(Duration::from_secs(2));
        })
        .unwrap()
        .join()
        .unwrap();
}
