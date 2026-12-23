//! What a planned restart keeps (`core::warm_file`, `sequence_catalog::
//! record_exact`): the key/value store with `--kv-warm-restart`, the
//! statement statistics, and a sequence's exact value; and that a crash
//! keeps none of the first two and repeats no value of the third.
//!
//! Real processes, stopped with SIGTERM and with SIGKILL.

#![cfg(all(unix, feature = "kv_cache", feature = "query_stats"))]

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

type Rows = Vec<Vec<String>>;

/// A client of the simple query protocol, on a server that trusts it.
struct Pg(TcpStream);

impl Pg {
    fn connect(port: u16, database: &str) -> std::io::Result<Pg> {
        let s = TcpStream::connect(("127.0.0.1", port))?;
        s.set_read_timeout(Some(Duration::from_secs(60)))?;
        let mut c = Pg(s);
        let mut m = 196608i32.to_be_bytes().to_vec();
        m.extend_from_slice(format!("user\0postgres\0database\0{database}\0\0").as_bytes());
        let mut out = (m.len() as i32 + 4).to_be_bytes().to_vec();
        out.extend(m);
        c.0.write_all(&out)?;
        c.until_ready()?.map_err(std::io::Error::other)?;
        Ok(c)
    }

    /// The rows, or the statement's error; `Err` when the connection ended.
    fn until_ready(&mut self) -> std::io::Result<Result<Rows, String>> {
        let mut answer = Ok(Vec::new());
        loop {
            let mut head = [0u8; 5];
            self.0.read_exact(&mut head)?;
            let mut body = vec![0u8; i32::from_be_bytes(head[1..].try_into().unwrap()) as usize - 4];
            self.0.read_exact(&mut body)?;
            match head[0] {
                b'Z' => return Ok(answer),
                b'E' => answer = Err(String::from_utf8_lossy(&body).replace('\0', " ")),
                b'D' => {
                    let mut at = 2;
                    let mut row = Vec::new();
                    for _ in 0..i16::from_be_bytes(body[..2].try_into().unwrap()) {
                        let n = i32::from_be_bytes(body[at..at + 4].try_into().unwrap()).max(0) as usize;
                        at += 4;
                        row.push(String::from_utf8_lossy(&body[at..at + n]).into_owned());
                        at += n;
                    }
                    if let Ok(rows) = &mut answer {
                        rows.push(row);
                    }
                }
                _ => {}
            }
        }
    }

    #[track_caller]
    fn query(&mut self, sql: &str) -> Rows {
        let mut m = vec![b'Q'];
        m.extend_from_slice(&(sql.len() as i32 + 5).to_be_bytes());
        m.extend_from_slice(sql.as_bytes());
        m.push(0);
        self.0.write_all(&m).unwrap();
        self.until_ready().unwrap().unwrap_or_else(|e| panic!("{sql}: {e}"))
    }

    #[track_caller]
    fn one(&mut self, sql: &str) -> String {
        self.query(sql).first().and_then(|r| r.first()).cloned().unwrap_or_default()
    }

    /// The calls the statistics hold for `like`.
    fn calls(&mut self, like: &str) -> u64 {
        self.query("SELECT query, calls FROM pg_stat_statements").iter().filter(|r| r[0].contains(like)).map(|r| r[1].parse::<u64>().unwrap()).sum()
    }
}

struct Server {
    process: Child,
    port: u16,
}

impl Server {
    fn start(dir: &Path, extra: &[&str]) -> Server {
        let port = TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
        let process = Command::new(env!("CARGO_BIN_EXE_rasterizeddb_core"))
            .args(["--location", dir.join("data").to_str().unwrap(), "--protocol", "pgwire"])
            .args(["--pg-addr", "127.0.0.1", "--pg-port", &port.to_string(), "--pg-auth", "trust", "--pg-user", "postgres", "--pg-tls", "disable"])
            .args(extra)
            .env_remove("NOTIFY_SOCKET")
            .env_remove("INVOCATION_ID")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(std::fs::File::create(dir.join("log")).unwrap())
            .spawn()
            .unwrap();
        let server = Server { process, port };
        let deadline = Instant::now() + Duration::from_secs(120);
        while Pg::connect(port, "postgres").is_err() {
            assert!(Instant::now() < deadline, "not up\n{}", std::fs::read_to_string(dir.join("log")).unwrap_or_default());
            std::thread::sleep(Duration::from_millis(20));
        }
        server
    }

    fn sql(&self, database: &str) -> Pg {
        Pg::connect(self.port, database).unwrap()
    }

    fn end(mut self, signal: i32) {
        // SAFETY: a signal to a process this test started.
        unsafe { libc::kill(self.process.id() as i32, signal) };
        let deadline = Instant::now() + Duration::from_secs(120);
        while self.process.try_wait().unwrap().is_none() {
            assert!(Instant::now() < deadline, "the server did not stop");
            std::thread::sleep(Duration::from_millis(20));
        }
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
    }
}

/// Every `.warm` file below `dir`.
fn warm_files(dir: &Path) -> Vec<String> {
    let mut found = Vec::new();
    for entry in std::fs::read_dir(dir).unwrap().flatten() {
        if entry.file_type().unwrap().is_dir() {
            found.extend(warm_files(&entry.path()));
        } else {
            let name = entry.file_name().to_string_lossy().into_owned();
            if name.contains(".warm") {
                found.push(name);
            }
        }
    }
    found.sort();
    found
}

#[test]
fn a_planned_restart_keeps_what_a_crash_does_not() {
    let dir = tempfile::Builder::new().prefix("rdb-warm-").tempdir().unwrap();
    let data = dir.path().join("data");
    let on = ["--kv-warm-restart"];

    let s = Server::start(dir.path(), &on);
    s.sql("postgres").query("CREATE DATABASE other");
    let mut c = s.sql("postgres");
    c.query("CREATE SEQUENCE up");
    c.query("CREATE SEQUENCE down INCREMENT BY -3");
    c.query("CREATE SEQUENCE unused START WITH 40");
    c.query("CREATE SEQUENCE placed");
    for n in 1..=5 {
        assert_eq!(c.one("SELECT nextval('up')"), n.to_string());
    }
    assert_eq!(c.one("SELECT nextval('down')"), "-1");
    c.query("SELECT setval('placed', 20, false)");
    c.query("CREATE TABLE probed (a INT)");
    for n in 0..3 {
        c.query(&format!("SELECT a FROM probed WHERE a = {n}"));
    }
    c.query("KV SET mine 1");
    c.query("KV SET short 1 PX 1");
    let mut o = s.sql("other");
    o.query("KV SET theirs 2");
    o.query("CREATE SEQUENCE up");
    assert_eq!(o.one("SELECT nextval('up')"), "1");
    drop((c, o));
    s.end(libc::SIGTERM);
    assert_eq!(warm_files(&data), ["kv.warm", "kv.warm", "stats.warm", "stats.warm"]);

    let s = Server::start(dir.path(), &on);
    let mut c = s.sql("postgres");
    // The other database may open only now.
    let mut o = s.sql("other");
    assert_eq!(o.query("KV KEYS *"), [["theirs"]]);
    assert_eq!(c.query("KV KEYS *"), [["mine"]]);
    assert_eq!(warm_files(&data), [""; 0], "used once");
    assert_eq!(c.calls("FROM probed"), 3);
    assert_eq!(o.calls("FROM probed"), 0);
    assert_eq!(c.one("SELECT nextval('up')"), "6");
    assert_eq!(c.one("SELECT nextval('down')"), "-4");
    assert_eq!(c.one("SELECT nextval('unused')"), "40");
    assert_eq!(c.one("SELECT nextval('placed')"), "20");
    assert_eq!(o.one("SELECT nextval('up')"), "2");
    // Made and altered in a block, and used there. (The block waited for
    // itself, for good, after an ALTER; the read timeout ends that.)
    c.query("BEGIN");
    c.query("CREATE SEQUENCE blocked");
    for n in 1..=3 {
        assert_eq!(c.one("SELECT nextval('blocked')"), n.to_string());
        // Another session's statement must not take its row for written.
        o.query("SELECT 1");
        s.sql("postgres").query("SELECT 1");
    }
    c.query("ALTER SEQUENCE placed RESTART WITH 500");
    assert_eq!(c.one("SELECT nextval('placed')"), "500");
    c.query("COMMIT");
    drop((c, o));

    // A crash: nothing of the store, no total, and no value twice.
    s.end(libc::SIGKILL);
    let s = Server::start(dir.path(), &on);
    let mut c = s.sql("postgres");
    assert_eq!(c.query("KV KEYS *"), Rows::new());
    assert_eq!(c.calls("FROM probed"), 0);
    let up: i64 = c.one("SELECT nextval('up')").parse().unwrap();
    assert!((7..=6 + 33).contains(&up), "{up}");
    let down: i64 = c.one("SELECT nextval('down')").parse().unwrap();
    assert!(down <= -7 && down >= -4 - 33 * 3, "{down}");
    let blocked: i64 = c.one("SELECT nextval('blocked')").parse().unwrap();
    assert!((4..=3 + 33).contains(&blocked), "{blocked}");
    let placed: i64 = c.one("SELECT nextval('placed')").parse().unwrap();
    assert!((501..=500 + 33).contains(&placed), "{placed}");
    c.query("KV SET again 1");
    drop(c);

    // Off: what the last stop left is not kept for later.
    s.end(libc::SIGTERM);
    assert!(warm_files(&data).contains(&"kv.warm".to_string()));
    let s = Server::start(dir.path(), &["--stats-warm-restart", "off"]);
    let mut c = s.sql("postgres");
    assert_eq!(c.query("KV KEYS *"), Rows::new());
    assert_eq!(c.one("SELECT nextval('up')"), (up + 1).to_string());
    drop(c);
    s.end(libc::SIGTERM);
    let s = Server::start(dir.path(), &on);
    assert_eq!(s.sql("postgres").query("KV KEYS *"), Rows::new());
    s.end(libc::SIGTERM);
}
