//! PREVIEW: the worker processes JavaScript functions run in (`core::js`),
//! under the real server: what used to end the server ends one statement,
//! and a worker can do nothing and outlives nobody.
//!
//! Linux, where a worker's rights are taken from it and `/proc` shows it.

#![cfg(all(target_os = "linux", feature = "js_functions"))]

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

/// A minimal simple-query client: trust login, `Q`, rows until `Z`.
struct Pg(TcpStream);

impl Pg {
    fn connect(port: u16) -> Pg {
        let s = TcpStream::connect(("127.0.0.1", port)).expect("connect");
        s.set_read_timeout(Some(Duration::from_secs(30))).unwrap();
        let mut pg = Pg(s);
        let mut body = Vec::new();
        body.extend_from_slice(&196608i32.to_be_bytes());
        for (k, v) in [("user", "rasterized"), ("database", "postgres")] {
            body.extend_from_slice(k.as_bytes());
            body.push(0);
            body.extend_from_slice(v.as_bytes());
            body.push(0);
        }
        body.push(0);
        let mut msg = ((body.len() + 4) as i32).to_be_bytes().to_vec();
        msg.extend_from_slice(&body);
        pg.0.write_all(&msg).unwrap();
        pg.until_ready().expect("login");
        pg
    }

    fn read_msg(&mut self) -> (u8, Vec<u8>) {
        let mut head = [0u8; 5];
        self.0.read_exact(&mut head).expect("message");
        let len = i32::from_be_bytes(head[1..5].try_into().unwrap()) as usize - 4;
        let mut body = vec![0u8; len];
        self.0.read_exact(&mut body).expect("body");
        (head[0], body)
    }

    /// Rows until ReadyForQuery; `Err` with the server's message on an error.
    fn until_ready(&mut self) -> Result<Vec<Vec<Option<String>>>, String> {
        let mut rows = Vec::new();
        let mut error = None;
        loop {
            let (kind, body) = self.read_msg();
            match kind {
                b'D' => {
                    let n = i16::from_be_bytes(body[0..2].try_into().unwrap()) as usize;
                    let mut at = 2;
                    let mut row = Vec::with_capacity(n);
                    for _ in 0..n {
                        let len = i32::from_be_bytes(body[at..at + 4].try_into().unwrap());
                        at += 4;
                        if len < 0 {
                            row.push(None);
                        } else {
                            row.push(Some(String::from_utf8_lossy(&body[at..at + len as usize]).into_owned()));
                            at += len as usize;
                        }
                    }
                    rows.push(row);
                }
                b'E' => {
                    let text = String::from_utf8_lossy(&body).into_owned();
                    let m = text.split('\0').find_map(|f| f.strip_prefix('M')).unwrap_or("error").to_string();
                    let c = text.split('\0').find_map(|f| f.strip_prefix('C')).unwrap_or("").to_string();
                    error = Some(format!("{c}: {m}"));
                }
                b'Z' => return error.map_or(Ok(rows), Err),
                _ => {}
            }
        }
    }

    fn query(&mut self, sql: &str) -> Result<Vec<Vec<Option<String>>>, String> {
        let mut msg = vec![b'Q'];
        msg.extend_from_slice(&((sql.len() + 5) as i32).to_be_bytes());
        msg.extend_from_slice(sql.as_bytes());
        msg.push(0);
        self.0.write_all(&msg).unwrap();
        self.until_ready()
    }
}

struct Server(Child);

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// A port for a server this test starts, given once. Not one the system picks
/// (`bind` to port 0): between that and the server's own bind the system may
/// give the number again, to a test beside this one or to an outgoing
/// connection. So below the numbers it gives, from a place of this process's
/// own.
fn free_port() -> u16 {
    static GIVEN: AtomicUsize = AtomicUsize::new(0);
    const FIRST: usize = 10_000;
    let range = std::fs::read_to_string("/proc/sys/net/ipv4/ip_local_port_range").unwrap_or_default();
    let end = range.split_whitespace().next().and_then(|n| n.parse().ok()).unwrap_or(32_768).max(FIRST + 5_000);
    loop {
        let n = std::process::id() as usize * 97 + GIVEN.fetch_add(1, Ordering::Relaxed);
        let port = (FIRST + n % (end - FIRST)) as u16;
        if TcpListener::bind(("127.0.0.1", port)).is_ok() {
            return port;
        }
    }
}

struct Harness {
    server: Server,
    port: u16,
    dir: tempfile::TempDir,
}

fn start(extra: &[&str]) -> Harness {
    let dir = tempfile::Builder::new().prefix("rdb_jsw").tempdir().expect("a temp dir");
    let port = free_port();
    let child = Command::new(env!("CARGO_BIN_EXE_rasterizeddb_core"))
        .args(["--location", dir.path().to_str().unwrap(), "--protocol", "pgwire", "--pg-tls", "disable", "--pg-auth", "trust"])
        .args(["--pg-port", &port.to_string(), "--log-level", "error", "--js", "on"])
        .args(extra)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn the server");
    let mut server = Server(child);
    let deadline = Instant::now() + Duration::from_secs(60);
    // Its only listener; one that has ended is not waited for.
    while TcpStream::connect(("127.0.0.1", port)).is_err() {
        if let Some(status) = server.0.try_wait().unwrap() {
            panic!("the server ended as it started: {status}");
        }
        assert!(Instant::now() < deadline, "the server did not start");
        std::thread::sleep(Duration::from_millis(50));
    }
    if let Some(status) = server.0.try_wait().unwrap() {
        panic!("the server ended as it started: {status}");
    }
    Harness { server, port, dir }
}

/// The processes started by `parent`, with what `/proc/<pid>/status` says.
fn children(parent: u32) -> Vec<(u32, String)> {
    let Ok(all) = std::fs::read_dir("/proc") else { return Vec::new() };
    all.flatten()
        .filter_map(|e| e.file_name().to_str()?.parse::<u32>().ok())
        .filter_map(|pid| Some((pid, std::fs::read_to_string(format!("/proc/{pid}/status")).ok()?)))
        .filter(|(_, status)| status.lines().any(|l| l.strip_prefix("PPid:").is_some_and(|p| p.trim() == parent.to_string())))
        .collect()
}

fn one(pg: &mut Pg, sql: &str) -> String {
    let rows = pg.query(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    rows[0][0].clone().unwrap_or_else(|| "NULL".to_string())
}

/// Bodies that crash QuickJS, or run in it for ever without looking up.
/// Whether a given build of it still does either is not the point: each
/// call ends, and the server answers after it.
const HOSTILE: &[(&str, &str)] = &[
    ("grow", "const a = new ArrayBuffer(800000), o = {}; for (let i = 0; ; i++) o['k' + i] = i;"),
    ("bound", "const k = [], g = () => 1, big = new Array(60000).fill(1); for (;;) k.push(g.bind(null, ...big));"),
    ("reverse", "return Array.prototype.reverse.call({length: 2**53-1})"),
    ("search", "return 'a'.repeat(4000000).indexOf('a'.repeat(2000000)+'b')"),
    ("private", "let n = 0; try { new Function('#x in\\u0061') } catch (e) { for (const k in e) n++; } return n"),
    ("leak", "Error.stackTraceLimit = {}; Error.stackTraceLimit = 10; while (true) {}"),
    ("power", "let x = 3n; for (;;) x = x * x"),
];

#[test]
fn a_hostile_body_ends_one_statement() {
    let h = start(&[]);
    let mut pg = Pg::connect(h.port);
    let mut other = Pg::connect(h.port);
    pg.query("SET CONFIG js.timeout_ms = 300").unwrap();
    pg.query("CREATE FUNCTION fine(a int) RETURNS int LANGUAGE javascript AS 'return a + 1'").unwrap();
    for (name, body) in HOSTILE {
        pg.query(&format!("CREATE FUNCTION {name}() RETURNS text LANGUAGE javascript AS $$ {body} $$"))
            .unwrap_or_else(|e| panic!("{name}: {e}"));
        let started = Instant::now();
        if let Err(e) = pg.query(&format!("SELECT {name}()")) {
            assert!(e.starts_with("38000") && e.contains(&format!("javascript function {name}")), "{name}: {e}");
        }
        assert!(started.elapsed() < Duration::from_secs(10), "{name}: {:?}", started.elapsed());
        assert_eq!(one(&mut pg, "SELECT fine(1)"), "2", "after {name}");
        assert_eq!(one(&mut other, "SELECT 1"), "1", "after {name}");
    }
    // One whose text alone aborts the compiler: refused, or made.
    let _ = pg.query("CREATE FUNCTION label() RETURNS text LANGUAGE javascript AS $$ function f(){ for(;;) for(;;x) break; } return 'ok' $$");
    assert_eq!(one(&mut pg, "SELECT fine(2)"), "3");

    // With its statement, when it has no time of its own.
    pg.query("SET CONFIG js.timeout_ms = 0").unwrap();
    pg.query("SET statement_timeout = 300").unwrap();
    let started = Instant::now();
    let e = pg.query("SELECT reverse()").unwrap_err();
    assert!(e.starts_with("57014"), "the statement's own error: {e}");
    assert!(started.elapsed() < Duration::from_secs(5), "{:?}", started.elapsed());
}

#[test]
fn a_worker_has_no_rights_and_one_owner() {
    let h = start(&[]);
    let parent = h.server.0.id();
    let mut pg = Pg::connect(h.port);
    assert!(children(parent).is_empty(), "no process before the first call");
    pg.query("CREATE FUNCTION seen() RETURNS int LANGUAGE javascript AS 'return globalThis.n = (globalThis.n || 0) + 1'").unwrap();
    // Nothing is left from one statement to the next, in the same process.
    assert_eq!(one(&mut pg, "SELECT seen()"), "1");
    let first = children(parent);
    assert_eq!(first.len(), 1, "{first:?}");
    assert_eq!(one(&mut pg, "SELECT seen()"), "1");
    assert_eq!(children(parent).iter().map(|c| c.0).collect::<Vec<_>>(), [first[0].0]);
    let says = |key: &str| {
        let line = first[0].1.lines().find(|l| l.starts_with(key)).unwrap_or_else(|| panic!("no {key}"));
        line[key.len()..].trim().to_string()
    };
    assert_eq!(says("Seccomp:"), "2");
    assert_eq!(says("NoNewPrivs:"), "1");
    // Another role's JavaScript runs in another process.
    pg.query("CREATE ROLE clerk LOGIN").unwrap();
    pg.query("SET ROLE clerk").unwrap();
    assert_eq!(one(&mut pg, "SELECT seen()"), "1");
    assert_eq!(children(parent).len(), 2);
    // And a row's lock held by one statement never holds a worker: many
    // sessions over few workers all go on.
    pg.query("RESET ROLE").unwrap();
    pg.query("SET CONFIG js.workers = 1").unwrap();
    let port = h.port;
    let threads: Vec<_> = (0..8)
        .map(|_| {
            std::thread::spawn(move || {
                let mut pg = Pg::connect(port);
                for _ in 0..20 {
                    assert_eq!(one(&mut pg, "SELECT seen()"), "1");
                }
            })
        })
        .collect();
    for t in threads {
        t.join().expect("every session was served");
    }
}

/// What a process holds of its own, in bytes: without the executable, which
/// the workers share with the server.
fn own_bytes(pid: u32) -> u64 {
    let statm = std::fs::read_to_string(format!("/proc/{pid}/statm")).unwrap_or_default();
    let mut pages = statm.split_whitespace().skip(1).map(|n| n.parse::<u64>().unwrap_or(0));
    let (resident, shared) = (pages.next().unwrap_or(0), pages.next().unwrap_or(0));
    // SAFETY: reads a constant of the system.
    let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) } as u64;
    resident.saturating_sub(shared) * page
}

/// Every worker one database may have computes, more sessions wait for one,
/// and the server has two threads: the other sessions are answered as if
/// nothing ran.
#[test]
fn other_sessions_are_answered_while_all_workers_compute() {
    let h = start(&["--concurrent-threads", "2"]);
    let mut pg = Pg::connect(h.port);
    pg.query("CREATE FUNCTION spin() RETURNS int LANGUAGE javascript AS 'for (;;) {}'").unwrap();
    pg.query("SET CONFIG js.timeout_ms = 0").unwrap();
    // Four at work, half of them, and four waiting.
    pg.query("SET CONFIG js.workers = 8").unwrap();
    let port = h.port;
    let busy: Vec<_> = (0..8)
        .map(|_| {
            std::thread::spawn(move || {
                let mut pg = Pg::connect(port);
                pg.query("SET statement_timeout = 4000").unwrap();
                pg.query("SELECT spin()").unwrap_err()
            })
        })
        .collect();
    let deadline = Instant::now() + Duration::from_secs(10);
    while children(h.server.0.id()).len() < 4 {
        assert!(Instant::now() < deadline, "the workers did not start");
        std::thread::sleep(Duration::from_millis(10));
    }
    let mut took: Vec<Duration> = (0..60)
        .map(|i| {
            std::thread::sleep(Duration::from_millis(10));
            let started = Instant::now();
            // A new connection now and then: its login is served too.
            if i % 20 == 0 {
                pg = Pg::connect(port);
            }
            assert_eq!(one(&mut pg, "SELECT 1"), "1");
            started.elapsed()
        })
        .collect();
    took.sort();
    // The middle one is the promise; the slowest only shows that none waited
    // for a function, on a machine that may be busy with other things.
    assert!(took[30] < Duration::from_millis(100), "{took:?}");
    assert!(took[59] < Duration::from_secs(2), "{took:?}");
    // Those that computed and those that waited end with their statement.
    for thread in busy {
        let e = thread.join().expect("a session");
        assert!(e.starts_with("57014"), "{e}");
    }
}

/// A result that does not fit as UTF-8 leaks its string in QuickJS (7 MB
/// each): 500 of them took the server's memory to 2 GB when it ran in the
/// server.
#[test]
fn what_a_call_leaks_is_gone_with_its_worker() {
    let h = start(&[]);
    let mut pg = Pg::connect(h.port);
    pg.query("CREATE FUNCTION leaks() RETURNS text LANGUAGE javascript AS $$ return '\u{e9}'.repeat(7000000) $$").unwrap();
    pg.query("SET CONFIG js.workers = 8").unwrap();
    let port = h.port;
    let calls = |each: usize| {
        let threads: Vec<_> = (0..4)
            .map(|_| {
                std::thread::spawn(move || {
                    let mut pg = Pg::connect(port);
                    for _ in 0..each {
                        let e = pg.query("SELECT leaks()").unwrap_err();
                        assert!(e.starts_with("38000"), "{e}");
                    }
                })
            })
            .collect();
        for t in threads {
            t.join().expect("every call failed as it should");
        }
    };
    calls(5);
    let before = own_bytes(h.server.0.id());
    calls(125);
    let after = own_bytes(h.server.0.id());
    assert!(before > 0 && after < before + (128 << 20), "the server held {before} bytes and then {after}");
    // Nor do the workers that are left hold it: 3 * 16 + 32 MB each at most.
    for (pid, _) in children(h.server.0.id()) {
        let held = own_bytes(pid);
        assert!(held < 80 << 20, "worker {pid} holds {held} bytes");
    }
}

#[test]
fn a_worker_does_not_outlive_its_server() {
    let mut h = start(&[]);
    let mut pg = Pg::connect(h.port);
    pg.query("CREATE FUNCTION spin() RETURNS int LANGUAGE javascript AS 'for (;;) {}'").unwrap();
    pg.query("SET CONFIG js.timeout_ms = 0").unwrap();
    let port = h.port;
    let busy = std::thread::spawn(move || {
        let mut pg = Pg::connect(port);
        // The server dies under it: the read fails, which ends this thread.
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| pg.query("SELECT spin()")));
    });
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut workers = Vec::new();
    while workers.is_empty() {
        assert!(Instant::now() < deadline, "no worker started");
        workers = children(h.server.0.id()).into_iter().map(|c| c.0).collect();
        std::thread::sleep(Duration::from_millis(20));
    }
    // SIGKILL: the server has no moment to tell anybody.
    h.server.0.kill().unwrap();
    h.server.0.wait().unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    for pid in workers {
        // A process that ended and that nobody has waited for is a `Z`.
        while std::fs::read_to_string(format!("/proc/{pid}/status")).is_ok_and(|s| !s.contains("State:\tZ")) {
            assert!(Instant::now() < deadline, "worker {pid} is still there");
            std::thread::sleep(Duration::from_millis(20));
        }
    }
    let _ = busy.join();
    drop(h.dir);
}
