//! A server replaced while it serves (`rasterizeddb_core::handover`,
//! SIGUSR2): no connection refused on any of its ports, no committed write
//! lost or run twice, and every way the new process can fail leaves one
//! server running, on one data directory.
//!
//! Real processes. `RDB_HANDOVER_SECS` runs the load longer,
//! `RDB_HANDOVER_TIMES` hands over more often.

#![cfg(unix)]

use std::collections::HashSet;
use std::io::{ErrorKind, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::os::unix::fs::PermissionsExt;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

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

fn kill(pid: u32, signal: i32) {
    // SAFETY: a signal to a process this test started.
    unsafe { libc::kill(pid as i32, signal) };
}

fn alive(pid: u32) -> bool {
    std::fs::read_to_string(format!("/proc/{pid}/stat")).is_ok_and(|s| !s.rsplit(')').next().unwrap_or("").trim_start().starts_with('Z'))
}

/// A client of the simple query protocol, on a server that trusts it.
struct Pg(TcpStream);

#[derive(Debug)]
enum Failed {
    /// The connection went away, or never was.
    Io(std::io::Error),
    /// SQLSTATE and message.
    Sql(String, String),
}

impl Pg {
    fn connect(port: u16) -> Result<Pg, Failed> {
        let s = TcpStream::connect(("127.0.0.1", port)).map_err(Failed::Io)?;
        s.set_nodelay(true).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(120))).unwrap();
        let mut c = Pg(s);
        let mut m = 196608i32.to_be_bytes().to_vec();
        m.extend_from_slice(b"user\0postgres\0database\0postgres\0\0");
        let mut out = (m.len() as i32 + 4).to_be_bytes().to_vec();
        out.extend(m);
        c.0.write_all(&out).map_err(Failed::Io)?;
        c.until_ready()?;
        Ok(c)
    }

    fn until_ready(&mut self) -> Result<Vec<Vec<String>>, Failed> {
        let mut rows = Vec::new();
        let mut error = None;
        loop {
            let mut head = [0u8; 5];
            if let Err(e) = self.0.read_exact(&mut head) {
                return Err(error.unwrap_or(Failed::Io(e)));
            }
            let mut body = vec![0u8; i32::from_be_bytes(head[1..].try_into().unwrap()) as usize - 4];
            self.0.read_exact(&mut body).map_err(Failed::Io)?;
            match head[0] {
                b'Z' => return error.map_or(Ok(rows), Err),
                b'E' => {
                    let field = |k: u8| {
                        body.split(|b| *b == 0).find(|f| f.first() == Some(&k)).map(|f| String::from_utf8_lossy(&f[1..]).into_owned()).unwrap_or_default()
                    };
                    error = Some(Failed::Sql(field(b'C'), field(b'M')));
                }
                b'D' => {
                    let mut at = 2;
                    let mut row = Vec::new();
                    for _ in 0..i16::from_be_bytes(body[..2].try_into().unwrap()) {
                        let n = i32::from_be_bytes(body[at..at + 4].try_into().unwrap());
                        at += 4;
                        let n = n.max(0) as usize;
                        row.push(String::from_utf8_lossy(&body[at..at + n]).into_owned());
                        at += n;
                    }
                    rows.push(row);
                }
                _ => {}
            }
        }
    }

    fn query(&mut self, sql: &str) -> Result<Vec<Vec<String>>, Failed> {
        let mut m = vec![b'Q'];
        m.extend_from_slice(&(sql.len() as i32 + 5).to_be_bytes());
        m.extend_from_slice(sql.as_bytes());
        m.push(0);
        self.0.write_all(&m).map_err(Failed::Io)?;
        self.until_ready()
    }
}

struct Server {
    dir: tempfile::TempDir,
    /// The process started here; the server is another after a handover.
    first: Child,
    pg: u16,
    ports: Vec<(&'static str, u16)>,
}

impl Server {
    fn start(extra: &[&str]) -> Server {
        let dir = tempfile::Builder::new().prefix("rdb-handover-").tempdir().unwrap();
        let program = dir.path().join("server");
        // A copy at a path of its own, for a test to replace. A link where
        // the directory allows one: the binary is large.
        let built = Path::new(env!("CARGO_BIN_EXE_rasterizeddb_core"));
        if std::fs::hard_link(built, &program).is_err() {
            std::fs::copy(built, &program).unwrap();
        }
        let names = ["pgwire", "native", "mysql", "tds", "redis", "broker", "kafka", "amqp", "mqtt", "ops"];
        let ports: Vec<(&'static str, u16)> = names.iter().map(|n| (*n, free_port())).collect();
        let p = |n: &str| ports.iter().find(|(x, _)| *x == n).unwrap().1.to_string();
        let mut c = Command::new(&program);
        c.args(["--location", dir.path().join("data").to_str().unwrap(), "--protocol", "both"])
            .args(["--pg-addr", "127.0.0.1", "--pg-port", &p("pgwire"), "--pg-auth", "trust", "--pg-user", "postgres", "--pg-tls", "disable"])
            .args(["--pg-socket-dir", dir.path().to_str().unwrap(), "--pg-socket-auth", "trust"])
            .args(["--rdb-addr", "127.0.0.1", "--rdb-port", &p("native"), "--rdb-auth", "trust"])
            .args(["--mysql-port", &p("mysql"), "--mysql-addr", "127.0.0.1", "--mssql-port", &p("tds"), "--mssql-addr", "127.0.0.1"])
            .args(["--kv-port", &p("redis"), "--kv-addr", "127.0.0.1", "--kv-auth", "trust"])
            .args(["--broker-port", &p("broker"), "--broker-addr", "127.0.0.1", "--broker-auth", "trust"])
            .args(["--kafka-port", &p("kafka"), "--kafka-addr", "127.0.0.1", "--kafka-auth", "trust"])
            .args(["--amqp-port", &p("amqp"), "--amqp-addr", "127.0.0.1", "--amqp-auth", "trust"])
            .args(["--mqtt-port", &p("mqtt"), "--mqtt-addr", "127.0.0.1", "--mqtt-auth", "trust"])
            .args(["--ops-listen", &format!("127.0.0.1:{}", p("ops"))])
            .args(extra)
            .env_remove("NOTIFY_SOCKET")
            .env_remove("INVOCATION_ID")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(std::fs::File::create(dir.path().join("log")).unwrap())
            // Its own group, so nothing of it outlives the test.
            .process_group(0);
        // A copy just written is busy (ETXTBSY) while a process that another
        // test starts meanwhile still has it open.
        let deadline = Instant::now() + Duration::from_secs(20);
        let first = loop {
            match c.spawn() {
                Err(e) if e.raw_os_error() == Some(26) && Instant::now() < deadline => std::thread::sleep(Duration::from_millis(20)),
                started => break started.unwrap(),
            }
        };
        let mut s = Server { dir, first, pg: p("pgwire").parse().unwrap(), ports };
        // Every listener, not the first that answers: a server that cannot
        // have one of its ports serves on the others for a moment, then ends.
        let deadline = Instant::now() + Duration::from_secs(120);
        while !ready_is(&s, "200") {
            assert!(s.first.try_wait().unwrap().is_none(), "the server did not start\n{}", s.log());
            assert!(Instant::now() < deadline, "the server: not in time\n{}", s.log());
            std::thread::sleep(Duration::from_millis(20));
        }
        s
    }

    fn log(&self) -> String {
        std::fs::read_to_string(self.dir.path().join("log")).unwrap_or_default()
    }

    fn wait(&self, what: &str, mut done: impl FnMut(&Server) -> bool) {
        let deadline = Instant::now() + Duration::from_secs(120);
        while !done(self) {
            assert!(Instant::now() < deadline, "{what}: not in time\n{}", self.log());
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    /// The processes that said they serve, in order, the first included.
    fn servers(&self) -> Vec<u32> {
        let mut all = vec![self.first.id()];
        all.extend(self.log().lines().filter_map(|l| l.strip_prefix("handover: process ")?.strip_suffix(" serves")?.parse::<u32>().ok()));
        all
    }

    fn replace_program(&self, script: &str) {
        let new = self.dir.path().join("new");
        std::fs::write(&new, script).unwrap();
        std::fs::set_permissions(&new, std::fs::Permissions::from_mode(0o755)).unwrap();
        std::fs::rename(&new, self.dir.path().join("server")).unwrap();
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        // SAFETY: the process group this test made.
        unsafe { libc::kill(-(self.first.id() as i32), libc::SIGKILL) };
        let _ = self.first.wait();
    }
}

fn knob(name: &str, default: u64) -> u64 {
    std::env::var(name).ok().and_then(|v| v.parse().ok()).unwrap_or(default)
}

/// Writers, new connections on every port and a transaction left open, over
/// one handover or several.
#[test]
fn a_replaced_server_refuses_nobody_and_loses_nothing() {
    let mut s = Server::start(&["--handover-drain-secs", "10"]);
    let mut c = Pg::connect(s.pg).unwrap();
    c.query("CREATE TABLE w (id BIGINT, who BIGINT)").unwrap();
    c.query("CREATE TABLE held (id BIGINT)").unwrap();
    drop(c);

    let stop = Arc::new(AtomicBool::new(false));
    let next = Arc::new(AtomicU64::new(1));
    let port = s.pg;
    let mut writers = Vec::new();
    for who in 0..8u64 {
        let (stop, next) = (stop.clone(), next.clone());
        writers.push(std::thread::spawn(move || {
            // Acknowledged, unknown (cut while it ran), refused, ended idle,
            // longest wait.
            let (mut acked, mut unknown, mut refused, mut ended) = (Vec::new(), Vec::new(), 0u64, 0u64);
            let mut worst = Duration::ZERO;
            let mut session: Option<Pg> = None;
            let mut n = 0u64;
            while !stop.load(Ordering::Relaxed) {
                let began = Instant::now();
                // Half connect for every statement, half now and then.
                n += 1;
                if who % 2 == 0 || n % 50 == 0 {
                    session = None;
                }
                let id = next.fetch_add(1, Ordering::Relaxed);
                loop {
                    let c = match &mut session {
                        Some(c) => c,
                        None => match Pg::connect(port) {
                            Ok(c) => session.insert(c),
                            Err(Failed::Io(e)) if e.kind() == ErrorKind::ConnectionRefused => {
                                refused += 1;
                                std::thread::sleep(Duration::from_millis(5));
                                continue;
                            }
                            // Ended between its login and its first statement.
                            Err(e) => {
                                assert!(!matches!(&e, Failed::Sql(c, _) if c != "57P01"), "login: {e:?}");
                                ended += 1;
                                continue;
                            }
                        },
                    };
                    match c.query(&format!("INSERT INTO w VALUES ({id}, {who})")) {
                        Ok(_) => {
                            acked.push(id);
                            break;
                        }
                        Err(Failed::Sql(code, m)) => {
                            // Said before it read the statement.
                            assert_eq!(code, "57P01", "{m}");
                            ended += 1;
                            session = None;
                        }
                        Err(Failed::Io(_)) => {
                            unknown.push(id);
                            session = None;
                            break;
                        }
                    }
                }
                worst = worst.max(began.elapsed());
            }
            (acked, unknown, refused, ended, worst)
        }));
    }
    let mut probes = Vec::new();
    for &(name, port) in &s.ports {
        let stop = stop.clone();
        probes.push(std::thread::spawn(move || {
            let (mut made, mut refused) = (0u64, 0u64);
            while !stop.load(Ordering::Relaxed) {
                match TcpStream::connect(("127.0.0.1", port)) {
                    Ok(_) => made += 1,
                    Err(e) => {
                        eprintln!("{name}: {e}");
                        refused += 1;
                    }
                }
                std::thread::sleep(Duration::from_millis(4));
            }
            (name, made, refused)
        }));
    }
    // The Redis protocol's writes: each counted once it was answered.
    let redis = s.ports.iter().find(|(n, _)| *n == "redis").unwrap().1;
    let kv_stop = stop.clone();
    let kv = std::thread::spawn(move || {
        let (mut acked, mut cut) = (0u64, 0u64);
        while !kv_stop.load(Ordering::Relaxed) {
            let Ok(mut c) = TcpStream::connect(("127.0.0.1", redis)) else { continue };
            c.set_read_timeout(Some(Duration::from_secs(120))).unwrap();
            for _ in 0..200 {
                let mut answer = [0u8; 64];
                match c.write_all(b"*2\r\n$4\r\nPING\r\n$2\r\nhi\r\n").and_then(|()| c.read(&mut answer)) {
                    Ok(n) if n > 0 => {
                        assert_eq!(&answer[..n], b"$2\r\nhi\r\n");
                        acked += 1;
                    }
                    _ => {
                        cut += 1;
                        break;
                    }
                }
            }
        }
        (acked, cut)
    });

    let secs = Duration::from_secs(knob("RDB_HANDOVER_SECS", 2));
    let times = knob("RDB_HANDOVER_TIMES", 2);
    for round in 0..times {
        std::thread::sleep(secs);
        let old = *s.servers().last().unwrap();
        let mut held = Pg::connect(s.pg).unwrap();
        held.query("BEGIN").unwrap();
        held.query(&format!("INSERT INTO held VALUES ({round})")).unwrap();
        let began = Instant::now();
        kill(old, libc::SIGUSR2);
        // The server serves on while the transaction is open, and closes
        // only once it has committed.
        s.wait("the wait", |s| s.log().matches("serving on until they end").count() as u64 == round + 1);
        std::thread::sleep(Duration::from_millis(300));
        let asked = Instant::now();
        Pg::connect(s.pg).unwrap().query("SELECT 1").unwrap();
        assert!(asked.elapsed() < Duration::from_secs(5), "it serves on: {:?}", asked.elapsed());
        assert_eq!(s.log().matches("closing (sessions have").count() as u64, round, "{}", s.log());
        held.query(&format!("INSERT INTO held VALUES ({round} + 1000)")).unwrap();
        held.query("COMMIT").unwrap();
        s.wait("the handover", |s| s.log().matches("closing (sessions have").count() as u64 == round + 1);
        s.wait("the new server", |s| s.servers().len() as u64 == round + 2);
        eprintln!("round {round}: the new process served {:?} after the signal", began.elapsed());
        if round == 0 {
            assert!(s.first.wait().unwrap().success(), "the old process ends well");
        } else {
            s.wait("the old process's end", |_| !alive(old));
        }
    }
    std::thread::sleep(secs);
    stop.store(true, Ordering::Relaxed);

    let (mut acked, mut unknown) = (HashSet::new(), HashSet::new());
    let mut total = (0u64, 0u64, Duration::ZERO);
    for w in writers {
        let (a, u, refused, ended, worst) = w.join().unwrap();
        acked.extend(a);
        unknown.extend(u);
        total = (total.0 + refused, total.1 + ended, total.2.max(worst));
    }
    let probes: Vec<_> = probes.into_iter().map(|p| p.join().unwrap()).collect();
    let (kv_acked, kv_cut) = kv.join().unwrap();
    let mut c = Pg::connect(s.pg).unwrap();
    let rows: Vec<u64> = c.query("SELECT id FROM w").unwrap().iter().map(|r| r[0].parse().unwrap()).collect();
    let there: HashSet<u64> = rows.iter().copied().collect();
    let lost = acked.difference(&there).count();
    let twice = rows.len() - there.len();
    eprintln!(
        "{times} handovers: {} acknowledged writes, {lost} lost, {twice} twice, {} sent on a session being closed; {} connections refused; \
         {} sessions ended with 57P01 and connected again; longest statement {:?}; redis {kv_acked} answered, {kv_cut} connections ended; probes {probes:?}",
        acked.len(),
        unknown.len(),
        total.0,
        total.1,
        total.2
    );
    assert_eq!((lost, twice, total.0), (0, 0, 0));
    // A statement that crosses the close of its idle session finds the
    // connection reset: it never ran.
    let ran = there.iter().filter(|id| !acked.contains(id)).count();
    assert_eq!(ran, 0, "statements that ran and were not answered, of {} cut", unknown.len());
    for (name, made, refused) in probes {
        assert!(made > 0 && refused == 0, "{name}: {made} made, {refused} refused");
    }
    let held = c.query("SELECT count(*) FROM held").unwrap();
    assert_eq!(held[0][0], (2 * times).to_string(), "transactions open across a handover commit");
    // The unix socket went with it.
    std::os::unix::net::UnixStream::connect(s.dir.path().join(format!(".s.PGSQL.{}", s.pg))).expect("the unix socket");
}

/// A program that cannot take over changes nothing.
#[test]
fn a_program_that_cannot_take_over_leaves_the_server_serving() {
    let s = Server::start(&[]);
    let mut c = Pg::connect(s.pg).unwrap();
    c.query("CREATE TABLE t (id BIGINT)").unwrap();
    for (n, (script, why)) in [
        ("#!/bin/sh\nexit 1\n", "cannot take over from a running server"),
        ("#!/bin/sh\n[ \"$1\" = --supports ] && exit 0\necho 'a bad flag' >&2\nexit 2\n", "ended while it started"),
    ]
    .into_iter()
    .enumerate()
    {
        s.replace_program(script);
        kill(s.first.id(), libc::SIGUSR2);
        s.wait("the refusal", |s| s.log().matches("refused, still serving").count() == n + 1);
        assert!(s.log().contains(why), "{}", s.log());
        // The same session goes on: nothing was closed.
        c.query(&format!("INSERT INTO t VALUES ({n})")).unwrap();
    }
    assert_eq!(c.query("SELECT count(*) FROM t").unwrap()[0][0], "2");
}

/// The sockets a server listens on: the port or the path, the socket's own
/// number (another socket on the same address has another), and how many
/// connections wait to be accepted.
#[cfg(target_os = "linux")]
fn listeners(s: &Server) -> Vec<(String, u64, u64)> {
    let mut all = Vec::new();
    for line in std::fs::read_to_string("/proc/net/tcp").unwrap().lines().skip(1) {
        let f: Vec<&str> = line.split_whitespace().collect();
        let port = u16::from_str_radix(f[1].rsplit(':').next().unwrap(), 16).unwrap();
        // 0A: it listens. Its receive queue is the connections waiting.
        if f[3] == "0A" && let Some((name, _)) = s.ports.iter().find(|(_, p)| *p == port) {
            let waiting = u64::from_str_radix(f[4].split(':').nth(1).unwrap(), 16).unwrap();
            all.push((name.to_string(), f[9].parse().unwrap(), waiting));
        }
    }
    let dir = s.dir.path().to_str().unwrap();
    for line in std::fs::read_to_string("/proc/net/unix").unwrap().lines().skip(1) {
        let f: Vec<&str> = line.split_whitespace().collect();
        // Flag 10000: it listens.
        if f[3] == "00010000" && let Some(path) = f.get(7).filter(|p| p.starts_with(dir)) {
            all.push((path.to_string(), f[6].parse().unwrap(), 0));
        }
    }
    all.sort();
    all
}

/// Through a new process that fails late, by its end and by its silence, no
/// listener is given up: each is the same socket after, no connection is
/// refused meanwhile, and what waited in the queues is accepted.
#[cfg(target_os = "linux")]
#[test]
fn no_listener_is_given_up_for_a_new_process_that_fails_late() {
    let s = Server::start(&["--handover-open-secs", "2"]);
    let sockets = |s: &Server| listeners(s).into_iter().map(|(name, id, _)| (name, id)).collect::<Vec<_>>();
    let before = sockets(&s);
    assert_eq!(before.iter().filter(|(name, _)| !name.starts_with('/')).count(), s.ports.len(), "{before:?}");
    assert!(before.iter().any(|(name, _)| name.contains(".s.PGSQL.")), "{before:?}");
    let stop = Arc::new(AtomicBool::new(false));
    let probes: Vec<_> = s
        .ports
        .iter()
        .map(|&(name, port)| {
            let stop = stop.clone();
            std::thread::spawn(move || {
                let mut refused = 0u64;
                while !stop.load(Ordering::Relaxed) {
                    refused += TcpStream::connect(("127.0.0.1", port)).is_err() as u64;
                    std::thread::sleep(Duration::from_millis(20));
                }
                (name, refused)
            })
        })
        .collect();
    for (n, last) in ["exit 3\n", "exec sleep 600\n"].into_iter().enumerate() {
        s.replace_program(&format!("{FAILS_LATE}{last}"));
        kill(s.first.id(), libc::SIGUSR2);
        s.wait("the old server's return", |s| s.log().matches("FAILED, the server before it is starting again").count() == n + 1);
        s.wait("the old server's word", |s| s.log().matches("the server before the update serves again").count() == n + 1);
        assert_eq!(sockets(&s), before, "{}", s.log());
    }
    stop.store(true, Ordering::Relaxed);
    for p in probes {
        let (name, refused) = p.join().unwrap();
        assert_eq!(refused, 0, "{name}");
    }
    s.wait("the queues", |s| listeners(s).iter().all(|(_, _, waiting)| *waiting == 0));
    std::os::unix::net::UnixStream::connect(s.dir.path().join(format!(".s.PGSQL.{}", s.pg))).expect("the unix socket");
    assert!(alive(s.first.id()));
}

/// Says it is ready, is given the directory, and then does what follows.
const FAILS_LATE: &str = "#!/bin/bash\n[ \"$1\" = --supports ] && exit 0\nl=${RDB_SERVER_HANDOVER%%;*}\necho S >&$l\nread k <&$l\n";

/// A new process that fails once the old one has closed: the old binary
/// serves again, on the same sockets, and says so.
#[test]
fn a_new_process_that_fails_late_brings_the_old_server_back() {
    let s = Server::start(&["--handover-open-secs", "3"]);
    let mut c = Pg::connect(s.pg).unwrap();
    c.query("CREATE TABLE t (id BIGINT)").unwrap();
    for (n, (last, why)) in [("exit 3\n", "ended while it opened"), ("exec sleep 600\n", "was not serving within")].into_iter().enumerate() {
        c.query(&format!("INSERT INTO t VALUES ({n})")).unwrap();
        s.replace_program(&format!("{FAILS_LATE}{last}"));
        kill(s.first.id(), libc::SIGUSR2);
        s.wait("the old server's return", |s| s.log().matches("FAILED, the server before it is starting again").count() == n + 1);
        assert!(s.log().contains(why), "{}", s.log());
        // Its process is the same one; a connection made at any time waits.
        c = Pg::connect(s.pg).unwrap();
        assert_eq!(c.query("SELECT count(*) FROM t").unwrap()[0][0], (n + 1).to_string());
        assert!(alive(s.first.id()));
    }
    // And it can still be replaced, by a program that works.
    let good = PathBuf::from(env!("CARGO_BIN_EXE_rasterizeddb_core"));
    std::fs::copy(good, s.dir.path().join("new")).unwrap();
    std::fs::rename(s.dir.path().join("new"), s.dir.path().join("server")).unwrap();
    s.wait("serving", |s| Pg::connect(s.pg).is_ok());
    std::thread::sleep(Duration::from_millis(500));
    kill(s.first.id(), libc::SIGUSR2);
    s.wait("the new server", |s| s.servers().len() == 2);
    assert_eq!(Pg::connect(s.pg).unwrap().query("SELECT count(*) FROM t").unwrap()[0][0], "2");
}

/// Without a wait, or with one that is over and `--handover-overrun end`, a
/// transaction nobody ends is closed at the deadline.
#[test]
fn the_deadline_ends_an_open_transaction() {
    for wait in [&["--handover-wait-secs", "0"][..], &["--handover-wait-secs", "1", "--handover-overrun", "end"]] {
        ends_an_open_transaction(wait);
    }
}

fn ends_an_open_transaction(wait: &[&str]) {
    let s = Server::start(&[wait, &["--handover-drain-secs", "1"]].concat());
    let mut c = Pg::connect(s.pg).unwrap();
    c.query("CREATE TABLE t (id BIGINT)").unwrap();
    c.query("BEGIN").unwrap();
    c.query("INSERT INTO t VALUES (1)").unwrap();
    kill(s.first.id(), libc::SIGUSR2);
    s.wait("the new server", |s| s.servers().len() == 2);
    match c.query("COMMIT") {
        Err(Failed::Sql(code, _)) => assert_eq!(code, "57P01"),
        Err(Failed::Io(_)) => {}
        Ok(_) => panic!("a transaction of the old server committed"),
    }
    assert_eq!(Pg::connect(s.pg).unwrap().query("SELECT count(*) FROM t").unwrap()[0][0], "0");
}

/// Told to stop while it hands over, everything stops.
#[test]
fn a_stop_during_a_handover_stops_both() {
    let mut s = Server::start(&["--handover-wait-secs", "0", "--handover-drain-secs", "60"]);
    let mut c = Pg::connect(s.pg).unwrap();
    c.query("BEGIN").unwrap();
    kill(s.first.id(), libc::SIGUSR2);
    s.wait("the handover", |s| s.log().contains("closing (sessions have"));
    kill(s.first.id(), libc::SIGTERM);
    s.wait("the new process given up", |s| s.log().contains("given up"));
    drop(c);
    all_stopped(&mut s);
}

/// The process started first ends, and nothing it started is left.
fn all_stopped(s: &mut Server) {
    let deadline = Instant::now() + Duration::from_secs(60);
    while s.first.try_wait().unwrap().is_none() {
        assert!(Instant::now() < deadline, "{}", s.log());
        std::thread::sleep(Duration::from_millis(50));
    }
    // SAFETY: asks whether the group still has a process.
    assert_eq!(unsafe { libc::kill(-(s.first.id() as i32), 0) }, -1, "a process is left: {}", s.log());
    assert!(TcpStream::connect(("127.0.0.1", s.pg)).is_err());
}

fn fill(c: &mut Pg, table: &str, rows: u64) {
    c.query(&format!("CREATE TABLE {table} (id BIGINT PRIMARY KEY, n BIGINT, s TEXT)")).unwrap();
    c.query(&format!("CREATE INDEX {table}_n ON {table} (n)")).unwrap();
    for from in (0..rows).step_by(1000) {
        let values: Vec<String> = (from..rows.min(from + 1000)).map(|i| format!("({i}, {}, 'row {i}')", i * 2)).collect();
        c.query(&format!("INSERT INTO {table} VALUES {}", values.join(", "))).unwrap();
    }
}

/// `rdb_prepare_restart()` answers with what it did, may be asked again and
/// given up, and is refused inside a block; the restart after it serves every
/// row, those written after it too.
#[test]
fn a_restart_can_be_prepared_by_a_statement() {
    let s = Server::start(&[]);
    let mut c = Pg::connect(s.pg).unwrap();
    fill(&mut c, "p", 5000);
    let said = c.query("SELECT rdb_prepare_restart()").unwrap()[0][0].clone();
    assert!(said.contains("tables ready"), "{said}");
    assert!(!said.starts_with("0 of"), "{said}");
    c.query("UPDATE p SET n = 1000001 WHERE id = 7").unwrap();
    c.query("INSERT INTO p VALUES (5000, 1000002, 'late')").unwrap();
    c.query("BEGIN").unwrap();
    match c.query("SELECT rdb_prepare_restart()") {
        Err(Failed::Sql(code, _)) => assert_eq!(code, "25001"),
        other => panic!("in a block: {}", other.is_ok()),
    }
    c.query("ROLLBACK").unwrap();
    assert_eq!(c.query("SELECT rdb_prepare_restart(false)").unwrap()[0][0], "given up");
    assert!(c.query("SELECT rdb_prepare_restart()").unwrap()[0][0].contains("tables ready"));
    kill(s.first.id(), libc::SIGUSR2);
    s.wait("the new server", |s| s.servers().len() == 2);
    assert!(s.log().contains("handover: prepared: "), "{}", s.log());
    let mut c = Pg::connect(s.pg).unwrap();
    for (sql, want) in [
        ("SELECT count(*) FROM p", "5001"),
        ("SELECT id FROM p WHERE n = 1000001", "7"),
        ("SELECT id FROM p WHERE n = 1000002", "5000"),
        ("SELECT count(*) FROM p WHERE n = 14", "0"),
        ("SELECT id FROM p WHERE n = 8000", "4000"),
    ] {
        assert_eq!(c.query(sql).unwrap()[0][0], want, "{sql}");
    }
}

/// A stop asked for while a handover prepares ends both processes soon, and
/// loses nothing.
#[test]
fn a_stop_during_the_prepare_stops_both() {
    let mut s = Server::start(&["--handover-prepare-secs", "120"]);
    let mut c = Pg::connect(s.pg).unwrap();
    fill(&mut c, "p", 20_000);
    kill(s.first.id(), libc::SIGUSR2);
    s.wait("the new process", |s| s.log().contains("is to take over"));
    kill(s.first.id(), libc::SIGTERM);
    drop(c);
    let deadline = Instant::now() + Duration::from_secs(60);
    while s.first.try_wait().unwrap().is_none() {
        assert!(Instant::now() < deadline, "{}", s.log());
        std::thread::sleep(Duration::from_millis(20));
    }
    // The other is a child of the first, killed and reaped by it.
    // SAFETY: asks whether the group still has a process.
    assert_eq!(unsafe { libc::kill(-(s.first.id() as i32), 0) }, -1, "a process is left: {}", s.log());
}

/// The status line and body of `GET path` on the ops port; `None` when
/// nothing answers.
fn ops(s: &Server, path: &str) -> Option<String> {
    let port = s.ports.iter().find(|(n, _)| *n == "ops").unwrap().1;
    let mut c = TcpStream::connect(("127.0.0.1", port)).ok()?;
    c.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    c.write_all(format!("GET {path} HTTP/1.1\r\nHost: x\r\n\r\n").as_bytes()).ok()?;
    let mut out = String::new();
    c.read_to_string(&mut out).ok()?;
    (!out.is_empty()).then_some(out)
}

/// `/readyz` is 200 while the server serves and says that it stops as long as
/// the stop lasts; a stop with a transaction left open ends within
/// `--stop-deadline-secs`.
#[test]
fn a_stopping_server_says_so_and_keeps_its_deadline() {
    let mut s = Server::start(&["--stop-deadline-secs", "6"]);
    s.wait("ready", |s| ops(s, "/readyz").is_some_and(|a| a.starts_with("HTTP/1.1 200")));
    let mut c = Pg::connect(s.pg).unwrap();
    c.query("CREATE TABLE t (id BIGINT)").unwrap();
    c.query("INSERT INTO t VALUES (1)").unwrap();
    c.query("BEGIN").unwrap();
    c.query("INSERT INTO t VALUES (2)").unwrap();
    let told = Instant::now();
    kill(s.first.id(), libc::SIGTERM);
    s.wait("the word that it stops", |s| {
        ops(s, "/readyz").is_some_and(|a| a.starts_with("HTTP/1.1 503") && a.contains("stopping: "))
    });
    assert!(ops(&s, "/livez").is_some_and(|a| a.starts_with("HTTP/1.1 200")));
    while s.first.try_wait().unwrap().is_none() {
        // The deadline, and room for a debug build beside others.
        assert!(told.elapsed() < Duration::from_secs(20), "{}", s.log());
        std::thread::sleep(Duration::from_millis(20));
    }
    drop(c);
}

/// An update that cannot wait for a transaction is called off: the same
/// session goes on and commits, and the next update works.
#[test]
fn an_update_gives_up_on_a_transaction_that_does_not_end() {
    let s = Server::start(&["--handover-wait-secs", "1"]);
    let mut c = Pg::connect(s.pg).unwrap();
    c.query("CREATE TABLE t (id BIGINT)").unwrap();
    c.query("BEGIN").unwrap();
    c.query("INSERT INTO t VALUES (1)").unwrap();
    kill(s.first.id(), libc::SIGUSR2);
    s.wait("the refusal", |s| s.log().contains("refused, still serving: 1 transaction(s) did not end within 1s"));
    assert!(!s.log().contains("closing (sessions have"), "{}", s.log());
    c.query("INSERT INTO t VALUES (2)").unwrap();
    c.query("COMMIT").unwrap();
    assert_eq!(Pg::connect(s.pg).unwrap().query("SELECT count(*) FROM t").unwrap()[0][0], "2");
    kill(s.first.id(), libc::SIGUSR2);
    s.wait("the new server", |s| s.servers().len() == 2);
    assert_eq!(Pg::connect(s.pg).unwrap().query("SELECT count(*) FROM t").unwrap()[0][0], "2");
}

/// Told to stop while it still serves and waits for a transaction.
#[test]
fn a_stop_during_the_wait_stops_both() {
    let mut s = Server::start(&["--handover-wait-secs", "60"]);
    let mut c = Pg::connect(s.pg).unwrap();
    c.query("BEGIN").unwrap();
    kill(s.first.id(), libc::SIGUSR2);
    s.wait("the wait", |s| s.log().contains("serving on until they end"));
    kill(s.first.id(), libc::SIGTERM);
    s.wait("the new process given up", |s| s.log().contains("given up"));
    drop(c);
    all_stopped(&mut s);
}

/// The new process ends while the old one waits: the old one serves on.
#[test]
fn a_new_process_that_ends_during_the_wait_leaves_the_server_serving() {
    let s = Server::start(&["--handover-wait-secs", "60"]);
    let mut c = Pg::connect(s.pg).unwrap();
    c.query("CREATE TABLE t (id BIGINT)").unwrap();
    c.query("BEGIN").unwrap();
    c.query("INSERT INTO t VALUES (1)").unwrap();
    s.replace_program("#!/bin/bash\n[ \"$1\" = --supports ] && exit 0\nl=${RDB_SERVER_HANDOVER%%;*}\necho S >&$l\nsleep 1\nexit 3\n");
    kill(s.first.id(), libc::SIGUSR2);
    s.wait("the refusal", |s| s.log().contains("the new process ended while it waited"));
    c.query("COMMIT").unwrap();
    assert_eq!(c.query("SELECT count(*) FROM t").unwrap()[0][0], "1");
}

/// Whether `/readyz` answers with `status`.
fn ready_is(s: &Server, status: &str) -> bool {
    ops(s, "/readyz").is_some_and(|a| a.starts_with(&format!("HTTP/1.1 {status}")))
}

/// With a stop delay the server is not ready at once, and serves on.
#[test]
fn a_stop_delay_is_served_through() {
    let mut s = Server::start(&["--stop-delay-secs", "3"]);
    // Once every listener accepts, a moment after the first one does.
    s.wait("ready", |s| ready_is(s, "200"));
    kill(s.first.id(), libc::SIGTERM);
    let told = Instant::now();
    s.wait("503", |s| ready_is(s, "503"));
    Pg::connect(s.pg).unwrap().query("SELECT 1").unwrap();
    all_stopped(&mut s);
    assert!(told.elapsed() >= Duration::from_secs(3), "{:?}", told.elapsed());
}

/// Told to stop, with a stop delay, while an update waits for a transaction:
/// the update is off at once, the server serves on for the delay, and nothing
/// follows it. An update asked for within the delay does not begin.
#[test]
fn a_stop_delay_calls_an_update_off_and_begins_none() {
    let mut s = Server::start(&["--stop-delay-secs", "4", "--handover-wait-secs", "60"]);
    let mut c = Pg::connect(s.pg).unwrap();
    c.query("CREATE TABLE t (id BIGINT)").unwrap();
    c.query("BEGIN").unwrap();
    c.query("INSERT INTO t VALUES (1)").unwrap();
    kill(s.first.id(), libc::SIGUSR2);
    s.wait("the wait", |s| s.log().contains("serving on until they end"));
    kill(s.first.id(), libc::SIGTERM);
    let told = Instant::now();
    s.wait("the update given up", |s| s.log().contains("given up, the server was told to stop"));
    kill(s.first.id(), libc::SIGUSR2);
    s.wait("the second refusal", |s| s.log().matches("given up, the server was told to stop").count() == 2);
    c.query("COMMIT").unwrap();
    assert_eq!(c.query("SELECT count(*) FROM t").unwrap()[0][0], "1");
    drop(c);
    all_stopped(&mut s);
    assert!(told.elapsed() >= Duration::from_secs(4), "{:?}", told.elapsed());
    assert!(!s.log().contains("closing (sessions have"), "{}", s.log());
    assert_eq!(s.log().matches("starting the server at this path").count(), 1, "{}", s.log());
}

/// A new process that never gets ready is ended by the first stop signal, and
/// the second ends the server at once: neither leaves a process behind.
#[test]
fn a_second_stop_signal_leaves_no_new_process() {
    // Hanging before it is ready, and waiting for the directory.
    for (wait, script) in [("60", "#!/bin/bash\n[ \"$1\" = --supports ] && exit 0\nexec sleep 600\n"), ("0", "")] {
        let mut s = Server::start(&["--handover-wait-secs", wait, "--handover-drain-secs", "60", "--stop-deadline-secs", "0"]);
        let mut c = Pg::connect(s.pg).unwrap();
        c.query("BEGIN").unwrap();
        if !script.is_empty() {
            s.replace_program(script);
        }
        kill(s.first.id(), libc::SIGUSR2);
        if script.is_empty() {
            s.wait("the handover", |s| s.log().contains("closing (sessions have"));
        } else {
            s.wait("the start", |s| s.log().contains("starting the server at this path"));
            std::thread::sleep(Duration::from_millis(500));
        }
        kill(s.first.id(), libc::SIGTERM);
        s.wait("the new process given up", |s| s.log().contains("given up"));
        std::thread::sleep(Duration::from_millis(300));
        assert!(alive(s.first.id()), "the open transaction has its time: {}", s.log());
        let told = Instant::now();
        kill(s.first.id(), libc::SIGTERM);
        all_stopped(&mut s);
        assert_eq!(s.first.wait().unwrap().code(), Some(130), "{}", s.log());
        assert!(told.elapsed() < Duration::from_secs(5), "{:?}", told.elapsed());
        drop(c);
    }
}

/// `--update-running` says what became of the update, in its exit code too.
#[cfg(target_os = "linux")]
#[test]
fn an_update_from_the_command_line_says_what_became_of_it() {
    let mut s = Server::start(&["--handover-wait-secs", "1"]);
    let update = |s: &Server| {
        let out = Command::new(env!("CARGO_BIN_EXE_rasterizeddb_core")).args(["--update-running", &s.servers().last().unwrap().to_string()]).output().unwrap();
        (out.status.code(), String::from_utf8_lossy(&out.stdout).into_owned() + &String::from_utf8_lossy(&out.stderr))
    };
    // A transaction in its way.
    let mut c = Pg::connect(s.pg).unwrap();
    c.query("BEGIN").unwrap();
    let (code, said) = update(&s);
    assert_eq!(code, Some(1), "{said}\n{}", s.log());
    assert!(said.contains("did not end within"), "{said}");
    c.query("COMMIT").unwrap();

    let (code, said) = update(&s);
    assert_eq!(code, Some(0), "{said}\n{}", s.log());
    assert!(s.first.wait().unwrap().success());
    s.wait("the new server", |s| s.servers().len() == 2);
    assert!(said.contains(&format!("process {} serves", s.servers()[1])), "{said}");

    // A version that cannot take over: only a restart does it.
    s.replace_program("#!/bin/sh\nexit 1\n");
    let (code, said) = update(&s);
    assert_eq!(code, Some(3), "{said}\n{}", s.log());
    Pg::connect(s.pg).unwrap().query("SELECT 1").unwrap();

    // No server.
    let gone = Command::new(env!("CARGO_BIN_EXE_rasterizeddb_core")).args(["--update-running", &s.first.id().to_string()]).output().unwrap();
    assert_eq!(gone.status.code(), Some(2));
}
