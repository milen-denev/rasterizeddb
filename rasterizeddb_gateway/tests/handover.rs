//! A gateway hands over to a new process on SIGUSR2 and no connection is
//! refused or reset meanwhile (`rasterizeddb_gateway::handover`).

#![cfg(unix)]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use rasterizeddb_router::shard_map::{ShardInfo, ShardMap};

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

fn signal(pid: u32, name: &str) {
    assert!(Command::new("kill").args([name, &pid.to_string()]).status().unwrap().success(), "kill {name} {pid}");
}

/// The admin endpoint's answer, or `None` while nothing answers.
fn admin(addr: SocketAddr) -> Option<String> {
    let mut s = TcpStream::connect_timeout(&addr, Duration::from_secs(1)).ok()?;
    s.set_read_timeout(Some(Duration::from_secs(2))).ok()?;
    s.write_all(b"GET / HTTP/1.0\r\n\r\n").ok()?;
    let mut out = String::new();
    s.read_to_string(&mut out).ok()?;
    Some(out)
}

#[test]
fn a_handover_refuses_no_connection() {
    hand_over(false);
}

/// With a configuration store, which only one process can open: the old
/// one closes it for the new one before that one starts serving.
#[test]
fn a_handover_passes_the_configuration_store() {
    hand_over(true);
}

fn hand_over(with_store: bool) {
    let dir = std::env::temp_dir().join(format!("rdb-gw-handover-it-{}-{with_store}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let map = ShardMap::initial(7, vec![ShardInfo { id: 0, addr: "127.0.0.1:1".into(), standbys: Vec::new() }]).unwrap();
    let map_file = dir.join("map");
    std::fs::write(&map_file, map.to_text()).unwrap();
    let (port, admin_port) = (free_port(), free_port());
    let listen: SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
    let admin_addr: SocketAddr = format!("127.0.0.1:{admin_port}").parse().unwrap();

    let mut old = Command::new(env!("CARGO_BIN_EXE_rasterizeddb_gateway"))
        .args(["--listen", &listen.to_string(), "--map", map_file.to_str().unwrap(), "--workers", "2"])
        .args(["--admin", &admin_addr.to_string(), "--drain-secs", "5"])
        .args(if with_store { vec!["--config-dir".to_string(), dir.join("store").to_str().unwrap().to_string()] } else { Vec::new() })
        // As a unit with a private runtime directory has it.
        .env("RUNTIME_DIRECTORY", &dir)
        .env_remove("NOTIFY_SOCKET")
        .env_remove("INVOCATION_ID")
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let old_pid = old.id();
    // Its log, kept: the new process's id is in it.
    let log = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    // Not joined: the new process inherits the pipe, so it stays open.
    {
        let (log, err) = (log.clone(), old.stderr.take().unwrap());
        std::thread::spawn(move || {
            for line in BufReader::new(err).lines().map_while(Result::ok) {
                log.lock().unwrap().push(line);
            }
        });
    }
    let started = Instant::now();
    while admin(admin_addr).is_none() {
        assert!(started.elapsed() < Duration::from_secs(20), "the gateway did not start: {:?}", log.lock().unwrap());
        std::thread::sleep(Duration::from_millis(50));
    }

    // Clients that connect over and over, before, through and after.
    let (stop, made, failed) = (Arc::new(AtomicBool::new(false)), Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let clients: Vec<_> = (0..4)
        .map(|_| {
            let (stop, made, failed) = (stop.clone(), made.clone(), failed.clone());
            std::thread::spawn(move || {
                while !stop.load(Ordering::Relaxed) {
                    match TcpStream::connect_timeout(&listen, Duration::from_secs(2)) {
                        Ok(_) => made.fetch_add(1, Ordering::Relaxed),
                        Err(_) => failed.fetch_add(1, Ordering::Relaxed),
                    };
                }
            })
        })
        .collect();
    std::thread::sleep(Duration::from_millis(300));

    signal(old_pid, "-USR2");
    let status = old.wait().unwrap();
    std::thread::sleep(Duration::from_millis(200));
    let lines = log.lock().unwrap().clone();
    assert!(status.success(), "the old gateway exited {status}: {lines:?}");
    let new_pid: u32 = lines
        .iter()
        .find_map(|l| l.split("handover: process ").nth(1)?.split(' ').next()?.parse().ok())
        .unwrap_or_else(|| panic!("no handover in the old gateway's log: {lines:?}"));
    assert_ne!(new_pid, old_pid);

    // The new process serves both endpoints after the old one is gone.
    std::thread::sleep(Duration::from_millis(500));
    let answered = admin(admin_addr);
    stop.store(true, Ordering::Relaxed);
    for c in clients {
        c.join().unwrap();
    }
    signal(new_pid, "-TERM");
    let _ = std::fs::remove_dir_all(&dir);
    if with_store {
        assert!(
            lines.iter().any(|l| l.contains("setting(s) applied") || l.contains("taken over")),
            "the new process's start is not in the log: {lines:?}"
        );
        assert!(!lines.iter().any(|l| l.contains("configuration store") && l.contains("ERROR")), "{lines:?}");
    }
    assert!(answered.is_some(), "the new gateway's admin endpoint does not answer");
    assert!(made.load(Ordering::Relaxed) > 100, "too few connections to judge: {}", made.load(Ordering::Relaxed));
    assert_eq!(failed.load(Ordering::Relaxed), 0, "connections refused or reset during the handover ({} made)", made.load(Ordering::Relaxed));
}

/// A gateway with a configuration store and its API, its settings in a file
/// that a test may change before it hands over.
struct Gateway {
    dir: std::path::PathBuf,
    child: std::process::Child,
    listen: SocketAddr,
    api: SocketAddr,
    log: Arc<std::sync::Mutex<Vec<String>>>,
    /// The processes that took over, to end with the test.
    taken: Vec<u32>,
}

const TOKEN: &str = "handover-test-token";
const SOON: Duration = Duration::from_secs(40);

impl Gateway {
    /// One whose old process drains at once.
    fn start(name: &str) -> Gateway {
        Gateway::start_with(name, "handover_linger_secs = 0")
    }

    fn start_with(name: &str, more: &str) -> Gateway {
        let dir = std::env::temp_dir().join(format!("rdb-gw-handover-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let map = ShardMap::initial(7, vec![ShardInfo { id: 0, addr: "127.0.0.1:1".into(), standbys: Vec::new() }]).unwrap();
        std::fs::write(dir.join("map"), map.to_text()).unwrap();
        std::fs::write(dir.join("token"), TOKEN).unwrap();
        let (listen, api): (SocketAddr, SocketAddr) =
            (format!("127.0.0.1:{}", free_port()).parse().unwrap(), format!("127.0.0.1:{}", free_port()).parse().unwrap());
        let d = dir.display();
        std::fs::write(
            dir.join("conf"),
            format!(
                "listen = {listen}\nworkers = 2\nmap = {d}/map\nadmin = off\napi_listen = {api}\napi_token_file = {d}/token\nconfig_dir = {d}/store\nshard_hold = on\ndrain_secs = 60\n{more}\n"
            ),
        )
        .unwrap();
        let mut child = Command::new(env!("CARGO_BIN_EXE_rasterizeddb_gateway"))
            .args(["--config", dir.join("conf").to_str().unwrap()])
            .env("RUNTIME_DIRECTORY", &dir)
            .env_remove("NOTIFY_SOCKET")
            .env_remove("INVOCATION_ID")
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let log = Arc::new(std::sync::Mutex::new(Vec::new()));
        let (l, err) = (log.clone(), child.stderr.take().unwrap());
        std::thread::spawn(move || {
            for line in BufReader::new(err).lines().map_while(Result::ok) {
                l.lock().unwrap().push(line);
            }
        });
        let g = Gateway { dir, child, listen, api, log, taken: Vec::new() };
        g.until("the API", || g.call("GET", "/v1/health", "").is_some_and(|a| a.contains("\"ok\":true")));
        g
    }

    fn setting(&self, line: &str) {
        let path = self.dir.join("conf");
        let text = std::fs::read_to_string(&path).unwrap();
        std::fs::write(&path, format!("{text}{line}\n")).unwrap();
    }

    fn call(&self, method: &str, path: &str, body: &str) -> Option<String> {
        let mut s = TcpStream::connect_timeout(&self.api, Duration::from_secs(1)).ok()?;
        s.set_read_timeout(Some(Duration::from_secs(20))).ok()?;
        write!(s, "{method} {path} HTTP/1.0\r\nAuthorization: Bearer {TOKEN}\r\nContent-Length: {}\r\n\r\n{body}", body.len()).ok()?;
        let mut out = String::new();
        s.read_to_string(&mut out).ok()?;
        Some(out).filter(|o| !o.is_empty())
    }

    fn said(&self, what: &str) -> Option<String> {
        self.log.lock().unwrap().iter().find(|l| l.contains(what)).cloned()
    }

    fn until(&self, what: &str, done: impl Fn() -> bool) {
        let started = Instant::now();
        while !done() {
            assert!(started.elapsed() < SOON, "{what}: {:#?}", self.log.lock().unwrap());
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    /// Signals the handover and waits until the old process says who serves.
    fn hand_over(&mut self) -> u32 {
        signal(self.child.id(), "-USR2");
        self.until("the handover", || self.said("handover: process ").is_some());
        let line = self.said("handover: process ").unwrap();
        let new: u32 = line.split("handover: process ").nth(1).unwrap().split(' ').next().unwrap().parse().unwrap();
        self.taken.push(new);
        new
    }

    /// How the first process ended, and after how long.
    fn ended(&mut self) -> (std::process::ExitStatus, Duration) {
        let started = Instant::now();
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                return (status, started.elapsed());
            }
            assert!(started.elapsed() < SOON, "the old gateway goes on: {:#?}", self.log.lock().unwrap());
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}

impl Drop for Gateway {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        for pid in &self.taken {
            let _ = Command::new("kill").args(["-KILL", &pid.to_string()]).stderr(Stdio::null()).status();
        }
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// A new process that cannot start after the store was closed for it is as
/// if it had never been: the old one has its store and its API again.
#[test]
fn a_new_process_that_fails_leaves_the_old_one_serving() {
    let mut g = Gateway::start("fails");
    // Read by the new process alone: an address somebody else listens on.
    let taken = TcpListener::bind("127.0.0.1:0").unwrap();
    g.setting(&format!("listen = {},{}", g.listen, taken.local_addr().unwrap()));
    // The API is asked all along: slow for a moment, never refused.
    let (stop, api, refused) = (Arc::new(AtomicBool::new(false)), g.api, Arc::new(AtomicUsize::new(0)));
    let asking = {
        let (stop, refused) = (stop.clone(), refused.clone());
        std::thread::spawn(move || {
            while !stop.load(Ordering::Relaxed) {
                if TcpStream::connect_timeout(&api, Duration::from_secs(5)).is_err() {
                    refused.fetch_add(1, Ordering::Relaxed);
                }
                std::thread::sleep(Duration::from_millis(5));
            }
        })
    };
    signal(g.child.id(), "-USR2");
    g.until("the refusal", || g.said("handover refused, still serving").is_some());
    stop.store(true, Ordering::Relaxed);
    asking.join().unwrap();
    assert!(g.child.try_wait().unwrap().is_none(), "the old process serves");
    TcpStream::connect(g.listen).expect("its clients' port");
    // Written to the store that was opened again.
    let put = g.call("PUT", "/v1/settings/retries", r#"{"value": "4"}"#).expect("the API answers");
    assert!(put.starts_with("HTTP/1.1 200"), "{put}");
    assert!(g.call("GET", "/v1/settings", "").unwrap().contains("retries"));
    assert_eq!(refused.load(Ordering::Relaxed), 0, "connections to the API refused");
    // And it can still hand over.
    g.setting(&format!("listen = {}", g.listen));
    g.hand_over();
    assert!(g.ended().0.success());
    assert!(g.call("GET", "/v1/settings", "").unwrap().contains("retries"));
}

/// What does not load is found before the store is asked for.
#[test]
fn a_configuration_that_does_not_load_costs_nothing() {
    let g = Gateway::start("checked");
    let check = |g: &Gateway| {
        Command::new(env!("CARGO_BIN_EXE_rasterizeddb_gateway"))
            .args(["--config", g.dir.join("conf").to_str().unwrap(), "--check-config"])
            .stderr(Stdio::null())
            .status()
            .unwrap()
    };
    assert!(check(&g).success(), "beside a gateway that runs on the same store");
    std::fs::write(g.dir.join("map"), "no map").unwrap();
    assert_eq!(check(&g).code(), Some(1));
    signal(g.child.id(), "-USR2");
    g.until("the refusal", || g.said("handover refused, still serving").is_some());
    assert!(g.call("GET", "/v1/settings", "").unwrap().starts_with("HTTP/1.1 200"));
    assert_eq!(g.log.lock().unwrap().iter().filter(|l| l.contains("configuration API on")).count(), 1, "the API never stopped");
}

/// While the old process drains, the new one says that it does not know the
/// whole; it is nobody's child but the system's; and when it dies, the old one
/// ends too, for the service to be started again.
#[test]
fn the_old_process_does_not_outlive_the_new_one() {
    let mut g = Gateway::start("dies");
    // Accepted by the old process and silent: waited for a few seconds.
    let waiting = TcpStream::connect(g.listen).unwrap();
    std::thread::sleep(Duration::from_millis(200));
    let old = g.child.id();
    let new = g.hand_over();
    if let Ok(stat) = std::fs::read_to_string(format!("/proc/{new}/stat")) {
        let parent: u32 = stat.rsplit(')').next().unwrap().split_whitespace().nth(1).unwrap().parse().unwrap();
        assert_ne!(parent, old, "the new process is the old one's child");
    }
    let hold = g.call("GET", "/v1/shards/0/hold", "").expect("the new process's API");
    assert!(hold.contains("\"busy\":1") && hold.contains("\"known\":false"), "{hold}");
    signal(new, "-KILL");
    let (status, after) = g.ended();
    assert!(!status.success(), "for the service manager to start it again");
    assert!(after < Duration::from_secs(3), "{after:?}");
    drop(waiting);
}

/// A process that stays answers for what it has, does what the new one is told,
/// and ends with it.
#[test]
fn a_process_that_stays_answers_the_new_one() {
    let mut g = Gateway::start_with("stays", "handover_linger_secs = 600");
    // Accepted by the old process and silent: it stays for a few seconds.
    let waiting = TcpStream::connect(g.listen).unwrap();
    std::thread::sleep(Duration::from_millis(200));
    let old = g.child.id();
    let new = g.hand_over();
    let ask = |g: &Gateway| g.call("GET", "/v1/handover", "").unwrap_or_default();
    g.until("its answers", || ask(&g).contains("\"known\":true"));
    let said = ask(&g);
    assert!(said.contains(&format!("\"pid\":{old}")) && said.contains(&format!("\"pid\":{new}")), "{said}");
    let hold = g.call("PUT", "/v1/shards/0/hold", r#"{"secs": 30}"#).unwrap();
    assert!(hold.contains("\"held\":true") && hold.contains("\"known\":true") && hold.contains("\"busy\":0"), "{hold}");
    signal(new, "-KILL");
    let (status, after) = g.ended();
    assert!(!status.success(), "for the service manager to start it again");
    assert!(after < Duration::from_secs(3), "{after:?}");
    drop(waiting);
}

/// A stop asked for while it drains is not another `drain_secs`.
#[test]
fn a_draining_gateway_stops_at_once_when_asked() {
    let mut g = Gateway::start("term");
    let waiting = TcpStream::connect(g.listen).unwrap();
    std::thread::sleep(Duration::from_millis(200));
    g.hand_over();
    signal(g.child.id(), "-TERM");
    let (status, after) = g.ended();
    assert!(status.success());
    assert!(after < Duration::from_secs(3), "{after:?}");
    drop(waiting);
    let hold = |g: &Gateway| g.call("GET", "/v1/shards/0/hold", "").unwrap();
    g.until("the truth about the old process", || !hold(&g).contains("old_process"));
    assert!(hold(&g).contains("\"busy\":0"));
}
