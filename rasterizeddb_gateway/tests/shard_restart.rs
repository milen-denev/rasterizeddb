//! A shard restarted under a gateway's clients is a pause, not an error
//! (`shard_down_wait_secs`, `shard_hold`, the engine's rshard stop drain).
//!
//! Needs the engine's binary: `RDB_CORE_BIN`, or `rasterizeddb_core` beside
//! this test's gateway binary (`cargo build -p rasterizeddb_core --bin
//! rasterizeddb_core`). Without one the tests say so and pass.

#![cfg(unix)]

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use rcgen::{BasicConstraints, CertificateParams, DnType, IsCa, Issuer, KeyPair};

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

fn core_bin() -> Option<PathBuf> {
    if let Some(p) = std::env::var_os("RDB_CORE_BIN") {
        return Some(PathBuf::from(p));
    }
    let beside = Path::new(env!("CARGO_BIN_EXE_rasterizeddb_gateway")).with_file_name("rasterizeddb_core");
    beside.exists().then_some(beside)
}

/// Until `server` listens on every one of `ports`; fails at once when it ends.
fn wait_ports(server: &mut Child, ports: &[u16], what: &str) {
    let deadline = Instant::now() + Duration::from_secs(120);
    for port in ports {
        while TcpStream::connect_timeout(&format!("127.0.0.1:{port}").parse().unwrap(), Duration::from_millis(200)).is_err() {
            if let Some(status) = server.try_wait().unwrap() {
                panic!("{what} ended before it listened on {port}: {status}");
            }
            assert!(Instant::now() < deadline, "{what} did not listen on {port}");
            std::thread::sleep(Duration::from_millis(50));
        }
    }
    // One that cannot have a port of its own may listen on the others for a
    // moment, and then ends.
    if let Some(status) = server.try_wait().unwrap() {
        panic!("{what} ended: {status}");
    }
}

fn http(addr: SocketAddr, method: &str, path: &str, token: &str, body: &str) -> String {
    let mut s = TcpStream::connect_timeout(&addr, Duration::from_secs(2)).expect("api");
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    write!(s, "{method} {path} HTTP/1.0\r\nAuthorization: Bearer {token}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}", body.len()).unwrap();
    let mut out = String::new();
    let _ = s.read_to_string(&mut out);
    out
}

struct Cluster {
    dir: PathBuf,
    core: PathBuf,
    shard: Option<Child>,
    gateway: Child,
    shard_port: u16,
    pg_port: u16,
    listen: u16,
    api: SocketAddr,
    token: String,
    /// A gateway that took over from the first.
    taken: Option<u32>,
}

impl Cluster {
    fn start(name: &str, core: PathBuf) -> Cluster {
        Cluster::start_with(name, core, &[])
    }

    /// With `extra` arguments for the gateway.
    fn start_with(name: &str, core: PathBuf, extra: &[&str]) -> Cluster {
        let dir = std::env::temp_dir().join(format!("rdb-gw-restart-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(dir.join("data")).unwrap();
        // A CA, and a certificate of it for each side of the link.
        let ca_key = KeyPair::generate().unwrap();
        let mut ca = CertificateParams::new(Vec::<String>::new()).unwrap();
        ca.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        ca.distinguished_name.push(DnType::CommonName, "restart-test-ca");
        std::fs::write(dir.join("ca.pem"), ca.self_signed(&ca_key).unwrap().pem()).unwrap();
        let issuer = Issuer::new(ca, ca_key);
        for who in ["shard", "gw"] {
            let key = KeyPair::generate().unwrap();
            let mut p = CertificateParams::new(vec!["127.0.0.1".to_string(), "localhost".to_string()]).unwrap();
            p.distinguished_name.push(DnType::CommonName, who);
            std::fs::write(dir.join(format!("{who}.pem")), p.signed_by(&key, &issuer).unwrap().pem()).unwrap();
            std::fs::write(dir.join(format!("{who}.key")), key.serialize_pem()).unwrap();
        }
        let (shard_port, pg_port, listen, api_port) = (free_port(), free_port(), free_port(), free_port());
        std::fs::write(
            dir.join("cluster.map"),
            format!("rasterizeddb shard map\nformat 1\ncluster {:032x}\nepoch 1\nroute_v 1\nshard 0 127.0.0.1:{shard_port}\nrange 0x0 0\n", 7),
        )
        .unwrap();
        let token = "restart-test-token".to_string();
        std::fs::write(dir.join("api.token"), &token).unwrap();
        let mut c = Cluster {
            gateway: Command::new("true").spawn().unwrap(),
            dir,
            core,
            shard: None,
            shard_port,
            pg_port,
            listen,
            api: format!("127.0.0.1:{api_port}").parse().unwrap(),
            token,
            taken: None,
        };
        c.start_shard();
        let d = &c.dir;
        let p = |f: &str| d.join(f).to_str().unwrap().to_string();
        c.gateway = Command::new(env!("CARGO_BIN_EXE_rasterizeddb_gateway"))
            .args(["--map", &p("cluster.map"), "--listen", &format!("127.0.0.1:{listen}"), "--workers", "2", "--fixed-shard", "0"])
            .args(["--shard-cert", &p("gw.pem"), "--shard-key", &p("gw.key")])
            .args(["--shard-down-wait-secs", "60", "--shard-hold", "on"])
            .args(["--api-listen", &c.api.to_string(), "--api-token-file", &p("api.token"), "--config-dir", &p("store")])
            .args(extra)
            .env_remove("NOTIFY_SOCKET")
            .env_remove("INVOCATION_ID")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("gateway");
        wait_ports(&mut c.gateway, &[listen, api_port], "the gateway");
        c
    }

    fn start_shard(&mut self) {
        let p = |f: &str| self.dir.join(f).to_str().unwrap().to_string();
        let child = Command::new(&self.core)
            .args(["--location", &p("data"), "--protocol", "pgwire", "--pg-addr", "127.0.0.1", "--pg-port", &self.pg_port.to_string(), "--pg-default-db", "postgres"])
            .args(["--role", "shard", "--cluster-map", &p("cluster.map"), "--shard-id", "0", "--cluster-id", "7"])
            .args(["--shard-listen", &format!("127.0.0.1:{}", self.shard_port), "--shard-cert", &p("shard.pem"), "--shard-key", &p("shard.key"), "--gateway-ca", &p("ca.pem")])
            .args(["--log-level", "warn"])
            .env("RASTERIZEDDB_PG_PASSWORD", "pw123456")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("the engine");
        wait_ports(self.shard.insert(child), &[self.shard_port, self.pg_port], "the shard");
    }

    /// SIGTERM, wait for the exit, start again.
    fn restart_shard(&mut self) {
        let mut child = self.shard.take().unwrap();
        assert!(Command::new("kill").args(["-TERM", &child.id().to_string()]).status().unwrap().success());
        child.wait().unwrap();
        self.start_shard();
    }

    /// SIGKILL, start again: what ran on it is cut off, not finished.
    fn crash_shard(&mut self) {
        let mut child = self.shard.take().unwrap();
        child.kill().unwrap();
        child.wait().unwrap();
        self.start_shard();
    }

    async fn client(&self) -> tokio_postgres::Client {
        let url = format!("host=127.0.0.1 port={} user=rasterized password=pw123456 dbname=postgres", self.listen);
        let (client, conn) = tokio_postgres::connect(&url, tokio_postgres::NoTls).await.expect("login through the gateway");
        tokio::spawn(conn);
        client
    }

    fn hold(&self, method: &str, body: &str) -> String {
        http(self.api, method, "/v1/shards/0/hold", &self.token, body)
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        let _ = self.gateway.kill();
        let _ = self.gateway.wait();
        if let Some(pid) = self.taken {
            let _ = Command::new("kill").args(["-KILL", &pid.to_string()]).stderr(Stdio::null()).status();
        }
        if let Some(mut s) = self.shard.take() {
            let _ = s.kill();
            let _ = s.wait();
        }
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// Writers that insert until told to stop; returns (rows acknowledged, errors).
fn writers(c: &Cluster, n: usize, stop: Arc<AtomicBool>, done: Arc<AtomicUsize>, errors: Arc<std::sync::Mutex<Vec<String>>>) -> Vec<tokio::task::JoinHandle<()>> {
    let mut tasks = Vec::new();
    for w in 0..n {
        let (stop, done, errors) = (stop.clone(), done.clone(), errors.clone());
        let url = format!("host=127.0.0.1 port={} user=rasterized password=pw123456 dbname=postgres", c.listen);
        tasks.push(tokio::spawn(async move {
            let (client, conn) = tokio_postgres::connect(&url, tokio_postgres::NoTls).await.expect("login");
            tokio::spawn(conn);
            let mut i = 0u64;
            while !stop.load(Ordering::Acquire) {
                i += 1;
                match client.simple_query(&format!("INSERT INTO restart_t (id, who) VALUES ({}, {w})", (w as u64 + 1) * 1_000_000 + i)).await {
                    Ok(_) => {
                        done.fetch_add(1, Ordering::AcqRel);
                    }
                    Err(e) => errors.lock().unwrap().push(format!("writer {w}, row {i}: {e:?}")),
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }));
    }
    tasks
}

async fn count(client: &tokio_postgres::Client) -> usize {
    let rows = client.simple_query("SELECT count(*) FROM restart_t").await.unwrap();
    rows.iter()
        .find_map(|m| match m {
            tokio_postgres::SimpleQueryMessage::Row(r) => r.get(0).map(|v| v.parse().unwrap()),
            _ => None,
        })
        .unwrap()
}

/// Nobody told the gateway: statements that find the shard stopping or
/// gone wait for it, those running when it stopped were answered.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unannounced_restart_fails_no_statement() {
    let Some(core) = core_bin() else {
        eprintln!("skipped: no rasterizeddb_core binary (set RDB_CORE_BIN)");
        return;
    };
    let mut c = Cluster::start("plain", core);
    let admin = c.client().await;
    admin.simple_query("CREATE TABLE restart_t (id BIGINT PRIMARY KEY, who INT)").await.unwrap();
    let (stop, done, errors) = (Arc::new(AtomicBool::new(false)), Arc::new(AtomicUsize::new(0)), Arc::new(std::sync::Mutex::new(Vec::new())));
    let tasks = writers(&c, 4, stop.clone(), done.clone(), errors.clone());
    for _ in 0..2 {
        tokio::time::sleep(Duration::from_millis(700)).await;
        tokio::task::block_in_place(|| c.restart_shard());
    }
    tokio::time::sleep(Duration::from_millis(700)).await;
    stop.store(true, Ordering::Release);
    for t in tasks {
        t.await.unwrap();
    }
    let errors = errors.lock().unwrap().clone();
    assert!(errors.is_empty(), "{} statements failed: {:?}", errors.len(), &errors[..errors.len().min(3)]);
    let acked = done.load(Ordering::Acquire);
    assert!(acked > 50, "the writers wrote: {acked}");
    assert_eq!(count(&admin).await, acked, "every acknowledged row, and none besides");
}

/// Announced: under a hold new work waits, a transaction that was open
/// finishes, and the shard is restarted when nothing runs on it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_held_restart_breaks_no_transaction() {
    let Some(core) = core_bin() else {
        eprintln!("skipped: no rasterizeddb_core binary (set RDB_CORE_BIN)");
        return;
    };
    let mut c = Cluster::start("held", core);
    let admin = c.client().await;
    admin.simple_query("CREATE TABLE restart_t (id BIGINT PRIMARY KEY, who INT)").await.unwrap();
    let (stop, done, errors) = (Arc::new(AtomicBool::new(false)), Arc::new(AtomicUsize::new(0)), Arc::new(std::sync::Mutex::new(Vec::new())));
    let tasks = writers(&c, 3, stop.clone(), done.clone(), errors.clone());
    // A transaction open across the start of the hold.
    let tx = c.client().await;
    tx.simple_query("BEGIN").await.unwrap();
    tx.simple_query("INSERT INTO restart_t (id, who) VALUES (1, 99)").await.unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    let held = c.hold("PUT", r#"{"secs": 60}"#);
    assert!(held.contains("\"held\":true"), "{held}");
    // It is what the hold waits for; the writers are waiting by now.
    tokio::time::sleep(Duration::from_millis(300)).await;
    let status = c.hold("GET", "");
    assert!(status.contains("\"busy\":1"), "the open transaction is the one busy session: {status}");
    assert!(status.contains("\"waiting\":3"), "the writers wait: {status}");
    tx.simple_query("INSERT INTO restart_t (id, who) VALUES (2, 99)").await.expect("a statement inside the transaction is not held");
    tx.simple_query("COMMIT").await.unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    while !c.hold("GET", "").contains("\"busy\":0") {
        assert!(Instant::now() < deadline, "busy did not reach 0: {}", c.hold("GET", ""));
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    tokio::task::block_in_place(|| c.restart_shard());
    let released = c.hold("DELETE", "");
    assert!(released.contains("\"held\":false"), "{released}");
    tokio::time::sleep(Duration::from_millis(500)).await;
    stop.store(true, Ordering::Release);
    for t in tasks {
        t.await.unwrap();
    }
    let errors = errors.lock().unwrap().clone();
    assert!(errors.is_empty(), "{} statements failed: {:?}", errors.len(), &errors[..errors.len().min(3)]);
    assert_eq!(count(&admin).await, done.load(Ordering::Acquire) + 2, "the writers' rows and the transaction's two");
}

/// A hold that ends by itself once the shard was restarted, renewed on the
/// way; and a transaction that would keep it waiting, ended by the operator.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_hold_ends_with_the_restart_and_an_old_transaction_can_be_ended() {
    let Some(core) = core_bin() else {
        eprintln!("skipped: no rasterizeddb_core binary (set RDB_CORE_BIN)");
        return;
    };
    let mut c = Cluster::start("until", core);
    let call = |c: &Cluster, path: &str, body: &str| http(c.api, "POST", path, &c.token, body);
    let admin = c.client().await;
    admin.simple_query("CREATE TABLE restart_t (id BIGINT PRIMARY KEY, who INT)").await.unwrap();
    let none = c.hold("PUT", r#"{"secs": 30, "renew": true}"#);
    assert!(none.contains("409") && c.hold("GET", "").contains("\"held\":false"), "no hold to renew: {none}");
    // One transaction left open, one begun just before it is ended.
    let old = c.client().await;
    old.simple_query("BEGIN").await.unwrap();
    old.simple_query("INSERT INTO restart_t (id, who) VALUES (1, 1)").await.unwrap();
    tokio::time::sleep(Duration::from_millis(2500)).await;
    let young = c.client().await;
    young.simple_query("BEGIN").await.unwrap();
    young.simple_query("INSERT INTO restart_t (id, who) VALUES (2, 2)").await.unwrap();
    let held = c.hold("PUT", r#"{"secs": 60, "until_restarted": true}"#);
    assert!(held.contains("\"until_restarted\":true") && held.contains("\"busy\":2"), "{held}");
    assert!(held.contains("\"role\":\"rasterized\""), "whose transactions it waits for: {held}");
    let ended = call(&c, "/v1/shards/0/end-transactions", r#"{"older_than_secs": 2}"#);
    assert!(ended.contains("\"ended\":1"), "{ended}");
    let gone = tokio::time::timeout(Duration::from_secs(10), async {
        while !old.is_closed() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    });
    gone.await.expect("the old one's session ends");
    young.simple_query("COMMIT").await.expect("the young one is left alone");
    let deadline = Instant::now() + Duration::from_secs(10);
    while !c.hold("GET", "").contains("\"busy\":0") {
        assert!(Instant::now() < deadline, "busy did not reach 0: {}", c.hold("GET", ""));
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(c.hold("PUT", r#"{"secs": 60, "renew": true}"#).contains("\"until_restarted\":true"));
    let waiting = {
        let writer = c.client().await;
        tokio::spawn(async move { writer.simple_query("INSERT INTO restart_t (id, who) VALUES (3, 3)").await.map(|_| ()) })
    };
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(!waiting.is_finished() && c.hold("GET", "").contains("\"held\":true"), "no restart yet, so the hold stands");
    tokio::task::block_in_place(|| c.restart_shard());
    // Nobody deletes it: it has most of its minute left.
    tokio::time::timeout(Duration::from_secs(15), waiting).await.expect("the hold ends with the restart").unwrap().expect("what waited runs");
    assert!(c.hold("GET", "").contains("\"held\":false"));
    assert_eq!(count(&admin).await, 2, "the ended transaction is rolled back");
}

/// A gateway is replaced and its sessions go on where they are: idle ones,
/// one in a transaction. What the new process is told holds for them, and they
/// end when it is told to end them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sessions_outlive_a_handover_of_their_gateway() {
    let Some(core) = core_bin() else {
        eprintln!("skipped: no rasterizeddb_core binary (set RDB_CORE_BIN)");
        return;
    };
    let mut c = Cluster::start("stays", core);
    let idle = c.client().await;
    idle.simple_query("CREATE TABLE restart_t (id BIGINT PRIMARY KEY, who INT)").await.unwrap();
    let open = c.client().await;
    open.simple_query("BEGIN").await.unwrap();
    open.simple_query("INSERT INTO restart_t (id, who) VALUES (1, 1)").await.unwrap();

    let first = c.gateway.id();
    assert!(Command::new("kill").args(["-USR2", &first.to_string()]).status().unwrap().success());
    // The API's connections wait in the queue while the processes change.
    let state = |c: &Cluster| http(c.api, "GET", "/v1/handover", &c.token, "");
    let deadline = Instant::now() + Duration::from_secs(60);
    while !state(&c).contains("\"known\":true") {
        assert!(Instant::now() < deadline, "no handover: {}", state(&c));
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let said = state(&c);
    assert!(said.contains(&format!("\"pid\":{first}")) && said.contains("\"sessions\":2"), "{said}");
    c.taken = said.split("\"pid\":").skip(1).filter_map(|p| p.split(|ch: char| !ch.is_ascii_digit()).next()?.parse().ok()).find(|p| *p != first);
    assert!(c.taken.is_some(), "{said}");

    // Longer than a drain leaves an idle session.
    tokio::time::sleep(Duration::from_secs(2)).await;
    idle.simple_query("INSERT INTO restart_t (id, who) VALUES (2, 2)").await.expect("an idle session stayed");
    open.simple_query("INSERT INTO restart_t (id, who) VALUES (3, 3)").await.expect("a transaction goes on");
    let new = c.client().await;
    new.simple_query("INSERT INTO restart_t (id, who) VALUES (4, 4)").await.expect("the new process serves");

    // A hold placed on the new process counts and stops the old one's.
    let held = c.hold("PUT", r#"{"secs": 60}"#);
    assert!(held.contains("\"busy\":1") && held.contains("\"known\":true"), "the open transaction: {held}");
    let waits = tokio::spawn(async move {
        let done = idle.simple_query("INSERT INTO restart_t (id, who) VALUES (5, 5)").await.map(|_| ());
        (idle, done)
    });
    open.simple_query("COMMIT").await.expect("a transaction is not held");
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let status = c.hold("GET", "");
        if status.contains("\"busy\":0") && status.contains("\"waiting\":1") {
            break;
        }
        assert!(Instant::now() < deadline, "{status}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(!waits.is_finished());
    c.hold("DELETE", "");
    let (idle, done) = tokio::time::timeout(Duration::from_secs(10), waits).await.expect("released on both").unwrap();
    done.expect("what waited runs");

    // Told to end: the sessions left are closed, and the process with them.
    let told = http(c.api, "POST", "/v1/handover/drain", &c.token, "{}");
    assert!(told.contains("200"), "{told}");
    let deadline = Instant::now() + Duration::from_secs(20);
    let status = loop {
        if let Some(status) = c.gateway.try_wait().unwrap() {
            break status;
        }
        assert!(Instant::now() < deadline, "the first process goes on: {}", state(&c));
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    assert!(status.success(), "{status}");
    assert!(idle.simple_query("SELECT 1").await.is_err() && open.simple_query("SELECT 1").await.is_err());
    let deadline = Instant::now() + Duration::from_secs(10);
    while !state(&c).contains("\"old_process\":null") {
        assert!(Instant::now() < deadline, "{}", state(&c));
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(count(&new).await, 5, "every row, once");
}

/// A connection logged in, to speak the protocol on by hand: a driver logs
/// in through a relay, which then keeps the gateway's end.
async fn raw(c: &Cluster) -> tokio::net::TcpStream {
    let relay = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = relay.local_addr().unwrap().port();
    let gateway = c.listen;
    let (over, mut is_over) = tokio::sync::oneshot::channel::<()>();
    let relayed = tokio::spawn(async move {
        let (mut client, _) = relay.accept().await.unwrap();
        let mut server = tokio::net::TcpStream::connect(("127.0.0.1", gateway)).await.unwrap();
        tokio::select! {
            _ = tokio::io::copy_bidirectional(&mut client, &mut server) => panic!("the login failed"),
            _ = &mut is_over => {}
        }
        server
    });
    let url = format!("host=127.0.0.1 port={port} user=rasterized password=pw123456 dbname=postgres");
    let (_client, _conn) = tokio_postgres::connect(&url, tokio_postgres::NoTls).await.expect("login through the relay");
    over.send(()).unwrap();
    relayed.await.unwrap()
}

fn msg(t: u8, body: &[u8]) -> Vec<u8> {
    let mut m = vec![t];
    m.extend_from_slice(&((body.len() + 4) as i32).to_be_bytes());
    m.extend_from_slice(body);
    m
}

fn simple(sql: &str) -> Vec<u8> {
    msg(b'Q', format!("{sql}\0").as_bytes())
}

/// Parse, Bind, Describe and Execute of `sql`, unnamed.
fn pbde(sql: &str) -> Vec<u8> {
    [
        msg(b'P', format!("\0{sql}\0\0\0").as_bytes()),
        msg(b'B', &[0; 8]),
        msg(b'D', b"P\0"),
        msg(b'E', &[0; 5]),
    ]
    .concat()
}

/// Sends `bytes`, and reads as many messages as `want` has types: exactly
/// those must come. The first column of the rows among them.
async fn ask(s: &mut tokio::net::TcpStream, bytes: &[u8], want: &str) -> Vec<String> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    s.write_all(bytes).await.unwrap();
    let (mut got, mut rows) = (String::new(), Vec::new());
    while got.len() < want.len() {
        let mut head = [0u8; 5];
        let read = tokio::time::timeout(Duration::from_secs(20), s.read_exact(&mut head)).await;
        assert!(matches!(read, Ok(Ok(_))), "wanted {want}, got {got} and then {read:?}");
        let mut body = vec![0u8; i32::from_be_bytes(head[1..5].try_into().unwrap()) as usize - 4];
        s.read_exact(&mut body).await.unwrap();
        // Notices and settings may come at any time.
        if matches!(head[0], b'N' | b'S') {
            assert!(!body.starts_with(b"rdb.session"), "between the shard and the gateway alone: {}", String::from_utf8_lossy(&body));
            continue;
        }
        if head[0] == b'D' {
            let len = i32::from_be_bytes(body[2..6].try_into().unwrap()) as usize;
            rows.push(String::from_utf8(body[6..6 + len].to_vec()).unwrap());
        }
        got.push(head[0] as char);
        assert!(want.starts_with(&got), "wanted {want}, got {got}: {}", String::from_utf8_lossy(&body));
    }
    rows
}

/// The connection is in step: a statement with an answer of its own gets
/// that one, and the table holds `rows` rows.
async fn sound(s: &mut tokio::net::TcpStream, own: u32, rows: &str) {
    assert_eq!(ask(s, &simple(&format!("SELECT {own}")), "TDCZ").await, [own.to_string()]);
    assert_eq!(ask(s, &simple("SELECT count(*) FROM flush_t"), "TDCZ").await, [rows]);
}

/// Every mix of Flush, Sync and simple queries is answered message for
/// message: what follows is never one answer behind.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn flushed_pipelines_are_answered_message_for_message() {
    let Some(core) = core_bin() else {
        eprintln!("skipped: no rasterizeddb_core binary (set RDB_CORE_BIN)");
        return;
    };
    let c = Cluster::start("flush", core);
    let mut s = raw(&c).await;
    let s = &mut s;
    let (sync, flush) = (msg(b'S', &[]), msg(b'H', &[]));
    ask(s, &simple("CREATE TABLE flush_t (id BIGINT PRIMARY KEY)"), "CZ").await;
    let insert = |id: u32| pbde(&format!("INSERT INTO flush_t VALUES ({id})"));
    // Fails at the gateway: nobody has prepared it.
    let unknown = || msg(b'B', b"\0nobody's\0\0\0\0\0\0\0");
    // A Flush behind the Sync, as libpq's pipelines send it.
    ask(s, &[insert(1), sync.clone(), flush.clone()].concat(), "12nCZ").await;
    sound(s, 101, "1").await;
    // Each statement flushed, one Sync at the end; two Syncs at once.
    ask(s, &[insert(2), flush.clone()].concat(), "12nC").await;
    ask(s, &[pbde("SELECT 7"), flush.clone()].concat(), "12TDC").await;
    ask(s, &[sync.clone(), sync.clone()].concat(), "ZZ").await;
    sound(s, 102, "2").await;
    // Prepared and described first, as asyncpg and the JDBC driver do.
    let named = [msg(b'P', b"st\0SELECT 8\0\0\0"), msg(b'D', b"Sst\0"), flush.clone()].concat();
    ask(s, &named, "1tT").await;
    ask(s, &[msg(b'B', b"\0st\0\0\0\0\0\0\0"), msg(b'E', &[0; 5]), sync.clone()].concat(), "2DCZ").await;
    // An error ends the answers up to the Sync, and what was flushed
    // before it is rolled back, whether the shard or the gateway found it.
    ask(s, &[insert(3), insert(4), flush.clone()].concat(), "12nC12nC").await;
    ask(s, &[insert(1), flush.clone()].concat(), "12nE").await;
    ask(s, &[insert(5), flush.clone(), simple("SELECT 1"), sync.clone()].concat(), "Z").await;
    ask(s, &[insert(3), insert(4), flush.clone(), unknown(), flush.clone(), sync.clone()].concat(), "12nC12nCEZ").await;
    sound(s, 103, "2").await;
    // One statement alone too, flushed and answered before the error.
    ask(s, &[insert(9), flush.clone()].concat(), "12nC").await;
    ask(s, &[unknown(), flush.clone(), sync.clone()].concat(), "EZ").await;
    sound(s, 107, "2").await;
    // And one a simple query follows is committed with it.
    ask(s, &simple("CREATE TABLE flush_u (id BIGINT PRIMARY KEY)"), "CZ").await;
    ask(s, &[pbde("INSERT INTO flush_u VALUES (1)"), flush.clone()].concat(), "12nC").await;
    assert_eq!(ask(s, &simple("SELECT count(*) FROM flush_u"), "TDCZ").await, ["1"]);
    // The status after a failed batch is the block's a flushed BEGIN opened.
    ask(s, &[pbde("BEGIN"), flush.clone()].concat(), "12nC").await;
    ask(s, &[unknown(), sync.clone()].concat(), "EZ").await;
    ask(s, &simple("ROLLBACK"), "CZ").await;
    sound(s, 108, "2").await;
    // A simple query behind statements nothing has flushed.
    ask(s, &[insert(6), simple("SELECT 9")].concat(), "12nCTDCZ").await;
    sound(s, 104, "3").await;
    // In a block: the status byte is the block's, and an error fails it.
    ask(s, &simple("BEGIN"), "CZ").await;
    ask(s, &[insert(7), flush.clone()].concat(), "12nC").await;
    ask(s, &[unknown(), flush.clone(), sync.clone()].concat(), "EZ").await;
    ask(s, &simple("ROLLBACK"), "CZ").await;
    sound(s, 105, "3").await;
    // A COPY started by an Execute, its end in the batch behind it.
    let copy = [msg(b'P', b"\0COPY flush_t FROM STDIN\0\0\0"), msg(b'B', &[0; 8]), msg(b'E', &[0; 5]), sync.clone()].concat();
    ask(s, &copy, "12G").await;
    ask(s, &[msg(b'd', b"8\n"), msg(b'c', &[]), sync.clone(), flush.clone()].concat(), "CZ").await;
    sound(s, 106, "4").await;
}

/// A write whose client sends it and closes at once is finished, and so is
/// the one sent after it; a query ends, and gives its place back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_is_finished_for_a_client_that_left() {
    use tokio::io::AsyncWriteExt;
    let Some(core) = core_bin() else {
        eprintln!("skipped: no rasterizeddb_core binary (set RDB_CORE_BIN)");
        return;
    };
    let c = Cluster::start("left", core);
    let admin = c.client().await;
    admin.simple_query("CREATE TABLE restart_t (id BIGINT PRIMARY KEY, who INT)").await.unwrap();
    let holder = c.client().await;
    holder.simple_query("BEGIN").await.unwrap();
    holder.simple_query("LOCK TABLE restart_t IN ACCESS EXCLUSIVE MODE").await.unwrap();
    let mut a = raw(&c).await;
    let insert = |id: u32| simple(&format!("INSERT INTO restart_t (id, who) VALUES ({id}, 1)"));
    a.write_all(&[insert(1), insert(2)].concat()).await.unwrap();
    drop(a);
    // The first waits for the lock until the gateway has seen that its
    // client is gone.
    tokio::time::sleep(Duration::from_secs(4)).await;
    holder.simple_query("COMMIT").await.unwrap();
    let mut b = raw(&c).await;
    b.write_all(&simple("SELECT pg_sleep(600)")).await.unwrap();
    drop(b);
    let until = Instant::now() + Duration::from_secs(30);
    while count(&admin).await < 2 {
        assert!(Instant::now() < until, "a write was lost with its client");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    loop {
        let rows = admin.simple_query("SELECT count(*) FROM pg_stat_activity WHERE state = 'active' AND query LIKE 'SELECT pg_sleep%'").await.unwrap();
        let running = rows.iter().any(|m| matches!(m, tokio_postgres::SimpleQueryMessage::Row(r) if r.get(0) != Some("0")));
        if !running {
            break;
        }
        assert!(Instant::now() < until, "the query runs on for nobody");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// What is sent right after LISTEN was answered is delivered.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_listen_is_in_force_when_it_is_answered() {
    let Some(core) = core_bin() else {
        eprintln!("skipped: no rasterizeddb_core binary (set RDB_CORE_BIN)");
        return;
    };
    let c = Cluster::start("listen", core);
    let b = c.client().await;
    let mut a = raw(&c).await;
    ask(&mut a, &simple("LISTEN jobs"), "CZ").await;
    for i in 0..20 {
        b.simple_query(&format!("NOTIFY jobs, 'm{i}'")).await.unwrap();
    }
    ask(&mut a, &[], &"A".repeat(20)).await;
}

/// Waits until so many sessions have what goes with the shard's restart.
async fn pinned_are(c: &Cluster, n: usize) {
    let deadline = Instant::now() + Duration::from_secs(10);
    let said = format!("\"pinned\":{n},");
    loop {
        let status = tokio::task::block_in_place(|| c.hold("GET", ""));
        if status.contains(&said) || status.contains(&said.replace(',', "}")) {
            return;
        }
        assert!(Instant::now() < deadline, "not {n}: {status}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// The session is told that what it had is gone, without asking for
/// anything, and its connection ends.
async fn told_of_its_loss(s: &mut tokio::net::TcpStream) {
    use tokio::io::AsyncReadExt;
    let mut rest = Vec::new();
    let read = tokio::time::timeout(Duration::from_secs(20), s.read_to_end(&mut rest)).await;
    assert!(matches!(read, Ok(Ok(_))), "not ended: {read:?}");
    let text = String::from_utf8_lossy(&rest);
    assert!(rest.first() == Some(&b'E') && text.contains("57P01") && text.contains("temporary tables and sequences, advisory locks and open cursors are gone"), "{text}");
}

/// After a restart a session is what it was, or its client is told.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_session_is_what_it_was_or_is_told_after_a_restart() {
    let Some(core) = core_bin() else {
        eprintln!("skipped: no rasterizeddb_core binary (set RDB_CORE_BIN)");
        return;
    };
    let mut c = Cluster::start("truth", core);
    let admin = c.client().await;
    admin.simple_query("CREATE TABLE restart_t (id BIGINT PRIMARY KEY, who INT)").await.unwrap();
    // Pooled connections, as a driver keeps them.
    let mut pooled = Vec::new();
    for _ in 0..8 {
        let mut s = raw(&c).await;
        ask(&mut s, &simple("SELECT 1"), "TDCZ").await;
        pooled.push(s);
    }
    let mut set = raw(&c).await;
    ask(&mut set, &simple("SELECT set_config('app.org', 'o''neil=7', false)"), "TDCZ").await;
    ask(&mut set, &simple("BEGIN"), "CZ").await;
    ask(&mut set, &simple("SET app.unit = 'kept'"), "CZ").await;
    ask(&mut set, &simple("COMMIT"), "CZ").await;
    ask(&mut set, &simple("PREPARE q (int) AS SELECT $1 + 1"), "CZ").await;
    ask(&mut set, &simple("PREPARE gone AS SELECT 1"), "CZ").await;
    ask(&mut set, &simple("DEALLOCATE gone"), "CZ").await;
    let mut temp = raw(&c).await;
    ask(&mut temp, &simple("CREATE TEMP TABLE tt (a INT)"), "CZ").await;
    let mut sequence = raw(&c).await;
    ask(&mut sequence, &simple("CREATE TEMP SEQUENCE ts"), "CZ").await;
    ask(&mut sequence, &simple("SELECT nextval('ts')"), "TDCZ").await;
    let mut lock = raw(&c).await;
    ask(&mut lock, &simple("SELECT pg_advisory_lock(7)"), "TDCZ").await;
    let mut cursor = raw(&c).await;
    ask(&mut cursor, &simple("BEGIN"), "CZ").await;
    ask(&mut cursor, &simple("DECLARE held CURSOR WITH HOLD FOR SELECT 1"), "CZ").await;
    ask(&mut cursor, &simple("COMMIT"), "CZ").await;
    // One that had such a thing and gave it back loses nothing.
    let mut dropped = raw(&c).await;
    ask(&mut dropped, &simple("CREATE TEMP TABLE td (a INT)"), "CZ").await;
    ask(&mut dropped, &simple("DROP TABLE td"), "CZ").await;
    ask(&mut dropped, &simple("CREATE TEMP SEQUENCE ts"), "CZ").await;
    ask(&mut dropped, &simple("DROP SEQUENCE ts"), "CZ").await;
    ask(&mut dropped, &simple("CREATE TEMP SEQUENCE ts"), "CZ").await;
    ask(&mut dropped, &simple("DISCARD TEMP"), "CZ").await;
    ask(&mut dropped, &simple("BEGIN"), "CZ").await;
    ask(&mut dropped, &simple("CREATE TEMP SEQUENCE ts"), "CZ").await;
    ask(&mut dropped, &simple("ROLLBACK"), "CZ").await;
    ask(&mut dropped, &simple("SELECT pg_advisory_lock(8)"), "TDCZ").await;
    ask(&mut dropped, &simple("SELECT pg_advisory_unlock(8)"), "TDCZ").await;

    // What a hold says of them: a report is taken in just after its answer.
    pinned_are(&c, 4).await;

    tokio::task::block_in_place(|| c.restart_shard());

    for s in [&mut temp, &mut sequence, &mut lock, &mut cursor] {
        told_of_its_loss(s).await;
    }
    // What Npgsql sends for the next user of a pooled connection.
    for (i, s) in pooled.iter_mut().enumerate() {
        let both = [simple("DISCARD ALL"), simple(&format!("INSERT INTO restart_t (id, who) VALUES ({i}, 1)"))].concat();
        ask(s, &both, "CZCZ").await;
    }
    assert_eq!(count(&admin).await, pooled.len(), "each row once");
    pinned_are(&c, 0).await;
    assert_eq!(ask(&mut set, &simple("SELECT current_setting('app.org')"), "TDCZ").await, ["o'neil=7"]);
    assert_eq!(ask(&mut set, &simple("SELECT current_setting('app.unit')"), "TDCZ").await, ["kept"]);
    assert_eq!(ask(&mut set, &simple("EXECUTE q(41)"), "TDCZ").await, ["42"]);
    ask(&mut set, &simple("EXECUTE gone"), "EZ").await;
    assert_eq!(ask(&mut dropped, &simple("SELECT 5"), "TDCZ").await, ["5"]);
    // Nothing of it outlives DISCARD ALL.
    ask(&mut set, &simple("DISCARD ALL"), "CZ").await;
    tokio::task::block_in_place(|| c.restart_shard());
    ask(&mut set, &simple("EXECUTE q(41)"), "EZ").await;
    assert_eq!(ask(&mut set, &simple("SELECT current_setting('app.org', true) IS NULL OR current_setting('app.org', true) = ''"), "TDCZ").await, ["t"]);
}

/// A COPY its shard went away under is answered once, and nothing of it is
/// there; the connection goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copy_that_lost_its_shard_is_refused_once() {
    let Some(core) = core_bin() else {
        eprintln!("skipped: no rasterizeddb_core binary (set RDB_CORE_BIN)");
        return;
    };
    let mut c = Cluster::start("copy", core);
    let admin = c.client().await;
    admin.simple_query("CREATE TABLE restart_t (id BIGINT PRIMARY KEY, who INT)").await.unwrap();
    let mut s = raw(&c).await;
    ask(&mut s, &simple("COPY restart_t FROM STDIN"), "G").await;
    ask(&mut s, &msg(b'd', b"1\t1\n"), "").await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    tokio::task::block_in_place(|| c.crash_shard());
    ask(&mut s, &[msg(b'd', b"2\t1\n"), msg(b'd', b"3\t1\n"), msg(b'c', &[])].concat(), "EZ").await;
    assert_eq!(ask(&mut s, &simple("SELECT 6"), "TDCZ").await, ["6"], "in step");
    assert_eq!(count(&admin).await, 0);
}

/// `session_state_lost = keep`: the session goes on without what it had.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_session_goes_on_without_its_state_when_told_to() {
    let Some(core) = core_bin() else {
        eprintln!("skipped: no rasterizeddb_core binary (set RDB_CORE_BIN)");
        return;
    };
    let mut c = Cluster::start_with("keep", core, &["--session-state-lost", "keep"]);
    let mut s = raw(&c).await;
    ask(&mut s, &simple("CREATE TEMP TABLE tt (a INT)"), "CZ").await;
    let status = c.hold("GET", "");
    assert!(status.contains("\"pinned\":null"), "nobody asks: {status}");
    tokio::task::block_in_place(|| c.restart_shard());
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(ask(&mut s, &simple("SELECT 7"), "TDCZ").await, ["7"]);
    ask(&mut s, &simple("SELECT * FROM tt"), "EZ").await;
}

/// The native front end keeps to the same.
#[cfg(feature = "native")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_native_session_is_what_it_was_or_ends_after_a_restart() {
    let Some(core) = core_bin() else {
        eprintln!("skipped: no rasterizeddb_core binary (set RDB_CORE_BIN)");
        return;
    };
    let port = free_port();
    let listen = format!("127.0.0.1:{port}");
    let native = ["--auth", "trust", "--native-listen", &listen, "--native-role", "rasterized", "--native-database", "postgres"];
    let mut c = Cluster::start_with("native", core, &native);
    wait_ports(&mut c.gateway, &[port], "the gateway's native front end");
    async fn connect(addr: &str) -> rastcp::client::TcpClient {
        rastcp::client::TcpClientBuilder::new(addr)
            .trust(rastcp::tls::Trust::AcceptAny)
            .reconnect_when_idle_closed(false)
            .timeout(Duration::from_secs(60))
            .build()
            .await
            .expect("a native connection")
    }
    async fn run(s: &mut rastcp::client::TcpClient, sql: &str) -> String {
        let answer = s.send(format!("\x01SIMPLE;{sql}").into_bytes()).await.expect("an answer");
        assert_ne!(answer.first(), Some(&3), "{sql}: {}", String::from_utf8_lossy(&answer));
        String::from_utf8_lossy(&answer).into_owned()
    }
    let (mut set, mut temp) = (connect(&listen).await, connect(&listen).await);
    run(&mut set, "SELECT set_config('app.org', 'org-4711', false)").await;
    run(&mut temp, "CREATE TEMP TABLE tt (a INT)").await;
    let mut sequence = connect(&listen).await;
    run(&mut sequence, "CREATE TEMP SEQUENCE ts").await;
    let mut told = connect(&listen).await;
    let answer = told.send(b"\x01NOTICES;".to_vec()).await.expect("an answer");
    assert!(String::from_utf8_lossy(&answer).contains("rdb.refusals"), "{answer:?}");
    // Its notice stands in front of the answer (answer 5).
    let noticed = async |s: &mut rastcp::client::TcpClient| s.send(b"DROP TABLE IF EXISTS nothere".to_vec()).await.expect("an answer").first() == Some(&5);
    assert!(noticed(&mut told).await);
    pinned_are(&c, 2).await;
    tokio::task::block_in_place(|| c.restart_shard());
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(run(&mut set, "SELECT current_setting('app.org')").await.contains("org-4711"));
    assert!(noticed(&mut told).await, "asked for again");
    // Closed when idle; at the latest its next request says why.
    for (s, sql) in [(&mut temp, "SELECT * FROM tt"), (&mut sequence, "SELECT nextval('ts')")] {
        if let Ok(answer) = s.send(format!("\x01SIMPLE;{sql}").into_bytes()).await {
            let text = String::from_utf8_lossy(&answer);
            assert!(answer.first() == Some(&3) && text.contains("57P01"), "{text}");
        }
    }
}
