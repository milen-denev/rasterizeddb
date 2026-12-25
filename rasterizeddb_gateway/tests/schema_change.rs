//! A shard's schema changes under gateways that have already routed the
//! statements: DDL sent to the shards directly, through another session of
//! the same gateway, and through another gateway. Every statement after it
//! runs, and is described, as the shards' tables are now.
//!
//! Two shards and two gateways of real processes. Needs the engine's binary:
//! `RDB_CORE_BIN`, or `rasterizeddb_core` beside this test's gateway binary;
//! without one the tests say so and pass. Build it with `sharding_2pc`, as
//! the releases are: writes of a reference table through a gateway are only
//! tested on such a one. `RDB_GATEWAY_BIN` runs another gateway (an older
//! one, against a newer shard: one before 1.2.10 does not tell the shard that
//! its client named it, and DDL over a spread table's rows is refused then).
//!
//! And what every shard runs on its own rows alone: DDL, VACUUM, TRUNCATE. And
//! that no schema change reaches one of them alone, in a move of rows too.

#![cfg(unix)]

use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use rasterizeddb_router::KeyFamily;
use rasterizeddb_router::key::{KeyValue, shard_block};
use rcgen::{BasicConstraints, CertificateParams, DnType, IsCa, Issuer, KeyPair};
use tokio_postgres::{Client, SimpleQueryMessage};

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

fn gateway_bin() -> PathBuf {
    std::env::var_os("RDB_GATEWAY_BIN").map_or_else(|| PathBuf::from(env!("CARGO_BIN_EXE_rasterizeddb_gateway")), PathBuf::from)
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

async fn connect(port: u16) -> Client {
    connect_to(port, "postgres").await
}

async fn connect_to(port: u16, database: &str) -> Client {
    let url = format!("host=127.0.0.1 port={port} user=rasterized password=pw123456 dbname={database}");
    let (client, conn) = tokio_postgres::connect(&url, tokio_postgres::NoTls).await.expect("login");
    tokio::spawn(conn);
    client
}

/// The shard an integer key lives on: the lower half of the blocks is shard
/// 0's.
fn shard_of(key: i64) -> usize {
    (shard_block(KeyValue::Int(key as i128), KeyFamily::Integer).unwrap() >> 47) as usize
}

struct Cluster {
    dir: PathBuf,
    procs: Vec<Child>,
    /// The shards' own pgwire ports, and the gateways'.
    shards: [u16; 2],
    gateways: [u16; 2],
}

impl Cluster {
    fn start(name: &str, core: &Path) -> Cluster {
        // Several tests may start one of the same name at once.
        static STARTED: AtomicUsize = AtomicUsize::new(0);
        let n = STARTED.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!("rdb-gw-schema-{name}-{}-{n}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let ca_key = KeyPair::generate().unwrap();
        let mut ca = CertificateParams::new(Vec::<String>::new()).unwrap();
        ca.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        ca.distinguished_name.push(DnType::CommonName, "schema-test-ca");
        std::fs::write(dir.join("ca.pem"), ca.self_signed(&ca_key).unwrap().pem()).unwrap();
        let issuer = Issuer::new(ca, ca_key);
        for who in ["shard", "gw"] {
            let key = KeyPair::generate().unwrap();
            let mut p = CertificateParams::new(vec!["127.0.0.1".to_string(), "localhost".to_string()]).unwrap();
            p.distinguished_name.push(DnType::CommonName, who);
            std::fs::write(dir.join(format!("{who}.pem")), p.signed_by(&key, &issuer).unwrap().pem()).unwrap();
            std::fs::write(dir.join(format!("{who}.key")), key.serialize_pem()).unwrap();
        }
        let links = [free_port(), free_port()];
        let (shards, gateways) = ([free_port(), free_port()], [free_port(), free_port()]);
        std::fs::write(
            dir.join("cluster.map"),
            format!(
                "rasterizeddb shard map\nformat 1\ncluster {:032x}\nepoch 1\nroute_v 1\nshard 0 127.0.0.1:{}\nshard 1 127.0.0.1:{}\nrange 0x0 0\nrange 0x800000000000 1\n",
                7, links[0], links[1]
            ),
        )
        .unwrap();
        let mut c = Cluster { dir, procs: Vec::new(), shards, gateways };
        let d = c.dir.clone();
        let p = |f: &str| d.join(f).to_str().unwrap().to_string();
        for n in 0..2 {
            let child = Command::new(core)
                .args(["--location", &p(&format!("s{n}")), "--protocol", "pgwire", "--pg-addr", "127.0.0.1", "--pg-port", &shards[n].to_string(), "--pg-default-db", "postgres"])
                // The tests' own connections to a shard's port are plain,
                // which a server refuses unless told otherwise.
                .args(["--pg-tls", "prefer"])
                .args(["--role", "shard", "--cluster-map", &p("cluster.map"), "--shard-id", &n.to_string(), "--cluster-id", "7"])
                .args(["--shard-listen", &format!("127.0.0.1:{}", links[n]), "--shard-cert", &p("shard.pem"), "--shard-key", &p("shard.key")])
                .args(["--gateway-ca", &p("ca.pem"), "--peer-ca", &p("ca.pem"), "--log-level", "warn"])
                .env("RASTERIZEDDB_PG_PASSWORD", "pw123456")
                .env_remove("NOTIFY_SOCKET")
                .stdout(Stdio::null())
                .stderr(std::fs::File::create(p(&format!("s{n}.log"))).unwrap())
                .spawn()
                .expect("the engine");
            c.procs.push(child);
        }
        for n in 0..2 {
            wait_ports(&mut c.procs[n], &[links[n], shards[n]], "a shard");
        }
        for (n, port) in gateways.iter().enumerate() {
            let conf = p(&format!("gw{n}.conf"));
            std::fs::write(
                &conf,
                format!(
                    "listen = 127.0.0.1:{port}\nworkers = 2\nmap = {}\nhome_shard = 0\ngateway_name = gw{n}\nshard_trust = ca:{}\nshard_cert = {}\nshard_key = {}\nauth = scram\nunrouted = fan_out\ntwo_phase = on\nsession_pool = 4\n",
                    p("cluster.map"), p("ca.pem"), p("gw.pem"), p("gw.key")
                ),
            )
            .unwrap();
            let child = Command::new(gateway_bin())
                .args(["--config", &conf])
                .env_remove("NOTIFY_SOCKET")
                .stdout(Stdio::null())
                .stderr(std::fs::File::create(p(&format!("gw{n}.log"))).unwrap())
                .spawn()
                .expect("the gateway");
            c.procs.push(child);
            wait_ports(c.procs.last_mut().unwrap(), &[*port], "a gateway");
        }
        c
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        for p in self.procs.iter_mut().rev() {
            let _ = p.kill();
            let _ = p.wait();
        }
        if std::env::var_os("RDB_KEEP_TEST_DIR").is_none() {
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }
}

/// How the DDL reaches the shards.
#[derive(Clone, Copy, Debug)]
enum Way {
    /// On each shard's own port, the home shard last.
    Direct,
    /// Through the gateway the readers use, on a session sent to each shard
    /// by its route key.
    SameGateway,
    /// The same through the other gateway.
    OtherGateway,
}

struct Run {
    cluster: Cluster,
    way: Way,
    ddl: Vec<Client>,
    problems: Vec<String>,
}

fn text(e: &tokio_postgres::Error) -> String {
    e.as_db_error().map_or_else(|| e.to_string(), |d| format!("{} {}", d.code().code(), d.message()))
}

/// Rows as `a|b;c|d`, or `ERROR <sqlstate> …`.
async fn simple(c: &Client, sql: &str) -> String {
    match c.simple_query(sql).await {
        Err(e) => format!("ERROR {}", text(&e)),
        Ok(ms) => ms
            .iter()
            .filter_map(|m| match m {
                SimpleQueryMessage::Row(r) => Some((0..r.len()).map(|i| r.get(i).unwrap_or("NULL").to_string()).collect::<Vec<_>>().join("|")),
                _ => None,
            })
            .collect::<Vec<_>>()
            .join(";"),
    }
}

/// Whether the shards' server can prepare a transaction, which a write to
/// more than one shard needs: one built without `sharding_2pc` answers 42601.
async fn prepares(shard: u16) -> bool {
    !simple(&connect(shard).await, "ROLLBACK PREPARED 'none'").await.starts_with("ERROR 42601")
}

/// The result columns of a statement prepared now, as `name:type`.
async fn described(c: &Client, sql: &str) -> String {
    match c.prepare(sql).await {
        Err(e) => format!("ERROR {}", text(&e)),
        Ok(s) => s.columns().iter().map(|c| format!("{}:{}", c.name(), c.type_())).collect::<Vec<_>>().join(","),
    }
}

impl Run {
    async fn new(way: Way, core: &Path) -> Run {
        let cluster = tokio::task::block_in_place(|| Cluster::start(&format!("{way:?}"), core));
        let ddl = match way {
            Way::Direct => vec![connect(cluster.shards[1]).await, connect(cluster.shards[0]).await],
            Way::SameGateway | Way::OtherGateway => {
                let port = cluster.gateways[matches!(way, Way::OtherGateway) as usize];
                let mut v = Vec::new();
                for shard in [1, 0] {
                    let c = connect(port).await;
                    let key = (1i64..).find(|k| shard_of(*k) == shard).unwrap();
                    c.simple_query(&format!("SET rdb.route_key = {key}")).await.unwrap();
                    v.push(c);
                }
                v
            }
        };
        Run { cluster, way, ddl, problems: Vec::new() }
    }

    /// `sql` on every shard.
    async fn ddl(&self, sql: &str) {
        for c in &self.ddl {
            c.simple_query(sql).await.unwrap_or_else(|e| panic!("{:?}: {sql}: {}", self.way, text(&e)));
        }
    }

    /// `sql` on the home shard alone (a global table's DDL).
    async fn ddl_home(&self, sql: &str) {
        self.ddl[1].simple_query(sql).await.unwrap_or_else(|e| panic!("{:?}: {sql}: {}", self.way, text(&e)));
    }

    fn check(&mut self, what: &str, got: String, want: &str) {
        if got != want {
            self.problems.push(format!("{:?}: {what}: got {got:?}, want {want:?}", self.way));
        }
    }

    /// Rows each shard holds itself (`rdb.shard_part`).
    async fn held(&self, sql: &str) -> Vec<String> {
        let mut out = Vec::new();
        for p in self.cluster.shards {
            let c = connect(p).await;
            let _ = c.simple_query("SET rdb.shard_part = on").await;
            out.push(simple(&c, sql).await);
        }
        out
    }
}

/// Every change of the matrix on one cluster, each table warmed first on two
/// sessions of the first gateway (two, so more than one worker holds its
/// templates).
async fn matrix(way: Way) {
    let Some(core) = core_bin() else {
        eprintln!("skipped: no rasterizeddb_core binary (set RDB_CORE_BIN)");
        return;
    };
    let mut r = Run::new(way, &core).await;
    let readers = [connect(r.cluster.gateways[0]).await, connect(r.cluster.gateways[0]).await];
    let sharded = |t: &str| format!("CREATE TABLE {t} (id BIGINT PRIMARY KEY, v BIGINT) PARTITION BY HASH (id)");
    let keys: Vec<i64> = (1..=8).collect();
    assert!(keys.iter().any(|k| shard_of(*k) == 0) && keys.iter().any(|k| shard_of(*k) == 1));

    // ADD COLUMN, DROP COLUMN, a type change.
    for t in ["c_add", "c_drop", "c_type"] {
        r.ddl(&sharded(t)).await;
        for k in &keys {
            readers[0].simple_query(&format!("INSERT INTO {t} (id, v) VALUES ({k}, {k}0)")).await.unwrap();
        }
        for c in &readers {
            for k in &keys {
                assert_eq!(simple(c, &format!("SELECT * FROM {t} WHERE id = {k}")).await, format!("{k}|{k}0"));
            }
            assert_eq!(described(c, &format!("SELECT * FROM {t} WHERE id = $1")).await, "id:int8,v:int8");
            assert_eq!(simple(c, &format!("SELECT count(*) FROM {t}")).await, "8");
        }
    }
    r.ddl("ALTER TABLE c_add ADD COLUMN w TEXT DEFAULT 'x'").await;
    r.ddl("ALTER TABLE c_drop DROP COLUMN v").await;
    r.ddl("ALTER TABLE c_type ALTER COLUMN v TYPE TEXT").await;
    for (i, c) in readers.iter().enumerate() {
        for k in &keys {
            let got = simple(c, &format!("SELECT * FROM c_add WHERE id = {k}")).await;
            r.check(&format!("ADD COLUMN, reader {i}, key {k}"), got, &format!("{k}|{k}0|x"));
            let got = simple(c, &format!("SELECT * FROM c_drop WHERE id = {k}")).await;
            r.check(&format!("DROP COLUMN, reader {i}, key {k}"), got, &format!("{k}"));
            let got = simple(c, &format!("SELECT * FROM c_type WHERE id = {k}")).await;
            r.check(&format!("type change, reader {i}, key {k}"), got, &format!("{k}|{k}0"));
        }
        for (t, want) in [("c_add", "id:int8,v:int8,w:text"), ("c_drop", "id:int8"), ("c_type", "id:int8,v:text")] {
            let got = described(c, &format!("SELECT * FROM {t} WHERE id = $1")).await;
            r.check(&format!("Describe of {t}, reader {i}"), got, want);
        }
    }

    // The shard key changed: dropped, and created again keyed by the other
    // column.
    let two = |t: &str, key: &str| format!("CREATE TABLE {t} (a BIGINT NOT NULL, b BIGINT NOT NULL, v BIGINT, PRIMARY KEY (a, b)) PARTITION BY HASH ({key})");
    r.ddl(&two("rekeyed", "a")).await;
    // Pairs whose two values live on different shards.
    let pairs: Vec<(i64, i64)> = (1..=40).map(|a| (a, 1000 + a)).filter(|(a, b)| shard_of(*a) != shard_of(*b)).take(6).collect();
    assert_eq!(pairs.len(), 6);
    let mut inserts = Vec::new();
    for c in &readers {
        inserts.push(c.prepare("INSERT INTO rekeyed (a, b, v) VALUES ($1, $2, $3)").await.unwrap());
        for (a, b) in &pairs {
            assert_eq!(simple(c, &format!("SELECT v FROM rekeyed WHERE a = {a} AND b = {b}")).await, "");
        }
    }
    readers[0].execute(&inserts[0], &[&pairs[0].0, &pairs[0].1, &0i64]).await.unwrap();
    r.ddl("DROP TABLE rekeyed").await;
    r.ddl(&two("rekeyed", "b")).await;
    for (n, (a, b)) in pairs.iter().enumerate() {
        let i = n % 2;
        let got = match readers[i].execute(&inserts[i], &[a, b, &7i64]).await {
            Ok(n) => n.to_string(),
            Err(e) => format!("ERROR {}", text(&e)),
        };
        r.check(&format!("shard key changed: prepared INSERT ({a}, {b}), reader {i}"), got, "1");
        let got = simple(&readers[1 - i], &format!("SELECT v FROM rekeyed WHERE a = {a} AND b = {b}")).await;
        r.check(&format!("shard key changed: read ({a}, {b})"), got, "7");
    }
    let got = simple(&readers[0], "SELECT count(*) FROM rekeyed").await;
    r.check("shard key changed: count", got, "6");

    // Sharded, then a reference table (every shard a whole copy): a stale
    // fan-out counts each row once per shard, a stale key writes to one.
    r.ddl(&sharded("to_ref")).await;
    for c in &readers {
        for k in &keys {
            simple(c, &format!("SELECT v FROM to_ref WHERE id = {k}")).await;
        }
        simple(c, "SELECT count(*) FROM to_ref").await;
        simple(c, "SELECT id FROM to_ref").await;
    }
    readers[0].simple_query("INSERT INTO to_ref (id, v) VALUES (1, 1)").await.unwrap();
    r.ddl("DROP TABLE to_ref").await;
    r.ddl("CREATE TABLE to_ref (id BIGINT PRIMARY KEY, v BIGINT)").await;
    r.ddl("SHARD REFERENCE TABLE to_ref").await;
    let prepares = prepares(r.cluster.shards[0]).await;
    for (i, c) in readers.iter().enumerate() {
        let row = format!("INSERT INTO to_ref (id, v) VALUES ({0}, {0})", i + 1);
        let got = simple(c, &row).await;
        if prepares {
            r.check(&format!("sharded to reference: INSERT, reader {i}"), got, "");
            continue;
        }
        // Refused whole by a server that cannot prepare: written on each
        // shard, so that the reads below are checked there too.
        r.check(&format!("sharded to reference: INSERT, reader {i}"), got.chars().take(11).collect(), "ERROR 42601");
        for port in r.cluster.shards {
            connect(port).await.simple_query(&row).await.unwrap();
        }
    }
    let held = r.held("SELECT count(*) FROM to_ref").await.join(",");
    r.check("sharded to reference: rows each shard holds", held, "2,2");
    for (i, c) in readers.iter().enumerate() {
        let got = simple(c, "SELECT count(*) FROM to_ref").await;
        r.check(&format!("sharded to reference: count, reader {i}"), got, "2");
        let got = simple(c, "SELECT id FROM to_ref").await;
        r.check(&format!("sharded to reference: rows, reader {i}"), got, "1;2");
    }

    // A sharded table renamed away, and a global one (home shard) in its
    // place.
    r.ddl(&sharded("moved")).await;
    for c in &readers {
        for k in &keys {
            simple(c, &format!("SELECT v FROM moved WHERE id = {k}")).await;
        }
        simple(c, "SELECT count(*) FROM moved").await;
        described(c, "SELECT * FROM moved WHERE id = $1").await;
    }
    for k in &keys {
        readers[0].simple_query(&format!("INSERT INTO moved (id, v) VALUES ({k}, 1)")).await.unwrap();
    }
    r.ddl("ALTER TABLE moved RENAME TO moved_away").await;
    r.ddl_home("CREATE TABLE moved (id BIGINT PRIMARY KEY, v TEXT)").await;
    for (i, c) in readers.iter().enumerate() {
        let got = described(c, "SELECT * FROM moved WHERE id = $1").await;
        r.check(&format!("renamed away, a global table in its place: Describe, reader {i}"), got, "id:int8,v:text");
        for k in keys.iter().filter(|k| (**k % 2) as usize == i) {
            let got = simple(c, &format!("INSERT INTO moved (id, v) VALUES ({k}, 'g')")).await;
            r.check(&format!("renamed away: INSERT {k}, reader {i}"), got, "");
        }
    }
    for (i, c) in readers.iter().enumerate() {
        let got = simple(c, "SELECT count(*) FROM moved").await;
        r.check(&format!("renamed away: count, reader {i}"), got, "8");
        for k in &keys {
            let got = simple(c, &format!("SELECT v FROM moved WHERE id = {k}")).await;
            r.check(&format!("renamed away: read {k}, reader {i}"), got, "g");
        }
        let got = simple(c, "SELECT count(*) FROM moved_away").await;
        r.check(&format!("renamed away: the table under its new name, reader {i}"), got, "8");
    }

    // A global table, then a sharded one of its name.
    r.ddl_home("CREATE TABLE spread (id BIGINT PRIMARY KEY, v BIGINT)").await;
    for c in &readers {
        for k in &keys {
            simple(c, &format!("SELECT v FROM spread WHERE id = {k}")).await;
        }
        simple(c, "SELECT count(*) FROM spread").await;
        described(c, "SELECT * FROM spread WHERE id = $1").await;
    }
    r.ddl_home("DROP TABLE spread").await;
    r.ddl(&sharded("spread")).await;
    for k in &keys {
        let i = (*k % 2) as usize;
        let got = simple(&readers[i], &format!("INSERT INTO spread (id, v) VALUES ({k}, {k})")).await;
        r.check(&format!("global to sharded: INSERT {k}, reader {i}"), got, "");
    }
    for (i, c) in readers.iter().enumerate() {
        for k in &keys {
            let got = simple(c, &format!("SELECT v FROM spread WHERE id = {k}")).await;
            r.check(&format!("global to sharded: read {k}, reader {i}"), got, &k.to_string());
        }
        let got = simple(c, "SELECT count(*) FROM spread").await;
        r.check(&format!("global to sharded: count, reader {i}"), got, "8");
    }

    let shown = r.problems.join("\n  ");
    assert!(r.problems.is_empty(), "{} stale answers:\n  {shown}", r.problems.len());
}

/// The statements every shard runs on its own rows, on a table with rows on
/// both shards. Each was refused with RDB02, as a client's statement over
/// all rows is on one shard, and that one still is.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_shard_runs_a_schema_change_on_its_own_rows() {
    let Some(core) = core_bin() else {
        eprintln!("skipped: no rasterizeddb_core binary (set RDB_CORE_BIN)");
        return;
    };
    let mut r = Run::new(Way::Direct, &core).await;
    let reader = connect(r.cluster.gateways[0]).await;
    let keys: Vec<i64> = (1..=8).collect();
    assert!(keys.iter().any(|k| shard_of(*k) == 0) && keys.iter().any(|k| shard_of(*k) == 1));
    for t in ["parent", "part"] {
        r.ddl(&format!("CREATE TABLE {t} (id BIGINT PRIMARY KEY, v BIGINT, n BIGINT NOT NULL) PARTITION BY HASH (id)")).await;
        for k in &keys {
            reader.simple_query(&format!("INSERT INTO {t} (id, v, n) VALUES ({k}, {k}0, 1)")).await.unwrap();
        }
    }
    // One that a shard's rows break is refused there, whole.
    for (sql, want) in [
        ("ALTER TABLE part ADD CONSTRAINT small CHECK (v < 0)", "23514"),
        ("ALTER TABLE part ADD COLUMN w BIGINT NOT NULL", "23502"),
    ] {
        for i in 0..2 {
            let got = simple(&r.ddl[i], sql).await;
            r.check(&format!("{sql}, connection {i}"), got.chars().skip(6).take(5).collect(), want);
        }
    }
    for sql in [
        "ALTER TABLE part ALTER COLUMN v SET NOT NULL",
        "ALTER TABLE part ALTER COLUMN n DROP NOT NULL",
        "ALTER TABLE part ADD CONSTRAINT positive CHECK (v > 0)",
        "ALTER TABLE part ADD CONSTRAINT both_once UNIQUE (id, v)",
        "ALTER TABLE part ADD CONSTRAINT to_parent FOREIGN KEY (id) REFERENCES parent (id)",
        "CREATE UNIQUE INDEX part_once ON part (id, n)",
        "CREATE INDEX part_n ON part (n)",
        "ALTER TABLE part ADD COLUMN w INT NOT NULL DEFAULT 4",
        "ALTER TABLE part ADD COLUMN made BIGINT GENERATED ALWAYS AS (v * 2) STORED",
        "ALTER TABLE part ADD COLUMN num BIGSERIAL",
        "ALTER TABLE part ALTER COLUMN n TYPE INT USING (n + 1)::int",
        "VACUUM part",
        "VACUUM FULL part",
        "ANALYZE part",
        "REINDEX TABLE part",
    ] {
        for i in 0..2 {
            let got = simple(&r.ddl[i], sql).await;
            r.check(&format!("{sql}, connection {i}"), got, "");
        }
    }
    let want = keys.iter().map(|k| format!("{k}|{k}0|2|4|{}", k * 20)).collect::<Vec<_>>().join(";");
    let got = simple(&reader, "SELECT id, v, n, w, made FROM part ORDER BY id").await;
    r.check("the rows after the changes", got, &want);
    let numbered = simple(&reader, "SELECT num FROM part").await;
    let distinct: std::collections::HashSet<&str> = numbered.split(';').collect();
    r.check("the numbers of a serial column added", distinct.len().to_string(), "8");

    // A client's statement on one shard would leave out the other's rows.
    for sql in ["SELECT count(*) FROM part", "UPDATE part SET v = 1", "DELETE FROM part", "CREATE TABLE copied AS SELECT * FROM part"] {
        for i in 0..2 {
            let got = simple(&r.ddl[i], sql).await;
            r.check(&format!("{sql}, connection {i}"), got.chars().take(11).collect(), "ERROR RDB02");
        }
    }

    // Nor does one that a gateway sends to a shard of its own choice, as a
    // DO block, a function call or several statements in one Query: done there
    // alone, the other shard would keep its rows, or its schema.
    r.ddl("CREATE FUNCTION empty_part() RETURNS INT LANGUAGE plpgsql AS $$ BEGIN TRUNCATE part; RETURN 1; END $$").await;
    let before = simple(&reader, "SELECT * FROM part ORDER BY id").await;
    let unasked = [
        "BEGIN; TRUNCATE part; COMMIT",
        "BEGIN; ALTER TABLE part ALTER COLUMN n SET NOT NULL; COMMIT",
        "DO $$ BEGIN TRUNCATE part; END $$",
        "SELECT empty_part()",
        "DO $$ BEGIN ALTER TABLE part ADD COLUMN x TEXT DEFAULT 'x'; END $$",
        "DO $$ BEGIN ALTER TABLE part ALTER COLUMN n TYPE BIGINT; END $$",
        "DO $$ BEGIN ALTER TABLE part ADD CONSTRAINT more CHECK (v > 1); END $$",
        "DO $$ BEGIN CREATE UNIQUE INDEX part_twice ON part (id, v, n); END $$",
    ];
    let refused = |got: String| got.starts_with("ERROR RDB02").then(|| "RDB02".to_string()).unwrap_or(got);
    for sql in unasked {
        // Several statements are not sent at all, as one alone is not.
        let want = if sql.starts_with("BEGIN") { "ERROR 0A000" } else { "ERROR RDB02" };
        let got = simple(&reader, sql).await;
        let _ = reader.simple_query("ROLLBACK").await;
        r.check(&format!("{sql}, through a gateway"), got.chars().take(11).collect(), want);
    }
    for sql in ["DO $$ BEGIN TRUNCATE part; END $$", "SELECT empty_part()"] {
        let got = match reader.execute(sql, &[]).await {
            Err(e) => refused(format!("ERROR {}", text(&e))),
            Ok(n) => format!("{n} rows"),
        };
        r.check(&format!("{sql}, prepared, through a gateway"), got, "RDB02");
    }
    let got = simple(&reader, "SELECT * FROM part ORDER BY id").await;
    r.check("the rows after what was refused", got, &before);

    // A client that names the shard gets it there, for as long as it does,
    // and the next client of its pooled session does not.
    let key = |shard: usize| keys.iter().find(|k| shard_of(**k) == shard).unwrap();
    let there = |shard: usize| keys.iter().filter(|k| shard_of(**k) == shard).count().to_string();
    r.ddl("CREATE TABLE named (id BIGINT PRIMARY KEY) PARTITION BY HASH (id)").await;
    for k in &keys {
        reader.simple_query(&format!("INSERT INTO named (id) VALUES ({k})")).await.unwrap();
    }
    let empty = "DO $$ BEGIN TRUNCATE named; END $$";
    for round in ["first", "second"] {
        let c = connect(r.cluster.gateways[0]).await;
        let got = refused(simple(&c, empty).await);
        r.check(&format!("{round} client, no route key"), got, "RDB02");
        c.simple_query(&format!("SET rdb.route_key = {}", key(1))).await.unwrap();
        let got = simple(&c, empty).await;
        r.check(&format!("{round} client, a route key"), got, "");
        c.simple_query(&format!("SET rdb.route_key = {}", key(0))).await.unwrap();
        c.simple_query("BEGIN").await.unwrap();
        let got = simple(&c, empty).await;
        r.check(&format!("{round} client, another route key, in a block"), got, "");
        c.simple_query("ROLLBACK").await.unwrap();
        c.simple_query("RESET rdb.route_key").await.unwrap();
        let got = refused(simple(&c, empty).await);
        r.check(&format!("{round} client, the route key gone"), got, "RDB02");
        c.simple_query("BEGIN").await.unwrap();
        c.simple_query(&format!("SET LOCAL rdb.route_key = {}", key(0))).await.unwrap();
        let got = simple(&c, empty).await;
        r.check(&format!("{round} client, a route key for one block"), got, "");
        c.simple_query("ROLLBACK").await.unwrap();
        let got = refused(simple(&c, empty).await);
        r.check(&format!("{round} client, after that block"), got, "RDB02");
        c.simple_query(&format!("SET rdb.route_key = {}", key(0))).await.unwrap();
        c.simple_query("SELECT 1").await.unwrap();
        drop(c);
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    }
    let got = simple(&reader, "SELECT count(*) FROM named").await;
    r.check("only the shard that was named is empty", got, &there(0));

    // A migration run again finds its column there and does nothing.
    r.ddl("CREATE TABLE again (id BIGINT PRIMARY KEY, w INT) PARTITION BY HASH (id)").await;
    for i in 0..2 {
        let got = simple(&r.ddl[i], "ALTER TABLE again ADD COLUMN IF NOT EXISTS w SERIAL").await;
        r.check(&format!("a SERIAL column that is there, connection {i}"), got, "");
        let got = simple(&r.ddl[i], "SELECT to_regclass('again_w_seq') IS NULL").await;
        r.check(&format!("no sequence for a column that is there, connection {i}"), got, "t");
        let got = simple(&r.ddl[i], "ALTER TABLE again ADD COLUMN IF NOT EXISTS z SERIAL").await;
        r.check(&format!("a new SERIAL column, connection {i}"), got.chars().take(11).collect(), "ERROR 0A000");
    }

    // RESTART IDENTITY of a serial column added later: each shard counts
    // from the start of its own values again.
    let numbers = "SELECT num FROM part ORDER BY num";
    let first = r.held(numbers).await;
    let row = |k: i64| format!("INSERT INTO part (id, v, n) VALUES ({k}, 1, 1)");
    r.ddl("TRUNCATE part RESTART IDENTITY").await;
    for k in &keys {
        reader.simple_query(&row(*k)).await.unwrap();
    }
    let again = r.held(numbers).await;
    let least = |all: &[String]| all.iter().map(|one| one.split(';').next().unwrap_or_default().to_string()).collect::<Vec<_>>().join(",");
    r.check("the numbers after RESTART IDENTITY", least(&again), &least(&first));

    // Emptied on one shard, the other's rows stay until it is asked too.
    let here = keys.iter().filter(|k| shard_of(**k) == 0).count();
    r.ddl[0].simple_query("TRUNCATE part").await.unwrap();
    let got = simple(&reader, "SELECT count(*) FROM part").await;
    r.check("TRUNCATE on shard 1", got, &here.to_string());
    r.ddl[1].simple_query("TRUNCATE part").await.unwrap();
    let got = simple(&reader, "SELECT count(*) FROM part").await;
    r.check("TRUNCATE on both", got, "0");
    for k in &keys {
        let got = simple(&reader, &format!("INSERT INTO part (id, v, n) VALUES ({k}, 1, 1)")).await;
        r.check(&format!("INSERT {k} after it"), got, "");
    }
    let got = simple(&reader, "SELECT count(*), sum(made) FROM part").await;
    r.check("the rows written after it", got, "8|16");

    let shown = r.problems.join("\n  ");
    assert!(r.problems.is_empty(), "{} wrong:\n  {shown}", r.problems.len());
}

/// A schema change that touches no rows, which a gateway would take to one
/// shard: in a block, a function, a request of several statements, behind a
/// comment. Refused, and nothing changed; a temporary table is the session's
/// own, and a client that names the shard, or is connected to it, is not asked.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_schema_change_reaches_one_shard_alone() {
    let Some(core) = core_bin() else {
        eprintln!("skipped: no rasterizeddb_core binary (set RDB_CORE_BIN)");
        return;
    };
    let mut r = Run::new(Way::Direct, &core).await;
    let c = connect(r.cluster.gateways[0]).await;
    r.ddl("CREATE TABLE t (id BIGINT PRIMARY KEY, v BIGINT, s TEXT) PARTITION BY HASH (id)").await;
    r.ddl("CREATE TABLE home (id BIGINT PRIMARY KEY, v INT)").await;
    r.ddl("CREATE TABLE ref (id BIGINT PRIMARY KEY, v INT)").await;
    r.ddl("SHARD REFERENCE TABLE ref").await;
    r.ddl("CREATE ROLE reader").await;
    r.ddl("CREATE FUNCTION made() RETURNS INT LANGUAGE plpgsql AS $$ BEGIN CREATE TABLE one (id INT); RETURN 1; END $$").await;
    let keys: Vec<i64> = (1..=8).collect();
    for k in &keys {
        c.simple_query(&format!("INSERT INTO t (id, v) VALUES ({k}, {k})")).await.unwrap();
    }
    let schema = "SELECT string_agg(table_name || '.' || column_name || coalesce(column_default, ''), ',' ORDER BY table_name, column_name) \
                  FROM information_schema.columns WHERE table_schema = 'public'";
    let before = r.held(schema).await;
    let refused = |got: String| match got.get(..11) {
        Some("ERROR RDB02" | "ERROR 0A000") => "refused".to_string(),
        _ => got,
    };
    let changes = [
        "ALTER TABLE t DROP COLUMN s",
        "ALTER TABLE t ALTER COLUMN v SET DEFAULT 5",
        "ALTER TABLE home RENAME COLUMN v TO w",
        "CREATE INDEX t_v ON t (v)",
        "CREATE TABLE one (id INT)",
        "CREATE TABLE one AS SELECT 1 AS x",
        "DROP TABLE home",
        "CREATE VIEW one AS SELECT 1 AS x",
        "CREATE SEQUENCE one",
        "CREATE FUNCTION one() RETURNS INT LANGUAGE sql AS 'SELECT 1'",
        "GRANT SELECT ON home TO reader",
        "TRUNCATE ref",
    ];
    for sql in changes {
        for asked in [
            format!("BEGIN; {sql}; COMMIT"),
            format!("SELECT 1; {sql}"),
            format!("DO $x$ BEGIN {sql}; END $x$"),
        ] {
            let got = refused(simple(&c, &asked).await);
            let _ = c.simple_query("ROLLBACK").await;
            r.check(&asked, got, "refused");
        }
    }
    for sql in ["SELECT made()", "/* v2 */ CREATE TABLE one (id INT)", "-- v2\nDROP TABLE home", "SELECT 1 AS x INTO one", "SELECT id INTO one FROM t"] {
        let got = refused(simple(&c, sql).await);
        r.check(sql, got, "refused");
    }
    let after = r.held(schema).await;
    r.check("the shards' schemas after what was refused", after.join(";"), &before.join(";"));

    // A write beside reads is not fanned out as a read.
    for sql in ["SELECT 1; TRUNCATE t", "SELECT 1; UPDATE t SET v = 0", "SELECT id FROM t; DELETE FROM t", "INSERT INTO ref VALUES (1, 1); SELECT 1"] {
        let got = refused(simple(&c, sql).await);
        r.check(sql, got, "refused");
    }
    let got = simple(&c, "SELECT count(*), sum(v) FROM t").await;
    r.check("the rows after what was refused", got, "8|36");

    // The session's own.
    for sql in [
        "BEGIN; CREATE TEMP TABLE tmp (id INT); ALTER TABLE tmp ADD COLUMN v INT; CREATE INDEX tmp_v ON tmp (v); INSERT INTO tmp VALUES (1, 2); COMMIT",
        "DO $$ BEGIN CREATE TEMP TABLE tmp2 AS SELECT 1 AS x; DROP TABLE tmp2; END $$",
        "BEGIN; TRUNCATE tmp; DROP TABLE tmp; COMMIT",
        "BEGIN; CREATE TEMP SEQUENCE own_s; ALTER SEQUENCE own_s RESTART WITH 5; DROP SEQUENCE own_s; COMMIT",
        "DO $$ BEGIN CREATE SEQUENCE pg_temp.own_s; DROP SEQUENCE own_s; END $$",
    ] {
        let got = simple(&c, sql).await;
        r.check(sql, got, "");
    }

    // One that says which shard, and one that is there.
    let key = |shard: usize| keys.iter().find(|k| shard_of(**k) == shard).unwrap();
    c.simple_query(&format!("SET rdb.route_key = {}", key(1))).await.unwrap();
    let got = simple(&c, "DO $$ BEGIN CREATE TABLE named (id INT); END $$").await;
    r.check("a DO block with a route key", got, "");
    let got = simple(&r.ddl[1], "BEGIN; CREATE TABLE named (id INT); COMMIT").await;
    r.check("several statements on the shard itself", got, "");
    let got = r.held("SELECT to_regclass('named') IS NOT NULL").await.join(",");
    r.check("the table on both", got, "t,t");

    let shown = r.problems.join("\n  ");
    assert!(r.problems.is_empty(), "{} wrong:\n  {shown}", r.problems.len());
}

/// The ways a change went to one shard past the checks: a procedure in SQL,
/// a prepared statement, a `;` or a parenthesis before it, a reference
/// table's write in a `WITH`, a route key that had ended. And what changes
/// nothing, which runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_change_goes_to_one_shard_by_a_side_way() {
    let Some(core) = core_bin() else {
        eprintln!("skipped: no rasterizeddb_core binary (set RDB_CORE_BIN)");
        return;
    };
    let mut r = Run::new(Way::Direct, &core).await;
    assert!(
        prepares(r.cluster.shards[0]).await,
        "{} was built without the feature sharding_2pc, which this test's write to a reference table needs: \
         build rasterizeddb_core with it, or name one that has it in RDB_CORE_BIN",
        core.display()
    );
    let c = connect(r.cluster.gateways[0]).await;
    for sql in [
        "CREATE TABLE t (id BIGINT PRIMARY KEY, v BIGINT, s TEXT) PARTITION BY HASH (id)",
        "CREATE TABLE home (id BIGINT PRIMARY KEY, v INT)",
        "CREATE TABLE ref (id BIGINT PRIMARY KEY, v INT)",
        "SHARD REFERENCE TABLE ref",
        "CREATE PROCEDURE drops() LANGUAGE sql AS 'ALTER TABLE t DROP COLUMN s'",
        "CREATE PROCEDURE empties() LANGUAGE sql AS 'TRUNCATE ref'",
        "CREATE FUNCTION empty_t() RETURNS INT LANGUAGE plpgsql AS $$ BEGIN TRUNCATE t; RETURN 1; END $$",
        "CREATE FUNCTION made() RETURNS INT LANGUAGE plpgsql AS $$ BEGIN CREATE TABLE one (id INT); RETURN 1; END $$",
        "CREATE FUNCTION again() RETURNS INT LANGUAGE plpgsql AS $$ BEGIN DROP TABLE IF EXISTS tmp; \
         CREATE TEMP TABLE tmp (id INT); INSERT INTO tmp VALUES (7); RETURN (SELECT id FROM tmp); END $$",
    ] {
        r.ddl(sql).await;
    }
    let keys: Vec<i64> = (1..=8).collect();
    for k in &keys {
        c.simple_query(&format!("INSERT INTO t (id, v) VALUES ({k}, {k})")).await.unwrap();
    }
    c.simple_query("INSERT INTO ref VALUES (1, 1), (2, 1)").await.unwrap();
    let schema = "SELECT string_agg(table_name || '.' || column_name, ',' ORDER BY table_name, column_name) \
                  FROM information_schema.columns WHERE table_schema = 'public'";
    let before = r.held(schema).await;
    let refused = |got: String| match got.get(..11) {
        Some("ERROR RDB02" | "ERROR 0A000") => "refused".to_string(),
        _ => got,
    };
    for sql in [
        "CALL drops()",
        "CALL empties()",
        "; DROP TABLE home",
        ";; CREATE TABLE one (id INT)",
        "; TRUNCATE ref",
        "(SELECT 1 AS x INTO one)",
        "EXPLAIN ANALYZE (SELECT 1 AS x INTO one)",
        "PREPARE p1 AS ALTER TABLE t DROP COLUMN s; EXECUTE p1",
        "PREPARE p2 AS TRUNCATE ref; EXECUTE p2",
        "PREPARE p3 AS DELETE FROM ref; EXECUTE p3",
        "DO $$ BEGIN EXECUTE ';CREATE TABLE one (id INT)'; END $$",
        "DO $$ BEGIN INSERT INTO ref VALUES (3, 1); END $$",
        "SELECT 1; DELETE FROM ref",
        "INSERT INTO ref SELECT id, v FROM home",
    ] {
        let got = refused(simple(&c, sql).await);
        r.check(sql, got, "refused");
    }
    c.simple_query("PREPARE p4 AS CREATE TABLE one (id INT)").await.unwrap();
    for sql in ["EXECUTE p4", "CALL drops()", "; DROP TABLE home", "(SELECT 1 AS x INTO one)"] {
        let got = refused(c.execute(sql, &[]).await.map_or_else(|e| format!("ERROR {}", text(&e)), |n| n.to_string()));
        r.check(&format!("{sql}, prepared"), got, "refused");
    }
    // The code stays where only a function's message is passed on.
    for sql in ["EXPLAIN ANALYZE SELECT made()", "COPY (SELECT made()) TO STDOUT"] {
        let got = simple(&c, sql).await.chars().take(11).collect();
        r.check(sql, got, "ERROR RDB02");
    }
    // The mark is the gateway's to give.
    for sql in ["SET rdb.shard_named = on", "SET rdb.shard_named = on; CREATE TABLE one (id INT)"] {
        let got = simple(&c, sql).await.chars().take(11).collect();
        r.check(sql, got, "ERROR 42501");
    }

    // A route key that is over, by any end of it: the shard is told so before
    // a read that goes to every shard, and calls what it now refuses, too.
    let of = |shard: usize| *keys.iter().find(|k| shard_of(**k) == shard).unwrap();
    let make = "DO $$ BEGIN CREATE TABLE one (id INT); END $$";
    let set = format!("SET rdb.route_key = {}", of(0));
    let local = format!("SET LOCAL rdb.route_key = {}", of(0));
    for (ended, then) in [
        (vec![&*set, "SELECT 1", "RESET rdb.route_key"], "SELECT empty_t() FROM t WHERE v = 1"),
        (vec!["BEGIN", &*local, "SELECT 1", "COMMIT"], "SELECT empty_t() FROM t WHERE v = 1"),
        (vec![&*set, "SELECT 1", "DISCARD ALL"], make),
        (vec![&*set, "SELECT 1", "RESET ALL"], make),
        (vec!["BEGIN", &*set, "SELECT 1", "ROLLBACK"], make),
        (vec!["BEGIN", &*local, "SELECT 1", "RESET rdb.route_key"], make),
        (vec!["BEGIN", "SAVEPOINT s", &*local, "SELECT 1", "ROLLBACK TO s"], make),
    ] {
        for prepared in [false, true] {
            let c = connect(r.cluster.gateways[0]).await;
            for sql in &ended {
                match prepared {
                    false => c.simple_query(sql).await.map(|_| ()),
                    true => c.execute(*sql, &[]).await.map(|_| ()),
                }
                .unwrap_or_else(|e| panic!("{sql}: {}", text(&e)));
            }
            let got = refused(simple(&c, then).await);
            r.check(&format!("{} ({prepared}); {then}", ended.join("; ")), got, "refused");
        }
    }
    let after = r.held(schema).await;
    r.check("the shards' schemas after what was refused", after.join(";"), &before.join(";"));
    let got = r.held("SELECT count(*) FROM t").await.iter().map(|n| n.parse::<i64>().unwrap_or(-100)).sum::<i64>();
    r.check("the spread rows after what was refused", got.to_string(), "8");
    let got = r.held("SELECT count(*) FROM ref").await.join(",");
    r.check("the copies after what was refused", got, "2,2");

    // One set with a prepared statement is the gateway's too, in a block
    // that one opened as well.
    for (opened, set) in [(None, &set), (Some("BEGIN"), &local)] {
        let c = connect(r.cluster.gateways[0]).await;
        let set = set.replace(&of(0).to_string(), &of(1).to_string());
        for sql in opened.into_iter().chain([&*set, "DO $$ BEGIN CREATE TABLE there (id INT); END $$"]) {
            let got = c.execute(sql, &[]).await.map_or_else(|e| format!("ERROR {}", text(&e)), |_| String::new());
            r.check(&format!("{sql}, prepared"), got, "");
        }
        if opened.is_some() {
            let got = c.execute("COMMIT", &[]).await.map_or_else(|e| format!("ERROR {}", text(&e)), |_| String::new());
            r.check("COMMIT, prepared", got, "");
        }
        let got = r.held("SELECT to_regclass('there') IS NOT NULL").await.join(",");
        r.check("the shard the key names", got, "f,t");
        let _ = r.ddl[0].simple_query("DROP TABLE there").await;
    }

    // A reference table's write, on every copy.
    for (sql, left) in [
        ("; INSERT INTO ref VALUES (3, 1)", "3,3"),
        ("WITH gone AS (DELETE FROM ref WHERE id = 1 RETURNING id) SELECT * FROM gone", "2,2"),
        ("/* c */ DELETE FROM ref WHERE id = 2", "1,1"),
    ] {
        let got = simple(&c, sql).await;
        r.check(sql, got.chars().take(5).collect(), if sql.starts_with("WITH") { "1" } else { "" });
        let got = r.held("SELECT count(*) FROM ref").await.join(",");
        r.check(&format!("the copies after {sql}"), got, left);
    }

    // What changes nothing on any shard, or the session's own tables alone.
    for (sql, want) in [
        ("SELECT again()", "7"),
        ("SELECT again()", "7"),
        ("BEGIN; DROP TABLE IF EXISTS tmp2; CREATE TEMP TABLE tmp2 (id INT); COMMIT", ""),
        ("DO $$ BEGIN DROP TABLE IF EXISTS tmp2, absent; END $$", ""),
        ("DO $$ BEGIN CREATE TABLE IF NOT EXISTS home (id BIGINT); DROP VIEW IF EXISTS absent; END $$", ""),
        ("DO $$ BEGIN CREATE TABLE pg_temp.own (id INT); DROP TABLE pg_temp.own; END $$", ""),
        ("DO $$ BEGIN CREATE TEMP TABLE a (id INT); ALTER TABLE a RENAME TO b; DROP TABLE b; END $$", ""),
    ] {
        let got = simple(&c, sql).await;
        r.check(sql, got, want);
    }
    let after = r.held(schema).await;
    r.check("the shards' schemas at the end", after.join(";"), &before.join(";"));

    // Several reads in one request, each answered once.
    for (sql, want) in [
        ("SELECT 'x'; SELECT count(*) FROM t", "x;8"),
        ("SELECT id FROM t ORDER BY id LIMIT 2; SELECT 'x'", "1;2;x"),
        ("SELECT sum(v) FROM t; SELECT count(*) FROM t", "36;8"),
    ] {
        let got = simple(&c, sql).await;
        r.check(sql, got, want);
    }

    let shown = r.problems.join("\n  ");
    assert!(r.problems.is_empty(), "{} wrong:\n  {shown}", r.problems.len());
}

/// A rewrite and a TRUNCATE at each step of a range's move from shard 0 to
/// shard 1, as `rdb-shard` runs it: done whole or refused whole on each
/// shard, and right on both once what was refused is sent again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_schema_change_while_a_range_moves_is_whole_or_refused() {
    let Some(core) = core_bin() else {
        eprintln!("skipped: no rasterizeddb_core binary (set RDB_CORE_BIN)");
        return;
    };
    let mut r = Run::new(Way::Direct, &core).await;
    let reader = connect(r.cluster.gateways[0]).await;
    const LO: u64 = 0x4000_0000_0000;
    const HI: u64 = 0x8000_0000_0000;
    let block = |k: i64| shard_block(KeyValue::Int(k as i128), KeyFamily::Integer).unwrap();
    let keys: Vec<i64> = (1..=16).collect();
    let moving: Vec<i64> = keys.iter().copied().filter(|k| (LO..HI).contains(&block(*k))).collect();
    assert!(!moving.is_empty() && keys.iter().any(|k| block(*k) < LO) && keys.iter().any(|k| block(*k) >= HI));
    let steps = ["fenced", "copied", "map on the destination", "map on the source", "given", "unfenced"];
    for i in 0..steps.len() {
        for t in ["rewritten", "emptied"] {
            r.ddl(&format!("CREATE TABLE {t}{i} (id BIGINT PRIMARY KEY, v BIGINT) PARTITION BY HASH (id)")).await;
            for k in &keys {
                reader.simple_query(&format!("INSERT INTO {t}{i} (id, v) VALUES ({k}, {k})")).await.unwrap();
            }
        }
    }
    // (`Run::ddl`'s connections: the destination, then the source.)
    let map = std::fs::read_to_string(r.cluster.dir.join("cluster.map")).unwrap();
    let map = map.replace("epoch 1", "epoch 2").replace(&format!("range {HI:#x} 1"), &format!("range {LO:#x} 1"));
    let range = format!("RANGE {LO:#x} {HI:#x}");
    let mut again: Vec<(usize, usize, String)> = Vec::new();
    for (i, step) in steps.iter().enumerate() {
        match i {
            0 => _ = r.ddl[1].simple_query(&format!("SHARD FENCE {range}")).await.unwrap(),
            1 => {
                r.ddl[0].simple_query(&format!("SHARD TAKE {range}")).await.unwrap();
                for later in 1..steps.len() {
                    for t in ["rewritten", "emptied"] {
                        for k in &moving {
                            r.ddl[0].simple_query(&format!("INSERT INTO {t}{later} (id, v) VALUES ({k}, {k})")).await.unwrap();
                        }
                    }
                }
            }
            2 => _ = r.ddl[0].simple_query(&format!("SHARD MAP INSTALL '{map}'")).await.unwrap(),
            3 => _ = r.ddl[1].simple_query(&format!("SHARD MAP INSTALL '{map}'")).await.unwrap(),
            4 => _ = r.ddl[1].simple_query(&format!("SHARD GIVE {range}")).await.unwrap(),
            _ => _ = r.ddl[1].simple_query(&format!("SHARD UNFENCE {range}")).await.unwrap(),
        }
        for sql in [format!("ALTER TABLE rewritten{i} ALTER COLUMN v TYPE TEXT USING (v::text || 'x')"), format!("TRUNCATE emptied{i}")] {
            let got = simple(&r.ddl[0], &sql).await;
            r.check(&format!("{step}: {sql}, destination"), got, "");
            let got = simple(&r.ddl[1], &sql).await;
            // Refused for as long as the source holds rows it is to give up,
            // and as something to try again while it is fenced.
            let want = ["ERROR 57P03", "ERROR 57P03", "ERROR 57P03", "ERROR RDB02", "", ""][i];
            r.check(&format!("{step}: {sql}, source"), got.chars().take(11).collect(), want);
            if !want.is_empty() {
                again.push((i, 1, sql));
            }
        }
    }
    for (i, n, sql) in again {
        let got = simple(&r.ddl[n], &sql).await;
        r.check(&format!("{sql} again after the move ({})", steps[i]), got, "");
    }
    // The first step's rows were never copied: the test left them out, as a
    // move does that finds the two schemas differ.
    let rows = keys.iter().map(|k| format!("{k}|{k}x")).collect::<Vec<_>>().join(";");
    let mut ids = Vec::new();
    for i in 1..steps.len() {
        ids.push(simple(&reader, &format!("SELECT id, v FROM rewritten{i} ORDER BY id")).await);
        ids.push(simple(&reader, &format!("SELECT count(*) FROM emptied{i}")).await);
    }
    for (n, got) in ids.into_iter().enumerate() {
        let what = format!("{}, {}", steps[n / 2 + 1], if n % 2 == 0 { "rewritten" } else { "emptied" });
        r.check(&format!("the rows after the move: {what}"), got, if n % 2 == 0 { &rows } else { "0" });
    }
    let shown = r.problems.join("\n  ");
    assert!(r.problems.is_empty(), "{} wrong:\n  {shown}", r.problems.len());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ddl_sent_to_the_shards_directly() {
    matrix(Way::Direct).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ddl_through_another_session_of_the_gateway() {
    matrix(Way::SameGateway).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ddl_through_another_gateway() {
    matrix(Way::OtherGateway).await;
}

/// A database that one shard of two has: a schema change of it is whole
/// there, however it is sent, and needs no route key. Once the other shard
/// has it too, the same is refused; so is, before that, what the shards have
/// beside their databases.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_schema_change_of_a_database_on_one_shard_needs_no_key() {
    let Some(core) = core_bin() else {
        eprintln!("skipped: no rasterizeddb_core binary (set RDB_CORE_BIN)");
        return;
    };
    let mut r = Run::new(Way::Direct, &core).await;
    r.ddl_home("CREATE DATABASE solo").await;
    // A role belongs to the database it is made in.
    let on_home = connect_to(r.cluster.shards[0], "solo").await;
    on_home.simple_query("CREATE ROLE solo_reader").await.unwrap();
    let gateway = r.cluster.gateways[0];
    let c = connect_to(gateway, "solo").await;
    for (sql, want) in [
        ("CREATE TABLE a (id INT)", ""),
        ("DO $$ BEGIN CREATE TABLE b (id INT); END $$", ""),
        ("CREATE FUNCTION made() RETURNS INT LANGUAGE plpgsql AS $$ BEGIN CREATE TABLE c (id INT); RETURN 1; END $$", ""),
        ("SELECT made()", "1"),
        ("INSERT INTO a VALUES (1); CREATE TABLE d (id INT)", ""),
        ("BEGIN; CREATE TABLE e (id INT); COMMIT", ""),
        ("SELECT id AS id INTO f FROM a", ""),
        ("SELECT count(*) FROM a, b", "0"),
        // Privileges, which every shard is sent elsewhere.
        ("GRANT SELECT ON a TO solo_reader", ""),
        ("SELECT has_table_privilege('solo_reader', 'a', 'SELECT')", "t"),
        ("/* c */ REVOKE SELECT ON a FROM solo_reader;", ""),
        ("SELECT has_table_privilege('solo_reader', 'a', 'SELECT')", "f"),
        ("ALTER DEFAULT PRIVILEGES GRANT SELECT ON TABLES TO solo_reader", ""),
        ("ALTER DEFAULT PRIVILEGES REVOKE SELECT ON TABLES FROM solo_reader", ""),
    ] {
        let got = simple(&c, sql).await;
        r.check(sql, got, want);
    }
    // In a block, where a refusal would fail it for good.
    for sql in ["BEGIN", "INSERT INTO a VALUES (2)", "DO $$ BEGIN ALTER TABLE a ADD COLUMN v INT; END $$", "CREATE INDEX a_v ON a (v)", "GRANT SELECT ON a TO solo_reader", "COMMIT"] {
        let got = simple(&c, sql).await;
        r.check(&format!("{sql}, in a block"), got, "");
    }
    // The first of its block, and undone with it.
    for sql in ["BEGIN", "GRANT INSERT ON a TO solo_reader", "ROLLBACK"] {
        let got = simple(&c, sql).await;
        r.check(&format!("{sql}, in a second block"), got, "");
    }
    let got = simple(&c, "SELECT has_table_privilege('solo_reader', 'a', 'SELECT'), has_table_privilege('solo_reader', 'a', 'INSERT')").await;
    r.check("the privileges granted in blocks", got, "t|f");
    for sql in ["CREATE TABLE g (id INT)", "DO $$ BEGIN CREATE TABLE h (id INT); END $$"] {
        let got = c.execute(sql, &[]).await.map_or_else(|e| format!("ERROR {}", text(&e)), |_| String::new());
        r.check(&format!("{sql}, prepared"), got, "");
    }
    let there = "SELECT string_agg(table_name, ',' ORDER BY table_name) FROM information_schema.tables WHERE table_schema = 'public'";
    let got = simple(&c, there).await;
    r.check("the tables", got, "a,b,c,d,e,f,g,h");
    let refused = |got: String| match got.get(..11) {
        Some("ERROR RDB02" | "ERROR 0A000") => "refused".to_string(),
        _ => got,
    };
    for sql in ["DO $$ BEGIN CREATE ROLE half; END $$", "CREATE DATABASE half", "SELECT 1; CREATE ROLE half"] {
        let got = refused(simple(&c, sql).await);
        r.check(sql, got, "refused");
    }

    r.ddl[0].simple_query("CREATE DATABASE solo").await.unwrap();
    // What the GRANT below names, on this shard as well.
    let on_other = connect_to(r.cluster.shards[1], "solo").await;
    for sql in ["CREATE ROLE solo_reader", "CREATE TABLE a (id INT, v INT)"] {
        on_other.simple_query(sql).await.unwrap();
    }
    for sql in ["CREATE TABLE i (id INT)", "DO $$ BEGIN CREATE TABLE i (id INT); END $$", "BEGIN; CREATE TABLE i (id INT); COMMIT"] {
        let got = refused(simple(&c, sql).await);
        let _ = c.simple_query("ROLLBACK").await;
        r.check(&format!("{sql}, on both shards"), got, "refused");
    }
    // A privilege goes to both, and in a block it is refused.
    let got = simple(&c, "GRANT INSERT ON a TO solo_reader").await;
    r.check("GRANT, on both shards", got, "");
    for (shard, c) in [("home", &on_home), ("other", &on_other)] {
        let got = simple(c, "SELECT has_table_privilege('solo_reader', 'a', 'INSERT')").await;
        r.check(&format!("GRANT, on both shards: the {shard} shard"), got, "t");
    }
    simple(&c, "BEGIN").await;
    let got = simple(&c, "GRANT DELETE ON a TO solo_reader").await;
    r.check("GRANT in a block, on both shards", got.get(..11).unwrap_or(&got).to_string(), "ERROR 25001");
    simple(&c, "ROLLBACK").await;

    let shown = r.problems.join("\n  ");
    assert!(r.problems.is_empty(), "{} wrong:\n  {shown}", r.problems.len());
}

/// A connection logged in, to speak the protocol on by hand: a driver logs
/// in through a relay, which then keeps the gateway's end.
async fn raw(gateway: u16) -> tokio::net::TcpStream {
    let relay = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = relay.local_addr().unwrap().port();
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

/// One batch of `sql`, each statement parsed, bound and executed, and a Sync:
/// the types of the answers.
async fn batch(s: &mut tokio::net::TcpStream, sql: &[&str]) -> String {
    flushed(s, &[sql]).await
}

/// [`batch`] in parts, a Flush between them.
async fn flushed(s: &mut tokio::net::TcpStream, parts: &[&[&str]]) -> String {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let msg = |t: u8, body: &[u8]| [&[t][..], &((body.len() + 4) as i32).to_be_bytes(), body].concat();
    let mut bytes = Vec::new();
    for (i, part) in parts.iter().enumerate() {
        if i > 0 {
            bytes.extend(msg(b'H', &[]));
        }
        for sql in *part {
            bytes.extend(msg(b'P', format!("\0{sql}\0\0\0").as_bytes()));
            bytes.extend(msg(b'B', &[0; 8]));
            bytes.extend(msg(b'E', &[0; 5]));
        }
    }
    bytes.extend(msg(b'S', &[]));
    s.write_all(&bytes).await.unwrap();
    let mut got = String::new();
    while !got.ends_with('Z') {
        let mut head = [0u8; 5];
        let read = tokio::time::timeout(Duration::from_secs(20), s.read_exact(&mut head)).await;
        assert!(matches!(read, Ok(Ok(_))), "{parts:?}: got {got} and then {read:?}");
        let mut body = vec![0u8; i32::from_be_bytes(head[1..5].try_into().unwrap()) as usize - 4];
        s.read_exact(&mut body).await.unwrap();
        // Notices and settings may come at any time.
        if !matches!(head[0], b'N' | b'S') {
            got.push(head[0] as char);
        }
    }
    got
}

/// A route key holds for the statements behind it in its own batch, and goes
/// with them when they fail.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_route_key_holds_in_the_batch_that_sets_it() {
    let Some(core) = core_bin() else {
        eprintln!("skipped: no rasterizeddb_core binary (set RDB_CORE_BIN)");
        return;
    };
    let mut r = Run::new(Way::Direct, &core).await;
    let key = |shard: usize| (1i64..).find(|k| shard_of(*k) == shard).unwrap();
    let set = |shard: usize| format!("SET rdb.route_key = {}", key(shard));
    let local = format!("SET LOCAL rdb.route_key = {}", key(1));
    let mut s = raw(r.cluster.gateways[0]).await;
    let make = |name: &str| format!("DO $$ BEGIN CREATE TABLE {name} (id INT); END $$");

    let got = batch(&mut s, &[&set(1), &make("one")]).await;
    r.check("SET and a DO block", got, "12C12CZ");
    // Over with its transaction: refused, as nothing names a shard now.
    let got = batch(&mut s, &["RESET rdb.route_key", &make("two")]).await;
    r.check("RESET and a DO block", got, "12C12EZ");
    let got = batch(&mut s, &["RESET rdb.route_key"]).await;
    r.check("RESET", got, "12CZ");
    let got = batch(&mut s, &["BEGIN", &local, &make("three"), "COMMIT"]).await;
    r.check("a block with a key of its own", got, "12C12C12C12CZ");
    let got = batch(&mut s, &[&make("four")]).await;
    r.check("after that block", got, "12EZ");
    // What fails takes the key with it.
    let got = batch(&mut s, &[&set(1), "SELECT 1/0"]).await;
    r.check("SET and an error", (got.starts_with("12C") && got.ends_with("EZ")).to_string(), "true");
    let got = batch(&mut s, &[&make("five")]).await;
    r.check("after the error", got, "12EZ");
    // Also when a Flush sent it ahead of that, or a block undoes it.
    let got = flushed(&mut s, &[&[&set(1)], &["SELECT 1/0"]]).await;
    r.check("SET, a Flush and an error", (got.starts_with("12C") && got.ends_with("EZ")).to_string(), "true");
    let got = batch(&mut s, &[&make("six")]).await;
    r.check("after that error", got, "12EZ");
    let got = flushed(&mut s, &[&[&set(1)], &["BEGIN", "SELECT 1"]]).await;
    r.check("SET, a Flush and a block", got, "12C12C12DCZ");
    let got = batch(&mut s, &["ROLLBACK"]).await;
    r.check("ROLLBACK", got, "12CZ");
    let got = batch(&mut s, &[&make("seven")]).await;
    r.check("after the ROLLBACK", got, "12EZ");
    // What succeeds keeps it.
    let got = flushed(&mut s, &[&[&set(1)], &["SELECT 1"]]).await;
    r.check("SET, a Flush and a query", got, "12C12DCZ");
    let got = batch(&mut s, &[&make("eight")]).await;
    r.check("after the query", got, "12CZ");

    for (table, want) in [("one", "f,t"), ("two", "f,f"), ("three", "f,t"), ("four", "f,f"), ("five", "f,f"), ("six", "f,f"), ("seven", "f,f"), ("eight", "f,t")] {
        let got = r.held(&format!("SELECT to_regclass('{table}') IS NOT NULL")).await.join(",");
        r.check(&format!("where {table} is"), got, want);
    }
    let shown = r.problems.join("\n  ");
    assert!(r.problems.is_empty(), "{} wrong:\n  {shown}", r.problems.len());
}
