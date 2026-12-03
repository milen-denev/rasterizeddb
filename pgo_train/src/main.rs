//! The release build's training run for profile-guided optimisation (PGO)
//! and BOLT.
//!
//! It starts a server binary on a fresh directory with both protocols, drives
//! it through a mixed workload, then stops it the way an operator would, so
//! that an instrumented binary writes its profile on the way out. The workload
//! covers bulk loads, point reads and writes, filtered scans, sorts,
//! aggregates, joins, subqueries, JSONB, upserts and transactions, over the
//! native protocol and over pgwire (simple and prepared), single-connection
//! and concurrent.
//!
//! ```text
//! pgo_train <server binary> [--gateway <gateway binary>] [--scale N]
//! ```
//!
//! With `--gateway` the same workload trains the gateway instead: the server
//! starts as the one shard of a one-shard cluster (`--role shard`, mTLS with
//! a CA made for the run), the gateway starts in front of it with SCRAM
//! logins, the native front end and every session sent to that shard (as a
//! per-user route pins a cloud login), and both protocols' clients connect
//! to the gateway. The gateway is stopped first, the same way as the server,
//! so an instrumented gateway writes its profile.
//!
//! `--scale` multiplies the table sizes and may be a fraction: CI runs the
//! workload against a debug server with `--scale 0.2`, because on ARM64
//! (scalar SIMD paths) a debug server takes longer than the native protocol's
//! request timeout over the correlated subquery at full size.
//!
//! Every statement must succeed, and the row counts are checked: a workload
//! that quietly stops early trains the optimiser on start-up code alone, and
//! the release would still build.
//!
//! The stop is SIGTERM on unix and Ctrl+Break on Windows. Each process is
//! started in its own process group there, so the event reaches it alone.

#[cfg(unix)]
use std::io;
use std::ffi::OsString;
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{ExitCode, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use rasterizeddb_client::{Client, Executor, Login, Options, Param};
use tokio::process::{Child, Command};
use tokio_postgres::NoTls;

const USER: &str = "rasterized";
const PASSWORD: &str = "pgo-train";
const CITIES: [&str; 12] = [
    "Sofia", "Berlin", "Lisbon", "Oslo", "Madrid", "Vienna", "Prague", "Athens", "Dublin",
    "Riga", "Tallinn", "Warsaw",
];
const STATUSES: [&str; 4] = ["new", "paid", "shipped", "cancelled"];
const BATCH: usize = 500;

type Error = Box<dyn std::error::Error + Send + Sync>;
type Result<T> = std::result::Result<T, Error>;

fn main() -> ExitCode {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("a tokio runtime");
    match runtime.block_on(run()) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            // tokio-postgres's Display is only "db error"; the source has the
            // server's message and SQLSTATE.
            eprintln!("pgo_train: {e}");
            let mut source = e.source();
            while let Some(cause) = source {
                eprintln!("  caused by: {cause}");
                source = cause.source();
            }
            ExitCode::FAILURE
        }
    }
}

struct Args {
    server: PathBuf,
    gateway: Option<PathBuf>,
    scale: f64,
}

const USAGE: &str = "usage: pgo_train <server binary> [--gateway <gateway binary>] [--scale N]";

fn args() -> Result<Args> {
    let mut server = None;
    let mut gateway = None;
    let mut scale = 1.0;
    let mut it = std::env::args().skip(1);
    while let Some(arg) = it.next() {
        match arg.as_str() {
            "--scale" => {
                scale = it.next().ok_or("--scale needs a number")?.parse()?;
                if !(0.05..=100.0).contains(&scale) {
                    return Err("--scale must be between 0.05 and 100".into());
                }
            }
            "--gateway" => gateway = Some(PathBuf::from(it.next().ok_or("--gateway needs a binary")?)),
            _ if server.is_none() => server = Some(PathBuf::from(arg)),
            _ => return Err(format!("unexpected argument {arg:?}").into()),
        }
    }
    let server = server.ok_or(USAGE)?;
    Ok(Args { server, gateway, scale })
}

async fn run() -> Result<()> {
    let args = args()?;
    #[cfg(windows)]
    console::ensure();

    let dir = std::env::temp_dir().join(format!("rdb-pgo-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(dir.join("db"))?;
    // Declared before the processes, so it is dropped after them: a process
    // killed on an early return lets go of the directory first.
    let _cleanup = RemoveOnDrop(dir.clone());

    let started = Instant::now();
    match &args.gateway {
        None => {
            let [pg_port, rdb_port] = free_ports()?;
            let mut server = start_server(&args.server, &dir, pg_port, rdb_port, Vec::new())?;
            server.wait_ready(&[pg_port, rdb_port]).await?;
            let ends = Endpoints { pg_port, rdb_port };
            if let Err(e) = workload(&ends, args.scale).await {
                server.print_log();
                return Err(e);
            }
            server.stop().await?;
        }
        Some(gateway_bin) => {
            let [pg_port, rdb_port, shard_port, gw_pg_port, gw_native_port] = free_ports()?;
            let tls = cluster_tls(&dir)?;
            let map = dir.join("cluster.map");
            std::fs::write(
                &map,
                format!(
                    "rasterizeddb shard map\nformat 1\ncluster {CLUSTER}\nepoch 1\nroute_v 1\n\
                     shard 0 127.0.0.1:{shard_port}\nrange 0x0 0\n"
                ),
            )?;
            let shard_args: Vec<OsString> = vec![
                "--role".into(),
                "shard".into(),
                "--cluster-map".into(),
                map.clone().into(),
                "--shard-id".into(),
                "0".into(),
                "--cluster-id".into(),
                CLUSTER.into(),
                "--shard-listen".into(),
                format!("127.0.0.1:{shard_port}").into(),
                "--shard-cert".into(),
                tls.join("shard.pem").into(),
                "--shard-key".into(),
                tls.join("shard.key").into(),
                "--gateway-ca".into(),
                tls.join("ca.pem").into(),
            ];
            let mut shard = start_server(&args.server, &dir, pg_port, rdb_port, shard_args)?;
            shard.wait_ready(&[pg_port, rdb_port, shard_port]).await?;

            // As the cloud's gateway.conf, except that `fixed_shard` stands
            // in for the per-user route that pins each cloud login (both
            // send a session to its shard without routing a statement).
            let conf = dir.join("gateway.conf");
            let path = |p: PathBuf| p.display().to_string();
            std::fs::write(
                &conf,
                format!(
                    "listen = 127.0.0.1:{gw_pg_port}\n\
                     native_listen = 127.0.0.1:{gw_native_port}\n\
                     workers = 2\n\
                     map = {}\n\
                     home_shard = 0\n\
                     fixed_shard = 0\n\
                     tls_cert = {}\n\
                     tls_key = {}\n\
                     auth = scram\n\
                     shard_trust = ca:{}\n\
                     shard_cert = {}\n\
                     shard_key = {}\n\
                     session_pool = 8\n\
                     drain_secs = 30\n",
                    path(map),
                    path(tls.join("gateway.pem")),
                    path(tls.join("gateway.key")),
                    path(tls.join("ca.pem")),
                    path(tls.join("gateway.pem")),
                    path(tls.join("gateway.key")),
                ),
            )?;
            let mut gateway = Process::spawn("gateway", gateway_bin, dir.join("gateway.log"), |c| {
                c.arg("--config").arg(&conf).env("RUST_LOG", "warn");
            })?;
            if let Err(e) = gateway.wait_ready(&[gw_pg_port, gw_native_port]).await {
                shard.print_log();
                return Err(e);
            }
            let ends = Endpoints {
                pg_port: gw_pg_port,
                rdb_port: gw_native_port,
            };
            if let Err(e) = workload(&ends, args.scale).await {
                gateway.print_log();
                shard.print_log();
                return Err(e);
            }
            gateway.stop().await?;
            shard.stop().await?;
        }
    }
    println!("training run finished in {:.1?}", started.elapsed());
    Ok(())
}

// ---------------------------------------------------------------------------
// The processes
// ---------------------------------------------------------------------------

/// The cluster id of the one-shard cluster a gateway run builds.
const CLUSTER: &str = "0123456789abcdef0123456789abcdef";

/// Where the workload's clients connect: a server's ports, or a gateway's.
struct Endpoints {
    pg_port: u16,
    rdb_port: u16,
}

struct RemoveOnDrop(PathBuf);

impl Drop for RemoveOnDrop {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// The server on `dir/db`, with both protocols, plus `extra` arguments.
fn start_server(bin: &Path, dir: &Path, pg_port: u16, rdb_port: u16, extra: Vec<OsString>) -> Result<Process> {
    Process::spawn("server", bin, dir.join("server.log"), |command| {
        command
            .arg("--location")
            .arg(dir.join("db"))
            .args(["--protocol", "both", "--log-level", "warn"])
            // Loopback only. The native side still runs TLS, and the
            // cipher code is rustls's, not the server's.
            .args(["--pg-tls", "disable"])
            .args(["--pg-port", &pg_port.to_string()])
            .args(["--rdb-port", &rdb_port.to_string()])
            .args(extra)
            .env("RASTERIZEDDB_PG_PASSWORD", PASSWORD);
    })
}

/// A CA and two certificates it signs, for 127.0.0.1: the shard's (its
/// shard listener) and the gateway's (to the shards, and to its clients).
fn cluster_tls(dir: &Path) -> Result<PathBuf> {
    use rcgen::{BasicConstraints, CertificateParams, DnType, IsCa, Issuer, KeyPair};

    let tls = dir.join("tls");
    std::fs::create_dir_all(&tls)?;
    let ca_key = KeyPair::generate()?;
    let mut ca = CertificateParams::new(Vec::<String>::new())?;
    ca.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca.distinguished_name.push(DnType::CommonName, "pgo-train-ca");
    let ca_cert = ca.self_signed(&ca_key)?;
    std::fs::write(tls.join("ca.pem"), ca_cert.pem())?;
    let issuer = Issuer::from_params(&ca, &ca_key);
    for name in ["shard", "gateway"] {
        let key = KeyPair::generate()?;
        let mut params = CertificateParams::new(vec!["127.0.0.1".to_string(), "localhost".to_string()])?;
        params.distinguished_name.push(DnType::CommonName, name);
        let cert = params.signed_by(&key, &issuer)?;
        std::fs::write(tls.join(format!("{name}.pem")), cert.pem())?;
        std::fs::write(tls.join(format!("{name}.key")), key.serialize_pem())?;
    }
    Ok(tls)
}

struct Process {
    name: &'static str,
    child: Option<Child>,
    log: PathBuf,
}

impl Process {
    fn spawn(name: &'static str, bin: &Path, log: PathBuf, configure: impl FnOnce(&mut Command)) -> Result<Process> {
        let out = std::fs::File::create(&log)?;
        let err = out.try_clone()?;
        let mut command = Command::new(bin);
        configure(&mut command);
        command.stdin(Stdio::null()).stdout(out).stderr(err).kill_on_drop(true);
        // CREATE_NEW_PROCESS_GROUP: the group's id is the process's pid, so
        // the Ctrl+Break that stops it reaches nothing else.
        #[cfg(windows)]
        command.creation_flags(0x0000_0200);
        let child = command
            .spawn()
            .map_err(|e| format!("could not start the {name} {}: {e}", bin.display()))?;
        Ok(Process {
            name,
            child: Some(child),
            log,
        })
    }

    /// Waits until every one of `ports` accepts a connection.
    async fn wait_ready(&mut self, ports: &[u16]) -> Result<()> {
        let deadline = Instant::now() + Duration::from_secs(120);
        loop {
            if let Some(status) = self.child.as_mut().and_then(|c| c.try_wait().ok().flatten()) {
                self.print_log();
                return Err(format!("the {} exited during start-up ({status})", self.name).into());
            }
            if ports.iter().all(|&p| listening(p)) {
                return Ok(());
            }
            if Instant::now() > deadline {
                self.print_log();
                return Err(format!("the {} did not open its ports {ports:?} within 120 s", self.name).into());
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }

    /// Stops the process as an operator would and waits for a clean exit,
    /// which is when an instrumented binary writes its profile.
    async fn stop(&mut self) -> Result<()> {
        let name = self.name;
        let mut child = self.child.take().ok_or_else(|| format!("the {name} was already stopped"))?;
        let pid = child.id().ok_or_else(|| format!("the {name} had already exited"))?;
        let asked = Instant::now();
        signal_stop(pid)?;
        let stopped = tokio::time::timeout(Duration::from_secs(300), child.wait()).await;
        let status = match stopped {
            Ok(status) => status?,
            Err(_) => {
                self.print_log();
                return Err(format!("the {name} did not stop within 300 s of the stop signal").into());
            }
        };
        if !status.success() {
            self.print_log();
            return Err(format!("the {name} exited with {status} on the stop signal").into());
        }
        println!("{:<34} {:>8.2?}", format!("graceful stop ({name})"), asked.elapsed());
        Ok(())
    }

    fn print_log(&self) {
        let name = self.name;
        match std::fs::read_to_string(&self.log) {
            Ok(text) => {
                let lines: Vec<&str> = text.lines().collect();
                let from = lines.len().saturating_sub(80);
                eprintln!("--- {name} log (last {} lines) ---", lines.len() - from);
                for line in &lines[from..] {
                    eprintln!("{line}");
                }
                eprintln!("--- end of {name} log ---");
            }
            Err(e) => eprintln!("(could not read the {name} log: {e})"),
        }
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        if let Some(child) = self.child.as_mut() {
            let _ = child.start_kill();
        }
    }
}

/// `N` distinct free loopback ports.
fn free_ports<const N: usize>() -> Result<[u16; N]> {
    // Every listener is held until every port is known, so they all differ.
    let listeners = (0..N)
        .map(|_| TcpListener::bind("127.0.0.1:0"))
        .collect::<std::io::Result<Vec<_>>>()?;
    let mut ports = [0; N];
    for (port, listener) in ports.iter_mut().zip(&listeners) {
        *port = listener.local_addr()?.port();
    }
    Ok(ports)
}

fn listening(port: u16) -> bool {
    let addr = SocketAddr::from(([127, 0, 0, 1], port));
    TcpStream::connect_timeout(&addr, Duration::from_millis(200)).is_ok()
}

#[cfg(unix)]
fn signal_stop(pid: u32) -> Result<()> {
    let pid = i32::try_from(pid)?;
    // SAFETY: kill has no memory preconditions; pid is our own child.
    if unsafe { libc::kill(pid, libc::SIGTERM) } != 0 {
        return Err(io::Error::last_os_error().into());
    }
    Ok(())
}

#[cfg(windows)]
fn signal_stop(pid: u32) -> Result<()> {
    console::ctrl_break(pid)
}

#[cfg(windows)]
mod console {
    use std::ffi::c_void;
    use std::io;

    const CTRL_BREAK_EVENT: u32 = 1;
    const STD_HANDLES: [u32; 3] = [-10i32 as u32, -11i32 as u32, -12i32 as u32];

    unsafe extern "system" {
        fn AllocConsole() -> i32;
        fn GetStdHandle(which: u32) -> *mut c_void;
        fn SetStdHandle(which: u32, handle: *mut c_void) -> i32;
        fn GenerateConsoleCtrlEvent(event: u32, group: u32) -> i32;
    }

    /// Console control events travel only between processes that share a
    /// console, and a CI runner may start this one without any. Give it one
    /// (the server inherits it) and keep the redirected standard handles,
    /// which `AllocConsole` would otherwise point at the new console.
    pub fn ensure() {
        // SAFETY: plain Win32 calls on this process's own standard handles.
        unsafe {
            let saved = STD_HANDLES.map(|which| GetStdHandle(which));
            if AllocConsole() != 0 {
                for (which, handle) in STD_HANDLES.into_iter().zip(saved) {
                    if !handle.is_null() && handle as isize != -1 {
                        SetStdHandle(which, handle);
                    }
                }
            }
        }
    }

    pub fn ctrl_break(pid: u32) -> super::Result<()> {
        // SAFETY: no pointers; `pid` names the process group the server was
        // started as.
        if unsafe { GenerateConsoleCtrlEvent(CTRL_BREAK_EVENT, pid) } == 0 {
            return Err(io::Error::last_os_error().into());
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// The workload
// ---------------------------------------------------------------------------

async fn phase<T>(name: &str, work: impl Future<Output = Result<T>>) -> Result<T> {
    let started = Instant::now();
    let value = work.await.map_err(|e| format!("{name}: {e}"))?;
    println!("{name:<34} {:>8.2?}", started.elapsed());
    Ok(value)
}

async fn connect_native(ends: &Endpoints, connections: usize) -> Result<Client> {
    let options = Options {
        login: Login::password(USER, PASSWORD),
        timeout: Some(Duration::from_secs(300)),
        connections,
        ..Options::default()
    };
    Ok(Client::connect(&format!("127.0.0.1:{}", ends.rdb_port), options).await?)
}

async fn connect_pg(ends: &Endpoints) -> Result<tokio_postgres::Client> {
    let config = format!(
        "host=127.0.0.1 port={} user={USER} password={PASSWORD} dbname=postgres",
        ends.pg_port
    );
    let (client, connection) = tokio_postgres::connect(&config, NoTls).await?;
    tokio::spawn(async move {
        if let Err(e) = connection.await {
            eprintln!("pgwire connection ended: {e}");
        }
    });
    Ok(client)
}

struct Sizes {
    customers: i64,
    orders: i64,
    events: i64,
    point_ops: i64,
}

async fn workload(ends: &Endpoints, scale: f64) -> Result<()> {
    let scaled = |base: f64| (base * scale).round() as i64;
    let sizes = Sizes {
        customers: scaled(20_000.0),
        orders: scaled(100_000.0),
        events: scaled(5_000.0),
        point_ops: scaled(3_000.0),
    };
    let native = Arc::new(connect_native(ends, 4).await?);
    let pg = connect_pg(ends).await?;

    phase("schema", schema(&native)).await?;
    phase("load customers (native)", load_customers(&native, &sizes)).await?;
    phase("load orders (pgwire)", load_orders(&pg, &sizes)).await?;
    phase("load events, JSONB (native)", load_events(&native, &sizes)).await?;
    phase("indexes", indexes(&native)).await?;
    phase("check counts", check_counts(&native, &pg, &sizes)).await?;
    phase("point reads (native)", point_reads_native(&native, &sizes)).await?;
    phase("point reads (pgwire prepared)", point_reads_pg(&pg, &sizes)).await?;
    phase("index lookups", index_lookups(&native, &pg, &sizes)).await?;
    phase("scans and filters", scans(&native, &pg)).await?;
    phase("sorts and top-N", sorts(&native, &pg)).await?;
    phase("aggregates and grouping", aggregates(&native, &pg)).await?;
    phase("joins and subqueries", joins(&native, &pg)).await?;
    phase("JSONB queries", json_queries(&native, &pg)).await?;
    phase("point writes", point_writes(&native, &pg, &sizes)).await?;
    phase("transactions", transactions(&native, &pg, &sizes)).await?;
    phase("concurrent mixed", concurrent(ends, &native, &sizes)).await?;
    phase("bulk updates and deletes", bulk_writes(&native, &pg, &sizes)).await?;
    phase("check counts after writes", check_counts_after(&native, &pg, &sizes)).await?;
    Ok(())
}

async fn schema(native: &Client) -> Result<()> {
    for sql in [
        "CREATE TABLE customers (id BIGINT NOT NULL, name TEXT NOT NULL, city TEXT NOT NULL, \
         tier INTEGER NOT NULL, balance DOUBLE PRECISION NOT NULL, active BOOLEAN NOT NULL, \
         joined TIMESTAMP NOT NULL, PRIMARY KEY (id))",
        "CREATE TABLE orders (id BIGINT NOT NULL, customer_id BIGINT NOT NULL, \
         amount NUMERIC(12,2) NOT NULL, status TEXT NOT NULL, note TEXT, \
         created TIMESTAMP NOT NULL, PRIMARY KEY (id))",
        "CREATE TABLE events (id BIGINT NOT NULL, payload JSONB NOT NULL, PRIMARY KEY (id))",
    ] {
        native.run(sql).await?;
    }
    Ok(())
}

fn timestamp(i: i64) -> String {
    format!(
        "'2025-{:02}-{:02} {:02}:{:02}:{:02}'",
        1 + i % 12,
        1 + i % 28,
        i % 24,
        (i * 7) % 60,
        (i * 13) % 60
    )
}

async fn load_customers(native: &Client, sizes: &Sizes) -> Result<()> {
    let mut id = 0;
    while id < sizes.customers {
        let end = (id + BATCH as i64).min(sizes.customers);
        let rows: Vec<String> = (id..end)
            .map(|i| {
                format!(
                    "({i}, 'customer {i}', '{}', {}, {}, {}, {})",
                    CITIES[(i % 12) as usize],
                    1 + i % 5,
                    ((i * 37) % 10_000) as f64 / 7.0,
                    i % 3 != 0,
                    timestamp(i)
                )
            })
            .collect();
        native
            .run(&format!("INSERT INTO customers VALUES {}", rows.join(", ")))
            .await?;
        id = end;
    }
    Ok(())
}

async fn load_orders(pg: &tokio_postgres::Client, sizes: &Sizes) -> Result<()> {
    let mut id = 0;
    while id < sizes.orders {
        let end = (id + BATCH as i64).min(sizes.orders);
        let rows: Vec<String> = (id..end)
            .map(|i| {
                // Skewed: some customers have many orders, most have a few.
                let customer = (i * i + 7 * i) % sizes.customers;
                let note = if i % 5 == 0 {
                    "NULL".to_string()
                } else {
                    format!("'order note {i}'")
                };
                format!(
                    "({i}, {customer}, {}.{:02}, '{}', {note}, {})",
                    (i * 31) % 1_000,
                    i % 100,
                    STATUSES[(i % 4) as usize],
                    timestamp(i)
                )
            })
            .collect();
        pg.batch_execute(&format!("INSERT INTO orders VALUES {}", rows.join(", ")))
            .await?;
        id = end;
    }
    Ok(())
}

async fn load_events(native: &Client, sizes: &Sizes) -> Result<()> {
    const KINDS: [&str; 5] = ["click", "view", "purchase", "signup", "logout"];
    let mut id = 0;
    while id < sizes.events {
        let end = (id + BATCH as i64).min(sizes.events);
        let rows: Vec<String> = (id..end)
            .map(|i| {
                format!(
                    r#"({i}, '{{"kind": "{}", "user": {}, "score": {}, "tags": ["t{}", "t{}"], "meta": {{"source": "s{}"}}}}')"#,
                    KINDS[(i % 5) as usize],
                    i % sizes.customers,
                    (i * 17) % 100,
                    i % 7,
                    i % 3,
                    i % 4
                )
            })
            .collect();
        native
            .run(&format!("INSERT INTO events VALUES {}", rows.join(", ")))
            .await?;
        id = end;
    }
    Ok(())
}

async fn indexes(native: &Client) -> Result<()> {
    native
        .run("CREATE INDEX customers_city ON customers (city)")
        .await?;
    native
        .run("CREATE INDEX orders_customer ON orders (customer_id)")
        .await?;
    Ok(())
}

async fn native_count(native: &Client, sql: &str) -> Result<i64> {
    Ok(native.fetch_scalar::<i64>(sql, &[]).await?)
}

async fn pg_count(pg: &tokio_postgres::Client, sql: &str) -> Result<i64> {
    Ok(pg.query_one(sql, &[]).await?.try_get::<_, i64>(0)?)
}

fn expect(what: &str, got: i64, want: i64) -> Result<()> {
    if got != want {
        return Err(format!("{what}: expected {want}, found {got}").into());
    }
    Ok(())
}

async fn check_counts(native: &Client, pg: &tokio_postgres::Client, sizes: &Sizes) -> Result<()> {
    expect(
        "customers",
        native_count(native, "SELECT COUNT(*) FROM customers").await?,
        sizes.customers,
    )?;
    expect(
        "orders",
        pg_count(pg, "SELECT COUNT(*) FROM orders").await?,
        sizes.orders,
    )?;
    expect(
        "events",
        native_count(native, "SELECT COUNT(*) FROM events").await?,
        sizes.events,
    )?;
    Ok(())
}

/// A key spread over the whole table, different on each step.
fn key(step: i64, modulo: i64) -> i64 {
    (step * 7_919 + 13) % modulo
}

async fn point_reads_native(native: &Client, sizes: &Sizes) -> Result<()> {
    for step in 0..sizes.point_ops {
        let id = key(step, sizes.customers);
        let rows = native
            .query(
                "SELECT id, name, city, tier, balance, active, joined FROM customers WHERE id = $1",
                &[Param::I64(id)],
            )
            .await?;
        expect("a point read", rows.len() as i64, 1)?;
    }
    Ok(())
}

async fn point_reads_pg(pg: &tokio_postgres::Client, sizes: &Sizes) -> Result<()> {
    let by_id = pg
        .prepare("SELECT id, name, city, tier, balance, active, joined FROM customers WHERE id = $1")
        .await?;
    let order = pg
        .prepare("SELECT id, customer_id, amount, status, note, created FROM orders WHERE id = $1")
        .await?;
    for step in 0..sizes.point_ops {
        let rows = pg.query(&by_id, &[&key(step, sizes.customers)]).await?;
        expect("a prepared point read", rows.len() as i64, 1)?;
        let rows = pg.query(&order, &[&key(step, sizes.orders)]).await?;
        expect("a prepared order read", rows.len() as i64, 1)?;
    }
    Ok(())
}

async fn index_lookups(native: &Client, pg: &tokio_postgres::Client, sizes: &Sizes) -> Result<()> {
    let by_customer = pg
        .prepare("SELECT id, amount, status FROM orders WHERE customer_id = $1")
        .await?;
    for step in 0..sizes.point_ops / 3 {
        let customer = key(step, sizes.customers);
        pg.query(&by_customer, &[&customer]).await?;
        native
            .query(
                "SELECT id, amount FROM orders WHERE customer_id = $1 AND status = 'paid'",
                &[Param::I64(customer)],
            )
            .await?;
    }
    for city in CITIES {
        native
            .query(
                "SELECT id, name, balance FROM customers WHERE city = $1 AND tier = 3",
                &[Param::Text(city)],
            )
            .await?;
    }
    Ok(())
}

/// Runs each statement over both protocols, pgwire as a simple query.
async fn both(native: &Client, pg: &tokio_postgres::Client, statements: &[&str]) -> Result<()> {
    for sql in statements {
        let started = Instant::now();
        native
            .run(sql)
            .await
            .map_err(|e| format!("{sql} (native): {e}"))?;
        let native_took = started.elapsed();
        let started = Instant::now();
        pg.simple_query(sql)
            .await
            .map_err(|e| format!("{sql} (pgwire): {e}"))?;
        let pg_took = started.elapsed();
        // A statement this slow dominates the profile; worth knowing.
        if native_took + pg_took > Duration::from_secs(2) {
            println!("  slow: native {native_took:.2?}, pgwire {pg_took:.2?}: {sql}");
        }
    }
    Ok(())
}

async fn scans(native: &Client, pg: &tokio_postgres::Client) -> Result<()> {
    for _ in 0..3 {
        both(
            native,
            pg,
            &[
                "SELECT COUNT(*) FROM customers WHERE tier = 3 AND balance > 500",
                "SELECT id, name FROM customers WHERE name LIKE 'customer 12%'",
                "SELECT id, name, city FROM customers WHERE city IN ('Sofia', 'Berlin', 'Lisbon') AND active",
                "SELECT id, amount FROM orders WHERE amount BETWEEN 100 AND 200 AND status <> 'cancelled'",
                "SELECT COUNT(*) FROM orders WHERE note IS NULL",
                "SELECT id, upper(name), length(city) FROM customers WHERE id < 500",
                "SELECT id FROM orders WHERE created >= '2025-06-01 00:00:00' AND created < '2025-07-01 00:00:00'",
                "SELECT id, CASE WHEN balance > 1000 THEN 'high' WHEN balance > 100 THEN 'mid' ELSE 'low' END FROM customers WHERE tier = 1",
                "SELECT COUNT(*) FROM orders WHERE customer_id IN (SELECT id FROM customers WHERE tier = 5)",
            ],
        )
        .await?;
    }
    Ok(())
}

async fn sorts(native: &Client, pg: &tokio_postgres::Client) -> Result<()> {
    for _ in 0..3 {
        both(
            native,
            pg,
            &[
                "SELECT id, name, balance FROM customers ORDER BY balance DESC LIMIT 20",
                "SELECT id, amount FROM orders WHERE status = 'paid' ORDER BY amount DESC, id LIMIT 50",
                "SELECT id, name FROM customers WHERE city = 'Oslo' ORDER BY name LIMIT 100 OFFSET 20",
                "SELECT id, created FROM orders ORDER BY created DESC LIMIT 10",
                "SELECT DISTINCT city FROM customers ORDER BY city",
            ],
        )
        .await?;
    }
    Ok(())
}

async fn aggregates(native: &Client, pg: &tokio_postgres::Client) -> Result<()> {
    for _ in 0..3 {
        both(
            native,
            pg,
            &[
                "SELECT city, COUNT(*), SUM(balance), AVG(balance), MIN(balance), MAX(balance) FROM customers GROUP BY city ORDER BY city",
                "SELECT status, COUNT(*), SUM(amount), AVG(amount) FROM orders GROUP BY status",
                "SELECT tier, active, COUNT(*) FROM customers GROUP BY tier, active ORDER BY tier",
                "SELECT customer_id, COUNT(*) AS n FROM orders GROUP BY customer_id HAVING COUNT(*) > 20 ORDER BY n DESC LIMIT 10",
                "SELECT COUNT(DISTINCT customer_id) FROM orders",
                "SELECT SUM(amount) FROM orders WHERE status = 'shipped'",
            ],
        )
        .await?;
    }
    Ok(())
}

async fn joins(native: &Client, pg: &tokio_postgres::Client) -> Result<()> {
    for _ in 0..2 {
        both(
            native,
            pg,
            &[
                "SELECT c.city, COUNT(*), SUM(o.amount) FROM orders o JOIN customers c ON o.customer_id = c.id WHERE c.tier = 2 GROUP BY c.city ORDER BY c.city",
                "SELECT c.id, c.name, o.id, o.amount FROM customers c JOIN orders o ON o.customer_id = c.id WHERE c.id < 200 ORDER BY o.amount DESC LIMIT 25",
                "SELECT c.id, COUNT(o.id) FROM customers c LEFT JOIN orders o ON o.customer_id = c.id WHERE c.id < 300 GROUP BY c.id",
                // Few outer rows: each one scans orders in full (the index on
                // customer_id goes unused inside a correlated subquery), and
                // fifty of them made up half of the whole training run.
                "SELECT c.name, (SELECT COUNT(*) FROM orders o WHERE o.customer_id = c.id) FROM customers c WHERE c.id < 5",
                "WITH totals AS (SELECT customer_id, SUM(amount) AS total FROM orders GROUP BY customer_id) SELECT COUNT(*) FROM totals WHERE total > 1000",
                "SELECT id, name FROM customers c WHERE EXISTS (SELECT 1 FROM orders o WHERE o.customer_id = c.id AND o.status = 'cancelled') AND c.id < 1000",
            ],
        )
        .await?;
    }
    Ok(())
}

async fn json_queries(native: &Client, pg: &tokio_postgres::Client) -> Result<()> {
    for _ in 0..3 {
        both(
            native,
            pg,
            &[
                "SELECT COUNT(*) FROM events WHERE payload->>'kind' = 'purchase'",
                "SELECT payload->>'kind', COUNT(*) FROM events GROUP BY payload->>'kind'",
                "SELECT id, payload->'meta'->>'source' FROM events WHERE id < 200",
                "SELECT id FROM events WHERE (payload->>'score')::int > 90",
            ],
        )
        .await?;
    }
    Ok(())
}

async fn point_writes(native: &Client, pg: &tokio_postgres::Client, sizes: &Sizes) -> Result<()> {
    let bump = pg
        .prepare("UPDATE orders SET note = 'touched' WHERE id = $1")
        .await?;
    for step in 0..sizes.point_ops / 2 {
        let changed = native
            .execute(
                "UPDATE customers SET balance = balance + 1.5 WHERE id = $1",
                &[Param::I64(key(step, sizes.customers))],
            )
            .await?;
        expect("a point update", changed as i64, 1)?;
        let changed = pg.execute(&bump, &[&key(step, sizes.orders)]).await?;
        expect("a prepared point update", changed as i64, 1)?;
    }
    // Upserts that hit and miss, and inserts that hand back their key.
    for step in 0..sizes.point_ops / 10 {
        let id = if step % 2 == 0 {
            key(step, sizes.customers)
        } else {
            sizes.customers + step
        };
        native
            .query(
                "INSERT INTO customers VALUES ($1, 'upserted', 'Sofia', 1, 0, true, '2026-01-01 00:00:00') \
                 ON CONFLICT (id) DO UPDATE SET balance = customers.balance + 1",
                &[Param::I64(id)],
            )
            .await?;
    }
    for step in 0..sizes.point_ops / 10 {
        let id = sizes.orders + step;
        let returned = pg
            .query(
                "INSERT INTO orders VALUES ($1, 1, 9.99, 'new', NULL, '2026-01-01 00:00:00') RETURNING id",
                &[&id],
            )
            .await?;
        expect("an INSERT … RETURNING", returned.len() as i64, 1)?;
    }
    Ok(())
}

async fn transactions(native: &Client, pg: &tokio_postgres::Client, sizes: &Sizes) -> Result<()> {
    let base = sizes.orders + sizes.point_ops;
    for step in 0..sizes.point_ops / 10 {
        let tx = native.begin().await?;
        tx.query(
            "INSERT INTO orders VALUES ($1, $2, 25.00, 'new', 'in a transaction', '2026-02-01 00:00:00')",
            &[Param::I64(base + step), Param::I64(key(step, sizes.customers))],
        )
        .await?;
        tx.query(
            "UPDATE customers SET balance = balance - 25 WHERE id = $1",
            &[Param::I64(key(step, sizes.customers))],
        )
        .await?;
        if step % 5 == 4 {
            tx.rollback().await?;
        } else {
            tx.commit().await?;
        }
    }
    for step in 0..sizes.point_ops / 20 {
        let rollback = step % 4 == 3;
        let end = if rollback { "ROLLBACK" } else { "COMMIT" };
        pg.batch_execute(&format!(
            "BEGIN; UPDATE customers SET tier = tier WHERE id = {}; \
             UPDATE orders SET status = 'paid' WHERE id = {}; {end}",
            key(step, sizes.customers),
            key(step, sizes.orders)
        ))
        .await?;
    }
    Ok(())
}

/// Several clients at once on both protocols: point reads, point writes and
/// small scans, as an application server would send them.
async fn concurrent(ends: &Endpoints, native: &Arc<Client>, sizes: &Sizes) -> Result<()> {
    let customers = sizes.customers;
    let per_task = sizes.point_ops / 4;
    let mut tasks = tokio::task::JoinSet::new();
    for task in 0..6i64 {
        let pg = connect_pg(ends).await?;
        tasks.spawn(async move {
            let read = pg
                .prepare("SELECT id, name, balance FROM customers WHERE id = $1")
                .await?;
            let write = pg
                .prepare("UPDATE customers SET active = NOT active WHERE id = $1")
                .await?;
            for step in 0..per_task {
                let id = key(step * 6 + task, customers);
                pg.query(&read, &[&id]).await?;
                if step % 4 == 0 {
                    pg.execute(&write, &[&id]).await?;
                }
                if step % 50 == 0 {
                    pg.simple_query("SELECT city, COUNT(*) FROM customers WHERE tier = 4 GROUP BY city")
                        .await?;
                }
            }
            Ok::<(), Error>(())
        });
    }
    for task in 0..4i64 {
        let native = Arc::clone(native);
        tasks.spawn(async move {
            for step in 0..per_task {
                let id = key(step * 4 + task + 1, customers);
                native
                    .query("SELECT id, city, tier FROM customers WHERE id = $1", &[Param::I64(id)])
                    .await?;
                if step % 4 == 1 {
                    native
                        .query(
                            "UPDATE customers SET balance = balance * 1.0 WHERE id = $1",
                            &[Param::I64(id)],
                        )
                        .await?;
                }
            }
            Ok::<(), Error>(())
        });
    }
    while let Some(joined) = tasks.join_next().await {
        joined??;
    }
    Ok(())
}

async fn bulk_writes(native: &Client, pg: &tokio_postgres::Client, sizes: &Sizes) -> Result<()> {
    let third = sizes.orders / 3;
    native
        .query(
            "UPDATE orders SET status = 'archived' WHERE status = 'shipped' AND id < $1",
            &[Param::I64(third)],
        )
        .await?;
    pg.execute(
        "UPDATE customers SET tier = 5 WHERE city = 'Riga' AND balance > 1200",
        &[],
    )
    .await?;
    let deleted = pg
        .execute(
            "DELETE FROM orders WHERE status = 'cancelled' AND id < $1",
            &[&(sizes.orders / 2)],
        )
        .await?;
    if deleted == 0 {
        return Err("the bulk DELETE removed nothing".into());
    }
    native
        .run("DELETE FROM events WHERE payload->>'kind' = 'logout'")
        .await?;
    Ok(())
}

async fn check_counts_after(
    native: &Client,
    pg: &tokio_postgres::Client,
    sizes: &Sizes,
) -> Result<()> {
    // Every cancelled order below half the original ids is gone.
    expect(
        "cancelled orders left below the cut",
        pg_count(
            pg,
            &format!(
                "SELECT COUNT(*) FROM orders WHERE status = 'cancelled' AND id < {}",
                sizes.orders / 2
            ),
        )
        .await?,
        0,
    )?;
    expect(
        "logout events left",
        native_count(
            native,
            "SELECT COUNT(*) FROM events WHERE payload->>'kind' = 'logout'",
        )
        .await?,
        0,
    )?;
    Ok(())
}
