//! Port forwards: a port of this gateway carried, byte for byte, to one
//! shard's MySQL (3306), SQL Server (1433), Redis (6379), broker (7171),
//! Kafka (9092), AMQP (5672) or MQTT (1883) listener. Those protocols carry
//! the login inside TLS, so the gateway cannot route by user as it does
//! PostgreSQL and native logins; a deployment gets a port of its own for
//! each instead, and the shard does the TLS and the login.
//!
//! A forward only ever reaches a shard of the map, on one of those ports:
//! never an open proxy. Kept in the store (`gateway_forwards`) and opened again at
//! start; managed through the configuration API (`/v1/forwards`).
//!
//! A forward's `label` names the deployment's database: with the
//! `firewall` feature that database's rule is applied to every connection
//! at accept (a refused one is closed before a byte is read or the shard is
//! dialled), and each forwarded connection is closed as soon as a changed
//! rule no longer admits it. A forward without a label has no database and
//! no rule.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};

use crate::state::Shared;

/// The ports a forward may target on a shard.
pub const TARGET_PORTS: [u16; 7] = [3306, 1433, 6379, 7171, 9092, 5672, 1883];
/// The ports a forward may listen on.
pub const LISTEN_RANGE: std::ops::RangeInclusive<u16> = 20_000..=39_999;

/// An open forward: its target, its label and its listener's task.
struct Open {
    target: String,
    label: String,
    task: tokio::task::AbortHandle,
}

fn open() -> &'static Mutex<HashMap<u16, Open>> {
    static OPEN: OnceLock<Mutex<HashMap<u16, Open>>> = OnceLock::new();
    OPEN.get_or_init(|| Mutex::new(HashMap::new()))
}

/// The label (database) of the forward on `port` now.
pub fn label_of(port: u16) -> Option<String> {
    open().lock().unwrap_or_else(|e| e.into_inner()).get(&port).map(|o| o.label.clone())
}

/// Why `target` (`[ipv6]:port` or `host:port`) may not be forwarded to.
pub fn check(shared: &Shared, port: u16, target: &str) -> Result<(), String> {
    if !LISTEN_RANGE.contains(&port) {
        return Err(format!("a forward listens on {} to {}", LISTEN_RANGE.start(), LISTEN_RANGE.end()));
    }
    let (host, tport) = target.rsplit_once(':').ok_or("the target is host:port")?;
    let tport: u16 = tport.parse().map_err(|_| "the target's port is a number")?;
    if !TARGET_PORTS.contains(&tport) {
        return Err("a forward reaches a shard's MySQL (3306), SQL Server (1433), Redis (6379), broker (7171), Kafka (9092), AMQP (5672) or MQTT (1883) port only".into());
    }
    let host = host.trim_start_matches('[').trim_end_matches(']');
    let map = shared.map.get();
    let known = map.shards().iter().any(|s| {
        let a = s.addr.to_string();
        let h = a.rsplit_once(':').map(|(h, _)| h).unwrap_or(&a).trim_start_matches('[').trim_end_matches(']').to_string();
        h == host
    });
    if !known {
        return Err(format!("{host} is no shard of the map"));
    }
    Ok(())
}

/// Opens (or re-targets, or re-labels) the forward on `port`.
pub async fn start(port: u16, target: String, label: String) -> Result<(), String> {
    // Asked again for the same target (a portal retrying, a restart's
    // replay): it is open, and stays so; a new label applies from the next
    // connection (and to the open ones at the next rule change).
    {
        let mut g = open().lock().unwrap_or_else(|e| e.into_inner());
        if let Some(o) = g.get_mut(&port)
            && o.target == target
        {
            o.label = label;
            return Ok(());
        }
    }
    // A re-target: the old listener goes when its task is next polled, not
    // at `abort`, so the port is free a moment later.
    stop(port);
    let mut tries = 0;
    let listener = loop {
        match tokio::net::TcpListener::bind(("::", port)).await {
            Ok(l) => break l,
            Err(e) if e.kind() == std::io::ErrorKind::AddrInUse && tries < 20 => {
                tries += 1;
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            }
            Err(e) => return Err(format!("port {port}: {e}")),
        }
    };
    let t2 = target.clone();
    // The label given here until the forward is in the table (a connection
    // may be accepted before it is), then the table's.
    #[cfg(feature = "firewall")]
    let initial = label.clone();
    let task = tokio::spawn(async move {
        loop {
            let Ok((client, from)) = listener.accept().await else { continue };
            #[cfg(feature = "firewall")]
            let (label, fw_rx) = {
                let rx = crate::firewall::global().subscribe();
                let label = label_of(port).unwrap_or_else(|| initial.clone());
                if !label.is_empty() && !crate::firewall::global().admit(&label, Some(from.ip()), "forward") {
                    drop(client);
                    continue;
                }
                (label, rx)
            };
            let t = t2.clone();
            tokio::spawn(async move {
                let mut client = client;
                match tokio::net::TcpStream::connect(&t).await {
                    Ok(mut shard) => {
                        let _ = client.set_nodelay(true);
                        let _ = shard.set_nodelay(true);
                        #[cfg(feature = "firewall")]
                        tokio::select! {
                            _ = tokio::io::copy_bidirectional(&mut client, &mut shard) => {}
                            _ = refused_later(port, label.clone(), from.ip(), fw_rx) => {
                                log::info!("firewall: closed a forwarded connection (port {port}, database {label:?}) from {}: a rule changed", crate::firewall::normalise(from.ip()));
                            }
                        }
                        #[cfg(not(feature = "firewall"))]
                        let _ = tokio::io::copy_bidirectional(&mut client, &mut shard).await;
                    }
                    Err(e) => log::warn!("forward {port} from {from}: {t}: {e}"),
                }
            });
        }
    });
    open().lock().unwrap_or_else(|e| e.into_inner()).insert(port, Open { target, label, task: task.abort_handle() });
    Ok(())
}

/// Until a rule change no longer admits `ip` to the forward's database
/// (its label now, or the one it was accepted under once it is gone).
#[cfg(feature = "firewall")]
async fn refused_later(port: u16, accepted_under: String, ip: std::net::IpAddr, mut rx: tokio::sync::watch::Receiver<u64>) {
    loop {
        if rx.changed().await.is_err() {
            return std::future::pending().await;
        }
        let label = label_of(port).unwrap_or_else(|| accepted_under.clone());
        if !label.is_empty() && !crate::firewall::global().allows(&label, Some(ip)) {
            return;
        }
    }
}

/// Closes the forward on `port` (its open connections end with it).
pub fn stop(port: u16) -> bool {
    match open().lock().unwrap_or_else(|e| e.into_inner()).remove(&port) {
        Some(o) => {
            o.task.abort();
            true
        }
        None => false,
    }
}

/// The forwards open now: `(port, target, label)`.
pub fn list() -> Vec<(u16, String, String)> {
    let mut v: Vec<(u16, String, String)> =
        open().lock().unwrap_or_else(|e| e.into_inner()).iter().map(|(p, o)| (*p, o.target.clone(), o.label.clone())).collect();
    v.sort();
    v
}

/// The stored forwards opened again (at start).
pub async fn restore(store: &rasterizeddb_client::Client, shared: &Arc<Shared>) {
    let Ok(rows) = store.run("SELECT port, target, label FROM gateway_forwards").await else { return };
    for r in rows.iter() {
        let (Ok(port), Ok(target)) = (r.get::<i64>(0), r.get::<String>(1)) else { continue };
        let label = r.get::<String>(2).unwrap_or_default();
        let Ok(port) = u16::try_from(port) else { continue };
        if let Err(e) = check(shared, port, &target) {
            log::warn!("forward {port} → {target} not opened: {e}");
            continue;
        }
        if let Err(e) = start(port, target.clone(), label).await {
            log::warn!("forward {port} → {target}: {e}");
        }
    }
}

#[cfg(all(test, feature = "firewall"))]
mod tests {
    use std::time::Duration;

    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use crate::firewall::{self, Rule};

    fn rule(mode: &str, cidrs: &[&str]) -> Rule {
        Rule::parse(mode, &cidrs.iter().map(|c| c.to_string()).collect::<Vec<_>>(), 0).unwrap()
    }

    #[tokio::test]
    async fn a_forward_applies_its_databases_rule() {
        let fw = firewall::test_loaded();
        fw.set("fw_fwd", rule("allow", &["10.0.0.0/8"]));
        // The "shard": echoes what it reads.
        let shard = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let target = shard.local_addr().unwrap().to_string();
        let accepted = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let a2 = accepted.clone();
        tokio::spawn(async move {
            while let Ok((mut s, _)) = shard.accept().await {
                a2.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                tokio::spawn(async move {
                    let mut b = [0u8; 64];
                    while let Ok(n) = s.read(&mut b).await {
                        if n == 0 || s.write_all(&b[..n]).await.is_err() {
                            break;
                        }
                    }
                });
            }
        });
        let port = 30_000 + (std::process::id() % 9_000) as u16;
        super::start(port, target, "fw_fwd".into()).await.expect("the forward opens");
        // Over the dual-stack listener a 127.0.0.1 client is ::ffff:127.0.0.1,
        // matched as IPv4.
        let mut c = tokio::net::TcpStream::connect(("127.0.0.1", port)).await.unwrap();
        let mut b = [0u8; 8];
        let n = tokio::time::timeout(Duration::from_secs(5), c.read(&mut b)).await.expect("closed at once");
        assert!(matches!(n, Ok(0) | Err(_)), "refused: closed");
        assert_eq!(accepted.load(std::sync::atomic::Ordering::SeqCst), 0, "the shard was never dialled");
        assert_eq!(fw.refused("fw_fwd"), 1);

        fw.set("fw_fwd", rule("allow", &["127.0.0.1/32"]));
        let mut c = tokio::net::TcpStream::connect(("127.0.0.1", port)).await.unwrap();
        c.write_all(b"ping").await.unwrap();
        let mut got = [0u8; 4];
        tokio::time::timeout(Duration::from_secs(5), c.read_exact(&mut got)).await.unwrap().unwrap();
        assert_eq!(&got, b"ping", "admitted and relayed");
        // A rule that refuses it closes the open connection.
        fw.set("fw_fwd", rule("deny", &["::ffff:127.0.0.0/104"]));
        let n = tokio::time::timeout(Duration::from_secs(5), c.read(&mut b)).await.expect("closed at once");
        assert!(matches!(n, Ok(0) | Err(_)), "closed by the rule change");
        assert!(super::stop(port));
    }
}
