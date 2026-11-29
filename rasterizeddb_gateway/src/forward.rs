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

use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};

use crate::state::Shared;

/// The ports a forward may target on a shard.
pub const TARGET_PORTS: [u16; 7] = [3306, 1433, 6379, 7171, 9092, 5672, 1883];
/// The ports a forward may listen on.
pub const LISTEN_RANGE: std::ops::RangeInclusive<u16> = 20_000..=39_999;

fn open() -> &'static Mutex<HashMap<u16, (String, tokio::task::AbortHandle)>> {
    static OPEN: OnceLock<Mutex<HashMap<u16, (String, tokio::task::AbortHandle)>>> = OnceLock::new();
    OPEN.get_or_init(|| Mutex::new(HashMap::new()))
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

/// Opens (or re-targets) the forward on `port`.
pub async fn start(port: u16, target: String) -> Result<(), String> {
    // Asked again for the same target (a portal retrying, a restart's
    // replay): it is open, and stays so.
    if open().lock().unwrap_or_else(|e| e.into_inner()).get(&port).is_some_and(|(t, _)| *t == target) {
        return Ok(());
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
    let task = tokio::spawn(async move {
        loop {
            let Ok((mut client, from)) = listener.accept().await else { continue };
            let t = t2.clone();
            tokio::spawn(async move {
                match tokio::net::TcpStream::connect(&t).await {
                    Ok(mut shard) => {
                        let _ = client.set_nodelay(true);
                        let _ = shard.set_nodelay(true);
                        let _ = tokio::io::copy_bidirectional(&mut client, &mut shard).await;
                    }
                    Err(e) => log::warn!("forward {port} from {from}: {t}: {e}"),
                }
            });
        }
    });
    open().lock().unwrap_or_else(|e| e.into_inner()).insert(port, (target, task.abort_handle()));
    Ok(())
}

/// Closes the forward on `port` (its open connections end with it).
pub fn stop(port: u16) -> bool {
    match open().lock().unwrap_or_else(|e| e.into_inner()).remove(&port) {
        Some((_, h)) => {
            h.abort();
            true
        }
        None => false,
    }
}

/// The forwards open now: `(port, target)`.
pub fn list() -> Vec<(u16, String)> {
    let mut v: Vec<(u16, String)> = open().lock().unwrap_or_else(|e| e.into_inner()).iter().map(|(p, (t, _))| (*p, t.clone())).collect();
    v.sort();
    v
}

/// The stored forwards opened again (at start).
pub async fn restore(store: &rasterizeddb_client::Client, shared: &Arc<Shared>) {
    let Ok(rows) = store.run("SELECT port, target FROM gateway_forwards").await else { return };
    for r in rows.iter() {
        let (Ok(port), Ok(target)) = (r.get::<i64>(0), r.get::<String>(1)) else { continue };
        let Ok(port) = u16::try_from(port) else { continue };
        if let Err(e) = check(shared, port, &target) {
            log::warn!("forward {port} → {target} not opened: {e}");
            continue;
        }
        if let Err(e) = start(port, target.clone()).await {
            log::warn!("forward {port} → {target}: {e}");
        }
    }
}
