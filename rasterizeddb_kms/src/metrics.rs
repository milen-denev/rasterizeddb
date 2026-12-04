//! What the service counts, and how a monitor reads it.
//!
//! `metrics_listen 127.0.0.1:9464` opens a second, plain-HTTP listener on a
//! loopback address that answers `GET /metrics` in the Prometheus text
//! format: requests by operation and outcome, what was refused before a
//! request existed, the audit's and the backup barrier's failures, the
//! lease, the metadata epoch, and how long until the next credential or CA
//! certificate expires. Nothing in it names a key, an identity or a caller,
//! and nothing secret is ever counted. `admin status` answers the same
//! numbers on the admin socket.
//!
//! The service also tells systemd when it is ready and that it is alive
//! (`Type=notify`, `WatchdogSec=`): a process that stops turning is
//! restarted rather than left holding the port.

use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::time::Instant;

pub const OPS: [&str; 3] = ["wrap", "unwrap", "admin"];
pub const OUTCOMES: [&str; 8] = ["ok", "malformed", "unauthenticated", "denied", "not_found", "expired", "unavailable", "error"];

pub struct Metrics {
    requests: [[AtomicU64; OUTCOMES.len()]; OPS.len()],
    pub rate_limited: AtomicU64,
    pub connections_refused: AtomicU64,
    pub handshakes_failed: AtomicU64,
    pub audit_failures: AtomicU64,
    pub backup_barrier_failures: AtomicU64,
    pub lease_lapses: AtomicU64,
    pub sweep_failures: AtomicU64,
    /// The last audit write failed: the service answers 503 until one works.
    pub audit_broken: AtomicBool,
    /// Microseconds since the epoch; 0 before the first.
    pub last_sweep: AtomicI64,
    pub last_backup_barrier: AtomicI64,
    started: Instant,
}

impl Default for Metrics {
    fn default() -> Self {
        Metrics {
            requests: Default::default(),
            rate_limited: AtomicU64::new(0),
            connections_refused: AtomicU64::new(0),
            handshakes_failed: AtomicU64::new(0),
            audit_failures: AtomicU64::new(0),
            backup_barrier_failures: AtomicU64::new(0),
            lease_lapses: AtomicU64::new(0),
            sweep_failures: AtomicU64::new(0),
            audit_broken: AtomicBool::new(false),
            last_sweep: AtomicI64::new(0),
            last_backup_barrier: AtomicI64::new(0),
            started: Instant::now(),
        }
    }
}

impl Metrics {
    /// One request of `op` ended as `outcome` (words of [`OPS`] and
    /// [`OUTCOMES`]; another outcome counts as `error`).
    pub fn request(&self, op: &str, outcome: &str) {
        let Some(o) = OPS.iter().position(|x| *x == op) else { return };
        let c = OUTCOMES.iter().position(|x| *x == outcome.replace(' ', "_")).unwrap_or(OUTCOMES.len() - 1);
        self.requests[o][c].fetch_add(1, Ordering::Relaxed);
    }

    pub fn requests(&self, op: &str, outcome: &str) -> u64 {
        match (OPS.iter().position(|x| *x == op), OUTCOMES.iter().position(|x| *x == outcome)) {
            (Some(o), Some(c)) => self.requests[o][c].load(Ordering::Relaxed),
            _ => 0,
        }
    }

    pub fn uptime_secs(&self) -> u64 {
        self.started.elapsed().as_secs()
    }

    /// The counters as JSON, for `admin status`.
    pub fn json(&self) -> serde_json::Value {
        let mut requests = serde_json::Map::new();
        for op in OPS {
            let mut by = serde_json::Map::new();
            for outcome in OUTCOMES {
                let n = self.requests(op, outcome);
                if n > 0 {
                    by.insert(outcome.to_string(), n.into());
                }
            }
            requests.insert(op.to_string(), by.into());
        }
        serde_json::json!({
            "uptime_secs": self.uptime_secs(),
            "requests": requests,
            "rate_limited": self.rate_limited.load(Ordering::Relaxed),
            "connections_refused": self.connections_refused.load(Ordering::Relaxed),
            "handshakes_failed": self.handshakes_failed.load(Ordering::Relaxed),
            "audit_failures": self.audit_failures.load(Ordering::Relaxed),
            "audit_broken": self.audit_broken.load(Ordering::Relaxed),
            "backup_barrier_failures": self.backup_barrier_failures.load(Ordering::Relaxed),
            "lease_lapses": self.lease_lapses.load(Ordering::Relaxed),
            "sweep_failures": self.sweep_failures.load(Ordering::Relaxed),
            "last_sweep_us": self.last_sweep.load(Ordering::Relaxed),
            "last_backup_barrier_us": self.last_backup_barrier.load(Ordering::Relaxed),
        })
    }
}

/// What the service itself adds to a scrape (its state, not its counters).
pub struct Gauges {
    pub serving: bool,
    pub standby: bool,
    pub epoch: u64,
    pub keys: usize,
    pub pending: usize,
    pub audit_seq: i64,
    /// Seconds until the first credential (certificate, token) that is still
    /// valid expires; `None` with none.
    pub credential_expiry_secs: Option<i64>,
    /// Seconds until the service's CA certificate expires.
    pub ca_expiry_secs: Option<i64>,
    pub expiring: usize,
    pub lease_remaining_secs: i64,
}

/// The Prometheus text exposition.
pub fn render(m: &Metrics, g: &Gauges) -> String {
    use std::fmt::Write;
    let mut out = String::with_capacity(4096);
    let mut one = |name: &str, kind: &str, help: &str, value: String| {
        let _ = writeln!(out, "# HELP rdb_kms_{name} {help}\n# TYPE rdb_kms_{name} {kind}\nrdb_kms_{name} {value}");
    };
    let b = |v: bool| if v { "1".to_string() } else { "0".to_string() };
    let c = |a: &AtomicU64| a.load(Ordering::Relaxed).to_string();
    one("up", "gauge", "The process answers.", "1".into());
    one("serving", "gauge", "1 while this node holds the lease and answers wrap and unwrap.", b(g.serving));
    one("standby", "gauge", "1 on a node configured as a standby.", b(g.standby));
    one("uptime_seconds", "gauge", "Seconds since the process started.", m.uptime_secs().to_string());
    one("meta_epoch", "gauge", "The metadata's version.", g.epoch.to_string());
    one("keys", "gauge", "Keys known, in any state.", g.keys.to_string());
    one("pending_requests", "gauge", "Operations waiting for another administrator.", g.pending.to_string());
    one("audit_head_seq", "gauge", "The audit's last row.", g.audit_seq.to_string());
    one("lease_remaining_seconds", "gauge", "Seconds this node's lease still runs.", g.lease_remaining_secs.to_string());
    one("audit_broken", "gauge", "1 while the last audit write failed: every request is answered 503.", b(m.audit_broken.load(Ordering::Relaxed)));
    one("audit_failures_total", "counter", "Audit rows that could not be written.", c(&m.audit_failures));
    one("backup_barrier_failures_total", "counter", "New key versions undone (or changes not yet backed up) because the snapshot of the store failed.", c(&m.backup_barrier_failures));
    one("lease_lapses_total", "counter", "Times this node stopped answering because its lease ran out.", c(&m.lease_lapses));
    one("sweep_failures_total", "counter", "Destructions or rotations the hourly sweep could not finish.", c(&m.sweep_failures));
    one("rate_limited_total", "counter", "Requests answered 429.", c(&m.rate_limited));
    one("connections_refused_total", "counter", "Connections closed at accept: over a connection limit.", c(&m.connections_refused));
    one("tls_handshakes_failed_total", "counter", "Connections whose TLS handshake failed (no or a bad client certificate, an expired one).", c(&m.handshakes_failed));
    one("credentials_expiring", "gauge", "Certificates and tokens inside the warning window (expiry_warn_days).", g.expiring.to_string());
    if let Some(s) = g.credential_expiry_secs {
        one("credential_expiry_seconds", "gauge", "Seconds until the next valid certificate or token expires.", s.to_string());
    }
    if let Some(s) = g.ca_expiry_secs {
        one("ca_expiry_seconds", "gauge", "Seconds until the service CA's certificate expires.", s.to_string());
    }
    let age = |a: &AtomicI64| {
        let at = a.load(Ordering::Relaxed);
        if at == 0 { "-1".to_string() } else { ((crate::state::now_micros() - at) / 1_000_000).max(0).to_string() }
    };
    one("last_sweep_age_seconds", "gauge", "Seconds since the hourly sweep last ran (-1: not yet).", age(&m.last_sweep));
    one("last_backup_barrier_age_seconds", "gauge", "Seconds since a snapshot of the store last succeeded for new key material (-1: never).", age(&m.last_backup_barrier));
    let _ = writeln!(out, "# HELP rdb_kms_requests_total Requests by operation and outcome.\n# TYPE rdb_kms_requests_total counter");
    for op in OPS {
        for outcome in OUTCOMES {
            let _ = writeln!(out, "rdb_kms_requests_total{{op=\"{op}\",outcome=\"{outcome}\"}} {}", m.requests(op, outcome));
        }
    }
    out
}

/// Answers `GET /metrics` on `listener` (plain HTTP, a loopback address).
pub async fn serve(service: std::sync::Arc<crate::service::Service>, listener: tokio::net::TcpListener) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    loop {
        let Ok((mut tcp, _)) = listener.accept().await else {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            continue;
        };
        let service = service.clone();
        tokio::spawn(async move {
            let _ = tokio::time::timeout(std::time::Duration::from_secs(5), async {
                let mut buf = [0u8; 2048];
                let mut n = 0;
                while n < buf.len() && !buf[..n].windows(4).any(|w| w == b"\r\n\r\n") {
                    match tcp.read(&mut buf[n..]).await {
                        Ok(0) | Err(_) => return,
                        Ok(k) => n += k,
                    }
                }
                let head = String::from_utf8_lossy(&buf[..n]);
                let mut parts = head.split_whitespace();
                let (status, body) = match (parts.next(), parts.next().map(|p| p.split('?').next().unwrap_or(""))) {
                    (Some("GET"), Some("/metrics")) => ("200 OK", service.metrics_text().await),
                    // The same answer as the TLS listener's /health, for a
                    // local probe: that listener asks every client for a
                    // certificate when `require_client_cert` is on.
                    (Some("GET"), Some("/health")) => match (service.is_active(), service.healthy()) {
                        (true, true) => ("200 OK", "ok\n".to_string()),
                        (true, false) => ("503 Service Unavailable", "degraded\n".to_string()),
                        (false, _) => ("503 Service Unavailable", "standby\n".to_string()),
                    },
                    _ => ("404 Not Found", String::new()),
                };
                let answer = format!(
                    "HTTP/1.1 {status}\r\nContent-Type: text/plain; version=0.0.4\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = tcp.write_all(answer.as_bytes()).await;
                let _ = tcp.shutdown().await;
            })
            .await;
        });
    }
}

/// One message to systemd's notification socket (`READY=1`, `WATCHDOG=1`,
/// `STOPPING=1`); nothing when the service was not started by it.
pub fn sd_notify(state: &str) {
    let Some(path) = std::env::var_os("NOTIFY_SOCKET") else { return };
    let Ok(socket) = std::os::unix::net::UnixDatagram::unbound() else { return };
    use std::os::unix::ffi::OsStrExt;
    let bytes = path.as_bytes();
    let sent = if let Some(name) = bytes.strip_prefix(b"@") {
        #[cfg(target_os = "linux")]
        {
            use std::os::linux::net::SocketAddrExt;
            std::os::unix::net::SocketAddr::from_abstract_name(name).and_then(|a| socket.send_to_addr(state.as_bytes(), &a))
        }
        #[cfg(not(target_os = "linux"))]
        {
            let _ = name;
            Err(std::io::Error::other("no abstract sockets here"))
        }
    } else {
        socket.send_to(state.as_bytes(), std::path::Path::new(&path))
    };
    if let Err(e) = sent {
        log::debug!("sd_notify {state}: {e}");
    }
}

/// How often to tell systemd the service is alive: half of `WatchdogSec`,
/// when the unit sets one for this process.
pub fn watchdog_interval() -> Option<std::time::Duration> {
    let usec: u64 = std::env::var("WATCHDOG_USEC").ok()?.parse().ok()?;
    if let Ok(pid) = std::env::var("WATCHDOG_PID") {
        if pid.parse::<u32>().ok() != Some(std::process::id()) {
            return None;
        }
    }
    (usec > 0).then(|| std::time::Duration::from_micros(usec / 2))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn requests_are_counted_and_rendered() {
        let m = Metrics::default();
        m.request("wrap", "ok");
        m.request("wrap", "ok");
        m.request("unwrap", "not found");
        m.request("unwrap", "something else");
        m.request("nothing", "ok");
        assert_eq!(m.requests("wrap", "ok"), 2);
        assert_eq!(m.requests("unwrap", "not_found"), 1);
        assert_eq!(m.requests("unwrap", "error"), 1);
        let g = Gauges {
            serving: true,
            standby: false,
            epoch: 7,
            keys: 2,
            pending: 0,
            audit_seq: 41,
            credential_expiry_secs: Some(86_400),
            ca_expiry_secs: None,
            expiring: 1,
            lease_remaining_secs: 20,
        };
        let text = render(&m, &g);
        assert!(text.contains("rdb_kms_requests_total{op=\"wrap\",outcome=\"ok\"} 2"), "{text}");
        assert!(text.contains("rdb_kms_serving 1"));
        assert!(text.contains("rdb_kms_meta_epoch 7"));
        assert!(text.contains("rdb_kms_credential_expiry_seconds 86400"));
        assert!(!text.contains("ca_expiry_seconds"));
        assert_eq!(m.json()["requests"]["wrap"]["ok"], 2);
    }
}
