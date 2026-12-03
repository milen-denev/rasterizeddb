//! The network listener: HTTP/1.1 over TLS 1.3, one request per connection
//! (the client sends `Connection: close`), `POST <path>/wrap`, `POST
//! <path>/unwrap` and `GET /health`, nothing else.
//!
//! Status codes are the client's contract (`rasterizeddb_core::core::tde::kek`):
//! 401, 403 and 404 tell it the key is refused (a running database closes
//! on them), so they are given only for real refusals. A request that is not
//! one is 400, a service fault 5xx, a rate limit 429: all "unavailable" to
//! the client, which retries or stays open. A credential past its end is
//! 503 too: an expiry is not a revocation.
//!
//! An answer to an authenticated caller carries
//! `X-Rdb-Kms-Credential-Expires-In` (seconds until the first of the
//! credentials it used ends): the client warns its operator from it.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Instant;

use base64::Engine;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;
use tokio_rustls::TlsAcceptor;
use zeroize::Zeroizing;

use crate::service::{Event, Outcome, Principal, Service};

const MAX_HEAD: usize = 16 * 1024;

fn b64() -> base64::engine::GeneralPurpose {
    base64::engine::general_purpose::STANDARD
}

/// Binds `addr`; an IPv6 one for IPv6 only, so `[::]:p` and `0.0.0.0:p` can
/// both be listed.
pub fn bind(addr: SocketAddr) -> std::io::Result<TcpListener> {
    let domain = if addr.is_ipv6() { socket2::Domain::IPV6 } else { socket2::Domain::IPV4 };
    let socket = socket2::Socket::new(domain, socket2::Type::STREAM, Some(socket2::Protocol::TCP))?;
    if addr.is_ipv6() {
        socket.set_only_v6(true)?;
    }
    socket.set_reuse_address(true)?;
    socket.set_nonblocking(true)?;
    socket.bind(&addr.into())?;
    socket.listen(1024)?;
    TcpListener::from_std(socket.into())
}

/// Open connections by peer address: one address may hold at most
/// `max_connections_per_ip` of the slots, so a single caller (or one that
/// sends its headers slowly) cannot take them all.
#[derive(Default)]
pub struct PerIp(parking_lot::Mutex<std::collections::HashMap<std::net::IpAddr, usize>>);

struct IpSlot(Arc<PerIp>, std::net::IpAddr);

impl Drop for IpSlot {
    fn drop(&mut self) {
        let mut m = self.0.0.lock();
        if let Some(n) = m.get_mut(&self.1) {
            *n -= 1;
            if *n == 0 {
                m.remove(&self.1);
            }
        }
    }
}

impl PerIp {
    fn take(self: &Arc<Self>, ip: std::net::IpAddr, max: usize) -> Option<IpSlot> {
        let mut m = self.0.lock();
        let n = m.entry(ip).or_default();
        if *n >= max {
            return None;
        }
        *n += 1;
        Some(IpSlot(self.clone(), ip))
    }
}

/// Accepts on `listener` until the process ends.
pub async fn serve(service: Arc<Service>, listener: TcpListener, tls: Arc<crate::tls::Tls>, slots: Arc<Semaphore>, per_ip: Arc<PerIp>) {
    loop {
        let (tcp, peer) = match listener.accept().await {
            Ok(x) => x,
            Err(e) => {
                log::warn!("accept: {e}");
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                continue;
            }
        };
        let Some(ip_slot) = per_ip.take(peer.ip(), service.config.max_connections_per_ip) else {
            log::warn!("peer={peer} refused: {} connections from it already open", service.config.max_connections_per_ip);
            service.metrics.connections_refused.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            drop(tcp);
            continue;
        };
        let Ok(permit) = slots.clone().try_acquire_owned() else {
            // Over the connection limit: closed at once, which the client
            // takes as unavailable.
            log::warn!("peer={peer} refused: {} connections already open", service.config.max_connections);
            service.metrics.connections_refused.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            drop(tcp);
            continue;
        };
        let service = service.clone();
        let acceptor = TlsAcceptor::from(tls.current());
        tokio::spawn(async move {
            connection(service, acceptor, tcp, peer).await;
            drop(permit);
            drop(ip_slot);
        });
    }
}

struct Request {
    method: String,
    path: String,
    bearer: Option<Zeroizing<String>>,
    content_length: Option<usize>,
    chunked: bool,
    body: Zeroizing<Vec<u8>>,
}

enum ReadError {
    /// Answered with this status, nothing else done.
    Status(u16, &'static str),
    /// Nothing to answer: the peer went, or the handshake failed.
    Gone,
}

async fn connection(service: Arc<Service>, acceptor: TlsAcceptor, tcp: TcpStream, peer: SocketAddr) {
    let started = Instant::now();
    let request_id = crate::crypto::random_hex(16);
    let _ = tcp.set_nodelay(true);
    let cfg = &service.config;
    // The handshake and the head within the header timeout.
    let head = tokio::time::timeout(cfg.header_timeout, async {
        let mut tls = acceptor.accept(tcp).await.map_err(|e| {
            log::debug!("peer={peer} TLS handshake failed: {e}");
            service.metrics.handshakes_failed.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            ReadError::Gone
        })?;
        let request = read_head(&mut tls).await;
        Ok::<_, ReadError>((tls, request))
    })
    .await;
    let (mut tls, request) = match head {
        Ok(Ok(x)) => x,
        Ok(Err(_)) => return,
        Err(_) => {
            log::debug!("peer={peer} too slow to send its request");
            return;
        }
    };
    let peer_text = peer.ip().to_string();
    let cert = tls.get_ref().1.peer_certificates().and_then(|c| c.first()).map(|c| c.as_ref().to_vec());
    let request = match request {
        Ok(r) => r,
        Err(ReadError::Status(status, why)) => {
            let _ = respond(&mut tls, status, &request_id, why_body(why).as_bytes(), None, cfg.io_timeout).await;
            log_line(&request_id, &peer_text, "-", "-", "-", status, started);
            return;
        }
        Err(ReadError::Gone) => return,
    };
    // The body within the read timeout.
    let request = match tokio::time::timeout(cfg.io_timeout, read_body(&mut tls, request, cfg.max_body)).await {
        Ok(Ok(r)) => r,
        Ok(Err(ReadError::Status(status, why))) => {
            let _ = respond(&mut tls, status, &request_id, why_body(why).as_bytes(), None, cfg.io_timeout).await;
            log_line(&request_id, &peer_text, "-", "-", "-", status, started);
            return;
        }
        Ok(Err(ReadError::Gone)) | Err(_) => return,
    };

    let (status, body, who, key, op, expires_in) = handle(&service, &request_id, &peer_text, cert.as_deref(), request).await;
    let _ = respond(&mut tls, status, &request_id, &body, expires_in, cfg.io_timeout).await;
    log_line(&request_id, &peer_text, &who, &key, &op, status, started);
}

fn why_body(why: &str) -> String {
    format!("{{\"error\":{}}}", serde_json::to_string(why).expect("a string"))
}

fn log_line(request_id: &str, peer: &str, identity: &str, key: &str, op: &str, status: u16, started: Instant) {
    log::info!(
        target: "rasterizeddb_kms::request",
        "request_id={request_id} peer={peer} identity={identity} key={key} op={op} status={status} duration_ms={:.1}",
        started.elapsed().as_secs_f64() * 1000.0
    );
}

/// Reads up to the end of the headers.
async fn read_head<S: AsyncReadExt + Unpin>(stream: &mut S) -> Result<Request, ReadError> {
    let mut buf = Zeroizing::new(Vec::with_capacity(2048));
    let mut chunk = [0u8; 4096];
    let split = loop {
        if let Some(i) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break i;
        }
        if buf.len() > MAX_HEAD {
            return Err(ReadError::Status(431, "headers too large"));
        }
        let n = stream.read(&mut chunk).await.map_err(|_| ReadError::Gone)?;
        if n == 0 {
            return Err(ReadError::Gone);
        }
        buf.extend_from_slice(&chunk[..n]);
    };
    let head = std::str::from_utf8(&buf[..split]).map_err(|_| ReadError::Status(400, "headers are not text"))?;
    let mut lines = head.split("\r\n");
    let start = lines.next().unwrap_or("");
    let mut parts = start.split(' ');
    let (Some(method), Some(target), Some(version), None) = (parts.next(), parts.next(), parts.next(), parts.next()) else {
        return Err(ReadError::Status(400, "a bad request line"));
    };
    if version != "HTTP/1.1" && version != "HTTP/1.0" {
        return Err(ReadError::Status(505, "HTTP/1.1 only"));
    }
    let mut request = Request {
        method: method.to_string(),
        path: target.split('?').next().unwrap_or("").to_string(),
        bearer: None,
        content_length: None,
        chunked: false,
        body: Zeroizing::new(buf[split + 4..].to_vec()),
    };
    for line in lines {
        let Some((name, value)) = line.split_once(':') else { return Err(ReadError::Status(400, "a bad header line")) };
        let value = value.trim();
        if name.eq_ignore_ascii_case("content-length") {
            let n = value.parse::<usize>().map_err(|_| ReadError::Status(400, "a bad Content-Length"))?;
            if request.content_length.is_some_and(|m| m != n) {
                return Err(ReadError::Status(400, "two Content-Lengths"));
            }
            request.content_length = Some(n);
        } else if name.eq_ignore_ascii_case("transfer-encoding") {
            request.chunked = true;
        } else if name.eq_ignore_ascii_case("authorization") {
            let (scheme, token) = value.split_once(' ').unwrap_or((value, ""));
            if !scheme.eq_ignore_ascii_case("bearer") || token.trim().is_empty() {
                return Err(ReadError::Status(400, "Authorization is Bearer <token>"));
            }
            request.bearer = Some(Zeroizing::new(token.trim().to_string()));
        }
    }
    Ok(request)
}

/// Reads the rest of the body that Content-Length names.
async fn read_body<S: AsyncReadExt + Unpin>(stream: &mut S, mut request: Request, max: usize) -> Result<Request, ReadError> {
    if request.method != "POST" {
        return Ok(request);
    }
    if request.chunked {
        return Err(ReadError::Status(411, "a body with a Content-Length, not chunked"));
    }
    let Some(length) = request.content_length else { return Err(ReadError::Status(411, "Content-Length is required")) };
    if length > max {
        return Err(ReadError::Status(413, "the body is over the limit"));
    }
    let mut chunk = [0u8; 4096];
    while request.body.len() < length {
        let n = stream.read(&mut chunk).await.map_err(|_| ReadError::Gone)?;
        if n == 0 {
            return Err(ReadError::Gone);
        }
        request.body.extend_from_slice(&chunk[..n]);
        if request.body.len() > max {
            return Err(ReadError::Status(413, "the body is over the limit"));
        }
    }
    if request.body.len() != length {
        return Err(ReadError::Status(400, "more bytes than Content-Length"));
    }
    Ok(request)
}

async fn respond<S: AsyncWriteExt + Unpin>(
    stream: &mut S,
    status: u16,
    request_id: &str,
    body: &[u8],
    credential_expires_in: Option<i64>,
    timeout: std::time::Duration,
) -> std::io::Result<()> {
    let reason = match status {
        200 => "OK",
        400 => "Bad Request",
        401 => "Unauthorized",
        403 => "Forbidden",
        404 => "Not Found",
        405 => "Method Not Allowed",
        411 => "Length Required",
        413 => "Content Too Large",
        429 => "Too Many Requests",
        431 => "Request Header Fields Too Large",
        505 => "HTTP Version Not Supported",
        _ => "Service Unavailable",
    };
    let mut out = Zeroizing::new(Vec::with_capacity(256 + body.len()));
    out.extend_from_slice(
        format!(
            "HTTP/1.1 {status} {reason}\r\nContent-Length: {}\r\nConnection: close\r\nCache-Control: no-store\r\n\
             X-Request-Id: {request_id}\r\n{}{}\r\n",
            body.len(),
            if body.is_empty() { "" } else { "Content-Type: application/json\r\n" },
            credential_expires_in.map(|s| format!("X-Rdb-Kms-Credential-Expires-In: {s}\r\n")).unwrap_or_default()
        )
        .as_bytes(),
    );
    out.extend_from_slice(body);
    tokio::time::timeout(timeout, async {
        stream.write_all(&out).await?;
        stream.flush().await?;
        stream.shutdown().await
    })
    .await
    .map_err(|_| std::io::Error::other("write timeout"))?
}

#[derive(serde::Deserialize)]
struct WrapBody {
    key_id: String,
    context: String,
    plaintext: String,
}

impl Drop for WrapBody {
    fn drop(&mut self) {
        zeroize::Zeroize::zeroize(&mut self.plaintext);
    }
}

#[derive(serde::Deserialize)]
struct UnwrapBody {
    key_id: String,
    context: String,
    ciphertext: String,
}

/// What a request is answered with: the status, the body, then the identity,
/// key and operation for the log line, and the seconds the caller's
/// credential still lives (for the answer's header).
type Answer = (u16, Zeroizing<Vec<u8>>, String, String, String, Option<i64>);

/// Decides one request; answers `(status, body, identity, key, op)` for the
/// response and the log line. The audit row is written in here, before the
/// answer exists.
async fn handle(
    service: &Service,
    request_id: &str,
    peer: &str,
    cert: Option<&[u8]>,
    request: Request,
) -> Answer {
    let plain = |status: u16, why: &str| (status, Zeroizing::new(why_body(why).into_bytes()), "-".to_string(), "-".to_string(), "-".to_string(), None);
    let base = service.config.path.as_str();
    let op = match (request.method.as_str(), request.path.as_str()) {
        // 503 on a node that is not serving: a balancer, and the client's
        // list of hosts, move on to the active one.
        // And on one that cannot write its audit: it answers 503 to every
        // call, so nothing should be sent to it.
        ("GET" | "HEAD", "/health") if !service.is_active() => return plain(503, "standby"),
        ("GET" | "HEAD", "/health") if !service.healthy() => return plain(503, "degraded"),
        ("GET" | "HEAD", "/health") => return (200, Zeroizing::new(Vec::new()), "-".into(), "-".into(), "health".into(), None),
        ("POST", p) if p.strip_prefix(base) == Some("/wrap") => "wrap",
        ("POST", p) if p.strip_prefix(base) == Some("/unwrap") => "unwrap",
        (_, p) if p == "/health" || p.strip_prefix(base).is_some_and(|r| r == "/wrap" || r == "/unwrap") => {
            return plain(405, "method not allowed");
        }
        // Not 404: that is "the key is refused" to the client, and a wrong
        // path in a URI is a mistake, not a revocation.
        _ => return plain(400, "no such endpoint"),
    };

    // A node that is not serving answers nothing, and writes nothing (its
    // store may be a replica).
    if !service.is_active() {
        return plain(503, "this node is not serving (standby)");
    }

    // Who: refused before anything else, and audited.
    let principal = service.authenticate(cert, request.bearer.as_ref().map(|t| t.as_str()));
    let limiter_key = match &principal {
        Ok(p) => p.identity.clone(),
        Err(_) => format!("anonymous@{peer}"),
    };
    if !service.admit(&limiter_key) {
        // Not audited: a flood must not become a flood of audit rows.
        service.metrics.rate_limited.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        return (429, Zeroizing::new(why_body("rate limited").into_bytes()), limiter_key, "-".into(), op.into(), None);
    }
    let anonymous = Principal {
        identity: String::new(),
        credential: cert.map_or("none".into(), |d| format!("cert sha256:{}", crate::crypto::sha256_hex(d))),
        expires_at: 0,
    };
    let principal = match principal {
        Ok(p) => p,
        Err(refusal) => {
            return finish(service, request_id, peer, &anonymous, "", 0, "", op, refusal, None).await;
        }
    };

    match op {
        "wrap" => {
            let Ok(body) = serde_json::from_slice::<WrapBody>(&request.body) else {
                return finish(service, request_id, peer, &principal, "", 0, "", op, Outcome::Malformed("the body is not a wrap request"), None).await;
            };
            if let Some(o) = check_fields(&body.key_id, &body.context) {
                return finish(service, request_id, peer, &principal, "", 0, "", op, o, None).await;
            }
            let Ok(plaintext) = b64().decode(body.plaintext.as_bytes()).map(Zeroizing::new) else {
                return finish(service, request_id, peer, &principal, &body.key_id, 0, &body.context, op, Outcome::Malformed("plaintext is not base64"), None).await;
            };
            if plaintext.len() > crate::crypto::MAX_PLAINTEXT || plaintext.is_empty() {
                return finish(service, request_id, peer, &principal, &body.key_id, 0, &body.context, op, Outcome::Malformed("plaintext is 1 byte to 4 KiB"), None).await;
            }
            let (outcome, version) = service.wrap(&principal, &body.key_id, &body.context, &plaintext);
            let answer = match &outcome {
                Outcome::Ok(c) => Some(Zeroizing::new(format!("{{\"ciphertext\":\"{}\"}}", b64().encode(c)).into_bytes())),
                _ => None,
            };
            finish(service, request_id, peer, &principal, &body.key_id, version, &body.context, op, outcome, answer).await
        }
        _ => {
            let Ok(body) = serde_json::from_slice::<UnwrapBody>(&request.body) else {
                return finish(service, request_id, peer, &principal, "", 0, "", op, Outcome::Malformed("the body is not an unwrap request"), None).await;
            };
            if let Some(o) = check_fields(&body.key_id, &body.context) {
                return finish(service, request_id, peer, &principal, "", 0, "", op, o, None).await;
            }
            let Ok(ciphertext) = b64().decode(body.ciphertext.as_bytes()) else {
                return finish(service, request_id, peer, &principal, &body.key_id, 0, &body.context, op, Outcome::Malformed("ciphertext is not base64"), None).await;
            };
            let (outcome, version, plain) = service.unwrap(&principal, &body.key_id, &body.context, &ciphertext);
            let answer = plain.map(|p| {
                let text = Zeroizing::new(b64().encode(&p[..]));
                let mut out = Zeroizing::new(Vec::with_capacity(text.len() + 16));
                out.extend_from_slice(b"{\"plaintext\":\"");
                out.extend_from_slice(text.as_bytes());
                out.extend_from_slice(b"\"}");
                out
            });
            finish(service, request_id, peer, &principal, &body.key_id, version, &body.context, op, outcome, answer).await
        }
    }
}

/// A key id and a context a request may carry: anything else is malformed
/// (and is not written into the audit as it came).
fn check_fields(key_id: &str, context: &str) -> Option<Outcome> {
    if !crate::state::valid_name(key_id) {
        return Some(Outcome::Malformed("not a key id"));
    }
    if context.len() > 1024 || context.chars().any(|c| c.is_control()) {
        return Some(Outcome::Malformed("a context is up to 1 KiB of text"));
    }
    None
}

/// Audits the outcome, then answers it: a request whose row cannot be
/// written is answered 503 and its result is dropped.
#[allow(clippy::too_many_arguments)]
async fn finish(
    service: &Service,
    request_id: &str,
    peer: &str,
    who: &Principal,
    key_id: &str,
    version: u32,
    context: &str,
    op: &str,
    outcome: Outcome,
    answer: Option<Zeroizing<Vec<u8>>>,
) -> Answer {
    let status = outcome.status();
    let label = |s: &str| if s.is_empty() { "-".to_string() } else { s.to_string() };
    let outcome_word = outcome.kind();
    let expires_in = (who.expires_at != 0).then(|| ((who.expires_at - crate::state::now_micros()) / 1_000_000).max(0));
    let audited = service
        .audit(Event {
            request_id,
            identity: &who.identity,
            credential: &who.credential,
            peer,
            key_id,
            key_version: version,
            context,
            operation: op,
            outcome: outcome_word,
            detail: if status == 200 { "" } else { outcome.word() },
        })
        .await;
    if let Err(e) = audited {
        log::error!("request_id={request_id} the audit could not be written ({e}): the answer is withheld");
        service.metrics.request(op, "unavailable");
        return (503, Zeroizing::new(why_body("the audit could not be written").into_bytes()), label(&who.identity), label(key_id), op.to_string(), None);
    }
    service.metrics.request(op, outcome_word);
    let body = match (status, answer) {
        (200, Some(a)) => a,
        (200, None) => Zeroizing::new(why_body("no answer").into_bytes()),
        _ => Zeroizing::new(why_body(outcome.word()).into_bytes()),
    };
    let status = if status == 200 && body.starts_with(b"{\"error\"") { 503 } else { status };
    (status, body, label(&who.identity), label(key_id), op.to_string(), expires_in)
}
