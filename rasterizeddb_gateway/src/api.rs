//! The configuration API (feature `config_api`): HTTP with a bearer token,
//! on `api_listen`, its configuration kept in a local embedded RasterizedDB
//! in `config_dir` (low-memory mode, always).
//!
//! The port is meant to be reachable only from the operator's own network
//! (firewall it from everyone else): there is no TLS of its own. Every
//! request carries `Authorization: Bearer <token>`, the token read from
//! `api_token_file` at start (only its SHA-256 is kept) and compared in
//! constant time. Every request that changes something is written to the
//! store's audit log.
//!
//! | method | path | does |
//! |---|---|---|
//! | GET | `/v1/health` | `{"ok": true}` |
//! | GET | `/v1/gateway` | `SHOW GATEWAY`'s rows as an object |
//! | GET | `/v1/shards[/{id}]` | the shard map (epoch, shards, text), or one shard |
//! | POST | `/v1/shards` | `{"id", "address", "standbys"?}`: a shard added, owning nothing yet |
//! | PATCH | `/v1/shards/{id}` | `{"address"?, "standbys"?}`: where a shard is reached |
//! | DELETE | `/v1/shards/{id}` | a shard that owns no range (and, with the enterprise gateway, holds no routed tenant) leaves the map |
//! | GET | `/v1/handover` | this process and the one it took over from: `{"pid", "version", "old_process": null \| {"pid", "known", "version", "sessions", "leaving", "ms_left"}}` ([`crate::linger`]) |
//! | POST | `/v1/handover/drain` | `{"spread_secs"?: 0}`: the process this one took over from ends its sessions now, idle ones over that many seconds; `409` when there is none |
//! | GET | `/v1/overview` | every shard's status (reachable, round trip, epochs) and backup status, and the gateway's counters: one call for a dashboard |
//! | GET | `/v1/shards/{id}/status` | reachable, `round_trip_ms` (a Hello on an open connection), `connect_ms` (the poll's own dial: TCP, TLS, handshake), map and schema epoch |
//! | GET | `/v1/shards/{id}/{view}` | the shard's own view as rows ([`SHARD_VIEWS`]); `?database=` for the per-database ones |
//! | PUT | `/v1/shards/{id}/hold` | (setting `shard_hold`) `{"secs"?: 30, "until_restarted"?: true}`: work that would start on the shard waits, 120 s at most. `until_restarted`: until another run of the shard answers. `{"renew": true, "secs"}`: the hold in force lasts that long from now (`409` when there is none) |
//! | GET | `/v1/shards/{id}/hold` | what the hold waits for: `{"held", "ms_left", "busy", "waiting", "until_restarted", "forwarded", "pinned", "oldest": [{"database", "role", "ms"}]}`. `pinned`: the sessions that end with the shard's restart, for a temporary table, an advisory lock or a cursor there; null when not known (`session_state_lost = keep`) |
//! | DELETE | `/v1/shards/{id}/hold` | the hold ends |
//! | POST | `/v1/shards/{id}/end-transactions` | (setting `shard_hold`) `{"older_than_secs": N}`: ends the sessions whose transaction or statement has run that long, `57P01` |
//! | POST | `/v1/shards/{id}/prepare-stop` | `{"timeout_secs"?: 90}` (1 to 600): `SELECT rdb_prepare_restart()` on the shard: the slow part of its stop, done while it serves; `501` from a shard before 1.2.10, `504` when it is not done in that time (the shard goes on with it) |
//! | POST | `/v1/shards/{id}/backup` | `{"kind": "database" \| "wal" \| "prune" \| "rollover"}`: `BACKUP DATABASE`, `BACKUP WAL` (a point-in-time barrier), `BACKUP PRUNE`, `BACKUP ROLLOVER` (a new generation; the old one deleted) |
//!
//! A view's rows come back as objects keyed by column, numbers and booleans
//! as such; each call is one statement on the shard, as its operator.
//! | GET | `/v1/settings` | the settings stored here |
//! | PUT | `/v1/settings/{key}` | `{"value": "…"}`: checked as a config line, stored; applied at the next start |
//! | DELETE | `/v1/settings/{key}` | forgets a stored setting |
//! | GET | `/v1/firewall` | (feature `firewall`) every database's IP rule: `{"rules": [{"database", "mode", "cidrs", "updated_at", "refused"}], "state"}` |
//! | GET | `/v1/firewall/{database}` | its rule, or `{"database", "mode": "off", "cidrs": []}`; `refused` counts connections refused since start |
//! | PUT | `/v1/firewall/{database}` | `{"mode": "allow" \| "deny" \| "off", "cidrs": [...]}` (at most 256 addresses or CIDRs): stored, then in force at once; open sessions it refuses are closed |
//! | DELETE | `/v1/firewall/{database}` | the rule off |
//! | GET | `/v1/forwards` | the port forwards open now ([`crate::forward`]): `{"forwards": [{"port", "target", "label", "tls"}]}` |
//! | PUT | `/v1/forwards/{port}` | `{"target": "[addr]:port", "label"?, "tls"?: "passthrough" \| "terminate"}`: gateway port `{port}` (20000 to 39999) carried to that shard listener (3306, 1433, 6379, 7171, 9092, 5672 or 1883 of a shard of the map); `label` is the deployment's database, whose firewall rule applies. `tls`: `passthrough` (the default: bytes as they are, the shard's certificate) or `terminate` (the gateway's public certificate to the client, the shard's verified against the cluster CA; not for 3306 and 1433, `400`; `409` when the gateway has no `tls_cert` or no `shard_trust = ca:`). Stored, then open at once; the same again changes nothing, another target or mode re-opens the port and closes its connections |
//! | DELETE | `/v1/forwards/{port}` | the forward closed (its connections with it) and forgotten |
//! | POST | `/v1/sql` | (setting `api_sql`) statements run as a database role that proves itself with its password, not with the bearer token: [`crate::api_sql`] |
//! | GET | `/v1/audit?limit=N` | the latest changes: when, method, path, status, `actor` (the caller's `X-Rdb-Actor` header, when it sent one), `from` (its address), and the error of a refused one |
//!
//! A map edit is published one epoch up on every shard, then here and in
//! the map file. Editors take turns; sessions never wait for one. A
//! session pinned to a database its shard holds whole does not see the
//! epoch move at all, and a range-routed one is refused once before effect
//! and retried.
//!
//! A hook crate adds its own paths under the same `/v1/shards/{id}`
//! ([`ApiExtension`]): the enterprise gateway's tenants, hosting and
//! routes.
//!
//! Stored settings are applied over the config file at start: what the API
//! set is what the gateway runs with.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use crate::state::Shared;
use rasterizeddb_router::shard_map::ShardMap;

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// A reply: HTTP status and JSON body.
pub type Reply = (u16, Value);

/// What an extension's handler gets.
pub struct ApiContext {
    pub shared: Arc<Shared>,
    pub store: Arc<rasterizeddb_client::Client>,
}

/// Paths a hook crate serves (module docs). Called for every request the
/// gateway's own paths do not answer, after the token is checked.
pub trait ApiExtension: Send + Sync {
    /// Statements run on the store at start (its own tables).
    fn schema(&self) -> Vec<String> {
        Vec::new()
    }
    /// Run once at start, after the schema: load what it keeps.
    fn load<'a>(&'a self, _store: &'a rasterizeddb_client::Client) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async { Ok(()) })
    }
    fn handle<'a>(&'a self, ctx: &'a ApiContext, method: &'a str, path: &'a str, query: &'a str, body: &'a Value) -> Option<BoxFuture<'a, Reply>>;
    /// The store, once open, with the runtime the API runs on: for an
    /// extension that keeps more in it (the embedded engine is one per
    /// process, so it must not open one of its own).
    fn store_ready(&self, _store: Arc<rasterizeddb_client::Client>, _rt: tokio::runtime::Handle) {}
    /// Whether shard `id` may leave the map (`DELETE /v1/shards/{id}`):
    /// `Err` with why not (a tenant still routed there).
    fn may_remove_shard<'a>(&'a self, _ctx: &'a ApiContext, _id: u32) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async { Ok(()) })
    }
    /// The gateway is stopping, its sessions drained (or past the drain
    /// deadline): the last chance to write what it keeps in memory.
    fn shutdown(&self) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }
    /// At a handover (`crate::handover`), in the process that drained:
    /// what was counted since [`ApiExtension::shutdown`] wrote the store,
    /// which is the new process's now. Opaque bytes, read back by
    /// [`ApiExtension::handover_import`] of the same build or a later one.
    fn handover_export(&self) -> BoxFuture<'_, Vec<u8>> {
        Box::pin(async { Vec::new() })
    }
    /// After a handover, in the process that stays with the sessions it has
    /// (`crate::linger`): the store is another's from here on.
    /// [`ApiExtension::handover_export`] is then asked for more than once, and
    /// each time gives what was counted since, as text.
    fn handed_over(&self) {}
    /// The routes the API keeps, `(database, role)` to where they go, for the
    /// process that stays; `None`: it does not keep them.
    fn routes(&self) -> Option<std::collections::BTreeMap<(String, String), String>> {
        None
    }
    /// In the process that stays: these are the routes now
    /// ([`ApiExtension::routes`]), each changed one set as an edit sets it.
    fn follow_routes(&self, _routes: &std::collections::BTreeMap<(String, String), String>) {}
    /// Each route with sessions here: the database, the role, the sessions,
    /// those in a transaction, and the pooled shard sessions.
    fn route_counts(&self) -> Vec<(String, String, usize, usize, usize)> {
        Vec::new()
    }
    /// The client statistics, as the API lists them.
    fn clients(&self) -> Vec<Value> {
        Vec::new()
    }
    /// In the process that stays: `database` was dropped, its sessions here
    /// are ended.
    fn database_ended(&self, _database: &str) {}
    /// In the process that took over: the drained one's last counts, to
    /// add to its own.
    fn handover_import(&self, _state: Vec<u8>) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }
}

/// A string as an SQL literal.
pub fn sql_text(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

fn sha256(b: &[u8]) -> [u8; 32] {
    crate::scram::sha256(b)
}

/// An embedded store's password off unix: `<dir>.login`, made on first use.
/// The gateway's configuration store and the enterprise statistics history
/// both take it.
#[cfg(not(unix))]
pub fn store_password(dir: &std::path::Path) -> Result<String, String> {
    let path = dir.with_extension("login");
    match std::fs::read_to_string(&path) {
        Ok(p) if !p.trim().is_empty() => return Ok(p.trim().to_string()),
        Ok(_) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(format!("{}: {e}", path.display())),
    }
    let mut bytes = [0u8; 32];
    aws_lc_rs::rand::fill(&mut bytes).map_err(|_| "no random bytes for the configuration store's password".to_string())?;
    let password: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
    std::fs::write(&path, &password).map_err(|e| format!("{}: {e}", path.display()))?;
    Ok(password)
}

/// The store: opened (or made) in `dir`, low-memory, its tables in place.
pub async fn open_store(dir: &std::path::Path) -> Result<(rasterizeddb_embedded::Embedded, rasterizeddb_client::Client), String> {
    std::fs::create_dir_all(dir).map_err(|e| format!("{}: {e}", dir.display()))?;
    let builder = rasterizeddb_embedded::Builder::open(dir).low_memory();
    // Off unix the store's endpoint is a loopback TCP port, which takes a
    // login: a random password made with the store and kept beside it.
    #[cfg(not(unix))]
    let builder = builder.password("gateway", store_password(dir)?);
    let db = builder
        .start()
        .await
        .map_err(|e| format!("the configuration store in {}: {e}", dir.display()))?;
    let client = db.connect().await.map_err(|e| format!("the configuration store: {e}"))?;
    for sql in [
        "CREATE TABLE IF NOT EXISTS gateway_settings (name TEXT PRIMARY KEY, value TEXT NOT NULL, updated_at BIGINT NOT NULL)",
        "CREATE TABLE IF NOT EXISTS api_audit (at BIGINT NOT NULL, method TEXT NOT NULL, path TEXT NOT NULL, status BIGINT NOT NULL, detail TEXT NOT NULL)",
        crate::forward::TABLE,
    ] {
        client.run(sql).await.map_err(|e| format!("the configuration store: {e}"))?;
    }
    crate::forward::migrate(&client).await.map_err(|e| format!("the configuration store: {e}"))?;
    Ok((db, client))
}

/// The settings stored, `(name, value)`, in name order.
pub async fn stored_settings(store: &rasterizeddb_client::Client) -> Result<Vec<(String, String)>, String> {
    let rows = store.run("SELECT name, value FROM gateway_settings ORDER BY name").await.map_err(|e| e.to_string())?;
    let mut out = Vec::with_capacity(rows.len());
    for r in rows.iter() {
        out.push((r.get::<String>(0).map_err(|e| e.to_string())?, r.get::<String>(1).map_err(|e| e.to_string())?));
    }
    Ok(out)
}

fn now_secs() -> i64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_secs() as i64).unwrap_or(0)
}

/// Serves the API until its task is aborted: requests accepted by then are
/// answered all the same.
pub async fn serve(
    shared: Arc<Shared>,
    addr: std::net::SocketAddr,
    token_hash: [u8; 32],
    store: Arc<rasterizeddb_client::Client>,
    ext: Option<Arc<dyn ApiExtension>>,
) {
    // The forwards kept, opened again (they need the map: it is loaded).
    crate::forward::restore(&store, &shared).await;
    let listener = match crate::bind_side(addr).await {
        Ok(l) => l,
        Err(e) => {
            log::error!("configuration API {addr}: {e}");
            return;
        }
    };
    log::info!("configuration API on http://{addr}");
    let ctx = Arc::new(ApiContext { shared, store });
    loop {
        let Ok((mut s, peer)) = listener.accept().await else { continue };
        let ctx = ctx.clone();
        let ext = ext.clone();
        let open = ctx.shared.drain.api_connection();
        tokio::spawn(async move {
            let _open = open;
            // What an answer of the SQL endpoint takes, until it is written.
            let mut held = None;
            let read = read_request(&mut s).await;
            // `Some(None)`: read when the store was being closed for the
            // process that takes over, which is asked the next time.
            let on_store = match &read {
                Ok(req) if !is_sql_path(&req.path) => Some(ctx.shared.drain.store_request()),
                _ => None,
            };
            let reply = match read {
                Ok(_) if matches!(on_store, Some(None)) => {
                    (503, json!({ "error": "the gateway is handing over to a new process; ask again" }))
                }
                Ok(req) => {
                    let mut r = answer(&ctx, ext.as_deref(), &token_hash, &req, &mut held).await;
                    if req.method != "GET" && r.0 != 401 && !is_sql_path(&req.path) {
                        // Whatever became of it, a part of it may be done.
                        let secret = req.path.contains("/roles/") || req.path.trim_end_matches('/').ends_with("/password");
                        if !crate::linger::confirm(&ctx.shared, secret).await {
                            r = (502, json!({ "error": "done here, but the process this one took over from neither answers nor ends, and may still serve sessions as before: end it, then repeat the request", "answer": r.1 }));
                        }
                    }
                    if req.method != "GET" && r.0 != 401 && !is_sql_path(&req.path) {
                        let detail = if r.0 < 300 { String::new() } else { r.1.to_string() };
                        // `actor @ peer: detail`, read apart again by GET /v1/audit.
                        let who = match &req.actor {
                            Some(a) => format!("{a} @ {peer}"),
                            None => peer.to_string(),
                        };
                        let _ = ctx
                            .store
                            .run(&format!(
                                "INSERT INTO api_audit (at, method, path, status, detail) VALUES ({}, {}, {}, {}, {})",
                                now_secs(),
                                sql_text(&req.method),
                                sql_text(&req.path),
                                r.0,
                                sql_text(&format!("{who}: {detail}"))
                            ))
                            .await;
                    }
                    r
                }
                Err((status, msg)) => (status, json!({ "error": msg })),
            };
            drop(on_store);
            let status = reply.0;
            let body = reply.1.to_string();
            drop(reply);
            let reason = match status {
                200 => "OK",
                201 => "Created",
                204 => "No Content",
                400 => "Bad Request",
                401 => "Unauthorized",
                403 => "Forbidden",
                429 => "Too Many Requests",
                502 => "Bad Gateway",
                503 => "Service Unavailable",
                404 => "Not Found",
                405 => "Method Not Allowed",
                409 => "Conflict",
                412 => "Precondition Failed",
                501 => "Not Implemented",
                504 => "Gateway Timeout",
                413 => "Payload Too Large",
                _ => "Error",
            };
            let head = format!(
                "HTTP/1.1 {} {reason}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                status,
                body.len()
            );
            // A caller that does not read its answer does not keep it here.
            let time = std::time::Duration::from_secs(30 + (body.len() / crate::pg::LEAST_RATE) as u64);
            let write = async {
                s.write_all(head.as_bytes()).await?;
                s.write_all(body.as_bytes()).await?;
                s.shutdown().await
            };
            let _ = tokio::time::timeout(time, write).await;
            drop(body);
            drop(held);
        });
    }
}

pub struct Request {
    pub method: String,
    pub path: String,
    pub query: String,
    pub token: Option<String>,
    /// `X-Rdb-Actor`: who the caller says is acting (an operator's name in
    /// a console), for the audit log. The token alone authorises; this
    /// only names.
    pub actor: Option<String>,
    /// `If-None-Match: *`: a PUT that makes a thing and must not change one
    /// that is there. An extension's path reads it as `only_new=1` in the
    /// query.
    pub only_new: bool,
    pub body: Vec<u8>,
}

/// One HTTP/1.1 request: head within 16 KiB, body within 1 MiB, in 10 s.
async fn read_request(s: &mut tokio::net::TcpStream) -> Result<Request, (u16, String)> {
    let read = async {
        let mut buf = Vec::with_capacity(4096);
        let mut chunk = [0u8; 4096];
        let head_end = loop {
            if let Some(p) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                break p;
            }
            if buf.len() > 16 << 10 {
                return Err((413, "the request head is too large".to_string()));
            }
            let n = s.read(&mut chunk).await.map_err(|e| (400, e.to_string()))?;
            if n == 0 {
                return Err((400, "the connection closed".to_string()));
            }
            buf.extend_from_slice(&chunk[..n]);
        };
        let head = String::from_utf8_lossy(&buf[..head_end]).to_string();
        let mut lines = head.lines();
        let first = lines.next().unwrap_or("");
        let mut parts = first.split_whitespace();
        let method = parts.next().unwrap_or("").to_ascii_uppercase();
        let target = parts.next().unwrap_or("/").to_string();
        let (path, query) = target.split_once('?').map(|(p, q)| (p.to_string(), q.to_string())).unwrap_or((target, String::new()));
        let mut length = 0usize;
        let mut token = None;
        let mut actor = None;
        let mut only_new = false;
        for l in lines {
            let Some((k, v)) = l.split_once(':') else { continue };
            match k.trim().to_ascii_lowercase().as_str() {
                "content-length" => length = v.trim().parse().map_err(|_| (400, "a bad content-length".to_string()))?,
                "authorization" => token = v.trim().strip_prefix("Bearer ").map(|t| t.trim().to_string()),
                // Printable and short: it lands in a log an operator reads.
                "x-rdb-actor" => {
                    let a: String = v.trim().chars().filter(|c| !c.is_control()).take(64).collect();
                    actor = Some(a).filter(|a| !a.is_empty());
                }
                "if-none-match" => only_new = v.trim() == "*",
                _ => {}
            }
        }
        if length > 1 << 20 {
            return Err((413, "the body is past 1 MiB".to_string()));
        }
        let mut body = buf[head_end + 4..].to_vec();
        while body.len() < length {
            let n = s.read(&mut chunk).await.map_err(|e| (400, e.to_string()))?;
            if n == 0 {
                break;
            }
            body.extend_from_slice(&chunk[..n]);
        }
        body.truncate(length);
        Ok(Request { method, path, query, token, actor, only_new, body })
    };
    tokio::time::timeout(std::time::Duration::from_secs(10), read).await.map_err(|_| (400, "the request took too long".to_string()))?
}

pub(crate) fn running_json<'a>(running: impl Iterator<Item = &'a crate::state::Running>) -> Value {
    running.map(|r| json!({ "database": r.database, "role": r.role, "ms": r.ms })).collect::<Vec<_>>().into()
}

/// How long a shard may take over one of a hold's own questions.
const HOLD_STEP: std::time::Duration = std::time::Duration::from_secs(2);

/// A connection to `shard` that has said Hello, for an operator's request
/// that is no session's.
async fn greeted(shared: &Shared, shard: u32) -> Result<rastcp::mux::MuxClient, String> {
    use rasterizeddb_router::rshard::{Request, Response};
    let map = shared.map.get();
    let addr = map.shard(shard).map(|s| s.addr.clone()).ok_or_else(|| format!("shard {shard} is not in the map"))?;
    let client = crate::core::build_client(shared, &addr)?;
    client.connect().await.map_err(|e| e.to_string())?;
    let hello = Request::Hello { cluster_id: map.cluster_id(), gateway: format!("{} api", shared.cfg.gateway_name), map_epoch: map.epoch(), map_digest: map.digest() }.encode();
    let bytes = client.send(&hello).await.map_err(|e| e.to_string())?;
    crate::meter::record_unmetered(hello.len(), hello.len(), bytes.len(), bytes.len());
    match Response::decode(&bytes)? {
        Response::HelloOk { .. } => Ok(client),
        Response::Refused(r) => Err(r.message),
        other => Err(format!("answered Hello with kind {:#04x}", other.kind())),
    }
}

/// Which run of its shard answers on `client`.
enum Run {
    Is(u64),
    /// The shard does not say (before 1.2.10).
    Unknown,
    /// It is stopping: nothing more is sent on this connection.
    Stopping,
}

async fn shard_run(client: &rastcp::mux::MuxClient) -> Result<Run, String> {
    use rasterizeddb_router::rshard::{self, Request, Response};
    let ask = Request::ShardRun.encode();
    let bytes = client.send(&ask).await.map_err(|e| e.to_string())?;
    crate::meter::record_unmetered(ask.len(), ask.len(), bytes.len(), bytes.len());
    match Response::decode(&bytes)? {
        Response::Run { run } => Ok(Run::Is(run)),
        Response::Refused(r) if r.sqlstate == rshard::PROTOCOL => Ok(Run::Unknown),
        Response::Refused(r) if r.sqlstate == rshard::STOPPING => Ok(Run::Stopping),
        Response::Refused(r) => Err(r.message),
        other => Err(format!("answered with kind {:#04x}", other.kind())),
    }
}

/// Ends the hold `hold` of `shard` once another run of it answers than the
/// one it was placed on. A connection that is lost says nothing: the number
/// does. Ends with the hold.
async fn release_when_restarted(shared: Arc<Shared>, shard: u32, hold: u64) {
    let mut client: Option<rastcp::mux::MuxClient> = None;
    // Told that the shard stops: this connection is its to close.
    let mut stopping: Option<std::time::Instant> = None;
    while shared.holds.in_force(shard, hold) {
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        if let (Some(since), Some(c)) = (stopping, &client)
            && c.is_connected()
            && since.elapsed() < HOLD_STEP
        {
            continue;
        }
        if stopping.take().is_some() {
            client = None;
        }
        let asked = async {
            let c = match client.take() {
                Some(c) => c,
                None => greeted(&shared, shard).await?,
            };
            let run = shard_run(&c).await?;
            Ok::<_, String>((c, run))
        };
        let Ok(Ok((c, run))) = tokio::time::timeout(HOLD_STEP, asked).await else { continue };
        client = Some(c);
        match run {
            Run::Is(run) if shared.holds.restarted(shard, hold, run) => {
                log::info!("shard {shard} was restarted and answers: its hold ends");
                return;
            }
            Run::Is(_) => {}
            // Restarted as an older version: the hold ends at its time, or
            // when it is deleted.
            Run::Unknown => tokio::time::sleep(std::time::Duration::from_secs(1)).await,
            Run::Stopping => stopping = Some(std::time::Instant::now()),
        }
    }
}

/// Has the shards cancel what runs in these sessions of theirs (a client's
/// cancel request that came to the process that took over).
#[cfg(unix)]
pub(crate) async fn cancel_on_shards(shared: &Shared, targets: Vec<(u32, u64)>) {
    use rasterizeddb_router::rshard::Request;
    for (shard, backend_key) in targets {
        let ask = async {
            let c = greeted(shared, shard).await?;
            c.send(&Request::Cancel { backend_key }.encode()).await.map_err(|e| e.to_string())
        };
        let _ = tokio::time::timeout(HOLD_STEP, ask).await;
    }
}

/// Has the shards stop what the sessions of `ended` run there. One that
/// began something else meanwhile is left alone.
pub(crate) async fn stop_statements(shared: &Shared, ended: &[(crate::state::Running, Arc<crate::state::Work>)]) {
    use rasterizeddb_router::rshard::Request;
    let mut clients: std::collections::HashMap<u32, Option<rastcp::mux::MuxClient>> = Default::default();
    for (_, work) in ended {
        for (shard, backend_key) in work.targets() {
            let client = match clients.entry(shard) {
                std::collections::hash_map::Entry::Occupied(e) => e.into_mut(),
                std::collections::hash_map::Entry::Vacant(e) => {
                    let made = tokio::time::timeout(HOLD_STEP, greeted(shared, shard)).await;
                    e.insert(made.ok().and_then(Result::ok))
                }
            };
            let Some(c) = client else { continue };
            if work.is_ended() {
                let ask = Request::Cancel { backend_key }.encode();
                if !matches!(tokio::time::timeout(HOLD_STEP, c.send(&ask)).await, Ok(Ok(_))) {
                    // Not waited for again.
                    *client = None;
                }
            }
        }
    }
}

/// What a hold of `shard` waits for now, in this process and in the one it
/// took over from while that one lives. When that one does not answer it may
/// run anything there, and counts as one more that is busy.
async fn hold_status(shared: &Shared, shard: u32) -> Value {
    use crate::linger::{self, Old};
    let old = linger::ask(shared, linger::Ask { shard: Some(shard), clients: false }, linger::ANSWER).await;
    let there = old.on_shard(shard);
    let count = |k: &str| there.and_then(|t| t[k].as_u64()).unwrap_or(0) as usize;
    let unknown = there.is_none() && !matches!(old, Old::None);
    let (left, busy, waiting) = shared.holds.status(shard);
    let mut oldest = match running_json(shared.holds.oldest(shard, 10).iter()) {
        Value::Array(all) => all,
        _ => Vec::new(),
    };
    oldest.extend(there.and_then(|t| t["oldest"].as_array()).into_iter().flatten().cloned());
    oldest.sort_by_key(|r| std::cmp::Reverse(r["ms"].as_u64()));
    oldest.truncate(10);
    // Null when it is not known: shards are not asked what a session holds, or
    // the other process does not say.
    let there_too = if matches!(old, Old::None) { Some(0) } else { there.and_then(|t| t["pinned"].as_u64()) };
    let pinned = there_too.filter(|_| shared.cfg.end_lost_sessions).map(|n| shared.drain.pinned_to(shard) as u64 + n);
    let mut status = json!({
        "shard": shard,
        "held": left.is_some(),
        "ms_left": left.map_or(0, |d| d.as_millis() as u64),
        "busy": busy + count("busy") + usize::from(unknown),
        "waiting": waiting + count("waiting"),
        "counted": shared.cfg.shard_hold,
        "until_restarted": shared.holds.ends_with_restart(shard),
        "forwarded": shared.drain.forwarded_to(shard) + count("forwarded"),
        "pinned": pinned,
        "oldest": oldest,
    });
    if let Some(old) = old.shown(!unknown) {
        status["old_process"] = old;
    }
    status
}

/// How long `prepare-stop` waits for the shard. The shard bounds its own work
/// (60 s unless it is set otherwise), so the default is met only by one that
/// does not answer at all.
fn prepare_limit(body: &Value) -> Result<std::time::Duration, String> {
    let secs = match body.get("timeout_secs") {
        None | Some(Value::Null) => 90,
        Some(v) => v.as_u64().filter(|n| (1..=600).contains(n)).ok_or("timeout_secs is 1 to 600")?,
    };
    Ok(std::time::Duration::from_secs(secs))
}

/// Whether `path` is the SQL endpoint's (`/v1/sql`, a trailing slash or not).
fn is_sql_path(path: &str) -> bool {
    path.trim_end_matches('/') == "/v1/sql"
}

async fn answer(ctx: &ApiContext, ext: Option<&dyn ApiExtension>, token_hash: &[u8; 32], req: &Request, held: &mut Option<crate::pg::Held>) -> Reply {
    use subtle_eq::eq;
    // `POST /v1/sql` (api_sql.rs) is a database role's own login, checked
    // against that role's password: the operator's token is not its key.
    if is_sql_path(&req.path) {
        if req.method != "POST" {
            return (405, json!({ "error": "POST a JSON body here" }));
        }
        return match serde_json::from_slice::<Value>(&req.body) {
            Ok(body) => crate::api_sql::handle(ctx, &body, held).await,
            Err(e) => (400, json!({ "error": format!("the body is not JSON: {e}") })),
        };
    }
    let given = req.token.as_deref().map(|t| sha256(t.as_bytes()));
    if !given.is_some_and(|g| eq(&g, token_hash)) {
        return (401, json!({ "error": "a bearer token is required (Authorization: Bearer <token>)" }));
    }
    let body: Value = if req.body.is_empty() {
        Value::Null
    } else {
        match serde_json::from_slice(&req.body) {
            Ok(v) => v,
            Err(e) => return (400, json!({ "error": format!("the body is not JSON: {e}") })),
        }
    };
    let path = req.path.trim_end_matches('/');
    let query = if req.only_new { format!("{}&only_new=1", req.query) } else { req.query.clone() };
    let segs: Vec<&str> = path.split('/').filter(|s| !s.is_empty()).collect();
    #[cfg(feature = "firewall")]
    if let ["v1", "firewall", rest @ ..] = segs.as_slice() {
        return firewall_api(ctx, &req.method, rest, &body).await;
    }
    match (req.method.as_str(), segs.as_slice()) {
        ("GET", ["v1", "health"]) => (200, json!({ "ok": true })),
        ("GET", ["v1", "gateway"]) => {
            let rows = crate::admin::show_gateway(&ctx.shared);
            (200, Value::Object(rows.into_iter().map(|(k, v)| (k, Value::String(v))).collect()))
        }
        ("GET", ["v1", "shards"]) => (200, map_json(&ctx.shared.map.get())),
        ("GET", ["v1", "shards", id]) => {
            let map = ctx.shared.map.get();
            match id.parse::<u32>().ok().and_then(|id| map.shard(id)) {
                Some(s) => (200, shard_json(&map, s)),
                None => (404, json!({ "error": format!("shard {id} is not in the map") })),
            }
        }
        ("POST", ["v1", "shards"]) => {
            let Some(id) = body.get("id").and_then(Value::as_u64).and_then(|i| u32::try_from(i).ok()) else {
                return (400, json!({ "error": "the body is {\"id\", \"address\", \"standbys\"?}" }));
            };
            let info = match shard_info(id, &body, None) {
                Ok(i) => i,
                Err(e) => return (400, json!({ "error": e })),
            };
            edit_map(ctx, |m| m.with_shard(info.clone()), Some(id)).await
        }
        ("PATCH", ["v1", "shards", id]) => {
            let Ok(id) = id.parse::<u32>() else { return (400, json!({ "error": format!("{id:?} is not a shard id") })) };
            let map = ctx.shared.map.get();
            let Some(cur) = map.shard(id).cloned() else { return (404, json!({ "error": format!("shard {id} is not in the map") })) };
            let info = match shard_info(id, &body, Some(&cur)) {
                Ok(i) => i,
                Err(e) => return (400, json!({ "error": e })),
            };
            if info == cur {
                return (200, map_json(&map));
            }
            edit_map(ctx, |m| m.with_shard_info(info.clone()), None).await
        }
        ("DELETE", ["v1", "shards", id]) => {
            let Ok(id) = id.parse::<u32>() else { return (400, json!({ "error": format!("{id:?} is not a shard id") })) };
            let map = ctx.shared.map.get();
            if map.shard(id).is_none() {
                return (404, json!({ "error": format!("shard {id} is not in the map") }));
            }
            if !map.ranges_of(id).is_empty() {
                return (409, json!({ "error": format!("shard {id} still owns {} range(s): move them first (rebalance)", map.ranges_of(id).len()) }));
            }
            if let Some(ext) = ext
                && let Err(e) = ext.may_remove_shard(ctx, id).await
            {
                return (409, json!({ "error": e }));
            }
            edit_map(ctx, |m| m.without_shard(id), None).await
        }
        // The process this one took over from, while it stays (linger.rs).
        ("GET", ["v1", "handover"]) => (200, crate::linger::status(&ctx.shared).await),
        ("POST", ["v1", "handover", "drain"]) => {
            let spread = match body.get("spread_secs") {
                None | Some(Value::Null) => 0,
                Some(v) => match v.as_u64() {
                    Some(n) if n <= 86_400 => n,
                    _ => return (400, json!({ "error": "spread_secs is 0 to 86400" })),
                },
            };
            if ctx.shared.drain.old_process().is_none() {
                return (409, json!({ "error": "there is no process that this one took over from" }));
            }
            ctx.shared.drain.elsewhere.leave(std::time::Duration::from_secs(spread));
            (200, crate::linger::status(&ctx.shared).await)
        }
        ("GET", ["v1", "overview"]) => overview(ctx).await,
        // A shard held for a planned restart (`state::Holds`).
        (m @ ("GET" | "PUT" | "DELETE"), ["v1", "shards", id, "hold"]) => match shard_addr(ctx, id) {
            Ok((id, _)) => {
                let holds = &ctx.shared.holds;
                if m != "GET" && !ctx.shared.cfg.shard_hold {
                    return (409, json!({ "error": "shard_hold is off in this gateway's configuration" }));
                }
                match m {
                    "PUT" => {
                        let secs = body.get("secs").and_then(Value::as_u64).unwrap_or(30);
                        if secs == 0 || secs > crate::state::Holds::MAX.as_secs() {
                            return (400, json!({ "error": format!("secs is 1 to {}", crate::state::Holds::MAX.as_secs()) }));
                        }
                        let time = std::time::Duration::from_secs(secs);
                        let asked = |field: &str| body.get(field).and_then(Value::as_bool).unwrap_or(false);
                        if asked("renew") {
                            if !holds.renew(id, time) {
                                return (409, json!({ "error": format!("shard {id} is not held: a hold that ended is not renewed"), "held": false }));
                            }
                            return (200, hold_status(&ctx.shared, id).await);
                        }
                        let hold = holds.hold(id, time);
                        log::info!("shard {id} is held for {secs} s: statements that would start on it wait");
                        if asked("until_restarted") {
                            let run = async {
                                let c = greeted(&ctx.shared, id).await?;
                                shard_run(&c).await
                            };
                            match tokio::time::timeout(HOLD_STEP, run).await {
                                Ok(Ok(Run::Is(run))) => {
                                    holds.until_restarted(id, hold, run);
                                    tokio::spawn(release_when_restarted(ctx.shared.clone(), id, hold));
                                }
                                // The status says that it does not.
                                _ => log::warn!("shard {id} does not say which run of it answers: its hold ends when it is deleted, or after {secs} s"),
                            }
                        }
                    }
                    "DELETE" => {
                        if holds.release(id) {
                            log::info!("shard {id} is released");
                        }
                    }
                    _ => {}
                }
                (200, hold_status(&ctx.shared, id).await)
            }
            Err(r) => r,
        },
        // What a hold waits for, ended: only ever by the operator's word.
        ("POST", ["v1", "shards", id, "end-transactions"]) => match shard_addr(ctx, id) {
            Ok((id, _)) => {
                if !ctx.shared.cfg.shard_hold {
                    return (409, json!({ "error": "shard_hold is off in this gateway's configuration" }));
                }
                let Some(secs) = body.get("older_than_secs").and_then(Value::as_u64) else {
                    return (400, json!({ "error": "older_than_secs is needed: a number of seconds" }));
                };
                let ended = ctx.shared.holds.end(id, std::time::Duration::from_secs(secs));
                let (there, more) = crate::linger::end_transactions(&ctx.shared, id, secs).await;
                log::warn!("shard {id}: {} transaction(s) open for {secs} s or longer are ended", ended.len() + there);
                stop_statements(&ctx.shared, &ended).await;
                let mut sessions = match running_json(ended.iter().take(10).map(|(r, _)| r)) {
                    Value::Array(all) => all,
                    _ => Vec::new(),
                };
                sessions.extend(more);
                sessions.truncate(10);
                (200, json!({ "shard": id, "ended": ended.len() + there, "sessions": sessions }))
            }
            Err(r) => r,
        },
        // The slow part of the shard's stop, done while it serves.
        ("POST", ["v1", "shards", id, "prepare-stop"]) => {
            let limit = match prepare_limit(&body) {
                Ok(limit) => limit,
                Err(e) => return (400, json!({ "error": e })),
            };
            match tokio::time::timeout(limit, shard_view(ctx, id, "", "SELECT rdb_prepare_restart()")).await {
                Ok((502, v)) if v["error"].as_str().is_some_and(|e| e.contains(": 42883: ")) => {
                    (501, json!({ "error": format!("shard {id} cannot prepare its stop: it is older than 1.2.10") }))
                }
                Ok(r) => r,
                // The shard goes on with it: its stop does what is left.
                Err(_) => (504, json!({ "error": format!("shard {id} has not prepared its stop in {} s; it goes on, and its stop does what is left by then", limit.as_secs()) })),
            }
        }
        ("GET", ["v1", "shards", id, "status"]) => match shard_addr(ctx, id) {
            Ok((id, addr)) => (200, shard_status(ctx, id, &addr).await),
            Err(r) => r,
        },
        ("GET", ["v1", "shards", id, "tables", table]) => {
            if !plain_name(table) {
                return (400, json!({ "error": format!("{table:?} is not a table name") }));
            }
            shard_view(ctx, id, &req.query, &format!("SHOW TABLE STATS {table}")).await
        }
        ("GET", ["v1", "shards", id, view]) if SHARD_VIEWS.iter().any(|(v, _, _)| v == view) => {
            let (_, sql, _) = SHARD_VIEWS.iter().find(|(v, _, _)| v == view).expect("matched above");
            shard_view(ctx, id, &req.query, sql).await
        }
        // Port forwards to a shard's other listeners (forward.rs).
        ("GET" | "PUT" | "DELETE", ["v1", "forwards", rest @ ..]) if rest.len() <= 1 => forwards_api(ctx, req.method.as_str(), rest, &body).await,
        // A database's key/value stores, defined by the operator in it (its
        // owner may then place and move tables on them, never change them):
        // `{"database", "stores": [{"name", "kind": "directory"|"s3", "path"?,
        // "endpoint"?, "region"?, "bucket"?, "prefix"?}]}`. Re-sent, the same
        // definitions are a no-op (`IF NOT EXISTS`). An S3 store signs with
        // the shard's own environment: no secret is ever in the statement.
        ("POST", ["v1", "shards", id, "stores"]) => {
            let Some(database) = body.get("database").and_then(Value::as_str).filter(|d| plain_name(d)) else {
                return (400, json!({ "error": "a plain database name is needed" }));
            };
            let ok = |v: &str| !v.is_empty() && v.len() <= 512 && !v.contains('\'') && !v.contains('"') && !v.chars().any(char::is_control);
            let mut made = Vec::new();
            for st in body.get("stores").and_then(Value::as_array).into_iter().flatten() {
                let get = |k: &str| st.get(k).and_then(Value::as_str).unwrap_or("");
                let name = get("name");
                if !plain_name(name) {
                    return (400, json!({ "error": format!("store name {name:?} is not a plain name") }));
                }
                let sql = match get("kind") {
                    "directory" if ok(get("path")) && ok(get("prefix")) => {
                        format!("STORAGE ADD STORE IF NOT EXISTS {name} DIRECTORY WITH (PATH = '{}', PREFIX = '{}')", get("path"), get("prefix"))
                    }
                    "s3" if ok(get("endpoint")) && ok(get("bucket")) && ok(get("region")) && ok(get("prefix")) => format!(
                        "STORAGE ADD STORE IF NOT EXISTS {name} S3 WITH (ENDPOINT = '{}', REGION = '{}', BUCKET = '{}', PREFIX = '{}', ADDRESSING = 'virtual')",
                        get("endpoint"),
                        get("region"),
                        get("bucket"),
                        get("prefix")
                    ),
                    k => return (400, json!({ "error": format!("store {name}: kind {k:?} with its fields (directory: path, prefix; s3: endpoint, region, bucket, prefix), no quotes") })),
                };
                let (code, v) = shard_view(ctx, id, &format!("database={database}"), &sql).await;
                if code != 200 {
                    return (code, json!({ "error": format!("store {name}: {}", v["error"].as_str().unwrap_or("refused")), "made": made }));
                }
                made.push(name.to_string());
            }
            (200, json!({ "database": database, "stores": made }))
        }
        ("POST", ["v1", "shards", id, "backup"]) => {
            let sql = match body.get("kind").and_then(Value::as_str).unwrap_or("database") {
                "database" => "BACKUP DATABASE",
                "wal" => "BACKUP WAL",
                "prune" => "BACKUP PRUNE",
                // A new generation: a fresh snapshot, then what came before deleted.
                "rollover" => "BACKUP ROLLOVER",
                other => return (400, json!({ "error": format!("kind {other:?}: database, wal, prune or rollover") })),
            };
            shard_view(ctx, id, "", sql).await
        }
        ("GET", ["v1", "settings"]) => match stored_settings(&ctx.store).await {
            Ok(s) => (200, json!({ "settings": s.into_iter().map(|(k, v)| json!({ "name": k, "value": v })).collect::<Vec<_>>(), "applied": "at the next start" })),
            Err(e) => (500, json!({ "error": e })),
        },
        ("PUT", ["v1", "settings", name]) => {
            let Some(value) = body.get("value").and_then(|v| v.as_str().map(str::to_string).or_else(|| (!v.is_null()).then(|| v.to_string()))) else {
                return (400, json!({ "error": "the body is {\"value\": \"…\"}" }));
            };
            // Checked as the config file would read it.
            let mut probe = ctx.shared.cfg.clone();
            if let Err(e) = probe.set(name, &value) {
                return (400, json!({ "error": format!("{name} = {value}: {e}") }));
            }
            let sql = format!(
                "INSERT INTO gateway_settings (name, value, updated_at) VALUES ({}, {}, {}) ON CONFLICT (name) DO UPDATE SET value = EXCLUDED.value, updated_at = EXCLUDED.updated_at",
                sql_text(name),
                sql_text(&value),
                now_secs()
            );
            match ctx.store.run(&sql).await {
                Ok(_) => (200, json!({ "name": name, "value": value, "applied": "at the next start" })),
                Err(e) => (500, json!({ "error": e.to_string() })),
            }
        }
        ("DELETE", ["v1", "settings", name]) => match ctx.store.run(&format!("DELETE FROM gateway_settings WHERE name = {}", sql_text(name))).await {
            Ok(r) if r.rows_affected().unwrap_or(0) > 0 => (200, json!({ "name": name, "removed": true })),
            Ok(_) => (404, json!({ "error": format!("no stored setting {name}") })),
            Err(e) => (500, json!({ "error": e.to_string() })),
        },
        ("GET", ["v1", "audit"]) => {
            let limit: u64 = req.query.split('&').find_map(|kv| kv.strip_prefix("limit=")).and_then(|v| v.parse().ok()).unwrap_or(100).min(10_000);
            match ctx.store.run(&format!("SELECT at, method, path, status, detail FROM api_audit ORDER BY at DESC LIMIT {limit}")).await {
                Ok(rows) => {
                    let list: Vec<Value> = rows
                        .iter()
                        .map(|r| {
                            let raw = r.get::<String>(4).unwrap_or_default();
                            let (who, detail) = raw.split_once(": ").map(|(w, d)| (w.to_string(), d.to_string())).unwrap_or((raw.clone(), String::new()));
                            let (actor, from) = match who.split_once(" @ ") {
                                Some((a, f)) => (Some(a.to_string()), f.to_string()),
                                None => (None, who),
                            };
                            json!({
                                "at": r.get::<i64>(0).unwrap_or(0),
                                "method": r.get::<String>(1).unwrap_or_default(),
                                "path": r.get::<String>(2).unwrap_or_default(),
                                "status": r.get::<i64>(3).unwrap_or(0),
                                "actor": actor,
                                "from": from,
                                "detail": detail,
                            })
                        })
                        .collect();
                    (200, json!({ "audit": list }))
                }
                Err(e) => (500, json!({ "error": e.to_string() })),
            }
        }
        (method, _) => match ext.and_then(|x| x.handle(ctx, method, path, &query, &body)) {
            Some(f) => f.await,
            None => (404, json!({ "error": format!("no {method} {path}") })),
        },
    }
}

/// Constant-time equality of two digests.
mod subtle_eq {
    pub fn eq(a: &[u8; 32], b: &[u8; 32]) -> bool {
        let mut d = 0u8;
        for i in 0..32 {
            d |= a[i] ^ b[i];
        }
        d == 0
    }
}

/// The SHA-256 of the token in `path` (its first line, trimmed). An empty
/// token is refused.
pub fn read_token(path: &std::path::Path) -> Result<[u8; 32], String> {
    let text = std::fs::read_to_string(path).map_err(|e| format!("api_token_file {}: {e}", path.display()))?;
    let token = text.lines().next().unwrap_or("").trim();
    if token.len() < 16 {
        return Err(format!("api_token_file {}: the token must be at least 16 characters", path.display()));
    }
    Ok(sha256(token.as_bytes()))
}

/// Runs `statements` in order on shard `shard`, in `database` as `role`, on
/// a session of its own over the gateway's mTLS link: for an extension that
/// provisions (a customer's database and role). The first error stops it.
pub async fn shard_statements(shared: &Shared, shard: u32, database: &str, role: &str, statements: &[String]) -> Result<(), String> {
    shard_query(shared, shard, database, role, statements).await.map(|_| ())
}

/// A result's column names and its rows, as text.
pub type Rows = (Vec<String>, Vec<Vec<Option<String>>>);

/// [`shard_statements`], keeping the rows of the last statement that
/// returned any (text format).
pub async fn shard_query(shared: &Shared, shard: u32, database: &str, role: &str, statements: &[String]) -> Result<Rows, String> {
    let addr = shared.map.get().shard(shard).map(|s| s.addr.clone()).ok_or_else(|| format!("shard {shard} is not in the map"))?;
    shard_query_at(shared, shard, &addr, database, role, statements).await
}

/// [`shard_query`] at an address (a shard the gateway's map may not list
/// yet), its statements at the map epoch the shard answers Hello with.
pub async fn shard_query_at(shared: &Shared, shard: u32, addr: &str, database: &str, role: &str, statements: &[String]) -> Result<Rows, String> {
    use rasterizeddb_router::rshard::{Request, Response};
    let map = shared.map.get();
    let client = crate::core::build_client(shared, addr)?;
    client.connect().await.map_err(|e| format!("shard {shard}: {e}"))?;
    let call = |req: Vec<u8>| {
        let client = &client;
        async move {
            let b = client.send(&req).await.map_err(|e| format!("shard {shard}: {e}"))?;
            crate::meter::record_unmetered(req.len(), req.len(), b.len(), b.len());
            Response::decode(&b)
        }
    };
    let hello = Request::Hello {
        cluster_id: map.cluster_id(),
        gateway: format!("{} api", shared.cfg.gateway_name),
        map_epoch: map.epoch(),
        map_digest: map.digest(),
    };
    let epoch = match call(hello.encode()).await? {
        Response::HelloOk { map_epoch, .. } => map_epoch,
        Response::Refused(r) => return Err(format!("shard {shard}: {}", r.message)),
        other => return Err(format!("shard {shard} answered Hello with kind {:#04x}", other.kind())),
    };
    let session = u64::from_le_bytes(sha256(format!("{database}/{role}/{:?}", std::time::Instant::now()).as_bytes())[..8].try_into().unwrap());
    let open = Request::OpenSession {
        session,
        database: database.to_string(),
        role: role.to_string(),
        params: Vec::new(),
        gateway: shared.cfg.gateway_name.clone(),
        pinned: false,
    };
    match call(open.encode()).await? {
        Response::SessionOpened { .. } => {}
        Response::Refused(r) => return Err(format!("shard {shard}: {}", r.message)),
        other => return Err(format!("shard {shard} answered OpenSession with kind {:#04x}", other.kind())),
    }
    let mut result: Result<Rows, String> = Ok((Vec::new(), Vec::new()));
    'statements: for sql in statements {
        let mut q = vec![b'Q'];
        q.extend_from_slice(&((sql.len() + 5) as i32).to_be_bytes());
        q.extend_from_slice(sql.as_bytes());
        q.push(0);
        let mut req = Vec::new();
        Request::encode_pg(&mut req, session, epoch, &q);
        let mut reply = call(req).await;
        loop {
            match reply {
                Ok(Response::PgReply { more, bytes, .. }) => {
                    if let Ok(rows) = result.as_mut() {
                        for (t, m) in crate::pg::messages(&bytes) {
                            match t {
                                b'T' => *rows = (row_names(m), Vec::new()),
                                b'D' => rows.1.push(row_cells(m)),
                                _ => {}
                            }
                        }
                    }
                    if let Some((_, m)) = crate::pg::messages(&bytes).find(|(t, _)| *t == b'E') {
                        result = Err(format!(
                            "shard {shard}: {}: {}",
                            crate::pg::error_sqlstate(m).unwrap_or("XX000"),
                            crate::pg::error_message(m).unwrap_or_default()
                        ));
                        break 'statements;
                    }
                    if !more {
                        break;
                    }
                    reply = call(Request::Continue { session }.encode()).await;
                }
                Ok(Response::Refused(r)) => {
                    result = Err(format!("shard {shard}: {}", r.message));
                    break 'statements;
                }
                Ok(other) => {
                    result = Err(format!("shard {shard} answered with kind {:#04x}", other.kind()));
                    break 'statements;
                }
                Err(e) => {
                    result = Err(e);
                    break 'statements;
                }
            }
        }
    }
    let _ = call(Request::CloseSession { session }.encode()).await;
    result
}

/// A RowDescription's column names.
fn row_names(msg: &[u8]) -> Vec<String> {
    let b = crate::pg::body(msg);
    let n = b.get(0..2).map_or(0, |x| i16::from_be_bytes([x[0], x[1]]).max(0) as usize);
    let mut rest = b.get(2..).unwrap_or(&[]);
    let mut names = Vec::with_capacity(n);
    for _ in 0..n {
        let Some((name, after)) = crate::pg::cstr(rest) else { break };
        names.push(name.to_string());
        rest = after.get(18..).unwrap_or(&[]);
    }
    names
}

/// A DataRow's cells, as text.
fn row_cells(msg: &[u8]) -> Vec<Option<String>> {
    let b = crate::pg::body(msg);
    let n = b.get(0..2).map_or(0, |x| i16::from_be_bytes([x[0], x[1]]).max(0) as usize);
    let mut at = 2usize;
    let mut cells = Vec::with_capacity(n);
    for _ in 0..n {
        let Some(len) = b.get(at..at + 4).map(|x| i32::from_be_bytes([x[0], x[1], x[2], x[3]])) else { break };
        at += 4;
        if len < 0 {
            cells.push(None);
            continue;
        }
        let end = at + len as usize;
        cells.push(b.get(at..end).map(|v| String::from_utf8_lossy(v).into_owned()));
        at = end;
    }
    cells
}

/// The map as the API shows it.
fn map_json(map: &ShardMap) -> Value {
    let shards: Vec<Value> = map.shards().iter().map(|s| shard_json(map, s)).collect();
    json!({ "epoch": map.epoch(), "cluster_id": format!("{:032x}", map.cluster_id()), "shards": shards, "text": map.to_text() })
}

fn shard_json(map: &ShardMap, s: &rasterizeddb_router::shard_map::ShardInfo) -> Value {
    json!({ "id": s.id, "address": s.addr, "standbys": s.standbys, "ranges": map.ranges_of(s.id).len() })
}

/// A shard's entry from a request body (`address`, `standbys`), over `cur`.
fn shard_info(
    id: u32,
    body: &Value,
    cur: Option<&rasterizeddb_router::shard_map::ShardInfo>,
) -> Result<rasterizeddb_router::shard_map::ShardInfo, String> {
    let addr = match body.get("address") {
        Some(Value::String(a)) => a.clone(),
        Some(_) => return Err("address is host:port".to_string()),
        None => cur.map(|c| c.addr.clone()).ok_or("the body names the shard's address")?,
    };
    let standbys = match body.get("standbys") {
        Some(Value::Array(list)) => list.iter().map(|v| v.as_str().map(str::to_string).ok_or("standbys are host:port strings")).collect::<Result<Vec<_>, _>>()?,
        Some(_) => return Err("standbys is a list of host:port".to_string()),
        None => cur.map(|c| c.standbys.clone()).unwrap_or_default(),
    };
    for a in std::iter::once(&addr).chain(&standbys) {
        if a.is_empty() || a.contains(char::is_whitespace) || !a.contains(':') {
            return Err(format!("{a:?} is not host:port"));
        }
    }
    Ok(rasterizeddb_router::shard_map::ShardInfo { id, addr, standbys })
}

/// Map edits, one at a time. Only editors wait on this: sessions read the
/// map through `MapHolder` and never take it.
static MAP_EDIT: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Publishes the map `edit` makes of the current one, one epoch up: on every
/// shard it lists (and `also`, a shard being added, best effort), then here,
/// and in the map file. A session pinned to a database its shard holds
/// whole never sees the epoch move; a range-routed one is refused once,
/// before effect, and retried at the new epoch.
async fn edit_map(ctx: &ApiContext, edit: impl Fn(&ShardMap) -> Result<ShardMap, String>, also: Option<u32>) -> Reply {
    let _one = MAP_EDIT.lock().await;
    let cur = ctx.shared.map.get();
    let next = match edit(&cur) {
        Ok(m) => m,
        Err(e) => return (400, json!({ "error": e })),
    };
    let text = next.to_text();
    let install = format!("SHARD MAP INSTALL {}", sql_text(&text));
    let cfg = &ctx.shared.cfg;
    let mut failed = Vec::new();
    let mut installed = Vec::new();
    for s in next.shards() {
        match shard_query_at(&ctx.shared, s.id, &s.addr, &cfg.api_shard_database, &cfg.api_shard_role, std::slice::from_ref(&install)).await {
            Ok(_) => installed.push(s.id),
            Err(e) if Some(s.id) == also => log::warn!("shard {} took no map yet (start it with this map): {e}", s.id),
            Err(e) => failed.push(json!({ "shard": s.id, "error": e })),
        }
    }
    if !failed.is_empty() {
        // The shards that took it move the gateway on when it next talks to
        // them (R7); a rerun installs it on the rest.
        return (502, json!({ "error": "the map was not installed on every shard: run the edit again", "epoch": next.epoch(), "installed": installed, "failed": failed }));
    }
    if let Some(path) = &cfg.map_file {
        let (p, bytes) = (path.clone(), text.clone().into_bytes());
        let wrote = tokio::task::spawn_blocking(move || crate::state::write_atomic(&p, &bytes)).await.unwrap_or_else(|e| Err(std::io::Error::other(e)));
        if let Err(e) = wrote {
            return (500, json!({ "error": format!("the shards are at epoch {}, but {path} was not written: {e}", next.epoch()) }));
        }
    }
    if let Err(e) = ctx.shared.map.install(next.clone()) {
        return (500, json!({ "error": e }));
    }
    (200, map_json(&next))
}

/// The shard views `GET /v1/shards/{id}/{view}` answers: the path, the
/// statement run on the shard as its operator, and whether it reads one
/// database (`?database=`, the operator's by default) or the whole shard.
pub const SHARD_VIEWS: &[(&str, &str, bool)] = &[
    ("stats", "SHOW DATABASE STATS", true),
    ("tables", "SHOW TABLES", true),
    ("storage", "SHOW STORAGE STATS", false),
    ("load", "SHOW SHARD LOAD", true),
    ("backup", "SHOW BACKUP STATUS", false),
    ("backups", "SHOW BACKUPS", false),
    ("replication", "SHOW REPLICATION STATUS", false),
    ("queries", "SHOW QUERIES 100", false),
    ("query-stats", "SHOW QUERY STATS", false),
    ("config", "SHOW CONFIG", false),
    ("prepared", "SHOW PREPARED TRANSACTIONS", true),
];

/// `/v1/firewall[/{database}]` (firewall.rs): GET every rule or one, PUT
/// `{"mode": "allow"|"deny"|"off", "cidrs": [...]}`, DELETE (off). Stored
/// first; only a stored rule is put in force.
#[cfg(feature = "firewall")]
async fn firewall_api(ctx: &ApiContext, method: &str, rest: &[&str], body: &Value) -> Reply {
    use crate::firewall::{self, Mode, Rule};
    let fw = firewall::global();
    let rule_json = |database: &str, rule: Option<&Rule>| {
        let mut v = match rule {
            Some(r) => json!({ "database": database, "mode": r.mode.as_str(), "cidrs": r.cidrs(), "updated_at": r.updated_at }),
            None => json!({ "database": database, "mode": "off", "cidrs": [] }),
        };
        v["refused"] = json!(fw.refused(database));
        if let Some(e) = rule.and_then(|r| r.broken.as_ref()) {
            v["error"] = json!(format!("the stored rule does not parse ({e}): every connection to this database is refused until it is set again"));
        }
        if rule.is_some_and(|r| r.mode == Mode::Allow && r.nets.is_empty()) {
            v["warning"] = json!("an allow rule with no addresses refuses every connection to this database");
        }
        v
    };
    match (method, rest) {
        ("GET", []) => {
            let rules: Vec<Value> = fw.rules().iter().map(|(d, r)| rule_json(d, Some(r))).collect();
            (200, json!({ "rules": rules, "state": fw.state_name(), "refused_while_unavailable": fw.refused_while_unavailable() }))
        }
        (_, [database]) if !plain_name(database) => (400, json!({ "error": format!("{database:?} is not a database name") })),
        ("GET", [database]) => (200, rule_json(database, fw.rule(database).as_deref())),
        ("PUT", [database]) => {
            let Some(mode) = body.get("mode").and_then(Value::as_str) else {
                return (400, json!({ "error": "the body is {\"mode\": \"allow\" | \"deny\" | \"off\", \"cidrs\": [\"203.0.113.0/24\", \"2001:db8::1\", …]}" }));
            };
            let cidrs: Vec<String> = match body.get("cidrs") {
                None | Some(Value::Null) => Vec::new(),
                Some(Value::Array(a)) => {
                    let mut v = Vec::with_capacity(a.len());
                    for c in a {
                        match c.as_str() {
                            Some(c) => v.push(c.to_string()),
                            None => return (400, json!({ "error": format!("cidrs holds strings; {c} is not one") })),
                        }
                    }
                    v
                }
                Some(_) => return (400, json!({ "error": "cidrs is an array of addresses or CIDRs" })),
            };
            let mut rule = match Rule::parse(mode, &cidrs, now_secs()) {
                Ok(r) => r,
                Err(e) => return (400, json!({ "error": e })),
            };
            let _turn = fw.edits.lock().await;
            let sql = if rule.mode == Mode::Off {
                rule.nets.clear();
                format!("DELETE FROM gateway_firewall WHERE database = {}", sql_text(database))
            } else {
                format!(
                    "INSERT INTO gateway_firewall (database, mode, cidrs, updated_at) VALUES ({}, {}, {}, {}) ON CONFLICT (database) DO UPDATE SET mode = EXCLUDED.mode, cidrs = EXCLUDED.cidrs, updated_at = EXCLUDED.updated_at",
                    sql_text(database),
                    sql_text(rule.mode.as_str()),
                    sql_text(&rule.cidrs_text()),
                    rule.updated_at
                )
            };
            if let Err(e) = ctx.store.run(&sql).await {
                return (500, json!({ "error": format!("the rule was not stored, and is not in force: {e}") }));
            }
            fw.set(database, rule.clone());
            log::info!("firewall: database {database:?} set to {} with {} entr(ies)", rule.mode.as_str(), rule.nets.len());
            let mut v = rule_json(database, Some(&rule));
            if rule.mode == Mode::Off {
                v = rule_json(database, None);
            }
            (200, v)
        }
        ("DELETE", [database]) => {
            let _turn = fw.edits.lock().await;
            if let Err(e) = ctx.store.run(&format!("DELETE FROM gateway_firewall WHERE database = {}", sql_text(database))).await {
                return (500, json!({ "error": format!("the rule was not removed: {e}") }));
            }
            fw.set(database, Rule { mode: Mode::Off, nets: Vec::new(), updated_at: now_secs(), broken: None });
            log::info!("firewall: database {database:?} set to off");
            (200, rule_json(database, None))
        }
        (_, [] | [_]) => (405, json!({ "error": format!("{method} is not served on this path") })),
        _ => (404, json!({ "error": "no such path" })),
    }
}

fn plain_name(s: &str) -> bool {
    !s.is_empty() && s.len() <= 63 && s.as_bytes()[0].is_ascii_alphabetic() && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

/// `name` of a query string (`a=1&b=2`).
pub fn query_param<'a>(query: &'a str, name: &str) -> Option<&'a str> {
    query.split('&').find_map(|kv| kv.split_once('=').filter(|(k, _)| *k == name).map(|(_, v)| v))
}

/// Rows as objects keyed by column; a cell that reads as a number or a
/// boolean is one.
pub fn rows_json(rows: &Rows) -> Vec<Value> {
    rows.1
        .iter()
        .map(|r| {
            let mut o = serde_json::Map::new();
            for (name, cell) in rows.0.iter().zip(r) {
                let v = match cell.as_deref() {
                    None => Value::Null,
                    Some("t" | "true") => Value::Bool(true),
                    Some("f" | "false") => Value::Bool(false),
                    Some(c) => match (c.parse::<i64>(), c.parse::<f64>()) {
                        (Ok(i), _) => Value::from(i),
                        (_, Ok(f)) if f.is_finite() && !c.contains(|ch: char| ch.is_ascii_alphabetic()) => Value::from(f),
                        _ => Value::from(c),
                    },
                };
                o.insert(name.clone(), v);
            }
            Value::Object(o)
        })
        .collect()
}

fn shard_addr(ctx: &ApiContext, id: &str) -> Result<(u32, String), Reply> {
    let Ok(id) = id.parse::<u32>() else { return Err((400, json!({ "error": format!("{id:?} is not a shard id") }))) };
    match ctx.shared.map.get().shard(id) {
        Some(s) => Ok((id, s.addr.clone())),
        None => Err((404, json!({ "error": format!("shard {id} is not in the map") }))),
    }
}

/// One statement on shard `id` as its operator, in `?database=` or the
/// operator's database, its rows as JSON.
async fn shard_view(ctx: &ApiContext, id: &str, query: &str, sql: &str) -> Reply {
    let (id, addr) = match shard_addr(ctx, id) {
        Ok(v) => v,
        Err(r) => return r,
    };
    let cfg = &ctx.shared.cfg;
    let database = match query_param(query, "database") {
        Some(d) if plain_name(d) => d.to_string(),
        Some(d) => return (400, json!({ "error": format!("{d:?} is not a database name") })),
        None => cfg.api_shard_database.clone(),
    };
    match shard_query_at(&ctx.shared, id, &addr, &database, &cfg.api_shard_role, &[sql.to_string()]).await {
        Ok(rows) => (200, json!({ "shard": id, "database": database, "rows": rows_json(&rows) })),
        Err(e) if e.contains("3D000") => (404, json!({ "error": e })),
        Err(e) => (502, json!({ "error": e })),
    }
}

/// Whether shard `id` answers, how fast, and at which epochs.
pub async fn shard_status(ctx: &ApiContext, id: u32, addr: &str) -> Value {
    use rasterizeddb_router::rshard::{Request, Response};
    let shared = &ctx.shared;
    let map = shared.map.get();
    // The poll dials its own connection: `connect_ms` is that dial (TCP,
    // TLS, the transport's handshake), `round_trip_ms` the Hello alone on
    // the open connection, which is what a session's statement pays.
    let ms = |d: std::time::Duration| d.as_secs_f64() * 1000.0;
    let answer = async {
        let dialing = std::time::Instant::now();
        let client = crate::core::build_client(shared, addr)?;
        client.connect().await.map_err(|e| e.to_string())?;
        let connect = dialing.elapsed();
        let hello = Request::Hello { cluster_id: map.cluster_id(), gateway: format!("{} api", shared.cfg.gateway_name), map_epoch: map.epoch(), map_digest: map.digest() }.encode();
        let sent = std::time::Instant::now();
        let bytes = client.send(&hello).await.map_err(|e| e.to_string())?;
        crate::meter::record_unmetered(hello.len(), hello.len(), bytes.len(), bytes.len());
        let round_trip = sent.elapsed();
        let r = Response::decode(&bytes)?;
        // A shard on a newer map than this gateway's: fetched from it and
        // installed (as a session's R7 refresh does), so a gateway no
        // customer has used yet still follows the map's edits.
        let mut refreshed = None;
        if let Response::HelloOk { map_epoch, .. } = &r
            && *map_epoch > shared.map.epoch()
        {
            refreshed = Some(refresh_map_from(shared, &client).await);
        }
        Ok::<_, String>((r, connect, round_trip, refreshed))
    };
    let timeout = std::time::Duration::from_secs(5);
    match tokio::time::timeout(timeout, answer).await {
        Ok(Ok((Response::HelloOk { map_epoch, schema_epoch, .. }, connect, round_trip, refreshed))) => {
            let now = shared.map.epoch();
            let mut v = json!({
                "shard": id, "address": addr, "reachable": true,
                "round_trip_ms": ms(round_trip), "connect_ms": ms(connect),
                "map_epoch": map_epoch, "gateway_map_epoch": now, "schema_epoch": schema_epoch,
                "map_current": map_epoch == now,
            });
            match refreshed {
                Some(Ok(())) => v["map_refreshed_from"] = json!(map.epoch()),
                Some(Err(e)) => v["map_refresh_error"] = json!(e),
                None => {}
            }
            v
        }
        Ok(Ok((Response::Refused(r), ..))) => json!({ "shard": id, "address": addr, "reachable": true, "error": r.message }),
        Ok(Ok((other, ..))) => json!({ "shard": id, "address": addr, "reachable": true, "error": format!("answered Hello with kind {:#04x}", other.kind()) }),
        Ok(Err(e)) => json!({ "shard": id, "address": addr, "reachable": false, "error": e }),
        Err(_) => json!({ "shard": id, "address": addr, "reachable": false, "error": "no answer within 5 s" }),
    }
}

/// The map from a shard this gateway is talking to, installed when newer,
/// and written to the map file as an API edit writes it.
async fn refresh_map_from(shared: &Shared, client: &rastcp::mux::MuxClient) -> Result<(), String> {
    use rasterizeddb_router::rshard::{Request, Response};
    let fetch = Request::MapFetch.encode();
    let bytes = client.send(&fetch).await.map_err(|e| format!("MapFetch: {e}"))?;
    crate::meter::record_unmetered(fetch.len(), fetch.len(), bytes.len(), bytes.len());
    let next = match Response::decode(&bytes)? {
        Response::MapBytes { map, .. } => ShardMap::from_binary(&map)?,
        Response::Refused(r) => return Err(format!("MapFetch refused: {} {}", r.sqlstate_str(), r.message)),
        other => return Err(format!("MapFetch answered with kind {:#04x}", other.kind())),
    };
    let text = next.to_text();
    if shared.map.install(next)? {
        log::info!("map epoch {} fetched from a shard by the status poll", shared.map.epoch());
        if let Some(path) = &shared.cfg.map_file {
            let (p, bytes) = (path.clone(), text.into_bytes());
            tokio::task::spawn_blocking(move || crate::state::write_atomic(&p, &bytes))
                .await
                .map_err(|e| e.to_string())?
                .map_err(|e| format!("{path}: {e}"))?;
        }
    }
    Ok(())
}

/// Every shard's status (one after another), its backup status (asked of
/// all at once), and the gateway's own counters.
async fn overview(ctx: &ApiContext) -> Reply {
    let map = ctx.shared.map.get();
    let cfg = &ctx.shared.cfg;
    // One at a time: the polls share one task, so another shard's TLS
    // handshake run while this one waits for its Hello reply would be
    // counted in this one's round trip. A dial is a couple of ms a shard.
    let mut statuses = Vec::with_capacity(map.shards().len());
    for s in map.shards() {
        statuses.push((s.id, s.addr.clone(), shard_status(ctx, s.id, &s.addr).await));
    }
    let asks = statuses.into_iter().map(|(id, addr, mut status)| async move {
        if status.get("reachable") == Some(&Value::Bool(true)) {
            let backup = match shard_query_at(&ctx.shared, id, &addr, &cfg.api_shard_database, &cfg.api_shard_role, &["SHOW BACKUP STATUS".to_string()]).await {
                Ok(rows) => Value::from(rows_json(&rows)),
                Err(e) => json!({ "error": e }),
            };
            status["backup"] = backup;
        }
        status
    });
    let shards: Vec<Value> = join_all(asks.collect()).await;
    let gateway: serde_json::Map<String, Value> = crate::admin::show_gateway(&ctx.shared).into_iter().map(|(k, v)| (k, Value::String(v))).collect();
    let down = shards.iter().filter(|s| s.get("reachable") != Some(&Value::Bool(true))).count();
    (200, json!({ "epoch": map.epoch(), "shards": shards, "shards_down": down, "gateway": gateway }))
}

/// Runs every future at once and keeps their outputs in order.
pub async fn join_all<F: Future>(futures: Vec<F>) -> Vec<F::Output> {
    let mut futures: Vec<Pin<Box<F>>> = futures.into_iter().map(Box::pin).collect();
    let mut out: Vec<Option<F::Output>> = futures.iter().map(|_| None).collect();
    std::future::poll_fn(|cx| {
        let mut pending = false;
        for (f, slot) in futures.iter_mut().zip(out.iter_mut()) {
            if slot.is_none() {
                match f.as_mut().poll(cx) {
                    std::task::Poll::Ready(v) => *slot = Some(v),
                    std::task::Poll::Pending => pending = true,
                }
            }
        }
        if pending { std::task::Poll::Pending } else { std::task::Poll::Ready(()) }
    })
    .await;
    out.into_iter().map(|v| v.expect("every future finished")).collect()
}

/// `/v1/forwards` (forward.rs): the forwards open now, one opened or changed
/// (stored first, so a restart opens it again), one closed.
async fn forwards_api(ctx: &ApiContext, method: &str, rest: &[&str], body: &Value) -> Reply {
    use crate::forward::TlsMode;
    match (method, rest) {
        ("GET", []) => (
            200,
            json!({ "forwards": crate::forward::list().into_iter().map(|(p, t, l, m)| json!({ "port": p, "target": t, "label": l, "tls": m.as_str() })).collect::<Vec<_>>() }),
        ),
        ("PUT", [port]) => {
            let Ok(port) = port.parse::<u16>() else { return (400, json!({ "error": "the port is a number" })) };
            let Some(target) = body.get("target").and_then(Value::as_str).map(str::to_string) else {
                return (400, json!({ "error": "the body is {\"target\": \"[addr]:3306\", \"label\"?, \"tls\"?: \"passthrough\" | \"terminate\"}" }));
            };
            let label: String = body.get("label").and_then(Value::as_str).unwrap_or("").chars().filter(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '/')).take(100).collect();
            // Absent is pass-through; anything given must be a mode, word
            // for word (a typo is never read as the weaker one).
            let tls = match body.get("tls") {
                None | Some(Value::Null) => TlsMode::Passthrough,
                Some(v) => match v.as_str().and_then(TlsMode::parse) {
                    Some(m) => m,
                    None => return (400, json!({ "error": "\"tls\" is \"passthrough\" or \"terminate\"" })),
                },
            };
            if let Err(e) = crate::forward::check(&ctx.shared, port, &target, tls) {
                return (400, json!({ "error": e }));
            }
            // Before anything is stored or closed: a gateway that cannot
            // terminate keeps what it has.
            if tls == TlsMode::Terminate
                && let Err(e) = crate::forward::can_terminate(&ctx.shared, &target)
            {
                return (409, json!({ "error": e }));
            }
            let sql = format!(
                "INSERT INTO gateway_forwards (port, target, label, updated_at, tls) VALUES ({port}, {}, {}, {}, {}) ON CONFLICT (port) DO UPDATE SET target = EXCLUDED.target, label = EXCLUDED.label, updated_at = EXCLUDED.updated_at, tls = EXCLUDED.tls",
                sql_text(&target),
                sql_text(&label),
                now_secs(),
                sql_text(tls.as_str())
            );
            if let Err(e) = ctx.store.run(&sql).await {
                return (500, json!({ "error": e.to_string() }));
            }
            match crate::forward::start(&ctx.shared, port, target.clone(), label.clone(), tls).await {
                Ok(()) => (200, json!({ "port": port, "target": target, "label": label, "tls": tls.as_str() })),
                Err(e) => (409, json!({ "error": e })),
            }
        }
        ("DELETE", [port]) => {
            let Ok(port) = port.parse::<u16>() else { return (400, json!({ "error": "the port is a number" })) };
            let _ = ctx.store.run(&format!("DELETE FROM gateway_forwards WHERE port = {port}")).await;
            (200, json!({ "port": port, "closed": crate::forward::stop(&ctx.shared, port) }))
        }
        _ => (404, json!({ "error": "no such path" })),
    }
}

#[cfg(test)]
mod limit_tests {
    use super::*;

    #[test]
    fn a_stop_is_prepared_within_a_time() {
        let of = |body: Value| prepare_limit(&body).map(|d| d.as_secs());
        assert_eq!((of(Value::Null), of(json!({})), of(json!({ "timeout_secs": null }))), (Ok(90), Ok(90), Ok(90)));
        assert_eq!((of(json!({ "timeout_secs": 1 })), of(json!({ "timeout_secs": 600 }))), (Ok(1), Ok(600)));
        for bad in [json!(0), json!(601), json!(-1), json!("5")] {
            assert!(of(json!({ "timeout_secs": bad })).is_err());
        }
    }
}

/// The firewall's API on a real store (one of the two tests of this crate
/// that start an engine, one per process: they take turns, `ENGINE_TEST`): validation, PUT/GET/DELETE, and the
/// stored rows read back at a start.
#[cfg(all(test, feature = "firewall"))]
mod firewall_tests {
    use super::*;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_firewall_api_stores_validates_and_reloads() {
        let _turn = crate::ENGINE_TEST.lock().await;
        let db = rasterizeddb_embedded::Builder::in_memory().low_memory().allow_unauthenticated_loopback(true).start().await.unwrap();
        let store = db.connect().await.unwrap();
        store.run(crate::firewall::TABLE).await.unwrap();
        let ctx = ApiContext { shared: Arc::new(crate::probe_shared(crate::config::Config::default())), store: Arc::new(store) };
        crate::firewall::test_loaded();
        let put = |db: &'static str, body: Value| {
            let ctx = &ctx;
            async move { firewall_api(ctx, "PUT", &[db], &body).await }
        };

        let (s, v) = put("fwapi_acme", json!({ "mode": "allow", "cidrs": ["203.0.113.0/24", "2001:db8::1", "::ffff:198.51.100.7"] })).await;
        assert_eq!(s, 200, "{v}");
        assert_eq!(v["cidrs"], json!(["203.0.113.0/24", "2001:db8::1/128", "198.51.100.7/32"]));
        assert_eq!(v["mode"], "allow");
        assert_eq!(v["refused"], 0);
        assert!(v.get("warning").is_none());
        let (s, v) = put("fwapi_shut", json!({ "mode": "allow", "cidrs": [] })).await;
        assert_eq!(s, 200);
        assert!(v["warning"].as_str().unwrap().contains("refuses every connection"), "{v}");
        let (s, _) = put("fwapi_deny", json!({ "mode": "deny", "cidrs": ["10.0.0.0/8"] })).await;
        assert_eq!(s, 200);

        for (body, why) in [
            (json!({ "mode": "allow", "cidrs": ["10.1.2.3/8"] }), "host bits"),
            (json!({ "mode": "allow", "cidrs": ["nope"] }), "not an address"),
            (json!({ "mode": "allow", "cidrs": [5] }), "not a string"),
            (json!({ "mode": "allow", "cidrs": "10.0.0.0/8" }), "not an array"),
            (json!({ "mode": "maybe", "cidrs": [] }), "bad mode"),
            (json!({ "cidrs": [] }), "no mode"),
            (json!({ "mode": "deny", "cidrs": (0..257).map(|i| format!("10.0.{}.{}", i / 256, i % 256)).collect::<Vec<_>>() }), "too many"),
        ] {
            let (s, v) = put("fwapi_acme", body).await;
            assert_eq!(s, 400, "{why}: {v}");
            assert!(v["error"].is_string(), "{why}");
        }
        let (s, _) = firewall_api(&ctx, "PUT", &["bad name"], &json!({ "mode": "off" })).await;
        assert_eq!(s, 400, "a plain database name");
        let (s, _) = firewall_api(&ctx, "GET", &["x;drop"], &Value::Null).await;
        assert_eq!(s, 400);

        let (s, v) = firewall_api(&ctx, "GET", &["fwapi_acme"], &Value::Null).await;
        assert_eq!(s, 200);
        assert_eq!(v["cidrs"].as_array().unwrap().len(), 3, "a refused PUT changed nothing: {v}");
        let (_, v) = firewall_api(&ctx, "GET", &["fwapi_none"], &Value::Null).await;
        assert_eq!(v, json!({ "database": "fwapi_none", "mode": "off", "cidrs": [], "refused": 0 }));
        let (_, v) = firewall_api(&ctx, "GET", &[], &Value::Null).await;
        let names: Vec<&str> = v["rules"].as_array().unwrap().iter().filter_map(|r| r["database"].as_str()).filter(|d| d.starts_with("fwapi_")).collect();
        assert_eq!(names, ["fwapi_acme", "fwapi_deny", "fwapi_shut"]);

        let (s, v) = firewall_api(&ctx, "DELETE", &["fwapi_deny"], &Value::Null).await;
        assert_eq!((s, v["mode"].as_str()), (200, Some("off")));
        let (s, _) = put("fwapi_shut", json!({ "mode": "off" })).await;
        assert_eq!(s, 200);
        assert!(crate::firewall::global().rule("fwapi_shut").is_none());

        // What a restart reads: only acme's rule is left, as stored.
        let fresh = crate::firewall::Firewall::default();
        assert_eq!(crate::firewall::load(&fresh, &ctx.store).await.unwrap(), 1);
        let r = fresh.rule("fwapi_acme").expect("stored");
        assert_eq!(r.cidrs(), ["203.0.113.0/24", "2001:db8::1/128", "198.51.100.7/32"]);
        assert!(fresh.allows("fwapi_acme", Some("203.0.113.9".parse().unwrap())));
        assert!(!fresh.allows("fwapi_acme", Some("192.0.2.1".parse().unwrap())));
        // A row that does not parse refuses everyone; a table that cannot
        // be read is an error (the gateway then refuses all but loopback).
        ctx.store.run("INSERT INTO gateway_firewall (database, mode, cidrs, updated_at) VALUES ('fwapi_bad', 'allow', 'garbage', 0)").await.unwrap();
        crate::firewall::load(&fresh, &ctx.store).await.unwrap();
        assert!(fresh.rule("fwapi_bad").unwrap().broken.is_some());
        assert!(!fresh.allows("fwapi_bad", Some("127.0.0.1".parse().unwrap())));
        ctx.store.run("DROP TABLE gateway_firewall").await.unwrap();
        assert!(crate::firewall::load(&fresh, &ctx.store).await.is_err());
    }
}

/// `/v1/forwards` on a real store: the `tls` mode validated, stored, listed,
/// changed and read back at a start; an older store's table given its column.
#[cfg(all(test, feature = "tls"))]
mod forward_tests {
    use super::*;
    use crate::forward::test_kit::*;
    use crate::forward::{self, TlsMode};

    async fn stored(store: &rasterizeddb_client::Client) -> Vec<(i64, String, String)> {
        let rows = store.run("SELECT port, target, tls FROM gateway_forwards ORDER BY port").await.unwrap();
        rows.iter().map(|r| (r.get::<i64>(0).unwrap(), r.get::<String>(1).unwrap(), r.get::<String>(2).unwrap())).collect()
    }

    fn open_mode(port: u16) -> Option<TlsMode> {
        forward::list().into_iter().find(|f| f.0 == port).map(|f| f.3)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_forwards_api_takes_stores_and_restores_the_tls_mode() {
        let _turn = crate::ENGINE_TEST.lock().await;
        let db = rasterizeddb_embedded::Builder::in_memory().low_memory().allow_unauthenticated_loopback(true).start().await.unwrap();
        let store = Arc::new(db.connect().await.unwrap());
        // A loopback address of this test's own: a forward's target port is
        // one of the real ones, which something else may hold on 127.0.0.1.
        let ip = format!("127.83.{}.{}", std::process::id() % 250 + 1, std::process::id() / 250 % 250 + 1);
        let (redis, mysql, mssql) = (format!("{ip}:6379"), format!("{ip}:3306"), format!("{ip}:1433"));
        let (old, term, pass, bad) = (port(10), port(11), port(12), port(13));

        // A store from before the column: its forward was pass-through.
        store.run("CREATE TABLE gateway_forwards (port BIGINT PRIMARY KEY, target TEXT NOT NULL, label TEXT NOT NULL, updated_at BIGINT NOT NULL)").await.unwrap();
        store.run(&format!("INSERT INTO gateway_forwards (port, target, label, updated_at) VALUES ({old}, '{mysql}', '', 1)")).await.unwrap();
        forward::migrate(&store).await.unwrap();
        forward::migrate(&store).await.expect("a second start changes nothing");
        store.run(forward::TABLE).await.expect("the table as a new store makes it, over the migrated one");
        assert_eq!(stored(&store).await, [(old as i64, mysql.clone(), "passthrough".to_string())]);

        let kit = Kit::new("api", &ip, true);
        let bare = Kit::new("api-bare", &ip, false);
        let ctx = ApiContext { shared: kit.shared.clone(), store: store.clone() };
        let no_cert = ApiContext { shared: bare.shared.clone(), store: store.clone() };
        let shard = tls_shard(&redis, &leaf(&kit.cluster_ca, &[&ip])).await;
        let put = |ctx: &'static ApiContext, port: u16, body: Value| async move { forwards_api(ctx, "PUT", &[&port.to_string()], &body).await };
        // The contexts outlive every call below.
        let (ctx, no_cert): (&'static ApiContext, &'static ApiContext) = (Box::leak(Box::new(ctx)), Box::leak(Box::new(no_cert)));

        // MySQL and SQL Server are pass-through only; a mode is one of two words.
        for target in [&mysql, &mssql] {
            let (s, v) = put(ctx, term, json!({ "target": target, "tls": "terminate" })).await;
            assert_eq!(s, 400, "{v}");
            assert!(v["error"].as_str().unwrap().contains("cannot be terminated"), "{v}");
        }
        for tls in [json!("Terminate"), json!("on"), json!(true), json!(1), json!("")] {
            let (s, v) = put(ctx, term, json!({ "target": redis, "tls": tls })).await;
            assert_eq!(s, 400, "{v}");
        }
        // No public certificate: refused, nothing stored, nothing opened.
        let (s, v) = put(no_cert, term, json!({ "target": redis, "tls": "terminate" })).await;
        assert_eq!(s, 409, "{v}");
        assert!(v["error"].as_str().unwrap().contains("tls_cert"), "{v}");
        assert_eq!(stored(&store).await.len(), 1, "only the old row");
        assert_eq!(open_mode(term), None);

        // Terminate, with one: stored, listed, and it relays.
        let (s, v) = put(ctx, term, json!({ "target": redis, "label": "acme", "tls": "terminate" })).await;
        assert_eq!((s, &v), (200, &json!({ "port": term, "target": redis, "label": "acme", "tls": "terminate" })));
        let (s, v) = put(ctx, pass, json!({ "target": redis })).await;
        assert_eq!((s, v["tls"].as_str()), (200, Some("passthrough")), "the default");
        let (_, v) = forwards_api(ctx, "GET", &[], &Value::Null).await;
        let listed: Vec<(u64, &str)> =
            v["forwards"].as_array().unwrap().iter().map(|f| (f["port"].as_u64().unwrap(), f["tls"].as_str().unwrap())).filter(|f| [term as u64, pass as u64].contains(&f.0)).collect();
        assert_eq!(listed, [(term as u64, "terminate"), (pass as u64, "passthrough")]);
        assert_eq!(stored(&store).await[1..], [(term as i64, redis.clone(), "terminate".to_string()), (pass as i64, redis.clone(), "passthrough".to_string())]);
        let mut c = client(term, &kit.public_ca, PUBLIC_NAME).await.expect("the public certificate");
        assert_eq!(exchange(&mut c, b"ping").await, b"PING");
        // The pass-through one is the shard's own TLS, untouched.
        let mut direct = client(pass, &kit.cluster_ca, &ip).await.expect("the shard's certificate, through the forward");
        assert_eq!(exchange(&mut direct, b"direct").await, b"DIRECT");
        assert!(client(pass, &kit.public_ca, PUBLIC_NAME).await.is_err());

        // The same again changes nothing (the open connection lives on); a
        // terminate asked of a gateway without a certificate leaves the
        // stored and the open forward as they are.
        let (s, _) = put(ctx, term, json!({ "target": redis, "label": "acme", "tls": "terminate" })).await;
        assert_eq!(s, 200);
        assert_eq!(exchange(&mut c, b"still").await, b"STILL");
        let (s, _) = put(no_cert, pass, json!({ "target": redis, "tls": "terminate" })).await;
        assert_eq!(s, 409);
        assert_eq!(open_mode(pass), Some(TlsMode::Passthrough));
        assert_eq!(stored(&store).await[2].2, "passthrough");

        // Another mode re-opens the port in it, both ways.
        let (s, _) = put(ctx, pass, json!({ "target": redis, "tls": "terminate" })).await;
        assert_eq!(s, 200);
        assert_eq!(open_mode(pass), Some(TlsMode::Terminate));
        let mut c2 = client(pass, &kit.public_ca, PUBLIC_NAME).await.expect("terminated now");
        assert_eq!(exchange(&mut c2, b"now").await, b"NOW");
        let (s, _) = put(ctx, pass, json!({ "target": redis, "tls": "passthrough" })).await;
        assert_eq!(s, 200);
        assert_eq!(stored(&store).await[2].2, "passthrough");
        let mut direct = client(pass, &kit.cluster_ca, &ip).await.expect("pass-through again");
        assert_eq!(exchange(&mut direct, b"back").await, b"BACK");

        // A restart: every stored forward in its stored mode.
        store.run(&format!("INSERT INTO gateway_forwards (port, target, label, updated_at, tls) VALUES ({bad}, '{redis}', '', 1, 'opportunistic')")).await.unwrap();
        for p in [old, term, pass, bad] {
            forward::stop(&kit.shared, p);
        }
        forward::restore(&store, &kit.shared).await;
        assert_eq!([old, term, pass, bad].map(open_mode), [Some(TlsMode::Passthrough), Some(TlsMode::Terminate), Some(TlsMode::Passthrough), None], "a mode this gateway does not know is not opened");
        let mut c = client(term, &kit.public_ca, PUBLIC_NAME).await.expect("terminated after the restart");
        assert_eq!(exchange(&mut c, b"restored").await, b"RESTORED");
        // The same store under a gateway without a certificate: the
        // terminate forward is not opened, and not as pass-through either.
        for p in [old, term, pass] {
            forward::stop(&kit.shared, p);
        }
        forward::restore(&store, &bare.shared).await;
        assert_eq!([old, term, pass, bad].map(open_mode), [Some(TlsMode::Passthrough), None, Some(TlsMode::Passthrough), None]);
        assert_eq!(stored(&store).await[1].2, "terminate", "and it stays stored as it was");

        let (s, v) = forwards_api(ctx, "DELETE", &[&pass.to_string()], &Value::Null).await;
        assert_eq!((s, v["closed"].as_bool()), (200, Some(true)));
        assert_eq!(stored(&store).await.len(), 3);
        forward::stop(&bare.shared, old);
        assert!(shard.accepted() > 0);
        drop(store);
    }
}
