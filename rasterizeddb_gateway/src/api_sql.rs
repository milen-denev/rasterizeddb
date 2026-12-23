//! `POST /v1/sql` on the configuration API's port (setting `api_sql`, off
//! unless set): one request, one login, one batch of SQL, its rows as JSON.
//! For a service that speaks for a database role over HTTP and holds that
//! role's password (an MCP server in front of hosted databases), so it needs
//! neither a PostgreSQL driver nor a connection of its own.
//!
//! **Who it runs as.** Not the API's bearer token: the request names a
//! `database`, a `role` and that role's `password`, and the gateway checks
//! the password against the role's SCRAM keys on its shard, the keys a
//! PostgreSQL login is checked against (same cache, `auth_cache_secs`). A
//! wrong password, an unknown role and a role that may not log in answer
//! the same `401`. The statement then runs on the shard in a session opened
//! as that role, so what it may read and change is what the engine grants
//! the role, nothing more. The operator's token gives no access here and is
//! not asked for.
//!
//! **What a client login meets, this meets too:**
//! - the database's firewall rule (feature `firewall`), against `client_ip`:
//!   the address of whoever the caller speaks for. A database with a rule
//!   refuses a request that names none. The answer is a wrong password's
//!   `401`, after the same work: another one would tell that the database
//!   exists;
//! - the role's route (`user_routing`): its shard, `503` while the route is
//!   paused, `403` when it is refused;
//! - the database's caps (`database_max_sessions`, `database_max_in_flight`).
//!
//! **The request** (JSON, at most 1 MiB as every request here):
//!
//! | key | | |
//! |---|---|---|
//! | `database`, `role`, `password` | required | the login |
//! | `sql` | required | one or more statements, as a simple query runs them |
//! | `client_ip` | | the end client's address, for the firewall |
//! | `max_rows` | 1000 | rows kept, at most 10000; the statement is cancelled past it |
//! | `max_bytes` | 1 MiB | cell bytes kept, at most 8 MiB; a row that is larger is not read at all |
//! | `timeout_ms` | 30000 | at most 300000; past it the statement is cancelled: `57014` |
//! | `read_only` | false | the session's transactions are read-only (`default_transaction_read_only`) |
//!
//! **The answer**, `200`: `{"columns": [...], "types": [oid...], "rows":
//! [[text | null, ...], ...], "tags": ["SELECT 3", ...], "truncated": bool}`:
//! the last result set of the batch, every cell in PostgreSQL's text format,
//! and each statement's command tag. A statement the database refuses is
//! `400` with `{"error", "sqlstate"}`; the login's refusals are `401`,
//! `403`, `429` and `503`; a shard that cannot be reached is `502`. A
//! refusal made before any statement was sent to a shard carries
//! `"ran": false`: asking again, here or at another gateway, repeats
//! nothing. A `502` without it came under a statement, whose effect is then
//! unknown.
//!
//! **Its memory.** What an answer takes is counted from before its statement
//! runs until it is written, in the database's part of the memory for answers
//! (`database_reply_memory`). A request there is no room for waits
//! (`large_message_wait_secs`), then gets `429` and `53200`, with `"ran":
//! false`; an answer that outgrows it while it is read gets `400` and `53200`.
//!
//! Nothing of a request is logged or kept: not the password, not the
//! statement. The API's audit log skips this path.

use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use rastcp::mux::MuxClient;
use rasterizeddb_router::rshard::{AuthKeys, Request, Response};
use serde_json::{Value, json};

use crate::api::{ApiContext, Reply};
use crate::hooks::Pin as UserPin;
use crate::login_keys::{self, KeysFrom};
use crate::scram;
use crate::state::Shared;

pub const DEFAULT_ROWS: usize = 1000;
pub const MAX_ROWS: usize = 10_000;
pub const DEFAULT_BYTES: usize = 1 << 20;
pub const MAX_BYTES: usize = 8 << 20;
pub const DEFAULT_TIMEOUT_MS: u64 = 30_000;
pub const MAX_TIMEOUT_MS: u64 = 300_000;
/// The iterations a role's keys may ask of this endpoint: a verifier far
/// past any the engine writes is refused, not computed.
const MAX_ITERATIONS: u32 = 2_000_000;
/// What a shard's reply may hold beside one row of `max_bytes`: the rows
/// before it, and the lengths in it.
const BESIDE_A_ROW: usize = 1 << 20;
/// What a cell and a row take beside their text, until the answer is written.
const CELL_COST: usize = 96;
/// What the cells of one answer may come to with that, for each byte of
/// `max_bytes`, and the least: a row of NULLs has no bytes at all.
const COST_PER_BYTE: usize = 8;
const LEAST_COST: usize = 32 << 20;
/// How the shard's client says that a reply was longer than it takes.
const TOO_LONG: &str = "the reply is too long";

/// A request, checked.
#[derive(Debug, PartialEq)]
pub struct SqlRequest {
    pub database: String,
    pub role: String,
    pub password: String,
    pub sql: String,
    pub client_ip: Option<IpAddr>,
    pub max_rows: usize,
    pub max_bytes: usize,
    pub timeout: Duration,
    pub read_only: bool,
}

fn plain_name(s: &str) -> bool {
    !s.is_empty() && s.len() <= 63 && s.as_bytes()[0].is_ascii_alphabetic() && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

/// The body as a request, or what is wrong with it. Unknown keys are
/// refused, so a misspelt limit is not silently the default.
pub fn parse_request(body: &Value) -> Result<SqlRequest, String> {
    let Some(o) = body.as_object() else { return Err("the body is {\"database\", \"role\", \"password\", \"sql\", …}".into()) };
    const KNOWN: &[&str] = &["database", "role", "password", "sql", "client_ip", "max_rows", "max_bytes", "timeout_ms", "read_only"];
    if let Some(k) = o.keys().find(|k| !KNOWN.contains(&k.as_str())) {
        return Err(format!("{k:?} is not a key of this request"));
    }
    let text = |k: &str| o.get(k).and_then(Value::as_str).map(str::to_string).ok_or_else(|| format!("{k:?} is required, a string"));
    let (database, role, password, sql) = (text("database")?, text("role")?, text("password")?, text("sql")?);
    if !plain_name(&database) || !plain_name(&role) {
        return Err("a database or role name is letters, digits and _, starting with a letter, at most 63 bytes".into());
    }
    if password.is_empty() || password.len() > 1024 {
        return Err("the password is 1 to 1024 bytes".into());
    }
    if sql.trim().is_empty() {
        return Err("\"sql\" is empty".into());
    }
    if sql.contains('\0') {
        return Err("\"sql\" holds a NUL byte".into());
    }
    let number = |k: &str, default: u64, max: u64| -> Result<u64, String> {
        match o.get(k) {
            None | Some(Value::Null) => Ok(default),
            Some(v) => match v.as_u64() {
                Some(n) if (1..=max).contains(&n) => Ok(n),
                _ => Err(format!("{k:?} is a number from 1 to {max}")),
            },
        }
    };
    let client_ip = match o.get("client_ip") {
        None | Some(Value::Null) => None,
        Some(v) => Some(v.as_str().and_then(|s| s.trim().parse::<IpAddr>().ok()).ok_or("\"client_ip\" is an IP address")?),
    };
    let read_only = match o.get("read_only") {
        None | Some(Value::Null) => false,
        Some(Value::Bool(b)) => *b,
        Some(_) => return Err("\"read_only\" is true or false".into()),
    };
    Ok(SqlRequest {
        database,
        role,
        password,
        sql,
        client_ip,
        max_rows: number("max_rows", DEFAULT_ROWS as u64, MAX_ROWS as u64)? as usize,
        max_bytes: number("max_bytes", DEFAULT_BYTES as u64, MAX_BYTES as u64)? as usize,
        timeout: Duration::from_millis(number("timeout_ms", DEFAULT_TIMEOUT_MS, MAX_TIMEOUT_MS)?),
        read_only,
    })
}

/// PBKDF2-HMAC-SHA-256, one block: SCRAM's `SaltedPassword` (RFC 5802 `Hi`).
pub fn salted_password(password: &[u8], salt: &[u8], iterations: u32) -> [u8; 32] {
    let mut first = salt.to_vec();
    first.extend_from_slice(&1u32.to_be_bytes());
    let mut u = scram::hmac(password, &first);
    let mut out = u;
    for _ in 1..iterations.max(1) {
        u = scram::hmac(password, &u);
        for (o, x) in out.iter_mut().zip(u) {
            *o ^= x;
        }
    }
    out
}

/// Whether `password` is the one `keys` were made from: its `StoredKey`
/// (`H(HMAC(SaltedPassword, "Client Key"))`) compared in constant time.
pub fn password_matches(password: &str, keys: &AuthKeys) -> bool {
    let salted = salted_password(password.as_bytes(), &keys.salt, keys.iterations);
    let stored = scram::sha256(&scram::hmac(&salted, b"Client Key"));
    scram::ct_eq(&stored, &keys.stored_key)
}

/// Passwords proven a moment ago, by `(database, role)`: the `StoredKey`
/// they were proven against and the password under the gateway's secret.
/// A request a second later skips the key derivation; a changed password
/// (another `StoredKey`) never matches an entry.
struct Proven(Mutex<HashMap<(String, String), ([u8; 32], [u8; 32], Instant)>>);

static PROVEN: std::sync::LazyLock<Proven> = std::sync::LazyLock::new(|| Proven(Mutex::new(HashMap::new())));

impl Proven {
    fn holds(&self, database: &str, role: &str, stored_key: &[u8; 32], tag: &[u8; 32], ttl: Duration) -> bool {
        let g = self.0.lock().unwrap_or_else(|e| e.into_inner());
        g.get(&(database.to_string(), role.to_string())).is_some_and(|(k, t, at)| at.elapsed() < ttl && scram::ct_eq(k, stored_key) && scram::ct_eq(t, tag))
    }

    fn keep(&self, database: &str, role: &str, stored_key: [u8; 32], tag: [u8; 32]) {
        let mut g = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if g.len() >= 4096 {
            g.clear();
        }
        g.insert((database.to_string(), role.to_string()), (stored_key, tag, Instant::now()));
    }
}

/// A refusal before any statement was sent to a shard (`"ran": false`):
/// the caller may safely ask again, here or at another gateway.
fn refuse(status: u16, sqlstate: &str, message: impl Into<String>) -> Reply {
    (status, json!({ "error": message.into(), "sqlstate": sqlstate, "ran": false }))
}

/// A connection to a shard that has said Hello.
async fn greet(shared: &Shared, shard: u32, largest: usize) -> Result<MuxClient, String> {
    let map = shared.map.get();
    let addr = map.shard(shard).map(|s| s.addr.clone()).ok_or_else(|| format!("shard {shard} is not in the map"))?;
    let hello = Request::Hello { cluster_id: map.cluster_id(), gateway: format!("{} api", shared.cfg.gateway_name), map_epoch: map.epoch(), map_digest: map.digest() }.encode();
    drop(map);
    let client = crate::core::build_client_for(shared, &addr, largest)?;
    client.connect().await.map_err(|e| format!("shard {shard}: {e}"))?;
    let b = client.send(&hello).await.map_err(|e| format!("shard {shard}: {e}"))?;
    crate::meter::record_unmetered(hello.len(), hello.len(), b.len(), b.len());
    match Response::decode(&b)? {
        Response::HelloOk { .. } => Ok(client),
        Response::Refused(r) => Err(format!("shard {shard}: {}", r.message)),
        other => Err(format!("shard {shard} answered Hello with kind {:#04x}", other.kind())),
    }
}

/// What each of the shards `from` names answers. The connections go to
/// `open`: the statement runs on its shard's.
async fn ask(shared: &Shared, from: &KeysFrom, largest: usize, open: &Mutex<Vec<(u32, MuxClient)>>) -> Vec<Result<AuthKeys, String>> {
    let mut calls = Vec::with_capacity(from.shards.len());
    for &id in &from.shards {
        calls.push(ask_shard(shared, id, &from.ask, largest, open));
    }
    login_keys::all(calls).await
}

async fn ask_shard(shared: &Shared, shard: u32, req: &[u8], largest: usize, open: &Mutex<Vec<(u32, MuxClient)>>) -> Result<AuthKeys, String> {
    let client = greet(shared, shard, largest).await?;
    // Connecting takes longer than `LEAST`: the lookup has it for itself.
    let least = tokio::time::Instant::now() + login_keys::LEAST;
    let b = client.send(req).await.map_err(|e| format!("shard {shard}: {e}"))?;
    crate::meter::record_unmetered(req.len(), req.len(), b.len(), b.len());
    let keys = match Response::decode(&b)? {
        Response::AuthKeys(k) => k,
        Response::Refused(r) => return Err(format!("shard {shard}: {}", r.message)),
        other => return Err(format!("shard {shard} answered with kind {:#04x}", other.kind())),
    };
    tokio::time::sleep_until(least).await;
    open.lock().unwrap_or_else(|e| e.into_inner()).push((shard, client));
    Ok(keys)
}

/// What a batch gave.
#[derive(Default, Debug)]
struct Outcome {
    columns: Vec<String>,
    types: Vec<u32>,
    rows: Vec<Vec<Option<String>>>,
    tags: Vec<String>,
    truncated: bool,
    /// What its rows take in memory.
    cost: usize,
}

/// How much one answer may be.
struct Caps<'a> {
    max_rows: usize,
    max_bytes: usize,
    /// Counts the rows as they are kept, beside `base`, which was counted
    /// for the reply being read.
    held: Option<&'a mut crate::pg::Held>,
    base: usize,
}

/// A RowDescription's column names and type OIDs.
fn row_description(msg: &[u8]) -> (Vec<String>, Vec<u32>) {
    let b = crate::pg::body(msg);
    let n = b.get(0..2).map_or(0, |x| i16::from_be_bytes([x[0], x[1]]).max(0) as usize);
    let mut rest = b.get(2..).unwrap_or(&[]);
    let (mut names, mut types) = (Vec::with_capacity(n), Vec::with_capacity(n));
    for _ in 0..n {
        let Some((name, after)) = crate::pg::cstr(rest) else { break };
        names.push(name.to_string());
        // table oid (4), attribute (2), then the type oid.
        types.push(after.get(6..10).map_or(0, |x| u32::from_be_bytes([x[0], x[1], x[2], x[3]])));
        rest = after.get(18..).unwrap_or(&[]);
    }
    (names, types)
}

/// A DataRow's cells as text, and their bytes.
fn data_row(msg: &[u8]) -> (Vec<Option<String>>, usize) {
    let b = crate::pg::body(msg);
    let n = b.get(0..2).map_or(0, |x| i16::from_be_bytes([x[0], x[1]]).max(0) as usize);
    let (mut at, mut bytes) = (2usize, 0usize);
    let mut cells = Vec::with_capacity(n);
    for _ in 0..n {
        let Some(len) = b.get(at..at + 4).map(|x| i32::from_be_bytes([x[0], x[1], x[2], x[3]])) else { break };
        at += 4;
        if len < 0 {
            cells.push(None);
            continue;
        }
        let end = at + len as usize;
        let cell = b.get(at..end).map(|v| String::from_utf8_lossy(v).into_owned());
        bytes += cell.as_ref().map_or(0, String::len);
        cells.push(cell);
        at = end;
    }
    (cells, bytes)
}

/// A CommandComplete's tag.
fn command_tag(msg: &[u8]) -> String {
    crate::pg::cstr(crate::pg::body(msg)).map(|(t, _)| t.to_string()).unwrap_or_default()
}

/// A statement's failure: what the database said (`400`), or the link.
enum Failure {
    Sql { sqlstate: String, message: String },
    Link(String),
}

/// One simple query on an open session, its results added to `out`.
/// `Ok(false)`: a cap was reached and reading stopped (the caller cancels).
async fn simple_query<F, Fut>(call: &F, session: u64, epoch: u64, sql: &str, out: &mut Outcome, caps: &mut Caps<'_>, bytes: &mut usize) -> Result<bool, Failure>
where
    F: Fn(Vec<u8>) -> Fut,
    Fut: std::future::Future<Output = Result<Response, String>>,
{
    let mut q = vec![b'Q'];
    q.extend_from_slice(&((sql.len() + 5) as i32).to_be_bytes());
    q.extend_from_slice(sql.as_bytes());
    q.push(0);
    let mut req = Vec::new();
    Request::encode_pg(&mut req, session, epoch, &q);
    let mut reply = call(req).await;
    loop {
        match reply {
            Ok(Response::PgReply { more, bytes: b, .. }) => {
                for (t, m) in crate::pg::messages(&b) {
                    match t {
                        b'T' => {
                            (out.columns, out.types) = row_description(m);
                            out.rows.clear();
                            *bytes = 0;
                            out.cost = 0;
                        }
                        b'D' => {
                            let most = LEAST_COST.max(caps.max_bytes.saturating_mul(COST_PER_BYTE));
                            if out.rows.len() >= caps.max_rows || out.cost >= most {
                                out.truncated = true;
                                return Ok(false);
                            }
                            let (cells, n) = data_row(m);
                            if *bytes + n > caps.max_bytes {
                                out.truncated = true;
                                return Ok(false);
                            }
                            *bytes += n;
                            // The text is held as read, as JSON, and as sent.
                            out.cost += 3 * n + CELL_COST * (cells.len() + 1);
                            if let Some(h) = &mut caps.held
                                && !h.hold((caps.base + out.cost).next_multiple_of(crate::pg::COUNTED))
                            {
                                // It is not all, and the rest is not wanted.
                                out.truncated = true;
                                return Err(Failure::Sql {
                                    sqlstate: "53200".to_string(),
                                    message: "the gateway's memory for this database's answers is in use; try again, or ask for less at a time".to_string(),
                                });
                            }
                            out.rows.push(cells);
                        }
                        b'C' => out.tags.push(command_tag(m)),
                        b'E' => {
                            return Err(Failure::Sql {
                                sqlstate: crate::pg::error_sqlstate(m).unwrap_or("XX000").to_string(),
                                message: crate::pg::error_message(m).unwrap_or_default(),
                            });
                        }
                        _ => {}
                    }
                }
                if !more {
                    return Ok(true);
                }
                reply = call(Request::Continue { session }.encode()).await;
            }
            Ok(Response::Refused(r)) => return Err(Failure::Sql { sqlstate: r.sqlstate_str().to_string(), message: r.message }),
            Ok(other) => return Err(Failure::Link(format!("the shard answered with kind {:#04x}", other.kind()))),
            // It holds a row over `max_bytes`, which would not be kept.
            Err(e) if e == TOO_LONG => {
                out.truncated = true;
                return Ok(false);
            }
            Err(e) => return Err(Failure::Link(e)),
        }
    }
}

/// `POST /v1/sql`.
///
/// `held` counts what the answer takes, for the caller to keep until it is
/// written.
pub async fn handle(ctx: &ApiContext, body: &Value, held: &mut Option<crate::pg::Held>) -> Reply {
    let shared = &ctx.shared;
    if !shared.cfg.api_sql {
        return (404, json!({ "error": "the SQL endpoint is off on this gateway (api_sql)" }));
    }
    let req = match parse_request(body) {
        Ok(r) => r,
        Err(e) => return (400, json!({ "error": e })),
    };
    if shared.draining.load(std::sync::atomic::Ordering::Relaxed) {
        return refuse(503, "57P03", "the gateway is shutting down");
    }
    // As a login meets it: refused below, as a wrong password is.
    #[cfg(feature = "firewall")]
    let admitted = crate::firewall::global().admit(&req.database, req.client_ip, "SQL API");
    #[cfg(not(feature = "firewall"))]
    let admitted = true;
    // Before the keys are read: a database dropped after this is not run in.
    let since = shared.ended.now();

    let largest = req.max_bytes + BESIDE_A_ROW;
    // The role's keys, asked for as a PostgreSQL login asks.
    let map = shared.map.get();
    let home = shared.home(&map);
    let from = KeysFrom::of(shared, &map, &req.database, &req.role);
    drop(map);
    let routed = shared.cfg.user_routing != crate::config::UserRoutingMode::Off;
    let pin = if routed { shared.hooks.user_routing.pin(&req.database, &req.role) } else { UserPin::None };
    let open = Mutex::new(Vec::new());
    let keys = match from.read(shared, ask(shared, &from, largest, &open)).await {
        Ok(k) => k,
        Err(e) => return refuse(502, "08006", format!("the role's shard cannot be reached to authenticate: {e}")),
    };
    // An unknown role, or one that may not log in, takes the same path with
    // keys of its own making: the same work, the same answer.
    let usable = keys.found && keys.can_login && keys.iterations <= MAX_ITERATIONS && !shared.cfg.hides_operator(&req.database, &req.role);
    let check = if usable {
        keys.clone()
    } else {
        let fake = scram::Verifier::fake(&req.database, &req.role, &shared.salt_secret);
        AuthKeys { role_epoch: 0, found: false, can_login: false, iterations: fake.iterations, salt: fake.salt, stored_key: fake.stored_key, server_key: fake.server_key }
    };
    let tag = scram::hmac(&shared.secret, req.password.as_bytes());
    let ttl = Duration::from_secs(shared.cfg.auth_cache_secs.max(1));
    let proven = usable && admitted && PROVEN.holds(&req.database, &req.role, &check.stored_key, &tag, ttl);
    if !proven {
        let (password, k) = (req.password.clone(), check.clone());
        let ok = tokio::task::spawn_blocking(move || password_matches(&password, &k)).await.unwrap_or(false);
        if !(ok && usable && admitted) {
            return refuse(401, "28P01", format!("password authentication failed for role \"{}\"", req.role));
        }
        PROVEN.keep(&req.database, &req.role, check.stored_key, tag);
    }

    // The login's shard, now that it is proven.
    let shard = match pin {
        UserPin::Shard(id) => id,
        UserPin::Paused(_) => return refuse(503, "57P03", format!("database \"{}\" is being moved or edited by the operator; retry shortly", req.database)),
        UserPin::Refuse(m) => return refuse(403, "28000", m),
        UserPin::None if shared.cfg.user_routing == crate::config::UserRoutingMode::Require => {
            return refuse(403, "28000", format!("role \"{}\" is not mapped to a shard on this gateway", req.role));
        }
        UserPin::None => home,
    };
    if shared.map.get().shard(shard).is_none() {
        return refuse(502, "08006", format!("shard {shard} is not in the map"));
    }
    // The connection its keys came over, for the first try.
    let open = open.into_inner().unwrap_or_else(|e| e.into_inner());
    let mut kept: Option<MuxClient> = open.into_iter().find(|(id, _)| *id == shard).map(|(_, c)| c);

    // The database's share of this gateway, as a session and a statement.
    shared.count_elsewhere(&req.database).await;
    let Ok(slot) = shared.hooks.limits.of(&req.database).session() else {
        return refuse(429, "53300", crate::limits::too_many_sessions(&req.database));
    };
    let _in_flight = match slot.limit().statement().await {
        Ok(f) => f,
        Err(r) => return refuse(429, crate::limits::Refused::SQLSTATE, r.message(&req.database)),
    };

    // Room for one reply of the shard, as it comes and as it is read: many
    // at once would otherwise all be here before any is counted.
    let base = 2 * largest;
    let held = held.insert(crate::pg::Held::new(&shared.large).sharing(slot.limit().replies()).lasting());
    if !held.hold_in_time(base).await {
        return refuse(429, "53200", format!("the gateway's memory for answers of database \"{}\" is in use; retry shortly", req.database));
    }

    // A shard held for its restart: the statement waits for the release,
    // and is counted while it runs (`state::Holds`).
    let _busy = if shared.cfg.shard_hold { Some(shared.holds.enter(Some(shard)).await) } else { None };
    // A shard that cannot be reached is waited for (`shard_down_wait_secs`)
    // while nothing of the statement was sent.
    let deadline = std::time::Instant::now() + shared.cfg.shard_down_wait;
    // The keys the password was checked against, for the shard to check them.
    let epoch = shared.checks_identity().then_some(keys.role_epoch);
    loop {
        if shared.ended.is_over(&req.database, since) {
            return refuse(403, "57P01", crate::state::ended_message(&req.database));
        }
        let reused = kept.is_some();
        let client = match kept.take() {
            Some(c) => Ok(c),
            None => greet(shared, shard, largest).await,
        };
        let done = match client {
            Ok(c) => run(shared, shard, c, &req, epoch, held, base).await,
            Err(e) => Err(e),
        };
        match done {
            Ok(reply) => return reply,
            // It may have closed while the statement waited for its turn.
            Err(_) if reused => {}
            Err(down) if std::time::Instant::now() >= deadline => return refuse(502, "08006", down),
            Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
        }
    }
}

/// The statement's answer, or `Err` when the shard could not be reached or
/// is stopping and nothing of the statement was sent.
async fn run(shared: &Shared, shard: u32, client: MuxClient, req: &SqlRequest, login_epoch: Option<u64>, held: &mut crate::pg::Held, base: usize) -> Result<Reply, String> {
    let call = |r: Vec<u8>| {
        let client = &client;
        async move {
            let b = client.send(&r).await.map_err(|e| match e {
                rastcp::error::RastcpError::MessageTooLarge { .. } => TOO_LONG.to_string(),
                e => format!("shard {shard}: {e}"),
            })?;
            crate::meter::record_unmetered(r.len(), r.len(), b.len(), b.len());
            Response::decode(&b)
        }
    };
    let session = u64::from_le_bytes(scram::random_bytes::<8>());
    let open = Request::OpenSession {
        session,
        database: req.database.clone(),
        role: req.role.clone(),
        params: crate::session::with_epoch(&[("application_name".to_string(), "rdb-sql-api".to_string())], login_epoch),
        gateway: shared.cfg.gateway_name.clone(),
        pinned: false,
    };
    // The map epoch is the shard's of now: the connection may have waited.
    let (backend_key, epoch) = match call(open.encode()).await {
        Ok(Response::SessionOpened { backend_key, map_epoch, .. }) => (backend_key, map_epoch),
        // The connection was lost and opened again by this very request, so
        // it has said no Hello: the caller takes a new one.
        Ok(Response::Refused(r)) if r.before_effect && r.sqlstate == rasterizeddb_router::rshard::HELLO_FIRST => return Err(format!("shard {shard}: the connection was lost")),
        Ok(Response::Refused(r)) if r.before_effect && r.sqlstate == rasterizeddb_router::rshard::STOPPING => return Err(format!("shard {shard} is restarting")),
        Ok(Response::Refused(r)) => {
            // The role may have other keys than the cached ones: the next
            // request reads them afresh.
            shared.auth.forget(&req.database, &req.role);
            return Ok(refuse(403, r.sqlstate_str(), r.message.clone()));
        }
        Ok(other) => return Ok(refuse(502, "08006", format!("shard {shard} answered OpenSession with kind {:#04x}", other.kind()))),
        Err(e) => return Err(e),
    };

    let mut out = Outcome::default();
    let mut bytes = 0usize;
    let work = async {
        // The session's own bounds first: the statement's time, and whether
        // it may write. Their results are not the caller's.
        let mut prelude = vec![format!("SET statement_timeout = {}", req.timeout.as_millis())];
        if req.read_only {
            prelude.push("SET default_transaction_read_only = on".to_string());
        }
        let mut scratch = Outcome::default();
        for p in &prelude {
            let mut caps = Caps { max_rows: 1, max_bytes: 1024, held: None, base: 0 };
            simple_query(&call, session, epoch, p, &mut scratch, &mut caps, &mut 0).await?;
        }
        let mut caps = Caps { max_rows: req.max_rows, max_bytes: req.max_bytes, held: Some(held), base };
        simple_query(&call, session, epoch, &req.sql, &mut out, &mut caps, &mut bytes).await
    };
    // A little past the statement's own timeout: the database's 57014 is
    // the answer wanted; this is for a shard that says nothing.
    let done = tokio::time::timeout(req.timeout + Duration::from_secs(2), work).await;
    // Whatever still runs there stops: a cap reached, or time up.
    if out.truncated || !matches!(done, Ok(Ok(true)) | Ok(Err(Failure::Sql { .. }))) {
        let _ = tokio::time::timeout(Duration::from_secs(5), call(Request::Cancel { backend_key }.encode())).await;
    }
    let _ = tokio::time::timeout(Duration::from_secs(5), call(Request::CloseSession { session }.encode())).await;
    Ok(match done {
        Ok(Ok(_)) => (200, json!({ "columns": out.columns, "types": out.types, "rows": out.rows, "tags": out.tags, "truncated": out.truncated })),
        Ok(Err(Failure::Sql { sqlstate, message })) => (400, json!({ "error": message, "sqlstate": sqlstate })),
        // The link failed under a statement: whether it took effect is not
        // known here, so this is not one to repeat blindly.
        Ok(Err(Failure::Link(e))) => (502, json!({ "error": e, "sqlstate": "08006" })),
        Err(_) => (400, json!({ "error": format!("canceling statement: no answer within {} ms", req.timeout.as_millis()), "sqlstate": "57014" })),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hex(b: &[u8]) -> String {
        b.iter().map(|x| format!("{x:02x}")).collect()
    }

    #[test]
    fn sql_api_salted_password_is_pbkdf2() {
        // RFC 7914 §11's PBKDF2-HMAC-SHA-256 vectors, first 32 bytes.
        assert_eq!(hex(&salted_password(b"passwd", b"salt", 1)), "55ac046e56e3089fec1691c22544b605f94185216dde0465e68b9d57c20dacbc");
        // RFC 7677 §3: user "user", password "pencil".
        let salt = scram::b64_decode("W22ZaJ0SNY7soEsUEjb6gQ==").unwrap();
        let salted = salted_password(b"pencil", &salt, 4096);
        let stored = scram::sha256(&scram::hmac(&salted, b"Client Key"));
        let keys = AuthKeys { role_epoch: 1, found: true, can_login: true, iterations: 4096, salt, stored_key: stored, server_key: [0; 32] };
        assert!(password_matches("pencil", &keys));
        assert!(!password_matches("pencil ", &keys));
        assert!(!password_matches("", &keys));
        // The client proof RFC 7677 prints, from the same salted password:
        // ClientProof = ClientKey XOR HMAC(StoredKey, AuthMessage).
        let auth = "n=user,r=rOprNGfwEbeRWgbNEkqO,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096,c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0";
        let client_key = scram::hmac(&salted, b"Client Key");
        let sig = scram::hmac(&stored, auth.as_bytes());
        let proof: Vec<u8> = client_key.iter().zip(sig).map(|(a, b)| a ^ b).collect();
        assert_eq!(scram::b64_encode(&proof), "dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ=");
    }

    #[test]
    fn sql_api_request_is_checked() {
        let ok = parse_request(&json!({ "database": "shop", "role": "mcp_1", "password": "a-long-password", "sql": "SELECT 1" })).unwrap();
        assert_eq!((ok.max_rows, ok.max_bytes, ok.timeout, ok.read_only, ok.client_ip), (DEFAULT_ROWS, DEFAULT_BYTES, Duration::from_millis(DEFAULT_TIMEOUT_MS), false, None));
        let full = parse_request(&json!({
            "database": "shop", "role": "mcp_1", "password": "p", "sql": "SELECT 1", "client_ip": "203.0.113.9",
            "max_rows": 5, "max_bytes": 4096, "timeout_ms": 1500, "read_only": true
        }))
        .unwrap();
        assert_eq!((full.max_rows, full.max_bytes, full.timeout, full.read_only), (5, 4096, Duration::from_millis(1500), true));
        assert_eq!(full.client_ip, Some("203.0.113.9".parse().unwrap()));
        for bad in [
            json!(null),
            json!({ "database": "shop", "role": "r", "password": "p" }),
            json!({ "database": "shop", "role": "r", "password": "p", "sql": "  " }),
            json!({ "database": "sh op", "role": "r", "password": "p", "sql": "SELECT 1" }),
            json!({ "database": "shop", "role": "r\"; --", "password": "p", "sql": "SELECT 1" }),
            json!({ "database": "shop", "role": "r", "password": "", "sql": "SELECT 1" }),
            json!({ "database": "shop", "role": "r", "password": "p", "sql": "SELECT 1", "max_rows": 0 }),
            json!({ "database": "shop", "role": "r", "password": "p", "sql": "SELECT 1", "max_rows": MAX_ROWS + 1 }),
            json!({ "database": "shop", "role": "r", "password": "p", "sql": "SELECT 1", "timeout_ms": MAX_TIMEOUT_MS + 1 }),
            json!({ "database": "shop", "role": "r", "password": "p", "sql": "SELECT 1", "client_ip": "not-an-address" }),
            json!({ "database": "shop", "role": "r", "password": "p", "sql": "SELECT 1", "read_only": "yes" }),
            json!({ "database": "shop", "role": "r", "password": "p", "sql": "SELECT 1", "maxrows": 5 }),
            json!({ "database": "shop", "role": "r", "password": "p", "sql": "SELECT 1\u{0}" }),
        ] {
            assert!(parse_request(&bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn sql_api_messages_are_read() {
        let mut b = Vec::new();
        crate::pg::row_description(&mut b, &["id", "name"]);
        crate::pg::data_row(&mut b, &[Some("7"), None]);
        crate::pg::data_row(&mut b, &[Some("8"), Some("héllo")]);
        crate::pg::command_complete(&mut b, "SELECT 2");
        let mut out = Outcome::default();
        for (t, m) in crate::pg::messages(&b) {
            match t {
                b'T' => (out.columns, out.types) = row_description(m),
                b'D' => out.rows.push(data_row(m).0),
                b'C' => out.tags.push(command_tag(m)),
                _ => {}
            }
        }
        assert_eq!(out.columns, ["id", "name"]);
        assert_eq!(out.types.len(), 2);
        assert_eq!(out.rows, vec![vec![Some("7".to_string()), None], vec![Some("8".to_string()), Some("héllo".to_string())]]);
        assert_eq!(out.tags, ["SELECT 2"]);
        assert_eq!(data_row(crate::pg::messages(&b).nth(2).unwrap().1).1, 1 + "héllo".len());
    }

    #[test]
    fn sql_api_proven_passwords_are_kept_by_key() {
        let p = Proven(Mutex::new(HashMap::new()));
        let ttl = Duration::from_secs(60);
        p.keep("shop", "r", [1; 32], [2; 32]);
        assert!(p.holds("shop", "r", &[1; 32], &[2; 32], ttl));
        assert!(!p.holds("shop", "r", &[9; 32], &[2; 32], ttl), "another StoredKey: the password was changed");
        assert!(!p.holds("shop", "r", &[1; 32], &[3; 32], ttl), "another password");
        assert!(!p.holds("shop", "other", &[1; 32], &[2; 32], ttl));
        assert!(!p.holds("shop", "r", &[1; 32], &[2; 32], Duration::ZERO));
    }

    /// Runs one query answered by `replies`, and what came of it.
    async fn answered(replies: Vec<Result<Vec<u8>, String>>, caps: &mut Caps<'_>) -> (Result<bool, Failure>, Outcome) {
        let n = replies.len();
        let left = Mutex::new(replies.into_iter().enumerate());
        let call = |_req: Vec<u8>| {
            let next = left.lock().unwrap().next();
            async move {
                match next.expect("asked for no more than there is") {
                    (i, Ok(bytes)) => Ok(Response::PgReply { session: 1, map_epoch: 1, more: i + 1 < n, status: b'I', bytes }),
                    (_, Err(e)) => Err(e),
                }
            }
        };
        let mut out = Outcome::default();
        let done = simple_query(&call, 1, 1, "SELECT 1", &mut out, caps, &mut 0).await;
        (done, out)
    }

    #[tokio::test]
    async fn sql_api_answers_are_counted_while_they_are_read_and_end_at_a_limit() {
        let memory = crate::pg::LargeMemory::new(64 << 20, Duration::ZERO);
        let share = std::sync::Arc::new(crate::pg::Share::new(4 << 20));
        let mut held = crate::pg::Held::new(&memory).sharing(&share).lasting();
        let rows = |n: usize, cell: Option<&str>| {
            let mut b = Vec::new();
            crate::pg::row_description(&mut b, &["v"]);
            for _ in 0..n {
                crate::pg::data_row(&mut b, &[cell]);
            }
            b
        };
        let kib = "x".repeat(1024);
        // 500 KiB of text: counted at three times that.
        let mut caps = Caps { max_rows: 10_000, max_bytes: 8 << 20, held: Some(&mut held), base: 0 };
        let (done, out) = answered(vec![Ok(rows(500, Some(&kib)))], &mut caps).await;
        assert!(matches!(done, Ok(true)) && out.rows.len() == 500);
        assert!(share.used() >= 1500 << 10, "{}", share.used());
        // More than its database may hold: an error, not the memory.
        let mut caps = Caps { max_rows: 10_000, max_bytes: 8 << 20, held: Some(&mut held), base: 0 };
        let (done, _) = answered(vec![Ok(rows(5000, Some(&kib)))], &mut caps).await;
        assert!(matches!(done, Err(Failure::Sql { ref sqlstate, .. }) if sqlstate == "53200"));
        assert!(share.used() <= 4 << 20);
        drop(held);
        assert_eq!((share.used(), memory.used()), (0, 0));
        // Rows without a byte of text take memory all the same.
        let mut caps = Caps { max_rows: usize::MAX, max_bytes: 1 << 20, held: None, base: 0 };
        let (done, out) = answered(vec![Ok(rows(400_000, None))], &mut caps).await;
        assert!(matches!(done, Ok(false)) && out.truncated && out.rows.len() < 200_000, "{}", out.rows.len());
        // A reply too long to take: what came before it, and that it is not all.
        let mut caps = Caps { max_rows: 1000, max_bytes: 1 << 20, held: None, base: 0 };
        let (done, out) = answered(vec![Ok(rows(3, Some("a"))), Err(TOO_LONG.to_string())], &mut caps).await;
        assert!(matches!(done, Ok(false)) && out.truncated && out.rows.len() == 3);
    }
}
