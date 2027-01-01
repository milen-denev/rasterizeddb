//! The enterprise gateway's paths on the configuration API
//! (`rasterizeddb_gateway::api`), all under the shard they act on:
//!
//! | method | path | does |
//! |---|---|---|
//! | GET | `/v1/shards/{id}/tenants[/{name}]` | the shard's tenants (`SHOW TENANTS`): owner, limits, features in force |
//! | POST | `/v1/shards/{id}/tenants` | `{"name", "owner", "password", "limits"?, "features"?}`: `CREATE TENANT` |
//! | PATCH | `/v1/shards/{id}/tenants/{name}` | `{"features"?: {"kv": false, "roles": null}, "limits"?: {…}}`: `ALTER TENANT`; what is named changes and the rest stays. `null` is the shard's default for a feature, and no such limit for a limit (`"limits": null`: none at all); live at the tenant's next statement |
//! | DELETE | `/v1/shards/{id}/tenants/{name}` | `DROP TENANT … WITH (FORCE)`: the database and its data, whoever is connected. Its sessions end, and its limits, statistics and cached logins here are forgotten, unless it is routed to another shard (the old copy a failover left) |
//! | PUT, DELETE | `/v1/shards/{id}/hosted/{database}/{role}` | `SHARD HOST` / `UNHOST ROLE`: whether the shard admits that login's pinned sessions (`*`: every role of the database) |
//! | GET | `/v1/shards/{id}/routes` | the routes to this shard: state, sessions, sessions in a transaction |
//! | PUT | `/v1/shards/{id}/routes/{database}/{role}` | `{"state": "open" \| "paused", "drain_secs"?: N}`: the route to this shard (from wherever it was). With `If-None-Match: *` only a database without a route gets one: 412 when it has any |
//! | DELETE | `/v1/shards/{id}/routes/{database}/{role}` | removes it; with the database's last route, its sessions here end at once |
//! | GET | `/v1/shards/{id}/tenants/{name}/stats` | one customer at a glance: its limits and features, its database's statistics (`SHOW DATABASE STATS`, size included), its route (state, sessions, sessions in a transaction, pooled shard sessions), its clients' latency, errors and traffic (`client_stats`), and its latest statements (the shard's `SHOW QUERIES`, this database's, newest first, at most 50) |
//! | POST | `/v1/shards/{id}/tenants/{name}/restore` | `{"name", "at"?: "2026-11-28T10:00:00Z" \| "lsn"?: N \| "snapshot"?: "snap-…"}`: `RESTORE TENANT` — a new tenant `name` on the same shard holding this one as it was then (now, when no point is named; a past point comes out of the shard's backup), with its owner, limits, features, roles and passwords. Not yet routed: host it and put its route as for a new tenant |
//! | POST | `/v1/shards/{id}/tenants/{name}/password` | `{"password", "role"?}`: a new password for the tenant's owner (or `role`, a role of that database); its sessions stay, its next login needs the new one |
//! | GET | `/v1/shards/{id}/tenants/{name}/roles` | the database's roles and what each may do ([`crate::roles`]): `{"database", "owner", "roles": [{"name", "login", "owner", "operator", "superuser", "create_role", "connection_limit", "valid_until", "grants": [{"table", "privileges"}], "member_of", "owns", "default_privileges"}], "tables", "views", "privileges", "public_grants"}` |
//! | PUT | `/v1/shards/{id}/tenants/{name}/roles/{role}` | `{"password"?, "login"?, "grants": [{"table": "t" \| "*", "privileges": ["SELECT", …]}], "connection_limit"?: N \| null, "valid_until"?: RFC 3339 \| null}`: a managed role of that database (never a superuser, `CREATEROLE`, the owner or the operator), made when missing (then `password` is needed), its table privileges set to exactly `grants` (`*`: every table and view now, and the owner's later ones), hosted on the shard and routed here. Repeat it on each gateway, without the password |
//! | DELETE | `/v1/shards/{id}/tenants/{name}/roles/{role}` | the role's route here removed, the role unhosted, its privileges revoked, what it owns given to the database's owner, and the role dropped; 200 too when another gateway's call already dropped it |
//! | POST | `/v1/shards/{id}/tenants/{name}/adopt` | `{"from": N}` (the record shard N has for it) or `{"owner", "limits"?, "features"?}`: `ADOPT TENANT` — records a database this shard already holds (a promoted standby, after a failover) as a tenant, making nothing; refused unless the shard holds it |
//! | GET | `/v1/shards/{id}/databases` | the databases the shard holds (`SHOW DATABASES`), tenant or not |
//! | POST | `/v1/shards/{id}/tenants/{name}/standby` | `{"on": N}`: a standby of this database on shard N, following this shard's archived log (`STANDBY FOLLOW`; when no snapshot holds the database yet, one is taken first); the tenant's record (owner, limits, features) is kept here, so a failover works with this shard gone. Needs the `ha` or `backup` feature |
//! | GET | `/v1/standbys` | every standby the gateway set up, with each standby shard's `SHOW STANDBY STATUS` row |
//! | POST | `/v1/shards/{id}/tenants/{name}/failover` | `{"to": N, "drain_secs"?: 30, "force"?: false}`: the whole failover to the standby on N, in order — the route here paused and drained and this shard's log shipped (`BACKUP WAL`) when it answers (sessions still open, or a shipment failing, put the route back and refuse unless `force`), the standby promoted, its record adopted there (this shard's, or the one kept at standby time), hosted and routed there, unhosted here. Each step is reported; it stops at the first that fails, saying which |
//! | GET | `/v1/clients` | `SHOW CLIENT STATS` as JSON (feature `client_stats`) |
//! | GET | `/v1/traffic?from=<unix>&to=<unix>[&database=x][&hourly=1]` | the traffic ledger (feature `traffic_ledger`, [`crate::traffic`]): per database, the bytes between its shards and this gateway over the UTC hours that start in [from, to) — `in_wire`/`in_plain` from the shards (the egress a provider bills), `out_wire`/`out_plain` to them, as sent and before compression — and its statements; with `hourly=1` each hour's rows too. The gateway's own calls are the database `(gateway)`. What is written: up to a flush interval (`--traffic-flush-secs`, 60) behind |
//! | GET | `/v1/traffic/{database}` | this UTC month's totals so far for one database |
//! | GET | `/v1/shards/{id}/compression` | the shard's link compression: its own `level` (or `null`), the gateway's `default` (`shard_compression`) and the `effective` one, `"off"` or a zstd level |
//! | PUT | `/v1/shards/{id}/compression` | `{"level": 1..19}` or `{"level": "off"}` (`0` is off too): the shard's own link compression, on every core's link at its next call, without a reconnect. On a dedicated shard, the customer's own setting |
//! | DELETE | `/v1/shards/{id}/compression` | back to the gateway's default |
//! | GET | `/v1/databases/limits` | the gateway's per-database defaults and every database's own fair-use limits |
//! | GET | `/v1/databases/{db}/limits` | what `db` is held to (sessions, statements in flight, wait) and its counts now |
//! | PUT | `/v1/databases/{db}/limits` | `{"max_sessions": N, "max_in_flight": N, "wait_ms": N}` (0 = unlimited, null or absent = the default) |
//! | DELETE | `/v1/databases/{db}/limits` | back to the defaults |
//!
//! **Editing a route touches that route only.** Its open sessions end once
//! idle (each finishes the transaction it is in), and while it is
//! `paused` its new logins wait (`route_pause_wait_secs`) instead of
//! failing; every other route's logins and sessions go on as they were.
//! `drain_secs` makes the PUT wait, up to that long, until none of the
//! route's sessions is left, and say so (`drained`): what a move waits for
//! before it copies the data. A tenant moves by pausing its route, moving
//! the data, then putting the route open on the new shard.
//!
//! The tenant paths need shards in strict tenant mode (the enterprise
//! server with `tenant_mode strict` and a `tenants_file`). They are the
//! mechanics only: which customer goes where, under which plan, and in what
//! order a customer is made or removed is the caller's (a provisioning
//! service). Routes from a `--user-routes` file are read-only here (409).

use std::sync::Arc;

use rasterizeddb_gateway::api::{ApiContext, ApiExtension, BoxFuture, Reply, sql_text};
use rasterizeddb_gateway::hooks::Pin;
use rasterizeddb_gateway::linger::{self, Old};
use serde_json::{Value, json};

use crate::Routes;

pub struct EnterpriseApi {
    pub routes: Arc<Routes>,
    /// The shards' operator database, where tenant and hosting statements
    /// run.
    pub operator_database: String,
    /// The role that runs provisioning statements on a shard (a superuser
    /// of its operator database).
    pub shard_role: String,
    #[cfg(feature = "client_stats")]
    pub stats: Option<Arc<crate::stats::ClientStats>>,
    /// The client statistics' history interval and retention, kept in the
    /// configuration store once it opens.
    #[cfg(feature = "client_stats_embedded")]
    pub history: Option<(std::time::Duration, std::time::Duration)>,
    /// The traffic ledger, written to the configuration store once it
    /// opens (and on shutdown).
    #[cfg(feature = "traffic_ledger")]
    pub traffic: Option<Arc<crate::traffic::Ledger>>,
    /// Per-shard link compression: the same holder as the gateway's
    /// (`Hooks::link_compression`), loaded from [`COMPRESSION_TABLE`].
    pub link_compression: Arc<rasterizeddb_gateway::state::LinkCompression>,
    /// Per-database fair use: the gateway's own holder
    /// (`Hooks::limits`), each database's values kept in [`LIMITS_TABLE`].
    pub limits: Arc<rasterizeddb_gateway::limits::Limits>,
}

/// Each database's own fair-use limits on this gateway; a NULL column takes
/// the gateway's default (`database_max_sessions`, …). Copied to the other
/// gateways with the routes (rasterizeddb_cloud route_sync).
const LIMITS_TABLE: &str =
    "CREATE TABLE IF NOT EXISTS database_limits (database TEXT PRIMARY KEY, max_sessions BIGINT, max_in_flight BIGINT, wait_ms BIGINT)";

/// The longest a statement may be told to wait for its turn: ten minutes.
const MAX_WAIT_MS: u64 = 600_000;

/// A `PUT /v1/databases/{db}/limits` body: each of `max_sessions`,
/// `max_in_flight` (0 = unlimited) and `wait_ms`, a whole number or null
/// (the gateway's default); fields not named are the default too.
fn limits_of_body(v: &Value) -> Result<rasterizeddb_gateway::limits::Override, String> {
    let Some(o) = v.as_object() else { return Err("the body is a JSON object".into()) };
    if let Some(k) = o.keys().find(|k| !matches!(k.as_str(), "max_sessions" | "max_in_flight" | "wait_ms")) {
        return Err(format!("{k:?} is not a limit (max_sessions, max_in_flight, wait_ms)"));
    }
    let n = |k: &str, max: u64| -> Result<Option<u64>, String> {
        match o.get(k) {
            None | Some(Value::Null) => Ok(None),
            Some(v) => match v.as_u64() {
                Some(n) if n <= max => Ok(Some(n)),
                _ => Err(format!("{k} is a whole number from 0 to {max}, or null")),
            },
        }
    };
    Ok(rasterizeddb_gateway::limits::Override {
        max_sessions: n("max_sessions", 1_000_000)?.map(|v| v as usize),
        max_in_flight: n("max_in_flight", 1_000_000)?.map(|v| v as usize),
        wait_ms: n("wait_ms", MAX_WAIT_MS)?,
    })
}

fn sql_opt(v: Option<u64>) -> String {
    v.map_or_else(|| "NULL".to_string(), |v| v.to_string())
}

fn limits_json(database: &str, r: &rasterizeddb_gateway::limits::Report) -> Value {
    json!({
        "database": database,
        "max_sessions": r.max_sessions, "max_in_flight": r.max_in_flight, "wait_ms": r.wait_ms,
        "own": r.own.map(|o| json!({ "max_sessions": o.max_sessions, "max_in_flight": o.max_in_flight, "wait_ms": o.wait_ms })),
        "sessions": r.sessions, "in_flight": r.in_flight, "waited": r.waited,
        "refused_statements": r.refused_statements, "refused_logins": r.refused_logins,
    })
}

/// Each shard's own link compression (0: off; 1 to 19: zstd); a shard
/// without a row has the gateway's `shard_compression`.
const COMPRESSION_TABLE: &str = "CREATE TABLE IF NOT EXISTS shard_compression (shard BIGINT PRIMARY KEY, level INT)";

/// The level a `PUT /v1/shards/{id}/compression` body asks for: `{"level":
/// N}` with N from 0 (off) to 19, or `{"level": "off"}`.
fn compression_level(body: &Value) -> Result<i32, String> {
    const SHAPE: &str = "the body is {\"level\": 1..19} or {\"level\": \"off\"}";
    let level = match body.get("level") {
        Some(Value::Number(n)) => n.as_i64().ok_or(SHAPE)?,
        Some(Value::String(t)) if t.eq_ignore_ascii_case("off") => 0,
        Some(Value::String(t)) => t.trim().parse::<i64>().map_err(|_| SHAPE)?,
        _ => return Err(SHAPE.to_string()),
    };
    if !(0..=19).contains(&level) {
        return Err(format!("level {level}: 1 to 19 (zstd), or off"));
    }
    Ok(level as i32)
}

/// A level as the API shows it: `"off"` or the zstd level.
fn level_json(l: Option<i32>) -> Value {
    match l {
        None | Some(0) => Value::from("off"),
        Some(l) => Value::from(l),
    }
}

fn compression_json(lc: &rasterizeddb_gateway::state::LinkCompression, shard: u32, default: Option<i32>) -> Value {
    let own = lc.level(shard);
    json!({
        "shard": shard,
        "level": own.map(|l| level_json(Some(l))),
        "default": level_json(default),
        "effective": level_json(lc.effective(shard, default)),
        "source": if own.is_some() { "shard" } else { "default" },
    })
}

/// Every shard's own level, from the store.
async fn stored_compression(store: &rasterizeddb_client::Client) -> Result<std::collections::HashMap<u32, i32>, String> {
    let rows = store.run("SELECT shard, level FROM shard_compression").await.map_err(|e| e.to_string())?;
    let mut out = std::collections::HashMap::new();
    for r in rows.iter() {
        let shard = r.get::<i64>(0).map_err(|e| e.to_string())?;
        let level = r.get::<i64>(1).map_err(|e| e.to_string())?;
        if let (Ok(s), Ok(l)) = (u32::try_from(shard), i32::try_from(level)) {
            out.insert(s, l);
        }
    }
    Ok(out)
}

/// A database name the ledger may hold: a customer's, or one of its own
/// rows (`(gateway)`, `(overflow)`).
#[cfg(feature = "traffic_ledger")]
fn ledger_name(s: &str) -> Option<String> {
    let s = s.replace("%28", "(").replace("%29", ")");
    (plain_name(&s) || s == rasterizeddb_gateway::hooks::GATEWAY_TRAFFIC || s == crate::traffic::OVERFLOW).then_some(s)
}

#[cfg(feature = "traffic_ledger")]
fn counts_json(c: &crate::traffic::Counts) -> serde_json::Map<String, Value> {
    let Value::Object(m) = json!({
        "in_wire": c.in_wire, "in_plain": c.in_plain, "out_wire": c.out_wire, "out_plain": c.out_plain, "statements": c.statements,
    }) else {
        unreachable!("an object")
    };
    m
}

/// `GET /v1/traffic`.
#[cfg(feature = "traffic_ledger")]
async fn traffic_range(ctx: &ApiContext, query: &str) -> Reply {
    use rasterizeddb_gateway::api::query_param;
    let time = |name: &str| query_param(query, name).and_then(|v| v.parse::<i64>().ok());
    let (Some(from), Some(to)) = (time("from"), time("to")) else {
        return (400, json!({ "error": "from and to are unix seconds: /v1/traffic?from=<unix>&to=<unix>[&database=x][&hourly=1]" }));
    };
    if to < from {
        return (400, json!({ "error": "to is before from" }));
    }
    let database = match query_param(query, "database") {
        None | Some("") => None,
        Some(d) => match ledger_name(d) {
            Some(d) => Some(d),
            None => return (400, json!({ "error": format!("{d:?} is not a database name") })),
        },
    };
    let rows = match crate::traffic::read(&ctx.store, from, to, database.as_deref()).await {
        Ok(r) => r,
        Err(e) => return (500, json!({ "error": e })),
    };
    let databases: Vec<Value> = crate::traffic::totals(&rows)
        .iter()
        .map(|(db, c)| {
            let mut m = counts_json(c);
            m.insert("database".into(), Value::from(db.as_str()));
            Value::Object(m)
        })
        .collect();
    let mut out = json!({ "from": from, "to": to, "databases": databases });
    if query_param(query, "hourly").is_some_and(|v| v == "1" || v == "true") {
        let hours: Vec<Value> = rows
            .iter()
            .map(|(h, db, c)| {
                let mut m = counts_json(c);
                m.insert("hour".into(), Value::from(*h));
                m.insert("database".into(), Value::from(db.as_str()));
                Value::Object(m)
            })
            .collect();
        out["hours"] = Value::from(hours);
    }
    (200, out)
}

/// `GET /v1/traffic/{database}`: this UTC month so far.
#[cfg(feature = "traffic_ledger")]
async fn traffic_month(ctx: &ApiContext, database: &str) -> Reply {
    let Some(db) = ledger_name(database) else {
        return (400, json!({ "error": format!("{database:?} is not a database name") }));
    };
    let (from, to) = crate::traffic::month_of(now_secs());
    match crate::traffic::read(&ctx.store, from, to, Some(&db)).await {
        Ok(rows) => {
            let total = crate::traffic::totals(&rows).remove(&db).unwrap_or_default();
            let mut m = counts_json(&total);
            m.insert("database".into(), Value::from(db.as_str()));
            m.insert("from".into(), Value::from(from));
            m.insert("to".into(), Value::from(now_secs()));
            m.insert("hours".into(), Value::from(rows.len()));
            (200, Value::Object(m))
        }
        Err(e) => (500, json!({ "error": e })),
    }
}

const ROUTES_TABLE: &str =
    "CREATE TABLE IF NOT EXISTS user_routes (route TEXT PRIMARY KEY, database TEXT NOT NULL, role TEXT NOT NULL, target TEXT NOT NULL)";

pub(crate) fn route_key(database: &str, role: &str) -> String {
    format!("{database}\u{1f}{role}")
}

pub(crate) fn pin_json(p: &Pin) -> Value {
    match p {
        Pin::Shard(s) => json!({ "shard": s, "state": "open" }),
        Pin::Paused(s) => json!({ "shard": s, "state": "paused" }),
        Pin::Refuse(_) => json!({ "state": "refused" }),
        Pin::None => Value::Null,
    }
}

#[cfg(feature = "client_stats")]
fn client_json(k: &crate::stats::Key, a: &crate::stats::Agg) -> Value {
    json!({
        "database": k.database, "role": k.role, "client": k.client, "application": k.application,
        "sessions_open": a.open, "sessions": a.sessions, "statements": a.statements, "errors": a.errors,
        "p50_us": a.quantile_us(0.5), "p95_us": a.quantile_us(0.95), "p99_us": a.quantile_us(0.99), "max_us": a.latency_max_us,
        "client_bytes_in": a.client_in, "client_bytes_out": a.client_out, "shard_calls": a.shard_calls,
        "shard_bytes_out": a.shard_out_plain, "shard_bytes_out_wire": a.shard_out_wire,
        "shard_bytes_in": a.shard_in_plain, "shard_bytes_in_wire": a.shard_in_wire, "last_seen": a.last_seen,
    })
}

/// A route's stored target: `N`, `paused:N` or `refuse`.
fn target_of(p: &Pin) -> String {
    match p {
        Pin::Shard(s) => s.to_string(),
        Pin::Paused(s) => format!("paused:{s}"),
        _ => "refuse".to_string(),
    }
}

fn pin_of_target(target: &str, database: &str, role: &str) -> Pin {
    if let Ok(s) = target.parse::<u32>() {
        return Pin::Shard(s);
    }
    if let Some(s) = target.strip_prefix("paused:").and_then(|s| s.parse::<u32>().ok()) {
        return Pin::Paused(s);
    }
    Pin::Refuse(format!("role \"{role}\" may not log in to \"{database}\" through this gateway"))
}

pub(crate) fn shard_of_pin(p: &Pin) -> Option<u32> {
    match p {
        Pin::Shard(s) | Pin::Paused(s) => Some(*s),
        _ => None,
    }
}

/// Whether a statement that began at `started_at` ran in the tenant made at
/// `created_at`, both UTC as the shard prints them. A shard that does not
/// say when it was made (an older build, or a tenant made under one) leaves
/// every statement in.
fn is_of_tenant(started_at: Option<&str>, created_at: Option<&str>) -> bool {
    let plain = |t: &str| t.replace('T', " ").trim_end_matches('Z').to_string();
    match (started_at, created_at) {
        (_, None) => true,
        (None, Some(_)) => false,
        (Some(s), Some(c)) => plain(s) >= plain(c),
    }
}

/// Whether a dropped copy of `database` on `shard` was the one its clients
/// use: not when a route of it goes to another shard, where a failover or a
/// move took it.
fn was_in_use(entries: &[((String, String), Pin)], database: &str, shard: u32) -> bool {
    !entries.iter().any(|((d, _), p)| d == database && shard_of_pin(p).is_some_and(|s| s != shard))
}

/// A name a customer's database or role may have: letters, digits and `_`,
/// starting with a letter, at most 63 bytes. Anything else would need
/// quoting rules on every protocol; refusing it is simpler and safe.
/// A route the gateway would not act on: `user_routing` is off, so every
/// login goes to the home shard whatever is stored.
fn routing_off(ctx: &ApiContext) -> Option<Reply> {
    (ctx.shared.cfg.user_routing == rasterizeddb_gateway::config::UserRoutingMode::Off).then(|| {
        (
            409,
            json!({ "error": "user_routing is off in this gateway's configuration, so a route would not be acted on: set user_routing = prefer or require (PUT /v1/settings/user_routing) and restart the gateway" }),
        )
    })
}

pub(crate) fn plain_name(s: &str) -> bool {
    !s.is_empty() && s.len() <= 63 && s.as_bytes()[0].is_ascii_alphabetic() && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

/// `{"connections": 50, "storage": "20GB", "statement_timeout": "60s"}` as
/// `(connections = 50, storage = '20GB', …)`.
fn limits_clause(v: &Value) -> Result<String, String> {
    limits_with(v, None)
}

/// [`limits_clause`] for a change of a tenant's limits: one not named stays
/// as it is, so `null` is said (`= default`, no such limit). `null` for all of
/// them takes each away.
fn limits_change(v: &Value) -> Result<String, String> {
    match v {
        Value::Null => limits_with(&json!({ "connections": null, "storage": null, "statement_timeout": null }), Some("default")),
        v => limits_with(v, Some("default")),
    }
}

/// `none`: what `null` is written as; left out without.
fn limits_with(v: &Value, none: Option<&str>) -> Result<String, String> {
    let Value::Object(m) = v else { return Err("limits is an object".to_string()) };
    let mut parts = Vec::new();
    for (k, v) in m {
        if !matches!(k.as_str(), "connections" | "storage" | "statement_timeout") {
            return Err(format!("unknown limit {k:?} (connections, storage, statement_timeout)"));
        }
        let text = match v {
            // As `null` reads in an answer: no such limit. In a new tenant's
            // that is what leaving it out sets.
            Value::Null => {
                parts.extend(none.map(|none| format!("{k} = {none}")));
                continue;
            }
            Value::Number(n) => n.to_string(),
            Value::String(s) if !s.is_empty() && s.bytes().all(|b| b.is_ascii_alphanumeric()) => s.clone(),
            _ => return Err(format!("limit {k}: a number, or text such as '20GB' or '60s'")),
        };
        parts.push(format!("{k} = '{text}'"));
    }
    Ok(format!("({})", parts.join(", ")))
}

/// The standbys set up here, and what failover needs when the primary is
/// gone: the tenant record as it stood.
const STANDBYS_TABLE: &str =
    "CREATE TABLE IF NOT EXISTS standbys (database TEXT PRIMARY KEY, primary_shard BIGINT NOT NULL, standby_shard BIGINT NOT NULL, record TEXT NOT NULL, at BIGINT NOT NULL)";

fn now_secs() -> i64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_secs() as i64).unwrap_or(0)
}

/// Every feature a shard's gate knows (rasterizeddb_enterprise::gate::
/// FEATURES; this crate does not depend on it, so the list is kept here
/// and the shard refuses a name it does not know). Adopting a tenant pins
/// each, so the new shard's defaults change none of them.
const FEATURE_NAMES: &[&str] = &["branching", "kv", "ledger", "vault", "broker", "import", "listen_notify", "roles", "backup", "ha"];

/// The features in force for a tenant's `record`, every one its shard knows
/// pinned, so another shard's defaults change none of them. A shard from
/// before `features_off` names only what is on, of [`FEATURE_NAMES`]: the
/// features it does not know are left to the new shard.
fn pinned_features(record: &Value) -> serde_json::Map<String, Value> {
    let names = |key: &str| -> Option<Vec<&str>> { Some(record.get(key)?.as_array()?.iter().filter_map(Value::as_str).collect()) };
    let on = names("features").unwrap_or_default();
    let off = names("features_off").unwrap_or_else(|| FEATURE_NAMES.iter().copied().filter(|f| !on.contains(f)).collect());
    on.iter().map(|f| (f.to_string(), Value::Bool(true))).chain(off.iter().map(|f| (f.to_string(), Value::Bool(false)))).collect()
}

/// What a shard runs once `features` are set there: JavaScript switched on for
/// a database needs the server's own switch too. After them and never before:
/// a shard that refuses the feature would run it for every database.
fn after_features(features: Option<&Value>) -> Option<String> {
    (features?.get("javascript") == Some(&Value::Bool(true))).then(|| "SET CONFIG js.enabled = on".to_string())
}

/// `{"kv": false, "branching": true, "roles": null}` as `(kv = off, …)`.
fn features_clause(v: &Value) -> Result<String, String> {
    let Value::Object(m) = v else { return Err("features is an object".to_string()) };
    let mut parts = Vec::new();
    for (k, v) in m {
        if !plain_name(k) {
            return Err(format!("{k:?} is not a feature name"));
        }
        let value = match v {
            Value::Bool(true) => "on",
            Value::Bool(false) => "off",
            Value::Null => "default",
            _ => return Err(format!("feature {k}: true, false or null (the shard's default)")),
        };
        parts.push(format!("{k} = {value}"));
    }
    Ok(format!("({})", parts.join(", ")))
}

/// A tenant's privacy mode from a request body (docs/customer-keys.md):
/// `"mode": "managed" | "customer"`, with `"key"` (the key provider URI) and
/// `"approver"` (`ed25519:<base64>`) for `customer`. The `MODE …` clause, or
/// `None` when the body names no mode.
fn mode_clause(body: &Value) -> Result<Option<String>, String> {
    let Some(mode) = body.get("mode") else { return Ok(None) };
    let text = |k: &str| body.get(k).and_then(Value::as_str);
    match mode.as_str() {
        Some("managed") => Ok(Some("MODE managed".to_string())),
        Some("customer") => {
            let key = text("key").ok_or("\"mode\": \"customer\" needs \"key\": the customer's key provider URI")?;
            let mut clause = format!("MODE customer KEY {}", sql_text(key));
            if let Some(approver) = text("approver") {
                clause.push_str(&format!(" APPROVER {}", sql_text(approver)));
            }
            Ok(Some(clause))
        }
        _ => Err("\"mode\" is \"managed\" or \"customer\"".to_string()),
    }
}

/// ` APPROVAL '…'` from a body's `"approval"` (the customer's token), or
/// nothing.
fn approval_clause(body: &Value) -> String {
    body.get("approval").and_then(Value::as_str).map(|a| format!(" APPROVAL {}", sql_text(a))).unwrap_or_default()
}

/// `SHOW TENANTS` rows as objects, with their shard.
fn tenants_json(shard: u32, rows: &rasterizeddb_gateway::api::Rows) -> Vec<Value> {
    rows.1
        .iter()
        .map(|r| {
            let mut o = serde_json::Map::new();
            for (name, cell) in rows.0.iter().zip(r) {
                let v = match (name.as_str(), cell) {
                    (_, None) => Value::Null,
                    ("connections" | "max_bytes" | "statement_timeout_ms", Some(c)) => c.parse::<u64>().map(Value::from).unwrap_or(Value::Null),
                    ("features" | "features_off", Some(c)) => Value::from(c.split(',').filter(|f| !f.is_empty()).collect::<Vec<_>>()),
                    (_, Some(c)) => Value::from(c.as_str()),
                };
                o.insert(if name == "tenant" { "database".to_string() } else { name.clone() }, v);
            }
            o.insert("shard".to_string(), Value::from(shard));
            Value::Object(o)
        })
        .collect()
}

/// `SHOW FEATURES` rows as objects.
fn features_json(rows: &rasterizeddb_gateway::api::Rows) -> Vec<Value> {
    let value = |name: &str, cell: &Option<String>| match (name, cell.as_deref()) {
        ("preview" | "on_by_default", Some(c)) => Value::Bool(matches!(c, "t" | "true")),
        (_, c) => c.map_or(Value::Null, Value::from),
    };
    rows.1.iter().map(|r| Value::Object(rows.0.iter().zip(r).map(|(name, cell)| (name.clone(), value(name, cell))).collect())).collect()
}

impl EnterpriseApi {
    pub(crate) async fn tenant_statements(&self, ctx: &ApiContext, shard: u32, statements: &[String]) -> Result<rasterizeddb_gateway::api::Rows, String> {
        rasterizeddb_gateway::api::shard_query(&ctx.shared, shard, &self.operator_database, &self.shard_role, statements).await
    }

    pub(crate) async fn show_tenant(&self, ctx: &ApiContext, shard: u32, database: &str) -> Result<Option<Value>, String> {
        let rows = self.tenant_statements(ctx, shard, &["SHOW TENANTS".to_string()]).await?;
        Ok(tenants_json(shard, &rows).into_iter().find(|t| t.get("database").and_then(Value::as_str) == Some(database)))
    }

    /// The shard `id` names, when the map has it.
    fn shard_of(ctx: &ApiContext, id: &str) -> Result<u32, Reply> {
        let shard: u32 = id.parse().map_err(|_| (400, json!({ "error": format!("{id:?} is not a shard id") })))?;
        if ctx.shared.map.get().shard(shard).is_none() {
            return Err((404, json!({ "error": format!("shard {shard} is not in the map") })));
        }
        Ok(shard)
    }

    async fn create_tenant(&self, ctx: &ApiContext, shard: u32, body: &Value) -> Reply {
        let text = |k: &str| body.get(k).and_then(Value::as_str).map(str::to_string);
        let (Some(name), Some(owner), Some(password)) = (text("name"), text("owner"), text("password")) else {
            return (400, json!({ "error": "the body is {\"name\", \"owner\", \"password\", \"limits\"?, \"features\"?}" }));
        };
        if !plain_name(&name) || !plain_name(&owner) {
            return (400, json!({ "error": "a tenant or owner name is letters, digits and _, starting with a letter, at most 63 bytes" }));
        }
        if password.len() < 12 {
            return (400, json!({ "error": "the password must be at least 12 characters" }));
        }
        if name == self.operator_database {
            return (400, json!({ "error": "that is the shards' operator database" }));
        }
        let mut create = format!("CREATE TENANT {name} OWNER {owner} PASSWORD {}", sql_text(&password));
        for (key, clause) in [("limits", limits_clause as fn(&Value) -> Result<String, String>), ("features", features_clause)] {
            if let Some(v) = body.get(key) {
                match clause(v) {
                    Ok(c) => create.push_str(&format!(" {} {c}", key.to_ascii_uppercase())),
                    Err(e) => return (400, json!({ "error": e })),
                }
            }
        }
        match mode_clause(body) {
            Ok(Some(c)) => create.push_str(&format!(" {c}")),
            Ok(None) => {}
            Err(e) => return (400, json!({ "error": e })),
        }
        if let Err(e) = self.tenant_statements(ctx, shard, &std::iter::once(create).chain(after_features(body.get("features"))).collect::<Vec<_>>()).await {
            return (409, json!({ "error": e }));
        }
        // Keys kept for an earlier database of the name are not this one's.
        ctx.shared.auth.forget_database(&name);
        match self.show_tenant(ctx, shard, &name).await {
            Ok(Some(t)) => (201, t),
            _ => (201, json!({ "database": name, "owner": owner, "shard": shard })),
        }
    }

    async fn restore_tenant(&self, ctx: &ApiContext, shard: u32, src: &str, body: &Value) -> Reply {
        let usage = "the body is {\"name\", \"at\"?: \"2026-11-28T10:00:00Z\" | \"lsn\"?: N | \"snapshot\"?: \"snap-…\"}";
        let Some(name) = body.get("name").and_then(Value::as_str) else {
            return (400, json!({ "error": usage }));
        };
        if !plain_name(src) || !plain_name(name) {
            return (400, json!({ "error": "a tenant name is letters, digits and _, starting with a letter, at most 63 bytes" }));
        }
        if name == self.operator_database {
            return (400, json!({ "error": "that is the shards' operator database" }));
        }
        // A point is plain text the shard parses again: digits, letters and
        // the punctuation a timestamp or snapshot id has, nothing to quote.
        let plain_point = |v: &str| !v.is_empty() && v.len() <= 64 && v.bytes().all(|b| b.is_ascii_alphanumeric() || b"-:._+".contains(&b));
        let point = match (body.get("at"), body.get("lsn"), body.get("snapshot")) {
            (None, None, None) => String::new(),
            (Some(Value::String(t)), None, None) if plain_point(t) => format!(" AT '{t}'"),
            (None, Some(n), None) if n.as_u64().is_some() => format!(" AT LSN {}", n.as_u64().unwrap()),
            (None, None, Some(Value::String(s))) if plain_point(s) => format!(" AT SNAPSHOT '{s}'"),
            _ => return (400, json!({ "error": format!("{usage}: one point at most, a timestamp, a whole LSN or a snapshot id") })),
        };
        // Asked first: what follows a failed restore below drops `name`, which
        // must never be a tenant that was there before.
        match self.show_tenant(ctx, shard, name).await {
            Ok(None) => {}
            Ok(Some(_)) => return (409, json!({ "error": format!("tenant \"{name}\" already exists") })),
            Err(e) => return (502, json!({ "error": e })),
        }
        let restore = format!("RESTORE TENANT {src} AS {name}{point}");
        if let Err(e) = self.tenant_statements(ctx, shard, &[restore]).await {
            // The directory took the record before the branch ran: take it
            // out again (and whatever part of the database was made), so the
            // name can be used. A record that was never made answers "does
            // not exist", which is what is wanted.
            if !e.contains("already exists") {
                let _ = self.tenant_statements(ctx, shard, &[format!("DROP TENANT IF EXISTS {name}")]).await;
            }
            let status = if e.contains("does not exist") && !e.contains(name) { 404 } else { 409 };
            return (status, json!({ "error": e }));
        }
        ctx.shared.auth.forget_database(name);
        match self.show_tenant(ctx, shard, name).await {
            Ok(Some(t)) => (201, t),
            _ => (201, json!({ "database": name, "shard": shard, "restored_from": src })),
        }
    }

    /// The databases shard `shard` holds, by name.
    async fn databases_on(&self, ctx: &ApiContext, shard: u32) -> Result<Vec<String>, String> {
        let rows = self.tenant_statements(ctx, shard, &["SHOW DATABASES".to_string()]).await?;
        Ok(rows.1.iter().filter_map(|r| r.first().cloned().flatten()).collect())
    }

    async fn adopt_tenant(&self, ctx: &ApiContext, shard: u32, name: &str, body: &Value) -> Reply {
        let usage = "the body is {\"from\": N} or {\"owner\", \"limits\"?, \"features\"?}";
        if !plain_name(name) || name == self.operator_database {
            return (400, json!({ "error": "a tenant name is letters, digits and _, starting with a letter, at most 63 bytes" }));
        }
        // The record: shard `from`'s, as it stands, or the one given.
        let (owner, limits, features) = match body.get("from").and_then(Value::as_u64) {
            Some(from) => {
                let Ok(from) = u32::try_from(from) else { return (400, json!({ "error": usage })) };
                match self.show_tenant(ctx, from, name).await {
                    Ok(Some(t)) => {
                        let owner = t.get("owner").and_then(Value::as_str).unwrap_or("").to_string();
                        let n = |k: &str| t.get(k).and_then(Value::as_u64);
                        let mut l = serde_json::Map::new();
                        if let Some(c) = n("connections") {
                            l.insert("connections".into(), c.into());
                        }
                        if let Some(b) = n("max_bytes") {
                            l.insert("storage".into(), format!("{b}B").into());
                        }
                        if let Some(ms) = n("statement_timeout_ms") {
                            l.insert("statement_timeout".into(), format!("{ms}ms").into());
                        }
                        // The features in force there, every one pinned, so
                        // this shard's defaults change nothing of them.
                        let f = pinned_features(&t);
                        (owner, Value::Object(l), Value::Object(f))
                    }
                    Ok(None) => return (404, json!({ "error": format!("shard {from} has no tenant {name} to copy the record from") })),
                    Err(e) => return (502, json!({ "error": format!("shard {from} did not answer ({e}): give the record instead, {{\"owner\", \"limits\", \"features\"}}") })),
                }
            }
            None => match body.get("owner").and_then(Value::as_str) {
                Some(o) => (o.to_string(), body.get("limits").cloned().unwrap_or(json!({})), body.get("features").cloned().unwrap_or(json!({}))),
                None => return (400, json!({ "error": usage })),
            },
        };
        if !plain_name(&owner) {
            return (400, json!({ "error": "the record names no usable owner" }));
        }
        match self.databases_on(ctx, shard).await {
            Ok(dbs) if dbs.iter().any(|d| d == name) => {}
            Ok(_) => return (404, json!({ "error": format!("shard {shard} does not hold a database {name}: nothing to adopt") })),
            Err(e) => return (502, json!({ "error": e })),
        }
        let mut adopt = format!("ADOPT TENANT {name} OWNER {owner}");
        for (key, v, clause) in [("LIMITS", &limits, limits_clause as fn(&Value) -> Result<String, String>), ("FEATURES", &features, features_clause)] {
            if v.as_object().is_some_and(|m| !m.is_empty()) {
                match clause(v) {
                    Ok(c) => adopt.push_str(&format!(" {key} {c}")),
                    Err(e) => return (400, json!({ "error": e })),
                }
            }
        }
        if let Err(e) = self.tenant_statements(ctx, shard, &std::iter::once(adopt).chain(after_features(Some(&features))).collect::<Vec<_>>()).await {
            return (409, json!({ "error": e }));
        }
        ctx.shared.auth.forget_database(name);
        match self.show_tenant(ctx, shard, name).await {
            Ok(Some(t)) => (201, t),
            _ => (201, json!({ "database": name, "shard": shard, "adopted": true })),
        }
    }

    /// This shard's backup prefix (`SHOW BACKUP STATUS`'s `prefix`).
    async fn backup_prefix(&self, ctx: &ApiContext, shard: u32) -> Result<String, String> {
        let rows = self.tenant_statements(ctx, shard, &["SHOW BACKUP STATUS".to_string()]).await?;
        let (metric, value) = (rows.0.iter().position(|c| c == "metric"), rows.0.iter().position(|c| c == "value"));
        let (Some(m), Some(v)) = (metric, value) else { return Err("SHOW BACKUP STATUS has no metric/value columns".to_string()) };
        let get = |k: &str| rows.1.iter().find(|r| r.get(m).cloned().flatten().as_deref() == Some(k)).and_then(|r| r.get(v).cloned().flatten());
        if get("configured").as_deref() != Some("true") {
            return Err(format!("shard {shard} has no backup store: a standby follows its archived log, so it needs one"));
        }
        get("prefix").filter(|p| !p.is_empty()).ok_or_else(|| format!("shard {shard} reports no backup prefix"))
    }

    async fn start_standby(&self, ctx: &ApiContext, shard: u32, name: &str, body: &Value) -> Reply {
        let Some(on) = body.get("on").and_then(Value::as_u64).and_then(|n| u32::try_from(n).ok()) else {
            return (400, json!({ "error": "the body is {\"on\": N}: the shard to keep the standby on" }));
        };
        if on == shard {
            return (400, json!({ "error": "a standby on the primary's own shard protects nothing: pick another" }));
        }
        if ctx.shared.map.get().shard(on).is_none() {
            return (404, json!({ "error": format!("shard {on} is not in the map") }));
        }
        let tenant = match self.show_tenant(ctx, shard, name).await {
            Ok(Some(t)) => t,
            Ok(None) => return (404, json!({ "error": format!("shard {shard} has no tenant {name}") })),
            Err(e) => return (502, json!({ "error": e })),
        };
        let has = |f: &str| tenant.get("features").and_then(Value::as_array).is_some_and(|a| a.iter().any(|x| x == f));
        if !has("ha") && !has("backup") {
            return (409, json!({ "error": format!("{name} has neither the ha nor the backup add-on: its log is not archived, so nothing can follow it") }));
        }
        let prefix = match self.backup_prefix(ctx, shard).await {
            Ok(p) => p,
            Err(e) => return (409, json!({ "error": e })),
        };
        let follow = format!("STANDBY FOLLOW DATABASE {name} FROM S3 PREFIX {}", sql_text(&prefix));
        if let Err(e) = self.tenant_statements(ctx, on, std::slice::from_ref(&follow)).await {
            // A database just given its add-on is in no snapshot yet: one is
            // taken on the primary now, and the follow tried once more.
            if !e.contains("no snapshot") {
                return (409, json!({ "error": format!("shard {on}: {e}") }));
            }
            if let Err(e) = self.tenant_statements(ctx, shard, &["BACKUP DATABASE".to_string()]).await {
                return (409, json!({ "error": format!("no snapshot holds {name} yet, and shard {shard} could not take one: {e}") }));
            }
            if let Err(e) = self.tenant_statements(ctx, on, &[follow]).await {
                return (409, json!({ "error": format!("shard {on}: {e}") }));
            }
        }
        // The record now, kept here: the primary may be the one that fails.
        let sql = format!(
            "INSERT INTO standbys (database, primary_shard, standby_shard, record, at) VALUES ({}, {shard}, {on}, {}, {}) \
             ON CONFLICT (database) DO UPDATE SET primary_shard = EXCLUDED.primary_shard, standby_shard = EXCLUDED.standby_shard, record = EXCLUDED.record, at = EXCLUDED.at",
            sql_text(name),
            sql_text(&tenant.to_string()),
            now_secs()
        );
        if let Err(e) = ctx.store.run(&sql).await {
            return (500, json!({ "error": format!("the standby follows, but its record was not kept here: {e}") }));
        }
        (201, json!({ "database": name, "primary": shard, "standby": on, "prefix": prefix, "state": "seeding" }))
    }

    async fn kept_record(&self, ctx: &ApiContext, name: &str) -> Option<(u32, u32, Value)> {
        let rows = ctx.store.run(&format!("SELECT primary_shard, standby_shard, record FROM standbys WHERE database = {}", sql_text(name))).await.ok()?;
        let r = rows.iter().next()?;
        let record: Value = serde_json::from_str(&r.get::<String>(2).ok()?).ok()?;
        Some((r.get::<i64>(0).ok()? as u32, r.get::<i64>(1).ok()? as u32, record))
    }

    async fn list_standbys(&self, ctx: &ApiContext) -> Reply {
        let rows = match ctx.store.run("SELECT database, primary_shard, standby_shard, at FROM standbys").await {
            Ok(r) => r,
            Err(e) => return (500, json!({ "error": e.to_string() })),
        };
        let mut out = Vec::new();
        for r in rows.iter() {
            let (db, primary, standby, at) = (r.get::<String>(0).unwrap_or_default(), r.get::<i64>(1).unwrap_or(-1), r.get::<i64>(2).unwrap_or(-1), r.get::<i64>(3).unwrap_or(0));
            let status = match self.tenant_statements(ctx, standby as u32, &["SHOW STANDBY STATUS".to_string()]).await {
                Ok(rows) => rows
                    .1
                    .iter()
                    .find(|row| row.first().cloned().flatten().as_deref() == Some(db.as_str()))
                    .map(|row| {
                        let o: serde_json::Map<String, Value> = rows.0.iter().cloned().zip(row.iter().map(|c| c.clone().map_or(Value::Null, Value::from))).collect();
                        Value::Object(o)
                    })
                    .unwrap_or(json!({ "state": "absent" })),
                Err(e) => json!({ "error": e }),
            };
            out.push(json!({ "database": db, "primary": primary, "standby": standby, "since": at, "status": status }));
        }
        (200, json!({ "standbys": out }))
    }

    async fn failover(&self, ctx: &ApiContext, from: u32, name: &str, body: &Value) -> Reply {
        let Some(to) = body.get("to").and_then(Value::as_u64).and_then(|n| u32::try_from(n).ok()) else {
            return (400, json!({ "error": "the body is {\"to\": N, \"drain_secs\"?: 30, \"force\"?: false}" }));
        };
        let drain = body.get("drain_secs").and_then(Value::as_u64).unwrap_or(30).min(600);
        if !plain_name(name) || to == from {
            return (400, json!({ "error": "a failover names a tenant and another shard" }));
        }
        let mut steps: Vec<Value> = Vec::new();
        let step = |steps: &mut Vec<Value>, what: &str, ok: bool, detail: String| steps.push(json!({ "step": what, "ok": ok, "detail": detail }));
        let force = body.get("force").and_then(Value::as_bool).unwrap_or(false);
        // 1. The old route paused and drained, when the shard answers. A dead
        //    primary has no sessions to drain: its route is moved below.
        let primary_up = self.show_tenant(ctx, from, name).await;
        if let Ok(None) = primary_up {
            return (404, json!({ "error": format!("shard {from} answers but has no tenant {name}: name the shard it is on") }));
        }
        let live_record = match &primary_up {
            Ok(Some(t)) => Some(t.clone()),
            _ => None,
        };
        if primary_up.is_ok() {
            match self.put_route(ctx, name, "*", Pin::Paused(from)).await {
                Ok(()) => {
                    let state = self.route_state(ctx, name, "*", Some(std::time::Duration::from_secs(drain))).await;
                    let drained = state.get("drained").and_then(Value::as_bool).unwrap_or(false);
                    if !drained && !force {
                        // A session left open could commit after the log is
                        // shipped below: that commit would be lost.
                        let _ = self.put_route(ctx, name, "*", Pin::Shard(from)).await;
                        step(&mut steps, "pause and drain the route", false, format!("{state}: sessions still open after {drain}s; the route is reopened. Retry with a longer drain_secs, or force: true to end them and lose what they commit"));
                        return (409, json!({ "database": name, "steps": steps }));
                    }
                    step(&mut steps, "pause and drain the route", true, if drained { "drained".into() } else { format!("{state} (forced: sessions left end when the route moves)") });
                }
                Err(e) => {
                    step(&mut steps, "pause and drain the route", false, e);
                    return (409, json!({ "database": name, "steps": steps }));
                }
            }
            // 1b. Every commit shipped, so the standby's final round has it.
            match self.tenant_statements(ctx, from, &["BACKUP WAL".to_string()]).await {
                Ok(_) => step(&mut steps, "ship the primary's log", true, format!("shard {from}: every commit archived")),
                Err(e) if !force => {
                    let _ = self.put_route(ctx, name, "*", Pin::Shard(from)).await;
                    step(&mut steps, "ship the primary's log", false, format!("{e}; the route is reopened (force: true promotes from what was shipped, losing the rest)"));
                    return (409, json!({ "database": name, "steps": steps }));
                }
                Err(e) => step(&mut steps, "ship the primary's log", true, format!("forced past: {e}")),
            }
        } else {
            step(&mut steps, "pause and drain the route", true, format!("shard {from} does not answer: nothing to drain; the standby has what was shipped"));
        }
        // 2. The standby promoted: its final round reads what the primary shipped.
        match self.tenant_statements(ctx, to, &[format!("STANDBY PROMOTE DATABASE {name}")]).await {
            Ok(_) => step(&mut steps, "promote the standby", true, format!("on shard {to}")),
            Err(e) => {
                step(&mut steps, "promote the standby", false, e);
                // Nothing moved yet: the route is put back.
                if primary_up.is_ok() {
                    let _ = self.put_route(ctx, name, "*", Pin::Shard(from)).await;
                    step(&mut steps, "reopen the old route", true, format!("shard {from} serves {name} again"));
                }
                return (409, json!({ "database": name, "steps": steps }));
            }
        }
        // 3. The record adopted there: the live one, or the one kept.
        let record = match live_record {
            Some(r) => Some(r),
            None => self.kept_record(ctx, name).await.map(|(_, _, r)| r),
        };
        let Some(record) = record else {
            step(&mut steps, "adopt the record", false, "no record: shard down and none kept at standby time; ADOPT TENANT by hand".into());
            return (409, json!({ "database": name, "steps": steps }));
        };
        let owner = record.get("owner").and_then(Value::as_str).unwrap_or("").to_string();
        let n = |k: &str| record.get(k).and_then(Value::as_u64);
        let mut limits = serde_json::Map::new();
        if let Some(c) = n("connections") {
            limits.insert("connections".into(), c.into());
        }
        if let Some(b) = n("max_bytes") {
            limits.insert("storage".into(), format!("{b}B").into());
        }
        if let Some(ms) = n("statement_timeout_ms") {
            limits.insert("statement_timeout".into(), format!("{ms}ms").into());
        }
        let features = pinned_features(&record);
        let r = self.adopt_tenant(ctx, to, name, &json!({ "owner": owner, "limits": limits, "features": features })).await;
        if r.0 >= 300 && !r.1.to_string().contains("already exists") {
            step(&mut steps, "adopt the record", false, r.1.to_string());
            return (409, json!({ "database": name, "steps": steps }));
        }
        step(&mut steps, "adopt the record", true, format!("owner {owner}, its limits and features"));
        // 4. Hosted and routed there; unhosted here.
        if let Err(e) = self.tenant_statements(ctx, to, &[format!("SHARD HOST ROLE {} '*'", sql_text(name))]).await {
            step(&mut steps, "host on the new shard", false, e);
            return (409, json!({ "database": name, "steps": steps }));
        }
        step(&mut steps, "host on the new shard", true, format!("shard {to}"));
        if let Err(e) = self.put_route(ctx, name, "*", Pin::Shard(to)).await {
            step(&mut steps, "route to the new shard", false, e);
            return (409, json!({ "database": name, "steps": steps }));
        }
        step(&mut steps, "route to the new shard", true, format!("logins go to shard {to}"));
        match self.tenant_statements(ctx, from, &[format!("SHARD UNHOST ROLE {} '*'", sql_text(name))]).await {
            Ok(_) => step(&mut steps, "unhost on the old shard", true, format!("shard {from} admits no session of {name}")),
            Err(e) => step(&mut steps, "unhost on the old shard", true, format!("shard {from} did not answer ({e}): unhost it when it is back")),
        }
        let _ = ctx.store.run(&format!("DELETE FROM standbys WHERE database = {}", sql_text(name))).await;
        (200, json!({ "database": name, "from": from, "to": to, "steps": steps, "old_copy": format!("shard {from} still holds the old copy: drop it once sure (DELETE /v1/shards/{from}/tenants/{name})") }))
    }

    async fn set_password(&self, ctx: &ApiContext, shard: u32, database: &str, body: &Value) -> Reply {
        // The owner's password goes through the tenant directory's narrow
        // path, never through a session of the operator's in the tenant's
        // database: a customer-controlled tenant admits none.
        if let Some(reply) = self.reset_owner_password(ctx, shard, database, body).await {
            return reply;
        }
        let Some(password) = body.get("password").and_then(Value::as_str) else {
            return (400, json!({ "error": "the body is {\"password\", \"role\"?}" }));
        };
        if password.len() < 12 {
            return (400, json!({ "error": "the password must be at least 12 characters" }));
        }
        let role = match body.get("role").and_then(Value::as_str) {
            Some(r) => r.to_string(),
            None => match self.show_tenant(ctx, shard, database).await {
                Ok(Some(t)) => match t.get("owner").and_then(Value::as_str) {
                    Some(o) => o.to_string(),
                    None => return (502, json!({ "error": "the tenant record names no owner" })),
                },
                Ok(None) => return (404, json!({ "error": format!("shard {shard} has no tenant {database}") })),
                Err(e) => return (502, json!({ "error": e })),
            },
        };
        if !plain_name(database) || !plain_name(&role) {
            return (400, json!({ "error": "a tenant or role name is letters, digits and _, starting with a letter, at most 63 bytes" }));
        }
        // Roles are per database: the change is made in the tenant's own, as
        // the operator (whom CREATE DATABASE copied into it).
        let sql = format!("ALTER ROLE \"{role}\" PASSWORD {}", sql_text(password));
        let done = rasterizeddb_gateway::api::shard_query(&ctx.shared, shard, database, &self.shard_role, &[sql]).await;
        // The keys this gateway kept for the role (`auth_cache_secs`) are
        // the old password's: its next login here reads the new ones.
        ctx.shared.auth.forget(database, &role);
        match done {
            Ok(_) => (200, json!({ "database": database, "role": role, "changed": true })),
            Err(e) if e.contains("does not exist") => (404, json!({ "error": e })),
            Err(e) => (409, json!({ "error": e })),
        }
    }

    /// `set_password` for the tenant's owner (no `role`, or the owner's):
    /// `ALTER TENANT … RESET PASSWORD`, run in the operator's database. A
    /// customer-controlled tenant's body is `{"verifier": "SCRAM-SHA-256$…",
    /// "approval": "rdbapprove1.…"}`: a verifier the customer computed and its
    /// signed approval of it. `None` for a reset of another role, which keeps
    /// the old path (and which a customer-controlled tenant refuses).
    async fn reset_owner_password(&self, ctx: &ApiContext, shard: u32, database: &str, body: &Value) -> Option<Reply> {
        if !plain_name(database) {
            return Some((400, json!({ "error": "a tenant name is letters, digits and _, starting with a letter, at most 63 bytes" })));
        }
        let tenant = match self.show_tenant(ctx, shard, database).await {
            Ok(Some(t)) => t,
            Ok(None) => return Some((404, json!({ "error": format!("shard {shard} has no tenant {database}") }))),
            Err(e) => return Some((502, json!({ "error": e }))),
        };
        let owner = tenant.get("owner").and_then(Value::as_str).unwrap_or_default().to_string();
        let customer = tenant.get("mode").and_then(Value::as_str) == Some("customer");
        let role = body.get("role").and_then(Value::as_str);
        if role.is_some_and(|r| r != owner) {
            if customer {
                return Some((403, json!({ "error": "a customer-controlled tenant's other roles are its own to manage" })));
            }
            return None;
        }
        let secret = match (body.get("verifier").and_then(Value::as_str), body.get("password").and_then(Value::as_str)) {
            (Some(v), _) => v.to_string(),
            (None, Some(p)) if !customer => {
                if p.len() < 12 {
                    return Some((400, json!({ "error": "the password must be at least 12 characters" })));
                }
                p.to_string()
            }
            _ if customer => {
                return Some((400, json!({ "error": "a customer-controlled tenant's body is {\"verifier\": \"SCRAM-SHA-256$…\", \"approval\": \"rdbapprove1.…\"}" })));
            }
            _ => return Some((400, json!({ "error": "the body is {\"password\", \"role\"?}" }))),
        };
        let sql = format!("ALTER TENANT {database} RESET PASSWORD {}{}", sql_text(&secret), approval_clause(body));
        let done = self.tenant_statements(ctx, shard, &[sql]).await;
        ctx.shared.auth.forget(database, &owner);
        Some(match done {
            Ok(_) => (200, json!({ "database": database, "role": owner, "changed": true })),
            Err(e) if e.contains("42501") || e.contains("approval") => (403, json!({ "error": e })),
            Err(e) if e.contains("does not exist") => (404, json!({ "error": e })),
            Err(e) => (409, json!({ "error": e })),
        })
    }

    pub(crate) async fn put_route(&self, ctx: &ApiContext, database: &str, role: &str, pin: Pin) -> Result<(), String> {
        let sql = format!(
            "INSERT INTO user_routes (route, database, role, target) VALUES ({}, {}, {}, {}) ON CONFLICT (route) DO UPDATE SET target = EXCLUDED.target",
            sql_text(&route_key(database, role)),
            sql_text(database),
            sql_text(role),
            sql_text(&target_of(&pin))
        );
        ctx.store.run(&sql).await.map_err(|e| e.to_string())?;
        self.routes.set(database, role, Some(pin));
        ctx.shared.auth.forget_database(database);
        Ok(())
    }

    /// The first route of a database made here: `Err` with 412 when it has
    /// any already, on whichever shard, and nothing is changed. The answer
    /// does not say where that route goes.
    async fn put_new_route(&self, ctx: &ApiContext, database: &str, role: &str, pin: Pin) -> Result<(), Reply> {
        let taken = || (412, json!({ "error": format!("{database} has a route already") }));
        if self.routes.entries().iter().any(|((d, _), _)| d == database) {
            return Err(taken());
        }
        // A plain INSERT: of two creates at once, the store's key lets one in.
        let sql = format!(
            "INSERT INTO user_routes (route, database, role, target) VALUES ({}, {}, {}, {})",
            sql_text(&route_key(database, role)),
            sql_text(database),
            sql_text(role),
            sql_text(&target_of(&pin))
        );
        if let Err(e) = ctx.store.run(&sql).await {
            let e = e.to_string();
            return Err(if e.contains("duplicate key") { taken() } else { (500, json!({ "error": e })) });
        }
        self.routes.set(database, role, Some(pin));
        ctx.shared.auth.forget_database(database);
        Ok(())
    }

    /// `database` is gone from this gateway: its sessions end, and nothing
    /// kept under its name is left for the next database of it.
    fn end_database(&self, ctx: &ApiContext, database: &str) {
        ctx.shared.end_database(database);
        #[cfg(feature = "client_stats")]
        if let Some(stats) = &self.stats {
            stats.forget_database(database);
        }
    }

    /// The route's counts here and on the process this one took over from,
    /// while that one lives. When it does not answer (`old`) it may have
    /// sessions on the route: one more is counted for it, and the route is not
    /// drained until it is gone.
    fn route_counts_with(&self, database: &str, role: &str, old: &Old) -> (bool, Value) {
        let here = self.routes.watch_of(database, role).map_or((0, 0, 0), |w| (w.sessions(), w.in_transaction(), w.pooled()));
        let there = old.on_route(database, role);
        let (s, t, p) = there.unwrap_or((1, 0, 0));
        let (sessions, in_transaction, pooled) = (here.0 + s, here.1 + t, here.2 + p);
        // Drained: no client session left, and no pooled shard session
        // holding the database open (the pool's sweep closes those within
        // a second of the edit).
        let drained = sessions == 0 && pooled == 0;
        let mut state = json!({ "sessions": sessions, "in_transaction": in_transaction, "pooled": pooled, "drained": drained });
        if let Some(old) = old.shown(there.is_some()) {
            state["old_process"] = old;
        }
        (drained, state)
    }

    /// The route's live counts, waiting up to `drain` for its sessions to
    /// end (an idle one ends at once, one in a transaction at its end). What
    /// was changed before this is in force on both processes when it counts.
    async fn route_state(&self, ctx: &ApiContext, database: &str, role: &str, drain: Option<std::time::Duration>) -> Value {
        if drain.is_some() {
            // Not left to the end of the request: what follows a drained
            // route (a failover) relies on it.
            linger::confirm(&ctx.shared, false).await;
        }
        let until = std::time::Instant::now() + drain.unwrap_or_default();
        loop {
            let old = linger::ask(&ctx.shared, linger::Ask::default(), linger::ANSWER).await;
            let (drained, state) = self.route_counts_with(database, role, &old);
            if drained || std::time::Instant::now() >= until {
                return state;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    }
}

impl EnterpriseApi {
    /// `GET`, `PUT` and `DELETE /v1/shards/{id}/compression`. A change is
    /// stored, then the whole table read again into the links' shared
    /// holder (what a restart would load).
    async fn shard_compression(&self, ctx: &ApiContext, method: &str, id: &str, body: &Value) -> Reply {
        let shard = match Self::shard_of(ctx, id) {
            Ok(s) => s,
            Err(r) => return r,
        };
        let default = ctx.shared.cfg.shard_compression;
        let sql = match method {
            "GET" => return (200, compression_json(&self.link_compression, shard, default)),
            "PUT" => {
                let level = match compression_level(body) {
                    Ok(l) => l,
                    Err(e) => return (400, json!({ "error": e })),
                };
                if level > 0 && ctx.shared.cfg.clone().set("shard_compression", "zstd").is_err() {
                    return (409, json!({ "error": "this gateway was built without the shard_compression feature" }));
                }
                format!("INSERT INTO shard_compression (shard, level) VALUES ({shard}, {level}) ON CONFLICT (shard) DO UPDATE SET level = EXCLUDED.level")
            }
            _ => format!("DELETE FROM shard_compression WHERE shard = {shard}"),
        };
        if let Err(e) = ctx.store.run(&sql).await {
            return (500, json!({ "error": e.to_string() }));
        }
        match stored_compression(&ctx.store).await {
            Ok(levels) => self.link_compression.set_all(levels),
            Err(e) => return (500, json!({ "error": format!("stored, but not read back: {e}") })),
        }
        (200, compression_json(&self.link_compression, shard, default))
    }
}

impl ApiExtension for EnterpriseApi {
    fn schema(&self) -> Vec<String> {
        let mut s = vec![STANDBYS_TABLE.to_string(), ROUTES_TABLE.to_string(), COMPRESSION_TABLE.to_string(), LIMITS_TABLE.to_string()];
        #[cfg(feature = "traffic_ledger")]
        s.push(crate::traffic::TRAFFIC_TABLE.to_string());
        s
    }

    fn store_ready(&self, store: Arc<rasterizeddb_client::Client>, rt: tokio::runtime::Handle) {
        #[cfg(feature = "traffic_ledger")]
        if let Some(l) = &self.traffic {
            l.start(store.clone(), &rt);
            log::info!("traffic ledger kept in the configuration store, written every {} s", l.flush_every.as_secs());
        }
        #[cfg(feature = "client_stats_embedded")]
        if let (Some(stats), Some((flush, retention))) = (&self.stats, self.history) {
            // Opened again (a handover that failed): the history goes on.
            if !stats.history_store(&store) {
                let h = crate::stats::History::start_on(store.clone(), &rt, flush, retention, Arc::downgrade(stats));
                if stats.set_history(h) {
                    log::info!("client statistics history kept in the configuration store, an interval every {} s", flush.as_secs());
                }
            }
        }
        let _ = (store, rt);
    }

    fn shutdown(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            #[cfg(feature = "traffic_ledger")]
            if let Some(l) = &self.traffic {
                match l.flush().await {
                    Ok(n) => log::info!("traffic ledger written at shutdown ({n} row(s))"),
                    Err(e) => log::error!("traffic ledger: the counts since the last flush were not written at shutdown: {e}"),
                }
            }
        })
    }

    // At a handover the store is the new process's: what this one counts from
    // then on goes to that one, which stores it at its next flush. Lines: the
    // ledger's, then the client statistics' intervals.
    fn handover_export(&self) -> BoxFuture<'_, Vec<u8>> {
        Box::pin(async move {
            #[allow(unused_mut)]
            let mut state = Vec::new();
            #[cfg(feature = "traffic_ledger")]
            if let Some(l) = &self.traffic {
                state = l.export();
            }
            #[cfg(feature = "client_stats_embedded")]
            if let Some(stats) = &self.stats {
                state.extend(stats.export_history());
            }
            state
        })
    }

    fn handover_import(&self, state: Vec<u8>) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            #[cfg(feature = "traffic_ledger")]
            if let Some(l) = &self.traffic {
                let rows = l.import(&state);
                log::debug!("traffic ledger: {rows} row(s) taken over from the gateway that handed over");
            }
            #[cfg(feature = "client_stats_embedded")]
            if let Some(stats) = &self.stats {
                stats.import_history(&state);
            }
            let _ = state;
        })
    }

    fn handed_over(&self) {
        #[cfg(feature = "traffic_ledger")]
        if let Some(l) = &self.traffic {
            l.handed_over();
        }
        #[cfg(feature = "client_stats_embedded")]
        if let Some(stats) = &self.stats {
            stats.hand_over_history();
        }
    }

    fn routes(&self) -> Option<std::collections::BTreeMap<(String, String), String>> {
        (!self.routes.from_file()).then(|| self.routes.entries().into_iter().map(|(route, pin)| (route, target_of(&pin))).collect())
    }

    fn follow_routes(&self, routes: &std::collections::BTreeMap<(String, String), String>) {
        // A file both processes read is followed by each.
        if self.routes.from_file() {
            return;
        }
        for ((db, role), _) in self.routes.entries().iter().filter(|(route, _)| !routes.contains_key(route)) {
            self.routes.set(db, role, None);
        }
        for ((db, role), target) in routes {
            self.routes.set(db, role, Some(pin_of_target(target, db, role)));
        }
    }

    fn route_counts(&self) -> Vec<(String, String, usize, usize, usize)> {
        self.routes.counts()
    }

    fn clients(&self) -> Vec<Value> {
        #[cfg(feature = "client_stats")]
        if let Some(stats) = &self.stats {
            return stats.snapshot().iter().map(|(k, a)| client_json(k, a)).collect();
        }
        Vec::new()
    }

    fn database_ended(&self, _database: &str) {
        #[cfg(feature = "client_stats")]
        if let Some(stats) = &self.stats {
            stats.forget_database(_database);
        }
    }

    fn load<'a>(&'a self, store: &'a rasterizeddb_client::Client) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
            let levels = stored_compression(store).await?;
            if !levels.is_empty() {
                log::info!("{} shard(s) with their own link compression", levels.len());
            }
            self.link_compression.set_all(levels);
            let rows = store.run("SELECT database, max_sessions, max_in_flight, wait_ms FROM database_limits").await.map_err(|e| e.to_string())?;
            let mut own = std::collections::HashMap::new();
            for r in rows.iter() {
                let n = |i: usize| r.get::<Option<i64>>(i).ok().flatten().map(|v| v.max(0) as u64);
                own.insert(
                    r.get::<String>(0).map_err(|e| e.to_string())?,
                    rasterizeddb_gateway::limits::Override { max_sessions: n(1).map(|v| v as usize), max_in_flight: n(2).map(|v| v as usize), wait_ms: n(3) },
                );
            }
            if !own.is_empty() {
                log::info!("{} database(s) with their own fair-use limits", own.len());
            }
            self.limits.set_all(own);
            if self.routes.from_file() {
                return Ok(());
            }
            let rows = store.run("SELECT database, role, target FROM user_routes").await.map_err(|e| e.to_string())?;
            for r in rows.iter() {
                let (db, role, target) = (
                    r.get::<String>(0).map_err(|e| e.to_string())?,
                    r.get::<String>(1).map_err(|e| e.to_string())?,
                    r.get::<String>(2).map_err(|e| e.to_string())?,
                );
                self.routes.set(&db, &role, Some(pin_of_target(&target, &db, &role)));
            }
            log::info!("{} user route(s) loaded from the configuration store", rows.len());
            Ok(())
        })
    }

    fn may_remove_shard<'a>(&'a self, _ctx: &'a ApiContext, id: u32) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
            let routed: Vec<String> = self
                .routes
                .entries()
                .into_iter()
                .filter(|(_, p)| shard_of_pin(p) == Some(id))
                .map(|((d, r), _)| format!("{d}/{r}"))
                .collect();
            if routed.is_empty() {
                Ok(())
            } else {
                Err(format!("shard {id} still has {} route(s) to it ({}): move or remove them first", routed.len(), routed.join(", ")))
            }
        })
    }

    fn handle<'a>(&'a self, ctx: &'a ApiContext, method: &'a str, path: &'a str, query: &'a str, body: &'a Value) -> Option<BoxFuture<'a, Reply>> {
        let segs: Vec<String> = path.split('/').filter(|s| !s.is_empty()).map(str::to_string).collect();
        let seg: Vec<&str> = segs.iter().map(String::as_str).collect();
        let fut: BoxFuture<'a, Reply> = match (method, seg.as_slice()) {
            // What the shard's server can switch. One from before `SHOW
            // FEATURES` has the ten this API has always known.
            ("GET", ["v1", "shards", id, "features"]) => {
                let id = id.to_string();
                Box::pin(async move {
                    let shard = match Self::shard_of(ctx, &id) {
                        Ok(s) => s,
                        Err(r) => return r,
                    };
                    match self.tenant_statements(ctx, shard, &["SHOW FEATURES".to_string()]).await {
                        Ok(rows) => (200, json!({ "shard": shard, "features": features_json(&rows) })),
                        Err(_) => (200, json!({ "shard": shard, "features": FEATURE_NAMES.iter().map(|f| json!({ "feature": f })).collect::<Vec<_>>() })),
                    }
                })
            }
            ("GET", ["v1", "shards", id, "tenants"]) => {
                let id = id.to_string();
                Box::pin(async move {
                    let shard = match Self::shard_of(ctx, &id) {
                        Ok(s) => s,
                        Err(r) => return r,
                    };
                    match self.tenant_statements(ctx, shard, &["SHOW TENANTS".to_string()]).await {
                        Ok(rows) => (200, json!({ "shard": shard, "tenants": tenants_json(shard, &rows) })),
                        Err(e) => (502, json!({ "error": e })),
                    }
                })
            }
            // One structured maintenance action in the tenant's database
            // (optimize.rs): an index made or dropped, a vacuum, a table moved.
            ("POST", ["v1", "shards", id, "tenants", name, "optimize"]) => {
                let (id, name) = (id.to_string(), name.to_string());
                Box::pin(async move {
                    match Self::shard_of(ctx, &id) {
                        Ok(shard) => self.optimize(ctx, shard, &name, body).await,
                        Err(r) => r,
                    }
                })
            }
            ("GET", ["v1", "shards", id, "tenants", name, "roles"]) => {
                let (id, name) = (id.to_string(), name.to_string());
                Box::pin(async move {
                    match Self::shard_of(ctx, &id) {
                        Ok(shard) => self.list_roles(ctx, shard, &name).await,
                        Err(r) => r,
                    }
                })
            }
            (method @ ("PUT" | "DELETE"), ["v1", "shards", id, "tenants", name, "roles", role]) => {
                let (id, name, role, put) = (id.to_string(), name.to_string(), role.to_string(), method == "PUT");
                Box::pin(async move {
                    let shard = match Self::shard_of(ctx, &id) {
                        Ok(s) => s,
                        Err(r) => return r,
                    };
                    if put { self.put_role(ctx, shard, &name, &role, body).await } else { self.delete_role(ctx, shard, &name, &role).await }
                })
            }
            ("GET", ["v1", "shards", id, "tenants", name, "stats"]) => {
                let (id, name) = (id.to_string(), name.to_string());
                Box::pin(async move {
                    let shard = match Self::shard_of(ctx, &id) {
                        Ok(s) => s,
                        Err(r) => return r,
                    };
                    if !plain_name(&name) {
                        return (400, json!({ "error": format!("{name:?} is not a tenant name") }));
                    }
                    let tenant = match self.show_tenant(ctx, shard, &name).await {
                        Ok(Some(t)) => t,
                        Ok(None) => return (404, json!({ "error": format!("shard {shard} has no tenant {name}") })),
                        Err(e) => return (502, json!({ "error": e })),
                    };
                    // The database's own view, read inside it.
                    let database = match rasterizeddb_gateway::api::shard_query(&ctx.shared, shard, &name, &self.shard_role, &["SHOW DATABASE STATS".to_string()]).await {
                        Ok(rows) => Value::from(rasterizeddb_gateway::api::rows_json(&rows)),
                        Err(e) => json!({ "error": e }),
                    };
                    let old = linger::ask(&ctx.shared, linger::Ask { shard: None, clients: true }, linger::ANSWER).await;
                    let mut routes = Vec::new();
                    for ((d, r), p) in self.routes.entries().into_iter().filter(|((d, _), _)| *d == name) {
                        let mut v = json!({ "role": r });
                        if let (Value::Object(m), Value::Object(p)) = (&mut v, pin_json(&p)) {
                            m.extend(p);
                        }
                        let (s, t, p) = old.on_route(&d, &r).unwrap_or_default();
                        if let (Value::Object(m), Some(w)) = (&mut v, self.routes.watch_of(&d, &r)) {
                            m.insert("sessions".into(), (w.sessions() + s).into());
                            m.insert("in_transaction".into(), (w.in_transaction() + t).into());
                            m.insert("pooled".into(), (w.pooled() + p).into());
                        }
                        routes.push(v);
                    }
                    #[cfg(feature = "client_stats")]
                    let clients: Value = match &self.stats {
                        Some(st) => {
                            let here = st.snapshot().into_iter().filter(|(k, _)| k.database == name).map(|(k, a)| client_json(&k, &a));
                            Value::from(here.chain(old.clients().into_iter().filter(|c| c["database"] == name.as_str())).collect::<Vec<_>>())
                        }
                        None => Value::Null,
                    };
                    #[cfg(not(feature = "client_stats"))]
                    let clients = Value::Null;
                    // Its recent statements: the shard's ring holds every
                    // database's; this one's are kept, and not those of an
                    // earlier database of the name.
                    let created = tenant.get("created_at").and_then(Value::as_str).map(str::to_string);
                    let recent = match rasterizeddb_gateway::api::shard_query(&ctx.shared, shard, &self.operator_database, &self.shard_role, &["SHOW QUERIES 500".to_string()]).await {
                        Ok(rows) => Value::from(
                            rasterizeddb_gateway::api::rows_json(&rows)
                                .into_iter()
                                .filter(|r| r.get("database").and_then(Value::as_str) == Some(name.as_str()))
                                .filter(|r| is_of_tenant(r.get("started_at").and_then(Value::as_str), created.as_deref()))
                                .take(50)
                                .collect::<Vec<_>>(),
                        ),
                        Err(e) => json!({ "error": e }),
                    };
                    (200, json!({ "tenant": tenant, "database": database, "routes": routes, "clients": clients, "recent_queries": recent }))
                })
            }
            ("GET", ["v1", "shards", id, "tenants", name]) => {
                let (id, name) = (id.to_string(), name.to_string());
                Box::pin(async move {
                    let shard = match Self::shard_of(ctx, &id) {
                        Ok(s) => s,
                        Err(r) => return r,
                    };
                    match self.show_tenant(ctx, shard, &name).await {
                        Ok(Some(t)) => (200, t),
                        Ok(None) => (404, json!({ "error": format!("shard {shard} has no tenant {name}") })),
                        Err(e) => (502, json!({ "error": e })),
                    }
                })
            }
            ("GET", ["v1", "shards", id, "databases"]) => {
                let id = id.to_string();
                Box::pin(async move {
                    let shard = match Self::shard_of(ctx, &id) {
                        Ok(s) => s,
                        Err(r) => return r,
                    };
                    match self.databases_on(ctx, shard).await {
                        Ok(dbs) => (200, json!({ "shard": shard, "databases": dbs })),
                        Err(e) => (502, json!({ "error": e })),
                    }
                })
            }
            ("POST", ["v1", "shards", id, "tenants", name, action @ ("standby" | "failover")]) => {
                let (id, name, action) = (id.to_string(), name.to_string(), action.to_string());
                Box::pin(async move {
                    let shard = match Self::shard_of(ctx, &id) {
                        Ok(s) => s,
                        Err(r) => return r,
                    };
                    if !plain_name(&name) {
                        return (400, json!({ "error": format!("{name:?} is not a tenant name") }));
                    }
                    if action == "standby" { self.start_standby(ctx, shard, &name, body).await } else { self.failover(ctx, shard, &name, body).await }
                })
            }
            ("GET", ["v1", "standbys"]) => Box::pin(async move { self.list_standbys(ctx).await }),
            ("POST", ["v1", "shards", id, "tenants", name, "adopt"]) => {
                let (id, name) = (id.to_string(), name.to_string());
                Box::pin(async move {
                    match Self::shard_of(ctx, &id) {
                        Ok(shard) => self.adopt_tenant(ctx, shard, &name, body).await,
                        Err(r) => r,
                    }
                })
            }
            ("POST", ["v1", "shards", id, "tenants", name, action @ ("restore" | "password")]) => {
                let (id, name, action) = (id.to_string(), name.to_string(), action.to_string());
                Box::pin(async move {
                    let shard = match Self::shard_of(ctx, &id) {
                        Ok(s) => s,
                        Err(r) => return r,
                    };
                    if action == "restore" { self.restore_tenant(ctx, shard, &name, body).await } else { self.set_password(ctx, shard, &name, body).await }
                })
            }
            ("POST", ["v1", "shards", id, "tenants"]) => {
                let id = id.to_string();
                Box::pin(async move {
                    match Self::shard_of(ctx, &id) {
                        Ok(shard) => self.create_tenant(ctx, shard, body).await,
                        Err(r) => r,
                    }
                })
            }
            ("PATCH", ["v1", "shards", id, "tenants", name]) => {
                let (id, name) = (id.to_string(), name.to_string());
                Box::pin(async move {
                    let shard = match Self::shard_of(ctx, &id) {
                        Ok(s) => s,
                        Err(r) => return r,
                    };
                    if !plain_name(&name) {
                        return (400, json!({ "error": format!("{name:?} is not a tenant name") }));
                    }
                    let mut statements = Vec::new();
                    if let Some(f) = body.get("features") {
                        match features_clause(f) {
                            Ok(c) => statements.push(format!("ALTER TENANT {name} SET FEATURES {c}")),
                            Err(e) => return (400, json!({ "error": e })),
                        }
                        statements.extend(after_features(Some(f)));
                    }
                    if let Some(l) = body.get("limits") {
                        match limits_change(l) {
                            Ok(c) => statements.push(format!("ALTER TENANT {name} SET LIMITS {c}")),
                            Err(e) => return (400, json!({ "error": e })),
                        }
                    }
                    match mode_clause(body) {
                        Ok(Some(c)) => statements.push(format!("ALTER TENANT {name} SET {c}{}", approval_clause(body))),
                        Ok(None) => {}
                        Err(e) => return (400, json!({ "error": e })),
                    }
                    if statements.is_empty() {
                        return (400, json!({ "error": "the body is {\"features\"?: {…}, \"limits\"?: {…}, \"mode\"?: \"managed\" | \"customer\", \"key\"?, \"approver\"?, \"approval\"?}" }));
                    }
                    if let Err(e) = self.tenant_statements(ctx, shard, &statements).await {
                        return (409, json!({ "error": e }));
                    }
                    match self.show_tenant(ctx, shard, &name).await {
                        Ok(Some(t)) => (200, t),
                        _ => (200, json!({ "database": name, "shard": shard })),
                    }
                })
            }
            ("DELETE", ["v1", "shards", id, "tenants", name]) => {
                let (id, name) = (id.to_string(), name.to_string());
                Box::pin(async move {
                    let shard = match Self::shard_of(ctx, &id) {
                        Ok(s) => s,
                        Err(r) => return r,
                    };
                    if !plain_name(&name) {
                        return (400, json!({ "error": format!("{name:?} is not a tenant name") }));
                    }
                    // Its clients are connected through this gateway or
                    // another, and what they ran holds shard sessions: ended
                    // with it. A shard of 1.2.9 passes the words over.
                    match self.tenant_statements(ctx, shard, &[format!("DROP TENANT {name} WITH (FORCE)")]).await {
                        Ok(_) => {
                            if was_in_use(&self.routes.entries(), &name, shard) {
                                self.end_database(ctx, &name);
                                let sql = format!("DELETE FROM database_limits WHERE database = {}", sql_text(&name));
                                if let Err(e) = ctx.store.run(&sql).await {
                                    log::error!("database {name:?} is dropped, but its limits stay in the configuration store: {e}");
                                }
                                self.limits.forget(&name);
                            }
                            (200, json!({ "database": name, "shard": shard, "removed": true }))
                        }
                        Err(e) if e.contains("does not exist") => (404, json!({ "error": e })),
                        Err(e) => (409, json!({ "error": e })),
                    }
                })
            }
            (method @ ("PUT" | "DELETE"), ["v1", "shards", id, "hosted", db, role]) => {
                let (id, db, role, on) = (id.to_string(), db.to_string(), role.to_string(), method == "PUT");
                Box::pin(async move {
                    let shard = match Self::shard_of(ctx, &id) {
                        Ok(s) => s,
                        Err(r) => return r,
                    };
                    if !plain_name(&db) || (role != "*" && !plain_name(&role)) {
                        return (400, json!({ "error": "a database or role name is letters, digits and _ (a role may be *)" }));
                    }
                    let verb = if on { "HOST" } else { "UNHOST" };
                    let sql = format!("SHARD {verb} ROLE {} {}", sql_text(&db), sql_text(&role));
                    match self.tenant_statements(ctx, shard, &[sql]).await {
                        Ok(_) => (200, json!({ "shard": shard, "database": db, "role": role, "hosted": on })),
                        Err(e) => (409, json!({ "error": e })),
                    }
                })
            }
            ("GET", ["v1", "shards", id, "routes"]) => {
                let id = id.to_string();
                Box::pin(async move {
                    let shard = match Self::shard_of(ctx, &id) {
                        Ok(s) => s,
                        Err(r) => return r,
                    };
                    let mut list = Vec::new();
                    let old = linger::ask(&ctx.shared, linger::Ask::default(), linger::ANSWER).await;
                    for ((db, role), pin) in self.routes.entries() {
                        if shard_of_pin(&pin) != Some(shard) {
                            continue;
                        }
                        let mut v = json!({ "database": db, "role": role });
                        if let (Value::Object(m), Value::Object(p), Value::Object(n)) = (&mut v, pin_json(&pin), self.route_counts_with(&db, &role, &old).1) {
                            m.extend(p);
                            m.extend(n);
                        }
                        list.push(v);
                    }
                    (200, json!({ "shard": shard, "routes": list, "from_file": self.routes.from_file() }))
                })
            }
            ("PUT", ["v1", "shards", id, "routes", db, role]) => {
                let (id, db, role) = (id.to_string(), db.to_string(), role.to_string());
                Box::pin(async move {
                    if self.routes.from_file() {
                        return (409, json!({ "error": "routes come from the --user-routes file; edit it there" }));
                    }
                    if let Some(r) = routing_off(ctx) {
                        return r;
                    }
                    let shard = match Self::shard_of(ctx, &id) {
                        Ok(s) => s,
                        Err(r) => return r,
                    };
                    if !plain_name(&db) || (role != "*" && !plain_name(&role)) {
                        return (400, json!({ "error": "a database or role name is letters, digits and _ (a role may be *)" }));
                    }
                    let pin = match body.get("state").and_then(Value::as_str).unwrap_or("open") {
                        "open" => Pin::Shard(shard),
                        "paused" => Pin::Paused(shard),
                        other => return (400, json!({ "error": format!("state {other:?}: open or paused") })),
                    };
                    let drain = match body.get("drain_secs") {
                        None | Some(Value::Null) => None,
                        Some(v) => match v.as_u64() {
                            Some(n) if n <= 600 => Some(std::time::Duration::from_secs(n)),
                            _ => return (400, json!({ "error": "drain_secs is 0 to 600" })),
                        },
                    };
                    if rasterizeddb_gateway::api::query_param(query, "only_new") == Some("1") {
                        if let Err(r) = self.put_new_route(ctx, &db, &role, pin.clone()).await {
                            return r;
                        }
                    } else if let Err(e) = self.put_route(ctx, &db, &role, pin.clone()).await {
                        return (500, json!({ "error": e }));
                    }
                    let mut v = json!({ "database": db, "role": role });
                    if let (Value::Object(m), Value::Object(p), Value::Object(n)) = (&mut v, pin_json(&pin), self.route_state(ctx, &db, &role, drain).await) {
                        m.extend(p);
                        m.extend(n);
                    }
                    (200, v)
                })
            }
            ("DELETE", ["v1", "shards", id, "routes", db, role]) => {
                let (id, db, role) = (id.to_string(), db.to_string(), role.to_string());
                Box::pin(async move {
                    if self.routes.from_file() {
                        return (409, json!({ "error": "routes come from the --user-routes file; edit it there" }));
                    }
                    let shard = match Self::shard_of(ctx, &id) {
                        Ok(s) => s,
                        Err(r) => return r,
                    };
                    let here = self.routes.entries().into_iter().any(|((d, r), p)| d == db && r == role && shard_of_pin(&p) == Some(shard));
                    if !here {
                        return (404, json!({ "error": format!("no route {db}/{role} to shard {shard}") }));
                    }
                    let sql = format!("DELETE FROM user_routes WHERE route = {}", sql_text(&route_key(&db, &role)));
                    match ctx.store.run(&sql).await {
                        Ok(_) => {
                            self.routes.set(&db, &role, None);
                            // The last route gone: the database is no longer
                            // served here (a gateway that did not run the DROP
                            // learns of it by this).
                            if self.routes.entries().iter().any(|((d, _), _)| *d == db) {
                                ctx.shared.auth.forget_database(&db);
                            } else {
                                self.end_database(ctx, &db);
                            }
                            (200, json!({ "database": db, "role": role, "shard": shard, "removed": true }))
                        }
                        Err(e) => (500, json!({ "error": e.to_string() })),
                    }
                })
            }
            #[cfg(feature = "traffic_ledger")]
            ("GET", ["v1", "traffic"]) => Box::pin(async move { traffic_range(ctx, query).await }),
            #[cfg(feature = "traffic_ledger")]
            ("GET", ["v1", "traffic", db]) => {
                let db = db.to_string();
                Box::pin(async move { traffic_month(ctx, &db).await })
            }
            ("GET", ["v1", "databases", "limits"]) => Box::pin(async move {
                let d = self.limits.defaults();
                let mut own: Vec<_> = self.limits.overrides().into_iter().collect();
                own.sort_by(|a, b| a.0.cmp(&b.0));
                (200, json!({
                    "defaults": { "max_sessions": d.max_sessions, "max_in_flight": d.max_in_flight, "wait_ms": d.wait_ms },
                    "databases": own.iter().map(|(db, o)| json!({ "database": db, "max_sessions": o.max_sessions, "max_in_flight": o.max_in_flight, "wait_ms": o.wait_ms })).collect::<Vec<_>>(),
                }))
            }),
            (method @ ("GET" | "PUT" | "DELETE"), ["v1", "databases", db, "limits"]) => {
                let db = db.to_string();
                Box::pin(async move {
                    if !plain_name(&db) {
                        return (400, json!({ "error": format!("{db:?} is not a database name") }));
                    }
                    match method {
                        "GET" => (200, limits_json(&db, &self.limits.report(&db))),
                        "PUT" => {
                            let o = match limits_of_body(body) {
                                Ok(o) => o,
                                Err(e) => return (400, json!({ "error": e })),
                            };
                            let sql = format!(
                                "INSERT INTO database_limits (database, max_sessions, max_in_flight, wait_ms) VALUES ({}, {}, {}, {}) ON CONFLICT (database) DO UPDATE SET max_sessions = EXCLUDED.max_sessions, max_in_flight = EXCLUDED.max_in_flight, wait_ms = EXCLUDED.wait_ms",
                                sql_text(&db),
                                sql_opt(o.max_sessions.map(|v| v as u64)),
                                sql_opt(o.max_in_flight.map(|v| v as u64)),
                                sql_opt(o.wait_ms)
                            );
                            if let Err(e) = ctx.store.run(&sql).await {
                                return (500, json!({ "error": e.to_string() }));
                            }
                            self.limits.set(&db, Some(o));
                            (200, limits_json(&db, &self.limits.report(&db)))
                        }
                        _ => {
                            let had = self.limits.override_of(&db).is_some();
                            if let Err(e) = ctx.store.run(&format!("DELETE FROM database_limits WHERE database = {}", sql_text(&db))).await {
                                return (500, json!({ "error": e.to_string() }));
                            }
                            self.limits.set(&db, None);
                            let mut v = limits_json(&db, &self.limits.report(&db));
                            v["removed"] = json!(had);
                            (200, v)
                        }
                    }
                })
            }
            (method @ ("GET" | "PUT" | "DELETE"), ["v1", "shards", id, "compression"]) => {
                let (id, method) = (id.to_string(), method.to_string());
                Box::pin(async move { self.shard_compression(ctx, &method, &id, body).await })
            }
            #[cfg(feature = "client_stats")]
            ("GET", ["v1", "clients"]) => Box::pin(async move {
                let Some(stats) = &self.stats else {
                    return (404, json!({ "error": "client statistics are off (--client-stats off)" }));
                };
                let mut list: Vec<Value> = stats.snapshot().iter().map(|(k, a)| client_json(k, a)).collect();
                // Those of the process this one took over from, while it stays:
                // a client with sessions on both is there twice.
                list.extend(linger::ask(&ctx.shared, linger::Ask { shard: None, clients: true }, linger::ANSWER).await.clients());
                (200, json!({ "clients": list }))
            }),
            _ => return None,
        };
        Some(fut)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rasterizeddb_gateway::state::LinkCompression;

    #[test]
    fn a_moved_tenant_keeps_its_features_and_an_old_shard_says_nothing_of_newer_ones() {
        assert_eq!(after_features(Some(&json!({ "javascript": true }))).as_deref(), Some("SET CONFIG js.enabled = on"));
        for f in [json!({ "javascript": false }), json!({ "javascript": null }), json!({ "kv": true })] {
            assert_eq!(after_features(Some(&f)), None, "{f}");
        }
        let old = pinned_features(&json!({ "features": ["kv", "roles"] }));
        assert_eq!((old["kv"].clone(), old["vault"].clone(), old.get("columnar")), (json!(true), json!(false), None));
        let new = pinned_features(&json!({ "features": ["kv", "vector"], "features_off": ["columnar"] }));
        assert_eq!((new["vector"].clone(), new["columnar"].clone(), new.len()), (json!(true), json!(false), 3));
    }

    #[test]
    fn a_change_of_limits_says_which_go() {
        assert_eq!(limits_change(&json!({ "connections": 9 })).unwrap(), "(connections = '9')");
        assert_eq!(limits_change(&json!({ "storage": null })).unwrap(), "(storage = default)");
        assert_eq!(
            limits_change(&Value::Null).unwrap(),
            limits_change(&json!({ "connections": null, "storage": null, "statement_timeout": null })).unwrap()
        );
        assert!(limits_change(&json!({ "rows": null })).is_err());
        assert_eq!(limits_clause(&json!({ "storage": null, "connections": 5 })).unwrap(), "(connections = '5')", "a new tenant's");
    }

    #[test]
    fn an_earlier_databases_statements_are_not_the_tenants() {
        let made = Some("2026-12-20 10:00:00.5");
        assert!(!is_of_tenant(Some("2026-12-20 10:00:00.25"), made));
        assert!(!is_of_tenant(Some("2026-12-19T23:00:00Z"), made));
        assert!(!is_of_tenant(None, made), "a statement without a time is not shown");
        assert!(is_of_tenant(Some("2026-12-20 10:00:00.75"), made));
        assert!(is_of_tenant(Some("2026-12-20T10:00:01Z"), made));
        assert!(is_of_tenant(Some("2026-12-19 23:00:00"), None), "an older shard does not say");
    }

    #[test]
    fn dropping_a_failovers_old_copy_ends_no_session() {
        let route = |d: &str, r: &str, p: Pin| ((d.to_string(), r.to_string()), p);
        let entries = [route("acme", "*", Pin::Shard(2)), route("globex", "*", Pin::Paused(1))];
        assert!(!was_in_use(&entries, "acme", 1), "its clients are on shard 2");
        assert!(was_in_use(&entries, "acme", 2));
        assert!(was_in_use(&entries, "globex", 1));
        assert!(was_in_use(&entries, "unrouted", 1));
    }

    #[test]
    fn compression_level_parses_and_validates() {
        assert_eq!(compression_level(&json!({ "level": 9 })), Ok(9));
        assert_eq!(compression_level(&json!({ "level": 1 })), Ok(1));
        assert_eq!(compression_level(&json!({ "level": 19 })), Ok(19));
        assert_eq!(compression_level(&json!({ "level": 0 })), Ok(0), "0 is off");
        assert_eq!(compression_level(&json!({ "level": "off" })), Ok(0));
        assert_eq!(compression_level(&json!({ "level": "OFF" })), Ok(0));
        assert_eq!(compression_level(&json!({ "level": "7" })), Ok(7));
        for bad in [json!({ "level": 20 }), json!({ "level": -1 }), json!({ "level": 2.5 }), json!({ "level": "zstd" }), json!({ "level": null }), json!({}), Value::Null] {
            assert!(compression_level(&bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn compression_effective_level_per_shard() {
        let lc = LinkCompression::default();
        let e0 = lc.epoch();
        assert_eq!(lc.effective(1, None), None, "no row, no default: off");
        assert_eq!(lc.effective(1, Some(3)), Some(3), "no row: the gateway's default");
        lc.set_all([(1, 9), (2, 0)].into_iter().collect());
        assert!(lc.epoch() > e0, "a change moves the epoch the links compare");
        assert_eq!(lc.effective(1, None), Some(9), "its own level over no default");
        assert_eq!(lc.effective(1, Some(3)), Some(9), "its own level over the default");
        assert_eq!(lc.effective(2, Some(3)), None, "0 turns the default off");
        assert_eq!(lc.effective(3, Some(3)), Some(3), "another shard keeps the default");
        let e1 = lc.epoch();
        lc.set_all([(2, 0), (1, 9)].into_iter().collect());
        assert_eq!(lc.epoch(), e1, "the same table read again changes nothing");
        lc.set_all(Default::default());
        assert_eq!(lc.effective(1, Some(3)), Some(3), "a DELETE goes back to the default");
        assert!(lc.epoch() > e1);

        lc.set_all([(1, 9), (2, 0)].into_iter().collect());
        let j = compression_json(&lc, 1, Some(3));
        assert_eq!(j, json!({ "shard": 1, "level": 9, "default": 3, "effective": 9, "source": "shard" }));
        let j = compression_json(&lc, 2, Some(3));
        assert_eq!((&j["level"], &j["effective"]), (&json!("off"), &json!("off")));
        let j = compression_json(&lc, 5, None);
        assert_eq!(j, json!({ "shard": 5, "level": null, "default": "off", "effective": "off", "source": "default" }));
    }

    /// The tables' SQL on a real store (one engine per process: the only
    /// test here that starts one): the ledger's UPSERT adds to the stored
    /// rows, a failed flush keeps its counts, and the compression table
    /// reads back.
    #[cfg(feature = "traffic_ledger")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn store_ledger_adds_to_its_rows_and_compression_reads_back() {
        use crate::traffic::{Counts, Ledger};
        let db = rasterizeddb_embedded::Builder::in_memory().low_memory().allow_unauthenticated_loopback(true).start().await.unwrap();
        let store = db.connect().await.unwrap();
        store.run(crate::traffic::TRAFFIC_TABLE).await.unwrap();
        store.run(COMPRESSION_TABLE).await.unwrap();
        // Two creates of one route: the key lets one in, and the refusal
        // reads as `put_new_route` expects.
        store.run(ROUTES_TABLE).await.unwrap();
        let make = |to: u32| format!("INSERT INTO user_routes (route, database, role, target) VALUES ({}, 'acme', '*', '{to}')", sql_text(&route_key("acme", "*")));
        store.run(&make(1)).await.unwrap();
        let e = store.run(&make(2)).await.unwrap_err().to_string();
        assert!(e.contains("duplicate key"), "{e}");
        let run = |sql: String| {
            let store = &store;
            async move { store.run(&sql).await.map(|_| ()).map_err(|e| e.to_string()) }
        };
        let c = |i: u64| Counts { in_wire: i, in_plain: 10 * i, out_wire: 1, out_plain: 2, statements: 1 };

        let l = Ledger::new(std::time::Duration::from_secs(60));
        // The process-wide unmetered count is booked too: whatever this
        // process's other tests left in it lands under (gateway).
        l.add(3600, "acme", &c(5));
        l.add(3600, "globex", &c(7));
        l.add(7200, "acme", &c(1));
        l.flush_with(run).await.unwrap();
        l.add(3600, "acme", &c(100));
        l.add(3700, "acme", &c(1000));
        l.flush_with(run).await.unwrap();
        assert!(l.pending().is_empty());

        let rows = crate::traffic::read(&store, 0, 10_800, Some("acme")).await.unwrap();
        assert_eq!(rows.len(), 2, "{rows:?}");
        assert_eq!(rows[0].0, 3600);
        assert_eq!(rows[0].2, Counts { in_wire: 1105, in_plain: 11050, out_wire: 3, out_plain: 6, statements: 3 }, "added to the row, not replaced");
        assert_eq!(rows[1].2.in_wire, 1);
        assert_eq!(crate::traffic::read(&store, 3600, 7200, None).await.unwrap().iter().filter(|r| r.1 != "(gateway)").count(), 2, "[from, to): 7200 is out");
        let totals = crate::traffic::totals(&crate::traffic::read(&store, 0, 10_800, None).await.unwrap());
        assert_eq!(totals["acme"].in_wire, 1106);
        assert_eq!(totals["globex"].in_plain, 70);

        // The store failing (its table gone): the counts stay, and land once
        // it is back.
        store.run("DROP TABLE traffic").await.unwrap();
        l.add(3600, "acme", &c(1));
        assert!(l.flush_with(run).await.is_err());
        assert_eq!(l.pending().get(&(3600, "acme".to_string())).copied(), Some(c(1)));
        store.run(crate::traffic::TRAFFIC_TABLE).await.unwrap();
        l.flush_with(run).await.unwrap();
        let rows = crate::traffic::read(&store, 3600, 7200, Some("acme")).await.unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].2, c(1), "written once");

        // The compression table.
        for sql in [
            "INSERT INTO shard_compression (shard, level) VALUES (1, 9) ON CONFLICT (shard) DO UPDATE SET level = EXCLUDED.level",
            "INSERT INTO shard_compression (shard, level) VALUES (2, 0) ON CONFLICT (shard) DO UPDATE SET level = EXCLUDED.level",
            "INSERT INTO shard_compression (shard, level) VALUES (1, 4) ON CONFLICT (shard) DO UPDATE SET level = EXCLUDED.level",
        ] {
            store.run(sql).await.unwrap();
        }
        let levels = stored_compression(&store).await.unwrap();
        assert_eq!(levels, [(1, 4), (2, 0)].into_iter().collect());
        store.run("DELETE FROM shard_compression WHERE shard = 2").await.unwrap();
        assert_eq!(stored_compression(&store).await.unwrap(), [(1, 4)].into_iter().collect());
        drop(store);
        db.shutdown().await.unwrap();
    }
}
