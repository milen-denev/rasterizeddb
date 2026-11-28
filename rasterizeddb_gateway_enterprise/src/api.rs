//! The enterprise gateway's paths on the configuration API
//! (`rasterizeddb_gateway::api`), all under the shard they act on:
//!
//! | method | path | does |
//! |---|---|---|
//! | GET | `/v1/shards/{id}/tenants[/{name}]` | the shard's tenants (`SHOW TENANTS`): owner, limits, features in force |
//! | POST | `/v1/shards/{id}/tenants` | `{"name", "owner", "password", "limits"?, "features"?}`: `CREATE TENANT` |
//! | PATCH | `/v1/shards/{id}/tenants/{name}` | `{"features"?: {"kv": false, "roles": null}, "limits"?: {…}}`: `ALTER TENANT`; `null` is the shard's default, `limits` replaces them all; live at the tenant's next statement |
//! | DELETE | `/v1/shards/{id}/tenants/{name}` | `DROP TENANT`: the database and its data |
//! | PUT, DELETE | `/v1/shards/{id}/hosted/{database}/{role}` | `SHARD HOST` / `UNHOST ROLE`: whether the shard admits that login's pinned sessions (`*`: every role of the database) |
//! | GET | `/v1/shards/{id}/routes` | the routes to this shard: state, sessions, sessions in a transaction |
//! | PUT | `/v1/shards/{id}/routes/{database}/{role}` | `{"state": "open" \| "paused", "drain_secs"?: N}`: the route to this shard (from wherever it was) |
//! | DELETE | `/v1/shards/{id}/routes/{database}/{role}` | removes it |
//! | GET | `/v1/shards/{id}/tenants/{name}/stats` | one customer at a glance: its limits and features, its database's statistics (`SHOW DATABASE STATS`, size included), its route (state, sessions, sessions in a transaction, pooled shard sessions), its clients' latency, errors and traffic (`client_stats`), and its latest statements (the shard's `SHOW QUERIES`, this database's, newest first, at most 50) |
//! | POST | `/v1/shards/{id}/tenants/{name}/restore` | `{"name", "at"?: "2026-11-28T10:00:00Z" \| "lsn"?: N \| "snapshot"?: "snap-…"}`: `RESTORE TENANT` — a new tenant `name` on the same shard holding this one as it was then (now, when no point is named; a past point comes out of the shard's backup), with its owner, limits, features, roles and passwords. Not yet routed: host it and put its route as for a new tenant |
//! | POST | `/v1/shards/{id}/tenants/{name}/password` | `{"password", "role"?}`: a new password for the tenant's owner (or `role`, a role of that database); its sessions stay, its next login needs the new one |
//! | POST | `/v1/shards/{id}/tenants/{name}/adopt` | `{"from": N}` (the record shard N has for it) or `{"owner", "limits"?, "features"?}`: `ADOPT TENANT` — records a database this shard already holds (a promoted standby, after a failover) as a tenant, making nothing; refused unless the shard holds it |
//! | GET | `/v1/shards/{id}/databases` | the databases the shard holds (`SHOW DATABASES`), tenant or not |
//! | GET | `/v1/clients` | `SHOW CLIENT STATS` as JSON (feature `client_stats`) |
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
}

const ROUTES_TABLE: &str =
    "CREATE TABLE IF NOT EXISTS user_routes (route TEXT PRIMARY KEY, database TEXT NOT NULL, role TEXT NOT NULL, target TEXT NOT NULL)";

fn route_key(database: &str, role: &str) -> String {
    format!("{database}\u{1f}{role}")
}

fn pin_json(p: &Pin) -> Value {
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

fn shard_of_pin(p: &Pin) -> Option<u32> {
    match p {
        Pin::Shard(s) | Pin::Paused(s) => Some(*s),
        _ => None,
    }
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

fn plain_name(s: &str) -> bool {
    !s.is_empty() && s.len() <= 63 && s.as_bytes()[0].is_ascii_alphabetic() && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

/// `{"connections": 50, "storage": "20GB", "statement_timeout": "60s"}` as
/// `(connections = 50, storage = '20GB', …)`.
fn limits_clause(v: &Value) -> Result<String, String> {
    let Value::Object(m) = v else { return Err("limits is an object".to_string()) };
    let mut parts = Vec::new();
    for (k, v) in m {
        if !matches!(k.as_str(), "connections" | "storage" | "statement_timeout") {
            return Err(format!("unknown limit {k:?} (connections, storage, statement_timeout)"));
        }
        let text = match v {
            Value::Number(n) => n.to_string(),
            Value::String(s) if !s.is_empty() && s.bytes().all(|b| b.is_ascii_alphanumeric()) => s.clone(),
            _ => return Err(format!("limit {k}: a number, or text such as '20GB' or '60s'")),
        };
        parts.push(format!("{k} = '{text}'"));
    }
    Ok(format!("({})", parts.join(", ")))
}

/// Every feature a shard's gate knows (rasterizeddb_enterprise::gate::
/// FEATURES; this crate does not depend on it, so the list is kept here
/// and the shard refuses a name it does not know). Adopting a tenant pins
/// each, so the new shard's defaults change none of them.
const FEATURE_NAMES: &[&str] = &["branching", "kv", "ledger", "vault", "broker", "import", "listen_notify", "roles", "backup", "ha"];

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
                    ("features", Some(c)) => Value::from(c.split(',').filter(|f| !f.is_empty()).collect::<Vec<_>>()),
                    (_, Some(c)) => Value::from(c.as_str()),
                };
                o.insert(if name == "tenant" { "database".to_string() } else { name.clone() }, v);
            }
            o.insert("shard".to_string(), Value::from(shard));
            Value::Object(o)
        })
        .collect()
}

impl EnterpriseApi {
    async fn tenant_statements(&self, ctx: &ApiContext, shard: u32, statements: &[String]) -> Result<rasterizeddb_gateway::api::Rows, String> {
        rasterizeddb_gateway::api::shard_query(&ctx.shared, shard, &self.operator_database, &self.shard_role, statements).await
    }

    async fn show_tenant(&self, ctx: &ApiContext, shard: u32, database: &str) -> Result<Option<Value>, String> {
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
        if let Err(e) = self.tenant_statements(ctx, shard, &[create]).await {
            return (409, json!({ "error": e }));
        }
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
                        let on: Vec<String> = t.get("features").and_then(Value::as_array).map(|a| a.iter().filter_map(|f| f.as_str().map(str::to_string)).collect()).unwrap_or_default();
                        let f: serde_json::Map<String, Value> = FEATURE_NAMES.iter().map(|x| (x.to_string(), Value::Bool(on.iter().any(|o| o == x)))).collect();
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
        if let Err(e) = self.tenant_statements(ctx, shard, &[adopt]).await {
            return (409, json!({ "error": e }));
        }
        match self.show_tenant(ctx, shard, name).await {
            Ok(Some(t)) => (201, t),
            _ => (201, json!({ "database": name, "shard": shard, "adopted": true })),
        }
    }

    async fn set_password(&self, ctx: &ApiContext, shard: u32, database: &str, body: &Value) -> Reply {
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
        match rasterizeddb_gateway::api::shard_query(&ctx.shared, shard, database, &self.shard_role, &[sql]).await {
            Ok(_) => (200, json!({ "database": database, "role": role, "changed": true })),
            Err(e) if e.contains("does not exist") => (404, json!({ "error": e })),
            Err(e) => (409, json!({ "error": e })),
        }
    }

    async fn put_route(&self, ctx: &ApiContext, database: &str, role: &str, pin: Pin) -> Result<(), String> {
        let sql = format!(
            "INSERT INTO user_routes (route, database, role, target) VALUES ({}, {}, {}, {}) ON CONFLICT (route) DO UPDATE SET target = EXCLUDED.target",
            sql_text(&route_key(database, role)),
            sql_text(database),
            sql_text(role),
            sql_text(&target_of(&pin))
        );
        ctx.store.run(&sql).await.map_err(|e| e.to_string())?;
        self.routes.set(database, role, Some(pin));
        Ok(())
    }

    /// The route's live counts, waiting up to `drain` for its sessions to
    /// end (an idle one ends at once, one in a transaction at its end).
    async fn route_state(&self, database: &str, role: &str, drain: Option<std::time::Duration>) -> Value {
        let Some(w) = self.routes.watch_of(database, role) else {
            return json!({ "sessions": 0, "in_transaction": 0, "drained": true });
        };
        // Drained: no client session left, and no pooled shard session
        // holding the database open (the pool's sweep closes those within
        // a second of the edit).
        let drained = |w: &rasterizeddb_gateway::hooks::RouteWatch| w.sessions() == 0 && w.pooled() == 0;
        if let Some(d) = drain {
            let until = std::time::Instant::now() + d;
            while !drained(&w) && std::time::Instant::now() < until {
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
        }
        json!({ "sessions": w.sessions(), "in_transaction": w.in_transaction(), "pooled": w.pooled(), "drained": drained(&w) })
    }
}

impl ApiExtension for EnterpriseApi {
    fn schema(&self) -> Vec<String> {
        vec![ROUTES_TABLE.to_string()]
    }

    #[cfg(feature = "client_stats_embedded")]
    fn store_ready(&self, store: Arc<rasterizeddb_client::Client>, rt: tokio::runtime::Handle) {
        let (Some(stats), Some((flush, retention))) = (&self.stats, self.history) else { return };
        let h = crate::stats::History::start_on(store, &rt, flush, retention, Arc::downgrade(stats));
        if stats.set_history(h) {
            log::info!("client statistics history kept in the configuration store, an interval every {} s", flush.as_secs());
        }
    }

    fn load<'a>(&'a self, store: &'a rasterizeddb_client::Client) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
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

    fn handle<'a>(&'a self, ctx: &'a ApiContext, method: &'a str, path: &'a str, _query: &'a str, body: &'a Value) -> Option<BoxFuture<'a, Reply>> {
        let segs: Vec<String> = path.split('/').filter(|s| !s.is_empty()).map(str::to_string).collect();
        let seg: Vec<&str> = segs.iter().map(String::as_str).collect();
        let fut: BoxFuture<'a, Reply> = match (method, seg.as_slice()) {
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
                    let mut routes = Vec::new();
                    for ((d, r), p) in self.routes.entries().into_iter().filter(|((d, _), _)| *d == name) {
                        let mut v = json!({ "role": r });
                        if let (Value::Object(m), Value::Object(p)) = (&mut v, pin_json(&p)) {
                            m.extend(p);
                        }
                        if let (Value::Object(m), Some(w)) = (&mut v, self.routes.watch_of(&d, &r)) {
                            m.insert("sessions".into(), w.sessions().into());
                            m.insert("in_transaction".into(), w.in_transaction().into());
                            m.insert("pooled".into(), w.pooled().into());
                        }
                        routes.push(v);
                    }
                    #[cfg(feature = "client_stats")]
                    let clients: Value = match &self.stats {
                        Some(st) => Value::from(st.snapshot().iter().filter(|(k, _)| k.database == name).map(|(k, a)| client_json(k, a)).collect::<Vec<_>>()),
                        None => Value::Null,
                    };
                    #[cfg(not(feature = "client_stats"))]
                    let clients = Value::Null;
                    // Its recent statements: the shard's ring holds every
                    // database's; this one's are kept.
                    let recent = match rasterizeddb_gateway::api::shard_query(&ctx.shared, shard, &self.operator_database, &self.shard_role, &["SHOW QUERIES 500".to_string()]).await {
                        Ok(rows) => Value::from(
                            rasterizeddb_gateway::api::rows_json(&rows)
                                .into_iter()
                                .filter(|r| r.get("database").and_then(Value::as_str) == Some(name.as_str()))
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
                    }
                    if let Some(l) = body.get("limits") {
                        match limits_clause(l) {
                            Ok(c) => statements.push(format!("ALTER TENANT {name} SET LIMITS {c}")),
                            Err(e) => return (400, json!({ "error": e })),
                        }
                    }
                    if statements.is_empty() {
                        return (400, json!({ "error": "the body is {\"features\"?: {…}, \"limits\"?: {…}}" }));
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
                    match self.tenant_statements(ctx, shard, &[format!("DROP TENANT {name}")]).await {
                        Ok(_) => (200, json!({ "database": name, "shard": shard, "removed": true })),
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
                    for ((db, role), pin) in self.routes.entries() {
                        if shard_of_pin(&pin) != Some(shard) {
                            continue;
                        }
                        let mut v = json!({ "database": db, "role": role });
                        if let (Value::Object(m), Value::Object(p), Value::Object(n)) = (&mut v, pin_json(&pin), self.route_state(&db, &role, None).await) {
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
                    if let Err(e) = self.put_route(ctx, &db, &role, pin.clone()).await {
                        return (500, json!({ "error": e }));
                    }
                    let mut v = json!({ "database": db, "role": role });
                    if let (Value::Object(m), Value::Object(p), Value::Object(n)) = (&mut v, pin_json(&pin), self.route_state(&db, &role, drain).await) {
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
                            (200, json!({ "database": db, "role": role, "shard": shard, "removed": true }))
                        }
                        Err(e) => (500, json!({ "error": e.to_string() })),
                    }
                })
            }
            #[cfg(feature = "client_stats")]
            ("GET", ["v1", "clients"]) => Box::pin(async move {
                let Some(stats) = &self.stats else {
                    return (404, json!({ "error": "client statistics are off (--client-stats off)" }));
                };
                let list: Vec<Value> = stats.snapshot().iter().map(|(k, a)| client_json(k, a)).collect();
                (200, json!({ "clients": list }))
            }),
            _ => return None,
        };
        Some(fut)
    }
}
