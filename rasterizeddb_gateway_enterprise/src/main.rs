//! `rasterizeddb_gateway_enterprise`: the gateway with the enterprise
//! features. Takes the gateway's own flags, plus:
//!
//! - `--user-routes FILE` (and `--user-routes-require`): per-user shards
//!   (G11). The file is reread within five seconds of a change; each role's
//!   next login sees it.
//! - `--api-operator-database NAME` (`postgres`): the shards' operator
//!   database, where the configuration API's tenant and hosting statements
//!   run.
//! - `--client-stats off` turns the per-client statistics off (on by
//!   default when built with `client_stats`); `--client-stats-roles r1,r2`
//!   names the roles that may read them; `--client-stats-max-clients N`
//!   (4096) bounds how many are tracked apart.
//! - their history is kept in the configuration store (`config_store`,
//!   feature `client_stats_history`), an interval every
//!   `--client-stats-flush-secs` (60), for `--client-stats-retention-hours`
//!   (168). A gateway without a store keeps none.
//! - `--traffic-flush-secs N` (60): how often the traffic ledger
//!   (`traffic_ledger`, kept in the configuration store, so only with a
//!   `config_store`) is written; `--traffic-ledger off` turns it off.

use std::sync::Arc;

fn main() {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();
    let mut routes_path = None;
    let mut require = false;
    let mut stats_on = cfg!(feature = "client_stats");
    let mut stats_roles: Vec<String> = Vec::new();
    let mut max_clients: usize = 4096;
    let mut shard_role = "rasterized".to_string();
    let mut operator_database = "postgres".to_string();
    let mut flush_secs: u64 = 60;
    let mut retention_hours: u64 = 168;
    let mut traffic_on = cfg!(feature = "traffic_ledger");
    let mut traffic_flush_secs: u64 = 60;
    let mut rest = Vec::new();
    let mut args = std::env::args().skip(1);
    let fail = |msg: String| -> ! {
        eprintln!("{msg}");
        std::process::exit(2);
    };
    let num = |name: &str, v: Option<String>| -> u64 {
        v.as_deref().and_then(|v| v.parse().ok()).unwrap_or_else(|| fail(format!("{name} takes a number")))
    };
    while let Some(a) = args.next() {
        match a.as_str() {
            "--user-routes" => routes_path = args.next(),
            "--user-routes-require" => require = true,
            "--client-stats" => {
                stats_on = match args.next().as_deref() {
                    Some("on") => true,
                    Some("off") => false,
                    _ => fail("--client-stats takes on or off".into()),
                }
            }
            "--client-stats-roles" => {
                stats_roles = args.next().unwrap_or_default().split(',').map(|r| r.trim().to_string()).filter(|r| !r.is_empty()).collect()
            }
            "--client-stats-max-clients" => max_clients = num("--client-stats-max-clients", args.next()).max(1) as usize,
            // It started an embedded engine of its own; the history is
            // kept in the configuration store now.
            "--client-stats-dir" => fail("--client-stats-dir is gone: the history is kept in the configuration store (config_store)".into()),
            "--client-stats-flush-secs" => flush_secs = num("--client-stats-flush-secs", args.next()).max(1),
            "--client-stats-retention-hours" => retention_hours = num("--client-stats-retention-hours", args.next()).max(1),
            "--traffic-ledger" => {
                traffic_on = match args.next().as_deref() {
                    Some("on") => true,
                    Some("off") => false,
                    _ => fail("--traffic-ledger takes on or off".into()),
                }
            }
            "--traffic-flush-secs" => traffic_flush_secs = num("--traffic-flush-secs", args.next()).max(1),
            "--api-operator-database" => operator_database = args.next().unwrap_or_else(|| fail("--api-operator-database takes a name".into())),
            "--api-shard-role" => shard_role = args.next().unwrap_or_else(|| fail("--api-shard-role takes a role".into())),
            _ => rest.push(a),
        }
    }
    let cfg = match rasterizeddb_gateway::config::Config::from_args(rest.into_iter()) {
        Ok(c) => c,
        Err(e) => fail(e.to_string()),
    };
    let mut hooks = rasterizeddb_gateway::hooks::Hooks::default();
    // Per-user routes: from a file, or kept by the configuration API in the
    // configuration store (config_store).
    let routes = if let Some(path) = routes_path {
        let routes = match rasterizeddb_gateway_enterprise::Routes::open(std::path::Path::new(&path), require) {
            Ok(r) => Arc::new(r),
            Err(e) => fail(e),
        };
        watch_routes(routes.clone(), std::path::PathBuf::from(&path));
        Some(routes)
    } else if cfg.config_store.is_some() {
        Some(Arc::new(rasterizeddb_gateway_enterprise::Routes::held(require)))
    } else {
        if require {
            fail("--user-routes-require needs --user-routes FILE or a config_store".into());
        }
        None
    };
    if let Some(r) = &routes {
        hooks.user_routing = r.clone();
        hooks.has_user_routing = true;
    }
    #[cfg(feature = "client_stats")]
    let mut stats_handle = None;
    let mut observers: Vec<Arc<dyn rasterizeddb_gateway::hooks::Observer>> = Vec::new();
    if stats_on {
        // The history, when kept, is in the configuration store
        // (EnterpriseApi::store_ready).
        let o = client_stats(stats_roles, max_clients);
        #[cfg(feature = "client_stats")]
        {
            stats_handle = Some(o.clone());
        }
        observers.push(o);
    }
    // The traffic ledger lives in the configuration store.
    #[cfg(feature = "traffic_ledger")]
    let traffic = match (traffic_on, cfg.config_store.is_some()) {
        (true, true) => {
            let l = Arc::new(rasterizeddb_gateway_enterprise::traffic::Ledger::new(std::time::Duration::from_secs(traffic_flush_secs)));
            observers.push(l.clone());
            Some(l)
        }
        (true, false) => {
            log::warn!("no traffic ledger: it is kept in the configuration store, and this gateway has no config_store");
            None
        }
        _ => None,
    };
    #[cfg(not(feature = "traffic_ledger"))]
    if traffic_on {
        fail("this gateway was built without traffic_ledger".into());
    }
    let _ = traffic_flush_secs;
    hooks.observer = match observers.len() {
        0 => None,
        1 => observers.pop(),
        _ => Some(Arc::new(rasterizeddb_gateway::hooks::Observers(observers))),
    };
    if let Some(routes) = routes.clone().filter(|_| cfg.config_store.is_some()) {
        hooks.api = Some(Arc::new(rasterizeddb_gateway_enterprise::api::EnterpriseApi {
            routes,
            operator_database,
            shard_role,
            #[cfg(feature = "client_stats")]
            stats: stats_handle,
            #[cfg(feature = "client_stats_history")]
            history: stats_on.then(|| (std::time::Duration::from_secs(flush_secs), std::time::Duration::from_secs(retention_hours * 3600))),
            #[cfg(feature = "traffic_ledger")]
            traffic,
            link_compression: hooks.link_compression.clone(),
        }));
    }
    if let Err(e) = rasterizeddb_gateway::run_with(cfg, hooks) {
        eprintln!("rasterizeddb_gateway_enterprise: {e}");
        std::process::exit(1);
    }
}

fn watch_routes(routes: Arc<rasterizeddb_gateway_enterprise::Routes>, path: std::path::PathBuf) {
    std::thread::spawn(move || {
        let stamp = |p: &std::path::Path| std::fs::metadata(p).and_then(|m| m.modified()).ok();
        let mut seen = stamp(&path);
        loop {
            std::thread::sleep(std::time::Duration::from_secs(5));
            let now = stamp(&path);
            if now != seen {
                seen = now;
                match routes.reload() {
                    Ok(()) => log::info!("user routes reloaded from {}", path.display()),
                    Err(e) => log::error!("user routes not reloaded, the old ones stay: {e}"),
                }
            }
        }
    });
}

#[cfg(feature = "client_stats")]
fn client_stats(roles: Vec<String>, max_clients: usize) -> Arc<rasterizeddb_gateway_enterprise::stats::ClientStats> {
    use rasterizeddb_gateway_enterprise::stats::{ClientStats, Settings};
    if roles.is_empty() {
        log::warn!("client statistics are kept, but no role may read them: name some with --client-stats-roles");
    }
    Arc::new(ClientStats::new(Settings { max_clients, roles }))
}

#[cfg(not(feature = "client_stats"))]
fn client_stats(_: Vec<String>, _: usize) -> Arc<dyn rasterizeddb_gateway::hooks::Observer> {
    eprintln!("this gateway was built without client_stats");
    std::process::exit(2);
}
