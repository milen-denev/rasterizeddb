//! RasterizedDB's sharding gateway (docs/gateway.md; sharding-plan.md §4.9).
//!
//! A lean binary between PostgreSQL clients and the shards. It reads a
//! statement's framing, finds its route key without parsing SQL (an explicit
//! key, a Bind parameter, or a literal slot that a shard's classification
//! named once per statement shape), hashes it with `rasterizeddb_router`,
//! and relays the client's bytes to a virtual session on the owning shard.
//! Replies come back as bytes too: no row is decoded and none re-encoded.
//!
//! - **No engine.** No `rasterizeddb_core`: no parser, no catalogue, none of
//!   the engine's statics. Shards classify, execute and enforce ownership,
//!   so the gateway is never trusted for correctness (R1).
//! - **Thread per core.** Each worker is a single-threaded runtime with its
//!   own `SO_REUSEPORT` listener, mux connections, template cache, counters
//!   and buffers. A client stays on one core for life.
//! - **Hooks.** [`run_with`] takes [`hooks::Hooks`], through which a
//!   separately built crate installs per-user shards (G11).

#![forbid(unsafe_code)]

pub mod admin;
mod answers;
#[cfg(feature = "config_api")]
pub mod api;
#[cfg(feature = "config_api")]
pub mod api_sql;
#[cfg(feature = "config_api")]
pub mod forward;
pub mod config;
pub mod conn;
pub mod copysplit;
pub mod core;
pub mod counters;
pub mod drain;
pub mod fanout;
#[cfg(feature = "firewall")]
pub mod firewall;
#[cfg(unix)]
pub mod handover;
pub mod hooks;
pub mod limits;
#[cfg(feature = "config_api")]
pub mod linger;
pub mod login_keys;
pub mod meter;
mod kv;
#[cfg(feature = "native")]
pub mod native;
pub mod notify;
pub mod pg;
pub mod rebalance;
pub mod relay;
pub mod route;
mod route_key;
pub mod schema;
pub mod scram;
pub mod session;
pub mod split;
pub mod state;
#[cfg(test)]
mod test_shard;

use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use rasterizeddb_router::rshard::{Request, Response};
use rasterizeddb_router::shard_map::{BINARY_MAGIC, ShardMap};

use crate::config::{Config, Relay, UserRoutingMode};
use crate::counters::Board;
use crate::drain::{Counted, Stage};
use crate::hooks::Hooks;
use crate::state::{AuthCache, CancelRegistry, MapHolder, Shared, SharedTemplates};

/// `--supports <feature>` as a process's only arguments: the exit code, 0
/// when this build has the feature. `None` for any other arguments. Also what
/// a gateway handing over starts itself for (`handover::START`).
pub fn supports(mut args: impl Iterator<Item = String>) -> Option<i32> {
    let first = args.next()?;
    #[cfg(unix)]
    if first == handover::START {
        return Some(handover::start_and_leave(&args.collect::<Vec<_>>()));
    }
    if first != "--supports" {
        return None;
    }
    let feature = args.next()?;
    if args.next().is_some() {
        return None;
    }
    Some(match feature.as_str() {
        // `handover-link`: the hand-over in which every listener is passed
        // and the old process goes on serving when the new one fails.
        "handover" | "handover-link" if cfg!(unix) => 0,
        // The old process may stay with its sessions (`linger`).
        "handover-linger" if cfg!(all(unix, feature = "config_api")) => 0,
        "check-config" => 0,
        _ => 1,
    })
}

/// Runs the gateway with no hooks installed.
pub fn run(cfg: Config) -> Result<(), String> {
    run_with(cfg, Hooks::default())
}

/// Reads what `cfg` names as a start does (the map, the certificates, the
/// token and salt files), and keeps none of it: what is wrong with them is
/// known before a running gateway gives anything up. `--check-config` does
/// this alone. No map is asked for where the configuration store's settings may
/// name it.
pub fn check_config(cfg: &Config) -> Result<(), String> {
    rastcp::tls::install_default_provider();
    if cfg.map_file.is_some() || cfg.map_from.is_some() || cfg.config_dir.is_none() {
        let (map, epoch_file) = load_map(cfg)?;
        MapHolder::check(&map, epoch_file.as_deref())?;
    }
    #[cfg(feature = "tls")]
    if let (Some(cert), Some(key)) = (&cfg.tls_cert, &cfg.tls_key) {
        rastcp::tls::ReloadingCert::from_files(cert, key).map_err(|e| e.to_string())?;
    }
    #[cfg(feature = "config_api")]
    if let (Some(_), Some(file)) = (cfg.api_listen, &cfg.api_token_file) {
        api::read_token(file)?;
    }
    scram::salt_secret(cfg.login_salt_secret_file.as_deref(), None, 0)?;
    // The certificates of the links to the shards: a client is made, and
    // dials nobody.
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().map_err(|e| e.to_string())?;
    let shared = probe_shared(cfg.clone());
    rt.block_on(async { core::build_client(&shared, "127.0.0.1:1").map(|_| ()) }).map_err(|e| format!("the links to the shards: {e}"))
}

/// Runs the gateway until SIGTERM or SIGINT, then drains (R10).
pub fn run_with(cfg: Config, hooks: Hooks) -> Result<(), String> {
    #[allow(unused_mut)]
    let mut cfg = cfg;
    // Hybrid ML-KEM-768 key exchange first (RDB_TLS_KEY_EXCHANGE).
    rastcp::tls::install_default_provider();
    if cfg.check_only {
        if cfg.user_routing != UserRoutingMode::Off && !hooks.has_user_routing {
            return Err("user_routing needs a build with per-user shards (rasterizeddb_gateway_enterprise); this build has none".into());
        }
        check_config(&cfg)?;
        log::info!("the configuration reads");
        return Ok(());
    }
    // A client holds two descriptors (the connection, and the handle that
    // tells whether it is still there), and a stock unit's soft limit is 1,024.
    if let Some((before, after)) = rastcp::peer::raise_descriptor_limit()
        && before != after
    {
        log::info!("descriptors: soft limit raised from {before} to {after}");
    }
    // The admin endpoint, the configuration API, the native front end and
    // the signal watcher share one small runtime of their own, off the
    // cores' paths.
    let side = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .map_err(|e| e.to_string())?;
    // The front ends that do not run on the cores (KV, the forwards and
    // their TLS) get a runtime of their own as wide as the cores: on the
    // side runtime's one thread they shared a single core between them.
    let fronts = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(cfg.worker_count().max(1))
        .thread_name("gw-front")
        .enable_all()
        .build()
        .map_err(|e| e.to_string())?;
    #[cfg(feature = "config_api")]
    forward::set_runtime(fronts.handle().clone());
    // Started by a running gateway to take over from it (`handover`): its
    // listeners are here already, and its store is asked for before ours
    // is opened.
    #[cfg(unix)]
    let mut incoming = handover::Incoming::from_env()?;
    // What does not load ends this process while the running one has given
    // nothing up.
    #[cfg(unix)]
    if incoming.is_some() {
        check_config(&cfg)?;
    }
    #[cfg(all(unix, feature = "config_api"))]
    if let (Some(i), Some(_)) = (incoming.as_mut(), cfg.config_dir.as_ref()) {
        i.take_store(cfg.handover_store_wait)?;
    }
    // The local configuration store: its settings are applied over the
    // config file's, before anything reads them.
    #[cfg(feature = "config_api")]
    #[cfg_attr(not(unix), allow(unused_mut))]
    let mut store = match cfg.config_dir.clone() {
        Some(dir) => {
            let (db, client) = side.block_on(api::open_store(&dir))?;
            let stored = side.block_on(api::stored_settings(&client))?;
            for (k, v) in &stored {
                cfg.set(k, v).map_err(|e| format!("the configuration store's {k} = {v}: {e}"))?;
            }
            if !stored.is_empty() {
                log::info!("{} setting(s) applied from the configuration store in {}", stored.len(), dir.display());
            }
            if let Some(x) = &hooks.api {
                for sql in x.schema() {
                    side.block_on(client.run(&sql)).map_err(|e| format!("the configuration store: {e}"))?;
                }
                side.block_on(x.load(&client))?;
            }
            let client = Arc::new(client);
            // The firewall's rules, read before any listener accepts; a
            // store that cannot give them leaves it refusing all but
            // loopback (firewall.rs).
            #[cfg(feature = "firewall")]
            {
                if let Err(e) = side.block_on(client.run(firewall::TABLE)) {
                    log::error!("firewall: the configuration store's table: {e}");
                }
                firewall::load_at_start(client.clone(), &side);
            }
            if let Some(x) = &hooks.api {
                x.store_ready(client.clone(), side.handle().clone());
            }
            Some((db, client))
        }
        None => None,
    };
    #[cfg(feature = "config_api")]
    if cfg.api_listen.is_some() && (store.is_none() || cfg.api_token_file.is_none()) {
        return Err("api_listen needs config_dir (the store) and api_token_file (the bearer token)".into());
    }
    #[cfg(not(feature = "config_api"))]
    if cfg.api_listen.is_some() || cfg.config_dir.is_some() {
        return Err("api_listen and config_dir need a build with config_api".into());
    }
    #[cfg(feature = "firewall")]
    match &store {
        None => log::warn!("firewall: no config_dir, so no firewall rule can be set; every address may connect"),
        Some(_) if matches!(cfg.relay, Relay::Tcp(_)) && (firewall::global().is_unavailable() || !firewall::global().rules().is_empty()) => {
            return Err("relay mode cannot enforce the firewall's rules (it reads no login): refused while any rule is set".into());
        }
        Some(_) => {}
    }
    if let Relay::Tcp(addr) = &cfg.relay {
        #[cfg(unix)]
        if incoming.is_some() {
            return Err("relay mode takes no handover: restart it".into());
        }
        return relay::run(&cfg, addr.clone());
    }
    if cfg.user_routing != UserRoutingMode::Off && !hooks.has_user_routing {
        return Err("user_routing needs a build with per-user shards (rasterizeddb_gateway_enterprise); this build has none".into());
    }

    let (map, epoch_file) = load_map(&cfg)?;
    log::info!(
        "cluster {:032x}, map epoch {}, {} shards, digest {:016x}",
        map.cluster_id(),
        map.epoch(),
        map.shards().len(),
        map.digest()
    );
    let workers = cfg.worker_count();
    #[cfg(feature = "tls")]
    let tls = client_tls(&cfg)?;
    hooks.limits.set_defaults(cfg.database_limits());
    hooks.limits.set_shares(limits::Shares {
        messages: cfg.database_large_share(),
        replies: cfg.database_reply_share(),
        kept: cfg.database_session_share(),
    });
    let token_file = cfg.api_token_file.as_deref().filter(|_| cfg.api_listen.is_some());
    let (salt_secret, is_secret) = scram::salt_secret(cfg.login_salt_secret_file.as_deref(), token_file, map.cluster_id())?;
    if !is_secret && cfg.auth == config::AuthMode::Scram && cfg.user_routing != UserRoutingMode::Off {
        log::warn!(
            "login_salt_secret_file is not set: the salts that unknown roles are answered with follow from the cluster's id alone, \
             so whoever knows that id can tell which roles exist. Name a file of random bytes, the same on every gateway of the cluster"
        );
    }
    let shared = Arc::new(Shared {
        map: MapHolder::new(map, epoch_file)?,
        templates: SharedTemplates::new(cfg.template_cache_shared),
        auth: AuthCache::new(Duration::from_secs(cfg.auth_cache_secs)),
        cancels: CancelRegistry::default(),
        board: Board::new(workers),
        hooks,
        schema_epoch: AtomicU64::new(0),
        schemas: Default::default(),
        draining: AtomicBool::new(false),
        drain: Default::default(),
        holds: Default::default(),
        sessions: AtomicUsize::new(0),
        large: pg::LargeMemory::new(cfg.large_memory(), cfg.large_message_wait),
        tagged_txns: AtomicUsize::new(0),
        secret: scram::random_bytes::<32>(),
        salt_secret,
        ended: Default::default(),
        proven: Default::default(),
        logins: Default::default(),
        #[cfg(feature = "native")]
        native_port: Default::default(),
        #[cfg(feature = "tls")]
        tls,
        cfg,
    });

    // Known before anything here answers: until that process is gone, this
    // one's counts are not all there is.
    #[cfg(unix)]
    if let Some(i) = &incoming {
        shared.drain.follows(i.old());
        // It may stay with its sessions: what is changed here from now on is
        // for it too.
        #[cfg(feature = "config_api")]
        if i.may_linger() && !shared.cfg.handover_linger.is_zero() {
            shared.drain.elsewhere.expect(&shared);
        }
    }

    // Every listener is bound before any worker starts, so a bind error is
    // the start's error, not a worker's log line.
    let mut listeners: Vec<Vec<std::net::TcpListener>> = Vec::with_capacity(workers);
    for _ in 0..workers {
        let mut mine = Vec::new();
        for addr in &shared.cfg.listen {
            // The running gateway's own socket when it handed one over: what
            // is queued on it is then accepted here.
            #[cfg(unix)]
            if let Some(l) = incoming.as_mut().and_then(|i| i.listener(*addr)) {
                mine.push(l);
                continue;
            }
            mine.push(bind_reuse_port(*addr).map_err(|e| format!("listen {addr}: {e}"))?);
        }
        listeners.push(mine);
    }
    // More of them than this process has cores: the first core accepts from
    // the rest, or what is queued on them is never served. The same for the
    // native front end's, one per core too. The others wait where their
    // listeners are made (`rastcp::handover`).
    let mut native_more: Vec<std::net::TcpListener> = Vec::new();
    #[cfg(unix)]
    if let Some(i) = incoming.as_mut() {
        let mut others: Vec<std::os::fd::OwnedFd> = Vec::new();
        #[cfg(feature = "native")]
        if let Some(addr) = shared.cfg.native_listen {
            let mut native = i.listeners(addr);
            native_more = native.split_off(native.len().min(workers));
            others.extend(native.into_iter().map(Into::into));
        }
        for (addr, l) in i.rest() {
            if shared.cfg.listen.contains(&addr) {
                listeners[0].push(l);
            } else {
                others.push(l.into());
            }
        }
        rastcp::handover::adopt(others).map_err(|e| format!("handover: {e}"))?;
    }

    let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let (balance, mut inboxes) = Balance::new(workers);
    let mut threads = Vec::new();
    for (id, mine) in listeners.into_iter().enumerate() {
        let shared = shared.clone();
        let stop = stop_rx.clone();
        let (balance, inbox) = (balance.clone(), inboxes.remove(0));
        let native_more = std::mem::take(&mut native_more);
        threads.push(
            std::thread::Builder::new()
                .name(format!("gw-core-{id}"))
                .spawn(move || worker(id, shared, mine, native_more, stop, balance, inbox))
                .map_err(|e| e.to_string())?,
        );
    }

    // The listeners off the cores, to close when this process stops
    // accepting: at a handover the new process has bound its own beside
    // them.
    let mut side_tasks: Vec<tokio::task::AbortHandle> = Vec::new();
    #[cfg_attr(not(feature = "config_api"), allow(unused_mut, unused_variables))]
    let mut api_task: Option<tokio::task::AbortHandle> = None;
    #[cfg(feature = "config_api")]
    if let (Some(addr), Some((_, client))) = (shared.cfg.api_listen, &store) {
        let token = api::read_token(shared.cfg.api_token_file.as_ref().expect("checked above"))?;
        api_task = Some(side.spawn(api::serve(shared.clone(), addr, token, client.clone(), shared.hooks.api.clone())).abort_handle());
    }
    if let Some(addr) = shared.cfg.admin {
        side_tasks.push(side.spawn(admin::serve(shared.clone(), addr)).abort_handle());
    }
    if let Some(addr) = shared.cfg.kv_listen {
        side_tasks.push(fronts.spawn(kv::serve(shared.clone(), addr, shared.cfg.kv_shards.clone())).abort_handle());
    }
    // Before a running gateway is told that this one serves: from then on a
    // signal is for this one.
    let mut signals = side.block_on(async { Signals::new() })?;
    // Taking over from a running gateway: it is told this one serves, and
    // what its extension counts while it drains is kept when it exits.
    #[cfg(unix)]
    if let Some(i) = incoming.take() {
        #[cfg(feature = "config_api")]
        let (linger, told) = {
            let linger = Some((shared.cfg.handover_linger, shared.cfg.handover_linger_spread)).filter(|(time, _)| !time.is_zero());
            let (shared, rt, old) = (shared.clone(), side.handle().clone(), i.old());
            let told = move |after: handover::After| match after {
                handover::After::Lingers(link, said) => {
                    log::info!("handover: the gateway this one took over from keeps the sessions it has");
                    rt.spawn(linger::follow(shared.clone(), link, said, old.clone()));
                }
                handover::After::Drains => shared.drain.elsewhere.apart(),
                handover::After::Counted(state) => {
                    if let Some(x) = shared.hooks.api.clone() {
                        rt.spawn(async move { x.handover_import(state).await });
                    }
                }
            };
            (linger, told)
        };
        #[cfg(not(feature = "config_api"))]
        let (linger, told) = (None, |_: handover::After| {});
        i.ready(linger, told)?;
        log::info!("handover: serving in place of the running gateway");
        // Sockets of addresses this configuration does not have.
        side.spawn(async {
            tokio::time::sleep(Duration::from_secs(20)).await;
            let closed = rastcp::handover::drop_rest();
            if !closed.is_empty() {
                log::info!("handover: no longer listening on {}", closed.join(", "));
            }
        });
    }
    // Set when this process handed over to a new one, or tried to and could
    // not open its store again.
    #[cfg(unix)]
    let mut handed: Option<handover::Handed> = None;
    // The new process was told to stop as soon as it served.
    #[cfg(unix)]
    let mut new_stops = false;
    #[cfg(all(unix, feature = "config_api"))]
    let mut lingering: Option<Arc<linger::Lingering>> = None;
    #[cfg_attr(not(all(unix, feature = "config_api")), allow(unused_mut))]
    let mut failed: Option<String> = None;
    let drained = side.block_on(async {
        loop {
            match signals.next().await {
                Signal::Stop => break,
                #[cfg(unix)]
                Signal::Handover => {
                    log::info!("handover: starting the gateway at this path to take over");
                    let control = Arc::new(handover::Control::default());
                    let refused = match exchange(
                        &shared,
                        &mut signals,
                        &control,
                        #[cfg(feature = "config_api")]
                        &mut api_task,
                        #[cfg(feature = "config_api")]
                        &mut store,
                    )
                    .await
                    {
                        Ok(mut h) if control.stopped() => {
                            // The stop was meant for whoever serves.
                            h.new.signal(rustix::process::Signal::TERM);
                            h.settled();
                            handed = Some(h);
                            new_stops = true;
                            break;
                        }
                        Ok(mut h) => match handover::notify_main_pid(h.pid) {
                            Ok(()) => {
                                log::info!("handover: process {} serves in place of this one", h.pid);
                                h.settled();
                                handed = Some(h);
                                break;
                            }
                            // The service manager would end the new process
                            // with this one.
                            Err(e) => h.undo(e),
                        },
                        Err(r) => r,
                    };
                    let (why, kept) = match refused {
                        handover::Refused::StillServing(e) => (e, Vec::new()),
                        handover::Refused::StoreGone(e, kept) => (e, kept),
                    };
                    if control.stopped() {
                        break;
                    }
                    #[cfg(feature = "config_api")]
                    if store.is_none() && shared.cfg.config_dir.is_some() {
                        match reopen_store(&shared, kept).await {
                            Ok((opened, task)) => (store, api_task) = (Some(opened), task),
                            Err(e) => {
                                log::error!("handover failed ({why}), and the configuration store does not open again: {e}; draining, then exiting for a restart");
                                failed = Some(format!("a handover failed ({why}), and the configuration store did not open again: {e}"));
                                break;
                            }
                        }
                    }
                    #[cfg(not(feature = "config_api"))]
                    drop(kept);
                    log::error!("handover refused, still serving: {why}");
                }
            }
        }
        // The other listeners close now: the new process has its own.
        for t in side_tasks.drain(..).chain(api_task.take()) {
            t.abort();
        }
        #[cfg(feature = "config_api")]
        forward::close_all();
        #[cfg(unix)]
        let new = handed.as_ref().map(|h| h.new.clone());
        #[cfg(unix)]
        let (handed_over, new_ended) = (new.is_some(), move || new.as_ref().is_some_and(|n| n.ended()));
        #[cfg(not(unix))]
        let (handed_over, new_ended) = (false, || false);
        // The sessions open here stay for a while, if the new process says so.
        #[allow(unused_mut)]
        let mut over = None;
        #[cfg(all(unix, feature = "config_api"))]
        if !new_ended()
            && let Some(h) = handed.as_mut().filter(|_| !new_stops)
            && let Some((time, spread)) = h.linger
        {
            match h.link().and_then(|link| linger::linger(&shared, link, time, spread)) {
                Ok(l) => {
                    // Its last counts go another way.
                    h.linger = None;
                    over = stay(&shared, &l, time, &mut signals, &new_ended).await;
                    lingering = Some(l);
                }
                Err(e) => log::warn!("handover: this process does not stay with its sessions ({e})"),
            }
        }
        stop(&shared, &stop_tx, &mut signals, handed_over, new_ended, over).await
    });
    // What an extension keeps in memory (a traffic ledger) written out
    // while the store is still open, within five seconds.
    #[cfg(feature = "config_api")]
    if let (Some(x), Some(_)) = (&shared.hooks.api, &store) {
        side.block_on(async {
            if tokio::time::timeout(Duration::from_secs(5), x.shutdown()).await.is_err() {
                log::warn!("the configuration API's extension did not finish its shutdown within 5 s");
            }
        });
    }
    // Handed over: the store is the new process's, so what the extension
    // counted while this one drained goes to it.
    #[cfg(unix)]
    if let Some(h) = handed {
        #[cfg(feature = "config_api")]
        let state = match &shared.hooks.api {
            Some(x) => side.block_on(async { tokio::time::timeout(Duration::from_secs(5), x.handover_export()).await.unwrap_or_default() }),
            None => Vec::new(),
        };
        #[cfg(not(feature = "config_api"))]
        let state = Vec::new();
        #[cfg(feature = "config_api")]
        let state = match &lingering {
            Some(l) => {
                let _ = side.block_on(async { tokio::time::timeout(Duration::from_secs(5), l.finish(state)).await });
                Vec::new()
            }
            None => state,
        };
        #[cfg(not(feature = "config_api"))]
        let _ = new_stops;
        h.finish(&state);
    }
    // The store is closed whole; nothing else is waited for.
    #[cfg(feature = "config_api")]
    drop(store);
    fronts.shutdown_background();
    side.shutdown_background();
    // Workers stop accepting at the signal; their sessions end with the
    // process past the deadline.
    drop(threads);
    match failed {
        Some(e) => Err(e),
        None => drained,
    }
}

/// The configuration store, open: its engine and a connection to it.
#[cfg(all(unix, feature = "config_api"))]
type Store = (rasterizeddb_embedded::Embedded, Arc<rasterizeddb_client::Client>);

/// Runs `work` to its end. A stop asked for meanwhile ends the new process
/// (`control`), so that nothing here waits for it any longer.
#[cfg(unix)]
async fn unless_stopped<T>(signals: &mut Signals, control: &handover::Control, work: impl std::future::Future<Output = T>) -> T {
    let mut work = std::pin::pin!(work);
    loop {
        tokio::select! {
            biased;
            done = work.as_mut() => return done,
            asked = signals.next(), if !control.stopped() => match asked {
                Signal::Stop => control.stop(),
                Signal::Handover => log::warn!("handover: one is under way"),
            },
        }
    }
}

/// The exchange with a new process ([`handover`]) up to the moment it serves.
/// Takes the API's task and the store out when it closes them.
#[cfg(unix)]
async fn exchange(
    shared: &Arc<Shared>,
    signals: &mut Signals,
    control: &Arc<handover::Control>,
    #[cfg(feature = "config_api")] api_task: &mut Option<tokio::task::AbortHandle>,
    #[cfg(feature = "config_api")] store: &mut Option<Store>,
) -> Result<handover::Handed, handover::Refused> {
    use handover::Refused;
    // One old process at a time: whoever asks a gateway what is left hears
    // of the one before it, and of no other. One that stayed ends now.
    #[cfg(feature = "config_api")]
    if shared.drain.old_process().is_some() {
        log::info!("handover: the process this one took over from ends first");
        shared.drain.elsewhere.leave(Duration::ZERO);
    }
    let until = Instant::now() + shared.cfg.drain + Duration::from_secs(10);
    let alone = async {
        while shared.drain.old_process().is_some() {
            if Instant::now() >= until {
                return false;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        true
    };
    // A stop asked for meanwhile ends the wait: there is nobody to end.
    let alone = tokio::select! {
        alone = unless_stopped(signals, control, alone) => alone,
        _ = control.until_stopped() => false,
    };
    if !alone {
        return Err(Refused::StillServing("the process this one took over from still runs".into()));
    }
    let (clients, c) = (shared.cfg.listen.clone(), control.clone());
    let offered = tokio::task::spawn_blocking(move || handover::offer(&clients, &c));
    let (offer, wants_store) = match unless_stopped(signals, control, offered).await {
        Ok(Ok(o)) => o,
        Ok(Err(e)) => return Err(Refused::StillServing(e)),
        Err(e) => return Err(Refused::StillServing(e.to_string())),
    };
    if !wants_store {
        return offer.without_store();
    }
    // Its API first (it answers from the store), then what the extension
    // holds, then the store itself.
    #[cfg(feature = "config_api")]
    let released = {
        let alive = offer.alive();
        let whole = offer.whole();
        let closing = async {
            if let Some(t) = api_task.take() {
                t.abort();
            }
            // A build that was not given their sockets opens the forwards'
            // ports itself.
            if !whole {
                forward::close_all();
            }
            let left = shared.drain.close_store(Duration::from_secs(10)).await;
            if left > 0 {
                log::warn!("handover: {left} API request(s) still running are not waited for");
            }
            match store.take() {
                Some((db, _client)) => {
                    if let Some(x) = &shared.hooks.api
                        && tokio::time::timeout(Duration::from_secs(5), x.shutdown()).await.is_err()
                    {
                        log::warn!("handover: the configuration API's extension did not finish writing within 5 s");
                    }
                    db.shutdown().await.map_err(|e| format!("closing the configuration store: {e}"))
                }
                None => Ok(()),
            }
        };
        let released = unless_stopped(signals, control, closing).await;
        // Its thread may be writing: off this one.
        let _ = tokio::task::spawn_blocking(move || drop(alive)).await;
        released
    };
    #[cfg(not(feature = "config_api"))]
    let released: Result<(), String> = Ok(());
    let answered = tokio::task::spawn_blocking(move || offer.store_released(released));
    match unless_stopped(signals, control, answered).await {
        Ok(r) => r,
        Err(e) => Err(Refused::StoreGone(e.to_string(), Vec::new())),
    }
}

/// Opens the store again after a new process failed that it was closed for,
/// and the API on it. `kept`: the listening sockets this process had.
#[cfg(all(unix, feature = "config_api"))]
async fn reopen_store(
    shared: &Arc<Shared>,
    kept: Vec<(std::net::SocketAddr, std::os::fd::OwnedFd)>,
) -> Result<(Store, Option<tokio::task::AbortHandle>), String> {
    let dir = shared.cfg.config_dir.clone().ok_or("no config_dir")?;
    let mut tries = 0;
    let (db, client) = loop {
        match api::open_store(&dir).await {
            Ok(open) => break open,
            Err(e) if tries < 5 => {
                tries += 1;
                log::warn!("handover: opening the configuration store again: {e}");
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            Err(e) => return Err(e),
        }
    };
    let client = Arc::new(client);
    #[cfg(feature = "firewall")]
    if firewall::global().is_unavailable()
        && let Err(e) = firewall::load(firewall::global(), &client).await
    {
        log::warn!("firewall: the rules still cannot be read: {e}");
    }
    if let Some(x) = &shared.hooks.api {
        x.store_ready(client.clone(), tokio::runtime::Handle::current());
    }
    shared.drain.reopen_store();
    let mut task = None;
    if let Some(addr) = shared.cfg.api_listen {
        // Its own socket again, with what is queued on it.
        let mine: Vec<_> = kept.into_iter().filter(|(a, _)| *a == addr).map(|(_, fd)| fd).collect();
        if let Err(e) = rastcp::handover::adopt(mine) {
            log::warn!("handover: the API's socket: {e}");
        }
        BIND_AGAIN.store(true, Ordering::Release);
        let token = api::read_token(shared.cfg.api_token_file.as_ref().ok_or("no api_token_file")?)?;
        task = Some(tokio::spawn(api::serve(shared.clone(), addr, token, client.clone(), shared.hooks.api.clone())).abort_handle());
    }
    Ok(((db, client), task))
}

/// Why a drain is cut short.
enum Over {
    /// A stop was asked for (again).
    Asked,
    /// The process this one handed over to ended.
    NewGone,
}

/// A moment's wait, unless something cuts the drain short.
async fn pause(signals: &mut Signals, new_ended: &impl Fn() -> bool) -> Option<Over> {
    tokio::select! {
        _ = tokio::time::sleep(Duration::from_millis(20)) => new_ended().then_some(Over::NewGone),
        asked = signals.next() => matches!(asked, Signal::Stop).then_some(Over::Asked),
    }
}

/// How long connections that have not logged in are waited for.
const LOGINS: Duration = Duration::from_secs(5);

/// Logged in: `sessions` has the logins under way as well.
fn logged_in(shared: &Shared) -> usize {
    shared.sessions.load(Ordering::Acquire).saturating_sub(shared.logins.among_sessions())
}

/// Accepted, or about to be, and not logged in.
fn unfinished(shared: &Shared) -> usize {
    let drain = &shared.drain;
    drain.accept_loops() + drain.accepted_open().saturating_sub(logged_in(shared)) + drain.native_unfinished()
}

/// What a stop waits for. Forwarded connections live long (a consumer, a
/// subscriber) and are cut by any stop: a new process that serves
/// (`handed_over`) gives them their time, a restart does not make everyone
/// else wait for them.
pub(crate) fn open_connections(shared: &Shared, handed_over: bool) -> usize {
    logged_in(shared) + shared.drain.others() + if handed_over { shared.drain.forwarded() } else { 0 }
}

/// Goes on serving what is open here and accepts nothing more ([`linger`]):
/// until nothing is left, or the time is over (or it is told to leave) and the
/// idle sessions have ended one group after the other, or the new process no
/// longer asks. Then, or cut short (`Some`), it is for [`stop`] to end the rest.
#[cfg(all(unix, feature = "config_api"))]
async fn stay(shared: &Shared, lingering: &linger::Lingering, time: Duration, signals: &mut Signals, new_ended: &impl Fn() -> bool) -> Option<Over> {
    let began = Instant::now();
    shared.drain.go(Stage::Closed);
    log::info!("handover: this process keeps the {} connections it has for up to {} s", open_connections(shared, true), time.as_secs());
    let mut leaving: Option<Instant> = None;
    loop {
        if open_connections(shared, true) == 0 && (unfinished(shared) == 0 || began.elapsed() >= LOGINS) {
            return None;
        }
        if lingering.is_lost() {
            log::warn!("handover: the process that serves no longer asks this one; draining");
            return None;
        }
        if let Some(spread) = lingering.leaves() {
            let since = *leaving.get_or_insert_with(|| {
                log::info!("handover: idle sessions end over the next {} s", spread.as_secs());
                lingering.begun();
                Instant::now()
            });
            if since.elapsed() >= spread {
                return None;
            }
            let part = since.elapsed().as_secs_f64() / spread.as_secs_f64();
            shared.drain.leave(1 + (part * drain::GROUPS as f64) as u64);
        }
        match pause(signals, new_ended).await {
            None => {}
            // The service stops: as any stop, with a drain; the next one cuts it.
            Some(Over::Asked) => return None,
            gone => return gone,
        }
    }
}

/// Stops ([`drain`]): nothing more is accepted, what is open ends as it
/// comes to an end, and what is left at the deadline (`drain_secs`), or when
/// a stop is asked for (again), is told and closed. `Err` when the process
/// handed over to ended meanwhile (`new_ended`): then nothing serves until
/// this one is gone too, so it goes at once.
async fn stop(
    shared: &Shared,
    stop_tx: &tokio::sync::watch::Sender<bool>,
    signals: &mut Signals,
    handed_over: bool,
    new_ended: impl Fn() -> bool,
    // Cut short already.
    mut over: Option<Over>,
) -> Result<(), String> {
    let new_ended = &new_ended;
    let drain = &shared.drain;
    let unfinished = || unfinished(shared);
    // A process that stayed with its sessions after a handover to this one goes
    // with it: it is told to drain now, and has the same time.
    #[cfg(feature = "config_api")]
    let another = !handed_over && drain.elsewhere.stays();
    #[cfg(not(feature = "config_api"))]
    let another = false;
    #[cfg(feature = "config_api")]
    if another {
        drain.elsewhere.leave(Duration::ZERO);
    }
    let open = || open_connections(shared, handed_over) + usize::from(another && drain.old_process().is_some());

    let began = Instant::now();
    drain.go(Stage::Closed);
    if handed_over {
        // Whoever was accepted here logs in here.
        while over.is_none() && unfinished() > 0 && began.elapsed() < LOGINS {
            over = pause(signals, new_ended).await;
        }
    }
    log::info!("draining: no new connections; idle sessions close now, the rest when their transaction ends");
    shared.draining.store(true, Ordering::Release);
    drain.go(Stage::Draining);
    let _ = stop_tx.send(true);
    let deadline = Instant::now() + shared.cfg.drain;
    while over.is_none() {
        if open() == 0 && (unfinished() == 0 || began.elapsed() >= LOGINS) {
            return Ok(());
        }
        if Instant::now() >= deadline {
            break;
        }
        over = pause(signals, new_ended).await;
    }
    let left = open();
    match over {
        None => log::warn!("drain deadline passed with {left} connections open; they are closed"),
        Some(Over::Asked) => log::warn!("asked to stop now, with {left} connections open; they are closed"),
        Some(Over::NewGone) => log::error!("handover: the new process ended while this one drained; {left} connections are closed, and this process exits for a restart"),
    }
    drain.go(Stage::Cut);
    let until = Instant::now() + Duration::from_millis(1500);
    while logged_in(shared) + drain.others() > 0 && Instant::now() < until {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    match over {
        Some(Over::NewGone) => Err("the process this one handed over to ended".into()),
        _ => Ok(()),
    }
}

/// What a signal asks for: a stop, or a handover to a new process.
enum Signal {
    Stop,
    #[cfg(unix)]
    Handover,
}

/// The signals this process acts on, from its making to its end: none that
/// comes while another is being answered is lost.
#[cfg(unix)]
struct Signals {
    term: tokio::signal::unix::Signal,
    int: tokio::signal::unix::Signal,
    /// SIGUSR2: hand over to the binary now at this path (`handover`).
    usr2: tokio::signal::unix::Signal,
}

#[cfg(unix)]
impl Signals {
    fn new() -> Result<Signals, String> {
        use tokio::signal::unix::{SignalKind, signal};
        let of = |kind| signal(kind).map_err(|e| format!("signals: {e}"));
        Ok(Signals { term: of(SignalKind::terminate())?, int: of(SignalKind::interrupt())?, usr2: of(SignalKind::user_defined2())? })
    }

    async fn next(&mut self) -> Signal {
        tokio::select! {
            biased;
            _ = self.term.recv() => Signal::Stop,
            _ = self.int.recv() => Signal::Stop,
            _ = self.usr2.recv() => Signal::Handover,
        }
    }
}

#[cfg(windows)]
struct Signals {
    // Ctrl+Break as well as Ctrl+C: Ctrl+Break is the event a process can
    // send to another console process group alone, and the release build's
    // training run (pgo_train) stops the gateway with it.
    brk: tokio::signal::windows::CtrlBreak,
    c: tokio::signal::windows::CtrlC,
}

#[cfg(windows)]
impl Signals {
    fn new() -> Result<Signals, String> {
        use tokio::signal::windows::{ctrl_break, ctrl_c};
        Ok(Signals { brk: ctrl_break().map_err(|e| e.to_string())?, c: ctrl_c().map_err(|e| e.to_string())? })
    }

    async fn next(&mut self) -> Signal {
        tokio::select! {
            _ = self.c.recv() => {}
            _ = self.brk.recv() => {}
        }
        Signal::Stop
    }
}

#[cfg(not(any(unix, windows)))]
struct Signals;

#[cfg(not(any(unix, windows)))]
impl Signals {
    fn new() -> Result<Signals, String> {
        Ok(Signals)
    }

    async fn next(&mut self) -> Signal {
        let _ = tokio::signal::ctrl_c().await;
        Signal::Stop
    }
}

/// A count only its core writes, on a cache line of its own: the other
/// cores read it at each accept, and a shared line would bounce.
#[repr(align(128))]
#[derive(Default)]
struct CoreLoad(AtomicUsize);

/// Connections spread over the cores by how many each holds. `SO_REUSEPORT`
/// picks a core by a hash of the client's address and port, which for a
/// handful of long-lived connections (a client's pool) left some cores
/// idle and one saturated (measured: 48/31/17/3 % of the work for 8
/// connections on 4 cores). The core that accepts keeps a connection unless
/// it holds more than one more than the least loaded one, which gets it
/// instead (the socket moves, nothing else does).
struct Balance {
    load: Vec<CoreLoad>,
    inbox: Vec<tokio::sync::mpsc::UnboundedSender<Accepted>>,
}

/// A connection on its way to its core, counted from its accept on.
type Accepted = (std::net::TcpStream, Counted);

impl Balance {
    fn new(cores: usize) -> (Arc<Balance>, Vec<tokio::sync::mpsc::UnboundedReceiver<Accepted>>) {
        let (inbox, rxs) = (0..cores).map(|_| tokio::sync::mpsc::unbounded_channel()).unzip();
        (Arc::new(Balance { load: (0..cores).map(|_| CoreLoad::default()).collect(), inbox }), rxs)
    }

    /// The core a connection accepted on `me` goes to, its count taken now
    /// (so a burst of accepts does not all pick the same one).
    fn assign(&self, me: usize, balance: bool) -> usize {
        if !balance {
            self.load[me].0.fetch_add(1, Ordering::Relaxed);
            return me;
        }
        let load = |i: usize| self.load[i].0.load(Ordering::Relaxed);
        let (least, least_load) = (0..self.load.len()).map(|i| (i, load(i))).min_by_key(|&(_, l)| l).unwrap_or((me, 0));
        let to = if load(me) > least_load + 1 { least } else { me };
        self.load[to].0.fetch_add(1, Ordering::Relaxed);
        to
    }

    fn done(&self, core: usize) {
        self.load[core].0.fetch_sub(1, Ordering::Relaxed);
    }
}

/// One connection on core `id`, counted there until it ends.
fn serve_here(core: &Rc<core::Core>, balance: &Arc<Balance>, id: usize, stream: tokio::net::TcpStream, open: Counted, stop: tokio::sync::watch::Receiver<bool>) {
    let (core, balance) = (core.clone(), balance.clone());
    tokio::task::spawn_local(async move {
        let _open = open;
        conn::handle(core, stream, stop).await;
        balance.done(id);
    });
}

/// What a core does about once a second. It waits for no shard: whatever
/// asks one has a task of its own, so that one that is down holds up neither
/// the counters nor another shard's links and sessions.
fn each_second(core: &Rc<crate::core::Core>) {
    core.publish();
    // Links with nothing to say are kept open: a transaction may wait on one.
    for link in core.quiet_links() {
        let core = core.clone();
        tokio::task::spawn_local(async move { link.keep_alive(&core).await });
    }
    // Idle shard sessions kept too long are closed, each shard's in turn.
    let mut by_shard: std::collections::HashMap<u32, Vec<_>> = std::collections::HashMap::new();
    for (shard, id, route) in core.expired_idle() {
        by_shard.entry(shard).or_default().push((id, route));
    }
    for (shard, sessions) in by_shard {
        let core = core.clone();
        tokio::task::spawn_local(async move {
            let mut down = false;
            for (id, route) in sessions {
                // A shard that cannot be reached has closed them itself, with
                // the connection they were opened on.
                if !down && let Ok(link) = core.link(shard) {
                    let closed = link.call(&core, &Request::CloseSession { session: id }.encode()).await;
                    down = matches!(closed, Err(crate::core::CallError::Down(_)));
                }
                if let Some(w) = route {
                    w.pool(false);
                }
            }
        });
    }
}

/// One core: its runtime, its listeners and its sessions.
fn worker(
    id: usize,
    shared: Arc<Shared>,
    listeners: Vec<std::net::TcpListener>,
    // Native listeners taken over beyond one per core: the first core's.
    native_more: Vec<std::net::TcpListener>,
    stop: tokio::sync::watch::Receiver<bool>,
    balance: Arc<Balance>,
    mut inbox: tokio::sync::mpsc::UnboundedReceiver<Accepted>,
) {
    let rt = match tokio::runtime::Builder::new_current_thread().enable_all().build() {
        Ok(rt) => rt,
        Err(e) => {
            log::error!("core {id}: {e}");
            return;
        }
    };
    let local = tokio::task::LocalSet::new();
    local.block_on(&rt, async move {
        let core = Rc::new(core::Core::new(id, shared));
        // The native front end on every core, as the PostgreSQL one: its
        // own listener (SO_REUSEPORT), its own links and mux connections, and
        // its sessions never leave the core. On the side runtime it was one
        // thread for every native client. Off unix there is no SO_REUSEPORT
        // to share the port, so the first core alone serves it there.
        #[cfg(feature = "native")]
        if let Some(addr) = core.shared.cfg.native_listen
            && (cfg!(unix) || id == 0)
        {
            for l in std::iter::once(None).chain(native_more.into_iter().map(Some)) {
                let s = core.shared.clone();
                tokio::task::spawn_local(native::serve(s.clone(), addr, l, s.cfg.native_role.clone(), s.cfg.native_database.clone()));
            }
        }
        #[cfg(not(feature = "native"))]
        drop(native_more);
        // The LISTEN hub's poller, on the first core (B4.3).
        if id == 0 {
            let core = core.clone();
            tokio::task::spawn_local(async move {
                let mut cursors = std::collections::HashMap::new();
                let mut tick = tokio::time::interval(Duration::from_millis(100));
                loop {
                    tick.tick().await;
                    notify::poll(&core, &mut cursors).await;
                }
            });
        }
        // A held shard is told that this core sends it nothing more.
        if core.shared.cfg.shard_hold {
            let core = core.clone();
            tokio::task::spawn_local(async move { core.rest_on_holds().await });
        }
        // One deadlock detector per gateway, on its first core (B4.2).
        if id == 0 && core.shared.cfg.two_phase && core.shared.cfg.deadlock_check_ms > 0 {
            let core = core.clone();
            tokio::task::spawn_local(async move {
                let mut tick = tokio::time::interval(Duration::from_millis(core.shared.cfg.deadlock_check_ms));
                loop {
                    tick.tick().await;
                    detect_deadlocks(&core).await;
                }
            });
        }
        // Counters reach the board about once a second (G10).
        {
            let core = core.clone();
            tokio::task::spawn_local(async move {
                let mut tick = tokio::time::interval(Duration::from_secs(1));
                loop {
                    tick.tick().await;
                    each_second(&core);
                }
            });
        }
        let mut accepts = Vec::new();
        // Connections other cores accepted and gave this one.
        {
            // To this process's end: what a core accepted before it stopped
            // accepting is served.
            let (core, balance, stop) = (core.clone(), balance.clone(), stop.clone());
            tokio::task::spawn_local(async move {
                while let Some((s, open)) = inbox.recv().await {
                    match tokio::net::TcpStream::from_std(s) {
                        Ok(stream) => serve_here(&core, &balance, id, stream, open, stop.clone()),
                        Err(e) => {
                            log::warn!("core {id}: a connection handed over: {e}");
                            balance.done(id);
                        }
                    }
                }
            });
        }
        for l in listeners {
            let listener = match tokio::net::TcpListener::from_std(l) {
                Ok(l) => l,
                Err(e) => {
                    log::error!("core {id}: {e}");
                    continue;
                }
            };
            let core = core.clone();
            let balance = balance.clone();
            let stop = stop.clone();
            let accepting = core.shared.drain.accept_loop();
            accepts.push(tokio::task::spawn_local(async move {
                let _accepting = accepting;
                let shared = core.shared.clone();
                let closed = shared.drain.reached(Stage::Closed);
                tokio::pin!(closed);
                loop {
                    tokio::select! {
                        r = listener.accept() => match r {
                            Ok((stream, _)) => {
                                let open = shared.drain.accepted();
                                let to = balance.assign(id, core.shared.cfg.balance_cores);
                                if to == id {
                                    serve_here(&core, &balance, id, stream, open, stop.clone());
                                } else {
                                    // Off this core's reactor, onto the other's.
                                    match stream.into_std() {
                                        Ok(s) => {
                                            if let Err(back) = balance.inbox[to].send((s, open)) {
                                                balance.done(to);
                                                balance.load[id].0.fetch_add(1, Ordering::Relaxed);
                                                let (s, open) = back.0;
                                                match tokio::net::TcpStream::from_std(s) {
                                                    Ok(stream) => serve_here(&core, &balance, id, stream, open, stop.clone()),
                                                    Err(_) => balance.done(id),
                                                }
                                            }
                                        }
                                        Err(e) => {
                                            log::warn!("accept: {e}");
                                            balance.done(to);
                                        }
                                    }
                                }
                            }
                            Err(e) => {
                                // Out of descriptors and the like: back off
                                // rather than spin.
                                log::warn!("accept: {e}");
                                tokio::time::sleep(Duration::from_millis(50)).await;
                            }
                        },
                        _ = &mut closed => break,
                    }
                }
                // The listener closes here: a new process on the same port
                // takes the new connections (R10).
            }));
        }
        for a in accepts {
            let _ = a.await;
        }
        // Keep serving the sessions already open until the process ends.
        std::future::pending::<()>().await;
    });
}

/// This process gave its API's address up for a new process that failed, and
/// binds it again.
static BIND_AGAIN: AtomicBool = AtomicBool::new(false);

/// A listener off the cores (the admin endpoint, the configuration API,
/// KV). In a process taking over from a running gateway the address is
/// that one's until it stops accepting, a moment after this one says it
/// serves: an address in use is tried again for a while before it is an
/// error.
pub(crate) async fn bind_side(addr: std::net::SocketAddr) -> std::io::Result<tokio::net::TcpListener> {
    // Its own socket, where that one passed it on.
    #[cfg(unix)]
    if let Some(l) = rastcp::handover::take_tcp(addr) {
        return tokio::net::TcpListener::from_std(l);
    }
    let taking_over = cfg!(unix) && (std::env::var_os("RDB_GATEWAY_HANDOVER").is_some() || BIND_AGAIN.load(Ordering::Acquire));
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        match tokio::net::TcpListener::bind(addr).await {
            Err(e) if taking_over && e.kind() == std::io::ErrorKind::AddrInUse && Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            other => return other,
        }
    }
}

/// A non-blocking listener with `SO_REUSEPORT`, so every core binds the
/// same port and a new process can bind beside an old one (G2, R10).
fn bind_reuse_port(addr: std::net::SocketAddr) -> std::io::Result<std::net::TcpListener> {
    use socket2::{Domain, Protocol, Socket, Type};
    let socket = Socket::new(Domain::for_address(addr), Type::STREAM, Some(Protocol::TCP))?;
    socket.set_reuse_address(true)?;
    #[cfg(unix)]
    socket.set_reuse_port(true)?;
    socket.set_nonblocking(true)?;
    socket.set_tcp_nodelay(true)?;
    socket.bind(&addr.into())?;
    socket.listen(4096)?;
    Ok(socket.into())
}

/// The map from its file, or fetched from a shard (`map_from`), and the
/// file the highest epoch seen is kept in.
fn load_map(cfg: &Config) -> Result<(ShardMap, Option<String>), String> {
    if let Some(path) = &cfg.map_file {
        let bytes = std::fs::read(path).map_err(|e| format!("{path}: {e}"))?;
        let map = if bytes.starts_with(&BINARY_MAGIC) {
            ShardMap::from_binary(&bytes)?
        } else {
            ShardMap::from_text(std::str::from_utf8(&bytes).map_err(|_| format!("{path} is not UTF-8"))?)?
        };
        return Ok((map, Some(format!("{path}.epoch"))));
    }
    let addr = cfg.map_from.as_deref().ok_or("no map configured")?;
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().map_err(|e| e.to_string())?;
    let shared_cfg = cfg.clone();
    let map = rt.block_on(async move {
        // A throwaway Shared only to build the client with the configured
        // trust and identity.
        let client = {
            let probe = probe_shared(shared_cfg);
            core::build_client(&probe, addr)?
        };
        // `cluster_id` 0: a gateway with no map yet. The shard answers
        // HelloOk and MapFetch only.
        let hello = Request::Hello { cluster_id: 0, gateway: "bootstrap".into(), map_epoch: 0, map_digest: 0 }.encode();
        let said = client.send(&hello).await.map_err(|e| format!("map_from {addr}: {e}"))?;
        let fetch = Request::MapFetch.encode();
        let bytes = client.send(&fetch).await.map_err(|e| format!("map_from {addr}: {e}"))?;
        crate::meter::record_unmetered(hello.len() + fetch.len(), hello.len() + fetch.len(), said.len() + bytes.len(), said.len() + bytes.len());
        client.close().await;
        match Response::decode(&bytes)? {
            Response::MapBytes { map, .. } => ShardMap::from_binary(&map),
            Response::Refused(r) => Err(format!("map_from {addr}: {} {}", r.sqlstate_str(), r.message)),
            other => Err(format!("map_from {addr}: unexpected reply kind {:#04x}", other.kind())),
        }
    })?;
    Ok((map, Some(format!("{}.epoch", cfg.gateway_name))))
}

/// The tests that start an embedded engine (one per process) take turns:
/// held from before the engine starts until after it is dropped.
#[cfg(all(test, any(feature = "firewall", feature = "config_api")))]
pub(crate) static ENGINE_TEST: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn probe_shared(cfg: Config) -> Shared {
    let placeholder = ShardMap::initial(1, vec![rasterizeddb_router::ShardInfo { id: 0, addr: String::new(), standbys: vec![] }])
        .expect("a one-shard map is valid");
    Shared {
        map: MapHolder::new(placeholder, None).expect("no epoch file"),
        templates: SharedTemplates::new(16),
        auth: AuthCache::new(Duration::from_secs(1)),
        cancels: CancelRegistry::default(),
        board: Board::new(1),
        hooks: Hooks::default(),
        schema_epoch: AtomicU64::new(0),
        schemas: Default::default(),
        draining: AtomicBool::new(false),
        drain: Default::default(),
        holds: Default::default(),
        sessions: AtomicUsize::new(0),
        large: pg::LargeMemory::new(cfg.large_memory(), cfg.large_message_wait),
        tagged_txns: AtomicUsize::new(0),
        secret: [0; 32],
        salt_secret: [0; 32],
        ended: Default::default(),
        proven: Default::default(),
        logins: Default::default(),
        #[cfg(feature = "native")]
        native_port: Default::default(),
        #[cfg(feature = "tls")]
        tls: None,
        cfg,
    }
}

#[cfg(feature = "tls")]
fn client_tls(cfg: &Config) -> Result<Option<state::ClientTls>, String> {
    let (Some(cert), Some(key)) = (&cfg.tls_cert, &cfg.tls_key) else { return Ok(None) };
    let reloading = rastcp::tls::ReloadingCert::from_files(cert, key).map_err(|e| e.to_string())?;
    let config = reloading.server_config();
    if !cfg.tls_reload.is_zero() {
        // A renewal (certbot, acme.sh) rewrites the files in place; the
        // next handshake after this notices takes the new pair.
        let (r, every) = (reloading.clone(), cfg.tls_reload);
        std::thread::Builder::new()
            .name("tls-reload".into())
            .spawn(move || {
                loop {
                    std::thread::sleep(every);
                    match r.reload_if_changed() {
                        Ok(true) => log::info!("client TLS: a renewed certificate is in use from now on"),
                        Ok(false) => {}
                        Err(e) => log::warn!("client TLS: the certificate files changed but do not load ({e}); the one in use stays"),
                    }
                }
            })
            .map_err(|e| e.to_string())?;
    }
    Ok(Some(state::ClientTls {
        acceptor: tokio_rustls::TlsAcceptor::from(Arc::new(config)),
        cert: reloading,
    }))
}

/// One round of the cluster's deadlock detection (B4.2): every shard's
/// waits between two-phase transactions put together, each cycle's
/// youngest member ended on every shard (only the one where it waits has
/// anything to end). A shard that cannot answer is left out this round.
async fn detect_deadlocks(core: &Rc<core::Core>) {
    use rasterizeddb_router::rshard::{Request, Response};
    // A cycle this gateway can end has one of its own transactions in it
    // (every gateway runs its own detector): with none open, no shard is
    // asked.
    if core.shared.tagged_txns.load(Ordering::Acquire) == 0 {
        return;
    }
    let shards: Vec<u32> = core.shared.map.get().shards().iter().map(|s| s.id).collect();
    let mut edges = Vec::new();
    for &s in &shards {
        let Ok(link) = core.link(s) else { continue };
        if let Ok(Response::Waits { edges: e }) = link.call(core, &Request::Waits.encode()).await {
            edges.extend(e);
        }
    }
    if edges.len() < 2 {
        return;
    }
    for victim in rasterizeddb_router::deadlock::victims(&edges) {
        log::info!("deadlock across shards: ending {victim}");
        let req = Request::AbortTxn { gid: victim }.encode();
        for &s in &shards {
            if let Ok(link) = core.link(s) {
                let _ = link.call(core, &req).await;
            }
        }
    }
}
