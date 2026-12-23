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
pub mod fanout;
#[cfg(feature = "firewall")]
pub mod firewall;
#[cfg(unix)]
pub mod handover;
pub mod hooks;
pub mod limits;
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
pub mod schema;
pub mod scram;
pub mod session;
pub mod split;
pub mod state;

use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use rasterizeddb_router::rshard::{Request, Response};
use rasterizeddb_router::shard_map::{BINARY_MAGIC, ShardMap};

use crate::config::{Config, Relay, UserRoutingMode};
use crate::counters::Board;
use crate::hooks::Hooks;
use crate::state::{AuthCache, CancelRegistry, MapHolder, Shared, SharedTemplates};

/// `--supports <feature>` as a process's only arguments: the exit code, 0
/// when this build has the feature. `None` for any other arguments.
pub fn supports(mut args: impl Iterator<Item = String>) -> Option<i32> {
    if args.next().as_deref() != Some("--supports") {
        return None;
    }
    let feature = args.next()?;
    if args.next().is_some() {
        return None;
    }
    Some(match feature.as_str() {
        "handover" if cfg!(unix) => 0,
        _ => 1,
    })
}

/// Runs the gateway with no hooks installed.
pub fn run(cfg: Config) -> Result<(), String> {
    run_with(cfg, Hooks::default())
}

/// Runs the gateway until SIGTERM or SIGINT, then drains (R10).
pub fn run_with(cfg: Config, hooks: Hooks) -> Result<(), String> {
    #[allow(unused_mut)]
    let mut cfg = cfg;
    // Hybrid ML-KEM-768 key exchange first (RDB_TLS_KEY_EXCHANGE).
    rastcp::tls::install_default_provider();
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
    #[cfg(all(unix, feature = "config_api"))]
    if let (Some(i), Some(_)) = (incoming.as_mut(), cfg.config_dir.as_ref()) {
        i.take_store()?;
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
    // the rest, or what is queued on them is never served.
    #[cfg(unix)]
    if let Some(i) = incoming.as_mut() {
        for (addr, l) in i.rest() {
            if shared.cfg.listen.contains(&addr) {
                listeners[0].push(l);
            }
        }
    }
    // A second handle on each, for the process that takes over from this
    // one. Dropped when this one stops accepting for any other reason, so
    // nothing queues on a socket no process accepts from.
    #[cfg(unix)]
    let mut to_hand: Vec<(std::net::SocketAddr, std::net::TcpListener)> = Vec::new();
    #[cfg(unix)]
    for mine in &listeners {
        for l in mine {
            if let (Ok(addr), Ok(copy)) = (l.local_addr(), l.try_clone()) {
                to_hand.push((addr, copy));
            }
        }
    }

    let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let (balance, mut inboxes) = Balance::new(workers);
    let mut threads = Vec::new();
    for (id, mine) in listeners.into_iter().enumerate() {
        let shared = shared.clone();
        let stop = stop_rx.clone();
        let (balance, inbox) = (balance.clone(), inboxes.remove(0));
        threads.push(
            std::thread::Builder::new()
                .name(format!("gw-core-{id}"))
                .spawn(move || worker(id, shared, mine, stop, balance, inbox))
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
    // Taking over from a running gateway: it is told this one serves, and
    // what its extension counts while it drains is kept when it exits.
    #[cfg(unix)]
    if let Some(i) = incoming.take() {
        #[cfg(feature = "config_api")]
        let keep = {
            let (x, rt) = (shared.hooks.api.clone(), side.handle().clone());
            move |state: Vec<u8>| {
                if let Some(x) = x {
                    rt.spawn(async move { x.handover_import(state).await });
                }
            }
        };
        #[cfg(not(feature = "config_api"))]
        let keep = |_: Vec<u8>| {};
        i.ready(keep)?;
        log::info!("handover: serving in place of the running gateway, which drains");
    }
    // Set when this process handed over to a new one, or tried to after
    // closing its store.
    #[cfg(unix)]
    let mut handed: Option<handover::Handed> = None;
    let mut store_gone: Option<String> = None;
    side.block_on(async {
        loop {
            match wait_for_signal().await {
                Signal::Stop => break,
                #[cfg(unix)]
                Signal::Handover => {
                    log::info!("handover: starting the gateway at this path to take over");
                    let copies: Vec<_> = to_hand.iter().filter_map(|(a, l)| l.try_clone().ok().map(|l| (*a, l))).collect();
                    let offered = tokio::task::spawn_blocking(move || handover::offer(&copies)).await.unwrap_or_else(|e| Err(e.to_string()));
                    let (offer, wants_store) = match offered {
                        Ok(o) => o,
                        Err(e) => {
                            log::error!("handover refused, still serving: {e}");
                            continue;
                        }
                    };
                    let result = if wants_store {
                        // Its API first (it answers from the store), then
                        // what the extension holds, then the store itself.
                        #[cfg(feature = "config_api")]
                        let released: Result<(), String> = {
                            if let Some(t) = api_task.take() {
                                t.abort();
                            }
                            forward::close_all();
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
                        #[cfg(not(feature = "config_api"))]
                        let released: Result<(), String> = Ok(());
                        tokio::task::spawn_blocking(move || offer.store_released(released))
                            .await
                            .unwrap_or_else(|e| Err(handover::Refused::StoreGone(e.to_string())))
                    } else {
                        offer.without_store()
                    };
                    match result {
                        Ok(h) => {
                            if let Err(e) = handover::notify_main_pid(h.pid) {
                                log::error!("handover: {e}; the service manager may stop the new process when this one exits");
                            }
                            log::info!("handover: process {} serves; this one drains", h.pid);
                            handed = Some(h);
                            break;
                        }
                        Err(handover::Refused::StillServing(e)) => log::error!("handover refused, still serving: {e}"),
                        Err(handover::Refused::StoreGone(e)) => {
                            log::error!("handover failed after the configuration store was closed: {e}; draining, then exiting for a restart");
                            store_gone = Some(e);
                            break;
                        }
                    }
                }
            }
        }
        // The other listeners close now: the new process has its own.
        for t in side_tasks.drain(..).chain(api_task.take()) {
            t.abort();
        }
        #[cfg(unix)]
        to_hand.clear();
        log::info!("draining: no new connections; idle sessions close now, the rest when their transaction ends");
        shared.draining.store(true, Ordering::Release);
        let _ = stop_tx.send(true);
        let deadline = Instant::now() + shared.cfg.drain;
        while shared.sessions.load(Ordering::Acquire) > 0 && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    });
    let left = shared.sessions.load(Ordering::Acquire);
    if left > 0 {
        log::warn!("drain deadline passed with {left} sessions open; they are closed");
    }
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
        h.finish(&state);
    }
    // Workers stop accepting at the signal; their sessions end with the
    // process past the deadline.
    drop(threads);
    match store_gone {
        Some(e) => Err(format!("a handover failed after the configuration store was closed: {e}")),
        None => Ok(()),
    }
}

/// What ends the wait: a stop, or a request to hand over to a new process.
enum Signal {
    Stop,
    #[cfg(unix)]
    Handover,
}

async fn wait_for_signal() -> Signal {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let (Ok(mut term), Ok(mut int)) = (signal(SignalKind::terminate()), signal(SignalKind::interrupt())) else {
            let _ = tokio::signal::ctrl_c().await;
            return Signal::Stop;
        };
        // SIGUSR2: hand over to the binary now at this path (`handover`).
        let Ok(mut usr2) = signal(SignalKind::user_defined2()) else {
            tokio::select! {
                _ = term.recv() => {}
                _ = int.recv() => {}
            }
            return Signal::Stop;
        };
        tokio::select! {
            _ = term.recv() => Signal::Stop,
            _ = int.recv() => Signal::Stop,
            _ = usr2.recv() => Signal::Handover,
        }
    }
    // Ctrl+Break as well as Ctrl+C: Ctrl+Break is the event a process can
    // send to another console process group alone, and the release build's
    // training run (pgo_train) stops the gateway with it.
    #[cfg(windows)]
    {
        let Ok(mut brk) = tokio::signal::windows::ctrl_break() else {
            let _ = tokio::signal::ctrl_c().await;
            return Signal::Stop;
        };
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = brk.recv() => {}
        }
        Signal::Stop
    }
    #[cfg(not(any(unix, windows)))]
    {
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
    inbox: Vec<tokio::sync::mpsc::UnboundedSender<std::net::TcpStream>>,
}

impl Balance {
    fn new(cores: usize) -> (Arc<Balance>, Vec<tokio::sync::mpsc::UnboundedReceiver<std::net::TcpStream>>) {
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
fn serve_here(core: &Rc<core::Core>, balance: &Arc<Balance>, id: usize, stream: tokio::net::TcpStream, stop: tokio::sync::watch::Receiver<bool>) {
    let (core, balance) = (core.clone(), balance.clone());
    tokio::task::spawn_local(async move {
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
    stop: tokio::sync::watch::Receiver<bool>,
    balance: Arc<Balance>,
    mut inbox: tokio::sync::mpsc::UnboundedReceiver<std::net::TcpStream>,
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
            let s = core.shared.clone();
            tokio::task::spawn_local(native::serve(s.clone(), addr, s.cfg.native_role.clone(), s.cfg.native_database.clone()));
        }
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
            let (core, balance, mut stop) = (core.clone(), balance.clone(), stop.clone());
            accepts.push(tokio::task::spawn_local(async move {
                loop {
                    tokio::select! {
                        s = inbox.recv() => match s.map(tokio::net::TcpStream::from_std) {
                            Some(Ok(stream)) => serve_here(&core, &balance, id, stream, stop.clone()),
                            Some(Err(e)) => {
                                log::warn!("core {id}: a connection handed over: {e}");
                                balance.done(id);
                            }
                            None => break,
                        },
                        _ = stop.changed() => break,
                    }
                }
            }));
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
            let mut stop = stop.clone();
            accepts.push(tokio::task::spawn_local(async move {
                loop {
                    tokio::select! {
                        r = listener.accept() => match r {
                            Ok((stream, _)) => {
                                let to = balance.assign(id, core.shared.cfg.balance_cores);
                                if to == id {
                                    serve_here(&core, &balance, id, stream, stop.clone());
                                } else {
                                    // Off this core's reactor, onto the other's.
                                    match stream.into_std() {
                                        Ok(s) => {
                                            if let Err(back) = balance.inbox[to].send(s) {
                                                balance.done(to);
                                                balance.load[id].0.fetch_add(1, Ordering::Relaxed);
                                                match tokio::net::TcpStream::from_std(back.0) {
                                                    Ok(stream) => serve_here(&core, &balance, id, stream, stop.clone()),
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
                        _ = stop.changed() => break,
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

/// A listener off the cores (the admin endpoint, the configuration API,
/// KV). In a process taking over from a running gateway the address is
/// that one's until it stops accepting, a moment after this one says it
/// serves: an address in use is tried again for a while before it is an
/// error.
pub(crate) async fn bind_side(addr: std::net::SocketAddr) -> std::io::Result<tokio::net::TcpListener> {
    let taking_over = cfg!(unix) && std::env::var_os("RDB_GATEWAY_HANDOVER").is_some();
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
#[cfg(all(test, feature = "config_api"))]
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
