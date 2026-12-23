//! Process-level shutdown: turning a termination signal into an orderly stop.
//!
//! Without this the server dies mid-connection, which leaves peers stuck in
//! `CLOSE_WAIT`, the listening port in `TIME_WAIT`, and any un-checkpointed
//! WAL records waiting for the next start-up to replay.

use log::{error, info, warn};

/// Resolves on Ctrl+C, and on SIGTERM where the platform has it, so a `kill`
/// from a service manager drains the same way an interactive Ctrl+C does.
/// On Windows it also resolves on Ctrl+Break: unlike Ctrl+C, that event can
/// be sent to one process group (`GenerateConsoleCtrlEvent`), so a supervisor
/// that started the server in its own group can stop just the server.
pub async fn termination_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};

        let mut sigterm = match signal(SignalKind::terminate()) {
            Ok(sigterm) => sigterm,
            Err(e) => {
                error!("Could not install SIGTERM handler ({e}); watching Ctrl+C only");
                let _ = tokio::signal::ctrl_c().await;
                return;
            }
        };

        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = sigterm.recv() => {}
        }
    }

    #[cfg(windows)]
    {
        match tokio::signal::windows::ctrl_break() {
            Ok(mut ctrl_break) => {
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => {}
                    _ = ctrl_break.recv() => {}
                }
            }
            Err(e) => {
                error!("Could not install the Ctrl+Break handler ({e}); watching Ctrl+C only");
                let _ = tokio::signal::ctrl_c().await;
            }
        }
    }

    #[cfg(not(any(unix, windows)))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

/// Set once the process has begun to stop, for good or for the process that
/// takes its place ([`crate::handover`]).
static STOPPING: std::sync::LazyLock<tokio::sync::watch::Sender<bool>> = std::sync::LazyLock::new(|| tokio::sync::watch::channel(false).0);
/// When the drains of a handover end: one deadline for every listener.
static DRAIN_UNTIL: std::sync::OnceLock<std::time::Instant> = std::sync::OnceLock::new();

/// Begins the stop. `drain`: how long the sessions have, when it is not
/// each listener's own grace.
///
/// Returns whether this call began it; one already begun goes on as it was.
pub fn begin(drain: Option<std::time::Duration>) -> bool {
    STOPPING.send_if_modified(|stopping| {
        if *stopping {
            return false;
        }
        if let Some(d) = drain {
            let _ = DRAIN_UNTIL.set(std::time::Instant::now() + d);
        }
        *stopping = true;
        true
    })
}

/// Set at the first stop signal, before the stop begins.
static LEAVING: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
/// `--stop-delay-secs`.
static STOP_DELAY_SECS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// How long after the stop signal this process serves on, while `/readyz`
/// says 503: the time a load balancer takes to notice.
pub fn set_stop_delay(secs: u64) {
    STOP_DELAY_SECS.store(secs, std::sync::atomic::Ordering::Release);
}

/// Whether this process was told to stop, whether or not it has begun to.
pub fn leaving() -> bool {
    LEAVING.load(std::sync::atomic::Ordering::Acquire) || is_stopping()
}

/// The stop signal came: serves on for the stop delay. A second signal ends
/// the wait.
async fn stop_delay() {
    let first = !LEAVING.swap(true, std::sync::atomic::Ordering::AcqRel);
    let secs = STOP_DELAY_SECS.load(std::sync::atomic::Ordering::Acquire);
    if secs == 0 {
        return;
    }
    if first {
        eprintln!("told to stop: not ready from now on, stopping in {secs} s");
    }
    tokio::select! {
        _ = tokio::time::sleep(std::time::Duration::from_secs(secs)) => {}
        _ = termination_signal() => {}
        _ = stopping() => {}
    }
}

pub fn is_stopping() -> bool {
    *STOPPING.borrow()
}

/// Resolves once the process has begun to stop: every accept loop ends then,
/// so a connection that comes later waits in the socket's queue for the
/// process that has it next instead of being cut by this one's end.
pub async fn stopping() {
    let _ = STOPPING.subscribe().wait_for(|s| *s).await;
}

/// How long a listener's sessions have to end: `usual`, or in a handover
/// what is left until its deadline.
pub fn drain_grace(usual: std::time::Duration) -> std::time::Duration {
    match DRAIN_UNTIL.get() {
        Some(until) => until.saturating_duration_since(std::time::Instant::now()),
        None => usual,
    }
}

static SIGNAL_HOOKS: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(true);

/// Whether the engine may take the process's termination signals
/// ([`on_termination`]): on by default, as the server binary wants. An
/// embedding process turns it off before it starts an engine, so that nothing
/// the engine starts later (a replication listener brought up by
/// `REPLICATION ENABLE`, say) installs a Ctrl+C handler in the host or exits
/// it on a second Ctrl+C. The engine then stops when its host stops it.
pub fn set_signal_hooks(on: bool) {
    SIGNAL_HOOKS.store(on, std::sync::atomic::Ordering::Release);
}

/// Whether [`on_termination`] installs anything ([`set_signal_hooks`]).
pub fn signal_hooks() -> bool {
    SIGNAL_HOOKS.load(std::sync::atomic::Ordering::Acquire)
}

/// Runs `on_signal` when the first termination signal arrives, then exits the
/// process on the second one.
///
/// The escape hatch matters: installing a handler takes Ctrl+C away from the
/// default kill behaviour, so without it an operator whose drain is wedged has
/// no way out short of `kill -9`.
///
/// Does nothing in a process that turned the hooks off
/// ([`set_signal_hooks`]): an application embedding the engine owns its own
/// Ctrl+C and SIGTERM.
pub fn on_termination<F>(on_signal: F)
where
    F: FnOnce() + Send + 'static,
{
    if !SIGNAL_HOOKS.load(std::sync::atomic::Ordering::Acquire) {
        return;
    }
    tokio::spawn(async move {
        tokio::select! {
            _ = termination_signal() => stop_delay().await,
            _ = stopping() => {}
        }
        begin(None);
        info!("Stopping, draining before exit");
        on_signal();

        // A drain that does not end is reported while it waits, naming the
        // statements it waits on: a service manager kills the process at its
        // stop timeout (60 s in the cloud units), and a statement that held
        // everything up was otherwise gone without a word.
        let report = async {
            let mut waited = 0u64;
            loop {
                tokio::time::sleep(std::time::Duration::from_secs(15)).await;
                waited += 15;
                let running = crate::core::cancel::running_lines();
                if running.is_empty() {
                    warn!("Shutdown still draining after {waited} s; no statement is running");
                }
                for line in running {
                    warn!("Shutdown still draining after {waited} s, waiting on: {line}");
                }
            }
        };
        tokio::pin!(report);
        if crate::handover::handing_over() {
            // The first signal of a handover ends the process that was to
            // take over: this one goes on closing, and nothing follows it.
            // One that came just before the handover began, or within the
            // stop delay, was that signal.
            if !LEAVING.load(std::sync::atomic::Ordering::Acquire) {
                tokio::select! {
                    _ = termination_signal() => {}
                    _ = &mut report => {}
                }
            }
            let _ = tokio::task::spawn_blocking(crate::handover::cancel).await;
        }
        tokio::select! {
            _ = termination_signal() => {}
            _ = &mut report => {}
        }
        warn!("Second termination signal received, exiting immediately");
        crate::handover::end_started();
        std::process::exit(130);
    });
}

/// Shutdown's clean point (docs/persistent-indexes.md §3 Shutdown, slice
/// B13): every database's file sets sealed, after the listener has drained
/// and ended its sessions and before [`finalize`]. Each database stops its
/// own background writers first. One deadline,
/// `index_snapshot.shutdown_deadline`, covers them all; what it leaves
/// rebuilds after the restart.
pub async fn seal_all(catalog: &crate::core::database::catalog::DatabaseCatalog) {
    use crate::core::index_store::seal::settings;
    let deadline = tokio::time::Instant::now() + settings::shutdown_deadline();
    for database in catalog.all() {
        let left = deadline.saturating_duration_since(tokio::time::Instant::now());
        let report = database.seal_for_shutdown(left).await;
        let clean = report.sealed.iter().filter(|s| s.outcome.is_clean()).count();
        info!(
            "Index snapshots of database {}: {} of {} file sets clean, {} skipped by the deadline",
            database.name,
            clean,
            report.sealed.len() + report.skipped.len(),
            report.skipped.len()
        );
        for s in report.sealed.iter().filter(|s| !s.outcome.is_clean()) {
            warn!("Index snapshot of {} at shutdown: {}", s.name, s.outcome.describe());
        }
    }
}

/// Last step before the process leaves: flush everything the WAL still owns.
///
/// Skipping this is not corruption - recovery replays the log on the next
/// start - but it makes that start-up slower for no reason.
pub fn finalize() {
    // Before the WAL: a store saving on exit writes its own file, and should
    // not find the process already half gone.
    #[cfg(feature = "kv_cache")]
    crate::core::kv_cache::save_all_on_exit();
    #[cfg(feature = "broker")]
    crate::core::broker::shutdown_all();
    // No statement needs its JavaScript any more.
    crate::core::js::stop();
    match crate::core::wal::checkpoint_all() {
        Ok(()) => info!("WAL checkpointed on shutdown"),
        Err(e) => error!("WAL checkpoint failed during shutdown: {e}"),
    }
}
