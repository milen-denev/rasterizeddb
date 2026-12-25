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
    begin_with(drain, || {})
}

/// [`begin`], with `first` done just before anyone hears of the stop, and only
/// when this call is the one that begins it. `first` must not ask about the
/// stop.
pub fn begin_with(drain: Option<std::time::Duration>, first: impl FnOnce()) -> bool {
    STOPPING.send_if_modified(|stopping| {
        if *stopping {
            return false;
        }
        if let Some(d) = drain {
            let _ = DRAIN_UNTIL.set(std::time::Instant::now() + d);
        }
        // Counted from here, after the stop delay and never again: a handover
        // that finds a stop under way must not lengthen it.
        arm_stop_deadline(drain);
        first();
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

/// A background task's pause between two pieces of work. It gives its thread
/// back first. After `block_in_place` a task runs on beside the runtime's own
/// workers, which a stop does not wait for, and asking for a timer once the
/// runtime has ended is a panic. A runtime that has ended drops the task at
/// the yield; one that has not keeps its timers until the task gives way.
pub(crate) async fn pause(length: std::time::Duration) {
    tokio::task::yield_now().await;
    tokio::time::sleep(length).await;
}

/// Resolves once the process has begun to stop: every accept loop ends then,
/// so a connection that comes later waits in the socket's queue for the
/// process that has it next instead of being cut by this one's end.
pub async fn stopping() {
    let _ = STOPPING.subscribe().wait_for(|s| *s).await;
}

/// `--stop-deadline-secs`; 0 is none, and what a process that embeds the
/// engine has: its host goes on after a stop.
static STOP_DEADLINE_SECS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
/// When all of the stop under way is to be done.
static STOP_UNTIL: std::sync::Mutex<Option<std::time::Instant>> = std::sync::Mutex::new(None);

/// One deadline for the whole stop: ending the sessions, the index snapshots,
/// the last upload and the checkpoint share it, so that a service manager's
/// stop timeout is never what ends them. What does not fit is left out and
/// logged; the next start makes up for it. 0: each part has only its own
/// limit.
pub fn set_stop_deadline(secs: u64) {
    STOP_DEADLINE_SECS.store(secs, std::sync::atomic::Ordering::Release);
}

fn stop_limit() -> Option<std::time::Duration> {
    match STOP_DEADLINE_SECS.load(std::sync::atomic::Ordering::Acquire) {
        0 => None,
        secs => Some(std::time::Duration::from_secs(secs)),
    }
}

/// The stop begins: its deadline counts from now, in a handover from the end
/// of the time its sessions were given, which no service manager cuts.
fn arm_stop_deadline(drain: Option<std::time::Duration>) {
    let Some(limit) = stop_limit() else { return };
    let mut until = STOP_UNTIL.lock().unwrap_or_else(|e| e.into_inner());
    if until.is_none() {
        *until = Some(std::time::Instant::now() + drain.unwrap_or_default() + limit);
    }
}

/// A termination signal during a handover: a service manager counts from
/// here.
fn stop_deadline_from_now() {
    let Some(limit) = stop_limit() else { return };
    let new = std::time::Instant::now() + limit;
    let mut until = STOP_UNTIL.lock().unwrap_or_else(|e| e.into_inner());
    *until = Some(until.map_or(new, |u| u.min(new)));
}

/// When all of the stop is to be done, once it has begun.
pub fn stop_deadline() -> Option<std::time::Instant> {
    *STOP_UNTIL.lock().unwrap_or_else(|e| e.into_inner())
}

/// How long one part of the stop may take: `usual`, or less, so that
/// `leave` percent of the whole deadline stay for the parts after it.
pub fn share_of_stop(usual: std::time::Duration, leave: u32) -> std::time::Duration {
    match (stop_deadline(), stop_limit()) {
        (Some(until), Some(limit)) => share(usual, until.saturating_duration_since(std::time::Instant::now()), limit, leave),
        _ => usual,
    }
}

fn share(usual: std::time::Duration, left: std::time::Duration, limit: std::time::Duration, leave: u32) -> std::time::Duration {
    usual.min(left.saturating_sub(limit * leave / 100))
}

/// How long a listener's sessions have to end: `usual`, or in a handover
/// what is left until its deadline.
pub fn drain_grace(usual: std::time::Duration) -> std::time::Duration {
    match DRAIN_UNTIL.get() {
        Some(until) => until.saturating_duration_since(std::time::Instant::now()),
        None => share_of_stop(usual, 50),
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
            // First: a signal that came as a handover began must not go
            // unseen with the wait for it.
            biased;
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
            stop_deadline_from_now();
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
/// and ended its sessions and before [`finalize`]. All databases stop their
/// own background writers first; then their file sets are sealed together,
/// several at once whichever database they are of
/// (`index_checkpoint::seal_stopped`). One deadline,
/// `index_snapshot.shutdown_deadline` or what [`set_stop_deadline`] leaves for
/// it, covers them all; what it leaves out rebuilds after the restart.
pub async fn seal_all(catalog: &crate::core::database::catalog::DatabaseCatalog) {
    use crate::core::index_store::seal::settings;
    // A last upload follows, unless another process does.
    let leave = if last_upload_follows() { 30 } else { 10 };
    let until = tokio::time::Instant::now() + share_of_stop(settings::shutdown_deadline(), leave);
    let databases = catalog.all();
    let mut targets = Vec::with_capacity(databases.len());
    for database in &databases {
        // Before its replication is turned off and its tables are sealed: it
        // asks for the one and writes to the other.
        crate::core::rql::sequence_catalog::record_exact(database, until).await;
        targets.push(database.stop_for_shutdown(until).await);
    }
    let reports = crate::core::database::index_checkpoint::seal_stopped(targets, until).await;
    for (database, report) in databases.iter().zip(reports) {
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
        if !report.skipped.is_empty() {
            const SHOWN: usize = 10;
            let names = report.skipped[..report.skipped.len().min(SHOWN)].join(", ");
            warn!(
                "Database {}: no time for the index snapshots of {} table(s), rebuilt at the next start: {names}{}",
                database.name,
                report.skipped.len(),
                if report.skipped.len() > SHOWN { ", ..." } else { "" }
            );
        }
    }
}

/// Before a Raft member that stops hands the lead over: where its sequences
/// are, for the next leader to go on without a gap
/// (`sequence_catalog::record_exact_as_leader`). The databases side by side,
/// for five seconds at most: without a quorum none of it can be written.
#[cfg(feature = "sharding_raft")]
pub async fn record_before_step_down(catalog: &crate::core::database::catalog::DatabaseCatalog) {
    let until = tokio::time::Instant::now() + share_of_stop(std::time::Duration::from_secs(5), 60);
    let databases = catalog.all();
    futures::future::join_all(
        databases.iter().map(|database| crate::core::rql::sequence_catalog::record_exact_as_leader(database, until)),
    )
    .await;
}

/// Whether the stop waits for the last upload of the log: not when a new
/// process follows, which ships what is staged.
fn last_upload_follows() -> bool {
    #[cfg(feature = "s3_backup")]
    {
        crate::core::backup::service().is_some() && !crate::handover::followed()
    }
    #[cfg(not(feature = "s3_backup"))]
    {
        false
    }
}

/// The last commits to the bucket, waited for: the flush the signal started
/// is a task the runtime's end would cancel. 30 s at most, within
/// [`set_stop_deadline`], and not at all in a handover: the sessions waiting
/// for the new process would wait for a bucket.
#[cfg(feature = "s3_backup")]
pub async fn last_upload() {
    if !last_upload_follows() {
        return;
    }
    if let Some(service) = crate::core::backup::service() {
        service.finish_on_shutdown(share_of_stop(std::time::Duration::from_secs(30), 10)).await;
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
    #[cfg(any(feature = "kv_cache", feature = "query_stats"))]
    crate::core::warm_file::write_all_at_stop();
    #[cfg(feature = "broker")]
    crate::core::broker::shutdown_all();
    // No statement needs its JavaScript any more.
    crate::core::js::stop();
    match crate::core::wal::checkpoint_all_until(stop_deadline()) {
        Ok(0) => info!("WAL checkpointed on shutdown"),
        Ok(left) => warn!("No time to checkpoint {left} log(s) on shutdown; the next start replays them"),
        Err(e) => error!("WAL checkpoint failed during shutdown: {e}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    /// A part of the stop takes its usual time while there is enough, and
    /// leaves the rest their share when there is not.
    #[test]
    fn the_parts_of_a_stop_share_its_deadline() {
        let s = Duration::from_secs;
        assert_eq!(share(s(10), s(50), s(50), 50), s(10));
        assert_eq!(share(s(120), s(40), s(50), 10), s(35));
        assert_eq!(share(s(120), s(40), s(50), 30), s(25));
        assert_eq!(share(s(30), s(4), s(50), 10), s(0));
        assert_eq!(share(s(10), s(10), s(10), 50), s(5));
        assert_eq!(share(s(10), s(0), s(50), 0), s(0));
    }

    /// A task still at work when its runtime ends is dropped at its next
    /// pause. It asked the ended runtime for a timer, which panicked.
    ///
    /// Mutation: `pause` without the yield fails the last assert.
    #[test]
    fn a_task_that_outlives_its_runtime_ends_at_its_pause() {
        let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
        let (started, has_started) = std::sync::mpsc::channel();
        let (go, may_go) = std::sync::mpsc::channel::<()>();
        let task = runtime.spawn(async move {
            tokio::task::block_in_place(|| {
                started.send(()).unwrap();
                let _ = may_go.recv();
            });
            pause(Duration::from_millis(1)).await;
        });
        has_started.recv().unwrap();
        // Waits for the workers to end, and gives up on the task.
        runtime.shutdown_timeout(Duration::from_millis(500));
        go.send(()).unwrap();
        let ended = futures::executor::block_on(task).expect_err("the task ran on in a runtime that had ended");
        assert!(ended.is_cancelled(), "{ended}");
    }

    /// Without `--stop-deadline-secs`, as in a process that embeds the
    /// engine, nothing is cut and no deadline is set by a stop.
    #[test]
    fn without_a_stop_deadline_nothing_is_cut() {
        arm_stop_deadline(None);
        assert_eq!(stop_deadline(), None);
        assert_eq!(share_of_stop(Duration::from_secs(120), 50), Duration::from_secs(120));
    }
}
