//! Keeps the server's sockets and timers answered while statements compute.
//!
//! One worker of the runtime waits for the sockets (it holds the I/O
//! driver) and the other idle ones sleep on a condition variable. When what
//! that worker was woken for is a statement that computes for a second
//! without a pause, nobody waits for the sockets for that second: the
//! sleeping workers are woken by work, and the work is what they would have
//! learned of from the sockets. One customer's statement then held up every
//! connection of a server whose other cores were idle.
//!
//! So a thread of its own, which no statement can hold up, looks at the
//! workers a few times per hundredth of a second. While one of them has been
//! busy with the same task for [`STUCK`] and another sleeps, it gives the
//! runtime an empty task: the sleeper wakes, runs it, finds nothing more and
//! goes back to sleep the way a worker does, by taking the driver if it is
//! free. (tokio's `enable_eager_driver_handoff` does this inside the
//! runtime, for builds with `tokio_unstable` only.)
//!
//! With every worker held there is no sleeper to wake. The statements that
//! have run longest are then asked to hand their worker's queue to another
//! thread at their next look at their cancel signal
//! ([`crate::core::cancel::ask_to_step_aside`]), so that a cancel request,
//! a login, another customer's statement find a worker. `statement_timeout`
//! needs none of this: a statement reads the clock itself.
//!
//! Nothing here touches a statement's path: the counters read are the ones
//! the runtime keeps anyway. The thread wakes for as long as the server
//! runs, and with every worker busy the server uses more threads than it was
//! given, so it runs where customers share the server (a tenancy policy is
//! installed). `RDB_RUNTIME_PULSE=1` starts it on any server, `=0` on none.

use std::time::{Duration, Instant};

/// A worker busy with one task for this long is taken to be held by it.
const STUCK: Duration = Duration::from_millis(20);

/// With every worker held for this long, statements are asked to step aside.
const HELD_UP: Duration = Duration::from_millis(100);

/// Between two looks while no worker is held, and while one is.
const REST: Duration = Duration::from_millis(10);
const KICK: Duration = Duration::from_millis(5);

/// What a look at the workers calls for.
#[derive(Debug, PartialEq, Eq, Clone, Copy)]
enum Need {
    Nothing,
    /// A worker is held and another sleeps: wake one.
    Wake,
    /// Every worker has been held for [`HELD_UP`].
    StepAside,
}

/// One worker as the last look found it.
#[derive(Clone, Copy)]
struct Seen {
    /// Times it went to sleep or woke (odd: it sleeps), and its time at work
    /// as the runtime last added it up: neither moves while one task holds it.
    mark: (u64, Duration),
    since: Instant,
}

struct Workers(Vec<Seen>);

impl Workers {
    fn new(count: usize, now: Instant) -> Self {
        Workers(vec![Seen { mark: (0, Duration::ZERO), since: now }; count])
    }

    fn look(&mut self, now: Instant, mark: impl Fn(usize) -> (u64, Duration)) -> Need {
        let (mut asleep, mut held, mut held_up) = (0usize, 0usize, 0usize);
        for (i, seen) in self.0.iter_mut().enumerate() {
            let mark = mark(i);
            if seen.mark != mark {
                *seen = Seen { mark, since: now };
            }
            let still = now.saturating_duration_since(seen.since);
            if mark.0 % 2 == 1 {
                asleep += 1;
            } else if still >= STUCK {
                held += 1;
                held_up += usize::from(still >= HELD_UP);
            }
        }
        if held > 0 && asleep > 0 {
            return Need::Wake;
        }
        if held_up > 0 && held_up == self.0.len() {
            // Asked once per span: the ones asked need a moment to look.
            self.0.iter_mut().for_each(|seen| seen.since = now);
            return Need::StepAside;
        }
        Need::Nothing
    }
}

/// Whether the thread is to run: what `RDB_RUNTIME_PULSE` says, and else
/// whether customers share the server.
fn wanted(setting: Option<&str>, shared: bool) -> bool {
    match setting {
        Some("0") => false,
        Some("1") => true,
        _ => shared,
    }
}

/// Starts the thread for the runtime this is called on, once per process,
/// where it is [`wanted`]. Called after the policy is installed.
pub fn start() {
    static STARTED: std::sync::Once = std::sync::Once::new();
    let setting = std::env::var("RDB_RUNTIME_PULSE").ok();
    if !wanted(setting.as_deref(), crate::core::policy_hooks::installed()) {
        return;
    }
    let Ok(runtime) = tokio::runtime::Handle::try_current() else { return };
    STARTED.call_once(|| {
        let _ = std::thread::Builder::new().name("rdb-pulse".into()).spawn(move || watch(runtime, || true));
    });
}

fn watch(runtime: tokio::runtime::Handle, go_on: impl Fn() -> bool) {
    let metrics = runtime.metrics();
    let mut workers = Workers::new(metrics.num_workers(), Instant::now());
    while go_on() {
        let need = workers.look(Instant::now(), |i| {
            (metrics.worker_park_unpark_count(i), metrics.worker_total_busy_duration(i))
        });
        match need {
            Need::Nothing => {}
            Need::Wake => drop(runtime.spawn(async {})),
            Need::StepAside => crate::core::cancel::ask_to_step_aside(HELD_UP),
        }
        std::thread::sleep(if need == Need::Nothing { REST } else { KICK });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::cancel::{CancelReason, StatementCancel};
    use std::io::{Read, Write};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[test]
    fn the_thread_runs_where_customers_share_the_server_or_it_is_asked_for() {
        assert!(!wanted(None, false) && wanted(None, true));
        assert!(wanted(Some("1"), false) && !wanted(Some("0"), true));
    }

    #[test]
    fn a_held_worker_wakes_a_sleeper_and_only_all_of_them_held_ask_statements() {
        let start = Instant::now();
        let at = |ms: u64| start + Duration::from_millis(ms);
        let mut workers = Workers::new(2, start);
        // One sleeps (odd), one runs: nothing until it has run for a while.
        let one = |i: usize| (if i == 0 { 2 } else { 1 }, Duration::ZERO);
        assert_eq!(workers.look(at(1), one), Need::Nothing);
        assert_eq!(workers.look(at(30), one), Need::Wake);
        // It moved on.
        let moved = |i: usize| (if i == 0 { 4 } else { 1 }, Duration::ZERO);
        assert_eq!(workers.look(at(35), moved), Need::Nothing);
        // Both held: only after the longer span, and once per span.
        let both = |i: usize| (4 + 2 * i as u64, Duration::ZERO);
        assert_eq!(workers.look(at(40), both), Need::Nothing);
        assert_eq!(workers.look(at(100), both), Need::Nothing);
        assert_eq!(workers.look(at(145), both), Need::StepAside);
        assert_eq!(workers.look(at(150), both), Need::Nothing);
        assert_eq!(workers.look(at(250), both), Need::StepAside);
        // All asleep: an idle server is left alone.
        assert_eq!(workers.look(at(900), |_| (9, Duration::ZERO)), Need::Nothing);
    }

    fn runtime(workers: usize) -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_multi_thread().worker_threads(workers).enable_all().build().unwrap()
    }

    /// Runs the watch until dropped.
    struct Watched(Arc<AtomicBool>, Option<std::thread::JoinHandle<()>>);

    impl Watched {
        fn over(rt: &tokio::runtime::Runtime) -> Self {
            let on = Arc::new(AtomicBool::new(true));
            let (handle, go_on) = (rt.handle().clone(), on.clone());
            Watched(on, Some(std::thread::spawn(move || watch(handle, move || go_on.load(Ordering::Relaxed)))))
        }
    }

    impl Drop for Watched {
        fn drop(&mut self) {
            self.0.store(false, Ordering::Relaxed);
            let _ = self.1.take().unwrap().join();
        }
    }

    /// A server that echoes a byte, and computes for `span` first when the
    /// byte is `c`.
    fn serve(rt: &tokio::runtime::Runtime, span: Duration) -> std::net::SocketAddr {
        let listener = rt.block_on(tokio::net::TcpListener::bind("127.0.0.1:0")).unwrap();
        let addr = listener.local_addr().unwrap();
        rt.spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let mut byte = [0u8; 1];
                    while socket.read_exact(&mut byte).await.is_ok() {
                        if byte[0] == b'c' {
                            let end = Instant::now() + span;
                            while Instant::now() < end {
                                std::hint::spin_loop();
                            }
                        }
                        let _ = socket.write_all(&byte).await;
                    }
                });
            }
        });
        addr
    }

    fn ask(socket: &mut std::net::TcpStream, byte: u8) -> Duration {
        let began = Instant::now();
        socket.write_all(&[byte]).unwrap();
        socket.read_exact(&mut [0u8; 1]).unwrap();
        began.elapsed()
    }

    /// A statement that computes on the worker that waited for the sockets
    /// holds up no other connection while another worker is idle.
    #[test]
    fn a_computing_task_does_not_hold_up_the_sockets() {
        let rt = runtime(2);
        let _watch = Watched::over(&rt);
        let addr = serve(&rt, Duration::from_secs(3));
        let mut busy = std::net::TcpStream::connect(addr).unwrap();
        let mut other = std::net::TcpStream::connect(addr).unwrap();
        ask(&mut busy, b'x');
        ask(&mut other, b'x');
        busy.write_all(b"c").unwrap();
        std::thread::sleep(Duration::from_millis(200));
        for _ in 0..5 {
            let took = ask(&mut other, b'x');
            assert!(took < Duration::from_secs(1), "another connection waited {took:?}");
        }
        rt.shutdown_background();
    }

    /// With the only worker held by a statement, a cancel still reaches it:
    /// the statement gives the worker's queue away when it is asked to.
    #[test]
    fn a_cancel_reaches_a_statement_that_holds_every_worker() {
        let rt = runtime(1);
        let _watch = Watched::over(&rt);
        let registration = crate::core::cancel::register_session(*b"puls");
        let statement = Arc::new(StatementCancel::new(None));
        let _published = registration.session.publish(statement.clone());
        let running = rt.spawn(async move {
            let end = Instant::now() + Duration::from_secs(20);
            while Instant::now() < end {
                if let Some(reason) = statement.tripped() {
                    return Some(reason);
                }
                std::hint::spin_loop();
            }
            None
        });
        std::thread::sleep(Duration::from_millis(50));
        // The request itself needs a worker, as one from a socket does.
        let (pid, key) = (registration.pid, registration.key);
        rt.spawn(async move { crate::core::cancel::cancel_request(pid, key) });
        let ended = rt.block_on(running).unwrap();
        assert_eq!(ended, Some(CancelReason::UserRequest));
    }
}
