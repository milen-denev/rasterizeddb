//! An update of a single server with no refused connection: the running
//! process hands its listening sockets to a new one (Unix).
//!
//! The gateway does this too (`rasterizeddb_gateway::handover`), and there
//! both processes serve for a moment. Two engines never may: a data directory
//! has one engine, which holds its lock. So here the new process waits with
//! the sockets while the old one ends its work, and connections made
//! meanwhile wait in the sockets' queues. On `SIGUSR2`:
//!
//! 1. The running server (*old*) checks that the binary at its own path can
//!    do its part (`--supports handover`) and starts it with its own
//!    arguments and every socket it listens on ([`offer`]). The new one
//!    (*new*) reads its configuration, then stops just before it touches the
//!    data directory and says so ([`take_data`]). Until then nothing has
//!    changed: any failure is reported and the old one serves on.
//!    Then the old one does what it can of its stop while it still serves
//!    (`crate::prepare`, `--handover-prepare-secs`).
//! 2. The old one stops as it does on `SIGTERM`: it accepts nothing more,
//!    idle sessions end, one in a transaction ends with it, and at the
//!    deadline (`--handover-drain-secs`) the rest are closed. It seals and
//!    checkpoints its databases.
//! 3. It then becomes a *watcher* ([`finish`]): it executes its own binary
//!    in place, which ends every thread of the engine and closes every file
//!    it had, the lock with them, but keeps its process id, the sockets and
//!    the new process as its child. Only now, with no engine left in it, does
//!    it let the new one go on ([`watch_if_asked`]).
//! 4. The new one executes itself once more, so that all it read before (the
//!    saved settings, a tenants file, a cluster map) is read again as the old
//!    server left it. Then it opens the data directory, serves, and says so
//!    ([`listener_ready`]). The watcher tells the service manager which
//!    process is the service now (`MAINPID=`) and ends.
//!
//! When the new one ends, or is not serving within `--handover-open-secs`,
//! after step 3, the watcher kills it, waits until it is gone, and executes
//! the old binary (which it still has open, whatever is at the path by now)
//! as the server again, with the same sockets: the connections waiting in
//! them are served by it. When the old process dies at any point after step
//! 1, the new one sees its end of the link close and goes on alone, held
//! back by the directory's lock like any other start.

use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

/// How a server hands over (`--handover-drain-secs`, `--handover-open-secs`).
#[derive(Clone, Debug)]
pub struct Options {
    /// How long open transactions and running statements have to end.
    pub drain: Duration,
    /// How long the new process has to open the data directory and serve.
    pub open: Duration,
    /// Why this server cannot be replaced this way, if it cannot.
    pub refused: Option<String>,
}

static HANDING_OVER: AtomicBool = AtomicBool::new(false);

/// Whether this process is stopping because another takes its place.
pub fn handing_over() -> bool {
    HANDING_OVER.load(Ordering::Acquire)
}

#[cfg(unix)]
pub use unix::*;

#[cfg(unix)]
mod unix {
    use super::*;
    use std::ffi::OsString;
    use std::io;
    use std::os::fd::{AsRawFd, OwnedFd, RawFd};
    use std::os::unix::net::UnixStream;
    use std::os::unix::process::CommandExt;
    use std::process::{Child, Command, Stdio};
    use std::sync::Mutex;
    use std::sync::atomic::AtomicUsize;
    use std::time::Instant;

    use rastcp::handover::{self as sockets, Inheritable, read_line, send_line};

    /// Set for a new process: its end of the link, then its sockets.
    const TAKE: &str = "RDB_SERVER_HANDOVER";
    /// Set for a watcher: the link, the new process's id, the seconds it has,
    /// then the sockets.
    const WATCH: &str = "RDB_SERVER_HANDOVER_WATCH";
    /// Set for the old server started again: its sockets.
    const BACK: &str = "RDB_SERVER_HANDOVER_BACK";
    /// Why it was, for the log.
    const WHY: &str = "RDB_SERVER_HANDOVER_WHY";

    /// How long the new process has to read its configuration.
    const START: Duration = Duration::from_secs(60);

    /// What is said of a handover goes where the start-up lines go: the
    /// default log level is `error`, and an update is worth a line.
    macro_rules! say {
        ($($t:tt)*) => { eprintln!("handover: {}", format_args!($($t)*)) };
    }

    fn numbers(fds: &[OwnedFd]) -> String {
        fds.iter().map(|f| f.as_raw_fd().to_string()).collect::<Vec<_>>().join(",")
    }

    fn take_fds(list: &str) -> io::Result<Vec<OwnedFd>> {
        list.split(',')
            .filter(|n| !n.is_empty())
            .map(|n| {
                let fd = n.parse::<RawFd>().map_err(io::Error::other)?;
                // SAFETY: named by the process that started this one, in a
                // variable removed as it is read: taken once.
                unsafe { sockets::inherited(fd) }
            })
            .collect()
    }

    /// Reads a variable of the handover and removes it, so no process
    /// started from here sees it. Only ever called at the start of `main`.
    fn taken_env(name: &str) -> Option<OsString> {
        let value = std::env::var_os(name)?;
        // SAFETY: no other thread runs yet.
        unsafe { std::env::remove_var(name) };
        Some(value)
    }

    /// This process's own binary, as it was when it started: the file may
    /// have been replaced since.
    fn own_binary() -> io::Result<std::path::PathBuf> {
        if cfg!(target_os = "linux") {
            return Ok("/proc/self/exe".into());
        }
        std::env::current_exe()
    }

    /// Its command line again, under the name it was started by.
    fn again() -> io::Result<Command> {
        let mut args = std::env::args_os();
        let name = args.next().unwrap_or_default();
        let mut c = Command::new(own_binary()?);
        c.arg0(name).args(args);
        Ok(c)
    }

    // -----------------------------------------------------------------------
    // The new process
    // -----------------------------------------------------------------------

    static LINK: Mutex<Option<UnixStream>> = Mutex::new(None);
    /// Listeners still to report before this process serves.
    static WAITING_FOR: AtomicUsize = AtomicUsize::new(0);
    static ADOPTED: AtomicBool = AtomicBool::new(false);
    /// The data directory is this process's: it has been told so.
    static GRANTED: AtomicBool = AtomicBool::new(false);

    fn link() -> std::sync::MutexGuard<'static, Option<UnixStream>> {
        LINK.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// First thing in `main`: becomes the watcher if this process is to be
    /// one (and then does not return unless it serves again), and takes the
    /// sockets it was started with.
    pub fn begin() {
        watch_if_asked();
        let (list, back) = match taken_env(TAKE) {
            Some(v) => (v, false),
            None => match taken_env(BACK) {
                Some(v) => (v, true),
                None => return,
            },
        };
        let list = list.to_string_lossy().into_owned();
        let taken = (|| -> io::Result<Vec<String>> {
            let rest = if back {
                list.as_str()
            } else {
                let (l, rest) = list.split_once(';').ok_or_else(|| io::Error::other("no link"))?;
                let fd = take_fds(l)?.pop().ok_or_else(|| io::Error::other("no link"))?;
                *link() = Some(UnixStream::from(fd));
                match rest.strip_suffix(";go") {
                    Some(rest) => {
                        GRANTED.store(true, Ordering::Release);
                        rest
                    }
                    None => rest,
                }
            };
            sockets::adopt(take_fds(rest)?)
        })();
        match taken {
            Ok(names) => {
                ADOPTED.store(true, Ordering::Release);
                if back {
                    let why = taken_env(WHY).unwrap_or_default();
                    say!("FAILED, the server before it is starting again on {}: {}", names.join(", "), why.to_string_lossy());
                } else if !GRANTED.load(Ordering::Acquire) {
                    say!("process {} is to take over {}", std::process::id(), names.join(", "));
                }
            }
            Err(e) => {
                say!("the sockets of the running server could not be taken: {e}");
                std::process::exit(2);
            }
        }
    }

    /// Whether this process was started to replace a running one.
    pub fn taking_over() -> bool {
        link().is_some()
    }

    /// Just before the data directory is touched: says this process could
    /// start, and waits until the running server has closed the directory.
    /// Then starts itself over: what was read until here may have changed
    /// while the other server closed. Returns in a process nobody handed
    /// over to, and in one that has been through this.
    pub fn take_data() {
        if GRANTED.load(Ordering::Acquire) {
            return;
        }
        let mut held = link();
        let Some(l) = held.as_mut() else { return };
        let granted = send_line(l, "S").and_then(|()| read_line(l));
        match granted.as_deref() {
            Ok("k") => {}
            Ok(line) => {
                say!("the running server did not give its data directory: {line}");
                std::process::exit(2);
            }
            Err(_) => {
                // It is gone, however it went; its files close with it, and
                // the directory's lock decides.
                say!("the server being replaced ended on its own; going on without it");
                *held = None;
                std::thread::sleep(Duration::from_millis(500));
            }
        }
        if let Some(l) = held.take() {
            let link = [OwnedFd::from(l)];
            let fds = sockets::take_all();
            let e = (|| -> io::Result<io::Error> {
                let all: Vec<&OwnedFd> = link.iter().chain(&fds).collect();
                let _open = Inheritable::new(&all)?;
                Ok(again()?.env(TAKE, format!("{};{};go", numbers(&link), numbers(&fds))).exec())
            })()
            .unwrap_or_else(|e| e);
            say!("starting over: {e}");
            std::process::exit(2);
        }
    }

    /// How many SQL listeners this process is about to start; it serves once
    /// each has said so ([`listener_ready`]).
    pub fn expect_listeners(n: usize) {
        WAITING_FOR.store(n, Ordering::Release);
        if n == 0 {
            serving();
        }
    }

    /// One of the SQL listeners accepts connections. The last one makes this
    /// process the service.
    pub fn listener_ready() {
        if WAITING_FOR.try_update(Ordering::AcqRel, Ordering::Acquire, |n| n.checked_sub(1)) == Ok(1) {
            serving();
        }
    }

    fn serving() {
        if ADOPTED.swap(false, Ordering::AcqRel) {
            let rest = sockets::drop_rest();
            if !rest.is_empty() {
                say!("no longer listening on {}", rest.join(", "));
            }
        }
        if let Some(mut l) = link().take() {
            say!("process {} serves", std::process::id());
            let _ = send_line(&mut l, "R");
        }
        SERVING.store(true, Ordering::Release);
    }

    /// Whether every SQL listener of this process accepts connections, or
    /// did until it was told to stop.
    pub fn serves() -> bool {
        SERVING.load(Ordering::Acquire)
    }

    // -----------------------------------------------------------------------
    // The old process
    // -----------------------------------------------------------------------

    static SERVING: AtomicBool = AtomicBool::new(false);

    /// A new process that is ready for the data directory.
    struct Offer {
        link: UnixStream,
        child: Child,
        sockets: Vec<OwnedFd>,
        open: Duration,
    }

    impl Offer {
        fn withdraw(mut self) {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }

    static OFFER: Mutex<Option<Offer>> = Mutex::new(None);

    fn offered() -> std::sync::MutexGuard<'static, Option<Offer>> {
        OFFER.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Watches for `SIGUSR2` from here on. Run on the server's runtime,
    /// before anything opens (the signal's default is to end the process).
    pub fn watch_signal(options: Options) {
        use tokio::signal::unix::{SignalKind, signal};
        let mut asked = match signal(SignalKind::user_defined2()) {
            Ok(s) => s,
            Err(e) => {
                say!("SIGUSR2 cannot be watched, so this server cannot be replaced while it runs: {e}");
                return;
            }
        };
        tokio::spawn(async move {
            while asked.recv().await.is_some() {
                // Asked while it starts: done once it has.
                while !SERVING.load(Ordering::Acquire) {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                if let Some(why) = &options.refused {
                    say!("refused, still serving: {why}");
                    continue;
                }
                say!("starting the server at this path to take over");
                let open = options.open;
                let offer = tokio::task::spawn_blocking(move || offer(open)).await.unwrap_or_else(|e| Err(e.to_string()));
                match offer {
                    Err(e) => say!("refused, still serving: {e}"),
                    Ok(offer) => {
                        if crate::shutdown::is_stopping() {
                            offer.withdraw();
                            return;
                        }
                        // The work of the stop, as far as it can be done
                        // while this process still serves.
                        let prepared = crate::prepare::for_handover().await;
                        if crate::shutdown::is_stopping() {
                            offer.withdraw();
                            // Now, not before: the stop waits for it.
                            drop(prepared);
                            return;
                        }
                        prepared.keep();
                        say!("process {} is ready; closing (sessions have {:?} to end)", offer.child.id(), options.drain);
                        *offered() = Some(offer);
                        rastcp::handover::keep_socket_files();
                        HANDING_OVER.store(true, Ordering::Release);
                        crate::shutdown::begin(Some(options.drain));
                        return;
                    }
                }
            }
        });
    }

    /// A stop was asked for while handing over: there is to be no server, so
    /// the new process is ended before it touched anything.
    pub fn cancel() {
        if let Some(offer) = offered().take() {
            say!("given up, the server was told to stop");
            offer.withdraw();
        }
    }

    /// Whether a new process waits for this one to end.
    pub fn followed() -> bool {
        handing_over() && offered().is_some()
    }

    /// Runs the binary at `program` for its answer to `--supports handover`:
    /// one from before this would start as a second server instead.
    fn supports(program: &std::ffi::OsStr) -> Result<(), String> {
        let shown = std::path::Path::new(program).display().to_string();
        let mut child = Command::new(program)
            .args(["--supports", "handover"])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .map_err(|e| format!("starting {shown}: {e}"))?;
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            match child.try_wait() {
                Ok(Some(s)) if s.success() => return Ok(()),
                Ok(Some(_)) => return Err(format!("{shown} is a version that cannot take over from a running server; restart instead")),
                Ok(None) if Instant::now() < deadline => std::thread::sleep(Duration::from_millis(10)),
                other => {
                    let _ = child.kill();
                    let _ = child.wait();
                    return Err(format!("{shown} --supports handover did not answer ({other:?})"));
                }
            }
        }
    }

    /// Starts the new process and waits until it is ready for the data
    /// directory. Blocking.
    fn offer(open: Duration) -> Result<Offer, String> {
        sockets::manager_allows()?;
        let mut args = std::env::args_os();
        let program = args.next().ok_or("this process has no path to start again")?;
        supports(&program)?;
        let listening = sockets::listening_sockets().map_err(|e| format!("the listening sockets: {e}"))?;
        let (mine, theirs) = UnixStream::pair().map_err(|e| e.to_string())?;
        let link = [OwnedFd::from(theirs)];
        let child = {
            let all: Vec<&OwnedFd> = link.iter().chain(&listening).collect();
            let _open = Inheritable::new(&all).map_err(|e| e.to_string())?;
            Command::new(&program)
                .args(args)
                .env(TAKE, format!("{};{}", numbers(&link), numbers(&listening)))
                .spawn()
                .map_err(|e| format!("starting {}: {e}", std::path::Path::new(&program).display()))?
        };
        // Its end: closed here, so its death closes the link.
        drop(link);
        let mut offer = Offer { link: mine, child, sockets: listening, open };
        let _ = offer.link.set_read_timeout(Some(START));
        match read_line(&mut offer.link).as_deref() {
            Ok("S") => Ok(offer),
            _ => {
                let ended = offer.child.try_wait().ok().flatten();
                offer.withdraw();
                Err(match ended {
                    Some(status) => format!("the new process ended while it started ({status}); its own message is above"),
                    None => format!("the new process was not ready within {START:?}, or ended as it started"),
                })
            }
        }
    }

    /// Last thing in `main`, the databases closed: if this was a handover,
    /// becomes its watcher. Returns when it was not (the process ends).
    pub fn finish() {
        let Some(offer) = offered().take() else { return };
        let Offer { link, child, sockets: listening, open } = offer;
        let link = [OwnedFd::from(link)];
        // Held back over the exec: until the watcher looks for them, a stop
        // would end it and leave the new process behind.
        signals(libc::SIG_BLOCK);
        let e = (|| -> io::Result<io::Error> {
            let all: Vec<&OwnedFd> = link.iter().chain(&listening).collect();
            let _open = Inheritable::new(&all)?;
            Ok(again()?
                .env(WATCH, format!("{};{};{};{}", numbers(&link), child.id(), open.as_secs(), numbers(&listening)))
                .exec())
        })()
        .unwrap_or_else(|e| e);
        // The engine is closed, but this process still holds the lock: it
        // goes when the process does, which the new one waits for.
        signals(libc::SIG_UNBLOCK);
        say!("this process could not become the watcher ({e}); it ends, and process {} goes on alone", child.id());
        if let Err(e) = sockets::notify_main_pid(child.id()) {
            say!("{e}");
        }
    }

    // -----------------------------------------------------------------------
    // The watcher
    // -----------------------------------------------------------------------

    const WATCHED: [libc::c_int; 4] = [libc::SIGTERM, libc::SIGINT, libc::SIGUSR2, libc::SIGHUP];

    fn signal_set() -> libc::sigset_t {
        // SAFETY: a set initialised by the calls that fill it.
        unsafe {
            let mut set = std::mem::zeroed();
            libc::sigemptyset(&mut set);
            for s in WATCHED {
                libc::sigaddset(&mut set, s);
            }
            set
        }
    }

    fn signals(how: libc::c_int) {
        // SAFETY: the mask of this thread, from a set made above.
        unsafe { libc::pthread_sigmask(how, &signal_set(), std::ptr::null_mut()) };
    }

    /// A blocked signal that has arrived, taken.
    fn pending_signal() -> Option<libc::c_int> {
        // SAFETY: each set is made by the calls that fill it.
        unsafe {
            let mut waiting: libc::sigset_t = std::mem::zeroed();
            libc::sigpending(&mut waiting);
            for s in WATCHED {
                if libc::sigismember(&waiting, s) == 1 {
                    let mut one: libc::sigset_t = std::mem::zeroed();
                    libc::sigemptyset(&mut one);
                    libc::sigaddset(&mut one, s);
                    let mut got = 0;
                    libc::sigwait(&one, &mut got);
                    return Some(got);
                }
            }
        }
        None
    }

    /// How a child ended, if it has: `None` while it runs.
    fn ended(pid: libc::pid_t, wait: bool) -> Option<String> {
        let mut status = 0;
        // SAFETY: `status` lives through the call.
        let got = unsafe { libc::waitpid(pid, &mut status, if wait { 0 } else { libc::WNOHANG }) };
        if got == 0 {
            return None;
        }
        use std::os::unix::process::ExitStatusExt;
        Some(if got == pid { std::process::ExitStatus::from_raw(status).to_string() } else { "not a child".into() })
    }

    fn watch_if_asked() {
        let Some(spec) = taken_env(WATCH) else { return };
        let spec = spec.to_string_lossy().into_owned();
        let parts: Vec<&str> = spec.split(';').collect();
        let parsed = (|| {
            let [link, pid, secs, fds] = parts[..] else { return None };
            Some((take_fds(link).ok()?.pop()?, pid.parse::<libc::pid_t>().ok()?, secs.parse::<u64>().ok()?, take_fds(fds).ok()?))
        })();
        let Some((link, pid, secs, listening)) = parsed else {
            say!("a watcher started without what it is to watch");
            std::process::exit(2);
        };
        match watch(UnixStream::from(link), pid, Duration::from_secs(secs)) {
            Ok(()) => {
                if let Err(e) = sockets::notify_main_pid(pid as u32) {
                    say!("{e}; the service manager may stop the new process when this one ends");
                }
                drop(listening);
                if std::process::id() == 1 {
                    stand_in_for_init(pid);
                }
                std::process::exit(0);
            }
            Err(why) => {
                // Gone before the directory is opened again: never two.
                if ended(pid, false).is_none() {
                    // SAFETY: a child of this process, not reaped yet.
                    unsafe { libc::kill(pid, libc::SIGKILL) };
                    ended(pid, true);
                }
                signals(libc::SIG_UNBLOCK);
                let e = (|| -> io::Result<io::Error> {
                    let all: Vec<&OwnedFd> = listening.iter().collect();
                    let _open = Inheritable::new(&all)?;
                    Ok(again()?.env(BACK, numbers(&listening)).env(WHY, &why).exec())
                })()
                .unwrap_or_else(|e| e);
                say!("FAILED ({why}), and the server before it could not be started again: {e}");
                std::process::exit(2);
            }
        }
    }

    /// Lets the new process open the data directory and waits until it
    /// serves. `Err` when it does not get there. Ends this process when it is
    /// told to stop: the new one is, and is waited for.
    fn watch(mut link: UnixStream, pid: libc::pid_t, open: Duration) -> Result<(), String> {
        let _ = link.set_read_timeout(Some(Duration::from_secs(5)));
        let _ = link.set_write_timeout(Some(Duration::from_secs(5)));
        // One that ended since is seen below, by its end of the link.
        let _ = send_line(&mut link, "k");
        let deadline = Instant::now() + open;
        loop {
            match pending_signal() {
                Some(s @ (libc::SIGTERM | libc::SIGINT)) => {
                    say!("told to stop; stopping process {pid}");
                    // SAFETY: a child of this process, not reaped yet.
                    unsafe { libc::kill(pid, s) };
                    ended(pid, true);
                    std::process::exit(0);
                }
                Some(s) => say!("signal {s} ignored, process {pid} is still opening the data directory"),
                None => {}
            }
            if Instant::now() >= deadline {
                return Err(format!("the new process was not serving within {open:?}"));
            }
            let mut poll = libc::pollfd { fd: link.as_raw_fd(), events: libc::POLLIN, revents: 0 };
            // SAFETY: one descriptor, live for the call.
            if unsafe { libc::poll(&mut poll, 1, 50) } <= 0 {
                continue;
            }
            match read_line(&mut link).as_deref() {
                Ok("R") => return Ok(()),
                Ok(line) => return Err(format!("the new process sent {line:?}")),
                Err(_) => {
                    // The link closes a moment before the process is gone.
                    for _ in 0..40 {
                        if let Some(status) = ended(pid, false) {
                            return Err(format!("the new process ended while it opened the data directory ({status})"));
                        }
                        std::thread::sleep(Duration::from_millis(25));
                    }
                    return Err("the new process closed the link".into());
                }
            }
        }
    }

    /// The first process of a container cannot end while the server runs:
    /// the container would end with it. It stays, passes signals on, and ends
    /// when every process has.
    fn stand_in_for_init(pid: libc::pid_t) -> ! {
        let mut code = 0;
        loop {
            if let Some(s) = pending_signal() {
                // To everything here: the server may have been replaced
                // since by a child of its own.
                // SAFETY: a signal to the container's processes; never to
                // this one, which `kill(-1)` leaves out as process 1.
                unsafe { libc::kill(-1, s) };
            }
            let mut status = 0;
            // SAFETY: `status` lives through the call.
            let got = unsafe { libc::waitpid(-1, &mut status, libc::WNOHANG) };
            if got < 0 {
                std::process::exit(code);
            }
            if got > 0 {
                use std::os::unix::process::ExitStatusExt;
                let ended = std::process::ExitStatus::from_raw(status);
                if got == pid || !ended.success() {
                    code = ended.code().unwrap_or(1);
                }
                continue;
            }
            std::thread::sleep(Duration::from_millis(100));
        }
    }
}

/// Elsewhere there is no handover: a restart is one.
#[cfg(not(unix))]
mod none {
    use super::Options;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    static WAITING_FOR: AtomicUsize = AtomicUsize::new(0);
    static SERVING: AtomicBool = AtomicBool::new(false);

    pub fn begin() {}
    pub fn taking_over() -> bool {
        false
    }
    pub fn take_data() {}
    /// How many SQL listeners this process is about to start.
    pub fn expect_listeners(n: usize) {
        WAITING_FOR.store(n, Ordering::Release);
        if n == 0 {
            SERVING.store(true, Ordering::Release);
        }
    }
    /// One of them accepts connections.
    pub fn listener_ready() {
        if WAITING_FOR.try_update(Ordering::AcqRel, Ordering::Acquire, |n| n.checked_sub(1)) == Ok(1) {
            SERVING.store(true, Ordering::Release);
        }
    }
    /// Whether every one does.
    pub fn serves() -> bool {
        SERVING.load(Ordering::Acquire)
    }
    pub fn watch_signal(_options: Options) {}
    pub fn cancel() {}
    pub fn followed() -> bool {
        false
    }
    pub fn finish() {}
}
#[cfg(not(unix))]
pub use none::*;
