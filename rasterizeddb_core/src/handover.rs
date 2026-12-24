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
//!    It has asked for the keys of the customer-controlled databases too: one
//!    that is open now and that it could not open calls the update off.
//! 2. The old one serves on, new connections and new transactions included,
//!    while it does what it can of its stop (`crate::prepare`,
//!    `--handover-prepare-secs`), then until the transactions open at that
//!    moment have ended ([`transactions_end`], `--handover-wait-secs`). One
//!    that does not end calls the update off, or is cut
//!    (`--handover-overrun`).
//! 3. The old one stops as it does on `SIGTERM`: it accepts nothing more,
//!    idle sessions end, one in a transaction ends with it, and at the
//!    deadline (`--handover-drain-secs`) the rest are closed. It seals and
//!    checkpoints its databases.
//! 4. It then becomes a *watcher* ([`finish`]): it executes its own binary
//!    in place, which ends every thread of the engine and closes every file
//!    it had, the lock with them, but keeps its process id, the sockets and
//!    the new process as its child. Only now, with no engine left in it, does
//!    it let the new one go on ([`watch_if_asked`]).
//! 5. The new one executes itself once more, so that all it read before (the
//!    saved settings, a tenants file, a cluster map) is read again as the old
//!    server left it. Then it opens the data directory, serves, and says so
//!    ([`listener_ready`]). The watcher tells the service manager which
//!    process is the service now (`MAINPID=`) and ends.
//!
//! When the new one ends, or is not serving within `--handover-open-secs`,
//! after step 4, the watcher kills it, waits until it is gone, and executes
//! the old binary (which it still has open, whatever is at the path by now)
//! as the server again, with the same sockets: the connections waiting in
//! them are served by it. When the old process dies at any point after step
//! 1, the new one sees its end of the link close and goes on alone, held
//! back by the directory's lock like any other start. A process told to stop
//! ends the new one first ([`cancel`], [`finish`]).
//!
//! What happens is written to standard error, and on Linux also sent to a
//! `rasterizeddb --update-running` that waits for it ([`report_name`]).

use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

/// What an update does about a transaction that outlasts its wait
/// (`--handover-overrun`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Overrun {
    /// Goes on: it has the drain left, then it is cut.
    End,
    /// Calls the update off: the old server serves on.
    GiveUp,
}

impl std::str::FromStr for Overrun {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, String> {
        match s {
            "end" => Ok(Overrun::End),
            "give-up" => Ok(Overrun::GiveUp),
            other => Err(format!("{other:?}: write end or give-up")),
        }
    }
}

/// How a server hands over (`--handover-*`).
#[derive(Clone, Debug)]
pub struct Options {
    /// How long the transactions open when the new process is ready have to
    /// end, while this server serves on; 0: it closes at once.
    pub wait: Duration,
    /// What is done about one that has not ended by then.
    pub overrun: Overrun,
    /// Once it closes: how long open transactions and running statements have to end.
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

/// What the server with process id `pid` (as it sees itself) reports a
/// handover to: an abstract unix datagram address, held by
/// `--update-running` while it waits. A report is one character for what
/// became of the update ([`report`]) and a line of text.
#[cfg(target_os = "linux")]
pub fn report_name(pid: u32) -> String {
    format!("rdb-handover-{pid}")
}

/// The first character of a report.
pub mod report {
    /// It goes on.
    pub const PROGRESS: char = '-';
    /// The new process serves; the text is its process id.
    pub const REPLACED: char = '0';
    /// Not replaced: the old server serves.
    pub const KEPT: char = '1';
    /// Failed, or stopped, and it may be that nothing serves.
    pub const UNKNOWN: char = '2';
    /// Not replaced, the old server serves, and this version or this setup
    /// can only be updated by a restart.
    pub const RESTART: char = '3';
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
    use std::collections::HashSet;
    use std::process::{Child, Command, Stdio};
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicI32, AtomicUsize};
    use std::time::{Instant, SystemTime};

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

    /// Said, and reported to an `--update-running` that waits for it.
    macro_rules! tell {
        ($kind:ident, $($t:tt)*) => {{
            let text = format!($($t)*);
            say!("{text}");
            send_report(report::$kind, &text);
        }};
    }

    /// A step of the update that is made elsewhere (`crate::prepare`), said
    /// as the ones here are.
    pub fn progress(text: &str) {
        tell!(PROGRESS, "{text}");
    }

    /// Never waits, and nobody listening is the usual case.
    #[cfg(target_os = "linux")]
    fn send_report(kind: char, text: &str) {
        use std::os::linux::net::SocketAddrExt;
        use std::os::unix::net::{SocketAddr, UnixDatagram};
        let _ = (|| -> io::Result<()> {
            let to = SocketAddr::from_abstract_name(report_name(std::process::id()))?;
            let socket = UnixDatagram::unbound()?;
            socket.set_nonblocking(true)?;
            socket.send_to_addr(format!("{kind}{text}").as_bytes(), &to)?;
            Ok(())
        })();
    }

    #[cfg(not(target_os = "linux"))]
    fn send_report(_kind: char, _text: &str) {}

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
    /// This is the old server started again after a new one failed.
    static CAME_BACK: AtomicBool = AtomicBool::new(false);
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
                    CAME_BACK.store(true, Ordering::Release);
                    tell!(PROGRESS, "FAILED, the server before it is starting again on {}: {}", names.join(", "), why.to_string_lossy());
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

    /// How long the key services have to answer the new process.
    const KEYS: Duration = Duration::from_secs(20);

    /// Tells the running server which customer-controlled databases' keys
    /// this process can have, one line each. Asked again when they open.
    #[cfg(feature = "tde")]
    fn send_keys(l: &mut UnixStream, root: &std::path::Path) -> Result<(), String> {
        for trial in crate::core::tde::try_keys(root, KEYS) {
            send_line(l, &key_line(&trial.database, &trial.result))?;
        }
        Ok(())
    }

    #[cfg(not(feature = "tde"))]
    fn send_keys(_: &mut UnixStream, _: &std::path::Path) -> Result<(), String> {
        let _ = KEYS;
        Ok(())
    }

    /// `K name`: the key of the database came; `N name why`: it did not. A
    /// name has no space (`catalog::validate_name`).
    #[cfg_attr(not(feature = "tde"), allow(dead_code))]
    fn key_line(database: &str, result: &Result<(), String>) -> String {
        match result {
            Ok(()) => format!("K {database}"),
            // One line, and not more than `read_line` takes.
            Err(why) => {
                let why: String = why.chars().map(|c| if c.is_control() { ' ' } else { c }).take(500).collect();
                format!("N {database} {why}")
            }
        }
    }

    fn read_key_line(line: &str) -> Option<(String, Result<(), String>)> {
        match line.split_once(' ')? {
            ("K", database) => Some((database.into(), Ok(()))),
            ("N", rest) => {
                let (database, why) = rest.split_once(' ')?;
                Some((database.into(), Err(why.into())))
            }
            _ => None,
        }
    }

    /// Just before the data directory at `root` is touched: says this process
    /// could start, after what it can open of the customers' databases, and
    /// waits until the running server has closed the directory.
    /// Then starts itself over: what was read until here may have changed
    /// while the other server closed. Returns in a process nobody handed
    /// over to, and in one that has been through this.
    pub fn take_data(root: &std::path::Path) {
        if GRANTED.load(Ordering::Acquire) {
            return;
        }
        let mut held = link();
        let Some(l) = held.as_mut() else { return };
        let granted = send_keys(l, root).and_then(|()| send_line(l, "S")).and_then(|()| read_line(l));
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
        if CAME_BACK.swap(false, Ordering::AcqRel) {
            tell!(KEPT, "not replaced: the server before the update serves again");
        }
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
        /// What it said of the customer-controlled databases' keys.
        keys: Vec<(String, Result<(), String>)>,
    }

    impl Offer {
        fn withdraw(mut self) {
            let _ = self.child.kill();
            // Before its number may be another process's.
            STARTED.store(0, Ordering::SeqCst);
            let _ = self.child.wait();
        }
    }

    /// The new process while it is this one's to end: from its start until
    /// it is withdrawn or this process becomes its watcher.
    static STARTED: AtomicI32 = AtomicI32::new(0);

    /// Why a server was not replaced; it serves on.
    enum Kept {
        /// Another try may do better.
        Now(String),
        /// Only a restart updates it.
        Restart(String),
    }

    /// Why an update is off.
    const LEAVING: &str = "the server was told to stop";
    const ENDED: &str = "the new process ended while it waited; its own message is above";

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
                match replace(&options, &mut asked).await {
                    Ok(()) => return,
                    Err(_) if crate::shutdown::leaving() => tell!(UNKNOWN, "given up, the server was told to stop"),
                    Err(Kept::Now(why)) => tell!(KEPT, "refused, still serving: {why}"),
                    Err(Kept::Restart(why)) => tell!(RESTART, "refused, still serving: {why}"),
                }
            }
        });
    }

    /// Steps 1 to 3 of an update. `Err`: it is off, the new process is gone
    /// and this one serves as before, unless it was told to stop.
    async fn replace(options: &Options, asked: &mut tokio::signal::unix::Signal) -> Result<(), Kept> {
        if crate::shutdown::leaving() {
            return Err(Kept::Now(LEAVING.into()));
        }
        if let Some(why) = &options.refused {
            return Err(Kept::Restart(why.clone()));
        }
        tell!(PROGRESS, "starting the server at this path to take over");
        let open = options.open;
        let new = tokio::task::spawn_blocking(move || offer(open)).await.unwrap_or_else(|e| Err(Kept::Now(e.to_string())))?;
        let id = new.child.id();
        // From here on a stop finds it, and ends it (`finish`).
        *offered() = Some(new);
        let off = |why: String| {
            if let Some(new) = offered().take() {
                new.withdraw();
            }
            Err(Kept::Now(why))
        };
        tell!(PROGRESS, "process {id} is ready");
        // The work of the stop, as far as it can be done while this process
        // still serves: before the wait for the transactions, not after it,
        // or those begun while it ran would have the drain alone. It stands
        // for as long as `prepared` lives, and a stop waits for that
        // (`prepare::end`): on every way out below `off` ends the new process
        // first, and `prepared` goes after it, with this function.
        let prepared = {
            let mut preparing = std::pin::pin!(crate::prepare::for_handover());
            loop {
                tokio::select! {
                    held = &mut preparing => break held,
                    Some(()) = asked.recv() => tell!(PROGRESS, "an update is under way already"),
                }
            }
        };
        if crate::shutdown::leaving() {
            return off(LEAVING.into());
        }
        if new_process_ended() {
            return off(ENDED.into());
        }
        if let Err(why) = transactions_end(options, asked).await {
            return off(why);
        }
        // With `--stop-delay-secs` a stop is under way long before
        // `shutdown::begin` says so.
        if crate::shutdown::leaving() {
            return off(LEAVING.into());
        }
        if new_process_ended() {
            return off(ENDED.into());
        }
        // The prepare and the wait may have taken minutes: a database that was
        // created or opened since was not tried. The next update does.
        let refused = offered().as_ref().and_then(|new| keys_refuse(&new.keys));
        if let Some(why) = refused {
            return off(why);
        }
        // Only once this is what begins the stop: a stop that came first ends
        // for good, and its socket files go with it. And before any listener
        // hears of it, since each takes its file with it as it ends.
        let began = crate::shutdown::begin_with(Some(options.drain), || {
            rastcp::handover::keep_socket_files();
            HANDING_OVER.store(true, Ordering::Release);
        });
        if !began {
            return off(LEAVING.into());
        }
        prepared.keep();
        tell!(PROGRESS, "process {id} takes over; closing (sessions have {:?} to end)", options.drain);
        Ok(())
    }

    /// Whether the new process ended before it was given the directory.
    fn new_process_ended() -> bool {
        offered().as_mut().is_none_or(|new| !matches!(new.child.try_wait(), Ok(None)))
    }

    /// Waits until the transactions open now have ended, serving on
    /// meanwhile; ones begun after this do not count, or a busy server would
    /// never be updated. `Err`: the update is off, and why.
    async fn transactions_end(options: &Options, asked: &mut tokio::signal::unix::Signal) -> Result<(), String> {
        let now = || crate::core::cancel::open_transactions().into_iter().collect::<HashSet<(i32, SystemTime)>>();
        if options.wait.is_zero() {
            return Ok(());
        }
        let mut open = now();
        // Statements running alone end by themselves in a moment, mostly:
        // not worth a line until a moment has passed.
        let began = Instant::now();
        let mut said = false;
        loop {
            if open.is_empty() {
                return Ok(());
            }
            if crate::shutdown::leaving() {
                return Err(LEAVING.into());
            }
            if new_process_ended() {
                return Err(ENDED.into());
            }
            if began.elapsed() >= options.wait {
                let mut ids: Vec<i32> = open.iter().map(|(pid, _)| *pid).collect();
                ids.sort_unstable();
                let more = if ids.len() > 10 { ", ..." } else { "" };
                let ids = ids.iter().take(10).map(i32::to_string).collect::<Vec<_>>().join(", ");
                let what = format!(
                    "{} transaction(s) did not end within {:?} (pg_stat_activity pid {ids}{more})",
                    open.len(),
                    options.wait
                );
                return match options.overrun {
                    Overrun::GiveUp => Err(format!("{what}; try again, or set --handover-overrun end to end them")),
                    Overrun::End => {
                        tell!(PROGRESS, "{what}; going on");
                        Ok(())
                    }
                };
            }
            if !said && began.elapsed() >= Duration::from_millis(200) {
                said = true;
                tell!(PROGRESS, "{} transaction(s) are open; serving on until they end, {:?} at most", open.len(), options.wait);
            }
            tokio::select! {
                _ = tokio::time::sleep(Duration::from_millis(50)) => {}
                _ = asked.recv() => tell!(PROGRESS, "an update is under way already"),
            }
            let still = now();
            open.retain(|t| still.contains(t));
        }
    }

    /// A stop was asked for while handing over: there is to be no server, so
    /// the new process is ended before it touched anything.
    pub fn cancel() {
        if let Some(offer) = offered().take() {
            tell!(UNKNOWN, "given up, the server was told to stop");
            offer.withdraw();
        }
    }

    /// Whether a new process waits for this one to end.
    pub fn followed() -> bool {
        handing_over() && offered().is_some()
    }

    /// Runs the binary at `program` for its answer to `--supports handover`:
    /// one from before this would start as a second server instead.
    fn supports(program: &std::ffi::OsStr) -> Result<(), Kept> {
        let shown = std::path::Path::new(program).display().to_string();
        let mut child = Command::new(program)
            .args(["--supports", "handover"])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .map_err(|e| Kept::Now(format!("starting {shown}: {e}")))?;
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            match child.try_wait() {
                Ok(Some(s)) if s.success() => return Ok(()),
                Ok(Some(_)) => return Err(Kept::Restart(format!("{shown} is a version that cannot take over from a running server; restart instead"))),
                Ok(None) if Instant::now() < deadline => std::thread::sleep(Duration::from_millis(10)),
                other => {
                    let _ = child.kill();
                    let _ = child.wait();
                    return Err(Kept::Now(format!("{shown} --supports handover did not answer ({other:?})")));
                }
            }
        }
    }

    /// Starts the new process and waits until it is ready for the data
    /// directory. Blocking.
    fn offer(open: Duration) -> Result<Offer, Kept> {
        sockets::manager_allows().map_err(Kept::Restart)?;
        let mut args = std::env::args_os();
        let program = args.next().ok_or_else(|| Kept::Now("this process has no path to start again".into()))?;
        supports(&program)?;
        let listening = sockets::listening_sockets().map_err(|e| Kept::Now(format!("the listening sockets: {e}")))?;
        let (mine, theirs) = UnixStream::pair().map_err(|e| Kept::Now(e.to_string()))?;
        let link = [OwnedFd::from(theirs)];
        let child = {
            let all: Vec<&OwnedFd> = link.iter().chain(&listening).collect();
            let _open = Inheritable::new(&all).map_err(|e| Kept::Now(e.to_string()))?;
            Command::new(&program)
                .args(args)
                .env(TAKE, format!("{};{}", numbers(&link), numbers(&listening)))
                .spawn()
                .map_err(|e| Kept::Now(format!("starting {}: {e}", std::path::Path::new(&program).display())))?
        };
        STARTED.store(child.id() as i32, Ordering::SeqCst);
        // Its end: closed here, so its death closes the link.
        drop(link);
        let mut offer = Offer { link: mine, child, sockets: listening, open, keys: Vec::new() };
        // A stop that began before it was noted above did not end it.
        if crate::shutdown::leaving() {
            offer.withdraw();
            return Err(Kept::Now(LEAVING.into()));
        }
        let _ = offer.link.set_read_timeout(Some(START));
        let until = Instant::now() + START + KEYS;
        loop {
            let spoke = speaks(&offer.link, until);
            let line = if spoke { read_line(&mut offer.link) } else { Err(String::new()) };
            if line.as_deref() == Ok("S") {
                return match keys_refuse(&offer.keys) {
                    None => Ok(offer),
                    Some(why) => {
                        offer.withdraw();
                        Err(Kept::Now(why))
                    }
                };
            }
            if let Some(key) = line.ok().as_deref().and_then(read_key_line) {
                offer.keys.push(key);
                continue;
            }
            let mut ended = offer.child.try_wait().ok().flatten();
            // The link closes a moment before the process is gone.
            for _ in 0..40 {
                if ended.is_some() || !spoke || crate::shutdown::leaving() {
                    break;
                }
                std::thread::sleep(Duration::from_millis(25));
                ended = offer.child.try_wait().ok().flatten();
            }
            offer.withdraw();
            return Err(Kept::Now(match ended {
                _ if crate::shutdown::leaving() => LEAVING.into(),
                Some(status) => format!("the new process ended while it started ({status}); its own message is above"),
                None => format!("the new process was not ready within {:?}, or ended as it started", START + KEYS),
            }));
        }
    }

    /// Waits until the new process has said something, or ended; not past
    /// `until`, nor once this server is told to stop.
    fn speaks(link: &UnixStream, until: Instant) -> bool {
        while Instant::now() < until && !crate::shutdown::leaving() {
            let mut poll = libc::pollfd { fd: link.as_raw_fd(), events: libc::POLLIN, revents: 0 };
            // SAFETY: one descriptor, live for the call.
            if unsafe { libc::poll(&mut poll, 1, 50) } > 0 {
                return true;
            }
        }
        false
    }

    /// Why the new process, which could have `keys`, must not take over: a
    /// customer-controlled database that is open here would stay closed there.
    #[cfg(feature = "tde")]
    fn keys_refuse(keys: &[(String, Result<(), String>)]) -> Option<String> {
        let open = crate::prepare::serving()?.open_customer_databases();
        let trials: Vec<_> =
            keys.iter()
                .map(|(database, result)| crate::core::tde::KeyTrial { database: database.clone(), result: result.clone() })
                .collect();
        crate::core::tde::replacement_refused(&trials, &open)
    }

    #[cfg(not(feature = "tde"))]
    fn keys_refuse(_: &[(String, Result<(), String>)]) -> Option<String> {
        None
    }

    /// This process ends for good: a new one still waiting to take over goes
    /// first, or it would find this one gone and serve on after a stop.
    pub fn end_started() {
        let started = STARTED.swap(0, Ordering::SeqCst);
        if started != 0 {
            tell!(UNKNOWN, "given up, the server was told to stop");
            // SAFETY: a child of this process; whoever ends it clears the
            // number before it is reaped.
            unsafe { libc::kill(started, libc::SIGKILL) };
        }
    }

    /// Last thing in `main`, the databases closed: if this was a handover,
    /// becomes its watcher. Returns when it was not (the process ends), a new
    /// process that was still to take over ended first: left alone, it would
    /// serve on after a stop.
    pub fn finish() {
        let offer = offered().take();
        let Some(offer) = offer.filter(|_| handing_over()) else {
            end_started();
            return;
        };
        let Offer { link, child, sockets: listening, open, .. } = offer;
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
        tell!(UNKNOWN, "this process could not become the watcher ({e}); it ends, and process {} goes on alone", child.id());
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
                send_report(report::REPLACED, &pid.to_string());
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
                tell!(UNKNOWN, "FAILED ({why}), and the server before it could not be started again: {e}");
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
                    tell!(UNKNOWN, "told to stop; stopping process {pid}");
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

    #[cfg(test)]
    mod tests {
        use super::*;

        /// What the new process says of a key is what the old one reads, on
        /// one line whatever the key service answered.
        #[test]
        fn what_is_said_of_a_key_is_read_back() {
            assert_eq!(read_key_line(&key_line("alpha", &Ok(()))), Some(("alpha".into(), Ok(()))));
            let line = key_line("beta_2", &Err("its key service said\r\n503 later".into()));
            assert!(!line.contains(['\r', '\n']), "{line:?}");
            assert_eq!(read_key_line(&line), Some(("beta_2".into(), Err("its key service said  503 later".into()))));
            let long = key_line("c", &Err("\u{e9}".repeat(9000)));
            assert!(long.len() < 4096, "{}", long.len());
            assert!(read_key_line(&long).is_some());
            for other in ["S", "k", "K", "N x", ""] {
                assert_eq!(read_key_line(other), None, "{other:?}");
            }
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
    pub fn take_data(_root: &std::path::Path) {}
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
    pub fn end_started() {}
    pub fn progress(_text: &str) {}
    pub fn finish() {}
}
#[cfg(not(unix))]
pub use none::*;
