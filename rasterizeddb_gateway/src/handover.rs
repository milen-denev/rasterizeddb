//! An update with no refused connection: a running gateway hands its
//! listening sockets to a new process and drains (sharding-plan R10).
//!
//! On `SIGUSR2` the running gateway (the *old* one) starts the binary at its
//! own path again, with its own arguments, and the two talk over a Unix
//! socket in a private directory:
//!
//! 1. The old one sends every TCP socket it listens on, the sockets
//!    themselves (`SCM_RIGHTS`). They are the same kernel sockets, so a
//!    connection queued on one while the old process stops accepting is
//!    accepted by the new process: none is reset. Two processes that each
//!    bind the port (`SO_REUSEPORT`) lose whatever is queued on the old
//!    one's sockets when it closes them.
//! 2. The new one reads what it was configured with (the map, the
//!    certificates, the token and salt files) and, if all of that loads,
//!    asks for the configuration store if it has one. Only one process can
//!    open it, so the old one writes what its extension keeps in memory,
//!    closes the store and says so.
//! 3. The new one starts as any gateway does and says it is ready.
//! 4. The old one tells the service manager which process is the service
//!    now (`MAINPID=`) and stops accepting. With `handover_linger_secs` it
//!    then goes on serving the sessions it has ([`crate::linger`]); without,
//!    or in the end, it drains as it does on `SIGTERM`:
//!    idle sessions close, a session in a transaction ends with it, and at
//!    the drain deadline the rest are closed. Before it exits it sends what
//!    its extension counted since step 2, for the new one to keep.
//!
//! **A new process that fails changes nothing.** It is ended and waited for,
//! the old one opens its store and its API again if it had closed them, and
//! goes on serving. Only when the store does not open again does it drain
//! and exit with an error, for the service manager to start the service.
//!
//! **Whose child it is.** systemd learns of a service's death from its own
//! children. A process the old one starts is the old one's child, and when
//! that one is gone and the new one then dies, nobody restarts it. So the
//! old one starts it through a process that ends at once
//! ([`start_and_leave`]): the new one is systemd's child from then on. The
//! old one follows it by a handle on the process ([`Follow`]), and if it
//! dies while the old one still drains, the old one closes what is left and
//! exits with an error, so that the service is started again.
//!
//! **Versions.** The old one asks the binary first (`--supports
//! handover-link`) and tells it in [`ENV_LINK`] that it speaks this version.
//! A binary that does not know the question (up to 1.2.9) gets the exchange
//! it knows: the clients' listeners only, no sign of life while the store
//! closes, and the other addresses closed for it to bind.

use std::ffi::{OsStr, OsString};
use std::io::{BufRead, BufReader, IoSlice, IoSliceMut, Write};
use std::mem::MaybeUninit;
use std::net::{SocketAddr, TcpListener};
use std::os::fd::{AsFd, OwnedFd};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

pub use rastcp::handover::{manager_allows, notify_main_pid};
use rastcp::handover::{read_line, send_line};
use rustix::net::{RecvAncillaryBuffer, RecvAncillaryMessage, RecvFlags, SendAncillaryBuffer, SendAncillaryMessage, SendFlags, recvmsg, sendmsg};
use rustix::process::{Pid, Signal};

/// The environment variable naming the socket a new process is handed its
/// listeners on. Set only by a gateway handing over.
pub const ENV: &str = "RDB_GATEWAY_HANDOVER";
/// The version of the exchange the old process speaks, when it is not the
/// first: `2`, or `3` when it can stay with its sessions afterwards
/// (`linger`).
pub const ENV_LINK: &str = "RDB_GATEWAY_HANDOVER_V";
/// `<this> <program> <arguments…>` as a process's arguments: it starts the
/// program and ends ([`start_and_leave`]).
pub const START: &str = "--handover-start";
/// How long each step of the exchange may take.
const STEP: Duration = Duration::from_secs(20);
/// How often the old process says that it is still closing its store.
const ALIVE: Duration = Duration::from_secs(5);
/// The largest extension state taken over, a guard against a bad length.
const MAX_STATE: usize = 64 << 20;

fn other(e: impl std::fmt::Display) -> String {
    e.to_string()
}

// ---------------------------------------------------------------------------
// A process followed to its end
// ---------------------------------------------------------------------------

/// Another process, by a handle that stays its own when its id is given to
/// another (Linux's pidfd), so that its end is seen, and a signal reaches it,
/// whoever's child it is.
pub struct Follow {
    pid: Option<u32>,
    #[cfg(target_os = "linux")]
    handle: Option<OwnedFd>,
    /// Where it was started directly: reaped here.
    child: Mutex<Option<Child>>,
    gone: AtomicBool,
}

impl Follow {
    /// `pid`, which must be alive or not yet reaped now.
    pub(crate) fn process(pid: u32, child: Option<Child>) -> Follow {
        Follow {
            pid: Some(pid),
            #[cfg(target_os = "linux")]
            handle: raw(pid).and_then(|p| rustix::process::pidfd_open(p, rustix::process::PidfdFlags::empty()).ok()),
            child: Mutex::new(child),
            gone: AtomicBool::new(false),
        }
    }

    /// The process at the other end of `link`, connected to it.
    fn peer(link: &UnixStream) -> Follow {
        #[cfg(target_os = "linux")]
        if let Ok(who) = rustix::net::sockopt::socket_peercred(link)
            && let Ok(pid) = u32::try_from(who.pid.as_raw_pid())
        {
            return Follow::process(pid, None);
        }
        let _ = link;
        Follow {
            pid: None,
            #[cfg(target_os = "linux")]
            handle: None,
            child: Mutex::new(None),
            gone: AtomicBool::new(false),
        }
    }

    pub fn pid(&self) -> Option<u32> {
        self.pid
    }

    /// Its end of the link closed: it is gone, where nothing better tells.
    pub(crate) fn link_closed(&self) {
        #[cfg(target_os = "linux")]
        if self.handle.is_some() {
            return;
        }
        self.gone.store(true, Ordering::Release);
    }

    pub fn ended(&self) -> bool {
        if self.gone.load(Ordering::Acquire) {
            return true;
        }
        if let Some(child) = self.child.lock().unwrap_or_else(|e| e.into_inner()).as_mut() {
            let ended = matches!(child.try_wait(), Ok(Some(_)));
            if ended {
                self.gone.store(true, Ordering::Release);
            }
            return ended;
        }
        #[cfg(target_os = "linux")]
        if let Some(handle) = &self.handle {
            use rustix::event::{PollFd, PollFlags, Timespec, poll};
            let mut fds = [PollFd::new(handle, PollFlags::IN)];
            // Readable once the process has ended.
            let ended = matches!(poll(&mut fds, Some(&Timespec { tv_sec: 0, tv_nsec: 0 })), Ok(n) if n > 0);
            if ended {
                self.gone.store(true, Ordering::Release);
            }
            return ended;
        }
        self.pid.and_then(raw).is_some_and(|p| rustix::process::test_kill_process(p) == Err(rustix::io::Errno::SRCH))
    }

    pub fn signal(&self, signal: Signal) {
        if self.ended() {
            return;
        }
        #[cfg(target_os = "linux")]
        if let Some(handle) = &self.handle {
            let _ = rustix::process::pidfd_send_signal(handle, signal);
            return;
        }
        if let Some(p) = self.pid.and_then(raw) {
            let _ = rustix::process::kill_process(p, signal);
        }
    }

    /// Kills it and waits for its end, a few seconds at most.
    fn end(&self) {
        self.signal(Signal::KILL);
        let until = Instant::now() + Duration::from_secs(5);
        while !self.ended() && Instant::now() < until {
            std::thread::sleep(Duration::from_millis(5));
        }
    }
}

fn raw(pid: u32) -> Option<Pid> {
    i32::try_from(pid).ok().and_then(Pid::from_raw)
}

// ---------------------------------------------------------------------------
// The new process
// ---------------------------------------------------------------------------

/// What a new process was handed: the listeners by address, and the socket
/// it answers on.
pub struct Incoming {
    listeners: Vec<(SocketAddr, TcpListener)>,
    link: UnixStream,
    old: Arc<Follow>,
    /// The version of the exchange it speaks.
    version: u32,
}

/// What the old process says after this one serves.
pub enum After {
    /// It stays with its sessions, and answers on this socket; its own words.
    Lingers(UnixStream, String),
    /// It drains.
    Drains,
    /// It exits, and this is what its extension counted last.
    Counted(Vec<u8>),
}

impl Incoming {
    /// The handover this process was started for, if it was.
    pub fn from_env() -> Result<Option<Incoming>, String> {
        let Some(path) = std::env::var_os(ENV) else { return Ok(None) };
        let mut link = UnixStream::connect(&path).map_err(|e| format!("handover: {}: {e}", Path::new(&path).display()))?;
        link.set_read_timeout(Some(STEP)).map_err(other)?;
        link.set_write_timeout(Some(STEP)).map_err(other)?;
        // Before anything is read: what it sends next shows that the process
        // followed is the one that sent it.
        let old = Arc::new(Follow::peer(&link));
        let mut listeners = Vec::new();
        loop {
            let (line, fd) = receive(&link)?;
            if line == "E" {
                break;
            }
            let addr: SocketAddr = line.strip_prefix("L ").ok_or("handover: an unknown message")?.parse().map_err(other)?;
            let fd = fd.ok_or("handover: a listener came without its socket")?;
            let listener = TcpListener::from(fd);
            listener.set_nonblocking(true).map_err(other)?;
            listeners.push((addr, listener));
            send_line(&mut link, "k")?;
        }
        log::info!("handover: {} listening socket(s) taken over from the running gateway", listeners.len());
        let version = std::env::var(ENV_LINK).ok().and_then(|v| v.parse().ok()).unwrap_or(1);
        Ok(Some(Incoming { listeners, link, old, version }))
    }

    /// Asks the old process to close the configuration store; returns once
    /// it has. `wait` is how long it may be silent (it says every few seconds
    /// that it is still at it; a 1.2.9 gateway says nothing until it is done).
    pub fn take_store(&mut self, wait: Duration) -> Result<(), String> {
        self.link.set_read_timeout(Some(wait.max(Duration::from_secs(1)))).map_err(other)?;
        send_line(&mut self.link, "S")?;
        loop {
            match read_line(&mut self.link)?.as_str() {
                "k" => break,
                "w" => {}
                line => return Err(format!("handover: the running gateway did not release its configuration store: {line}")),
            }
        }
        self.link.set_read_timeout(Some(STEP)).map_err(other)
    }

    /// Whether the old process can stay with its sessions, if it is asked to.
    pub fn may_linger(&self) -> bool {
        self.version >= 3
    }

    /// The process that hands over.
    pub fn old(&self) -> Arc<Follow> {
        self.old.clone()
    }

    /// One inherited listener for `addr`, if any is left.
    pub fn listener(&mut self, addr: SocketAddr) -> Option<TcpListener> {
        let at = self.listeners.iter().position(|(a, _)| *a == addr)?;
        Some(self.listeners.swap_remove(at).1)
    }

    /// Every inherited listener for `addr`.
    pub fn listeners(&mut self, addr: SocketAddr) -> Vec<TcpListener> {
        std::iter::from_fn(|| self.listener(addr)).collect()
    }

    /// The listeners nothing asked for.
    pub fn rest(&mut self) -> Vec<(SocketAddr, TcpListener)> {
        std::mem::take(&mut self.listeners)
    }

    /// Says this process serves, and then waits (on a thread of its own) for
    /// what the old one says after that: `told` gets it. `linger`: that one is
    /// to stay with its sessions for so long, and to end them over so long.
    pub fn ready(mut self, linger: Option<(Duration, Duration)>, mut told: impl FnMut(After) + Send + 'static) -> Result<(), String> {
        let linger = linger.filter(|_| self.may_linger());
        let offer = linger.map(|(time, spread)| format!(" L {} {}", time.as_secs(), spread.as_secs())).unwrap_or_default();
        send_line(&mut self.link, &format!("R {}{offer}", std::process::id()))?;
        self.link.set_read_timeout(None).map_err(other)?;
        std::thread::Builder::new()
            .name("gw-handover".into())
            .spawn(move || {
                if linger.is_some() {
                    match read_line(&mut self.link) {
                        // The follower of the link sees to its end.
                        Ok(line) if line.starts_with("L ") => return told(After::Lingers(self.link, line)),
                        _ => told(After::Drains),
                    }
                }
                let mut r = BufReader::new(self.link);
                if let Some(state) = last_counts(&mut r) {
                    told(After::Counted(state));
                }
                // It holds its end until it exits.
                let _ = std::io::copy(&mut r, &mut std::io::sink());
                self.old.link_closed();
            })
            .map(|_| ())
            .map_err(other)
    }
}

/// `F <length>` and that many bytes, if the old process sent them.
fn last_counts(r: &mut impl BufRead) -> Option<Vec<u8>> {
    let mut line = String::new();
    r.read_line(&mut line).ok().filter(|n| *n > 0)?;
    let len = line.trim().strip_prefix("F ")?.parse::<usize>().ok()?;
    if len == 0 || len > MAX_STATE {
        return None;
    }
    let mut state = vec![0u8; len];
    r.read_exact(&mut state).ok()?;
    Some(state)
}

fn receive(link: &UnixStream) -> Result<(String, Option<OwnedFd>), String> {
    let mut space = [MaybeUninit::<u8>::uninit(); rustix::cmsg_space!(ScmRights(1))];
    let mut control = RecvAncillaryBuffer::new(&mut space);
    let mut bytes = [0u8; 128];
    let got = recvmsg(link, &mut [IoSliceMut::new(&mut bytes)], &mut control, RecvFlags::CMSG_CLOEXEC)
        .map_err(|e| format!("the handover socket: {e}"))?;
    if got.bytes == 0 {
        return Err("the running gateway closed the handover socket".into());
    }
    let mut fd = None;
    for message in control.drain() {
        if let RecvAncillaryMessage::ScmRights(fds) = message {
            fd = fds.into_iter().next().or(fd);
        }
    }
    let mut line = std::str::from_utf8(&bytes[..got.bytes]).map_err(other)?.to_string();
    // A 1.2.7 gateway writes a line and its newline apart, so the message
    // may end early: its rest is read here, not left for the next answer.
    if !line.ends_with('\n') {
        line.push_str(&read_line(&mut &*link)?);
    }
    Ok((line.trim_end_matches('\n').to_string(), fd))
}

// ---------------------------------------------------------------------------
// The process in between
// ---------------------------------------------------------------------------

/// [`START`]: starts `args` (a program and its arguments), says its id on
/// standard input, a socket of the old process, and ends once that one
/// follows it (or is gone). Until then this process does not reap it, so the
/// id stays its own. The exit code.
pub fn start_and_leave(args: &[String]) -> i32 {
    let Some((program, args)) = args.split_first() else { return 2 };
    let Ok(link) = std::io::stdin().as_fd().try_clone_to_owned() else { return 2 };
    let mut link = UnixStream::from(link);
    let _ = link.set_read_timeout(Some(STEP));
    match Command::new(program).args(args).stdin(Stdio::null()).spawn() {
        Ok(child) => {
            let _ = send_line(&mut link, &format!("p {}", child.id()));
            let _ = read_line(&mut link);
            0
        }
        Err(e) => {
            let _ = send_line(&mut link, &format!("f {}", e.to_string().replace('\n', " ")));
            1
        }
    }
}

/// Starts `program` as nobody's child but the service manager's.
fn start_apart(program: &OsStr, args: &[OsString], path: &Path, link: bool) -> Result<Follow, String> {
    let (mut mine, theirs) = UnixStream::pair().map_err(other)?;
    mine.set_read_timeout(Some(STEP)).map_err(other)?;
    mine.set_write_timeout(Some(STEP)).map_err(other)?;
    // The program this process runs, not the file now at its path: that one
    // may be older, and not know `START`.
    let mut command = Command::new("/proc/self/exe");
    command.arg(START).arg(program).args(args).stdin(Stdio::from(OwnedFd::from(theirs)));
    tell(&mut command, path, link);
    let mut between = command.spawn().map_err(other)?;
    // It holds a copy of `theirs`, whose end must be seen here.
    drop(command);
    let said = read_line(&mut mine);
    let started = match &said {
        Ok(line) => match (line.strip_prefix("p ").and_then(|p| p.parse::<u32>().ok()), line.strip_prefix("f ")) {
            (Some(pid), _) => Ok(Follow::process(pid, None)),
            (None, Some(e)) => Err(e.to_string()),
            (None, None) => Err(format!("the starting process said {line:?}")),
        },
        Err(e) => Err(format!("the starting process: {e}")),
    };
    // Followed now: it may end.
    let _ = send_line(&mut mine, "k");
    drop(mine);
    let until = Instant::now() + Duration::from_secs(5);
    while matches!(between.try_wait(), Ok(None)) {
        if Instant::now() >= until {
            let _ = between.kill();
            let _ = between.wait();
            break;
        }
        std::thread::sleep(Duration::from_millis(2));
    }
    started
}

fn tell(command: &mut Command, path: &Path, link: bool) {
    command.env(ENV, path);
    // This process may have been started by a handover itself.
    match link {
        true => command.env(ENV_LINK, if cfg!(feature = "config_api") { "3" } else { "2" }),
        false => command.env_remove(ENV_LINK),
    };
}

fn start(program: &OsStr, args: &[OsString], path: &Path, link: bool) -> Result<Follow, String> {
    if cfg!(target_os = "linux") && Path::new("/proc/self/exe").exists() {
        return start_apart(program, args, path, link);
    }
    let mut command = Command::new(program);
    command.args(args);
    tell(&mut command, path, link);
    let child = command.spawn().map_err(other)?;
    Ok(Follow::process(child.id(), Some(child)))
}

/// Whether the binary at `program` knows `feature`; an error when it does
/// not run at all.
fn asks(program: &OsStr, feature: &str, control: &Control) -> Result<bool, String> {
    let mut child = Command::new(program)
        .args(["--supports", feature])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .map_err(other)?;
    let until = Instant::now() + STEP;
    loop {
        match child.try_wait().map_err(other)? {
            // 1 is a "no", 2 what a build says that does not know the
            // question.
            Some(status) => {
                return match status.code() {
                    Some(0) => Ok(true),
                    Some(1 | 2) => Ok(false),
                    _ => Err(format!("it does not run ({status})")),
                };
            }
            None if Instant::now() >= until || control.stopped() => {
                let _ = child.kill();
                let _ = child.wait();
                return Err("it did not say what it supports".into());
            }
            None => std::thread::sleep(Duration::from_millis(5)),
        }
    }
}

// ---------------------------------------------------------------------------
// The old process
// ---------------------------------------------------------------------------

/// Ends an exchange under way from another thread: the old process was asked
/// to stop. The new one is killed, and whoever waits for it finds that out.
#[derive(Default)]
pub struct Control {
    stopped: AtomicBool,
    new: Mutex<Option<Arc<Follow>>>,
}

impl Control {
    pub fn stop(&self) {
        self.stopped.store(true, Ordering::SeqCst);
        if let Some(new) = &*self.new.lock().unwrap_or_else(|e| e.into_inner()) {
            new.signal(Signal::KILL);
        }
    }

    pub fn stopped(&self) -> bool {
        self.stopped.load(Ordering::SeqCst)
    }

    pub async fn until_stopped(&self) {
        while !self.stopped() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    fn started(&self, new: &Arc<Follow>) {
        *self.new.lock().unwrap_or_else(|e| e.into_inner()) = Some(new.clone());
        // Stopped in between: `stop` found nobody to kill.
        if self.stopped() {
            new.signal(Signal::KILL);
        }
    }
}

/// A handover that reached "ready": the new process, and the socket the old
/// one's last counts go over.
pub struct Handed {
    link: UnixStream,
    pub pid: u32,
    dir: PathBuf,
    pub new: Arc<Follow>,
    kept: Vec<(SocketAddr, OwnedFd)>,
    /// How long the new process asks this one to stay, and over how long to
    /// end its sessions then.
    pub linger: Option<(Duration, Duration)>,
}

impl Handed {
    /// The socket to the new process, for this one to answer on while it
    /// stays ([`crate::linger`]).
    pub fn link(&self) -> Result<UnixStream, String> {
        self.link.set_read_timeout(None).map_err(other)?;
        self.link.try_clone().map_err(other)
    }

    /// The new process is the service: this one's copies of the listening
    /// sockets close.
    pub fn settled(&mut self) {
        self.kept.clear();
    }

    /// The new process serves, but cannot stay: it is ended, for this one to
    /// go on.
    pub fn undo(self, e: String) -> Refused {
        self.new.end();
        let _ = std::fs::remove_dir_all(&self.dir);
        Refused::StoreGone(e, self.kept)
    }

    /// The extension's state at exit, for the new process to keep.
    pub fn finish(mut self, state: &[u8]) {
        if self.linger.is_some() {
            // It was asked to stay and did not.
            let _ = send_line(&mut self.link, "D");
        }
        if !state.is_empty() {
            let _ = self.link.set_write_timeout(Some(STEP));
            let _ = self.link.write_all(format!("F {}\n", state.len()).as_bytes()).and_then(|_| self.link.write_all(state));
        }
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// Why a handover did not happen. The new process is gone by then.
pub enum Refused {
    /// Nothing changed: this process serves as before.
    StillServing(String),
    /// The store was closed for a new process that then failed. The
    /// listening sockets this process had when it began, where it handed them
    /// all over: what came to them meanwhile is still queued there.
    StoreGone(String, Vec<(SocketAddr, OwnedFd)>),
}

/// A private directory for the socket, under the runtime directory.
fn socket_dir() -> Result<PathBuf, String> {
    use std::os::unix::fs::DirBuilderExt;
    let base = std::env::var_os("RUNTIME_DIRECTORY")
        .or_else(|| std::env::var_os("XDG_RUNTIME_DIR"))
        .map(PathBuf::from)
        .unwrap_or_else(std::env::temp_dir);
    let dir = base.join(format!("rdb-gateway-handover-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::DirBuilder::new().mode(0o700).create(&dir).map_err(|e| format!("{}: {e}", dir.display()))?;
    Ok(dir)
}

/// The TCP sockets this process listens on, by address.
fn listening() -> Result<Vec<(SocketAddr, OwnedFd)>, String> {
    let all = rastcp::handover::listening_sockets().map_err(|e| format!("finding the listening sockets: {e}"))?;
    Ok(all
        .into_iter()
        .filter_map(|fd| {
            let addr = socket2::SockRef::from(&fd).local_addr().ok()?.as_socket()?;
            Some((addr, fd))
        })
        .collect())
}

/// The exchange up to the new process's first request after it has the
/// listeners.
pub struct Offer {
    link: UnixStream,
    new: Arc<Follow>,
    dir: PathBuf,
    /// The new process's id, once it said it serves.
    ready: Option<Ready>,
    /// It speaks this version, so it was given every listener.
    whole: bool,
    kept: Vec<(SocketAddr, OwnedFd)>,
}

/// Starts the new process and hands it the listeners, those of `clients`
/// alone to a build that knows no others. `Ok((_, true))` when it asked for
/// the store. Blocking: run it off the runtime's threads.
pub fn offer(clients: &[SocketAddr], control: &Control) -> Result<(Offer, bool), String> {
    manager_allows()?;
    let mut args = std::env::args_os();
    let program = args.next().ok_or("this process has no path to start again")?;
    let args: Vec<OsString> = args.collect();
    let whole = asks(&program, "handover-link", control).map_err(|e| format!("{}: {e}", Path::new(&program).display()))?;
    let mut kept = listening()?;
    if !whole {
        kept.retain(|(a, _)| clients.contains(a));
    }
    let dir = socket_dir()?;
    let path = dir.join("s");
    let fail = |e: String| {
        let _ = std::fs::remove_dir_all(&dir);
        e
    };
    let accept = UnixListener::bind(&path).map_err(|e| fail(format!("{}: {e}", path.display())))?;
    accept.set_nonblocking(true).map_err(|e| fail(other(e)))?;
    let new = start(&program, &args, &path, whole).map_err(|e| fail(format!("starting {}: {e}", Path::new(&program).display())))?;
    let new = Arc::new(new);
    control.started(&new);
    let give_up = |e: String| {
        new.end();
        fail(e)
    };
    let deadline = Instant::now() + STEP;
    let mut link = loop {
        match accept.accept() {
            Ok((s, _)) => break s,
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                if new.ended() {
                    return Err(fail("the new process ended before it took over".into()));
                }
                if Instant::now() >= deadline {
                    return Err(give_up("the new process did not connect".into()));
                }
                std::thread::sleep(Duration::from_millis(20));
            }
            Err(e) => return Err(give_up(other(e))),
        }
    };
    let step = (|| -> Result<(), String> {
        link.set_nonblocking(false).map_err(other)?;
        link.set_read_timeout(Some(STEP)).map_err(other)?;
        link.set_write_timeout(Some(STEP)).map_err(other)?;
        for (addr, listener) in &kept {
            let line = format!("L {addr}\n");
            let mut space = [MaybeUninit::<u8>::uninit(); rustix::cmsg_space!(ScmRights(1))];
            let mut control = SendAncillaryBuffer::new(&mut space);
            let fds = [listener.as_fd()];
            if !control.push(SendAncillaryMessage::ScmRights(&fds)) {
                return Err("no room for a socket in a handover message".into());
            }
            sendmsg(&link, &[IoSlice::new(line.as_bytes())], &mut control, SendFlags::empty())
                .map_err(|e| format!("handing over the listener on {addr}: {e}"))?;
            if read_line(&mut link)? != "k" {
                return Err("the new process did not take a listener".into());
            }
        }
        send_line(&mut link, "E")
    })();
    if let Err(e) = step {
        return Err(give_up(e));
    }
    let mut offer = Offer { link, new: new.clone(), dir: dir.clone(), ready: None, whole, kept };
    match offer.next() {
        Ok(Step::Store) => Ok((offer, true)),
        Ok(Step::Ready(ready)) => {
            offer.ready = Some(ready);
            Ok((offer, false))
        }
        Err(e) => Err(offer.abandon(e).0),
    }
}

enum Step {
    Store,
    Ready(Ready),
}

/// The new process serves: its id, and what it asks of this one
/// ([`Handed::linger`]).
type Ready = (u32, Option<(Duration, Duration)>);

/// `R <id>`, or `R <id> L <seconds> <seconds>`.
fn ready_of(line: &str) -> Option<Ready> {
    let words: Vec<&str> = line.split(' ').collect();
    let secs = |s: &str| s.parse().ok().map(Duration::from_secs);
    match words.as_slice() {
        ["R", pid] => Some((pid.parse().ok()?, None)),
        ["R", pid, "L", time, spread] => Some((pid.parse().ok()?, Some((secs(time)?, secs(spread)?)))),
        _ => None,
    }
}

/// Tells the new process every few seconds that the store is still being
/// closed, until dropped.
pub struct Alive {
    end: Option<std::sync::mpsc::Sender<()>>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl Drop for Alive {
    fn drop(&mut self) {
        // Joined, so nothing is written after the answer that follows.
        drop(self.end.take());
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

impl Offer {
    fn next(&mut self) -> Result<Step, String> {
        // Its start (a map to load, shards to reach) may take a while.
        self.link.set_read_timeout(Some(STEP * 6)).map_err(other)?;
        let line = read_line(&mut self.link)?;
        if line == "S" {
            return Ok(Step::Store);
        }
        ready_of(&line).map(Step::Ready).ok_or_else(|| format!("the new process sent {line:?}"))
    }

    /// Whether the new process was given every listener of this one, and not
    /// those of the PostgreSQL clients alone.
    pub fn whole(&self) -> bool {
        self.whole
    }

    /// Says that the store is still being closed, to a process that
    /// understands it.
    pub fn alive(&self) -> Option<Alive> {
        let mut link = self.link.try_clone().ok().filter(|_| self.whole)?;
        let (end, ended) = std::sync::mpsc::channel::<()>();
        let thread = std::thread::Builder::new()
            .name("gw-handover".into())
            .spawn(move || {
                while ended.recv_timeout(ALIVE) == Err(std::sync::mpsc::RecvTimeoutError::Timeout) {
                    if send_line(&mut link, "w").is_err() {
                        return;
                    }
                }
            })
            .ok()?;
        Some(Alive { end: Some(end), thread: Some(thread) })
    }

    /// The new process ended and waited for: the store and the addresses are
    /// free again.
    fn abandon(self, e: String) -> (String, Vec<(SocketAddr, OwnedFd)>) {
        self.new.end();
        let _ = std::fs::remove_dir_all(&self.dir);
        (e, if self.whole { self.kept } else { Vec::new() })
    }

    /// After the store was closed for it (`released`) or could not be
    /// (`Err`): waits for the new process to be ready.
    pub fn store_released(mut self, released: Result<(), String>) -> Result<Handed, Refused> {
        let gone = |offer: Offer, e: String| {
            let (e, kept) = offer.abandon(e);
            Err(Refused::StoreGone(e, kept))
        };
        if let Err(e) = released {
            let _ = send_line(&mut self.link, &format!("f {}", e.replace('\n', " ")));
            return gone(self, e);
        }
        if let Err(e) = send_line(&mut self.link, "k") {
            return gone(self, e);
        }
        match self.next() {
            Ok(Step::Ready(ready)) => Ok(self.handed(ready)),
            Ok(Step::Store) => gone(self, "the new process asked for the store twice".into()),
            Err(e) => gone(self, e),
        }
    }

    /// When the new process asked for no store: it is ready.
    pub fn without_store(self) -> Result<Handed, Refused> {
        match self.ready {
            Some(ready) => Ok(self.handed(ready)),
            None => Err(Refused::StillServing(self.abandon("the new process is not ready".into()).0)),
        }
    }

    fn handed(self, (pid, linger): Ready) -> Handed {
        let kept = if self.whole { self.kept } else { Vec::new() };
        Handed { link: self.link, pid, dir: self.dir, new: self.new, kept, linger }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Read;

    /// A listener sent over the socket is the same kernel socket: a
    /// connection made before the receiver ever accepted is accepted by it.
    #[test]
    fn a_listener_crosses_with_its_queue() {
        let dir = std::env::temp_dir().join(format!("rdb-gw-handover-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("s");
        let accept = UnixListener::bind(&path).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        // Queued on the listener before it is sent.
        let mut client = std::net::TcpStream::connect(addr).unwrap();
        let sender = std::thread::spawn(move || {
            let (mut link, _) = accept.accept().unwrap();
            let line = format!("L {addr}\n");
            let mut space = [MaybeUninit::<u8>::uninit(); rustix::cmsg_space!(ScmRights(1))];
            let mut control = SendAncillaryBuffer::new(&mut space);
            let fds = [listener.as_fd()];
            assert!(control.push(SendAncillaryMessage::ScmRights(&fds)));
            sendmsg(&link, &[IoSlice::new(line.as_bytes())], &mut control, SendFlags::empty()).unwrap();
            assert_eq!(read_line(&mut link).unwrap(), "k");
            drop(listener);
            send_line(&mut link, "E").unwrap();
            assert_eq!(read_line(&mut link).unwrap(), "R 7");
            link.write_all(b"F 3\nabc").unwrap();
        });
        // As `Incoming::from_env` reads it, without the environment.
        let mut link = UnixStream::connect(&path).unwrap();
        let (line, fd) = receive(&link).unwrap();
        assert_eq!(line, format!("L {addr}"));
        let taken = TcpListener::from(fd.unwrap());
        send_line(&mut link, "k").unwrap();
        assert_eq!(receive(&link).unwrap().0, "E");
        send_line(&mut link, "R 7").unwrap();
        let mut r = BufReader::new(link);
        let mut head = String::new();
        r.read_line(&mut head).unwrap();
        assert_eq!(head, "F 3\n");
        let mut state = [0u8; 3];
        r.read_exact(&mut state).unwrap();
        assert_eq!(&state, b"abc");
        sender.join().unwrap();
        // The sender's copy is closed; the queued connection is here.
        let (mut served, _) = taken.accept().unwrap();
        client.write_all(b"hi").unwrap();
        let mut got = [0u8; 2];
        served.read_exact(&mut got).unwrap();
        assert_eq!(&got, b"hi");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A 1.2.7 gateway writes a line and its newline apart. The newline is
    /// part of that line however late it comes, not an empty next answer.
    #[test]
    fn a_newline_that_comes_late_belongs_to_its_line() {
        let (mut old, mut new) = UnixStream::pair().unwrap();
        let sender = std::thread::spawn(move || {
            old.write_all(b"E").unwrap();
            std::thread::sleep(Duration::from_millis(100));
            old.write_all(b"\n").unwrap();
            send_line(&mut old, "k").unwrap();
        });
        assert_eq!(receive(&new).unwrap().0, "E");
        assert_eq!(read_line(&mut new).unwrap(), "k");
        sender.join().unwrap();
    }

    #[test]
    fn a_new_process_may_ask_the_old_one_to_stay() {
        assert_eq!(ready_of("R 7"), Some((7, None)));
        assert_eq!(ready_of("R 7 L 3600 300"), Some((7, Some((Duration::from_secs(3600), Duration::from_secs(300))))));
        assert!(ready_of("R 7 L 3600").is_none() && ready_of("R x").is_none() && ready_of("S").is_none());
    }

    /// A process is seen alive and seen gone, and a signal reaches it.
    #[test]
    fn a_process_is_followed_to_its_end() {
        let child = Command::new("sleep").arg("60").spawn().unwrap();
        let f = Follow::process(child.id(), Some(child));
        assert!(!f.ended());
        f.end();
        assert!(f.ended());
    }

    /// The old process says it is still closing its store; the new one waits
    /// on, and for no longer than it was told after the last sign.
    #[test]
    fn a_sign_of_life_keeps_the_new_process_waiting() {
        let (mut old, new) = UnixStream::pair().unwrap();
        let mut incoming = Incoming { listeners: Vec::new(), old: Arc::new(Follow::peer(&new)), link: new, version: 2 };
        let sender = std::thread::spawn(move || {
            assert_eq!(read_line(&mut old).unwrap(), "S");
            for _ in 0..4 {
                std::thread::sleep(Duration::from_millis(400));
                send_line(&mut old, "w").unwrap();
            }
            send_line(&mut old, "k").unwrap();
            old
        });
        incoming.take_store(Duration::from_secs(1)).unwrap();
        let _old = sender.join().unwrap();
        let began = Instant::now();
        assert!(incoming.take_store(Duration::from_secs(1)).is_err(), "nobody answers");
        assert!(began.elapsed() < Duration::from_secs(10));
    }
}
