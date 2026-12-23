//! An update with no refused connection: a running gateway hands its
//! listening sockets to a new process and drains (sharding-plan R10).
//!
//! On `SIGUSR2` the running gateway (the *old* one) starts the binary at its
//! own path again, with its own arguments, and the two talk over a Unix
//! socket in a private directory:
//!
//! 1. The old one sends every client listener it holds, the sockets
//!    themselves (`SCM_RIGHTS`). They are the same kernel sockets, so a
//!    connection queued on one while the old process stops accepting is
//!    accepted by the new process: none is reset. Two processes that each
//!    bind the port (`SO_REUSEPORT`) lose whatever is queued on the old
//!    one's sockets when it closes them.
//! 2. The new one asks for the configuration store if it has one. Only one
//!    process can open it, so the old one writes what its extension keeps in
//!    memory, closes the store and says so.
//! 3. The new one starts as any gateway does and says it is ready.
//! 4. The old one tells the service manager which process is the service
//!    now (`MAINPID=`), stops accepting and drains as it does on `SIGTERM`:
//!    idle sessions close, a session in a transaction ends with it, and at
//!    the drain deadline the rest are closed. Before it exits it sends what
//!    its extension counted since step 2, for the new one to keep.
//!
//! A new process that does not get as far as step 3 changes nothing a client
//! sees: the old one goes on serving. If it had closed its store by then it
//! cannot take it back, so it drains and exits with an error for the service
//! manager to start the service again, which is what an update was before
//! this.

use std::io::{BufRead, BufReader, IoSlice, IoSliceMut, Read, Write};
use std::mem::MaybeUninit;
use std::net::{SocketAddr, TcpListener};
use std::os::fd::{AsFd, OwnedFd};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command};
use std::time::{Duration, Instant};

use rustix::net::{RecvAncillaryBuffer, RecvAncillaryMessage, RecvFlags, SendAncillaryBuffer, SendAncillaryMessage, SendFlags, recvmsg, sendmsg};

/// The environment variable naming the socket a new process is handed its
/// listeners on. Set only by a gateway handing over.
pub const ENV: &str = "RDB_GATEWAY_HANDOVER";
/// How long each step of the exchange may take.
const STEP: Duration = Duration::from_secs(20);
/// How long the old process may take to close its configuration store: on a
/// busy disk its last syncs took more than half a minute, and it serves its
/// sessions meanwhile. Giving up then would leave neither process serving.
const STORE_CLOSES: Duration = Duration::from_secs(120);
/// The largest extension state taken over, a guard against a bad length.
const MAX_STATE: usize = 64 << 20;

fn other(e: impl std::fmt::Display) -> String {
    e.to_string()
}

fn send_line(s: &mut UnixStream, line: &str) -> Result<(), String> {
    // One write: `receive` takes what one recvmsg returns, and a newline
    // written apart would be read as the (empty) next line.
    s.write_all(format!("{line}\n").as_bytes()).map_err(|e| format!("the handover socket: {e}"))
}

/// One line, read a byte at a time: nothing past its end is taken, so a
/// descriptor sent with the next message is still there to receive.
fn read_line(s: &mut impl Read) -> Result<String, String> {
    let mut out = Vec::new();
    let mut b = [0u8; 1];
    loop {
        match s.read(&mut b) {
            Ok(0) => return Err("the other process closed the handover socket".into()),
            Ok(_) if b[0] == b'\n' => return String::from_utf8(out).map_err(other),
            Ok(_) if out.len() > 4096 => return Err("an overlong line on the handover socket".into()),
            Ok(_) => out.push(b[0]),
            Err(e) => return Err(format!("the handover socket: {e}")),
        }
    }
}

// ---------------------------------------------------------------------------
// The new process
// ---------------------------------------------------------------------------

/// What a new process was handed: the listeners by address, and the socket
/// it answers on.
pub struct Incoming {
    listeners: Vec<(SocketAddr, TcpListener)>,
    link: UnixStream,
}

impl Incoming {
    /// The handover this process was started for, if it was.
    pub fn from_env() -> Result<Option<Incoming>, String> {
        let Some(path) = std::env::var_os(ENV) else { return Ok(None) };
        let mut link = UnixStream::connect(&path).map_err(|e| format!("handover: {}: {e}", Path::new(&path).display()))?;
        link.set_read_timeout(Some(STEP)).map_err(other)?;
        link.set_write_timeout(Some(STEP)).map_err(other)?;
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
        Ok(Some(Incoming { listeners, link }))
    }

    /// Asks the old process to close the configuration store; returns once
    /// it has.
    pub fn take_store(&mut self) -> Result<(), String> {
        send_line(&mut self.link, "S")?;
        self.link.set_read_timeout(Some(STORE_CLOSES)).map_err(other)?;
        let answer = read_line(&mut self.link)?;
        self.link.set_read_timeout(Some(STEP)).map_err(other)?;
        match answer.as_str() {
            "k" => Ok(()),
            line => Err(format!("handover: the running gateway did not release its configuration store: {line}")),
        }
    }

    /// One inherited listener for `addr`, if any is left.
    pub fn listener(&mut self, addr: SocketAddr) -> Option<TcpListener> {
        let at = self.listeners.iter().position(|(a, _)| *a == addr)?;
        Some(self.listeners.swap_remove(at).1)
    }

    /// The listeners nothing asked for: of an address this configuration
    /// still listens on, they must be accepted from all the same (their
    /// queues hold connections); of one it dropped, they close.
    pub fn rest(&mut self) -> Vec<(SocketAddr, TcpListener)> {
        std::mem::take(&mut self.listeners)
    }

    /// Says this process serves, and then waits (on a thread of its own) for
    /// what the old one's extension counted while it drained: `keep` gets
    /// it once, when the old process exits.
    pub fn ready(mut self, keep: impl FnOnce(Vec<u8>) + Send + 'static) -> Result<(), String> {
        send_line(&mut self.link, &format!("R {}", std::process::id()))?;
        self.link.set_read_timeout(None).map_err(other)?;
        std::thread::Builder::new()
            .name("gw-handover".into())
            .spawn(move || {
                let mut r = BufReader::new(self.link);
                let mut line = String::new();
                match r.read_line(&mut line) {
                    Ok(n) if n > 0 => {}
                    _ => return,
                }
                let Some(len) = line.trim().strip_prefix("F ").and_then(|n| n.parse::<usize>().ok()) else { return };
                if len == 0 || len > MAX_STATE {
                    return;
                }
                let mut state = vec![0u8; len];
                if r.read_exact(&mut state).is_ok() {
                    keep(state);
                }
            })
            .map(|_| ())
            .map_err(other)
    }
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
// The old process
// ---------------------------------------------------------------------------

/// A handover that reached "ready": the new process, and the socket the old
/// one's last counts go over.
pub struct Handed {
    link: UnixStream,
    pub pid: u32,
    dir: PathBuf,
    // Kept so the new process is not a zombie of this one for long: reaped
    // if it ends before this process does.
    child: Child,
}

impl Handed {
    /// The extension's state at exit, for the new process to keep.
    pub fn finish(mut self, state: &[u8]) {
        if !state.is_empty() {
            let _ = self.link.set_write_timeout(Some(STEP));
            let _ = self.link.write_all(format!("F {}\n", state.len()).as_bytes()).and_then(|_| self.link.write_all(state));
        }
        let _ = self.child.try_wait();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// Why a handover did not happen.
pub enum Refused {
    /// Nothing changed: this process serves as before.
    StillServing(String),
    /// The store was closed for a new process that then failed: this one
    /// cannot serve its configuration API or keep its counts any more.
    StoreGone(String),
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

/// Whether a handover can be told to the service manager: under systemd a
/// service whose main process ends is stopped, new process and all, unless
/// it was told of the new main process first, which needs the unit's
/// `NotifyAccess=`. Not under a service manager there is nobody to tell.
pub fn manager_allows() -> Result<(), String> {
    if std::env::var_os("INVOCATION_ID").is_some() && std::env::var_os("NOTIFY_SOCKET").is_none() {
        return Err("this service's unit does not set NotifyAccess=main, so systemd could not be told of the new process".into());
    }
    Ok(())
}

/// Tells the service manager the service's main process is now `pid`.
pub fn notify_main_pid(pid: u32) -> Result<(), String> {
    let Some(path) = std::env::var_os("NOTIFY_SOCKET") else { return Ok(()) };
    let socket = std::os::unix::net::UnixDatagram::unbound().map_err(other)?;
    let message = format!("MAINPID={pid}\nREADY=1\n");
    let bytes = path.as_encoded_bytes();
    let sent = if let Some(name) = bytes.strip_prefix(b"@") {
        #[cfg(target_os = "linux")]
        {
            use std::os::linux::net::SocketAddrExt;
            let addr = std::os::unix::net::SocketAddr::from_abstract_name(name).map_err(other)?;
            socket.send_to_addr(message.as_bytes(), &addr)
        }
        #[cfg(not(target_os = "linux"))]
        {
            let _ = name;
            Err(std::io::Error::other("an abstract notify socket off Linux"))
        }
    } else {
        socket.send_to(message.as_bytes(), Path::new(&path))
    };
    sent.map(|_| ()).map_err(|e| format!("telling the service manager of process {pid}: {e}"))
}

/// The exchange up to the new process's first request after it has the
/// listeners: `Ok(true)` when it asked for the store.
pub struct Offer {
    link: UnixStream,
    child: Child,
    dir: PathBuf,
    /// The new process's id, once it said it serves.
    ready: Option<u32>,
}

/// Starts the new process and hands it `listeners`. Blocking: run it off
/// the runtime's threads.
pub fn offer(listeners: &[(SocketAddr, TcpListener)]) -> Result<(Offer, bool), String> {
    manager_allows()?;
    let mut args = std::env::args_os();
    let program = args.next().ok_or("this process has no path to start again")?;
    let dir = socket_dir()?;
    let path = dir.join("s");
    let fail = |dir: &Path, e: String| {
        let _ = std::fs::remove_dir_all(dir);
        e
    };
    let accept = UnixListener::bind(&path).map_err(|e| fail(&dir, format!("{}: {e}", path.display())))?;
    accept.set_nonblocking(true).map_err(|e| fail(&dir, other(e)))?;
    let mut child = Command::new(&program)
        .args(args)
        .env(ENV, &path)
        .spawn()
        .map_err(|e| fail(&dir, format!("starting {}: {e}", Path::new(&program).display())))?;
    let give_up = |child: &mut Child, dir: &Path, e: String| {
        let _ = child.kill();
        let _ = child.wait();
        let _ = std::fs::remove_dir_all(dir);
        e
    };
    let deadline = Instant::now() + STEP;
    let mut link = loop {
        match accept.accept() {
            Ok((s, _)) => break s,
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                if let Ok(Some(status)) = child.try_wait() {
                    return Err(fail(&dir, format!("the new process ended before it took over ({status})")));
                }
                if Instant::now() >= deadline {
                    return Err(give_up(&mut child, &dir, "the new process did not connect".into()));
                }
                std::thread::sleep(Duration::from_millis(20));
            }
            Err(e) => return Err(give_up(&mut child, &dir, other(e))),
        }
    };
    let step = (|| -> Result<bool, String> {
        link.set_nonblocking(false).map_err(other)?;
        link.set_read_timeout(Some(STEP)).map_err(other)?;
        link.set_write_timeout(Some(STEP)).map_err(other)?;
        for (addr, listener) in listeners {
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
        send_line(&mut link, "E")?;
        Ok(true)
    })();
    if let Err(e) = step {
        return Err(give_up(&mut child, &dir, e));
    }
    let mut offer = Offer { link, child, dir, ready: None };
    match offer.next() {
        Ok(Step::Store) => Ok((offer, true)),
        Ok(Step::Ready(pid)) => {
            offer.ready = Some(pid);
            Ok((offer, false))
        }
        Err(e) => Err(offer.abandon(e)),
    }
}

enum Step {
    Store,
    Ready(u32),
}

impl Offer {
    fn next(&mut self) -> Result<Step, String> {
        // Its start (a map to load, shards to reach) may take a while.
        self.link.set_read_timeout(Some(STEP * 6)).map_err(other)?;
        let line = read_line(&mut self.link)?;
        if line == "S" {
            return Ok(Step::Store);
        }
        line.strip_prefix("R ")
            .and_then(|p| p.parse().ok())
            .map(Step::Ready)
            .ok_or_else(|| format!("the new process sent {line:?}"))
    }

    fn abandon(mut self, e: String) -> String {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_dir_all(&self.dir);
        e
    }

    /// After the store was closed for it (`released`) or could not be
    /// (`Err`): waits for the new process to be ready.
    pub fn store_released(mut self, released: Result<(), String>) -> Result<Handed, Refused> {
        if let Err(e) = released {
            let _ = send_line(&mut self.link, &format!("f {}", e.replace('\n', " ")));
            return Err(Refused::StillServing(self.abandon(e)));
        }
        if let Err(e) = send_line(&mut self.link, "k") {
            return Err(Refused::StoreGone(self.abandon(e)));
        }
        match self.next() {
            Ok(Step::Ready(pid)) => Ok(self.handed(pid)),
            Ok(Step::Store) => Err(Refused::StoreGone(self.abandon("the new process asked for the store twice".into()))),
            Err(e) => Err(Refused::StoreGone(self.abandon(e))),
        }
    }

    /// When the new process asked for no store: it is ready.
    pub fn without_store(self) -> Result<Handed, Refused> {
        match self.ready {
            Some(pid) => Ok(self.handed(pid)),
            None => Err(Refused::StillServing(self.abandon("the new process is not ready".into()))),
        }
    }

    fn handed(self, pid: u32) -> Handed {
        Handed { link: self.link, pid, dir: self.dir, child: self.child }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
}
