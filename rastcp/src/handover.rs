//! What a process needs to be replaced without refusing a connection: its
//! listening sockets passed on, and the service manager told which process
//! is the service now.
//!
//! A listening socket belongs to the kernel, not to the process that made
//! it. While any process holds it, clients connect: a connection nobody has
//! accepted yet waits in the socket's queue, and whichever process accepts
//! next takes it. So a process that hands its sockets on, instead of closing
//! them for the next one to bind, refuses nobody in between.
//!
//! - The process leaving finds every socket it listens on
//!   ([`listening_sockets`]), whichever protocol made it, and starts the
//!   next one with them inherited ([`Inheritable`]).
//! - The one arriving puts them where its listeners are made ([`adopt`]):
//!   [`TcpServerBuilder`](crate::server::TcpServerBuilder),
//!   [`SocketFile::bind`](crate::net::SocketFile::bind) and [`bind::tcp`](crate::bind::tcp)
//!   take the socket of an address from there before they bind one.
//! - The two talk over a socket in lines ([`send_line`], [`read_line`]).
//!
//! The server (`rasterizeddb_core::handover`) and the gateway
//! (`rasterizeddb_gateway::handover`, which passes its sockets as messages
//! instead) are both built on this. Unix only.

use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpListener};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::net::UnixListener;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};

// ---------------------------------------------------------------------------
// Lines
// ---------------------------------------------------------------------------

/// Sends `line` in one write: a peer that takes what one `recvmsg` returns
/// would read a newline written apart as the (empty) next line.
pub fn send_line(s: &mut impl Write, line: &str) -> Result<(), String> {
    s.write_all(format!("{line}\n").as_bytes()).map_err(|e| format!("the handover socket: {e}"))
}

/// One line, read a byte at a time: nothing past its end is taken, so a
/// descriptor sent with the next message is still there to receive.
pub fn read_line(s: &mut impl Read) -> Result<String, String> {
    let mut out = Vec::new();
    let mut b = [0u8; 1];
    loop {
        match s.read(&mut b) {
            Ok(0) => return Err("the other process closed the handover socket".into()),
            Ok(_) if b[0] == b'\n' => return String::from_utf8(out).map_err(|e| e.to_string()),
            Ok(_) if out.len() > 4096 => return Err("an overlong line on the handover socket".into()),
            Ok(_) => out.push(b[0]),
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(format!("the handover socket: {e}")),
        }
    }
}

// ---------------------------------------------------------------------------
// The service manager
// ---------------------------------------------------------------------------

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
    let other = |e: io::Error| e.to_string();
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
            Err(io::Error::other("an abstract notify socket off Linux"))
        }
    } else {
        socket.send_to(message.as_bytes(), Path::new(&path))
    };
    sent.map(|_| ()).map_err(|e| format!("telling the service manager of process {pid}: {e}"))
}

// ---------------------------------------------------------------------------
// The sockets, in the process leaving
// ---------------------------------------------------------------------------

fn int_option(fd: RawFd, level: libc::c_int, name: libc::c_int) -> Option<libc::c_int> {
    let mut value: libc::c_int = 0;
    let mut len = std::mem::size_of::<libc::c_int>() as libc::socklen_t;
    // SAFETY: `value` and `len` are live for the call and sized as it says.
    let status = unsafe { libc::getsockopt(fd, level, name, (&mut value as *mut libc::c_int).cast(), &mut len) };
    (status == 0).then_some(value)
}

/// A copy of every socket this process listens on, whoever made it, each
/// with the longest queue the system allows: it is about to hold the
/// connections nobody accepts for a while.
pub fn listening_sockets() -> io::Result<Vec<OwnedFd>> {
    let mut found: Vec<OwnedFd> = Vec::new();
    let mut numbers = Vec::new();
    for entry in std::fs::read_dir("/dev/fd")? {
        if let Some(fd) = entry?.file_name().to_str().and_then(|n| n.parse::<RawFd>().ok()) {
            numbers.push(fd);
        }
    }
    for fd in numbers {
        // A copy made below may have got a number that was listed: the
        // listing's own, closed since.
        if found.iter().any(|f| f.as_raw_fd() == fd) {
            continue;
        }
        if int_option(fd, libc::SOL_SOCKET, libc::SO_ACCEPTCONN) != Some(1) {
            continue;
        }
        // SAFETY: plain calls on a descriptor number; one closed meanwhile
        // fails with EBADF, and the copy is owned from here on.
        let copy = unsafe {
            libc::listen(fd, libc::c_int::MAX);
            libc::fcntl(fd, libc::F_DUPFD_CLOEXEC, 3)
        };
        if copy >= 0 {
            // SAFETY: just made, and nothing else owns it.
            found.push(unsafe { OwnedFd::from_raw_fd(copy) });
        }
    }
    Ok(found)
}

/// Descriptors the next `exec` or spawned process inherits, for as long as
/// this lives: closed on exec again when it is dropped.
pub struct Inheritable<'a>(&'a [&'a OwnedFd]);

impl<'a> Inheritable<'a> {
    pub fn new(fds: &'a [&'a OwnedFd]) -> io::Result<Inheritable<'a>> {
        let me = Inheritable(fds);
        for fd in fds {
            set_cloexec(fd.as_raw_fd(), false)?;
        }
        Ok(me)
    }
}

impl Drop for Inheritable<'_> {
    fn drop(&mut self) {
        for fd in self.0 {
            let _ = set_cloexec(fd.as_raw_fd(), true);
        }
    }
}

fn set_cloexec(fd: RawFd, on: bool) -> io::Result<()> {
    // SAFETY: a flag change on a descriptor.
    match unsafe { libc::fcntl(fd, libc::F_SETFD, if on { libc::FD_CLOEXEC } else { 0 }) } {
        -1 => Err(io::Error::last_os_error()),
        _ => Ok(()),
    }
}

/// A descriptor this process was started with, taken as its own and closed
/// on exec from here on. An error for a number that is not open.
///
/// # Safety
///
/// Nothing else in the process may own `fd`: it must be one the process that
/// started this one left open for it, taken once.
pub unsafe fn inherited(fd: RawFd) -> io::Result<OwnedFd> {
    if fd < 3 {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, "a standard descriptor"));
    }
    set_cloexec(fd, true)?;
    // SAFETY: open (the call above succeeded), and the caller's promise.
    Ok(unsafe { OwnedFd::from_raw_fd(fd) })
}

// ---------------------------------------------------------------------------
// The sockets, in the process arriving
// ---------------------------------------------------------------------------

enum Adopted {
    Tcp(SocketAddr, TcpListener),
    Unix(PathBuf, UnixListener),
}

static ADOPTED: Mutex<Vec<Adopted>> = Mutex::new(Vec::new());
/// Whether a socket file outlives the process that made it: another process
/// listens on it.
static KEEP_SOCKET_FILES: AtomicBool = AtomicBool::new(false);

fn adopted() -> std::sync::MutexGuard<'static, Vec<Adopted>> {
    ADOPTED.lock().unwrap_or_else(|e| e.into_inner())
}

/// Keeps `sockets` for the listeners this process makes from now on. Returns
/// what each is, for the log.
pub fn adopt(sockets: Vec<OwnedFd>) -> io::Result<Vec<String>> {
    let mut names = Vec::new();
    for fd in sockets {
        let socket = socket2::SockRef::from(&fd);
        let addr = socket.local_addr()?;
        socket.set_nonblocking(true)?;
        if let Some(addr) = addr.as_socket() {
            names.push(addr.to_string());
            adopted().push(Adopted::Tcp(addr, TcpListener::from(fd)));
        } else if let Some(path) = addr.as_pathname().map(Path::to_path_buf) {
            names.push(format!("unix:{}", path.display()));
            adopted().push(Adopted::Unix(path, UnixListener::from(fd)));
        }
    }
    Ok(names)
}

/// The adopted socket for `addr`, if there is one (left).
pub fn take_tcp(addr: SocketAddr) -> Option<TcpListener> {
    let mut all = adopted();
    let at = all.iter().position(|a| matches!(a, Adopted::Tcp(x, _) if *x == addr))?;
    match all.swap_remove(at) {
        Adopted::Tcp(_, l) => Some(l),
        Adopted::Unix(..) => None,
    }
}

/// The adopted socket listening on `path`, if there is one (left).
pub(crate) fn take_unix(path: &Path) -> Option<UnixListener> {
    let mut all = adopted();
    let at = all.iter().position(|a| matches!(a, Adopted::Unix(x, _) if x == path))?;
    match all.swap_remove(at) {
        Adopted::Unix(_, l) => Some(l),
        Adopted::Tcp(..) => None,
    }
}

/// Closes the adopted sockets on `port`: the configuration now listens on
/// another address of it (every address, say, where it was one), which the
/// kernel refuses while they are open. Whether there were any.
pub(crate) fn give_up_port(port: u16) -> bool {
    let mut all = adopted();
    let before = all.len();
    all.retain(|a| !matches!(a, Adopted::Tcp(x, _) if x.port() == port));
    all.len() != before
}

/// Everything adopted and not taken, to pass on again.
pub fn take_all() -> Vec<OwnedFd> {
    std::mem::take(&mut *adopted())
        .into_iter()
        .map(|a| match a {
            Adopted::Tcp(_, l) => l.into(),
            Adopted::Unix(_, l) => l.into(),
        })
        .collect()
}

/// Ends the reading half of every connection accepted on `ports` or on the
/// unix sockets `paths`: what a client already sent is still read, then its
/// connection's handler finds the end of the stream, as when the client had
/// closed its end, and answers what it read. For protocols whose handlers
/// watch nothing else.
pub fn end_reads(ports: &[u16], paths: &[PathBuf]) -> io::Result<()> {
    let mut numbers = Vec::new();
    for entry in std::fs::read_dir("/dev/fd")? {
        if let Some(fd) = entry?.file_name().to_str().and_then(|n| n.parse::<RawFd>().ok()) {
            numbers.push(fd);
        }
    }
    for fd in numbers {
        // Looked at and ended through a copy: the number may be closed and
        // given to something else at any moment, what the copy is may not.
        // SAFETY: a call on a descriptor number; the copy is owned below.
        let copy = unsafe { libc::fcntl(fd, libc::F_DUPFD_CLOEXEC, 3) };
        if copy < 0 {
            continue;
        }
        // SAFETY: just made, and nothing else owns it.
        let copy = unsafe { OwnedFd::from_raw_fd(copy) };
        if int_option(copy.as_raw_fd(), libc::SOL_SOCKET, libc::SO_ACCEPTCONN) != Some(0) {
            continue;
        }
        let socket = socket2::SockRef::from(&copy);
        let Ok(at) = socket.local_addr() else { continue };
        let ours = at.as_socket().is_some_and(|a| ports.contains(&a.port()))
            || at.as_pathname().is_some_and(|p| paths.iter().any(|x| x == p));
        if ours {
            let _ = socket.shutdown(std::net::Shutdown::Read);
        }
    }
    Ok(())
}

/// Closes what no listener took: addresses the configuration no longer
/// names. Returns them.
pub fn drop_rest() -> Vec<String> {
    let rest = std::mem::take(&mut *adopted());
    rest.into_iter()
        .map(|a| match a {
            Adopted::Tcp(addr, _) => addr.to_string(),
            Adopted::Unix(path, _) => {
                let _ = std::fs::remove_file(&path);
                format!("unix:{}", path.display())
            }
        })
        .collect()
}

/// Socket files are left where they are when their listeners are dropped:
/// another process has the sockets.
pub fn keep_socket_files() {
    KEEP_SOCKET_FILES.store(true, Ordering::Release);
}

pub(crate) fn keeps_socket_files() -> bool {
    KEEP_SOCKET_FILES.load(Ordering::Acquire)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::TcpStream;

    /// A connection made before anyone accepts, on a socket found by its
    /// number and handed over as one, is accepted where the socket went.
    #[test]
    fn a_socket_found_and_adopted_brings_its_queue() {
        let first = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = first.local_addr().unwrap();
        let mut waiting = TcpStream::connect(addr).unwrap();
        // Other tests of this process listen too: only this one is taken.
        let mine: Vec<OwnedFd> = listening_sockets()
            .unwrap()
            .into_iter()
            .filter(|fd| socket2::SockRef::from(fd).local_addr().is_ok_and(|a| a.as_socket() == Some(addr)))
            .collect();
        assert_eq!(mine.len(), 1);
        drop(first);
        assert_eq!(adopt(mine).unwrap(), [addr.to_string()]);
        let taken = take_tcp(addr).expect("the adopted socket");
        assert!(take_tcp(addr).is_none(), "taken once");
        taken.set_nonblocking(false).unwrap();
        let (mut served, _) = taken.accept().unwrap();
        waiting.write_all(b"hi").unwrap();
        let mut got = [0u8; 2];
        served.read_exact(&mut got).unwrap();
        assert_eq!(&got, b"hi");
    }

    /// An adopted socket on one address does not keep every address of its
    /// port from being bound.
    #[test]
    fn another_address_of_an_adopted_port_can_be_bound() {
        let first = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = first.local_addr().unwrap();
        adopt(vec![first.into()]).unwrap();
        let every = SocketAddr::from(([0, 0, 0, 0], addr.port()));
        assert!(TcpListener::bind(every).is_err());
        assert!(give_up_port(addr.port()));
        TcpListener::bind(every).expect("the port, on every address");
    }

    #[test]
    fn a_socket_file_is_adopted_where_it_stands() {
        use crate::net::SocketFile;
        let path = std::env::temp_dir().join(format!("rastcp-handover-{}.sock", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let (first, file) = SocketFile::bind(&path, 0o600, None).unwrap();
        // As a process leaving does: the file stays though its owner goes.
        std::mem::forget(file);
        let _waiting = std::os::unix::net::UnixStream::connect(&path).unwrap();
        adopt(vec![first.into()]).unwrap();
        let (second, file) = SocketFile::bind(&path, 0o600, None).expect("adopted, not refused as live");
        second.set_nonblocking(false).unwrap();
        second.accept().expect("the waiting connection");
        drop(file);
        assert!(!path.exists(), "removed with its new owner");
    }

    #[test]
    fn lines_do_not_read_ahead() {
        let (mut a, mut b) = std::os::unix::net::UnixStream::pair().unwrap();
        send_line(&mut a, "one").unwrap();
        send_line(&mut a, "two").unwrap();
        assert_eq!(read_line(&mut b).unwrap(), "one");
        assert_eq!(read_line(&mut b).unwrap(), "two");
        drop(a);
        assert!(read_line(&mut b).is_err());
    }
}
