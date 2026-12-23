//! Whether the client of the request being handled is still connected.
//!
//! A connection waits on its handler without reading the socket, so a client
//! that gives up and closes is not noticed until the handler returns: a
//! statement waiting on a lock, say, goes on waiting for nobody. The server
//! keeps a duplicate of each connection's descriptor ([`PeerProbe`]) and runs
//! every handler call with it in scope ([`current`]); a handler that runs long
//! asks it now and then ([`PeerProbe::gone`]), from inside its own loops, and
//! stops when the answer is yes.
//!
//! The probe looks at the socket under TLS without reading it. On Linux it
//! asks `poll` for `POLLRDHUP`, which the kernel sets once the peer has shut
//! its side (a closed or killed client), whatever bytes are still unread: a
//! client that pipelined a request, or sent a TLS close_notify, before closing
//! is still seen to have gone. Elsewhere it peeks: end-of-file or a reset is
//! gone, unread bytes are not (the conservative answer).

use std::sync::Arc;

tokio::task_local! {
    static PEER: Option<Arc<PeerProbe>>;
}

/// The probe of the connection whose request is being handled, when the
/// server made one (TCP and unix-socket connections on unix; none on other
/// platforms, or outside a handler).
pub fn current() -> Option<Arc<PeerProbe>> {
    PEER.try_with(Clone::clone).ok().flatten()
}

/// Runs `fut` with `probe` as [`current`].
pub(crate) fn scope<F: std::future::Future>(probe: Option<Arc<PeerProbe>>, fut: F) -> tokio::task::futures::TaskLocalFuture<Option<Arc<PeerProbe>>, F> {
    PEER.scope(probe, fut)
}

/// A duplicate of one connection's descriptor, to ask whether its peer has
/// gone.
#[derive(Debug)]
pub struct PeerProbe {
    #[cfg(unix)]
    fd: std::os::fd::OwnedFd,
}

impl PeerProbe {
    /// A probe of `fd`'s connection, or `None` when it cannot be duplicated
    /// (out of descriptors): the handler then runs as it did before.
    #[cfg(unix)]
    pub fn of(fd: std::os::fd::BorrowedFd<'_>) -> Option<Self> {
        fd.try_clone_to_owned().ok().map(|fd| PeerProbe { fd })
    }

    /// Whether the peer has closed or reset the connection. Answers at once,
    /// never waits: asked from inside a statement's own loops.
    #[cfg(target_os = "linux")]
    pub fn gone(&self) -> bool {
        use std::os::fd::AsRawFd;
        let mut pfd = libc::pollfd { fd: self.fd.as_raw_fd(), events: libc::POLLRDHUP, revents: 0 };
        // SAFETY: one pollfd owned here, a descriptor `self` keeps open, and
        // a zero timeout: the call returns at once.
        let ready = unsafe { libc::poll(&mut pfd, 1, 0) };
        ready > 0 && pfd.revents & (libc::POLLRDHUP | libc::POLLHUP | libc::POLLERR) != 0
    }

    #[cfg(all(unix, not(target_os = "linux")))]
    pub fn gone(&self) -> bool {
        use std::os::fd::AsRawFd;
        let mut byte = [0u8; 1];
        // SAFETY: a one-byte buffer owned here, a descriptor `self` keeps
        // open; MSG_DONTWAIT answers at once.
        let peeked = unsafe {
            libc::recv(self.fd.as_raw_fd(), byte.as_mut_ptr().cast(), 1, libc::MSG_PEEK | libc::MSG_DONTWAIT)
        };
        if peeked == 0 {
            return true;
        }
        if peeked > 0 {
            return false;
        }
        let e = std::io::Error::last_os_error();
        !matches!(e.kind(), std::io::ErrorKind::WouldBlock | std::io::ErrorKind::Interrupted)
    }

    #[cfg(not(unix))]
    pub fn gone(&self) -> bool {
        false
    }
}

/// Raises the soft limit on open descriptors to the hard one, for a process
/// that holds two per client (the connection and its [`PeerProbe`]): the
/// limit before and after, or `None` where there is none to raise.
pub fn raise_descriptor_limit() -> Option<(u64, u64)> {
    #[cfg(unix)]
    {
        let mut limit = libc::rlimit { rlim_cur: 0, rlim_max: 0 };
        // SAFETY: a valid out-pointer to an `rlimit`.
        if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) } != 0 {
            return None;
        }
        let before = limit.rlim_cur;
        if limit.rlim_cur < limit.rlim_max {
            limit.rlim_cur = limit.rlim_max;
            // SAFETY: a valid pointer to an `rlimit`; a soft limit at the
            // hard one is always permitted (where it is not, nothing changed).
            if unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &limit) } != 0 {
                return Some((before as u64, before as u64));
            }
        }
        Some((before as u64, limit.rlim_cur as u64))
    }
    #[cfg(not(unix))]
    {
        None
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;

    #[test]
    fn the_descriptor_limit_is_raised_to_the_hard_one() {
        let (before, after) = raise_descriptor_limit().unwrap();
        assert!(after >= before);
        assert_eq!(raise_descriptor_limit(), Some((after, after)));
    }
    use std::io::Write;
    use std::os::fd::AsFd;

    /// A connection whose peer is there, sent bytes and is still there, then
    /// closed: gone only at the last, unread bytes or not.
    #[test]
    fn a_closed_peer_is_gone_and_unread_bytes_do_not_hide_it() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let mut client = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (server, _) = listener.accept().unwrap();
        let probe = PeerProbe::of(server.as_fd()).unwrap();
        assert!(!probe.gone(), "connected");
        client.write_all(b"pipelined request").unwrap();
        std::thread::sleep(std::time::Duration::from_millis(50));
        assert!(!probe.gone(), "unread bytes from a client still there");
        drop(client);
        std::thread::sleep(std::time::Duration::from_millis(50));
        assert!(probe.gone(), "closed, with its bytes still unread");
    }
}
