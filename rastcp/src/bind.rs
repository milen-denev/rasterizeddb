//! Binding a TCP listener for a protocol served beside this crate's own.

/// A listener on `addr` (`host:port`): the one the process before this left
/// for it ([`crate::handover`], Unix), or one bound here.
pub async fn tcp(addr: &str) -> std::io::Result<tokio::net::TcpListener> {
    #[cfg(unix)]
    {
        let mut port = None;
        for a in tokio::net::lookup_host(addr).await? {
            if let Some(l) = crate::handover::take_tcp(a) {
                return tokio::net::TcpListener::from_std(l);
            }
            port = Some(a.port());
        }
        match tokio::net::TcpListener::bind(addr).await {
            Err(e) if e.kind() == std::io::ErrorKind::AddrInUse && port.is_some_and(crate::handover::give_up_port) => {}
            done => return done,
        }
    }
    tokio::net::TcpListener::bind(addr).await
}
