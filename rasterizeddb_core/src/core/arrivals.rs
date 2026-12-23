//! Connections that have not logged in yet.
//!
//! They are nobody's: a socket that sends nothing costs its sender nothing
//! and, counted among the sessions, takes the place of a customer who has
//! logged in. Where a tenancy policy is installed they are therefore counted
//! apart from the sessions, by the address they come from, and have
//! [`LOGIN_TIME`] to log in. One address may have [`EACH`] of them waiting;
//! this machine and the gateways, which many clients come through, more, and
//! on each protocol's port its own: silent sockets a gateway forwards to one
//! do not close the others to its clients.
//!
//! Without a policy nothing is counted.

use std::collections::{HashMap, HashSet};
use std::net::IpAddr;
use std::sync::{LazyLock, Mutex, PoisonError};
use std::time::Duration;

/// How long a connection may stay logged out under a tenancy policy.
pub const LOGIN_TIME: Duration = Duration::from_secs(10);

/// How long a connection has to log in: what its listener is configured
/// with, and no more than [`LOGIN_TIME`] under a policy.
pub fn login_time(configured: Duration) -> Duration {
    if crate::core::policy_hooks::installed() { configured.min(LOGIN_TIME) } else { configured }
}

/// Connections of one address not logged in.
const EACH: u32 = 32;
/// And of a proxy's, on one port: this machine (a unix socket's peers too),
/// a gateway. A gateway holds each of its own clients to fewer.
const PROXY: u32 = 4096;
/// Connections not logged in that one listener holds at most.
pub(crate) const ALL: usize = 4 * PROXY as usize;

tokio::task_local! {
    /// Where the login that runs came from; `None` for a unix socket.
    pub(crate) static FROM: Option<IpAddr>;
}

/// The address the running login is counted under.
pub(crate) fn from() -> Option<IpAddr> {
    FROM.try_with(|ip| counted_as(*ip)).ok().flatten()
}

/// What connections are counted under: their address, and for a proxy's the
/// port's name.
type Key = (Option<IpAddr>, &'static str);

#[derive(Default)]
struct Waiting {
    by_address: HashMap<Key, u32>,
    proxies: HashSet<IpAddr>,
}

static WAITING: LazyLock<Mutex<Waiting>> = LazyLock::new(Default::default);

fn waiting() -> std::sync::MutexGuard<'static, Waiting> {
    WAITING.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The address a connection is counted under: an IPv6 host has a /64 of
/// them; `None` for this machine.
fn counted_as(peer: Option<IpAddr>) -> Option<IpAddr> {
    let ip = peer?.to_canonical();
    match ip {
        _ if ip.is_loopback() => None,
        IpAddr::V6(v6) => Some(IpAddr::V6((u128::from(v6) >> 64 << 64).into())),
        v4 => Some(v4),
    }
}

impl Waiting {
    /// The key a connection was counted under, if there was room.
    fn enter(&mut self, address: Option<IpAddr>, port: &'static str) -> Option<Key> {
        let proxy = address.is_none_or(|ip| self.proxies.contains(&ip));
        let (key, most) = if proxy { ((address, port), PROXY) } else { ((address, ""), EACH) };
        let n = self.by_address.entry(key).or_insert(0);
        let fits = *n < most;
        if fits {
            *n += 1;
        }
        fits.then_some(key)
    }

    fn leave(&mut self, key: Key) {
        if let Some(n) = self.by_address.get_mut(&key) {
            *n -= 1;
            if *n == 0 {
                self.by_address.remove(&key);
            }
        }
    }
}

/// A connection that has not logged in. Dropped when it has, or when it
/// ends without.
#[derive(Debug)]
pub struct Arrival(Option<Key>);

impl Drop for Arrival {
    fn drop(&mut self) {
        if let Some(key) = self.0 {
            waiting().leave(key);
        }
    }
}

/// Counts a connection from `peer` (`None`: a unix socket) to the listener
/// of the protocol `port` that has not logged in; `None` when its address
/// has as many waiting as it may.
pub fn arrive(peer: Option<IpAddr>, port: &'static str) -> Option<Arrival> {
    if !crate::core::policy_hooks::installed() {
        return Some(Arrival(None));
    }
    waiting().enter(counted_as(peer), port).map(|key| Arrival(Some(key)))
}

/// The address in a peer's name as the listeners keep it (`ip:port`, or a
/// socket's path).
pub fn address_of(peer: &str) -> Option<IpAddr> {
    peer.parse::<std::net::SocketAddr>().ok().map(|a| a.ip())
}

/// A gateway connected from `ip`, with its certificate: its clients' other
/// connections come from there too.
pub fn note_proxy(ip: IpAddr) {
    if let Some(ip) = counted_as(Some(ip)) {
        waiting().proxies.insert(ip);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_address_has_its_own_few_and_a_proxy_more() {
        let mut w = Waiting::default();
        let one = counted_as(Some("203.0.113.7".parse().unwrap()));
        let other = counted_as(Some("203.0.113.8".parse().unwrap()));
        for i in 0..EACH {
            assert!(w.enter(one, if i % 2 == 0 { "mysql" } else { "redis" }).is_some());
        }
        assert!(w.enter(one, "mysql").is_none(), "one address has only so many, on all ports");
        assert!(w.enter(other, "mysql").is_some(), "and takes none of another's");
        w.leave((one, ""));
        assert!(w.enter(one, "mysql").is_some(), "one logged in, or left");
        // A gateway's address, and this machine.
        w.proxies.insert(other.unwrap());
        for _ in 0..PROXY {
            assert!(w.enter(other, "mysql").is_some());
            assert!(w.enter(None, "mysql").is_some());
        }
        assert!(w.enter(other, "mysql").is_none());
        assert!(w.enter(other, "redis").is_some(), "one port's silent sockets do not close another");
        for _ in 0..PROXY {
            w.leave((None, "mysql"));
        }
        assert!(!w.by_address.contains_key(&(None, "mysql")), "nothing kept for nobody");
    }

    #[test]
    fn addresses_are_counted_by_host() {
        let ip = |s: &str| counted_as(Some(s.parse().unwrap()));
        assert_eq!(ip("127.0.0.1"), None);
        assert_eq!(ip("::1"), None);
        assert_eq!(counted_as(None), None);
        assert_eq!(ip("2001:db8:1:2:3::4"), ip("2001:db8:1:2:ffff::1"), "a host has a /64");
        assert_ne!(ip("2001:db8:1:2::4"), ip("2001:db8:1:3::4"));
        assert_eq!(ip("::ffff:203.0.113.7"), ip("203.0.113.7"));
        assert_eq!(address_of("203.0.113.7:5432"), Some("203.0.113.7".parse().unwrap()));
        assert_eq!(address_of("[2001:db8::1]:5432"), Some("2001:db8::1".parse().unwrap()));
        assert_eq!(address_of("/run/rdb.sock:0"), None);
    }

    #[test]
    fn nothing_is_counted_without_a_policy() {
        if !crate::core::policy_hooks::installed() {
            let peer = Some("203.0.113.9".parse().unwrap());
            let all: Vec<_> = (0..EACH * 2).map(|_| arrive(peer, "test")).collect();
            assert!(all.iter().all(Option::is_some));
            assert_eq!(login_time(Duration::from_secs(60)), Duration::from_secs(60));
        }
    }
}
