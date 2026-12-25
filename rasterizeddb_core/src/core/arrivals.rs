//! Connections that have not logged in yet.
//!
//! They are nobody's: a socket that sends nothing costs its sender nothing
//! and, counted among the sessions, takes the place of a customer who has
//! logged in. Where a tenancy policy is installed they are therefore counted
//! apart from the sessions, by the address they come from, and have
//! [`LOGIN_TIME`] to log in. One address may have [`EACH`] of them waiting;
//! this machine and the gateways, which many clients come through, more, and
//! on each protocol's port its own: silent sockets a gateway forwards to one
//! do not close the others to its clients. All the other addresses together
//! have [`ALL`] on a port.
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

/// Connections of one address not logged in, on all ports: what a gateway
/// gives one of its clients' too. An application server opens its pool at
/// once, and several may share an address.
const EACH: u32 = 256;
/// And of a proxy's, on one port: this machine (a unix socket's peers too),
/// a gateway. A gateway holds each of its own clients to fewer.
const PROXY: u32 = 4096;
/// Connections not logged in that one listener holds at most (a proxy's
/// apart, where they are counted here: strangers do not shut a gateway out).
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

/// How many addresses' refusals are logged.
const MOST_TOLD: usize = 1024;

/// Where a connection was counted: under its key, and among its port's when
/// it is no proxy's.
#[derive(Clone, Copy, Debug)]
struct Counted {
    key: Key,
    port: Option<&'static str>,
}

#[derive(Default)]
struct Waiting {
    by_address: HashMap<Key, u32>,
    /// Those of no proxy, by port.
    by_port: HashMap<&'static str, u32>,
    proxies: HashSet<IpAddr>,
    /// Addresses a refusal was logged for.
    told: HashSet<Option<IpAddr>>,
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
    /// What a connection was counted under, if there was room.
    fn enter(&mut self, address: Option<IpAddr>, port: &'static str) -> Option<Counted> {
        let proxy = address.is_none_or(|ip| self.proxies.contains(&ip));
        let (key, most) = if proxy { ((address, port), PROXY) } else { ((address, ""), EACH) };
        let on_port = if proxy { 0 } else { self.by_port.get(port).copied().unwrap_or(0) };
        if self.by_address.get(&key).copied().unwrap_or(0) >= most || on_port as usize >= ALL {
            return None;
        }
        *self.by_address.entry(key).or_insert(0) += 1;
        if !proxy {
            *self.by_port.entry(port).or_insert(0) += 1;
        }
        Some(Counted { key, port: (!proxy).then_some(port) })
    }

    fn leave(&mut self, counted: Counted) {
        if let Some(n) = self.by_address.get_mut(&counted.key) {
            *n -= 1;
            if *n == 0 {
                self.by_address.remove(&counted.key);
            }
        }
        if let Some(port) = counted.port
            && let Some(n) = self.by_port.get_mut(port)
        {
            *n -= 1;
        }
    }

    /// Whether a refusal of `address` is the first; past so many addresses
    /// none is, for whoever has that many would fill the log.
    fn first_refusal(&mut self, address: Option<IpAddr>) -> bool {
        self.told.len() < MOST_TOLD && self.told.insert(address)
    }
}

/// A connection that has not logged in. Dropped when it has, or when it
/// ends without.
#[derive(Debug)]
pub struct Arrival(Option<Counted>);

impl Drop for Arrival {
    fn drop(&mut self) {
        if let Some(counted) = self.0 {
            waiting().leave(counted);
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
    let address = counted_as(peer);
    let (counted, tell) = {
        let mut w = waiting();
        let counted = w.enter(address, port);
        (counted, counted.is_none() && w.first_refusal(address))
    };
    if tell {
        let from = address.map_or_else(|| "this machine".to_string(), |ip| ip.to_string());
        log::warn!(
            "closing new {port} connections from {from} unanswered: too many are open that have not logged in \
             (logged once for an address)"
        );
    }
    counted.map(|counted| Arrival(Some(counted)))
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
        let mut first = None;
        for i in 0..EACH {
            first = w.enter(one, if i % 2 == 0 { "redis" } else { "mysql" });
            assert!(first.is_some());
        }
        assert!(w.enter(one, "mysql").is_none(), "one address has only so many, on all ports");
        assert!(w.enter(other, "mysql").is_some(), "and takes none of another's");
        w.leave(first.unwrap());
        assert!(w.enter(one, "mysql").is_some(), "one logged in, or left");
        assert!(w.first_refusal(one) && !w.first_refusal(one), "said once");
        // A gateway's address, and this machine.
        w.proxies.insert(other.unwrap());
        let mut here = Vec::new();
        for _ in 0..PROXY {
            assert!(w.enter(other, "mysql").is_some());
            here.push(w.enter(None, "mysql").unwrap());
        }
        assert!(w.enter(other, "mysql").is_none());
        assert!(w.enter(other, "redis").is_some(), "one port's silent sockets do not close another");
        here.into_iter().for_each(|counted| w.leave(counted));
        assert!(!w.by_address.contains_key(&(None, "mysql")), "nothing kept for nobody");
    }

    /// However many addresses there are, one port holds so many; a gateway's
    /// clients and the other ports are not shut out by them.
    #[test]
    fn all_addresses_together_have_a_number_on_a_port() {
        let mut w = Waiting::default();
        let address = |i: usize| Some(IpAddr::from([198, 18, (i >> 8) as u8, i as u8]));
        let mut last = None;
        for i in 0..ALL {
            last = w.enter(address(i / EACH as usize), "pgwire");
            assert!(last.is_some());
        }
        let new = address(ALL);
        assert!(w.enter(new, "pgwire").is_none());
        assert!(w.enter(new, "mysql").is_some());
        assert!(w.enter(None, "pgwire").is_some());
        w.leave(last.unwrap());
        assert!(w.enter(new, "pgwire").is_some());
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
