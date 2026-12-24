//! The per-database IP firewall (feature `firewall`): which client
//! addresses may connect to a database through this gateway.
//!
//! A rule is `off`, `allow` (only the listed addresses may connect; an
//! empty list refuses everyone) or `deny` (the listed addresses may not),
//! over at most [`MAX_ENTRIES`] IPv4/IPv6 addresses or CIDRs. An IPv4
//! client reached over an IPv6 socket (`::ffff:a.b.c.d`) is matched as the
//! IPv4 address it is, and a listed `::ffff:a.b.c.d/n` (n ≥ 96) is read as
//! the IPv4 `a.b.c.d/(n-96)`; plain IPv6 entries (`::/0` included) never
//! match an IPv4 client.
//!
//! **Where it is enforced.** Every client entry point that reaches a
//! database: a PostgreSQL login as soon as its startup message names the
//! database (`conn::login`), a native login as soon as its hello names it
//! (`native::NativeScram::run`; under `auth = trust` when the connection
//! opens), the Redis front end at accept (its default database) and at
//! every `AUTH`/`HELLO … AUTH` that names `role@database`, and every port
//! forward whose label names a database, at accept.
//!
//! **What a refused client hears.** Only a database with a rule refuses
//! anyone, so a refusal said before the login would tell a stranger that the
//! database exists and is guarded. Where a login follows, it goes on as any
//! other does and ends as with a wrong password, in the same words and after
//! the same work, whatever the client proves. The refusals are counted
//! ([`Firewall::refused`]) and logged for the database's owner. Under `auth =
//! trust`, and to a session that is already open when a rule changes, it is
//! said plainly ([`refusal`]).
//!
//! **Changes.** A rule takes effect at once for new connections, and every
//! open session and forwarded connection re-checks itself when any rule
//! changes ([`Firewall::subscribe`]): one the new rule refuses is closed
//! (a PostgreSQL session between messages, mid-transaction included; one
//! running a statement once the statement's reply is written).
//!
//! **Start.** With a configuration store the rules are read before any
//! listener accepts. If they cannot be read the gateway still starts, but
//! the firewall is *unavailable*: every connection is refused except from
//! loopback (the operator, to repair it), and the read is retried every
//! five seconds. A stored rule that does not parse refuses everyone to its
//! database. Without a store nothing can be configured and nothing is
//! refused.

use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock, RwLock};

/// The most addresses or CIDRs a rule lists.
pub const MAX_ENTRIES: usize = 256;

/// The store's table.
pub const TABLE: &str =
    "CREATE TABLE IF NOT EXISTS gateway_firewall (database TEXT PRIMARY KEY, mode TEXT NOT NULL, cidrs TEXT NOT NULL, updated_at BIGINT NOT NULL)";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    Off,
    Allow,
    Deny,
}

impl Mode {
    pub fn parse(s: &str) -> Result<Mode, String> {
        match s {
            "off" => Ok(Mode::Off),
            "allow" => Ok(Mode::Allow),
            "deny" => Ok(Mode::Deny),
            other => Err(format!("mode {other:?} is not off, allow or deny")),
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Mode::Off => "off",
            Mode::Allow => "allow",
            Mode::Deny => "deny",
        }
    }
}

/// One address range: its network address (host bits zero) and prefix.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Net {
    addr: IpAddr,
    prefix: u8,
}

impl Net {
    /// `a.b.c.d`, `a.b.c.d/n`, an IPv6 address or `addr/n`. Host bits set
    /// past the prefix are refused (`10.1.2.3/8` is a typo for one of two
    /// things), and so is an IPv4-mapped address under a prefix shorter
    /// than 96.
    pub fn parse(s: &str) -> Result<Net, String> {
        let s = s.trim();
        let (a, p) = match s.split_once('/') {
            Some((a, p)) => (a, Some(p)),
            None => (s, None),
        };
        let addr: IpAddr = a.parse().map_err(|_| format!("{s:?} is not an IPv4 or IPv6 address or CIDR"))?;
        let max = if addr.is_ipv4() { 32 } else { 128 };
        let prefix = match p {
            None => max,
            Some(p) => {
                if p.is_empty() || p.len() > 3 || !p.bytes().all(|b| b.is_ascii_digit()) {
                    return Err(format!("{s:?}: the prefix length is a number"));
                }
                let n: u8 = p.parse().map_err(|_| format!("{s:?}: the prefix length is a number"))?;
                if n > max {
                    return Err(format!("{s:?}: the prefix length is at most {max}"));
                }
                n
            }
        };
        let (addr, prefix) = match addr {
            IpAddr::V6(v6) if v6.to_ipv4_mapped().is_some() => {
                if prefix < 96 {
                    return Err(format!("{s:?}: an IPv4-mapped address needs a prefix of 96 or more; write the IPv4 CIDR"));
                }
                (IpAddr::V4(v6.to_ipv4_mapped().expect("checked")), prefix - 96)
            }
            other => (other, prefix),
        };
        let net = Net { addr: mask(addr, prefix), prefix };
        if net.addr != addr {
            return Err(format!("{s:?} has bits set past its /{prefix}: did you mean {net} or a single address?"));
        }
        Ok(net)
    }

    pub fn contains(&self, ip: IpAddr) -> bool {
        let ip = normalise(ip);
        ip.is_ipv4() == self.addr.is_ipv4() && mask(ip, self.prefix) == self.addr
    }
}

impl std::fmt::Display for Net {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}/{}", self.addr, self.prefix)
    }
}

fn mask(ip: IpAddr, prefix: u8) -> IpAddr {
    match ip {
        IpAddr::V4(a) => {
            let m = if prefix == 0 { 0 } else { u32::MAX << (32 - prefix as u32) };
            IpAddr::V4(Ipv4Addr::from(u32::from(a) & m))
        }
        IpAddr::V6(a) => {
            let m = if prefix == 0 { 0 } else { u128::MAX << (128 - prefix as u32) };
            IpAddr::V6(Ipv6Addr::from(u128::from(a) & m))
        }
    }
}

/// An IPv4-mapped IPv6 address as the IPv4 address it is.
pub fn normalise(ip: IpAddr) -> IpAddr {
    match ip {
        IpAddr::V6(v6) => v6.to_ipv4_mapped().map(IpAddr::V4).unwrap_or(ip),
        v4 => v4,
    }
}

/// One database's rule.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Rule {
    pub mode: Mode,
    pub nets: Vec<Net>,
    pub updated_at: i64,
    /// The stored row did not parse: everyone is refused.
    pub broken: Option<String>,
}

impl Rule {
    /// A rule from the API's or the store's parts: duplicates dropped,
    /// order kept.
    pub fn parse(mode: &str, cidrs: &[String], updated_at: i64) -> Result<Rule, String> {
        let mode = Mode::parse(mode)?;
        if cidrs.len() > MAX_ENTRIES {
            return Err(format!("{} entries: a rule lists at most {MAX_ENTRIES}", cidrs.len()));
        }
        let mut nets: Vec<Net> = Vec::with_capacity(cidrs.len());
        for c in cidrs {
            let n = Net::parse(c)?;
            if !nets.contains(&n) {
                nets.push(n);
            }
        }
        Ok(Rule { mode, nets, updated_at, broken: None })
    }

    /// Whether `ip` may connect (`None`: the address is not known, which
    /// any rule but `off` refuses).
    pub fn admits(&self, ip: Option<IpAddr>) -> bool {
        if self.broken.is_some() {
            return false;
        }
        match (self.mode, ip) {
            (Mode::Off, _) => true,
            (_, None) => false,
            (Mode::Allow, Some(ip)) => self.nets.iter().any(|n| n.contains(ip)),
            (Mode::Deny, Some(ip)) => !self.nets.iter().any(|n| n.contains(ip)),
        }
    }

    pub fn cidrs(&self) -> Vec<String> {
        self.nets.iter().map(|n| n.to_string()).collect()
    }

    /// As stored: the CIDRs comma-separated.
    pub fn cidrs_text(&self) -> String {
        self.cidrs().join(",")
    }
}

const UNCONFIGURED: u8 = 0;
const LOADED: u8 = 1;
const UNAVAILABLE: u8 = 2;

/// The rules in force, process-wide ([`global`]).
pub struct Firewall {
    rules: RwLock<HashMap<String, Arc<Rule>>>,
    /// Connections refused per database with a rule, since start.
    refused: RwLock<HashMap<String, Arc<AtomicU64>>>,
    /// Refused while the rules could not be read.
    refused_unavailable: AtomicU64,
    state: AtomicU8,
    changes: tokio::sync::watch::Sender<u64>,
    /// The API's edits take turns: the store's order is memory's.
    pub edits: tokio::sync::Mutex<()>,
}

impl Default for Firewall {
    fn default() -> Self {
        Firewall {
            rules: RwLock::default(),
            refused: RwLock::default(),
            refused_unavailable: AtomicU64::new(0),
            state: AtomicU8::new(UNCONFIGURED),
            changes: tokio::sync::watch::Sender::new(0),
            edits: tokio::sync::Mutex::new(()),
        }
    }
}

/// The gateway's firewall.
pub fn global() -> &'static Firewall {
    static FW: OnceLock<Firewall> = OnceLock::new();
    FW.get_or_init(Firewall::default)
}

/// What a client is told that is known to belong to the database, or that
/// no login is asked of. Before a login nobody is told this.
pub fn refusal(database: &str) -> String {
    format!("no access to database \"{database}\" from this address")
}

impl Firewall {
    /// Whether `ip` may connect to `database` now. No counting, no log:
    /// what an open session re-checks itself with.
    pub fn allows(&self, database: &str, ip: Option<IpAddr>) -> bool {
        match self.state.load(Ordering::Acquire) {
            UNCONFIGURED => true,
            UNAVAILABLE => ip.is_some_and(|ip| normalise(ip).is_loopback()),
            _ => match self.rules.read().unwrap_or_else(|e| e.into_inner()).get(database) {
                None => true,
                Some(r) => r.admits(ip),
            },
        }
    }

    /// A new connection to `database` from `ip` over `front`: refused ones
    /// are counted and logged (database and address only).
    pub fn admit(&self, database: &str, ip: Option<IpAddr>, front: &str) -> bool {
        if self.allows(database, ip) {
            return true;
        }
        let who = ip.map(|i| normalise(i).to_string()).unwrap_or_else(|| "an unknown address".into());
        if self.state.load(Ordering::Acquire) == UNAVAILABLE {
            self.refused_unavailable.fetch_add(1, Ordering::Relaxed);
            log::info!("firewall: refused {front} connection to database {database:?} from {who}: the rules could not be read");
            return false;
        }
        // Counted under a database only when it has a rule, so names a
        // client makes up do not grow the table.
        if let Some(c) = self.counter(database) {
            c.fetch_add(1, Ordering::Relaxed);
        }
        log::info!("firewall: refused {front} connection to database {database:?} from {who}");
        false
    }

    fn counter(&self, database: &str) -> Option<Arc<AtomicU64>> {
        if !self.rules.read().unwrap_or_else(|e| e.into_inner()).contains_key(database) {
            return None;
        }
        if let Some(c) = self.refused.read().unwrap_or_else(|e| e.into_inner()).get(database) {
            return Some(c.clone());
        }
        Some(self.refused.write().unwrap_or_else(|e| e.into_inner()).entry(database.to_string()).or_default().clone())
    }

    /// Connections to `database` refused since start.
    pub fn refused(&self, database: &str) -> u64 {
        self.refused.read().unwrap_or_else(|e| e.into_inner()).get(database).map(|c| c.load(Ordering::Relaxed)).unwrap_or(0)
    }

    pub fn refused_while_unavailable(&self) -> u64 {
        self.refused_unavailable.load(Ordering::Relaxed)
    }

    /// Every rule, by database.
    pub fn rules(&self) -> Vec<(String, Arc<Rule>)> {
        let mut v: Vec<(String, Arc<Rule>)> =
            self.rules.read().unwrap_or_else(|e| e.into_inner()).iter().map(|(k, r)| (k.clone(), r.clone())).collect();
        v.sort_by(|a, b| a.0.cmp(&b.0));
        v
    }

    pub fn rule(&self, database: &str) -> Option<Arc<Rule>> {
        self.rules.read().unwrap_or_else(|e| e.into_inner()).get(database).cloned()
    }

    /// `database`'s rule replaced (`off` removes it); open sessions
    /// re-check themselves.
    pub fn set(&self, database: &str, rule: Rule) {
        {
            let mut g = self.rules.write().unwrap_or_else(|e| e.into_inner());
            if rule.mode == Mode::Off && rule.broken.is_none() {
                g.remove(database);
            } else {
                g.insert(database.to_string(), Arc::new(rule));
            }
        }
        self.changed();
    }

    /// Every rule replaced at once (the store's, at start): the firewall is
    /// in force from here.
    pub fn replace_all(&self, rules: HashMap<String, Rule>) {
        {
            let mut g = self.rules.write().unwrap_or_else(|e| e.into_inner());
            *g = rules.into_iter().filter(|(_, r)| r.mode != Mode::Off || r.broken.is_some()).map(|(k, r)| (k, Arc::new(r))).collect();
        }
        self.state.store(LOADED, Ordering::Release);
        self.changed();
    }

    /// A store is configured but its rules are not read yet (or could not
    /// be): loopback only.
    pub fn set_unavailable(&self) {
        self.state.store(UNAVAILABLE, Ordering::Release);
        self.changed();
    }

    pub fn is_unavailable(&self) -> bool {
        self.state.load(Ordering::Acquire) == UNAVAILABLE
    }

    pub fn state_name(&self) -> &'static str {
        match self.state.load(Ordering::Acquire) {
            UNCONFIGURED => "unconfigured",
            LOADED => "loaded",
            _ => "unavailable",
        }
    }

    fn changed(&self) {
        self.changes.send_modify(|v| *v += 1);
    }

    /// Moves at every change of any rule.
    pub fn subscribe(&self) -> tokio::sync::watch::Receiver<u64> {
        self.changes.subscribe()
    }

    /// Until `database` no longer admits `ip` (an open session's watch).
    pub async fn until_refused(&self, mut rx: tokio::sync::watch::Receiver<u64>, database: &str, ip: Option<IpAddr>) {
        loop {
            if !self.allows(database, ip) {
                return;
            }
            if rx.changed().await.is_err() {
                return std::future::pending().await;
            }
        }
    }
}

/// The stored rules, read into the firewall. `Err`: the table could not be
/// read, and the firewall is unavailable (module docs).
#[cfg(feature = "config_api")]
pub async fn load(fw: &Firewall, store: &rasterizeddb_client::Client) -> Result<usize, String> {
    let rows = store.run("SELECT database, mode, cidrs, updated_at FROM gateway_firewall").await.map_err(|e| e.to_string())?;
    let mut rules = HashMap::new();
    for r in rows.iter() {
        let database = r.get::<String>(0).map_err(|e| e.to_string())?;
        let mode = r.get::<String>(1).unwrap_or_default();
        let cidrs = r.get::<String>(2).unwrap_or_default();
        let at = r.get::<i64>(3).unwrap_or(0);
        let list: Vec<String> = cidrs.split(',').map(str::trim).filter(|c| !c.is_empty()).map(str::to_string).collect();
        let rule = match Rule::parse(&mode, &list, at) {
            Ok(r) => r,
            Err(e) => {
                log::error!("firewall: the stored rule of database {database:?} does not parse ({e}); everyone is refused until it is set again");
                Rule { mode: Mode::Allow, nets: Vec::new(), updated_at: at, broken: Some(e) }
            }
        };
        rules.insert(database, rule);
    }
    let n = rules.len();
    fw.replace_all(rules);
    Ok(n)
}

/// At start, before any listener accepts: the rules read, or the firewall
/// unavailable and a retry every five seconds on `rt`.
#[cfg(feature = "config_api")]
pub fn load_at_start(store: Arc<rasterizeddb_client::Client>, rt: &tokio::runtime::Runtime) {
    let fw = global();
    fw.set_unavailable();
    match rt.block_on(load(fw, &store)) {
        Ok(n) => log::info!("firewall: {n} rule(s) in force"),
        Err(e) => {
            log::error!("firewall: the rules could not be read ({e}); every connection is refused except from loopback until they are");
            rt.spawn(async move {
                loop {
                    tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                    // Read meanwhile from a store opened again (a handover
                    // that failed): this one is closed.
                    if !global().is_unavailable() {
                        return;
                    }
                    match load(global(), &store).await {
                        Ok(n) => {
                            log::info!("firewall: the rules were read at last; {n} rule(s) in force");
                            return;
                        }
                        Err(e) => log::warn!("firewall: the rules still cannot be read: {e}"),
                    }
                }
            });
        }
    }
}

/// The global firewall in force (loaded, with no rules) for a test that
/// drives a front end: each test then sets its own database's rule.
#[cfg(test)]
pub(crate) fn test_loaded() -> &'static Firewall {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| global().replace_all(HashMap::new()));
    global()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ip(s: &str) -> IpAddr {
        s.parse().unwrap()
    }

    fn rule(mode: &str, cidrs: &[&str]) -> Rule {
        Rule::parse(mode, &cidrs.iter().map(|s| s.to_string()).collect::<Vec<_>>(), 0).unwrap()
    }

    #[test]
    fn nets_parse_and_match() {
        let n = Net::parse("10.0.0.0/8").unwrap();
        assert!(n.contains(ip("10.255.1.2")));
        assert!(!n.contains(ip("11.0.0.1")));
        let host = Net::parse("192.0.2.7").unwrap();
        assert_eq!(host.to_string(), "192.0.2.7/32");
        assert!(host.contains(ip("192.0.2.7")) && !host.contains(ip("192.0.2.8")));
        assert_eq!(Net::parse("192.0.2.7/32").unwrap(), host);
        let all4 = Net::parse("0.0.0.0/0").unwrap();
        assert!(all4.contains(ip("203.0.113.9")) && !all4.contains(ip("2001:db8::1")));
        let all6 = Net::parse("::/0").unwrap();
        assert!(all6.contains(ip("2001:db8::1")));
        assert!(!all6.contains(ip("203.0.113.9")), "an IPv6 entry never matches an IPv4 client");
        assert!(!all6.contains(ip("::ffff:203.0.113.9")), "nor one reached over an IPv6 socket");
        let v6 = Net::parse("2001:db8:abcd::/48").unwrap();
        assert!(v6.contains(ip("2001:db8:abcd:1::5")) && !v6.contains(ip("2001:db8:abce::1")));
        let h6 = Net::parse("2001:db8::1/128").unwrap();
        assert!(h6.contains(ip("2001:db8::1")) && !h6.contains(ip("2001:db8::2")));
        assert_eq!(Net::parse(" 2001:DB8::1 ").unwrap(), h6);
    }

    #[test]
    fn mapped_addresses_are_ipv4() {
        let n = Net::parse("198.51.100.0/24").unwrap();
        assert!(n.contains(ip("::ffff:198.51.100.20")), "a mapped client matches its IPv4 range");
        let m = Net::parse("::ffff:198.51.100.0/120").unwrap();
        assert_eq!(m, n, "a mapped entry is the IPv4 range");
        assert_eq!(Net::parse("::ffff:198.51.100.20").unwrap(), Net::parse("198.51.100.20").unwrap());
        assert!(Net::parse("::ffff:0:0/95").is_err());
        assert_eq!(normalise(ip("::ffff:127.0.0.1")), ip("127.0.0.1"));
        assert!(normalise(ip("::ffff:127.0.0.1")).is_loopback());
    }

    #[test]
    fn bad_entries_are_refused() {
        for bad in [
            "", "10.0.0", "10.0.0.256", "010.0.0.1", "10.0.0.0/33", "10.0.0.0/", "10.0.0.0/+8", "10.0.0.0/-1", "10.0.0.0/8/8",
            "10.1.2.3/8", "::1/129", "fe80::1%eth0", "example.com", "10.0.0.0/ 8", "2001:db8::1/64", "*",
        ] {
            assert!(Net::parse(bad).is_err(), "{bad:?} should be refused");
        }
        assert!(Rule::parse("maybe", &[], 0).is_err());
        let many: Vec<String> = (0..=MAX_ENTRIES).map(|i| format!("10.0.{}.{}/32", i / 256, i % 256)).collect();
        assert!(Rule::parse("allow", &many, 0).is_err());
        assert!(Rule::parse("allow", &many[..MAX_ENTRIES], 0).is_ok());
    }

    #[test]
    fn allow_deny_off_and_empty() {
        let a = rule("allow", &["10.0.0.0/8", "2001:db8::/32"]);
        assert!(a.admits(Some(ip("10.1.1.1"))) && a.admits(Some(ip("::ffff:10.1.1.1"))) && a.admits(Some(ip("2001:db8::9"))));
        assert!(!a.admits(Some(ip("192.168.0.1"))) && !a.admits(None));
        let d = rule("deny", &["10.0.0.0/8"]);
        assert!(!d.admits(Some(ip("10.1.1.1"))) && !d.admits(Some(ip("::ffff:10.1.1.1"))));
        assert!(d.admits(Some(ip("192.168.0.1"))));
        assert!(!d.admits(None), "an unknown address is refused under any rule");
        let empty = rule("allow", &[]);
        assert!(!empty.admits(Some(ip("127.0.0.1"))) && !empty.admits(Some(ip("10.0.0.1"))), "an empty allow refuses everyone");
        let deny_none = rule("deny", &[]);
        assert!(deny_none.admits(Some(ip("10.0.0.1"))));
        let everyone = rule("allow", &["0.0.0.0/0", "::/0"]);
        assert!(everyone.admits(Some(ip("8.8.8.8"))) && everyone.admits(Some(ip("2001:db8::1"))));
        assert!(rule("off", &["10.0.0.0/8"]).admits(Some(ip("192.168.0.1"))));
        assert_eq!(rule("allow", &["10.0.0.1", "10.0.0.1/32", "::ffff:10.0.0.1"]).nets.len(), 1, "duplicates dropped");
    }

    #[test]
    fn firewall_states_counts_and_changes() {
        let fw = Firewall::default();
        assert!(fw.admit("acme", Some(ip("203.0.113.1")), "test"), "nothing configured: nothing refused");
        fw.set_unavailable();
        assert!(!fw.admit("acme", Some(ip("203.0.113.1")), "test"), "unavailable: refused");
        assert!(fw.admit("acme", Some(ip("127.0.0.1")), "test") && fw.admit("acme", Some(ip("::1")), "test"), "loopback stays in");
        assert!(fw.admit("acme", Some(ip("::ffff:127.0.0.1")), "test"));
        assert_eq!(fw.refused_while_unavailable(), 1);
        let mut rules = HashMap::new();
        rules.insert("acme".to_string(), rule("allow", &["10.0.0.0/8"]));
        rules.insert("gone".to_string(), rule("off", &[]));
        let rx = fw.subscribe();
        fw.replace_all(rules);
        assert!(rx.has_changed().unwrap());
        assert!(fw.rule("gone").is_none(), "off is no rule");
        assert!(!fw.admit("acme", Some(ip("127.0.0.1")), "test"), "loaded: loopback obeys the rule");
        assert!(fw.admit("acme", Some(ip("10.9.9.9")), "test"));
        assert!(fw.admit("other", Some(ip("127.0.0.1")), "test"));
        assert!(fw.admit("made_up", Some(ip("192.0.2.1")), "test"), "a database without a rule is open");
        assert_eq!(fw.refused("acme"), 1);
        assert_eq!(fw.refused("other"), 0);
        fw.set("acme", rule("off", &[]));
        assert!(fw.admit("acme", Some(ip("127.0.0.1")), "test"));
        let broken = Rule { mode: Mode::Off, nets: vec![], updated_at: 0, broken: Some("x".into()) };
        fw.set("acme", broken);
        assert!(!fw.allows("acme", Some(ip("10.0.0.1"))), "a broken rule refuses everyone");
    }

    #[tokio::test]
    async fn an_open_session_hears_its_refusal() {
        let fw = Arc::new(Firewall::default());
        fw.replace_all(HashMap::new());
        let rx = fw.subscribe();
        let f2 = fw.clone();
        let waiter = tokio::spawn(async move { f2.until_refused(rx, "acme", Some(ip("10.0.0.1"))).await });
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        fw.set("other", rule("deny", &["10.0.0.1"]));
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        assert!(!waiter.is_finished(), "another database's rule leaves it open");
        fw.set("acme", rule("allow", &["10.0.0.0/8"]));
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        assert!(!waiter.is_finished(), "a rule that still admits it leaves it open");
        fw.set("acme", rule("deny", &["10.0.0.0/24"]));
        tokio::time::timeout(std::time::Duration::from_secs(2), waiter).await.expect("woken").unwrap();
    }
}
