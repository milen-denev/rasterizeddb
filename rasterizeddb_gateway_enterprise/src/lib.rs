//! RasterizedDB gateway enterprise features (licensed: see LICENSE): per-user
//! shards (sharding-plan.md G11), the second sharding path. A login is
//! mapped to one shard and its whole session is locked there; the GPL
//! gateway enforces the lock (`rasterizeddb_gateway::hooks`).

pub mod api;
pub mod optimize;
pub mod roles;
#[cfg(feature = "client_stats")]
pub mod stats;
#[cfg(feature = "traffic_ledger")]
pub mod traffic;

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use rasterizeddb_gateway::hooks::{Pin, RouteWatch, UserRouting};

/// One route: where it sends its logins, and the handle its sessions keep.
struct Entry {
    pin: RwLock<Pin>,
    watch: Arc<RouteWatch>,
}

/// The routes file: one `database role shard` per line (`#` comments), or
/// `database role refuse` to keep a login out. The role `*` stands for
/// every role of that database without a line of its own (a hosted
/// customer's database: each role it makes is locked to its shard too).
/// Reread with [`Routes::reload`].
///
/// **An edit touches its own route only.** Each route is its own entry:
/// changing one takes that entry's lock, and the table's only to add or
/// remove an entry. Its open sessions end once idle (`RouteWatch`); every
/// other route's logins and sessions never wait on it.
pub struct Routes {
    /// The routes file, or `None` for routes the configuration API keeps.
    path: Option<std::path::PathBuf>,
    table: RwLock<BTreeMap<(String, String), Arc<Entry>>>,
    /// Raised by every change, for the API.
    epoch: AtomicU64,
    /// The shards the table names, and the epoch they were read at.
    used: Mutex<(u64, Vec<u32>)>,
    /// `require`: an unmapped login is refused.
    require: bool,
}

impl Routes {
    pub fn open(path: &std::path::Path, require: bool) -> Result<Routes, String> {
        let r = Routes { path: Some(path.to_path_buf()), table: RwLock::new(BTreeMap::new()), epoch: AtomicU64::new(0), used: Mutex::default(), require };
        r.reload()?;
        Ok(r)
    }

    /// Routes kept by the configuration API ([`Routes::set`]), none yet.
    pub fn held(require: bool) -> Routes {
        Routes { path: None, table: RwLock::new(BTreeMap::new()), epoch: AtomicU64::new(0), used: Mutex::default(), require }
    }

    /// Whether these routes come from a file (the API leaves them alone).
    pub fn from_file(&self) -> bool {
        self.path.is_some()
    }

    /// Every route, `(database, role) → pin`.
    pub fn entries(&self) -> Vec<((String, String), Pin)> {
        let t = self.table.read().unwrap();
        t.iter().map(|(k, e)| (k.clone(), e.pin.read().unwrap().clone())).collect()
    }

    /// The handle of the route `database`/`role` resolves to: its own, else
    /// its database's `*`.
    fn entry(&self, database: &str, role: &str) -> Option<Arc<Entry>> {
        let t = self.table.read().unwrap();
        t.get(&(database.to_string(), role.to_string())).or_else(|| t.get(&(database.to_string(), "*".to_string()))).cloned()
    }

    /// The handle of exactly this route (no `*` fallback).
    pub fn watch_of(&self, database: &str, role: &str) -> Option<Arc<RouteWatch>> {
        self.table.read().unwrap().get(&(database.to_string(), role.to_string())).map(|e| e.watch.clone())
    }

    /// `(database, role, sessions, in a transaction, pooled)` of each route
    /// that has any.
    pub fn counts(&self) -> Vec<(String, String, usize, usize, usize)> {
        let t = self.table.read().unwrap();
        t.iter()
            .map(|((db, role), e)| (db.clone(), role.clone(), e.watch.sessions(), e.watch.in_transaction(), e.watch.pooled()))
            .filter(|(_, _, sessions, _, pooled)| *sessions > 0 || *pooled > 0)
            .collect()
    }

    /// Sets (`Some`) or removes (`None`) one route. Its sessions end once
    /// idle when it changed; no other route's are touched.
    pub fn set(&self, database: &str, role: &str, pin: Option<Pin>) {
        let key = (database.to_string(), role.to_string());
        match pin {
            Some(p) => {
                let existing = self.table.read().unwrap().get(&key).cloned();
                match existing {
                    Some(e) => {
                        let mut cur = e.pin.write().unwrap();
                        if *cur != p {
                            *cur = p;
                            drop(cur);
                            e.watch.bump();
                            self.epoch.fetch_add(1, Ordering::AcqRel);
                        }
                    }
                    None => {
                        let fresh = Arc::new(Entry { pin: RwLock::new(p), watch: RouteWatch::new() });
                        let shadowed = {
                            let mut t = self.table.write().unwrap();
                            t.insert(key.clone(), fresh);
                            // A role's own route now wins over its database's
                            // `*`: that role's sessions under `*` move to it.
                            if role != "*" { t.get(&(database.to_string(), "*".to_string())).cloned() } else { None }
                        };
                        if let Some(w) = shadowed {
                            w.watch.bump();
                        }
                        self.epoch.fetch_add(1, Ordering::AcqRel);
                    }
                }
            }
            None => {
                let removed = self.table.write().unwrap().remove(&key);
                if let Some(e) = removed {
                    e.watch.bump();
                    self.epoch.fetch_add(1, Ordering::AcqRel);
                }
            }
        }
    }

    /// Reads the file again; only the routes whose lines changed are
    /// touched.
    pub fn reload(&self) -> Result<(), String> {
        let Some(path) = &self.path else { return Ok(()) };
        let text = std::fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()))?;
        let mut table = BTreeMap::new();
        for (n, raw) in text.lines().enumerate() {
            let line = raw.split('#').next().unwrap_or("").trim();
            if line.is_empty() {
                continue;
            }
            let w: Vec<&str> = line.split_whitespace().collect();
            let [db, role, target] = w.as_slice() else {
                return Err(format!("{} line {}: write `database role shard`", path.display(), n + 1));
            };
            let pin = if *target == "refuse" {
                Pin::Refuse(format!("role \"{role}\" may not log in to \"{db}\" through this gateway"))
            } else {
                Pin::Shard(target.parse().map_err(|_| format!("{} line {}: {target:?} is not a shard id", path.display(), n + 1))?)
            };
            table.insert((db.to_string(), role.to_string()), pin);
        }
        let gone: Vec<(String, String)> = self.table.read().unwrap().keys().filter(|k| !table.contains_key(*k)).cloned().collect();
        for (db, role) in gone {
            self.set(&db, &role, None);
        }
        for ((db, role), pin) in table {
            self.set(&db, &role, Some(pin));
        }
        Ok(())
    }
}

impl UserRouting for Routes {
    fn pin(&self, database: &str, role: &str) -> Pin {
        match self.entry(database, role) {
            Some(e) => e.pin.read().unwrap().clone(),
            None if self.require => Pin::Refuse(format!("role \"{role}\" has no shard for \"{database}\"")),
            None => Pin::None,
        }
    }

    fn epoch(&self) -> u64 {
        self.epoch.load(Ordering::Acquire)
    }

    fn shards(&self) -> Vec<u32> {
        // Every change raises the epoch after it is made, so what was read
        // under an older one is read again. No route has none (epoch 0).
        let now = self.epoch.load(Ordering::Acquire);
        let mut used = self.used.lock().unwrap();
        if used.0 != now {
            let t = self.table.read().unwrap();
            let mut ids: Vec<u32> = t
                .values()
                .filter_map(|e| match &*e.pin.read().unwrap() {
                    Pin::Shard(id) | Pin::Paused(id) => Some(*id),
                    _ => None,
                })
                .collect();
            ids.sort_unstable();
            ids.dedup();
            *used = (now, ids);
        }
        used.1.clone()
    }

    fn watch(&self, database: &str, role: &str) -> Option<Arc<RouteWatch>> {
        self.entry(database, role).map(|e| e.watch.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn routes_an_edit_moves_only_its_own_route() {
        let r = Routes::held(true);
        r.set("acme", "*", Some(Pin::Shard(1)));
        r.set("globex", "*", Some(Pin::Shard(2)));
        let (acme, globex) = (r.watch("acme", "app").unwrap(), r.watch("globex", "x").unwrap());
        let (va, vg) = (acme.version(), globex.version());
        assert_eq!(r.pin("acme", "app"), Pin::Shard(1), "a role of acme, through acme's *");
        r.set("acme", "*", Some(Pin::Paused(1)));
        assert_eq!(r.pin("acme", "owner"), Pin::Paused(1));
        assert!(acme.version() > va, "acme's sessions drain");
        assert_eq!(globex.version(), vg, "globex's are not touched");
        r.set("acme", "*", Some(Pin::Paused(1)));
        let v = acme.version();
        r.set("acme", "*", Some(Pin::Paused(1)));
        assert_eq!(acme.version(), v, "setting what it already is changes nothing");
        r.set("acme", "*", Some(Pin::Shard(3)));
        assert_eq!(r.pin("acme", "app"), Pin::Shard(3));
        r.set("acme", "*", None);
        assert!(matches!(r.pin("acme", "app"), Pin::Refuse(_)), "require: an unmapped login is refused");
        assert_eq!(globex.version(), vg);
    }

    #[test]
    fn routes_name_the_shards_in_use() {
        let r = Routes::held(true);
        assert!(r.shards().is_empty());
        r.set("acme", "*", Some(Pin::Shard(4)));
        r.set("globex", "*", Some(Pin::Paused(1)));
        r.set("initech", "*", Some(Pin::Shard(4)));
        r.set("barred", "*", Some(Pin::Refuse("no".into())));
        assert_eq!(r.shards(), [1, 4]);
        r.set("globex", "*", Some(Pin::Shard(2)));
        assert_eq!(r.shards(), [2, 4], "a moved route");
        r.set("globex", "*", None);
        assert_eq!(r.shards(), [4]);
    }

    #[test]
    fn routes_a_role_route_shadows_its_database_star() {
        let r = Routes::held(false);
        r.set("acme", "*", Some(Pin::Shard(1)));
        let star = r.watch("acme", "app").unwrap();
        let v = star.version();
        r.set("acme", "app", Some(Pin::Shard(2)));
        assert_eq!(r.pin("acme", "app"), Pin::Shard(2));
        assert_eq!(r.pin("acme", "other"), Pin::Shard(1));
        assert!(star.version() > v, "sessions of app under * reconnect to its own route");
        assert_eq!(r.pin("nobody", "x"), Pin::None);
    }
}
