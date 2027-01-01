//! The tenant directory and its statements (sharding-plan.md §4.10,
//! provisioning):
//!
//! ```sql
//! CREATE TENANT acme OWNER acme_admin PASSWORD '…'
//!        [LIMITS (connections = 50, storage = '20GB', statement_timeout = '60s')]
//!        [FEATURES (kv = off, branching = on)];
//! ALTER TENANT acme SET LIMITS (connections = 80, storage = default);
//! ALTER TENANT acme SET FEATURES (kv = on, branching = default);
//! ALTER TENANT acme SET MODE managed | customer KEY '…' …;   -- crate::privacy
//! ALTER TENANT acme RESET PASSWORD '…' [APPROVAL '…'];
//! DROP TENANT acme;
//! SHOW TENANTS;
//! ```
//!
//! `CREATE TENANT` creates the database with only its administrator in it:
//! the role is made in the operator's database, the database created with it
//! as its OWNER (which copies only the creator and the owner, roles plan
//! RD1), and the role then dropped from the operator's database, so the
//! tenant's administrator can log in to its own database alone. The
//! directory (one `name owner connections max_bytes statement_timeout_ms
//! [features [mode]]` line per tenant; a file without the features column
//! reads as none set, one without the mode as managed) is rewritten
//! atomically on every change, and its limits take effect at once.
//!
//! When each tenant was made is kept beside it (`….created`, a `name
//! microseconds` line each), apart so that an earlier build still reads the
//! directory. A name dropped and made again is another customer's: `RESTORE
//! TENANT` gives nothing from before the tenant was made. A tenant without
//! a line (made by an earlier build) has no such bound.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::RwLock;
use std::sync::atomic::{AtomicBool, Ordering};

use crate::gate::Overrides;
use crate::privacy::{Permit, Permits, Privacy, Spent};

use rasterizeddb_core::core::policy_hooks::TenantLimits;
use rasterizeddb_core::core::value_codec::parse_timestamp_us;

#[derive(Clone, Debug)]
pub struct Tenant {
    pub owner: String,
    pub limits: TenantLimits,
    /// The tenant's own feature settings over the shard's defaults.
    pub features: Overrides,
    /// Managed, or customer-controlled (`crate::privacy`).
    pub privacy: Privacy,
}

/// When each tenant was made here (or adopted), in microseconds since 1970.
struct Created {
    path: Option<PathBuf>,
    at: BTreeMap<String, i64>,
}

fn now_us() -> i64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_micros() as i64).unwrap_or(0)
}

impl Created {
    /// The file's lines for the tenants of `known`: a line without a tenant
    /// is of one that is gone.
    fn open(path: Option<PathBuf>, known: &BTreeMap<String, Tenant>) -> Result<Created, String> {
        let mut at = BTreeMap::new();
        if let Some(p) = &path {
            match std::fs::read_to_string(p) {
                Ok(text) => {
                    for line in text.lines().filter(|l| !l.trim().is_empty()) {
                        let entry = line.split_once(' ').and_then(|(n, us)| Some((n, us.trim().parse::<i64>().ok()?)));
                        let (name, us) = entry.ok_or_else(|| format!("{}: a malformed line {line:?}", p.display()))?;
                        if known.contains_key(name) {
                            at.insert(name.to_string(), us);
                        }
                    }
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(format!("{}: {e}", p.display())),
            }
        }
        Ok(Created { path, at })
    }

    /// Records `name` as made at `us` (`None`: no longer here).
    fn set(&mut self, name: &str, us: Option<i64>) -> Result<(), String> {
        let before = self.at.get(name).copied();
        if before == us {
            return Ok(());
        }
        match us {
            Some(us) => self.at.insert(name.to_string(), us),
            None => self.at.remove(name),
        };
        let done = self.save();
        if done.is_err() {
            match before {
                Some(b) => self.at.insert(name.to_string(), b),
                None => self.at.remove(name),
            };
        }
        done
    }

    fn save(&self) -> Result<(), String> {
        let Some(path) = &self.path else { return Ok(()) };
        let text: String = self.at.iter().map(|(n, us)| format!("{n} {us}\n")).collect();
        crate::replace_file(path, text.as_bytes())
    }
}

/// The start of the second `time` is in, in microseconds since 1970: what a
/// restore to it is resolved to (the engine drops the fraction). `None` for
/// what is not written as a time.
fn restore_time(time: &str) -> Option<i64> {
    if !time.contains('-') || time.starts_with('-') {
        return None;
    }
    parse_timestamp_us(time).map(|us| us.div_euclid(1_000_000) * 1_000_000)
}

/// The second a snapshot was begun in, from its id
/// (`snap-20261128T100000Z-1a2b3c4d`), as [`restore_time`] gives one.
fn snapshot_time(id: &str) -> Option<i64> {
    let t = id.strip_prefix("snap-")?.split('-').next()?;
    if t.len() != 16 || !t.is_ascii() {
        return None;
    }
    restore_time(&format!("{}-{}-{}T{}:{}:{}", &t[..4], &t[4..6], &t[6..8], &t[9..11], &t[11..13], &t[13..]))
}

pub struct Directory {
    path: Option<PathBuf>,
    tenants: RwLock<BTreeMap<String, Tenant>>,
    /// Locked after `tenants`, whoever holds both.
    created: std::sync::Mutex<Created>,
    /// Whether any tenant sets a feature: the statement gate stays off the
    /// path while none does and the shard has no deny-list.
    overrides: AtomicBool,
    /// The shard's feature defaults, for `SHOW TENANTS`.
    defaults: std::sync::atomic::AtomicU32,
    /// What a checked approval permits, until the statement it rewrote to
    /// spends it.
    pub(crate) permits: Permits,
    /// Approvals already used.
    spent: Spent,
    /// The records `DROP TENANT` took out, by name, until its `DROP
    /// DATABASE` has run: put back when it fails, so a database that is
    /// still here keeps its limits and features.
    dropping: std::sync::Mutex<BTreeMap<String, (Tenant, Option<i64>)>>,
}

fn opt(v: Option<u64>) -> String {
    v.map_or("-".to_string(), |v| v.to_string())
}

fn parse_opt(s: &str) -> Result<Option<u64>, String> {
    if s == "-" { Ok(None) } else { s.parse().map(Some).map_err(|_| format!("{s:?} is not a number")) }
}

/// Where the features stand that a server from before them does not know
/// (`gate::IN_TENANTS_FILE`): in the tenants file they would keep it from
/// starting.
fn newer_features_file(tenants: &std::path::Path) -> PathBuf {
    tenants.with_extension("features")
}

/// Reads `name feature=on,…` lines into `tenants`. A name this server does
/// not know is a newer one's: left out, and said.
fn read_newer_features(path: &std::path::Path, tenants: &mut BTreeMap<String, Tenant>) -> Result<(), String> {
    let text = match std::fs::read_to_string(path) {
        Ok(text) => text,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(format!("{}: {e}", path.display())),
    };
    for line in text.lines().filter(|l| !l.trim().is_empty()) {
        let malformed = || format!("{}: a malformed line {line:?}", path.display());
        let (name, list) = line.trim().split_once(' ').ok_or_else(malformed)?;
        let Some(tenant) = tenants.get_mut(name) else { continue };
        for part in list.split(',') {
            let (feature, value) = part.split_once('=').ok_or_else(malformed)?;
            match crate::gate::feature(feature) {
                Some(f) => tenant.features.set(f.bit, Some(crate::gate::on_off(value).map_err(|_| malformed())?)),
                None => log::warn!("{}: feature {feature:?} of {name} is not known to this server", path.display()),
            }
        }
    }
    Ok(())
}

impl Directory {
    pub fn open(path: Option<PathBuf>) -> Result<Directory, String> {
        let mut tenants = BTreeMap::new();
        if let Some(p) = &path {
            match std::fs::read_to_string(p) {
                Ok(text) => {
                    for line in text.lines().filter(|l| !l.trim().is_empty()) {
                        let w: Vec<&str> = line.split_whitespace().collect();
                        let features_of = |f: &str| Overrides::from_text(f).map_err(|e| format!("{}: {e}", p.display()));
                        let (name, owner, conns, bytes, timeout, features, privacy) = match w.as_slice() {
                            [n, o, c, b, t] => (n, o, c, b, t, Overrides::default(), Privacy::Managed),
                            [n, o, c, b, t, f] => (n, o, c, b, t, features_of(f)?, Privacy::Managed),
                            [n, o, c, b, t, f, m] => (
                                n,
                                o,
                                c,
                                b,
                                t,
                                features_of(f)?,
                                Privacy::from_text(m).map_err(|e| format!("{}: {e}", p.display()))?,
                            ),
                            _ => return Err(format!("{}: a malformed line {line:?}", p.display())),
                        };
                        let limits = TenantLimits {
                            max_connections: parse_opt(conns)?.map(|v| v as u32),
                            max_bytes: parse_opt(bytes)?,
                            statement_timeout_ms: parse_opt(timeout)?,
                        };
                        tenants.insert(name.to_string(), Tenant { owner: owner.to_string(), limits, features, privacy });
                    }
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(format!("{}: {e}", p.display())),
            }
        }
        if let Some(p) = &path {
            read_newer_features(&newer_features_file(p), &mut tenants)?;
        }
        let overrides = AtomicBool::new(tenants.values().any(|t| !t.features.is_empty()));
        let created = Created::open(path.as_ref().map(|p| p.with_extension("created")), &tenants)?;
        let spent = Spent::open(path.as_ref().map(|p| p.with_extension("approvals")))?;
        Ok(Directory {
            path,
            tenants: RwLock::new(tenants),
            created: std::sync::Mutex::new(created),
            overrides,
            defaults: std::sync::atomic::AtomicU32::new(crate::gate::ALL),
            permits: Permits::default(),
            spent,
            dropping: std::sync::Mutex::new(BTreeMap::new()),
        })
    }

    /// The shard's feature defaults, shown by `SHOW TENANTS`.
    pub fn with_defaults(self, defaults: u32) -> Directory {
        self.defaults.store(defaults, Ordering::Relaxed);
        self
    }

    pub fn has_feature_overrides(&self) -> bool {
        self.overrides.load(Ordering::Relaxed)
    }

    /// `database`'s own feature settings (none for a database that is not
    /// a tenant).
    pub fn features(&self, database: &str) -> Overrides {
        if !self.has_feature_overrides() {
            return Overrides::default();
        }
        self.tenants.read().unwrap().get(database).map(|t| t.features).unwrap_or_default()
    }

    fn note_overrides(&self, tenants: &BTreeMap<String, Tenant>) {
        self.overrides.store(tenants.values().any(|t| !t.features.is_empty()), Ordering::Relaxed);
    }

    /// `database`'s privacy mode as its record has it (managed for a
    /// database that is not a tenant).
    pub fn privacy(&self, database: &str) -> Privacy {
        self.tenants.read().unwrap().get(database).map(|t| t.privacy.clone()).unwrap_or_default()
    }

    pub fn limits(&self, database: &str) -> Option<TenantLimits> {
        self.tenants.read().unwrap().get(database).map(|t| t.limits.clone())
    }

    fn created(&self) -> std::sync::MutexGuard<'_, Created> {
        self.created.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Saves the directory with `name` new in it, made now. The time goes
    /// first: a tenant recorded without one would be let into an earlier
    /// tenant's backup. On an error neither is kept.
    fn save_new(&self, tenants: &mut BTreeMap<String, Tenant>, name: &str) -> Result<(), String> {
        let done = if self.path.is_none() { Ok(()) } else { self.created().set(name, Some(now_us())) };
        if let Err(e) = done.and_then(|()| self.save(tenants)) {
            tenants.remove(name);
            self.forget_created(name);
            return Err(e);
        }
        Ok(())
    }

    /// `name` is not a tenant any more. A time left behind by a failed write
    /// is dropped at the next start, and replaced when the name is made
    /// again.
    fn forget_created(&self, name: &str) {
        if let Err(e) = self.created().set(name, None) {
            log::warn!("when tenant {name} was made could not be forgotten: {e}");
        }
    }

    fn save(&self, tenants: &BTreeMap<String, Tenant>) -> Result<(), String> {
        let Some(path) = &self.path else {
            return Err("tenants_file is not set in the enterprise configuration".to_string());
        };
        let mut text = String::new();
        for (name, t) in tenants {
            text.push_str(&format!(
                "{name} {} {} {} {} {}",
                t.owner,
                opt(t.limits.max_connections.map(u64::from)),
                opt(t.limits.max_bytes),
                opt(t.limits.statement_timeout_ms),
                t.features.only(crate::gate::IN_TENANTS_FILE).to_text()
            ));
            // The mode column only when it is not the default, so a file of
            // managed tenants stays readable by a build before modes.
            if t.privacy.is_customer() {
                text.push(' ');
                text.push_str(&t.privacy.to_text());
            }
            text.push('\n');
        }
        // The features an older server does not know go first: a crash
        // between the two leaves a switch without its tenant, not lost.
        let newer: String = tenants
            .iter()
            .map(|(name, t)| (name, t.features.only(!crate::gate::IN_TENANTS_FILE)))
            .filter(|(_, f)| !f.is_empty())
            .map(|(name, f)| format!("{name} {}\n", f.to_text()))
            .collect();
        let beside = newer_features_file(path);
        if !newer.is_empty() || beside.exists() {
            crate::replace_file(&beside, newer.as_bytes())?;
        }
        crate::replace_file(path, text.as_bytes())
    }

    /// Whether `sql` is a tenant statement, without acting on it: the
    /// caller is checked on this before [`Directory::rewrite`] changes
    /// anything.
    pub fn is_tenant_statement(sql: &str) -> bool {
        let up = sql.trim_start().to_ascii_uppercase();
        let w: Vec<&str> = up.split_whitespace().take(2).collect();
        if matches!(w.as_slice(), ["CREATE" | "ALTER" | "DROP" | "MOVE" | "RESTORE" | "ADOPT", "TENANT"] | ["SHOW", "TENANTS" | "TENANTS;" | "FEATURES" | "FEATURES;"]) {
            return true;
        }
        // The shard's admission: whole words, as `SHOW SHARD LOAD` and the
        // like are the engine's.
        let w4: Vec<&str> = up.split_whitespace().take(4).map(|w| w.trim_end_matches(';')).collect();
        matches!(w4.as_slice(), ["ALTER", "SHARD", "SET", "ADMISSION"] | ["SHOW", "SHARD", "ADMISSION", ..])
    }

    /// What the tenants' limits reserve, leaving `except` out (the one being
    /// changed).
    fn reserved(tenants: &BTreeMap<String, Tenant>, except: Option<&str>) -> crate::admission::Reserved {
        let mut r = crate::admission::Reserved::default();
        for (name, t) in tenants.iter().filter(|(n, _)| Some(n.as_str()) != except) {
            let _ = name;
            r.databases += 1;
            r.storage_bytes = r.storage_bytes.saturating_add(t.limits.max_bytes.unwrap_or(0));
            r.connections = r.connections.saturating_add(t.limits.max_connections.map(u64::from).unwrap_or(0));
        }
        r
    }

    /// Whether `limits` fit the shard's capacity (a new database, or a
    /// change of `name`'s): `Err` with why not.
    fn fits(tenants: &BTreeMap<String, Tenant>, name: &str, limits: &TenantLimits, new_database: bool) -> Result<(), String> {
        let state = crate::admission::current();
        let Some(cap) = state.capacity.filter(|_| !state.locked) else { return Ok(()) };
        cap.fits(Self::reserved(tenants, Some(name)), limits.max_bytes, limits.max_connections.map(u64::from), new_database)
            .map_err(|why| format!("42501: this shared shard has no room for {name}: {why}. Place it on another shard, or on a dedicated one."))
    }

    /// The statements for `sql`, when it is a tenant statement. It changes
    /// the directory: call it for the operator alone.
    pub fn rewrite(&self, sql: &str) -> Option<Result<Vec<String>, String>> {
        let t = sql.trim().trim_end_matches(';').trim();
        let up = t.to_ascii_uppercase();
        let words: Vec<&str> = t.split_whitespace().collect();
        let upw: Vec<&str> = up.split_whitespace().collect();
        match upw.as_slice() {
            ["CREATE", "TENANT", ..] => Some(self.create(t, &words, &upw)),
            ["ALTER", "TENANT", _, "SET", "LIMITS", ..] => Some(self.alter(t, &words)),
            ["ALTER", "TENANT", _, "SET", "FEATURES", ..] => Some(self.alter_features(t, &words)),
            ["ALTER", "TENANT", _, "SET", "MODE", ..] => Some(self.alter_mode(t, &words, &upw)),
            ["ALTER", "TENANT", _, "RESET", "PASSWORD", ..] => Some(self.reset_password(t, &words)),
            ["DROP", "TENANT", ..] => Some(self.drop(&words, &upw)),
            ["RESTORE", "TENANT", ..] => Some(self.restore(t, &words, &upw)),
            ["ADOPT", "TENANT", ..] => Some(self.adopt(t, &words, &upw)),
            ["ALTER", "SHARD", "SET", "ADMISSION", ..] => Some(set_admission(t).map(|()| vec![self.show_admission()])),
            ["SHOW", "SHARD", "ADMISSION"] => Some(Ok(vec![self.show_admission()])),
            ["SHOW", "TENANTS"] => Some(Ok(vec![self.show()])),
            ["SHOW", "FEATURES"] => Some(Ok(vec![self.show_features()])),
            ["MOVE", "TENANT", ..] => Some(Err(
                "MOVE TENANT needs a whole database's copy between shards, which is not built yet".to_string(),
            )),
            _ => None,
        }
    }

    fn create(&self, t: &str, words: &[&str], up: &[&str]) -> Result<Vec<String>, String> {
        let usage = "the statement is `CREATE TENANT name OWNER role PASSWORD '…' [LIMITS (…)] [FEATURES (…)] \
                     [MODE managed | MODE customer KEY 'provider-uri' [APPROVER 'mldsa65:…']]`";
        if up.get(3) != Some(&"OWNER") || up.get(5) != Some(&"PASSWORD") {
            return Err(usage.to_string());
        }
        let name = ident(words.get(2).ok_or(usage)?)?;
        let owner = ident(words.get(4).ok_or(usage)?)?;
        let at = t.find('\'').ok_or(usage)?;
        let end = literal_end(t, at).ok_or(usage)?;
        let password = &t[at..end];
        let (rest, privacy) = mode_clause(&t[end..], usage)?;
        let (limits, features) = limits_and_features(rest, usage)?;
        if !crate::admission::current().admits(&name) {
            return Err(crate::admission::refusal(&name));
        }
        let mut tenants = self.tenants.write().unwrap();
        if tenants.contains_key(&name) {
            return Err(format!("tenant \"{name}\" already exists"));
        }
        Self::fits(&tenants, &name, &limits, true)?;
        // A customer-controlled database is made encrypted under its key,
        // with its owner as its only role (core: `CREATE DATABASE …
        // ENCRYPTION KEY`).
        let encryption = match &privacy {
            Privacy::Managed => String::new(),
            Privacy::Customer { provider, .. } => format!(" ENCRYPTION KEY {}", crate::privacy::quote(provider)),
        };
        tenants.insert(name.clone(), Tenant { owner: owner.clone(), limits, features, privacy });
        self.save_new(&mut tenants, &name)?;
        self.note_overrides(&tenants);
        Ok(vec![
            // CREATEROLE: the owner manages the roles of its own database
            // (roles are per database), never a superuser (R2), and the
            // operator's deny-list holds on top.
            format!("CREATE ROLE \"{owner}\" LOGIN CREATEROLE PASSWORD {password}"),
            format!("CREATE DATABASE \"{name}\" OWNER \"{owner}\"{encryption}"),
            format!("DROP ROLE \"{owner}\""),
        ])
    }

    /// `ADOPT TENANT name OWNER role [LIMITS (…)] [FEATURES (…)]`: records
    /// a database that is already here (a promoted standby, a database
    /// moved in) as a tenant, with the record its old shard had, and makes
    /// nothing: no role, no database. The owner and its password are the
    /// database's own, which came with it. The shard's admission holds as
    /// for a new tenant.
    fn adopt(&self, t: &str, words: &[&str], up: &[&str]) -> Result<Vec<String>, String> {
        let usage = "the statement is `ADOPT TENANT name OWNER role [LIMITS (…)] [FEATURES (…)]`";
        if up.get(3) != Some(&"OWNER") {
            return Err(usage.to_string());
        }
        let name = ident(words.get(2).ok_or(usage)?)?;
        let owner = ident(words.get(4).ok_or(usage)?)?;
        // What follows the owner's name.
        let after_owner = {
            let at = keyword_after_name(t, words, "OWNER")? + "OWNER".len();
            let rest = t[at..].trim_start();
            rest[rest.find(char::is_whitespace).unwrap_or(rest.len())..].to_string()
        };
        let (limits, features) = limits_and_features(&after_owner, usage)?;
        if !crate::admission::current().admits(&name) {
            return Err(crate::admission::refusal(&name));
        }
        let mut tenants = self.tenants.write().unwrap();
        if tenants.contains_key(&name) {
            return Err(format!("tenant \"{name}\" already exists"));
        }
        Self::fits(&tenants, &name, &limits, true)?;
        tenants.insert(name.clone(), Tenant { owner, limits, features, privacy: Privacy::Managed });
        // Its time is that of its adoption: what this shard's backup holds
        // from before it is not known to be this database's.
        self.save_new(&mut tenants, &name)?;
        self.note_overrides(&tenants);
        Ok(vec![format!("SELECT 'tenant {name} adopted' AS result")])
    }

    /// `ALTER TENANT name SET LIMITS (…)`: the limits named are set, one that
    /// is `default` is taken away, and the others stay, as with FEATURES.
    fn alter(&self, t: &str, words: &[&str]) -> Result<Vec<String>, String> {
        let name = ident(words[2])?;
        let at = keyword_after_name(t, words, "LIMITS")? + 6;
        let mut tenants = self.tenants.write().unwrap();
        let mut limits = tenants.get(&name).ok_or_else(|| format!("tenant \"{name}\" does not exist"))?.limits.clone();
        parse_limits(&t[at..], &mut limits)?;
        // Raising a database's limits must fit too: what it reserves grows.
        Self::fits(&tenants, &name, &limits, false)?;
        let entry = tenants.get_mut(&name).expect("checked above");
        let before = entry.limits.clone();
        entry.limits = limits;
        if let Err(e) = self.save(&tenants) {
            tenants.get_mut(&name).unwrap().limits = before;
            return Err(e);
        }
        Ok(vec![format!("SELECT 'tenant {name}''s limits are set' AS result")])
    }

    fn alter_features(&self, t: &str, words: &[&str]) -> Result<Vec<String>, String> {
        let name = ident(words[2])?;
        let at = keyword_after_name(t, words, "FEATURES")?;
        let (_, group, after) = clause(&t[at..]).ok_or("ALTER TENANT name SET FEATURES (name = on | off | default, …)")?;
        if !after.trim().is_empty() {
            return Err("ALTER TENANT name SET FEATURES (…) takes nothing after the list".to_string());
        }
        let mut tenants = self.tenants.write().unwrap();
        let Some(entry) = tenants.get_mut(&name) else {
            return Err(format!("tenant \"{name}\" does not exist"));
        };
        let before = entry.features;
        let mut features = before;
        parse_features(group, &mut features)?;
        entry.features = features;
        if let Err(e) = self.save(&tenants) {
            tenants.get_mut(&name).unwrap().features = before;
            return Err(e);
        }
        self.note_overrides(&tenants);
        Ok(vec![format!("SELECT 'tenant {name}''s features are set' AS result")])
    }

    /// `ALTER TENANT name SET MODE managed [APPROVAL '…']` or
    /// `… SET MODE customer KEY 'uri' [APPROVER '…'] [APPROVAL '…']`
    /// (`crate::privacy`): rewritten to the core's mode switch, a fresh copy
    /// of the database. Leaving customer-controlled, or for one that is,
    /// another key provider or approver, needs the customer's approval.
    fn alter_mode(&self, t: &str, words: &[&str], up: &[&str]) -> Result<Vec<String>, String> {
        let name = ident(words[2])?;
        let at = keyword_after_name(t, words, "MODE")? + "MODE".len();
        let approval = crate::privacy::literal_after(t, "APPROVAL").transpose()?;
        let without_approval = match t.to_ascii_uppercase().rfind(" APPROVAL ") {
            Some(i) if i > at => &t[..i],
            _ => t,
        };
        let clause_text = format!(" MODE {}", &without_approval[at..]);
        let (rest, next) = mode_clause(&clause_text, "ALTER TENANT name SET MODE managed | customer KEY '…'")?;
        if !rest.trim().is_empty() {
            return Err(format!("unexpected {:?} after SET MODE", rest.trim()));
        }
        let _ = up;
        let mut tenants = self.tenants.write().unwrap();
        let Some(entry) = tenants.get_mut(&name) else {
            return Err(format!("tenant \"{name}\" does not exist"));
        };
        let before = entry.privacy.clone();
        let (statement, permit) = match (&before, &next) {
            (Privacy::Managed, Privacy::Managed) => {
                return Ok(vec![format!("SELECT 'tenant {name} is managed' AS result")]);
            }
            // Giving the operator's access up needs nobody's approval.
            (Privacy::Managed, Privacy::Customer { provider, .. }) => {
                (format!("ALTER DATABASE \"{name}\" ENCRYPTION KEY {}", crate::privacy::quote(provider)), None)
            }
            (Privacy::Customer { approver, .. }, Privacy::Managed) => {
                crate::privacy::approve(&self.spent, approver.as_deref(), approval.as_deref(), &name, "mode-managed", "")?;
                (
                    format!("ALTER DATABASE \"{name}\" ENCRYPTION NONE"),
                    Some(Permit::Encryption { database: name.clone(), change: "none".to_string() }),
                )
            }
            (Privacy::Customer { approver, provider: old }, Privacy::Customer { provider, approver: new_approver }) => {
                if old == provider && approver == new_approver {
                    return Ok(vec![format!("SELECT 'tenant {name} is customer-controlled' AS result")]);
                }
                let argument = format!("{provider}\n{}", new_approver.as_deref().unwrap_or(""));
                crate::privacy::approve(&self.spent, approver.as_deref(), approval.as_deref(), &name, "rekey", &argument)?;
                if old == provider {
                    // Only the approver changes: nothing for the database to do.
                    (format!("SELECT 'tenant {name}''s approver is replaced' AS result"), None)
                } else {
                    (
                        format!("ALTER DATABASE \"{name}\" ENCRYPTION KEY {}", crate::privacy::quote(provider)),
                        Some(Permit::Encryption { database: name.clone(), change: format!("key {provider}") }),
                    )
                }
            }
        };
        entry.privacy = next;
        if let Err(e) = self.save(&tenants) {
            tenants.get_mut(&name).unwrap().privacy = before;
            return Err(e);
        }
        if let Some(permit) = permit {
            self.permits.arm(permit);
        }
        Ok(vec![statement])
    }

    /// `ALTER TENANT name RESET PASSWORD '…' [APPROVAL '…']`: the owner's
    /// password, set by the narrow path (`ALTER DATABASE … ALTER ROLE …
    /// PASSWORD`), never by the operator's session inside the database. For
    /// a customer-controlled tenant the password must be a SCRAM verifier
    /// the customer computed, approved by its token.
    fn reset_password(&self, t: &str, words: &[&str]) -> Result<Vec<String>, String> {
        let name = ident(words[2])?;
        let password = crate::privacy::literal_after(t, "PASSWORD")
            .ok_or("ALTER TENANT name RESET PASSWORD '…' [APPROVAL '…']")??;
        let approval = crate::privacy::literal_after(t, "APPROVAL").transpose()?;
        let tenant = self
            .tenants
            .read()
            .unwrap()
            .get(&name)
            .cloned()
            .ok_or_else(|| format!("tenant \"{name}\" does not exist"))?;
        if let Privacy::Customer { approver, .. } = &tenant.privacy {
            if !password.starts_with("SCRAM-SHA-256$") {
                return Err(format!(
                    "42501: tenant \"{name}\" is customer-controlled: its password is reset with a SCRAM-SHA-256 \
                     verifier the customer computed, so the operator never holds the password"
                ));
            }
            crate::privacy::approve(&self.spent, approver.as_deref(), approval.as_deref(), &name, "reset-password", &password)?;
            self.permits.arm(Permit::Password { database: name.clone(), role: tenant.owner.clone(), password: password.clone() });
        } else if password.len() < 12 && !password.starts_with("SCRAM-SHA-256$") {
            return Err("a password of at least 12 characters".to_string());
        }
        Ok(vec![format!(
            "ALTER DATABASE \"{name}\" ALTER ROLE \"{}\" PASSWORD {}",
            tenant.owner,
            crate::privacy::quote(&password)
        )])
    }

    /// `DROP TENANT [IF EXISTS] name [[WITH] (FORCE)]`. The customer's open
    /// sessions are ended first (57P01), on every port, as `DROP DATABASE …
    /// WITH (FORCE)` ends them: a customer that is gone has none. FORCE says
    /// the same, and is what earlier versions needed for it.
    fn drop(&self, words: &[&str], up: &[&str]) -> Result<Vec<String>, String> {
        let if_exists = up.get(2) == Some(&"IF") && up.get(3) == Some(&"EXISTS");
        let at = if if_exists { 4 } else { 2 };
        let name = ident(words.get(at).ok_or("DROP TENANT names no tenant")?)?;
        if !matches!(up.get(at + 1..).unwrap_or_default().concat().as_str(), "" | "(FORCE)" | "WITH(FORCE)") {
            return Err("the statement is `DROP TENANT [IF EXISTS] name [WITH (FORCE)]`".to_string());
        }
        let mut tenants = self.tenants.write().unwrap();
        let Some(record) = tenants.remove(&name) else {
            return if if_exists {
                Ok(vec![format!("SELECT 'tenant {name} does not exist, skipping' AS result")])
            } else {
                Err(format!("tenant \"{name}\" does not exist"))
            };
        };
        if let Err(e) = self.save(&tenants) {
            tenants.insert(name.clone(), record);
            return Err(e);
        }
        self.note_overrides(&tenants);
        let made = self.created().at.get(&name).copied();
        self.forget_created(&name);
        self.dropping.lock().unwrap().insert(name.clone(), (record, made));
        // IF EXISTS: a record whose database is gone already (one left by
        // a failure before the directory took such records back) is
        // dropped too, never put back by a DROP DATABASE that found nothing.
        Ok(vec![format!("DROP DATABASE IF EXISTS \"{name}\" WITH (FORCE)")])
    }

    /// `RESTORE TENANT src AS dst [AT '2026-11-28T10:00:00Z' | AT LSN n | AT SNAPSHOT '…']`:
    /// a new tenant `dst` holding `src` as it was at that point (now, when
    /// none is named), a branch without a merge base on this shard. It
    /// takes `src`'s owner, limits and features; its roles and passwords are
    /// those `src` had then. A past point comes out of this shard's backup,
    /// and is refused when it is from before `src` was made: the backup may
    /// hold an earlier database of that name, another customer's.
    fn restore(&self, t: &str, words: &[&str], up: &[&str]) -> Result<Vec<String>, String> {
        let usage = "the statement is `RESTORE TENANT src AS dst [AT '<RFC 3339 time>' | AT LSN n | AT SNAPSHOT '<id>']`";
        if up.get(3) != Some(&"AS") {
            return Err(usage.to_string());
        }
        let src = ident(words.get(2).ok_or(usage)?)?;
        let dst = ident(words.get(4).ok_or(usage)?)?;
        // The second the point is in, when it says one.
        let mut begins: Option<i64> = None;
        let point = match up.get(5..).unwrap_or(&[]) {
            [] => String::new(),
            ["AT", "LSN", n] if n.bytes().all(|b| b.is_ascii_digit()) => {
                // The log's positions carry no time to check here.
                begins = None;
                format!(" AS OF LSN {n}")
            }
            // A time is the bare literal: `TIME '…'` is SQL's typed literal,
            // which the engine turns into a cast before this sees it.
            ["AT", first, ..] if first.starts_with('\'') || matches!(*first, "TIME" | "TIMESTAMP" | "SNAPSHOT") => {
                let at = t.find('\'').ok_or(usage)?;
                let end = literal_end(t, at).ok_or(usage)?;
                if !t[end..].trim().is_empty() {
                    return Err(usage.to_string());
                }
                let kind = if *first == "SNAPSHOT" { "SNAPSHOT" } else { "TIMESTAMP" };
                let value = t[at + 1..end - 1].trim();
                begins = if kind == "SNAPSHOT" { snapshot_time(value) } else { restore_time(value) };
                format!(" AS OF {kind} {}", &t[at..end])
            }
            _ => return Err(usage.to_string()),
        };
        if !crate::admission::current().admits(&dst) {
            return Err(crate::admission::refusal(&dst));
        }
        let mut tenants = self.tenants.write().unwrap();
        // Before the other refusals: a caller that cleans up after one of
        // those by dropping `dst` must not drop a tenant that was there.
        if tenants.contains_key(&dst) {
            return Err(format!("tenant \"{dst}\" already exists"));
        }
        let Some(from) = tenants.get(&src).cloned() else {
            return Err(format!("tenant \"{src}\" does not exist"));
        };
        // A restore is a branch, a plaintext copy: refused for a
        // customer-controlled tenant before anything is recorded.
        if from.privacy.is_customer() {
            return Err(format!(
                "tenant \"{src}\" is customer-controlled: RESTORE TENANT copies it outside its key; restore its \
                 backup with the key instead (docs/customer-keys.md)"
            ));
        }
        // A past point comes out of the backup, which holds this database
        // only with its add-on on. A copy of now needs no backup.
        let defaults = self.defaults.load(Ordering::Relaxed);
        if !point.is_empty() && from.features.apply(defaults) & crate::gate::BACKUP == 0 {
            return Err(format!(
                "tenant \"{src}\" has no backup add-on (feature backup), so the shard's backup holds none of it: \
                 only a copy of now (RESTORE TENANT {src} AS {dst}) can be made"
            ));
        }
        // One answer whether or not an earlier database had the name. A
        // point is the start of its second, so one in the second the tenant
        // was made in is from before it; one that names no time is refused.
        let made = self.created().at.get(&src).copied();
        if let Some(made) = made
            && !point.is_empty()
            && begins.is_none_or(|b| b < made)
        {
            return Err(format!(
                "tenant \"{src}\" was made at {} UTC: it can be restored to a time, or a snapshot, from after that",
                rasterizeddb_core::pg_params::format_timestamp_us(made)
            ));
        }
        // A copy reserves what the original does.
        Self::fits(&tenants, &dst, &from.limits, true)?;
        tenants.insert(dst.clone(), from);
        self.save_new(&mut tenants, &dst)?;
        self.note_overrides(&tenants);
        Ok(vec![format!("CREATE BRANCH \"{dst}\" FROM \"{src}\"{point} WITHOUT BASE")])
    }

    /// The statements [`Directory::rewrite`] gave for `sql` have run, all
    /// of them (`failed_at` `None`) or up to the one at `failed_at`, which
    /// failed: takes back what the directory recorded for work that did not
    /// happen, and returns statements undoing the steps that did.
    ///
    /// - `CREATE TENANT` (CREATE ROLE, CREATE DATABASE, DROP ROLE): no
    ///   database when either of the first two failed, so no tenant; the
    ///   role a CREATE ROLE made goes too. A failed CREATE ROLE made none
    ///   (the role was already there, and is not this statement's to drop).
    /// - `RESTORE TENANT` (CREATE BRANCH): no copy, no tenant.
    /// - `DROP TENANT` (DROP DATABASE): the database is still here, so its
    ///   record comes back.
    pub fn finished(&self, sql: &str, failed_at: Option<usize>) -> Vec<String> {
        let t = sql.trim().trim_end_matches(';').trim();
        let up = t.to_ascii_uppercase();
        let words: Vec<&str> = t.split_whitespace().collect();
        let upw: Vec<&str> = up.split_whitespace().collect();
        let name_at = |i: usize| words.get(i).and_then(|w| ident(w).ok());
        match (upw.as_slice(), failed_at) {
            (["DROP", "TENANT", ..], _) => {
                let if_exists = upw.get(2) == Some(&"IF") && upw.get(3) == Some(&"EXISTS");
                let Some(name) = name_at(if if_exists { 4 } else { 2 }) else { return Vec::new() };
                let record = self.dropping.lock().unwrap().remove(&name);
                if let (Some((record, made)), Some(0)) = (record, failed_at) {
                    let mut tenants = self.tenants.write().unwrap();
                    // A CREATE TENANT of the name in between made its own.
                    if !tenants.contains_key(&name) {
                        tenants.insert(name.clone(), record);
                        if let Err(e) = self.created().set(&name, made) {
                            log::error!("DROP TENANT {name} failed and when it was made could not be put back: {e}");
                        }
                        if let Err(e) = self.save(&tenants) {
                            log::error!("DROP TENANT {name} failed and its record could not be put back: {e}");
                        }
                        self.note_overrides(&tenants);
                    }
                }
                Vec::new()
            }
            (["CREATE", "TENANT", ..], Some(i @ (0 | 1))) => {
                let (Some(name), Some(owner)) = (name_at(2), name_at(4)) else { return Vec::new() };
                if let Err(e) = self.forget(&name) {
                    log::error!("CREATE TENANT {name} failed and its record could not be taken out: {e}");
                }
                if i == 1 { vec![format!("DROP ROLE IF EXISTS \"{owner}\"")] } else { Vec::new() }
            }
            (["RESTORE", "TENANT", ..], Some(0)) => {
                let Some(dst) = name_at(4) else { return Vec::new() };
                if let Err(e) = self.forget(&dst) {
                    log::error!("RESTORE TENANT … AS {dst} failed and its record could not be taken out: {e}");
                }
                Vec::new()
            }
            _ => Vec::new(),
        }
    }

    /// Takes `name` out of the directory alone, its database left: what a
    /// caller undoes a tenant statement whose database work failed with.
    pub fn forget(&self, name: &str) -> Result<bool, String> {
        let mut tenants = self.tenants.write().unwrap();
        if tenants.remove(name).is_none() {
            return Ok(false);
        }
        self.forget_created(name);
        self.save(&tenants)?;
        self.note_overrides(&tenants);
        Ok(true)
    }

    /// `SHOW SHARD ADMISSION`: `admission` (open / locked), the databases
    /// a locked shard takes, an open one's capacity (empty: none), and what
    /// its tenants' limits reserve.
    fn show_admission(&self) -> String {
        let s = crate::admission::current();
        let r = Self::reserved(&self.tenants.read().unwrap(), None);
        let list: Vec<&str> = s.databases.iter().map(String::as_str).collect();
        let n = |v: Option<u64>| v.map_or("CAST(NULL AS BIGINT)".to_string(), |v| v.to_string());
        let c = s.capacity.unwrap_or_default();
        format!(
            "SELECT '{}' AS admission, '{}' AS databases, {} AS capacity_storage_bytes, {} AS capacity_connections, {} AS capacity_databases, \
             {} AS reserved_storage_bytes, {} AS reserved_connections, {} AS tenants",
            if s.locked { "locked" } else { "open" },
            list.join(",").replace('\'', "''"),
            n(c.storage_bytes),
            n(c.connections),
            n(c.databases),
            r.storage_bytes,
            r.connections,
            r.databases
        )
    }

    /// `SHOW FEATURES`: every feature this server can switch, what it
    /// covers, whether it is a preview and on by default. What a console
    /// draws its list from, so it offers what the server knows.
    fn show_features(&self) -> String {
        let defaults = self.defaults.load(Ordering::Relaxed);
        crate::gate::FEATURES
            .iter()
            .map(|f| {
                format!(
                    "SELECT '{}' AS feature, '{}' AS covers, {} AS preview, {} AS on_by_default",
                    f.name,
                    f.covers.replace('\'', "''"),
                    f.bit & crate::gate::PREVIEW != 0,
                    f.bit & defaults != 0
                )
            })
            .collect::<Vec<_>>()
            .join(" UNION ALL ")
    }

    fn show(&self) -> String {
        let tenants = self.tenants.read().unwrap();
        if tenants.is_empty() {
            return "SELECT CAST(NULL AS TEXT) AS tenant, CAST(NULL AS TEXT) AS owner, CAST(NULL AS BIGINT) AS connections, \
                    CAST(NULL AS BIGINT) AS max_bytes, CAST(NULL AS BIGINT) AS statement_timeout_ms, \
                    CAST(NULL AS TEXT) AS features, CAST(NULL AS TEXT) AS features_off, CAST(NULL AS TEXT) AS mode, CAST(NULL AS TEXT) AS key_provider, \
                    CAST(NULL AS BIGINT) AS used_bytes, CAST(NULL AS BOOLEAN) AS over_quota, CAST(NULL AS TEXT) AS created_at WHERE 1 = 0"
                .to_string();
        }
        let n = |v: Option<u64>| v.map_or("CAST(NULL AS BIGINT)".to_string(), |v| v.to_string());
        let defaults = self.defaults.load(Ordering::Relaxed);
        let created = self.created();
        let made = |name: &str| match created.at.get(name) {
            Some(us) => format!("'{}'", rasterizeddb_core::pg_params::format_timestamp_us(*us)),
            None => "CAST(NULL AS TEXT)".to_string(),
        };
        tenants
            .iter()
            .map(|(name, t)| {
                let usage = rasterizeddb_core::core::tenant_quota::usage_of(name);
                format!(
                    "SELECT '{}' AS tenant, '{}' AS owner, {} AS connections, {} AS max_bytes, {} AS statement_timeout_ms, '{}' AS features, \
                     '{}' AS features_off, '{}' AS mode, '{}' AS key_provider, {} AS used_bytes, {} AS over_quota, {} AS created_at",
                    name.replace('\'', "''"),
                    t.owner.replace('\'', "''"),
                    n(t.limits.max_connections.map(u64::from)),
                    n(t.limits.max_bytes),
                    n(t.limits.statement_timeout_ms),
                    crate::gate::names(t.features.apply(defaults)),
                    // Told apart from a feature this server does not know.
                    crate::gate::names(crate::gate::ALL & !t.features.apply(defaults)),
                    t.privacy.name(),
                    t.privacy.shown_provider().replace('\'', "''"),
                    // As the server last measured it; NULL without a limit.
                    n(usage.as_ref().map(|u| u.used)),
                    usage.as_ref().map_or("CAST(NULL AS BOOLEAN)", |u| if u.over() { "TRUE" } else { "FALSE" }),
                    made(name)
                )
            })
            .collect::<Vec<_>>()
            .join(" UNION ALL ")
    }
}

/// A plain or double-quoted identifier, as a bare name.
/// `ALTER SHARD SET ADMISSION OPEN [CAPACITY (storage = '2TB', connections
/// = 2000, databases = 200)]` / `… LOCKED [(a, b)]`.
fn set_admission(t: &str) -> Result<(), String> {
    let next = parse_admission(t)?;
    let a = crate::admission::get().ok_or("this shard's admission was not installed")?;
    a.set(next)
}

/// The setting an `ALTER SHARD SET ADMISSION` names.
fn parse_admission(t: &str) -> Result<crate::admission::State, String> {
    let usage = "the statement is `ALTER SHARD SET ADMISSION OPEN [CAPACITY (storage = '2TB', connections = N, databases = N)]` or `ALTER SHARD SET ADMISSION LOCKED [(database, …)]`";
    let rest: String = t.split_whitespace().skip(4).collect::<Vec<_>>().join(" ");
    let rest = rest.trim();
    let (kind, list) = match rest.split_once(char::is_whitespace) {
        Some((k, l)) => (k, l.trim()),
        None => (rest, ""),
    };
    let group = |list: &str| -> Result<String, String> {
        if list.is_empty() {
            return Ok(String::new());
        }
        list.strip_prefix('(').and_then(|l| l.strip_suffix(')')).map(str::to_string).ok_or_else(|| usage.to_string())
    };
    let next = match kind.to_ascii_uppercase().as_str() {
        "OPEN" if list.is_empty() => crate::admission::State::default(),
        "OPEN" => {
            let (word, inner) = list.split_once(char::is_whitespace).ok_or(usage)?;
            if !word.eq_ignore_ascii_case("CAPACITY") {
                return Err(usage.to_string());
            }
            let inner = group(inner.trim())?;
            let mut items = vec!["open".to_string(), "capacity".to_string()];
            for part in inner.split(',').map(str::trim).filter(|p| !p.is_empty()) {
                let (k, v) = part.split_once('=').ok_or(usage)?;
                items.push(format!("{}={}", k.trim().to_ascii_lowercase(), v.trim().trim_matches('\'')));
            }
            crate::admission::State::parse(&items.iter().map(String::as_str).collect::<Vec<_>>())?
        }
        "LOCKED" => {
            let inner = group(list)?;
            let names: Vec<String> = inner.split(',').map(str::trim).filter(|n| !n.is_empty()).map(ident).collect::<Result<_, _>>()?;
            let mut words: Vec<&str> = vec!["locked"];
            words.extend(names.iter().map(String::as_str));
            crate::admission::State::parse(&words)?
        }
        _ => return Err(usage.to_string()),
    };
    Ok(next)
}

/// A trailing `MODE managed` or `MODE customer KEY 'uri' [APPROVER '…']`:
/// what precedes it, and the mode (managed when absent).
fn mode_clause<'a>(rest: &'a str, usage: &str) -> Result<(&'a str, Privacy), String> {
    let up = rest.to_ascii_uppercase();
    // The clause's MODE: a whole word outside the literals and groups before.
    let Some(at) = up.match_indices(" MODE ").map(|(i, _)| i).find(|i| !up[..*i].contains('\'') || up[..*i].matches('\'').count() % 2 == 0)
    else {
        return Ok((rest, Privacy::Managed));
    };
    let clause = &rest[at + " MODE ".len()..];
    let mut words = clause.split_whitespace();
    let privacy = match words.next().map(str::to_ascii_uppercase).as_deref() {
        Some("MANAGED") => {
            if words.next().is_some() {
                return Err(usage.to_string());
            }
            Privacy::Managed
        }
        Some("CUSTOMER") => {
            let provider = crate::privacy::literal_after(clause, "KEY").ok_or_else(|| usage.to_string())??;
            let approver = crate::privacy::literal_after(clause, "APPROVER").transpose()?;
            if let Some(approver) = &approver {
                crate::privacy::check_approver(approver)?;
            }
            #[cfg(feature = "customer_keys")]
            rasterizeddb_core::core::tde::kek::check_uri(&provider)?;
            #[cfg(not(feature = "customer_keys"))]
            return Err("customer-held keys are not built into this server (feature customer_keys)".to_string());
            #[allow(unreachable_code)]
            Privacy::Customer { provider, approver }
        }
        _ => return Err(usage.to_string()),
    };
    Ok((&rest[..at], privacy))
}

/// `[LIMITS (…)] [FEATURES (…)]`, in either order.
fn limits_and_features(rest: &str, usage: &str) -> Result<(TenantLimits, Overrides), String> {
    let mut rest = rest.trim();
    let mut limits = TenantLimits::default();
    let mut features = Overrides::default();
    while !rest.is_empty() {
        let (clause, group, after) = clause(rest).ok_or(usage)?;
        match clause.to_ascii_uppercase().as_str() {
            "LIMITS" => parse_limits(group, &mut limits)?,
            "FEATURES" => parse_features(group, &mut features)?,
            _ => return Err(usage.to_string()),
        }
        rest = after.trim();
    }
    Ok((limits, features))
}

fn ident(w: &str) -> Result<String, String> {
    let name = if w.starts_with('"') && w.ends_with('"') && w.len() > 1 {
        w[1..w.len() - 1].replace("\"\"", "\"")
    } else {
        w.to_ascii_lowercase()
    };
    if name.is_empty() || name.len() > 63 || name.chars().any(|c| c.is_control() || c == '"' || c.is_whitespace()) {
        return Err(format!("{w:?} is not a name a tenant or its owner may have"));
    }
    Ok(name)
}

/// The end (exclusive) of the string literal opening at `at`.
fn literal_end(t: &str, at: usize) -> Option<usize> {
    let b = t.as_bytes();
    let mut i = at + 1;
    while i < b.len() {
        if b[i] == b'\'' {
            if b.get(i + 1) == Some(&b'\'') {
                i += 2;
                continue;
            }
            return Some(i + 1);
        }
        i += 1;
    }
    None
}

/// Where `keyword` starts in `ALTER TENANT name SET keyword …`: searched
/// past the name, which may itself contain the keyword.
fn keyword_after_name(t: &str, words: &[&str], keyword: &str) -> Result<usize, String> {
    let name_at = t.find(words[2]).ok_or("ALTER TENANT names no tenant")? + words[2].len();
    let up = t[name_at..].to_ascii_uppercase();
    up.find(keyword).map(|i| name_at + i).ok_or_else(|| format!("ALTER TENANT name SET {keyword} (…)"))
}

/// A clause `WORD ( … )` at the start of `s`: the word, what is inside the
/// parentheses, and what follows them.
fn clause(s: &str) -> Option<(&str, &str, &str)> {
    let open = s.find('(')?;
    let word = s[..open].trim();
    if word.is_empty() || word.contains(char::is_whitespace) {
        return None;
    }
    let b = s.as_bytes();
    let (mut depth, mut i, mut quoted) = (0usize, open, false);
    while i < b.len() {
        match b[i] {
            b'\'' => quoted = !quoted,
            b'(' if !quoted => depth += 1,
            b')' if !quoted => {
                depth -= 1;
                if depth == 0 {
                    return Some((word, &s[open..=i], &s[i + 1..]));
                }
            }
            _ => {}
        }
        i += 1;
    }
    None
}

/// `(kv = off, branching = on, roles = default)` into `o`.
fn parse_features(s: &str, o: &mut Overrides) -> Result<(), String> {
    let inner = s.trim().strip_prefix('(').and_then(|s| s.strip_suffix(')')).ok_or("FEATURES takes (name = on | off | default, …)")?;
    for part in inner.split(',').map(str::trim).filter(|p| !p.is_empty()) {
        let (k, v) = part.split_once('=').ok_or_else(|| format!("{part:?}: write name = on | off | default"))?;
        let f = crate::gate::feature(k.trim()).ok_or_else(|| crate::gate::unknown_feature(k.trim()))?;
        let v = v.trim().trim_matches('\'');
        o.set(f.bit, if v.eq_ignore_ascii_case("default") { None } else { Some(crate::gate::on_off(v)?) });
    }
    Ok(())
}

/// `(connections = 50, storage = '20GB', statement_timeout = default)` into
/// `l`; `default` is no such limit.
fn parse_limits(s: &str, l: &mut TenantLimits) -> Result<(), String> {
    let s = s.trim();
    let inner = s.strip_prefix('(').and_then(|s| s.strip_suffix(')')).ok_or("LIMITS takes (key = value, …)")?;
    for part in inner.split(',').map(str::trim).filter(|p| !p.is_empty()) {
        let (k, v) = part.split_once('=').ok_or_else(|| format!("{part:?}: write key = value"))?;
        let v = v.trim().trim_matches('\'');
        let none = v.eq_ignore_ascii_case("default");
        match k.trim().to_ascii_lowercase().as_str() {
            "connections" if none => l.max_connections = None,
            "storage" if none => l.max_bytes = None,
            "statement_timeout" if none => l.statement_timeout_ms = None,
            "connections" => l.max_connections = Some(v.parse().map_err(|_| format!("connections = {v:?}"))?),
            "storage" => l.max_bytes = Some(crate::admission::size(v)?),
            "statement_timeout" => l.statement_timeout_ms = Some(duration_ms(v)?),
            other => return Err(format!("unknown limit {other:?} (connections, storage, statement_timeout)")),
        }
    }
    Ok(())
}

fn duration_ms(v: &str) -> Result<u64, String> {
    let v = v.trim().to_ascii_lowercase();
    let (num, mul) = if let Some(n) = v.strip_suffix("ms") {
        (n, 1)
    } else if let Some(n) = v.strip_suffix('s') {
        (n, 1000)
    } else if let Some(n) = v.strip_suffix("min") {
        (n, 60_000)
    } else {
        (v.as_str(), 1)
    };
    num.trim().parse::<u64>().map(|n| n * mul).map_err(|_| format!("statement_timeout = {v:?}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::gate::{ALL, BACKUP, BRANCHING, KV, ROLES};

    fn dir() -> (tempfile::TempDir, Directory) {
        let t = tempfile::tempdir().unwrap();
        let d = Directory::open(Some(t.path().join("tenants"))).unwrap();
        (t, d)
    }

    /// What a customer once planted beside the operator's file (a ledger's
    /// anchor made directories) stops no change of a tenant.
    #[test]
    fn a_planted_temporary_name_stops_no_tenant_change() {
        let (t, d) = dir();
        for planted in ["tenants.tmp", "tenants.created-tmp", "tenants.approvals.tmp"] {
            std::fs::create_dir(t.path().join(planted)).unwrap();
        }
        d.rewrite("CREATE TENANT acme OWNER o PASSWORD 'p' LIMITS (connections = 5)").unwrap().unwrap();
        let again = Directory::open(Some(t.path().join("tenants"))).unwrap();
        assert_eq!(again.limits("acme").unwrap().max_connections, Some(5));
        // Nothing of the writing is left beside the files.
        let left = std::fs::read_dir(t.path()).unwrap().filter(|f| {
            let f = f.as_ref().unwrap();
            f.file_type().unwrap().is_file() && f.file_name().to_string_lossy().ends_with(".tmp")
        });
        assert_eq!(left.count(), 0);
    }

    #[test]
    fn gate_create_tenant_takes_limits_and_features_in_either_order() {
        let (_t, d) = dir();
        let out = d
            .rewrite("CREATE TENANT acme OWNER acme_admin PASSWORD 'pw ''x'' (LIMITS)' FEATURES (kv = off, branching = on) LIMITS (connections = 5)")
            .unwrap()
            .unwrap();
        assert_eq!(out[0], "CREATE ROLE \"acme_admin\" LOGIN CREATEROLE PASSWORD 'pw ''x'' (LIMITS)'");
        assert_eq!(d.limits("acme").unwrap().max_connections, Some(5));
        assert_eq!(d.features("acme").apply(ALL & !BRANCHING), ALL & !KV);
        assert!(d.has_feature_overrides());
        assert!(d.rewrite("CREATE TENANT b OWNER o PASSWORD 'p' FEATURES (teleport = on)").unwrap().is_err());
        assert!(d.rewrite("CREATE TENANT c OWNER o PASSWORD 'p' COLOURS (red)").unwrap().is_err());
    }

    #[test]
    fn gate_alter_tenant_features_merges_and_survives_a_reopen() {
        let (t, d) = dir();
        d.rewrite("CREATE TENANT features_co OWNER o PASSWORD 'p'").unwrap().unwrap();
        assert!(!d.has_feature_overrides());
        // The name holds the keyword: the list is the one after SET.
        d.rewrite("ALTER TENANT features_co SET FEATURES (kv = off)").unwrap().unwrap();
        d.rewrite("ALTER TENANT features_co SET FEATURES (roles = off, kv = default)").unwrap().unwrap();
        assert_eq!(d.features("features_co").apply(ALL), ALL & !ROLES);
        assert!(d.rewrite("ALTER TENANT nobody SET FEATURES (kv = on)").unwrap().is_err());
        let again = Directory::open(Some(t.path().join("tenants"))).unwrap();
        assert_eq!(again.features("features_co").apply(ALL), ALL & !ROLES);
        assert!(again.has_feature_overrides());
        again.rewrite("ALTER TENANT features_co SET FEATURES (roles = default)").unwrap().unwrap();
        assert!(!again.has_feature_overrides(), "no tenant sets one: the gate can stay off the path");
    }

    #[test]
    fn gate_tenants_file_without_features_reads() {
        let t = tempfile::tempdir().unwrap();
        let p = t.path().join("tenants");
        std::fs::write(&p, "acme acme_admin 50 - 60000\n").unwrap();
        let d = Directory::open(Some(p)).unwrap();
        assert_eq!(d.limits("acme").unwrap().max_connections, Some(50));
        assert_eq!(d.features("acme"), Overrides::default());
    }

    #[test]
    fn a_tenant_statement_whose_database_work_failed_is_taken_back() {
        let (t, d) = dir();
        let tenants = |d: &Directory| d.tenants.read().unwrap().keys().cloned().collect::<Vec<_>>();
        // CREATE ROLE failed (the role was there): no tenant, and the role
        // stays, not this statement's.
        let sql = "CREATE TENANT a OWNER taken PASSWORD 'p'";
        d.rewrite(sql).unwrap().unwrap();
        assert!(d.finished(sql, Some(0)).is_empty());
        // CREATE DATABASE failed: no tenant, the role it made is dropped.
        let sql = "CREATE TENANT b OWNER b_admin PASSWORD 'p'";
        d.rewrite(sql).unwrap().unwrap();
        assert_eq!(d.finished(sql, Some(1)), vec!["DROP ROLE IF EXISTS \"b_admin\"".to_string()]);
        // The last step (DROP ROLE) failed: the database is made, kept.
        let sql = "CREATE TENANT c OWNER c_admin PASSWORD 'p' FEATURES (backup = on)";
        d.rewrite(sql).unwrap().unwrap();
        assert!(d.finished(sql, Some(2)).is_empty());
        assert_eq!(tenants(&d), vec!["c"]);
        made_at(&d, "c", "2026-11-01T00:00:00Z");
        // A refused restore leaves no copy behind; a made one stays.
        let sql = "RESTORE TENANT c AS c_r AT '2026-11-28T10:00:00Z'";
        d.rewrite(sql).unwrap().unwrap();
        d.finished(sql, Some(0));
        assert_eq!(tenants(&d), vec!["c"], "the name is free again");
        d.rewrite(sql).unwrap().unwrap();
        d.finished(sql, None);
        assert_eq!(tenants(&d), vec!["c", "c_r"]);
        // A DROP DATABASE that failed puts the record back, limits and all.
        let sql = "DROP TENANT c";
        assert_eq!(d.rewrite(sql).unwrap().unwrap(), vec!["DROP DATABASE IF EXISTS \"c\" WITH (FORCE)".to_string()], "a record with no database goes too");
        d.finished(sql, Some(0));
        d.rewrite(sql).unwrap().unwrap();
        assert_eq!(tenants(&d), vec!["c_r"]);
        d.finished(sql, Some(0));
        assert_eq!(tenants(&d), vec!["c", "c_r"]);
        assert!(d.features("c").apply(0) & BACKUP != 0, "with its features");
        // A drop that worked is gone for good, and forgets what it held.
        d.rewrite(sql).unwrap().unwrap();
        d.finished(sql, None);
        d.finished(sql, Some(0));
        assert_eq!(tenants(&d), vec!["c_r"]);
        assert!(d.dropping.lock().unwrap().is_empty());
        let again = Directory::open(Some(t.path().join("tenants"))).unwrap();
        assert_eq!(tenants(&again), vec!["c_r"], "what was taken back is saved");
    }

    #[test]
    fn a_drop_takes_force_and_nothing_else() {
        let (_t, d) = dir();
        let tenants = |d: &Directory| d.tenants.read().unwrap().keys().cloned().collect::<Vec<_>>();
        for (sql, runs) in [
            ("DROP TENANT acme WITH (FORCE)", "DROP DATABASE IF EXISTS \"acme\" WITH (FORCE)"),
            ("drop tenant if exists acme with ( force );", "DROP DATABASE IF EXISTS \"acme\" WITH (FORCE)"),
            ("DROP TENANT acme", "DROP DATABASE IF EXISTS \"acme\" WITH (FORCE)"),
        ] {
            d.rewrite("CREATE TENANT acme OWNER boss PASSWORD 'p'").unwrap().unwrap();
            assert_eq!(d.rewrite(sql).unwrap().unwrap(), vec![runs.to_string()], "{sql}");
            // One that fails puts the record back whatever it was asked with.
            d.finished(sql, Some(0));
            assert_eq!(tenants(&d), vec!["acme"], "{sql}");
            for wrong in ["DROP TENANT acme CASCADE", "DROP TENANT acme, other", "DROP TENANT acme WITH (FORCE) now"] {
                assert!(d.rewrite(wrong).unwrap().is_err(), "{wrong}");
                assert_eq!(tenants(&d), vec!["acme"], "{wrong}");
            }
            d.rewrite(sql).unwrap().unwrap();
            d.finished(sql, None);
            assert!(tenants(&d).is_empty());
        }
    }

    /// Records `name` as made at `time`.
    fn made_at(d: &Directory, name: &str, time: &str) {
        d.created().set(name, Some(parse_timestamp_us(time).unwrap())).unwrap();
    }

    #[test]
    fn a_restore_gives_nothing_from_before_the_tenant_was_made() {
        let (t, d) = dir();
        d.rewrite("CREATE TENANT acme OWNER first PASSWORD 'p'").unwrap().unwrap();
        made_at(&d, "acme", "2026-11-01T00:00:00Z");
        assert!(d.rewrite("RESTORE TENANT acme AS r0 AT '2026-11-10T00:00:00Z'").unwrap().is_ok());
        d.rewrite("DROP TENANT acme").unwrap().unwrap();
        d.finished("DROP TENANT acme", None);
        // Another customer takes the name.
        d.rewrite("CREATE TENANT acme OWNER second PASSWORD 'p'").unwrap().unwrap();
        assert!(d.rewrite("RESTORE TENANT acme AS r1 AT '2026-11-10T00:00:00Z'").unwrap().is_err(), "the first one's data");
        made_at(&d, "acme", "2026-11-20T12:00:00.5Z");
        let again = Directory::open(Some(t.path().join("tenants"))).unwrap();
        for d in [&d, &again] {
            for (i, before) in [
                "'2026-11-20T11:59:59Z'",
                "'2026-11-20T12:00:00.9Z'", // resolved to 12:00:00
                "'99999999999999999'",
                "'2026-11-20T12:30:00+01:00'",
                "SNAPSHOT 'snap-20261119T000000Z-1a2b3c4d'",
                "SNAPSHOT 'snap-1'",
                "LSN 42",
                "'yesterday'",
            ]
            .iter()
            .enumerate()
            {
                let e = d.rewrite(&format!("RESTORE TENANT acme AS b{i} AT {before}")).unwrap().unwrap_err();
                assert!(e.contains("2026-11-20 12:00:00"), "{before}: {e}");
                assert!(d.limits(&format!("b{i}")).is_none(), "a refused restore leaves no record");
            }
        }
        assert!(again.rewrite("RESTORE TENANT acme AS a1 AT '2026-11-20T12:00:01Z'").unwrap().is_ok());
        assert!(again.rewrite("RESTORE TENANT acme AS a2 AT SNAPSHOT 'snap-20261121T000000Z-1a2b3c4d'").unwrap().is_ok());
        assert!(again.rewrite("RESTORE TENANT acme AS a3").unwrap().is_ok(), "now is always its own");
        let shown = again.rewrite("SHOW TENANTS").unwrap().unwrap()[0].clone();
        assert!(shown.contains("'2026-11-20 12:00:00.5' AS created_at"), "{shown}");
        // The directory itself reads as before the times were kept.
        let text = std::fs::read_to_string(t.path().join("tenants")).unwrap();
        assert!(text.lines().all(|l| l.split_whitespace().count() == 6), "{text}");
    }

    #[test]
    fn a_failed_drop_keeps_when_the_tenant_was_made() {
        let (_t, d) = dir();
        d.rewrite("CREATE TENANT acme OWNER o PASSWORD 'p'").unwrap().unwrap();
        made_at(&d, "acme", "2026-11-20T12:00:00Z");
        d.rewrite("DROP TENANT acme").unwrap().unwrap();
        assert!(d.created().at.is_empty());
        d.finished("DROP TENANT acme", Some(0));
        assert!(d.rewrite("RESTORE TENANT acme AS b AT '2026-11-10T00:00:00Z'").unwrap().is_err());
        assert!(d.rewrite("RESTORE TENANT acme AS b AT '2026-11-21T00:00:00Z'").unwrap().is_ok());
    }

    #[test]
    fn gate_restore_tenant_copies_the_record_and_branches() {
        let (t, d) = dir();
        d.rewrite("CREATE TENANT acme OWNER acme_admin PASSWORD 'p' LIMITS (connections = 5) FEATURES (kv = off)").unwrap().unwrap();
        // As a tenant made by an earlier build: any point may be asked for.
        d.created().set("acme", None).unwrap();
        let out = d.rewrite("RESTORE TENANT acme AS acme_r AT '2026-11-28T10:00:00Z'").unwrap().unwrap();
        assert_eq!(out, vec!["CREATE BRANCH \"acme_r\" FROM \"acme\" AS OF TIMESTAMP '2026-11-28T10:00:00Z' WITHOUT BASE".to_string()]);
        assert_eq!(d.limits("acme_r").unwrap().max_connections, Some(5));
        assert_eq!(d.features("acme_r").apply(ALL), ALL & !KV);
        let out = d.rewrite("RESTORE TENANT acme AS now_copy").unwrap().unwrap();
        assert_eq!(out[0], "CREATE BRANCH \"now_copy\" FROM \"acme\" WITHOUT BASE");
        assert_eq!(d.rewrite("RESTORE TENANT acme AS l AT LSN 42").unwrap().unwrap()[0], "CREATE BRANCH \"l\" FROM \"acme\" AS OF LSN 42 WITHOUT BASE");
        assert_eq!(
            d.rewrite("RESTORE TENANT acme AS s AT SNAPSHOT 'snap-1'").unwrap().unwrap()[0],
            "CREATE BRANCH \"s\" FROM \"acme\" AS OF SNAPSHOT 'snap-1' WITHOUT BASE"
        );
        assert!(d.rewrite("RESTORE TENANT acme AS tt AT TIME '2026-11-28T10:00:00Z'").unwrap().is_ok(), "the typed spelling, when it arrives as written");
        for bad in [
            "RESTORE TENANT acme AS acme_r",           // taken
            "RESTORE TENANT nobody AS x",              // no source
            "RESTORE TENANT acme INTO x",              // no AS
            "RESTORE TENANT acme AS y AT LSN 4; DROP", // not a number
            "RESTORE TENANT acme AS y AT 'x' AND MORE",
            "RESTORE TENANT acme AS y AT NOON",
        ] {
            assert!(d.rewrite(bad).unwrap().is_err(), "{bad}");
        }
        assert!(d.forget("now_copy").unwrap());
        assert!(!d.forget("now_copy").unwrap());
        let again = Directory::open(Some(t.path().join("tenants"))).unwrap();
        assert!(again.limits("acme_r").is_some() && again.limits("now_copy").is_none(), "kept across a reopen");
    }

    #[test]
    fn gate_tenant_statements_are_known_before_they_act() {
        for s in ["CREATE TENANT a OWNER o PASSWORD 'p'", "drop tenant a", "  ALTER TENANT a SET LIMITS (connections = 1)", "SHOW TENANTS", "RESTORE TENANT a AS b", "MOVE TENANT a TO 1"] {
            assert!(Directory::is_tenant_statement(s), "{s}");
        }
        for s in ["CREATE TABLE tenant (id INT)", "SELECT * FROM tenants", "DROP TABLE tenant", "RESTORE DATABASE FROM S3 TO '/x'"] {
            assert!(!Directory::is_tenant_statement(s), "{s}");
        }
    }

    #[test]
    fn admission_lock_and_capacity_hold_tenants() {
        use crate::admission::{State, set_for_this_test};
        let (_t, d) = dir();
        set_for_this_test(Some(State::parse(&["locked", "acme", "acme_copy"]).unwrap()));
        assert!(d.rewrite("CREATE TENANT acme OWNER o PASSWORD 'p'").unwrap().is_ok(), "the client the shard is for");
        let e = d.rewrite("CREATE TENANT globex OWNER o PASSWORD 'p'").unwrap().unwrap_err();
        assert!(e.contains("locked") && e.contains("globex"), "{e}");
        assert!(d.limits("globex").is_none(), "a refused tenant leaves no record");
        assert!(d.rewrite("RESTORE TENANT acme AS acme_copy").unwrap().is_ok());
        assert!(d.rewrite("RESTORE TENANT acme AS elsewhere").unwrap().is_err(), "a copy is a new database too");
        assert!(d.rewrite("ALTER TENANT acme SET LIMITS (connections = 9)").unwrap().is_ok(), "existing databases keep working");

        // A shared shard: room for what its tenants' limits reserve.
        let (_t2, d) = dir();
        set_for_this_test(Some(State::parse(&["open", "capacity", "storage=10GB", "connections=100", "databases=3"]).unwrap()));
        assert!(d.rewrite("CREATE TENANT a OWNER o PASSWORD 'p' LIMITS (connections = 50, storage = '6GB')").unwrap().is_ok());
        let e = d.rewrite("CREATE TENANT b OWNER o PASSWORD 'p' LIMITS (connections = 10, storage = '5GB')").unwrap().unwrap_err();
        assert!(e.contains("no room for b") && e.contains("storage"), "{e}");
        let e = d.rewrite("CREATE TENANT u OWNER o PASSWORD 'p'").unwrap().unwrap_err();
        assert!(e.contains("needs a storage limit"), "an unlimited tenant belongs on a dedicated shard: {e}");
        assert!(d.rewrite("CREATE TENANT b OWNER o PASSWORD 'p' LIMITS (connections = 10, storage = '4GB')").unwrap().is_ok(), "exactly full");
        let e = d.rewrite("ALTER TENANT a SET LIMITS (connections = 50, storage = '7GB')").unwrap().unwrap_err();
        assert!(e.contains("no room for a"), "raising limits past the room is refused: {e}");
        assert!(d.rewrite("ALTER TENANT a SET LIMITS (connections = 40, storage = '5GB')").unwrap().is_ok(), "lowering fits");
        assert!(d.rewrite("CREATE TENANT c OWNER o PASSWORD 'p' LIMITS (connections = 1, storage = '1GB')").unwrap().is_ok());
        assert!(d.rewrite("CREATE TENANT x OWNER o PASSWORD 'p' LIMITS (connections = 1, storage = '1MB')").unwrap().unwrap_err().contains("3 of 3 databases"));
        let shown = d.rewrite("SHOW SHARD ADMISSION").unwrap().unwrap()[0].clone();
        assert!(shown.contains("'open' AS admission") && shown.contains("100 AS capacity_connections") && shown.contains("3 AS tenants"), "{shown}");
        set_for_this_test(None);

        // The statement that changes it.
        assert_eq!(parse_admission("ALTER SHARD SET ADMISSION OPEN").unwrap(), State::default());
        assert_eq!(parse_admission("ALTER SHARD SET ADMISSION LOCKED (acme, \"Beta\")").unwrap(), State::parse(&["locked", "acme", "Beta"]).unwrap());
        assert_eq!(parse_admission("ALTER SHARD SET ADMISSION LOCKED").unwrap(), State::parse(&["locked"]).unwrap());
        assert_eq!(
            parse_admission("alter shard set admission open capacity (storage = '2TB', connections = 2000, databases = 200)").unwrap(),
            State::parse(&["open", "capacity", "storage=2TB", "connections=2000", "databases=200"]).unwrap()
        );
        for bad in ["ALTER SHARD SET ADMISSION SEALED", "ALTER SHARD SET ADMISSION OPEN (a)", "ALTER SHARD SET ADMISSION LOCKED a, b", "ALTER SHARD SET ADMISSION OPEN CAPACITY (cpu = 4)"] {
            assert!(parse_admission(bad).is_err(), "{bad}");
        }
        assert!(Directory::is_tenant_statement("ALTER SHARD SET ADMISSION OPEN") && Directory::is_tenant_statement("show shard admission"));
        assert!(!Directory::is_tenant_statement("SHOW SHARD LOAD"), "the engine's own SHARD statements are left alone");
    }

    #[test]
    fn adopt_tenant_records_without_making() {
        let (_t, d) = dir();
        let out = d.rewrite("ADOPT TENANT acme OWNER acme_admin LIMITS (connections = 5) FEATURES (kv = off, ha = on)").unwrap().unwrap();
        assert!(out[0].starts_with("SELECT") && out.len() == 1, "nothing made: {out:?}");
        assert_eq!(d.limits("acme").unwrap().max_connections, Some(5));
        assert_eq!(d.features("acme").apply(crate::gate::ALL & !crate::gate::HA), (crate::gate::ALL & !KV));
        assert!(d.rewrite("ADOPT TENANT acme OWNER o").unwrap().is_err(), "already a tenant");
        assert!(d.rewrite("ADOPT TENANT plain OWNER o").unwrap().is_ok(), "no limits, no features");
        assert!(d.rewrite("ADOPT TENANT x PASSWORD 'p'").unwrap().is_err());
        crate::admission::set_for_this_test(Some(crate::admission::State::parse(&["locked", "mine"]).unwrap()));
        assert!(d.rewrite("ADOPT TENANT theirs OWNER o").unwrap().unwrap_err().contains("locked"), "admission holds");
        crate::admission::set_for_this_test(None);
        assert!(Directory::is_tenant_statement("ADOPT TENANT a OWNER b"));
    }

    #[test]
    fn gate_alter_tenant_limits_with_the_keyword_in_the_name() {
        let (_t, d) = dir();
        d.rewrite("CREATE TENANT limits_inc OWNER o PASSWORD 'p'").unwrap().unwrap();
        d.rewrite("ALTER TENANT limits_inc SET LIMITS (connections = 7)").unwrap().unwrap();
        assert_eq!(d.limits("limits_inc").unwrap().max_connections, Some(7));
    }

    /// Catches a change of one limit that takes the others away.
    /// A server from before the newer switches does not start with a name it
    /// does not know in its tenants file: those stand beside it.
    #[test]
    fn newer_features_are_kept_out_of_the_tenants_file() {
        let t = tempfile::tempdir().unwrap();
        let path = t.path().join("tenants");
        let line = "acme acme_admin - - - kv=off\n";
        std::fs::write(&path, line).unwrap();
        let d = Directory::open(Some(path.clone())).unwrap();
        d.alter_features("ALTER TENANT acme SET FEATURES (columnar = off, javascript = on)", &["ALTER", "TENANT", "acme", "SET", "FEATURES"]).unwrap();
        assert_eq!(std::fs::read_to_string(&path).unwrap(), line, "as an older server wrote it");
        let want = crate::gate::DEFAULT & !KV & !crate::gate::COLUMNAR | crate::gate::JAVASCRIPT;
        let again = Directory::open(Some(path.clone())).unwrap();
        assert_eq!(again.features("acme").apply(crate::gate::DEFAULT), want);
        // One from a server newer than this is left out, and it starts.
        std::fs::write(newer_features_file(&path), "acme warp=on,columnar=off\ngone vector=off\n").unwrap();
        let newer = Directory::open(Some(path)).unwrap();
        assert_eq!(newer.features("acme").apply(ALL), ALL & !KV & !crate::gate::COLUMNAR);
    }

    #[test]
    fn alter_tenant_limits_merges_and_survives_a_reopen() {
        let (t, d) = dir();
        d.rewrite("CREATE TENANT acme OWNER o PASSWORD 'p' LIMITS (connections = 7, storage = '1GB')").unwrap().unwrap();
        d.rewrite("ALTER TENANT acme SET LIMITS (statement_timeout = '5s')").unwrap().unwrap();
        let of = |d: &Directory| {
            let l = d.limits("acme").unwrap();
            (l.max_connections, l.max_bytes.is_some(), l.statement_timeout_ms)
        };
        assert_eq!(of(&d), (Some(7), true, Some(5000)));
        d.rewrite("ALTER TENANT acme SET LIMITS (connections = 9, storage = DEFAULT)").unwrap().unwrap();
        assert_eq!(of(&d), (Some(9), false, Some(5000)));
        // One that is wrong changes none of them.
        assert!(d.rewrite("ALTER TENANT acme SET LIMITS (connections = 1, storage = 'x')").unwrap().is_err());
        assert!(d.rewrite("ALTER TENANT acme SET LIMITS (connections = 1, rows = default)").unwrap().is_err());
        assert!(d.rewrite("ALTER TENANT nobody SET LIMITS (connections = 1)").unwrap().is_err());
        d.rewrite("ALTER TENANT acme SET LIMITS ()").unwrap().unwrap();
        assert_eq!(of(&d), (Some(9), false, Some(5000)));
        assert_eq!(of(&Directory::open(Some(t.path().join("tenants"))).unwrap()), (Some(9), false, Some(5000)));
    }
}
