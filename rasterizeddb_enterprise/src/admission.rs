//! Whether a shard takes new databases, three ways:
//!
//! - `open`: any database;
//! - `open capacity storage=… connections=… databases=…`: a shared (pool)
//!   shard, taking databases only while what their limits reserve fits:
//!   a tenant must then have the limits capacity counts (storage,
//!   connections), and one whose limits would pass it is refused, so a
//!   shard is never sold past what it holds;
//! - `locked [db …]`: a dedicated shard, provisioned for one client: it
//!   takes that client's databases and nobody else's.
//!
//! Databases already on a shard keep working whatever the setting: it only
//! refuses what would make or bring a database here (or, under a capacity,
//! raise one's limits past it).
//!
//! What it refuses, for a database not on the list, the operator included:
//! `CREATE TENANT`, `RESTORE TENANT … AS` (it makes a tenant), `CREATE
//! DATABASE`, `CREATE BRANCH`, `STANDBY FOLLOW DATABASE` (a standby copy),
//! and `SHARD HOST ROLE` for a database not hosted yet.
//!
//! Set by the configuration (`admission open` / `admission locked [db …]`)
//! and changed at run time by the operator (`ALTER SHARD SET ADMISSION OPEN`
//! / `… LOCKED (a, b)`); a run-time change is kept in `admission_file`
//! (beside the tenants file unless named), which wins over the
//! configuration at the next start. `SHOW SHARD ADMISSION` says which.

use std::collections::BTreeSet;
use std::path::PathBuf;
use std::sync::{OnceLock, RwLock};

#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct State {
    pub locked: bool,
    /// The databases a locked shard still takes.
    pub databases: BTreeSet<String>,
    /// What an open (shared) shard holds; `None`: no ceiling.
    pub capacity: Option<Capacity>,
}

/// A shared shard's room: what its tenants' limits may reserve in all.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub struct Capacity {
    pub storage_bytes: Option<u64>,
    pub connections: Option<u64>,
    pub databases: Option<u64>,
}

/// What the tenants' limits reserve (`SHOW SHARD ADMISSION`, the checks).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub struct Reserved {
    pub storage_bytes: u64,
    pub connections: u64,
    pub databases: u64,
}

impl Capacity {
    /// Whether `reserved` plus one more database with these limits fits;
    /// `Err` says what does not. A limit capacity counts must be set: an
    /// unlimited tenant cannot be fitted into a ceiling.
    pub fn fits(&self, reserved: Reserved, storage: Option<u64>, connections: Option<u64>, new_database: bool) -> Result<(), String> {
        if let Some(cap) = self.databases
            && new_database
            && reserved.databases + 1 > cap
        {
            return Err(format!("it holds {} of {cap} databases", reserved.databases));
        }
        if let Some(cap) = self.storage_bytes {
            let Some(want) = storage else {
                return Err("a database on a shared shard needs a storage limit (it reserves its share)".to_string());
            };
            if reserved.storage_bytes.saturating_add(want) > cap {
                return Err(format!("its databases reserve {} of {} bytes of storage, and this needs {want}", reserved.storage_bytes, cap));
            }
        }
        if let Some(cap) = self.connections {
            let Some(want) = connections else {
                return Err("a database on a shared shard needs a connection limit (it reserves its share)".to_string());
            };
            if reserved.connections.saturating_add(want) > cap {
                return Err(format!("its databases reserve {} of {cap} connections, and this needs {want}", reserved.connections));
            }
        }
        Ok(())
    }
}

/// A number of bytes as an operator writes it: `500MB`, `20 GB`.
pub(crate) fn size(v: &str) -> Result<u64, String> {
    let up = v.to_ascii_uppercase();
    let (num, mul) = [("TB", 1u64 << 40), ("GB", 1 << 30), ("MB", 1 << 20), ("KB", 1 << 10), ("B", 1)]
        .iter()
        .find_map(|(suf, m)| up.strip_suffix(suf).map(|n| (n.trim().to_string(), *m)))
        .unwrap_or((up.clone(), 1));
    num.parse::<u64>().map(|n| n * mul).map_err(|_| format!("storage = {v:?}"))
}

impl State {
    pub fn admits(&self, database: &str) -> bool {
        !self.locked || self.databases.contains(database)
    }

    fn to_text(&self) -> String {
        if !self.locked {
            let Some(c) = &self.capacity else { return "open\n".to_string() };
            let mut s = String::from("open capacity");
            for (k, v) in [("storage", c.storage_bytes), ("connections", c.connections), ("databases", c.databases)] {
                if let Some(v) = v {
                    s.push_str(&format!(" {k}={v}"));
                }
            }
            s.push('\n');
            return s;
        }
        let mut s = String::from("locked");
        for d in &self.databases {
            s.push(' ');
            s.push_str(d);
        }
        s.push('\n');
        s
    }

    /// `open` or `locked [db …]`, from the configuration line or the file.
    pub fn parse(words: &[&str]) -> Result<State, String> {
        match words {
            ["open"] => Ok(State::default()),
            ["open", "capacity", items @ ..] if !items.is_empty() => {
                let mut c = Capacity::default();
                for item in items {
                    let (k, v) = item.split_once('=').ok_or_else(|| format!("{item:?}: write key=value"))?;
                    let n = |v: &str| v.parse::<u64>().ok().filter(|n| *n > 0).ok_or_else(|| format!("{k} = {v:?} is not a number above 0"));
                    match k {
                        "storage" => c.storage_bytes = Some(size(v).ok().filter(|n| *n > 0).ok_or_else(|| format!("storage = {v:?}"))?),
                        "connections" => c.connections = Some(n(v)?),
                        "databases" => c.databases = Some(n(v)?),
                        _ => return Err(format!("unknown capacity {k:?} (storage, connections, databases)")),
                    }
                }
                Ok(State { capacity: Some(c), ..State::default() })
            }
            ["locked", dbs @ ..] => {
                let mut databases = BTreeSet::new();
                for d in dbs {
                    if !plain(d) {
                        return Err(format!("{d:?} is not a database name"));
                    }
                    databases.insert(d.to_string());
                }
                Ok(State { locked: true, databases, capacity: None })
            }
            _ => Err("admission is `open`, `open capacity storage=… connections=… databases=…` or `locked [database …]`".to_string()),
        }
    }
}

fn plain(s: &str) -> bool {
    !s.is_empty() && s.len() <= 63 && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

pub struct Admission {
    state: RwLock<State>,
    file: Option<PathBuf>,
}

static ADMISSION: OnceLock<Admission> = OnceLock::new();

/// The shard's admission, once installed; open when it never was.
pub fn current() -> State {
    #[cfg(test)]
    if let Some(s) = TEST_STATE.with(|t| t.borrow().clone()) {
        return s;
    }
    ADMISSION.get().map(|a| a.get()).unwrap_or_default()
}

#[cfg(test)]
thread_local! {
    /// A test's own setting: tests run in parallel, and one locking the
    /// shard must not refuse another's tenants.
    pub static TEST_STATE: std::cell::RefCell<Option<State>> = const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
pub fn set_for_this_test(s: Option<State>) {
    TEST_STATE.with(|t| *t.borrow_mut() = s);
}

/// Installs it from the configuration and the kept file (which wins).
pub fn install(configured: State, file: Option<PathBuf>) -> Result<(), String> {
    let a = Admission::open(configured, file)?;
    let _ = ADMISSION.set(a);
    Ok(())
}

pub fn get() -> Option<&'static Admission> {
    ADMISSION.get()
}

impl Admission {
    pub fn open(configured: State, file: Option<PathBuf>) -> Result<Admission, String> {
        let state = match &file {
            Some(p) => match std::fs::read_to_string(p) {
                Ok(text) => {
                    let words: Vec<&str> = text.split_whitespace().collect();
                    State::parse(&words).map_err(|e| format!("{}: {e}", p.display()))?
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => configured,
                Err(e) => return Err(format!("{}: {e}", p.display())),
            },
            None => configured,
        };
        Ok(Admission { state: RwLock::new(state), file })
    }

    pub fn get(&self) -> State {
        self.state.read().unwrap_or_else(|e| e.into_inner()).clone()
    }

    /// The new state, on disk first: what is in force never admits what a
    /// restart would refuse.
    pub fn set(&self, next: State) -> Result<(), String> {
        let Some(path) = &self.file else {
            return Err("this shard keeps no admission file: set admission_file (or tenants_file) in its enterprise configuration".to_string());
        };
        crate::replace_file(path, next.to_text().as_bytes())?;
        *self.state.write().unwrap_or_else(|e| e.into_inner()) = next;
        Ok(())
    }
}

/// The refusal for a database the shard does not take.
pub fn refusal(database: &str) -> String {
    format!(
        "42501: this shard is locked (admission locked) and does not take {database}: it takes only the databases its lock names. \
         Place it on another shard, or ALTER SHARD SET ADMISSION to add it."
    )
}

/// The database a statement would make or bring onto this shard, when it is
/// one the lock decides: `CREATE DATABASE x`, `CREATE BRANCH x`, `STANDBY
/// FOLLOW DATABASE x` (tenant statements are checked where they are
/// rewritten). Names are folded as the engine folds them: unquoted to lower
/// case, quoted as written.
pub fn database_made_by(stmt: &str) -> Option<String> {
    let t = stmt.trim_start();
    let words: Vec<&str> = t.split_whitespace().take(6).collect();
    let up: Vec<String> = words.iter().map(|w| w.to_ascii_uppercase()).collect();
    let name_at = |i: usize| -> Option<String> {
        let w = words.get(i)?.trim_end_matches(';');
        let n = if w.starts_with('"') && w.ends_with('"') && w.len() > 1 { w[1..w.len() - 1].to_string() } else { w.to_ascii_lowercase() };
        (!n.is_empty()).then_some(n)
    };
    let up_at = |i: usize| up.get(i).map(String::as_str);
    match (up_at(0), up_at(1), up_at(2)) {
        (Some("CREATE"), Some("DATABASE"), Some("IF")) if up_at(3) == Some("NOT") && up_at(4) == Some("EXISTS") => name_at(5),
        (Some("CREATE"), Some("DATABASE"), _) => name_at(2),
        (Some("CREATE"), Some("BRANCH"), _) => name_at(2),
        (Some("STANDBY"), Some("FOLLOW"), Some("DATABASE")) => name_at(3),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn admission_parses_and_decides() {
        let open = State::parse(&["open"]).unwrap();
        assert!(open.admits("anyone"));
        let locked = State::parse(&["locked", "acme", "acme_r"]).unwrap();
        assert!(locked.admits("acme") && locked.admits("acme_r") && !locked.admits("globex"));
        assert!(!State::parse(&["locked"]).unwrap().admits("acme"), "locked to nothing takes nothing new");
        assert!(State::parse(&["sealed"]).is_err());
        assert!(State::parse(&["locked", "bad name;"]).is_err());
    }

    #[test]
    fn admission_capacity_fits_only_what_it_holds() {
        let s = State::parse(&["open", "capacity", "storage=10GB", "connections=100", "databases=3"]).unwrap();
        let c = s.capacity.unwrap();
        assert_eq!(c.storage_bytes, Some(10 << 30));
        let r = Reserved { storage_bytes: 8 << 30, connections: 90, databases: 2 };
        assert!(c.fits(r, Some(2 << 30), Some(10), true).is_ok(), "exactly full fits");
        assert!(c.fits(r, Some((2 << 30) + 1), Some(10), true).unwrap_err().contains("storage"));
        assert!(c.fits(r, Some(1 << 30), Some(11), true).unwrap_err().contains("connections"));
        assert!(c.fits(r, None, Some(1), true).unwrap_err().contains("needs a storage limit"), "unlimited cannot be fitted");
        let full = Reserved { databases: 3, ..r };
        assert!(c.fits(full, Some(1), Some(1), true).unwrap_err().contains("3 of 3 databases"));
        assert!(c.fits(full, Some(1), Some(1), false).is_ok(), "a change of limits is not a new database");
        assert!(s.admits("anyone"), "a capacity does not lock");
        assert_eq!(State::parse(&s.to_text().split_whitespace().collect::<Vec<_>>()).unwrap(), s, "kept and read back");
        assert!(State::parse(&["open", "capacity", "cpu=4"]).is_err());
        assert!(State::parse(&["open", "capacity", "storage=0"]).is_err());
    }

    #[test]
    fn admission_is_kept_and_wins_over_the_configuration() {
        let dir = tempfile::tempdir().unwrap();
        let f = dir.path().join("admission");
        let a = Admission::open(State::default(), Some(f.clone())).unwrap();
        assert!(!a.get().locked, "no file yet: the configuration");
        a.set(State::parse(&["locked", "acme"]).unwrap()).unwrap();
        let again = Admission::open(State::default(), Some(f.clone())).unwrap();
        assert_eq!(again.get(), State::parse(&["locked", "acme"]).unwrap(), "the kept change wins at the next start");
        assert!(Admission::open(State::default(), None).unwrap().set(State::default()).is_err(), "no file: refused, not lost at a restart");
        std::fs::write(&f, "locked bad;name\n").unwrap();
        assert!(Admission::open(State::default(), Some(f)).is_err(), "a damaged file is refused, not read as open");
    }

    #[test]
    fn admission_reads_what_a_statement_brings_here() {
        assert_eq!(database_made_by("CREATE DATABASE Globex").as_deref(), Some("globex"));
        assert_eq!(database_made_by("create database if not exists \"Mixed\";").as_deref(), Some("Mixed"));
        assert_eq!(database_made_by("CREATE BRANCH acme_dev FROM acme").as_deref(), Some("acme_dev"));
        assert_eq!(database_made_by("STANDBY FOLLOW DATABASE acme FROM S3 PREFIX 'shard1/'").as_deref(), Some("acme"));
        assert_eq!(database_made_by("CREATE TABLE database (id INT)"), None);
        assert_eq!(database_made_by("SELECT 1"), None);
    }
}
