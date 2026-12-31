//! Several databases in one process, addressed by name.
//!
//! A PostgreSQL client names the database it wants in its startup packet — the
//! `/postgres` in `postgres://user@host:5432/postgres`. This is what that name
//! resolves against.
//!
//! # Layout
//!
//! Each database is a whole [`Database`]: its own tables, write-ahead log,
//! transaction manager and row files. Nothing is shared, so a transaction
//! cannot span two of them — which is also PostgreSQL's rule.
//!
//! On disk the **root directory is the default database**, and every other
//! database is a subdirectory of it:
//!
//! ```text
//! /var/lib/rdb/            <- the default database (`postgres`)
//!   db_data_rows.db
//!   db_data_schema.db
//!   analytics/             <- database "analytics"
//!     db_data_rows.db
//!   staging/               <- database "staging"
//! ```
//!
//! The asymmetry is deliberate: a directory written by a single-database build
//! *is* a valid catalogue root holding exactly the default database, so an
//! existing installation keeps working with no migration and no move of the
//! files it already has.
//!
//! Which databases exist is read from the directory itself rather than from a
//! metadata file — a subdirectory is a database if it contains the schema file
//! every database has. A catalogue file could disagree with the directories it
//! lists; this cannot.
//!
//! # Roles are per database
//!
//! Each database carries its own `rdb_roles`, so an account exists in one
//! database and not in another. A database therefore has to be resolved
//! *before* its connection can be authenticated, which is why a name that does
//! not exist is reported as such to a client that has not authenticated yet.
//! Under a tenancy policy it is answered as a wrong password instead
//! ([`DatabaseCatalog::stand_in_verifier`]).
//! Database names are not secret; the alternative is refusing a typo with
//! "password authentication failed".

use std::sync::Arc as StdArc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use cacheguard::CacheGuard;

use dashmap::DashMap;
use log::{info, warn};
use rclite::Arc;

#[cfg(test)]
use crate::core::database::DEFAULT_DATABASE_NAME;
use crate::core::database::{Database, opening};

/// Database branches (`CREATE BRANCH`, `MERGE BRANCH`, …): `docs/branching.md`.
#[cfg(feature = "db_branching")]
#[path = "branch.rs"]
pub mod branch;

/// Customer-controlled databases: their keys at open, create and drop, the
/// mode switch, revocation (docs/customer-keys.md).
#[cfg(feature = "tde")]
#[path = "customer_keys.rs"]
pub mod customer_keys;

/// The file every database has, used to tell a database directory apart from
/// whatever else an operator has left in the root.
const DATABASE_MARKER_FILE: &str = "db_data_schema.db";

/// Longest name accepted, matching PostgreSQL's `NAMEDATALEN - 1`.
const MAX_NAME_LEN: usize = 63;

/// One database, plus how many sessions are currently attached to it.
struct Entry {
    database: Arc<Database>,
    /// Set while a database is being built by an import.
    ///
    /// An import restores the source's keys only once every row is in, so
    /// between the first row and the last the database holds data that nothing
    /// yet constrains. A client writing into that window is not merely early:
    /// its rows are unconstrained, and the keys then cannot be put back. That
    /// is not hypothetical — an application recorded two page hits into a
    /// half-imported table and the source's `UNIQUE (endpoint)` could no longer
    /// be restored, failing the whole import.
    ///
    /// The window used to be closed by accident: a created database had no role
    /// catalogue, so every login failed until the import seeded one at the end.
    /// Seeding at creation fixed a real problem — an import target that could
    /// not be looked at while it loaded — and removed that accident with it, so
    /// the exclusion is now explicit and says why.
    loading: StdArc<CacheGuard<AtomicBool>>,
    /// Live sessions. `DROP DATABASE` consults it, for the same reason
    /// PostgreSQL does: the files cannot go while someone is still reading
    /// them.
    ///
    /// Both of these are `CacheGuard`ed inside their `Arc` rather than outside
    /// it, which is the point: an `Arc<AtomicUsize>` lays the counter out
    /// immediately after the strong and weak reference counts, on the same
    /// line. Every [`SessionGuard`] clone therefore wrote to the line holding
    /// the value the guard exists to maintain. The padding puts the payload on
    /// a line the refcounts cannot reach.
    sessions: StdArc<CacheGuard<AtomicUsize>>,
}

/// The file in a catalogue's root that the process serving it holds an
/// exclusive lock on, for as long as the catalogue is open.
pub const LOCK_FILE: &str = "rasterizeddb.lock";

/// The exclusive lock on a root's [`LOCK_FILE`]: the operating system's
/// (`flock` on unix, `LockFileEx` on Windows), so it ends with the process
/// however it ends, and never outlives it as a stale file would.
///
/// Two engines on one directory each replay and truncate the other's
/// write-ahead log and write the same row files: silent corruption. A second
/// process, or a second catalogue in this one (the lock is per open file, not
/// per process), is refused at open instead, before it reads anything.
#[derive(Debug)]
struct LocationLock {
    _file: std::fs::File,
}

impl LocationLock {
    fn take(root: &str) -> Result<Self, String> {
        use std::io::{Read, Seek, Write};
        std::fs::create_dir_all(root).map_err(|e| format!("creating {root}: {e}"))?;
        let path = std::path::Path::new(root).join(LOCK_FILE);
        let mut file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&path)
            .map_err(|e| format!("opening {}: {e}", path.display()))?;
        match file.try_lock() {
            Ok(()) => {}
            Err(std::fs::TryLockError::WouldBlock) => {
                // Who holds it, when the file can be read (not on Windows,
                // where the lock covers reads too).
                let mut holder = String::new();
                let _ = file.read_to_string(&mut holder);
                let holder = holder.trim();
                return Err(format!(
                    "{root} is already open in another RasterizedDB ({}): two engines on one data \
                     directory would corrupt it, so this one does not open it. Stop the other, \
                     or use another directory",
                    if holder.is_empty() {
                        "another process, or an earlier engine in this one".to_string()
                    } else {
                        format!("process {holder}, or an earlier engine in that process")
                    }
                ));
            }
            Err(std::fs::TryLockError::Error(e)) => {
                return Err(format!("locking {}: {e}", path.display()));
            }
        }
        // Best effort, for the refusal above to name the holder.
        let _ = file.set_len(0);
        let _ = file.rewind();
        let _ = write!(file, "{}", std::process::id());
        Ok(LocationLock { _file: file })
    }
}

/// The databases this process serves.
pub struct DatabaseCatalog {
    /// Behind a `std` `Arc` so the automatic compaction can hold it weakly
    /// (`core::auto_compact`) and end with the catalogue.
    databases: StdArc<DashMap<String, Entry, ahash::RandomState>>,
    /// Root directory, or `None` for an in-memory catalogue.
    root: Option<String>,
    /// The database a connection that names none is given, and the one that
    /// lives at the root rather than in a subdirectory.
    default_name: String,
    /// A catalogue of one database that is served through another catalogue
    /// ([`DatabaseCatalog::single_unmanaged`]): `CREATE DATABASE` is refused
    /// rather than answered with an in-memory database that only this
    /// catalogue would ever hold.
    fixed: bool,
    /// Each branch's merge base, once opened: `(generation, database)`.
    #[cfg(feature = "db_branching")]
    bases: DashMap<String, (u64, Arc<Database>), ahash::RandomState>,
    /// What the salts of roles that do not exist are made with
    /// ([`DatabaseCatalog::stand_in_verifier`]), once one was asked for.
    salt_secret: std::sync::OnceLock<[u8; 32]>,
    /// Dropped as a killed process leaves it ([`DatabaseCatalog::leave_as_killed`]).
    killed: AtomicBool,
    /// The runtime it was opened in, for a drop outside any.
    runtime: Option<tokio::runtime::Handle>,
    /// Held for the catalogue's life; `None` in memory and for a catalogue
    /// over databases another one opened.
    _lock: Option<LocationLock>,
}

/// The longest a dropped catalogue writes its counters for.
const AT_DROP: std::time::Duration = std::time::Duration::from_secs(5);

/// A program that embeds the engine may just drop it: its `SERIAL` and
/// identity counters are then written exactly, so the next open leaves no gap.
/// After a clean stop (`shutdown::seal_all`) there is nothing to write.
///
/// Here and not where a `Database` is dropped: the directory's lock is still
/// held. A database outlives it while a task or a caller has it, and one that
/// wrote then could lower the record of whoever opened the directory since,
/// which would give numbers twice.
impl Drop for DatabaseCatalog {
    fn drop(&mut self) {
        if self._lock.is_none() || *self.killed.get_mut() || std::thread::panicking() {
            return;
        }
        // (Its directory may have been removed before it.)
        if !self.root_path().is_some_and(|root| root.join(LOCK_FILE).exists()) {
            return;
        }
        // A write may start a checkpoint, which needs a runtime. A program
        // that calls the engine through `block_on` drops it outside of any:
        // then the one it was opened in, which may have ended (it takes no
        // checkpoint then, and the log is replayed at the next open).
        let _entered = match tokio::runtime::Handle::try_current() {
            Ok(_) => None,
            Err(e) => match self.runtime.as_ref().filter(|_| e.is_missing_context()) {
                Some(runtime) => Some(runtime.enter()),
                None => {
                    warn!("the SERIAL counters were not recorded exactly, for there is no runtime: the tables' next ids may leave a gap");
                    return;
                }
            },
        };
        let until = std::time::Instant::now() + AT_DROP;
        if !self.all().iter().all(|database| database.record_at_drop(until)) {
            warn!("not every SERIAL counter was recorded exactly: some tables' next ids leave a gap");
        }
    }
}

/// Keeps a database attached for as long as a session is using it.
///
/// Holding the [`Arc<Database>`] alone would not do: `DROP DATABASE` asks how
/// many sessions are attached, and an `Arc` count includes the catalogue's own
/// handle and any transient clone.
pub struct SessionGuard {
    database: Arc<Database>,
    sessions: StdArc<CacheGuard<AtomicUsize>>,
}

impl SessionGuard {
    pub fn database(&self) -> &Arc<Database> {
        &self.database
    }
}

/// Holds a database closed to clients while an import builds it.
///
/// Cleared on drop, so however the import ends — finished, failed, or the task
/// dropped — the database becomes reachable rather than staying shut.
pub struct LoadingGuard {
    loading: StdArc<CacheGuard<AtomicBool>>,
}

impl Drop for LoadingGuard {
    fn drop(&mut self) {
        self.loading.store(false, Ordering::Release);
    }
}

impl Drop for SessionGuard {
    fn drop(&mut self) {
        self.sessions.fetch_sub(1, Ordering::AcqRel);
    }
}

impl DatabaseCatalog {
    /// Opens the catalogue rooted at `root`, or an in-memory one when `root` is
    /// `None`.
    ///
    /// The default database is opened either way; on disk, every subdirectory
    /// that looks like a database is opened with it.
    pub async fn open(root: Option<&str>, default_name: &str) -> Result<Arc<Self>, String> {
        validate_name(default_name)?;
        crate::core::policy_hooks::set_operator_database(default_name);

        let databases = DashMap::with_hasher(ahash::RandomState::new());

        let in_memory = root.is_none();
        let location = root.unwrap_or("");

        // Before anything in the directory is read: a second engine must not
        // even replay the first one's log.
        let lock = root.map(LocationLock::take).transpose()?;

        // Customer-controlled databases' keys, before anything looks in the
        // root: their directories (names included) read only with them. One
        // whose key cannot be had stays closed; the rest open.
        #[cfg(feature = "tde")]
        if let Some(root) = root {
            customer_keys::prepare(root).await?;
        }

        // The descriptors are counted now and then meanwhile, not every second.
        let opening_files = crate::core::partition::budget::opening();

        // Refusals come back as errors, so the server can say which database
        // would not open and exit, rather than unwinding out of here.
        let default = Database::try_new_named(location, in_memory, default_name).await?;
        databases.insert(default_name.to_string(), Entry::new(Arc::new(default)));

        if let Some(root) = root {
            #[cfg_attr(not(feature = "tde"), allow(unused_mut))]
            let mut names = discover_databases(root, default_name).await;
            // A customer-controlled database whose key is not held stays
            // closed, even where its directory still answers (a key whose
            // removal waits for files another catalogue of this process
            // still holds).
            #[cfg(feature = "tde")]
            names.retain(|name| {
                let root = std::path::Path::new(root);
                !crate::core::tde::is_customer_controlled(root, name) || crate::core::tde::unlocked(root, name).is_some()
            });
            // Several at once (`--open-parallel`), those that share a storage
            // location in turn. The first refused, by name, is what is said.
            let at_once = opening::open_parallel();
            let dir = std::path::PathBuf::from(root);
            let opened = opening::in_groups(opening::groups(&dir, names), at_once, move |name| {
                let path = dir.join(&name);
                // On the heap: an open is a large future, and there are many.
                Box::pin(async move { Database::try_new_named(&path.to_string_lossy(), false, &name).await })
            })
            .await
            .map_err(|(_, e)| e)?;
            for (name, database) in opened {
                databases.insert(name, Entry::new(Arc::new(database)));
            }
        }

        drop(opening_files);

        // Databases from before identities get theirs, for the backups made
        // from here on. One that cannot be written is said and the server
        // starts: a restore that needs it is refused.
        if let Some(root) = root
            && crate::core::policy_hooks::installed()
        {
            let root = std::path::Path::new(root);
            for name in databases.iter().map(|e| e.key().clone()).collect::<Vec<String>>() {
                let dir = if name == default_name { root.to_path_buf() } else { root.join(&name) };
                if let Err(e) = super::identity::ensure(&dir) {
                    warn!("database \"{name}\" has no identity, so nothing can be restored for it: {e}");
                }
            }
        }

        let databases = StdArc::new(databases);
        crate::core::auto_compact::spawn(StdArc::downgrade(&databases), |map| {
            map.iter().map(|e| e.database.clone()).collect()
        });
        crate::core::semantic::pending::spawn(StdArc::downgrade(&databases), |map| {
            map.iter().map(|e| e.database.clone()).collect()
        });
        crate::pgwire::declared_partition_statements::analytics::spawn(StdArc::downgrade(&databases), |map| {
            map.iter().map(|e| e.database.clone()).collect()
        });
        crate::core::scrub::spawn(StdArc::downgrade(&databases), |map| {
            map.iter().map(|e| e.database.clone()).collect()
        });
        let catalogue = Arc::new(Self {
            databases,
            root: root.map(str::to_string),
            default_name: default_name.to_string(),
            fixed: false,
            #[cfg(feature = "db_branching")]
            bases: DashMap::with_hasher(ahash::RandomState::new()),
            salt_secret: Default::default(),
            killed: AtomicBool::new(false),
            runtime: tokio::runtime::Handle::try_current().ok(),
            _lock: lock,
        });
        if let Some(root) = root {
            sweep_dropped(std::path::Path::new(root));
        }
        remember_open(&catalogue);
        #[cfg(feature = "tde")]
        catalogue.watch_keys();
        #[cfg(feature = "db_branching")]
        catalogue.sweep_branch_leftovers();
        // Last: what the databases that are there use is known.
        #[cfg(feature = "storage_pools")]
        if let Some(root) = root {
            crate::core::storage::dropped::finish_all(std::path::Path::new(root));
        }

        info!(
            "Database catalogue open with {}: {}",
            match catalogue.databases.len() {
                1 => "1 database".to_string(),
                n => format!("{} databases", n),
            },
            catalogue.names().join(", ")
        );

        Ok(catalogue)
    }

    /// A catalogue serving one already-open database, which every connection
    /// reaches under its own name.
    ///
    /// For embedding a `Database` behind the wire protocol — tests, benchmarks,
    /// and the single-database entry points — without going through a
    /// directory.
    pub fn single(database: Arc<Database>) -> Arc<Self> {
        let name = database.name.clone();
        let databases = DashMap::with_hasher(ahash::RandomState::new());
        databases.insert(name.clone(), Entry::new(database));
        let databases = StdArc::new(databases);
        crate::core::auto_compact::spawn(StdArc::downgrade(&databases), |map| {
            map.iter().map(|e| e.database.clone()).collect()
        });
        crate::core::semantic::pending::spawn(StdArc::downgrade(&databases), |map| {
            map.iter().map(|e| e.database.clone()).collect()
        });
        crate::pgwire::declared_partition_statements::analytics::spawn(StdArc::downgrade(&databases), |map| {
            map.iter().map(|e| e.database.clone()).collect()
        });
        crate::core::scrub::spawn(StdArc::downgrade(&databases), |map| {
            map.iter().map(|e| e.database.clone()).collect()
        });
        Arc::new(Self {
            databases,
            root: None,
            default_name: name,
            fixed: false,
            #[cfg(feature = "db_branching")]
            bases: DashMap::with_hasher(ahash::RandomState::new()),
            salt_secret: Default::default(),
            killed: AtomicBool::new(false),
            runtime: None,
            _lock: None,
        })
    }

    /// [`DatabaseCatalog::single`] without the automatic compaction task: a
    /// view of one database that is already served (and compacted) through
    /// the catalogue that opened it. What a native-protocol transaction's
    /// session (`pgwire::native_session`) runs its statements against, so a
    /// block opened over native does not start a second compaction loop over
    /// the same tables.
    pub(crate) fn single_unmanaged(database: Arc<Database>) -> Arc<Self> {
        let name = database.name.clone();
        let databases = DashMap::with_hasher(ahash::RandomState::new());
        databases.insert(name.clone(), Entry::new(database));
        Arc::new(Self {
            databases: StdArc::new(databases),
            root: None,
            default_name: name,
            fixed: true,
            #[cfg(feature = "db_branching")]
            bases: DashMap::with_hasher(ahash::RandomState::new()),
            salt_secret: Default::default(),
            killed: AtomicBool::new(false),
            runtime: None,
            _lock: None,
        })
    }

    /// What `SHOW DATABASES` reports, ordered by name.
    pub fn listing(&self) -> Vec<DatabaseListing> {
        let mut out: Vec<DatabaseListing> = self
            .databases
            .iter()
            .map(|entry| DatabaseListing {
                name: entry.key().clone(),
                location: entry
                    .database
                    .location
                    .clone()
                    .unwrap_or_else(|| "(in memory)".to_string()),
                tables: entry.database.table_count() as u64,
                sessions: entry.sessions.load(Ordering::Acquire) as u64,
                is_default: entry.key() == &self.default_name,
            })
            .collect();
        out.sort_by(|a, b| a.name.cmp(&b.name));
        out
    }

    /// For the tests of a crash: this catalogue's drop writes nothing, as a
    /// killed process does not.
    #[doc(hidden)]
    pub fn leave_as_killed(&self) {
        self.killed.store(true, Ordering::Release);
    }

    /// The name a connection that names no database is given.
    /// The catalogue's root on disk (the default database's directory);
    /// `None` in memory.
    pub fn root_path(&self) -> Option<std::path::PathBuf> {
        self.root.as_deref().map(std::path::PathBuf::from)
    }

    pub fn default_name(&self) -> &str {
        &self.default_name
    }

    /// Every database, in no particular order.
    pub fn all(&self) -> Vec<Arc<Database>> {
        self.databases.iter().map(|e| e.database.clone()).collect()
    }

    /// Every name, sorted, so output is stable between calls.
    pub fn names(&self) -> Vec<String> {
        let mut names: Vec<String> = self.databases.iter().map(|e| e.key().clone()).collect();
        names.sort();
        names
    }

    /// The named database, without attaching a session to it.
    pub fn get(&self, name: &str) -> Option<Arc<Database>> {
        self.databases.get(name).map(|e| e.database.clone())
    }

    /// Attaches a session to the named database.
    ///
    /// The database cannot be dropped while the returned guard is alive.
    pub fn connect(&self, name: &str) -> Option<SessionGuard> {
        let entry = self.databases.get(name)?;
        entry.sessions.fetch_add(1, Ordering::AcqRel);
        Some(SessionGuard {
            database: entry.database.clone(),
            sessions: entry.sessions.clone(),
        })
    }

    /// Whether `name` is mid-import and so must not be connected to.
    pub fn is_loading(&self, name: &str) -> bool {
        self.databases
            .get(name)
            .map(|e| e.loading.load(Ordering::Acquire))
            .unwrap_or(false)
    }

    /// Marks a database as being built, and returns the guard that clears it.
    ///
    /// Cleared on drop however the import ends, so a failure cannot leave a
    /// database permanently unreachable.
    pub fn begin_loading(&self, name: &str) -> Option<LoadingGuard> {
        let entry = self.databases.get(name)?;
        entry.loading.store(true, Ordering::Release);
        Some(LoadingGuard {
            loading: entry.loading.clone(),
        })
    }

    /// Creates a database and opens it.
    ///
    /// The caller is responsible for seeding its role catalogue: roles are per
    /// database, so a new one is unreachable until it has an account, and what
    /// that account should be is the server's configuration rather than the
    /// catalogue's business.
    pub async fn create(&self, name: &str) -> Result<Arc<Database>, String> {
        self.create_with_roles(name, None).await
    }

    /// [`Self::create`], the new database starting with only the roles
    /// `roles` names, copied from the database `roles` gives (the creating
    /// session's): `CREATE DATABASE` under `roles.create_database_roles =
    /// owner` (RD1), the creating role and the `OWNER`. `None` copies every
    /// role of the default database, as before.
    pub async fn create_with_roles(
        &self,
        name: &str,
        roles: Option<(Arc<Database>, Vec<String>)>,
    ) -> Result<Arc<Database>, String> {
        self.create_with_options(name, roles, None).await
    }

    /// [`Self::create_with_roles`], customer-controlled under the key
    /// provider `encryption` when it is given (docs/customer-keys.md): its
    /// directory is made encrypted under a fresh data key before anything is
    /// written in it.
    pub async fn create_with_options(
        &self,
        name: &str,
        roles: Option<(Arc<Database>, Vec<String>)>,
        encryption: Option<&str>,
    ) -> Result<Arc<Database>, String> {
        #[cfg(not(feature = "tde"))]
        if encryption.is_some() {
            return Err("customer-held keys are not built into this server (feature tde)".to_string());
        }
        #[cfg(feature = "tde")]
        self.check_create_encryption(name, encryption)?;
        // While the default database replicates, the CREATE is owed to the
        // peers from before the database exists until its record is durable:
        // a marker in its directory says so, written first. A crash anywhere
        // in between leaves the marker, and the next start records the CREATE
        // (`reconcile_replication`); a crash before it leaves a directory
        // that is not a database, which nothing serves or announces.
        let announced = self.replicating() && self.root.is_some() && !self.fixed;
        if announced {
            validate_name(name)?;
            // Never into a database that is there: its marker would announce
            // it at the next start.
            if self.databases.contains_key(name) {
                return Err(format!("database \"{}\" already exists", name));
            }
            let dir = self.dir_of(name).expect("a root");
            tokio::fs::create_dir_all(&dir)
                .await
                .map_err(|e| format!("could not create database \"{}\": {}", name, e))?;
            write_marker(&dir.join(PENDING_CREATE)).map_err(|e| format!("could not create database \"{}\": {}", name, e))?;
        }
        #[cfg(feature = "tde")]
        if let Some(provider) = encryption {
            self.make_encrypted_dir(name, provider).await?;
        }
        let database = match self.create_unrecorded_with(name, roles).await {
            Ok(database) => database,
            Err(e) => {
                if announced {
                    let _ = std::fs::remove_file(self.dir_of(name).expect("a root").join(PENDING_CREATE));
                }
                #[cfg(feature = "tde")]
                if encryption.is_some() {
                    self.unmake_encrypted_dir(name);
                }
                return Err(e);
            }
        };
        #[cfg(test)]
        if test_hooks::crashes_before_record(name) {
            return Ok(database);
        }
        self.replicate(crate::replication::manager::CatalogOp::Create(name.to_string()), Some(&database))
            .await;
        if announced {
            let _ = std::fs::remove_file(self.dir_of(name).expect("a root").join(PENDING_CREATE));
        }
        Ok(database)
    }

    /// Makes the closed database directory `staged` the database `name`:
    /// renamed to where the catalogue keeps it, opened, and served.
    ///
    /// How a directory built elsewhere becomes a database — a branch's copy
    /// (`CREATE BRANCH`), a standby's at its promotion
    /// (`backup::standby`). Renamed rather than copied, so `staged` must be
    /// on the root's filesystem; and the open discovers it at the next start
    /// the way it discovers any database, by its directory, so nothing else
    /// records it. When it will not open it is renamed back to `staged`
    /// (left where it is if even that fails) and the reason returned: the
    /// caller decides whether the copy is kept or removed.
    pub(crate) async fn adopt_directory(
        &self,
        name: &str,
        staged: &std::path::Path,
    ) -> Result<Arc<Database>, String> {
        validate_name(name)?;
        if name == self.default_name {
            return Err(format!("\"{name}\" is the default database, which is the catalogue root"));
        }
        if self.databases.contains_key(name) {
            return Err(format!("database \"{}\" already exists", name));
        }
        let Some(final_dir) = self.dir_of(name) else {
            return Err("the catalogue is in memory".to_string());
        };
        if final_dir.exists() {
            return Err(format!(
                "{} already exists and is not a database this catalogue serves; move it aside first",
                final_dir.display()
            ));
        }
        if !staged.join(DATABASE_MARKER_FILE).is_file() {
            return Err(format!("{} does not hold a database", staged.display()));
        }
        #[cfg(feature = "sharding_raft")]
        if let Some(root) = &self.root {
            crate::core::shard::raft_apply::note_made(std::path::Path::new(root), name)
                .map_err(|e| format!("could not create database \"{name}\": {e}"))?;
        }
        // No record of this name's log wrote these files: its open starts a
        // `Replaced` generation, so no replay of the name's earlier log is
        // ever taken for theirs.
        super::generation::forget(staged);
        // Under the relocation gate, as a table's rename is. A snapshot of
        // the root lists its files before its copy and again after it, and
        // holds the gate across both: a directory renamed in between was in
        // neither its copy nor its first list, so the snapshot named every one
        // of its files with no bytes, gave it a window opening at 0 and the
        // generation this open is about to start. A restore or a standby
        // seeded from it rebuilt the database from empty files and the log
        // since the move — which describes none of what the move brought.
        // Only the rename: once the files are in place before a copy lists
        // them, the open is like any other database's, its new log covered by
        // the snapshot's window from 0. Held across the open, anything in it
        // taking the gate again would queue behind a waiting snapshot and
        // never be granted.
        {
            #[cfg(feature = "s3_backup")]
            let _gate = crate::core::backup::relocation_permit().await;
            #[cfg(any(test, feature = "index_store_failpoints"))]
            crate::core::sync_audit::dir_op(crate::core::sync_audit::DirOp::Rename { from: staged, to: &final_dir });
            std::fs::rename(staged, &final_dir)
                .map_err(|e| format!("could not move {} into place: {e}", staged.display()))?;
            crate::core::wal::sync_parent_dir(&final_dir)
                .map_err(|e| format!("could not make {} durable: {e}", final_dir.display()))?;
        }

        match Database::try_new_named(&final_dir.to_string_lossy(), false, name).await {
            Ok(database) => {
                let database = Arc::new(database);
                // What an earlier database of the name ran is not this one's.
                forget_statements(name);
                self.databases.insert(name.to_string(), Entry::new(database.clone()));
                Ok(database)
            }
            Err(e) => {
                // What the failed open registered under the directory, as a
                // drop forgets it: a later open of the same path must not
                // find this one's log or flush failures.
                let key = final_dir.to_string_lossy();
                let _ = crate::core::wal::remove_for(&key);
                crate::core::storage_providers::file_sync::forget_directory_failure(&key);
                // Out again under the gate too: a snapshot that listed it
                // would find its files gone and fail.
                #[cfg(feature = "s3_backup")]
                let _gate = crate::core::backup::relocation_permit().await;
                if let Err(back) = std::fs::rename(&final_dir, staged) {
                    warn!(
                        "{} would not open and could not be moved back to {}: {}",
                        final_dir.display(),
                        staged.display(),
                        back
                    );
                }
                Err(e)
            }
        }
    }

    /// What a login as `user` to `name` is checked against when there is no
    /// such database, no such role in it, or none that may log in: a SCRAM
    /// verifier no password matches, whose salt says nothing about which it
    /// was.
    ///
    /// A role of the default database shows the salt it has there. CREATE
    /// DATABASE copies the operator's role as it is stored, so that one salt
    /// told an existing database from a missing one, where the copy cannot be
    /// given another without the password. Any other name has a salt of its
    /// own in each database, the same at every attempt and after a restart,
    /// as a real one is.
    pub(crate) async fn stand_in_verifier(&self, name: &str, user: &str) -> crate::auth::Verifier {
        use crate::auth::Verifier;
        let known = match self.get(&self.default_name) {
            Some(default) => crate::auth::lookup_role(&default, user).await.and_then(|r| r.verifier),
            None => None,
        };
        let (iterations, salt) = match known {
            Some(Verifier::Scram { iterations, salt, .. }) => (iterations, salt),
            _ => {
                let secret = self.salt_secret.get_or_init(|| self.new_salt_secret());
                // A NUL cannot be in either name, so no two pairs read the same.
                let salt = crate::core::fips::hmac_sha256(secret, format!("{name}\0{user}").as_bytes());
                (crate::auth::SCRAM_DEFAULT_ITERATIONS, salt[..crate::auth::SCRAM_SALT_LEN].to_vec())
            }
        };
        Verifier::Scram { iterations, salt, stored_key: vec![0; 32], server_key: vec![0; 32] }
    }

    /// The secret of the stand-in salts: from the default database's
    /// identity, which is random and stays. A salt that changed with a
    /// restart would mark the roles that are not there. Not from a stored
    /// password, which a salt made of it would let anyone guess at.
    fn new_salt_secret(&self) -> [u8; 32] {
        let mut seed = [0u8; 16];
        match self.root.as_deref().map(|root| super::identity::ensure(std::path::Path::new(root))) {
            Some(Ok(identity)) => seed = identity,
            made => {
                if let Some(Err(e)) = made {
                    warn!("the salts shown for roles that do not exist change with a restart: {e}");
                }
                crate::auth::fill_random(&mut seed);
            }
        }
        crate::core::fips::hmac_sha256(&seed, b"rasterizeddb stand-in salt")
    }

    /// How many sessions are attached to the database `name`.
    #[cfg(test)]
    pub(crate) fn sessions_of(&self, name: &str) -> usize {
        self.databases.get(name).map_or(0, |e| e.sessions.load(Ordering::Acquire))
    }

    /// Whether catalogue changes replicate: the default database replicates,
    /// and its replication was started with this catalogue
    /// (`Database::start_replication_with`). A node replicating its one
    /// database alone (started without the catalogue: embedded, tests)
    /// announces nothing, as its peers could not make the change: a
    /// database made there is its own, and pgwire says so.
    pub(crate) fn replicating(&self) -> bool {
        self.get(&self.default_name)
            .is_some_and(|d| d.replication.is_active() && d.replication.catalog().is_some())
    }

    /// Where `name` lives: the root for the default database, a directory
    /// under it for any other. `None` in memory.
    fn dir_of(&self, name: &str) -> Option<std::path::PathBuf> {
        let root = std::path::Path::new(self.root.as_deref()?);
        Some(if name == self.default_name { root.to_path_buf() } else { root.join(name) })
    }

    /// Records the catalogue changes a crash left unrecorded: a database whose
    /// directory still holds its `CREATE` marker, and a drop whose tombstone
    /// is still in the root (finished first if the database is still there).
    /// Run at each start of replication with the catalogue; idempotent on the
    /// peers, so a change recorded twice — the crash fell after the record and
    /// before the marker went — is made once.
    ///
    /// A database with no marker is never announced: one that existed before
    /// replication was on, announced, would be created empty on the peers and
    /// take only the writes from now on, which is worse than its link waiting
    /// visibly for a base copy.
    pub(crate) async fn reconcile_replication(&self) {
        if !self.replicating() {
            return;
        }
        let Some(root) = self.root.clone() else { return };
        for name in self.names() {
            if name == self.default_name {
                continue;
            }
            let marker = self.dir_of(&name).expect("a root").join(PENDING_CREATE);
            if marker.exists() {
                log::warn!("Recording the CREATE DATABASE \"{name}\" a stop left unrecorded");
                // Started too, if the stop came before its replication was:
                // a start with the catalogue starts every database, but this
                // does not lean on having run inside one.
                let unstarted = self.get(&name).filter(|d| !d.replication.is_active());
                self.replicate(crate::replication::manager::CatalogOp::Create(name.clone()), unstarted.as_ref())
                    .await;
                let _ = std::fs::remove_file(&marker);
            }
        }
        let tombstones: Vec<String> = std::fs::read_dir(&root)
            .map(|entries| {
                entries
                    .flatten()
                    .filter_map(|e| e.file_name().to_str()?.strip_prefix(PENDING_DROP).map(str::to_string))
                    .collect()
            })
            .unwrap_or_default();
        for name in tombstones {
            let tombstone = std::path::Path::new(&root).join(format!("{PENDING_DROP}{name}"));
            if self.get(&name).is_some() {
                if let Err(e) = self.drop_unrecorded(&name, "").await {
                    log::error!("The DROP DATABASE \"{name}\" a stop interrupted could not be finished: {e}");
                    continue;
                }
            }
            log::warn!("Recording the DROP DATABASE \"{name}\" a stop left unrecorded");
            self.replicate(crate::replication::manager::CatalogOp::Drop(name.clone()), None).await;
            let _ = std::fs::remove_file(&tombstone);
        }
    }

    /// When the default database replicates, a catalogue change does too: a
    /// new database starts replicating (its links name it, and the peers'
    /// listeners route them to theirs once it is there), and the default
    /// stream carries the change for the peers to make (`ReplicatedCatalog`).
    ///
    /// The record follows the change. A crash between them leaves the change
    /// on this node alone, as a failed `REPLICATION` capture does; the other
    /// order would have the peers make a change this node may then refuse.
    async fn replicate(&self, op: crate::replication::manager::CatalogOp, created: Option<&Arc<Database>>) {
        if !self.replicating() {
            return;
        }
        let Some(default) = self.get(&self.default_name) else { return };
        if let Some(database) = created {
            let config = default.replication.config();
            if let Err(e) = Database::start_routed_replication(database.clone(), op.name(), &config) {
                log::error!("Database \"{}\" was created but does not replicate: {}", op.name(), e);
            }
            database.replication.know_peers_of(&default.replication);
        }
        let tx = default.transactions.begin();
        // Not marked with the client's zone or front end: a peer reads its
        // three words (`CatalogOp::parse`), an older one with no mark off.
        crate::core::statement_clock::for_no_client(|| default.replication.note_statement(tx, &op.statement(), None));
        let family = default.commit_transaction(tx);
        if let Err(e) = default.publish_transaction(family).await {
            log::error!("{} ran, but its record did not reach the peers in time: {e}", op.statement());
        }
        // Durable before the caller lets its marker go.
        if let Err(e) = default.sync_own_log() {
            log::error!("The record of {} could not be made durable: {}", op.statement(), e);
        }
    }

    /// [`DatabaseCatalog::create`] without recording it for the peers: what
    /// applying a peer's `CREATE DATABASE` record does.
    pub(crate) async fn create_unrecorded(&self, name: &str) -> Result<Arc<Database>, String> {
        self.create_unrecorded_with(name, None).await
    }

    /// [`Self::create_unrecorded`], with the roles to start with as
    /// [`Self::create_with_roles`] takes them.
    async fn create_unrecorded_with(
        &self,
        name: &str,
        roles: Option<(Arc<Database>, Vec<String>)>,
    ) -> Result<Arc<Database>, String> {
        validate_name(name)?;

        if self.fixed {
            return Err(format!(
                "could not create database \"{}\": this listener serves the one database \"{}\"",
                name, self.default_name
            ));
        }
        if self.databases.contains_key(name) {
            return Err(format!("database \"{}\" already exists", name));
        }

        let database = match &self.root {
            Some(root) => {
                let path = std::path::Path::new(root).join(name);
                // An existing directory is adopted rather than refused: it can
                // only be one this catalogue failed to notice, since the name
                // is not in the map. Unless the tenancy policy says otherwise
                // (T8): then only an empty one, or one this create marked.
                if !crate::core::policy_hooks::tenancy().may_adopt_directory()
                    && !path.join(PENDING_CREATE).exists()
                    && std::fs::read_dir(&path).is_ok_and(|mut entries| entries.next().is_some())
                {
                    return Err(format!(
                        "could not create database \"{name}\": a directory of that name already holds data, \
                         and a database is never made over one here"
                    ));
                }
                // (Not of one adopted: the entries so far may be its own.)
                #[cfg(feature = "sharding_raft")]
                if !path.join(DATABASE_MARKER_FILE).is_file() {
                    crate::core::shard::raft_apply::note_made(std::path::Path::new(root), name)
                        .map_err(|e| format!("could not create database \"{name}\": {e}"))?;
                }
                tokio::fs::create_dir_all(&path)
                    .await
                    .map_err(|e| format!("could not create database \"{}\": {}", name, e))?;
                // A database dropped under this name left its counters:
                // this one's log goes on past them (see `keep_stream_marks`).
                resume_stream_marks(std::path::Path::new(root), name, &path)
                    .map_err(|e| format!("could not create database \"{}\": {}", name, e))?;
                // Which database this is, whatever its name: a backup of an
                // earlier one of the name is told from its own by it.
                // One made here goes again when the create fails: left, it
                // would make the directory look like one that holds data.
                let kept = path.join(super::identity::IDENTITY_FILE).exists();
                let forget = || {
                    if !kept {
                        let _ = std::fs::remove_file(path.join(super::identity::IDENTITY_FILE));
                        let _ = std::fs::remove_file(path.join(format!("{}.partial", super::identity::IDENTITY_FILE)));
                    }
                };
                super::identity::ensure(&path).map_err(|e| {
                    forget();
                    format!("could not create database \"{}\": {}", name, e)
                })?;
                // Refused as an error, not a panic: a panic here ends the
                // client's session where it should answer the statement.
                Database::try_new_named(&path.to_string_lossy(), false, name).await.inspect_err(|_| forget())?
            }
            None => Database::try_new_named("", true, name).await?,
        };

        let database = Arc::new(database);

        // Between the check above and here another connection may have created
        // the same name. The map decides, so the loser reports the conflict
        // rather than replacing a database someone may already be using.
        if self.databases.contains_key(name) {
            return Err(format!("database \"{}\" already exists", name));
        }
        // The roles of the database this one was created from, so the account
        // that could create it can open it. Roles are per database and resolved
        // *before* a connection is authenticated, so a database with no
        // catalogue refuses every login — a database you could create and then
        // never read. See `auth::copy_role_catalogue`.
        //
        // A failure here is logged rather than failing the creation: the
        // database exists and holds data either way, and reporting the create
        // as failed would be a worse description of what happened than saying
        // its accounts did not come across.
        // Its creator and OWNER, who may create in its `public` schema
        // (PostgreSQL 15's default); `None` when every role was copied
        // (`roles.create_database_roles = all`), which keeps the default
        // from before, every role may create.
        let creators = roles.as_ref().map(|(_, names)| names.clone());
        if let Some((from, names)) = roles {
            if let Err(e) = crate::auth::copy_roles(&from, &database, Some(&names)).await {
                log::error!(
                    "Database \"{}\" was created but its roles ({}) could not be carried over from \
                     \"{}\" ({}); no account will be able to connect to it until one is created",
                    name,
                    names.join(", "),
                    from.name,
                    e
                );
            }
        } else if let Some(default) = self
            .databases
            .get(&self.default_name)
            .map(|e| e.database.clone())
        {
            if let Err(e) = crate::auth::copy_role_catalogue(&default, &database).await {
                log::error!(
                    "Database \"{}\" was created but its roles could not be carried over from \
                     \"{}\" ({}); no account will be able to connect to it until one is created",
                    name,
                    self.default_name,
                    e
                );
            }
        }
        // Made now, so every relation it gets is owned as it is made: it
        // needs none of the upgrade a database from before owners gets
        // (`privileges::assign_owners`), which would grant its relations to
        // PUBLIC.
        let owner = crate::auth::database_owner(&database, "").await;
        if let Err(e) = crate::core::rql::privileges::mark_current(&database, &owner).await {
            log::warn!("Database \"{}\" was created but could not be marked as having owners: {}", name, e);
        }
        if let Some(creators) = &creators
            && let Err(e) = crate::core::rql::privileges::start_public_schema_closed(&database, creators, &owner).await
        {
            log::warn!(
                "Database \"{}\" was created but its public schema could not be closed to PUBLIC's CREATE: {}; \
                 every role may create in it until REVOKE CREATE ON SCHEMA public FROM PUBLIC",
                name,
                e
            );
        }

        // What an earlier database of the name ran is not this one's.
        forget_statements(name);
        self.databases
            .insert(name.to_string(), Entry::new(database.clone()));

        info!("Created database \"{}\"", name);
        Ok(database)
    }

    /// Removes a database from the catalogue and deletes its directory.
    ///
    /// Refused while any session is attached, and for the default database,
    /// which is the root directory itself.
    ///
    /// Background maintenance tasks belonging to a dropped database — vacuum,
    /// filter checkpointing — are not stopped; they run until the process
    /// exits, writing to files that have already been unlinked. Their work is
    /// discarded rather than resurrected, but the space is not reclaimed until
    /// then.
    pub async fn drop_database(&self, name: &str, current: &str) -> Result<(), String> {
        self.drop_recorded(name, current, false).await
    }

    /// `DROP DATABASE … WITH (FORCE)`: the sessions in it are ended
    /// (57P01), and so is each that connects before the database is gone.
    pub async fn drop_database_force(&self, name: &str, current: &str) -> Result<(), String> {
        self.drop_recorded(name, current, true).await
    }

    async fn drop_recorded(&self, name: &str, current: &str, force: bool) -> Result<(), String> {
        // Each ledger table and vault in it must admit its own DROP.
        if let Some(database) = self.get(name) {
            database.admit_every_special(crate::core::ledger_hooks::WriteKind::Drop)?;
        }
        // As for a CREATE: a tombstone in the root says the DROP is owed to
        // the peers, from before the database goes until its record is
        // durable (`reconcile_replication`).
        let tombstone = (self.replicating() && name != self.default_name && self.get(name).is_some())
            .then(|| self.dir_of(&self.default_name).map(|root| root.join(format!("{PENDING_DROP}{name}"))))
            .flatten();
        if let Some(tombstone) = &tombstone {
            write_marker(tombstone).map_err(|e| format!("could not drop database \"{}\": {}", name, e))?;
        }
        if let Err(e) = self.drop_held(name, current, force).await {
            if let Some(tombstone) = &tombstone {
                let _ = std::fs::remove_file(tombstone);
            }
            return Err(e);
        }
        #[cfg(test)]
        if test_hooks::crashes_before_record(name) {
            return Ok(());
        }
        self.replicate(crate::replication::manager::CatalogOp::Drop(name.to_string()), None).await;
        if let Some(tombstone) = &tombstone {
            let _ = std::fs::remove_file(tombstone);
        }
        Ok(())
    }

    /// Before `what` makes database `name` here: `Err` in a Raft group whose
    /// other members would not have it. A name that is taken, or is none, is
    /// told as ever.
    pub(crate) fn admits_new(&self, name: &str, what: &str) -> Result<(), String> {
        #[cfg(feature = "sharding_raft")]
        if validate_name(name).is_ok() && self.get(name).is_none() {
            crate::core::shard::raft_apply::admits_database_change(what)?;
        }
        #[cfg(not(feature = "sharding_raft"))]
        let _ = (name, what);
        Ok(())
    }

    /// Before database `name` is dropped by a session of `current`: `Err`
    /// where a Raft group's log still has entries of it. One that cannot be
    /// dropped at all is told as ever.
    pub(crate) fn admits_drop(&self, name: &str, current: &str) -> Result<(), String> {
        #[cfg(feature = "sharding_raft")]
        if name != self.default_name && name != current && self.get(name).is_some() {
            crate::core::shard::raft_apply::admits_drop(name)?;
        }
        #[cfg(not(feature = "sharding_raft"))]
        let _ = (name, current);
        Ok(())
    }

    /// [`DatabaseCatalog::drop_database`] without recording it for the
    /// peers: what applying a peer's `DROP DATABASE` record does.
    pub(crate) async fn drop_unrecorded(&self, name: &str, current: &str) -> Result<(), String> {
        self.drop_held(name, current, false).await
    }

    async fn drop_held(&self, name: &str, current: &str, force: bool) -> Result<(), String> {
        if name == self.default_name {
            return Err(format!(
                "cannot drop the default database \"{}\"; it is the catalogue root",
                name
            ));
        }
        if name == current {
            return Err("cannot drop the currently open database".to_string());
        }

        // A client that has just closed its connections is still being
        // detached for a moment: as PostgreSQL does, the DROP waits up to
        // five seconds for the other sessions to leave before it refuses.
        for _ in 0..if force { 250 } else { 50 } {
            let (id, attached) =
                self.databases.get(name).map(|e| (e.database.id, e.sessions.load(Ordering::Acquire))).unwrap_or((0, 0));
            if attached == 0 {
                break;
            }
            // Each time round: a pool connects again as soon as it is cut.
            if force {
                for (pid, activity) in crate::core::cancel::activities() {
                    if activity.database == name
                        && let Some(session) = crate::core::cancel::session_by_pid(pid)
                    {
                        log::info!("session {pid} ({}@{name}) ended by DROP DATABASE … WITH (FORCE)", activity.user);
                        session.terminate();
                    }
                }
                // The Redis port's and the broker's, which have no process id.
                #[cfg(any(feature = "kv_cache", feature = "broker"))]
                crate::core::listen::end_sessions_of(id);
                #[cfg(not(any(feature = "kv_cache", feature = "broker")))]
                let _ = id;
            }
            tokio::time::sleep(std::time::Duration::from_millis(if force { 20 } else { 100 })).await;
        }

        let Some(entry) = self.databases.get(name) else {
            // A customer-controlled database whose key is gone is not served
            // but can still be dropped: removing files needs no key.
            #[cfg(feature = "tde")]
            if let Some(done) = self.drop_locked(name) {
                return done;
            }
            return Err(format!("database \"{}\" does not exist", name));
        };

        let database_id = entry.database.id;
        let attached = entry.sessions.load(Ordering::Acquire);
        if attached > 0 {
            return Err(format!(
                "database \"{}\" is being accessed by {} other session(s)",
                name, attached
            ));
        }
        // What the log of its Raft group has of it is passed over from here.
        #[cfg(feature = "sharding_raft")]
        if let Some(root) = &self.root {
            crate::core::shard::raft_apply::note_dropped(std::path::Path::new(root), name)
                .map_err(|e| format!("could not drop database \"{name}\": {e}"))?;
        }
        // Its replication slots go with it: one left behind would keep
        // the change stream on for a database that is gone. Only once the
        // DROP is going ahead: a refused one leaves them.
        #[cfg(feature = "logical_replication")]
        crate::core::cdc::drop_database(database_id);
        let database = entry.database.clone();
        drop(entry);
        // What it has on other disks, asked while its catalogue is open.
        #[cfg(feature = "storage_pools")]
        let leaving = crate::core::storage::dropped::Leaving::of(name, &database);

        // Its replication stops first: its links end, and the listener's
        // router stops serving it with the name gone from the map below.
        database.stop_replication();

        // Out of the map first: a session that resolves the name after this
        // point must not be handed files that are about to be unlinked.
        self.databases.remove(name);
        database.let_go_of_tables();
        drop(database);
        // What it ran is kept by its name, which another customer may be
        // given next. No session of it is left to add to that.
        forget_statements(name);
        // Its sequences' counters. A recreated database has a new id and would
        // never read them, so this only releases them.
        crate::core::rql::sequence::forget_database(database_id);

        // Branches made from it move to its parent (docs/branching.md §8).
        #[cfg(feature = "db_branching")]
        {
            let moved = self.reparent_children(name);
            let (reparented, orphaned): (Vec<_>, Vec<_>) =
                moved.into_iter().partition(|(_, to)| to.is_some());
            if let Some((_, Some(to))) = reparented.first() {
                crate::core::notice::push(
                    "NOTICE",
                    "00000",
                    format!(
                        "{} now branch{} from \"{to}\"; {} merge base{} still the copy taken from \"{name}\"",
                        reparented.iter().map(|(c, _)| format!("\"{c}\"")).collect::<Vec<_>>().join(", "),
                        if reparented.len() == 1 { "es" } else { "" },
                        if reparented.len() == 1 { "its" } else { "their" },
                        if reparented.len() == 1 { " is" } else { "s are" },
                    ),
                );
            }
            if !orphaned.is_empty() {
                crate::core::notice::push(
                    "WARNING",
                    "01000",
                    format!(
                        "{} {} made from \"{name}\", which was not a branch, so {} no parent to merge into now",
                        orphaned.iter().map(|(c, _)| format!("\"{c}\"")).collect::<Vec<_>>().join(", "),
                        if orphaned.len() == 1 { "was" } else { "were" },
                        if orphaned.len() == 1 { "it has" } else { "they have" },
                    ),
                );
            }
        }

        if let Some(root) = &self.root {
            let path = std::path::Path::new(root).join(name);

            // Forget the log before the directory goes. It holds physical redo
            // records naming files *inside* this directory, so once they are
            // unlinked it describes nothing — and the registry would otherwise
            // keep it, and its open handle to the now-unlinked log file, for the
            // life of the process. Nothing else removes registry entries.
            //
            // Its counters first: a database created again under this name
            // writes the same stream of the archive, and must go on past the
            // commit sequences and transaction ids this one used, or a replay
            // across the two would match one's markers to the other's records
            // and a point in time would mean two places in the stream.
            let removed = crate::core::wal::remove_for(&path.to_string_lossy());
            if let Err(e) = keep_stream_marks(std::path::Path::new(root), name, removed.as_deref(), &path) {
                warn!("the counters of dropped database \"{name}\" could not be kept for its name: {e}");
            }
            // Let go here: held to the end of this block it kept the log's file
            // open through the wait below, which then ran its full five seconds
            // on every DROP.
            drop(removed);
            // And for the same reason, any data-file flush failure recorded
            // against it: a database recreated under this name reuses the path,
            // and would otherwise refuse every commit for a failure in files
            // that no longer exist.
            crate::core::storage_providers::file_sync::forget_directory_failure(
                &path.to_string_lossy(),
            );

            // Its files close from its own tasks, just after it is let go:
            // removing them while open leaves `.fuse_hidden` files on
            // ntfs-3g, and the directory behind.
            #[cfg(feature = "db_branching")]
            branch::released(&path).await;
            // Written down before the directory goes, and deleted after it:
            // see `storage::dropped`.
            #[cfg(feature = "storage_pools")]
            let elsewhere = leaving.and_then(|leaving| {
                leaving.note(std::path::Path::new(root)).unwrap_or_else(|e| {
                    warn!("the files of dropped database \"{name}\" in its other storage locations stay there: {e}");
                    None
                })
            });
            // The database is gone as far as clients are concerned, so one
            // that cannot be removed yet is a disk-space matter, not a failed
            // statement: it is set aside and removed once it can be.
            remove_eventually(&path);
            #[cfg(feature = "storage_pools")]
            if let Some(record) = elsewhere {
                let data = std::path::PathBuf::from(root);
                let finished =
                    tokio::task::spawn_blocking(move || crate::core::storage::dropped::finish(&data, &record)).await;
                if let Err(e) = finished {
                    warn!("deleting the files of dropped database \"{name}\" in its other storage locations stopped: {e}");
                }
            }
            // Its key goes after its directory: a record without a directory
            // is swept at the next start, a directory without its record
            // could never be read or told apart.
            #[cfg(feature = "tde")]
            crate::core::tde::forget(std::path::Path::new(root), name);
        }

        // A branch's merge bases go with it.
        #[cfg(feature = "db_branching")]
        self.remove_bases(name).await;

        info!("Dropped database \"{}\"", name);
        Ok(())
    }
}

/// The catalogue this process serves, registered by the server's `main` so a
/// `REPLICATION ENABLE` on its default database starts every database's
/// replication, as `--replication` does at start. Unset in tests and
/// embedded use, where replication starts with the catalogue it is given.
static SERVED: std::sync::OnceLock<Arc<DatabaseCatalog>> = std::sync::OnceLock::new();

/// Registers the catalogue this process serves. The first call wins.
pub fn register_served(catalog: Arc<DatabaseCatalog>) {
    let _ = SERVED.set(catalog);
}

/// The catalogue this process serves, once `main` registered it.
pub fn served() -> Option<Arc<DatabaseCatalog>> {
    SERVED.get().cloned()
}

/// The served catalogue, when `database` is its default database.
pub(crate) fn served_by_default(database: &Arc<Database>) -> Option<Arc<DatabaseCatalog>> {
    let catalog = SERVED.get()?;
    let default = catalog.get(&catalog.default_name)?;
    Arc::ptr_eq(&default, database).then(|| catalog.clone())
}

type Databases = DashMap<String, Entry, ahash::RandomState>;

/// The database map of every catalogue `open` made that is still alive,
/// with its default database's name: a test process or an embedding may
/// hold several, and only `main` registers the served one. Weak, so a
/// catalogue still ends (and lets go of its directory) when dropped.
static OPEN: std::sync::Mutex<Vec<(std::sync::Weak<Databases>, String)>> = std::sync::Mutex::new(Vec::new());

fn remember_open(catalog: &DatabaseCatalog) {
    let mut open = OPEN.lock().unwrap_or_else(|e| e.into_inner());
    open.retain(|(weak, _)| weak.strong_count() > 0);
    open.push((StdArc::downgrade(&catalog.databases), catalog.default_name.clone()));
}

/// For a statement on a catalogue's default database, `database`: that
/// catalogue's database `name` (`Some(None)` when it has none). `None` when
/// `database` is no open catalogue's default database. What `STORAGE … FOR
/// DATABASE` reaches another database through.
pub(crate) fn beside_default(database: &Arc<Database>, name: &str) -> Option<Option<Arc<Database>>> {
    if let Some(served) = served_by_default(database) {
        return Some(served.get(name));
    }
    let open = OPEN.lock().unwrap_or_else(|e| e.into_inner());
    for (weak, default) in open.iter() {
        let Some(map) = weak.upgrade() else { continue };
        if map.get(default).is_some_and(|e| Arc::ptr_eq(&e.database, database)) {
            return Some(map.get(name).map(|e| e.database.clone()));
        }
    }
    None
}

/// The open database whose directory is `root`, of whichever catalogue has it.
#[cfg(feature = "storage_pools")]
pub(crate) fn open_at(root: &str) -> Option<Arc<Database>> {
    let maps: Vec<StdArc<Databases>> = {
        let open = OPEN.lock().unwrap_or_else(|e| e.into_inner());
        open.iter().filter_map(|(weak, _)| weak.upgrade()).collect()
    };
    let databases: Vec<Arc<Database>> =
        maps.iter().flat_map(|map| map.iter().map(|e| e.database.clone()).collect::<Vec<_>>()).collect();
    databases
        .into_iter()
        .find(|db| db.storage.root().is_some_and(|at| crate::core::storage::same_place(at, root)))
}

/// In a database's directory: its `CREATE` is not yet recorded for the
/// peers. See [`DatabaseCatalog::create`].
const PENDING_CREATE: &str = "db_replication.pending_create";
/// In the root, followed by a name: that database's `DROP` is not yet
/// recorded for the peers. See [`DatabaseCatalog::drop_database`].
const PENDING_DROP: &str = "db_replication.pending_drop.";

/// Lets go of the recent statements and figures kept under a database's name
/// (`SHOW QUERIES`, `SHOW QUERY STATS`).
fn forget_statements(name: &str) {
    #[cfg(feature = "query_stats")]
    crate::core::query_stats::forget_database(name);
    #[cfg(not(feature = "query_stats"))]
    let _ = name;
}

/// Where a dropped database's log counters wait for a database created again
/// under its name. A leading dot: never a database.
const STREAM_MARKS_DIR: &str = ".rdb_stream_marks";

/// Keeps the commit sequence and next transaction id of database `name`'s log
/// (`wal`, or the marks in `dir` when it had none open) under the root.
fn keep_stream_marks(
    root: &std::path::Path,
    name: &str,
    wal: Option<&crate::core::wal::Wal>,
    dir: &std::path::Path,
) -> std::io::Result<()> {
    let read = |suffix: &str| {
        std::fs::read_to_string(dir.join(format!("{}{suffix}", crate::core::wal::DEFAULT_WAL_NAME)))
            .ok()
            .and_then(|t| t.trim().parse::<u64>().ok())
            .unwrap_or(0)
    };
    let lsn = wal.map_or(0, |w| w.commit_lsn()).max(read(crate::core::wal::LSN_MARK_SUFFIX));
    let txn = wal.map_or(0, |w| w.next_txn_id()).max(read(crate::core::wal::TXN_MARK_SUFFIX));
    if lsn == 0 && txn == 0 {
        return Ok(());
    }
    let marks = root.join(STREAM_MARKS_DIR);
    std::fs::create_dir_all(&marks)?;
    let at = marks.join(name);
    let temp = marks.join(format!("{name}.partial"));
    {
        use std::io::Write;
        let mut file = std::fs::File::create(&temp)?;
        write!(file, "{lsn} {txn}")?;
        file.sync_all()?;
    }
    std::fs::rename(&temp, &at)?;
    crate::core::wal::sync_parent_dir(&at)
}

/// Whether the last database `name` under `root` was dropped here, and none was
/// created since ([`keep_stream_marks`]).
#[cfg(feature = "sharding_raft")]
pub(crate) fn was_dropped(root: &std::path::Path, name: &str) -> bool {
    root.join(STREAM_MARKS_DIR).join(name).is_file()
}

/// Whether the files of a database `name` are under `root`, open or not.
#[cfg(feature = "sharding_raft")]
pub(crate) fn has_files(root: &std::path::Path, name: &str) -> bool {
    root.join(name).join(DATABASE_MARKER_FILE).is_file()
}

/// Seeds the log marks of a database being created as `name` in `dir` from
/// those a dropped one left, so its log starts past them; then lets them go.
fn resume_stream_marks(root: &std::path::Path, name: &str, dir: &std::path::Path) -> std::io::Result<()> {
    let at = root.join(STREAM_MARKS_DIR).join(name);
    let text = match std::fs::read_to_string(&at) {
        Ok(text) => text,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e),
    };
    let mut parts = text.split_whitespace().map(|p| p.parse::<u64>().unwrap_or(0));
    let (lsn, txn) = (parts.next().unwrap_or(0), parts.next().unwrap_or(0));
    for (suffix, value) in [(crate::core::wal::LSN_MARK_SUFFIX, lsn), (crate::core::wal::TXN_MARK_SUFFIX, txn)] {
        let path = dir.join(format!("{}{suffix}", crate::core::wal::DEFAULT_WAL_NAME));
        let current = std::fs::read_to_string(&path).ok().and_then(|t| t.trim().parse::<u64>().ok()).unwrap_or(0);
        if value > current {
            std::fs::write(&path, value.to_string())?;
            // Not `File::open(..)?.sync_all()`: Windows refuses to flush a
            // read-only handle, and re-creating a dropped database failed.
            crate::core::sync_path::sync_file(&path)?;
        }
    }
    crate::core::wal::sync_parent_dir(&dir.join(crate::core::wal::DEFAULT_WAL_NAME))?;
    std::fs::remove_file(&at)?;
    Ok(())
}

/// Writes an empty marker file durably: the file, then its directory entry.
fn write_marker(path: &std::path::Path) -> std::io::Result<()> {
    let file = std::fs::File::create(path)?;
    file.sync_all()?;
    if let Some(dir) = path.parent() {
        crate::core::sync_path::sync_dir(dir)?;
    }
    Ok(())
}

#[cfg(test)]
pub(crate) mod test_hooks {
    use std::collections::HashSet;
    use std::sync::Mutex;

    static CRASH: Mutex<Option<HashSet<String>>> = Mutex::new(None);

    /// The next CREATE or DROP of `name` stops after the catalogue change and
    /// before its record, as a crash there would.
    pub(crate) fn crash_before_record(name: &str) {
        CRASH.lock().unwrap().get_or_insert_with(HashSet::new).insert(name.to_string());
    }

    pub(super) fn crashes_before_record(name: &str) -> bool {
        CRASH.lock().unwrap().as_mut().is_some_and(|names| names.remove(name))
    }
}

/// Applies the catalogue changes the default stream carries
/// ([`crate::replication::manager::CatalogOp`]) to this node's catalogue.
///
/// Idempotent, as a record offered again after a restart must be: a database
/// that is already there is only made to replicate, and one already gone is
/// done. Neither is recorded again, so nothing travels back.
pub struct ReplicatedCatalog {
    catalog: Arc<DatabaseCatalog>,
}

impl ReplicatedCatalog {
    pub fn new(catalog: Arc<DatabaseCatalog>) -> Self {
        Self { catalog }
    }
}

impl crate::replication::manager::CatalogLink for ReplicatedCatalog {
    fn apply<'a>(
        &'a self,
        op: crate::replication::manager::CatalogOp,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), String>> + Send + 'a>> {
        Box::pin(async move {
            use crate::replication::manager::CatalogOp;
            match op {
                CatalogOp::Create(name) => {
                    let database = match self.catalog.get(&name) {
                        Some(database) => database,
                        None => self.catalog.create_unrecorded(&name).await?,
                    };
                    let default = self
                        .catalog
                        .get(&self.catalog.default_name)
                        .ok_or_else(|| "this node has no default database".to_string())?;
                    if !database.replication.is_active() {
                        Database::start_routed_replication(database, &name, &default.replication.config())
                            .map_err(|e| format!("database \"{name}\" was created but does not replicate: {e}"))?;
                    }
                    Ok(())
                }
                CatalogOp::Drop(name) => {
                    if self.catalog.get(&name).is_none() {
                        return Ok(());
                    }
                    self.catalog.drop_unrecorded(&name, "").await
                }
            }
        })
    }

    fn replications(&self) -> Vec<(String, std::sync::Arc<crate::replication::Replication>)> {
        self.catalog
            .names()
            .into_iter()
            .filter(|name| *name != self.catalog.default_name)
            .filter_map(|name| {
                let database = self.catalog.get(&name)?;
                Some((name, database.replication.clone()))
            })
            .collect()
    }
}

impl Entry {
    fn new(database: Arc<Database>) -> Self {
        Self {
            database,
            sessions: StdArc::new(AtomicUsize::new(0).into()),
            loading: StdArc::new(AtomicBool::new(false).into()),
        }
    }
}

/// Subdirectories of `root` that hold a database, excluding the default one,
/// which is the root itself.
async fn discover_databases(root: &str, default_name: &str) -> Vec<String> {
    let mut found = Vec::new();

    let mut entries = match tokio::fs::read_dir(root).await {
        Ok(entries) => entries,
        Err(e) => {
            warn!("Could not scan {} for databases: {}", root, e);
            return found;
        }
    };

    while let Ok(Some(entry)) = entries.next_entry().await {
        if !entry.file_type().await.map(|t| t.is_dir()).unwrap_or(false) {
            continue;
        }

        let name = entry.file_name().to_string_lossy().to_string();

        // A name the catalogue could not serve would be opened and then be
        // unreachable, so skip it and say so rather than pretending.
        if validate_name(&name).is_err() {
            continue;
        }
        if name == default_name {
            warn!(
                "Ignoring {}/{}: the default database is the root directory itself",
                root, name
            );
            continue;
        }
        let marker = entry.path().join(DATABASE_MARKER_FILE);
        if tokio::fs::metadata(&marker).await.is_err() {
            continue;
        }

        found.push(name);
    }

    found.sort();
    found
}

/// Whether `name` can be a database name here.
///
/// Stricter than PostgreSQL, which allows anything inside double quotes: a name
/// is also a directory name, so it is restricted to characters that mean the
/// same thing on every filesystem and cannot escape the root.
/// A directory removed while some of its files were still open, set aside
/// under a name nothing reuses and removed once it can be: `.dropped-<name>-<n>`.
pub(crate) const DROPPED_PREFIX: &str = ".dropped-";

fn try_remove(path: &std::path::Path) -> bool {
    match std::fs::remove_dir_all(path) {
        Ok(()) => true,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => true,
        Err(_) => !path.exists(),
    }
}

/// Removes the directory `path`. One that cannot be removed yet — on a FUSE
/// filesystem (ntfs-3g) a file removed while open stays as `.fuse_hidden…`
/// until it closes, and the directory with it — is renamed aside first, so
/// its name is free at once (a database dropped and made again, a base
/// generation reused), and removed in the background once it can be; what
/// is still there at the next start is removed then ([`sweep_dropped`]).
pub(crate) fn remove_eventually(path: &std::path::Path) {
    let (Some(parent), Some(base)) = (path.parent(), path.file_name()) else {
        let _ = try_remove(path);
        return;
    };
    // On the runtime, the deletion itself goes to the blocking pool: a
    // database of a few hundred files took seconds to unlink on a worker
    // thread, and the connections of every other database queued on that
    // worker stalled meanwhile (n8n's pool timing out while Nextcloud's
    // install dropped and recreated its database). Renamed aside first, so
    // the name is free at once; what is left at a restart, `sweep_dropped`
    // removes.
    if let Ok(runtime) = tokio::runtime::Handle::try_current()
        && path.exists()
    {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let aside = parent.join(format!(
            "{DROPPED_PREFIX}{}-{nanos:x}",
            base.to_string_lossy().trim_start_matches('.')
        ));
        if std::fs::rename(path, &aside).is_ok() {
            runtime.spawn(async move {
                for attempt in 0u32..(60 + 24 * 120) {
                    let target = aside.clone();
                    if tokio::task::spawn_blocking(move || try_remove(&target)).await.unwrap_or(false) {
                        return;
                    }
                    let wait = if attempt < 60 { 1 } else { 30 };
                    tokio::time::sleep(std::time::Duration::from_secs(wait)).await;
                }
                warn!("{} could not be removed; the next start removes it", aside.display());
            });
            return;
        }
    }
    if try_remove(path) {
        return;
    }
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let aside = parent.join(format!(
        "{DROPPED_PREFIX}{}-{nanos:x}",
        base.to_string_lossy().trim_start_matches('.')
    ));
    if let Err(e) = crate::core::sync_path::rename_when_released(path, &aside) {
        warn!(
            "could not remove {} ({e}), nor set it aside; it is left as it is",
            path.display()
        );
        return;
    }
    let Ok(runtime) = tokio::runtime::Handle::try_current() else {
        return;
    };
    // What keeps it is usually a file still mapped by a worker thread's
    // read cache (`file_sync`'s per-thread mmap), which lets go the next time
    // that thread reads another file: soon on a busy server, maybe not until
    // a restart on an idle one. So: often at first, then rarely, for a day.
    runtime.spawn(async move {
        for attempt in 0u32..(60 + 24 * 120) {
            let wait = if attempt < 60 { 1 } else { 30 };
            tokio::time::sleep(std::time::Duration::from_secs(wait)).await;
            let target = aside.clone();
            if tokio::task::spawn_blocking(move || try_remove(&target)).await.unwrap_or(false) {
                return;
            }
        }
        warn!(
            "{} could not be removed; the next start removes it",
            aside.display()
        );
    });
}

/// Removes what [`remove_eventually`] set aside and did not get to.
fn sweep_dropped(root: &std::path::Path) {
    let Ok(entries) = std::fs::read_dir(root) else {
        return;
    };
    for e in entries.flatten() {
        if e.file_name().to_string_lossy().starts_with(DROPPED_PREFIX) && !try_remove(&e.path()) {
            warn!("could not remove {}", e.path().display());
        }
    }
}

pub fn validate_name(name: &str) -> Result<(), String> {
    if name.is_empty() {
        return Err("database name is empty".to_string());
    }
    if name.len() > MAX_NAME_LEN {
        return Err(format!(
            "database name is longer than {} characters",
            MAX_NAME_LEN
        ));
    }
    if name.starts_with(|c: char| c.is_ascii_digit()) {
        return Err("database name may not start with a digit".to_string());
    }
    if let Some(bad) = name
        .chars()
        .find(|c| !(c.is_ascii_alphanumeric() || *c == '_'))
    {
        return Err(format!(
            "database name may not contain {:?}; use letters, digits and underscores",
            bad
        ));
    }
    Ok(())
}

/// `text` with a space on each side of every `=` outside quotes.
fn spaced_equals(text: &str) -> String {
    let mut out = String::with_capacity(text.len() + 8);
    let mut quote = None;
    for c in text.chars() {
        match quote {
            Some(q) if c == q => quote = None,
            None if c == '\'' || c == '"' => quote = Some(c),
            None if c == '=' => {
                out.push_str(" = ");
                continue;
            }
            _ => {}
        }
        out.push(c);
    }
    out
}

/// Takes the options of a `CREATE DATABASE` that ask for what every database
/// here is out of its `words` (and `tokens`, the same words as written),
/// from `from` on; the refusal of one asking for anything else. Options it
/// does not know stay, for the caller to refuse.
fn drop_true_options(tokens: &mut Vec<&str>, words: &mut Vec<String>, from: usize) -> Result<(), String> {
    if words.get(from).is_some_and(|w| w == "WITH") && words.len() > from + 1 {
        tokens.remove(from);
        words.remove(from);
    }
    let mut at = from;
    while at < words.len() {
        let limit = words[at] == "CONNECTION" && words.get(at + 1).is_some_and(|w| w == "LIMIT");
        let allowed: &[&str] = match words[at].as_str() {
            "ENCODING" => &["UTF8", "UTF-8", "UNICODE", "6"],
            "TABLESPACE" => &["PG_DEFAULT"],
            "CONNECTION" if limit => &["-1"],
            "IS_TEMPLATE" => &["FALSE", "OFF", "0"],
            "ALLOW_CONNECTIONS" => &["TRUE", "ON", "1"],
            // What `SHOW lc_collate` and `pg_database` report.
            "LOCALE" | "LC_COLLATE" | "LC_CTYPE" => &["C", "C.UTF-8", "C.UTF8", "POSIX", "EN_US.UTF-8", "EN_US.UTF8"],
            "LOCALE_PROVIDER" => &["LIBC"],
            "STRATEGY" => &["WAL_LOG", "FILE_COPY"],
            // PostgreSQL's empty ones; any other makes a copy.
            "TEMPLATE" => &["TEMPLATE0", "TEMPLATE1"],
            _ => {
                at += 1;
                continue;
            }
        };
        let mut value = at + if limit { 2 } else { 1 };
        if words.get(value).is_some_and(|w| w == "=") {
            value += 1;
        }
        let option = if limit { "CONNECTION LIMIT".to_string() } else { words[at].clone() };
        let Some(asked) = words.get(value) else {
            return Err(format!("CREATE DATABASE … {option} needs a value"));
        };
        let plain = asked.trim_matches(['\'', '"']);
        if plain == "DEFAULT" || allowed.contains(&plain) {
            tokens.drain(at..=value);
            words.drain(at..=value);
        } else if option == "TEMPLATE" {
            at = value + 1;
        } else {
            return Err(format!("CREATE DATABASE … {option} {} is not supported: every database here has {}", tokens[value], allowed[0]));
        }
    }
    Ok(())
}

/// A parsed `CREATE DATABASE`, `DROP DATABASE` or `SHOW DATABASES` statement.
#[derive(Debug, Clone, PartialEq)]
pub enum DatabaseStatement {
    Create {
        name: String,
        if_not_exists: bool,
        /// `[WITH] OWNER [=] role`: the role the database is made for. With
        /// the creating role, the only one it starts with
        /// (`roles.create_database_roles = owner`, RD1).
        owner: Option<String>,
        /// `ENCRYPTION KEY 'provider-uri'`: customer-controlled, encrypted at
        /// rest under its own data key, wrapped by that provider
        /// (docs/customer-keys.md).
        encryption: Option<String>,
    },
    /// `ALTER DATABASE name ENCRYPTION KEY 'uri' | NONE | ROTATE`
    /// (docs/customer-keys.md §5).
    AlterEncryption { name: String, to: EncryptionChange },
    /// `SHOW DATABASE ENCRYPTION`: each database's mode.
    ListEncryption,
    /// `ALTER DATABASE name ALTER ROLE role PASSWORD '…'`: the one statement
    /// the operator may run inside a database it is locked out of
    /// (docs/customer-keys.md §3), run by the server on its behalf and only
    /// as the tenancy policy permits.
    AlterRolePassword { name: String, role: String, password: String },
    Drop {
        name: String,
        if_exists: bool,
        /// `[WITH] (FORCE)`: the sessions in it are ended first.
        force: bool,
    },
    /// Lists what the catalogue holds. It belongs here rather than with the
    /// rest of the introspection surface because the executor is handed one
    /// database and the catalogue is above it.
    List,
    /// `CREATE BRANCH name [FROM db] [AS OF …] [WITHOUT BASE]`, and
    /// `CREATE DATABASE name TEMPLATE db` (`from` set, default options).
    #[cfg(feature = "db_branching")]
    CreateBranch {
        name: String,
        /// `None`: the session's own database.
        from: Option<String>,
        options: branch::BranchOptions,
        /// Written as `CREATE DATABASE … TEMPLATE`, and so answered as one.
        template: bool,
    },
    #[cfg(feature = "db_branching")]
    DropBranch { name: String, if_exists: bool },
    #[cfg(feature = "db_branching")]
    ResetBranch { name: String },
    #[cfg(feature = "db_branching")]
    PromoteBranch { name: String },
    #[cfg(feature = "db_branching")]
    ListBranches,
    /// `SHOW BRANCH DIFF name [INTO db]`.
    #[cfg(feature = "db_branching")]
    DiffBranch { name: String, into: Option<String> },
    #[cfg(feature = "db_branching")]
    MergeBranch {
        name: String,
        into: Option<String>,
        policy: branch::ConflictPolicy,
        allow_drop: bool,
    },
}

/// What `ALTER DATABASE … ENCRYPTION` asks for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EncryptionChange {
    /// Customer-controlled under this provider: a switch from managed (a
    /// fresh, encrypted copy), or for one that is already, its data key
    /// wrapped under this provider instead (no copy).
    Key(String),
    /// Back to managed: a fresh unencrypted copy.
    None,
    /// A fresh data key under the same provider: a fresh encrypted copy.
    Rotate,
    /// A closed customer-controlled database whose key the customer granted
    /// again: unlocked and served again.
    Reopen,
}

/// A single-quoted SQL literal at the start of `text`, unescaped, and the
/// rest of the text after it.
fn quoted_literal(text: &str) -> Option<(String, &str)> {
    let body = text.trim_start().strip_prefix('\'')?;
    let mut out = String::new();
    let mut chars = body.char_indices();
    while let Some((i, c)) = chars.next() {
        if c == '\'' {
            if body[i + 1..].starts_with('\'') {
                out.push('\'');
                chars.next();
                continue;
            }
            return Some((out, &body[i + 1..]));
        }
        out.push(c);
    }
    None
}

/// `… ENCRYPTION KEY 'uri'` at the end of a statement: the URI, and the
/// text before the clause. `Some(Err)` for a malformed clause.
fn encryption_clause(trimmed: &str) -> Option<Result<(String, String), String>> {
    let upper = trimmed.to_ascii_uppercase();
    const CLAUSE: &str = " ENCRYPTION KEY";
    let at = upper
        .match_indices(CLAUSE)
        .map(|(i, _)| i)
        .find(|i| matches!(upper.as_bytes().get(i + CLAUSE.len()), Some(b' ' | b'\'')))?;
    let rest = &trimmed[at + CLAUSE.len()..];
    let Some((uri, tail)) = quoted_literal(rest) else {
        return Some(Err("ENCRYPTION KEY takes the provider URI as a quoted string".to_string()));
    };
    if !tail.trim().is_empty() {
        return Some(Err(format!("unexpected {:?} after ENCRYPTION KEY", tail.trim())));
    }
    Some(Ok((uri, trimmed[..at].to_string())))
}

/// One row of `SHOW DATABASE ENCRYPTION`.
pub struct EncryptionListing {
    pub database: String,
    /// `managed`, `customer`, or `closed` (customer-controlled, key not held).
    pub mode: &'static str,
    /// The key provider, without its query.
    pub provider: String,
    /// The fscrypt key identifier, or why the database is closed.
    pub detail: String,
}

/// One database, as `SHOW DATABASES` reports it.
pub struct DatabaseListing {
    pub name: String,
    pub location: String,
    pub tables: u64,
    pub sessions: u64,
    pub is_default: bool,
}

/// Recognises database management SQL, or `None` when the statement is
/// something else.
///
/// An unquoted name is folded to lower case and a quoted one is taken as
/// written, which is how PostgreSQL treats every identifier.
pub fn parse_database_statement(sql: &str) -> Option<Result<DatabaseStatement, String>> {
    let trimmed = sql.trim().trim_end_matches(';').trim();
    // Every form names `DATABASE[S]` as its second word. Asked of the text as
    // it is (uppercasing moves no whitespace), so the statements that are not
    // one, which is every other statement the server runs, skip the copy.
    let commented = |text: &str| text.contains("/*") || text.contains("--");
    let database = |word: &str| word.eq_ignore_ascii_case("DATABASE");
    if (trimmed.split_whitespace().take(2).any(commented) || (trimmed.split_whitespace().nth(1).is_some_and(database) && commented(trimmed)))
        && let Some(plain) = crate::core::sql_scan::plain_schema_change(trimmed)
    {
        return parse_database_statement(&plain);
    }
    let noun = trimmed.split_whitespace().nth(1)?;
    if noun.eq_ignore_ascii_case("BRANCH") || noun.eq_ignore_ascii_case("BRANCHES") {
        let verb = trimmed.split_whitespace().next()?.to_ascii_uppercase();
        if !matches!(verb.as_str(), "CREATE" | "DROP" | "RESET" | "PROMOTE" | "MERGE" | "SHOW") {
            return None;
        }
        #[cfg(feature = "db_branching")]
        return branch::parse(trimmed, &trimmed.to_ascii_uppercase());
        #[cfg(not(feature = "db_branching"))]
        return Some(Err(
            "database branching is not built into this server (feature db_branching)".to_string(),
        ));
    }
    if !noun.eq_ignore_ascii_case("DATABASE") && !noun.eq_ignore_ascii_case("DATABASES") {
        return None;
    }
    let upper = trimmed.to_ascii_uppercase();

    let mut words = upper.split_whitespace();
    let verb = words.next()?;
    let noun = words.next()?;

    // `SHOW DATABASES`, with the plural PostgreSQL does not have and every
    // other console does. `\l` is not a statement, so this is the only
    // spelling a client can send over the wire.
    if verb == "SHOW" && (noun == "DATABASES" || noun == "DATABASE") {
        if noun == "DATABASE" {
            if words.next() == Some("ENCRYPTION") && words.next().is_none() {
                return Some(Ok(DatabaseStatement::ListEncryption));
            }
            // `SHOW DATABASE STATS` belongs to the introspection surface.
            return None;
        }
        if words.next().is_some() {
            return Some(Err("SHOW DATABASES takes no arguments".to_string()));
        }
        return Some(Ok(DatabaseStatement::List));
    }

    if noun != "DATABASE" {
        return None;
    }

    // Read the name from the original text: quoting decides its case.
    let tokens: Vec<&str> = trimmed.split_whitespace().collect();

    let fold = |token: &str| {
        if token.starts_with('"') {
            token.trim_matches('"').to_string()
        } else {
            token.to_ascii_lowercase()
        }
    };

    match verb {
        "CREATE" => {
            let (encryption, trimmed, upper) = match encryption_clause(trimmed) {
                Some(Err(e)) => return Some(Err(e)),
                Some(Ok((uri, before))) => {
                    let upper = before.to_ascii_uppercase();
                    (Some(uri), before, upper)
                }
                None => (None, trimmed.to_string(), upper),
            };
            // `ENCODING='UTF8'` is three words, as `ENCODING = 'UTF8'` is.
            let (trimmed, upper) = (spaced_equals(&trimmed), spaced_equals(&upper));
            let tokens: Vec<&str> = trimmed.split_whitespace().collect();
            let if_not_exists = upper.contains("IF NOT EXISTS");
            let index = if if_not_exists { 5 } else { 2 };
            let Some(name) = tokens.get(index).map(|t| fold(t)) else {
                return Some(Err("CREATE DATABASE names no database".to_string()));
            };
            // `[WITH] OWNER [=] role`, read out of the options before the
            // rest are looked at.
            let mut tokens = tokens;
            let mut words_owned: Vec<String> = upper.split_whitespace().map(str::to_string).collect();
            let mut owner: Option<String> = None;
            if let Some(at) = words_owned.iter().skip(index + 1).position(|w| w == "OWNER").map(|p| p + index + 1) {
                let mut end = at + 1;
                if words_owned.get(end).map(String::as_str) == Some("=") {
                    end += 1;
                }
                let Some(role) = tokens.get(end).map(|t| fold(t)) else {
                    return Some(Err("CREATE DATABASE … OWNER names no role".to_string()));
                };
                owner = Some(role);
                let start = if at > index + 1 && words_owned[at - 1] == "WITH" { at - 1 } else { at };
                tokens.drain(start..=end);
                words_owned.drain(start..=end);
            }
            if let Err(e) = drop_true_options(&mut tokens, &mut words_owned, index + 1) {
                return Some(Err(e));
            }
            // `TEMPLATE db` is a copy: a branch of `db`. `template0` and
            // `template1` are PostgreSQL's empty templates, a plain create.
            #[cfg(feature = "db_branching")]
            {
                let words: Vec<&str> = words_owned.iter().map(String::as_str).collect();
                if let Some(template) = branch::template_of(
                    words.get(index + 1..).unwrap_or(&[]),
                    tokens.get(index + 1..).unwrap_or(&[]),
                ) {
                    return Some(match template {
                        Err(e) => Err(e),
                        Ok(None) => Ok(DatabaseStatement::Create {
                            name,
                            if_not_exists,
                            owner,
                            encryption,
                        }),
                        Ok(Some(_)) if encryption.is_some() => {
                            Err("CREATE DATABASE … TEMPLATE … ENCRYPTION is not supported".to_string())
                        }
                        Ok(Some(_)) if owner.is_some() => {
                            Err("CREATE DATABASE … OWNER … TEMPLATE is not supported; use CREATE BRANCH".to_string())
                        }
                        Ok(Some(from)) if !if_not_exists => Ok(DatabaseStatement::CreateBranch {
                            name,
                            from: Some(from),
                            options: branch::BranchOptions::default(),
                            template: true,
                        }),
                        Ok(Some(_)) => Err(
                            "CREATE DATABASE IF NOT EXISTS … TEMPLATE is not supported; use CREATE BRANCH".to_string(),
                        ),
                    });
                }
            }
            // Nothing is accepted and ignored: saying so beats creating a
            // database that is not what was asked for.
            if tokens.len() > index + 1 {
                return Some(Err(format!(
                    "CREATE DATABASE does not take this option here: {:?}",
                    tokens[index + 1]
                )));
            }
            Some(Ok(DatabaseStatement::Create {
                name,
                if_not_exists,
                owner,
                encryption,
            }))
        }
        "ALTER" => {
            // `ALTER DATABASE name ENCRYPTION …`; every other ALTER DATABASE
            // is the executor's.
            let words: Vec<&str> = upper.split_whitespace().collect();
            if words.get(3) == Some(&"ALTER") && words.get(4) == Some(&"ROLE") && words.get(6) == Some(&"PASSWORD") {
                let name = fold(tokens.get(2)?);
                let role = fold(tokens.get(5)?);
                let at = trimmed.find('\'')?;
                let Some((password, rest)) = quoted_literal(&trimmed[at..]) else {
                    return Some(Err("ALTER DATABASE … ALTER ROLE … PASSWORD takes a quoted password".to_string()));
                };
                if !rest.trim().is_empty() {
                    return Some(Err("ALTER DATABASE … ALTER ROLE … PASSWORD '…' takes nothing after it".to_string()));
                }
                return Some(Ok(DatabaseStatement::AlterRolePassword { name, role, password }));
            }
            if words.get(3) != Some(&"ENCRYPTION") {
                return None;
            }
            let name = fold(tokens.get(2)?);
            let to = match words.get(4..) {
                Some(["NONE"]) => EncryptionChange::None,
                Some(["ROTATE"]) => EncryptionChange::Rotate,
                Some(["REOPEN"]) => EncryptionChange::Reopen,
                Some(["KEY", ..]) => match encryption_clause(trimmed) {
                    Some(Ok((uri, _))) => EncryptionChange::Key(uri),
                    Some(Err(e)) => return Some(Err(e)),
                    None => return Some(Err("ENCRYPTION KEY takes the provider URI".to_string())),
                },
                _ => return Some(Err("ALTER DATABASE … ENCRYPTION takes KEY 'provider-uri', NONE, ROTATE or REOPEN".to_string())),
            };
            Some(Ok(DatabaseStatement::AlterEncryption { name, to }))
        }
        "DROP" => {
            let if_exists = upper.contains("IF EXISTS");
            let index = if if_exists { 4 } else { 2 };
            let Some(name) = tokens.get(index).map(|t| fold(t)) else {
                return Some(Err("DROP DATABASE names no database".to_string()));
            };
            // `[WITH] (FORCE)`, PostgreSQL's one option. Anything else after
            // the name is refused: it was passed over, FORCE with it.
            let rest: String = tokens.get(index + 1..).unwrap_or_default().concat().to_ascii_uppercase();
            let options = rest.strip_prefix("WITH").unwrap_or(&rest);
            let force = match options.strip_prefix('(').and_then(|o| o.strip_suffix(')')) {
                None if rest.is_empty() => false,
                Some(list) if !list.is_empty() => match list.split(',').find(|o| *o != "FORCE") {
                    None => true,
                    Some(other) => {
                        return Some(Err(format!("unrecognized DROP DATABASE option \"{}\"", other.to_ascii_lowercase())));
                    }
                },
                _ => return Some(Err("DROP DATABASE takes a name and WITH (FORCE)".to_string())),
            };
            Some(Ok(DatabaseStatement::Drop { name, if_exists, force }))
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Opening a database scans its (empty) table catalogue, and the scan path
    /// reads the worker count from a process-wide `OnceLock` that only the real
    /// binary sets. Unset, it panics — so any test that opens a database has to
    /// set it first.
    fn init_globals() {
        let _ = crate::MAX_PERMITS_THREADS.set(4);
        let _ = crate::BATCH_SIZE.set(10_000);
    }

    #[test]
    fn a_name_that_would_escape_the_root_is_refused() {
        for name in ["../etc", "a/b", ".", "..", "a b", "a.b"] {
            assert!(
                validate_name(name).is_err(),
                "{:?} should not be a database name",
                name
            );
        }
    }

    #[test]
    fn ordinary_names_are_accepted() {
        for name in ["postgres", "app_prod", "_internal", "db2"] {
            validate_name(name).unwrap_or_else(|e| panic!("{:?}: {}", name, e));
        }
    }

    #[test]
    fn an_unquoted_name_folds_and_a_quoted_one_does_not() {
        assert_eq!(
            parse_database_statement("CREATE DATABASE Analytics")
                .unwrap()
                .unwrap(),
            DatabaseStatement::Create {
                name: "analytics".to_string(),
                if_not_exists: false,
                owner: None,
                encryption: None
            }
        );
        assert_eq!(
            parse_database_statement("CREATE DATABASE \"Analytics\"")
                .unwrap()
                .unwrap(),
            DatabaseStatement::Create {
                name: "Analytics".to_string(),
                if_not_exists: false,
                owner: None,
                encryption: None
            }
        );
    }

    #[test]
    fn if_exists_shifts_the_name() {
        assert_eq!(
            parse_database_statement("DROP DATABASE IF EXISTS staging")
                .unwrap()
                .unwrap(),
            DatabaseStatement::Drop {
                name: "staging".to_string(),
                if_exists: true,
                force: false,
            }
        );
        for (sql, want) in [
            ("DROP DATABASE staging", Some(false)),
            ("DROP DATABASE staging WITH (FORCE)", Some(true)),
            ("drop database staging with(force);", Some(true)),
            ("DROP DATABASE IF EXISTS staging ( force )", Some(true)),
            ("DROP DATABASE staging WITH", None),
            ("DROP DATABASE staging WITH ()", None),
            ("DROP DATABASE staging WITH (QUICK)", None),
            ("DROP DATABASE staging CASCADE", None),
        ] {
            let got = match parse_database_statement(sql) {
                Some(Ok(DatabaseStatement::Drop { name, force, .. })) if name == "staging" => Some(force),
                Some(Err(_)) => None,
                other => panic!("{sql}: {other:?}"),
            };
            assert_eq!(got, want, "{sql}");
        }
        assert_eq!(
            parse_database_statement("/* a */ CREATE/* b */DATABASE -- c\n IF NOT EXISTS staging /* d */"),
            parse_database_statement("CREATE DATABASE IF NOT EXISTS staging")
        );
        assert!(parse_database_statement("CREATE /* DATABASE */ TABLE t (a int)").is_none());
        assert_eq!(
            parse_database_statement("CREATE DATABASE IF NOT EXISTS staging")
                .unwrap()
                .unwrap(),
            DatabaseStatement::Create {
                name: "staging".to_string(),
                if_not_exists: true,
                owner: None,
                encryption: None
            }
        );
    }

    #[test]
    fn unsupported_options_are_reported_rather_than_ignored() {
        // OWNER is taken (the roles work), and a value every database has.
        for sql in [
            "CREATE DATABASE x WITH ENCODING 'LATIN1'",
            "CREATE DATABASE x ENCODING='SQL_ASCII'",
            "CREATE DATABASE x TABLESPACE fast",
            "CREATE DATABASE x CONNECTION LIMIT 5",
            "CREATE DATABASE x IS_TEMPLATE true",
            "CREATE DATABASE x LC_COLLATE 'de_DE.UTF-8'",
            "CREATE DATABASE x ENCODING",
            "CREATE DATABASE x OID 5",
        ] {
            assert!(parse_database_statement(sql).unwrap().is_err(), "{sql}");
        }
    }

    /// Catches the option a tool's dialog always sends refused though it
    /// asks for what every database is.
    #[test]
    fn options_that_are_already_true_are_taken() {
        let made = |owner: Option<&str>| {
            Some(Ok(DatabaseStatement::Create {
                name: "x".into(),
                if_not_exists: false,
                owner: owner.map(str::to_string),
                encryption: None,
            }))
        };
        for sql in [
            "CREATE DATABASE x ENCODING = 'UTF8'",
            "CREATE DATABASE x encoding='utf-8'",
            "CREATE DATABASE x WITH ENCODING 'UTF8' TEMPLATE = template0",
            "CREATE DATABASE x TEMPLATE template0 ENCODING DEFAULT",
        ] {
            assert_eq!(parse_database_statement(sql), made(None), "{sql}");
        }
        assert_eq!(
            parse_database_statement(
                "CREATE DATABASE x\n    WITH\n    OWNER = bob\n    ENCODING = 'UTF8'\n    TABLESPACE = pg_default\n    \
                 CONNECTION LIMIT = -1\n    IS_TEMPLATE = False;"
            ),
            made(Some("bob"))
        );
    }

    #[test]
    fn encryption_statements_parse_and_everything_else_is_left_alone() {
        let p = |sql: &str| parse_database_statement(sql).expect("claimed").expect("parses");
        assert_eq!(
            p("CREATE DATABASE shop OWNER shop_admin ENCRYPTION KEY 'kms+https://k/v1?key=a&token-env=T'"),
            DatabaseStatement::Create {
                name: "shop".into(),
                if_not_exists: false,
                owner: Some("shop_admin".into()),
                encryption: Some("kms+https://k/v1?key=a&token-env=T".into()),
            }
        );
        assert_eq!(
            p("CREATE DATABASE \"Shop\" ENCRYPTION KEY 'file:/it''s'"),
            DatabaseStatement::Create { name: "Shop".into(), if_not_exists: false, owner: None, encryption: Some("file:/it's".into()) }
        );
        assert_eq!(
            p("ALTER DATABASE shop ENCRYPTION KEY 'file:/k'"),
            DatabaseStatement::AlterEncryption { name: "shop".into(), to: EncryptionChange::Key("file:/k".into()) }
        );
        assert_eq!(p("alter database shop encryption none;"), DatabaseStatement::AlterEncryption { name: "shop".into(), to: EncryptionChange::None });
        assert_eq!(p("ALTER DATABASE shop ENCRYPTION ROTATE"), DatabaseStatement::AlterEncryption { name: "shop".into(), to: EncryptionChange::Rotate });
        assert_eq!(p("ALTER DATABASE shop ENCRYPTION REOPEN"), DatabaseStatement::AlterEncryption { name: "shop".into(), to: EncryptionChange::Reopen });
        assert_eq!(p("SHOW DATABASE ENCRYPTION"), DatabaseStatement::ListEncryption);
        assert_eq!(
            p("ALTER DATABASE shop ALTER ROLE shop_admin PASSWORD 'SCRAM-SHA-256$x'"),
            DatabaseStatement::AlterRolePassword { name: "shop".into(), role: "shop_admin".into(), password: "SCRAM-SHA-256$x".into() }
        );
        assert!(parse_database_statement("ALTER DATABASE shop ENCRYPTION KEY file").unwrap().is_err());
        assert!(parse_database_statement("ALTER DATABASE shop ENCRYPTION SIDEWAYS").unwrap().is_err());
        assert!(parse_database_statement("CREATE DATABASE shop ENCRYPTION KEY 'x' junk").unwrap().is_err());
        // A database named for the clause's words is still a plain create.
        assert_eq!(
            p("CREATE DATABASE encryption"),
            DatabaseStatement::Create { name: "encryption".into(), if_not_exists: false, owner: None, encryption: None }
        );
        // Every other ALTER DATABASE, and SHOW DATABASE STATS, are not ours.
        assert!(parse_database_statement("ALTER DATABASE shop SET search_path = public").is_none());
        assert!(parse_database_statement("SHOW DATABASE STATS").is_none());
    }

    #[test]
    fn other_statements_are_not_claimed() {
        for sql in [
            "SELECT 1",
            "CREATE TABLE t (id INT)",
            "DROP TABLE t",
            "CREATE USER bob",
        ] {
            assert!(parse_database_statement(sql).is_none(), "claimed {:?}", sql);
        }
    }

    #[tokio::test]
    async fn an_in_memory_catalogue_creates_and_drops() {
        init_globals();
        let catalogue = DatabaseCatalog::open(None, DEFAULT_DATABASE_NAME)
            .await
            .unwrap();
        assert_eq!(catalogue.names(), vec![DEFAULT_DATABASE_NAME.to_string()]);

        catalogue.create("analytics").await.unwrap();
        assert!(catalogue.get("analytics").is_some());
        assert!(catalogue.create("analytics").await.is_err());

        catalogue
            .drop_database("analytics", DEFAULT_DATABASE_NAME)
            .await
            .unwrap();
        assert!(catalogue.get("analytics").is_none());
    }

    #[tokio::test]
    async fn the_default_database_cannot_be_dropped() {
        init_globals();
        let catalogue = DatabaseCatalog::open(None, DEFAULT_DATABASE_NAME)
            .await
            .unwrap();
        assert!(
            catalogue
                .drop_database(DEFAULT_DATABASE_NAME, "other")
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn an_attached_session_holds_a_database_open() {
        init_globals();
        let catalogue = DatabaseCatalog::open(None, DEFAULT_DATABASE_NAME)
            .await
            .unwrap();
        catalogue.create("staging").await.unwrap();

        let guard = catalogue
            .connect("staging")
            .expect("staging should be connectable");
        let err = catalogue
            .drop_database("staging", DEFAULT_DATABASE_NAME)
            .await
            .expect_err("a database with a session attached must not be dropped");
        assert!(err.contains("being accessed"), "{}", err);

        drop(guard);
        catalogue
            .drop_database("staging", DEFAULT_DATABASE_NAME)
            .await
            .expect("dropping should succeed once the session has gone");
    }

    /// A database recreated under a dropped one's name starts healthy.
    ///
    /// A data-file flush failure is recorded against the directory, and the
    /// recreated database reuses that directory's path. Remembered across the
    /// drop, it refused every commit of the new database — for files that had
    /// been unlinked — until the process restarted.
    /// Two engines on one directory would replay and truncate each other's
    /// log: the second open is refused before it reads anything, and the
    /// directory opens again once the first catalogue is gone.
    #[tokio::test]
    async fn a_second_catalogue_on_one_directory_is_refused() {
        init_globals();
        let root = tempfile::tempdir().unwrap();
        let path = root.path().to_str().unwrap();
        let first = DatabaseCatalog::open(Some(path), DEFAULT_DATABASE_NAME).await.unwrap();
        let wal = root.path().join(crate::core::wal::DEFAULT_WAL_NAME);
        let wal_before = std::fs::metadata(&wal).map(|m| m.len()).ok();

        let refused = match DatabaseCatalog::open(Some(path), DEFAULT_DATABASE_NAME).await {
            Err(e) => e,
            Ok(_) => panic!("a second catalogue opened the same directory"),
        };
        assert!(refused.contains("already open"), "{refused}");
        assert!(refused.contains(&std::process::id().to_string()) || cfg!(windows), "{refused}");
        assert_eq!(std::fs::metadata(&wal).map(|m| m.len()).ok(), wal_before, "the refused open touched the log");

        // A backup or a branch copies the directory, never the lock.
        #[cfg(feature = "s3_backup")]
        assert!(crate::core::backup::excluded_from_copy(LOCK_FILE));

        drop(first);
        DatabaseCatalog::open(Some(path), DEFAULT_DATABASE_NAME).await.unwrap();
    }

    #[tokio::test]
    async fn a_recreated_database_does_not_inherit_a_dropped_one_s_flush_failure() {
        use crate::core::storage_providers::file_sync::{
            LocalStorageProvider, directory_flush_failure, record_directory_failure,
        };
        use crate::core::storage_providers::traits::StorageIO;

        init_globals();
        let root = tempfile::tempdir().unwrap();
        let catalogue =
            DatabaseCatalog::open(Some(root.path().to_str().unwrap()), DEFAULT_DATABASE_NAME)
                .await
                .unwrap();
        catalogue.create("reused").await.unwrap();
        let dir = root.path().join("reused").to_string_lossy().to_string();

        record_directory_failure(&dir, "injected fdatasync failure".to_string());
        assert!(directory_flush_failure(&dir).is_some());

        catalogue
            .drop_database("reused", DEFAULT_DATABASE_NAME)
            .await
            .unwrap();
        catalogue.create("reused").await.unwrap();

        assert_eq!(directory_flush_failure(&dir), None);
        let provider = LocalStorageProvider::new(&dir, Some("fresh.db")).await;
        let txn = provider.begin_txn();
        let (_, token) = provider.append_data_txn(txn, b"row").await;
        provider
            .commit_durable(token)
            .await
            .expect("a commit in the recreated database was refused for the dropped one's failure");
    }

    /// The same, for a failure the dropped database records *after* the drop.
    ///
    /// The drop does not stop the database's vacuum or filter-checkpoint
    /// tasks, and once its log is out of the registry their writes take the
    /// no-log path and flush by opening the file's path — which the drop has
    /// deleted. That failed open was recorded against the directory after the
    /// drop had forgotten it, so the recreated database refused every commit
    /// for files nobody could read any more.
    #[tokio::test]
    async fn a_late_write_from_a_dropped_database_does_not_poison_its_successor() {
        use crate::core::storage_providers::file_sync::{
            LocalStorageProvider, directory_flush_failure,
        };
        use crate::core::storage_providers::traits::{StorageIO, is_poisoned};

        init_globals();
        let root = tempfile::tempdir().unwrap();
        let catalogue =
            DatabaseCatalog::open(Some(root.path().to_str().unwrap()), DEFAULT_DATABASE_NAME)
                .await
                .unwrap();
        catalogue.create("late").await.unwrap();
        let dir = root.path().join("late").to_string_lossy().to_string();

        // A maintenance task's handle on one of the database's files, opened
        // while it existed and never flushed directly.
        let survivor = LocalStorageProvider::new(&dir, Some("late_vacuum.db")).await;

        catalogue
            .drop_database("late", DEFAULT_DATABASE_NAME)
            .await
            .unwrap();
        assert!(!root.path().join("late").exists(), "the drop removes the directory");

        // Two late writes: the first finds the file gone, the second finds
        // the file already poisoned. Neither may reach the directory.
        for _ in 0..2 {
            let (_, token) = survivor
                .append_data_txn(survivor.begin_txn(), b"late")
                .await;
            // The dead file's own commits stay refused: they are not durable.
            let err = survivor
                .commit_durable(token)
                .await
                .expect_err("a write to an unlinked file was acknowledged as durable");
            assert!(is_poisoned(&err), "{err}");
        }
        assert_eq!(directory_flush_failure(&dir), None);

        catalogue.create("late").await.unwrap();
        assert_eq!(directory_flush_failure(&dir), None);
        let provider = LocalStorageProvider::new(&dir, Some("fresh.db")).await;
        let (_, token) = provider.append_data_txn(provider.begin_txn(), b"row").await;
        provider
            .commit_durable(token)
            .await
            .expect("a commit in the recreated database was refused for the dropped one's late write");
    }
}

#[cfg(test)]
mod role_seeding_tests {
    use super::*;

    /// A database is reachable from the moment it exists.
    ///
    /// `CREATE DATABASE` and `IMPORT` both seed roles through the wire layer,
    /// but the import does it *after the load finishes* — which for a real
    /// database is hours. Until then the target existed, held a growing number
    /// of tables, and refused every login, because roles are per database and
    /// it had none. An operator watching an import could not read what it had
    /// written so far, and the failure reported was "password authentication
    /// failed", which says nothing about the cause.
    ///
    /// Seeding at creation is what makes that window zero.
    #[tokio::test]
    async fn a_created_database_starts_with_the_catalogue_s_roles() {
        let catalog = DatabaseCatalog::open(None, "postgres")
            .await
            .expect("in-memory catalogue");
        let default = catalog.get("postgres").expect("the default exists");

        crate::auth::ensure_role_catalogue(
            &default,
            "operator",
            Some("s3cret"),
            crate::auth::AuthMethod::ScramSha256,
        )
        .await
        .expect("seed the default");

        let made = catalog.create("made_here").await.expect("create");

        let role = crate::auth::lookup_role(&made, "operator")
            .await
            .expect("the account that could create it can open it");
        assert!(role.can_login);
        // Copied as stored: no password was re-derived, and none had to be
        // known to carry it across.
        assert!(role.verifier.is_some(), "the verifier came across");

        // A role the default does not have is still absent, so this is a copy
        // rather than a blanket accept.
        assert!(
            crate::auth::lookup_role(&made, "someone_else")
                .await
                .is_none()
        );
    }

    /// Trust authentication keeps no catalogue, so there is nothing to carry
    /// and creation must not fail trying.
    #[tokio::test]
    async fn a_database_is_created_even_when_there_are_no_roles_to_carry() {
        let catalog = DatabaseCatalog::open(None, "postgres")
            .await
            .expect("in-memory catalogue");
        assert!(catalog.create("no_roles_here").await.is_ok());
    }
}

#[cfg(test)]
mod tenant_tests {
    use super::*;
    use crate::auth::{AuthMethod, Verifier};

    fn salt(v: &Verifier) -> Vec<u8> {
        match v {
            Verifier::Scram { salt, .. } => salt.clone(),
            other => panic!("no SCRAM verifier: {other:?}"),
        }
    }

    /// The operator's role shows one salt whatever database is named, there
    /// or not; any other role that is missing one of its own per database.
    #[tokio::test]
    async fn a_salt_does_not_say_which_databases_there_are() {
        let catalog = DatabaseCatalog::open(None, "postgres").await.expect("in-memory catalogue");
        let default = catalog.get("postgres").expect("the default database");
        crate::auth::ensure_role_catalogue(&default, "root", Some("rootpw"), AuthMethod::ScramSha256).await.expect("roles");
        let created = catalog.create("salt_tenant").await.expect("create");
        let real = crate::auth::lookup_role(&created, "root").await.expect("copied").verifier.expect("a password");
        let stand_in = catalog.stand_in_verifier("salt_missing", "root").await;
        assert_eq!(salt(&stand_in), salt(&real));
        assert_eq!(salt(&catalog.stand_in_verifier("salt_tenant", "root").await), salt(&real));
        assert!(!crate::auth::verify_password(&stand_in, "root", "rootpw"), "it lets nobody in");

        let one = salt(&catalog.stand_in_verifier("salt_missing", "ana").await);
        assert_eq!(one.len(), salt(&real).len());
        assert_eq!(one, salt(&catalog.stand_in_verifier("salt_missing", "ana").await), "the same at every attempt");
        assert_ne!(one, salt(&catalog.stand_in_verifier("salt_tenant", "ana").await));
        assert_ne!(one, salt(&catalog.stand_in_verifier("salt_missing", "bob").await));
    }

    /// A database has an identity from its CREATE, and one made again under
    /// its name another: a restore tells the two apart by it.
    #[tokio::test]
    async fn a_name_made_again_has_another_identity() {
        let root = tempfile::tempdir().unwrap();
        let catalog = DatabaseCatalog::open(root.path().to_str(), "postgres").await.expect("catalogue");
        let dir = root.path().join("again");
        let of = || super::super::identity::read(&dir).expect("readable");
        catalog.create("again").await.expect("create");
        let first = of().expect("made with the database");
        catalog.drop_database("again", "postgres").await.expect("drop");
        catalog.create("again").await.expect("create again");
        assert_ne!(of().expect("made with the database"), first);
    }

    #[tokio::test]
    async fn an_attached_session_is_counted_until_it_ends() {
        let catalog = DatabaseCatalog::open(None, "postgres").await.expect("in-memory catalogue");
        catalog.create("counted").await.expect("create");
        assert_eq!(catalog.sessions_of("counted"), 0);
        let guard = catalog.connect("counted").expect("connect");
        assert_eq!(catalog.sessions_of("counted"), 1);
        drop(guard);
        assert_eq!(catalog.sessions_of("counted"), 0);
        assert_eq!(catalog.sessions_of("no_such_database"), 0);
    }
}

#[cfg(test)]
mod loading_tests {
    use super::*;

    /// A database being imported must not accept clients.
    ///
    /// An import restores the source's keys only once every row is in, so a
    /// client writing before then writes rows nothing constrains — and the keys
    /// cannot be put back afterwards. An application recorded two page hits
    /// into a half-imported table and the source's `UNIQUE (endpoint)` could no
    /// longer be added, failing an import that had already copied a million
    /// rows.
    #[tokio::test]
    async fn a_database_being_imported_is_closed_to_clients() {
        let catalog = DatabaseCatalog::open(None, "postgres")
            .await
            .expect("in-memory catalogue");
        catalog.create("loading_db").await.expect("create");

        assert!(
            !catalog.is_loading("loading_db"),
            "not loading before it starts"
        );

        let guard = catalog.begin_loading("loading_db").expect("guard");
        assert!(catalog.is_loading("loading_db"));
        // Other databases are unaffected.
        assert!(!catalog.is_loading("postgres"));

        drop(guard);
        assert!(
            !catalog.is_loading("loading_db"),
            "the database has to reopen when the import ends"
        );
    }

    /// However the import ends — including a failure that unwinds — the
    /// database must not be left permanently shut.
    #[tokio::test]
    async fn a_failed_import_still_reopens_the_database() {
        let catalog = DatabaseCatalog::open(None, "postgres")
            .await
            .expect("in-memory catalogue");
        catalog.create("failed_db").await.expect("create");

        let result: Result<(), &str> = {
            let _guard = catalog.begin_loading("failed_db").expect("guard");
            assert!(catalog.is_loading("failed_db"));
            Err("the import failed")
        };
        assert!(result.is_err());
        assert!(
            !catalog.is_loading("failed_db"),
            "a failed import must not leave the database unreachable"
        );
    }
}
