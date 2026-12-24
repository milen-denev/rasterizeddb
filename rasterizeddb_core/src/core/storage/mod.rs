//! Multiple storage directories for one database, and the policies that decide
//! which of them a table's files are created in.
//!
//! A single-directory database is the degenerate case of this: a pool holding
//! only its own location, no backups, and the `primary` policy. Nothing here
//! changes what such a database does, which is why the whole subsystem sits
//! behind the off-by-default `storage_pools` feature.
//!
//! # The model
//!
//! A pool is an ordered list of [`StorageLocation`]s. The first is always the
//! database's own directory and cannot be removed — it holds the catalogue, the
//! transaction status log, and this pool's own configuration file, so a
//! database with no first location is not a database.
//!
//! Each location carries a [`LocationRole`]:
//!
//! * `PRIMARY` — eligible to hold a table's files. Which primary a new table
//!   lands in is what a [`PlacementPolicy`] decides.
//! * `BACKUP` — receives a mirrored copy of every write. Not eligible for
//!   placement, so a table is never *only* on a backup.
//!
//! The two roles compose rather than being alternatives: "primary + backup" is
//! one primary and one backup, and "balance across four disks, all mirrored to
//! a fifth" is four primaries and one backup. There is no separate mode switch
//! for either.
//!
//! # Policies
//!
//! * [`PlacementPolicy::Primary`] — everything in the first enabled primary.
//!   The behaviour of a database that has never been told about a second
//!   directory.
//! * [`PlacementPolicy::RoundRobin`] — the enabled primary currently holding
//!   the fewest tables, ties broken by declaration order. Implemented by
//!   counting rather than by a rotating cursor so that it survives a restart:
//!   a cursor would reset to zero and pile the next several tables into the
//!   first directory.
//! * [`PlacementPolicy::FreeSpace`] — the enabled primary with the most
//!   available bytes, scaled by the location's weight. This is the one that
//!   reacts to a disk filling up, and it is re-evaluated per `CREATE TABLE`
//!   rather than cached.
//!
//! A location whose free space is below `min_free_bytes` is skipped entirely —
//! unless every location is, in which case the least-bad one is used and a
//! warning is logged. Refusing to create the table would be the other option
//! and is worse: the operator loses a table because a *different* directory is
//! full.
//!
//! # Where a table actually is
//!
//! Placement is recorded, not recomputed. `db_storage.cfg` in the database
//! directory holds the locations, the policy, and one line per placed table.
//! Recomputing on open would be a disaster in slow motion: change the policy,
//! or add a disk, and every existing table would be looked for in a directory
//! its files are not in — reported not as an error but as an empty table.
//!
//! Tables with no line are in the database directory, which is what every table
//! written before this feature existed is, so an existing installation opens
//! unchanged.

#[cfg(all(test, feature = "kv_storage"))]
mod backend_tests;
#[cfg(feature = "kv_storage")]
pub mod kv_registry;
pub mod kv_sql;
pub mod mirror;
pub(crate) mod dropped;
mod operator_locations;
#[cfg(test)]
mod placement_tests;
pub mod relocate;
pub mod sql;
#[cfg(test)]
mod tests;

use std::collections::{HashMap, HashSet};
use std::io;
use std::path::{Path, PathBuf};

use log::{error, info, warn};
use parking_lot::{Mutex, RwLock};

/// The file, in the database directory, that records the pool.
pub const POOL_FILE: &str = "db_storage.cfg";

/// Format marker, so a later layout change is recognisable rather than
/// mis-parsed.
const POOL_FORMAT_VERSION: u32 = 1;

/// Default floor on free space before a location stops being chosen: 256 MiB.
///
/// Not zero. A directory with a few kilobytes left is technically eligible and
/// the table created there fails on its first insert, which is a worse outcome
/// than having been placed elsewhere.
pub const DEFAULT_MIN_FREE_BYTES: u64 = 256 * 1024 * 1024;

/// What a location is for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LocationRole {
    /// Holds table files. Candidates for placement come from these.
    Primary,
    /// Receives a mirrored copy of every write. Never chosen for placement.
    Backup,
}

impl LocationRole {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Primary => "primary",
            Self::Backup => "backup",
        }
    }

    pub fn parse(text: &str) -> Option<Self> {
        match text.trim().to_ascii_lowercase().as_str() {
            "primary" | "data" => Some(Self::Primary),
            "backup" | "mirror" | "replica" => Some(Self::Backup),
            _ => None,
        }
    }
}

/// How a new table's directory is chosen from the enabled primaries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PlacementPolicy {
    /// The first enabled primary, always.
    Primary,
    /// The enabled primary holding the fewest tables.
    RoundRobin,
    /// The enabled primary with the most available bytes, weighted.
    FreeSpace,
}

impl PlacementPolicy {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Primary => "primary",
            Self::RoundRobin => "round-robin",
            Self::FreeSpace => "free-space",
        }
    }

    pub fn parse(text: &str) -> Option<Self> {
        match text.trim().to_ascii_lowercase().replace('_', "-").as_str() {
            "primary" | "first" | "none" => Some(Self::Primary),
            "round-robin" | "roundrobin" | "rr" | "least-tables" => Some(Self::RoundRobin),
            "free-space" | "freespace" | "balance" | "space" | "available" => Some(Self::FreeSpace),
            _ => None,
        }
    }

    /// Every accepted spelling, for the error message a bad one produces.
    pub fn names() -> &'static str {
        "primary, round-robin, free-space"
    }
}

/// One directory in the pool.
#[derive(Debug, Clone)]
pub struct StorageLocation {
    /// Absolute, with any trailing separator trimmed. Used verbatim: a
    /// non-default database does *not* get an implicit subdirectory of its own
    /// under an added location, because guessing one would put files somewhere
    /// the operator did not name.
    pub path: String,
    pub role: LocationRole,
    /// Multiplies this location's score under `free-space`. A location with
    /// weight 2 is chosen while it has half as much free space as one with
    /// weight 1 — the knob for a fast disk that should take more than its share.
    pub weight: u32,
    /// A disabled location keeps every table already placed in it — those files
    /// stay open and readable — and takes no new ones. It is how a disk is
    /// drained before it is removed.
    pub enabled: bool,
    /// Whether the operator is known to have added it. Only ever false where
    /// customers share the server ([`operator_locations`]).
    pub confirmed: bool,
}

impl StorageLocation {
    fn root(path: String) -> Self {
        Self {
            path,
            role: LocationRole::Primary,
            weight: 1,
            enabled: true,
            confirmed: true,
        }
    }

    /// Whether files may be put here that are not here yet.
    pub fn takes_new(&self) -> bool {
        self.enabled && self.confirmed
    }
}

/// What `SHOW STORAGE LOCATIONS` reports for one location.
#[derive(Debug, Clone)]
pub struct LocationReport {
    pub location: StorageLocation,
    /// True for the database's own directory, which cannot be dropped.
    pub is_root: bool,
    pub tables: u64,
    /// Materialized partitions of partitioned tables here, counted as each
    /// table opened (docs/partitioning.md §6.1).
    pub partitions: u64,
    /// `None` when the filesystem could not be interrogated — a permission
    /// error, or a platform with no implementation here. Reported as unknown
    /// rather than as zero, which would read as "full".
    pub available_bytes: Option<u64>,
    pub total_bytes: Option<u64>,
}

/// What holds a table's files.
///
/// A placement used to be a directory and nothing else. It is now a *backend*,
/// of which a directory is one kind — which is how one database can hold a
/// file-backed table, a scratch table that lives only in memory, and a table
/// kept in an object store, side by side.
///
/// The spec is what `db_storage.cfg` stores. Anything without a recognised
/// scheme is a directory, so every file written before this existed still parses
/// as what it meant, and a Windows path is not mistaken for a scheme.
///
/// **A table that is not file-backed does not get the file-backed features.**
/// It is not in a backup, it cannot be moved between disks, it has no
/// write-ahead log, and the free-space policy does not consider it. Those
/// features are about files, and inventing an equivalent for each backend would
/// mean three half-working versions of each instead of one that works.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TableBackend {
    /// Files in a directory. The only backend before this existed.
    Directory(String),
    /// Buffers in this process. Gone when the server stops.
    Memory,
    /// Objects in a named key/value store — see `db_kv.cfg`.
    KeyValue(String),
}

/// Spec prefix for an in-memory table.
pub const MEMORY_SPEC: &str = "memory:";
/// Spec prefix for a key/value table, followed by the store's name.
pub const KV_SPEC_PREFIX: &str = "kv:";

impl TableBackend {
    /// Reads a placement spec. Anything unrecognised is a directory.
    pub fn parse(spec: &str) -> Self {
        let trimmed = spec.trim();
        if trimmed.eq_ignore_ascii_case(MEMORY_SPEC) || trimmed.eq_ignore_ascii_case("memory") {
            return TableBackend::Memory;
        }
        // Case-insensitive on the scheme but not on the store's name, which is
        // an identifier the operator chose.
        if trimmed.get(..KV_SPEC_PREFIX.len()).is_some_and(|p| p.eq_ignore_ascii_case(KV_SPEC_PREFIX)) {
            let name = trimmed[KV_SPEC_PREFIX.len()..].trim();
            if !name.is_empty() {
                return TableBackend::KeyValue(name.to_string());
            }
        }
        TableBackend::Directory(normalize(trimmed))
    }

    /// How this is written to `db_storage.cfg`.
    pub fn as_spec(&self) -> String {
        match self {
            TableBackend::Directory(path) => path.clone(),
            TableBackend::Memory => MEMORY_SPEC.to_string(),
            TableBackend::KeyValue(name) => format!("{KV_SPEC_PREFIX}{name}"),
        }
    }

    /// The directory, for the backend that has one.
    pub fn directory(&self) -> Option<&str> {
        match self {
            TableBackend::Directory(path) => Some(path),
            _ => None,
        }
    }

    /// Whether the file-backed features apply: backup, relocation, the log, and
    /// the free-space policy.
    pub fn is_file_based(&self) -> bool {
        matches!(self, TableBackend::Directory(_))
    }

    /// A short name for error messages.
    pub fn kind(&self) -> &'static str {
        match self {
            TableBackend::Directory(_) => "directory",
            TableBackend::Memory => "in-memory",
            TableBackend::KeyValue(_) => "key/value",
        }
    }
}

/// The mutable half of a pool, behind one lock.
#[derive(Debug)]
struct PoolState {
    policy: PlacementPolicy,
    min_free_bytes: u64,
    locations: Vec<StorageLocation>,
    /// Table name to location path. Absent means the database directory.
    placements: HashMap<String, String>,
    /// `(recorded, now)`: a location a restore into a new directory moved,
    /// as partition maps recorded it and where its files are now
    /// ([`repoint_restored_pool`] writes them). A map names its locations by
    /// absolute path and is never rewritten, so a partition recorded at the
    /// old path opens at the new one ([`StorageManager::partition_dir_now`]).
    /// Written only by a restore: a directory copied by hand has none, and
    /// its maps still refuse to read the original's files.
    aliases: Vec<(String, String)>,
    /// Locations of this copy that were found to be its original's: a
    /// partition recorded there is where the alias says. Written down, so that
    /// it stays so when the original is gone.
    originals: HashSet<String>,
    /// Locations not used at all until the operator confirms them
    /// ([`operator_locations`]).
    held_locations: Vec<StorageLocation>,
    /// Table name to location path, for the tables that wait for that too.
    held_tables: HashMap<String, String>,
    /// Tables that waited when this server opened the database and no longer
    /// do: they open with its next start.
    unopened: HashSet<String>,
}

impl PoolState {
    fn new(locations: Vec<StorageLocation>) -> Self {
        Self {
            policy: PlacementPolicy::Primary,
            min_free_bytes: DEFAULT_MIN_FREE_BYTES,
            locations,
            placements: HashMap::new(),
            aliases: Vec::new(),
            originals: HashSet::new(),
            held_locations: Vec::new(),
            held_tables: HashMap::new(),
            unopened: HashSet::new(),
        }
    }

    /// Places the waiting tables whose location is one of the pool's now.
    /// Returns whether there were any.
    fn open_what_has_its_location(&mut self) -> bool {
        let before = self.held_tables.len();
        let (locations, placements) = (&self.locations, &mut self.placements);
        self.held_tables.retain(|table, at| {
            if !locations.iter().any(|l| l.path == *at) {
                return true;
            }
            placements.insert(table.clone(), at.clone());
            false
        });
        self.held_tables.len() != before
    }
}

/// A database's storage pool.
///
/// Always present on a [`crate::core::database::Database`] and inert for an
/// in-memory one, so the placement call sites need no branch of their own —
/// the same shape replication uses.
#[derive(Debug)]
pub struct StorageManager {
    /// The database directory, or `None` when the database is in memory. An
    /// in-memory database has no pool and every method here is a no-op for it.
    root: Option<String>,
    state: RwLock<PoolState>,
    /// Held across the whole of [`StorageManager::persist`] — render, write,
    /// rename — so only one of them is ever in flight.
    ///
    /// Separate from `state`, and not a substitute for it: `persist` only
    /// *reads* the state, so serialising it through the write lock would block
    /// every reader for the duration of a write and an fsync.
    writing: Mutex<()>,
    /// Materialized partitions per location, per partitioned table (by
    /// uid): what the partition dealer balances on (docs/partitioning.md
    /// §6.1). Kept beside `state`, not in it, so reloading the pool file
    /// never forgets them; replaced whole per table as it opens, so a count
    /// cannot drift past a restart. Balance only: the guards that protect a
    /// location's files read its directory instead
    /// ([`StorageManager::partition_files_in`]).
    partitions: Mutex<HashMap<u64, HashMap<String, u64>>>,
    /// The tables the pool file named when the database was opened that its
    /// catalogue does not have ([`StorageManager::note_catalogue`]).
    lines_only: Mutex<HashSet<String>>,
    /// Whether customers share this server (a tenancy policy), so that the
    /// pool file alone vouches for no location.
    guarded: bool,
}

impl StorageManager {
    /// A pool that does nothing, for an in-memory database.
    pub fn inert() -> Self {
        Self {
            root: None,
            writing: Mutex::new(()),
            partitions: Mutex::new(HashMap::new()),
            lines_only: Mutex::new(HashSet::new()),
            guarded: false,
            state: RwLock::new(PoolState::new(Vec::new())),
        }
    }

    /// Opens the pool for the database at `root`, reading `db_storage.cfg` if
    /// there is one.
    ///
    /// A configuration that cannot be read is logged and treated as absent,
    /// which degrades to a single-directory database — every table then
    /// resolves to the root, and any table that is genuinely elsewhere reads as
    /// missing. That is loud in a way silently inventing placements is not.
    ///
    /// Panics where [`StorageManager::try_open`] errs, as a fatal startup path.
    pub fn open(root: &str) -> Self {
        Self::try_open(root).unwrap_or_else(|e| panic!("{e}"))
    }

    /// [`StorageManager::open`], refusing with an error rather than a panic
    /// when a location's log cannot be replayed. A log this call installed for
    /// another location is uninstalled again on that error: nothing will use
    /// it, and a registered log makes the next open skip that recovery.
    pub fn try_open(root: &str) -> Result<Self, String> {
        Self::try_open_as(root, crate::core::policy_hooks::installed())
    }

    fn try_open_as(root: &str, guarded: bool) -> Result<Self, String> {
        let root = normalize(root);
        let manager = Self {
            root: Some(root.clone()),
            writing: Mutex::new(()),
            partitions: Mutex::new(HashMap::new()),
            lines_only: Mutex::new(HashSet::new()),
            guarded,
            state: RwLock::new(PoolState::new(vec![StorageLocation::root(root.clone())])),
        };

        let path = Path::new(&root).join(POOL_FILE);
        match std::fs::read_to_string(&path) {
            Ok(text) => {
                // A copy is adopted or refused before anything resolves a
                // table through it (`adopt_copied_pool`).
                let text = match adopt_copied_pool(&text, &root, &path)? {
                    Some(rewritten) => rewritten,
                    None => text,
                };
                warn_if_written_elsewhere(&text, &root, &path);
                let mut state = manager.state.write();
                let mut left_out = parse_pool(&text, &root, &mut state, guarded).unwrap_or_else(|e| {
                    error!(
                        "{} is not a storage pool configuration ({}); \
                         treating this database as single-directory",
                        path.display(),
                        e
                    );
                    *state = PoolState::new(vec![StorageLocation::root(root.clone())]);
                    false
                });
                let outside: Vec<String> = state.locations.iter().skip(1).map(|l| l.path.clone()).collect();
                for path in outside {
                    if let Some(name) = name_in_use(&path) {
                        rename_location(&mut state, &root, &path, &name);
                        // The backup finds a location's log by the name the
                        // file has.
                        left_out = true;
                    }
                }
                if guarded && operator_locations::settle(&mut state, &root) {
                    left_out = true;
                }
                // The operator's own: what waited opens with its location.
                if !guarded || operator_locations::beside(&root).is_none() {
                    left_out |= state.open_what_has_its_location();
                }
                drop(state);
                // The backup and the branch copy read the file themselves
                // ([`data_locations`]), so a line not followed here is taken
                // out of it before they do.
                if left_out {
                    keep_as_read(&path, &text);
                    manager.persist();
                }
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => error!("could not read {}: {}", path.display(), e),
        }

        let unlogged: Vec<String> = manager
            .all_paths()
            .into_iter()
            .skip(1)
            .filter(|path| crate::core::wal::wal_for(path).is_none())
            .collect();
        if let Err(e) = manager.prepare_locations() {
            for path in &unlogged {
                let _ = crate::core::wal::remove_for(path);
            }
            return Err(e);
        }
        Ok(manager)
    }

    /// Whether this pool can place anything anywhere but the root.
    pub fn is_active(&self) -> bool {
        let state = self.state.read();
        state.locations.len() > 1
    }

    pub fn root(&self) -> Option<&str> {
        self.root.as_deref()
    }

    /// What `path` is for, or `None` when it is not a location of this pool.
    pub fn role_of(&self, path: &str) -> Option<LocationRole> {
        let path = normalize(path);
        self.state
            .read()
            .locations
            .iter()
            .find(|l| l.path == path)
            .map(|l| l.role)
    }

    /// `path` as this pool names the directory: a location's own spelling of
    /// it, when `path` is one of them reached another way (a link, a bind
    /// mount). Everything here compares names, so a statement's path goes
    /// through this first.
    pub fn as_named(&self, path: &str) -> String {
        let path = normalize(path);
        let state = self.state.read();
        let mut names = state.locations.iter().chain(&state.held_locations).map(|l| &l.path);
        if names.clone().any(|at| *at == path) {
            return path;
        }
        names.find(|at| operator_locations::same(at, &path)).cloned().unwrap_or(path)
    }

    /// Whether `path` is enabled. `None` when it is not a location at all.
    pub fn is_enabled(&self, path: &str) -> Option<bool> {
        let path = normalize(path);
        self.state
            .read()
            .locations
            .iter()
            .find(|l| l.path == path)
            .map(|l| l.enabled)
    }

    pub fn policy(&self) -> PlacementPolicy {
        self.state.read().policy
    }

    pub fn min_free_bytes(&self) -> u64 {
        self.state.read().min_free_bytes
    }

    /// Creates every location's directory and gives it a write-ahead log.
    ///
    /// The log matters more than it looks. Every file this engine writes takes
    /// its durability from `wal_for(<its directory>)`, so a table in a
    /// directory with no log falls back to an `fsync` per append — correct, and
    /// roughly an order of magnitude slower than the group commit the root
    /// enjoys. Recovery runs here too, for the same reason it runs for the
    /// root: a log on disk means writes that may not have reached their files.
    ///
    /// A location whose log recovery refuses fails the whole call; see
    /// [`recover_location`] for why carrying on without it is not an option.
    fn prepare_locations(&self) -> Result<(), String> {
        let extra: Vec<String> = {
            let state = self.state.read();
            state
                .locations
                .iter()
                .skip(1)
                .map(|location| location.path.clone())
                .collect()
        };

        for path in extra {
            if let Err(e) = std::fs::create_dir_all(&path) {
                error!("storage location {} is unusable: {}", path, e);
                continue;
            }
            recover_location(&path)?;
        }
        Ok(())
    }

    /// Every directory this pool writes into, root first.
    ///
    /// What `Database::sync_durable` walks: a commit that touched a table on a
    /// second disk is not durable until *that* disk's log is flushed, and the
    /// root's log knows nothing about it.
    pub fn all_paths(&self) -> Vec<String> {
        self.state
            .read()
            .locations
            .iter()
            .map(|l| l.path.clone())
            .collect()
    }

    /// The enabled backup locations, which every write is mirrored to.
    pub fn mirrors(&self) -> Vec<String> {
        self.state
            .read()
            .locations
            .iter()
            .filter(|l| l.takes_new() && l.role == LocationRole::Backup)
            .map(|l| l.path.clone())
            .collect()
    }

    /// Whether `table_name` stays closed until the operator confirms the
    /// location it is recorded in, or until the start after that.
    pub fn is_waiting(&self, table_name: &str) -> bool {
        let state = self.state.read();
        state.held_tables.contains_key(table_name) || state.unopened.contains(table_name)
    }

    /// Whether a table may be put in `path`, as far as the operator's word
    /// goes: false for a location that waits for it.
    pub fn takes_tables(&self, path: &str) -> bool {
        let path = normalize(path);
        !self.unconfirmed().iter().any(|l| l.path == path)
    }

    /// The locations the operator is not known to have added, whether what
    /// the database has there is served or not.
    pub fn unconfirmed(&self) -> Vec<StorageLocation> {
        let state = self.state.read();
        state.locations.iter().filter(|l| !l.confirmed).chain(&state.held_locations).cloned().collect()
    }

    /// The other database of this server that keeps a table of this name in
    /// the location `dir`, whose files a table moved there would take the
    /// place of; `None` when none does.
    ///
    /// Where customers share the server a location that takes tables is one
    /// database's alone, whatever another's file says.
    pub fn kept_by_another(&self, dir: &str, table: &str) -> Option<String> {
        if self.guarded {
            return None;
        }
        operator_locations::keeper(self.root.as_deref()?, dir, table)
    }

    /// Why no partition file in the location `dir` may be deleted for being
    /// unknown to this database, or `None`.
    pub fn not_reaped(&self, dir: &str) -> Option<String> {
        if !self.takes_tables(dir) {
            return Some("nothing says that the operator added that storage location".to_string());
        }
        operator_locations::shared(self.root.as_deref()?, dir)
    }

    /// Where `table_name`'s files are, or `None` for the database directory.
    ///
    /// Directory placements only. A table on another backend has no directory,
    /// and handing its spec back here would have every caller that treats this
    /// as a path build one out of `kv:main`.
    pub fn location_of(&self, table_name: &str) -> Option<String> {
        self.backend_of(table_name)?.directory().map(str::to_string)
    }

    /// What holds `table_name`, or `None` when nothing is recorded — which
    /// means the database directory.
    pub fn backend_of(&self, table_name: &str) -> Option<TableBackend> {
        self.state
            .read()
            .placements
            .get(table_name)
            .map(|spec| TableBackend::parse(spec))
    }

    /// The recorded spec verbatim, for the paths that carry it around rather
    /// than act on it.
    pub fn spec_of(&self, table_name: &str) -> Option<String> {
        self.state.read().placements.get(table_name).cloned()
    }

    /// Records a backend for a table without consulting the policy.
    ///
    /// The counterpart of [`StorageManager::pin`] for the backends that are not
    /// directories. A key/value store's name is not validated here — the pool
    /// does not own `db_kv.cfg` — so the caller checks it exists first, or the
    /// table opens against a store that is not configured.
    pub fn pin_backend(&self, table_name: &str, backend: &TableBackend) -> Result<(), String> {
        if let TableBackend::Directory(path) = backend {
            return self.pin(table_name, path);
        }
        if self.root.is_none() {
            return Err("this database is in memory".to_string());
        }
        refuse_unrecordable(table_name)?;
        self.state
            .write()
            .placements
            .insert(table_name.to_string(), backend.as_spec());
        self.persist();
        Ok(())
    }

    /// Decides where a table about to be created goes, records it, and returns
    /// the directory.
    ///
    /// Recording happens here rather than after the files are written, because
    /// a crash between the two must leave the *placement* pointing at the
    /// directory the half-written files are in. The other order strands them:
    /// the table would be looked for in a directory it was never created in.
    pub fn place(&self, table_name: &str) -> Option<String> {
        let root = self.root.as_deref()?;
        // No line of the file can hold such a name, so its table goes where a
        // table with no line is looked for.
        if refuse_unrecordable(table_name).is_err() {
            return Some(root.to_string());
        }

        let chosen = {
            let mut state = self.state.write();
            if let Some(existing) = state.placements.get(table_name) {
                // A table already pinned to another backend has no directory to
                // report, and choosing one for it would overwrite the pin.
                return TableBackend::parse(existing)
                    .directory()
                    .map(str::to_string);
            }
            let chosen = choose(&state, root, &self.partition_totals());
            // Recorded even when it is the database's own directory. The
            // alternative — recording only the exceptions — makes the map an
            // undercount of the root, and `round-robin` reads those counts: the
            // root would look permanently empty and take every table.
            state
                .placements
                .insert(table_name.to_string(), chosen.clone());
            chosen
        };

        self.persist();
        info!("table {} placed in {}", table_name, chosen);
        Some(chosen)
    }

    /// Pins a table to `path` without consulting the policy.
    ///
    /// Only records the intent — it does not move files. Used by `STORAGE MOVE
    /// TABLE`, which moves them first and flips this last, and by
    /// `STORAGE PLACE TABLE`, whose whole point is to be applied before the
    /// table exists.
    pub fn pin(&self, table_name: &str, path: &str) -> Result<(), String> {
        let root = self.root.as_deref().ok_or("this database is in memory")?;
        refuse_unrecordable(table_name)?;
        let path = normalize(path);

        {
            let mut state = self.state.write();
            if !state.locations.iter().any(|l| l.path == path) {
                return Err(format!(
                    "{} is not a storage location of this database",
                    path
                ));
            }
            // The root is recorded like any other location — see `place`.
            let _ = root;
            state.placements.insert(table_name.to_string(), path);
        }

        self.persist();
        Ok(())
    }

    /// Drops a table's placement, after its files are gone.
    pub fn forget(&self, table_name: &str) {
        let removed = {
            let mut state = self.state.write();
            state.unopened.remove(table_name);
            let held = state.held_tables.remove(table_name).is_some();
            state.placements.remove(table_name).is_some() || held
        };
        if removed {
            self.persist();
        }
    }

    /// Drops every placement whose table `stale` names, persisting once.
    /// Returns how many went.
    pub fn forget_where(&self, stale: impl Fn(&str) -> bool) -> usize {
        let removed = {
            let mut state = self.state.write();
            let before = state.placements.len() + state.held_tables.len();
            state.placements.retain(|table, _| !stale(table));
            state.held_tables.retain(|table, _| !stale(table));
            state.unopened.retain(|table| !stale(table));
            before - state.placements.len() - state.held_tables.len()
        };
        if removed > 0 {
            self.persist();
        }
        removed
    }

    /// Told the tables of the database's catalogue as it opens: a line of the
    /// pool file for any other is no claim to the files it names, which may
    /// be another database's ([`operator_locations::refusal`]).
    pub(crate) fn note_catalogue(&self, tables: &HashSet<&str>) {
        let lines_only = {
            let state = self.state.read();
            let named = state.placements.keys().chain(state.held_tables.keys());
            named.filter(|table| !tables.contains(table.as_str())).cloned().collect()
        };
        *self.lines_only.lock() = lines_only;
    }

    /// Whether `table` was in the pool file and not in the catalogue when the
    /// database was opened. It may have been created since.
    pub(crate) fn was_a_line_only(&self, table: &str) -> bool {
        self.lines_only.lock().contains(table)
    }

    /// Carries a placement across a rename. A renamed table does not move.
    pub fn rename(&self, old_name: &str, new_name: &str) {
        let moved = {
            let mut state = self.state.write();
            match state.placements.remove(old_name) {
                Some(path) => {
                    state.placements.insert(new_name.to_string(), path);
                    true
                }
                None => false,
            }
        };
        if moved {
            self.persist();
        }
    }

    // -- configuration ----------------------------------------------------

    pub fn add_location(
        &self,
        path: &str,
        role: LocationRole,
        weight: u32,
        enabled: bool,
    ) -> Result<String, String> {
        let root = self.root.as_deref().ok_or("this database is in memory")?;
        let path = normalize(path);

        if path.is_empty() {
            return Err("a storage location needs a path".to_string());
        }
        if path.chars().any(char::is_control) {
            return Err("a storage location's path cannot hold a control character".to_string());
        }
        if !Path::new(&path).is_absolute() {
            return Err(format!(
                "{} is relative; a storage location must be an absolute path, \
                 since the server's working directory is not part of its configuration",
                path
            ));
        }
        if weight == 0 {
            return Err(
                "weight must be at least 1; use DISABLE to take a location out".to_string(),
            );
        }
        if role == LocationRole::Backup {
            self.takes_a_mirror()?;
        }
        // The name another database here has the directory under: its log is
        // found by the name, and two of them would write one file.
        let path = name_in_use(&path).unwrap_or(path);
        if operator_locations::same(&path, root) {
            return Err(format!(
                "{} is this database's own directory and is always in the pool",
                path
            ));
        }

        // Nesting is refused rather than merely discouraged: a location inside
        // another means one directory's backup lives on the same filesystem as
        // the data, and a `DROP` sweep of the outer one takes the inner with it.
        {
            let state = self.state.read();
            // One directory under two names would be two locations with one
            // set of files: a table moved from one to the other was emptied.
            if state.held_locations.iter().any(|l| operator_locations::same(&l.path, &path)) {
                return Err(format!("{path} is a storage location that waits to be confirmed"));
            }
            if let Some(clash) = state.locations.iter().find(|l| operator_locations::same(&l.path, &path)) {
                return Err(if clash.path == path {
                    format!("{} is already a storage location ({})", clash.path, clash.role.as_str())
                } else {
                    format!(
                        "{path} is the same directory as {}, which is already a storage location ({})",
                        clash.path,
                        clash.role.as_str()
                    )
                });
            }
            if let Some(clash) = state.locations.iter().find(|l| operator_locations::overlap(&l.path, &path)) {
                return Err(format!(
                    "{} overlaps the existing storage location {}",
                    path, clash.path
                ));
            }
        }

        // The partition maps of a copy name the original's directory, and an
        // alias says where those files are here. With the directory itself in
        // the pool they would be looked for in it.
        if let Some((from, to)) = self
            .state
            .read()
            .aliases
            .iter()
            .find(|(from, _)| same_directory(from, &path))
        {
            return Err(format!(
                "{path} cannot be a storage location of this database: its partitions were recorded in {from} before it \
                 was restored or branched from another database, and are in {to} now. Name another directory"
            ));
        }
        if self.guarded {
            let foreign = match whose(root, &path, role) {
                Whose::Another => true,
                // Named for the first time: only an empty directory, or one
                // that a table of this database is recorded in, is its.
                Whose::Unknown => !self.state.read().held_tables.values().any(|at| *at == path),
                Whose::Free => false,
            };
            if foreign || Path::new(&path).components().any(|c| matches!(c, std::path::Component::ParentDir)) {
                return Err(format!("{path} is another database's directory, or holds this one's"));
            }
            if let Some(why) = operator_locations::refusal(root, &path, true) {
                return Err(why);
            }
        }

        // The files a dropped database had there go first: a table created
        // meanwhile could have the name of one. Asked only in a server that
        // is open, which has finished with those it could at its start.
        if crate::core::database::catalog::open_at(root).is_some() {
            let data = operator_locations::beside(root).unwrap_or_else(|| PathBuf::from(root));
            if let Some(name) = dropped::pending(&data, &path) {
                return Err(format!(
                    "{path} still has files of the dropped database {name:?}, which this server is deleting: try \
                     again in a moment, or after its next start"
                ));
            }
        }

        std::fs::create_dir_all(&path)
            .map_err(|e| format!("{} cannot be used as a storage location: {}", path, e))?;

        // Writability is checked now, not at the first `CREATE TABLE`. A
        // location added successfully and unusable later is a support call; one
        // that refuses on the spot names its own problem.
        let probe = Path::new(&path).join(".rdb_write_probe");
        std::fs::write(&probe, b"rdb")
            .map_err(|e| format!("{} is not writable by this server: {}", path, e))?;
        let _ = std::fs::remove_file(&probe);

        // Before the location is recorded: a directory holding a log that
        // cannot be replayed is refused here, not at the next restart.
        recover_location(&path)?;

        if role == LocationRole::Backup {
            self.starts_a_mirror(&path)?;
        }

        // First, so that no restart finds it in the pool file alone.
        if self.guarded {
            operator_locations::record(root, &path, true)?;
        }
        self.state.write().locations.push(StorageLocation {
            path: path.clone(),
            role,
            weight,
            enabled,
            confirmed: true,
        });
        self.persist();
        self.prepare_locations().map_err(|e| {
            format!("{path} was added to the pool, but another location is unusable: {e}")
        })?;
        Ok(path)
    }

    /// The operator's word for a location that waits for it: from now on it
    /// is as any other. `None` when `path` is not such a location, so there is
    /// nothing to confirm; else what to tell the operator.
    pub fn confirm_location(&self, path: &str) -> Result<Option<Vec<String>>, String> {
        let root = self.root.as_deref().ok_or("this database is in memory")?;
        let path = self.as_named(path);
        let Some(location) = self.unconfirmed().into_iter().find(|l| l.path == path) else {
            return Ok(None);
        };
        if location.role == LocationRole::Backup {
            self.takes_a_mirror()?;
        }
        if whose(root, &path, location.role) == Whose::Another {
            return Err(format!("{path} is another database's directory, or holds this one's"));
        }
        if self.state.read().originals.contains(&path) {
            return Err(format!(
                "{path} is used by another database, which this one is a copy of or was copied from. Move the tables \
                 it has there with STORAGE MOVE TABLE"
            ));
        }
        if let Some(why) = operator_locations::refusal(root, &path, false) {
            return Err(why);
        }
        std::fs::create_dir_all(&path)
            .map_err(|e| format!("{path} cannot be used as a storage location: {e}"))?;
        recover_location(&path)?;
        if location.role == LocationRole::Backup {
            self.starts_a_mirror(&path)?;
        }
        operator_locations::record(root, &path, true)?;

        let mut opens_later: Vec<String> = Vec::new();
        {
            let mut guard = self.state.write();
            let state = &mut *guard;
            state.held_locations.retain(|l| l.path != path);
            match state.locations.iter_mut().find(|l| l.path == path) {
                Some(known) => known.confirmed = true,
                None => state.locations.push(StorageLocation { confirmed: true, ..location.clone() }),
            }
            state.held_tables.retain(|table, at| {
                if *at != path {
                    return true;
                }
                opens_later.push(table.clone());
                false
            });
            opens_later.sort_unstable();
            for table in &opens_later {
                state.placements.insert(table.clone(), path.clone());
                state.unopened.insert(table.clone());
            }
        }
        self.persist();
        info!("the operator confirmed the storage location {path} of the database in {root}");

        let mut lines = vec![format!(
            "confirmed {} as a {} location, as it was recorded (weight {}, {})",
            path,
            location.role.as_str(),
            location.weight,
            if location.enabled { "enabled" } else { "disabled" }
        )];
        if !opens_later.is_empty() {
            lines.push(format!("table(s) recorded there open with the next start of the server: {}", opens_later.join(", ")));
        }
        if let Some(why) = operator_locations::shared(root, &path) {
            lines.push(format!("no partition file there is cleaned up: {why}"));
        }
        Ok(Some(lines))
    }

    pub fn drop_location(&self, path: &str) -> Result<String, String> {
        self.drop_location_as(path, false).map(|(path, _)| path)
    }

    /// [`StorageManager::drop_location`]; and, `force`d, of one that waits to
    /// be confirmed although tables are recorded there, which the database
    /// then no longer has. Returns the path and those tables.
    pub fn drop_location_as(&self, path: &str, force: bool) -> Result<(String, Vec<String>), String> {
        let root = self.root.as_deref().ok_or("this database is in memory")?;
        let path = normalize(path);

        if path == root {
            return Err("the database's own directory cannot be removed from the pool".to_string());
        }

        let mut state = self.state.write();
        let waiting: Vec<String> =
            state.held_tables.iter().filter(|(_, at)| **at == path).map(|(table, _)| table.clone()).collect();
        // Without the line such a table is looked for in the database's own
        // directory. Fine when it is there, or when what it names is another
        // database's.
        let mut only_there: Vec<&str> =
            waiting.iter().filter(|table| !operator_locations::in_own_directory(root, table)).map(String::as_str).collect();
        let role = state.held_locations.iter().find(|l| l.path == path).map_or(LocationRole::Primary, |l| l.role);
        if !force
            && !only_there.is_empty()
            && whose(root, &path, role) != Whose::Another
            && operator_locations::refusal(root, &path, false).is_none()
        {
            only_there.sort_unstable();
            return Err(format!(
                "{path} is recorded as holding table(s) that wait for it to be confirmed: {}. If the files there are \
                 this database's, confirm it with STORAGE ADD LOCATION '{path}', and move them after the next start. \
                 If they are another's, STORAGE DROP LOCATION '{path}' FORCE takes it out with those tables",
                only_there.join(", ")
            ));
        }
        if let Some(held) = state.held_locations.iter().position(|l| l.path == path) {
            state.held_locations.remove(held);
            state.held_tables.retain(|_, at| *at != path);
            state.unopened.extend(waiting.iter().cloned());
            drop(state);
            self.persist();
            return Ok((path, waiting));
        }
        let Some(index) = state.locations.iter().position(|l| l.path == path) else {
            // Tables recorded in a directory without a line of its own.
            if !waiting.is_empty() {
                state.held_tables.retain(|_, at| *at != path);
                state.unopened.extend(waiting.iter().cloned());
                drop(state);
                self.persist();
                return Ok((path, waiting));
            }
            return Err(format!(
                "{} is not a storage location of this database",
                path
            ));
        };

        // A location still holding tables would take its files with it —
        // silently, since nothing reads a directory the pool no longer names.
        let holding: Vec<&String> = state
            .placements
            .iter()
            .filter(|(_, at)| **at == path)
            .map(|(table, _)| table)
            .collect();
        if !holding.is_empty() {
            let mut names: Vec<&str> = holding.iter().map(|s| s.as_str()).collect();
            names.sort_unstable();
            return Err(format!(
                "{} still holds {} table(s): {}. Move them with \
                 STORAGE MOVE TABLE <name> TO '<path>' first, or DISABLE the location \
                 to stop new tables landing there; one whose files are lost goes with DROP TABLE <name> FORCE",
                path,
                names.len(),
                names.join(", ")
            ));
        }

        if let Some(why) = self.partitions_holding(&path) {
            return Err(why);
        }

        state.locations.remove(index);
        state.held_tables.retain(|_, at| *at != path);
        state.unopened.extend(waiting.iter().cloned());
        drop(state);
        self.persist();
        if self.guarded
            && let Err(e) = operator_locations::record(root, &path, false)
        {
            error!("{path} is out of the pool, but still recorded as a location the operator added: {e}");
        }
        Ok((path, waiting))
    }

    /// Refuses a mirror for a database with partitioned tables. Their files
    /// are not mirrored, so with one in the pool every one of them is refused
    /// at the next start (`partition::table`): the statement that added it
    /// succeeded, and a restart later the tables were gone until it was
    /// dropped.
    fn takes_a_mirror(&self) -> Result<(), String> {
        let root = self.root.as_deref().ok_or("this database is in memory")?;
        match operator_locations::own_uids(root).len() {
            0 => Ok(()),
            n => Err(format!(
                "this database has {n} partitioned table(s), and partitioned tables in a storage pool with backup \
                 mirrors are not supported yet: they would not open after a restart"
            )),
        }
    }

    /// `path` is mirrored into from now on, and whatever it has was not
    /// written to meanwhile.
    fn starts_a_mirror(&self, path: &str) -> Result<(), String> {
        mirror::start_over(path).map_err(|e| format!("{path} cannot be used as a backup location: {e}"))
    }

    pub fn set_enabled(&self, path: &str, enabled: bool) -> Result<String, String> {
        if enabled && self.role_of(path) == Some(LocationRole::Backup) && self.is_enabled(path) == Some(false) {
            self.takes_a_mirror()?;
            self.starts_a_mirror(&normalize(path))?;
        }
        self.alter(path, |location| location.enabled = enabled)
    }

    pub fn set_role(&self, path: &str, role: LocationRole) -> Result<String, String> {
        let root = self.root.as_deref().ok_or("this database is in memory")?;
        let normalized = normalize(path);
        if normalized == root && role == LocationRole::Backup {
            return Err(
                "the database's own directory holds the catalogue and cannot be a backup"
                    .to_string(),
            );
        }
        if role == LocationRole::Backup && self.role_of(&normalized) == Some(LocationRole::Primary) {
            self.takes_a_mirror()?;
        }
        // Demoting a primary that still holds tables would leave them on a
        // location nothing places into — which is fine — but promoting is the
        // dangerous direction and neither is worth blocking. What is worth
        // blocking is turning a location holding tables into a backup: its
        // files would then be mirrored *onto*, over rows nothing else knows
        // about.
        {
            let state = self.state.read();
            if role == LocationRole::Backup
                && state
                    .placements
                    .values()
                    .any(|spec| TableBackend::parse(spec).directory() == Some(normalized.as_str()))
            {
                return Err(format!(
                    "{} still holds tables; a backup location is written by mirroring \
                     and would overwrite them",
                    normalized
                ));
            }
            if role == LocationRole::Backup
                && let Some(why) = self.partitions_holding(&normalized)
            {
                return Err(why);
            }
        }
        if role == LocationRole::Backup && self.role_of(&normalized) == Some(LocationRole::Primary) {
            self.starts_a_mirror(&normalized)?;
        }
        self.alter(path, |location| location.role = role)
    }

    pub fn set_weight(&self, path: &str, weight: u32) -> Result<String, String> {
        if weight == 0 {
            return Err("weight must be at least 1".to_string());
        }
        self.alter(path, |location| location.weight = weight)
    }

    fn alter(
        &self,
        path: &str,
        change: impl FnOnce(&mut StorageLocation),
    ) -> Result<String, String> {
        let path = normalize(path);
        {
            let mut state = self.state.write();
            let Some(location) = state.locations.iter_mut().find(|l| l.path == path) else {
                return Err(format!(
                    "{} is not a storage location of this database",
                    path
                ));
            };
            change(location);
        }
        self.persist();
        Ok(path)
    }

    pub fn set_policy(&self, policy: PlacementPolicy) {
        self.state.write().policy = policy;
        self.persist();
    }

    pub fn set_min_free_bytes(&self, bytes: u64) {
        self.state.write().min_free_bytes = bytes;
        self.persist();
    }

    // -- reporting --------------------------------------------------------

    pub fn locations(&self) -> Vec<LocationReport> {
        let state = self.state.read();
        let root = self.root.as_deref().unwrap_or("");
        let partitions = self.partition_totals();
        state
            .locations
            .iter()
            .map(|location| {
                // Every table placed since this pool file existed is in the
                // map, the root's included. A table older than the file is not,
                // and resolves to the root — so the root's count here is a
                // floor, which `SHOW STORAGE` corrects against the live table
                // list, the only thing that knows about those.
                let tables = state
                    .placements
                    .values()
                    .filter(|spec| {
                        TableBackend::parse(spec).directory() == Some(location.path.as_str())
                    })
                    .count() as u64;
                LocationReport {
                    location: location.clone(),
                    is_root: location.path == root,
                    tables,
                    partitions: partitions.get(&location.path).copied().unwrap_or(0),
                    available_bytes: available_bytes(&location.path),
                    total_bytes: total_bytes(&location.path),
                }
            })
            .collect()
    }

    /// Every recorded placement, as `(table, location)`, sorted by table.
    pub fn placements(&self) -> Vec<(String, String)> {
        let state = self.state.read();
        let mut out: Vec<(String, String)> = state
            .placements
            .iter()
            .map(|(table, at)| (table.clone(), at.clone()))
            .collect();
        out.sort_unstable();
        out
    }

    /// Where the policy would put a table created now. Used by `STORAGE
    /// REBALANCE DRY RUN` and by the `SHOW STORAGE` summary, neither of which
    /// should have a side effect.
    pub fn would_place(&self) -> Option<String> {
        let root = self.root.as_deref()?;
        let state = self.state.read();
        Some(choose(&state, root, &self.partition_totals()))
    }

    // -- partitions (docs/partitioning.md §6.1) --------------------------

    /// Materialized partitions per location, summed over every partitioned
    /// table this pool has been told about.
    fn partition_totals(&self) -> HashMap<String, u64> {
        sum_partitions(&self.partitions.lock())
    }

    /// Records where `uid`'s materialized partitions are, replacing what was
    /// recorded for it: a partitioned table as it opens.
    pub fn register_partitions(&self, uid: u64, counts: HashMap<String, u64>) {
        let counts = counts.into_iter().map(|(path, n)| (normalize(&path), n)).collect();
        self.partitions.lock().insert(uid, counts);
    }

    /// Forgets `uid`'s partitions: a partitioned table dropped, or the uid a
    /// physical rewrite left (or abandoned).
    pub fn forget_partitions(&self, uid: u64) {
        self.partitions.lock().remove(&uid);
    }

    /// Test-only: the uids whose partitions are counted, sorted.
    #[cfg(test)]
    pub(crate) fn counted_uids(&self) -> Vec<u64> {
        let mut uids: Vec<u64> = self.partitions.lock().keys().copied().collect();
        uids.sort_unstable();
        uids
    }

    /// Picks the directory a partition of `uid` about to be materialized
    /// goes to, and counts it there at once, so a concurrent dealer sees it
    /// and [`StorageManager::drop_location`] refuses the location before its
    /// files exist. [`StorageManager::undeal_partition`] takes it back when
    /// the materialization fails. `root_only` keeps it in the database's own
    /// directory whatever the policy says. `None` for an in-memory database.
    ///
    /// The dealer is cross-table: a location's count is every partitioned
    /// table's partitions there, so small tables cannot pile onto one disk.
    /// Under `primary`, the first enabled primary; under `round-robin`, the
    /// location holding the fewest tables and partitions; under
    /// `free-space`, the one furthest below its share, the shares
    /// proportional to available bytes times weight. Never the emptiest disk
    /// outright, which would send every partition materialized in a burst to
    /// the same one: free space only moves once rows arrive.
    pub fn deal_partition(&self, uid: u64, root_only: bool) -> Option<String> {
        let root = self.root.as_deref()?;
        let state = self.state.read();
        let mut partitions = self.partitions.lock();
        let chosen = if root_only {
            root.to_string()
        } else {
            deal(&state, root, &sum_partitions(&partitions))
        };
        *partitions.entry(uid).or_default().entry(chosen.clone()).or_insert(0) += 1;
        Some(chosen)
    }

    /// Takes back a [`StorageManager::deal_partition`] whose
    /// materialization failed.
    pub fn undeal_partition(&self, uid: u64, path: &str) {
        let mut partitions = self.partitions.lock();
        if let Some(counts) = partitions.get_mut(&uid)
            && let Some(n) = counts.get_mut(path)
        {
            *n = n.saturating_sub(1);
            if *n == 0 {
                counts.remove(path);
            }
        }
    }

    /// Whether a partition recorded at `path` may open there: the database's
    /// own directory, or a primary location of this pool, enabled or not
    /// (a disabled location keeps what it holds). A path the pool does not
    /// name is a map copied or restored from elsewhere, whose files there
    /// are not this database's to read or write.
    /// Where a partition a map recorded at `recorded` (not the root) is now:
    /// `recorded` itself while it is a primary location of this pool, else
    /// where a restore moved it, when that is one. `None` refuses the table.
    pub fn partition_dir_now(&self, recorded: &str) -> Option<String> {
        if self.holds_partitions_at(recorded) {
            return Some(normalize(recorded));
        }
        let recorded = normalize(recorded);
        let aliased = self.state.read().aliases.iter().find(|(from, _)| *from == recorded).map(|(_, to)| to.clone());
        if let Some(now) = aliased {
            return self.holds_partitions_at(&now).then_some(now);
        }
        // The same directory under another spelling (a symlink, a bind
        // mount): the pool's own spelling of it, so a respelled pool file or
        // root does not refuse every table placed there (E1).
        let same = |p: &str| crate::core::partition::files::same_on_disk(Path::new(p), Path::new(&recorded));
        if let Some(root) = self.root.as_deref().filter(|r| same(r)) {
            return Some(root.to_string());
        }
        self.state
            .read()
            .locations
            .iter()
            .find(|l| l.role == LocationRole::Primary && same(&l.path))
            .map(|l| l.path.clone())
    }

    pub fn holds_partitions_at(&self, path: &str) -> bool {
        let path = normalize(path);
        if self.root.as_deref() == Some(path.as_str()) {
            return true;
        }
        self.state
            .read()
            .locations
            .iter()
            .any(|l| l.path == path && l.role == LocationRole::Primary)
            && !self.state.read().originals.contains(&path)
    }

    /// Why `path` may not stop being a primary location of this pool because
    /// of partitions, or `None`. A partition dealt there whose files are not
    /// written yet counts (the dealer's reservation), and so does any
    /// partition data file in the directory: that covers a table whose map
    /// could not be read this start, which never registered its counts.
    ///
    /// The partitions of another database's tables do not count: two that
    /// were given one directory by 1.2.9 could neither leave it.
    fn partitions_holding(&self, path: &str) -> Option<String> {
        let dealt = self.partition_totals().get(path).copied().unwrap_or(0);
        let root = self.root.as_deref().unwrap_or("");
        let files = match partition_data_files(Path::new(path), |uid| !operator_locations::is_anothers(root, uid)) {
            Ok(n) => n,
            Err(e) if e.kind() == io::ErrorKind::NotFound => 0,
            Err(e) => {
                return Some(format!(
                    "{path} could not be checked for partitions of partitioned tables ({e})"
                ));
            }
        };
        if dealt == 0 && files == 0 {
            return None;
        }
        Some(format!(
            "{path} holds partitions of partitioned tables ({} materialized, {files} partition file(s)). DISABLE \
             the location, which stops new partitions landing there, and move these with STORAGE REBALANCE PARTITIONS",
            dealt
        ))
    }

    // -- persistence ------------------------------------------------------

    /// Writes the pool to `db_storage.cfg`.
    ///
    /// Through a temporary file and a rename, so a crash mid-write leaves the
    /// previous configuration rather than a truncated one. A truncated pool
    /// file is not a lost setting: it is every table on a second disk becoming
    /// unfindable at the next start-up.
    ///
    /// One at a time, and the lock spans the render as well as the write. Every
    /// caller here releases the state lock before calling this, so two
    /// placements landing together — which is what a table-creation storm is —
    /// used to reach the same fixed temporary path concurrently. Both wrote it,
    /// the first rename moved it away, and the second got
    /// `No such file or directory`: one isolated error line, seen in production
    /// on 2026-08-23, with that pool's newer state left only in memory.
    ///
    /// The lost update was the smaller half. `fs::write` truncates before it
    /// writes, so the rename could equally publish the *other* persist's file
    /// half-written — the truncated configuration this method's temporary file
    /// exists to prevent, arriving through the back door.
    ///
    /// Unique temporary names would have stopped the `ENOENT` without fixing
    /// that, and would have let an older render win the last rename. Holding a
    /// lock across render-write-rename makes the file always some persist's
    /// whole output, and always the newest one to have rendered.
    fn persist(&self) {
        let Some(root) = self.root.as_deref() else {
            return;
        };

        let _one_at_a_time = self.writing.lock();
        let text = self.render();
        let final_path = Path::new(root).join(POOL_FILE);
        let temp_path: PathBuf = Path::new(root).join(format!("{}.tmp", POOL_FILE));

        if let Err(e) = std::fs::write(&temp_path, text.as_bytes()) {
            error!("could not write {}: {}", temp_path.display(), e);
            return;
        }
        // The bytes, then the directory entry. Renaming over a file whose
        // contents are still only in the page cache would survive a crash as an
        // empty configuration.
        if let Err(e) = crate::core::sync_path::replace_durably("storage.pool_config", &temp_path, &final_path) {
            error!(
                "could not replace {}: {}. The placements this database is running with are \
                 newer than the ones on disk; tables outside its own directory may be \
                 unfindable if it restarts before the next successful write",
                final_path.display(),
                e
            );
            let _ = std::fs::remove_file(&temp_path);
            return;
        }
    }

    fn render(&self) -> String {
        let state = self.state.read();

        let mut out = String::new();
        out.push_str(
            "# rasterizeddb storage pool. Rewritten by the server; edit while it is stopped.\n",
        );
        out.push_str(&format!("version\t{}\n", POOL_FORMAT_VERSION));
        out.push_str(&format!("policy\t{}\n", state.policy.as_str()));
        out.push_str(&format!("min_free_bytes\t{}\n", state.min_free_bytes));

        // The root is written too, even though `open` recreates it from the
        // directory it read the file out of. It is what makes the file
        // self-describing: an operator looking at a pool file on a backup disk
        // can tell which database it belongs to.
        for location in state.locations.iter() {
            out.push_str(&format!(
                "location\t{}\t{}\t{}\t{}\n",
                location.role.as_str(),
                location.weight,
                if location.enabled {
                    "enabled"
                } else {
                    "disabled"
                },
                location.path,
            ));
        }

        // Under a keyword of their own: nothing else that reads this file (a
        // backup, a branch, an earlier build) follows them. Before the first
        // table, as every line but a table's.
        for location in &state.held_locations {
            out.push_str(&format!(
                "unconfirmed\tlocation\t{}\t{}\t{}\t{}\n",
                location.role.as_str(),
                location.weight,
                if location.enabled { "enabled" } else { "disabled" },
                location.path,
            ));
        }

        let mut originals: Vec<&String> = state.originals.iter().collect();
        originals.sort_unstable();
        for path in originals {
            out.push_str(&format!("unconfirmed\toriginal\t{path}\n"));
        }

        for (from, to) in &state.aliases {
            out.push_str(&format!("alias\t{}\t{}\n", from, to));
        }

        let mut held: Vec<(&String, &String)> = state.held_tables.iter().collect();
        held.sort_unstable();
        for (table, at) in held {
            if refuse_unrecordable(table).is_ok() {
                out.push_str(&format!("unconfirmed\ttable\t{}\t{}\n", at, table));
            }
        }

        let mut placements: Vec<(&String, &String)> = state.placements.iter().collect();
        placements.sort_unstable();
        for (table, at) in placements {
            // A line break in the name would make the rest of it lines of
            // their own, read back as locations and other tables' placements.
            if refuse_unrecordable(table).is_err() {
                error!("the placement of table {table:?} cannot be written to {POOL_FILE}: its name holds a line break");
                continue;
            }
            out.push_str(&format!("table\t{}\t{}\n", at, table));
        }

        out
    }
}

/// Refuses a table name `db_storage.cfg` cannot hold: the file is one line a
/// table. (A tab only makes the name the rest of its line.)
fn refuse_unrecordable(table: &str) -> Result<(), String> {
    if table.contains(['\n', '\r']) {
        return Err(format!("table name {table:?} cannot hold a line break"));
    }
    Ok(())
}

/// Why a storage statement does not take `name` for a table, or `None` when it
/// does. The names a file cannot carry or that lead out of the directory;
/// `creating` adds those no `CREATE TABLE` accepts, for a placement recorded
/// ahead of its table.
pub(crate) fn table_name_refusal(name: &str, creating: bool) -> Option<String> {
    let why = if name.is_empty() {
        "it is empty"
    } else if name.chars().any(char::is_control) {
        "it holds a control character"
    } else if name.contains(['/', '\\']) {
        "it holds a path separator"
    } else if creating && name.contains(".db") {
        "it holds \".db\""
    } else if creating && name.starts_with(crate::core::database::PARTITION_FILE_PREFIX) {
        "its prefix is reserved for the files of partitioned tables"
    } else {
        return None;
    };
    Some(format!("{name:?} cannot be a table's name: {why}"))
}

/// Rewrites a restored `db_storage.cfg` so it describes the directory it was
/// restored *into*.
///
/// A pool file names absolute paths, and a restore copies it verbatim. Opened
/// from a new directory it therefore still names the source's, so every table
/// the pool has a placement for — with the default single-location pool, every
/// table that has ever been created — resolves back to the live database's
/// files. The restored copy is then never read at all: a query run to verify a
/// restore answers from the source, and a write against the clone lands in the
/// original. Both failures are silent, and the first one makes a backup look
/// good by consulting the thing it was supposed to be a copy of.
///
/// The source root becomes `target`. Any other location is dropped, along with
/// the tables placed on it: a snapshot taken before storage locations were
/// captured walked only the database directory, so those files are not in it
/// under any reading. Dropping them makes the restored database resolve those
/// tables to its own root and report them as missing — which is loud, where
/// reading the source's copy is not. A snapshot that did capture them restores
/// through [`repoint_restored_pool`] instead.
///
/// `written_in` is the directory holding the file — a restore stages its work
/// in a sibling and renames it into place — and `final_root` is where that
/// directory will be once it is published, which is what the paths must name.
///
/// `source_root` is what the catalogue recorded as the database's directory.
/// Without it the first `location` line stands in, which [`Pool::render`]
/// always writes as the root.
///
/// Returns the tables it dropped, for the caller to report.
pub fn repoint_pool_config(
    written_in: &Path,
    final_root: &Path,
    source_root: Option<&str>,
) -> io::Result<Vec<String>> {
    repoint_restored_pool(written_in, final_root, source_root, &[])
}

/// Removes the key/value placements of `tables` from the pool file in
/// `written_in`, so each opens from the directory instead: what a restore
/// does with a table whose snapshot copy came off a store. Its placement
/// still names the store, and for a clone that store is the live server's —
/// opening it there would read the original and leave the copy unread, and a
/// write would corrupt a prefix with two writers.
pub fn drop_kv_placements(written_in: &Path, tables: &[String]) -> io::Result<()> {
    let path = written_in.join(POOL_FILE);
    let text = match std::fs::read_to_string(&path) {
        Ok(text) => text,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e),
    };
    let mut out = String::with_capacity(text.len());
    for line in text.lines() {
        let dropped = matches!(
            line.split('\t').collect::<Vec<_>>().as_slice(),
            ["table", spec, table]
                if tables.iter().any(|t| t == table)
                    && matches!(TableBackend::parse(spec), TableBackend::KeyValue(_))
        );
        if !dropped {
            out.push_str(line);
            out.push('\n');
        }
    }
    // Through a temporary file and a rename, for the reason `persist` gives.
    let temp = written_in.join(format!("{}.tmp", POOL_FILE));
    std::fs::write(&temp, out.as_bytes())?;
    crate::core::sync_path::replace_durably("storage.pool_config", &temp, &path)?;
    Ok(())
}

/// [`repoint_pool_config`] for a snapshot that also carried storage locations
/// outside the database directory.
///
/// `locations` pairs each such location's source path with the directory its
/// files were restored into. Those locations, and the tables on them, are
/// rewritten rather than dropped. So is anything under the source root: a
/// database created with `CREATE DATABASE` is a subdirectory with a pool file of
/// its own, and that file names the subdirectory by an absolute path too.
/// Missing that, a restored sub-database read the source's files.
///
/// `final_root` and `source_root` are always the roots of the whole backup,
/// even when `written_in` is a sub-database's directory.
pub fn repoint_restored_pool(
    written_in: &Path,
    final_root: &Path,
    source_root: Option<&str>,
    locations: &[(String, String)],
) -> io::Result<Vec<String>> {
    let path = written_in.join(POOL_FILE);
    let text = match std::fs::read_to_string(&path) {
        Ok(text) => text,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(e),
    };

    // A restore is built in a staging directory and renamed into place, so the
    // paths written here are the ones it will have *after* that rename.
    let target_path = normalize(&final_root.to_string_lossy());

    let old_root = match source_root {
        Some(root) => normalize(root),
        None => match first_location(&text) {
            Some(root) => root,
            // Nothing to repoint: a file with no locations places nothing.
            None => return Ok(Vec::new()),
        },
    };

    // An in-place restore lands where it came from, and every path in the file
    // is still true. Rewriting would only drop placements this host can serve.
    if old_root == target_path {
        return Ok(Vec::new());
    }

    // Where a source path is in the restored copy, or `None` when no snapshot
    // copied what is there.
    let map = |at: &str| -> Option<String> {
        let at = normalize(at);
        if at == old_root {
            return Some(target_path.clone());
        }
        if contains_path(&old_root, &at) {
            let rest = Path::new(&at).strip_prefix(&old_root).ok()?;
            return Some(normalize(
                &Path::new(&target_path).join(rest).to_string_lossy(),
            ));
        }
        locations
            .iter()
            .find(|(source, _)| normalize(source) == at)
            .map(|(_, restored)| normalize(restored))
    };

    let mut out = String::new();
    let mut dropped = Vec::new();
    // `(recorded, now)` for every primary location this moves, and for every
    // alias an earlier restore wrote, its target followed here too: partition
    // maps keep the path they recorded, so a restore of a restore still finds
    // the files (`StorageManager::partition_dir_now`). The root needs none: a
    // map records it as location 0, wherever the database is.
    let mut aliases: Vec<(String, String)> = Vec::new();
    // The directory this file was written for (its first `location` line):
    // the root of a database created with `CREATE DATABASE` is a
    // subdirectory of the backup's root, and location 0 to its own maps.
    let own_root = first_location(&text);
    let mut alias = |from: String, to: String| {
        aliases.retain(|(f, _)| *f != from);
        if from != to {
            aliases.push((from, to));
        }
    };
    for line in text.lines() {
        if line.trim().is_empty() || line.starts_with('#') {
            out.push_str(line);
            out.push('\n');
            continue;
        }
        let fields: Vec<&str> = line.split('\t').collect();
        match fields.as_slice() {
            ["location", role, weight, enabled, path] => {
                // A backup location is never carried: the snapshot copied the
                // primary its files mirror, and a clone mirroring into the
                // source's backup disk would write over it.
                let primary = LocationRole::parse(role) == Some(LocationRole::Primary);
                let carried = primary || normalize(path) == old_root;
                if let Some(restored) = map(path).filter(|_| carried) {
                    out.push_str(&format!(
                        "location\t{role}\t{weight}\t{enabled}\t{restored}\n"
                    ));
                    if primary && normalize(path) != old_root && Some(normalize(path)) != own_root {
                        alias(normalize(path), restored);
                    }
                }
                // Any other disk: dropped, and its tables with it below.
            }
            // The word is asked of the operator of the source.
            ["unconfirmed", "location", ..] => {}
            ["unconfirmed", "table", _, table] => dropped.push((*table).to_string()),
            ["alias", from, to] => {
                let to = map(to).unwrap_or_else(|| normalize(to));
                alias(normalize(from), to);
            }
            // A table on `memory:` is in no directory: its placement is true
            // wherever the copy lands, and its definition file came with the
            // database directory's, so the copy has the table, empty. Dropped
            // with the other disks' tables, it was a catalogue row resolved to
            // the directory, where it has no files: unreadable at every open.
            ["table", at, _] if matches!(TableBackend::parse(at), TableBackend::Memory) => {
                out.push_str(line);
                out.push('\n');
            }
            ["table", at, table] => match map(at) {
                Some(restored) => out.push_str(&format!("table\t{restored}\t{table}\n")),
                None => dropped.push((*table).to_string()),
            },
            _ => {
                out.push_str(line);
                out.push('\n');
            }
        }
    }
    for (from, to) in &aliases {
        out.push_str(&format!("alias\t{from}\t{to}\n"));
    }

    // Through a temporary file and a rename, for the reason `persist` gives.
    let temp = written_in.join(format!("{}.tmp", POOL_FILE));
    std::fs::write(&temp, out.as_bytes())?;
    crate::core::sync_path::replace_durably("storage.pool_config", &temp, &path)?;

    dropped.sort();
    dropped.dedup();
    Ok(dropped)
}

/// Whether `a` and `b` name one directory: equal once normalised, or the
/// same directory reached two ways (a symlink, a bind mount seen through its
/// path), which is not a copy.
fn same_directory(a: &str, b: &str) -> bool {
    if normalize(a) == normalize(b) {
        return true;
    }
    match (std::fs::canonicalize(a), std::fs::canonicalize(b)) {
        (Ok(a), Ok(b)) => a == b,
        _ => false,
    }
}

/// A pool file that names none of `root` among its primary locations was
/// written for another directory and copied here: a backup mirror opened as a
/// database (the file names the mirror only as its *backup* location), an
/// rsync or a `cp -a` of a data directory, a directory moved by hand. Read as
/// it is, its placements resolve this database's tables to the original's
/// files: reads answer from there and writes land there, silently.
///
/// So such a file is adopted or refused, never used as it is:
///
/// - **Adopted** when the copy is unambiguous: one primary location (the
///   directory the file was written for), every table placed there or in
///   memory, and no aliases. Every file such a database has is in the copy,
///   so the primary becomes `root`. Backup locations are dropped: the copy
///   mirroring into the original's backup disk would overwrite it (and a
///   mirror opened directly names itself there). The file is rewritten before
///   anything opens, and the start says what changed.
/// - **Refused** otherwise: tables on other disks, on a key/value store, or
///   behind a restore's aliases are the original's files under any reading,
///   and which of them the copy carries cannot be told from here. `RESTORE`
///   repoints them ([`repoint_restored_pool`]); a hand-made copy has to be
///   edited or have the file removed.
///
/// `Ok(None)` when the file is this directory's own.
fn adopt_copied_pool(text: &str, root: &str, path: &Path) -> Result<Option<String>, String> {
    let mut primaries: Vec<String> = Vec::new();
    let mut backups: Vec<String> = Vec::new();
    for line in text.lines().filter(|line| !line.starts_with('#')) {
        if let ["location", role, _, _, at] = line.split('\t').collect::<Vec<_>>().as_slice() {
            match LocationRole::parse(role) {
                Some(LocationRole::Primary) => primaries.push(normalize(at)),
                _ => backups.push(normalize(at)),
            }
        }
    }
    // No locations: nothing is placed, and nothing can resolve elsewhere.
    if primaries.is_empty() || primaries.iter().any(|at| same_directory(at, root)) {
        return Ok(None);
    }
    let own = primaries[0].clone();
    let refuse = |why: String| -> Result<Option<String>, String> {
        Err(format!(
            "{} was written for {own}, not for {root}: this directory is a copy of that database \
             (a mirror opened directly, or a directory copied or moved by hand), and {why}. Opening \
             it as it is would read and write the original's files, so it is not opened. Restore \
             it with RESTORE, which repoints such a copy, or edit or remove {}",
            path.display(),
            path.display()
        ))
    };
    if primaries.len() > 1 {
        return refuse(format!("the database also keeps files on {}", primaries[1..].join(", ")));
    }
    let mut out = String::with_capacity(text.len());
    for line in text.lines() {
        if line.trim().is_empty() || line.starts_with('#') {
            out.push_str(line);
            out.push('\n');
            continue;
        }
        match line.split('\t').collect::<Vec<_>>().as_slice() {
            ["location", role, weight, enabled, at] => {
                if LocationRole::parse(role) == Some(LocationRole::Primary) {
                    debug_assert_eq!(normalize(at), own);
                    out.push_str(&format!("location\t{role}\t{weight}\t{enabled}\t{root}\n"));
                }
                // A backup location: dropped (above).
            }
            ["alias", from, to] => {
                return refuse(format!("a restore recorded {from} as {to}"));
            }
            ["table", at, table] => match TableBackend::parse(at) {
                TableBackend::Memory => {
                    out.push_str(line);
                    out.push('\n');
                }
                TableBackend::KeyValue(store) => {
                    return refuse(format!("its table {table} is kept in the key/value store {store}"));
                }
                TableBackend::Directory(dir) if normalize(&dir) == own => {
                    out.push_str(&format!("table\t{root}\t{table}\n"));
                }
                TableBackend::Directory(dir) => {
                    return refuse(format!("its table {table} is placed in {dir}"));
                }
            },
            _ => {
                out.push_str(line);
                out.push('\n');
            }
        }
    }
    // Written before anything opens through it, through a temporary file and
    // a rename, for the reason `persist` gives. A copy that cannot be adopted
    // on disk is not opened either: the next start would find it unadopted.
    let temp = path.with_file_name(format!("{}.tmp", POOL_FILE));
    let written = std::fs::write(&temp, out.as_bytes())
        .and_then(|_| crate::core::sync_path::sync_file(&temp))
        .and_then(|_| std::fs::rename(&temp, path))
        .and_then(|_| crate::core::wal::sync_parent_dir(path));
    if let Err(e) = written {
        return refuse(format!("rewriting it for this directory failed ({e})"));
    }
    warn!(
        "{} was written for {own}; this directory is a copy of that database, so the file now \
         names {root} as its location{}",
        path.display(),
        if backups.is_empty() {
            String::new()
        } else {
            format!(
                ", and no longer mirrors into {} (the original's backup location{})",
                backups.join(", "),
                if backups.len() == 1 { "" } else { "s" }
            )
        }
    );
    Ok(Some(out))
}

/// Says so when a pool file was written for a different directory.
///
/// [`Pool::render`] always writes the root among the locations, so a file none
/// of whose locations is the directory it was just read from was written for
/// somewhere else and copied here — a mirrored directory opened as a database,
/// an rsync of a data directory, a restore taken by a build that predates
/// [`repoint_pool_config`]. Its placements then send this database's tables
/// back to the original's files: reads answer from there, and writes land
/// there. Both are silent, and the reader has every reason to believe it is
/// looking at the copy.
///
/// Only a warning. Rewriting an operator's configuration because it looks
/// surprising would be the wrong side to err on — a pool whose root is
/// genuinely absent from its own locations is also what an operator gets while
/// hand-editing one — but nothing that reads this file should have to guess
/// afterwards why the numbers came from another directory.
fn warn_if_written_elsewhere(text: &str, root: &str, path: &Path) {
    let mut locations = text
        .lines()
        .filter(|line| !line.starts_with('#'))
        .filter_map(
            |line| match line.split('\t').collect::<Vec<_>>().as_slice() {
                ["location", _, _, _, at] => Some(normalize(at)),
                _ => None,
            },
        );

    let mut any = false;
    let mut names_this_one = false;
    for at in &mut locations {
        any = true;
        if at == root {
            names_this_one = true;
            break;
        }
    }
    if !any || names_this_one {
        return;
    }

    warn!(
        "{} was written for a different directory and names none of {}. Tables it places will \
         resolve to the directory it came from, so this database would read and write those \
         files instead of its own. If this is a copy — a mirror opened directly, or a directory \
         moved by hand — remove or repoint the file before using it.",
        path.display(),
        root
    );
}

/// The directories other than `db_dir` that the pool file in `db_dir` keeps
/// table files in, sorted. Empty when there is no pool file.
///
/// Every primary location, and every directory a placement names: a table
/// whose location was dropped from the file still opens from where its line
/// says (see [`parse_into`]), so its files are still live. Backup locations
/// are left out — they hold mirrored copies of files a primary already has.
///
/// Read from the file rather than from a live pool, for the backup service,
/// which has no `Database` and must not trigger [`StorageManager::open`]'s
/// side effects. A file that cannot be parsed is an error rather than "no
/// locations": the caller is deciding what a backup leaves out.
/// The tables of the pool file in `db_dir` placed anywhere but the directory
/// the file names as its own (its first `location`): `(table, where)`, a
/// directory or a key/value store's spec. Read from the file, as
/// [`data_locations`] is, for a copy no `Database` has opened.
pub fn tables_placed_outside(db_dir: &Path) -> io::Result<Vec<(String, String)>> {
    let path = db_dir.join(POOL_FILE);
    let text = match std::fs::read_to_string(&path) {
        Ok(text) => text,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(e),
    };
    let own = first_location(&text).unwrap_or_else(|| normalize(&db_dir.to_string_lossy()));
    let mut state = PoolState::new(Vec::new());
    parse_into(&text, &own, &mut state).map_err(|e| {
        io::Error::new(io::ErrorKind::InvalidData, format!("{} cannot be parsed ({e})", path.display()))
    })?;
    let mut out: Vec<(String, String)> = state
        .placements
        .iter()
        .filter_map(|(table, spec)| {
            let backend = TableBackend::parse(spec);
            match backend.directory() {
                Some(dir) if normalize(dir) == own => None,
                Some(dir) => Some((table.clone(), dir.to_string())),
                None if matches!(backend, TableBackend::Memory) => None,
                None => Some((table.clone(), backend.as_spec())),
            }
        })
        .collect();
    out.sort();
    Ok(out)
}

/// The tables of the database in `db_dir` whose location waits for the
/// operator, as its pool file has them: no copy of the database holds them.
pub fn waiting_tables(db_dir: &Path) -> io::Result<Vec<String>> {
    let text = match std::fs::read_to_string(db_dir.join(POOL_FILE)) {
        Ok(text) => text,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(e),
    };
    let mut out: Vec<String> = text
        .lines()
        .filter_map(|line| line.strip_prefix("unconfirmed\ttable\t")?.split_once('\t'))
        .map(|(_, table)| table.to_string())
        .collect();
    out.sort();
    Ok(out)
}

pub fn data_locations(db_dir: &Path) -> io::Result<Vec<String>> {
    let path = db_dir.join(POOL_FILE);
    let text = match std::fs::read_to_string(&path) {
        Ok(text) => text,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(e),
    };
    let root = normalize(&db_dir.to_string_lossy());
    let mut state = PoolState::new(Vec::new());
    parse_into(&text, &root, &mut state).map_err(|e| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "{} cannot be parsed ({e}), so which directories hold its tables is unknown",
                path.display()
            ),
        )
    })?;

    let mut out: Vec<String> = state
        .locations
        .iter()
        .filter(|l| l.role == LocationRole::Primary)
        .map(|l| l.path.clone())
        .chain(
            state
                .placements
                .values()
                .filter_map(|spec| TableBackend::parse(spec).directory().map(str::to_string)),
        )
        .filter(|at| *at != root)
        .collect();
    out.sort();
    out.dedup();
    Ok(out)
}

/// Whether the customer's database in `db_dir` has tables in a directory that
/// waits for the operator and that another database uses too
/// ([`operator_locations::shared_and_unconfirmed`]): nothing copies it then.
pub fn shared_and_unconfirmed(db_dir: &Path) -> io::Result<bool> {
    let locations = data_locations(db_dir)?;
    Ok(operator_locations::shared_and_unconfirmed(&normalize(&db_dir.to_string_lossy()), &locations))
}

/// The root a pool file was written for: its first `location` line.
pub fn pool_file_root(db_dir: &Path) -> Option<String> {
    first_location(&std::fs::read_to_string(db_dir.join(POOL_FILE)).ok()?)
}

/// The path on the first `location` line, which is the root the file was
/// written for.
fn first_location(text: &str) -> Option<String> {
    text.lines()
        .filter(|line| !line.starts_with('#'))
        .find_map(
            |line| match line.split('\t').collect::<Vec<_>>().as_slice() {
                ["location", _, _, _, path] => Some(normalize(path)),
                _ => None,
            },
        )
}

/// Where the pool file is kept as it was read, before the first rewrite that
/// does not follow all of it: for an operator whose line was one of those.
pub(crate) const POOL_FILE_AS_READ: &str = "db_storage.cfg.as_read";

/// Writes `text` beside the pool file `path`, once: what a later start reads
/// is this server's own rewriting.
fn keep_as_read(path: &Path, text: &str) {
    let kept = path.with_file_name(POOL_FILE_AS_READ);
    if kept.exists() {
        return;
    }
    let temp = path.with_file_name(format!("{POOL_FILE}.tmp"));
    let written = std::fs::write(&temp, text)
        .and_then(|()| crate::core::sync_path::replace_durably("storage.pool_config", &temp, &kept));
    match written {
        Ok(()) => warn!("{} is kept as it was in {}", path.display(), kept.display()),
        Err(e) => error!("{} could not be kept as it was in {}: {e}", path.display(), kept.display()),
    }
}

/// Applies a rendered pool file to `state`.
///
/// Tab-separated rather than a serialisation format: paths contain spaces and
/// almost never tabs, the file has to stay hand-readable for an operator
/// recovering a database onto different mount points, and this is a dozen lines
/// of parsing against a dependency and a derive.
fn parse_into(text: &str, root: &str, state: &mut PoolState) -> Result<(), String> {
    parse_pool(text, root, state, false).map(|_| ())
}

/// [`parse_into`]; and, `guarded`, following no line that sends this database
/// into another's files. Returns whether there was one, so that the file has
/// to be written again.
///
/// A location or a table that is not followed is held: it stays in the file
/// as `unconfirmed` and closed, for the operator to decide. One taken out of
/// the file would be lost to every build, and a line that looks wrong here
/// may be an operator's.
///
/// `guarded` where customers share the server (a tenancy policy). A table's
/// name was once written unescaped, so a name with a line break in it wrote
/// lines of its choosing into this file, and a file with such lines may be on
/// disk. What the server writes tells them apart: every location comes before
/// the first table, and every table is on one of the locations. A location
/// that is some other database's directory is not followed wherever it stands.
/// An `alias` is followed after the tables too: a restore and a branch write
/// theirs last ([`repoint_restored_pool`]), and one leads nowhere but to a
/// location followed here ([`StorageManager::partition_dir_now`]).
fn parse_pool(text: &str, root: &str, state: &mut PoolState, guarded: bool) -> Result<bool, String> {
    let mut left_out = false;
    let mut tables_began = false;
    let mut locations: Vec<StorageLocation> = vec![StorageLocation::root(root.to_string())];
    let mut placements: HashMap<String, String> = HashMap::new();
    let mut aliases: Vec<(String, String)> = Vec::new();
    let mut originals: HashSet<String> = HashSet::new();
    let mut held_locations: Vec<StorageLocation> = Vec::new();
    let mut held_tables: HashMap<String, String> = HashMap::new();
    let mut policy = PlacementPolicy::Primary;
    let mut min_free_bytes = DEFAULT_MIN_FREE_BYTES;
    let mut version = None;

    for (number, line) in text.lines().enumerate() {
        let line = line.trim_end_matches(['\r', '\n']);
        if line.trim().is_empty() || line.starts_with('#') {
            continue;
        }
        let mut fields = line.split('\t');
        let keyword = fields.next().unwrap_or("");
        let at = |what: &str| format!("line {}: {} is malformed", number + 1, what);

        if guarded && tables_began && !matches!(keyword, "table" | "alias") {
            error!(
                "{POOL_FILE} in {root}, line {}: {keyword:?} after the first table is not something this server \
                 writes, so the line is not followed; put it before the tables if it is an operator's",
                number + 1
            );
            left_out = true;
            continue;
        }

        match keyword {
            "version" => {
                let value: u32 = fields
                    .next()
                    .and_then(|v| v.trim().parse().ok())
                    .ok_or_else(|| at("version"))?;
                if value > POOL_FORMAT_VERSION {
                    return Err(format!(
                        "this file is version {}, and this build understands up to {}",
                        value, POOL_FORMAT_VERSION
                    ));
                }
                version = Some(value);
            }
            "policy" => {
                let value = fields.next().ok_or_else(|| at("policy"))?;
                policy = PlacementPolicy::parse(value)
                    .ok_or_else(|| format!("line {}: unknown policy {:?}", number + 1, value))?;
            }
            "min_free_bytes" => {
                min_free_bytes = fields
                    .next()
                    .and_then(|v| v.trim().parse().ok())
                    .ok_or_else(|| at("min_free_bytes"))?;
            }
            "location" => {
                let role = fields.next().ok_or_else(|| at("location"))?;
                let weight = fields.next().ok_or_else(|| at("location"))?;
                let enabled = fields.next().ok_or_else(|| at("location"))?;
                let path = fields.next().ok_or_else(|| at("location"))?;
                let role = LocationRole::parse(role)
                    .ok_or_else(|| format!("line {}: unknown role {:?}", number + 1, role))?;
                let weight: u32 = weight.trim().parse().map_err(|_| at("location weight"))?;
                let path = normalize(path);
                if path == root {
                    // Already present as entry zero; its role and weight are
                    // fixed, so only the enabled flag is worth carrying back.
                    locations[0].enabled = enabled.trim() != "disabled";
                    continue;
                }
                let mut location = StorageLocation {
                    path,
                    role,
                    weight: weight.max(1),
                    enabled: enabled.trim() != "disabled",
                    confirmed: true,
                };
                if guarded && whose(root, &location.path, role) == Whose::Another {
                    error!(
                        "{POOL_FILE} in {root}, line {}: {:?} is another database's directory, so it is not used as \
                         a storage location of this one, and what the file places there stays closed",
                        number + 1,
                        location.path
                    );
                    left_out = true;
                    location.confirmed = false;
                    held_locations.push(location);
                    continue;
                }
                locations.push(location);
            }
            "unconfirmed" => match fields.collect::<Vec<_>>().as_slice() {
                ["location", role, weight, enabled, path] => {
                    let role = LocationRole::parse(role).ok_or_else(|| at("unconfirmed location"))?;
                    held_locations.push(StorageLocation {
                        path: normalize(path),
                        role,
                        weight: weight.trim().parse::<u32>().map_err(|_| at("location weight"))?.max(1),
                        enabled: enabled.trim() != "disabled",
                        confirmed: false,
                    });
                }
                ["table", place, name @ ..] if !name.is_empty() => {
                    held_tables.insert(name.join("\t"), normalize(place));
                }
                ["original", path] => {
                    originals.insert(normalize(path));
                }
                _ => return Err(at("unconfirmed")),
            },
            "alias" => {
                let from = fields.next().ok_or_else(|| at("alias"))?;
                let to = fields.next().ok_or_else(|| at("alias"))?;
                let from = normalize(from);
                aliases.retain(|(f, _)| *f != from);
                aliases.push((from, normalize(to)));
            }
            "table" => {
                tables_began = true;
                let at_path = fields.next().ok_or_else(|| at("table"))?;
                // The name is the rest of the line, so a table name containing
                // a tab — which nothing can create, but a corrupted file may
                // hold — does not silently become a shorter name.
                let name = fields.collect::<Vec<_>>().join("\t");
                if name.is_empty() {
                    return Err(at("table"));
                }
                let backend = TableBackend::parse(at_path);
                if guarded && backend.directory().is_some_and(|dir| !locations.iter().any(|l| l.path == dir)) {
                    // Where the file names no such location, its files in the
                    // database's own directory are what it has; without them
                    // it would open there as empty.
                    let held = backend.directory().is_some_and(|dir| held_locations.iter().any(|l| l.path == normalize(dir)));
                    let here = !held && operator_locations::in_own_directory(root, &name);
                    error!(
                        "{POOL_FILE} in {root}, line {}: table {name:?} is placed in a directory that is not a \
                         storage location of this database, so the line is not followed and the table {}",
                        number + 1,
                        if here { "opens from the database's own directory" } else { "stays closed" }
                    );
                    left_out = true;
                    if let Some(dir) = backend.directory().filter(|_| !here) {
                        held_tables.insert(name, normalize(dir));
                    }
                    continue;
                }
                placements.insert(name, backend.as_spec());
            }
            other => {
                warn!(
                    "{}: ignoring unknown storage pool directive {:?}",
                    POOL_FILE, other
                );
            }
        }
    }

    if version.is_none() {
        return Err("no version line".to_string());
    }
    // A table with a line that is followed waits for none.
    held_tables.retain(|table, _| !placements.contains_key(table));

    // A placement naming a directory the pool no longer lists is the one
    // inconsistency that loses data quietly, so it is reported and the table is
    // left pointing where it says. Dropping the placement would make the table
    // resolve to the root, where it would open as empty.
    for (table, spec) in placements.iter() {
        let Some(path) = TableBackend::parse(spec).directory().map(str::to_string) else {
            // Not a directory, so no location is expected to list it.
            continue;
        };
        if !locations.iter().any(|l| l.path == path) {
            warn!(
                "{} places table {} in {}, which is not a storage location; \
                 add it back before using that table",
                POOL_FILE, table, path
            );
        }
    }

    state.policy = policy;
    state.min_free_bytes = min_free_bytes;
    state.locations = locations;
    state.placements = placements;
    state.aliases = aliases;
    state.originals = originals;
    state.held_locations = held_locations;
    state.held_tables = held_tables;
    Ok(fold_spellings(state, root, guarded) || left_out)
}

/// Makes one location of those that are one directory under several names, as
/// 1.2.9 took them: each name had a log of its own over the same file, and a
/// table moved from one to the other was emptied. The tables follow. Returns
/// whether the file is to be written again; not for another spelling of
/// `root` alone, which is how the data directory was opened this time.
fn fold_spellings(state: &mut PoolState, root: &str, guarded: bool) -> bool {
    if state.locations.len() + state.held_locations.len() <= 1 {
        return false;
    }
    let mut changed = false;
    let mut other_names: Vec<(String, String)> = Vec::new();
    let mut kept: Vec<StorageLocation> = Vec::with_capacity(state.locations.len());
    for location in std::mem::take(&mut state.locations) {
        let Some(at) = kept.iter().position(|l| operator_locations::same(&l.path, &location.path)) else {
            kept.push(location);
            continue;
        };
        changed |= at > 0;
        // A mirror of a directory into itself is none.
        if kept[at].role == LocationRole::Backup && location.role == LocationRole::Primary {
            kept[at] = StorageLocation { path: kept[at].path.clone(), ..location.clone() };
        }
        other_names.push((location.path, kept[at].path.clone()));
    }
    // Those that wait are judged with the others where customers share the
    // server; elsewhere nothing looks at them.
    if guarded {
        for location in std::mem::take(&mut state.held_locations) {
            match kept.iter().position(|l| operator_locations::same(&l.path, &location.path)) {
                Some(at) => {
                    changed = true;
                    other_names.push((location.path, kept[at].path.clone()));
                }
                None => state.held_locations.push(location),
            }
        }
    }
    state.locations = kept;
    for (from, to) in other_names {
        if from != to {
            warn!("the storage locations {to} and {from} of the database in {root} are one directory: it is {to} from now on");
            rename_location(state, root, &from, &to);
        }
    }
    changed
}

/// Calls the directory `from` `to` wherever the pool of the database at
/// `root` names it. The maps of its partitioned tables go on naming `from`,
/// so that is written down as a restore does: a link nothing names any more
/// may be removed.
fn rename_location(state: &mut PoolState, root: &str, from: &str, to: &str) {
    for location in state.locations.iter_mut().chain(&mut state.held_locations) {
        if location.path == from {
            location.path = to.to_string();
        }
    }
    for spec in state.placements.values_mut() {
        if TableBackend::parse(spec).directory() == Some(from) {
            *spec = to.to_string();
        }
    }
    for at in state.held_tables.values_mut().chain(state.aliases.iter_mut().map(|(_, now)| now)) {
        if *at == from {
            *at = to.to_string();
        }
    }
    if !operator_locations::own_uids(root).is_empty() {
        state.aliases.retain(|(was, _)| was != from);
        state.aliases.push((from.to_string(), to.to_string()));
    }
}

/// Whether two paths are one directory, whatever each is called.
pub(crate) fn same_place(a: &str, b: &str) -> bool {
    operator_locations::same(a, b)
}

/// The name the directory `path` has in this process, when it is open here
/// under another one: a log is found by its directory's name, and two logs
/// over one file overwrite each other.
fn name_in_use(path: &str) -> Option<String> {
    if crate::core::wal::wal_for(path).is_some() {
        return None;
    }
    crate::core::wal::registered().into_iter().map(|(dir, _)| dir).find(|dir| operator_locations::same(dir, path))
}

/// What a restore into a new directory names the subdirectory a location's
/// files are placed in. They cannot go back where they came from: that is the
/// source's disk, still in use.
pub const RESTORED_LOCATION_PREFIX: &str = "pool-location-";

/// The file every database's directory holds (`catalog::DATABASE_MARKER_FILE`).
const DATABASE_MARKER_FILE: &str = "db_data_schema.db";

/// Whose a directory is that a database's pool names as a location.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Whose {
    /// Nothing says that it is another database's.
    Free,
    /// It holds a database's catalogue and nothing says which one's, as a
    /// mirror does; or its path cannot be followed now. The operator can tell.
    Unknown,
    /// It is or lies in another database's directory, or holds this one's.
    Another,
}

/// Whose the directory `path` is, for the database at `root`.
///
/// Databases are directories side by side in the default database's own
/// (`<data>/<name>`), and none is in another customer's. A mirror (`BACKUP`
/// role) elsewhere looks like a database too, being a copy of one, so only a
/// location for tables is held to that there: one that was this database's
/// mirror and one that was another's look alike.
fn whose(root: &str, path: &str, role: LocationRole) -> Whose {
    let is_database = |dir: &Path| dir.join(DATABASE_MARKER_FILE).exists();
    if Path::new(path).components().any(|c| matches!(c, std::path::Component::ParentDir))
        && std::fs::canonicalize(path).is_err()
    {
        return Whose::Unknown;
    }
    // As the file system has them, so a link is no way in.
    let (root, path) = (operator_locations::real(Path::new(root)), operator_locations::real(Path::new(path)));
    if path == root {
        return Whose::Free;
    }
    if root.starts_with(&path) {
        return Whose::Another;
    }
    let beside = root.parent().filter(|p| is_database(p));
    if beside.is_some() && path.starts_with(&root) {
        return Whose::Free;
    }
    // Where the databases are: beside a customer's, in the default one's.
    if let Ok(rest) = path.strip_prefix(beside.unwrap_or(&root))
        && let Some(first) = rest.components().next()
    {
        // A location a restore put there is none, whatever it holds.
        let restored = first.as_os_str().to_string_lossy().starts_with(RESTORED_LOCATION_PREFIX);
        if !restored && is_database(&beside.unwrap_or(&root).join(first)) {
            return Whose::Another;
        }
    }
    if role == LocationRole::Primary && is_database(&path) { says_whose(&root, &path) } else { Whose::Free }
}

/// Whose the directory `path`, which has a catalogue, says it is: by a pool
/// file written for it, or by its identity.
fn says_whose(root: &Path, path: &Path) -> Whose {
    use crate::core::database::identity;
    if pool_file_root(path).is_some_and(|at| same_directory(&at, &path.to_string_lossy())) {
        return Whose::Another;
    }
    match (identity::read(path), identity::read(root)) {
        (Ok(Some(there)), Ok(Some(own))) if there == own => Whose::Free,
        (Ok(Some(_)), Ok(_)) => Whose::Another,
        _ => Whose::Unknown,
    }
}

/// Picks a directory for a new table.
fn choose(state: &PoolState, root: &str, partitions: &HashMap<String, u64>) -> String {
    let candidates: Vec<&StorageLocation> = state
        .locations
        .iter()
        .filter(|l| l.takes_new() && l.role == LocationRole::Primary)
        .collect();

    if candidates.is_empty() {
        // Every primary disabled. The root is still a directory this database
        // owns, and a `CREATE TABLE` that fails because of a placement setting
        // is worse than one that lands somewhere defensible.
        warn!("no enabled primary storage location; placing in {}", root);
        return root.to_string();
    }
    if candidates.len() == 1 {
        return candidates[0].path.clone();
    }

    // Anything below the floor is out of the running. If that empties the list
    // the floor is ignored rather than the statement failed — see the module
    // docs.
    let roomy: Vec<&&StorageLocation> = candidates
        .iter()
        .filter(|l| available_bytes(&l.path).is_none_or(|free| free >= state.min_free_bytes))
        .collect();
    let pool: Vec<&&StorageLocation> = if roomy.is_empty() {
        warn!(
            "every storage location is below the {} byte floor; placing in the emptiest",
            state.min_free_bytes
        );
        candidates.iter().collect()
    } else {
        roomy
    };

    match state.policy {
        PlacementPolicy::Primary => pool[0].path.clone(),
        PlacementPolicy::RoundRobin => {
            // Fewest tables wins; declaration order breaks ties, which makes
            // the choice a function of state on disk rather than of how many
            // tables this process happens to have created.
            // Counts come from the placement map, which records every table
            // placed since the pool file existed — the root's included, which
            // is what makes this policy able to leave the root at all. Tables
            // older than the file have no line and are undercounted against the
            // root; the effect is a bias towards the other locations until they
            // catch up, which is the direction an operator adding a disk wants.
            // Materialized partitions count beside tables (§6.1 of
            // docs/partitioning.md): a location full of partitions is not
            // empty to this policy.
            let counted = |path: &str| {
                state.placements.values().filter(|at| *at == path).count() as u64
                    + partitions.get(path).copied().unwrap_or(0)
            };
            pool.iter()
                .min_by_key(|l| counted(&l.path))
                .map(|l| l.path.clone())
                .unwrap_or_else(|| root.to_string())
        }
        PlacementPolicy::FreeSpace => pool
            .iter()
            .max_by_key(|l| {
                available_bytes(&l.path)
                    .unwrap_or(0)
                    .saturating_mul(l.weight.max(1) as u64)
            })
            .map(|l| l.path.clone())
            .unwrap_or_else(|| root.to_string()),
    }
}

fn sum_partitions(by_table: &HashMap<u64, HashMap<String, u64>>) -> HashMap<String, u64> {
    let mut totals: HashMap<String, u64> = HashMap::new();
    for counts in by_table.values() {
        for (path, n) in counts {
            *totals.entry(path.clone()).or_insert(0) += n;
        }
    }
    totals
}

/// Partition data files (`__pt_<uid>_<pid>.db` and its pointers file) in
/// `dir` of the tables `counts` takes, asked once for each.
fn partition_data_files(dir: &Path, counts: impl Fn(u64) -> bool) -> io::Result<usize> {
    let mut n = 0;
    let mut asked: HashMap<u64, bool> = HashMap::new();
    for entry in std::fs::read_dir(dir)? {
        let Ok(name) = entry?.file_name().into_string() else {
            continue;
        };
        if let Some(crate::core::partition::files::PartFile::Data { uid, .. }) =
            crate::core::partition::files::parse_name(&name)
            && *asked.entry(uid).or_insert_with(|| counts(uid))
        {
            n += 1;
        }
    }
    Ok(n)
}

/// Picks a directory for a partition (see [`StorageManager::deal_partition`]).
///
/// The candidates are [`choose`]'s: enabled primaries, those below
/// `min_free_bytes` left out unless that leaves none. Ties go to declaration
/// order, so the choice is a function of what is on disk.
fn deal(state: &PoolState, root: &str, partitions: &HashMap<String, u64>) -> String {
    let candidates: Vec<&StorageLocation> = state
        .locations
        .iter()
        .filter(|l| l.takes_new() && l.role == LocationRole::Primary)
        .collect();
    if candidates.is_empty() {
        return root.to_string();
    }
    if candidates.len() == 1 {
        return candidates[0].path.clone();
    }
    let roomy: Vec<&StorageLocation> = candidates
        .iter()
        .copied()
        .filter(|l| available_bytes(&l.path).is_none_or(|free| free >= state.min_free_bytes))
        .collect();
    let pool = if roomy.is_empty() { candidates } else { roomy };
    let held = |path: &str| partitions.get(path).copied().unwrap_or(0);

    match state.policy {
        PlacementPolicy::Primary => pool[0].path.clone(),
        PlacementPolicy::RoundRobin => {
            let tables = |path: &str| state.placements.values().filter(|at| *at == path).count() as u64;
            pool.iter()
                .min_by_key(|l| tables(&l.path) + held(&l.path))
                .map(|l| l.path.clone())
                .unwrap_or_else(|| root.to_string())
        }
        PlacementPolicy::FreeSpace => {
            // Each location's share is proportional to available bytes times
            // weight; the next partition goes where `(held + 1) / share` is
            // least, compared crosswise so nothing divides. A location whose
            // free space cannot be read has no share and is taken only when
            // no location has one.
            let share = |l: &StorageLocation| {
                available_bytes(&l.path).unwrap_or(0) as u128 * l.weight.max(1) as u128
            };
            let mut best: Option<&StorageLocation> = None;
            for &l in &pool {
                best = match best {
                    None => Some(l),
                    Some(b) => {
                        let (sl, sb) = (share(l), share(b));
                        let better = match (sl, sb) {
                            (0, 0) => held(&l.path) < held(&b.path),
                            (0, _) => false,
                            (_, 0) => true,
                            _ => (held(&l.path) as u128 + 1) * sb < (held(&b.path) as u128 + 1) * sl,
                        };
                        Some(if better { l } else { b })
                    }
                };
            }
            best.map(|l| l.path.clone()).unwrap_or_else(|| root.to_string())
        }
    }
}

/// Replays `path`'s log and installs it, or says why the location cannot be used.
///
/// A log recovery refuses (a contested file id, one that cannot be read) is
/// left on disk untouched, and carrying on without it is what must not happen:
/// writes would land on the bytes its records describe, and the replay that
/// runs once the cause is cleared would put the older records back over them.
/// The caller refuses instead.
///
/// Asking for the log, replaying it and installing it are one step: of two
/// databases that open at once with this location, the second uses the log the
/// first installed.
fn recover_location(path: &str) -> Result<(), String> {
    let location_lock = crate::core::database::opening::location_lock(path);
    let _alone = location_lock.lock();
    if crate::core::wal::wal_for(path).is_some() {
        return Ok(());
    }
    let (wal, stats) = crate::core::wal::open_and_recover(path).map_err(|e| {
        format!(
            "storage location {path} cannot be used: WAL recovery failed ({e}). Its log \
             was left as it was; the writes it holds are not on disk until it replays. \
             Resolve the cause and retry — deleting the log discards those writes."
        )
    })?;
    if stats.applied > 0 || stats.rolled_back > 0 {
        info!(
            "WAL recovery in {}: applied {}, rolled back {}",
            path, stats.applied, stats.rolled_back
        );
    }
    if crate::wal_enabled() {
        crate::core::wal::install_for(path, wal);
    }
    Ok(())
}

/// Trims trailing separators so that `/mnt/b` and `/mnt/b/` are one location.
///
/// Without this the same directory could be added twice, and the second copy
/// would take placements the first could not find.
pub fn normalize(path: &str) -> String {
    let trimmed = path.trim().trim_matches('"').trim_matches('\'').trim();
    let trimmed = trimmed.trim_end_matches(['/', '\\']);
    if trimmed.is_empty() {
        // Everything was separators: this is the filesystem root, which is a
        // real directory and must not normalise to the empty string.
        return path.trim().chars().take(1).collect();
    }
    trimmed.to_string()
}

/// Whether `outer` contains `inner` as a directory.
///
/// Compared per path component, so `/data/db2` is not "inside" `/data/db`.
fn contains_path(outer: &str, inner: &str) -> bool {
    let outer = Path::new(outer);
    let inner = Path::new(inner);
    inner.starts_with(outer) && inner != outer
}

/// Bytes an unprivileged process can still write to the filesystem holding
/// `path`, or `None` when that cannot be determined.
#[cfg(unix)]
pub fn available_bytes(path: &str) -> Option<u64> {
    statvfs(path).map(|s| (s.f_bavail as u64).saturating_mul(s.f_frsize as u64))
}

/// Size of the filesystem holding `path`.
#[cfg(unix)]
pub fn total_bytes(path: &str) -> Option<u64> {
    statvfs(path).map(|s| (s.f_blocks as u64).saturating_mul(s.f_frsize as u64))
}

#[cfg(unix)]
fn statvfs(path: &str) -> Option<libc::statvfs> {
    let c_path = std::ffi::CString::new(path).ok()?;
    // SAFETY: `statvfs` writes the whole struct on success and reads only the
    // NUL-terminated path; the zeroed value is a valid initial state for a
    // plain-old-data struct of integers.
    let mut out: libc::statvfs = unsafe { std::mem::zeroed() };
    let rc = unsafe { libc::statvfs(c_path.as_ptr(), &mut out) };
    (rc == 0).then_some(out)
}

/// Bytes the caller can still write to the volume holding `path` (its quota
/// counted), from `GetDiskFreeSpaceExW`.
#[cfg(windows)]
pub fn available_bytes(path: &str) -> Option<u64> {
    disk_free_space(path).map(|(available, _)| available)
}

#[cfg(windows)]
pub fn total_bytes(path: &str) -> Option<u64> {
    disk_free_space(path).map(|(_, total)| total)
}

/// `(available to the caller, total)` for the volume holding `path`, which
/// must exist.
#[cfg(windows)]
fn disk_free_space(path: &str) -> Option<(u64, u64)> {
    use std::os::windows::ffi::OsStrExt;
    unsafe extern "system" {
        fn GetDiskFreeSpaceExW(dir: *const u16, available: *mut u64, total: *mut u64, free: *mut u64) -> i32;
    }
    if !Path::new(path).exists() {
        return None;
    }
    let wide: Vec<u16> = std::ffi::OsStr::new(path).encode_wide().chain(std::iter::once(0)).collect();
    let (mut available, mut total, mut free) = (0u64, 0u64, 0u64);
    // SAFETY: a NUL-terminated wide path and three out-parameters the call
    // fills on success.
    let ok = unsafe { GetDiskFreeSpaceExW(wide.as_ptr(), &mut available, &mut total, &mut free) };
    (ok != 0).then_some((available, total))
}

/// No implementation on this platform, so the space-aware policy degrades to
/// round-robin rather than to a wrong answer — `choose` treats `None` as "not
/// known to be full".
#[cfg(not(any(unix, windows)))]
pub fn available_bytes(_path: &str) -> Option<u64> {
    None
}

#[cfg(not(any(unix, windows)))]
pub fn total_bytes(_path: &str) -> Option<u64> {
    None
}

/// Identifies the filesystem `path` sits on, so that two locations on one disk
/// are not counted as two disks.
///
/// Two directories on the same filesystem report the same free space, and
/// adding those figures together claims twice the room the machine has. That is
/// not a cosmetic error: it is the number an operator decides against when
/// asking whether a database will fit.
#[cfg(unix)]
pub fn filesystem_id(path: &str) -> Option<u64> {
    use std::os::unix::fs::MetadataExt;
    std::fs::metadata(path).ok().map(|meta| meta.dev())
}

/// The volume serial number of the volume holding `path`.
#[cfg(windows)]
pub fn filesystem_id(path: &str) -> Option<u64> {
    crate::core::sync_path::volume_and_index(Path::new(path)).ok().map(|(volume, _)| volume)
}

#[cfg(not(any(unix, windows)))]
pub fn filesystem_id(_path: &str) -> Option<u64> {
    None
}

/// Renders a byte count the way an operator reads one.
pub fn human_bytes(bytes: u64) -> String {
    const UNITS: [&str; 6] = ["B", "KiB", "MiB", "GiB", "TiB", "PiB"];
    let mut value = bytes as f64;
    let mut unit = 0;
    while value >= 1024.0 && unit < UNITS.len() - 1 {
        value /= 1024.0;
        unit += 1;
    }
    if unit == 0 {
        format!("{} {}", bytes, UNITS[0])
    } else {
        format!("{:.1} {}", value, UNITS[unit])
    }
}

/// Parses `512`, `512MB`, `2GiB` — what an operator types for a byte floor.
pub fn parse_bytes(text: &str) -> Option<u64> {
    let text = text.trim().trim_matches('\'').trim_matches('"').trim();
    let digits: String = text.chars().take_while(|c| c.is_ascii_digit()).collect();
    if digits.is_empty() {
        return None;
    }
    let value: u64 = digits.parse().ok()?;
    let suffix = text[digits.len()..].trim().to_ascii_lowercase();
    let scale = match suffix.as_str() {
        "" | "b" => 1u64,
        "k" | "kb" | "kib" => 1024,
        "m" | "mb" | "mib" => 1024 * 1024,
        "g" | "gb" | "gib" => 1024 * 1024 * 1024,
        "t" | "tb" | "tib" => 1024u64 * 1024 * 1024 * 1024,
        _ => return None,
    };
    value.checked_mul(scale)
}
