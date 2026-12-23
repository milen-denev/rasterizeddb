//! Opening the databases of a catalogue: one at a time per storage location,
//! several databases at once otherwise.
//!
//! A database's open replays its logs, builds its tables and reads its
//! catalogue, and none of that is another database's: opened one after the
//! other, a server with fifty of them waits for the disk fifty times. What two
//! databases can share is kept out of each other's way here:
//!
//! - **A storage location** has one log for every database with tables there.
//!   The first to come replays and installs it and the rest use that one
//!   ([`location_lock`]): replayed twice, the second replay would truncate the
//!   log the first had already installed and put old bytes over new ones.
//! - **Databases with a location in common**, or with one in another's
//!   directory, or with key/value stores, open one after the other in the
//!   order of their names ([`groups`]), so which of them is refused, when one
//!   must be, is the same at every start.
//!
//! `--open-parallel` says how many open at once: 0 (the default) decides from
//! the cores and the memory, never more than [`MOST`]; 1 opens them one after
//! the other, as through 1.2.9.

use std::collections::HashMap;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock, Weak};

use parking_lot::Mutex;

use super::Database;
use super::catalog::DatabaseCatalog;

/// The most databases opened at once, whatever is asked for: each holds its
/// replay's buffers and its tables' descriptors while it opens.
pub const MOST: usize = 8;

/// What a database's open is counted as when memory decides how many run.
const MEMORY_EACH: u64 = 256 << 20;

static AT_ONCE: AtomicUsize = AtomicUsize::new(0);

/// Sets how many databases open at once: 0 decides by itself, 1 opens them one
/// after the other.
pub fn set_open_parallel(n: usize) {
    AT_ONCE.store(n.min(MOST), Ordering::Relaxed);
}

/// How many databases open at once here and now.
pub(crate) fn open_parallel() -> usize {
    match AT_ONCE.load(Ordering::Relaxed) {
        0 => {
            // On one thread nothing runs beside anything.
            let Ok(handle) = tokio::runtime::Handle::try_current() else { return 1 };
            if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::CurrentThread {
                return 1;
            }
            automatic(handle.metrics().num_workers(), crate::core::memory_guard::available_memory())
        }
        n => n,
    }
}

/// How many key services are asked at once: they are waited for, not worked
/// for, so neither cores nor memory limit them.
#[cfg(feature = "tde")]
pub(crate) fn keys_at_once() -> usize {
    match AT_ONCE.load(Ordering::Relaxed) {
        0 => MOST,
        n => n,
    }
}

/// Two at least: an open waits for the disk most of its time.
fn automatic(workers: usize, memory: Option<u64>) -> usize {
    let by_memory = memory.map_or(MOST, |m| usize::try_from(m / MEMORY_EACH).unwrap_or(MOST));
    workers.min(by_memory).clamp(2, MOST)
}

// ------------------------------------------------------- one per location

/// `path` as the file system has it, so a link or another spelling is no other
/// place. For one that is not there, what is of it.
fn real(path: &Path) -> PathBuf {
    if let Ok(found) = std::fs::canonicalize(path) {
        return found;
    }
    match (path.parent(), path.file_name()) {
        (Some(parent), Some(name)) if !parent.as_os_str().is_empty() => real(parent).join(name),
        _ => path.to_path_buf(),
    }
}

/// The lock of the storage location at `path`: held around asking whether its
/// log is installed, replaying it and installing it, so those are one step.
///
/// Never held across an `await`, and nothing taken inside takes another
/// location's.
pub(crate) fn location_lock(path: &str) -> Arc<Mutex<()>> {
    static LOCATIONS: OnceLock<Mutex<HashMap<PathBuf, Weak<Mutex<()>>>>> = OnceLock::new();
    let key = real(Path::new(path));
    let mut locations = LOCATIONS.get_or_init(Default::default).lock();
    if let Some(held) = locations.get(&key).and_then(Weak::upgrade) {
        return held;
    }
    // Only those somebody holds stay in the map.
    locations.retain(|_, lock| lock.strong_count() > 0);
    let lock = Arc::new(Mutex::new(()));
    locations.insert(key, Arc::downgrade(&lock));
    lock
}

// ------------------------------------------------------ who opens with whom

/// Every directory the pool file of the database at `dir` names, a removed or
/// unconfirmed location's too: any field with a separator in it. `None` when
/// the file is there and cannot be read.
#[cfg(feature = "storage_pools")]
fn locations_of(dir: &Path) -> Option<Vec<PathBuf>> {
    let text = match std::fs::read_to_string(dir.join(crate::core::storage::POOL_FILE)) {
        Ok(text) => text,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Some(Vec::new()),
        Err(_) => return None,
    };
    let mut named: Vec<PathBuf> = text
        .lines()
        .filter(|line| !line.trim_start().starts_with('#'))
        .flat_map(|line| line.split('\t'))
        .filter(|field| field.contains(['/', '\\']))
        .map(|field| real(Path::new(&crate::core::storage::normalize(field))))
        .collect();
    named.sort();
    named.dedup();
    Some(named)
}

#[cfg(not(feature = "storage_pools"))]
fn locations_of(_dir: &Path) -> Option<Vec<PathBuf>> {
    Some(Vec::new())
}

/// Whether the database at `dir` has key/value stores of its own naming.
#[cfg(all(feature = "storage_pools", feature = "kv_storage"))]
fn names_stores(dir: &Path) -> bool {
    dir.join(crate::core::storage::kv_registry::KV_FILE).exists()
}

#[cfg(not(all(feature = "storage_pools", feature = "kv_storage")))]
fn names_stores(_dir: &Path) -> bool {
    false
}

/// `names` (databases in directories of `root`) in the groups that open one
/// after the other: those with a location in common, or with one in, or
/// around, another's directory, and those with key/value stores, which may
/// name the same one. Names are in order within a group, and the groups by
/// their first.
pub(crate) fn groups(root: &Path, mut names: Vec<String>) -> Vec<Vec<String>> {
    names.sort();
    names.dedup();
    let mut sets = Sets((0..names.len()).collect());
    // Whose a directory is: its first owner, the others joined with it.
    let mut owners: HashMap<PathBuf, usize> = HashMap::new();
    let mut paths: Vec<(PathBuf, usize)> = Vec::new();
    // Those that may share what this cannot see.
    let mut unseen: Option<usize> = None;
    let root = real(root);
    for (i, name) in names.iter().enumerate() {
        let dir = root.join(name);
        let locations = locations_of(&dir);
        if locations.is_none() || names_stores(&dir) {
            sets.join(i, *unseen.get_or_insert(i));
        }
        for path in std::iter::once(real(&dir)).chain(locations.unwrap_or_default()) {
            match owners.get(&path) {
                Some(&owner) => sets.join(i, owner),
                None => {
                    owners.insert(path.clone(), i);
                    paths.push((path, i));
                }
            }
        }
    }
    for (path, i) in &paths {
        for around in path.ancestors().skip(1) {
            if let Some(&owner) = owners.get(around) {
                sets.join(*i, owner);
            }
        }
    }
    let mut out: Vec<Vec<String>> = Vec::new();
    let mut group_of: HashMap<usize, usize> = HashMap::new();
    for (i, name) in names.into_iter().enumerate() {
        let at = *group_of.entry(sets.of(i)).or_insert_with(|| {
            out.push(Vec::new());
            out.len() - 1
        });
        out[at].push(name);
    }
    out
}

/// Disjoint sets of indexes: each entry its parent, a set's own at its top.
struct Sets(Vec<usize>);

impl Sets {
    fn of(&mut self, mut i: usize) -> usize {
        while self.0[i] != i {
            self.0[i] = self.0[self.0[i]];
            i = self.0[i];
        }
        i
    }

    fn join(&mut self, a: usize, b: usize) {
        let (a, b) = (self.of(a), self.of(b));
        self.0[a] = b;
    }
}

// ------------------------------------------------------------ several at once

/// Runs `work` on every name, at most `at_once` groups beside each other and
/// each group's names in turn.
///
/// The answer is the one that taking the names in order gives, whatever
/// finished first: everything, or the error of the smallest name that has one.
/// After an error no larger name is begun. What is running then is waited for,
/// so nothing of this is still at work when the error is returned. With
/// `at_once` 1 nothing is spawned.
pub(crate) async fn in_groups<T, F, Fut>(
    groups: Vec<Vec<String>>,
    at_once: usize,
    work: F,
) -> Result<Vec<(String, T)>, (String, String)>
where
    T: Send + 'static,
    F: Fn(String) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<T, String>> + Send + 'static,
{
    if at_once <= 1 || groups.len() <= 1 {
        let mut names: Vec<String> = groups.into_iter().flatten().collect();
        names.sort();
        let mut done = Vec::with_capacity(names.len());
        for name in names {
            match work(name.clone()).await {
                Ok(value) => done.push((name, value)),
                Err(e) => return Err((name, e)),
            }
        }
        return Ok(done);
    }

    let work = Arc::new(work);
    let failed: Arc<Mutex<Option<(String, String)>>> = Arc::default();
    let mut done = Vec::new();
    let mut running = tokio::task::JoinSet::new();
    let mut waiting = groups.into_iter();
    loop {
        while running.len() < at_once {
            let Some(group) = waiting.next() else { break };
            let (work, failed) = (work.clone(), failed.clone());
            running.spawn(async move {
                let mut done = Vec::with_capacity(group.len());
                for name in group {
                    if failed.lock().as_ref().is_some_and(|(first, _)| *first < name) {
                        break;
                    }
                    match work(name.clone()).await {
                        Ok(value) => done.push((name, value)),
                        Err(e) => {
                            let mut failed = failed.lock();
                            if failed.as_ref().is_none_or(|(first, _)| name < *first) {
                                *failed = Some((name, e));
                            }
                            break;
                        }
                    }
                }
                done
            });
        }
        match running.join_next().await {
            Some(Ok(mut group)) => done.append(&mut group),
            Some(Err(e)) => match e.try_into_panic() {
                Ok(panic) => std::panic::resume_unwind(panic),
                Err(e) => return Err((String::new(), format!("it was not finished: {e}"))),
            },
            None => break,
        }
    }
    if let Some(failure) = failed.lock().take() {
        return Err(failure);
    }
    done.sort_by(|(a, _), (b, _)| a.cmp(b));
    Ok(done)
}

/// Each name a group of its own, for work that shares nothing.
pub(crate) fn apart(mut names: Vec<String>) -> Vec<Vec<String>> {
    names.sort();
    names.into_iter().map(|name| vec![name]).collect()
}

// ---------------------------------------------------- read before the first

/// Reads the catalogue registries of every database in `catalog`, several
/// databases at once, and returns when they are read or `within` is over,
/// whichever is first: what is left is read on while the server serves. False
/// when something was left. Nothing is read when `within` is zero.
///
/// The first statement of each database reads them otherwise. A database that
/// replicates is left to that: what its peers send is applied to its tables,
/// and names read now could be from before it. No sequence is read, for the
/// same reason: a counter read too early gives an id a second time.
pub async fn read_registries(catalog: &rclite::Arc<DatabaseCatalog>, within: std::time::Duration) -> bool {
    if within.is_zero() || replicates(catalog) {
        return true;
    }
    let databases = catalog.clone();
    let reading = tokio::spawn(in_groups(apart(catalog.names()), open_parallel(), move |name| {
        let database = databases.get(&name).filter(|d| !d.replication.is_active());
        Box::pin(async move {
            if let Some(database) = database {
                read_registries_of(&database).await;
            }
            Ok(())
        })
    }));
    match tokio::time::timeout(within, reading).await {
        Ok(Ok(_)) => true,
        Ok(Err(e)) => {
            log::warn!("Reading the databases' catalogues before serving ended early: {e}");
            false
        }
        // The task goes on by itself.
        Err(_) => {
            log::info!("The databases' catalogues were not all read within {} ms; the rest are while serving", within.as_millis());
            false
        }
    }
}

fn replicates(catalog: &DatabaseCatalog) -> bool {
    #[cfg(feature = "sharding_raft")]
    if crate::core::shard::certified::enabled() {
        return true;
    }
    catalog.replicating()
}

/// Each by the call a statement makes, which reads what is due: one that
/// fails here is read again by the statement that needs it.
async fn read_registries_of(database: &rclite::Arc<Database>) {
    use crate::core::rql::{domains, functions, privileges, triggers, user_types, views};
    user_types::ensure_loaded(database).await;
    domains::ensure_loaded(database).await;
    views::may_name_a_view(database, "").await;
    functions::may_call_a_routine(database, "").await;
    triggers::may_have_triggers(database, "").await;
    let _ = privileges::load_shared(database, None).await;
}
