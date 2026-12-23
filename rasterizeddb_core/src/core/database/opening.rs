//! A storage location has one log for every database with tables there. The
//! first of them to open replays and installs it and the rest use that one:
//! replayed twice, the second replay would truncate the log the first had
//! already installed and put old bytes over new ones.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock, Weak};

use parking_lot::Mutex;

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
