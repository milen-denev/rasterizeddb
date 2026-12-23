//! One replay per storage location, however many databases open with it.

#[cfg(feature = "storage_pools")]
use std::path::Path;
use std::sync::Arc as StdArc;
#[cfg(feature = "storage_pools")]
use std::time::Duration;

use super::opening::location_lock;
#[cfg(feature = "storage_pools")]
use crate::core::wal;

// ------------------------------------------------------------- the location

#[test]
fn a_location_has_one_lock_however_it_is_spelled() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("disk");
    std::fs::create_dir(&dir).unwrap();
    let plain = location_lock(&dir.to_string_lossy());
    assert!(StdArc::ptr_eq(&plain, &location_lock(&format!("{}/", dir.display()))));
    assert!(StdArc::ptr_eq(&plain, &location_lock(&format!("{}/../disk", dir.display()))));
    #[cfg(unix)]
    {
        let link = tmp.path().join("link");
        std::os::unix::fs::symlink(&dir, &link).unwrap();
        assert!(StdArc::ptr_eq(&plain, &location_lock(&link.to_string_lossy())));
    }
    assert!(!StdArc::ptr_eq(&plain, &location_lock(&tmp.path().join("other").to_string_lossy())));
}

/// Two pools open at once over one location whose log has a record to replay.
/// Each writes a record of its own as soon as it is open: a second replay
/// would truncate the log the first installed, and one of them would be gone.
#[cfg(feature = "storage_pools")]
#[test]
fn a_location_two_databases_open_at_once_is_replayed_once() {
    use crate::core::storage::{LocationRole, StorageManager};
    use crate::core::wal::{DEFAULT_WAL_NAME, Wal};

    const ROUNDS: usize = 100;
    let tmp = tempfile::Builder::new().prefix("rastdb_shared_").tempdir().unwrap();
    let path = |name: &str| tmp.path().join(name).to_string_lossy().into_owned();
    let (one, two, disk) = (path("one"), path("two"), path("disk"));
    for root in [&one, &two] {
        std::fs::create_dir_all(root).unwrap();
        let pool = StorageManager::open(root);
        pool.add_location(&disk, LocationRole::Primary, 1, true).unwrap();
    }
    let file = Path::new(&disk).join("a.db");
    let id = wal::file_id_for_name("a.db");
    let started = std::time::Instant::now();
    for round in 0..ROUNDS {
        // Bounded in time as well: a slow disk ends early, not the run.
        if started.elapsed() > Duration::from_secs(60) {
            assert!(round > 5, "{round} rounds in a minute");
            break;
        }
        let _ = wal::remove_for(&disk);
        let _ = std::fs::remove_file(Path::new(&disk).join(DEFAULT_WAL_NAME));
        std::fs::write(&file, b"aaaaaaaa").unwrap();
        Wal::open(Path::new(&disk).join(DEFAULT_WAL_NAME)).unwrap().log_and_commit(id, 0, b"XX").unwrap();

        let together = std::sync::Barrier::new(2);
        std::thread::scope(|s| {
            for (root, offset, bytes) in [(&one, 2, b"11"), (&two, 4, b"22")] {
                let (together, disk) = (&together, &disk);
                s.spawn(move || {
                    together.wait();
                    let _pool = StorageManager::open(root);
                    wal::wal_for(disk).expect("the location's log").log_and_commit(id, offset, bytes).unwrap();
                });
            }
        });
        assert!(std::fs::read(&file).unwrap().starts_with(b"XX"), "round {round}: the planted record was not replayed");

        // What both logged is still in the log: replayed, it is in the file.
        let _ = wal::remove_for(&disk);
        drop(wal::open_and_recover(&disk).unwrap());
        assert_eq!(
            String::from_utf8_lossy(&std::fs::read(&file).unwrap()),
            "XX1122aa",
            "round {round}: a record logged after the location opened was lost"
        );
    }
    let _ = wal::remove_for(&disk);
}
