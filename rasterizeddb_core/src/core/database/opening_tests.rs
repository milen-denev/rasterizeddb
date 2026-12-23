//! Databases opened several at once: one replay per storage location, the
//! same error whatever finished first, and every row where it was.

use std::path::Path;
use std::sync::Arc as StdArc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use rclite::Arc;

use super::opening::{apart, groups, in_groups, location_lock};
use crate::core::database::Database;
use crate::core::database::catalog::DatabaseCatalog;
use crate::core::wal;

fn init_globals() {
    let _ = crate::MAX_PERMITS_THREADS.set(4);
    let _ = crate::BATCH_SIZE.set(10_000);
}

fn names(of: &[&str]) -> Vec<String> {
    of.iter().map(|n| n.to_string()).collect()
}

async fn ok(db: &Arc<Database>, sql: &str) -> Vec<u8> {
    use crate::core::rql::{executor, lexer_s1::recognize_query_purpose};
    let out = executor::execute(recognize_query_purpose(sql).expect("parse"), db.clone()).await;
    assert!(out.first() != Some(&3), "{sql}: {}", String::from_utf8_lossy(&out));
    out
}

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

// ---------------------------------------------------------------- the groups

#[test]
fn databases_that_share_nothing_open_apart() {
    let tmp = tempfile::tempdir().unwrap();
    for name in ["a", "b", "c"] {
        std::fs::create_dir(tmp.path().join(name)).unwrap();
    }
    assert_eq!(groups(tmp.path(), names(&["c", "a", "b"])), [names(&["a"]), names(&["b"]), names(&["c"])]);
    assert!(groups(tmp.path(), Vec::new()).is_empty());
}

#[cfg(feature = "storage_pools")]
#[test]
fn databases_that_share_a_location_open_in_turn() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("root");
    let disk = tmp.path().join("disk");
    let pool = |name: &str, locations: &[std::path::PathBuf]| {
        let dir = root.join(name);
        std::fs::create_dir_all(&dir).unwrap();
        let lines: Vec<String> = locations
            .iter()
            .map(|l| format!("location\tprimary\t1\ttrue\t{}\n", l.display()))
            .collect();
        std::fs::write(dir.join(crate::core::storage::POOL_FILE), format!("version\t1\n{}", lines.concat())).unwrap();
    };
    std::fs::create_dir_all(&disk).unwrap();
    pool("a", &[]);
    // The same place spelled twice, and one that is not there yet.
    pool("b", &[disk.clone()]);
    pool("c", &[tmp.path().join("missing")]);
    pool("d", &[tmp.path().join("root").join("..").join("disk")]);
    // Inside another database's directory, and inside another's location.
    pool("e", &[root.join("a").join("spare")]);
    pool("f", &[tmp.path().join("missing").join("deeper")]);
    pool("g", &[tmp.path().join("own")]);
    let all = names(&["a", "b", "c", "d", "e", "f", "g"]);
    assert_eq!(
        groups(&root, all.clone()),
        [names(&["a", "e"]), names(&["b", "d"]), names(&["c", "f"]), names(&["g"])]
    );
    // One around every database's directory keeps them all in turn.
    pool("g", &[tmp.path().to_path_buf()]);
    assert_eq!(groups(&root, all.clone()), [all]);
}

#[cfg(all(feature = "storage_pools", feature = "kv_storage"))]
#[test]
fn databases_with_stores_open_in_turn() {
    let tmp = tempfile::tempdir().unwrap();
    for name in ["a", "b", "c"] {
        std::fs::create_dir(tmp.path().join(name)).unwrap();
    }
    for name in ["a", "c"] {
        std::fs::write(tmp.path().join(name).join(crate::core::storage::kv_registry::KV_FILE), "version\t1\n").unwrap();
    }
    assert_eq!(groups(tmp.path(), names(&["a", "b", "c"])), [names(&["a", "c"]), names(&["b"])]);
}

// ---------------------------------------------------------- several at once

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_more_run_at_once_than_asked_for() {
    for at_once in [1, 3, 8] {
        let (now, most) = (StdArc::new(AtomicUsize::new(0)), StdArc::new(AtomicUsize::new(0)));
        let all: Vec<String> = (0..20).map(|n| format!("db{n:02}")).collect();
        let (running, peak) = (now.clone(), most.clone());
        let done = in_groups(apart(all.clone()), at_once, move |name| {
            let (running, peak) = (running.clone(), peak.clone());
            async move {
                peak.fetch_max(running.fetch_add(1, Ordering::SeqCst) + 1, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(5)).await;
                running.fetch_sub(1, Ordering::SeqCst);
                Ok::<_, String>(name.len())
            }
        })
        .await
        .unwrap();
        assert_eq!(done.iter().map(|(n, _)| n.clone()).collect::<Vec<_>>(), all);
        let most = most.load(Ordering::SeqCst);
        assert!(most <= at_once && (at_once == 1 || most > 1), "{most} ran at once of {at_once}");
        assert_eq!(now.load(Ordering::SeqCst), 0);
    }
}

/// `c` fails at once and `b` late: what is said is `b`, as one after the
/// other says it, and it is said once `b` and `a` are done.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_error_is_the_smallest_name_s() {
    for at_once in [1, 2, 4] {
        let begun = StdArc::new(parking_lot::Mutex::new(Vec::new()));
        let seen = begun.clone();
        // `a` and `z` share something, so `z` comes after `a`.
        let of = vec![names(&["a", "z"]), names(&["b"]), names(&["c"]), names(&["d"]), names(&["e"])];
        let error = in_groups(of, at_once, move |name| {
            let seen = seen.clone();
            async move {
                seen.lock().push(name.clone());
                match name.as_str() {
                    "b" => {
                        tokio::time::sleep(Duration::from_millis(30)).await;
                        Err("late".to_string())
                    }
                    "c" => Err("early".to_string()),
                    _ => Ok(()),
                }
            }
        })
        .await
        .unwrap_err();
        assert_eq!(error, ("b".to_string(), "late".to_string()), "{at_once} at once");
        let begun = begun.lock();
        assert!(begun.contains(&"a".to_string()) && begun.contains(&"b".to_string()), "{begun:?}");
        if at_once == 1 {
            assert_eq!(*begun, names(&["a", "b"]));
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_panic_is_the_caller_s() {
    let caught = tokio::spawn(in_groups(apart(names(&["a", "b"])), 2, |name| async move {
        if name == "b" {
            panic!("b's own");
        }
        Ok::<(), String>(())
    }))
    .await
    .unwrap_err();
    assert_eq!(caught.into_panic().downcast_ref::<&str>(), Some(&"b's own"));
}

// ------------------------------------------------------------- a catalogue

/// Two of ten databases have a log that cannot be read. The start is refused
/// for the first of them by name, every time; once they can be read, all ten
/// open with their rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_database_among_ten_stops_the_start() {
    init_globals();
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().to_string_lossy().into_owned();
    let ten: Vec<String> = (0..10).map(|n| format!("db{n}")).collect();
    let dir = |name: &str| Path::new(&root).join(name);
    let forget = || {
        let _ = wal::remove_for(&root);
        for name in &ten {
            let _ = wal::remove_for(&dir(name).to_string_lossy());
        }
    };
    {
        let catalogue = DatabaseCatalog::open(Some(&root), "main").await.unwrap();
        for name in &ten {
            catalogue.create(name).await.unwrap();
            let db = catalogue.get(name).unwrap();
            ok(&db, "CREATE TABLE t (id BIGSERIAL PRIMARY KEY, v VARCHAR)").await;
            ok(&db, &format!("INSERT INTO t (v) VALUES ('row_of_{name}')")).await;
        }
    }
    forget();

    let refused = [dir("db3"), dir("db7")];
    wal::test_hooks::REFUSE_RECOVERY.lock().extend(refused.iter().cloned());
    let mut said = Vec::new();
    for _ in 0..5 {
        said.push(DatabaseCatalog::open(Some(&root), "main").await.err());
        forget();
    }
    wal::test_hooks::REFUSE_RECOVERY.lock().retain(|d| !refused.contains(d));
    for error in said {
        let error = error.expect("a catalogue opened over a log its recovery refused");
        assert!(error.contains(&*refused[0].to_string_lossy()) && error.contains("WAL recovery failed"), "{error}");
    }

    let catalogue = DatabaseCatalog::open(Some(&root), "main").await.unwrap();
    let mut expected = ten.clone();
    expected.push("main".to_string());
    assert_eq!(catalogue.names(), expected);
    for name in &ten {
        let db = catalogue.get(name).unwrap();
        let out = ok(&db, "SELECT v FROM t").await;
        let wanted = format!("row_of_{name}");
        assert!(out.windows(wanted.len()).any(|w| w == wanted.as_bytes()), "{name} opened without its row");
    }
}

/// What a database's first statement would read of its catalogue is read
/// before the server serves, within the time it is given and not at all when
/// that is none.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_registries_are_read_before_the_first_statement() {
    use super::opening::read_registries;
    use crate::core::rql::user_types::{EnumType, store};

    init_globals();
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().to_string_lossy().into_owned();
    let some = names(&["one", "two", "three"]);
    {
        let catalogue = DatabaseCatalog::open(Some(&root), "main").await.unwrap();
        for name in &some {
            let db = catalogue.create(name).await.unwrap();
            let mood = EnumType { name: format!("mood_{name}"), labels: names(&["sad", "ok"]) };
            store(&db, &mood, None, None).await.unwrap();
        }
    }
    let _ = wal::remove_for(&root);
    for name in &some {
        let _ = wal::remove_for(&tmp.path().join(name).to_string_lossy());
    }

    let catalogue = DatabaseCatalog::open(Some(&root), "main").await.unwrap();
    assert!(read_registries(&catalogue, Duration::ZERO).await);
    assert!(read_registries(&catalogue, Duration::from_secs(60)).await, "not read in a minute");
    for name in &some {
        let db = catalogue.get(name).unwrap();
        assert!(db.types.loaded.load(Ordering::Acquire) && db.domains.loaded.load(Ordering::Acquire), "{name}");
        assert!(db.types.contains(&format!("mood_{name}")), "{name}");
    }
    // Asked again it reads only what is due; too little time is no error.
    let _ = read_registries(&catalogue, Duration::from_nanos(1)).await;
}
