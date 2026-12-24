//! Tests for the pool itself. Placement, persistence, and the parsing that
//! stands between an operator and their disks.
//!
//! The mirror and the move are exercised from `tests/storage_pools.rs`, which
//! can open a whole database; nothing here needs one.

use super::*;

fn temp_root(tag: &str) -> String {
    let base = std::env::temp_dir().join(format!(
        "rdb_pool_{}_{}_{}",
        tag,
        std::process::id(),
        // Distinct per call within a process, so two tests in the same run do
        // not share a directory and see each other's pool file.
        NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    ));
    std::fs::create_dir_all(&base).unwrap();
    base.to_string_lossy().into_owned()
}

static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

#[test]
fn a_fresh_pool_holds_only_the_database_directory() {
    let root = temp_root("fresh");
    let pool = StorageManager::open(&root);

    assert!(!pool.is_active());
    assert_eq!(pool.policy(), PlacementPolicy::Primary);
    assert_eq!(pool.locations().len(), 1);
    assert!(pool.locations()[0].is_root);
    // No placement, so every table is a root table and nothing was written.
    assert!(pool.location_of("users").is_none());
    assert!(!std::path::Path::new(&root).join(POOL_FILE).exists());
}

#[test]
fn a_location_and_its_placements_survive_a_reopen() {
    let root = temp_root("persist");
    let second = format!("{}_second", root);

    {
        let pool = StorageManager::open(&root);
        pool.add_location(&second, LocationRole::Primary, 3, true)
            .unwrap();
        pool.set_policy(PlacementPolicy::RoundRobin);
        pool.set_min_free_bytes(7 * 1024 * 1024);
        pool.pin("users", &second).unwrap();
    }

    let pool = StorageManager::open(&root);
    assert_eq!(pool.policy(), PlacementPolicy::RoundRobin);
    assert_eq!(pool.min_free_bytes(), 7 * 1024 * 1024);
    assert_eq!(pool.location_of("users").as_deref(), Some(second.as_str()));

    let locations = pool.locations();
    assert_eq!(locations.len(), 2);
    assert_eq!(locations[1].location.path, second);
    assert_eq!(locations[1].location.weight, 3);
    assert_eq!(locations[1].location.role, LocationRole::Primary);

    std::fs::remove_dir_all(&second).ok();
}

/// The failure this whole file format exists to prevent: a table placed on a
/// second disk must still resolve there after a restart. Losing the placement
/// does not report an error — the table opens from the database directory and
/// reads as empty.
#[test]
fn a_placement_is_never_recomputed_from_the_policy() {
    let root = temp_root("stable");
    let a = format!("{}_a", root);
    let b = format!("{}_b", root);

    {
        let pool = StorageManager::open(&root);
        pool.add_location(&a, LocationRole::Primary, 1, true)
            .unwrap();
        pool.add_location(&b, LocationRole::Primary, 1, true)
            .unwrap();
        pool.pin("users", &a).unwrap();
        // A policy change after the fact must not move anything.
        pool.set_policy(PlacementPolicy::FreeSpace);
    }

    let pool = StorageManager::open(&root);
    assert_eq!(pool.location_of("users").as_deref(), Some(a.as_str()));

    std::fs::remove_dir_all(&a).ok();
    std::fs::remove_dir_all(&b).ok();
}

#[test]
fn round_robin_fills_the_emptiest_primary() {
    let root = temp_root("rr");
    let a = format!("{}_a", root);
    let b = format!("{}_b", root);

    let pool = StorageManager::open(&root);
    pool.add_location(&a, LocationRole::Primary, 1, true)
        .unwrap();
    pool.add_location(&b, LocationRole::Primary, 1, true)
        .unwrap();
    pool.set_policy(PlacementPolicy::RoundRobin);

    // The root counts as empty, so it takes the first; then a, then b, then
    // back to the root once the others have one each.
    let first = pool.place("t1").unwrap();
    let second = pool.place("t2").unwrap();
    let third = pool.place("t3").unwrap();

    let mut chosen = vec![first, second, third];
    chosen.sort();
    let mut expected = vec![root.clone(), a.clone(), b.clone()];
    expected.sort();
    assert_eq!(
        chosen, expected,
        "each primary should take one before any takes two"
    );

    std::fs::remove_dir_all(&a).ok();
    std::fs::remove_dir_all(&b).ok();
}

#[test]
fn a_backup_location_is_never_placed_into() {
    let root = temp_root("backup");
    let backup = format!("{}_backup", root);

    let pool = StorageManager::open(&root);
    pool.add_location(&backup, LocationRole::Backup, 1, true)
        .unwrap();
    pool.set_policy(PlacementPolicy::FreeSpace);

    for table in ["a", "b", "c"] {
        assert_eq!(
            pool.place(table).as_deref(),
            Some(root.as_str()),
            "a backup location holds mirrors, never a table's only copy"
        );
    }
    assert_eq!(pool.mirrors(), vec![backup.clone()]);

    std::fs::remove_dir_all(&backup).ok();
}

#[test]
fn a_disabled_location_keeps_its_tables_and_takes_no_new_ones() {
    let root = temp_root("drain");
    let second = format!("{}_second", root);

    let pool = StorageManager::open(&root);
    pool.add_location(&second, LocationRole::Primary, 1, true)
        .unwrap();
    pool.pin("users", &second).unwrap();
    pool.set_enabled(&second, false).unwrap();
    pool.set_policy(PlacementPolicy::RoundRobin);

    assert_eq!(pool.location_of("users").as_deref(), Some(second.as_str()));
    assert_eq!(pool.place("fresh").as_deref(), Some(root.as_str()));

    std::fs::remove_dir_all(&second).ok();
}

#[test]
fn a_location_still_holding_tables_cannot_be_dropped() {
    let root = temp_root("holding");
    let second = format!("{}_second", root);

    let pool = StorageManager::open(&root);
    pool.add_location(&second, LocationRole::Primary, 1, true)
        .unwrap();
    pool.pin("users", &second).unwrap();

    let refused = pool.drop_location(&second).unwrap_err();
    assert!(
        refused.contains("users"),
        "the message should name what is in the way: {refused}"
    );

    pool.pin("users", &root).unwrap();
    pool.drop_location(&second).unwrap();

    std::fs::remove_dir_all(&second).ok();
}

#[test]
fn the_database_directory_cannot_be_removed_or_made_a_backup() {
    let root = temp_root("rootguard");
    let pool = StorageManager::open(&root);

    assert!(pool.drop_location(&root).is_err());
    assert!(pool.set_role(&root, LocationRole::Backup).is_err());
}

#[test]
fn overlapping_locations_are_refused() {
    let root = temp_root("overlap");
    let outer = format!("{}_outer", root);
    let inner = format!("{}/inner", outer);

    let pool = StorageManager::open(&root);
    pool.add_location(&outer, LocationRole::Primary, 1, true)
        .unwrap();

    let refused = pool
        .add_location(&inner, LocationRole::Backup, 1, true)
        .unwrap_err();
    assert!(refused.contains("overlaps"), "{refused}");

    // A sibling whose name merely starts with the same characters is fine:
    // containment is per path component, not per byte.
    let sibling = format!("{}_outer2", root);
    pool.add_location(&sibling, LocationRole::Primary, 1, true)
        .unwrap();

    std::fs::remove_dir_all(&outer).ok();
    std::fs::remove_dir_all(&sibling).ok();
}

#[test]
fn a_relative_location_is_refused() {
    let root = temp_root("relative");
    let pool = StorageManager::open(&root);
    let refused = pool
        .add_location("data/second", LocationRole::Primary, 1, true)
        .unwrap_err();
    assert!(refused.contains("absolute"), "{refused}");
}

#[test]
fn the_same_directory_written_two_ways_is_one_location() {
    let root = temp_root("normalize");
    let second = format!("{}_second", root);

    let pool = StorageManager::open(&root);
    pool.add_location(&second, LocationRole::Primary, 1, true)
        .unwrap();
    // A trailing separator must not create a second entry that placements
    // recorded against the first cannot be found under.
    let refused = pool
        .add_location(&format!("{}/", second), LocationRole::Primary, 1, true)
        .unwrap_err();
    assert!(refused.contains("already"), "{refused}");

    std::fs::remove_dir_all(&second).ok();
}

#[test]
fn a_corrupt_pool_file_degrades_to_one_directory() {
    let root = temp_root("corrupt");
    std::fs::write(
        std::path::Path::new(&root).join(POOL_FILE),
        b"this is not a pool file\n",
    )
    .unwrap();

    let pool = StorageManager::open(&root);
    assert_eq!(pool.locations().len(), 1);
    assert!(pool.locations()[0].is_root);
}

#[test]
fn a_path_with_a_space_survives_the_round_trip() {
    let root = temp_root("spaced");
    // A sibling, not a child: a location inside another is refused, and the
    // point of this test is the space in the name rather than the nesting.
    let second = format!("{} second disk", root);

    {
        let pool = StorageManager::open(&root);
        pool.add_location(&second, LocationRole::Primary, 1, true)
            .unwrap();
        pool.pin("my table", &second).unwrap();
    }

    let pool = StorageManager::open(&root);
    assert_eq!(
        pool.location_of("my table").as_deref(),
        Some(second.as_str())
    );

    std::fs::remove_dir_all(&second).ok();
}

#[test]
fn sizes_parse_the_way_an_operator_writes_them() {
    assert_eq!(parse_bytes("512"), Some(512));
    assert_eq!(parse_bytes("512MB"), Some(512 * 1024 * 1024));
    assert_eq!(parse_bytes("2 GiB"), Some(2 * 1024 * 1024 * 1024));
    assert_eq!(parse_bytes("'1TB'"), Some(1024u64.pow(4)));
    assert_eq!(parse_bytes("plenty"), None);
    assert_eq!(parse_bytes("12 parsecs"), None);
}

#[test]
fn policy_and_role_names_accept_what_the_documentation_promises() {
    for spelling in ["free-space", "free_space", "FREE-SPACE", "balance"] {
        assert_eq!(
            PlacementPolicy::parse(spelling),
            Some(PlacementPolicy::FreeSpace),
            "{spelling}"
        );
    }
    for spelling in ["round-robin", "ROUND_ROBIN", "rr"] {
        assert_eq!(
            PlacementPolicy::parse(spelling),
            Some(PlacementPolicy::RoundRobin),
            "{spelling}"
        );
    }
    assert_eq!(LocationRole::parse("BACKUP"), Some(LocationRole::Backup));
    assert_eq!(LocationRole::parse("mirror"), Some(LocationRole::Backup));
    assert_eq!(LocationRole::parse("primary"), Some(LocationRole::Primary));
    assert_eq!(LocationRole::parse("elsewhere"), None);
}

#[test]
fn free_space_is_readable_for_a_directory_that_exists() {
    let root = temp_root("space");
    // Not asserting a value — this is a real filesystem — only that the probe
    // works at all, since a policy silently seeing `None` everywhere degrades
    // to picking the first location and would pass every other test here.
    assert!(
        available_bytes(&root).is_some(),
        "statvfs should answer for {root}"
    );
    assert!(total_bytes(&root).unwrap_or(0) > 0);
    assert!(available_bytes("/definitely/not/a/directory/here").is_none());
}

#[test]
fn statement_recognition_claims_the_whole_phrase_and_no_more() {
    use super::sql::is_storage_statement;
    use super::sql::for_database;
    assert_eq!(
        for_database("STORAGE ADD STORE a DIRECTORY WITH (PATH = '/x') FOR DATABASE Sde;"),
        Some(("STORAGE ADD STORE a DIRECTORY WITH (PATH = '/x')", "sde".to_string()))
    );
    assert_eq!(
        for_database("show storage stores for  database \"My Db\""),
        Some(("show storage stores", "My Db".to_string()))
    );
    assert_eq!(for_database("STORAGE MOVE TABLE t TO 'kv:a'"), None);
    assert_eq!(for_database("SELECT 1 FOR DATABASE x"), None);
    assert_eq!(for_database("STORAGE PLACE TABLE fordatabase AT 'kv:a'"), None);
    assert_eq!(for_database("STORAGE FOR DATABASE x"), Some(("STORAGE", "x".to_string())));
    // Spaces outside ASCII are part of a path, and a path may end as the tail.
    assert_eq!(
        for_database("STORAGE ADD LOCATION '/mnt/a\u{a0}' FOR DATABASE x"),
        Some(("STORAGE ADD LOCATION '/mnt/a\u{a0}'", "x".to_string()))
    );
    assert_eq!(for_database("STORAGE ADD LOCATION '/mnt/a\u{a0}'"), None);
    assert_eq!(for_database("STORAGE ADD LOCATION '/mnt/a FOR DATABASE x'"), None);
    assert!(is_storage_statement("STORAGE ADD LOCATION '/mnt/b'"));
    assert!(is_storage_statement("  show storage locations;  "));
    assert!(is_storage_statement("SHOW STORAGE"));
    // Not ours: a table called `storage_events` must still reach the query
    // path, and a bare `SHOW TABLES` belongs to introspection.
    assert!(!is_storage_statement("SELECT * FROM storage_events"));
    assert!(!is_storage_statement("SHOW TABLES"));
    assert!(!is_storage_statement("SHOW STORAGES"));
    assert!(!is_storage_statement("STORAGES ADD LOCATION '/mnt/b'"));
}

#[test]
fn the_structured_forms_name_their_columns() {
    use super::sql::{is_structured, structured_fields};

    for (sql, first) in [
        ("SHOW STORAGE STATS", "metric"),
        ("SHOW STORAGE LOCATIONS", "location"),
        ("SHOW STORAGE PLACEMENTS", "table_name"),
    ] {
        assert!(is_structured(sql), "{sql} should be a structured form");
        let fields = structured_fields(sql).unwrap_or_else(|| panic!("no fields for {sql}"));
        assert_eq!(fields[0].0, first, "{sql}");
    }

    // The prose forms are not structured, and must fall back to the one-column
    // shape — a console that described them as columns and then received one
    // would be a protocol violation, not a cosmetic problem.
    for sql in ["SHOW STORAGE", "SHOW STORAGE POLICY", "SHOW STORAGE KEYS"] {
        assert!(!is_structured(sql), "{sql} should be a text form");
        assert!(structured_fields(sql).is_none(), "{sql}");
    }
}

/// Two directories on one filesystem report the same free space. Summing both
/// claims twice the room the machine has, and that sum is what an operator
/// reads when deciding whether a database will fit.
#[test]
fn two_directories_on_one_disk_are_one_filesystem() {
    let a = temp_root("fsid_a");
    let b = temp_root("fsid_b");
    assert_eq!(
        filesystem_id(&a),
        filesystem_id(&b),
        "two directories under the same temp root should be on one filesystem"
    );
    assert!(
        filesystem_id(&a).is_some(),
        "the probe should answer for a directory that exists"
    );
    assert!(filesystem_id("/definitely/not/a/directory/here").is_none());
}

#[test]
fn repointing_moves_the_root_and_its_tables_to_the_restore() {
    let target = std::path::PathBuf::from(temp_root("repoint"));
    std::fs::write(
        target.join(POOL_FILE),
        "# comment\nversion\t1\npolicy\tprimary\nmin_free_bytes\t42\n\
         location\tprimary\t1\tenabled\t/srv/live\ntable\t/srv/live\torders\n",
    )
    .unwrap();

    let dropped = repoint_pool_config(&target, &target, Some("/srv/live")).unwrap();
    assert!(dropped.is_empty());

    let text = std::fs::read_to_string(target.join(POOL_FILE)).unwrap();
    assert!(
        !text.contains("/srv/live"),
        "the source path must be gone:\n{text}"
    );
    let root = normalize(&target.to_string_lossy());
    assert!(
        text.contains(&format!("location\tprimary\t1\tenabled\t{root}")),
        "{text}"
    );
    assert!(text.contains(&format!("table\t{root}\torders")), "{text}");
    // Everything else is carried through untouched.
    assert!(text.contains("policy\tprimary"), "{text}");
    assert!(text.contains("min_free_bytes\t42"), "{text}");
    assert!(text.contains("# comment"), "{text}");
}

/// A restore into another directory, and a branch, keep a table's `memory:`
/// placement: it names no directory, and the table's definition file is in
/// the copy, so the table is there, empty. Dropped (as a placement on a disk
/// no snapshot copied is), the catalogue row resolved to the directory, where
/// the table has no files, and was unreadable at every open of the copy.
///
/// Mutation: the `memory:` arm removed from `repoint_restored_pool`; the
/// placement is gone from the rewritten file and `scratch` is reported
/// dropped.
#[test]
fn repointing_keeps_an_in_memory_tables_placement() {
    let target = std::path::PathBuf::from(temp_root("repoint-memory"));
    std::fs::write(
        target.join(POOL_FILE),
        "version\t1\npolicy\tprimary\nlocation\tprimary\t1\tenabled\t/srv/live\n\
         table\t/srv/live\torders\ntable\tmemory:\tscratch\n",
    )
    .unwrap();

    let dropped = repoint_pool_config(&target, &target, Some("/srv/live")).unwrap();
    assert!(dropped.is_empty(), "dropped {dropped:?}");
    let text = std::fs::read_to_string(target.join(POOL_FILE)).unwrap();
    assert!(text.contains("table\tmemory:\tscratch\n"), "{text}");
    let root = normalize(&target.to_string_lossy());
    assert!(text.contains(&format!("table\t{root}\torders")), "{text}");
}

#[test]
fn repointing_drops_locations_no_snapshot_could_have_copied() {
    let target = std::path::PathBuf::from(temp_root("repoint_other_disk"));
    std::fs::write(
        target.join(POOL_FILE),
        "version\t1\nlocation\tprimary\t1\tenabled\t/srv/live\n\
         location\tprimary\t1\tenabled\t/mnt/fast\n\
         table\t/srv/live\torders\ntable\t/mnt/fast\tevents\n",
    )
    .unwrap();

    let dropped = repoint_pool_config(&target, &target, Some("/srv/live")).unwrap();

    // A snapshot only ever walks the database directory, so `events` was never
    // in the backup. Saying so beats resolving it to the source's disk and
    // reading a live table.
    assert_eq!(dropped, vec!["events".to_string()]);
    let text = std::fs::read_to_string(target.join(POOL_FILE)).unwrap();
    assert!(!text.contains("/mnt/fast"), "{text}");
    assert!(text.contains("orders"), "{text}");
}

#[test]
fn an_in_place_restore_leaves_the_pool_alone() {
    // Restoring over the directory the backup came from: every path in the file
    // is still true, and rewriting would drop placements this host can serve.
    let target = std::path::PathBuf::from(temp_root("repoint_in_place"));
    let root = normalize(&target.to_string_lossy());
    let text = format!(
        "version\t1\nlocation\tprimary\t1\tenabled\t{root}\n\
         location\tprimary\t1\tenabled\t/mnt/fast\ntable\t/mnt/fast\tevents\n"
    );
    std::fs::write(target.join(POOL_FILE), &text).unwrap();

    let dropped = repoint_pool_config(&target, &target, Some(&root)).unwrap();

    assert!(dropped.is_empty());
    assert_eq!(
        std::fs::read_to_string(target.join(POOL_FILE)).unwrap(),
        text
    );
}

#[test]
fn without_a_recorded_root_the_first_location_stands_in() {
    let target = std::path::PathBuf::from(temp_root("repoint_no_hint"));
    std::fs::write(
        target.join(POOL_FILE),
        "version\t1\nlocation\tprimary\t1\tenabled\t/srv/live\ntable\t/srv/live\torders\n",
    )
    .unwrap();

    repoint_pool_config(&target, &target, None).unwrap();

    let text = std::fs::read_to_string(target.join(POOL_FILE)).unwrap();
    assert!(!text.contains("/srv/live"), "{text}");
    assert!(
        text.contains(&normalize(&target.to_string_lossy())),
        "{text}"
    );
}

#[test]
fn a_database_with_no_pool_file_needs_no_repointing() {
    let target = std::path::PathBuf::from(temp_root("repoint_absent"));
    assert!(
        repoint_pool_config(&target, &target, Some("/srv/live"))
            .unwrap()
            .is_empty()
    );
}

#[test]
fn a_restore_names_the_directory_it_will_be_published_into() {
    // A restore builds in a sibling and renames it into place, so the paths
    // written have to be the ones it will have *after* that rename. Naming the
    // staging directory left every table resolving to a path that no longer
    // existed, and the restored database came back empty.
    let staging = std::path::PathBuf::from(temp_root("repoint_staging"));
    let published = std::path::PathBuf::from(temp_root("repoint_published"));
    std::fs::write(
        staging.join(POOL_FILE),
        "version\t1\nlocation\tprimary\t1\tenabled\t/srv/live\ntable\t/srv/live\torders\n",
    )
    .unwrap();

    repoint_pool_config(&staging, &published, Some("/srv/live")).unwrap();

    let text = std::fs::read_to_string(staging.join(POOL_FILE)).unwrap();
    assert!(
        text.contains(&normalize(&published.to_string_lossy())),
        "{text}"
    );
    assert!(
        !text.contains(&normalize(&staging.to_string_lossy())),
        "{text}"
    );
}

#[test]
fn a_location_the_snapshot_carried_is_repointed_rather_than_dropped() {
    let target = std::path::PathBuf::from(temp_root("repoint_carried"));
    std::fs::write(
        target.join(POOL_FILE),
        "version\t1\nlocation\tprimary\t1\tenabled\t/srv/live\n\
         location\tprimary\t2\tenabled\t/mnt/fast\n\
         location\tbackup\t1\tenabled\t/mnt/mirror\n\
         table\t/srv/live\torders\ntable\t/mnt/fast\tevents\n",
    )
    .unwrap();

    let dropped = repoint_restored_pool(
        &target,
        &target,
        Some("/srv/live"),
        &[(
            "/mnt/fast".to_string(),
            "/restored/pool-location-1".to_string(),
        )],
    )
    .unwrap();

    assert!(dropped.is_empty(), "{dropped:?}");
    let text = std::fs::read_to_string(target.join(POOL_FILE)).unwrap();
    assert!(
        text.contains("location\tprimary\t2\tenabled\t/restored/pool-location-1\n"),
        "{text}"
    );
    assert!(
        text.contains("table\t/restored/pool-location-1\tevents\n"),
        "{text}"
    );
    // Neither source disk, and not the source's mirror: a clone mirroring into
    // it would write over the backup of the live database. The moved disk is
    // named once more, by its alias, which partition maps resolve through and
    // nothing places a table by.
    let placing: String = text.lines().filter(|l| !l.starts_with("alias\t")).collect::<Vec<_>>().join("\n");
    for gone in ["/mnt/fast", "/mnt/mirror", "/srv/live"] {
        assert!(!placing.contains(gone), "{gone} survived:\n{text}");
    }
    assert!(text.contains("alias\t/mnt/fast\t/restored/pool-location-1\n"), "{text}");
    // Only a primary that moved: no alias for the root, which a map records
    // as location 0, nor for the mirror, which is not carried.
    assert_eq!(text.matches("alias\t").count(), 1, "{text}");
}

/// A restore of a restore: the first one's alias follows the disk again, so a
/// partition map recorded on the original still finds its files, and the
/// disk's intermediate path gets an alias of its own. An in-place restore
/// writes none.
#[test]
fn aliases_follow_a_disk_through_every_restore() {
    let target = std::path::PathBuf::from(temp_root("repoint_alias_chain"));
    std::fs::write(
        target.join(POOL_FILE),
        "version\t1\nlocation\tprimary\t1\tenabled\t/r1\n\
         location\tprimary\t1\tenabled\t/r1/pool-location-1\n\
         alias\t/mnt/fast\t/r1/pool-location-1\n",
    )
    .unwrap();
    repoint_restored_pool(&target, &target, Some("/r1"), &[]).unwrap();
    let text = std::fs::read_to_string(target.join(POOL_FILE)).unwrap();
    let root = normalize(&target.to_string_lossy());
    // Joined as the pool joins it: with a backslash on Windows.
    let moved = normalize(&Path::new(&root).join("pool-location-1").to_string_lossy());
    assert!(text.contains(&format!("alias\t/mnt/fast\t{moved}\n")), "{text}");
    assert!(text.contains(&format!("alias\t/r1/pool-location-1\t{moved}\n")), "{text}");
    assert_eq!(text.matches("alias\t").count(), 2, "{text}");
}

/// The pool reads its aliases, writes them back on every change, and
/// resolves a recorded path through one only to a primary location it has.
#[test]
fn a_partition_recorded_on_a_moved_disk_resolves_to_where_it_is_now() {
    let root = temp_root("alias_resolve");
    let now = temp_root("alias_resolve_disk");
    std::fs::write(
        Path::new(&root).join(POOL_FILE),
        format!(
            "version\t1\nlocation\tprimary\t1\tenabled\t{root}\n\
             location\tprimary\t1\tenabled\t{now}\n\
             alias\t/mnt/gone\t{now}\n\
             alias\t/mnt/elsewhere\t/mnt/not-in-this-pool\n"
        ),
    )
    .unwrap();
    let pool = StorageManager::open(&root);
    assert_eq!(pool.partition_dir_now(&now).as_deref(), Some(normalize(&now).as_str()));
    assert_eq!(pool.partition_dir_now("/mnt/gone").as_deref(), Some(normalize(&now).as_str()));
    // An alias to a directory this pool does not hold is no licence to read it.
    assert_eq!(pool.partition_dir_now("/mnt/elsewhere"), None);
    assert_eq!(pool.partition_dir_now("/mnt/unknown"), None);
    // Rewritten by any change, the aliases are kept.
    pool.set_policy(PlacementPolicy::RoundRobin);
    let text = std::fs::read_to_string(Path::new(&root).join(POOL_FILE)).unwrap();
    assert!(text.contains(&format!("alias\t/mnt/gone\t{}\n", normalize(&now))), "{text}");
    assert!(text.contains("alias\t/mnt/elsewhere\t/mnt/not-in-this-pool\n"), "{text}");
    drop(pool);
    crate::core::wal::remove_for(&now);
    crate::core::wal::remove_for(&root);
}

#[test]
fn a_created_databases_pool_file_follows_the_restore_too() {
    // A sub-database's pool file names its own directory under the source
    // root; it must land under the restore root, not stay on the source.
    let staging = std::path::PathBuf::from(temp_root("repoint_sub"));
    std::fs::write(
        staging.join(POOL_FILE),
        "version\t1\nlocation\tprimary\t1\tenabled\t/srv/live/shop\n\
         table\t/srv/live/shop\tcarts\n",
    )
    .unwrap();

    let dropped =
        repoint_restored_pool(&staging, Path::new("/restored"), Some("/srv/live"), &[]).unwrap();

    assert!(dropped.is_empty(), "{dropped:?}");
    let text = std::fs::read_to_string(staging.join(POOL_FILE)).unwrap();
    let shop = Path::new("/restored").join("shop");
    assert!(text.contains(&format!("table\t{}\tcarts\n", shop.display())), "{text}");
    assert!(!text.contains("/srv/live"), "{text}");
}

#[test]
fn data_locations_are_the_primaries_and_placed_directories_but_not_the_root() {
    let root = temp_root("data_locations");
    std::fs::write(
        Path::new(&root).join(POOL_FILE),
        format!(
            "version\t1\nlocation\tprimary\t1\tenabled\t{root}\n\
             location\tprimary\t1\tdisabled\t/mnt/drained\n\
             location\tbackup\t1\tenabled\t/mnt/mirror\n\
             table\t{root}\tusers\ntable\t/mnt/dropped\torphaned\n\
             table\tkv:main\tremote\n"
        ),
    )
    .unwrap();

    // A disabled primary still holds its tables, and a table whose location
    // was dropped from the file still opens from where its line says.
    assert_eq!(
        data_locations(Path::new(&root)).unwrap(),
        vec!["/mnt/drained".to_string(), "/mnt/dropped".to_string()]
    );
    assert!(
        data_locations(Path::new(&temp_root("data_locations_none")))
            .unwrap()
            .is_empty()
    );

    std::fs::write(Path::new(&root).join(POOL_FILE), "location\tprimary\n").unwrap();
    assert!(
        data_locations(Path::new(&root)).is_err(),
        "an unreadable pool file must not read as having no locations"
    );
}

#[test]
fn a_pool_file_copied_from_another_directory_is_adopted_by_the_copy() {
    // A directory copied with its pool file (a mirror opened as a database, a
    // `cp -a`) carries placements that name the original. Read as they were,
    // the copy's tables resolved to the original's files. One primary and every
    // table on it: the copy is adopted, and its table resolves inside it.
    let elsewhere = temp_root("copied_pool");
    let text = format!(
        "version\t1\nlocation\tprimary\t1\tenabled\t/srv/somewhere-else\n\
         table\t/srv/somewhere-else\torders\n"
    );
    std::fs::write(std::path::Path::new(&elsewhere).join(POOL_FILE), text).unwrap();

    let pool = StorageManager::open(&elsewhere);

    assert_eq!(
        pool.location_of("orders").as_deref(),
        Some(elsewhere.as_str()),
        "the copy's table resolves outside the copy"
    );
    // And the file on disk says so, for the next start and for an operator.
    let on_disk = std::fs::read_to_string(std::path::Path::new(&elsewhere).join(POOL_FILE)).unwrap();
    assert!(!on_disk.contains("/srv/somewhere-else"), "{on_disk}");
    assert!(on_disk.contains(&format!("table\t{elsewhere}\torders")), "{on_disk}");
}

#[test]
fn concurrent_placements_leave_a_whole_configuration_on_disk() {
    // The production failure this guards: `place` releases the state lock
    // before persisting, so a table-creation storm had several persists in
    // flight at once, all writing the same fixed temporary path. One rename
    // moved it away and the next reported `No such file or directory` — and,
    // worse than the lost update, a rename could publish the other persist's
    // file while `fs::write` was still truncating and rewriting it.
    //
    // Timing-dependent by nature, so this asserts the invariant rather than the
    // interleaving: whatever order they run in, the file left behind is one
    // whole render that names every table, and no temporary file survives.
    use std::sync::Arc;

    let root = temp_root("concurrent_persist");
    let pool = Arc::new(StorageManager::open(&root));

    let threads: Vec<_> = (0..8)
        .map(|worker| {
            let pool = Arc::clone(&pool);
            std::thread::spawn(move || {
                for i in 0..25 {
                    pool.place(&format!("t_{worker}_{i}"));
                }
            })
        })
        .collect();
    for thread in threads {
        thread.join().unwrap();
    }

    assert!(
        !std::path::Path::new(&root)
            .join(format!("{}.tmp", POOL_FILE))
            .exists(),
        "a temporary pool file was left behind"
    );

    // Read back through the parser: a truncated or interleaved file either
    // fails to parse or comes back missing placements, and `open` logs and
    // degrades rather than failing, so the assertion has to be on the contents.
    let reopened = StorageManager::open(&root);
    for worker in 0..8 {
        for i in 0..25 {
            let table = format!("t_{worker}_{i}");
            assert_eq!(
                reopened.location_of(&table).as_deref(),
                Some(normalize(&root).as_str()),
                "{table} did not survive the write"
            );
        }
    }
}

/// A pool file copied with its directory (a `cp -a`, a directory moved by
/// hand) names the original. Opened as it was, every table resolved to the
/// original's files, reads and writes alike. A single-location copy is
/// adopted: the file is rewritten for the directory it is in, and the
/// original's backup location is let go rather than mirrored into.
#[test]
fn a_copied_pool_file_is_adopted_and_never_reaches_the_original() {
    let orig = temp_root("copy_orig");
    let backup = temp_root("copy_backup");
    {
        let pool = StorageManager::open(&orig);
        pool.add_location(&backup, LocationRole::Backup, 1, true).unwrap();
        pool.pin("users", &orig).unwrap();
    }
    let orig_text = std::fs::read_to_string(Path::new(&orig).join(POOL_FILE)).unwrap();

    let copy = temp_root("copy_copy");
    std::fs::copy(Path::new(&orig).join(POOL_FILE), Path::new(&copy).join(POOL_FILE)).unwrap();
    let pool = StorageManager::try_open(&copy).expect("a single-location copy opens");
    assert_eq!(pool.location_of("users").as_deref(), Some(copy.as_str()));
    assert!(pool.mirrors().is_empty(), "the copy mirrors into the original's backup: {:?}", pool.mirrors());
    let text = std::fs::read_to_string(Path::new(&copy).join(POOL_FILE)).unwrap();
    assert!(!text.contains(&orig) && !text.contains(&backup), "{text}");
    drop(pool);
    // Adopted for good: the next open finds its own file.
    let pool = StorageManager::try_open(&copy).unwrap();
    assert_eq!(pool.location_of("users").as_deref(), Some(copy.as_str()));
    assert_eq!(std::fs::read_to_string(Path::new(&orig).join(POOL_FILE)).unwrap(), orig_text);
}

/// The mirror's own story: a backup location is a copy of the database, so
/// pointing the engine at it opens it. The file there names the mirror as its
/// *backup* location, which hid the copy from the check that warned, and
/// every table resolved to the primary's files.
#[test]
fn a_mirror_opened_directly_reads_its_own_files() {
    let orig = temp_root("mirror_orig");
    let mirror = temp_root("mirror_copy");
    {
        let pool = StorageManager::open(&orig);
        pool.add_location(&mirror, LocationRole::Backup, 1, true).unwrap();
        pool.pin("users", &orig).unwrap();
    }
    std::fs::copy(Path::new(&orig).join(POOL_FILE), Path::new(&mirror).join(POOL_FILE)).unwrap();
    let pool = StorageManager::try_open(&mirror).expect("the mirror opens");
    assert_eq!(pool.location_of("users").as_deref(), Some(mirror.as_str()));
    assert!(pool.mirrors().is_empty(), "{:?}", pool.mirrors());
    assert_eq!(pool.locations().len(), 1);
}

/// A copy of a database that keeps files on a second disk is refused: which
/// of those files the copy carries cannot be told, and reading the original
/// disk's would be the silent failure this guards against. The file is left
/// as it was.
#[test]
fn a_copy_of_a_spread_pool_is_refused() {
    let orig = temp_root("spread_orig");
    let second = temp_root("spread_second");
    {
        let pool = StorageManager::open(&orig);
        pool.add_location(&second, LocationRole::Primary, 1, true).unwrap();
        pool.pin("users", &second).unwrap();
    }
    let copy = temp_root("spread_copy");
    std::fs::copy(Path::new(&orig).join(POOL_FILE), Path::new(&copy).join(POOL_FILE)).unwrap();
    let before = std::fs::read_to_string(Path::new(&copy).join(POOL_FILE)).unwrap();
    let e = match StorageManager::try_open(&copy) {
        Ok(_) => panic!("a copy of a two-disk pool opened"),
        Err(e) => e,
    };
    assert!(e.contains("is not opened") && e.contains(&second), "{e}");
    assert_eq!(std::fs::read_to_string(Path::new(&copy).join(POOL_FILE)).unwrap(), before);
}

/// The same directory reached through a symlink is not a copy: its file is
/// left alone.
#[cfg(unix)]
#[test]
fn a_symlinked_path_to_the_same_directory_is_not_a_copy() {
    let orig = temp_root("link_orig");
    {
        let pool = StorageManager::open(&orig);
        pool.pin("users", &orig).unwrap();
    }
    let before = std::fs::read_to_string(Path::new(&orig).join(POOL_FILE)).unwrap();
    let link = format!("{orig}_link");
    std::os::unix::fs::symlink(&orig, &link).unwrap();
    let pool = StorageManager::try_open(&link).expect("opens");
    drop(pool);
    assert_eq!(std::fs::read_to_string(Path::new(&orig).join(POOL_FILE)).unwrap(), before);
    let _ = std::fs::remove_file(&link);
}

/// A name with a line break in it wrote lines of its own into the file: a
/// location and another table's placement, believed at the next open.
#[test]
fn a_table_name_cannot_write_lines_of_the_pool_file() {
    let root = temp_root("inject");
    let other = temp_root("inject_other");
    let name = format!("zz\nlocation\tprimary\t1\tenabled\t{other}\ntable\t{other}\tsecret");

    let pool = StorageManager::open(&root);
    assert!(pool.pin_backend(&name, &TableBackend::Memory).is_err());
    assert!(pool.pin(&name, &root).is_err());
    // Its files go where a table with no line is looked for.
    assert_eq!(pool.place(&name).as_deref(), Some(root.as_str()));
    pool.place("kept").unwrap();
    // A rename has no way to refuse; the file still does not take the name.
    pool.rename("kept", &name);
    pool.place("after").unwrap();
    assert!(pool.add_location(&format!("{other}\nalias\ta\tb"), LocationRole::Primary, 1, true).is_err());

    let text = std::fs::read_to_string(Path::new(&root).join(POOL_FILE)).unwrap();
    assert!(!text.contains(&other), "{text}");
    let reopened = StorageManager::open(&root);
    assert_eq!(reopened.locations().len(), 1);
    assert!(reopened.spec_of("secret").is_none());
    assert_eq!(reopened.location_of("after").as_deref(), Some(root.as_str()));
}

#[test]
fn storage_statements_take_only_names_a_table_can_have() {
    for name in ["", "a\nb", "a\tb", "a\rb", "a\0b", "../c2/x", "a\\b", "x.db", "__pt_1"] {
        assert!(table_name_refusal(name, true).is_some(), "{name:?}");
    }
    for name in ["a\nb", "a\tb", "../c2/x"] {
        assert!(table_name_refusal(name, false).is_some(), "{name:?}");
    }
    for name in ["users", "Ünï çode", "public.t", "a\"b"] {
        assert_eq!(table_name_refusal(name, true), None, "{name:?}");
    }
    // A spec whose third byte is inside a character is a path like any other.
    assert_eq!(TableBackend::parse("aé/b"), TableBackend::Directory("aé/b".to_string()));
}

/// A file that already holds such lines: where customers share the server
/// none of them is followed.
#[test]
fn a_guarded_pool_file_leads_into_no_other_database() {
    let data = temp_root("guarded");
    let database = |name: &str| {
        let dir = Path::new(&data).join(name);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join(DATABASE_MARKER_FILE), b"").unwrap();
        dir.to_string_lossy().into_owned()
    };
    std::fs::write(Path::new(&data).join(DATABASE_MARKER_FILE), b"").unwrap();
    let (mine, theirs) = (database("c1"), database("c2"));
    let disk = temp_root("guarded_disk");
    let inside = format!("{mine}/moved");

    let read = |text: &str, guarded: bool| {
        let mut state = PoolState::new(Vec::new());
        let left_out = parse_pool(text, &mine, &mut state, guarded).unwrap();
        let locations: Vec<String> = state.locations.iter().map(|l| l.path.clone()).collect();
        (left_out, locations, state.placements)
    };
    let own = format!(
        "version\t1\nlocation\tprimary\t1\tenabled\t{mine}\nlocation\tprimary\t1\tenabled\t{disk}\n\
         location\tprimary\t1\tenabled\t{inside}\ntable\t{disk}\tfar\ntable\t{mine}\tnear\n"
    );

    // What the server wrote is followed as it was.
    let (left_out, locations, placements) = read(&own, true);
    assert!(!left_out);
    assert_eq!(locations, [mine.clone(), disk.clone(), inside.clone()]);
    assert_eq!(placements["far"], disk);
    assert_eq!(placements["near"], mine);

    // As an injected name left it: after the first table.
    let injected = format!("{own}location\tprimary\t1\tenabled\t{theirs}\ntable\t{theirs}\tnear\n");
    let (left_out, locations, placements) = read(&injected, true);
    assert!(left_out);
    assert_eq!(locations, [mine.clone(), disk.clone(), inside]);
    assert_eq!(placements["near"], mine, "the table's own line stands");
    // As a server that believed it wrote it back: among the locations.
    for bad in [theirs.clone(), format!("{theirs}/deep"), data.clone(), format!("{mine}/../c2")] {
        let settled = format!("version\t1\nlocation\tbackup\t1\tenabled\t{bad}\ntable\t{bad}\tnear\n");
        let (left_out, locations, placements) = read(&settled, true);
        assert!(left_out, "{bad}");
        assert_eq!(locations, [mine.clone()], "{bad}");
        assert!(placements.is_empty(), "{bad}");
    }
    // Without a policy the file is the operator's, and is read as before.
    let (left_out, locations, placements) = read(&injected, false);
    assert!(!left_out);
    assert_eq!(locations.len(), 4);
    assert_eq!(placements["near"], theirs);
}

#[test]
fn a_storage_answer_names_no_path_to_a_customer() {
    let paths = ["/srv/data/c1".to_string(), "/srv/data/c1x".to_string(), "/mnt/fast".to_string()];
    let said = super::sql::masked(
        "t moved from /srv/data/c1 to /mnt/fast; /srv/data/c1x/t.db: No such file or directory",
        &paths,
    );
    assert_eq!(said, "t moved from disk to location 2; location 1/t.db: No such file or directory");
}
