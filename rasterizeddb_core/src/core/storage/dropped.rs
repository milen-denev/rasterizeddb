//! The files a dropped database has in its additional storage locations.
//!
//! `DROP DATABASE` removes the database's own directory. What it has on other
//! disks stayed there: space nobody got back, and the rows of a database
//! somebody asked to be deleted.
//!
//! Such a directory is the operator's and may have anything else in it, so
//! only files known to be the database's are deleted ([`Leaving::note`]):
//!
//! - In a location for tables: those of the tables its pool file places there
//!   and its catalogue has, and the partitions of its own tables, by the ids
//!   in their names.
//! - In a mirror: those that are called as a file of the database is, or as
//!   one of its tables may have: a mirror has some the primary has not.
//!
//! And none at all where another database may own one ([`not_ours`]): in a
//! directory another database of the server names, or one that cannot be read
//! might; in one the operator never confirmed; in one that is, or was, some
//! database's own directory (a mirror a server was started on). That is said
//! in the log, and the files stay.
//!
//! # A crash in between
//!
//! The names are written down first, in a file under [`RECORDS`], each with
//! the number the file system has for the file. Then the database's directory
//! goes, and only then the files. A start that finds such a record finishes
//! it ([`finish`]); one whose database is still there never was dropped, and
//! the record alone goes. A file that has another number by then is another
//! file, and stays.
//!
//! The directories themselves are left: the operator made or named them.
//! 1.2.9 passes over the records, and leaves the files as it always did.

use std::collections::HashSet;
use std::io;
use std::path::{Path, PathBuf};

use log::{error, info, warn};

use super::{DATABASE_MARKER_FILE, LocationRole, POOL_FILE, TableBackend, operator_locations, recover_location};
use crate::core::database::{COMPACTION_SCRATCH_FILE, Database, identity, table_owns_file};
use crate::core::partition::files::parse_name;
use crate::core::wal;

/// In the directory the databases are in. A leading dot: never a database.
const RECORDS: &str = ".rdb_dropped_files";

const VERSION: u32 = 1;

/// A location of the database being dropped.
struct Place {
    dir: String,
    role: LocationRole,
    /// Its tables that are placed there.
    tables: Vec<String>,
}

/// What a database that is being dropped has outside its own directory, taken
/// while it is still open.
pub(crate) struct Leaving {
    name: String,
    root: String,
    places: Vec<Place>,
}

impl Leaving {
    pub(crate) fn of(name: &str, database: &Database) -> Option<Leaving> {
        let pool = &database.storage;
        let root = pool.root()?.to_string();
        let (locations, held, placements) = {
            let state = pool.state.read();
            let placements: Vec<(String, String)> = state
                .placements
                .iter()
                .filter_map(|(table, spec)| Some((table.clone(), TableBackend::parse(spec).directory()?.to_string())))
                .collect();
            (state.locations.clone(), state.held_locations.clone(), placements)
        };
        let mut places = Vec::new();
        for location in locations.into_iter().chain(held) {
            // One inside its own directory goes with that.
            if operator_locations::within(&location.path, &root) {
                continue;
            }
            if !location.confirmed || location.path.chars().any(char::is_control) {
                kept(name, &location.path, "the operator never confirmed it as a location of that database");
                continue;
            }
            // A line of the pool file for a table the catalogue does not have
            // says nothing about whose the files are.
            let tables = placements
                .iter()
                .filter(|(table, at)| {
                    *at == location.path && (!pool.was_a_line_only(table) || database.relation(table).is_some())
                })
                .map(|(table, _)| table.clone())
                .collect();
            places.push(Place { dir: location.path, role: location.role, tables });
        }
        // What the mirrors have is told by what the others have, so those first.
        places.sort_by_key(|place| place.role == LocationRole::Backup);
        (!places.is_empty()).then(|| Leaving { name: name.to_string(), root, places })
    }

    /// Writes down which files are to go, for the server whose databases are
    /// in `data`. Before the database's directory goes, which says so. `None`
    /// when there are none.
    pub(crate) fn note(&self, data: &Path) -> io::Result<Option<PathBuf>> {
        let id = identity::ensure(Path::new(&self.root))?;
        let uids = operator_locations::own_uids(&self.root);
        let mut names: HashSet<String> = files_in(Path::new(&self.root))?.into_iter().collect();
        let mut text = format!(
            "# Files of a database that was dropped, in its additional storage locations. The server deletes them, \
             and then this.\nversion\t{VERSION}\ndatabase\t{}\t{}\t{}\n",
            hex(&id),
            self.name,
            self.root
        );
        let mut any = false;
        for place in &self.places {
            let dir = Path::new(&place.dir);
            if let Some(why) = not_ours(data, Path::new(&self.root), &place.dir, place.role) {
                kept(&self.name, &place.dir, &why);
                continue;
            }
            let present = match files_in(dir) {
                Ok(present) => present,
                Err(e) => {
                    kept(&self.name, &place.dir, &format!("it cannot be read: {e}"));
                    continue;
                }
            };
            let tables: HashSet<String> = match place.role {
                LocationRole::Primary => place
                    .tables
                    .iter()
                    .filter(|table| operator_locations::has_table(&self.root, &place.dir, table))
                    .cloned()
                    .collect(),
                LocationRole::Backup => {
                    names.iter().filter_map(|name| name.strip_suffix("_schema.db")).map(str::to_string).collect()
                }
            };
            let mut own = Vec::new();
            for file in present {
                let is_its = file.strip_suffix(".tmp").unwrap_or(&file) == COMPACTION_SCRATCH_FILE
                    || match place.role {
                        LocationRole::Primary => {
                            parse_name(&file).is_some_and(|part| uids.contains(&part.uid()))
                                || is_of_one(&tables, &file)
                        }
                        LocationRole::Backup => {
                            let copied = super::mirror::copied_name(&file);
                            names.contains(copied) || is_of_one(&tables, copied) || super::mirror::is_about_the_mirror(&file)
                        }
                    };
                if is_its && !is_of_log(&file) && !file.chars().any(char::is_control) {
                    own.push(file);
                }
            }
            text.push_str(&format!("location\t{}\t{}\n", place.role.as_str(), place.dir));
            for file in &own {
                match number(&dir.join(file)) {
                    Ok(number) => text.push_str(&format!("file\t{number}\t{file}\n")),
                    // A staging file, gone meanwhile.
                    Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                    Err(e) => return Err(e),
                }
            }
            any = true;
            names.extend(own);
        }
        if !any {
            return Ok(None);
        }
        text.push_str("end\n");

        let records = data.join(RECORDS);
        if !records.is_dir() {
            std::fs::create_dir_all(&records)?;
            crate::core::sync_path::sync_dir(data)?;
        }
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |since| since.as_nanos());
        let record = records.join(format!("{}-{nanos:x}", self.name));
        let temp = records.join(format!("{}-{nanos:x}.partial", self.name));
        std::fs::write(&temp, text.as_bytes())?;
        crate::core::sync_path::replace_durably("storage.dropped_files", &temp, &record)?;
        Ok(Some(record))
    }
}

/// A record, as read back.
struct Record {
    id: [u8; 16],
    name: String,
    root: String,
    places: Vec<(LocationRole, String, Vec<(u64, String)>)>,
}

impl Record {
    /// `None` for one that is not whole, or of a later version.
    fn parse(text: &str) -> Option<Record> {
        let mut out: Option<Record> = None;
        for line in text.lines().filter(|line| !line.starts_with('#')) {
            match line.split('\t').collect::<Vec<_>>().as_slice() {
                ["version", v] => {
                    if v.parse::<u32>().ok()? != VERSION {
                        return None;
                    }
                }
                ["database", id, name, root] if id.len() == 32 => {
                    let id = u128::from_str_radix(id, 16).ok()?.to_be_bytes();
                    out = Some(Record { id, name: name.to_string(), root: root.to_string(), places: Vec::new() });
                }
                ["location", role, dir] => {
                    out.as_mut()?.places.push((LocationRole::parse(role)?, dir.to_string(), Vec::new()));
                }
                ["file", number, name] => {
                    out.as_mut()?.places.last_mut()?.2.push((number.parse().ok()?, name.to_string()));
                }
                ["end"] => return out,
                _ => return None,
            }
        }
        None
    }
}

/// Deletes the files `record` names, once its database's directory is gone
/// from `data`, and then the record. What cannot be deleted now is for the
/// next start.
pub(crate) fn finish(data: &Path, record: &Path) {
    let read = match std::fs::read_to_string(record) {
        Ok(text) => Record::parse(&text),
        Err(e) if e.kind() == io::ErrorKind::NotFound => return,
        Err(e) => {
            error!("{} cannot be read, so the files it names stay: {e}", record.display());
            return;
        }
    };
    let Some(read) = read else {
        error!("{} is not a list this build reads: the files it names stay", record.display());
        return;
    };
    let root = Path::new(&read.root);
    let forget = || {
        if let Err(e) = std::fs::remove_file(record).and_then(|()| wal::sync_parent_dir(record)) {
            error!("{} could not be removed: {e}", record.display());
        }
    };
    // Copied or restored with a data directory: another server's.
    if !root.parent().is_some_and(|parent| operator_locations::same(&parent.to_string_lossy(), &data.to_string_lossy())) {
        warn!("{} was written for the databases in another directory; nothing is deleted for it", record.display());
        return forget();
    }
    // Still there, or it cannot be told: it was not dropped.
    if root.exists() && identity::read(root).map_or(true, |id| id.is_none_or(|id| id == read.id)) {
        info!("the database in {} was not dropped: its files in other locations stay", read.root);
        return forget();
    }
    // On disk before the first of them: a power cut must not bring the
    // database back without its files.
    if let Err(e) = crate::core::sync_path::sync_dir(data) {
        error!("{} could not be synced, so the files {} names stay for now: {e}", data.display(), record.display());
        return;
    }
    let mut all = true;
    for (role, dir, files) in &read.places {
        if let Err(e) = clear(data, &read.name, *role, dir, files) {
            error!(
                "files of the dropped database {:?} in {dir} could not be deleted ({e}); the next start of the server \
                 tries again",
                read.name
            );
            all = false;
        }
    }
    if all {
        forget();
    }
}

/// [`finish`] for every record a stopped server left. When the databases are
/// open, so that what they use is known.
pub(crate) fn finish_all(data: &Path) {
    for record in records(data) {
        finish(data, &record);
    }
}

fn records(data: &Path) -> Vec<PathBuf> {
    let entries = std::fs::read_dir(data.join(RECORDS)).into_iter().flatten().flatten();
    entries.map(|entry| entry.path()).filter(|path| path.extension().is_none_or(|e| e != "partial")).collect()
}

/// The dropped database that still has files to be deleted in `path`, or in a
/// directory in it or around it. It is not given to another one meanwhile.
pub(super) fn pending(data: &Path, path: &str) -> Option<String> {
    records(data).into_iter().find_map(|record| {
        let read = Record::parse(&std::fs::read_to_string(record).ok()?)?;
        read.places.iter().any(|(_, dir, _)| operator_locations::overlap(dir, path)).then_some(read.name)
    })
}

/// Deletes `files` in `dir`, and the log there when nothing else is left.
fn clear(data: &Path, name: &str, role: LocationRole, dir: &str, files: &[(u64, String)]) -> io::Result<()> {
    let at = Path::new(dir);
    if !at.is_dir() {
        return Err(io::Error::new(io::ErrorKind::NotFound, "the directory is not there"));
    }
    // Again: another database may have been given it since. No database has
    // the directory of the records for its own, so every one is asked.
    if let Some(why) = not_ours(data, &data.join(RECORDS), dir, role) {
        kept(name, dir, &why);
        return Ok(());
    }
    let mut found: Vec<&str> = Vec::new();
    for (was, file) in files {
        match number(&at.join(file)) {
            Ok(now) if now == *was => found.push(file),
            Ok(_) => warn!("{dir}/{file} is not the file the dropped database {name:?} had there: it stays"),
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }
    }

    // Records for the files, replayed later, would write a dropped table's
    // rows into the next one of its name. So they are voided first.
    recover_location(dir).map_err(io::Error::other)?;
    let log = wal::wal_for(dir);
    if let Some(log) = &log {
        let ids: Vec<u64> =
            found.iter().filter(|file| !file.ends_with(".tmp")).map(|file| wal::file_id_for_name(file)).collect();
        log.forget_dropped_files(&ids)?;
    }
    for file in &found {
        match std::fs::remove_file(at.join(file)) {
            Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
            _ => {}
        }
    }
    crate::core::sync_path::sync_dir(at)?;

    let others = files_in(at)?
        .iter()
        .filter(|file| !is_of_log(file) && !file.starts_with(".fuse_hidden") && !file.starts_with(".rdb_"))
        .count();
    // Nothing else is there, so the log describes nothing: it goes too, for
    // it has the rows as well. The numbers beside it stay, which the next
    // log there goes on from.
    let emptied = match &log {
        Some(log) if others == 0 => log.truncate(),
        _ => Ok(()),
    };
    let _ = wal::remove_for(dir);
    crate::core::storage_providers::file_sync::forget_directory_failure(dir);
    emptied?;
    if log.is_some() && others == 0 {
        match std::fs::remove_file(at.join(wal::DEFAULT_WAL_NAME)) {
            Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
            _ => {}
        }
        crate::core::sync_path::sync_dir(at)?;
    }
    info!("deleted {} file(s) of the dropped database {name:?} in {dir}", found.len());
    if others > 0 {
        warn!("{others} other file(s) in {dir}, a location of the dropped database {name:?}, are not known to be its own and stay");
    }
    Ok(())
}

/// Why nothing in `dir` may be deleted for the database at `root`.
fn not_ours(data: &Path, root: &Path, dir: &str, role: LocationRole) -> Option<String> {
    let at = Path::new(dir);
    // A mirror has the catalogue's files, and none of the others.
    let marks = [POOL_FILE, identity::IDENTITY_FILE, crate::core::database::catalog::LOCK_FILE];
    let is_one = marks.iter().any(|mark| at.join(mark).exists())
        || (role == LocationRole::Primary && at.join(DATABASE_MARKER_FILE).exists());
    if is_one || operator_locations::within(&data.to_string_lossy(), dir) {
        return Some("it is, was or holds the own directory of a database".to_string());
    }
    operator_locations::shared_among(data, root, dir)
}

fn kept(name: &str, dir: &str, why: &str) {
    warn!("the files of the dropped database {name:?} in {dir} are kept, for the operator to delete: {why}");
}

/// Whether `file` is one of the table `table`: any of the names a table's
/// files have, its indexes' among them, or the staging file beside one.
fn is_of_table(table: &str, file: &str) -> bool {
    let file = file.strip_suffix(".tmp").unwrap_or(file);
    table_owns_file(table, file) || file.strip_prefix(table).is_some_and(|rest| rest == ".ixs" || rest == ".ixm")
}

/// Whether `file` is one of a table of `tables` ([`is_of_table`]). By the
/// beginnings of its name: a database may have thousands of both.
fn is_of_one(tables: &HashSet<String>, file: &str) -> bool {
    file.char_indices().any(|(at, _)| tables.contains(&file[..at]) && is_of_table(&file[..at], file))
}

/// Whether `file` is the log of a location or belongs to it.
fn is_of_log(file: &str) -> bool {
    file.starts_with(wal::DEFAULT_WAL_NAME) || file == "rasterized.ckpt"
}

/// The regular files of `dir`, by name.
fn files_in(dir: &Path) -> io::Result<Vec<String>> {
    let mut out = Vec::new();
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        if entry.file_type()?.is_file()
            && let Ok(name) = entry.file_name().into_string()
        {
            out.push(name);
        }
    }
    Ok(out)
}

/// The number the file system has for the regular file `path`.
fn number(path: &Path) -> io::Result<u64> {
    let meta = std::fs::symlink_metadata(path)?;
    if !meta.is_file() {
        return Err(io::Error::new(io::ErrorKind::InvalidData, format!("{} is not a file", path.display())));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        Ok(meta.ino())
    }
    #[cfg(windows)]
    {
        crate::core::sync_path::volume_and_index(path).map(|(_, index)| index)
    }
    #[cfg(not(any(unix, windows)))]
    {
        Ok(0)
    }
}

fn hex(id: &[u8; 16]) -> String {
    id.iter().map(|b| format!("{b:02x}")).collect()
}

#[cfg(test)]
mod tests {
    use rclite::Arc;

    use super::*;
    use crate::core::database::catalog::DatabaseCatalog;
    use crate::core::partition::files::{data_stem, map_file};

    struct Server {
        data: tempfile::TempDir,
        disks: tempfile::TempDir,
    }

    impl Server {
        fn new() -> Server {
            let _ = crate::MAX_PERMITS_THREADS.set(4);
            let _ = crate::BATCH_SIZE.set(1024);
            Server { data: tempfile::tempdir().unwrap(), disks: tempfile::tempdir().unwrap() }
        }

        async fn open(&self) -> Arc<DatabaseCatalog> {
            DatabaseCatalog::open(Some(&self.data.path().to_string_lossy()), "main").await.unwrap()
        }

        fn disk(&self, name: &str) -> String {
            let path = self.disks.path().join(name);
            std::fs::create_dir_all(&path).unwrap();
            path.to_string_lossy().into_owned()
        }

        fn records(&self) -> usize {
            records(self.data.path()).len()
        }
    }

    async fn run(db: &Arc<Database>, sql: &str) {
        let purpose =
            crate::core::rql::lexer_s1::recognize_query_purpose(sql).unwrap_or_else(|| panic!("could not parse {sql}"));
        let _ = crate::core::rql::executor::execute(purpose, db.clone()).await;
        db.sync_durable().unwrap();
    }

    /// The database `name` with the table `orders` in `disk`.
    async fn with_orders(catalog: &Arc<DatabaseCatalog>, name: &str, table: &str, disk: &str) -> Arc<Database> {
        let db = catalog.create(name).await.unwrap();
        db.storage.add_location(disk, LocationRole::Primary, 1, true).unwrap();
        db.storage.pin(table, disk).unwrap();
        run(&db, &format!("CREATE TABLE {table} (id UBIGINT, v VARCHAR);")).await;
        run(&db, &format!("INSERT INTO {table} (id, v) VALUES (1, 'a'), (2, 'b');")).await;
        assert!(Path::new(disk).join(format!("{table}_schema.db")).exists());
        db
    }

    /// What `dir` has, but for the numbers its log goes on from.
    fn left(dir: &str) -> Vec<String> {
        let mut out = files_in(Path::new(dir)).unwrap();
        out.retain(|file| !file.starts_with("rasterized.wal."));
        out.sort();
        out
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_dropped_database_takes_its_files_from_its_locations() {
        let server = Server::new();
        let (disk, mirror) = (server.disk("d"), server.disk("m"));
        let catalog = server.open().await;
        let shop = catalog.create("shop").await.unwrap();
        shop.storage.add_location(&mirror, LocationRole::Backup, 1, true).unwrap();
        run(&shop, "CREATE TABLE kept (id UBIGINT);").await;
        shop.storage.add_location(&disk, LocationRole::Primary, 1, true).unwrap();
        shop.storage.pin("orders", &disk).unwrap();
        run(&shop, "CREATE TABLE orders (id UBIGINT, v VARCHAR);").await;
        run(&shop, "INSERT INTO orders (id, v) VALUES (1, 'a');").await;
        assert!(left(&mirror).iter().any(|f| f == "orders.db") && left(&mirror).iter().any(|f| f == "kept_schema.db"));

        // What a move leaves in the mirror alone, and the mark of a copy that
        // is behind.
        for file in ["orders_schema_LEDGER.db", "orders_schema_ZD.db.tmp", "__mirror_behind.orders.db", "__mirror_new.orders.db"] {
            std::fs::write(Path::new(&mirror).join(file), b"").unwrap();
        }

        // A partition of a table of its own, one of nobody's, a table's files
        // it does not name, and a file of somebody's.
        let (mine, other) = (0x51u64, 0x52u64);
        std::fs::write(server.data.path().join("shop").join(map_file(mine, 0)), b"map").unwrap();
        let part = |uid: u64| format!("{}.db", data_stem(uid, 0));
        let theirs = [part(other), "notes.txt".to_string(), "orders_old_schema.db".to_string()];
        for file in theirs.iter().chain([&part(mine)]) {
            std::fs::write(Path::new(&disk).join(file), b"rows").unwrap();
        }
        drop(shop);
        catalog.drop_database("shop", "main").await.unwrap();

        assert_eq!(left(&mirror), Vec::<String>::new(), "a mirror of nothing");
        let mut expected = theirs.to_vec();
        expected.push(wal::DEFAULT_WAL_NAME.to_string());
        expected.sort();
        assert_eq!(left(&disk), expected);
        assert_eq!(server.records(), 0);
        assert!(wal::wal_for(&disk).is_none() && wal::wal_for(&mirror).is_none());

        // The name and the directory are free, and nothing comes back.
        let again = with_orders(&catalog, "shop", "orders", &mirror).await;
        assert_eq!(again.storage.location_of("orders"), Some(mirror));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_directory_another_database_uses_is_left_as_it_is() {
        let server = Server::new();
        let disk = server.disk("d");
        let catalog = server.open().await;
        drop(with_orders(&catalog, "one", "of_one", &disk).await);
        let two = with_orders(&catalog, "two", "of_two", &disk).await;
        let before = left(&disk);
        catalog.drop_database("one", "main").await.unwrap();
        assert_eq!(left(&disk), before);
        assert!(wal::wal_for(&disk).is_some(), "the other database logs there");
        assert_eq!(server.records(), 0);
        drop(two);
    }

    /// Windows renames nothing that is open, and what a dropped database had
    /// open closes a moment after it.
    async fn renamed(from: &Path, to: &Path) {
        let since = std::time::Instant::now();
        while let Err(e) = std::fs::rename(from, to) {
            assert!(cfg!(windows) && since.elapsed().as_secs() < 20, "{}: {e}", from.display());
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    }

    /// The server stops after the list is written: before the directory of
    /// the database went, and after.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_start_finishes_what_a_drop_began_and_nothing_else() {
        let server = Server::new();
        let disk = server.disk("d");
        let data = server.data.path();
        let catalog = server.open().await;
        let shop = with_orders(&catalog, "shop", "orders", &disk).await;
        let before = left(&disk);

        let leaving = Leaving::of("shop", &shop).unwrap();
        leaving.note(data).unwrap().expect("there are files");
        assert_eq!(server.records(), 1);
        finish_all(data);
        assert_eq!((left(&disk), server.records()), (before.clone(), 0), "the database is there");

        leaving.note(data).unwrap().expect("there are files");
        assert_eq!(pending(data, &disk).as_deref(), Some("shop"));
        assert_eq!(pending(data, &server.disk("e")), None);
        drop((shop, catalog));
        let gone = data.join("shop");
        let _ = wal::remove_for(&gone.to_string_lossy());
        renamed(&gone, &data.join(".dropped-shop-1")).await;
        // Another file of one of the names, since.
        let new = Path::new(&disk).join("new");
        std::fs::write(&new, b"another's").unwrap();
        renamed(&new, &Path::new(&disk).join("orders.db")).await;
        finish_all(data);
        assert_eq!(left(&disk), ["orders.db".to_string(), wal::DEFAULT_WAL_NAME.to_string()]);
        assert_eq!(std::fs::read(Path::new(&disk).join("orders.db")).unwrap(), b"another's");
        assert_eq!(server.records(), 0);
    }
}
