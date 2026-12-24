//! Which storage locations of a customer's database the operator added.
//!
//! Where customers share a server (a tenancy policy), a location is a
//! directory of the machine and only the operator may name one. The database's
//! own `db_storage.cfg` does not say who did. So each location an operator's `STORAGE ADD LOCATION` names is
//! recorded in [`REGISTER_FILE`] too, in the directory all the databases are
//! in, under the database's identity (`database::identity`, which stays its own
//! through a rename or a new database of the name).
//!
//! A location the register does not have is **unconfirmed**. It may well be the
//! operator's, from before the register, so what the database has there goes on
//! working; nothing else of the directory is touched ([`settle`]):
//!
//! - It takes no new tables or partitions, is mirrored into by nothing, and no
//!   file in it is reaped.
//! - A table recorded there opens when its files are there, the database's own
//!   directory has none of it, and no other database keeps a table of that name
//!   there. Partitions open by their table's id, which is in their files' names
//!   and is the database's own.
//! - Every other table recorded there waits: it is said, its line kept, and its
//!   name not given again. A location where nothing opens is not used at all:
//!   its log is not replayed and its directory not made.
//!
//! - One for tables that holds a database's catalogue and does not say whose
//!   (a mirror, this database's once or another's) opens nothing.
//!
//! The operator confirms one with the statement that adds one, `STORAGE ADD
//! LOCATION '<path>'`, as a vault's provider and a ledger's anchor from before
//! 1.2.10 are approved by naming them again.
//!
//! The default database is the operator's, and so are its locations. One inside
//! the database's own directory (a branch's, a restored one's) needs nobody's
//! word either.

use std::collections::{BTreeSet, HashSet};
use std::io;
use std::path::{Path, PathBuf};

use log::{error, warn};
use parking_lot::Mutex;

use super::{DATABASE_MARKER_FILE, LocationRole, POOL_FILE, PoolState, StorageLocation, TableBackend, Whose, normalize};
use crate::core::database::identity;
use crate::core::partition::files::{PartFile, parse_name};

/// In the directory the databases are in. No table's file has such a name.
pub(super) const REGISTER_FILE: &str = "db_operator_locations.cfg";

const REGISTER_VERSION: u32 = 1;

/// One rewrite of the register at a time.
static WRITING: Mutex<()> = Mutex::new(());

type Identity = [u8; 16];

fn is_database(dir: &Path) -> bool {
    dir.join(DATABASE_MARKER_FILE).exists()
}

/// `path` as the file system has it, so a link is no other place. For one that
/// is not there, what is of it.
pub(super) fn real(path: &Path) -> PathBuf {
    if let Ok(found) = std::fs::canonicalize(path) {
        return found;
    }
    match (path.parent(), path.file_name()) {
        (Some(parent), Some(name)) if !parent.as_os_str().is_empty() => real(parent).join(name),
        _ => path.to_path_buf(),
    }
}

/// Whether one of two directories is, or is in, the other.
pub(super) fn overlap(a: &str, b: &str) -> bool {
    let (a, b) = (real(Path::new(a)), real(Path::new(b)));
    a.starts_with(&b) || b.starts_with(&a)
}

/// Whether the directory `inner` is, or is in, `outer`.
pub(super) fn within(inner: &str, outer: &str) -> bool {
    real(Path::new(inner)).starts_with(real(Path::new(outer)))
}

/// Whether two paths are one directory: a link, a bind mount or another
/// spelling is no other place.
pub(super) fn same(a: &str, b: &str) -> bool {
    a == b
        || crate::core::partition::files::same_on_disk(Path::new(a), Path::new(b))
        || real(Path::new(a)) == real(Path::new(b))
}

/// The directory the databases are in, for the one at `root`; `None` when
/// `root` is that directory: the default database.
pub(super) fn beside(root: &str) -> Option<PathBuf> {
    real(Path::new(root)).parent().filter(|p| is_database(p)).map(Path::to_path_buf)
}

// ------------------------------------------------------------ the register

/// What the operator added: a database's identity and a path, each.
#[derive(Debug, Default)]
struct Register(Vec<(Identity, String)>);

impl Register {
    fn holds(&self, id: &Identity, path: &str) -> bool {
        self.0.iter().any(|(of, at)| of == id && same(at, path))
    }
}

fn hex(id: &Identity) -> String {
    id.iter().map(|b| format!("{b:02x}")).collect()
}

fn read_register(data: &Path) -> io::Result<Register> {
    let path = data.join(REGISTER_FILE);
    let text = match std::fs::read_to_string(&path) {
        Ok(text) => text,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Register::default()),
        Err(e) => return Err(e),
    };
    let mut out = Register::default();
    for line in text.lines() {
        match line.split('\t').collect::<Vec<_>>().as_slice() {
            ["version", v] if v.trim().parse::<u32>().map_or(true, |v| v > REGISTER_VERSION) => {
                return Err(io::Error::new(io::ErrorKind::InvalidData, format!("its version is {v}, which this build does not read")));
            }
            ["location", id, at] if id.len() == 32 => {
                if let Ok(id) = u128::from_str_radix(id, 16) {
                    out.0.push((id.to_be_bytes(), normalize(at)));
                }
            }
            _ => {}
        }
    }
    Ok(out)
}

/// Records that the operator added `path` to the database at `root`, or
/// (`on` false) took it out.
pub(super) fn record(root: &str, path: &str, on: bool) -> Result<(), String> {
    let Some(data) = beside(root) else { return Ok(()) };
    let failed = |e: io::Error| format!("{} could not be written: {e}", data.join(REGISTER_FILE).display());
    let id = identity::ensure(Path::new(root)).map_err(failed)?;
    let _one_at_a_time = WRITING.lock();
    let mut register = read_register(&data).map_err(failed)?;
    if register.holds(&id, path) == on {
        return Ok(());
    }
    if on {
        register.0.push((id, path.to_string()));
    } else {
        register.0.retain(|(of, at)| !(*of == id && same(at, path)));
    }
    let mut text = format!(
        "# Storage locations the operator added to the databases here. Rewritten by the server.\nversion\t{REGISTER_VERSION}\n"
    );
    for (of, at) in &register.0 {
        text.push_str(&format!("location\t{}\t{at}\n", hex(of)));
    }
    let temp = data.join(format!("{REGISTER_FILE}.tmp"));
    std::fs::write(&temp, text.as_bytes()).map_err(failed)?;
    crate::core::sync_path::replace_durably("storage.pool_config", &temp, &data.join(REGISTER_FILE)).map_err(failed)
}

// ----------------------------------------------------- the other databases

/// Another database of the server, by what its pool file says.
struct Neighbour {
    root: String,
    name: String,
    /// Whether it has the identity of the database that asks: its branch, or
    /// what it is a branch of. The register does not tell the two apart.
    kin: bool,
    /// Whether its pool file could be read, or is not there. What one that
    /// could not names is not known.
    known: bool,
    /// The locations the operator is known to have given it.
    vouched: Vec<String>,
    /// The directories it names, but for its own.
    dirs: Vec<String>,
    /// Those of them that hold copies of its tables.
    mirrors: Vec<String>,
    /// `(directory, table)`, for every table it places in one.
    tables: Vec<(String, String)>,
    /// The directories it was copied from: its maps name them, and its files
    /// are elsewhere.
    copied_from: Vec<String>,
}

impl Neighbour {
    /// `own` is the identity of the database that asks: a branch has its
    /// parent's, and with it the parent's lines of the register.
    fn read(dir: &Path, default: bool, register: &Register, own: Option<Identity>) -> Neighbour {
        let root = dir.to_string_lossy().into_owned();
        let mut dirs = Vec::new();
        let mut mirrors = Vec::new();
        let mut tables = Vec::new();
        let mut copied_from = Vec::new();
        let (known, text) = match std::fs::read(dir.join(POOL_FILE)) {
            Ok(bytes) => (true, String::from_utf8_lossy(&bytes).into_owned()),
            Err(e) => (e.kind() == io::ErrorKind::NotFound, String::new()),
        };
        for line in text.lines().filter(|l| !l.starts_with('#')) {
            // What waits for the operator there is claimed all the same.
            let line = line.strip_prefix("unconfirmed\t").unwrap_or(line);
            match line.split('\t').collect::<Vec<_>>().as_slice() {
                ["location", role, _, _, path] if !same(path, &root) => {
                    if LocationRole::parse(role) == Some(LocationRole::Backup) {
                        mirrors.push(normalize(path));
                    }
                    dirs.push(normalize(path));
                }
                ["table", at, name @ ..] if !name.is_empty() => {
                    if let Some(at) = TableBackend::parse(at).directory().filter(|at| !same(at, &root)) {
                        tables.push((at.to_string(), name.join("\t")));
                    }
                }
                ["alias", from, _] => copied_from.push(normalize(from)),
                _ => {}
            }
        }
        let id = identity::read(dir).ok().flatten();
        let kin = id.is_some() && id == own;
        let vouched = if default {
            dirs.clone()
        } else if id == own {
            Vec::new()
        } else {
            register.0.iter().filter(|(of, _)| Some(*of) == id).map(|(_, at)| at.clone()).collect()
        };
        let name = dir.file_name().map_or_else(String::new, |n| n.to_string_lossy().into_owned());
        Neighbour { root, name, kin, known, vouched, dirs, mirrors, tables, copied_from }
    }

    fn was_given(&self, path: &str) -> bool {
        self.vouched.iter().any(|at| overlap(at, path))
    }

    /// Whether it mirrors its tables into `path`, or into a directory in it
    /// or around it, by what is there: a line alone moves no file, and one
    /// nobody confirmed may name a directory its database never had.
    fn copies_into(&self, path: &str) -> bool {
        self.mirrors.iter().filter(|at| overlap(at, path)).any(|at| {
            std::fs::read_dir(at).into_iter().flatten().flatten().any(|entry| {
                let file = entry.file_name();
                let Some(table) = file.to_str().and_then(|f| f.strip_suffix("_schema.db")) else { return false };
                in_own_directory(&self.root, table) || self.tables.iter().any(|(_, name)| name == table)
            })
        })
    }

    /// Whether it has the table `name`, which its pool file places outside
    /// its directory. One that is not open is believed.
    fn has_in_catalogue(&self, name: &str) -> bool {
        crate::core::database::catalog::open_at(&self.root)
            .is_none_or(|db| !db.storage.was_a_line_only(name) || db.relation(name).is_some())
    }

    /// Whether the partitions in `path` that the maps `uids` name are its own
    /// before they are those of a copy of it.
    fn is_the_original_of(&self, path: &str, uids: &HashSet<u64>) -> bool {
        !self.is_leftover()
            && !self.copied_from.iter().any(|from| same(from, path))
            && (self.kin && self.dirs.iter().any(|at| overlap(at, path))
                || has_partition(path, &own_uids(&self.root).intersection(uids).copied().collect()))
    }

    /// What a branch or a drop cut short left, which is swept later in the
    /// same start. No database has such a name.
    fn is_leftover(&self) -> bool {
        self.name.starts_with('.')
    }

    /// Whether it keeps a table `name` in `path`, as far as can be told.
    fn keeps(&self, path: &str, name: &str) -> bool {
        if self.is_leftover() {
            return false;
        }
        if !self.known {
            return true;
        }
        // A mirror has the files of its tables, wherever those are.
        let mirrored = self.mirrors.iter().any(|at| same(at, path))
            && (in_own_directory(&self.root, name) || self.tables.iter().any(|(_, table)| table == name));
        mirrored || self.tables.iter().any(|(at, table)| table == name && same(at, path))
            && (self.was_given(path) || has_table(&self.root, path, name))
    }
}

/// The other databases of the server the one at `root` is of.
fn neighbours(root: &str, register: &Register) -> Vec<Neighbour> {
    let own = real(Path::new(root));
    let data = beside(root).unwrap_or_else(|| own.clone());
    databases_of(&data, &own, register)
}

/// The databases in `data` and the one it is, but for the one at `own`.
fn databases_of(data: &Path, own: &Path, register: &Register) -> Vec<Neighbour> {
    let id = identity::read(own).ok().flatten();
    let mut out = Vec::new();
    if data != own {
        out.push(Neighbour::read(data, true, register, id));
    }
    let Ok(entries) = std::fs::read_dir(data) else { return out };
    for entry in entries.flatten() {
        let dir = entry.path();
        // A dropped one whose directory could not be removed yet has nothing.
        if entry.file_name().to_string_lossy().starts_with(crate::core::database::catalog::DROPPED_PREFIX) {
            continue;
        }
        if dir.is_dir() && is_database(&dir) && real(&dir) != own {
            out.push(Neighbour::read(&dir, false, register, id));
        }
    }
    out
}

/// Whether the files of the table `name` are in `dir` and the directory of
/// its database, `root`, has none: they were created or moved there. A line
/// alone moves no file.
pub(super) fn has_table(root: &str, dir: &str, name: &str) -> bool {
    let there = |file: String| Path::new(dir).join(file).exists();
    (there(format!("{name}_schema.db")) || there(format!("{name}_pointers.db"))) && !in_own_directory(root, name)
}

/// Whether the directory of the database, `root`, has the table `name`.
pub(super) fn in_own_directory(root: &str, name: &str) -> bool {
    let here = |file: String| std::fs::metadata(Path::new(root).join(file)).is_ok_and(|m| m.len() > 0);
    here(format!("{name}_schema.db")) || here(format!("{name}.memdef"))
}

/// The partitioned tables of the database at `root`, by the maps it keeps.
pub(super) fn own_uids(root: &str) -> HashSet<u64> {
    let mut out = HashSet::new();
    for entry in std::fs::read_dir(root).into_iter().flatten().flatten() {
        if let Some(PartFile::Map { uid, .. }) = entry.file_name().to_str().and_then(parse_name) {
            out.insert(uid);
        }
    }
    out
}

/// Whether the partitioned table `uid` is another database's of this server
/// and not one of the database at `root`: by the maps, which a branch has of
/// its parent's tables too.
pub(super) fn is_anothers(root: &str, uid: u64) -> bool {
    let own = real(Path::new(root));
    if own_uids(root).contains(&uid) {
        return false;
    }
    let data = beside(root).unwrap_or_else(|| own.clone());
    let holds = |dir: &Path| real(dir) != own && own_uids(&dir.to_string_lossy()).contains(&uid);
    holds(&data)
        || std::fs::read_dir(&data)
            .into_iter()
            .flatten()
            .flatten()
            .any(|entry| is_database(&entry.path()) && holds(&entry.path()))
}

fn has_partition(dir: &str, uids: &HashSet<u64>) -> bool {
    !uids.is_empty()
        && std::fs::read_dir(dir).into_iter().flatten().flatten().any(|entry| {
            matches!(entry.file_name().to_str().and_then(parse_name), Some(PartFile::Data { uid, .. }) if uids.contains(&uid))
        })
}

fn register_beside(data: &Path) -> Register {
    read_register(data).unwrap_or_else(|e| {
        error!(
            "{} cannot be read ({e}): no storage location of a customer's database counts as confirmed",
            data.join(REGISTER_FILE).display()
        );
        Register::default()
    })
}

/// Why the partition files in `dir` that the database at `root` does not know
/// are not its to delete, or `None`. On every server: two databases given one
/// directory deleted each other's.
pub(super) fn shared(root: &str, dir: &str) -> Option<String> {
    shared_among(&beside(root).unwrap_or_else(|| real(Path::new(root))), Path::new(root), dir)
}

/// [`shared`], among the databases in `data`; `root` need not be there.
pub(super) fn shared_among(data: &Path, root: &Path, dir: &str) -> Option<String> {
    let data = real(data);
    #[cfg(feature = "tde")]
    for entry in std::fs::read_dir(&data).into_iter().flatten().flatten() {
        let name = entry.file_name().to_string_lossy().into_owned();
        if entry.path().is_dir()
            && real(&entry.path()) != real(root)
            && crate::core::tde::is_customer_controlled(&data, &name)
            && crate::core::tde::unlocked(&data, &name).is_none()
        {
            return Some(format!("which directories the database {name:?} uses cannot be read: its key is not held"));
        }
    }
    databases_of(&data, &real(root), &register_beside(&data))
        .iter()
        .find(|n| {
            !n.known
                || same(&n.root, dir)
                || n.dirs.iter().chain(&n.vouched).chain(n.tables.iter().map(|(at, _)| at)).any(|at| same(at, dir))
        })
        .map(|n| {
            if n.known {
                format!("the database in {} uses that directory too", n.root)
            } else {
                format!("which directories the database in {} uses cannot be read", n.root)
            }
        })
}

/// Another database that keeps a table `name` in `dir`, or whose pool file
/// cannot be read to tell. On every server: one with a table of the name in
/// `dir` lost its rows to the table moved there.
pub(super) fn keeper(root: &str, dir: &str, name: &str) -> Option<String> {
    let register = register_beside(&beside(root).unwrap_or_else(|| real(Path::new(root))));
    neighbours(root, &register).into_iter().find(|n| n.keeps(dir, name)).map(|n| n.name)
}

/// Whether one of `locations`, those the customer's database at `root` has
/// tables in, waits for the operator and is another database's too. A copy of
/// it takes whole directories, so it would hold the other's tables.
pub(super) fn shared_and_unconfirmed(root: &str, locations: &[String]) -> bool {
    let Some(data) = beside(root) else { return false };
    let own = real(Path::new(root));
    let outside: Vec<&String> = locations.iter().filter(|at| !real(Path::new(at)).starts_with(&own)).collect();
    if outside.is_empty() {
        return false;
    }
    let register = register_beside(&data);
    let id = identity::read(Path::new(root)).ok().flatten();
    outside.iter().any(|at| !id.is_some_and(|id| register.holds(&id, at)) && shared(root, at).is_some())
}

/// Why the operator cannot add `path` to the customer's database at `root`,
/// or `None`. `new`: it is not one of its locations yet, so nothing of its
/// own is there.
pub(super) fn refusal(root: &str, path: &str, new: bool) -> Option<String> {
    let data = beside(root)?;
    let register = register_beside(&data);
    neighbours(root, &register)
        .iter()
        .find(|n| {
            n.was_given(path)
                || (new
                    && n.dirs.iter().any(|at| overlap(at, path) && (n.kin || has_partition(at, &own_uids(&n.root)))))
                || (new && n.copies_into(path))
                || (new
                    && n.tables.iter().any(|(at, table)| {
                        overlap(at, path) && has_table(&n.root, at, table) && n.has_in_catalogue(table)
                    }))
        })
        .map(|n| format!("{path} is a storage location of another database, {:?}: each needs a directory of its own", n.name))
}

/// The state's waiting tables and unused locations, and how many are an
/// original's, to tell a change by.
fn waiting(state: &PoolState) -> (BTreeSet<String>, BTreeSet<String>, usize) {
    let locations = state.held_locations.iter().map(|l| l.path.clone()).collect();
    (state.held_tables.keys().cloned().collect(), locations, state.originals.len())
}

/// Judges every location of the customer's database at `root` but its own
/// directory (module docs), as read from its pool file. Returns whether the
/// file has to be written again.
pub(super) fn settle(state: &mut PoolState, root: &str) -> bool {
    if state.locations.len() <= 1 && state.held_locations.is_empty() {
        return false;
    }
    let Some(data) = beside(root) else { return false };
    let before = waiting(state);
    let register = register_beside(&data);
    let id = identity::read(Path::new(root)).ok().flatten();
    let others = neighbours(root, &register);
    let uids = own_uids(root);
    let own = real(Path::new(root));

    let mut judged: Vec<StorageLocation> = Vec::new();
    for location in state.locations.split_off(1).into_iter().chain(std::mem::take(&mut state.held_locations)) {
        if !judged.iter().any(|l| l.path == location.path) {
            judged.push(location);
        }
    }
    for mut location in judged {
        let path = location.path.clone();
        // Another database's own directory is never followed, whatever is
        // there, and one with a catalogue that may be anyone's not before the
        // operator has said so.
        let is = super::whose(root, &path, location.role);
        let foreign = is != Whose::Free;
        // Where this database was copied from: its partitions are in the copy,
        // under the same names as the original's.
        let original = state.originals.contains(&path)
            || state.aliases.iter().any(|(from, _)| same(from, &path))
                && others.iter().any(|n| n.is_the_original_of(&path, &uids));
        if original {
            state.originals.insert(path.clone());
        }
        // (The register may name it: a copy has the original's identity.)
        location.confirmed = is != Whose::Another
            && !original
            && (real(Path::new(&path)).starts_with(&own) || id.is_some_and(|id| register.holds(&id, &path)));
        let mut tables: Vec<String> = state
            .placements
            .iter()
            .filter(|(_, spec)| TableBackend::parse(spec).directory() == Some(path.as_str()))
            .map(|(table, _)| table.clone())
            .collect();
        for (table, at) in &state.held_tables {
            if *at == path && !state.placements.contains_key(table) {
                tables.push(table.clone());
            }
        }
        tables.sort_unstable();
        let mut opens = 0usize;
        let mut waits: Vec<String> = Vec::new();
        for table in tables {
            let follows = location.confirmed
                || (!foreign
                    && location.role == LocationRole::Primary
                    && has_table(root, &path, &table)
                    && !others.iter().any(|n| n.keeps(&path, &table)));
            if follows {
                state.held_tables.remove(&table);
                state.placements.insert(table, path.clone());
                opens += 1;
            } else {
                state.placements.remove(&table);
                state.held_tables.insert(table.clone(), path.clone());
                waits.push(table);
            }
        }
        if location.confirmed {
            state.locations.push(location);
            continue;
        }
        let used = opens > 0
            || (!foreign && !original && location.role == LocationRole::Primary && has_partition(&path, &uids));
        warn!(
            "the database in {root} has the storage location {path}, and nothing says that the operator of this server \
             added it: it takes no new tables{}. If it is yours, confirm it with STORAGE ADD LOCATION '{path}' in that \
             database; if not, STORAGE DROP LOCATION '{path}' takes it out",
            match (used, location.role) {
                (true, _) => ", and what the database has there is served",
                (false, LocationRole::Backup) => ", and is not mirrored into",
                (false, LocationRole::Primary) if is == Whose::Unknown => {
                    ", and is not used: it holds a database's catalogue, as a mirror does, and nothing says of which"
                }
                (false, LocationRole::Primary) => ", and is not used",
            }
        );
        if !waits.is_empty() {
            error!(
                "table(s) {waits:?} of the database in {root} are recorded in {path} and stay closed until the operator \
                 confirms that location: their files are not there, or it cannot be told that they are this database's"
            );
        }
        if used {
            state.locations.push(location);
        } else {
            state.held_locations.push(location);
        }
    }
    waiting(state) != before
}

#[cfg(test)]
mod tests {
    use super::super::StorageManager;
    use super::*;
    use crate::core::partition::files::PREFIX;

    /// A server's directory with the databases `names`, and one beside it for
    /// the disks.
    struct Server {
        data: tempfile::TempDir,
        disks: tempfile::TempDir,
    }

    impl Server {
        fn new(names: &[&str]) -> Server {
            let server = Server { data: tempfile::tempdir().unwrap(), disks: tempfile::tempdir().unwrap() };
            std::fs::write(server.data.path().join(DATABASE_MARKER_FILE), b"").unwrap();
            for name in names {
                std::fs::create_dir_all(server.root(name)).unwrap();
                std::fs::write(Path::new(&server.root(name)).join(DATABASE_MARKER_FILE), b"").unwrap();
                identity::ensure(Path::new(&server.root(name))).unwrap();
            }
            server
        }

        fn root(&self, name: &str) -> String {
            self.data.path().join(name).to_string_lossy().into_owned()
        }

        fn disk(&self, name: &str) -> String {
            let path = self.disks.path().join(name);
            std::fs::create_dir_all(&path).unwrap();
            path.to_string_lossy().into_owned()
        }

        /// The pool file 1.2.9 wrote for `name`, with these locations for
        /// tables and these tables.
        fn pool_file(&self, name: &str, locations: &[&str], tables: &[(&str, &str)]) {
            let root = self.root(name);
            let mut text = format!("version\t1\npolicy\tround-robin\nmin_free_bytes\t0\nlocation\tprimary\t1\tenabled\t{root}\n");
            for at in locations {
                text.push_str(&format!("location\tprimary\t1\tenabled\t{at}\n"));
            }
            for (at, table) in tables {
                text.push_str(&format!("table\t{at}\t{table}\n"));
            }
            std::fs::write(Path::new(&root).join(POOL_FILE), text).unwrap();
        }

        fn open(&self, name: &str) -> StorageManager {
            StorageManager::try_open_as(&self.root(name), true).unwrap()
        }
    }

    fn table_in(dir: &str, name: &str) {
        std::fs::write(Path::new(dir).join(format!("{name}_schema.db")), b"schema").unwrap();
        std::fs::write(Path::new(dir).join(format!("{name}_pointers.db")), b"").unwrap();
    }

    fn close(pool: StorageManager) {
        for path in pool.all_paths() {
            let _ = crate::core::wal::remove_for(&path);
        }
    }

    #[test]
    fn a_location_from_before_the_register_serves_its_tables_until_it_is_confirmed() {
        let server = Server::new(&["shop"]);
        let disk = server.disk("d");
        table_in(&disk, "orders");
        server.pool_file("shop", &[&disk], &[(&disk, "orders")]);

        let pool = server.open("shop");
        assert_eq!(pool.location_of("orders").as_deref(), Some(disk.as_str()), "it goes on being served");
        assert!(pool.holds_partitions_at(&disk));
        assert!(!pool.takes_tables(&disk));
        assert!(pool.not_reaped(&disk).is_some());
        for n in 0..4 {
            assert_eq!(pool.place(&format!("t{n}")), Some(server.root("shop")), "no new table goes there");
            assert_eq!(pool.deal_partition(7, false), Some(server.root("shop")), "nor a partition");
        }
        close(pool);

        // Confirmed, it is as any other, after a restart too.
        let pool = server.open("shop");
        assert!(pool.confirm_location(&disk).unwrap().is_some());
        assert!(pool.takes_tables(&disk));
        assert_eq!(pool.confirm_location(&disk).unwrap(), None, "once");
        close(pool);
        let pool = server.open("shop");
        assert!(pool.takes_tables(&disk));
        assert_eq!(pool.not_reaped(&disk), None);
        assert_eq!(pool.place("later").as_deref(), Some(disk.as_str()), "it takes tables again");
        close(pool);
    }

    #[test]
    fn a_location_nothing_vouches_for_leads_to_no_other_databases_files() {
        let server = Server::new(&["one", "two"]);
        let (disk, empty) = (server.disk("d"), server.disk("e"));
        table_in(&disk, "secret");
        server.pool_file("two", &[&disk], &[(&disk, "secret")]);
        // The first names them too; its own table never left its directory.
        table_in(&server.root("one"), "secret");
        server.pool_file("one", &[&disk, &empty], &[(&disk, "secret")]);

        for _ in 0..2 {
            let one = server.open("one");
            assert_eq!(one.all_paths(), [server.root("one")]);
            assert_eq!(one.location_of("secret"), None);
            assert!(one.is_waiting("secret"));
            assert!(one.pin("mine", &disk).is_err() && one.pin("mine", &empty).is_err());
            assert_eq!(one.partition_dir_now(&disk), None);
            let copied = super::super::data_locations(Path::new(&server.root("one"))).unwrap();
            assert!(copied.is_empty(), "no backup or branch of it takes them: {copied:?}");
            close(one);
            let two = server.open("two");
            assert_eq!(two.location_of("secret").as_deref(), Some(disk.as_str()), "their owner is not affected");
            assert!(!two.is_waiting("secret"));
            close(two);
        }
        assert!(!Path::new(&empty).join(crate::core::wal::DEFAULT_WAL_NAME).exists(), "nothing was written there");

        // Two that look alike: neither, until the operator says whose it is.
        std::fs::remove_file(Path::new(&server.root("one")).join("secret_schema.db")).unwrap();
        for name in ["one", "two", "one"] {
            let pool = server.open(name);
            assert!(pool.is_waiting("secret"), "{name}");
            close(pool);
        }
        let two = server.open("two");
        assert!(two.confirm_location(&disk).unwrap().is_some());
        assert!(two.is_waiting("secret"), "it is opened with the next start");
        close(two);
        let two = server.open("two");
        assert_eq!(two.location_of("secret").as_deref(), Some(disk.as_str()));
        close(two);
        let one = server.open("one");
        assert!(one.is_waiting("secret"));
        assert!(one.confirm_location(&disk).unwrap_err().contains("another database"));
        close(one);
    }

    #[test]
    fn an_operators_location_is_in_the_register_and_out_of_it() {
        let server = Server::new(&["shop", "other"]);
        let disk = server.disk("d");
        let pool = server.open("shop");
        pool.add_location(&disk, LocationRole::Primary, 1, true).unwrap();
        assert!(pool.takes_tables(&disk));
        close(pool);
        let pool = server.open("shop");
        assert!(pool.takes_tables(&disk), "after a restart");
        let other = server.open("other");
        for at in [disk.clone(), format!("{disk}/deeper"), server.root("shop")] {
            assert!(other.add_location(&at, LocationRole::Primary, 1, true).is_err(), "{at}");
        }
        close(other);
        pool.drop_location(&disk).unwrap();
        close(pool);
        let text = std::fs::read_to_string(server.data.path().join(REGISTER_FILE)).unwrap();
        assert!(!text.contains(&disk), "{text}");
        // A line that comes back without the operator counts for nothing.
        server.pool_file("shop", &[&disk], &[]);
        let pool = server.open("shop");
        assert_eq!(pool.role_of(&disk), None);
        assert_eq!(pool.drop_location(&disk).unwrap(), disk, "the operator can take it out");
        close(pool);
        let text = std::fs::read_to_string(Path::new(&server.root("shop")).join(POOL_FILE)).unwrap();
        assert!(!text.contains(&disk), "{text}");
    }

    /// A branch's pool file, as `CREATE BRANCH` and a restore write it: where
    /// the parent's directory is now comes last, after the tables.
    #[test]
    fn a_branch_finds_its_partitions_and_never_its_parents() {
        let server = Server::new(&["shop", "copy"]);
        let disk = server.disk("d");
        server.pool_file("shop", &[&disk], &[(&disk, "orders")]);
        let parent = server.open("shop");
        parent.confirm_location(&disk).unwrap();
        close(parent);

        let root = server.root("copy");
        let id = std::fs::read(Path::new(&server.root("shop")).join(identity::IDENTITY_FILE)).unwrap();
        std::fs::write(Path::new(&root).join(identity::IDENTITY_FILE), id).unwrap();
        std::fs::copy(Path::new(&server.root("shop")).join(POOL_FILE), Path::new(&root).join(POOL_FILE)).unwrap();
        let moved = format!("{root}/pool-location-0");
        std::fs::create_dir_all(&moved).unwrap();
        crate::core::storage::repoint_restored_pool(
            Path::new(&root),
            Path::new(&root),
            Some(&server.root("shop")),
            &[(disk.clone(), moved.clone())],
        )
        .unwrap();
        let text = std::fs::read_to_string(Path::new(&root).join(POOL_FILE)).unwrap();
        assert!(text.find("\nalias\t") > text.find("\ntable\t"), "{text}");

        for _ in 0..2 {
            let copy = server.open("copy");
            assert_eq!(copy.partition_dir_now(&disk).as_deref(), Some(moved.as_str()));
            let refused = copy.add_location(&disk, LocationRole::Primary, 1, true).unwrap_err();
            assert!(refused.contains("another database"), "{refused}");
            close(copy);
        }
        // 1.2.9 let the operator add it. The copy's partitions are its own
        // still, and the directory stays the parent's.
        let file = Path::new(&root).join(POOL_FILE);
        let text = std::fs::read_to_string(&file).unwrap();
        let line = format!("location\tprimary\t1\tenabled\t{moved}\n");
        assert!(text.contains(&line), "{text}");
        std::fs::write(&file, text.replace(&line, &format!("{line}location\tprimary\t1\tenabled\t{disk}\n"))).unwrap();
        for name in ["shop", "copy"] {
            std::fs::write(Path::new(&server.root(name)).join(format!("{PREFIX}{:016x}_map_0.db", 0x44)), b"map").unwrap();
        }
        std::fs::write(Path::new(&disk).join(format!("{PREFIX}{:016x}_00000000.db", 0x44)), b"rows").unwrap();
        table_in(&disk, "late");
        let text = std::fs::read_to_string(&file).unwrap();
        std::fs::write(&file, text.replace("\ntable\t", &format!("\ntable\t{disk}\tlate\ntable\t"))).unwrap();
        for _ in 0..2 {
            let copy = server.open("copy");
            assert_eq!(copy.partition_dir_now(&disk).as_deref(), Some(moved.as_str()));
            assert_eq!(copy.location_of("late").as_deref(), Some(disk.as_str()), "its table there is served");
            assert!(copy.confirm_location(&disk).unwrap_err().contains("another database"));
            close(copy);
        }
        // It stays so when the parent is gone and its files are not.
        std::fs::remove_dir_all(server.root("shop")).unwrap();
        for _ in 0..2 {
            let copy = server.open("copy");
            assert_eq!(copy.partition_dir_now(&disk).as_deref(), Some(moved.as_str()));
            close(copy);
        }
    }

    /// A restored database given its old directory again has partitions of its
    /// own there. A branch of it, whose maps name them too, is no original.
    #[test]
    fn a_directory_given_again_after_a_restore_is_the_databases_own() {
        let server = Server::new(&["shop", "dev"]);
        let disk = server.disk("d");
        let uid = 0x55u64;
        std::fs::write(Path::new(&disk).join(format!("{PREFIX}{uid:016x}_00000000.db")), b"rows").unwrap();
        for name in ["shop", "dev"] {
            let root = server.root(name);
            std::fs::write(Path::new(&root).join(format!("{PREFIX}{uid:016x}_map_0.db")), b"map").unwrap();
            let moved = format!("{root}/pool-location-0");
            std::fs::create_dir_all(&moved).unwrap();
            let own: &[&str] = if name == "shop" { &[&moved, &disk] } else { &[&moved] };
            server.pool_file(name, own, &[]);
            let file = Path::new(&root).join(POOL_FILE);
            let text = std::fs::read_to_string(&file).unwrap() + &format!("alias\t{disk}\t{moved}\n");
            std::fs::write(&file, text).unwrap();
        }
        let shop = server.open("shop");
        assert_eq!(shop.partition_dir_now(&disk).as_deref(), Some(disk.as_str()));
        assert!(shop.confirm_location(&disk).unwrap().is_some());
        close(shop);
        let dev = server.open("dev");
        assert_eq!(dev.partition_dir_now(&disk), Some(format!("{}/pool-location-0", server.root("dev"))));
        close(dev);
    }

    /// The operator's own database waits for nobody once its location is back.
    #[test]
    fn a_waiting_table_of_the_default_database_opens_with_its_location() {
        let server = Server::new(&[]);
        let (root, disk) = (server.data.path().to_string_lossy().into_owned(), server.disk("d"));
        table_in(&disk, "orders");
        let text = format!("version\t1\nlocation\tprimary\t1\tenabled\t{root}\ntable\t{disk}\torders\n");
        std::fs::write(Path::new(&root).join(POOL_FILE), text).unwrap();
        let open = || StorageManager::try_open_as(&root, true).unwrap();
        let pool = open();
        assert!(pool.is_waiting("orders"));
        pool.add_location(&disk, LocationRole::Primary, 1, true).unwrap();
        close(pool);
        for _ in 0..2 {
            let pool = open();
            assert_eq!(pool.location_of("orders").as_deref(), Some(disk.as_str()));
            assert!(!pool.is_waiting("orders"));
            close(pool);
        }
    }

    /// What a branch cut short left has its parent's pool file.
    #[test]
    fn a_leftover_of_a_branch_closes_no_table() {
        let server = Server::new(&["shop", ".branching-copy"]);
        let disk = server.disk("d");
        table_in(&disk, "orders");
        for name in ["shop", ".branching-copy"] {
            server.pool_file(name, &[&disk], &[(&disk, "orders")]);
        }
        let shop = server.open("shop");
        assert_eq!(shop.location_of("orders").as_deref(), Some(disk.as_str()));
        close(shop);
    }

    #[test]
    fn partitions_open_by_their_tables_id_and_nobody_elses_are_reaped() {
        let server = Server::new(&["shop", "other"]);
        let disk = server.disk("d");
        let (mine, theirs) = (0x11u64, 0x22u64);
        for (name, uid) in [("shop", mine), ("other", theirs)] {
            std::fs::write(Path::new(&server.root(name)).join(format!("{PREFIX}{uid:016x}_map_0.db")), b"map").unwrap();
            server.pool_file(name, &[&disk], &[]);
        }
        std::fs::write(Path::new(&disk).join(format!("{PREFIX}{mine:016x}_00000000.db")), b"rows").unwrap();
        let shop = server.open("shop");
        assert_eq!(shop.partition_dir_now(&disk).as_deref(), Some(disk.as_str()));
        assert!(shop.not_reaped(&disk).is_some());
        // The other has none there, confirmed or not it deletes nothing.
        let other = server.open("other");
        assert_eq!(other.partition_dir_now(&disk), None);
        close(other);
        close(shop);
        // Without a policy as well: both are followed, neither reaps.
        server.pool_file("shop", &[&disk], &[]);
        server.pool_file("other", &[&disk], &[]);
        for name in ["shop", "other"] {
            let pool = StorageManager::try_open_as(&server.root(name), false).unwrap();
            assert!(pool.takes_tables(&disk));
            assert!(pool.not_reaped(&disk).is_some(), "{name}");
            close(pool);
        }
    }

    /// Two that 1.2.9 gave one directory: each can leave it, and no table
    /// moved there takes the place of the other's.
    #[test]
    fn a_shared_directory_can_be_left_and_keeps_the_others_tables() {
        let server = Server::new(&["one", "two"]);
        let disk = server.disk("d");
        let (mine, theirs, nobodys) = (0x31u64, 0x32u64, 0x33u64);
        for (name, uid) in [("one", mine), ("two", theirs)] {
            std::fs::write(Path::new(&server.root(name)).join(format!("{PREFIX}{uid:016x}_map_0.db")), b"map").unwrap();
        }
        table_in(&disk, "same");
        server.pool_file("one", &[&disk], &[]);
        server.pool_file("two", &[&disk], &[(&disk, "same")]);
        let data = |uid: u64| Path::new(&disk).join(format!("{PREFIX}{uid:016x}_00000000.db"));
        std::fs::write(data(mine), b"rows").unwrap();
        std::fs::write(data(theirs), b"rows").unwrap();

        let one = StorageManager::try_open_as(&server.root("one"), false).unwrap();
        assert_eq!(one.kept_by_another(&disk, "same").as_deref(), Some("two"));
        assert_eq!(one.kept_by_another(&disk, "other"), None);
        assert!(one.drop_location(&disk).unwrap_err().contains("1 partition file(s)"), "its own are still there");
        std::fs::remove_file(data(mine)).unwrap();
        // One no database has a map of may be its own.
        std::fs::write(data(nobodys), b"rows").unwrap();
        assert!(one.drop_location(&disk).is_err());
        std::fs::remove_file(data(nobodys)).unwrap();
        one.drop_location(&disk).unwrap();
        assert!(data(theirs).exists());
        close(one);
        let _ = crate::core::wal::remove_for(&disk);
    }

    /// Two names of one directory are made one, and a partition whose map has
    /// the other is found when the link has gone.
    #[cfg(unix)]
    #[test]
    fn a_partition_recorded_under_a_dropped_name_is_found_without_the_link() {
        let server = Server::new(&["one"]);
        let disk = server.disk("d");
        let link = format!("{disk}-link");
        std::os::unix::fs::symlink(&disk, &link).unwrap();
        std::fs::write(Path::new(&server.root("one")).join(format!("{PREFIX}{:016x}_map_0.db", 0x41u64)), b"map").unwrap();
        server.pool_file("one", &[&disk, &link], &[]);
        let one = StorageManager::try_open_as(&server.root("one"), false).unwrap();
        assert_eq!(one.all_paths().len(), 2);
        close(one);
        std::fs::remove_file(&link).unwrap();
        let one = StorageManager::try_open_as(&server.root("one"), false).unwrap();
        assert_eq!(one.partition_dir_now(&link).as_deref(), Some(disk.as_str()));
        close(one);
    }

    #[test]
    fn a_mirror_is_its_own_databases() {
        let server = Server::new(&["one", "two"]);
        let disk = server.disk("m");
        table_in(&server.root("two"), "secret");
        table_in(&disk, "secret");
        table_in(&disk, "mine");
        server.pool_file("two", &[], &[]);
        let file = Path::new(&server.root("two")).join(POOL_FILE);
        let mut text = std::fs::read_to_string(&file).unwrap();
        text.push_str(&format!("location\tbackup\t1\tenabled\t{disk}\n"));
        std::fs::write(&file, text).unwrap();
        server.pool_file("one", &[&disk], &[(&disk, "mine"), (&disk, "secret")]);
        let one = server.open("one");
        assert!(one.is_waiting("secret"));
        assert_eq!(one.location_of("secret"), None);
        assert_eq!(one.location_of("mine").as_deref(), Some(disk.as_str()), "no other database has a table of the name");
        close(one);
    }

    /// A mirror holds the database's catalogue. Made a primary location since,
    /// it is still this database's: at once where it says so, and else, as it
    /// may be what is left of another's, once the operator has.
    #[test]
    fn a_mirror_made_primary_goes_on_serving_its_tables() {
        for identity_there in [true, false] {
            let server = Server::new(&["shop"]);
            let disk = server.disk("m");
            std::fs::write(Path::new(&disk).join(DATABASE_MARKER_FILE), b"").unwrap();
            if identity_there {
                let own = Path::new(&server.root("shop")).join(identity::IDENTITY_FILE);
                std::fs::copy(own, Path::new(&disk).join(identity::IDENTITY_FILE)).unwrap();
            }
            table_in(&disk, "orders");
            server.pool_file("shop", &[&disk], &[(&disk, "orders")]);
            for _ in 0..2 {
                let pool = server.open("shop");
                assert_eq!(pool.is_waiting("orders"), !identity_there);
                assert_eq!(pool.location_of("orders").as_deref(), identity_there.then_some(disk.as_str()));
                assert!(pool.drop_location(&disk).is_err(), "a table is only there");
                close(pool);
            }
            let pool = server.open("shop");
            assert!(pool.confirm_location(&disk).unwrap().is_some());
            close(pool);
            let pool = server.open("shop");
            assert!(pool.takes_tables(&disk));
            assert_eq!(pool.location_of("orders").as_deref(), Some(disk.as_str()));
            close(pool);
        }
    }

    /// The copy of such a location in a branch or a restored database is in
    /// its directory, or beside it when the whole server was restored.
    #[test]
    fn a_copy_of_a_mirror_made_primary_is_the_copys_own() {
        let server = Server::new(&["copy", "shop"]);
        let inside = format!("{}/pool-location-1", server.root("copy"));
        let beside = server.root("pool-location-2");
        for (name, at) in [("copy", &inside), ("shop", &beside)] {
            std::fs::create_dir_all(at).unwrap();
            std::fs::write(Path::new(at).join(DATABASE_MARKER_FILE), b"").unwrap();
            table_in(at, "orders");
            server.pool_file(name, &[at], &[(at, "orders")]);
        }
        let copy = server.open("copy");
        assert_eq!(copy.location_of("orders").as_deref(), Some(inside.as_str()));
        assert!(copy.takes_tables(&inside));
        close(copy);
        let shop = server.open("shop");
        assert!(shop.is_waiting("orders"));
        assert!(shop.confirm_location(&beside).unwrap().is_some());
        close(shop);
        let shop = server.open("shop");
        assert_eq!(shop.location_of("orders").as_deref(), Some(beside.as_str()));
        close(shop);
    }

    /// What is left of another database's mirror is opened by no line a
    /// customer had written into its own pool file.
    #[test]
    fn a_retired_mirror_is_served_to_nobody() {
        let server = Server::new(&["shop", "mallo"]);
        let disk = server.disk("m");
        std::fs::write(Path::new(&disk).join(DATABASE_MARKER_FILE), b"").unwrap();
        table_in(&disk, "secret");
        table_in(&server.root("shop"), "secret");
        server.pool_file("mallo", &[&disk], &[(&disk, "secret")]);
        for _ in 0..2 {
            let mallo = server.open("mallo");
            assert!(mallo.is_waiting("secret"));
            assert_eq!(mallo.location_of("secret"), None);
            assert_eq!(mallo.all_paths(), [server.root("mallo")]);
            close(mallo);
        }
        assert_eq!(super::super::waiting_tables(Path::new(&server.root("mallo"))).unwrap(), ["secret"]);
        // The operator can say no.
        let mallo = server.open("mallo");
        assert!(mallo.drop_location(&disk).unwrap_err().contains("FORCE"));
        assert_eq!(mallo.drop_location_as(&disk, true).unwrap(), (disk.clone(), vec!["secret".to_string()]));
        assert!(mallo.is_waiting("secret"), "its name is not given again before the next start");
        close(mallo);
        let mallo = server.open("mallo");
        assert!(!mallo.is_waiting("secret"));
        assert!(mallo.unconfirmed().is_empty());
        close(mallo);
        assert!(Path::new(&disk).join("secret_schema.db").exists());
    }

    /// Held for its location, a table is not opened from what a move left of
    /// it in the database's own directory.
    #[test]
    fn a_held_tables_leftover_is_not_opened() {
        let server = Server::new(&["shop", "other"]);
        let theirs = server.root("other");
        table_in(&server.root("shop"), "orders");
        server.pool_file("shop", &[&theirs], &[(&theirs, "orders")]);
        for _ in 0..2 {
            let pool = server.open("shop");
            assert!(pool.is_waiting("orders"));
            close(pool);
        }
    }

    /// What is not followed stays in the file: the operator decides about it.
    #[test]
    fn a_location_that_is_not_followed_is_held_and_not_erased() {
        let server = Server::new(&["shop", "other"]);
        let theirs = server.root("other");
        table_in(&theirs, "secret");
        server.pool_file("shop", &[&theirs], &[(&theirs, "secret"), ("/nowhere/at/all", "gone")]);
        let written = std::fs::read_to_string(Path::new(&server.root("shop")).join(POOL_FILE)).unwrap();
        for _ in 0..3 {
            let pool = server.open("shop");
            assert_eq!(pool.all_paths(), [server.root("shop")]);
            assert!(pool.is_waiting("secret") && pool.is_waiting("gone"));
            assert_eq!(pool.location_of("secret"), None);
            assert!(pool.confirm_location(&theirs).unwrap_err().contains("another database"));
            close(pool);
            let kept = Path::new(&server.root("shop")).join(super::super::POOL_FILE_AS_READ);
            assert_eq!(std::fs::read_to_string(kept).unwrap(), written, "as it was before the first start");
        }
        let pool = server.open("shop");
        assert_eq!(pool.drop_location(&theirs).unwrap(), theirs, "the operator can take it out");
        assert!(pool.drop_location("/nowhere/at/all").unwrap_err().contains("gone"), "its table is only there");
        close(pool);
        assert!(Path::new(&theirs).join("secret_schema.db").exists());
    }

    #[test]
    fn a_location_spelled_through_its_parent_is_followed() {
        let server = Server::new(&["shop"]);
        let (disk, _) = (server.disk("d"), server.disk("x"));
        let spelled = server.disks.path().join("x/../d").to_string_lossy().into_owned();
        table_in(&disk, "orders");
        server.pool_file("shop", &[&spelled], &[(&spelled, "orders")]);
        for _ in 0..2 {
            let pool = server.open("shop");
            assert_eq!(pool.location_of("orders").as_deref(), Some(spelled.as_str()));
            close(pool);
        }
        // Into another database's directory it leads no more than directly.
        let server = Server::new(&["shop", "other"]);
        let spelled = format!("{}/../other", server.root("shop"));
        table_in(&server.root("other"), "secret");
        server.pool_file("shop", &[&spelled], &[(&spelled, "secret")]);
        let pool = server.open("shop");
        assert!(pool.is_waiting("secret"));
        assert!(pool.confirm_location(&spelled).is_err());
        close(pool);
    }

    /// A branch 1.2.9 made has an identity of its own and nothing in the
    /// register: its pool file and its maps say whose files those are.
    #[test]
    fn a_branch_with_its_own_identity_is_not_given_its_parents_directory() {
        let server = Server::new(&["shop", "copy", "third"]);
        let disk = server.disk("d");
        let uid = 0x33u64;
        for name in ["shop", "copy"] {
            std::fs::write(Path::new(&server.root(name)).join(format!("{PREFIX}{uid:016x}_map_0.db")), b"map").unwrap();
        }
        std::fs::write(Path::new(&disk).join(format!("{PREFIX}{uid:016x}_00000000.db")), b"rows").unwrap();
        server.pool_file("shop", &[&disk], &[]);
        let root = server.root("copy");
        let moved = format!("{root}/pool-location-0");
        std::fs::create_dir_all(&moved).unwrap();
        server.pool_file("copy", &[&moved], &[]);
        let file = Path::new(&root).join(POOL_FILE);
        let text = std::fs::read_to_string(&file).unwrap() + &format!("alias\t{disk}\t{moved}\n");
        std::fs::write(&file, text).unwrap();

        let copy = server.open("copy");
        for at in [disk.clone(), format!("{disk}/deeper")] {
            let refused = copy.add_location(&at, LocationRole::Primary, 1, true).unwrap_err();
            assert!(refused.contains("another database"), "{refused}");
        }
        assert_eq!(copy.partition_dir_now(&disk).as_deref(), Some(moved.as_str()));
        close(copy);
        // Nor is anyone else, while the parent has partitions there.
        let third = server.open("third");
        assert!(third.add_location(&disk, LocationRole::Primary, 1, true).is_err());
        close(third);
        let shop = server.open("shop");
        assert!(shop.confirm_location(&disk).unwrap().is_some(), "the parent still can");
        assert!(shop.takes_tables(&disk));
        close(shop);
    }

    /// A mirror nobody confirmed, with copies in it, is not given to a third
    /// database; a line for one that was never written keeps nothing.
    #[test]
    fn an_unconfirmed_mirror_with_copies_is_not_given_away() {
        let server = Server::new(&["one", "two", "three"]);
        let (disk, empty, others) = (server.disk("m"), server.disk("e"), server.disk("o"));
        table_in(&server.root("two"), "orders");
        table_in(&disk, "orders");
        table_in(&others, "left");
        server.pool_file("two", &[], &[]);
        let file = Path::new(&server.root("two")).join(POOL_FILE);
        let mut text = std::fs::read_to_string(&file).unwrap();
        for at in [&disk, &empty, &others] {
            text.push_str(&format!("location\tbackup\t1\tenabled\t{at}\n"));
        }
        std::fs::write(&file, text).unwrap();
        let three = server.open("three");
        for at in [disk.clone(), format!("{disk}/deeper")] {
            let refused = three.add_location(&at, LocationRole::Primary, 1, true).unwrap_err();
            assert!(refused.contains("another database"), "{refused}");
        }
        three.add_location(&empty, LocationRole::Primary, 1, true).unwrap();
        three.add_location(&others, LocationRole::Primary, 1, true).unwrap();
        close(three);
    }

    #[test]
    fn a_line_for_a_table_its_catalogue_does_not_have_is_known() {
        let server = Server::new(&["one"]);
        let disk = server.disk("d");
        server.pool_file("one", &[&disk], &[(&disk, "real"), (&disk, "forged")]);
        let one = StorageManager::try_open_as(&server.root("one"), false).unwrap();
        assert!(!one.was_a_line_only("forged"), "nothing is known before the catalogue is");
        one.note_catalogue(&HashSet::from(["real"]));
        assert!(one.was_a_line_only("forged") && !one.was_a_line_only("real"));
        close(one);
    }

    /// Two databases with tables in one directory: neither is copied with the
    /// other's until the operator has said whose it is.
    #[test]
    fn a_shared_directory_is_not_copied_before_it_is_confirmed() {
        let server = Server::new(&["one", "two", "three"]);
        let (disk, alone) = (server.disk("d"), server.disk("e"));
        for (name, at) in [("one", &disk), ("two", &disk), ("three", &alone)] {
            let table = format!("of_{name}");
            table_in(at, &table);
            server.pool_file(name, &[at], &[(at, &table)]);
        }
        let shared = |name: &str| super::super::shared_and_unconfirmed(Path::new(&server.root(name))).unwrap();
        assert!(shared("one") && shared("two"));
        assert!(!shared("three"), "nobody else is there");
        let one = server.open("one");
        assert_eq!(one.location_of("of_one").as_deref(), Some(disk.as_str()));
        assert!(one.confirm_location(&disk).unwrap().is_some());
        close(one);
        assert!(!shared("one") && shared("two"));
    }

    #[test]
    fn an_unconfirmed_mirror_is_not_written_into() {
        let server = Server::new(&["shop"]);
        let disk = server.disk("m");
        server.pool_file("shop", &[], &[]);
        let file = Path::new(&server.root("shop")).join(POOL_FILE);
        let mut text = std::fs::read_to_string(&file).unwrap();
        text.push_str(&format!("location\tbackup\t1\tenabled\t{disk}\n"));
        std::fs::write(&file, text).unwrap();
        let pool = server.open("shop");
        assert!(pool.mirrors().is_empty());
        assert!(pool.confirm_location(&disk).unwrap().is_some());
        assert_eq!(pool.mirrors(), [disk.clone()]);
        close(pool);
        let pool = server.open("shop");
        assert_eq!(pool.mirrors(), [disk]);
        close(pool);
    }
}
