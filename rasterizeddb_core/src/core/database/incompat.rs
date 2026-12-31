//! `incompat_features`: the on-disk formats a binary must understand to open a
//! database directory (persistent indexes, V14).
//!
//! A root file of flags, one per line under a header. Each flag names a format
//! that some file in the directory may use and that a binary without support
//! for it would read wrongly or fail to keep correct: a build without
//! persistent indexes would let an index snapshot go stale under its writes and
//! a later build would trust it. So every binary refuses, loudly and before it
//! touches anything, a directory carrying a flag it does not know, and which
//! flags it knows is decided by its Cargo features.
//!
//! A flag is set durably **before** the first file that needs it is created,
//! never after: in the other order a crash leaves the file without the fence.
//! Binaries older than this file cannot be fenced; they ignore it.
//!
//! The name ends in no table suffix — every table file ends in `.db` or
//! `.db.tmp` — so no table can own it.

use std::io;
use std::path::Path;

/// The file, in the database's root directory.
pub const FILE_NAME: &str = "incompat_features";

/// Its first line. A file that does not start with it is refused, as an
/// unknown flag is: it is either damaged or from a later format of this file.
const HEADER: &str = "rasterizeddb incompat_features 1";

/// Persistent index snapshots (`.ixs`, `.ixm`, `rdb.ixe`) may exist in this
/// directory. Set before the first of them is created.
pub const INDEX_STORE_V1: &str = "index_store_v1";

/// An unconstrained NUMERIC column holds each value at its own scale, in a
/// seventeen-byte slot (`value_codec::NUMERIC_OWN_SCALE_SIZE`). Set before the
/// first such field record is written: a binary that does not know the slot
/// reads it at sixteen bytes and nine places, and writes into it sixteen
/// bytes padded with a scale of zero — wrong values both ways, never an error.
pub const NUMERIC_OWN_SCALE_V1: &str = "numeric_own_scale_v1";

/// A NUMERIC past 38 digits is stored in this directory: its column's
/// seventeen-byte slot points at the value in the row's tail (scale byte
/// 0xFF, `row_pointer::WIDE_NUMERIC_ESCAPE`). Set before the first such row
/// is written: a binary that does not know it refuses such a value as
/// unreadable, and would not read it at all through its fast paths.
pub const NUMERIC_WIDE_V1: &str = "numeric_wide_v1";

/// A table in this directory has a column declared `COMPRESSION`, so its
/// rows may hold compressed values (`core::compression`): a string header
/// whose length has bit 31 set and whose bytes are a zstd frame. Set before a
/// table with such a column is written to. A binary that does not know it
/// would refuse those values as misread headers, and could not keep the
/// column's setting across a rewrite.
pub const COMPRESSED_VALUES_V1: &str = "compressed_values_v1";

/// A foreign key over several columns is stored as one record per column
/// pair (`foreign_key::ForeignKeyRecord`). Set before the first such record
/// is written: a binary that predates composite keys reads each pair as a
/// one-column key, which would enforce something weaker than the key, or
/// something different, without an error.
pub const COMPOSITE_FOREIGN_KEY_V1: &str = "composite_foreign_key_v1";

/// The directory is a shard's (`--role shard`, sharding-plan.md B1a.3): it
/// holds only the level-0 ranges the cluster map gives it. A build without
/// the `sharding` feature would open it as a plain database answering for
/// every range, so it refuses it.
pub const SHARD_V1: &str = "shard_v1";

/// A table in the directory is a ledger table (docs/ledger-and-vault-plan.md
/// §3): append-only under a retention lock, its rows chained by digest. The
/// guard lives in a licensed crate, so a build that has not installed it
/// would let `UPDATE` and `DELETE` through. Known only once
/// [`crate::core::ledger_hooks::install`] has registered it.
pub const LEDGER_V1: &str = "ledger_v1";

/// A table in the directory has columns encrypted under wrapped keys
/// (plan §4). Known only once the licensed cipher is installed: a build
/// without it would read ciphertext as values.
pub const ENCRYPTED_VALUES_V1: &str = "encrypted_values_v1";

/// The directory holds a secret vault (plan §4). Known only once the licensed
/// vault is installed.
pub const VAULT_V1: &str = "vault_v1";

/// The catalogue root holds a customer-controlled database
/// (docs/customer-keys.md): a directory encrypted by the kernel under a key
/// only its key record's provider unwraps (`core::tde`). Set in the root
/// before the first such directory is made. A build without the `tde`
/// feature could not read those databases, would not see them at all (their
/// names are encrypted too), and could make a new database over one of their
/// names, so it refuses the whole root.
pub const CUSTOMER_KEYS_V1: &str = "customer_keys_v1";

/// A table in the directory is a columnar table (`CREATE TABLE … USING
/// columnar`, .claude/plans/columnar.md): its header records kind `'C'` and
/// its row groups live in `_schema_COLSEG.db` / `_schema_COLMAN.db`. A build
/// without the `columnar` feature would refuse its header anyway; the flag
/// says so before any table is opened.
pub const COLUMNAR_V1: &str = "columnar_v1";

/// An analytics table in the directory has a `bigint` time column and a
/// `time_unit` (`rql::analytics::TimeUnit`): its partitions' bounds are
/// numbers of that unit. An older build takes the table for one with no time
/// column, makes no partition for its rows and never drops one.
pub const ANALYTICS_TIME_UNIT_V1: &str = "analytics_time_unit_v1";

/// A continuous materialized view in the directory keeps the values of a
/// DISTINCT aggregate (`rql::rollups::Distinct`). An older build would not
/// find those columns, and would keep a dropped partition's rows without
/// them.
pub const ROLLUP_DISTINCT_V1: &str = "rollup_distinct_v1";

/// A column-only table in the directory has a PRIMARY KEY or a UNIQUE
/// constraint (`columnar::store::keys`). A build before 1.2.10 would write
/// rows into it without looking for their keys in its row groups.
pub const COLUMN_ONLY_KEYS_V1: &str = "column_only_keys_v1";

/// A table in the directory has a `UNIQUE NULLS NOT DISTINCT` constraint or
/// index (`UniqueKey::nulls_equal`). A build before 1.2.10 would take it for
/// a plain one and let the second NULL in.
pub const UNIQUE_NULLS_V1: &str = "unique_nulls_not_distinct_v1";

/// A table in the directory has an exclusion constraint
/// (`UniqueKey::exclusion`). A build before 1.2.10 would hold its columns
/// unique, which refuses rows that may stand.
pub const EXCLUSION_V1: &str = "exclusion_constraints_v1";

/// A table in the directory is partitioned by a `numeric`, `double
/// precision`, `time` or `bytea` column. A build before 1.2.10 knows no such
/// key: it would read the parent as a table with no rows.
pub const PARTITION_KEY_TYPES_V1: &str = "partition_key_types_v1";

/// A view, a policy or a declaration of a table in the directory calls one
/// function of several of its name, or a polymorphic one, under the name that
/// means it alone (`rql::overloads::pinned`). A build before 1.2.10 finds no
/// function of that name.
pub const NAMED_CALLS_V1: &str = "calls_by_signature_v1";

/// The flags a licensed crate may make known at run time, through
/// [`register_licensed`]. Every other flag is decided by this build's
/// features alone.
const LICENSED: &[&str] = &[LEDGER_V1, ENCRYPTED_VALUES_V1, VAULT_V1];

/// The licensed flags installed hooks have registered.
static REGISTERED: parking_lot::RwLock<Vec<&'static str>> = parking_lot::RwLock::new(Vec::new());

/// Makes `flag`, one of the licensed flags, known to this process. Called by
/// the licensed crate's installer before any catalogue opens; a directory
/// opened before is refused, which fails closed.
pub fn register_licensed(flag: &str) -> Result<(), String> {
    let Some(&flag) = LICENSED.iter().find(|f| **f == flag) else {
        return Err(format!("{flag} is not a flag a licensed crate may register"));
    };
    let mut set = REGISTERED.write();
    if !set.contains(&flag) {
        set.push(flag);
    }
    Ok(())
}

/// Every flag any build has defined, with what it means, for the refusal
/// message. Not the set this build supports: that is [`known`].
const DESCRIBED: &[(&str, &str)] = &[
    (INDEX_STORE_V1, "persistent index snapshots (Cargo feature `persistent_indexes`)"),
    (NUMERIC_OWN_SCALE_V1, "unconstrained NUMERIC columns that keep each value's own scale"),
    (NUMERIC_WIDE_V1, "NUMERIC values of more than 38 digits stored in columns"),
    (COMPRESSED_VALUES_V1, "compressed column values (Cargo feature `storage_compression`)"),
    (COMPOSITE_FOREIGN_KEY_V1, "foreign keys over several columns"),
    (SHARD_V1, "a shard's data directory (Cargo feature `sharding`)"),
    (LEDGER_V1, "ledger tables (the enterprise build, feature `ledger`)"),
    (ENCRYPTED_VALUES_V1, "encrypted columns (the enterprise build, feature `encryption`)"),
    (VAULT_V1, "secret vaults (the enterprise build, feature `vault`)"),
    (CUSTOMER_KEYS_V1, "customer-controlled databases encrypted at rest (Cargo feature `tde`)"),
    (COLUMNAR_V1, "columnar tables (Cargo feature `columnar`)"),
    (COLUMN_ONLY_KEYS_V1, "column-only tables with a PRIMARY KEY or UNIQUE constraint"),
    (UNIQUE_NULLS_V1, "UNIQUE constraints and indexes with NULLS NOT DISTINCT"),
    (EXCLUSION_V1, "exclusion constraints (EXCLUDE USING …)"),
    (ANALYTICS_TIME_UNIT_V1, "analytics tables whose time column is a bigint with a time_unit"),
    (ROLLUP_DISTINCT_V1, "continuous materialized views with DISTINCT aggregates"),
    (PARTITION_KEY_TYPES_V1, "tables partitioned by a numeric, double precision, time or bytea column"),
    (NAMED_CALLS_V1, "views, policies, triggers, defaults, checks and indexes that call one function of several of its name"),
];

/// The first released version that opens a directory carrying each flag. A
/// new flag gets its line here with the version it ships in, or going back to
/// an older program could not be refused ([`oldest_version`]).
const FIRST_VERSION: &[(&str, [u16; 3])] = &[
    (INDEX_STORE_V1, [1, 0, 0]),
    (NUMERIC_OWN_SCALE_V1, [1, 0, 0]),
    (COMPOSITE_FOREIGN_KEY_V1, [1, 0, 1]),
    (COMPRESSED_VALUES_V1, [1, 1, 0]),
    (SHARD_V1, [1, 1, 0]),
    (LEDGER_V1, [1, 1, 0]),
    (ENCRYPTED_VALUES_V1, [1, 1, 0]),
    (VAULT_V1, [1, 1, 0]),
    (CUSTOMER_KEYS_V1, [1, 2, 0]),
    (NUMERIC_WIDE_V1, [1, 2, 9]),
    (COLUMNAR_V1, [1, 2, 9]),
    (ANALYTICS_TIME_UNIT_V1, [1, 2, 10]),
    (ROLLUP_DISTINCT_V1, [1, 2, 10]),
    (COLUMN_ONLY_KEYS_V1, [1, 2, 10]),
    (UNIQUE_NULLS_V1, [1, 2, 10]),
    (EXCLUSION_V1, [1, 2, 10]),
    (PARTITION_KEY_TYPES_V1, [1, 2, 10]),
    (NAMED_CALLS_V1, [1, 2, 10]),
];

/// What a directory with no flag answers: the first version that reads the
/// flags at all.
const FIRST_WITH_FLAGS: [u16; 3] = [1, 0, 0];

/// Where the bases of branches are kept (`branch::BASES_DIR`, a module that a
/// build without branches does not have).
const BRANCH_BASES_DIR: &str = ".rdb_branch_bases";

/// The oldest version that opens everything under the data directory `root`,
/// as `major.minor.patch`: what `--data-dir-oldest DIR` prints, asked before a
/// program is replaced by an older one. Reads the flags of the default
/// database (the root itself), of every other database in it and of the bases
/// kept for branches. Takes no lock and writes nothing, so a running server's
/// directory can be asked about.
///
/// An error is no answer, and never "any version": a directory that is no
/// data directory, one of its databases that cannot be read (a
/// customer-controlled one whose key is not there), a damaged flag file, or a
/// flag from a version later than this one.
pub fn oldest_version(root: &Path) -> Result<String, String> {
    const CATALOGUE: &str = "db_data_schema.db";
    let holds = |dir: &Path| -> Result<bool, String> {
        match std::fs::symlink_metadata(dir.join(CATALOGUE)) {
            Ok(_) => Ok(true),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
            Err(e) => Err(format!("{} could not be read: {e}", dir.display())),
        }
    };
    let below = |dir: &Path| -> Result<Vec<std::path::PathBuf>, String> {
        let failed = |e: io::Error| format!("{} could not be read: {e}", dir.display());
        let mut found = Vec::new();
        for entry in std::fs::read_dir(dir).map_err(failed)? {
            let path = entry.map_err(failed)?.path();
            match std::fs::metadata(&path) {
                Ok(m) if m.is_dir() => found.push(path),
                Ok(_) => {}
                // Dropped or renamed since it was listed: the server may run.
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                Err(e) => return Err(format!("{} could not be read: {e}", path.display())),
            }
        }
        Ok(found)
    };

    if !holds(root)? {
        return Err(format!("{} is not a data directory: it has no {CATALOGUE}", root.display()));
    }
    let mut databases = vec![root.to_path_buf()];
    for dir in below(root)? {
        let name = dir.file_name().unwrap_or_default().to_string_lossy().into_owned();
        if name == BRANCH_BASES_DIR {
            databases.extend(below(&dir)?);
        } else if holds(&dir)? {
            databases.push(dir);
        } else if root.join(".rdb_tde").join(format!("{name}.key")).exists() {
            // Its file names are encrypted while the key is not there, the
            // flag file's too.
            return Err(format!(
                "the database \"{name}\" is encrypted with its customer's key and is locked now, so what it \
                 uses cannot be read; ask while its server runs"
            ));
        }
    }

    let mut oldest = FIRST_WITH_FLAGS;
    for dir in databases {
        for flag in flags(&dir).map_err(|e| format!("{}: {e}", dir.display()))? {
            let Some((_, first)) = FIRST_VERSION.iter().find(|(name, _)| *name == flag) else {
                return Err(format!(
                    "{} uses the on-disk feature {flag}, which this program does not know; ask the newest \
                     version that ran on it",
                    dir.display()
                ));
            };
            oldest = oldest.max(*first);
        }
    }
    Ok(format!("{}.{}.{}", oldest[0], oldest[1], oldest[2]))
}

/// The flags this build understands: those its features decide, and the
/// licensed ones installed hooks registered.
fn known() -> Vec<&'static str> {
    let mut k = built_in().to_vec();
    k.extend(REGISTERED.read().iter().copied());
    k
}

/// The flags this build's features decide.
fn built_in() -> &'static [&'static str] {
    static KNOWN: std::sync::OnceLock<Vec<&'static str>> = std::sync::OnceLock::new();
    KNOWN.get_or_init(|| {
        let mut k = Vec::with_capacity(5);
        if cfg!(feature = "persistent_indexes") {
            k.push(INDEX_STORE_V1);
        }
        k.extend([NUMERIC_OWN_SCALE_V1, NUMERIC_WIDE_V1, COMPOSITE_FOREIGN_KEY_V1, ANALYTICS_TIME_UNIT_V1, ROLLUP_DISTINCT_V1, UNIQUE_NULLS_V1]);
        k.push(PARTITION_KEY_TYPES_V1);
        k.push(EXCLUSION_V1);
        k.push(NAMED_CALLS_V1);
        if cfg!(feature = "storage_compression") {
            k.push(COMPRESSED_VALUES_V1);
        }
        if cfg!(feature = "sharding") {
            k.push(SHARD_V1);
        }
        if cfg!(feature = "tde") {
            k.push(CUSTOMER_KEYS_V1);
        }
        if cfg!(feature = "columnar") {
            k.push(COLUMNAR_V1);
            k.push(COLUMN_ONLY_KEYS_V1);
        }
        k
    })
}

/// Serialises [`require`] within the process: two first writers in one
/// directory would otherwise race on the temporary file.
static WRITE: parking_lot::Mutex<()> = parking_lot::Mutex::new(());

/// The flags `text` holds, or why it cannot be read as this file.
fn parse(text: &str) -> Result<Vec<String>, String> {
    let mut lines = text.lines();
    if lines.next().map(str::trim_end) != Some(HEADER) {
        return Err(format!(
            "its {FILE_NAME} file does not start with \"{HEADER}\", so it is damaged or written \
             by a later format this binary cannot read"
        ));
    }
    Ok(lines
        .map(str::trim)
        .filter(|l| !l.is_empty())
        .map(str::to_string)
        .collect())
}

/// Why a directory carrying `flags` cannot be opened by a build that knows
/// `known`, or `Ok` when every flag is known.
fn refusal(flags: &[String], known: &[&str]) -> Result<(), String> {
    let unknown: Vec<String> = flags
        .iter()
        .filter(|f| !known.contains(&f.as_str()))
        .map(|f| match DESCRIBED.iter().find(|(name, _)| name == f) {
            Some((_, what)) => format!("{f} ({what})"),
            None => f.clone(),
        })
        .collect();
    if unknown.is_empty() {
        return Ok(());
    }
    Err(format!(
        "it uses on-disk features this binary does not support: {}. Opening it would read or \
         write files this binary cannot keep correct; use a build that supports them",
        unknown.join(", ")
    ))
}

/// The flags `dir` carries: none when it has no such file.
pub fn flags(dir: &Path) -> Result<Vec<String>, String> {
    match std::fs::read(dir.join(FILE_NAME)) {
        Ok(bytes) => match String::from_utf8(bytes) {
            Ok(text) => parse(&text),
            Err(_) => Err(format!("its {FILE_NAME} file is not text, so it is damaged")),
        },
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(Vec::new()),
        // Unreadable proves nothing about what the directory uses.
        Err(e) => Err(format!("its {FILE_NAME} file could not be read: {e}")),
    }
}

/// Refuses a directory that carries a flag this build does not know.
///
/// Called before anything in the directory is opened, replayed or created.
pub fn check(dir: &Path) -> Result<(), String> {
    refusal(&flags(dir)?, &known())
}

/// Sets `flag` in `dir`, durably, before the caller creates the first file
/// that needs it. Nothing is written when it is already set.
///
/// Written whole to a temporary file, synced, renamed over the old one and the
/// directory synced, so a crash leaves the old set or the new, never a torn
/// one.
pub fn require(dir: &Path, flag: &str) -> io::Result<()> {
    if !known().contains(&flag) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("{flag} is not an on-disk feature this build supports"),
        ));
    }
    let _write = WRITE.lock();
    let mut set = flags(dir).map_err(io::Error::other)?;
    if set.iter().any(|f| f == flag) {
        return Ok(());
    }
    set.push(flag.to_string());
    write(dir, &set)?;
    copy_flags(dir, &set);
    Ok(())
}

/// The backup locations of the databases open here, by the database's
/// directory: what is in their tables' files needs the same flags.
static COPIES: parking_lot::Mutex<Vec<(std::path::PathBuf, Vec<std::path::PathBuf>)>> = parking_lot::Mutex::new(Vec::new());

/// Gives each backup location in `copies` the flags `dir` has, now and
/// whenever [`require`] sets one. None: `dir` has no backup location any more.
pub fn copy_to(dir: &Path, copies: &[String]) -> Result<(), String> {
    let _write = WRITE.lock();
    {
        let mut all = COPIES.lock();
        all.retain(|(of, _)| of != dir);
        if copies.is_empty() {
            return Ok(());
        }
        all.push((dir.to_path_buf(), copies.iter().map(std::path::PathBuf::from).collect()));
    }
    let set = flags(dir)?;
    copy_flags(dir, &set);
    Ok(())
}

/// Adds `set` to the flags of `dir`'s backup locations. One that cannot be
/// written is no complete copy, and the database goes on.
fn copy_flags(dir: &Path, set: &[String]) {
    let copies = COPIES.lock().iter().find(|(of, _)| of == dir).map(|(_, copies)| copies.clone()).unwrap_or_default();
    for copy in copies {
        let written = flags(&copy).and_then(|mut own| {
            let had = own.len();
            own.extend(set.iter().filter(|f| !own.contains(f)).cloned().collect::<Vec<_>>());
            if own.len() == had { Ok(()) } else { write(&copy, &own).map_err(|e| e.to_string()) }
        });
        if let Err(e) = written {
            log::error!("the on-disk features of {} could not be recorded in its backup copy {}: {e}", dir.display(), copy.display());
            super::copy_check::failed(&copy, "the on-disk features it uses could not be recorded in it");
        }
    }
}

fn write(dir: &Path, set: &[String]) -> io::Result<()> {
    let mut text = String::from(HEADER);
    text.push('\n');
    for f in set {
        text.push_str(f);
        text.push('\n');
    }
    let path = dir.join(FILE_NAME);
    let temp = dir.join(format!("{FILE_NAME}.tmp"));
    {
        use std::io::Write;
        let mut file = std::fs::File::create(&temp)?;
        file.write_all(text.as_bytes())?;
        let _synced = crate::core::sync_audit::note("incompat_features", &temp);
        file.sync_all()?;
    }
    std::fs::rename(&temp, &path)?;
    crate::core::wal::sync_parent_dir(&path)
}

/// Whether a table with `fields` stores an unconstrained NUMERIC in the
/// seventeen-byte slot ([`NUMERIC_OWN_SCALE_V1`]). A dropped column counts:
/// it keeps its slot in the row layout, so an older binary would read every
/// later column at the wrong offset.
pub fn fields_need_numeric_own_scale(fields: &[crate::core::row::schema::SchemaField]) -> bool {
    fields.iter().any(crate::core::value_codec::keeps_own_scale)
}

/// Sets [`NUMERIC_OWN_SCALE_V1`] in `dir` when `fields` need it and it is not
/// set yet. The fence is set where the field record is written, but a file
/// can arrive without it: a point-in-time restore lays down every file the
/// snapshot listed and replays the log onto them, and the flag, written
/// outside the log after the listing, is not among them. Asked whenever a
/// table's schema is read, before anything else touches the table, so such a
/// directory is fenced again before an older binary can be handed it.
pub fn fence_numeric_own_scale(dir: &Path, fields: &[crate::core::row::schema::SchemaField]) -> io::Result<()> {
    if !fields_need_numeric_own_scale(fields) {
        return Ok(());
    }
    if flags(dir).map_err(io::Error::other)?.iter().any(|f| f == NUMERIC_OWN_SCALE_V1) {
        return Ok(());
    }
    require(dir, NUMERIC_OWN_SCALE_V1)
}

/// Sets [`COMPRESSED_VALUES_V1`] in `dir` when `schema` has a column that
/// compresses and it is not set yet. Asked where [`fence_numeric_own_scale`]
/// is, whenever a table's schema is read and before anything writes to it,
/// and by the DDL that declares the compression before it is recorded.
pub fn fence_compressed_values(dir: &Path, schema: &crate::core::row::schema::TableSchema) -> io::Result<()> {
    if schema.compression.is_empty() {
        return Ok(());
    }
    if flags(dir).map_err(io::Error::other)?.iter().any(|f| f == COMPRESSED_VALUES_V1) {
        return Ok(());
    }
    require(dir, COMPRESSED_VALUES_V1)
}

/// The database directories under `dir` (`dir` itself, and a `CREATE
/// DATABASE` directory nested in it) whose tables record a seventeen-byte
/// NUMERIC field, read from every `…_schema_FIELDS.db` in every
/// subdirectory: a partitioned table's, a storage location's staged copy.
/// A field file belongs to the nearest directory at or above it holding a
/// catalogue (`db_data_schema.db`), or to `dir` when none does. Read without
/// a database: this is for a restored directory before anything opens it.
pub fn directories_needing_numeric_own_scale(dir: &Path) -> io::Result<Vec<std::path::PathBuf>> {
    use crate::core::row::schema::{SCHEMA_FIELD_SIZE, SchemaField};
    directories_where(dir, "_schema_FIELDS.db", |bytes| {
        bytes
            .chunks_exact(SCHEMA_FIELD_SIZE as usize)
            .filter(|record| !crate::core::torn_tail::is_unwritten(record))
            .filter_map(|record| SchemaField::from_vec(record).ok())
            .any(|field| crate::core::value_codec::keeps_own_scale(&field))
    })
}

/// The database directories under `dir` whose tables declare compression:
/// a live compression marker in a `…_schema_TYP.db`
/// (`type_modifier::declares_compression`), for [`COMPRESSED_VALUES_V1`].
pub fn directories_needing_compressed_values(dir: &Path) -> io::Result<Vec<std::path::PathBuf>> {
    use crate::core::rql::type_modifier::{TYPE_MODIFIER_SIZE, TypeModifier, declares_compression};
    directories_where(dir, "_schema_TYP.db", |bytes| {
        let records: Vec<TypeModifier> = bytes
            .chunks_exact(TYPE_MODIFIER_SIZE as usize)
            .filter(|record| !crate::core::torn_tail::is_unwritten(record))
            .filter_map(|record| TypeModifier::from_vec(record).ok())
            .collect();
        // The newest record of a key wins, as the sidecar is read.
        let mut live: Vec<TypeModifier> = Vec::new();
        for record in records {
            live.retain(|m| m.column != record.column);
            live.push(record);
        }
        declares_compression(&live)
    })
}

/// The database directories under `dir` (`dir` itself, and a nested `CREATE
/// DATABASE` one) holding a file ending in `suffix` whose bytes `needs` says
/// need a flag: a file belongs to the nearest directory at or above it with
/// a catalogue (`db_data_schema.db`), or to `dir` when none has.
fn directories_where(dir: &Path, suffix: &str, needs: impl Fn(&[u8]) -> bool) -> io::Result<Vec<std::path::PathBuf>> {
    const CATALOGUE: &str = "db_data_schema.db";
    let mut needing: Vec<std::path::PathBuf> = Vec::new();
    let mut pending = vec![dir.to_path_buf()];
    while let Some(at) = pending.pop() {
        for entry in std::fs::read_dir(&at)? {
            let entry = entry?;
            let kind = entry.file_type()?;
            if kind.is_dir() {
                pending.push(entry.path());
                continue;
            }
            let name = entry.file_name();
            if !kind.is_file() || !name.to_string_lossy().ends_with(suffix) {
                continue;
            }
            let bytes = std::fs::read(entry.path())?;
            if !needs(&bytes) {
                continue;
            }
            let mut owner = at.clone();
            while owner != dir && !owner.join(CATALOGUE).is_file() {
                match owner.parent() {
                    Some(up) if up.starts_with(dir) => owner = up.to_path_buf(),
                    _ => {
                        owner = dir.to_path_buf();
                        break;
                    }
                }
            }
            if !needing.contains(&owner) {
                needing.push(owner);
            }
        }
    }
    Ok(needing)
}

/// [`directories_needing_numeric_own_scale`], and the flag set in each: run
/// by a restore before it hands the directory over, so a nested database
/// is fenced too, not only when this binary first opens it. The same for
/// [`COMPOSITE_FOREIGN_KEY_V1`] ([`directories_needing_composite_foreign_keys`]).
pub fn fence_restored_directory(dir: &Path) -> io::Result<()> {
    for database in directories_needing_numeric_own_scale(dir)? {
        require(&database, NUMERIC_OWN_SCALE_V1)?;
    }
    for database in directories_needing_composite_foreign_keys(dir)? {
        require(&database, COMPOSITE_FOREIGN_KEY_V1)?;
    }
    for database in directories_where(dir, "_schema_UK.db", crate::core::rql::unique_key::sidecar_holds_equal_nulls)? {
        require(&database, UNIQUE_NULLS_V1)?;
    }
    for database in directories_where(dir, "_schema_UK.db", crate::core::rql::unique_key::sidecar_holds_an_exclusion)? {
        require(&database, EXCLUSION_V1)?;
    }
    // A build without the feature cannot set this flag, nor open what needs
    // it; it is set by one that can.
    if known().contains(&COMPRESSED_VALUES_V1) {
        for database in directories_needing_compressed_values(dir)? {
            require(&database, COMPRESSED_VALUES_V1)?;
        }
    }
    for (catalogue, text, flag) in [
        (crate::core::rql::declared_partitions::PART_TABLE, "\ntime_unit=", ANALYTICS_TIME_UNIT_V1),
        (crate::core::rql::declared_partitions::PART_TABLE, crate::core::rql::declared_partitions::LATER_KEY_TYPES, PARTITION_KEY_TYPES_V1),
        (crate::core::rql::views::VIEW_TABLE, "\"distinct\":[{", ROLLUP_DISTINCT_V1),
        (crate::core::rql::views::VIEW_TABLE, crate::core::rql::overloads::OF, NAMED_CALLS_V1),
        (crate::core::rql::policies::POLICY_TABLE, crate::core::rql::overloads::OF, NAMED_CALLS_V1),
        (crate::core::rql::triggers::TRIGGER_TABLE, crate::core::rql::overloads::OF, NAMED_CALLS_V1),
        (crate::core::rql::declared_indexes::DECL_TABLE, crate::core::rql::overloads::OF, NAMED_CALLS_V1),
        ("_schema_DEF", crate::core::rql::overloads::OF, NAMED_CALLS_V1),
        ("_schema_GEN", crate::core::rql::overloads::OF, NAMED_CALLS_V1),
        ("_schema_CHK", crate::core::rql::overloads::OF, NAMED_CALLS_V1),
    ] {
        for database in directories_with(dir, catalogue, text)? {
            require(&database, flag)?;
        }
    }
    Ok(())
}

/// The database directories under `dir` whose table `catalogue` has `text` in
/// a row. One deleted since counts too.
fn directories_with(dir: &Path, catalogue: &str, text: &str) -> io::Result<Vec<std::path::PathBuf>> {
    let text = text.as_bytes();
    directories_where(dir, &format!("{catalogue}.db"), |bytes| bytes.windows(text.len()).any(|w| w == text))
}

/// Sets [`COMPOSITE_FOREIGN_KEY_V1`] in `dir` when `keys` (a table's, read
/// at open) hold a composite key and the flag is not set yet: a
/// point-in-time restore or a replica brings the key's records and not the
/// flag, which is written outside the log. Asked whenever a table's schema
/// is read, as [`fence_numeric_own_scale`] is.
pub fn fence_composite_foreign_keys(dir: &Path, keys: &[crate::core::rql::foreign_key::ForeignKey]) -> io::Result<()> {
    if !keys.iter().any(|k| k.is_composite()) {
        return Ok(());
    }
    if flags(dir).map_err(io::Error::other)?.iter().any(|f| f == COMPOSITE_FOREIGN_KEY_V1) {
        return Ok(());
    }
    require(dir, COMPOSITE_FOREIGN_KEY_V1)
}

/// Sets [`UNIQUE_NULLS_V1`], [`EXCLUSION_V1`] and [`COLUMN_ONLY_KEYS_V1`] in `dir` when a
/// table's keys need them and the flag is not set yet, as
/// [`fence_composite_foreign_keys`] does its own.
pub fn fence_unique_keys(dir: &Path, schema: &crate::core::row::schema::TableSchema) -> io::Result<()> {
    let keys = || schema.unique_keys.iter().filter(|k| !k.is_deleted);
    let equal = keys().any(|k| k.nulls_equal);
    let column_only = schema.special.is_column_only()
        && (keys().next().is_some() || schema.fields.iter().any(|f| f.is_unique && !f.is_deleted));
    let excludes = keys().any(|k| k.exclusion.is_some());
    for (needed, flag) in [(equal, UNIQUE_NULLS_V1), (excludes, EXCLUSION_V1), (column_only, COLUMN_ONLY_KEYS_V1)] {
        if needed && !flags(dir).map_err(io::Error::other)?.iter().any(|f| f == flag) {
            require(dir, flag)?;
        }
    }
    Ok(())
}

/// The database directories under `dir` whose tables hold a live composite
/// foreign key, read from every `<t>_schema_FK.db` in every subdirectory and owned
/// as [`directories_needing_numeric_own_scale`] owns a field file.
pub fn directories_needing_composite_foreign_keys(dir: &Path) -> io::Result<Vec<std::path::PathBuf>> {
    const CATALOGUE: &str = "db_data_schema.db";
    let mut needing: Vec<std::path::PathBuf> = Vec::new();
    let mut pending = vec![dir.to_path_buf()];
    while let Some(at) = pending.pop() {
        for entry in std::fs::read_dir(&at)? {
            let entry = entry?;
            let kind = entry.file_type()?;
            if kind.is_dir() {
                pending.push(entry.path());
                continue;
            }
            let name = entry.file_name();
            if !kind.is_file() || !name.to_string_lossy().ends_with("_schema_FK.db") {
                continue;
            }
            if !crate::core::rql::foreign_key::sidecar_holds_composite(&std::fs::read(entry.path())?) {
                continue;
            }
            let mut owner = at.clone();
            while owner != dir && !owner.join(CATALOGUE).is_file() {
                match owner.parent() {
                    Some(up) if up.starts_with(dir) => owner = up.to_path_buf(),
                    _ => {
                        owner = dir.to_path_buf();
                        break;
                    }
                }
            }
            if !needing.contains(&owner) {
                needing.push(owner);
            }
        }
    }
    Ok(needing)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn write(dir: &Path, text: &str) {
        std::fs::write(dir.join(FILE_NAME), text).unwrap();
    }

    #[test]
    fn a_directory_with_no_file_or_no_flags_opens() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(check(dir.path()), Ok(()));
        write(dir.path(), &format!("{HEADER}\n\n"));
        assert_eq!(check(dir.path()), Ok(()));
    }

    /// A copy of the files brings the setting and not the flag.
    #[test]
    fn a_restored_time_unit_or_distinct_value_is_fenced() {
        let dir = tempfile::tempdir().unwrap();
        let (with, without) = (dir.path().join("a"), dir.path().join("b"));
        for (at, setting) in [(&with, "analytics=true\ntime_unit=seconds"), (&without, "analytics=true\nretention=1 year")] {
            std::fs::create_dir_all(at).unwrap();
            std::fs::write(at.join("db_data_schema.db"), b"").unwrap();
            std::fs::write(at.join("__rdb_partitions.db"), setting).unwrap();
        }
        std::fs::write(without.join("__rdb_views.db"), r#"c{"every":null,"distinct":[{"value":"v"}]}"#).unwrap();
        for (at, file) in [("c", "__rdb_views.db"), ("d", "__rdb_policy.db"), ("f", "__rdb_index_decl.db"), ("e", "t_schema_CHK.db")] {
            let at = dir.path().join(at);
            std::fs::create_dir_all(&at).unwrap();
            std::fs::write(at.join("db_data_schema.db"), b"").unwrap();
            std::fs::write(at.join(file), "SELECT f__rdb_of_17(a)").unwrap();
        }
        fence_restored_directory(dir.path()).unwrap();
        assert_eq!(flags(&with), Ok(vec![ANALYTICS_TIME_UNIT_V1.to_string()]));
        assert_eq!(flags(&without), Ok(vec![ROLLUP_DISTINCT_V1.to_string()]));
        for at in ["c", "d", "e", "f"] {
            assert_eq!(flags(&dir.path().join(at)), Ok(vec![NAMED_CALLS_V1.to_string()]), "{at}");
        }
        assert_eq!(check(&with), Ok(()));
    }

    /// Catches a new flag added without the version it first ships in.
    #[test]
    fn every_flag_has_its_first_version() {
        for (flag, _) in DESCRIBED {
            assert_eq!(FIRST_VERSION.iter().filter(|(f, _)| f == flag).count(), 1, "{flag}");
        }
        assert_eq!(FIRST_VERSION.len(), DESCRIBED.len());
    }

    /// Catches a way back offered over a database, or a branch's base, that
    /// the older program would refuse or misread.
    #[test]
    fn the_oldest_version_counts_every_database() {
        let root = tempfile::tempdir().unwrap();
        let database = |at: &str| {
            let dir = root.path().join(at);
            std::fs::create_dir_all(&dir).unwrap();
            std::fs::write(dir.join("db_data_schema.db"), b"").unwrap();
            dir
        };
        assert!(oldest_version(root.path()).is_err(), "an empty directory was answered for");
        assert!(oldest_version(&root.path().join("missing")).is_err());

        database("");
        let customer = database("customer");
        std::fs::create_dir_all(root.path().join("not_a_database")).unwrap();
        assert_eq!(oldest_version(root.path()), Ok("1.0.0".to_string()));
        write(root.path(), &format!("{HEADER}\n{INDEX_STORE_V1}\n{SHARD_V1}\n"));
        assert_eq!(oldest_version(root.path()), Ok("1.1.0".to_string()));
        write(&customer, &format!("{HEADER}\n{COLUMNAR_V1}\n"));
        assert_eq!(oldest_version(root.path()), Ok("1.2.9".to_string()));
        // Compared as numbers: 1.2.10 is later than 1.2.9.
        write(&customer, &format!("{HEADER}\n{COLUMNAR_V1}\n{ROLLUP_DISTINCT_V1}\n"));
        assert_eq!(oldest_version(root.path()), Ok("1.2.10".to_string()));

        write(&customer, &format!("{HEADER}\n"));
        let base = database(&format!("{}/b.0", super::BRANCH_BASES_DIR));
        write(&base, &format!("{HEADER}\n{CUSTOMER_KEYS_V1}\n"));
        assert_eq!(oldest_version(root.path()), Ok("1.2.0".to_string()));
    }

    /// Catches "any version will do" said of what could not be read.
    #[test]
    fn the_oldest_version_is_not_guessed() {
        let root = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join("db_data_schema.db"), b"").unwrap();
        let customer = root.path().join("customer");
        std::fs::create_dir_all(&customer).unwrap();

        // Locked: a key record, and no readable catalogue.
        std::fs::create_dir_all(root.path().join(".rdb_tde")).unwrap();
        let record = root.path().join(".rdb_tde/customer.key");
        std::fs::write(&record, b"").unwrap();
        assert!(oldest_version(root.path()).unwrap_err().contains("customer"));
        std::fs::remove_file(&record).unwrap();

        std::fs::write(customer.join("db_data_schema.db"), b"").unwrap();
        for text in ["damaged".to_string(), format!("{HEADER}\nfrom_a_later_version_v1\n")] {
            write(&customer, &text);
            assert!(oldest_version(root.path()).is_err(), "{text}");
        }
    }

    /// V14: a flag the build does not know is refused, by name.
    #[test]
    fn an_unknown_flag_is_refused_by_name() {
        let dir = tempfile::tempdir().unwrap();
        write(dir.path(), &format!("{HEADER}\nmade_up_v9\n"));
        let refused = check(dir.path()).unwrap_err();
        assert!(refused.contains("made_up_v9"), "{refused}");
    }

    /// V14: a build without persistent indexes refuses a directory that has
    /// used them, and says which feature it lacks. Every build runs the
    /// refusal against an empty known set, which is that build's set.
    #[test]
    fn a_build_without_persistent_indexes_refuses_an_index_store_directory() {
        let flags = vec![INDEX_STORE_V1.to_string()];
        let refused = refusal(&flags, &[]).unwrap_err();
        assert!(refused.contains("index_store_v1"), "{refused}");
        assert!(refused.contains("persistent_indexes"), "{refused}");
        assert_eq!(refusal(&flags, &[INDEX_STORE_V1]), Ok(()));

        let dir = tempfile::tempdir().unwrap();
        write(dir.path(), &format!("{HEADER}\n{INDEX_STORE_V1}\n"));
        assert_eq!(
            check(dir.path()).is_ok(),
            cfg!(feature = "persistent_indexes"),
            "this build's answer does not follow its feature"
        );
    }

    /// A file that cannot be read as this format proves nothing about what
    /// the directory uses, so it is refused rather than taken as empty.
    #[test]
    fn a_damaged_or_unreadable_file_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        write(dir.path(), "index_store_v1\n");
        assert!(check(dir.path()).is_err(), "a file without its header was read");
        std::fs::write(dir.path().join(FILE_NAME), [0xFFu8, 0xFE, 0x00]).unwrap();
        assert!(check(dir.path()).is_err(), "a binary file was read");
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join(FILE_NAME)).unwrap();
        assert!(check(dir.path()).is_err(), "an unreadable file was taken as no flags");
    }

    #[cfg(feature = "persistent_indexes")]
    #[test]
    fn require_sets_a_flag_once_and_keeps_the_others() {
        let dir = tempfile::tempdir().unwrap();
        require(dir.path(), INDEX_STORE_V1).unwrap();
        assert_eq!(flags(dir.path()), Ok(vec![INDEX_STORE_V1.to_string()]));
        // Every write renames a new file into place, so a new inode is a write
        // (timestamps are too coarse to tell two writes a moment apart).
        let written = crate::core::power_loss::image::path_identity(&dir.path().join(FILE_NAME)).unwrap();
        require(dir.path(), INDEX_STORE_V1).unwrap();
        assert_eq!(
            crate::core::power_loss::image::path_identity(&dir.path().join(FILE_NAME)).unwrap(),
            written,
            "a flag already set was written again"
        );
        assert!(!dir.path().join(format!("{FILE_NAME}.tmp")).exists());
        assert!(require(dir.path(), "made_up_v9").is_err(), "an unsupported flag was set");

        // A flag another build set is kept when this one adds its own.
        write(dir.path(), &format!("{HEADER}\nother_v1\n"));
        require(dir.path(), INDEX_STORE_V1).unwrap();
        assert_eq!(
            flags(dir.path()),
            Ok(vec!["other_v1".to_string(), INDEX_STORE_V1.to_string()])
        );
    }

    /// The open refuses before it replays, opens or creates anything: the
    /// directory is exactly as it was, log included.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_open_refuses_an_unknown_flag_before_touching_the_directory() {
        let dir = tempfile::tempdir().unwrap();
        write(dir.path(), &format!("{HEADER}\nmade_up_v9\n"));
        let log = dir.path().join(crate::core::wal::DEFAULT_WAL_NAME);
        std::fs::write(&log, b"not replayed").unwrap();
        let listing = |dir: &Path| {
            let mut names: Vec<String> = std::fs::read_dir(dir)
                .unwrap()
                .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
                .collect();
            names.sort();
            names
        };
        let before = listing(dir.path());

        let location = dir.path().to_string_lossy().into_owned();
        let refused = match crate::core::database::Database::try_new_named(&location, false, "incompat").await {
            Ok(_) => panic!("a directory with an unknown on-disk feature was opened"),
            Err(e) => e,
        };
        assert!(refused.contains("made_up_v9"), "{refused}");
        assert_eq!(listing(dir.path()), before, "the refused open created files");
        assert_eq!(std::fs::read(&log).unwrap(), b"not replayed");
        assert!(crate::core::wal::wal_for(&location).is_none(), "a log was installed");
    }
}
